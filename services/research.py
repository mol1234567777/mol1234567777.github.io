# -*- coding: utf-8 -*-
"""研究数据服务（供网站 API / 回测 / 筛选调用，只读 SQLite）。

V1.1 关键变更：
- 历史筛选按信号日及之前数据独立判断数据质量（不再使用整段窗口全局 error 集合）；
- 使用 stock_status_history 的当日状态判断历史入池（名称/ST/上市/交易状态/板块）；
- 涨停口径统一为 hit_limit_up（收盘涨停）作为核心策略依据，sealed_limit_up 验证封板；
- 前瞻收益使用 backtest.forward.compute_forward，修复 B 口径周期偏移并只统计完整样本；
- 研究指标与封板记录进入评估/历史信号输出。
"""
from __future__ import annotations

import csv
import io
import json
import sqlite3
import threading
from collections import Counter, defaultdict
from typing import Any, Mapping, Sequence

from config import (
    APP_NAME, APP_VERSION, HARD_CONDITION_KEYS, LIMITATIONS, PHASE_NAME, SCREEN_DEFAULT, SCREEN_LIMITS,
    SEVERITY_LABELS, SOURCE_THS_POOL, STATUS_LABELS, WEB_CONDITION_ORDER, _SEVERITY_RANK,
)
from utils import logger, safe_float
from database.repository import source_counts, table_count
from services.quality import CHECK_SPECS
from strategies.screening import (
    LIM_CLOSED, LIM_DOWN_PRICE, LIM_HIT, LIM_LEGACY_IS_LIMIT, LIM_PCT, LIM_SEALED,
    LIM_SOURCE, LIM_UP_PRICE, LIM_VERIFIED,
    evaluate_conditions, find_asof_data_errors, normalize_screen_params,
    web_condition_label, _truthy,
)
from backtest.forward import compute_forward
from backtest.replay import agg_stats, summarize_forward
from config import FORWARD_HORIZONS, B_HORIZONS

# 历史股票状态元组下标
ST_NAME, ST_IS_ST, ST_LIST_STATUS, ST_TRADE_STATUS, ST_IN_UNIVERSE = 0, 1, 2, 3, 4
ST_BOARD, ST_EXCHANGE, ST_LIST_DATE, ST_IS_DELISTING, ST_SOURCE = 5, 6, 7, 8, 9

CHECK_TITLES = {
    "target_date_coverage": "目标交易日行情覆盖率", "latest_market_date": "最新行情日期",
    "limit_up_pool_consistency": "同花顺官方涨停池校验",
}
_EPS = 1e-9


class ResearchData:
    """把最新完整采集结果加载进内存，为网站 API 提供筛选、复盘、详情与质量数据。"""

    def __init__(self, settings: Any, trade_date: str | None = None):
        self.settings = settings
        self.lock = threading.RLock()
        self._cache: dict[Any, Any] = {}
        self._asof_cache: dict[tuple[str, int, int], list[str]] = {}
        conn = sqlite3.connect(str(settings.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            self._load(conn, trade_date)
        finally:
            conn.close()

    # ------------------------------------------------------------------ load
    def _load(self, conn: sqlite3.Connection, trade_date: str | None = None) -> None:
        date_clause = " AND trade_date = ?" if trade_date else ""
        args = (trade_date,) if trade_date else ()
        run = conn.execute(
            "SELECT * FROM collection_runs WHERE is_full_run = 1 AND status = 'success' "
            "AND data_ready = 1 AND target_date_coverage >= ? " + date_clause +
            " ORDER BY trade_date DESC, started_at DESC, run_id DESC LIMIT 1",
            (float(getattr(self.settings, "min_target_date_coverage", 0.95)), *args)
        ).fetchone()
        if run is None:
            if trade_date:
                raise RuntimeError(f"{trade_date} 没有达到完整性门禁的正式采集记录")
            run = conn.execute("SELECT * FROM collection_runs ORDER BY started_at DESC, run_id DESC LIMIT 1").fetchone()
        if run is None:
            raise RuntimeError("数据库中没有采集记录，请先运行：python main.py collect")
        self.run = dict(run)
        self.run_id = self.run["run_id"]
        self.trade_date = self.run["trade_date"]
        self.window_start = self.run["window_start"] or self.run["trade_date"]
        T, ws = self.trade_date, self.window_start

        self.dates = [r["trade_date"] for r in conn.execute(
            "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date", (ws, T))]
        if not self.dates or self.dates[-1] != T:
            self.dates = [r[0] for r in conn.execute(
                "SELECT DISTINCT trade_date FROM stock_daily_adjusted WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date", (ws, T))]
        self.date_idx = {d: i for i, d in enumerate(self.dates)}
        self.D = len(self.dates)

        # 全量 stock_basic（避免只用当前 in_universe 造成历史幸存者偏差；历史入池由 status_history 判定）
        # 大数据量读取切换为纯 tuple 模式，避免 sqlite3.Row 字符串索引与 dict 转换开销。
        conn.row_factory = None
        basic_rows = conn.execute(
            "SELECT stock_code, name, exchange, board, list_date, is_st, is_delisting, in_universe, industry "
            "FROM stock_basic ORDER BY stock_code").fetchall()
        self.stocks: dict[str, dict[str, Any]] = {}
        for r in basic_rows:
            self.stocks[r[0]] = {
                "code": r[0], "name": r[1], "exchange": r[2],
                "board": r[3], "list_date": r[4], "industry": r[8],
                "current_in_universe": int(r[7] or 0),
                "current_is_st": int(r[5] or 0),
            }
        codes = list(self.stocks.keys())
        self.raw: dict[str, list[Any]] = {c: [None] * self.D for c in codes}
        self.adj: dict[str, list[Any]] = {c: [None] * self.D for c in codes}
        self.lim: dict[str, list[Any]] = {c: [None] * self.D for c in codes}

        # 历史股票状态
        date_idx = self.date_idx

        def _scan_preferred(table: str) -> bool:
            """窗口覆盖表内大部分日期时顺序扫描比「日期索引 + 随机回表」更快（SQLite 实测）。"""
            try:
                total = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] or 0
                if total == 0:
                    return True
                ranged = conn.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE trade_date BETWEEN ? AND ?", (ws, T)
                ).fetchone()[0] or 0
                return ranged * 5 >= total * 4
            except sqlite3.Error:
                return False

        status_table_exists = self._table_exists(conn, "stock_status_history")
        self.status_hist: dict[str, list[Any]] = {c: [None] * self.D for c in codes}
        if status_table_exists:
            status_hist = self.status_hist
            status_sql = (
                "SELECT stock_code, trade_date, stock_name, is_st, list_status, trade_status, in_universe, "
                "board, exchange, list_date, is_delisting, status_source FROM stock_status_history "
            )
            if _scan_preferred("stock_status_history"):
                status_sql += "NOT INDEXED"
                status_iter = conn.execute(status_sql)
            else:
                status_iter = conn.execute(status_sql + "WHERE trade_date BETWEEN ? AND ?", (ws, T))
            for r in status_iter:
                arr = status_hist.get(r[0])
                if arr is None:
                    continue
                i = date_idx.get(r[1])
                if i is not None:
                    arr[i] = (r[2], r[3], r[4], r[5], int(r[6] or 0), r[7], r[8], r[9],
                              int(r[10] or 0), r[11])

        # V1.2：只使用前复权行情（stock_daily_adjusted）作为价格/量额/换手数据源；
        # raw 元组由前复权行情派生（prev_close 为前一交易日前复权收盘），供原有筛选/指标接口复用。
        raw_map = self.raw
        adj_map = self.adj
        adj_sql = (
            "SELECT trade_date, open, high, low, close, volume_shares, amount_yuan, turnover_rate_pct, stock_code "
            "FROM stock_daily_adjusted "
        )
        try:
            if _scan_preferred("stock_daily_adjusted"):
                adj_iter = conn.execute(adj_sql + "NOT INDEXED")
            else:
                adj_iter = conn.execute(adj_sql + "WHERE trade_date BETWEEN ? AND ?", (ws, T))
            adj_rows = sorted(adj_iter.fetchall(), key=lambda x: (str(x[8]), str(x[0])))
        except sqlite3.Error:
            adj_rows = []
        last_close: dict[str, float] = {}
        for r in adj_rows:
            day, o, h, l, c, vol, amt, turn, code = r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8]
            arr_a = adj_map.get(code)
            arr_r = raw_map.get(code)
            i = date_idx.get(day)
            if arr_a is None or arr_r is None or i is None:
                continue
            prev = last_close.get(code)
            cf = safe_float(c)
            pf = safe_float(prev)
            pct = ((cf / pf - 1.0) * 100.0) if (cf is not None and pf is not None and pf > 0) else None
            arr_a[i] = (o, h, l, c)
            arr_r[i] = (o, h, l, c, prev, "previous_close_normal", vol, amt, turn, pct)
            if cf is not None:
                last_close[code] = cf

        lim_cols = {r[1] for r in conn.execute("PRAGMA table_info(stock_limit_info)").fetchall()}
        has_v3 = {"hit_limit_up", "closed_at_limit", "sealed_limit_up"}.issubset(lim_cols)
        if has_v3:
            lim_sql = (
                "SELECT stock_code, trade_date, hit_limit_up, closed_at_limit, sealed_limit_up, pool_verified, "
                "limit_up_price, limit_down_price, limit_pct, is_limit_up, computed_is_limit_up, is_limit_up_source, "
                "limit_rule "
                "FROM stock_limit_info "
            )
        else:
            lim_sql = (
                "SELECT stock_code, trade_date, computed_is_limit_up, is_limit_up, pool_verified, "
                "limit_up_price, limit_down_price, limit_pct, is_limit_up_source, limit_rule "
                "FROM stock_limit_info "
            )
        if _scan_preferred("stock_limit_info"):
            lim_iter = conn.execute(lim_sql + "NOT INDEXED")
        else:
            lim_iter = conn.execute(lim_sql + "WHERE trade_date BETWEEN ? AND ?", (ws, T))
        lim_map = self.lim
        for r in lim_iter:
            arr = lim_map.get(r[0])
            if arr is None:
                continue
            i = date_idx.get(r[1])
            if i is None:
                continue
            if has_v3:
                hit, closed, sealed = r[2], r[3], r[4]
                pv, up, down, lpct, legacy, source, rule = (
                    int(r[5] or 0), r[6], r[7], r[8], r[9], r[11], r[12])
            else:
                closed = r[2]
                hit = closed
                pv, up, down, lpct = int(r[4] or 0), r[5], r[6], r[7]
                legacy = r[3]
                sealed = legacy if pv == 1 else None
                source = r[8]
                rule = r[9] if len(r) > 9 else None
            arr[i] = (hit, closed, sealed, pv, up, down, lpct, legacy, source, rule)

        # 封板/炸板/回封记录
        self.seals: dict[tuple[str, int], dict[str, Any]] = {}
        if self._table_exists(conn, "limit_up_seal_records"):
            seal_sql = (
                "SELECT trade_date, stock_code, closed_at_limit, sealed_limit_up, broken_limit_up, resealed, "
                "one_word, open_num, limit_up_type, high_days, sealing_status FROM limit_up_seal_records "
            )
            if _scan_preferred("limit_up_seal_records"):
                seal_iter = conn.execute(seal_sql + "NOT INDEXED")
            else:
                seal_iter = conn.execute(seal_sql + "WHERE trade_date BETWEEN ? AND ?", (ws, T))
            for r in seal_iter:
                i = date_idx.get(r[0])
                if i is not None:
                    self.seals[(r[1], i)] = {
                        "sealing_status": r[10],
                        "closed_at_limit": r[2],
                        "sealed_limit_up": r[3],
                        "broken_limit_up": int(r[4] or 0),
                        "resealed": int(r[5] or 0),
                        "one_word": int(r[6] or 0),
                        "open_num": r[7], "limit_up_type": r[8],
                        "high_days": r[9],
                    }

        # 按日索引：核心策略候选 = hit_limit_up（收盘涨停）；同步保留官方封板列表
        self.hit_limits_by_date: dict[str, list[str]] = defaultdict(list)
        self.sealed_limits_by_date: dict[str, list[str]] = defaultdict(list)
        for code in codes:
            for i, v in enumerate(self.lim[code]):
                if v is None:
                    continue
                if v[LIM_HIT] == 1:
                    self.hit_limits_by_date[self.dates[i]].append(code)
                if v[LIM_SEALED] == 1:
                    self.sealed_limits_by_date[self.dates[i]].append(code)
        self.limits_by_date = self.hit_limits_by_date  # 兼容旧属性名，语义为核心口径

        # 质量日志（用于质量页展示与问题明细；不参与历史评估的数据条件）
        conn.row_factory = sqlite3.Row
        self.issues_by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.summary_rows: list[dict[str, Any]] = []
        issue_rows: list[dict[str, Any]] = []
        for r in conn.execute("SELECT * FROM data_quality_logs WHERE run_id = ? ORDER BY id", (self.run_id,)):
            rec = dict(r)
            if rec["stock_code"] is None:
                self.summary_rows.append(rec)
            else:
                issue_rows.append(rec)
                self.issues_by_code[rec["stock_code"]].append({
                    "check_name": rec["check_name"], "severity": rec["severity"],
                    "message": rec["message"], "metric_value": rec["metric_value"],
                })
        self.error_codes = {c for c, lst in self.issues_by_code.items() if any(x["severity"] == "error" for x in lst)}
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in issue_rows:
            grouped[r["check_name"]].append(r)
        self.issue_groups: list[dict[str, Any]] = []
        for cn, items in sorted(grouped.items(), key=lambda kv: (-len(kv[1]), kv[0])):
            worst = max((x["severity"] for x in items), key=lambda s: _SEVERITY_RANK.get(s, 0))
            examples = [{"stock_code": x["stock_code"],
                         "name": self.stocks.get(x["stock_code"], {}).get("name", ""),
                         "message": x["message"], "severity": x["severity"]} for x in items[:10]]
            self.issue_groups.append({
                "check_name": cn, "title": CHECK_SPECS.get(cn, {}).get("title", cn), "severity": worst,
                "count": len(items), "examples": examples,
                "expected": CHECK_SPECS.get(cn, {}).get("expected", ""),
            })

        self.pool_verification = self._build_pool_verification(conn)
        self.sources_raw = {}
        self.sources_adj = source_counts(conn, "stock_daily_adjusted", ws, T)
        tables = (
            "trading_calendar", "stock_basic", "stock_daily", "stock_daily_adjusted", "stock_limit_info",
            "stock_trade_status", "limit_up_pool", "limit_up_pool_fetches", "collection_runs",
            "collection_failures", "data_quality_logs", "stock_status_history", "limit_up_seal_records",
        )
        self.table_counts = {}
        for t in tables:
            try:
                self.table_counts[t] = table_count(conn, t)
            except Exception:
                self.table_counts[t] = 0
        self.daily_status: dict[str, Any] | None = None
        try:
            from database.daily_repo import get_daily_status
            self.daily_status = get_daily_status(conn, self.settings)
        except Exception as exc:  # noqa: BLE001 - 旧库尚未迁移时不影响网站读取
            logger.warning("加载每日自动更新状态失败：%s", exc)
            self.daily_status = None
        self.providers_info: dict[str, Any] = {"probes": [], "notes": []}
        try:
            report_json = settings.export_dir / "latest_collection_report.json"
            if report_json.exists():
                payload = json.loads(report_json.read_text(encoding="utf-8"))
                prov = payload.get("providers") or {}
                self.providers_info = {"probes": prov.get("probes", []),
                                       "runtime": prov.get("runtime", {}), "notes": prov.get("notes", [])}
        except Exception:  # noqa: BLE001
            pass
        self.target_universe_count = (
            sum(1 for c in codes if self._in_universe(c, self.D - 1)) if self.D > 0 else 0
        )
        self._seal_stats = {
            "records": len(self.seals),
            "sealed": sum(1 for v in self.seals.values() if v["sealing_status"] == "sealed"),
            "resealed": sum(1 for v in self.seals.values() if v["sealing_status"] == "resealed"),
            "broken": sum(1 for v in self.seals.values() if v["sealing_status"] == "broken"),
            "one_word": sum(1 for v in self.seals.values() if v["one_word"] == 1),
        }

    @staticmethod
    def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
        row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        return row is not None

    def _status_tuple(self, code: str, i: int) -> Any:
        arr = self.status_hist.get(code)
        if arr is not None and 0 <= i < len(arr) and arr[i] is not None:
            return arr[i]
        stock = self.stocks.get(code, {})
        raw_arr = self.raw.get(code)
        has_bar = bool(raw_arr is not None and 0 <= i < len(raw_arr) and raw_arr[i] is not None)
        day = self.dates[i] if 0 <= i < self.D else None
        list_date = stock.get("list_date")
        list_status = "pre_listing" if (day and list_date and day < list_date) else "listed"
        board = stock.get("board")
        return (
            stock.get("name"), stock.get("current_is_st", 0), list_status,
            "normal" if has_bar else "unknown", stock.get("current_in_universe", 0),
            board, stock.get("exchange"), list_date, 0, "fallback_stock_basic",
        )

    def _status_at(self, code: str, idx: int) -> dict[str, Any]:
        st = self._status_tuple(code, idx)
        return {"name": st[ST_NAME], "is_st": st[ST_IS_ST], "list_status": st[ST_LIST_STATUS],
                "trade_status": st[ST_TRADE_STATUS], "in_universe": st[ST_IN_UNIVERSE],
                "board": st[ST_BOARD], "exchange": st[ST_EXCHANGE], "status_source": st[ST_SOURCE]}

    def _in_universe(self, code: str, i: int) -> bool:
        if code not in self.stocks or i < 0 or i >= self.D:
            return False
        st = self._status_tuple(code, i)
        if st is None:
            return False
        return bool(st[ST_IN_UNIVERSE] == 1 and st[ST_IS_ST] == 0 and st[ST_LIST_STATUS] == "listed")

    def _trade_statuses(self, code: str) -> list[str | None]:
        arr = self.status_hist.get(code)
        if arr is None:
            return [None] * self.D
        return [x[ST_TRADE_STATUS] if x is not None else None for x in arr]

    def _build_pool_verification(self, conn: sqlite3.Connection) -> dict[str, Any]:
        T = self.trade_date
        fetches = [dict(r) for r in conn.execute(
            "SELECT trade_date, status, row_count, message FROM limit_up_pool_fetches WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
            (self.window_start, T))]
        verified = [f["trade_date"] for f in fetches if f["status"] == "ok"]
        failed = [f for f in fetches if f["status"] != "ok"]
        trows = [dict(r) for r in conn.execute(
            """
            SELECT l.stock_code, b.name, l.computed_is_limit_up, l.is_limit_up, l.hit_limit_up, l.sealed_limit_up,
                   l.limit_up_price, l.close, l.prev_close_source
            FROM stock_limit_info l JOIN stock_basic b ON b.stock_code = l.stock_code
            WHERE l.trade_date = ? AND b.in_universe = 1 AND l.pool_verified = 1 ORDER BY l.stock_code
            """, (T,))]
        computed_codes = {r["stock_code"] for r in trows if r["computed_is_limit_up"] == 1}
        official_codes = {r["stock_code"] for r in trows if r["is_limit_up"] == 1}
        sealed_codes = {r["stock_code"] for r in trows if r["sealed_limit_up"] == 1}
        hit_codes = {r["stock_code"] for r in trows if (r["hit_limit_up"] if r.get("hit_limit_up") is not None else r["computed_is_limit_up"]) == 1}
        name_map = {r["stock_code"]: r["name"] for r in trows}
        target_only_computed = [{"code": c, "name": name_map.get(c, "")} for c in sorted(computed_codes - official_codes)]
        target_only_pool = [{"code": c, "name": name_map.get(c, "")} for c in sorted(official_codes - computed_codes)]

        # 统计与差异示例直接基于已加载内存数组计算，避免再次对 27 万+ 行做多表 JOIN 全窗口扫描。
        diff_comp_all: list[dict[str, Any]] = []
        diff_pool_all: list[dict[str, Any]] = []
        comp_only_n = pool_only_n = verified_rows = pending_diffs = 0
        for code, stock in self.stocks.items():
            if int(stock.get("current_in_universe") or 0) != 1:
                continue
            lim_arr = self.lim.get(code)
            raw_arr = self.raw.get(code)
            if not lim_arr:
                continue
            name = stock.get("name") or ""
            for i, lv in enumerate(lim_arr):
                if lv is None:
                    continue
                closed = lv[LIM_CLOSED]
                legacy = lv[LIM_LEGACY_IS_LIMIT]
                verified_row = int(lv[LIM_VERIFIED] or 0) == 1
                if verified_row:
                    verified_rows += 1
                is_comp_only = (closed == 1 and legacy == 0)
                is_pool_only = (legacy == 1 and (closed or 0) == 0)
                if is_comp_only:
                    comp_only_n += 1
                elif is_pool_only:
                    pool_only_n += 1
                if verified_row and (is_comp_only or is_pool_only):
                    raw_row = raw_arr[i] if raw_arr is not None and i < len(raw_arr) else None
                    prev_source = raw_row[5] if raw_row is not None else None
                    item = {"trade_date": self.dates[i], "stock_code": code, "name": name,
                            "prev_close_source": prev_source}
                    if prev_source == "ex_rights_pending":
                        pending_diffs += 1
                    (diff_comp_all if is_comp_only else diff_pool_all).append(item)
        diff_comp_all.sort(key=lambda x: x["stock_code"])
        diff_comp_all.sort(key=lambda x: x["trade_date"], reverse=True)
        diff_pool_all.sort(key=lambda x: x["stock_code"])
        diff_pool_all.sort(key=lambda x: x["trade_date"], reverse=True)
        diff_comp_rows = diff_comp_all[:30]
        diff_pool_rows = diff_pool_all[:30]

        def _fmt(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return [{"trade_date": x["trade_date"], "code": x["stock_code"], "name": x["name"] or "",
                     "ex_rights_pending": x.get("prev_close_source") == "ex_rights_pending"} for x in items]
        return {
            "source": SOURCE_THS_POOL, "dates_total": self.D, "dates_verified": len(verified),
            "dates_failed": len(failed), "failed_dates": failed[:10],
            "target": {"date": T, "computed_count": len(computed_codes), "pool_count": len(official_codes),
                       "matched": len(computed_codes & official_codes),
                       "hit_count": len(hit_codes), "sealed_count": len(sealed_codes),
                       "only_computed": target_only_computed, "only_pool": target_only_pool},
            "window": {"computed_only_total": comp_only_n, "pool_only_total": pool_only_n,
                       "total_diffs": comp_only_n + pool_only_n, "diffs_on_ex_rights_days": pending_diffs,
                       "computed_only_examples": _fmt(diff_comp_rows), "pool_only_examples": _fmt(diff_pool_rows),
                       "verified_rows": verified_rows},
        }

    # ----------------------------------------------------------- evaluate
    def _asof_errors(self, code: str, i: int, need_hist: int,
                      friction_days: int | None = None, first_board_days: int | None = None) -> list[str]:
        key = (code, i, need_hist, friction_days, first_board_days)
        cached = self._asof_cache.get(key)
        if cached is not None:
            return cached
        errs = find_asof_data_errors(
            self.raw[code], self.adj[code], i, need_hist,
            trade_statuses=self._trade_statuses(code), dates=self.dates,
            friction_days=friction_days, first_board_days=first_board_days,
        )
        self._asof_cache[key] = errs
        return errs

    def evaluate_stock(self, code: str, i: int, p: Mapping[str, Any]) -> dict[str, Any] | None:
        """单股评估入口：单只股票行情异常时返回带异常信息的不可入选结果，不使筛选任务崩溃。"""
        try:
            return self._evaluate_stock_impl(code, i, p)
        except Exception as exc:  # noqa: BLE001
            return self._error_evaluation(code, i, p, exc)

    def _error_evaluation(self, code: str, i: int, p: Mapping[str, Any], exc: BaseException) -> dict[str, Any] | None:
        if code not in self.stocks or i < 0 or i >= self.D:
            return None
        stock = self.stocks.get(code, {})
        try:
            st = self._status_tuple(code, i)
            name = st[ST_NAME] or stock.get("name", code)
        except Exception:  # noqa: BLE001
            name = stock.get("name", code)
        msg = f"单股数据异常：{type(exc).__name__}: {exc}"
        conditions = [
            {"key": k, "label": web_condition_label(k, p), "passed": False,
             "text": msg if k == "data" else "单股数据异常，未完成条件评估", "unknown": k != "data"}
            for k in WEB_CONDITION_ORDER
        ]
        checks = {k: False for k in WEB_CONDITION_ORDER}
        return {
            "code": code, "name": name, "trade_date": self.dates[i] if 0 <= i < self.D else None,
            "is_limit_up": False, "hit_limit_up": False, "closed_at_limit": None, "sealed_limit_up": None,
            "legacy_is_limit_up": None, "universe_eligible": False, "first_board_known": False,
            "unknown_limit_days": [], "eligible": False, "metrics": {},
            "checks": checks, "conditions": conditions, "fail_count": len(WEB_CONDITION_ORDER),
            "evaluation_error": msg, "asof_errors": [msg], "sealing": None,
            "stock_status": {"name": name, "is_st": None, "list_status": None, "trade_status": None,
                             "in_universe": 0, "board": stock.get("board"), "exchange": stock.get("exchange"),
                             "status_source": "error_fallback"},
        }

    def _evaluate_stock_impl(self, code: str, i: int, p: Mapping[str, Any]) -> dict[str, Any] | None:
        if code not in self.stocks or i < 0 or i >= self.D:
            return None
        raw_arr, adj_arr, lim_arr = self.raw.get(code), self.adj.get(code), self.lim.get(code)
        if raw_arr is None or adj_arr is None or lim_arr is None:
            return None
        if raw_arr[i] is None:
            return None
        st = self._status_tuple(code, i)
        stock_name = st[ST_NAME] or self.stocks[code]["name"]
        universe_eligible = self._in_universe(code, i)
        fr, fb = int(p["friction_days"]), int(p["first_board_days"])
        need_hist = max(fr, fb)
        asof_errors = self._asof_errors(code, i, need_hist, fr, fb)
        ev = evaluate_conditions(
            code, i, self.dates, raw_arr, adj_arr, lim_arr, p, stock_name, asof_errors, universe_eligible,
        )
        if ev is None:
            return None
        seal = self.seals.get((code, i))
        ev["sealing"] = seal
        ev["asof_errors"] = asof_errors
        ev["stock_status"] = {
            "name": st[ST_NAME], "is_st": st[ST_IS_ST], "list_status": st[ST_LIST_STATUS],
            "trade_status": st[ST_TRADE_STATUS], "in_universe": st[ST_IN_UNIVERSE],
            "board": st[ST_BOARD], "exchange": st[ST_EXCHANGE], "status_source": st[ST_SOURCE],
        }
        return ev

    # ------------------------------------------------------------- screen
    def screen(self, trade_date: str, params: Mapping[str, Any]) -> dict[str, Any]:
        p = normalize_screen_params(params)
        if trade_date not in self.date_idx:
            raise ValueError(f"日期 {trade_date} 不在当前数据窗口 {self.window_start} ~ {self.trade_date} 内")
        key = ("screen", trade_date, tuple(sorted(p.items())))
        with self.lock:
            cached = self._cache.get(key)
            if cached is not None:
                return cached
        i = self.date_idx[trade_date]
        fr, fb = int(p["friction_days"]), int(p["first_board_days"])
        need = max(fr, fb)
        history_ready = i >= need
        min_ready_date = self.dates[need] if need < self.D else None
        # 候选池：核心口径 hit_limit_up（收盘涨停）且当日历史股票状态为沪深主板非 ST 已上市
        codes = sorted(c for c in self.hit_limits_by_date.get(trade_date, []) if self._in_universe(c, i))
        evaluated: list[dict[str, Any]] = []
        for code in codes:
            ev = self.evaluate_stock(code, i, p)
            if ev is not None:
                evaluated.append(ev)
        selected = [ev for ev in evaluated if ev["eligible"]]
        rejects_full = [ev for ev in evaluated if not ev["eligible"]]
        rejects = sorted(rejects_full, key=lambda ev: (ev["fail_count"], ev["metrics"].get("r30") is None,
                                                       ev["metrics"].get("r30") or 0, ev["code"]))
        stages: list[dict[str, Any]] = [{"key": "limit", "label": "收盘涨停（核心口径）", "count": len(evaluated),
                                         "dropped": 0, "passed": len(evaluated)}]
        alive = list(evaluated)
        sequential_labels: dict[str, str] = {
            "price": "价格区间", "first_board": "N日首板", "range": "振幅比", "turnover": "平均换手",
            "gap": "无向上跳空", "data": "数据完整",
        }
        for stage_key in HARD_CONDITION_KEYS:
            label = sequential_labels[stage_key]
            remain = [ev for ev in alive if bool(ev["checks"].get(stage_key, False))]
            dropped = len(alive) - len(remain)
            stages.append({"key": stage_key, "label": label, "count": len(remain),
                           "dropped": dropped, "passed": len(remain),
                           "rule": web_condition_label(stage_key, p)})
            alive = remain
        reject_counter: dict[str, int] = {k: 0 for k in HARD_CONDITION_KEYS}
        for ev in rejects_full:
            if ev.get("evaluation_error"):
                continue
            for k in HARD_CONDITION_KEYS:
                if not ev["checks"].get(k, False):
                    reject_counter[k] += 1
        fail_labels = {
            "price": "价格不在区间", "first_board": "非首板/未收盘涨停", "range": "振幅比超阈值",
            "turnover": "换手率不在区间", "gap": "向上跳空未回补", "data": "存在数据异常",
        }
        reject_counts = [
            {"key": k, "label": fail_labels.get(k, k), "count": reject_counter[k],
             "rule": web_condition_label(k, p)}
            for k in HARD_CONDITION_KEYS if reject_counter[k] > 0
        ]
        reject_counts.sort(key=lambda x: -x["count"])
        top_reasons = reject_counts[:4]
        total_hit = len(evaluated)
        sealed_count = sum(1 for ev in evaluated if ev.get("sealed_limit_up") == 1)
        closed_count = sum(1 for ev in evaluated if ev.get("closed_at_limit") == 1)
        if not history_ready:
            history_note = (f"该日期在窗口内仅位于第 {i} 个交易日，早于完成 {need} 日历史条件所需的最早日期 "
                            f"{min_ready_date or '—'}，30 日振幅/换手/首板条件无法完整计算，筛选结果仅作提示。")
        else:
            history_note = (f"核心口径：收盘涨停 hit_limit_up（官方涨停池仅验证封板状态）。前置窗口：近 {fr} 日前复权振幅、"
                            f"近 {fr} 日平均换手、近 {fb} 个交易日首板；数据条件仅检查信号日及之前 {need} 个交易日。"
                            "当前窗口最早可完整评估日期为 " + str(min_ready_date or "—") + "。")
        day_raw = [self.raw[c][i] for c in codes if self.raw.get(c) and self.raw[c][i] is not None]
        result = {
            "trade_date": trade_date, "date_index": i, "params": p,
            "summary": {
                "total_limit_up": total_hit, "hit_limit_up_count": total_hit,
                "sealed_limit_count": sealed_count, "closed_at_limit_count": closed_count,
                "selected_count": len(selected),
                "rejected_count": len(rejects_full),
                "reject_rate": round(len(rejects_full) / total_hit * 100, 1) if total_hit else 0.0,
                "avg_turnover_day": round(sum(x[8] for x in day_raw if x[8] is not None) / len(day_raw), 2) if day_raw and any(x[8] is not None for x in day_raw) else None,
                "universe_count": self.target_universe_count,
                "evaluation_error_count": sum(1 for ev in evaluated if ev.get("evaluation_error")),
                "evaluation_errors": [
                    {"code": ev["code"], "name": ev["name"], "error": ev["evaluation_error"]}
                    for ev in evaluated if ev.get("evaluation_error")
                ],
            },
            "stages": stages, "reject_counts": reject_counts, "top_reasons": top_reasons,
            "selected": selected, "rejects": rejects,
            "history_ready": history_ready, "history_note": history_note, "min_ready_date": min_ready_date,
        }
        with self.lock:
            self._cache_put(key, result)
        return result

    def _cache_put(self, key: Any, value: Any) -> None:
        while len(self._cache) >= 24 and key not in self._cache:
            self._cache.pop(next(iter(self._cache)), None)
        self._cache[key] = value

    # ----------------------------------------------------------- forward / history
    def _error_forward(self, exc: BaseException) -> dict[str, Any]:
        msg = f"单股数据异常：{type(exc).__name__}: {exc}"
        return {
            "r1": None, "r5": None, "r10": None, "r20": None,
            "a_status": {str(h): "error" for h in FORWARD_HORIZONS},
            "max_gain": None, "max_drawdown": None,
            "max_gain_observation_complete": False, "max_drawdown_observation_complete": False,
            "observation_status": "error", "observation_bars": 0,
            "observation_required_bars": 20, "subsequent_limit_ups": 0,
            "subsequent_limit_ups_complete": False, "fwd_bars": 0,
            "tradable": False, "entry_status": "error", "entry_note": msg,
            "entry_date": None, "entry_price_qfq": None,
            "b5": None, "b10": None, "b20": None,
            "b_status": {str(h): "error" for h in B_HORIZONS},
            "forward_error": msg,
        }

    def _forward(self, code: str, i: int) -> dict[str, Any]:
        try:
            return compute_forward(
                code, i, self.dates, self.raw.get(code) or [], self.adj.get(code) or [],
                self.lim.get(code) or [], trade_statuses=self._trade_statuses(code),
            )
        except Exception as exc:  # noqa: BLE001
            return self._error_forward(exc)

    def history(self, params: Mapping[str, Any]) -> dict[str, Any]:
        p = normalize_screen_params(params)
        key = ("history", tuple(sorted(p.items())))
        with self.lock:
            cached = self._cache.get(key)
            if cached is not None:
                return cached
        fr, fb = int(p["friction_days"]), int(p["first_board_days"])
        start_i = max(fr, fb)
        signals: list[dict[str, Any]] = []
        daily: list[dict[str, Any]] = []
        signal_dates: set[int] = set()
        eligible_dates = list(range(start_i, self.D)) if start_i < self.D else []
        for i in range(self.D):
            d = self.dates[i]
            hit_codes = [c for c in sorted(self.hit_limits_by_date.get(d, [])) if self._in_universe(c, i)]
            sealed_count = sum(1 for c in self.sealed_limits_by_date.get(d, []) if self._in_universe(c, i))
            sig_count = 0
            if i >= start_i:
                for code in hit_codes:
                    ev = self.evaluate_stock(code, i, p)
                    if ev is None or not ev["eligible"]:
                        continue
                    sig_count += 1
                    signal_dates.add(i)
                    fw = self._forward(code, i)
                    m = ev["metrics"]
                    signals.append({
                        "code": code, "name": ev["name"], "trade_date": d, "date_index": i,
                        "close": m["close"], "pct_change": m["pct_change"], "r30": m["r30"],
                        "avg_turnover": m["avg_turnover"], "turnover_today": m["turnover_today"],
                        "amount": m["amount"], "limit_count": m["limit_count"],
                        "hit_limit_up": ev.get("hit_limit_up"), "closed_at_limit": ev.get("closed_at_limit"),
                        "sealed_limit_up": ev.get("sealed_limit_up"),
                        "sealing_status": (ev.get("sealing") or {}).get("sealing_status"),
                        "lr_slope_30": m.get("lr_slope_30"), "lr_slope_30_pct": m.get("lr_slope_30_pct"),
                        "close_std_30": m.get("close_std_30"), "close_std_30_pct": m.get("close_std_30_pct"),
                        "vol_ratio_30": m.get("vol_ratio_30"), "amount_ratio_30": m.get("amount_ratio_30"),
                        **fw,
                    })
            daily.append({"trade_date": d, "limit_up_count": len(hit_codes),
                          "sealed_limit_up_count": sealed_count, "signal_count": sig_count})

        fw_summary = summarize_forward(signals)
        a_stats = fw_summary["a_stats"]
        b_stats = fw_summary["b_stats"]
        histograms: dict[str, list[dict[str, Any]]] = {}
        for h in FORWARD_HORIZONS:
            histograms[f"r{h}"] = _histogram(
                [s[f"r{h}"] for s in signals if s[f"r{h}"] is not None and s["a_status"].get(str(h)) == "complete"])
        sig_sorted = sorted(signals, key=lambda s: (s["trade_date"], s["code"]), reverse=True)
        eligible_count = len(eligible_dates)
        result = {
            "params": p, "window_start": self.window_start, "trade_date": self.trade_date,
            "eligible_dates": eligible_count, "min_ready_date": self.dates[start_i] if start_i < self.D else None,
            "signal_count": len(signals), "signal_date_count": len(signal_dates),
            "tradable_count": fw_summary["tradable_count"], "blocked": fw_summary["blocked"],
            "entry_status_counts": fw_summary["entry_status_counts"],
            "a_status_counts": fw_summary["a_status_counts"], "b_status_counts": fw_summary["b_status_counts"],
            "forward_error_count": sum(1 for s in signals if s.get("forward_error")),
            "evaluation_error_count": sum(1 for s in signals if s.get("evaluation_error")),
            "a_stats": a_stats, "b_stats": b_stats, "daily": daily,
            "histograms": histograms, "signals": sig_sorted,
            "overall": {
                "avg_r30": agg_stats([s["r30"] for s in signals])["avg"],
                "avg_turnover": agg_stats([s["avg_turnover"] for s in signals])["avg"],
                "avg_close": agg_stats([s["close"] for s in signals])["avg"],
            },
            "notes": [
                f"当前数据窗口 {self.window_start} ~ {self.trade_date} 共 {self.D} 个交易日，"
                f"完成 {fr} 日历史条件需前置 {max(fr, fb)} 日，可回放日期 {eligible_count} 天；"
                "样本量很小，仅用于理解规则与数据，不构成投资建议或回测结论。",
                "核心涨停口径 hit_limit_up = 收盘价达到涨停价（closed_at_limit）；同花顺官方涨停池仅作为封板验证（sealed_limit_up）。",
                "A 口径：信号当日收盘价为基准，未来 1/5/10/20 个交易日收盘收益；仅完整周期（窗口足够且区间无停牌/缺失）计入对应统计。",
                "B 口径：次日未一字涨停、未停牌/缺失且有行情时，假设次日开盘价买入；持有 h 个交易日后按信号日 i+h 收盘卖出。",
                "最大浮盈/最大回撤为未来 20 个交易日观察，仅“观察完整”的样本进入完整统计；不完整样本保留数值并标记状态。",
                "历史评估按信号日及之前数据独立检查，未来日期的数据质量异常不会影响过去信号；历史入池使用 stock_status_history 当日状态。",
            ],
        }
        with self.lock:
            self._cache_put(key, result)
        return result

    # ----------------------------------------------------------- history date / export
    def history_date(self, trade_date: str, params: Mapping[str, Any]) -> dict[str, Any]:
        """按交易日期查询当天筛选结果、参数、历史入选股票、5/10/20 日表现与数据完整性。"""
        p = normalize_screen_params(params)
        sc = self.screen(trade_date, p)
        i = sc["date_index"]
        results: list[dict[str, Any]] = []
        for ev in list(sc["selected"]) + list(sc["rejects"]):
            item = dict(ev)
            item["selected"] = bool(ev.get("eligible"))
            item["forward"] = self._forward(ev["code"], i)
            results.append(item)
        selected = [r for r in results if r["selected"]]
        forward_completeness: dict[str, Any] = {}
        for h in (5, 10, 20):
            a_counts = Counter(r["forward"]["a_status"].get(str(h), "missing") for r in results)
            sel_a_counts = Counter(r["forward"]["a_status"].get(str(h), "missing") for r in selected)
            sel_b_counts = Counter(r["forward"]["b_status"].get(str(h), "missing") for r in selected)
            forward_completeness[str(h)] = {
                "all_a_status_counts": dict(a_counts),
                "selected_a_status_counts": dict(sel_a_counts),
                "selected_b_status_counts": dict(sel_b_counts),
                "selected_a_complete": sel_a_counts.get("complete", 0),
                "selected_b_complete": sel_b_counts.get("complete", 0),
                "selected_total": len(selected),
            }
        data_complete = {
            "run_status": self.run.get("status"), "run_data_ready": bool(self.run.get("data_ready")),
            "target_date_coverage": self.run.get("target_date_coverage"),
            "history_ready": bool(sc["history_ready"]),
            "candidate_count": len(results),
            "asof_data_ok_count": sum(1 for ev in results if ev.get("checks", {}).get("data")),
            "evaluation_error_count": sc["summary"].get("evaluation_error_count", 0),
            "selected_count": len(selected),
            "selected_asof_data_ok": all(ev.get("checks", {}).get("data") for ev in selected) if selected else None,
            "forward": forward_completeness,
        }
        return {
            "trade_date": trade_date, "date_index": i, "params": p,
            "history_ready": sc["history_ready"], "history_note": sc["history_note"],
            "min_ready_date": sc["min_ready_date"],
            "summary": sc["summary"], "reject_counts": sc["reject_counts"], "top_reasons": sc["top_reasons"],
            "selected": selected, "results": results, "data_complete": data_complete,
        }

    @staticmethod
    def _condition_status_map(ev: Mapping[str, Any]) -> dict[str, str]:
        out: dict[str, str] = {}
        for c in ev.get("conditions", []):
            if c.get("unknown"):
                out[c["key"]] = "未知"
            else:
                out[c["key"]] = "通过" if c.get("passed") else "未通过"
        return out

    @staticmethod
    def _first_board_text(ev: Mapping[str, Any]) -> str:
        conds = {c["key"]: c for c in ev.get("conditions", [])}
        c = conds.get("first_board")
        if c is None:
            return ""
        if c.get("unknown"):
            return "未知"
        return "是" if c.get("passed") else "否"

    @staticmethod
    def _csv_text(writer_fn: Any) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        class SafeWriter:
            def writerow(self, row):
                return writer.writerow([
                    "'" + value if isinstance(value, str) and
                    (value.lstrip().startswith(("=", "+", "-", "@")) or value.startswith(("\t", "\r", "\n")))
                    else value for value in row
                ])
        writer_fn(SafeWriter())
        return "﻿" + buf.getvalue()

    def export_pool_csv(self, trade_date: str, params: Mapping[str, Any], scope: str = "all") -> str:
        p = normalize_screen_params(params)
        sc = self.screen(trade_date, p)
        evs = list(sc["selected"]) if scope == "selected" else list(sc["selected"]) + list(sc["rejects"])
        header = [
            "交易日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)",
            "首板判断", "涨停日期", "入选", "未通过项数",
            "价格条件", "首板条件", "振幅比条件", "换手率条件", "跳空条件", "数据条件",
            "规则触板closed", "官方封板sealed", "核心涨停hit",
            "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
        ]

        def write(w: Any) -> None:
            w.writerow(header)
            for ev in evs:
                m = ev.get("metrics") or {}
                cs = self._condition_status_map(ev)
                w.writerow([
                    ev.get("trade_date"), ev.get("code"), ev.get("name"), m.get("close"), m.get("pct_change"),
                    m.get("r30"), m.get("avg_turnover"), self._first_board_text(ev), ev.get("trade_date"),
                    "是" if ev.get("eligible") else "否", ev.get("fail_count"),
                    cs.get("price", ""), cs.get("first_board", ""), cs.get("range", ""),
                    cs.get("turnover", ""), cs.get("gap", ""), cs.get("data", ""),
                    ev.get("closed_at_limit"), ev.get("sealed_limit_up"), 1 if ev.get("hit_limit_up") else 0,
                    m.get("lr_slope_30_pct"), m.get("close_std_30_pct"), m.get("vol_ratio_30"), m.get("amount_ratio_30"),
                ])
        return self._csv_text(write)

    def _history_row(self, s: Mapping[str, Any], selected: bool | None = None) -> list[Any]:
        row: list[Any] = []
        if selected is not None:
            row.append("是" if selected else "否")
        row.extend([
            s.get("trade_date"), s.get("code"), s.get("name"), s.get("close"), s.get("pct_change"),
            s.get("r30"), s.get("avg_turnover"), s.get("limit_count"),
            s.get("hit_limit_up"), s.get("sealed_limit_up"), s.get("sealing_status"),
            s.get("lr_slope_30_pct"), s.get("close_std_30_pct"), s.get("vol_ratio_30"), s.get("amount_ratio_30"),
            s.get("r5"), s.get("r10"), s.get("r20"),
            s.get("a_status", {}).get("5"), s.get("a_status", {}).get("10"), s.get("a_status", {}).get("20"),
            s.get("b5"), s.get("b10"), s.get("b20"),
            s.get("b_status", {}).get("5"), s.get("b_status", {}).get("10"), s.get("b_status", {}).get("20"),
            s.get("entry_status"), s.get("entry_note"),
            s.get("max_gain"), s.get("max_gain_observation_complete"),
            s.get("max_drawdown"), s.get("max_drawdown_observation_complete"),
            s.get("subsequent_limit_ups"), s.get("subsequent_limit_ups_complete"),
            s.get("forward_error", ""),
        ])
        return row

    def export_history_csv(self, params: Mapping[str, Any]) -> str:
        p = normalize_screen_params(params)
        hi = self.history(p)
        header = [
            "信号日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)", "近30日涨停次数",
            "核心涨停hit", "官方封板sealed", "封板状态",
            "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
            "A_5日(%)", "A_10日(%)", "A_20日(%)", "A_5日状态", "A_10日状态", "A_20日状态",
            "B_5日(%)", "B_10日(%)", "B_20日(%)", "B_5日状态", "B_10日状态", "B_20日状态",
            "B次日买入状态", "B次日买入说明",
            "最大浮盈(%)", "最大浮盈观察完整", "最大浮亏(%)", "最大浮亏观察完整",
            "后续涨停次数", "后续涨停观察完整", "前瞻收益异常",
        ]

        def write(w: Any) -> None:
            w.writerow(header)
            for s in hi["signals"]:
                w.writerow(self._history_row(s))
        return self._csv_text(write)

    def export_history_date_csv(self, trade_date: str, params: Mapping[str, Any], scope: str = "all") -> str:
        p = normalize_screen_params(params)
        hd = self.history_date(trade_date, p)
        items = hd["selected"] if scope == "selected" else hd["results"]
        header = [
            "入选", "交易日", "股票代码", "股票名称", "收盘价", "涨跌幅(%)", "30日振幅比", "平均换手率(%)", "近30日涨停次数",
            "核心涨停hit", "官方封板sealed", "封板状态",
            "30日回归斜率(%/日)", "30日收盘标准差(%)", "量比30", "额比30",
            "A_5日(%)", "A_10日(%)", "A_20日(%)", "A_5日状态", "A_10日状态", "A_20日状态",
            "B_5日(%)", "B_10日(%)", "B_20日(%)", "B_5日状态", "B_10日状态", "B_20日状态",
            "B次日买入状态", "B次日买入说明",
            "最大浮盈(%)", "最大浮盈观察完整", "最大浮亏(%)", "最大浮亏观察完整",
            "后续涨停次数", "后续涨停观察完整", "前瞻收益异常",
            "价格条件", "首板条件", "振幅比条件", "换手率条件", "跳空条件", "数据条件",
        ]

        def write(w: Any) -> None:
            w.writerow(header)
            for ev in items:
                m = ev.get("metrics") or {}
                fw = ev.get("forward") or {}
                merged = {
                    "trade_date": ev.get("trade_date"), "code": ev.get("code"), "name": ev.get("name"),
                    "close": m.get("close"), "pct_change": m.get("pct_change"), "r30": m.get("r30"),
                    "avg_turnover": m.get("avg_turnover"), "limit_count": m.get("limit_count"),
                    "hit_limit_up": ev.get("hit_limit_up"), "sealed_limit_up": ev.get("sealed_limit_up"),
                    "sealing_status": (ev.get("sealing") or {}).get("sealing_status"),
                    "lr_slope_30_pct": m.get("lr_slope_30_pct"), "close_std_30_pct": m.get("close_std_30_pct"),
                    "vol_ratio_30": m.get("vol_ratio_30"), "amount_ratio_30": m.get("amount_ratio_30"),
                    **fw,
                }
                cs = self._condition_status_map(ev)
                row = self._history_row(merged, selected=bool(ev.get("selected")))
                row.extend([cs.get("price", ""), cs.get("first_board", ""), cs.get("range", ""),
                            cs.get("turnover", ""), cs.get("gap", ""), cs.get("data", "")])
                w.writerow(row)
        return self._csv_text(write)

    # ----------------------------------------------------------- meta / overview / quality
    def meta(self) -> dict[str, Any]:
        stock_list = [{"code": c, "name": s["name"], "exchange": s["exchange"]} for c, s in self.stocks.items()]
        return {
            "app": APP_NAME, "version": APP_VERSION, "phase": PHASE_NAME,
            "run": self._run_payload(),
            "dates": self.dates, "trade_date": self.trade_date, "window_start": self.window_start,
            "stock_count": len(self.stocks), "universe_count": self.target_universe_count,
            "stocks": stock_list,
            "default_params": dict(SCREEN_DEFAULT), "param_limits": {k: list(v) for k, v in SCREEN_LIMITS.items()},
            "condition_order": list(WEB_CONDITION_ORDER),
            "metric_definitions": {
                "hit_limit_up": "核心涨停口径：收盘价达到涨停价 closed_at_limit",
                "closed_at_limit": "规则口径：收盘价达到按交易所规则及官方价格计算的涨停价",
                "sealed_limit_up": "封板验证口径：同花顺官方涨停池是否收录（未校验日期为空）",
                "research_indicators": "30日线性回归斜率/收盘价标准差/量比/额比，基于信号日前30个交易日，暂不参与硬性筛选",
            },
        }

    def _run_payload(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id, "trade_date": self.trade_date, "window_start": self.window_start,
            "status": self.run.get("status"), "started_at": self.run.get("started_at"),
            "finished_at": self.run.get("finished_at"), "data_ready": self.run.get("data_ready"),
            "target_stocks": self.run.get("target_stocks"), "succeeded_stocks": self.run.get("succeeded_stocks"),
            "failed_stocks": self.run.get("failed_stocks"), "target_date_stocks": self.run.get("target_date_stocks"),
            "target_date_coverage": self.run.get("target_date_coverage"),
            "provider_raw": self.run.get("provider_raw"), "is_full_run": self.run.get("is_full_run"),
            "report_path": self.run.get("report_path"),
        }

    def overview(self, params: Mapping[str, Any] | None = None) -> dict[str, Any]:
        p = normalize_screen_params(params or SCREEN_DEFAULT)
        target = self.screen(self.trade_date, p)
        hist = self.history(p)
        latest_signals = hist["signals"][:8]
        level = "good" if target["summary"]["selected_count"] > 0 else "neutral"
        insights: list[str] = []
        s = target["summary"]
        insights.append(
            f"{self.trade_date} 核心口径收盘涨停 {s['total_limit_up']} 只（其中官方涨停池封板确认 {s['sealed_limit_count']} 只），"
            + (f"按当前默认规则有 {s['selected_count']} 只进入异常涨停池。" if s["selected_count"] else
               "在默认规则下没有个股同时满足全部条件——这属于严格筛选下的正常结果，可在「异常涨停池」页调整参数观察各条件如何逐步过滤。")
        )
        if target["top_reasons"]:
            insights.append("当日被筛除股票的主要未通过条件：" + "、".join(
                f"{r['label']}（{r['count']} 只）" for r in target["top_reasons"]) + "。")
        r5 = hist["a_stats"]["r5"]
        if r5["n"]:
            insights.append(
                f"在当前 {self.window_start} ~ {self.trade_date} 数据窗口内，规则共产生 {hist['signal_count']} 个历史信号"
                f"（覆盖 {hist['signal_date_count']} 个交易日）；A 口径完整样本持有 5 日平均收益 {r5['avg']}%、"
                f"上涨占比 {r5['win_rate']}%（n={r5['n']}，仅完整周期样本），统计意义有限。")
        insights.append(
            "数据正确性：首板遇到未知历史涨停状态会标记未知；前瞻收益 5/10/20 日分别验证数据完整性；"
            "历史 ST 未知不冒充；次日涨停状态未知不认定 B 口径可交易。"
        )
        run = self._run_payload()
        latest_update_at = run.get("finished_at") or run.get("started_at")
        collection_status = {
            "status": run.get("status"), "label": STATUS_LABELS.get(run.get("status"), run.get("status")),
            "data_ready": bool(run.get("data_ready")),
            "coverage": run.get("target_date_coverage"),
            "finished_at": run.get("finished_at"), "started_at": run.get("started_at"),
            "provider_raw": run.get("provider_raw"),
        }
        return {
            "run": run, "trade_date": self.trade_date, "window_start": self.window_start,
            "latest_update_at": latest_update_at, "collection_status": collection_status,
            "days": self.D, "universe_count": self.target_universe_count,
            "params": p,
            "target": {
                "date": self.trade_date,
                "official_limit_count": s["sealed_limit_count"], "hit_limit_count": s["hit_limit_up_count"],
                "selected_count": s["selected_count"],
                "rejected_count": s["rejected_count"], "top_reasons": target["top_reasons"],
                "stages": target["stages"], "day_avg_turnover": s["avg_turnover_day"],
                "evaluation_error_count": s.get("evaluation_error_count", 0),
            },
            "today_limit_up_count": s["hit_limit_up_count"],
            "today_selected_count": s["selected_count"],
            "today_selected": target["selected"],
            "latest_signals": latest_signals,
            "history": {
                "signal_count": hist["signal_count"], "signal_date_count": hist["signal_date_count"],
                "eligible_dates": hist["eligible_dates"], "tradable_count": hist["tradable_count"],
                "a_stats": hist["a_stats"], "b_stats": hist["b_stats"],
            },
            "daily": hist["daily"],
            "quality": {
                "errors": len(self.error_codes),
                "warnings": sum(g["count"] for g in self.issue_groups if g["severity"] == "warning"),
                "issue_groups": self.issue_groups,
            },
            "sources": {"raw": self.sources_raw, "adjusted": self.sources_adj},
            "pool_verification": self.pool_verification,
            "seal_stats": self._seal_stats,
            "daily_auto": self.daily_status,
            "insights": insights, "level": level,
        }

    def quality(self) -> dict[str, Any]:
        checks = []
        for r in self.summary_rows:
            checks.append({
                "check_name": r["check_name"],
                "title": CHECK_TITLES.get(r["check_name"]) or CHECK_SPECS.get(r["check_name"], {}).get("title") or r["check_name"],
                "severity": r["severity"], "passed": bool(r["passed"]) if r.get("passed") is not None else None,
                "message": r["message"], "metric_value": r.get("metric_value"),
                "expected": CHECK_SPECS.get(r["check_name"], {}).get("expected") or r.get("expected") or "",
            })
        return {
            "run": self._run_payload(), "window_start": self.window_start, "trade_date": self.trade_date,
            "checks": checks, "issue_groups": self.issue_groups,
            "error_stock_count": len(self.error_codes),
            "affected_stock_count": len(self.issues_by_code),
            "pool_verification": self.pool_verification,
            "seal_stats": self._seal_stats,
            "sources": {"raw": self.sources_raw, "adjusted": self.sources_adj,
                        "providers": self.providers_info},
            "table_counts": self.table_counts, "limitations": LIMITATIONS,
            "error_stocks": [{"code": c, "name": self.stocks.get(c, {}).get("name", ""),
                              "issues": [x["message"] for x in self.issues_by_code[c] if x["severity"] == "error"]}
                             for c in sorted(self.error_codes)],
        }

    # ----------------------------------------------------------- stock_detail
    def stock_detail(self, code: str, trade_date: str | None, params: Mapping[str, Any]) -> dict[str, Any]:
        if code not in self.stocks:
            raise ValueError(f"未找到股票 {code}（仅支持数据库内的沪深主板股票）")
        p = normalize_screen_params(params)
        date_str = trade_date or self.trade_date
        if date_str not in self.date_idx:
            date_str = self.trade_date
        idx = self.date_idx[date_str]
        raw_arr = self.raw[code]
        adj_arr = self.adj[code]
        lim_arr = self.lim[code]
        closes_raw: list[float | None] = []
        closes_qfq: list[float | None] = []
        raw_chart: list[list[float] | None] = []
        qfq_chart: list[list[float] | None] = []
        volume: list[float | None] = []
        amount: list[float | None] = []
        turnover: list[float | None] = []
        pct: list[float | None] = []
        limit_flags: list[int] = []
        computed_flags: list[int] = []
        sealed_flags: list[int] = []
        sealing_statuses: list[str | None] = []
        limit_prices: list[float | None] = []
        pending_flags: list[bool] = []
        limit_dates: list[str] = []
        sealed_limit_dates: list[str] = []
        for i in range(self.D):
            r = raw_arr[i]
            a = adj_arr[i]
            l = lim_arr[i]
            if r is not None:
                ro, rh, rl, rc = (safe_float(r[k]) for k in (0, 1, 2, 3))
                raw_chart.append([ro, rc, rl, rh] if None not in (ro, rh, rl, rc) else None)
                closes_raw.append(rc)
                volume.append(safe_float(r[6]))
                amount.append(safe_float(r[7]))
                turnover.append(safe_float(r[8]))
                pct.append(safe_float(r[9]))
                pending_flags.append(str(r[5] or "").endswith("pending"))
            else:
                raw_chart.append(None)
                closes_raw.append(None)
                volume.append(None)
                amount.append(None)
                turnover.append(None)
                pct.append(None)
                pending_flags.append(False)
            if a is not None:
                ao, ah, al, ac = (safe_float(a[k]) for k in (0, 1, 2, 3))
                qfq_chart.append([ao, ac, al, ah] if None not in (ao, ah, al, ac) else None)
                closes_qfq.append(ac)
            else:
                qfq_chart.append(None)
                closes_qfq.append(None)
            if l is not None:
                hit = 1 if l[LIM_HIT] == 1 else 0
                closed = 1 if l[LIM_CLOSED] == 1 else 0
                sealed = l[LIM_SEALED]
                limit_flags.append(hit)
                computed_flags.append(closed)
                sealed_flags.append(1 if sealed == 1 else (0 if sealed == 0 else -1))
                limit_prices.append(l[LIM_UP_PRICE])
                if hit:
                    limit_dates.append(self.dates[i])
                if sealed == 1:
                    sealed_limit_dates.append(self.dates[i])
            else:
                limit_flags.append(0)
                computed_flags.append(0)
                sealed_flags.append(-1)
                limit_prices.append(None)
            seal_rec = self.seals.get((code, i))
            sealing_statuses.append(seal_rec.get("sealing_status") if seal_rec else None)

        def ma_series(src: list[float | None], n: int) -> list[float | None]:
            out: list[float | None] = []
            for i in range(len(src)):
                if i < n - 1:
                    out.append(None)
                    continue
                window = src[i - n + 1: i + 1]
                if any(v is None for v in window):
                    out.append(None)
                else:
                    out.append(round(sum(v for v in window if v is not None) / n, 3))
            return out

        ev = self.evaluate_stock(code, idx, p)
        issues = self.issues_by_code.get(code, [])
        l_at = lim_arr[idx]
        status_at = self._status_at(code, idx)
        stock_public = {**self.stocks[code], "name_at_date": status_at["name"]}
        fwd = self._forward(code, idx)
        recent_limit_records: list[dict[str, Any]] = []
        for j in range(max(0, idx - 29), idx + 1):
            lj = lim_arr[j]
            if lj is None:
                continue
            hit_j = lj[LIM_HIT] == 1
            closed_j = lj[LIM_CLOSED] == 1
            sealed_j = lj[LIM_SEALED] == 1
            if not (hit_j or closed_j or sealed_j):
                continue
            rj = raw_arr[j]
            seal_j = self.seals.get((code, j))
            recent_limit_records.append({
                "trade_date": self.dates[j],
                "close": round(safe_float(rj[3]), 2) if rj is not None and safe_float(rj[3]) is not None else None,
                "pct_change": round(safe_float(rj[9]), 2) if rj is not None and safe_float(rj[9]) is not None else None,
                "hit_limit_up": hit_j, "closed_at_limit": closed_j, "sealed_limit_up": lj[LIM_SEALED],
                "limit_up_price": lj[LIM_UP_PRICE], "sealing_status": seal_j.get("sealing_status") if seal_j else None,
                "open_num": seal_j.get("open_num") if seal_j else None,
                "limit_up_type": seal_j.get("limit_up_type") if seal_j else None,
            })
        recent_limit_records.reverse()
        return {
            "stock": stock_public,
            "trade_date": date_str, "date_index": idx,
            "dates": self.dates,
            "chart": {
                "raw": raw_chart, "qfq": qfq_chart,
                "ma5_raw": ma_series(closes_raw, 5), "ma10_raw": ma_series(closes_raw, 10),
                "ma20_raw": ma_series(closes_raw, 20), "ma5_qfq": ma_series(closes_qfq, 5),
                "ma10_qfq": ma_series(closes_qfq, 10), "ma20_qfq": ma_series(closes_qfq, 20),
                "volume": volume, "amount": amount, "turnover": turnover, "pct": pct,
                "limit_flags": limit_flags, "computed_flags": computed_flags,
                "sealed_flags": sealed_flags, "sealing_status": sealing_statuses,
                "limit_prices": limit_prices, "pending_flags": pending_flags,
            },
            "limit_dates": limit_dates,
            "sealed_limit_dates": sealed_limit_dates,
            "recent_limit_records": recent_limit_records,
            "recent_limit_record_count": len(recent_limit_records),
            "forward": fwd,
            "issues": issues,
            "evaluation": ev,
            "status_at_date": status_at,
            "at_date": {
                "has_bar": raw_arr[idx] is not None,
                "hit_limit_up": bool(l_at is not None and l_at[LIM_HIT] == 1),
                "closed_at_limit": bool(l_at is not None and l_at[LIM_CLOSED] == 1),
                "sealed_limit_up": (None if l_at is None else l_at[LIM_SEALED]),
                "is_limit_up": bool(l_at is not None and l_at[LIM_HIT] == 1),  # 新核心口径兼容字段
                "legacy_is_limit_up": bool(l_at is not None and l_at[LIM_LEGACY_IS_LIMIT] == 1),
                "computed_is_limit_up": bool(l_at is not None and l_at[LIM_CLOSED] == 1),
                "pool_verified": bool(l_at is not None and l_at[LIM_VERIFIED] == 1),
                "limit_up_price": l_at[LIM_UP_PRICE] if l_at is not None else None,
                "limit_pct": l_at[LIM_PCT] if l_at is not None else None,
                "is_limit_up_source": l_at[LIM_SOURCE] if l_at is not None else None,
                "sealing": self.seals.get((code, idx)),
            },
            "params": p,
        }


def _histogram(values: Sequence[float]) -> list[dict[str, Any]]:
    edges = [(-1e9, -20.0, "≤-20%"), (-20.0, -15.0, "-20~-15%"), (-15.0, -10.0, "-15~-10%"),
             (-10.0, -5.0, "-10~-5%"), (-5.0, 0.0, "-5~0%"), (0.0, 5.0, "0~5%"),
             (5.0, 10.0, "5~10%"), (10.0, 15.0, "10~15%"), (15.0, 20.0, "15~20%"), (20.0, 1e9, "≥20%")]
    out = []
    for lo, hi, label in edges:
        if lo <= -1e8:
            cnt = sum(1 for v in values if v < hi)
        elif hi >= 1e8:
            cnt = sum(1 for v in values if v >= lo)
        else:
            cnt = sum(1 for v in values if lo <= v < hi)
        out.append({"label": label, "count": cnt})
    return out
