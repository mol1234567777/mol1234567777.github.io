# -*- coding: utf-8 -*-
"""游资启动模型：把游资历史复盘习惯抽象为可每日执行的量化筛选模型。

模型来源：`data/hot_money/hot_money.db` 中沪深主板非 ST 典型游资票（256 只、273 段行情）
的上涨起点/启动日统计规律；每日使用主数据库（`data/database.db`）的官方日线、涨停口径与
历史状态，在收盘后筛选当日“启动信号”股票，并按交易日把结果收集到
`data/hot_money_model.db`（不修改主库 schema，不影响原异常涨停策略核心参数）。

模型版本：hot-launch-v1.0（沪深主板 60/00，排除 ST/退市整理/创业板/科创板）。
"""
from __future__ import annotations

import bisect
import json
import os
import re
import sqlite3
import time
from collections import defaultdict
from datetime import date
from pathlib import Path
from statistics import median
from typing import Any, Iterable, Mapping, Sequence

from utils import now_iso, safe_float

MODEL_NAME = "游资启动模型"
MODEL_VERSION = "hot-launch-v1.0"
DEFAULT_TOP_N = 8
DEFAULT_MIN_SCORE = 70.0
HOT_MODEL_DB_NAME = "hot_money_model.db"

_ST_STOCK_RE = re.compile(r"ST|退", re.IGNORECASE)
_MAIN_BOARD_RE = re.compile(r"^(60|00)\d{4}$")

# 历史游资习惯（来自 256 只沪深主板非 ST 游资票 / 273 段上涨行情统计；缺失 hot_money.db 时作为内置口径）
DEFAULT_HABITS: dict[str, Any] = {
    "source": "内置统计（256 只沪深主板非 ST 游资票 / 273 段行情）",
    "hot_stocks": 256,
    "episodes": 273,
    "limit_up_start_pct": 74.7,
    "volume_start_pct": 69.6,
    "breakout20_pct": 65.9,
    "avg_start_volume_ratio": 2.51,
    "median_start_volume_ratio": 2.04,
    "median_start_turnover_pct": 4.8,
    "median_start_price": 5.87,
    "median_pre20_range_pct": 21.0,
    "median_pre20_gain_pct": 9.5,
    "median_breakout_pct": 0.91,
    "top_high_volume_pct": 67.8,
    "top_limit_break_pct": 85.7,
    "top_upper_shadow_pct": 28.9,
    "avg_peak_volume_ratio": 3.46,
    "median_days_to_peak": 38.0,
    "median_gain_pct": 183.67,
}

MODEL_RULES: list[dict[str, str]] = [
    {"key": "universe", "title": "股票池", "text": "仅沪深主板 60/00；剔除 ST/*ST/退市整理；上市 ≥120 天；当日正常交易"},
    {"key": "price", "title": "价格与流动性", "text": "股价 2~80 元；当日成交额 ≥8,000 万元"},
    {"key": "launch", "title": "启动信号", "text": "当日涨幅 ≥7% 或收盘涨停；收阳线（收盘>开盘）；收盘位于日内振幅上部 ≥70%"},
    {"key": "volume", "title": "量能活跃", "text": "量比（当日成交量/前5日均量）≥1.5；当日换手率 3%~25%"},
    {"key": "breakout", "title": "位置与突破", "text": "收盘距前20日最高价 ≥-3%；前20日涨幅 -20%~+30%；前20日振幅 ≤60%；前20日均换手 1%~15%"},
    {"key": "first_board", "title": "首板偏好", "text": "前20日涨停次数 ≤1（优先 0 次的首板启动，避免高位接力）"},
]

MODEL_FACTORS: list[dict[str, Any]] = [
    {"key": "launch", "name": "启动强度", "weight": 24, "desc": "涨停 24 分；涨幅≥8% 19 分；≥7% 13 分"},
    {"key": "volume", "name": "量能放大", "weight": 19, "desc": "量比≥3 19 分；≥2 17 分；≥1.5 12 分"},
    {"key": "breakout", "name": "突破力度", "weight": 19, "desc": "突破20日高点≥3% 19 分；≥0 16 分；≥-1% 13 分"},
    {"key": "turnover", "name": "换手适配", "weight": 14, "desc": "换手 4%~12% 14 分；3%~4% 或 12%~18% 10 分"},
    {"key": "base", "name": "低位整理", "weight": 10, "desc": "前20日涨幅 -5%~15% 且振幅≤35% 10 分"},
    {"key": "close", "name": "收盘强度", "weight": 9, "desc": "收盘位于日内振幅 ≥95% 9 分；≥85% 6 分"},
    {"key": "first_board", "name": "首板属性", "weight": 5, "desc": "前20日 0 次涨停 5 分；1 次涨停 1 分"},
]

RISK_RULES: list[str] = [
    "历史游资波段见顶日平均量比 3.46，67.8% 出现高位放量（量比≥2）。",
    "85.7% 的波段见顶伴随断板或跌停转折，28.9% 出现长上影。",
    "右侧转折确认：见顶后首次单日跌幅≤-7%、收盘跌破10日均线，或自最高收盘回撤≥10%。",
    "本页面只负责按模型收集每日启动日候选，不构成投资建议；高波动品种需严格控制仓位并设置止损。",
]


# ------------------------------------------------------------------ paths / schema
def hot_model_db_path(settings: Any) -> Path:
    return Path(settings.data_dir) / HOT_MODEL_DB_NAME


_SCHEMA = """
CREATE TABLE IF NOT EXISTS model_runs (
    trade_date       TEXT PRIMARY KEY,
    model_version    TEXT NOT NULL,
    generated_at     TEXT NOT NULL,
    universe_count   INTEGER NOT NULL DEFAULT 0,
    qualified_count  INTEGER NOT NULL DEFAULT 0,
    picked_count     INTEGER NOT NULL DEFAULT 0,
    top_n            INTEGER NOT NULL DEFAULT 8,
    min_score        REAL NOT NULL DEFAULT 70,
    avg_score        REAL,
    top_score        REAL
);
CREATE TABLE IF NOT EXISTS model_picks (
    trade_date         TEXT NOT NULL,
    stock_code         TEXT NOT NULL,
    rank               INTEGER NOT NULL DEFAULT 0,
    name               TEXT,
    board              TEXT,
    close              REAL,
    pct_change         REAL,
    is_limit_up        INTEGER NOT NULL DEFAULT 0,
    turnover_pct       REAL,
    volume_ratio       REAL,
    breakout_pct       REAL,
    gain20_pct         REAL,
    range20_pct        REAL,
    avg_turnover20     REAL,
    close_pos_pct      REAL,
    prior_limit_count  INTEGER NOT NULL DEFAULT 0,
    amount_yuan        REAL,
    score              REAL NOT NULL DEFAULT 0,
    factors_json       TEXT,
    reasons_json       TEXT,
    created_at         TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE TABLE IF NOT EXISTS model_meta (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_model_picks_code ON model_picks(stock_code);
"""


def ensure_model_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(_SCHEMA)


def _connect_model(settings: Any) -> sqlite3.Connection:
    path = hot_model_db_path(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    ensure_model_schema(conn)
    return conn


# ------------------------------------------------------------------ habits
def derive_habits(settings: Any) -> dict[str, Any]:
    """从游资票历史复盘库实时提取习惯统计；不存在或读取失败时回退内置口径。"""
    habits = dict(DEFAULT_HABITS)
    hot_db = Path(settings.data_dir) / "hot_money" / "hot_money.db"
    if not hot_db.exists():
        return habits
    try:
        conn = sqlite3.connect(str(hot_db), timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            eps = [dict(r) for r in conn.execute(
                "SELECT e.* FROM episodes e WHERE (e.stock_code LIKE '60%' OR e.stock_code LIKE '00%') "
                "AND e.stock_name NOT LIKE '%ST%' AND e.stock_name NOT LIKE '%退%'").fetchall()]
            n_hot = conn.execute(
                "SELECT COUNT(*) FROM stocks WHERE is_hot_money=1 AND (stock_code LIKE '60%' OR stock_code LIKE '00%') "
                "AND stock_name NOT LIKE '%ST%' AND stock_name NOT LIKE '%退%'").fetchone()[0]
        finally:
            conn.close()
        if not eps:
            return habits

        def pct_of(cond: Any) -> float:
            return round(sum(1 for e in eps if cond(e)) / len(eps) * 100, 1)

        def med(vals: Iterable[Any]) -> float:
            xs = [float(v) for v in vals if safe_float(v) is not None]
            return round(median(xs), 2) if xs else 0.0

        def mean(vals: Iterable[Any]) -> float:
            xs = [float(v) for v in vals if safe_float(v) is not None]
            return round(sum(xs) / len(xs), 2) if xs else 0.0

        habits.update({
            "source": f"游资票历史复盘库（{int(n_hot)} 只沪深主板非 ST 游资票 / {len(eps)} 段行情）",
            "hot_stocks": int(n_hot),
            "episodes": len(eps),
            "limit_up_start_pct": pct_of(lambda e: "涨停启动" in str(e.get("start_pattern") or "")),
            "volume_start_pct": pct_of(lambda e: "放量" in str(e.get("start_pattern") or "")),
            "breakout20_pct": pct_of(lambda e: "突破20日新高" in str(e.get("start_pattern") or "")),
            "avg_start_volume_ratio": mean(e.get("start_volume_ratio") for e in eps),
            "median_start_volume_ratio": med(e.get("start_volume_ratio") for e in eps),
            "median_start_turnover_pct": med(e.get("start_turnover_pct") for e in eps),
            "median_start_price": med(e.get("start_price") for e in eps),
            "top_high_volume_pct": pct_of(lambda e: "高位放量" in str(e.get("top_pattern") or "")),
            "top_limit_break_pct": pct_of(lambda e: "断板" in str(e.get("top_pattern") or "") or "跌停转折" in str(e.get("top_pattern") or "")),
            "top_upper_shadow_pct": pct_of(lambda e: "长上影" in str(e.get("top_pattern") or "")),
            "avg_peak_volume_ratio": mean(e.get("peak_volume_ratio") for e in eps),
            "median_days_to_peak": med(e.get("days_to_peak") for e in eps),
            "median_gain_pct": med(e.get("gain_pct") for e in eps),
        })
    except Exception:  # noqa: BLE001 - 统计失败不影响模型筛选
        return dict(DEFAULT_HABITS)
    return habits


# ------------------------------------------------------------------ screening
def _is_main_board(code: str) -> bool:
    return bool(_MAIN_BOARD_RE.match(str(code or "")))


def _has_st_name(name: Any) -> bool:
    return bool(_ST_STOCK_RE.search(str(name or "")))


def _listed_days_ok(list_date: Any, trade_date: str, min_days: int = 120) -> bool:
    if not list_date:
        return True
    try:
        return (date.fromisoformat(trade_date) - date.fromisoformat(str(list_date)[:10])).days >= min_days
    except Exception:  # noqa: BLE001
        return True


def _score_from_metrics(*, pct: float, limit: int, vr: float, brk20: float, turn: float,
                        gain20: float, range20: float, close_pos: float, prior_limit: int) -> tuple[float, dict[str, float]]:
    """按七项因子打分，满分 100；返回 (总分, 各因子得分)。"""
    s_launch = 24.0 if limit == 1 else (19.0 if pct >= 8.0 else 13.0)
    s_volume = 19.0 if vr >= 3.0 else (17.0 if vr >= 2.0 else 12.0)
    s_breakout = 19.0 if brk20 >= 3.0 else (16.0 if brk20 >= 0.0 else (13.0 if brk20 >= -1.0 else 8.0))
    s_turnover = 14.0 if 4.0 <= turn <= 12.0 else (10.0 if (3.0 <= turn < 4.0 or 12.0 < turn <= 18.0) else 5.0)
    if -5.0 <= gain20 <= 15.0 and range20 <= 35.0:
        s_base = 10.0
    elif -10.0 <= gain20 <= 25.0:
        s_base = 6.0
    else:
        s_base = 3.0
    s_close = 9.0 if close_pos >= 95.0 else (6.0 if close_pos >= 85.0 else 3.0)
    s_first = 5.0 if prior_limit == 0 else 1.0
    factors = {
        "launch": s_launch, "volume": s_volume, "breakout": s_breakout,
        "turnover": s_turnover, "base": s_base, "close": s_close, "first_board": s_first,
    }
    return round(sum(factors.values()), 1), factors


def _build_reasons(*, pct: float, limit: int, vr: float, brk20: float, turn: float,
                   gain20: float, range20: float, close_pos: float, prior_limit: int) -> list[str]:
    reasons: list[str] = []
    if limit == 1:
        reasons.append("涨停启动")
    else:
        reasons.append(f"强势启动 +{pct:.1f}%")
    reasons.append(f"量比 {vr:.2f} 放量")
    if brk20 >= 0:
        reasons.append(f"突破20日新高 +{brk20:.1f}%")
    else:
        reasons.append(f"逼近20日新高（距高点 {abs(brk20):.1f}%）")
    reasons.append(f"换手 {turn:.1f}% 活跃")
    reasons.append(f"前20日 +{gain20:.1f}% / 振幅 {range20:.0f}%")
    if close_pos >= 90:
        reasons.append("收于日内高位")
    reasons.append("20日内首板" if prior_limit == 0 else f"20日内第 {prior_limit + 1} 个涨停")
    return reasons


def _load_market_snapshot(db_path: Path) -> dict[str, Any]:
    """加载主库日线/基础信息，供单日或历史回填筛选复用。"""
    if not Path(db_path).exists():
        raise FileNotFoundError(f"主数据库不存在：{db_path}")
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        dates = [r[0] for r in conn.execute(
            "SELECT DISTINCT trade_date FROM stock_daily_adjusted ORDER BY trade_date")]
        if not dates:
            dates = [r[0] for r in conn.execute(
                "SELECT DISTINCT trade_date FROM stock_daily ORDER BY trade_date")]
        date_index = {d: i for i, d in enumerate(dates)}
        basic: dict[str, dict[str, Any]] = {}
        for r in conn.execute(
                "SELECT stock_code, name, board, list_date, is_st, is_delisting FROM stock_basic"):
            basic[r["stock_code"]] = {
                "name": r["name"], "board": r["board"], "list_date": r["list_date"],
                "is_st": int(r["is_st"] or 0), "is_delisting": int(r["is_delisting"] or 0),
            }
        by_code: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        last_close: dict[str, float] = {}
        try:
            for r in conn.execute(
                    "SELECT a.stock_code, a.trade_date, a.open, a.high, a.low, a.close, "
                    "COALESCE(a.turnover_rate_pct, d.turnover_rate_pct) AS turnover_rate_pct, "
                    "COALESCE(a.volume_shares, d.volume_shares) AS volume_shares, COALESCE(a.amount_yuan, d.amount_yuan) AS amount_yuan, "
                    "d.pct_change_pct AS pct_change_pct "
                    "FROM stock_daily_adjusted a LEFT JOIN stock_daily d "
                    "ON d.stock_code=a.stock_code AND d.trade_date=a.trade_date "
                    "ORDER BY a.stock_code, a.trade_date"):
                di = date_index.get(r["trade_date"])
                if di is None:
                    continue
                code = r["stock_code"]
                close_f = safe_float(r["close"])
                prev = last_close.get(code)
                pct = safe_float(r["pct_change_pct"])
                if pct is None and close_f is not None and prev is not None and prev > 0:
                    pct = (close_f / prev - 1.0) * 100.0
                if close_f is not None:
                    last_close[code] = close_f
                by_code[code].append((
                    di, r["open"], r["high"], r["low"], r["close"], pct,
                    r["turnover_rate_pct"], r["volume_shares"], r["amount_yuan"],
                ))
        except Exception:  # noqa: BLE001
            for r in conn.execute(
                    "SELECT stock_code, trade_date, open, high, low, close, pct_change_pct, "
                    "turnover_rate_pct, volume_shares, amount_yuan FROM stock_daily ORDER BY stock_code, trade_date"):
                di = date_index.get(r["trade_date"])
                if di is None:
                    continue
                by_code[r["stock_code"]].append((
                    di, r["open"], r["high"], r["low"], r["close"], r["pct_change_pct"],
                    r["turnover_rate_pct"], r["volume_shares"], r["amount_yuan"],
                ))
        pos_by_code: dict[str, dict[int, int]] = {}
        for code, bars in by_code.items():
            pos_by_code[code] = {int(b[0]): idx for idx, b in enumerate(bars)}
        limit_set: set[tuple[str, int]] = set()
        for r in conn.execute(
                "SELECT stock_code, trade_date FROM stock_limit_info "
                "WHERE closed_at_limit = 1 OR hit_limit_up = 1"):
            di = date_index.get(r["trade_date"])
            if di is not None:
                limit_set.add((r["stock_code"], di))
    finally:
        conn.close()
    return {
        "dates": dates, "date_index": date_index, "basic": basic,
        "bars_by_code": by_code, "pos_by_code": pos_by_code, "limit_set": limit_set,
    }


def _load_status_for_date(db_path: Path, trade_date: str) -> dict[str, tuple[Any, ...]]:
    """返回该交易日历史状态：code -> (name, is_st, is_delisting, list_status, trade_status, board)。"""
    out: dict[str, tuple[Any, ...]] = {}
    try:
        conn = sqlite3.connect(str(db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            for r in conn.execute(
                    "SELECT stock_code, stock_name, is_st, is_delisting, list_status, trade_status, board "
                    "FROM stock_status_history WHERE trade_date = ?", (trade_date,)):
                out[r["stock_code"]] = (r["stock_name"], r["is_st"], r["is_delisting"],
                                        r["list_status"], r["trade_status"], r["board"])
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - 状态表缺失时退化为 stock_basic 过滤
        return {}
    return out


def _screen_one_date(snapshot: Mapping[str, Any], db_path: Path, di: int, *,
                     top_n: int = DEFAULT_TOP_N, min_score: float = DEFAULT_MIN_SCORE) -> dict[str, Any]:
    """在给定交易日运行模型（仅使用该日及之前数据，无未来函数）。"""
    dates: list[str] = snapshot["dates"]
    trade_date = dates[di]
    basic: dict[str, dict[str, Any]] = snapshot["basic"]
    bars_by_code: Mapping[str, list[tuple[Any, ...]]] = snapshot["bars_by_code"]
    pos_by_code: Mapping[str, Mapping[int, int]] = snapshot["pos_by_code"]
    limit_set: set[tuple[str, int]] = snapshot["limit_set"]
    status_map = _load_status_for_date(db_path, trade_date)
    universe_count = 0
    qualified: list[dict[str, Any]] = []

    for code in sorted(bars_by_code):
        if not _is_main_board(code):
            continue
        bi = basic.get(code)
        if not bi:
            continue
        if bi["board"] != "主板" or bi["is_st"] or bi["is_delisting"] or _has_st_name(bi["name"]):
            continue
        st = status_map.get(code)
        if st is not None:
            sname, s_is_st, s_is_del, s_list_status, s_trade_status, s_board = st
            if (s_is_st == 1 or s_is_del == 1 or s_list_status == "pre_listing"
                    or s_trade_status in ("suspended", "missing") or _has_st_name(sname)
                    or (s_board not in (None, "", "主板"))):
                continue
        if not _listed_days_ok(bi.get("list_date"), trade_date):
            continue
        pos = pos_by_code[code]
        i = pos.get(di)
        if i is None or i < 20:
            continue
        bars = bars_by_code[code]
        b = bars[i]
        _, o, h, lo, c, pct, turn, vol, amount = b
        if not all(x is not None for x in (o, h, lo, c)) or c < 2.0 or c > 80.0:
            continue
        pre = bars[max(0, i - 20):i]
        pre5 = bars[max(0, i - 5):i]
        if len(pre) < 15 or len(pre5) < 5:
            continue
        universe_count += 1
        if pct is None:
            prev_close = pre[-1][4]
            pct = (c / prev_close - 1) * 100 if prev_close else None
        if pct is None:
            continue
        limit = 1 if (code, di) in limit_set else 0
        if not (pct >= 7.0 or limit == 1):
            continue
        if c <= o:
            continue
        rng = h - lo
        close_pos = ((c - lo) / rng * 100) if rng > 0 else 100.0
        if close_pos < 70.0:
            continue
        if turn is None or not (3.0 <= turn <= 25.0):
            continue
        if amount is None or amount < 80_000_000:
            continue
        v5 = [x[7] for x in pre5 if x[7]]
        avg5v = sum(v5) / len(v5) if v5 else 0.0
        vr = (vol / avg5v) if avg5v and vol else None
        if vr is None or vr < 1.5:
            continue
        highs = [x[2] for x in pre if x[2] is not None]
        lows = [x[3] for x in pre if x[3] is not None]
        if not highs or not lows:
            continue
        pre_high = max(highs)
        pre_low = min(lows)
        brk20 = (c / pre_high - 1) * 100 if pre_high else None
        if brk20 is None or brk20 < -3.0:
            continue
        prior_limit = sum(1 for x in pre if (code, int(x[0])) in limit_set)
        if prior_limit >= 2:
            continue
        base_close = pre[0][4]
        gain20 = (c / base_close - 1) * 100 if base_close else None
        if gain20 is None or gain20 > 30.0 or gain20 < -20.0:
            continue
        range20 = (pre_high / pre_low - 1) * 100 if pre_low else None
        if range20 is None or range20 > 60.0:
            continue
        turns = [x[6] for x in pre if x[6] is not None]
        avg20t = sum(turns) / len(turns) if turns else None
        if avg20t is None or not (1.0 <= avg20t <= 15.0):
            continue

        score, factors = _score_from_metrics(
            pct=float(pct), limit=limit, vr=float(vr), brk20=float(brk20), turn=float(turn),
            gain20=float(gain20), range20=float(range20), close_pos=float(close_pos),
            prior_limit=int(prior_limit),
        )
        if score < min_score:
            continue
        qualified.append({
            "trade_date": trade_date, "code": code, "name": bi["name"], "board": bi["board"],
            "close": round(float(c), 2), "pct": round(float(pct), 2), "limit": int(limit),
            "turn": round(float(turn), 2), "vr": round(float(vr), 2), "brk": round(float(brk20), 2),
            "gain20": round(float(gain20), 2), "range20": round(float(range20), 2),
            "avg20t": round(float(avg20t), 2), "close_pos": round(float(close_pos), 2),
            "prior_limit": int(prior_limit), "amount": round(float(amount), 0),
            "score": score, "factors": factors,
            "reasons": _build_reasons(
                pct=float(pct), limit=limit, vr=float(vr), brk20=float(brk20), turn=float(turn),
                gain20=float(gain20), range20=float(range20), close_pos=float(close_pos),
                prior_limit=int(prior_limit)),
        })

    qualified.sort(key=lambda x: (-float(x["score"]), -float(x["amount"]), x["code"]))
    picked = qualified[:max(0, int(top_n))]
    for rank, item in enumerate(picked, 1):
        item["rank"] = rank
    return {
        "trade_date": trade_date, "universe_count": universe_count,
        "qualified_count": len(qualified), "picked_count": len(picked),
        "picks": picked, "top_n": int(top_n), "min_score": float(min_score),
        "qualified_all": qualified,
    }


def _save_run(conn: sqlite3.Connection, result: Mapping[str, Any], generated_at: str) -> None:
    trade_date = result["trade_date"]
    picks = result.get("picks") or []
    scores = [float(p["score"]) for p in picks]
    conn.execute("DELETE FROM model_picks WHERE trade_date = ?", (trade_date,))
    conn.execute(
        "INSERT OR REPLACE INTO model_runs "
        "(trade_date, model_version, generated_at, universe_count, qualified_count, picked_count, "
        "top_n, min_score, avg_score, top_score) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (trade_date, MODEL_VERSION, generated_at, int(result.get("universe_count", 0)),
         int(result.get("qualified_count", 0)), len(picks), int(result.get("top_n", DEFAULT_TOP_N)),
         float(result.get("min_score", DEFAULT_MIN_SCORE)),
         round(sum(scores) / len(scores), 1) if scores else None,
         max(scores) if scores else None))
    created_at = generated_at
    for p in picks:
        conn.execute(
            "INSERT OR REPLACE INTO model_picks "
            "(trade_date, stock_code, rank, name, board, close, pct_change, is_limit_up, turnover_pct, "
            "volume_ratio, breakout_pct, gain20_pct, range20_pct, avg_turnover20, close_pos_pct, "
            "prior_limit_count, amount_yuan, score, factors_json, reasons_json, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (trade_date, p["code"], int(p.get("rank", 0)), p.get("name"), p.get("board"),
             p.get("close"), p.get("pct"), int(p.get("limit", 0)), p.get("turn"), p.get("vr"),
             p.get("brk"), p.get("gain20"), p.get("range20"), p.get("avg20t"), p.get("close_pos"),
             int(p.get("prior_limit", 0)), p.get("amount"), p.get("score"),
             json.dumps(p.get("factors") or {}, ensure_ascii=False),
             json.dumps(p.get("reasons") or [], ensure_ascii=False), created_at))
    conn.execute(
        "INSERT INTO model_meta(key, value, updated_at) VALUES ('last_run_date', ?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
        (trade_date, generated_at))


def run_hot_model_for_date(settings: Any, trade_date: str, *, top_n: int = DEFAULT_TOP_N,
                           min_score: float = DEFAULT_MIN_SCORE) -> dict[str, Any]:
    """对指定交易日运行模型并收集结果；返回当日结果摘要。"""
    snapshot = _load_market_snapshot(Path(settings.db_path))
    dates = snapshot["dates"]
    if trade_date not in snapshot["date_index"]:
        raise ValueError(f"主数据库中没有交易日 {trade_date} 的行情数据，无法运行游资启动模型")
    di = snapshot["date_index"][trade_date]
    result = _screen_one_date(snapshot, Path(settings.db_path), di, top_n=top_n, min_score=min_score)
    generated_at = now_iso()
    conn = _connect_model(settings)
    try:
        with conn:
            _save_run(conn, result, generated_at)
            habits = derive_habits(settings)
            conn.execute(
                "INSERT INTO model_meta(key, value, updated_at) VALUES ('habits_json', ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (json.dumps(habits, ensure_ascii=False), generated_at))
    finally:
        conn.close()
    result = dict(result)
    result["generated_at"] = generated_at
    result["model_version"] = MODEL_VERSION
    return result


def backfill_hot_model(settings: Any, *, lookback_days: int = 90, top_n: int = DEFAULT_TOP_N,
                       min_score: float = DEFAULT_MIN_SCORE, progress_callback: Any = None) -> dict[str, Any]:
    """按主库现有交易日回填最近 N 个交易日的模型选股收集（每日独立、仅使用当时及之前数据）。"""
    snapshot = _load_market_snapshot(Path(settings.db_path))
    dates = snapshot["dates"]
    if not dates:
        return {"days": 0, "picks": 0, "dates": [], "latest_date": None}
    # 前 20 个交易日缺少 20 日历史窗口，从第 21 个交易日起回填
    start_idx = min(20, max(0, len(dates) - 1))
    selected = dates[start_idx:][-max(1, int(lookback_days)):]
    generated_at = now_iso()
    conn = _connect_model(settings)
    days = 0
    total_picks = 0
    done_dates: list[str] = []
    try:
        with conn:
            for n, trade_date in enumerate(selected, 1):
                di = snapshot["date_index"][trade_date]
                result = _screen_one_date(snapshot, Path(settings.db_path), di,
                                          top_n=top_n, min_score=min_score)
                _save_run(conn, result, generated_at)
                days += 1
                total_picks += int(result["picked_count"])
                done_dates.append(trade_date)
                if progress_callback is not None:
                    try:
                        progress_callback(trade_date, n, len(selected), int(result["picked_count"]))
                    except Exception:  # noqa: BLE001
                        pass
            habits = derive_habits(settings)
            conn.execute(
                "INSERT INTO model_meta(key, value, updated_at) VALUES ('habits_json', ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (json.dumps(habits, ensure_ascii=False), generated_at))
            conn.execute(
                "INSERT INTO model_meta(key, value, updated_at) VALUES ('last_backfill_at', ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (generated_at, generated_at))
    finally:
        conn.close()
    return {"days": days, "picks": total_picks, "dates": done_dates,
            "latest_date": done_dates[-1] if done_dates else None,
            "generated_at": generated_at, "model_version": MODEL_VERSION}


# ------------------------------------------------------------------ payload for website
def _stat_block(values: Sequence[Any]) -> dict[str, Any]:
    xs = [round(float(v), 2) for v in values if safe_float(v) is not None]
    if not xs:
        return {"n": 0, "avg": None, "median": None, "win_pct": None}
    return {
        "n": len(xs),
        "avg": round(sum(xs) / len(xs), 2),
        "median": round(median(xs), 2),
        "win_pct": round(sum(1 for x in xs if x > 0) / len(xs) * 100, 1),
    }


def _attach_forward_returns(picks_by_date: dict[str, list[dict[str, Any]]], main_db: Path) -> None:
    """使用主库前复权收盘价计算每条收集记录的 1/5/10 日后续表现（仅展示，不参与筛选）。"""
    codes = {p["code"] for picks in picks_by_date.values() for p in picks}
    if not codes or not Path(main_db).exists():
        return
    series: dict[str, tuple[list[str], list[float]]] = {}
    try:
        conn = sqlite3.connect(str(main_db), timeout=30.0)
        try:
            rows = conn.execute(
                "SELECT stock_code, trade_date, close FROM stock_daily_adjusted "
                "WHERE close IS NOT NULL ORDER BY stock_code, trade_date").fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return
    tmp: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for code, d, c in rows:
        if code in codes:
            tmp[code].append((d, float(c)))
    for code, vals in tmp.items():
        series[code] = ([v[0] for v in vals], [v[1] for v in vals])

    for trade_date, picks in picks_by_date.items():
        for p in picks:
            item = series.get(p["code"])
            if not item:
                p.update(f1=None, f5=None, f10=None)
                continue
            dts, closes = item
            idx = bisect.bisect_left(dts, trade_date)
            if idx >= len(dts) or dts[idx] != trade_date or not closes[idx]:
                p.update(f1=None, f5=None, f10=None)
                continue
            base = closes[idx]
            for n in (1, 5, 10):
                j = idx + n
                val = round((closes[j] / base - 1) * 100, 2) if j < len(closes) and closes[j] else None
                p[f"f{n}"] = val


def _empty_payload(habits: Mapping[str, Any] | None = None) -> dict[str, Any]:
    habits = dict(habits or DEFAULT_HABITS)
    return {
        "empty": True,
        "meta": {
            "model_name": MODEL_NAME, "version": MODEL_VERSION, "generated_at": None,
            "description": "从 256 只沪深主板非 ST 游资票、273 段历史行情中总结的启动日量化模型",
            "max_picks": DEFAULT_TOP_N, "min_score": DEFAULT_MIN_SCORE,
            "habits": habits, "rules": MODEL_RULES, "factors": MODEL_FACTORS, "risk_rules": RISK_RULES,
        },
        "dates": [], "runs": [], "picks_by_date": {}, "total_picks": 0, "total_days": 0,
        "latest_date": None, "performance": {},
    }


def load_hot_model_payload(settings: Any) -> dict[str, Any]:
    """读取模型收集库，生成网站/离线 HTML 使用的紧凑数据快照。"""
    habits = derive_habits(settings)
    path = hot_model_db_path(settings)
    if not path.exists():
        return _empty_payload(habits)
    try:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            ensure_model_schema(conn)
            runs = [dict(r) for r in conn.execute(
                "SELECT * FROM model_runs ORDER BY trade_date DESC").fetchall()]
            if not runs:
                return _empty_payload(habits)
            picks_rows = [dict(r) for r in conn.execute(
                "SELECT * FROM model_picks ORDER BY trade_date DESC, rank ASC, score DESC").fetchall()]
            try:
                meta_rows = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM model_meta")}
            except Exception:  # noqa: BLE001
                meta_rows = {}
        finally:
            conn.close()

        picks_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in picks_rows:
            try:
                factors = json.loads(r.get("factors_json") or "{}")
            except Exception:  # noqa: BLE001
                factors = {}
            try:
                reasons = json.loads(r.get("reasons_json") or "[]")
            except Exception:  # noqa: BLE001
                reasons = []
            picks_by_date[r["trade_date"]].append({
                "id": f"{r['trade_date']}-{r['stock_code']}", "date": r["trade_date"],
                "code": r["stock_code"], "name": r["name"], "rank": r.get("rank"),
                "score": r.get("score"), "close": r.get("close"), "pct": r.get("pct_change"),
                "limit": bool(r.get("is_limit_up")), "turn": r.get("turnover_pct"),
                "vr": r.get("volume_ratio"), "brk": r.get("breakout_pct"),
                "gain20": r.get("gain20_pct"), "range20": r.get("range20_pct"),
                "avg20t": r.get("avg_turnover20"), "close_pos": r.get("close_pos_pct"),
                "prior_limit": r.get("prior_limit_count"), "amount": r.get("amount_yuan"),
                "factors": factors, "reasons": reasons,
            })
        _attach_forward_returns(picks_by_date, Path(settings.db_path))

        run_by_date = {r["trade_date"]: r for r in runs}
        enriched_runs: list[dict[str, Any]] = []
        all_picks: list[dict[str, Any]] = []
        for r in runs:
            d = r["trade_date"]
            day_picks = picks_by_date.get(d, [])
            all_picks.extend(day_picks)
            stats = {
                "f1": _stat_block([p.get("f1") for p in day_picks]),
                "f5": _stat_block([p.get("f5") for p in day_picks]),
                "f10": _stat_block([p.get("f10") for p in day_picks]),
            }
            enriched_runs.append({
                "date": d, "picked": int(r.get("picked_count") or 0),
                "qualified": int(r.get("qualified_count") or 0),
                "universe": int(r.get("universe_count") or 0),
                "avg_score": r.get("avg_score"), "top_score": r.get("top_score"),
                "generated_at": r.get("generated_at"), "stats": stats,
            })
        performance = {
            "all": {
                "f1": _stat_block([p.get("f1") for p in all_picks]),
                "f5": _stat_block([p.get("f5") for p in all_picks]),
                "f10": _stat_block([p.get("f10") for p in all_picks]),
            }
        }
        latest = runs[0]
        generated_at = latest.get("generated_at")
        meta = {
            "model_name": MODEL_NAME, "version": MODEL_VERSION, "generated_at": generated_at,
            "description": "从 256 只沪深主板非 ST 游资票、273 段历史行情中总结的启动日量化模型",
            "max_picks": int(latest.get("top_n") or DEFAULT_TOP_N),
            "min_score": float(latest.get("min_score") if latest.get("min_score") is not None else DEFAULT_MIN_SCORE),
            "habits": habits, "rules": MODEL_RULES, "factors": MODEL_FACTORS, "risk_rules": RISK_RULES,
            "last_backfill_at": meta_rows.get("last_backfill_at"),
        }
        return {
            "empty": False, "meta": meta,
            "dates": [r["trade_date"] for r in runs],
            "runs": enriched_runs,
            "picks_by_date": {d: picks_by_date.get(d, []) for d in run_by_date},
            "total_picks": sum(int(r.get("picked_count") or 0) for r in runs),
            "total_days": len(runs), "latest_date": latest["trade_date"],
            "performance": performance,
        }
    except Exception:  # noqa: BLE001 - 模型库损坏时优雅降级
        return _empty_payload(habits)


def export_hot_model_csv(settings: Any, trade_date: str | None = None) -> str:
    """导出模型选股 CSV（供命令行使用，网页端直接由数据生成）。"""
    import csv
    import io

    payload = load_hot_model_payload(settings)
    dates = [trade_date] if trade_date else list(payload.get("dates") or [])
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["交易日", "排名", "股票代码", "股票名称", "模型得分", "收盘价", "涨跌幅%", "涨停",
                     "换手率%", "量比", "距20日高点%", "前20日涨幅%", "前20日振幅%", "前20日均换手%",
                     "前20日涨停次数", "成交额(元)", "入选理由", "次日收益%", "5日收益%", "10日收益%"])
    for d in dates:
        for p in (payload.get("picks_by_date") or {}).get(d, []):
            writer.writerow([
                d, p.get("rank"), p.get("code"), p.get("name"), p.get("score"), p.get("close"),
                p.get("pct"), "是" if p.get("limit") else "否", p.get("turn"), p.get("vr"),
                p.get("brk"), p.get("gain20"), p.get("range20"), p.get("avg20t"),
                p.get("prior_limit"), p.get("amount"), "；".join(p.get("reasons") or []),
                p.get("f1"), p.get("f5"), p.get("f10"),
            ])
    return buf.getvalue()
