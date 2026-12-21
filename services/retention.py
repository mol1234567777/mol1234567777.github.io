# -*- coding: utf-8 -*-
"""每日数据保留与清理（内存/磁盘优化）。

策略：
- 默认保留最近 `settings.retention_trading_days`（135 个交易日 ≈ 半年：125 日观察窗 + 10 日前收盘缓冲）；
- 清理主库中按交易日累积的行情/涨停/状态/质量日志/每日筛选结果；
- 清理 `hot_behavior_model.db` 中按交易日累积的底部K线、模型信号、首板因子、龙虎榜副本等；
- 保留基础资料（stock_basic / trading_calendar / 板块映射 / 席位档案）与长期游资复盘库
  `data/hot_money/hot_money.db`（该库是历史复盘数据集，不是每日增量表）；
- 删除后如空闲页占比过高（>20%）自动 VACUUM 收缩文件；日常插入会复用已释放页，文件不会无限增长。
"""
from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

MAIN_PRUNE_TABLES: tuple[tuple[str, str], ...] = (
    ("stock_daily_adjusted", "trade_date"),
    ("stock_daily", "trade_date"),
    ("stock_limit_info", "trade_date"),
    ("stock_status_history", "trade_date"),
    ("stock_trade_status", "trade_date"),
    ("limit_up_pool", "trade_date"),
    ("limit_up_seal_records", "trade_date"),
    ("limit_up_pool_fetches", "trade_date"),
    ("data_quality_logs", "trade_date"),
    ("daily_screen_results", "trade_date"),
    ("daily_history_signals", "as_of_date"),
    ("daily_job_steps", "trade_date"),
    ("daily_job_runs", "trade_date"),
)

HOT_PRUNE_TABLES: tuple[tuple[str, str], ...] = (
    ("bottom_kline", "trade_date"),
    ("bottom_candidates", "trade_date"),
    ("bottom_runs", "trade_date"),
    ("hot_money_signals", "trade_date"),
    ("model_runs", "trade_date"),
    ("first_board_runs", "trade_date"),
    ("first_board_candidates", "trade_date"),
    ("lhb_records", "trade_date"),
    ("lhb_seat_trades", "trade_date"),
    ("lhb_fetches", "trade_date"),
    ("seat_fetches", "trade_date"),
    ("seat_performance", "as_of_date"),
)

VACUUM_FREELIST_RATIO = 0.20


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        return row is not None
    except sqlite3.Error:
        return False


def _column_exists(conn: sqlite3.Connection, table: str, column: str) -> bool:
    try:
        return any(r[1] == column for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall())
    except sqlite3.Error:
        return False


def _retention_cutoff(conn: sqlite3.Connection, reference_date: str, keep_days: int) -> tuple[str | None, str]:
    """返回 (最早保留交易日, 日期来源)。早于该日期的数据将被删除。"""
    dates: list[str] = []
    if _table_exists(conn, "trading_calendar"):
        try:
            dates = [str(r[0]) for r in conn.execute(
                "SELECT trade_date FROM trading_calendar WHERE trade_date <= ? ORDER BY trade_date",
                (reference_date,)).fetchall() if r[0]]
        except sqlite3.Error:
            dates = []
    if len(dates) < keep_days and _table_exists(conn, "stock_daily_adjusted"):
        try:
            alt = [str(r[0]) for r in conn.execute(
                "SELECT DISTINCT trade_date FROM stock_daily_adjusted WHERE trade_date <= ? ORDER BY trade_date",
                (reference_date,)).fetchall() if r[0]]
            if len(alt) > len(dates):
                dates = alt
        except sqlite3.Error:
            pass
    if len(dates) <= keep_days:
        return None, "insufficient_history"
    return dates[-keep_days], "trading_calendar" if _table_exists(conn, "trading_calendar") else "trade_dates"


def _delete_before(conn: sqlite3.Connection, table: str, column: str, cutoff: str) -> int:
    if not _table_exists(conn, table) or not _column_exists(conn, table, column):
        return 0
    try:
        cur = conn.execute(f'DELETE FROM "{table}" WHERE "{column}" < ?', (cutoff,))
        return int(cur.rowcount or 0)
    except sqlite3.Error as exc:  # noqa: BLE001
        logger.warning("清理表 %s 失败：%s", table, exc)
        return 0


def _file_size(path: Path) -> int:
    try:
        return path.stat().st_size if path.exists() else 0
    except OSError:
        return 0


def _vacuum_if_needed(conn: sqlite3.Connection, path: Path) -> dict[str, Any]:
    """空闲页占比过高时收缩数据库文件；失败不影响主流程。"""
    info: dict[str, Any] = {"vacuumed": False, "before_bytes": _file_size(path), "after_bytes": _file_size(path)}
    try:
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0] or 0)
        free_pages = int(conn.execute("PRAGMA freelist_count").fetchone()[0] or 0)
        ratio = (free_pages / page_count) if page_count > 0 else 0.0
        info.update({"page_count": page_count, "freelist_count": free_pages, "freelist_ratio": round(ratio, 3)})
        if page_count <= 0 or ratio < VACUUM_FREELIST_RATIO:
            return info
        try:
            conn.commit()
        except sqlite3.Error:
            pass
        try:
            mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0] or "").lower()
            if mode == "wal":
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except sqlite3.Error:
                    pass
            conn.execute("VACUUM")
            info["vacuumed"] = True
        except sqlite3.Error as exc:  # noqa: BLE001 - 有其他连接占用时跳过，下次再收缩
            info["error"] = str(exc)
        info["after_bytes"] = _file_size(path)
    except sqlite3.Error as exc:  # noqa: BLE001
        info["error"] = str(exc)
    return info


def _latest_reference_date(main_conn: sqlite3.Connection, hot_path: Path | None) -> str | None:
    for sql in ("SELECT MAX(trade_date) FROM stock_daily_adjusted", "SELECT MAX(trade_date) FROM stock_daily"):
        try:
            row = main_conn.execute(sql).fetchone()
            if row and row[0]:
                return str(row[0])
        except sqlite3.Error:
            continue
    if hot_path and hot_path.exists():
        try:
            hot = _connect(hot_path)
            try:
                for sql in ("SELECT MAX(trade_date) FROM model_runs", "SELECT MAX(trade_date) FROM bottom_kline"):
                    try:
                        row = hot.execute(sql).fetchone()
                        if row and row[0]:
                            return str(row[0])
                    except sqlite3.Error:
                        continue
            finally:
                hot.close()
        except sqlite3.Error:
            pass
    return None


def prune_old_data(
    settings: Any,
    reference_date: str | None = None,
    keep_days: int | None = None,
    *,
    vacuum: bool | None = None,
    main_conn: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """删除早于保留窗口的历史数据，返回清理摘要（幂等，可在每日采集后重复调用）。"""
    keep = max(1, int(keep_days if keep_days is not None else getattr(settings, "retention_trading_days", 135)))
    do_vacuum = bool(getattr(settings, "retention_vacuum", True) if vacuum is None else vacuum)
    main_path = Path(settings.db_path)
    if not main_path.exists():
        return {"ok": False, "error": f"主数据库不存在：{main_path}", "cutoff_date": None, "deleted_rows": 0}

    own_main = main_conn is None
    conn = main_conn if main_conn is not None else _connect(main_path)
    hot_path: Path | None = None
    try:
        from services.hot_behavior import hot_behavior_db_path
        hot_path = hot_behavior_db_path(settings)
    except Exception:  # noqa: BLE001
        hot_path = Path(settings.data_dir) / "hot_behavior_model.db"

    result: dict[str, Any] = {
        "ok": True, "reference_date": None, "keep_trading_days": keep, "cutoff_date": None,
        "cutoff_source": None, "deleted_rows": 0, "tables": {},
        "main": {"path": str(main_path), "available": main_path.exists(), "deleted_rows": 0},
        "hot_behavior": {"path": str(hot_path), "available": hot_path.exists(), "deleted_rows": 0},
        "preserved_history_db": str(Path(settings.data_dir) / "hot_money" / "hot_money.db"),
        "vacuum_enabled": do_vacuum,
    }
    try:
        ref = reference_date or _latest_reference_date(conn, hot_path)
        if not ref:
            result.update(ok=False, error="无法确定最新交易日，跳过清理")
            return result
        result["reference_date"] = ref
        try:
            cutoff, cutoff_source = _retention_cutoff(conn, ref, keep)
        except Exception as exc:  # noqa: BLE001
            result.update(ok=False, error=f"计算保留截止日失败：{exc}")
            return result
        result["cutoff_date"] = cutoff
        result["cutoff_source"] = cutoff_source
        if cutoff is None:
            result["note"] = f"交易日历史不足 {keep} 日，暂无需清理"
            return result

        # ---- 主库清理 ----
        main_deleted: dict[str, int] = {}
        try:
            with conn:
                for table, col in MAIN_PRUNE_TABLES:
                    n = _delete_before(conn, table, col, cutoff)
                    if n:
                        main_deleted[table] = n
                # 采集失败记录按旧 run 关联清理
                if _table_exists(conn, "collection_failures") and _table_exists(conn, "collection_runs"):
                    try:
                        cur = conn.execute(
                            "DELETE FROM collection_failures WHERE run_id IN "
                            "(SELECT run_id FROM collection_runs WHERE trade_date < ?)", (cutoff,))
                        if cur.rowcount:
                            main_deleted["collection_failures"] = int(cur.rowcount)
                    except sqlite3.Error:
                        pass
        except sqlite3.Error as exc:  # noqa: BLE001
            logger.warning("主库清理事务失败：%s", exc)
            result["main_error"] = str(exc)
        result["main"]["deleted_tables"] = main_deleted
        result["main"]["deleted_rows"] = sum(main_deleted.values())
        result["tables"].update({f"main.{k}": v for k, v in main_deleted.items()})
        result["deleted_rows"] += result["main"]["deleted_rows"]
        if do_vacuum:
            result["main"]["vacuum"] = _vacuum_if_needed(conn, main_path)
    finally:
        if own_main:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    # ---- 游资行为/首板/底部模型库清理 ----
    hot_path = Path(result["hot_behavior"]["path"])
    if hot_path.exists():
        try:
            hot = _connect(hot_path)
            try:
                hot_deleted: dict[str, int] = {}
                cutoff_h = cutoff if "cutoff" in locals() else None
                if cutoff_h:
                    try:
                        with hot:
                            for table, col in HOT_PRUNE_TABLES:
                                n = _delete_before(hot, table, col, cutoff_h)
                                if n:
                                    hot_deleted[table] = n
                    except sqlite3.Error as exc:  # noqa: BLE001
                        logger.warning("模型库清理事务失败：%s", exc)
                        result["hot_behavior"]["error"] = str(exc)
                result["hot_behavior"]["deleted_tables"] = hot_deleted
                result["hot_behavior"]["deleted_rows"] = sum(hot_deleted.values())
                result["tables"].update({f"hot.{k}": v for k, v in hot_deleted.items()})
                result["deleted_rows"] += result["hot_behavior"]["deleted_rows"]
                if do_vacuum:
                    result["hot_behavior"]["vacuum"] = _vacuum_if_needed(hot, hot_path)
            finally:
                hot.close()
        except sqlite3.Error as exc:  # noqa: BLE001
            logger.warning("模型库清理失败（不影响主流程）：%s", exc)
            result["hot_behavior"]["error"] = str(exc)

    if result["deleted_rows"]:
        logger.info("历史数据清理完成：保留 %s 个交易日（截止 %s），删除 %s 行；主库 %s 行，模型库 %s 行",
                    keep, result.get("cutoff_date"), result["deleted_rows"],
                    result["main"]["deleted_rows"], result["hot_behavior"]["deleted_rows"])
    return result
