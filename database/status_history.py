# -*- coding: utf-8 -*-
"""历史股票状态表 stock_status_history 的生成与查询（V1.1 第二批）。"""
from __future__ import annotations

import sqlite3
from typing import Any, Iterable, Sequence

from config import BOARD_MAIN, SOURCE_STATUS_HISTORY
from utils import is_delisting_name, is_main_board_code, is_st_name, now_iso

UPSERT_SQL = """
INSERT INTO stock_status_history (
    trade_date, stock_code, stock_name, exchange, board, list_date, is_st, is_delisting,
    list_status, trade_status, is_trading, in_universe, name_source, status_source, source, updated_at
) VALUES (
    :trade_date, :stock_code, :stock_name, :exchange, :board, :list_date, :is_st, :is_delisting,
    :list_status, :trade_status, :is_trading, :in_universe, :name_source, :status_source, :source, :updated_at
)
ON CONFLICT(trade_date, stock_code) DO UPDATE SET
    stock_name = excluded.stock_name, exchange = excluded.exchange, board = excluded.board,
    list_date = excluded.list_date, is_st = excluded.is_st, is_delisting = excluded.is_delisting,
    list_status = excluded.list_status, trade_status = excluded.trade_status,
    is_trading = excluded.is_trading, in_universe = excluded.in_universe,
    name_source = excluded.name_source, status_source = excluded.status_source,
    source = excluded.source, updated_at = excluded.updated_at
"""


def guess_status_dates(conn: sqlite3.Connection, window_start: str | None = None,
                       trade_date: str | None = None) -> list[str]:
    """确定需要生成状态历史的交易日列表。"""
    if window_start and trade_date:
        rows = conn.execute(
            "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
            (window_start, trade_date),
        ).fetchall()
        dates = [r[0] for r in rows]
        if dates:
            return dates
        rows = conn.execute(
            "SELECT DISTINCT trade_date FROM stock_daily_adjusted WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
            (window_start, trade_date),
        ).fetchall()
        if not rows:
            rows = conn.execute(
                "SELECT DISTINCT trade_date FROM stock_daily WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
                (window_start, trade_date),
            ).fetchall()
        return [r[0] for r in rows]
    bounds = conn.execute("SELECT MIN(trade_date), MAX(trade_date) FROM stock_daily_adjusted").fetchone()
    if not bounds or not bounds[0] or not bounds[1]:
        bounds = conn.execute("SELECT MIN(trade_date), MAX(trade_date) FROM stock_daily").fetchone()
    if not bounds or not bounds[0] or not bounds[1]:
        # 兼容仅有历史状态表/交易日历的数据库（无行情表数据时仍按既有状态日期边界重建）
        try:
            bounds = conn.execute("SELECT MIN(trade_date), MAX(trade_date) FROM stock_status_history").fetchone()
        except sqlite3.Error:
            bounds = None
    if not bounds or not bounds[0] or not bounds[1]:
        return []
    rows = conn.execute(
        "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (bounds[0], bounds[1]),
    ).fetchall()
    if rows:
        return [r[0] for r in rows]
    rows = conn.execute(
        "SELECT DISTINCT trade_date FROM stock_daily_adjusted WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (bounds[0], bounds[1]),
    ).fetchall()
    if not rows:
        rows = conn.execute(
            "SELECT DISTINCT trade_date FROM stock_daily WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
            (bounds[0], bounds[1]),
        ).fetchall()
    return [r[0] for r in rows]


def _batched(items: Iterable[Any], size: int = 5000) -> Iterable[list[Any]]:
    batch: list[Any] = []
    for it in items:
        batch.append(it)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def iter_window_rows(
    conn: sqlite3.Connection, table: str, columns: str, start: str, end: str
) -> Iterable[Any]:
    """按日期窗口读取行：窗口覆盖表内大部分数据时改用顺序扫描，避免 SQLite 索引随机回表拖慢读取。"""
    scan_hint = ""
    try:
        total = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] or 0
        ranged = conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE trade_date BETWEEN ? AND ?", (start, end)
        ).fetchone()[0] or 0
        if total == 0 or ranged * 5 >= total * 4:
            scan_hint = " NOT INDEXED"
    except sqlite3.Error:
        pass
    # 扫描方式只影响查询计划，不能把缓冲期或目标日之后的记录带入质检。
    return conn.execute(
        f"SELECT {columns} FROM {table}{scan_hint} WHERE trade_date BETWEEN ? AND ?", (start, end)
    )


def refresh_stock_status_history(
    conn: sqlite3.Connection,
    dates: Sequence[str] | None = None,
    trade_date: str | None = None,
    window_start: str | None = None,
    updated_at: str | None = None,
    preserve_known_st: bool = False,
) -> dict[str, Any]:
    """按交易日生成/刷新历史股票状态。

    状态来源优先级：
    - 历史名称：同花顺官方涨停池当日名称 > stock_basic 当前快照（记录 name_source）
    - ST：stock_daily.is_st / stock_trade_status.is_st > 当日涨停池名称前缀 > stock_basic.is_st
    - 交易状态：有行情=normal；交易状态表明确 is_trading=0=suspended；无行情且无法确认=missing；
      从未采集过的股票=unknown；上市前=not_listed
    - 历史入池：主板 60/00、非 ST、非退市整理、已上市
    """
    if dates is None:
        dates = guess_status_dates(conn, window_start, trade_date)
    date_list = sorted({str(d) for d in dates if d})
    if not date_list:
        return {"dates": 0, "rows": 0, "in_universe_rows": 0}
    start, end = date_list[0], date_list[-1]
    stocks = [dict(r) for r in conn.execute(
        "SELECT stock_code, name, exchange, board, list_date, is_st, is_delisting, in_universe, snapshot_date "
        "FROM stock_basic ORDER BY stock_code").fetchall()]
    if not stocks:
        return {"dates": len(date_list), "rows": 0, "in_universe_rows": 0}

    date_idx = {d: i for i, d in enumerate(date_list)}
    daily_map: dict[tuple[str, str], tuple[Any, Any]] = {}
    # 前复权行情存在即代表当日有交易；is_st 仍只取有明确来源的字段，不用当前快照猜历史
    for r in iter_window_rows(conn, "stock_daily_adjusted", "stock_code, trade_date", start, end):
        if r[1] in date_idx:
            daily_map[(r[0], r[1])] = (None, 1)
    for r in iter_window_rows(conn, "stock_daily", "stock_code, trade_date, is_st, is_trading", start, end):
        if r[1] in date_idx:
            old = daily_map.get((r[0], r[1]), (None, 1))
            daily_map[(r[0], r[1])] = (r[2] if r[2] is not None else old[0], r[3] if r[3] is not None else old[1])
    status_map: dict[tuple[str, str], tuple[Any, Any]] = {}
    for r in iter_window_rows(conn, "stock_trade_status", "stock_code, trade_date, is_trading, is_st", start, end):
        if r[1] in date_idx:
            status_map[(r[0], r[1])] = (r[2], r[3])
    pool_name_map: dict[tuple[str, str], str] = {}
    for r in iter_window_rows(conn, "limit_up_pool", "stock_code, trade_date, name", start, end):
        if r[2] and r[1] in date_idx:
            pool_name_map[(r[0], r[1])] = r[2]
    collected_codes = {r[0] for r in conn.execute("SELECT DISTINCT stock_code FROM stock_daily_adjusted").fetchall()}
    collected_codes |= {r[0] for r in conn.execute("SELECT DISTINCT stock_code FROM stock_daily").fetchall()}
    collected_codes |= {r[0] for r in conn.execute("SELECT DISTINCT stock_code FROM stock_trade_status").fetchall()}

    # 增量写入：历史交易日状态通常完全不变，只对新增/变化行执行 UPSERT，
    # 避免每个交易日刷新时重写全部 28 万+ 行。比较范围覆盖所有语义字段，结果与全量重建一致。
    existing: dict[tuple[str, str], tuple[Any, ...]] = {}
    try:
        sel_cols = (
            "trade_date, stock_code, stock_name, exchange, board, list_date, is_st, is_delisting, "
            "list_status, trade_status, is_trading, in_universe, name_source, status_source"
        )
        for r in iter_window_rows(conn, "stock_status_history", sel_cols, start, end):
            existing[(r[0], r[1])] = tuple(r)[2:]
    except sqlite3.Error:
        existing = {}

    ts = updated_at or now_iso()
    total = 0
    updated = 0
    in_universe_rows = 0
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN")
    try:
        for day in date_list:
            rows_batch: list[dict[str, Any]] = []
            for s in stocks:
                code = s["stock_code"]
                daily = daily_map.get((code, day))
                st_row = status_map.get((code, day))
                pool_name = pool_name_map.get((code, day))
                name = pool_name or s["name"]
                name_source = "limit_up_pool" if pool_name else "stock_basic_snapshot"
                list_date = s["list_date"]
                list_status = "pre_listing" if (list_date and day < list_date) else "listed"
                snapshot_date = s.get("snapshot_date")
                snapshot_is_today = bool(snapshot_date and day == snapshot_date)
                if daily is not None and daily[0] is not None:
                    is_st = int(daily[0])
                    st_src = "stock_daily"
                elif st_row is not None and st_row[1] is not None:
                    is_st = int(st_row[1])
                    st_src = "stock_trade_status"
                elif pool_name is not None:
                    is_st = int(is_st_name(pool_name) or is_delisting_name(pool_name))
                    st_src = "pool_name_prefix"
                elif snapshot_is_today:
                    # 股票快照日期 == 当前交易日时，快照可用于当日；历史日期不得用当前快照冒充
                    is_st = int(s["is_st"] or 0)
                    st_src = "stock_basic_snapshot_current"
                elif preserve_known_st and existing.get((day, code)) is not None and existing[(day, code)][4] is not None:
                    # 日常增量刷新：前复权模式下不再重复采集历史 ST 字段，保留此前已确认的历史状态
                    is_st = int(existing[(day, code)][4])
                    st_src = "preserved_known"
                else:
                    is_st = None
                    st_src = "unknown"
                if pool_name is not None:
                    is_delisting = int(is_delisting_name(pool_name))
                elif snapshot_is_today:
                    is_delisting = int(s.get("is_delisting") or 0)
                else:
                    is_delisting = 0
                if daily is not None:
                    trade_status = "suspended" if (st_row is not None and st_row[0] == 0) else "normal"
                    trade_src = "stock_daily"
                elif list_status == "pre_listing":
                    trade_status = "not_listed"
                    trade_src = "list_date"
                elif st_row is not None:
                    trade_status = "suspended" if st_row[0] == 0 else "missing"
                    trade_src = "stock_trade_status"
                elif code in collected_codes:
                    trade_status = "missing"
                    trade_src = "inferred_gap"
                else:
                    trade_status = "unknown"
                    trade_src = "not_collected"
                is_trading = 1 if trade_status == "normal" else (0 if trade_status in ("suspended", "not_listed") else None)
                main_ok = (s.get("board") == BOARD_MAIN and s.get("exchange") in ("SH", "SZ")
                           and is_main_board_code(code))
                in_universe = int(bool(main_ok and is_st == 0 and is_delisting == 0
                                       and list_status == "listed"))
                total += 1
                if in_universe:
                    in_universe_rows += 1
                status_source = f"name:{name_source};st:{st_src};trade:{trade_src}"
                old = existing.get((day, code))
                if old is not None and old == (
                    name, s.get("exchange"), s.get("board"), list_date, is_st, is_delisting,
                    list_status, trade_status, is_trading, in_universe, name_source, status_source,
                ):
                    continue
                rows_batch.append({
                    "trade_date": day, "stock_code": code, "stock_name": name,
                    "exchange": s.get("exchange"), "board": s.get("board"), "list_date": list_date,
                    "is_st": is_st, "is_delisting": is_delisting, "list_status": list_status,
                    "trade_status": trade_status, "is_trading": is_trading, "in_universe": in_universe,
                    "name_source": name_source, "status_source": status_source,
                    "source": SOURCE_STATUS_HISTORY, "updated_at": ts,
                })
            for chunk in _batched(rows_batch, 8000):
                conn.executemany(UPSERT_SQL, chunk)
                updated += len(chunk)
        if own_tx:
            conn.commit()
    except Exception:
        if own_tx:
            conn.rollback()
        raise
    return {"dates": len(date_list), "rows": total, "rows_updated": updated,
            "in_universe_rows": in_universe_rows}
