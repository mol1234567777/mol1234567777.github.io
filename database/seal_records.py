# -*- coding: utf-8 -*-
"""涨停封板 / 炸板 / 回封记录（limit_up_seal_records，V1.1 第三批）。"""
from __future__ import annotations

import sqlite3
from typing import Any, Sequence

from config import SOURCE_SEAL_RECORDS
from database.status_history import guess_status_dates, iter_window_rows
from utils import now_iso

INSERT_SQL = """
INSERT INTO limit_up_seal_records (
    trade_date, stock_code, closed_at_limit, sealed_limit_up, broken_limit_up, resealed,
    one_word, open_num, limit_up_type, high_days, sealing_status, source, updated_at
) VALUES (
    :trade_date, :stock_code, :closed_at_limit, :sealed_limit_up, :broken_limit_up, :resealed,
    :one_word, :open_num, :limit_up_type, :high_days, :sealing_status, :source, :updated_at
)
"""


def classify_sealing(closed_at_limit: int | None, sealed_limit_up: int | None,
                     limit_up_type: str | None, open_num: float | None) -> tuple[str, int, int, int]:
    """返回 (sealing_status, broken_limit_up, resealed, one_word)。"""
    ltype = (limit_up_type or "").strip()
    one_word = 1 if ltype == "一字板" else 0
    if sealed_limit_up == 1:
        # 封板成功；若盘中打开过（open_num>0 或 T字板）则同时是回封记录
        opened = bool((open_num is not None and open_num > 0) or ltype == "T字板")
        if opened:
            return "resealed", 1, 1, one_word
        return "sealed", 0, 0, one_word
    if sealed_limit_up == 0 and closed_at_limit == 1:
        # 收盘价触及涨停价但官方涨停池未收录：炸板/未封板
        return "broken", 1, 0, one_word
    if sealed_limit_up == 1 or sealed_limit_up is None:
        if closed_at_limit == 1:
            return "closed_unverified", 0, 0, one_word
    return "not_limit", 0, 0, 0


def refresh_limit_up_seal_records(
    conn: sqlite3.Connection,
    dates: Sequence[str] | None = None,
    trade_date: str | None = None,
    window_start: str | None = None,
    updated_at: str | None = None,
) -> dict[str, Any]:
    """按交易日重建涨停封板/炸板/回封记录（幂等）。"""
    if dates is None:
        dates = guess_status_dates(conn, window_start, trade_date)
    date_list = sorted({str(d) for d in dates if d})
    if not date_list:
        return {"dates": 0, "rows": 0, "sealed": 0, "broken": 0, "resealed": 0}
    start, end = date_list[0], date_list[-1]
    date_set = set(date_list)
    universe_codes = {r[0] for r in conn.execute(
        "SELECT stock_code FROM stock_basic WHERE in_universe = 1").fetchall()}
    verified_dates = {r[0] for r in conn.execute(
        "SELECT trade_date FROM limit_up_pool_fetches WHERE status = 'ok' AND trade_date BETWEEN ? AND ?",
        (start, end)).fetchall()}
    pool_map: dict[tuple[str, str], dict[str, Any]] = {}
    for r in iter_window_rows(
        conn, "limit_up_pool", "trade_date, stock_code, name, limit_up_type, open_num, high_days", start, end
    ):
        if r[0] in date_set:
            pool_map[(r[0], r[1])] = {
                "name": r[2], "limit_up_type": r[3], "open_num": r[4], "high_days": r[5],
            }
    lim_rows = []
    for r in iter_window_rows(
        conn, "stock_limit_info",
        "trade_date, stock_code, closed_at_limit, computed_is_limit_up, sealed_limit_up, is_limit_up, pool_verified",
        start, end,
    ):
        if r[0] in date_set and r[1] in universe_codes:
            lim_rows.append(r)
    lim_rows.sort(key=lambda r: (r[0], r[1]))
    ts = updated_at or now_iso()
    records: list[dict[str, Any]] = []
    counts = {"sealed": 0, "broken": 0, "resealed": 0}
    for r in lim_rows:
        day, code = r[0], r[1]
        closed = r[2] if r[2] is not None else r[3]
        if r[4] is not None:
            sealed = r[4]
        elif day in verified_dates:
            sealed = 1 if (day, code) in pool_map else 0
        else:
            sealed = None
        if sealed != 1 and closed != 1:
            continue
        p = pool_map.get((day, code), {})
        ltype = p.get("limit_up_type")
        open_num = p.get("open_num")
        status, broken, resealed, one_word = classify_sealing(closed, sealed, ltype, open_num)
        records.append({
            "trade_date": day, "stock_code": code, "closed_at_limit": closed,
            "sealed_limit_up": sealed, "broken_limit_up": broken, "resealed": resealed,
            "one_word": one_word, "open_num": open_num, "limit_up_type": ltype,
            "high_days": p.get("high_days"), "sealing_status": status,
            "source": SOURCE_SEAL_RECORDS, "updated_at": ts,
        })
        if sealed == 1:
            counts["sealed"] += 1
        if broken:
            counts["broken"] += 1
        if resealed:
            counts["resealed"] += 1

    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN")
    try:
        for day in date_list:
            conn.execute("DELETE FROM limit_up_seal_records WHERE trade_date = ?", (day,))
        conn.executemany(INSERT_SQL, records)
        if own_tx:
            conn.commit()
    except Exception:
        if own_tx:
            conn.rollback()
        raise
    return {"dates": len(date_list), "rows": len(records), **counts}
