# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import atexit
import bisect
import contextlib
import csv
import importlib.util
import io
import json
import logging
import math
import multiprocessing
import os
import re
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
import webbrowser
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import asdict, dataclass, fields, replace
from datetime import date, datetime, time as dt_time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from config import *
from utils import *
from database.repository import list_stocks, get_trade_dates
from database.status_history import refresh_stock_status_history
from database.seal_records import refresh_limit_up_seal_records
from collectors.providers import fetch_ths_limit_up_pool

# ============================================================================
def save_limit_up_pool_result(conn: sqlite3.Connection, result: Mapping[str, Any], fetched_at: str) -> None:
    day = result["date"]
    ok = result.get("status") == "ok"
    rows = result.get("rows") or []
    with conn:
        conn.execute("DELETE FROM limit_up_pool WHERE trade_date = ?", (day,))
        if ok and rows:
            conn.executemany(
                """
                INSERT INTO limit_up_pool
                    (trade_date, stock_code, name, latest, change_rate, turnover_rate, high_days,
                     limit_up_type, open_num, is_new, source, fetched_at)
                VALUES (:trade_date, :stock_code, :name, :latest, :change_rate, :turnover_rate, :high_days,
                        :limit_up_type, :open_num, :is_new, :source, :fetched_at)
                """,
                [{**r, "source": r.get("source") or SOURCE_THS_POOL, "fetched_at": fetched_at} for r in rows],
            )
        conn.execute(
            """
            INSERT INTO limit_up_pool_fetches (trade_date, status, row_count, source, message, fetched_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(trade_date) DO UPDATE SET
                status = excluded.status, row_count = excluded.row_count, source = excluded.source,
                message = excluded.message, fetched_at = excluded.fetched_at
            """,
            (day, result.get("status", "failed"), len(rows) if ok else 0, SOURCE_THS_POOL,
             None if ok else (result.get("error") or "unknown")[:1000], fetched_at),
        )


def load_stored_pool_results(conn: sqlite3.Connection, dates: Sequence[str]) -> dict[str, dict[str, Any]]:
    fetches = {r["trade_date"]: dict(r) for r in conn.execute("SELECT * FROM limit_up_pool_fetches").fetchall()}
    out: dict[str, dict[str, Any]] = {}
    for day in dates:
        meta = fetches.get(day)
        if not meta:
            continue
        if meta["status"] != "ok":
            out[day] = {"status": "failed", "date": day, "rows": [], "total": 0, "error": meta.get("message")}
            continue
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM limit_up_pool WHERE trade_date = ? ORDER BY stock_code", (day,)).fetchall()]
        out[day] = {"status": "ok", "date": day, "rows": rows, "total": len(rows), "error": None}
    return out


def fetch_ths_pools(dates: Sequence[str], workers: int = 4, retries: int = 2, backoff: float = 1.0) -> dict[str, dict[str, Any]]:
    results: dict[str, dict[str, Any]] = {}
    if not dates:
        return results
    with ThreadPoolExecutor(max_workers=min(max(1, workers), len(dates))) as executor:
        future_to_date = {executor.submit(fetch_ths_limit_up_pool, d, retries, backoff): d for d in dates}
        for future in as_completed(future_to_date):
            day = future_to_date[future]
            try:
                results[day] = future.result()
            except Exception as exc:  # noqa: BLE001
                results[day] = {"status": "failed", "date": day, "rows": [], "total": 0,
                                "error": f"{type(exc).__name__}: {exc}"[:500]}
    return results


def _pool_mainboard_map(rows: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """涨停池中沪深主板（60/00）且非 ST / 非退市整理的股票。"""
    out: dict[str, Mapping[str, Any]] = {}
    for r in rows:
        code = str(r.get("stock_code") or "")
        name = str(r.get("name") or "")
        if not code.startswith(MAIN_BOARD_CODE_PREFIXES):
            continue
        if is_st_name(name) or is_delisting_name(name):
            continue
        out[code] = r
    return out


def reconcile_limit_info_with_pools(
    conn: sqlite3.Connection,
    window_dates: Sequence[str],
    trade_date: str,
    pool_results: Mapping[str, Mapping[str, Any]],
    computed_at: str | None = None,
) -> dict[str, Any]:
    """用同花顺官方涨停池逐日覆盖/校验 stock_limit_info 的最终涨跌停状态。

    - 旧 is_limit_up（兼容字段）：涨停池校验成功的日期以官方涨停池为准；其余日期保留规则计算值。
    - closed_at_limit：规则口径（收盘价达到涨停价，沿用 computed_is_limit_up 值）。
    - sealed_limit_up：官方涨停池封板状态（校验日 0/1；未校验日 NULL）。
    - hit_limit_up：核心策略口径 = closed_at_limit（收盘涨停）；官方涨停池仅验证封板状态。
    - 涨停池命中个股的 limit_up_price 直接采用官方涨停价（股池 latest）。
    """
    from database.status_history import iter_window_rows
    universe_stocks = list_stocks(conn, in_universe_only=True)
    universe_codes = {s["stock_code"] for s in universe_stocks}
    stock_names = {r[0]: r[1] for r in conn.execute("SELECT stock_code, name FROM stock_basic").fetchall()}
    pending_pairs: set[tuple[str, str]] = set()
    if window_dates:
        ws, we = window_dates[0], window_dates[-1]
        for r in conn.execute(
            "SELECT stock_code, trade_date FROM stock_limit_info WHERE prev_close_source = 'ex_rights_pending'"
        ).fetchall():
            if ws <= r[1] <= we:
                pending_pairs.add((r[1], r[0]))
    # 一次性读取窗口内全部涨停信息并分组，避免对每个交易日重复 JOIN 查询导致数十万次随机回表。
    date_set = set(window_dates)
    local_by_day: dict[str, dict[str, tuple[Any, ...]]] = {}
    if window_dates:
        for r in iter_window_rows(
            conn, "stock_limit_info",
            "trade_date, stock_code, computed_is_limit_up, is_limit_up, limit_up_price, is_limit_down, "
            "is_limit_up_source, pool_verified, closed_at_limit, sealed_limit_up, hit_limit_up, hit_limit_up_source",
            window_dates[0], window_dates[-1],
        ):
            if r[0] in date_set and r[1] in universe_codes:
                local_by_day.setdefault(r[0], {})[r[1]] = tuple(r[2:])

    verified_dates: list[str] = []
    failed_dates: list[dict[str, str]] = []
    raw_pool_rows_total = 0
    pool_events_total = 0
    total_diffs = 0
    diffs_on_ex_rights_days = 0
    computed_only_total = 0
    pool_only_total = 0
    computed_only_examples: list[dict[str, Any]] = []
    pool_only_examples: list[dict[str, Any]] = []
    rows_updated = 0
    target_stats: dict[str, Any] = {
        "verified": False, "computed_count": 0, "pool_count": 0, "matched": 0,
        "only_computed": [], "only_pool": [],
    }
    computed_at = computed_at or now_iso()

    with conn:
        for day in window_dates:
            res = pool_results.get(day)
            if not res or res.get("status") != "ok":
                failed_dates.append({"date": day, "error": (res or {}).get("error") or "未获取涨停池"})
                continue
            pool_rows = res.get("rows") or []
            raw_pool_rows_total += len(pool_rows)
            pool_map = {c: r for c, r in _pool_mainboard_map(pool_rows).items() if c in universe_codes}
            local_by_code = local_by_day.get(day, {})
            pool_codes = set(pool_map)
            computed_codes = {c for c, row in local_by_code.items() if row[0] == 1}
            only_computed = sorted(computed_codes - pool_codes)
            only_pool = sorted(pool_codes - computed_codes)
            target_stats_day = {
                "computed_count": len(computed_codes), "pool_count": len(pool_codes),
                "matched": len(computed_codes & pool_codes), "only_computed": only_computed, "only_pool": only_pool,
            }

            updates: list[dict[str, Any]] = []
            for code, row in local_by_code.items():
                # row: (computed_is_limit_up, is_limit_up, limit_up_price, is_limit_down, is_limit_up_source,
                #       pool_verified, closed_at_limit, sealed_limit_up, hit_limit_up, hit_limit_up_source)
                in_pool = code in pool_map
                final = 1 if in_pool else 0
                closed = row[0]
                hit = closed  # 核心策略口径：收盘涨停
                new_up = pool_map[code].get("latest") if in_pool and pool_map[code].get("latest") is not None else row[2]
                new_down = 0 if in_pool else row[3]
                hit_source = "close_at_limit_rule" if hit is not None else None
                # 只更新真正发生变化的行：重复质量复检时几乎零写入，显著缩短耗时并减少数据库膨胀
                old_up = row[2]
                same_up = (old_up is None and new_up is None) or (
                    old_up is not None and new_up is not None and abs(float(old_up) - float(new_up)) < 1e-9
                )
                if (
                    int(row[5] or 0) == 1
                    and row[1] == final
                    and row[3] == new_down
                    and row[4] == SOURCE_THS_POOL
                    and same_up
                    and row[6] == closed
                    and row[7] == final
                    and row[8] == hit
                    and row[9] == hit_source
                ):
                    continue
                updates.append({
                    "is_limit_up": final, "limit_up_price": new_up, "is_limit_down": new_down,
                    "is_limit_up_source": SOURCE_THS_POOL, "pool_verified": 1,
                    "closed_at_limit": closed, "sealed_limit_up": final,
                    "hit_limit_up": hit, "hit_limit_up_source": hit_source,
                    "stock_code": code, "trade_date": day,
                })
            if updates:
                rows_updated += len(updates)
                conn.executemany(
                    """
                    UPDATE stock_limit_info
                    SET is_limit_up = :is_limit_up, limit_up_price = :limit_up_price,
                        is_limit_down = :is_limit_down, is_limit_up_source = :is_limit_up_source,
                        pool_verified = 1, computed_at = :computed_at,
                        closed_at_limit = :closed_at_limit, sealed_limit_up = :sealed_limit_up,
                        hit_limit_up = :hit_limit_up, hit_limit_up_source = :hit_limit_up_source
                    WHERE stock_code = :stock_code AND trade_date = :trade_date
                    """,
                    [{**u, "computed_at": computed_at} for u in updates],
                )

            verified_dates.append(day)
            pool_events_total += len(pool_codes)
            total_diffs += len(only_computed) + len(only_pool)
            computed_only_total += len(only_computed)
            pool_only_total += len(only_pool)
            for code in only_computed:
                is_pending = (day, code) in pending_pairs
                if is_pending:
                    diffs_on_ex_rights_days += 1
                if len(computed_only_examples) < 30:
                    computed_only_examples.append({"trade_date": day, "stock_code": code,
                                                   "name": stock_names.get(code), "ex_rights_pending": is_pending})
            for code in only_pool:
                is_pending = (day, code) in pending_pairs
                if is_pending:
                    diffs_on_ex_rights_days += 1
                if len(pool_only_examples) < 30:
                    pool_only_examples.append({"trade_date": day, "stock_code": code,
                                               "name": (pool_map.get(code) or {}).get("name") or stock_names.get(code),
                                               "ex_rights_pending": is_pending})
            if day == trade_date:
                target_stats = {"verified": True, **target_stats_day}

        # 部分运行或目标日涨停池未成功时，目标日统计退回规则计算口径
        if not target_stats["verified"]:
            row = conn.execute(
                """
                SELECT COUNT(*) AS n FROM stock_limit_info l JOIN stock_basic b ON b.stock_code = l.stock_code
                WHERE l.trade_date = ? AND b.in_universe = 1 AND l.computed_is_limit_up = 1
                """, (trade_date,)).fetchone()
            target_stats["computed_count"] = int(row["n"] or 0)

    dates_total = len(window_dates)
    if dates_total and len(verified_dates) == dates_total and total_diffs == 0:
        status = "ok"
    elif verified_dates:
        status = "partial"
    else:
        status = "unavailable"
    return {
        "status": status, "source": SOURCE_THS_POOL, "trade_date": trade_date,
        "dates_total": dates_total, "dates_verified": len(verified_dates), "dates_failed": len(failed_dates),
        "failed_dates": failed_dates[:20],
        "computed_count": target_stats["computed_count"], "pool_count": target_stats["pool_count"],
        "matched": target_stats["matched"],
        "only_computed": target_stats["only_computed"][:30], "only_pool": target_stats["only_pool"][:30],
        "target_verified": target_stats["verified"],
        "pool_events_total": pool_events_total, "raw_pool_rows_total": raw_pool_rows_total,
        "total_diffs": total_diffs, "computed_only_total": computed_only_total, "pool_only_total": pool_only_total,
        "diffs_on_ex_rights_days": diffs_on_ex_rights_days,
        "computed_only_examples": computed_only_examples, "pool_only_examples": pool_only_examples,
        "rows_updated": rows_updated,
        "error": failed_dates[0]["error"] if failed_dates else None,
    }


def fetch_and_reconcile_pools(
    conn: sqlite3.Connection,
    window_dates: Sequence[str],
    trade_date: str,
    workers: int = 4,
    retries: int = 2,
    backoff: float = 1.0,
    offline: bool = False,
) -> dict[str, Any]:
    """抓取（或离线读取）窗口内全部交易日的同花顺官方涨停池并完成校验。

    增量优化：历史交易日已成功抓取的官方涨停池直接复用（历史榜单不会变化），
    只刷新目标交易日及之前失败/缺失的日期；首次运行才抓取整个窗口。
    """
    if offline:
        results = load_stored_pool_results(conn, window_dates)
        logger.info("离线读取已存同花顺涨停池：%s/%s 个交易日", len(results), len(window_dates))
    else:
        stored = load_stored_pool_results(conn, window_dates)
        to_fetch = [
            d for d in window_dates
            if d not in stored or stored[d].get("status") != "ok" or d >= trade_date
        ]
        results = {d: res for d, res in stored.items() if d in window_dates and d not in to_fetch}
        reused = len(window_dates) - len(to_fetch)
        if to_fetch:
            logger.info(
                "同花顺官方涨停池：复用已存 %s 个交易日，抓取/刷新 %s 个交易日（workers=%s）...",
                reused, len(to_fetch), workers,
            )
            fresh = fetch_ths_pools(to_fetch, workers=workers, retries=retries, backoff=backoff)
            results.update(fresh)
            ts = now_iso()
            for day in to_fetch:
                save_limit_up_pool_result(conn, fresh[day], ts)
        ok_n = sum(1 for d in window_dates if results.get(d, {}).get("status") == "ok")
        logger.info("同花顺涨停池获取完成：成功 %s/%s 个交易日（复用 %s，新抓取 %s）",
                    ok_n, len(window_dates), reused, len(to_fetch))
    summary = reconcile_limit_info_with_pools(conn, window_dates, trade_date, results, now_iso())
    # V1.1：统一三口径后，同步刷新历史股票状态与封板/炸板/回封记录
    history_stats = refresh_stock_status_history(conn, dates=window_dates, preserve_known_st=True)
    seal_stats = refresh_limit_up_seal_records(conn, dates=window_dates)
    summary["status_history"] = history_stats
    summary["seal_records"] = seal_stats
    logger.info(
        "涨停池校验完成：%s/%s 个交易日；规则计算与官方股池差异 %s 处（仅计算有 %s、仅股池有 %s，其中除权待定日 %s）；"
        "目标日规则计算 %s 只 / 官方股池 %s 只 / 匹配 %s 只；状态更新 %s 行；历史状态 %s 行；封板记录 %s 行"
        "（封板 %s、炸板/打开 %s、回封 %s）",
        summary["dates_verified"], summary["dates_total"], summary["total_diffs"],
        summary["computed_only_total"], summary["pool_only_total"], summary["diffs_on_ex_rights_days"],
        summary["computed_count"], summary["pool_count"], summary["matched"], summary.get("rows_updated", 0),
        history_stats.get("rows", 0), seal_stats.get("rows", 0), seal_stats.get("sealed", 0),
        seal_stats.get("broken", 0), seal_stats.get("resealed", 0),
    )
    return summary

