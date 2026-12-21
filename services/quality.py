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
from config import _SEVERITY_RANK
from utils import *
from database.repository import replace_quality_logs, list_stocks, get_trade_dates, get_limit_up_on_date, list_runs, get_run
from strategies.limit_rules import validate_limit_rows

# ============================================================================
CHECK_SPECS: dict[str, dict[str, str]] = {
    "history_sufficient": {"title": "历史行情≥60个交易日", "expected": "≥60 个交易日（新上市不足记 warning）"},
    "target_date_bar": {"title": "目标交易日行情", "expected": "目标交易日存在不复权K线或可识别的停牌状态"},
    "missing_trading_days": {"title": "窗口交易日连续性", "expected": "窗口内交易日无缺口，或缺口可确认为停牌"},
    "known_suspension_days": {"title": "窗口内停牌提示", "expected": "停牌日不计入行情（warning 仅提示，第二阶段须排除）"},
    "ohlc_valid": {"title": "不复权OHLC逻辑", "expected": "价格>0，low≤open/close≤high"},
    "adjusted_ohlc_valid": {"title": "前复权OHLC逻辑", "expected": "价格>0，low≤open/close≤high"},
    "volume_invalid": {"title": "成交量有效性", "expected": "成交量>0"},
    "amount_missing": {"title": "成交额完整性", "expected": "成交额存在且≥0"},
    "prev_close_present": {"title": "前收盘价完整性", "expected": "每行均有前收盘价（用于计算实际涨停价）"},
    "prev_close_verified": {"title": "前收盘价口径确认", "expected": "数据源官方前收盘，或经前复权一致性确认的非除权日上一收盘"},
    "ex_rights_reference_pending": {"title": "除权除息日前收盘待定", "expected": "疑似除权日不近似反推前收盘；实际涨停状态由同花顺官方涨停池校验（warning）"},
    "first_day_prev_close_pending": {"title": "首行/上市首日前收盘待定", "expected": "K线首行（通常为上市首日）无前收盘价，留空不近似（warning）"},
    "pct_change_consistent": {"title": "涨跌幅一致性", "expected": "与 close/prev_close 重算值误差≤0.05个百分点"},
    "turnover_present": {"title": "换手率非缺失", "expected": "缺失不得按0处理，标记异常并排除"},
    "turnover_range": {"title": "换手率数值范围", "expected": "0≤换手率≤100（百分比口径）"},
    "adjusted_aligned": {"title": "前复权日期对齐", "expected": "不复权与前复权行情按日期一一对应"},
    "adjusted_factor_consistent": {"title": "复权因子一致性", "expected": "qfq_factor == raw_close / qfq_close"},
    "adjusted_volume_consistent": {"title": "前复权量额一致性", "expected": "前复权成交量/成交额与不复权一致（误差≤1%）"},
    "limit_info_complete": {"title": "涨停价信息完整性", "expected": "每个交易日均有涨停价/跌停价记录且可计算"},
    "limit_info_consistent": {"title": "涨停状态一致性", "expected": "收盘价、涨停价与涨跌停状态逻辑一致"},
    "historical_st_days": {"title": "窗口内历史ST提示", "expected": "观察窗口内存在历史ST交易日时提示（info）"},
}
CHECK_ORDER: tuple[str, ...] = tuple(CHECK_SPECS.keys())


def _issue(check_name: str, severity: str, message: str, metric_value: float | None = None) -> dict[str, Any]:
    return {"check_name": check_name, "severity": severity, "passed": 0, "metric_value": metric_value,
            "expected": CHECK_SPECS[check_name]["expected"], "message": message}


def _valid_ohlc(row: Mapping[str, Any]) -> bool:
    o, h, l, c = (safe_float(row.get(k)) for k in ("open", "high", "low", "close"))
    if None in (o, h, l, c) or min(o, h, l, c) <= 0:  # type: ignore[type-var]
        return False
    tol = 0.0001
    return (l <= min(o, c) + tol and h >= max(o, c) - tol and h >= l - tol)  # type: ignore[operator]


def _preview(values: Sequence[Any], limit: int = 5) -> str:
    shown = ", ".join(str(v) for v in values[:limit])
    return shown + (" ..." if len(values) > limit else "")


def evaluate_stock_quality(
    stock: Mapping[str, Any],
    raw_rows: Sequence[Mapping[str, Any]],
    adjusted_rows: Sequence[Mapping[str, Any]],
    limit_rows: Sequence[Mapping[str, Any]],
    status_rows: Sequence[Mapping[str, Any]],
    expected_dates: Sequence[str],
    trade_date: str,
    min_required_days: int = 60,
) -> list[dict[str, Any]]:
    """对单只股票执行全部个股级质量检查，返回问题列表（空表示全部通过）。"""
    issues: list[dict[str, Any]] = []
    expected_set = set(expected_dates)
    raw_by_day = {r["trade_date"]: r for r in raw_rows if r["trade_date"] in expected_set}
    adj_by_day = {r["trade_date"]: r for r in adjusted_rows if r["trade_date"] in expected_set}
    limit_by_day = {r["trade_date"]: r for r in limit_rows if r["trade_date"] in expected_set}
    status_by_day = {r["trade_date"]: r for r in status_rows if r["trade_date"] in expected_set}
    expected_count, actual_count = len(expected_dates), len(raw_by_day)
    list_date = stock.get("list_date")

    # 1) 60 日历史
    if expected_count == 0:
        issues.append(_issue("history_sufficient", "warning",
                             f"上市日期 {list_date} 晚于观察窗口，窗口内无预期交易日", 0.0))
    elif expected_count < min_required_days:
        issues.append(_issue("history_sufficient", "warning",
                             f"新上市股票：窗口内预期仅 {expected_count} 个交易日、实际 {actual_count} 条，"
                             f"不足 {min_required_days} 个交易日，不满足完整窗口条件", float(actual_count)))
    elif actual_count < min_required_days:
        issues.append(_issue("history_sufficient", "error",
                             f"历史行情不足：窗口内预期 {expected_count} 个交易日，实际仅 {actual_count} 条，"
                             f"少于 {min_required_days} 条", float(actual_count)))

    # 2) 目标交易日 K 线
    if trade_date in expected_set and trade_date not in raw_by_day:
        st = status_by_day.get(trade_date)
        msg = ("目标交易日停牌（交易状态明确为停牌），无当日行情" if st and st.get("is_trading") == 0
               else "目标交易日缺少行情，且无明确停牌状态（停牌或行情未更新）")
        issues.append(_issue("target_date_bar", "warning", msg, 0.0))

    # 3) 窗口缺口：区分已知停牌与无法解释的缺失
    missing_days = [d for d in expected_dates if d not in raw_by_day]
    if missing_days:
        known = [d for d in missing_days if status_by_day.get(d, {}).get("is_trading") == 0]
        unverified = [d for d in missing_days if d not in known]
        if known:
            issues.append(_issue("known_suspension_days", "warning",
                                 f"窗口内已知停牌 {len(known)} 个交易日：{_preview(known)}；"
                                 "第二阶段不得直接通过摩擦区间筛选", float(len(known))))
        if unverified:
            issues.append(_issue("missing_trading_days", "error",
                                 f"窗口内缺少 {len(unverified)} 个交易日行情且无法确认停牌：{_preview(unverified)}"
                                 "（可能为停牌或数据缺失，不得当作满足条件）", float(len(unverified))))

    # 4) 逐日字段校验
    bad_ohlc: list[str] = []
    bad_adj_ohlc: list[str] = []
    bad_vol: list[str] = []
    bad_amt: list[str] = []
    missing_prev: list[str] = []
    pending_ex: list[str] = []
    first_pending: list[str] = []
    unverified_prev: list[str] = []
    pct_bad: list[str] = []
    missing_turn: list[str] = []
    bad_turn: list[str] = []
    missing_limit: list[str] = []
    for day in expected_dates:
        raw = raw_by_day.get(day)
        if not raw:
            continue
        if not _valid_ohlc(raw):
            bad_ohlc.append(day)
        vol, amt = safe_float(raw.get("volume_shares")), safe_float(raw.get("amount_yuan"))
        if vol is None or vol <= 0:
            bad_vol.append(day)
        if amt is None or amt < 0:
            bad_amt.append(day)
        prev, close = safe_float(raw.get("prev_close")), safe_float(raw.get("close"))
        lim = limit_by_day.get(day)
        lim_prev_pending = lim is not None and lim.get("prev_close_source") == "ex_rights_pending"
        if prev is None or prev <= 0:
            if raw.get("prev_close_source") == "ex_rights_pending" or lim_prev_pending:
                pending_ex.append(day)
            elif raw.get("prev_close_source") == "prev_close_pending" or (
                list_date is not None and day == list_date
            ):
                first_pending.append(day)
            else:
                missing_prev.append(day)
        elif lim_prev_pending:
            pending_ex.append(day)
        else:
            if raw.get("prev_close_source") not in VERIFIED_PREV_CLOSE_SOURCES:
                unverified_prev.append(day)
            stored = safe_float(raw.get("pct_change_pct"))
            if stored is not None and close is not None and abs((close / prev - 1.0) * 100.0 - stored) > 0.05:
                pct_bad.append(day)
        turn = safe_float(raw.get("turnover_rate_pct"))
        if turn is None:
            missing_turn.append(day)
        elif turn < 0 or turn > 100:
            bad_turn.append(day)
        if lim is None:
            missing_limit.append(day)
        elif lim.get("limit_rule") not in ("ipo_no_limit_first_5d",) and safe_float(lim.get("limit_up_price")) is None:
            # 除权待定日/首行且已由同花顺涨停池校验为非涨停：涨停价留空属于明确口径，不算缺失；
            # 其他原因（参考价不可信/规则未知/价格冲突）导致无法计算涨停价则记为缺失。
            if not ((day in pending_ex or day in first_pending) and int(lim.get("pool_verified") or 0) == 1 and lim.get("is_limit_up") == 0):
                missing_limit.append(day)

    if bad_ohlc:
        issues.append(_issue("ohlc_valid", "error", f"{len(bad_ohlc)} 个交易日OHLC逻辑异常：{_preview(bad_ohlc)}", float(len(bad_ohlc))))
    if bad_vol:
        issues.append(_issue("volume_invalid", "error", f"{len(bad_vol)} 个交易日成交量缺失或≤0：{_preview(bad_vol)}", float(len(bad_vol))))
    if bad_amt:
        issues.append(_issue("amount_missing", "error", f"{len(bad_amt)} 个交易日成交额缺失或为负：{_preview(bad_amt)}", float(len(bad_amt))))
    if missing_prev:
        issues.append(_issue("prev_close_present", "error", f"{len(missing_prev)} 个交易日缺少前收盘价：{_preview(missing_prev)}", float(len(missing_prev))))
    if unverified_prev:
        issues.append(_issue("prev_close_verified", "warning",
                             f"{len(unverified_prev)} 个交易日的前收盘价为推导值（非官方口径），除权除息日涨停价可能偏差："
                             f"{_preview(unverified_prev)}", float(len(unverified_prev))))
    if pct_bad:
        issues.append(_issue("pct_change_consistent", "error",
                             f"{len(pct_bad)} 个交易日涨跌幅与 close/prev_close 重算不一致：{_preview(pct_bad)}", float(len(pct_bad))))
    if missing_turn:
        issues.append(_issue("turnover_present", "error", f"{len(missing_turn)} 个交易日换手率缺失，不得按0处理：{_preview(missing_turn)}", float(len(missing_turn))))
    if bad_turn:
        issues.append(_issue("turnover_range", "error", f"{len(bad_turn)} 个交易日换手率超出 0~100% 合理范围：{_preview(bad_turn)}", float(len(bad_turn))))
    if missing_limit:
        issues.append(_issue("limit_info_complete", "error", f"{len(missing_limit)} 个交易日缺少涨停价信息或无法计算：{_preview(missing_limit)}", float(len(missing_limit))))
    if pending_ex:
        issues.append(_issue("ex_rights_reference_pending", "warning",
                             f"窗口内 {len(pending_ex)} 个疑似除权除息日缺少官方前收盘价，已留空不近似反推：{_preview(pending_ex)}；"
                             "实际涨跌停状态以同花顺官方涨停池为准", float(len(pending_ex))))
    if first_pending:
        issues.append(_issue("first_day_prev_close_pending", "warning",
                             f"窗口内 {len(first_pending)} 个交易日为行情首行/上市首日，K线无前收盘价，已留空不近似："
                             f"{_preview(first_pending)}", float(len(first_pending))))

    # 5) 前复权对齐与复权因子
    raw_days, adj_days = set(raw_by_day), set(adj_by_day)
    missing_adj = sorted(raw_days - adj_days)
    if missing_adj:
        issues.append(_issue("adjusted_aligned", "error", f"{len(missing_adj)} 个交易日缺少前复权行情：{_preview(missing_adj)}", float(len(missing_adj))))
    factor_bad: list[str] = []
    adj_vol_bad: list[str] = []
    for day in sorted(raw_days & adj_days):
        adj = adj_by_day[day]
        raw_row = raw_by_day[day]
        if not _valid_ohlc(adj):
            bad_adj_ohlc.append(day)
        if raw_row.get("source") == "qfq:derived":
            # 仅前复权数据模式：raw 与 adj 同源，不再校验 raw_close/qfq_close 复权因子
            continue
        raw_c, qfq_c, factor = safe_float(raw_row.get("close")), safe_float(adj.get("close")), safe_float(adj.get("qfq_factor"))
        if raw_c and qfq_c and qfq_c > 0:
            if factor is None or factor <= 0 or abs(raw_c / qfq_c - factor) > max(0.001, factor * 0.001):
                factor_bad.append(day)
        rv, av = safe_float(raw_row.get("volume_shares")), safe_float(adj.get("volume_shares"))
        ra, aa = safe_float(raw_row.get("amount_yuan")), safe_float(adj.get("amount_yuan"))
        if (rv and rv > 0 and av is not None and abs(av / rv - 1.0) > 0.01) or (
            ra and ra > 0 and aa is not None and abs(aa / ra - 1.0) > 0.01
        ):
            adj_vol_bad.append(day)
    if bad_adj_ohlc:
        issues.append(_issue("adjusted_ohlc_valid", "error", f"{len(bad_adj_ohlc)} 个交易日前复权OHLC逻辑异常：{_preview(bad_adj_ohlc)}", float(len(bad_adj_ohlc))))
    if factor_bad:
        issues.append(_issue("adjusted_factor_consistent", "error",
                             f"{len(factor_bad)} 个交易日复权因子缺失或与 raw_close/qfq_close 不一致：{_preview(factor_bad)}",
                             float(len(factor_bad))))
    if adj_vol_bad:
        issues.append(_issue("adjusted_volume_consistent", "error",
                             f"{len(adj_vol_bad)} 个交易日前复权成交量/成交额与不复权不一致（可能为盘中快照或数据未定格）："
                             f"{_preview(adj_vol_bad)}", float(len(adj_vol_bad))))

    # 6) 涨停信息一致性（使用涨停记录自身保存的不复权收盘价校验涨停价，避免 qfq 价格与原始涨停价口径混淆）
    overlap_lim = [limit_by_day[d] for d in expected_dates if d in limit_by_day and d in raw_by_day]
    overlap_raw = []
    for d in expected_dates:
        if d in raw_by_day and d in limit_by_day:
            rr = dict(raw_by_day[d])
            lim_close = safe_float(limit_by_day[d].get("close"))
            if lim_close is not None:
                rr["close"] = lim_close
            overlap_raw.append(rr)
    lim_issues = validate_limit_rows(overlap_raw, overlap_lim) if overlap_lim else []
    if lim_issues:
        issues.append(_issue("limit_info_consistent", "error",
                             f"涨停信息校验失败（{len(lim_issues)} 项）：{_preview(lim_issues, 3)}", float(len(lim_issues))))

    # 7) 历史 ST 提示
    hist_st = [d for d in expected_dates if raw_by_day.get(d, {}).get("is_st") == 1]
    if hist_st:
        issues.append(_issue("historical_st_days", "info",
                             f"观察窗口内有 {len(hist_st)} 个历史ST交易日：{_preview(hist_st)}；"
                             "后续基础股票池过滤需使用当日状态", float(len(hist_st))))
    return issues


def _group_rows(rows: Sequence[Any]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        rec = dict(row)
        grouped[rec["stock_code"]].append(rec)
    return grouped


def _load_quality_data(conn: sqlite3.Connection, window_start: str, trade_date: str) -> tuple[Any, Any, Any, Any]:
    """只读取质量检查所需列，并过滤到当前入池股票；数据窗口覆盖表主体时顺序扫描。"""
    from database.status_history import iter_window_rows
    old_factory = conn.row_factory
    try:
        conn.row_factory = None
        universe_codes = {r[0] for r in conn.execute(
            "SELECT stock_code FROM stock_basic WHERE in_universe = 1").fetchall()}
        # V1.2：只使用前复权行情（stock_daily_adjusted）作为唯一行情数据源；
        # raw_g 由前复权行情派生（prev_close 为前一交易日前复权收盘），用于原有质量检查接口。
        prev_day = None
        try:
            row_pd = conn.execute(
                "SELECT MAX(trade_date) FROM trading_calendar WHERE trade_date < ?", (window_start,)
            ).fetchone()
            prev_day = row_pd[0] if row_pd else None
        except sqlite3.Error:
            prev_day = None
        seed_close: dict[str, float] = {}
        if prev_day:
            for r in conn.execute(
                    "SELECT stock_code, close FROM stock_daily_adjusted WHERE trade_date = ?", (prev_day,)):
                cf = safe_float(r[1])
                if cf is not None and cf > 0:
                    seed_close[r[0]] = cf
        raw_g: dict[str, list[dict[str, Any]]] = defaultdict(list)
        adj_g: dict[str, list[dict[str, Any]]] = defaultdict(list)
        adj_rows = []
        for r in iter_window_rows(
            conn, "stock_daily_adjusted",
            "stock_code, trade_date, open, high, low, close, qfq_factor, volume_shares, amount_yuan, "
            "turnover_rate_pct", window_start, trade_date,
        ):
            if r[0] in universe_codes:
                adj_rows.append(r)
        adj_rows.sort(key=lambda x: (x[0], x[1]))
        last_close: dict[str, float] = dict(seed_close)
        for r in adj_rows:
            code, day = r[0], r[1]
            o, h, l, c = r[2], r[3], r[4], r[5]
            prev = last_close.get(code)
            cf = safe_float(c)
            pf = safe_float(prev)
            pct = ((cf / pf - 1.0) * 100.0) if (cf is not None and pf is not None and pf > 0) else None
            raw_g[code].append({
                "trade_date": day, "open": o, "high": h, "low": l, "close": c,
                "volume_shares": r[7], "amount_yuan": r[8], "prev_close": prev,
                "prev_close_source": "previous_close_normal" if prev is not None else "prev_close_pending",
                "pct_change_pct": pct, "turnover_rate_pct": r[9], "is_st": None,
                "source": "qfq:derived",
            })
            adj_g[code].append({
                "trade_date": day, "open": o, "high": h, "low": l, "close": c,
                "qfq_factor": r[6], "volume_shares": r[7], "amount_yuan": r[8],
            })
            if cf is not None:
                last_close[code] = cf
        lim_g: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in iter_window_rows(
            conn, "stock_limit_info",
            "stock_code, trade_date, limit_pct, limit_up_price, pool_verified, is_limit_up, "
            "computed_is_limit_up, closed_at_limit, hit_limit_up, sealed_limit_up, limit_rule, "
            "limit_status, price_conflict, prev_close_source, close", window_start, trade_date,
        ):
            if r[0] in universe_codes:
                lim_g[r[0]].append({
                    "trade_date": r[1], "limit_pct": r[2], "limit_up_price": r[3], "pool_verified": r[4],
                    "is_limit_up": r[5], "computed_is_limit_up": r[6], "closed_at_limit": r[7],
                    "hit_limit_up": r[8], "sealed_limit_up": r[9], "limit_rule": r[10],
                    "limit_status": r[11], "price_conflict": r[12], "prev_close_source": r[13],
                    "close": r[14],
                })
        status_g: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in iter_window_rows(
            conn, "stock_trade_status", "stock_code, trade_date, is_trading", window_start, trade_date
        ):
            if r[0] in universe_codes:
                status_g[r[0]].append({"trade_date": r[1], "is_trading": r[2]})
        return raw_g, adj_g, lim_g, status_g
    finally:
        conn.row_factory = old_factory


def run_quality_checks(
    conn: sqlite3.Connection,
    run_id: str,
    trade_date: str,
    window: Mapping[str, Any],
    settings: Settings,
    stocks: Sequence[Mapping[str, Any]] | None = None,
    pool_check: Mapping[str, Any] | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """执行全量质量检查、写入 data_quality_logs，并返回汇总结果。"""
    created_at = created_at or now_iso()
    window_start = window["window_start"]
    window_dates = get_trade_dates(conn, window_start, trade_date)
    eval_stocks = list(stocks) if stocks is not None else list_stocks(conn, in_universe_only=True)
    eval_codes = {s["stock_code"] for s in eval_stocks}
    raw_g, adj_g, lim_g, status_g = _load_quality_data(conn, window_start, trade_date)

    per_stock_logs: list[dict[str, Any]] = []
    failed_by_check: dict[str, set[str]] = defaultdict(set)
    sev_by_check: dict[str, str] = {}
    issue_counts: Counter[str] = Counter()
    affected: set[str] = set()
    for stock in eval_stocks:
        code = stock["stock_code"]
        list_date = stock.get("list_date")
        expected_dates = [d for d in window_dates if not list_date or d >= list_date]
        issues = evaluate_stock_quality(
            stock, raw_g.get(code, []), adj_g.get(code, []), lim_g.get(code, []),
            status_g.get(code, []), expected_dates, trade_date, settings.min_required_trading_days,
        )
        for it in issues:
            cn, sev = it["check_name"], it["severity"]
            failed_by_check[cn].add(code)
            if _SEVERITY_RANK[sev] > _SEVERITY_RANK.get(sev_by_check.get(cn, "info"), 0):
                sev_by_check[cn] = sev
            issue_counts[sev] += 1
            if sev != "info":
                affected.add(code)
            per_stock_logs.append({
                "run_id": run_id, "trade_date": trade_date, "stock_code": code, "check_name": cn,
                "severity": sev, "passed": 0, "metric_value": it.get("metric_value"),
                "expected": it.get("expected"), "message": it.get("message"), "created_at": created_at,
            })

    total = len(eval_stocks)
    summary_logs: list[dict[str, Any]] = []
    check_rows: list[dict[str, Any]] = []
    for cn in CHECK_ORDER:
        failed = len(failed_by_check.get(cn, set()))
        passed_count = max(0, total - failed)
        sev = sev_by_check.get(cn, "info") if failed else "info"
        msg = f"{passed_count}/{total} 只通过；未通过 {failed} 只"
        summary_logs.append({
            "run_id": run_id, "trade_date": trade_date, "stock_code": None, "check_name": cn,
            "severity": sev, "passed": 1 if failed == 0 else 0, "metric_value": float(failed),
            "expected": CHECK_SPECS[cn]["expected"], "message": msg, "created_at": created_at,
        })
        check_rows.append({
            "check_name": cn, "title": CHECK_SPECS[cn]["title"], "severity": sev, "passed": failed == 0,
            "passed_stocks": passed_count, "failed_stocks": failed,
            "expected": CHECK_SPECS[cn]["expected"], "message": msg,
        })

    # ---------------- 运行级检查 ----------------
    run_checks: list[dict[str, Any]] = []
    target_date_stocks = sum(
        1 for c in eval_codes if any(r["trade_date"] == trade_date for r in raw_g.get(c, []))
    )
    coverage = (target_date_stocks / total) if total else 0.0
    coverage_ok = total > 0 and coverage >= settings.min_target_date_coverage
    run_checks.append({
        "check_name": "target_date_coverage", "title": "目标交易日行情覆盖率",
        "severity": "info" if coverage_ok else "error", "passed": coverage_ok,
        "metric_value": coverage, "expected": f"≥{settings.min_target_date_coverage:.1%}",
        "message": (f"目标交易日 {trade_date} 有行情 {target_date_stocks}/{total} 只，覆盖率 {coverage:.2%}"
                    + ("" if coverage_ok else "；行情可能尚未更新完成，不得视为正式结果")),
    })
    latest_list = [max((r["trade_date"] for r in raw_g.get(c, [])), default=None) for c in eval_codes]
    latest_dates = [d for d in latest_list if d]
    latest_market_date = max(latest_dates) if latest_dates else None
    latest_ok = latest_market_date == trade_date
    run_checks.append({
        "check_name": "latest_market_date", "title": "最新行情日期",
        "severity": "info" if latest_ok else "error", "passed": latest_ok, "metric_value": None,
        "expected": f"= {trade_date}",
        "message": f"评估股票的最新行情日期最大值 = {latest_market_date}" + ("" if latest_ok else f"，未达到目标交易日 {trade_date}"),
    })
    if pool_check is not None:
        verified_dates = int(pool_check.get("dates_verified") or 0)
        dates_total = int(pool_check.get("dates_total") or 0)
        if verified_dates > 0:
            ok = pool_check.get("status") == "ok"
            msg = (
                f"同花顺官方涨停池校验窗口内 {verified_dates}/{dates_total} 个交易日；"
                f"规则计算(computed_is_limit_up)与官方股池差异 {pool_check.get('total_diffs', 0)} 处"
                f"（仅计算有 {pool_check.get('computed_only_total', 0)}、仅股池有 {pool_check.get('pool_only_total', 0)}，"
                f"其中除权待定日 {pool_check.get('diffs_on_ex_rights_days', 0)}）；"
                f"目标日规则计算涨停 {pool_check.get('computed_count', 0)} 只、官方股池 {pool_check.get('pool_count', 0)} 只、"
                f"匹配 {pool_check.get('matched', 0)} 只；核心策略口径 hit_limit_up 采用收盘涨停，官方涨停池验证封板状态（sealed_limit_up）"
            )
            if pool_check.get("dates_failed"):
                msg += f"；另有 {pool_check['dates_failed']} 个交易日股池获取失败"
            run_checks.append({
                "check_name": "limit_up_pool_consistency", "title": "同花顺官方涨停池校验",
                "severity": "info" if ok else "warning", "passed": ok,
                "metric_value": float(pool_check.get("total_diffs") or 0),
                "expected": "窗口内全部交易日取得同花顺官方涨停池，且规则计算与官方涨停池一致",
                "message": msg,
            })
        else:
            run_checks.append({
                "check_name": "limit_up_pool_consistency", "title": "同花顺官方涨停池校验",
                "severity": "warning", "passed": False, "metric_value": None,
                "expected": "同花顺官方涨停池可用",
                "message": f"同花顺涨停池不可用（0/{dates_total} 个交易日），未完成官方校验：{pool_check.get('error') or '未知原因'}",
            })

    for rc in run_checks:
        summary_logs.append({
            "run_id": run_id, "trade_date": trade_date, "stock_code": None, "check_name": rc["check_name"],
            "severity": rc["severity"], "passed": 1 if rc["passed"] else 0,
            "metric_value": rc.get("metric_value"), "expected": rc["expected"],
            "message": rc["message"], "created_at": created_at,
        })

    all_logs = summary_logs + per_stock_logs
    replace_quality_logs(conn, run_id, all_logs)
    data_ready = bool(coverage_ok and latest_ok)
    quality = {
        "run_id": run_id, "trade_date": trade_date, "window_start": window_start,
        "evaluated_stocks": total, "target_date_stocks": target_date_stocks,
        "target_date_coverage": round(coverage, 6), "latest_market_date": latest_market_date,
        "data_ready": data_ready, "checks": check_rows, "run_checks": run_checks,
        "issue_counts": {"error": int(issue_counts.get("error", 0)), "warning": int(issue_counts.get("warning", 0)),
                         "info": int(issue_counts.get("info", 0))},
        "affected_stocks": len(affected),
        "error_stocks": len({r["stock_code"] for r in per_stock_logs if r["severity"] == "error"}),
        "warning_stocks": len({r["stock_code"] for r in per_stock_logs if r["severity"] == "warning"}),
        "pool_check": dict(pool_check) if pool_check is not None else None,
        "log_rows": len(all_logs),
    }
    logger.info("质量检查完成：评估 %s 只，目标日覆盖率 %.2f%%，错误 %s 条、警告 %s 条、提示 %s 条",
                total, coverage * 100, quality["issue_counts"]["error"], quality["issue_counts"]["warning"],
                quality["issue_counts"]["info"])
    return quality

