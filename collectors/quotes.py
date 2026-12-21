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
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, as_completed, wait
from contextlib import contextmanager
from dataclasses import asdict, dataclass, fields, replace
from datetime import date, datetime, time as dt_time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from config import *
from utils import *
from collectors.providers import baostock_worker_chunk, baostock_worker_init, fetch_bundle, new_bundle

# ---------------------------- 行情标准化准备 ---------------------------------
def prepare_raw_quotes(bundle: Mapping[str, Any], stock_code: str, window_start: str,
                       window_end: str, collected_at: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for r in bundle.get("raw", []):
        day = to_iso_date(r.get("trade_date"))
        if not day or day < window_start or day > window_end:
            continue
        o, h, l, c = (safe_float(r.get(k)) for k in ("open", "high", "low", "close"))
        if None in (o, h, l, c):
            continue
        rows.append({
            "stock_code": stock_code, "trade_date": day,
            "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
            "prev_close": round_or_none(safe_float(r.get("prev_close")), 4),
            "prev_close_source": r.get("prev_close_source"),
            "volume_shares": round_or_none(safe_float(r.get("volume_shares")), 2),
            "amount_yuan": round_or_none(safe_float(r.get("amount_yuan")), 2),
            "amplitude_pct": round_or_none(safe_float(r.get("amplitude_pct")), 4),
            "pct_change_pct": round_or_none(safe_float(r.get("pct_change_pct")), 4),
            "change_amount": round_or_none(safe_float(r.get("change_amount")), 4),
            "turnover_rate_pct": round_or_none(safe_float(r.get("turnover_rate_pct")), 4),
            "outstanding_share": round_or_none(safe_float(r.get("outstanding_share")), 2),
            "is_st": r.get("is_st"), "is_trading": r.get("is_trading", 1),
            "source": r.get("source") or bundle.get("raw_provider") or "unknown",
            "collected_at": collected_at,
        })
    rows.sort(key=lambda x: x["trade_date"])
    return rows


def prepare_adjusted_quotes(bundle: Mapping[str, Any], stock_code: str, window_start: str, window_end: str,
                            raw_rows: Sequence[Mapping[str, Any]], collected_at: str) -> list[dict[str, Any]]:
    raw_close = {r["trade_date"]: r["close"] for r in raw_rows}
    rows: list[dict[str, Any]] = []
    for r in bundle.get("adjusted", []):
        day = to_iso_date(r.get("trade_date"))
        if not day or day < window_start or day > window_end:
            continue
        o, h, l, c = (safe_float(r.get(k)) for k in ("open", "high", "low", "close"))
        if None in (o, h, l, c):
            continue
        factor = safe_float(r.get("qfq_factor"))
        if factor is None or factor <= 0:
            raw_c = raw_close.get(day)
            if raw_c and c and c > 0:
                factor = raw_c / c
        rows.append({
            "stock_code": stock_code, "trade_date": day,
            "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
            "qfq_factor": round(factor, 8) if factor is not None else None,
            "volume_shares": round_or_none(safe_float(r.get("volume_shares")), 2),
            "amount_yuan": round_or_none(safe_float(r.get("amount_yuan")), 2),
            "turnover_rate_pct": round_or_none(safe_float(r.get("turnover_rate_pct")), 4),
            "adjust_type": "qfq",
            "source": r.get("source") or bundle.get("adjusted_provider") or "unknown",
            "collected_at": collected_at,
        })
    rows.sort(key=lambda x: x["trade_date"])
    return rows


def prepare_trade_status(bundle: Mapping[str, Any], stock_code: str, window_start: str,
                         window_end: str) -> list[dict[str, Any]]:
    by_day: dict[str, dict[str, Any]] = {}
    fallback_source = bundle.get("raw_provider") or "unknown"
    for r in bundle.get("status", []):
        day = to_iso_date(r.get("trade_date"))
        if not day or day < window_start or day > window_end:
            continue
        by_day[day] = {"stock_code": stock_code, "trade_date": day, "is_trading": r.get("is_trading"),
                       "is_st": r.get("is_st"), "source": r.get("source") or fallback_source}
    return [by_day[d] for d in sorted(by_day)]


# ---------------------------- 批量采集调度 -----------------------------------
_BATCH_CHUNK_SIZE = 8


def _failed_bundle(code: str, provider: str, error_type: str, message: str) -> dict[str, Any]:
    b = new_bundle(provider, code)
    b.update(raw_error=message[:1500], raw_error_type=error_type,
             adjusted_error="跳过：不复权行情获取失败", adjusted_error_type="Skipped")
    return b


def _fetch_with_process_pool(codes: Sequence[str], start: str, end: str, provider: str,
                             settings: Settings, chunk_size: int) -> Iterator[dict[str, Any]]:
    """Baostock 专用：每个子进程维持独立登录会话；分块处理以隔离进程异常。"""
    n_chunks = max(1, (len(codes) + chunk_size - 1) // chunk_size)
    parts = chunk_list(list(codes), n_chunks)
    tasks = [(part, start, end, settings.max_retries, settings.retry_backoff_seconds) for part in parts]
    worker_count = min(_provider_workers(provider, settings), len(tasks))
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=worker_count, mp_context=ctx,
                             initializer=baostock_worker_init) as executor:
        future_to_codes = {executor.submit(baostock_worker_chunk, task): list(task[0]) for task in tasks}
        for future in as_completed(future_to_codes):
            chunk_codes = future_to_codes[future]
            try:
                bundles = future.result()
                if len(bundles) != len(chunk_codes):
                    raise RuntimeError(f"子进程返回数量不匹配：期望 {len(chunk_codes)}，实际 {len(bundles)}")
                for bundle in bundles:
                    yield bundle
            except Exception as exc:  # noqa: BLE001
                logger.warning("Baostock 子进程分块失败（%s 只）：%s", len(chunk_codes), exc)
                for code in chunk_codes:
                    yield _failed_bundle(code, provider, "WorkerProcessError", f"{type(exc).__name__}: {exc}")


def _provider_workers(provider: str, settings: Settings) -> int:
    """按数据源特性限制并发：东方财富/新浪对高并发敏感，同花顺可使用更高默认并发。"""
    caps = {"eastmoney": 8, "sina": 8, "baostock": 8}
    workers = max(1, int(settings.max_workers))
    cap = caps.get(provider)
    return min(workers, cap) if cap else workers


def _fetch_with_threads(codes: Sequence[str], start: str, end: str, provider: str,
                        settings: Settings) -> Iterator[dict[str, Any]]:
    """有界并发采集：最多保持 2×workers 个任务在队列中，支持调用方熔断后提前停止提交。"""
    code_list = list(codes)
    if not code_list:
        return
    workers = min(_provider_workers(provider, settings), len(code_list))
    if workers <= 1:
        for code in code_list:
            try:
                yield fetch_bundle(provider, code, start, end,
                                   settings.max_retries, settings.retry_backoff_seconds)
            except Exception as exc:  # noqa: BLE001
                yield _failed_bundle(code, provider, type(exc).__name__, str(exc))
        return
    executor = ThreadPoolExecutor(max_workers=workers)
    pending: dict[Any, str] = {}
    code_iter = iter(code_list)
    max_inflight = workers * 2

    def submit_more() -> None:
        while len(pending) < max_inflight:
            try:
                code = next(code_iter)
            except StopIteration:
                return
            future = executor.submit(fetch_bundle, provider, code, start, end,
                                     settings.max_retries, settings.retry_backoff_seconds)
            pending[future] = code

    try:
        submit_more()
        while pending:
            done, _ = wait(list(pending.keys()), return_when=FIRST_COMPLETED)
            for future in done:
                code = pending.pop(future)
                try:
                    yield future.result()
                except Exception as exc:  # noqa: BLE001
                    yield _failed_bundle(code, provider, type(exc).__name__, str(exc))
            submit_more()
    finally:
        # 调用方提前 break（主数据源熔断）时取消尚未开始的请求，不再继续提交剩余股票。
        for future in list(pending.keys()):
            future.cancel()
        executor.shutdown(wait=False, cancel_futures=True)


def fetch_bundles_for_stocks(codes: Sequence[str], start: str, end: str, provider: str,
                             settings: Settings, chunk_size: int = _BATCH_CHUNK_SIZE) -> Iterator[dict[str, Any]]:
    if not codes:
        return
    if provider == "baostock" and _provider_workers(provider, settings) > 1 and settings.use_process_pool:
        yield from _fetch_with_process_pool(codes, start, end, provider, settings, chunk_size)
        return
    if _provider_workers(provider, settings) > 1:
        yield from _fetch_with_threads(codes, start, end, provider, settings)
        return
    for code in codes:
        try:
            yield fetch_bundle(provider, code, start, end, settings.max_retries, settings.retry_backoff_seconds)
        except Exception as exc:  # noqa: BLE001
            yield _failed_bundle(code, provider, type(exc).__name__, str(exc))

