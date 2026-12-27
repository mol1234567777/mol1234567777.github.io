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
from database.repository import count_stocks, upsert_stock_basic
from collectors.providers import fetch_sh_main_board_df, fetch_sz_a_share_df

# ---------------------------- 股票列表（交易所官方列表经 AkShare） ------------
def normalize_name(raw: Any) -> str:
    if raw is None:
        return ""
    text = str(raw).replace("　", " ").strip()
    return re.sub(r"\s+", "", text)


def is_st_name(name: str) -> bool:
    return "ST" in name.upper()


def is_delisting_name(name: str) -> bool:
    return "退" in name


def _build_stock_record(
    code: Any, raw_name: Any, exchange: str, list_date: Any, total_shares: Any,
    float_shares: Any, industry: Any, snapshot_date: str, updated_at: str,
) -> dict[str, Any] | None:
    try:
        stock_code = normalize_stock_code(code)
    except ValueError:
        return None
    if exchange == "SH" and not stock_code.startswith("60"):
        return None
    if exchange == "SZ" and not stock_code.startswith("00"):
        return None
    if exchange not in {"SH", "SZ"}:
        return None
    name = normalize_name(raw_name)
    if not name:
        return None
    is_st = int(is_st_name(name))
    is_delisting = int(is_delisting_name(name))
    exclude_reason: str | None = None
    if is_st:
        exclude_reason = "ST股票"
    elif is_delisting:
        exclude_reason = "退市整理股票"
    return {
        "stock_code": stock_code, "name": name, "exchange": exchange, "board": BOARD_MAIN,
        "list_date": to_iso_date(list_date), "is_st": is_st, "is_delisting": is_delisting,
        "in_universe": 0 if exclude_reason else 1, "exclude_reason": exclude_reason,
        "total_shares": safe_float(total_shares), "float_shares": safe_float(float_shares),
        "industry": str(industry).strip() if industry not in (None, "") else None,
        "source": SOURCE_SSE if exchange == "SH" else SOURCE_SZSE,
        "snapshot_date": snapshot_date, "updated_at": updated_at,
    }


def parse_sh_list(df: Any, snapshot_date: str, updated_at: str) -> list[dict[str, Any]]:
    if df is None or len(df) == 0:
        raise ValueError("上交所主板股票列表为空")
    missing = {"证券代码", "证券简称"} - set(df.columns)
    if missing:
        raise ValueError(f"上交所股票列表缺少列：{sorted(missing)}")
    out: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        rec = _build_stock_record(row.get("证券代码"), row.get("证券简称"), "SH", row.get("上市日期"),
                                  None, None, None, snapshot_date, updated_at)
        if rec:
            out.append(rec)
    return out


def parse_sz_list(df: Any, snapshot_date: str, updated_at: str) -> list[dict[str, Any]]:
    if df is None or len(df) == 0:
        raise ValueError("深交所 A 股列表为空")
    missing = {"A股代码", "A股简称"} - set(df.columns)
    if missing:
        raise ValueError(f"深交所股票列表缺少列：{sorted(missing)}")
    out: list[dict[str, Any]] = []
    for row in df.to_dict("records"):
        board = str(row.get("板块", "")).strip()
        if board and board != "主板":
            continue
        rec = _build_stock_record(row.get("A股代码"), row.get("A股简称"), "SZ", row.get("A股上市日期"),
                                  row.get("A股总股本"), row.get("A股流通股本"), row.get("所属行业"),
                                  snapshot_date, updated_at)
        if rec:
            out.append(rec)
    return out


def _fetch_exchange_list(fetch: Callable[[], Any]) -> Any:
    """只对断连和超时重试，另一交易所已成功的结果仍可复用。"""
    from requests.exceptions import ConnectionError as RequestConnectionError, Timeout

    for delay in (2, 5):
        try:
            return fetch()
        except (ConnectionError, TimeoutError, RequestConnectionError, Timeout) as exc:
            logger.warning("股票列表 %s 暂时不可用，%s 秒后重试：%s", fetch.__name__, delay, exc)
            time.sleep(delay)
    return fetch()


def fetch_main_board_stocks(snapshot_date: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    updated_at = now_iso()
    errors: dict[str, str] = {}
    sh_df = sz_df = None
    # 沪市与深市官方股票列表互不依赖，并行获取以缩短每次更新前的准备耗时。
    with ThreadPoolExecutor(max_workers=2) as executor:
        f_sh = executor.submit(_fetch_exchange_list, fetch_sh_main_board_df)
        f_sz = executor.submit(_fetch_exchange_list, fetch_sz_a_share_df)
        try:
            sh_df = f_sh.result()
        except Exception as exc:  # noqa: BLE001
            errors["SH"] = f"{type(exc).__name__}: {exc}"
        try:
            sz_df = f_sz.result()
        except Exception as exc:  # noqa: BLE001
            errors["SZ"] = f"{type(exc).__name__}: {exc}"
    if errors:
        raise RuntimeError(f"交易所股票列表获取失败：{errors}")
    sh_recs = parse_sh_list(sh_df, snapshot_date, updated_at)
    sz_recs = parse_sz_list(sz_df, snapshot_date, updated_at)
    merged: dict[str, dict[str, Any]] = {}
    for rec in sh_recs + sz_recs:
        merged[rec["stock_code"]] = rec
    stocks = sorted(merged.values(), key=lambda x: x["stock_code"])
    stats = {
        "total": len(stocks), "sh_total": len(sh_recs), "sz_total": len(sz_recs),
        "in_universe": sum(1 for s in stocks if s["in_universe"] == 1),
        "st": sum(1 for s in stocks if s["is_st"] == 1),
        "delisting": sum(1 for s in stocks if s["is_delisting"] == 1),
        "excluded": sum(1 for s in stocks if s["in_universe"] == 0),
    }
    return stocks, stats


def sync_stock_basic(conn: sqlite3.Connection, snapshot_date: str, fallback_to_existing: bool = True) -> dict[str, Any]:
    res: dict[str, Any] = {"ok": False, "fallback_to_existing": False, "total": 0, "in_universe": 0,
                           "st": 0, "delisting": 0, "excluded": 0, "sh_total": 0, "sz_total": 0, "error": None}
    try:
        stocks, stats = fetch_main_board_stocks(snapshot_date)
        upsert_stock_basic(conn, stocks)
        res.update(stats, ok=True)
        logger.info("股票基本信息刷新完成：主板60/00共 %s 只，可入池 %s 只，排除 ST %s 只、退市整理 %s 只",
                    res["total"], res["in_universe"], res["st"], res["delisting"])
    except Exception as exc:  # noqa: BLE001
        res["error"] = f"{type(exc).__name__}: {exc}"
        existing = count_stocks(conn)
        if fallback_to_existing and existing["total"] > 0:
            res.update(existing, ok=True, fallback_to_existing=True)
            logger.warning("股票列表刷新失败，回退使用数据库已有股票池（%s 只）：%s", existing["total"], exc)
        else:
            logger.error("股票列表刷新失败且数据库无已有股票池：%s", exc)
    return res

