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
from database.repository import (
    calendar_bounds, get_trade_dates, latest_trade_date_on_or_before,
    previous_trade_date, upsert_trading_calendar,
)
from collectors.providers import fetch_trade_calendar_df

def refresh_trading_calendar(conn: sqlite3.Connection, fallback_to_existing: bool = True) -> dict[str, Any]:
    """刷新交易日历；失败时允许回退到数据库已有日历。"""
    res: dict[str, Any] = {"ok": False, "source": SOURCE_CALENDAR, "fetched_count": 0,
                           "fallback_to_existing": False, "error": None}
    try:
        df = fetch_trade_calendar_df()
        if df is None or len(df) == 0:
            raise ValueError("交易日历接口返回空数据")
        col = "trade_date" if "trade_date" in df.columns else df.columns[0]
        dates = sorted({d for d in (to_iso_date(v) for v in df[col].tolist()) if d})
        if len(dates) < 100:
            raise ValueError(f"交易日历数据异常，仅 {len(dates)} 条")
        upsert_trading_calendar(conn, dates, SOURCE_CALENDAR, now_iso())
        res.update(ok=True, fetched_count=len(dates))
    except Exception as exc:  # noqa: BLE001
        existing = int(conn.execute("SELECT COUNT(*) FROM trading_calendar").fetchone()[0])
        res["error"] = f"{type(exc).__name__}: {exc}"
        if fallback_to_existing and existing > 0:
            res.update(ok=True, fallback_to_existing=True)
            logger.warning("交易日历刷新失败，回退使用数据库已有日历（%s 条）：%s", existing, exc)
        else:
            logger.error("交易日历刷新失败且数据库无可用日历：%s", exc)
    res["calendar_min"], res["calendar_max"] = calendar_bounds(conn)
    return res


def resolve_target_trade_date(
    conn: sqlite3.Connection,
    requested_date: str | None = None,
    cutoff: dt_time = dt_time(16, 0),
    now: datetime | None = None,
) -> tuple[str, str]:
    """返回 (目标交易日, 说明)。非交易日或未到数据就绪时间时回退到最近已收盘交易日。"""
    cal_min, cal_max = calendar_bounds(conn)
    if cal_min is None or cal_max is None:
        raise ValueError("交易日历为空，无法确定目标交易日")
    if requested_date:
        req = to_iso_date(requested_date)
        assert req is not None
        if req > cal_max:
            raise ValueError(f"请求日期 {req} 超出本地交易日历范围（截至 {cal_max}），请先更新交易日历")
        if req < cal_min:
            raise ValueError(f"请求日期 {req} 早于本地交易日历范围（起自 {cal_min}）")
        if get_trade_dates(conn, req, req):
            return req, f"使用指定交易日 {req}"
        fb = latest_trade_date_on_or_before(conn, req)
        if not fb:
            raise ValueError(f"无法为 {req} 找到可用交易日")
        return fb, f"指定日期 {req} 非交易日，回退至最近交易日 {fb}"

    current = now or now_shanghai()
    if current.tzinfo is not None:
        current = current.astimezone(SHANGHAI_TZ)
    today = current.date().isoformat()
    if today > cal_max:
        raise ValueError(f"今日 {today} 超出本地交易日历范围（截至 {cal_max}），请先更新交易日历")
    today_is_trade = bool(get_trade_dates(conn, today, today))
    if today_is_trade and current.time() >= cutoff:
        return today, f"今日 {today} 为交易日且已过数据就绪时间 {cutoff.strftime('%H:%M')}，采集当日数据"
    if today_is_trade:
        prev = previous_trade_date(conn, today)
        if not prev:
            raise ValueError("无法确定上一交易日")
        return prev, (f"当前 {current.strftime('%H:%M')} 未到数据就绪时间 {cutoff.strftime('%H:%M')}，"
                      f"回退至上一交易日 {prev}")
    if today <= cal_min:
        raise ValueError(f"今日 {today} 早于交易日历起点 {cal_min}")
    fb = latest_trade_date_on_or_before(conn, today)
    if not fb:
        raise ValueError("无法确定最近交易日")
    return fb, f"今日 {today} 非交易日，使用最近交易日 {fb}"


def build_trading_window(
    conn: sqlite3.Connection, trade_date: str, lookback_days: int = 125, buffer_days: int = 10
) -> dict[str, Any]:
    """构造以 trade_date 结尾的观察窗口，以及向前多取若干交易日的前收盘缓冲起点。"""
    dates = get_trade_dates(conn, end=trade_date)
    if not dates or dates[-1] != trade_date:
        raise ValueError(f"{trade_date} 不是本地交易日历中的交易日，无法构造观察窗口")
    if lookback_days < 1:
        raise ValueError("lookback_days 必须 >= 1")
    end_idx = len(dates) - 1
    start_idx = max(0, end_idx - lookback_days + 1)
    window_dates = dates[start_idx:end_idx + 1]
    buffer_idx = max(0, start_idx - max(0, buffer_days))
    return {
        "trade_date": trade_date,
        "window_start": window_dates[0],
        "window_end": window_dates[-1],
        "fetch_start": dates[buffer_idx],
        "window_dates": window_dates,
        "expected_days": len(window_dates),
    }
