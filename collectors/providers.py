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

# ============================================================================
class ProviderError(Exception):
    error_type = "ProviderError"

    def __init__(self, message: str, provider: str | None = None):
        super().__init__(message)
        self.provider = provider


class ProviderRateLimitError(ProviderError):
    error_type = "ProviderRateLimitError"


class ProviderUnavailableError(ProviderError):
    error_type = "ProviderUnavailableError"


class ProviderDataError(ProviderError):
    error_type = "ProviderDataError"


def error_text(exc: BaseException) -> tuple[str, str]:
    etype = getattr(exc, "error_type", None) or type(exc).__name__
    return str(etype), f"{type(exc).__name__}: {exc}"[:1500]


def new_bundle(provider: str, stock_code: str | None = None) -> dict[str, Any]:
    """单只股票的采集结果包（纯 dict，跨进程可 pickle）。"""
    return {
        "provider": provider,
        "stock_code": stock_code,
        "raw_provider": provider,
        "adjusted_provider": provider,
        "raw": [],
        "adjusted": [],
        "status": [],
        "warnings": [],
        "raw_error": None,
        "adjusted_error": None,
        "raw_error_type": None,
        "adjusted_error_type": None,
        "elapsed_seconds": 0.0,
    }


def _ak() -> Any:
    import akshare as ak  # 延迟导入：子进程与 init-db 不必加载

    return ak


def _call_first(names: tuple[str, ...], **kwargs: Any) -> Any:
    """按顺序使用当前 AkShare 版本存在的接口名（兼容 1.20.45+ 的重命名）。"""
    ak = _ak()
    for name in names:
        fn = getattr(ak, name, None)
        if callable(fn):
            return fn(**kwargs)
    raise AttributeError(f"AkShare 当前版本不存在接口：{names}")


def classify_akshare_error(exc: BaseException, provider: str) -> ProviderError:
    if isinstance(exc, ProviderError):
        return exc
    name = type(exc).__name__
    text = str(exc)
    lower = text.lower()
    if "Push2RateLimit" in name or "限流" in text or "rate limit" in lower or "too many requests" in lower:
        return ProviderRateLimitError(f"{provider} 被限流：{text}", provider)
    if isinstance(exc, (KeyError, IndexError, ValueError, TypeError)) or "JSONDecode" in name:
        return ProviderDataError(f"{provider} 返回数据异常：{text}", provider)
    return ProviderUnavailableError(f"{provider} 请求失败：{type(exc).__name__}: {text}", provider)


def fetch_trade_calendar_df() -> Any:
    return _call_first(("calendar_trade_date_hist_sina", "tool_trade_date_hist_sina"))


def fetch_sh_main_board_df() -> Any:
    return _call_first(("stock_info_sh_name_code",), symbol="主板A股")


def fetch_sz_a_share_df() -> Any:
    return _call_first(("stock_info_sz_name_code",), symbol="A股列表")


def fetch_hist_eastmoney(symbol: str, start_compact: str, end_compact: str, adjust: str) -> Any:
    return _call_first(
        ("stock_zh_a_hist_em", "stock_zh_a_hist"),
        symbol=symbol, period="daily", start_date=start_compact, end_date=end_compact, adjust=adjust,
    )


def fetch_hist_sina(symbol: str, start_compact: str, end_compact: str, adjust: str) -> Any:
    return _call_first(
        ("stock_zh_a_hist_sina",),
        symbol=symbol, period="daily", start_date=start_compact, end_date=end_compact, adjust=adjust,
    )


def _df_records(df: Any) -> list[dict[str, Any]]:
    if df is None:
        return []
    try:
        if df.empty:
            return []
    except AttributeError:
        return []
    return [dict(r) for r in df.to_dict("records")]


def _retry_call(
    func: Callable[[], Any], provider: str, retries: int, backoff: float
) -> Any:
    """有限重试；限流不重试，避免加重封禁。"""
    last_exc: Exception | None = None
    for attempt in range(max(0, retries) + 1):
        try:
            return func()
        except Exception as exc:  # noqa: BLE001
            classified = classify_akshare_error(exc, provider)
            last_exc = classified
            if isinstance(classified, (ProviderRateLimitError, ProviderDataError)):
                break
            if attempt < retries:
                time.sleep(backoff * (2 ** attempt))
    assert last_exc is not None
    raise last_exc


def _ok_price(value: Any) -> float | None:
    f = safe_float(value)
    return f if f is not None and f > 0 else None


def _finalize_raw_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = [r for r in rows if r.get("trade_date")]
    rows.sort(key=lambda r: r["trade_date"])
    for i, row in enumerate(rows):
        if row.get("prev_close") is None and i > 0:
            row["prev_close"] = round_or_none(rows[i - 1]["close"], 4)
            row["prev_close_source"] = "previous_close"
        prev_close = row.get("prev_close")
        if prev_close and prev_close > 0:
            if row.get("pct_change_pct") is None:
                row["pct_change_pct"] = round((row["close"] / prev_close - 1.0) * 100.0, 4)
            if row.get("amplitude_pct") is None:
                row["amplitude_pct"] = round((row["high"] - row["low"]) / prev_close * 100.0, 4)
            if row.get("change_amount") is None:
                row["change_amount"] = round(row["close"] - prev_close, 4)
    return rows


def _finalize_adjusted_rows(
    rows: list[dict[str, Any]], raw_rows: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """排序并计算 qfq_factor = raw_close / qfq_close。"""
    raw_close = {r["trade_date"]: r["close"] for r in raw_rows}
    rows = [r for r in rows if r.get("trade_date")]
    rows.sort(key=lambda r: r["trade_date"])
    for row in rows:
        raw_c = raw_close.get(row["trade_date"])
        qfq_c = row.get("close")
        if raw_c and qfq_c and qfq_c > 0:
            row["qfq_factor"] = round(raw_c / qfq_c, 8)
    return rows


# ---------------------------- 东方财富（AkShare） ---------------------------
def _em_raw_row(code: str, rec: Mapping[str, Any]) -> dict[str, Any] | None:
    day = to_iso_date(rec.get("日期"))
    o, h, l, c = (_ok_price(rec.get(k)) for k in ("开盘", "最高", "最低", "收盘"))
    if not day or None in (o, h, l, c):
        return None
    change = safe_float(rec.get("涨跌额"))
    prev_close = round(c - change, 4) if change is not None else None  # type: ignore[operator]
    vol_hands = safe_float(rec.get("成交量"))
    return {
        "stock_code": code, "trade_date": day,
        "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
        "prev_close": prev_close,
        "prev_close_source": "close_minus_change" if prev_close is not None else None,
        "volume_shares": round(vol_hands * 100.0, 2) if vol_hands is not None else None,
        "amount_yuan": safe_float(rec.get("成交额")),
        "amplitude_pct": safe_float(rec.get("振幅")),
        "pct_change_pct": safe_float(rec.get("涨跌幅")),
        "change_amount": change,
        "turnover_rate_pct": safe_float(rec.get("换手率")),
        "outstanding_share": None, "is_st": None, "is_trading": 1, "source": SOURCE_EASTMONEY,
    }


def _em_adjusted_row(code: str, rec: Mapping[str, Any]) -> dict[str, Any] | None:
    day = to_iso_date(rec.get("日期"))
    o, h, l, c = (_ok_price(rec.get(k)) for k in ("开盘", "最高", "最低", "收盘"))
    if not day or None in (o, h, l, c):
        return None
    vol_hands = safe_float(rec.get("成交量"))
    return {
        "stock_code": code, "trade_date": day,
        "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
        "qfq_factor": None,
        "volume_shares": round(vol_hands * 100.0, 2) if vol_hands is not None else None,
        "amount_yuan": safe_float(rec.get("成交额")),
        "turnover_rate_pct": safe_float(rec.get("换手率")),
        "adjust_type": "qfq", "source": SOURCE_EASTMONEY,
    }


def _fetch_eastmoney_bundle(code: str, start: str, end: str, retries: int, backoff: float) -> dict[str, Any]:
    bundle = new_bundle("eastmoney", code)
    bundle.update(raw_provider=SOURCE_EASTMONEY, adjusted_provider=SOURCE_EASTMONEY)
    s, e = compact_date(start), compact_date(end)
    try:
        raw_df = _retry_call(lambda: fetch_hist_eastmoney(code, s, e, ""), "eastmoney", retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle.update(raw_error=msg, raw_error_type=et, adjusted_error="跳过：不复权行情获取失败",
                      adjusted_error_type="Skipped")
        return bundle
    raw_rows = [r for r in (_em_raw_row(code, x) for x in _df_records(raw_df)) if r]
    if not raw_rows:
        bundle.update(raw_error="empty_data: 东方财富区间内无有效不复权行情", raw_error_type="EmptyData",
                      adjusted_error="跳过：不复权行情为空", adjusted_error_type="Skipped")
        return bundle
    bundle["raw"] = _finalize_raw_rows(raw_rows)
    try:
        qfq_df = _retry_call(lambda: fetch_hist_eastmoney(code, s, e, "qfq"), "eastmoney", retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle.update(adjusted_error=msg, adjusted_error_type=et)
        return bundle
    adj_rows = [r for r in (_em_adjusted_row(code, x) for x in _df_records(qfq_df)) if r]
    if not adj_rows:
        bundle.update(adjusted_error="empty_data: 东方财富区间内无有效前复权行情", adjusted_error_type="EmptyData")
        return bundle
    bundle["adjusted"] = _finalize_adjusted_rows(adj_rows, bundle["raw"])
    bundle["status"] = [
        {"stock_code": code, "trade_date": r["trade_date"], "is_trading": 1, "is_st": None,
         "source": SOURCE_EASTMONEY}
        for r in bundle["raw"]
    ]
    return bundle


# ---------------------------- 新浪（AkShare） -------------------------------
def _sina_raw_row(code: str, rec: Mapping[str, Any]) -> dict[str, Any] | None:
    day = to_iso_date(rec.get("date"))
    o, h, l, c = (_ok_price(rec.get(k)) for k in ("open", "high", "low", "close"))
    if not day or None in (o, h, l, c):
        return None
    turnover = safe_float(rec.get("turnover"))
    return {
        "stock_code": code, "trade_date": day,
        "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
        "prev_close": None, "prev_close_source": None,
        "volume_shares": safe_float(rec.get("volume")), "amount_yuan": safe_float(rec.get("amount")),
        "amplitude_pct": None, "pct_change_pct": None, "change_amount": None,
        "turnover_rate_pct": round(turnover * 100.0, 6) if turnover is not None else None,
        "outstanding_share": safe_float(rec.get("outstanding_share")),
        "is_st": None, "is_trading": 1, "source": SOURCE_SINA,
    }


def _sina_apply_factor(code: str, raw_rows: Sequence[Mapping[str, Any]], factor_df: Any) -> list[dict[str, Any]]:
    """qfq = raw / factor，与 AkShare 新浪前复权口径一致；日期按 asof 向后填充。"""
    factors: list[tuple[str, float]] = []
    for rec in _df_records(factor_df):
        day = to_iso_date(rec.get("date"))
        val = safe_float(rec.get("qfq_factor"))
        if day and val and val > 0:
            factors.append((day, val))
    if not factors:
        return []
    factors.sort(key=lambda x: x[0])
    f_dates = [x[0] for x in factors]
    f_vals = [x[1] for x in factors]
    out: list[dict[str, Any]] = []
    for row in raw_rows:
        idx = bisect.bisect_right(f_dates, row["trade_date"]) - 1
        if idx < 0:
            continue
        f = f_vals[idx]
        out.append({
            "stock_code": code, "trade_date": row["trade_date"],
            "open": round(row["open"] / f, 2), "high": round(row["high"] / f, 2),
            "low": round(row["low"] / f, 2), "close": round(row["close"] / f, 2),
            "qfq_factor": f, "volume_shares": row["volume_shares"], "amount_yuan": row["amount_yuan"],
            "turnover_rate_pct": row["turnover_rate_pct"], "adjust_type": "qfq", "source": SOURCE_SINA,
        })
    return out


def _fetch_sina_bundle(code: str, start: str, end: str, retries: int, backoff: float) -> dict[str, Any]:
    bundle = new_bundle("sina", code)
    bundle.update(raw_provider=SOURCE_SINA, adjusted_provider=SOURCE_SINA)
    sym, s, e = to_sina_symbol(code), compact_date(start), compact_date(end)
    try:
        raw_df = _retry_call(lambda: fetch_hist_sina(sym, s, e, ""), "sina", retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle.update(raw_error=msg, raw_error_type=et, adjusted_error="跳过：不复权行情获取失败",
                      adjusted_error_type="Skipped")
        return bundle
    raw_rows = [r for r in (_sina_raw_row(code, x) for x in _df_records(raw_df)) if r]
    if not raw_rows:
        bundle.update(raw_error="empty_data: 新浪区间内无有效不复权行情", raw_error_type="EmptyData",
                      adjusted_error="跳过：不复权行情为空", adjusted_error_type="Skipped")
        return bundle
    bundle["raw"] = _finalize_raw_rows(raw_rows)
    bundle["status"] = [
        {"stock_code": code, "trade_date": r["trade_date"], "is_trading": 1, "is_st": None, "source": SOURCE_SINA}
        for r in bundle["raw"]
    ]
    bundle["warnings"].append(
        "新浪 K 线不提供历史逐日官方前收盘价；正常交易日按上一交易日收盘价，疑似除权除息日标记待定并由同花顺涨停池校验"
    )
    adj_rows: list[dict[str, Any]] = []
    try:
        factor_df = _retry_call(lambda: fetch_hist_sina(sym, s, e, "qfq-factor"), "sina", retries, backoff)
        adj_rows = _sina_apply_factor(code, bundle["raw"], factor_df)
        if not adj_rows:
            raise ProviderDataError("新浪复权因子为空", "sina")
    except Exception:  # noqa: BLE001 - 因子失败退回官方 qfq 接口
        try:
            qfq_df = _retry_call(lambda: fetch_hist_sina(sym, s, e, "qfq"), "sina", retries, backoff)
            raw_map = {r["trade_date"]: r for r in bundle["raw"]}
            adj_rows = []
            for rec in _df_records(qfq_df):
                day = to_iso_date(rec.get("date"))
                o, h, l, c = (_ok_price(rec.get(k)) for k in ("open", "high", "low", "close"))
                if not day or None in (o, h, l, c):
                    continue
                rr = raw_map.get(day, {})
                adj_rows.append({
                    "stock_code": code, "trade_date": day,
                    "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
                    "qfq_factor": None, "volume_shares": rr.get("volume_shares"),
                    "amount_yuan": rr.get("amount_yuan"), "turnover_rate_pct": rr.get("turnover_rate_pct"),
                    "adjust_type": "qfq", "source": SOURCE_SINA,
                })
            if not adj_rows:
                raise ProviderDataError("新浪前复权行情为空", "sina")
        except Exception as exc2:  # noqa: BLE001
            et, msg = error_text(exc2)
            bundle.update(adjusted_error=msg, adjusted_error_type=et)
            return bundle
    bundle["adjusted"] = _finalize_adjusted_rows(adj_rows, bundle["raw"])
    _mark_ex_rights_pending(bundle["raw"], bundle["adjusted"])
    return bundle


# ---------------------------- 前收盘口径处理（同花顺 / 新浪） -----------------
def _mark_ex_rights_pending(
    raw_rows: list[dict[str, Any]], adj_rows: Sequence[Mapping[str, Any]]
) -> None:
    """识别疑似除权除息日：官方前收盘缺失时标记 ex_rights_pending，不近似反推。

    同花顺前复权对现金分红是“减去累计每股分红”（仿射变换 qfq=(raw-C)/S），不能用
    qfq/raw 比率判断；这里比较相邻交易日的不复权价差与前复权价差：
    正常交易日 Δraw = S × Δqfq（S 为送转股本因子，现金分红时 S=1 且价差完全相等），
    除权除息日该关系被打破。S 用前后各 5 个交易日的价差比中位数稳健估计。
    """
    n = len(raw_rows)
    if n == 0:
        return
    adj_map = {r["trade_date"]: safe_float(r.get("close")) for r in adj_rows}
    d_raw: list[float | None] = [None] * n
    d_qfq: list[float | None] = [None] * n
    ratios: list[float | None] = [None] * n
    for i, row in enumerate(raw_rows):
        if row.get("prev_close_source") in ("provider_preclose", "close_minus_change", "ths_realtime_official"):
            continue
        if i == 0:
            row["prev_close"], row["prev_close_source"] = None, "prev_close_pending"
            continue
        if adj_map.get(row["trade_date"]) is None or adj_map.get(raw_rows[i - 1]["trade_date"]) is None:
            continue
    for i in range(1, n):
        cur, prev = raw_rows[i], raw_rows[i - 1]
        if cur.get("prev_close_source") in ("provider_preclose", "close_minus_change", "ths_realtime_official"):
            continue
        q_cur, q_prev = adj_map.get(cur["trade_date"]), adj_map.get(prev["trade_date"])
        if q_cur is None or q_prev is None:
            continue
        d_raw[i] = float(cur["close"]) - float(prev["close"])
        d_qfq[i] = q_cur - q_prev
        if abs(d_qfq[i]) >= 0.02:
            ratios[i] = d_raw[i] / d_qfq[i]
    valid_ratios = [r for r in ratios if r is not None]
    global_s = statistics.median(valid_ratios) if valid_ratios else 1.0

    for i in range(1, n):
        row = raw_rows[i]
        if row.get("prev_close_source") in ("provider_preclose", "close_minus_change", "ths_realtime_official"):
            continue
        prev_raw = raw_rows[i - 1]
        naive = safe_float(prev_raw.get("close"))
        if d_raw[i] is None or d_qfq[i] is None or naive is None:
            if row.get("prev_close_source") != "prev_close_pending":
                row["prev_close"], row["prev_close_source"] = naive, "previous_close"
            continue
        neighbors = [ratios[j] for j in range(max(1, i - 5), min(n, i + 6)) if j != i and ratios[j] is not None]
        s_est = statistics.median(neighbors) if len(neighbors) >= 2 else global_s
        s_est = max(0.2, min(5.0, float(s_est)))
        if abs(s_est - 1.0) <= 0.02:
            tol = 0.015  # 纯现金分红调整：两位小数下正常日 Δraw 与 Δqfq 完全相等
        else:
            tol = 0.04 + 0.01 * abs(s_est) + 0.0002 * float(row["close"])
        if abs(d_raw[i] - s_est * d_qfq[i]) > tol:
            row["prev_close"] = None
            row["prev_close_source"] = "ex_rights_pending"
            row["pct_change_pct"] = None
            row["amplitude_pct"] = None
            row["change_amount"] = None
        else:
            row["prev_close"], row["prev_close_source"] = naive, "previous_close_normal"


# ---------------------------- 同花顺（10jqka 官方行情接口） -------------------
_THS_TLS = threading.local()
_THS_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
_THS_KLINE_HEADERS = {"User-Agent": _THS_UA, "Referer": "http://stockpage.10jqka.com.cn/"}
_THS_POOL_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
    "Referer": "https://data.10jqka.com.cn/mobile/limitup/v2/index.html",
    "Accept": "application/json",
}
_THS_POOL_FIELDS = "199112,10,9001,330323,330324,330325,9002,330329,133971,133970,1968584,3475914,9003,9004"


def _ths_session() -> Any:
    import requests

    session = getattr(_THS_TLS, "session", None)
    if session is None:
        session = requests.Session()
        _THS_TLS.session = session
    return session


def _ths_get_text(url: str, params: Mapping[str, Any] | None = None,
                  headers: Mapping[str, str] | None = None, timeout: float = 20.0) -> str | None:
    try:
        resp = _ths_session().get(url, params=params, headers=dict(headers or _THS_KLINE_HEADERS), timeout=timeout)
    except Exception as exc:  # noqa: BLE001
        raise ProviderUnavailableError(f"同花顺请求异常：{type(exc).__name__}: {exc}", "ths") from exc
    if resp.status_code == 404:
        return None
    if resp.status_code == 429:
        raise ProviderRateLimitError("同花顺 HTTP 429（限流，不重复请求）", "ths")
    if resp.status_code != 200:
        raise ProviderUnavailableError(f"同花顺 HTTP {resp.status_code}（可重试）", "ths")
    return resp.text


def _ths_jsonp(text: str | None, label: str = "接口") -> Any:
    if text is None:
        return None
    i, j = text.find("("), text.rfind(")")
    if i < 0 or j <= i:
        raise ProviderDataError(f"同花顺{label}响应格式异常：{text[:80]!r}", "ths")
    try:
        return json.loads(text[i + 1:j])
    except json.JSONDecodeError as exc:
        raise ProviderDataError(f"同花顺{label}JSON解析失败：{exc}", "ths") from exc


def _ths_parse_kline(data_str: Any) -> list[dict[str, Any]]:
    """解析同花顺 v2/v6 日线：date,open,high,low,close,volume(股),amount(元),turnover(%),..."""
    out: list[dict[str, Any]] = []
    for item in str(data_str or "").split(";"):
        item = item.strip()
        if not item:
            continue
        parts = item.split(",")
        if len(parts) < 8:
            continue
        day = to_iso_date(parts[0])
        o, h, l, c = safe_float(parts[1]), safe_float(parts[2]), safe_float(parts[3]), safe_float(parts[4])
        if not day or None in (o, h, l, c) or min(o, h, l, c) <= 0:  # type: ignore[type-var]
            continue
        out.append({
            "trade_date": day, "open": round(o, 4), "high": round(h, 4),  # type: ignore[arg-type]
            "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
            "volume_shares": round_or_none(safe_float(parts[5]), 2),
            "amount_yuan": round_or_none(safe_float(parts[6]), 2),
            "turnover_rate_pct": round_or_none(safe_float(parts[7]), 4),
        })
    return out


def _ths_fetch_year(code: str, fq: str, year: int, retries: int, backoff: float) -> list[dict[str, Any]]:
    url = f"http://d.10jqka.com.cn/v2/line/hs_{code}/{fq}/{year}.js"
    text = _retry_call(lambda: _ths_get_text(url), "ths", retries, backoff)
    obj = _ths_jsonp(text, f"v2/{fq}/{year}")
    return _ths_parse_kline((obj or {}).get("data", ""))


def _ths_fetch_last(code: str, fq: str, retries: int, backoff: float) -> list[dict[str, Any]]:
    url = f"http://d.10jqka.com.cn/v6/line/hs_{code}/{fq}/last.js"
    text = _retry_call(lambda: _ths_get_text(url), "ths", retries, backoff)
    obj = _ths_jsonp(text, f"v6/{fq}/last")
    return _ths_parse_kline((obj or {}).get("data", ""))


def _ths_fetch_realhead(code: str, retries: int, backoff: float) -> dict[str, Any] | None:
    """同花顺实时快照：提供目标交易日官方开高低收、成交量额、换手、昨收、涨跌停价。"""
    url = f"http://d.10jqka.com.cn/v6/realhead/hs_{code}/last.js"
    text = _retry_call(lambda: _ths_get_text(url), "ths", retries, backoff)
    obj = _ths_jsonp(text, "realhead")
    if not isinstance(obj, dict):
        return None
    items = obj.get("items") or {}
    if not isinstance(items, dict):
        return None
    m = re.search(r"(\d{4}-\d{2}-\d{2})", str(items.get("time") or obj.get("time") or ""))
    if not m:
        return None
    day = m.group(1)
    o, h, l, c = (safe_float(items.get(k)) for k in ("7", "8", "9", "10"))
    prev = safe_float(items.get("6"))
    if str(items.get("stop")) == "1" or None in (o, h, l, c) or min(o, h, l, c) <= 0:  # type: ignore[type-var]
        return {"trade_date": day, "valid": False}
    lu, ld = safe_float(items.get("69")), safe_float(items.get("70"))
    return {
        "trade_date": day, "valid": True,
        "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
        "prev_close": round(prev, 4) if prev else None,
        "volume_shares": round_or_none(safe_float(items.get("13")), 2),
        "amount_yuan": round_or_none(safe_float(items.get("19")), 2),
        "turnover_rate_pct": round_or_none(safe_float(items.get("1968584")), 4),
        "pct_change_pct": round_or_none(safe_float(items.get("199112")), 4),
        "change_amount": round_or_none(safe_float(items.get("264648")), 4),
        "limit_up_price": round(lu, 2) if lu else None,
        "limit_down_price": round(ld, 2) if ld else None,
    }


def _ths_fetch_series(code: str, fq: str, start: str, end: str, retries: int,
                      backoff: float) -> tuple[dict[str, dict[str, Any]], str | None, bool]:
    """获取一段不复权/前复权日线。

    优先使用 v6 last.js（覆盖约最近 140 个交易日，默认 100 交易日观察窗口足够），
    一次请求即可拿到完整窗口，避免 v2 年度文件 + v6 目标日补全的重复请求；
    若窗口超过 last.js 覆盖范围则自动回退到 v2 年度文件。
    返回 (按日行情, 错误信息, 是否由 last.js 完整覆盖窗口起点)。
    """
    rows_by_day: dict[str, dict[str, Any]] = {}
    years = list(range(int(start[:4]), int(end[:4]) + 1))
    used_last = False
    last_err: str | None = None
    year_err: str | None = None
    try:
        last_rows = _ths_fetch_last(code, fq, retries, backoff)
        if last_rows:
            for r in last_rows:
                rows_by_day[r["trade_date"]] = r
            used_last = min(r["trade_date"] for r in last_rows) <= start
    except Exception as exc:  # noqa: BLE001
        _, last_err = error_text(exc)
    if not used_last:
        for year in years:
            try:
                for r in _ths_fetch_year(code, fq, year, retries, backoff):
                    rows_by_day[r["trade_date"]] = r
            except Exception as exc:  # noqa: BLE001
                _, msg = error_text(exc)
                year_err = year_err or msg
    err = year_err or (last_err if not rows_by_day else None)
    return rows_by_day, err, used_last


def _fetch_ths_bundle(code: str, start: str, end: str, retries: int, backoff: float) -> dict[str, Any]:
    """同花顺不复权+前复权日线：v6 近 140 日优先（覆盖默认窗口）/ v2 年度回退 + 实时快照（目标日官方口径）。"""
    bundle = new_bundle("ths", code)
    bundle.update(raw_provider=SOURCE_THS, adjusted_provider=SOURCE_THS)
    # 同花顺代理偶发 502/504，单请求比全局设置多一次重试
    r2 = retries + 1
    raw_by_day, raw_err, raw_used_last = _ths_fetch_series(code, "00", start, end, r2, backoff)
    qfq_by_day, adj_err, qfq_used_last = _ths_fetch_series(code, "01", start, end, r2, backoff)

    realtime: dict[str, Any] | None = None
    try:
        rt = _ths_fetch_realhead(code, r2, backoff)
        if rt and rt.get("trade_date") == end and rt.get("valid"):
            realtime = rt
            raw_by_day[end] = {
                "trade_date": end, "open": rt["open"], "high": rt["high"], "low": rt["low"], "close": rt["close"],
                "volume_shares": rt["volume_shares"], "amount_yuan": rt["amount_yuan"],
                "turnover_rate_pct": rt["turnover_rate_pct"],
            }
    except Exception as exc:  # noqa: BLE001
        bundle["warnings"].append(f"同花顺实时快照获取失败（{type(exc).__name__}）")

    if end not in raw_by_day and not raw_used_last:
        try:
            for r in _ths_fetch_last(code, "00", r2, backoff):
                raw_by_day.setdefault(r["trade_date"], r)
        except Exception as exc:  # noqa: BLE001
            bundle["warnings"].append(f"同花顺 v6 不复权补全失败：{type(exc).__name__}")
    if len(raw_by_day) < 20 and raw_err:
        # 年度与最近 140 日接口都失败时，仅剩实时快照 1 行，不能当作采集成功
        bundle.update(raw_error=raw_err, raw_error_type="ProviderUnavailableError",
                      adjusted_error="跳过：不复权历史获取失败", adjusted_error_type="Skipped")
        return bundle

    # 同花顺前复权年度文件/v6 晚间异步更新，目标日当天行可能尚未生成或仍是盘中快照。
    # 以下两种情况下目标日前复权因子为 1，前复权 OHLC/量额与最终不复权完全相同，
    # 用收盘快照精确覆盖（并非近似）：
    #   ① 非除权日：官方昨收 = 上一交易日不复权收盘，且上一日前复权价与不复权价一致；
    #   ② 目标日除权除息：官方昨收（除权参考价）= 上一日前复权收盘价（前复权已以今日为锚）。
    if realtime and end in raw_by_day:
        prev_days = [d for d in raw_by_day if d < end]
        prev_day = max(prev_days) if prev_days else None
        prev_raw = raw_by_day.get(prev_day) if prev_day else None
        prev_qfq = qfq_by_day.get(prev_day) if prev_day else None
        rt_prev = realtime.get("prev_close")
        if prev_raw and prev_qfq and rt_prev is not None:
            no_event_today = (
                abs(rt_prev - prev_raw["close"]) <= 0.02
                and abs(prev_qfq["close"] - prev_raw["close"]) <= 0.02
            )
            anchor_today = abs(rt_prev - prev_qfq["close"]) <= 0.02
            if no_event_today or anchor_today:
                qfq_by_day[end] = dict(raw_by_day[end])
    if end not in qfq_by_day and not qfq_used_last:
        try:
            for r in _ths_fetch_last(code, "01", r2, backoff):
                qfq_by_day.setdefault(r["trade_date"], r)
        except Exception as exc:  # noqa: BLE001
            bundle["warnings"].append(f"同花顺 v6 前复权补全失败：{type(exc).__name__}")

    # 同花顺部分个股不复权行的换手率为空，而同日的前复权行（同一数据源）有值；
    # 换手率与复权无关，可用同日另一序列补齐（两份都缺失则保持空，交由质量检查标记异常）
    for day, rr in raw_by_day.items():
        if rr.get("turnover_rate_pct") is None:
            qr = qfq_by_day.get(day)
            if qr and qr.get("turnover_rate_pct") is not None:
                rr["turnover_rate_pct"] = qr["turnover_rate_pct"]
    for day, qr in qfq_by_day.items():
        if qr.get("turnover_rate_pct") is None:
            rr = raw_by_day.get(day)
            if rr and rr.get("turnover_rate_pct") is not None:
                qr["turnover_rate_pct"] = rr["turnover_rate_pct"]

    if not raw_by_day:
        bundle.update(raw_error=raw_err or "empty_data: 同花顺区间内无有效不复权行情",
                      raw_error_type="ProviderUnavailableError" if raw_err else "EmptyData",
                      adjusted_error="跳过：不复权行情获取失败", adjusted_error_type="Skipped")
        return bundle

    raw_rows: list[dict[str, Any]] = []
    prev_close: float | None = None
    for day in sorted(raw_by_day):
        item = raw_by_day[day]
        if realtime and day == end:
            prev = realtime.get("prev_close") or prev_close
            pct = realtime.get("pct_change_pct")
            chg = realtime.get("change_amount")
            if pct is None and prev:
                pct = round((item["close"] / prev - 1.0) * 100.0, 4)
            if chg is None and prev:
                chg = round(item["close"] - prev, 4)
            raw_rows.append({
                "stock_code": code, "trade_date": day, "open": item["open"], "high": item["high"],
                "low": item["low"], "close": item["close"],
                "prev_close": round(prev, 4) if prev else None,
                "prev_close_source": "ths_realtime_official" if prev else None,
                "volume_shares": item["volume_shares"], "amount_yuan": item["amount_yuan"],
                "amplitude_pct": round((item["high"] - item["low"]) / prev * 100.0, 4) if prev else None,
                "pct_change_pct": pct, "change_amount": chg,
                "turnover_rate_pct": item["turnover_rate_pct"],
                "outstanding_share": None, "is_st": None, "is_trading": 1, "source": SOURCE_THS,
            })
            bundle["official_limit"] = {
                "trade_date": day, "prev_close": realtime.get("prev_close"),
                "limit_up_price": realtime.get("limit_up_price"), "limit_down_price": realtime.get("limit_down_price"),
            }
        else:
            prev = prev_close
            raw_rows.append({
                "stock_code": code, "trade_date": day, "open": item["open"], "high": item["high"],
                "low": item["low"], "close": item["close"],
                "prev_close": round(prev, 4) if prev else None,
                "prev_close_source": "previous_close" if prev else None,
                "volume_shares": item["volume_shares"], "amount_yuan": item["amount_yuan"],
                "amplitude_pct": round((item["high"] - item["low"]) / prev * 100.0, 4) if prev else None,
                "pct_change_pct": round((item["close"] / prev - 1.0) * 100.0, 4) if prev else None,
                "change_amount": round(item["close"] - prev, 4) if prev else None,
                "turnover_rate_pct": item["turnover_rate_pct"],
                "outstanding_share": None, "is_st": None, "is_trading": 1, "source": SOURCE_THS,
            })
        prev_close = item["close"]

    adj_rows: list[dict[str, Any]] = []
    for day in sorted(qfq_by_day):
        item = qfq_by_day[day]
        adj_rows.append({
            "stock_code": code, "trade_date": day, "open": item["open"], "high": item["high"],
            "low": item["low"], "close": item["close"], "qfq_factor": None,
            "volume_shares": item["volume_shares"], "amount_yuan": item["amount_yuan"],
            "turnover_rate_pct": item["turnover_rate_pct"], "adjust_type": "qfq", "source": SOURCE_THS,
        })
    bundle["raw"] = raw_rows
    bundle["status"] = [
        {"stock_code": code, "trade_date": r["trade_date"], "is_trading": 1, "is_st": None, "source": SOURCE_THS}
        for r in raw_rows
    ]
    if adj_rows and adj_err and len(adj_rows) < 20:
        # 年度与最近 140 日前复权接口均失败，仅剩零散行时不视为采集成功
        bundle.update(adjusted_error=adj_err, adjusted_error_type="ProviderUnavailableError")
        for i, r in enumerate(raw_rows):
            if r.get("prev_close_source") == "ths_realtime_official":
                continue
            if i == 0:
                r["prev_close"], r["prev_close_source"] = None, "prev_close_pending"
            else:
                r["prev_close"], r["prev_close_source"] = raw_rows[i - 1]["close"], "previous_close"
    elif adj_rows:
        _mark_ex_rights_pending(raw_rows, adj_rows)
        bundle["adjusted"] = _finalize_adjusted_rows(adj_rows, raw_rows)
        if end not in qfq_by_day:
            bundle["warnings"].append(f"同花顺前复权行情缺少目标日 {end}")
    else:
        bundle.update(adjusted_error=adj_err or "empty_data: 同花顺区间内无有效前复权行情",
                      adjusted_error_type="ProviderUnavailableError" if adj_err else "EmptyData")
        for i, r in enumerate(raw_rows):
            if r.get("prev_close_source") == "ths_realtime_official":
                continue
            if i == 0:
                r["prev_close"], r["prev_close_source"] = None, "prev_close_pending"
            else:
                r["prev_close"], r["prev_close_source"] = raw_rows[i - 1]["close"], "previous_close"
    if raw_err and raw_by_day:
        bundle["warnings"].append(f"同花顺部分年度不复权请求失败：{raw_err[:120]}")
    if adj_err and qfq_by_day:
        bundle["warnings"].append(f"同花顺部分年度前复权请求失败：{adj_err[:120]}")
    return bundle


# ---------------------------- 同花顺官方涨停池 --------------------------------
def _ths_limit_up_pool_page(date_iso: str, page: int) -> dict[str, Any]:
    url = "https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool"
    params = {
        "page": page, "limit": 200, "field": _THS_POOL_FIELDS, "filter": "HS,GEM2STAR",
        "order_field": "330324", "order_type": "0", "date": compact_date(date_iso),
    }
    text = _ths_get_text(url, params=params, headers=_THS_POOL_HEADERS, timeout=20.0)
    if not text:
        raise ProviderDataError("同花顺涨停池返回空响应", "ths_pool")
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProviderDataError(f"同花顺涨停池JSON解析失败：{exc}", "ths_pool") from exc
    if payload.get("status_code") != 0:
        # 数据/日期错误不重试
        raise ProviderDataError(f"同花顺涨停池返回错误：{payload.get('status_msg')}", "ths_pool")
    return payload.get("data") or {}


def fetch_ths_limit_up_pool(date_iso: str, retries: int = 2, backoff: float = 1.0) -> dict[str, Any]:
    """获取指定交易日同花顺官方涨停池（HS,GEM2STAR，分页拉全）。"""
    rows: list[dict[str, Any]] = []
    page = 1
    try:
        while True:
            data = _retry_call(lambda p=page: _ths_limit_up_pool_page(date_iso, p), "ths_pool", retries, backoff)
            info = data.get("info") or []
            for it in info:
                try:
                    stock_code = normalize_stock_code(it.get("code"))
                except ValueError:
                    continue
                rows.append({
                    "trade_date": date_iso, "stock_code": stock_code, "name": it.get("name"),
                    "latest": safe_float(it.get("latest")), "change_rate": safe_float(it.get("change_rate")),
                    "turnover_rate": safe_float(it.get("turnover_rate")), "high_days": it.get("high_days"),
                    "limit_up_type": it.get("limit_up_type"), "open_num": safe_float(it.get("open_num")),
                    "is_new": safe_int_bool(it.get("is_new")), "source": SOURCE_THS_POOL,
                })
            page_info = data.get("page") or {}
            total = int(page_info.get("total") or len(rows))
            if not info or len(rows) >= total or page >= 10:
                break
            page += 1
        return {"status": "ok", "date": date_iso, "rows": rows, "total": len(rows), "error": None}
    except Exception as exc:  # noqa: BLE001
        etype, msg = error_text(exc)
        return {"status": "failed", "date": date_iso, "rows": [], "total": 0,
                "error": f"{etype}: {msg}"[:500]}


# ---------------------------- Baostock --------------------------------------
_BS_LOCK = threading.RLock()
_BS_LOGGED_IN = False
_BS_RAW_FIELDS = "date,open,high,low,close,preclose,volume,amount,turn,tradestatus,pctChg,isST"
_BS_QFQ_FIELDS = "date,open,high,low,close,volume,amount,turn"
PROBE_STOCK = "600000"


def _bs_module() -> Any:
    import baostock as bs

    return bs


def _bs_close_socket_locked() -> None:
    """关闭 Baostock 全局 socket，避免登录失败/登出后残留未关闭连接（ResourceWarning）。"""
    try:
        import baostock.common.context as bsctx

        sock = getattr(bsctx, "default_socket", None)
        if sock is not None:
            try:
                sock.close()
            except Exception:  # noqa: BLE001
                pass
            try:
                bsctx.default_socket = None
            except Exception:  # noqa: BLE001
                pass
    except Exception:  # noqa: BLE001
        pass


def _bs_login_locked() -> None:
    global _BS_LOGGED_IN
    bs = _bs_module()
    try:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            lg = bs.login()
    except Exception:
        _bs_close_socket_locked()
        _BS_LOGGED_IN = False
        raise
    if getattr(lg, "error_code", "1") != "0":
        _bs_close_socket_locked()
        _BS_LOGGED_IN = False
        raise ProviderUnavailableError(f"Baostock 登录失败：{getattr(lg, 'error_msg', 'unknown')}", "baostock")
    _BS_LOGGED_IN = True


def _bs_logout_locked() -> None:
    global _BS_LOGGED_IN
    if not _BS_LOGGED_IN:
        _bs_close_socket_locked()
        return
    try:
        bs = _bs_module()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            bs.logout()
    except Exception:  # noqa: BLE001
        pass
    finally:
        _BS_LOGGED_IN = False
        _bs_close_socket_locked()


def shutdown_baostock_session() -> None:
    with _BS_LOCK:
        _bs_logout_locked()


def baostock_worker_init() -> None:
    """ProcessPoolExecutor 子进程初始化：登录一次并在退出时登出。"""
    with _BS_LOCK:
        try:
            _bs_login_locked()
        except Exception:  # noqa: BLE001 - 留给首次查询重试
            pass
    atexit.register(shutdown_baostock_session)


def _bs_query(fields: str, bs_code: str, start: str, end: str, adjustflag: str,
              retries: int, backoff: float) -> list[dict[str, str]]:
    last_exc: Exception | None = None
    for attempt in range(max(0, retries) + 1):
        with _BS_LOCK:
            try:
                if not _BS_LOGGED_IN:
                    _bs_login_locked()
                bs = _bs_module()
                rs = bs.query_history_k_data_plus(
                    bs_code, fields, start_date=start, end_date=end, frequency="d", adjustflag=adjustflag
                )
                if rs.error_code != "0":
                    raise ProviderUnavailableError(f"Baostock 查询失败：{rs.error_code} {rs.error_msg}", "baostock")
                names = list(rs.fields)
                recs: list[dict[str, str]] = []
                while rs.next():
                    recs.append(dict(zip(names, rs.get_row_data())))
                if rs.error_code != "0":
                    raise ProviderUnavailableError(f"Baostock 读取失败：{rs.error_code} {rs.error_msg}", "baostock")
                return recs
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                _bs_logout_locked()
        if attempt < retries:
            time.sleep(backoff * (2 ** attempt))
    assert last_exc is not None
    if isinstance(last_exc, ProviderError):
        raise last_exc
    raise ProviderUnavailableError(f"Baostock 请求异常：{type(last_exc).__name__}: {last_exc}", "baostock")


def _fetch_baostock_bundle(code: str, start: str, end: str, retries: int, backoff: float) -> dict[str, Any]:
    bundle = new_bundle("baostock", code)
    bundle.update(raw_provider=SOURCE_BAOSTOCK, adjusted_provider=SOURCE_BAOSTOCK)
    bs_code = to_baostock_code(code)
    try:
        raw_recs = _bs_query(_BS_RAW_FIELDS, bs_code, start, end, "3", retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle.update(raw_error=msg, raw_error_type=et, adjusted_error="跳过：不复权行情获取失败",
                      adjusted_error_type="Skipped")
        return bundle

    raw_rows: list[dict[str, Any]] = []
    status_rows: list[dict[str, Any]] = []
    for rec in raw_recs:
        day = to_iso_date(rec.get("date"))
        if not day:
            continue
        is_trading = safe_int_bool(rec.get("tradestatus"))
        is_st = safe_int_bool(rec.get("isST"))
        status_rows.append({"stock_code": code, "trade_date": day, "is_trading": is_trading,
                            "is_st": is_st, "source": SOURCE_BAOSTOCK})
        o, h, l, c = (_ok_price(rec.get(k)) for k in ("open", "high", "low", "close"))
        if is_trading == 0 or None in (o, h, l, c):
            continue  # 停牌日只记交易状态，不进入行情表
        preclose = _ok_price(rec.get("preclose"))
        raw_rows.append({
            "stock_code": code, "trade_date": day,
            "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
            "prev_close": round(preclose, 4) if preclose else None,
            "prev_close_source": "provider_preclose" if preclose else None,
            "volume_shares": safe_float(rec.get("volume")),
            "amount_yuan": safe_float(rec.get("amount")),
            "amplitude_pct": round((h - l) / preclose * 100.0, 4) if preclose else None,  # type: ignore[operator]
            "pct_change_pct": safe_float(rec.get("pctChg")),
            "change_amount": round(c - preclose, 4) if preclose else None,  # type: ignore[operator]
            "turnover_rate_pct": safe_float(rec.get("turn")),
            "outstanding_share": None, "is_st": is_st, "is_trading": 1, "source": SOURCE_BAOSTOCK,
        })
    bundle["status"] = status_rows
    if not raw_rows:
        bundle.update(raw_error="empty_data: Baostock 区间内无有效不复权行情（可能停牌或未上市）",
                      raw_error_type="EmptyData", adjusted_error="跳过：不复权行情为空",
                      adjusted_error_type="Skipped")
        return bundle
    bundle["raw"] = _finalize_raw_rows(raw_rows)

    try:
        qfq_recs = _bs_query(_BS_QFQ_FIELDS, bs_code, start, end, "2", retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle.update(adjusted_error=msg, adjusted_error_type=et)
        return bundle
    adj_rows: list[dict[str, Any]] = []
    for rec in qfq_recs:
        day = to_iso_date(rec.get("date"))
        o, h, l, c = (_ok_price(rec.get(k)) for k in ("open", "high", "low", "close"))
        if not day or None in (o, h, l, c):
            continue
        adj_rows.append({
            "stock_code": code, "trade_date": day,
            "open": round(o, 4), "high": round(h, 4), "low": round(l, 4), "close": round(c, 4),  # type: ignore[arg-type]
            "qfq_factor": None, "volume_shares": safe_float(rec.get("volume")),
            "amount_yuan": safe_float(rec.get("amount")),
            "turnover_rate_pct": safe_float(rec.get("turn")),
            "adjust_type": "qfq", "source": SOURCE_BAOSTOCK,
        })
    if not adj_rows:
        bundle.update(adjusted_error="empty_data: Baostock 区间内无有效前复权行情", adjusted_error_type="EmptyData")
        return bundle
    bundle["adjusted"] = _finalize_adjusted_rows(adj_rows, bundle["raw"])
    return bundle


def baostock_worker_chunk(task: tuple[list[str], str, str, int, float]) -> list[dict[str, Any]]:
    """ProcessPoolExecutor 分块任务入口（顶层函数以便 pickle）。"""
    codes, start, end, retries, backoff = task
    return [fetch_bundle("baostock", c, start, end, retries, backoff) for c in codes]


_FETCHERS: dict[str, Callable[[str, str, str, int, float], dict[str, Any]]] = {
    "eastmoney": _fetch_eastmoney_bundle,
    "ths": _fetch_ths_bundle,
    "baostock": _fetch_baostock_bundle,
    "sina": _fetch_sina_bundle,
}


def fetch_bundle(provider: str, stock_code: str, start: str, end: str,
                 retries: int = 1, backoff: float = 1.0) -> dict[str, Any]:
    """采集单只股票的不复权+前复权行情；业务异常写入 bundle，不向外抛出。"""
    if provider not in _FETCHERS:
        raise ValueError(f"未知数据源：{provider}")
    started = time.monotonic()
    try:
        bundle = _FETCHERS[provider](stock_code, start, end, retries, backoff)
    except Exception as exc:  # noqa: BLE001
        et, msg = error_text(exc)
        bundle = new_bundle(provider, stock_code)
        bundle.update(raw_error=msg, raw_error_type=et, adjusted_error=msg, adjusted_error_type=et)
    bundle["stock_code"] = stock_code
    bundle["elapsed_seconds"] = round(time.monotonic() - started, 3)
    return bundle


class _BundleFailure(Exception):
    def __init__(self, error_type: str, message: str):
        super().__init__(message)
        self.error_type = error_type


def probe_provider(provider: str, end_date: str, retries: int = 0, backoff: float = 0.5) -> dict[str, Any]:
    """用沪深两只样本验证目标交易日行情，首只就绪时不再额外请求。"""
    started = time.monotonic()
    start = (date.fromisoformat(end_date) - timedelta(days=12)).isoformat()
    res: dict[str, Any] = {"provider": provider, "ok": False, "error_type": None,
                           "error_message": None, "elapsed_seconds": 0.0, "checked_at": now_iso()}
    try:
        # History-only responses look healthy but cannot supply today's formal snapshot.
        # Check a second liquid main-board sample if the first response lacks the
        # expected date (e.g. a suspension), without retrying explicit rate limits.
        ready = False
        for sample in (PROBE_STOCK, "000001"):
            if provider == "baostock":
                recs = _bs_query("date,open,high,low,close,volume,tradestatus", to_baostock_code(sample),
                                 start, end_date, "3", retries, backoff)
                ready = any(to_iso_date(r.get("date")) == end_date
                            and safe_int_bool(r.get("tradestatus")) == 1
                            and _ok_price(r.get("close")) is not None for r in recs)
            else:
                b = fetch_bundle(provider, sample, start, end_date, retries=retries, backoff=backoff)
                if b.get("raw_error"):
                    if b.get("raw_error_type") != "EmptyData":
                        raise _BundleFailure(b.get("raw_error_type") or "ProviderError", b["raw_error"] or "")
                    continue
                ready = any(to_iso_date(r.get("trade_date")) == end_date
                            and _ok_price(r.get("close")) is not None for r in b.get("raw", []))
            if ready:
                break
        if not ready:
            raise _BundleFailure("TargetDateMissing", f"两个样本均缺少目标交易日 {end_date} 的有效不复权行情")
        res["ok"] = True
    except _BundleFailure as exc:
        res["error_type"], res["error_message"] = exc.error_type, str(exc)
    except Exception as exc:  # noqa: BLE001
        classified = classify_akshare_error(exc, provider)
        res["error_type"], res["error_message"] = classified.error_type, str(classified)
    finally:
        if provider == "baostock":
            shutdown_baostock_session()
        res["elapsed_seconds"] = round(time.monotonic() - started, 3)
    return res

