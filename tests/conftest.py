# -*- coding: utf-8 -*-
"""pytest 公共夹具：构造最小但完整可运行的 V1.1 SQLite 数据库与合成行情。"""
from __future__ import annotations

import sqlite3
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config import SCREEN_DEFAULT, make_settings  # noqa: E402
from database.db import init_db  # noqa: E402
from utils import now_iso  # noqa: E402


def trading_dates(n: int = 55, start: date = date(2026, 1, 5)) -> list[str]:
    out: list[str] = []
    d = start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def base_params(**overrides: Any) -> dict[str, Any]:
    p = dict(SCREEN_DEFAULT)
    p.update(overrides)
    return p


def seed_run(conn: sqlite3.Connection, dates: Sequence[str], run_id: str = "TEST-RUN-1") -> None:
    conn.execute(
        "INSERT OR REPLACE INTO collection_runs (run_id, trade_date, run_type, status, is_full_run, data_ready, "
        "window_start, window_end, lookback_days, target_stocks, processed_stocks, succeeded_stocks, failed_stocks, "
        "raw_rows, adjusted_rows, limit_rows, target_date_stocks, target_date_coverage, provider_raw, provider_adjusted, "
        "params_json, started_at, finished_at) VALUES (?, ?, 'daily_collection', 'success', 1, 1, ?, ?, ?, 1, 1, 1, 0, "
        "?, ?, ?, 1, 1.0, 'ths', 'ths', '{}', ?, ?)",
        (run_id, dates[-1], dates[0], dates[-1], len(dates), len(dates), len(dates), len(dates),
         now_iso(), now_iso()),
    )
    conn.commit()


def seed_stock(
    conn: sqlite3.Connection,
    code: str,
    name: str,
    dates: Sequence[str],
    *,
    signal_idx: int = 30,
    sealed_at_signal: int = 1,
    current_in_universe: int = 1,
    current_is_st: int = 0,
    list_date: str = "2020-01-01",
    exchange: str | None = None,
    friction_low: float = 4.80,
    friction_high: float = 5.00,
    signal_low: float = 4.90,
    signal_close: float = 5.50,
    missing_indices: Sequence[int] = (),
    suspended_indices: Sequence[int] = (),
    status_overrides: Mapping[int, Mapping[str, Any]] | None = None,
    daily_overrides: Mapping[int, Mapping[str, Any]] | None = None,
    limit_overrides: Mapping[int, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """写入一只股票的 basic/status/daily/adj/limit 合成数据。

    结构：signal_idx 前 30 日横盘（默认 4.80~5.00，换手 2%），signal_idx 日收盘涨停 5.50（低 4.90 ≤ 昨高 5.00），
    之后每日 close 递增 0.05、open 相对前收高开 0.10，用于验证前瞻收益。
    """
    ex = exchange or ("SH" if code.startswith("6") else "SZ")
    status_overrides = status_overrides or {}
    daily_overrides = daily_overrides or {}
    limit_overrides = limit_overrides or {}
    missing = set(missing_indices)
    suspended = set(suspended_indices)
    conn.execute(
        "INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, is_delisting, "
        "in_universe, exclude_reason, industry, source, snapshot_date, updated_at) VALUES "
        "(?, ?, ?, '主板', ?, ?, 0, ?, ?, '测试行业', 'test', ?, ?)",
        (code, name, ex, list_date, current_is_st, current_in_universe,
         None if current_in_universe else "ST股票", dates[-1], now_iso()),
    )
    prev_close = 5.00
    for i, day in enumerate(dates):
        k = i - signal_idx
        base_status = {
            "stock_name": name, "is_st": 0, "list_status": "listed" if day >= list_date else "pre_listing",
            "trade_status": "normal", "in_universe": 1, "board": "主板", "exchange": ex,
            "list_date": list_date, "is_delisting": 0, "name_source": "test", "status_source": "test",
        }
        base_status.update(status_overrides.get(i, {}))
        if i in suspended:
            base_status["trade_status"] = "suspended"
            base_status["is_trading"] = 0
        elif i in missing:
            base_status["trade_status"] = "missing"
            base_status["is_trading"] = None
        else:
            base_status["is_trading"] = 1
        conn.execute(
            "INSERT OR REPLACE INTO stock_status_history (trade_date, stock_code, stock_name, exchange, board, list_date, "
            "is_st, is_delisting, list_status, trade_status, is_trading, in_universe, name_source, status_source, source, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'test', ?)",
            (day, code, base_status["stock_name"], ex, base_status["board"], list_date, base_status["is_st"],
             base_status["is_delisting"], base_status["list_status"], base_status["trade_status"],
             base_status["is_trading"], base_status["in_universe"], base_status["name_source"],
             base_status["status_source"], now_iso()),
        )
        if i in missing or i in suspended:
            continue
        if i < signal_idx:
            o, h, l, c = 5.00, friction_high, friction_low, 5.00
            turnover, volume, amount = 2.0, 1_000_000.0, 5_000_000.0
            is_limit = 0
            stamped_sealed = 0
        elif i == signal_idx:
            o, h, l, c = 5.10, signal_close, signal_low, signal_close
            turnover, volume, amount = 8.0, 3_000_000.0, 16_000_000.0
            is_limit = 1
            stamped_sealed = sealed_at_signal
        else:
            o = round(5.60 + 0.05 * (k - 1), 4)
            c = round(5.60 + 0.05 * k, 4)
            h, l = round(c + 0.05, 4), round(min(o, c) - 0.05, 4)
            turnover, volume, amount = 2.0, 1_200_000.0, 6_000_000.0
            is_limit = 0
            stamped_sealed = 0
        pct = round((c / prev_close - 1) * 100, 4) if prev_close else 0.0
        col = dict(open=o, high=h, low=l, close=c, prev_close=prev_close,
                   prev_close_source="previous_close_normal", volume_shares=volume, amount_yuan=amount,
                   turnover_rate_pct=turnover, pct_change_pct=pct)
        col.update(daily_overrides.get(i, {}))
        o, h, l, c = col["open"], col["high"], col["low"], col["close"]
        conn.execute(
            "INSERT OR REPLACE INTO stock_daily (stock_code, trade_date, open, high, low, close, prev_close, prev_close_source, "
            "volume_shares, amount_yuan, amplitude_pct, pct_change_pct, change_amount, turnover_rate_pct, is_st, is_trading, source, collected_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, 'ths:10jqka', ?)",
            (code, day, o, h, l, c, col["prev_close"], col["prev_close_source"], col["volume_shares"], col["amount_yuan"],
             round((h - l) / prev_close * 100, 4) if prev_close else 0, col["pct_change_pct"], round(c - prev_close, 4),
             col["turnover_rate_pct"], now_iso()),
        )
        conn.execute(
            "INSERT OR REPLACE INTO stock_daily_adjusted (stock_code, trade_date, open, high, low, close, qfq_factor, "
            "volume_shares, amount_yuan, turnover_rate_pct, adjust_type, source, collected_at) "
            "VALUES (?, ?, ?, ?, ?, ?, 1.0, ?, ?, ?, 'qfq', 'ths:10jqka', ?)",
            (code, day, o, h, l, c, col["volume_shares"], col["amount_yuan"], col["turnover_rate_pct"], now_iso()),
        )
        limit_up, limit_down = round(prev_close * 1.1, 2), round(prev_close * 0.9, 2)
        lim = {
            "prev_close": prev_close, "limit_up_price": limit_up, "limit_down_price": limit_down,
            "limit_pct": 10.0, "limit_rule": "main_board_10pct",
            "computed_is_limit_up": is_limit, "closed_at_limit": is_limit,
            "sealed_limit_up": stamped_sealed if i == signal_idx else (0 if is_limit == 0 else stamped_sealed),
            "hit_limit_up": is_limit,
            "hit_limit_up_source": "close_at_limit_rule" if is_limit is not None else None,
            "is_limit_up": stamped_sealed if i == signal_idx else 0,
            "is_limit_down": 0, "is_limit_up_source": "ths:limit_up_pool", "pool_verified": 1,
            "close": c, "pct_change_pct": col["pct_change_pct"],
        }
        lim.update(limit_overrides.get(i, {}))
        conn.execute(
            "INSERT OR REPLACE INTO stock_limit_info (stock_code, trade_date, prev_close, limit_up_price, limit_down_price, "
            "limit_pct, limit_rule, computed_is_limit_up, closed_at_limit, sealed_limit_up, hit_limit_up, hit_limit_up_source, "
            "is_limit_up, is_limit_down, is_limit_up_source, pool_verified, close, pct_change_pct, source, computed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'computed:exchange_rules_v1', ?)",
            (code, day, lim["prev_close"], lim["limit_up_price"], lim["limit_down_price"], lim["limit_pct"],
             lim["limit_rule"], lim["computed_is_limit_up"], lim["closed_at_limit"], lim["sealed_limit_up"],
             lim["hit_limit_up"], lim["hit_limit_up_source"], lim["is_limit_up"], lim["is_limit_down"],
             lim["is_limit_up_source"], lim["pool_verified"], lim["close"], lim["pct_change_pct"], now_iso()),
        )
        prev_close = c
    return {"code": code, "dates": list(dates), "signal_idx": signal_idx}


@pytest.fixture()
def temp_db(tmp_path: Path):
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    yield db_path, conn
    conn.close()


def build_research_data(tmp_path: Path, *stocks: Mapping[str, Any], dates: Sequence[str] | None = None,
                        run_id: str = "TEST-RUN-1"):
    from services.research import ResearchData
    dates = list(dates or trading_dates(55))
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    try:
        conn.execute("INSERT OR REPLACE INTO trading_calendar (trade_date, source, updated_at) VALUES (?, 'test', ?)",
                     (dates[0], now_iso()))
        for d in dates:
            conn.execute("INSERT OR REPLACE INTO trading_calendar (trade_date, source, updated_at) VALUES (?, 'test', ?)",
                         (d, now_iso()))
        seed_run(conn, dates, run_id)
        for st in stocks:
            params = dict(st)
            code = params.pop("code")
            name = params.pop("name")
            seed_stock(conn, code, name, dates, **params)
        conn.commit()
    finally:
        conn.close()
    settings = make_settings(tmp_path)
    return ResearchData(settings)
