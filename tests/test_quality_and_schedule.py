# -*- coding: utf-8 -*-
"""数据质量检查、停牌/缺失区分、定时任务与命令行解析测试。"""
from __future__ import annotations

from datetime import datetime

from config import SHANGHAI_TZ, make_settings
from main import build_parser
from scheduler.runner import next_run_datetime, run_scheduled
from services.quality import evaluate_stock_quality
from tests.conftest import base_params


def _raw(day, close=5.0, prev=5.0):
    return {
        "trade_date": day, "open": 5.0, "high": 5.1, "low": 4.9, "close": close,
        "prev_close": prev, "prev_close_source": "previous_close_normal",
        "volume_shares": 1_000_000.0, "amount_yuan": 5_000_000.0,
        "amplitude_pct": 4.0, "pct_change_pct": 0.0, "turnover_rate_pct": 2.0, "is_st": 0,
    }


def _adj(day, close=5.0):
    return {"trade_date": day, "open": 5.0, "high": 5.1, "low": 4.9, "close": close,
            "qfq_factor": 1.0, "volume_shares": 1_000_000.0, "amount_yuan": 5_000_000.0}


def _lim(day, close=5.0, prev=5.0):
    return {
        "trade_date": day, "prev_close": prev, "limit_up_price": 5.5, "limit_down_price": 4.5,
        "limit_pct": 10.0, "computed_is_limit_up": 0, "closed_at_limit": 0, "is_limit_up": 0,
        "sealed_limit_up": 0, "hit_limit_up": 0, "pool_verified": 1, "limit_pct": 10.0,
    }


def test_quality_missing_day_with_known_suspension_vs_unverified_missing():
    stock = {"stock_code": "600001", "list_date": "2020-01-01"}
    days = ["2026-01-05", "2026-01-06", "2026-01-07"]
    raw = [_raw(days[0]), _raw(days[2])]
    adj = [_adj(days[0]), _adj(days[2])]
    lim = [_lim(days[0]), _lim(days[2])]
    # 已知停牌：status 表明确 is_trading=0
    status_known = [{"trade_date": days[1], "is_trading": 0}]
    issues = evaluate_stock_quality(stock, raw, adj, lim, status_known, days, days[2], min_required_days=2)
    names = {i["check_name"] for i in issues}
    assert "known_suspension_days" in names
    assert "missing_trading_days" not in names
    # 无法确认停牌：没有 status 记录 → error
    issues2 = evaluate_stock_quality(stock, raw, adj, lim, [], days, days[2], min_required_days=2)
    names2 = {i["check_name"] for i in issues2}
    assert "missing_trading_days" in names2
    assert "known_suspension_days" not in names2
    miss = [i for i in issues2 if i["check_name"] == "missing_trading_days"][0]
    assert miss["severity"] == "error"


def test_quality_clean_rows_pass_core_checks():
    stock = {"stock_code": "600001", "list_date": "2020-01-01"}
    days = ["2026-01-05", "2026-01-06"]
    raw = [_raw(d) for d in days]
    adj = [_adj(d) for d in days]
    lim = [_lim(d) for d in days]
    status = [{"trade_date": d, "is_trading": 1} for d in days]
    issues = evaluate_stock_quality(stock, raw, adj, lim, status, days, days[-1], min_required_days=2)
    names = {i["check_name"] for i in issues}
    assert "missing_trading_days" not in names
    assert "ohlc_valid" not in names
    assert "adjusted_aligned" not in names
    assert "turnover_present" not in names


def test_schedule_next_run_and_once_and_loop():
    tz = SHANGHAI_TZ
    now = datetime(2026, 1, 5, 15, 0, tzinfo=tz)
    assert next_run_datetime(now, "16:10") == datetime(2026, 1, 5, 16, 10, tzinfo=tz)
    after = datetime(2026, 1, 5, 17, 0, tzinfo=tz)
    assert next_run_datetime(after, "16:10") == datetime(2026, 1, 6, 16, 10, tzinfo=tz)
    settings = make_settings.__wrapped__ if hasattr(make_settings, "__wrapped__") else None
    # once 模式调用 job_fn 并传递参数
    calls = []

    def fake_job(settings_arg, requested_date=None, force=False):
        calls.append((settings_arg, requested_date, force))
        return {"status": "success", "trade_date": "2026-01-05"}

    from config import make_settings as ms
    st = ms("data")
    res = run_scheduled(st, once=True, force=True, requested_date="2026-01-05", job_fn=fake_job)
    assert res["status"] == "success"
    assert calls and calls[0][1] == "2026-01-05" and calls[0][2] is True
    # 循环模式：max_iterations=1，使用 mock sleep/now 不真实等待
    calls.clear()
    sleeps = []
    res2 = run_scheduled(st, run_time="16:10", max_iterations=1, sleep_fn=lambda s: sleeps.append(s),
                         now_fn=lambda: datetime(2026, 1, 5, 16, 0, tzinfo=tz), job_fn=fake_job)
    assert res2["status"] == "success" and calls
    assert sum(sleeps) == 10 * 60


def test_cli_parser_has_expected_commands():
    parser = build_parser()
    for argv in (["status"], ["web", "--port", "8766", "--no-browser"], ["migrate"], ["schedule", "--once"],
                 ["collect", "--force"], ["quality"], ["init-db"], ["probe"]):
        args = parser.parse_args(argv)
        assert args.command == argv[0]
    args = parser.parse_args(["web", "--port", "8766", "--no-browser"])
    assert args.port == 8766 and args.no_browser is True
    assert parser.parse_args(["web"]).no_browser is True
    assert parser.parse_args(["web", "--open-browser"]).no_browser is False
