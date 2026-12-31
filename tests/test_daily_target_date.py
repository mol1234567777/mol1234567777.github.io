# -*- coding: utf-8 -*-
"""每日自动任务交易日判断：跨午夜延迟执行回退最近已收盘交易日；本地 15:30 等待模式保持当日。"""
from __future__ import annotations

from datetime import date, datetime

from config import SHANGHAI_TZ, make_settings
from database.db import get_connection
from database.daily_repo import get_daily_status
from services.daily import run_daily_workflow
from tests.conftest import build_research_data, trading_dates


def _calendar_ok(conn):
    return {"ok": True, "source": "test", "fallback_to_existing": False}


def _setup_dataset(tmp_path, end_date: str):
    back = []
    d = date.fromisoformat(end_date)
    while len(back) < 55:
        if d.weekday() < 5:
            back.append(d.isoformat())
        d -= date.resolution
    dates = list(reversed(back))
    assert len(dates) == 55 and dates[-1] == end_date
    build_research_data(tmp_path, {"code": "600001", "name": "正常股份", "signal_idx": 54}, dates=dates)
    return tmp_path, dates[-1]


def _add_calendar_day(settings, day: str):
    conn = get_connection(settings.db_path)
    try:
        conn.execute("INSERT OR REPLACE INTO trading_calendar (trade_date, source, updated_at) VALUES (?, 'test', '2026-12-01T00:00:00+08:00')", (day,))
        conn.commit()
    finally:
        conn.close()


def _install_fakes(monkeypatch, calls):
    def fake_collect(settings_arg, requested_date=None, force=False, progress_callback=None):
        calls.append({"requested_date": requested_date, "force": force})
        return {"status": "success", "data_ready": True, "run_id": "TEST-RUN-1",
                "trade_date": requested_date, "quality": {"target_date_coverage": 1.0}}

    def fake_hot(settings_arg, trade_date, collect_new=True):
        return {"trade_date": trade_date, "model_version": "test", "market": {"stage": "修复", "sentiment_score": 50.0},
                "universe_count": 1, "launch_count": 0, "risk_count": 0, "signal_count": 0, "signals": []}

    import services.hot_behavior as hot_behavior
    monkeypatch.setattr(hot_behavior, "run_hot_behavior_for_date", fake_hot)
    return fake_collect


def test_delayed_after_midnight_targets_previous_closed_trading_day(tmp_path, monkeypatch):
    # 12-22 的定时任务延迟到 12-23 01:10 才执行（--no-wait，早于收盘就绪时间）
    end = "2026-12-22"
    tmp_path, _ = _setup_dataset(tmp_path, end)
    settings = make_settings(tmp_path)
    _add_calendar_day(settings, "2026-12-23")  # 今天已是交易日，但尚未开盘/未收盘
    calls = []
    collect = _install_fakes(monkeypatch, calls)
    fixed_now = datetime(2026, 12, 23, 1, 10, 0, tzinfo=SHANGHAI_TZ)
    res = run_daily_workflow(
        settings, no_wait=True, now_fn=lambda: fixed_now, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=tmp_path / "delayed.html",
    )
    assert res["status"] == "success" and res["formal_ready"] is True
    assert res["trade_date"] == "2026-12-22"
    assert len(calls) == 1 and calls[0]["requested_date"] == "2026-12-22"
    conn = get_connection(settings.db_path)
    try:
        latest = get_daily_status(conn, settings)["latest"]
        assert latest["trade_date"] == "2026-12-22"
        assert latest["details"]["calendar"]["today"] == "2026-12-23"
        assert latest["details"]["calendar"]["today_is_trade_day"] is True
        assert latest["details"]["calendar"]["resolution"] == "delayed_before_cutoff"
        assert conn.execute("SELECT COUNT(*) FROM daily_job_runs WHERE trade_date='2026-12-23'").fetchone()[0] == 0
    finally:
        conn.close()


def test_delayed_weekend_targets_latest_closed_trading_day(tmp_path, monkeypatch):
    # 周五 12-25 的任务延迟到周六 12-26 00:30 执行：应采集 12-25，而不是按非交易日跳过
    end = "2026-12-25"
    tmp_path, _ = _setup_dataset(tmp_path, end)
    settings = make_settings(tmp_path)
    _add_calendar_day(settings, "2026-12-28")  # 让交易日历边界覆盖今天（周六）
    calls = []
    collect = _install_fakes(monkeypatch, calls)
    fixed_now = datetime(2026, 12, 26, 0, 30, 0, tzinfo=SHANGHAI_TZ)
    res = run_daily_workflow(
        settings, no_wait=True, now_fn=lambda: fixed_now, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=tmp_path / "weekend.html",
    )
    assert res["status"] == "success" and res["formal_ready"] is True
    assert res["trade_date"] == "2026-12-25"
    assert len(calls) == 1 and calls[0]["requested_date"] == "2026-12-25"
    conn = get_connection(settings.db_path)
    try:
        latest = get_daily_status(conn, settings)["latest"]
        assert latest["details"]["calendar"]["today"] == "2026-12-26"
        assert latest["details"]["calendar"]["today_is_trade_day"] is False
        assert latest["details"]["calendar"]["resolution"] == "non_trading_day_latest_closed"
    finally:
        conn.close()


def test_local_wait_mode_before_cutoff_still_targets_today(tmp_path, monkeypatch):
    # 本地 Windows 定时任务 15:30 运行（非 --no-wait）：仍以当天为目标并等待行情，不改变原行为
    end = "2026-12-22"
    tmp_path, _ = _setup_dataset(tmp_path, end)
    settings = make_settings(tmp_path)
    calls = []
    collect = _install_fakes(monkeypatch, calls)
    fixed_now = datetime(2026, 12, 22, 15, 30, 0, tzinfo=SHANGHAI_TZ)
    res = run_daily_workflow(
        settings, no_wait=False, now_fn=lambda: fixed_now, collect_fn=collect,
        readiness_fn=lambda s, d: {"ready": True, "status": "ready", "provider": "test", "sample_code": "600000", "details": []},
        calendar_fn=_calendar_ok, output_path=tmp_path / "local.html",
    )
    assert res["status"] == "success" and res["trade_date"] == "2026-12-22"
    assert len(calls) == 1 and calls[0]["requested_date"] == "2026-12-22"
    conn = get_connection(settings.db_path)
    try:
        latest = get_daily_status(conn, settings)["latest"]
        assert latest["details"]["calendar"]["resolution"] == "today_wait_mode"
        # 等待行情步骤正常执行并成功
        wait_step = next(s for s in latest["steps"] if s["stage"] == "wait_market")
        assert wait_step["status"] == "success"
    finally:
        conn.close()


def test_cloud_1530_no_wait_targets_current_day(tmp_path, monkeypatch):
    tmp_path, _ = _setup_dataset(tmp_path, "2026-12-22")
    monkeypatch.setenv("ASLIMIT_DATA_CUTOFF", "15:30")
    settings = make_settings(tmp_path)
    calls = []
    collect = _install_fakes(monkeypatch, calls)
    fixed_now = datetime(2026, 12, 22, 15, 30, tzinfo=SHANGHAI_TZ)
    res = run_daily_workflow(settings, no_wait=True, now_fn=lambda: fixed_now,
                             collect_fn=collect, calendar_fn=_calendar_ok,
                             output_path=tmp_path / "early_cloud.html")
    assert res["status"] == "success" and res["trade_date"] == "2026-12-22"
    assert calls[0]["requested_date"] == "2026-12-22"
