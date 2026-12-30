# -*- coding: utf-8 -*-
"""每日自动更新机制测试：交易日历/节假日、行情等待、采集重试、数据完整性门禁、
重复执行保护、保留最近成功状态、正式结果/历史表现/报告/HTML 更新与计划任务命令。"""
from __future__ import annotations

import base64
import gzip
import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path

from config import SHANGHAI_TZ, make_settings
from database.db import get_connection
from database.daily_repo import get_daily_status, load_formal_results
from services.daily import run_daily_workflow
from tests.conftest import build_research_data, trading_dates
from utils import now_iso


def _payload_from_html(path: Path) -> dict:
    html = path.read_text(encoding="utf-8")
    m = re.search(r'<script id="astock-data" type="application/octet-stream">([^<]+)</script>', html)
    assert m is not None
    return json.loads(gzip.decompress(base64.b64decode(m.group(1))).decode("utf-8"))


def _calendar_ok(conn):
    return {"ok": True, "source": "test", "fallback_to_existing": False}


def _fake_collect_factory(outcomes, calls):
    def fake(settings_arg, requested_date=None, force=False, progress_callback=None):
        idx = len(calls)
        calls.append({"requested_date": requested_date, "force": force})
        if progress_callback:
            progress_callback(stage="collect", message=f"采集中 {idx + 1}", processed=1, total=1, progress=0.5)
        outcome = outcomes[min(idx, len(outcomes) - 1)]
        if isinstance(outcome, Exception):
            raise outcome
        if callable(outcome):
            return outcome(settings_arg, requested_date)
        result = dict(outcome)
        if result.get("status") == "success" and result.get("trade_date") is None:
            result["trade_date"] = requested_date
        return result
    return fake


def _success_result(trade_date=None, run_id="TEST-RUN-1", coverage=1.0):
    return {"status": "success", "data_ready": True, "run_id": run_id, "trade_date": trade_date,
            "quality": {"target_date_coverage": coverage}}


def _seed_dataset(tmp_path, **stock_kwargs):
    params = {"code": "600001", "name": "正常股份", "signal_idx": 54}
    params.update(stock_kwargs)
    rd = build_research_data(tmp_path, params)
    settings = make_settings(tmp_path)
    return rd, settings


# ------------------------------------------------------------------ 1. 成功流程 + 重复保护
def test_daily_success_saves_formal_results_history_report_html_and_duplicate_protection(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    calls = []
    collect = _fake_collect_factory([_success_result()], calls)
    out = tmp_path / "daily_out.html"
    res = run_daily_workflow(
        settings, requested_date=target, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=out,
    )
    assert res["status"] == "success" and res["formal_ready"] is True
    assert res["run_id"] == "TEST-RUN-1" and res["attempts"] == 1
    assert res["selected_count"] == 1 and res["candidate_count"] == 1
    assert res["coverage"] == 1.0
    assert out.exists() and res["html"]["bytes"] == out.stat().st_size
    assert len(calls) == 1 and calls[0]["requested_date"] == target

    # 阶段步骤完整记录
    conn = get_connection(settings.db_path)
    try:
        st = get_daily_status(conn, settings)
        latest = st["latest"]
        assert latest["status"] == "success" and latest["formal_ready"] == 1
        assert latest["selected_count"] == 1 and latest["candidate_count"] == 1
        step_stages = [s["stage"] for s in latest["steps"]]
        for stage in ("wait_market", "fetch_market", "validate_market", "screen", "save_results",
                      "history_forward", "report", "update_site"):
            assert stage in step_stages, stage
        assert st["formal"]["trade_date"] == target and st["formal"]["selected_count"] == 1
        assert len(st["schedule"]) == 8 and st["protection"]["duplicate_protection"] is True
        # 正式筛选结果已持久化
        rows = load_formal_results(conn, target)
        assert len(rows) == 1 and rows[0]["stock_code"] == "600001" and rows[0]["selected"] == 1
        # 历史后续表现快照已保存
        hrows = conn.execute("SELECT COUNT(*) FROM daily_history_signals WHERE as_of_date = ?", (target,)).fetchone()[0]
        assert hrows >= 1
        # 报告文件已生成
        report_md = settings.export_dir / f"daily_report_{target}.md"
        report_json = settings.export_dir / f"daily_report_{target}.json"
        assert report_md.exists() and report_json.exists()
        rep = json.loads(report_json.read_text(encoding="utf-8"))
        assert rep["trade_date"] == target and rep["selected_count"] == 1
    finally:
        conn.close()

    # HTML 内嵌数据引擎载荷包含每日自动任务成功状态与正式结果摘要
    payload = _payload_from_html(out)
    assert payload["daily"]["latest"]["status"] == "success"
    assert payload["daily"]["formal"]["trade_date"] == target
    assert payload["daily"]["latest"]["formal_ready"] == 1

    # 重复执行保护：同交易日已完成正式任务 → 直接跳过，不调用采集、不产生新 job、不重复写结果
    calls.clear()
    res2 = run_daily_workflow(
        settings, requested_date=target, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=out,
    )
    assert res2["status"] == "skipped" and res2["skipped"] is True and res2["formal_ready"] is True
    assert res2["job_id"] == res["job_id"]
    assert calls == []
    conn = get_connection(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM daily_job_runs WHERE trade_date = ?", (target,)).fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM daily_screen_results WHERE trade_date = ?", (target,)).fetchone()[0] == 1
    finally:
        conn.close()
    # --force 才允许重跑（重新覆盖同交易日结果，仍保持单份）
    calls.clear()
    res3 = run_daily_workflow(
        settings, requested_date=target, force=True, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=out,
    )
    assert res3["status"] == "success" and len(calls) == 1
    conn = get_connection(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM daily_screen_results WHERE trade_date = ?", (target,)).fetchone()[0] == 1
    finally:
        conn.close()


# ------------------------------------------------------------------ 2. 动态等待行情
def test_daily_wait_market_dynamic_readiness_and_polling(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    clock = {"now": datetime(2026, 3, 20, 15, 30, 0, tzinfo=SHANGHAI_TZ)}
    sleeps: list[float] = []
    ready_calls = []

    def now_fn():
        return clock["now"]

    def sleep_fn(seconds):
        sleeps.append(seconds)
        clock["now"] = clock["now"] + timedelta(seconds=seconds)

    def readiness_fn(settings_arg, trade_date):
        ready_calls.append(trade_date)
        if len(ready_calls) < 3:
            return {"ready": False, "status": "not_ready", "provider": None, "details": []}
        return {"ready": True, "status": "ready", "provider": "ths", "sample_code": "600000", "details": []}

    calls = []
    collect = _fake_collect_factory([_success_result()], calls)
    out = tmp_path / "wait_out.html"
    res = run_daily_workflow(
        settings, requested_date=target, now_fn=now_fn, sleep_fn=sleep_fn,
        readiness_fn=readiness_fn, collect_fn=collect, calendar_fn=_calendar_ok,
        wait_poll_seconds=60, max_wait_seconds=3600, output_path=out,
    )
    assert res["status"] == "success"
    assert len(ready_calls) == 3 and sleeps == [60, 60]
    conn = get_connection(settings.db_path)
    try:
        latest = get_daily_status(conn, settings)["latest"]
        wait_step = next(s for s in latest["steps"] if s["stage"] == "wait_market")
        assert wait_step["status"] == "success" and "第 3 次检查" in wait_step["message"]
        assert latest["details"]["wait"]["polls"] and len(latest["details"]["wait"]["polls"]) == 3
    finally:
        conn.close()


# ------------------------------------------------------------------ 3. 节假日跳过
def test_daily_holiday_skipped_no_formal_results(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    calls = []
    collect = _fake_collect_factory([_success_result()], calls)
    holiday = "2026-01-10"  # 日历范围内周六（非交易日）
    assert holiday not in rd.dates
    res = run_daily_workflow(
        settings, requested_date=holiday, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=tmp_path / "holiday.html",
    )
    assert res["status"] == "holiday" and res["skipped"] is True and res["formal_ready"] is False
    assert "非交易日" in res["message"] and calls == []
    conn = get_connection(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM daily_screen_results WHERE trade_date = ?", (holiday,)).fetchone()[0] == 0
        job = conn.execute("SELECT status, formal_ready FROM daily_job_runs WHERE trade_date = ? ORDER BY id DESC", (holiday,)).fetchone()
        assert job["status"] == "holiday" and job["formal_ready"] == 0
    finally:
        conn.close()
    # 同日重复触发 holidays 也受重复保护，不重复写记录
    res2 = run_daily_workflow(
        settings, requested_date=holiday, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=tmp_path / "holiday.html",
    )
    assert res2["status"] == "skipped" and calls == []
    conn = get_connection(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM daily_job_runs WHERE trade_date = ?", (holiday,)).fetchone()[0] == 1
    finally:
        conn.close()


# ------------------------------------------------------------------ 4. 行情未完整 → 不生成正式结果 + 保留旧状态
def test_daily_incomplete_market_data_withheld_preserves_last_success_state(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    calls = []
    collect_ok = _fake_collect_factory([_success_result()], calls)
    out = tmp_path / "state.html"
    first = run_daily_workflow(
        settings, requested_date=target, no_wait=True, collect_fn=collect_ok,
        calendar_fn=_calendar_ok, output_path=out,
    )
    assert first["status"] == "success" and first["formal_ready"] is True

    # 构造下一个交易日（日历中存在但采集返回覆盖率不足/未就绪）
    d = date.fromisoformat(target) + timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    next_day = d.isoformat()
    conn = get_connection(settings.db_path)
    try:
        conn.execute("INSERT OR REPLACE INTO trading_calendar (trade_date, source, updated_at) VALUES (?, 'test', ?)",
                     (next_day, now_iso()))
        conn.commit()
    finally:
        conn.close()

    fail_outcome = {
        "status": "failed", "data_ready": False, "error":
            "目标交易日行情未就绪：覆盖率 80.00%（阈值 95%），最新行情日期 " + target + "；不得生成正式筛选结果",
        "quality": {"target_date_coverage": 0.80},
    }
    fail_calls = []
    collect_fail = _fake_collect_factory([fail_outcome, fail_outcome], fail_calls)
    sleeps = []
    res = run_daily_workflow(
        settings, requested_date=next_day, no_wait=True, collect_fn=collect_fail,
        calendar_fn=_calendar_ok, sleep_fn=lambda s: sleeps.append(s), max_attempts=2,
        retry_delay_seconds=0, output_path=out,
    )
    assert res["status"] == "withheld" and res["formal_ready"] is False
    assert res["attempts"] == 2 and len(fail_calls) == 2
    assert "覆盖率" in (res["error"] or "") or "未就绪" in (res["error"] or "")
    assert len(sleeps) == 1  # 重试间隔
    conn = get_connection(settings.db_path)
    try:
        # 当日未生成正式筛选结果；之前交易日的正式结果保持不变
        assert conn.execute("SELECT COUNT(*) FROM daily_screen_results WHERE trade_date = ?", (next_day,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM daily_screen_results WHERE trade_date = ?", (target,)).fetchone()[0] == 1
        latest = get_daily_status(conn, settings)["latest"]
        assert latest["status"] == "withheld" and latest["formal_ready"] == 0 and latest["trade_date"] == next_day
        assert len(latest["details"]["attempts"]) == 2
        diag_files = list(settings.export_dir.glob(f"daily_failure_{next_day}_*.json"))
        assert diag_files, "失败原因诊断文件应生成"
    finally:
        conn.close()
    # 网站 HTML 刷新状态提示但仍保留最近成功交易日的数据状态
    payload = _payload_from_html(out)
    assert payload["trade_date"] == target
    assert payload["daily"]["latest"]["status"] == "withheld" and payload["daily"]["latest"]["trade_date"] == next_day
    assert payload["daily"]["last_success"]["trade_date"] == target
    assert payload["daily"]["formal"]["trade_date"] == target


# ------------------------------------------------------------------ 5. 自动重试并记录失败原因
def test_daily_collection_retry_records_failures_then_succeeds(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    calls = []
    fail1 = {"status": "failed", "data_ready": False, "error": "阶段1失败：数据源探测不可用", "quality": {"target_date_coverage": 0.0}}
    fail2 = {"status": "partial", "data_ready": False, "error": "阶段2失败：目标日覆盖率不足 90%", "quality": {"target_date_coverage": 0.90}}
    ok = _success_result()
    collect = _fake_collect_factory([fail1, Exception("网络超时模拟"), ok], calls)
    sleeps = []
    res = run_daily_workflow(
        settings, requested_date=target, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, sleep_fn=lambda s: sleeps.append(s),
        max_attempts=3, retry_delay_seconds=5, output_path=tmp_path / "retry.html",
    )
    assert res["status"] == "success" and res["attempts"] == 3
    assert len(calls) == 3 and sleeps == [5, 5]
    conn = get_connection(settings.db_path)
    try:
        latest = get_daily_status(conn, settings)["latest"]
        attempts = latest["details"]["attempts"]
        assert len(attempts) == 3
        assert attempts[0]["status"] == "failed" and "阶段1失败" in attempts[0]["error"]
        assert attempts[1]["status"] == "exception" and "网络超时模拟" in attempts[1]["error"]
        assert attempts[2]["qualified"] is True and attempts[2]["status"] == "success"
        fetch_step = next(s for s in latest["steps"] if s["stage"] == "fetch_market")
        assert "尝试 3 次" in fetch_step["message"]
    finally:
        conn.close()


# ------------------------------------------------------------------ 6. 缺失股票数据不得当作满足条件
def test_daily_missing_stock_data_not_treated_as_satisfying_conditions(tmp_path):
    # 信号日前 30 日窗口内缺失一天行情 → 数据条件不通过，即使当日涨停也不能入选
    rd, settings = _seed_dataset(tmp_path, missing_indices=(40,))
    target = rd.dates[-1]
    calls = []
    collect = _fake_collect_factory([_success_result()], calls)
    out = tmp_path / "missing.html"
    res = run_daily_workflow(
        settings, requested_date=target, no_wait=True, collect_fn=collect,
        calendar_fn=_calendar_ok, output_path=out,
    )
    assert res["status"] == "success" and res["formal_ready"] is True
    assert res["candidate_count"] == 1 and res["selected_count"] == 0
    conn = get_connection(settings.db_path)
    try:
        rows = load_formal_results(conn, target)
        assert len(rows) == 1
        assert rows[0]["selected"] == 0 and rows[0]["stock_code"] == "600001"
        conds = {c["key"]: c for c in rows[0]["conditions"]}
        assert conds["data"]["passed"] is False and "数据异常" in conds["data"]["text"]
    finally:
        conn.close()


# ------------------------------------------------------------------ 7. 并发锁 / 计划任务命令
def test_daily_lock_prevents_concurrent_run_and_task_commands(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    lock_path = settings.data_dir / "daily.lock"
    lock_path.write_text(json.dumps({"pid": 999999, "started_at": now_iso()}), encoding="utf-8")
    calls = []
    collect = _fake_collect_factory([_success_result()], calls)
    try:
        res = run_daily_workflow(
            settings, requested_date=target, no_wait=True, collect_fn=collect,
            calendar_fn=_calendar_ok, output_path=tmp_path / "lock.html",
        )
        assert res["status"] == "skipped" and "daily.lock" in res["message"]
        assert calls == [] and not (tmp_path / "lock.html").exists()
    finally:
        lock_path.unlink(missing_ok=True)

    from services.daily_task import (
        RUNNER_BAT_NAME, build_create_command, build_delete_command, ensure_runner_bat,
    )
    runner = ensure_runner_bat(tmp_path)
    assert runner.name == RUNNER_BAT_NAME and runner.exists()
    text = runner.read_text(encoding="utf-8")
    assert "main.py daily" in text and ".venv" in text
    cmd = build_create_command("AStockDailyUpdate", runner, run_time="15:30")
    assert cmd[0] == "schtasks" and "/Create" in cmd and "/ST" in cmd and "15:30" in cmd
    assert "/D" in cmd and "MON,TUE,WED,THU,FRI" in cmd and str(runner.resolve()) in " ".join(cmd)
    assert "/Delete" in build_delete_command("AStockDailyUpdate")

    from main import build_parser
    parser = build_parser()
    args = parser.parse_args(["daily", "--no-wait", "--retries", "2", "--date", "2026-12-14"])
    assert args.command == "daily" and args.no_wait is True and args.retries == 2 and args.requested_date == "2026-12-14"
    assert parser.parse_args(["daily-status", "--json"]).json is True
    assert parser.parse_args(["install-task", "--time", "15:30"]).time == "15:30"
    assert parser.parse_args(["remove-task"]).command == "remove-task"
    assert parser.parse_args(["task-status"]).command == "task-status"
    sch = parser.parse_args(["schedule", "--once"])
    assert sch.time == "15:30" and sch.once is True


# ------------------------------------------------------------------ 8. 系统状态包含 v5 每日表
def test_status_reports_schema_v5_and_daily_tables(tmp_path):
    from services.pipeline import get_status
    _seed_dataset(tmp_path)
    st = get_status(make_settings(tmp_path))
    assert st["schema_version"] == 5
    for name in ("daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals"):
        assert name in st["tables"] and st["tables"][name] == 0

def test_wrong_collection_date_is_rejected_before_formal_screen(tmp_path):
    rd, settings = _seed_dataset(tmp_path)
    target = rd.dates[-1]
    calls = []
    collect = _fake_collect_factory([_success_result(trade_date=rd.dates[-2])], calls)
    result = run_daily_workflow(settings, requested_date=target, no_wait=True,
                                collect_fn=collect, calendar_fn=_calendar_ok,
                                max_attempts=1, sleep_fn=lambda _: None,
                                output_path=tmp_path / "wrong-date.html")
    assert result["formal_ready"] is False
    assert len(calls) == 1
