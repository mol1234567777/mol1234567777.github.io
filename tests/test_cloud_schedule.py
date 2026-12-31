from datetime import datetime
from pathlib import Path

import pytest

from config import make_settings
from scheduler.cloud_schedule import plan_refresh
from services import pages_guard as pg

DAY = "2027-01-04"
CAL = ["2026-12-31", DAY, "2027-01-05"]
STALE = dict.fromkeys(("root", "cycle", "flow"), "2026-12-31")
FRESH = dict.fromkeys(STALE, DAY)


def plan(clock="15:30", slot="primary", *, published=STALE, active=False, marker=None, day=DAY):
    return plan_refresh(now=datetime.fromisoformat(f"{day}T{clock}:00+08:00"),
                        scheduled_day=day, slot=slot, trading_days=CAL,
                        published=published, active=active, marker=marker)


def test_primary_and_retry():
    first = plan()
    assert first["action"] == "request" and first["marker"]["attempt"] == 1
    assert plan(marker=first["marker"])["reason"] == "attempt_limit"
    assert plan("15:45", "retry", marker=first["marker"], active=True)["reason"] == "active_run"
    second = plan("15:45", "retry", marker=first["marker"])
    assert second["marker"]["attempt"] == 2
    assert plan("15:46", "retry", marker=second["marker"])["reason"] == "attempt_limit"


def test_retry_when_primary_missed_and_fresh():
    assert plan("15:45", "retry")["marker"]["attempt"] == 1
    assert plan("15:45", "retry", published=FRESH)["reason"] == "already_fresh"
    assert plan("15:45", "retry", published={**FRESH, "flow": STALE["flow"]})["action"] == "request"


def test_holidays_and_read_only_verification():
    assert plan(day="2027-01-01")["reason"] == "non_trading_day"
    assert plan("15:29")["reason"] == "too_early"
    assert plan("15:44", "retry")["reason"] == "too_early"
    assert plan("18:00", "verify")["action"] == "report"
    assert plan("18:00", "verify", active=True)["action"] == "wait"
    assert plan("18:00", "verify", published=FRESH)["action"] == "skip"


def test_marker_invalid_and_future_dates_fail_closed():
    with pytest.raises(ValueError):
        plan(marker={"schema": 1, "attempt": 99})
    with pytest.raises(ValueError):
        plan(published={**STALE, "root": "2027-01-05"})


def test_workflow_no_cron_and_cutoff_matches(monkeypatch):
    root = Path(__file__).resolve().parents[1]
    source = (root / ".github/workflows/daily-crawl.yml").read_text()
    trigger_section = source.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
    assert "  schedule:" not in trigger_section
    assert "  push:" in trigger_section and ".github/data-refresh-request.json" in trigger_section
    assert "cancel-in-progress: false" in source
    assert (root / "cloud/daily-crawl.yml").read_text() == source
    assert 'ASLIMIT_DATA_CUTOFF: "15:30"' in source
    monkeypatch.setenv("ASLIMIT_DATA_CUTOFF", "15:30")
    assert make_settings().data_cutoff.strftime("%H:%M") == "15:30"
