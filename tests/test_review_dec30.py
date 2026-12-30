import csv
import io
from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest

from config import make_settings
from database.db import get_connection
from services.research import ResearchData
from collectors.trading_calendar import resolve_target_trade_date
from services import runtime
from tests.conftest import build_research_data, seed_run, trading_dates


def test_historical_backfill_does_not_replace_latest_qualified_snapshot(tmp_path):
    dates = trading_dates(55)
    build_research_data(tmp_path, {"code": "600001", "name": "测试"}, dates=dates)
    settings = make_settings(tmp_path)
    with get_connection(settings.db_path) as conn:
        seed_run(conn, dates[:-1], "later-backfill")
        conn.execute("UPDATE collection_runs SET started_at='2099-01-01T00:00:00+08:00' WHERE run_id='later-backfill'")
        seed_run(conn, dates, "partial-claim")
        conn.execute("UPDATE collection_runs SET target_date_coverage=0.5 WHERE run_id='partial-claim'")
    assert ResearchData(settings).run_id == "TEST-RUN-1"
    assert ResearchData(settings, trade_date=dates[-2]).run_id == "later-backfill"


def test_daily_status_error_can_be_logged_without_breaking_site(tmp_path, monkeypatch):
    from database import daily_repo
    build_research_data(tmp_path, {"code":"600001", "name":"测试"})
    def fail(*a, **k):
        raise RuntimeError("test old schema")
    monkeypatch.setattr(daily_repo, "get_daily_status", fail)
    assert ResearchData(make_settings(tmp_path)).daily_status is None


def test_csv_formula_sanitization_keeps_negative_numbers_numeric():
    body = ResearchData._csv_text(lambda w: w.writerow([" =1+1", "\t@x", "-1+1", -1.5, "正常", 'a,b']))
    assert next(csv.reader(io.StringIO(body.lstrip("\ufeff")))) == ["' =1+1", "'\t@x", "'-1+1", "-1.5", "正常", "a,b"]


def test_calendar_does_not_treat_unknown_future_date_as_holiday(tmp_path):
    dates = trading_dates(55)
    build_research_data(tmp_path, {"code":"600001", "name":"测试"}, dates=dates)
    with get_connection(make_settings(tmp_path).db_path) as conn:
        with pytest.raises(ValueError, match="超出"):
            resolve_target_trade_date(conn, now=datetime.fromisoformat("2099-01-01T16:00:00+08:00"))


def test_venv_symlinks_preserve_environment_identity(tmp_path, monkeypatch):
    env = tmp_path / ".venv" / "bin"
    env.mkdir(parents=True)
    alias = env / "python"
    alias.symlink_to(sys.executable)
    monkeypatch.setenv("ASLIMIT_PYTHON", str(alias))
    assert alias in runtime._candidate_venv_pythons(make_settings(tmp_path))
