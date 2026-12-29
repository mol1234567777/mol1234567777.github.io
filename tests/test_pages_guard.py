import base64
import gzip
import json
import sqlite3
from datetime import datetime
from pathlib import Path

import pytest

from services import pages_guard as pg


def root(day, coverage=0.99):
    data = {"trade_date": day, "run": {"trade_date": day, "status": "success",
            "data_ready": 1, "is_full_run": 1, "target_date_coverage": coverage}}
    content = base64.b64encode(gzip.compress(json.dumps(data).encode()))
    return b'<script id="astock-data" type="application/octet-stream">' + content + b'</script>'


def cycle(day):
    return b'<script>window.snapshot=' + json.dumps({
        "day": day, "dates": [day] * 120,
        "history5": {"dates": [day] * 245, "quarters": [{}] * 20}
    }).encode() + b';</script><script>window.flowSeed=' + json.dumps([{"day": day}]).encode() + b';</script>'


def db(path):
    with sqlite3.connect(path) as con:
        con.execute("CREATE TABLE trading_calendar (trade_date TEXT PRIMARY KEY)")
        con.executemany("INSERT INTO trading_calendar VALUES (?)",
                        [(d,) for d in ("2026-12-25", "2026-12-28", "2026-12-29", "2026-12-30")])
    return path


@pytest.mark.parametrize("current,expected", [
    ("2026-12-29T15:59:59+08:00", "2026-12-28"),
    ("2026-12-29T16:00:00+08:00", "2026-12-29"),
    ("2026-12-29T08:00:00+00:00", "2026-12-29"),
    ("2026-12-29T20:18:00+00:00", "2026-12-29"),
    ("2026-12-27T19:00:00+08:00", "2026-12-25"),
])
def test_expected_closed_trading_day(tmp_path, current, expected):
    assert pg.expected_day(db(tmp_path / "db"), datetime.fromisoformat(current)) == expected


def test_reject_calendar_not_covering_today(tmp_path):
    with pytest.raises(ValueError, match="calendar"):
        pg.expected_day(db(tmp_path / "db"), datetime.fromisoformat("2026-12-31T16:00:00+08:00"))


def test_parse_quality_and_dates():
    assert pg.parse_snapshot("root", root("2026-12-29")).day == "2026-12-29"
    with pytest.raises(ValueError, match="completeness"):
        pg.parse_snapshot("root", root("2026-12-29", 0.94))
    with pytest.raises(ValueError, match="inconsistent"):
        pg.parse_snapshot("cycle", cycle("2026-12-28").replace(b'"day": "2026-12-28"', b'"day": "2026-12-29"', 1))


def test_independent_site_progress_and_no_regression(tmp_path, monkeypatch):
    site = tmp_path / "site"
    (site / "cycle").mkdir(parents=True)
    (site / "index.html").write_bytes(root("2026-12-25"))
    (site / "cycle/index.html").write_bytes(cycle("2026-12-29"))
    live = {"root": pg.parse_snapshot("root", root("2026-12-28")),
            "cycle": pg.parse_snapshot("cycle", cycle("2026-12-28"))}
    monkeypatch.setattr(pg, "fetch_live", live.__getitem__)
    result = pg.reconcile(site, db(tmp_path / "db"), datetime.fromisoformat("2026-12-29T16:01:00+08:00"))
    assert result["root_date"] == "2026-12-28" and result["root_source"] == "live"
    assert result["cycle_date"] == "2026-12-29" and result["cycle_source"] == "candidate"
    assert result["all_fresh"] == "false"
    assert pg.parse_snapshot("root", (site / "index.html").read_bytes()).day == "2026-12-28"
    assert pg.parse_snapshot("cycle", (site / "cycle/index.html").read_bytes()).day == "2026-12-29"


def test_cycle_failure_does_not_block_fresh_root(tmp_path, monkeypatch):
    site = tmp_path / "site"
    (site / "cycle").mkdir(parents=True)
    (site / "index.html").write_bytes(root("2026-12-29"))
    (site / "cycle/index.html").write_bytes(b"bad html")
    live = {"root": pg.parse_snapshot("root", root("2026-12-28")),
            "cycle": pg.parse_snapshot("cycle", cycle("2026-12-28"))}
    monkeypatch.setattr(pg, "fetch_live", live.__getitem__)
    result = pg.reconcile(site, db(tmp_path / "db"), datetime.fromisoformat("2026-12-29T16:01:00+08:00"))
    assert result["root_fresh"] == "true"
    assert result["cycle_source"] == "live" and result["cycle_fresh"] == "false"
    assert result["all_fresh"] == "false"


def test_no_live_must_not_deploy_stale():
    old = pg.parse_snapshot("cycle", cycle("2026-12-28"))
    with pytest.raises(ValueError, match="no safe"):
        pg.choose_snapshot(old, None, "2026-12-29")
    assert pg.choose_snapshot(old, None, "2026-12-28") == (old, "candidate")


def test_same_market_day_with_older_flow_keeps_live():
    newer = pg.parse_snapshot("cycle", cycle("2026-12-29"))
    older = pg.parse_snapshot("cycle", cycle("2026-12-29").replace(b'window.flowSeed=[{"day": "2026-12-29"}]', b'window.flowSeed=[{"day": "2026-12-28"}]'))
    assert pg.choose_snapshot(older, newer, "2026-12-29") == (newer, "live")


def test_live_verification_rejects_old_data(monkeypatch):
    monkeypatch.setattr(pg, "fetch_live", lambda kind: pg.parse_snapshot(kind, root("2026-12-28") if kind == "root" else cycle("2026-12-29")))
    with pytest.raises(RuntimeError, match="did not expose"):
        pg.verify_published("2026-12-29", "2026-12-29", "2026-12-29", attempts=1)
    pg.verify_published("2026-12-28", "2026-12-29", "2026-12-29", attempts=1)


def test_independent_market_history_never_regresses():
    live = pg.parse_snapshot("cycle", cycle("2026-12-28").replace(b'window.flowSeed=[{"day": "2026-12-28"}]', b'window.flowSeed=[{"day": "2026-12-29"}]'))
    candidate = pg.parse_snapshot("cycle", cycle("2026-12-29").replace(b'window.flowSeed=[{"day": "2026-12-29"}]', b'window.flowSeed=[{"day": "2026-12-28"}]'))
    chosen, source = pg.choose_snapshot(candidate, live, "2026-12-29")
    assert source == "candidate" and chosen.day == "2026-12-29" and chosen.flow_day == "2026-12-29"
