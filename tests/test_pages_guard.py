import base64
import gzip
import json
import sqlite3
from datetime import datetime, date, timedelta
from pathlib import Path

import pytest

from services import pages_guard as pg


def root(day, coverage=0.99):
    data = {"trade_date": day, "run": {"trade_date": day, "status": "success",
            "data_ready": 1, "is_full_run": 1, "target_date_coverage": coverage, "run_id": "run"},
            "daily": {"last_success": {"trade_date": day, "status": "success", "formal_ready": 1, "run_id": "run"}}}
    content = base64.b64encode(gzip.compress(json.dumps(data).encode()))
    return b'<script id="astock-data" type="application/octet-stream">' + content + b'</script>'


def series_dates(day, n):
    d = date.fromisoformat(day)
    return [(d - timedelta(days=i)).isoformat() for i in reversed(range(n))]


def complete_flow(day):
    return {"day": day, "vol": 1000, "amount": 100000, "net": -100,
            "boards": {k: {"name": k, "amount": 1000, "net": 0} for k in pg.FLOW_BOARDS}}


def cycle(day, flow_day=None, flows=None):
    return b'<script>window.snapshot=' + json.dumps({
        "day": day, "dates": series_dates(day, 120),
        "history5": {"dates": series_dates(day, 245), "quarters": [{}] * 20}
    }).encode() + b';</script><script>window.flowSeed=' + json.dumps(
        flows if flows is not None else [complete_flow(flow_day or day)]
    ).encode() + b';</script>'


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
    older = pg.parse_snapshot("cycle", cycle("2026-12-29", flow_day="2026-12-28"))
    chosen, _ = pg.choose_snapshot(older, newer, "2026-12-29")
    assert chosen.day == "2026-12-29" and chosen.flow_day == "2026-12-29"


def test_live_verification_rejects_old_data(monkeypatch):
    monkeypatch.setattr(pg, "fetch_live", lambda kind: pg.parse_snapshot(kind, root("2026-12-28") if kind == "root" else cycle("2026-12-29")))
    with pytest.raises(RuntimeError, match="did not expose"):
        pg.verify_published("2026-12-29", "2026-12-29", "2026-12-29", attempts=1)
    pg.verify_published("2026-12-28", "2026-12-29", "2026-12-29", attempts=1)


def test_independent_market_history_never_regresses():
    live = pg.parse_snapshot("cycle", cycle("2026-12-28", flow_day="2026-12-29"))
    candidate = pg.parse_snapshot("cycle", cycle("2026-12-29", flow_day="2026-12-28"))
    chosen, source = pg.choose_snapshot(candidate, live, "2026-12-29")
    assert source == "candidate" and chosen.day == "2026-12-29" and chosen.flow_day == "2026-12-29"


def test_volume_only_is_not_fresh_and_preserves_previous_complete_flow():
    old, today = "2026-12-28", "2026-12-29"
    partial = {"day": today, "vol": 2000, "boards": {}}
    live = pg.parse_snapshot("cycle", cycle(old, flows=[complete_flow(old)]))
    cand = pg.parse_snapshot("cycle", cycle(today, flows=[partial]))
    assert cand.flow_day is None
    chosen, source = pg.choose_snapshot(cand, live, today)
    assert chosen.day == today and chosen.flow_day == old
    assert pg._flow_rows(chosen.html)[-1]["day"] == today
    assert source == "candidate"


def test_independent_flow_progress_with_older_stock_date():
    old, today = "2026-12-28", "2026-12-29"
    live = pg.parse_snapshot("cycle", cycle(today, flow_day=old))
    cand = pg.parse_snapshot("cycle", cycle(old, flow_day=today))
    chosen, _ = pg.choose_snapshot(cand, live, today)
    assert chosen.day == chosen.flow_day == today


def test_same_day_partial_flow_does_not_erase_complete_fields():
    today = "2026-12-29"
    live = pg.parse_snapshot("cycle", cycle(today))
    partial = {"day": today, "vol": 1000, "amount": None, "net": None,
               "boards": {next(iter(pg.FLOW_BOARDS)): {"name": "x", "amount": None, "net": None}}}
    cand = pg.parse_snapshot("cycle", cycle(today, flows=[partial]))
    selected, _ = pg.choose_snapshot(cand, live, today)
    assert selected.flow_day == today
    assert pg._flow_rows(selected.html)[-1]["net"] == -100


def test_missing_formal_screen_does_not_pass_root_gate():
    html = root("2026-12-29")
    b64 = html.split(b'>', 1)[1].split(b'<', 1)[0]
    data = json.loads(gzip.decompress(base64.b64decode(b64)))
    data["daily"]["last_success"]["run_id"] = "older"
    bad = html.replace(b64, base64.b64encode(gzip.compress(json.dumps(data).encode())))
    with pytest.raises(ValueError, match="formal screen"):
        pg.parse_snapshot("root", bad)


def test_cloud_cutoff_1530_requires_today(tmp_path, monkeypatch):
    monkeypatch.setenv("ASLIMIT_DATA_CUTOFF", "15:30")
    site = tmp_path / "site"
    (site / "cycle").mkdir(parents=True)
    (site / "index.html").write_bytes(root("2026-12-29"))
    (site / "cycle/index.html").write_bytes(cycle("2026-12-29"))
    live = {"root": pg.parse_snapshot("root", root("2026-12-28")),
            "cycle": pg.parse_snapshot("cycle", cycle("2026-12-28"))}
    monkeypatch.setattr(pg, "fetch_live", live.__getitem__)
    result = pg.reconcile(site, db(tmp_path / "db"), datetime.fromisoformat("2026-12-29T15:30:00+08:00"))
    assert result["expected_date"] == "2026-12-29" and result["all_fresh"] == "true"
