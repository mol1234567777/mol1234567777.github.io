"""Protect the combined Pages artifact from stale or missing snapshots."""
from __future__ import annotations

import argparse
import base64
import gzip
import json
import os
import re
import sqlite3
import time as clock
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

SHANGHAI = ZoneInfo("Asia/Shanghai")
ROOT_URL = "https://mol1234567777.github.io/"
MAX_BYTES = 80 * 1024 * 1024


@dataclass(frozen=True)
class Snapshot:
    day: str
    html: bytes
    flow_day: str | None = None


def iso_day(value: object) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("invalid snapshot date")
    return value


def expected_day(database: Path, as_of: datetime, cutoff: time = time(16)) -> str:
    """Same latest-closed-session rule as daily.py; reject incomplete calendars."""
    if as_of.tzinfo is None:
        raise ValueError("as_of requires a timezone")
    now = as_of.astimezone(SHANGHAI)
    today = now.date().isoformat()
    bound = (now.date() if now.time() >= cutoff else now.date() - timedelta(days=1)).isoformat()
    with sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True) as conn:
        lo, hi = conn.execute("SELECT MIN(trade_date), MAX(trade_date) FROM trading_calendar").fetchone()
        if not lo or not hi or not lo <= today <= hi:
            raise ValueError("trading calendar does not cover the run date")
        day = conn.execute("SELECT MAX(trade_date) FROM trading_calendar WHERE trade_date <= ?", (bound,)).fetchone()[0]
    return iso_day(day)


def parse_snapshot(kind: str, html: bytes) -> Snapshot:
    flow_day = None
    if kind == "root":
        match = re.search(rb'<script id="astock-data" type="application/octet-stream">([^<]+)</script>', html)
        if not match:
            raise ValueError("missing astock-data")
        data = json.loads(gzip.decompress(base64.b64decode(match.group(1), validate=True)))
        day = iso_day(data["trade_date"])
        run = data["run"]
        if (run.get("trade_date") != day or run.get("status") not in ("success", "skipped")
                or not run.get("data_ready") or not run.get("is_full_run")
                or not 0.95 <= float(run.get("target_date_coverage") or 0) <= 1):
            raise ValueError("root snapshot failed completeness gate")
    elif kind == "cycle":
        data = json.loads(html.split(b"window.snapshot=", 1)[1].split(b";</script>", 1)[0])
        day = iso_day(data["day"])
        if (len(data["dates"]) != 120 or data["dates"][-1] != day
                or len(data["history5"]["dates"]) < 245
                or data["history5"]["dates"][-1] != day
                or len(data["history5"]["quarters"]) != 20):
            raise ValueError("cycle snapshot date or history is inconsistent")
        if b"window.flowSeed=" in html:
            flow = json.loads(html.split(b"window.flowSeed=", 1)[1].split(b";</script>", 1)[0])
            if flow:
                flow_day = iso_day(flow[-1]["day"])
    else:
        raise ValueError("unknown snapshot kind")
    return Snapshot(day, html, flow_day)


def fetch_live(kind: str) -> Snapshot:
    url = ROOT_URL + ("cycle/" if kind == "cycle" else "")
    # Prevent CDN/browser cache reuse as far as HTTP permits.
    url += "?pages_guard=" + str(int(datetime.now().timestamp()))
    req = Request(url, headers={"User-Agent": "AStockPagesGuard/1.0", "Cache-Control": "no-cache"})
    with urlopen(req, timeout=35) as response:
        html = response.read(MAX_BYTES + 1)
    if len(html) > MAX_BYTES:
        raise ValueError("published page exceeds safe size")
    return parse_snapshot(kind, html)


def choose_snapshot(candidate: Snapshot | None, live: Snapshot | None,
                    expected: str | None) -> tuple[Snapshot, str]:
    """Prefer newly built HTML on a tie; never replace newer live data with older.
    With no verified live page, only a known-fresh candidate is safe to publish.
    """
    if live is not None:
        if (candidate is not None and candidate.day > live.day
                and live.flow_day and live.flow_day > (candidate.flow_day or "")
                and b"window.flowSeed=" in candidate.html):
            # The cycle stock snapshot and market history have independent sources.
            # Keep the newer verified market series when only stock data advanced.
            live_flow = live.html.split(b"window.flowSeed=", 1)[1].split(b";</script>", 1)[0]
            left, tail = candidate.html.split(b"window.flowSeed=", 1)
            _, right = tail.split(b";</script>", 1)
            candidate = parse_snapshot("cycle", left + b"window.flowSeed=" + live_flow + b";</script>" + right)
        if candidate is not None and (candidate.day > live.day
                or (candidate.day == live.day and (candidate.flow_day or "") >= (live.flow_day or ""))):
            return candidate, "candidate"
        return live, "live"
    if candidate is not None and expected is not None and candidate.day == expected:
        return candidate, "candidate"
    raise ValueError("no safe snapshot: stale/missing candidate and no verified live page")


def get_candidate(kind: str, path: Path) -> Snapshot | None:
    try:
        return parse_snapshot(kind, path.read_bytes())
    except Exception as exc:
        print(f"::warning::{kind} candidate unavailable: {type(exc).__name__}: {exc}")
        return None


def reconcile(site: Path, database: Path, as_of: datetime) -> dict[str, str]:
    try:
        expected = expected_day(database, as_of)
    except Exception as exc:
        print(f"::warning::Cannot verify trading calendar: {type(exc).__name__}: {exc}")
        expected = None
    output = {"expected_date": expected or "unknown"}
    selected = {}
    for kind, path in (("root", site / "index.html"), ("cycle", site / "cycle" / "index.html")):
        candidate = get_candidate(kind, path)
        try:
            live = fetch_live(kind)
        except Exception as exc:
            print(f"::warning::{kind} published page unavailable: {type(exc).__name__}: {exc}")
            live = None
        snapshot, source = choose_snapshot(candidate, live, expected)
        selected[path] = snapshot
        output[f"{kind}_date"] = snapshot.day
        output[f"{kind}_source"] = source
        output[f"{kind}_fresh"] = str(expected is not None and snapshot.day >= expected).lower()
        if kind == "cycle":
            output["flow_date"] = snapshot.flow_day or "unknown"
            output["flow_fresh"] = str(expected is not None and snapshot.flow_day is not None
                                       and snapshot.flow_day >= expected).lower()
    # Finish validating both components before touching the staged artifact.
    for path, snapshot in selected.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(snapshot.html)
    output["all_fresh"] = str(output["root_fresh"] == output["cycle_fresh"] == output["flow_fresh"] == "true").lower()
    return output


def verify_published(root_day: str, cycle_day: str, flow_day: str,
                     attempts: int = 3) -> None:
    """Verify the URLs after Pages reports deployment; allow CDN propagation."""
    for attempt in range(attempts):
        try:
            root = fetch_live("root")
            cycle = fetch_live("cycle")
            print(f"Live dates: root={root.day}, cycle={cycle.day}, flow={cycle.flow_day}")
            if (root.day >= root_day and cycle.day >= cycle_day
                    and (flow_day == "unknown" or (cycle.flow_day or "") >= flow_day)):
                return
        except Exception as exc:
            print(f"::warning::Published verification attempt {attempt+1}: {exc}")
        if attempt + 1 < attempts:
            clock.sleep(15)
    raise RuntimeError("Pages deployment did not expose the staged snapshot dates")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--site", type=Path, required=True)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--as-of", required=True)
    args = parser.parse_args()
    values = reconcile(args.site, args.database, datetime.fromisoformat(args.as_of))
    for key, value in values.items():
        print(f"{key}={value}")
    if path := os.getenv("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as out:
            out.writelines(f"{key}={value}\n" for key, value in values.items())
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(path, "a", encoding="utf-8") as out:
            out.write("### Published snapshot freshness\n")
            out.write(f"Expected closed trading day: {values['expected_date']}\n\n")
            out.write("| Page | Data day | Source | Fresh |\n|---|---|---|---|\n")
            for kind in ("root", "cycle"):
                out.write(f"| {kind} | {values[kind+'_date']} | {values[kind+'_source']} | {values[kind+'_fresh']} |\n")
            out.write(f"| market flow | {values['flow_date']} | {values['cycle_source']} | {values['flow_fresh']} |\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
