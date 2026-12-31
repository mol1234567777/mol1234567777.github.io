"""Pure scheduling policy for an external, PC-independent cloud orchestrator.

The caller verifies provider responses and performs the guarded GitHub marker write.
This module never contacts a broker, handles credentials, or launches overlapping jobs.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime, time
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")
SLOTS = {"primary": time(15, 30), "retry": time(15, 45)}


def _day(value: str) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("invalid date")
    return value


def plan_refresh(*, now: datetime, scheduled_day: str, slot: str,
                 trading_days: list[str], published: dict, active: bool,
                 marker: dict | None) -> dict:
    """Return an idempotent action. Unknown/unverified inputs must not be supplied."""
    if now.tzinfo is None or slot not in (*SLOTS, "verify"):
        raise ValueError("timezone-aware time and known slot required")
    local = now.astimezone(TZ)
    today = local.date().isoformat()
    scheduled_day = _day(scheduled_day)
    if today != scheduled_day:
        return {"action": "skip", "reason": "late_across_date"}
    calendar = sorted({_day(x) for x in trading_days})
    if not calendar or not calendar[0] <= today <= calendar[-1]:
        raise ValueError("calendar not covering today")
    if today not in calendar:
        return {"action": "skip", "reason": "non_trading_day"}
    if slot in SLOTS and local.time() < SLOTS[slot]:
        return {"action": "skip", "reason": "too_early"}
    if set(published) != {"root", "cycle", "flow"} or type(active) is not bool:
        raise ValueError("verified snapshot dates and active status required")
    for value in published.values():
        if value is not None and _day(value) > today:
            raise ValueError("published date is in the future")
    if all(v == today for v in published.values()):
        return {"action": "skip", "reason": "already_fresh"}
    if active:
        return {"action": "wait", "reason": "active_run"}
    if slot == "verify":
        return {"action": "report", "reason": "stale_after_scheduled_slots"}
    count = 0
    if marker is not None:
        if (not isinstance(marker, dict) or marker.get("schema") != 1
                or type(marker.get("attempt")) is not int or marker["attempt"] not in (1, 2)
                or marker.get("reason") != "stale_published_snapshot"):
            raise ValueError("unrecognized request marker")
        marker_day = _day(marker["trade_date"])
        stamp = datetime.fromisoformat(marker["requested_at"])
        if stamp.tzinfo is None or stamp.astimezone(TZ).date().isoformat() != marker_day or marker_day > today:
            raise ValueError("invalid request timestamp")
        count = marker["attempt"] if marker_day == today else 0
    if count >= 2 or (slot == "primary" and count >= 1):
        return {"action": "skip", "reason": "attempt_limit"}
    return {"action": "request", "marker": {
        "schema": 1, "trade_date": today, "attempt": count + 1,
        "requested_at": local.isoformat(), "reason": "stale_published_snapshot",
    }}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=argparse.FileType("r", encoding="utf-8"))
    args = parser.parse_args()
    values = json.load(args.input)
    values["now"] = datetime.fromisoformat(values["now"])
    print(json.dumps(plan_refresh(**values), ensure_ascii=False))


if __name__ == "__main__":
    main()
