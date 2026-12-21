# -*- coding: utf-8 -*-
"""历史信号统计汇总（仅完整样本进入对应完整周期统计）。"""
from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any, Mapping, Sequence

from config import B_HORIZONS, FORWARD_HORIZONS


def agg_stats(values: Sequence[float | None]) -> dict[str, Any]:
    vals = sorted(float(v) for v in values if v is not None)
    n = len(vals)
    if not n:
        return {"n": 0, "avg": None, "median": None, "win_rate": None, "best": None, "worst": None,
                "p25": None, "p75": None}

    def pct(idx: float) -> float:
        pos = (n - 1) * idx
        lo, hi = int(pos), min(n - 1, int(pos) + 1)
        return vals[lo] + (vals[hi] - vals[lo]) * (pos - lo)

    return {
        "n": n, "avg": round(sum(vals) / n, 2), "median": round(pct(0.5), 2),
        "win_rate": round(sum(1 for v in vals if v > 0) / n * 100.0, 1),
        "best": round(vals[-1], 2), "worst": round(vals[0], 2),
        "p25": round(pct(0.25), 2), "p75": round(pct(0.75), 2),
    }


def summarize_forward(signals: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """按状态分别汇总 A/B 口径统计与观察完整情况。"""
    a_stats: dict[str, Any] = {}
    a_status_counts: dict[str, dict[str, int]] = {}
    for h in FORWARD_HORIZONS:
        key = f"r{h}"
        complete_vals = [s[key] for s in signals if s["a_status"].get(str(h)) == "complete"]
        a_stats[key] = agg_stats(complete_vals)
        a_status_counts[str(h)] = dict(Counter(s["a_status"].get(str(h), "missing") for s in signals))
        a_stats[key]["status_counts"] = a_status_counts[str(h)]
        a_stats[key]["excluded_incomplete"] = sum(
            v for k, v in a_status_counts[str(h)].items() if k != "complete")

    # 最大浮盈/回撤：仅观察完整的样本进入完整统计；同时记录不完整数量
    max_complete = [s for s in signals if s.get("max_gain_observation_complete")]
    obs_counts = dict(Counter(s.get("observation_status", "missing") for s in signals))
    a_stats["max_gain"] = agg_stats([s["max_gain"] for s in max_complete])
    a_stats["max_drawdown"] = agg_stats([s["max_drawdown"] for s in max_complete])
    a_stats["max_gain"]["observation_status_counts"] = obs_counts
    a_stats["max_gain"]["incomplete_excluded"] = len(signals) - len(max_complete)
    a_stats["max_drawdown"]["observation_status_counts"] = obs_counts
    a_stats["max_drawdown"]["incomplete_excluded"] = len(signals) - len(max_complete)

    subsequent_complete = [s for s in signals if s.get("subsequent_limit_ups_complete")]
    a_stats["subsequent_limit_ups"] = agg_stats(
        [float(s["subsequent_limit_ups"]) for s in subsequent_complete])
    a_stats["subsequent_limit_ups"]["observation_status_counts"] = obs_counts
    a_stats["subsequent_limit_ups"]["incomplete_excluded"] = len(signals) - len(subsequent_complete)

    b_stats: dict[str, Any] = {}
    b_status_counts: dict[str, dict[str, int]] = {}
    for h in B_HORIZONS:
        key = f"b{h}"
        complete_vals = [s[key] for s in signals if s["b_status"].get(str(h)) == "complete"]
        b_stats[key] = agg_stats(complete_vals)
        b_status_counts[str(h)] = dict(Counter(s["b_status"].get(str(h), "missing") for s in signals))
        b_stats[key]["status_counts"] = b_status_counts[str(h)]
        b_stats[key]["excluded_incomplete"] = sum(
            v for k, v in b_status_counts[str(h)].items() if k != "complete")

    entry_counts = dict(Counter(s.get("entry_status", "unknown") for s in signals))
    blocked: dict[str, int] = defaultdict(int)
    reason_map = {
        "one_word_limit": "一字涨停",
        "suspended": "次日停牌",
        "missing_bar": "次日行情缺失",
        "window_insufficient": "窗口最后一日/窗口不足",
        "limit_status_unknown": "次日涨停状态未知",
        "error": "单股数据异常",
    }
    for s in signals:
        st = s.get("entry_status", "unknown")
        if st != "tradable":
            blocked[reason_map.get(st, st)] += 1
    tradable_count = entry_counts.get("tradable", 0)
    return {
        "a_stats": a_stats, "b_stats": b_stats,
        "a_status_counts": a_status_counts, "b_status_counts": b_status_counts,
        "entry_status_counts": entry_counts, "tradable_count": tradable_count,
        "blocked": dict(blocked),
    }
