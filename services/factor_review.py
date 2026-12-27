"""按市场交易日对齐信号后的行情，复核数据只用于展示，不参与选股。"""
from __future__ import annotations

import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from statistics import median
from typing import Any

from utils import safe_float

HORIZONS = (5, 10, 20)


def attach_forward_metrics(signals_by_date: dict[str, list[dict[str, Any]]], main_db: Path) -> list[str]:
    """缺少中间任一交易日就停止延伸，不得顺延至下一根可用 K 线。"""
    codes = {s["code"] for rows in signals_by_date.values() for s in rows}
    if not codes or not main_db.exists():
        return []
    series = defaultdict(dict)
    with closing(sqlite3.connect(str(main_db), timeout=30)) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "stock_daily_adjusted" not in tables:
            return []
        dates = []
        if "trading_calendar" in tables:
            dates = [r[0] for r in conn.execute("SELECT trade_date FROM trading_calendar ORDER BY trade_date")]
        if not dates:  # 兼容未保存交易日历的旧库，按全市场日期并集对齐
            dates = [r[0] for r in conn.execute(
                "SELECT DISTINCT trade_date FROM stock_daily_adjusted ORDER BY trade_date")]
        index = {d: i for i, d in enumerate(dates)}
        for code, day, o, h, low, c in conn.execute(
                "SELECT stock_code,trade_date,open,high,low,close FROM stock_daily_adjusted"):
            if code not in codes or day not in index:
                continue
            o, h, low, c = map(safe_float, (o, h, low, c))
            if None in (o, h, low, c):
                continue
            if 0 < low <= min(o, c) <= max(o, c) <= h:
                series[code][index[day]] = (o, h, low, c)

    for day, rows in signals_by_date.items():
        i = index.get(day)
        for s in rows:
            s.update(f1=None, f5=None, f10=None, f20=None, mfe10=None, mae10=None,
                     next_tradable=None, open5=None, open10=None, open20=None)
            bars = series[s["code"]]
            if i not in bars:
                continue
            base = bars[i][3]
            highs, lows = [], []
            for n in range(1, 21):
                bar = bars.get(i + n)
                if not bar:
                    break
                o, h, low, c = bar
                highs.append(h)
                lows.append(low)
                if n == 1:
                    entry = o
                    # 延续一字涨停判定。次日开盘复核另外保守排除所有一字行情。
                    s["next_tradable"] = not (h == low and c / base >= 1.095)
                    open_sample = h > low
                if n == 1 or n in HORIZONS:
                    s[f"f{n}"] = round((c / base - 1) * 100, 2)
                    if n in HORIZONS and open_sample:
                        s[f"open{n}"] = round((c / entry - 1) * 100, 4)
                if n == 10:
                    s["mfe10"] = round((max(highs) / base - 1) * 100, 2)
                    s["mae10"] = round((min(lows) / base - 1) * 100, 2)
    return dates


def review_bottom(by_date: dict[str, list[dict[str, Any]]], dates: list[str]) -> dict[str, Any]:
    """各版本、各阶段单独复核。同股20个市场交易日内只保留首次信号，再判断收益是否完整。"""
    groups = defaultdict(list)
    last = {}
    for i, day in enumerate(sorted(set(dates))):
        for row in by_date.get(day, []):
            version = row["metrics"].get("factor_version", "legacy")
            phase = "startup" if row.get("startup_confirm") else "setup"
            key = (version, phase, row["code"])
            if key in last and i - last[key] < 20:
                continue
            last[key] = i
            groups[(version, phase)].append(row)
    out = {}
    for (version, phase), rows in groups.items():
        stats = {"n": len(rows)}
        for n in HORIZONS:
            valid = [r for r in rows if r.get(f"open{n}") is not None]
            values = [r[f"open{n}"] for r in valid]
            stats[str(n)] = {
                "n": len(values), "dates": len({r["date"] for r in valid}),
                "median": round(median(values), 2) if values else None,
            }
        out.setdefault(version, {})[phase] = stats
    return out
