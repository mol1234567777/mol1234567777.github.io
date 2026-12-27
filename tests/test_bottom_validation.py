"""底部整理二阶段模型与信号后复核。"""
import sqlite3
from contextlib import closing

import pytest

from collectors import stock_universe
from services.factor_review import attach_forward_metrics, review_bottom
from services.hot_behavior import _eligible_stock, _score_bottom_stock, load_bottom_payload, run_hot_behavior_for_date
from tests.test_hot_behavior import _bottom_series, _make_bottom_db


def test_exchange_retry_is_bounded_and_does_not_mask_bad_data(monkeypatch):
    delays = []
    monkeypatch.setattr(stock_universe.time, "sleep", delays.append)

    def interrupted():
        if len(delays) < 2:
            raise ConnectionResetError()
        return "ok"

    assert stock_universe._fetch_exchange_list(interrupted) == "ok"
    assert delays == [2, 5]
    with pytest.raises(ValueError):
        stock_universe._fetch_exchange_list(lambda: int("bad"))
    assert delays == [2, 5]


def test_historical_status_overrides_current_and_unknown_is_reported(tmp_path):
    stock = {"name": "ST测试", "board": "主板", "is_st": 1}
    status = ("测试", 0, 0, "listed", "normal", "主板")
    assert _eligible_stock("600101", stock, status, "2026-12-01")
    settings, _, day = _make_bottom_db(tmp_path)
    with closing(sqlite3.connect(settings.db_path)) as conn:
        conn.execute("INSERT INTO stock_status_history VALUES (?, '600101', '测试', NULL, 0, 'listed', 'normal', '主板')", (day,))
        conn.commit()
    result = run_hot_behavior_for_date(settings, day, collect_new=False)
    assert result["unknown_st"] > 0
    assert not any(x["code"] == "600101" for x in result["bottom_signals"])
    assert load_bottom_payload(settings)["runs"][0]["unknown_st"] == result["unknown_st"]


def _bars():
    return [(f"d{i:03d}", o, h, low, c, turn, vol, amt)
            for i, (_, o, h, low, c, _, turn, vol, amt) in enumerate(_bottom_series())]


def _score(bars, sector=None, **kw):
    return _score_bottom_stock("600101", "测试", bars[-1][0], bars, len(bars)-1,
                               kw.pop("lhb_days", set()), {"S": sector or {}},
                               {"600101": ("S", "测试板块")}, **kw)


def test_breakout_uses_yesterday_setup_and_excludes_self():
    bars = _bars()
    for i in range(-4, 0):
        bars[i] = (*bars[i][:6], bars[i][6] * 1.15, bars[i][7] * 1.15)
    yesterday = _score(bars)
    volume = sum(b[6] for b in bars[-20:]) / 20 * 1.65
    bars.append(("d130", 10.06, 10.7, 10, 10.65, 4, volume, volume * 10.65))
    # 突破日成交量已经不符合缩量要求，但昨天的整理得分不应改变。
    assert sum(b[6] for b in bars[-5:]) * 4 / sum(b[6] for b in bars[-20:]) > 0.9
    sector = {"member_count": 2, "sum_pct": 7}
    result = _score(bars, sector, member_pct=6.5)
    assert result["startup_confirm"] == 1 and result["metrics"]["setup_date"] == "d129"
    assert result["factor_points"] == yesterday["factor_points"]
    assert result["trade_date"] == "d130" and result["close"] == 10.65
    assert _score(bars, sector, member_pct=7.5) is None
    assert _score(bars, sector, member_pct=6.5, previous_eligible=False) is None
    assert _score(bars, sector, member_pct=6.5, calendar=[b[0] for b in bars[-120:]]) is None


def test_no_future_bars_no_missing_data_bonus():
    bars = _bars()
    known = {b[0] for b in bars[-20:]}
    current = _score(bars, lhb_complete=known)
    assert current["factor_points"]["M"] == 2
    assert _score(bars)["factor_points"]["M"] == 0
    same_day = _score(bars, lhb_complete=known, limit_days={"d125"}, lhb_days={"d125"})
    assert same_day["metrics"]["event_count20"] == 1
    future = bars + [("d130", "bad", None, None, "bad", None, None, None)]
    assert _score_bottom_stock("600101", "测试", "d129", future, 129, set(), {},
                               {"600101": ("S", "测试板块")}, lhb_complete=known) == current
    assert _score(bars, calendar=[b[0] for b in bars if b[0] != "d100"]) is None
    bars[-2] = (*bars[-2][:6], None, bars[-2][7])
    assert _score(bars) is None


def test_same_down_up_volume_rewards_fading_pressure():
    bars = _bars()
    # 固定最后5天温和缩量，对调两段窗口中较早的下跌日。
    a = list(bars)
    b = list(bars)
    for group, vols in ((a, (3000000, 1800000)), (b, (1800000, 3000000))):
        for i, v in zip((111, 121), vols):
            group[i] = (*group[i][:6], v, group[i][4] * v)
    fading, rising = _score(a), _score(b)
    assert fading["metrics"]["down_up_vol"] == rising["metrics"]["down_up_vol"]
    assert fading["factor_points"]["N"] > rising["factor_points"]["N"]


def test_forward_uses_calendar_and_complete_windows(tmp_path):
    path = tmp_path / "quotes.db"
    days = [f"d{i:02d}" for i in range(21)]
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE trading_calendar(trade_date)")
        conn.executemany("INSERT INTO trading_calendar VALUES (?)", [(d,) for d in days])
        conn.execute("CREATE TABLE stock_daily_adjusted(stock_code, trade_date, open, high, low, close)")
        for code in ("ok", "missing", "locked"):
            for i, d in enumerate(days):
                if code == "missing" and i == 6:
                    continue
                row = (12, 12, 12, 12) if code == "locked" and i == 1 else (12, 31, 9, 10 + i)
                conn.execute("INSERT INTO stock_daily_adjusted VALUES (?,?,?,?,?,?)", (code, d, *row))
        conn.commit()
    rows = [{"code": code} for code in ("ok", "missing", "locked")]
    attach_forward_metrics({"d00": rows}, path)
    ok, missing, locked = rows
    assert ok["f5"] == 50 and ok["open5"] == 25 and ok["open20"] == 150
    assert missing["open5"] == 25 and missing["f10"] is None and missing["mfe10"] is None
    assert locked["open5"] is None and locked["f5"] == 50


def test_review_counts_first_signal_even_if_not_tradable():
    days = [f"d{i:02d}" for i in range(21)]
    def row(i, confirm=False):
        return {"date": days[i], "code": "600001", "metrics": {}, "startup_confirm": confirm,
                "open5": None if i == 0 else 1.5}
    review = review_bottom({days[i]: [row(i, i == 2)] for i in (0, 1, 2, 20)}, days)["legacy"]
    assert review["setup"]["n"] == 2 and review["setup"]["5"]["n"] == 1
    assert review["startup"]["n"] == 1 and review["startup"]["20"]["median"] is None
