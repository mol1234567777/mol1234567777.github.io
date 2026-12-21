# -*- coding: utf-8 -*-
"""前瞻收益：B 口径持有期偏移修复、状态拆分、完整样本统计、最大浮盈/回撤观察完整性。"""
from __future__ import annotations

from backtest.forward import compute_forward
from backtest.replay import agg_stats, summarize_forward
from tests.conftest import trading_dates


def build_series(n: int = 30, closes=None, opens=None):
    dates = trading_dates(n)
    raw, adj, lim = [], [], []
    for i in range(n):
        o = opens[i] if opens and opens[i] is not None else 10.0
        c = closes[i] if closes and closes[i] is not None else 10.0
        raw.append((o, max(o, c) + 0.1, min(o, c) - 0.1, c, c, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0))
        adj.append((o, max(o, c) + 0.1, min(o, c) - 0.1, c))
        lim.append((0, 0, 1, 1, round(c * 1.1, 2), round(c * 0.9, 2), 10.0, 0, "test"))
    return dates, raw, adj, lim


def test_b_horizon_exit_is_signal_day_plus_h_not_plus_h_plus_1():
    n = 30
    closes = [10.0] * n
    closes[2] = 9.0          # 信号日收盘（A 口径基准）
    closes[7] = 11.0         # i=2 -> i+5
    closes[8] = 12.0         # i+6（旧版误用的卖出日）
    closes[12] = 13.0        # i+10
    closes[22] = 15.0        # i+20
    dates, raw, adj, lim = build_series(n, closes=closes)
    fw = compute_forward("600001", 2, dates, raw, adj, lim)
    # B 口径：次日(i=3)开盘 10 买入；b5 必须用 i+5=7 日收盘 11 → +10%，而不是旧版 i+6=8 日 +20%
    assert fw["b5"] == 10.0
    assert fw["b5"] != 20.0
    assert fw["b10"] == 30.0
    assert fw["b20"] == 50.0
    # A 口径以信号日收盘 9 为基准
    assert fw["r5"] == round((11.0 / 9.0 - 1) * 100, 2)
    assert fw["r10"] == round((13.0 / 9.0 - 1) * 100, 2)
    assert fw["r20"] == round((15.0 / 9.0 - 1) * 100, 2)
    for h in ("5", "10", "20"):
        assert fw["a_status"][h] == "complete" and fw["b_status"][h] == "complete"
    assert fw["tradable"] is True and fw["entry_status"] == "tradable"
    assert fw["max_gain_observation_complete"] is True
    assert fw["observation_status"] == "complete"
    assert fw["subsequent_limit_ups_complete"] is True


def test_window_insufficient_and_last_day_entry():
    dates, raw, adj, lim = build_series(10)
    fw = compute_forward("600001", 8, dates, raw, adj, lim)
    assert fw["r1"] == 0.0 and fw["a_status"]["1"] == "complete"
    assert fw["r5"] is None and fw["a_status"]["5"] == "window_insufficient"
    assert fw["r10"] is None and fw["a_status"]["10"] == "window_insufficient"
    assert fw["b5"] is None and fw["b_status"]["5"] == "window_insufficient"
    assert fw["max_gain_observation_complete"] is False
    assert fw["observation_status"] == "window_insufficient"
    # 信号日位于最后一个交易日：次日无行情 → 窗口不足
    last = compute_forward("600001", 9, dates, raw, adj, lim)
    assert last["tradable"] is False and last["entry_status"] == "window_insufficient"
    assert all(last["b_status"][h] == "window_insufficient" for h in ("5", "10", "20"))
    assert last["b5"] is None


def test_suspended_and_missing_bars_are_marked_separately():
    dates, raw, adj, lim = build_series(30)
    # 持有期内第 i+4=6 日缺失
    raw_s = list(raw)
    adj_s = list(adj)
    raw_s[6] = None
    adj_s[6] = None
    fw_missing = compute_forward("600001", 2, dates, raw_s, adj_s, lim)
    assert fw_missing["r5"] is None and fw_missing["a_status"]["5"] == "missing_bar"
    assert fw_missing["b5"] is None and fw_missing["b_status"]["5"] == "missing_bar"
    assert fw_missing["observation_status"] == "missing_bar"
    assert fw_missing["max_gain_observation_complete"] is False
    # 明确停牌
    statuses = ["normal"] * 30
    statuses[6] = "suspended"
    fw_susp = compute_forward("600001", 2, dates, raw_s, adj_s, lim, trade_statuses=statuses)
    assert fw_susp["a_status"]["5"] == "suspended"
    assert fw_susp["b_status"]["5"] == "suspended"
    assert fw_susp["observation_status"] == "suspended"
    assert fw_susp["observation_bars"] < 20
    # 次日停牌 → 不可买入，状态独立
    raw_ent = list(raw)
    adj_ent = list(adj)
    raw_ent[3] = None
    adj_ent[3] = None
    statuses2 = ["normal"] * 30
    statuses2[3] = "suspended"
    fw_ent = compute_forward("600001", 2, dates, raw_ent, adj_ent, lim, trade_statuses=statuses2)
    assert fw_ent["tradable"] is False and fw_ent["entry_status"] == "suspended"
    assert fw_ent["b5"] is None and fw_ent["b_status"]["5"] == "suspended"
    # A 口径要求信号日到卖出日区间完整；次日停牌同样使该区间不完整，单独标记为 suspended 且不进入完整统计
    assert fw_ent["a_status"]["5"] == "suspended" and fw_ent["r5"] is None


def test_one_word_limit_next_day_not_tradable():
    dates, raw, adj, lim = build_series(30)
    # 次日一字：开=高=低=收=11，且为涨停（hit=1）
    raw = list(raw)
    adj = list(adj)
    lim = list(lim)
    raw[3] = (11.0, 11.0, 11.0, 11.0, 10.0, "previous_close_normal", 500000.0, 5_500_000.0, 1.0, 10.0)
    adj[3] = (11.0, 11.0, 11.0, 11.0)
    lim[3] = (1, 1, 1, 1, 11.0, 9.0, 10.0, 1, "test")
    fw = compute_forward("600001", 2, dates, raw, adj, lim)
    assert fw["tradable"] is False
    assert fw["entry_status"] == "one_word_limit"
    assert fw["b5"] is None and fw["b10"] is None and fw["b20"] is None
    assert fw["b_status"]["5"] == "one_word_limit"
    assert fw["a_status"]["5"] == "complete"


def test_max_gain_drawdown_observation_complete_flag_and_incomplete_exclusion():
    dates, raw, adj, lim = build_series(30)
    # 信号 i=2，20 日观察需要到 i+20=22；长度为 23 时完整
    dates_full, raw_full, adj_full, lim_full = build_series(23)
    fw_complete = compute_forward("600001", 2, dates_full, raw_full, adj_full, lim_full)
    assert fw_complete["max_gain_observation_complete"] is True
    assert fw_complete["max_gain"] is not None and fw_complete["max_drawdown"] is not None
    # 长度 22 时 i+20=22 超出窗口（仅 19 个未来交易日）→ 窗口不足，标记不完整但仍可看到已有区间数值
    dates_short, raw_short, adj_short, lim_short = build_series(22)
    fw_short = compute_forward("600001", 2, dates_short, raw_short, adj_short, lim_short)
    assert fw_short["max_gain_observation_complete"] is False
    assert fw_short["observation_status"] == "window_insufficient"
    assert fw_short["observation_bars"] == 19
    assert fw_short["max_gain"] is not None


def test_summarize_forward_only_counts_complete_samples():
    signals = [
        {"a_status": {"5": "complete", "10": "window_insufficient", "20": "suspended"},
         "b_status": {"5": "complete", "10": "window_insufficient", "20": "suspended"},
         "r5": 10.0, "r10": None, "r20": None, "b5": 5.0, "b10": None, "b20": None,
         "max_gain": 12.0, "max_drawdown": -3.0, "max_gain_observation_complete": True,
         "max_drawdown_observation_complete": True, "subsequent_limit_ups": 1,
         "subsequent_limit_ups_complete": True, "entry_status": "tradable"},
        {"a_status": {"5": "window_insufficient", "10": "window_insufficient", "20": "window_insufficient"},
         "b_status": {"5": "one_word_limit", "10": "one_word_limit", "20": "one_word_limit"},
         "r5": 99.0, "r10": 99.0, "r20": 99.0, "b5": 99.0, "b10": 99.0, "b20": 99.0,
         "max_gain": 99.0, "max_drawdown": 99.0, "max_gain_observation_complete": False,
         "max_drawdown_observation_complete": False, "subsequent_limit_ups": 9,
         "subsequent_limit_ups_complete": False, "entry_status": "one_word_limit"},
    ]
    out = summarize_forward(signals)
    assert out["a_stats"]["r5"]["n"] == 1 and out["a_stats"]["r5"]["avg"] == 10.0
    assert out["a_stats"]["r10"]["n"] == 0
    assert out["b_stats"]["b5"]["n"] == 1 and out["b_stats"]["b5"]["avg"] == 5.0
    assert out["a_stats"]["r5"]["excluded_incomplete"] == 1
    assert out["a_stats"]["max_gain"]["n"] == 1 and out["a_stats"]["max_gain"]["avg"] == 12.0
    assert out["a_stats"]["max_gain"]["incomplete_excluded"] == 1
    assert out["a_stats"]["subsequent_limit_ups"]["n"] == 1
    assert out["tradable_count"] == 1
    assert out["blocked"].get("一字涨停") == 1
    assert out["b_status_counts"]["5"]["one_word_limit"] == 1


def test_agg_stats_basic():
    assert agg_stats([])["n"] == 0
    st = agg_stats([1.0, -1.0, 3.0])
    assert st["n"] == 3 and st["avg"] == 1.0 and st["median"] == 1.0 and st["win_rate"] == 66.7
