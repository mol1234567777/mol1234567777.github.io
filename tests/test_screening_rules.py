# -*- coding: utf-8 -*-
"""隔离测试筛选规则：30 日窗口、首板计数、未来数据污染、as-of 数据质量。"""
from __future__ import annotations

from config import SCREEN_DEFAULT
from strategies.screening import (
    ADJ_HIGH, ADJ_LOW, ADJ_CLOSE, ADJ_OPEN, LIM_CLOSED, LIM_HIT, LIM_SEALED,
    LIM_VERIFIED, LIM_UP_PRICE, LIM_PCT, LIM_SOURCE, evaluate_conditions,
    find_asof_data_errors, normalize_screen_params,
)
from tests.conftest import base_params, trading_dates


def make_arrays(n: int = 35, signal_i: int = 32, prior_high: float = 5.0, prior_low: float = 4.8):
    dates = trading_dates(n)
    raw = []
    adj = []
    lim = []
    for i in range(n):
        raw.append((5.0, prior_high, prior_low, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0))
        adj.append((5.0, prior_high, prior_low, 5.0))
        lim.append((0, 0, 0, 1, 5.5, 4.5, 10.0, 0, "test"))
    # signal day
    raw[signal_i] = (5.1, 5.5, prior_low, 5.5, 5.0, "previous_close_normal", 3_000_000.0, 16_000_000.0, 8.0, 10.0)
    adj[signal_i] = (5.1, 5.5, prior_low, 5.5)
    lim[signal_i] = (1, 1, 1, 1, 5.5, 4.5, 10.0, 1, "test")
    return dates, raw, adj, lim


def test_window_excludes_signal_day_and_uses_prior_30_days():
    dates, raw, adj, lim = make_arrays(n=35, signal_i=32)
    # 信号日当天冲高到 99 不应影响前 30 日（i-30..i-1）计算的振幅比
    adj[32] = (5.1, 99.0, 0.01, 5.5)
    ev = evaluate_conditions("600001", 32, dates, raw, adj, lim, normalize_screen_params(SCREEN_DEFAULT),
                             "测试", [])
    assert ev is not None
    assert abs(ev["metrics"]["h30"] - 5.0) < 1e-9
    assert abs(ev["metrics"]["l30"] - 4.8) < 1e-9
    assert abs(ev["metrics"]["r30"] - 5.0 / 4.8) < 1e-4
    assert ev["eligible"] is True
    assert ev["metrics"]["limit_count"] == 1
    # 信号日换手率 8% 不应被计入前 30 日均换手（应为 2%）
    assert abs(ev["metrics"]["avg_turnover"] - 2.0) < 1e-9


def test_insufficient_history_before_30_days():
    dates, raw, adj, lim = make_arrays(n=35, signal_i=32)
    ev29 = evaluate_conditions("600001", 29, dates, raw, adj, lim, normalize_screen_params(SCREEN_DEFAULT),
                               "测试", [])
    assert ev29["checks"]["range"] is False
    assert ev29["checks"]["first_board"] is False
    assert ev29["eligible"] is False
    # 第 30 个前置交易日可用
    ev30 = evaluate_conditions("600001", 30, dates, raw, adj, lim, normalize_screen_params(SCREEN_DEFAULT),
                               "测试", [])
    assert ev30["checks"]["range"] is True


def test_first_board_counts_prior_30_days_and_today_only():
    dates, raw, adj, lim = make_arrays(n=35, signal_i=32)
    p = normalize_screen_params(SCREEN_DEFAULT)
    # 30 日窗口是 i-29..i 共 30 个交易日；i-30=2 不在窗口内
    lim[2] = (1, 1, 1, 1, 5.5, 4.5, 10.0, 1, "test")
    ev_outside = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev_outside["metrics"]["limit_count"] == 1
    assert ev_outside["eligible"] is True
    # i-29=3 在窗口内，累计 2 次涨停 → 非首板
    lim[3] = (1, 1, 1, 1, 5.5, 4.5, 10.0, 1, "test")
    ev_inside = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev_inside["metrics"]["limit_count"] == 2
    assert ev_inside["checks"]["first_board"] is False
    assert ev_inside["eligible"] is False


def test_gap_turnover_price_and_data_conditions():
    dates, raw, adj, lim = make_arrays(n=35, signal_i=32)
    p = normalize_screen_params(SCREEN_DEFAULT)
    # 向上跳空：今低 5.1 > 昨高 5.0
    raw[32] = (5.2, 5.5, 5.1, 5.5, 5.0, "previous_close_normal", 3_000_000.0, 16_000_000.0, 8.0, 10.0)
    ev = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev["checks"]["gap"] is False
    ev_ignore = evaluate_conditions("600001", 32, dates, raw, adj, lim,
                                    normalize_screen_params(base_params(require_no_gap=0)), "测试", [])
    assert ev_ignore["checks"]["gap"] is True
    # 换手率窗口中缺失 → 换手条件失败
    raw[10] = (5.0, 5.0, 4.8, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, None, 0.0)
    ev_t = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev_t["checks"]["turnover"] is False
    # as-of 数据质量错误 → data 条件失败，除非显式不排除
    ev_data = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", ["窗口内缺少 1 个交易日"])
    assert ev_data["checks"]["data"] is False
    ev_no_exclude = evaluate_conditions("600001", 32, dates, raw, adj, lim,
                                        normalize_screen_params(base_params(exclude_errors=0)), "测试", ["异常"])
    assert ev_no_exclude["checks"]["data"] is True


def test_asof_data_errors_ignore_future_dates_and_distinguish_suspension():
    dates = trading_dates(40)
    raw = [(5.0, 5.1, 4.9, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0) for _ in range(40)]
    adj = [(5.0, 5.1, 4.9, 5.0) for _ in range(40)]
    # 未来日期（>31）缺失：不应影响 i=31 的历史评估
    for j in range(34, 40):
        raw[j] = None
        adj[j] = None
    errs_hist = find_asof_data_errors(raw, adj, 31, need_hist=30, dates=dates)
    assert errs_hist == []
    # 同一份数据在 i=36 评估时必须报告 34..36 缺失
    errs_later = find_asof_data_errors(raw, adj, 36, need_hist=30, dates=dates)
    assert errs_later and "缺少" in " ".join(errs_later)
    # 缺失日明确停牌 → 与普通缺失分别标记
    raw2 = list(raw[:33]) + [None] * 7
    adj2 = list(adj[:33]) + [None] * 7
    statuses = ["missing"] * 40
    statuses[34] = "suspended"
    errs_susp = find_asof_data_errors(raw2, adj2, 36, need_hist=30, trade_statuses=statuses, dates=dates)
    text = " ".join(errs_susp)
    assert "停牌" in text and "缺少" in text
    # 只有停牌时不应出现“缺少”
    raw3 = [(5.0, 5.1, 4.9, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0) for _ in range(40)]
    adj3 = [(5.0, 5.1, 4.9, 5.0) for _ in range(40)]
    raw3[34] = None
    adj3[34] = None
    errs_only_susp = find_asof_data_errors(raw3, adj3, 36, need_hist=30, trade_statuses=statuses, dates=dates)
    assert any("停牌" in m for m in errs_only_susp)
    assert not any("缺少" in m for m in errs_only_susp)
