# -*- coding: utf-8 -*-
"""审查修复回归测试：涨停规则/参考价/首板状态/输入校验/参数与窗口约束。"""
from __future__ import annotations

from backtest.forward import compute_forward
from config import SCREEN_DEFAULT, validate_forward_horizons
from strategies.limit_rules import (
    compute_limit_info_for_stock, compute_limit_prices_for_spec, parse_optional_bool,
    resolve_limit_rule, resolve_limit_rule_spec, trading_day_number_since_listing,
    validate_limit_rows,
)
from strategies.screening import (
    evaluate_conditions, find_asof_data_errors, limit_state, normalize_screen_params,
)
from tests.conftest import base_params, trading_dates


def _raw(day="2026-01-05", close=9.90, prev=10.0, src="previous_close_normal", is_st=0):
    return {
        "stock_code": "600001", "trade_date": day, "open": 9.9, "high": 9.95, "low": 9.8,
        "close": close, "prev_close": prev, "prev_close_source": src,
        "volume_shares": 1_000_000.0, "amount_yuan": 10_000_000.0,
        "turnover_rate_pct": 2.0, "pct_change_pct": -1.0, "is_st": is_st,
    }


def _stock(code="600001", board="主板", exchange="SH", list_date="2020-01-01", **kw):
    d = {"stock_code": code, "list_date": list_date, "is_st": 0, "board": board, "exchange": exchange}
    d.update(kw)
    return d


def _arrays(n=35, signal_i=32):
    dates = trading_dates(n)
    raw, adj, lim = [], [], []
    for _ in range(n):
        raw.append((5.0, 5.0, 4.8, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0))
        adj.append((5.0, 5.0, 4.8, 5.0))
        lim.append((0, 0, 0, 1, 5.5, 4.5, 10.0, 0, "test"))
    raw[signal_i] = (5.1, 5.5, 4.9, 5.5, 5.0, "previous_close_normal", 3_000_000.0, 16_000_000.0, 8.0, 10.0)
    adj[signal_i] = (5.1, 5.5, 4.9, 5.5)
    lim[signal_i] = (1, 1, 1, 1, 5.5, 4.5, 10.0, 1, "test")
    return dates, raw, adj, lim


def test_official_prev_close_recomputes_missing_bounds_and_sources():
    raw = _raw(prev=10.0, src="previous_close_normal", close=9.90)
    rows = compute_limit_info_for_stock(
        _stock(), [raw], ["2026-01-05"], "x",
        official_limit={"trade_date": "2026-01-05", "prev_close": 9.0},
    )
    r = rows[0]
    assert r["prev_close"] == 9.0 and r["prev_close_source"] == "official_limit_pool"
    assert r["limit_up_price"] == 9.90 and r["limit_down_price"] == 8.10
    assert r["limit_up_source"] == "rule:official_limit_pool"
    assert r["limit_down_source"] == "rule:official_limit_pool"
    assert r["closed_at_limit"] == 1 and r["hit_limit_up"] == 1
    # 官方仅给单侧价格：另一侧必须基于最终参考价推导，不得留用旧基准
    rows2 = compute_limit_info_for_stock(
        _stock(), [raw], ["2026-01-05"], "x",
        official_limit={"trade_date": "2026-01-05", "prev_close": 9.0, "limit_up_price": 9.90},
    )
    r2 = rows2[0]
    assert r2["limit_up_source"] == "official_limit_pool"
    assert r2["limit_down_price"] == 8.10 and r2["limit_down_source"] == "rule:official_limit_pool"


def test_rule_selection_board_trade_date_and_old_ipo_asymmetry():
    # 非沪深主板显式拒绝
    for code, board in (("300001", "创业板"), ("688001", "科创板"), ("830001", "北交所")):
        spec = resolve_limit_rule_spec("2026-01-05", "2020-01-01", 0, 100, board=board, code=code)
        assert spec["rule"] == "unsupported_board" and spec["supported"] is False
        assert spec["up_pct"] is None and spec["down_pct"] is None
    # 代码与交易所不匹配
    spec_bad = resolve_limit_rule_spec("2026-01-05", "2020-01-01", 0, 100, board="主板", exchange="SZ", code="600001")
    assert spec_bad["rule"] == "unsupported_board"
    # 老规则首日非对称 44% / 36%，参考价类型独立声明
    spec_old = resolve_limit_rule_spec("2020-01-01", "2020-01-01", 0, 1, board="主板", exchange="SH", code="600001")
    assert spec_old["rule"] == "ipo_first_day_44pct_cap"
    assert spec_old["up_pct"] == 44.0 and spec_old["down_pct"] == 36.0
    assert spec_old["reference_type"] == "issue_price"
    up, down = compute_limit_prices_for_spec(10.0, spec_old["up_pct"], spec_old["down_pct"])
    assert up == 14.40 and down == 6.40
    # 低价股分位 ROUND_HALF_UP：1.05 * 1.10 = 1.155 -> 1.16（非银行家舍入 1.15）
    assert compute_limit_prices_for_spec(1.05, 10.0, 10.0)[0] == 1.16
    # 注册制后上市前 5 日无涨跌幅，第 6 日起 10%
    cal = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-08", "2024-01-09"]
    spec3 = resolve_limit_rule_spec("2024-01-04", "2024-01-02", 0, 3, board="主板", code="600001")
    assert spec3["rule"] == "ipo_no_limit_first_5d" and spec3["state"] == "not_applicable"
    spec6 = resolve_limit_rule_spec("2024-01-09", "2024-01-02", 0, 6, board="主板", code="600001")
    assert spec6["rule"] == "main_board_10pct" and spec6["up_pct"] == 10.0
    assert resolve_limit_rule("2024-01-09", "2024-01-02", 0, 6, board="主板", code="600001") == (10.0, "main_board_10pct")


def test_historical_st_parsing_and_snapshot_not_used_for_past():
    assert parse_optional_bool("0") == 0 and parse_optional_bool("false") == 0
    assert parse_optional_bool("1") == 1 and parse_optional_bool(True) == 1
    assert parse_optional_bool("maybe") is None
    # 当前快照 ST=1，但历史当日明确非 ST → 必须按 10%
    raw = _raw(prev=10.0, close=11.0, is_st=0)
    rows = compute_limit_info_for_stock(
        _stock(is_st=1, snapshot_date="2026-12-16"), [raw], ["2026-01-05"], "x")
    assert rows[0]["limit_rule"] == "main_board_10pct" and rows[0]["limit_up_price"] == 11.0
    # 字符串 "0" 不得被解析为 True
    raw_s = _raw(prev=10.0, close=11.0, is_st="0")
    rows_s = compute_limit_info_for_stock(_stock(is_st=0), [raw_s], ["2026-01-05"], "x")
    assert rows_s[0]["limit_pct"] == 10.0
    # 历史 is_st 缺失且快照日期不等于当日 → 规则未知，不猜 10%/5%
    raw_none = _raw(prev=10.0, close=11.0, is_st=None)
    rows_none = compute_limit_info_for_stock(
        _stock(is_st=0, snapshot_date="2026-12-16"), [raw_none], ["2026-01-05"], "x")
    r = rows_none[0]
    assert r["limit_status"] == "unknown" and r["limit_rule"] == "unknown_st_state"
    assert r["limit_up_price"] is None and r["closed_at_limit"] is None and r["hit_limit_up"] is None
    # 昨收来源不可信且没有官方涨停价：不得产出确定的涨停判定
    raw_untrusted = _raw(prev=10.0, src="unknown_guess", close=11.0, is_st=0)
    r_u = compute_limit_info_for_stock(_stock(), [raw_untrusted], ["2026-01-05"], "x")[0]
    assert r_u["limit_up_price"] is None and r_u["closed_at_limit"] is None
    assert r_u["hit_limit_up"] is None and r_u["limit_rule"] == "reference_unverified"


def test_price_boundary_conflict_and_verified_pool_validation():
    results = {}
    for close in (10.99, 11.00, 11.01):
        rows = compute_limit_info_for_stock(_stock(), [_raw(prev=10.0, close=close, is_st=0)],
                                            ["2026-01-05"], "x")
        results[close] = rows[0]
    assert results[10.99]["closed_at_limit"] == 0 and results[10.99]["price_conflict"] == 0
    assert results[11.00]["closed_at_limit"] == 1 and results[11.00]["price_conflict"] == 0
    conflict = results[11.01]
    assert conflict["closed_at_limit"] is None and conflict["hit_limit_up"] is None
    assert conflict["price_conflict"] == 1 and conflict["limit_status"] == "price_conflict"
    # 股池已校验也不能跳过价格口径校验
    raw = [{"stock_code": "600001", "trade_date": "2026-01-05", "close": 11.01}]
    bad_verified = [{"stock_code": "600001", "trade_date": "2026-01-05", "limit_up_price": 11.0,
                     "computed_is_limit_up": 1, "is_limit_up": 1, "pool_verified": 1,
                     "closed_at_limit": 1, "hit_limit_up": 1, "sealed_limit_up": 1}]
    issues = validate_limit_rows(raw, bad_verified)
    assert any("价格冲突" in x for x in issues)
    # 重复键必须被发现
    good = [{"stock_code": "600001", "trade_date": "2026-01-05", "limit_up_price": 11.0,
             "computed_is_limit_up": 1, "is_limit_up": 1, "pool_verified": 0, "sealed_limit_up": None,
             "closed_at_limit": 1, "hit_limit_up": 1}]
    dup_issues = validate_limit_rows([{"stock_code": "600001", "trade_date": "2026-01-05", "close": 11.0}],
                                     good + good)
    assert any("重复键" in x for x in dup_issues)
    # 未校验/完整未入池/完整入池三种股池状态
    unverified = dict(good[0], pool_verified=0, is_limit_up=1, sealed_limit_up=None)
    assert validate_limit_rows([{"stock_code": "600001", "trade_date": "2026-01-05", "close": 11.0}], [unverified]) == []
    out_pool = dict(good[0], pool_verified=1, is_limit_up=0, sealed_limit_up=0)
    assert validate_limit_rows([{"stock_code": "600001", "trade_date": "2026-01-05", "close": 11.0}], [out_pool]) == []
    in_pool = dict(good[0], pool_verified=1, is_limit_up=1, sealed_limit_up=1)
    assert validate_limit_rows([{"stock_code": "600001", "trade_date": "2026-01-05", "close": 11.0}], [in_pool]) == []


def test_calendar_must_cover_listing_start():
    assert trading_day_number_since_listing("2026-01-05", "2020-01-01", ["2026-01-05", "2026-01-06"]) is None
    assert trading_day_number_since_listing("2026-01-05", "2020-01-01", ["2026-01-05", "2026-01-05"]) is None
    assert trading_day_number_since_listing("2026-01-05", "2020-01-01", ["2026-01-06", "2026-01-05"]) is None
    assert trading_day_number_since_listing("2026-01-05", "2020-01-01", ["2020-01-01", "2026-01-05"]) == 2
    # 已上市多年 + 日历只从回测窗口开始：不判为上市首日/IPO 无涨跌幅
    raw = _raw(prev=10.0, close=11.0, is_st=0)
    rows = compute_limit_info_for_stock(_stock(list_date="2020-01-01"), [raw], ["2026-01-05"], "x")
    assert rows[0]["limit_rule"] == "main_board_10pct" and rows[0]["closed_at_limit"] == 1


def test_evaluate_conditions_invalid_inputs_no_exception():
    p = normalize_screen_params(SCREEN_DEFAULT)
    dates, raw, adj, lim = _arrays(35, 32)
    # 当日 close=None：结构化失败，不抛异常
    raw_bad = list(raw)
    raw_bad[32] = (5.1, 5.5, 4.9, None, 5.0, "previous_close_normal", 3_000_000.0, 16_000_000.0, 8.0, 10.0)
    ev = evaluate_conditions("600001", 32, dates, raw_bad, adj, lim, p, "测试", [])
    assert ev is not None and ev["eligible"] is False
    assert ev["evaluation_error"] and "收盘价" in ev["evaluation_error"]
    assert ev["fail_count"] == 6
    # 前复权数组过短：不得 IndexError
    ev_short = evaluate_conditions("600001", 32, dates, raw, adj[:5], lim, p, "测试", [])
    assert ev_short is not None and ev_short["checks"]["range"] is False
    # 关闭跳空过滤且昨高缺失：不因跳空项报错
    raw_gap = list(raw)
    raw_gap[31] = (5.0, None, 4.8, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0)
    ev_off = evaluate_conditions("600001", 32, dates, raw_gap, adj, lim,
                                 normalize_screen_params(base_params(require_no_gap=0)), "测试", [])
    assert ev_off["checks"]["gap"] is True and "未启用" in [c for c in ev_off["conditions"] if c["key"] == "gap"][0]["text"]
    ev_on = evaluate_conditions("600001", 32, dates, raw_gap, adj, lim, p, "测试", [])
    assert ev_on["checks"]["gap"] is False and ev_on["eligible"] is False


def test_first_board_29_history_days_and_no_limit_state():
    p = normalize_screen_params(SCREEN_DEFAULT)
    dates, raw, adj, lim = _arrays(30, 29)
    # 29 个历史交易日（含当日共 30 日）：首板可判定，但 30 日振幅/均换手历史不足
    ev = evaluate_conditions("600001", 29, dates, raw, adj, lim, p, "测试", [])
    assert ev["first_board_known"] is True and ev["checks"]["first_board"] is True
    assert ev["checks"]["range"] is False and ev["checks"]["turnover"] is False
    assert ev["metrics"]["limit_count"] == 1 and ev["eligible"] is False
    # 已确认无涨跌幅限制的历史日视为已知“不适用”，不阻断首板
    dates, raw, adj, lim = _arrays(35, 32)
    lim[20] = (None, None, None, 1, None, None, None, None, "test", "ipo_no_limit_first_5d")
    ev2 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev2["first_board_known"] is True and ev2["checks"]["first_board"] is True
    assert dates[20] in ev2["metrics"]["not_applicable_limit_days"]
    # 真未知历史日（规则非无限制但 hit 为 None）仍阻断首板
    lim[20] = (None, None, None, 1, 5.5, 4.5, 10.0, 0, "test", "main_board_10pct")
    ev3 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev3["first_board_known"] is False and dates[20] in ev3["unknown_limit_days"]
    # 当日未知：对外字段保留 None，不混同为未涨停
    lim[32] = (None, None, None, 1, 5.5, 4.5, 10.0, 0, "test", "main_board_10pct")
    ev4 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev4["hit_limit_up"] is None and ev4["is_limit_up"] is None
    assert ev4["limit_state"] == "unknown" and ev4["eligible"] is False
    # 当日无涨跌幅限制：已知不适用，不是未知
    lim[32] = (None, None, None, 1, None, None, None, None, "test", "ipo_no_limit_first_5d")
    ev5 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev5["limit_state"] == "not_applicable" and ev5["hit_limit_up"] is False and ev5["eligible"] is False
    # 非法状态值不得被当作已知
    dates, raw, adj, lim = _arrays(35, 32)
    lim[20] = (9, 0, 0, 1, 5.5, 4.5, 10.0, 0, "test")
    ev6 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev6["first_board_known"] is False and ev6["checks"]["first_board"] is False


def test_asof_errors_rule_specific_window_and_params_validation():
    dates = trading_dates(40)
    raw = [(5.0, 5.1, 4.9, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0) for _ in range(40)]
    adj = [(5.0, 5.1, 4.9, 5.0) for _ in range(40)]
    # 信号日的前复权/换手不参与硬筛，缺失不应阻断 data 条件
    raw_no_turn = list(raw)
    raw_no_turn[31] = (5.0, 5.1, 4.9, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, None, 0.0)
    adj_today_missing = list(adj)
    adj_today_missing[31] = None
    assert find_asof_data_errors(raw_no_turn, adj_today_missing, 31, 30,
                                 dates=dates, friction_days=30, first_board_days=30) == []
    # 前置窗口缺失仍阻断
    raw_prev_missing = list(raw)
    raw_prev_missing[10] = None
    errs = find_asof_data_errors(raw_prev_missing, adj, 31, 30, dates=dates, friction_days=30, first_board_days=30)
    assert errs and "缺少" in " ".join(errs)
    adj_prev_missing = list(adj)
    adj_prev_missing[10] = None
    errs2 = find_asof_data_errors(raw, adj_prev_missing, 31, 30, dates=dates, friction_days=30, first_board_days=30)
    assert errs2 and "前复权" in " ".join(errs2)

    # 参数严格校验与基准模式
    p0 = normalize_screen_params(SCREEN_DEFAULT)
    assert p0["friction_days"] == 30 and p0["max_range"] == 1.25
    assert normalize_screen_params(SCREEN_DEFAULT, mode="baseline") == p0
    import pytest
    with pytest.raises(ValueError):
        normalize_screen_params(base_params(unknown_key=1))
    with pytest.raises(ValueError):
        normalize_screen_params(base_params(friction_days=30.5))
    with pytest.raises(ValueError):
        normalize_screen_params(base_params(require_no_gap="maybe"))
    with pytest.raises(ValueError):
        normalize_screen_params(base_params(max_range=9.0))
    with pytest.raises(ValueError):
        normalize_screen_params(base_params(max_range=2.0), mode="baseline")
    assert normalize_screen_params(base_params(max_range=2.0))["max_range"] == 2.0
    validate_forward_horizons()


def test_future_data_changes_do_not_affect_signal_day():
    p = normalize_screen_params(SCREEN_DEFAULT)
    dates, raw, adj, lim = _arrays(35, 32)
    ev1 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    raw2, adj2, lim2 = list(raw), list(adj), list(lim)
    # 任意修改信号日之后的数据（未来价格/涨停状态），同一信号日结果与研究指标不得变化
    for j in range(33, 35):
        raw2[j] = (5.0, 99.0, 0.1, 88.0, 5.0, "previous_close_normal", 1.0, 1.0, 9.0, 9.0)
        adj2[j] = (5.0, 99.0, 0.1, 88.0)
        lim2[j] = (1, 1, 1, 1, 88.0, 0.1, 10.0, 1, "test")
    ev2 = evaluate_conditions("600001", 32, dates, raw2, adj2, lim2, p, "测试", [])
    assert ev1["eligible"] == ev2["eligible"] and ev1["checks"] == ev2["checks"]
    for k in ("lr_slope_30", "lr_slope_30_pct", "close_std_30", "close_std_30_pct",
              "avg_volume_30", "avg_amount_30", "vol_ratio_30", "amount_ratio_30"):
        assert ev1["metrics"][k] == ev2["metrics"][k]


def test_forward_next_day_no_limit_state_is_known():
    dates, raw, adj, lim = _arrays(30, 2)
    # lim[3] = 明确无涨跌幅限制（hit=None + no-limit rule）：已知不是涨停，B 口径可交易
    lim[3] = (None, None, None, 1, None, None, None, None, "test", "ipo_no_limit_first_5d")
    fw = compute_forward("600001", 2, dates, raw, adj, lim)
    assert fw["entry_status"] == "tradable" and fw["tradable"] is True
    # 未知状态仍阻断
    lim[3] = (None, None, None, 1, 5.5, 4.5, 10.0, 0, "test", "main_board_10pct")
    fw2 = compute_forward("600001", 2, dates, raw, adj, lim)
    assert fw2["entry_status"] == "limit_status_unknown" and fw2["tradable"] is False
