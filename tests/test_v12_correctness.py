# -*- coding: utf-8 -*-
"""V1.2 强制数据正确性修复测试。

覆盖任务书五项不可简化要求：
1. 首板判断遇到未知历史涨停状态时不得直接认定为未涨停；
2. 前瞻收益必须分别验证 5、10、20 日数据完整性；
3. 历史 ST 状态不允许将当前状态直接冒充历史状态；
4. 单只股票行情异常不得导致整个筛选任务崩溃；
5. 次日涨停状态未知时，不得直接认定 B 口径可交易。
"""
from __future__ import annotations

import sqlite3

from backtest.forward import compute_forward
from backtest.replay import summarize_forward
from config import make_settings
from database.db import init_db
from database.status_history import refresh_stock_status_history
from services.research import ResearchData
from strategies.screening import evaluate_conditions, normalize_screen_params
from tests.conftest import base_params, seed_run, seed_stock, trading_dates
from utils import now_iso
from config import SCREEN_DEFAULT


def _make_arrays(n: int = 35, signal_i: int = 32):
    dates = trading_dates(n)
    raw, adj, lim = [], [], []
    for _ in range(n):
        raw.append((5.0, 5.0, 4.8, 5.0, 5.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0))
        adj.append((5.0, 5.0, 4.8, 5.0))
        lim.append((0, 0, 0, 1, 5.5, 4.5, 10.0, 0, "test"))
    raw[signal_i] = (5.1, 5.5, 4.8, 5.5, 5.0, "previous_close_normal", 3_000_000.0, 16_000_000.0, 8.0, 10.0)
    adj[signal_i] = (5.1, 5.5, 4.8, 5.5)
    lim[signal_i] = (1, 1, 1, 1, 5.5, 4.5, 10.0, 1, "test")
    return dates, raw, adj, lim


def _build_series(n: int = 30):
    dates = trading_dates(n)
    raw, adj, lim = [], [], []
    for _ in range(n):
        raw.append((10.0, 10.1, 9.9, 10.0, 10.0, "previous_close_normal", 1_000_000.0, 5_000_000.0, 2.0, 0.0))
        adj.append((10.0, 10.1, 9.9, 10.0))
        lim.append((0, 0, 1, 1, 11.0, 9.0, 10.0, 0, "test"))
    return dates, raw, adj, lim


# ---------------------------------------------------------------- 1. 首板未知状态
def test_first_board_unknown_historical_limit_state_not_treated_as_no_limit():
    p = normalize_screen_params(SCREEN_DEFAULT)
    # 历史窗口内某日涨停信息整行缺失 → 状态未知，不得当作“未涨停”
    dates, raw, adj, lim = _make_arrays(35, 32)
    lim[20] = None
    ev = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev is not None
    assert ev["checks"]["first_board"] is False
    assert ev["first_board_known"] is False
    assert ev["eligible"] is False
    assert dates[20] in ev["unknown_limit_days"]
    assert ev["metrics"]["limit_count"] is None
    cond = [c for c in ev["conditions"] if c["key"] == "first_board"][0]
    assert cond["unknown"] is True and cond["passed"] is False
    assert "未知" in cond["text"]

    # 历史日 hit_limit_up 为 NULL（例如除权待定无法判定）同样是未知，不是 0
    dates, raw, adj, lim = _make_arrays(35, 32)
    lim[21] = (None, 0, 0, 1, 5.5, 4.5, 10.0, 0, "test")
    ev2 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev2["checks"]["first_board"] is False and ev2["first_board_known"] is False
    assert dates[21] in ev2["unknown_limit_days"]
    assert ev2["metrics"]["limit_count"] is None
    assert ev2["eligible"] is False

    # 当日涨停状态未知（hit 为 NULL）也不能认定首板
    dates, raw, adj, lim = _make_arrays(35, 32)
    lim[32] = (None, 0, 0, 1, 5.5, 4.5, 10.0, 1, "test")
    ev3 = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev3["checks"]["first_board"] is False and ev3["first_board_known"] is False
    assert "当日涨停状态未知" in [c for c in ev3["conditions"] if c["key"] == "first_board"][0]["text"]
    assert ev3["unknown_limit_days"] == []
    assert ev3["eligible"] is False

    # 状态完整时正常确认首板
    dates, raw, adj, lim = _make_arrays(35, 32)
    ev_ok = evaluate_conditions("600001", 32, dates, raw, adj, lim, p, "测试", [])
    assert ev_ok["first_board_known"] is True and ev_ok["checks"]["first_board"] is True
    assert ev_ok["metrics"]["limit_count"] == 1
    assert [c for c in ev_ok["conditions"] if c["key"] == "first_board"][0]["unknown"] is False


# ---------------------------------------------------------------- 5. 次日涨停状态未知
def test_next_day_limit_status_unknown_blocks_b_tradability():
    # 次日涨停信息整行缺失
    dates, raw, adj, lim = _build_series(30)
    lim_a = list(lim)
    lim_a[3] = None
    fw = compute_forward("600001", 2, dates, raw, adj, lim_a)
    assert fw["tradable"] is False
    assert fw["entry_status"] == "limit_status_unknown"
    assert "涨停状态未知" in fw["entry_note"]
    assert fw["b5"] is None and fw["b10"] is None and fw["b20"] is None
    for h in ("5", "10", "20"):
        assert fw["b_status"][h] == "limit_status_unknown"
    # A 口径不依赖次日涨停状态，仍独立计算
    assert fw["a_status"]["5"] == "complete" and fw["r5"] is not None
    summary = summarize_forward([fw])
    assert summary["b_status_counts"]["5"]["limit_status_unknown"] == 1
    assert summary["b_stats"]["b5"]["n"] == 0
    assert summary["blocked"].get("次日涨停状态未知") == 1

    # 次日 hit_limit_up 为 NULL，即使行情平坦也不能认定可交易/一字板
    lim_b = list(lim)
    lim_b[3] = (None, 0, 1, 1, 11.0, 9.0, 10.0, 0, "test")
    raw_b = list(raw)
    adj_b = list(adj)
    raw_b[3] = (11.0, 11.0, 11.0, 11.0, 10.0, "previous_close_normal", 500000.0, 5_500_000.0, 1.0, 10.0)
    adj_b[3] = (11.0, 11.0, 11.0, 11.0)
    fw2 = compute_forward("600001", 2, dates, raw_b, adj_b, lim_b)
    assert fw2["tradable"] is False
    assert fw2["entry_status"] == "limit_status_unknown"
    assert fw2["b5"] is None and fw2["b_status"]["5"] == "limit_status_unknown"


# ---------------------------------------------------------------- 2. 5/10/20 分别验证完整性
def test_forward_horizons_validate_completeness_independently():
    # 持有区间内 i+8=10 缺失：5 日完整，10/20 日缺失
    dates, raw, adj, lim = _build_series(30)
    raw_m = list(raw)
    adj_m = list(adj)
    raw_m[10] = None
    adj_m[10] = None
    fw = compute_forward("600001", 2, dates, raw_m, adj_m, lim)
    assert fw["a_status"]["5"] == "complete" and fw["r5"] is not None
    assert fw["a_status"]["10"] == "missing_bar" and fw["r10"] is None
    assert fw["a_status"]["20"] == "missing_bar" and fw["r20"] is None
    assert fw["b_status"]["5"] == "complete" and fw["b5"] is not None
    assert fw["b_status"]["10"] == "missing_bar" and fw["b10"] is None
    assert fw["b_status"]["20"] == "missing_bar" and fw["b20"] is None
    sm = summarize_forward([fw])
    assert sm["a_stats"]["r5"]["n"] == 1 and sm["a_stats"]["r10"]["n"] == 0 and sm["a_stats"]["r20"]["n"] == 0
    assert sm["b_stats"]["b5"]["n"] == 1 and sm["b_stats"]["b10"]["n"] == 0 and sm["b_stats"]["b20"]["n"] == 0

    # 行数只够 10 日：5/10 完整，20 窗口不足，三者状态互不混淆
    dates2, raw2, adj2, lim2 = _build_series(16)
    fw2 = compute_forward("600001", 2, dates2, raw2, adj2, lim2)
    assert fw2["a_status"]["5"] == "complete" and fw2["a_status"]["10"] == "complete"
    assert fw2["a_status"]["20"] == "window_insufficient" and fw2["r20"] is None
    assert fw2["b_status"]["5"] == "complete" and fw2["b_status"]["10"] == "complete"
    assert fw2["b_status"]["20"] == "window_insufficient" and fw2["b20"] is None
    assert fw2["max_gain_observation_complete"] is False
    assert fw2["observation_status"] == "window_insufficient"


# ---------------------------------------------------------------- 3. 严格历史 ST
def test_status_history_strict_historical_st_never_uses_current_snapshot_for_past(tmp_path):
    days = ["2026-01-05", "2026-01-06", "2026-01-07"]
    conn = init_db(tmp_path / "st.db")
    try:
        for d in days:
            conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))

        def add_basic(code, name, is_st):
            conn.execute(
                "INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, "
                "is_delisting, in_universe, exclude_reason, industry, source, snapshot_date, updated_at) "
                "VALUES (?, ?, ?, '主板', '2020-01-01', ?, 0, ?, NULL, '测试', 'test', '2026-01-07', ?)",
                (code, name, "SH" if code.startswith("6") else "SZ", is_st, 0 if is_st else 1, now_iso()),
            )

        # 600001：当前为 ST；历史两天没有任何数据源证据 → 必须未知 NULL，不入池
        add_basic("600001", "ST当前", 1)
        # 600002：当前正常；day1 官方涨停池名称为 ST历史，day2 为正常历史名
        add_basic("600002", "正常现名", 0)
        conn.execute("INSERT OR REPLACE INTO limit_up_pool (trade_date, stock_code, name, source, fetched_at) "
                     "VALUES (?, '600002', 'ST历史', 'ths', ?)", (days[0], now_iso()))
        conn.execute("INSERT OR REPLACE INTO limit_up_pool (trade_date, stock_code, name, source, fetched_at) "
                     "VALUES (?, '600002', '正常历史名', 'ths', ?)", (days[1], now_iso()))
        # 600003：当前正常；历史 ST 来自 stock_trade_status / stock_daily 字段
        add_basic("600003", "数据源ST", 0)
        conn.execute("INSERT OR REPLACE INTO stock_trade_status (stock_code, trade_date, is_trading, is_st, source) "
                     "VALUES ('600003', ?, 1, 1, 'test')", (days[0],))
        conn.execute("INSERT OR REPLACE INTO stock_trade_status (stock_code, trade_date, is_trading, is_st, source) "
                     "VALUES ('600003', ?, 1, 0, 'test')", (days[1],))
        conn.execute(
            "INSERT OR REPLACE INTO stock_daily (stock_code, trade_date, open, high, low, close, prev_close, "
            "prev_close_source, volume_shares, amount_yuan, amplitude_pct, pct_change_pct, change_amount, "
            "turnover_rate_pct, is_st, is_trading, source, collected_at) "
            "VALUES ('600003', ?, 5.0, 5.1, 4.9, 5.0, 5.0, 'previous_close_normal', 1000, 5000, 4.0, 0.0, 0.0, 2.0, "
            "1, 1, 'test', ?)", (days[1], now_iso()),
        )
        conn.commit()
        refresh_stock_status_history(conn, dates=days)
        conn.commit()

        rows = {(r["stock_code"], r["trade_date"]): dict(r) for r in conn.execute(
            "SELECT * FROM stock_status_history WHERE trade_date BETWEEN ? AND ?", (days[0], days[-1]))}

        # 600001：历史非快照日必须 NULL 未知 + 保守不入池；仅快照当日可用当前状态
        h1 = rows[("600001", days[0])]
        assert h1["is_st"] is None and h1["in_universe"] == 0
        assert "st:unknown" in h1["status_source"]
        h2 = rows[("600001", days[1])]
        assert h2["is_st"] is None and h2["in_universe"] == 0
        today = rows[("600001", days[2])]
        assert today["is_st"] == 1 and today["in_universe"] == 0
        assert "st:stock_basic_snapshot_current" in today["status_source"]

        # 600002：官方涨停池当日名称可确认历史 ST / 非 ST，且历史名称来自涨停池
        p1 = rows[("600002", days[0])]
        assert p1["stock_name"] == "ST历史" and p1["name_source"] == "limit_up_pool"
        assert p1["is_st"] == 1 and p1["in_universe"] == 0
        assert "st:pool_name_prefix" in p1["status_source"]
        p2 = rows[("600002", days[1])]
        assert p2["stock_name"] == "正常历史名" and p2["is_st"] == 0 and p2["in_universe"] == 1
        # day3 无涨停池名称但当日为快照日 → 可用当前快照 0
        p3 = rows[("600002", days[2])]
        assert p3["is_st"] == 0 and p3["in_universe"] == 1
        assert "st:stock_basic_snapshot_current" in p3["status_source"]

        # 600003：数据源字段优先于当前快照；stock_daily.st_is 优先于 stock_trade_status.is_st
        d1 = rows[("600003", days[0])]
        assert d1["is_st"] == 1 and d1["in_universe"] == 0
        assert "st:stock_trade_status" in d1["status_source"]
        d2 = rows[("600003", days[1])]
        assert d2["is_st"] == 1 and d2["in_universe"] == 0
        assert "st:stock_daily" in d2["status_source"]
    finally:
        conn.close()


def test_research_screen_excludes_stock_with_unknown_historical_st(tmp_path):
    dates = trading_dates(55)
    conn = init_db(tmp_path / "database.db")
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))
    seed_run(conn, dates)
    seed_stock(conn, "600001", "状态未知股", dates, signal_idx=30)
    # 信号日历史 ST 状态未知（NULL）且保守不入池；即使当前快照正常，也不得入池
    conn.execute(
        "UPDATE stock_status_history SET is_st = NULL, in_universe = 0 "
        "WHERE stock_code = '600001' AND trade_date = ?", (dates[30],))
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))
    ev = rd.evaluate_stock("600001", 30, base_params())
    assert ev is not None
    assert ev["stock_status"]["is_st"] is None
    assert ev["universe_eligible"] is False
    assert ev["eligible"] is False
    sc = rd.screen(dates[30], base_params())
    assert sc["summary"]["selected_count"] == 0
    assert rd.history(base_params())["signal_count"] == 0


# ---------------------------------------------------------------- 4. 单股异常隔离
def test_single_corrupt_stock_does_not_crash_screening_or_history(tmp_path):
    dates = trading_dates(55)
    conn = init_db(tmp_path / "database.db")
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))
    seed_run(conn, dates)
    seed_stock(conn, "600001", "正常股份", dates, signal_idx=30)
    seed_stock(conn, "600002", "异常股份", dates, signal_idx=30)
    # 在 REAL 列注入无法转换的文本，模拟单只股票行情异常
    conn.execute(
        "UPDATE stock_daily_adjusted SET open='bad', high='bad', low='bad', close='bad' "
        "WHERE stock_code='600002' AND trade_date=?", (dates[30],))
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))

    sc = rd.screen(dates[30], base_params())
    assert sc["summary"]["selected_count"] == 1
    assert [e["code"] for e in sc["selected"]] == ["600001"]
    assert sc["summary"]["evaluation_error_count"] == 1
    assert sc["summary"]["evaluation_errors"][0]["code"] == "600002"
    assert "单股数据异常" in sc["summary"]["evaluation_errors"][0]["error"]
    bad = [e for e in sc["rejects"] if e["code"] == "600002"][0]
    assert bad["evaluation_error"] and bad["eligible"] is False
    assert bad["fail_count"] == 6
    # 异常股票的六项条件被标记未知/未通过，不带入正常股票结果
    assert all(c["key"] != "data" or c["passed"] is False for c in bad["conditions"])

    # 历史回放同样不崩溃，正常股票信号仍产生
    hist = rd.history(base_params())
    assert hist["signal_count"] == 1
    assert hist["signals"][0]["code"] == "600001"
    assert hist["a_stats"]["r5"]["n"] == 1


def test_evaluate_stock_exception_is_isolated_by_wrapper(tmp_path, monkeypatch):
    from tests.conftest import build_research_data
    rd = build_research_data(
        tmp_path,
        {"code": "600001", "name": "正常股份"},
        {"code": "600002", "name": "抛错股份"},
    )
    orig = rd._evaluate_stock_impl

    def flaky(code, i, p):
        if code == "600002":
            raise ValueError("模拟单股计算异常")
        return orig(code, i, p)

    monkeypatch.setattr(rd, "_evaluate_stock_impl", flaky)
    sc = rd.screen(rd.dates[30], base_params())
    assert [e["code"] for e in sc["selected"]] == ["600001"]
    assert sc["summary"]["evaluation_error_count"] == 1
    assert "ValueError" in sc["summary"]["evaluation_errors"][0]["error"]
