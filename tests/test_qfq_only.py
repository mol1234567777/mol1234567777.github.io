# -*- coding: utf-8 -*-
"""仅使用前复权数据 + 半年窗口（125 交易日）回归测试。"""
from __future__ import annotations

from config import make_settings
from collectors.trading_calendar import build_trading_window
from database.db import init_db
from services.research import ResearchData
from tests.conftest import base_params, seed_run, seed_stock, trading_dates
from utils import now_iso


def test_default_lookback_is_half_year_and_window_uses_125_days(tmp_path):
    settings = make_settings(tmp_path)
    assert settings.lookback_trading_days == 125
    dates = trading_dates(140)
    conn = init_db(tmp_path / "cal.db")
    try:
        for d in dates:
            conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))
        conn.commit()
        win = build_trading_window(conn, dates[-1])
        assert len(win["window_dates"]) == 125
        assert win["window_dates"][-1] == dates[-1]
        assert win["fetch_start"] < win["window_start"]
    finally:
        conn.close()


def test_research_data_uses_adjusted_prices_not_raw(tmp_path):
    dates = trading_dates(70)
    conn = init_db(tmp_path / "database.db")
    try:
        for d in dates:
            conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))
        seed_run(conn, dates)
        seed_stock(conn, "600001", "前复权股份", dates, signal_idx=60)
        # 将不复权价格改成与真实前复权价格明显不同（并写入异常低价），前复权数据保持不变
        conn.execute(
            "UPDATE stock_daily SET open=1.0, high=1.1, low=0.9, close=1.0, prev_close=1.0 WHERE stock_code='600001'")
        # 前复权数据改成明显超出 1~10 元区间（15 元），用于确认筛选读取的是前复权数据
        conn.execute(
            "UPDATE stock_daily_adjusted SET open=14.8, high=15.2, low=14.6, close=15.0 WHERE stock_code='600001'")
        conn.commit()
    finally:
        conn.close()
    rd = ResearchData(make_settings(tmp_path))
    bar = rd.raw["600001"][60]
    adj = rd.adj["600001"][60]
    # 第 [3] 位为 close，前缀权 tuple 与 adj 一致为 15.0；不是 raw 的 1.0
    assert bar[3] == 15.0 and adj[3] == 15.0
    assert bar[0] == 14.8 and bar[1] == 15.2 and bar[2] == 14.6
    ev = rd.evaluate_stock("600001", 60, base_params())
    assert ev is not None
    assert ev["checks"]["price"] is False
    assert "收盘 15.00 元" in [c for c in ev["conditions"] if c["key"] == "price"][0]["text"]
    # 未复权来源不再参与统计
    assert rd.sources_raw == {}
    assert "ths:10jqka" in rd.sources_adj


def test_quality_load_uses_adjusted_table_only(tmp_path):
    from services.quality import _load_quality_data
    dates = trading_dates(10)
    conn = init_db(tmp_path / "q.db")
    try:
        conn.execute(
            "INSERT INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, is_delisting, "
            "in_universe, source, snapshot_date, updated_at) VALUES ('600001','测试','SH','主板','2020-01-01',0,0,1,"
            "'test','2026-01-05','x')")
        for i, d in enumerate(dates):
            conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', ?)", (d, now_iso()))
            conn.execute(
                "INSERT OR REPLACE INTO stock_daily_adjusted (stock_code, trade_date, open, high, low, close, qfq_factor, "
                "volume_shares, amount_yuan, turnover_rate_pct, adjust_type, source, collected_at) "
                "VALUES ('600001',?,?,?,?,?,1.0,1000,5000,2.0,'qfq','ths:10jqka',?)",
                (d, 10.0 + i, 10.2 + i, 9.8 + i, 10.1 + i, now_iso()))
        conn.commit()
        raw_g, adj_g, _, _ = _load_quality_data(conn, dates[0], dates[-1])
        assert len(raw_g["600001"]) == len(dates)
        assert len(adj_g["600001"]) == len(dates)
        assert raw_g["600001"][0]["close"] == 10.1
        assert raw_g["600001"][0]["source"] == "qfq:derived"
        assert adj_g["600001"][0]["close"] == 10.1
    finally:
        conn.close()


def test_quality_window_excludes_buffer_and_future_rows_even_on_full_scan(temp_db):
    from services.quality import _load_quality_data

    _, conn = temp_db
    dates = trading_dates(10)
    code = "600001"
    conn.executemany("INSERT INTO trading_calendar VALUES (?, 'test', 'now')", [(d,) for d in dates])
    seed_stock(conn, code, "窗口测试", dates, signal_idx=1)
    conn.executemany(
        "INSERT INTO stock_trade_status (stock_code, trade_date, is_trading, source) "
        "VALUES (?, ?, 1, 'test')", [(code, d) for d in dates],
    )
    # 8/10 恰好触发顺序扫描，缩短窗口则走索引。两种路径都应只返回窗口内数据。
    for end in (8, 7):
        raw, adj, limits, status = _load_quality_data(conn, dates[1], dates[end])
        for group in (raw, adj, limits, status):
            assert sorted(row["trade_date"] for row in group[code]) == dates[1:end + 1]
        assert raw[code][0]["prev_close"] == 5.0  # 窗口外上一交易日仅用于计算前收
        assert round(raw[code][0]["pct_change_pct"], 4) == 10.0
