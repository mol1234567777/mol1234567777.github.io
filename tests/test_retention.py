# -*- coding: utf-8 -*-
"""历史数据保留清理：约半年窗口、主库与模型库裁剪、长期游资库保留、幂等与配置校验。"""
from __future__ import annotations

import sqlite3

import pytest

from config import make_settings
from services.retention import MAIN_PRUNE_TABLES, HOT_PRUNE_TABLES, prune_old_data


def _dates(n: int) -> list[str]:
    out = []
    y, m, d = 2026, 9, 1
    for _ in range(n):
        out.append(f"{y:04d}-{m:02d}-{d:02d}")
        d += 1
        if d > 28:
            d = 1
            m += 1
            if m > 12:
                m = 1
                y += 1
    return out


def _make_retention_db(tmp_path):
    tmp_path.mkdir(parents=True, exist_ok=True)
    settings = make_settings(tmp_path)
    dates = _dates(10)
    main = sqlite3.connect(str(settings.db_path))
    main.executescript(
        """
        CREATE TABLE trading_calendar (trade_date TEXT PRIMARY KEY);
        CREATE TABLE stock_daily_adjusted (stock_code TEXT, trade_date TEXT);
        CREATE TABLE stock_daily (stock_code TEXT, trade_date TEXT);
        CREATE TABLE stock_limit_info (stock_code TEXT, trade_date TEXT);
        CREATE TABLE stock_status_history (stock_code TEXT, trade_date TEXT);
        CREATE TABLE stock_trade_status (stock_code TEXT, trade_date TEXT);
        CREATE TABLE limit_up_pool (stock_code TEXT, trade_date TEXT);
        CREATE TABLE limit_up_seal_records (stock_code TEXT, trade_date TEXT);
        CREATE TABLE limit_up_pool_fetches (trade_date TEXT);
        CREATE TABLE data_quality_logs (run_id TEXT, trade_date TEXT);
        CREATE TABLE daily_screen_results (stock_code TEXT, trade_date TEXT);
        CREATE TABLE daily_history_signals (as_of_date TEXT, signal_date TEXT);
        CREATE TABLE daily_job_steps (trade_date TEXT);
        CREATE TABLE daily_job_runs (trade_date TEXT);
        CREATE TABLE collection_runs (run_id TEXT PRIMARY KEY, trade_date TEXT);
        CREATE TABLE collection_failures (run_id TEXT, message TEXT);
        CREATE TABLE stock_basic (stock_code TEXT PRIMARY KEY, name TEXT);
        """
    )
    main.executemany("INSERT INTO trading_calendar VALUES (?)", [(d,) for d in dates])
    main.execute("INSERT INTO stock_basic VALUES ('600001','保留基础资料')")
    for i, d in enumerate(dates):
        run_id = f"run-{i}"
        for table in ("stock_daily_adjusted", "stock_daily", "stock_limit_info",
                      "stock_status_history", "stock_trade_status", "limit_up_pool",
                      "limit_up_seal_records", "daily_screen_results"):
            main.execute(f"INSERT INTO {table} VALUES (?,?)", ("600001", d))
        main.execute("INSERT INTO limit_up_pool_fetches VALUES (?)", (d,))
        main.execute("INSERT INTO data_quality_logs VALUES (?,?)", (run_id, d))
        main.execute("INSERT INTO daily_history_signals VALUES (?,?)", (d, d))
        main.execute("INSERT INTO daily_job_steps VALUES (?)", (d,))
        main.execute("INSERT INTO daily_job_runs VALUES (?)", (d,))
        main.execute("INSERT INTO collection_runs VALUES (?,?)", (run_id, d))
        main.execute("INSERT INTO collection_failures VALUES (?,?)", (run_id, "old failure"))
    main.commit()
    main.close()

    hot_path = tmp_path / "hot_behavior_model.db"
    hot = sqlite3.connect(str(hot_path))
    hot.executescript(
        """
        CREATE TABLE bottom_kline (stock_code TEXT, trade_date TEXT);
        CREATE TABLE bottom_candidates (stock_code TEXT, trade_date TEXT);
        CREATE TABLE bottom_runs (trade_date TEXT);
        CREATE TABLE hot_money_signals (stock_code TEXT, trade_date TEXT);
        CREATE TABLE model_runs (trade_date TEXT);
        CREATE TABLE first_board_runs (trade_date TEXT);
        CREATE TABLE first_board_candidates (stock_code TEXT, trade_date TEXT);
        CREATE TABLE lhb_records (stock_code TEXT, trade_date TEXT);
        CREATE TABLE lhb_seat_trades (stock_code TEXT, trade_date TEXT);
        CREATE TABLE lhb_fetches (trade_date TEXT);
        CREATE TABLE seat_fetches (trade_date TEXT);
        CREATE TABLE seat_performance (seat_code TEXT, as_of_date TEXT);
        CREATE TABLE seat_profiles (seat_code TEXT PRIMARY KEY, seat_name TEXT);
        CREATE TABLE stock_sector (stock_code TEXT PRIMARY KEY, sector_name TEXT);
        """
    )
    hot.execute("INSERT INTO seat_profiles VALUES ('S1','测试营业部')")
    hot.execute("INSERT INTO stock_sector VALUES ('600001','C39 计算机')")
    for d in dates:
        for table in ("bottom_kline", "bottom_candidates", "hot_money_signals", "first_board_candidates",
                      "lhb_records", "lhb_seat_trades"):
            hot.execute(f"INSERT INTO {table} VALUES (?,?)", ("600001", d))
        for table in ("bottom_runs", "model_runs", "first_board_runs", "lhb_fetches", "seat_fetches"):
            hot.execute(f"INSERT INTO {table} VALUES (?)", (d,))
        hot.execute("INSERT INTO seat_performance VALUES (?,?)", ("S1", d))
    hot.commit()
    hot.close()

    # 长期游资复盘库：不应被每日清理函数触碰
    hot_money_path = tmp_path / "hot_money" / "hot_money.db"
    hot_money_path.parent.mkdir(parents=True, exist_ok=True)
    hm = sqlite3.connect(str(hot_money_path))
    hm.execute("CREATE TABLE episodes (episode_id INTEGER PRIMARY KEY, start_date TEXT)")
    hm.execute("INSERT INTO episodes VALUES (1, '2023-01-05')")
    hm.commit()
    hm.close()
    return settings, dates, hot_money_path


def test_prune_old_data_removes_before_cutoff_and_preserves_long_term(tmp_path):
    settings, dates, hot_money_path = _make_retention_db(tmp_path)
    keep = 4
    ref = dates[-1]
    cutoff = dates[-keep]
    res = prune_old_data(settings, reference_date=ref, keep_days=keep, vacuum=False)
    assert res["ok"] is True
    assert res["reference_date"] == ref
    assert res["keep_trading_days"] == keep
    assert res["cutoff_date"] == cutoff
    assert res["deleted_rows"] > 0

    main = sqlite3.connect(str(settings.db_path))
    try:
        for table, col in MAIN_PRUNE_TABLES:
            kept = main.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} >= ?", (cutoff,)).fetchone()[0]
            old = main.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} < ?", (cutoff,)).fetchone()[0]
            assert old == 0, table
            assert kept == keep, (table, kept)
        # 旧 run 的失败记录被清理，基础资料与审计 run 元数据保留
        assert main.execute("SELECT COUNT(*) FROM collection_failures").fetchone()[0] == keep
        assert main.execute("SELECT COUNT(*) FROM collection_runs").fetchone()[0] == 10
        assert main.execute("SELECT COUNT(*) FROM stock_basic").fetchone()[0] == 1
    finally:
        main.close()

    hot = sqlite3.connect(str(tmp_path / "hot_behavior_model.db"))
    try:
        for table, col in HOT_PRUNE_TABLES:
            kept = hot.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} >= ?", (cutoff,)).fetchone()[0]
            old = hot.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} < ?", (cutoff,)).fetchone()[0]
            assert old == 0, table
            assert kept == keep, (table, kept)
        assert hot.execute("SELECT COUNT(*) FROM seat_profiles").fetchone()[0] == 1
        assert hot.execute("SELECT COUNT(*) FROM stock_sector").fetchone()[0] == 1
    finally:
        hot.close()

    # 长期游资复盘库保持原样
    hm = sqlite3.connect(str(hot_money_path))
    try:
        assert hm.execute("SELECT COUNT(*) FROM episodes").fetchone()[0] == 1
        assert hm.execute("SELECT start_date FROM episodes").fetchone()[0] == "2023-01-05"
    finally:
        hm.close()

    # 幂等：再次清理不再删除
    res2 = prune_old_data(settings, reference_date=ref, keep_days=keep, vacuum=False)
    assert res2["ok"] is True and res2["deleted_rows"] == 0


def test_prune_insufficient_history_noop_and_vacuum_safe(tmp_path):
    settings, dates, _ = _make_retention_db(tmp_path)
    res = prune_old_data(settings, reference_date=dates[-1], keep_days=20, vacuum=False)
    assert res["ok"] is True and res["cutoff_date"] is None and res["deleted_rows"] == 0
    assert "不足" in res.get("note", "")
    # 开启 vacuum 时允许自由页压缩，不抛异常
    res_v = prune_old_data(settings, reference_date=dates[-1], keep_days=4, vacuum=True)
    assert res_v["ok"] is True
    assert "vacuum" in res_v["main"] and "vacuum" in res_v["hot_behavior"]
    # 主库近期数据不足 135 交易日，默认配置下不会误删
    res_default = prune_old_data(settings, reference_date=dates[-1], vacuum=False)
    assert res_default["keep_trading_days"] == 135
    assert res_default["deleted_rows"] == 0


def test_retention_settings_validation(tmp_path):
    with pytest.raises(ValueError):
        make_settings(tmp_path, retention_trading_days=100)
    s = make_settings(tmp_path)
    assert s.retention_trading_days == 135
    assert s.retention_vacuum is True
    s2 = make_settings(tmp_path, lookback_trading_days=60, fetch_buffer_trading_days=5, retention_trading_days=70)
    assert s2.retention_trading_days == 70
