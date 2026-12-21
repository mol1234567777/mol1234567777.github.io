# -*- coding: utf-8 -*-
"""迁移 v2→v3→v4→v5、历史状态表（严格历史 ST）、封板/炸板/回封分类、研究指标。"""
from __future__ import annotations

import sqlite3

from database.db import init_db, get_schema_version
from database.migrations import migrate_to_v3
from database.seal_records import classify_sealing
from strategies.indicators import compute_research_indicators, linear_regression_slope
from strategies.limit_rules import validate_limit_rows


V2_DDL = """
CREATE TABLE trading_calendar (trade_date TEXT PRIMARY KEY, source TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE stock_basic (
    stock_code TEXT PRIMARY KEY, name TEXT NOT NULL, exchange TEXT NOT NULL, board TEXT NOT NULL, list_date TEXT,
    is_st INTEGER NOT NULL DEFAULT 0, is_delisting INTEGER NOT NULL DEFAULT 0, in_universe INTEGER NOT NULL DEFAULT 0,
    exclude_reason TEXT, total_shares REAL, float_shares REAL, industry TEXT, source TEXT NOT NULL,
    snapshot_date TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE stock_daily (
    stock_code TEXT NOT NULL, trade_date TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
    close REAL NOT NULL, prev_close REAL, prev_close_source TEXT, volume_shares REAL, amount_yuan REAL,
    amplitude_pct REAL, pct_change_pct REAL, change_amount REAL, turnover_rate_pct REAL, outstanding_share REAL,
    is_st INTEGER, is_trading INTEGER, source TEXT NOT NULL, collected_at TEXT NOT NULL, PRIMARY KEY (stock_code, trade_date));
CREATE TABLE stock_daily_adjusted (
    stock_code TEXT NOT NULL, trade_date TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
    close REAL NOT NULL, qfq_factor REAL, volume_shares REAL, amount_yuan REAL, turnover_rate_pct REAL,
    adjust_type TEXT NOT NULL DEFAULT 'qfq', source TEXT NOT NULL, collected_at TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date));
CREATE TABLE stock_limit_info (
    stock_code TEXT NOT NULL, trade_date TEXT NOT NULL, prev_close REAL, limit_up_price REAL, limit_down_price REAL,
    limit_pct REAL, limit_rule TEXT NOT NULL, computed_is_limit_up INTEGER, is_limit_up INTEGER, is_limit_down INTEGER,
    is_limit_up_source TEXT, pool_verified INTEGER NOT NULL DEFAULT 0, close REAL, pct_change_pct REAL,
    source TEXT NOT NULL, computed_at TEXT NOT NULL, PRIMARY KEY (stock_code, trade_date));
CREATE TABLE limit_up_pool (
    trade_date TEXT NOT NULL, stock_code TEXT NOT NULL, name TEXT, latest REAL, change_rate REAL, turnover_rate REAL,
    high_days TEXT, limit_up_type TEXT, open_num REAL, is_new INTEGER, source TEXT NOT NULL, fetched_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code));
CREATE TABLE limit_up_pool_fetches (trade_date TEXT PRIMARY KEY, status TEXT NOT NULL, row_count INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL, message TEXT, fetched_at TEXT NOT NULL);
CREATE TABLE stock_trade_status (stock_code TEXT NOT NULL, trade_date TEXT NOT NULL, is_trading INTEGER, is_st INTEGER,
    source TEXT NOT NULL, PRIMARY KEY (stock_code, trade_date));
CREATE TABLE collection_runs (run_id TEXT PRIMARY KEY, trade_date TEXT NOT NULL, run_type TEXT NOT NULL DEFAULT 'daily_collection',
    status TEXT NOT NULL, is_full_run INTEGER NOT NULL DEFAULT 1, data_ready INTEGER NOT NULL DEFAULT 0, window_start TEXT,
    window_end TEXT, lookback_days INTEGER, target_stocks INTEGER NOT NULL DEFAULT 0, processed_stocks INTEGER NOT NULL DEFAULT 0,
    succeeded_stocks INTEGER NOT NULL DEFAULT 0, failed_stocks INTEGER NOT NULL DEFAULT 0, raw_rows INTEGER NOT NULL DEFAULT 0,
    adjusted_rows INTEGER NOT NULL DEFAULT 0, limit_rows INTEGER NOT NULL DEFAULT 0, target_date_stocks INTEGER NOT NULL DEFAULT 0,
    target_date_coverage REAL, provider_raw TEXT, provider_adjusted TEXT, providers_attempted TEXT, params_json TEXT,
    report_path TEXT, error_message TEXT, started_at TEXT NOT NULL, finished_at TEXT);
CREATE TABLE collection_failures (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, stock_code TEXT, stage TEXT NOT NULL,
    provider TEXT, error_type TEXT, error_message TEXT, created_at TEXT NOT NULL);
CREATE TABLE data_quality_logs (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, trade_date TEXT NOT NULL,
    stock_code TEXT, check_name TEXT NOT NULL, severity TEXT NOT NULL, passed INTEGER NOT NULL, metric_value REAL,
    expected TEXT, message TEXT, created_at TEXT NOT NULL);
"""


def make_v2_db(path):
    conn = sqlite3.connect(path)
    conn.executescript(V2_DDL)
    conn.execute("INSERT INTO trading_calendar VALUES ('2026-01-05','test','x')")
    conn.execute("INSERT INTO trading_calendar VALUES ('2026-01-06','test','x')")
    conn.execute("INSERT INTO stock_basic VALUES ('600001','测试股份','SH','主板','2020-01-01',0,0,1,NULL,NULL,NULL,'测试','test','2026-01-06','x')")
    for day, close, prev in [("2026-01-05", 5.5, 5.0), ("2026-01-06", 5.5, 5.0)]:
        conn.execute("INSERT INTO stock_daily VALUES ('600001',?,?,?,?,?,?,'previous_close_normal',1000,5000,1,10,0.5,2.0,NULL,NULL,1,'test','x')",
                     (day, 5.0, 5.5, 4.9, close, prev))
        conn.execute("INSERT INTO stock_daily_adjusted VALUES ('600001',?,?,?,?,?,1.0,1000,5000,2.0,'qfq','test','x')",
                     (day, 5.0, 5.5, 4.9, close))
        conn.execute("INSERT INTO stock_trade_status VALUES ('600001',?,1,NULL,'test')", (day,))
        conn.execute("INSERT INTO limit_up_pool_fetches VALUES (?,'ok',1,'ths:x',NULL,'x')", (day,))
    # 旧版 v2 涨停信息：
    # day1：规则收盘触板 computed=1，但 官方涨停池未收录 → pool_verified=1, is_limit_up=0（炸板）
    conn.execute("INSERT INTO stock_limit_info VALUES ('600001','2026-01-05',5.0,5.5,4.5,10,'main_board_10pct',1,0,0,'ths:limit_up_pool',1,5.5,10,'computed:x','x')")
    # day2：除权待定 computed=NULL，官方股池收录 T字板 → pool_verified=1, is_limit_up=1（仅股池）
    conn.execute("INSERT INTO stock_limit_info VALUES ('600001','2026-01-06',NULL,NULL,NULL,10,'main_board_10pct',NULL,1,0,'ths:limit_up_pool',1,5.5,NULL,'computed:x','x')")
    conn.execute("INSERT INTO limit_up_pool VALUES ('2026-01-06','600001','历史简称',5.5,10,3,'首板','T字板',NULL,0,'ths:x','x')")
    conn.execute("PRAGMA user_version = 2")
    conn.commit()
    return conn


def test_v2_to_v3_migration_backfills_and_is_idempotent(tmp_path):
    db = tmp_path / "v2.db"
    conn = make_v2_db(db)
    conn.close()
    conn = init_db(db)
    try:
        assert get_schema_version(conn) == 5
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"watchlist", "app_settings", "stock_status_history", "limit_up_seal_records",
                "daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals"}.issubset(tables)
        cols = {r[1] for r in conn.execute("PRAGMA table_info(stock_limit_info)")}
        assert {"closed_at_limit", "sealed_limit_up", "hit_limit_up", "hit_limit_up_source"}.issubset(cols)
        r1 = dict(conn.execute("SELECT * FROM stock_limit_info WHERE trade_date='2026-01-05'").fetchone())
        r2 = dict(conn.execute("SELECT * FROM stock_limit_info WHERE trade_date='2026-01-06'").fetchone())
        # day1：收盘触板但官方未封板 → 三口径分离
        assert r1["closed_at_limit"] == 1 and r1["hit_limit_up"] == 1 and r1["sealed_limit_up"] == 0
        # day2：除权待定无法计算收盘涨停 closed/hit 为空，官方封板 sealed=1
        assert r2["closed_at_limit"] is None and r2["hit_limit_up"] is None and r2["sealed_limit_up"] == 1
        # 历史状态表回填（V1.2 严格历史 ST 规则）：
        # day1 既无数据源 ST 字段、无官方涨停池名称，也不是快照日（snapshot_date=day2）
        # → ST 状态必须保留 NULL（未知），不得用当前快照冒充，且保守不入池
        sh1 = conn.execute("SELECT * FROM stock_status_history WHERE trade_date='2026-01-05' AND stock_code='600001'").fetchone()
        assert sh1["is_st"] is None and sh1["in_universe"] == 0
        assert "st:unknown" in sh1["status_source"]
        # day2 历史名称来自官方涨停池，且非 ST → 入池
        sh = conn.execute("SELECT * FROM stock_status_history WHERE trade_date='2026-01-06' AND stock_code='600001'").fetchone()
        assert sh["stock_name"] == "历史简称" and sh["name_source"] == "limit_up_pool"
        assert sh["is_st"] == 0 and "st:pool_name_prefix" in sh["status_source"]
        assert sh["in_universe"] == 1 and sh["trade_status"] == "normal" and sh["board"] == "主板"
        assert conn.execute("SELECT COUNT(*) FROM stock_status_history").fetchone()[0] == 2
        # 封板记录：day1 炸板 broken；day2 T字板 → 回封 resealed
        s1 = dict(conn.execute("SELECT * FROM limit_up_seal_records WHERE trade_date='2026-01-05'").fetchone())
        s2 = dict(conn.execute("SELECT * FROM limit_up_seal_records WHERE trade_date='2026-01-06'").fetchone())
        assert s1["sealing_status"] == "broken" and s1["broken_limit_up"] == 1 and s1["sealed_limit_up"] == 0
        assert s2["sealing_status"] == "resealed" and s2["resealed"] == 1 and s2["broken_limit_up"] == 1
        # 幂等：再次迁移不改变行数/状态
        before = (conn.execute("SELECT COUNT(*) FROM stock_status_history").fetchone()[0],
                  conn.execute("SELECT COUNT(*) FROM limit_up_seal_records").fetchone()[0])
        migrate_to_v3(conn, previous_version=3)
        conn.commit()
        after = (conn.execute("SELECT COUNT(*) FROM stock_status_history").fetchone()[0],
                 conn.execute("SELECT COUNT(*) FROM limit_up_seal_records").fetchone()[0])
        assert before == after
        assert get_schema_version(conn) == 5
    finally:
        conn.close()


def test_v3_to_v4_migration_creates_preferences_and_refreshes_strict_status(tmp_path):
    from database.migrations import migrate_database
    db = tmp_path / "v3.db"
    conn = init_db(db)
    try:
        # 模拟 V1.1 v3 数据库：删除 v4 新表并回退版本号，写入一条会被历史 ST 规则重建的旧快照状态
        conn.execute("DROP TABLE IF EXISTS watchlist")
        conn.execute("DROP TABLE IF EXISTS app_settings")
        conn.execute("INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, "
                     "is_delisting, in_universe, source, snapshot_date, updated_at) VALUES "
                     "('600001','现名','SH','主板','2020-01-01',0,0,1,'test','2026-01-06','x')")
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES ('2026-01-05','test','x')")
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES ('2026-01-06','test','x')")
        # 写入旧版错误状态：把当前快照 0 冒充历史 day1
        conn.execute("INSERT OR REPLACE INTO stock_status_history (trade_date, stock_code, stock_name, exchange, board, "
                     "list_date, is_st, is_delisting, list_status, trade_status, is_trading, in_universe, name_source, "
                     "status_source, source, updated_at) VALUES ('2026-01-05','600001','现名','SH','主板','2020-01-01',"
                     "0,0,'listed','missing',NULL,1,'stock_basic_snapshot','old','x','x')")
        conn.execute("PRAGMA user_version = 3")
        conn.commit()
        stats = migrate_database(conn, previous_version=3)
        conn.execute("PRAGMA user_version = 5")
        conn.commit()
        assert "v4" in stats["steps"] and "v5" in stats["steps"] and "v3" not in stats["steps"]
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"watchlist", "app_settings", "daily_job_runs", "daily_job_steps",
                "daily_screen_results", "daily_history_signals"}.issubset(tables)
        sh = conn.execute("SELECT * FROM stock_status_history WHERE trade_date='2026-01-05' AND stock_code='600001'").fetchone()
        assert sh["is_st"] is None and sh["in_universe"] == 0 and "st:unknown" in sh["status_source"]
        assert get_schema_version(conn) == 5
    finally:
        conn.close()


def test_v4_to_v5_migration_creates_daily_tables_without_touching_data(tmp_path):
    from database.migrations import migrate_database
    db = tmp_path / "v4.db"
    conn = init_db(db)
    try:
        # 模拟 v4 库：删除 v5 新表并写入既有业务数据，回退版本号后执行迁移
        for table in ("daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals"):
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        conn.execute("INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, "
                     "is_delisting, in_universe, source, snapshot_date, updated_at) VALUES "
                     "('600001','测试','SH','主板','2020-01-01',0,0,1,'test','2026-01-05','x')")
        conn.execute("INSERT OR REPLACE INTO watchlist (stock_code, added_at, note) VALUES ('600001','2026-01-05T10:00:00+08:00','保留')")
        conn.execute("PRAGMA user_version = 4")
        conn.commit()
        stats = migrate_database(conn, previous_version=4)
        conn.execute("PRAGMA user_version = 5")
        conn.commit()
        assert set(stats["steps"].keys()) == {"v5"}
        assert set(stats["steps"]["v5"]["daily_tables"]) == {
            "daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals"}
        # 既有 v4 数据不受影响
        assert conn.execute("SELECT note FROM watchlist WHERE stock_code='600001'").fetchone()[0] == "保留"
        assert conn.execute("SELECT name FROM stock_basic WHERE stock_code='600001'").fetchone()[0] == "测试"
        assert get_schema_version(conn) == 5
    finally:
        conn.close()


def test_classify_sealing_categories():
    assert classify_sealing(1, 1, "换手板", 0)[:3] == ("sealed", 0, 0)
    assert classify_sealing(1, 1, "换手板", 2)[:3] == ("resealed", 1, 1)
    assert classify_sealing(1, 1, "T字板", None)[:3] == ("resealed", 1, 1)
    assert classify_sealing(1, 1, "一字板", None) == ("sealed", 0, 0, 1)
    assert classify_sealing(1, 0, None, None)[:3] == ("broken", 1, 0)
    assert classify_sealing(None, 1, "换手板", 0)[:3] == ("sealed", 0, 0)
    assert classify_sealing(0, 0, None, None)[0] == "not_limit"


def test_validate_limit_rows_detects_confused_definitions():
    raw = [{"trade_date": "2026-01-05", "close": 5.5}]
    good = [{"trade_date": "2026-01-05", "limit_up_price": 5.5, "computed_is_limit_up": 1, "is_limit_up": 0,
             "pool_verified": 1, "closed_at_limit": 1, "hit_limit_up": 1, "sealed_limit_up": 0}]
    assert validate_limit_rows(raw, good) == []
    bad = [dict(good[0], hit_limit_up=0)]  # hit_limit_up 与 closed_at_limit 混淆
    assert any("hit_limit_up" in x for x in validate_limit_rows(raw, bad))
    bad2 = [dict(good[0], sealed_limit_up=1)]  # sealed 与官方最终状态不符
    assert any("sealed_limit_up" in x for x in validate_limit_rows(raw, bad2))
    bad3 = [dict(good[0], pool_verified=0, is_limit_up=0, sealed_limit_up=0)]
    assert any("sealed_limit_up" in x for x in validate_limit_rows(raw, bad3))


def test_compute_limit_info_outputs_three_definitions_and_repository_persists():
    from strategies.limit_rules import compute_limit_info_for_stock
    from database.repository import upsert_limit_info
    from tests.conftest import trading_dates
    from utils import now_iso
    conn = init_db(":memory:")
    conn.execute(
        "INSERT INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, is_delisting, in_universe, "
        "source, snapshot_date, updated_at) VALUES ('600001','测试','SH','主板','2020-01-01',0,0,1,'test','2026-01-05','x')"
    )
    raw = [{
        "stock_code": "600001", "trade_date": "2026-01-05", "open": 5.1, "high": 5.5, "low": 4.9, "close": 5.5,
        "prev_close": 5.0, "prev_close_source": "previous_close_normal", "volume_shares": 1000.0,
        "amount_yuan": 5000.0, "turnover_rate_pct": 2.0, "pct_change_pct": 10.0, "is_st": 0,
    }]
    rows = compute_limit_info_for_stock({"stock_code": "600001", "list_date": "2020-01-01", "is_st": 0},
                                        raw, ["2020-01-01", "2026-01-05"], now_iso())
    assert len(rows) == 1
    r = rows[0]
    assert r["closed_at_limit"] == 1 and r["hit_limit_up"] == 1 and r["sealed_limit_up"] is None
    assert r["computed_is_limit_up"] == 1 and r["pool_verified"] == 0
    upsert_limit_info(conn, rows)
    conn.commit()
    saved = dict(conn.execute("SELECT * FROM stock_limit_info WHERE trade_date='2026-01-05'").fetchone())
    assert saved["closed_at_limit"] == 1 and saved["hit_limit_up"] == 1 and saved["sealed_limit_up"] is None
    conn.close()


def test_research_indicators_window_and_values():
    assert linear_regression_slope([1, 2, 3, 4]) == 1.0
    n = 40
    closes = [float(10 + i * 0.5) for i in range(40)]  # 线性上升
    vols = [1000.0] * 40
    amts = [5000.0] * 40
    # 信号日 i=35，取 i-30..i-1 = 5..34，线性斜率 0.5
    out = compute_research_indicators(closes, vols, amts, 35, trade_volume=2500.0, trade_amount=15000.0)
    assert abs(out["lr_slope_30"] - 0.5) < 1e-9
    assert out["close_std_30"] is not None and out["close_std_30"] > 0
    assert out["vol_ratio_30"] == 2.5
    assert out["amount_ratio_30"] == 3.0
    # 窗口不足 30 日 → 全部为空
    short = compute_research_indicators(closes, vols, amts, 20, 2500.0, 15000.0)
    assert short["lr_slope_30"] is None and short["vol_ratio_30"] is None
    # 前窗缺失 → 不计算
    closes2 = list(closes)
    closes2[10] = None
    miss = compute_research_indicators(closes2, vols, amts, 35, 2500.0, 15000.0)
    assert miss["lr_slope_30"] is None and miss["vol_ratio_30"] is None
