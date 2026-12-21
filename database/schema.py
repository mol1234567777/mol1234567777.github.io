# -*- coding: utf-8 -*-
"""SQLite 表结构（V1.1 / schema v3）。"""
from __future__ import annotations

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS trading_calendar (
    trade_date TEXT PRIMARY KEY,
    source     TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stock_basic (
    stock_code     TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    exchange       TEXT NOT NULL CHECK (exchange IN ('SH', 'SZ')),
    board          TEXT NOT NULL,
    list_date      TEXT,
    is_st          INTEGER NOT NULL DEFAULT 0,
    is_delisting   INTEGER NOT NULL DEFAULT 0,
    in_universe    INTEGER NOT NULL DEFAULT 0,
    exclude_reason TEXT,
    total_shares   REAL,
    float_shares   REAL,
    industry       TEXT,
    source         TEXT NOT NULL,
    snapshot_date  TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stock_daily (
    stock_code         TEXT NOT NULL,
    trade_date         TEXT NOT NULL,
    open               REAL NOT NULL,
    high               REAL NOT NULL,
    low                REAL NOT NULL,
    close              REAL NOT NULL,
    prev_close         REAL,
    prev_close_source  TEXT,
    volume_shares      REAL,
    amount_yuan        REAL,
    amplitude_pct      REAL,
    pct_change_pct     REAL,
    change_amount      REAL,
    turnover_rate_pct  REAL,
    outstanding_share  REAL,
    is_st              INTEGER,
    is_trading         INTEGER,
    source             TEXT NOT NULL,
    collected_at       TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date),
    FOREIGN KEY (stock_code) REFERENCES stock_basic(stock_code)
);
CREATE INDEX IF NOT EXISTS idx_stock_daily_trade_date ON stock_daily(trade_date);
CREATE INDEX IF NOT EXISTS idx_stock_daily_date_source ON stock_daily(trade_date, source);

CREATE TABLE IF NOT EXISTS stock_daily_adjusted (
    stock_code         TEXT NOT NULL,
    trade_date         TEXT NOT NULL,
    open               REAL NOT NULL,
    high               REAL NOT NULL,
    low                REAL NOT NULL,
    close              REAL NOT NULL,
    qfq_factor         REAL,
    volume_shares      REAL,
    amount_yuan        REAL,
    turnover_rate_pct  REAL,
    adjust_type        TEXT NOT NULL DEFAULT 'qfq',
    source             TEXT NOT NULL,
    collected_at       TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date),
    FOREIGN KEY (stock_code) REFERENCES stock_basic(stock_code)
);
CREATE INDEX IF NOT EXISTS idx_stock_daily_adjusted_date ON stock_daily_adjusted(trade_date);
CREATE INDEX IF NOT EXISTS idx_stock_daily_adjusted_date_source ON stock_daily_adjusted(trade_date, source);

CREATE TABLE IF NOT EXISTS stock_limit_info (
    stock_code       TEXT NOT NULL,
    trade_date       TEXT NOT NULL,
    prev_close       REAL,
    limit_up_price   REAL,
    limit_down_price REAL,
    limit_pct        REAL,
    limit_rule       TEXT NOT NULL,
    computed_is_limit_up INTEGER,
    is_limit_up      INTEGER,
    is_limit_down    INTEGER,
    is_limit_up_source TEXT,
    pool_verified    INTEGER NOT NULL DEFAULT 0,
    close            REAL,
    pct_change_pct   REAL,
    source           TEXT NOT NULL,
    computed_at      TEXT NOT NULL,
    -- V1.1 三口径字段（schema v3）
    closed_at_limit  INTEGER,
    sealed_limit_up  INTEGER,
    hit_limit_up     INTEGER,
    hit_limit_up_source TEXT,
    -- V1.2 审查修复：来源与冲突/状态
    prev_close_source TEXT,
    limit_up_source TEXT,
    limit_down_source TEXT,
    limit_status TEXT,
    price_conflict INTEGER NOT NULL DEFAULT 0,
    rule_reason TEXT,
    PRIMARY KEY (stock_code, trade_date),
    FOREIGN KEY (stock_code) REFERENCES stock_basic(stock_code)
);
CREATE INDEX IF NOT EXISTS idx_stock_limit_info_date ON stock_limit_info(trade_date);

CREATE TABLE IF NOT EXISTS limit_up_pool (
    trade_date   TEXT NOT NULL,
    stock_code   TEXT NOT NULL,
    name         TEXT,
    latest       REAL,
    change_rate  REAL,
    turnover_rate REAL,
    high_days    TEXT,
    limit_up_type TEXT,
    open_num     REAL,
    is_new       INTEGER,
    source       TEXT NOT NULL,
    fetched_at   TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_limit_up_pool_date ON limit_up_pool(trade_date);

CREATE TABLE IF NOT EXISTS limit_up_pool_fetches (
    trade_date TEXT PRIMARY KEY,
    status     TEXT NOT NULL,
    row_count  INTEGER NOT NULL DEFAULT 0,
    source     TEXT NOT NULL,
    message    TEXT,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stock_trade_status (
    stock_code TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    is_trading INTEGER,
    is_st      INTEGER,
    source     TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date),
    FOREIGN KEY (stock_code) REFERENCES stock_basic(stock_code)
);
CREATE INDEX IF NOT EXISTS idx_stock_trade_status_date ON stock_trade_status(trade_date);

-- V1.1 第二批：历史股票状态（名称/ST/上市状态/交易状态/板块/历史入池）
CREATE TABLE IF NOT EXISTS stock_status_history (
    trade_date     TEXT NOT NULL,
    stock_code     TEXT NOT NULL,
    stock_name     TEXT,
    exchange       TEXT,
    board          TEXT,
    list_date      TEXT,
    is_st          INTEGER,
    is_delisting   INTEGER,
    list_status    TEXT NOT NULL DEFAULT 'listed',
    trade_status   TEXT NOT NULL DEFAULT 'unknown',
    is_trading     INTEGER,
    in_universe    INTEGER NOT NULL DEFAULT 0,
    name_source    TEXT,
    status_source  TEXT,
    source         TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code),
    FOREIGN KEY (stock_code) REFERENCES stock_basic(stock_code)
);
CREATE INDEX IF NOT EXISTS idx_stock_status_history_code_date ON stock_status_history(stock_code, trade_date);
CREATE INDEX IF NOT EXISTS idx_stock_status_history_date ON stock_status_history(trade_date);

-- V1.1 第三批：涨停封板 / 炸板 / 回封记录
CREATE TABLE IF NOT EXISTS limit_up_seal_records (
    trade_date      TEXT NOT NULL,
    stock_code      TEXT NOT NULL,
    closed_at_limit INTEGER,
    sealed_limit_up INTEGER,
    broken_limit_up INTEGER NOT NULL DEFAULT 0,
    resealed        INTEGER NOT NULL DEFAULT 0,
    one_word        INTEGER NOT NULL DEFAULT 0,
    open_num        REAL,
    limit_up_type   TEXT,
    high_days       TEXT,
    sealing_status  TEXT NOT NULL,
    source          TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_limit_up_seal_records_code ON limit_up_seal_records(stock_code, trade_date);

-- V1.2 新增：自选股票与个人设置（持久化）
CREATE TABLE IF NOT EXISTS watchlist (
    stock_code TEXT PRIMARY KEY,
    added_at   TEXT NOT NULL,
    note       TEXT
);
CREATE INDEX IF NOT EXISTS idx_watchlist_added_at ON watchlist(added_at);

CREATE TABLE IF NOT EXISTS app_settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS collection_runs (
    run_id               TEXT PRIMARY KEY,
    trade_date           TEXT NOT NULL,
    run_type             TEXT NOT NULL DEFAULT 'daily_collection',
    status               TEXT NOT NULL,
    is_full_run          INTEGER NOT NULL DEFAULT 1,
    data_ready           INTEGER NOT NULL DEFAULT 0,
    window_start         TEXT,
    window_end           TEXT,
    lookback_days        INTEGER,
    target_stocks        INTEGER NOT NULL DEFAULT 0,
    processed_stocks     INTEGER NOT NULL DEFAULT 0,
    succeeded_stocks     INTEGER NOT NULL DEFAULT 0,
    failed_stocks        INTEGER NOT NULL DEFAULT 0,
    raw_rows             INTEGER NOT NULL DEFAULT 0,
    adjusted_rows        INTEGER NOT NULL DEFAULT 0,
    limit_rows           INTEGER NOT NULL DEFAULT 0,
    target_date_stocks   INTEGER NOT NULL DEFAULT 0,
    target_date_coverage REAL,
    provider_raw         TEXT,
    provider_adjusted    TEXT,
    providers_attempted  TEXT,
    params_json          TEXT,
    report_path          TEXT,
    error_message        TEXT,
    started_at           TEXT NOT NULL,
    finished_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_collection_runs_trade_date ON collection_runs(trade_date);

CREATE TABLE IF NOT EXISTS collection_failures (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL,
    stock_code    TEXT,
    stage         TEXT NOT NULL,
    provider      TEXT,
    error_type    TEXT,
    error_message TEXT,
    created_at    TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES collection_runs(run_id)
);
CREATE INDEX IF NOT EXISTS idx_collection_failures_run ON collection_failures(run_id);

CREATE TABLE IF NOT EXISTS data_quality_logs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id       TEXT NOT NULL,
    trade_date   TEXT NOT NULL,
    stock_code   TEXT,
    check_name   TEXT NOT NULL,
    severity     TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'error')),
    passed       INTEGER NOT NULL,
    metric_value REAL,
    expected     TEXT,
    message      TEXT,
    created_at   TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES collection_runs(run_id)
);
CREATE INDEX IF NOT EXISTS idx_quality_logs_run ON data_quality_logs(run_id);
CREATE INDEX IF NOT EXISTS idx_quality_logs_check ON data_quality_logs(check_name);

-- V1.2 每日自动更新（schema v5）：每日任务执行记录、阶段步骤、正式筛选结果与历史后续表现快照
CREATE TABLE IF NOT EXISTS daily_job_runs (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    job_type       TEXT NOT NULL DEFAULT 'daily',
    trade_date     TEXT NOT NULL,
    status         TEXT NOT NULL,
    stage          TEXT NOT NULL DEFAULT 'wait_market',
    attempts       INTEGER NOT NULL DEFAULT 0,
    run_id         TEXT,
    data_ready     INTEGER NOT NULL DEFAULT 0,
    coverage       REAL,
    formal_ready   INTEGER NOT NULL DEFAULT 0,
    selected_count INTEGER,
    candidate_count INTEGER,
    html_path      TEXT,
    html_bytes     INTEGER,
    message        TEXT,
    error          TEXT,
    details_json   TEXT,
    started_at     TEXT NOT NULL,
    finished_at    TEXT
);
CREATE INDEX IF NOT EXISTS idx_daily_job_runs_date ON daily_job_runs(job_type, trade_date, id);
CREATE INDEX IF NOT EXISTS idx_daily_job_runs_status ON daily_job_runs(status, started_at);

CREATE TABLE IF NOT EXISTS daily_job_steps (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    job_run_id   INTEGER NOT NULL,
    trade_date   TEXT NOT NULL,
    stage        TEXT NOT NULL,
    status       TEXT NOT NULL,
    message      TEXT,
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    details_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_daily_job_steps_job ON daily_job_steps(job_run_id, id);

CREATE TABLE IF NOT EXISTS daily_screen_results (
    trade_date      TEXT NOT NULL,
    stock_code      TEXT NOT NULL,
    rank            INTEGER NOT NULL DEFAULT 0,
    selected        INTEGER NOT NULL DEFAULT 0,
    name            TEXT,
    close           REAL,
    pct_change      REAL,
    r30             REAL,
    avg_turnover    REAL,
    first_board     TEXT,
    fail_count      INTEGER,
    conditions_json TEXT,
    metrics_json    TEXT,
    eval_json       TEXT,
    created_at      TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_daily_screen_results_selected ON daily_screen_results(trade_date, selected, rank);

CREATE TABLE IF NOT EXISTS daily_history_signals (
    as_of_date     TEXT NOT NULL,
    signal_date    TEXT NOT NULL,
    stock_code     TEXT NOT NULL,
    name           TEXT,
    close          REAL,
    r30            REAL,
    avg_turnover   REAL,
    r5             REAL,
    r10            REAL,
    r20            REAL,
    a_status_json  TEXT,
    b5             REAL,
    b10            REAL,
    b20            REAL,
    b_status_json  TEXT,
    entry_status   TEXT,
    max_gain       REAL,
    max_drawdown   REAL,
    generated_at   TEXT NOT NULL,
    PRIMARY KEY (as_of_date, signal_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_daily_history_signals_date ON daily_history_signals(as_of_date, signal_date);
"""

# V1.1 新增列（用于旧库 ALTER TABLE）
STOCK_LIMIT_INFO_V3_COLUMNS = {
    "closed_at_limit": "INTEGER",
    "sealed_limit_up": "INTEGER",
    "hit_limit_up": "INTEGER",
    "hit_limit_up_source": "TEXT",
    "prev_close_source": "TEXT",
    "limit_up_source": "TEXT",
    "limit_down_source": "TEXT",
    "limit_status": "TEXT",
    "price_conflict": "INTEGER NOT NULL DEFAULT 0",
    "rule_reason": "TEXT",
}
