# -*- coding: utf-8 -*-
"""SQLite 仓储操作（表读写、运行记录、质量问题日志等）。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable, Mapping, Sequence

from config import SOURCE_LIMIT, SOURCE_THS_POOL
from utils import now_iso, safe_float


def _records(items: Iterable[Any]) -> list[dict[str, Any]]:
    return [dict(x) if isinstance(x, Mapping) else asdict(x) for x in items]


def _upsert_sql(table: str, columns: Sequence[str], keys: Sequence[str]) -> str:
    cols = ", ".join(columns)
    placeholders = ", ".join(f":{c}" for c in columns)
    updates = ", ".join(f"{c} = excluded.{c}" for c in columns if c not in keys)
    conflict = ", ".join(keys)
    return (
        f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) "
        f"ON CONFLICT({conflict}) DO UPDATE SET {updates}"
    )


def upsert_trading_calendar(conn: sqlite3.Connection, trade_dates: Sequence[str], source: str, updated_at: str) -> int:
    sql = """
    INSERT INTO trading_calendar (trade_date, source, updated_at)
    VALUES (:trade_date, :source, :updated_at)
    ON CONFLICT(trade_date) DO UPDATE SET source = excluded.source, updated_at = excluded.updated_at
    """
    params = [{"trade_date": d, "source": source, "updated_at": updated_at} for d in trade_dates]
    conn.executemany(sql, params)
    conn.commit()
    return len(params)


def get_trade_dates(conn: sqlite3.Connection, start: str | None = None, end: str | None = None) -> list[str]:
    clauses: list[str] = []
    params: list[Any] = []
    if start:
        clauses.append("trade_date >= ?")
        params.append(start)
    if end:
        clauses.append("trade_date <= ?")
        params.append(end)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(f"SELECT trade_date FROM trading_calendar{where} ORDER BY trade_date", params).fetchall()
    return [r["trade_date"] for r in rows]


def calendar_bounds(conn: sqlite3.Connection) -> tuple[str | None, str | None]:
    row = conn.execute("SELECT MIN(trade_date) AS lo, MAX(trade_date) AS hi FROM trading_calendar").fetchone()
    return (row["lo"], row["hi"]) if row else (None, None)


def latest_trade_date_on_or_before(conn: sqlite3.Connection, day: str) -> str | None:
    row = conn.execute("SELECT MAX(trade_date) AS d FROM trading_calendar WHERE trade_date <= ?", (day,)).fetchone()
    return row["d"] if row else None


def previous_trade_date(conn: sqlite3.Connection, day: str) -> str | None:
    row = conn.execute("SELECT MAX(trade_date) AS d FROM trading_calendar WHERE trade_date < ?", (day,)).fetchone()
    return row["d"] if row else None


STOCK_BASIC_COLUMNS = (
    "stock_code", "name", "exchange", "board", "list_date", "is_st", "is_delisting",
    "in_universe", "exclude_reason", "total_shares", "float_shares", "industry",
    "source", "snapshot_date", "updated_at",
)


def upsert_stock_basic(conn: sqlite3.Connection, stocks: Iterable[Any]) -> int:
    records = _records(stocks)
    conn.executemany(_upsert_sql("stock_basic", STOCK_BASIC_COLUMNS, ("stock_code",)), records)
    conn.commit()
    return len(records)


def list_stocks(conn: sqlite3.Connection, in_universe_only: bool = False) -> list[dict[str, Any]]:
    where = " WHERE in_universe = 1" if in_universe_only else ""
    rows = conn.execute(f"SELECT * FROM stock_basic{where} ORDER BY stock_code").fetchall()
    return [dict(r) for r in rows]


def count_stocks(conn: sqlite3.Connection) -> dict[str, int]:
    row = conn.execute(
        """
        SELECT COUNT(*) AS total,
               SUM(CASE WHEN in_universe = 1 THEN 1 ELSE 0 END) AS in_universe,
               SUM(CASE WHEN is_st = 1 THEN 1 ELSE 0 END) AS st,
               SUM(CASE WHEN is_delisting = 1 THEN 1 ELSE 0 END) AS delisting
        FROM stock_basic
        """
    ).fetchone()
    return {k: int(row[k] or 0) for k in ("total", "in_universe", "st", "delisting")}


DAILY_COLUMNS = (
    "stock_code", "trade_date", "open", "high", "low", "close", "prev_close", "prev_close_source",
    "volume_shares", "amount_yuan", "amplitude_pct", "pct_change_pct", "change_amount",
    "turnover_rate_pct", "outstanding_share", "is_st", "is_trading", "source", "collected_at",
)
ADJUSTED_COLUMNS = (
    "stock_code", "trade_date", "open", "high", "low", "close", "qfq_factor", "volume_shares",
    "amount_yuan", "turnover_rate_pct", "adjust_type", "source", "collected_at",
)
LIMIT_COLUMNS = (
    "stock_code", "trade_date", "prev_close", "limit_up_price", "limit_down_price", "limit_pct",
    "limit_rule", "computed_is_limit_up", "closed_at_limit", "sealed_limit_up", "hit_limit_up",
    "hit_limit_up_source", "is_limit_up", "is_limit_down", "is_limit_up_source",
    "pool_verified", "close", "pct_change_pct", "source", "computed_at",
    "prev_close_source", "limit_up_source", "limit_down_source", "limit_status",
    "price_conflict", "rule_reason",
)
STATUS_COLUMNS = ("stock_code", "trade_date", "is_trading", "is_st", "source")


def upsert_stock_daily(conn: sqlite3.Connection, rows: Iterable[Any]) -> int:
    """不自动 commit：由调用方在同一事务中与复权/涨停信息一起提交。"""
    recs = _records(rows)
    if recs:
        conn.executemany(_upsert_sql("stock_daily", DAILY_COLUMNS, ("stock_code", "trade_date")), recs)
    return len(recs)


def upsert_stock_daily_adjusted(conn: sqlite3.Connection, rows: Iterable[Any]) -> int:
    recs = _records(rows)
    if recs:
        conn.executemany(_upsert_sql("stock_daily_adjusted", ADJUSTED_COLUMNS, ("stock_code", "trade_date")), recs)
    return len(recs)


def upsert_limit_info(conn: sqlite3.Connection, rows: Iterable[Any]) -> int:
    recs = _records(rows)
    if recs:
        conn.executemany(_upsert_sql("stock_limit_info", LIMIT_COLUMNS, ("stock_code", "trade_date")), recs)
    return len(recs)


def upsert_trade_status(conn: sqlite3.Connection, rows: Iterable[Any]) -> int:
    recs = _records(rows)
    if recs:
        conn.executemany(_upsert_sql("stock_trade_status", STATUS_COLUMNS, ("stock_code", "trade_date")), recs)
    return len(recs)


def get_raw_quotes(conn: sqlite3.Connection, stock_code: str, start: str, end: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM stock_daily WHERE stock_code = ? AND trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (stock_code, start, end),
    ).fetchall()
    return [dict(r) for r in rows]


def get_limit_up_on_date(conn: sqlite3.Connection, trade_date: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT l.stock_code, b.name, l.close, l.pct_change_pct, l.limit_up_price, l.limit_rule
        FROM stock_limit_info l
        JOIN stock_basic b ON b.stock_code = l.stock_code
        WHERE l.trade_date = ? AND l.is_limit_up = 1 AND b.in_universe = 1
        ORDER BY l.stock_code
        """,
        (trade_date,),
    ).fetchall()
    return [dict(r) for r in rows]


RUN_COLUMNS = (
    "run_id", "trade_date", "run_type", "status", "is_full_run", "data_ready", "window_start",
    "window_end", "lookback_days", "target_stocks", "processed_stocks", "succeeded_stocks",
    "failed_stocks", "raw_rows", "adjusted_rows", "limit_rows", "target_date_stocks",
    "target_date_coverage", "provider_raw", "provider_adjusted", "providers_attempted",
    "params_json", "report_path", "error_message", "started_at", "finished_at",
)
_RUN_UPDATABLE = {c for c in RUN_COLUMNS if c not in {"run_id", "started_at"}}


def create_run(conn: sqlite3.Connection, run: Mapping[str, Any]) -> None:
    # 未提供的列走表结构 DEFAULT，避免显式 NULL 违反 NOT NULL
    record = {c: run[c] for c in RUN_COLUMNS if c in run and run[c] is not None}
    cols = ", ".join(record.keys())
    placeholders = ", ".join(f":{c}" for c in record.keys())
    conn.execute(f"INSERT INTO collection_runs ({cols}) VALUES ({placeholders})", record)
    conn.commit()


def update_run(conn: sqlite3.Connection, run_id: str, **fields: Any) -> None:
    invalid = set(fields) - _RUN_UPDATABLE
    if invalid:
        raise ValueError(f"collection_runs 不支持更新字段：{sorted(invalid)}")
    if not fields:
        return
    if "params_json" in fields and not isinstance(fields["params_json"], str):
        fields["params_json"] = json.dumps(fields["params_json"], ensure_ascii=False, default=str)
    assignments = ", ".join(f"{k} = :{k}" for k in fields)
    conn.execute(
        f"UPDATE collection_runs SET {assignments} WHERE run_id = :run_id",
        {**fields, "run_id": run_id},
    )
    conn.commit()


def get_run(conn: sqlite3.Connection, run_id: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM collection_runs WHERE run_id = ?", (run_id,)).fetchone()
    return dict(row) if row else None


def get_latest_run(
    conn: sqlite3.Connection,
    trade_date: str | None = None,
    statuses: Sequence[str] | None = None,
    full_only: bool = False,
) -> dict[str, Any] | None:
    clauses: list[str] = []
    params: list[Any] = []
    if trade_date:
        clauses.append("trade_date = ?")
        params.append(trade_date)
    if statuses:
        clauses.append(f"status IN ({', '.join('?' for _ in statuses)})")
        params.extend(statuses)
    if full_only:
        clauses.append("is_full_run = 1")
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    row = conn.execute(
        f"SELECT * FROM collection_runs{where} ORDER BY started_at DESC, run_id DESC LIMIT 1", params
    ).fetchone()
    return dict(row) if row else None


def list_runs(conn: sqlite3.Connection, limit: int = 20) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM collection_runs ORDER BY started_at DESC, run_id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


def has_successful_full_run(conn: sqlite3.Connection, trade_date: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM collection_runs WHERE trade_date = ? AND status = 'success' "
        "AND is_full_run = 1 AND data_ready = 1 LIMIT 1",
        (trade_date,),
    ).fetchone()
    return row is not None


def add_failures(conn: sqlite3.Connection, failures: Sequence[Mapping[str, Any]]) -> int:
    if not failures:
        return 0
    conn.executemany(
        """
        INSERT INTO collection_failures
            (run_id, stock_code, stage, provider, error_type, error_message, created_at)
        VALUES (:run_id, :stock_code, :stage, :provider, :error_type, :error_message, :created_at)
        """,
        list(failures),
    )
    conn.commit()
    return len(failures)


def list_failures(conn: sqlite3.Connection, run_id: str) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM collection_failures WHERE run_id = ? ORDER BY id", (run_id,)).fetchall()
    return [dict(r) for r in rows]


QUALITY_COLUMNS = (
    "run_id", "trade_date", "stock_code", "check_name", "severity", "passed",
    "metric_value", "expected", "message", "created_at",
)


def replace_quality_logs(conn: sqlite3.Connection, run_id: str, logs: Sequence[Mapping[str, Any]]) -> int:
    cols = ", ".join(QUALITY_COLUMNS)
    placeholders = ", ".join(f":{c}" for c in QUALITY_COLUMNS)
    with conn:
        conn.execute("DELETE FROM data_quality_logs WHERE run_id = ?", (run_id,))
        if logs:
            conn.executemany(
                f"INSERT INTO data_quality_logs ({cols}) VALUES ({placeholders})", list(logs)
            )
    return len(logs)


def table_count(conn: sqlite3.Connection, table: str) -> int:
    allowed = {
        "trading_calendar", "stock_basic", "stock_daily", "stock_daily_adjusted",
        "stock_limit_info", "stock_trade_status", "limit_up_pool", "limit_up_pool_fetches",
        "collection_runs", "collection_failures", "data_quality_logs",
        "stock_status_history", "limit_up_seal_records",
        "watchlist", "app_settings",
        "daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals",
    }
    if table not in allowed:
        raise ValueError(f"未知表名：{table}")
    return int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])


def source_counts(conn: sqlite3.Connection, table: str, start: str | None = None, end: str | None = None) -> dict[str, int]:
    allowed = {"stock_daily", "stock_daily_adjusted", "stock_limit_info", "stock_trade_status"}
    if table not in allowed:
        raise ValueError(f"表 {table} 不支持来源统计")
    clauses: list[str] = []
    params: list[Any] = []
    if start:
        clauses.append("trade_date >= ?")
        params.append(start)
    if end:
        clauses.append("trade_date <= ?")
        params.append(end)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = conn.execute(f"SELECT source, COUNT(*) AS n FROM {table}{where} GROUP BY source", params).fetchall()
    return {r["source"]: int(r["n"]) for r in rows}


def market_date_range(conn: sqlite3.Connection) -> tuple[str | None, str | None]:
    row = conn.execute("SELECT MIN(trade_date) AS lo, MAX(trade_date) AS hi FROM stock_daily_adjusted").fetchone()
    if not row or row["lo"] is None:
        row = conn.execute("SELECT MIN(trade_date) AS lo, MAX(trade_date) AS hi FROM stock_daily").fetchone()
    return row["lo"], row["hi"]


def count_limit_up_on_date(conn: sqlite3.Connection, trade_date: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM stock_limit_info WHERE trade_date = ? AND is_limit_up = 1", (trade_date,)
    ).fetchone()
    return int(row[0])


