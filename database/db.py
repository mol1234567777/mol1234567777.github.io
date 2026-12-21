# -*- coding: utf-8 -*-
"""数据库连接、schema 初始化与迁移入口。"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from config import SCHEMA_VERSION
from database.schema import SCHEMA_SQL, STOCK_LIMIT_INFO_V3_COLUMNS


def get_connection(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, ddl: str) -> None:
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")


def get_schema_version(conn: sqlite3.Connection) -> int:
    row = conn.execute("PRAGMA user_version").fetchone()
    return int(row[0]) if row else 0


def ensure_schema_objects(conn: sqlite3.Connection) -> None:
    """创建表/索引并补齐旧库缺失列（不执行数据回填）。"""
    conn.executescript(SCHEMA_SQL)
    for column, ddl in STOCK_LIMIT_INFO_V3_COLUMNS.items():
        _ensure_column(conn, "stock_limit_info", column, ddl)
    # 旧版 stock_trade_status 兼容（v1 -> v2）
    _ensure_column(conn, "stock_limit_info", "computed_is_limit_up", "INTEGER")
    _ensure_column(conn, "stock_limit_info", "is_limit_up_source", "TEXT")
    _ensure_column(conn, "stock_limit_info", "pool_verified", "INTEGER NOT NULL DEFAULT 0")


def init_db(db_path: str | Path, run_migrations: bool = True) -> sqlite3.Connection:
    conn = get_connection(db_path)
    try:
        ensure_schema_objects(conn)
        conn.commit()
        current = get_schema_version(conn)
        if run_migrations and current < SCHEMA_VERSION:
            from database.migrations import migrate_database
            migrate_database(conn, previous_version=current)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.commit()
        return conn
    except Exception:
        conn.close()
        raise


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
