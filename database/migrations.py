# -*- coding: utf-8 -*-
"""数据库迁移：V1.0 (schema v2) -> V1.1 (schema v3)。

迁移内容：
1. stock_limit_info 增加 closed_at_limit / sealed_limit_up / hit_limit_up / hit_limit_up_source 并回填；
2. 新建 stock_status_history 并回填窗口内逐日历史股票状态；
3. 新建 limit_up_seal_records 并回填涨停封板/炸板/回封记录。
迁移幂等，可重复执行。
"""
from __future__ import annotations

import sqlite3
from typing import Any

from config import SCHEMA_VERSION
from database.db import ensure_schema_objects
from database.seal_records import refresh_limit_up_seal_records
from database.status_history import refresh_stock_status_history
from utils import now_iso


def backfill_limit_up_columns(conn: sqlite3.Connection) -> dict[str, int]:
    """回填 V1.1 三口径字段（仅处理可确定的旧数据）。"""
    with conn:
        cur1 = conn.execute(
            "UPDATE stock_limit_info SET closed_at_limit = computed_is_limit_up "
            "WHERE closed_at_limit IS NULL AND computed_is_limit_up IS NOT NULL"
        )
        cur2 = conn.execute(
            "UPDATE stock_limit_info SET hit_limit_up = closed_at_limit, "
            "hit_limit_up_source = COALESCE(hit_limit_up_source, 'close_at_limit_rule') "
            "WHERE hit_limit_up IS NULL AND closed_at_limit IS NOT NULL"
        )
        cur3 = conn.execute(
            "UPDATE stock_limit_info SET sealed_limit_up = is_limit_up "
            "WHERE pool_verified = 1 AND sealed_limit_up IS NULL AND is_limit_up IN (0, 1)"
        )
        # 未校验日期 sealed_limit_up 必须保持 NULL（已经在列定义上允许 NULL）
        conn.execute(
            "UPDATE stock_limit_info SET hit_limit_up_source = 'close_at_limit_rule' "
            "WHERE hit_limit_up IS NOT NULL AND hit_limit_up_source IS NULL"
        )
    return {"closed_at_limit": cur1.rowcount, "hit_limit_up": cur2.rowcount,
            "sealed_limit_up": cur3.rowcount}


def migrate_to_v3(
    conn: sqlite3.Connection,
    previous_version: int | None = None,
    force_refresh_history: bool = False,
) -> dict[str, Any]:
    """执行 schema v3 迁移；支持从任意旧版本升级。"""
    stats: dict[str, Any] = {"previous_version": previous_version, "target_version": SCHEMA_VERSION}
    ensure_schema_objects(conn)
    conn.commit()
    stats["limit_info_backfill"] = backfill_limit_up_columns(conn)
    should_build_history = force_refresh_history or previous_version is None or previous_version < SCHEMA_VERSION
    if should_build_history:
        stats["status_history"] = refresh_stock_status_history(conn)
        stats["seal_records"] = refresh_limit_up_seal_records(conn)
    stats["migrated_at"] = now_iso()
    return stats


def migrate_to_v4(
    conn: sqlite3.Connection,
    previous_version: int | None = None,
    force_refresh_history: bool = True,
) -> dict[str, Any]:
    """V1.1 (v3) -> V1.2 (v4)：
    - 新增 watchlist / app_settings 表（由 ensure_schema_objects 创建）；
    - 按“历史 ST 不得用当前快照冒充”的新规则重建 stock_status_history。
    """
    stats: dict[str, Any] = {"previous_version": previous_version, "target_version": SCHEMA_VERSION}
    ensure_schema_objects(conn)
    conn.commit()
    # v4 迁移必须按严格历史 ST 规则重建状态表；重复执行幂等
    if force_refresh_history or previous_version is None or previous_version < 4:
        stats["status_history"] = refresh_stock_status_history(conn)
    stats["migrated_at"] = now_iso()
    return stats


def migrate_database(
    conn: sqlite3.Connection,
    previous_version: int | None = None,
    force_refresh_history: bool = False,
) -> dict[str, Any]:
    """统一迁移入口：任意旧版本 -> 当前 SCHEMA_VERSION。"""
    prev = previous_version
    if prev is None:
        from database.db import get_schema_version
        prev = get_schema_version(conn)
    result: dict[str, Any] = {"previous_version": prev, "target_version": SCHEMA_VERSION, "steps": {}}
    if prev < 3:
        result["steps"]["v3"] = migrate_to_v3(conn, previous_version=prev, force_refresh_history=force_refresh_history)
    if prev < 4 or force_refresh_history:
        result["steps"]["v4"] = migrate_to_v4(conn, previous_version=prev, force_refresh_history=True)
    if prev < 5 or force_refresh_history:
        result["steps"]["v5"] = migrate_to_v5(conn, previous_version=prev)
    result["migrated_at"] = now_iso()
    return result


def migrate_to_v5(
    conn: sqlite3.Connection,
    previous_version: int | None = None,
) -> dict[str, Any]:
    """V1.2 v4 -> v5：每日自动更新相关表（daily_job_runs / daily_job_steps /
    daily_screen_results / daily_history_signals）；仅建表，不改动既有数据。"""
    stats: dict[str, Any] = {"previous_version": previous_version, "target_version": SCHEMA_VERSION}
    ensure_schema_objects(conn)
    conn.commit()
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    stats["daily_tables"] = sorted(t for t in (
        "daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals") if t in tables)
    stats["migrated_at"] = now_iso()
    return stats
