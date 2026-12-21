# -*- coding: utf-8 -*-
"""V1.2 个人数据仓储：自选股票 watchlist 与个人默认筛选参数 app_settings。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Mapping

from config import SCREEN_DEFAULT
from strategies.screening import normalize_screen_params
from utils import normalize_stock_code, now_iso

SCREEN_PARAMS_KEY = "screen_params"


# ---------------------------- 自选股票 watchlist ----------------------------
def list_watchlist(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT stock_code, added_at, note FROM watchlist ORDER BY added_at DESC, stock_code").fetchall()
    return [{"stock_code": r["stock_code"], "added_at": r["added_at"], "note": r["note"]} for r in rows]


def get_watchlist_item(conn: sqlite3.Connection, stock_code: str) -> dict[str, Any] | None:
    code = normalize_stock_code(stock_code)
    r = conn.execute("SELECT stock_code, added_at, note FROM watchlist WHERE stock_code = ?", (code,)).fetchone()
    return None if r is None else {"stock_code": r["stock_code"], "added_at": r["added_at"], "note": r["note"]}


def add_or_update_watchlist(conn: sqlite3.Connection, stock_code: str, note: str | None = None) -> dict[str, Any]:
    code = normalize_stock_code(stock_code)
    exists = conn.execute("SELECT 1 FROM stock_basic WHERE stock_code = ?", (code,)).fetchone()
    if exists is None:
        raise ValueError(f"股票代码 {code} 不在股票基础表中，无法加入自选")
    if note is not None:
        note = str(note).strip()[:500] or None
    now = now_iso()
    existing = conn.execute("SELECT stock_code, added_at, note FROM watchlist WHERE stock_code = ?", (code,)).fetchone()
    if existing is None:
        conn.execute("INSERT INTO watchlist (stock_code, added_at, note) VALUES (?, ?, ?)", (code, now, note))
    else:
        # 修改备注时保留原 added_at；note 为 None 表示不修改备注
        if note is not None:
            conn.execute("UPDATE watchlist SET note = ? WHERE stock_code = ?", (note, code))
    conn.commit()
    return get_watchlist_item(conn, code)  # type: ignore[return-value]


def remove_watchlist(conn: sqlite3.Connection, stock_code: str) -> bool:
    code = normalize_stock_code(stock_code)
    cur = conn.execute("DELETE FROM watchlist WHERE stock_code = ?", (code,))
    conn.commit()
    return cur.rowcount > 0


# ---------------------------- 个人设置 app_settings ----------------------------
def get_setting(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM app_settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row is not None else default


def set_setting(conn: sqlite3.Connection, key: str, value: str) -> None:
    now = now_iso()
    conn.execute(
        "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        (key, value, now),
    )
    conn.commit()


def delete_setting(conn: sqlite3.Connection, key: str) -> None:
    conn.execute("DELETE FROM app_settings WHERE key = ?", (key,))
    conn.commit()


def load_screen_defaults(conn: sqlite3.Connection) -> dict[str, Any] | None:
    raw = get_setting(conn, SCREEN_PARAMS_KEY)
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, Mapping):
        return None
    try:
        return normalize_screen_params(parsed)
    except ValueError:
        return None


def effective_screen_defaults(conn: sqlite3.Connection) -> tuple[dict[str, Any], str]:
    """返回 (当前生效默认参数, 来源)；来源为 saved 或 builtin。"""
    saved = load_screen_defaults(conn)
    if saved is not None:
        return saved, "saved"
    return normalize_screen_params(SCREEN_DEFAULT), "builtin"


def save_screen_defaults(conn: sqlite3.Connection, params: Mapping[str, Any]) -> dict[str, Any]:
    normalized = normalize_screen_params(params)
    set_setting(conn, SCREEN_PARAMS_KEY, json.dumps(normalized, ensure_ascii=False, sort_keys=True))
    return normalized


def reset_screen_defaults(conn: sqlite3.Connection) -> dict[str, Any]:
    delete_setting(conn, SCREEN_PARAMS_KEY)
    return normalize_screen_params(SCREEN_DEFAULT)
