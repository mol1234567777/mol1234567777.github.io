# -*- coding: utf-8 -*-
"""通用工具函数（纯标准库，无项目内部依赖）。"""
from __future__ import annotations

import csv
import json
import logging
import math
import os
import re
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

from config import BOARD_MAIN, MAIN_BOARD_CODE_PREFIXES, SHANGHAI_TZ

logger = logging.getLogger("astock")


def now_shanghai() -> datetime:
    return datetime.now(SHANGHAI_TZ)


def now_iso() -> str:
    return now_shanghai().isoformat(timespec="seconds")


def to_iso_date(value: Any) -> str | None:
    """把 date / datetime / Timestamp / 字符串统一为 YYYY-MM-DD。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and math.isnan(value):
        return None
    if hasattr(value, "to_pydatetime"):
        try:
            return value.to_pydatetime().date().isoformat()
        except Exception:  # pragma: no cover
            pass
    text = str(value).strip()
    if not text or text.lower() in {"nat", "nan", "none", "null"}:
        return None
    m = re.match(r"^(\d{4})[-/](\d{1,2})[-/](\d{1,2})", text)
    if m:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
    m = re.match(r"^(\d{4})(\d{2})(\d{2})$", text)
    if m:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat()
    raise ValueError(f"无法解析日期：{value!r}")


def compact_date(iso_date: str) -> str:
    return iso_date.replace("-", "")


def normalize_stock_code(raw: Any) -> str:
    if raw is None:
        raise ValueError("股票代码为空")
    text = str(raw).strip()
    m = re.search(r"(\d{6})", text)
    if not m:
        raise ValueError(f"无法识别的股票代码：{raw!r}")
    return m.group(1)


def exchange_of_code(code: str) -> str:
    code = normalize_stock_code(code)
    if code.startswith("6"):
        return "SH"
    if code.startswith(("0", "3")):
        return "SZ"
    if code.startswith(("4", "8", "9")):
        return "BJ"
    raise ValueError(f"无法判断交易所：{code}")


def is_main_board_code(code: Any) -> bool:
    try:
        c = normalize_stock_code(code)
    except ValueError:
        return False
    if not c.startswith(MAIN_BOARD_CODE_PREFIXES):
        return False
    return exchange_of_code(c) in {"SH", "SZ"}


def to_baostock_code(code: str) -> str:
    c = normalize_stock_code(code)
    return f"{exchange_of_code(c).lower()}.{c}"


def to_sina_symbol(code: str) -> str:
    c = normalize_stock_code(code)
    return f"{exchange_of_code(c).lower()}{c}"


def safe_float(value: Any) -> float | None:
    if value is None:
        return None
    tv = type(value)
    if tv is float:
        return value if math.isfinite(value) else None
    if tv is int:
        return float(value)
    if tv is bool:
        return float(value)
    if isinstance(value, (int, float)):
        f = float(value)
        return f if math.isfinite(f) else None
    text = str(value).strip().replace(",", "").replace("%", "")
    if text == "" or text.lower() in {"nan", "none", "null", "nat", "--", "-"}:
        return None
    try:
        f = float(text)
    except ValueError:
        return None
    return f if math.isfinite(f) else None


def round_or_none(value: float | None, ndigits: int) -> float | None:
    return None if value is None else round(float(value), ndigits)


def safe_int_bool(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y"}:
        return 1
    if text in {"0", "false", "no", "n"}:
        return 0
    f = safe_float(value)
    return None if f is None else int(f != 0)


def chunk_list(items: Sequence[Any], n_chunks: int) -> list[list[Any]]:
    """把列表尽量均匀切成 n_chunks 份（轮询分配）。"""
    n_chunks = max(1, min(n_chunks, len(items) or 1))
    parts: list[list[Any]] = [[] for _ in range(n_chunks)]
    for idx, item in enumerate(items):
        parts[idx % n_chunks].append(item)
    return [p for p in parts if p]


def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="") as fh:
            fh.write(text)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def atomic_write_json(path: Path, payload: Any) -> None:
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def atomic_write_csv(path: Path, header: Sequence[str], rows: Sequence[Sequence[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name, suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8-sig", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(list(header))
            writer.writerows(rows)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def normalize_name(raw: Any) -> str:
    if raw is None:
        return ""
    text = str(raw).replace("　", " ").strip()
    return re.sub(r"\s+", "", text)


def is_st_name(name: str) -> bool:
    return "ST" in name.upper()


def is_delisting_name(name: str) -> bool:
    return "退" in name


__all__ = [name for name in dir() if not name.startswith("_")]
