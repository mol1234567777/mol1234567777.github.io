# -*- coding: utf-8 -*-
"""A股「游资票」历史复盘数据集：龙虎榜历史收集、长周期K线、上涨起点与见顶转折点识别。

数据来源（均为公开官方/财经数据接口）：
- 新浪财经龙虎榜每日详情（交易所龙虎榜披露数据转载）：上榜股票、原因、收盘价、对应值、成交量额；
- 腾讯证券日频K线（不复权 + 前复权）：用于识别上涨区间起点、见顶转折点及后续走势。

产物默认写入 <data_dir>/hot_money/：
- hot_money.db：SQLite（lhb_records / lhb_fetches / stocks / kline_daily / episodes）；
- hot_money_stocks.csv、hot_money_episodes.csv、hot_money_kline.csv.gz；
- summary.json；根目录 游资票复盘.html（由 build_hot_money_html 生成）。
"""
from __future__ import annotations

import base64
import csv
import gzip
import io
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import requests
from bs4 import BeautifulSoup

from config import make_settings
from utils import now_iso, safe_float

logger = logging.getLogger("astock")

DEFAULT_LHB_START = "2024-01-01"
DEFAULT_LHB_END = "2026-12-15"
DEFAULT_KLINE_START = "2023-01-01"
DEFAULT_KLINE_END = "2026-12-15"

LHB_URL = "https://vip.stock.finance.sina.com.cn/q/go.php/vInvestConsult/kind/lhb/index.phtml"
TX_KLINE_URL = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get"
SEAT_URL = "https://vip.stock.finance.sina.com.cn/q/api/jsonp.php/var%20details=/InvestConsultService.getLHBComBSData"

_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"

# 上涨/活跃类龙虎榜上榜原因关键词（用于区分上涨炒作与下跌/其他）
_UP_REASON_KEYWORDS = (
    "涨幅偏离", "涨幅达到", "连续三个交易日内，涨幅", "连续三个交易日内涨幅",
    "换手率", "振幅", "无价格涨跌幅限制", "盘中换手", "当日涨幅",
)
_DOWN_REASON_KEYWORDS = ("跌幅偏离", "跌幅达到", "连续三个交易日内，跌幅", "连续三个交易日内跌幅")
_NAME_ST_RE = re.compile(r"ST|\*ST|退", re.IGNORECASE)

# 新浪龙虎榜页面中创业板/科创板/ST/北交所部分表单没有标题文字，按详情类型编号兜底规范化上榜原因
_DETAIL_TYPE_REASON = {
    "01": "涨幅偏离值达7%的证券",
    "02": "跌幅偏离值达7%的证券",
    "03": "振幅值达15%的证券",
    "04": "换手率达20%的证券",
    "05": "连续三个交易日内，涨幅偏离值累计达20%的证券",
    "06": "连续三个交易日内，跌幅偏离值累计达20%的证券",
    "24": "连续三个交易日内，涨幅偏离值累计达到12%的ST证券、*ST证券",
    "25": "连续三个交易日内，跌幅偏离值累计达到12%的ST证券、*ST证券",
    "33": "退市整理的证券",
    "34": "日涨幅达到15%的证券（创业板/科创板）",
    "35": "日跌幅达到15%的证券（创业板/科创板）",
    "37": "日换手率达到30%的证券（创业板/科创板）",
    "38": "连续三个交易日内，涨幅偏离值累计达到30%的证券（创业板/科创板）",
}

# 腾讯K线：字段下标 [date, open, close, high, low, volume, 保留, turnover, amount]
_TX_FIELDS = (0, 1, 2, 3, 4, 5, 7, 8)

HOT_DB_SCHEMA = """
CREATE TABLE IF NOT EXISTS excluded_stocks (
    stock_code TEXT PRIMARY KEY,
    stock_name TEXT,
    reason TEXT NOT NULL,
    first_seen TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lhb_fetches (
    trade_date TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lhb_records (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    reason TEXT NOT NULL,
    reason_type TEXT NOT NULL DEFAULT 'other',
    detail_type TEXT,
    close REAL,
    indicator_value REAL,
    volume_wan REAL,
    amount_wan REAL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code, reason, detail_type)
);
CREATE INDEX IF NOT EXISTS idx_lhb_code_date ON lhb_records(stock_code, trade_date);
CREATE INDEX IF NOT EXISTS idx_lhb_date ON lhb_records(trade_date);

CREATE TABLE IF NOT EXISTS stocks (
    stock_code TEXT PRIMARY KEY,
    stock_name TEXT,
    board TEXT,
    lhb_days INTEGER NOT NULL DEFAULT 0,
    lhb_records INTEGER NOT NULL DEFAULT 0,
    up_lhb_days INTEGER NOT NULL DEFAULT 0,
    first_lhb_date TEXT,
    last_lhb_date TEXT,
    top_reasons TEXT,
    is_hot_money INTEGER NOT NULL DEFAULT 0,
    episode_count INTEGER NOT NULL DEFAULT 0,
    best_gain_pct REAL,
    best_episode_start TEXT,
    best_episode_peak TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kline_fetches (
    stock_code TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    rows INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kline_daily (
    stock_code TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL,
    volume REAL, amount REAL, turnover_pct REAL,
    qfq_open REAL, qfq_high REAL, qfq_low REAL, qfq_close REAL,
    pct_change_pct REAL,
    source TEXT NOT NULL DEFAULT 'tencent',
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date)
);
CREATE INDEX IF NOT EXISTS idx_kline_date ON kline_daily(trade_date);

CREATE TABLE IF NOT EXISTS episodes (
    episode_id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    start_date TEXT NOT NULL,
    start_price REAL,
    start_close REAL,
    breakout_date TEXT,
    breakout_price REAL,
    peak_date TEXT NOT NULL,
    peak_price REAL,
    peak_close REAL,
    turn_date TEXT,
    turn_price REAL,
    turn_reason TEXT,
    gain_pct REAL,
    days_to_peak INTEGER,
    limit_up_days INTEGER,
    max_daily_gain_pct REAL,
    lhb_count INTEGER,
    lhb_dates TEXT,
    strong_lhb_count INTEGER DEFAULT 0,
    max_consecutive_limit_days INTEGER DEFAULT 0,
    max_10d_gain_pct REAL,
    start_volume_ratio REAL,
    start_turnover_pct REAL,
    peak_volume_ratio REAL,
    breakout_vol_ratio5 REAL,
    peak_vol_ratio5 REAL,
    turn_vol_ratio5 REAL,
    max_vol_ratio5 REAL,
    max_vol_date TEXT,
    high_vol_days INTEGER DEFAULT 0,
    shrink_vol_days INTEGER DEFAULT 0,
    peak_turnover_pct REAL,
    peak_day_change_pct REAL,
    peak_upper_shadow_pct REAL,
    post_peak_drawdown_pct REAL,
    post_peak_20d_return_pct REAL,
    top_pattern TEXT,
    start_pattern TEXT,
    tags TEXT,
    updated_at TEXT NOT NULL,
    UNIQUE (stock_code, start_date, peak_date)
);
CREATE INDEX IF NOT EXISTS idx_episode_stock ON episodes(stock_code);
CREATE INDEX IF NOT EXISTS idx_episode_peak ON episodes(peak_date);
"""


# ------------------------------------------------------------------ utils
def hot_money_dir(settings: Any) -> Path:
    p = Path(settings.data_dir) / "hot_money"
    p.mkdir(parents=True, exist_ok=True)
    return p


def init_hot_db(db_path: str | Path) -> sqlite3.Connection:
    p = Path(db_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    conn.executescript(HOT_DB_SCHEMA)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(episodes)").fetchall()}
    for col, ddl in (("strong_lhb_count", "INTEGER DEFAULT 0"),
                     ("max_consecutive_limit_days", "INTEGER DEFAULT 0"),
                     ("max_10d_gain_pct", "REAL"),
                     ("breakout_vol_ratio5", "REAL"),
                     ("peak_vol_ratio5", "REAL"),
                     ("turn_vol_ratio5", "REAL"),
                     ("max_vol_ratio5", "REAL"),
                     ("max_vol_date", "TEXT"),
                     ("high_vol_days", "INTEGER DEFAULT 0"),
                     ("shrink_vol_days", "INTEGER DEFAULT 0")):
        if col not in cols:
            conn.execute(f"ALTER TABLE episodes ADD COLUMN {col} {ddl}")
    conn.commit()
    return conn


def _tx_symbol(code: str) -> str:
    code = str(code).strip().zfill(6)
    if code.startswith(("60", "68", "90")):
        return "sh" + code
    if code.startswith(("00", "30", "20")):
        return "sz" + code
    return code


def normalize_board(code: str) -> str:
    if code.startswith("68"):
        return "科创板"
    if code.startswith("30"):
        return "创业板"
    if code.startswith("60"):
        return "沪市主板"
    if code.startswith("00"):
        return "深市主板"
    return "其他"


def is_a_share_main_gem_star(code: str) -> bool:
    return bool(re.match(r"^(60|68|00|30)\d{4}$", code))


def is_hs_main_board(code: str) -> bool:
    """沪深主板：沪市 60、深市 00；排除创业板 30、科创板 68、北交所等。"""
    return bool(re.match(r"^(60|00)\d{4}$", str(code)))


def is_st_or_delisting_name(name: str | None) -> bool:
    return bool(_NAME_ST_RE.search(str(name or "")))


def classify_lhb_reason(reason: str) -> str:
    reason = reason or ""
    if "退市整理" in reason:
        return "delisting"
    if any(k in reason for k in _DOWN_REASON_KEYWORDS):
        if not any(k in reason for k in _UP_REASON_KEYWORDS):
            return "down"
    if any(k in reason for k in _UP_REASON_KEYWORDS):
        return "up"
    return "other"


# ------------------------------------------------------------------ 龙虎榜
_LHB_TLS = threading.local()


def _http_session() -> requests.Session:
    s = getattr(_LHB_TLS, "session", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": _UA, "Referer": "https://vip.stock.finance.sina.com.cn/"})
        _LHB_TLS.session = s
    return s


def parse_lhb_html(html: str, trade_date: str, fetched_at: str | None = None) -> list[dict[str, Any]]:
    """解析新浪财经龙虎榜每日详情页，返回上榜记录（含指标类型/原因）。"""
    ts = fetched_at or now_iso()
    soup = BeautifulSoup(html, "lxml")
    container = soup.find("div", {"class": "list"})
    if container is None:
        return []
    out: dict[tuple[str, str, str], dict[str, Any]] = {}
    for table in container.find_all("table", {"class": "list_table"}):
        trs = table.find_all("tr")
        reason = ""
        for tr in trs:
            tds = tr.find_all("td")
            if len(tds) == 1 and not reason:
                txt = tds[0].get_text(" ", strip=True)
                if txt:
                    reason = txt
                continue
            if len(tds) != 8:
                continue
            text0 = tds[0].get_text(strip=True)
            code = tds[1].get_text(strip=True)
            if not text0.isdigit() or not re.match(r"^\d{6}$", code):
                continue
            name = tds[2].get_text(" ", strip=True)
            close = safe_float(tds[3].get_text(strip=True))
            value = safe_float(tds[4].get_text(strip=True))
            vol = safe_float(tds[5].get_text(strip=True))
            amt = safe_float(tds[6].get_text(strip=True))
            onclick = ""
            a = tds[7].find("a")
            if a is not None:
                onclick = a.get("onclick") or ""
            m = re.search(r"showDetail\(\s*'([^']+)'", onclick)
            detail_type = m.group(1) if m else ""
            # 表格无 caption 时尝试从表头或后续隐藏行取原因：用表首行 head 文本兜底
            reason_text = reason or ""
            if not reason_text:
                reason_text = _DETAIL_TYPE_REASON.get(detail_type, "")
            if not reason_text:
                reason_text = f"其他龙虎榜原因({detail_type or '未知'})"
            # 同一表格/原因的同一股票只保留一条（避免嵌套重复）
            out[(trade_date, code, reason_text)] = {
                "trade_date": trade_date, "stock_code": code, "stock_name": name,
                "reason": reason_text, "reason_type": classify_lhb_reason(reason_text),
                "detail_type": detail_type, "close": close, "indicator_value": value,
                "volume_wan": vol, "amount_wan": amt, "fetched_at": ts,
            }
    return list(out.values())


def fetch_lhb_date(trade_date: str, retries: int = 3, timeout: float = 25.0) -> list[dict[str, Any]]:
    """抓取单个交易日龙虎榜详情（线程安全）。失败抛出异常由调用方记录。"""
    params = {"tradedate": trade_date}
    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            resp = _http_session().get(LHB_URL, params=params, timeout=timeout)
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}")
            if resp.encoding:
                resp.encoding = resp.apparent_encoding or "utf-8"
            rows = parse_lhb_html(resp.text, trade_date)
            return rows
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(1.5 * (attempt + 1))
    assert last_exc is not None
    raise last_exc


def _save_lhb_rows(conn: sqlite3.Connection, trade_date: str, rows: Sequence[Mapping[str, Any]]) -> None:
    """只保存沪深主板（60/00）且非 ST/退市整理的龙虎榜记录；ST 股永久记录在 excluded_stocks 中。"""
    ts = now_iso()
    excluded_existing = {r[0] for r in conn.execute("SELECT stock_code FROM excluded_stocks").fetchall()}
    kept: list[dict[str, Any]] = []
    newly_excluded: list[dict[str, Any]] = []
    for row in rows:
        code = str(row.get("stock_code") or "")
        name = row.get("stock_name") or ""
        if not is_hs_main_board(code):
            continue
        if is_st_or_delisting_name(name):
            if code not in excluded_existing:
                newly_excluded.append({"stock_code": code, "stock_name": name,
                                       "reason": f"ST/退市名称：{name}", "first_seen": trade_date})
                excluded_existing.add(code)
            continue
        if code in excluded_existing:
            continue
        kept.append(dict(row))
    with conn:
        if newly_excluded:
            conn.executemany(
                """
                INSERT OR IGNORE INTO excluded_stocks (stock_code, stock_name, reason, first_seen)
                VALUES (:stock_code, :stock_name, :reason, :first_seen)
                """, newly_excluded)
        conn.execute("DELETE FROM lhb_records WHERE trade_date = ?", (trade_date,))
        if kept:
            conn.executemany(
                """
                INSERT OR REPLACE INTO lhb_records
                    (trade_date, stock_code, stock_name, reason, reason_type, detail_type,
                     close, indicator_value, volume_wan, amount_wan, fetched_at)
                VALUES (:trade_date, :stock_code, :stock_name, :reason, :reason_type, :detail_type,
                        :close, :indicator_value, :volume_wan, :amount_wan, :fetched_at)
                """, kept)
        conn.execute(
            """
            INSERT INTO lhb_fetches (trade_date, status, row_count, error, fetched_at)
            VALUES (?, 'ok', ?, NULL, ?)
            ON CONFLICT(trade_date) DO UPDATE SET status='ok', row_count=excluded.row_count,
                error=NULL, fetched_at=excluded.fetched_at
            """,
            (trade_date, len(kept), ts),
        )


def collect_lhb_history(
    conn: sqlite3.Connection,
    start_date: str = DEFAULT_LHB_START,
    end_date: str = DEFAULT_LHB_END,
    workers: int = 8,
    force: bool = False,
    progress_callback: Any | None = None,
    calendar_db: str | Path | None = None,
) -> dict[str, Any]:
    """增量收集指定日期范围的龙虎榜每日数据；已成功的日期默认跳过，可断点续跑。"""
    if calendar_db:
        cal_conn = sqlite3.connect(str(calendar_db), timeout=30.0)
        try:
            dates = [r[0] for r in cal_conn.execute(
                "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
                (start_date, end_date)).fetchall()]
        finally:
            cal_conn.close()
    else:
        dates = [r[0] for r in conn.execute(
            "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
            (start_date, end_date)).fetchall()]
    if not dates:
        raise RuntimeError(f"交易日历中无 {start_date}~{end_date} 交易日数据")
    done = set()
    if not force:
        done = {r[0] for r in conn.execute(
            "SELECT trade_date FROM lhb_fetches WHERE status='ok' AND trade_date BETWEEN ? AND ?",
            (start_date, end_date)).fetchall()}
    todo = [d for d in dates if d not in done]
    stats = {"total_dates": len(dates), "already_done": len(done), "fetched": 0, "failed": 0,
             "rows": 0, "failed_dates": []}
    if not todo:
        return stats
    logger.info("龙虎榜历史收集：共 %s 个交易日，跳过已完成 %s，待抓取 %s（workers=%s）",
                len(dates), len(done), len(todo), workers)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(todo)))) as executor:
        futs = {executor.submit(fetch_lhb_date, d): d for d in todo}
        processed = 0
        for fut in as_completed(futs):
            d = futs[fut]
            processed += 1
            try:
                rows = fut.result()
                _save_lhb_rows(conn, d, rows)
                stats["fetched"] += 1
                stats["rows"] += len(rows)
            except Exception as exc:  # noqa: BLE001
                stats["failed"] += 1
                err = f"{type(exc).__name__}: {exc}"
                stats["failed_dates"].append({"date": d, "error": err[:200]})
                with conn:
                    conn.execute(
                        """
                        INSERT INTO lhb_fetches (trade_date, status, row_count, error, fetched_at)
                        VALUES (?, 'failed', 0, ?, ?)
                        ON CONFLICT(trade_date) DO UPDATE SET status='failed', error=excluded.error,
                            fetched_at=excluded.fetched_at
                        """, (d, err[:500], now_iso()))
            if processed % 20 == 0 or processed == len(todo):
                elapsed = time.time() - t0
                rate = processed / elapsed if elapsed > 0 else 0
                eta = (len(todo) - processed) / rate if rate > 0 else 0
                logger.info("龙虎榜进度 %s/%s（成功 %s，失败 %s，记录 %s 行）| 已用 %.0fs | 预计剩余 %.0fs",
                            processed, len(todo), stats["fetched"], stats["failed"], stats["rows"],
                            elapsed, eta)
                if progress_callback:
                    try:
                        progress_callback(processed=processed, total=len(todo), stats=dict(stats))
                    except Exception:  # noqa: BLE001
                        pass
    return stats


def aggregate_lhb_stocks(conn: sqlite3.Connection) -> int:
    """根据 lhb_records 生成 A 股个股龙虎榜汇总（stocks 表）。"""
    excluded = {r[0] for r in conn.execute("SELECT stock_code FROM excluded_stocks").fetchall()}
    rows = conn.execute(
        "SELECT trade_date, stock_code, stock_name, reason, reason_type FROM lhb_records "
        "ORDER BY stock_code, trade_date").fetchall()
    by_code: dict[str, dict[str, Any]] = {}
    for r in rows:
        code = r["stock_code"]
        if not is_hs_main_board(code) or code in excluded or is_st_or_delisting_name(r["stock_name"]):
            continue
        item = by_code.setdefault(code, {
            "stock_code": code, "stock_name": r["stock_name"] or code,
            "board": normalize_board(code), "dates": set(), "up_dates": set(),
            "records": 0, "reasons": Counter(), "last_name": r["stock_name"] or code,
        })
        item["dates"].add(r["trade_date"])
        item["records"] += 1
        if r["reason_type"] == "up":
            item["up_dates"].add(r["trade_date"])
        if r["reason"]:
            item["reasons"][r["reason"]] += 1
        # 保留最近一次名称
        if r["stock_name"]:
            item["last_name"] = r["stock_name"]
    ts = now_iso()
    with conn:
        conn.execute("DELETE FROM stocks")
        params = []
        for code, item in sorted(by_code.items()):
            dates = sorted(item["dates"])
            top_reasons = "; ".join(f"{k}({v})" for k, v in item["reasons"].most_common(4))
            params.append({
                "stock_code": code, "stock_name": item["last_name"], "board": item["board"],
                "lhb_days": len(dates), "lhb_records": item["records"],
                "up_lhb_days": len(item["up_dates"]), "first_lhb_date": dates[0] if dates else None,
                "last_lhb_date": dates[-1] if dates else None, "top_reasons": top_reasons,
                "updated_at": ts,
            })
        conn.executemany(
            """
            INSERT INTO stocks (stock_code, stock_name, board, lhb_days, lhb_records, up_lhb_days,
                                first_lhb_date, last_lhb_date, top_reasons, updated_at)
            VALUES (:stock_code, :stock_name, :board, :lhb_days, :lhb_records, :up_lhb_days,
                    :first_lhb_date, :last_lhb_date, :top_reasons, :updated_at)
            """, params)
    logger.info("龙虎榜个股汇总：%s 只 A 股（其中上涨/活跃类上榜 %s 只）", len(params),
                sum(1 for p in params if p["up_lhb_days"] > 0))
    return len(params)

# ------------------------------------------------------------------ K线（腾讯，不复权 + 前复权）
_TX_TLS = threading.local()


def _tx_session() -> requests.Session:
    s = getattr(_TX_TLS, "session", None)
    if s is None:
        s = requests.Session()
        s.headers.update({"User-Agent": _UA, "Referer": "https://gu.qq.com/"})
        _TX_TLS.session = s
    return s


def _tx_kline_chunks(start_date: str, end_date: str) -> list[tuple[str, str]]:
    """腾讯接口单次最多约 640 条且按结束年返回：按 2 年窗口分段覆盖 start~end。"""
    start_year = int(start_date[:4])
    end_year = int(end_date[:4])
    chunks: list[tuple[str, str]] = []
    y = end_year
    while True:
        chunk_start = max(start_year - 1, y - 1)
        chunks.append((f"{chunk_start}-01-01", f"{y}-12-31"))
        if chunk_start <= start_year - 1 or y <= start_year + 1:
            break
        y -= 2
    return chunks


def _tx_fetch_chunk(symbol: str, start_str: str, end_str: str, adjust: str,
                    retries: int = 3, timeout: float = 20.0) -> list[dict[str, Any]]:
    params = {
        "_var": f"kline_day{adjust}{start_str[:4]}",
        "param": f"{symbol},day,{start_str},{end_str},640,{adjust}",
        "r": "0.8205512681390605",
    }
    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            resp = _tx_session().get(TX_KLINE_URL, params=params, timeout=timeout)
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}")
            text = resp.text
            pos = text.find("={")
            if pos < 0:
                raise RuntimeError("响应格式异常")
            obj = json.loads(text[pos + 1:])
            data = (obj.get("data") or {}).get(symbol)
            if not isinstance(data, dict):
                return []
            key = "qfqday" if adjust == "qfq" else "day"
            arr = data.get(key)
            if arr is None:
                arr = data.get("day") or data.get("qfqday") or data.get("hfqday") or []
            out: list[dict[str, Any]] = []
            mult = 1 if symbol.startswith(("sh688", "sh689")) else 100
            for row in arr:
                if not isinstance(row, (list, tuple)) or len(row) <= 8:
                    continue
                try:
                    day = str(row[0])[:10]
                    o = float(row[1]); c = float(row[2]); h = float(row[3]); l = float(row[4])
                    vol = float(row[5]) * mult
                    turnover_pct = safe_float(row[7])
                    amount = float(row[8]) * 10000.0
                except (TypeError, ValueError):
                    continue
                if not (o > 0 and c > 0 and h > 0 and l > 0):
                    continue
                out.append({
                    "date": day, "open": round(o, 4), "high": round(h, 4), "low": round(l, 4),
                    "close": round(c, 4), "volume": round(vol, 2), "amount": round(amount, 2),
                    "turnover_pct": round(turnover_pct, 4) if turnover_pct is not None else None,
                })
            return out
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(1.0 * (attempt + 1))
    assert last_exc is not None
    raise last_exc


def fetch_tx_kline_series(code: str, start_date: str, end_date: str, adjust: str = "qfq",
                          retries: int = 3) -> dict[str, dict[str, Any]]:
    if adjust not in ("", "qfq"):
        raise ValueError("只支持不复权('')与前复权('qfq')")
    symbol = _tx_symbol(code)
    by_day: dict[str, dict[str, Any]] = {}
    for cs, ce in _tx_kline_chunks(start_date, end_date):
        for row in _tx_fetch_chunk(symbol, cs, ce, adjust, retries=retries):
            day = row["date"]
            if start_date <= day <= end_date:
                by_day[day] = row
    return by_day


def fetch_tx_kline_bundle(code: str, start_date: str, end_date: str, with_raw: bool = True,
                          retries: int = 3) -> dict[str, Any]:
    """返回单只股票日期范围 K 线：qfq（必取）+ raw（可选，用于原始价格展示）。"""
    qfq = fetch_tx_kline_series(code, start_date, end_date, "qfq", retries=retries)
    raw = fetch_tx_kline_series(code, start_date, end_date, "", retries=retries) if with_raw else {}
    return {"stock_code": code, "qfq": qfq, "raw": raw}


def save_kline_rows(conn: sqlite3.Connection, code: str, bundle: Mapping[str, Any]) -> int:
    qfq = bundle.get("qfq") or {}
    raw = bundle.get("raw") or {}
    days = sorted(set(qfq) | set(raw))
    if not days:
        return 0
    ts = now_iso()
    rows = []
    prev_qfq_close: float | None = None
    for day in days:
        q = qfq.get(day) or {}
        r = raw.get(day)
        qc = safe_float(q.get("close")) if q else None
        pct = None
        if qc is not None and prev_qfq_close and prev_qfq_close > 0:
            pct = round((qc / prev_qfq_close - 1.0) * 100.0, 4)
        if qc is not None:
            prev_qfq_close = qc
        rows.append({
            "stock_code": code, "trade_date": day,
            "open": r.get("open") if r else None, "high": r.get("high") if r else None,
            "low": r.get("low") if r else None, "close": r.get("close") if r else None,
            "volume": r.get("volume") if r else q.get("volume"),
            "amount": r.get("amount") if r else q.get("amount"),
            "turnover_pct": r.get("turnover_pct") if r else q.get("turnover_pct"),
            "qfq_open": q.get("open"), "qfq_high": q.get("high"), "qfq_low": q.get("low"), "qfq_close": qc,
            "pct_change_pct": pct, "fetched_at": ts,
        })
    with conn:
        conn.execute("DELETE FROM kline_daily WHERE stock_code = ?", (code,))
        conn.executemany(
            """
            INSERT INTO kline_daily (stock_code, trade_date, open, high, low, close, volume, amount,
                turnover_pct, qfq_open, qfq_high, qfq_low, qfq_close, pct_change_pct, source, fetched_at)
            VALUES (:stock_code, :trade_date, :open, :high, :low, :close, :volume, :amount,
                :turnover_pct, :qfq_open, :qfq_high, :qfq_low, :qfq_close, :pct_change_pct, 'tencent', :fetched_at)
            """, rows)
        conn.execute(
            """
            INSERT INTO kline_fetches (stock_code, status, rows, error, fetched_at)
            VALUES (?, 'ok', ?, NULL, ?)
            ON CONFLICT(stock_code) DO UPDATE SET status='ok', rows=excluded.rows, error=NULL,
                fetched_at=excluded.fetched_at
            """, (code, len(rows), ts))
    return len(rows)


# ------------------------------------------------------------------ 走势结构与拐点识别
def board_limit_pct(code: str, is_st: bool = False) -> float:
    if is_st:
        return 0.05
    if code.startswith(("30", "68")):
        return 0.20
    return 0.10


def zigzag_pivots(close: Sequence[float], threshold: float = 0.15) -> list[tuple[int, float, str]]:
    """基于收盘价的 ZigZag 转折点：返回 [(index, close, 'low'|'high'), ...]。"""
    n = len(close)
    if n < 3:
        return []
    pivots: list[tuple[int, float, str]] = []
    low_i = high_i = 0
    low_p = high_p = float(close[0])
    trend = 0
    start_i = 0
    ext_i, ext_p = 0, float(close[0])
    for i in range(1, n):
        c = float(close[i])
        if c < low_p:
            low_i, low_p = i, c
        if c > high_p:
            high_i, high_p = i, c
        if c >= low_p * (1.0 + threshold):
            pivots.append((low_i, low_p, "low"))
            trend = 1
            hi = max(range(low_i, i + 1), key=lambda j: close[j])
            ext_i, ext_p = hi, float(close[hi])
            start_i = i
            break
        if c <= high_p * (1.0 - threshold):
            pivots.append((high_i, high_p, "high"))
            trend = -1
            lo = min(range(high_i, i + 1), key=lambda j: close[j])
            ext_i, ext_p = lo, float(close[lo])
            start_i = i
            break
    else:
        return []
    for i in range(start_i + 1, n):
        c = float(close[i])
        if trend == 1:
            if c >= ext_p:
                ext_i, ext_p = i, c
            elif c <= ext_p * (1.0 - threshold):
                pivots.append((ext_i, ext_p, "high"))
                trend = -1
                ext_i, ext_p = i, c
        else:
            if c <= ext_p:
                ext_i, ext_p = i, c
            elif c >= ext_p * (1.0 + threshold):
                pivots.append((ext_i, ext_p, "low"))
                trend = 1
                ext_i, ext_p = i, c
    return pivots


def _mean(vals: Sequence[float]) -> float | None:
    return sum(vals) / len(vals) if vals else None


def detect_hot_money_episodes(
    code: str,
    name: str,
    bars: Sequence[Mapping[str, Any]],
    lhb_dates: Sequence[str] | Mapping[str, Any] | None = None,
    *,
    strong_lhb_dates: Sequence[str] | Mapping[str, Any] | None = None,
    pivot_threshold: float = 0.15,
    min_gain_pct: float = 80.0,
    max_days_to_peak: int = 120,
) -> list[dict[str, Any]]:
    """在单只股票的前复权日线上识别「游资炒作上涨区间」并给出起点与见顶转折点。

    bars 需按日期升序，含 trade_date/open/high/low/close/volume/turnover_pct（qfq价格）。
    lhb_dates 为该股龙虎榜上榜日期集合（可用 dict/set/list/str）。
    判定逻辑：
    1. ZigZag（默认 15% 反向波动）找到波段低点/高点；低点到高点涨幅 ≥ min_gain_pct、间隔 ≤ max_days_to_peak；
    2. 上涨区间内至少有 1 个涨停日（按板块/ST 涨跌幅阈值），且区间内至少有 1 个龙虎榜上榜日；
    3. start_date/start_price=上涨波段起点（启动前最低价），breakout_date=首次涨停/突破20日高点的启动确认日；
       peak_date/peak_price=区间最高点，turn_date=见顶后首次收盘跌破MA10或单日跌幅≤-7%的转折确认日。
    """
    if not is_hs_main_board(code) or is_st_or_delisting_name(name):
        return []
    n = len(bars)
    if n < 30:
        return []
    if isinstance(lhb_dates, Mapping):
        lhb_set = {str(k)[:10] for k in lhb_dates.keys()}
    elif isinstance(lhb_dates, str):
        lhb_set = {x.strip()[:10] for x in lhb_dates.split(",") if x.strip()}
    else:
        lhb_set = {str(x)[:10] for x in (lhb_dates or [])}
    if strong_lhb_dates is None:
        strong_lhb_set = set(lhb_set)
    elif isinstance(strong_lhb_dates, Mapping):
        strong_lhb_set = {str(k)[:10] for k in strong_lhb_dates.keys()}
    elif isinstance(strong_lhb_dates, str):
        strong_lhb_set = {x.strip()[:10] for x in strong_lhb_dates.split(",") if x.strip()}
    else:
        strong_lhb_set = {str(x)[:10] for x in strong_lhb_dates}

    dates = [str(b["trade_date"]) for b in bars]
    opens = [float(b["open"]) for b in bars]
    highs = [float(b["high"]) for b in bars]
    lows = [float(b["low"]) for b in bars]
    closes = [float(b["close"]) for b in bars]
    vols = [float(b.get("volume") or 0.0) for b in bars]
    turnovers = [safe_float(b.get("turnover_pct")) for b in bars]
    is_st = bool(_NAME_ST_RE.search(name or ""))
    lim_pct = board_limit_pct(code, is_st)
    lim_threshold = lim_pct - 0.005 if lim_pct >= 0.1 else lim_pct - 0.003
    pct = [0.0] * n
    for i in range(1, n):
        if closes[i - 1] > 0:
            pct[i] = closes[i] / closes[i - 1] - 1.0
    ma10 = [None] * n
    for i in range(9, n):
        ma10[i] = sum(closes[i - 9:i + 1]) / 10.0

    pivots = zigzag_pivots(closes, threshold=pivot_threshold)
    if len(pivots) < 2:
        return []
    date_idx = {d: i for i, d in enumerate(dates)}
    episodes: list[dict[str, Any]] = []
    # 索引化龙虎榜日期
    lhb_days = sorted({d for d in lhb_set if d in date_idx})
    for k in range(len(pivots) - 1):
        kind1, _, _ = pivots[k][2], pivots[k][0], pivots[k][1]
        if pivots[k][2] != "low" or pivots[k + 1][2] != "high":
            continue
        low_pivot_i = int(pivots[k][0])
        high_pivot_i = int(pivots[k + 1][0])
        if high_pivot_i <= low_pivot_i:
            continue
        prev_high_i = int(pivots[k - 1][0]) if k >= 1 and pivots[k - 1][2] == "high" else 0
        next_low_i = int(pivots[k + 2][0]) if k + 2 < len(pivots) and pivots[k + 2][2] == "low" else n
        # 起点：低点枢轴附近（前后各2日）的最低价
        search_start = max(prev_high_i, low_pivot_i - 2)
        search_end = min(high_pivot_i, low_pivot_i + 3)
        if search_end <= search_start:
            search_end = min(n, search_start + 1)
        start_i = min(range(search_start, search_end), key=lambda j: lows[j])
        # 终点：起点之后至下一个低点前的最高价
        peak_search_end = min(n, max(high_pivot_i + 1, next_low_i))
        if peak_search_end <= start_i + 1:
            continue
        peak_i = max(range(start_i + 1, peak_search_end), key=lambda j: highs[j])
        start_price = lows[start_i]
        peak_price = highs[peak_i]
        if start_price <= 0:
            continue
        gain_pct = (peak_price / start_price - 1.0) * 100.0
        days_to_peak = peak_i - start_i
        if gain_pct < min_gain_pct or days_to_peak < 2 or days_to_peak > max_days_to_peak:
            continue
        # 涨停天数/最大单日涨幅
        limit_up_days = sum(1 for j in range(start_i + 1, peak_i + 1) if pct[j] >= lim_threshold)
        max_daily_gain = max((pct[j] for j in range(start_i + 1, peak_i + 1)), default=0.0) * 100.0
        # 区间内龙虎榜
        start_date, peak_date = dates[start_i], dates[peak_i]
        ep_lhb_dates = [d for d in lhb_days if start_date <= d <= peak_date]
        lhb_count = len(ep_lhb_dates)
        if lhb_count == 0:
            continue
        strong_lhb_count = sum(1 for d in ep_lhb_dates if d in strong_lhb_set)
        if strong_lhb_count == 0:
            continue
        # 连板高度与10日最大涨幅（识别短线游资/妖股炒作强度）
        streak = cur = 0
        for j in range(start_i + 1, peak_i + 1):
            if pct[j] >= lim_threshold:
                cur += 1
                streak = max(streak, cur)
            else:
                cur = 0
        max_10d_gain = 0.0
        for j in range(start_i + 1, peak_i + 1):
            back = max(start_i, j - 10)
            base = closes[back]
            if base > 0:
                max_10d_gain = max(max_10d_gain, (highs[j] / base - 1.0) * 100.0)
        base_ok = (gain_pct >= 80.0 and days_to_peak <= 90 and lhb_count >= 2
                   and limit_up_days >= 3 and (streak >= 3 or max_10d_gain >= 60.0))
        big_ok = (gain_pct >= 150.0 and days_to_peak <= 120 and lhb_count >= 5
                  and limit_up_days >= 5)
        # 进一步聚焦典型游资/妖股主升浪：高连板、短期暴涨或大级别龙虎榜行情
        iconic = (days_to_peak <= 90 and (
            (gain_pct >= 150.0 and lhb_count >= 3 and (streak >= 5 or max_10d_gain >= 100.0))
            or (gain_pct >= 300.0 and lhb_count >= 5)
            or (gain_pct >= 100.0 and streak >= 5 and lhb_count >= 5)
        ))
        if not ((base_ok or big_ok) and iconic):
            continue
        # 启动确认日：第一次涨停，或放量突破前20日最高收盘
        breakout_i = None
        for j in range(start_i + 1, peak_i + 1):
            prior_slice = closes[max(0, j - 20):j]
            prior_high = max(prior_slice) if prior_slice else 0.0
            if pct[j] >= lim_threshold or (pct[j] >= 0.05 and closes[j] > prior_high):
                breakout_i = j
                break
        if breakout_i is None:
            breakout_i = min(peak_i, start_i + 1)
        breakout_price = closes[breakout_i]

        def vol_ratio_at(idx: int) -> float | None:
            prior = vols[max(0, idx - 20):idx]
            avg = _mean([v for v in prior if v > 0])
            if avg and avg > 0 and vols[idx] > 0:
                return round(vols[idx] / avg, 3)
            return None

        # 顶部确认：MA10 首次失守或单日跌幅≤-7% 或自最高收盘回撤≥10%
        peak_close = closes[peak_i]
        turn_i = None
        turn_reason = ""
        scan_end = min(n, peak_i + 31)
        for j in range(peak_i + 1, scan_end):
            if pct[j] <= -0.07:
                turn_i, turn_reason = j, f"单日跌幅{pct[j]*100:.1f}%"
                break
            if ma10[j] is not None and closes[j] < ma10[j] and (j == peak_i + 1 or closes[j - 1] >= (ma10[j - 1] or 0)):
                turn_i, turn_reason = j, "收盘跌破10日均线"
                break
            if peak_close > 0 and closes[j] <= peak_close * 0.90:
                turn_i, turn_reason = j, "自最高收盘回撤≥10%"
                break
        if turn_i is None:
            for j in range(peak_i + 1, min(n, peak_i + 61)):
                if peak_close > 0 and closes[j] < closes[peak_i] and closes[j] <= peak_close * 0.90:
                    turn_i, turn_reason = j, "阶段回撤≥10%"
                    break
        # 顶部形态标签
        peak_open, peak_high, peak_close_ = opens[peak_i], highs[peak_i], closes[peak_i]
        peak_vol_ratio = vol_ratio_at(peak_i)
        upper_shadow = (peak_high - max(peak_open, peak_close_)) / peak_high * 100.0 if peak_high > 0 else 0.0
        patterns: list[str] = []
        if pct[peak_i] >= lim_threshold:
            nxt = peak_i + 1
            if nxt < n and pct[nxt] < lim_threshold:
                patterns.append("涨停后断板")
            else:
                patterns.append("涨停高点")
        if upper_shadow >= 5.0:
            patterns.append("长上影")
        if peak_vol_ratio and peak_vol_ratio >= 2.0:
            patterns.append("高位放量")
        if turn_reason.startswith("单日跌幅") and turn_i is not None and pct[turn_i] <= -lim_threshold + 0.01:
            patterns.append("跌停转折")
        if turn_reason == "收盘跌破10日均线":
            patterns.append("跌破10日线")
        if not patterns:
            patterns.append("高位滞涨回落")
        start_patterns: list[str] = []
        if pct[breakout_i] >= lim_threshold:
            start_patterns.append("涨停启动")
        if breakout_i > start_i and closes[breakout_i] > max(closes[max(0, breakout_i - 20):breakout_i] or [0]):
            start_patterns.append("突破20日新高")
        start_vr = vol_ratio_at(breakout_i)
        if start_vr and start_vr >= 1.5:
            start_patterns.append("放量")
        if not start_patterns:
            start_patterns.append("震荡后启动")
        # 见顶后的表现
        post = range(peak_i + 1, min(n, peak_i + 61))
        post_drawdown = 0.0
        for j in post:
            if peak_price > 0:
                dd = (peak_price - lows[j]) / peak_price * 100.0
                post_drawdown = max(post_drawdown, dd)
        post20 = None
        if peak_i + 20 < n and peak_close > 0:
            post20 = round((closes[peak_i + 20] / peak_close - 1.0) * 100.0, 2)
        vol_stats = _episode_volume_stats(dates, vols, start_i, breakout_i, peak_i, turn_i)
        ep = {
            "stock_code": code, "stock_name": name,
            "start_date": start_date, "start_price": round(start_price, 4),
            "start_close": round(closes[start_i], 4),
            "breakout_date": dates[breakout_i], "breakout_price": round(breakout_price, 4),
            "peak_date": peak_date, "peak_price": round(peak_price, 4),
            "peak_close": round(peak_close, 4),
            "turn_date": dates[turn_i] if turn_i is not None else None,
            "turn_price": round(closes[turn_i], 4) if turn_i is not None else None,
            "turn_reason": turn_reason,
            "gain_pct": round(gain_pct, 2), "days_to_peak": int(days_to_peak),
            "limit_up_days": int(limit_up_days), "max_daily_gain_pct": round(max_daily_gain, 2),
            "lhb_count": int(lhb_count), "lhb_dates": json.dumps(ep_lhb_dates, ensure_ascii=False),
            "strong_lhb_count": int(strong_lhb_count),
            "max_consecutive_limit_days": int(streak),
            "max_10d_gain_pct": round(max_10d_gain, 2),
            "start_volume_ratio": start_vr,
            "start_turnover_pct": turnovers[breakout_i],
            "peak_volume_ratio": peak_vol_ratio,
            "peak_turnover_pct": turnovers[peak_i],
            "peak_day_change_pct": round(pct[peak_i] * 100.0, 2),
            "peak_upper_shadow_pct": round(upper_shadow, 2),
            **vol_stats,
            "post_peak_drawdown_pct": round(post_drawdown, 2),
            "post_peak_20d_return_pct": post20,
            "top_pattern": "、".join(patterns),
            "start_pattern": "、".join(start_patterns),
            "tags": "、".join(patterns + start_patterns),
        }
        episodes.append(ep)
    return episodes

def save_episodes_for_stock(conn: sqlite3.Connection, code: str, episodes: Sequence[Mapping[str, Any]]) -> int:
    ts = now_iso()
    with conn:
        conn.execute("DELETE FROM episodes WHERE stock_code = ?", (code,))
        if episodes:
            conn.executemany(
                """
                INSERT OR REPLACE INTO episodes
                    (stock_code, stock_name, start_date, start_price, start_close, breakout_date, breakout_price,
                     peak_date, peak_price, peak_close, turn_date, turn_price, turn_reason, gain_pct, days_to_peak,
                     limit_up_days, max_daily_gain_pct, lhb_count, lhb_dates, strong_lhb_count,
                     max_consecutive_limit_days, max_10d_gain_pct, start_volume_ratio,
                     start_turnover_pct, peak_volume_ratio, peak_turnover_pct, peak_day_change_pct,
                     peak_upper_shadow_pct, breakout_vol_ratio5, peak_vol_ratio5, turn_vol_ratio5,
                     max_vol_ratio5, max_vol_date, high_vol_days, shrink_vol_days,
                     post_peak_drawdown_pct, post_peak_20d_return_pct,
                     top_pattern, start_pattern, tags, updated_at)
                VALUES (:stock_code, :stock_name, :start_date, :start_price, :start_close, :breakout_date,
                        :breakout_price, :peak_date, :peak_price, :peak_close, :turn_date, :turn_price,
                        :turn_reason, :gain_pct, :days_to_peak, :limit_up_days, :max_daily_gain_pct,
                        :lhb_count, :lhb_dates, :strong_lhb_count, :max_consecutive_limit_days,
                        :max_10d_gain_pct, :start_volume_ratio, :start_turnover_pct, :peak_volume_ratio,
                        :peak_turnover_pct, :peak_day_change_pct, :peak_upper_shadow_pct,
                        :breakout_vol_ratio5, :peak_vol_ratio5, :turn_vol_ratio5, :max_vol_ratio5,
                        :max_vol_date, :high_vol_days, :shrink_vol_days,
                        :post_peak_drawdown_pct, :post_peak_20d_return_pct, :top_pattern, :start_pattern,
                        :tags, :updated_at)
                """, [{**dict(e), "updated_at": ts} for e in episodes])
        if episodes:
            best = max(episodes, key=lambda x: float(x.get("gain_pct") or 0))
            conn.execute(
                """
                UPDATE stocks SET is_hot_money = 1, episode_count = ?, best_gain_pct = ?,
                    best_episode_start = ?, best_episode_peak = ?, updated_at = ?
                WHERE stock_code = ?
                """, (len(episodes), best.get("gain_pct"), best.get("start_date"), best.get("peak_date"), ts, code))
        else:
            conn.execute(
                "UPDATE stocks SET is_hot_money = 0, episode_count = 0, best_gain_pct = NULL, "
                "best_episode_start = NULL, best_episode_peak = NULL, updated_at = ? WHERE stock_code = ?",
                (ts, code))
    return len(episodes)


def _bars_from_qfq(qfq: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for day in sorted(qfq):
        b = qfq[day]
        out.append({
            "trade_date": day, "open": b["open"], "high": b["high"], "low": b["low"],
            "close": b["close"], "volume": b.get("volume"), "turnover_pct": b.get("turnover_pct"),
        })
    return out


def screen_candidates_qfq(
    conn: sqlite3.Connection,
    *,
    lhb_start: str = DEFAULT_LHB_START,
    lhb_end: str = DEFAULT_LHB_END,
    kline_start: str = DEFAULT_KLINE_START,
    kline_end: str = DEFAULT_KLINE_END,
    workers: int = 12,
    batch_size: int = 120,
    limit_codes: int | None = None,
    force: bool = False,
    progress_callback: Any | None = None,
) -> dict[str, Any]:
    """为龙虎榜候选股抓取前复权K线并识别游资炒作波段；只保存命中股票的K线与波段。"""
    # 候选：A股、2024-2026 有上涨/活跃类龙虎榜记录（或任意龙虎榜）且非纯退市整理
    candidate_rows = conn.execute(
        """
        SELECT s.stock_code, s.stock_name, s.lhb_days, s.up_lhb_days, s.last_lhb_date
        FROM stocks s
        WHERE s.up_lhb_days >= 1
          AND (s.stock_code LIKE '60%' OR s.stock_code LIKE '00%')
          AND s.stock_name NOT LIKE '%ST%' AND s.stock_name NOT LIKE '%退%'
          AND NOT EXISTS (SELECT 1 FROM excluded_stocks x WHERE x.stock_code = s.stock_code)
        ORDER BY s.up_lhb_days DESC, s.lhb_days DESC, s.stock_code
        """).fetchall()
    candidates = [dict(r) for r in candidate_rows]
    # 只保留在统计期内有龙虎榜的股票（stocks 表本身由统计期记录生成）
    if limit_codes:
        candidates = candidates[:limit_codes]
    done = set()
    if not force:
        done = {r[0] for r in conn.execute(
            "SELECT stock_code FROM kline_fetches WHERE status IN ('screened','qfq_only','ok')").fetchall()}
    todo = [c for c in candidates if c["stock_code"] not in done]
    logger.info("游资候选筛选：候选 %s 只，已完成 %s，待抓取前复权K线 %s 只（workers=%s，窗口 %s~%s）",
                len(candidates), len(candidates) - len(todo), len(todo), workers, kline_start, kline_end)
    # 龙虎榜日期映射
    lhb_map: dict[str, set[str]] = defaultdict(set)
    strong_lhb_map: dict[str, set[str]] = defaultdict(set)
    for r in conn.execute(
        "SELECT DISTINCT stock_code, trade_date, reason_type, reason FROM lhb_records"
    ):
        lhb_map[r[0]].add(r[1])
        if r[2] == "up" and ("连续三个交易日内，涨幅" in (r[3] or "") or "涨幅偏离" in (r[3] or "")
                             or "涨幅达到" in (r[3] or "")):
            strong_lhb_map[r[0]].add(r[1])
    stats = {"candidates": len(candidates), "fetched": 0, "failed": 0, "hot_stocks": 0,
             "episodes": 0, "failed_codes": []}
    ts = now_iso()

    def fetch_one(item: Mapping[str, Any]) -> dict[str, Any]:
        code = item["stock_code"]
        try:
            qfq = fetch_tx_kline_series(code, kline_start, kline_end, "qfq", retries=3)
            return {"code": code, "qfq": qfq, "error": None}
        except Exception as exc:  # noqa: BLE001
            return {"code": code, "qfq": {}, "error": f"{type(exc).__name__}: {exc}"[:300]}

    t0 = time.time()
    for bi in range(0, len(todo), batch_size):
        batch = todo[bi:bi + batch_size]
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(batch)))) as executor:
            results = list(executor.map(fetch_one, batch))
        for res in results:
            item = next((c for c in batch if c["stock_code"] == res["code"]), None)
            if item is None:
                continue
            code = item["stock_code"]
            if res["error"]:
                stats["failed"] += 1
                stats["failed_codes"].append({"code": code, "error": res["error"]})
                with conn:
                    conn.execute(
                        """
                        INSERT INTO kline_fetches (stock_code, status, rows, error, fetched_at)
                        VALUES (?, 'failed', 0, ?, ?)
                        ON CONFLICT(stock_code) DO UPDATE SET status='failed', error=excluded.error,
                            fetched_at=excluded.fetched_at
                        """, (code, res["error"], ts))
                continue
            qfq = res["qfq"]
            stats["fetched"] += 1
            bars = _bars_from_qfq(qfq)
            eps = (detect_hot_money_episodes(
                code, item["stock_name"] or code, bars, lhb_map.get(code, set()),
                strong_lhb_dates=strong_lhb_map.get(code, set())) if bars else [])
            if eps:
                stats["hot_stocks"] += 1
                stats["episodes"] += len(eps)
                save_kline_rows(conn, code, {"qfq": qfq, "raw": {}})
                save_episodes_for_stock(conn, code, eps)
                with conn:
                    conn.execute("UPDATE kline_fetches SET status='qfq_only' WHERE stock_code = ?", (code,))
            else:
                with conn:
                    conn.execute(
                        """
                        INSERT INTO kline_fetches (stock_code, status, rows, error, fetched_at)
                        VALUES (?, 'screened', 0, NULL, ?)
                        ON CONFLICT(stock_code) DO UPDATE SET status='screened', rows=0, error=NULL,
                            fetched_at=excluded.fetched_at
                        """, (code, ts))
        elapsed = time.time() - t0
        processed = min(len(todo), bi + len(batch))
        rate = processed / elapsed if elapsed > 0 else 0
        eta = (len(todo) - processed) / rate if rate > 0 else 0
        logger.info("前复权筛选进度 %s/%s（成功 %s，失败 %s，命中游资票 %s 只/%s 段）| 已用 %.0fs | 预计剩余 %.0fs",
                    processed, len(todo), stats["fetched"], stats["failed"],
                    stats["hot_stocks"], stats["episodes"], elapsed, eta)
        if progress_callback:
            try:
                progress_callback(processed=processed, total=len(todo), stats=dict(stats))
            except Exception:  # noqa: BLE001
                pass
    return stats


def collect_raw_kline_for_hot(
    conn: sqlite3.Connection,
    *,
    kline_start: str = DEFAULT_KLINE_START,
    kline_end: str = DEFAULT_KLINE_END,
    workers: int = 12,
    force: bool = False,
    progress_callback: Any | None = None,
) -> dict[str, Any]:
    """为已识别的游资票补齐不复权开盘/最高/最低/收盘等原始价格字段。"""
    rows = conn.execute(
        "SELECT s.stock_code, s.stock_name FROM stocks s WHERE s.is_hot_money = 1 "
        "ORDER BY s.best_gain_pct DESC, s.stock_code").fetchall()
    codes = [dict(r) for r in rows]
    if not force:
        done = {r[0] for r in conn.execute("SELECT stock_code FROM kline_fetches WHERE status='ok'").fetchall()}
        codes = [c for c in codes if c["stock_code"] not in done]
    if not codes:
        return {"hot_stocks": 0, "fetched": 0, "failed": 0}
    logger.info("为 %s 只游资票补齐不复权K线（workers=%s）...", len(codes), workers)
    stats = {"hot_stocks": len(codes), "fetched": 0, "failed": 0}

    def one(item: Mapping[str, Any]) -> dict[str, Any]:
        code = item["stock_code"]
        try:
            raw = fetch_tx_kline_series(code, kline_start, kline_end, "", retries=3)
            return {"code": code, "raw": raw, "error": None}
        except Exception as exc:  # noqa: BLE001
            return {"code": code, "raw": {}, "error": f"{type(exc).__name__}: {exc}"[:300]}

    t0 = time.time()
    batch_size = 100
    for bi in range(0, len(codes), batch_size):
        batch = codes[bi:bi + batch_size]
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(batch)))) as executor:
            results = list(executor.map(one, batch))
        ts = now_iso()
        for res in results:
            code = res["code"]
            raw = res["raw"]
            if res["error"] or not raw:
                stats["failed"] += 1
                continue
            existing_days = {x[0] for x in conn.execute(
                "SELECT trade_date FROM kline_daily WHERE stock_code = ?", (code,)).fetchall()}
            with conn:
                for day, r in raw.items():
                    conn.execute(
                        """
                        UPDATE kline_daily SET open=?, high=?, low=?, close=?, volume=?, amount=?,
                            turnover_pct=? WHERE stock_code=? AND trade_date=?
                        """, (r.get("open"), r.get("high"), r.get("low"), r.get("close"),
                              r.get("volume"), r.get("amount"), r.get("turnover_pct"), code, day))
                # 若某日 qfq 没有而 raw 有，补齐原始行
                missing = [d for d in raw if d not in existing_days]
                for day in missing:
                    r = raw[day]
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO kline_daily (stock_code, trade_date, open, high, low, close,
                            volume, amount, turnover_pct, source, fetched_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'tencent', ?)
                        """, (code, day, r.get("open"), r.get("high"), r.get("low"), r.get("close"),
                              r.get("volume"), r.get("amount"), r.get("turnover_pct"), ts))
                conn.execute(
                    """
                    INSERT INTO kline_fetches (stock_code, status, rows, error, fetched_at)
                    VALUES (?, 'ok', ?, NULL, ?)
                    ON CONFLICT(stock_code) DO UPDATE SET status='ok', rows=excluded.rows, error=NULL,
                        fetched_at=excluded.fetched_at
                    """, (code, len(raw), ts))
            stats["fetched"] += 1
        processed = min(len(codes), bi + len(batch))
        elapsed = time.time() - t0
        rate = processed / elapsed if elapsed > 0 else 0
        eta = (len(codes) - processed) / rate if rate > 0 else 0
        logger.info("不复权K线补齐进度 %s/%s（成功 %s，失败 %s）| 已用 %.0fs | 预计剩余 %.0fs",
                    processed, len(codes), stats["fetched"], stats["failed"], elapsed, eta)
        if progress_callback:
            try:
                progress_callback(processed=processed, total=len(codes), stats=dict(stats))
            except Exception:  # noqa: BLE001
                pass
    return stats

# ------------------------------------------------------------------ 导出、汇总与离线复盘 HTML
HOT_HTML_NAME = "游资票复盘.html"


def _vol_ratio5_series(vols: Sequence[float]) -> list[float | None]:
    """逐日计算 5 日量比 = 当日成交量 / 前 5 个交易日平均成交量（不足前 5 日为 None）。"""
    out: list[float | None] = [None] * len(vols)
    for i in range(len(vols)):
        prior = [float(v) for v in vols[max(0, i - 5):i] if v and float(v) > 0]
        if prior and vols[i] and float(vols[i]) > 0:
            avg = sum(prior) / len(prior)
            if avg > 0:
                out[i] = round(float(vols[i]) / avg, 2)
    return out


def _episode_volume_stats(dates: Sequence[str], vols: Sequence[float],
                          start_i: int, breakout_i: int, peak_i: int,
                          turn_i: int | None) -> dict[str, Any]:
    """提取波段成交量异常波动指标（全部基于 5 日量比，重点看启动/见顶/转折与区间异动天数）。"""
    vr5 = _vol_ratio5_series(vols)

    def at(i: int | None) -> float | None:
        if i is None or i < 0 or i >= len(vr5):
            return None
        return vr5[i]

    lo = max(0, min(breakout_i, peak_i))
    hi = min(len(vr5) - 1, max(breakout_i, peak_i))
    pairs = [(j, vr5[j]) for j in range(lo, hi + 1) if vr5[j] is not None]
    max_j, max_r = (max(pairs, key=lambda x: (x[1], -x[0])) if pairs else (None, None))
    return {
        "breakout_vol_ratio5": at(breakout_i),
        "peak_vol_ratio5": at(peak_i),
        "turn_vol_ratio5": at(turn_i),
        "max_vol_ratio5": max_r,
        "max_vol_date": dates[max_j] if max_j is not None and max_j < len(dates) else None,
        "high_vol_days": sum(1 for _, r in pairs if r >= 2.0),
        "shrink_vol_days": sum(1 for _, r in pairs if r <= 0.5),
    }


def _fmt_pct(v: Any) -> float | None:
    f = safe_float(v)
    return round(f, 2) if f is not None else None


def _median(vals: Sequence[float]) -> float:
    xs = sorted(float(v) for v in vals if v is not None and not (isinstance(v, float) and math.isnan(v)))
    if not xs:
        return 0.0
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def _mean_safe(vals: Sequence[Any]) -> float:
    xs = [float(v) for v in vals if safe_float(v) is not None]
    return sum(xs) / len(xs) if xs else 0.0


def ensure_episode_volume_metrics(conn: sqlite3.Connection) -> int:
    """为历史 episodes 补齐 5 日量比异常波动字段（幂等，仅更新缺失行）。"""
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(episodes)").fetchall()}
        for col, ddl in (("breakout_vol_ratio5", "REAL"), ("peak_vol_ratio5", "REAL"),
                         ("turn_vol_ratio5", "REAL"), ("max_vol_ratio5", "REAL"),
                         ("max_vol_date", "TEXT"), ("high_vol_days", "INTEGER DEFAULT 0"),
                         ("shrink_vol_days", "INTEGER DEFAULT 0")):
            if col not in cols:
                conn.execute(f"ALTER TABLE episodes ADD COLUMN {col} {ddl}")
        missing = conn.execute(
            "SELECT episode_id, stock_code, start_date, breakout_date, peak_date, turn_date "
            "FROM episodes WHERE breakout_vol_ratio5 IS NULL OR peak_vol_ratio5 IS NULL").fetchall()
        if not missing:
            conn.commit()
            return 0
        by_code: dict[str, list[Any]] = defaultdict(list)
        for row in missing:
            by_code[row["stock_code"]].append(dict(row))
        updated = 0
        for code, eps in by_code.items():
            rows = conn.execute(
                "SELECT trade_date, volume FROM kline_daily WHERE stock_code=? ORDER BY trade_date",
                (code,)).fetchall()
            if not rows:
                continue
            dates = [r["trade_date"] for r in rows]
            vols = [float(r["volume"] or 0.0) for r in rows]
            idx = {d: i for i, d in enumerate(dates)}
            for e in eps:
                si = idx.get(e["start_date"])
                bi = idx.get(e.get("breakout_date") or e["start_date"], si)
                pi = idx.get(e["peak_date"])
                if si is None or bi is None or pi is None:
                    continue
                ti = idx.get(e.get("turn_date")) if e.get("turn_date") else None
                st = _episode_volume_stats(dates, vols, si, bi, pi, ti)
                conn.execute(
                    "UPDATE episodes SET breakout_vol_ratio5=?, peak_vol_ratio5=?, turn_vol_ratio5=?, "
                    "max_vol_ratio5=?, max_vol_date=?, high_vol_days=?, shrink_vol_days=? WHERE episode_id=?",
                    (st["breakout_vol_ratio5"], st["peak_vol_ratio5"], st["turn_vol_ratio5"],
                     st["max_vol_ratio5"], st["max_vol_date"], st["high_vol_days"],
                     st["shrink_vol_days"], e["episode_id"]))
                updated += 1
        conn.commit()
        return updated
    except Exception:  # noqa: BLE001 - 指标补齐失败不影响网页读取
        return 0


def build_summary(conn: sqlite3.Connection) -> dict[str, Any]:
    """汇总游资票与上涨/见顶特征，输出给报告与网页使用。"""
    ensure_episode_volume_metrics(conn)
    n_dates = conn.execute("SELECT COUNT(*) FROM lhb_fetches WHERE status='ok'").fetchone()[0]
    lhb_dates = conn.execute("SELECT MIN(trade_date), MAX(trade_date) FROM lhb_records").fetchone()
    n_lhb_rows = conn.execute("SELECT COUNT(*) FROM lhb_records").fetchone()[0]
    n_lhb_stocks = conn.execute("SELECT COUNT(*) FROM stocks").fetchone()[0]
    n_hot = conn.execute("SELECT COUNT(*) FROM stocks WHERE is_hot_money=1").fetchone()[0]
    episodes = [dict(r) for r in conn.execute(
        "SELECT e.*, s.board, s.lhb_days, s.up_lhb_days FROM episodes e "
        "LEFT JOIN stocks s ON s.stock_code = e.stock_code ORDER BY e.peak_date DESC, e.gain_pct DESC").fetchall()]
    gains = [float(e["gain_pct"] or 0) for e in episodes]
    days = [int(e["days_to_peak"] or 0) for e in episodes]
    dd = [float(e["post_peak_drawdown_pct"] or 0) for e in episodes]
    post20 = [float(e["post_peak_20d_return_pct"]) for e in episodes if e["post_peak_20d_return_pct"] is not None]
    top_patterns = Counter()
    start_patterns = Counter()
    turn_reasons = Counter()
    for e in episodes:
        for x in str(e.get("top_pattern") or "").split("、"):
            if x:
                top_patterns[x] += 1
        for x in str(e.get("start_pattern") or "").split("、"):
            if x:
                start_patterns[x] += 1
        if e.get("turn_reason"):
            tr = str(e["turn_reason"])
            if tr.startswith("单日跌幅"):
                tr = "单日跌幅≤-7%"
            elif tr.startswith("收盘跌破10日均线"):
                tr = "收盘跌破10日均线"
            elif "回撤" in tr:
                tr = "自最高收盘回撤≥10%"
            turn_reasons[tr] += 1
    year_counts = Counter(str(e["start_date"])[:4] for e in episodes)
    gain_buckets = Counter()
    for g in gains:
        if g < 80:
            gain_buckets["50%~80%"] += 1
        elif g < 100:
            gain_buckets["80%~100%"] += 1
        elif g < 200:
            gain_buckets["100%~200%"] += 1
        elif g < 500:
            gain_buckets["200%~500%"] += 1
        else:
            gain_buckets["≥500%"] += 1
    start_vr = [float(e["start_volume_ratio"]) for e in episodes if e.get("start_volume_ratio") is not None]
    peak_vr = [float(e["peak_volume_ratio"]) for e in episodes if e.get("peak_volume_ratio") is not None]
    breakout_v5 = [float(e["breakout_vol_ratio5"]) for e in episodes if safe_float(e.get("breakout_vol_ratio5")) is not None]
    peak_v5 = [float(e["peak_vol_ratio5"]) for e in episodes if safe_float(e.get("peak_vol_ratio5")) is not None]
    turn_v5 = [float(e["turn_vol_ratio5"]) for e in episodes if safe_float(e.get("turn_vol_ratio5")) is not None]
    max_v5 = [float(e["max_vol_ratio5"]) for e in episodes if safe_float(e.get("max_vol_ratio5")) is not None]
    high_vol_days = [int(e["high_vol_days"] or 0) for e in episodes]
    shrink_vol_days = [int(e["shrink_vol_days"] or 0) for e in episodes]
    start_breakout = sum(1 for e in episodes if "突破20日新高" in str(e.get("start_pattern") or ""))
    start_limit = sum(1 for e in episodes if "涨停启动" in str(e.get("start_pattern") or ""))
    start_vol = sum(1 for e in episodes if "放量" in str(e.get("start_pattern") or ""))
    top_limit_break = sum(1 for e in episodes if "断板" in str(e.get("top_pattern") or "") or "跌停转折" in str(e.get("top_pattern") or ""))
    top_mas = sum(1 for e in episodes if "跌破10日线" in str(e.get("top_pattern") or ""))
    top_shadow = sum(1 for e in episodes if "长上影" in str(e.get("top_pattern") or ""))
    top_high_vol = sum(1 for e in episodes if "高位放量" in str(e.get("top_pattern") or ""))
    top = sorted(episodes, key=lambda x: float(x.get("gain_pct") or 0), reverse=True)[:20]
    recent = sorted(episodes, key=lambda x: x.get("peak_date") or "", reverse=True)[:20]
    summary = {
        "generated_at": now_iso(),
        "lhb_start": lhb_dates[0] if lhb_dates else None,
        "lhb_end": lhb_dates[1] if lhb_dates else None,
        "lhb_trading_days": int(n_dates or 0),
        "lhb_records": int(n_lhb_rows or 0),
        "lhb_stocks": int(n_lhb_stocks or 0),
        "hot_money_stocks": int(n_hot or 0),
        "episode_count": len(episodes),
        "multi_episode_stocks": conn.execute(
            "SELECT COUNT(*) FROM (SELECT stock_code FROM episodes GROUP BY stock_code HAVING COUNT(*)>=2)").fetchone()[0],
        "gain_avg": round(_mean_safe(gains), 2),
        "gain_median": round(_median(gains), 2),
        "gain_max": round(max(gains), 2) if gains else 0.0,
        "days_avg": round(_mean_safe(days), 1),
        "days_median": round(_median(days), 1),
        "limit_up_days_avg": round(_mean_safe([e["limit_up_days"] for e in episodes]), 1),
        "lhb_count_avg": round(_mean_safe([e["lhb_count"] for e in episodes]), 1),
        "post_drawdown_avg": round(_mean_safe(dd), 1),
        "post_drawdown_median": round(_median(dd), 1),
        "post20_return_avg": round(_mean_safe(post20), 1) if post20 else None,
        "post20_sample": len(post20),
        "start_breakout_pct": round(start_breakout / len(episodes) * 100, 1) if episodes else 0,
        "start_limit_up_pct": round(start_limit / len(episodes) * 100, 1) if episodes else 0,
        "start_volume_pct": round(start_vol / len(episodes) * 100, 1) if episodes else 0,
        "start_volume_ratio_avg": round(_mean_safe(start_vr), 2) if start_vr else None,
        "peak_volume_ratio_avg": round(_mean_safe(peak_vr), 2) if peak_vr else None,
        "breakout_vol5_avg": round(_mean_safe(breakout_v5), 2) if breakout_v5 else None,
        "breakout_vol5_median": round(_median(breakout_v5), 2) if breakout_v5 else None,
        "breakout_vol5_2x_pct": round(sum(1 for v in breakout_v5 if v >= 2.0) / len(episodes) * 100, 1) if episodes else 0,
        "peak_vol5_avg": round(_mean_safe(peak_v5), 2) if peak_v5 else None,
        "peak_vol5_median": round(_median(peak_v5), 2) if peak_v5 else None,
        "peak_vol5_2x_pct": round(sum(1 for v in peak_v5 if v >= 2.0) / len(episodes) * 100, 1) if episodes else 0,
        "peak_vol5_3x_pct": round(sum(1 for v in peak_v5 if v >= 3.0) / len(episodes) * 100, 1) if episodes else 0,
        "turn_vol5_avg": round(_mean_safe(turn_v5), 2) if turn_v5 else None,
        "turn_vol5_median": round(_median(turn_v5), 2) if turn_v5 else None,
        "max_vol5_avg": round(_mean_safe(max_v5), 2) if max_v5 else None,
        "high_vol_days_avg": round(_mean_safe(high_vol_days), 1),
        "shrink_vol_days_avg": round(_mean_safe(shrink_vol_days), 1),
        "top_limit_break_pct": round(top_limit_break / len(episodes) * 100, 1) if episodes else 0,
        "top_break_ma10_pct": round(top_mas / len(episodes) * 100, 1) if episodes else 0,
        "top_upper_shadow_pct": round(top_shadow / len(episodes) * 100, 1) if episodes else 0,
        "top_high_volume_pct": round(top_high_vol / len(episodes) * 100, 1) if episodes else 0,
        "top_patterns": dict(top_patterns.most_common()),
        "start_patterns": dict(start_patterns.most_common()),
        "turn_reasons": dict(turn_reasons.most_common()),
        "year_counts": dict(sorted(year_counts.items())),
        "gain_buckets": dict(gain_buckets),
        "top_by_gain": top,
        "recent_episodes": recent,
    }
    return summary


def _episode_window_rows(conn: sqlite3.Connection, stock_code: str, start_date: str,
                         peak_date: str, turn_date: str | None,
                         pre_days: int = 55, post_days: int = 45) -> list[dict[str, Any]]:
    rows = [dict(r) for r in conn.execute(
        "SELECT trade_date, qfq_open, qfq_high, qfq_low, qfq_close, open, high, low, close, "
        "volume, amount, turnover_pct, pct_change_pct FROM kline_daily "
        "WHERE stock_code = ? AND trade_date BETWEEN ? AND ? ORDER BY trade_date",
        (stock_code, "1900-01-01", "2100-01-01")).fetchall()]
    if not rows:
        return []
    idx = {r["trade_date"]: i for i, r in enumerate(rows)}
    si = idx.get(start_date, 0)
    pi = idx.get(peak_date, len(rows) - 1)
    anchor = turn_date if turn_date in idx else peak_date
    ai = idx.get(anchor, pi)
    lo = max(0, si - pre_days)
    hi = min(len(rows), max(ai, pi) + post_days + 1)
    out = []
    for r in rows[lo:hi]:
        o = safe_float(r.get("qfq_open")); h = safe_float(r.get("qfq_high"))
        l = safe_float(r.get("qfq_low")); c = safe_float(r.get("qfq_close"))
        if None in (o, h, l, c):
            continue
        out.append({
            "d": r["trade_date"], "o": round(o, 2), "h": round(h, 2), "l": round(l, 2), "c": round(c, 2),
            "v": round(float(r.get("volume") or 0.0), 0),
            "t": _fmt_pct(r.get("turnover_pct")),
            "p": _fmt_pct(r.get("pct_change_pct")),
        })
    return out


def export_hot_money_outputs(conn: sqlite3.Connection, out_dir: str | Path) -> dict[str, Any]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    summary = build_summary(conn)
    # stocks CSV
    stocks = [dict(r) for r in conn.execute(
        "SELECT stock_code, stock_name, board, lhb_days, lhb_records, up_lhb_days, first_lhb_date, last_lhb_date, "
        "is_hot_money, episode_count, best_gain_pct, best_episode_start, best_episode_peak, top_reasons "
        "FROM stocks WHERE is_hot_money = 1 ORDER BY best_gain_pct DESC, stock_code").fetchall()]
    s_path = out / "hot_money_stocks.csv"
    with s_path.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["股票代码", "股票名称", "板块", "龙虎榜上榜天数", "龙虎榜记录数", "上涨/活跃上榜天数",
                    "首次上榜日", "最近上榜日", "游资炒作波段数", "最大波段涨幅%", "最佳起点日", "最佳见顶日",
                    "主要上榜原因"])
        for s in stocks:
            w.writerow([s["stock_code"], s["stock_name"], s["board"], s["lhb_days"], s["lhb_records"],
                        s["up_lhb_days"], s["first_lhb_date"], s["last_lhb_date"], s["episode_count"],
                        s["best_gain_pct"], s["best_episode_start"], s["best_episode_peak"], s["top_reasons"]])
    # episodes CSV
    eps = [dict(r) for r in conn.execute(
        "SELECT e.*, s.board FROM episodes e LEFT JOIN stocks s ON s.stock_code=e.stock_code "
        "ORDER BY e.peak_date DESC, e.gain_pct DESC").fetchall()]
    e_path = out / "hot_money_episodes.csv"
    with e_path.open("w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["股票代码", "股票名称", "板块", "上涨起点日", "起点价(前复权)", "启动确认日", "启动确认价",
                    "见顶日", "最高价(前复权)", "见顶转折确认日", "转折确认价", "转折原因", "区间涨幅%",
                    "上涨天数", "涨停天数", "单日最大涨幅%", "连续涨停高度", "10日最大涨幅%", "龙虎榜次数",
                    "强上涨龙虎榜次数", "龙虎榜日期", "启动量比", "启动换手率%",
                    "见顶量比", "见顶换手率%", "见顶日涨跌幅%", "见顶上影线%", "见顶后最大回撤%", "见顶后20日收益%",
                    "启动5日量比", "见顶5日量比", "转折5日量比", "区间最大5日量比", "最大量比日期",
                    "放量异动天数(>=2x)", "缩量天数(<=0.5x)",
                    "见顶形态", "起点形态"])
        for e in eps:
            w.writerow([e["stock_code"], e["stock_name"], e.get("board"), e["start_date"], e["start_price"],
                        e["breakout_date"], e["breakout_price"], e["peak_date"], e["peak_price"],
                        e["turn_date"], e["turn_price"], e["turn_reason"], e["gain_pct"], e["days_to_peak"],
                        e["limit_up_days"], e["max_daily_gain_pct"], e.get("max_consecutive_limit_days"),
                        e.get("max_10d_gain_pct"), e["lhb_count"], e.get("strong_lhb_count"), e["lhb_dates"],
                        e["start_volume_ratio"], e["start_turnover_pct"], e["peak_volume_ratio"],
                        e["peak_turnover_pct"], e["peak_day_change_pct"], e["peak_upper_shadow_pct"],
                        e["post_peak_drawdown_pct"], e["post_peak_20d_return_pct"],
                        e.get("breakout_vol_ratio5"), e.get("peak_vol_ratio5"), e.get("turn_vol_ratio5"),
                        e.get("max_vol_ratio5"), e.get("max_vol_date"), e.get("high_vol_days"),
                        e.get("shrink_vol_days"), e["top_pattern"], e["start_pattern"]])
    # K-line CSV.gz（仅游资票，含不复权+前复权）
    hot_codes = [s["stock_code"] for s in stocks]
    k_path = out / "hot_money_kline.csv.gz"
    n_k = 0
    with k_path.open("wb") as raw_fh:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, compresslevel=6) as gz:
            text_fh = io.TextIOWrapper(gz, encoding="utf-8-sig", newline="")
            w = csv.writer(text_fh)
            w.writerow(["股票代码", "股票名称", "交易日期", "开盘(不复权)", "最高(不复权)", "最低(不复权)",
                        "收盘(不复权)", "开盘(前复权)", "最高(前复权)", "最低(前复权)", "收盘(前复权)",
                        "成交量(股)", "成交额(元)", "换手率%", "涨跌幅%"])
            names = {s["stock_code"]: s["stock_name"] for s in stocks}
            for code in hot_codes:
                for r in conn.execute(
                    "SELECT * FROM kline_daily WHERE stock_code=? ORDER BY trade_date", (code,)):
                    w.writerow([code, names.get(code, ""), r["trade_date"], r["open"], r["high"], r["low"],
                                r["close"], r["qfq_open"], r["qfq_high"], r["qfq_low"], r["qfq_close"],
                                r["volume"], r["amount"], r["turnover_pct"], r["pct_change_pct"]])
                    n_k += 1
            text_fh.flush()
            text_fh.detach()
    summary["kline_rows_exported"] = n_k
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    # Markdown 报告
    md = _build_markdown_report(summary)
    (out / "游资票复盘报告.md").write_text(md, encoding="utf-8")
    return {"stocks": len(stocks), "episodes": len(eps), "kline_rows": n_k,
            "files": {"stocks": str(s_path), "episodes": str(e_path), "kline": str(k_path),
                      "summary": str(out / "summary.json"), "report": str(out / "游资票复盘报告.md")},
            "summary": summary}


def _build_markdown_report(s: Mapping[str, Any]) -> str:
    lines = [
        "# A股游资票历史复盘报告（上涨起点与见顶转折点）",
        "",
        f"- 数据区间：龙虎榜 {s.get('lhb_start')} ~ {s.get('lhb_end')}（{s.get('lhb_trading_days')} 个交易日，"
        f"{s.get('lhb_records'):,} 条龙虎榜记录，覆盖 {s.get('lhb_stocks'):,} 只 A 股）",
        f"- 游资票：{s.get('hot_money_stocks'):,} 只；识别上涨波段 {s.get('episode_count'):,} 段"
        f"（其中多次波段个股 {s.get('multi_episode_stocks'):,} 只）",
        f"- 波段涨幅中位数 {s.get('gain_median')}%，平均 {s.get('gain_avg')}%，最大 {s.get('gain_max')}%；"
        f"起点到见顶中位用时 {s.get('days_median')} 个交易日（平均 {s.get('days_avg')}）",
        f"- 起点→见顶平均涨停天数 {s.get('limit_up_days_avg')} 天、平均龙虎榜 {s.get('lhb_count_avg')} 次；"
        f"见顶后最大回撤中位数 {s.get('post_drawdown_median')}%（平均 {s.get('post_drawdown_avg')}%）",
        f"- 生成时间：{s.get('generated_at')}",
        "",
        "## 一、口径说明",
        "",
        "1. **游资票池（候选）**：仅沪深主板（沪市 60 / 深市 00），已剔除 ST/*ST/退市整理股，不包含创业板（30）与科创板（68）；2024-01-01~2026-12-15 期间在交易所龙虎榜（上涨/活跃类原因）上榜的股票；",
        "2. **K线数据**：腾讯证券日线，收集不复权 + 前复权 OHLCV、成交额、换手率（2023-01-01~2026-12-15）；",
        "3. **游资炒作上涨波段**：对前复权收盘价做 15% ZigZag 波段切分；上涨波段需同时满足：",
        "   - 基础条件：低点到最高点涨幅 ≥80%、用时 ≤90 个交易日，区间内 ≥3 个涨停日、≥2 次龙虎榜，且（连续涨停高度≥3 或 10 日最大涨幅≥60%）；",
        "   - 区间内至少出现 1 次强上涨类龙虎榜（连续涨幅偏离/涨幅偏离）；",
        "   - 典型游资/妖股主升浪聚焦（满足其一）：涨幅≥150% 且龙虎榜≥3 次且（连续涨停≥5 或 10 日最大涨幅≥100%）；涨幅≥300% 且龙虎榜≥5 次；涨幅≥100% 且连续涨停≥5 且龙虎榜≥5 次；",
        "4. **上涨区间起始点**：取波段低点枢轴附近最低价所在交易日（`start_date/start_price`），并记录首次涨停或放量突破 20 日新高的启动确认日（`breakout_date`）；",
        "5. **行情到头转折点**：取波段最高价日（`peak_date/peak_price`），并记录右侧转折确认日（`turn_date`，定义为见顶后首次单日跌幅≤-7%、收盘跌破 MA10 或自最高收盘回撤≥10% 的最早一日）；",
        "6. **成交量异常波动**：5 日量比 = 当日成交量 / 前 5 个交易日平均成交量；≥2.0 记为放量异动（≥3.0 为巨量），≤0.5 记为缩量；重点观察启动确认日、见顶日、转折确认日及上涨区间的量能异动天数。",
        "",
        "## 二、上涨起点特征",
        "",
        f"- 平均启动量比（启动日成交量 / 前 20 日均量）：{s.get('start_volume_ratio_avg')}；放量启动占比 {s.get('start_volume_pct')}%",
        f"- 以涨停启动的波段占比：{s.get('start_limit_up_pct')}%；含突破 20 日新高信号占比：{s.get('start_breakout_pct')}%",
        f"- 起点形态分布：" + "；".join(f"{k} {v} 段" for k, v in (s.get("start_patterns") or {}).items()),
        "",
        "## 三、成交量异常波动特征",
        "",
        f"- 启动确认日 5 日量比中位 {s.get('breakout_vol5_median')}（平均 {s.get('breakout_vol5_avg')}）；启动即放量（≥2×）占比 {s.get('breakout_vol5_2x_pct')}%",
        f"- 见顶日 5 日量比中位 {s.get('peak_vol5_median')}（平均 {s.get('peak_vol5_avg')}）；高位放量（≥2×）占比 {s.get('peak_vol5_2x_pct')}%，巨量（≥3×）占比 {s.get('peak_vol5_3x_pct')}%",
        f"- 转折确认日 5 日量比中位 {s.get('turn_vol5_median')}（平均 {s.get('turn_vol5_avg')}）；上涨区间最大 5 日量比平均 {s.get('max_vol5_avg')}",
        f"- 上涨区间平均出现放量异动（≥2×）{s.get('high_vol_days_avg')} 天、缩量（≤0.5×）{s.get('shrink_vol_days_avg')} 天",
        "",
        "## 四、见顶转折特征",
        "",
        f"- 见顶日平均量比：{s.get('peak_volume_ratio_avg')}；出现高位放量（量比≥2）的波段占比 {s.get('top_high_volume_pct')}%",
        f"- 见顶日/次日常见断板或跌停转折：{s.get('top_limit_break_pct')}%；出现长上影：{s.get('top_upper_shadow_pct')}%",
        f"- 转折确认方式：" + "；".join(f"{k} {v} 段" for k, v in (s.get("turn_reasons") or {}).items()),
        f"- 见顶后 20 个交易日平均收益：{s.get('post20_return_avg')}%（完整样本 {s.get('post20_sample')} 段）；"
        f"见顶后 60 日内最大回撤平均 {s.get('post_drawdown_avg')}%",
        "",
        "## 五、涨幅分布",
        "",
        "| 区间 | 波段数 |",
        "| --- | ---: |",
    ]
    for k, v in (s.get("gain_buckets") or {}).items():
        lines.append(f"| {k} | {v} |")
    lines += ["", "## 六、涨幅最大的 20 个波段", "",
              "| 股票 | 起点日 | 起点价 | 见顶日 | 最高价 | 涨幅% | 天数 | 涨停天数 | 龙虎榜次数 | 见顶转折日 | 转折原因 | 见顶形态 |",
              "| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |"]
    for e in s.get("top_by_gain") or []:
        lines.append(f"| {e['stock_code']} {e['stock_name']} | {e['start_date']} | {e['start_price']} | "
                     f"{e['peak_date']} | {e['peak_price']} | {e['gain_pct']} | {e['days_to_peak']} | "
                     f"{e['limit_up_days']} | {e['lhb_count']} | {e.get('turn_date') or '—'} | "
                     f"{e.get('turn_reason') or '—'} | {e.get('top_pattern') or ''} |")
    lines += ["", "## 七、最近见顶的 20 个波段", "",
              "| 股票 | 起点日 | 见顶日 | 涨幅% | 天数 | 涨停天数 | 转折确认日 | 转折原因 | 见顶形态 |",
              "| --- | --- | --- | ---: | ---: | ---: | --- | --- | --- |"]
    for e in s.get("recent_episodes") or []:
        lines.append(f"| {e['stock_code']} {e['stock_name']} | {e['start_date']} | {e['peak_date']} | "
                     f"{e['gain_pct']} | {e['days_to_peak']} | {e['limit_up_days']} | "
                     f"{e.get('turn_date') or '—'} | {e.get('turn_reason') or '—'} | {e.get('top_pattern') or ''} |")
    lines += ["", "## 八、产物文件", "",
              "- `hot_money.db`：SQLite 数据库（lhb_records / stocks / kline_daily / episodes 等）",
              "- `hot_money_stocks.csv`：游资票清单及汇总",
              "- `hot_money_episodes.csv`：每个上涨波段的起点、见顶、转折确认及形态指标",
              "- `hot_money_kline.csv.gz`：游资票不复权+前复权日K线（CSV 压缩）",
              "- `summary.json`：机器可读汇总；根目录 `游资票复盘.html`：交互式复盘页面（K线+起点/见顶标注）",
              "", "> 仅用于历史数据研究与规则复盘，不构成投资建议。", ""]
    return "\n".join(lines)

# ------------------------------------------------------------------ 单文件复盘 HTML
_HOT_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>A股游资票历史复盘 · 上涨起点与见顶转折点</title>
<style>
:root{--bg:#f4f6fa;--card:#fff;--text:#1f2937;--muted:#6b7280;--line:#e5e7eb;--up:#d64545;--down:#1f9d55;--accent:#2563eb;--orange:#e67e22;--purple:#7c3aed}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font-family:"Microsoft YaHei","PingFang SC",system-ui,sans-serif;font-size:14px}
header{background:linear-gradient(135deg,#111827,#1e3a5f);color:#fff;padding:22px 28px}
header h1{margin:0 0 6px;font-size:24px}
header .sub{color:#cbd5e1;font-size:13px;line-height:1.6}
.wrap{max-width:1560px;margin:0 auto;padding:18px 22px 40px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:16px 0}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px}
.card .label{color:var(--muted);font-size:12px}
.card .val{font-size:22px;font-weight:700;margin-top:4px}
.card .hint{color:var(--muted);font-size:11px;margin-top:3px}
.insight{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 16px;margin-bottom:14px;font-size:13px;line-height:1.8;color:#374151}
.insight b{color:#111827}
.toolbar{display:flex;flex-wrap:wrap;gap:10px;align-items:center;background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px;margin-bottom:14px}
.toolbar input,.toolbar select{border:1px solid #d1d5db;border-radius:6px;padding:6px 9px;font-size:13px;background:#fff;color:var(--text)}
.toolbar input{width:180px}
.toolbar .note{color:var(--muted);font-size:12px;margin-left:auto}
.layout{display:grid;grid-template-columns:minmax(520px,46%) minmax(0,54%);gap:14px;align-items:start}
@media(max-width:1150px){.layout{grid-template-columns:1fr}}
.panel{background:var(--card);border:1px solid var(--line);border-radius:10px;overflow:hidden}
.panel-head{padding:10px 14px;border-bottom:1px solid var(--line);font-weight:700;display:flex;justify-content:space-between;align-items:center}
.panel-head .count{font-weight:400;color:var(--muted);font-size:12px}
.table-wrap{max-height:720px;overflow:auto}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{padding:7px 8px;border-bottom:1px solid #f0f1f4;text-align:left;white-space:nowrap}
th{position:sticky;top:0;background:#f8fafc;color:#475569;z-index:2;font-weight:600}
tbody tr{cursor:pointer}
tbody tr:hover{background:#f1f5ff}
tbody tr.active{background:#e0ecff}
.up{color:var(--up);font-weight:600}.down{color:var(--down);font-weight:600}
.badge{display:inline-block;padding:1px 6px;border-radius:999px;background:#eef2ff;color:#3730a3;font-size:11px;margin-right:4px}
.vol-tag{display:inline-block;padding:1px 7px;border-radius:999px;font-size:11px;margin:2px 4px 2px 0;font-family:ui-monospace,Consolas,monospace;border:1px solid transparent}
.vol-tag.hot{background:#fff7ed;color:#c2410c;border-color:#fdba74}
.vol-tag.warn{background:#fef3c7;color:#92400e;border-color:#fcd34d}
.vol-tag.cool{background:#eff6ff;color:#1d4ed8;border-color:#bfdbfe}
.vol-events{display:flex;flex-wrap:wrap;gap:4px;margin-top:5px;max-height:88px;overflow:auto}
.chart-box{height:540px;width:100%}
.detail{padding:12px 16px;border-top:1px solid var(--line);font-size:13px;line-height:1.8}
.detail .title{font-weight:700;font-size:15px;margin-bottom:4px}
.detail .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:4px 18px;color:#374151}
.muted{color:var(--muted)}
.kv{display:flex;gap:6px}.kv span:first-child{color:var(--muted)}
.empty{padding:28px;text-align:center;color:var(--muted)}
.loading{padding:50px;text-align:center;color:var(--muted)}
footer{text-align:center;color:var(--muted);font-size:12px;padding:18px}
</style>
</head>
<body>
<header>
  <h1>A股游资票历史复盘：上涨起点与见顶转折点</h1>
  <div class="sub" id="subTitle">数据加载中...</div>
</header>
<div class="wrap">
  <div class="cards" id="cards"></div>
  <div class="insight" id="insight"></div>
  <div class="toolbar">
    <input id="q" type="text" placeholder="搜索股票代码 / 名称（如 000158 / 常山北明）">
    <select id="year"><option value="">全部年份</option></select>
    <select id="mingain">
      <option value="0">全部涨幅</option>
      <option value="80">涨幅 ≥ 80%</option>
      <option value="100">涨幅 ≥ 100%</option>
      <option value="200">涨幅 ≥ 200%</option>
      <option value="500">涨幅 ≥ 500%</option>
    </select>
    <select id="sort">
      <option value="peak_desc">按见顶日期 ↓</option>
      <option value="gain_desc">按涨幅 ↓</option>
      <option value="start_desc">按起点日期 ↓</option>
      <option value="start_asc">按起点日期 ↑</option>
      <option value="days_asc">按上涨天数 ↑</option>
      <option value="lhb_desc">按龙虎榜次数 ↓</option>
    </select>
    <span class="note" id="tableNote"></span>
  </div>
  <div class="layout">
    <div class="panel">
      <div class="panel-head"><span>游资炒作波段列表</span><span class="count" id="listCount"></span></div>
      <div class="table-wrap" id="tableWrap"><div class="loading">正在解压内置K线数据...</div></div>
    </div>
    <div class="panel">
      <div class="panel-head"><span id="chartTitle">K线复盘</span><span class="count" id="chartSub"></span></div>
      <div id="chart" class="chart-box"></div>
      <div class="detail" id="detail"><div class="empty">请选择左侧一个波段查看K线与拐点标注</div></div>
    </div>
  </div>
</div>
<footer>数据来源：交易所龙虎榜披露数据（新浪财经转载） + 腾讯证券日线（前复权/不复权）；仅用于历史复盘与研究，不构成投资建议。</footer>
<script>
/*__ECHARTS__*/
</script>
<script id="hm-data" type="application/octet-stream">__PAYLOAD__</script>
<script>
(function(){
  const fmtPct = v => (v===null||v===undefined) ? '—' : (Number(v)>=0?'+':'') + Number(v).toFixed(1) + '%';
  const fmtNum = (v,n=2) => (v===null||v===undefined||isNaN(v)) ? '—' : Number(v).toFixed(n);
  const $ = id => document.getElementById(id);
  async function decodePayload(b64){
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i=0;i<bin.length;i++) bytes[i] = bin.charCodeAt(i);
    if (typeof DecompressionStream !== 'undefined') {
      const ds = new DecompressionStream('gzip');
      const stream = new Blob([bytes]).stream().pipeThrough(ds);
      const text = await new Response(stream).text();
      return JSON.parse(text);
    }
    throw new Error('当前浏览器不支持 DecompressionStream，请使用新版 Edge/Chrome 打开');
  }
  let P = null, chart = null, filtered = [], currentId = null;
  const esc = s => String(s===null||s===undefined?'':s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  function renderCards(){
    const s = P.summary;
    const cards = [
      ['龙虎榜区间', (s.lhb_start||'').slice(0,7)+' ~ '+(s.lhb_end||'').slice(0,7), s.lhb_trading_days+' 个交易日 · '+Number(s.lhb_records).toLocaleString()+' 条记录'],
      ['龙虎榜 A 股', Number(s.lhb_stocks).toLocaleString()+' 只', '上涨/活跃类上榜后进入游资波段筛选'],
      ['游资炒作股票', Number(s.hot_money_stocks).toLocaleString()+' 只', '含 '+Number(s.episode_count).toLocaleString()+' 个上涨波段'],
      ['波段涨幅中位数', '+'+fmtNum(s.gain_median,1)+'%', '平均 +'+fmtNum(s.gain_avg,1)+'% · 最高 +'+fmtNum(s.gain_max,1)+'%'],
      ['起点→见顶中位', fmtNum(s.days_median,0)+' 天', '平均 '+fmtNum(s.days_avg,1)+' 天 '+fmtNum(s.limit_up_days_avg,1)+' 个涨停'],
      ['见顶后回撤中位', '-'+fmtNum(Math.abs(s.post_drawdown_median||0),1)+'%', '见顶后20日平均 '+fmtPct(s.post20_return_avg)],
    ];
    $('cards').innerHTML = cards.map(c => `<div class="card"><div class="label">${esc(c[0])}</div><div class="val">${esc(c[1])}</div><div class="hint">${esc(c[2])}</div></div>`).join('');
    $('subTitle').textContent = `龙虎榜 ${s.lhb_start} ~ ${s.lhb_end} · K线 2023-01-01 ~ 2026-12-15（前复权） · 生成时间 ${s.generated_at}`;
    $('insight').innerHTML = `<b>上涨起点特征：</b>涨停启动占比 ${fmtNum(s.start_limit_up_pct,1)}%，放量启动占比 ${fmtNum(s.start_volume_pct,1)}%，突破20日新高占比 ${fmtNum(s.start_breakout_pct,1)}%，启动日平均20日量比 ${fmtNum(s.start_volume_ratio_avg,2)}。<br>` +
      `<b>成交量异常波动（5日量比）：</b>启动确认日中位 ${fmtNum(s.breakout_vol5_median,2)}×（放量≥2×占比 ${fmtNum(s.breakout_vol5_2x_pct,1)}%）；见顶日中位 ${fmtNum(s.peak_vol5_median,2)}×（高位放量≥2×占比 ${fmtNum(s.peak_vol5_2x_pct,1)}%，巨量≥3×占比 ${fmtNum(s.peak_vol5_3x_pct,1)}%）；上涨区间平均放量异动 ${fmtNum(s.high_vol_days_avg,1)} 天、缩量 ${fmtNum(s.shrink_vol_days_avg,1)} 天。<br>` +
      `<b>见顶转折特征：</b>见顶日平均20日量比 ${fmtNum(s.peak_volume_ratio_avg,2)}；高位放量占比 ${fmtNum(s.top_high_volume_pct,1)}%，长上影占比 ${fmtNum(s.top_upper_shadow_pct,1)}%，断板/跌停转折占比 ${fmtNum(s.top_limit_break_pct,1)}%，跌破10日线占比 ${fmtNum(s.top_break_ma10_pct,1)}%。<br>` +
      `<b>转折确认方式：</b>` + Object.entries(s.turn_reasons||{}).map(([k,v])=>`${esc(k)} ${v} 段`).join('；') + `。`;
  }
  function fillYears(){
    const years = Object.keys(P.summary.year_counts||{}).sort().reverse();
    $('year').innerHTML = '<option value="">全部年份</option>' + years.map(y=>`<option value="${y}">${y} 年</option>`).join('');
  }
  function applyFilters(){
    const q = $('q').value.trim();
    const y = $('year').value;
    const mg = Number($('mingain').value||0);
    const sort = $('sort').value;
    filtered = P.episodes.filter(e => {
      if (q && !(e.code.includes(q) || (e.name||'').includes(q))) return false;
      if (y && !(e.peak_date||'').startsWith(y)) return false;
      if (Number(e.gain_pct||0) < mg) return false;
      return true;
    });
    const cmp = {
      peak_desc:(a,b)=> (b.peak_date||'').localeCompare(a.peak_date||''),
      gain_desc:(a,b)=> Number(b.gain_pct||0)-Number(a.gain_pct||0),
      start_desc:(a,b)=> (b.start_date||'').localeCompare(a.start_date||''),
      start_asc:(a,b)=> (a.start_date||'').localeCompare(b.start_date||''),
      days_asc:(a,b)=> Number(a.days_to_peak||0)-Number(b.days_to_peak||0),
      lhb_desc:(a,b)=> Number(b.lhb_count||0)-Number(a.lhb_count||0),
    }[sort];
    filtered.sort(cmp);
    $('listCount').textContent = `共 ${filtered.length} 段`;
    const show = filtered.slice(0, 400);
    $('tableNote').textContent = filtered.length>400 ? `共 ${filtered.length} 段，列表显示前 400 段（请用搜索/筛选缩小范围）` : `共 ${filtered.length} 段`;
    if (!show.length){ $('tableWrap').innerHTML = '<div class="empty">没有匹配的波段</div>'; return; }
    let html = '<table><thead><tr><th>#</th><th>股票</th><th>上涨起点</th><th>启动确认</th><th>见顶日</th><th>见顶转折</th><th>涨幅</th><th>天数</th><th>量能异动</th><th>涨停/连板</th><th>龙虎榜</th><th>见顶形态</th></tr></thead><tbody>';
    show.forEach((e, idx) => {
      html += `<tr data-id="${e.id}" class="${e.id===currentId?'active':''}"><td>${idx+1}</td><td><b>${esc(e.code)}</b> ${esc(e.name)}</td>` +
        `<td>${esc(e.start_date)}<br><span class="muted">${fmtNum(e.start_price)}</span></td>` +
        `<td>${esc(e.breakout_date)}</td><td>${esc(e.peak_date)}<br><span class="muted">${fmtNum(e.peak_price)}</span></td>` +
        `<td>${esc(e.turn_date||'—')}</td><td class="${Number(e.gain_pct)>=0?'up':'down'}">${fmtPct(e.gain_pct)}</td>` +
        `<td>${e.days_to_peak}</td><td>${e.high_vol_days||0} 天<br><span class="muted">最大 ${fmtNum(e.max_vol_ratio5,1)}×</span></td><td>${e.limit_up_days} / ${e.max_consecutive_limit_days||0}</td><td>${e.lhb_count}</td>` +
        `<td><span class="badge">${esc(e.top_pattern||'')}</span></td></tr>`;
    });
    html += '</tbody></table>';
    $('tableWrap').innerHTML = html;
    $('tableWrap').querySelectorAll('tbody tr').forEach(tr => tr.addEventListener('click', () => selectEpisode(Number(tr.dataset.id))));
    if (currentId && !filtered.some(e=>e.id===currentId)) { currentId=null; }
    if (!currentId) { currentId = show[0].id; }
    selectEpisode(currentId, false);
  }
  function selectEpisode(id, scrollTable){
    const e = P.episodes.find(x=>x.id===id); if (!e) return;
    currentId = id;
    $('tableWrap').querySelectorAll('tbody tr').forEach(tr => tr.classList.toggle('active', Number(tr.dataset.id)===id));
    const w = P.charts[String(id)]; if (!w) return;
    $('chartTitle').textContent = `${e.code} ${e.name} · 上涨起点与见顶转折`;
    $('chartSub').textContent = `${e.start_date} → ${e.peak_date} · +${fmtNum(e.gain_pct,1)}% · 5日量比：启动 ${fmtNum(e.breakout_vol_ratio5,2)}× / 见顶 ${fmtNum(e.peak_vol_ratio5,2)}× / 最大 ${fmtNum(e.max_vol_ratio5,2)}×`;
    const bars = w.bars, dates = bars.map(b=>b.d);
    const kdata = bars.map(b=>[b.o,b.c,b.l,b.h]);
    const volColor = t => t==='巨量' ? '#f7b955' : (t==='放量' ? '#ff8a3c' : (t==='缩量' ? '#5b8def' : '#94a3b8'));
    const vols = bars.map(b=>{
      const r = (b.r===null||b.r===undefined) ? null : Number(b.r);
      let color = b.c>=b.o ? '#d64545' : '#1f9d55', opacity = 0.62;
      if (r!==null && r>=3) { color='#f7b955'; opacity=1; }
      else if (r!==null && r>=2) { color='#ff8a3c'; opacity=0.95; }
      else if (r!==null && r<=0.5) { color='#5b8def'; opacity=0.6; }
      return {value:b.v, itemStyle:{color:color, opacity:opacity}};
    });
    const volByDate = {}; bars.forEach(b=>{ volByDate[b.d] = b.v; });
    const vevents = (w.vol_events||[]);
    const chosen = vevents.filter(x=>x && (x.key || x.type==='巨量')).slice(0,12);
    const extraShrink = vevents.filter(x=>x && x.type==='缩量' && !chosen.some(c=>c.d===x.d)).sort((a,b)=>a.r-b.r).slice(0,2);
    const markEvents = chosen.concat(extraShrink).sort((a,b)=>String(a.d).localeCompare(String(b.d)));
    const volPoints = markEvents.filter(x=>volByDate[x.d]!==undefined).map(x=>({
      coord:[x.d, volByDate[x.d]],
      value:(Number(x.r)>=1 ? Number(x.r).toFixed(1) : Number(x.r).toFixed(2))+'×',
      itemStyle:{color:volColor(x.type)}
    }));
    function ma(n){ return bars.map((_,i)=>{ if(i<n-1) return '-'; let s=0; for(let j=i-n+1;j<=i;j++) s+=bars[j].c; return +(s/n).toFixed(2); }); }
    const markLines = [
      {xAxis:w.start, name:'上涨起点', lineStyle:{color:'#e67e22', width:2, type:'dashed'}, label:{formatter:'上涨起点', color:'#b45309', fontSize:10}},
      {xAxis:w.breakout, name:'启动确认', lineStyle:{color:'#2563eb', width:1.5, type:'dotted'}, label:{formatter:'启动确认', color:'#1d4ed8', fontSize:10}},
      {xAxis:w.peak, name:'见顶高点', lineStyle:{color:'#d64545', width:2, type:'solid'}, label:{formatter:'见顶高点', color:'#b91c1c', fontSize:10}},
    ];
    if (w.turn) markLines.push({xAxis:w.turn, name:'转折确认', lineStyle:{color:'#7c3aed', width:2, type:'dashed'}, label:{formatter:'转折确认', color:'#6d28d9', fontSize:10}});
    const points = [
      {coord:[w.start, e.start_price], name:'起点', value:'起点 '+fmtNum(e.start_price), itemStyle:{color:'#e67e22'}, label:{color:'#b45309', fontWeight:'bold', fontSize:10}},
      {coord:[w.peak, e.peak_price], name:'最高', value:'最高 '+fmtNum(e.peak_price), itemStyle:{color:'#d64545'}, label:{color:'#b91c1c', fontWeight:'bold', fontSize:10}},
    ];
    const option = {
      animation:false,
      tooltip:{trigger:'axis', axisPointer:{type:'cross'}, formatter: params => {
        const p = params.find(x=>x.seriesName==='K线'); let html = p ? p.axisValue : '';
        const idx = dates.indexOf(p ? p.axisValue : '');
        if (idx>=0){
          const b=bars[idx]; const r=(b.r===null||b.r===undefined)?null:Number(b.r);
          const vrTxt = r===null ? '—' : (r.toFixed(2)+'×'+(r>=3?'（巨量）':(r>=2?'（放量异动）':(r<=0.5?'（缩量）':''))));
          const ev = vevents.find(x=>x.d===(p?p.axisValue:''));
          html += `<br>开 ${b.o} 高 ${b.h} 低 ${b.l} 收 ${b.c}<br>涨跌 ${fmtPct(b.p)} 换手 ${b.t===null?'—':b.t+'%'}<br>成交量 ${fmtNum(b.v/10000,1)} 万股 · 5日量比 <b>${vrTxt}</b>` +
            (ev ? `<br><span style="color:${volColor(ev.type)};font-weight:700">量能信号：${esc(ev.type)} ${fmtNum(ev.r,2)}×</span>` : '');
        }
        return html;
      }},
      axisPointer:{link:[{xAxisIndex:'all'}]},
      grid:[{left:62,right:24,top:58,height:'52%'},{left:62,right:24,top:'68%',height:'18%'}],
      xAxis:[
        {type:'category',data:dates,gridIndex:0,boundaryGap:true,axisLabel:{color:'#6b7280',fontSize:11},axisLine:{lineStyle:{color:'#cbd5e1'}},splitLine:{show:false}},
        {type:'category',data:dates,gridIndex:1,boundaryGap:true,axisLabel:{show:false},axisLine:{lineStyle:{color:'#cbd5e1'}},splitLine:{show:false}}
      ],
      yAxis:[
        {scale:true,gridIndex:0,splitArea:{show:false},axisLabel:{color:'#6b7280',fontSize:11},splitLine:{lineStyle:{color:'#f1f5f9'}}},
        {scale:true,gridIndex:1,name:'成交量',nameTextStyle:{color:'#6b7280',fontSize:10},axisLabel:{show:false},splitLine:{show:false}}
      ],
      dataZoom:[{type:'inside',xAxisIndex:[0,1],start:0,end:100},{type:'slider',xAxisIndex:[0,1],top:'89%',height:18,borderColor:'#e5e7eb'}],
      legend:{top:8,left:62,textStyle:{color:'#4b5563',fontSize:11},data:['K线','MA5','MA10','MA20','成交量']},
      series:[
        {name:'K线',type:'candlestick',xAxisIndex:0,yAxisIndex:0,data:kdata,
         itemStyle:{color:'#d64545',color0:'#1f9d55',borderColor:'#d64545',borderColor0:'#1f9d55'},
         markLine:{symbol:'none',silent:true,label:{position:'insideEndTop',fontSize:11},data:markLines},
         markPoint:{symbol:'pin',symbolSize:46,data:points}},
        {name:'MA5',type:'line',data:ma(5),smooth:true,symbol:'none',lineStyle:{width:1.2,color:'#f59e0b'}},
        {name:'MA10',type:'line',data:ma(10),smooth:true,symbol:'none',lineStyle:{width:1.2,color:'#2563eb'}},
        {name:'MA20',type:'line',data:ma(20),smooth:true,symbol:'none',lineStyle:{width:1.2,color:'#9ca3af'}},
        {name:'成交量',type:'bar',xAxisIndex:1,yAxisIndex:1,data:vols,barWidth:'60%',
         markPoint:{symbol:'circle',symbolSize:25,label:{show:true,position:'inside',color:'#0b1220',fontSize:9,fontWeight:'bold',formatter:p=>p.value},data:volPoints}}
      ]
    };
    if (!chart) chart = echarts.init($('chart'));
    chart.setOption(option, true);
    const lhb = (()=>{ try { return JSON.parse(e.lhb_dates||'[]'); } catch(_) { return []; } })();
    const eventsHTML = vevents.length
      ? '<div class="vol-events">' + vevents.map(x=>`<span class="vol-tag ${x.type==='巨量'?'warn':(x.type==='放量'?'hot':'cool')}">${esc(String(x.d).slice(5))} ${esc(x.type)} ${fmtNum(x.r, Number(x.r)>=1?1:2)}×${x.p!=null?(' '+fmtPct(x.p)):''}</span>`).join('') + '</div>'
      : '<div class="muted" style="margin-top:4px">本波段窗口未出现明显放量/缩量异动（5日量比≥2× 或 ≤0.5×）。</div>';
    $('detail').innerHTML = `<div class="title">${esc(e.code)} ${esc(e.name)} <span class="muted" style="font-weight:400">（${esc(e.board||'')}）</span></div>` +
      `<div class="grid">` +
      `<div><span class="muted">上涨起点：</span>${esc(e.start_date)} 最低 ${fmtNum(e.start_price)}（${esc(e.start_pattern||'')}）</div>` +
      `<div><span class="muted">启动确认：</span>${esc(e.breakout_date)} 收盘 ${fmtNum(e.breakout_price)} · 5日量比 ${fmtNum(e.breakout_vol_ratio5,2)}× · 20日量比 ${fmtNum(e.start_volume_ratio,2)} · 换手 ${fmtNum(e.start_turnover_pct)}%</div>` +
      `<div><span class="muted">见顶高点：</span>${esc(e.peak_date)} 最高 ${fmtNum(e.peak_price)}（${esc(e.top_pattern||'')}）</div>` +
      `<div><span class="muted">顶部量能：</span>5日量比 ${fmtNum(e.peak_vol_ratio5,2)}× · 20日量比 ${fmtNum(e.peak_volume_ratio,2)} · 换手 ${fmtNum(e.peak_turnover_pct)}% · 当日涨跌 ${fmtPct(e.peak_day_change_pct)} · 上影 ${fmtNum(e.peak_upper_shadow_pct)}%</div>` +
      `<div><span class="muted">转折确认：</span>${esc(e.turn_date||'未确认')} ${e.turn_price?('收 '+fmtNum(e.turn_price)):''} · 5日量比 ${fmtNum(e.turn_vol_ratio5,2)}× · ${esc(e.turn_reason||'')}</div>` +
      `<div><span class="muted">区间量能异动：</span>最大5日量比 ${fmtNum(e.max_vol_ratio5,2)}×${e.max_vol_date?('（'+esc(e.max_vol_date)+'）'):''} · 放量≥2× ${e.high_vol_days||0} 天 · 缩量≤0.5× ${e.shrink_vol_days||0} 天</div>` +
      `<div><span class="muted">区间表现：</span>涨幅 +${fmtNum(e.gain_pct)}% · ${e.days_to_peak} 天 · ${e.limit_up_days} 涨停（最高 ${e.max_consecutive_limit_days||0} 连板） · 10日最大 +${fmtNum(e.max_10d_gain_pct)}%</div>` +
      `<div><span class="muted">龙虎榜：</span>区间内 ${e.lhb_count} 次（强上涨 ${e.strong_lhb_count||0} 次）</div>` +
      `<div><span class="muted">见顶之后：</span>60日内最大回撤 -${fmtNum(e.post_peak_drawdown_pct)}% · 20日收益 ${fmtPct(e.post_peak_20d_return_pct)}</div>` +
      `</div><div class="muted" style="margin-top:6px">成交量异常波动明细（5日量比 = 当日量/前5日均量；橙=放量≥2×，金=巨量≥3×，蓝=缩量≤0.5×）</div>${eventsHTML}` +
      `<div class="muted" style="margin-top:6px">区间龙虎榜日期：${esc(lhb.join('、')||'—')}</div>`;  }
  async function boot(){
    try{
      P = await decodePayload($('hm-data').textContent.trim());
      renderCards(); fillYears();
      $('q').addEventListener('input', ()=>{ currentId=null; applyFilters(); });
      ['year','mingain','sort'].forEach(id=>$(id).addEventListener('change', ()=>{ currentId=null; applyFilters(); }));
      window.addEventListener('resize', ()=>{ if(chart) chart.resize(); });
      applyFilters();
    }catch(err){
      $('tableWrap').innerHTML = '<div class="empty">加载失败：'+esc(err.message||err)+'</div>';
      console.error(err);
    }
  }
  boot();
})();
</script>
</body>
</html>
"""


def build_embedded_hot_payload(conn: sqlite3.Connection) -> dict[str, Any]:
    """构建可嵌入原网站（单文件 HTML / HTTP API）的游资票数据：仅沪深主板非 ST。"""
    summary = build_summary(conn)
    episodes = [dict(r) for r in conn.execute(
        "SELECT e.*, s.board FROM episodes e LEFT JOIN stocks s ON s.stock_code=e.stock_code "
        "WHERE (e.stock_code LIKE '60%' OR e.stock_code LIKE '00%') "
        "AND e.stock_name NOT LIKE '%ST%' AND e.stock_name NOT LIKE '%退%' "
        "ORDER BY e.peak_date DESC, e.gain_pct DESC").fetchall()]
    ep_by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in episodes:
        ep_by_code[e["stock_code"]].append(e)
    charts: dict[str, Any] = {}
    for code, eps in ep_by_code.items():
        rows = [dict(r) for r in conn.execute(
            "SELECT trade_date, qfq_open, qfq_high, qfq_low, qfq_close, volume, turnover_pct, pct_change_pct "
            "FROM kline_daily WHERE stock_code = ? ORDER BY trade_date", (code,)).fetchall()]
        if not rows:
            continue
        idx = {r["trade_date"]: i for i, r in enumerate(rows)}
        all_dates = [r["trade_date"] for r in rows]
        all_vols = [float(r.get("volume") or 0.0) for r in rows]
        vr5s = _vol_ratio5_series(all_vols)
        for e in eps:
            si = idx.get(e["start_date"])
            pi = idx.get(e["peak_date"])
            if si is None or pi is None:
                continue
            bi = idx.get(e.get("breakout_date") or e["start_date"], si)
            ti = idx.get(e.get("turn_date")) if e.get("turn_date") else None
            vol_stats = _episode_volume_stats(all_dates, all_vols, si, bi, pi, ti)
            e.update(vol_stats)
            anchor = e.get("turn_date") if e.get("turn_date") in idx else e["peak_date"]
            ai = idx.get(anchor, pi)
            lo = max(0, si - 55)
            hi = min(len(rows), max(pi, ai) + 45 + 1)
            bars = []
            for ri in range(lo, hi):
                r = rows[ri]
                o = safe_float(r.get("qfq_open")); h = safe_float(r.get("qfq_high"))
                l = safe_float(r.get("qfq_low")); c = safe_float(r.get("qfq_close"))
                if None in (o, h, l, c):
                    continue
                bars.append({"d": r["trade_date"], "o": round(o, 2), "h": round(h, 2),
                             "l": round(l, 2), "c": round(c, 2),
                             "v": round(float(r.get("volume") or 0.0), 0),
                             "r": vr5s[ri],
                             "t": _fmt_pct(r.get("turnover_pct")),
                             "p": _fmt_pct(r.get("pct_change_pct"))})
            event_hi = min(len(rows), max(pi, ti if ti is not None else pi) + 11)
            vol_events = []
            for ri in range(si, event_hi):
                rv = vr5s[ri]
                if rv is None:
                    continue
                if rv >= 3.0:
                    kind = "巨量"
                elif rv >= 2.0:
                    kind = "放量"
                elif rv <= 0.5:
                    kind = "缩量"
                else:
                    continue
                vol_events.append({"d": rows[ri]["trade_date"], "r": rv, "type": kind,
                                   "p": _fmt_pct(rows[ri].get("pct_change_pct")),
                                   "key": rows[ri]["trade_date"] in (e["start_date"], e.get("breakout_date"), e["peak_date"], e.get("turn_date"))})
            charts[str(e["episode_id"])] = {
                "bars": bars, "start": e["start_date"], "breakout": e["breakout_date"],
                "peak": e["peak_date"], "turn": e.get("turn_date"),
                "vol_events": vol_events[:60],
            }
    compact_eps = []
    for e in episodes:
        compact_eps.append({
            "id": e["episode_id"], "code": e["stock_code"], "name": e["stock_name"], "board": e.get("board"),
            "start_date": e["start_date"], "start_price": e["start_price"],
            "breakout_date": e["breakout_date"], "breakout_price": e["breakout_price"],
            "peak_date": e["peak_date"], "peak_price": e["peak_price"],
            "turn_date": e.get("turn_date"), "turn_price": e.get("turn_price"),
            "turn_reason": e.get("turn_reason"), "gain_pct": e.get("gain_pct"),
            "days_to_peak": e.get("days_to_peak"), "limit_up_days": e.get("limit_up_days"),
            "max_consecutive_limit_days": e.get("max_consecutive_limit_days"),
            "max_10d_gain_pct": e.get("max_10d_gain_pct"), "lhb_count": e.get("lhb_count"),
            "strong_lhb_count": e.get("strong_lhb_count"), "lhb_dates": e.get("lhb_dates"),
            "start_volume_ratio": e.get("start_volume_ratio"),
            "start_turnover_pct": e.get("start_turnover_pct"),
            "peak_volume_ratio": e.get("peak_volume_ratio"),
            "peak_turnover_pct": e.get("peak_turnover_pct"),
            "peak_day_change_pct": e.get("peak_day_change_pct"),
            "peak_upper_shadow_pct": e.get("peak_upper_shadow_pct"),
            "breakout_vol_ratio5": e.get("breakout_vol_ratio5"),
            "peak_vol_ratio5": e.get("peak_vol_ratio5"),
            "turn_vol_ratio5": e.get("turn_vol_ratio5"),
            "max_vol_ratio5": e.get("max_vol_ratio5"),
            "max_vol_date": e.get("max_vol_date"),
            "high_vol_days": e.get("high_vol_days"),
            "shrink_vol_days": e.get("shrink_vol_days"),
            "post_peak_drawdown_pct": e.get("post_peak_drawdown_pct"),
            "post_peak_20d_return_pct": e.get("post_peak_20d_return_pct"),
            "top_pattern": e.get("top_pattern"), "start_pattern": e.get("start_pattern"),
        })
    sm = {k: v for k, v in summary.items() if k not in ("top_by_gain", "recent_episodes")}
    return {"summary": sm, "episodes": compact_eps, "charts": charts}


def build_hot_money_html(conn: sqlite3.Connection, output_path: str | Path | None = None) -> dict[str, Any]:
    """生成单文件离线复盘页面（内置压缩K线窗口与统计摘要，双击可直接打开）。"""
    from config import BASE_DIR, WEB_STATIC_DIR

    payload = build_embedded_hot_payload(conn)
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz = gzip.compress(raw, compresslevel=6)
    b64 = base64.b64encode(gz).decode("ascii")
    echarts_path = Path(WEB_STATIC_DIR) / "echarts.min.js"
    echarts_js = echarts_path.read_text(encoding="utf-8").replace("</script", "<\\/script")
    html = _HOT_HTML_TEMPLATE.replace("/*__ECHARTS__*/", echarts_js).replace("__PAYLOAD__", b64)
    out = Path(output_path) if output_path else (Path(BASE_DIR) / HOT_HTML_NAME)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(html, encoding="utf-8", newline="\n")
    os.replace(tmp, out)
    return {"path": str(out), "bytes": out.stat().st_size, "episodes": len(payload["episodes"]),
            "charts": len(payload["charts"]), "payload_json_bytes": len(raw), "gzip_bytes": len(gz),
            "payload_mb": round(len(raw) / 1e6, 2), "html_mb": round(out.stat().st_size / 1e6, 2)}
