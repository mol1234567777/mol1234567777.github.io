# -*- coding: utf-8 -*-
from __future__ import annotations

import argparse
import atexit
import bisect
import contextlib
import csv
import importlib.util
import io
import json
import logging
import math
import multiprocessing
import os
import re
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid
import webbrowser
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import asdict, dataclass, fields, replace
from datetime import date, datetime, time as dt_time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence

from config import *
from utils import *
from database.db import get_connection, get_schema_version, init_db, transaction
from database.repository import *
from database.migrations import migrate_to_v3
from collectors.providers import *
from collectors.trading_calendar import *
from collectors.stock_universe import *
from collectors.quotes import *
from collectors.quotes import _provider_workers
from collectors.limit_up_pool import *
from services.quality import *
from services.reports import *
from strategies.limit_rules import *
from database.status_history import refresh_stock_status_history
from database.seal_records import refresh_limit_up_seal_records

# ============================================================================
logger = logging.getLogger("astock")

# 主数据源连续失败达到该数量即判定为限流/不可用，提前熔断并切换到备用数据源，
# 避免在坏数据源上把全市场 3000 多只股票逐个重试一遍（可把数十分钟缩短到数秒）。
_PROVIDER_BREAKER_STREAK = 8


class PipelineError(RuntimeError):
    """流水线前置条件或致命错误。"""


def setup_logging(settings: Settings, level: int = logging.INFO, console: bool = True) -> Path:
    """控制台 + 按大小滚动的 UTF-8 文件日志（logs/application.log）。"""
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    log_path = settings.log_dir / "application.log"
    root = logging.getLogger()
    root.setLevel(level)
    for h in list(root.handlers):
        root.removeHandler(h)
        try:
            h.close()
        except Exception:  # noqa: BLE001
            pass
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", "%Y-%m-%d %H:%M:%S")
    fh = RotatingFileHandler(log_path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(fh)
    if console:
        stream = sys.stdout
        try:
            if hasattr(stream, "reconfigure"):
                stream.reconfigure(errors="replace")
        except Exception:  # noqa: BLE001
            pass
        sh = logging.StreamHandler(stream)
        sh.setFormatter(fmt)
        root.addHandler(sh)
    for noisy in ("urllib3", "requests", "akshare", "baostock"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return log_path


def _make_run_id(trade_date: str) -> str:
    return f"{compact_date(trade_date)}-{now_shanghai().strftime('%H%M%S')}-{uuid.uuid4().hex[:4]}"


def _params_snapshot(settings: Settings) -> dict[str, Any]:
    return {
        "app_version": APP_VERSION,
        "lookback_trading_days": settings.lookback_trading_days,
        "min_required_trading_days": settings.min_required_trading_days,
        "fetch_buffer_trading_days": settings.fetch_buffer_trading_days,
        "quote_providers": list(settings.quote_providers),
        "max_workers": settings.max_workers,
        "use_process_pool": settings.use_process_pool,
        "max_retries": settings.max_retries,
        "min_target_date_coverage": settings.min_target_date_coverage,
        "max_failed_ratio": settings.max_failed_ratio,
        "max_stocks": settings.max_stocks,
        "data_cutoff": settings.data_cutoff.strftime("%H:%M"),
    }


def _empty_quality(run_id: str, trade_date: str) -> dict[str, Any]:
    return {
        "run_id": run_id, "trade_date": trade_date, "window_start": None, "evaluated_stocks": 0,
        "target_date_stocks": 0, "target_date_coverage": 0.0, "latest_market_date": None, "data_ready": False,
        "checks": [], "run_checks": [], "issue_counts": {"error": 0, "warning": 0, "info": 0},
        "affected_stocks": 0, "error_stocks": 0, "warning_stocks": 0, "pool_check": None, "log_rows": 0,
    }


def _format_duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}s"
    minutes, sec = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m{sec:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m{sec:02d}s"


def _new_record() -> dict[str, Any]:
    return {"raw_ok": False, "raw_error": None, "raw_error_type": None, "raw_provider": None,
            "adj_ok": False, "adj_error": None, "adj_error_type": None, "adj_provider": None,
            "has_target_bar": False, "has_target_adjusted": False, "target_suspended": False}


def run_collection(
    settings: Settings,
    requested_date: str | None = None,
    force: bool = False,
    now: datetime | None = None,
    progress_callback: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """执行一次每日数据采集（见文件头部说明）。

    progress_callback(stage, message, processed, total, progress) 可选：用于网站手动更新任务的实时进度展示。
    """
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.export_dir.mkdir(parents=True, exist_ok=True)
    conn = init_db(settings.db_path)

    def emit(stage: str, message: str = "", processed: int = 0, total: int = 0,
             progress: float | None = None) -> None:
        if progress_callback is None:
            return
        try:
            progress_callback(stage=stage, message=message, processed=int(processed),
                              total=int(total), progress=progress)
        except Exception:  # noqa: BLE001 - 进度回调失败不影响采集
            pass

    # ---------- 前置阶段（失败直接抛出，不产生运行记录） ----------
    try:
        cal = refresh_trading_calendar(conn)
        if not cal["ok"]:
            raise PipelineError(f"无法获取交易日历且本地无缓存：{cal.get('error')}")
        target_date, date_note = resolve_target_trade_date(conn, requested_date, settings.data_cutoff, now)
        logger.info("目标交易日：%s（%s）", target_date, date_note)
        if not force and has_successful_full_run(conn, target_date):
            prev = get_latest_run(conn, trade_date=target_date, statuses=("success",), full_only=True)
            msg = (f"{target_date} 已存在完整成功运行 {prev['run_id'] if prev else ''}，"
                   "本次跳过采集（如需重跑请加 --force）")
            logger.warning(msg)
            emit("skipped", msg, processed=0, total=0, progress=1.0)
            conn.close()
            return {"run_id": prev["run_id"] if prev else None, "trade_date": target_date, "status": "skipped",
                    "skipped": True, "message": msg, "data_ready": True, "run": prev, "quality": None,
                    "report": None, "date_note": date_note}
        stock_refresh = sync_stock_basic(conn, target_date)
        if not stock_refresh["ok"]:
            raise PipelineError(f"股票基本信息刷新失败且本地无可用股票池：{stock_refresh.get('error')}")
        all_universe = list_stocks(conn, in_universe_only=True)
        universe = [s for s in all_universe if not s.get("list_date") or s["list_date"] <= target_date]
        if not universe:
            raise PipelineError("股票池为空：没有满足基础条件的沪深主板股票")
        target_stocks = universe[:settings.max_stocks] if settings.max_stocks else list(universe)
        is_full_run = settings.max_stocks is None or len(target_stocks) >= len(universe)
        window = build_trading_window(conn, target_date, settings.lookback_trading_days,
                                      settings.fetch_buffer_trading_days)
        emit("prepare", f"目标交易日 {target_date}，股票池 {len(target_stocks)} 只，正在创建采集任务",
             processed=0, total=len(target_stocks), progress=0.02)
    except Exception:
        conn.close()
        raise

    calendar_dates = get_trade_dates(conn)
    ws, we, fetch_start = window["window_start"], window["window_end"], window["fetch_start"]
    # 已有历史状态事实（已知值）按股票/交易日汇总，供涨停规则选择当日 ST 状态；
    # 未知日期保持未知，不使用当前快照冒充历史。
    known_st_by_code: dict[str, dict[str, int]] = defaultdict(dict)
    try:
        for r in conn.execute(
                "SELECT stock_code, trade_date, is_st FROM stock_daily "
                "WHERE trade_date BETWEEN ? AND ? AND is_st IS NOT NULL", (ws, we)):
            v = int(r["is_st"])
            if v in (0, 1):
                known_st_by_code[r["stock_code"]][r["trade_date"]] = v
        for r in conn.execute(
                "SELECT stock_code, trade_date, is_st FROM stock_trade_status "
                "WHERE trade_date BETWEEN ? AND ? AND is_st IS NOT NULL", (ws, we)):
            v = int(r["is_st"])
            if v in (0, 1):
                known_st_by_code[r["stock_code"]].setdefault(r["trade_date"], v)
        for r in conn.execute(
                "SELECT stock_code, trade_date, is_st FROM stock_status_history "
                "WHERE trade_date BETWEEN ? AND ? AND is_st IS NOT NULL", (ws, we)):
            v = int(r["is_st"])
            if v in (0, 1):
                known_st_by_code[r["stock_code"]].setdefault(r["trade_date"], v)
    except Exception as exc:  # noqa: BLE001 - 兼容尚未创建状态表的旧库
        logger.warning("加载历史 ST 状态失败，涨停规则将对未知日期保持未知：%s", exc)
        known_st_by_code = {}
    run_id = _make_run_id(target_date)
    started_mono = time.monotonic()
    started_at = now_iso()
    params = _params_snapshot(settings)
    try:
        create_run(conn, {
            "run_id": run_id, "trade_date": target_date, "run_type": "daily_collection", "status": "running",
            "is_full_run": 1 if is_full_run else 0, "data_ready": 0, "window_start": ws, "window_end": we,
            "lookback_days": settings.lookback_trading_days, "target_stocks": len(target_stocks),
            "params_json": json.dumps(params, ensure_ascii=False, default=str), "started_at": started_at,
        })
    except Exception:
        conn.close()
        raise

    logger.info("开始采集：run_id=%s | 目标日=%s | 窗口=%s~%s（%s 个交易日，前收盘缓冲起点 %s）| 目标股票=%s 只%s",
                run_id, target_date, ws, we, len(window["window_dates"]), fetch_start, len(target_stocks),
                "" if is_full_run else "（部分运行，不视为正式每日结果）")

    # 运行期状态（异常分支也要用，故在 try 之前初始化）
    probes: list[dict[str, Any]] = []
    notes: list[str] = []
    raw_sources: Counter[str] = Counter()
    adjusted_sources: Counter[str] = Counter()
    limit_sources: Counter[str] = Counter()
    target_codes = [s["stock_code"] for s in target_stocks]
    stock_map = {s["stock_code"]: s for s in target_stocks}
    records: dict[str, dict[str, Any]] = {c: _new_record() for c in target_codes}
    stats = {"processed": 0, "raw_rows": 0, "adjusted_rows": 0, "limit_rows": 0}
    primary: str | None = None
    probes_by_provider: dict[str, dict[str, Any]] = {}
    window_days = len(window["window_dates"])

    def runtime_payload() -> dict[str, Any]:
        return {
            "provider_probes": probes,
            "provider_runtime": {"raw_sources": dict(raw_sources), "adjusted_sources": dict(adjusted_sources),
                                 "limit_sources": dict(limit_sources)},
            "notes": notes,
        }

    try:
        # ---------- 1. 数据源健康探测与熔断 ----------
        fallback_order: list[str] = []
        for index, provider in enumerate(settings.quote_providers):
            probe = probe_provider(
                provider, target_date,
                retries=(0 if provider == "baostock" else 1),
                backoff=settings.retry_backoff_seconds,
            )
            probes.append(probe)
            probes_by_provider[provider] = probe
            if probe["ok"]:
                primary = provider
                fallback_order = list(settings.quote_providers[index + 1:])
                logger.info("数据源探测：%s 可用（%.2fs），选为主数据源", provider, probe["elapsed_seconds"])
                emit("probe", f"主数据源 {provider} 可用，开始采集 {len(target_codes)} 只股票",
                     processed=0, total=len(target_codes), progress=0.05)
                break
            logger.warning("数据源探测：%s 不可用（%s：%s），熔断并尝试下一数据源", provider,
                           probe.get("error_type"), (probe.get("error_message") or "")[:200])
        if primary is None:
            raise PipelineError("所有配置的数据源健康探测均失败："
                                + "; ".join(f"{p.get('provider')}={p.get('error_type')}" for p in probes))

        def apply_bundle(code: str, bundle: Mapping[str, Any], allow_raw: bool, allow_adj: bool) -> None:
            rec, stock = records[code], stock_map[code]
            prov = bundle.get("raw_provider") or bundle.get("provider") or primary
            raw_err, adj_err = bundle.get("raw_error"), bundle.get("adjusted_error")
            ts = now_iso()
            raw_rows = prepare_raw_quotes(bundle, code, ws, we, ts) if allow_raw and not raw_err else []
            raw_for_factor: list[dict[str, Any]] = raw_rows
            if allow_adj and not raw_for_factor:
                raw_for_factor = get_raw_quotes(conn, code, ws, we)
            adjusted_rows: list[dict[str, Any]] = []
            if allow_adj and not adj_err:
                adjusted_rows = prepare_adjusted_quotes(bundle, code, ws, we, raw_for_factor, ts)
                if not adjusted_rows:
                    adj_err = "empty_window: 窗口内无有效前复权行情"
            status_rows = prepare_trade_status(bundle, code, ws, we) if raw_rows else []
            target_raw = any(r["trade_date"] == target_date for r in raw_rows)
            target_adj = any(r["trade_date"] == target_date for r in adjusted_rows)
            target_suspended = any(r["trade_date"] == target_date and r.get("is_trading") == 0
                                   for r in status_rows) and not target_raw
            # A backup that is also stale must not replace already usable history.
            if allow_raw and rec["raw_ok"] and not (target_raw or target_suspended):
                allow_raw, raw_rows, status_rows = False, [], []
            if allow_adj and rec["adj_ok"] and not target_adj:
                allow_adj, adjusted_rows = False, []
            st_map = dict(known_st_by_code.get(code) or {})
            # 采集目标仅包含当前非 ST 主板股票；历史状态表缺失时以显式传入的股票池快照补齐规则判定，
            # 不将快照写入 stock_status_history 冒充历史事实。
            snap_st = stock.get("is_st")
            if snap_st in (0, 1):
                for rr in raw_rows:
                    st_map.setdefault(rr["trade_date"], int(snap_st))
            limit_rows = (
                compute_limit_info_for_stock(stock, raw_rows, calendar_dates, ts,
                                             official_limit=bundle.get("official_limit"),
                                             is_st_by_day=st_map)
                if raw_rows else []
            )
            # V1.2：只持久化前复权行情；不复权行情仅在内存中用于涨停识别与复权因子校验，不再写入 stock_daily。
            if adjusted_rows and raw_rows:
                raw_by_day = {r["trade_date"]: r for r in raw_rows}
                for ar in adjusted_rows:
                    rr = raw_by_day.get(ar["trade_date"])
                    if rr is None:
                        continue
                    if ar.get("volume_shares") is None:
                        ar["volume_shares"] = rr.get("volume_shares")
                    if ar.get("amount_yuan") is None:
                        ar["amount_yuan"] = rr.get("amount_yuan")
                    if ar.get("turnover_rate_pct") is None:
                        ar["turnover_rate_pct"] = rr.get("turnover_rate_pct")
            try:
                # 批量提交：外层事务内使用单股 SAVEPOINT 保持单股失败隔离，减少每只股票 fsync 提交开销。
                if not conn.in_transaction:
                    conn.execute("BEGIN")
                conn.execute("SAVEPOINT bundle_write")
                if raw_rows:
                    if status_rows:
                        upsert_trade_status(conn, status_rows)
                    upsert_limit_info(conn, limit_rows)
                if adjusted_rows:
                    upsert_stock_daily_adjusted(conn, adjusted_rows)
                conn.execute("RELEASE SAVEPOINT bundle_write")
            except Exception as exc:  # noqa: BLE001 - 单股入库失败不中断全市场
                try:
                    conn.execute("ROLLBACK TO SAVEPOINT bundle_write")
                    conn.execute("RELEASE SAVEPOINT bundle_write")
                except sqlite3.Error:
                    pass
                logger.exception("股票 %s 行情写入数据库失败", code)
                raw_rows, adjusted_rows, limit_rows = [], [], []
                raw_err = adj_err = f"persist_error: {type(exc).__name__}: {exc}"
                if allow_raw:
                    rec["raw_error_type"] = "PersistError"
                if allow_adj:
                    rec["adj_error_type"] = "PersistError"
            if allow_raw:
                if raw_rows:
                    rec.update(raw_ok=True, raw_error=None, raw_error_type=None, raw_provider=prov)
                    stats["raw_rows"] += len(raw_rows)
                    stats["limit_rows"] += len(limit_rows)
                    raw_sources[str(prov)] += len(raw_rows)
                    limit_sources[SOURCE_LIMIT] += len(limit_rows)
                    if target_raw:
                        rec["has_target_bar"] = True
                        rec["target_suspended"] = False
                    elif target_suspended:
                        rec["target_suspended"] = True
                else:
                    rec.update(raw_ok=False, raw_error=raw_err or "empty_window: 观察窗口内无有效不复权行情",
                               raw_error_type=bundle.get("raw_error_type") or "EmptyData", raw_provider=prov)
            if allow_adj:
                if adjusted_rows:
                    rec.update(adj_ok=True, adj_error=None, adj_error_type=None,
                               adj_provider=bundle.get("adjusted_provider") or prov)
                    stats["adjusted_rows"] += len(adjusted_rows)
                    adjusted_sources[str(rec["adj_provider"])] += len(adjusted_rows)
                    if target_adj:
                        rec["has_target_adjusted"] = True
                else:
                    rec.update(adj_ok=False, adj_error=adj_err or "empty_window: 观察窗口内无有效前复权行情",
                               adj_error_type=bundle.get("adjusted_error_type") or "EmptyData",
                               adj_provider=bundle.get("adjusted_provider") or prov)
            if allow_raw:
                for warning in bundle.get("warnings", []):
                    if warning not in notes:
                        notes.append(str(warning))

        # ---------- 2. 主数据源批量采集 ----------
        total = len(target_codes)
        progress_every = 25 if total > 100 else max(1, total // 5)
        flush_every = max(progress_every, 25)
        last_flush = 0
        logger.info("使用主数据源 %s 采集 %s 只股票（workers=%s）...", primary, total, _provider_workers(primary, settings))
        primary_breaker_streak = 0
        primary_aborted = False
        with contextlib.closing(fetch_bundles_for_stocks(target_codes, fetch_start, target_date, primary, settings)) as bundles:
            for bundle in bundles:
                code = bundle.get("stock_code")
                if not code or code not in records:
                    logger.warning("收到未知股票的数据包：%s", code)
                    continue
                apply_bundle(code, bundle, True, True)
                stats["processed"] += 1
                processed = stats["processed"]
                emit("collect", f"正在采集行情 {processed}/{total}", processed=processed, total=total,
                     progress=0.05 + 0.72 * (processed / total if total else 0))
                record = records[code]
                if record["raw_ok"] and (record["has_target_bar"] or record["target_suspended"]):
                    primary_breaker_streak = 0
                else:
                    primary_breaker_streak += 1
                if primary_breaker_streak >= _PROVIDER_BREAKER_STREAK:
                    primary_aborted = True
                    msg = (f"主数据源 {primary} 连续 {primary_breaker_streak} 只股票缺少目标日不复权行情"
                           f"（疑似限流或接口不可用），已提前熔断并切换备用数据源")
                    logger.warning(msg)
                    notes.append(msg)
                    break
                if processed % progress_every == 0 or processed == total:
                    raw_ok_now = sum(1 for r in records.values() if r["raw_ok"])
                    elapsed = time.monotonic() - started_mono
                    rate = processed / elapsed if elapsed > 0 else 0
                    eta = (total - processed) / rate if rate > 0 else 0
                    logger.info("采集进度 %s/%s (%.1f%%) | 不复权成功 %s、失败 %s | 已写入 %s 行 | 已用时 %s | 预计剩余 %s",
                                processed, total, processed / total * 100 if total else 100.0, raw_ok_now,
                                processed - raw_ok_now, stats["raw_rows"], _format_duration(elapsed), _format_duration(eta))
                if processed - last_flush >= flush_every or processed == total:
                    last_flush = processed
                    raw_ok_now = sum(1 for r in records.values() if r["raw_ok"])
                    update_run(conn, run_id, processed_stocks=processed, succeeded_stocks=raw_ok_now,
                               failed_stocks=processed - raw_ok_now, raw_rows=stats["raw_rows"],
                               adjusted_rows=stats["adjusted_rows"], limit_rows=stats["limit_rows"])
        if stats["processed"] != total and not primary_aborted:
            logger.warning("主采集阶段收到 %s 个数据包，少于目标 %s 只（缺失部分按失败计）", stats["processed"], total)
        conn.commit()

        # ---------- 3. 备用数据源补齐 ----------
        def missing_parts(rec: Mapping[str, Any]) -> tuple[bool, bool]:
            # History alone is not proof that the requested session was fetched.
            # A known suspension needs no fictitious target-day price.
            return (not rec["raw_ok"] or (not rec["has_target_bar"] and not rec["target_suspended"]),
                    not rec["adj_ok"] or (not rec["has_target_adjusted"] and not rec["target_suspended"]))

        def need_codes() -> list[str]:
            return [c for c in target_codes if any(missing_parts(records[c]))]

        for fb in fallback_order:
            pending = need_codes()
            if not pending:
                break
            probe = probes_by_provider.get(fb)
            if probe is None:
                probe = probe_provider(
                    fb, target_date,
                    retries=(0 if fb == "baostock" else 1),
                    backoff=settings.retry_backoff_seconds,
                )
                probes.append(probe)
                probes_by_provider[fb] = probe
            if not probe.get("ok"):
                logger.warning("回退数据源 %s 探测不可用，跳过", fb)
                continue
            logger.warning("主数据源 %s 仍有 %s 只股票未完整采集，尝试回退数据源 %s 补齐", primary, len(pending), fb)
            fb_streak = 0
            fb_started = time.monotonic()
            fb_processed = 0
            with contextlib.closing(fetch_bundles_for_stocks(pending, fetch_start, target_date, fb, settings)) as bundles:
                for bundle in bundles:
                    code = bundle.get("stock_code")
                    if not code or code not in records:
                        continue
                    rec = records[code]
                    allow_raw, allow_adj = missing_parts(rec)
                    if allow_raw or allow_adj:
                        apply_bundle(code, bundle, allow_raw, allow_adj)
                        missing_raw, missing_adj = missing_parts(rec)
                        ok = (not allow_raw or not missing_raw) and (not allow_adj or not missing_adj)
                        fb_processed += 1
                        if fb_processed % 100 == 0:
                            logger.info("备用数据源 %s 进度 %s/%s，耗时 %s", fb, fb_processed, len(pending),
                                        _format_duration(time.monotonic() - fb_started))
                        fb_streak = 0 if ok else fb_streak + 1
                        if fb_streak >= _PROVIDER_BREAKER_STREAK:
                            msg = (f"回退数据源 {fb} 连续 {fb_streak} 只补齐失败（疑似限流或接口不可用），"
                                   "已提前熔断并尝试下一备用数据源")
                            logger.warning(msg)
                            notes.append(msg)
                            break
            logger.info("回退数据源 %s 补齐后：未完整采集 %s 只，耗时 %s", fb, len(need_codes()),
                        _format_duration(time.monotonic() - fb_started))
            conn.commit()
        emit("fallback", "备用数据源补齐完成，准备获取官方涨停池", processed=total, total=total, progress=0.80)

        # ---------- 4. 失败记录 ----------
        failures: list[dict[str, Any]] = []
        fail_ts = now_iso()
        for code in target_codes:
            rec = records[code]
            if not rec["raw_ok"]:
                failures.append({"run_id": run_id, "stock_code": code, "stage": "raw",
                                 "provider": rec.get("raw_provider") or primary,
                                 "error_type": rec.get("raw_error_type") or "Unknown",
                                 "error_message": (rec.get("raw_error") or "未知错误")[:2000], "created_at": fail_ts})
            elif not rec["adj_ok"]:
                failures.append({"run_id": run_id, "stock_code": code, "stage": "adjusted",
                                 "provider": rec.get("adj_provider") or rec.get("raw_provider") or primary,
                                 "error_type": rec.get("adj_error_type") or "Unknown",
                                 "error_message": (rec.get("adj_error") or "未知错误")[:2000], "created_at": fail_ts})
            elif any(missing_parts(rec)):
                missing = []
                if not rec["has_target_bar"]:
                    missing.append("不复权")
                if not rec["has_target_adjusted"]:
                    missing.append("前复权")
                failures.append({"run_id": run_id, "stock_code": code, "stage": "target_date",
                                 "provider": rec.get("raw_provider") or primary,
                                 "error_type": "TargetDateMissing",
                                 "error_message": "目标交易日缺少" + "、".join(missing) + "行情，已尝试备用数据源",
                                 "created_at": fail_ts})
        add_failures(conn, failures)
        raw_ok_count = sum(1 for r in records.values() if r["raw_ok"])
        adj_only_failed = sum(1 for r in records.values() if r["raw_ok"] and not r["adj_ok"])
        raw_failed_count = total - raw_ok_count

        # ---------- 5. 同花顺官方涨停池校验 + 质量检查 ----------
        pool_check = None
        if is_full_run:
            logger.info("开始同花顺官方涨停池校验（窗口 %s 个交易日）...", window_days)
            emit("pool", f"正在校验官方涨停池与历史状态（{window_days} 个交易日）...",
                 processed=total, total=total, progress=0.84)
            pool_check = fetch_and_reconcile_pools(
                conn, window["window_dates"], target_date, workers=4,
                retries=settings.max_retries, backoff=settings.retry_backoff_seconds,
            )
        emit("quality", "正在执行数据质量检查...", processed=total, total=total, progress=0.92)
        quality = run_quality_checks(conn, run_id, target_date, window, settings, stocks=target_stocks,
                                     pool_check=pool_check)
        quality["window_days"] = window_days

        # ---------- 6. 状态判定 ----------
        fail_ratio = (raw_failed_count / total) if total else 1.0
        if not quality["data_ready"]:
            status = "failed"
            error_message = (f"目标交易日行情未就绪：覆盖率 {quality['target_date_coverage']:.2%}"
                             f"（阈值 {settings.min_target_date_coverage:.0%}），最新行情日期 "
                             f"{quality['latest_market_date']}；不得生成正式筛选结果")
        elif not is_full_run:
            status = "partial"
            error_message = (f"部分运行：仅采集 {len(target_stocks)}/{len(all_universe)} 只股票（--max-stocks），"
                             "不视为正式每日结果")
        elif fail_ratio > settings.max_failed_ratio or adj_only_failed > 0:
            status = "partial"
            error_message = (f"采集不完整：不复权失败 {raw_failed_count} 只（{fail_ratio:.2%}，阈值 "
                             f"{settings.max_failed_ratio:.0%}），前复权缺失 {adj_only_failed} 只")
        else:
            status, error_message = "success", None

        duration = time.monotonic() - started_mono
        update_run(conn, run_id, status=status, is_full_run=1 if is_full_run else 0,
                   data_ready=1 if quality["data_ready"] else 0, processed_stocks=total,
                   succeeded_stocks=raw_ok_count, failed_stocks=raw_failed_count,
                   raw_rows=stats["raw_rows"], adjusted_rows=stats["adjusted_rows"],
                   limit_rows=stats["limit_rows"], target_date_stocks=quality["target_date_stocks"],
                   target_date_coverage=quality["target_date_coverage"], provider_raw=primary,
                   provider_adjusted=primary, providers_attempted=",".join(p["provider"] for p in probes),
                   error_message=error_message, finished_at=now_iso())

        report: dict[str, Any] | None = None
        emit("report", "正在生成采集报告...", processed=total, total=total, progress=0.96)
        try:
            report = write_collection_report(conn, run_id, quality, runtime_payload(), settings)
            update_run(conn, run_id, report_path=report["markdown_display"])
        except Exception as exc:  # noqa: BLE001
            logger.exception("生成采集报告失败：%s", exc)
            notes.append(f"报告生成失败：{type(exc).__name__}: {exc}")
        # ---------- 9. 历史数据保留清理（约半年，防止数据库/网站内存无限扩大） ----------
        prune_info: dict[str, Any] | None = None
        try:
            from services.retention import prune_old_data
            prune_info = prune_old_data(settings, reference_date=target_date, main_conn=conn)
            if prune_info.get("deleted_rows"):
                logger.info("历史数据清理：保留 %s 个交易日（截止 %s），删除 %s 行",
                            prune_info.get("keep_trading_days"), prune_info.get("cutoff_date"),
                            prune_info.get("deleted_rows"))
        except Exception as exc:  # noqa: BLE001 - 清理失败不影响采集结果
            logger.warning("历史数据清理失败（不影响本次采集）：%s", exc)
        logger.info("采集结束：run_id=%s | 状态=%s | 数据就绪=%s | 不复权成功 %s/%s | 目标日覆盖率 %.2f%% | 用时 %s",
                    run_id, status, quality["data_ready"], raw_ok_count, total,
                    quality["target_date_coverage"] * 100, _format_duration(duration))
        if report:
            logger.info("采集报告：%s", report["markdown"])
        emit("done", "采集与筛选完成", processed=total, total=total, progress=1.0)
        return {"run_id": run_id, "trade_date": target_date, "status": status, "skipped": False,
                "data_ready": quality["data_ready"], "error": error_message, "duration_seconds": round(duration, 2),
                "raw_ok": raw_ok_count, "raw_failed": raw_failed_count, "adj_only_failed": adj_only_failed,
                "target_stocks": total, "quality": quality, "report": report,
                "retention": prune_info, "run": get_run(conn, run_id), "date_note": date_note}

    except Exception as exc:  # noqa: BLE001 - 运行期异常：标记失败并生成失败报告
        logger.exception("采集流程异常终止：%s", exc)
        try:
            shutdown_baostock_session()
        except Exception:  # noqa: BLE001
            pass
        error_message = f"{type(exc).__name__}: {exc}"
        emit("failed", error_message, processed=stats.get("processed", 0), total=len(target_codes), progress=1.0)
        quality = _empty_quality(run_id, target_date)
        quality["window_start"], quality["window_days"] = ws, window_days
        report = None
        try:
            add_failures(conn, [{"run_id": run_id, "stock_code": None, "stage": "pipeline", "provider": primary,
                                 "error_type": type(exc).__name__, "error_message": error_message[:2000],
                                 "created_at": now_iso()}])
            update_run(conn, run_id, status="failed", data_ready=0, processed_stocks=stats["processed"],
                       succeeded_stocks=sum(1 for r in records.values() if r["raw_ok"]),
                       failed_stocks=sum(1 for r in records.values() if not r["raw_ok"]),
                       raw_rows=stats["raw_rows"], adjusted_rows=stats["adjusted_rows"],
                       limit_rows=stats["limit_rows"], provider_raw=primary, provider_adjusted=primary,
                       providers_attempted=",".join(p.get("provider", "") for p in probes),
                       error_message=error_message[:1000], finished_at=now_iso())
            notes.append(error_message)
            report = write_collection_report(conn, run_id, quality, runtime_payload(), settings)
            update_run(conn, run_id, report_path=report["markdown_display"])
        except Exception:  # noqa: BLE001
            logger.exception("写入失败状态或生成失败报告时再次出错")
        return {"run_id": run_id, "trade_date": target_date, "status": "failed", "skipped": False,
                "data_ready": False, "error": error_message, "quality": quality, "report": report,
                "run": get_run(conn, run_id), "date_note": date_note}
    finally:
        try:
            shutdown_baostock_session()
        except Exception:  # noqa: BLE001
            pass
        conn.close()


def run_quality_only(settings: Settings, run_id: str | None = None, trade_date: str | None = None) -> dict[str, Any]:
    """对已采集入库的数据重新执行质量检查并重写报告（不访问行情接口）。"""
    conn = init_db(settings.db_path)
    try:
        if run_id:
            run = get_run(conn, run_id)
            if run is None:
                raise PipelineError(f"找不到运行记录：{run_id}")
        else:
            run = get_latest_run(conn, trade_date=trade_date)
            if run is None:
                raise PipelineError("数据库中没有可复检的运行记录")
        td = run["trade_date"]
        window = build_trading_window(conn, td, run.get("lookback_days") or settings.lookback_trading_days,
                                      settings.fetch_buffer_trading_days)
        stocks = [s for s in list_stocks(conn, in_universe_only=True)
                  if not s.get("list_date") or s["list_date"] <= td]
        pool_check = None
        if run.get("is_full_run"):
            window_dates = get_trade_dates(conn, window["window_start"], td)
            pool_check = fetch_and_reconcile_pools(conn, window_dates, td, offline=True)
        quality = run_quality_checks(conn, run["run_id"], td, window, settings, stocks=stocks, pool_check=pool_check)
        quality["window_days"] = len(window["window_dates"])
        runtime: dict[str, Any] = {
            "provider_probes": [], "provider_runtime": {},
            "notes": ["本报告由 quality 子命令基于已落库数据复检生成，未重新采集行情；涨停池使用已存官方数据离线校验"],
        }
        prev_path = run.get("report_path")
        if prev_path:
            p = Path(prev_path).with_suffix(".json")
            candidates = [p] if p.is_absolute() else [Path.cwd() / p, settings.data_dir / "exports" / p.name, BASE_DIR / p]
            for cand in candidates:
                if cand.exists():
                    try:
                        old = json.loads(cand.read_text(encoding="utf-8"))
                        old_prov = old.get("providers") or {}
                        runtime["provider_probes"] = old_prov.get("probes", [])
                        runtime["provider_runtime"] = old_prov.get("runtime", {})
                        old_notes = [n for n in old_prov.get("notes", []) if n and "quality 子命令" not in n]
                        runtime["notes"] = old_notes + runtime["notes"]
                        break
                    except Exception:  # noqa: BLE001
                        pass
        report = write_collection_report(conn, run["run_id"], quality, runtime, settings)
        update_run(conn, run["run_id"], target_date_stocks=quality["target_date_stocks"],
                   target_date_coverage=quality["target_date_coverage"],
                   data_ready=1 if quality["data_ready"] else 0, report_path=report["markdown_display"])
        logger.info("质量复检完成：run_id=%s | 评估 %s 只 | 目标日覆盖率 %.2f%% | 错误 %s、警告 %s",
                    run["run_id"], quality["evaluated_stocks"], quality["target_date_coverage"] * 100,
                    quality["issue_counts"]["error"], quality["issue_counts"]["warning"])
        return {"run_id": run["run_id"], "trade_date": td, "quality": quality, "report": report,
                "run": get_run(conn, run["run_id"])}
    finally:
        conn.close()


def get_status(settings: Settings) -> dict[str, Any]:
    conn = init_db(settings.db_path)
    try:
        lo, hi = market_date_range(conn)
        cal_lo, cal_hi = calendar_bounds(conn)
        runs = list_runs(conn, limit=10)
        return {
            "db_path": str(settings.db_path), "schema_version": get_schema_version(conn),
            "stock_counts": count_stocks(conn),
            "tables": {t: table_count(conn, t) for t in (
                "trading_calendar", "stock_basic", "stock_daily", "stock_daily_adjusted", "stock_limit_info",
                "stock_trade_status", "limit_up_pool", "limit_up_pool_fetches", "collection_runs",
                "collection_failures", "data_quality_logs", "stock_status_history", "limit_up_seal_records",
                "daily_job_runs", "daily_job_steps", "daily_screen_results", "daily_history_signals")},
            "market_date_range": {"min": lo, "max": hi}, "calendar_range": {"min": cal_lo, "max": cal_hi},
            "latest_run": runs[0] if runs else None,
            "latest_success_run": get_latest_run(conn, statuses=("success",), full_only=True),
            "recent_runs": runs, "limit_up_on_latest_date": count_limit_up_on_date(conn, hi) if hi else 0,
        }
    finally:
        conn.close()

