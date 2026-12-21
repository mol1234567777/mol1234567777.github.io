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
from config import _SEVERITY_RANK
from utils import *
from database.repository import get_run, list_runs, get_limit_up_on_date, count_stocks, table_count, source_counts, market_date_range, list_failures, get_trade_dates
from services.quality import CHECK_SPECS, CHECK_ORDER

# ============================================================================
def _display_path(path: Path) -> str:
    try:
        return str(Path(path).resolve().relative_to(Path.cwd().resolve())).replace("\\", "/")
    except Exception:  # noqa: BLE001
        return str(path)


def _fmt_num(value: Any, digits: int = 2, suffix: str = "") -> str:
    if value is None:
        return "--"
    try:
        return f"{float(value):,.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return str(value)


def _fmt_pct(value: Any, digits: int = 2) -> str:
    if value is None:
        return "--"
    try:
        return f"{float(value) * 100:.{digits}f}%"
    except (TypeError, ValueError):
        return str(value)


def _issue_breakdown(conn: sqlite3.Connection, run_id: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows = conn.execute(
        """
        SELECT q.check_name, q.severity, q.metric_value, q.expected, q.message, q.stock_code, b.name
        FROM data_quality_logs q LEFT JOIN stock_basic b ON b.stock_code = q.stock_code
        WHERE q.run_id = ? AND q.stock_code IS NOT NULL AND q.passed = 0
        ORDER BY CASE q.severity WHEN 'error' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END,
                 q.check_name, q.stock_code
        """,
        (run_id,),
    ).fetchall()
    details = [dict(r) for r in rows]
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in details:
        grouped[r["check_name"]].append(r)
    breakdown: list[dict[str, Any]] = []
    for cn, items in grouped.items():
        breakdown.append({
            "check_name": cn, "title": CHECK_SPECS.get(cn, {}).get("title", cn),
            "severity": max((i["severity"] for i in items), key=lambda s: _SEVERITY_RANK.get(s, 0)),
            "count": len(items), "examples": items[:5],
        })
    return breakdown, details


def write_collection_report(
    conn: sqlite3.Connection,
    run_id: str,
    quality: Mapping[str, Any],
    runtime: Mapping[str, Any] | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """生成并原子写入 Markdown / JSON / CSV 报告，返回文件路径字典。"""
    run = get_run(conn, run_id)
    if run is None:
        raise ValueError(f"找不到运行记录：{run_id}")
    runtime = runtime or {}
    trade_date = run["trade_date"]
    export_dir = settings.export_dir if settings else (BASE_DIR / "data" / "exports")
    export_dir.mkdir(parents=True, exist_ok=True)
    qv = dict(quality)

    failures = list_failures(conn, run_id)
    breakdown, details = _issue_breakdown(conn, run_id)
    params: Any = run.get("params_json")
    if isinstance(params, str):
        try:
            params = json.loads(params)
        except json.JSONDecodeError:
            params = {"raw": params}

    payload: dict[str, Any] = {
        "report_version": "1.0",
        "generated_at": now_iso(),
        "app": {"name": APP_NAME, "version": APP_VERSION, "phase": PHASE_NAME},
        "run": run,
        "params": params,
        "stock_universe": count_stocks(conn),
        "providers": {
            "primary_raw": run.get("provider_raw"),
            "primary_adjusted": run.get("provider_adjusted"),
            "probes": runtime.get("provider_probes", []),
            "runtime": runtime.get("provider_runtime", {}),
            "notes": runtime.get("notes", []),
        },
        "quality": qv,
        "issue_breakdown": breakdown,
        "failures": {
            "total": len(failures),
            "by_stage": dict(Counter(f["stage"] for f in failures)),
            "by_error_type": dict(Counter(f["error_type"] or "Unknown" for f in failures)),
            "samples": failures[:50],
        },
        "storage": {
            t: table_count(conn, t)
            for t in ("trading_calendar", "stock_basic", "stock_daily", "stock_daily_adjusted",
                      "stock_limit_info", "stock_trade_status", "limit_up_pool", "limit_up_pool_fetches",
                      "collection_runs", "collection_failures", "data_quality_logs")
        },
        "window_source_daily": source_counts(conn, "stock_daily", qv.get("window_start"), trade_date),
        "window_source_adjusted": source_counts(conn, "stock_daily_adjusted", qv.get("window_start"), trade_date),
        "limit_up_on_target_date": get_limit_up_on_date(conn, trade_date),
        "limitations": LIMITATIONS,
    }

    stem = f"collection_report_{trade_date}_{run_id}"
    md_path = export_dir / f"{stem}.md"
    json_path = export_dir / f"{stem}.json"
    csv_path = export_dir / f"quality_issues_{trade_date}_{run_id}.csv"
    latest_md = export_dir / "latest_collection_report.md"
    latest_json = export_dir / "latest_collection_report.json"
    latest_csv = export_dir / "latest_quality_issues.csv"
    output_files = {
        "Markdown 报告": _display_path(md_path),
        "JSON 报告": _display_path(json_path),
        "质量问题明细 CSV": _display_path(csv_path),
        "最新 Markdown 报告": _display_path(latest_md),
        "最新 JSON 报告": _display_path(latest_json),
        "最新问题 CSV": _display_path(latest_csv),
    }
    payload["output_files"] = output_files
    markdown = _render_markdown(payload, breakdown, output_files)

    header = ["stock_code", "name", "check_name", "severity", "metric_value", "expected", "message"]
    csv_rows = [[d.get(c) for c in ("stock_code", "name", "check_name", "severity", "metric_value",
                                     "expected", "message")] for d in details]
    atomic_write_text(md_path, markdown)
    atomic_write_json(json_path, payload)
    atomic_write_csv(csv_path, header, csv_rows)
    atomic_write_text(latest_md, markdown)
    atomic_write_json(latest_json, payload)
    atomic_write_csv(latest_csv, header, csv_rows)
    return {
        "markdown": str(md_path), "json": str(json_path), "csv": str(csv_path),
        "latest_markdown": str(latest_md), "latest_json": str(latest_json), "latest_csv": str(latest_csv),
        "markdown_display": output_files["Markdown 报告"], "json_display": output_files["JSON 报告"],
        "csv_display": output_files["质量问题明细 CSV"],
    }


def _render_markdown(payload: Mapping[str, Any], breakdown: list[dict[str, Any]],
                     output_files: Mapping[str, str]) -> str:
    run, quality, providers, storage = payload["run"], payload["quality"], payload["providers"], payload["storage"]
    lines: list[str] = []
    add = lines.append
    ic = quality.get("issue_counts") or {}
    add("# A股异常涨停分析系统 · 数据采集报告")
    add("")
    add(f"- **运行 ID**：`{run['run_id']}`")
    add(f"- **目标交易日**：{run['trade_date']}")
    add(f"- **运行状态**：{STATUS_LABELS.get(run['status'], run['status'])}（`{run['status']}`）")
    add(f"- **数据就绪**：{'是' if run.get('data_ready') else '否'}")
    add(f"- **生成时间**：{payload['generated_at']}")
    add(f"- **项目阶段**：{PHASE_NAME}（v{payload['app']['version']}）")
    add("")

    add("## 1. 运行摘要")
    add("")
    add("| 项目 | 数值 |")
    add("| --- | --- |")
    add(f"| 是否完整运行 | {'是' if run.get('is_full_run') else '否（调试/部分运行）'} |")
    add(f"| 观察窗口 | {run.get('window_start')} ～ {run.get('window_end')} |")
    add(f"| 观察窗口交易日数 | {quality.get('window_days', '--')} |")
    add(f"| 目标股票数（可入池） | {run.get('target_stocks', 0)} |")
    add(f"| 已处理股票数 | {run.get('processed_stocks', 0)} |")
    add(f"| 采集成功股票数 | {run.get('succeeded_stocks', 0)} |")
    add(f"| 采集失败股票数 | {run.get('failed_stocks', 0)} |")
    add(f"| 不复权行情写入行数 | {run.get('raw_rows', 0)} |")
    add(f"| 前复权行情写入行数 | {run.get('adjusted_rows', 0)} |")
    add(f"| 涨停价信息行数 | {run.get('limit_rows', 0)} |")
    add(f"| 目标交易日行情覆盖 | {quality.get('target_date_stocks', 0)} / {quality.get('evaluated_stocks', 0)}"
        f"（{_fmt_pct(quality.get('target_date_coverage'))}） |")
    add(f"| 数据质量问题 | 错误 {ic.get('error', 0)} 条、警告 {ic.get('warning', 0)} 条、提示 {ic.get('info', 0)} 条 |")
    add(f"| 受影响股票数（非 info） | {quality.get('affected_stocks', 0)} |")
    if run.get("error_message"):
        add(f"| 说明 / 错误信息 | {run['error_message']} |")
    add("")

    add("## 2. 股票池概况")
    add("")
    su = payload["stock_universe"]
    add("| 指标 | 数量 |")
    add("| --- | --- |")
    add(f"| 沪深主板 60/00 股票总数 | {su.get('total', 0)} |")
    add(f"| 排除 ST / *ST | {su.get('st', 0)} |")
    add(f"| 排除退市整理 | {su.get('delisting', 0)} |")
    add(f"| 基础可入池股票 | {su.get('in_universe', 0)} |")
    add("")

    add("## 3. 数据源情况")
    add("")
    add(f"- 本次主采集源（不复权）：`{run.get('provider_raw')}`")
    add(f"- 本次主采集源（前复权）：`{run.get('provider_adjusted')}`")
    probes = providers.get("probes", [])
    if probes:
        add("")
        add("| 数据源 | 健康探测 | 耗时(秒) | 错误类型 | 说明 |")
        add("| --- | --- | --- | --- | --- |")
        for p in probes:
            msg = (p.get("error_message") or "").replace("|", "/").replace("\n", " ")[:160]
            add(f"| {p.get('provider')} | {'可用' if p.get('ok') else '不可用'} | {_fmt_num(p.get('elapsed_seconds'), 2)} | "
                f"{p.get('error_type') or '--'} | {msg or '--'} |")
    rt = providers.get("runtime") or {}
    if rt:
        add("")
        add("**本次运行实际写入来源统计**")
        add("")
        add("| 数据表 | 数据源 | 行数 |")
        add("| --- | --- | ---: |")
        for label, key in (("不复权行情", "raw_sources"), ("前复权行情", "adjusted_sources"), ("涨停价信息", "limit_sources")):
            for source, cnt in (rt.get(key) or {}).items():
                add(f"| {label} | {source} | {cnt} |")
    if providers.get("notes"):
        add("")
        add("**采集/补全过程提示（重试、回退前的中间状态等；最终数据质量以第 4 节为准）**")
        add("")
        for note in providers.get("notes", []):
            add(f"- {note}")
    add("")

    add("## 4. 数据完整性检查")
    add("")
    add("### 4.1 运行级检查（决定数据是否就绪）")
    add("")
    add("| 检查项 | 结果 | 指标 | 预期 | 说明 |")
    add("| --- | --- | ---: | --- | --- |")
    for rc in quality.get("run_checks", []):
        result = "通过" if rc.get("passed") else SEVERITY_LABELS.get(rc.get("severity"), "未通过")
        metric = rc.get("metric_value")
        mtext = _fmt_pct(metric) if rc.get("check_name") == "target_date_coverage" else _fmt_num(metric, 0)
        add(f"| {rc.get('title') or rc.get('check_name')} | {result} | {mtext} | {rc.get('expected', '--')} | {rc.get('message', '')} |")
    add("")
    add("### 4.2 个股级检查汇总")
    add("")
    add("| 检查项 | 结果 | 通过 | 未通过 | 级别 | 预期 |")
    add("| --- | --- | ---: | ---: | --- | --- |")
    for chk in quality.get("checks", []):
        failed = chk.get("failed_stocks", 0)
        result = "通过" if failed == 0 else SEVERITY_LABELS.get(chk.get("severity"), "未通过")
        add(f"| {chk.get('title')} | {result} | {chk.get('passed_stocks', 0)} | {failed} | "
            f"{SEVERITY_LABELS.get(chk.get('severity'), chk.get('severity'))} | {chk.get('expected', '')} |")
    add("")

    add("## 5. 异常明细汇总")
    add("")
    if not breakdown:
        add("未发现个股级数据质量问题。")
        add("")
    else:
        for item in breakdown:
            add(f"### {item['title']}（`{item['check_name']}`，{item['count']} 只，"
                f"{SEVERITY_LABELS.get(item['severity'], item['severity'])}）")
            add("")
            for ex in item["examples"]:
                add(f"- `{ex['stock_code']}` {ex.get('name') or ''}：{ex.get('message')}")
            if item["count"] > len(item["examples"]):
                add(f"- ……其余 {item['count'] - len(item['examples'])} 只见质量问题 CSV。")
            add("")

    add("## 6. 同花顺官方涨停池校验")
    add("")
    pool = quality.get("pool_check")
    if pool is None:
        add("本次运行未执行同花顺官方涨停池校验（部分运行 `--max-stocks` 不校验；正式完整运行会自动校验）。")
    else:
        add(f"- 官方涨停池来源：`{pool.get('source', SOURCE_THS_POOL)}`（沪深主板 60/00，剔除 ST/退市整理）")
        add(f"- 观察窗口校验进度：**{pool.get('dates_verified', 0)} / {pool.get('dates_total', 0)}** 个交易日")
        add(f"- 窗口内官方涨停池主板事件总数：**{pool.get('pool_events_total', 0)}** 次")
        add("")
        add("**目标交易日（三口径：closed_at_limit / sealed_limit_up / hit_limit_up）**")
        add("")
        add(f"- 规则口径收盘触及涨停价（`closed_at_limit`）：**{pool.get('computed_count', 0)}** 只")
        add(f"- 核心策略口径收盘涨停（`hit_limit_up`，采用收盘价触板）：**{pool.get('computed_count', 0)}** 只")
        add(f"- 同花顺官方涨停池封板验证（`sealed_limit_up`）：**{pool.get('pool_count', 0)}** 只")
        add(f"- 交集匹配：**{pool.get('matched', 0)}** 只")
        add(f"- 仅规则计算有：{len(pool.get('only_computed', []))} 只 {pool.get('only_computed', [])[:20]}")
        add(f"- 仅官方股池有：{len(pool.get('only_pool', []))} 只 {pool.get('only_pool', [])[:20]}")
        add("")
        add("**窗口内差异汇总**")
        add("")
        add(f"- 规则计算（`computed_is_limit_up`）与官方涨停池差异共 **{pool.get('total_diffs', 0)}** 处："
            f"仅规则计算有 {pool.get('computed_only_total', 0)} 处、仅官方股池有 {pool.get('pool_only_total', 0)} 处；"
            f"其中落在疑似除权除息待定日 {pool.get('diffs_on_ex_rights_days', 0)} 处。")
        add("- V1.1 三口径：`closed_at_limit`=按规则计算的收盘触板；`sealed_limit_up`=同花顺官方涨停池封板验证；`hit_limit_up`=核心策略口径（采用收盘涨停 closed_at_limit）。旧 `is_limit_up` 字段保留用于兼容（已校验日期以官方为准）。")
        ce, pe = pool.get("computed_only_examples") or [], pool.get("pool_only_examples") or []
        if ce:
            add("")
            add("仅规则计算有（示例，最多 10 条）：")
            for x in ce[:10]:
                add(f"  - {x['trade_date']} `{x['stock_code']}` {x.get('name') or ''}"
                    + ("（除权待定日）" if x.get("ex_rights_pending") else ""))
        if pe:
            add("")
            add("仅官方股池有（示例，最多 10 条）：")
            for x in pe[:10]:
                add(f"  - {x['trade_date']} `{x['stock_code']}` {x.get('name') or ''}"
                    + ("（除权待定日）" if x.get("ex_rights_pending") else ""))
        if pool.get("dates_failed"):
            add("")
            add(f"- 股池获取失败的交易日 {pool.get('dates_failed')} 个：{pool.get('failed_dates', [])[:5]}；"
                f"首个错误：{pool.get('error')}")
    add("")

    add("## 7. 采集失败记录")
    add("")
    fails = payload["failures"]
    if fails["total"] == 0:
        add("本次运行无采集失败记录。")
    else:
        add(f"- 失败总数：{fails['total']}；按阶段：{fails['by_stage']}；按类型：{fails['by_error_type']}")
        add("")
        add("| 股票代码 | 阶段 | 数据源 | 错误类型 | 错误信息 |")
        add("| --- | --- | --- | --- | --- |")
        for f in fails["samples"][:15]:
            msg = (f.get("error_message") or "").replace("|", "/").replace("\n", " ")[:140]
            add(f"| {f.get('stock_code') or '--'} | {f['stage']} | {f.get('provider') or '--'} | "
                f"{f.get('error_type') or '--'} | {msg} |")
        if fails["total"] > 15:
            add("")
            add("其余失败记录见数据库 `collection_failures` 表。")
    add("")

    add("## 8. 数据库累计")
    add("")
    add("| 数据表 | 累计行数 |")
    add("| --- | ---: |")
    for key, label in (
        ("trading_calendar", "trading_calendar 交易日历"), ("stock_basic", "stock_basic 股票基本信息"),
        ("stock_daily", "stock_daily 不复权日行情"), ("stock_daily_adjusted", "stock_daily_adjusted 前复权日行情"),
        ("stock_limit_info", "stock_limit_info 涨停价与状态"), ("stock_trade_status", "stock_trade_status 交易状态"),
        ("limit_up_pool", "limit_up_pool 同花顺官方涨停池明细"), ("limit_up_pool_fetches", "limit_up_pool_fetches 涨停池抓取记录"),
        ("collection_runs", "collection_runs 采集运行"), ("collection_failures", "collection_failures 采集失败"),
        ("data_quality_logs", "data_quality_logs 质量日志"),
        ("stock_status_history", "stock_status_history 历史股票状态"),
        ("limit_up_seal_records", "limit_up_seal_records 封板/炸板/回封记录"),
    ):
        add(f"| {label} | {storage.get(key, 0):,} |")
    add("")

    limit_up = payload.get("limit_up_on_target_date") or []
    add("## 9. 目标交易日涨停预览（仅数据校验用，非最终筛选结果）")
    add("")
    add(f"经同花顺官方涨停池校验，基础池内目标交易日涨停共 **{len(limit_up)}** 只（尚未应用 30 日摩擦、"
        "换手率、首板、缺口、价格等策略条件）：")
    if quality.get("pool_check"):
        tc_pool = int(quality["pool_check"].get("computed_count") or 0)
        tp_pool = int(quality["pool_check"].get("pool_count") or 0)
        if tc_pool != tp_pool:
            add("")
            add(f"注：按规则计算（收盘价≥涨停价，closed_at_limit）为 {tc_pool} 只、官方涨停池封板（sealed_limit_up）为 {tp_pool} 只，"
                "差异个股及原因见第 6 节；核心策略口径 hit_limit_up 采用收盘涨停 closed_at_limit，官方涨停池用于封板验证。")
    add("")
    if limit_up:
        add("| 代码 | 名称 | 收盘价 | 涨幅(%) | 涨停价 | 规则 |")
        add("| --- | --- | ---: | ---: | ---: | --- |")
        for r in limit_up[:40]:
            add(f"| {r['stock_code']} | {r['name']} | {_fmt_num(r.get('close'), 2)} | "
                f"{_fmt_num(r.get('pct_change_pct'), 2)} | {_fmt_num(r.get('limit_up_price'), 2)} | {r.get('limit_rule')} |")
        if len(limit_up) > 40:
            add(f"| …… | 其余 {len(limit_up) - 40} 只见 JSON 报告 | | | | |")
    else:
        add("（无）")
    add("")

    add("## 10. 已知限制与后续事项")
    add("")
    for i, item in enumerate(payload.get("limitations", []), 1):
        add(f"{i}. {item}")
    add("")
    add("## 11. 本次输出文件")
    add("")
    for label, path in output_files.items():
        add(f"- {label}：`{path}`")
    add("")
    return "\n".join(lines)

