#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""A股异常涨停分析系统 V1.2 命令行入口（网站一键启动请直接运行 python start_web.py）。"""
from __future__ import annotations

import argparse
import json
import logging
import multiprocessing
import os
import sys
import time
from pathlib import Path
from typing import Any, Sequence

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config import (  # noqa: E402
    APP_NAME, APP_VERSION, DEFAULT_PROVIDER_ORDER, SCHEMA_VERSION, STATUS_LABELS,
    SUPPORTED_PROVIDERS, Settings, make_settings,
)
from database.db import get_schema_version, init_db  # noqa: E402
from database.migrations import migrate_database  # noqa: E402
from collectors.providers import probe_provider, shutdown_baostock_session  # noqa: E402
from collectors.trading_calendar import refresh_trading_calendar, resolve_target_trade_date  # noqa: E402
from services.pipeline import PipelineError, get_status, run_collection, run_quality_only  # noqa: E402
from services.runtime import ensure_runtime, setup_logging  # noqa: E402
from utils import now_iso  # noqa: E402
from web.server import run_web_server  # noqa: E402

logger = logging.getLogger("astock")


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--data-dir", default=None, help="数据根目录（默认：当前工作目录下 data/，或环境变量 ASLIMIT_DATA_DIR）")
    parser.add_argument("--db", dest="db_path", default=None, help="SQLite 数据库路径（默认 <data-dir>/database.db）")
    parser.add_argument("--verbose", action="store_true", help="输出 DEBUG 日志")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="A股异常涨停分析系统 V1.2（沪深主板 60/00，排除 ST；三口径涨停+历史状态+研究指标+个人简化网站）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init-db", help="初始化/升级 SQLite 数据库表结构（自动迁移到 schema v5）")
    _add_common_args(p)

    p = sub.add_parser("migrate", help="执行/重新运行 V1.2 数据库迁移（三口径/历史状态/自选设置/每日自动更新表，schema v5）")
    _add_common_args(p)
    p.add_argument("--no-refresh", action="store_true", help="只回填涨停字段，不重建历史状态与封板记录")

    p = sub.add_parser("probe", help="探测各行情数据源当前是否可用")
    _add_common_args(p)
    p.add_argument("--date", dest="requested_date", default=None, help="探测基准交易日 YYYY-MM-DD")

    p = sub.add_parser("collect", help="执行每日数据采集（收盘后运行）")
    _add_common_args(p)
    p.add_argument("--date", dest="requested_date", default=None,
                   help="目标交易日 YYYY-MM-DD；非交易日自动回退；缺省为最近一个已完成交易日")
    p.add_argument("--force", action="store_true", help="即使该交易日已有完整成功运行也强制重跑")
    p.add_argument("--max-stocks", type=int, default=None, help="仅采集前 N 只（调试；运行标记 partial）")
    p.add_argument("--providers", default=None,
                   help=f"数据源优先级，逗号分隔，可选 {','.join(SUPPORTED_PROVIDERS)}；默认 {','.join(DEFAULT_PROVIDER_ORDER)}")
    p.add_argument("--workers", type=int, default=None, help="并发 worker 数（默认 8）")
    p.add_argument("--no-process-pool", action="store_true", help="禁用 Baostock 多进程池（单进程顺序采集）")
    p.add_argument("--lookback-days", type=int, default=None, help="观察窗口交易日数（默认 90，不少于 60）")
    p.add_argument("--min-history-days", type=int, default=None, help="质量检查最少交易日数（默认 60）")
    p.add_argument("--no-html", action="store_true", help="采集完成后不自动重新生成单文件 HTML")
    p.add_argument("--html-output", default=None, help="采集完成后单文件 HTML 输出路径（默认项目根目录 A股异常涨停分析系统.html）")

    p = sub.add_parser("quality", help="基于已落库数据重新执行质量检查并生成报告")
    _add_common_args(p)
    p.add_argument("--run-id", default=None, help="指定运行 ID；缺省取最近一次运行")
    p.add_argument("--date", dest="trade_date", default=None, help="指定交易日对应的最近运行")

    p = sub.add_parser("status", help="查看数据库与最近运行状态")
    _add_common_args(p)
    p.add_argument("--json", action="store_true", help="以 JSON 输出，便于脚本读取")

    p = sub.add_parser("web", help="启动本地可视化网站（等价于直接运行 python start_web.py）")
    _add_common_args(p)
    p.add_argument("--host", default="127.0.0.1", help="监听地址（默认 127.0.0.1，仅本机访问）")
    p.add_argument("--port", type=int, default=8765, help="监听端口（默认 8765）")
    browser = p.add_mutually_exclusive_group()
    browser.add_argument("--no-browser", dest="no_browser", action="store_true", help="不自动打开浏览器（默认）")
    browser.add_argument("--open-browser", dest="no_browser", action="store_false", help="显式请求启动后打开浏览器")
    p.set_defaults(no_browser=True)

    p = sub.add_parser("build-html", help="从 SQLite 生成可直接双击打开的单文件 HTML（无需启动网站）")
    _add_common_args(p)
    p.add_argument("--output", default=None, help="输出 HTML 路径（默认项目根目录 A股异常涨停分析系统.html）")

    p = sub.add_parser("update-html", help="一键更新数据并重新生成单文件 HTML（采集 + 生成 HTML）")
    _add_common_args(p)
    p.add_argument("--date", dest="requested_date", default=None, help="目标交易日 YYYY-MM-DD；缺省为最近一个已完成交易日")
    p.add_argument("--force", action="store_true", help="即使该交易日已有完整成功运行也强制重跑")
    p.add_argument("--output", default=None, help="输出 HTML 路径（默认项目根目录 A股异常涨停分析系统.html）")

    p = sub.add_parser("daily", help="执行一次每日自动更新（交易日校验→等待行情→采集重试→完整性门禁→正式筛选/保存/历史表现/报告→更新 HTML）")
    _add_common_args(p)
    p.add_argument("--date", dest="requested_date", default=None, help="目标交易日 YYYY-MM-DD；缺省使用今日并按交易日历校验（节假日跳过）")
    p.add_argument("--force", action="store_true", help="忽略重复执行保护/已有成功采集，强制重跑")
    p.add_argument("--no-wait", action="store_true", help="跳过 15:30 行情等待阶段，立即进入采集与完整性校验")
    p.add_argument("--wait-poll-seconds", type=float, default=None, help="等待行情轮询间隔秒数（默认 settings.daily_wait_poll_seconds）")
    p.add_argument("--max-wait-seconds", type=float, default=None, help="等待行情最长秒数（默认 settings.daily_max_wait_seconds）")
    p.add_argument("--retries", type=int, default=None, help="采集失败最大尝试次数（默认 settings.daily_max_attempts=3）")
    p.add_argument("--retry-delay-seconds", type=float, default=None, help="重试等待秒数（默认 settings.daily_retry_delay_seconds=120）")
    p.add_argument("--output", default=None, help="单文件 HTML 输出路径（默认项目根目录 A股异常涨停分析系统.html）")
    p.add_argument("--no-html", action="store_true", help="不更新单文件 HTML（仅保存正式结果/报告）")

    p = sub.add_parser("daily-status", help="查看每日自动更新任务最新状态与保护机制")
    _add_common_args(p)
    p.add_argument("--json", action="store_true", help="以 JSON 输出")

    p = sub.add_parser("install-task", help="安装 Windows 每日自动更新计划任务（工作日 15:30 运行 main.py daily）")
    p.add_argument("--time", default="15:30", help="每日触发时间 HH:MM（默认 15:30，星期一到星期五）")
    p.add_argument("--task-name", default="AStockDailyUpdate", help="Windows 任务计划名称（默认 AStockDailyUpdate）")

    p = sub.add_parser("remove-task", help="移除 Windows 每日自动更新计划任务")
    p.add_argument("--task-name", default="AStockDailyUpdate", help="Windows 任务计划名称（默认 AStockDailyUpdate）")

    p = sub.add_parser("task-status", help="查询 Windows 每日自动更新计划任务状态")
    p.add_argument("--task-name", default="AStockDailyUpdate", help="Windows 任务计划名称（默认 AStockDailyUpdate）")

    p = sub.add_parser("schedule", help="常驻定时循环：每交易日 15:30 执行每日自动更新（交易日历校验/行情等待/自动重试/更新 HTML）")
    _add_common_args(p)
    p.add_argument("--time", default="15:30", help="每日启动时间 HH:MM（上海时间，默认 15:30；行情等待在任务内动态完成）")
    p.add_argument("--once", action="store_true", help="立即执行一次后退出（不进入等待循环）")
    p.add_argument("--force", action="store_true", help="--once 时强制执行（忽略重复执行保护）")
    p.add_argument("--date", dest="requested_date", default=None, help="--once 时指定目标交易日")

    p = sub.add_parser("hot-money", help="游资票历史复盘：收集龙虎榜/长周期K线，识别上涨起点与见顶转折点并生成复盘 HTML")
    _add_common_args(p)
    p.add_argument("--stage", choices=["all", "lhb", "screen", "raw", "export", "html"], default="all",
                   help="执行阶段（默认 all：龙虎榜→前复权筛选→不复权补齐→导出→生成HTML）")
    p.add_argument("--lhb-start", default=None, help="龙虎榜开始日期 YYYY-MM-DD（默认 2024-01-01）")
    p.add_argument("--lhb-end", default=None, help="龙虎榜结束日期 YYYY-MM-DD（默认最近交易日）")
    p.add_argument("--kline-start", default=None, help="K线开始日期 YYYY-MM-DD（默认 2023-01-01）")
    p.add_argument("--kline-end", default=None, help="K线结束日期 YYYY-MM-DD")
    p.add_argument("--workers", type=int, default=12, help="并发线程数（默认 12）")
    p.add_argument("--force", action="store_true", help="忽略已完成缓存，强制重新抓取/筛选")
    p.add_argument("--output", default=None, help="复盘 HTML 输出路径（默认项目根目录 游资票复盘.html）")

    p = sub.add_parser("hot-model", help="游资启动模型：按游资历史习惯每日筛选并收集股票（写入 data/hot_money_model.db）")
    _add_common_args(p)
    p.add_argument("--date", default=None, help="指定交易日 YYYY-MM-DD（默认主库最新交易日）")
    p.add_argument("--backfill", action="store_true", help="按主库现有交易日回填最近 N 个交易日的每日收集")
    p.add_argument("--lookback-days", type=int, default=90, help="回填时的交易日窗口（默认 90）")
    p.add_argument("--top", type=int, default=8, help="每日最多收集股票数（默认 8）")
    p.add_argument("--min-score", type=float, default=70.0, help="入选最低模型得分（默认 70）")

    p = sub.add_parser("hot-behavior", help="游资行为与趋势拐点模型：席位/板块/情绪采集 + 启动模型A/顶部模型B每日信号")
    _add_common_args(p)
    p.add_argument("--stage", choices=["all", "sectors", "seats", "history", "screen", "first-board"], default="all",
                   help="执行阶段（默认 all：行业板块→龙虎榜席位→每日双模型+底部整理筛选；history 采集底部120日扩展历史；first-board 首板开源因子评分）")
    p.add_argument("--date", default=None, help="指定交易日 YYYY-MM-DD（默认主库最新交易日）")
    p.add_argument("--backfill", action="store_true", help="按主库现有交易日回填模型信号")
    p.add_argument("--lookback-days", type=int, default=90, help="回填交易日窗口（默认 90）")
    p.add_argument("--start", default=None, help="席位采集开始日期 YYYY-MM-DD")
    p.add_argument("--end", default=None, help="席位采集结束日期 YYYY-MM-DD")
    p.add_argument("--workers", type=int, default=6, help="席位采集并发数（默认 6）")
    p.add_argument("--force", action="store_true", help="强制刷新行业映射/席位数据")

    p = sub.add_parser("prune-data", help="清理约半年前的历史数据，防止数据库/网站内存无限扩大（默认保留最近135个交易日）")
    _add_common_args(p)
    p.add_argument("--days", type=int, default=None, help="保留最近交易日数量（默认使用配置 retention_trading_days=135）")
    p.add_argument("--date", default=None, help="清理基准交易日 YYYY-MM-DD（默认主库最新交易日）")
    p.add_argument("--no-vacuum", action="store_true", help="只删除旧数据，不执行 VACUUM 收缩数据库文件")
    return parser


def _settings_from_args(args: argparse.Namespace) -> Settings:
    overrides: dict[str, Any] = {}
    if getattr(args, "db_path", None):
        overrides["db_path"] = Path(args.db_path).expanduser().resolve()
    if getattr(args, "providers", None):
        provs = tuple(p.strip().lower() for p in args.providers.split(",") if p.strip())
        unknown = [p for p in provs if p not in SUPPORTED_PROVIDERS]
        if unknown:
            raise SystemExit(f"--providers 含未知数据源 {unknown}，可选：{list(SUPPORTED_PROVIDERS)}")
        overrides["quote_providers"] = provs
    if getattr(args, "workers", None) is not None:
        overrides["max_workers"] = args.workers
    if getattr(args, "no_process_pool", False):
        overrides["use_process_pool"] = False
    if getattr(args, "max_stocks", None) is not None:
        overrides["max_stocks"] = args.max_stocks
    if getattr(args, "lookback_days", None) is not None:
        overrides["lookback_trading_days"] = args.lookback_days
    if getattr(args, "min_history_days", None) is not None:
        overrides["min_required_trading_days"] = args.min_history_days
    try:
        return make_settings(args.data_dir, **overrides)
    except ValueError as exc:
        raise SystemExit(f"配置错误：{exc}") from exc


def _print_json(payload: Any) -> None:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        pass
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def cmd_init_db(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    conn = init_db(settings.db_path)
    try:
        print(f"数据库已初始化/升级：{settings.db_path}（schema_version={get_schema_version(conn)}，目标版本 v{SCHEMA_VERSION}）")
    finally:
        conn.close()
    return 0


def cmd_migrate(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    conn = init_db(settings.db_path, run_migrations=False)
    try:
        prev = get_schema_version(conn)
        stats = migrate_database(conn, previous_version=prev, force_refresh_history=not args.no_refresh)
        conn.execute(f"PRAGMA user_version = {int(SCHEMA_VERSION)}")
        conn.commit()
        print(f"迁移完成：schema v{prev} -> v{SCHEMA_VERSION} @ {stats.get('migrated_at') or now_iso()}")
        steps = stats.get("steps") or {}
        if "v3" in steps:
            s3 = steps["v3"]
            print(f"  [v3] stock_limit_info 回填：{s3.get('limit_info_backfill')}")
            print(f"  [v3] stock_status_history：{s3.get('status_history')}")
            print(f"  [v3] limit_up_seal_records：{s3.get('seal_records')}")
        if "v4" in steps:
            print(f"  [v4] watchlist / app_settings 表已就绪；stock_status_history：{steps['v4'].get('status_history')}")
        if "v5" in steps:
            print(f"  [v5] 每日自动更新表已就绪：{steps['v5'].get('daily_tables')}")
        return 0
    finally:
        conn.close()


def cmd_probe(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.WARNING, console=False)
    conn = init_db(settings.db_path)
    try:
        cal = refresh_trading_calendar(conn)
        if not cal["ok"]:
            print(f"交易日历不可用：{cal.get('error')}", file=sys.stderr)
            return 1
        target_date, note = resolve_target_trade_date(conn, args.requested_date, settings.data_cutoff)
        print(f"探测基准交易日：{target_date}（{note}）")
        results = []
        for provider in settings.quote_providers:
            r = probe_provider(provider, target_date, retries=(0 if provider == "baostock" else 1))
            results.append(r)
            line = f"- {provider:<10} {'可用' if r['ok'] else '不可用':<4} {r['elapsed_seconds']:>6.2f}s"
            if not r["ok"]:
                line += f" | {r.get('error_type')}: {(r.get('error_message') or '')[:180]}"
            print(line)
        return 0 if any(r["ok"] for r in results) else 1
    finally:
        shutdown_baostock_session()
        conn.close()


def cmd_collect(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    try:
        result = run_collection(settings, requested_date=args.requested_date, force=args.force)
    except (PipelineError, ValueError) as exc:
        logger.error("采集前置条件失败：%s", exc)
        print(f"采集失败：{exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("已中断（已提交的数据保留在数据库中，可用 --force 重跑覆盖）", file=sys.stderr)
        return 130
    print("")
    print("=" * 72)
    if result.get("skipped"):
        print(f"跳过：{result['message']}")
        _rebuild_html_after_collect(settings, args)
        return 0
    label = STATUS_LABELS.get(result["status"], result["status"])
    print(f"运行 ID      ：{result['run_id']}")
    print(f"目标交易日   ：{result['trade_date']}")
    print(f"运行状态     ：{label}（{result['status']}）")
    print(f"数据就绪     ：{'是' if result.get('data_ready') else '否'}")
    print(f"采集结果     ：不复权成功 {result.get('raw_ok', '--')}/{result.get('target_stocks', '--')}，"
          f"失败 {result.get('raw_failed', '--')}，仅前复权缺失 {result.get('adj_only_failed', '--')}")
    q = result.get("quality") or {}
    if q:
        print(f"目标日覆盖率 ：{q.get('target_date_coverage', 0) * 100:.2f}%（{q.get('target_date_stocks', 0)}/"
              f"{q.get('evaluated_stocks', 0)}）")
        ic = q.get("issue_counts", {})
        print(f"质量问题     ：错误 {ic.get('error', 0)} 条、警告 {ic.get('warning', 0)} 条、提示 {ic.get('info', 0)} 条")
    if result.get("error"):
        print(f"说明         ：{result['error']}")
    report = result.get("report") or {}
    if report:
        print(f"Markdown 报告：{report.get('markdown')}")
        print(f"JSON 报告    ：{report.get('json')}")
        print(f"问题明细 CSV ：{report.get('csv')}")
    print("=" * 72)
    if result["status"] == "success" and result.get("data_ready"):
        _rebuild_html_after_collect(settings, args)
    return 0 if result["status"] == "success" else (3 if result["status"] == "partial" else 1)


def _latest_market_date(settings: Settings) -> str | None:
    import sqlite3
    try:
        conn = sqlite3.connect(str(settings.db_path), timeout=30.0)
        try:
            row = conn.execute("SELECT MAX(trade_date) FROM stock_daily_adjusted").fetchone()
            if not row or not row[0]:
                row = conn.execute("SELECT MAX(trade_date) FROM stock_daily").fetchone()
            return row[0] if row and row[0] else None
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return None


def _run_hot_model_safe(settings: Settings, trade_date: str | None = None) -> dict[str, Any] | None:
    try:
        from services.hot_model import run_hot_model_for_date
        td = trade_date or _latest_market_date(settings)
        if not td:
            return None
        from services.hot_behavior import run_hot_behavior_for_date
        res = run_hot_behavior_for_date(settings, td, collect_new=True)
        mkt = res.get("market") or {}
        print(f"游资行为与拐点模型已筛选 {td}：启动候选 {res.get('launch_count', 0)} 只，"
              f"顶部风险池 {res.get('risk_count', 0)} 只，信号 {res.get('signal_count', 0)} 只（市场阶段 {mkt.get('stage', '—')}，情绪 {mkt.get('sentiment_score', '—')}）")
        try:
            from services.first_board import run_first_board_for_date
            fb = run_first_board_for_date(settings, td)
            print(f"首板因子模型已筛选 {td}：首板候选 {fb.get('first_board_count', 0)} 只，"
                  f"强势晋级 {fb.get('strong_count', 0)} 只，平均分 {fb.get('avg_score')}")
        except Exception as exc:  # noqa: BLE001 - 首板因子失败不影响主站更新
            print(f"警告：首板因子模型筛选失败（不影响主站更新）：{exc}", file=sys.stderr)
        return res
    except Exception as exc:  # noqa: BLE001 - 模型失败不影响主站更新
        print(f"警告：游资行为与拐点模型筛选失败（不影响主站更新）：{exc}", file=sys.stderr)
        return None


def _rebuild_html_after_collect(settings: Settings, args: argparse.Namespace) -> None:
    _run_hot_model_safe(settings)
    if getattr(args, "no_html", False):
        return
    try:
        from services.standalone import build_standalone_from_settings
        info = build_standalone_from_settings(settings, output_path=getattr(args, "html_output", None))
        print(f"单文件 HTML 已同步更新：{info['path']}（{info['bytes']:,} 字节，内置交易日 {info['trade_date']}）")
        print("  直接双击该 HTML 文件即可使用最新数据，无需启动网站。")
    except Exception as exc:  # noqa: BLE001
        print(f"警告：数据已更新，但重新生成单文件 HTML 失败：{exc}", file=sys.stderr)


def cmd_quality(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    try:
        result = run_quality_only(settings, run_id=args.run_id, trade_date=args.trade_date)
    except (PipelineError, ValueError) as exc:
        print(f"复检失败：{exc}", file=sys.stderr)
        return 1
    q = result["quality"]
    ic = q["issue_counts"]
    print("")
    print("=" * 72)
    print(f"质量复检完成：run_id={result['run_id']} | 目标交易日={result['trade_date']}")
    print(f"评估股票 {q['evaluated_stocks']} 只 | 目标日覆盖率 {q['target_date_coverage'] * 100:.2f}% | "
          f"数据就绪={'是' if q['data_ready'] else '否'}")
    print(f"问题：错误 {ic['error']} 条、警告 {ic['warning']} 条、提示 {ic['info']} 条；受影响股票 {q['affected_stocks']} 只")
    if result.get("report"):
        print(f"Markdown 报告：{result['report']['markdown']}")
    print("=" * 72)
    return 0 if q["data_ready"] else 1


def cmd_status(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.WARNING if not args.verbose else logging.DEBUG, console=not args.json)
    st = get_status(settings)
    if args.json:
        _print_json(st)
        return 0
    if getattr(args, "default_command", False):
        print("未指定子命令，默认显示系统状态；直接双击 A股异常涨停分析系统.html 使用；每日自动更新：python main.py daily 或双击 更新数据.bat。\n")
    print(f"{APP_NAME} V{APP_VERSION}")
    print(f"数据库：{st['db_path']}（schema v{st['schema_version']}）")
    sc = st["stock_counts"]
    print(f"股票池：主板 60/00 共 {sc['total']} 只，可入池 {sc['in_universe']} 只，ST {sc['st']} 只，退市整理 {sc['delisting']} 只")
    print(f"本地日历范围：{st['calendar_range']['min']} ~ {st['calendar_range']['max']}")
    print(f"行情日期范围：{st['market_date_range']['min']} ~ {st['market_date_range']['max']}")
    print("数据表行数：")
    for t, n in st["tables"].items():
        print(f"  - {t:<26} {n:>10,}")
    print("最近运行：")
    for r in st["recent_runs"][:5]:
        print(f"  - {r['run_id']} | {r['trade_date']} | {r['status']} | 成功 {r['succeeded_stocks']}/{r['target_stocks']} | "
              f"覆盖率 {(r['target_date_coverage'] or 0) * 100:.2f}%")
    latest = st.get("latest_success_run")
    print(f"最近一次完整成功运行：{latest['run_id'] + '（' + latest['trade_date'] + '）' if latest else '无'}")
    return 0


def cmd_web(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    return run_web_server(settings, host=args.host, port=args.port,
                          no_browser=args.no_browser, verbose=args.verbose)


def cmd_build_html(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.WARNING, console=True)
    try:
        from services.standalone import build_standalone_from_settings
        info = build_standalone_from_settings(settings, output_path=args.output)
    except Exception as exc:  # noqa: BLE001
        logger.error("生成单文件 HTML 失败：%s", exc)
        print(f"生成单文件 HTML 失败：{exc}", file=sys.stderr)
        return 1
    print(f"单文件 HTML 已生成：{info['path']}")
    print(f"  内置数据交易日：{info['trade_date']} | 股票 {info['stock_count']} 只 | 文件 {info['bytes']:,} 字节 | 耗时 {info['elapsed_seconds']}s")
    print("  直接双击该 HTML 文件即可在浏览器中使用，无需启动网站服务。")
    return 0


def cmd_update_html(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    try:
        result = run_collection(settings, requested_date=args.requested_date, force=args.force)
    except (PipelineError, ValueError) as exc:
        logger.error("更新数据失败：%s", exc)
        print(f"更新数据失败：{exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("已中断（已提交的数据保留在数据库中，可用 --force 重跑）", file=sys.stderr)
        return 130
    if result.get("skipped"):
        print(f"数据采集跳过：{result.get('message')}")
    elif result.get("status") != "success" or not result.get("data_ready"):
        err = result.get("error") or f"采集未成功完成（status={result.get('status')}）"
        print(f"数据更新未完成：{err}", file=sys.stderr)
        return 1
    else:
        print(f"数据采集完成：交易日 {result.get('trade_date')}，运行 ID {result.get('run_id')}")
    _run_hot_model_safe(settings, result.get("trade_date"))
    try:
        from services.standalone import build_standalone_from_settings
        info = build_standalone_from_settings(settings, output_path=args.output)
    except Exception as exc:  # noqa: BLE001
        logger.error("生成单文件 HTML 失败：%s", exc)
        print(f"生成单文件 HTML 失败：{exc}", file=sys.stderr)
        return 1
    print(f"单文件 HTML 已更新：{info['path']}")
    print(f"  内置数据交易日：{info['trade_date']} | 股票 {info['stock_count']} 只 | 文件 {info['bytes']:,} 字节")
    return 0


def cmd_daily(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    from services.daily import run_daily_workflow
    try:
        result = run_daily_workflow(
            settings, requested_date=args.requested_date, force=args.force,
            no_wait=args.no_wait, wait_poll_seconds=args.wait_poll_seconds,
            max_wait_seconds=args.max_wait_seconds, max_attempts=args.retries,
            retry_delay_seconds=args.retry_delay_seconds,
            output_path=args.output, no_html=args.no_html,
        )
    except KeyboardInterrupt:
        print("每日自动更新已中断（已提交的数据保留，可重新运行 python main.py daily --force）", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001
        logger.exception("每日自动更新失败")
        print(f"每日自动更新失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    status = result.get("status")
    print("")
    print("=" * 72)
    print(f"每日自动更新任务：job #{result.get('job_id') or '—'} | 交易日 {result.get('trade_date') or '—'} | 状态 {status}（{ {'success':'成功','skipped':'已跳过','holiday':'非交易日跳过','withheld':'未生成正式结果','failed':'失败'}.get(status, status) }）")
    if result.get("run_id"):
        print(f"采集运行 ID：{result.get('run_id')} | 尝试次数：{result.get('attempts', '—')} | 覆盖率："
              f"{(result.get('coverage') or 0) * 100:.2f}%" if result.get("coverage") is not None else f"采集运行 ID：{result.get('run_id')}")
    if result.get("formal_ready") and status in ("success",):
        print(f"正式筛选结果：候选 {result.get('candidate_count', '—')} 只，入选 {result.get('selected_count', '—')} 只")
    if result.get("html"):
        print(f"单文件 HTML：{result['html'].get('path')}（{result['html'].get('bytes', 0):,} 字节）")
    if result.get("message"):
        print(f"说明：{result['message']}")
    if result.get("error"):
        print(f"原因：{result['error']}")
    print("=" * 72)
    if status in ("success", "skipped", "holiday"):
        return 0
    return 1


def cmd_daily_status(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    from database.db import get_connection
    from database.daily_repo import get_daily_status
    conn = init_db(settings.db_path)
    try:
        status = get_daily_status(conn, settings)
    finally:
        conn.close()
    if args.json:
        _print_json(status)
        return 0
    latest = status.get("latest")
    print(f"每日自动更新状态（{APP_NAME} V{APP_VERSION}）")
    if not latest:
        print("最新任务：暂无每日自动任务记录（可运行 python main.py daily 或安装计划任务）")
    else:
        print(f"最新任务：job #{latest.get('id')} | {latest.get('trade_date')} | 状态 {latest.get('status')}"
              f"（{status.get('status_labels', {}).get(latest.get('status'), latest.get('status'))}）")
        print(f"  阶段：{latest.get('stage')} | 尝试：{latest.get('attempts')} | 正式结果：{'是' if latest.get('formal_ready') else '否'}")
        print(f"  覆盖率：{(latest.get('coverage') or 0) * 100:.2f}% | 入选：{latest.get('selected_count')} | 开始：{latest.get('started_at')} | 结束：{latest.get('finished_at')}")
        if latest.get("message"):
            print(f"  说明：{latest.get('message')}")
        if latest.get("error"):
            print(f"  错误：{latest.get('error')}")
        for st in latest.get("steps") or []:
            print(f"    - {st.get('label') or st.get('stage'):<24} {st.get('status'):<8} {st.get('message') or ''}")
    formal = status.get("formal")
    if formal:
        print(f"最近正式结果：{formal.get('trade_date')} | 候选 {formal.get('candidate_count')} 只 | 入选 {formal.get('selected_count')} 只 | 保存于 {formal.get('saved_at')}")
    print("建议时间表（实际根据行情数据源更新完成情况动态调整）：")
    for row in status.get("schedule") or []:
        print(f"  {row.get('time')}  {row.get('label')}")
    return 0


def cmd_install_task(args: argparse.Namespace) -> int:
    from services.daily_task import install_windows_task
    res = install_windows_task(task_name=args.task_name, run_time=args.time)
    if res.get("ok"):
        print(f"已安装 Windows 计划任务：{args.task_name}（工作日 {args.time} 运行）")
        print(f"  运行脚本：{res.get('runner_bat')}")
        print("  每日流程：读取交易日历（节假日跳过）→ 动态等待行情 → 采集（失败自动重试）→ 完整性门禁 → 筛选/保存/历史表现/报告 → 更新单文件 HTML")
        print(f"  查看状态：python main.py task-status --task-name {args.task_name}")
        return 0
    print(f"安装计划任务失败：{res.get('error')}", file=sys.stderr)
    if res.get("message"):
        print(res.get("message"), file=sys.stderr)
    return 1


def cmd_remove_task(args: argparse.Namespace) -> int:
    from services.daily_task import remove_windows_task
    res = remove_windows_task(task_name=args.task_name)
    if res.get("ok"):
        print(f"已移除 Windows 计划任务：{args.task_name}")
        return 0
    print(f"移除计划任务失败：{res.get('error')}", file=sys.stderr)
    return 1


def cmd_task_status(args: argparse.Namespace) -> int:
    from services.daily_task import query_windows_task
    res = query_windows_task(task_name=args.task_name)
    if res.get("installed"):
        print(f"计划任务 {args.task_name} 已安装：")
        print(res.get("message") or "")
        return 0
    print(f"计划任务 {args.task_name} 未安装或不可查询：{res.get('error')}")
    return 1


def cmd_schedule(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    from scheduler.runner import run_scheduled
    from services.daily import run_daily_workflow

    def daily_job(settings_arg: Settings, requested_date: str | None = None, force: bool = False) -> dict[str, Any]:
        return run_daily_workflow(settings_arg, requested_date=requested_date, force=force)

    try:
        result = run_scheduled(settings, run_time=args.time, once=args.once,
                               force=args.force, requested_date=args.requested_date, job_fn=daily_job)
    except KeyboardInterrupt:
        print("定时任务已停止。")
        return 0
    except (PipelineError, ValueError) as exc:
        print(f"定时任务失败：{exc}", file=sys.stderr)
        return 1
    if args.once and isinstance(result, dict):
        status = result.get("status")
        print(f"每日自动更新结果：{status} | {result.get('message') or ''}")
        return 0 if status in ("success", "skipped", "holiday") else 1
    return 0


def cmd_hot_money(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    ensure_runtime(settings)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO, console=True)
    from services import hot_money as HM
    out_dir = HM.hot_money_dir(settings)
    conn = HM.init_hot_db(out_dir / "hot_money.db")
    try:
        stage = args.stage
        lhb_end = args.lhb_end or HM.DEFAULT_LHB_END
        kline_end = args.kline_end or HM.DEFAULT_KLINE_END
        if stage in ("all", "lhb"):
            st = HM.collect_lhb_history(
                conn, args.lhb_start or HM.DEFAULT_LHB_START, lhb_end,
                workers=max(1, min(args.workers, 10)), force=args.force,
                calendar_db=settings.db_path)
            print(f"[龙虎榜] 交易日 {st['total_dates']}，本次抓取 {st['fetched']}，失败 {st['failed']}，记录 {st['rows']} 行")
            n = HM.aggregate_lhb_stocks(conn)
            print(f"[龙虎榜] A股个股汇总 {n} 只")
        if stage in ("all", "screen"):
            st = HM.screen_candidates_qfq(
                conn, lhb_start=args.lhb_start or HM.DEFAULT_LHB_START, lhb_end=lhb_end,
                kline_start=args.kline_start or HM.DEFAULT_KLINE_START, kline_end=kline_end,
                workers=max(1, args.workers), force=args.force)
            print(f"[游资筛选] 候选 {st['candidates']}，抓取 {st['fetched']}，失败 {st['failed']}，"
                  f"命中游资票 {st['hot_stocks']} 只 / 波段 {st['episodes']} 段")
        if stage in ("all", "raw"):
            st = HM.collect_raw_kline_for_hot(
                conn, kline_start=args.kline_start or HM.DEFAULT_KLINE_START, kline_end=kline_end,
                workers=max(1, args.workers), force=args.force)
            print(f"[不复权K线] 游资票 {st['hot_stocks']}，补齐成功 {st['fetched']}，失败 {st['failed']}")
        export_info = None
        if stage in ("all", "export", "html"):
            export_info = HM.export_hot_money_outputs(conn, out_dir)
            print(f"[导出] 游资票 {export_info['stocks']} 只，波段 {export_info['episodes']} 段，"
                  f"K线 {export_info['kline_rows']} 行 -> {out_dir}")
        if stage in ("all", "html"):
            html_info = HM.build_hot_money_html(conn, output_path=args.output)
            print(f"[复盘HTML] {html_info['path']}（{html_info['bytes']:,} 字节，{html_info['episodes']} 段）")
        s = HM.build_summary(conn)
        print(f"汇总：龙虎榜股票 {s['lhb_stocks']} 只；游资票 {s['hot_money_stocks']} 只；"
              f"上涨波段 {s['episode_count']} 段；涨幅中位 {s['gain_median']}%；"
              f"见顶后回撤中位 {s['post_drawdown_median']}%")
        return 0
    finally:
        conn.close()


def cmd_hot_model(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    from services.hot_model import MODEL_NAME, MODEL_VERSION, backfill_hot_model, run_hot_model_for_date
    if args.backfill:
        info = backfill_hot_model(
            settings, lookback_days=args.lookback_days, top_n=args.top, min_score=args.min_score,
            progress_callback=lambda d, n, total, picks: print(f"  [{n}/{total}] {d} 收集 {picks} 只"))
        print(f"{MODEL_NAME}（{MODEL_VERSION}）回填完成：{info['days']} 个交易日，累计收集 {info['picks']} 只，")
        print(f"  最新收集日 {info['latest_date']}；数据写入 {settings.data_dir / 'hot_money_model.db'}")
        return 0
    td = args.date or _latest_market_date(settings)
    if not td:
        print("主库没有行情数据，无法运行游资启动模型", file=sys.stderr)
        return 1
    res = run_hot_model_for_date(settings, td, top_n=args.top, min_score=args.min_score)
    print(f"{MODEL_NAME}（{MODEL_VERSION}）{td} 筛选完成：模型股票池 {res['universe_count']} 只，")
    print(f"  通过硬条件 {res['qualified_count']} 只，每日收集前 {res['picked_count']} 只（top={res['top_n']}，最低分 {res['min_score']}）")
    for p in res.get("picks") or []:
        print(f"  #{p['rank']} {p['code']} {p['name']} 得分 {p['score']} 收盘 {p['close']} "
              f"涨跌 {p['pct']}% 量比 {p['vr']} 换手 {p['turn']}% 距20日高 {p['brk']}% | " + "；".join(p.get("reasons") or []))
    print(f"已写入 {settings.data_dir / 'hot_money_model.db'}；重新生成网站：python main.py build-html")
    return 0


def cmd_hot_behavior(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    from services import hot_behavior as HB
    if args.stage in ("all", "sectors"):
        info = HB.collect_sector_map(settings, force=args.force)
        print(f"[行业板块] {info.get('status')}：{info.get('rows', 0)} 只股票，{info.get('error') or '无错误'}")
    if args.stage in ("all", "seats"):
        n_lhb = HB.sync_lhb_from_hot_money(settings)
        print(f"[龙虎榜同步] {n_lhb} 条记录")
        t0 = time.time()
        def _cb(d, i, total, status, saved):
            if i % 10 == 0 or i == total:
                print(f"  [席位 {i}/{total}] {d} {status} 保存 {saved} 条", flush=True)
        info = HB.collect_seat_history(settings, start_date=args.start, end_date=args.end,
                                       workers=args.workers, force=args.force, progress_callback=_cb)
        print(f"[龙虎榜席位] 交易日 {info.get('dates', 0)}，本次抓取 {info.get('fetched', 0)}，失败 {info.get('failed', 0)}，"
              f"席位记录 {info.get('rows', 0)}，席位档案 {info.get('profiles', 0)}，耗时 {time.time()-t0:.1f}s")
    if args.stage in ("all", "history"):
        t0 = time.time()
        def _hcb(done, total, code, rows, failed):
            if done % 300 == 0 or done == total:
                print(f"  [底部历史 {done}/{total}] 最新 {code} 本股 {rows} 行 失败 {failed}", flush=True)
        info = HB.collect_bottom_history(settings, workers=max(8, int(args.workers) * 4), force=args.force,
                                         progress_callback=_hcb)
        print(f"[底部扩展历史] {info.get('status')}：股票 {info.get('stocks', 0)}，行数 {info.get('rows', 0)}，"
              f"失败 {info.get('failed', 0)}，耗时 {time.time()-t0:.1f}s")
    if args.stage in ("all", "screen"):
        if args.backfill:
            def _pcb(d, i, total, n_sig, n_l, n_r):
                if i % 5 == 0 or i == total:
                    print(f"  [模型 {i}/{total}] {d} 信号 {n_sig}（启动{n_l}/风险{n_r}）", flush=True)
            info = HB.backfill_hot_behavior(settings, lookback_days=args.lookback_days, progress_callback=_pcb)
            print(f"游资行为模型回填完成：{info['days']} 个交易日，信号 {info['signals']} 条，最新 {info['latest_date']}")
        else:
            td = args.date or _latest_market_date(settings)
            if not td:
                print("主库没有行情数据，无法运行游资行为模型", file=sys.stderr)
                return 1
            res = HB.run_hot_behavior_for_date(settings, td, collect_new=(args.stage == "all"))
            mkt = res.get("market") or {}
            print(f"游资行为模型 {td}：市场阶段 {mkt.get('stage')}（情绪 {mkt.get('sentiment_score')}，涨停 {mkt.get('limit_count')}，炸板率 {mkt.get('broken_rate')}%）")
            print(f"  启动候选 {res['launch_count']} 只，顶部风险池 {res['risk_count']} 只，共收集 {res['signal_count']} 条信号")
            print(f"  底部整理：符合初筛 {res.get('bottom_count', 0)} 只，收集前30 {len(res.get('bottom_signals') or [])} 只"
                  f"（优质 {sum(1 for b in (res.get('bottom_signals') or []) if b.get('grade') == 'quality')}，"
                  f"启动确认 {sum(1 for b in (res.get('bottom_signals') or []) if b.get('startup_confirm'))}）")
            for s in (res.get("signals") or [])[:15]:
                print(f"  {s['signal_label']} {s['code']} {s['name']} 启动 {s['start_score']} / 顶部风险 {s['top_risk_score']} / 游资 {s['hot_money_score'] if s['hot_money_score'] is not None else '未知'} | {s['stage']}")
    if args.stage in ("all", "screen", "first-board"):
        from services.first_board import backfill_first_board, run_first_board_for_date
        if args.backfill:
            def _fb_cb(d, i, total, n_first, n_strong):
                if i % 10 == 0 or i == total:
                    print(f"  [首板因子 {i}/{total}] {d} 候选 {n_first}（强势 {n_strong}）", flush=True)
            finfo = backfill_first_board(settings, lookback_days=args.lookback_days, progress_callback=_fb_cb)
            print(f"首板因子回填完成：{finfo['days']} 个交易日，候选 {finfo['candidates']} 只，强势 {finfo['strong']} 只，最新 {finfo['latest_date']}")
        else:
            td = args.date or _latest_market_date(settings)
            if not td:
                print("主库没有行情数据，无法运行首板因子模型", file=sys.stderr)
                return 1
            fres = run_first_board_for_date(settings, td)
            print(f"首板因子模型 {td}：涨停池 {fres.get('pool_count', 0)} 只，首板候选 {fres.get('first_board_count', 0)} 只，"
                  f"强势晋级 {fres.get('strong_count', 0)} 只，平均分 {fres.get('avg_score')}")
            for c in (fres.get("candidates") or [])[:10]:
                print(f"  #{c['rank']} {c['code']} {c['name']} {c['score']} 分 · {c['grade_label']} · 置信度 {c['confidence']}")
    print("重新生成网站：python main.py build-html")
    return 0


def cmd_prune_data(args: argparse.Namespace) -> int:
    settings = _settings_from_args(args)
    setup_logging(settings, logging.DEBUG if args.verbose else logging.INFO)
    from services.retention import prune_old_data
    res = prune_old_data(settings, reference_date=args.date, keep_days=args.days, vacuum=not args.no_vacuum)
    if not res.get("ok"):
        print(f"清理失败：{res.get('error')}", file=sys.stderr)
        return 1
    print(f"基准交易日：{res.get('reference_date')} | 保留最近 {res.get('keep_trading_days')} 个交易日 | 截止日：{res.get('cutoff_date')}")
    if res.get("note"):
        print(f"说明：{res['note']}")
    main = res.get("main") or {}
    hot = res.get("hot_behavior") or {}
    print(f"主库：删除 {main.get('deleted_rows', 0)} 行（{main.get('deleted_tables') or {}}）；文件 {main.get('vacuum', {}).get('before_bytes', 0):,} -> {main.get('vacuum', {}).get('after_bytes', 0):,} 字节")
    print(f"模型库：删除 {hot.get('deleted_rows', 0)} 行（{hot.get('deleted_tables') or {}}）；文件 {hot.get('vacuum', {}).get('before_bytes', 0):,} -> {hot.get('vacuum', {}).get('after_bytes', 0):,} 字节")
    print(f"长期游资复盘库保持不动：{res.get('preserved_history_db')}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    multiprocessing.freeze_support()
    if sys.stdout is None:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")
    if sys.stderr is None:
        sys.stderr = open(os.devnull, "w", encoding="utf-8")
    raw_args = list(sys.argv[1:] if argv is None else argv)
    defaulted = len(raw_args) == 0
    if defaulted:
        raw_args = ["status"]
    try:
        args = build_parser().parse_args(raw_args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2
    args.default_command = defaulted
    dispatch = {
        "init-db": cmd_init_db, "migrate": cmd_migrate, "probe": cmd_probe, "collect": cmd_collect,
        "quality": cmd_quality, "status": cmd_status, "web": cmd_web, "schedule": cmd_schedule,
        "build-html": cmd_build_html, "update-html": cmd_update_html,
        "daily": cmd_daily, "daily-status": cmd_daily_status,
        "install-task": cmd_install_task, "remove-task": cmd_remove_task, "task-status": cmd_task_status,
        "hot-money": cmd_hot_money, "hot-model": cmd_hot_model, "hot-behavior": cmd_hot_behavior,
        "prune-data": cmd_prune_data,
    }
    fn = dispatch.get(args.command)
    return fn(args) if fn else 1


if __name__ == "__main__":
    raise SystemExit(main())
