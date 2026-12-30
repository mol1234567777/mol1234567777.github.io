# -*- coding: utf-8 -*-
"""每日自动更新工作流（V1.2 增强，schema v5）。

严格按任务书保护机制执行：
1. 当日行情未更新完成（data_ready=false 或目标日覆盖率低于阈值）→ 不生成正式筛选结果；
2. 单只股票数据缺失按 as-of 数据条件判为不满足，不当作满足条件；
3. 同一交易日已完成正式任务则重复执行保护（除非 --force），文件锁防止并发；
4. 采集失败/不完整自动重试并记录每次失败原因（daily_job_runs/details + collection_failures + 日志）；
5. 保留最近一次成功的数据状态：失败/未完成不覆盖正式筛选结果与旧 HTML 数据（仅刷新状态提示）；
6. 校验交易日历：周末/节假日不执行正式筛选，记录 holiday 跳过。
"""
from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping

from config import (
    DAILY_SCHEDULE, DAILY_STATUS_LABELS, DAILY_STEP_LABELS, SHANGHAI_TZ, Settings,
)
from database.daily_repo import (
    add_step, create_job_run, find_completed_job, find_latest_holiday_job, finish_step,
    get_job, get_latest_job, mark_stale_running_jobs, save_formal_results, save_history_signals,
    start_step, update_job_run, update_step,
)
from database.db import init_db
from utils import now_iso, now_shanghai, safe_float, to_iso_date

logger = logging.getLogger("astock")

DEFAULT_HTML_NAME = "A股异常涨停分析系统.html"


# ------------------------------------------------------------------ helpers
def _as_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    try:
        return dict(value)
    except Exception:  # noqa: BLE001
        return {}


def _iso(dt: datetime | None = None) -> str:
    d = dt or now_shanghai()
    return d.isoformat(timespec="seconds")


def _default_output_path(settings: Settings, output_path: str | Path | None) -> Path:
    if output_path:
        return Path(output_path).expanduser().resolve()
    return Path(__file__).resolve().parent.parent / DEFAULT_HTML_NAME


# ------------------------------------------------------------------ readiness probe
def check_market_data_readiness(
    settings: Settings,
    target_date: str,
    sample_codes: tuple[str, ...] = ("600000", "600519", "000001"),
    retries: int = 0,
    backoff: float = 0.2,
) -> dict[str, Any]:
    """动态判断官方数据源是否已发布 target_date 的行情（抽样多只大盘股的目标日 K 线）。

    返回 {"ready": bool, "status": "ready"|"not_ready"|"unavailable", provider, sample_code, details, checked_at}
    """
    from collectors.providers import fetch_bundle, shutdown_baostock_session
    from collectors.quotes import prepare_raw_quotes

    checked_at = now_iso()
    start = (date.fromisoformat(target_date) - timedelta(days=12)).isoformat()
    details: list[dict[str, Any]] = []
    any_responded = False
    try:
        for provider in settings.quote_providers:
            for code in sample_codes:
                try:
                    bundle = fetch_bundle(provider, code, start, target_date, retries=retries, backoff=backoff)
                except Exception as exc:  # noqa: BLE001
                    details.append({"provider": provider, "code": code, "error": f"{type(exc).__name__}: {exc}"})
                    continue
                if bundle.get("raw_error"):
                    details.append({"provider": provider, "code": code,
                                    "error": bundle.get("raw_error"), "error_type": bundle.get("raw_error_type")})
                    continue
                any_responded = True
                rows = prepare_raw_quotes(bundle, code, start, target_date, checked_at)
                hit = None
                for row in rows:
                    if row.get("trade_date") == target_date and safe_float(row.get("close")) is not None:
                        hit = row
                        break
                if hit is not None:
                    return {
                        "ready": True, "status": "ready", "provider": provider, "sample_code": code,
                        "checked_at": checked_at, "target_date": target_date,
                        "details": details + [{"provider": provider, "code": code, "target_bar": True,
                                                "close": hit.get("close")}],
                    }
                details.append({"provider": provider, "code": code, "target_bar": False,
                                "rows": len(rows)})
    finally:
        try:
            shutdown_baostock_session()
        except Exception:  # noqa: BLE001
            pass
    return {
        "ready": False, "status": "not_ready" if any_responded else "unavailable",
        "provider": None, "sample_code": None, "checked_at": checked_at, "target_date": target_date,
        "details": details[-12:],
    }


# ------------------------------------------------------------------ file lock
def _acquire_daily_lock(settings: Settings, now_dt: datetime, max_age_seconds: float) -> tuple[bool, Path, dict[str, Any]]:
    lock_path = settings.data_dir / "daily.lock"
    info: dict[str, Any] = {"path": str(lock_path), "already_running": False}
    try:
        if lock_path.exists():
            age = time.time() - lock_path.stat().st_mtime
            if age <= max_age_seconds:
                try:
                    info.update(json.loads(lock_path.read_text(encoding="utf-8")))
                except Exception:  # noqa: BLE001
                    pass
                info["already_running"] = True
                info["age_seconds"] = round(age, 1)
                return False, lock_path, info
            try:
                lock_path.unlink()
            except OSError:
                pass
        fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"pid": os.getpid(), "started_at": _iso(now_dt)}, fh, ensure_ascii=False)
        return True, lock_path, info
    except FileExistsError:
        info["already_running"] = True
        return False, lock_path, info


def _release_daily_lock(lock_path: Path) -> None:
    try:
        lock_path.unlink()
    except Exception:  # noqa: BLE001
        pass


# ------------------------------------------------------------------ report writers
def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _write_daily_report(settings: Settings, trade_date: str, report: Mapping[str, Any]) -> dict[str, str]:
    export_dir = settings.export_dir
    export_dir.mkdir(parents=True, exist_ok=True)
    json_path = export_dir / f"daily_report_{trade_date}.json"
    md_path = export_dir / f"daily_report_{trade_date}.md"
    _atomic_write(json_path, json.dumps(report, ensure_ascii=False, indent=2, default=str))
    lines = [
        f"# 每日异常涨停自动任务报告 · {trade_date}",
        "",
        f"- 生成时间：{report.get('generated_at')}",
        f"- 任务状态：{report.get('status')}（{DAILY_STATUS_LABELS.get(str(report.get('status')), report.get('status'))}）",
        f"- 采集运行 ID：{report.get('run_id') or '—'}",
        f"- 目标日覆盖率：{(report.get('coverage') or 0) * 100:.2f}%",
        f"- 数据就绪：{'是' if report.get('data_ready') else '否'}",
        f"- 正式结果门禁：{'通过' if report.get('formal_ready') else '未通过（不生成正式筛选结果）'}",
        f"- 筛选参数来源：{report.get('params_source') or '—'}",
        "",
        "## 筛选参数",
        "```json",
        json.dumps(report.get("params") or {}, ensure_ascii=False, indent=2),
        "```",
        "",
        "## 筛选结果摘要",
        f"- 候选（收盘涨停）数量：{(report.get('screen_summary') or {}).get('total_limit_up', '—')}",
        f"- 通过全部条件入选数量：{report.get('selected_count', '—')}",
        f"- 官方封板确认：{(report.get('screen_summary') or {}).get('sealed_limit_count', '—')}",
        "",
        "## 入选股票",
    ]
    selected = report.get("selected") or []
    if selected:
        for s in selected:
            lines.append(f"- {s.get('code')} {s.get('name')} 收盘 {s.get('close')} 元 "
                         f"R30 {s.get('r30')} 平均换手 {s.get('avg_turnover')}%")
    else:
        lines.append("- 当日无股票同时通过全部 6 项条件（严格筛选下正常结果）")
    hot = report.get("hot_behavior") or report.get("hot_model") or {}
    lines += ["", "## A股游资行为与趋势拐点模型（启动模型A / 顶部模型B）"]
    if hot.get("error"):
        lines.append(f"- 模型执行失败（不影响正式筛选结果）：{hot.get('error')}")
    else:
        lines.append(f"- 市场阶段：{hot.get('market_stage', '—')}（情绪 {hot.get('market_sentiment', '—')}）；"
                     f"模型股票池 {hot.get('universe_count', '—')} 只；启动候选 {hot.get('launch_count', '—')} 只；"
                     f"顶部风险池 {hot.get('risk_count', '—')} 只；共收集信号 {hot.get('signal_count', '—')} 条")
        hot_picks = hot.get("signals") or []
        if hot_picks:
            for p in hot_picks[:15]:
                lines.append(f"- {p.get('signal_label')} {p.get('code')} {p.get('name')} "
                             f"启动评分 {p.get('start_score')} / 顶部风险 {p.get('top_risk_score')} / "
                             f"游资参与 {p.get('hot_money_score') if p.get('hot_money_score') is not None else '未知'} | {p.get('stage')}")
        else:
            lines.append("- 当日无股票达到启动/风险候选阈值（正常空仓观察）")
    lines += ["", "## 主要未通过原因"]
    for r in report.get("top_reasons") or []:
        lines.append(f"- {r.get('label')}：{r.get('count')} 只")
    hist = report.get("history_summary") or {}
    lines += ["", "## 历史信号后续表现（A/B 口径仅完整样本统计）",
              f"- 历史信号数：{hist.get('signal_count', '—')}，覆盖交易日 {hist.get('signal_date_count', '—')} 个",
              f"- A 5日完整样本 n={((hist.get('a_stats') or {}).get('r5') or {}).get('n')} "
              f"平均 {((hist.get('a_stats') or {}).get('r5') or {}).get('avg')}%",
              f"- B 5日完整样本 n={((hist.get('b_stats') or {}).get('b5') or {}).get('n')} "
              f"平均 {((hist.get('b_stats') or {}).get('b5') or {}).get('avg')}%",
              f"- B 口径可交易样本：{hist.get('tradable_count', '—')}",
              "", "## 执行步骤"]
    for st in report.get("steps") or []:
        lines.append(f"- {st.get('stage')}（{st.get('label') or DAILY_STEP_LABELS.get(st.get('stage'), st.get('stage'))}）"
                     f"：{st.get('status')} · {st.get('message') or ''}")
    _atomic_write(md_path, "\n".join(lines) + "\n")
    return {"json": str(json_path), "markdown": str(md_path)}


def _write_failure_diagnostics(settings: Settings, trade_date: str, job_id: int, payload: Mapping[str, Any]) -> str | None:
    try:
        settings.export_dir.mkdir(parents=True, exist_ok=True)
        path = settings.export_dir / f"daily_failure_{trade_date}_job{job_id}.json"
        _atomic_write(path, json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        return str(path)
    except Exception as exc:  # noqa: BLE001
        logger.warning("写入每日任务失败诊断文件失败：%s", exc)
        return None


def _refresh_html_preserving_last_success(settings: Settings, output_path: Path | None,
                                          job_details: dict[str, Any]) -> dict[str, Any] | None:
    """失败/未完成时：不改变正式数据，只用最近成功交易日数据快照刷新 HTML 中的任务状态提示。"""
    try:
        conn = init_db(settings.db_path)
        try:
            row = conn.execute(
                "SELECT run_id, trade_date FROM collection_runs WHERE status='success' AND is_full_run=1 "
                "ORDER BY started_at DESC LIMIT 1").fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        from services.research import ResearchData
        from services.standalone import render_standalone_html
        rd = ResearchData(settings)
        info = render_standalone_html(rd, settings, output_path=output_path)
        job_details["html_preserved_last_success"] = {
            "html_path": info["path"], "html_bytes": info["bytes"],
            "data_trade_date": rd.trade_date, "refreshed_at": now_iso(),
        }
        return info
    except Exception as exc:  # noqa: BLE001
        logger.warning("失败状态下保留旧 HTML 数据状态时刷新提示失败：%s", exc)
        job_details["html_preserved_last_success"] = {"error": f"{type(exc).__name__}: {exc}"}
        return None


# ------------------------------------------------------------------ workflow
def run_daily_workflow(
    settings: Settings,
    requested_date: str | None = None,
    force: bool = False,
    *,
    now_fn: Callable[[], datetime] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    collect_fn: Callable[..., dict[str, Any]] | None = None,
    calendar_fn: Callable[[Any], dict[str, Any]] | None = None,
    readiness_fn: Callable[[Settings, str], dict[str, Any]] | None = None,
    no_wait: bool = False,
    wait_poll_seconds: float | None = None,
    max_wait_seconds: float | None = None,
    max_attempts: int | None = None,
    retry_delay_seconds: float | None = None,
    output_path: str | Path | None = None,
    no_html: bool = False,
    progress_callback: Callable[..., Any] | None = None,
    job_type: str = "daily",
) -> dict[str, Any]:
    now_fn = now_fn or now_shanghai
    sleep_fn = sleep_fn or time.sleep
    poll_seconds = float(wait_poll_seconds if wait_poll_seconds is not None else settings.daily_wait_poll_seconds)
    max_wait = float(max_wait_seconds if max_wait_seconds is not None else settings.daily_max_wait_seconds)
    attempt_limit = max(1, int(max_attempts if max_attempts is not None else settings.daily_max_attempts))
    retry_delay = float(retry_delay_seconds if retry_delay_seconds is not None else settings.daily_retry_delay_seconds)
    html_out = _default_output_path(settings, output_path)

    if collect_fn is None:
        def collect_fn(s, requested_date=None, force=False, progress_callback=None):  # type: ignore[no-redef]
            from services.pipeline import run_collection
            return run_collection(s, requested_date=requested_date, force=force,
                                  progress_callback=progress_callback)

    settings.data_dir.mkdir(parents=True, exist_ok=True)
    conn = init_db(settings.db_path)
    start_dt = now_fn()
    started_at = _iso(start_dt)
    acquired, lock_path, lock_info = _acquire_daily_lock(settings, start_dt, max_age_seconds=max_wait + 3600.0)
    if not acquired:
        conn.close()
        return {
            "status": "skipped", "skipped": True, "trade_date": requested_date,
            "formal_ready": False, "message": "已有每日自动任务正在运行（daily.lock 占用），本次跳过避免重复执行。",
            "lock": lock_info,
        }

    job_id: int | None = None
    job_details: dict[str, Any] = {}
    current_stage = "wait_market"
    current_step_id: int | None = None
    tz = getattr(start_dt.tzinfo, "tzinfo", None) or start_dt.tzinfo
    # 使用 start_dt 的时区拼接 cutoff 时间
    cutoff_dt = start_dt.replace(hour=settings.data_cutoff.hour, minute=settings.data_cutoff.minute,
                                 second=0, microsecond=0)

    def _start_step(stage: str, message: str | None = None, details: Any = None) -> int:
        nonlocal current_stage, current_step_id
        current_stage = stage
        current_step_id = start_step(conn, job_id or 0, target_date_for_job, stage, message=message,
                                     details=details, started_at=_iso(now_fn()))
        update_job_run(conn, job_id or 0, stage=stage, message=message or DAILY_STEP_LABELS.get(stage))
        return current_step_id

    def _finish_step(step_id: int | None, status: str, message: str | None = None, details: Any = None) -> None:
        if step_id is None:
            return
        finish_step(conn, step_id, status, message=message, details=details, finished_at=_iso(now_fn()))

    def _persist_details(**updates: Any) -> None:
        if job_id is None:
            return
        job_details.update(updates)
        update_job_run(conn, job_id, details=job_details)

    target_date_for_job = requested_date or start_dt.date().isoformat()
    try:
        # ---------------- 交易日历刷新与校验 ----------------
        calendar_info: dict[str, Any] = {}
        try:
            if calendar_fn is not None:
                calendar_info = dict(calendar_fn(conn) or {})
            else:
                from collectors.trading_calendar import refresh_trading_calendar
                calendar_info = dict(refresh_trading_calendar(conn) or {})
        except Exception as exc:  # noqa: BLE001
            calendar_info = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        from database.repository import calendar_bounds, get_trade_dates, previous_trade_date
        cal_min, cal_max = calendar_bounds(conn)
        today = start_dt.date().isoformat()
        calendar_error: str | None = None
        holiday = False
        holiday_reason = ""
        today_is_trade: bool | None = None
        target_resolution = "requested_date" if requested_date else "unresolved"
        if not cal_min or not cal_max:
            calendar_error = f"交易日历为空，无法校验交易日（刷新结果：{calendar_info.get('error') or calendar_info}）"
            target_date = target_date_for_job
        elif requested_date:
            req = to_iso_date(requested_date)
            if req is None:
                calendar_error = f"日期格式错误：{requested_date}"
                target_date = target_date_for_job
            elif req < cal_min or req > cal_max:
                calendar_error = f"请求日期 {req} 超出本地交易日历范围（{cal_min} ~ {cal_max}）"
                target_date = req
            else:
                target_date = req
                if not get_trade_dates(conn, req, req):
                    holiday = True
                    holiday_reason = f"指定日期 {req} 非交易日（周末/节假日），不执行正式筛选"
        else:
            # 未指定日期（定时任务默认）：只采集最近一个“已收盘”的交易日。
            # 跨午夜延迟执行的云端任务（--no-wait 且当前早于收盘就绪时间），以及周末/节假日延迟运行，
            # 均回退到 previous_trade_date(today)，避免误采尚未开盘的今日行情。
            # 本地 15:30 定时任务（no_wait=False）在交易日收盘前仍以今日为目标并等待行情，保持原行为。
            today_is_trade = bool(get_trade_dates(conn, today, today))
            if today > cal_max:
                calendar_error = f"交易日历尚未覆盖今日 {today}（本地日历截至 {cal_max}），无法确认是否交易日"
                target_date = today
            elif today < cal_min:
                calendar_error = f"今日 {today} 早于本地交易日历起点 {cal_min}"
                target_date = today
            elif today_is_trade and (not no_wait or start_dt >= cutoff_dt):
                target_date = today
                target_resolution = "today_after_cutoff" if start_dt >= cutoff_dt else "today_wait_mode"
            else:
                prev = previous_trade_date(conn, today)
                if prev is None:
                    calendar_error = f"无法确定 {today} 之前最近一个已收盘交易日（本地交易日历起点 {cal_min}）"
                    target_date = today
                    target_resolution = "previous_trade_date_missing"
                else:
                    target_date = prev
                    target_resolution = ("delayed_before_cutoff" if today_is_trade
                                         else "non_trading_day_latest_closed")
        target_date_for_job = target_date
        job_details["calendar"] = {
            "checked_at": started_at, "today": today, "target_date": target_date,
            "calendar_min": cal_min, "calendar_max": cal_max,
            "today_is_trade_day": today_is_trade, "resolution": target_resolution,
            "cutoff_at": _iso(cutoff_dt), "no_wait": bool(no_wait),
            "refresh": calendar_info, "is_trading_day": (not holiday and calendar_error is None),
        }

        # ---------------- 交易日历校验失败 ----------------
        if calendar_error is not None:
            job_id = create_job_run(conn, job_type, target_date, started_at,
                                    message=f"交易日历校验失败：{calendar_error}", stage="wait_market")
            update_job_run(conn, job_id, details=job_details)
            step_id = _start_step("wait_market", "交易日历校验失败")
            _finish_step(step_id, "failed", calendar_error, {"error": calendar_error})
            update_job_run(conn, job_id, status="failed", stage="wait_market", formal_ready=0,
                           message=f"交易日历校验失败：{calendar_error}", error=calendar_error,
                           finished_at=_iso(now_fn()))
            return {"job_id": job_id, "status": "failed", "skipped": False, "trade_date": target_date,
                    "formal_ready": False, "message": f"交易日历校验失败：{calendar_error}", "error": calendar_error,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}

        # ---------------- 节假日跳过 ----------------
        if holiday:
            existing_holiday = find_latest_holiday_job(conn, target_date, job_type)
            if existing_holiday and not force:
                return {
                    "job_id": existing_holiday["id"], "status": "skipped", "skipped": True,
                    "trade_date": target_date, "formal_ready": False,
                    "message": f"重复执行保护：{target_date} 已记录非交易日跳过（job #{existing_holiday['id']}）",
                    "existing_job": existing_holiday,
                }
            job_id = create_job_run(conn, job_type, target_date, started_at, message=holiday_reason, stage="wait_market")
            update_job_run(conn, job_id, details=job_details)
            step_id = _start_step("wait_market", holiday_reason)
            _finish_step(step_id, "skipped", holiday_reason, {"holiday": True})
            update_job_run(conn, job_id, status="holiday", stage="wait_market", formal_ready=0,
                           message=holiday_reason, error=None, finished_at=_iso(now_fn()))
            return {"job_id": job_id, "status": "holiday", "skipped": True, "trade_date": target_date,
                    "formal_ready": False, "message": holiday_reason,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}

        # ---------------- 重复执行保护 ----------------
        if not force:
            existing_success = find_completed_job(conn, target_date, job_type)
            if existing_success:
                return {
                    "job_id": existing_success["id"], "status": "skipped", "skipped": True,
                    "trade_date": target_date, "formal_ready": True, "run_id": existing_success.get("run_id"),
                    "selected_count": existing_success.get("selected_count"),
                    "message": (f"重复执行保护：{target_date} 已完成正式每日任务（job #{existing_success['id']}，"
                                f"运行 {existing_success.get('run_id') or '—'}），本次跳过，不重复写入。"),
                    "existing_job": existing_success,
                }

        stale_count = mark_stale_running_jobs(conn, job_type, finished_at=started_at)
        if stale_count:
            job_details["stale_running_marked_failed"] = stale_count
        job_id = create_job_run(conn, job_type, target_date, started_at,
                                message=f"每日自动任务启动（{target_date}）", stage="wait_market")
        _persist_details(protections={
            "calendar_validated": True, "data_complete_gate": True, "missing_not_satisfied": True,
            "duplicate_protection": True, "retry_max_attempts": attempt_limit,
            "retry_delay_seconds": retry_delay, "keep_last_success": True,
            "min_target_date_coverage": settings.min_target_date_coverage,
        })

        # ---------------- 阶段 1：等待当日行情更新（动态） ----------------
        step_wait = _start_step("wait_market", "等待当日行情数据更新...")
        wait_polls: list[dict[str, Any]] = []
        wait_status = "skipped"
        wait_message = ""
        if no_wait:
            wait_message = "已按 --no-wait 跳过等待，直接进入采集与完整性校验"
        elif start_dt >= cutoff_dt:
            wait_message = (f"当前时间 {start_dt.strftime('%H:%M')} 已过数据就绪时间 "
                            f"{settings.data_cutoff.strftime('%H:%M')}，直接进入采集与完整性校验")
            wait_status = "success"
        else:
            deadline = start_dt + timedelta(seconds=max_wait)
            probe_fn = readiness_fn or check_market_data_readiness
            poll_no = 0
            while True:
                poll_no += 1
                now_dt = now_fn()
                try:
                    info = dict(probe_fn(settings, target_date) or {})
                except Exception as exc:  # noqa: BLE001
                    info = {"ready": False, "status": "unavailable", "error": f"{type(exc).__name__}: {exc}"}
                wait_polls.append({
                    "poll": poll_no, "checked_at": _iso(now_dt), "ready": bool(info.get("ready")),
                    "status": info.get("status"), "provider": info.get("provider"),
                    "sample_code": info.get("sample_code"),
                    "error": info.get("error") or next((d.get("error") for d in (info.get("details") or [])
                                                        if isinstance(d, dict) and d.get("error")), None),
                })
                if len(wait_polls) > 50:
                    wait_polls = wait_polls[-50:]
                if info.get("ready"):
                    wait_status = "success"
                    wait_message = (f"行情数据已更新（数据源 {info.get('provider')}，抽样 {info.get('sample_code')}，"
                                    f"第 {poll_no} 次检查）")
                    break
                if now_dt >= deadline:
                    wait_status = "timeout"
                    wait_message = (f"等待当日行情数据更新超时（已检查 {poll_no} 次，"
                                    f"最近状态 {info.get('status')}）；将继续尝试采集并由完整性门禁校验")
                    break
                if now_dt >= cutoff_dt and info.get("status") == "unavailable":
                    wait_status = "timeout"
                    wait_message = (f"已过数据就绪时间且数据源抽样暂不可用（{info.get('error') or 'unavailable'}），"
                                    "提前进入采集重试")
                    break
                if poll_seconds <= 0:
                    # 防止零间隔死循环：至少等待一个轮次后由 deadline 结束
                    sleep_fn(1.0)
                else:
                    sleep_fn(poll_seconds)
                now_dt = now_fn()
                if now_dt < start_dt:  # 防御异常时钟
                    break
                if poll_no >= 1000:
                    wait_status = "timeout"
                    wait_message = "等待轮询次数达到上限，进入采集重试"
                    break
        wait_info = {"status": wait_status, "message": wait_message, "polls": wait_polls,
                     "no_wait": bool(no_wait), "started_at": _iso(start_dt), "checked_at": _iso(now_fn())}
        _finish_step(step_wait, wait_status, wait_message, wait_info)
        job_details["wait"] = wait_info
        _persist_details()

        # ---------------- 阶段 2：采集（获取全市场行情 + 基本信息）+ 自动重试 ----------------
        step_fetch = _start_step("fetch_market", f"开始采集 {target_date} 行情（最多 {attempt_limit} 次尝试）...")
        attempt_logs: list[dict[str, Any]] = []
        pipeline_events: list[dict[str, Any]] = []

        def _progress_cb(stage: str, message: str = "", processed: int = 0, total: int = 0,
                         progress: float | None = None) -> None:
            item = {"stage": stage, "message": message, "processed": int(processed or 0),
                    "total": int(total or 0), "progress": progress, "at": _iso(now_fn())}
            if not pipeline_events or pipeline_events[-1].get("stage") != stage:
                pipeline_events.append(item)
                try:
                    update_job_run(conn, job_id, message=f"{stage}: {message}"[:500])
                except Exception:  # noqa: BLE001
                    pass
            if progress_callback is not None:
                try:
                    progress_callback(**item)
                except Exception:  # noqa: BLE001
                    pass

        qualified: dict[str, Any] | None = None
        last_failure_reason = ""
        last_result: dict[str, Any] | None = None
        for attempt in range(1, attempt_limit + 1):
            update_job_run(conn, job_id, attempts=attempt, stage="fetch_market",
                           message=f"采集尝试 {attempt}/{attempt_limit}（{target_date}）...")
            attempt_started = _iso(now_fn())
            result: dict[str, Any] | None = None
            exc_text: str | None = None
            try:
                result = collect_fn(
                    settings, requested_date=target_date,
                    force=(force if attempt == 1 else True),
                    progress_callback=_progress_cb,
                )
            except Exception as exc:  # noqa: BLE001
                exc_text = f"{type(exc).__name__}: {exc}"
                result = None
            last_result = result
            run_id = None
            run_row: dict[str, Any] = {}
            status = "exception"
            data_ready = False
            coverage: float | None = None
            reason = ""
            full_run = False
            if result is not None:
                status = str(result.get("status") or "unknown")
                run_id = result.get("run_id")
                run_row = _as_dict(result.get("run"))
                if not run_row and run_id:
                    try:
                        from database.repository import get_run
                        run_row = _as_dict(get_run(conn, run_id))
                    except Exception:  # noqa: BLE001
                        run_row = {}
                quality = result.get("quality") or {}
                data_ready = bool(result.get("data_ready"))
                if "data_ready" in run_row and run_row.get("data_ready") is not None:
                    data_ready = data_ready and bool(run_row.get("data_ready"))
                coverage_raw = quality.get("target_date_coverage") if isinstance(quality, dict) else None
                if coverage_raw is None:
                    coverage_raw = run_row.get("target_date_coverage")
                coverage = safe_float(coverage_raw)
                full_run = bool(run_row.get("is_full_run")) if run_row else (status == "success")
                threshold = settings.min_target_date_coverage
                reported_dates = [d for d in (result.get("trade_date"), run_row.get("trade_date")) if d]
                same_day = bool(reported_dates) and all(d == target_date for d in reported_dates)
                qualified_ok = (
                    status in ("success", "skipped") and data_ready and full_run and same_day
                    and coverage is not None and coverage >= threshold
                )
                if qualified_ok:
                    qualified = {
                        "run_id": run_id, "status": status, "data_ready": True,
                        "coverage": coverage, "run": run_row, "result": result,
                    }
                    reason = ""
                else:
                    reason = str(result.get("error") or result.get("message") or "").strip()
                    if not same_day and status in ("success", "skipped"):
                        reason = f"采集日期不符：目标 {target_date}，结果 {reported_dates or '未知'}"
                    if not reason:
                        if status == "skipped":
                            reason = f"已有运行不满足正式条件：data_ready={data_ready}, coverage={coverage}"
                        elif coverage is not None and coverage < threshold:
                            reason = (f"目标交易日行情未更新完成：覆盖率 {coverage:.2%} 低于阈值 "
                                      f"{threshold:.0%}（data_ready={data_ready}, status={status}）")
                        else:
                            reason = f"采集未达到正式结果条件（status={status}, data_ready={data_ready}, full_run={full_run}）"
            else:
                reason = exc_text or "采集函数未返回结果"
            attempt_finished = _iso(now_fn())
            log = {
                "attempt": attempt, "started_at": attempt_started, "finished_at": attempt_finished,
                "status": status, "run_id": run_id, "data_ready": data_ready, "coverage": coverage,
                "full_run": full_run, "error": reason or None,
                "qualified": bool(qualified is not None and status in ("success", "skipped") and data_ready),
            }
            attempt_logs.append(log)
            _persist_details(attempts=attempt_logs, collection_pipeline_stages=pipeline_events)
            if qualified is not None:
                break
            last_failure_reason = reason
            logger.warning("每日任务采集第 %s/%s 次未通过：%s", attempt, attempt_limit, reason)
            if attempt < attempt_limit:
                update_job_run(conn, job_id, message=f"采集未通过（{reason[:180]}），{retry_delay:g}s 后重试 "
                                                    f"{attempt + 1}/{attempt_limit}...")
                sleep_fn(retry_delay)

        if qualified is None:
            # 采集重试后仍未满足正式条件：不生成正式筛选结果，保留最近成功数据状态
            err_msg = last_failure_reason or "采集失败/行情未更新完成，未生成正式筛选结果"
            _finish_step(step_fetch, "failed", f"采集未通过（尝试 {len(attempt_logs)} 次）：{err_msg}",
                         {"attempts": attempt_logs, "pipeline_stages": pipeline_events})
            step_val = _start_step("validate_market", "行情完整性门禁：未通过")
            _finish_step(step_val, "failed",
                         f"当日行情未更新完成/数据不完整，按保护机制不生成正式筛选结果：{err_msg}",
                         {"gate_passed": False, "reason": err_msg})
            last = attempt_logs[-1] if attempt_logs else {}
            withheld_status = "withheld" if (last_result is not None and last_result.get("status") in ("failed", "partial", "skipped")) else "failed"
            if last_result is not None and last_result.get("status") == "failed":
                withheld_status = "withheld"
            job_details["failure"] = {"reason": err_msg, "attempts": attempt_logs}
            job_details["screen_summary"] = None
            update_job_run(
                conn, job_id, status=withheld_status, stage="validate_market", formal_ready=0,
                data_ready=0, coverage=(last.get("coverage") if last else None),
                run_id=(last.get("run_id") if last else None),
                message=(f"每日自动更新未生成正式结果：{err_msg}；保留最近一次成功的数据状态"
                         if withheld_status == "withheld" else f"每日自动更新失败：{err_msg}；保留最近一次成功的数据状态"),
                error=err_msg, finished_at=_iso(now_fn()), details=job_details,
            )
            diag_path = _write_failure_diagnostics(settings, target_date, job_id, {
                "job_id": job_id, "trade_date": target_date, "status": withheld_status, "error": err_msg,
                "attempts": attempt_logs, "wait": wait_info, "calendar": job_details.get("calendar"),
                "protections": job_details.get("protections"), "generated_at": now_iso(),
            })
            job_details["failure_report"] = diag_path
            html_info = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
            final_fields: dict[str, Any] = {"details": job_details}
            if html_info:
                final_fields.update(html_path=html_info["path"], html_bytes=html_info["bytes"])
            update_job_run(conn, job_id, **final_fields)
            return {
                "job_id": job_id, "status": withheld_status, "skipped": False,
                "trade_date": target_date, "formal_ready": False, "attempts": len(attempt_logs),
                "error": err_msg, "message": f"未生成正式筛选结果：{err_msg}（已保留最近一次成功的数据状态）",
                "failure_report": diag_path, "html": html_info,
                "steps": (get_job(conn, job_id) or {}).get("steps", []),
            }

        # ---------------- 采集通过：正式结果门禁 & 筛选 ----------------
        run_id = qualified["run_id"]
        coverage = float(qualified["coverage"] or 0.0)
        _finish_step(step_fetch, "success",
                     f"采集完成：run_id={run_id}，状态 {qualified['status']}，目标日覆盖率 {coverage:.2%}"
                     f"（尝试 {len(attempt_logs)} 次）",
                     {"attempts": attempt_logs, "pipeline_stages": pipeline_events, "run_id": run_id})
        update_job_run(conn, job_id, run_id=run_id, data_ready=1, coverage=coverage, stage="validate_market",
                       message=f"行情完整性校验通过（覆盖率 {coverage:.2%}），开始正式筛选...")

        # 重新确认门禁（双重保护；缺失数据股票在 as-of 数据条件中不满足）
        step_gate = _start_step("validate_market", "校验目标日覆盖率/数据就绪/正式运行标记...")
        from database.repository import get_run as _get_run
        run_now = _as_dict(_get_run(conn, run_id)) if run_id else {}
        threshold = settings.min_target_date_coverage
        gate_ok = (
            bool(run_now.get("data_ready")) and bool(run_now.get("is_full_run"))
            and run_now.get("status") in ("success", "skipped", None)
            and coverage >= threshold
        )
        if not gate_ok:
            reason = (f"正式结果门禁未通过：data_ready={run_now.get('data_ready')}, "
                      f"coverage={coverage:.4f}/{threshold}, full_run={run_now.get('is_full_run')}")
            _finish_step(step_gate, "failed", reason, {"gate_passed": False, "coverage": coverage})
            update_job_run(conn, job_id, status="withheld", stage="validate_market", formal_ready=0,
                           message=f"未生成正式筛选结果：{reason}；保留最近一次成功的数据状态",
                           error=reason, finished_at=_iso(now_fn()), details=job_details)
            diag = _write_failure_diagnostics(settings, target_date, job_id, {
                "job_id": job_id, "trade_date": target_date, "status": "withheld", "error": reason,
                "attempts": attempt_logs, "generated_at": now_iso()})
            job_details["failure_report"] = diag
            html_info = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
            if html_info:
                update_job_run(conn, job_id, html_path=html_info["path"], html_bytes=html_info["bytes"], details=job_details)
            else:
                update_job_run(conn, job_id, details=job_details)
            return {"job_id": job_id, "status": "withheld", "skipped": False, "trade_date": target_date,
                    "formal_ready": False, "error": reason, "attempts": len(attempt_logs),
                    "message": f"未生成正式筛选结果：{reason}", "html": html_info,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}
        gate_details = {
            "gate_passed": True, "coverage": coverage, "threshold": threshold,
            "target_date_stocks": run_now.get("target_date_stocks"),
            "target_stocks": run_now.get("target_stocks"),
            "succeeded_stocks": run_now.get("succeeded_stocks"),
            "failed_stocks": run_now.get("failed_stocks"),
            "latest_market_date": (run_now.get("finished_at") and target_date) or target_date,
        }
        _finish_step(step_gate, "success",
                     f"门禁通过：覆盖率 {coverage:.2%} ≥ {threshold:.0%}，data_ready=1，正式全量运行",
                     gate_details)

        # ---------------- 阶段 2b：历史数据保留清理（约半年，防止数据库/网站内存无限扩大） ----------------
        retention_info: dict[str, Any] = {}
        try:
            from services.retention import prune_old_data
            retention_info = prune_old_data(settings, reference_date=target_date)
            job_details["retention"] = retention_info
            _persist_details(retention=retention_info)
            if retention_info.get("deleted_rows"):
                logger.info("每日任务历史数据清理：保留 %s 个交易日（截止 %s），删除 %s 行",
                            retention_info.get("keep_trading_days"), retention_info.get("cutoff_date"),
                            retention_info.get("deleted_rows"))
        except Exception as exc:  # noqa: BLE001 - 清理失败不影响每日结果
            retention_info = {"error": f"{type(exc).__name__}: {exc}"}
            job_details["retention"] = retention_info
            logger.warning("每日任务历史数据清理失败（不影响主流程）：%s", exc)

        # ---------------- 阶段 3：异常涨停筛选 ----------------
        step_screen = _start_step("screen", "加载研究数据并执行异常涨停筛选...")
        try:
            from services.research import ResearchData
            from database.preferences import effective_screen_defaults
            rd = ResearchData(settings, trade_date=target_date)
            if rd.trade_date != target_date:
                raise RuntimeError(f"正式筛选门禁：最新成功运行交易日 {rd.trade_date} 与目标交易日 {target_date} 不一致")
            params, params_source = effective_screen_defaults(conn)
            sc = rd.screen(target_date, params)
            screen_rows: list[dict[str, Any]] = []
            for ev in list(sc["selected"]) + list(sc["rejects"]):
                item = dict(ev)
                item["selected"] = bool(ev.get("eligible"))
                screen_rows.append(item)
            selected_count = len(sc["selected"])
            candidate_count = len(screen_rows)
            screen_summary = dict(sc["summary"])
            top_reasons = list(sc["top_reasons"])
            _finish_step(step_screen, "success",
                         f"筛选完成：候选 {candidate_count} 只（收盘涨停），入选 {selected_count} 只，"
                         f"评估异常 {screen_summary.get('evaluation_error_count', 0)} 只",
                         {"selected_count": selected_count, "candidate_count": candidate_count,
                          "params": params, "params_source": params_source,
                          "summary": screen_summary, "top_reasons": top_reasons})
            _persist_details(
                params=params, params_source=params_source, screen_summary=screen_summary,
                top_reasons=top_reasons, selected_count=selected_count, candidate_count=candidate_count,
                selected=[{"code": ev.get("code"), "name": ev.get("name"),
                           "close": (ev.get("metrics") or {}).get("close"),
                           "r30": (ev.get("metrics") or {}).get("r30"),
                           "avg_turnover": (ev.get("metrics") or {}).get("avg_turnover")}
                          for ev in sc["selected"]],
            )
            update_job_run(conn, job_id, selected_count=selected_count, candidate_count=candidate_count,
                           stage="save_results", message=f"筛选完成：入选 {selected_count} 只，保存正式筛选结果...")
        except Exception as exc:  # noqa: BLE001
            err = f"正式筛选失败：{type(exc).__name__}: {exc}"
            logger.exception("每日任务正式筛选失败")
            _finish_step(step_screen, "failed", err, {"error": err})
            job_details["failure"] = {"reason": err, "stage": "screen"}
            update_job_run(conn, job_id, status="failed", stage="screen", formal_ready=0,
                           message=f"{err}；保留最近一次成功的数据状态", error=err,
                           finished_at=_iso(now_fn()), details=job_details)
            diag = _write_failure_diagnostics(settings, target_date, job_id, {
                "job_id": job_id, "trade_date": target_date, "status": "failed", "error": err,
                "attempts": attempt_logs, "generated_at": now_iso()})
            job_details["failure_report"] = diag
            update_job_run(conn, job_id, details=job_details)
            html_info = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
            if html_info:
                update_job_run(conn, job_id, html_path=html_info["path"], html_bytes=html_info["bytes"], details=job_details)
            return {"job_id": job_id, "status": "failed", "skipped": False, "trade_date": target_date,
                    "formal_ready": False, "error": err, "message": err, "html": html_info,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}

        # ---------------- 阶段 4：保存筛选结果 ----------------
        step_save = _start_step("save_results", f"保存 {target_date} 正式筛选结果（{candidate_count} 行）...")
        try:
            saved_rows = save_formal_results(conn, target_date, screen_rows, created_at=_iso(now_fn()))
            _finish_step(step_save, "success", f"已保存正式筛选结果 {saved_rows} 行（入选 {selected_count} 只）",
                         {"saved_rows": saved_rows, "selected_count": selected_count})
            update_job_run(conn, job_id, stage="history_forward", message="筛选结果已保存，更新历史股票后续表现...")
        except Exception as exc:  # noqa: BLE001
            err = f"保存正式筛选结果失败：{type(exc).__name__}: {exc}"
            logger.exception("每日任务保存筛选结果失败")
            _finish_step(step_save, "failed", err, {"error": err})
            job_details["failure"] = {"reason": err, "stage": "save_results"}
            update_job_run(conn, job_id, status="failed", stage="save_results", formal_ready=0,
                           message=f"{err}；保留最近一次成功的数据状态", error=err,
                           finished_at=_iso(now_fn()), details=job_details)
            diag = _write_failure_diagnostics(settings, target_date, job_id, {
                "job_id": job_id, "trade_date": target_date, "status": "failed", "error": err,
                "generated_at": now_iso()})
            job_details["failure_report"] = diag
            update_job_run(conn, job_id, details=job_details)
            html_info = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
            return {"job_id": job_id, "status": "failed", "skipped": False, "trade_date": target_date,
                    "formal_ready": False, "error": err, "message": err, "html": html_info,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}

        # ---------------- 阶段 4b：游资行为与趋势拐点模型每日信号收集 ----------------
        step_hot_model = _start_step("hot_behavior", f"执行游资行为与趋势拐点模型筛选（{target_date}）并收集信号...")
        hot_model_summary: dict[str, Any] = {}
        try:
            from services.hot_behavior import run_hot_behavior_for_date
            hm_res = run_hot_behavior_for_date(settings, target_date, collect_new=True)
            mkt = hm_res.get("market") or {}
            hot_model_summary = {
                "trade_date": target_date, "model_version": hm_res.get("model_version"),
                "market_stage": mkt.get("stage"), "market_sentiment": mkt.get("sentiment_score"),
                "universe_count": hm_res.get("universe_count"),
                "launch_count": hm_res.get("launch_count"),
                "risk_count": hm_res.get("risk_count"),
                "signal_count": hm_res.get("signal_count"),
                "signals": [{k: s.get(k) for k in ("code", "name", "close", "pct", "start_score",
                                                     "top_risk_score", "hot_money_score", "signal_label",
                                                     "stage", "confidence")}
                            for s in (hm_res.get("signals") or [])[:30]],
            }
            try:
                from services.first_board import run_first_board_for_date
                fb_res = run_first_board_for_date(settings, target_date)
                hot_model_summary["first_board"] = {
                    "first_board_count": fb_res.get("first_board_count", 0),
                    "strong_count": fb_res.get("strong_count", 0),
                    "avg_score": fb_res.get("avg_score"),
                }
            except Exception as fb_exc:  # noqa: BLE001 - 首板因子失败不影响双模型结果
                hot_model_summary["first_board"] = {"error": f"{type(fb_exc).__name__}: {fb_exc}"}
                logger.warning("每日任务首板因子筛选失败（不影响双模型结果）：%s", fb_exc)
            _finish_step(step_hot_model, "success",
                         f"游资行为模型完成：市场阶段 {mkt.get('stage', '—')}（情绪 {mkt.get('sentiment_score', '—')}），"
                         f"启动候选 {hm_res.get('launch_count', 0)} 只，顶部风险池 {hm_res.get('risk_count', 0)} 只",
                         hot_model_summary)
            _persist_details(hot_behavior=hot_model_summary)
        except Exception as exc:  # noqa: BLE001 - 模型失败不影响主系统正式结果
            hm_err = f"游资行为与拐点模型筛选失败（不影响正式筛选结果）：{type(exc).__name__}: {exc}"
            logger.exception("每日任务游资行为与拐点模型筛选失败")
            _finish_step(step_hot_model, "failed", hm_err, {"error": hm_err})
            hot_model_summary = {"trade_date": target_date, "error": hm_err}
            _persist_details(hot_behavior=hot_model_summary)
        update_job_run(conn, job_id, stage="history_forward", message="游资行为模型已收集，更新历史股票后续表现...")

        # ---------------- 阶段 5：更新历史股票后续表现 ----------------
        step_hist = _start_step("history_forward", "计算并保存历史信号后续 5/10/20 日表现...")
        try:
            hist = rd.history(params)
            saved_hist = save_history_signals(conn, target_date, hist["signals"], generated_at=_iso(now_fn()))
            history_summary = {
                "signal_count": hist["signal_count"], "signal_date_count": hist["signal_date_count"],
                "eligible_dates": hist["eligible_dates"], "tradable_count": hist["tradable_count"],
                "a_stats": {k: hist["a_stats"].get(k) for k in ("r5", "r10", "r20")},
                "b_stats": {k: hist["b_stats"].get(k) for k in ("b5", "b10", "b20")},
                "blocked": hist.get("blocked"), "entry_status_counts": hist.get("entry_status_counts"),
                "forward_error_count": hist.get("forward_error_count", 0),
            }
            _finish_step(step_hist, "success",
                         f"历史信号 {hist['signal_count']} 个/覆盖 {hist['signal_date_count']} 日，"
                         f"已保存后续表现快照 {saved_hist} 行，可交易 {hist['tradable_count']} 个",
                         history_summary)
            _persist_details(history_summary=history_summary, history_saved_rows=saved_hist)
            update_job_run(conn, job_id, stage="report", message="历史后续表现已更新，生成统计报告...")

            # ---------------- 阶段 6：生成统计报告 ----------------
            step_report = _start_step("report", "生成每日统计报告（Markdown + JSON）...")
            report_payload = {
                "job_id": job_id, "trade_date": target_date, "generated_at": _iso(now_fn()),
                "status": "success", "run_id": run_id, "coverage": coverage, "data_ready": True,
                "formal_ready": True, "params": params, "params_source": params_source,
                "screen_summary": screen_summary, "top_reasons": top_reasons,
                "selected_count": selected_count, "candidate_count": candidate_count,
                "selected": job_details.get("selected"), "history_summary": history_summary,
                "hot_behavior": hot_model_summary, "hot_model": hot_model_summary,
                "retention": retention_info,
                "steps": (get_job(conn, job_id, include_steps=True) or {}).get("steps", []),
            }
            report_files = _write_daily_report(settings, target_date, report_payload)
            _finish_step(step_report, "success", f"统计报告已生成：{report_files['markdown']}",
                         {"report": report_files})
            _persist_details(report=report_files)
            update_job_run(conn, job_id, stage="update_site", message="统计报告已生成，更新网站数据（单文件 HTML）...")
        except Exception as exc:  # noqa: BLE001
            err = f"历史后续表现/统计报告阶段失败：{type(exc).__name__}: {exc}"
            logger.exception("每日任务历史表现或报告阶段失败")
            stage_failed = "history_forward" if current_stage == "history_forward" else "report"
            _finish_step(current_step_id if current_stage in ("history_forward", "report") else None,
                         "failed", err, {"error": err})
            job_details["failure"] = {"reason": err, "stage": stage_failed}
            update_job_run(conn, job_id, status="failed", stage=stage_failed, formal_ready=1,
                           message=f"{err}；保留正式筛选结果，旧 HTML 数据状态不变", error=err,
                           finished_at=_iso(now_fn()), details=job_details)
            diag = _write_failure_diagnostics(settings, target_date, job_id, {
                "job_id": job_id, "trade_date": target_date, "status": "failed", "error": err,
                "generated_at": now_iso()})
            job_details["failure_report"] = diag
            update_job_run(conn, job_id, details=job_details)
            html_info = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
            return {"job_id": job_id, "status": "failed", "skipped": False, "trade_date": target_date,
                    "formal_ready": True, "error": err, "message": err, "html": html_info,
                    "steps": (get_job(conn, job_id) or {}).get("steps", [])}

        # ---------------- 阶段 7：更新网站数据（单文件 HTML） ----------------
        step_site = _start_step("update_site", "更新单文件 HTML（原子写入，保留旧版本直到成功）...")
        job_details["update_site"] = {"html_path": str(html_out), "no_html": bool(no_html)}
        if no_html:
            _finish_step(step_site, "skipped", "已按 --no-html 跳过更新网站数据", {"no_html": True})
            final_msg = (f"每日自动更新完成（{target_date}）：候选 {candidate_count} 只，入选 {selected_count} 只；"
                         "已跳过 HTML 更新")
            job_details.pop("failure", None)
            update_job_run(conn, job_id, status="success", stage="update_site", formal_ready=1,
                           data_ready=1, coverage=coverage, run_id=run_id,
                           selected_count=selected_count, candidate_count=candidate_count,
                           message=final_msg, error=None, finished_at=_iso(now_fn()),
                           html_path=None, html_bytes=None, details=job_details)
            return {
                "job_id": job_id, "status": "success", "skipped": False, "trade_date": target_date,
                "formal_ready": True, "run_id": run_id, "attempts": len(attempt_logs),
                "coverage": coverage, "selected_count": selected_count, "candidate_count": candidate_count,
                "message": final_msg, "error": None, "html": None,
                "steps": (get_job(conn, job_id) or {}).get("steps", []),
            }

        # 先落定 success 状态（HTML 内嵌快照需展示成功状态与完整步骤），再原子生成 HTML
        final_msg = (f"每日自动更新完成（{target_date}）：候选 {candidate_count} 只，入选 {selected_count} 只，"
                     f"覆盖率 {coverage:.2%}，尝试 {len(attempt_logs)} 次")
        job_details.pop("failure", None)
        # update_site 步骤先标记成功（含目标路径），HTML 生成后补充字节数
        finish_step(conn, step_site, "success", f"正在写入单文件 HTML：{html_out}",
                    {"html_path": str(html_out)}, finished_at=_iso(now_fn()))
        job_details["update_site"] = {"html_path": str(html_out), "bytes": None}
        update_job_run(conn, job_id, status="success", stage="update_site", formal_ready=1,
                       data_ready=1, coverage=coverage, run_id=run_id,
                       selected_count=selected_count, candidate_count=candidate_count,
                       message=final_msg, error=None, finished_at=_iso(now_fn()),
                       html_path=str(html_out), html_bytes=None, details=job_details)
        try:
            from services.standalone import render_standalone_html
            html_info = render_standalone_html(rd, settings, output_path=html_out)
            _persist_details(update_site={"html_path": html_info["path"], "bytes": html_info["bytes"],
                                          "trade_date": html_info["trade_date"], "elapsed_seconds": html_info["elapsed_seconds"]})
            update_job_run(conn, job_id, html_path=html_info["path"], html_bytes=html_info["bytes"],
                           message=final_msg + f"；网站数据已更新（{html_info['bytes']:,} 字节）")
            # 更新步骤消息（不阻塞结果）
            try:
                row = conn.execute(
                    "SELECT id FROM daily_job_steps WHERE job_run_id = ? AND stage='update_site' ORDER BY id DESC LIMIT 1",
                    (job_id,)).fetchone()
                if row:
                    update_step(conn, row[0], message=f"单文件 HTML 已更新：{html_info['path']}（{html_info['bytes']:,} 字节）",
                                details={"html_path": html_info["path"], "bytes": html_info["bytes"]})
            except Exception:  # noqa: BLE001
                pass
            final_msg = final_msg + f"；网站数据已更新（{html_info['bytes']:,} 字节）"
            update_job_run(conn, job_id, message=final_msg)
        except Exception as exc:  # noqa: BLE001
            err = f"单文件 HTML 更新失败：{type(exc).__name__}: {exc}"
            logger.exception("每日任务更新网站数据失败")
            _persist_details(failure={"reason": err, "stage": "update_site"})
            try:
                row = conn.execute(
                    "SELECT id FROM daily_job_steps WHERE job_run_id = ? AND stage='update_site' ORDER BY id DESC LIMIT 1",
                    (job_id,)).fetchone()
                if row:
                    update_step(conn, row[0], status="failed", message=err, details={"error": err},
                                finished_at=_iso(now_fn()))
            except Exception:  # noqa: BLE001
                pass
            update_job_run(conn, job_id, status="failed", stage="update_site", formal_ready=1,
                           message=f"{err}；正式筛选结果已保存，保留旧 HTML 文件状态", error=err,
                           finished_at=_iso(now_fn()), details=job_details)
            html_info = None
            return {
                "job_id": job_id, "status": "failed", "skipped": False, "trade_date": target_date,
                "formal_ready": True, "run_id": run_id, "attempts": len(attempt_logs),
                "coverage": coverage, "selected_count": selected_count, "candidate_count": candidate_count,
                "error": err, "message": f"{err}；正式筛选结果已保存，保留旧 HTML 文件状态",
                "html": None, "steps": (get_job(conn, job_id) or {}).get("steps", []),
            }

        return {
            "job_id": job_id, "status": "success", "skipped": False, "trade_date": target_date,
            "formal_ready": True, "run_id": run_id, "attempts": len(attempt_logs),
            "coverage": coverage, "selected_count": selected_count, "candidate_count": candidate_count,
            "message": final_msg, "error": None,
            "html": {"path": html_info["path"], "bytes": html_info["bytes"],
                     "trade_date": html_info["trade_date"]},
            "steps": (get_job(conn, job_id) or {}).get("steps", []),
        }
    except Exception as exc:  # noqa: BLE001
        err = f"每日任务异常：{type(exc).__name__}: {exc}"
        logger.exception("每日自动更新任务异常")
        try:
            if job_id is not None:
                finish_step(conn, current_step_id, "failed", err, {"error": err}) if current_step_id else None
                job_details["failure"] = {"reason": err, "stage": current_stage}
                update_job_run(conn, job_id, status="failed", stage=current_stage, formal_ready=0,
                               message=f"{err}；保留最近一次成功的数据状态", error=err,
                               finished_at=_iso(now_fn()), details=job_details)
                diag = _write_failure_diagnostics(settings, target_date_for_job, job_id, {
                    "job_id": job_id, "trade_date": target_date_for_job, "status": "failed",
                    "error": err, "stage": current_stage, "generated_at": now_iso()})
                job_details["failure_report"] = diag
                update_job_run(conn, job_id, details=job_details)
                html_info0 = None if no_html else _refresh_html_preserving_last_success(settings, html_out, job_details)
                if html_info0:
                    update_job_run(conn, job_id, html_path=html_info0["path"], html_bytes=html_info0["bytes"],
                                   details=job_details)
                return {"job_id": job_id, "status": "failed", "skipped": False,
                        "trade_date": target_date_for_job, "formal_ready": False, "error": err,
                        "message": f"{err}；保留最近一次成功的数据状态", "html": html_info0,
                        "steps": (get_job(conn, job_id) or {}).get("steps", [])}
        except Exception:  # noqa: BLE001
            logger.exception("记录每日任务异常状态失败")
        return {"status": "failed", "skipped": False, "trade_date": target_date_for_job,
                "formal_ready": False, "error": err, "message": err}
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
        _release_daily_lock(lock_path)
