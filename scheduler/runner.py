# -*- coding: utf-8 -*-
"""定时任务：收盘后自动执行每日采集（纯标准库实现，无需 APScheduler）。"""
from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Any, Callable

from config import Settings
from services.pipeline import PipelineError, run_collection
from utils import now_shanghai


def next_run_datetime(now: datetime, run_time: str = "16:10") -> datetime:
    """计算下一次计划运行时间（上海时区）。"""
    try:
        hh, mm = run_time.strip().split(":", 1)
        hour, minute = int(hh), int(mm)
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"run_time 必须是 HH:MM 格式，当前：{run_time!r}") from exc
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"run_time 超出范围：{run_time!r}")
    candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if candidate <= now:
        candidate = candidate + timedelta(days=1)
    return candidate


def _maybe_rebuild_html(settings: Settings, job_fn: Callable[..., Any], result: Any) -> None:
    """默认采集任务完成后自动刷新单文件 HTML（自定义 job_fn 测试桩不触发）。"""
    if job_fn is not run_collection or not isinstance(result, dict):
        return
    if result.get("status") not in ("success", "skipped"):
        return
    if not result.get("skipped") and not result.get("data_ready"):
        return
    try:
        from services.standalone import build_standalone_from_settings
        info = build_standalone_from_settings(settings)
        print(f"[定时任务] 单文件 HTML 已同步更新：{info['path']}（内置交易日 {info['trade_date']}）", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[定时任务] 警告：单文件 HTML 更新失败：{exc}", flush=True)


def run_scheduled(
    settings: Settings,
    run_time: str = "16:10",
    once: bool = False,
    force: bool = False,
    requested_date: str | None = None,
    max_iterations: int | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[], datetime] = now_shanghai,
    job_fn: Callable[..., dict[str, Any]] = run_collection,
) -> dict[str, Any] | None:
    """每日定时采集循环。

    - once=True：立即执行一次采集并返回结果（便于测试/手动补跑）；
    - 否则循环等待到下一个 run_time，每日执行一次（非交易日由 resolve_target_trade_date 自动回退）。
    """
    if once:
        res = job_fn(settings, requested_date=requested_date, force=force)
        _maybe_rebuild_html(settings, job_fn, res)
        return res
    last_result: dict[str, Any] | None = None
    iterations = 0
    while max_iterations is None or iterations < max_iterations:
        now = now_fn()
        nxt = next_run_datetime(now, run_time)
        wait_seconds = max(0.0, (nxt - now).total_seconds())
        print(f"[定时任务] 下一次采集时间：{nxt.isoformat(timespec='seconds')}（等待 {wait_seconds:.0f}s）", flush=True)
        # 分段休眠，便于响应 Ctrl+C 与系统时间变化
        remaining = wait_seconds
        while remaining > 0:
            step = min(remaining, 30.0)
            sleep_fn(step)
            remaining -= step
        try:
            last_result = job_fn(settings, requested_date=requested_date, force=force)
            print(f"[定时任务] 执行完成：status={last_result.get('status')} trade_date={last_result.get('trade_date')}", flush=True)
            _maybe_rebuild_html(settings, job_fn, last_result)
        except Exception as exc:  # noqa: BLE001
            print(f"[定时任务] 执行失败：{type(exc).__name__}: {exc}", flush=True)
        iterations += 1
    return last_result
