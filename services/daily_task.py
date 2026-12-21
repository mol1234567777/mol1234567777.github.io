# -*- coding: utf-8 -*-
"""Windows 每日自动更新计划任务安装/卸载/查询（schtasks 封装，纯标准库）。"""
from __future__ import annotations

import os
import platform
import subprocess
from pathlib import Path
from typing import Any

DEFAULT_TASK_NAME = "AStockDailyUpdate"
DEFAULT_RUN_TIME = "15:30"
DEFAULT_DAYS = "MON,TUE,WED,THU,FRI"
RUNNER_BAT_NAME = "每日自动更新任务.bat"

RUNNER_BAT_CONTENT = """@echo off
chcp 65001 >nul
cd /d "%~dp0"
set "PY=python"
if exist ".venv\\Scripts\\python.exe" set "PY=.venv\\Scripts\\python.exe"
"%PY%" main.py daily %*
"""


def project_root() -> Path:
    return Path(__file__).resolve().parent.parent


def ensure_runner_bat(root: str | Path | None = None) -> Path:
    """确保项目根目录存在定时任务运行批处理（无交互 pause，避免计划任务挂起）。"""
    base = Path(root) if root else project_root()
    path = base / RUNNER_BAT_NAME
    content = RUNNER_BAT_CONTENT
    if not path.exists() or path.read_text(encoding="utf-8", errors="replace") != content:
        path.write_text(content, encoding="utf-8", newline="\r\n")
    return path


def build_create_command(task_name: str, runner_path: str | Path, run_time: str = DEFAULT_RUN_TIME,
                         days: str = DEFAULT_DAYS) -> list[str]:
    """构造 schtasks 创建命令（工作日指定时间运行本地每日自动更新批处理）。"""
    runner = str(Path(runner_path).resolve())
    return [
        "schtasks", "/Create", "/TN", str(task_name),
        "/TR", f'"{runner}"',
        "/SC", "WEEKLY", "/D", str(days), "/ST", str(run_time),
        "/RL", "LIMITED", "/F",
    ]


def build_delete_command(task_name: str) -> list[str]:
    return ["schtasks", "/Delete", "/TN", str(task_name), "/F"]


def build_query_command(task_name: str) -> list[str]:
    return ["schtasks", "/Query", "/TN", str(task_name), "/FO", "LIST"]


def _run(cmd: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="gbk", errors="replace", timeout=timeout)


def install_windows_task(
    task_name: str = DEFAULT_TASK_NAME,
    run_time: str = DEFAULT_RUN_TIME,
    days: str = DEFAULT_DAYS,
    root: str | Path | None = None,
) -> dict[str, Any]:
    if os.name != "nt" or platform.system().lower() != "windows":
        return {"ok": False, "error": "仅支持 Windows 任务计划程序；其他系统请使用 python main.py schedule 常驻循环或 cron 调用 python main.py daily"}
    try:
        runner = ensure_runner_bat(root)
        cmd = build_create_command(task_name, runner, run_time=run_time, days=days)
        proc = _run(cmd)
        ok = proc.returncode == 0
        return {
            "ok": ok, "task_name": task_name, "run_time": run_time, "days": days,
            "runner_bat": str(runner), "command": cmd,
            "message": (proc.stdout or proc.stderr or "").strip(),
            "error": None if ok else ((proc.stderr or proc.stdout or "").strip() or f"schtasks 返回码 {proc.returncode}"),
        }
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "task_name": task_name}


def remove_windows_task(task_name: str = DEFAULT_TASK_NAME) -> dict[str, Any]:
    if os.name != "nt" or platform.system().lower() != "windows":
        return {"ok": False, "error": "仅支持 Windows 任务计划程序"}
    try:
        cmd = build_delete_command(task_name)
        proc = _run(cmd)
        ok = proc.returncode == 0
        return {
            "ok": ok, "task_name": task_name, "command": cmd,
            "message": (proc.stdout or proc.stderr or "").strip(),
            "error": None if ok else ((proc.stderr or proc.stdout or "").strip() or f"schtasks 返回码 {proc.returncode}"),
        }
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}", "task_name": task_name}


def query_windows_task(task_name: str = DEFAULT_TASK_NAME) -> dict[str, Any]:
    if os.name != "nt" or platform.system().lower() != "windows":
        return {"ok": False, "installed": False, "error": "仅支持 Windows 任务计划程序", "task_name": task_name}
    try:
        cmd = build_query_command(task_name)
        proc = _run(cmd)
        installed = proc.returncode == 0
        return {
            "ok": installed, "installed": installed, "task_name": task_name, "command": cmd,
            "message": (proc.stdout or proc.stderr or "").strip(),
            "error": None if installed else ((proc.stderr or proc.stdout or "").strip() or f"schtasks 返回码 {proc.returncode}"),
        }
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "installed": False, "task_name": task_name, "error": f"{type(exc).__name__}: {exc}"}
