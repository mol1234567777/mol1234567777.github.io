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

logger = logging.getLogger("astock")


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

# ============================================================================
_REQUIRED_RUNTIME_MODULES = ("akshare", "pandas", "numpy", "requests")
_REEXEC_CHECK_CODE = (
    "import importlib.util as u, sys; "
    "sys.exit(0 if all(u.find_spec(m) for m in ('akshare','pandas','numpy','requests')) else 1)"
)


def _missing_runtime_modules() -> list[str]:
    missing: list[str] = []
    for mod in _REQUIRED_RUNTIME_MODULES:
        try:
            ok = importlib.util.find_spec(mod) is not None
        except Exception:  # noqa: BLE001
            ok = False
        if not ok:
            missing.append(mod)
    return missing


def _python_has_runtime(python_exe: Path) -> bool:
    try:
        proc = subprocess.run(
            [str(python_exe), "-c", _REEXEC_CHECK_CODE],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=25, check=False,
        )
        return proc.returncode == 0
    except Exception:  # noqa: BLE001
        return False


def _candidate_venv_pythons(settings: Settings) -> list[Path]:
    candidates: list[Path] = []
    env_py = os.getenv("ASLIMIT_PYTHON")
    if env_py:
        candidates.append(Path(env_py).expanduser())
    roots = [Path.cwd(), settings.data_dir.parent, settings.data_dir, BASE_DIR]
    for root in roots:
        for venv_name in (".venv", "venv"):
            candidates.append(root / venv_name / "Scripts" / "python.exe")
            candidates.append(root / venv_name / "bin" / "python")
    try:
        current = Path(os.path.abspath(sys.executable))
    except Exception:  # noqa: BLE001
        current = None
    result: list[Path] = []
    seen: set[Path] = set()
    for cand in candidates:
        try:
            if not cand.exists() or not cand.is_file():
                continue
            resolved = Path(os.path.abspath(cand))
            if resolved in seen or (current is not None and resolved == current):
                continue
            seen.add(resolved)
            result.append(resolved)
        except Exception:  # noqa: BLE001
            continue
    return result


def _missing_deps_message(missing: Sequence[str], settings: Settings) -> str:
    return (
        "缺少运行依赖：" + ", ".join(missing) + "\n"
        "请任选一种方式解决：\n"
        "  1) 使用项目虚拟环境（若存在）：.venv\\Scripts\\python.exe main.py collect ...\n"
        "  2) 手动安装：python -m pip install -U akshare pandas numpy requests baostock tzdata\n"
        "  3) 允许联网自动安装（默认行为，需 pip 可用）：重新运行并确保未设置 ASLIMIT_NO_AUTO_INSTALL\n"
        f"说明：也可通过环境变量 ASLIMIT_PYTHON 指定已安装依赖的 Python 解释器。当前数据目录：{settings.data_dir}"
    )


def ensure_runtime(settings: Settings) -> None:
    """collect / probe 前检查第三方依赖；缺失时自动切换可用虚拟环境或安装到 data/.deps。"""
    missing = _missing_runtime_modules()
    if not missing:
        return
    # 1) 优先复用已安装依赖的虚拟环境（不重复下载，秒级切换）
    if not os.getenv("ASLIMIT_REEXEC"):
        for py in _candidate_venv_pythons(settings):
            if not _python_has_runtime(py):
                continue
            print(f"[环境] 当前 Python 缺少依赖（{', '.join(missing)}），自动切换到已有环境：{py}", flush=True)
            env = os.environ.copy()
            env["ASLIMIT_REEXEC"] = "1"
            entry = Path(sys.argv[0]).resolve()
            cmd = [str(py), str(entry), *sys.argv[1:]]
            if os.name == "nt":
                raise SystemExit(subprocess.call(cmd, env=env))
            os.execve(str(py), cmd, env)
    # 2) 已安装到 data/.deps 的依赖直接加载
    deps_dir = settings.data_dir / ".deps"
    if deps_dir.is_dir():
        if str(deps_dir) not in sys.path:
            sys.path.insert(0, str(deps_dir))
        importlib.invalidate_caches()
        missing = _missing_runtime_modules()
        if not missing:
            return
    # 3) 自动安装到 data/.deps（不污染系统 Python；只执行一次）
    if os.getenv("ASLIMIT_NO_AUTO_INSTALL") or importlib.util.find_spec("pip") is None:
        raise SystemExit(_missing_deps_message(missing, settings))
    print(f"[环境] 缺少运行依赖（{', '.join(missing)}），正在自动安装到 {deps_dir}（首次约 1~3 分钟，仅执行一次）...", flush=True)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    install_cmd = [
        sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "--quiet",
        "--upgrade", "--target", str(deps_dir),
        "akshare>=1.16.0", "pandas>=2.0.0", "numpy>=1.24.0", "requests>=2.31.0",
        "baostock>=0.8.9", "tzdata>=2024.1",
    ]
    rc = subprocess.call(install_cmd)
    if rc == 0 and deps_dir.is_dir():
        if str(deps_dir) not in sys.path:
            sys.path.insert(0, str(deps_dir))
        importlib.invalidate_caches()
        missing = _missing_runtime_modules()
    if missing:
        raise SystemExit("自动安装依赖失败（pip 返回码 %s）。\n%s" % (rc, _missing_deps_message(missing, settings)))
    print("[环境] 依赖安装完成，继续执行。")

