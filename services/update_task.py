# -*- coding: utf-8 -*-
"""V1.2 网站“手动更新数据”后台任务管理（单进程单任务，避免重复启动相同采集）。"""
from __future__ import annotations

import copy
import threading
import time
from typing import Any, Callable

from config import Settings
from utils import now_iso


class UpdateTaskManager:
    def __init__(self, settings: Settings, reload_callback: Callable[[], Any] | None = None):
        self.settings = settings
        self.reload_callback = reload_callback
        self.lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self.state: dict[str, Any] = {
            "task_id": None, "status": "idle", "stage": "idle", "message": "尚未执行手动更新",
            "progress": 0.0, "processed": 0, "total": 0, "started_at": None, "finished_at": None,
            "trade_date": None, "run_id": None, "error": None, "result_status": None,
            "data_ready": None, "reloaded": False,
        }

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return copy.deepcopy(self.state)

    def is_running(self) -> bool:
        with self.lock:
            return self.state.get("status") == "running" or bool(self._thread and self._thread.is_alive())

    def start(
        self,
        requested_date: str | None = None,
        force: bool = False,
        job_fn: Callable[..., dict[str, Any]] | None = None,
        reload_fn: Callable[[], Any] | None = None,
    ) -> dict[str, Any]:
        """启动后台采集任务；若已有任务运行中则直接返回当前任务状态（避免重复启动）。"""
        with self.lock:
            if self.is_running():
                return {"started": False, "already_running": True, "task": copy.deepcopy(self.state)}
            if job_fn is None:
                from services.pipeline import run_collection as job_fn  # local import avoids cycle
            reload_cb = reload_fn if reload_fn is not None else self.reload_callback
            task_id = f"update-{time.strftime('%Y%m%d-%H%M%S')}"
            self.state = {
                "task_id": task_id, "status": "running", "stage": "starting",
                "message": "正在启动数据更新任务...", "progress": 0.0, "processed": 0, "total": 0,
                "started_at": now_iso(), "finished_at": None,
                "trade_date": requested_date, "run_id": None, "error": None,
                "result_status": None, "data_ready": None, "reloaded": False,
            }
            self._thread = threading.Thread(
                target=self._run, args=(requested_date, force, job_fn, reload_cb),
                daemon=True, name="astock-update-task",
            )
            self._thread.start()
            return {"started": True, "already_running": False, "task": copy.deepcopy(self.state)}

    def _set(self, **fields: Any) -> None:
        with self.lock:
            if self.state.get("status") != "running" and "status" not in fields:
                # 终态之后忽略延迟到达的进度回调（保留终态字段）
                return
            self.state.update(fields)

    def _progress(self, stage: str, message: str = "", processed: int = 0, total: int = 0,
                  progress: float | None = None) -> None:
        with self.lock:
            if self.state.get("status") != "running":
                return
            self.state["stage"] = stage
            self.state["message"] = message or stage
            self.state["processed"] = int(processed)
            self.state["total"] = int(total)
            if progress is not None:
                p = float(progress)
            elif total > 0:
                p = processed / total
            else:
                p = self.state.get("progress", 0.0)
            self.state["progress"] = round(max(0.0, min(1.0, p)), 4)

    def _run(self, requested_date: str | None, force: bool, job_fn: Callable[..., dict[str, Any]],
             reload_cb: Callable[[], Any] | None) -> None:
        try:
            result = job_fn(
                self.settings, requested_date=requested_date, force=force,
                progress_callback=self._progress,
            )
            result_status = result.get("status")
            self._set(run_id=result.get("run_id"), trade_date=result.get("trade_date") or requested_date,
                      result_status=result_status, data_ready=bool(result.get("data_ready")))
            if result_status == "skipped":
                self._set(status="skipped", stage="skipped", progress=1.0,
                          message=result.get("message") or "目标交易日已有完整成功运行，本次跳过采集",
                          finished_at=now_iso())
                return
            if result_status == "success" and result.get("data_ready"):
                self._set(stage="reload", message="采集完成，正在重新加载页面数据...", progress=0.99)
                if reload_cb is not None:
                    reload_cb()
                self._set(status="success", stage="done", progress=1.0,
                          message="数据更新完成，筛选结果已刷新", finished_at=now_iso(), reloaded=True)
            else:
                err = result.get("error") or f"采集未成功完成（status={result_status}）"
                self._set(status="failed", stage="failed", progress=1.0, error=str(err),
                          message=f"数据更新未完成：{err}", finished_at=now_iso())
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            self._set(status="failed", stage="failed", progress=1.0, error=err,
                      message=f"数据更新失败：{err}", finished_at=now_iso())

    def wait(self, timeout: float | None = None) -> None:
        th = self._thread
        if th is not None:
            th.join(timeout)
