# -*- coding: utf-8 -*-
"""每日自动更新（schema v5）数据仓储：任务记录、阶段步骤、正式筛选结果与历史后续表现快照。"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable, Mapping, Sequence

from config import (
    DAILY_SCHEDULE, DAILY_STATUS_LABELS, DAILY_STEP_LABELS, DAILY_STEP_STATUS_LABELS,
)
from utils import now_iso

JOB_COLUMNS = {
    "status", "stage", "attempts", "run_id", "data_ready", "coverage", "formal_ready",
    "selected_count", "candidate_count", "html_path", "html_bytes", "message", "error",
    "details_json", "started_at", "finished_at", "trade_date",
}


def _dumps(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, default=str)


def _loads(value: Any, default: Any = None) -> Any:
    if value is None or value == "":
        return default
    try:
        return json.loads(value)
    except Exception:  # noqa: BLE001
        return default


# ------------------------------------------------------------------ jobs / steps
def create_job_run(conn: sqlite3.Connection, job_type: str, trade_date: str, started_at: str,
                   message: str | None = None, stage: str = "wait_market") -> int:
    cur = conn.execute(
        "INSERT INTO daily_job_runs (job_type, trade_date, status, stage, started_at, message) "
        "VALUES (?, ?, 'running', ?, ?, ?)",
        (job_type, trade_date, stage, started_at, message),
    )
    conn.commit()
    return int(cur.lastrowid)


def update_job_run(conn: sqlite3.Connection, job_id: int, **fields: Any) -> None:
    sets: list[str] = []
    vals: list[Any] = []
    for key, value in fields.items():
        if key == "details":
            key = "details_json"
            value = _dumps(value)
        if key not in JOB_COLUMNS:
            raise ValueError(f"未知 daily_job_runs 字段：{key}")
        sets.append(f"{key} = ?")
        vals.append(value)
    if not sets:
        return
    vals.append(int(job_id))
    conn.execute(f"UPDATE daily_job_runs SET {', '.join(sets)} WHERE id = ?", vals)
    conn.commit()


def mark_stale_running_jobs(conn: sqlite3.Connection, job_type: str = "daily",
                            finished_at: str | None = None) -> int:
    """进程异常退出/断电后遗留的 running 记录自动标记失败（保留失败原因便于排查）。"""
    ts = finished_at or now_iso()
    cur = conn.execute(
        "UPDATE daily_job_runs SET status = 'failed', "
        "error = COALESCE(error, '上次每日任务异常中断（进程退出/断电）'), "
        "message = COALESCE(message, '上次每日任务异常中断，已自动标记失败'), "
        "finished_at = ? WHERE job_type = ? AND status = 'running'",
        (ts, job_type),
    )
    conn.commit()
    return cur.rowcount or 0


def start_step(conn: sqlite3.Connection, job_run_id: int, trade_date: str, stage: str,
               message: str | None = None, details: Any = None, started_at: str | None = None) -> int:
    ts = started_at or now_iso()
    cur = conn.execute(
        "INSERT INTO daily_job_steps (job_run_id, trade_date, stage, status, message, started_at, details_json) "
        "VALUES (?, ?, ?, 'running', ?, ?, ?)",
        (int(job_run_id), trade_date, stage, message, ts, _dumps(details)),
    )
    conn.commit()
    return int(cur.lastrowid)


def update_step(conn: sqlite3.Connection, step_id: int, **fields: Any) -> None:
    allowed = {"status", "message", "finished_at", "details_json"}
    sets, vals = [], []
    for key, value in fields.items():
        if key == "details":
            key = "details_json"
            value = _dumps(value)
        if key not in allowed:
            raise ValueError(f"未知 daily_job_steps 字段：{key}")
        sets.append(f"{key} = ?")
        vals.append(value)
    if not sets:
        return
    vals.append(int(step_id))
    conn.execute(f"UPDATE daily_job_steps SET {', '.join(sets)} WHERE id = ?", vals)
    conn.commit()


def finish_step(conn: sqlite3.Connection, step_id: int, status: str, message: str | None = None,
                details: Any = None, finished_at: str | None = None) -> None:
    update_step(conn, step_id, status=status, message=message, details=details,
                finished_at=finished_at or now_iso())


def add_step(conn: sqlite3.Connection, job_run_id: int, trade_date: str, stage: str, status: str,
             message: str | None = None, details: Any = None, started_at: str | None = None,
             finished_at: str | None = None) -> int:
    ts = started_at or now_iso()
    step_id = start_step(conn, job_run_id, trade_date, stage, message=message, details=details, started_at=ts)
    finish_step(conn, step_id, status, message=message, details=details, finished_at=finished_at or ts)
    return step_id


def _row_to_job(conn: sqlite3.Connection, row: sqlite3.Row, include_steps: bool = True) -> dict[str, Any]:
    job = dict(row)
    job["details"] = _loads(job.pop("details_json", None), {}) or {}
    if include_steps:
        steps = []
        for r in conn.execute(
            "SELECT * FROM daily_job_steps WHERE job_run_id = ? ORDER BY id", (job["id"],)
        ).fetchall():
            step = dict(r)
            step["details"] = _loads(step.pop("details_json", None), {}) or {}
            step["label"] = DAILY_STEP_LABELS.get(step["stage"], step["stage"])
            steps.append(step)
        job["steps"] = steps
    return job


def get_job(conn: sqlite3.Connection, job_id: int, include_steps: bool = True) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM daily_job_runs WHERE id = ?", (int(job_id),)).fetchone()
    return None if row is None else _row_to_job(conn, row, include_steps=include_steps)


def get_latest_job(conn: sqlite3.Connection, trade_date: str | None = None, job_type: str = "daily",
                   statuses: Sequence[str] | None = None, formal_only: bool = False,
                   include_steps: bool = True) -> dict[str, Any] | None:
    sql = "SELECT * FROM daily_job_runs WHERE job_type = ?"
    args: list[Any] = [job_type]
    if trade_date:
        sql += " AND trade_date = ?"
        args.append(trade_date)
    if statuses:
        sql += " AND status IN (" + ",".join("?" for _ in statuses) + ")"
        args.extend(statuses)
    if formal_only:
        sql += " AND formal_ready = 1"
    sql += " ORDER BY trade_date DESC, id DESC LIMIT 1" if formal_only else " ORDER BY id DESC LIMIT 1"
    row = conn.execute(sql, args).fetchone()
    return None if row is None else _row_to_job(conn, row, include_steps=include_steps)


def list_recent_jobs(conn: sqlite3.Connection, limit: int = 10, job_type: str = "daily") -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM daily_job_runs WHERE job_type = ? ORDER BY id DESC LIMIT ?", (job_type, int(limit))
    ).fetchall()
    return [_row_to_job(conn, r, include_steps=False) for r in rows]


def find_completed_job(conn: sqlite3.Connection, trade_date: str, job_type: str = "daily") -> dict[str, Any] | None:
    return get_latest_job(conn, trade_date=trade_date, job_type=job_type, statuses=("success",),
                          formal_only=True, include_steps=True)


def find_latest_holiday_job(conn: sqlite3.Connection, trade_date: str, job_type: str = "daily") -> dict[str, Any] | None:
    return get_latest_job(conn, trade_date=trade_date, job_type=job_type, statuses=("holiday",),
                          include_steps=False)


# ------------------------------------------------------------------ formal results / history signals
def save_formal_results(conn: sqlite3.Connection, trade_date: str, results: Iterable[Mapping[str, Any]],
                        created_at: str | None = None) -> int:
    """保存某交易日正式筛选结果（仅正式门禁通过后调用）；同交易日重跑时整体替换，幂等。"""
    ts = created_at or now_iso()
    rows = []
    for rank, ev in enumerate(results, start=1):
        m = ev.get("metrics") or {}
        conds = ev.get("conditions") or []
        fb_cond = next((c for c in conds if c.get("key") == "first_board"), None)
        if fb_cond is None:
            fb_text = ""
        elif fb_cond.get("unknown"):
            fb_text = "未知"
        else:
            fb_text = "是" if fb_cond.get("passed") else "否"
        rows.append((
            trade_date, str(ev.get("code") or ""), rank, 1 if ev.get("eligible") else 0,
            ev.get("name"), m.get("close"), m.get("pct_change"), m.get("r30"), m.get("avg_turnover"),
            fb_text, ev.get("fail_count"), _dumps(conds), _dumps(m), _dumps(ev), ts,
        ))
    with conn:
        conn.execute("DELETE FROM daily_screen_results WHERE trade_date = ?", (trade_date,))
        conn.executemany(
            "INSERT OR REPLACE INTO daily_screen_results (trade_date, stock_code, rank, selected, name, close, "
            "pct_change, r30, avg_turnover, first_board, fail_count, conditions_json, metrics_json, eval_json, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)


def load_formal_results(conn: sqlite3.Connection, trade_date: str) -> list[dict[str, Any]]:
    out = []
    for r in conn.execute(
        "SELECT * FROM daily_screen_results WHERE trade_date = ? ORDER BY rank, stock_code", (trade_date,)
    ).fetchall():
        item = dict(r)
        item["conditions"] = _loads(item.pop("conditions_json", None), []) or []
        item["metrics"] = _loads(item.pop("metrics_json", None), {}) or {}
        item["eval"] = _loads(item.pop("eval_json", None), {}) or {}
        out.append(item)
    return out


def save_history_signals(conn: sqlite3.Connection, as_of_date: str, signals: Iterable[Mapping[str, Any]],
                         generated_at: str | None = None) -> int:
    ts = generated_at or now_iso()
    rows = []
    for s in signals:
        rows.append((
            as_of_date, s.get("trade_date"), s.get("code"), s.get("name"), s.get("close"),
            s.get("r30"), s.get("avg_turnover"), s.get("r5"), s.get("r10"), s.get("r20"),
            _dumps(s.get("a_status") or {}), s.get("b5"), s.get("b10"), s.get("b20"),
            _dumps(s.get("b_status") or {}), s.get("entry_status"), s.get("max_gain"),
            s.get("max_drawdown"), ts,
        ))
    with conn:
        conn.execute("DELETE FROM daily_history_signals WHERE as_of_date = ?", (as_of_date,))
        conn.executemany(
            "INSERT OR REPLACE INTO daily_history_signals (as_of_date, signal_date, stock_code, name, close, "
            "r30, avg_turnover, r5, r10, r20, a_status_json, b5, b10, b20, b_status_json, entry_status, "
            "max_gain, max_drawdown, generated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows)
    return len(rows)


# ------------------------------------------------------------------ status snapshot for website / HTML
def _formal_summary(conn: sqlite3.Connection, job: dict[str, Any] | None) -> dict[str, Any] | None:
    if not job or job.get("status") != "success" or not job.get("formal_ready"):
        return None
    details = job.get("details") or {}
    td = job.get("trade_date")
    count_row = conn.execute(
        "SELECT COUNT(*) AS n, SUM(CASE WHEN selected = 1 THEN 1 ELSE 0 END) AS sel "
        "FROM daily_screen_results WHERE trade_date = ?", (td,)).fetchone()
    return {
        "trade_date": td,
        "job_id": job.get("id"),
        "saved_at": job.get("finished_at") or job.get("started_at"),
        "selected_count": int(job.get("selected_count") or 0),
        "candidate_count": int(job.get("candidate_count") or 0),
        "stored_rows": int(count_row["n"] or 0) if count_row else 0,
        "stored_selected": int(count_row["sel"] or 0) if count_row and count_row["sel"] is not None else 0,
        "params": details.get("params"),
        "params_source": details.get("params_source"),
        "summary": details.get("screen_summary"),
        "top_reasons": details.get("top_reasons"),
        "history": details.get("history_summary"),
    }


def get_daily_status(conn: sqlite3.Connection, settings: Any = None) -> dict[str, Any]:
    """供网站 API / 单文件 HTML 设置页展示的每日自动更新状态快照。"""
    try:
        latest = get_latest_job(conn, job_type="daily", include_steps=True)
        last_success = get_latest_job(conn, job_type="daily", statuses=("success",), formal_only=True,
                                      include_steps=False)
        recent = list_recent_jobs(conn, limit=10)
        formal = _formal_summary(conn, last_success)
    except sqlite3.Error:
        latest, last_success, recent, formal = None, None, [], None
    last_run_success = None
    try:
        row = conn.execute(
            "SELECT run_id, trade_date, status, data_ready, target_date_coverage, finished_at "
            "FROM collection_runs WHERE status = 'success' AND is_full_run = 1 AND data_ready = 1 "
            "ORDER BY trade_date DESC, started_at DESC, run_id DESC LIMIT 1"
        ).fetchone()
        if row is not None:
            last_run_success = dict(row)
    except sqlite3.Error:
        pass
    protection = {
        "calendar_validation": True,
        "data_complete_gate": True,
        "missing_not_satisfied": True,
        "duplicate_protection": True,
        "retry_enabled": True,
        "keep_last_success": True,
        "min_target_date_coverage": float(getattr(settings, "min_target_date_coverage", 0.95)),
        "max_attempts": int(getattr(settings, "daily_max_attempts", 3)),
        "retry_delay_seconds": float(getattr(settings, "daily_retry_delay_seconds", 120.0)),
        "wait_poll_seconds": float(getattr(settings, "daily_wait_poll_seconds", 60.0)),
        "max_wait_seconds": float(getattr(settings, "daily_max_wait_seconds", 7200.0)),
        "data_cutoff": getattr(settings, "data_cutoff", None).strftime("%H:%M") if getattr(settings, "data_cutoff", None) else "16:00",
    }
    return {
        "schedule": [dict(x) for x in DAILY_SCHEDULE],
        "status_labels": dict(DAILY_STATUS_LABELS),
        "step_labels": dict(DAILY_STEP_LABELS),
        "step_status_labels": dict(DAILY_STEP_STATUS_LABELS),
        "latest": latest,
        "last_success": last_success,
        "formal": formal,
        "recent": recent,
        "last_collection_success": last_run_success,
        "protection": protection,
        "task": {
            "name": "AStockDailyUpdate",
            "runner_bat": "每日自动更新任务.bat",
            "install_bat": "安装每日自动任务.bat",
            "remove_bat": "卸载每日自动任务.bat",
            "install_command": "python main.py install-task",
            "manual_command": "python main.py daily",
            "loop_command": "python main.py schedule",
            "suggested_start_time": "15:30",
        },
    }
