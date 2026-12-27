# -*- coding: utf-8 -*-
"""V1.2 单文件 HTML 生成：把 SQLite 研究数据快照压缩内嵌到可直接双击打开的 HTML。

设计目标：
- 点击 HTML 文件即可使用五页面（无需启动本地 HTTP 服务）；
- 数据为最新成功采集的官方数据快照（与网站 backend 相同 SQLite 来源）；
- 更新数据：运行 `更新数据.bat` 或 `python main.py collect` + `python main.py build-html`，
  自动重新生成覆盖此 HTML；或 `python main.py update-html` 一步完成。
"""
from __future__ import annotations

import base64
import gzip
import io
import json
import os
import sqlite3
import tempfile
import time
from pathlib import Path
from typing import Any, Iterator

from config import (
    APP_NAME, APP_VERSION, B_HORIZONS, FORWARD_HORIZONS, LIMITATIONS, MAX_FORWARD_OBSERVATION_DAYS,
    PHASE_NAME, RESEARCH_WINDOW_DAYS, SCHEMA_VERSION, SCREEN_DEFAULT, SCREEN_LIMITS, STATUS_LABELS,
    WEB_CONDITION_ORDER, WEB_STATIC_DIR,
)
from strategies.screening import normalize_screen_params
from utils import now_iso, safe_float

DEFAULT_HTML_NAME = "A股异常涨停分析系统.html"


def _num(v: Any, nd: int = 4) -> float | None:
    f = safe_float(v)
    if f is None:
        return None
    try:
        return round(float(f), nd)
    except (TypeError, ValueError):
        return None


def _int_or_none(v: Any) -> int | None:
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def load_hot_money_payload(settings: Any) -> dict[str, Any] | None:
    """读取游资票复盘数据集（沪深主板非 ST）的紧凑网页数据；不存在时返回 None。"""
    try:
        hot_db = Path(settings.data_dir) / "hot_money" / "hot_money.db"
        if not hot_db.exists():
            return None
        from services.hot_money import build_embedded_hot_payload
        conn = sqlite3.connect(str(hot_db), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            return build_embedded_hot_payload(conn)
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - 游资数据集缺失/损坏不影响主站
        return None


def _load_hot_model_safe(settings: Any) -> dict[str, Any] | None:
    """读取游资行为与趋势拐点模型每日信号；失败不影响主站。"""
    try:
        from services.hot_behavior import load_hot_behavior_payload
        return load_hot_behavior_payload(settings)
    except Exception:  # noqa: BLE001
        return None


def _load_bottom_safe(settings: Any) -> dict[str, Any] | None:
    """读取底部整理选股结果；失败不影响主站。"""
    try:
        from services.hot_behavior import load_bottom_payload
        return load_bottom_payload(settings)
    except Exception:  # noqa: BLE001
        return None


def _load_first_board_safe(settings: Any) -> dict[str, Any] | None:
    """读取首板开源因子结果；失败不影响主站。"""
    try:
        from services.first_board import load_first_board_payload
        return load_first_board_payload(settings)
    except Exception:  # noqa: BLE001
        return None


def _iter_stocks(rd: Any) -> Iterator[dict[str, Any]]:
    """每次只构造一只股票的网页数据，保留离线引擎约定的字段顺序和精度。"""
    D = rd.D
    TS_CODE = {"normal": "n", "suspended": "s", "missing": "m", "not_listed": "p", "unknown": "u"}
    for code in sorted(rd.stocks):
        s = rd.stocks[code]
        raw = rd.raw[code]
        adj = rd.adj[code]
        lim = rd.lim[code]
        st = rd.status_hist[code]
        bars: list[Any] = []
        for i in range(D):
            r = raw[i]
            a = adj[i]
            l = lim[i]
            if r is None and a is None and l is None:
                bars.append(None)
                continue
            pending = 1 if (r is not None and str(r[5] or "").endswith("pending")) else 0
            # 前复权快照的两组开高低收相同，只舍入一次。兼容两组价格不同或缺失的快照。
            prices = [_num(v, 6) for v in r[:4]] if r is not None else [None] * 4
            if a is not None and r is not None and a == r[:4]:
                adjusted = prices
            else:
                adjusted = [_num(v, 6) for v in a[:4]] if a is not None else [None] * 4
            row = [
                *prices,
                _num(r[6], 0) if r is not None else None,
                _num(r[7], 0) if r is not None else None,
                _num(r[8], 6) if r is not None else None,
                _num(r[9], 6) if r is not None else None,
                pending,
                *adjusted,
                _int_or_none(l[0]) if l is not None else None,
                _int_or_none(l[1]) if l is not None else None,
                _int_or_none(l[2]) if l is not None else None,
                _int_or_none(l[3]) if l is not None else None,
                _num(l[4], 4) if l is not None else None,
                _num(l[6], 2) if l is not None else None,
                _int_or_none(l[7]) if l is not None else None,
                l[9] if l is not None and len(l) > 9 else None,
            ]
            bars.append(row)
        st_c = "".join("n" if (x is None or x[1] is None) else ("1" if x[1] else "0") for x in st)
        iu_c = "".join("1" if (x is not None and x[4] == 1) else "0" for x in st)
        ls_c = "".join("P" if (x is not None and x[2] == "pre_listing") else "L" for x in st)
        ts_c = "".join(TS_CODE.get((x[3] if x is not None else "unknown"), "u") for x in st)
        names = {str(i): x[0] for i, x in enumerate(st) if x is not None and x[0] and x[0] != s["name"]}
        yield {
            "c": code, "n": s["name"], "e": s["exchange"], "bd": s["board"], "ld": s["list_date"],
            "ind": s["industry"], "ciu": s["current_in_universe"], "cis": s["current_is_st"],
            "b": bars, "st": st_c, "iu": iu_c, "ls": ls_c, "ts": ts_c, "nm": names,
        }


def _snapshot_fields(rd: Any, settings: Any) -> dict[str, Any]:
    """除逐股行情外的快照字段。"""
    seals: dict[str, dict[str, list[Any]]] = {}
    for (code, i), rec in rd.seals.items():
        seals.setdefault(code, {})[str(i)] = [
            rec.get("sealing_status"), rec.get("closed_at_limit"), rec.get("sealed_limit_up"),
            rec.get("broken_limit_up"), rec.get("resealed"), rec.get("one_word"),
            rec.get("open_num"), rec.get("limit_up_type"), rec.get("high_days"),
        ]

    run = rd._run_payload()
    latest_update_at = run.get("finished_at") or run.get("started_at")
    collection_status = {
        "status": run.get("status"), "label": STATUS_LABELS.get(run.get("status"), run.get("status")),
        "data_ready": bool(run.get("data_ready")), "coverage": run.get("target_date_coverage"),
        "finished_at": run.get("finished_at"), "started_at": run.get("started_at"),
        "provider_raw": run.get("provider_raw"),
    }
    failures: list[dict[str, Any]] = []
    failure_count = 0
    try:
        conn = sqlite3.connect(str(settings.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(
                "SELECT stock_code, stage, provider, error_type, error_message, created_at "
                "FROM collection_failures WHERE run_id = ? ORDER BY id DESC LIMIT 100", (rd.run_id,)).fetchall()
            failures = [dict(r) for r in rows]
            failure_count = int(conn.execute(
                "SELECT COUNT(*) FROM collection_failures WHERE run_id = ?", (rd.run_id,)).fetchone()[0] or 0)
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        failures, failure_count = [], 0
    daily_status: dict[str, Any] | None = None
    try:
        from database.daily_repo import get_daily_status
        conn_d = sqlite3.connect(str(settings.db_path), timeout=30.0)
        conn_d.row_factory = sqlite3.Row
        try:
            daily_status = get_daily_status(conn_d, settings)
        finally:
            conn_d.close()
    except Exception:  # noqa: BLE001
        daily_status = None

    quality = rd.quality()
    issues_by_code = {
        code: [{"check_name": x.get("check_name"), "severity": x.get("severity"),
                "message": x.get("message"), "metric_value": x.get("metric_value")}
               for x in lst]
        for code, lst in rd.issues_by_code.items()
    }
    payload: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "app": APP_NAME, "version": APP_VERSION, "phase": PHASE_NAME,
        "generated_at": now_iso(),
        "trade_date": rd.trade_date, "window_start": rd.window_start, "dates": list(rd.dates),
        "stock_count": len(rd.stocks), "universe_count": rd.target_universe_count,
        "builtin_default_params": normalize_screen_params(SCREEN_DEFAULT),
        "param_limits": {k: list(v) for k, v in SCREEN_LIMITS.items()},
        "condition_order": list(WEB_CONDITION_ORDER),
        "limitations": list(LIMITATIONS),
        "cfg": {
            "research_window_days": RESEARCH_WINDOW_DAYS,
            "forward_horizons": list(FORWARD_HORIZONS),
            "b_horizons": list(B_HORIZONS),
            "max_forward_observation_days": MAX_FORWARD_OBSERVATION_DAYS,
            "web_condition_order": list(WEB_CONDITION_ORDER),
            "screen_default": normalize_screen_params(SCREEN_DEFAULT),
            "screen_limits": {k: list(v) for k, v in SCREEN_LIMITS.items()},
            "status_labels": {k: v for k, v in STATUS_LABELS.items()},
        },
        "run": run, "latest_update_at": latest_update_at, "collection_status": collection_status,
        "failures": failures, "failure_count": failure_count,
        "daily": daily_status,
        "hot_money": load_hot_money_payload(settings),
        "hot_behavior": _load_hot_model_safe(settings),
        "bottom": _load_bottom_safe(settings),
        "first_board": _load_first_board_safe(settings),
        "seals": seals,
        "quality": quality, "issues_by_code": issues_by_code,
        "db_path": str(settings.db_path),
    }
    return payload


def collect_payload(rd: Any, settings: Any) -> dict[str, Any]:
    """为需要完整 Python 字典的调用方保留原接口。"""
    payload = _snapshot_fields(rd, settings)
    payload["stocks"] = list(_iter_stocks(rd))
    return payload


def _compress_payload(rd: Any, settings: Any, payload: dict[str, Any] | None) -> tuple[bytes, int]:
    """流式写入一个 gzip 成员，避免同时保留全量行情、JSON 字符串及其 UTF-8 副本。"""
    def encode(value: Any) -> bytes:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", compresslevel=6, mtime=0) as stream:
        if payload is not None:
            stream.write(encode(payload))
        else:
            stream.write(b"{")
            for key, value in _snapshot_fields(rd, settings).items():
                stream.write(encode(key) + b":")
                stream.write(encode(value))
                stream.write(b",")
            stream.write(b'"stocks":[')
            for index, stock in enumerate(_iter_stocks(rd)):
                if index:
                    stream.write(b",")
                stream.write(encode(stock))
            stream.write(b"]}")
        raw_size = stream.tell()
    return buffer.getvalue(), raw_size


def render_standalone_html(
    rd: Any,
    settings: Any,
    output_path: str | Path | None = None,
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """渲染单文件 HTML 并写入磁盘；返回生成信息。"""
    t0 = time.time()
    template_path = WEB_STATIC_DIR / "index.html"
    echarts_path = WEB_STATIC_DIR / "echarts.min.js"
    engine_path = WEB_STATIC_DIR / "standalone_engine.js"
    for p in (template_path, echarts_path, engine_path):
        if not p.exists():
            raise FileNotFoundError(f"缺少单文件 HTML 构建资源：{p}")
    html = template_path.read_text(encoding="utf-8")
    echarts_js = echarts_path.read_text(encoding="utf-8")
    engine_js = engine_path.read_text(encoding="utf-8")
    # 内联脚本中避免提前闭合 </script>
    echarts_js = echarts_js.replace("</script", "<\\/script")
    engine_js = engine_js.replace("</script", "<\\/script")

    src_tag = '<script src="/vendor/echarts.min.js"></script>'
    if src_tag not in html:
        raise RuntimeError("index.html 中未找到 ECharts 脚本标签")
    html = html.replace(src_tag, "<script>\n" + echarts_js + "\n</script>", 1)
    marker = "<script>\n(function(){"
    if marker not in html:
        raise RuntimeError("index.html 中未找到主脚本位置")
    # 标记为单文件模式（主脚本据此调整文案与交互）
    html = html.replace("<head>", "<head>\n<script>window.ASTOCK_STANDALONE = true;</script>", 1)
    prefix, suffix = html.split(marker, 1)
    gz, raw_size = _compress_payload(rd, settings, payload)

    out = Path(output_path) if output_path else (Path(__file__).resolve().parent.parent / DEFAULT_HTML_NAME)
    out.parent.mkdir(parents=True, exist_ok=True)
    # 在目标目录独立写入临时文件，关闭后再替换，避免并发构建互相覆盖临时内容。
    with tempfile.TemporaryDirectory(dir=out.parent) as folder:
        tmp = Path(folder) / "index.html"
        with tmp.open("wb") as f:
            f.write(prefix.encode("utf-8"))
            f.write(b'<script id="astock-data" type="application/octet-stream">')
            # 以 3 字节的倍数分块，仅最后一块可能有 Base64 填充。
            chunk_size = 3 * 65536
            for start in range(0, len(gz), chunk_size):
                f.write(base64.b64encode(gz[start:start + chunk_size]))
            f.write("</script>\n<script>\n// ===== V1.2 单文件离线数据引擎 =====\n".encode("utf-8"))
            f.write(engine_js.encode("utf-8"))
            f.write(("\n</script>\n" + marker + suffix).encode("utf-8"))
        os.replace(tmp, out)
    return {
        "path": str(out), "bytes": out.stat().st_size, "trade_date": rd.trade_date,
        "stock_count": len(rd.stocks), "payload_json_bytes": raw_size,
        "gzip_bytes": len(gz), "elapsed_seconds": round(time.time() - t0, 2),
    }


def build_standalone_from_settings(settings: Any, output_path: str | Path | None = None) -> dict[str, Any]:
    from services.research import ResearchData
    rd = ResearchData(settings)
    return render_standalone_html(rd, settings, output_path=output_path)
