# -*- coding: utf-8 -*-
"""V1.2 个人简化网站本地 HTTP 服务（只读数据服务 + 自选/参数/导出/手动更新 API + 静态 HTML）。"""
from __future__ import annotations

import contextlib
import ipaddress
import json
import logging
import re
import sys
import threading
import time
import urllib.request
import webbrowser
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import parse_qs, unquote, urlsplit

from config import APP_NAME, APP_VERSION, SCHEMA_VERSION, SCREEN_DEFAULT, STATUS_LABELS, WEB_STATIC_DIR
from database.db import get_connection, get_schema_version, init_db
from database.daily_repo import get_daily_status
from database.preferences import (
    add_or_update_watchlist, effective_screen_defaults, list_watchlist, load_screen_defaults,
    remove_watchlist, reset_screen_defaults, save_screen_defaults,
)
from services.research import ResearchData
from services.runtime import setup_logging
from services.update_task import UpdateTaskManager
from strategies.screening import normalize_screen_params

logger = logging.getLogger("astock")

ECHARTS_VERSION = "5.5.1"
ECHARTS_URLS = (
    f"https://cdn.jsdelivr.net/npm/echarts@{ECHARTS_VERSION}/dist/echarts.min.js",
    f"https://unpkg.com/echarts@{ECHARTS_VERSION}/dist/echarts.min.js",
)


def _html_path() -> Path:
    return WEB_STATIC_DIR / "index.html"


def ensure_echarts(settings: Any) -> Path | None:
    candidates = [WEB_STATIC_DIR / "echarts.min.js", settings.data_dir / "web" / "echarts.min.js"]
    for p in candidates:
        try:
            if p.exists() and p.stat().st_size > 100_000:
                return p
        except OSError:
            pass
    target = candidates[1]
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
    except OSError:
        return None
    for url in ECHARTS_URLS:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (AstLimitWeb)"})
            with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310
                data = resp.read()
            if len(data) > 100_000 and b"echarts" in data[:4000].lower():
                target.write_bytes(data)
                return target
        except Exception:  # noqa: BLE001
            continue
    return None


class AppContext:
    def __init__(self, settings: Any, service: ResearchData | None = None):
        self.settings = settings
        self.lock = threading.RLock()
        self.service = service if service is not None else ResearchData(settings)
        self.update_task = UpdateTaskManager(settings, reload_callback=self.reload_service)

    def get_service(self) -> ResearchData:
        with self.lock:
            return self.service

    def reload_service(self) -> ResearchData:
        new_service = ResearchData(self.settings)
        with self.lock:
            self.service = new_service
        return new_service


@contextmanager
def db_conn(settings: Any) -> Iterator[Any]:
    conn = get_connection(settings.db_path)
    try:
        yield conn
    finally:
        conn.close()


class _WebHandler(BaseHTTPRequestHandler):
    context: AppContext = None  # type: ignore[assignment]
    echarts_path: Path | None = None
    server_version = "AstLimitWeb/1.2"

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        logger.debug("web: " + fmt, *args)

    # ------------------------------ helpers
    @property
    def settings(self) -> Any:
        return self.context.settings

    @property
    def service(self) -> ResearchData:
        return self.context.get_service()

    def _send(self, status: int, body: bytes, content_type: str, cache: str = "no-store",
              extra_headers: dict[str, str] | None = None) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.send_header("X-Content-Type-Options", "nosniff")
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def _json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str, separators=(",", ":")).encode("utf-8")
        self._send(status, body, "application/json; charset=utf-8")

    def _csv(self, text: str, filename: str) -> None:
        body = text.encode("utf-8")
        self._send(200, body, "text/csv; charset=utf-8", cache="no-store",
                   extra_headers={"Content-Disposition": f'attachment; filename="{filename}"'})

    def _request_allowed(self, method: str) -> bool:
        """Block browser-originated cross-site writes and loopback DNS rebinding."""
        host = self.headers.get("Host", "")
        try:
            addr = urlsplit("//" + host)
            if not addr.hostname or addr.username or addr.password or addr.path or addr.query or addr.fragment:
                return False
            port = addr.port or 80
            bound = ipaddress.ip_address(self.server.server_address[0])
            if bound.is_loopback:
                name = addr.hostname.lower().rstrip(".")
                if name != "localhost" and not ipaddress.ip_address(name).is_loopback:
                    return False
                if port != self.server.server_address[1]:
                    return False
            if method == "GET":
                return True
            if self.headers.get("Sec-Fetch-Site", "").lower() == "cross-site":
                return False
            for key in ("Origin", "Referer"):
                value = self.headers.get(key)
                if value:
                    source = urlsplit(value)
                    if (source.scheme != "http" or source.username or source.password
                            or source.hostname != addr.hostname or (source.port or 80) != port):
                        return False
            if method in ("POST", "PUT") and int(self.headers.get("Content-Length", "0")) > 0:
                if self.headers.get_content_type() != "application/json":
                    return False
            return True
        except (ValueError, TypeError):
            return False

    def _read_json(self) -> dict[str, Any]:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise ValueError("请求体不是有效的 JSON") from exc
        if not isinstance(data, dict):
            raise ValueError("请求体必须是 JSON 对象")
        return data

    def _effective_params(self) -> tuple[dict[str, Any], str]:
        with db_conn(self.settings) as conn:
            return effective_screen_defaults(conn)

    def _screen_params(self, qs: dict[str, list[str] | None]) -> dict[str, Any]:
        base, _ = self._effective_params()
        raw: dict[str, Any] = dict(base)
        for k in SCREEN_DEFAULT:
            if k in qs and qs[k]:
                raw[k] = qs[k][0]
        return normalize_screen_params(raw)

    # ------------------------------ HTTP methods
    def do_GET(self) -> None:  # noqa: N802
        self._handle("GET")

    def do_HEAD(self) -> None:  # noqa: N802
        self._handle("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._handle("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._handle("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._handle("DELETE")

    def _handle(self, method: str) -> None:
        try:
            if not self._request_allowed(method):
                self._json({"error": "拒绝跨站请求或无效 Host"}, 403)
                return
            parsed = urlsplit(self.path)
            path = unquote(parsed.path)
            qs = parse_qs(parsed.query)

            def q1(key: str, default: str | None = None) -> str | None:
                vals = qs.get(key)
                return vals[0] if vals else default

            if method == "GET":
                self._handle_get(path, q1)
            else:
                self._handle_write(method, path)
        except ValueError as exc:
            self._json({"error": str(exc)}, 400)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            return
        except Exception as exc:  # noqa: BLE001
            logger.exception("web 请求处理失败：%s %s", method, self.path)
            self._json({"error": "服务器内部错误，请查看本地日志"}, 500)

    def _handle_get(self, path: str, q1: Any) -> None:
        if path in ("/", "/index.html"):
            html = _html_path()
            if not html.exists():
                self._json({"error": "前端文件缺失：web/static/index.html"}, 500)
                return
            self._send(200, html.read_bytes(), "text/html; charset=utf-8")
            return
        if path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        if path == "/vendor/echarts.min.js":
            if self.echarts_path is not None and self.echarts_path.exists():
                self._send(200, self.echarts_path.read_bytes(), "application/javascript; charset=utf-8",
                           cache="public, max-age=86400")
            else:
                self._json({"error": "本地 ECharts 文件不存在"}, 404)
            return

        service = self.service
        if path == "/api/health":
            self._json({"ok": True, "trade_date": service.trade_date, "version": APP_VERSION,
                        "update_running": self.context.update_task.is_running()})
            return
        if path == "/api/meta":
            meta = service.meta()
            with db_conn(self.settings) as conn:
                saved = load_screen_defaults(conn)
                effective, source = effective_screen_defaults(conn)
            meta["builtin_default_params"] = normalize_screen_params(SCREEN_DEFAULT)
            meta["saved_default_params"] = saved
            meta["default_params"] = effective
            meta["params_source"] = source
            meta["version"] = APP_VERSION
            self._json(meta)
            return
        if path == "/api/overview":
            params, _ = self._effective_params()
            self._json(service.overview(params=params))
            return
        if path == "/api/screen":
            date = q1("date") or service.trade_date
            self._json(service.screen(date, self._screen_params(parse_qs(urlsplit(self.path).query))))
            return
        if path == "/api/history":
            self._json(service.history(self._screen_params(parse_qs(urlsplit(self.path).query))))
            return
        if path == "/api/history/date":
            date = q1("date") or service.trade_date
            self._json(service.history_date(date, self._screen_params(parse_qs(urlsplit(self.path).query))))
            return
        if path == "/api/quality":
            self._json(service.quality())
            return
        if path == "/api/hot_money":
            from services.standalone import load_hot_money_payload
            payload = load_hot_money_payload(self.settings)
            self._json(payload if payload is not None else {"summary": {}, "episodes": [], "charts": {}, "empty": True})
            return
        if path == "/api/hot_model":
            from services.hot_model import load_hot_model_payload
            self._json(load_hot_model_payload(self.settings))
            return
        if path == "/api/hot_behavior":
            from services.hot_behavior import load_hot_behavior_payload
            self._json(load_hot_behavior_payload(self.settings))
            return
        if path == "/api/bottom":
            from services.hot_behavior import load_bottom_payload
            self._json(load_bottom_payload(self.settings))
            return
        if path == "/api/first_board":
            from services.first_board import load_first_board_payload
            self._json(load_first_board_payload(self.settings))
            return
        if path.startswith("/api/stock/"):
            code = path[len("/api/stock/"):].strip("/")
            if not re.fullmatch(r"\d{6}", code):
                self._json({"error": f"股票代码格式错误：{code}"}, 400)
                return
            self._json(service.stock_detail(code, q1("date"), self._screen_params(parse_qs(urlsplit(self.path).query))))
            return
        if path == "/api/watchlist":
            items = []
            with db_conn(self.settings) as conn:
                rows = list_watchlist(conn)
            idx = service.D - 1
            for r in rows:
                code = r["stock_code"]
                stock = service.stocks.get(code, {})
                item = {"stock_code": code, "name": stock.get("name", code),
                        "exchange": stock.get("exchange"), "added_at": r["added_at"], "note": r["note"]}
                raw = service.raw.get(code)
                if raw is not None and 0 <= idx < len(raw) and raw[idx] is not None:
                    item["close"] = round(raw[idx][3], 2) if raw[idx][3] is not None else None
                    item["pct_change"] = round(raw[idx][9], 2) if raw[idx][9] is not None else None
                    lim = service.lim.get(code, [None] * service.D)[idx]
                    item["hit_limit_up"] = bool(lim is not None and lim[0] == 1)
                items.append(item)
            self._json({"items": items, "count": len(items)})
            return
        if path == "/api/settings":
            with db_conn(self.settings) as conn:
                saved = load_screen_defaults(conn)
                effective, source = effective_screen_defaults(conn)
                run_id = service.run_id
                fail_rows = [dict(r) for r in conn.execute(
                    "SELECT stock_code, stage, provider, error_type, error_message, created_at "
                    "FROM collection_failures WHERE run_id = ? ORDER BY id DESC LIMIT 100", (run_id,)).fetchall()]
                fail_count = conn.execute(
                    "SELECT COUNT(*) FROM collection_failures WHERE run_id = ?", (run_id,)).fetchone()[0]
                watch_count = conn.execute("SELECT COUNT(*) FROM watchlist").fetchone()[0]
                schema_version = get_schema_version(conn)
            run = service._run_payload()
            latest_update_at = run.get("finished_at") or run.get("started_at")
            q = service.quality()
            self._json({
                "builtin_default_params": normalize_screen_params(SCREEN_DEFAULT),
                "saved_default_params": saved,
                "effective_default_params": effective,
                "params_source": source,
                "run": run,
                "latest_update_at": latest_update_at,
                "collection_status": {
                    "status": run.get("status"),
                    "label": STATUS_LABELS.get(run.get("status"), run.get("status")),
                    "data_ready": bool(run.get("data_ready")),
                    "coverage": run.get("target_date_coverage"),
                    "target_date_stocks": run.get("target_date_stocks"),
                    "target_stocks": run.get("target_stocks"),
                    "failed_stocks": run.get("failed_stocks"),
                    "provider_raw": run.get("provider_raw"),
                    "started_at": run.get("started_at"), "finished_at": run.get("finished_at"),
                },
                "failures": fail_rows,
                "failure_count": int(fail_count or 0),
                "quality_summary": {
                    "error_stock_count": q["error_stock_count"],
                    "affected_stock_count": q["affected_stock_count"],
                    "issue_groups": q["issue_groups"],
                    "checks": q["checks"],
                },
                "daily": get_daily_status(conn, self.settings),
                "watchlist_count": int(watch_count or 0),
                "update_task": self.context.update_task.snapshot(),
                "db_path": str(self.settings.db_path),
                "data_dir": str(self.settings.data_dir),
                "schema_version": schema_version,
                "expected_schema_version": SCHEMA_VERSION,
            })
            return
        if path == "/api/update/status":
            self._json(self.context.update_task.snapshot())
            return
        if path == "/api/export/pool.csv":
            date = q1("date") or service.trade_date
            scope = q1("scope") or "all"
            if scope not in ("all", "selected"):
                raise ValueError("scope 只能是 all 或 selected")
            p = self._screen_params(parse_qs(urlsplit(self.path).query))
            self._csv(service.export_pool_csv(date, p, scope=scope), f"pool_{date}.csv")
            return
        if path == "/api/export/history.csv":
            p = self._screen_params(parse_qs(urlsplit(self.path).query))
            date = q1("date")
            if date:
                scope = q1("scope") or "all"
                if scope not in ("all", "selected"):
                    raise ValueError("scope 只能是 all 或 selected")
                self._csv(service.export_history_date_csv(date, p, scope=scope), f"history_{date}.csv")
            else:
                self._csv(service.export_history_csv(p), "history_signals.csv")
            return
        self._json({"error": f"接口不存在：{path}"}, 404)

    def _handle_write(self, method: str, path: str) -> None:
        if path == "/api/watchlist" and method == "POST":
            body = self._read_json()
            code = str(body.get("code") or body.get("stock_code") or "").strip()
            if not code:
                raise ValueError("缺少股票代码 code")
            note = body.get("note")
            with db_conn(self.settings) as conn:
                item = add_or_update_watchlist(conn, code, None if note is None else str(note))
            service = self.service
            stock = service.stocks.get(item["stock_code"], {})
            item.update(name=stock.get("name", item["stock_code"]), exchange=stock.get("exchange"))
            self._json({"ok": True, "item": item})
            return
        if path.startswith("/api/watchlist/") and method in ("PUT", "DELETE"):
            code = path[len("/api/watchlist/"):].strip("/")
            if not re.fullmatch(r"\d{6}", code):
                raise ValueError(f"股票代码格式错误：{code}")
            with db_conn(self.settings) as conn:
                if method == "DELETE":
                    removed = remove_watchlist(conn, code)
                    self._json({"ok": True, "removed": removed})
                    return
                body = self._read_json()
                note = body.get("note")
                item = add_or_update_watchlist(conn, code, "" if note is None else str(note))
            self._json({"ok": True, "item": item})
            return
        if path == "/api/settings/params" and method == "POST":
            body = self._read_json()
            raw = body.get("params") if isinstance(body.get("params"), dict) else body
            with db_conn(self.settings) as conn:
                saved = save_screen_defaults(conn, raw)
            self._json({"ok": True, "saved_default_params": saved, "effective_default_params": saved,
                        "params_source": "saved"})
            return
        if path == "/api/settings/reset-params" and method == "POST":
            with db_conn(self.settings) as conn:
                builtin = reset_screen_defaults(conn)
            self._json({"ok": True, "saved_default_params": None, "effective_default_params": builtin,
                        "params_source": "builtin"})
            return
        if path == "/api/update" and method == "POST":
            body = self._read_json()
            date = body.get("date") or None
            force = body.get("force", False)
            if not isinstance(force, bool):
                raise ValueError("force 必须为 JSON 布尔值")
            res = self.context.update_task.start(requested_date=date, force=force)
            self._json(res, status=202 if res.get("started") else 200)
            return
        self._json({"error": f"接口不存在：{method} {path}"}, 404)


def create_http_server(settings: Any, host: str = "127.0.0.1", port: int = 8765
                       ) -> tuple[ThreadingHTTPServer, AppContext]:
    """创建服务对象（便于 CLI 与自动化测试复用）。调用方负责 serve_forever / server_close。"""
    conn = init_db(settings.db_path)
    conn.close()
    ctx = AppContext(settings)
    echarts_file = ensure_echarts(settings)

    class Handler(_WebHandler):
        context = ctx
        echarts_path = echarts_file

    httpd = ThreadingHTTPServer((host, port), Handler)
    httpd.daemon_threads = True
    return httpd, ctx


def run_web_server(settings: Any, host: str = "127.0.0.1", port: int = 8765,
                   no_browser: bool = True, verbose: bool = False) -> int:
    if not settings.db_path.exists():
        print(f"数据库不存在：{settings.db_path}\n请先运行：python main.py collect（或 python main.py init-db）", file=sys.stderr)
        return 1
    with contextlib.suppress(Exception):
        setup_logging(settings, logging.DEBUG if verbose else logging.WARNING, console=False)
    t0 = time.time()
    try:
        httpd, ctx = create_http_server(settings, host=host, port=port)
    except Exception as exc:  # noqa: BLE001
        print(f"无法启动网站服务（{host}:{port}）：{exc}", file=sys.stderr)
        return 1
    service = ctx.get_service()
    actual_port = httpd.server_address[1]
    display_host = "127.0.0.1" if host in ("0.0.0.0", "::") else host
    url = f"http://{display_host}:{actual_port}/"
    print("")
    print("=" * 72)
    print(f"{APP_NAME} V{APP_VERSION} · 个人简化版数据网站（本机只读/个人设置）")
    print(f"数据窗口     ：{service.window_start} ~ {service.trade_date}（{service.D} 个交易日，"
          f"历史状态覆盖股票 {len(service.stocks)} 只，目标日入池 {service.target_universe_count} 只）")
    print(f"运行 ID      ：{service.run_id}（{STATUS_LABELS.get(service.run.get('status'), service.run.get('status'))}）")
    print(f"加载耗时     ：{time.time() - t0:.1f}s")
    print(f"访问地址     ：{url}（仅监听 {display_host}，供个人本机使用）")
    print("页面         ：数据总览 / 异常涨停池 / 个股详情 / 历史记录 / 设置与数据管理")
    print("提示         ：按 Ctrl+C 停止服务；数据只读，个人设置/自选保存在 SQLite。")
    print("=" * 72)
    if not no_browser:
        with contextlib.suppress(Exception):
            threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\n已停止网站服务。")
    finally:
        httpd.server_close()
    return 0
