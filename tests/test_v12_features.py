# -*- coding: utf-8 -*-
"""V1.2 新功能测试：自选、默认参数保存/恢复、CSV 导出、历史日期查询、手动更新任务、HTTP API。"""
from __future__ import annotations

import base64
import csv
import gzip
import io
import json
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

from config import SCREEN_DEFAULT, make_settings
from database.db import get_connection, init_db
from database.preferences import (
    add_or_update_watchlist, effective_screen_defaults, get_setting, list_watchlist,
    load_screen_defaults, remove_watchlist, reset_screen_defaults, save_screen_defaults,
    set_setting,
)
from services.research import ResearchData
from services.update_task import UpdateTaskManager
from strategies.screening import normalize_screen_params
from tests.conftest import base_params, build_research_data, seed_run, seed_stock, trading_dates
from utils import now_iso


# ------------------------------------------------------------------ 自选与默认参数
def test_watchlist_crud_and_persistence(temp_db):
    db_path, conn = temp_db
    conn.execute(
        "INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, is_delisting, "
        "in_universe, industry, source, snapshot_date, updated_at) VALUES "
        "('600001','测试股份','SH','主板','2020-01-01',0,0,1,'测试','test','2026-01-05','x')")
    conn.commit()
    item = add_or_update_watchlist(conn, "600001", "  观察缺口  ")
    assert item["stock_code"] == "600001" and item["note"] == "观察缺口" and item["added_at"]
    # 修改备注保留原 added_at（将原时间改成可识别旧时间后验证）
    conn.execute("UPDATE watchlist SET added_at = '2020-01-01T00:00:00+08:00' WHERE stock_code='600001'")
    conn.commit()
    updated = add_or_update_watchlist(conn, "600001", "更新备注")
    assert updated["note"] == "更新备注" and updated["added_at"] == "2020-01-01T00:00:00+08:00"
    # note=None 不修改已有备注
    unchanged = add_or_update_watchlist(conn, "600001", None)
    assert unchanged["note"] == "更新备注"

    with pytest.raises(ValueError):
        add_or_update_watchlist(conn, "600999", "不存在")

    rows = list_watchlist(conn)
    assert [r["stock_code"] for r in rows] == ["600001"] and rows[0]["note"] == "更新备注"

    # 新连接读取：持久化在 SQLite
    conn2 = get_connection(db_path)
    try:
        persisted = list_watchlist(conn2)
        assert len(persisted) == 1 and persisted[0]["stock_code"] == "600001"
    finally:
        conn2.close()
    assert remove_watchlist(conn, "600001") is True
    assert remove_watchlist(conn, "600001") is False
    assert list_watchlist(conn) == []


def test_screen_default_params_save_effective_reset_and_validation(temp_db):
    _, conn = temp_db
    eff, src = effective_screen_defaults(conn)
    assert src == "builtin" and eff == normalize_screen_params(SCREEN_DEFAULT)
    assert load_screen_defaults(conn) is None

    saved = save_screen_defaults(conn, base_params(max_price=8.5, min_turnover=1.2, require_no_gap=0))
    assert saved["max_price"] == 8.5 and saved["min_turnover"] == 1.2 and saved["require_no_gap"] == 0
    eff2, src2 = effective_screen_defaults(conn)
    assert src2 == "saved" and eff2["max_price"] == 8.5
    # 重启/新连接仍生效
    conn2 = get_connection(conn.execute("PRAGMA database_list").fetchone()[2])
    try:
        eff3, src3 = effective_screen_defaults(conn2)
        assert src3 == "saved" and eff3["require_no_gap"] == 0
    finally:
        conn2.close()
    with pytest.raises(ValueError):
        save_screen_defaults(conn, base_params(min_price=9.0, max_price=5.0))
    builtin = reset_screen_defaults(conn)
    assert builtin == normalize_screen_params(SCREEN_DEFAULT)
    eff4, src4 = effective_screen_defaults(conn)
    assert src4 == "builtin" and eff4 == builtin and load_screen_defaults(conn) is None


# ------------------------------------------------------------------ CSV / 历史日期
def test_history_date_and_csv_exports(tmp_path):
    dates = trading_dates(55)
    rd = build_research_data(
        tmp_path,
        {"code": "600001", "name": "正常股份"},
        {"code": "600002", "name": "高价股份", "signal_close": 11.5},
    )
    p = base_params()
    hd = rd.history_date(dates[30], p)
    assert hd["trade_date"] == dates[30] and hd["params"] == normalize_screen_params(p)
    assert [e["code"] for e in hd["selected"]] == ["600001"]
    assert len(hd["results"]) == 2
    for ev in hd["results"]:
        assert "forward" in ev and ev["forward"]["a_status"].keys() >= {"5", "10", "20"}
        assert "selected" in ev
    dc = hd["data_complete"]
    assert dc["run_data_ready"] is True and dc["history_ready"] is True
    assert dc["candidate_count"] == 2 and dc["selected_count"] == 1
    assert dc["selected_asof_data_ok"] is True
    assert dc["forward"]["5"]["selected_total"] == 1
    assert dc["forward"]["5"]["selected_a_complete"] == 1
    assert dc["forward"]["10"]["selected_b_complete"] == 1

    # 自定义参数查询（价格上限放宽后两只均入选）并回传对应参数
    hd2 = rd.history_date(dates[30], base_params(max_price=12.0))
    assert [e["code"] for e in hd2["selected"]] == ["600001", "600002"]
    assert hd2["params"]["max_price"] == 12.0

    # 无候选交易日也能返回完整结构
    hd_empty = rd.history_date(dates[-1], p)
    assert hd_empty["results"] == [] and hd_empty["selected"] == []
    assert hd_empty["data_complete"]["selected_asof_data_ok"] is None

    # pool CSV：UTF-8 BOM + 表头 + 条件状态 + scoped rows
    txt_all = rd.export_pool_csv(dates[30], p, scope="all")
    assert txt_all.startswith("﻿")
    rows = list(csv.reader(io.StringIO(txt_all.lstrip("﻿"))))
    assert rows[0][:4] == ["交易日", "股票代码", "股票名称", "收盘价"]
    body = {r[1]: r for r in rows[1:]}
    assert set(body.keys()) == {"600001", "600002"}
    assert body["600001"][9] == "是" and body["600002"][9] == "否"
    assert body["600002"][11] == "未通过"  # 价格条件
    txt_sel = rd.export_pool_csv(dates[30], p, scope="selected")
    sel_rows = list(csv.reader(io.StringIO(txt_sel.lstrip("﻿"))))
    assert [r[1] for r in sel_rows[1:]] == ["600001"]

    # history CSV
    ht = rd.export_history_csv(p)
    assert ht.startswith("﻿")
    hrows = list(csv.reader(io.StringIO(ht.lstrip("﻿"))))
    assert hrows[0][0] == "信号日" and "A_5日(%)" in hrows[0] and "A_20日状态" in hrows[0]
    assert any(r[1] == "600001" for r in hrows[1:])
    # history date CSV (all / selected)
    hd_csv = rd.export_history_date_csv(dates[30], p, scope="all")
    assert hd_csv.startswith("﻿")
    d_rows = list(csv.reader(io.StringIO(hd_csv.lstrip("﻿"))))
    assert d_rows[0][0] == "入选" and "B_20日状态" in d_rows[0] and "首板条件" in d_rows[0]
    d_body = {r[2]: r for r in d_rows[1:]}
    assert d_body["600001"][0] == "是" and d_body["600002"][0] == "否"
    hd_codes = {r[2] for r in d_rows[1:]}
    assert hd_codes == {"600001", "600002"}
    hd_sel = list(csv.reader(io.StringIO(
        rd.export_history_date_csv(dates[30], p, scope="selected").lstrip("﻿"))))
    assert [r[2] for r in hd_sel[1:]] == ["600001"]


# ------------------------------------------------------------------ 手动更新任务
def test_update_task_manager_progress_duplicate_prevention_and_success_reload(tmp_path):
    settings = make_settings(tmp_path)
    reloaded: list[int] = []
    mgr = UpdateTaskManager(settings, reload_callback=lambda: reloaded.append(1))
    gate = threading.Event()
    entered = threading.Event()
    job_calls: list[dict] = []

    def job(settings_arg, requested_date=None, force=False, progress_callback=None):
        job_calls.append({"requested_date": requested_date, "force": force})
        progress_callback(stage="collect", message="采集中", processed=1, total=2)
        entered.set()
        gate.wait(3)
        progress_callback(stage="done", processed=2, total=2, progress=1.0)
        return {"status": "success", "data_ready": True, "run_id": "RUN-V12", "trade_date": "2026-01-05"}

    r1 = mgr.start(job_fn=job, requested_date="2026-01-05", force=False)
    assert r1["started"] is True and r1["already_running"] is False
    assert entered.wait(3)
    snap = mgr.snapshot()
    assert snap["status"] == "running" and snap["stage"] == "collect"
    assert snap["processed"] == 1 and snap["total"] == 2 and snap["progress"] == 0.5
    assert snap["message"] == "采集中"
    # 重复启动被拒绝，不创建第二个任务/线程
    r2 = mgr.start(job_fn=job, requested_date="2026-01-06", force=True)
    assert r2["started"] is False and r2["already_running"] is True
    assert r2["task"]["task_id"] == snap["task_id"]
    gate.set()
    mgr.wait(3)
    final = mgr.snapshot()
    assert final["status"] == "success" and final["stage"] == "done"
    assert final["progress"] == 1.0 and final["data_ready"] is True
    assert final["run_id"] == "RUN-V12" and final["trade_date"] == "2026-01-05"
    assert final["reloaded"] is True and reloaded == [1]
    assert len(job_calls) == 1 and job_calls[0]["requested_date"] == "2026-01-05"
    assert not mgr.is_running()


def test_update_task_manager_skipped_failed_and_partial(tmp_path):
    settings = make_settings(tmp_path)
    reloaded: list[int] = []
    mgr = UpdateTaskManager(settings, reload_callback=lambda: reloaded.append(1))

    def job_skip(settings_arg, requested_date=None, force=False, progress_callback=None):
        return {"status": "skipped", "message": "目标交易日已有完整成功运行", "trade_date": "2026-01-05",
                "run_id": "RUN-OLD", "data_ready": True}

    mgr.start(job_fn=job_skip)
    mgr.wait(3)
    snap = mgr.snapshot()
    assert snap["status"] == "skipped" and snap["progress"] == 1.0
    assert "已有完整成功运行" in snap["message"]
    assert snap["reloaded"] is False and reloaded == []

    def job_partial(settings_arg, requested_date=None, force=False, progress_callback=None):
        return {"status": "partial", "data_ready": False, "error": "覆盖率不足 95%", "run_id": "RUN-P"}

    mgr.start(job_fn=job_partial)
    mgr.wait(3)
    snap2 = mgr.snapshot()
    assert snap2["status"] == "failed" and snap2["progress"] == 1.0
    assert "覆盖率不足" in (snap2["error"] or "") and "覆盖率不足" in snap2["message"]
    assert snap2["reloaded"] is False and reloaded == []

    def job_boom(settings_arg, requested_date=None, force=False, progress_callback=None):
        raise RuntimeError("模拟采集异常")

    mgr.start(job_fn=job_boom)
    mgr.wait(3)
    snap3 = mgr.snapshot()
    assert snap3["status"] == "failed" and "RuntimeError" in (snap3["error"] or "")
    assert "模拟采集异常" in snap3["message"]
    assert snap3["finished_at"] and reloaded == []
    assert not mgr.is_running()


# ------------------------------------------------------------------ HTTP API 集成
def _http(base: str, path: str, method: str = "GET", body=None):
    headers = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()


def test_web_api_integration_full_personal_workflow(tmp_path):
    from web.server import create_http_server
    dates = trading_dates(55)
    build_research_data(
        tmp_path,
        {"code": "600001", "name": "正常股份"},
        {"code": "600002", "name": "高价股份", "signal_close": 11.5},
    )
    settings = make_settings(tmp_path)
    httpd, ctx = create_http_server(settings, host="127.0.0.1", port=0)
    th = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    th.start()
    base = f"http://127.0.0.1:{httpd.server_address[1]}"
    try:
        # HTML 页面与健康检查
        status, hdrs, raw = _http(base, "/")
        assert status == 200 and "text/html" in hdrs.get("content-type", "")
        html = raw.decode("utf-8")
        for label in ("数据总览", "异常涨停池", "个股详情", "历史记录", "设置与数据管理"):
            assert label in html
        assert "renderSettings" in html and "historyDateHTML" in html
        status, _, raw = _http(base, "/api/health")
        health = json.loads(raw)
        assert status == 200 and health["ok"] is True and health["version"] == "1.2.0"
        assert health["update_running"] is False

        # meta 默认参数
        status, _, raw = _http(base, "/api/meta")
        meta = json.loads(raw)
        assert status == 200 and meta["version"] == "1.2.0"
        assert meta["params_source"] == "builtin" and meta["saved_default_params"] is None
        assert meta["default_params"] == meta["builtin_default_params"]
        assert dates[30] in meta["dates"]

        # overview
        status, _, raw = _http(base, "/api/overview")
        ov = json.loads(raw)
        assert status == 200 and ov["trade_date"] == dates[-1]
        assert "latest_update_at" in ov and "collection_status" in ov
        assert "today_selected_count" in ov and ov["params"]["max_price"] == 10.0
        assert "daily_auto" in ov and ov["daily_auto"]["schedule"] and "daily" in ov  # daily 图表数组保持兼容

        # 自选：新增、列表、备注更新、删除、错误代码
        status, _, raw = _http(base, "/api/watchlist", "POST", {"code": "600001", "note": "观察"})
        assert status == 200 and json.loads(raw)["item"]["note"] == "观察"
        status, _, raw = _http(base, "/api/watchlist")
        wl = json.loads(raw)
        assert status == 200 and wl["count"] == 1
        assert wl["items"][0]["stock_code"] == "600001" and wl["items"][0]["name"] == "正常股份"
        status, _, raw = _http(base, "/api/watchlist/600001", "PUT", {"note": "新备注"})
        assert status == 200 and json.loads(raw)["item"]["note"] == "新备注"
        status, _, raw = _http(base, "/api/watchlist", "POST", {"code": "600999"})
        assert status == 400 and "无法加入自选" in json.loads(raw)["error"]
        status, _, raw = _http(base, "/api/watchlist/600001", "DELETE")
        assert status == 200 and json.loads(raw)["removed"] is True
        status, _, raw = _http(base, "/api/watchlist")
        assert json.loads(raw)["count"] == 0

        # 默认参数保存 → meta/overview/screen 生效；恢复内置默认
        new_params = base_params(max_price=8.5, min_turnover=1.3, require_no_gap=0)
        status, _, raw = _http(base, "/api/settings/params", "POST", new_params)
        saved = json.loads(raw)
        assert status == 200 and saved["params_source"] == "saved"
        assert saved["saved_default_params"]["max_price"] == 8.5
        status, _, raw = _http(base, "/api/meta")
        meta2 = json.loads(raw)
        assert meta2["params_source"] == "saved" and meta2["default_params"]["max_price"] == 8.5
        status, _, raw = _http(base, "/api/overview")
        assert json.loads(raw)["params"]["min_turnover"] == 1.3
        status, _, raw = _http(base, "/api/settings")
        st = json.loads(raw)
        assert status == 200 and st["schema_version"] == 5 and st["expected_schema_version"] == 5
        assert st["params_source"] == "saved" and st["collection_status"]["data_ready"] is True
        assert st["update_task"]["status"] == "idle" and isinstance(st["failures"], list)
        assert st["daily"]["schedule"] and st["daily"]["protection"]["duplicate_protection"] is True
        assert st["daily"]["protection"]["data_complete_gate"] is True
        status, _, raw = _http(base, "/api/settings/reset-params", "POST", {})
        reset = json.loads(raw)
        assert status == 200 and reset["params_source"] == "builtin" and reset["saved_default_params"] is None
        status, _, raw = _http(base, "/api/meta")
        assert json.loads(raw)["params_source"] == "builtin"

        # screen 查询参数覆盖
        q = urllib.parse.urlencode({"date": dates[30], "max_range": "2.0"})
        status, _, raw = _http(base, "/api/screen?" + q)
        sc = json.loads(raw)
        assert status == 200 and sc["params"]["max_range"] == 2.0
        assert sc["selected"][0]["code"] == "600001"

        # 历史日期查询
        q = urllib.parse.urlencode({"date": dates[30]})
        status, _, raw = _http(base, "/api/history/date?" + q)
        hd = json.loads(raw)
        assert status == 200 and hd["trade_date"] == dates[30]
        assert [e["code"] for e in hd["selected"]] == ["600001"]
        assert len(hd["results"]) == 2
        assert hd["data_complete"]["forward"]["5"]["selected_a_complete"] == 1
        assert hd["params"]["max_price"] == 10.0

        # 个股详情：前瞻表现与最近 30 日涨停记录
        q = urllib.parse.urlencode({"date": dates[30]})
        status, _, raw = _http(base, "/api/stock/600001?" + q)
        sd = json.loads(raw)
        assert status == 200 and sd["stock"]["code"] == "600001"
        assert sd["forward"]["a_status"]["5"] == "complete"
        assert "recent_limit_records" in sd and sd["recent_limit_record_count"] >= 1
        assert any(r["trade_date"] == dates[30] for r in sd["recent_limit_records"])
        assert len(sd["chart"]["raw"]) == len(dates)
        assert sd["evaluation"]["eligible"] is True

        # 导出 CSV 接口
        q = urllib.parse.urlencode({"date": dates[30], "scope": "all"})
        status, hdrs, raw = _http(base, "/api/export/pool.csv?" + q)
        assert status == 200 and "text/csv" in hdrs.get("content-type", "")
        assert "attachment" in hdrs.get("content-disposition", "")
        assert raw.startswith(b"\xef\xbb\xbf")
        text = raw.decode("utf-8-sig")
        assert "600001" in text and "600002" in text
        q_sel = urllib.parse.urlencode({"date": dates[30], "scope": "selected"})
        status, _, raw_sel = _http(base, "/api/export/pool.csv?" + q_sel)
        assert status == 200 and "600001" in raw_sel.decode("utf-8-sig")
        assert "600002" not in raw_sel.decode("utf-8-sig")
        q = urllib.parse.urlencode({"date": dates[30], "scope": "selected"})
        status, _, raw = _http(base, "/api/export/history.csv?" + q)
        assert status == 200 and raw.startswith(b"\xef\xbb\xbf")
        hist_text = raw.decode("utf-8-sig")
        assert hist_text.startswith("入选,交易日,股票代码")
        assert "600001" in hist_text
        status, _, raw = _http(base, "/api/export/history.csv")
        assert status == 200 and "信号日,股票代码" in raw.decode("utf-8-sig")
        assert "600001" in raw.decode("utf-8-sig")

        # 手动更新：用桩替换后台任务启动（不访问网络），验证接口状态码与参数
        calls: list[tuple] = []

        def fake_start(requested_date=None, force=False, job_fn=None, reload_fn=None):
            calls.append((requested_date, force))
            return {"started": True, "already_running": False,
                    "task": {"task_id": "t1", "status": "running", "stage": "starting",
                             "message": "stub", "progress": 0.0, "processed": 0, "total": 0}}

        orig_start = ctx.update_task.start
        ctx.update_task.start = fake_start
        try:
            status, _, raw = _http(base, "/api/update", "POST", {"force": True})
            assert status == 202 and json.loads(raw)["started"] is True
            assert calls == [(None, True)]

            def fake_start_busy(requested_date=None, force=False, job_fn=None, reload_fn=None):
                return {"started": False, "already_running": True,
                        "task": {"task_id": "t1", "status": "running", "progress": 0.3}}

            ctx.update_task.start = fake_start_busy
            status, _, raw = _http(base, "/api/update", "POST", {"force": False, "date": dates[30]})
            body = json.loads(raw)
            assert status == 200 and body["already_running"] is True
        finally:
            ctx.update_task.start = orig_start

        # 参数/接口不存在
        status, _, raw = _http(base, "/api/not-exist")
        assert status == 404
    finally:
        httpd.shutdown()
        httpd.server_close()
        th.join(timeout=5)


# ------------------------------------------------------------------ 单文件 HTML 与更新流程
def test_standalone_html_build_embeds_payload_without_server(tmp_path):
    from config import make_settings
    from services.standalone import render_standalone_html
    rd = build_research_data(tmp_path, {"code": "600001", "name": "正常股份"})
    settings = make_settings(tmp_path)
    out = tmp_path / "standalone.html"
    info = render_standalone_html(rd, settings, output_path=out)
    assert out.exists() and info["bytes"] == out.stat().st_size and info["trade_date"] == rd.trade_date
    html = out.read_text(encoding="utf-8")
    # 单文件：无外部脚本引用（ECharts 与数据引擎均内联），包含单文件标记与离线数据节点
    assert '<script src="' not in html
    assert "window.ASTOCK_STANDALONE = true;" in html
    assert 'id="astock-data"' in html
    assert "V1.2 单文件离线数据引擎" in html
    assert "echarts" in html.lower()
    # 导出链接修复为 .csv
    assert '"/api/export/" + kind + ".csv?"' in html
    # 解压内嵌数据可还原完整研究快照
    m = re.search(r'<script id="astock-data" type="application/octet-stream">([^<]+)</script>', html)
    assert m is not None
    payload = json.loads(gzip.decompress(base64.b64decode(m.group(1))).decode("utf-8"))
    assert payload["trade_date"] == rd.trade_date
    assert len(payload["dates"]) == rd.D
    assert len(payload["stocks"]) == 1
    assert payload["stocks"][0]["c"] == "600001"
    assert len(payload["stocks"][0]["b"]) == rd.D
    assert payload["builtin_default_params"]["max_range"] == 1.25
    assert payload["quality"]["run"]["run_id"] == rd.run_id
    assert "issues_by_code" in payload and "seals" in payload and "cfg" in payload
    assert payload["daily"]["schedule"] and payload["daily"]["protection"]["calendar_validation"] is True


def test_standalone_stream_matches_snapshot_and_preserves_bar_layout(tmp_path, monkeypatch):
    from services import standalone
    rd = build_research_data(
        tmp_path,
        {"code": "600002", "name": "空缺测试", "missing_indices": [1]},
        {"code": "600001", "name": '带引号的“股票”', "status_overrides": {2: {"stock_name": '旧名"甲"'}}},
    )
    rd.adj["600001"][0] = (7.12345678, 8.0, 7.0, 7.5)
    rd.adj["600001"][1] = None
    monkeypatch.setattr(standalone, "now_iso", lambda: "2026-01-01T00:00:00+08:00")
    expected = standalone.collect_payload(rd, rd.settings)
    first, second = expected["stocks"]
    assert first["c"] == "600001" and first["nm"]["2"] == '旧名"甲"'
    assert len(first["b"][0]) == 21 and first["b"][0][:4] == [5, 5, 4.8, 5]
    assert first["b"][0][9:13] == [7.123457, 8, 7, 7.5]
    assert first["b"][1][9:13] == [None] * 4 and second["b"][1] is None
    out = tmp_path / "snapshot.html"
    for supplied in (None, {"stocks": [], "note": "自定义快照"}):
        info = standalone.render_standalone_html(rd, rd.settings, out, payload=supplied)
        match = re.search(rb'id="astock-data"[^>]*>([^<]+)</script>', out.read_bytes())
        compressed = base64.b64decode(match[1], validate=True)
        decoded = gzip.decompress(compressed)
        assert len(compressed) == info["gzip_bytes"]
        assert len(decoded) == info["payload_json_bytes"]
        assert json.loads(decoded) == (expected if supplied is None else supplied)


def test_standalone_failed_replace_keeps_previous_html(tmp_path, monkeypatch):
    from services import standalone
    rd = build_research_data(tmp_path, {"code": "600001", "name": "测试"})
    out = tmp_path / "site" / "index.html"
    out.parent.mkdir()
    out.write_bytes(b"previous")

    def fail_replace(src, dst):
        assert src.is_file() and dst == out
        raise PermissionError("file in use")

    monkeypatch.setattr(standalone.os, "replace", fail_replace)
    with pytest.raises(PermissionError, match="file in use"):
        standalone.render_standalone_html(rd, rd.settings, out, payload={"stocks": []})
    assert out.read_bytes() == b"previous"
    assert list(out.parent.iterdir()) == [out]


def test_cli_parser_has_html_commands():
    from main import build_parser
    parser = build_parser()
    args = parser.parse_args(["build-html", "--output", "x.html"])
    assert args.command == "build-html" and args.output == "x.html"
    args2 = parser.parse_args(["update-html", "--force", "--date", "2026-12-14"])
    assert args2.command == "update-html" and args2.force is True and args2.requested_date == "2026-12-14"
    args3 = parser.parse_args(["collect", "--no-html", "--html-output", "y.html"])
    assert args3.no_html is True and args3.html_output == "y.html"


def test_update_html_and_collect_commands_rebuild_html(tmp_path, monkeypatch):
    import main as main_mod
    from services import hot_behavior
    rd = build_research_data(tmp_path, {"code": "600001", "name": "正常股份"})
    calls = []

    def fake_collect(settings_arg, requested_date=None, force=False, progress_callback=None):
        calls.append((requested_date, force))
        return {"status": "success", "data_ready": True, "trade_date": rd.trade_date, "run_id": rd.run_id}

    # 模型仍使用合成行情运行，避免测试日期接近当前日期时触发真实网络采集。
    monkeypatch.setattr(hot_behavior, "fetch_and_save_lhb_date", lambda *a, **kw: 0)
    monkeypatch.setattr(hot_behavior, "fetch_and_save_seat_date", lambda *a, **kw: {})
    monkeypatch.setattr(main_mod, "run_collection", fake_collect)
    monkeypatch.setattr(main_mod, "ensure_runtime", lambda settings: None)

    out1 = tmp_path / "update_out.html"
    rc = main_mod.main(["update-html", "--data-dir", str(tmp_path), "--force", "--output", str(out1)])
    assert rc == 0 and calls == [(None, True)] and out1.exists()
    assert "window.ASTOCK_STANDALONE = true;" in out1.read_text(encoding="utf-8")

    out2 = tmp_path / "collect_out.html"
    rc2 = main_mod.main(["collect", "--data-dir", str(tmp_path), "--html-output", str(out2)])
    assert rc2 == 0 and out2.exists() and len(calls) == 2
    # --no-html 不重建
    out3 = tmp_path / "collect_nohtml.html"
    rc3 = main_mod.main(["collect", "--data-dir", str(tmp_path), "--no-html", "--html-output", str(out3)])
    assert rc3 == 0 and not out3.exists()
