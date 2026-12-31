# -*- coding: utf-8 -*-
"""更新速度优化回归测试：数据源顺序/并发上限、同花顺 v6 快路径、有界并发提前取消、
主数据源熔断切换、增量状态刷新与数据快照读取一致性。"""
from __future__ import annotations

import pytest

from config import make_settings
from database.db import get_connection
from database.status_history import refresh_stock_status_history
from tests.conftest import build_research_data


def test_default_provider_order_workers_and_provider_caps(tmp_path):
    from collectors.quotes import _provider_workers
    s = make_settings(tmp_path)
    assert s.quote_providers == ("ths", "eastmoney", "baostock", "sina")
    assert s.max_workers == 24
    assert _provider_workers("ths", s) == 24
    assert _provider_workers("eastmoney", s) == 8
    assert _provider_workers("sina", s) == 8
    assert _provider_workers("baostock", s) == 8
    s2 = make_settings(tmp_path, max_workers=4)
    assert _provider_workers("ths", s2) == 4
    assert _provider_workers("eastmoney", s2) == 4


def test_ths_v6_last_fast_path_skips_year_files_and_falls_back_when_needed(monkeypatch):
    import collectors.providers as P

    def make_rows(day_list):
        return [{"trade_date": d, "open": 5.0, "high": 5.5, "low": 4.9, "close": 5.5,
                 "volume_shares": 1000.0, "amount_yuan": 5500.0, "turnover_rate_pct": 2.0} for d in day_list]

    dates = ["2026-07-20", "2026-08-03", "2026-12-11", "2026-12-14"]
    calls = {"last": [], "year": []}

    def fake_last(code, fq, retries, backoff):
        calls["last"].append(fq)
        return make_rows(dates)

    def fake_year(code, fq, year, retries, backoff):
        calls["year"].append(fq)
        return make_rows(dates)

    monkeypatch.setattr(P, "_ths_fetch_last", fake_last)
    monkeypatch.setattr(P, "_ths_fetch_year", fake_year)
    monkeypatch.setattr(P, "_ths_fetch_realhead", lambda *a, **k: None)

    b = P._fetch_ths_bundle("600000", "2026-07-20", "2026-12-14", 2, 1.0)
    assert calls["year"] == []  # last.js 覆盖窗口起点，无需年度大文件
    assert sorted(calls["last"]) == ["00", "01"]
    assert len(b["raw"]) == len(dates) and len(b["adjusted"]) == len(dates)
    assert b["raw"][-1]["trade_date"] == "2026-12-14"
    assert b["adjusted"][-1]["trade_date"] == "2026-12-14"

    # last.js 未覆盖窗口起点时必须回退年度文件补齐
    calls["last"].clear()
    calls["year"].clear()

    def short_last(code, fq, retries, backoff):
        calls["last"].append(fq)
        return make_rows(["2026-12-11", "2026-12-14"])

    monkeypatch.setattr(P, "_ths_fetch_last", short_last)
    b2 = P._fetch_ths_bundle("600000", "2026-07-20", "2026-12-14", 2, 1.0)
    assert sorted(calls["year"]) == ["00", "01"]
    assert min(r["trade_date"] for r in b2["raw"]) == "2026-07-20"


def test_bounded_thread_pool_stops_submitting_after_early_break(tmp_path, monkeypatch):
    import collectors.quotes as Q
    s = make_settings(tmp_path, max_workers=4)
    called = []

    def fake_fetch(provider, code, start, end, retries, backoff):
        called.append(code)
        return {"stock_code": code, "provider": provider, "raw": [], "adjusted": []}

    monkeypatch.setattr(Q, "fetch_bundle", fake_fetch)
    codes = [f"60{i:04d}" for i in range(200)]
    gen = Q.fetch_bundles_for_stocks(codes, "2026-12-01", "2026-12-14", "ths", s)
    first = next(gen)
    assert first["stock_code"] in codes
    gen.close()
    # 有界提交：初始只提交 2×workers 个任务，调用方提前停止后不再提交剩余股票
    assert len(called) <= 8


def test_status_history_incremental_skips_unchanged_and_refreshes_changed(tmp_path):
    rd = build_research_data(tmp_path, {"code": "600001", "name": "正常股份", "signal_idx": 54})
    settings = make_settings(tmp_path)
    conn = get_connection(settings.db_path)
    try:
        r1 = refresh_stock_status_history(conn, dates=rd.dates)
        assert r1["rows_updated"] > 0
        r2 = refresh_stock_status_history(conn, dates=rd.dates)
        assert r2["rows_updated"] == 0 and r2["rows"] == r1["rows"]
        # 修改基础名称后历史状态需被增量更新
        conn.execute("UPDATE stock_basic SET name = '改名股份' WHERE stock_code = '600001'")
        conn.commit()
        r3 = refresh_stock_status_history(conn, dates=rd.dates)
        assert r3["rows_updated"] > 0
        row = conn.execute(
            "SELECT stock_name FROM stock_status_history WHERE stock_code='600001' ORDER BY trade_date LIMIT 1"
        ).fetchone()
        assert row[0] == "改名股份"
    finally:
        conn.close()


@pytest.mark.parametrize("history_only", [False, True])
def test_primary_provider_circuit_breaker_switches_to_ths(tmp_path, monkeypatch, history_only):
    """主数据源连续失败 8 只即熔断，不再把全部股票跑完；备用 THS 完成剩余股票并成功。"""
    import services.pipeline as PL
    from collectors.providers import new_bundle
    from database.db import init_db
    from utils import now_iso

    target = "2026-12-14"
    codes = [f"6000{i:02d}" for i in range(20)]

    def fake_refresh_calendar(conn):
        return {"ok": True}

    def fake_resolve(conn, requested_date, cutoff, now=None):
        return target, "测试指定交易日"

    def fake_sync_stock_basic(conn, snapshot_date):
        for i, code in enumerate(codes):
            conn.execute(
                "INSERT OR REPLACE INTO stock_basic (stock_code, name, exchange, board, list_date, is_st, is_delisting, "
                "in_universe, exclude_reason, industry, source, snapshot_date, updated_at) "
                "VALUES (?, ?, 'SH', '主板', '2020-01-01', 0, 0, 1, NULL, '测试行业', 'test', ?, ?)",
                (code, f"测试{i:02d}", snapshot_date, now_iso()),
            )
        conn.commit()
        return {"ok": True, "total": len(codes)}

    def fake_window(conn, trade_date, lookback_days, buffer_days):
        prior = "2026-12-11"
        return {"window_start": prior if history_only else trade_date, "window_end": trade_date,
                "fetch_start": prior if history_only else trade_date,
                "window_dates": [prior, trade_date] if history_only else [trade_date],
                "fetch_start_buffer": prior if history_only else trade_date}

    probes = []
    primary_calls = []

    def fake_probe(provider, end_date, retries=0, backoff=0.5):
        probes.append(provider)
        return {"provider": provider, "ok": True, "error_type": None, "error_message": None,
                "elapsed_seconds": 0.01, "checked_at": now_iso()}

    def fake_fetch_bundles(keys, start, end, provider, settings, chunk_size=8):
        if provider == "eastmoney" and not history_only:
            for code in keys:
                primary_calls.append(code)
                b = new_bundle("eastmoney", code)
                b.update(raw_error="eastmoney 被限流", raw_error_type="ProviderRateLimitError",
                         adjusted_error="跳过：不复权行情获取失败", adjusted_error_type="Skipped",
                         stock_code=code)
                yield b
        else:
            for code in keys:
                if provider == "eastmoney":
                    primary_calls.append(code)
                day = "2026-12-11" if history_only and provider == "eastmoney" else target
                row = {"trade_date": day, "open": 5.0, "high": 5.5, "low": 4.9, "close": 5.5,
                       "prev_close": 5.0, "prev_close_source": "ths_realtime_official",
                       "volume_shares": 1000.0, "amount_yuan": 5500.0, "amplitude_pct": 12.0,
                       "pct_change_pct": 10.0, "change_amount": 0.5, "turnover_rate_pct": 2.0,
                       "source": "ths:10jqka"}
                adj = {"trade_date": day, "open": 5.0, "high": 5.5, "low": 4.9, "close": 5.5,
                       "qfq_factor": 1.0, "volume_shares": 1000.0, "amount_yuan": 5500.0,
                       "turnover_rate_pct": 2.0, "source": "ths:10jqka"}
                b = new_bundle("ths", code)
                b.update(raw_provider="ths:10jqka", adjusted_provider="ths:10jqka",
                         raw=[dict(row)], adjusted=[dict(adj)],
                         status=[{"trade_date": day, "is_trading": 1, "is_st": None, "source": "ths:10jqka"}],
                         stock_code=code)
                yield b

    def fake_pools(conn, window_dates, trade_date, workers=4, retries=2, backoff=1.0):
        return {"status": "unavailable", "dates_total": len(window_dates), "dates_verified": 0,
                "dates_failed": len(window_dates), "failed_dates": [], "error": "test"}

    captured = {}

    def fake_report(conn, run_id, quality, runtime, settings):
        captured.update(runtime)
        return {"markdown": str(tmp_path / "report.md"), "markdown_display": "report.md", "json": str(tmp_path / "report.json")}

    monkeypatch.setattr(PL, "refresh_trading_calendar", fake_refresh_calendar)
    monkeypatch.setattr(PL, "resolve_target_trade_date", fake_resolve)
    monkeypatch.setattr(PL, "has_successful_full_run", lambda conn, td: False)
    monkeypatch.setattr(PL, "sync_stock_basic", fake_sync_stock_basic)
    monkeypatch.setattr(PL, "build_trading_window", fake_window)
    monkeypatch.setattr(PL, "probe_provider", fake_probe)
    monkeypatch.setattr(PL, "fetch_bundles_for_stocks", fake_fetch_bundles)
    monkeypatch.setattr(PL, "fetch_and_reconcile_pools", fake_pools)
    monkeypatch.setattr(PL, "write_collection_report", fake_report)
    monkeypatch.setattr(PL, "shutdown_baostock_session", lambda: None)

    settings = make_settings(tmp_path, quote_providers=("eastmoney", "ths"), max_workers=4)
    init_db(settings.db_path).close()
    res = PL.run_collection(settings, requested_date=target)
    assert res["status"] == "success" and res["raw_ok"] == len(codes)
    assert probes[:2] == ["eastmoney", "ths"]
    notes = " ".join(captured.get("notes") or [])
    assert len(primary_calls) == 8
    assert "熔断" in notes and "eastmoney" in notes
    if not history_only:
        assert "熔断" in notes and "eastmoney" in notes
    else:
        assert res["quality"]["target_date_coverage"] == 1.0
        assert res["raw_ok"] == len(codes)
    conn = get_connection(settings.db_path)
    try:
        run = conn.execute("SELECT provider_raw, succeeded_stocks FROM collection_runs ORDER BY started_at DESC LIMIT 1").fetchone()
        assert run["provider_raw"] == "eastmoney"
        assert run["succeeded_stocks"] == len(codes)
    finally:
        conn.close()


def test_baostock_pool_bounded_submission_and_immediate_break(tmp_path, monkeypatch):
    import collectors.quotes as Q
    from concurrent.futures import Future

    created = []
    class FakeExecutor:
        def __init__(self, max_workers, **kwargs):
            self.max_workers = max_workers
            self.submitted = []
            self.closed = None
            created.append(self)
        def submit(self, fn, task):
            future = Future()
            self.submitted.append((task, future))
            # Complete one chunk; all others stay queued to exercise cancellation.
            if len(self.submitted) == 1:
                future.set_result([{"stock_code": c} for c in task[0]])
            return future
        def shutdown(self, wait=True, cancel_futures=False):
            self.closed = (wait, cancel_futures)

    monkeypatch.setattr(Q, "ProcessPoolExecutor", FakeExecutor)
    settings = make_settings(tmp_path, max_workers=8)
    codes = [f"60{i:04d}" for i in range(3053)]
    gen = Q.fetch_bundles_for_stocks(codes, "2026-06-01", "2026-12-31", "baostock", settings)
    first = next(gen)
    assert first["stock_code"] in codes
    gen.close()
    executor = created[0]
    assert len(executor.submitted) == 16  # 2 x 8, not all 382 chunks
    assert executor.closed == (False, True)
    assert all(f.cancelled() for _, f in executor.submitted[1:])


def test_baostock_pool_complete_all_codes(tmp_path, monkeypatch):
    import collectors.quotes as Q
    from concurrent.futures import Future
    created = []
    class FakeExecutor:
        def __init__(self, **kwargs):
            self.futures = []
            created.append(self)
        def submit(self, fn, task):
            f = Future()
            f.set_result([{"stock_code": c} for c in task[0]])
            self.futures.append(f)
            return f
        def shutdown(self, wait=True, cancel_futures=False):
            assert wait is True and cancel_futures is True
    monkeypatch.setattr(Q, "ProcessPoolExecutor", FakeExecutor)
    codes = [f"60{i:04d}" for i in range(49)]
    settings = make_settings(tmp_path, max_workers=2)
    got = list(Q.fetch_bundles_for_stocks(codes, "2026-12-01", "2026-12-31", "baostock", settings))
    assert sorted(x["stock_code"] for x in got) == sorted(codes)
    assert len(created[0].futures) == 7


@pytest.mark.parametrize("fresh_second", [False, True])
def test_probe_requires_target_bar_and_checks_second_stock(monkeypatch, fresh_second):
    import collectors.providers as P
    calls = []
    def fake_fetch(provider, code, start, end, **kwargs):
        calls.append(code)
        return {"raw": [{"trade_date": end if fresh_second and code=="000001" else "2026-12-30",
                         "close": 10}]}
    monkeypatch.setattr(P, "fetch_bundle", fake_fetch)
    result = P.probe_provider("ths", "2026-12-31")
    assert result["ok"] is fresh_second
    assert calls == ["600000", "000001"]
    if not fresh_second:
        assert result["error_type"] == "TargetDateMissing"


def test_baostock_probe_rejects_old_only(monkeypatch):
    import collectors.providers as P
    calls=[]
    def fake_query(fields, code, start, end, adj, retries, backoff):
        calls.append(code)
        return [{"date": "2026-12-30", "tradestatus": "1", "close": "10"}]
    monkeypatch.setattr(P, "_bs_query", fake_query)
    monkeypatch.setattr(P, "shutdown_baostock_session", lambda: None)
    assert P.probe_provider("baostock", "2026-12-31")["error_type"] == "TargetDateMissing"
    assert len(calls) == 2


def test_ths_rate_limit_429_is_not_retried(monkeypatch):
    import collectors.providers as P
    class Resp:
        status_code = 429
    class Session:
        def __init__(self):
            self.requests = 0
        def get(self, *args, **kwargs):
            self.requests += 1
            return Resp()
    session = Session()
    monkeypatch.setattr(P, "_ths_session", lambda: session)
    with pytest.raises(P.ProviderRateLimitError):
        P._retry_call(lambda: P._ths_get_text("https://example.invalid"), "ths", 3, 0)
    assert session.requests == 1
