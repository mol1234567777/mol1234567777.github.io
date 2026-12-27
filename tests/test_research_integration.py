# -*- coding: utf-8 -*-
"""ResearchData 集成测试：筛选、历史状态、未来数据隔离、研究指标、封板口径。"""
from __future__ import annotations

import json
import sqlite3

from database.db import init_db
from config import make_settings
from database.seal_records import refresh_limit_up_seal_records
from services.research import ResearchData
from tests.conftest import base_params, build_research_data, seed_run, seed_stock, trading_dates


def test_snapshot_orders_adjusted_bars_per_stock_without_filling_missing_days(tmp_path):
    dates = trading_dates(6)
    rd = build_research_data(
        tmp_path,
        {"code": "600001", "name": "甲", "signal_idx": 1, "suspended_indices": [2], "missing_indices": [3]},
        {"code": "600002", "name": "乙", "signal_idx": 4, "signal_close": 6.0},
        dates=dates,
    )
    with sqlite3.connect(rd.settings.db_path) as conn:
        # 模拟历史补录，令 SQLite 顺序扫描的物理行序与交易日顺序相反。
        conn.execute("UPDATE stock_daily_adjusted SET rowid = -rowid")
        conn.execute("UPDATE collection_runs SET window_start = ?", (dates[1],))
    conn.close()
    rd = ResearchData(rd.settings)
    assert rd.dates == dates[1:]
    a, b = rd.raw["600001"], rd.raw["600002"]
    assert a[0][4] is None and b[0][4] is None
    assert a[1:3] == [None, None] and rd.adj["600001"][1:3] == [None, None]
    assert a[3][4] == 5.5 and b[3][4] == 5.0
    assert a[3][9] == (a[3][3] / 5.5 - 1) * 100
    assert b[4][4] == 6.0


def test_snapshot_only_uses_provider_report_for_same_run(tmp_path):
    rd = build_research_data(tmp_path, {"code": "600001", "name": "报告测试"})
    report = rd.settings.export_dir / "latest_collection_report.json"
    report.parent.mkdir(exist_ok=True)
    providers = {"probes": [{"provider": "ths", "ok": True}], "runtime": {}, "notes": ["测试"]}
    for run_id in (rd.run_id, "another-run"):
        report.write_text(json.dumps({"run": {"run_id": run_id}, "providers": providers}), encoding="utf-8")
        data = ResearchData(rd.settings).quality()["sources"]["providers"]
        assert data == (providers if run_id == rd.run_id else {"probes": [], "notes": []})


def test_standard_signal_selected_and_forward_metrics(tmp_path):
    rd = build_research_data(tmp_path, {"code": "600001", "name": "测试股份"})
    dates = rd.dates
    assert rd.D == 55
    i = 30
    ev = rd.evaluate_stock("600001", i, base_params())
    assert ev is not None and ev["eligible"] is True
    assert ev["hit_limit_up"] is True and ev["closed_at_limit"] == 1 and ev["sealed_limit_up"] == 1
    m = ev["metrics"]
    assert abs(m["r30"] - 5.0 / 4.8) < 1e-3
    assert abs(m["avg_turnover"] - 2.0) < 1e-6
    assert m["limit_count"] == 1
    # 研究指标：前 30 日横盘 → 斜率≈0、标准差≈0；当日量/额为前 30 日的 3 倍 / 3.2 倍
    assert abs(m["lr_slope_30"]) < 1e-9
    assert abs(m["close_std_30"]) < 1e-9
    assert abs(m["vol_ratio_30"] - 3.0) < 1e-6
    assert abs(m["amount_ratio_30"] - 3.2) < 1e-6

    sc = rd.screen(dates[i], base_params())
    assert sc["summary"]["hit_limit_up_count"] == 1
    assert sc["summary"]["sealed_limit_count"] == 1
    assert sc["summary"]["selected_count"] == 1
    assert sc["selected"][0]["code"] == "600001"
    # 目标日（最后一天）没有涨停候选
    sc_last = rd.screen(dates[-1], base_params())
    assert sc_last["summary"]["total_limit_up"] == 0

    hist = rd.history(base_params())
    assert hist["signal_count"] == 1
    sig = hist["signals"][0]
    assert sig["trade_date"] == dates[30]
    # A r5：信号日收盘 5.5 -> i+5 收盘 5.60+0.05*5=5.85
    assert sig["r5"] == round((5.85 / 5.5 - 1) * 100, 2)
    assert sig["a_status"]["5"] == "complete"
    # B b5：次日(i+1)开盘 5.60 买入，i+5 收盘 5.85 卖出（修复偏移后）
    assert sig["b5"] == round((5.85 / 5.60 - 1) * 100, 2)
    assert sig["b_status"]["5"] == "complete"
    assert sig["max_gain_observation_complete"] is True
    assert sig["vol_ratio_30"] == 3.0
    assert hist["a_stats"]["r5"]["n"] == 1
    assert hist["b_stats"]["b5"]["n"] == 1


def test_future_data_quality_errors_do_not_pollute_history(tmp_path):
    # 构造含未来 error 质量日志与未来缺失行情的数据，历史信号日 30 仍应通过
    dates = trading_dates(55)
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', 'x')", (d,))
    seed_run(conn, dates)
    # 信号日之后（索引 40 起）行情缺失
    seed_stock(conn, "600001", "测试股份", dates, signal_idx=30, missing_indices=(40, 41, 42))
    # 注入未来日期的 error 质量日志（以及整窗错误）
    for k in range(3):
        conn.execute(
            "INSERT INTO data_quality_logs (run_id, trade_date, stock_code, check_name, severity, passed, "
            "metric_value, expected, message, created_at) VALUES (?, ?, '600001', 'missing_trading_days', 'error', 0, "
            "3, 'no gaps', '未来日期 2026-xx 缺失（不应影响过去）', '2026-01-01T00:00:00+08:00')",
            ("TEST-RUN-1", dates[40 + k]),
        )
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))
    ev = rd.evaluate_stock("600001", 30, base_params())
    assert ev is not None
    assert ev["checks"]["data"] is True
    assert ev["eligible"] is True
    assert ev["asof_errors"] == []
    sc = rd.screen(dates[30], base_params())
    assert sc["summary"]["selected_count"] == 1
    # 历史复盘：5 日周期完整可统计，10/20 日周期因未来缺失被标记为 missing_bar 且不进入对应完整统计
    hist = rd.history(base_params())
    assert hist["signal_count"] == 1
    sig = hist["signals"][0]
    assert sig["a_status"]["5"] == "complete" and sig["r5"] is not None
    assert sig["a_status"]["10"] == "missing_bar" and sig["r10"] is None
    assert hist["a_stats"]["r5"]["n"] == 1
    assert hist["a_stats"]["r10"]["n"] == 0
    assert hist["a_stats"]["r10"]["excluded_incomplete"] == 1
    assert hist["a_stats"]["max_gain"]["n"] == 0
    assert hist["a_stats"]["max_gain"]["incomplete_excluded"] == 1
    assert hist["b_status_counts"]["10"]["missing_bar"] == 1
    # 质量页仍保留全局 error 日志展示
    q = rd.quality()
    assert q["error_stock_count"] == 1


def test_missing_bar_before_signal_fails_data_condition(tmp_path):
    dates = trading_dates(55)
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', 'x')", (d,))
    seed_run(conn, dates)
    seed_stock(conn, "600001", "测试股份", dates, signal_idx=30, missing_indices=(10,))
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))
    ev = rd.evaluate_stock("600001", 30, base_params())
    assert ev["checks"]["data"] is False
    assert ev["eligible"] is False
    assert ev["asof_errors"]
    # 未要求排除数据异常时，只要其他条件满足仍可入选（数据条件跳过）
    ev2 = rd.evaluate_stock("600001", 30, base_params(exclude_errors=0))
    assert ev2["checks"]["data"] is True


def test_historical_status_history_prevents_st_and_survivorship_bias(tmp_path):
    dates = trading_dates(55)
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', 'x')", (d,))
    seed_run(conn, dates)
    # A：当前正常入池，但信号日历史状态为 ST（in_universe=0）→ 历史筛选应排除
    seed_stock(conn, "600001", "历史ST股", dates, signal_idx=30,
               status_overrides={30: {"is_st": 1, "in_universe": 0, "stock_name": "ST测试"}})
    # B：当前为 ST 且不在当前股票池（in_universe=0），但信号日历史状态正常 → 历史筛选应可用（非当前池幸存者偏差）
    seed_stock(conn, "600002", "历史正常股", dates, signal_idx=30,
               current_in_universe=0, current_is_st=1)
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))
    ev_a = rd.evaluate_stock("600001", 30, base_params())
    assert ev_a is not None
    assert ev_a["universe_eligible"] is False
    assert ev_a["eligible"] is False
    ev_b = rd.evaluate_stock("600002", 30, base_params())
    assert ev_b is not None
    assert ev_b["universe_eligible"] is True
    assert ev_b["eligible"] is True
    assert ev_b["name"] == "历史正常股"
    sc = rd.screen(dates[30], base_params())
    assert [s["code"] for s in sc["selected"]] == ["600002"]


def test_first_board_window_and_signal_day_not_in_friction_window(tmp_path):
    dates = trading_dates(55)
    db_path = tmp_path / "database.db"
    conn = init_db(db_path)
    for d in dates:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', 'x')", (d,))
    seed_run(conn, dates)
    # 30 日窗口外（i-30=0）有涨停：仍符合 30 日首板
    seed_stock(conn, "600001", "窗口外涨停", dates, signal_idx=30,
               limit_overrides={0: {"hit_limit_up": 1, "closed_at_limit": 1, "sealed_limit_up": 1,
                                    "computed_is_limit_up": 1, "is_limit_up": 1}})
    conn.commit()
    conn.close()
    rd = ResearchData(make_settings(tmp_path))
    ev = rd.evaluate_stock("600001", 30, base_params())
    assert ev["metrics"]["limit_count"] == 1 and ev["checks"]["first_board"] is True
    assert ev["metrics"]["h30"] == 5.0  # 信号日 5.5 未被错误计入前 30 日摩擦窗口
    # 窗口内（i-10=20）有涨停：非首板
    db_path2 = tmp_path / "db2"
    db_path2.mkdir()
    dates2 = dates
    conn = init_db(db_path2 / "database.db")
    for d in dates2:
        conn.execute("INSERT OR REPLACE INTO trading_calendar VALUES (?, 'test', 'x')", (d,))
    seed_run(conn, dates2)
    seed_stock(conn, "600001", "窗口内涨停", dates2, signal_idx=30,
               limit_overrides={20: {"hit_limit_up": 1, "closed_at_limit": 1, "sealed_limit_up": 1,
                                     "computed_is_limit_up": 1, "is_limit_up": 1}})
    conn.commit()
    conn.close()
    rd2 = ResearchData(make_settings(db_path2))
    ev2 = rd2.evaluate_stock("600001", 30, base_params())
    assert ev2["metrics"]["limit_count"] == 2 and ev2["checks"]["first_board"] is False


def test_core_limit_up_definition_uses_close_at_limit_not_official_pool(tmp_path):
    # 收盘触板但官方未封板（炸板）：核心口径 hit_limit_up=1 应进入策略筛选，sealed=0 仅作验证
    rd = build_research_data(tmp_path, {"code": "600001", "name": "炸板股份", "sealed_at_signal": 0})
    ev = rd.evaluate_stock("600001", 30, base_params())
    assert ev["hit_limit_up"] is True and ev["closed_at_limit"] == 1
    assert ev["sealed_limit_up"] == 0
    assert ev["eligibility"] if "eligibility" in ev else True
    assert ev["eligible"] is True
    sc = rd.screen(rd.dates[30], base_params())
    assert sc["summary"]["hit_limit_up_count"] == 1
    assert sc["summary"]["sealed_limit_count"] == 0
    assert sc["summary"]["selected_count"] == 1
    # 官方封板仅验证：封板记录正确标记 broken
    conn = init_db(tmp_path / "database.db")
    refresh_limit_up_seal_records(conn, dates=rd.dates)
    conn.commit()
    row = conn.execute("SELECT sealing_status, broken_limit_up, resealed FROM limit_up_seal_records "
                       "WHERE stock_code='600001' AND trade_date=?", (rd.dates[30],)).fetchone()
    conn.close()
    assert dict(row) == {"sealing_status": "broken", "broken_limit_up": 1, "resealed": 0}
    sd = rd.stock_detail("600001", rd.dates[30], base_params())
    assert sd["at_date"]["hit_limit_up"] is True
    assert sd["at_date"]["sealed_limit_up"] == 0
