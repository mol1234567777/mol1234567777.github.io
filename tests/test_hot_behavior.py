# -*- coding: utf-8 -*-
"""游资行为与趋势拐点模型：双模型评分、席位/板块/情绪、每日信号与网站数据快照测试。"""
from __future__ import annotations

import sqlite3

from config import make_settings
from services.hot_behavior import (
    BOTTOM_DIMENSIONS, BOTTOM_FACTORS, BOTTOM_GRADES, BOTTOM_WEIGHTS,
    LAUNCH_DIMENSIONS, LAUNCH_WEIGHTS,
    RISK_DIMENSIONS, RISK_WEIGHTS, _classify_seat_name, _launch_level, _lifecycle_stage,
    _normalize_seat_name, _risk_level, _score_price_break, _score_price_structure,
    _signal_label, _score_volume_launch, _score_volume_risk,
    connect_hot_behavior, export_bottom_csv, export_hot_behavior_csv,
    load_bottom_payload, load_hot_behavior_payload,
    _attach_forward_metrics, _score_bottom_stock, refresh_seat_profiles, run_hot_behavior_for_date,
)


def _dates(n: int) -> list[str]:
    out = []
    y, m, d = 2026, 1, 5
    while len(out) < n:
        out.append(f"{y:04d}-{m:02d}-{d:02d}")
        d += 1
        if d > 28:
            d = 1
            m += 1
            if m > 12:
                m = 1
                y += 1
    return out


def _make_db(tmp_path):
    tmp_path.mkdir(parents=True, exist_ok=True)
    settings = make_settings(tmp_path)
    dates = _dates(32)
    signal_date = dates[25]
    conn = sqlite3.connect(str(settings.db_path))
    conn.executescript(
        """
        CREATE TABLE trading_calendar (trade_date TEXT PRIMARY KEY);
        CREATE TABLE stock_basic (
            stock_code TEXT PRIMARY KEY, name TEXT, board TEXT, list_date TEXT,
            is_st INTEGER DEFAULT 0, is_delisting INTEGER DEFAULT 0, industry TEXT
        );
        CREATE TABLE stock_daily (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            pct_change_pct REAL, turnover_rate_pct REAL, volume_shares REAL, amount_yuan REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_limit_info (
            stock_code TEXT, trade_date TEXT, closed_at_limit INTEGER, hit_limit_up INTEGER,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_daily_adjusted (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_status_history (
            trade_date TEXT, stock_code TEXT, stock_name TEXT, is_st INTEGER, is_delisting INTEGER,
            list_status TEXT, trade_status TEXT, board TEXT, PRIMARY KEY (trade_date, stock_code)
        );
        CREATE TABLE limit_up_seal_records (
            trade_date TEXT, stock_code TEXT, sealed_limit_up INTEGER, broken_limit_up INTEGER,
            PRIMARY KEY (trade_date, stock_code)
        );
        """
    )

    conn.executemany("INSERT INTO trading_calendar VALUES (?)", [(d,) for d in dates])

    def add_stock(code, name, board, series, is_st=0, sector=("C39", "C39 计算机、通信和其他电子设备制造业")):
        conn.execute("INSERT INTO stock_basic VALUES (?,?,?,?,?,?,?)",
                     (code, name, board, "2010-01-01", is_st, 0, sector[1]))
        for idx, (dt, o, h, l, c, pct, turn, vol, amt, limit, seal, broken) in enumerate(series):
            conn.execute("INSERT INTO stock_daily VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (code, dt, o, h, l, c, pct, turn, vol, amt))
            conn.execute("INSERT INTO stock_limit_info VALUES (?,?,?,?)", (code, dt, limit, limit))
            conn.execute("INSERT INTO stock_daily_adjusted VALUES (?,?,?,?,?,?)", (code, dt, o, h, l, c))
            conn.execute("INSERT INTO limit_up_seal_records VALUES (?,?,?,?)", (dt, code, seal, broken))
        hb = connect_hot_behavior(settings)
        try:
            with hb:
                hb.execute("INSERT OR REPLACE INTO stock_sector(stock_code, stock_name, sector_code, sector_name, source, updated_at) "
                           "VALUES (?,?,?,?,?,?)", (code, name, sector[0], sector[1], "test", "2026-01-01T00:00:00+08:00"))
        finally:
            hb.close()

    # 1) 600001 突破启动：底部横盘 → 放量涨停突破（有席位数据）
    base = []
    for i in range(25):
        dt = dates[i]
        base.append((dt, 10.0, 10.4, 9.6, 10.0, 0.0, 2.0, 1_000_000.0, 100_000_000.0, 0, 0, 0))
    dt = signal_date
    base.append((dt, 10.0, 11.0, 10.0, 11.0, 10.0, 8.0, 3_000_000.0, 300_000_000.0, 1, 1, 0))
    for i in range(26, 32):
        base.append((dates[i], 11.0, 11.5, 10.9, 11.2 + (i - 26) * 0.1, 1.5, 2.0, 1_000_000.0, 100_000_000.0, 0, 0, 0))
    add_stock("600001", "突破股份", "主板", base)

    # 2) 600002 高位滞涨/放量下跌：先涨到16附近，启动日后高位放量长上影下跌
    risk = []
    p = 10.0
    for i in range(25):
        dt = dates[i]
        if i >= 10:
            p = round(p * 1.03, 2)
        o = p
        h = round(p * 1.04, 2); l = round(p * 0.98, 2); c = p
        pct = (c / risk[-1][4] - 1) * 100 if risk else 0.0
        risk.append((dt, o, h, l, c, pct, 5.0, 1_000_000.0, 150_000_000.0, 0, 0, 0))
    dt = signal_date
    o, h, l, c = 16.5, 17.5, 15.0, 15.0
    pct = (c / risk[-1][4] - 1) * 100
    risk.append((dt, o, h, l, c, round(pct, 2), 12.0, 3_000_000.0, 400_000_000.0, 0, 0, 0))
    for i in range(26, 32):
        risk.append((dates[i], 15.0, 15.3, 14.4, 14.5, -3.3, 6.0, 1_200_000.0, 150_000_000.0, 0, 0, 0))
    add_stock("600002", "高位风险", "主板", risk)

    # 3) 600003 同板块突破启动（无席位数据，验证未知中性）
    base3 = [(dt, 8.0, 8.3, 7.7, 8.0, 0.0, 2.0, 800_000.0, 60_000_000.0, 0, 0, 0) for dt in dates[:25]]
    base3.append((signal_date, 8.0, 8.8, 8.0, 8.8, 10.0, 7.0, 2_400_000.0, 200_000_000.0, 1, 1, 0))
    for i in range(26, 32):
        base3.append((dates[i], 8.8, 9.0, 8.7, 8.9, 1.0, 2.0, 800_000.0, 60_000_000.0, 0, 0, 0))
    add_stock("600003", "同板突破", "主板", base3)

    # 4) 600005 同板块弱势（用于板块联动）
    weak = []
    for i in range(32):
        dt = dates[i]
        if i == 25:
            weak.append((dt, 10.0, 10.1, 9.6, 9.7, -3.0, 4.0, 1_000_000.0, 90_000_000.0, 0, 0, 0))
        else:
            weak.append((dt, 10.0, 10.2, 9.7, 10.0, 0.0, 2.0, 800_000.0, 70_000_000.0, 0, 0, 0))
    add_stock("600005", "同板弱势", "主板", weak)

    # 4b) 600006 底部整理：长期在低位横盘、成交量平稳、低换手低关注、无龙虎榜/涨停
    side = []
    for i in range(32):
        dt = dates[i]
        if i < 5:
            side.append((dt, 10.0, 10.5, 9.7, 10.0, 0.0, 1.5, 1_000_000.0, 75_000_000.0, 0, 0, 0))
        else:
            side.append((dt, 10.0, 10.1, 9.8, 10.0, 0.0, 1.8, 1_000_000.0, 80_000_000.0, 0, 0, 0))
    add_stock("600006", "底部横盘", "主板", side)

    # 5) 创业板/科创板/ST 均不应进入股票池
    add_stock("300001", "创业测试", "创业板", base)
    add_stock("688001", "科创测试", "科创板", base)
    add_stock("600009", "ST测试", "主板", base, is_st=1)
    conn.commit()
    conn.close()

    # 模型库：龙虎榜 + 席位数据 + 席位档案
    hb = connect_hot_behavior(settings)
    try:
        with hb:
            hb.execute("INSERT INTO lhb_records VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                       (signal_date, "600001", "突破股份", "日涨幅偏离值达7%的证券", "up", "01",
                        11.0, 10.0, 20000.0, 30000.0, "2026-02-01T18:00:00+08:00"))
            hb.executemany(
                "INSERT INTO lhb_seat_trades(trade_date, stock_code, stock_name, side, rank, seat_code, seat_name, "
                "buy_amount_wan, sell_amount_wan, net_amount_wan, reason, fetched_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    (signal_date, "600001", "突破股份", "buy", 1, "S1", "测试证券杭州营业部",
                     8000.0, 0.0, 8000.0, "日涨幅偏离值达7%的证券", "2026-02-01T18:00:00+08:00"),
                    (signal_date, "600001", "突破股份", "buy", 2, "S2", "测试证券深圳营业部",
                     3000.0, 200.0, 2800.0, "日涨幅偏离值达7%的证券", "2026-02-01T18:00:00+08:00"),
                    (signal_date, "600001", "突破股份", "sell", 1, "S3", "测试证券上海营业部",
                     100.0, 1500.0, -1400.0, "日涨幅偏离值达7%的证券", "2026-02-01T18:00:00+08:00"),
                ])
            hb.execute("INSERT INTO seat_fetches VALUES (?,?,?,?,?,?)",
                       (signal_date, "ok", 2, 1, None, "2026-02-01T18:00:00+08:00"))
    finally:
        hb.close()
    return settings, dates, signal_date


def test_hot_behavior_weights_levels_rules_and_component_bounds(tmp_path):
    assert sum(LAUNCH_WEIGHTS.values()) == 100 and sum(RISK_WEIGHTS.values()) == 100
    assert sum(d["weight"] for d in LAUNCH_DIMENSIONS) == 100
    assert sum(d["weight"] for d in RISK_DIMENSIONS) == 100
    assert _launch_level(86)["label"] == "强启动候选"
    assert _launch_level(76)["label"] == "启动观察"
    assert _launch_level(62)["label"] == "潜在转强"
    assert _launch_level(30)["label"] == "暂不关注"
    assert _risk_level(85)["label"] == "高风险转折"
    assert _risk_level(70)["label"] == "顶部风险增加"
    assert _risk_level(50)["label"] == "进入分歧观察"
    assert _risk_level(20)["label"] == "暂无明显顶部信号"
    assert _signal_label(86, 28)[0] == "strong_launch"
    assert _signal_label(86, 70)[0] == "high_risk_conflict"
    assert _signal_label(86, 85)[0] == "high_risk_turn"
    assert _signal_label(62, 28)[0] == "potential_turn"
    assert _signal_label(40, 70)[0] == "risk_increase"
    assert _signal_label(40, 50)[0] == "divergence_watch"
    assert _signal_label(40, 20)[0] == "neutral"
    assert _lifecycle_stage(86, 28, 10, 11, 10.5, 10.2) == "上涨启动"
    assert _lifecycle_stage(40, 85, 20, 10, 10, 10) == "顶部转弱"
    assert _lifecycle_stage(40, 50, 20, 10, 10, 10) == "高位分歧"
    assert _normalize_seat_name(" 测试证券 杭州营业部 ") == "测试证券杭州营业部"
    assert _classify_seat_name("机构专用")[0] == "机构席位"
    assert _classify_seat_name("沪股通专用")[0] == "互联互通席位"
    # 各维度原始分必须在 0-100
    ps, _ = _score_price_structure(11.0, 10.0, 11.0, 10.0, 10.0, 10.4, 9.6, 9.6,
                                   10.2, 10.1, 10.0, 10.1, 10.0, 3.0, 100.0)
    vl, _ = _score_volume_launch(10.0, 11.0, 10.0, 3.0, 2.0, 5.8, [])
    pb, _ = _score_price_break(8.0, 8.5, 9.0, 7.9, -4.0, 8.8, 8.5, 8.3, 8.4, 8.6, 10.0, 20.0, [])
    vr, _ = _score_volume_risk(-4.0, 8.0, 8.5, 9.0, 7.9, 2.5, -6.0, 8.6, [])
    for v in (ps, vl, pb, vr):
        assert 0.0 <= v <= 100.0


def test_hot_behavior_screen_saves_signals_and_excludes_non_mainboard(tmp_path):
    settings, dates, signal_date = _make_db(tmp_path)
    res = run_hot_behavior_for_date(settings, signal_date, collect_new=False)
    assert res["trade_date"] == signal_date
    assert res["universe_count"] >= 4
    codes = {s["code"] for s in res["signals"]}
    assert "600001" in codes  # 放量突破启动 + 席位已知
    assert "600002" in codes  # 高位放量滞涨/长上影进入风险池
    assert not (codes & {"300001", "688001", "600009"})
    by_code = {s["code"]: s for s in res["signals"]}
    top = by_code["600001"]
    assert top["is_launch"] == 1 and top["start_score"] >= 60
    assert top["seat_known"] is True and top["hot_money_score"] is not None
    assert top["hm_detail"]["active_buy_count"] >= 0
    assert top["sector_name"] and "计算机" in top["sector_name"]
    # 无席位数据的突破股：标记未知，hot_money_score 为 None，置信度降低
    if "600003" in by_code:
        unk = by_code["600003"]
        assert unk["hot_money_score"] is None
        assert unk["seat_status"] == "no_lhb"
        assert unk["confidence"] < 1.0
        assert unk["seat_known"] is False
    # 风险股顶部风险评分应进入风险池且理由含量价/结构信号
    risk = by_code["600002"]
    assert risk["is_risk"] == 1 and risk["top_risk_score"] >= 45
    assert risk["risk_reasons"]
    # 仅 32 日历史不足以计算 120 日因子：底部整理模型不应产生候选（需先准备 bottom_kline 扩展历史）
    assert res["bottom_count"] == 0 and res["bottom_signals"] == []
    # 持久化与幂等
    run_hot_behavior_for_date(settings, signal_date, collect_new=False)
    conn = connect_hot_behavior(settings)
    try:
        n_runs = conn.execute("SELECT COUNT(*) FROM model_runs").fetchone()[0]
        n_sig = conn.execute("SELECT COUNT(*) FROM hot_money_signals WHERE trade_date=?", (signal_date,)).fetchone()[0]
        assert n_runs == 1 and n_sig == len(res["signals"])
    finally:
        conn.close()
    payload = load_hot_behavior_payload(settings)
    assert payload["empty"] is False and payload["latest_date"] == signal_date
    assert payload["total_days"] == 1
    assert len(payload["signals_by_date"][signal_date]) == len(res["signals"])
    sig = payload["signals_by_date"][signal_date][0]
    for key in ("start_score", "top_risk_score", "launch_dims", "risk_dims", "f1", "mfe10"):
        assert key in sig
    assert set(payload["meta"]["launch_weights"]) == set(LAUNCH_WEIGHTS)
    assert "launch" in payload["performance"] and "risk" in payload["performance"]
    csv_text = export_hot_behavior_csv(settings, signal_date)
    assert "600001" in csv_text and "启动评分" in csv_text


def test_hot_behavior_empty_payload_and_seat_profiles(tmp_path):
    settings = make_settings(tmp_path / "empty")
    empty = load_hot_behavior_payload(settings)
    assert empty["empty"] is True and empty["dates"] == []
    assert sum(empty["meta"]["launch_weights"].values()) == 100
    assert empty["meta"]["signal_rules"]
    # 席位档案聚合分类
    settings2, dates, signal_date = _make_db(tmp_path / "prof")
    profiles = refresh_seat_profiles(settings2)
    assert profiles >= 3
    conn = connect_hot_behavior(settings2)
    try:
        rows = [dict(r) for r in conn.execute("SELECT seat_name, category, appearances FROM seat_profiles")]
        assert any(r["seat_name"] == "测试证券杭州营业部" for r in rows)
        assert any(r["category"] in ("活跃营业部", "其他营业部") for r in rows)
    finally:
        conn.close()


def _bottom_series(n: int = 130) -> list[tuple]:
    """构造 130 日底部整理序列：先温和回落，再长期窄幅横盘，近5日缩量且下跌日更缩量。"""
    out = []
    prev = 12.0
    for i in range(n):
        if i < 40:
            c = round(12.0 - 2.0 * i / 39.0, 2)
            o = prev
            h = round(max(o, c) + 0.08, 2)
            l = round(min(o, c) - 0.08, 2)
            vol = 3_000_000.0
            low_band = l
        else:
            if i >= 110:
                h, l = 10.10, 9.95
            else:
                h, l = 10.15, 9.88
            up = (i - 40) % 2 == 0
            c = 10.06 if up else 10.00
            o = 10.03
            if i >= n - 5:
                vol = 1_900_000.0 if up else 1_500_000.0
            else:
                vol = 3_000_000.0 if up else 2_400_000.0
            low_band = l
        pct = round((c / prev - 1.0) * 100.0, 2) if prev else 0.0
        turn = round(vol / 1_000_000.0, 2)
        amt = round(c * vol, 2)
        out.append((c * 0 + i, o, h, low_band, c, pct, turn, vol, amt))
        prev = c
    return out


def _make_bottom_db(tmp_path):
    tmp_path.mkdir(parents=True, exist_ok=True)
    settings = make_settings(tmp_path)
    dates = _dates(130)
    conn = sqlite3.connect(str(settings.db_path))
    conn.executescript(
        """
        CREATE TABLE stock_basic (
            stock_code TEXT PRIMARY KEY, name TEXT, board TEXT, list_date TEXT,
            is_st INTEGER DEFAULT 0, is_delisting INTEGER DEFAULT 0, industry TEXT
        );
        CREATE TABLE stock_daily (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            pct_change_pct REAL, turnover_rate_pct REAL, volume_shares REAL, amount_yuan REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_limit_info (
            stock_code TEXT, trade_date TEXT, closed_at_limit INTEGER, hit_limit_up INTEGER,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_daily_adjusted (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_status_history (
            trade_date TEXT, stock_code TEXT, stock_name TEXT, is_st INTEGER, is_delisting INTEGER,
            list_status TEXT, trade_status TEXT, board TEXT, PRIMARY KEY (trade_date, stock_code)
        );
        CREATE TABLE limit_up_seal_records (
            trade_date TEXT, stock_code TEXT, sealed_limit_up INTEGER, broken_limit_up INTEGER,
            PRIMARY KEY (trade_date, stock_code)
        );
        """
    )

    def add_stock(code, name, board, series, is_st=0):
        conn.execute("INSERT INTO stock_basic VALUES (?,?,?,?,?,?,?)",
                     (code, name, board, "2010-01-01", is_st, 0, "C39 计算机、通信和其他电子设备制造业"))
        for i, (_, o, h, l, c, pct, turn, vol, amt) in enumerate(series):
            dt = dates[i]
            conn.execute("INSERT INTO stock_daily VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (code, dt, o, h, l, c, pct, turn, vol, amt))
            conn.execute("INSERT INTO stock_limit_info VALUES (?,?,?,?)", (code, dt, 0, 0))
            conn.execute("INSERT INTO stock_daily_adjusted VALUES (?,?,?,?,?,?)", (code, dt, o, h, l, c))
            conn.execute("INSERT INTO limit_up_seal_records VALUES (?,?,?,?)", (dt, code, 0, 0))
        hb = connect_hot_behavior(settings)
        try:
            with hb:
                hb.execute("INSERT OR REPLACE INTO stock_sector(stock_code, stock_name, sector_code, sector_name, source, updated_at) "
                           "VALUES (?,?,?,?,?,?)", (code, name, "C39", "C39 计算机、通信和其他电子设备制造业",
                                                    "test", "2026-01-01T00:00:00+08:00"))
        finally:
            hb.close()

    add_stock("600101", "底部稳健", "主板", _bottom_series())
    # 下跌中继：均线持续下行且收盘始终在MA20下方，必须排除
    down = []
    prev = 15.0
    for i in range(130):
        c = round(prev * (0.9972 if i >= 80 else 0.999), 4)
        o = prev
        h = round(max(o, c) * 1.01, 2); l = round(min(o, c) * 0.99, 2)
        pct = round((c / prev - 1.0) * 100.0, 2) if prev else 0.0
        vol = 2_000_000.0
        down.append((i, o, h, l, c, pct, 2.0, vol, round(c * vol, 2)))
        prev = c
    add_stock("600102", "下跌中继", "主板", down)
    add_stock("300101", "创业底部", "创业板", _bottom_series())
    add_stock("688101", "科创底部", "科创板", _bottom_series())
    add_stock("600109", "ST底部", "主板", _bottom_series(), is_st=1)
    conn.commit()
    conn.close()
    return settings, dates, dates[-1]


def test_bottom_factor_weights_grades_and_helpers(tmp_path):
    assert sum(BOTTOM_WEIGHTS.values()) == 100
    assert sum(d["weight"] for d in BOTTOM_DIMENSIONS) == 100
    assert len(BOTTOM_FACTORS) == 17
    assert sum(f["weight"] for f in BOTTOM_FACTORS) == 100
    grouped = {}
    for f in BOTTOM_FACTORS:
        grouped.setdefault(f["code"], f["weight"])
    assert grouped["A"] + grouped["B"] == BOTTOM_WEIGHTS["price_position"]
    assert grouped["C"] + grouped["D"] + grouped["E"] == BOTTOM_WEIGHTS["range_consolidation"]
    assert grouped["F"] + grouped["G"] + grouped["H"] == BOTTOM_WEIGHTS["volume_shrink"]
    assert grouped["I"] + grouped["J"] == BOTTOM_WEIGHTS["volatility_convergence"]
    assert grouped["K"] + grouped["L"] + grouped["M"] == BOTTOM_WEIGHTS["low_attention"]
    assert grouped["N"] + grouped["O"] + grouped["P"] + grouped["Q"] == BOTTOM_WEIGHTS["selling_pressure_decay"]
    assert [g["key"] for g in BOTTOM_GRADES] == ["quality", "observe", "potential", "ignore"]
    assert [g["min"] for g in BOTTOM_GRADES] == [85, 75, 65, 0]
    # 120日历史不足与下跌中继均不入选
    s = _bottom_series()
    core = [tuple([f"2026-01-{(i % 28) + 1:02d}"] + list(x[1:])) for i, x in enumerate(s)][:60]
    assert _score_bottom_stock("600101", "测试", "2026-12-16", core, 59, 0, {}, {}) is None
    bars = [(f"d{i:03d}", o, h, l, c, turn, vol, amt) for i, (_, o, h, l, c, pct, turn, vol, amt) in enumerate(s)]
    ok = _score_bottom_stock("600101", "底部稳健", "d129", bars, 129, 0, {}, {"600101": ("C39", "C39 测试")})
    assert ok is not None and ok["grade"] in ("quality", "observe", "potential")
    assert set(ok["dims"]) == set(BOTTOM_WEIGHTS) and len(ok["metrics"]["factor_points"]) == 17
    assert ok["metrics"]["p120"] <= 0.35 and ok["metrics"]["range20"] <= 18.0
    assert ok["metrics"]["vr5_20"] <= 0.90 and ok["metrics"]["atr_ratio"] <= 0.90
    assert ok["metrics"]["down_up_vol"] <= 1.0 and ok["metrics"]["new_low10"] <= 1
    # 下跌中继序列在均线/破位/量价条件上被排除
    down = []
    prev = 15.0
    for i in range(130):
        c = round(prev * (0.9972 if i >= 80 else 0.999), 4)
        o = prev
        h = round(max(o, c) * 1.01, 2); l = round(min(o, c) * 0.99, 2)
        vol = 2_000_000.0
        down.append((f"d{i:03d}", o, h, l, c, 2.0, vol, c * vol))
        prev = c
    assert _score_bottom_stock("600102", "下跌中继", "d129", down, 129, 0, {}, {}) is None
    # 启动确认模块：突破20日上沿 + 1.3~1.8倍量 + 收盘上部 + 板块走强 + 短均线向上
    up = [list(x) for x in bars]
    for j in range(125, 129):
        up[j][6] = 400_000.0
        up[j][5] = 0.4
        up[j][7] = 400_000.0 * up[j][4]
    up.append(("d130", 10.05, 10.35, 10.00, 10.30, 1.7, 3_400_000.0, 10.30 * 3_400_000.0))
    up = [tuple(x) for x in up]
    st = _score_bottom_stock("600101", "底部稳健", "d130", up, 130, 0,
                             {"C39": {"avg_pct": 1.2, "rank": 1, "total": 10}},
                             {"600101": ("C39", "C39 测试")})
    assert st is not None and st["startup_confirm"] == 1
    assert len(st["startup_reasons"]) == 6 and "突破" in st["startup_reasons"][0]
    assert st["metrics"]["vr20_today"] >= 1.3 and st["metrics"]["close_pos_today"] >= 0.70


def test_bottom_consolidation_payload_and_csv(tmp_path):
    settings, dates, signal_date = _make_bottom_db(tmp_path)
    res = run_hot_behavior_for_date(settings, signal_date, collect_new=False)
    assert res["bottom_count"] >= 1 and res["bottom_signals"]
    codes = {b["code"] for b in res["bottom_signals"]}
    assert "600101" in codes
    assert not (codes & {"600102", "300101", "688101", "600109"})
    bottom = next(b for b in res["bottom_signals"] if b["code"] == "600101")
    assert bottom["bottom_score"] >= 65
    assert bottom["grade"] in ("quality", "observe", "potential")
    assert set(bottom["dims"]) == set(BOTTOM_WEIGHTS)
    assert len(bottom["metrics"]["factor_points"]) == 17
    assert bottom["metrics"]["p120"] <= 0.35 and bottom["metrics"]["range20"] <= 18.0
    assert "startup_confirm" in bottom and isinstance(bottom["startup_reasons"], list)
    # 幂等持久化
    run_hot_behavior_for_date(settings, signal_date, collect_new=False)
    conn = connect_hot_behavior(settings)
    try:
        assert conn.execute("SELECT COUNT(*) FROM bottom_runs").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM bottom_candidates WHERE trade_date=?", (signal_date,)).fetchone()[0] == len(res["bottom_signals"])
    finally:
        conn.close()
    payload = load_bottom_payload(settings)
    assert payload["empty"] is False and payload["latest_date"] == signal_date
    assert payload["total_days"] == 1 and payload["total_candidates"] >= 1
    cands = payload["candidates_by_date"][signal_date]
    row = next(c for c in cands if c["code"] == "600101")
    assert row["grade"] in ("quality", "observe", "potential")
    assert row["metrics"]["atr_ratio"] <= 0.90 and row["metrics"]["down_up_vol"] <= 1.0
    assert "f1" in row and "mfe10" in row and "startup_confirm" in row
    assert payload["meta"]["weights"]["price_position"] == 15
    assert len(payload["meta"]["factors"]) == 17
    assert payload["meta"]["criteria"] and payload["meta"]["notes"] and payload["meta"]["startup_criteria"]
    perf = payload["performance"]
    for key in ("all", "quality", "observe", "potential", "startup"):
        assert key in perf
    csv_text = export_bottom_csv(settings, signal_date)
    assert "600101" in csv_text and "底部整理评分" in csv_text and "ATR20/ATR60" in csv_text
    empty = load_bottom_payload(make_settings(tmp_path / "empty_bottom"))
    assert empty["empty"] is True and empty["dates"] == []
    assert len(empty["meta"]["factors"]) == 17 and empty["meta"]["dimensions"]


def test_forward_metrics_respect_calendar_and_missing_quotes(tmp_path):
    db = tmp_path / "forward.db"
    dates = ["2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10",
             "2026-12-11", "2026-12-14", "2026-12-15", "2026-12-16",
             "2026-12-17", "2026-12-18", "2026-12-21"]
    with sqlite3.connect(db) as conn:
        conn.executescript("""
            CREATE TABLE trading_calendar (trade_date TEXT PRIMARY KEY);
            CREATE TABLE stock_daily_adjusted (
                stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
                PRIMARY KEY (stock_code, trade_date)
            );
        """)
        conn.executemany("INSERT INTO trading_calendar VALUES (?)", [(d,) for d in dates])
        for code in ("gap", "full", "short", "oneword", "partial_bar"):
            for i, d in enumerate(dates):
                if (code == "gap" and i == 1) or (code == "short" and i > 3):
                    continue
                close = 10 + i
                high, low = close + 0.5, close - 0.5
                if code == "oneword" and i == 1:
                    high = low = close
                if code == "partial_bar" and i == 1:
                    high = None
                conn.execute("INSERT INTO stock_daily_adjusted VALUES (?, ?, ?, ?, ?, ?)",
                             (code, d, close, high, low, close))
    signals = [{"code": code} for code in ("gap", "full", "short", "oneword", "partial_bar")]
    _attach_forward_metrics({dates[0]: signals}, db)
    gap, full, short, oneword, partial_bar = signals
    assert gap["f1"] is None and gap["next_tradable"] is None
    assert gap["f5"] == 50 and gap["f10"] == 100
    assert gap["mfe10"] is None and gap["mae10"] is None
    assert full["f1"] == 10 and full["f5"] == 50 and full["f10"] == 100
    assert full["next_tradable"] is True
    assert full["mfe10"] == 105 and full["mae10"] == 5
    assert short["f1"] == 10 and short["f5"] is None and short["f10"] is None
    assert short["mfe10"] is None and short["mae10"] is None
    assert oneword["next_tradable"] is False
    assert partial_bar["f1"] == 10 and partial_bar["next_tradable"] is None
    assert partial_bar["mfe10"] is None and partial_bar["mae10"] is None


def test_forward_metrics_without_calendar_are_unknown(tmp_path):
    db = tmp_path / "unknown.db"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE stock_daily_adjusted (stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL)")
        conn.executemany("INSERT INTO stock_daily_adjusted VALUES (?, ?, ?, ?, ?, ?)",
                         [("a", "2026-12-07", 10, 11, 9, 10),
                          ("a", "2026-12-08", 12, 13, 11, 12)])
    signals = [{"code": "a", "f1": 123}]
    _attach_forward_metrics({"2026-12-07": signals}, db)
    assert all(signals[0][k] is None for k in
               ("f1", "f5", "f10", "mfe10", "mae10", "next_tradable"))
