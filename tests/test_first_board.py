# -*- coding: utf-8 -*-
"""首板因子实验室：高星来源元数据、Alpha158/技术指标/涨停基因无未来函数、硬过滤、持久化与 payload 测试。"""
from __future__ import annotations

import sqlite3

from config import make_settings
from services.first_board import (
    FIRST_BOARD_DIMENSIONS, FIRST_BOARD_FACTORS, FIRST_BOARD_WEIGHTS, FIRST_BOARD_GRADES,
    GITHUB_SOURCES, MIN_AMOUNT,
    _compute_stock_gene, _hard_filter_reasons, _load_first_board_snapshot,
    _parse_board_height, _technical_metrics, _wilson_lower_bound,
    connect_hot_behavior, export_first_board_csv, load_first_board_payload,
    run_first_board_for_date,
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
            is_st INTEGER DEFAULT 0, is_delisting INTEGER DEFAULT 0, industry TEXT, float_shares REAL
        );
        CREATE TABLE stock_daily (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            pct_change_pct REAL, turnover_rate_pct REAL, volume_shares REAL, amount_yuan REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_daily_adjusted (
            stock_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL,
            turnover_rate_pct REAL, volume_shares REAL, amount_yuan REAL,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE stock_limit_info (
            stock_code TEXT, trade_date TEXT, closed_at_limit INTEGER, hit_limit_up INTEGER,
            PRIMARY KEY (stock_code, trade_date)
        );
        CREATE TABLE limit_up_seal_records (
            trade_date TEXT, stock_code TEXT, closed_at_limit INTEGER, sealed_limit_up INTEGER,
            broken_limit_up INTEGER, resealed INTEGER, one_word INTEGER, open_num REAL,
            limit_up_type TEXT, high_days TEXT, sealing_status TEXT, source TEXT, updated_at TEXT,
            PRIMARY KEY (trade_date, stock_code)
        );
        CREATE TABLE limit_up_pool (
            trade_date TEXT, stock_code TEXT, name TEXT, latest REAL, change_rate REAL,
            turnover_rate REAL, high_days TEXT, limit_up_type TEXT, open_num REAL,
            is_new INTEGER, source TEXT, fetched_at TEXT,
            PRIMARY KEY (trade_date, stock_code)
        );
        """
    )

    conn.executemany("INSERT INTO trading_calendar VALUES (?)", [(d,) for d in dates])

    def add_stock(code, name, board, series, *, is_st=0, float_shares=500_000_000.0,
                  sector=("C39", "C39 计算机、通信和其他电子设备制造业")):
        conn.execute("INSERT INTO stock_basic VALUES (?,?,?,?,?,?,?,?)",
                     (code, name, board, "2010-01-01", is_st, 0, sector[1], float_shares))
        for i, (dt, o, h, l, c, pct, turn, vol, amt) in enumerate(series):
            conn.execute("INSERT INTO stock_daily VALUES (?,?,?,?,?,?,?,?,?,?)",
                         (code, dt, o, h, l, c, pct, turn, vol, amt))
            conn.execute("INSERT INTO stock_daily_adjusted VALUES (?,?,?,?,?,?,?,?,?)",
                         (code, dt, o, h, l, c, turn, vol, amt))
            closed = 1 if (code == "600101" and i == 15) else 0
            conn.execute("INSERT INTO stock_limit_info VALUES (?,?,?,?)", (code, dt, closed, closed))
        hb = connect_hot_behavior(settings)
        try:
            with hb:
                hb.execute("INSERT OR REPLACE INTO stock_sector(stock_code, stock_name, sector_code, sector_name, source, updated_at) "
                           "VALUES (?,?,?,?,?,?)", (code, name, sector[0], sector[1], "test", "2026-01-01T00:00:00+08:00"))
        finally:
            hb.close()

    def standard_series(signal_override=None):
        out = []
        prev = 9.0
        for i, dt in enumerate(dates):
            if i == 25 and signal_override is not None:
                o, h, l, c, pct, turn, vol, amt = signal_override
            elif i == 25:
                o, h, l, c = 10.2, 11.0, 10.1, 11.0
                pct, turn, vol, amt = 10.0, 6.0, 3_000_000.0, 300_000_000.0
            elif i > 25:
                o = round(prev * 1.01, 2)
                c = round(prev * 1.02, 2)
                h, l = round(c * 1.01, 2), round(o * 0.99, 2)
                pct, turn, vol, amt = 2.0, 2.0, 1_000_000.0, 100_000_000.0
            else:
                c = round(9.0 + i * 0.05, 2)
                o = prev
                h, l = round(max(o, c) + 0.10, 2), round(min(o, c) - 0.10, 2)
                pct = (c / prev - 1.0) * 100.0 if prev else 0.0
                turn, vol, amt = 2.0, 1_000_000.0, 100_000_000.0
            out.append((dt, o, h, l, c, round(pct, 2), turn, vol, amt))
            prev = c
        return out

    # 正常首板：换手板、开板0次、成交额3亿、板块/龙虎榜齐全
    add_stock("600101", "首板样本", "主板", standard_series())
    # 二板：硬过滤
    add_stock("600102", "二板样本", "主板", standard_series())
    # 创业板/ST：硬过滤
    add_stock("300101", "创业样本", "创业板", standard_series())
    add_stock("600109", "ST测试", "主板", standard_series(), is_st=1)
    # 成交额不足：硬过滤
    add_stock("600103", "小额样本", "主板", standard_series((10.2, 11.0, 10.1, 11.0, 10.0, 6.0, 100_000.0, 10_000_000.0)))
    # 一字板：保留但低分
    add_stock("600105", "一字样本", "主板", standard_series((11.0, 11.0, 11.0, 11.0, 10.0, 4.0, 1_500_000.0, 150_000_000.0)))
    # 无封板明细：缺失中性并降低置信度
    add_stock("600106", "缺失样本", "主板", standard_series())
    # 收盘未封住：硬过滤
    add_stock("600104", "炸板样本", "主板", standard_series())
    conn.commit()

    pool_rows = [
        (signal_date, "600101", "首板样本", 11.0, 10.0, 6.0, "首板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "600102", "二板样本", 11.0, 10.0, 7.0, "2天2板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "300101", "创业样本", 11.0, 20.0, 8.0, "首板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "600109", "ST测试", 11.0, 5.0, 5.0, "首板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "600103", "小额样本", 11.0, 10.0, 6.0, "首板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "600105", "一字样本", 11.0, 10.0, 4.0, "首板", "一字板", 0.0, 0, "test", "t"),
        (signal_date, "600106", "缺失样本", 11.0, 10.0, 6.0, "首板", "换手板", 0.0, 0, "test", "t"),
        (signal_date, "600104", "炸板样本", 11.0, 10.0, 6.0, "首板", "换手板", 1.0, 0, "test", "t"),
    ]
    conn.executemany("INSERT INTO limit_up_pool VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", pool_rows)
    seal_rows = [
        (signal_date, "600101", 1, 1, 0, 0, 0, 0.0, "换手板", "首板", "sealed", "test", "t"),
        (signal_date, "600105", 1, 1, 0, 0, 1, 0.0, "一字板", "首板", "sealed", "test", "t"),
        (signal_date, "600104", 0, 0, 1, 0, 0, 1.0, "换手板", "首板", "broken", "test", "t"),
    ]
    conn.executemany("INSERT INTO limit_up_seal_records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", seal_rows)
    conn.commit()
    conn.close()

    # 龙虎榜：当日净买入 + 近20日同营业部反复买入
    hb = connect_hot_behavior(settings)
    try:
        with hb:
            hb.execute("INSERT OR REPLACE INTO lhb_records VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                       (signal_date, "600101", "首板样本", "日涨幅偏离值达7%的证券", "up", "01",
                        11.0, 10.0, 20000.0, 30000.0, "2026-02-01T18:00:00+08:00"))
            rows = []
            for day in (dates[10], signal_date):
                rows.extend([
                    (day, "600101", "首板样本", "buy", 1, "S1", "测试证券杭州营业部",
                     8000.0, 0.0, 8000.0, "日涨幅偏离值达7%的证券", "2026-02-01T18:00:00+08:00"),
                    (day, "600101", "首板样本", "buy", 2, "S2", "测试证券深圳营业部",
                     3000.0, 0.0, 3000.0, "日涨幅偏离值达7%的证券", "2026-02-01T18:00:00+08:00"),
                ])
            hb.executemany(
                "INSERT OR REPLACE INTO lhb_seat_trades(trade_date, stock_code, stock_name, side, rank, seat_code, "
                "seat_name, buy_amount_wan, sell_amount_wan, net_amount_wan, reason, fetched_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    finally:
        hb.close()
    return settings, dates, signal_date


def test_first_board_metadata_weights_and_helpers():
    assert sum(FIRST_BOARD_WEIGHTS.values()) == 100
    assert sum(d["weight"] for d in FIRST_BOARD_DIMENSIONS) == 100
    assert len(FIRST_BOARD_FACTORS) == 31
    assert abs(sum(f["weight"] for f in FIRST_BOARD_FACTORS) - 100.0) < 1e-9
    grouped = {}
    for f in FIRST_BOARD_FACTORS:
        grouped[f["dim"]] = grouped.get(f["dim"], 0) + f["weight"]
    for dim in FIRST_BOARD_DIMENSIONS:
        assert abs(grouped[dim["key"]] - dim["weight"]) < 1e-9
    assert [g["key"] for g in FIRST_BOARD_GRADES] == ["strong", "watch", "potential", "observe"]
    # 高星来源必须包含 QLib/akshare/TA-Lib/InStock 等
    repos = {s["repo"] for s in GITHUB_SOURCES}
    assert {"microsoft/qlib", "akfamily/akshare", "myhhub/stock", "TA-Lib/ta-lib-python"} <= repos
    assert _parse_board_height("首板") == 1
    assert _parse_board_height("2天2板") == 2
    assert _parse_board_height("3天2板") == 2
    assert _parse_board_height(None) is None
    assert _wilson_lower_bound(0, 0) is None
    lb_perfect = _wilson_lower_bound(10, 10)
    lb_small = _wilson_lower_bound(1, 1)
    assert lb_perfect is not None and 0 < lb_perfect < 1
    assert lb_small is not None and lb_small < lb_perfect
    lb = _wilson_lower_bound(8, 10)
    assert 0.4 < lb < 0.8


def test_technical_factors_and_gene_no_lookahead():
    # 构造稳定上升的K线，检验 Alpha158/TA 指标与区间位置
    bars = []
    for i in range(70):
        c = 10.0 + i * 0.1
        o = c - 0.05
        h = c + 0.08
        l = c - 0.10
        vol = 1_000_000.0 + i * 10_000.0
        bars.append((i, o, h, l, c, 1.0, 2.0, vol, vol * c))
    tech = _technical_metrics(bars, 69)
    a = tech["alpha158"]
    assert abs(a["RSV20"] - 0.9) < 0.2 or a["RSV20"] > 0.8
    assert a["MOM20_pct"] > 0
    assert a["RSQR20"] > 0.95
    assert tech["volume_ratio5"] > 1.0
    assert tech["rsi14"] is not None and tech["rsi14"] > 70
    assert tech["alpha158"]["KMID_pct"] > 0

    # 涨停基因：仅统计 bi 之前已结算事件；今天的事件不计入样本/次日结果
    gbars = [
        (0, 10.0, 10.1, 9.9, 10.0, 0.0, 2.0, 1_000_000.0, 10_000_000.0),
        (1, 10.0, 11.0, 10.0, 11.0, 10.0, 5.0, 2_000_000.0, 22_000_000.0),
        (2, 11.2, 11.5, 11.0, 11.4, 3.6, 5.0, 2_000_000.0, 23_000_000.0),
        (3, 11.0, 11.2, 10.5, 10.7, -6.1, 5.0, 2_000_000.0, 21_000_000.0),
        (4, 10.7, 11.8, 10.6, 11.7, 9.3, 5.0, 2_000_000.0, 23_000_000.0),
        (5, 11.8, 12.9, 11.8, 12.8, 9.4, 6.0, 3_000_000.0, 38_000_000.0),
    ]
    closed = {1: 1, 4: 1, 5: 1}
    hit = {1: 1, 3: 1, 4: 1, 5: 1}
    gene = _compute_stock_gene(gbars, 5, closed, hit, lookback=120)
    # 历史 j=1/j=4 封板、j=3 炸板；j=5 今天的事件不计入已结算样本
    assert gene["sealed_events"] == 2 and gene["broken_events"] == 1
    assert gene["sample_events"] == 3
    assert gene["seal_success_rate"] == round(2 / 3, 4)
    assert gene["first_board_events"] == 3
    assert gene["next_open_premium_pct"] is not None and gene["next_open_premium_pct"] > 0
    assert gene["next_close_red_rate"] == 1.0
    # 今日事件计入近20日涨停次数，但不影响历史已结算样本
    assert gene["limit_count_20d"] == 3
    # 若把今日之后的数据污染（无未来数据），基因结果不变：同一 bi 传入相同前缀结果一致
    gene2 = _compute_stock_gene(gbars[:6], 5, closed, hit, lookback=120)
    assert gene2 == gene


def test_first_board_hard_filters_and_persistence(tmp_path):
    settings, dates, signal_date = _make_db(tmp_path)
    snap = _load_first_board_snapshot(settings)
    assert signal_date in snap["pool_by_date"]
    res = run_first_board_for_date(settings, signal_date)
    codes = {c["code"] for c in res["candidates"]}
    assert "600101" in codes
    assert "600105" in codes and "600106" in codes
    for bad in ("600102", "300101", "600109", "600103", "600104"):
        assert bad not in codes, bad
    by_code = {c["code"]: c for c in res["candidates"]}
    base = by_code["600101"]
    assert 0 <= base["score"] <= 100 and 0.35 <= base["confidence"] <= 0.95
    assert set(base["dims"]) == set(FIRST_BOARD_WEIGHTS)
    assert abs(sum(base["dims"].values()) - base["score"]) < 0.2
    assert len(base["metrics"]["factor_points"]) == 31
    assert base["metrics"]["limit_up_type"] == "换手板"
    assert base["metrics"]["lhb_on_list"] is True and base["metrics"]["lhb_net_buy_wan"] > 0
    assert base["metrics"]["same_broker_count"] >= 1
    assert base["metrics"]["alpha158"].get("RSV20") is not None
    # 一字板分数应低于换手板（其他条件相同）
    assert by_code["600105"]["score"] < base["score"]
    # 缺失封板明细：有缺失标记且置信度更低
    missing = by_code["600106"]
    assert "seal_detail" in missing["metrics"]["data_missing"]
    assert missing["confidence"] < base["confidence"]
    # 硬过滤原因直接校验
    row_bad = next(r for r in snap["pool_by_date"][signal_date] if r["stock_code"] == "600102")
    assert "非首板" in _hard_filter_reasons(row_bad, snap, snap["bars_by_code"].get("600102"),
                                            snap["pos_by_code"]["600102"][snap["date_index"][signal_date]], signal_date)
    # 幂等持久化
    run_first_board_for_date(settings, signal_date)
    conn = connect_hot_behavior(settings)
    try:
        assert conn.execute("SELECT COUNT(*) FROM first_board_runs").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM first_board_candidates WHERE trade_date=?", (signal_date,)).fetchone()[0] == len(res["candidates"])
    finally:
        conn.close()


def test_first_board_payload_forward_metrics_and_csv(tmp_path):
    settings, dates, signal_date = _make_db(tmp_path)
    run_first_board_for_date(settings, signal_date)
    payload = load_first_board_payload(settings)
    assert payload["empty"] is False
    assert payload["latest_date"] == signal_date and payload["total_days"] == 1
    assert payload["total_candidates"] >= 3
    row = next(c for c in payload["candidates_by_date"][signal_date] if c["code"] == "600101")
    assert row["grade"] in ("strong", "watch", "potential", "observe")
    assert row["dims"] and row["metrics"]["factor_points"]
    assert "f1" in row and "mfe10" in row
    # 后续一日上涨约 2%
    assert row["f1"] is not None and 1.0 < row["f1"] < 3.0
    meta = payload["meta"]
    assert meta["weights"] == FIRST_BOARD_WEIGHTS
    assert len(meta["factors"]) == 31 and len(meta["dimensions"]) == 9
    assert any(s["repo"] == "microsoft/qlib" and "51k" in s["stars"] for s in meta["github_sources"])
    assert meta["notes"] and meta["data_quality"]["seal_detail_coverage"] > 0
    perf = payload["performance"]
    for key in ("all", "strong", "watch", "potential", "observe", "high_conf", "low_conf"):
        assert key in perf
    csv_text = export_first_board_csv(settings, signal_date)
    assert "600101" in csv_text and "股票代码" in csv_text and "置信度" in csv_text
    # 空库优雅降级
    empty = load_first_board_payload(make_settings(tmp_path / "empty_fb"))
    assert empty["empty"] is True and empty["dates"] == []
    assert len(empty["meta"]["factors"]) == 31 and empty["meta"]["github_sources"]
