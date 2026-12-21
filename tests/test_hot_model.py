# -*- coding: utf-8 -*-
"""游资启动模型：每日筛选、主板/ST 过滤、每日收集与网站数据快照测试。"""
from __future__ import annotations

import sqlite3

from config import make_settings
from services.hot_model import (
    MODEL_FACTORS, MODEL_RULES, _score_from_metrics, backfill_hot_model,
    export_hot_model_csv, load_hot_model_payload, run_hot_model_for_date,
)


def _dates(n: int) -> list[str]:
    # 仅需按字典序递增的交易日标签；模型内部按数据库排序，不依赖真实日历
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


def _make_db(tmp_path, *, extra_future: int = 1):
    tmp_path.mkdir(parents=True, exist_ok=True)
    settings = make_settings(tmp_path)
    dates = _dates(27 + extra_future)  # 26 根基础+启动日，再加未来K线用于验证后续收益
    conn = sqlite3.connect(str(settings.db_path))
    conn.executescript(
        """
        CREATE TABLE stock_basic (
            stock_code TEXT PRIMARY KEY, name TEXT, board TEXT, list_date TEXT,
            is_st INTEGER DEFAULT 0, is_delisting INTEGER DEFAULT 0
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
            stock_code TEXT, trade_date TEXT, close REAL, PRIMARY KEY (stock_code, trade_date)
        );
        """
    )
    stocks = [
        ("600001", "主板龙头", "主板", "2010-01-01", 0, 0, 300_000_000.0, 11.0, 11.5),
        ("000001", "主板跟风", "主板", "2010-01-01", 0, 0, 150_000_000.0, 11.0, 11.3),
        ("300001", "创业测试", "创业板", "2010-01-01", 0, 0, 500_000_000.0, 11.0, 12.0),
        ("688001", "科创测试", "科创板", "2010-01-01", 0, 0, 500_000_000.0, 11.0, 12.0),
        ("600002", "ST测试", "主板", "2010-01-01", 1, 0, 500_000_000.0, 11.0, 12.0),
    ]
    for code, name, board, list_date, is_st, is_del, amount, sig_close, f1_close in stocks:
        conn.execute("INSERT INTO stock_basic VALUES (?,?,?,?,?,?)", (code, name, board, list_date, is_st, is_del))
        for idx, dt in enumerate(dates):
            if idx < 25:
                # 横盘整理：价格 9.8~10.4，量能平稳，换手约 2%
                close = 10.0 + (0.1 if idx % 2 else -0.05)
                o, h, lo = 10.0, 10.4, 9.5
                pct = 0.5 if idx % 2 else -0.5
                turn, vol = 2.0, 1_000_000.0
                amt = 100_000_000.0
                limit = 0
            elif idx == 25:
                # 启动日：涨停 / 强势突破 20 日新高、明显放量、换手活跃
                o, h, lo, close = 10.0, sig_close, 10.0, sig_close
                pct = round((close / 10.0 - 1) * 100, 2)
                turn, vol, amt = 8.0, 3_000_000.0, amount
                limit = 1 if code in ("600001", "300001", "688001", "600002") else 0
                if code == "000001":
                    pct = 9.9
                    limit = 0  # 非涨停但满足涨幅≥7%强势启动
            else:
                # 启动日之后的未来K线（用于检验后续表现，不参与当日筛选）
                close = f1_close if idx == 26 else f1_close
                o, h, lo = f1_close, f1_close + 0.2, f1_close - 0.2
                pct, turn, vol, amt, limit = 0.0, 2.0, 1_000_000.0, 50_000_000.0, 0
            conn.execute(
                "INSERT INTO stock_daily VALUES (?,?,?,?,?,?,?,?,?,?)",
                (code, dt, o, h, lo, close, pct, turn, vol, amt))
            conn.execute("INSERT INTO stock_limit_info VALUES (?,?,?,?)", (code, dt, limit, limit))
            conn.execute("INSERT INTO stock_daily_adjusted VALUES (?,?,?)", (code, dt, close))
    conn.commit()
    conn.close()
    return settings, dates, dates[25]


def test_hot_model_screens_mainboard_non_st_breakout_and_excludes_others(tmp_path):
    settings, dates, signal_date = _make_db(tmp_path)
    res = run_hot_model_for_date(settings, signal_date, top_n=8, min_score=70.0)
    codes = [p["code"] for p in res["picks"]]
    assert res["picked_count"] == 2
    assert codes == ["600001", "000001"]  # 按得分+成交额排序；创业板/科创板/ST 全部被排除
    assert res["universe_count"] >= 2 and res["qualified_count"] == 2
    for p in res["picks"]:
        assert p["score"] <= 100.0 and p["score"] >= 70.0
        assert abs(sum(p["factors"].values()) - p["score"]) < 1e-6
        assert p["reasons"] and p["limit"] in (0, 1)
        assert p["code"].startswith(("60", "00"))
    top = res["picks"][0]
    assert top["score"] == 100.0
    assert top["factors"]["launch"] == 24.0 and top["factors"]["first_board"] == 5.0
    assert top["vr"] >= 3.0 and top["brk"] > 0 and top["turn"] == 8.0
    # 模型库按交易日持久化，重复运行覆盖同一天而不重复累加
    run_hot_model_for_date(settings, signal_date, top_n=8, min_score=70.0)
    payload = load_hot_model_payload(settings)
    assert payload["empty"] is False and payload["total_days"] == 1
    assert payload["total_picks"] == 2 and payload["latest_date"] == signal_date
    assert len(payload["picks_by_date"][signal_date]) == 2


def test_hot_model_backfill_and_payload_forward_returns(tmp_path):
    settings, dates, signal_date = _make_db(tmp_path)
    info = backfill_hot_model(settings, lookback_days=90, top_n=8, min_score=70.0)
    assert info["days"] == len(dates[20:])
    assert info["latest_date"] == dates[-1]
    payload = load_hot_model_payload(settings)
    assert payload["empty"] is False
    assert signal_date in payload["picks_by_date"]
    picks = payload["picks_by_date"][signal_date]
    assert len(picks) == 2
    p600 = next(p for p in picks if p["code"] == "600001")
    # 启动日收盘 11.0，下一交易日（前复权）11.5 -> +4.55%
    assert p600["f1"] is not None and abs(p600["f1"] - 4.55) < 0.05
    assert payload["performance"]["all"]["f1"]["n"] >= 2
    assert payload["meta"]["habits"]["hot_stocks"] >= 1
    assert payload["meta"]["rules"] and payload["meta"]["factors"]
    # 最新交易日没有未来行情，后续收益为空（避免未来函数展示为 0）
    latest_picks = payload["picks_by_date"].get(dates[-1]) or []
    assert all(p.get("f1") is None for p in latest_picks)
    # CSV 导出包含入选股票
    csv_text = export_hot_model_csv(settings, signal_date)
    assert "600001" in csv_text and "主板龙头" in csv_text


def test_hot_model_habits_rules_weights_and_score_bounds(tmp_path):
    assert len(MODEL_RULES) >= 5
    assert sum(int(f["weight"]) for f in MODEL_FACTORS) == 100
    score, factors = _score_from_metrics(
        pct=10.0, limit=1, vr=3.5, brk20=5.0, turn=8.0,
        gain20=8.0, range20=20.0, close_pos=100.0, prior_limit=0)
    assert score == 100.0 and score == sum(factors.values())
    low_score, _ = _score_from_metrics(
        pct=7.0, limit=0, vr=1.5, brk20=-2.5, turn=20.0,
        gain20=28.0, range20=55.0, close_pos=72.0, prior_limit=1)
    assert 0 < low_score < 70.0  # 达到硬条件但分数不足时不入选
    settings = make_settings(tmp_path)
    empty = load_hot_model_payload(settings)
    assert empty["empty"] is True and empty["dates"] == []
    assert empty["meta"]["habits"]["limit_up_start_pct"] > 0
    # 未达到 min_score 时不收集
    settings2, dates, signal_date = _make_db(tmp_path / "high_score")
    res = run_hot_model_for_date(settings2, signal_date, min_score=101.0)
    assert res["picked_count"] == 0 and res["qualified_count"] == 0
    payload = load_hot_model_payload(settings2)
    assert payload["total_days"] == 1 and payload["total_picks"] == 0
