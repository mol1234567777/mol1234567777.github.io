# -*- coding: utf-8 -*-
"""游资票历史复盘模块测试：龙虎榜解析、ZigZag 起点/见顶识别、K线分块与输出结构。"""
from __future__ import annotations

from datetime import date, timedelta

from services.hot_money import (
    classify_lhb_reason, detect_hot_money_episodes, parse_lhb_html, zigzag_pivots,
    _tx_kline_chunks, board_limit_pct,
)


def _html_with_table(caption: str, code: str, name: str, detail_type: str, close: str = "11.13",
                     value: str = "20.99") -> str:
    return f"""
    <div class="list">
      <table class="list_table">
        <tr class="head"><td colspan="8"><span>{caption}</span></td></tr>
        <tr class="head"><td>序号</td><td>股票代码</td><td>股票名称</td><td>收盘价(元)</td>
            <td>对应值(%)</td><td>成交量(万股)</td><td>成交额(万元)</td><td>查看详情</td></tr>
        <tr class="head"><td>1</td><td><a>{code}</a></td><td><a>{name}</a></td><td>{close}</td>
            <td>{value}</td><td>1000.5</td><td>20000.2</td>
            <td><a onclick="showDetail('{detail_type}','{code}','2026-12-14',this)">查看交易详情</a></td></tr>
      </table>
    </div>"""


def test_parse_lhb_html_caption_and_blank_caption_fallback():
    rows = parse_lhb_html(
        _html_with_table("连续三个交易日内，涨幅偏离值累计达20%的证券", "000409", "云鼎科技", "05"),
        "2026-12-14", fetched_at="2026-12-14T18:00:00+08:00")
    assert len(rows) == 1
    r = rows[0]
    assert r["stock_code"] == "000409" and r["stock_name"] == "云鼎科技"
    assert r["reason_type"] == "up" and r["detail_type"] == "05"
    assert r["close"] == 11.13 and r["indicator_value"] == 20.99
    # 新浪页面创业板部分表格标题为空，按 detail_type=34 兜底识别为上涨类
    rows2 = parse_lhb_html(
        _html_with_table("", "300258", "精锻科技", "34", close="10.2", value="20"),
        "2026-12-14")
    assert len(rows2) == 1 and rows2[0]["reason_type"] == "up"
    assert "涨幅达到15%" in rows2[0]["reason"]
    assert classify_lhb_reason("跌幅偏离值达7%的证券") == "down"
    assert classify_lhb_reason("退市整理的证券") == "delisting"
    assert classify_lhb_reason("换手率达20%的证券") == "up"


def test_tx_chunks_cover_three_year_window():
    chunks = _tx_kline_chunks("2023-01-01", "2026-12-15")
    assert len(chunks) == 2
    assert chunks[0] == ("2025-01-01", "2026-12-31")
    assert chunks[-1] == ("2023-01-01", "2024-12-31")
    # 每个请求返回截止年末的最近640条，两段合起来覆盖 2023-01 ~ 2026-12
    assert max(c[1][:4] for c in chunks) == "2026"
    assert min(c[0][:4] for c in chunks) <= "2023"


def _synthetic_bars(n: int = 80, with_limit_streak: bool = True):
    """构造：30 日横盘 10 元 → 连续涨停拉升到 20 元 → 回落 20% 的合成日线。"""
    dates = []
    d = date(2025, 1, 6)
    while len(dates) < n:
        if d.weekday() < 5:
            dates.append(d.isoformat())
        d += timedelta(days=1)
    closes = []
    p = 10.0
    for i in range(n):
        if i < 30:
            c = 10.0
        elif 30 <= i <= 35 and with_limit_streak:
            p = round(p * 1.10, 2)
            c = p
        elif i < 50:
            p = round(p * 1.055, 2)
            c = p
        elif i <= 56:
            p = round(p * 0.965, 2)
            c = p
        else:
            c = p
        closes.append(c)
    bars = []
    for i, (day, c) in enumerate(zip(dates, closes)):
        o = closes[i - 1] if i else c
        h = round(max(o, c) * 1.02, 2)
        l = round(min(o, c) * 0.98, 2)
        bars.append({
            "trade_date": day, "open": o, "high": h, "low": l, "close": c,
            "volume": (3_000_000.0 if i in (31, 34, 46) else 1_000_000.0 + i * 1000.0),
            "turnover_pct": 5.0,
        })
    return bars, dates


def test_zigzag_and_episode_detection_marks_start_peak_and_turn():
    bars, dates = _synthetic_bars()
    pivots = zigzag_pivots([b["close"] for b in bars], threshold=0.15)
    assert any(k == "low" for _, _, k in pivots) and any(k == "high" for _, _, k in pivots)
    lhb = [dates[31], dates[33], dates[40]]
    strong = [dates[31], dates[33], dates[40]]
    eps = detect_hot_money_episodes("600001", "测试游资", bars, lhb, strong_lhb_dates=strong)
    assert len(eps) == 1
    e = eps[0]
    assert e["start_date"] <= dates[31] and e["peak_date"] >= dates[45]
    assert e["gain_pct"] >= 150 and e["limit_up_days"] >= 3
    assert e["max_consecutive_limit_days"] >= 5
    assert e["turn_date"] is not None and e["turn_reason"]
    assert e["top_pattern"] and e["start_pattern"]
    # 成交量异常波动指标（5日量比）：放量日应被识别
    for k in ("breakout_vol_ratio5", "peak_vol_ratio5", "max_vol_ratio5", "high_vol_days", "shrink_vol_days"):
        assert k in e
    assert e["breakout_vol_ratio5"] is not None and e["peak_vol_ratio5"] is not None
    assert e["max_vol_ratio5"] >= 2.5 and e["high_vol_days"] >= 1
    # 无龙虎榜或强上涨龙虎榜 -> 不认定为游资波段
    assert detect_hot_money_episodes("600001", "测试游资", bars, [], strong_lhb_dates=[]) == []
    assert detect_hot_money_episodes("600001", "测试游资", bars, lhb, strong_lhb_dates=[]) == []
    # 无连续涨停（普通慢涨）不满足短线游资条件
    bars2, _ = _synthetic_bars(with_limit_streak=False)
    assert detect_hot_money_episodes("600001", "测试游资", bars2, lhb, strong_lhb_dates=strong) == []
    # 专注沪深主板：创业板/科创板/ST 一律排除
    assert detect_hot_money_episodes("300001", "测试创业", bars, lhb, strong_lhb_dates=strong) == []
    assert detect_hot_money_episodes("688001", "测试科创", bars, lhb, strong_lhb_dates=strong) == []
    assert detect_hot_money_episodes("600001", "ST测试", bars, lhb, strong_lhb_dates=strong) == []
    assert detect_hot_money_episodes("600001", "*ST测试", bars, lhb, strong_lhb_dates=strong) == []
    assert board_limit_pct("300001") == 0.20 and board_limit_pct("600001") == 0.10
    assert board_limit_pct("600001", is_st=True) == 0.05
    from services.hot_money import is_hs_main_board, is_st_or_delisting_name
    assert is_hs_main_board("600001") and is_hs_main_board("000001")
    assert not is_hs_main_board("300001") and not is_hs_main_board("688001") and not is_hs_main_board("920001")
    assert is_st_or_delisting_name("*ST康佳A") and is_st_or_delisting_name("恒久退")
    assert not is_st_or_delisting_name("贵州茅台")
