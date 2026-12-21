# -*- coding: utf-8 -*-
"""研究指标（V1.1 第三批）：30日线性回归斜率、30日收盘价标准差、量比、额比。

所有窗口均取信号日之前 N 个交易日（不含信号日），只使用信号日及之前可见的数据，
避免未来数据污染，与 30 日摩擦窗口的“排除涨停当天”口径保持一致。
"""
from __future__ import annotations

import math
import statistics
from typing import Any, Sequence

from config import RESEARCH_WINDOW_DAYS


def linear_regression_slope(values: Sequence[float]) -> float | None:
    """普通最小二乘线性回归斜率（y 对 x=0..n-1），样本不足返回 None。"""
    n = len(values)
    if n < 2:
        return None
    x_mean = (n - 1) / 2.0
    y_mean = sum(values) / n
    denom = sum((i - x_mean) ** 2 for i in range(n))
    if denom <= 0:
        return None
    numer = sum((i - x_mean) * (y - y_mean) for i, y in enumerate(values))
    return numer / denom


def compute_research_indicators(
    adj_closes: Sequence[float | None],
    raw_volumes: Sequence[float | None],
    raw_amounts: Sequence[float | None],
    i: int,
    trade_volume: float | None,
    trade_amount: float | None,
    window: int = RESEARCH_WINDOW_DAYS,
) -> dict[str, Any]:
    """计算信号日 i 的研究指标（前 window 个交易日，不含 i）。

    返回键：
      lr_slope_30        前复权收盘价线性回归斜率（元/交易日）
      lr_slope_30_pct    斜率相对窗口均价的百分比（%/交易日）
      close_std_30       前复权收盘价总体标准差（元）
      close_std_30_pct   标准差相对窗口均价的百分比（%）
      avg_volume_30      前 window 日平均成交量（股）
      avg_amount_30      前 window 日平均成交额（元）
      vol_ratio_30       当日成交量 / 前 window 日均量
      amount_ratio_30    当日成交额 / 前 window 日均额
    """
    start = i - window
    result: dict[str, Any] = {
        "lr_slope_30": None, "lr_slope_30_pct": None,
        "close_std_30": None, "close_std_30_pct": None,
        "avg_volume_30": None, "avg_amount_30": None,
        "vol_ratio_30": None, "amount_ratio_30": None,
    }
    if i < window or start < 0:
        return result
    closes: list[float] = []
    for j in range(start, i):
        v = adj_closes[j] if j < len(adj_closes) else None
        if v is None or v <= 0:
            return result
        closes.append(float(v))
    slope = linear_regression_slope(closes)
    mean_close = sum(closes) / window
    std = statistics.pstdev(closes)
    result.update({
        "lr_slope_30": round(slope, 6) if slope is not None else None,
        "lr_slope_30_pct": round(slope / mean_close * 100.0, 4) if slope is not None and mean_close > 0 else None,
        "close_std_30": round(std, 4),
        "close_std_30_pct": round(std / mean_close * 100.0, 4) if mean_close > 0 else None,
    })
    vols: list[float] = []
    amts: list[float] = []
    for j in range(start, i):
        v = raw_volumes[j] if j < len(raw_volumes) else None
        a = raw_amounts[j] if j < len(raw_amounts) else None
        if v is None or v < 0 or a is None or a < 0:
            return result
        vols.append(float(v))
        amts.append(float(a))
    avg_vol = sum(vols) / window
    avg_amt = sum(amts) / window
    result.update({
        "avg_volume_30": round(avg_vol, 2),
        "avg_amount_30": round(avg_amt, 2),
    })
    if trade_volume is not None and avg_vol > 0:
        result["vol_ratio_30"] = round(float(trade_volume) / avg_vol, 4)
    if trade_amount is not None and avg_amt > 0:
        result["amount_ratio_30"] = round(float(trade_amount) / avg_amt, 4)
    return result
