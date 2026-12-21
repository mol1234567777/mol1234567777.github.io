# -*- coding: utf-8 -*-
"""前瞻收益计算（V1.1 修复版）。

修复点：
1. B 口径（次日开盘买入）持有 h 个交易日的卖出日 = 信号日 i + h（买入日 i+1 为第 1 日），
   修复旧版 j = i + 1 + h 的偏移问题。
2. A/B 每个周期（1/5/10/20 与 5/10/20）分别维护状态；仅 status == 'complete' 的样本进入
   对应完整周期统计，不完整样本不进入。
3. 窗口不足（window_insufficient）、停牌（suspended）、缺失行情（missing_bar）分别标记。
4. 最大浮盈/最大回撤（未来 20 个交易日）带有观察是否完整标记 observation_complete。
"""
from __future__ import annotations

from typing import Any, Mapping, Sequence

from config import B_HORIZONS, FORWARD_HORIZONS, MAX_FORWARD_OBSERVATION_DAYS, validate_forward_horizons
from strategies.screening import (
    ADJ_CLOSE, ADJ_HIGH, ADJ_LOW, ADJ_OPEN,
    LIM_HIT, LIM_UP_PRICE,
    LIMIT_STATUS_LIMIT, LIMIT_STATUS_UNKNOWN, RAW_HIGH, RAW_LOW, RAW_OPEN,
    limit_state,
)

STATUS_LABELS = {
    "complete": "完整",
    "window_insufficient": "窗口不足",
    "suspended": "停牌",
    "missing_bar": "缺失行情",
    "one_word_limit": "次日一字涨停",
    "limit_status_unknown": "次日涨停状态未知",
    "error": "数据异常",
    "signal_bar_missing": "信号日缺少行情",
}
ENTRY_STATUSES = {"tradable", "window_insufficient", "suspended", "missing_bar", "one_word_limit",
                  "limit_status_unknown", "error"}


def _missing_kind(
    raw_arr: Sequence[Any],
    adj_arr: Sequence[Any],
    j: int,
    trade_statuses: Sequence[str | None] | None,
) -> str | None:
    """返回 None 表示 j 日行情完整；否则返回 suspended / missing_bar。"""
    if j < 0:
        return "missing_bar"
    if j >= len(raw_arr) or j >= len(adj_arr) or raw_arr[j] is None or adj_arr[j] is None:
        st = trade_statuses[j] if trade_statuses is not None and j < len(trade_statuses) else None
        if st == "suspended":
            return "suspended"
        return "missing_bar"
    return None


def _interval_status(
    raw_arr: Sequence[Any],
    adj_arr: Sequence[Any],
    start: int,
    end: int,
    trade_statuses: Sequence[str | None] | None,
) -> str:
    for j in range(start, end + 1):
        kind = _missing_kind(raw_arr, adj_arr, j, trade_statuses)
        if kind is not None:
            return kind
    return "complete"


def compute_forward(
    code: str,
    i: int,
    dates: Sequence[str],
    raw_arr: Sequence[Any],
    adj_arr: Sequence[Any],
    lim_arr: Sequence[Any],
    trade_statuses: Sequence[str | None] | None = None,
) -> dict[str, Any]:
    """计算信号日 i 的 A/B 两种口径前瞻收益及完整状态。"""
    validate_forward_horizons()
    D = len(dates)
    base = adj_arr[i] if i < len(adj_arr) else None
    base_close = base[ADJ_CLOSE] if base is not None else None
    observation_end = i + MAX_FORWARD_OBSERVATION_DAYS
    fwd_bars = max(0, min(D - 1, observation_end) - i)

    # ---------------- A 口径：信号日收盘价为基准 ----------------
    a_values: dict[int, float | None] = {}
    a_status: dict[str, str] = {}
    for h in FORWARD_HORIZONS:
        exit_idx = i + h
        key = str(h)
        if exit_idx >= D:
            a_status[key] = "window_insufficient"
            a_values[h] = None
            continue
        if base_close is None or base_close <= 0:
            a_status[key] = "missing_bar"
            a_values[h] = None
            continue
        st = _interval_status(raw_arr, adj_arr, i, exit_idx, trade_statuses)
        if st != "complete":
            a_status[key] = st
            a_values[h] = None
            continue
        exit_adj = adj_arr[exit_idx]
        exit_close = exit_adj[ADJ_CLOSE]
        if exit_close is None or exit_close <= 0:
            a_status[key] = "missing_bar"
            a_values[h] = None
            continue
        a_status[key] = "complete"
        a_values[h] = (exit_close / base_close - 1.0) * 100.0

    # ---------------- 最大浮盈 / 最大回撤（20 日观察） ----------------
    obs_bars = 0
    obs_status = "window_insufficient" if observation_end >= D else "complete"
    if observation_end < D:
        st = _interval_status(raw_arr, adj_arr, i + 1, observation_end, trade_statuses)
        obs_status = st
    else:
        # 窗口不足时仍检查已有区间内是否停牌/缺失，以便标记更具体原因
        available_end = D - 1
        if available_end >= i + 1:
            st = _interval_status(raw_arr, adj_arr, i + 1, available_end, trade_statuses)
            if st != "complete":
                obs_status = st
        obs_bars = max(0, available_end - i)
    if obs_status == "complete":
        obs_bars = MAX_FORWARD_OBSERVATION_DAYS
    obs_complete = obs_status == "complete"
    max_gain = max_dd = None
    if base_close is not None and base_close > 0 and i + 1 < D:
        highs: list[float] = []
        lows: list[float] = []
        for j in range(i + 1, min(D, observation_end + 1)):
            a = adj_arr[j] if j < len(adj_arr) else None
            if a is None:
                continue
            if a[ADJ_HIGH] is not None:
                highs.append(float(a[ADJ_HIGH]))
            if a[ADJ_LOW] is not None:
                lows.append(float(a[ADJ_LOW]))
        if highs:
            max_gain = (max(highs) / base_close - 1.0) * 100.0
        if lows:
            max_dd = (min(lows) / base_close - 1.0) * 100.0

    # ---------------- 后续涨停次数（核心口径 hit_limit_up） ----------------
    subsequent = 0
    for j in range(i + 1, min(D, observation_end + 1)):
        lj = lim_arr[j] if j < len(lim_arr) else None
        if lj is not None and lj[LIM_HIT] == 1:
            subsequent += 1

    # ---------------- B 口径：次日开盘价买入 ----------------
    b_values: dict[int, float | None] = {h: None for h in B_HORIZONS}
    b_status: dict[str, str] = {str(h): "window_insufficient" for h in B_HORIZONS}
    tradable = False
    entry_status = "window_insufficient"
    entry_note = ""
    entry_date: str | None = None
    entry_price: float | None = None
    nxt = i + 1
    if nxt >= D:
        entry_status = "window_insufficient"
        entry_note = "信号位于数据窗口最后一个交易日，窗口不足，无次日行情"
    else:
        n_date = dates[nxt] if nxt < len(dates) else str(nxt)
        entry_date = n_date
        kind = _missing_kind(raw_arr, adj_arr, nxt, trade_statuses)
        if kind is not None:
            entry_status = kind
            entry_note = (f"次日 {n_date} 停牌，无法按开盘价买入" if kind == "suspended"
                          else f"次日 {n_date} 无行情（缺失），无法按开盘价买入")
        else:
            n_raw = raw_arr[nxt]
            n_adj = adj_arr[nxt]
            n_lim = lim_arr[nxt] if nxt < len(lim_arr) else None
            n_open = n_adj[ADJ_OPEN]
            # V1.2：次日涨停状态未知时，不得直接认定 B 口径可交易；
            # 明确无涨跌幅限制的日期视为已知（不是未知），也不属于涨停。
            n_state = limit_state(n_lim)
            next_limit_known = n_state != LIMIT_STATUS_UNKNOWN
            if not next_limit_known:
                entry_status = "limit_status_unknown"
                entry_note = f"次日 {n_date} 涨停状态未知，无法确认是否可交易"
            else:
                # 一字涨停判断：次日核心口径涨停，且不复权与前复权均开=高=低=收（无波动）
                lu_price = n_lim[LIM_UP_PRICE] if n_lim is not None and len(n_lim) > LIM_UP_PRICE else None
                n_hit = n_state == LIMIT_STATUS_LIMIT
                raw_flat = (n_raw[RAW_OPEN] is not None and n_raw[RAW_HIGH] is not None
                            and n_raw[RAW_LOW] is not None
                            and abs(float(n_raw[RAW_OPEN]) - float(n_raw[RAW_HIGH])) < 1e-6
                            and abs(float(n_raw[RAW_OPEN]) - float(n_raw[RAW_LOW])) < 1e-6)
                adj_flat = (n_adj[ADJ_OPEN] is not None and n_adj[ADJ_HIGH] is not None
                            and n_adj[ADJ_LOW] is not None
                            and abs(float(n_adj[ADJ_OPEN]) - float(n_adj[ADJ_HIGH])) < 1e-6
                            and abs(float(n_adj[ADJ_OPEN]) - float(n_adj[ADJ_LOW])) < 1e-6)
                price_at_limit = lu_price is not None and n_raw[RAW_OPEN] is not None and (
                    float(n_raw[RAW_OPEN]) >= float(lu_price) - 0.005)
                one_word = bool(raw_flat and adj_flat and n_hit)
                if one_word:
                    entry_status = "one_word_limit"
                    entry_note = f"次日 {n_date} 一字涨停，无法按开盘价买入"
                elif n_open is None or n_open <= 0:
                    entry_status = "missing_bar"
                    entry_note = f"次日 {n_date} 开盘价缺失"
                else:
                    tradable = True
                    entry_status = "tradable"
                    entry_price = float(n_open)
                    entry_note = f"次日 {n_date} 开盘价买入"
                    for h in B_HORIZONS:
                        key = str(h)
                        exit_idx = i + h  # 买入日 i+1 为第 1 日，持有 h 日后收盘卖出日 = i+h
                        if exit_idx >= D:
                            b_status[key] = "window_insufficient"
                            continue
                        st = _interval_status(raw_arr, adj_arr, nxt, exit_idx, trade_statuses)
                        if st != "complete":
                            b_status[key] = st
                            continue
                        exit_adj = adj_arr[exit_idx]
                        exit_close = exit_adj[ADJ_CLOSE]
                        if exit_close is None or exit_close <= 0:
                            b_status[key] = "missing_bar"
                            continue
                        b_status[key] = "complete"
                        b_values[h] = (exit_close / entry_price - 1.0) * 100.0
    if not tradable and entry_status == "tradable":
        entry_status = "missing_bar"
    if not tradable:
        for h in B_HORIZONS:
            b_status[str(h)] = entry_status

    def rnd(v: float | None) -> float | None:
        return None if v is None else round(float(v), 2)

    return {
        "r1": rnd(a_values.get(1)), "r5": rnd(a_values.get(5)),
        "r10": rnd(a_values.get(10)), "r20": rnd(a_values.get(20)),
        "a_status": a_status,
        "max_gain": rnd(max_gain), "max_drawdown": rnd(max_dd),
        "max_gain_observation_complete": obs_complete,
        "max_drawdown_observation_complete": obs_complete,
        "observation_status": obs_status, "observation_bars": obs_bars,
        "observation_required_bars": MAX_FORWARD_OBSERVATION_DAYS,
        "subsequent_limit_ups": subsequent,
        "subsequent_limit_ups_complete": obs_complete,
        "fwd_bars": fwd_bars,
        "tradable": tradable, "entry_status": entry_status, "entry_note": entry_note,
        "entry_date": entry_date, "entry_price_qfq": round(entry_price, 4) if entry_price is not None else None,
        "b5": rnd(b_values.get(5)), "b10": rnd(b_values.get(10)), "b20": rnd(b_values.get(20)),
        "b_status": b_status,
    }
