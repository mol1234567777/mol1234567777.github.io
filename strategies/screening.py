# -*- coding: utf-8 -*-
"""异常涨停筛选规则（纯逻辑，便于单元测试）V1.2 审查修复版。

核心参数保持 V1.0 确认值：
- 沪深主板 60/00，排除 ST（由历史股票状态在候选池阶段约束）
- 收盘价 1~10 元（不复权）
- 30 日摩擦窗口（前复权，不含涨停当天）
- 30 日振幅比 H30/L30 ≤ 1.25
- 30 日平均换手率 1%~26%
- 30 日内仅出现当天一次涨停（以核心口径 hit_limit_up 计数，含当日）
- 不允许向上跳空（不复权今低 ≤ 昨高）
- 数据条件按信号日及之前的数据独立判断

审查修复：
- 输入先校验再计算：缺失/非有限/结构错误返回结构化“无法计算”，不抛异常；
- 首板状态显式区分：涨停 / 未涨停 / 不适用（无涨跌幅限制）/ 未知；
- 首板窗口（含当日）与振幅/换手窗口（前 30 日）使用独立门槛；
- 关闭跳空限制时不比较缺失价格，直接标记“未启用”；
- as-of 数据检查不再把当日不参与硬筛的前复权/换手缺失误判为候选阻断；
- 硬筛条件键与 Web 展示顺序分离；参数严格校验（拒绝未知键、非整数窗口、非法布尔和越界值）。
"""
from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from config import (
    HARD_CONDITION_KEYS, RESEARCH_WINDOW_DAYS, SCREEN_DEFAULT, SCREEN_LIMITS,
    WEB_CONDITION_ORDER,
)
from strategies.limit_rules import (
    LIMIT_STATUS_LIMIT, LIMIT_STATUS_NOT_APPLICABLE, LIMIT_STATUS_NOT_LIMIT,
    LIMIT_STATUS_UNKNOWN, NO_LIMIT_RULES, parse_optional_bool,
)
from strategies.indicators import compute_research_indicators
from utils import safe_float

# raw tuple 下标（与 services.research 加载保持一致）
RAW_OPEN, RAW_HIGH, RAW_LOW, RAW_CLOSE, RAW_PREV_CLOSE, RAW_PREV_SOURCE = 0, 1, 2, 3, 4, 5
RAW_VOLUME, RAW_AMOUNT, RAW_TURNOVER, RAW_PCT = 6, 7, 8, 9
# adj tuple 下标
ADJ_OPEN, ADJ_HIGH, ADJ_LOW, ADJ_CLOSE = 0, 1, 2, 3
# lim tuple 下标（V1.1 统一口径；新增 LIM_RULE 兼容旧 9 元组）
LIM_HIT, LIM_CLOSED, LIM_SEALED, LIM_VERIFIED = 0, 1, 2, 3
LIM_UP_PRICE, LIM_DOWN_PRICE, LIM_PCT, LIM_LEGACY_IS_LIMIT, LIM_SOURCE = 4, 5, 6, 7, 8
LIM_RULE = 9

_EPS = 1e-9
_NUMERIC_KEYS = (
    "friction_days", "first_board_days", "max_range", "min_turnover",
    "max_turnover", "min_price", "max_price",
)
_BOOL_KEYS = ("require_no_gap", "exclude_errors")
_INT_KEYS = {"friction_days", "first_board_days"}

FAIL_LABELS = {
    "price": "价格不在区间", "first_board": "非首板/未收盘涨停", "range": "振幅比超阈值",
    "turnover": "换手率不在区间", "gap": "向上跳空未回补", "data": "存在数据异常",
}


def _truthy(value: Any, default: bool = True) -> int:
    """兼容旧辅助函数：显式解析布尔值，无法识别时回退默认。"""
    parsed = parse_optional_bool(value)
    if parsed is not None:
        return parsed
    return 1 if default else 0


def normalize_screen_params(
    raw: Mapping[str, Any] | None = None, *, mode: str = "research", strict: bool = True
) -> dict[str, Any]:
    """规范化筛选参数。

    严格模式（默认）：
    - 拒绝未知参数名；
    - 拒绝非整数窗口（friction_days / first_board_days）；
    - 拒绝非法布尔文本；
    - 拒绝非有限数值与越界值（不再静默截断/四舍五入）；
    mode="baseline" 时还要求最终参数与任务书 SCREEN_DEFAULT 完全一致。
    """
    if mode not in ("research", "baseline"):
        raise ValueError("参数模式只能是 research 或 baseline")
    raw = {} if raw is None else dict(raw)
    allowed = set(SCREEN_DEFAULT)
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise ValueError(f"未知筛选参数：{unknown}")
    p: dict[str, Any] = {}
    for key in _NUMERIC_KEYS:
        val = raw.get(key, SCREEN_DEFAULT[key])
        if isinstance(val, bool):
            raise ValueError(f"参数 {key} 必须是数字")
        try:
            f = float(val)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"参数 {key} 必须是数字") from exc
        if not math.isfinite(f):
            raise ValueError(f"参数 {key} 不是有效数字")
        if key in _INT_KEYS:
            if abs(f - round(f)) > 1e-9:
                raise ValueError(f"参数 {key} 必须是整数交易日")
            f = int(round(f))
        lo, hi = SCREEN_LIMITS[key]
        if strict and (f < lo - 1e-12 or f > hi + 1e-12):
            raise ValueError(f"参数 {key}={f} 超出允许范围 {lo}~{hi}")
        p[key] = int(f) if key in _INT_KEYS else round(float(f), 4)
    for key in _BOOL_KEYS:
        val = raw.get(key, SCREEN_DEFAULT[key])
        parsed = parse_optional_bool(val)
        if parsed is None:
            raise ValueError(f"参数 {key} 必须是布尔值（0/1/true/false）")
        p[key] = parsed
    if p["min_turnover"] > p["max_turnover"]:
        raise ValueError("换手率下限不能大于上限")
    if p["min_price"] > p["max_price"]:
        raise ValueError("价格下限不能大于上限")
    if mode == "baseline":
        base = _baseline_params()
        if p != base:
            diff = {k: (base[k], p[k]) for k in p if p.get(k) != base.get(k)}
            raise ValueError(f"基准模式锁定任务书参数，不允许修改：{diff}")
    return p


def _baseline_params() -> dict[str, Any]:
    p = dict(SCREEN_DEFAULT)
    for k in _INT_KEYS:
        p[k] = int(p[k])
    for k in _BOOL_KEYS:
        p[k] = int(_truthy(p[k]))
    for k in _NUMERIC_KEYS:
        if k not in _INT_KEYS:
            p[k] = round(float(p[k]), 4)
    return {k: p[k] for k in ("friction_days", "first_board_days", "max_range", "min_turnover",
                              "max_turnover", "min_price", "max_price", "require_no_gap", "exclude_errors")}


def web_condition_label(key: str, p: Mapping[str, Any]) -> str:
    if key == "price":
        return f"价格 {p['min_price']:g}~{p['max_price']:g} 元"
    if key == "first_board":
        return f"{p['first_board_days']}日首板"
    if key == "range":
        return f"振幅比 ≤{p['max_range']:g}"
    if key == "turnover":
        return f"均换手 {p['min_turnover']:g}%~{p['max_turnover']:g}%"
    if key == "gap":
        return "无向上跳空" if p["require_no_gap"] else "无跳空（未要求）"
    if key == "data":
        return "数据完整" if p["exclude_errors"] else "数据（未排除异常）"
    return key


def _row_val(row: Any, idx: int) -> Any:
    try:
        if row is None or idx < 0 or idx >= len(row):
            return None
        return row[idx]
    except Exception:  # noqa: BLE001
        return None


def _finite(value: Any) -> float | None:
    return safe_float(value)


def _positive(value: Any) -> float | None:
    f = safe_float(value)
    return f if f is not None and f > 0 else None


def _valid_ohlc_values(o: Any, h: Any, l: Any, c: Any) -> bool:
    vals = [_positive(o), _positive(h), _positive(l), _positive(c)]
    if any(v is None for v in vals):
        return False
    o_f, h_f, l_f, c_f = vals  # type: ignore[misc]
    return l_f <= min(o_f, c_f) + _EPS and h_f >= max(o_f, c_f) - _EPS


def _valid_ohlc_tuple(o: Any, h: Any, l: Any, c: Any) -> bool:
    return _valid_ohlc_values(o, h, l, c)


def limit_state(row: Any) -> str:
    """显式涨停状态：limit / not_limit / not_applicable / unknown。"""
    if row is None:
        return LIMIT_STATUS_UNKNOWN
    hit = _row_val(row, LIM_HIT)
    rule = _row_val(row, LIM_RULE)
    if hit == 1:
        return LIMIT_STATUS_LIMIT
    if hit == 0:
        return LIMIT_STATUS_NOT_LIMIT
    if hit is None:
        if rule in NO_LIMIT_RULES:
            return LIMIT_STATUS_NOT_APPLICABLE
        return LIMIT_STATUS_UNKNOWN
    return LIMIT_STATUS_UNKNOWN


def find_asof_data_errors(
    raw_arr: Sequence[Any],
    adj_arr: Sequence[Any],
    i: int,
    need_hist: int,
    trade_statuses: Sequence[str | None] | None = None,
    dates: Sequence[str] | None = None,
    *,
    friction_days: int | None = None,
    first_board_days: int | None = None,
) -> list[str]:
    """仅基于信号日 i 及之前数据（按规则所需字段/日期）检查数据质量。

    - 信号日：校验不复权 OHLC / 成交量 / 成交额；不检查当日不使用的前复权与换手字段；
    - 前置窗口：校验前 max(摩擦窗口, 首板窗口-1) 个交易日的不复权/前复权/换手数据；
    - 未来交易日（> i）的行情缺失或数据异常不会进入结果；
    - 缺失行情与确认停牌分开标记。
    """
    if i < 0 or i >= len(raw_arr):
        return ["信号日无有效行情"]
    fr = int(friction_days) if friction_days is not None else int(need_hist)
    fb = int(first_board_days) if first_board_days is not None else int(need_hist)
    hist_need = max(0, max(fr, fb - 1))
    start = max(0, i - hist_need)
    missing_suspended: list[int] = []
    missing_unknown: list[int] = []
    bad_raw_ohlc: list[int] = []
    bad_adj_ohlc: list[int] = []
    missing_adj: list[int] = []
    bad_volume: list[int] = []
    bad_amount: list[int] = []
    missing_turnover: list[int] = []
    bad_turnover: list[int] = []

    def _status(j: int) -> str | None:
        if trade_statuses is not None and 0 <= j < len(trade_statuses):
            return trade_statuses[j]
        return None

    for j in range(start, i + 1):
        r = raw_arr[j] if j < len(raw_arr) else None
        is_today = j == i
        if r is None:
            if _status(j) == "suspended":
                missing_suspended.append(j)
            else:
                missing_unknown.append(j)
            continue
        ro, rh, rl, rc = (_row_val(r, k) for k in (RAW_OPEN, RAW_HIGH, RAW_LOW, RAW_CLOSE))
        if not _valid_ohlc_values(ro, rh, rl, rc):
            bad_raw_ohlc.append(j)
        vol, amt = _finite(_row_val(r, RAW_VOLUME)), _finite(_row_val(r, RAW_AMOUNT))
        if vol is None or vol <= 0:
            bad_volume.append(j)
        if amt is None or amt < 0:
            bad_amount.append(j)
        if not is_today:
            turn = _finite(_row_val(r, RAW_TURNOVER))
            if turn is None:
                missing_turnover.append(j)
            elif turn < 0 or turn > 100:
                bad_turnover.append(j)
            a = adj_arr[j] if j < len(adj_arr) else None
            if a is None:
                missing_adj.append(j)
            elif not _valid_ohlc_values(_row_val(a, ADJ_OPEN), _row_val(a, ADJ_HIGH),
                                        _row_val(a, ADJ_LOW), _row_val(a, ADJ_CLOSE)):
                bad_adj_ohlc.append(j)

    def _days(idxs: list[int]) -> str:
        if dates is not None:
            labels = [str(dates[j]) if j < len(dates) else str(j) for j in idxs[:3]]
        else:
            labels = [str(j) for j in idxs[:3]]
        suffix = " 等" if len(idxs) > 3 else ""
        return "、".join(labels) + suffix

    errors: list[str] = []
    if missing_suspended:
        errors.append(f"窗口内停牌 {len(missing_suspended)} 个交易日（{_days(missing_suspended)}），无法计算完整指标")
    if missing_unknown:
        errors.append(f"窗口内缺少 {len(missing_unknown)} 个交易日行情且无法确认停牌（{_days(missing_unknown)}）")
    if missing_adj:
        errors.append(f"窗口内缺少 {len(missing_adj)} 个交易日前复权行情（{_days(missing_adj)}）")
    if bad_raw_ohlc:
        errors.append(f"不复权 OHLC 异常 {len(bad_raw_ohlc)} 个交易日（{_days(bad_raw_ohlc)}）")
    if bad_adj_ohlc:
        errors.append(f"前复权 OHLC 异常 {len(bad_adj_ohlc)} 个交易日（{_days(bad_adj_ohlc)}）")
    if bad_volume:
        errors.append(f"成交量缺失或≤0 {len(bad_volume)} 个交易日（{_days(bad_volume)}）")
    if bad_amount:
        errors.append(f"成交额缺失或为负 {len(bad_amount)} 个交易日（{_days(bad_amount)}）")
    if missing_turnover:
        errors.append(f"换手率缺失 {len(missing_turnover)} 个交易日（{_days(missing_turnover)}）")
    if bad_turnover:
        errors.append(f"换手率超出 0~100% {len(bad_turnover)} 个交易日（{_days(bad_turnover)}）")
    return errors


def evaluate_conditions(
    code: str,
    i: int,
    dates: Sequence[str],
    raw_arr: Sequence[Any],
    adj_arr: Sequence[Any],
    lim_arr: Sequence[Any],
    params: Mapping[str, Any],
    stock_name: str,
    asof_errors: Sequence[str],
    universe_eligible: bool = True,
) -> dict[str, Any] | None:
    """对信号日 i 进行六项条件评估；输入缺失/异常时返回结构化结果，不抛异常。"""
    if i < 0 or i >= len(raw_arr):
        return None
    raw = raw_arr[i]
    if raw is None:
        return None
    lim = lim_arr[i] if i < len(lim_arr) else None
    hit_raw = _row_val(lim, LIM_HIT)
    closed_at_limit = _row_val(lim, LIM_CLOSED)
    sealed_limit_up = _row_val(lim, LIM_SEALED)
    legacy_is_limit_up = _row_val(lim, LIM_LEGACY_IS_LIMIT)
    today_state = limit_state(lim)
    hit = today_state == LIMIT_STATUS_LIMIT

    open_ = _row_val(raw, RAW_OPEN)
    high = _row_val(raw, RAW_HIGH)
    low = _row_val(raw, RAW_LOW)
    close = _positive(_row_val(raw, RAW_CLOSE))
    prev_close = _positive(_row_val(raw, RAW_PREV_CLOSE))
    volume = _finite(_row_val(raw, RAW_VOLUME))
    amount = _finite(_row_val(raw, RAW_AMOUNT))
    turnover_today = _finite(_row_val(raw, RAW_TURNOVER))
    pct_change = _finite(_row_val(raw, RAW_PCT))

    fatal_errors: list[str] = []
    if not _valid_ohlc_values(open_, high, low, _row_val(raw, RAW_CLOSE)):
        fatal_errors.append("信号日不复权 OHLC 缺失、非有限或逻辑异常，无法计算")
    if close is None:
        fatal_errors.append("信号日收盘价缺失或无效，无法计算价格条件")

    m: dict[str, Any] = {
        "close": round(close, 2) if close is not None else None,
        "pct_change": round(pct_change, 2) if pct_change is not None else None,
        "amount": round(amount, 2) if amount is not None else None,
        "turnover_today": round(turnover_today, 3) if turnover_today is not None else None,
    }
    checks: dict[str, bool] = {}
    texts: dict[str, str] = {}

    # ---------- 价格 ----------
    if close is None:
        checks["price"] = False
        texts["price"] = "信号日收盘价缺失/无效，无法计算"
    else:
        price_ok = (params["min_price"] - _EPS) <= close <= (params["max_price"] + _EPS)
        checks["price"] = price_ok
        texts["price"] = f"收盘 {close:.2f} 元 · 区间 {params['min_price']:g}~{params['max_price']:g} 元"

    # ---------- 前置窗口：振幅/换手（前 fr 日）与首板（含当日 fb 日）分别设门槛 ----------
    fr, fb = int(params["friction_days"]), int(params["first_board_days"])
    h30 = l30 = r30 = avg_t = None
    lc = None
    first_board_known = False
    unknown_limit_days: list[str] = []
    not_applicable_days: list[str] = []

    range_ok = False
    if i < fr:
        texts["range"] = f"前置历史不足（需 {fr} 个历史交易日，当前仅 {i} 个）"
    else:
        highs: list[float] = []
        lows: list[float] = []
        bad_adj = False
        for j in range(i - fr, i):
            a = adj_arr[j] if j < len(adj_arr) else None
            if a is None:
                bad_adj = True
                continue
            ah, al = _positive(_row_val(a, ADJ_HIGH)), _positive(_row_val(a, ADJ_LOW))
            if ah is None or al is None or ah < al:
                bad_adj = True
            else:
                highs.append(ah)
                lows.append(al)
        if not bad_adj and len(highs) == fr:
            h30, l30 = max(highs), min(lows)
            r30 = h30 / l30 if l30 > 0 else None
        if r30 is None:
            range_ok = False
            texts["range"] = "前复权窗口数据不足或无效，无法计算"
        else:
            range_ok = r30 <= params["max_range"] + _EPS
            texts["range"] = f"振幅比 {r30:.3f}（H30 {h30:.2f} / L30 {l30:.2f}，阈值 ≤{params['max_range']:g}）"

    turn_ok = False
    if i < fr:
        texts["turnover"] = f"前置历史不足（需 {fr} 个历史交易日，当前仅 {i} 个）"
    else:
        turns: list[float] = []
        bad_turn = False
        for j in range(i - fr, i):
            rj = raw_arr[j] if j < len(raw_arr) else None
            if rj is None:
                bad_turn = True
                continue
            t = _finite(_row_val(rj, RAW_TURNOVER))
            if t is None or t < 0 or t > 100:
                bad_turn = True
                continue
            turns.append(t)
        if bad_turn or len(turns) != fr:
            turn_ok = False
            texts["turnover"] = f"近 {fr} 日换手率存在缺失或越界，按规则标记异常"
        else:
            avg_t = sum(turns) / fr
            turn_ok = (params["min_turnover"] - _EPS) <= avg_t <= (params["max_turnover"] + _EPS)
            texts["turnover"] = f"均值 {avg_t:.2f}%（区间 {params['min_turnover']:g}%~{params['max_turnover']:g}%）"

    first_ok = False
    if i < fb - 1:
        texts["first_board"] = f"前置历史不足（需 {fb - 1} 个历史交易日，当前仅 {i} 个）"
    else:
        prior_lu = 0
        for j in range(i - fb + 1, i):
            lj = lim_arr[j] if j < len(lim_arr) else None
            st = limit_state(lj)
            if st == LIMIT_STATUS_UNKNOWN:
                d = dates[j] if j < len(dates) else str(j)
                unknown_limit_days.append(d)
            elif st == LIMIT_STATUS_NOT_APPLICABLE:
                d = dates[j] if j < len(dates) else str(j)
                not_applicable_days.append(d)
            elif st == LIMIT_STATUS_LIMIT:
                prior_lu += 1
        if today_state == LIMIT_STATUS_UNKNOWN:
            first_ok = False
            first_board_known = False
            texts["first_board"] = "当日涨停状态未知，无法进行首板判断"
        elif unknown_limit_days:
            first_ok = False
            first_board_known = False
            preview = "、".join(unknown_limit_days[:3]) + (" 等" if len(unknown_limit_days) > 3 else "")
            texts["first_board"] = (f"近 {fb} 个交易日有 {len(unknown_limit_days)} 日历史涨停状态未知（{preview}），"
                                    "无法确认首板")
        else:
            first_board_known = True
            lc = prior_lu + (1 if today_state == LIMIT_STATUS_LIMIT else 0)
            first_ok = today_state == LIMIT_STATUS_LIMIT and lc == 1
            if today_state == LIMIT_STATUS_LIMIT:
                seal_note = ""
                if sealed_limit_up == 1:
                    seal_note = "，官方涨停池已确认封板"
                elif sealed_limit_up == 0:
                    seal_note = "，官方涨停池未收录（与收盘价口径不同）"
                elif sealed_limit_up is None:
                    seal_note = "，官方涨停池未校验"
                texts["first_board"] = f"近 {fb} 个交易日收盘涨停 {lc} 次" + ("" if lc == 1 else "（非首板）") + seal_note
            elif today_state == LIMIT_STATUS_NOT_APPLICABLE:
                texts["first_board"] = f"当日无涨跌幅限制，不计为涨停 · 近 {fb} 日涨停 {lc} 次"
            else:
                texts["first_board"] = f"当日未收盘涨停 · 近 {fb} 日涨停 {lc} 次"
    checks["range"], checks["turnover"], checks["first_board"] = range_ok, turn_ok, first_ok

    # ---------- 跳空 ----------
    prev = raw_arr[i - 1] if i > 0 and i - 1 < len(raw_arr) else None
    prev_high = _positive(_row_val(prev, RAW_HIGH)) if prev is not None else None
    low_f = _positive(low)
    if not params["require_no_gap"]:
        checks["gap"] = True
        texts["gap"] = "未启用（当前未要求）"
    elif low_f is None or prev_high is None:
        checks["gap"] = False
        if low_f is None:
            texts["gap"] = "信号日最低价缺失或无效，无法判断跳空"
        else:
            texts["gap"] = "前一日行情/最高价缺失或无效，无法判断跳空"
    else:
        gap_ok = low_f <= prev_high + _EPS
        checks["gap"] = gap_ok
        texts["gap"] = (f"今低 {low_f:.2f} ≤ 昨高 {prev_high:.2f}，未向上跳空" if gap_ok
                        else f"今低 {low_f:.2f} > 昨高 {prev_high:.2f}，向上跳空未回补")

    # ---------- 数据完整性（输入校验优先，不受 exclude_errors 放宽） ----------
    err_msgs = list(asof_errors or [])
    if fatal_errors:
        checks["data"] = False
        texts["data"] = "无法计算：" + "；".join(fatal_errors[:2])
    else:
        data_ok = not err_msgs
        if err_msgs:
            data_text = "存在数据异常：" + "；".join(str(msg)[:90] for msg in err_msgs[:2])
        else:
            data_text = "信号日及之前所需窗口数据完整（不含未来日期）"
        if not params["exclude_errors"]:
            checks["data"] = True
            data_text += "（当前未排除）"
        else:
            checks["data"] = data_ok
        texts["data"] = data_text

    # ---------- 研究指标（只传入信号日及之前数据，避免未来数据污染） ----------
    if fatal_errors:
        # 信号日输入无效时任何条件都不得判定为通过，统一返回不可计算
        for key in WEB_CONDITION_ORDER:
            checks[key] = False
            if key not in ("price", "data"):
                texts[key] = "信号日行情异常，无法完成条件评估"
        first_board_known = False
    qfq_closes = [_positive(_row_val(a, ADJ_CLOSE)) if a is not None else None for a in adj_arr[:i + 1]]
    raw_volumes = [safe_float(_row_val(r, RAW_VOLUME)) if r is not None else None for r in raw_arr[:i + 1]]
    raw_amounts = [safe_float(_row_val(r, RAW_AMOUNT)) if r is not None else None for r in raw_arr[:i + 1]]
    research = compute_research_indicators(
        qfq_closes, raw_volumes, raw_amounts, i, volume, amount, window=RESEARCH_WINDOW_DAYS,
    )

    conditions = [
        {"key": key, "label": web_condition_label(key, params), "passed": bool(checks.get(key, False)),
         "text": texts.get(key, ""),
         "unknown": bool((key == "first_board" and not first_board_known)
                         or (key == "data" and bool(fatal_errors))
                         or (bool(fatal_errors) and key != "data")),
         "disabled": bool(key == "gap" and not params["require_no_gap"])}
        for key in WEB_CONDITION_ORDER
    ]
    all_hard_ok = all(bool(checks.get(k, False)) for k in HARD_CONDITION_KEYS)
    eligible = bool(universe_eligible and hit and all_hard_ok)

    if today_state == LIMIT_STATUS_LIMIT:
        hit_value: bool | None = True
    elif today_state in (LIMIT_STATUS_NOT_LIMIT, LIMIT_STATUS_NOT_APPLICABLE):
        hit_value = False
    else:
        hit_value = None

    m.update({
        "r30": round(r30, 4) if r30 is not None else None,
        "h30": round(h30, 4) if h30 is not None else None,
        "l30": round(l30, 4) if l30 is not None else None,
        "avg_turnover": round(avg_t, 3) if avg_t is not None else None,
        "limit_count": lc, "first_board_known": first_board_known,
        "unknown_limit_days": list(unknown_limit_days),
        "not_applicable_limit_days": list(not_applicable_days),
        "today_limit_state": today_state,
        "prev_high": round(prev_high, 2) if prev_high is not None else None,
        "low": round(float(low), 2) if _positive(low) is not None else None,
        "high": round(float(high), 2) if _positive(high) is not None else None,
        "open": round(float(open_), 2) if _positive(open_) is not None else None,
        "hit_limit_up": hit_raw, "closed_at_limit": closed_at_limit,
        "sealed_limit_up": sealed_limit_up, "legacy_is_limit_up": legacy_is_limit_up,
        **research,
    })
    return {
        "code": code, "name": stock_name, "trade_date": dates[i] if i < len(dates) else None,
        "is_limit_up": hit_value,  # 核心策略口径 = hit_limit_up（未知保留 None）
        "hit_limit_up": hit_value, "closed_at_limit": closed_at_limit,
        "sealed_limit_up": sealed_limit_up, "legacy_is_limit_up": legacy_is_limit_up,
        "limit_state": today_state,
        "universe_eligible": bool(universe_eligible),
        "first_board_known": first_board_known, "unknown_limit_days": list(unknown_limit_days),
        "eligible": eligible, "metrics": m, "checks": checks, "conditions": conditions,
        "fail_count": sum(1 for c in conditions if not c["passed"]),
        "unknown_count": sum(1 for c in conditions if c.get("unknown")),
        "uncomputable": bool(fatal_errors),
        "evaluation_error": (("单股数据异常：" + "；".join(fatal_errors)) if fatal_errors else None),
    }
