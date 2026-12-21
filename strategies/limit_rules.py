# -*- coding: utf-8 -*-
"""交易所涨跌停规则与三种涨停口径定义（V1.2 审查修复版）。

口径约定（V1.1 统一，V1.2 保持）：
- closed_at_limit       : 规则口径，收盘价达到按交易所规则（及官方涨停价）计算的涨停价。
- sealed_limit_up       : 封板验证口径，同花顺官方涨停池该日是否包含该股（未校验日期为 None）。
- hit_limit_up          : 核心策略口径，采用收盘涨停 closed_at_limit；官方涨停池仅用于验证封板状态。
- is_limit_up (legacy)  : 兼容旧版字段：官方涨停池校验日以官方为准，未校验日保留规则计算值。

V1.2 审查修复：
1. 先确定最终参考价（官方昨收优先、其次可信来源昨收），再按规则分侧推导缺失的涨停价/跌停价，
   并分别保存参考价/涨停价/跌停价来源；
2. 规则选择显式包含市场、板块、上市阶段与交易日；仅支持沪深主板，其他板块明确标记 unsupported；
3. 历史 ST 状态不得用当前快照无条件回退；缺失/非法状态标记未知；
4. 老规则上市首日使用非对称边界（涨停 44% / 跌停 36%），参考价类型独立声明；
5. 交易日历必须覆盖上市起算点，否则返回未知，不把窗口首日伪造为上市首日；
6. 价格采用分（0.01 元）精度 Decimal 比较：等于边界才算涨跌停，越界单独标记价格冲突；
7. validate_limit_rows 始终校验价格口径，检测重复键，并区分股池未校验/未入池/入池。
"""
from __future__ import annotations

import bisect
import math
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Mapping, Sequence

from config import (
    BOARD_MAIN, REGISTRATION_REFORM_DATE, RULE_IPO_FIRST_DAY_44, RULE_IPO_NO_LIMIT,
    RULE_MAIN_10, RULE_ST_5, SOURCE_LIMIT, VERIFIED_PREV_CLOSE_SOURCES,
)
from utils import is_main_board_code, safe_float

_CENT = Decimal("0.01")
_HUNDRED = Decimal("100")

# 明确的状态标识（供入口、校验与展示层复用）
LIMIT_STATUS_LIMIT = "limit"
LIMIT_STATUS_NOT_LIMIT = "not_limit"
LIMIT_STATUS_NOT_APPLICABLE = "not_applicable"
LIMIT_STATUS_UNKNOWN = "unknown"
LIMIT_STATUS_UNSUPPORTED = "unsupported"
LIMIT_STATUS_PRICE_CONFLICT = "price_conflict"

# 规则未知/不适用原因标识
RULE_UNKNOWN_ST = "unknown_st_state"
RULE_UNKNOWN_LIST_DATE = "unknown_list_date"
RULE_UNKNOWN_IPO_PHASE = "unknown_ipo_phase"
RULE_UNSUPPORTED_BOARD = "unsupported_board"
RULE_INVALID_TRADE_DATE = "invalid_trade_date"
RULE_NOT_LISTED = "not_listed"
RULE_REFERENCE_UNVERIFIED = "reference_unverified"
NO_LIMIT_RULES = {RULE_IPO_NO_LIMIT}
OLD_FIRST_DAY_DOWN_PCT = 36.0


def parse_optional_bool(value: Any) -> int | None:
    """显式解析 0/1/布尔/约定字符串；无法识别返回 None（未知），不把 "0" 当 True。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, (int,)):
        return 1 if value == 1 else (0 if value == 0 else None)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return 1 if value == 1.0 else (0 if value == 0.0 else None)
    if isinstance(value, str):
        s = value.strip().lower()
        if s in {"1", "true", "yes", "y", "on"}:
            return 1
        if s in {"0", "false", "no", "n", "off"}:
            return 0
        return None
    return None


def _to_decimal(value: float | int | str) -> Decimal:
    return Decimal(str(value))


def _parse_decimal_price(value: Any) -> Decimal | None:
    f = safe_float(value)
    if f is None or f <= 0:
        return None
    return _to_decimal(f)


def round_price(value: Decimal) -> Decimal:
    """四舍五入到 0.01 元（ROUND_HALF_UP，非银行家舍入）。"""
    return value.quantize(_CENT, rounding=ROUND_HALF_UP)


def _round_cent(value: Decimal | None) -> Decimal | None:
    return round_price(value) if value is not None else None


def _price_float(value: Decimal | None) -> float | None:
    return float(value) if value is not None else None


def compute_limit_prices(
    prev_close: float | None, limit_pct: float | None
) -> tuple[float | None, float | None]:
    """对称涨跌幅规则的涨停价/跌停价；涨跌停价 = round_half_up(prev_close × (1 ± pct))。"""
    if prev_close is None or limit_pct is None:
        return None, None
    prev_f = safe_float(prev_close)
    if prev_f is None or prev_f <= 0:
        return None, None
    prev = round_price(_to_decimal(prev_f))
    pct = _to_decimal(limit_pct)
    up = round_price(prev * (Decimal("1") + pct / _HUNDRED))
    down = max(round_price(prev * (Decimal("1") - pct / _HUNDRED)), _CENT)
    return float(up), float(down)


def compute_limit_prices_for_spec(
    prev_close: float | Decimal | None, up_pct: float | None, down_pct: float | None
) -> tuple[float | None, float | None]:
    """按规则分别计算涨停价/跌停价（支持老规则首日非对称边界）。"""
    if prev_close is None:
        return None, None
    prev_f = safe_float(prev_close)
    if prev_f is None or prev_f <= 0:
        return None, None
    prev = round_price(_to_decimal(prev_f))
    up = None
    down = None
    if up_pct is not None:
        up = float(round_price(prev * (Decimal("1") + _to_decimal(up_pct) / _HUNDRED)))
    if down_pct is not None:
        down = float(max(round_price(prev * (Decimal("1") - _to_decimal(down_pct) / _HUNDRED)), _CENT))
    return up, down


def _prepare_calendar(calendar_dates: Sequence[str]) -> list[str] | None:
    """校验交易日历（ISO 日期、严格递增、无重复），返回规范化列表；无效返回 None。"""
    if not calendar_dates:
        return None
    try:
        from datetime import date as _date
        prev = None
        cleaned: list[str] = []
        for x in calendar_dates:
            s = str(x)[:10]
            _date.fromisoformat(s)
            if prev is not None and s <= prev:
                return None
            cleaned.append(s)
            prev = s
        return cleaned
    except Exception:  # noqa: BLE001
        return None


def _trading_day_number_prepared(
    trade_date: str, list_date: str | None, cleaned: Sequence[str] | None
) -> int | None:
    if not list_date or not cleaned or not trade_date:
        return None
    try:
        from datetime import date as _date
        list_s = str(list_date)[:10]
        trade_s = str(trade_date)[:10]
        _date.fromisoformat(list_s)
        _date.fromisoformat(trade_s)
    except Exception:  # noqa: BLE001
        return None
    if list_s < cleaned[0] or list_s > cleaned[-1]:
        return None
    if trade_s < cleaned[0] or trade_s > cleaned[-1]:
        return None
    list_idx = bisect.bisect_left(cleaned, list_s)
    day_idx = bisect.bisect_left(cleaned, trade_s)
    if list_idx >= len(cleaned) or day_idx >= len(cleaned):
        return None
    if cleaned[list_idx] != list_s or cleaned[day_idx] != trade_s:
        return None
    if day_idx < list_idx:
        return None
    return day_idx - list_idx + 1


def trading_day_number_since_listing(
    trade_date: str, list_date: str | None, calendar_dates: Sequence[str]
) -> int | None:
    """trade_date 是上市以来第几个交易日（上市首日=1）。

    严格要求交易日历覆盖 list_date 且 trade_date 本身是交易日、日期严格递增无重复；
    日历只覆盖回测窗口（不含 list_date）时返回 None，绝不把窗口首日当作上市首日。
    """
    return _trading_day_number_prepared(trade_date, list_date, _prepare_calendar(calendar_dates))


def _market_supported(
    code: str | None, board: str | None, exchange: str | None
) -> tuple[bool, str | None]:
    """仅支持沪深主板（SH/SZ 主板，60/00 开头）；其余市场/板块明确返回不支持。"""
    if code is not None:
        code_s = str(code).strip()
        if not code_s:
            return False, "缺少股票代码"
        if not is_main_board_code(code_s):
            return False, f"非沪深主板代码：{code_s}"
        # 代码前缀与显式板块/交易所冲突时也拒绝
        if exchange is not None:
            ex = str(exchange).strip().upper()
            expect = "SH" if code_s.startswith("60") else "SZ"
            if ex not in ("SH", "SZ") or ex != expect:
                return False, f"代码与交易所不匹配：{code_s}/{exchange}"
        if board is not None:
            bd = str(board).strip()
            if bd and bd != BOARD_MAIN:
                return False, f"非主板板块：{bd}"
        return True, None
    if board is not None and str(board).strip() not in ("", BOARD_MAIN):
        return False, f"非主板板块：{board}"
    if exchange is not None and str(exchange).strip().upper() not in ("SH", "SZ"):
        return False, f"不支持的交易所：{exchange}"
    return True, None


def _unknown_spec(rule: str, reference_type: str = "unknown") -> dict[str, Any]:
    return {
        "rule": rule, "up_pct": None, "down_pct": None,
        "supported": False, "reference_type": reference_type,
        "state": LIMIT_STATUS_UNSUPPORTED if rule == RULE_UNSUPPORTED_BOARD else LIMIT_STATUS_UNKNOWN,
        "reason": rule,
    }


def resolve_limit_rule_spec(
    trade_date: str,
    list_date: str | None,
    is_st: Any,
    trading_day_number: int | None,
    *,
    board: str | None = None,
    exchange: str | None = None,
    code: str | None = None,
) -> dict[str, Any]:
    """返回完整规则对象：rule / up_pct / down_pct / supported / reference_type / state。"""
    # 1) 交易日格式
    try:
        from datetime import date as _date
        td = _date.fromisoformat(str(trade_date)[:10])
    except Exception:  # noqa: BLE001
        return _unknown_spec(RULE_INVALID_TRADE_DATE)
    # 2) 市场与板块范围
    ok, reason = _market_supported(code, board, exchange)
    if not ok:
        spec = _unknown_spec(RULE_UNSUPPORTED_BOARD)
        spec["reason"] = reason or RULE_UNSUPPORTED_BOARD
        return spec
    # 3) 当日 ST 状态（必须显式已知，不用当前快照猜历史）
    st_state = parse_optional_bool(is_st)
    if st_state is None:
        return _unknown_spec(RULE_UNKNOWN_ST)
    if st_state == 1:
        return {"rule": RULE_ST_5, "up_pct": 5.0, "down_pct": 5.0, "supported": True,
                "reference_type": "prev_close", "state": LIMIT_STATUS_LIMIT, "reason": None}
    # 4) 上市日期与上市阶段
    if not list_date:
        return _unknown_spec(RULE_UNKNOWN_LIST_DATE)
    try:
        from datetime import date as _date
        ld = _date.fromisoformat(str(list_date)[:10])
    except Exception:  # noqa: BLE001
        return _unknown_spec(RULE_UNKNOWN_LIST_DATE)
    if td < ld:
        return _unknown_spec(RULE_NOT_LISTED)
    day_number = trading_day_number
    if day_number is None and td == ld:
        day_number = 1
    seasoned = False
    if day_number is None:
        # 日历未覆盖上市起算点：若已上市足够久（>=20 个自然日，必然超过 5 个交易日），
        # 可确认已过 IPO 特殊阶段；否则标记未知，不猜测。
        if (td - ld).days >= 20:
            seasoned = True
        else:
            return _unknown_spec(RULE_UNKNOWN_IPO_PHASE)
    elif not isinstance(day_number, int) or day_number < 1:
        return _unknown_spec(RULE_UNKNOWN_IPO_PHASE)
    # 5) 按上市批次与上市阶段选规则（交易日 td 已参与校验）
    if str(list_date)[:10] >= REGISTRATION_REFORM_DATE:
        if day_number is not None and day_number <= 5:
            return {"rule": RULE_IPO_NO_LIMIT, "up_pct": None, "down_pct": None, "supported": True,
                    "reference_type": "none", "state": LIMIT_STATUS_NOT_APPLICABLE, "reason": None}
        return {"rule": RULE_MAIN_10, "up_pct": 10.0, "down_pct": 10.0, "supported": True,
                "reference_type": "prev_close", "state": LIMIT_STATUS_LIMIT, "reason": None}
    # 旧制（注册制改革前上市）：首日非对称 44% / 36%
    if day_number == 1:
        return {"rule": RULE_IPO_FIRST_DAY_44, "up_pct": 44.0, "down_pct": OLD_FIRST_DAY_DOWN_PCT,
                "supported": True, "reference_type": "issue_price", "state": LIMIT_STATUS_LIMIT,
                "reason": None}
    if day_number is None and seasoned:
        return {"rule": RULE_MAIN_10, "up_pct": 10.0, "down_pct": 10.0, "supported": True,
                "reference_type": "prev_close", "state": LIMIT_STATUS_LIMIT, "reason": None}
    return {"rule": RULE_MAIN_10, "up_pct": 10.0, "down_pct": 10.0, "supported": True,
            "reference_type": "prev_close", "state": LIMIT_STATUS_LIMIT, "reason": None}


def resolve_limit_rule(
    trade_date: str, list_date: str | None, is_st: bool, trading_day_number: int | None,
    *, board: str | None = None, exchange: str | None = None, code: str | None = None,
) -> tuple[float | None, str]:
    """兼容旧接口：返回 (涨跌幅百分比, 规则标识)。非对称/无限制时返回 None（详见 spec）。"""
    spec = resolve_limit_rule_spec(trade_date, list_date, is_st, trading_day_number,
                                   board=board, exchange=exchange, code=code)
    if not spec["supported"]:
        return None, spec["rule"]
    if spec["up_pct"] is None and spec["down_pct"] is None:
        return None, spec["rule"]
    if spec["up_pct"] == spec["down_pct"]:
        return spec["up_pct"], spec["rule"]
    return None, spec["rule"]


def _close_relation(close_q: Decimal | None, boundary_q: Decimal | None, upper: bool) -> tuple[int | None, bool]:
    """返回 (是否触及边界 0/1/None, 是否越界冲突)。"""
    if close_q is None or boundary_q is None:
        return None, False
    if close_q == boundary_q:
        return 1, False
    if (upper and close_q > boundary_q) or ((not upper) and close_q < boundary_q):
        return None, True
    return 0, False


def compute_limit_info_for_stock(
    stock: Mapping[str, Any],
    raw_rows: Sequence[Mapping[str, Any]],
    calendar_dates: Sequence[str],
    computed_at: str,
    official_limit: Mapping[str, Any] | None = None,
    is_st_by_day: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """为单只股票窗口内的不复权行情逐日生成 stock_limit_info 记录（含来源与状态）。"""
    stock_code = stock["stock_code"]
    list_date = stock.get("list_date")
    board = stock.get("board")
    exchange = stock.get("exchange")
    stock_snapshot_date = stock.get("snapshot_date")
    stock_is_st_raw = stock.get("is_st")
    off = dict(official_limit or {})
    off_day = off.get("trade_date")
    out: list[dict[str, Any]] = []
    cleaned_calendar = _prepare_calendar(calendar_dates)

    def _day_st_raw(day: str, raw: Mapping[str, Any]) -> Any:
        if "is_st" in raw and raw.get("is_st") is not None:
            return raw.get("is_st")
        if is_st_by_day is not None and day in is_st_by_day:
            val = is_st_by_day.get(day)
            if isinstance(val, Mapping):
                return val.get("is_st")
            return val
        # 当前快照仅在其快照日期 == 当日时可用于当日，历史日不得冒充
        if stock_snapshot_date and str(stock_snapshot_date)[:10] == day:
            return stock_is_st_raw
        return None

    for raw in sorted(raw_rows, key=lambda r: r["trade_date"]):
        day = str(raw["trade_date"])[:10]
        day_st_raw = _day_st_raw(day, raw)
        day_st = parse_optional_bool(day_st_raw)
        day_number = _trading_day_number_prepared(day, list_date, cleaned_calendar)
        spec = resolve_limit_rule_spec(day, list_date, day_st, day_number,
                                       board=board, exchange=exchange, code=stock_code)

        # ---------- 1) 官方单日覆盖（仅当日） ----------
        off_prev_q = off_up_q = off_down_q = None
        if off_day and day == str(off_day)[:10]:
            off_prev_q = _round_cent(_parse_decimal_price(off.get("prev_close")))
            off_up_q = _round_cent(_parse_decimal_price(off.get("limit_up_price")))
            off_down_q = _round_cent(_parse_decimal_price(off.get("limit_down_price")))

        # ---------- 2) 先确定最终参考价 ----------
        raw_prev_q = _round_cent(_parse_decimal_price(raw.get("prev_close")))
        raw_prev_src = raw.get("prev_close_source")
        prev_trusted = False
        if off_prev_q is not None:
            prev_ref = off_prev_q
            prev_source = "official_limit_pool"
            prev_trusted = True
        elif raw_prev_q is not None and raw_prev_src in VERIFIED_PREV_CLOSE_SOURCES:
            prev_ref = raw_prev_q
            prev_source = str(raw_prev_src)
            prev_trusted = True
        else:
            prev_ref = raw_prev_q
            prev_source = str(raw_prev_src) if raw_prev_src else "missing"
            prev_trusted = False

        # ---------- 3) 再按规则/官方明确价格分侧确定涨停价、跌停价 ----------
        up_source = None
        down_source = None
        up_q: Decimal | None = None
        down_q: Decimal | None = None
        if off_up_q is not None:
            up_q, up_source = off_up_q, "official_limit_pool"
        if off_down_q is not None:
            down_q, down_source = off_down_q, "official_limit_pool"
        can_derive = bool(spec["supported"] and prev_ref is not None and prev_trusted)
        if up_q is None and can_derive and spec["up_pct"] is not None:
            up_q = round_price(prev_ref * (Decimal("1") + _to_decimal(spec["up_pct"]) / _HUNDRED))
            up_source = f"rule:{prev_source}"
        if down_q is None and can_derive and spec["down_pct"] is not None:
            down_q = max(round_price(prev_ref * (Decimal("1") - _to_decimal(spec["down_pct"]) / _HUNDRED)), _CENT)
            down_source = f"rule:{prev_source}"

        # ---------- 4) 价格比较（0.01 元精度；越界单独标冲突） ----------
        raw_close_f = safe_float(raw.get("close"))
        close_q = _round_cent(_parse_decimal_price(raw_close_f))
        computed_up: int | None = None
        is_limit_down: int | None = None
        price_conflict = 0
        if close_q is not None and up_q is not None:
            rel_up, conflict_up = _close_relation(close_q, up_q, upper=True)
            computed_up = rel_up
            if conflict_up:
                price_conflict = 1
        if close_q is not None and down_q is not None:
            rel_down, conflict_down = _close_relation(close_q, down_q, upper=False)
            is_limit_down = rel_down
            if conflict_down:
                price_conflict = 1
        if price_conflict:
            computed_up = None
            is_limit_down = None

        # ---------- 5) 状态判定 ----------
        if price_conflict:
            limit_status = LIMIT_STATUS_PRICE_CONFLICT
        elif spec["state"] == LIMIT_STATUS_NOT_APPLICABLE and up_q is None and off_up_q is None:
            limit_status = LIMIT_STATUS_NOT_APPLICABLE
        elif computed_up is not None:
            limit_status = LIMIT_STATUS_LIMIT if computed_up == 1 else LIMIT_STATUS_NOT_LIMIT
        elif not spec["supported"] and spec.get("state") == LIMIT_STATUS_UNSUPPORTED:
            limit_status = LIMIT_STATUS_UNSUPPORTED
        else:
            limit_status = LIMIT_STATUS_UNKNOWN

        # 规则来源/未知原因：规则本身不可用或参考价不可信时用更明确的 unknown 标识
        rule_id = spec["rule"]
        rule_reason = spec.get("reason")
        if spec["supported"] and spec["up_pct"] is not None and not prev_trusted and up_q is None and down_q is None:
            rule_id = RULE_REFERENCE_UNVERIFIED

        is_limit_up_source = up_source or ("rule:" + prev_source if up_q is not None else None)
        hit_source = "close_at_limit_rule" if computed_up is not None and not price_conflict else (
            "price_conflict" if price_conflict else None)
        out.append({
            "stock_code": stock_code,
            "trade_date": day,
            "prev_close": round(float(prev_ref), 4) if prev_ref is not None else None,
            "prev_close_source": prev_source,
            "limit_up_price": _price_float(up_q),
            "limit_down_price": _price_float(down_q),
            "limit_up_source": up_source,
            "limit_down_source": down_source,
            "limit_pct": spec["up_pct"] if spec["supported"] else None,
            "limit_rule": rule_id,
            "rule_reason": rule_reason,
            "limit_status": limit_status,
            "price_conflict": price_conflict,
            "computed_is_limit_up": computed_up,
            "closed_at_limit": computed_up,
            "sealed_limit_up": None,
            "hit_limit_up": computed_up,
            "hit_limit_up_source": hit_source,
            "is_limit_up": computed_up,
            "is_limit_down": is_limit_down,
            "is_limit_up_source": is_limit_up_source,
            "pool_verified": 0,
            "close": round(float(raw_close_f), 4) if raw_close_f is not None else None,
            "pct_change_pct": raw.get("pct_change_pct"),
            "source": SOURCE_LIMIT,
            "computed_at": computed_at,
        })
    return out


def _row_key(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row.get("stock_code") or ""), str(row.get("trade_date") or "")


def validate_limit_rows(
    raw_rows: Sequence[Mapping[str, Any]], limit_rows: Sequence[Mapping[str, Any]]
) -> list[str]:
    """校验涨停信息自洽性：价格口径始终校验（含股池已校验行）、重复键、三口径与股池状态。"""
    issues: list[str] = []

    def _index(rows: Sequence[Mapping[str, Any]], label: str, flag_duplicates: bool) -> dict[tuple[str, str], Mapping[str, Any]]:
        idx: dict[tuple[str, str], Mapping[str, Any]] = {}
        seen: set[tuple[str, str]] = set()
        for r in rows:
            k = _row_key(r)
            if flag_duplicates and k in seen:
                issues.append(f"{label}存在重复键：{k[0] or '-'}/{k[1]}")
                continue
            seen.add(k)
            idx.setdefault(k, r)
        return idx

    raw_map = _index(raw_rows, "行情", False)
    limit_map = _index(limit_rows, "涨停信息", True)
    missing = sorted(set(raw_map) - set(limit_map))
    extra = sorted(set(limit_map) - set(raw_map))
    if missing:
        issues.append(f"缺少涨停信息日期：{[k[1] for k in missing[:5]]}")
    if extra:
        issues.append(f"多余涨停信息日期：{[k[1] for k in extra[:5]]}")
    for key, lim in limit_map.items():
        raw = raw_map.get(key)
        if not raw:
            continue
        day = key[1]
        close_f = safe_float(raw.get("close"))
        close_q = _round_cent(_parse_decimal_price(close_f))
        up_q = _round_cent(_parse_decimal_price(lim.get("limit_up_price")))
        computed = lim.get("computed_is_limit_up")
        final = lim.get("is_limit_up")
        verified = parse_optional_bool(lim.get("pool_verified")) == 1
        conflict = parse_optional_bool(lim.get("price_conflict")) == 1

        # 1) 价格口径始终校验（即使股池已校验也不跳过）
        if close_q is not None and up_q is not None:
            if close_q > up_q:
                if not conflict:
                    issues.append(f"{day} 价格冲突：收盘价 {float(close_q):.2f} 高于涨停价 {float(up_q):.2f}")
                if computed is not None and not conflict:
                    issues.append(f"{day} 价格冲突行 computed_is_limit_up 应为空")
            elif not conflict:
                expected = int(close_q == up_q)
                if computed is not None and computed != expected:
                    issues.append(f"{day} computed_is_limit_up 与收盘价/涨停价不一致")
                if computed is None and expected == 1:
                    pending_prev = raw.get("prev_close_source") in ("ex_rights_pending", "prev_close_pending")
                    if not (verified and pending_prev):
                        issues.append(f"{day} 触及涨停但 computed_is_limit_up 为空")
        # 2) 三口径一致性
        if "closed_at_limit" in lim and computed is not None and lim.get("closed_at_limit") != computed:
            issues.append(f"{day} closed_at_limit 与 computed_is_limit_up 不一致")
        if "hit_limit_up" in lim and lim.get("hit_limit_up") != lim.get("closed_at_limit"):
            issues.append(f"{day} hit_limit_up 应等于 closed_at_limit（收盘涨停口径）")
        # 3) 股池口径（未校验 / 完整未入池 / 完整入池）
        if "sealed_limit_up" in lim:
            sealed = lim.get("sealed_limit_up")
            if verified:
                if final not in (0, 1):
                    issues.append(f"{day} 涨停池已校验但 is_limit_up 非 0/1")
                if sealed != final:
                    issues.append(f"{day} sealed_limit_up 应等于官方股池最终状态")
            else:
                if sealed is not None:
                    issues.append(f"{day} 未校验日期 sealed_limit_up 应为空")
                # 未校验日兼容字段 is_limit_up 应等于规则口径
                if computed is not None and final != computed:
                    issues.append(f"{day} 未校验行 is_limit_up 应等于 computed_is_limit_up")
    return issues
