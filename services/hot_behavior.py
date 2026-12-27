# -*- coding: utf-8 -*-
"""A股游资行为与趋势拐点选股模型（研究方案 V1.0 落地实现）。

与旧版单模型不同，本模块严格区分两套独立评分：
- 模型A 上涨启动评分（100分）：价格结构25 + 成交量/额20 + 游资席位20 + 题材板块20 + 市场情绪15；
- 模型B 顶部转折风险评分（100分）：价格结构破坏25 + 高位成交量异常20 + 席位卖出25 + 板块走弱15 + 情绪退潮15；
- 另输出游资参与评分（0-100，未知时标记未知并在总模型中按中性基准处理）。

数据存储：独立 SQLite `data/hot_behavior_model.db`（不改主库 schema），包含
`lhb_records / lhb_seat_trades / seat_profiles / seat_performance / stock_sector /
hot_money_signals / model_runs / model_meta` 等表。

关键研究原则：
- 启动与顶部使用两套独立指标与权重，不共用同一套买卖判断；
- 龙虎榜/席位只使用信号日收盘后已披露信息，不使用未来数据；
- 席位信息缺失标记为“未知”，按 40% 中性基准计分并降低置信度，不直接记 0 分；
- 模型只输出“观察信号”，不构成买入指令；实际执行需次日确认与风险控制。
"""
from __future__ import annotations

import bisect
import json
import math
import os
import re
import sqlite3
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from pathlib import Path
from statistics import median, pstdev
from typing import Any, Iterable, Mapping, Sequence

import requests

from services.factor_review import attach_forward_metrics as _attach_forward_metrics, review_bottom
from utils import now_iso, safe_float

MODEL_NAME = "A股游资行为与趋势拐点选股模型"
MODEL_VERSION = "hot-behavior-v1.0"
DB_NAME = "hot_behavior_model.db"

# 研究方案权重（总分100）
LAUNCH_WEIGHTS = {"price_structure": 25, "volume": 20, "seats": 20, "sector": 20, "sentiment": 15}
RISK_WEIGHTS = {"price_break": 25, "volume_risk": 20, "seat_sell": 25, "sector_weak": 15, "sentiment_risk": 15}

# 底部整理因子体系（按研究方案：6组因子 / 17个细分因子 / 总分100）
BOTTOM_VERSION = "bottom-v2"
BOTTOM_DIMENSIONS = [
    {"key": "price_position", "name": "价格位置因子", "weight": 15,
     "desc": "120日价格区间位置（相对低位）+ 近20日涨跌幅（-8%~+8%）"},
    {"key": "range_consolidation", "name": "横盘整理因子", "weight": 20,
     "desc": "20日价格振幅、收盘价偏离MA20程度、20日趋势斜率（接近零或略微向上）"},
    {"key": "volume_shrink", "name": "成交量收缩因子", "weight": 20,
     "desc": "5日/20日量比（0.60~0.85）、成交量变异系数、换手率变化（渐降且流动性充足）"},
    {"key": "volatility_convergence", "name": "波动率收敛因子", "weight": 15,
     "desc": "ATR20/ATR60 收敛、收益率标准差20日/60日收敛"},
    {"key": "low_attention", "name": "市场关注度因子", "weight": 10,
     "desc": "换手率历史分位、异常放量次数、涨停/龙虎榜/异常波动频次"},
    {"key": "selling_pressure_decay", "name": "抛压衰减因子", "weight": 20,
     "desc": "下跌日/上涨日成交量比、近期创新低次数、低点抬高、收盘位置强度"},
]
BOTTOM_WEIGHTS = {"price_position": 15, "range_consolidation": 20, "volume_shrink": 20,
                  "volatility_convergence": 15, "low_attention": 10, "selling_pressure_decay": 20}
BOTTOM_FACTORS = [
    {"code": "A", "name": "120日价格区间位置", "weight": 10, "desc": "处于区间底部35%以内得高分（分段：≤0.15/0.25/0.35）"},
    {"code": "B", "name": "20日涨跌幅", "weight": 5, "desc": "处于 -8%~+8%，越接近0越稳"},
    {"code": "C", "name": "20日价格振幅", "weight": 10, "desc": " (HHV20-LLV20)/MA20；≤8%窄幅、≤12%稳定得高分"},
    {"code": "D", "name": "收盘价偏离MA20", "weight": 5, "desc": "|C/MA20-1|；≤3%较好、>8%不符合"},
    {"code": "E", "name": "20日趋势斜率", "weight": 5, "desc": "20日收盘价线性回归斜率/MA20；接近零或略微向上，过负排除下跌中继"},
    {"code": "F", "name": "5日/20日成交量比", "weight": 10, "desc": "MA(V,5)/MA(V,20)；0.60~0.85温和缩量得高分，过低扣分避免失去流动性"},
    {"code": "G", "name": "成交量变异系数", "weight": 5, "desc": "STD(V,20)/MA(V,20)；越低越稳定"},
    {"code": "H", "name": "换手率变化", "weight": 5, "desc": "MA(Turnover,5)/MA(Turnover,20)；近期下降且绝对流动性充足"},
    {"code": "I", "name": "ATR收敛", "weight": 10, "desc": "ATR(20)/ATR(60)；≤0.75明显收敛"},
    {"code": "J", "name": "收益率波动收敛", "weight": 5, "desc": "STD(R,20)/STD(R,60)；20日波动低于60日"},
    {"code": "K", "name": "换手率历史分位数", "weight": 5, "desc": "当前20日均换手在自身120日换手率分布中的分位；低分位关注度较低"},
    {"code": "L", "name": "异常放量次数", "weight": 3, "desc": "过去20日 V > 1.5×前20日均量的天数；越少越好"},
    {"code": "M", "name": "涨停及龙虎榜频次", "weight": 2, "desc": "近20日涨停、绝对涨跌幅≥7%与龙虎榜按日期去重，榜单覆盖不足时不给低关注加分"},
    {"code": "N", "name": "下跌日/上涨日成交量比", "weight": 8, "desc": "4分看20日跌涨量比，4分比较相邻两段10日的下跌量占比，下降得分更高"},
    {"code": "O", "name": "近期创新低次数", "weight": 5, "desc": "过去20日收盘跌破此前20日低点次数；越少下跌趋势越弱"},
    {"code": "P", "name": "低点抬高程度", "weight": 4, "desc": "LLV(L,10)/LLV(L,20)-1；近期低点高于过去20日低点"},
    {"code": "Q", "name": "收盘位置强度", "weight": 3, "desc": "近10日收盘位于日内区间上部次数/均值；下影收回、卖压减弱"},
]
BOTTOM_GRADES = [
    {"min": 85, "key": "quality", "label": "优质底部整理候选", "action": "优先进入底部整理观察池，持续跟踪，等待独立启动确认模块信号"},
    {"min": 75, "key": "observe", "label": "底部整理观察", "action": "保持观察，关注量能收缩、抛压衰减与结构改善是否延续"},
    {"min": 65, "key": "potential", "label": "潜在整理候选", "action": "保留跟踪，不急于产生买入信号"},
    {"min": 0, "key": "ignore", "label": "暂不关注", "action": "不进入重点候选池"},
]
BOTTOM_CRITERIA = [
    "股票池：沪深主板 60/00，剔除 ST/*ST/退市整理，正常交易，至少120个交易日历史（用于120日区间/ATR60/波动率收敛）",
    "初筛：120日价格区间位置 ≤0.35；20日涨跌幅 -8%~+8%；20日价格振幅 ≤18%；5日/20日成交量比 ≤0.90；ATR20/ATR60 ≤0.90；下跌日/上涨日成交量比 ≤1.00",
    "流动性下限：20日平均成交额 ≥2,000万元（避免极低流动性股票被误判为优质底部）",
    "近期创新低：最近10日创新低次数 ≤1（不能持续创新低）",
    "排除下跌中继：① 20日均线近10日明显下降（≤-1%）且近5日收盘始终位于MA20下方；② 近20日出现放量跌破前期低点（收盘破20日低点且量>1.5×20日均量）；③ 下跌日/上涨日成交量比>1.0",
    "初筛后按17因子100分模型排序；每日按评分取前30只收集，≥65分进入候选池",
]
BOTTOM_NOTES = [
    "目标不是找跌得最多的股票，而是找经过一段时间调整后：股价不再持续下跌、卖压逐渐减弱、波动收窄、成交趋于平静、同时尚未被市场广泛关注的股票。",
    "关键区分：真正底部整理 = 价格稳定、抛压减弱；下跌中继 = 价格暂时横盘但趋势仍向下（均线持续向下/放量破位/下跌放量）；启动前整理 = 价格稳定、波动收敛，随后出现放量突破。",
    "底部整理是选股/观察阶段，不是买入阶段；低位不等于便宜，不因股价绝对值低就买入。",
    "各因子采用分段评分而非简单越低越好：成交量比0.1并不优于0.7，可能只是失去流动性；低换手也需满足最低成交额。",
    "所有指标、权重与阈值为第一版研究假设，需按市值/行业/历史波动继续回测校准；不构成投资建议或收益承诺。",
]
BOTTOM_STARTUP_CRITERIA = [
    "前一交易日整理评分≥65分，今天独立确认。① 收盘价突破过去20日整理区间上沿；② 当日成交量达到20日均量的1.3~1.8倍；③ 收盘位于当日价格区间上部（≥70%）；④ 剔除自身后板块平均涨幅为正；⑤ MA5高于昨天；⑥ 不存在明显高位转弱信号（无长上影、收盘不弱、在MA20上方）。",
    "底部整理评分负责寻找潜在标的与持续观察；启动确认信号出现后仍需次日检查价格、成交、板块与风险条件，再决定是否执行。",
    "若跌破整理区间下沿或放量破位，应取消原有底部整理信号并重新评估风险。",
]

LAUNCH_DIMENSIONS = [
    {"key": "price_structure", "name": "价格结构", "weight": 25,
     "desc": "底部整理、均线走平转强、平台突破、突破有效性"},
    {"key": "volume", "name": "成交量与成交额", "weight": 20,
     "desc": "相对成交量VR(对20日均量)、成交额变化、突破放量、回踩缩量"},
    {"key": "seats", "name": "游资席位参与", "weight": 20,
     "desc": "历史活跃席位、共同参与、买入金额与净买结构（缺失标记未知）"},
    {"key": "sector", "name": "题材与板块强度", "weight": 20,
     "desc": "行业板块涨幅排名、板块涨停数量、上涨广度与5日强度"},
    {"key": "sentiment", "name": "市场情绪", "weight": 15,
     "desc": "涨停数量、炸板率、连板高度、市场成交额与风险偏好"},
]
RISK_DIMENSIONS = [
    {"key": "price_break", "name": "价格结构破坏", "weight": 25,
     "desc": "高位滞涨、反复冲高失败、跌破均线或平台、低点下移"},
    {"key": "volume_risk", "name": "高位成交量异常", "weight": 20,
     "desc": "放量滞涨、长上影、高位放量下跌、反弹缩量、破位放量"},
    {"key": "seat_sell", "name": "游资席位卖出行为", "weight": 25,
     "desc": "活跃席位转卖、多席位卖出、净卖出金额（缺失标记未知）"},
    {"key": "sector_weak", "name": "题材与板块走弱", "weight": 15,
     "desc": "板块核心转弱、跟风退潮、板块强度排名靠后"},
    {"key": "sentiment_risk", "name": "市场情绪退潮", "weight": 15,
     "desc": "炸板率上升、涨停减少、连板高度下降、成交额萎缩"},
]

LAUNCH_LEVELS = [
    {"min": 85, "label": "强启动候选", "action": "优先进入观察名单，等待买入条件确认"},
    {"min": 75, "label": "启动观察", "action": "持续观察量价与板块表现"},
    {"min": 60, "label": "潜在转强", "action": "保留跟踪，不急于产生买入信号"},
    {"min": 0, "label": "暂不关注", "action": "不进入重点候选池"},
]
RISK_LEVELS = [
    {"min": 80, "label": "高风险转折", "action": "重点检查持仓风险，避免输出常规买入信号"},
    {"min": 65, "label": "顶部风险增加", "action": "提高警惕，观察是否出现趋势破坏"},
    {"min": 45, "label": "进入分歧观察", "action": "跟踪量价、席位和板块变化"},
    {"min": 0, "label": "暂无明显顶部信号", "action": "不代表没有风险，继续监测"},
]
LIFECYCLE_STAGES = ["底部整理", "上涨启动", "趋势加速", "高位分歧", "顶部转弱"]

SIGNAL_RULES = [
    "启动评分高、顶部风险低（启动≥75 且 风险<45）：列为上涨启动观察对象，仍需等待次日买入条件确认。",
    "启动评分高、顶部风险也高（启动≥75 且 风险≥65）：标记为高风险冲突，不输出普通买入信号。",
    "顶部风险达到80分：即使启动评分很高，也优先触发高风险转折风险提示。",
    "席位数据缺失：展示“未知”状态与置信度，按中性基准计分，不伪造席位参与结论。",
    "选股信号不等于买入指令：收盘后筛选，次日结合竞价、开盘量价、板块联动与风险条件确认。",
]

METHOD_NOTES = [
    "模型A与模型B使用两套独立指标与权重：启动模型寻找底部转强与放量突破，顶部模型寻找上涨能力下降、量价恶化、席位兑现与趋势破坏。",
    "龙虎榜只覆盖符合披露条件的部分席位，不代表全部资金流向；营业部名称不等同于任何自然人身份。",
    "题材与板块强度以行业分类分组计算（申万/证监会行业口径），板块内涨幅、涨停数、上涨广度与5日强度综合评分。",
    "市场情绪基于全市场涨停数、炸板率、连板高度、成交额与涨跌广度，划分启动/修复/震荡/退潮阶段。",
    "所有指标、权重与阈值为初始研究假设；历史回测仅用于研究验证，不构成收益承诺或投资建议。",
]

SEAT_API_BASE = "https://datacenter-web.eastmoney.com/api/data/v1/get"
SEAT_BUY_REPORT = "RPT_BILLBOARD_DAILYDETAILSBUY"
SEAT_SELL_REPORT = "RPT_BILLBOARD_DAILYDETAILSSELL"
SEAT_COLUMNS = ("SECURITY_CODE,TRADE_DATE,OPERATEDEPT_CODE,OPERATEDEPT_NAME,EXPLANATION,"
                "BUY,SELL,NET,CLOSE_PRICE,CHANGE_RATE,OPERATEDEPT_CODE_OLD")
_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36"
_ST_RE = re.compile(r"ST|退", re.IGNORECASE)
_MAIN_RE = re.compile(r"^(60|00)\d{4}$")


# ------------------------------------------------------------------ paths / schema
def hot_behavior_db_path(settings: Any) -> Path:
    return Path(settings.data_dir) / DB_NAME


HOT_BEHAVIOR_SCHEMA = """
CREATE TABLE IF NOT EXISTS lhb_records (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    reason TEXT NOT NULL,
    reason_type TEXT NOT NULL DEFAULT 'other',
    detail_type TEXT,
    close REAL,
    indicator_value REAL,
    volume_wan REAL,
    amount_wan REAL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code, reason, detail_type)
);
CREATE INDEX IF NOT EXISTS idx_hb_lhb_code_date ON lhb_records(stock_code, trade_date);
CREATE INDEX IF NOT EXISTS idx_hb_lhb_date ON lhb_records(trade_date);
CREATE TABLE IF NOT EXISTS lhb_fetches (
    trade_date TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lhb_seat_trades (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    side TEXT NOT NULL,
    rank INTEGER NOT NULL DEFAULT 0,
    seat_code TEXT NOT NULL,
    seat_name TEXT NOT NULL,
    buy_amount_wan REAL NOT NULL DEFAULT 0,
    sell_amount_wan REAL NOT NULL DEFAULT 0,
    net_amount_wan REAL NOT NULL DEFAULT 0,
    reason TEXT,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code, side, seat_code)
);
CREATE INDEX IF NOT EXISTS idx_hb_seat_code_date ON lhb_seat_trades(seat_code, trade_date);
CREATE INDEX IF NOT EXISTS idx_hb_seat_stock_date ON lhb_seat_trades(stock_code, trade_date);
CREATE TABLE IF NOT EXISTS seat_fetches (
    trade_date TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    buy_rows INTEGER NOT NULL DEFAULT 0,
    sell_rows INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stock_sector (
    stock_code TEXT PRIMARY KEY,
    stock_name TEXT,
    sector_code TEXT,
    sector_name TEXT,
    source TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS seat_profiles (
    seat_code TEXT PRIMARY KEY,
    seat_name TEXT,
    normalized_name TEXT,
    category TEXT,
    credibility TEXT,
    appearances INTEGER NOT NULL DEFAULT 0,
    buy_appearances INTEGER NOT NULL DEFAULT 0,
    sell_appearances INTEGER NOT NULL DEFAULT 0,
    total_buy_wan REAL NOT NULL DEFAULT 0,
    total_sell_wan REAL NOT NULL DEFAULT 0,
    net_buy_wan REAL NOT NULL DEFAULT 0,
    first_seen TEXT,
    last_seen TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS seat_performance (
    seat_code TEXT NOT NULL,
    as_of_date TEXT NOT NULL,
    window_days INTEGER NOT NULL DEFAULT 5,
    appearances INTEGER NOT NULL DEFAULT 0,
    sample_count INTEGER NOT NULL DEFAULT 0,
    win_rate REAL,
    avg_return_5d REAL,
    payoff_ratio REAL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (seat_code, as_of_date, window_days)
);
CREATE TABLE IF NOT EXISTS model_runs (
    trade_date TEXT PRIMARY KEY,
    model_version TEXT NOT NULL,
    generated_at TEXT NOT NULL,
    market_stage TEXT,
    market_sentiment_score REAL,
    market_json TEXT,
    universe_count INTEGER NOT NULL DEFAULT 0,
    launch_count INTEGER NOT NULL DEFAULT 0,
    risk_count INTEGER NOT NULL DEFAULT 0,
    signal_count INTEGER NOT NULL DEFAULT 0,
    meta_json TEXT
);
CREATE TABLE IF NOT EXISTS hot_money_signals (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    close REAL,
    pct_change REAL,
    start_score REAL,
    top_risk_score REAL,
    hot_money_score REAL,
    signal TEXT,
    signal_label TEXT,
    stage TEXT,
    confidence REAL,
    seat_status TEXT,
    seat_known INTEGER NOT NULL DEFAULT 0,
    sector_code TEXT,
    sector_name TEXT,
    is_launch INTEGER NOT NULL DEFAULT 0,
    is_risk INTEGER NOT NULL DEFAULT 0,
    launch_json TEXT,
    risk_json TEXT,
    hm_json TEXT,
    reasons_json TEXT,
    metrics_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_hb_signal_date ON hot_money_signals(trade_date);
CREATE TABLE IF NOT EXISTS model_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bottom_runs (
    trade_date TEXT PRIMARY KEY,
    generated_at TEXT NOT NULL,
    universe_count INTEGER NOT NULL DEFAULT 0,
    qualified_count INTEGER NOT NULL DEFAULT 0,
    picked_count INTEGER NOT NULL DEFAULT 0,
    avg_score REAL,
    meta_json TEXT
);
CREATE TABLE IF NOT EXISTS bottom_candidates (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    close REAL,
    pct_change REAL,
    bottom_score REAL NOT NULL DEFAULT 0,
    grade TEXT,
    grade_label TEXT,
    buy_status TEXT,
    startup_confirm INTEGER NOT NULL DEFAULT 0,
    startup_reasons_json TEXT,
    sector_code TEXT,
    sector_name TEXT,
    dims_json TEXT,
    reasons_json TEXT,
    metrics_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_bottom_date ON bottom_candidates(trade_date);
CREATE TABLE IF NOT EXISTS bottom_kline (
    stock_code TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL,
    volume REAL, amount REAL, turnover_rate_pct REAL,
    source TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (stock_code, trade_date)
);
CREATE INDEX IF NOT EXISTS idx_bottom_kline_date ON bottom_kline(trade_date);
"""


def connect_hot_behavior(settings: Any) -> sqlite3.Connection:
    path = hot_behavior_db_path(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=60000")
    conn.executescript(HOT_BEHAVIOR_SCHEMA)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(bottom_candidates)").fetchall()}
        if "startup_confirm" not in cols:
            conn.execute("ALTER TABLE bottom_candidates ADD COLUMN startup_confirm INTEGER NOT NULL DEFAULT 0")
        if "startup_reasons_json" not in cols:
            conn.execute("ALTER TABLE bottom_candidates ADD COLUMN startup_reasons_json TEXT")
        conn.commit()
    except Exception:  # noqa: BLE001
        pass
    return conn


def _set_meta(conn: sqlite3.Connection, key: str, value: Any, ts: str | None = None) -> None:
    ts = ts or now_iso()
    conn.execute(
        "INSERT INTO model_meta(key, value, updated_at) VALUES (?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
        (key, value if isinstance(value, str) else json.dumps(value, ensure_ascii=False), ts))


# ------------------------------------------------------------------ seat / sector collection
def _is_main_board(code: str) -> bool:
    return bool(_MAIN_RE.match(str(code or "")))


def _is_st_name(name: Any) -> bool:
    return bool(_ST_RE.search(str(name or "")))


def _normalize_seat_name(name: str) -> str:
    s = re.sub(r"\s+", "", str(name or ""))
    s = s.replace("（", "(").replace("）", ")")
    return s


def _classify_seat_name(name: str) -> tuple[str, str]:
    n = _normalize_seat_name(name)
    if "机构专用" in n:
        return "机构席位", "高"
    if "股通" in n or "沪股通" in n or "深股通" in n:
        return "互联互通席位", "高"
    if "证券" in n and "营业部" in n:
        return "营业部席位", "中"
    return "其他席位", "低"


def sync_lhb_from_hot_money(settings: Any) -> int:
    """将已有游资复盘库中的沪深主板非ST龙虎榜记录同步到新模型库（幂等）。"""
    hot_db = Path(settings.data_dir) / "hot_money" / "hot_money.db"
    if not hot_db.exists():
        return 0
    src = sqlite3.connect(str(hot_db), timeout=60.0)
    src.row_factory = sqlite3.Row
    dst = connect_hot_behavior(settings)
    n = 0
    try:
        rows = src.execute(
            "SELECT trade_date, stock_code, stock_name, reason, reason_type, detail_type, "
            "close, indicator_value, volume_wan, amount_wan, fetched_at FROM lhb_records").fetchall()
        with dst:
            dst.executemany(
                "INSERT OR REPLACE INTO lhb_records "
                "(trade_date, stock_code, stock_name, reason, reason_type, detail_type, close, "
                " indicator_value, volume_wan, amount_wan, fetched_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                [(r["trade_date"], r["stock_code"], r["stock_name"], r["reason"], r["reason_type"],
                  r["detail_type"], r["close"], r["indicator_value"], r["volume_wan"],
                  r["amount_wan"], r["fetched_at"]) for r in rows])
            n = len(rows)
            # 同步 fetch 记录
            for r in src.execute("SELECT trade_date, status, row_count, error, fetched_at FROM lhb_fetches").fetchall():
                dst.execute(
                    "INSERT OR REPLACE INTO lhb_fetches(trade_date, status, row_count, error, fetched_at) "
                    "VALUES (?,?,?,?,?)",
                    (r["trade_date"], r["status"], r["row_count"], r["error"], r["fetched_at"]))
    finally:
        src.close()
        dst.close()
    return n


def fetch_and_save_lhb_date(settings: Any, trade_date: str, retries: int = 2) -> int:
    """抓取指定交易日龙虎榜股票列表（交易所披露数据，新浪财经详情页），仅保存沪深主板非ST。"""
    from services.hot_money import fetch_lhb_date, is_hs_main_board, is_st_or_delisting_name
    rows = fetch_lhb_date(trade_date, retries=retries, timeout=25.0)
    ts = now_iso()
    kept = []
    for r in rows:
        code = str(r.get("stock_code") or "")
        name = r.get("stock_name") or ""
        if not is_hs_main_board(code) or is_st_or_delisting_name(name):
            continue
        kept.append((trade_date, code, name, r.get("reason") or "", r.get("reason_type") or "other",
                     r.get("detail_type") or "", r.get("close"), r.get("indicator_value"),
                     r.get("volume_wan"), r.get("amount_wan"), r.get("fetched_at") or ts))
    conn = connect_hot_behavior(settings)
    try:
        with conn:
            conn.execute("DELETE FROM lhb_records WHERE trade_date=?", (trade_date,))
            if kept:
                conn.executemany(
                    "INSERT OR REPLACE INTO lhb_records "
                    "(trade_date, stock_code, stock_name, reason, reason_type, detail_type, close, "
                    " indicator_value, volume_wan, amount_wan, fetched_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    kept)
            conn.execute(
                "INSERT INTO lhb_fetches(trade_date, status, row_count, error, fetched_at) "
                "VALUES (?, 'ok', ?, NULL, ?) ON CONFLICT(trade_date) DO UPDATE SET "
                "status='ok', row_count=excluded.row_count, error=NULL, fetched_at=excluded.fetched_at",
                (trade_date, len(kept), ts))
    finally:
        conn.close()
    return len(kept)


def _em_seat_report(trade_date: str, report_name: str, timeout: float = 20.0, retries: int = 1) -> list[dict[str, Any]]:
    """抓取东方财富龙虎榜营业部买卖明细（单日单报告，pageSize=500 一次取完）。"""
    params = {
        "reportName": report_name, "columns": SEAT_COLUMNS, "pageSize": 500, "pageNumber": 1,
        "filter": f"(TRADE_DATE='{trade_date}')",
    }
    headers = {"User-Agent": _UA, "Referer": "https://data.eastmoney.com/"}
    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            resp = requests.get(SEAT_API_BASE, params=params, headers=headers, timeout=timeout)
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}")
            j = resp.json()
            res = j.get("result") or {}
            data = list(res.get("data") or [])
            pages = int(res.get("pages") or 1)
            for page in range(2, min(pages, 5) + 1):
                p2 = dict(params, pageNumber=page)
                j2 = requests.get(SEAT_API_BASE, params=p2, headers=headers, timeout=timeout).json()
                data.extend((j2.get("result") or {}).get("data") or [])
            return data
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(1.0)
    if last_exc:
        raise last_exc
    return []


def fetch_and_save_seat_date(settings: Any, trade_date: str, timeout: float = 20.0,
                             retries: int = 1) -> dict[str, Any]:
    """抓取某交易日龙虎榜营业部买卖席位并入库；返回统计。"""
    ts = now_iso()
    errors: list[str] = []
    buy_rows: list[dict[str, Any]] = []
    sell_rows: list[dict[str, Any]] = []
    for report, target in ((SEAT_BUY_REPORT, "buy"), (SEAT_SELL_REPORT, "sell")):
        try:
            rows = _em_seat_report(trade_date, report, timeout=timeout, retries=retries)
            if target == "buy":
                buy_rows = rows
            else:
                sell_rows = rows
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{target}:{type(exc).__name__}: {exc}")
    if errors and not buy_rows and not sell_rows:
        conn = connect_hot_behavior(settings)
        try:
            with conn:
                conn.execute(
                    "INSERT INTO seat_fetches(trade_date, status, buy_rows, sell_rows, error, fetched_at) "
                    "VALUES (?, 'failed', 0, 0, ?, ?) ON CONFLICT(trade_date) DO UPDATE SET "
                    "status='failed', error=excluded.error, fetched_at=excluded.fetched_at",
                    (trade_date, "; ".join(errors)[:500], ts))
        finally:
            conn.close()
        return {"trade_date": trade_date, "status": "failed", "buy_rows": 0, "sell_rows": 0, "error": "; ".join(errors)}

    # 需要股票名称 / 主板非ST过滤
    conn = connect_hot_behavior(settings)
    names: dict[str, str] = {}
    main_codes: set[str] = set()
    try:
        for r in conn.execute("SELECT stock_code, stock_name FROM lhb_records WHERE trade_date=?", (trade_date,)):
            names[r["stock_code"]] = r["stock_name"] or ""
            if _is_main_board(r["stock_code"]) and not _is_st_name(r["stock_name"]):
                main_codes.add(r["stock_code"])
        if not names:
            # 若尚未同步龙虎榜股票名称，则放宽到全部沪深主板（名称后续补充）
            session_names = {}
            # 不作为致命错误
        agg: dict[tuple[str, str, str], dict[str, Any]] = {}
        for side, rows in (("buy", buy_rows), ("sell", sell_rows)):
            for r in rows:
                code = str(r.get("SECURITY_CODE") or "")
                if not _is_main_board(code):
                    continue
                if main_codes and code not in main_codes:
                    continue
                name = names.get(code, "")
                if _is_st_name(name):
                    continue
                seat_code = str(r.get("OPERATEDEPT_CODE_OLD") or r.get("OPERATEDEPT_CODE") or "").strip()
                seat_name = str(r.get("OPERATEDEPT_NAME") or "").strip()
                if not seat_name:
                    continue
                seat_code = seat_code or _normalize_seat_name(seat_name)
                buy = safe_float(r.get("BUY")) or 0.0
                sell = safe_float(r.get("SELL")) or 0.0
                net = safe_float(r.get("NET"))
                if net is None:
                    net = buy - sell
                key = (code, side, seat_code)
                cur = agg.get(key)
                # 同一席位在不同上榜原因下重复出现：保留金额较大的一条
                if cur is None or (buy if side == "buy" else sell) > (cur["buy_amount_wan"] if side == "buy" else cur["sell_amount_wan"]):
                    agg[key] = {
                        "trade_date": trade_date, "stock_code": code, "stock_name": name,
                        "side": side, "seat_code": seat_code, "seat_name": seat_name,
                        "buy_amount_wan": round(buy / 10000.0, 2),
                        "sell_amount_wan": round(sell / 10000.0, 2),
                        "net_amount_wan": round(net / 10000.0, 2),
                        "reason": str(r.get("EXPLANATION") or "")[:120],
                    }
        # 每只股票每侧按金额排序，保留前5席位（营业部买入/卖出金额排名）
        by_stock_side: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for (code, side, _), item in agg.items():
            by_stock_side[(code, side)].append(item)
        final_rows = []
        for (code, side), items in by_stock_side.items():
            items.sort(key=lambda x: -(x["buy_amount_wan"] if side == "buy" else x["sell_amount_wan"]))
            for rank, item in enumerate(items[:5], 1):
                final_rows.append((item["trade_date"], code, item["stock_name"], side, rank,
                                   item["seat_code"], item["seat_name"], item["buy_amount_wan"],
                                   item["sell_amount_wan"], item["net_amount_wan"], item["reason"], ts))
        with conn:
            conn.execute("DELETE FROM lhb_seat_trades WHERE trade_date=?", (trade_date,))
            if final_rows:
                conn.executemany(
                    "INSERT OR REPLACE INTO lhb_seat_trades "
                    "(trade_date, stock_code, stock_name, side, rank, seat_code, seat_name, "
                    " buy_amount_wan, sell_amount_wan, net_amount_wan, reason, fetched_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", final_rows)
            status = "ok" if not errors else "partial"
            conn.execute(
                "INSERT INTO seat_fetches(trade_date, status, buy_rows, sell_rows, error, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(trade_date) DO UPDATE SET "
                "status=excluded.status, buy_rows=excluded.buy_rows, sell_rows=excluded.sell_rows, "
                "error=excluded.error, fetched_at=excluded.fetched_at",
                (trade_date, status, len(buy_rows), len(sell_rows), "; ".join(errors)[:500] or None, ts))
        return {"trade_date": trade_date, "status": status, "buy_rows": len(buy_rows),
                "sell_rows": len(sell_rows), "saved": len(final_rows), "error": "; ".join(errors) or None}
    finally:
        conn.close()


def refresh_seat_profiles(settings: Any) -> int:
    """根据已收集席位交易重建 seat_profiles（名称标准化/分类/活跃度）。"""
    conn = connect_hot_behavior(settings)
    ts = now_iso()
    try:
        rows = conn.execute(
            "SELECT seat_code, seat_name, side, trade_date, buy_amount_wan, sell_amount_wan, net_amount_wan "
            "FROM lhb_seat_trades ORDER BY trade_date").fetchall()
        profiles: dict[str, dict[str, Any]] = {}
        for r in rows:
            code = r["seat_code"]
            p = profiles.get(code)
            if p is None:
                p = profiles[code] = {
                    "seat_code": code, "seat_name": r["seat_name"],
                    "normalized_name": _normalize_seat_name(r["seat_name"]),
                    "appearances": 0, "buy_appearances": 0, "sell_appearances": 0,
                    "total_buy_wan": 0.0, "total_sell_wan": 0.0,
                    "first_seen": r["trade_date"], "last_seen": r["trade_date"],
                }
            p["appearances"] += 1
            p["first_seen"] = min(p["first_seen"], r["trade_date"])
            p["last_seen"] = max(p["last_seen"], r["trade_date"])
            buy = float(r["buy_amount_wan"] or 0.0)
            sell = float(r["sell_amount_wan"] or 0.0)
            p["total_buy_wan"] += buy
            p["total_sell_wan"] += sell
            if r["side"] == "buy" or buy > sell:
                p["buy_appearances"] += 1
            else:
                p["sell_appearances"] += 1
        out = []
        for p in profiles.values():
            cat, cred = _classify_seat_name(p["seat_name"])
            if cat == "营业部席位":
                if p["appearances"] >= 8 or (p["appearances"] >= 5 and p["total_buy_wan"] >= 10000):
                    cat = "活跃营业部"
                    cred = "中"
                else:
                    cat = "其他营业部"
                    cred = "低"
            out.append((p["seat_code"], p["seat_name"], p["normalized_name"], cat, cred,
                        p["appearances"], p["buy_appearances"], p["sell_appearances"],
                        round(p["total_buy_wan"], 2), round(p["total_sell_wan"], 2),
                        round(p["total_buy_wan"] - p["total_sell_wan"], 2),
                        p["first_seen"], p["last_seen"], ts))
        with conn:
            conn.execute("DELETE FROM seat_profiles")
            if out:
                conn.executemany(
                    "INSERT INTO seat_profiles(seat_code, seat_name, normalized_name, category, credibility, "
                    "appearances, buy_appearances, sell_appearances, total_buy_wan, total_sell_wan, net_buy_wan, "
                    "first_seen, last_seen, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", out)
        return len(out)
    finally:
        conn.close()


def refresh_seat_performance(settings: Any) -> int:
    """基于席位买入后股票未来5日收益重建 seat_performance（仅用于展示/研究，不参与历史回测打分）。"""
    conn = connect_hot_behavior(settings)
    try:
        trades = conn.execute(
            "SELECT seat_code, trade_date, stock_code FROM lhb_seat_trades "
            "WHERE side='buy' OR buy_amount_wan > sell_amount_wan ORDER BY seat_code, trade_date").fetchall()
        if not trades:
            with conn:
                conn.execute("DELETE FROM seat_performance")
            return 0
        main = sqlite3.connect(str(settings.db_path), timeout=30.0)
        closes: dict[str, tuple[list[str], list[float]]] = {}
        try:
            wanted = {r["stock_code"] for r in trades}
            tmp: dict[str, list[tuple[str, float]]] = defaultdict(list)
            for code, d, c in main.execute(
                    "SELECT stock_code, trade_date, close FROM stock_daily_adjusted WHERE close IS NOT NULL "
                    "ORDER BY stock_code, trade_date"):
                if code in wanted:
                    tmp[code].append((d, float(c)))
            for code, vals in tmp.items():
                closes[code] = ([v[0] for v in vals], [v[1] for v in vals])
        finally:
            main.close()
        ret_cache: dict[tuple[str, str], float | None] = {}
        by_seat: dict[str, list[float]] = defaultdict(list)
        for r in trades:
            key = (r["stock_code"], r["trade_date"])
            if key not in ret_cache:
                item = closes.get(r["stock_code"])
                val = None
                if item:
                    dts, cls = item
                    idx = bisect.bisect_left(dts, r["trade_date"])
                    if idx < len(dts) and dts[idx] == r["trade_date"] and idx + 5 < len(cls):
                        val = (cls[idx + 5] / cls[idx] - 1) * 100
                ret_cache[key] = val
            val = ret_cache[key]
            if val is not None:
                by_seat[r["seat_code"]].append(val)
        latest = conn.execute("SELECT MAX(trade_date) FROM lhb_seat_trades").fetchone()[0]
        ts = now_iso()
        out = []
        for seat_code, vals in by_seat.items():
            wins = [v for v in vals if v > 0]
            losses = [v for v in vals if v <= 0]
            avg = sum(vals) / len(vals)
            avg_win = sum(wins) / len(wins) if wins else 0.0
            avg_loss = abs(sum(losses) / len(losses)) if losses else 0.0
            payoff = (avg_win / avg_loss) if avg_loss > 1e-9 else (float("inf") if wins else 0.0)
            if payoff == float("inf"):
                payoff = 9.99
            out.append((seat_code, latest, 5, len(vals), len(vals), round(len(wins) / len(vals) * 100, 1),
                        round(avg, 2), round(payoff, 2), ts))
        with conn:
            conn.execute("DELETE FROM seat_performance")
            if out:
                conn.executemany(
                    "INSERT INTO seat_performance(seat_code, as_of_date, window_days, appearances, sample_count, "
                    "win_rate, avg_return_5d, payoff_ratio, updated_at) VALUES (?,?,?,?,?,?,?,?,?)", out)
        return len(out)
    finally:
        conn.close()


def collect_seat_history(settings: Any, start_date: str | None = None, end_date: str | None = None,
                         workers: int = 6, force: bool = False, progress_callback: Any = None) -> dict[str, Any]:
    """批量收集指定龙虎榜交易日期的营业部席位买卖数据（东方财富明细，线程并发）。"""
    conn = connect_hot_behavior(settings)
    try:
        sql = "SELECT DISTINCT trade_date FROM lhb_records WHERE 1=1"
        params: list[Any] = []
        if start_date:
            sql += " AND trade_date >= ?"
            params.append(start_date)
        if end_date:
            sql += " AND trade_date <= ?"
            params.append(end_date)
        sql += " ORDER BY trade_date"
        dates = [r[0] for r in conn.execute(sql, params).fetchall()]
        done = {r[0] for r in conn.execute("SELECT trade_date FROM seat_fetches WHERE status IN ('ok','partial')").fetchall()}
        todo = [d for d in dates if force or d not in done]
        # 每日独立连接/请求，主线程写库；worker 里复用 fetch_and_save_seat_date 会并发写 SQLite，改用抓取+主线程写
    finally:
        conn.close()
    if not todo:
        return {"dates": len(dates), "done": len(dates), "fetched": 0, "failed": 0, "rows": 0}

    def _worker(d: str) -> dict[str, Any]:
        return fetch_and_save_seat_date(settings, d, timeout=20.0, retries=1)

    fetched = failed = rows = 0
    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as ex:
        futs = {ex.submit(_worker, d): d for d in todo}
        for n, fut in enumerate(as_completed(futs), 1):
            d = futs[fut]
            try:
                res = fut.result()
            except Exception as exc:  # noqa: BLE001
                res = {"trade_date": d, "status": "failed", "saved": 0, "error": f"{type(exc).__name__}: {exc}"}
            if res.get("status") in ("ok", "partial"):
                fetched += 1
                rows += int(res.get("saved") or 0)
            else:
                failed += 1
            if progress_callback:
                try:
                    progress_callback(d, n, len(todo), res.get("status"), res.get("saved", 0))
                except Exception:  # noqa: BLE001
                    pass
    profiles = refresh_seat_profiles(settings)
    perf = refresh_seat_performance(settings)
    return {"dates": len(dates), "todo": len(todo), "fetched": fetched, "failed": failed,
            "rows": rows, "profiles": profiles, "performance": perf}


def collect_sector_map(settings: Any, force: bool = False) -> dict[str, Any]:
    """通过 Baostock 证监会行业分类建立全市场股票行业板块映射；失败保留已有映射或回退主库字段。"""
    conn = connect_hot_behavior(settings)
    try:
        existing = conn.execute("SELECT COUNT(*) FROM stock_sector").fetchone()[0]
        if existing and not force:
            return {"status": "skipped", "rows": existing}
        ts = now_iso()
        rows_out = []
        err = None
        try:
            import baostock as bs
            lg = bs.login()
            if getattr(lg, "error_code", "1") != "0":
                raise RuntimeError(f"baostock login: {lg.error_msg}")
            try:
                rs = bs.query_stock_industry()
                while getattr(rs, "error_code", "1") == "0" and rs.next():
                    row = rs.get_row_data()
                    if len(row) < 4:
                        continue
                    raw_code, name, industry = row[1], row[2], row[3]
                    m = re.match(r"^(sh|sz)\.(\d{6})$", str(raw_code))
                    if not m:
                        continue
                    code = m.group(2)
                    if not _is_main_board(code) or not industry:
                        continue
                    m2 = re.match(r"^([A-Z]\d*)\s*(.*)$", str(industry))
                    sec_code = m2.group(1) if m2 else str(industry)[:4]
                    sec_name = (m2.group(2) if m2 and m2.group(2) else str(industry)).strip()
                    rows_out.append((code, name, sec_code, f"{sec_code} {sec_name}".strip(), "baostock:query_stock_industry", ts))
            finally:
                try:
                    bs.logout()
                except Exception:  # noqa: BLE001
                    pass
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
        # 回退：主库已有 industry（深市证监会行业）
        if not rows_out:
            try:
                main = sqlite3.connect(str(settings.db_path), timeout=30.0)
                main.row_factory = sqlite3.Row
                try:
                    for r in main.execute(
                            "SELECT stock_code, name, industry FROM stock_basic "
                            "WHERE industry IS NOT NULL AND industry <> ''"):
                        code = r["stock_code"]
                        if not _is_main_board(code):
                            continue
                        m2 = re.match(r"^([A-Z]\d*)\s*(.*)$", str(r["industry"]))
                        sec_code = m2.group(1) if m2 else str(r["industry"])[:4]
                        sec_name = (m2.group(2) if m2 and m2.group(2) else str(r["industry"])).strip()
                        rows_out.append((code, r["name"], sec_code, f"{sec_code} {sec_name}".strip(),
                                         "stock_basic:industry", ts))
                finally:
                    main.close()
            except Exception as exc:  # noqa: BLE001
                err = (err or "") + f"; fallback: {type(exc).__name__}: {exc}"
        if rows_out:
            with conn:
                conn.execute("DELETE FROM stock_sector")
                conn.executemany(
                    "INSERT OR REPLACE INTO stock_sector(stock_code, stock_name, sector_code, sector_name, source, updated_at) "
                    "VALUES (?,?,?,?,?,?)", rows_out)
                _set_meta(conn, "sector_updated_at", ts, ts)
                _set_meta(conn, "sector_source", "baostock:query_stock_industry" if not err or "baostock" in str(rows_out[0][4]) else rows_out[0][4], ts)
        return {"status": "ok" if rows_out else "failed", "rows": len(rows_out), "error": err}
    finally:
        conn.close()


# ------------------------------------------------------------------ market snapshot / precompute
def _clamp(v: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, float(v)))


def _pct_change(close: float, prev: float | None) -> float | None:
    if prev is None or prev <= 0:
        return None
    return (close / prev - 1.0) * 100.0


def _load_main_snapshot(settings: Any) -> dict[str, Any]:
    db_path = Path(settings.db_path)
    if not db_path.exists():
        raise FileNotFoundError(f"主数据库不存在：{db_path}")
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        dates = [r[0] for r in conn.execute("SELECT DISTINCT trade_date FROM stock_daily_adjusted ORDER BY trade_date")]
        if not dates:
            dates = [r[0] for r in conn.execute("SELECT DISTINCT trade_date FROM stock_daily ORDER BY trade_date")]
        date_index = {d: i for i, d in enumerate(dates)}
        calendar = []
        if dates and conn.execute("SELECT 1 FROM sqlite_master WHERE name='trading_calendar'").fetchone():
            calendar = [r[0] for r in conn.execute(
                "SELECT trade_date FROM trading_calendar WHERE trade_date BETWEEN ? AND ? ORDER BY trade_date",
                (dates[0], dates[-1]))]
        has_status_history = bool(conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='stock_status_history'").fetchone()
            and conn.execute("SELECT 1 FROM stock_status_history LIMIT 1").fetchone())
        basic: dict[str, dict[str, Any]] = {}
        for r in conn.execute(
                "SELECT stock_code, name, board, list_date, is_st, is_delisting, industry FROM stock_basic"):
            basic[r["stock_code"]] = {
                "name": r["name"] or "", "board": r["board"] or "主板", "list_date": r["list_date"],
                "is_st": int(r["is_st"] or 0), "is_delisting": int(r["is_delisting"] or 0),
                "industry": r["industry"] or "",
            }
        bars_by_code: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        # V1.2：只使用前复权行情；量额/换手在旧测试数据前复权列为空时兼容回退 raw 同日期值
        last_close: dict[str, float] = {}
        try:
            bar_iter = conn.execute(
                "SELECT a.stock_code, a.trade_date, a.open, a.high, a.low, a.close, "
                "COALESCE(a.turnover_rate_pct, d.turnover_rate_pct) AS turnover_rate_pct, "
                "COALESCE(a.volume_shares, d.volume_shares) AS volume_shares, COALESCE(a.amount_yuan, d.amount_yuan) AS amount_yuan, "
                "d.pct_change_pct AS pct_change_pct "
                "FROM stock_daily_adjusted a LEFT JOIN stock_daily d "
                "ON d.stock_code=a.stock_code AND d.trade_date=a.trade_date "
                "ORDER BY a.stock_code, a.trade_date")
            for r in bar_iter:
                di = date_index.get(r["trade_date"])
                if di is None:
                    continue
                code = r["stock_code"]
                close_f = safe_float(r["close"])
                prev = last_close.get(code)
                pct = safe_float(r["pct_change_pct"])
                if pct is None and close_f is not None and prev is not None and prev > 0:
                    pct = (close_f / prev - 1.0) * 100.0
                if close_f is not None:
                    last_close[code] = close_f
                bars_by_code[code].append((
                    di, r["open"], r["high"], r["low"], r["close"], pct,
                    r["turnover_rate_pct"], r["volume_shares"], r["amount_yuan"],
                ))
        except Exception:  # noqa: BLE001 - 兼容旧测试库仅提供 stock_daily
            last_close = {}
            bars_by_code = defaultdict(list)
            for r in conn.execute(
                    "SELECT stock_code, trade_date, open, high, low, close, pct_change_pct, "
                    "turnover_rate_pct, volume_shares, amount_yuan FROM stock_daily ORDER BY stock_code, trade_date"):
                di = date_index.get(r["trade_date"])
                if di is None:
                    continue
                bars_by_code[r["stock_code"]].append((
                    di, r["open"], r["high"], r["low"], r["close"], r["pct_change_pct"],
                    r["turnover_rate_pct"], r["volume_shares"], r["amount_yuan"],
                ))
        pos_by_code = {code: {int(b[0]): i for i, b in enumerate(bars)} for code, bars in bars_by_code.items()}
        limit_set: set[tuple[str, int]] = set()
        for r in conn.execute(
                "SELECT stock_code, trade_date FROM stock_limit_info "
                "WHERE closed_at_limit = 1 OR hit_limit_up = 1"):
            di = date_index.get(r["trade_date"])
            if di is not None:
                limit_set.add((r["stock_code"], di))
        seal_stats: dict[str, tuple[int, int]] = {}
        try:
            for r in conn.execute(
                    "SELECT trade_date, "
                    "SUM(CASE WHEN sealed_limit_up=1 THEN 1 ELSE 0 END) AS sealed, "
                    "SUM(CASE WHEN broken_limit_up=1 THEN 1 ELSE 0 END) AS broken "
                    "FROM limit_up_seal_records GROUP BY trade_date"):
                seal_stats[r["trade_date"]] = (int(r["sealed"] or 0), int(r["broken"] or 0))
        except Exception:  # noqa: BLE001
            seal_stats = {}
    finally:
        conn.close()

    # 模型库中的板块映射 + 席位 + 龙虎榜
    hb = connect_hot_behavior(settings)
    try:
        sector_map: dict[str, tuple[str, str]] = {}
        for r in hb.execute("SELECT stock_code, sector_code, sector_name FROM stock_sector"):
            sector_map[r["stock_code"]] = (r["sector_code"] or "", r["sector_name"] or "")
        if not sector_map:
            for code, bi in basic.items():
                ind = bi.get("industry") or ""
                if ind:
                    m = re.match(r"^([A-Z]\d*)\s*(.*)$", ind)
                    sc = m.group(1) if m else ind[:4]
                    sn = (m.group(2) if m and m.group(2) else ind).strip()
                    sector_map[code] = (sc, f"{sc} {sn}".strip())
        start_date = dates[0] if dates else "0000-00-00"
        seat_rows = [dict(r) for r in hb.execute(
            "SELECT trade_date, stock_code, stock_name, side, rank, seat_code, seat_name, "
            "buy_amount_wan, sell_amount_wan, net_amount_wan, reason FROM lhb_seat_trades "
            "WHERE trade_date >= ? ORDER BY trade_date, stock_code, side, rank", (start_date,))]
        seat_by_date_code: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
        seat_by_code_date: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
        for r in seat_rows:
            seat_by_date_code[r["trade_date"]][r["stock_code"]].append(r)
            seat_by_code_date[r["stock_code"]][r["trade_date"]].append(r)
        lhb_by_date: dict[str, set[str]] = defaultdict(set)
        lhb_records_by_date_code: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        try:
            for r in hb.execute("SELECT trade_date, stock_code, stock_name, reason, reason_type FROM lhb_records WHERE trade_date >= ?", (start_date,)):
                lhb_by_date[r["trade_date"]].add(r["stock_code"])
                lhb_records_by_date_code[(r["trade_date"], r["stock_code"])].append(dict(r))
        except Exception:  # noqa: BLE001
            pass
        profiles = {r["seat_code"]: dict(r) for r in hb.execute("SELECT * FROM seat_profiles")}
        perf = {r["seat_code"]: dict(r) for r in hb.execute("SELECT * FROM seat_performance WHERE window_days=5")}
        seat_fetch_ok = hb.execute("SELECT COUNT(*) FROM seat_fetches WHERE status IN ('ok','partial')").fetchone()[0]
        seat_fetch_total = hb.execute("SELECT COUNT(*) FROM seat_fetches").fetchone()[0]
        seat_trade_rows = hb.execute("SELECT COUNT(*) FROM lhb_seat_trades").fetchone()[0]
        lhb_complete = {r[0] for r in hb.execute("SELECT trade_date FROM lhb_fetches WHERE status='ok'")}
        sector_count = hb.execute("SELECT COUNT(*) FROM stock_sector").fetchone()[0]
        bottom_bars_by_code: dict[str, list[tuple[Any, ...]]] = defaultdict(list)
        try:
            for r in hb.execute(
                    "SELECT stock_code, trade_date, open, high, low, close, turnover_rate_pct, volume, amount "
                    "FROM bottom_kline WHERE trade_date >= ? ORDER BY stock_code, trade_date", (start_date,)):
                bottom_bars_by_code[r["stock_code"]].append((
                    r["trade_date"], r["open"], r["high"], r["low"], r["close"],
                    r["turnover_rate_pct"], r["volume"], r["amount"]))
        except Exception:  # noqa: BLE001
            bottom_bars_by_code = {}
        # 每日增量：主库出现新交易日时，将该日行情追加进 bottom_kline（保留长期历史）
        if bottom_bars_by_code:
            existing_bottom_dates: set[str] = set()
            for bs in bottom_bars_by_code.values():
                for b in bs:
                    existing_bottom_dates.add(str(b[0]))
            missing_di = [di for di, ds in enumerate(dates) if ds not in existing_bottom_dates]
            if missing_di:
                ts = now_iso()
                insert_rows: list[tuple[Any, ...]] = []
                for code, bars in bars_by_code.items():
                    ppos = pos_by_code.get(code, {})
                    bslist = bottom_bars_by_code.setdefault(code, [])
                    changed = False
                    for di in missing_di:
                        bi = ppos.get(di)
                        if bi is None:
                            continue
                        b = bars[bi]
                        ds = dates[di]
                        insert_rows.append((code, ds, b[1], b[2], b[3], b[4], b[7], b[8], b[6],
                                            "main:stock_daily", ts))
                        bslist.append((ds, b[1], b[2], b[3], b[4], b[6], b[7], b[8]))
                        changed = True
                    if changed:
                        bslist.sort(key=lambda x: str(x[0]))
                try:
                    with hb:
                        conn_parts = insert_rows
                        if conn_parts:
                            hb.executemany(
                                "INSERT OR REPLACE INTO bottom_kline(stock_code, trade_date, open, high, low, "
                                "close, volume, amount, turnover_rate_pct, source, updated_at) "
                                "VALUES (?,?,?,?,?,?,?,?,?,?,?)", conn_parts)
                            _set_meta(hb, "bottom_history_updated_at", ts, ts)
                except Exception:  # noqa: BLE001
                    pass
    finally:
        hb.close()
    # 主库窗口已经包含120日时优先使用同一批前复权价格，不拼接早期缓存的旧复权基准。
    for code, bars in bars_by_code.items():
        if len(dates) >= 120 or code not in bottom_bars_by_code:
            bottom_bars_by_code[code] = [
                (dates[int(b[0])], b[1], b[2], b[3], b[4], b[6], b[7], b[8]) for b in bars]
    bottom_pos_by_code = {code: {str(b[0]): i for i, b in enumerate(bs)}
                          for code, bs in bottom_bars_by_code.items()}

    # 每日股票列表（仅主线使用；不含未来数据）
    day_bars: dict[int, list[tuple[str, tuple[Any, ...]]]] = defaultdict(list)
    for code, bars in bars_by_code.items():
        for b in bars:
            day_bars[int(b[0])].append((code, b))

    return {
        "dates": dates, "date_index": date_index, "basic": basic,
        "bars_by_code": bars_by_code, "pos_by_code": pos_by_code, "limit_set": limit_set,
        "seal_stats": seal_stats, "day_bars": day_bars, "sector_map": sector_map,
        "seat_by_date_code": seat_by_date_code, "seat_by_code_date": seat_by_code_date,
        "lhb_by_date": lhb_by_date, "lhb_complete": lhb_complete, "lhb_records": lhb_records_by_date_code,
        "seat_profiles": profiles, "seat_perf": perf,
        "bottom_calendar": calendar or dates, "has_status_history": has_status_history,
        "bottom_bars_by_code": bottom_bars_by_code, "bottom_pos_by_code": bottom_pos_by_code,
        "db_path": str(db_path),
        "data_stats": {
            "seat_fetch_ok": int(seat_fetch_ok or 0), "seat_fetch_total": int(seat_fetch_total or 0),
            "seat_trade_rows": int(seat_trade_rows or 0), "sector_count": int(sector_count or 0),
            "seat_dates": len({r["trade_date"] for r in seat_rows}),
            "seat_latest_date": max((r["trade_date"] for r in seat_rows), default=None),
        },
    }


def _precompute_market(snapshot: Mapping[str, Any]) -> list[dict[str, Any]]:
    dates: list[str] = snapshot["dates"]
    D = len(dates)
    day_bars = snapshot["day_bars"]
    limit_set = snapshot["limit_set"]
    seal_stats = snapshot["seal_stats"]
    total_amount = [0.0] * D
    pct_sum = [0.0] * D
    up_count = [0] * D
    stock_count = [0] * D
    for di in range(D):
        for code, b in day_bars.get(di, []):
            amt = safe_float(b[8]) or 0.0
            total_amount[di] += amt
            pct = safe_float(b[5])
            if pct is not None:
                pct_sum[di] += pct
                stock_count[di] += 1
                if pct > 0:
                    up_count[di] += 1
    limit_count = [0] * D
    for code, di in limit_set:
        if 0 <= di < D:
            limit_count[di] += 1
    # 连板高度（按连续涨停日计算）
    max_streak = [0] * D
    for code, bars in snapshot["bars_by_code"].items():
        cur = 0
        for b in bars:
            di = int(b[0])
            if (code, di) in limit_set:
                cur += 1
                if cur > max_streak[di]:
                    max_streak[di] = cur
            else:
                cur = 0
    out: list[dict[str, Any]] = []
    for di in range(D):
        d = dates[di]
        sealed, broken = seal_stats.get(d, (0, 0))
        denom = sealed + broken
        broken_rate = (broken / denom) if denom > 0 else 0.0
        prev_amounts = [total_amount[j] for j in range(max(0, di - 5), di) if total_amount[j] > 0]
        avg_prev_amount = sum(prev_amounts) / len(prev_amounts) if prev_amounts else 0.0
        amount_ratio = (total_amount[di] / avg_prev_amount) if avg_prev_amount > 0 else 1.0
        advance_ratio = (up_count[di] / stock_count[di]) if stock_count[di] else 0.5
        avg_pct = (pct_sum[di] / stock_count[di]) if stock_count[di] else 0.0
        limit_score = min(30.0, limit_count[di] / 60.0 * 30.0)
        breadth_score = advance_ratio * 25.0
        streak_score = min(20.0, max_streak[di] / 6.0 * 20.0)
        break_score = max(0.0, 15.0 * (1.0 - broken_rate / 0.5))
        amount_score = 10.0 if amount_ratio >= 1.0 else (5.0 if amount_ratio >= 0.9 else 2.0)
        sentiment = round(_clamp(limit_score + breadth_score + streak_score + break_score + amount_score), 1)
        if sentiment >= 65 and amount_ratio >= 1.0:
            stage = "启动"
        elif sentiment >= 48 or (sentiment >= 40 and amount_ratio >= 1.0):
            stage = "修复"
        elif sentiment >= 32:
            stage = "震荡"
        else:
            stage = "退潮"
        out.append({
            "date": d, "limit_count": limit_count[di], "sealed": sealed, "broken": broken,
            "broken_rate": round(broken_rate * 100, 1), "max_streak": max_streak[di],
            "amount_yuan": round(total_amount[di], 0), "amount_ratio": round(amount_ratio, 3),
            "advance_ratio": round(advance_ratio * 100, 1), "avg_pct": round(avg_pct, 2),
            "sentiment_score": sentiment, "stage": stage,
        })
    return out


def _precompute_sectors(snapshot: Mapping[str, Any]) -> list[dict[str, dict[str, Any]]]:
    dates: list[str] = snapshot["dates"]
    D = len(dates)
    day_bars = snapshot["day_bars"]
    sector_map = snapshot["sector_map"]
    limit_set = snapshot["limit_set"]
    pos_by_code = snapshot["pos_by_code"]
    bars_by_code = snapshot["bars_by_code"]
    out: list[dict[str, dict[str, Any]]] = []
    for di in range(D):
        agg: dict[str, dict[str, Any]] = defaultdict(lambda: {
            "count": 0, "sum_pct": 0.0, "up3": 0, "limit": 0,
            "sum_ret5": 0.0, "n_ret5": 0, "max_pct": -999.0,
        })
        for code, b in day_bars.get(di, []):
            sc = sector_map.get(code)
            if not sc or not sc[0]:
                continue
            sector_code = sc[0]
            close = safe_float(b[4])
            pct = safe_float(b[5])
            if pct is None:
                pct = _pct_change(close, safe_float(b[4])) if close else None
            if close is None or pct is None:
                continue
            a = agg[sector_code]
            a["count"] += 1
            a["sum_pct"] += pct
            if pct >= 3.0:
                a["up3"] += 1
            if (code, di) in limit_set:
                a["limit"] += 1
            if pct > a["max_pct"]:
                a["max_pct"] = pct
            i = pos_by_code[code].get(di)
            if i is not None and i >= 5 and bars_by_code[code][i - 5][4]:
                base = bars_by_code[code][i - 5][4]
                if base > 0:
                    a["sum_ret5"] += (close / base - 1.0) * 100.0
                    a["n_ret5"] += 1
        metrics: dict[str, dict[str, Any]] = {}
        rows = []
        for sc, a in agg.items():
            if a["count"] < 2:
                continue
            avg_pct = a["sum_pct"] / a["count"]
            up3_ratio = a["up3"] / a["count"] * 100.0
            ret5 = (a["sum_ret5"] / a["n_ret5"]) if a["n_ret5"] else avg_pct
            rows.append({"sector_code": sc, "count": a["count"], "avg_pct": avg_pct,
                         "up3_ratio": up3_ratio, "limit": a["limit"], "ret5": ret5,
                         "max_pct": a["max_pct"]})
        n = len(rows)
        if n:
            by_pct = sorted(rows, key=lambda x: (-x["avg_pct"], x["sector_code"]))
            rank1 = {x["sector_code"]: i for i, x in enumerate(by_pct)}
            by_ret5 = sorted(rows, key=lambda x: (-x["ret5"], x["sector_code"]))
            rank5 = {x["sector_code"]: i for i, x in enumerate(by_ret5)}
            for x in rows:
                r1 = rank1[x["sector_code"]]
                r5 = rank5[x["sector_code"]]
                rank_pct = 1.0 - (r1 / max(1, n - 1)) if n > 1 else 1.0
                rank5_pct = 1.0 - (r5 / max(1, n - 1)) if n > 1 else 1.0
                avg_score = _clamp((x["avg_pct"] + 2.0) / 5.0 * 100.0)
                strength = _clamp(
                    rank_pct * 30.0 + avg_score * 0.25 + x["up3_ratio"] / 100.0 * 20.0
                    + min(1.0, x["limit"] / 2.0) * 15.0 + rank5_pct * 10.0
                )
                metrics[x["sector_code"]] = {
                    "sector_code": x["sector_code"], "strength": round(strength, 1),
                    "member_count": x["count"], "sum_pct": agg[x["sector_code"]]["sum_pct"],
                    "rank": r1 + 1, "total": n, "avg_pct": round(x["avg_pct"], 2),
                    "up3_ratio": round(x["up3_ratio"], 1), "limit": x["limit"],
                    "ret5": round(x["ret5"], 2), "max_pct": round(x["max_pct"], 2),
                    "count": x["count"],
                }
        out.append(metrics)
    return out


# ------------------------------------------------------------------ scoring helpers
def _quantile_score(value: float | None, levels: Sequence[tuple[float, float]], default: float = 0.0) -> float:
    """levels: [(threshold, score)] 按阈值从高到低；value>=threshold 取对应分。"""
    if value is None:
        return default
    for th, sc in levels:
        if value >= th:
            return sc
    return default


def _score_price_structure(close: float, o: float, h: float, lo: float, pct: float,
                           pre_high: float, pre_low: float, pre10_low: float,
                           ma5: float, ma10: float, ma20: float, ma5_prev: float,
                           gain20: float, gain60: float, close_pos: float) -> tuple[float, list[str]]:
    reasons: list[str] = []
    # 1) 均线趋势 25
    if ma5 > ma10 > ma20 and close > ma20:
        trend = 25.0
        reasons.append("均线多头排列（MA5>MA10>MA20）")
    elif ma5 > ma10 and close > ma20:
        trend = 21.0
        reasons.append("短期均线转强站上MA20")
    elif close > ma20:
        trend = 15.0
        reasons.append("站上20日均线")
    elif close > ma10:
        trend = 8.0
    else:
        trend = 0.0
    if ma5 > ma5_prev and trend > 0:
        trend = min(25.0, trend + 2.0)
    # 2) 底部整理 20
    rng20 = (pre_high / pre_low - 1.0) * 100.0 if pre_low and pre_high and pre_low > 0 else 999.0
    base = 12.0 if rng20 <= 35 else (9.0 if rng20 <= 55 else (5.0 if rng20 <= 75 else 2.0))
    if rng20 <= 55:
        reasons.append(f"前20日箱体振幅{rng20:.0f}%")
    if -10.0 <= gain20 <= 15.0:
        base += 8.0
    elif -20.0 <= gain20 <= 25.0:
        base += 5.0
    else:
        base += 2.0
    # 3) 平台突破 25
    brk = (close / pre_high - 1.0) * 100.0 if pre_high else -99.0
    if brk >= 3.0:
        breakout = 25.0
        reasons.append(f"有效突破20日平台+{brk:.1f}%")
    elif brk >= 0.0:
        breakout = 22.0
        reasons.append("突破20日整理平台")
    elif brk >= -1.0:
        breakout = 16.0
        reasons.append("逼近20日平台高点")
    elif brk >= -3.0:
        breakout = 8.0
    else:
        breakout = 0.0
    # 4) 收盘强度 15
    close_strength = 15.0 if close_pos >= 90 else (10.0 if close_pos >= 70 else (5.0 if close_pos >= 50 else 0.0))
    if close_pos >= 90:
        reasons.append("收盘位于日内高位")
    # 5) 位置 15
    if -10.0 <= gain20 <= 20.0:
        position = 15.0
    elif -20.0 <= gain20 <= 30.0:
        position = 10.0
    else:
        position = 4.0
    if gain60 < -35.0 and trend < 15:
        position = min(position, 6.0)  # 长期下跌未转强
    raw = _clamp(trend + min(20.0, base) + breakout + close_strength + position)
    return raw, reasons[:4]


def _score_volume_launch(pct: float, close: float, pre_close: float, vr20: float | None,
                         amount_ratio: float | None, brk20: float, recent5: Sequence[tuple[Any, ...]]) -> tuple[float, list[str]]:
    reasons: list[str] = []
    # 相对成交量 40
    if vr20 is None:
        vr_score = 12.0
    elif vr20 >= 3.0:
        vr_score = 40.0
        reasons.append(f"VR20={vr20:.2f} 明显放量")
    elif vr20 >= 2.0:
        vr_score = 34.0
        reasons.append(f"VR20={vr20:.2f} 明显放量")
    elif vr20 >= 1.5:
        vr_score = 26.0
        reasons.append(f"VR20={vr20:.2f} 初步放量")
    elif vr20 >= 1.2:
        vr_score = 16.0
    elif vr20 >= 1.0:
        vr_score = 8.0
    else:
        vr_score = 0.0
    # 成交额变化 25
    if amount_ratio is None:
        amt_score = 10.0
    elif amount_ratio >= 2.0:
        amt_score = 25.0
        reasons.append("成交额较20日均额翻倍")
    elif amount_ratio >= 1.5:
        amt_score = 20.0
    elif amount_ratio >= 1.2:
        amt_score = 14.0
    elif amount_ratio >= 1.0:
        amt_score = 8.0
    else:
        amt_score = 3.0
    # 突破日放量 20
    if (brk20 >= 0.0 or pct >= 7.0) and (vr20 or 0) >= 1.5:
        breakout_vol = 20.0
    elif (vr20 or 0) >= 1.5:
        breakout_vol = 10.0
    else:
        breakout_vol = 0.0
    # 回踩缩量/量价配合 15
    up_vols = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) > 0]
    down_vols = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) < 0]
    if up_vols and down_vols:
        uv = sum(up_vols) / len(up_vols)
        dv = sum(down_vols) / len(down_vols)
        if uv > 0 and dv / uv <= 0.8:
            quality = 15.0
            reasons.append("回踩缩量、上涨放量")
        elif uv > 0 and dv / uv <= 1.1:
            quality = 10.0
        else:
            quality = 5.0
    else:
        quality = 10.0 if (vr20 or 0) >= 1.5 else 6.0
    return _clamp(vr_score + amt_score + breakout_vol + quality), reasons[:3]


def _score_price_break(close: float, o: float, h: float, lo: float, pct: float,
                       pre_high: float, pre10_low: float,
                       ma5: float, ma10: float, ma20: float,
                       gain20: float, gain60: float, recent3: Sequence[tuple[Any, ...]]) -> tuple[float, list[str]]:
    reasons: list[str] = []
    # 高位滞涨 / 冲高失败 25
    upper_count = 0
    failed_break = 0
    for b in recent3:
        bh = safe_float(b[2]); bc = safe_float(b[4]); bo = safe_float(b[1])
        if bh and bc and bo is not None and bh > 0:
            us = (bh - max(bc, bo)) / bh * 100.0
            if us >= 5.0:
                upper_count += 1
            if pre_high and bh >= pre_high * 0.99 and bc < bh * 0.97:
                failed_break += 1
    stagnation = min(25.0, upper_count * 10.0 + failed_break * 12.0)
    if upper_count:
        reasons.append(f"近3日出现{upper_count}次长上影")
    if failed_break:
        reasons.append("冲高前高失败回落")
    # 均线破坏 25
    ma_break = 0.0
    if close < ma5:
        ma_break += 8.0
    if close < ma10:
        ma_break += 9.0
    if close < ma20:
        ma_break += 8.0
    if ma5 < ma10:
        ma_break = min(25.0, ma_break + 3.0)
    if close < ma10 and close < ma20:
        reasons.append("跌破10日/20日均线")
    elif close < ma5 and close < ma10:
        reasons.append("跌破5日/10日均线")
    # 平台/箱体破位 25
    platform_break = 0.0
    if pre10_low and close < pre10_low:
        platform_break += 20.0
        reasons.append("跌破近10日平台低点")
    elif pre_high and close < pre_high * 0.95 and pct < 0:
        platform_break += 10.0
    if close < ma20:
        platform_break = min(25.0, platform_break + 5.0)
    # 高低点下移 15
    lower_lows = 0.0
    if len(recent3) >= 2:
        b0, b1 = recent3[-2], recent3[-1]
        if safe_float(b1[2]) is not None and safe_float(b0[2]) is not None and safe_float(b1[2]) < safe_float(b0[2]):
            if safe_float(b1[3]) is not None and safe_float(b0[3]) is not None and safe_float(b1[3]) < safe_float(b0[3]):
                lower_lows += 10.0
                reasons.append("反弹高点与低点同步下移")
        if len(recent3) >= 3:
            highs = [safe_float(b[2]) or 0 for b in recent3]
            if highs[2] < highs[1] < highs[0]:
                lower_lows = max(lower_lows, 15.0)
                reasons.append("连续3日高点下移")
    # 自阶段高点回撤 10
    drawdown_score = 0.0
    if pre_high and pre_high > 0:
        dd = (pre_high - close) / pre_high * 100.0
        if dd >= 10.0:
            drawdown_score = 10.0
            reasons.append(f"自20日高点回撤{dd:.1f}%")
        elif dd >= 5.0:
            drawdown_score = 6.0
    raw = _clamp(stagnation + ma_break + platform_break + lower_lows + drawdown_score)
    # 高位语境：没有前期上涨的股票不应当被当作“顶部转折”
    ctx = _clamp(max(0.0, gain20) / 20.0 * 0.55 + max(0.0, gain60) / 40.0 * 0.45
                 + (0.15 if close >= ma20 or gain20 > 10 else 0.0), 0.3, 1.0)
    raw = _clamp(raw * ctx)
    return raw, reasons[:4]


def _score_volume_risk(pct: float, close: float, o: float, h: float, lo: float,
                       vr20: float | None, brk20: float, ma20: float,
                       recent5: Sequence[tuple[Any, ...]]) -> tuple[float, list[str]]:
    reasons: list[str] = []
    vr = vr20 if vr20 is not None else 1.0
    # 放量滞涨 / 高位放量 30
    stagnation_vol = 0.0
    if vr >= 2.0 and pct < 2.0:
        stagnation_vol = 28.0
        reasons.append("放量滞涨（VR≥2 但涨幅有限）")
    elif vr >= 1.5 and pct < 0.0:
        stagnation_vol = 22.0
        reasons.append("放量下跌/滞涨")
    elif vr >= 2.0 and pct >= 2.0:
        stagnation_vol = 6.0
    # 长上影 20
    upper = ((h - max(o, close)) / h * 100.0) if h and h > 0 else 0.0
    shadow_score = 0.0
    if upper >= 6.0:
        shadow_score = 20.0
        reasons.append(f"长上影{upper:.1f}%")
    elif upper >= 4.0:
        shadow_score = 12.0
        reasons.append(f"上影线{upper:.1f}%")
    if vr >= 1.5 and shadow_score > 0:
        shadow_score = min(20.0, shadow_score + 4.0)
    # 高位放量下跌 / 下跌放量 25
    down_vol_score = 0.0
    if pct <= -3.0 and vr >= 1.5:
        down_vol_score = 25.0
        reasons.append("放量下跌")
    elif recent5:
        up_v = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) > 0]
        dn_v = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) < 0]
        if up_v and dn_v:
            uv = sum(up_v) / len(up_v)
            dv = sum(dn_v) / len(dn_v)
            if dv > uv * 1.15:
                down_vol_score = 18.0
                reasons.append("下跌放量、反弹缩量")
            elif dv > uv * 0.9:
                down_vol_score = 8.0
    # 破位放量 15
    break_vol = 0.0
    if brk20 < -3.0 and vr >= 1.5:
        break_vol = 15.0
        reasons.append("跌破平台并放量")
    elif close < ma20 and vr >= 1.5:
        break_vol = 10.0
    # 反弹缩量 10
    rebound_shrink = 0.0
    if recent5:
        up_v = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) > 0]
        dn_v = [safe_float(b[7]) or 0.0 for b in recent5 if (safe_float(b[5]) or 0.0) < 0]
        if up_v and dn_v:
            uv = sum(up_v) / len(up_v)
            dv = sum(dn_v) / len(dn_v)
            if uv > 0 and uv < dv * 0.8:
                rebound_shrink = 10.0
    return _clamp(stagnation_vol + shadow_score + down_vol_score + break_vol + rebound_shrink), reasons[:4]


def _launch_level(start_score: float) -> dict[str, Any]:
    for lv in LAUNCH_LEVELS:
        if start_score >= lv["min"]:
            return lv
    return LAUNCH_LEVELS[-1]


def _risk_level(risk_score: float) -> dict[str, Any]:
    for lv in RISK_LEVELS:
        if risk_score >= lv["min"]:
            return lv
    return RISK_LEVELS[-1]


def _signal_label(start_score: float, risk_score: float) -> tuple[str, str]:
    if risk_score >= 80.0:
        return "high_risk_turn", "高风险转折"
    if start_score >= 75.0 and risk_score >= 65.0:
        return "high_risk_conflict", "高风险冲突"
    if start_score >= 85.0 and risk_score < 45.0:
        return "strong_launch", "强启动候选"
    if start_score >= 75.0 and risk_score < 65.0:
        return "launch_watch", "启动观察"
    if start_score >= 60.0 and risk_score < 65.0:
        return "potential_turn", "潜在转强"
    if risk_score >= 65.0:
        return "risk_increase", "顶部风险增加"
    if risk_score >= 45.0:
        return "divergence_watch", "进入分歧观察"
    return "neutral", "暂不关注"


def _lifecycle_stage(start_score: float, risk_score: float, gain20: float, close: float,
                     ma10: float, ma20: float) -> str:
    if risk_score >= 80.0 or (risk_score >= 65.0 and start_score < 60.0):
        return "顶部转弱"
    if risk_score >= 45.0:
        return "高位分歧"
    if start_score >= 75.0 and risk_score < 45.0:
        return "上涨启动"
    if gain20 >= 20.0 and close > ma10 and close > ma20 and risk_score < 65.0:
        return "趋势加速"
    return "底部整理"


def _eligible_stock(code: str, bi: Mapping[str, Any] | None, st: tuple[Any, ...] | None, trade_date: str) -> bool:
    if not _is_main_board(code):
        return False
    if not bi:
        return False
    # 有历史状态时按当日名称、板块和资格判断，不能用当前 ST 状态倒推过去。
    if st is None:
        if bi.get("board") != "主板" or bi.get("is_st") or bi.get("is_delisting") or _is_st_name(bi.get("name")):
            return False
    else:
        sname, s_is_st, s_is_del, s_list_status, s_trade_status, s_board = st
        if (s_is_st != 0 or s_is_del == 1 or s_list_status == "pre_listing"
                or s_trade_status in ("suspended", "missing", "not_listed")
                or _is_st_name(sname) or (s_board not in (None, "", "主板"))):
            return False
    ld = bi.get("list_date")
    if ld:
        try:
            if (date.fromisoformat(trade_date) - date.fromisoformat(str(ld)[:10])).days < 60:
                return False
        except Exception:  # noqa: BLE001
            pass
    return True


def _load_status_for_date(db_path: str, trade_date: str) -> dict[str, tuple[Any, ...]]:
    out: dict[str, tuple[Any, ...]] = {}
    try:
        conn = sqlite3.connect(db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            for r in conn.execute(
                    "SELECT stock_code, stock_name, is_st, is_delisting, list_status, trade_status, board "
                    "FROM stock_status_history WHERE trade_date = ?", (trade_date,)):
                out[r["stock_code"]] = (r["stock_name"], r["is_st"], r["is_delisting"],
                                        r["list_status"], r["trade_status"], r["board"])
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return {}
    return out


def _score_one_stock(code: str, name: str, trade_date: str, bars: Sequence[tuple[Any, ...]], i: int,
                     snapshot: Mapping[str, Any], market: Mapping[str, Any],
                     sector_metrics: Mapping[str, Mapping[str, Any]], sector_map: Mapping[str, tuple[str, str]],
                     window_seat: Mapping[str, list[dict[str, Any]]], recent_lhb: set[str],
                     seat_counts: Mapping[str, int], seat_by_code_date: Mapping[str, Mapping[str, list[dict[str, Any]]]],
                     dates: Sequence[str], di: int, recent_lhb20: set[str] | None = None) -> dict[str, Any]:
    b = bars[i]
    _, o, h, lo, close, pct, turn, vol, amount = b
    close = float(close or 0.0)
    o = float(o or close); h = float(h or close); lo = float(lo or close)
    pct = safe_float(pct)
    prev_close = bars[i - 1][4] if i >= 1 else None
    if pct is None:
        pct = _pct_change(close, prev_close) or 0.0
    pre20 = bars[max(0, i - 20):i]
    pre10 = bars[max(0, i - 10):i]
    pre5 = bars[max(0, i - 5):i]
    closes = [float(x[4] or 0.0) for x in pre20] + [close]
    ma5 = sum(closes[-5:]) / 5.0 if len(closes) >= 5 else close
    ma10 = sum(closes[-10:]) / 10.0 if len(closes) >= 10 else close
    ma20 = sum(closes[-20:]) / 20.0 if len(closes) >= 20 else close
    ma5_prev = sum(closes[-6:-1]) / 5.0 if len(closes) >= 6 else ma5
    pre_high = max((float(x[2]) for x in pre20 if x[2] is not None), default=close)
    pre_low = min((float(x[3]) for x in pre20 if x[3] is not None), default=close)
    pre10_low = min((float(x[3]) for x in pre10 if x[3] is not None), default=close)
    pre60 = bars[max(0, i - 60):i]
    pre60_high = max((float(x[2]) for x in pre60 if x[2] is not None), default=pre_high)
    base20 = float(pre20[0][4]) if pre20 and pre20[0][4] else None
    base60 = float(pre60[0][4]) if pre60 and pre60[0][4] else None
    gain20 = (close / base20 - 1.0) * 100.0 if base20 and base20 > 0 else 0.0
    gain60 = (close / base60 - 1.0) * 100.0 if base60 and base60 > 0 else gain20
    brk20 = (close / pre_high - 1.0) * 100.0 if pre_high and pre_high > 0 else 0.0
    rng20 = (pre_high / pre_low - 1.0) * 100.0 if pre_low and pre_low > 0 else 0.0
    rng = h - lo
    close_pos = ((close - lo) / rng * 100.0) if rng > 0 else 100.0
    vr20 = None
    v20 = [float(x[7]) for x in pre20 if x[7] and float(x[7]) > 0]
    if v20 and vol and vol > 0:
        avg20v = sum(v20) / len(v20)
        if avg20v > 0:
            vr20 = float(vol) / avg20v
    amounts20 = [float(x[8]) for x in pre20 if x[8] and float(x[8]) > 0]
    amount_ratio = None
    if amounts20 and amount and amount > 0:
        avg20a = sum(amounts20) / len(amounts20)
        if avg20a > 0:
            amount_ratio = float(amount) / avg20a
    recent3 = bars[max(0, i - 2):i + 1]
    recent5 = bars[max(0, i - 4):i + 1]

    # ---------------- 模型A：价格上涨启动 ----------------
    price_raw, launch_reasons = _score_price_structure(
        close, o, h, lo, pct, pre_high, pre_low, pre10_low, ma5, ma10, ma20, ma5_prev,
        gain20, gain60, close_pos)
    vol_raw, vol_reasons = _score_volume_launch(pct, close, prev_close or close, vr20, amount_ratio, brk20, recent5)

    # 席位（近5个交易日龙虎榜披露；缺失标记未知）
    seat_rows = window_seat.get(code, [])
    seat_known = bool(seat_rows)
    if seat_known:
        seat_map: dict[str, dict[str, Any]] = {}
        for r in seat_rows:
            sc = r["seat_code"]
            buy_amt = float(r.get("buy_amount_wan") or 0.0)
            sell_amt = float(r.get("sell_amount_wan") or 0.0)
            rec = seat_map.get(sc)
            if rec is None:
                rec = seat_map[sc] = {
                    "seat_code": sc, "seat_name": r["seat_name"], "buy_wan": 0.0, "sell_wan": 0.0,
                    "net_wan": 0.0, "active": int(seat_counts.get(sc, 0)) >= 2, "side": r["side"],
                }
            if buy_amt > rec["buy_wan"]:
                rec["buy_wan"] = round(buy_amt, 2)
                rec["seat_name"] = r["seat_name"]
            if sell_amt > rec["sell_wan"]:
                rec["sell_wan"] = round(sell_amt, 2)
            if r["side"] == "buy":
                rec["side"] = "buy"
            elif rec["side"] != "buy":
                rec["side"] = "sell"
        for rec in seat_map.values():
            rec["net_wan"] = round(rec["buy_wan"] - rec["sell_wan"], 2)
            # 按买卖净方向归类到买方/卖出席位（同一席位只计入一侧，避免重复计算）
            if rec["sell_wan"] > rec["buy_wan"] and rec["sell_wan"] > 0:
                rec["side"] = "sell"
            elif rec["buy_wan"] > 0:
                rec["side"] = "buy"
        buy_seats = {sc: r for sc, r in seat_map.items() if r["side"] == "buy"}
        sell_seats = {sc: r for sc, r in seat_map.items() if r["side"] == "sell"}
        total_buy = sum(r["buy_wan"] for r in buy_seats.values())
        total_sell = sum(r["sell_wan"] for r in sell_seats.values())
        net_total = total_buy - total_sell
        total_turn = total_buy + total_sell
        net_ratio = (net_total / total_turn) if total_turn > 0 else 0.0
        active_buy = [c for c in buy_seats if buy_seats[c]["active"]]
        active_sell = [c for c in sell_seats if sell_seats[c]["active"]]
        # 持续性/席位切换：查看同股票过去10个交易日
        prior_buy_seats: set[str] = set()
        for back in range(1, 11):
            j = di - back
            if j < 0:
                break
            prev_rows = seat_by_code_date.get(code, {}).get(dates[j], [])
            for r in prev_rows:
                if r["side"] == "buy" or (r.get("buy_amount_wan") or 0) > (r.get("sell_amount_wan") or 0):
                    prior_buy_seats.add(r["seat_code"])
        persistent_active = [c for c in active_buy if c in prior_buy_seats]
        switched_to_sell = [c for c in active_sell if c in prior_buy_seats]
        # 游资参与评分（0-100）
        ab = len(active_buy)
        active_score = 0.0 if ab == 0 else (15.0 if ab == 1 else (24.0 if ab == 2 else 30.0))
        buy_scale = _quantile_score(total_buy, [(10000, 20), (5000, 15), (2000, 10), (1, 4)], 0.0)
        net_score = 20.0 if net_ratio >= 0.5 else (14.0 if net_ratio >= 0.2 else (8.0 if net_ratio >= 0 else 0.0))
        persist_score = 15.0 if persistent_active else (6.0 if active_buy else 0.0)
        breadth = 15.0 if len(buy_seats) >= 3 else (10.0 if len(buy_seats) >= 2 else (4.0 if len(buy_seats) == 1 else 0.0))
        hot_money_score = round(_clamp(active_score + buy_scale + net_score + persist_score + breadth), 1)
        # 模型B 席位卖出评分（0-100）
        asell = len(active_sell)
        active_sell_score = 0.0 if asell == 0 else (18.0 if asell == 1 else (28.0 if asell == 2 else 30.0))
        sell_ratio = (-net_ratio) if net_ratio < 0 else 0.0
        sell_ratio_score = 25.0 if sell_ratio >= 0.5 else (18.0 if sell_ratio >= 0.25 else (10.0 if sell_ratio >= 0.05 else 0.0))
        switch_score = 25.0 if switched_to_sell else (10.0 if len(sell_seats) >= 2 else 0.0)
        sell_scale = _quantile_score(total_sell, [(10000, 20), (5000, 14), (2000, 8), (1, 3)], 0.0)
        seat_sell_raw = _clamp(active_sell_score + sell_ratio_score + switch_score + sell_scale)
        def _seat_brief(x: Mapping[str, Any]) -> dict[str, Any]:
            return {"seat_name": x["seat_name"], "buy_wan": x["buy_wan"], "sell_wan": x["sell_wan"],
                    "net_wan": x["net_wan"], "active": bool(x.get("active"))}
        hm_detail = {
            "status": "known", "active_buy_count": ab, "active_sell_count": asell,
            "buy_seats": [_seat_brief(x) for x in sorted(buy_seats.values(), key=lambda z: -z["buy_wan"])[:3]],
            "sell_seats": [_seat_brief(x) for x in sorted(sell_seats.values(), key=lambda z: -z["sell_wan"])[:3]],
            "total_buy_wan": round(total_buy, 2), "total_sell_wan": round(total_sell, 2),
            "net_amount_wan": round(net_total, 2), "net_ratio": round(net_ratio, 3),
            "persistent_active": len(persistent_active), "switched_to_sell": len(switched_to_sell),
        }
        seat_status = "known"
        seat_known_out = True
        if ab:
            launch_seat_reasons = [f"{ab} 个活跃席位参与买入", f"席位净买 {net_total/10000:.2f} 亿" if abs(net_total) >= 10000 else f"席位净额 {net_total:.0f} 万"]
        elif buy_seats:
            launch_seat_reasons = ["龙虎榜席位有买入但历史活跃度一般"]
        else:
            launch_seat_reasons = ["龙虎榜席位未见明显买入"]
        if asell:
            risk_seat_reasons = [f"{asell} 个活跃席位卖出"]
        elif sell_seats:
            risk_seat_reasons = ["龙虎榜出现席位卖出"]
        else:
            risk_seat_reasons = []
        if switched_to_sell:
            risk_seat_reasons.append("前期买入席位转为卖出")
        seat_points_raw = hot_money_score
        seat_sell_raw_out = seat_sell_raw
    else:
        # 数据缺失：未能观测到龙虎榜席位，不能当作没有游资参与
        if code in recent_lhb:
            seat_status = "missing"
            launch_seat_reasons = ["有龙虎榜但席位明细缺失（按未知中性处理）"]
            risk_seat_reasons = ["席位明细缺失，卖出行为未知"]
        else:
            seat_status = "no_lhb"
            launch_seat_reasons = ["近期未上榜，席位参与未知（不记零分）"]
            risk_seat_reasons = ["近期未上榜，席位卖出未知（不记零分）"]
        hot_money_score = None
        hm_detail = {"status": seat_status, "active_buy_count": 0, "active_sell_count": 0,
                     "buy_seats": [], "sell_seats": [], "total_buy_wan": 0.0, "total_sell_wan": 0.0,
                     "net_amount_wan": 0.0, "net_ratio": 0.0, "persistent_active": 0, "switched_to_sell": 0}
        seat_points_raw = 40.0   # 20%权重下的中性基准
        seat_sell_raw_out = 40.0  # 25%权重下的中性基准
        seat_known_out = False

    # 板块
    sc = sector_map.get(code)
    sm = sector_metrics.get(sc[0], {}) if sc and sc[0] else {}
    sector_known = bool(sm)
    sector_raw = float(sm.get("strength", 40.0)) if sector_known else 40.0
    sector_reasons: list[str] = []
    if sector_known:
        sector_reasons = [f"{sc[1] if sc else sc[0]} 强度 {sm.get('strength')}（{sm.get('rank')}/{sm.get('total')}）"]
        if sm.get("limit", 0) > 0:
            sector_reasons.append(f"板块涨停 {sm.get('limit')} 只")
    else:
        sector_reasons = ["行业板块未知（中性处理）"]
    sector_weak_raw = _clamp(100.0 - sector_raw) if sector_known else 40.0

    sentiment_raw = float(market.get("sentiment_score", 50.0))
    sentiment_risk_raw = _clamp(100.0 - sentiment_raw + (8.0 if market.get("stage") == "退潮" else 0.0))
    launch_reasons += vol_reasons
    launch_reasons += launch_seat_reasons
    launch_reasons += sector_reasons[:1]
    launch_reasons.append(f"市场情绪 {sentiment_raw:.0f}（{market.get('stage')}）")

    risk_raw, risk_reasons0 = _score_price_break(
        close, o, h, lo, pct, pre_high, pre10_low, ma5, ma10, ma20, gain20, gain60, recent3)
    vol_risk_raw, vol_risk_reasons = _score_volume_risk(
        pct, close, o, h, lo, vr20, brk20, ma20, recent5)
    risk_reasons = risk_reasons0 + vol_risk_reasons + risk_seat_reasons
    if sector_known and sm.get("rank", 1) > max(1, int(sm.get("total", 1) * 0.65)):
        risk_reasons.append(f"板块排名靠后（{sm.get('rank')}/{sm.get('total')}）")
    risk_reasons.append(f"市场情绪 {sentiment_raw:.0f}（{market.get('stage')}）")

    launch_dims = {
        "price_structure": round(price_raw, 1),
        "volume": round(vol_raw, 1),
        "seats": round(seat_points_raw, 1),
        "sector": round(sector_raw, 1),
        "sentiment": round(sentiment_raw, 1),
    }
    risk_dims = {
        "price_break": round(risk_raw, 1),
        "volume_risk": round(vol_risk_raw, 1),
        "seat_sell": round(seat_sell_raw_out, 1),
        "sector_weak": round(sector_weak_raw, 1),
        "sentiment_risk": round(sentiment_risk_raw, 1),
    }
    start_score = round(sum(launch_dims[k] * LAUNCH_WEIGHTS[k] / 100.0 for k in LAUNCH_WEIGHTS), 1)
    top_risk_score = round(sum(risk_dims[k] * RISK_WEIGHTS[k] / 100.0 for k in RISK_WEIGHTS), 1)
    signal, signal_label = _signal_label(start_score, top_risk_score)
    stage = _lifecycle_stage(start_score, top_risk_score, gain20, close, ma10, ma20)
    confidence = 1.0 - (0.0 if seat_known_out else 0.15) - (0.0 if sector_known else 0.10)
    confidence = round(max(0.5, min(1.0, confidence)), 2)
    launch_lv = _launch_level(start_score)
    risk_lv = _risk_level(top_risk_score)

    return {
        "trade_date": trade_date, "code": code, "name": name, "close": round(close, 2),
        "pct": round(float(pct), 2), "start_score": start_score, "top_risk_score": top_risk_score,
        "hot_money_score": hot_money_score, "signal": signal, "signal_label": signal_label,
        "stage": stage, "confidence": confidence, "seat_status": seat_status,
        "seat_known": bool(seat_known_out), "sector_code": sc[0] if sc else None,
        "sector_name": sc[1] if sc else None,
        "launch_dims": launch_dims, "risk_dims": risk_dims, "hm_detail": hm_detail,
        "launch_reasons": launch_reasons[:8], "risk_reasons": risk_reasons[:8],
        "launch_level": launch_lv["label"], "risk_level": risk_lv["label"],
        "metrics": {
            "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2),
            "gain20": round(gain20, 2), "gain60": round(gain60, 2),
            "brk20": round(brk20, 2), "range20": round(rng20, 2),
            "vr20": round(vr20, 2) if vr20 is not None else None,
            "amount_ratio": round(amount_ratio, 2) if amount_ratio is not None else None,
            "turnover": round(float(turn), 2) if turn is not None else None,
            "close_pos": round(close_pos, 1),
            "sector_metrics": ({k: sm.get(k) for k in ("strength", "rank", "total", "avg_pct", "limit", "up3_ratio", "ret5")}
                               if sm else {}),
            "market_stage": market.get("stage"), "market_sentiment": sentiment_raw,
        },
    }



def _down_share(returns: Sequence[float], volumes: Sequence[float]) -> float | None:
    """仅在有方向的交易日比较下跌成交量占比，避免平盘日改变分母。"""
    moving = sum(v for r, v in zip(returns, volumes) if r != 0)
    return sum(v for r, v in zip(returns, volumes) if r < 0) / moving if moving else None


def _score_bottom_setup(code: str, name: str, bars: Sequence[tuple[Any, ...]],
                        sector_map: Mapping[str, tuple[str, str]], limit_days: set[str],
                        lhb_days: set[str], lhb_complete: set[str]) -> dict[str, Any] | None:
    """只接收截至整理日的120根前复权日线，禁止读入突破日或之后的数据。"""
    if len(bars) != 120:
        return None
    idx = 119
    trade_date = bars[idx][0]
    highs = [safe_float(x[2]) for x in bars]
    lows = [safe_float(x[3]) for x in bars]
    closes = [safe_float(x[4]) for x in bars]
    turns = [safe_float(x[5]) for x in bars]
    vols = [safe_float(x[6]) for x in bars]
    amts = [safe_float(x[7]) for x in bars]
    if any(lo is None or hi is None or c is None or not 0 < lo <= c <= hi
           for lo, hi, c in zip(lows, highs, closes)):
        return None
    if (any(t is None or t < 0 for t in turns)
            or any(v is None or v <= 0 for v in vols[-40:])
            or any(a is None or a <= 0 for a in amts[-20:])):
        return None
    close = closes[-1]
    sc = sector_map.get(code)
    llv120, hhv120 = min(lows), max(highs)
    if hhv120 <= llv120:
        return None
    p120 = (close - llv120) / (hhv120 - llv120)
    if p120 > 0.35:
        return None
    win20 = range(idx - 19, idx + 1)
    hhv20 = max(highs[j] for j in win20); llv20 = min(lows[j] for j in win20)
    ma20 = sum(closes[j] for j in win20) / 20.0
    gain20 = ((close / closes[idx - 20] - 1.0) * 100.0) if closes[idx - 20] > 0 else 0.0
    range20 = ((hhv20 - llv20) / ma20 * 100.0) if ma20 > 0 else 99.0
    dev_ma20 = abs(close / ma20 - 1.0) * 100.0 if ma20 > 0 else 99.0
    # 20日收盘价线性回归标准化斜率（%/日）
    xs = list(range(20))
    ys = [closes[j] for j in win20]
    mean_x = sum(xs) / 20.0
    mean_y = sum(ys) / 20.0
    cov = sum((xs[k] - mean_x) * (ys[k] - mean_y) for k in range(20))
    var = sum((xs[k] - mean_x) ** 2 for k in range(20))
    reg_slope = cov / var if var > 0 else 0.0
    slope20 = (reg_slope / ma20 * 100.0) if ma20 > 0 else 0.0
    # 均线
    ma5 = sum(closes[j] for j in range(idx - 4, idx + 1)) / 5.0
    ma10 = sum(closes[j] for j in range(idx - 9, idx + 1)) / 10.0
    ma20_10ago = sum(closes[j] for j in range(idx - 29, idx - 9)) / 20.0
    ma20_slope10 = ((ma20 / ma20_10ago - 1.0) * 100.0) if ma20_10ago > 0 else 0.0

    # 成交量收缩因子
    ma5v = sum(vols[j] for j in range(idx - 4, idx + 1)) / 5.0
    ma20v = sum(vols[j] for j in range(idx - 19, idx + 1)) / 20.0
    vr5_20 = (ma5v / ma20v) if ma20v > 0 else 9.9
    v20_list = [vols[j] for j in range(idx - 19, idx + 1)]
    vcv20 = (pstdev(v20_list) / ma20v) if len(v20_list) > 1 and ma20v > 0 else 9.9
    turns5 = [t for t in turns[idx - 4:idx + 1] if t is not None]
    turns20 = [t for t in turns[idx - 19:idx + 1] if t is not None]
    turn5_avg = sum(turns5) / len(turns5) if turns5 else 0.0
    turn20_avg = sum(turns20) / len(turns20) if turns20 else 0.0
    turn_ratio = (turn5_avg / turn20_avg) if turn20_avg > 0 else 9.9
    avg_amt20 = sum(amts[j] for j in range(idx - 19, idx + 1)) / 20.0

    # 波动率收敛因子：ATR20/ATR60、收益率std20/std60
    trs: list[float] = []
    for j in range(idx - 59, idx + 1):
        pc = closes[j - 1] if j > 0 else closes[j]
        trs.append(max(highs[j] - lows[j], abs(highs[j] - pc), abs(lows[j] - pc)))
    atr20 = sum(trs[-20:]) / 20.0
    atr60 = sum(trs) / len(trs)
    atr_ratio = (atr20 / atr60) if atr60 > 0 else 9.9
    atr20_pct = (atr20 / close * 100.0) if close > 0 else 0.0
    atr60_pct = (atr60 / close * 100.0) if close > 0 else 0.0
    rets: list[float] = []
    for j in range(idx - 59, idx + 1):
        if closes[j - 1] > 0:
            rets.append(closes[j] / closes[j - 1] - 1.0)
    std20 = pstdev(rets[-20:]) if len(rets) >= 20 else 0.0
    std60 = pstdev(rets) if len(rets) >= 2 else 0.0
    vol_ratio = (std20 / std60) if std60 > 0 else 9.9

    # 市场关注度因子
    turn120 = [turns[j] for j in range(idx - 119, idx + 1) if turns[j] is not None]
    turn_pctile = (sum(1 for v in turn120 if v <= turn20_avg) / len(turn120)) if turn120 else 0.5
    abnormal_vol_count = 0
    for j in range(idx - 19, idx + 1):
        pv = vols[j - 20:j]
        avgpv = sum(pv) / len(pv) if pv else 0.0
        if avgpv > 0 and vols[j] > 1.5 * avgpv:
            abnormal_vol_count += 1
    ret20 = []
    for j in range(idx - 19, idx + 1):
        r = (closes[j] / closes[j - 1] - 1.0) if j > 0 and closes[j - 1] > 0 else 0.0
        ret20.append(r)
    days = {b[0] for b in bars[-20:]}
    swing_days = {b[0] for b, r in zip(bars[-20:], ret20) if abs(r) >= 0.07}
    limit_up_count20 = len(days & limit_days)
    lhb_count20 = len(days & lhb_days)
    abnormal_swing_count20 = len(swing_days)
    event_count20 = len(days & (swing_days | limit_days | lhb_days))
    coverage = len(days & lhb_complete)

    # 抛压衰减因子
    up_vol = 0.0; down_vol = 0.0
    for k, j in enumerate(range(idx - 19, idx + 1)):
        if ret20[k] < 0:
            down_vol += vols[j]
        elif ret20[k] > 0:
            up_vol += vols[j]
    down_up_vol = (down_vol / up_vol) if up_vol > 0 else 9.9
    new_low_flags = []
    for j in range(idx - 19, idx + 1):
        pl = min(lows[j - 20:j])
        new_low_flags.append(closes[j] < pl)
    new_low20 = sum(1 for x in new_low_flags if x)
    new_low10 = sum(1 for x in new_low_flags[-10:] if x)
    llv10 = min(lows[j] for j in range(idx - 9, idx + 1))
    llv20_low = min(lows[j] for j in range(idx - 19, idx + 1))
    low_rise = ((llv10 / llv20_low - 1.0) * 100.0) if llv20_low > 0 else 0.0
    close_positions = []
    for j in range(idx - 9, idx + 1):
        rng = highs[j] - lows[j]
        close_positions.append(((closes[j] - lows[j]) / rng) if rng > 0 else 0.5)
    avg_close_pos10 = sum(close_positions) / len(close_positions)
    high_close_pos_days = sum(1 for v in close_positions if v >= 0.7)
    close_pos_today = close_positions[-1]

    # 初筛硬条件
    if gain20 < -8.0 or gain20 > 8.0:
        return None
    if range20 > 18.0:
        return None
    if vr5_20 > 0.90:
        return None
    if atr_ratio > 0.90:
        return None
    if down_up_vol > 1.00:
        return None
    if new_low10 > 1:
        return None
    if avg_amt20 < 20_000_000.0:
        return None
    # 下跌中继排除
    if ma20_slope10 <= -1.0 and all(closes[j] < sum(closes[j-19:j+1]) / 20 for j in range(idx - 4, idx + 1)):
        return None
    breakdown_vol = False
    for j in range(idx - 19, idx + 1):
        pl20 = min(lows[j - 20:j])
        pv20 = vols[j - 20:j]
        avgpv20 = sum(pv20) / len(pv20) if pv20 else 0.0
        if closes[j] < pl20 and avgpv20 > 0 and vols[j] > 1.5 * avgpv20:
            breakdown_vol = True
            break
    if breakdown_vol:
        return None

    # ---------------- 17因子分段评分（100分） ----------------
    # A 120日价格区间位置 10
    fA = 10.0 if p120 <= 0.15 else (8.0 if p120 <= 0.25 else (6.0 if p120 <= 0.35 else 3.0))
    # B 20日涨跌幅 5（-8~+8；越接近0越高）
    fB = 5.0 if abs(gain20) <= 2.0 else (4.0 if abs(gain20) <= 5.0 else 3.0)
    # C 20日价格振幅 10
    fC = 10.0 if range20 <= 8.0 else (8.0 if range20 <= 12.0 else (6.0 if range20 <= 15.0 else 4.0))
    # D 收盘价偏离MA20 5
    fD = 5.0 if dev_ma20 <= 1.5 else (4.0 if dev_ma20 <= 3.0 else (2.0 if dev_ma20 <= 5.0 else 1.0))
    # E 20日趋势斜率 5（接近零或略微向上；不能简单越低越好）
    if 0.0 <= slope20 <= 0.15:
        fE = 5.0
    elif -0.05 <= slope20 < 0.0:
        fE = 4.0
    elif 0.15 < slope20 <= 0.30:
        fE = 3.0
    elif -0.15 <= slope20 < -0.05:
        fE = 3.0
    elif -0.30 <= slope20 < -0.15:
        fE = 1.0
    elif slope20 > 0.30:
        fE = 2.0
    else:
        fE = 0.0
    # F 5日/20日成交量比 10（0.60~0.85最佳；过低扣分避免失去流动性）
    if 0.60 <= vr5_20 <= 0.85:
        fF = 10.0
    elif 0.85 < vr5_20 <= 0.90:
        fF = 6.0
    elif 0.50 <= vr5_20 < 0.60:
        fF = 6.0
    elif 0.40 <= vr5_20 < 0.50:
        fF = 3.0
    elif vr5_20 < 0.40:
        fF = 1.0
    else:
        fF = 3.0
    # G 成交量变异系数 5
    fG = 5.0 if vcv20 <= 0.20 else (4.0 if vcv20 <= 0.30 else (3.0 if vcv20 <= 0.40 else (2.0 if vcv20 <= 0.55 else 1.0)))
    # H 换手率变化 5（渐降且流动性充足）
    if turn20_avg >= 0.30 and turn_ratio <= 0.90:
        fH = 5.0
    elif turn_ratio <= 1.00:
        fH = 4.0
    elif turn_ratio <= 1.10:
        fH = 3.0
    elif turn_ratio <= 1.25:
        fH = 1.0
    else:
        fH = 0.0
    if turn20_avg < 0.20 and fH > 1:
        fH = 1.0
    # I ATR收敛 10
    fI = 10.0 if atr_ratio <= 0.60 else (8.0 if atr_ratio <= 0.75 else (5.0 if atr_ratio <= 0.90 else 2.0))
    # J 收益率波动收敛 5
    fJ = 5.0 if vol_ratio <= 0.70 else (4.0 if vol_ratio <= 0.85 else (2.0 if vol_ratio <= 1.00 else 1.0))
    # K 换手率历史分位 5
    fK = 5.0 if turn_pctile <= 0.25 else (4.0 if turn_pctile <= 0.40 else (3.0 if turn_pctile <= 0.60 else (1.0 if turn_pctile <= 0.80 else 0.0)))
    # L 异常放量次数 3
    fL = 3.0 if abnormal_vol_count == 0 else (2.0 if abnormal_vol_count == 1 else (1.0 if abnormal_vol_count == 2 else 0.0))
    # M 涨停及龙虎榜频次 2
    fM = 2.0 if event_count20 == 0 else (1.0 if event_count20 == 1 else 0.0)
    if coverage < 20:
        fM = 0.0
    # N 同样的20日总量比，抛压加重与减弱应有不同评分。中性变化为2分，无方向时不加分。
    early = _down_share(ret20[:10], vols[-20:-10])
    recent = _down_share(ret20[10:], vols[-10:])
    decay = early - recent if early is not None and recent is not None else None
    level_points = 4.0 if down_up_vol <= 0.60 else (3.5 if down_up_vol <= 0.70 else (2.5 if down_up_vol <= 0.85 else 1.5))
    trend_points = 2.0 * (1.0 + decay) if decay is not None else 0.0
    fN = round(level_points + trend_points, 1)
    # O 近期创新低次数 5
    fO = 5.0 if new_low20 == 0 else (3.0 if new_low20 == 1 else (1.0 if new_low20 == 2 else 0.0))
    # P 低点抬高程度 4
    fP = 4.0 if low_rise >= 3.0 else (3.0 if low_rise > 0.0 else (1.0 if low_rise == 0.0 else 0.0))
    # Q 收盘位置强度 3
    fQ = 3.0 if (avg_close_pos10 >= 0.65 or high_close_pos_days >= 4) else (
        2.0 if (avg_close_pos10 >= 0.55 or high_close_pos_days >= 2) else (1.0 if avg_close_pos10 >= 0.45 else 0.0))

    dims = {
        "price_position": round(fA + fB, 1),
        "range_consolidation": round(fC + fD + fE, 1),
        "volume_shrink": round(fF + fG + fH, 1),
        "volatility_convergence": round(fI + fJ, 1),
        "low_attention": round(fK + fL + fM, 1),
        "selling_pressure_decay": round(fN + fO + fP + fQ, 1),
    }
    factor_points = {"A": fA, "B": fB, "C": fC, "D": fD, "E": fE, "F": fF, "G": fG, "H": fH,
                     "I": fI, "J": fJ, "K": fK, "L": fL, "M": fM, "N": fN, "O": fO, "P": fP, "Q": fQ}
    score = round(sum(dims.values()), 1)
    if score >= 85:
        grade, grade_label = "quality", "优质底部整理候选"
    elif score >= 75:
        grade, grade_label = "observe", "底部整理观察"
    elif score >= 65:
        grade, grade_label = "potential", "潜在整理候选"
    else:
        grade, grade_label = "ignore", "暂不关注"

    buy_status = "暂不关注" if grade == "ignore" else "底部整理·持续观察"
    vr20_today = vols[idx] / (sum(vols[idx-20:idx]) / 20.0)
    pressure_note = "下跌量变化未知"
    if decay is not None:
        direction = "下降" if decay >= 0 else "上升"
        pressure_note = f"下跌量占比{direction} {abs(decay)*100:.1f} 个百分点"
    reasons = [
        f"120日区间位置 {p120*100:.0f}%（相对低位）、20日涨跌 {gain20:+.1f}%",
        f"20日振幅 {range20:.1f}%、偏离MA20 {dev_ma20:.1f}%、20日斜率 {slope20:+.2f}%/日（横盘）",
        f"5日/20日量比 {vr5_20:.2f}（量能收缩）、量能CV {vcv20:.2f}、换手比 {turn_ratio:.2f}",
        f"ATR比 {atr_ratio:.2f}（Atr20 {atr20_pct:.2f}% / Atr60 {atr60_pct:.2f}%）、收益波动比 {vol_ratio:.2f}",
        f"换手分位 {turn_pctile*100:.0f}%、异常放量 {abnormal_vol_count} 次、异动 {event_count20} 天，龙虎榜覆盖 {coverage}/20 天",
        f"下跌/上涨量比 {down_up_vol:.2f}，{pressure_note}、20日新低 {new_low20} 次、低点抬高 {low_rise:+.1f}%",
    ]
    return {
        "trade_date": trade_date, "code": code, "name": name,
        "close": round(close, 2), "pct": round((ret20[-1] * 100.0) if ret20 else 0.0, 2),
        "bottom_score": score, "grade": grade, "grade_label": grade_label,
        "buy_status": buy_status, "startup_confirm": 0,
        "startup_reasons": [],
        "sector_code": sc[0] if sc else None, "sector_name": sc[1] if sc else None,
        "dims": dims, "factor_points": factor_points, "reasons": reasons,
        "metrics": {
            "p120": round(p120, 3), "gain20": round(gain20, 2), "range20": round(range20, 2),
            "dev_ma20": round(dev_ma20, 2), "slope20": round(slope20, 3),
            "vr5_20": round(vr5_20, 2), "vcv20": round(vcv20, 2), "turn_ratio": round(turn_ratio, 2),
            "atr_ratio": round(atr_ratio, 2), "atr20_pct": round(atr20_pct, 2), "atr60_pct": round(atr60_pct, 2),
            "vol_ratio": round(vol_ratio, 2), "turn_pctile": round(turn_pctile, 3),
            "abnormal_vol_count": abnormal_vol_count, "limit_up_count20": limit_up_count20,
            "lhb_count20": int(lhb_count20 or 0), "abnormal_swing_count20": abnormal_swing_count20,
            "event_count20": event_count20, "down_up_vol": round(down_up_vol, 2),
            "new_low20": new_low20, "new_low10": new_low10, "low_rise": round(low_rise, 2),
            "avg_close_pos10": round(avg_close_pos10, 3), "high_close_pos_days": high_close_pos_days,
            "close_pos_today": round(close_pos_today, 3),
            "setup_date": trade_date, "factor_version": BOTTOM_VERSION, "lhb_coverage20": coverage,
            "pressure_decay_pp": round(decay * 100, 2) if decay is not None else None,
            "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2),
            "ma20_slope10": round(ma20_slope10, 2), "vr20_today": round(vr20_today, 2),
            "avg_turn20": round(turn20_avg, 2), "avg_amt20": round(avg_amt20, 0),
            "factor_points": factor_points,
        },
    }


def _score_bottom_stock(code: str, name: str, trade_date: str, bars: Sequence[tuple[Any, ...]],
                        idx: int, lhb_days: set[str] | None, sector_metrics: Mapping[str, Mapping[str, Any]],
                        sector_map: Mapping[str, tuple[str, str]], *,
                        limit_days: set[str] | None = None,
                        lhb_complete: set[str] | None = None, calendar: Sequence[str] | None = None,
                        previous_eligible: bool = True, member_pct: float | None = None) -> dict[str, Any] | None:
    """整理评分和放量突破分属两个交易日。没有前一日合格形态时只评估当天整理。"""
    if idx < 119 or idx >= len(bars) or bars[idx][0] != trade_date:
        return None
    bars = bars[max(0, idx-120):idx+1]
    if calendar is not None and [b[0] for b in bars[-120:]] != list(calendar[-120:]):
        return None
    limit_days = limit_days or set()
    lhb_complete = lhb_complete or set()
    lhb_days = lhb_days or set()
    _, o, high, low, close, _, volume, amount = bars[-1]
    if any(safe_float(v) is None or float(v) <= 0 for v in (o, high, low, close, volume, amount)):
        return None
    if not low <= min(o, close) <= max(o, close) <= high:
        return None
    sc = sector_map.get(code)
    sector = sector_metrics.get(sc[0], {}) if sc else {}
    # 板块联动不能由信号股自身拉动。独立传入的板块基准可直接用其均值。
    count = sector.get("member_count")
    peers = safe_float(sector.get("avg_pct"))
    if count is not None:
        peers = ((sector["sum_pct"] - member_pct) / (count - 1)
                 if count > 1 and member_pct is not None else None)
    sector_sync = peers is not None and peers > 0
    can_confirm = (previous_eligible and len(bars) == 121 and sector_sync and high > low
                   and (calendar is None or (len(calendar) >= 121 and bars[0][0] == calendar[-121]))
                   and close > o and (close-low)/(high-low) >= 0.7 and (high-close)/high < 0.06)
    if can_confirm and all(safe_float(b[2]) and safe_float(b[4]) and safe_float(b[6]) for b in bars[-21:-1]):
        prior = bars[-21:-1]
        mean_volume = sum(b[6] for b in prior) / 20
        ratio = volume / mean_volume if mean_volume > 0 else 0
        # MA5 今日上升等价于今日收盘超过5日前收盘。
        if (close > max(b[2] for b in prior) and 1.3 <= ratio <= 1.8 and close > bars[-6][4]
                and close > sum(b[4] for b in bars[-20:]) / 20):
            setup = _score_bottom_setup(code, name, bars[:-1], sector_map, limit_days, lhb_days, lhb_complete)
            if setup and prior[-1][4] >= 1.0 and setup["bottom_score"] >= 65:
                setup.update(trade_date=trade_date, close=round(close, 2),
                             pct=round((close / prior[-1][4] - 1) * 100, 2), startup_confirm=1,
                             buy_status="启动确认信号（待次日确认）", startup_reasons=[
                                 "收盘突破此前20日最高价", f"成交量为此前20日均量的{ratio:.2f}倍",
                                 f"收盘位置{(close-low)/(high-low):.0%}", f"板块参照涨幅{peers:+.2f}%",
                                 "MA5较昨日上升", "阳线收于MA20上方且上影较短"])
                setup["metrics"].update(vr20_today=round(ratio, 2), close_pos_today=round((close-low)/(high-low), 3),
                                        sector_sync=True, peer_pct=round(peers, 2))
                return setup
    result = _score_bottom_setup(code, name, bars[-120:], sector_map, limit_days, lhb_days, lhb_complete)
    if result:
        result["metrics"].update(sector_sync=sector_sync, peer_pct=peers)
    return result


def _screen_one_date(snapshot: Mapping[str, Any], date_index: dict[str, int], di: int,
                     market_metrics: Sequence[Mapping[str, Any]], sector_metrics: Sequence[Mapping[str, Mapping[str, Any]]],
                     seat_counts: Mapping[str, int], dates: Sequence[str]) -> dict[str, Any]:
    d = dates[di]
    market = market_metrics[di]
    sector_m = sector_metrics[di]
    status_map = _load_status_for_date(snapshot["db_path"], d)
    prior_status = _load_status_for_date(snapshot["db_path"], dates[di-1]) if di else {}
    market_dates = snapshot.get("bottom_calendar", dates)
    end = bisect.bisect_right(market_dates, d)
    calendar = market_dates[max(0, end-121):end]
    basic = snapshot["basic"]
    bars_by_code = snapshot["bars_by_code"]
    pos_by_code = snapshot["pos_by_code"]
    limit_set = snapshot["limit_set"]
    sector_map = snapshot["sector_map"]
    seat_by_date_code = snapshot["seat_by_date_code"]
    lhb_by_date = snapshot["lhb_by_date"]
    # 近5个交易日席位与龙虎榜集合
    window_seat: dict[str, list[dict[str, Any]]] = defaultdict(list)
    recent_lhb: set[str] = set()
    recent_lhb20: set[str] = set()
    lhb_days: dict[str, set[str]] = defaultdict(set)
    for back in range(21):
        j = di - back
        if j < 0:
            break
        dd = dates[j]
        for lc in lhb_by_date.get(dd, set()):
            if back < 20:
                recent_lhb20.add(lc)
            lhb_days[lc].add(dd)
    for back in range(5):
        j = di - back
        if j < 0:
            break
        dd = dates[j]
        for code, rows in seat_by_date_code.get(dd, {}).items():
            window_seat[code].extend(rows)
        recent_lhb.update(lhb_by_date.get(dd, set()))

    results: list[dict[str, Any]] = []
    bottom_all: list[dict[str, Any]] = []
    bottom_bars_by_code = snapshot.get("bottom_bars_by_code") or {}
    bottom_pos_by_code = snapshot.get("bottom_pos_by_code") or {}
    universe_count = 0
    unknown_st = 0
    for code, bars in bars_by_code.items():
        if not _is_main_board(code):
            continue
        bi = basic.get(code)
        status = status_map.get(code)
        if snapshot.get("has_status_history") and (status is None or status[1] is None):
            if di in pos_by_code[code]:
                unknown_st += 1
            continue
        if not _eligible_stock(code, bi, status, d):
            continue
        name = (status[0] if status else None) or bi["name"]
        pos = pos_by_code[code]
        i = pos.get(di)
        if i is None or i < 20:
            continue
        b = bars[i]
        close = safe_float(b[4])
        if close is None or close < 1.0:
            continue
        # 需要至少20个交易日前数据
        universe_count += 1
        try:
            res = _score_one_stock(
                code, name, d, bars, i, snapshot, market, sector_m, sector_map,
                window_seat, recent_lhb, seat_counts, snapshot["seat_by_code_date"], dates, di,
                recent_lhb20=recent_lhb20)
        except Exception:  # noqa: BLE001 - 其他模型异常不影响整理评分
            pass
        else:
            results.append(res)
        try:
            bb = bottom_bars_by_code.get(code)
            bpos = bottom_pos_by_code.get(code)
            bidx = bpos.get(d) if bpos else None
            if bb and bidx is not None and bidx >= 119 and len(calendar) >= 120:
                prev = prior_status.get(code)
                prior_ok = bool(prev and prev[1] == 0 and prev[4] == "normal"
                                and _eligible_stock(code, bi, prev, dates[di-1]))
                bres = _score_bottom_stock(
                    code, name, d, bb, bidx, lhb_days[code], sector_m, sector_map,
                    limit_days={dates[j] for j in range(di-20, di+1) if (code, j) in limit_set},
                    lhb_complete=snapshot.get("lhb_complete"),
                    calendar=calendar, previous_eligible=prior_ok, member_pct=safe_float(b[5]))
                if bres is not None:
                    bottom_all.append(bres)
        except (ValueError, TypeError, ArithmeticError):
            continue

    launch_pool = sorted([x for x in results if x["start_score"] >= 60.0],
                         key=lambda x: (-x["start_score"], -x["top_risk_score"], x["code"]))[:25]
    risk_pool = sorted([x for x in results if x["top_risk_score"] >= 45.0],
                       key=lambda x: (-x["top_risk_score"], -x["start_score"], x["code"]))[:25]
    launch_codes = {x["code"] for x in launch_pool}
    risk_codes = {x["code"] for x in risk_pool}
    union_codes = launch_codes | risk_codes
    selected = [x for x in results if x["code"] in union_codes]
    selected.sort(key=lambda x: (-max(x["start_score"], x["top_risk_score"]), x["code"]))
    for x in selected:
        x["is_launch"] = 1 if x["code"] in launch_codes else 0
        x["is_risk"] = 1 if x["code"] in risk_codes else 0
    bottom_all.sort(key=lambda x: (-x["bottom_score"], x["code"]))
    eligible_bottom = [x for x in bottom_all if x.get("grade") != "ignore"]
    bottom_picks = eligible_bottom[:30]
    # 独立启动确认信号若落在前30名之外，也一并保留，避免漏掉启动信号
    picked_codes = {x["code"] for x in bottom_picks}
    for x in eligible_bottom[30:]:
        if x.get("startup_confirm") and x["code"] not in picked_codes and len(bottom_picks) < 40:
            bottom_picks.append(x)
            picked_codes.add(x["code"])
    return {
        "trade_date": d, "market": market, "universe_count": universe_count,
        "launch_count": len(launch_pool), "risk_count": len(risk_pool),
        "signal_count": len(selected), "signals": selected,
        "bottom_count": len(bottom_all), "bottom_signals": bottom_picks, "unknown_st": unknown_st,
        "all_results": results,
    }


# ------------------------------------------------------------------ screen / backfill / storage
def _save_screen_result(conn: sqlite3.Connection, result: Mapping[str, Any], generated_at: str) -> None:
    d = result["trade_date"]
    with conn:
        conn.execute("DELETE FROM hot_money_signals WHERE trade_date=?", (d,))
        rows = []
        for s in result.get("signals") or []:
            hm_score = s.get("hot_money_score")
            rows.append((
                d, s["code"], s["name"], s.get("close"), s.get("pct"), s.get("start_score"),
                s.get("top_risk_score"), hm_score, s.get("signal"), s.get("signal_label"),
                s.get("stage"), s.get("confidence"), s.get("seat_status"), 1 if s.get("seat_known") else 0,
                s.get("sector_code"), s.get("sector_name"), int(s.get("is_launch", 0)), int(s.get("is_risk", 0)),
                json.dumps(s.get("launch_dims") or {}, ensure_ascii=False),
                json.dumps(s.get("risk_dims") or {}, ensure_ascii=False),
                json.dumps({"score": hm_score, **((s.get("hm_detail") or {}))}, ensure_ascii=False),
                json.dumps({"launch": s.get("launch_reasons") or [], "risk": s.get("risk_reasons") or []},
                           ensure_ascii=False),
                json.dumps(s.get("metrics") or {}, ensure_ascii=False),
                generated_at,
            ))
        if rows:
            conn.executemany(
                "INSERT OR REPLACE INTO hot_money_signals "
                "(trade_date, stock_code, stock_name, close, pct_change, start_score, top_risk_score, "
                " hot_money_score, signal, signal_label, stage, confidence, seat_status, seat_known, "
                " sector_code, sector_name, is_launch, is_risk, launch_json, risk_json, hm_json, "
                " reasons_json, metrics_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rows)
        m = result.get("market") or {}
        conn.execute("DELETE FROM bottom_candidates WHERE trade_date=?", (d,))
        b_rows = []
        for b in result.get("bottom_signals") or []:
            b_rows.append((d, b["code"], b["name"], b.get("close"), b.get("pct"), b["bottom_score"],
                           b.get("grade"), b.get("grade_label"), b.get("buy_status"),
                           int(b.get("startup_confirm") or 0),
                           json.dumps(b.get("startup_reasons") or [], ensure_ascii=False),
                           b.get("sector_code"), b.get("sector_name"),
                           json.dumps(b.get("dims") or {}, ensure_ascii=False),
                           json.dumps(b.get("reasons") or [], ensure_ascii=False),
                           json.dumps(b.get("metrics") or {}, ensure_ascii=False), generated_at))
        if b_rows:
            conn.executemany(
                "INSERT OR REPLACE INTO bottom_candidates(trade_date, stock_code, stock_name, close, pct_change, "
                "bottom_score, grade, grade_label, buy_status, startup_confirm, startup_reasons_json, "
                "sector_code, sector_name, dims_json, reasons_json, metrics_json, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", b_rows)
        b_scores = [float(x[5]) for x in b_rows]
        conn.execute(
            "INSERT OR REPLACE INTO bottom_runs(trade_date, generated_at, universe_count, qualified_count, "
            "picked_count, avg_score, meta_json) VALUES (?,?,?,?,?,?,?)",
            (d, generated_at, int(result.get("universe_count", 0)), int(result.get("bottom_count", 0)),
             len(b_rows), round(sum(b_scores) / len(b_scores), 1) if b_scores else None,
             json.dumps({"weights": BOTTOM_WEIGHTS, "version": BOTTOM_VERSION,
                         "unknown_st": result.get("unknown_st", 0)}, ensure_ascii=False)))
        conn.execute(
            "INSERT OR REPLACE INTO model_runs(trade_date, model_version, generated_at, market_stage, "
            "market_sentiment_score, market_json, universe_count, launch_count, risk_count, signal_count, meta_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (d, MODEL_VERSION, generated_at, m.get("stage"), m.get("sentiment_score"),
             json.dumps(m, ensure_ascii=False), int(result.get("universe_count", 0)),
             int(result.get("launch_count", 0)), int(result.get("risk_count", 0)),
             int(result.get("signal_count", 0)),
             json.dumps({"model_version": MODEL_VERSION, "weights": {"launch": LAUNCH_WEIGHTS, "risk": RISK_WEIGHTS}},
                        ensure_ascii=False)))


class _SeatRolling:
    """按交易日维护过去60个交易日各席位出现次数（不含当日），严格避免未来信息。"""

    def __init__(self, dates: Sequence[str], seat_by_date_code: Mapping[str, Mapping[str, list[dict[str, Any]]]],
                 start_di: int, window: int = 60):
        self.dates = dates
        self.seat_by_date_code = seat_by_date_code
        self.window = window
        self.counts: Counter[str] = Counter()
        self.day_counts: dict[str, Counter[str]] = {}

    def _day_counter(self, d: str) -> Counter[str]:
        c = self.day_counts.get(d)
        if c is None:
            c = Counter()
            seen: set[tuple[str, str]] = set()
            for code, rows in (self.seat_by_date_code.get(d) or {}).items():
                for r in rows:
                    k = (r["stock_code"], r["seat_code"])
                    if k in seen:
                        continue
                    seen.add(k)
                    c[r["seat_code"]] += 1
            self.day_counts[d] = c
        return c

    def prime_before(self, di: int) -> None:
        for j in range(max(0, di - self.window), di):
            self.counts.update(self._day_counter(self.dates[j]))

    def advance(self, di: int) -> None:
        # 从 di-1 窗口切换到 di 窗口：加入 di-1，移除 di-1-window
        if di - 1 >= 0:
            self.counts.update(self._day_counter(self.dates[di - 1]))
        old = di - 1 - self.window
        if old >= 0:
            for k, v in self._day_counter(self.dates[old]).items():
                nv = self.counts.get(k, 0) - v
                if nv <= 0:
                    self.counts.pop(k, None)
                else:
                    self.counts[k] = nv


def _run_dates(settings: Any, dates_to_run: Sequence[str]) -> list[dict[str, Any]]:
    snapshot = _load_main_snapshot(settings)
    dates = snapshot["dates"]
    date_index = snapshot["date_index"]
    if not dates:
        return []
    market_metrics = _precompute_market(snapshot)
    sector_metrics = _precompute_sectors(snapshot)
    indices = sorted(date_index[d] for d in dates_to_run if d in date_index)
    if not indices:
        return []
    start_di = indices[0]
    rolling = _SeatRolling(dates, snapshot["seat_by_date_code"], start_di)
    rolling.prime_before(start_di)
    conn = connect_hot_behavior(settings)
    results: list[dict[str, Any]] = []
    try:
        generated_at = now_iso()
        for n, di in enumerate(indices):
            if di > start_di or n > 0:
                rolling.advance(di)
            res = _screen_one_date(snapshot, date_index, di, market_metrics, sector_metrics,
                                   rolling.counts, dates)
            _save_screen_result(conn, res, generated_at)
            res_light = {k: v for k, v in res.items() if k != "all_results"}
            results.append(res_light)
        _set_meta(conn, "model_version", MODEL_VERSION, generated_at)
        _set_meta(conn, "last_screen_at", generated_at, generated_at)
        _set_meta(conn, "data_stats", snapshot.get("data_stats") or {}, generated_at)
    finally:
        conn.close()
    return results


def run_hot_behavior_for_date(settings: Any, trade_date: str, *, collect_new: bool = True) -> dict[str, Any]:
    """每日运行：可先抓取当日龙虎榜/席位，再计算两套模型并保存当日信号。"""
    hb = connect_hot_behavior(settings)
    try:
        lhb_count = hb.execute("SELECT COUNT(*) FROM lhb_records WHERE trade_date=?", (trade_date,)).fetchone()[0]
        seat_status = hb.execute("SELECT status FROM seat_fetches WHERE trade_date=?", (trade_date,)).fetchone()
    finally:
        hb.close()
    # 仅对近期交易日尝试联网补抓龙虎榜/席位；历史回填日期不触发网络请求（由 seats 阶段统一采集）
    try:
        recent_enough = date.fromisoformat(trade_date) >= (date.today() - timedelta(days=14))
    except Exception:  # noqa: BLE001
        recent_enough = False
    if collect_new and recent_enough:
        if not lhb_count:
            try:
                fetch_and_save_lhb_date(settings, trade_date, retries=2)
            except Exception:  # noqa: BLE001 - 龙虎榜抓取失败不阻塞模型（席位按未知处理）
                pass
        if not seat_status or seat_status[0] not in ("ok", "partial"):
            try:
                fetch_and_save_seat_date(settings, trade_date, timeout=15.0, retries=1)
                refresh_seat_profiles(settings)
            except Exception:  # noqa: BLE001
                pass
    # 行业板块映射由 `--stage sectors` 定期刷新；每日筛选仅读本地映射，缺失时回退主库/中性处理，避免联网阻塞
    res = _run_dates(settings, [trade_date])
    if not res:
        raise ValueError(f"主数据库中没有交易日 {trade_date} 的行情数据，无法运行游资行为模型")
    return res[0]


def backfill_hot_behavior(settings: Any, *, lookback_days: int = 90,
                          progress_callback: Any = None) -> dict[str, Any]:
    """按主库现有交易日回填模型信号（仅使用当日及之前数据）。"""
    sync_lhb_from_hot_money(settings)
    snapshot = _load_main_snapshot(settings)
    dates = snapshot["dates"]
    if not dates:
        return {"days": 0, "signals": 0, "latest_date": None}
    start_idx = min(20, max(0, len(dates) - 1))
    selected = dates[start_idx:][-max(1, int(lookback_days)):]
    market_metrics = _precompute_market(snapshot)
    sector_metrics = _precompute_sectors(snapshot)
    date_index = snapshot["date_index"]
    indices = [date_index[d] for d in selected]
    start_di = indices[0]
    rolling = _SeatRolling(dates, snapshot["seat_by_date_code"], start_di)
    rolling.prime_before(start_di)
    conn = connect_hot_behavior(settings)
    generated_at = now_iso()
    days = signals = 0
    done_dates: list[str] = []
    try:
        for n, di in enumerate(indices):
            if di > start_di or n > 0:
                rolling.advance(di)
            res = _screen_one_date(snapshot, date_index, di, market_metrics, sector_metrics,
                                   rolling.counts, dates)
            _save_screen_result(conn, res, generated_at)
            days += 1
            signals += int(res["signal_count"])
            done_dates.append(res["trade_date"])
            if progress_callback:
                try:
                    progress_callback(res["trade_date"], n + 1, len(indices), res["signal_count"],
                                      res["launch_count"], res["risk_count"])
                except Exception:  # noqa: BLE001
                    pass
        with conn:
            _set_meta(conn, "model_version", MODEL_VERSION, generated_at)
            _set_meta(conn, "last_screen_at", generated_at, generated_at)
            _set_meta(conn, "last_backfill_at", generated_at, generated_at)
            _set_meta(conn, "data_stats", snapshot.get("data_stats") or {}, generated_at)
            _set_meta(conn, "sector_updated_at",
                      conn.execute("SELECT COALESCE(MAX(updated_at), '') FROM stock_sector").fetchone()[0], generated_at)
    finally:
        conn.close()
    return {"days": days, "signals": signals, "dates": done_dates,
            "latest_date": done_dates[-1] if done_dates else None, "generated_at": generated_at}


def export_hot_behavior_csv(settings: Any, trade_date: str | None = None) -> str:
    import csv
    import io
    payload = load_hot_behavior_payload(settings)
    dates = [trade_date] if trade_date else list(payload.get("dates") or [])
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["交易日", "股票代码", "股票名称", "收盘价", "涨跌幅%", "启动评分", "顶部风险评分",
                "游资参与评分", "阶段", "综合信号", "置信度", "席位状态", "板块",
                "启动观察理由", "顶部风险理由", "次日收益%", "5日收益%", "10日收益%", "10日MFE%", "10日MAE%"])
    all_sig = payload.get("signals_by_date") or {}
    for d in dates:
        for s in all_sig.get(d, []):
            w.writerow([d, s.get("code"), s.get("name"), s.get("close"), s.get("pct"),
                        s.get("start_score"), s.get("top_risk_score"), s.get("hot_money_score"),
                        s.get("stage"), s.get("signal_label"), s.get("confidence"),
                        s.get("seat_status"), s.get("sector_name"),
                        "；".join(s.get("launch_reasons") or []), "；".join(s.get("risk_reasons") or []),
                        s.get("f1"), s.get("f5"), s.get("f10"), s.get("mfe10"), s.get("mae10")])
    return buf.getvalue()


# ------------------------------------------------------------------ payload for website / backtest stats
def _stat_block(values: Sequence[Any]) -> dict[str, Any]:
    xs = [float(v) for v in values if safe_float(v) is not None]
    if not xs:
        return {"n": 0, "avg": None, "median": None, "win_pct": None}
    return {
        "n": len(xs),
        "avg": round(sum(xs) / len(xs), 2),
        "median": round(median(xs), 2),
        "win_pct": round(sum(1 for x in xs if x > 0) / len(xs) * 100, 1),
    }


def _group_stats(signals: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    n = len(signals)
    tradable = [s for s in signals if s.get("next_tradable") is not None]
    return {
        "n": n,
        "f1": _stat_block([s.get("f1") for s in signals]),
        "f5": _stat_block([s.get("f5") for s in signals]),
        "f10": _stat_block([s.get("f10") for s in signals]),
        "mfe10": _stat_block([s.get("mfe10") for s in signals]),
        "mae10": _stat_block([s.get("mae10") for s in signals]),
        "next_tradable_pct": round(sum(1 for s in tradable if s.get("next_tradable")) / len(tradable) * 100, 1) if tradable else None,
        "down_prob_f5": round(sum(1 for s in signals if s.get("f5") is not None and float(s["f5"]) < 0) /
                              max(1, len([s for s in signals if s.get("f5") is not None])) * 100, 1) if any(s.get("f5") is not None for s in signals) else None,
    }


def _empty_hot_behavior_payload() -> dict[str, Any]:
    return {
        "empty": True,
        "meta": {
            "model_name": MODEL_NAME, "version": MODEL_VERSION, "generated_at": None,
            "description": "游资行为识别 + 题材强度 + 量价结构 + 趋势拐点双模型（研究方案 V1.0）",
            "launch_dimensions": LAUNCH_DIMENSIONS, "risk_dimensions": RISK_DIMENSIONS,
            "launch_weights": LAUNCH_WEIGHTS, "risk_weights": RISK_WEIGHTS,
            "launch_levels": LAUNCH_LEVELS, "risk_levels": RISK_LEVELS,
            "lifecycle_stages": LIFECYCLE_STAGES, "signal_rules": SIGNAL_RULES,
            "method_notes": METHOD_NOTES, "data_stats": {}, "seat_summary": {},
        },
        "dates": [], "runs": [], "signals_by_date": {}, "total_signals": 0, "total_days": 0,
        "latest_date": None, "performance": {}, "seat_summary": {}, "market_history": [],
    }


def load_hot_behavior_payload(settings: Any) -> dict[str, Any]:
    path = hot_behavior_db_path(settings)
    if not path.exists():
        return _empty_hot_behavior_payload()
    try:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.executescript(HOT_BEHAVIOR_SCHEMA)
            runs = [dict(r) for r in conn.execute(
                "SELECT * FROM model_runs ORDER BY trade_date DESC").fetchall()]
            if not runs:
                return _empty_hot_behavior_payload()
            sig_rows = [dict(r) for r in conn.execute(
                "SELECT * FROM hot_money_signals ORDER BY trade_date DESC, "
                "CASE WHEN start_score >= top_risk_score THEN start_score ELSE top_risk_score END DESC").fetchall()]
            meta_rows = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM model_meta")}
            profiles = [dict(r) for r in conn.execute(
                "SELECT * FROM seat_profiles ORDER BY appearances DESC LIMIT 12").fetchall()]
            perf_rows = {r["seat_code"]: dict(r) for r in conn.execute(
                "SELECT * FROM seat_performance WHERE window_days=5").fetchall()}
            seat_total = conn.execute("SELECT COUNT(*) FROM seat_profiles").fetchone()[0]
            seat_active = conn.execute(
                "SELECT COUNT(*) FROM seat_profiles WHERE category IN ('活跃营业部','机构席位','互联互通席位')").fetchone()[0]
            seat_dates = conn.execute("SELECT COUNT(DISTINCT trade_date) FROM lhb_seat_trades").fetchone()[0]
            seat_latest = conn.execute("SELECT MAX(trade_date) FROM lhb_seat_trades").fetchone()[0]
            seat_rows = conn.execute("SELECT COUNT(*) FROM lhb_seat_trades").fetchone()[0]
        finally:
            conn.close()

        signals_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in sig_rows:
            try:
                launch_dims = json.loads(r.get("launch_json") or "{}")
            except Exception:  # noqa: BLE001
                launch_dims = {}
            try:
                risk_dims = json.loads(r.get("risk_json") or "{}")
            except Exception:  # noqa: BLE001
                risk_dims = {}
            try:
                hm_detail = json.loads(r.get("hm_json") or "{}")
            except Exception:  # noqa: BLE001
                hm_detail = {}
            try:
                reasons = json.loads(r.get("reasons_json") or "{}")
            except Exception:  # noqa: BLE001
                reasons = {}
            try:
                metrics = json.loads(r.get("metrics_json") or "{}")
            except Exception:  # noqa: BLE001
                metrics = {}
            start_score = r.get("start_score") or 0.0
            risk_score = r.get("top_risk_score") or 0.0
            signals_by_date[r["trade_date"]].append({
                "id": f"{r['trade_date']}-{r['stock_code']}", "date": r["trade_date"],
                "code": r["stock_code"], "name": r.get("stock_name"),
                "close": r.get("close"), "pct": r.get("pct_change"),
                "start_score": start_score, "top_risk_score": risk_score,
                "hot_money_score": r.get("hot_money_score"),
                "signal": r.get("signal"), "signal_label": r.get("signal_label"),
                "stage": r.get("stage"), "confidence": r.get("confidence"),
                "seat_status": r.get("seat_status"), "seat_known": bool(r.get("seat_known")),
                "sector_code": r.get("sector_code"), "sector_name": r.get("sector_name"),
                "is_launch": bool(r.get("is_launch")), "is_risk": bool(r.get("is_risk")),
                "launch_dims": launch_dims, "risk_dims": risk_dims, "hm_detail": hm_detail,
                "launch_reasons": reasons.get("launch") or [], "risk_reasons": reasons.get("risk") or [],
                "launch_level": _launch_level(float(start_score))["label"],
                "risk_level": _risk_level(float(risk_score))["label"],
                "metrics": metrics,
            })
        _attach_forward_metrics(signals_by_date, Path(settings.db_path))

        all_signals = [s for lst in signals_by_date.values() for s in lst]
        launch_all = [s for s in all_signals if s.get("is_launch")]
        risk_all = [s for s in all_signals if s.get("is_risk")]
        performance = {
            "launch": {
                "all": _group_stats(launch_all),
                "strong": _group_stats([s for s in launch_all if s["start_score"] >= 85]),
                "watch": _group_stats([s for s in launch_all if 75 <= s["start_score"] < 85]),
                "potential": _group_stats([s for s in launch_all if 60 <= s["start_score"] < 75]),
            },
            "risk": {
                "all": _group_stats(risk_all),
                "high": _group_stats([s for s in risk_all if s["top_risk_score"] >= 80]),
                "increase": _group_stats([s for s in risk_all if 65 <= s["top_risk_score"] < 80]),
                "divergence": _group_stats([s for s in risk_all if 45 <= s["top_risk_score"] < 65]),
            },
        }

        # 每日运行摘要与市场情绪历史
        enriched_runs: list[dict[str, Any]] = []
        market_history: list[dict[str, Any]] = []
        for r in runs:
            d = r["trade_date"]
            try:
                market = json.loads(r.get("market_json") or "{}")
            except Exception:  # noqa: BLE001
                market = {}
            day_sig = signals_by_date.get(d, [])
            day_launch = [s for s in day_sig if s.get("is_launch")]
            day_risk = [s for s in day_sig if s.get("is_risk")]
            enriched_runs.append({
                "date": d, "market_stage": r.get("market_stage"),
                "market_sentiment": r.get("market_sentiment_score"),
                "universe": r.get("universe_count"), "launch_count": r.get("launch_count"),
                "risk_count": r.get("risk_count"), "signal_count": r.get("signal_count"),
                "generated_at": r.get("generated_at"),
                "launch_stats": _group_stats(day_launch), "risk_stats": _group_stats(day_risk),
            })
            market_history.append({
                "date": d, "stage": market.get("stage"), "sentiment": market.get("sentiment_score"),
                "limit_count": market.get("limit_count"), "broken_rate": market.get("broken_rate"),
                "max_streak": market.get("max_streak"), "amount_ratio": market.get("amount_ratio"),
                "advance_ratio": market.get("advance_ratio"), "avg_pct": market.get("avg_pct"),
            })

        top_seats = []
        for p in profiles:
            pf = perf_rows.get(p["seat_code"]) or {}
            top_seats.append({
                "seat_code": p["seat_code"], "seat_name": p["seat_name"], "category": p["category"],
                "credibility": p["credibility"], "appearances": p["appearances"],
                "buy_appearances": p["buy_appearances"], "sell_appearances": p["sell_appearances"],
                "net_buy_wan": p["net_buy_wan"], "win_rate": pf.get("win_rate"),
                "avg_return_5d": pf.get("avg_return_5d"), "payoff_ratio": pf.get("payoff_ratio"),
                "sample_count": pf.get("sample_count"),
            })
        seat_summary = {
            "profiles": int(seat_total or 0), "active_like": int(seat_active or 0),
            "dates": int(seat_dates or 0), "latest_date": seat_latest, "trades": int(seat_rows or 0),
            "top_seats": top_seats,
        }
        latest = runs[0]
        try:
            latest_market = json.loads(latest.get("market_json") or "{}")
        except Exception:  # noqa: BLE001
            latest_market = {}
        try:
            data_stats = json.loads(meta_rows.get("data_stats") or "{}")
        except Exception:  # noqa: BLE001
            data_stats = {}
        meta = {
            "model_name": MODEL_NAME, "version": MODEL_VERSION,
            "generated_at": latest.get("generated_at"),
            "description": "A股游资行为与趋势拐点选股模型（研究方案 V1.0）：启动模型A + 顶部风险模型B + 游资参与评分",
            "launch_dimensions": LAUNCH_DIMENSIONS, "risk_dimensions": RISK_DIMENSIONS,
            "launch_weights": LAUNCH_WEIGHTS, "risk_weights": RISK_WEIGHTS,
            "launch_levels": LAUNCH_LEVELS, "risk_levels": RISK_LEVELS,
            "lifecycle_stages": LIFECYCLE_STAGES, "signal_rules": SIGNAL_RULES,
            "method_notes": METHOD_NOTES,
            "data_stats": {**data_stats, **seat_summary,
                           "sector_updated_at": meta_rows.get("sector_updated_at"),
                           "last_backfill_at": meta_rows.get("last_backfill_at")},
            "seat_summary": seat_summary,
            "latest_market": latest_market,
        }
        return {
            "empty": False, "meta": meta,
            "dates": [r["trade_date"] for r in runs],
            "runs": enriched_runs,
            "signals_by_date": {d: signals_by_date.get(d, []) for d in [r["trade_date"] for r in runs]},
            "total_signals": len(all_signals), "total_days": len(runs),
            "latest_date": latest["trade_date"], "performance": performance,
            "seat_summary": seat_summary, "market_history": list(reversed(market_history)),
        }
    except Exception:  # noqa: BLE001 - 模型库损坏时优雅降级
        return _empty_hot_behavior_payload()


# ------------------------------------------------------------------ bottom consolidation payload
def _empty_bottom_payload() -> dict[str, Any]:
    return {
        "empty": True,
        "meta": {
            "model_name": "底部整理选股模型",
            "description": "底部整理：价格横盘、成交量逐渐平稳、市场关注度较低；重点寻找结构改善与观察买点",
            "version": MODEL_VERSION,
            "dimensions": BOTTOM_DIMENSIONS, "weights": BOTTOM_WEIGHTS, "factors": BOTTOM_FACTORS,
            "grades": BOTTOM_GRADES, "criteria": BOTTOM_CRITERIA, "notes": BOTTOM_NOTES,
            "startup_criteria": BOTTOM_STARTUP_CRITERIA,
        },
        "dates": [], "runs": [], "candidates_by_date": {}, "total_candidates": 0,
        "total_days": 0, "latest_date": None, "performance": {}, "latest_market": {},
    }


def load_bottom_payload(settings: Any) -> dict[str, Any]:
    path = hot_behavior_db_path(settings)
    if not path.exists():
        return _empty_bottom_payload()
    try:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.executescript(HOT_BEHAVIOR_SCHEMA)
            runs = [dict(r) for r in conn.execute(
                "SELECT * FROM bottom_runs ORDER BY trade_date DESC").fetchall()]
            if not runs:
                return _empty_bottom_payload()
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM bottom_candidates ORDER BY trade_date DESC, bottom_score DESC, stock_code").fetchall()]
            market_rows = {r["trade_date"]: dict(r) for r in conn.execute(
                "SELECT trade_date, market_stage, market_sentiment_score, market_json FROM model_runs").fetchall()}
        finally:
            conn.close()
        candidates_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            try:
                dims = json.loads(r.get("dims_json") or "{}")
            except Exception:  # noqa: BLE001
                dims = {}
            try:
                reasons = json.loads(r.get("reasons_json") or "[]")
            except Exception:  # noqa: BLE001
                reasons = []
            try:
                metrics = json.loads(r.get("metrics_json") or "{}")
            except Exception:  # noqa: BLE001
                metrics = {}
            try:
                startup_reasons = json.loads(r.get("startup_reasons_json") or "[]")
            except Exception:  # noqa: BLE001
                startup_reasons = []
            candidates_by_date[r["trade_date"]].append({
                "id": f"{r['trade_date']}-{r['stock_code']}", "date": r["trade_date"],
                "code": r["stock_code"], "name": r.get("stock_name"),
                "close": r.get("close"), "pct": r.get("pct_change"),
                "score": r.get("bottom_score"), "grade": r.get("grade"),
                "grade_label": r.get("grade_label"), "buy_status": r.get("buy_status"),
                "startup_confirm": bool(r.get("startup_confirm")),
                "startup_reasons": startup_reasons,
                "sector_code": r.get("sector_code"), "sector_name": r.get("sector_name"),
                "dims": dims, "reasons": reasons, "metrics": metrics,
            })
        calendar = _attach_forward_metrics(candidates_by_date, Path(settings.db_path))
        all_c = [c for lst in candidates_by_date.values() for c in lst]
        try:
            latest_version = json.loads(runs[0].get("meta_json") or "{}").get("version", "legacy")
        except (ValueError, AttributeError):
            latest_version = "legacy"
        current = [r for r in all_c if r["metrics"].get("factor_version", "legacy") == latest_version]
        performance = {
            "all": _group_stats(current),
            "quality": _group_stats([c for c in current if c.get("grade") == "quality"]),
            "observe": _group_stats([c for c in current if c.get("grade") == "observe"]),
            "potential": _group_stats([c for c in current if c.get("grade") == "potential"]),
            "startup": _group_stats([c for c in current if c.get("startup_confirm")]),
        }
        enriched_runs = []
        for r in runs:
            d = r["trade_date"]
            day_c = candidates_by_date.get(d, [])
            try:
                run_meta = json.loads(r.get("meta_json") or "{}")
            except (ValueError, TypeError):
                run_meta = {}
            enriched_runs.append({
                "unknown_st": run_meta.get("unknown_st"),
                "date": d, "universe": r.get("universe_count"), "qualified": r.get("qualified_count"),
                "picked": r.get("picked_count"), "avg_score": r.get("avg_score"),
                "generated_at": r.get("generated_at"),
                "quality_count": sum(1 for c in day_c if c.get("grade") == "quality"),
                "observe_count": sum(1 for c in day_c if c.get("grade") == "observe"),
                "potential_count": sum(1 for c in day_c if c.get("grade") == "potential"),
                "startup_count": sum(1 for c in day_c if c.get("startup_confirm")),
                "stats": _group_stats(day_c),
            })
        latest = runs[0]
        lm = market_rows.get(latest["trade_date"], {})
        try:
            latest_market = json.loads(lm.get("market_json") or "{}")
        except Exception:  # noqa: BLE001
            latest_market = {}
        meta = {
            "model_name": "底部整理选股模型",
            "description": "先识别低位整理，再独立检查下一交易日的量价突破。",
            "version": latest_version,
            "generated_at": latest.get("generated_at"),
            "dimensions": BOTTOM_DIMENSIONS, "weights": BOTTOM_WEIGHTS, "factors": BOTTOM_FACTORS,
            "grades": BOTTOM_GRADES, "criteria": BOTTOM_CRITERIA, "notes": BOTTOM_NOTES,
            "startup_criteria": BOTTOM_STARTUP_CRITERIA,
            "latest_market": {**latest_market, "market_stage": lm.get("market_stage"),
                              "market_sentiment_score": lm.get("market_sentiment_score")},
        }
        return {
            "empty": False, "meta": meta,
            "dates": [r["trade_date"] for r in runs], "runs": enriched_runs,
            "candidates_by_date": {d: candidates_by_date.get(d, []) for d in [r["trade_date"] for r in runs]},
            "review": review_bottom(candidates_by_date, calendar),
            "total_candidates": len(all_c), "total_days": len(runs),
            "latest_date": latest["trade_date"], "performance": performance,
            "latest_market": meta["latest_market"],
        }
    except Exception:  # noqa: BLE001
        return _empty_bottom_payload()


def export_bottom_csv(settings: Any, trade_date: str | None = None) -> str:
    import csv
    import io
    payload = load_bottom_payload(settings)
    dates = [trade_date] if trade_date else list(payload.get("dates") or [])
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["交易日", "股票代码", "股票名称", "收盘价", "涨跌幅%", "底部整理评分", "评级", "启动确认",
                "启动确认理由", "板块", "120日位置", "20日涨跌%", "20日振幅%", "偏离MA20%", "20日斜率%",
                "5日/20日量比", "量能CV", "换手比", "ATR20/ATR60", "收益std20/std60", "换手率120日分位",
                "异常放量次数", "涨停/龙虎榜/异动次数", "下跌/上涨量比", "20日创新低次数", "低点抬高%",
                "近10日收盘位置均值", "20日均换手%", "20日均成交额(元)", "理由",
                "次日收益%", "5日收益%", "10日收益%", "10日MFE%", "10日MAE%",
                "模型版本", "整理评分日", "下跌量占比降幅(百分点)", "20日收益%", "次开至5日%", "次开至10日%", "次开至20日%"])
    for d in dates:
        for c in (payload.get("candidates_by_date") or {}).get(d, []):
            m = c.get("metrics") or {}
            w.writerow([d, c.get("code"), c.get("name"), c.get("close"), c.get("pct"), c.get("score"),
                        c.get("grade_label"), "是" if c.get("startup_confirm") else "否",
                        "；".join(c.get("startup_reasons") or []), c.get("sector_name"),
                        m.get("p120"), m.get("gain20"), m.get("range20"), m.get("dev_ma20"), m.get("slope20"),
                        m.get("vr5_20"), m.get("vcv20"), m.get("turn_ratio"), m.get("atr_ratio"), m.get("vol_ratio"),
                        m.get("turn_pctile"), m.get("abnormal_vol_count"), m.get("event_count20"), m.get("down_up_vol"),
                        m.get("new_low20"), m.get("low_rise"), m.get("avg_close_pos10"),
                        m.get("avg_turn20"), m.get("avg_amt20"),
                        "；".join(c.get("reasons") or []), c.get("f1"), c.get("f5"), c.get("f10"),
                        c.get("mfe10"), c.get("mae10"), m.get("factor_version", "legacy"),
                        m.get("setup_date", d), m.get("pressure_decay_pp"), c.get("f20"),
                        c.get("open5"), c.get("open10"), c.get("open20")])
    return buf.getvalue()


# ------------------------------------------------------------------ bottom history collection (120+ day factors)
def collect_bottom_history(settings: Any, workers: int = 24, force: bool = False,
                           progress_callback: Any = None) -> dict[str, Any]:
    """采集沪深主板非ST股票 2026 年日线历史（同花顺年度线，约230个交易日），
    用于底部整理模型的 120日价格位置、ATR60、120日换手率分布等长期因子；并与主库日线合并。"""
    from collectors.providers import _ths_fetch_last, _ths_fetch_year
    conn = connect_hot_behavior(settings)
    try:
        existing = conn.execute("SELECT COUNT(DISTINCT stock_code) FROM bottom_kline").fetchone()[0]
        if existing >= 2500 and not force:
            return {"status": "skipped", "stocks": existing}
        main = sqlite3.connect(str(settings.db_path), timeout=30.0)
        main.row_factory = sqlite3.Row
        try:
            codes = []
            for r in main.execute("SELECT stock_code, name, board, is_st, is_delisting FROM stock_basic"):
                code = r["stock_code"]
                name = r["name"] or ""
                if not _is_main_board(code) or r["board"] != "主板" or r["is_st"] or r["is_delisting"] or _is_st_name(name):
                    continue
                codes.append(code)
        finally:
            main.close()
        if not codes:
            return {"status": "failed", "stocks": 0, "error": "主库没有主板股票"}

        def _worker(code: str) -> tuple[str, list[dict[str, Any]], str | None]:
            try:
                rows = _ths_fetch_year(code, "01", 2026, 1, 0.2)
                if len(rows) < 60:
                    rows = _ths_fetch_last(code, "01", 1, 0.2)
                return code, rows, None
            except Exception as exc:  # noqa: BLE001
                try:
                    rows = _ths_fetch_last(code, "01", 1, 0.2)
                    return code, rows, None
                except Exception as exc2:  # noqa: BLE001
                    return code, [], f"{type(exc).__name__}: {exc}; retry:{type(exc2).__name__}: {exc2}"

        ts = now_iso()
        inserted = failed = 0
        failed_codes: list[str] = []
        batch: list[tuple[Any, ...]] = []
        with ThreadPoolExecutor(max_workers=max(1, int(workers))) as ex:
            futs = {ex.submit(_worker, code): code for code in codes}
            done = 0
            for fut in as_completed(futs):
                code, rows, err = fut.result()
                done += 1
                if rows:
                    for r in rows:
                        batch.append((code, r["trade_date"], r.get("open"), r.get("high"), r.get("low"),
                                      r.get("close"), r.get("volume_shares"), r.get("amount_yuan"),
                                      r.get("turnover_rate_pct"), "ths:2026", ts))
                else:
                    failed += 1
                    failed_codes.append(code)
                if len(batch) >= 20000:
                    with conn:
                        conn.executemany(
                            "INSERT OR REPLACE INTO bottom_kline(stock_code, trade_date, open, high, low, close, "
                            "volume, amount, turnover_rate_pct, source, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
                    inserted += len(batch)
                    batch.clear()
                if progress_callback and (done % 100 == 0 or done == len(codes)):
                    try:
                        progress_callback(done, len(codes), code, len(rows), failed)
                    except Exception:  # noqa: BLE001
                        pass
        if batch:
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO bottom_kline(stock_code, trade_date, open, high, low, close, "
                    "volume, amount, turnover_rate_pct, source, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)", batch)
            inserted += len(batch)
        # 主库日线覆盖（更权威的近年窗口，含最新交易日 2026-12-16）
        main = sqlite3.connect(str(settings.db_path), timeout=30.0)
        main.row_factory = sqlite3.Row
        try:
            code_set = set(codes)
            overlay = []
            ts2 = now_iso()
            for r in main.execute(
                    "SELECT stock_code, trade_date, open, high, low, close, volume_shares, amount_yuan, turnover_rate_pct "
                    "FROM stock_daily_adjusted"):
                if r["stock_code"] not in code_set:
                    continue
                overlay.append((r["stock_code"], r["trade_date"], r["open"], r["high"], r["low"], r["close"],
                                r["volume_shares"], r["amount_yuan"], r["turnover_rate_pct"],
                                "main:stock_daily_adjusted", ts2))
            with conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO bottom_kline(stock_code, trade_date, open, high, low, close, "
                    "volume, amount, turnover_rate_pct, source, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)", overlay)
                _set_meta(conn, "bottom_history_updated_at", ts2, ts2)
                _set_meta(conn, "bottom_history_stats", {
                    "stocks": len(codes), "rows_ths": inserted, "rows_main_overlay": len(overlay),
                    "failed": failed, "failed_codes_sample": failed_codes[:10],
                }, ts2)
        finally:
            main.close()
        total_stocks = conn.execute("SELECT COUNT(DISTINCT stock_code) FROM bottom_kline").fetchone()[0]
        total_rows = conn.execute("SELECT COUNT(*) FROM bottom_kline").fetchone()[0]
        return {"status": "ok", "stocks": total_stocks, "rows": total_rows,
                "rows_ths": inserted, "failed": failed, "failed_codes_sample": failed_codes[:10]}
    finally:
        conn.close()
