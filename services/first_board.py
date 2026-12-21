# -*- coding: utf-8 -*-
"""首板因子实验室：GitHub 高星开源因子 + A 股首板晋级潜力评分。

可信度设计（2026-12-17 调研快照）：
- 因子定义优先采用高星、许可证清晰的开源项目，并在 payload/meta 中标注来源与星标：
  * microsoft/qlib（约 51k stars，MIT）：Alpha158 因子族（KMID/KLEN/KSFT/ROC/MA/STD/RSQR/RSV/RSI 近似等）
  * akfamily/akshare（约 24k stars，MIT）：A 股基础信息与官方交易所字段口径校验
  * myhhub/stock（约 16k stars，Apache-2.0）：突破平台、放量上涨、技术指标选股思路参考
  * TA-Lib/ta-lib-python（约 13k stars，BSD-2-Clause）：RSI/MACD/ATR/KDJ 标准技术指标定义
  * 1nchaos/adata（约 5.5k stars，Apache-2.0）：A 股数据字段口径交叉验证
  * bukosabino/ta（约 5.3k stars，MIT）：技术指标窗口口径参考
- 低星垂直仓库（first-board-analyzer / a-stock-1to2 / LimitUpLab 等）仅作首板业务结构启发，
  不作为因子可信度背书；所有因子均在本系统内以透明公式重算，可复现、无未来函数。
- 数据来源：主库前复权行情 + 交易所/同花顺涨停池 + 封板记录 + 龙虎榜席位 + 行业板块；
  缺失字段按中性分计分并降低“置信度”，不伪造 L2 盘口/封单/人气等不可得字段。

模型输出仅为研究观察信号，不构成投资建议或收益承诺。
"""
from __future__ import annotations

import bisect
import csv
import io
import json
import math
import re
import sqlite3
import statistics
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Mapping, Sequence

from utils import is_delisting_name, is_st_name, now_iso, safe_float
from services.hot_behavior import (
    _attach_forward_metrics,
    _classify_seat_name,
    _group_stats,
    _load_main_snapshot,
    _precompute_market,
    _precompute_sectors,
    connect_hot_behavior,
    hot_behavior_db_path,
)

FIRST_BOARD_MODEL_NAME = "首板因子 · 晋级潜力模型（GitHub 高星开源因子增强）"
FIRST_BOARD_MODEL_VERSION = "first-board-github-v1.0"
STAR_SNAPSHOT_DATE = "2026-12-17"
MIN_AMOUNT = 50_000_000.0
MIN_LISTING_DAYS = 120
GENE_LOOKBACK_DAYS = 120

# ------------------------------------------------------------------ 因子元数据（权重合计 100）
FIRST_BOARD_DIMENSIONS = [
    {"key": "seal_quality", "name": "封板质量", "weight": 18,
     "desc": "开板次数、封板稳定性、上板形态（换手板/T字板/一字板可参与性）",
     "source": "LimitUpLab 结构参考 + 同花顺涨停池/封板记录"},
    {"key": "volume_price", "name": "量价换手", "weight": 14,
     "desc": "换手率甜点区间、5日量比、日内振幅（放量但不过热）",
     "source": "first-board-analyzer 结构参考 + QLib Alpha158 量价口径"},
    {"key": "trend_alpha", "name": "技术形态", "weight": 14,
     "desc": "均线排列、Alpha158 RSV20 区间位置、20日动量、RSQR20 趋势线性度",
     "source": "Microsoft QLib Alpha158（MIT，51k stars）"},
    {"key": "sector_relay", "name": "板块联动与接力", "weight": 14,
     "desc": "同行业涨停扩散、同行业首板数量、连板梯队、板块强度排名",
     "source": "LimitUpLab / 本系统板块强度（行业+概念映射）"},
    {"key": "cap_liquidity", "name": "市值与流动性", "weight": 10,
     "desc": "流通市值偏好、成交额适中区间、价格区间",
     "source": "LimitUpLab / a-stock-1to2 市值流动性结构参考"},
    {"key": "market_context", "name": "市场环境", "weight": 8,
     "desc": "市场情绪评分、涨停家数、炸板率（开板率）环境",
     "source": "本系统市场情绪模型（涨停池 + 全市场量价）"},
    {"key": "limit_gene", "name": "涨停基因/股性", "weight": 12,
     "desc": "封板成功率、首板封板率、连板率、次日红盘率、次日开盘溢价（截至T-1已完成事件）+ 近20日涨停次数",
     "source": "limit-up-sniper 涨停基因思路 + Wilson 95% 下界/小样本收缩"},
    {"key": "capital_lhb", "name": "龙虎榜与游资资金", "weight": 5,
     "desc": "龙虎榜净买、近20日同营业部反复买入、活跃/机构席位",
     "source": "a-stock-1to2 同营业部思路 + 本系统东方财富龙虎榜席位"},
    {"key": "auction_strength", "name": "竞价承接与实体强度", "weight": 5,
     "desc": "开盘竞价涨幅、实体涨幅（KMID）、MA7/MA20 短期趋势",
     "source": "quantjuzi/reversal 竞价/实体因子口径 + QLib KMID"},
]
FIRST_BOARD_WEIGHTS = {d["key"]: d["weight"] for d in FIRST_BOARD_DIMENSIONS}

FIRST_BOARD_FACTORS = [
    {"code": "break_stability", "dim": "seal_quality", "name": "封板稳定性/开板次数", "weight": 11,
     "desc": "开板0次满分；1/2/3-4/≥5次递减；缺失按中性分", "source": "LimitUpLab + 同花顺涨停池"},
    {"code": "board_accessibility", "dim": "seal_quality", "name": "上板形态", "weight": 5,
     "desc": "换手板5 / T字板3 / 一字板0（缺少盘中换手验证）", "source": "LimitUpLab"},
    {"code": "seal_status", "dim": "seal_quality", "name": "封板状态", "weight": 2,
     "desc": "sealed未开板2 / resealed回封1 / broken未封0", "source": "同花顺涨停池/封板记录"},
    {"code": "turnover", "dim": "volume_price", "name": "换手率甜点", "weight": 6,
     "desc": "3%~12%最优，1%~3%或12%~18%次之", "source": "first-board-analyzer / LimitUpLab"},
    {"code": "volume_ratio", "dim": "volume_price", "name": "5日量比", "weight": 5,
     "desc": "今日成交量/前5日均量（不含今日），1.2~3.0最优", "source": "QLib Alpha158 VMA/VR 思路"},
    {"code": "amplitude", "dim": "volume_price", "name": "日内振幅", "weight": 3,
     "desc": "(最高-最低)/昨收，振幅≤4%偏强，≤7%次之", "source": "first-board-analyzer"},
    {"code": "ma_alignment", "dim": "trend_alpha", "name": "均线排列", "weight": 4,
     "desc": "MA5>MA10>MA20>MA60且收盘>MA5满分；站上MA20且MA5上行次之", "source": "QLib Alpha158 MA / TA-Lib MA"},
    {"code": "rsv20", "dim": "trend_alpha", "name": "RSV20 区间位置", "weight": 4,
     "desc": "(收盘-20日最低)/(20日最高-20日最低)，≥0.85强势", "source": "Microsoft QLib Alpha158 RSV20（MIT）"},
    {"code": "mom20", "dim": "trend_alpha", "name": "20日动量", "weight": 3,
     "desc": "20日涨幅 -5%~25%为健康区间，过热或趋势偏弱降分", "source": "QLib Alpha158 ROC20"},
    {"code": "rsqr20", "dim": "trend_alpha", "name": "RSQR20 趋势线性度", "weight": 3,
     "desc": "近20日收盘价线性回归R²，趋势越线性越稳定", "source": "Microsoft QLib Alpha158 RSQR20（MIT）"},
    {"code": "sector_limit_breadth", "dim": "sector_relay", "name": "同行业涨停扩散", "weight": 5,
     "desc": "同行业当日涨停家数≥5满分，3-4/2/1递减", "source": "LimitUpLab 行业热度"},
    {"code": "sector_first_breadth", "dim": "sector_relay", "name": "同行业首板数量", "weight": 3,
     "desc": "同行业首板家数≥3满分", "source": "LimitUpLab 板块接力"},
    {"code": "sector_chain", "dim": "sector_relay", "name": "同行业连板梯队", "weight": 2,
     "desc": "同行业存在连板股时加分", "source": "LimitUpLab"},
    {"code": "sector_heat", "dim": "sector_relay", "name": "板块强度排名", "weight": 4,
     "desc": "本系统板块强度评分≥70/55/40分档", "source": "本系统游资行为模型板块强度"},
    {"code": "float_cap", "dim": "cap_liquidity", "name": "流通市值偏好", "weight": 4,
     "desc": "≤50亿4 / 50-100亿3 / 100-200亿2 / >200亿1", "source": "LimitUpLab / a-stock-1to2"},
    {"code": "amount", "dim": "cap_liquidity", "name": "成交额适中", "weight": 3,
     "desc": "3亿~30亿最优，1亿~3亿或30亿~80亿次之", "source": "LimitUpLab"},
    {"code": "price_band", "dim": "cap_liquidity", "name": "价格区间", "weight": 3,
     "desc": "5~30元最优，3~5元或30~50元次之", "source": "first-board-analyzer / a-stock-1to2"},
    {"code": "market_sentiment", "dim": "market_context", "name": "市场情绪评分", "weight": 4,
     "desc": "本系统情绪评分/100×4", "source": "本系统市场情绪模型"},
    {"code": "market_limit_count", "dim": "market_context", "name": "全市场涨停家数", "weight": 2,
     "desc": "涨停家数≥60/40/20分档", "source": "本系统涨停池"},
    {"code": "market_seal_env", "dim": "market_context", "name": "市场封板环境", "weight": 2,
     "desc": "炸板率≤20%/35%/50%分档", "source": "本系统封板记录"},
    {"code": "gene_seal_success", "dim": "limit_gene", "name": "封板成功率", "weight": 3.5,
     "desc": "近120日已结算涨停/触及涨停的Wilson 95%下界", "source": "limit-up-sniper 基因思路 + 统计收缩"},
    {"code": "gene_first_seal", "dim": "limit_gene", "name": "首板封板率", "weight": 3,
     "desc": "近120日首板事件封板成功率的Wilson 95%下界", "source": "limit-up-sniper 基因思路"},
    {"code": "gene_next_red", "dim": "limit_gene", "name": "涨停次日红盘率", "weight": 2,
     "desc": "历史涨停次日收盘上涨比例（Wilson下界，仅已结算事件）", "source": "limit-up-sniper"},
    {"code": "gene_open_premium", "dim": "limit_gene", "name": "次日开盘溢价", "weight": 1.5,
     "desc": "历史涨停次日开盘相对涨停收盘溢价均值，小样本向0收缩", "source": "limit-up-sniper"},
    {"code": "gene_recent_count", "dim": "limit_gene", "name": "近20日涨停次数", "weight": 2,
     "desc": "2~4次最优；1或5次次之；>5次视为拥挤", "source": "LimitUpLab 近期股性"},
    {"code": "lhb_net_buy", "dim": "capital_lhb", "name": "龙虎榜净买", "weight": 2.5,
     "desc": "当日上榜且净买入>0加分；未上榜按中性分，缺失降低置信度", "source": "LimitUpLab / 东方财富龙虎榜"},
    {"code": "same_broker", "dim": "capital_lhb", "name": "同营业部反复买入", "weight": 1.5,
     "desc": "近20日同一买方营业部在龙虎榜出现≥2次", "source": "a-stock-1to2 同营业部思路"},
    {"code": "hot_seat", "dim": "capital_lhb", "name": "活跃/机构席位", "weight": 1,
     "desc": "当日买方含活跃营业部/机构/互联互通席位", "source": "本系统席位档案"},
    {"code": "open_gap", "dim": "auction_strength", "name": "开盘竞价涨幅", "weight": 2,
     "desc": "开盘/昨收-1，-1%~4%健康；>7%过热降分", "source": "reversal 竞价因子 + LimitUpLab"},
    {"code": "entity_strength", "dim": "auction_strength", "name": "实体涨幅(KMID)", "weight": 2,
     "desc": "(收盘-开盘)/开盘，实体越强封板越坚决", "source": "QLib Alpha158 KMID + reversal 实体涨幅"},
    {"code": "ma7_m20", "dim": "auction_strength", "name": "MA7/MA20 短趋势", "weight": 1,
     "desc": "MA7/MA20>1.03短期趋势向上；>1次之", "source": "reversal M7/M20"},
]

FIRST_BOARD_GRADES = [
    {"key": "strong", "label": "强势晋级候选", "min": 80, "cls": "gold",
     "desc": "首板质量高、晋级潜力较强；仍需次日竞价与承接确认"},
    {"key": "watch", "label": "晋级观察", "min": 70, "cls": "warn",
     "desc": "结构较好但存在分歧或数据缺口，列入观察"},
    {"key": "potential", "label": "潜在首板", "min": 60, "cls": "info",
     "desc": "具备一定首板特征，需等待板块/量能进一步确认"},
    {"key": "observe", "label": "谨慎观察", "min": 0, "cls": "plain",
     "desc": "评分偏低或风险标签较多，仅作研究记录"},
]

GITHUB_SOURCES = [
    {"repo": "microsoft/qlib", "stars": "约 51k", "license": "MIT",
     "url": "https://github.com/microsoft/qlib",
     "adopted": "Alpha158 因子定义：KMID/KLEN/KSFT、ROC/MA/STD、RSQR20、RSV20、RSI 近似思路"},
    {"repo": "akfamily/akshare", "stars": "约 24k", "license": "MIT",
     "url": "https://github.com/akfamily/akshare",
     "adopted": "A 股基础证券信息与官方交易所字段口径校验（stock_basic 数据源之一）"},
    {"repo": "myhhub/stock", "stars": "约 16k", "license": "Apache-2.0",
     "url": "https://github.com/myhhub/stock",
     "adopted": "突破平台/放量上涨/回踩年线等选股思路与 32 项技术指标口径参考（仅借鉴思路，未复制代码）"},
    {"repo": "TA-Lib/ta-lib-python", "stars": "约 13k", "license": "BSD-2-Clause",
     "url": "https://github.com/TA-Lib/ta-lib-python",
     "adopted": "RSI、MACD(12,26,9)、ATR、KDJ 等标准技术指标定义"},
    {"repo": "1nchaos/adata", "stars": "约 5.5k", "license": "Apache-2.0",
     "url": "https://github.com/1nchaos/adata",
     "adopted": "A 股行情/涨停/龙虎榜字段口径交叉验证（未新增外部网络数据源）"},
    {"repo": "bukosabino/ta", "stars": "约 5.3k", "license": "MIT",
     "url": "https://github.com/bukosabino/ta",
     "adopted": "技术指标窗口与滚动计算口径参考"},
]
SECONDARY_REFERENCES = [
    {"repo": "sssst1118/first-board-analyzer", "note": "六维首板评分与晋级潜力结构参考；星标较低，仅作业务结构启发，不作为因子可信度背书"},
    {"repo": "lpw821/a-stock-1to2", "note": "同营业部/龙虎榜字段结构参考；星标较低，仅作结构启发"},
    {"repo": "bibofu/LimitUpLab", "note": "缺失中性分 + 独立置信度 + 14因子透明评分设计参考；星标较低，仅作结构启发"},
    {"repo": "gitBingxu/dragon-quant", "note": "缺失≠中性、PIT 与因子注册表治理思路参考；星标较低，仅作工程治理启发"},
    {"repo": "quantjuzi/reversal", "note": "竞价涨幅、实体涨幅、M7/M20 因子口径参考；星标较低，仅作口径启发"},
]

FIRST_BOARD_NOTES = [
    "所有因子只使用信号日收盘后已知数据：行情截至 T 日收盘；涨停基因仅统计截至 T-1 已完成次日结果的历史事件，不使用未来数据。",
    "缺失字段（封板明细、龙虎榜、行业映射等）按中性分计分并降低置信度，不伪造 L2 盘口、封单金额、人气排名等当前数据源不可得字段。",
    "QLib Alpha158（MIT，约 51k stars）、TA-Lib（BSD-2-Clause，约 13k stars）等高星项目的标准因子在本系统内以纯 Python 透明重算，公式见因子表。",
    "评分权重为本系统研究设定（总分100），未经收益率承诺；页面回测统计仅用于因子研究，样本有限时需谨慎解读。",
    "研究诚信声明：首次回填的样本内分组统计未必呈现“评分越高、未来收益越高”的单调关系（受市场阶段、样本量与涨停后均值回归影响）；页面如实展示回测结果，不构成稳定收益依据。",
    "首板晋级潜力不是买入指令；短线交易需结合次日集合竞价、板块联动、大盘环境与严格风控。",
]

# ------------------------------------------------------------------ 小工具
def _round(v: float | None, nd: int = 2) -> float | None:
    if v is None or not math.isfinite(v):
        return None
    return round(float(v), nd)


def _pct(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or b <= 0:
        return None
    return (a / b - 1.0) * 100.0


def _clamp(v: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, v))


def _mean(xs: Sequence[float]) -> float | None:
    return (sum(xs) / len(xs)) if xs else None


def _pstdev(xs: Sequence[float]) -> float | None:
    return statistics.pstdev(xs) if len(xs) >= 2 else None


def _wilson_lower_bound(successes: int, n: int, z: float = 1.96) -> float | None:
    """比例指标的 Wilson 95% 下界，抑制小样本幸运值（limit-up-sniper 思路）。"""
    if n <= 0:
        return None
    p = max(0.0, min(1.0, successes / n))
    denom = 1.0 + z * z / n
    center = p + z * z / (2 * n)
    margin = z * math.sqrt((p * (1.0 - p) + z * z / (4 * n)) / n)
    return max(0.0, (center - margin) / denom)


def _parse_board_height(high_days: Any) -> int | None:
    if high_days is None:
        return None
    s = str(high_days).strip()
    if not s:
        return None
    if s in ("首板", "1天1板", "1板", "一板"):
        return 1
    m = re.search(r"(\d+)\s*板", s)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            return None
    m = re.search(r"(\d+)", s)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            return None
    return None


def _is_first_board_text(high_days: Any) -> bool:
    return _parse_board_height(high_days) == 1


def _is_main_board(code: str) -> bool:
    return str(code).startswith(("60", "00"))


def _listing_age_days(list_date: Any, trade_date: str) -> int | None:
    if not list_date:
        return None
    try:
        from datetime import date as _date
        d0 = _date.fromisoformat(str(list_date)[:10])
        d1 = _date.fromisoformat(str(trade_date)[:10])
        return (d1 - d0).days
    except Exception:  # noqa: BLE001
        return None


# ------------------------------------------------------------------ 技术指标（纯 Python 透明复算）
def _macd(closes: Sequence[float]) -> tuple[float | None, float | None, float | None]:
    if len(closes) < 26:
        return None, None, None
    ema12 = closes[0]
    ema26 = closes[0]
    dea = 0.0
    dif = 0.0
    for c in closes[1:]:
        ema12 = ema12 + (c - ema12) * 2.0 / 13.0
        ema26 = ema26 + (c - ema26) * 2.0 / 27.0
        dif = ema12 - ema26
        dea = dea + (dif - dea) * 2.0 / 10.0
    return dif, dea, (dif - dea) * 2.0


def _rsi(closes: Sequence[float], n: int = 14) -> float | None:
    if len(closes) < n + 1:
        return None
    deltas = [closes[i] - closes[i - 1] for i in range(len(closes) - n, len(closes))]
    gains = sum(d for d in deltas if d > 0) / n
    losses = sum(-d for d in deltas if d < 0) / n
    if gains + losses == 0:
        return 50.0
    return 100.0 * gains / (gains + losses)


def _kdj(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float], n: int = 9) -> tuple[float | None, float | None, float | None]:
    if len(closes) < n:
        return None, None, None
    k = 50.0
    d = 50.0
    for i in range(n - 1, len(closes)):
        hh = max(highs[i - n + 1:i + 1])
        ll = min(lows[i - n + 1:i + 1])
        rsv = 50.0 if hh == ll else (closes[i] - ll) / (hh - ll) * 100.0
        k = k * 2.0 / 3.0 + rsv / 3.0
        d = d * 2.0 / 3.0 + k / 3.0
    j = 3.0 * k - 2.0 * d
    return k, d, j


def _atr_pct(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float], n: int = 14) -> float | None:
    if len(closes) < n + 1:
        return None
    trs = []
    for i in range(len(closes) - n, len(closes)):
        prev = closes[i - 1]
        tr = max(highs[i] - lows[i], abs(highs[i] - prev), abs(lows[i] - prev))
        trs.append(tr)
    atr = sum(trs) / len(trs)
    return atr / closes[-1] * 100.0 if closes[-1] > 0 else None


def _rsquare(closes: Sequence[float]) -> float | None:
    if len(closes) < 3:
        return None
    n = len(closes)
    xs = list(range(n))
    mx = (n - 1) / 2.0
    my = sum(closes) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in closes)
    if sxx <= 0 or syy <= 0:
        return 0.0
    sxy = sum((xs[i] - mx) * (closes[i] - my) for i in range(n))
    return max(0.0, min(1.0, (sxy * sxy) / (sxx * syy)))


def _corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    if len(xs) != len(ys) or len(xs) < 3:
        return None
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 0 or vy <= 0:
        return 0.0
    cov = sum((xs[i] - mx) * (ys[i] - my) for i in range(len(xs)))
    return max(-1.0, min(1.0, cov / math.sqrt(vx * vy)))


def _technical_metrics(bars: Sequence[tuple], bi: int) -> dict[str, Any]:
    """从截至 bi 的历史 bar 计算 Alpha158 子集与 TA 指标（不使用未来数据）。"""
    out: dict[str, Any] = {
        "bar_count": max(0, bi + 1), "alpha158": {}, "ma": {}, "avg_amp20": None,
        "rsi14": None, "macd_dif": None, "macd_dea": None, "macd_hist": None,
        "kdj_k": None, "kdj_d": None, "kdj_j": None, "atr14_pct": None,
        "volume_ratio5": None, "amplitude_pct": None,
    }
    if bi < 0 or bi >= len(bars):
        return out
    today = bars[bi]
    closes: list[float] = []
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    volumes: list[float] = []
    for j in range(bi + 1):
        b = bars[j]
        c = safe_float(b[4])
        if c is None or c <= 0:
            continue
        closes.append(c)
        opens.append(safe_float(b[1]) or c)
        highs.append(safe_float(b[2]) or c)
        lows.append(safe_float(b[3]) or c)
        volumes.append(safe_float(b[7]) or 0.0)
    if not closes or safe_float(today[4]) is None:
        return out
    o_today = safe_float(today[1]) or closes[-1]
    h_today = safe_float(today[2]) or closes[-1]
    l_today = safe_float(today[3]) or closes[-1]
    c = closes[-1]
    n = len(closes)

    def ma(period: int) -> float | None:
        if n < period:
            return None
        return sum(closes[-period:]) / period

    ma5, ma7, ma10, ma20, ma60 = ma(5), ma(7), ma(10), ma(20), ma(60)
    ma5_prev = (sum(closes[-6:-1]) / 5.0) if n >= 6 else None
    out["ma"] = {"ma5": _round(ma5, 3), "ma7": _round(ma7, 3), "ma10": _round(ma10, 3),
                 "ma20": _round(ma20, 3), "ma60": _round(ma60, 3), "ma5_rising": (ma5 is not None and ma5_prev is not None and ma5 > ma5_prev)}
    # 均线排列（QLib MA / TA-Lib MA）
    if all(x is not None for x in (ma5, ma10, ma20, ma60)):
        if ma5 > ma10 > ma20 > ma60 and c > ma5:
            out["ma_alignment"] = "bullish"
        elif c > ma20 and ma5 is not None and ma5_prev is not None and ma5 > ma5_prev:
            out["ma_alignment"] = "mixed"
        elif c > ma20:
            out["ma_alignment"] = "mixed"
        elif c > ma5:
            out["ma_alignment"] = "weak"
        else:
            out["ma_alignment"] = "bearish"
    elif ma20 is not None:
        out["ma_alignment"] = "mixed" if c > ma20 else "bearish"
    else:
        out["ma_alignment"] = "unknown"
    out["above_ma20"] = bool(ma20 is not None and c > ma20)
    out["ma20_dev_pct"] = _pct(ma20, c) if ma20 else None
    out["ma60_dev_pct"] = _pct(ma60, c) if ma60 else None

    # Alpha158 因子族
    a158: dict[str, Any] = {}
    if o_today > 0:
        a158["KMID_pct"] = _round((c - o_today) / o_today * 100.0, 2)
        a158["KLEN_pct"] = _round((h_today - l_today) / o_today * 100.0, 2)
        a158["KSFT"] = _round((2.0 * c - h_today - l_today) / (h_today - l_today), 4) if h_today > l_today else 0.0
    for d in (5, 10, 20):
        if n > d:
            a158[f"MOM{d}_pct"] = _round((c / closes[-1 - d] - 1.0) * 100.0, 2)
            a158[f"MA{d}_dev_pct"] = _round((sum(closes[-d:]) / d / c - 1.0) * 100.0, 2) if d <= n else None
            std = _pstdev(closes[-d:])
            a158[f"STD{d}"] = _round(std / c, 4) if std is not None and c > 0 else None
    for d in (5, 10, 20, 60):
        ma_d = ma(d)
        if ma_d is not None:
            a158[f"MA{d}"] = _round(ma_d, 3)
    # RSV20
    if n >= 20:
        hh = max(highs[-20:])
        ll = min(lows[-20:])
        rsv20 = 0.5 if hh <= ll else (c - ll) / (hh - ll)
        a158["RSV20"] = _round(rsv20, 4)
        r2 = _rsquare(closes[-20:])
        a158["RSQR20"] = _round(r2, 4) if r2 is not None else None
        up_days = sum(1 for i in range(n - 20, n) if closes[i] > closes[i - 1])
        a158["CNTP20"] = _round(up_days / 20.0, 3)
        deltas = [closes[i] - closes[i - 1] for i in range(n - 20, n)]
        abs_sum = sum(abs(d) for d in deltas)
        a158["SUMP20"] = _round(sum(d for d in deltas if d > 0) / abs_sum, 4) if abs_sum > 0 else 0.5
    if n >= 21:
        a158["CORR20"] = _round(_corr(closes[-20:], [math.log(v + 1.0) for v in volumes[-20:]]), 4)
    if volumes and volumes[-1] > 0:
        for d in (5, 20):
            if len(volumes) >= d:
                mean_v = sum(volumes[-d:]) / d
                a158[f"VMA{d}"] = _round(mean_v / volumes[-1], 4)
                std_v = _pstdev(volumes[-d:])
                a158[f"VSTD{d}"] = _round(std_v / volumes[-1], 4) if std_v is not None else None
    out["alpha158"] = a158

    # 量比（今日量 / 前5日均量，不含今日）
    if n >= 6:
        prev5 = sum(volumes[-6:-1]) / 5.0
        out["volume_ratio5"] = _round(volumes[-1] / prev5, 2) if prev5 > 0 else None
    # 振幅与20日平均振幅
    if n >= 2 and closes[-2] > 0:
        out["amplitude_pct"] = _round((h_today - l_today) / closes[-2] * 100.0, 2)
    amps = []
    for i in range(max(1, n - 20), n):
        if closes[i - 1] > 0:
            amps.append((highs[i] - lows[i]) / closes[i - 1] * 100.0)
    if amps:
        out["avg_amp20"] = _round(sum(amps) / len(amps), 2)

    # TA-Lib 标准指标
    out["rsi14"] = _round(_rsi(closes, 14), 2)
    dif, dea, hist = _macd(closes)
    out["macd_dif"] = _round(dif, 4)
    out["macd_dea"] = _round(dea, 4)
    out["macd_hist"] = _round(hist, 4)
    k, d, j = _kdj(highs, lows, closes, 9)
    out["kdj_k"], out["kdj_d"], out["kdj_j"] = _round(k, 2), _round(d, 2), _round(j, 2)
    out["atr14_pct"] = _round(_atr_pct(highs, lows, closes, 14), 2)
    return out


def _compute_stock_gene(
    bars: Sequence[tuple],
    bi: int,
    closed_map: Mapping[int, int],
    hit_map: Mapping[int, int],
    *,
    lookback: int = GENE_LOOKBACK_DAYS,
) -> dict[str, Any]:
    """涨停基因/股性：仅使用截至 bi-1 已完成次日结果的涨停事件，避免未来函数。

    bars: 该股票按交易日排序的 (di, open, high, low, close, pct, turnover, volume, amount)。
    closed_map / hit_map: {交易日索引di: 是否收盘涨停 / 是否触及涨停}。
    """
    result: dict[str, Any] = {
        "sample_events": 0, "sealed_events": 0, "broken_events": 0,
        "first_board_events": 0, "consecutive_events": 0,
        "seal_success_rate": None, "seal_success_wilson": None,
        "first_board_seal_rate": None, "first_board_seal_wilson": None,
        "consecutive_rate": None, "consecutive_wilson": None,
        "next_open_premium_pct": None, "next_open_premium_shrunk_pct": None,
        "next_close_red_rate": None, "next_close_red_wilson": None,
        "limit_count_20d": 0, "limit_count_120d": 0, "avg_amp20": None,
    }
    if bi < 0 or bi >= len(bars):
        return result
    start = max(1, bi - lookback)
    sealed = broken = first_sealed = first_broken = continuous = 0
    open_prem: list[float] = []
    red_count = 0
    close_prem_n = 0
    recent20 = 0
    for j in range(max(0, bi - 19), bi + 1):
        di_j = int(bars[j][0])
        if closed_map.get(di_j) == 1:
            recent20 += 1
    total_sealed_window = 0
    for j in range(max(1, bi - lookback), bi + 1):
        di_j = int(bars[j][0])
        if closed_map.get(di_j) == 1:
            total_sealed_window += 1
    for j in range(start, bi):  # 仅历史已完成事件（j <= bi-1，次日 j+1 <= bi 已知）
        di_j = int(bars[j][0])
        is_sealed = closed_map.get(di_j) == 1
        is_hit = hit_map.get(di_j) == 1 or is_sealed
        if not is_hit:
            continue
        prev_di = int(bars[j - 1][0]) if j - 1 >= 0 else None
        prev_sealed = prev_di is not None and closed_map.get(prev_di) == 1
        is_first = is_sealed and not prev_sealed
        is_first_broken = (not is_sealed) and is_hit and not prev_sealed
        if is_sealed:
            sealed += 1
            if prev_sealed:
                continuous += 1
            if is_first:
                first_sealed += 1
            # 次日结果（j+1 <= bi，今天收盘已知，合法）
            if j + 1 <= bi:
                c0 = safe_float(bars[j][4])
                o1 = safe_float(bars[j + 1][1])
                c1 = safe_float(bars[j + 1][4])
                if c0 and o1 is not None and c1 is not None:
                    open_prem.append((o1 / c0 - 1.0) * 100.0)
                    close_prem_n += 1
                    if c1 > c0:
                        red_count += 1
        else:
            broken += 1
            if is_first_broken:
                first_broken += 1
    sample = sealed + broken
    first_sample = first_sealed + first_broken
    result.update({
        "sample_events": sample, "sealed_events": sealed, "broken_events": broken,
        "first_board_events": first_sample, "consecutive_events": continuous,
        "seal_success_rate": _round(sealed / sample, 4) if sample else None,
        "seal_success_wilson": _round(_wilson_lower_bound(sealed, sample), 4),
        "first_board_seal_rate": _round(first_sealed / first_sample, 4) if first_sample else None,
        "first_board_seal_wilson": _round(_wilson_lower_bound(first_sealed, first_sample), 4),
        "consecutive_rate": _round(continuous / sealed, 4) if sealed else None,
        "consecutive_wilson": _round(_wilson_lower_bound(continuous, sealed), 4),
        "next_close_red_rate": _round(red_count / close_prem_n, 4) if close_prem_n else None,
        "next_close_red_wilson": _round(_wilson_lower_bound(red_count, close_prem_n), 4),
        "limit_count_20d": recent20, "limit_count_120d": total_sealed_window,
    })
    if open_prem:
        mean_prem = sum(open_prem) / len(open_prem)
        result["next_open_premium_pct"] = _round(mean_prem, 3)
        result["next_open_premium_shrunk_pct"] = _round(mean_prem * len(open_prem) / (len(open_prem) + 5.0), 3)
    # 20日平均振幅
    amps = []
    for j in range(max(1, bi - 19), bi + 1):
        prev_c = safe_float(bars[j - 1][4])
        h = safe_float(bars[j][2])
        l = safe_float(bars[j][3])
        if prev_c and h is not None and l is not None:
            amps.append((h - l) / prev_c * 100.0)
    if amps:
        result["avg_amp20"] = _round(sum(amps) / len(amps), 2)
    return result


# ------------------------------------------------------------------ 快照加载
def _safe_query(conn: sqlite3.Connection, sql: str) -> list[dict[str, Any]]:
    try:
        return [dict(r) for r in conn.execute(sql)]
    except sqlite3.Error:
        return []


def _load_first_board_snapshot(settings: Any) -> dict[str, Any]:
    """加载主库前复权行情/涨停池/封板记录 + 模型库板块/龙虎榜席位（只读）。"""
    snap = _load_main_snapshot(settings)
    conn = sqlite3.connect(str(settings.db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        for r in _safe_query(conn, "SELECT stock_code, float_shares FROM stock_basic"):
            bi = snap["basic"].get(r["stock_code"])
            if bi is not None:
                bi["float_shares"] = safe_float(r.get("float_shares"))
        pool_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in _safe_query(conn, "SELECT * FROM limit_up_pool ORDER BY trade_date, stock_code"):
            pool_by_date[r.get("trade_date")].append(r)
        seal_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for r in _safe_query(conn, "SELECT * FROM limit_up_seal_records"):
            seal_by_key[(str(r.get("trade_date")), str(r.get("stock_code")))] = r
        closed_by_code: dict[str, dict[int, int]] = defaultdict(dict)
        hit_by_code: dict[str, dict[int, int]] = defaultdict(dict)
        date_index = snap["date_index"]
        for r in _safe_query(conn, "SELECT stock_code, trade_date, closed_at_limit, hit_limit_up FROM stock_limit_info"):
            di = date_index.get(r.get("trade_date"))
            if di is None:
                continue
            code = str(r.get("stock_code"))
            closed = 1 if int(r.get("closed_at_limit") or 0) == 1 else 0
            hit = 1 if (closed or int(r.get("hit_limit_up") or 0) == 1) else 0
            closed_by_code[code][di] = closed
            hit_by_code[code][di] = hit
    finally:
        conn.close()
    snap["pool_by_date"] = pool_by_date
    snap["seal_by_key"] = seal_by_key
    snap["closed_by_code"] = closed_by_code
    snap["hit_by_code"] = hit_by_code
    snap["market_by_di"] = _precompute_market(snap)
    snap["sectors_by_di"] = _precompute_sectors(snap)
    return snap


def _sector_pool_stats(pool_rows: Sequence[Mapping[str, Any]], snap: Mapping[str, Any]) -> dict[str, Counter]:
    limit = Counter()
    first = Counter()
    chain = Counter()
    basic = snap["basic"]
    sector_map = snap["sector_map"]
    for r in pool_rows:
        code = str(r.get("stock_code") or "")
        if not _is_main_board(code):
            continue
        bi = basic.get(code, {})
        name = str(r.get("name") or bi.get("name") or "")
        if is_st_name(name) or is_delisting_name(name) or int(bi.get("is_st") or 0) == 1 or int(bi.get("is_delisting") or 0) == 1:
            continue
        sc = sector_map.get(code, ("", ""))[0]
        if not sc:
            continue
        limit[sc] += 1
        if _is_first_board_text(r.get("high_days")):
            first[sc] += 1
        else:
            chain[sc] += 1
    return {"limit": limit, "first": first, "chain": chain}


# ------------------------------------------------------------------ 单股评分
def _score_first_board_candidate(
    row: Mapping[str, Any],
    *,
    trade_date: str,
    di: int,
    snap: Mapping[str, Any],
    market: Mapping[str, Any],
    sector_metric: Mapping[str, Any] | None,
    sector_stats: Mapping[str, Counter],
    bars: Sequence[tuple],
    bi: int,
) -> dict[str, Any]:
    code = str(row.get("stock_code"))
    basic = snap["basic"].get(code, {})
    name = str(row.get("name") or basic.get("name") or code)
    sector_code, sector_name = snap["sector_map"].get(code, ("", ""))
    seal = snap["seal_by_key"].get((trade_date, code))
    tech = _technical_metrics(bars, bi)
    today = bars[bi]
    qfq_close = safe_float(today[4])
    qfq_open = safe_float(today[1]) or qfq_close
    qfq_high = safe_float(today[2]) or qfq_close
    qfq_low = safe_float(today[3]) or qfq_close
    prev_close = safe_float(bars[bi - 1][4]) if bi >= 1 else None
    pool_price = safe_float(row.get("latest"))
    price = pool_price if pool_price is not None else qfq_close
    amount = safe_float(today[8])
    turnover = safe_float(row.get("turnover_rate"))
    if turnover is None:
        turnover = safe_float(today[6])
    pct = safe_float(today[5])
    if pct is None:
        pct = safe_float(row.get("change_rate"))
    points: dict[str, float] = {}
    metrics: dict[str, Any] = {}
    reasons: list[str] = []
    risks: list[str] = []
    missing: list[str] = []

    # ---------------- 1) 封板质量 18
    if seal is None:
        missing.append("seal_detail")
    open_num = safe_float(row.get("open_num"))
    if open_num is None and seal:
        open_num = safe_float(seal.get("open_num"))
    if open_num is None and seal:
        open_num = 1.0 if int(seal.get("broken_limit_up") or 0) == 1 else 0.0
    if open_num is None:
        points["break_stability"] = 6.0
        missing.append("seal_detail")
    else:
        o = max(0, int(round(open_num)))
        if o == 0:
            points["break_stability"] = 11.0
            reasons.append("封板后未开板（开板0次）")
        elif o == 1:
            points["break_stability"] = 8.0
            risks.append("盘中开板1次")
        elif o == 2:
            points["break_stability"] = 5.0
            risks.append("盘中开板2次")
        elif o <= 4:
            points["break_stability"] = 3.0
            risks.append(f"盘中开板{o}次，分歧较大")
        else:
            points["break_stability"] = 1.0
            risks.append(f"盘中开板{o}次，封板压力大")
    ltype = str(row.get("limit_up_type") or (seal or {}).get("limit_up_type") or "")
    if ltype == "换手板":
        points["board_accessibility"] = 5.0
        reasons.append("换手板上板，盘中经历换手承接")
    elif ltype == "T字板":
        points["board_accessibility"] = 3.0
        risks.append("T字板，盘中可参与性一般")
    elif ltype == "一字板":
        points["board_accessibility"] = 0.0
        risks.append("一字板缺少盘中换手与承接验证")
    else:
        points["board_accessibility"] = 2.5
        missing.append("limit_up_type")
    sealing = str((seal or {}).get("sealing_status") or "")
    if sealing == "sealed":
        points["seal_status"] = 2.0
    elif sealing == "resealed":
        points["seal_status"] = 1.2
        risks.append("盘中回封")
    elif sealing == "broken":
        points["seal_status"] = 0.0
        risks.append("收盘未封住")
    else:
        points["seal_status"] = 1.0
        missing.append("seal_status")
    dims = {"seal_quality": min(18.0, round(sum(points[k] for k in ("break_stability", "board_accessibility", "seal_status")), 2))}

    # ---------------- 2) 量价换手 14
    if turnover is None:
        points["turnover"] = 3.0
        missing.append("turnover")
    elif 3.0 <= turnover <= 12.0:
        points["turnover"] = 6.0
        reasons.append(f"换手率 {turnover:.1f}% 处于健康区间")
    elif 1.0 <= turnover < 3.0 or 12.0 < turnover <= 18.0:
        points["turnover"] = 4.0
    else:
        points["turnover"] = 2.0
        risks.append(f"换手率 {turnover:.1f}% 偏离适中区间")
    vr = tech.get("volume_ratio5")
    if vr is None:
        points["volume_ratio"] = 2.5
        missing.append("volume_ratio")
    elif 1.2 <= vr <= 3.0:
        points["volume_ratio"] = 5.0
        reasons.append(f"5日量比 {vr:.2f}，放量健康")
    elif 3.0 < vr <= 5.0:
        points["volume_ratio"] = 4.0
    elif 0.8 <= vr < 1.2:
        points["volume_ratio"] = 3.0
    else:
        points["volume_ratio"] = 1.5
        if vr > 5.0:
            risks.append(f"5日量比 {vr:.2f}，成交过度放大")
    amp = tech.get("amplitude_pct")
    if amp is None:
        points["amplitude"] = 1.5
    elif amp <= 4.0:
        points["amplitude"] = 3.0
    elif amp <= 7.0:
        points["amplitude"] = 2.0
    else:
        points["amplitude"] = 1.0
        risks.append(f"日内振幅 {amp:.1f}% 偏大")
    dims["volume_price"] = min(14.0, round(points["turnover"] + points["volume_ratio"] + points["amplitude"], 2))

    # ---------------- 3) 技术形态 14（Alpha158）
    align = tech.get("ma_alignment") or "unknown"
    if align == "bullish":
        points["ma_alignment"] = 4.0
        reasons.append("均线多头排列（MA5>MA10>MA20>MA60）")
    elif align == "mixed":
        points["ma_alignment"] = 3.0 if tech.get("above_ma20") else 2.0
    elif align == "weak":
        points["ma_alignment"] = 1.0
    elif align == "bearish":
        points["ma_alignment"] = 0.0
    else:
        points["ma_alignment"] = 2.0
        missing.append("kline_window")
    rsv20 = (tech.get("alpha158") or {}).get("RSV20")
    if rsv20 is None:
        points["rsv20"] = 2.0
        missing.append("rsv20")
    elif rsv20 >= 0.85:
        points["rsv20"] = 4.0
        reasons.append("收盘位于20日区间上部（RSV20≥0.85）")
    elif rsv20 >= 0.65:
        points["rsv20"] = 3.0
    elif rsv20 >= 0.45:
        points["rsv20"] = 2.0
    else:
        points["rsv20"] = 1.0
    mom20 = (tech.get("alpha158") or {}).get("MOM20_pct")
    if mom20 is None:
        points["mom20"] = 1.5
    elif -5.0 <= mom20 <= 25.0:
        points["mom20"] = 3.0
    elif 25.0 < mom20 <= 40.0:
        points["mom20"] = 1.5
        risks.append(f"20日涨幅 {mom20:.1f}%，已有一定涨幅")
    else:
        points["mom20"] = 0.5
        if mom20 > 40.0:
            risks.append(f"20日涨幅 {mom20:.1f}%，短期过热")
    rsqr = (tech.get("alpha158") or {}).get("RSQR20")
    if rsqr is None:
        points["rsqr20"] = 1.5
    elif rsqr >= 0.70:
        points["rsqr20"] = 3.0
    elif rsqr >= 0.40:
        points["rsqr20"] = 2.0
    else:
        points["rsqr20"] = 1.0
    dims["trend_alpha"] = min(14.0, round(points["ma_alignment"] + points["rsv20"] + points["mom20"] + points["rsqr20"], 2))

    # ---------------- 4) 板块联动与接力 14
    sc = sector_code
    sec_limit = int((sector_stats.get("limit") or {}).get(sc, 0)) if sc else 0
    sec_first = int((sector_stats.get("first") or {}).get(sc, 0)) if sc else 0
    sec_chain = int((sector_stats.get("chain") or {}).get(sc, 0)) if sc else 0
    if not sc:
        points["sector_limit_breadth"] = 2.5
        points["sector_first_breadth"] = 1.5
        points["sector_chain"] = 1.0
        points["sector_heat"] = 2.0
        missing.append("sector")
    else:
        if sec_limit >= 5:
            points["sector_limit_breadth"] = 5.0
            reasons.append(f"同行业涨停 {sec_limit} 只，板块扩散较强")
        elif sec_limit >= 3:
            points["sector_limit_breadth"] = 4.0
        elif sec_limit >= 2:
            points["sector_limit_breadth"] = 2.5
        elif sec_limit >= 1:
            points["sector_limit_breadth"] = 1.0
            risks.append("同行业涨停扩散不足")
        else:
            points["sector_limit_breadth"] = 0.5
        if sec_first >= 3:
            points["sector_first_breadth"] = 3.0
        elif sec_first >= 2:
            points["sector_first_breadth"] = 2.0
        elif sec_first >= 1:
            points["sector_first_breadth"] = 1.0
        else:
            points["sector_first_breadth"] = 0.5
        points["sector_chain"] = 2.0 if sec_chain >= 1 else 0.5
        strength = safe_float((sector_metric or {}).get("strength"))
        if strength is None:
            points["sector_heat"] = 2.0
            missing.append("sector_strength")
        elif strength >= 70:
            points["sector_heat"] = 4.0
            reasons.append(f"板块强度 {strength:.1f}，处于强势区")
        elif strength >= 55:
            points["sector_heat"] = 3.0
        elif strength >= 40:
            points["sector_heat"] = 2.0
        else:
            points["sector_heat"] = 1.0
    dims["sector_relay"] = min(14.0, round(points["sector_limit_breadth"] + points["sector_first_breadth"] + points["sector_chain"] + points["sector_heat"], 2))

    # ---------------- 5) 市值与流动性 10
    float_shares = safe_float(basic.get("float_shares"))
    float_cap = (float_shares * price) if (float_shares and price) else None
    if float_cap is None:
        points["float_cap"] = 2.0
        missing.append("float_shares")
    else:
        cap_yi = float_cap / 1e8
        if cap_yi <= 50:
            points["float_cap"] = 4.0
        elif cap_yi <= 100:
            points["float_cap"] = 3.0
        elif cap_yi <= 200:
            points["float_cap"] = 2.0
        else:
            points["float_cap"] = 1.0
            risks.append(f"流通市值 {cap_yi:.1f} 亿偏高，短线弹性受限")
    if amount is None:
        points["amount"] = 1.5
        missing.append("amount")
    else:
        amt_yi = amount / 1e8
        if 3.0 <= amt_yi <= 30.0:
            points["amount"] = 3.0
        elif 1.0 <= amt_yi < 3.0 or 30.0 < amt_yi <= 80.0:
            points["amount"] = 2.0
        else:
            points["amount"] = 1.0
            if amt_yi < 1.0:
                risks.append(f"成交额 {amt_yi:.2f} 亿偏小")
    if price is None:
        points["price_band"] = 1.5
    elif 5.0 <= price <= 30.0:
        points["price_band"] = 3.0
    elif 3.0 <= price < 5.0 or 30.0 < price <= 50.0:
        points["price_band"] = 2.0
    else:
        points["price_band"] = 1.0
    dims["cap_liquidity"] = min(10.0, round(points["float_cap"] + points["amount"] + points["price_band"], 2))

    # ---------------- 6) 市场环境 8
    sentiment = safe_float((market or {}).get("sentiment_score"))
    limit_count = safe_float((market or {}).get("limit_count"))
    broken_rate = safe_float((market or {}).get("broken_rate"))
    if sentiment is None:
        points["market_sentiment"] = 2.0
        missing.append("market")
    else:
        points["market_sentiment"] = round(_clamp(sentiment, 0, 100) / 100.0 * 4.0, 2)
        if sentiment < 32:
            risks.append("市场情绪偏低")
    if limit_count is None:
        points["market_limit_count"] = 1.0
    elif limit_count >= 60:
        points["market_limit_count"] = 2.0
    elif limit_count >= 40:
        points["market_limit_count"] = 1.5
    elif limit_count >= 20:
        points["market_limit_count"] = 1.0
    else:
        points["market_limit_count"] = 0.5
    if broken_rate is None:
        points["market_seal_env"] = 1.0
    elif broken_rate <= 20:
        points["market_seal_env"] = 2.0
    elif broken_rate <= 35:
        points["market_seal_env"] = 1.5
    elif broken_rate <= 50:
        points["market_seal_env"] = 1.0
    else:
        points["market_seal_env"] = 0.5
        risks.append(f"市场开板率 {broken_rate:.1f}% 偏高")
    dims["market_context"] = min(8.0, round(points["market_sentiment"] + points["market_limit_count"] + points["market_seal_env"], 2))

    # ---------------- 7) 涨停基因/股性 12
    gene = _compute_stock_gene(bars, bi, snap["closed_by_code"].get(code, {}), snap["hit_by_code"].get(code, {}))
    w_seal = gene.get("seal_success_wilson")
    if w_seal is None:
        points["gene_seal_success"] = 1.75
        missing.append("gene_sample")
    elif w_seal >= 0.80:
        points["gene_seal_success"] = 3.5
    elif w_seal >= 0.65:
        points["gene_seal_success"] = 2.5
    elif w_seal >= 0.50:
        points["gene_seal_success"] = 1.5
    else:
        points["gene_seal_success"] = 0.5
    w_first = gene.get("first_board_seal_wilson")
    if w_first is None:
        points["gene_first_seal"] = 1.5
    elif w_first >= 0.75:
        points["gene_first_seal"] = 3.0
        reasons.append("历史首板封板率较高")
    elif w_first >= 0.60:
        points["gene_first_seal"] = 2.2
    elif w_first >= 0.45:
        points["gene_first_seal"] = 1.4
    else:
        points["gene_first_seal"] = 0.6
    w_red = gene.get("next_close_red_wilson")
    if w_red is None:
        points["gene_next_red"] = 1.0
    elif w_red >= 0.55:
        points["gene_next_red"] = 2.0
    elif w_red >= 0.45:
        points["gene_next_red"] = 1.4
    else:
        points["gene_next_red"] = 0.8
    open_prem = gene.get("next_open_premium_shrunk_pct")
    if open_prem is None:
        points["gene_open_premium"] = 0.75
    elif open_prem >= 2.0:
        points["gene_open_premium"] = 1.5
    elif open_prem >= 0.5:
        points["gene_open_premium"] = 1.1
    elif open_prem >= 0.0:
        points["gene_open_premium"] = 0.7
    else:
        points["gene_open_premium"] = 0.3
    rc = int(gene.get("limit_count_20d") or 0)
    if 2 <= rc <= 4:
        points["gene_recent_count"] = 2.0
        reasons.append(f"近20日涨停 {rc} 次，股性活跃")
    elif rc in (1, 5):
        points["gene_recent_count"] = 1.5
    elif rc > 5:
        points["gene_recent_count"] = 1.0
        risks.append(f"近20日涨停 {rc} 次，情绪拥挤")
    else:
        points["gene_recent_count"] = 1.0
    dims["limit_gene"] = min(12.0, round(points["gene_seal_success"] + points["gene_first_seal"] + points["gene_next_red"]
                                               + points["gene_open_premium"] + points["gene_recent_count"], 2))

    # ---------------- 8) 龙虎榜与游资资金 5
    seat_rows = list((snap["seat_by_date_code"].get(trade_date) or {}).get(code) or [])
    on_lhb = bool(seat_rows) or code in (snap["lhb_by_date"].get(trade_date) or set())
    lhb_date_available = trade_date in snap["lhb_by_date"] or trade_date in snap["seat_by_date_code"]
    if not lhb_date_available:
        missing.append("lhb_date")
        points["lhb_net_buy"] = 1.25
        lhb_net = None
    elif not on_lhb:
        points["lhb_net_buy"] = 1.5
        lhb_net = None
    else:
        buy_rows = [r for r in seat_rows if str(r.get("side")) == "buy"]
        sell_rows = [r for r in seat_rows if str(r.get("side")) == "sell"]
        if buy_rows or sell_rows:
            lhb_net = sum(safe_float(r.get("buy_amount_wan")) or 0.0 for r in buy_rows) - sum(
                safe_float(r.get("sell_amount_wan")) or 0.0 for r in sell_rows)
            if lhb_net > 0:
                points["lhb_net_buy"] = 2.5
                reasons.append(f"龙虎榜净买 {lhb_net:.0f} 万")
            else:
                points["lhb_net_buy"] = 0.5
                risks.append(f"龙虎榜净卖出 {-lhb_net:.0f} 万")
        else:
            lhb_net = None
            points["lhb_net_buy"] = 1.5
    # 近20日同营业部反复买入
    dates = snap["dates"]
    window_start = max(0, di - 19)
    window_dates = {dates[j] for j in range(window_start, di + 1)}
    buy_seat_days: dict[str, set[str]] = defaultdict(set)
    for d_hist, rows in (snap["seat_by_code_date"].get(code) or {}).items():
        if d_hist not in window_dates:
            continue
        for r in rows:
            if str(r.get("side")) == "buy":
                buy_seat_days[str(r.get("seat_code"))].add(d_hist)
    same_broker_count = sum(1 for s in buy_seat_days.values() if len(s) >= 2)
    if not lhb_date_available:
        points["same_broker"] = 0.75
    elif same_broker_count >= 2:
        points["same_broker"] = 1.5
        reasons.append(f"近20日 {same_broker_count} 家营业部反复买入")
    elif same_broker_count >= 1:
        points["same_broker"] = 0.9
    else:
        points["same_broker"] = 0.3
    profiles = snap.get("seat_profiles") or {}
    active_seats = 0
    for r in seat_rows:
        if str(r.get("side")) != "buy":
            continue
        prof = profiles.get(str(r.get("seat_code"))) or {}
        cat = prof.get("category") or _classify_seat_name(str(r.get("seat_name") or ""))[0]
        if cat in ("活跃营业部", "机构席位", "互联互通席位"):
            active_seats += 1
    if not lhb_date_available or not seat_rows:
        points["hot_seat"] = 0.5
    elif active_seats >= 1:
        points["hot_seat"] = 1.0
        reasons.append("买方出现活跃/机构席位")
    else:
        points["hot_seat"] = 0.0
    dims["capital_lhb"] = min(5.0, round(points["lhb_net_buy"] + points["same_broker"] + points["hot_seat"], 2))

    # ---------------- 9) 竞价承接与实体强度 5
    gap = _pct(qfq_open, prev_close)
    if gap is None:
        points["open_gap"] = 1.0
        missing.append("prev_close")
    elif -1.0 <= gap <= 4.0:
        points["open_gap"] = 2.0
    elif 4.0 < gap <= 7.0:
        points["open_gap"] = 1.5
    elif gap < -1.0:
        points["open_gap"] = 1.0
    else:
        points["open_gap"] = 0.8
        risks.append(f"竞价高开 {gap:.1f}%，追高性价比下降")
    entity = _pct(qfq_close, qfq_open)
    if entity is None:
        points["entity_strength"] = 1.0
    elif entity >= 7.0:
        points["entity_strength"] = 2.0
    elif entity >= 3.0:
        points["entity_strength"] = 1.5
    elif entity >= 0.0:
        points["entity_strength"] = 1.0
    else:
        points["entity_strength"] = 0.3
    ma7 = safe_float((tech.get("ma") or {}).get("ma7"))
    ma20 = safe_float((tech.get("ma") or {}).get("ma20"))
    if ma7 is None or ma20 is None or ma20 <= 0:
        points["ma7_m20"] = 0.5
    else:
        ratio = ma7 / ma20
        points["ma7_m20"] = 1.0 if ratio > 1.03 else (0.7 if ratio > 1.0 else 0.3)
    dims["auction_strength"] = min(5.0, round(points["open_gap"] + points["entity_strength"] + points["ma7_m20"], 2))

    score = round(min(100.0, sum(dims.values())), 1)
    grade = next(g for g in FIRST_BOARD_GRADES if score >= g["min"])

    # 置信度（独立于评分，证据越完整越高）
    conf = 0.90
    if seal is None:
        conf -= 0.08
    if "lhb_date" in missing:
        conf -= 0.05
    if not sc or sector_metric is None:
        conf -= 0.08
    bar_count = int(tech.get("bar_count") or 0)
    if bar_count < 60:
        conf -= 0.12
    elif bar_count < 120:
        conf -= 0.04
    if int(gene.get("sample_events") or 0) < 3:
        conf -= 0.08
    elif int(gene.get("sample_events") or 0) < 10:
        conf -= 0.03
    if not float_shares:
        conf -= 0.03
    if not market:
        conf -= 0.04
    if qfq_close is None:
        conf -= 0.15
    confidence = round(max(0.35, min(0.95, conf)), 2)
    if not risks:
        risks.append("未触发明显风险标签")
    if not reasons:
        reasons.append("首板基础条件满足，但优势信号不突出")

    metrics.update({
        "open_num": _round(open_num, 0), "limit_up_type": ltype or None,
        "seal_status": sealing or None, "turnover_rate": _round(turnover, 2),
        "volume_ratio5": vr, "amplitude_pct": amp, "amount_yuan": _round(amount, 0),
        "amount_yi": _round(amount / 1e8, 2) if amount is not None else None,
        "float_shares": _round(float_shares, 0), "float_cap_yuan": _round(float_cap, 0),
        "float_cap_yi": _round(float_cap / 1e8, 2) if float_cap is not None else None,
        "price": _round(price, 2), "pool_price": _round(pool_price, 2), "qfq_close": _round(qfq_close, 2),
        "prev_close": _round(prev_close, 3), "open": _round(qfq_open, 2), "high": _round(qfq_high, 2), "low": _round(qfq_low, 2),
        "pct_change": _round(pct, 2),
        "ma": tech.get("ma") or {}, "ma_alignment": align,
        "alpha158": tech.get("alpha158") or {},
        "rsi14": tech.get("rsi14"), "macd_dif": tech.get("macd_dif"), "macd_dea": tech.get("macd_dea"),
        "macd_hist": tech.get("macd_hist"), "kdj_k": tech.get("kdj_k"), "kdj_d": tech.get("kdj_d"),
        "kdj_j": tech.get("kdj_j"), "atr14_pct": tech.get("atr14_pct"), "avg_amp20": tech.get("avg_amp20"),
        "bar_count": bar_count,
        "sector_code": sector_code or None, "sector_name": sector_name or None,
        "sector_limit_count": sec_limit, "sector_first_count": sec_first, "sector_chain_count": sec_chain,
        "sector_strength": _round(safe_float((sector_metric or {}).get("strength")), 1),
        "sector_rank": (sector_metric or {}).get("rank"), "sector_total": (sector_metric or {}).get("total"),
        "market_stage": (market or {}).get("stage"), "market_sentiment_score": _round(sentiment, 1),
        "market_limit_count": int(limit_count) if limit_count is not None else None,
        "market_broken_rate": _round(broken_rate, 1),
        "market_max_streak": (market or {}).get("max_streak"),
        "gene": gene,
        "lhb_data_available": lhb_date_available, "lhb_on_list": on_lhb,
        "lhb_net_buy_wan": _round(lhb_net, 1) if lhb_net is not None else None,
        "same_broker_count": same_broker_count, "active_seat_count": active_seats,
        "open_gap_pct": _round(gap, 2), "entity_pct": _round(entity, 2),
        "ma7_m20": _round(ma7 / ma20, 4) if (ma7 and ma20) else None,
        "factor_points": {k: round(v, 2) for k, v in points.items()},
        "data_missing": list(dict.fromkeys(missing)),
    })
    return {
        "date": trade_date, "code": code, "name": name,
        "close": _round(qfq_close, 2), "pct": _round(pct, 2),
        "price": _round(price, 2),
        "score": score, "grade": grade["key"], "grade_label": grade["label"],
        "confidence": confidence, "sector_code": sector_code or None, "sector_name": sector_name or None,
        "dims": dims, "reasons": reasons[:8], "risks": risks[:8], "metrics": metrics,
    }


# ------------------------------------------------------------------ 每日筛选与全部硬过滤
def _hard_filter_reasons(row: Mapping[str, Any], snap: Mapping[str, Any], bars: Sequence[tuple] | None,
                         bi: int | None, trade_date: str) -> list[str]:
    code = str(row.get("stock_code") or "")
    basic = snap["basic"].get(code, {})
    name = str(row.get("name") or basic.get("name") or "")
    reasons: list[str] = []
    if not _is_main_board(code):
        reasons.append("非沪深主板")
    if is_st_name(name) or is_delisting_name(name) or int(basic.get("is_st") or 0) == 1 or int(basic.get("is_delisting") or 0) == 1:
        reasons.append("ST/退市风险")
    if not _is_first_board_text(row.get("high_days")):
        reasons.append("非首板")
    if int(row.get("is_new") or 0) == 1:
        reasons.append("新股/次新股")
    age = _listing_age_days(basic.get("list_date"), trade_date)
    if age is not None and age < MIN_LISTING_DAYS:
        reasons.append(f"上市未满{MIN_LISTING_DAYS}天")
    seal = snap["seal_by_key"].get((trade_date, code))
    if seal is not None and int(seal.get("closed_at_limit") or 0) == 0:
        reasons.append("收盘未封住")
    if bars is None or bi is None:
        reasons.append("行情数据缺失")
    else:
        amt = safe_float(bars[bi][8])
        if amt is not None and amt < MIN_AMOUNT:
            reasons.append("成交额低于5000万")
    return reasons


def _screen_first_board_date(
    snap: Mapping[str, Any], di: int, *,
    market: Mapping[str, Any] | None = None,
    sectors: Mapping[str, Mapping[str, Any]] | None = None,
    sector_stats: Mapping[str, Counter] | None = None,
) -> dict[str, Any]:
    dates = snap["dates"]
    trade_date = dates[di]
    pool_rows = snap["pool_by_date"].get(trade_date, [])
    market = market if market is not None else (snap["market_by_di"][di] if "market_by_di" in snap else {})
    sectors = sectors if sectors is not None else (snap["sectors_by_di"][di] if "sectors_by_di" in snap else {})
    sector_stats = sector_stats if sector_stats is not None else _sector_pool_stats(pool_rows, snap)
    candidates: list[dict[str, Any]] = []
    excluded: Counter = Counter()
    filtered_rows = 0
    for row in pool_rows:
        code = str(row.get("stock_code") or "")
        bars = snap["bars_by_code"].get(code)
        bi = (snap["pos_by_code"].get(code) or {}).get(di)
        reasons = _hard_filter_reasons(row, snap, bars, bi, trade_date)
        if reasons:
            filtered_rows += 1
            for r in reasons:
                excluded[r] += 1
            continue
        sc = (snap["sector_map"].get(code) or ("", ""))[0]
        sec_metric = (sectors or {}).get(sc) if sc else None
        c = _score_first_board_candidate(
            row, trade_date=trade_date, di=di, snap=snap, market=market,
            sector_metric=sec_metric, sector_stats=sector_stats, bars=bars, bi=int(bi),
        )
        candidates.append(c)
    candidates.sort(key=lambda c: (-float(c["score"]), -float(c["confidence"]), c["code"]))
    for idx, c in enumerate(candidates, 1):
        c["rank"] = idx
    avg_score = round(sum(c["score"] for c in candidates) / len(candidates), 2) if candidates else None
    return {
        "trade_date": trade_date, "pool_count": len(pool_rows), "universe_count": len(pool_rows),
        "first_board_count": len(candidates),
        "filtered_count": int(filtered_rows),
        "strong_count": sum(1 for c in candidates if c["grade"] == "strong"),
        "avg_score": avg_score,
        "market": dict(market or {}),
        "excluded_reasons": dict(excluded),
        "candidates": candidates,
    }


# ------------------------------------------------------------------ 数据库表与持久化
FIRST_BOARD_SCHEMA = """
CREATE TABLE IF NOT EXISTS first_board_runs (
    trade_date TEXT PRIMARY KEY,
    generated_at TEXT NOT NULL,
    universe_count INTEGER NOT NULL DEFAULT 0,
    pool_count INTEGER NOT NULL DEFAULT 0,
    first_board_count INTEGER NOT NULL DEFAULT 0,
    filtered_count INTEGER NOT NULL DEFAULT 0,
    strong_count INTEGER NOT NULL DEFAULT 0,
    avg_score REAL,
    market_json TEXT,
    excluded_json TEXT,
    meta_json TEXT
);
CREATE TABLE IF NOT EXISTS first_board_candidates (
    trade_date TEXT NOT NULL,
    stock_code TEXT NOT NULL,
    stock_name TEXT,
    close REAL,
    pct_change REAL,
    score REAL NOT NULL DEFAULT 0,
    grade TEXT,
    grade_label TEXT,
    confidence REAL,
    rank INTEGER,
    sector_code TEXT,
    sector_name TEXT,
    dims_json TEXT,
    metrics_json TEXT,
    reasons_json TEXT,
    risks_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, stock_code)
);
CREATE INDEX IF NOT EXISTS idx_fb_date ON first_board_candidates(trade_date);
"""


def _ensure_first_board_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(FIRST_BOARD_SCHEMA)


def _save_first_board_result(conn: sqlite3.Connection, result: Mapping[str, Any], generated_at: str) -> None:
    d = result["trade_date"]
    with conn:
        conn.execute("DELETE FROM first_board_candidates WHERE trade_date=?", (d,))
        rows = []
        for c in result.get("candidates") or []:
            rows.append((
                d, c["code"], c.get("name"), c.get("close"), c.get("pct"),
                c.get("score"), c.get("grade"), c.get("grade_label"), c.get("confidence"),
                c.get("rank"), c.get("sector_code"), c.get("sector_name"),
                json.dumps(c.get("dims") or {}, ensure_ascii=False),
                json.dumps(c.get("metrics") or {}, ensure_ascii=False),
                json.dumps(c.get("reasons") or [], ensure_ascii=False),
                json.dumps(c.get("risks") or [], ensure_ascii=False),
                generated_at,
            ))
        if rows:
            conn.executemany(
                "INSERT OR REPLACE INTO first_board_candidates(trade_date, stock_code, stock_name, close, pct_change, "
                "score, grade, grade_label, confidence, rank, sector_code, sector_name, dims_json, metrics_json, "
                "reasons_json, risks_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.execute(
            "INSERT OR REPLACE INTO first_board_runs(trade_date, generated_at, universe_count, pool_count, "
            "first_board_count, filtered_count, strong_count, avg_score, market_json, excluded_json, meta_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (d, generated_at, int(result.get("universe_count") or 0), int(result.get("pool_count") or 0),
             int(result.get("first_board_count") or 0), int(result.get("filtered_count") or 0),
             int(result.get("strong_count") or 0), result.get("avg_score"),
             json.dumps(result.get("market") or {}, ensure_ascii=False),
             json.dumps(result.get("excluded_reasons") or {}, ensure_ascii=False),
             json.dumps({"model_version": FIRST_BOARD_MODEL_VERSION,
                         "factor_count": len(FIRST_BOARD_FACTORS),
                         "weights": FIRST_BOARD_WEIGHTS}, ensure_ascii=False)))


def run_first_board_for_date(settings: Any, trade_date: str) -> dict[str, Any]:
    snap = _load_first_board_snapshot(settings)
    di = snap["date_index"].get(trade_date)
    if di is None:
        raise ValueError(f"主数据库中没有交易日 {trade_date} 的行情数据，无法运行首板因子模型")
    res = _screen_first_board_date(snap, di)
    generated_at = now_iso()
    conn = connect_hot_behavior(settings)
    try:
        _ensure_first_board_schema(conn)
        _save_first_board_result(conn, res, generated_at)
        with conn:
            for k, v in (("first_board_model_version", FIRST_BOARD_MODEL_VERSION),
                         ("first_board_last_screen_at", generated_at)):
                conn.execute("INSERT INTO model_meta(key, value, updated_at) VALUES (?,?,?) "
                             "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                             (k, v, generated_at))
    finally:
        conn.close()
    return {k: v for k, v in res.items() if k != "candidates"} | {
        "candidates": res["candidates"], "generated_at": generated_at}


def backfill_first_board(settings: Any, *, lookback_days: int = 125, progress_callback: Any = None) -> dict[str, Any]:
    snap = _load_first_board_snapshot(settings)
    dates = snap["dates"]
    if not dates:
        return {"days": 0, "candidates": 0, "latest_date": None}
    # 有涨停池数据的交易日才生成候选；保留最近 lookback_days 个交易日
    pool_dates = [d for d in dates if snap["pool_by_date"].get(d)]
    selected = pool_dates[-max(1, int(lookback_days)):]
    conn = connect_hot_behavior(settings)
    generated_at = now_iso()
    days = total_candidates = total_strong = 0
    done_dates: list[str] = []
    try:
        _ensure_first_board_schema(conn)
        for n, d in enumerate(selected):
            di = snap["date_index"][d]
            res = _screen_first_board_date(snap, di)
            _save_first_board_result(conn, res, generated_at)
            days += 1
            total_candidates += int(res["first_board_count"])
            total_strong += int(res["strong_count"])
            done_dates.append(d)
            if progress_callback:
                try:
                    progress_callback(d, n + 1, len(selected), res["first_board_count"], res["strong_count"])
                except Exception:  # noqa: BLE001
                    pass
        with conn:
            for k, v in (("first_board_model_version", FIRST_BOARD_MODEL_VERSION),
                         ("first_board_last_screen_at", generated_at),
                         ("first_board_last_backfill_at", generated_at)):
                conn.execute("INSERT INTO model_meta(key, value, updated_at) VALUES (?,?,?) "
                             "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                             (k, v, generated_at))
    finally:
        conn.close()
    return {"days": days, "candidates": total_candidates, "strong": total_strong,
            "dates": done_dates, "latest_date": done_dates[-1] if done_dates else None,
            "generated_at": generated_at}


# ------------------------------------------------------------------ 网页数据快照
def _empty_first_board_payload() -> dict[str, Any]:
    return {
        "empty": True,
        "meta": {
            "model_name": FIRST_BOARD_MODEL_NAME, "version": FIRST_BOARD_MODEL_VERSION,
            "generated_at": None,
            "description": "首板晋级潜力研究：GitHub 高星开源因子（QLib Alpha158 / TA-Lib 等）+ 同花顺涨停池/封板记录/龙虎榜/板块",
            "dimensions": FIRST_BOARD_DIMENSIONS, "weights": FIRST_BOARD_WEIGHTS,
            "factors": FIRST_BOARD_FACTORS, "grades": FIRST_BOARD_GRADES,
            "github_sources": GITHUB_SOURCES, "secondary_references": SECONDARY_REFERENCES,
            "notes": FIRST_BOARD_NOTES, "star_snapshot_date": STAR_SNAPSHOT_DATE,
            "data_quality": {},
        },
        "dates": [], "runs": [], "candidates_by_date": {}, "total_candidates": 0,
        "total_days": 0, "latest_date": None, "performance": {}, "latest_market": {},
    }


def load_first_board_payload(settings: Any) -> dict[str, Any]:
    path = hot_behavior_db_path(settings)
    if not path.exists():
        return _empty_first_board_payload()
    try:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            _ensure_first_board_schema(conn)
            runs = [dict(r) for r in conn.execute("SELECT * FROM first_board_runs ORDER BY trade_date DESC").fetchall()]
            if not runs:
                return _empty_first_board_payload()
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM first_board_candidates ORDER BY trade_date DESC, score DESC, stock_code").fetchall()]
            meta_rows = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM model_meta").fetchall()}
        finally:
            conn.close()
        candidates_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            try:
                dims = json.loads(r.get("dims_json") or "{}")
            except Exception:  # noqa: BLE001
                dims = {}
            try:
                metrics = json.loads(r.get("metrics_json") or "{}")
            except Exception:  # noqa: BLE001
                metrics = {}
            try:
                reasons = json.loads(r.get("reasons_json") or "[]")
            except Exception:  # noqa: BLE001
                reasons = []
            try:
                risks = json.loads(r.get("risks_json") or "[]")
            except Exception:  # noqa: BLE001
                risks = []
            candidates_by_date[r["trade_date"]].append({
                "id": f"{r['trade_date']}-{r['stock_code']}", "date": r["trade_date"],
                "code": r["stock_code"], "name": r.get("stock_name"),
                "close": r.get("close"), "pct": r.get("pct_change"),
                "price": (metrics.get("price") if isinstance(metrics, dict) else None),
                "score": r.get("score"), "grade": r.get("grade"), "grade_label": r.get("grade_label"),
                "confidence": r.get("confidence"), "rank": r.get("rank"),
                "sector_code": r.get("sector_code"), "sector_name": r.get("sector_name"),
                "dims": dims, "metrics": metrics, "reasons": reasons, "risks": risks,
            })
        _attach_forward_metrics(candidates_by_date, Path(settings.db_path))
        all_c = [c for lst in candidates_by_date.values() for c in lst]
        performance = {
            "all": _group_stats(all_c),
            "strong": _group_stats([c for c in all_c if c.get("grade") == "strong"]),
            "watch": _group_stats([c for c in all_c if c.get("grade") == "watch"]),
            "potential": _group_stats([c for c in all_c if c.get("grade") == "potential"]),
            "observe": _group_stats([c for c in all_c if c.get("grade") == "observe"]),
            "high_conf": _group_stats([c for c in all_c if float(c.get("confidence") or 0) >= 0.75]),
            "low_conf": _group_stats([c for c in all_c if float(c.get("confidence") or 0) < 0.75]),
        }
        enriched_runs = []
        for r in runs:
            d = r["trade_date"]
            day_c = candidates_by_date.get(d, [])
            enriched_runs.append({
                "date": d, "generated_at": r.get("generated_at"),
                "universe": r.get("universe_count"), "pool_count": r.get("pool_count"),
                "first_board_count": r.get("first_board_count"),
                "filtered_count": r.get("filtered_count"), "strong_count": r.get("strong_count"),
                "avg_score": r.get("avg_score"),
                "grade_counts": {g["key"]: sum(1 for c in day_c if c.get("grade") == g["key"]) for g in FIRST_BOARD_GRADES},
                "stats": _group_stats(day_c),
            })
        latest = runs[0]
        try:
            latest_market = json.loads(latest.get("market_json") or "{}")
        except Exception:  # noqa: BLE001
            latest_market = {}
        # 数据覆盖与样本质量
        n = max(1, len(all_c))
        seal_cov = sum(1 for c in all_c if (c.get("metrics") or {}).get("seal_status")) / n
        lhb_cov = sum(1 for c in all_c if (c.get("metrics") or {}).get("lhb_data_available")) / n
        sector_cov = sum(1 for c in all_c if c.get("sector_code")) / n
        gene_cov = sum(1 for c in all_c if ((c.get("metrics") or {}).get("gene") or {}).get("sample_events", 0) >= 3) / n
        avg_conf = sum(float(c.get("confidence") or 0) for c in all_c) / n
        data_quality = {
            "seal_detail_coverage": round(seal_cov * 100, 1),
            "lhb_date_coverage": round(lhb_cov * 100, 1),
            "sector_coverage": round(sector_cov * 100, 1),
            "gene_sample_coverage": round(gene_cov * 100, 1),
            "avg_confidence": round(avg_conf, 2),
        }
        meta = {
            "model_name": FIRST_BOARD_MODEL_NAME, "version": FIRST_BOARD_MODEL_VERSION,
            "generated_at": latest.get("generated_at"),
            "description": "首板晋级潜力研究：GitHub 高星开源因子（QLib Alpha158 / TA-Lib 等）+ 同花顺涨停池/封板记录/龙虎榜/板块",
            "dimensions": FIRST_BOARD_DIMENSIONS, "weights": FIRST_BOARD_WEIGHTS,
            "factors": FIRST_BOARD_FACTORS, "grades": FIRST_BOARD_GRADES,
            "github_sources": GITHUB_SOURCES, "secondary_references": SECONDARY_REFERENCES,
            "notes": FIRST_BOARD_NOTES, "star_snapshot_date": STAR_SNAPSHOT_DATE,
            "criteria": {
                "universe": "沪深主板（60/00）且非 ST/退市；涨停池高连板高度=1（首板）",
                "hard_filters": [f"上市满 {MIN_LISTING_DAYS} 天", "非新股/次新", "收盘封住涨停", "当日成交额 ≥ 5000 万元"],
                "missing_policy": "缺失字段按中性分计分并降低置信度；不伪造 L2/封单/人气字段",
            },
            "data_stats": {"first_board_last_backfill_at": meta_rows.get("first_board_last_backfill_at"),
                           "first_board_last_screen_at": meta_rows.get("first_board_last_screen_at")},
            "data_quality": data_quality,
            "latest_market": latest_market,
        }
        return {
            "empty": False, "meta": meta,
            "dates": [r["trade_date"] for r in runs], "runs": enriched_runs,
            "candidates_by_date": {d: candidates_by_date.get(d, []) for d in [r["trade_date"] for r in runs]},
            "total_candidates": len(all_c), "total_days": len(runs),
            "latest_date": latest["trade_date"], "performance": performance,
            "latest_market": latest_market,
        }
    except Exception:  # noqa: BLE001 - 模型库损坏时优雅降级
        return _empty_first_board_payload()


def export_first_board_csv(settings: Any, trade_date: str | None = None) -> str:
    payload = load_first_board_payload(settings)
    dates = [trade_date] if trade_date else list(payload.get("dates") or [])
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["交易日", "排名", "股票代码", "股票名称", "评分", "评级", "置信度", "收盘价", "涨跌幅%",
                "涨停价", "换手率%", "5日量比", "振幅%", "成交额(亿)", "流通市值(亿)", "行业/板块",
                "封板状态", "开板次数", "上板形态", "涨停基因封板率", "首板封板率", "龙虎榜净买(万)",
                "同营业部次数", "市场阶段", "理由", "风险", "次日收益%", "5日收益%", "10日收益%"])
    for d in dates:
        for c in (payload.get("candidates_by_date") or {}).get(d, []):
            m = c.get("metrics") or {}
            gene = m.get("gene") or {}
            w.writerow([
                d, c.get("rank"), c.get("code"), c.get("name"), c.get("score"), c.get("grade_label"),
                c.get("confidence"), c.get("close"), c.get("pct"), m.get("price"), m.get("turnover_rate"),
                m.get("volume_ratio5"), m.get("amplitude_pct"), m.get("amount_yi"), m.get("float_cap_yi"),
                c.get("sector_name"), m.get("seal_status"), m.get("open_num"), m.get("limit_up_type"),
                gene.get("seal_success_rate"), gene.get("first_board_seal_rate"), m.get("lhb_net_buy_wan"),
                m.get("same_broker_count"), m.get("market_stage"), "；".join(c.get("reasons") or []),
                "；".join(c.get("risks") or []), c.get("f1"), c.get("f5"), c.get("f10"),
            ])
    return buf.getvalue()
