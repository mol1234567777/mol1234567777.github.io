# -*- coding: utf-8 -*-
"""全局配置与常量（A股异常涨停分析系统 V1.1）。"""
from __future__ import annotations

import os
from dataclasses import dataclass, replace
from datetime import time as dt_time, timedelta, timezone
from pathlib import Path
from typing import Any

APP_NAME = "A股异常涨停分析系统"
APP_VERSION = "1.2.0"
SCHEMA_VERSION = 5
PHASE_NAME = "V1.2：个人简化网站版（每日自动更新增强）"

BASE_DIR = Path(__file__).resolve().parent
WEB_STATIC_DIR = BASE_DIR / "web" / "static"
SHANGHAI_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")

SOURCE_CALENDAR = "akshare:sina_calendar"
SOURCE_SSE = "akshare:sse_official"
SOURCE_SZSE = "akshare:szse_official"
SOURCE_EASTMONEY = "akshare:eastmoney"
SOURCE_SINA = "akshare:sina"
SOURCE_THS = "ths:10jqka"
SOURCE_THS_POOL = "ths:limit_up_pool"
SOURCE_THS_REALTIME = "ths:realtime"
SOURCE_BAOSTOCK = "baostock"
SOURCE_LIMIT = "computed:exchange_rules_v1"
SOURCE_STATUS_HISTORY = "derived:status_history_v1"
SOURCE_SEAL_RECORDS = "derived:limit_seal_v1"

SUPPORTED_PROVIDERS = ("eastmoney", "ths", "baostock", "sina")
# 同花顺 K 线在批量并发下更稳定；东方财富接口对高频请求敏感，降级为备用，避免批量采集被限流拖慢。
DEFAULT_PROVIDER_ORDER = ("ths", "eastmoney", "baostock", "sina")
MAIN_BOARD_CODE_PREFIXES = ("60", "00")
BOARD_MAIN = "主板"

# 涨跌停规则
REGISTRATION_REFORM_DATE = "2023-04-10"
RULE_MAIN_10 = "main_board_10pct"
RULE_MAIN_10_ASSUMED = "main_board_10pct_assumed"
RULE_ST_5 = "st_5pct"
RULE_IPO_NO_LIMIT = "ipo_no_limit_first_5d"
RULE_IPO_FIRST_DAY_44 = "ipo_first_day_44pct_cap"

# 可信前收盘价口径
VERIFIED_PREV_CLOSE_SOURCES = {
    "provider_preclose", "close_minus_change", "ths_realtime_official", "previous_close_normal",
}

EXPORT_DIR_NAME = "exports"
LOG_DIR_NAME = "logs"
CACHE_DIR_NAME = "cache"

STATUS_LABELS = {"running": "运行中", "success": "成功", "partial": "部分成功", "failed": "失败"}
SEVERITY_LABELS = {"error": "错误", "warning": "警告", "info": "提示"}

# 每日自动运行建议时间表（实际执行根据行情数据源更新完成情况动态调整）
DAILY_SCHEDULE = (
    {"time": "15:30", "stage": "wait_market", "label": "等待当日行情数据更新"},
    {"time": "16:00", "stage": "fetch_market", "label": "获取全市场股票数据"},
    {"time": "16:10", "stage": "collect_basic_quotes", "label": "更新股票基本信息及行情"},
    {"time": "16:20", "stage": "screen", "label": "执行异常涨停筛选"},
    {"time": "16:30", "stage": "save_results", "label": "保存筛选结果"},
    {"time": "16:40", "stage": "history_forward", "label": "更新历史股票后续表现"},
    {"time": "16:50", "stage": "report", "label": "生成统计报告"},
    {"time": "17:00", "stage": "update_site", "label": "更新网站数据"},
)
DAILY_STEP_LABELS = {
    "wait_market": "等待当日行情数据更新",
    "fetch_market": "获取全市场股票/更新基本信息及行情",
    "validate_market": "校验行情完整性（正式结果门禁）",
    "screen": "执行异常涨停筛选",
    "save_results": "保存筛选结果",
    "hot_model": "执行旧版游资启动模型每日筛选（兼容）",
    "hot_behavior": "执行游资行为与趋势拐点模型每日筛选并收集信号",
    "history_forward": "更新历史股票后续表现",
    "report": "生成统计报告",
    "update_site": "更新网站数据（单文件 HTML）",
}
DAILY_STATUS_LABELS = {
    "running": "运行中", "success": "成功", "withheld": "未生成正式结果（行情未完整）",
    "failed": "失败", "skipped": "已跳过（重复执行保护）", "holiday": "非交易日跳过",
}
DAILY_STEP_STATUS_LABELS = {
    "running": "进行中", "success": "成功", "failed": "失败", "skipped": "已跳过", "timeout": "等待超时",
}
_SEVERITY_RANK = {"info": 0, "warning": 1, "error": 2}

# 筛选核心参数默认值（任务书确认参数，禁止擅自更改）
SCREEN_DEFAULT: dict[str, Any] = {
    "friction_days": 30, "first_board_days": 30, "max_range": 1.25,
    "min_turnover": 1.0, "max_turnover": 26.0, "min_price": 1.0, "max_price": 10.0,
    "require_no_gap": 1, "exclude_errors": 1,
}
SCREEN_LIMITS: dict[str, tuple[float, float]] = {
    "friction_days": (10, 60), "first_board_days": (10, 60), "max_range": (1.01, 5.0),
    "min_turnover": (0.0, 100.0), "max_turnover": (0.0, 100.0),
    "min_price": (0.1, 1000.0), "max_price": (0.1, 1000.0),
}
WEB_CONDITION_ORDER = ("price", "first_board", "range", "turnover", "gap", "data")
# 硬筛条件独立于 Web 展示顺序：即使展示配置变更也不会放宽策略筛选
HARD_CONDITION_KEYS = ("price", "first_board", "range", "turnover", "gap", "data")

# 研究指标窗口（暂不作为硬性筛选条件）
RESEARCH_WINDOW_DAYS = 30
FORWARD_HORIZONS = (1, 5, 10, 20)
B_HORIZONS = (5, 10, 20)
MAX_FORWARD_OBSERVATION_DAYS = 20


def validate_forward_horizons() -> None:
    """前瞻收益/回撤观察窗口必须覆盖 A/B 两组期限，避免少取观察数据或统计样本不一致。"""
    need = max(list(FORWARD_HORIZONS) + list(B_HORIZONS))
    if need > MAX_FORWARD_OBSERVATION_DAYS:
        raise ValueError(
            f"FORWARD_HORIZONS/B_HORIZONS 最大期限 {need} 超过 MAX_FORWARD_OBSERVATION_DAYS={MAX_FORWARD_OBSERVATION_DAYS}"
        )

LIMITATIONS = [
    "股票池来自当前交易所上市列表，已退市股票不在其中；历史窗口已新增 stock_status_history 逐日状态，但已退市股票仍需补充历史成分数据以进一步消除幸存者偏差。",
    "历史名称优先取同花顺官方涨停池当日名称，其余交易日沿用当前简称快照；历史 ST 状态仅取数据源字段、当日名称前缀或当日股票快照，无法确认时保留 NULL（未知）且不冒充历史状态；未知 ST 状态的历史交易日按 conservative 原则不入池。",
    "同花顺 K 线不提供停牌状态行：窗口内缺失的交易日若无法由交易状态表确认为停牌，按缺失行情处理；历史筛选按信号日及之前数据独立判断，不使用未来日期的数据质量问题。",
    "同花顺/新浪 K 线接口不直接提供历史逐日官方前收盘价：非除权日经不复权/前复权价差关系确认后，前收盘=上一交易日收盘；疑似除权除息日与 K 线首行标记为 pending，前收盘/涨停价留空，绝不用近似值反推。",
    "涨停口径已统一：closed_at_limit=收盘价达到按交易所规则计算的涨停价（规则口径）；sealed_limit_up=同花顺官方涨停池封板状态；hit_limit_up=核心策略口径，采用收盘涨停（closed_at_limit），官方涨停池仅作为封板验证来源。旧 is_limit_up 字段保留用于兼容（官方池校验日以官方为准）。",
    "同花顺官方涨停池为“封板涨停”口径：个别收盘价等于涨停价但盘中反复炸板、收盘未封住的股票会列入炸板池；封板/炸板/回封记录保存在 limit_up_seal_records。",
    "前复权价格按采集日的最新复权口径计算，未来除权除息后历史前复权价会变化；历史筛选依据必须在结果表中独立保存快照。",
    "研究指标（30日线性回归斜率、30日收盘价标准差、量比、额比）基于信号日之前 30 个交易日窗口计算，仅作研究展示，暂不参与硬性筛选。",
]


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是整数，当前值：{value!r}") from exc


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是数字，当前值：{value!r}") from exc


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if not value:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _env_time(name: str, default: dt_time) -> dt_time:
    value = os.getenv(name)
    if not value:
        return default
    try:
        h, m = value.strip().split(":", 1)
        return dt_time(int(h), int(m))
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"环境变量 {name} 必须是 HH:MM 格式，当前值：{value!r}") from exc


def _env_providers(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    value = os.getenv(name)
    if not value:
        return default
    providers = tuple(p.strip().lower() for p in value.split(",") if p.strip())
    unknown = [p for p in providers if p not in SUPPORTED_PROVIDERS]
    if unknown:
        raise ValueError(f"环境变量 {name} 含未知数据源 {unknown}，可选：{list(SUPPORTED_PROVIDERS)}")
    return providers or default


@dataclass(frozen=True)
class Settings:
    """一次运行的配置快照。所有路径默认位于 data_dir 下，可用 CLI / 环境变量覆盖。"""

    data_dir: Path
    db_path: Path
    export_dir: Path
    log_dir: Path

    lookback_trading_days: int = 125
    min_required_trading_days: int = 60
    fetch_buffer_trading_days: int = 10
    # 每日采集后自动清理：保留最近 N 个交易日（默认 135 ≈ 半年：125 观察窗 + 10 日前收盘缓冲）
    retention_trading_days: int = 135
    retention_vacuum: bool = True

    quote_providers: tuple[str, ...] = DEFAULT_PROVIDER_ORDER
    max_workers: int = 24
    use_process_pool: bool = True
    max_retries: int = 2
    retry_backoff_seconds: float = 1.0

    data_cutoff: dt_time = dt_time(16, 0)
    min_target_date_coverage: float = 0.95
    max_failed_ratio: float = 0.02
    max_stocks: int | None = None

    # 每日自动任务保护参数
    daily_max_attempts: int = 3
    daily_retry_delay_seconds: float = 120.0
    daily_wait_poll_seconds: float = 60.0
    daily_max_wait_seconds: float = 7200.0


def make_settings(data_dir: str | os.PathLike[str] | None = None, **overrides: Any) -> Settings:
    """构造配置；data_dir 缺省取 ASLIMIT_DATA_DIR 或当前工作目录下 data/。"""
    if data_dir is None:
        data_dir = os.getenv("ASLIMIT_DATA_DIR") or str(Path.cwd() / "data")
    data_path = Path(data_dir).expanduser().resolve()
    db_path = Path(os.getenv("ASLIMIT_DB_PATH") or (data_path / "database.db"))
    export_dir = Path(os.getenv("ASLIMIT_EXPORT_DIR") or (data_path / EXPORT_DIR_NAME))
    log_dir = Path(os.getenv("ASLIMIT_LOG_DIR") or (data_path / LOG_DIR_NAME))
    max_stocks_raw = os.getenv("ASLIMIT_MAX_STOCKS")
    max_stocks = int(max_stocks_raw) if max_stocks_raw else None
    settings = Settings(
        data_dir=data_path,
        db_path=db_path,
        export_dir=export_dir,
        log_dir=log_dir,
        lookback_trading_days=_env_int("ASLIMIT_LOOKBACK_DAYS", 125),
        min_required_trading_days=_env_int("ASLIMIT_MIN_HISTORY_DAYS", 60),
        fetch_buffer_trading_days=_env_int("ASLIMIT_FETCH_BUFFER_DAYS", 10),
        retention_trading_days=_env_int("ASLIMIT_RETENTION_DAYS", 135),
        retention_vacuum=_env_bool("ASLIMIT_RETENTION_VACUUM", True),
        quote_providers=_env_providers("ASLIMIT_PROVIDERS", DEFAULT_PROVIDER_ORDER),
        max_workers=_env_int("ASLIMIT_MAX_WORKERS", 24),
        use_process_pool=_env_bool("ASLIMIT_USE_PROCESS_POOL", True),
        max_retries=_env_int("ASLIMIT_MAX_RETRIES", 2),
        retry_backoff_seconds=_env_float("ASLIMIT_RETRY_BACKOFF", 1.0),
        data_cutoff=_env_time("ASLIMIT_DATA_CUTOFF", dt_time(16, 0)),
        min_target_date_coverage=_env_float("ASLIMIT_MIN_TARGET_COVERAGE", 0.95),
        max_failed_ratio=_env_float("ASLIMIT_MAX_FAILED_RATIO", 0.02),
        max_stocks=max_stocks,
        daily_max_attempts=_env_int("ASLIMIT_DAILY_MAX_ATTEMPTS", 3),
        daily_retry_delay_seconds=_env_float("ASLIMIT_DAILY_RETRY_DELAY", 120.0),
        daily_wait_poll_seconds=_env_float("ASLIMIT_DAILY_WAIT_POLL", 60.0),
        daily_max_wait_seconds=_env_float("ASLIMIT_DAILY_MAX_WAIT", 7200.0),
    )
    if overrides:
        settings = replace(settings, **overrides)
    if settings.lookback_trading_days < settings.min_required_trading_days:
        raise ValueError("lookback_trading_days 不能小于 min_required_trading_days")
    if settings.retention_trading_days < settings.lookback_trading_days + settings.fetch_buffer_trading_days:
        raise ValueError("retention_trading_days 至少应等于 lookback_trading_days + fetch_buffer_trading_days，"
                         "避免清理掉观察窗/前收盘缓冲所需历史数据")
    if settings.min_required_trading_days < 31:
        raise ValueError("min_required_trading_days 至少为 31（30 日观察窗口 + 涨停当日）")
    if settings.max_workers < 1:
        raise ValueError("max_workers 必须 >= 1")
    if settings.max_stocks is not None and settings.max_stocks < 1:
        raise ValueError("max_stocks 必须 >= 1")
    if settings.daily_max_attempts < 1:
        raise ValueError("daily_max_attempts 必须 >= 1")
    if settings.daily_retry_delay_seconds < 0 or settings.daily_wait_poll_seconds < 0 or settings.daily_max_wait_seconds < 0:
        raise ValueError("每日自动任务等待/重试时间不能为负")
    return settings
