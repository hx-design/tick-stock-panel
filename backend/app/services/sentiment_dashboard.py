"""每日市场情绪仪表盘 — 固定口径的整市场情绪层 (item 777)。

与既有模块的分工:
- market_overview_builder: 单日实时总览 (重算全量指标, 面向看板)。
- regime_builder: 多日环境时序 (口径随 preferences.exclude_st 漂移, 面向回测过滤)。
- 本模块: 每日一次的**固定口径**情绪快照 —— 涨跌停/炸板/连板梯队/晋级率/
  昨涨停溢价/大面/核按钮 + 退潮共振闸门 (advisory), 产出 JSON + Markdown。

口径固定原则 (CALIBRATION 即单一事实源, 写入每个 JSON):
- 涨跌停/炸板判定不依赖用户可编辑的自定义信号, 而是直接用引擎判定价列
  (limit_up_price / limit_down_price, 由 compute_limit_signals 产出), 在本模块
  内固定为: 涨停 = raw_close >= limit_up_price; 跌停 = raw_close <= limit_down_price;
  炸板 = raw_high >= limit_up_price 且 raw_close < limit_up_price。
- 剔除 ST/*ST (维表名称快照) 与北交所 (.BJ); 一字板计入涨停; 上市初期无涨跌幅
  限制日判定价为 null, 天然不产生涨停/跌停/炸板 (宽度指标照常计入)。

溢价参考价与除权: 昨日涨停股今日开盘/收盘溢价基于「昨收除权参考价」,
与涨跌停判定价同一基准 (复刻 compute_limit_signals 的 _prev_raw_close 逻辑:
adj 比例变化日用 前复权昨收/当日复权比例 还原, 否则用原始昨收)。
该公式在 enriched 分区「历史共用基准 + 除权日新基准」的存储方案下已实测正确。

闸门为建议性 (advisory) 输出: 只产出档位与读数, 不接入任何选股/审批流程。
"""
from __future__ import annotations

import logging
import math
from datetime import date, datetime
from pathlib import Path

import polars as pl

from app.parquet import parquet_glob, scan_parquet_compat
from app.price_limits import polars_is_risk_warning_name
from app.services.fs_utils import atomic_write_text

logger = logging.getLogger(__name__)

# ───────────────────────── 固定口径 (单一事实源) ─────────────────────────

CALIBRATION: dict = {
    "universe": "沪深两市全部股票; 剔除 ST/*ST(维表名称快照, 含 S*ST) 与北交所(.BJ); ETF/指数不计入",
    "limit_up": "收盘封住涨停: raw_close >= limit_up_price(引擎判定价, 含一字板)",
    "limit_down": "收盘封住跌停: raw_close <= limit_down_price",
    "broken_board": "炸板: raw_high >= limit_up_price 且 raw_close < limit_up_price(盘中触板收盘未封)",
    "broken_rate": "炸板率 = 炸板 / (涨停 + 炸板); 封板率 = 涨停 / (涨停 + 炸板)",
    "boards": "连板数取引擎递推列 consecutive_limit_ups; 最高连板/连板家数(>=2板)/首板(=1板)均由它派生",
    "new_listings": "上市初期无涨跌幅限制日不产生涨停/跌停/炸板(判定价为 null, 天然剔除); 涨跌家数/MA20 宽度照常计入",
    "promo_1to2": "1进2晋级率 = 昨日首板(consec=1)今日连板(consec=2)家数 / 昨日首板家数; 样本池 <5 家记 null(小样本噪声)",
    "premium": "昨日涨停股(昨 consec>=1, 含一字板)今日开盘/收盘溢价, 分母为昨收除权参考价; 取中位数(偶数样本取中间两数均值), 不含今日停牌股(无行情行)",
    "big_face": "大面: 昨日涨停股今日收盘溢价 <= -5%",
    "nuke": "核按钮: 昨日涨停股今日收盘封住跌停",
    "breadth": "市场宽度: 收盘 >= MA20 的家数 / MA20 有效家数(停牌过滤后); 上涨/下跌按 change_pct 符号",
    "halt": "剔除停牌行(volume<=0 且 change_pct 为 0 或空), 与看板总览口径一致",
    "rolling_window": "滚动基线窗口 = 近 20 个交易日(含当日)",
    "gate": "防守: (收溢价中位数<0 且 炸板率>20日均值) 或 (大面或核按钮家数 >= 近20日80分位且>0); "
            "轻仓: 未触发防守且 (前两者恰满足其一, 或 1进2晋级率<20日均值); 出击: 其余。仅建议性输出",
}

# 闸门档位
GATE_DEFENSE = "防守"
GATE_LIGHT = "轻仓"
GATE_ATTACK = "出击"

ROLLING_WINDOW = 20          # 滚动基线交易日数(含当日)
HISTORY_DAYS = 20            # JSON 附带的历史序列长度
PROMO_MIN_POOL = 5           # 1进2 晋级率最小样本池
BIG_FACE_PREMIUM = -0.05     # 大面: 收盘溢价阈值(含)
HIGH_QUANTILE = 0.8          # 大面/核按钮「高位」分位
_WARMUP_TRADING_DAYS = 25    # ma20 需要 20 日 warmup, 留缓冲

# enriched 存储列中本模块需要的最小集合(连板数在 compute_limit_signals 中重算,
# 与判定价同源; 这里不读存储列, 避免与重算值出现口径分叉)
_SCAN_COLS = [
    "symbol", "date", "open", "high", "low", "close",
    "volume", "amount", "raw_close", "raw_high", "raw_low",
]


# ───────────────────────── 数据准备 ─────────────────────────

def enriched_trading_days(data_dir: Path) -> list[date]:
    """扫描 kline_daily_enriched 分区目录, 返回升序交易日列表。"""
    enriched_dir = Path(data_dir) / "kline_daily_enriched"
    days: list[date] = []
    if not enriched_dir.exists():
        return days
    for part in enriched_dir.glob("date=*/part.parquet"):
        try:
            days.append(date.fromisoformat(part.parent.name.replace("date=", "")))
        except ValueError:
            continue
    return sorted(days)


def _scan_partitions(data_dir: Path, days: list[date]) -> pl.DataFrame:
    """按交易日清单读取 enriched 分区(只取存储列)。"""
    enriched_dir = Path(data_dir) / "kline_daily_enriched"
    frames = []
    cast = pl.ScanCastOptions(integer_cast="allow-float")
    for d in days:
        part = enriched_dir / f"date={d.isoformat()}" / "part.parquet"
        if not part.exists():
            continue
        lf = scan_parquet_compat(str(part), glob=False, cast_options=cast)
        cols = [c for c in _SCAN_COLS if c in lf.collect_schema().names()]
        frames.append(lf.select(cols))
    if not frames:
        return pl.DataFrame()
    out = pl.concat(frames, how="vertical_relaxed").collect()
    return out.sort(["symbol", "date"])


# instruments 维表中涨跌停判定所需的列(缺列容忍: 无维表列时引擎退回理论价,
# 但 listing_date/limit_up 缺失会让注册制新股「无涨跌幅窗口」失去哨兵兜底)
_INSTRUMENT_COLS = ["symbol", "name", "limit_up", "limit_down", "listing_date", "as_of"]


def _load_instruments(data_dir: Path) -> pl.DataFrame:
    """读取 instruments 维表快照(涨跌停判定价/新股窗口/ST 判定用)。"""
    inst_dir = Path(data_dir) / "instruments"
    if not inst_dir.exists():
        return pl.DataFrame()
    try:
        df = pl.read_parquet(parquet_glob(inst_dir))
        cols = [c for c in _INSTRUMENT_COLS if c in df.columns]
        return df.select(cols)
    except Exception as e:  # noqa: BLE001
        logger.warning("sentiment: instruments 读取失败: %s", e)
        return pl.DataFrame()


def load_st_symbols(data_dir: Path) -> frozenset[str]:
    """当前维表快照中名称含 ST 标记的 symbol 集合(大写)。"""
    inst = _load_instruments(data_dir)
    if inst.is_empty() or "name" not in inst.columns:
        return frozenset()
    st = inst.filter(polars_is_risk_warning_name(pl.col("name")))
    return frozenset(s.upper() for s in st["symbol"].to_list())


def prepare_window(data_dir: Path, end_date: date, history_days: int = HISTORY_DAYS) -> pl.DataFrame:
    """读取 [end_date 前 history_days+warmup 个交易日, end_date] 的 enriched 窗口,
    计算 change_pct/ma20 与涨跌停判定价/连板数, 应用固定口径过滤。

    返回列: _SCAN_COLS + change_pct, ma20, limit_up_price, limit_down_price,
    consecutive_limit_ups。窗口不足时按实际存在的交易日计算。
    """
    from app.indicators.pipeline import compute_indicators, compute_limit_signals

    all_days = enriched_trading_days(data_dir)
    days = [d for d in all_days if d <= end_date]
    if not days:
        return pl.DataFrame()
    need = history_days + 1 + _WARMUP_TRADING_DAYS  # +1: 最早指标日的昨日涨停池
    window = days[-need:]
    df = _scan_partitions(data_dir, window)
    if df.is_empty():
        return df

    df = compute_indicators(df, needed={"change_pct", "ma20"})

    instruments = _load_instruments(data_dir)
    if instruments is not None and not instruments.is_empty():
        df = compute_limit_signals(
            df, instruments,
            needed={"limit_up_price", "limit_down_price", "consecutive_limit_ups"},
        )
    else:
        # 无维表无法可靠判定涨跌停价 → fail-closed, 不产出半截口径
        return pl.DataFrame()

    st_symbols = load_st_symbols(data_dir)
    return _apply_universe(df, st_symbols)


def _apply_universe(df: pl.DataFrame, st_symbols: frozenset[str]) -> pl.DataFrame:
    """固定口径过滤: 剔除北交所与 ST; 剔除停牌行。"""
    if df.is_empty():
        return df
    df = df.filter(~pl.col("symbol").str.to_uppercase().str.ends_with(".BJ"))
    if st_symbols:
        df = df.filter(~pl.col("symbol").str.to_uppercase().is_in(sorted(st_symbols)))
    # 停牌行: volume<=0 且无涨跌幅 (与 market_overview_builder 的过滤一致)
    change = pl.col("change_pct").fill_null(0.0)
    df = df.filter((pl.col("volume").fill_null(0.0) > 0) | (change != 0.0))
    return df


# ───────────────────────── 判定与溢价 (纯 polars, 可单测) ─────────────────────────

def derive_judgments(df: pl.DataFrame) -> pl.DataFrame:
    """在 prepare_window 产出的帧上派生固定口径判定列与溢价列。

    输入需含: symbol, date, open, close, raw_close, raw_high,
    limit_up_price, limit_down_price, consecutive_limit_ups (按 symbol+date 排序)。
    产出 (每行 = 某标的某日):
      _is_limit_up / _is_limit_down / _is_broken   固定口径涨停/跌停/炸板
      _prev_consec / _prev_limit_up                昨日连板数 / 昨日涨停(布尔)
      _open_premium / _close_premium               相对昨收除权参考价的开盘/收盘溢价
    """
    if df.is_empty():
        return df
    df = df.sort(["symbol", "date"])
    # 固定口径判定: 判定价为 null(无涨跌幅限制日/昨收缺失)时一律不成立
    df = df.with_columns(
        (
            (pl.col("raw_close") > 0)
            & pl.col("limit_up_price").is_not_null()
            & (pl.col("raw_close") >= pl.col("limit_up_price"))
        ).fill_null(False).alias("_is_limit_up"),
        (
            (pl.col("raw_close") > 0)
            & pl.col("limit_down_price").is_not_null()
            & (pl.col("raw_close") <= pl.col("limit_down_price"))
        ).fill_null(False).alias("_is_limit_down"),
        (
            (pl.col("raw_high") > 0)
            & pl.col("limit_up_price").is_not_null()
            & (pl.col("raw_high") >= pl.col("limit_up_price"))
            & (pl.col("raw_close") < pl.col("limit_up_price"))
        ).fill_null(False).alias("_is_broken"),
        pl.col("consecutive_limit_ups").shift(1).over("symbol").alias("_prev_consec"),
    ).with_columns(
        ((pl.col("_prev_consec").fill_null(0)) >= 1).alias("_prev_limit_up"),
    )

    # 昨收除权参考价: 与 compute_limit_signals 的 _prev_raw_close 同式。
    # r = close/raw_close 是当日复权比例; 相邻两日 r 变化即除权,
    # 参考价 = 前复权昨收 / 当日复权比例, 否则用原始昨收(避免浮点误差)。
    _r = pl.col("close") / pl.col("raw_close")
    _r_prev = _r.shift(1).over("symbol")
    _adj_changed = (
        (_r - _r_prev).abs() > 1e-6
    ) & _r.is_finite() & (_r > 0) & _r_prev.is_finite() & (_r_prev > 0)
    _ref = (
        pl.when(_adj_changed)
        .then(pl.col("close").shift(1).over("symbol") / _r)
        .otherwise(pl.col("raw_close").shift(1).over("symbol"))
    )
    _raw_open = pl.when(_r.is_finite() & (_r > 0)).then(pl.col("open") / _r).otherwise(None)
    _ref_ok = _ref.is_not_null() & (_ref > 0)
    return df.with_columns(
        pl.when(_ref_ok & _raw_open.is_not_null())
        .then(_raw_open / _ref - 1.0)
        .otherwise(None).alias("_open_premium"),
        pl.when(_ref_ok).then(pl.col("raw_close") / _ref - 1.0)
        .otherwise(None).alias("_close_premium"),
    )


# ───────────────────────── 日级聚合 ─────────────────────────

def _median_expr(cond: pl.Expr, value: pl.Expr) -> pl.Expr:
    """条件中位数: 满足 cond 的行取 value 中位数, 无样本为 null。"""
    return pl.when(cond).then(value).otherwise(None).median()


def compute_daily_metrics(df: pl.DataFrame) -> list[dict]:
    """对 derive_judgments 后的帧按日聚合全部情绪指标, 返回升序 list[dict]。"""
    if df.is_empty():
        return []
    consec = pl.col("consecutive_limit_ups")
    prev = pl.col("_prev_consec")
    limit_up_expr = pl.col("_is_limit_up")
    cohort = pl.col("_prev_limit_up")
    ma20_valid = pl.col("ma20").is_not_null() & (pl.col("ma20") > 0)

    grouped = df.group_by("date").agg(
        pl.len().alias("total"),
        pl.col("change_pct").gt(0).sum().alias("up_count"),
        pl.col("change_pct").lt(0).sum().alias("down_count"),
        pl.col("change_pct").median().alias("median_pct"),
        limit_up_expr.sum().alias("limit_up"),
        pl.col("_is_limit_down").sum().alias("limit_down"),
        pl.col("_is_broken").sum().alias("broken"),
        consec.max().alias("max_boards"),
        consec.eq(1).sum().alias("first_board"),
        consec.ge(2).sum().alias("ge2_count"),
        # 1进2: 昨日首板 → 今日 2 板
        prev.eq(1).sum().alias("promo_pool"),
        (prev.eq(1) & consec.eq(2)).sum().alias("promo_ok"),
        # 昨日涨停池(今日有行情的)与其溢价/大面/核按钮
        cohort.sum().alias("cohort_count"),
        _median_expr(cohort, pl.col("_open_premium")).alias("open_premium_median"),
        _median_expr(cohort, pl.col("_close_premium")).alias("close_premium_median"),
        (cohort & (pl.col("_close_premium") <= BIG_FACE_PREMIUM)).sum().alias("big_face"),
        (cohort & pl.col("_is_limit_down")).sum().alias("nuke"),
        # MA20 宽度
        pl.when(ma20_valid & (pl.col("close") >= pl.col("ma20")))
        .then(1).otherwise(None).sum().alias("above_ma20"),
        pl.when(ma20_valid).then(1).otherwise(None).sum().alias("ma20_valid_count"),
    ).sort("date")

    rows: list[dict] = []
    for r in grouped.iter_rows(named=True):
        limit_up = int(r["limit_up"] or 0)
        broken = int(r["broken"] or 0)
        sealed = limit_up + broken
        promo_pool = int(r["promo_pool"] or 0)
        promo_ok = int(r["promo_ok"] or 0)
        valid = int(r["ma20_valid_count"] or 0)
        above = int(r["above_ma20"] or 0)
        rows.append({
            "date": str(r["date"]),
            "total": int(r["total"] or 0),
            "up_count": int(r["up_count"] or 0),
            "down_count": int(r["down_count"] or 0),
            "median_pct": _round_or_none(r["median_pct"], 6),
            "limit_up": limit_up,
            "limit_down": int(r["limit_down"] or 0),
            "broken": broken,
            "broken_rate": _round_or_none(broken / sealed, 4) if sealed > 0 else None,
            "seal_rate": _round_or_none(limit_up / sealed, 4) if sealed > 0 else None,
            "max_boards": int(r["max_boards"] or 0),
            "ge2_count": int(r["ge2_count"] or 0),
            "first_board": int(r["first_board"] or 0),
            "promo_1to2": _round_or_none(promo_ok / promo_pool, 4)
            if promo_pool >= PROMO_MIN_POOL else None,
            "promo_1to2_pool": promo_pool,
            "cohort_count": int(r["cohort_count"] or 0),
            "open_premium_median": _round_or_none(r["open_premium_median"], 6),
            "close_premium_median": _round_or_none(r["close_premium_median"], 6),
            "big_face": int(r["big_face"] or 0),
            "nuke": int(r["nuke"] or 0),
            "above_ma20_pct": _round_or_none(above / valid, 4) if valid > 0 else None,
        })
    return rows


def _round_or_none(v, nd: int):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return round(f, nd) if math.isfinite(f) else None


# ───────────────────────── 退潮共振闸门 (advisory) ─────────────────────────

def compute_gate(rows: list[dict]) -> dict:
    """用近 ROLLING_WINDOW 日(含当日)的相对基线判定档位。

    规则(与 CALIBRATION['gate'] 一致):
      防守 = (收溢价中位数<0 且 炸板率>20日均值) 或 大面/核按钮处于高位;
      轻仓 = 未触发防守 且 (前两者恰满足其一, 或 1进2晋级率<20日均值);
      出击 = 其余。
    基线样本不足时相应条件记 False 并在 reasons 中说明。
    """
    window = rows[-ROLLING_WINDOW:]
    today = rows[-1] if rows else {}
    n = len(window)

    def _mean(key: str) -> float | None:
        vals = [r[key] for r in window if r.get(key) is not None]
        return sum(vals) / len(vals) if vals else None

    def _high(key: str) -> bool:
        """当日值 >= 窗口 80 分位且 > 0 视为高位。"""
        v = today.get(key)
        if not v:
            return False
        vals = sorted(float(r.get(key) or 0) for r in window)
        if not vals:
            return False
        # 线性插值分位 (与 polars quantile 默认一致)
        pos = (len(vals) - 1) * HIGH_QUANTILE
        lo = math.floor(pos)
        hi = math.ceil(pos)
        q = vals[lo] + (vals[hi] - vals[lo]) * (pos - lo)
        return float(v) >= q and float(v) > 0

    mean_broken = _mean("broken_rate")
    mean_promo = _mean("promo_1to2")
    close_prem = today.get("close_premium_median")
    broken_rate = today.get("broken_rate")
    promo = today.get("promo_1to2")

    short_sample = n < ROLLING_WINDOW
    premium_neg = close_prem is not None and close_prem < 0
    broken_high = (
        broken_rate is not None and mean_broken is not None and broken_rate > mean_broken
    )
    big_face_high = _high("big_face")
    nuke_high = _high("nuke")
    promo_low = promo is not None and mean_promo is not None and promo < mean_promo

    defense = (premium_neg and broken_high) or big_face_high or nuke_high
    exactly_one = premium_neg != broken_high
    light = (not defense) and (exactly_one or promo_low)
    level = GATE_DEFENSE if defense else (GATE_LIGHT if light else GATE_ATTACK)

    reasons: list[str] = []
    if defense:
        if premium_neg and broken_high:
            reasons.append(
                f"昨涨停今收溢价中位数 {close_prem:+.2%} < 0 且炸板率 "
                f"{broken_rate:.1%} 高于近{n}日均值 {mean_broken:.1%}"
            )
        if big_face_high:
            reasons.append(f"大面 {today.get('big_face')} 家处于近{n}日高位(≥80分位)")
        if nuke_high:
            reasons.append(f"核按钮 {today.get('nuke')} 家处于近{n}日高位(≥80分位)")
    elif light:
        if exactly_one:
            parts = []
            if premium_neg:
                parts.append(f"收溢价中位数 {close_prem:+.2%} < 0")
            if broken_high:
                parts.append(f"炸板率 {broken_rate:.1%} 高于近{n}日均值 {mean_broken:.1%}")
            reasons.append("仅满足其一: " + "; ".join(parts))
        if promo_low:
            reasons.append(
                f"1进2晋级率 {promo:.1%} 低于近{n}日均值 {mean_promo:.1%}"
            )
    else:
        reasons.append("各分项均未触发防守/轻仓条件")

    if short_sample:
        reasons.append(f"注意: 滚动基线仅 {n} 个交易日(不足 {ROLLING_WINDOW} 日)")
    if close_prem is None:
        reasons.append("昨涨停今收溢价中位数缺失(昨日无涨停或样本为空)")
    if broken_rate is not None and mean_broken is None:
        reasons.append("炸板率滚动均值缺失")

    return {
        "level": level,
        "advisory": True,
        "window_days": n,
        "conditions": {
            "close_premium_negative": premium_neg,
            "broken_rate_above_mean": broken_high,
            "big_face_high_quantile": big_face_high,
            "nuke_high_quantile": nuke_high,
            "promo_1to2_below_mean": promo_low,
        },
        "baselines": {
            "broken_rate_mean": _round_or_none(mean_broken, 4),
            "promo_1to2_mean": _round_or_none(mean_promo, 4),
        },
        "reasons": reasons,
    }


# ───────────────────────── 组装与渲染 ─────────────────────────

def build_dashboard(data_dir: Path, as_of: date | None = None,
                    history_days: int = HISTORY_DAYS) -> dict:
    """计算截至 as_of 的情绪仪表盘 payload (未写盘)。"""
    data_dir = Path(data_dir)
    if as_of is None:
        days = enriched_trading_days(data_dir)
        if not days:
            raise ValueError(f"{data_dir} 下无 enriched 数据, 请先同步日 K")
        as_of = days[-1]

    df = prepare_window(data_dir, as_of, history_days=history_days)
    if df.is_empty():
        raise ValueError(f"{as_of} 及其历史窗口内无可用数据 (enriched/instruments 缺失)")
    rows = compute_daily_metrics(derive_judgments(df))
    if not rows:
        raise ValueError(f"{as_of} 窗口内聚合结果为空")

    # 只保留 <= as_of 的行 (窗口扫描按分区存在性, 理论上不会超出, 双保险)
    rows = [r for r in rows if r["date"] <= as_of.isoformat()]
    history = rows[-history_days:]
    if not history or history[-1]["date"] != as_of.isoformat():
        raise ValueError(f"{as_of} 当日无聚合数据 (enriched 分区缺失?)")

    return {
        "date": as_of.isoformat(),
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "calibration": dict(CALIBRATION),
        "metrics": history[-1],
        "gate": compute_gate(history),
        "history": history,
    }


def _fmt_pct(v, nd: int = 1) -> str:
    return "—" if v is None else f"{v * 100:.{nd}f}%"


def _fmt_signed_pct(v, nd: int = 2) -> str:
    return "—" if v is None else f"{v * 100:+.{nd}f}%"


def render_markdown(payload: dict, detail_days: int = 10) -> str:
    """渲染预案头部用的 Markdown: 一行温度计 + 近 N 交易日明细表。"""
    m = payload["metrics"]
    gate = payload["gate"]
    reasons = "; ".join(gate["reasons"])
    baselines = gate["baselines"]

    thermometer = (
        f"🌡️ 情绪温度计 {payload['date']}：【{gate['level']}】"
        f"涨停{m['limit_up']} 跌停{m['limit_down']} "
        f"炸板{m['broken']}(率{_fmt_pct(m['broken_rate'])}"
        f"/基线{_fmt_pct(baselines['broken_rate_mean'])}) "
        f"最高{m['max_boards']}板 连板{m['ge2_count']}家 首板{m['first_board']} "
        f"1进2 {_fmt_pct(m['promo_1to2'])} "
        f"昨涨停收溢价中位{_fmt_signed_pct(m['close_premium_median'])} "
        f"大面{m['big_face']} 核按钮{m['nuke']} "
        f">MA20 {_fmt_pct(m['above_ma20_pct'])}"
    )

    lines = [
        f"## 市场情绪温度计 · {payload['date']}",
        "",
        f"**闸门档位：{gate['level']}**（advisory，仅供参考，不构成操作指令）",
        "",
        f"- 触发原因：{reasons}",
        f"- 昨涨停今开溢价中位：{_fmt_signed_pct(m['open_premium_median'])}"
        f"｜今收溢价中位：{_fmt_signed_pct(m['close_premium_median'])}"
        f"（样本 {m['cohort_count']} 家）",
        f"- 1进2晋级率：{_fmt_pct(m['promo_1to2'])}"
        f"（20日均值 {_fmt_pct(baselines['promo_1to2_mean'])}，池 {m['promo_1to2_pool']} 家）",
        f"- 市场宽度：>MA20 {_fmt_pct(m['above_ma20_pct'])}"
        f"｜上涨 {m['up_count']} / 下跌 {m['down_count']}（共 {m['total']}）"
        f"｜全市场中位涨跌 {_fmt_signed_pct(m['median_pct'])}",
        "",
        thermometer,
        "",
        f"### 近{min(detail_days, len(payload['history']))}交易日明细",
        "",
        "| 日期 | 涨停 | 跌停 | 炸板 | 炸板率 | 封板率 | 最高板 | 连板 | 首板 | 1进2 | 开溢价 | 收溢价 | 大面 | 核按钮 | >MA20 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in payload["history"][-detail_days:]:
        lines.append(
            f"| {r['date']} | {r['limit_up']} | {r['limit_down']} | {r['broken']} "
            f"| {_fmt_pct(r['broken_rate'])} | {_fmt_pct(r['seal_rate'])} "
            f"| {r['max_boards']} | {r['ge2_count']} | {r['first_board']} "
            f"| {_fmt_pct(r['promo_1to2'])} | {_fmt_signed_pct(r['open_premium_median'])} "
            f"| {_fmt_signed_pct(r['close_premium_median'])} | {r['big_face']} | {r['nuke']} "
            f"| {_fmt_pct(r['above_ma20_pct'])} |"
        )
    lines.append("")
    lines.append(
        f"> 口径: {payload['calibration']['universe']}；"
        "详见 docs/sentiment-dashboard.md。闸门为建议性标签，不改变任何选股逻辑。"
    )
    return "\n".join(lines)


def sentiment_dir(data_dir: Path) -> Path:
    return Path(data_dir) / "sentiment"


def write_outputs(data_dir: Path, payload: dict) -> dict:
    """写 data/sentiment/YYYY-MM-DD.json 与 .md, 返回路径。"""
    import json

    out_dir = sentiment_dir(data_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / f"{payload['date']}.json"
    md_path = out_dir / f"{payload['date']}.md"
    atomic_write_text(json_path, json.dumps(payload, ensure_ascii=False, indent=2))
    atomic_write_text(md_path, render_markdown(payload))
    return {"json": str(json_path), "markdown": str(md_path)}
