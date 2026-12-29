"""盘中实时市场情绪快照 (item 781) — 后台常算、取用即读。

与 sentiment_dashboard (日档定版) 的分工:
- 日档: 收盘后计算, 写 data/sentiment/YYYY-MM-DD.json, 口径与契约不变。
- live: 交易时段内由独立守护进程 (scripts/run_sentiment_live.py) 按固定节奏
  拉全市场实时快照、增量计算当日情绪读数, 原子写 data/sentiment/live.json;
  收盘后最后一笔快照标注 is_closed=true 并保留末态。播报 engine 与各 Agent
  只读文件, 绝不触发计算。

选型 (报告详见 docs/sentiment-dashboard.md「盘中 live」节):
- 不挂接 TSP 服务进程 (需重启 + 行情回调线程禁重计算, 违反今晚上线约束),
  而是独立进程直接消费本机已配置的自定义行情源 (data/data_sources/*.yaml
  或内置插件如 fuyao, 经 --source 指定), 与 TSP 服务零耦合。
- 涨跌停判定价/连板递推直接复用引擎盘中路径
  app.indicators.pipeline._compute_limit_signals_today (与 TSP 实时总览同一
  实现), 保证与日档口径同源。
- 近 20 日滚动基线在会话启动时从日档 JSON 预计算一次, 盘中只读引用。

已知偏差 (与日档定版可能不一致的来源, 均写进 live.json 的 calibration):
- 溢价参考价优先用快照自带 prev_close (交易所除权参考价), 缺失时回退昨日
  原始收盘 — 后者在除权日会偏差, 影响当日除权的个别标的。
- MA20 宽度用原始价 MA20 (与实时价同口径); 日档用前复权口径, 仅在近 20 日
  内发生除权的标的上可能有差异。
"""
from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from datetime import date, datetime
from datetime import time as dt_time
from pathlib import Path

import polars as pl

from app.market_time import cn_now, cn_today
from app.services.fs_utils import atomic_write_text
from app.services.sentiment_dashboard import (
    BIG_FACE_PREMIUM,
    PROMO_MIN_POOL,
    ROLLING_WINDOW,
    compute_gate,
    enriched_trading_days,
    load_instruments,
    load_st_symbols,
    sentiment_dir,
)

logger = logging.getLogger(__name__)

LIVE_SCHEMA = "tsp.sentiment.live/1"
LIVE_FILENAME = "live.json"

# 拉取节奏: 默认 45s (任务约定 30-60s 可配), 下限防误配置打爆行情源
DEFAULT_INTERVAL_S = 45
MIN_INTERVAL_S = 10

# 播报节奏窗口 (北京时间, 工作日): 09:25 起覆盖集合竞价结果开盘价,
# 15:05 止给收盘定版留缓冲; 其余时间安静待机 (只看时钟, 不拉数据)。
_MORNING = (dt_time(9, 25), dt_time(11, 30, 30))
_AFTERNOON = (dt_time(12, 59), dt_time(15, 5))
CLOSE_MARK = dt_time(15, 0)

LIVE_CALIBRATION: dict = {
    "universe": "沪深两市全部股票; 剔除 ST/*ST(维表名称快照) 与北交所(.BJ); 与日档口径一致",
    "limit_up": "现价封住涨停: last_price >= 今日涨停判定价(引擎盘中路径, 含一字板)",
    "broken_pool": "炸板池: 盘中 high 触及涨停判定价且现价未封住 (收盘后与日档炸板同口径)",
    "rates": "实时炸板率 = 炸板池/(现封住+炸板池); 封板率 = 现封住/(现封住+炸板池)",
    "boards": "连板 = 昨日连板数(日档引擎列) + 今日现封住则 +1; 最高板/连板家数/首板由此派生",
    "promo_1to2": "实时 1进2: 昨日首板且当前 2 板 (随封板状态盘中变化, 以日档定版为准)",
    "premium_ref": "昨涨停股开溢价/当前溢价分母 = 快照 prev_close(交易所参考价), 缺失回退昨日原始收盘",
    "big_face": "昨日涨停股当前溢价 <= -5% (盘中实时)",
    "nuke": "昨日涨停股现价封住跌停 (盘中实时)",
    "breadth": "上涨/下跌按快照 change_pct 符号; >MA20 用原始价 MA20(近20交易日 raw_close 均值)",
    "baseline": "近 20 交易日滚动基线取自日档 sentiment/*.json 的 history, 会话启动时读一次, 盘中只读",
    "gate_preview": "闸门为日档定版口径的盘中预览 (compute_gate 对 基线+实时行), 仅供播报参考",
}


def in_live_session(now: datetime | None = None) -> bool:
    """是否处于拉取窗口 (工作日 09:25-11:30:30 / 12:59-15:05, 北京时间)。"""
    now = now or cn_now()
    if now.weekday() >= 5:
        return False
    t = now.time()
    return _MORNING[0] <= t <= _MORNING[1] or _AFTERNOON[0] <= t <= _AFTERNOON[1]


def session_phase(now: datetime | None = None) -> str:
    now = now or cn_now()
    if now.weekday() >= 5:
        return "weekend"
    t = now.time()
    if _MORNING[0] <= t <= _MORNING[1]:
        return "morning"
    if _AFTERNOON[0] <= t <= _AFTERNOON[1]:
        return "afternoon"
    return "standby"


# ───────────────────────── 会话上下文 (启动时算一次) ─────────────────────────


@dataclass
class LiveContext:
    trade_date: date
    prior_date: date | None
    prev: pl.DataFrame                      # symbol, prev_consec_up/down, prev_raw_close
    instruments: pl.DataFrame
    st_symbols: frozenset[str]
    ma20_raw: pl.DataFrame                  # symbol, ma20_raw (仅满 20 日的标的)
    baselines: list[dict] = field(default_factory=list)
    baseline_source: str = ""


def _read_partition(data_dir: Path, d: date, cols: list[str]) -> pl.DataFrame:
    part = Path(data_dir) / "kline_daily_enriched" / f"date={d.isoformat()}" / "part.parquet"
    if not part.exists():
        return pl.DataFrame()
    try:
        lf = pl.scan_parquet(part, glob=False)
        avail = [c for c in cols if c in lf.collect_schema().names()]
        return lf.select(avail).collect()
    except Exception as e:  # noqa: BLE001
        logger.warning("sentiment_live: read partition %s failed: %s", d, e)
        return pl.DataFrame()


def _load_baselines(data_dir: Path, prior: date | None) -> tuple[list[dict], str]:
    """近 20 日基线: 优先读日档 JSON 的 history; 无日档时回退 enriched 回算。"""
    out_dir = sentiment_dir(data_dir)
    if out_dir.exists():
        best: Path | None = None
        for f in out_dir.glob("*.json"):
            if f.name == LIVE_FILENAME:
                continue
            try:
                d = date.fromisoformat(f.stem)
            except ValueError:
                continue
            if (prior is None or d <= prior) and (
                best is None or d > date.fromisoformat(best.stem)
            ):
                best = f
        if best is not None:
            try:
                payload = json.loads(best.read_text(encoding="utf-8"))
                history = payload.get("history") or []
                if history:
                    return history[-ROLLING_WINDOW:], str(best)
            except Exception as e:  # noqa: BLE001
                logger.warning("sentiment_live: 日档 %s 读取失败: %s", best, e)
    # 回退: 从 enriched 现算 (仅会话启动一次)
    if prior is None:
        return [], ""
    from app.services.sentiment_dashboard import (
        compute_daily_metrics,
        derive_judgments,
        prepare_window,
    )

    df = prepare_window(data_dir, prior)
    if df.is_empty():
        return [], ""
    rows = compute_daily_metrics(derive_judgments(df))
    return rows[-ROLLING_WINDOW:], f"enriched 回算至 {prior}"


def prepare_live_context(data_dir: Path, today: date | None = None) -> LiveContext:
    """组装会话上下文: 昨日连板/昨收、维表、ST 集、原始价 MA20、滚动基线。"""
    data_dir = Path(data_dir)
    today = today or cn_today()
    days = [d for d in enriched_trading_days(data_dir) if d < today]
    prior = days[-1] if days else None

    prev = pl.DataFrame()
    if prior is not None:
        prev = _read_partition(data_dir, prior, [
            "symbol", "consecutive_limit_ups", "consecutive_limit_downs", "raw_close",
        ])
        if not prev.is_empty():
            prev = prev.select(
                "symbol",
                pl.col("consecutive_limit_ups").cast(pl.UInt32, strict=False).alias("prev_consec_up"),
                pl.col("consecutive_limit_downs").cast(pl.UInt32, strict=False).alias("prev_consec_down"),
                pl.col("raw_close").cast(pl.Float64, strict=False).alias("prev_raw_close"),
            )

    # 原始价 MA20: 昨日及之前 20 个交易日的 raw_close 均值 (仅满窗标的)
    ma20_raw = pl.DataFrame()
    if len(days) >= 20:
        frames = [
            _read_partition(data_dir, d, ["symbol", "raw_close"])
            for d in days[-20:]
        ]
        frames = [f for f in frames if not f.is_empty()]
        if len(frames) == 20:
            ma20_raw = (
                pl.concat(frames, how="vertical_relaxed")
                .group_by("symbol")
                .agg(
                    pl.col("raw_close").count().alias("_n"),
                    pl.col("raw_close").mean().alias("ma20_raw"),
                )
                .filter(pl.col("_n") == 20)
                .select("symbol", "ma20_raw")
            )

    baselines, baseline_source = _load_baselines(data_dir, prior)
    instruments = load_instruments(data_dir)
    if instruments.is_empty():
        # fail-closed: 无维表则涨跌停判定价/ST 过滤/股票域过滤全部失效, 不产出半截口径
        raise ValueError(f"{data_dir}/instruments 缺失或为空, 无法准备 live 上下文")
    return LiveContext(
        trade_date=today,
        prior_date=prior,
        prev=prev,
        instruments=instruments,
        st_symbols=load_st_symbols(data_dir),
        ma20_raw=ma20_raw,
        baselines=baselines,
        baseline_source=baseline_source,
    )


# ───────────────────────── 快照计算 (每节奏一次) ─────────────────────────

_ROW_FIELDS = ("symbol", "name", "last_price", "prev_close", "open", "high", "low",
               "volume", "amount", "change_pct")


def _snapshot_frame(rows: list[dict], ctx: LiveContext) -> pl.DataFrame:
    """实时行 → 引擎盘中路径可消费的帧 (raw 价 + 昨日状态列)。"""
    if not rows:
        return pl.DataFrame()
    norm: list[dict] = []
    for r in rows:
        norm.append({k: r.get(k) for k in _ROW_FIELDS})
    df = pl.DataFrame(norm, schema_overrides={
        "last_price": pl.Float64, "prev_close": pl.Float64, "open": pl.Float64,
        "high": pl.Float64, "low": pl.Float64, "volume": pl.Float64,
        "amount": pl.Float64, "change_pct": pl.Float64,
    })
    df = df.filter(pl.col("symbol").is_not_null()).unique(subset=["symbol"])
    # 股票域过滤: 快照可能混入 ETF/指数 (无连板/宽度语义), 以 instruments 股票全集为准
    if not ctx.instruments.is_empty():
        stock_symbols = ctx.instruments.select("symbol").unique()
        df = df.join(stock_symbols, on="symbol", how="inner")
    df = df.with_columns(
        pl.col("last_price").alias("raw_close"),
        pl.col("high").alias("raw_high"),
        pl.col("low").alias("raw_low"),
        pl.lit(ctx.trade_date, dtype=pl.Date).alias("date"),
    )
    if not ctx.prev.is_empty():
        # 引擎盘中路径约定列名: _prev_consec_up/_prev_consec_down/_prev_close_raw
        df = df.join(
            ctx.prev.select(
                "symbol",
                pl.col("prev_consec_up").alias("_prev_consec_up"),
                pl.col("prev_consec_down").alias("_prev_consec_down"),
                pl.col("prev_raw_close").alias("_prev_raw_close"),
            ),
            on="symbol", how="left",
        )
        # 溢价/判定价参考价: 快照 prev_close (交易所参考价) 优先, 缺失回退昨日原始收盘
        df = df.with_columns(
            pl.coalesce(pl.col("prev_close"), pl.col("_prev_raw_close"))
            .alias("_prev_close_raw"),
        )
    else:
        df = df.with_columns(
            pl.col("prev_close").alias("_prev_close_raw"),
            pl.lit(0, dtype=pl.UInt32).alias("_prev_consec_up"),
            pl.lit(0, dtype=pl.UInt32).alias("_prev_consec_down"),
        )

    # 固定口径过滤: 北交所 / ST / 停牌行 (与日档一致)
    df = df.filter(~pl.col("symbol").str.to_uppercase().str.ends_with(".BJ"))
    if ctx.st_symbols:
        df = df.filter(~pl.col("symbol").str.to_uppercase().is_in(sorted(ctx.st_symbols)))
    change = pl.coalesce(
        pl.col("change_pct"),
        pl.when(pl.col("_prev_close_raw") > 0)
        .then(pl.col("raw_close") / pl.col("_prev_close_raw") - 1.0)
        .otherwise(None),
    ).fill_null(0.0)
    df = df.filter((pl.col("volume").fill_null(0.0) > 0) | (change != 0.0))
    return df


def _median(frame: pl.DataFrame, cond: pl.Expr, col: str) -> float | None:
    """条件中位数: 满足 cond 的行取 col 列中位数, 无样本为 None。"""
    if frame.is_empty():
        return None
    s = frame.filter(cond)[col]
    if s.len() == 0:
        return None
    m = s.median()
    return None if m is None or not math.isfinite(m) else float(m)


def compute_live_metrics(
    ctx: LiveContext, rows: list[dict], now: datetime | None = None,
) -> dict:
    """实时快照行 + 会话上下文 → live.json 的 metrics payload (纯计算, 不写盘)。"""
    from app.indicators.pipeline import _compute_limit_signals_today

    now = now or cn_now()
    df = _snapshot_frame(rows, ctx)
    if df.is_empty():
        raise ValueError("实时快照为空 (行情源无数据或全部被口径过滤)")

    df = _compute_limit_signals_today(df, ctx.instruments)

    if not ctx.ma20_raw.is_empty():
        df = df.join(ctx.ma20_raw, on="symbol", how="left")
    else:
        df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias("ma20_raw"))

    consec = pl.col("consecutive_limit_ups")
    limit_up_price = pl.col("limit_up_price")
    limit_down_price = pl.col("limit_down_price")
    sealed = consec.ge(1).fill_null(False)
    touched = (
        (pl.col("raw_high") > 0)
        & limit_up_price.is_not_null()
        & (pl.col("raw_high") >= limit_up_price)
    ).fill_null(False)
    limit_down_now = (
        (pl.col("raw_close") > 0)
        & limit_down_price.is_not_null()
        & (pl.col("raw_close") <= limit_down_price)
    ).fill_null(False)
    cohort = pl.col("_prev_consec_up").fill_null(0).ge(1)
    ref = pl.col("_prev_close_raw")
    ref_ok = ref.is_not_null() & (ref > 0)
    change_eff = pl.coalesce(
        pl.col("change_pct"),
        pl.when(ref_ok).then(pl.col("raw_close") / ref - 1.0).otherwise(None),
    )

    total = df.height
    sealed_n = int(df.select(sealed.sum()).item() or 0)
    broken_n = int(df.select((touched & ~sealed).sum()).item() or 0)
    limit_down_n = int(df.select(limit_down_now.sum()).item() or 0)
    touched_n = sealed_n + broken_n
    promo_pool = int(df.select((pl.col("_prev_consec_up").fill_null(0) == 1).sum()).item() or 0)
    promo_ok = int(df.select(
        ((pl.col("_prev_consec_up").fill_null(0) == 1) & (consec == 2)).sum()
    ).item() or 0)
    cohort_n = int(df.select(cohort.sum()).item() or 0)

    up_n = int(df.select(change_eff.gt(0).sum()).item() or 0)
    down_n = int(df.select(change_eff.lt(0).sum()).item() or 0)
    ma20_valid = int(df.select(pl.col("ma20_raw").is_not_null().sum()).item() or 0)
    above_ma20 = int(df.select(
        (pl.col("ma20_raw").is_not_null() & (pl.col("raw_close") >= pl.col("ma20_raw"))).sum()
    ).item() or 0)

    df = df.with_columns(
        pl.when(ref_ok).then(pl.col("open") / ref - 1.0).otherwise(None).alias("_open_prem"),
        pl.when(ref_ok).then(pl.col("raw_close") / ref - 1.0).otherwise(None).alias("_cur_prem"),
        change_eff.alias("_change_eff"),
    )
    open_prem_median = _median(df, cohort & pl.col("_open_prem").is_not_null(), "_open_prem")
    cur_prem_median = _median(df, cohort & pl.col("_cur_prem").is_not_null(), "_cur_prem")
    median_change = _median(df, pl.col("_change_eff").is_not_null(), "_change_eff")
    big_face_n = int(df.select(
        (cohort & (pl.col("_cur_prem") <= BIG_FACE_PREMIUM)).sum()
    ).item() or 0)
    nuke_n = int(df.select((cohort & limit_down_now).sum()).item() or 0)

    broken_rate = broken_n / touched_n if touched_n > 0 else None
    seal_rate = sealed_n / touched_n if touched_n > 0 else None
    promo_1to2 = promo_ok / promo_pool if promo_pool >= PROMO_MIN_POOL else None

    metrics = {
        "total": total,
        "up_count": up_n,
        "down_count": down_n,
        "median_change_pct": _round_or_none(median_change, 6),
        "limit_up": sealed_n,
        "limit_down": limit_down_n,
        "broken": broken_n,
        "broken_rate": _round_or_none(broken_rate, 4),
        "seal_rate": _round_or_none(seal_rate, 4),
        "max_boards": int(df.select(consec.max()).item() or 0),
        "ge2_count": int(df.select(consec.ge(2).sum()).item() or 0),
        "first_board": int(df.select(consec.eq(1).sum()).item() or 0),
        "promo_1to2": _round_or_none(promo_1to2, 4),
        "promo_1to2_pool": promo_pool,
        "cohort_count": cohort_n,
        "open_premium_median": _round_or_none(open_prem_median, 6),
        "current_premium_median": _round_or_none(cur_prem_median, 6),
        "big_face": big_face_n,
        "nuke": nuke_n,
        "above_ma20_pct": _round_or_none(above_ma20 / ma20_valid, 4) if ma20_valid > 0 else None,
    }

    # 闸门盘中预览: 日档基线 + 今日实时行, 复用日档 compute_gate
    gate_preview: dict | None = None
    if ctx.baselines:
        live_row = {
            "date": ctx.trade_date.isoformat(),
            "broken_rate": metrics["broken_rate"],
            "promo_1to2": metrics["promo_1to2"],
            "close_premium_median": metrics["current_premium_median"],
            "big_face": big_face_n,
            "nuke": nuke_n,
        }
        gate_preview = compute_gate([*ctx.baselines, live_row])

    return {
        "schema": LIVE_SCHEMA,
        "as_of": now.isoformat(timespec="seconds"),
        "trade_date": ctx.trade_date.isoformat(),
        "prior_date": ctx.prior_date.isoformat() if ctx.prior_date else None,
        "session": session_phase(now),
        "is_closed": False,
        "calibration": dict(LIVE_CALIBRATION),
        "metrics": metrics,
        "gate_preview": gate_preview,
        "baselines": {
            "days": len(ctx.baselines),
            "source": ctx.baseline_source,
            "broken_rate_mean": _round_or_none(
                _mean_of(ctx.baselines, "broken_rate"), 4),
            "promo_1to2_mean": _round_or_none(
                _mean_of(ctx.baselines, "promo_1to2"), 4),
        },
    }


def _round_or_none(v, nd: int):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return round(f, nd) if math.isfinite(f) else None


def _mean_of(rows: list[dict], key: str) -> float | None:
    vals = [r.get(key) for r in rows if r.get(key) is not None]
    return sum(vals) / len(vals) if vals else None


# ───────────────────────── 文件契约 ─────────────────────────


def live_path(data_dir: Path) -> Path:
    return sentiment_dir(data_dir) / LIVE_FILENAME


def write_live_snapshot(data_dir: Path, payload: dict) -> str:
    p = live_path(data_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(p, json.dumps(payload, ensure_ascii=False, indent=2))
    return str(p)


def read_live_snapshot(data_dir: Path) -> dict | None:
    """读取 live.json (播报 engine / 各 Agent 即读即得); 缺失或损坏返回 None。"""
    p = live_path(data_dir)
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


# ───────────────────────── 行情源拉取 ─────────────────────────


def fetch_realtime_rows(data_dir: Path, source: str | None = None) -> list[dict]:
    """通过 TSP 已配置的自定义行情源拉全市场实时快照 (与 TSP 服务同源同配置)。

    指定源可以是 data_sources 下的 YAML 源, 也可以是内置插件 (如 fuyao)。
    常规加载用 include_plugins=False: 不注册内置插件, 且每 tick 会剔除上一
    tick 注册的实例, 因此指定源不在候选时按需 load_bundled_manifest 单独
    注册一次再重查 (插件不可用则照常回退 candidates[0])。
    """
    from app.data_providers.custom import loader

    def _candidates() -> list[str]:
        return [n for n in sorted(loader.names())
                if loader.provider_has_dataset(n, "realtime")]

    loader.load_all(Path(data_dir) / "data_sources", include_plugins=False)
    candidates = _candidates()
    if source and source not in candidates:
        loader.load_bundled_manifest(source)
        candidates = _candidates()
    if not candidates:
        raise RuntimeError(f"{data_dir}/data_sources 下无 realtime 能力的自定义数据源")
    name = source if source in candidates else candidates[0]
    if source and source not in candidates:
        logger.warning("sentiment_live: 指定源 %s 无 realtime, 回退 %s", source, name)
    rows = loader.get_provider(name).get_realtime()
    logger.info("sentiment_live: %s 快照 %d 行", name, len(rows))
    return rows
