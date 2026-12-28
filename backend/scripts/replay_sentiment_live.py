#!/usr/bin/env python
"""用历史全市场分钟数据回放验证盘中 live 计算 (item 781 验证步骤)。

对指定交易日, 从 data/kline_minute 的全市场分钟 K 重建若干时点的伪实时快照
(开盘价=首根 bar open, 盘中高点=max(high), 现价=时点前最后一根 bar close,
昨收=昨日 enriched 原始收盘, 除权日按 adj_factor 还原交易所参考价), 走
sentiment_live.compute_live_metrics 全链路, 并与日档 sentiment/YYYY-MM-DD.json
的定版指标对比。

用法:
    .venv/bin/python -m scripts.replay_sentiment_live --date 2026-12-25
    .venv/bin/python -m scripts.replay_sentiment_live --date 2026-12-28 --times 09:35,14:00,15:00
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import date, datetime
from datetime import time as dt_time
from pathlib import Path

import polars as pl

from app.config import settings
from app.services import sentiment_live as sl
from app.services.sentiment_dashboard import sentiment_dir

logger = logging.getLogger("replay_sentiment_live")

# 与日档定版逐项对比的指标 (live 字段名 -> 日档字段名)
_COMPARE = [
    ("limit_up", "limit_up"), ("limit_down", "limit_down"), ("broken", "broken"),
    ("broken_rate", "broken_rate"), ("seal_rate", "seal_rate"),
    ("max_boards", "max_boards"), ("ge2_count", "ge2_count"),
    ("first_board", "first_board"), ("promo_1to2", "promo_1to2"),
    ("open_premium_median", "open_premium_median"),
    ("big_face", "big_face"), ("nuke", "nuke"),
]


def _ex_div_refs(data_dir: Path, day: date) -> dict[str, float]:
    """当日除权标的的交易所参考价: adj_factor.prev_close / ex_factor。"""
    p = data_dir / "adj_factor" / "all.parquet"
    if not p.exists():
        return {}
    try:
        df = pl.read_parquet(p).filter(pl.col("trade_date") == day)
    except Exception as e:  # noqa: BLE001
        logger.warning("adj_factor 读取失败: %s", e)
        return {}
    out: dict[str, float] = {}
    for r in df.iter_rows(named=True):
        prev, factor = r.get("prev_close"), r.get("ex_factor")
        if prev and factor and factor > 0:
            out[r["symbol"]] = float(prev) / float(factor)
    return out


def _replay_rows(data_dir: Path, ctx: sl.LiveContext, day: date, t: dt_time,
                 ex_div: dict[str, float]) -> list[dict]:
    """从分钟 K 重建 t 时点的伪实时快照行。"""
    part = data_dir / "kline_minute" / f"date={day.isoformat()}" / "part.parquet"
    if not part.exists():
        raise FileNotFoundError(f"无分钟数据: {part}")
    bars = pl.read_parquet(part)
    bars = bars.filter(pl.col("datetime").dt.time() <= t)
    if bars.is_empty():
        raise ValueError(f"{t} 之前无分钟 bar")
    agg = bars.group_by("symbol").agg(
        pl.col("open").first().alias("open"),
        pl.col("high").max().alias("high"),
        pl.col("low").min().alias("low"),
        pl.col("close").last().alias("last_price"),
        pl.col("volume").sum().alias("volume"),
        pl.col("amount").sum().alias("amount"),
    )
    prev_close = ctx.prev.select("symbol", "prev_raw_close")
    agg = agg.join(prev_close, on="symbol", how="left")
    rows: list[dict] = []
    for r in agg.iter_rows(named=True):
        ref = ex_div.get(r["symbol"]) or r.get("prev_raw_close")
        if not ref or ref <= 0 or r["last_price"] is None:
            continue
        rows.append({
            "symbol": r["symbol"],
            "last_price": float(r["last_price"]),
            "prev_close": float(ref),
            "open": r["open"],
            "high": r["high"],
            "low": r["low"],
            "volume": r["volume"],
            "amount": r["amount"],
            "change_pct": float(r["last_price"]) / ref - 1.0,
        })
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description="回放验证盘中 live 计算")
    parser.add_argument("--data-dir", type=Path, default=settings.data_dir)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="回放交易日")
    parser.add_argument("--times", default="09:35,10:30,14:00,15:00",
                        help="回放时点 (HH:MM 逗号分隔; 含 15:00 时与日档定版对比)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    data_dir = args.data_dir
    day = args.date
    ctx = sl.prepare_live_context(data_dir, today=day)
    logger.info("上下文: 昨日=%s 基线=%d天(%s) ST=%d MA20标的=%d",
                ctx.prior_date, len(ctx.baselines), ctx.baseline_source or "无",
                len(ctx.st_symbols), ctx.ma20_raw.height)
    ex_div = _ex_div_refs(data_dir, day)
    logger.info("当日除权参考价还原: %d 个标的", len(ex_div))

    times = [dt_time(*map(int, s.split(":"))) for s in args.times.split(",")]
    # 分钟数据完整性检查: 尾盘 bar 缺失时「15:00 时点」实为最后可得 bar 的状态,
    # 收盘对比不成立, 必须显式警示而非静默给出错误的一致性结论
    part = data_dir / "kline_minute" / f"date={day.isoformat()}" / "part.parquet"
    try:
        last_bar = (
            pl.scan_parquet(part, glob=False)
            .select(pl.col("datetime").max()).collect().item()
        )
    except Exception as e:  # noqa: BLE001
        last_bar = None
        logger.warning("分钟数据读取失败: %s", e)
    if last_bar is not None:
        logger.info("分钟数据最后 bar: %s", last_bar)
        if dt_time(15, 0) in times and last_bar.time() < dt_time(14, 59):
            logger.warning("该日分钟数据不完整 (最后 bar %s), 15:00 时点实为该时刻状态, "
                           "收盘末态对比结论无效", last_bar.time())
    final_payload: dict | None = None
    for t in times:
        rows = _replay_rows(data_dir, ctx, day, t, ex_div)
        as_of = datetime.combine(day, t)
        payload = sl.compute_live_metrics(ctx, rows, as_of)
        if t >= dt_time(15, 0):
            payload["is_closed"] = True
            final_payload = payload
        m = payload["metrics"]
        gate = (payload.get("gate_preview") or {}).get("level", "—")
        logger.info("%s: 涨停%d 跌停%d 炸板%d(率%.1f%%) 最高%d板 连板%d 首板%d "
                    "1进2=%s 开溢价中位%s 当前溢价中位%s 大面%d 核按钮%d >MA20 %.1f%% 闸门=%s",
                    t, m["limit_up"], m["limit_down"], m["broken"],
                    (m["broken_rate"] or 0) * 100, m["max_boards"], m["ge2_count"],
                    m["first_board"], m["promo_1to2"], m["open_premium_median"],
                    m["current_premium_median"], m["big_face"], m["nuke"],
                    (m["above_ma20_pct"] or 0) * 100, gate)

    if final_payload is None:
        logger.info("未含 15:00 时点, 跳过与日档对比")
        return 0

    daily_path = sentiment_dir(data_dir) / f"{day.isoformat()}.json"
    if not daily_path.exists():
        logger.warning("日档 %s 不存在, 无法对比", daily_path)
        return 0
    daily = json.loads(daily_path.read_text(encoding="utf-8"))
    dm = daily["metrics"]
    lm = final_payload["metrics"]
    diffs = 0
    print(f"\n=== 收盘末态 vs 日档定版 ({day.isoformat()}) ===")
    print(f"{'指标':<24}{'live(15:00)':>16}{'日档定版':>16}  一致?")
    for live_key, daily_key in _COMPARE:
        lv, dv = lm.get(live_key), dm.get(daily_key)
        ok = lv == dv
        diffs += 0 if ok else 1
        print(f"{live_key:<24}{lv!s:>16}{dv!s:>16}  {'✓' if ok else '✗'}")
    # close_premium_median 对应日档的 close_premium_median
    lv, dv = lm.get("current_premium_median"), dm.get("close_premium_median")
    diffs += 0 if lv == dv else 1
    print(f"{'current/close_premium':<24}{lv!s:>16}{dv!s:>16}  {'✓' if lv == dv else '✗'}")
    lv, dv = lm.get("above_ma20_pct"), dm.get("above_ma20_pct")
    print(f"{'above_ma20_pct':<24}{lv!s:>16}{dv!s:>16}  "
          f"{'✓' if lv == dv else '✗ (原始价MA20 vs 复权MA20, 已知偏差)'}")
    print(f"\n逐项一致 {len(_COMPARE) + 1 - diffs}/{len(_COMPARE) + 1} (MA20 宽度单列, 不计入)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
