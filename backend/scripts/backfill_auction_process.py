#!/usr/bin/env python3
"""ext_auction_process 历史回补脚本。

用法 (生产 venv, backend/ 目录下):
  .venv/bin/python scripts/backfill_auction_process.py --from 2026-12-01 --to 2026-12-10

按交易日逐日拉指定区间的完整竞价过程 + 09:25 撮合, 落
data/ext_data/ext_auction_process/timeseries/date=<日期>/, 与常规 9:26 采集
同一代码路径 (AuctionProcessCollector, 历史日自动走 series(date=) +
opening_match_history)。幂等: [symbol, time] 去重覆盖, 重跑不翻倍。

每日名单口径 (按优先级, 报告中如实标注, 不伪造覆盖度):
1. 当日 ext_auction_track_pool 分区名单 (精确, 仅池表上线后有分区的日子)
2. 当前双池快照 ∪ 策略缓存 ∪ 自选 (近似 — 历史日的真实池无法离线重建,
   state.json 只留最近一天; 重算历史选股会动生产策略缓存, 不做)

只写 ext_auction_process 自己的目录; 不动 fuyao 采集器与门槛。
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

import polars as pl  # noqa: E402

from app.custom import auction_track  # noqa: E402
from app.extensions.contracts import BACKEND_EXTENSION_API_VERSION, ExtCollectorContext  # noqa: E402
from app.market_time import cn_today  # noqa: E402
from app.services.ext_data import ExtConfigStore, rows_to_parquet  # noqa: E402
from app.services.trading_day import announced_weekday_closures  # noqa: E402

DATA_DIR = BACKEND.parent / "data"
POOL_EXT_ID = "ext_auction_track_pool"


def trading_days(start: date, end: date) -> list[date]:
    closures = announced_weekday_closures()
    days, d = [], start
    while d <= end:
        if d.weekday() < 5 and d not in closures:
            days.append(d)
        d += timedelta(days=1)
    return days


def symbols_for_day(day: date, data_dir: Path) -> tuple[list[str], str]:
    """当日名单: 池表当日分区精确名单, 否则当前名单近似 (口径如实返回)。"""
    part = data_dir / "ext_data" / POOL_EXT_ID / "timeseries" / f"date={day}" / "part.parquet"
    if part.exists():
        df = pl.read_parquet(part, glob=False)
        if not df.is_empty() and "symbol" in df.columns:
            return sorted(set(df["symbol"].to_list())), "池表当日分区(精确)"
    # 近似: resolve_pool_symbols 用当前双池快照∪缓存∪自选 (历史日必然带过期报错, 名单照给)
    symbols, _errors = auction_track.resolve_pool_symbols(data_dir, {}, day)
    return symbols, "当前名单(近似)"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--from", dest="start", required=True, help="起始日 YYYY-MM-DD")
    ap.add_argument("--to", dest="end", default=None, help="结束日 YYYY-MM-DD (默认今天)")
    args = ap.parse_args()
    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end) if args.end else cn_today()
    if start > end:
        ap.error("--from 晚于 --to")

    store = ExtConfigStore(DATA_DIR)
    cfg = store.get(auction_track.PROCESS_EXT_CONFIG_ID)
    if cfg is None:
        cfg = auction_track.ensure_process_config(DATA_DIR)

    days = trading_days(start, end)
    print(f"回补区间 {start}~{end}: {len(days)} 个交易日 {','.join(d.isoformat() for d in days)}")
    report = []
    failures: list[str] = []
    for day in days:
        symbols, basis = symbols_for_day(day, DATA_DIR)
        if not symbols:
            print(f"[{day}] 无名单, 跳过")
            continue
        ctx = ExtCollectorContext(
            api_version=BACKEND_EXTENSION_API_VERSION,
            data_dir=DATA_DIR,
            target_date=day,
            config_id=auction_track.PROCESS_EXT_CONFIG_ID,
            params={},
        )
        # 临时注入当日名单 (resolve_pool_symbols 对历史日只能给当前名单)
        import app.custom.auction_track as at
        orig = at.resolve_pool_symbols
        at.resolve_pool_symbols = lambda _dd, _p, _day: (symbols, ())
        try:
            result = at.AuctionProcessCollector().collect(ctx)
        finally:
            at.resolve_pool_symbols = orig
        written = rows_to_parquet(list(result.rows), cfg, DATA_DIR, snapshot_date=day)
        kinds = [r["kind"] for r in result.rows]
        n_proc, n_match = kinds.count("process"), kinds.count("match")
        zero_point = [s for s in symbols if s not in {r["symbol"] for r in result.rows}]
        rec = {
            "date": day.isoformat(), "名单口径": basis, "票数": len(symbols),
            "过程行": n_proc, "撮合行": n_match,
            "撮合完整率": round(n_match / len(symbols), 4) if symbols else None,
            "落盘行": written, "零数据票": zero_point,
            "partial_errors": list(result.partial_errors),
        }
        report.append(rec)
        flag = "OK" if not zero_point and n_match == len(symbols) else "WARN"
        print(f"[{day}] {flag} {basis} {len(symbols)}票 过程{n_proc} 撮合{n_match} 落盘{written}"
              + (f" 零数据:{','.join(zero_point)}" if zero_point else "")
              + (f" | {'；'.join(result.partial_errors)}" if result.partial_errors else ""))
        if zero_point:
            failures.append(f"{day}: {','.join(zero_point)}")

    out = DATA_DIR / "ext_data" / auction_track.PROCESS_EXT_CONFIG_ID / "backfill_report.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n报告: {out}")
    if failures:
        print(f"零数据票汇总: {failures}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
