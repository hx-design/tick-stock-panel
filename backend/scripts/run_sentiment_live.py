#!/usr/bin/env python
"""盘中情绪快照守护进程 (item 781) — 后台常算, 取用即读。

用法 (独立进程, 不依赖 TSP 服务, 对其零改动):
    .venv/bin/python -m scripts.run_sentiment_live                    # 默认 45s 节奏
    .venv/bin/python -m scripts.run_sentiment_live --interval 30
    .venv/bin/python -m scripts.run_sentiment_live --once             # 单次快照 (调试)
    DATA_DIR=/path/to/data .venv/bin/python -m scripts.run_sentiment_live

行为:
- 工作日 09:25-11:30:30 / 12:59-15:05 (北京时间) 按节奏拉全市场实时快照,
  经 app.services.sentiment_live 计算后原子写 <data_dir>/sentiment/live.json;
- 15:00 后的首次成功快照标注 is_closed=true (收盘末态保留), 当日不再拉取;
- 其余时间安静待机 (仅时钟检查, 不拉数据); 拉取失败保留上一份 live.json
  并记日志, 进程不退出。

停止: kill <pid> (日志默认在 <data_dir>/sentiment/live-daemon.log)。
"""
from __future__ import annotations

import argparse
import logging
import time
from datetime import date
from pathlib import Path

from app.config import settings
from app.market_time import cn_now, cn_today
from app.services import sentiment_live as sl

logger = logging.getLogger("sentiment_live")


def _setup_logging(log_file: Path | None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
    )


def tick(ctx: sl.LiveContext, data_dir: Path, *, interval: int,
         closed_dates: set[date], source: str | None = None) -> bool:
    """单次拉取+计算+写盘。返回本 tick 是否成功。"""
    now = cn_now()
    if ctx.trade_date != cn_today():
        raise RuntimeError("上下文交易日与当前日期不一致, 需重建上下文")
    if ctx.trade_date in closed_dates:
        return True  # 当日已收盘定版, 静默跳过
    rows = sl.fetch_realtime_rows(data_dir, source)
    payload = sl.compute_live_metrics(ctx, rows, now)
    if now.time() >= sl.CLOSE_MARK:
        payload["is_closed"] = True
        closed_dates.add(ctx.trade_date)
        logger.info("收盘末态已定版 (is_closed=true), 当日停止拉取")
    path = sl.write_live_snapshot(data_dir, payload)
    m = payload["metrics"]
    gate = (payload.get("gate_preview") or {}).get("level", "—")
    logger.info("live.json 已更新: 涨停%d 跌停%d 炸板%d 最高%d板 1进2=%s 闸门预览=%s (%s)",
                m["limit_up"], m["limit_down"], m["broken"], m["max_boards"],
                m["promo_1to2"], gate, path)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="盘中情绪快照守护进程")
    parser.add_argument("--data-dir", type=Path, default=settings.data_dir,
                        help="数据区根目录 (默认 settings.data_dir / DATA_DIR)")
    parser.add_argument("--interval", type=int, default=sl.DEFAULT_INTERVAL_S,
                        help=f"拉取节奏秒数 (默认 {sl.DEFAULT_INTERVAL_S}, 下限 {sl.MIN_INTERVAL_S})")
    parser.add_argument("--source", default=None, help="指定自定义行情源名 (默认自动选择)")
    parser.add_argument("--once", action="store_true",
                        help="单次快照后退出 (调试/回放用, 不受交易时段限制)")
    parser.add_argument("--no-log-file", action="store_true", help="不写日志文件, 只输出到标准输出")
    args = parser.parse_args()

    interval = max(sl.MIN_INTERVAL_S, args.interval)
    log_file = None if args.no_log_file else args.data_dir / "sentiment" / "live-daemon.log"
    _setup_logging(log_file)
    logger.info("sentiment_live 守护进程启动: data_dir=%s interval=%ds source=%s",
                args.data_dir, interval, args.source or "auto")

    ctx: sl.LiveContext | None = None
    closed_dates: set[date] = set()

    if args.once:
        ctx = sl.prepare_live_context(args.data_dir)
        ok = tick(ctx, args.data_dir, interval=interval, closed_dates=closed_dates, source=args.source)
        return 0 if ok else 1

    while True:
        try:
            if not sl.in_live_session():
                # 安静待机: 只看时钟, 不拉数据
                time.sleep(30)
                continue
            if ctx is None or ctx.trade_date != cn_today():
                ctx = sl.prepare_live_context(args.data_dir)
                logger.info("会话上下文就绪: 交易日=%s 昨日=%s 基线=%d天(%s)",
                            ctx.trade_date, ctx.prior_date, len(ctx.baselines),
                            ctx.baseline_source or "无")
            tick(ctx, args.data_dir, interval=interval, closed_dates=closed_dates, source=args.source)
        except KeyboardInterrupt:
            logger.info("收到中断, 退出")
            return 0
        except Exception as e:  # noqa: BLE001 — 守护进程不因单次失败退出
            logger.warning("本 tick 失败 (%s: %s), 保留上一份 live.json",
                           type(e).__name__, e)
        time.sleep(interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
