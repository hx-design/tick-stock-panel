#!/usr/bin/env python
"""每日市场情绪仪表盘构建脚本 (item 777)。

用法（从 backend/ 目录运行, 或用 DATA_DIR 指定数据区）:
    .venv/bin/python -m scripts.build_sentiment_dashboard                 # 最新交易日
    .venv/bin/python -m scripts.build_sentiment_dashboard --date 2026-12-28
    DATA_DIR=/path/to/data .venv/bin/python -m scripts.build_sentiment_dashboard

产出: <data_dir>/sentiment/YYYY-MM-DD.json (含口径/指标/闸门/近20日序列)
      <data_dir>/sentiment/YYYY-MM-DD.md   (预案头部渲染块: 温度计 + 明细表)

只读 enriched/instruments/adj 基础库, 不拉取外部数据, 不写其他目录;
闸门为 advisory 输出, 不接入任何选股/调度流程。
"""
from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

from app.config import settings
from app.services import sentiment_dashboard as sd

logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description="构建每日市场情绪仪表盘")
    parser.add_argument("--data-dir", type=Path, default=settings.data_dir,
                        help="数据区根目录 (默认 settings.data_dir / DATA_DIR)")
    parser.add_argument("--date", type=date.fromisoformat, default=None,
                        help="目标交易日 (默认最新有 enriched 数据的交易日)")
    parser.add_argument("--days", type=int, default=sd.HISTORY_DAYS,
                        help="附带历史序列长度 (默认 20)")
    parser.add_argument("--stdout", action="store_true",
                        help="额外把 Markdown 渲染块打印到标准输出")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    payload = sd.build_dashboard(args.data_dir, as_of=args.date, history_days=args.days)
    paths = sd.write_outputs(args.data_dir, payload)

    m = payload["metrics"]
    gate = payload["gate"]
    print(f"[sentiment] {payload['date']} 闸门={gate['level']} "
          f"涨停{m['limit_up']} 跌停{m['limit_down']} 炸板{m['broken']} "
          f"最高{m['max_boards']}板 1进2={m['promo_1to2']}")
    print(f"[sentiment] JSON  -> {paths['json']}")
    print(f"[sentiment] MD    -> {paths['markdown']}")
    if args.stdout:
        print()
        print(sd.render_markdown(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
