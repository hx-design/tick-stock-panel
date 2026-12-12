"""Query persisted disclosures or the same public tables used by the extension."""
from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import polars as pl
from app.config import settings
from app.services.recap_capital import CAPITAL_ID, capital_path
from app.services.recap_seat_labels import seat_label
from app.services.recap_seats import CONFIG_ID, partition_path

from . import web


def main() -> None:
    parser = argparse.ArgumentParser(description="游资席位追踪（JSON 输出）")
    parser.add_argument("--data-dir", type=Path, default=settings.data_dir)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--symbol")
    parser.add_argument("--seat", help="营业部原名或游资标签")
    parser.add_argument("--capital", action="store_true", help="查询本地资金及沪深大宗")
    parser.add_argument("--web", choices=("daily", "flow", "profile"), help="显式查询公开页面")
    args = parser.parse_args()
    if args.capital and args.web:
        parser.error("--capital 查询本地数据，请去掉 --web")
    if args.web == "daily":
        if not args.date:
            parser.error("--web daily 需要 --date")
        rows = web.daily(args.date)
    elif args.web == "flow":
        if not args.seat:
            parser.error("--web flow 需要 --seat")
        rows = web.flow(args.seat)
    elif args.web == "profile":
        if not args.seat:
            parser.error("--web profile 需要 --seat")
        rows = web.profile(args.seat)
    else:
        base = args.data_dir / "ext_data" / (CAPITAL_ID if args.capital else CONFIG_ID) / "timeseries"
        path_for = capital_path if args.capital else partition_path
        paths = [path_for(args.data_dir, args.date)] if args.date else sorted(base.glob("date=*/part.parquet"))
        rows = [row for path in paths if path.is_file()
                for row in pl.read_parquet(path, glob=False).to_dicts()]
    if args.date:
        rows = [row for row in rows if row.get("date", row.get("end_date")) == args.date.isoformat()]
    rows = [{**row, **seat_label(row)} if row.get("seat") or row.get("alias") else row for row in rows]
    if args.capital:
        for row in rows:
            for side in ("buyer", "seller"):
                if name := row.get(side):
                    row.update({f"{side}_{key}": value for key, value in seat_label({"seat": name}).items()})
    if args.seat:
        punctuation = str.maketrans("（）", "()")
        term = args.seat.translate(punctuation)
        rows = [row for row in rows if any(term in (row.get(k) or "").translate(punctuation)
                for k in ("seat", "alias", "seat_display", "seat_nickname_alternative",
                          "buyer", "seller", "buyer_seat_display", "seller_seat_display"))]
    if args.symbol:
        rows = [row for row in rows if (row.get("symbol") or row.get("code") or "").split(".")[0]
                == args.symbol.split(".")[0]]
    print(json.dumps(rows, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
