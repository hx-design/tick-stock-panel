"""Render public seat disclosures from the local extension table."""
from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime
from itertools import pairwise
from pathlib import Path

import polars as pl

from app.market_time import CN_TZ
from app.services.dragon_tiger import _local_trading_days
from app.services.ext_data import ExtConfigStore
from app.services.recap_capital import render_capital, seat_market_covered
from app.services.recap_seat_labels import CONNECT_SEATS, needs_label_display, seat_caption

CONFIG_ID = "recap_seats"
HEADING = "## 游资席位追踪"
logger = logging.getLogger(__name__)


def partition_path(data_dir: Path, day: date) -> Path:
    return data_dir / "ext_data" / CONFIG_ID / "timeseries" / f"date={day.isoformat()}" / "part.parquet"


def _public_symbols(data_dir: Path, day: date) -> set[str]:
    from app.services import watchlist
    from app.strategy import live_ledger

    cutoff = day.isoformat()
    with live_ledger.LIVE_LOCK:
        fills = [fill for fill in live_ledger.load_fills(data_dir)
                 if (fill.get("trade_date") or fill.get("date") or "9999") <= cutoff]
    positions, _ = live_ledger.replay(fills, [])
    group_ids = {group["id"] for group in watchlist.list_groups() if group["name"] == "核心监控"}
    return {code for code, position in positions.items() if position["qty"] > 0} | {
        row["symbol"] for row in watchlist.list_symbols()
        if group_ids.intersection(row.get("group_ids") or [])
        and (row.get("added_at") or "")[:10] <= cutoff
    }


def _missing_status(config, target: date) -> str:
    pull = config.pull if config else None
    if pull and pull.last_run:
        last_day = datetime.fromisoformat(pull.last_run).astimezone(CN_TZ).date()
        if last_day == target:
            if pull.last_status == "error":
                return "取数失败，待补采"
            if pull.last_message == "龙虎榜尚未发布" or "待披露" in (pull.last_message or ""):
                return "未发布，待更新"
    return "待更新（本地暂无当日有效快照）"


def build_section(
    repo, target: date, last_archive: str | None = None,
    exclude_symbols: frozenset[str] | set[str] | None = None,
) -> str:
    """Read only local data after model generation. Return text for archive and delivery.

    exclude_symbols (item 691 复审 P1-2): 当日缺权威日K被复盘降级排除的票。
    从追踪标的集合与资金节排名/行业样本中剔除, 保证与主总览口径一致。
    """
    try:
        data_dir = repo.store.data_dir
        config = ExtConfigStore(data_dir).get(CONFIG_ID)
        if config is None:
            return ""
        symbols = _public_symbols(data_dir, target)
        if exclude_symbols:
            symbols = symbols - set(exclude_symbols)
        days = sorted({target, *(d for d in _local_trading_days(data_dir) if d <= target)})[-15:]
        paths = {day: path for day in days if (path := partition_path(data_dir, day)).is_file()}
        rows = {
            day: pl.read_parquet(path, glob=False).filter(pl.col("date") == day.isoformat()).to_dicts()
            for day, path in paths.items()
        }
        recovered = set()
        if last_archive:
            moment = datetime.fromisoformat(last_archive)
            if moment.tzinfo is None:
                moment = moment.replace(tzinfo=CN_TZ)
            recovered = {day for day, path in paths.items() if day < target and path.stat().st_mtime > moment.timestamp()}
        names = repo.get_name_map(sorted(symbols))
        section = render(target, days, rows, symbols, names, _missing_status(config, target), recovered)
        try:
            funds = render_capital(data_dir, target, days, rows, symbols, names,
                                   exclude_symbols=exclude_symbols)
        except Exception as error:  # noqa: BLE001 — funds failures must not suppress the seat section
            logger.warning("复盘资金与大宗读取失败 (%s)", type(error).__name__)
            funds = "### 热门股资金与大宗\n本地资金与大宗读取失败。"
        if not funds:
            return section
        heading, _, content = section.partition("\n\n")
        return f"{heading}\n\n{funds}\n\n### 龙虎榜席位\n{content}"
    except Exception as error:  # noqa: BLE001 — optional public section must not block the report
        logger.warning("复盘席位追踪读取失败 (%s)", type(error).__name__)
        return f"{HEADING}\n\n本地席位追踪取数失败。"


def _money(value: float | None) -> str:
    return f"{value / 1e4:+,.1f}万" if value is not None else "未知"


def _seat_history(day, days, books, symbol, seat, net):
    observed = []
    for date_ in days:
        if date_ > day:
            break
        amounts = {
            row["net"] for row in books.get(date_, ())
            if row["scope"] == "single" and row["kind"] == "seat"
            and row["symbol"] == symbol and row["seat"] == seat and row["net"] is not None
        }
        if len(amounts) == 1:
            observed.append((date_, amounts.pop()))
    previous = {d: v for d, v in observed if d < day}
    index = days.index(day)
    last = previous.get(days[index - 1]) if index else None
    if not previous:
        trend = "窗口内首次可见"
    elif last is not None and last > 0 and net > 0:
        trend = "连续净买"
    elif last is not None and last > 0 and net < 0:
        trend = "转净卖"
    else:
        trend = ""
    # 分母只含隔日同股同席也公开披露的正净额事件。
    pairs = [(previous[d1], previous[d2] if d2 < day else net)
             for d1, d2 in pairwise(days)
             if d1 in previous and (d2 in previous or d2 == day) and previous[d1] > 0]
    if pairs:
        count = sum(right < 0 for _, right in pairs)
        trend += ("，" if trend else "") + f"隔日再披露转卖 {count}/{len(pairs)}"
    return trend


def _stock_lines(day, days, books, symbol, rows):
    scopes = defaultdict(list)
    for row in rows:
        scopes[row["scope"], row.get("start_date") if row["kind"] == "seat" else None].append(row)
    lines = []
    for (scope, start), values in sorted(
        scopes.items(), key=lambda entry: (entry[0][0] != "single", entry[0][0], entry[0][1] or ""),
    ):
        if all(row["kind"] == "web" for row in values):
            continue
        seats = [row for row in values if row["kind"] == "seat"]
        if not seats and any(key[0] == scope and key[1] for key in scopes):
            continue
        label = {"single": "单日榜", "multi": "多日榜", "unknown": "期间未标"}[scope]
        if scope == "multi" and start:
            label += f"（{start} 至 {day}）"
        org = [row for row in seats if row["seat"] == "机构专用"]
        tags = [row for row in rows if row["scope"] == scope and row["kind"] == "tag"]
        named = defaultdict(list)
        for row in seats:
            if row["seat"] != "机构专用" and "股通专用" not in row["seat"]:
                named[row["seat"]].append(row)
        ranked = sorted(named.values(), key=lambda group: (
            not any(row.get("alias") for row in group),
            -max(max(abs(row[key] or 0) for key in ("net", "buy", "sell")) for row in group),
            group[0]["seat"],
        ))
        parts = []
        org_net = sum(r["net"] for r in org) if all(r["net"] is not None for r in org) else None
        if org_net is None:
            buys = sum(r["buy"] is not None for r in org)
            sells = sum(r["sell"] is not None for r in org)
            parts.append(f"机构专用买方{buys}条、卖方{sells}条，无法配对净额")
        elif org:
            parts.append(f"机构专用{len(org)}席，披露净额{_money(org_net)}")
        elif not seats:
            org_values = {r["net"] for r in values if r["kind"] == "institution" and r["net"] is not None}
            if len(org_values) == 1:
                parts.append(f"扶摇机构汇总净额{_money(org_values.pop())}")
        displayed = ranked[:2]
        extra = next((group for group in ranked[2:] if needs_label_display(group[0])), None)
        if extra is not None:
            displayed.append(extra)
        for group in displayed:
            row = group[0]
            name = seat_caption(row)
            amounts = sorted({r["net"] for r in group if r["net"] is not None})
            if len(amounts) > 1:
                parts.append(f"{name} 净额{_money(amounts[0])}至{_money(amounts[-1])}（同期间不同披露，不累加）")
                continue
            item = f"{name} 买{_money(row['buy'])} 卖{_money(row['sell'])} 净{_money(row['net'])}"
            if len(group) > 1 and any(r["net"] is None for r in group):
                item += "（同期间另有单侧披露）"
            if scope == "single" and row["net"] is not None and (
                trend := _seat_history(day, days, books, symbol, row["seat"], row["net"])
            ):
                item += f"，{trend}"
            related = sorted({
                candidate["stock"] for candidate in books[day]
                if candidate["kind"] == "seat" and candidate["seat"] == row["seat"]
                and candidate["symbol"] != symbol and candidate["scope"] == scope
                and candidate.get("start_date") == start
            })
            if related:
                item += f"，同席 {'、'.join(related[:2])}"
            parts.append(item)
        for seat in sorted({row["seat"] for row in seats if row["seat"] in CONNECT_SEATS}):
            channel = [row for row in seats if row["seat"] == seat]
            amounts = sorted({row["net"] for row in channel if row["net"] is not None})
            net = _money(amounts[0] if amounts else None)
            if len(amounts) > 1:
                net += f"至{_money(amounts[-1])}（同期间不同披露）"
            parts.append(f"{seat_caption(channel[0])} 净{net}")
        if not seats:
            parts.append("原席位明细未覆盖")
            parts.extend(f"{seat_caption(t)} 净{_money(t['net'])}" for t in
                         sorted(tags, key=lambda tag: (-abs(tag["net"]), tag["alias"]))[:2])
        if org_net and ranked:
            active = {g[0]["net"] > 0 for g in ranked if len(g) == 1 and g[0].get("alias") and g[0]["net"]}
            if len(active) == 1 and org_net and (org_net > 0) not in active:
                parts.append("机构与已标注活跃席位方向分化，次日看有无接力")
        lines.append(f"{label} · " + "；".join(parts or ["暂无可辨识席位"]))
    web_rows = [r for r in rows if r["kind"] == "web" and r.get("net") is not None
                and r.get("alias") != r.get("seat")
                and "待核实" not in (r.get("alias") or "")]
    if web_rows and not any(r["kind"] == "seat" for r in rows):
        row = max(web_rows, key=lambda r: abs(r["net"]))
        lines.append(f"牛牛股网页补充（期间未标）{seat_caption(row)} 净{_money(row['net'])}")
    return " / ".join(lines)


def render(
    target: date, days: list[date], books: dict, symbols: set[str], names: dict, missing: str,
    recovered: set[date] | None = None,
) -> str:
    """Use disclosure dates only, including for explicit historical replays."""
    days = sorted(d for d in days if d <= target)
    coverage = {day: rows for day, rows in books.items() if day in days and rows}
    books = {day: [r for r in rows if r["kind"] != "coverage"] for day, rows in coverage.items()}
    books = {day: rows for day, rows in books.items() if rows}
    latest = max(books, default=None)
    lines = [HEADING, "", "昵称为平台席位标签。明细见 TSP「数据 → 扩展数据 → 游资席位追踪」。"]
    if not symbols:
        return "\n".join([*lines, "当日无追踪标的。"])
    if target not in books:
        lines.append(f"{target} 当日{missing}。最近已保存披露日 {latest or '暂无'}。")
        stale = defaultdict(list)
        for code in sorted(symbols):
            recent = max((d for d, rows in books.items() if any(r["symbol"] == code for r in rows)), default=None)
            stale[recent].append(names.get(code, code))
        for recent, stocks in sorted(stale.items(), key=lambda entry: entry[0] or date.min, reverse=True):
            lines.append(f"- {'、'.join(stocks)} · 窗口内最近披露 {recent or '暂无'}")
    earlier = sorted((day for day in books if day < target), reverse=True)
    backfill = [day for day in earlier if day in (recovered or ())]
    for day in (target, *(backfill or earlier[:1])):
        if day not in books:
            continue
        selected = defaultdict(list)
        for row in books[day]:
            if row["symbol"] in symbols:
                selected[row["symbol"]].append(row)
        if day != target and not selected:
            continue
        lines.append(f"\n**{day} {'当日披露' if day == target else '前次披露回看'}**")
        for code in sorted(selected):
            rows = selected[code]
            lines.append(f"- {rows[0]['stock']} {code[:6]} · {_stock_lines(day, days, books, code, rows)}")
        if day == target:
            for code in sorted(symbols - selected.keys()):
                recent = max((d for d, rows in books.items() if any(r["symbol"] == code for r in rows)), default=None)
                status = "当日未上榜" if seat_market_covered(coverage[day], code) else "当日所属交易所披露待齐"
                lines.append(f"- {names.get(code, code)} {code[:6]} · {status}；窗口内最近披露 {recent or '暂无'}")
    lines.append("\n次日观察同席是否再披露转卖、机构与活跃席位方向是否延续。公开榜只覆盖披露成交，缺榜无法判断余仓、持有期或个人身份。")
    return "\n".join(lines)
