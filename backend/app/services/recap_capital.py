"""Build factual funds and block-trade observations from dated local snapshots."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from statistics import median

import polars as pl

from app.market_time import CN_TZ
from app.services.recap_seat_labels import CONNECT_SEATS, seat_label

CAPITAL_ID = "recap_capital"
ACTIVITY_LIMIT = 50


def capital_path(root: Path, day: date) -> Path:
    return root / "ext_data" / CAPITAL_ID / "timeseries" / f"date={day.isoformat()}" / "part.parquet"


def read_day(root: Path, day: date) -> list[dict]:
    path = capital_path(root, day)
    if not path.is_file():
        return []
    return pl.read_parquet(path, glob=False).filter(pl.col("date") == day.isoformat()).to_dicts()


def _bars(root: Path, day: date, columns: list[str]) -> pl.DataFrame:
    path = root / "kline_daily_enriched" / f"date={day.isoformat()}" / "part.parquet"
    if not path.is_file():
        return pl.DataFrame()
    return pl.read_parquet(path, columns=columns, glob=False).filter(pl.col("date") == day)


def activity(root: Path, day: date, *, symbols: set[str] | None = None) -> list[str]:
    df = _bars(root, day, ["date", "symbol", "amount"])
    if df.is_empty():
        return []
    if symbols is not None:
        df = df.filter(pl.col("symbol").is_in(sorted(symbols)))
    return (df.filter(pl.col("amount") > 0)
            .sort(["amount", "symbol"], descending=[True, False]).head(ACTIVITY_LIMIT)["symbol"].to_list())


def _industry_returns(
    root: Path, day: date, prev: date | None,
    exclude_symbols: frozenset[str] | set[str] | None = None,
) -> dict:
    path = root / "ext_data" / "ext_hy_ths" / "part.parquet"
    if prev is None or not path.is_file() or datetime.fromtimestamp(path.stat().st_mtime, CN_TZ).date() > day:
        return {}
    cols = ["date", "symbol", "close"]
    left, right = _bars(root, day, cols), _bars(root, prev, cols)
    if left.is_empty() or right.is_empty():
        return {}
    membership = pl.read_parquet(path, columns=["symbol", "所属同花顺行业"], glob=False)
    memberships = {r["symbol"]: r["所属同花顺行业"] for r in membership.to_dicts() if r["所属同花顺行业"]}
    returns = left.join(right, on="symbol", how="inner", suffix="_previous").filter(
        pl.col("close").is_finite() & pl.col("close_previous").is_finite() & (pl.col("close_previous") > 0),
    )
    if exclude_symbols:
        # item 691 复审 P1-2: 被排除票当日行情不可信, 不进行业同业中位数样本。
        returns = returns.filter(~pl.col("symbol").is_in(sorted(exclude_symbols)))
    cohorts = defaultdict(list)
    for row in returns.iter_rows(named=True):
        if sector := memberships.get(row["symbol"]):
            cohorts[sector].append(row["close"] / row["close_previous"] - 1)
    return {code: (sector, median(cohorts[sector])) for code, sector in memberships.items() if cohorts[sector]}


def flow_map(rows: list[dict]) -> dict[str, dict]:
    """The public ranking and the split rows use the same vendor order-size definition."""
    return {
        r["symbol"]: r for r in sorted(rows, key=lambda row: row["kind"] == "flow")
        if r["kind"] in {"rank", "flow"} and r.get("net") is not None and (r.get("amount") or 0) > 0
    }


def flow_window(dates: list[date], daily: dict, code: str, count: int) -> tuple[float | None, float | None, int]:
    found = [daily[d][code] for d in dates[-count:] if code in daily.get(d, {})]
    if len(found) != count or len({r["source"] for r in found}) != 1:
        return None, None, len(found)
    net = sum(r["net"] for r in found)
    return net, net / sum(r["amount"] for r in found), len(found)


def _money(value: float) -> str:
    return f"{value / 1e8:+.2f}亿"


def _coverage(rows, kind):
    return any(row["kind"] == f"coverage_{kind}" for row in rows)


def _nickname(name: str, labels: dict) -> str:
    return seat_label(labels.get(name, {"seat": name}))["seat_display"]


def seat_market_covered(rows, code):
    if code.endswith(".SH"):
        stage = "sh_star" if code.startswith(("688", "689")) else "sh_main"
        return any(r["kind"] == "coverage" and r.get("source") == stage for r in rows)
    return any(r["kind"] != "coverage" and r["symbol"].endswith(".SZ") for r in rows)


def _follow(dates, lhbs, code):
    day = dates[-1]
    current = [r for r in lhbs.get(day, ()) if r["symbol"] == code and r["kind"] == "seat"]
    fallback = ""
    for prev in reversed(dates[-6:-1]):
        records = [r for r in lhbs.get(prev, ()) if r["symbol"] == code and r["kind"] == "seat"
                   and r["scope"] == "single" and r["seat"] not in CONNECT_SEATS | {"机构专用"}]
        groups = defaultdict(list)
        for row in records:
            groups[row["seat"]].append(row)
        eligible = [group[0] for group in groups.values() if len(group) == 1 and (group[0]["net"] or 0) > 0]
        eligible.sort(key=lambda row: (not row.get("alias"), -row["net"], row["seat"]))
        if not eligible:
            continue
        current_names = {r["seat"] for r in current}
        row = next((r for r in eligible if r["seat"] in current_names), eligible[0])
        matched = [r for r in current if r["seat"] == row["seat"]]
        display = seat_label(row)["seat_display"]
        if matched:
            periods = sorted({(r["start_date"], r["date"]) for r in matched if r.get("start_date")})
            spans = "、".join(start if start == end else f"{start}至{end}" for start, end in periods)
            return f"{prev} {display}净买{_money(row['net'])}，同席再披露（{spans or '期间缺失'}）"
        if not seat_market_covered(lhbs.get(day, ()), code):
            state = "当日龙虎榜未齐"
        elif any(r["symbol"] == code for r in lhbs[day]):
            state = "当日已上榜，同席未见于已覆盖明细"
        else:
            state = "当日未上榜"
        if not fallback:
            fallback = f"{prev} {display}净买{_money(row['net'])}，{state}，同席买卖未知"
    return fallback


def _outflow_streak(dates, daily, code):
    streak = 0
    for day in reversed(dates[-8:]):
        row = daily.get(day, {}).get(code)
        if not row or row["net"] >= 0:
            break
        streak += 1
    return streak


def render_capital(
    root: Path, day: date, dates: list[date], lhbs: dict, symbols: set[str], names: dict,
    exclude_symbols: frozenset[str] | set[str] | None = None,
) -> str:
    dates = sorted(d for d in dates if d <= day)
    if not dates or dates[-1] != day:
        return ""
    books = {d: read_day(root, d) for d in dates[-8:]}
    if not any(books.values()):
        return f"### 热门股资金与大宗\n{day} 本地暂无资金与大宗快照，1/3/5日待更新。"
    rows = books[day]
    if exclude_symbols:
        # item 691 复审 P1-2: 被复盘降级排除的票不进当日资金榜/观察/大宗;
        # coverage_* 行 (symbol 为空) 保留, 不影响榜面齐缺标记。
        rows = [r for r in rows if r.get("symbol") not in exclude_symbols]
        books[day] = rows
    daily = {d: flow_map(items) for d, items in books.items()}
    cutoff = day.isoformat()
    history = {
        d: {r["symbol"]: r for r in items
            if r["kind"] == "flow_history" and r["source"] == "证券之星"
            and r.get("source_date") and r["source_date"] <= cutoff
            and r.get("net") is not None and (r.get("amount") or 0) > 0}
        for d, items in books.items()
    }
    industry_refs = {r["symbol"]: f"{r['industry']}同期参考中位涨跌{r['change']:+.1%}"
                     for r in rows if r["kind"] == "industry_history" and r.get("industry")
                     and r.get("change") is not None and r.get("source_date") and r["source_date"] <= cutoff}
    cur = daily[day]
    prev = dates[-2] if len(dates) > 1 else None
    active = activity(root, day)
    if exclude_symbols and active:
        active = [s for s in active if s not in exclude_symbols]
    public = {r["symbol"] for r in rows if r["kind"] == "rank"} | set(active)
    ranked = [cur[c] for c in public & cur.keys()]
    buys = sorted((r for r in ranked if r["net"] > 0), key=lambda r: (-r["net"], r["symbol"]))
    sells = sorted((r for r in ranked if r["net"] < 0), key=lambda r: (r["net"], r["symbol"]))
    recent = max((d for d, items in books.items() if _coverage(items, "rank")), default=None)
    lines = ["### 热门股资金与大宗",
             f"数据日 {day}。",
             "资金按牛牛股大单＋超大单口径。明细见 TSP「数据 → 扩展数据 → 复盘资金与大宗」。"]
    if _coverage(rows, "rank"):
        coverage = f"TSP 活跃样本{len(set(active) & cur.keys())}/{len(active)}有资金值" if active else "TSP 成交额样本未就绪"
        lines.append(f"市场资金截面为净流入前50、净流出前20，与 TSP 成交额前{ACTIVITY_LIMIT}并集。{coverage}。")
        for title, ranked_side in (("净流入", buys), ("净流出", sells)):
            lines.append(f"{title} · " + ("、".join(r["stock"] + _money(r["net"]) for r in ranked_side[:3]) or "无覆盖样本"))
    else:
        lines.append(f"{day} 资金榜待更新；最近已保存披露 {recent or '暂无'}。")
        if recent:
            prior = sorted((r for r in books[recent] if r["kind"] == "rank"), key=lambda r: r["net"])
            if prior:
                lines.append(f"{recent} 资金榜回看 · 流入 {prior[-1]['stock']}{_money(prior[-1]['net'])}，"
                             f"流出 {prior[0]['stock']}{_money(prior[0]['net'])}。")

    candidates = [r for r in (*buys[:5], *sells[:5]) if abs(r["net"] / r["amount"]) >= 0.03]
    recent_days = dates[-3:]
    if len(recent_days) == 3 and all(lhbs.get(d) for d in recent_days):
        disclosed = {row["symbol"] for d in recent_days for row in lhbs[d] if row["kind"] != "coverage"}
        fresh = [r for r in candidates if r["symbol"] not in disclosed
                 and all(seat_market_covered(lhbs[d], r["symbol"]) for d in recent_days)]
        if any(r["symbol"] not in disclosed and r not in fresh for r in candidates):
            lines.append("部分热门股的交易所近3日榜单未齐，未判定是否上榜。")
        if fresh:
            industries = _industry_returns(root, day, prev, exclude_symbols)
            inflows = [row for row in fresh if row["net"] > 0][:3]
            outflows = [row for row in fresh if row["net"] < 0][:2]
            for row in inflows + outflows:
                past = daily.get(prev, {}).get(row["symbol"])
                trend = ("前一交易日缺数" if past is None else "本日新触发" if
                         abs(past["net"] / past["amount"]) < .03 or past["net"] * row["net"] < 0 else "同向延续")
                sector = industries.get(row["symbol"])
                context = (f"{sector[0]}同业中位涨跌{sector[1]:+.1%}" if sector else
                           industry_refs.get(row["symbol"], "板块缺截至日快照"))
                contrary = "股价与大单方向相反" if row["change"] * row["net"] < 0 else "公开大单可能来自机构或大户"
                lines.append(f"近3日未上榜观察 · {row['stock']} {trend}，净{_money(row['net'])}"
                             f"（{row['net'] / row['amount']:+.1%}），涨跌{row['change']:+.1%}，"
                             f"换手{row['turnover']:.1%}，{context}；反证或边界：{contrary}。")
    else:
        lines.append("近3日龙虎榜有缺日，热门股只列金额，暂不判定近期未上榜。")

    divergence = [(r, _outflow_streak(dates, daily, r["symbol"]))
                  for r in sells if r["change"] > 0 and r["symbol"] not in symbols]
    for row, streak in [(row, n) for row, n in divergence if n >= 2][:2]:
        lines.append(f"热门股背离 · {row['stock']}上涨{row['change']:+.1%}，大单连续{streak}个交易日净流出。")

    for code in sorted(symbols):
        stats = []
        for n in (1, 3, 5):
            net, ratio, found = flow_window(dates, daily, code, n)
            source = ""
            if net is None:
                net, ratio, _ = flow_window(dates, history, code, n)
                source = "，证星补录"
            if net is None:
                missing = "、".join(d.strftime("%m/%d") for d in dates[-n:] if code not in daily.get(d, {}))
                detail = f"，缺 {missing}" if missing else "，口径未齐"
                stats.append(f"{n}日缺数（{found}/{n}）{detail}")
            else:
                stats.append(f"{n}日{_money(net)}（{ratio:+.1%}{source}）")
        name = names.get(code) or cur.get(code, {}).get("stock") or code
        text = f"{name} · " + " / ".join(stats)
        if cur.get(code, {}).get("kind") == "rank":
            text += "；当日只有榜单净额，缺分档"
        if code in cur and cur[code]["change"] > 0:
            streak = _outflow_streak(dates, daily, code)
            if streak >= 2:
                text += f"；涨价背离：大单连续{streak}个交易日净流出"
        if follow := _follow(dates, lhbs, code):
            text += f"；席位跟踪 {follow}"
        if code in industry_refs:
            text += f"；{industry_refs[code]}"
        lines.append(text)

    focus = symbols | {r["symbol"] for r in buys[:5] + sells[:5]}
    blocks = defaultdict(list)
    for row in rows:
        if row["kind"] in {"block_sz", "block_sh"} and row["symbol"] in focus:
            blocks[row["kind"], row["symbol"]].append(row)
    labels = {r["seat"]: r for d in dates for r in lhbs.get(d, ()) if r["kind"] == "seat" and r.get("alias")}
    for group in sorted(blocks.values(), key=lambda items: -sum(r["amount"] for r in items))[:3]:
        one = group[0]
        org_buys = sum(r["amount"] for r in group if r["buyer"] == "机构专用")
        org_sells = sum(r["amount"] for r in group if r["seller"] == "机构专用")
        label_group = [f"{direction}{_nickname(name, labels)}"
                       for direction, key in (("买方", "buyer"), ("卖方", "seller"))
                       for name in dict.fromkeys(r[key] for r in group)
                       if name and name != "机构专用" and seat_label(labels.get(name, {"seat": name}))["seat_nickname"]]
        org = f"，机构买{_money(org_buys)}、卖{_money(org_sells)}" if org_buys or org_sells else ""
        alias = f"，{'、'.join(label_group[:2])}" if label_group else ""
        lines.append(f"{one['source']}{one['method']} · {one['stock']} {len(group)}笔，"
                     f"成交{_money(sum(r['amount'] for r in group))}{org}{alias}。")
    missing = [label for kind, label in (("block_sz", "深市协议大宗"), ("block_sh", "沪市成交申报大宗"))
               if not _coverage(rows, kind)]
    if missing:
        lines.append(f"{'、'.join(missing)}暂无当日已验证分区。")
    lines.append("大单方向与协议大宗分列。待后续公开榜核对同席与披露区间，未披露日无法判断资金身份。")
    return "\n".join(lines)
