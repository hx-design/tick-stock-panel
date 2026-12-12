"""深圳交易所竞价交易公开信息，沿用公开前台的报表及详情请求。"""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal

import httpx

REPORT_URL = "https://www.szse.cn/api/report/ShowReport/data"
SOURCE_URL = "https://www.szse.cn/disclosure/deal/public/"
_REASON_CODE = re.compile(r"ZBDM=([A-Za-z0-9]+)'")
_MULTI_DAY = re.compile(r"(\d{4})[-/]?(\d{2})[-/]?(\d{2})")


class UnpublishedError(Exception):
    """公开报表明确尚无该日数据。"""


def _report(client: httpx.Client, catalog: str, **params) -> list[dict]:
    response = client.get(REPORT_URL, params={"SHOWTYPE": "JSON", "CATALOGID": catalog, **params})
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list) or not data:
        raise ValueError("深交所报表结构不完整")
    return data


def _listings(client: httpx.Client, day: str) -> list[dict]:
    def page(n: int) -> dict:
        return _report(client, "1842_xxpl_after", txtStart=day, txtEnd=day, PAGENO=n)[0]

    first = page(1)
    meta = first["metadata"]
    count, pages = int(meta["recordcount"]), int(meta["pagecount"])
    rows = first["data"]
    if count == pages == 0 and not rows:
        raise UnpublishedError("深交所当日席位榜未发布")
    if not 1 <= pages <= 20:
        raise ValueError("深交所上榜原因分页异常")
    for n in range(2, pages + 1):
        result = page(n)
        if int(result["metadata"]["pageno"]) != n or int(result["metadata"]["recordcount"]) != count:
            raise ValueError("深交所分页数据发生变化")
        rows.extend(result["data"])
    if len(rows) != count or any(row["dqrq"] != day for row in rows):
        raise ValueError("深交所榜单日期或记录数不匹配")
    return rows


def _detail(client: httpx.Client, iso: str, listing: dict) -> tuple:
    code = listing["zqdm"]
    match = _REASON_CODE.search(listing["bz"])
    if not re.fullmatch(r"\d{6}", code) or match is None:
        raise ValueError("深交所上榜标的或原因编码缺失")
    header, body = _report(client, "1842_detal", TABKEY="tab1,tab2",
                           DQRQ=iso, ZQDM=code, ZBDM=match[1])
    detail, = header["data"]
    if detail["dqrq"] != iso or f"({code})" not in detail["zqjc"]:
        raise ValueError("深交所席位详情日期或标的错位")
    period = detail["ycqj"].strip()
    dates = ["-".join(parts) for parts in _MULTI_DAY.findall(period)]
    if period == "无":
        start = iso
    elif len(dates) == 2 and dates[0] <= dates[1] == iso:
        start = date.fromisoformat(dates[0]).isoformat()
    else:
        raise ValueError(f"深交所异常期间不可识别: {period}")
    rows = body["data"]
    sides = {"买": Counter(), "卖": Counter()}
    ranks = set()
    for row in rows:
        rank = row["mmlb"]
        if not re.fullmatch(r"[买卖][1-5]", rank) or rank in ranks:
            raise ValueError("深交所买卖榜排名异常")
        ranks.add(rank)
        name = row["zsmc"].strip()
        buy, sell = (Decimal(row[key].replace(",", "")) for key in ("mrje", "mcje"))
        if not name or not all(v.is_finite() and v >= 0 for v in (buy, sell)):
            raise ValueError("深交所席位名称或金额异常")
        sides[rank[0]][name, buy, sell] += 1
    if not rows and "严重异常期间" in detail["plyy"]:
        return code, listing["zqjc"], start, detail["plyy"], Counter()
    if not {"买1", "卖1"}.issubset(ranks):
        raise ValueError("深交所买卖双榜不完整")
    return code, listing["zqjc"], start, detail["plyy"], sides["买"] | sides["卖"]


def fetch_seats(day: date) -> list[dict]:
    """同一期间跨原因取多重集合并集，保留匿名机构的可观察重数。"""
    iso = day.isoformat()
    with httpx.Client(timeout=5.0) as client:
        listings = _listings(client, iso)
        with ThreadPoolExecutor(max_workers=3) as pool:
            details = list(pool.map(lambda row: _detail(client, iso, row), listings))

    seats = defaultdict(Counter)
    names = {}
    reasons = defaultdict(set)
    result = []
    for code, stock, start, reason, entries in details:
        names[code] = stock
        if not entries:
            result.append({
                "symbol": f"{code}.SZ", "stock": stock, "start_date": start, "scope": "multi",
                "kind": "listed", "reason": reason, "source": "深交所", "source_url": SOURCE_URL,
            })
        seats[code, start] |= entries
        for key in entries:
            reasons[code, start, key].add(reason)
    for (code, start), entries in sorted(seats.items()):
        for (seat, buy, sell), copies in sorted(entries.items()):
            for _ in range(copies if seat == "机构专用" else 1):
                result.append({
                    "symbol": f"{code}.SZ", "stock": names[code], "start_date": start,
                    "scope": "single" if start == iso else "multi", "kind": "seat",
                    "seat": seat, "buy": float(buy), "sell": float(sell), "net": float(buy - sell),
                    "reason": "；".join(sorted(reasons[code, start, (seat, buy, sell)])),
                    "source": "深交所", "source_url": SOURCE_URL,
                })
    return result
