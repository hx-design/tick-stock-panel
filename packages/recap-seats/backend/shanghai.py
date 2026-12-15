"""上海交易所公开竞价榜。只读取官网日榜，不查询私有标的。"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal

import httpx

from .shenzhen import UnpublishedError

PUBLIC = "https://www.sse.com.cn/disclosure/diclosure/public/"
QUERY = "https://query.sse.com.cn/marketdata/tradedata/"
BOARDS = {
    "sh_main": ("dailydata/", "queryAllTradeOpenDate.do", "branch", "abnormalStart", "abnormalEnd", 1),
    "sh_star": ("dailydatatib/", "queryKCBTradeInfo.do", "dept", "unnormalStartDate", "unnormalEndDate", 10_000),
}
REASONS = {
    "sh_main": {"1": "累计涨幅偏离", "2": "累计跌幅偏离", "11": "日涨幅偏离", "12": "日跌幅偏离",
                "13": "日振幅", "14": "日换手率", "15": "无涨跌幅限制"},
    "sh_star": {"1": "日涨幅", "2": "日跌幅", "3": "日振幅", "4": "日换手率",
                "5": "累计涨幅偏离", "6": "累计跌幅偏离"},
}


def _amounts(row, prefix, side, multiplier):
    names, amounts = (str(row.get(prefix + key + side) or "").split(",") for key in ("Name", "TxAmt"))
    if names == amounts == [""]:
        return {}
    if len(names) != len(amounts) or not 1 <= len(names) <= 5:
        raise ValueError("上交所席位名与金额数不符")
    entries = defaultdict(list)
    for name, amount in zip(names, amounts, strict=True):
        name, value = name.strip(), Decimal(amount)
        if not name or not value.is_finite() or value < 0:
            raise ValueError("上交所席位名称或金额异常")
        entries[name].append(value * multiplier)
    return entries


def parse(day: date, board: str, data: dict) -> list[dict]:
    path, _, prefix, start_key, end_key, multiplier = BOARDS[board]
    iso, compact = day.isoformat(), day.strftime("%Y%m%d")
    if any(data.get(key) for key in ("actionErrors", "fieldErrors")):
        raise ValueError("上交所日榜返回业务错误")
    listings = data["pageHelp"]["data"]
    if not isinstance(listings, list):
        raise TypeError("上交所日榜结构异常")
    if not listings:
        raise UnpublishedError("上交所当日日榜暂无数据")
    groups, reasons, names = defaultdict(Counter), defaultdict(set), {}
    for row in listings:
        if row["tradeDate"] != compact:
            raise ValueError("上交所日榜日期错位")
        if row["secType"] != "A":
            continue
        code, stock = row["secCode"], row["secAbbr"].strip()
        if not re.fullmatch(r"6\d{5}", code) or not stock:
            raise ValueError("上交所日榜证券标识异常")
        if row[end_key] != compact or not re.fullmatch(r"\d{8}", row[start_key] or ""):
            raise ValueError("上交所席位披露期间无效")
        start = datetime.strptime(row[start_key], "%Y%m%d").date().isoformat()
        if start > iso:
            raise ValueError("上交所席位披露期间倒序")
        kind = row["refType"]
        reason = REASONS[board].get(kind, f"披露类型 {kind}")
        key = code, start
        buy = _amounts(row, prefix, "B", multiplier)
        sell = _amounts(row, prefix, "S", multiplier)
        entries = Counter()
        for seat in buy.keys() | sell.keys():
            buys, sells = buy.get(seat, ()), sell.get(seat, ())
            if seat != "机构专用" and len(buys) == len(sells) == 1:
                entries[seat, buys[0], sells[0]] += 1
            else:
                entries.update((seat, value, None) for value in buys)
                entries.update((seat, None, value) for value in sells)
        groups[key] |= entries
        names[code] = stock
        for entry in entries or [(None, None, None)]:
            reasons[key, entry].add(reason)

    result = []
    for (code, start), seats in sorted(groups.items()):
        base = {"symbol": f"{code}.SH", "stock": names[code], "date": iso, "start_date": start,
                "scope": "single" if start == iso else "multi", "source": "上交所", "source_url": PUBLIC + path}
        for (seat, buy, sell), count in (seats or {(None, None, None): 1}).items():
            if seat and seat != "机构专用" and (buy is None or sell is None) and any(
                name == seat and b is not None and s is not None and (b == buy or s == sell)
                for name, b, s in seats
            ):
                continue
            for n in range(count if seat == "机构专用" else 1):
                one = float(buy) if buy is not None else None
                two = float(sell) if sell is not None else None
                result.append({**base, "kind": "seat" if seat else "listed", "seat": seat,
                               "buy": one, "sell": two, "net": float(buy - sell) if None not in (buy, sell) else None,
                               "reason": "；".join(sorted(reasons[(code, start), (seat, buy, sell)])),
                               "row_id": board + ":" + json.dumps([start, seat, one, two, n], ensure_ascii=False)})
    return result


def fetch(day: date, board: str) -> list[dict]:
    path, endpoint, *_ = BOARDS[board]
    params = {"tradeDate": day.strftime("%Y%m%d"), "flag": "1"}
    if board == "sh_main":
        params["token"] = "QUERY"
    response = httpx.get(QUERY + endpoint, params=params, headers={"Referer": PUBLIC + path}, timeout=5.0)
    response.raise_for_status()
    return parse(day, board, response.json())
