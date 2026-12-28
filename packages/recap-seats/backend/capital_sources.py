"""Dated public snapshots. Requests carry market dates or publicly selected symbols."""

from __future__ import annotations

import math
from datetime import date
from html import unescape

import httpx
from app.services.dragon_tiger import derive_thscode

from . import web
from .shenzhen import UnpublishedError, _report

RANK_URL = "https://niuniugu.cn/seo/moneyflow/"
STOCK_URL = "https://niuniugu.cn/seo/stock/"
SZ_URL = "https://www.szse.cn/disclosure/deal/block/equity/index.html"
SH_URL = "https://www.sse.com.cn/disclosure/diclosure/block/deal/dzjyxx/"


def _number(value: str) -> float:
    result = float(value.replace(",", ""))
    if not math.isfinite(result):
        raise ValueError("金额或行情字段不是有限数值")
    return result


def _fraction(value: str) -> float:
    if not value.endswith("%"):
        raise ValueError("缺少比率单位")
    return _number(value[:-1]) / 100


def market_ranks(day: date) -> list[dict]:
    iso = day.isoformat()
    url = RANK_URL + iso
    try:
        page = web.Tables(web._get(url))
    except httpx.HTTPStatusError as error:
        # 缺少日期页时，站点把日期当成牛散名称并返回这一占位页。
        if error.response.status_code == 404:
            placeholder = web.Tables(error.response.text)
            if placeholder.title == f"{iso} 暂无持仓数据" and not placeholder.tables:
                raise UnpublishedError("牛牛股当日资金榜尚无日期页") from error
        raise
    if page.title != f"{iso} 主力资金净流入榜":
        raise ValueError("资金榜日期不一致")
    groups = {}
    for heading, table in page.tables:
        if heading not in {"主力净流入前 50 名", "主力净流出前 20 名"}:
            continue
        inflow = "流入" in heading
        direction = "主力净流入" if inflow else "主力净流出"
        columns = ["排名", "股票", "代码", "涨跌幅", "收盘价", direction, "净占比", "换手率", "成交额"]
        if heading in groups or len(table) != (51 if inflow else 21) or table[0] != columns:
            raise ValueError("市场资金双榜不完整")
        rows = {}
        for position, row in enumerate(table[1:], 1):
            rank, stock, code, change, close, net, _ratio, turnover, amount = row
            symbol = derive_thscode(code) or (f"{code}.BJ" if code.isdigit() and code.startswith("920") else None)
            value = web._amount(net)
            turnover_amount = web._amount(amount)
            if (
                rank != str(position) or not stock or not symbol or symbol in rows
                or not value or (value > 0) != inflow or not turnover_amount or turnover_amount < 0
            ):
                raise ValueError("资金榜名次、方向、代码或金额异常")
            rows[symbol] = {
                "symbol": symbol, "stock": stock, "kind": "rank", "date": iso, "source": "牛牛股",
                "source_url": url, "rank": position, "net": value, "amount": turnover_amount,
                "change": _fraction(change), "turnover": _fraction(turnover), "close": _number(close),
            }
        groups[heading] = rows
    if len(groups) != 2:
        raise ValueError("缺少市场资金双榜")
    one, two = groups.values()
    if one.keys() & two.keys():
        raise ValueError("资金双榜标的重复")
    return [*one.values(), *two.values()]


def stock_flows(symbol: str) -> list[dict]:
    code = symbol[:6]
    url = STOCK_URL + code
    page = web.Tables(web._get(url))
    if not page.title.endswith(f"（{code}）股票数据"):
        raise ValueError("个股资金网页标的错位")
    quotes, flows = {}, {}
    for heading, table in page.tables:
        if not table:
            continue
        if heading == "资金流向（逐日，分单型）" and table[0][:5] == ["日期", "主力净流入", "主力净占比", "超大单", "大单"]:
            flows = {row[0]: (web._amount(row[3]), web._amount(row[4])) for row in table[1:]}
        if heading == "最近 5 个交易日行情" and table[0][:3] == ["日期", "收盘价(元)", "涨跌幅"]:
            quotes = {row[0]: row[1:] for row in table[1:]}
    if not flows or not quotes:
        raise ValueError("个股资金网页未返回分档行情")
    result = []
    for day, (large1, large2) in flows.items():
        if day not in quotes or None in (large1, large2):
            continue
        close, change, amount, turnover = quotes[day]
        result.append({
            "symbol": symbol, "stock": page.title.split("（")[0], "kind": "flow", "date": date.fromisoformat(day).isoformat(),
            "source": "牛牛股", "source_url": url, "net": large1 + large2, "super_large_net": large1,
            "large_net": large2, "amount": web._amount(amount), "change": _fraction(change),
            "turnover": _fraction(turnover), "close": _number(close),
        })
    return result


def sz_blocks(day: date) -> list[dict]:
    iso = day.isoformat()
    with httpx.Client(timeout=5) as client:
        def page(index):
            return _report(client, "1265", TABKEY="tab1", txtKsrq=iso, txtZzrq=iso, PAGENO=index)[0]

        first = page(1)
        count = int(first["metadata"]["recordcount"])
        total_pages = int(first["metadata"]["pagecount"])
        rows = list(first["data"])
        if not 0 <= total_pages <= 30:
            raise ValueError("深交所协议大宗分页异常")
        for index in range(2, total_pages + 1):
            block = page(index)
            if int(block["metadata"]["pageno"]) != index or int(block["metadata"]["recordcount"]) != count:
                raise ValueError("深交所协议大宗分页变动")
            if block["data"] == first["data"]:
                raise ValueError("深交所协议大宗重复页")
            rows.extend(block["data"])
    if len(rows) != count or any(row["cjrq"] != iso for row in rows):
        raise ValueError("深交所协议大宗日期或长度不符")
    return [
        {
            "symbol": f"{row['zqdh']}.SZ", "stock": unescape(row["zqjc"]).replace("\xa0", ""),
            "date": iso, "kind": "block_sz", "source": "深交所", "source_url": SZ_URL,
            "amount": _number(row["cjjenew"]) * 10_000, "quantity": _number(row["cjgsnew"]) * 10_000,
            "price": _number(row["cjjg"]), "buyer": row["bxwmc"], "seller": row["sxwmc"],
            "method": "协议大宗",
        }
        for row in rows if row["zqdh"].startswith(("00", "30"))
    ]


def sh_blocks(day: date) -> list[dict]:
    iso = day.isoformat()
    with httpx.Client(timeout=5, headers={"Referer": SH_URL}) as client:
        def page(index):
            response = client.get("https://query.sse.com.cn/commonQuery.do", params={
                "sqlId": "COMMON_SSE_XXPL_JYXXPL_DZJYXX_L_1", "stockId": "", "startDate": iso,
                "endDate": iso, "isPagination": "true", "pageHelp.pageSize": 25, "pageHelp.cacheSize": 1,
                "pageHelp.pageNo": index, "pageHelp.beginPage": index, "pageHelp.endPage": index,
            })
            response.raise_for_status()
            data = response.json()
            if data.get("actionErrors"):
                raise ValueError("上交所大宗返回业务错误")
            return data

        first = page(1)
        count = int(first["pageHelp"]["total"])
        total_pages = int(first["pageHelp"]["pageCount"])
        rows = list(first["result"])
        if not 0 <= total_pages <= 30:
            raise ValueError("上交所成交申报分页异常")
        for index in range(2, total_pages + 1):
            block = page(index)
            if int(block["pageHelp"]["pageNo"]) != index or int(block["pageHelp"]["total"]) != count:
                raise ValueError("上交所成交申报分页变动")
            rows.extend(block["result"])
    if len(rows) != count or any(row["tradedate"] != iso for row in rows):
        raise ValueError("上交所成交申报日期或长度不符")
    if len({row["NUM"] for row in rows}) != len(rows):
        raise ValueError("上交所成交申报重复序号")
    return [
        {
            "symbol": f"{row['stockid']}.SH", "stock": row["abbrname"], "date": iso, "kind": "block_sh",
            "source": "上交所", "source_url": SH_URL, "amount": _number(row["tradeamount"]) * 10_000,
            "quantity": _number(row["tradeqty"]) * 10_000, "price": _number(row["tradeprice"]),
            "buyer": row["branchbuy"], "seller": row["branchsell"], "method": "成交申报大宗",
        }
        for row in rows if row["stockid"].startswith("6")
    ]
