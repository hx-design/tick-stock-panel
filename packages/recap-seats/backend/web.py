"""Public dated tables and optional profile queries. No account or stock filters go out."""
from __future__ import annotations

import re
from datetime import date
from decimal import Decimal
from html.parser import HTMLParser

import httpx

_DAILY = "https://niuniugu.cn/seo/seats/"
_FLOW = {"章盟主": "https://www.yyqyx.com/hot-money/zhangmengzhu"}
_PROFILE = "https://guchacha.com/seats"
_MONEY = re.compile(r"([+-]?[0-9.,]+)\s*(亿元?|万元?|元)")
_SYMBOL = re.compile(r"\b\d{6}\.[A-Z]{2}\b")
_WINDOW = re.compile(r"(\d{4}-\d{2}-\d{2})\s*~\s*(\d{4}-\d{2}-\d{2})")


class Tables(HTMLParser):
    def __init__(self, html: str) -> None:
        super().__init__()
        self.title = ""
        self.heading = ""
        self.tables = []
        self.text = []
        self._capture = ""
        self._parts = []
        self._row = []
        self._table = None
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        if tag in {"h1", "h2", "h3", "th", "td"}:
            self._capture, self._parts = tag, []
        elif tag == "table":
            self._table = []
        elif tag == "tr":
            self._row = []

    def handle_data(self, data):
        if self._capture:
            self._parts.append(data)
        self.text.append(data)

    def handle_endtag(self, tag):
        if tag == self._capture:
            value = " ".join("".join(self._parts).split())
            if tag == "h1":
                self.title = value
            elif tag in {"h2", "h3"}:
                self.heading = value
            else:
                self._row.append(value)
            self._capture = ""
        elif tag == "tr" and self._table is not None and self._row:
            self._table.append(self._row)
        elif tag == "table" and self._table is not None:
            self.tables.append((self.heading, self._table))
            self._table = None


def _get(url: str) -> str:
    response = httpx.get(url, timeout=6, follow_redirects=False)
    response.raise_for_status()
    return response.text


def _amount(raw: str) -> float | None:
    if raw in {"—", "--"}:
        return None
    if not (match := _MONEY.fullmatch(raw)):
        raise ValueError("公开页面金额格式变化")
    multiplier = {"亿": 100_000_000, "万": 10_000, "元": 1}[match[2][0]]
    return float(Decimal(match[1].replace(",", "")) * multiplier)


def parse_daily(html: str, day: date) -> list[dict]:
    page = Tables(html)
    iso = day.isoformat()
    if page.title != f"{iso} 游资席位榜":
        raise ValueError("牛牛股页面日期不匹配")
    result = []
    for heading, table in page.tables:
        if not table or table[0] != ["股票", "代码", "涨跌幅", "买入额", "卖出额", "净额"]:
            continue
        alias, sep, seat = heading.partition("（")
        if not sep or not seat.endswith("）"):
            raise ValueError("牛牛股席位名称结构变化")
        for stock, code, _change, buy, sell, net in table[1:]:
            if not re.fullmatch(r"\d{6}", code):
                raise ValueError("牛牛股股票代码缺失")
            result.append({
                "date": iso, "code": code, "stock": stock, "alias": alias, "seat": seat[:-1],
                "buy": _amount(buy), "sell": _amount(sell), "net": _amount(net),
                "source": "牛牛股", "source_url": _DAILY + iso,
            })
    if not result:
        raise ValueError("牛牛股当日操作明细未返回")
    return result


def daily(day: date) -> list[dict]:
    return parse_daily(_get(_DAILY + day.isoformat()), day)


def flow(alias: str) -> list[dict]:
    url = _FLOW.get(alias)
    if url is None:
        raise ValueError("该游资暂无已核实的公开流水地址")
    page = Tables(_get(url))
    for heading, table in page.tables:
        if not heading.startswith("最近") or not table or table[0][:2] != ["交易日", "股票"]:
            continue
        rows = []
        for day, stock, buy, sell, net, _note in table[1:]:
            if not (match := _SYMBOL.search(stock)):
                raise ValueError("大波浪流水股票代码缺失")
            rows.append({
                "date": date.fromisoformat(day).isoformat(), "symbol": match[0],
                "stock": stock[:match.start()].strip(), "alias": alias,
                "buy": _amount(buy), "sell": _amount(sell), "net": _amount(net),
                "source": "大波浪数据", "source_url": url,
                "scope": "网页归集，期间未标",
            })
        return rows
    raise ValueError("大波浪公开流水表未返回")


def profile(seat: str) -> list[dict]:
    page = Tables(_get(_PROFILE))
    window = _WINDOW.search(" ".join(page.text))
    if not window:
        raise ValueError("股叉叉游资画像缺少统计区间")
    for _, table in page.tables:
        if not table or table[0][1:4] != ["营业部", "上榜次数", "股票数"]:
            continue
        return [
            {"seat": row[1], "listed_count": int(row[2].replace(",", "")),
             "stock_count": int(row[3].replace(",", "")),
             "close_return_and_win_rate": dict(zip(table[0][5:11], row[5:11], strict=True)),
             "start_date": window[1], "end_date": window[2], "source": "股叉叉", "source_url": _PROFILE}
            for row in table[1:] if seat in row[1]
        ]
    raise ValueError("股叉叉游资画像表未返回")
