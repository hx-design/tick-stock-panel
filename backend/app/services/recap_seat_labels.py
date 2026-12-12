"""Read-time labels for public seats. Keep disclosure identity and amounts intact."""

from __future__ import annotations

import re

_NIUNIU = "https://niuniugu.cn/seo/seats/dept/"
_KAIYUAN = "开源证券股份有限公司西安西大街证券营业部"
_LABELS = {
    "国泰海通证券股份有限公司上海长宁区江苏路证券营业部": (
        "章盟主", "大波浪数据", "https://www.yyqyx.com/hot-money/zhangmengzhu",
    ),
    "国盛证券股份有限公司宁波桑田路证券营业部": (
        "宁波桑田路", "牛牛股", _NIUNIU + "10456710",
    ),
    _KAIYUAN: (
        "开源量化（西安系）", "牛牛股", _NIUNIU + "10046745",
    ),
    "中信证券股份有限公司深圳分公司": (
        "欢乐海岸", "同花顺", "https://stock.10jqka.com.cn/20240614/c658836116.shtml",
    ),
}
# 深交所该行原文末尾缺一字，保留原文。完整名和该行分别精确匹配。
_CHENGDU = {
    "国泰海通证券股份有限公司成都天府大道证券营业",
    "国泰海通证券股份有限公司成都天府大道证券营业部",
}
CONNECT_SEATS = {"沪股通专用", "深股通专用"}
_RETAIL_SEATS = {
    "东方财富证券股份有限公司" + name + "证券营业部"
    for name in ("拉萨金融城南环路", "拉萨东环路第二", "拉萨团结路第一", "山南香曲东路", "昌都两江大道")
}
_COMPANY = re.compile("股份有限公司|有限责任公司")
_BRANCH_SUFFIX = re.compile(r"(?:证券营业部?|营业部)$")


def seat_label(row: dict) -> dict:
    name = row.get("seat") or ""
    short = _BRANCH_SUFFIX.sub("", _COMPANY.sub("", name)) or name
    alias = row.get("alias") or ""
    source = row.get("alias_source")
    if not source and (not name or row.get("kind") == "web"):
        source = row.get("source")
    url = row.get("alias_url") or (row.get("source_url") if source == row.get("source") else None)
    if not source or not alias or any(marker in alias for marker in ("待核实", "待考证")) or alias == name:
        alias, source, url = None, None, None

    kind, alternative, alternative_url = None, None, None
    if name in CONNECT_SEATS or name == "机构专用":
        kind = "互联互通通道" if name in CONNECT_SEATS else "机构专用席位"
        alias, source, url = None, None, None
    elif name in _CHENGDU:
        if alias == "成都系":
            alternative, alternative_url = "成都帮", _NIUNIU + "10026897"
        else:
            alias, source, url = "成都帮", "牛牛股", _NIUNIU + "10026897"
    elif name in _LABELS and (not alias or name == _KAIYUAN):
        alias, source, url = _LABELS[name]
    if alias in {"开源量化（西安系）", "开源量化(西安系)"}:
        kind = "平台量化标签"
    if name in _RETAIL_SEATS:
        kind = "散户通道（牛牛股归类）"

    display = f"{alias}（{short}）" if alias and short and alias != short else alias or short
    if kind:
        display += f"〔{kind}〕"
    return {
        "seat_display": display, "seat_short": short or None, "seat_nickname": alias,
        "seat_nickname_source": source, "seat_nickname_url": url,
        "seat_nickname_alternative": alternative, "seat_nickname_alternative_url": alternative_url,
        "seat_category": kind,
    }


def seat_caption(row: dict) -> str:
    label = seat_label(row)
    source = label["seat_nickname_source"] or row.get("source")
    alt = label["seat_nickname_alternative"]
    original = row.get("seat") if row.get("kind") == "seat" else None
    details = [source] if source else []
    if alt:
        details.append(f"牛牛股称{alt}")
    if original and original != label["seat_short"]:
        details.append(f"原名 {original}")
    return label["seat_display"] + (f"〔{'；'.join(details)}〕" if details else "")


def needs_label_display(row: dict) -> bool:
    return row.get("seat") in _LABELS or row.get("seat") in _CHENGDU
