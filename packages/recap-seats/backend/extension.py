"""在现有 PullScheduler 中采集并保存全市场公开数据。"""
from __future__ import annotations

import logging
import re

from app.extensions import (
    BACKEND_EXTENSION_API_VERSION,
    ExtCollector,
    ExtCollectorContext,
    ExtCollectorResult,
)
from app.market_time import cn_today
from app.services.dragon_tiger import _local_trading_days, get_dragon_tiger
from app.services.ext_data import ExtConfig, ExtConfigStore, ExtField, PullConfig, rows_to_parquet
from app.services.recap_seats import CONFIG_ID, partition_path

from . import capital, web
from .shenzhen import UnpublishedError, fetch_seats

EXTENSION_ID = "tsp.recap-seats"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION
logger = logging.getLogger(__name__)
_FUYAO_DOCS = "https://fuyao.aicubes.cn/docs"
_SEAT_SUFFIXES = re.compile(r"股份有限公司|有限责任公司|证券营业部|分公司")
# 只收录公开来源明确对应完整营业部名或当前更名的标签，避免以个人身份归因。
_ALIASES = {
    "国泰海通证券股份有限公司上海长宁区江苏路证券营业部": (
        "章盟主", "大波浪数据", "https://www.yyqyx.com/hot-money/zhangmengzhu"
    ),
}
_FIELDS = (
    ("row_id", "string", "记录编号"),
    ("date", "string", "披露日"),
    ("stock", "string", "证券名称"),
    ("scope", "string", "榜单期间"),
    ("start_date", "string", "期间起日"),
    ("kind", "string", "记录类型"),
    ("seat", "string", "席位原名"),
    ("alias", "string", "公开标签"),
    ("alias_source", "string", "标签来源"),
    ("alias_url", "string", "标签来源地址"),
    ("source", "string", "明细来源"),
    ("source_url", "string", "明细来源地址"),
    ("reason", "string", "上榜原因"),
    ("buy", "float", "披露买额（元）"),
    ("sell", "float", "披露卖额（元）"),
    ("net", "float", "披露净额（元）"),
)


def _scope(row: dict) -> str:
    days = row.get("range_days")
    if days == 1:
        return "single"
    return "multi" if isinstance(days, int) and days > 1 else "unknown"


def _collect_market(data_dir, day) -> list[dict]:
    details = fetch_seats(day)
    iso = day.isoformat()
    boards = get_dragon_tiger(data_dir, day)
    if boards.get("state") != "ok" or boards.get("trade_date") != iso:
        raise ValueError("扶摇当日龙虎榜取数失败或未就绪")
    if any(boards.get(k, {}).get("trade_date") != iso for k in ("all", "org", "hot_money")):
        raise ValueError("扶摇三榜日期不一致")
    stocks = boards["all"]["stock_items"]
    if not stocks or not details:
        raise ValueError("龙虎榜来源返回残缺数据")

    def fuyao_row(stock, kind, net=None, alias=None):
        return {
            "symbol": stock["thscode"], "stock": stock["name"], "scope": _scope(stock),
            "kind": kind, "net": net, "alias": alias, "source": "扶摇", "source_url": _FUYAO_DOCS,
        }

    rows = [fuyao_row(stock, "listed", stock.get("net_value")) for stock in stocks]
    rows.extend(fuyao_row(stock, "institution", stock.get("org_net_value"))
                for stock in boards["org"]["stock_items"])
    tags = {}
    for tag in boards["hot_money"]["hot_money_items"]:
        alias = tag.get("name")
        for stock in tag.get("rows") or ():
            net = stock.get("hot_money_item_net_value")
            if alias and net is not None:
                row = fuyao_row(stock, "tag", net, alias)
                tags[row["symbol"], row["scope"], alias, net] = row

    for detail in details:
        if detail["kind"] != "seat":
            continue
        matched = [
            key for key in tags
            if key[:2] == (detail["symbol"], detail["scope"]) and abs(key[3] - detail["net"]) <= 1
        ]
        if detail["seat"] != "机构专用" and "股通专用" not in detail["seat"] and len(matched) == 1:
            key, = matched
            candidates = [row for row in details if row["kind"] == "seat"
                          and (row["symbol"], row["scope"]) == key[:2]
                          and abs(key[3] - row["net"]) <= 1]
            if len(candidates) == 1:
                detail.update(alias=key[2], alias_source="扶摇同股同期间净额匹配", alias_url=_FUYAO_DOCS)
                tags.pop(key)
        alias = _ALIASES.get(detail["seat"])
        if alias and not detail.get("alias"):
            detail.update(zip(("alias", "alias_source", "alias_url"), alias, strict=True))
    public = []
    symbols = {row["symbol"].split(".")[0]: row["symbol"] for row in rows + details}
    try:
        for row in web.daily(day):
            if symbol := symbols.get(row["code"]):
                public.append({
                    **row, "symbol": symbol, "scope": "unknown", "kind": "web",
                    "alias_source": row["source"], "alias_url": row["source_url"],
                })
    except Exception as error:  # noqa: BLE001 — secondary page coverage is optional
        logger.info("游资席位网页补充不可用 %s (%s)", iso, type(error).__name__)
    web_labels = {}
    for row in public:
        if row["net"] is not None and row["alias"] != row["seat"] and "待核实" not in row["alias"]:
            key = row["symbol"], _SEAT_SUFFIXES.sub("", row["seat"])
            web_labels.setdefault(key, []).append(row)
    for row in details:
        if row.get("alias") or row["kind"] != "seat":
            continue
        key = row["symbol"], _SEAT_SUFFIXES.sub("", row["seat"])
        labels = [tag for tag in web_labels.get(key, ()) if abs(tag["net"] - row["net"]) <= 100]
        if len(labels) == 1:
            tag, = labels
            row.update(alias=tag["alias"], alias_source="牛牛股", alias_url=tag["source_url"])
    return [
        {**row, "date": iso, "row_id": f"{index:04}", **(
            {"alias_source": "扶摇公开标签", "alias_url": _FUYAO_DOCS} if row["kind"] == "tag" else {}
        )}
        for index, row in enumerate([*rows, *details, *tags.values(), *public])
    ]


class SeatCollector(ExtCollector):
    label = "游资席位追踪"
    description = "扶摇龙虎榜、游资标签和深交所公开买卖席位"
    default_fields = tuple({"name": name, "dtype": dtype, "label": label}
                           for name, dtype, label in _FIELDS)

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        day, data_dir = context.target_date, context.data_dir
        if day > cn_today():
            return ExtCollectorResult(skipped_reason="龙虎榜尚未发布")
        if not context.is_test and context.config_id == CONFIG_ID:
            try:
                capital.collect_scheduled(data_dir, day)
            except Exception as error:  # noqa: BLE001 — isolate capital storage from the leaderboard
                logger.warning("复盘资金与大宗采集失败 (%s)", type(error).__name__)
        config = ExtConfigStore(data_dir).get(context.config_id)
        if not context.is_test and day == cn_today() and config:
            # 单次至多补一个漏日，优先请求当日榜。
            previous = [d for d in _local_trading_days(data_dir) if d < day][-10:]
            missing = [d for d in previous if not partition_path(data_dir, d).is_file()]
        else:
            missing = []
        current = partition_path(data_dir, day)
        skipped = "已保存该交易日，跳过重复采集" if current.is_file() else None
        rows = []
        if not skipped:
            try:
                rows = _collect_market(data_dir, day)
            except UnpublishedError:
                skipped = "龙虎榜尚未发布"
        if missing and (skipped or rows):
            gap = missing[-1]
            try:
                recovered = _collect_market(data_dir, gap)
                rows_to_parquet(recovered, config, data_dir, snapshot_date=gap, keep_strategy_cache=True)
                logger.info("游资席位追踪补齐披露日 %s", gap)
            except Exception as error:  # noqa: BLE001 — historical recovery cannot replace the current result
                logger.warning("游资席位追踪补采失败 %s (%s)", gap, type(error).__name__)
        return ExtCollectorResult(rows=tuple(rows), allow_empty=False, skipped_reason=skipped)


def setup(registrar) -> None:
    registrar.register_ext_collector(EXTENSION_ID, SeatCollector())


def startup(context) -> None:
    store = ExtConfigStore(context.data_dir)
    capital.configure(context.data_dir)
    if store.get(CONFIG_ID) is None:
        store.upsert(ExtConfig(
            CONFIG_ID, "游资席位追踪", "timeseries",
            [ExtField(name, dtype, label) for name, dtype, label in _FIELDS],
            description="扶摇市场榜和深交所披露。上海、北京营业部明细未接入。",
            pull=PullConfig(
                collector=EXTENSION_ID, enabled=True, schedule_minutes=25, schedule_trading_only=True,
                time_window_start="15:28", time_window_end="21:30", time_field="row_id", timeout_seconds=120,
            ),
        ), keep_strategy_cache=True)
