"""在现有 PullScheduler 中采集并保存全市场公开数据。"""
from __future__ import annotations

import logging
import re

import polars as pl
from app.extensions import (
    BACKEND_EXTENSION_API_VERSION,
    ExtCollector,
    ExtCollectorContext,
    ExtCollectorResult,
)
from app.market_time import cn_now, cn_today
from app.services.dragon_tiger import _local_trading_days, get_dragon_tiger
from app.services.ext_data import (
    ExtConfig,
    ExtConfigStore,
    ExtField,
    PullConfig,
    rows_to_parquet,
)
from app.services.recap_seats import CONFIG_ID, partition_path

from . import capital, shanghai, web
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


def _web_rows(day, known):
    symbols = {row["symbol"].split(".")[0]: row["symbol"] for row in known if row["kind"] != "coverage"}
    return [{**row, "symbol": symbols[row["code"]], "scope": "unknown", "kind": "web",
             "alias_source": row["source"], "alias_url": row["source_url"]}
            for row in web.daily(day) if row["code"] in symbols]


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
    try:
        public = _web_rows(day, rows + details)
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


def _saved(root, day):
    path = partition_path(root, day)
    if not path.is_file():
        return []
    return pl.read_parquet(path, glob=False).filter(pl.col("date") == day.isoformat()).to_dicts()


def _coverage(rows):
    stages = {r["source"] for r in rows if r["kind"] == "coverage"}
    if {"扶摇", "深交所"} <= {r.get("source") for r in rows}:
        stages.add("base")
    if any(r["kind"] == "web" for r in rows):
        stages.add("web")
    return stages


def _collect_missing(root, day, saved):
    stages = _coverage(saved)
    new, errors = [], []
    failure = None
    for stage in ("base", *shanghai.BOARDS, "web"):
        if stage in stages or (stage == "web" and any(r["kind"] == "web" for r in new)):
            continue
        try:
            if stage == "base":
                rows = _collect_market(root, day)
            elif stage == "web":
                if not saved or not any(r["kind"] != "coverage" for r in saved):
                    continue
                rows = [{**row, "date": day.isoformat(), "row_id": f"web:{index:04}"}
                        for index, row in enumerate(_web_rows(day, saved + new))]
            else:
                rows = shanghai.fetch(day, stage)
            if rows:
                new.extend(rows)
                if stage != "web":
                    new.append({"symbol": "000001.SH", "kind": "coverage", "date": day.isoformat(),
                                "source": stage, "row_id": f"coverage:{stage}"})
        except UnpublishedError:
            errors.append(f"{stage} 待披露")
        except Exception as error:  # noqa: BLE001 — an unavailable source leaves completed sources intact
            errors.append(f"{stage} {type(error).__name__}")
            if stage == "base":
                failure = error
    keys = {(r["symbol"], r["row_id"]) for r in saved}
    return [r for r in new if (r["symbol"], r["row_id"]) not in keys], errors, failure


class SeatCollector(ExtCollector):
    label = "游资席位追踪"
    description = "扶摇龙虎榜、游资标签和沪深交易所公开买卖席位"
    default_fields = tuple({"name": name, "dtype": dtype, "label": label}
                           for name, dtype, label in _FIELDS)

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        day, data_dir = context.target_date, context.data_dir
        if day > cn_today():
            return ExtCollectorResult(skipped_reason="龙虎榜尚未发布")
        saved = _saved(data_dir, day) if not context.is_test else []
        rows, errors, failure = _collect_missing(data_dir, day, saved)
        previous = [d for d in _local_trading_days(data_dir) if d < day][-10:] if day == cn_today() else []
        if not context.is_test and context.config_id == CONFIG_ID:
            try:
                capital.collect_scheduled(data_dir, day, disclosed={
                    row["symbol"] for row in saved + rows if row["kind"] in {"listed", "seat"}
                }, repeated={
                    row["symbol"] for row in (_saved(data_dir, previous[-1]) if previous else ())
                    if row["kind"] in {"listed", "seat"}
                })
            except Exception as error:  # noqa: BLE001 — isolate capital storage from the leaderboard
                logger.warning("复盘资金与大宗采集失败 (%s)", type(error).__name__)
        config = ExtConfigStore(data_dir).get(context.config_id)
        if not context.is_test and day == cn_today() and config:
            incomplete = [(d, _saved(data_dir, d)) for d in reversed(previous)]
            incomplete = [(d, rr) for d, rr in incomplete if not {"base", *shanghai.BOARDS} <= _coverage(rr)]
            if incomplete:
                # Rotate unresolved days so an unavailable board cannot block older disclosures.
                now = cn_now()
                gap, prior = incomplete[(now.hour * 60 + now.minute) // 25 % len(incomplete)]
                try:
                    recovered, gaps, _ = _collect_missing(data_dir, gap, prior)
                    if recovered:
                        rows_to_parquet(recovered, config, data_dir, snapshot_date=gap, keep_strategy_cache=True)
                    if recovered or gaps:
                        logger.info("游资席位历史补采 %s 新增%s %s", gap, len(recovered), "、".join(gaps))
                except Exception as error:  # noqa: BLE001 — persist today's rows even if prior storage fails
                    logger.warning("游资席位历史补采失败 %s (%s)", gap, type(error).__name__)
        if not rows:
            if not saved and failure:
                raise failure
            message = "、".join(errors) or ("已保存该交易日，跳过重复采集" if saved else "龙虎榜尚未发布")
            return ExtCollectorResult(skipped_reason=message)
        return ExtCollectorResult(rows=tuple(rows), partial_errors=tuple(errors), replace_partition=False)


def setup(registrar) -> None:
    registrar.register_ext_collector(EXTENSION_ID, SeatCollector())


def startup(context) -> None:
    store = ExtConfigStore(context.data_dir)
    capital.configure(context.data_dir)
    config = store.get(CONFIG_ID)
    description = "扶摇市场榜及沪深交易所披露。北京只提供扶摇公开汇总。"
    if config is None:
        store.upsert(ExtConfig(
            CONFIG_ID, "游资席位追踪", "timeseries",
            [ExtField(name, dtype, label) for name, dtype, label in _FIELDS],
            description=description,
            pull=PullConfig(
                collector=EXTENSION_ID, enabled=True, schedule_minutes=25, schedule_trading_only=True,
                time_window_start="15:28", time_window_end="21:30", time_field="row_id", timeout_seconds=120,
            ),
        ), keep_strategy_cache=True)
    elif config.description == "扶摇市场榜和深交所披露。上海、北京营业部明细未接入。":
        config.description = description
        store.upsert(config, keep_strategy_cache=True)
