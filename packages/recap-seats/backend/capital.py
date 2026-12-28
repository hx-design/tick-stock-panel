"""Store capital snapshots with the existing seat collector's schedule."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from datetime import date, time
from pathlib import Path

import httpx
from app.market_time import cn_now, cn_today
from app.services.dragon_tiger import _local_trading_days
from app.services.ext_data import (
    ExtConfig,
    ExtConfigStore,
    ExtField,
    PullConfig,
    rows_to_parquet,
)
from app.services.recap_capital import CAPITAL_ID, activity, read_day

from . import capital_sources as sources
from .shenzhen import UnpublishedError

logger = logging.getLogger(__name__)
_FIELDS = (
    ("row_id", "string", "记录号"), ("date", "string", "数据日"), ("stock", "string", "证券名称"),
    ("kind", "string", "记录类型"), ("source", "string", "来源"), ("source_url", "string", "来源地址"),
    ("rank", "int", "来源榜名次"), ("net", "float", "大单及超大单净额（元）"),
    ("large_net", "float", "大单净额（元）"), ("super_large_net", "float", "超大单净额（元）"),
    ("amount", "float", "成交额（元）"), ("change", "float", "涨跌幅（小数）"),
    ("turnover", "float", "换手率（小数）"), ("close", "float", "收盘价（元）"),
    ("buyer", "string", "买方营业部"), ("seller", "string", "卖方营业部"),
    ("method", "string", "大宗成交类型"), ("quantity", "float", "大宗股数"),
    ("price", "float", "大宗成交价（元）"),
    ("source_date", "string", "源快照日期"), ("observed_at", "string", "核验可见时间（北京时间）"),
    ("precision", "string", "源精度与口径"), ("industry", "string", "同期行业参考"),
    ("sample_count", "int", "同期有效成员数"),
)
_STAGES = ("rank", "block_sz", "block_sh")


def configure(data_dir) -> ExtConfig:
    store = ExtConfigStore(data_dir)
    config = store.get(CAPITAL_ID)
    if config is None:
        config = ExtConfig(
            CAPITAL_ID, "复盘资金与大宗", "timeseries",
            [ExtField(name, dtype, label) for name, dtype, label in _FIELDS],
            description="公开市场资金截面、分档补充和沪深大宗。由游资席位追踪同次采集。",
            pull=PullConfig(time_field="row_id", enabled=False),
        )
        store.upsert(config, keep_strategy_cache=True)
    else:
        existing = {field.name for field in config.fields}
        missing = [ExtField(name, dtype, label) for name, dtype, label in _FIELDS if name not in existing]
        if missing:
            config.fields.extend(missing)
            store.upsert(config, keep_strategy_cache=True)
    return config


def _completed(rows: list[dict]) -> set[str]:
    return {row["kind"].removeprefix("coverage_") for row in rows if row["kind"].startswith("coverage_")}


def sync_day(root, day: date, config: ExtConfig) -> dict:
    """Each source publishes its own complete batch. A failure leaves existing rows intact."""
    if day > cn_today():
        return {}
    saved = read_day(root, day)
    complete = _completed(saved)
    report = {}
    iso = day.isoformat()
    for kind, fetch in zip(_STAGES, (sources.market_ranks, sources.sz_blocks, sources.sh_blocks), strict=True):
        if kind in complete:
            continue
        opening = time(15, 30) if kind == "rank" else time(17, 15)
        if day == cn_today() and cn_now().time() < opening:
            continue
        try:
            batch = fetch(day)
            if not batch and (kind == "rank" or day == cn_today()):
                report[kind] = "待披露"
                continue
            rows = [{**row, "row_id": f"{kind}:{i:04d}"} for i, row in enumerate(batch)]
            rows.append({"symbol": "000001.SH", "date": iso, "kind": f"coverage_{kind}", "row_id": f"coverage:{kind}"})
            rows_to_parquet(rows, config, root, snapshot_date=day, keep_strategy_cache=True)
            saved.extend(rows)
            report[kind] = len(batch)
        except UnpublishedError:
            report[kind] = "待披露"
        except httpx.HTTPStatusError as error:
            logger.warning("复盘资金与大宗 %s %s (HTTP %s)", day, kind, error.response.status_code)
            report[kind] = "取数失败"
        except Exception as error:  # noqa: BLE001 — isolate optional sources within the scheduled review
            logger.warning("复盘资金与大宗 %s %s (%s)", day, kind, type(error).__name__)
            report[kind] = "取数失败"
    return report


def _live_positions(root) -> frozenset[str]:
    """TSP live 账本持仓票（snapshot.json positions）。

    读取失败或快照缺失按无持仓处理，不阻塞采集；持仓票不在公开活跃榜时
    也必须有当日 flow 行，复盘持仓分档才不缺数。
    """
    from app.strategy import live_ledger

    path = Path(root) / "paper" / "accounts" / live_ledger.LIVE_ACCOUNT_ID / "snapshot.json"
    try:
        snapshot = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return frozenset()
    positions = snapshot.get("positions") or {}
    return frozenset(
        symbol for symbol, position in positions.items()
        if isinstance(position, dict) and float(position.get("qty") or 0) > 0
    )


def _supplement_public_flow(root, day: date, config: ExtConfig, dates: list[date],
                            disclosed, repeated, *, limit: int = 8) -> None:
    if cn_now().time() < time(15, 30):
        return
    sessions = {d.isoformat(): d for d in dates[-3:]}
    books = {d: read_day(root, d) for d in sessions.values()}
    ranks = [r["symbol"] for rows in reversed(books.values()) for r in rows if r["kind"] == "rank"]
    active = activity(root, day)
    seat_activity = activity(root, day, symbols=disclosed)
    public_seats = [*seat_activity, *sorted(disclosed.difference(seat_activity))]
    held = _live_positions(root)
    cohort = dict.fromkeys([*(code for code in public_seats if code in repeated), *public_seats,
                            *sorted(held), *ranks, *active])
    saved = {d: {r["symbol"] for r in rows if r["kind"] == "flow"} for d, rows in books.items()}
    recent = saved[day]
    pending = [symbol for symbol in cohort if any(symbol not in codes for codes in saved.values())]
    if not pending:
        return
    # 持仓票排进请求预算最前，不与公开样本轮换竞争；其余优先当日公开披露。
    priority = [symbol for symbol in pending if symbol in held]
    priority += [symbol for symbol in pending
                 if symbol in public_seats and symbol not in recent and symbol not in held][:limit // 2]
    remaining = [symbol for symbol in pending if symbol not in priority]
    if remaining:
        offset = (cn_now().hour * 60 + cn_now().minute) // 25 % len(remaining)
        remaining = remaining[offset:] + remaining[:offset]
    batches = defaultdict(list)
    for symbol in (priority + remaining)[:limit]:
        try:
            for r in sources.stock_flows(symbol):
                if r["date"] in sessions:
                    observed = cn_now().isoformat(timespec="seconds")
                    batches[sessions[r["date"]]].append({**r, "row_id": f"flow:{symbol}", "observed_at": observed})
        except Exception as error:  # noqa: BLE001 — one stock page may be unavailable
            logger.info("公开活跃样本资金分档补充失败 %s (%s)", day, type(error).__name__)
    for d, batch in batches.items():
        old = {r["symbol"] for r in read_day(root, d) if r["kind"] == "flow"}
        new = [r for r in batch if r["symbol"] not in old]
        if new:
            rows_to_parquet(new, config, root, snapshot_date=d, keep_strategy_cache=True)


def collect_scheduled(root, day: date, *, disclosed=frozenset(), repeated=frozenset()) -> None:
    if day != cn_today():
        return
    config = ExtConfigStore(root).get(CAPITAL_ID)
    if not config:
        return
    days = sorted({day, *(d for d in _local_trading_days(root) if d <= day)})[-10:]
    result = sync_day(root, day, config)
    for previous in reversed(days[:-1]):
        if _completed(read_day(root, previous)) != set(_STAGES):
            recovered = sync_day(root, previous, config)
            if recovered:
                logger.info("复盘资金与大宗补采 %s %s", previous, recovered)
            break
    _supplement_public_flow(root, day, config, days, disclosed, repeated)
    if result:
        logger.info("复盘资金与大宗 %s %s", day, result)
