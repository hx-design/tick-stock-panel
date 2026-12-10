"""9:15-9:25 竞价轨迹采集扩展 (识别集合竞价走势真假的原始轨迹留存)。

三张表互补 (fuyao 双表 2026-12-09 owner 拍板并行; eltdx 过程表 2026-12-10 owner 批准投产):

- ``ext_auction_track``: 全市场快照轨迹 — ``get_realtime_stocks()`` 每 30 秒
  一轮, 每轮每票一行**追加**落盘 (``time_field`` 日内多盘语义, 按
  [symbol, time] 去重), 覆盖任何后续进入双池的命中票。
- ``ext_auction_track_pool``: 候选池竞价原生轨迹 — fuyao 专用竞价接口
  ``/api/a-share/auction/snapshot`` (stage=live) 轮询「上一交易日双池成员
  (tsp-autosync state.json 15:25 快照 ∪ 策略缓存重算结果) ∪ 自选 ∪
  collector_params 附加名单」, 字段竞价原生 (含未匹配量
  ``auction_unmatched``, 诱多/诱空判定的盘口维度), thscodes ≤100/请求分批
  不截断。9:27 分析端先读本表, 缺票回退全市场表。
- ``ext_auction_process``: 竞价过程全量 — 交易日 09:26 一次性经本机
  eltdx-gateway (通达信 0x056A) 拉同款候选名单每票完整 09:15-09:25 秒级
  过程 (指示价/虚拟匹配量/未匹配量及方向) + 09:25 正式撮合行, 逐笔落盘。
  fuyao 末笔 39.8% 与开盘偏差>0.5% (审计 2026-12-10), 本表为权威过程源;
  fuyao 双表保留对照。

公共纪律:
- 9:15-9:20 可撤单段照存: 撤单造成的假拉升/假下杀本身就是分析素材,
  是否「真强/诱多」由分析端按 time 切段判断, 采集端不做取舍。
- 仅写目标交易日且处于竞价窗口 [09:15:00, 09:25:30) 的快照。
  无有效时间戳的行或批次视为缺数据。
- 口径注意: 全市场表 ``change_pct`` 为小数制 (仓库通用口径); 池表
  ``auction_pct`` 等为接口原生百分数制 (0.53 = +0.53%), 两表不混用。
"""
from __future__ import annotations

import contextlib
import json
import logging
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, time as dt_time, timedelta
from pathlib import Path
from typing import Any, ClassVar

from app.custom.auction_scan import _is_a_share_stock_symbol, _to_finite_float
from app.extensions import (
    BACKEND_EXTENSION_API_VERSION,
    BackendExtensionRegistrar,
    ExtCollector,
    ExtCollectorContext,
    ExtCollectorResult,
    ExtensionContext,
)
from app.extensions.market_access import CoreMarketAccess
from app.market_time import CN_TZ, cn_now
from app.services import strategy_cache, watchlist
from app.services.ext_data import ExtConfig, ExtConfigStore, ExtField, PullConfig
from app.services.trading_day import announced_weekday_closures

logger = logging.getLogger(__name__)

EXTENSION_ID = "auction_track"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION

COLLECTOR_ID = "auction_track.track_915"
EXT_CONFIG_ID = "ext_auction_track"

# 轨迹窗口: 09:15:00 起采, 末轮约 09:24:5x (调度窗口 09:15-09:25 开区间尾)。
# 上界放宽到 09:25:30 容忍服务端时间戳滞后, 与 auction_scan 下界衔接。
TRACK_WINDOW_START = dt_time(9, 15, 0)
TRACK_MATCH_END = dt_time(9, 25)
TRACK_WINDOW_END = dt_time(9, 25, 30)

TIME_FIELD = "time"  # 日内多盘时间列 (HH:MM:SS), 追加语义的 dedup 键

AUCTION_TRACK_FIELDS: tuple[dict[str, str], ...] = (
    {"name": "symbol", "dtype": "string", "label": "代码"},
    {"name": "time", "dtype": "string", "label": "快照时刻"},
    {"name": "price", "dtype": "float", "label": "匹配价"},
    {"name": "volume", "dtype": "float", "label": "匹配量(手)"},
    {"name": "change_pct", "dtype": "float", "label": "涨跌幅"},
    {"name": "collected_at", "dtype": "string", "label": "采集时间"},
)


def _snapshot_at_cn(ts_val: Any) -> datetime | None:
    """将供应商秒或毫秒时间戳转换为北京时间。"""
    num = _to_finite_float(ts_val)
    if num is None or num <= 0:
        return None
    sec = num / 1000.0 if num >= 1e11 else num
    try:
        return datetime.fromtimestamp(sec, tz=CN_TZ)
    except (OSError, OverflowError, ValueError):
        return None


def _timestamp_issue(at: datetime, target_date: date) -> str | None:
    if at.date() != target_date:
        return f"快照时间戳非当日 ({at.date()}，目标 {target_date})"
    if not TRACK_WINDOW_START <= at.time() < TRACK_WINDOW_END:
        return "快照时间戳不在竞价轨迹窗口(09:15~09:25:30)"
    return None


@dataclass(frozen=True)
class TrackStats:
    total_snapshots: int
    kept: int
    skipped_invalid: int
    timestamp_issues: tuple[str, ...]


def track_auction_snapshots(
    snapshots: list[dict[str, Any]],
    *,
    collected_at: str,
    target_date: date,
    excluded_symbols: set[str] | None = None,
) -> tuple[list[dict[str, Any]], TrackStats]:
    """纯函数：一轮全市场快照 → 轨迹行 (每票一行, 含可撤单段, 不筛选涨跌)。

    - ``time``: 快照服务端时间戳的北京时刻；必须属于目标日期及竞价窗口。
    - ``price``: open>0 取 open (9:25 后终态), 否则 last_price (竞价进行段
      匹配价); 两者皆无效且 volume 也无效 → 跳过该行 (无信息量)。
    - 其余字段缺失存 None, 不用昨收/0 伪装。
    """
    excluded = excluded_symbols or set()
    deduped: dict[str, tuple[dict[str, Any], datetime]] = {}
    timestamp_issues: set[str] = set()
    skipped_invalid = 0

    for item in snapshots:
        if not isinstance(item, dict):
            skipped_invalid += 1
            continue
        symbol = str(item.get("symbol") or "").strip().upper()
        if not symbol or symbol in excluded or not _is_a_share_stock_symbol(symbol):
            continue
        snapshot_at = _snapshot_at_cn(item.get("timestamp"))
        if snapshot_at is None:
            skipped_invalid += 1
            continue
        if issue := _timestamp_issue(snapshot_at, target_date):
            timestamp_issues.add(issue)
            continue
        deduped[symbol] = (item, snapshot_at)

    rows: list[dict[str, Any]] = []
    for symbol, (snap, snapshot_at) in deduped.items():
        open_price = _to_finite_float(snap.get("open"))
        last_price = _to_finite_float(snap.get("last_price"))
        price = last_price
        if snapshot_at.time() >= TRACK_MATCH_END and open_price is not None and open_price > 0:
            price = open_price
        volume = _to_finite_float(snap.get("volume"))
        change_pct = _to_finite_float(snap.get("change_pct"))
        if price is None and volume is None:
            skipped_invalid += 1
            continue
        rows.append({
            "symbol": symbol,
            "time": snapshot_at.strftime("%H:%M:%S"),
            "price": price,
            "volume": volume,
            "change_pct": change_pct,
            "collected_at": collected_at,
        })

    rows.sort(key=lambda r: r["symbol"])
    return rows, TrackStats(
        total_snapshots=len(snapshots),
        kept=len(rows),
        skipped_invalid=skipped_invalid,
        timestamp_issues=tuple(sorted(timestamp_issues)),
    )


class AuctionTrackCollector(ExtCollector):
    """9:15-9:25 竞价轨迹采集器 (每轮追加, 不覆写当日分区)。"""

    label = "9:15-9:25 竞价轨迹"
    description = "竞价进行段每 30 秒采集全市场 A 股匹配价/量轨迹, 每轮每票一行追加落盘 (含 9:15-9:20 可撤单段)"
    default_mode = "timeseries"
    default_fields = AUCTION_TRACK_FIELDS
    params_schema: ClassVar[Mapping[str, Any]] = {}

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        market = context.market or CoreMarketAccess(context.data_dir, context.repository)
        snapshots, partial_errors = market.get_realtime_stocks()

        excluded = market.get_excluded_non_stock_symbols()
        now = cn_now()
        rows, stats = track_auction_snapshots(
            snapshots,
            collected_at=now.replace(microsecond=0).isoformat(),
            target_date=context.target_date,
            excluded_symbols=excluded,
        )
        if not rows:
            if stats.timestamp_issues and not partial_errors and not stats.skipped_invalid:
                return ExtCollectorResult(rows=(), skipped_reason="；".join(stats.timestamp_issues))
            raise RuntimeError(
                f"轨迹采集 0 行有效数据 (总快照 {stats.total_snapshots}), 拒绝写入空分区"
            )
        if stats.skipped_invalid:
            partial_errors = (*partial_errors, f"全市场快照 {stats.skipped_invalid} 行缺少有效数据或时间戳")
        return ExtCollectorResult(
            rows=tuple(rows),
            message=f"轨迹 {stats.kept} 只 (总快照 {stats.total_snapshots}) @ {now.strftime('%H:%M:%S')}",
            allow_empty=False,
            partial_errors=(*partial_errors, *stats.timestamp_issues),
            replace_partition=False,
        )


def build_default_auction_track_config() -> ExtConfig:
    """构造默认关闭的竞价轨迹扩展表配置 (time_field 开启日内追加语义)。"""
    return ExtConfig(
        id=EXT_CONFIG_ID,
        label="9:15-9:25 竞价轨迹",
        mode="timeseries",
        description=(
            "竞价进行段 09:15-09:25 每 30 秒采集全市场 A 股匹配价/匹配量轨迹, "
            "每轮每票一行追加落盘 (含 9:15-9:20 可撤单段, 真强/诱多由分析端按 "
            "time 切段判断); 不补录历史, 仅从启用后开始积累"
        ),
        fields=[
            ExtField(f["name"], f["dtype"], f["label"])
            for f in AUCTION_TRACK_FIELDS
        ],
        pull=PullConfig(
            url="",
            collector=COLLECTOR_ID,
            enabled=False,
            schedule_seconds=30,
            schedule_trading_only=True,
            time_window_start="09:15",
            time_window_end="09:25",
            time_field=TIME_FIELD,
            granularity="intraday",
            timeout_seconds=60,
        ),
    )


def ensure_auction_track_config(data_dir: Path) -> ExtConfig:
    """首次启动时写入默认关闭的扩展表配置；已存在时绝不覆盖用户配置。"""
    store = ExtConfigStore(data_dir)
    existing = store.get(EXT_CONFIG_ID)
    if existing is not None:
        return existing
    config = build_default_auction_track_config()
    try:
        store.create(config)
    except FileExistsError:
        return store.get(EXT_CONFIG_ID) or config
    return config


# ---------------------------------------------------------------------------
# 候选池竞价原生轨迹 (fuyao /api/a-share/auction/snapshot, stage=live)
# ---------------------------------------------------------------------------

POOL_COLLECTOR_ID = "auction_track.pool_915"
POOL_EXT_CONFIG_ID = "ext_auction_track_pool"
POOL_BATCH_SIZE = 100          # 接口 thscodes 单次上限
POOL_BATCH_INTERVAL_S = 0.15   # 批间隔, 与 fuyao client 页间隔同礼貌口径

POOL_FIELDS: tuple[dict[str, str], ...] = (
    {"name": "symbol", "dtype": "string", "label": "代码"},
    {"name": "name", "dtype": "string", "label": "名称"},
    {"name": "time", "dtype": "string", "label": "快照时刻"},
    {"name": "auction_price", "dtype": "float", "label": "竞价匹配价"},
    {"name": "auction_pct", "dtype": "float", "label": "竞价涨跌幅(%)"},
    {"name": "auction_volume", "dtype": "float", "label": "竞价匹配量(手)"},
    {"name": "auction_amount", "dtype": "float", "label": "竞价成交额"},
    {"name": "auction_unmatched", "dtype": "float", "label": "竞价未匹配量"},
    {"name": "auction_turnover_pct", "dtype": "float", "label": "竞价换手率(%)"},
    {"name": "auction_yesterday_ratio_pct", "dtype": "float", "label": "竞价昨比(%)"},
    {"name": "auction_volume_ratio", "dtype": "float", "label": "竞价量比"},
    {"name": "pre_close_price", "dtype": "float", "label": "昨收价"},
    {"name": "collected_at", "dtype": "string", "label": "采集时间"},
)

_POOL_FLOAT_FIELDS = (
    "auction_price", "auction_pct", "auction_volume", "auction_amount",
    "auction_unmatched", "auction_turnover_pct", "auction_yesterday_ratio_pct",
    "auction_volume_ratio", "pre_close_price",
)


POOL_STRATEGIES = ("broken_board_recovery", "strict_board_recovery")

# 9:27 门槛的名单真源: tsp-autosync state.json (15:25 快照上一交易日双池)。
# 策略缓存是盘后重算的另一份快照 — 策略定义或数据在 15:25 后变更即与门槛名单
# 漂移 (2026-12-10 实例: 昨主池 17 只仅 7 只被轮询, 5 只确认票全部漏采轨迹),
# 故池表必须并集覆盖两份名单, 缺一份只报错不回退成"覆盖完整"。
POOL_STATE_JSON = Path("/root/workspace/work/record/gupiao/tsp-autosync/state.json")


def _bare_code_to_symbol(code: str) -> str | None:
    """裸代码 → 带后缀符号 (代码段规则与 ``_is_a_share_stock_symbol`` 一致)。"""
    c = code.strip().upper()
    if "." in c:
        return c
    if len(c) == 6 and c.isdigit():
        if c.startswith(("60", "68")):
            return f"{c}.SH"
        if c.startswith(("00", "30")):
            return f"{c}.SZ"
        if c.startswith(("43", "83", "87", "92")):
            return f"{c}.BJ"
    return None


def _pool_state_symbols(
    path: Path, expected_day: date,
) -> tuple[set[str], tuple[str, ...]]:
    """读 tsp-autosync state.json 双池快照; 读不到/过期是独立错误态, 不伪装成功。"""
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return set(), (f"读不到双池快照 {path} ({exc.__class__.__name__})",)
    if not isinstance(state, dict):
        return set(), (f"双池快照 {path} 内容异常",)
    symbols: set[str] = set()
    errors: list[str] = []
    last_run = str(state.get("last_run") or "")
    if last_run[:10] != expected_day.isoformat():
        errors.append(f"双池快照 last_run={last_run[:10] or '缺失'} 非上一交易日 {expected_day}")
    for key in ("last_pool", "last_pool_cand"):
        codes = state.get(key)
        if not isinstance(codes, list) or not codes:
            errors.append(f"双池快照缺 {key}")
            continue
        for code in codes:
            sym = _bare_code_to_symbol(str(code))
            if sym and _is_a_share_stock_symbol(sym):
                symbols.add(sym)
    return symbols, tuple(errors)


def resolve_pool_symbols(
    data_dir: Path, params: Mapping[str, Any], target_date: date,
) -> tuple[list[str], tuple[str, ...]]:
    """上一交易日双池成员 (双池快照 ∪ 策略缓存) ∪ 自选 ∪ 附加名单，并报告缺失来源。"""
    previous_day = target_date - timedelta(days=1)
    closures = announced_weekday_closures()
    while previous_day.weekday() >= 5 or previous_day in closures:
        previous_day -= timedelta(days=1)
    as_of = previous_day.isoformat()

    symbols: set[str] = set()
    errors: list[str] = []
    state_path = POOL_STATE_JSON
    if isinstance(params.get("pool_state_json"), str) and params["pool_state_json"].strip():
        state_path = Path(params["pool_state_json"].strip())
    state_symbols, state_errors = _pool_state_symbols(state_path, previous_day)
    symbols |= state_symbols
    errors.extend(state_errors)

    cache = strategy_cache.read_cache(data_dir) or {}
    results = cache.get("results") or {}
    for strategy_id in POOL_STRATEGIES:
        result = results.get(strategy_id)
        if (
            not isinstance(result, dict)
            or result.get("as_of") != as_of
            or not isinstance(result.get("rows"), list)
        ):
            errors.append(f"缺少 {as_of} 策略结果 {strategy_id}")
            continue
        for row in result["rows"]:
            if isinstance(row, dict):
                symbols.add(str(row.get("symbol") or "").strip().upper())

    for entry in watchlist.list_symbols():
        symbols.add(str(entry.get("symbol") or "").strip().upper())

    extra = params.get("extra_symbols")
    if isinstance(extra, (list, tuple)):
        symbols.update(sym.strip().upper() for sym in extra if isinstance(sym, str))

    return sorted(s for s in symbols if _is_a_share_stock_symbol(s)), tuple(errors)


def build_pool_rows(
    items: list[dict[str, Any]],
    *,
    server_time: dt_time,
    collected_at: str,
) -> list[dict[str, Any]]:
    """纯函数：竞价接口 item 行 → 轨迹行 (保留全部竞价原生字段, 不做单位换算)。"""
    rows: list[dict[str, Any]] = []
    for item in items:
        symbol = str(item.get("thscode") or "").strip().upper()
        if not symbol or not _is_a_share_stock_symbol(symbol):
            continue
        row: dict[str, Any] = {
            "symbol": symbol,
            "name": str(item.get("name") or "").strip() or None,
            "time": server_time.strftime("%H:%M:%S"),
            "collected_at": collected_at,
        }
        for f in _POOL_FLOAT_FIELDS:
            row[f] = _to_finite_float(item.get(f))
        if all(row[f] is None for f in ("auction_price", "auction_volume", "auction_unmatched")):
            continue  # 无任何竞价信息量的行不落盘
        rows.append(row)
    rows.sort(key=lambda r: r["symbol"])
    return rows


class AuctionTrackPoolCollector(ExtCollector):
    """候选池竞价原生轨迹采集器 (fuyao 竞价接口 stage=live, 每轮追加)。"""

    label = "9:15-9:25 候选池竞价轨迹"
    description = (
        "竞价进行段每 30 秒经 fuyao 专用竞价接口 (stage=live) 轮询「上一交易日双池成员"
        "(tsp-autosync 双池快照 ∪ 策略缓存) ∪ 自选 ∪ collector_params.extra_symbols "
        "附加名单」的竞价原生字段轨迹(含未匹配量), 每轮每票一行追加落盘; "
        "thscodes ≤100/请求自动分批"
    )
    default_mode = "timeseries"
    default_fields = POOL_FIELDS
    params_schema: ClassVar[Mapping[str, Any]] = {}

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        from app.plugins.fuyao import client as fuyao_client
        from app.plugins.fuyao.client import FuyaoError
        from app.plugins.fuyao.provider import get_api_key

        api_key = get_api_key()
        if not api_key:
            raise RuntimeError("fuyao API Key 未配置 (secrets.json / FUYAO_API_KEY), 无法采集竞价轨迹")

        symbols, pool_errors = resolve_pool_symbols(context.data_dir, context.params, context.target_date)
        if not symbols:
            if pool_errors:
                raise RuntimeError("；".join(pool_errors))
            return ExtCollectorResult(rows=(), skipped_reason="双池、自选和附加名单均无 A 股正股")
        # 每轮落一行名单日志: 9:27 分析端据此知道本轮轨迹覆盖了谁
        logger.info(
            "ext_auction_track_pool 本轮轮询名单 %d 只: %s",
            len(symbols), ",".join(symbols),
        )

        rows: list[dict[str, Any]] = []
        partial_errors: list[str] = []
        skipped_batches: list[str] = []
        now = cn_now()
        collected_at = now.replace(microsecond=0).isoformat()
        with contextlib.closing(fuyao_client.FuyaoClient(api_key=api_key)) as client:
            for i in range(0, len(symbols), POOL_BATCH_SIZE):
                batch = symbols[i:i + POOL_BATCH_SIZE]
                if i:
                    time.sleep(POOL_BATCH_INTERVAL_S)
                try:
                    data = client.auction_snapshot(batch, stage="live") or {}
                except FuyaoError as e:
                    partial_errors.append(f"批次 {batch[0]}~{batch[-1]}: {e}")
                    continue
                snapshot_at = _snapshot_at_cn(data.get("timestamp"))
                if snapshot_at is None:
                    partial_errors.append(f"批次 {batch[0]}~{batch[-1]}: 缺少有效时间戳")
                    continue
                if issue := _timestamp_issue(snapshot_at, context.target_date):
                    skipped_batches.append(f"批次 {batch[0]}~{batch[-1]}: {issue}")
                    continue
                if snapshot_at.time() < TRACK_MATCH_END and data.get("data_status") == "final":
                    skipped_batches.append(f"批次 {batch[0]}~{batch[-1]}: 撮合期间返回竞价终态")
                    continue
                requested = set(batch)
                items = [
                    item for item in (data.get("item") or [])
                    if isinstance(item, dict) and str(item.get("thscode") or "").strip().upper() in requested
                ]
                batch_rows = build_pool_rows(items, server_time=snapshot_at.time(), collected_at=collected_at)
                if not batch_rows:
                    partial_errors.append(f"批次 {batch[0]}~{batch[-1]}: 无有效快照")
                rows.extend(batch_rows)
        if not rows:
            if skipped_batches and not partial_errors:
                return ExtCollectorResult(rows=(), skipped_reason="；".join(skipped_batches))
            details = "；".join((*pool_errors, *partial_errors, *skipped_batches))
            raise RuntimeError(f"竞价接口返回 0 行有效数据 (请求 {len(symbols)} 只)；{details}")
        missing = len(symbols) - len({r["symbol"] for r in rows})
        if missing:
            partial_errors.append(f"竞价接口缺 {missing} 只有效快照")
        return ExtCollectorResult(
            rows=tuple(rows),
            message=(
                f"池轨迹 {len(rows)}/{len(symbols)} 只"
                + (f" (缺 {missing})" if missing else "")
                + f" @ {now.strftime('%H:%M:%S')}"
            ),
            allow_empty=False,
            partial_errors=(*pool_errors, *partial_errors, *skipped_batches),
            replace_partition=False,
        )


def build_default_pool_config() -> ExtConfig:
    """构造默认关闭的候选池竞价轨迹扩展表配置。"""
    return ExtConfig(
        id=POOL_EXT_CONFIG_ID,
        label="9:15-9:25 候选池竞价轨迹",
        mode="timeseries",
        description=(
            "竞价进行段 09:15-09:25 每 30 秒经 fuyao 专用竞价接口 (stage=live) "
            "轮询候选名单 (上一交易日双池成员: tsp-autosync 双池快照∪策略缓存, "
            "再并入自选与附加名单) 的竞价原生字段轨迹 "
            "(含未匹配量; auction_pct 等为百分数制), 每轮每票一行追加落盘; "
            "不补录历史, 仅从启用后开始积累"
        ),
        fields=[ExtField(f["name"], f["dtype"], f["label"]) for f in POOL_FIELDS],
        pull=PullConfig(
            url="",
            collector=POOL_COLLECTOR_ID,
            enabled=False,
            schedule_seconds=30,
            schedule_trading_only=True,
            time_window_start="09:15",
            time_window_end="09:25",
            time_field=TIME_FIELD,
            granularity="intraday",
            timeout_seconds=60,
        ),
    )


def ensure_pool_config(data_dir: Path) -> ExtConfig:
    """首次启动时写入默认关闭的池表配置；已存在时绝不覆盖用户配置。"""
    store = ExtConfigStore(data_dir)
    existing = store.get(POOL_EXT_CONFIG_ID)
    if existing is not None:
        return existing
    config = build_default_pool_config()
    try:
        store.create(config)
    except FileExistsError:
        return store.get(POOL_EXT_CONFIG_ID) or config
    return config


# ---------------------------------------------------------------------------
# 竞价过程全量 (eltdx gateway 0x056A + 09:25 正式撮合, 9:26 一次性)
# ---------------------------------------------------------------------------

# 评估报告: docs/eltdx竞价过程数据源评估 (panwatch 仓 auction-port 分支)。
# 0x056A 一次请求返回单标的完整 9:15-9:25 秒级过程 (含匹配量/未匹配量/方向),
# 不是增量流 — 无需盘中轮询, 9:26 一次性拉即可 (fuyao 双表保留对照)。
PROCESS_COLLECTOR_ID = "auction_track.process_926"
PROCESS_EXT_CONFIG_ID = "ext_auction_process"

# gateway 为本机 systemd 服务 (eltdx-gateway.service, 127.0.0.1:8001)。
PROCESS_GATEWAY_URL = "http://127.0.0.1:8001/rpc"
PROCESS_WORKERS = 4            # 30-40 只 4 线程实测 ~0.7s, 富余极大
PROCESS_DEADLINE_S = 25.0      # 9:26:25 截止, 给 9:27 名单留余量; 超时名单降级注明
PROCESS_REQUEST_TIMEOUT_S = 6.0

# 过程点窗口 [09:15:00, 09:25:00): 撮合时刻后的点仍是虚撮合快照 (SDK 文档),
# 正式终态由 09:25:00 撮合行表达, 两类行不重叠 (time_field 去重键安全)。
PROCESS_WINDOW_START_S = 9 * 3600 + 15 * 60   # 33300
PROCESS_WINDOW_END_S = 9 * 3600 + 25 * 60     # 33900 = 09:25:00
MATCH_ROW_TIME = "09:25:00"

PROCESS_FIELDS: tuple[dict[str, str], ...] = (
    {"name": "symbol", "dtype": "string", "label": "代码"},
    {"name": "time", "dtype": "string", "label": "时刻(过程逐笔/09:25:00撮合)"},
    {"name": "kind", "dtype": "string", "label": "行类型(process/match)"},
    {"name": "price", "dtype": "float", "label": "价格(元,过程=指示价,match=开盘价)"},
    {"name": "matched_volume", "dtype": "float", "label": "匹配量(手,match=竞价总量)"},
    {"name": "unmatched_volume", "dtype": "float", "label": "未匹配量(手)"},
    {"name": "unmatched_dir", "dtype": "float", "label": "未匹配方向(-1卖盘过剩/+1买盘过剩/0平衡)"},
    {"name": "order_count", "dtype": "float", "label": "撮合订单数(match行)"},
    {"name": "collected_at", "dtype": "string", "label": "采集时间"},
)


def _to_tdx_code(symbol: str) -> str | None:
    """内部符号 → eltdx 代码 (000001.SZ → sz000001); 非法输入返回 None。"""
    code = str(symbol or "").strip().upper()
    if "." in code:
        code, _, ex = code.rpartition(".")
    elif len(code) == 6 and code.isdigit():
        ex = "SH" if code.startswith(("60", "68")) else "SZ"
    else:
        return None
    if len(code) == 6 and code.isdigit() and ex in ("SH", "SZ", "BJ"):
        return f"{ex.lower()}{code}"
    return None


def _milli_price(payload: dict[str, Any]) -> float | None:
    """优先 price_milli/1000 (协议整值, 无 f32 噪声), 缺失回退 price 字段。"""
    milli = _to_finite_float(payload.get("price_milli"))
    if milli is not None and milli > 0:
        return milli / 1000.0
    return _to_finite_float(payload.get("price"))


def build_process_rows(
    series_payload: dict[str, Any] | None,
    match_payload: dict[str, Any] | None,
    *,
    symbol: str,
    collected_at: str,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """纯函数：eltdx series + opening_match 返回 → 过程/撮合行 (不联网)。

    - 过程行只留 [09:15:00, 09:25:00) 的点; 之后的虚撮合点与尾盘段丢弃并计数。
    - 撮合行缺失不伪装 (该票少一行 match, 供分析端识别「撮合未到」)。
    - 价无量/量无价的点无信息量, 跳过。
    """
    rows: list[dict[str, Any]] = []
    dropped_window = 0
    skipped_invalid = 0
    points = (series_payload or {}).get("points") or []
    if not isinstance(points, list):
        points = []
    for point in points:
        if not isinstance(point, dict):
            skipped_invalid += 1
            continue
        ts = _to_finite_float(point.get("time_seconds"))
        if ts is None:
            skipped_invalid += 1
            continue
        ts_int = int(ts)
        if not PROCESS_WINDOW_START_S <= ts_int < PROCESS_WINDOW_END_S:
            dropped_window += 1
            continue
        price = _milli_price(point)
        matched = _to_finite_float(point.get("matched_volume"))
        unmatched = _to_finite_float(point.get("unmatched_volume"))
        if price is None and matched is None:
            skipped_invalid += 1
            continue
        rows.append({
            "symbol": symbol,
            "time": str(point.get("time_label") or "").strip() or f"{ts_int // 3600:02d}:{ts_int // 60 % 60:02d}:{ts_int % 60:02d}",
            "kind": "process",
            "price": price,
            "matched_volume": matched,
            "unmatched_volume": unmatched,
            "unmatched_dir": _to_finite_float(point.get("unmatched_direction_raw")),
            "order_count": None,
            "collected_at": collected_at,
        })
    match_row = _build_match_row(match_payload, symbol=symbol, collected_at=collected_at)
    if match_row is not None:
        rows.append(match_row)
    stats = {
        "process_rows": len(rows) - (1 if match_row else 0),
        "dropped_window": dropped_window,
        "skipped_invalid": skipped_invalid,
        "match_rows": 1 if match_row else 0,
    }
    return rows, stats


def _build_match_row(
    match_payload: dict[str, Any] | None, *, symbol: str, collected_at: str,
) -> dict[str, Any] | None:
    """09:25 正式撮合行; 返回 None = 撮合未到 (独立状态, 不伪造)。"""
    if not isinstance(match_payload, dict):
        return None
    price = _milli_price(match_payload)
    volume = _to_finite_float(match_payload.get("volume"))
    if price is None and volume is None:
        return None
    return {
        "symbol": symbol,
        "time": MATCH_ROW_TIME,
        "kind": "match",
        "price": price,
        "matched_volume": volume,
        "unmatched_volume": None,
        "unmatched_dir": None,
        "order_count": _to_finite_float(match_payload.get("order_count")),
        "collected_at": collected_at,
    }


def eltdx_gateway_rpc(client: Any, gateway_url: str, method: str, params: dict[str, Any]) -> Any:
    """eltdx-gateway /rpc 调用; 解包 {ok, result}, 失败抛 RuntimeError。

    注意: gateway 对 helpers.* 的 kwargs 传参有缺陷 (返回全 None), 本采集器
    只用原子方法 auctions.series / trades.opening_match_today (实测 dict 传参正常)。
    必须全 URL 直传: httpx base_url+空相对路径会拼出尾斜杠 /rpc/, gateway 回
    307 重定向, POST 重定向被 httpx 拒绝 (生产冒烟 2026-12-10 实测)。
    """
    resp = client.post(gateway_url, json={"method": method, "params": params})
    resp.raise_for_status()
    body = resp.json()
    if not isinstance(body, dict) or body.get("ok") is not True:
        raise RuntimeError(f"gateway {method} 返回失败: {body.get('error') if isinstance(body, dict) else body}")
    return body.get("result")


def _fetch_process_one(
    client: Any, gateway_url: str, symbol: str, collected_at: str,
    trade_date: date | None = None,
) -> list[dict[str, Any]]:
    """单标的: auctions.series (0x056A 完整过程) + 09:25 撮合。

    trade_date=None 走当日接口 (opening_match_today); 指定历史日走
    series(date=) + opening_match_history(trading_date=) — 供回补复用同一路径。
    """
    tdx = _to_tdx_code(symbol)
    if tdx is None:
        raise RuntimeError(f"无法转 eltdx 代码: {symbol}")
    if trade_date is None:
        series = eltdx_gateway_rpc(client, gateway_url, "auctions.series", {"code": tdx}) or {}
        match_method, match_params = "trades.opening_match_today", {"code": tdx}
    else:
        day = trade_date.isoformat()
        series = eltdx_gateway_rpc(client, gateway_url, "auctions.series", {"code": tdx, "date": day}) or {}
        match_method, match_params = "trades.opening_match_history", {"code": tdx, "trading_date": day}
    match = None
    try:
        match = eltdx_gateway_rpc(client, gateway_url, match_method, match_params)
    except Exception as e:  # 撮合未到是独立状态: 过程行照写, 撮合行缺失
        logger.warning("ext_auction_process %s 撮合查询失败: %s", symbol, e)
    rows, _stats = build_process_rows(series, match, symbol=symbol, collected_at=collected_at)
    if not rows:
        raise RuntimeError(f"{symbol}: 0 行 (series {len(series.get('points') or [])} 点, match={'有' if match else '无'})")
    return rows


class AuctionProcessCollector(ExtCollector):
    """9:26 竞价过程一次性采集器 (eltdx 0x056A + 09:25 撮合, 逐笔落盘)。"""

    label = "9:26 竞价过程全量"
    description = (
        "交易日 09:26 一次性经本机 eltdx-gateway (0x056A) 拉取候选名单 "
        "(与 ext_auction_track_pool 同源: 双池快照∪策略缓存∪自选∪附加) 每票完整 "
        "09:15-09:25 秒级竞价过程 (指示价/虚拟匹配量/未匹配量及方向) + "
        "09:25 正式撮合行; 过程逐笔一行, 幂等重拉 (同 symbol+time 去重覆盖)"
    )
    default_mode = "timeseries"
    default_fields = PROCESS_FIELDS
    params_schema: ClassVar[Mapping[str, Any]] = {
        "gateway_url": {
            "type": "string",
            "label": "eltdx-gateway /rpc 地址",
            "default": PROCESS_GATEWAY_URL,
        },
        # pool_state_json / extra_symbols 由 resolve_pool_symbols 读取, 同池表
    }

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        import httpx

        symbols, pool_errors = resolve_pool_symbols(context.data_dir, context.params, context.target_date)
        if not symbols:
            if pool_errors:
                raise RuntimeError("；".join(pool_errors))
            return ExtCollectorResult(rows=(), skipped_reason="双池、自选和附加名单均无 A 股正股")
        logger.info("ext_auction_process 本轮采集名单 %d 只: %s", len(symbols), ",".join(symbols))

        gateway_url = PROCESS_GATEWAY_URL
        if isinstance(context.params.get("gateway_url"), str) and context.params["gateway_url"].strip():
            gateway_url = context.params["gateway_url"].strip()

        now = cn_now()
        collected_at = now.replace(microsecond=0).isoformat()
        # 历史日 (回补/手动指定 target_date): series 带 date, 撮合走 history 接口
        historical = context.target_date != now.date()
        started = time.monotonic()
        rows: list[dict[str, Any]] = []
        failures: list[str] = []
        timed_out: list[str] = []

        def worker(sym: str) -> tuple[str, list[dict[str, Any]] | None, str | None]:
            if time.monotonic() - started > PROCESS_DEADLINE_S:
                return sym, None, None  # 超时降级: 不再发起新请求
            try:
                return sym, _fetch_process_one(
                    client, gateway_url, sym, collected_at,
                    trade_date=context.target_date if historical else None), None
            except Exception as e:
                return sym, None, f"{e.__class__.__name__}: {e}"

        # trust_env=False: gateway 恒为本机 127.0.0.1, 拒绝继承 shell/服务的
        # 代理环境变量 (坏 proxy 值会让 httpx 构造即抛 InvalidURL, 实测)
        with httpx.Client(timeout=PROCESS_REQUEST_TIMEOUT_S, trust_env=False) as client:
            with ThreadPoolExecutor(max_workers=PROCESS_WORKERS) as ex:
                for sym, got, err in ex.map(worker, symbols):
                    if err is not None:
                        failures.append(f"{sym}: {err}")
                    elif got is None:
                        timed_out.append(sym)
                    else:
                        rows.extend(got)
        elapsed = time.monotonic() - started

        if not rows:
            details = "；".join((*pool_errors, *failures))
            extra = f"；超时降级 {len(timed_out)} 只" if timed_out else ""
            raise RuntimeError(f"竞价过程 0 行有效数据 (请求 {len(symbols)} 只, 耗时 {elapsed:.1f}s){extra}；{details}")

        partial_errors = list(pool_errors)
        if failures:
            partial_errors.append(f"eltdx 过程拉取失败 {len(failures)} 只: " + "；".join(failures[:5]) + ("…" if len(failures) > 5 else ""))
        if timed_out:
            partial_errors.append(f"9:26:25 截止未拉取 (降级): {','.join(timed_out)}")
        got_symbols = {r["symbol"] for r in rows}
        missing = [s for s in symbols if s not in got_symbols]
        if missing:
            partial_errors.append(f"缺 {len(missing)} 只有效数据: {','.join(missing[:10])}")
        n_match = sum(1 for r in rows if r["kind"] == "match")
        return ExtCollectorResult(
            rows=tuple(rows),
            message=(
                f"竞价过程 {len(rows) - n_match} 逐笔 + 撮合 {n_match}/{len(symbols)} 只"
                + (f" (失败 {len(failures)}" + (f", 超时 {len(timed_out)}" if timed_out else "") + ")")
                + f" @ {now.strftime('%H:%M:%S')} 耗时 {elapsed:.1f}s"
            ),
            allow_empty=False,
            partial_errors=tuple(partial_errors),
            replace_partition=False,
        )


def build_default_process_config() -> ExtConfig:
    """构造默认关闭的竞价过程表配置 (schedule_time 固定时刻一次性, 非轮询)。"""
    return ExtConfig(
        id=PROCESS_EXT_CONFIG_ID,
        label="9:26 竞价过程全量",
        mode="timeseries",
        description=(
            "交易日 09:26 一次性 (补拉窗口至 09:30) 经本机 eltdx-gateway 拉取候选名单 "
            "每票完整 09:15-09:25 秒级竞价过程 (0x056A: 指示价/虚拟匹配量/未匹配量及方向, "
            "unmatched_dir -1=卖盘过剩 +1=买盘过剩) 与 09:25 正式撮合 (价/量/订单数); "
            "过程逐笔一行 kind=process, 撮合行 kind=match (time=09:25:00); "
            "fuyao 双表 (ext_auction_track/_pool) 保留作对照"
        ),
        fields=[ExtField(f["name"], f["dtype"], f["label"]) for f in PROCESS_FIELDS],
        pull=PullConfig(
            url="",
            collector=PROCESS_COLLECTOR_ID,
            enabled=False,
            schedule_time="09:26",
            schedule_trading_only=True,
            time_window_end="09:30",
            time_field=TIME_FIELD,
            granularity="intraday",
            timeout_seconds=60,
        ),
    )


def ensure_process_config(data_dir: Path) -> ExtConfig:
    """首次启动时写入默认关闭的竞价过程表配置；已存在时绝不覆盖用户配置。"""
    store = ExtConfigStore(data_dir)
    existing = store.get(PROCESS_EXT_CONFIG_ID)
    if existing is not None:
        return existing
    config = build_default_process_config()
    try:
        store.create(config)
    except FileExistsError:
        return store.get(PROCESS_EXT_CONFIG_ID) or config
    return config


def setup(registrar: BackendExtensionRegistrar) -> None:
    registrar.register_ext_collector(COLLECTOR_ID, AuctionTrackCollector())
    registrar.register_ext_collector(POOL_COLLECTOR_ID, AuctionTrackPoolCollector())
    registrar.register_ext_collector(PROCESS_COLLECTOR_ID, AuctionProcessCollector())


def startup(context: ExtensionContext) -> None:
    ensure_auction_track_config(context.data_dir)
    ensure_pool_config(context.data_dir)
    ensure_process_config(context.data_dir)
