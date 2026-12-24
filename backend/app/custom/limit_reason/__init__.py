"""A股个股真实涨停题材催化库扩展 (ext_limit_reason，基于 ExtCollector + ext_data 引擎)。

采集公开涨停板复盘页（默认 kanpanba.com/limit/YYYY-MM-DD，避开东财），提取每日涨停/炸板个股的
真实主炒题材、涨停原因明细与连板数，按日分区落盘到 ``data/ext_data/ext_limit_reason/timeseries/``。

设计要点：
- 完全复用 TSP ``ExtCollector``、``ExtConfigStore``、``PullScheduler`` 与 ``backfill_history``。
- 默认关闭 (``enabled=False``)，由运维/用户复审后显式开启；启用后在交易日盘后 16:00–21:00 窗口内
  轮询，当日成功落盘后自动跳过重复采集，非交易日与未收盘时段自动跳过。
- 严格日期一致性校验：页面标题日期必须与目标交易日完全一致，避免跨日污染历史分区。
- 同日去重与幂等写入：同日重复出现同一标的时合并题材并优先保留封板记录，分区原子覆盖写。
- 支持通过 ``POST /api/ext-data/ext_limit_reason/backfill`` 或本模块 CLI 回补近 N 个交易日历史。
"""
from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
from collections.abc import Iterable, Mapping
from datetime import date
from datetime import time as dt_time
from html import unescape
from pathlib import Path
from typing import Any, ClassVar

import httpx
import polars as pl

from app.extensions import (
    BACKEND_EXTENSION_API_VERSION,
    BackendExtensionRegistrar,
    ExtCollector,
    ExtCollectorContext,
    ExtCollectorResult,
    ExtensionContext,
)
from app.market_time import cn_now, cn_today
from app.services.dragon_tiger import _local_trading_days
from app.services.ext_data import (
    ExtConfig,
    ExtConfigStore,
    ExtField,
    PullConfig,
    build_code_lookup,
    rows_to_parquet,
)
from app.services.ext_pull import outbound_headers
from app.services.trading_day import announced_weekday_closures

logger = logging.getLogger(__name__)

EXTENSION_ID = "limit_reason"
EXTENSION_API_VERSION = BACKEND_EXTENSION_API_VERSION

COLLECTOR_ID = "limit_reason.kanpanba_daily"
EXT_CONFIG_ID = "ext_limit_reason"

SOURCE_NAME = "kanpanba"
SOURCE_BASE_URL = "https://www.kanpanba.com/limit"
MAX_HTML_BYTES = 2 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 15.0
DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BACKOFF_SECONDS = 0.5
POST_CLOSE_START_TIME = dt_time(15, 0)

_INVALID_REASONS = frozenset({"", "-", "—", "暂无", "未知", "无"})
_VALID_STATUSES = frozenset({"封板", "炸板"})
_H1_DATE_RE = re.compile(r"<h1>\s*(\d{4})年(\d{1,2})月(\d{1,2})日\s*A股涨停板复盘\s*</h1>")
_SECTION_RE = re.compile(r"<h2>([^<]+?)</h2>\s*<table>(.*?)</table>", re.DOTALL)
_THEME_COUNT_SUFFIX_RE = re.compile(r"\s*\d+\s*只\s*$")
_ROW_RE = re.compile(r"<tr>(.*?)</tr>", re.DOTALL)
_CELL_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.DOTALL)
_CODE_SMALL_RE = re.compile(r"<small>\s*(\d{6})\s*</small>")
_CODE_HREF_RE = re.compile(r"/stock/(\d{6})\b")
_ANCHOR_TEXT_RE = re.compile(r"<a[^>]*>(.*?)</a>", re.DOTALL)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_BOARDS_DAYS_RE = re.compile(r"^(\d+)\s*天\s*(\d+)\s*板$")
_BOARDS_SIMPLE_RE = re.compile(r"^(\d+)\s*连?板$")

LIMIT_REASON_FIELDS: tuple[dict[str, str], ...] = (
    {"name": "date", "dtype": "string", "label": "涨停日期"},
    {"name": "name", "dtype": "string", "label": "证券简称"},
    {"name": "theme", "dtype": "string", "label": "当日主炒题材"},
    {"name": "reason", "dtype": "string", "label": "涨停原因明细"},
    {"name": "boards", "dtype": "int", "label": "连板数"},
    {"name": "board_text", "dtype": "string", "label": "板数描述"},
    {"name": "status", "dtype": "string", "label": "封板状态"},
    {"name": "first_limit_time", "dtype": "string", "label": "首封时间"},
    {"name": "source", "dtype": "string", "label": "数据源名称"},
    {"name": "source_url", "dtype": "string", "label": "来源链接"},
    {"name": "collected_at", "dtype": "string", "label": "采集时间"},
)


def _clean_html_text(raw: str) -> str:
    return unescape(_HTML_TAG_RE.sub("", raw or "")).strip()


def parse_boards(board_text: str | None) -> int | None:
    """将复盘页板数描述解析为整数板数；未知或无法识别返回 None。

    口径：
    - ``首板`` -> ``1``
    - ``3天3板`` / ``4天3板`` -> 取实际板数 ``M`` (``3``)，完整描述保留在 ``board_text``
    - ``2连板`` / ``2板`` -> ``2``
    """
    text = (board_text or "").strip()
    if not text or text in _INVALID_REASONS:
        return None
    if text == "首板":
        return 1
    m = _BOARDS_DAYS_RE.match(text)
    if m:
        val = int(m.group(2))
        return val if val > 0 else None
    m = _BOARDS_SIMPLE_RE.match(text)
    if m:
        val = int(m.group(1))
        return val if val > 0 else None
    return None


def normalize_a_share_symbol(code: str, code_lookup: Mapping[str, str] | None = None) -> str | None:
    """将 6 位证券代码映射为标准 ``CODE.EXCHANGE``。优先查维表，兜底按交易所号段。"""
    cleaned = (code or "").strip()
    if len(cleaned) != 6 or not cleaned.isdigit():
        return None
    if code_lookup:
        mapped = code_lookup.get(cleaned)
        if mapped:
            return mapped.upper()
    if cleaned.startswith(("60", "68")):
        return f"{cleaned}.SH"
    if cleaned.startswith(("00", "30")):
        return f"{cleaned}.SZ"
    if cleaned.startswith(("43", "83", "87", "92")):
        return f"{cleaned}.BJ"
    return None


def is_trading_session_day(day: date) -> bool:
    """离线交易日判定：排除周末与交易所公告休市工作日。"""
    return day.weekday() < 5 and day not in announced_weekday_closures()


def _html_matches_date(html: str, target_date: date) -> bool:
    match = _H1_DATE_RE.search(html)
    if not match:
        return False
    try:
        page_date = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return False
    return page_date == target_date


def parse_kanpanba_html(
    html: str,
    target_date: date,
    *,
    code_lookup: Mapping[str, str] | None = None,
    name_map: Mapping[str, str] | None = None,
    source: str = SOURCE_NAME,
    source_url: str | None = None,
    collected_at: str | None = None,
) -> list[dict[str, Any]]:
    """纯函数：解析 kanpanba 涨停复盘 HTML 为结构化记录，含严格日期校验与同日去重。"""
    if not html or not _html_matches_date(html, target_date):
        return []

    iso = target_date.isoformat()
    url = source_url or f"{SOURCE_BASE_URL}/{iso}"
    ts = collected_at or cn_now().replace(microsecond=0).isoformat()
    names = name_map or {}

    deduped: dict[str, dict[str, Any]] = {}
    for raw_heading, table_html in _SECTION_RE.findall(html):
        if "<th>涨停原因</th>" not in table_html:
            continue
        theme = unescape(_THEME_COUNT_SUFFIX_RE.sub("", raw_heading)).strip()
        if not theme:
            continue
        for tr_html in _ROW_RE.findall(table_html):
            cells = _CELL_RE.findall(tr_html)
            if len(cells) != 5:
                continue
            code_match = _CODE_SMALL_RE.search(cells[0]) or _CODE_HREF_RE.search(cells[0])
            if not code_match:
                continue
            symbol = normalize_a_share_symbol(code_match.group(1), code_lookup)
            if not symbol:
                continue

            status = _clean_html_text(cells[3])
            if status not in _VALID_STATUSES:
                continue

            reason = _clean_html_text(cells[4])
            if reason in _INVALID_REASONS:
                continue

            anchor_match = _ANCHOR_TEXT_RE.search(cells[0])
            html_name = _clean_html_text(anchor_match.group(1)) if anchor_match else ""
            stock_name = names.get(symbol) or html_name

            board_text = _clean_html_text(cells[1])
            boards = parse_boards(board_text)
            first_time = _clean_html_text(cells[2])
            if first_time in _INVALID_REASONS:
                first_time = ""

            candidate = {
                "date": iso,
                "symbol": symbol,
                "name": stock_name,
                "theme": theme,
                "reason": reason,
                "boards": boards,
                "board_text": board_text,
                "status": status,
                "first_limit_time": first_time,
                "source": source,
                "source_url": url,
                "collected_at": ts,
            }
            existing = deduped.get(symbol)
            if existing is None:
                deduped[symbol] = candidate
            else:
                deduped[symbol] = _merge_duplicate_row(existing, candidate)

    rows = list(deduped.values())
    rows.sort(
        key=lambda r: (
            0 if r["status"] == "封板" else 1,
            -(r["boards"] or 0),
            r["theme"],
            r["symbol"],
        )
    )
    return rows


def _merge_duplicate_row(first: dict[str, Any], second: dict[str, Any]) -> dict[str, Any]:
    """同日同标的出现在多个题材表时确定性合并：封板优先，题材去重保留，取更完整明细。"""
    prefer_second = first["status"] != "封板" and second["status"] == "封板"
    primary, secondary = (second, first) if prefer_second else (first, second)
    merged = dict(primary)

    themes = [t.strip() for t in primary["theme"].split("/") if t.strip()]
    for t in (s.strip() for s in secondary["theme"].split("/") if s.strip()):
        if t not in themes:
            themes.append(t)
    merged["theme"] = "/".join(themes)

    if len(secondary["reason"]) > len(primary["reason"]):
        merged["reason"] = secondary["reason"]
    if merged["boards"] is None and secondary["boards"] is not None:
        merged["boards"] = secondary["boards"]
        merged["board_text"] = secondary["board_text"]
    if not merged["name"] and secondary["name"]:
        merged["name"] = secondary["name"]
    if not merged["first_limit_time"] and secondary["first_limit_time"]:
        merged["first_limit_time"] = secondary["first_limit_time"]
    return merged


def fetch_kanpanba_html(
    target_date: date,
    *,
    base_url: str = SOURCE_BASE_URL,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_backoff_seconds: float = DEFAULT_RETRY_BACKOFF_SECONDS,
    trust_env: bool = False,
    client: httpx.Client | None = None,
) -> tuple[str | None, str]:
    """拉取指定日期的公开涨停复盘页。

    - 404 视为当日无复盘记录或尚未发布，返回 ``(None, url)`` 不重试。
    - 429 / 5xx / 网络超时按指数退避重试，耗尽后抛出 ``RuntimeError``。
    - 默认 ``trust_env=False`` 直连国内公开页，避免环境 SOCKS/NO_PROXY 配置干扰。
    """
    iso = target_date.isoformat()
    url = f"{base_url.rstrip('/')}/{iso}"
    headers = outbound_headers({
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9",
    })
    attempts = max(1, int(max_retries))
    last_err: Exception | None = None

    def _run_with(http_client: httpx.Client) -> tuple[str | None, str]:
        nonlocal last_err
        for attempt in range(1, attempts + 1):
            try:
                with http_client.stream("GET", url, headers=headers) as resp:
                    if resp.status_code == 404:
                        return None, url
                    if resp.status_code in (429, 500, 502, 503, 504):
                        last_err = httpx.HTTPStatusError(
                            f"HTTP {resp.status_code} for {url}",
                            request=resp.request,
                            response=resp,
                        )
                        if attempt < attempts:
                            time.sleep(retry_backoff_seconds * (2 ** (attempt - 1)))
                            continue
                        raise last_err
                    resp.raise_for_status()
                    buf = bytearray()
                    for chunk in resp.iter_bytes():
                        buf.extend(chunk)
                        if len(buf) > MAX_HTML_BYTES:
                            raise ValueError(f"响应体积超过上限 ({MAX_HTML_BYTES} bytes): {url}")
                    return buf.decode("utf-8", errors="replace"), url
            except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as exc:
                last_err = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status is not None and status < 500 and status != 429:
                    raise RuntimeError(f"拉取公开涨停复盘失败 ({status}): {url}") from exc
                if attempt < attempts:
                    time.sleep(retry_backoff_seconds * (2 ** (attempt - 1)))
                    continue
                raise RuntimeError(
                    f"拉取公开涨停复盘失败 (重试 {attempts} 次后仍出错): {exc}"
                ) from exc
        raise RuntimeError(f"拉取公开涨停复盘失败: {last_err}")

    if client is not None:
        return _run_with(client)
    with httpx.Client(
        timeout=timeout_seconds,
        follow_redirects=True,
        trust_env=trust_env,
    ) as owned_client:
        return _run_with(owned_client)


def _partition_path(data_dir: Path, config_id: str, day: date) -> Path:
    return (
        Path(data_dir)
        / "ext_data"
        / config_id
        / "timeseries"
        / f"date={day.isoformat()}"
        / "part.parquet"
    )


def _partition_has_rows(data_dir: Path, config_id: str, day: date) -> bool:
    path = _partition_path(data_dir, config_id, day)
    if not path.is_file():
        return False
    try:
        return pl.scan_parquet(path).limit(1).collect().height > 0
    except Exception:  # noqa: BLE001 — 损坏分区允许重采修复
        return False


def _resolve_float_param(params: Mapping[str, Any], key: str, default: float, *, minimum: float) -> float:
    raw = params.get(key)
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return default
    return val if val >= minimum else default


def _resolve_int_param(params: Mapping[str, Any], key: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = params.get(key)
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = int(raw)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, val))


class LimitReasonCollector(ExtCollector):
    """A股每日涨停真实题材催化采集器（公开源 kanpanba，避开东财）。"""

    label = "个股涨停真实题材催化"
    description = (
        "交易日盘后采集公开涨停复盘页 (kanpanba.com)，落盘每日涨停/炸板个股的"
        "主炒题材、涨停原因明细与连板数，支持历史交易日回补"
    )
    default_mode = "timeseries"
    default_fields = LIMIT_REASON_FIELDS
    supports_backfill: ClassVar[bool] = True
    params_schema: ClassVar[Mapping[str, Any]] = {
        "timeout_seconds": {
            "type": "float",
            "label": "单次请求超时(秒)",
            "default": DEFAULT_TIMEOUT_SECONDS,
            "min": 3.0,
            "max": 60.0,
        },
        "max_retries": {
            "type": "int",
            "label": "失败重试次数",
            "default": DEFAULT_MAX_RETRIES,
            "min": 1,
            "max": 5,
        },
        "force_refresh": {
            "type": "bool",
            "label": "已有分区时强制重采",
            "default": False,
        },
    }

    def collect(self, context: ExtCollectorContext) -> ExtCollectorResult:
        day = context.target_date
        iso = day.isoformat()

        if not is_trading_session_day(day):
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 非交易日，跳过采集",
            )
        today = cn_today()
        if day > today:
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 尚未到交易日，跳过采集",
            )
        if not context.is_test and day == today and cn_now().time() < POST_CLOSE_START_TIME:
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 当日尚未收盘，涨停复盘待盘后发布",
            )

        force_refresh = bool(context.params.get("force_refresh", False))
        if (
            not context.is_test
            and not force_refresh
            and _partition_has_rows(context.data_dir, context.config_id, day)
        ):
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 已完成涨停催化采集，跳过重复写入",
            )

        timeout_s = _resolve_float_param(
            context.params, "timeout_seconds", DEFAULT_TIMEOUT_SECONDS, minimum=3.0,
        )
        max_retries = _resolve_int_param(
            context.params, "max_retries", DEFAULT_MAX_RETRIES, minimum=1, maximum=5,
        )
        base_url = str(context.params.get("base_url") or SOURCE_BASE_URL).strip() or SOURCE_BASE_URL

        html, url = fetch_kanpanba_html(
            day,
            base_url=base_url,
            timeout_seconds=timeout_s,
            max_retries=max_retries,
        )
        if html is None:
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 公开涨停复盘尚未发布或无记录 (404)",
            )

        code_lookup = build_code_lookup(context.data_dir)
        name_map: dict[str, str] = {}
        if context.repository is not None:
            try:
                name_map = context.repository.get_name_map()
            except Exception:  # noqa: BLE001 — 维表不可用时退回页面简称
                name_map = {}
        elif context.market is not None:
            try:
                name_map = context.market.get_name_map()
            except Exception:  # noqa: BLE001
                name_map = {}

        collected_at = cn_now().replace(microsecond=0).isoformat()
        rows = parse_kanpanba_html(
            html,
            day,
            code_lookup=code_lookup,
            name_map=name_map,
            source=SOURCE_NAME,
            source_url=url,
            collected_at=collected_at,
        )
        if not rows:
            return ExtCollectorResult(
                rows=(),
                skipped_reason=f"{iso} 公开复盘页无有效涨停催化记录或日期不匹配",
            )
        themes = len({r["theme"] for r in rows})
        return ExtCollectorResult(
            rows=tuple(rows),
            message=f"采集 {len(rows)} 只涨停催化（{themes} 个题材）@ {iso}",
            allow_empty=False,
            replace_partition=True,
        )


def build_default_limit_reason_config() -> ExtConfig:
    """构造默认关闭的个股真实涨停题材催化扩展表配置。"""
    return ExtConfig(
        id=EXT_CONFIG_ID,
        label="个股真实题材催化",
        mode="timeseries",
        description=(
            "交易日盘后（16:00–21:00）自动采集公开涨停板复盘（kanpanba），沉淀每日涨停/炸板"
            "个股的主炒题材、涨停原因明细与连板数；支持按交易日回补近 20 日历史"
        ),
        fields=[
            ExtField(f["name"], f["dtype"], f["label"])
            for f in LIMIT_REASON_FIELDS
        ],
        pull=PullConfig(
            url="",
            collector=COLLECTOR_ID,
            enabled=False,
            schedule_minutes=60,
            schedule_period="daily",
            schedule_trading_only=True,
            time_window_start="16:00",
            time_window_end="21:00",
            timeout_seconds=30,
        ),
    )


def ensure_limit_reason_config(data_dir: Path) -> ExtConfig:
    """首次启动时写入默认关闭的扩展表配置；已存在时绝不覆盖用户配置。"""
    store = ExtConfigStore(data_dir)
    existing = store.get(EXT_CONFIG_ID)
    if existing is not None:
        return existing
    config = build_default_limit_reason_config()
    try:
        store.create(config)
    except FileExistsError:
        return store.get(EXT_CONFIG_ID) or config
    return config


def resolve_recent_trading_days(
    data_dir: Path,
    *,
    count: int = 20,
    end_date: date | None = None,
) -> list[date]:
    """解析最近 N 个交易日：优先取本地日K交易日历，缺失时按公告休市日历推算。"""
    end = end_date or cn_today()
    local_days = [d for d in _local_trading_days(data_dir) if d <= end]
    if local_days:
        return local_days[-count:]

    out: list[date] = []
    cur = end
    while len(out) < count:
        if is_trading_session_day(cur):
            out.append(cur)
        cur = date.fromordinal(cur.toordinal() - 1)
    out.reverse()
    return out


def backfill_limit_reason(
    data_dir: Path,
    *,
    dates: Iterable[date] | None = None,
    days: int = 20,
    end_date: date | None = None,
    dry_run: bool = False,
    force: bool = False,
    interval_seconds: float = 0.3,
    collector: LimitReasonCollector | None = None,
) -> dict[str, Any]:
    """按交易日列表回补或 dry-run 抽测 ext_limit_reason。

    ``dry_run=True`` 时绝不创建配置或写入任何 Parquet 分区，仅返回解析统计与抽样行。
    """
    target_days = sorted(set(dates)) if dates is not None else resolve_recent_trading_days(
        data_dir, count=days, end_date=end_date,
    )
    impl = collector or LimitReasonCollector()
    config = build_default_limit_reason_config()
    if not dry_run:
        config = ensure_limit_reason_config(data_dir)

    fetched = skipped = empty = 0
    rows_written = 0
    failed: list[dict[str, str]] = []
    samples: dict[str, list[dict[str, Any]]] = {}

    for idx, day in enumerate(target_days):
        if not dry_run and not force and _partition_has_rows(data_dir, config.id, day):
            skipped += 1
            continue
        ctx = ExtCollectorContext(
            api_version=BACKEND_EXTENSION_API_VERSION,
            data_dir=data_dir,
            target_date=day,
            config_id=config.id,
            is_test=dry_run,
            params={"force_refresh": force or dry_run},
        )
        try:
            result = impl.collect(ctx)
            if result.skipped_reason or not result.rows:
                empty += 1
            else:
                if dry_run:
                    rows_written += len(result.rows)
                    samples[day.isoformat()] = list(result.rows)
                else:
                    rows_written += rows_to_parquet(
                        list(result.rows),
                        config,
                        data_dir,
                        snapshot_date=day,
                        allow_empty=False,
                        replace_partition=True,
                    )
                fetched += 1
        except Exception as exc:  # noqa: BLE001 — 单日失败不阻断其余交易日
            failed.append({"date": day.isoformat(), "reason": str(exc)[:200]})
        if idx + 1 < len(target_days) and interval_seconds > 0:
            time.sleep(interval_seconds)

    return {
        "dry_run": dry_run,
        "total_days": len(target_days),
        "dates": [d.isoformat() for d in target_days],
        "fetched": fetched,
        "skipped_existing": skipped,
        "empty": empty,
        "failed": failed,
        "rows_written": rows_written,
        "samples": samples if dry_run else {},
    }


def setup(registrar: BackendExtensionRegistrar) -> None:
    registrar.register_ext_collector(COLLECTOR_ID, LimitReasonCollector())


def startup(context: ExtensionContext) -> None:
    ensure_limit_reason_config(context.data_dir)


def _cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="TSP ext_limit_reason 涨停真实题材催化回补/干跑工具",
    )
    parser.add_argument("--data-dir", type=Path, required=True, help="TSP data 目录路径")
    parser.add_argument("--days", type=int, default=20, help="回补近 N 个交易日 (默认 20)")
    parser.add_argument("--dates", type=str, default="", help="指定逗号分隔日期 YYYY-MM-DD,YYYY-MM-DD")
    parser.add_argument("--end-date", type=str, default="", help="截止日期 YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true", help="仅拉取并解析，不写入任何文件")
    parser.add_argument("--force", action="store_true", help="已有分区时强制重采覆盖")
    parser.add_argument("--json", dest="as_json", action="store_true", help="输出 JSON 摘要")
    args = parser.parse_args(argv)

    explicit_dates = (
        [date.fromisoformat(x.strip()) for x in args.dates.split(",") if x.strip()]
        if args.dates
        else None
    )
    end_d = date.fromisoformat(args.end_date) if args.end_date else None
    summary = backfill_limit_reason(
        args.data_dir,
        dates=explicit_dates,
        days=args.days,
        end_date=end_d,
        dry_run=args.dry_run,
        force=args.force,
    )
    if args.as_json:
        compact = {
            **summary,
            "samples": {k: v[:5] for k, v in summary.get("samples", {}).items()},
        }
        print(json.dumps(compact, ensure_ascii=False, indent=2))
    else:
        mode = "DRY-RUN" if summary["dry_run"] else "BACKFILL"
        print(
            f"[{mode}] days={summary['total_days']} fetched={summary['fetched']} "
            f"skipped={summary['skipped_existing']} empty={summary['empty']} "
            f"rows={summary['rows_written']} failed={len(summary['failed'])}"
        )
        for day_str, day_rows in summary.get("samples", {}).items():
            themes = len({r["theme"] for r in day_rows})
            print(f"  {day_str}: {len(day_rows)} rows, {themes} themes")
            for row in day_rows[:5]:
                print(
                    f"    {row['symbol']} {row['name']} | {row['theme']} | "
                    f"{row['board_text']}({row['boards']}) {row['status']} | {row['reason']}"
                )
        for err in summary["failed"]:
            print(f"  FAILED {err['date']}: {err['reason']}", file=sys.stderr)
    return 0 if not summary["failed"] else 1


if __name__ == "__main__":
    raise SystemExit(_cli())
