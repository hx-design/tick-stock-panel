"""复盘输入门控降级 (item 691): 单票 snapshot 残留不再拦死整日复盘。

场景回放: 2026-12-25 688815.SH (羲禾科技上市首日) 当日无权威日线
(eltdx_rpc 不覆盖新上市票), 分区里只有实时快照行 (quote_ts=15:00:05 <
CLOSE_CUTOFF 15:30), inspect_daily_partition 报 snapshot → 定时复盘输入
被拦死, 整日复盘卡缺失。

修复后: 少量可定位的 snapshot 残留降级为「排除该批票 + 继续生成」,
复盘卡末尾附数据说明; 大面积残留 (停机日) 与其他 issue 仍拦死。
"""
from __future__ import annotations

import asyncio
from datetime import date, datetime, time

import polars as pl
import pytest

from app.market_time import CN_TZ
from app.services import market_overview_builder
from app.services.data_integrity import (
    IntegrityIssue,
    inspect_daily_partition,
    review_snapshot_exclusions,
)

# 与 2026-12-25 案例同构: 周五分区, 次日检查 (今天是历史日之后)。
DAY = date(2026, 12, 25)


def _ts_ms(day: date, t: time) -> int:
    return int(datetime.combine(day, t, tzinfo=CN_TZ).timestamp() * 1000)


def _write_rows(root, table: str, day: date, rows: list[dict]) -> None:
    part = root / table / f"date={day.isoformat()}"
    part.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame(rows, schema_overrides={
        "symbol": pl.String, "date": pl.Date,
        "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
        "volume": pl.Float64, "amount": pl.Float64, "quote_ts": pl.Int64,
    })
    frame.write_parquet(part / "part.parquet")


def _auth_row(symbol: str, day: date) -> dict:
    return {"symbol": symbol, "date": day, "open": 10.0, "high": 10.1, "low": 9.9,
            "close": 10.0, "volume": 100.0, "amount": 1000.0, "quote_ts": None}


def _snap_row(symbol: str, day: date, quote_ts: int) -> dict:
    row = _auth_row(symbol, day)
    row["quote_ts"] = quote_ts
    return row


# ── 降级判定 (review_snapshot_exclusions) ────────────────────────────

def test_clean_issue_degrades_to_empty_exclusions():
    assert review_snapshot_exclusions(None) == set()


def test_locatable_few_snapshot_symbols_are_excludable():
    # authoritative_rows 镜像 2026-12-25 实况: 5224 权威行 + 1 残留票。
    issue = IntegrityIssue(
        DAY, "kline_daily", "snapshot", symbols=("688815.SH",), authoritative_rows=5224,
    )
    assert review_snapshot_exclusions(issue) == {"688815.SH"}


def test_snapshot_issue_without_authoritative_backbone_blocks():
    # 权威行缺失 (authoritative_rows=0/None) 时即使能定位也不可降级。
    for rows in (0, None):
        issue = IntegrityIssue(
            DAY, "kline_daily", "snapshot", symbols=("688815.SH",), authoritative_rows=rows,
        )
        assert review_snapshot_exclusions(issue) is None


def test_unlocatable_snapshot_still_blocks():
    issue = IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=())
    assert review_snapshot_exclusions(issue) is None


def test_mass_snapshot_still_blocks():
    # 停机日: 全分区都是快照, defect = 全部有成交 symbol → 拦死。
    symbols = tuple(f"60000{i}.SH" for i in range(30))
    issue = IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=symbols)
    assert review_snapshot_exclusions(issue) is None


@pytest.mark.parametrize("kind", ["missing", "corrupt", "invalid", "unconfirmed"])
def test_non_snapshot_kinds_still_block(kind):
    issue = IntegrityIssue(DAY, "kline_daily", kind, symbols=("688815.SH",))
    assert review_snapshot_exclusions(issue) is None


# ── 端到端: inspect_daily_partition 产出的 issue 喂给降级判定 ─────────

def test_single_snapshot_symbol_amid_authoritative_rows(tmp_path):
    """item 691 场景回放: 分区主体权威 + 单票快照残留 → 排除该票放行。"""
    snap_ts = _ts_ms(DAY, time(15, 0, 5))  # 688815.SH 实际 quote_ts 时刻
    rows = [
        *(_auth_row(f"60000{i}.SH", DAY) for i in range(5)),
        _snap_row("688815.SH", DAY, snap_ts),
    ]
    _write_rows(tmp_path, "kline_daily", DAY, rows)

    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and issue.kind == "snapshot"
    assert set(issue.symbols) == {"688815.SH"}
    assert review_snapshot_exclusions(issue) == {"688815.SH"}


def test_all_snapshot_partition_still_blocks(tmp_path):
    """无权威行兜底的分区 (停机日形态) 降级判定必须返回 None。"""
    snap_ts = _ts_ms(DAY, time(10, 30))
    rows = [_snap_row(f"60000{i}.SH", DAY, snap_ts) for i in range(5)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)

    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and issue.kind == "snapshot"
    assert review_snapshot_exclusions(issue) is None


def test_authoritative_row_makes_partition_clean(tmp_path):
    """修复后的分区形态: 快照票改写为 quote_ts=null 权威行 → 无 issue。"""
    rows = [
        *(_auth_row(f"60000{i}.SH", DAY) for i in range(5)),
        _auth_row("688815.SH", DAY),
    ]
    _write_rows(tmp_path, "kline_daily", DAY, rows)
    assert inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False) is None


# ── 复盘统计剔除 (build_market_overview.exclude_symbols) ─────────────

def test_overview_excludes_requested_symbols(tmp_path, monkeypatch):
    rows = [
        {"symbol": "000001.SZ", "close": 11.0, "change_pct": 0.01, "amount": 1e8, "volume": 100.0},
        {"symbol": "688815.SH", "close": 263.5, "change_pct": 1.9707, "amount": 55e8, "volume": 193539.0},
        {"symbol": "000002.SZ", "close": 9.0, "change_pct": -0.01, "amount": 2e8, "volume": 200.0},
    ]
    df = pl.DataFrame(rows)
    monkeypatch.setattr(
        market_overview_builder.ScreenerService, "_load_enriched_for_date", lambda *_: df,
    )
    from types import SimpleNamespace
    repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path), execute_all=lambda *_: [])

    def build(exclude):
        return market_overview_builder.build_market_overview(
            repo, None, None, DAY, exclude_symbols=exclude,
        )

    full = build(None)
    excluded = build(frozenset({"688815.SH"}))
    assert full["breadth"]["total"] == 3
    assert excluded["breadth"]["total"] == 2
    # 排除后总成交额少了被剔除票的 55 亿
    assert full["amount"]["total"] - excluded["amount"]["total"] == pytest.approx(55e8)
    # 未排除时被剔除票仍按原样参与统计 (行为不变)
    assert full["amount"]["total"] == pytest.approx(58e8)


# ── 门控直测: _publish_review_inputs 的降级放行 (周一 15:41 防复发演练) ──

def _degrade_repo(tmp_path, latest_enriched=DAY):
    from types import SimpleNamespace
    return SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        latest_enriched_date=lambda: latest_enriched,
        invalidate_enriched_asset=lambda *_: None,
    )


@pytest.mark.asyncio
async def test_publish_inputs_degrades_single_snapshot_and_publishes(monkeypatch, tmp_path):
    """复盘门控实弹: 单票快照残留 → 输入照常发布 + 排除清单随行 (不再拦死)。"""
    from datetime import datetime

    from app.jobs import daily_pipeline

    snap_ts = _ts_ms(DAY, time(15, 0, 5))
    rows = [
        *(_auth_row(f"60000{i}.SH", DAY) for i in range(5)),
        _snap_row("688815.SH", DAY, snap_ts),
    ]
    _write_rows(tmp_path, "kline_daily", DAY, rows)

    repo = _degrade_repo(tmp_path)
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 25, 15, 45))
    monkeypatch.setattr(daily_pipeline, "_rearm_scheduled_review_if_due", lambda *a: None)

    daily_pipeline._publish_review_inputs(repo, DAY, require_index=False)
    await asyncio.sleep(0.05)  # call_soon_threadsafe 投递

    assert inputs.ready.is_set(), "单票 snapshot 残留不应再拦死复盘输入发布"
    assert set(inputs.excluded) == {"688815.SH"}
    assert "缺少权威日K" in inputs.excluded["688815.SH"]


@pytest.mark.asyncio
async def test_publish_inputs_still_blocks_for_whole_snapshot_partition(monkeypatch, tmp_path):
    """停机日形态 (整分区快照、无权威行) 门控必须继续拦死。"""
    from datetime import datetime

    from app.jobs import daily_pipeline

    snap_ts = _ts_ms(DAY, time(10, 30))
    rows = [_snap_row(f"60000{i}.SH", DAY, snap_ts) for i in range(5)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)

    repo = _degrade_repo(tmp_path)
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 25, 15, 45))

    daily_pipeline._publish_review_inputs(repo, DAY, require_index=False)
    await asyncio.sleep(0.05)
    assert not inputs.ready.is_set()


@pytest.mark.asyncio
async def test_publish_inputs_still_blocks_when_enriched_lags(monkeypatch, tmp_path):
    """latest_enriched 落后于当日: 与残留无关, 仍拦死 (原行为锁定)。"""
    from datetime import datetime

    from app.jobs import daily_pipeline

    rows = [_auth_row(f"60000{i}.SH", DAY) for i in range(5)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)

    repo = _degrade_repo(tmp_path, latest_enriched=date(2026, 12, 24))
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 25, 15, 45))

    daily_pipeline._publish_review_inputs(repo, DAY, require_index=False)
    await asyncio.sleep(0.05)
    assert not inputs.ready.is_set()
