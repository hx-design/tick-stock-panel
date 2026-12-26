"""复盘输入门控降级 (item 691, 复审+二审收紧): 单票 snapshot 残留不再拦死整日复盘。

场景回放: 2026-12-25 688815.SH (羲禾科技上市首日) 当日无权威日线
(盘后 batch 请求名单源自 instruments 维表, 当日维表源未收录新上市票),
分区里只有实时快照行 (quote_ts=15:00:05 < CLOSE_CUTOFF 15:30),
inspect_daily_partition 报 snapshot → 定时复盘输入被拦死, 整日复盘卡缺失。

收紧后规则: **逐票**判定 (单行晚时间戳定版行只豁免它自己, 不掩盖其他票
的早窗口残留); 仅**恰好一只**可定位残留、且当日定版行数达到可信样本
(最近 ≤5 个更早分区定版行最大值, 分母 ≥1000) 的 90% 才降级为
「排除该票 + 继续生成」; 两只及以上、覆盖不足、样本不足一律拦死。
"""
from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, time
from types import SimpleNamespace

import polars as pl
import pytest

from app.market_time import CN_TZ
from app.services import market_overview_builder
from app.services.data_integrity import (
    IntegrityIssue,
    inspect_daily_partition,
    review_snapshot_exclusions,
)

# 与 2026-12-25 案例同构: 周五分区, 前一交易日周四, 检查发生在历史日之后。
DAY = date(2026, 12, 25)
PREV = date(2026, 12, 24)
PREV2 = date(2026, 12, 23)

# 可信样本分母须 ≥ REVIEW_SNAPSHOT_MIN_SAMPLE_ROWS (1000), 测试夹具按此规模。
SAMPLE_ROWS = 1200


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


def _syms(prefix: str, count: int) -> list[str]:
    return [f"{prefix}{i:04d}.SH" for i in range(count)]


def _write_prev_day(root, *, n_auth: int = SAMPLE_ROWS, late_flush: int = 0, day: date = PREV) -> None:
    """前一交易日可信样本: n_auth 权威行 + late_flush 盘后定版行 (≥15:30)。"""
    rows = [_auth_row(s, day) for s in _syms("6000", n_auth)]
    rows += [_snap_row(s, day, _ts_ms(day, time(16, 0))) for s in _syms("6009", late_flush)]
    _write_rows(root, "kline_daily", day, rows)


def _write_today(
    root, *, n_auth: int = SAMPLE_ROWS, snap_symbols: tuple[str, ...] = (),
    late_symbols: tuple[str, ...] = (),
) -> None:
    """当日分区: n_auth 权威行 + 指定票的 15:00:05 早窗口快照残留行
    + 指定票的 15:40:05 盘后定版行 (二审混合时间戳场景)。"""
    snap_ts = _ts_ms(DAY, time(15, 0, 5))  # 688815.SH 实际 quote_ts 时刻
    late_ts = _ts_ms(DAY, time(15, 40, 5))  # 二审实测用的晚于截止线的定版行
    rows = [_auth_row(s, DAY) for s in _syms("6000", n_auth)]
    rows += [_snap_row(s, DAY, snap_ts) for s in snap_symbols]
    rows += [_snap_row(s, DAY, late_ts) for s in late_symbols]
    _write_rows(root, "kline_daily", DAY, rows)


# ── 降级判定 (review_snapshot_exclusions) ────────────────────────────

def test_clean_issue_degrades_to_empty_exclusions(tmp_path):
    assert review_snapshot_exclusions(tmp_path, None) == set()


def test_single_locatable_symbol_with_coverage_is_excludable(tmp_path):
    # 镜像 2026-12-25 实况: 前日可信样本充分 + 当日权威主体 + 单票残留。
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and issue.kind == "snapshot"
    assert review_snapshot_exclusions(tmp_path, issue) == {"688815.SH"}


# ── 二审 P1: 混合时间戳不得绕过单票门控 ──────────────────────────────

@pytest.mark.parametrize("late", [0, 1], ids=["no-late-row", "with-late-row"])
def test_mixed_timestamp_single_residue_degrades(tmp_path, late):
    """99 权威 + 1 行 15:40 定版 + 1 只 15:00:05 残留 → 单票降级。

    定版行存在与否不影响结果 (逐票判定, 晚时间戳行只豁免它自己)。
    """
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(
        tmp_path, n_auth=SAMPLE_ROWS,
        snap_symbols=("688815.SH",),
        late_symbols=("688999.SH",) * late,
    )
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and set(issue.symbols) == {"688815.SH"}, "晚定版行不得掩盖早窗口残留"
    assert issue.authoritative_rows == SAMPLE_ROWS + late
    assert review_snapshot_exclusions(tmp_path, issue) == {"688815.SH"}


@pytest.mark.parametrize("count", [2, 30])
@pytest.mark.parametrize("late", [0, 1], ids=["no-late-row", "with-late-row"])
def test_mixed_timestamp_multiple_residues_block(tmp_path, count, late):
    """二审实测场景: 1 行晚定版 + N(2/30) 只早窗口残留 → 一律拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(
        tmp_path, n_auth=SAMPLE_ROWS,
        snap_symbols=tuple(_syms("6001", count)),
        late_symbols=("688999.SH",) * late,
    )
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and len(issue.symbols) == count
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_late_finalized_row_itself_is_not_a_defect(tmp_path):
    """15:40:05 的定版行自身不构成缺陷 (盘后定版豁免该票)。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, late_symbols=("688999.SH",))
    assert inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False) is None


def test_whole_day_late_flush_exemption(tmp_path):
    """整场盘后补写豁免正反例 (12-24 形态)。

    正例: 全部行 ≥ 截止线 → 干净; 反例: 全场补写 + 1 只早窗口残留 →
    该残留照常检出 (晚时间戳行不豁免其他票)。
    """
    late_ts = _ts_ms(DAY, time(20, 14, 15))  # 12-24 实际补写时刻
    rows = [_snap_row(s, DAY, late_ts) for s in _syms("6000", SAMPLE_ROWS)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)
    assert inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False) is None

    # 反例: 同场补写 + 1 只 15:00:05 有成交残留
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    rows.append(_snap_row("688815.SH", DAY, _ts_ms(DAY, time(15, 0, 5))))
    _write_rows(tmp_path, "kline_daily", DAY, rows)
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and set(issue.symbols) == {"688815.SH"}
    assert issue.authoritative_rows == SAMPLE_ROWS  # 晚行计入定版
    assert review_snapshot_exclusions(tmp_path, issue) == {"688815.SH"}


# ── 样本回看与分母下限 (二审建议) ─────────────────────────────────────

def test_broken_prev_day_falls_back_to_earlier_partition(tmp_path):
    """最近更早分区残缺 (5 行) → 取更早分区 (1200 行) 为样本, 降级不受影响。"""
    _write_prev_day(tmp_path, n_auth=5, day=PREV)          # 残缺的昨日
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS, day=PREV2)  # 健康的前日
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None
    assert review_snapshot_exclusions(tmp_path, issue) == {"688815.SH"}


def test_all_earlier_samples_below_floor_block(tmp_path):
    """全部更早分区定版行低于分母下限 → 样本不足为凭, 按无样本拦死。"""
    _write_prev_day(tmp_path, n_auth=5, day=PREV)
    _write_prev_day(tmp_path, n_auth=8, day=PREV2)
    _write_today(tmp_path, n_auth=10, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and set(issue.symbols) == {"688815.SH"}
    # 今日权威 10 行对残缺样本 8 行本可达标, 但样本分母过小 → 拦死
    assert review_snapshot_exclusions(tmp_path, issue) is None


# ── 原有降级判定回归 ─────────────────────────────────────────────────

def test_two_snapshot_symbols_block(tmp_path):
    """复审 P1-1: 恰好一只才降级, 两只即拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=("688815.SH", "688816.SH"))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and len(issue.symbols) == 2
    assert review_snapshot_exclusions(tmp_path, issue) is None


@pytest.mark.parametrize("count", [3, 20, 21, 30])
def test_mixed_partition_with_multiple_residues_blocks(tmp_path, count):
    """权威主体 + N(3/20/21/30) 只残留 → 一律拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=tuple(_syms("6001", count)))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and len(issue.symbols) == count
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_insufficient_authoritative_coverage_blocks(tmp_path):
    """单票残留但权威覆盖不足 (100/1200 < 90%) → 拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=100, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and set(issue.symbols) == {"688815.SH"}
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_coverage_at_threshold_still_degrades(tmp_path):
    """边界: 覆盖率恰为 90% (1080/1200) 仍降级。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=1080, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert review_snapshot_exclusions(tmp_path, issue) == {"688815.SH"}


def test_no_prev_partition_blocks(tmp_path):
    """无可信交易日样本 (首日/孤岛分区) → 不能证明分区完整 → 拦死。"""
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=("688815.SH",))
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_all_snapshot_partition_still_blocks(tmp_path):
    """停机日形态 (整分区快照、无定版行) 降级判定必须返回 None。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    snap_ts = _ts_ms(DAY, time(10, 30))
    rows = [_snap_row(s, DAY, snap_ts) for s in _syms("6000", 5)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)
    issue = inspect_daily_partition(tmp_path, "kline_daily", DAY, deep=False)
    assert issue is not None and issue.kind == "snapshot"
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_direct_issue_without_trusted_rows_blocks(tmp_path):
    # 直接构造: authoritative_rows=0/None 时即使单票也不可降级。
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    for rows in (0, None):
        issue = IntegrityIssue(
            DAY, "kline_daily", "snapshot", symbols=("688815.SH",), authoritative_rows=rows,
        )
        assert review_snapshot_exclusions(tmp_path, issue) is None


def test_unlocatable_snapshot_still_blocks(tmp_path):
    issue = IntegrityIssue(DAY, "kline_daily", "snapshot", symbols=())
    assert review_snapshot_exclusions(tmp_path, issue) is None


@pytest.mark.parametrize("kind", ["missing", "corrupt", "invalid", "unconfirmed"])
def test_non_snapshot_kinds_still_block(tmp_path, kind):
    issue = IntegrityIssue(DAY, "kline_daily", kind, symbols=("688815.SH",))
    assert review_snapshot_exclusions(tmp_path, issue) is None


def test_authoritative_row_makes_partition_clean(tmp_path):
    """修复后的分区形态: 快照票改写为 quote_ts=null 权威行 → 无 issue。"""
    _write_today(tmp_path, n_auth=5, snap_symbols=())
    rows = pl.read_parquet(tmp_path / "kline_daily" / f"date={DAY.isoformat()}" / "part.parquet").to_dicts()
    rows.append(_auth_row("688815.SH", DAY))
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


# ── 席位/资金节剔除 (复审 P1-2) ───────────────────────────────────────

def test_render_capital_excludes_requested_symbols(tmp_path, monkeypatch):
    """被排除票不进资金榜/活跃样本: 排名与统计中不可见。"""
    from app.services import recap_capital

    # 当日资金快照: vendor rank 行 + coverage 行 (symbol 为空须保留)
    day_rows = [
        {"kind": "rank", "symbol": "688815.SH", "stock": "N羲禾", "net": 29.08e8,
         "amount": 55e8, "change": 1.9707, "turnover": 0.757, "source": "牛牛股"},
        {"kind": "rank", "symbol": "600111.SH", "stock": "盛和资源", "net": 7.61e8,
         "amount": 20e8, "change": 0.10, "turnover": 0.055, "source": "牛牛股"},
        {"kind": "coverage_rank", "symbol": None, "stock": None, "net": None,
         "amount": None, "change": None, "turnover": None, "source": None},
    ]
    monkeypatch.setattr(recap_capital, "read_day", lambda root, d: day_rows if d == DAY else [])
    # enriched 成交额: 被排除票排第一
    bars = pl.DataFrame({
        "date": [DAY, DAY], "symbol": ["688815.SH", "600111.SH"], "amount": [55e8, 20e8],
    })
    monkeypatch.setattr(recap_capital, "_bars", lambda root, d, cols: bars)
    monkeypatch.setattr(recap_capital, "_industry_returns", lambda *a, **k: {})

    names = {"688815.SH": "羲禾科技", "600111.SH": "盛和资源"}
    text = recap_capital.render_capital(
        tmp_path, DAY, [DAY], {}, set(), names,
        exclude_symbols=frozenset({"688815.SH"}),
    )
    assert "N羲禾" not in text and "688815" not in text
    assert "盛和资源" in text
    # coverage 行保留 → 榜面齐缺标记不受过滤影响
    assert "净流入" in text


def test_build_section_passes_exclusion_to_symbols(tmp_path, monkeypatch):
    """build_section 从追踪标的集合剔除被排除票, 并透传给 render_capital。"""
    from app.services import recap_seats

    seen: dict = {}

    def fake_public_symbols(data_dir, target):
        return {"688815.SH", "600111.SH"}

    def fake_render(*args, **kwargs):
        seen["render_symbols"] = args[3]
        return "## 游资席位追踪\n\n(fake seats)"

    def fake_capital(root, day, dates, lhbs, symbols, names, exclude_symbols=None):
        seen["capital_symbols"] = symbols
        seen["capital_exclude"] = exclude_symbols
        return ""

    monkeypatch.setattr(recap_seats, "_public_symbols", fake_public_symbols)
    monkeypatch.setattr(recap_seats, "render", fake_render)
    monkeypatch.setattr(recap_seats, "render_capital", fake_capital)
    monkeypatch.setattr(recap_seats, "_local_trading_days", lambda root: [])
    monkeypatch.setattr(
        recap_seats.ExtConfigStore, "get", lambda self, cid: SimpleNamespace(pull=None),
    )
    monkeypatch.setattr(recap_seats, "_missing_status", lambda config, day: "缺")

    repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path), get_name_map=lambda s: {})
    recap_seats.build_section(repo, DAY, None, exclude_symbols=frozenset({"688815.SH"}))

    assert seen["render_symbols"] == {"600111.SH"}
    assert seen["capital_symbols"] == {"600111.SH"}
    assert seen["capital_exclude"] == frozenset({"688815.SH"})


# ── 门控直测: _publish_review_inputs 的降级放行 (周一 15:41 防复发演练) ──

def _degrade_repo(tmp_path, latest_enriched=DAY):
    return SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        latest_enriched_date=lambda: latest_enriched,
        invalidate_enriched_asset=lambda *_: None,
    )


async def _publish_and_collect(monkeypatch, tmp_path, *, latest_enriched=DAY, patch_rearm=True):
    from app.jobs import daily_pipeline

    repo = _degrade_repo(tmp_path, latest_enriched=latest_enriched)
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 25, 15, 45))
    if patch_rearm:
        monkeypatch.setattr(daily_pipeline, "_rearm_scheduled_review_if_due", lambda *a: None)
    daily_pipeline._publish_review_inputs(repo, DAY, require_index=False)
    await asyncio.sleep(0.05)  # call_soon_threadsafe 投递
    return inputs


@pytest.mark.asyncio
async def test_publish_inputs_degrades_mixed_timestamp_single_residue(monkeypatch, tmp_path):
    """二审 P1 门控实弹: 1 行晚定版 + 1 只早窗口残留 → 发布且排除集非空。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(
        tmp_path, n_auth=SAMPLE_ROWS,
        snap_symbols=("688815.SH",), late_symbols=("688999.SH",),
    )
    inputs = await _publish_and_collect(monkeypatch, tmp_path)
    assert inputs.ready.is_set(), "单票残留不应被晚定版行掩盖而误判干净或拦死"
    assert set(inputs.excluded) == {"688815.SH"}
    assert "缺少权威日K" in inputs.excluded["688815.SH"]


@pytest.mark.asyncio
async def test_publish_inputs_blocks_mixed_timestamp_two_residues(monkeypatch, tmp_path):
    """二审 P1 门控实弹: 1 行晚定版 + 2 只早窗口残留 → 拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(
        tmp_path, n_auth=SAMPLE_ROWS,
        snap_symbols=("688815.SH", "688816.SH"), late_symbols=("688999.SH",),
    )
    inputs = await _publish_and_collect(monkeypatch, tmp_path)
    assert not inputs.ready.is_set()


@pytest.mark.asyncio
async def test_publish_inputs_blocks_insufficient_coverage(monkeypatch, tmp_path):
    """单票残留但权威覆盖不足 → 拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=100, snap_symbols=("688815.SH",))
    inputs = await _publish_and_collect(monkeypatch, tmp_path)
    assert not inputs.ready.is_set()


@pytest.mark.asyncio
async def test_publish_inputs_still_blocks_for_whole_snapshot_partition(monkeypatch, tmp_path):
    """停机日形态 (整分区快照、无定版行) 门控必须继续拦死。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    snap_ts = _ts_ms(DAY, time(10, 30))
    rows = [_snap_row(s, DAY, snap_ts) for s in _syms("6000", 5)]
    _write_rows(tmp_path, "kline_daily", DAY, rows)
    inputs = await _publish_and_collect(monkeypatch, tmp_path)
    assert not inputs.ready.is_set()


@pytest.mark.asyncio
async def test_publish_inputs_still_blocks_when_enriched_lags(monkeypatch, tmp_path):
    """latest_enriched 落后于当日: 与残留无关, 仍拦死 (原行为锁定)。"""
    _write_prev_day(tmp_path, n_auth=SAMPLE_ROWS)
    _write_today(tmp_path, n_auth=SAMPLE_ROWS, snap_symbols=())
    inputs = await _publish_and_collect(
        monkeypatch, tmp_path, latest_enriched=date(2026, 12, 24),
    )
    assert not inputs.ready.is_set()


# ── 全链路: _run_scheduled_review 生成 + 归档 (复审 P2-2) ─────────────

@pytest.mark.asyncio
async def test_scheduled_review_full_chain_applies_exclusions(monkeypatch, tmp_path):
    """真实调度链: 排除集贯穿 模型流 → 席位/资金节 → 归档正文数据说明。"""
    from app.jobs import daily_pipeline

    stream_kwargs: dict = {}
    seats_kwargs: dict = {}
    archived: list = []

    async def fake_stream(repo, quote, depth, as_of, *, exclude_symbols=None):
        stream_kwargs["exclude_symbols"] = exclude_symbols
        yield json.dumps({"type": "meta", "as_of": as_of.isoformat(),
                          "emotion_score": 28, "emotion_label": "冰点", "summary": "s"})
        yield json.dumps({"type": "delta", "content": "### 1. 定调\n正文。"})
        yield json.dumps({"type": "done"})

    def fake_build_section(repo, as_of, previous, exclude_symbols=None):
        seats_kwargs["exclude_symbols"] = exclude_symbols
        return "## 游资席位追踪\n\n(fake 席位/资金节)"

    monkeypatch.setattr("app.secrets_store.get_ai_key", lambda: "sk-test")
    monkeypatch.setattr("app.services.market_recap.recap_market_stream", fake_stream)
    monkeypatch.setattr("app.services.recap_seats.build_section", fake_build_section)
    monkeypatch.setattr("app.services.market_recap_reports.list_reports", lambda: [])
    monkeypatch.setattr(
        "app.services.market_recap_reports.save_report",
        lambda d: archived.append(d) or {"id": "r1"},
    )
    monkeypatch.setattr(daily_pipeline, "_maybe_push_review", lambda content, meta: None)

    repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path))
    excluded = {"688815.SH": "缺少权威日K（当日仅实时快照行），已排除出复盘统计"}
    await daily_pipeline._run_scheduled_review(repo, DAY, excluded)

    # 排除集到达模型流与席位/资金节
    assert stream_kwargs["exclude_symbols"] == frozenset({"688815.SH"})
    assert seats_kwargs["exclude_symbols"] == frozenset({"688815.SH"})
    # 归档正文: 正文 + 席位节 + 数据说明 (含剔除范围与公开披露口径区分)
    assert len(archived) == 1
    content = archived[0]["content"]
    assert archived[0]["scheduled"] is True
    assert "### 1. 定调" in content and "游资席位追踪" in content
    assert "## 数据说明" in content
    assert "688815.SH" in content and "缺少权威日K" in content
    assert "席位、资金、大宗等统计均已剔除" in content
    assert "交易所公开披露口径" in content
