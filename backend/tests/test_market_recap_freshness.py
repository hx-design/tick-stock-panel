from __future__ import annotations

import asyncio
import json
from datetime import date, datetime
from types import SimpleNamespace

import polars as pl
import pytest

from app.jobs import daily_pipeline
from app.services import market_overview_builder, market_recap

DAY = date(2026, 12, 11)
PREVIOUS = date(2026, 12, 10)


@pytest.mark.asyncio
async def test_cron_waits_for_same_day_input_publication(monkeypatch):
    repo = object()
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 15, 45))
    monkeypatch.setattr(daily_pipeline._prefs, "get_review_schedule",
                        lambda: {"enabled": True, "hour": 15, "minute": 40})
    generated = []

    async def generate(repo_arg, day, excluded=None):
        generated.append((repo_arg, day))

    monkeypatch.setattr(daily_pipeline, "_run_scheduled_review", generate)
    inputs.publish(PREVIOUS)
    scheduled = asyncio.create_task(daily_pipeline._scheduled_review_at(repo))
    await asyncio.sleep(0)
    assert not scheduled.done()
    assert not generated
    inputs.publish(DAY)
    await scheduled
    assert generated == [(repo, DAY)]


@pytest.mark.asyncio
async def test_cron_times_out_without_publishing_old_data(monkeypatch):
    repo = object()
    monkeypatch.setattr(daily_pipeline, "_review_inputs", daily_pipeline._ReviewInputs(repo))
    monkeypatch.setattr(daily_pipeline, "_REVIEW_WAIT_SECONDS", 0)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)

    async def generate(*_):
        pytest.fail("没有当日输入不应生成复盘")

    monkeypatch.setattr(daily_pipeline, "_run_scheduled_review", generate)
    await daily_pipeline._scheduled_review_at(repo)


@pytest.mark.asyncio
async def test_late_inputs_rearm_review_after_cron_gave_up(monkeypatch):
    """回归 12-21 验收③: 到点任务超时跳过后, 管道重试成功发布输入要能补生成当日归档。"""
    repo = object()
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 18, 45))
    monkeypatch.setattr(daily_pipeline._prefs, "get_review_schedule",
                        lambda: {"enabled": True, "hour": 15, "minute": 40})
    generated = []

    async def generate(repo_arg, day, excluded=None):
        generated.append((repo_arg, day))

    monkeypatch.setattr(daily_pipeline, "_run_scheduled_review", generate)

    # 15:40 的到点任务已超时跳过 (未认领生成权); 18:45 输入晚到 → 补触发一次
    daily_pipeline._rearm_scheduled_review_if_due(repo, DAY)
    await asyncio.sleep(0)
    assert generated == [(repo, DAY)]

    # 同日输入再次发布不重复生成 (claim 已消耗)
    daily_pipeline._rearm_scheduled_review_if_due(repo, DAY)
    await asyncio.sleep(0)
    assert generated == [(repo, DAY)]


@pytest.mark.asyncio
async def test_rearm_before_schedule_time_or_disabled_stays_silent(monkeypatch):
    repo = object()
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)

    async def generate(*_):
        pytest.fail("定时点未到或复盘关闭时不应补触发")

    monkeypatch.setattr(daily_pipeline, "_run_scheduled_review", generate)
    # 定时点未到 (15:36 < 15:40): 交给原 cron
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 15, 36))
    monkeypatch.setattr(daily_pipeline._prefs, "get_review_schedule",
                        lambda: {"enabled": True, "hour": 15, "minute": 40})
    daily_pipeline._rearm_scheduled_review_if_due(repo, DAY)
    await asyncio.sleep(0)
    # 复盘关闭: 不补触发
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 18, 45))
    monkeypatch.setattr(daily_pipeline._prefs, "get_review_schedule",
                        lambda: {"enabled": False, "hour": 15, "minute": 40})
    daily_pipeline._rearm_scheduled_review_if_due(repo, DAY)
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_waiting_cron_and_late_publish_generate_only_once(monkeypatch):
    """到点任务仍在等待输入时输入发布: 等待方与补跑方只有一个真正生成。"""
    repo = object()
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 15, 41))
    monkeypatch.setattr(daily_pipeline._prefs, "get_review_schedule",
                        lambda: {"enabled": True, "hour": 15, "minute": 40})
    generated = []

    async def generate(repo_arg, day, excluded=None):
        generated.append((repo_arg, day))

    monkeypatch.setattr(daily_pipeline, "_run_scheduled_review", generate)

    scheduled = asyncio.create_task(daily_pipeline._scheduled_review_at(repo))
    await asyncio.sleep(0)
    assert not scheduled.done() and not generated
    # 管道线程发布输入: publish 唤醒等待方, rearm 同时竞争认领
    inputs.loop.call_soon_threadsafe(inputs.publish, DAY)
    inputs.loop.call_soon_threadsafe(daily_pipeline._rearm_scheduled_review_if_due, repo, DAY)
    await scheduled
    await asyncio.sleep(0)
    assert generated == [(repo, DAY)]


@pytest.mark.asyncio
async def test_stream_retry_never_archives_truncated_or_wrong_day_content(monkeypatch):
    attempts = []

    async def stream(repo, quote, depth, day, exclude_symbols=None):
        attempts.append(day)
        n = len(attempts)
        yield json.dumps({"type": "meta", "as_of": str(PREVIOUS if n == 2 else day)})
        yield json.dumps({"type": "delta", "content": f"attempt {n}"})
        yield json.dumps({"type": "done" if n == 2 else "error"})

    async def skip_delay(*_):
        pass

    monkeypatch.setattr(market_recap, "recap_market_stream", stream)
    monkeypatch.setattr(asyncio, "sleep", skip_delay)
    content, _ = await daily_pipeline._stream_review_with_retry(None, None, None, DAY)
    assert attempts == [DAY, DAY, DAY]
    assert content == ""


def test_limit_counts_tiers_and_depth_use_the_same_symbols(tmp_path, monkeypatch):
    rows = [
        {"symbol": "000001.SZ", "raw_close": 11.0, "raw_high": 11.0, "consecutive_limit_ups": 3},
        {"symbol": "000002.SZ", "raw_close": 11.0, "raw_high": 11.0, "consecutive_limit_ups": 0},
        {"symbol": "000003.SZ", "raw_close": 10.0, "raw_high": 11.0, "consecutive_limit_ups": 0},
    ]
    df = pl.DataFrame(rows).with_columns(
        pl.lit(10.995).alias("limit_up_price"),
        pl.lit(1e8).alias("amount"),
    )
    monkeypatch.setattr(market_overview_builder.ScreenerService, "_load_enriched_for_date", lambda *_: df)
    repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path), execute_all=lambda *_: [])
    depth = SimpleNamespace(
        get_sealed_map=lambda day, is_down: {} if is_down else {
            "000001.SZ": {"sealed": False},
            "000003.SZ": {"sealed": False},
            "000004.SZ": {"sealed": False},
        },
        is_sealed_ready=lambda day: True,
    )
    limits = market_overview_builder.build_market_overview(repo, None, depth, DAY)["limit"]
    assert (limits["limit_up"], limits["broken"], limits["fake_up"], limits["max_boards"]) == (1, 2, 1, 1)
    assert [(x["boards"], x["count"]) for x in limits["tiers"]] == [(1, 1)]
    assert limits["seal_rate"] == pytest.approx(100 / 3)


def test_prompt_supplies_previous_session_and_market_amounts():
    overview = {
        "as_of": str(DAY),
        "amount": {"total": 120e8},
        "emotion": {"score": 55},
        "indices": [{"name": "上证指数", "last_price": 101, "high": 102, "low": 99, "amount": 70e8}],
        "industry_rank": {"leading": [{"name": "电力", "amount": 5e8, "avg_pct": 0.0123}]},
    }
    previous = {"as_of": str(PREVIOUS), "amount": {"total": 100e8}, "emotion": {"score": 60}}
    prompt = market_recap._build_user_prompt(overview, [], "", previous=previous)
    assert "2026-12-10" in prompt and "+20.00 亿元" in prompt and "-5 分" in prompt
    assert "日内高/低 102.00/99.00，成交额 70.00 亿元" in prompt
    assert "电力(+1.23%" in prompt and "成分股成交额 5.00 亿元" in prompt


def test_index_block_uses_only_bars_from_requested_date():
    def read(sql, params):
        assert params[-2:] == [DAY, DAY]
        return [
            ("000001.SH", DAY, 101, 100, 102, 99, 70e8),
            ("399001.SZ", PREVIOUS, 200, 199, 205, 180, 80e8),
        ]

    indices = market_overview_builder._index_quotes(SimpleNamespace(execute_all=read), None, DAY)
    assert (indices[0]["change_pct"], indices[0]["high"], indices[0]["amount"]) == (1, 102, 70e8)
    assert indices[1]["last_price"] is None and indices[1]["amount"] is None


@pytest.mark.asyncio
async def test_publish_review_inputs_accepts_bj_post_close_alongside_authoritative_sh_sz(
    tmp_path, monkeypatch,
):
    """回归 2026-12-14: eltdx_rpc 覆盖沪深权威行后，北交所 15:00:02 定版不得阻塞定时复盘发布。"""
    from app.market_time import CN_TZ

    part = tmp_path / "kline_daily" / f"date={DAY.isoformat()}"
    part.mkdir(parents=True)
    bj_ts = int(datetime(2026, 12, 11, 15, 0, 2, tzinfo=CN_TZ).timestamp() * 1000)
    pl.DataFrame({
        "symbol": ["600001.SH", "000001.SZ", "920000.BJ"],
        "date": [DAY] * 3,
        "open": [10.0, 12.0, 8.0],
        "high": [10.2, 12.2, 8.2],
        "low": [9.9, 11.9, 7.9],
        "close": [10.1, 12.1, 8.1],
        "volume": [1000.0, 2000.0, 500.0],
        "amount": [10100.0, 24200.0, 4050.0],
        "quote_ts": [None, None, bj_ts],
    }).write_parquet(part / "part.parquet")

    invalidated = []
    repo = SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        latest_enriched_date=lambda: DAY,
        invalidate_enriched_asset=lambda asset: invalidated.append(asset),
    )
    inputs = daily_pipeline._ReviewInputs(repo)
    monkeypatch.setattr(daily_pipeline, "_review_inputs", inputs)
    monkeypatch.setattr(daily_pipeline, "cn_today", lambda: DAY)
    monkeypatch.setattr(daily_pipeline, "cn_now", lambda: datetime(2026, 12, 11, 15, 36, 43))

    daily_pipeline._publish_review_inputs(repo, DAY, require_index=True)
    await asyncio.sleep(0)
    assert inputs.day == DAY
    assert inputs.ready.is_set()
    assert invalidated == ["stock"]
