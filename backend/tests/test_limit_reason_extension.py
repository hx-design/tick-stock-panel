"""ext_limit_reason (个股真实涨停题材催化库) 扩展与回补单元测试。

覆盖：
- 板数解析边界（首板 / N天M板 / N连板 / 空值与异常文本）
- kanpanba HTML 解析、日期一致性防污染、同日多题材去重合并、无效原因过滤
- HTTP 404 不重试、5xx/超时重试恢复与耗尽报错
- 扩展发现注册、默认关闭配置 (16:00-21:00 交易日窗口)、重启不覆盖用户配置
- 非交易日/未收盘/已落盘幂等跳过与 force_refresh
- FastAPI 端到端: /collectors 元数据、/pull/run 幂等写入、/backfill 交易日历回补与幂等、
  不支持回补的采集器 (supports_backfill=False) 400 拒绝
- CLI/函数 dry-run 零落盘保证
"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import polars as pl
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.ext_data import router as ext_router
from app.custom import auction_scan, limit_reason
from app.extensions.contracts import (
    BACKEND_EXTENSION_API_VERSION,
    ExtCollectorContext,
    ExtensionContext,
)
from app.extensions.loader import configure_backend_extensions, start_backend_extensions
from app.market_time import CN_TZ
from app.services.ext_data import ExtConfig, ExtConfigStore, ExtField, PullConfig

SAMPLE_HTML_2026_12_23 = """<!doctype html>
<html><body>
<h1>2026年12月23日 A股涨停板复盘</h1>
<h2>量子科技 2 只</h2>
<table>
  <tr><th>股票</th><th>板数</th><th>首封</th><th>状态</th><th>涨停原因</th></tr>
  <tr>
    <td><a href="/stock/002017">东信和平</a> <small>002017</small></td>
    <td>2天2板</td>
    <td>09:58</td>
    <td>封板</td>
    <td>后量子密码 + 数字身份安全 + 央企</td>
  </tr>
  <tr>
    <td><a href="/stock/002104">恒宝股份</a> <small>002104</small></td>
    <td>4天3板</td>
    <td>09:25</td>
    <td>封板</td>
    <td>量子科技 + 数字货币 + 数据安全 + 量子SIM</td>
  </tr>
</table>
<h2>AI算力 3 只</h2>
<table>
  <tr><th>股票</th><th>板数</th><th>首封</th><th>状态</th><th>涨停原因</th></tr>
  <tr>
    <td><a href="/stock/002197">证通电子</a> <small>002197</small></td>
    <td>首板</td>
    <td>09:38</td>
    <td>封板</td>
    <td>IDC及云计算 + 算力租赁 + 金融支付安全</td>
  </tr>
  <tr>
    <td><a href="/stock/603106">恒银科技</a> <small>603106</small></td>
    <td>首板</td>
    <td>10:15</td>
    <td>炸板</td>
    <td>AI金融应用 + 金融信创 + 智能终端</td>
  </tr>
  <tr>
    <td><a href="/stock/300056">中创环保</a> <small>300056</small></td>
    <td>首板</td>
    <td>13:12</td>
    <td>封板</td>
    <td>-</td>
  </tr>
</table>
<h2>数据安全 1 只</h2>
<table>
  <tr><th>股票</th><th>板数</th><th>首封</th><th>状态</th><th>涨停原因</th></tr>
  <tr>
    <td><a href="/stock/002104">恒宝股份</a> <small>002104</small></td>
    <td>4天3板</td>
    <td>09:25</td>
    <td>炸板</td>
    <td>数据安全</td>
  </tr>
</table>
<h2>非原因汇总表 1 只</h2>
<table>
  <tr><th>股票</th><th>涨幅</th></tr>
  <tr><td>忽略</td><td>10%</td></tr>
</table>
</body></html>
"""


def _seed_kline_daily_days(data_dir: Path, days: list[date]) -> None:
    for d in days:
        out = data_dir / "kline_daily" / f"date={d.isoformat()}"
        out.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(
            [{"symbol": "002017.SZ", "date": d, "close": 20.0, "volume": 1000.0}]
        ).write_parquet(out / "part.parquet")


# ── 1. 纯函数: 板数解析 & HTML 解析 & 去重 & 日期防污染 ─────────────────────

def test_parse_boards_variants():
    assert limit_reason.parse_board_counts("首板") == (1, 1)
    assert limit_reason.parse_board_counts("2天2板") == (2, 2)
    # 4天3板 为非连续涨停：连板数必须为 None，累计板数为 3
    assert limit_reason.parse_board_counts("4天3板") == (None, 3)
    assert limit_reason.parse_board_counts("8天4板") == (None, 4)
    assert limit_reason.parse_board_counts("2天3板") == (None, None)
    assert limit_reason.parse_board_counts("5连板") == (5, 5)
    assert limit_reason.parse_board_counts("3板") == (3, 3)
    assert limit_reason.parse_board_counts("-") == (None, None)

    assert limit_reason.parse_boards("首板") == 1
    assert limit_reason.parse_boards("2天2板") == 2
    assert limit_reason.parse_boards("4天3板") is None
    assert limit_reason.parse_boards("5连板") == 5
    assert limit_reason.parse_boards("3板") == 3
    assert limit_reason.parse_boards("-") is None
    assert limit_reason.parse_boards("未知") is None
    assert limit_reason.parse_boards("") is None
    assert limit_reason.parse_boards(None) is None


def test_parse_kanpanba_html_dedup_and_validation():
    rows = limit_reason.parse_kanpanba_html(
        SAMPLE_HTML_2026_12_23,
        date(2026, 12, 23),
        code_lookup={"002017": "002017.SZ", "002104": "002104.SZ"},
        name_map={"002197.SZ": "证通电子(维表)"},
        collected_at="2026-12-23T17:00:00+08:00",
    )
    by_sym = {r["symbol"]: r for r in rows}
    # 300056 原因 '-' 应过滤，002104 重复出现应合并为一条
    assert set(by_sym) == {"002017.SZ", "002104.SZ", "002197.SZ", "603106.SH"}

    hb = by_sym["002104.SZ"]
    assert hb["date"] == "2026-12-23"
    assert hb["theme"] == "量子科技/数据安全"
    assert hb["status"] == "封板"  # 封板优先于重复项中的炸板
    assert hb["boards"] is None    # 4天3板 非连续涨停，连板数置空
    assert hb["total_boards"] == 3
    assert hb["board_text"] == "4天3板"
    assert "量子SIM" in hb["reason"]
    assert hb["source"] == "kanpanba"
    assert hb["source_url"] == "https://www.kanpanba.com/limit/2026-12-23"
    assert hb["collected_at"] == "2026-12-23T17:00:00+08:00"

    dx = by_sym["002017.SZ"]
    assert dx["boards"] == 2       # 2天2板 确认连续 2 连板
    assert dx["total_boards"] == 2

    zt = by_sym["002197.SZ"]
    assert zt["name"] == "证通电子(维表)"
    assert zt["theme"] == "AI算力"
    assert zt["boards"] == 1
    assert zt["first_limit_time"] == "09:38"

    hy = by_sym["603106.SH"]
    assert hy["status"] == "炸板"


def test_parse_kanpanba_html_rejects_mismatched_date():
    # 页面是 2026-12-23，但请求目标日是 2026-12-24 -> 必须拒收返回空
    rows = limit_reason.parse_kanpanba_html(
        SAMPLE_HTML_2026_12_23,
        date(2026, 12, 24),
    )
    assert rows == []


# ── 2. HTTP 拉取: 404 不重试 / 503 重试成功 / 耗尽报错 ─────────────────────────

def test_fetch_kanpanba_404_returns_none_without_retry():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(404, text="Not Found")

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        html, url = limit_reason.fetch_kanpanba_html(
            date(2026, 12, 20), max_retries=3, retry_backoff_seconds=0.0, client=client,
        )
    assert html is None
    assert url.endswith("/2026-12-20")
    assert calls["n"] == 1


def test_fetch_kanpanba_retries_transient_503_then_succeeds():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 2:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, text=SAMPLE_HTML_2026_12_23)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        html, _ = limit_reason.fetch_kanpanba_html(
            date(2026, 12, 23), max_retries=3, retry_backoff_seconds=0.0, client=client,
        )
    assert html is not None and "东信和平" in html
    assert calls["n"] == 2


def test_fetch_kanpanba_raises_after_retry_exhausted():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        raise httpx.ReadTimeout("timed out")

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        pytest.raises(RuntimeError, match="重试 2 次"),
    ):
        limit_reason.fetch_kanpanba_html(
            date(2026, 12, 23), max_retries=2, retry_backoff_seconds=0.0, client=client,
        )
    assert calls["n"] == 2


# ── 3. 扩展发现、默认关闭配置、重启不覆盖 ────────────────────────────────────

def test_extension_loads_and_seeds_disabled_post_close_config(tmp_path):
    app = FastAPI()
    registry, errors = configure_backend_extensions(app)
    assert not any("limit_reason" in e.module for e in errors)
    assert limit_reason.EXTENSION_ID in registry.extension_ids()
    reg_item = registry.get_ext_collector(limit_reason.COLLECTOR_ID)
    assert reg_item is not None
    assert reg_item.implementation.supports_backfill is True

    ctx = ExtensionContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        repository=SimpleNamespace(get_name_map=lambda _s=None: {}),
    )
    start_backend_extensions(ctx, registry)

    store = ExtConfigStore(tmp_path)
    cfg = store.get(limit_reason.EXT_CONFIG_ID)
    assert cfg is not None
    assert cfg.mode == "timeseries"
    assert cfg.pull is not None
    assert cfg.pull.enabled is False
    assert cfg.pull.collector == limit_reason.COLLECTOR_ID
    assert cfg.pull.time_window_start == "16:00"
    assert cfg.pull.time_window_end == "21:00"
    assert cfg.pull.schedule_trading_only is True
    field_names = {f.name for f in cfg.fields}
    assert {"date", "name", "theme", "reason", "boards", "source", "source_url", "collected_at"} <= field_names

    # 用户启用后重启不得覆盖
    cfg.pull.enabled = True
    store.upsert(cfg)
    start_backend_extensions(ctx, registry)
    assert store.get(limit_reason.EXT_CONFIG_ID).pull.enabled is True


# ── 4. 非交易日 / 未收盘 / 已落盘幂等跳过 ───────────────────────────────────

def test_collector_skips_weekend_holiday_and_pre_close(tmp_path, monkeypatch):
    collector = limit_reason.LimitReasonCollector()
    called = {"n": 0}

    def fail_if_called(*_a, **_kw):
        called["n"] += 1
        raise AssertionError("should not fetch network on skipped day")

    monkeypatch.setattr(limit_reason, "fetch_kanpanba_html", fail_if_called)

    # 周日
    res_weekend = collector.collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 20),
        config_id=limit_reason.EXT_CONFIG_ID,
    ))
    assert res_weekend.skipped_reason and "非交易日" in res_weekend.skipped_reason

    # 公告休市工作日
    monkeypatch.setattr(limit_reason, "announced_weekday_closures", lambda: frozenset({date(2026, 5, 1)}))
    res_hol = collector.collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 5, 1),
        config_id=limit_reason.EXT_CONFIG_ID,
    ))
    assert res_hol.skipped_reason and "非交易日" in res_hol.skipped_reason

    # 当日未收盘 (14:30)
    monkeypatch.setattr(limit_reason, "cn_today", lambda: date(2026, 12, 23))
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 23, 14, 30, tzinfo=CN_TZ))
    res_pre = collector.collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 23),
        config_id=limit_reason.EXT_CONFIG_ID,
    ))
    assert res_pre.skipped_reason and "尚未收盘" in res_pre.skipped_reason
    assert called["n"] == 0


# ── 5. 端到端 API: /collectors + /pull/run + /backfill + 幂等 ────────────────

def test_e2e_api_pull_run_and_collector_backfill(tmp_path, monkeypatch):
    d1, d2 = date(2026, 12, 22), date(2026, 12, 23)
    _seed_kline_daily_days(tmp_path, [d1, d2])

    html_d1 = SAMPLE_HTML_2026_12_23.replace("2026年12月23日", "2026年12月22日")
    pages = {d1: html_d1, d2: SAMPLE_HTML_2026_12_23}
    fetch_log: list[date] = []

    def fake_fetch(target_date: date, **_kw):
        fetch_log.append(target_date)
        return pages.get(target_date), f"https://www.kanpanba.com/limit/{target_date.isoformat()}"

    monkeypatch.setattr(limit_reason, "fetch_kanpanba_html", fake_fetch)
    monkeypatch.setattr(limit_reason, "cn_today", lambda: d2)
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 23, 17, 30, tzinfo=CN_TZ))

    from app.services import ext_pull

    monkeypatch.setattr(ext_pull, "cn_today", lambda: d2)
    monkeypatch.setattr(ext_pull, "_BACKFILL_DAY_INTERVAL_S", 0.0)

    app = FastAPI()
    app.include_router(ext_router)
    registry, _ = configure_backend_extensions(app)
    repo = SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        refresh_views=lambda: None,
        clear_cache=lambda: None,
        get_name_map=lambda _s=None: {"002017.SZ": "东信和平", "002104.SZ": "恒宝股份"},
    )
    app.state.extension_registry = registry
    app.state.repo = repo
    start_backend_extensions(
        ExtensionContext(BACKEND_EXTENSION_API_VERSION, tmp_path, repo),
        registry,
    )

    client = TestClient(app)

    # /collectors 暴露 supports_backfill=True
    collectors = client.get("/api/ext-data/collectors").json()["items"]
    by_id = {c["id"]: c for c in collectors}
    assert by_id[limit_reason.COLLECTOR_ID]["supports_backfill"] is True
    assert by_id[auction_scan.COLLECTOR_ID]["supports_backfill"] is False

    # auction_scan 不支持回补 -> 400 拒绝
    bad_bf = client.post(
        f"/api/ext-data/{auction_scan.EXT_CONFIG_ID}/backfill?start=2026-12-22&end=2026-12-23"
    )
    assert bad_bf.status_code == 400
    assert "不支持历史回补" in bad_bf.json()["detail"]

    # 手动拉取当日 (2026-12-23)
    r_run = client.post(f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/pull/run")
    assert r_run.status_code == 200
    assert r_run.json()["rows"] == 4

    # 同日再次触发 -> 幂等跳过，不发网络请求
    r_run2 = client.post(f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/pull/run")
    assert r_run2.status_code == 200
    assert r_run2.json()["status"] == "skipped"
    assert fetch_log == [d2]

    # /backfill 回补 12-22 ~ 12-23 -> 跳过已有 12-23，只补 12-22
    r_bf = client.post(
        f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/backfill?start=2026-12-22&end=2026-12-23"
    )
    assert r_bf.status_code == 200
    bf = r_bf.json()
    assert bf["total_days"] == 2
    assert bf["fetched"] == 1
    assert bf["skipped_existing"] == 1
    assert bf["rows_written"] == 4
    assert bf["failed"] == []
    assert fetch_log == [d2, d1]

    # 再次回补 -> 全部跳过
    r_bf2 = client.post(
        f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/backfill?start=2026-12-22&end=2026-12-23"
    )
    assert r_bf2.status_code == 200
    assert r_bf2.json()["skipped_existing"] == 2
    assert r_bf2.json()["fetched"] == 0


# ── 6. dry-run 零落盘验证 ───────────────────────────────────────────────────

def test_backfill_limit_reason_dry_run_writes_nothing(tmp_path, monkeypatch):
    d = date(2026, 12, 23)
    monkeypatch.setattr(
        limit_reason,
        "fetch_kanpanba_html",
        lambda target_date, **_kw: (SAMPLE_HTML_2026_12_23, f"https://www.kanpanba.com/limit/{target_date}"),
    )
    monkeypatch.setattr(limit_reason, "cn_today", lambda: d)
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 23, 18, 0, tzinfo=CN_TZ))

    summary = limit_reason.backfill_limit_reason(
        tmp_path, dates=[d], dry_run=True, interval_seconds=0.0,
    )
    assert summary["dry_run"] is True
    assert summary["fetched"] == 1
    assert summary["rows_written"] == 4
    assert not (tmp_path / "ext_data").exists()


# ── 7. P0 回归: 不兼容配置冲突保护（无 --force 拒绝覆盖，--force 显式替换）────

def test_backfill_rejects_incompatible_existing_config_unless_forced(tmp_path, monkeypatch):
    d = date(2026, 12, 23)
    store = ExtConfigStore(tmp_path)
    # 预先存在同名 snapshot 配置（模式/采集器/字段均不兼容）
    store.create(ExtConfig(
        id=limit_reason.EXT_CONFIG_ID,
        label="用户自有快照表",
        mode="snapshot",
        fields=[ExtField("note", "string", "备注")],
        pull=PullConfig(url="https://custom.example/data", enabled=True),
    ))
    monkeypatch.setattr(
        limit_reason,
        "fetch_kanpanba_html",
        lambda target_date, **_kw: (SAMPLE_HTML_2026_12_23, f"https://www.kanpanba.com/limit/{target_date}"),
    )
    monkeypatch.setattr(limit_reason, "cn_today", lambda: d)
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 23, 18, 0, tzinfo=CN_TZ))

    with pytest.raises(ValueError, match="不兼容"):
        limit_reason.backfill_limit_reason(tmp_path, dates=[d], force=False, interval_seconds=0.0)

    # 原配置完好无损，未被覆盖
    preserved = store.get(limit_reason.EXT_CONFIG_ID)
    assert preserved is not None
    assert preserved.mode == "snapshot"
    assert preserved.label == "用户自有快照表"

    # CLI 无 --force 同样拒绝并返回非零退出码
    rc = limit_reason._cli(["--data-dir", str(tmp_path), "--dates", "2026-12-23"])
    assert rc == 2
    assert store.get(limit_reason.EXT_CONFIG_ID).mode == "snapshot"

    # 显式 --force 才允许替换并落盘
    res = limit_reason.backfill_limit_reason(tmp_path, dates=[d], force=True, interval_seconds=0.0)
    assert res["fetched"] == 1
    assert res["rows_written"] == 4
    replaced = store.get(limit_reason.EXT_CONFIG_ID)
    assert replaced is not None
    assert replaced.mode == "timeseries"
    assert replaced.pull is not None and replaced.pull.collector == limit_reason.COLLECTOR_ID


# ── 8. P1 回归: days 边界校验（0 / 负数 / 超上限直接拒收）─────────────────────

def test_days_bounds_rejected_in_resolver_and_cli(tmp_path):
    days = [date(2026, 12, 18), date(2026, 12, 21), date(2026, 12, 22), date(2026, 12, 23)]
    _seed_kline_daily_days(tmp_path, days)

    for bad in (0, -1, -20, 61, 100):
        with pytest.raises(ValueError, match="days 参数非法"):
            limit_reason.resolve_recent_trading_days(tmp_path, count=bad)
        with pytest.raises(SystemExit) as exc_info:
            limit_reason._cli(["--data-dir", str(tmp_path), "--days", str(bad), "--dry-run"])
        assert exc_info.value.code == 2

    assert limit_reason.resolve_recent_trading_days(tmp_path, count=1, end_date=date(2026, 12, 23)) == [
        date(2026, 12, 23)
    ]
    assert len(limit_reason.resolve_recent_trading_days(tmp_path, count=3, end_date=date(2026, 12, 23))) == 3


# ── 9. P1 回归: 连续 HTTP 429 熔断（CLI 回补与 ext_pull 采集器回补双覆盖）──────

def test_fetch_429_raises_rate_limit_error_and_backfill_circuit_breaks(tmp_path, monkeypatch):
    # 9a. fetch_kanpanba_html 429 重试耗尽抛出 RateLimitError(status_code=429)
    def handler_429(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, text="Too Many Requests")

    with (
        httpx.Client(transport=httpx.MockTransport(handler_429)) as client,
        pytest.raises(limit_reason.RateLimitError) as exc_info,
    ):
        limit_reason.fetch_kanpanba_html(
            date(2026, 12, 23), max_retries=2, retry_backoff_seconds=0.0, client=client,
        )
    assert exc_info.value.status_code == 429

    # 9b. backfill_limit_reason: 第 1 日成功，第 2/3/4 日连续 429 -> 熔断中止，第 5 日绝不再发请求
    d_list = [
        date(2026, 12, 17),
        date(2026, 12, 18),
        date(2026, 12, 21),
        date(2026, 12, 22),
        date(2026, 12, 23),
    ]
    calls: list[date] = []

    def fake_fetch(target_date: date, **_kw):
        calls.append(target_date)
        if target_date == d_list[0]:
            html = SAMPLE_HTML_2026_12_23.replace("2026年12月23日", "2026年12月17日")
            return html, f"https://www.kanpanba.com/limit/{target_date}"
        raise limit_reason.RateLimitError(f"429 on {target_date}")

    monkeypatch.setattr(limit_reason, "fetch_kanpanba_html", fake_fetch)
    monkeypatch.setattr(limit_reason, "cn_today", lambda: date(2026, 12, 24))
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 24, 18, 0, tzinfo=CN_TZ))

    summary = limit_reason.backfill_limit_reason(
        tmp_path,
        dates=d_list,
        interval_seconds=0.0,
        max_consecutive_429=3,
    )
    assert summary["rate_limited"] is True
    assert summary["fetched"] == 1
    assert summary["rows_written"] == 4
    # 第 5 日未被请求
    assert calls == d_list[:4]
    assert len(summary["failed"]) == 4
    assert summary["failed"][-1]["date"] == d_list[4].isoformat()
    assert "429" in summary["failed"][-1]["reason"]


def test_ext_pull_collector_backfill_circuit_breaks_on_consecutive_429(tmp_path, monkeypatch):
    d_list = [
        date(2026, 12, 17),
        date(2026, 12, 18),
        date(2026, 12, 21),
        date(2026, 12, 22),
        date(2026, 12, 23),
    ]
    _seed_kline_daily_days(tmp_path, d_list)
    calls: list[date] = []

    def fake_fetch(target_date: date, **_kw):
        calls.append(target_date)
        if target_date == d_list[0]:
            html = SAMPLE_HTML_2026_12_23.replace("2026年12月23日", "2026年12月17日")
            return html, f"https://www.kanpanba.com/limit/{target_date}"
        raise limit_reason.RateLimitError(f"429 on {target_date}")

    monkeypatch.setattr(limit_reason, "fetch_kanpanba_html", fake_fetch)
    monkeypatch.setattr(limit_reason, "cn_today", lambda: date(2026, 12, 24))
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 24, 18, 0, tzinfo=CN_TZ))

    from app.services import ext_pull

    monkeypatch.setattr(ext_pull, "_BACKFILL_DAY_INTERVAL_S", 0.0)
    monkeypatch.setattr(ext_pull, "_BACKFILL_429_WAIT_S", 0.0)

    app = FastAPI()
    app.include_router(ext_router)
    registry, _ = configure_backend_extensions(app)
    repo = SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        refresh_views=lambda: None,
        clear_cache=lambda: None,
        get_name_map=lambda _s=None: {},
    )
    app.state.extension_registry = registry
    app.state.repo = repo
    start_backend_extensions(
        ExtensionContext(BACKEND_EXTENSION_API_VERSION, tmp_path, repo),
        registry,
    )

    client = TestClient(app)
    resp = client.post(
        f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/backfill?start=2026-12-17&end=2026-12-23"
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["rate_limited"] is True
    assert body["fetched"] == 1
    assert body["rows_written"] == 4
    # 第 5 日 (12-23) 不应被调用，直接在失败列表标记限流中止
    assert d_list[4] not in calls
    assert any(f["date"] == "2026-12-23" and "429" in f["reason"] for f in body["failed"])


# ── 10. 二审 P0/P1/P2 边界回归测试 ──────────────────────────────────────────

def test_concurrent_create_race_revalidates_strictly(tmp_path, monkeypatch):
    """P0: create 撞 FileExistsError 后必须重读并严格校验，不兼容或不可读均拒写。"""
    store = ExtConfigStore(tmp_path)
    conflict_cfg = ExtConfig(
        id=limit_reason.EXT_CONFIG_ID,
        label="并发写入的快照表",
        mode="snapshot",
        fields=[ExtField("note", "string", "备注")],
        pull=PullConfig(url="https://other.example/x", enabled=True),
    )

    # 模拟竞态：首次 get 返回 None，create 抛出 FileExistsError，随后 get 读到不兼容 snapshot 配置
    real_get = ExtConfigStore.get
    state = {"calls": 0}

    def racing_get(self, config_id: str):
        state["calls"] += 1
        if state["calls"] == 1:
            return None
        return real_get(self, config_id)

    def racing_create(self, _config: ExtConfig):
        # 并发写手落盘了不兼容配置
        store.upsert(conflict_cfg)
        raise FileExistsError("already exists")

    monkeypatch.setattr(ExtConfigStore, "get", racing_get)
    monkeypatch.setattr(ExtConfigStore, "create", racing_create)

    with pytest.raises(ValueError, match="不兼容"):
        limit_reason.ensure_limit_reason_config(tmp_path, strict=True, force=False)
    assert real_get(store, limit_reason.EXT_CONFIG_ID).mode == "snapshot"

    # 竞态后重读也返回 None（配置损坏/不可读）-> 同样拒绝继续写入
    monkeypatch.setattr(ExtConfigStore, "get", lambda _self, _cid: None)
    with pytest.raises(ValueError, match="无法读取"):
        limit_reason.ensure_limit_reason_config(tmp_path, strict=True, force=False)


def test_duplicate_row_merge_does_not_mix_board_triplet():
    """P1: 同票封板「4天3板」与炸板「3连板」合并时，禁止跨行混拼成三连板。"""
    html = """<!doctype html>
<html><body>
<h1>2026年12月24日 A股涨停板复盘</h1>
<h2>量子科技 1 只</h2>
<table>
  <tr><th>股票</th><th>板数</th><th>首封</th><th>状态</th><th>涨停原因</th></tr>
  <tr>
    <td><a href="/stock/002104">恒宝股份</a> <small>002104</small></td>
    <td>4天3板</td>
    <td>09:25</td>
    <td>封板</td>
    <td>量子安全 + eSIM</td>
  </tr>
</table>
<h2>数字货币 1 只</h2>
<table>
  <tr><th>股票</th><th>板数</th><th>首封</th><th>状态</th><th>涨停原因</th></tr>
  <tr>
    <td><a href="/stock/002104">恒宝股份</a> <small>002104</small></td>
    <td>3连板</td>
    <td>09:25</td>
    <td>炸板</td>
    <td>数字货币</td>
  </tr>
</table>
</body></html>
"""
    rows = limit_reason.parse_kanpanba_html(html, date(2026, 12, 24))
    assert len(rows) == 1
    row = rows[0]
    assert row["status"] == "封板"
    assert row["theme"] == "量子科技/数字货币"
    # 必须完整保留主行「4天3板」三字段语义，不得被炸板行「3连板」补成 boards=3
    assert row["boards"] is None
    assert row["total_boards"] == 3
    assert row["board_text"] == "4天3板"


def test_ext_pull_429_circuit_break_counts_tail_existing_partitions_as_skipped(tmp_path, monkeypatch):
    """P2: 429 熔断后，尾段原本已存在的分区应计入 skipped_existing 而非漏计。"""
    d_list = [
        date(2026, 12, 17),
        date(2026, 12, 18),
        date(2026, 12, 21),
        date(2026, 12, 22),
        date(2026, 12, 23),
    ]
    _seed_kline_daily_days(tmp_path, d_list)

    def fake_fetch(target_date: date, **_kw):
        if target_date == d_list[0]:
            html = SAMPLE_HTML_2026_12_23.replace("2026年12月23日", "2026年12月17日")
            return html, f"https://www.kanpanba.com/limit/{target_date}"
        raise limit_reason.RateLimitError(f"429 on {target_date}")

    monkeypatch.setattr(limit_reason, "fetch_kanpanba_html", fake_fetch)
    monkeypatch.setattr(limit_reason, "cn_today", lambda: date(2026, 12, 24))
    monkeypatch.setattr(limit_reason, "cn_now", lambda: datetime(2026, 12, 24, 18, 0, tzinfo=CN_TZ))

    from app.services import ext_pull

    monkeypatch.setattr(ext_pull, "_BACKFILL_DAY_INTERVAL_S", 0.0)
    monkeypatch.setattr(ext_pull, "_BACKFILL_429_WAIT_S", 0.0)

    app = FastAPI()
    app.include_router(ext_router)
    registry, _ = configure_backend_extensions(app)
    repo = SimpleNamespace(
        store=SimpleNamespace(data_dir=tmp_path),
        refresh_views=lambda: None,
        clear_cache=lambda: None,
        get_name_map=lambda _s=None: {},
    )
    app.state.extension_registry = registry
    app.state.repo = repo
    start_backend_extensions(
        ExtensionContext(BACKEND_EXTENSION_API_VERSION, tmp_path, repo),
        registry,
    )

    # 配置就绪后，预先写入尾段第 5 日 (12-23) 分区
    tail_part = tmp_path / "ext_data" / limit_reason.EXT_CONFIG_ID / "timeseries" / "date=2026-12-23"
    tail_part.mkdir(parents=True, exist_ok=True)
    pl.DataFrame([{"symbol": "002017.SZ", "date": "2026-12-23"}]).write_parquet(tail_part / "part.parquet")

    client = TestClient(app)
    body = client.post(
        f"/api/ext-data/{limit_reason.EXT_CONFIG_ID}/backfill?start=2026-12-17&end=2026-12-23"
    ).json()
    assert body["rate_limited"] is True
    assert body["total_days"] == 5
    assert body["fetched"] == 1
    assert body["skipped_existing"] == 1  # 尾段已有分区 12-23 计入 skipped_existing
    assert len(body["failed"]) == 3       # 仅 12-18, 12-21, 12-22 计入 failed
    assert body["fetched"] + body["skipped_existing"] + body["empty"] + len(body["failed"]) == body["total_days"]
