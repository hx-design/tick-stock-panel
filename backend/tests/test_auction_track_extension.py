"""9:15-9:25 竞价轨迹扩展测试 (ext_auction_track 全市场表 + ext_auction_track_pool 池表)。

覆盖：
- 扩展发现注册两张表、默认关闭配置初始化、不覆盖用户配置
- 全市场表行构建: 匹配价语义 (竞价段 last_price / 9:25 后 open)、指数与
  ETF 过滤、无信息量行跳过
- 守卫: 快照时间戳非当日 / 竞价窗口外拒绝落盘 (池表同口径)
- 追加语义 (本扩展的核心): 同日多轮每票多行, time_field 去重幂等
- 池表: 候选名单并集 (策略缓存 ∪ 自选 ∪ 附加名单)、竞价原生字段透传不换算
- 池表分批: >100 只不截断; 全部批次失败 fail-closed
"""
from __future__ import annotations

import json
from datetime import date, datetime, time
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi import FastAPI

from app.custom import auction_track
from app.extensions.contracts import (
    BACKEND_EXTENSION_API_VERSION,
    ExtCollectorContext,
    ExtensionContext,
)
from app.extensions.loader import configure_backend_extensions, start_backend_extensions
from app.market_time import CN_TZ
from app.services.ext_data import ExtConfigStore, rows_to_parquet
from app.services.ext_pull import execute_and_record_pull


def _ts_ms(d: date, hh: int = 9, mm: int = 15, ss: int = 10) -> int:
    return int(datetime(d.year, d.month, d.day, hh, mm, ss, tzinfo=CN_TZ).timestamp() * 1000)


class _StubMarket:
    def __init__(self, snapshots):
        self._snapshots = snapshots

    def get_realtime_stocks(self):
        return self._snapshots, ()

    def get_excluded_non_stock_symbols(self):
        return set()


# ── 1. 扩展加载与默认关闭配置 ─────────────────────────────────────────────

def test_extension_registers_both_collectors_and_seeds_disabled_configs(tmp_path):
    app = FastAPI()
    registry, errors = configure_backend_extensions(app)
    assert not any("auction_track" in e.module for e in errors)
    assert auction_track.EXTENSION_ID in registry.extension_ids()
    assert registry.get_ext_collector(auction_track.COLLECTOR_ID) is not None
    assert registry.get_ext_collector(auction_track.POOL_COLLECTOR_ID) is not None

    ctx = ExtensionContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        repository=SimpleNamespace(get_name_map=lambda _s=None: {}),
    )
    start_backend_extensions(ctx, registry)

    store = ExtConfigStore(tmp_path)
    for ext_id, collector_id in (
        (auction_track.EXT_CONFIG_ID, auction_track.COLLECTOR_ID),
        (auction_track.POOL_EXT_CONFIG_ID, auction_track.POOL_COLLECTOR_ID),
    ):
        cfg = store.get(ext_id)
        assert cfg is not None and cfg.pull is not None
        assert cfg.pull.enabled is False
        assert cfg.pull.collector == collector_id
        assert cfg.pull.schedule_seconds == 30
        assert cfg.pull.time_window_start == "09:15"
        assert cfg.pull.time_window_end == "09:25"
        assert cfg.pull.time_field == "time"
        assert cfg.pull.granularity == "intraday"
        # 不得预写任何历史分区
        assert not (tmp_path / "ext_data" / ext_id / "timeseries").exists()

    # 用户开启后再次 startup 不得覆盖
    cfg = store.get(auction_track.EXT_CONFIG_ID)
    cfg.pull.enabled = True
    store.upsert(cfg)
    start_backend_extensions(ctx, registry)
    assert store.get(auction_track.EXT_CONFIG_ID).pull.enabled is True


# ── 2. 全市场表: 行构建与守卫 ─────────────────────────────────────────────

def test_track_rows_price_semantics_and_filters():
    rows, stats = auction_track.track_auction_snapshots(
        [
            # 竞价进行段: open 缺失 → last_price 为匹配价
            {"symbol": "600519.SH", "last_price": 1510.0, "volume": 479,
             "change_pct": 0.0053, "timestamp": _ts_ms(date(2026, 12, 10))},
            # 指数 / ETF / 畸形行 → 过滤
            {"symbol": "000001.SH", "last_price": 3500.0, "volume": 999,
             "timestamp": _ts_ms(date(2026, 12, 10))},
            {"symbol": "510300.SH", "last_price": 5.0, "volume": 999,
             "timestamp": _ts_ms(date(2026, 12, 10))},
            None,
            # price 与 volume 皆无效 → 无信息量跳过
            {"symbol": "000005.SZ", "last_price": None, "volume": None,
             "timestamp": _ts_ms(date(2026, 12, 10))},
        ],
        collected_at="2026-12-10T09:15:10+08:00",
        target_date=date(2026, 12, 10),
    )
    assert [r["symbol"] for r in rows] == ["600519.SH"]
    assert rows[0]["price"] == pytest.approx(1510.0)
    assert rows[0]["time"] == "09:15:10"
    assert stats.kept == 1 and stats.total_snapshots == 5


def test_track_collector_guards_stale_and_outside_window(tmp_path):
    collector = auction_track.AuctionTrackCollector()
    base_ctx = dict(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 10),
        config_id=auction_track.EXT_CONFIG_ID,
    )
    # 昨日收盘旧快照 → 非当日拒绝
    stale = collector.collect(ExtCollectorContext(
        market=_StubMarket([{"symbol": "600519.SH", "last_price": 1510.0, "volume": 479,
                             "timestamp": _ts_ms(date(2026, 12, 9), 15, 0, 0)}]),
        **base_ctx,
    ))
    assert stale.skipped_reason is not None and "非当日" in stale.skipped_reason

    # 盘中时刻快照 → 窗口外拒绝 (volume 为累计量, 会污染轨迹)
    intraday = collector.collect(ExtCollectorContext(
        market=_StubMarket([{"symbol": "600519.SH", "last_price": 1520.0, "volume": 99999,
                             "timestamp": _ts_ms(date(2026, 12, 10), 11, 0, 0)}]),
        **base_ctx,
    ))
    assert intraday.skipped_reason is not None and "窗口" in intraday.skipped_reason

    mixed = collector.collect(ExtCollectorContext(
        market=_StubMarket([
            {"symbol": "600519.SH", "last_price": 1510.0, "open": 1520.0,
             "timestamp": _ts_ms(date(2026, 12, 10))},
            {"symbol": "000001.SZ", "last_price": 10.0,
             "timestamp": _ts_ms(date(2026, 12, 9))},
            {"symbol": "000002.SZ", "last_price": 11.0},
        ]),
        **base_ctx,
    ))
    assert [(r["symbol"], r["price"]) for r in mixed.rows] == [("600519.SH", 1510.0)]
    assert len(mixed.partial_errors) == 2


# ── 3. 追加语义 (核心): 同日多轮每票多行 + time 去重幂等 ─────────────────

def test_track_append_semantics_multi_poll_per_symbol(tmp_path):
    d = date(2026, 12, 10)
    store = ExtConfigStore(tmp_path)
    cfg = auction_track.ensure_auction_track_config(tmp_path)
    cfg.pull.enabled = True
    store.upsert(cfg)

    def _poll(hh, mm, ss, price, vol):
        rows, _ = auction_track.track_auction_snapshots(
            [{"symbol": "600519.SH", "last_price": price, "volume": vol,
              "change_pct": 0.005, "timestamp": _ts_ms(d, hh, mm, ss)}],
            collected_at=f"2026-12-10T{hh:02d}:{mm:02d}:{ss:02d}+08:00",
            target_date=d,
        )
        assert rows, "每轮都应产出行"
        rows_to_parquet(rows, cfg, tmp_path, snapshot_date=d)

    _poll(9, 15, 10, 1508.0, 200)   # 第 1 轮
    _poll(9, 15, 40, 1510.0, 350)   # 第 2 轮 (30s 后)
    _poll(9, 15, 40, 1511.0, 400)   # 同 time 重采 → 覆盖不新增

    part = tmp_path / "ext_data" / auction_track.EXT_CONFIG_ID / "timeseries" / f"date={d}" / "part.parquet"
    df = pl.read_parquet(part, glob=False)
    assert len(df) == 2, "两轮不同时刻各一行, 同时刻重采幂等覆盖"
    got = {r["time"]: r["price"] for r in df.to_dicts()}
    assert got == {"09:15:10": 1508.0, "09:15:40": 1511.0}


# ── 4. 池表: 候选名单并集与字段透传 ───────────────────────────────────────

def _write_state(path, last_run="2026-12-11T15:25:07", pool=None, cand=None):
    path.write_text(json.dumps({
        "last_run": last_run,
        "last_pool": pool if pool is not None else ["300215"],
        "last_pool_cand": cand if cand is not None else ["000063"],
    }, ensure_ascii=False), encoding="utf-8")


def test_pool_symbol_resolution_unions_cache_watchlist_and_params(tmp_path, monkeypatch):
    (tmp_path / "user_data").mkdir()
    cache = tmp_path / "user_data" / "strategy_cache.json"
    state = tmp_path / "state.json"
    main, candidate = auction_track.POOL_STRATEGIES
    previous_day = "2026-12-11"
    results = {
        main: {"as_of": previous_day, "rows": [{"symbol": "301316.SZ"}, {"symbol": "300215.SZ"}]},
        candidate: {"as_of": previous_day, "rows": [{"symbol": "000555.SZ"}, {"symbol": "301316.SZ"}]},
        "strong_open": {"as_of": previous_day, "rows": [{"symbol": "000001.SZ"}]},
    }
    cache.write_text(json.dumps({"results": results}), encoding="utf-8")
    _write_state(state, pool=["300215"], cand=["000063"])  # 与缓存/自选重叠, 并集不变
    monkeypatch.setattr(
        "app.services.watchlist.list_symbols",
        lambda: [{"symbol": "000063.SZ"}, {"symbol": "301316.SZ"}],
    )
    params = {"extra_symbols": ["600519.sh", "000001.SH", "not-a-code"],
              "pool_state_json": str(state)}
    monday = date(2026, 12, 14)
    symbols, errors = auction_track.resolve_pool_symbols(tmp_path, params, monday)
    assert symbols == ["000063.SZ", "000555.SZ", "300215.SZ", "301316.SZ", "600519.SH"]
    assert errors == ()

    results[candidate]["as_of"] = monday.isoformat()
    cache.write_text(json.dumps({"results": results}), encoding="utf-8")
    symbols, errors = auction_track.resolve_pool_symbols(tmp_path, params, monday)
    assert symbols == ["000063.SZ", "300215.SZ", "301316.SZ", "600519.SH"]
    assert errors == (f"缺少 {previous_day} 策略结果 {candidate}",)

    cache.unlink()
    symbols, errors = auction_track.resolve_pool_symbols(tmp_path, params, monday)
    assert symbols == ["000063.SZ", "300215.SZ", "301316.SZ", "600519.SH"]
    assert len(errors) == 2  # 两个策略结果缺失; 双池快照仍覆盖


def test_pool_symbol_resolution_covers_gate_state_snapshot(tmp_path, monkeypatch):
    """复刻 2026-12-10 事故: 策略缓存与 15:25 双池快照漂移时, 池表必须并集覆盖。"""
    (tmp_path / "user_data").mkdir()
    cache = tmp_path / "user_data" / "strategy_cache.json"
    main, candidate = auction_track.POOL_STRATEGIES
    cache.write_text(json.dumps({"results": {
        # 盘后重算的缓存名单 (策略定义已改, 与 15:25 快照大面积不同)
        main: {"as_of": "2026-12-11", "rows": [{"symbol": "300215.SZ"}, {"symbol": "000555.SZ"}]},
        candidate: {"as_of": "2026-12-11", "rows": [{"symbol": "603122.SH"}]},
    }}), encoding="utf-8")
    # 9:27 门槛实际读的 state.json 快照: 裸代码 + 已带后缀混排
    state = tmp_path / "state.json"
    _write_state(state, pool=["001255", "002339", "600255"], cand=["603025.SH"])
    monkeypatch.setattr("app.services.watchlist.list_symbols", lambda: [])
    monday = date(2026, 12, 14)
    symbols, errors = auction_track.resolve_pool_symbols(
        tmp_path, {"pool_state_json": str(state)}, monday)
    assert symbols == [
        "000555.SZ", "001255.SZ", "002339.SZ", "300215.SZ",
        "600255.SH", "603025.SH", "603122.SH",
    ]
    assert errors == ()

    # last_run 过期 / 缺候选键 → 独立错误态, 名单照给 (覆盖优先), 不伪装完整
    _write_state(state, last_run="2026-12-09T15:25:07", pool=["001255"], cand=[])
    symbols, errors = auction_track.resolve_pool_symbols(
        tmp_path, {"pool_state_json": str(state)}, monday)
    assert "001255.SZ" in symbols and "300215.SZ" in symbols
    assert any("非上一交易日" in e for e in errors)
    assert any("last_pool_cand" in e for e in errors)

    # state.json 整体读不到 → 报错但策略缓存名单仍覆盖 (回退不空转)
    state.unlink()
    symbols, errors = auction_track.resolve_pool_symbols(
        tmp_path, {"pool_state_json": str(state)}, monday)
    assert symbols == ["000555.SZ", "300215.SZ", "603122.SH"]
    assert any("读不到双池快照" in e for e in errors)


def test_pool_rows_keep_native_fields_without_unit_conversion():
    rows = auction_track.build_pool_rows(
        [{"thscode": "600519.SH", "name": "贵州茅台", "auction_price": 1510.0,
          "auction_pct": 0.5326, "auction_volume": 479.0, "auction_amount": 72329000.0,
          "auction_unmatched": -6.19, "pre_close_price": 1502.0}],
        server_time=time(9, 15, 10), collected_at="c",
    )
    assert len(rows) == 1
    r = rows[0]
    assert r["auction_pct"] == pytest.approx(0.5326)  # 百分数制原样, 不除 100
    assert r["auction_unmatched"] == pytest.approx(-6.19)
    assert r["name"] == "贵州茅台"


class _StubFuyaoClient:
    """按批次返回竞价接口 item 行; 可注入失败批次与时间戳。"""

    def __init__(self, items_by_batch, server_ts, fail_batches=(), data_status="live"):
        self._items = items_by_batch
        self._ts = server_ts
        self._fail = set(fail_batches)
        self._data_status = data_status
        self.calls: list[list[str]] = []

    def auction_snapshot(self, thscodes, stage="live"):
        assert stage == "live"
        assert len(thscodes) <= 100
        self.calls.append(list(thscodes))
        key = thscodes[0]
        if key in self._fail:
            from app.plugins.fuyao.client import FuyaoError
            raise FuyaoError(f"批次失败: {key}")
        rows = [row for s in thscodes for row in self._items.get(s, [])]
        ts = self._ts[key] if isinstance(self._ts, dict) else self._ts
        return {"timestamp": ts, "item": rows, "data_status": self._data_status}

    def close(self):
        pass


def _pool_ctx(tmp_path, params=None):
    return ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 10),
        config_id=auction_track.POOL_EXT_CONFIG_ID,
        params=params or {},
    )


def test_pool_collector_batches_and_guards(tmp_path, monkeypatch, caplog):
    d = date(2026, 12, 10)
    # 150 只候选 → 2 批, 不截断
    all_syms = [f"{i:06d}.SZ" for i in range(1, 151)]
    monkeypatch.setattr(auction_track, "resolve_pool_symbols", lambda _dd, _p, _day: (all_syms, ()))
    monkeypatch.setattr("app.plugins.fuyao.provider.get_api_key", lambda: "test-key")

    items = {s: [{"thscode": s, "auction_price": 10.0, "auction_volume": 100,
                  "auction_unmatched": 5.0}] for s in all_syms}
    client = _StubFuyaoClient(items, _ts_ms(d, 9, 15, 20))
    monkeypatch.setattr(
        "app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client,
    )

    import logging
    with caplog.at_level(logging.INFO):
        res = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert res.skipped_reason is None
    assert len(res.rows) == 150
    assert [len(c) for c in client.calls] == [100, 50], "分批不截断"
    assert any("本轮轮询名单 150 只" in r.message for r in caplog.records), "每轮落名单日志"

    # 部分批次失败 → 保留成功批, 记 partial
    client2 = _StubFuyaoClient(items, _ts_ms(d, 9, 15, 50), fail_batches={all_syms[0]})
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client2)
    res2 = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert len(res2.rows) == 50 and res2.partial_errors

    # 全部批次失败 → fail-closed
    client3 = _StubFuyaoClient(items, _ts_ms(d, 9, 16, 0), fail_batches={all_syms[0], all_syms[100]})
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client3)
    with pytest.raises(RuntimeError, match="0 行有效数据"):
        auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))

    # 窗口外 (夜间终态) → 拒绝落盘
    client4 = _StubFuyaoClient(items, _ts_ms(d, 22, 0, 0))
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client4)
    res4 = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert res4.skipped_reason is not None and "窗口" in res4.skipped_reason

    # 非当日 → 拒绝落盘
    client5 = _StubFuyaoClient(items, _ts_ms(date(2026, 12, 9), 9, 15, 30))
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client5)
    res5 = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert res5.skipped_reason is not None and "非当日" in res5.skipped_reason

    # 后一批非当日不能借用首批时间戳混入同日分区。
    mixed = _StubFuyaoClient(items, {all_syms[0]: _ts_ms(d), all_syms[100]: _ts_ms(date(2026, 12, 9))})
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: mixed)
    res = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert {row["symbol"] for row in res.rows} == set(all_syms[:100])
    assert any("非当日" in error for error in res.partial_errors)

    missing_timestamp = _StubFuyaoClient(items, None)
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: missing_timestamp)
    with pytest.raises(RuntimeError, match="缺少有效时间戳"):
        auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))

    final = _StubFuyaoClient(items, _ts_ms(d), data_status="final")
    monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: final)
    res = auction_track.AuctionTrackPoolCollector().collect(_pool_ctx(tmp_path))
    assert res.skipped_reason is not None and "竞价终态" in res.skipped_reason


@pytest.mark.asyncio
async def test_pool_collector_append_semantics(tmp_path, monkeypatch):
    """从调度共用入口拉取同日多轮，写入分区并保留缺池状态。"""
    d = date(2026, 12, 10)
    syms = ["600519.SH", "000555.SZ"]
    monkeypatch.setattr("app.services.ext_pull.cn_today", lambda: d)
    monkeypatch.setattr("app.services.watchlist.list_symbols", lambda: [{"symbol": s} for s in syms])
    registry, _ = configure_backend_extensions(FastAPI())
    state = SimpleNamespace(extension_registry=registry)
    monkeypatch.setattr("app.plugins.fuyao.provider.get_api_key", lambda: "test-key")
    store = ExtConfigStore(tmp_path)
    cfg = auction_track.ensure_pool_config(tmp_path)
    cfg.pull.enabled = True
    # 指向测试内双池快照, 隔离生产 state.json; 两票恰好覆盖 last_pool/last_pool_cand
    state_json = tmp_path / "state.json"
    _write_state(state_json, last_run="2026-12-09T15:25:07",
                 pool=["600519"], cand=["000555"])
    cfg.pull.collector_params = {"pool_state_json": str(state_json)}
    store.upsert(cfg)

    prices = [(9, 15, 10, 1508.0), (9, 15, 40, 1510.0)]
    for hh, mm, ss, px in prices:
        client = _StubFuyaoClient(
            {s: [{"thscode": s, "auction_price": px, "auction_volume": 100,
                  "auction_unmatched": 5.0}] for s in syms},
            _ts_ms(d, hh, mm, ss),
        )
        monkeypatch.setattr("app.plugins.fuyao.client.FuyaoClient", lambda **_kw: client)
        result = await execute_and_record_pull(cfg, tmp_path, app_state=state, keep_strategy_cache=True)
        assert result.status == "partial"
        assert "strict_board_recovery" in result.message
    assert store.get(cfg.id).pull.last_status == "partial"

    part = tmp_path / "ext_data" / auction_track.POOL_EXT_CONFIG_ID / "timeseries" / f"date={d}" / "part.parquet"
    df = pl.read_parquet(part, glob=False)
    assert len(df) == 4, "2 票 × 2 轮 = 4 行 (追加不覆写)"
    assert set(df["time"].to_list()) == {"09:15:10", "09:15:40"}


# ── 5. 竞价过程表 (eltdx 0x056A, 9:26 一次性) ─────────────────────────────

def test_process_collector_registered_with_fixed_time_config(tmp_path):
    app = FastAPI()
    registry, errors = configure_backend_extensions(app)
    assert not any("auction_track" in e.module for e in errors)
    assert registry.get_ext_collector(auction_track.PROCESS_COLLECTOR_ID) is not None

    ctx = ExtensionContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        repository=SimpleNamespace(get_name_map=lambda _s=None: {}),
    )
    start_backend_extensions(ctx, registry)
    cfg = ExtConfigStore(tmp_path).get(auction_track.PROCESS_EXT_CONFIG_ID)
    assert cfg is not None and cfg.pull is not None
    assert cfg.pull.enabled is False
    assert cfg.pull.collector == auction_track.PROCESS_COLLECTOR_ID
    # 固定时刻一次性 (非轮询): 09:26 触发, 09:30 前可补拉, 过窗跳过当日
    assert cfg.pull.schedule_time == "09:26"
    assert cfg.pull.schedule_trading_only is True
    assert cfg.pull.time_window_end == "09:30"
    assert cfg.pull.time_field == "time"
    assert cfg.pull.granularity == "intraday"


class _StubProvider:
    """经标准路由的 stub provider: 按 symbol 返回成品行, fail 集合抛请求失败。"""

    def __init__(self, rows_by_symbol=None, fail=()):
        self.rows_by_symbol = rows_by_symbol or {}
        self.fail = set(fail)
        self.calls: list[tuple[str, str | None]] = []

    def get_auction_process(self, symbol, date=None):
        self.calls.append((symbol, date))
        if symbol in self.fail:
            from app.data_providers.base import ProviderRequestError
            raise ProviderRequestError(f"{symbol}: gateway 拒绝")
        return [dict(r) for r in self.rows_by_symbol.get(symbol, ())]


def _provider_process_rows(symbol, n=3):
    return [
        {"symbol": symbol, "time": f"09:15:{i:02d}", "kind": "process",
         "price": 10.0 + i, "matched_volume": 10 * (i + 1), "unmatched_volume": 5,
         "unmatched_dir": -1, "order_count": None, "collected_at": "c"}
        for i in range(n)
    ]


def _provider_match_row(symbol, price=10.5, volume=999, order_count=88):
    return {"symbol": symbol, "time": "09:25:00", "kind": "match", "price": price,
            "matched_volume": volume, "unmatched_volume": None,
            "unmatched_dir": None, "order_count": order_count, "collected_at": "c"}


def _process_ctx(tmp_path, params=None):
    return ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 11),
        config_id=auction_track.PROCESS_EXT_CONFIG_ID,
        params=params or {},
    )


def _patch_route(monkeypatch, stub):
    monkeypatch.setattr(
        auction_track, "_resolve_process_provider", lambda: ("stub", stub))


def test_resolve_process_provider_fail_closed(monkeypatch):
    """路由解析: tickflow / 数据集未声明 → fail-closed; 有源返回 (名字, provider)。"""
    from app.data_providers import custom as custom_sources
    from app.services import preferences

    monkeypatch.setattr(preferences, "get_auction_process_provider", lambda: "tickflow")
    with pytest.raises(RuntimeError, match="无可用数据源"):
        auction_track._resolve_process_provider()

    monkeypatch.setattr(preferences, "get_auction_process_provider", lambda: "eltdx_rpc")
    monkeypatch.setattr(custom_sources, "provider_has_dataset", lambda _n, _d: False)
    with pytest.raises(RuntimeError, match="eltdx_rpc"):
        auction_track._resolve_process_provider()

    stub = _StubProvider()
    monkeypatch.setattr(custom_sources, "provider_has_dataset", lambda _n, _d: True)
    monkeypatch.setattr(custom_sources, "get_provider", lambda _n: stub)
    assert auction_track._resolve_process_provider() == ("eltdx_rpc", stub)


def test_process_collector_full_partial_and_fail_closed(tmp_path, monkeypatch, caplog):
    import logging
    syms = ["600519.SH", "000555.SZ", "000001.SZ"]
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (syms, ("双池快照缺 last_pool_cand",)))
    stub = _StubProvider(
        rows_by_symbol={
            "600519.SH": _provider_process_rows("600519.SH", 3) + [_provider_match_row("600519.SH")],
            "000555.SZ": _provider_process_rows("000555.SZ", 2)
            + [_provider_match_row("000555.SZ", price=10.1, volume=555, order_count=55)],
        },
        fail={"000001.SZ"},
    )
    _patch_route(monkeypatch, stub)

    with caplog.at_level(logging.INFO):
        res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    assert any("本轮采集名单 3 只" in r.message for r in caplog.records)
    assert any("数据源 stub" in r.message for r in caplog.records), "日志注明生效数据源"
    # 2 只成功: 3+2 过程点 + 2 撮合行; 000001 拉取失败 → partial
    kinds = [r["kind"] for r in res.rows]
    assert kinds.count("process") == 5 and kinds.count("match") == 2
    assert any("stub 过程拉取失败 1 只" in e for e in res.partial_errors)
    assert any("000001.SZ" in e for e in res.partial_errors)
    assert any("缺 1 只" in e for e in res.partial_errors)
    assert any("last_pool_cand" in e for e in res.partial_errors), "池名单缺失照报"
    assert res.skipped_reason is None and res.replace_partition is False

    # 全部失败 → fail-closed, 不写空分区
    _patch_route(monkeypatch, _StubProvider({}, fail=set(syms)))
    with pytest.raises(RuntimeError, match="0 行有效数据"):
        auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))

    # 截止超时 → 未拉取名单降级注明, 全超时 fail-closed
    monkeypatch.setattr(auction_track, "PROCESS_DEADLINE_S", -1.0)
    with pytest.raises(RuntimeError, match="超时降级"):
        auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))


def test_process_collector_no_provider_fail_closed(tmp_path, monkeypatch):
    """无可用源 (路由停在 tickflow): fail-closed, 对齐 API 503 语义, 不静默空。"""
    from app.services import preferences

    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["600519.SH"], ()))
    monkeypatch.setattr(preferences, "get_auction_process_provider", lambda: "tickflow")
    with pytest.raises(RuntimeError, match="无可用数据源"):
        auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))


def test_process_collector_match_missing_keeps_process_rows(tmp_path, monkeypatch):
    """撮合未到是独立状态: provider 只返回过程行, 采集照写不升级为整票失败。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["600519.SH"], ()))
    stub = _StubProvider(rows_by_symbol={"600519.SH": _provider_process_rows("600519.SH", 2)})
    _patch_route(monkeypatch, stub)
    res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    assert [r["kind"] for r in res.rows] == ["process", "process"]
    assert res.partial_errors == (), "无撮合行不产生错误"


def test_process_collector_zero_rows_symbol_fails(tmp_path, monkeypatch):
    """provider 返回 0 行的票按失败处理 (不伪装成功)。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["600519.SH", "000555.SZ"], ()))
    stub = _StubProvider(rows_by_symbol={
        "600519.SH": _provider_process_rows("600519.SH", 1) + [_provider_match_row("600519.SH")]})
    _patch_route(monkeypatch, stub)
    res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    assert [r["symbol"] for r in res.rows] == ["600519.SH"] * 2
    assert any("000555.SZ: 0 行" in e for e in res.partial_errors)
    assert any("缺 1 只" in e for e in res.partial_errors)


@pytest.mark.asyncio
async def test_process_collector_end_to_end_idempotent(tmp_path, monkeypatch):
    """经调度共用入口: 写入分区, 同日重拉 [symbol,time] 去重覆盖不翻倍。"""
    d = date(2026, 12, 11)
    monkeypatch.setattr("app.services.ext_pull.cn_today", lambda: d)
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols", lambda _dd, _p, _day: (["600519.SH"], ()))
    stub = _StubProvider(rows_by_symbol={
        "600519.SH": _provider_process_rows("600519.SH", 3)
        + [_provider_match_row("600519.SH", order_count=42)]})
    _patch_route(monkeypatch, stub)
    registry, _ = configure_backend_extensions(FastAPI())
    state = SimpleNamespace(extension_registry=registry)
    store = ExtConfigStore(tmp_path)
    cfg = auction_track.ensure_process_config(tmp_path)
    cfg.pull.enabled = True
    store.upsert(cfg)

    for _ in range(2):  # 同日重拉 (补拉场景)
        result = await execute_and_record_pull(cfg, tmp_path, app_state=state, keep_strategy_cache=True)
        assert result.status == "success", result.message

    part = tmp_path / "ext_data" / auction_track.PROCESS_EXT_CONFIG_ID / "timeseries" / f"date={d}" / "part.parquet"
    df = pl.read_parquet(part, glob=False)
    # 3 过程点 + 1 撮合行, 重拉不翻倍
    assert len(df) == 4
    kinds = df["kind"].to_list()
    assert kinds.count("process") == 3 and kinds.count("match") == 1
    m = df.filter(pl.col("kind") == "match").to_dicts()[0]
    assert m["time"] == "09:25:00" and m["order_count"] == 42


def test_process_collector_passes_date_param_for_history(tmp_path, monkeypatch):
    """回补: target_date 非当日 → provider 收到 "YYYY-MM-DD"; 当日 → None。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols", lambda _dd, _p, _day: (["600519.SH"], ()))
    stub = _StubProvider(rows_by_symbol={
        "600519.SH": _provider_process_rows("600519.SH", 2) + [_provider_match_row("600519.SH")]})
    _patch_route(monkeypatch, stub)

    res = auction_track.AuctionProcessCollector().collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2020, 1, 6),   # 历史日
        config_id=auction_track.PROCESS_EXT_CONFIG_ID,
        params={},
    ))
    assert [r["kind"] for r in res.rows] == ["process", "process", "match"]
    assert stub.calls == [("600519.SH", "2020-01-06")]

    # 当日 (target_date=今天): date=None, 走当日接口
    today = auction_track.cn_now().date()
    stub.calls.clear()
    auction_track.AuctionProcessCollector().collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=today,
        config_id=auction_track.PROCESS_EXT_CONFIG_ID,
        params={},
    ))
    assert stub.calls == [("600519.SH", None)]


# ---------------------------------------------------------------------------
# ext_auction_process 全量模式 (all_market=true)
# ---------------------------------------------------------------------------

def _write_instruments(tmp_path, symbols):
    d = tmp_path / "instruments"
    d.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"symbol": symbols}).write_parquet(d / "instruments.parquet")


def test_all_market_symbol_list_pool_first_and_filters(tmp_path):
    """全量名单: 池票在前、其余代码序; ETF/指数代码段剔除; 池票不在表中也保留。"""
    _write_instruments(tmp_path, [
        "600519.SH", "000001.SZ", "300750.SZ", "688981.SH",
        "510300.SH",   # SH ETF 代码段 → 剔除
        "159915.SZ",   # SZ ETF 代码段 → 剔除
        "000300.SH",   # 指数风格代码 → 剔除
        "430047.BJ",   # 北交所正股 → 保留
    ])
    pool = ["300750.SZ", "000001.SZ"]
    syms, err = auction_track._all_market_symbols(tmp_path, pool)
    assert err is None
    # 池票 (resolve_pool_symbols 已排序) 在前, 其余按代码序, 池票不重复
    assert syms == ["300750.SZ", "000001.SZ", "430047.BJ", "600519.SH", "688981.SH"]

    # 池票即使不在 instruments 表也保留 (新上市票不漏采)
    syms2, _ = auction_track._all_market_symbols(tmp_path, ["600000.SH"])
    assert syms2[0] == "600000.SH"
    assert "600000.SH" not in syms2[1:]


def test_all_market_symbol_list_missing_table_fail_closed(tmp_path):
    """instruments 表缺失是独立错误态, 不静默退回池名单。"""
    syms, err = auction_track._all_market_symbols(tmp_path, ["000001.SZ"])
    assert syms == [] and err is not None and "instruments" in err


class _FlakyStubProvider(_StubProvider):
    """fail 集合首次调用抛错 (验证退避重试 1 次), 第二次起正常返回。"""

    def __init__(self, rows_by_symbol=None, fail_once=(), fail=()):
        super().__init__(rows_by_symbol=rows_by_symbol, fail=fail)
        self.fail_once = set(fail_once)
        self.failed_once: set[str] = set()

    def get_auction_process(self, symbol, date=None):
        if symbol in self.fail_once and symbol not in self.failed_once:
            self.failed_once.add(symbol)
            from app.data_providers.base import ProviderRequestError
            raise ProviderRequestError(f"{symbol}: gateway 瞬时拒绝")
        return super().get_auction_process(symbol, date)


def test_process_all_market_mode_pool_first_flush_retry_partial(tmp_path, monkeypatch):
    """全量模式: 池票优先落盘、单票失败退避重试 1 次、部分失败记 partial 不 fail。"""
    pool = ["000001.SZ"]
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (list(pool), ()))
    _write_instruments(tmp_path, [
        "000001.SZ", "600519.SH", "300750.SZ", "510300.SH",  # 510300 ETF → 剔除
    ])
    stub = _FlakyStubProvider(
        rows_by_symbol={
            "000001.SZ": _provider_process_rows("000001.SZ", 2) + [_provider_match_row("000001.SZ")],
            "600519.SH": _provider_process_rows("600519.SH", 2) + [_provider_match_row("600519.SH")],
        },
        fail_once={"600519.SH"},   # 首次失败, 重试成功
        # 300750.SZ: 无 rows_by_symbol 条目 → 0 行 → 重试仍 0 行 → 失败 (停牌口径)
    )
    _patch_route(monkeypatch, stub)

    flushes: list[set[str]] = []
    real_rows_to_parquet = auction_track.rows_to_parquet

    def _spy(rows, cfg, dd, **kw):
        flushes.append({r["symbol"] for r in rows})
        return real_rows_to_parquet(rows, cfg, dd, **kw)

    monkeypatch.setattr(auction_track, "rows_to_parquet", _spy)
    monkeypatch.setattr(auction_track, "PROCESS_RETRY_BACKOFF_S", 0.0)

    res = auction_track.AuctionProcessCollector().collect(
        _process_ctx(tmp_path, params={"all_market": True}))

    # 名单 = 池 1 + 其余 2 (ETF 剔除); 300750 零数据两次 → partial 不 fail
    assert {r["symbol"] for r in res.rows} == {"000001.SZ", "600519.SH"}
    assert any("300750.SZ" in e for e in res.partial_errors)
    assert any("300750.SZ: 0 行" in e for e in res.partial_errors)
    assert any("失败 1 只" in e for e in res.partial_errors)
    assert "全市场 3 只 (池 1 只优先)" in res.message
    # 首次落盘只有池票 (9:27 名单依赖), 且确实在采集过程中途发生
    assert flushes and flushes[0] == {"000001.SZ"}
    # 中间盘只落池票; 600519 的行由 collect 返回值交给框架统一落 (本测试直调无框架)
    part = (tmp_path / "ext_data" / auction_track.PROCESS_EXT_CONFIG_ID
            / "timeseries" / "date=2026-12-11" / "part.parquet")
    df = pl.read_parquet(part, glob=False)
    assert set(df["symbol"].to_list()) == {"000001.SZ"}
    assert len(df) == 3  # 2 过程点 + 1 撮合行


def test_process_all_market_mode_deadline_budget(tmp_path, monkeypatch):
    """全量模式用 240s 预算, 不受池模式 25s deadline 约束; 全超时仍 fail-closed。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["000001.SZ"], ()))
    _write_instruments(tmp_path, ["000001.SZ"])
    stub = _StubProvider(rows_by_symbol={
        "000001.SZ": _provider_process_rows("000001.SZ", 1) + [_provider_match_row("000001.SZ")]})
    _patch_route(monkeypatch, stub)

    # 池模式 deadline 置负不影响全量模式 (各用各的预算)
    monkeypatch.setattr(auction_track, "PROCESS_DEADLINE_S", -1.0)
    res = auction_track.AuctionProcessCollector().collect(
        _process_ctx(tmp_path, params={"all_market": True}))
    assert len(res.rows) == 2

    # 全量预算也超时 → 超时降级, 0 行 fail-closed
    monkeypatch.setattr(auction_track, "PROCESS_ALL_MARKET_DEADLINE_S", -1.0)
    with pytest.raises(RuntimeError, match="超时降级"):
        auction_track.AuctionProcessCollector().collect(
            _process_ctx(tmp_path, params={"all_market": True}))


def test_process_all_market_mode_missing_instruments_fail_closed(tmp_path, monkeypatch):
    """全量模式但 instruments 表缺失 → fail-closed, 不静默退回池名单。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["000001.SZ"], ()))
    stub = _StubProvider(rows_by_symbol={
        "000001.SZ": _provider_process_rows("000001.SZ", 1)})
    _patch_route(monkeypatch, stub)
    with pytest.raises(RuntimeError, match="instruments"):
        auction_track.AuctionProcessCollector().collect(
            _process_ctx(tmp_path, params={"all_market": True}))
    assert stub.calls == [], "名单构造失败不应发起任何请求"


def test_process_pool_mode_unchanged_without_all_market_param(tmp_path, monkeypatch):
    """不传 all_market: 行为与历史池模式一致 — 不读 instruments、不分块落盘。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["000001.SZ"], ()))
    stub = _StubProvider(rows_by_symbol={
        "000001.SZ": _provider_process_rows("000001.SZ", 2) + [_provider_match_row("000001.SZ")]})
    _patch_route(monkeypatch, stub)
    flushes: list[set[str]] = []
    real_rows_to_parquet = auction_track.rows_to_parquet

    def _spy(rows, cfg, dd, **kw):
        flushes.append({r["symbol"] for r in rows})
        return real_rows_to_parquet(rows, cfg, dd, **kw)

    monkeypatch.setattr(auction_track, "rows_to_parquet", _spy)

    res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    assert len(res.rows) == 3
    assert flushes == [], "池模式不做采集器侧落盘"
    assert not (tmp_path / "instruments").exists()
