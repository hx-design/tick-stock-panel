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


def test_to_tdx_code():
    assert auction_track._to_tdx_code("000001.SZ") == "sz000001"
    assert auction_track._to_tdx_code("600519.SH") == "sh600519"
    assert auction_track._to_tdx_code("600519") == "sh600519"
    assert auction_track._to_tdx_code("000001") == "sz000001"
    assert auction_track._to_tdx_code("not-a-code") is None
    assert auction_track._to_tdx_code("") is None


def test_build_process_rows_window_and_match_row():
    series = {"points": [
        # 09:15:00 在窗口内; price_milli 优先 (无 f32 噪声)
        {"time_label": "09:15:00", "time_seconds": 33300, "price": 11.260000228881836,
         "price_milli": 11260, "matched_volume": 10, "unmatched_volume": 35,
         "unmatched_direction_raw": -1},
        # 09:24:59 在窗口内, price_milli 缺失回退 price
        {"time_label": "09:24:59", "time_seconds": 33899, "price": 11.24,
         "matched_volume": 890, "unmatched_volume": 1657, "unmatched_direction_raw": -1},
        # 09:25:00 撮合时刻的虚撮合点 → 丢弃 (终态由 match 行表达)
        {"time_label": "09:25:00", "time_seconds": 33900, "price_milli": 11250,
         "matched_volume": 900, "unmatched_volume": 100, "unmatched_direction_raw": 1},
        # 尾盘竞价点 → 丢弃
        {"time_label": "14:59:51", "time_seconds": 53991, "price_milli": 11110,
         "matched_volume": 10835, "unmatched_volume": 4760, "unmatched_direction_raw": 1},
        # 无信息量 (价量皆无) → 跳过
        {"time_label": "09:16:00", "time_seconds": 33360, "price": None, "matched_volume": None},
        None,
    ]}
    match = {"time_label": "09:25", "price": 11.25, "price_milli": 11250,
             "volume": 10484, "order_count": 335, "event_kind": "opening_match"}
    rows, stats = auction_track.build_process_rows(
        series, match, symbol="000001.SZ", collected_at="c")
    assert stats == {"process_rows": 2, "dropped_window": 2,
                     "skipped_invalid": 2, "match_rows": 1}
    proc = [r for r in rows if r["kind"] == "process"]
    assert [r["time"] for r in proc] == ["09:15:00", "09:24:59"]
    assert proc[0]["price"] == pytest.approx(11.26)
    assert proc[1]["price"] == pytest.approx(11.24)
    assert proc[0]["unmatched_dir"] == -1
    assert proc[0]["order_count"] is None
    m = rows[-1]
    assert m["kind"] == "match" and m["time"] == "09:25:00"
    assert m["price"] == pytest.approx(11.25)
    assert m["matched_volume"] == pytest.approx(10484)
    assert m["order_count"] == pytest.approx(335)
    assert m["unmatched_volume"] is None and m["unmatched_dir"] is None


def test_build_process_rows_match_missing_is_independent_state():
    """撮合未到: 过程行照写, 不伪造 match 行。"""
    series = {"points": [
        {"time_label": "09:20:00", "time_seconds": 33600, "price_milli": 10000,
         "matched_volume": 5, "unmatched_volume": 0, "unmatched_direction_raw": 0},
    ]}
    rows, stats = auction_track.build_process_rows(
        series, None, symbol="000001.SZ", collected_at="c")
    assert stats["match_rows"] == 0
    assert [r["kind"] for r in rows] == ["process"]
    # 全空 series + 无撮合 → 0 行 (调用方按失败处理)
    rows2, _ = auction_track.build_process_rows(
        {"points": []}, None, symbol="000001.SZ", collected_at="c")
    assert rows2 == []


def test_eltdx_gateway_rpc_unwraps_and_raises():
    class _Resp:
        def __init__(self, body): self._body = body
        def raise_for_status(self): pass
        def json(self): return self._body

    class _Client:
        def post(self, _url, json=None): return _Resp(self.body)

    ok = _Client(); ok.body = {"ok": True, "result": {"points": []}}
    assert auction_track.eltdx_gateway_rpc(ok, "http://127.0.0.1:8001/rpc", "auctions.series", {"code": "sz000001"}) == {"points": []}
    bad = _Client(); bad.body = {"ok": False, "error": {"message": "boom"}}
    with pytest.raises(RuntimeError, match="boom"):
        auction_track.eltdx_gateway_rpc(bad, "http://127.0.0.1:8001/rpc", "auctions.series", {"code": "sz000001"})


class _StubGatewayResponse:
    def __init__(self, body): self._body = body
    def raise_for_status(self): pass
    def json(self): return self._body


class _StubGatewayClient:
    """按 method+code 返回 {ok,result}; fail_series 抛非 ok, fail_match 抛异常。"""

    def __init__(self, series_by_code, match_by_code, fail_series=(), fail_match=()):
        self._series = series_by_code
        self._match = match_by_code
        self._fail_series = set(fail_series)
        self._fail_match = set(fail_match)
        self.calls: list[tuple[str, dict]] = []

    def post(self, _url, json=None):
        payload = json or {}
        method, params = payload["method"], payload["params"]
        self.calls.append((method, dict(params)))
        code = params["code"]
        if method == "auctions.series":
            if code in self._fail_series:
                return _StubGatewayResponse({"ok": False, "error": {"message": f"主站拒绝 {code}"}})
            return _StubGatewayResponse({"ok": True, "result": self._series.get(code, {"points": []})})
        if method in ("trades.opening_match_today", "trades.opening_match_history"):
            if code in self._fail_match:
                raise TimeoutError("撮合查询超时")
            return _StubGatewayResponse({"ok": True, "result": self._match.get(code)})
        raise AssertionError(f"意外 method: {method}")

    def __enter__(self): return self
    def __exit__(self, *a): return False


def _series_payload(n_points=3, start_s=33300, step=9):
    return {"points": [
        {"time_label": f"09:{(start_s + i * step) // 60 % 60:02d}:{(start_s + i * step) % 60:02d}",
         "time_seconds": start_s + i * step, "price_milli": 10000 + i,
         "matched_volume": 10 * (i + 1), "unmatched_volume": 5,
         "unmatched_direction_raw": -1}
        for i in range(n_points)
    ]}


def _process_ctx(tmp_path, params=None):
    return ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 11),
        config_id=auction_track.PROCESS_EXT_CONFIG_ID,
        params=params or {},
    )


def test_process_collector_full_partial_and_fail_closed(tmp_path, monkeypatch, caplog):
    import logging
    syms = ["600519.SH", "000555.SZ", "000001.SZ"]
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (syms, ("双池快照缺 last_pool_cand",)))
    gw = _StubGatewayClient(
        series_by_code={f"sh600519": _series_payload(), f"sz000555": _series_payload(2),
                        "sz000001": _series_payload(1)},
        match_by_code={"sh600519": {"price_milli": 10002, "volume": 999, "order_count": 88},
                       "sz000555": {"price_milli": 10001, "volume": 555, "order_count": 55}},
        fail_series={"sz000001"},
    )
    monkeypatch.setattr("httpx.Client", lambda **_kw: gw)

    with caplog.at_level(logging.INFO):
        res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    assert any("本轮采集名单 3 只" in r.message for r in caplog.records)
    # 2 只成功: 3+2 过程点 + 2 撮合行; 000001 series 失败 → partial
    kinds = [r["kind"] for r in res.rows]
    assert kinds.count("process") == 5 and kinds.count("match") == 2
    assert any("eltdx 过程拉取失败 1 只" in e for e in res.partial_errors)
    assert any("sz000001" in e for e in res.partial_errors)
    assert any("缺 1 只" in e for e in res.partial_errors)
    assert any("last_pool_cand" in e for e in res.partial_errors), "池名单缺失照报"
    assert res.skipped_reason is None and res.replace_partition is False

    # 全部失败 → fail-closed, 不写空分区
    gw_all_fail = _StubGatewayClient({}, {}, fail_series={"sh600519", "sz000555", "sz000001"})
    monkeypatch.setattr("httpx.Client", lambda **_kw: gw_all_fail)
    with pytest.raises(RuntimeError, match="0 行有效数据"):
        auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))

    # 截止超时 → 未拉取名单降级注明, 全超时 fail-closed
    monkeypatch.setattr(auction_track, "PROCESS_DEADLINE_S", -1.0)
    with pytest.raises(RuntimeError, match="超时降级"):
        auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))


def test_process_collector_match_failure_keeps_process_rows(tmp_path, monkeypatch):
    """撮合查询失败是独立状态: 过程行照写, 撮合行缺失进 partial。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["600519.SH"], ()))
    gw = _StubGatewayClient(
        series_by_code={"sh600519": _series_payload(2)},
        match_by_code={},
        fail_match={"sh600519"},
    )
    monkeypatch.setattr("httpx.Client", lambda **_kw: gw)
    res = auction_track.AuctionProcessCollector().collect(_process_ctx(tmp_path))
    kinds = [r["kind"] for r in res.rows]
    assert kinds == ["process", "process"]
    assert res.partial_errors == () or all("撮合" not in e for e in res.partial_errors), \
        "撮合失败不升级为整票失败"


@pytest.mark.asyncio
async def test_process_collector_end_to_end_idempotent(tmp_path, monkeypatch):
    """经调度共用入口: 写入分区, 同日重拉 [symbol,time] 去重覆盖不翻倍。"""
    d = date(2026, 12, 11)
    monkeypatch.setattr("app.services.ext_pull.cn_today", lambda: d)
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols", lambda _dd, _p, _day: (["600519.SH"], ()))
    gw = _StubGatewayClient(
        series_by_code={"sh600519": _series_payload(3)},
        match_by_code={"sh600519": {"price_milli": 10003, "volume": 999, "order_count": 42}},
    )
    monkeypatch.setattr("httpx.Client", lambda **_kw: gw)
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


def test_process_collector_historical_date_uses_history_endpoints(tmp_path, monkeypatch):
    """回补: target_date 非当日 → series 带 date, 撮合走 opening_match_history。"""
    monkeypatch.setattr(
        auction_track, "resolve_pool_symbols",
        lambda _dd, _p, _day: (["600519.SH"], ()))
    gw = _StubGatewayClient(
        series_by_code={"sh600519": _series_payload(2)},
        match_by_code={"sh600519": {"price_milli": 10001, "volume": 555, "order_count": 5}},
    )
    monkeypatch.setattr("httpx.Client", lambda **_kw: gw)
    res = auction_track.AuctionProcessCollector().collect(ExtCollectorContext(
        api_version=BACKEND_EXTENSION_API_VERSION,
        data_dir=tmp_path,
        target_date=date(2026, 12, 1),   # 历史日
        config_id=auction_track.PROCESS_EXT_CONFIG_ID,
        params={},
    ))
    assert [r["kind"] for r in res.rows] == ["process", "process", "match"]
    methods = {m for m, _ in gw.calls}
    assert "trades.opening_match_history" in methods
    assert "trades.opening_match_today" not in methods
    series_params = [p for m, p in gw.calls if m == "auctions.series"][0]
    assert series_params == {"code": "sh600519", "date": "2026-12-01"}
    match_params = [p for m, p in gw.calls if m == "trades.opening_match_history"][0]
    assert match_params == {"code": "sh600519", "trading_date": "2026-12-01"}
