"""盘中实时情绪快照 (sentiment_live) 测试。

覆盖:
- 会话窗口与安静待机判定;
- prepare_live_context: 昨日连板/昨收、原始价 MA20、日档基线读取;
- compute_live_metrics: 引擎盘中路径的实时涨停/炸板池/连板递推/1进2、
  昨涨停池开溢价与当前溢价、大面/核按钮、宽度、ST 与北交所剔除、ETF 域过滤;
- live.json 读写契约; 无行情源时 fail-closed。
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import polars as pl

from app.services import sentiment_live as sl

# ───────────────────────── 会话窗口 ─────────────────────────


def test_session_windows():
    # 周一早 09:24 待机, 09:25 起拉取
    assert not sl.in_live_session(datetime(2026, 12, 28, 9, 24))
    assert sl.in_live_session(datetime(2026, 12, 28, 9, 25))
    assert sl.session_phase(datetime(2026, 12, 28, 10, 0)) == "morning"
    # 午休待机, 午后拉取
    assert not sl.in_live_session(datetime(2026, 12, 28, 12, 0))
    assert sl.in_live_session(datetime(2026, 12, 28, 13, 30))
    assert sl.session_phase(datetime(2026, 12, 28, 13, 30)) == "afternoon"
    # 收盘后窗口收尾, 周末不拉
    assert sl.in_live_session(datetime(2026, 12, 28, 15, 4))
    assert not sl.in_live_session(datetime(2026, 12, 28, 15, 6))
    assert sl.session_phase(datetime(2026, 12, 26, 10, 0)) == "weekend"
    assert not sl.in_live_session(datetime(2026, 12, 26, 10, 0))


# ───────────────────────── 测试数据构造 ─────────────────────────

_SYM_FIRST_BOARD = ["600001.SH", "600002.SH", "600003.SH", "600004.SH", "600005.SH"]
_SYM_OTHER = ["600010.SH", "ST001.SH", "800001.BJ", "510300.SH"]  # ST / 北交所 / ETF
_ALL_SYMS = _SYM_FIRST_BOARD + _SYM_OTHER


def _write_live_e2e_data(root):
    """构造 tmp 数据区: 20 个历史日 + 昨日(5 个首板) + instruments + 日档基线。

    昨日 (D-1 = 2026-01-05): 600001-600005 收 11.0 (10% 涨停, consec=1),
    其余收 10.0。历史 19 日全部 10.0 → 首板组 ma20_raw = 10.55, 其余 10.0。
    """
    d = date(2026, 1, 6)
    prior = date(2026, 1, 5)
    history = [prior - timedelta(days=i) for i in range(1, 20)]  # 19 个更早的分区

    enriched = root / "kline_daily_enriched"
    for day in [*history, prior]:
        part = enriched / f"date={day.isoformat()}" / "part.parquet"
        part.parent.mkdir(parents=True, exist_ok=True)
        recs = []
        for sym in _ALL_SYMS:
            is_prior = day == prior and sym in _SYM_FIRST_BOARD
            close = 11.0 if is_prior else 10.0
            recs.append({
                "symbol": sym, "date": day, "open": close, "high": close,
                "low": close, "close": close, "volume": 1000.0, "amount": 1e6,
                "raw_close": close, "raw_high": close, "raw_low": close,
                "consecutive_limit_ups": 1 if is_prior else 0,
                "consecutive_limit_downs": 0,
            })
        pl.DataFrame(recs).write_parquet(part)

    inst = root / "instruments"
    inst.mkdir(parents=True)
    # instruments 为股票维表 (现实口径: ETF 在 instruments_etf, 不在此) → 510300.SH 被域过滤剔除
    stock_syms = [*_SYM_FIRST_BOARD, "600010.SH", "ST001.SH", "800001.BJ"]
    pl.DataFrame({
        "symbol": stock_syms,
        "name": ["正常甲", "正常乙", "正常丙", "正常戊", "正常己",
                 "正常庚", "ST坏", "北交坏"],
        "listing_date": [date(2020, 1, 1)] * 8,
    }).write_parquet(inst / "instruments.parquet")

    # 日档基线: 2026-01-05.json 的 history (20 行, 供 compute_gate 复用)
    sent = root / "sentiment"
    sent.mkdir(parents=True)
    baselines = [{
        "date": f"2025-12-{i + 1:02d}",
        "broken_rate": 0.3, "promo_1to2": 0.3, "close_premium_median": 0.01,
        "open_premium_median": 0.01, "big_face": 0, "nuke": 0,
    } for i in range(20)]
    (sent / "2026-01-05.json").write_text(
        json.dumps({"date": "2026-01-05", "history": baselines}), encoding="utf-8")
    return d


def _realtime_rows():
    """目标日 (2026-01-06) 的伪实时快照: 全部标的含 ST/北交所/ETF 行。"""
    def row(sym, prev, last, open_, high, low):
        return {
            "symbol": sym, "name": "", "last_price": last, "prev_close": prev,
            "open": open_, "high": high, "low": low, "volume": 1000.0,
            "amount": 1e6, "change_pct": last / prev - 1.0,
        }

    return [
        # A: 一字 2 板 (1进2 成功): 11.0 → 12.1 涨停
        row("600001.SH", 11.0, 12.1, 12.1, 12.1, 12.1),
        # B: 触板回落 (炸板) + 大面: 高 12.1 现 10.3 (-6.4%)
        row("600002.SH", 11.0, 10.3, 11.55, 12.1, 10.2),
        # C: 核按钮: 现 9.9 = 11.0 的 -10%
        row("600003.SH", 11.0, 9.9, 10.5, 10.6, 9.9),
        # D/E: 平盘出场 (溢价 0)
        row("600004.SH", 11.0, 11.0, 11.0, 11.2, 10.8),
        row("600005.SH", 11.0, 11.0, 11.0, 11.2, 10.8),
        # F: 普通上涨 (+6%), 昨收 10.0
        row("600010.SH", 10.0, 10.6, 10.2, 10.9, 10.1),
        # ST / 北交所 / ETF: 应被剔除
        row("ST001.SH", 10.0, 11.0, 11.0, 11.0, 11.0),
        row("800001.BJ", 10.0, 11.0, 11.0, 11.0, 11.0),
        row("510300.SH", 10.0, 10.5, 10.4, 10.6, 10.3),
    ]


# ───────────────────────── 上下文 ─────────────────────────


def test_prepare_live_context(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    assert ctx.prior_date == date(2026, 1, 5)
    assert ctx.st_symbols == {"ST001.SH"}
    # 昨日连板: 5 个首板
    prev = {r["symbol"]: r for r in ctx.prev.to_dicts()}
    assert prev["600001.SH"]["prev_consec_up"] == 1
    assert prev["600010.SH"]["prev_consec_up"] == 0
    # ma20: 首板组 19×10.0 + 11.0 = 10.05; 其余 10.0
    ma = {r["symbol"]: r["ma20_raw"] for r in ctx.ma20_raw.to_dicts()}
    assert abs(ma["600001.SH"] - 10.05) < 1e-9
    assert abs(ma["600010.SH"] - 10.0) < 1e-9
    # 基线来自日档 JSON
    assert len(ctx.baselines) == 20
    assert ctx.baseline_source.endswith("2026-01-05.json")


def test_prepare_live_context_no_instruments_fails_closed(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    (tmp_path / "instruments" / "instruments.parquet").unlink()
    try:
        sl.prepare_live_context(tmp_path, today=d)
        raise AssertionError("应 fail-closed 抛错")
    except ValueError as e:
        assert "instruments" in str(e)


# ───────────────────────── 快照计算 ─────────────────────────


def test_compute_live_metrics_basic(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    payload = sl.compute_live_metrics(ctx, _realtime_rows(),
                                      now=datetime(2026, 1, 6, 10, 0))
    m = payload["metrics"]

    # 域过滤: ST / 北交所 / ETF 剔除 → 只剩 6 只股票
    assert m["total"] == 6
    # 涨停 1 (A 现 12.1 封住), 炸板 1 (B 触 12.1 现 10.3), 跌停 1 (C)
    assert m["limit_up"] == 1 and m["broken"] == 1 and m["limit_down"] == 1
    assert m["broken_rate"] == 0.5 and m["seal_rate"] == 0.5
    # 连板: A = 2 板 (昨 1 + 今封) → 最高 2 板, 连板 1 家, 首板 0
    assert m["max_boards"] == 2 and m["ge2_count"] == 1 and m["first_board"] == 0
    # 1进2: 昨日 5 个首板, 1 只晋级 → 0.2
    assert m["promo_1to2"] == 0.2 and m["promo_1to2_pool"] == 5
    # 昨涨停池 5 家; 开溢价中位 [+10%, +5%, -4.55%, 0, 0] → 0;
    # 当前溢价中位 [+10%, -6.4%, -10%, 0, 0] → 0
    assert m["cohort_count"] == 5
    assert m["open_premium_median"] == 0.0
    assert m["current_premium_median"] == 0.0
    # 大面 2 (B -6.4% 与 C -10%), 核按钮 1 (C)
    assert m["big_face"] == 2 and m["nuke"] == 1
    # 涨跌家数: A/F 涨, B/C 跌, D/E 平; 全市场中位涨跌 0
    assert m["up_count"] == 2 and m["down_count"] == 2
    assert m["median_change_pct"] == 0.0
    # >MA20: ma20 A-E=10.05, F=10.0 → A(12.1)✓ B(10.3)✓ C(9.9)✗ D(11.0)✓ E(11.0)✓ F(10.6)✓ → 5/6
    assert m["above_ma20_pct"] == round(5 / 6, 4)

    # payload 契约字段
    assert payload["schema"] == sl.LIVE_SCHEMA
    assert payload["trade_date"] == "2026-01-06"
    assert payload["session"] == "morning"
    assert payload["is_closed"] is False
    assert "universe" in payload["calibration"]
    assert payload["baselines"]["days"] == 20
    # 闸门预览: 大面 2 家高于基线 (全 0) 80 分位 → 防守
    assert payload["gate_preview"]["level"] == "防守"
    assert payload["gate_preview"]["advisory"] is True


def test_compute_live_metrics_pool_below_minimum(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    # 只留 600001/600004 (昨日首板) 与 ST001 (被剔除) → 池 2 < 5 → promo null
    rows = [r for r in _realtime_rows()
            if r["symbol"] in ("600001.SH", "600004.SH", "ST001.SH")]
    payload = sl.compute_live_metrics(ctx, rows, now=datetime(2026, 1, 6, 10, 0))
    m = payload["metrics"]
    assert m["promo_1to2_pool"] == 2
    assert m["promo_1to2"] is None


def test_compute_live_metrics_halt_row_excluded(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    # 600010 替换为停牌行 (volume=0 且无涨跌幅) → 被剔除
    halt = {
        "symbol": "600010.SH", "name": "", "last_price": 10.0, "prev_close": 10.0,
        "open": 10.0, "high": 10.0, "low": 10.0, "volume": 0.0,
        "amount": 0.0, "change_pct": 0.0,
    }
    rows = [r for r in _realtime_rows() if r["symbol"] != "600010.SH"] + [halt]
    payload = sl.compute_live_metrics(ctx, rows, now=datetime(2026, 1, 6, 10, 0))
    assert payload["metrics"]["total"] == 5  # 600010 停牌行被剔除


def test_compute_live_metrics_empty_rows_raise(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    try:
        sl.compute_live_metrics(ctx, [], now=datetime(2026, 1, 6, 10, 0))
        raise AssertionError("空快照应抛错")
    except ValueError:
        pass


# ───────────────────────── 文件契约与行情源 ─────────────────────────


def test_write_read_live_snapshot(tmp_path):
    d = _write_live_e2e_data(tmp_path)
    ctx = sl.prepare_live_context(tmp_path, today=d)
    payload = sl.compute_live_metrics(ctx, _realtime_rows(),
                                      now=datetime(2026, 1, 6, 15, 0))
    payload["is_closed"] = True
    path = sl.write_live_snapshot(tmp_path, payload)
    assert path.endswith("sentiment/live.json")
    loaded = sl.read_live_snapshot(tmp_path)
    assert loaded is not None
    assert loaded["schema"] == sl.LIVE_SCHEMA
    assert loaded["is_closed"] is True
    assert loaded["metrics"]["limit_up"] == 1
    assert loaded["as_of"].startswith("2026-01-06T15:00")


def test_read_live_snapshot_missing_returns_none(tmp_path):
    assert sl.read_live_snapshot(tmp_path) is None
    (tmp_path / "sentiment").mkdir(parents=True)
    (tmp_path / "sentiment" / "live.json").write_text("{broken", encoding="utf-8")
    assert sl.read_live_snapshot(tmp_path) is None


def test_fetch_realtime_rows_no_source_fails_closed(tmp_path, monkeypatch):
    # 隔离本机已安装的外部插件 (如 tdxquant 的 eltdx_rpc/tencent: import 时即注册,
    # 且 origin=external 会在 load_all 中保留) — 否则测试依赖所在机器的插件环境
    from app.data_providers.custom import loader

    monkeypatch.setattr(loader, "_PROVIDERS", {})
    monkeypatch.setattr(loader, "_PLUGIN_STATUS", {})
    (tmp_path / "data_sources").mkdir(parents=True)
    try:
        sl.fetch_realtime_rows(tmp_path)
        raise AssertionError("无 realtime 源应抛错")
    except RuntimeError as e:
        assert "realtime" in str(e)


def test_fetch_realtime_rows_builtin_plugin_source_on_demand(tmp_path, monkeypatch):
    # --source 指向内置插件 (如 fuyao): include_plugins=False 的常规加载不注册
    # 内置插件 (且会剔除上一 tick 注册的实例), 应按需 load_bundled_manifest
    # 注册后选用指定源, 而不是回退 candidates[0]
    from app.data_providers.custom import loader

    class _Fuyao:
        name = "fuyao"

        def get_realtime(self):
            return [{"symbol": "000001.SZ", "last_price": 1.0}]

    class _Eltdx:
        name = "eltdx"

        def get_realtime(self):
            raise AssertionError("不应回退到 eltdx")

    providers: dict[str, object] = {"eltdx": _Eltdx()}

    monkeypatch.setattr(loader, "load_all", lambda *a, **k: None)
    monkeypatch.setattr(loader, "names", lambda: set(providers))
    monkeypatch.setattr(loader, "provider_has_dataset",
                        lambda n, d: d == "realtime")
    monkeypatch.setattr(loader, "load_bundled_manifest",
                        lambda n: providers.setdefault(n, _Fuyao()))
    monkeypatch.setattr(loader, "get_provider", lambda n: providers[n])

    rows = sl.fetch_realtime_rows(tmp_path, "fuyao")
    assert rows == [{"symbol": "000001.SZ", "last_price": 1.0}]
