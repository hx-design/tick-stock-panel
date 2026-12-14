"""盘中信号(分钟K)测试 — 特征帧 / 编译 / 旧 4 信号等价 / 引擎注入 / 回放。

口径单源的核心保证: 测试内复刻 v1 盘中评估器的累计循环作为黄金参照,
新评估器(v2, 特征帧 + 表达式)必须与它对任意序列产出完全一致的触发集合。
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from app.strategy import custom_signals
from app.strategy.intraday_features import build_feature_frame
from app.strategy.intraday_signals import IntradaySignalEvaluator, uses_intraday_signals

SYMBOL = "000001.SZ"
DAY = date(2026, 9, 4)


def _bars(
    prices: list[float],
    volumes: list[float] | None = None,
    start: datetime = datetime(2026, 9, 4, 9, 30),
    symbol: str = SYMBOL,
) -> pl.DataFrame:
    """构造规范的上午分钟序列: volume 单位为手, amount = close*volume*100(元)。"""
    volumes = volumes or [100.0] * len(prices)
    # 跳过午休: 09:30+120 根后进入 13:00
    times = []
    for i in range(len(prices)):
        if i < 120:
            times.append(start + timedelta(minutes=i))
        else:
            times.append(datetime(start.year, start.month, start.day, 13, 0) + timedelta(minutes=i - 120))
    return pl.DataFrame({
        "symbol": [symbol] * len(prices),
        "datetime": times,
        "open": prices,
        "high": [p * 1.01 for p in prices],
        "low": [p * 0.99 for p in prices],
        "close": prices,
        "volume": volumes,
        "amount": [p * v * 100.0 for p, v in zip(prices, volumes, strict=True)],
    })


# ══ 特征帧 ═══════════════════════════════════════════════


def test_feature_frame_vwap_and_pct():
    df = _bars([10.0, 10.2, 9.8])
    frame = build_feature_frame(df, prev_close={SYMBOL: 10.0})
    # vwap = 累计成交额 / (累计量(手)*100)
    assert frame["vwap"][2] == pytest.approx((10.0 + 10.2 + 9.8) / 3)
    assert frame["pct_vs_prev_close"][2] == pytest.approx(9.8 / 10.0 - 1)
    assert frame["pct_from_open"][2] == pytest.approx(9.8 / 10.0 - 1)
    assert frame["price"][2] == 9.8
    # 缺昨收 → null
    frame2 = build_feature_frame(df)
    assert frame2["pct_vs_prev_close"][2] is None


def test_feature_frame_vol_ratio_windows_and_nulls():
    # 量比: 当前N根量和 / 此前N根量和; 前 2N-1 根为 null
    prices = [10.0] * 12
    volumes = [100.0, 100.0, 100.0, 100.0, 100.0, 300.0, 100.0, 100.0, 900.0, 100.0, 100.0, 100.0]
    frame = build_feature_frame(_bars(prices, volumes))
    vr1 = frame["vol_ratio_1m_today"].to_list()
    assert vr1[0] is None                      # 无前值
    assert vr1[1] == pytest.approx(100.0 / 100.0)
    assert vr1[5] == pytest.approx(300.0 / 100.0)
    assert vr1[8] == pytest.approx(900.0 / 100.0)
    vr3 = frame["vol_ratio_3m_today"].to_list()
    assert vr3[0] is None and vr3[4] is None   # 3+3-1=5 根前不足
    # 第 6 根(idx5): [3,4,5]=100+100+300 vs [0,1,2]=300
    assert vr3[5] == pytest.approx(500.0 / 300.0)
    # 前窗口量为 0 → null(不伪装成 0)
    zero_start = build_feature_frame(_bars([10.0, 10.0, 10.0], [0.0, 0.0, 500.0]))
    assert zero_start["vol_ratio_1m_today"][2] is None


def test_feature_frame_rolling_window_never_crosses_lunch():
    # 上午最后一根的 5 分钟窗口不回看跨日; 下午重新预热
    n_am, n_pm = 8, 4
    am = _bars([10.0] * n_am, [100.0] * n_am)                       # 09:30-09:37
    pm = _bars([10.0] * n_pm, [100.0] * n_pm, start=datetime(2026, 9, 4, 13, 0))
    frame = build_feature_frame(pl.concat([am, pm]))
    vr = frame["vol_ratio_3m_today"].to_list()
    # 上午 8 根: idx5 起 3/3 窗口成立(idx5,6,7 非 null); 下午 4 根全部 null(窗口不足)
    assert vr[5] is not None and vr[7] is not None
    assert all(v is None for v in vr[n_am:n_am + n_pm])


def test_feature_frame_open_30m_and_day_extremes():
    frame = build_feature_frame(_bars([10.0 + 0.1 * i for i in range(32)]))
    o30h = frame["open_30m_high_dist"].to_list()
    assert all(v is None for v in o30h[:29])      # 开盘未满 30 分钟
    # _bars 里 high = price*1.01 → 第 30 根 close/开盘30分钟最高 = 1/1.01
    assert o30h[29] == pytest.approx(1.0 / 1.01 - 1)
    assert o30h[31] == pytest.approx(13.1 / (12.9 * 1.01) - 1)
    assert frame["day_high_dist"][5] == pytest.approx(1.0 / 1.01 - 1)
    # 累计最低 = 首根 low(10.0*0.99), close_5 = 10.5
    assert frame["day_low_dist"][5] == pytest.approx(10.5 / 9.9 - 1)


def test_feature_frame_cutoff_drops_incomplete_bar():
    df = _bars([10.0, 10.1, 10.2])
    frame = build_feature_frame(df, cutoff=datetime(2026, 9, 4, 9, 32))
    assert frame.height == 2


# ══ 校验与编译 ═══════════════════════════════════════════


def _intraday_sig(**overrides) -> dict:
    sig = {
        "id": "test_sig", "name": "测试", "kind": "entry",
        "timeframe": "intraday",
        "conditions": [{"left": "price", "op": "cross_up", "right": "field:vwap"}],
    }
    sig.update(overrides)
    return sig


def test_validate_intraday_accepts_and_rejects():
    custom_signals.validate(_intraday_sig())
    custom_signals.validate(_intraday_sig(
        conditions=[{"left": "vol_ratio_3m_today", "op": ">", "right": "3"}],
        min_bars=10,
    ))
    with pytest.raises(ValueError, match="盘中字段"):
        custom_signals.validate(_intraday_sig(conditions=[{"left": "ma5", "op": ">", "right": "1"}]))
    with pytest.raises(ValueError, match="运算符"):
        custom_signals.validate(_intraday_sig(conditions=[{"left": "price", "op": "~", "right": "1"}]))
    with pytest.raises(ValueError, match="日期偏移"):
        custom_signals.validate(_intraday_sig(
            conditions=[{"left": "price", "op": ">", "right": "1", "leftDays": 1}]
        ))
    with pytest.raises(ValueError, match="min_bars"):
        custom_signals.validate(_intraday_sig(min_bars=500))
    with pytest.raises(ValueError, match="timeframe"):
        custom_signals.validate(_intraday_sig(timeframe="weekly"))


def test_build_intraday_expressions_edge_semantics():
    # 价格下探再上穿 vwap: 上升沿恰好只在上穿那根 bar 为 true
    prices = [10.0, 10.0, 10.0, 10.0, 9.8, 9.7, 9.6, 9.6, 9.6, 10.0, 10.2, 10.3]
    frame = build_feature_frame(_bars(prices))
    exprs = custom_signals.build_intraday_expressions([_intraday_sig()])
    col = custom_signals.intraday_column_name("test_sig")
    assert col == "csgi_test_sig"
    out = custom_signals.apply_intraday_edges(frame, exprs)
    fired = [i for i, v in enumerate(out[col].to_list()) if v]
    assert len(fired) == 1
    # idx8: 9.6 < vwap; idx9: 10.0 > vwap → 上穿在第 9 根(0 起)
    assert fired[0] == 9

    # 比较条件的上升沿: 持续满足只触发一次(本序列条件自首根即为真 → 只在回升的 idx9 触发)
    sig2 = _intraday_sig(id="test_state", conditions=[{"left": "price", "op": ">", "right": "9.65"}])
    exprs2 = custom_signals.build_intraday_expressions([sig2])
    out2 = custom_signals.apply_intraday_edges(frame, exprs2)
    fired2 = [i for i, v in enumerate(out2["csgi_test_state"].to_list()) if v]
    assert fired2 == [9]

    # 振荡序列: 每次 false→true 各触发一次
    osc = build_feature_frame(_bars([10.0, 9.6, 10.0, 9.6, 10.0]))
    exprs3 = custom_signals.build_intraday_expressions([sig2])
    out3 = custom_signals.apply_intraday_edges(osc, exprs3)
    assert [i for i, v in enumerate(out3["csgi_test_state"].to_list()) if v] == [2, 4]


# ══ v1 黄金等价: 旧累计循环算法作参照 ═════════════════════


def _legacy_v1_triggers(prices: list[float], prev_close: float | None) -> dict[str, int]:
    """复刻 v1 IntradaySignalEvaluator 的判定(逐 bar 累计, 边沿触发)。"""
    cum_vol = cum_amt = 0.0
    fired: dict[str, int] = {}
    prev_price = prev_vwap = None
    for i, p in enumerate(prices):
        cum_vol += 100.0
        cum_amt += p * 100.0 * 100.0
        vwap = cum_amt / (cum_vol * 100.0)
        if i >= 1:
            if prev_price <= prev_vwap and p > vwap:
                fired.setdefault("avg_up", i)
            if prev_price >= prev_vwap and p < vwap:
                fired.setdefault("avg_down", i)
            if prev_close and prev_price <= prev_close and p > prev_close:
                fired.setdefault("zero_up", i)
            if prev_close and prev_price >= prev_close and p < prev_close:
                fired.setdefault("zero_down", i)
        prev_price, prev_vwap = p, vwap
    return fired


@pytest.mark.parametrize("prices,prev_close", [
    ([10.0, 10.0, 10.0, 10.0, 9.8, 9.7, 9.6, 9.6, 9.6, 10.0, 10.2, 10.3], 10.0),
    ([9.0, 9.1, 9.2, 9.3, 9.4, 9.3, 9.2, 9.1, 9.0, 8.9, 8.8, 8.7], 9.25),
    ([10.0, 9.9, 10.1, 9.8, 10.2, 9.7, 10.3, 9.6, 10.4, 9.5, 10.5, 9.4], 9.95),
])
def test_evaluator_matches_legacy_v1(prices, prev_close):
    """新评估器逐 bar 喂入, 触发时点必须与 v1 算法完全一致。"""
    df = _bars(prices)
    evaluator = IntradaySignalEvaluator()
    got: dict[str, int] = {}
    for t in range(1, len(prices) + 1):
        now = df["datetime"][t - 1] + timedelta(minutes=1)
        rows = evaluator.evaluate(
            df.head(t), symbols={SYMBOL}, prev_close={SYMBOL: prev_close},
            asset_type="stock", now=now,
        )
        for r in rows:
            if r.get("signal_intraday_avg_cross_up"):
                got.setdefault("avg_up", t - 1)
            if r.get("signal_intraday_avg_cross_down"):
                got.setdefault("avg_down", t - 1)
            if r.get("signal_intraday_zero_cross_up"):
                got.setdefault("zero_up", t - 1)
            if r.get("signal_intraday_zero_cross_down"):
                got.setdefault("zero_down", t - 1)
    assert got == _legacy_v1_triggers(prices, prev_close)


def test_evaluator_no_refire_without_new_bar():
    prices = [10.0, 9.0, 10.5]
    df = _bars(prices)
    evaluator = IntradaySignalEvaluator()
    # 逐根喂入: 首轮只建状态; 新 bar 出现才可能触发; 同批 bar 重跑不重复触发
    fired: list[dict] = []
    for t in range(1, len(prices) + 1):
        now = df["datetime"][t - 1] + timedelta(minutes=1)
        fired += evaluator.evaluate(
            df.head(t), symbols={SYMBOL}, prev_close={SYMBOL: 10.0}, asset_type="stock", now=now,
        )
    assert fired                       # 9.0 下穿 / 10.5 上穿均有触发
    now3 = df["datetime"][2] + timedelta(minutes=1)
    again = evaluator.evaluate(df, symbols={SYMBOL}, prev_close={SYMBOL: 10.0}, asset_type="stock", now=now3)
    assert again == []                  # 无新 bar → 不重复触发


def test_evaluator_custom_csgi_signal_and_inject():
    sig = _intraday_sig(id="my_intraday", conditions=[{"left": "price", "op": "cross_up", "right": 10.05}])
    prices = [10.0, 9.9, 9.8, 10.1, 10.2, 10.3]
    df = _bars(prices)
    evaluator = IntradaySignalEvaluator()
    fired_rows = []
    for t in range(1, len(prices) + 1):
        now = df["datetime"][t - 1] + timedelta(minutes=1)
        fired_rows += evaluator.evaluate(
            df.head(t), symbols={SYMBOL}, prev_close={}, asset_type="stock",
            now=now, signals=[sig],
        )
    # 上穿 10.05 发生在 idx3 (10.1)
    assert any(r.get("csgi_my_intraday") for r in fired_rows)
    assert len([r for r in fired_rows if r.get("csgi_my_intraday")]) == 1

    # inject 的契约是"单桶结果": 只传最后一个触发桶的行
    last_bucket = fired_rows[-1:] if fired_rows else []
    enriched = pl.DataFrame({"symbol": [SYMBOL, "999999.SZ"], "close": [10.0, 5.0]})
    injected = evaluator.inject(enriched, last_bucket)
    assert injected.height == 2                          # 单桶单行, join 不膨胀
    assert injected["csgi_my_intraday"].to_list() == [True, False]   # 未触发标的补 False
    assert set(injected.columns) >= {"signal_intraday_avg_cross_up", "signal_intraday_avg_cross_down"}


def test_uses_intraday_signals_matches_csgi_fields():
    assert uses_intraday_signals({"conditions": [{"op": "truth", "field": "signal_intraday_avg_cross_up"}]})
    assert uses_intraday_signals({"conditions": [{"op": "truth", "field": "csgi_my_intraday"}]})
    assert not uses_intraday_signals({"conditions": [{"op": "truth", "field": "csg_daily_sig"}]})
    assert not uses_intraday_signals({"conditions": [{"op": ">", "field": "close", "value": 1}]})


# ══ 引擎注入 + 加载缓存 ═══════════════════════════════════


def _engine(tmp_path: Path):
    from app.strategy.engine import StrategyEngine
    custom_dir = tmp_path / "strategies" / "custom"
    custom_dir.mkdir(parents=True, exist_ok=True)
    return StrategyEngine(strategy_dirs=[custom_dir])


def test_engine_injects_csgi_columns_into_minute_frame(tmp_path: Path):
    sig = _intraday_sig(id="eng_sig", conditions=[{"left": "price", "op": "cross_up", "right": "field:vwap"}])
    sig_dir = tmp_path / "user_data" / "custom_signals"
    sig_dir.mkdir(parents=True, exist_ok=True)
    (sig_dir / "eng_sig.json").write_text(json.dumps(sig), encoding="utf-8")

    engine = _engine(tmp_path)
    assert engine._user_data_dir() == tmp_path
    prices = [10.0, 10.0, 9.0, 9.0, 10.5, 10.6]
    injected = engine._inject_intraday_signal_columns(_bars(prices))
    assert "csgi_eng_sig" in injected.columns
    fired = [i for i, v in enumerate(injected["csgi_eng_sig"].to_list()) if v]
    assert fired == [4]    # idx4 上穿 vwap
    # 定义缓存指纹失效: 改文件后引擎立刻读到新定义
    (sig_dir / "eng_sig.json").write_text(json.dumps(
        _intraday_sig(id="eng_sig", conditions=[{"left": "price", "op": "<", "right": "9.5"}]),
    ), encoding="utf-8")
    injected2 = engine._inject_intraday_signal_columns(_bars(prices))
    assert injected2["csgi_eng_sig"].to_list()[2] is True or injected2["csgi_eng_sig"].to_list()[2] == True  # noqa: E712


def test_engine_skips_injection_without_definitions(tmp_path: Path):
    engine = _engine(tmp_path)
    df = _bars([10.0, 10.1])
    out = engine._inject_intraday_signal_columns(df)
    assert out is df or out.equals(df)


# ══ 回放 API ═════════════════════════════════════════════


def _seed_repo(tmp_path: Path):
    from app.tickflow.repository import DataStore, KlineRepository

    def minute(day: str, prices: list[float]):
        part = tmp_path / "kline_minute" / f"date={day}" / "part.parquet"
        part.parent.mkdir(parents=True, exist_ok=True)
        _bars(prices, start=datetime.fromisoformat(f"{day}T09:30:00")).with_columns(
            pl.col("datetime").cast(pl.Datetime("us"))
        ).write_parquet(part)

    def daily(day: str, closes: dict[str, float]):
        part = tmp_path / "kline_daily" / f"date={day}" / "part.parquet"
        part.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"symbol": list(closes), "close": list(closes.values())}).write_parquet(part)

    minute("2026-09-03", [10.0, 9.9, 9.8, 9.9, 10.0, 10.1])
    minute("2026-09-04", [10.0, 10.0, 9.0, 9.0, 10.5, 10.6])
    daily("2026-09-02", {SYMBOL: 9.95})
    daily("2026-09-03", {SYMBOL: 10.0})
    return KlineRepository(DataStore(tmp_path))


def test_intraday_replay_endpoint(tmp_path: Path):
    from app.api.signals import IntradayReplayRequest, intraday_replay

    repo = _seed_repo(tmp_path)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(repo=repo)))

    sig = _intraday_sig(id="replay_sig")
    sig_dir = tmp_path / "user_data" / "custom_signals"
    sig_dir.mkdir(parents=True, exist_ok=True)
    (sig_dir / "replay_sig.json").write_text(json.dumps(sig), encoding="utf-8")
    daily_sig = {
        "id": "daily_sig", "name": "日线信号", "kind": "entry",
        "conditions": [{"left": "close", "op": ">", "right": "1"}],
    }
    (sig_dir / "daily_sig.json").write_text(json.dumps(daily_sig), encoding="utf-8")

    result = intraday_replay(IntradayReplayRequest(
        signal_id="replay_sig", start_date="2026-09-03", end_date="2026-09-04",
        symbols=[SYMBOL],
    ), request)
    assert result["days_scanned"] == 2
    times = [(t["date"], t["time"]) for t in result["triggers"]]
    # 09-03: 10.0→9.x→10.0 上穿在 idx4(09:34); 09-04: 上穿在 idx4(09:34)
    assert times == [("2026-09-03", "09:34:00"), ("2026-09-04", "09:34:00")]

    # 日线信号不可回放
    with pytest.raises(Exception, match="盘中"):
        intraday_replay(IntradayReplayRequest(
            signal_id="daily_sig", start_date="2026-09-03", end_date="2026-09-04",
            symbols=[SYMBOL],
        ), request)


# ══ 无成交额分钟源 VWAP 回退 + 日线编译静默跳过 + 实盘回放 ════════


def test_feature_frame_vwap_fallback_when_amount_null_or_missing():
    # amount 全 null(腾讯等分钟源常见): 用典型价 HLC3 = (high+low+close)/3 按量加权
    df_null = _bars([10.0, 10.2, 9.8], [100.0, 200.0, 100.0]).with_columns(
        pl.lit(None, dtype=pl.Float64).alias("amount")
    )
    frame_null = build_feature_frame(df_null)
    expected_vwap = (10.0 * 100.0 + 10.2 * 200.0 + 9.8 * 100.0) / 400.0
    assert frame_null["vwap"][2] == pytest.approx(expected_vwap)

    # amount 全 0 但有成交量: 同样回退估算, 避免算出 vwap=0
    df_zero = df_null.with_columns(pl.lit(0.0, dtype=pl.Float64).alias("amount"))
    assert build_feature_frame(df_zero)["vwap"][2] == pytest.approx(expected_vwap)

    # 完全不含 amount 列: 仍可构造特征帧并算 vwap
    df_no_amt = df_null.drop("amount")
    assert build_feature_frame(df_no_amt)["vwap"][2] == pytest.approx(expected_vwap)

    # 成交量为 0 时保持 null(绝不把无成交伪装成 0)
    df_zero_vol = _bars([10.0, 10.2], [0.0, 0.0]).with_columns(
        pl.lit(None, dtype=pl.Float64).alias("amount")
    )
    assert build_feature_frame(df_zero_vol)["vwap"].to_list() == [None, None]


def test_daily_compile_skips_intraday_signals_without_warning(caplog):
    daily_sig = {
        "id": "daily_above_ma5", "name": "站上5日线", "kind": "entry",
        "conditions": [{"left": "close", "op": ">", "right": "field:ma5"}],
    }
    intraday_down = _intraday_sig(
        id="vwap_cross_down",
        conditions=[{"left": "price", "op": "cross_down", "right": "field:vwap"}],
    )
    intraday_up = _intraday_sig(
        id="vwap_cross_up",
        conditions=[{"left": "price", "op": "cross_up", "right": "field:vwap"}],
    )
    with caplog.at_level("WARNING", logger="app.strategy.custom_signals"):
        exprs_hist = custom_signals.build_expressions([daily_sig, intraday_down, intraday_up])
        exprs_today = custom_signals.build_expressions_prev([daily_sig, intraday_down, intraday_up], set())
    assert list(exprs_hist.keys()) == ["csg_daily_above_ma5"]
    assert list(exprs_today.keys()) == ["csg_daily_above_ma5"]
    assert caplog.records == []


def test_replay_2026_12_14_core_group_csgi_vwap_cross(monkeypatch, tmp_path):
    """用 2026-12-14 早盘荣联/中京/九阳真实分时(amount=null)端到端回放组作用域 csgi_ 监控规则。"""
    from app.config import settings
    from app.services import watchlist
    from app.strategy.monitor import MonitorRuleEngine

    monkeypatch.setattr(settings, "data_dir", tmp_path)
    _, group = watchlist.create_group("核心监控组")
    gid = group["id"]
    for sym in ("002642.SZ", "002579.SZ", "002242.SZ"):
        watchlist.add(sym, group_id=gid)

    raw_samples = {
        "002642.SZ": [
            ("09:30", 15.1, 15.1, 15.1, 15.1, 113430.0),
            ("09:31", 14.9, 14.9, 14.38, 14.4, 164091.0),
            ("09:32", 14.4, 14.4, 12.88, 13.34, 172805.0),
            ("09:33", 13.49, 13.78, 13.45, 13.5, 101823.0),
            ("09:34", 13.63, 13.79, 13.63, 13.65, 41553.0),
            ("09:35", 13.64, 13.82, 13.64, 13.78, 37711.0),
            ("09:36", 13.84, 13.87, 13.78, 13.8, 30841.0),
            ("09:37", 13.81, 13.92, 13.8, 13.83, 39506.0),
            ("09:38", 13.81, 13.97, 13.81, 13.97, 25487.0),
            ("09:39", 13.96, 14.09, 13.96, 14.04, 29057.0),
            ("09:40", 14.0, 14.13, 13.93, 14.13, 24398.0),
            ("09:41", 14.09, 14.09, 13.75, 13.79, 24213.0),
            ("09:42", 13.8, 13.83, 13.63, 13.65, 28073.0),
        ],
        "002579.SZ": [
            ("09:30", 15.77, 15.77, 15.77, 15.77, 17824.0),
            ("09:31", 15.76, 15.76, 15.44, 15.61, 50150.0),
            ("09:32", 15.6, 15.77, 15.59, 15.77, 31233.0),
            ("09:33", 15.76, 15.77, 15.62, 15.63, 18428.0),
            ("09:34", 15.67, 15.74, 15.67, 15.72, 14537.0),
            ("09:35", 15.71, 15.8, 15.71, 15.8, 15467.0),
        ],
        "002242.SZ": [
            ("09:30", 37.1, 37.1, 37.1, 37.1, 17252.0),
            ("09:31", 37.12, 37.46, 36.39, 36.39, 41096.0),
            ("09:32", 36.39, 37.4, 36.39, 36.9, 19438.0),
            ("09:33", 36.8, 37.5, 36.63, 37.41, 12751.0),
            ("09:34", 37.4, 37.4, 36.9, 37.3, 11039.0),
            ("09:35", 37.3, 37.8, 37.3, 37.8, 8210.0),
        ],
    }
    rows = []
    for sym, bars in raw_samples.items():
        for hhmm, op, hi, lo, cl, vol in bars:
            rows.append({
                "symbol": sym,
                "datetime": datetime.fromisoformat(f"2026-12-14T{hhmm}:00"),
                "open": op, "high": hi, "low": lo, "close": cl,
                "volume": vol, "amount": None,
            })
    minute_df = pl.DataFrame(rows, schema={
        "symbol": pl.Utf8, "datetime": pl.Datetime("us"),
        "open": pl.Float64, "high": pl.Float64, "low": pl.Float64,
        "close": pl.Float64, "volume": pl.Float64, "amount": pl.Float64,
    })

    intraday_defs = [
        _intraday_sig(id="vwap_cross_down", conditions=[{"left": "price", "op": "cross_down", "right": "field:vwap"}]),
        _intraday_sig(id="vwap_cross_up", conditions=[{"left": "price", "op": "cross_up", "right": "field:vwap"}]),
    ]
    engine = MonitorRuleEngine()
    engine.set_rules([
        {
            "id": "klg_core_vwap_cross_down", "name": "核心组·下穿分时均价",
            "type": "signal", "asset_type": "stock",
            "scope": "watchlist_group", "group_id": gid, "symbols": [],
            "logic": "and", "conditions": [{"field": "csgi_vwap_cross_down", "op": "truth"}],
            "cooldown_seconds": 0, "enabled": True,
        },
        {
            "id": "klg_core_vwap_cross_up", "name": "核心组·上穿分时均价",
            "type": "signal", "asset_type": "stock",
            "scope": "watchlist_group", "group_id": gid, "symbols": [],
            "logic": "and", "conditions": [{"field": "csgi_vwap_cross_up", "op": "truth"}],
            "cooldown_seconds": 0, "enabled": True,
        },
    ])
    symbols = engine.intraday_signal_symbols("stock")
    assert symbols == {"002642.SZ", "002579.SZ", "002242.SZ"}

    evaluator = IntradaySignalEvaluator()
    hits: dict[str, set[str]] = {"klg_core_vwap_cross_down": set(), "klg_core_vwap_cross_up": set()}
    for minute_offset in range(13):
        now = datetime(2026, 12, 14, 9, 31) + timedelta(minutes=minute_offset)
        fired = evaluator.evaluate(
            minute_df, symbols=symbols, prev_close={}, asset_type="stock",
            now=now, signals=intraday_defs,
        )
        snapshot = pl.DataFrame({
            "symbol": ["002642.SZ", "002579.SZ", "002242.SZ"],
            "name": ["荣联科技", "中京电子", "九阳股份"],
            "close": [14.0, 15.7, 37.0],
            "change_pct": [0.0, 0.0, 0.0],
        })
        eval_df = evaluator.inject(snapshot, fired)
        for ev in engine.evaluate(eval_df, asset_type="stock"):
            hits[ev["rule_id"]].add(ev["symbol"])

    assert hits["klg_core_vwap_cross_down"] == {"002642.SZ", "002579.SZ", "002242.SZ"}
    assert hits["klg_core_vwap_cross_up"] == {"002642.SZ", "002579.SZ", "002242.SZ"}
