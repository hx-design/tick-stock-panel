"""监控评估帧的注册表因子列接入 (2026-12-11 规则空转事故)。

事故链: 自定义信号 csg_core_below_ma5 的条件引用注册表虚拟因子 ma5_bias;
历史路径 (compute_signals) 注入前会经 materialize_factor_columns 补算因子列,
而实时监控路径 (compute_enriched_today) 只调 inject 不补算 → ma5_bias 缺列,
信号被 inject 告警跳过 → 引用该信号的监控规则 (klg_core_below_ma5) 盘中空转。

本文件断言: 实时路径与历史路径同口径 — 引用注册表因子的自定义信号列
必须在监控评估帧上出现, 且取值正确。
"""
from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from app.indicators.pipeline import compute_enriched_today
from app.strategy import custom_signals


@pytest.fixture(autouse=True)
def _ma5_bias_signal(monkeypatch):
    """注入引用 ma5_bias 的自定义信号 — 不依赖运行目录的用户数据。"""
    from app.indicators import pipeline

    sigs = [{
        # id 不带前缀: 输出列 = csg_{id} = csg_test_below_ma5
        "id": "test_below_ma5", "name": "跌破五日线(测试)", "kind": "both",
        "enabled": True, "column": None,
        "conditions": [
            {"left": "ma5_bias", "op": "<", "right": "0", "leftDays": 0, "rightDays": 0},
        ],
    }]
    prev_fields = custom_signals.prev_day_fields(sigs)
    monkeypatch.setattr(
        pipeline, "_custom_signal_exprs_today",
        custom_signals.build_expressions_prev(sigs, prev_fields),
    )
    monkeypatch.setattr(pipeline, "_custom_prev_fields_cache", prev_fields)


def _live_state() -> pl.DataFrame:
    # ma5 部分和 40 + 当日 close → ma5 = (40 + close) / 5
    return pl.DataFrame({
        "symbol": ["600001.SH"],
        "ema5": [10.0], "ema10": [10.0], "ema20": [10.0], "ema30": [10.0], "ema60": [10.0],
        "macd_dea": [0.0], "kdj_k": [50.0], "kdj_d": [50.0], "atr_14": [0.2],
        "close": [10.0], "high": [10.1], "low": [9.9], "annual_vol_20d": [0.1],
        "_ema12": [10.0], "_ema26": [10.0], "_adj_factor": [1.0],
        "_vol_19d_pct_sum": [0.0], "_vol_19d_pct_sq_sum": [0.0],
        "_prev_consec_up": pl.Series([0], dtype=pl.UInt32),
        "_prev_consec_down": pl.Series([0], dtype=pl.UInt32),
        "_ma5_partial_sum": [40.0], "_ma10_partial_sum": [90.0],
        "_ma20_partial_sum": [190.0], "_ma30_partial_sum": [290.0], "_ma60_partial_sum": [590.0],
        "_boll_partial_sum": [190.0], "_boll_partial_sq_sum": [1900.0],
        "_high_59d": [10.1], "_low_59d": [9.9],
        "_close_5d_ago": [10.0], "_close_10d_ago": [10.0], "_close_20d_ago": [10.0],
        "_close_30d_ago": [10.0], "_close_60d_ago": [10.0],
        "_vol_ma5_partial_sum": [4000.0], "_vol_ma10_partial_sum": [9000.0],
        "_vol_ma5_prev_sum": [5000.0],
        "_kdj_8d_low": [9.9], "_kdj_8d_high": [10.1], "_window_len": [59],
        "_rsi_avg_gain_6": [0.01], "_rsi_avg_loss_6": [0.01],
        "_rsi_avg_gain_14": [0.01], "_rsi_avg_loss_14": [0.01],
        "_rsi_avg_gain_24": [0.01], "_rsi_avg_loss_24": [0.01],
    })


def _previous_enriched() -> pl.DataFrame:
    return pl.DataFrame({
        "symbol": ["600001.SH"],
        "ma5": [10.0], "ma10": [10.0], "ma20": [10.0], "ma60": [10.0],
        "macd_dif": [0.0], "macd_dea": [0.0],
        "boll_upper": [10.2], "boll_lower": [9.8], "close": [10.0],
    })


def _today_rows(close: float) -> pl.DataFrame:
    today = date(2026, 12, 11)
    return pl.DataFrame({
        "symbol": ["600001.SH"], "date": [today],
        "open": [close], "high": [close], "low": [close], "close": [close],
        "volume": [1000.0], "amount": [close * 1000.0], "prev_close": [10.0],
    })


def _instruments() -> pl.DataFrame:
    today = date(2026, 12, 11)
    return pl.DataFrame({
        "symbol": ["600001.SH"], "name": ["测试股"],
        "float_shares": [1_000_000.0], "limit_up": [11.0], "limit_down": [9.0],
        "as_of": [today],
    })


def test_monitor_frame_materializes_factor_columns_for_custom_signals():
    # close 9.0 < ma5 (40+9)/5 = 9.8 → ma5_bias < 0 → 信号为 True
    result = compute_enriched_today(
        _live_state(), _previous_enriched(), _today_rows(9.0), _instruments(),
    )
    assert "csg_test_below_ma5" in result.columns, "引用 ma5_bias 的信号列必须出现在监控评估帧"
    assert result["csg_test_below_ma5"].to_list() == [True]


def test_monitor_frame_factor_signal_stays_false_above_ma5():
    # close 10.5 > ma5 (40+10.5)/5 = 10.1 → ma5_bias > 0 → 信号为 False
    result = compute_enriched_today(
        _live_state(), _previous_enriched(), _today_rows(10.5), _instruments(),
    )
    assert "csg_test_below_ma5" in result.columns
    assert result["csg_test_below_ma5"].to_list() == [False]
