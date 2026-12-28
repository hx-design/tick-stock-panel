"""每日市场情绪仪表盘 (sentiment_dashboard) 测试。

覆盖:
- derive_judgments: 固定口径涨停/跌停/炸板判定、昨日涨停池、开盘/收盘溢价
  (含除权日参考价还原);
- compute_daily_metrics: 日级聚合 (涨跌停/炸板率/首板/1进2/溢价中位数/大面/核按钮/MA20宽度);
- _apply_universe: ST 与北交所剔除、停牌行过滤;
- compute_gate: 防守/轻仓/出击 三档与高位分位条件;
- render_markdown / write_outputs / build_dashboard: 端到端 (tmp 数据区)。
"""
from __future__ import annotations

import json
from datetime import date, timedelta

import polars as pl

from app.services import sentiment_dashboard as sd

# ───────────────────────── 判定与溢价 ─────────────────────────


def _jud_frame(rows: list[dict]) -> pl.DataFrame:
    """构造 derive_judgments 输入帧: 每行已含判定价与连板数。"""
    base = {
        "symbol": [], "date": [], "open": [], "close": [], "raw_close": [],
        "raw_high": [], "limit_up_price": [], "limit_down_price": [],
        "consecutive_limit_ups": [],
    }
    for r in rows:
        for k in base:
            base[k].append(r[k])
    return pl.DataFrame(base, schema_overrides={"date": pl.Date})


def test_derive_judgments_limit_up_down_broken():
    """收盘封板=涨停; 触板未封=炸板; 跌停按判定价; 无涨跌幅日(null 价)一律不成立。"""
    df = _jud_frame([
        # A: 涨停 (raw_close == limit price)
        dict(symbol="600001.SH", date=date(2026, 1, 5), open=10.5, close=11.0,
             raw_close=11.0, raw_high=11.0, limit_up_price=10.995,
             limit_down_price=9.005, consecutive_limit_ups=1),
        # B: 炸板 (high 触板, close 未封)
        dict(symbol="600002.SH", date=date(2026, 1, 5), open=10.2, close=10.4,
             raw_close=10.4, raw_high=11.0, limit_up_price=10.995,
             limit_down_price=9.005, consecutive_limit_ups=0),
        # C: 跌停
        dict(symbol="600003.SH", date=date(2026, 1, 5), open=9.5, close=9.0,
             raw_close=9.0, raw_high=9.6, limit_up_price=10.995,
             limit_down_price=9.005, consecutive_limit_ups=0),
        # D: 无涨跌幅限制日 (判定价 null)
        dict(symbol="600004.SH", date=date(2026, 1, 5), open=15.0, close=18.0,
             raw_close=18.0, raw_high=19.0, limit_up_price=None,
             limit_down_price=None, consecutive_limit_ups=0),
    ])
    out = sd.derive_judgments(df).filter(pl.col("date") == date(2026, 1, 5))
    by = {r["symbol"]: r for r in out.to_dicts()}
    assert by["600001.SH"]["_is_limit_up"] and not by["600001.SH"]["_is_broken"]
    assert by["600002.SH"]["_is_broken"] and not by["600002.SH"]["_is_limit_up"]
    assert by["600003.SH"]["_is_limit_down"]
    assert not by["600004.SH"]["_is_limit_up"]
    assert not by["600004.SH"]["_is_limit_down"]
    assert not by["600004.SH"]["_is_broken"]


def test_derive_judgments_prev_cohort_and_premium():
    """昨日涨停池按 _prev_consec 派生; 溢价以昨收为参考。"""
    df = _jud_frame([
        dict(symbol="600001.SH", date=date(2026, 1, 5), open=10.0, close=10.0,
             raw_close=10.0, raw_high=10.2, limit_up_price=10.45,
             limit_down_price=8.55, consecutive_limit_ups=1),
        # 昨日涨停(昨 consec=1), 今开 +2% / 收 -1%
        dict(symbol="600001.SH", date=date(2026, 1, 6), open=10.2, close=9.9,
             raw_close=9.9, raw_high=10.4, limit_up_price=10.45 - 0.9 + 0.005,
             limit_down_price=8.55, consecutive_limit_ups=0),
        dict(symbol="600002.SH", date=date(2026, 1, 5), open=20.0, close=20.0,
             raw_close=20.0, raw_high=20.0, limit_up_price=20.9,
             limit_down_price=18.1, consecutive_limit_ups=0),
        dict(symbol="600002.SH", date=date(2026, 1, 6), open=20.0, close=20.0,
             raw_close=20.0, raw_high=20.0, limit_up_price=20.9,
             limit_down_price=18.1, consecutive_limit_ups=0),
    ])
    out = sd.derive_judgments(df)
    by = {(r["symbol"], r["date"]): r for r in out.to_dicts()}
    a6 = by[("600001.SH", date(2026, 1, 6))]
    assert a6["_prev_limit_up"] and a6["_prev_consec"] == 1
    b6 = by[("600002.SH", date(2026, 1, 6))]
    assert not b6["_prev_limit_up"]
    # 溢价: 参考价 = 昨收 10.0; 开盘 10.2 → +2%; 收盘 9.9 → -1%
    assert abs(a6["_open_premium"] - 0.02) < 1e-9
    assert abs(a6["_close_premium"] - 0.01 * -1) < 1e-9


def test_derive_judgments_ex_dividend_reference_price():
    """除权日: 参考价 = 前复权昨收 / 当日复权比例 (= 除权参考价), 而非原始昨收。

    实例来自 000596.SZ 2026-12-28 (每股派 1 元, 昨收 104.55, 参考价 103.55)。
    """
    df = _jud_frame([
        # 昨日: 原始收 104.55, 前复权收 103.55 (r = 0.990435…)
        dict(symbol="000596.SZ", date=date(2026, 12, 25), open=104.61, close=103.55,
             raw_close=104.55, raw_high=106.5, limit_up_price=None,
             limit_down_price=None, consecutive_limit_ups=1),
        # 今日除权: r = 1.0, 原始开 103.88 / 收 103.4
        dict(symbol="000596.SZ", date=date(2026, 12, 28), open=103.88, close=103.4,
             raw_close=103.4, raw_high=107.38, limit_up_price=None,
             limit_down_price=None, consecutive_limit_ups=0),
    ])
    out = sd.derive_judgments(df)
    today = out.filter(pl.col("date") == date(2026, 12, 28)).row(0, named=True)
    # 开盘溢价 = 103.88 / 103.55 - 1; 收盘溢价 = 103.4 / 103.55 - 1
    assert abs(today["_open_premium"] - (103.88 / 103.55 - 1)) < 1e-9
    assert abs(today["_close_premium"] - (103.4 / 103.55 - 1)) < 1e-9
    assert today["_prev_limit_up"]


# ───────────────────────── 日级聚合 ─────────────────────────


def _metric_frame():
    """两日 × 六标的: D1 造 5 个首板, D2 观察 1进2 / 溢价 / 大面 / 核按钮 / 炸板。"""
    d1, d2 = date(2026, 1, 5), date(2026, 1, 6)
    rows = []

    def add(sym, day, open_, close, raw_close, raw_high, limit_up, limit_down, consec):
        rows.append(dict(
            symbol=sym, date=day, open=open_, close=close, raw_close=raw_close,
            raw_high=raw_high, limit_up_price=limit_up, limit_down_price=limit_down,
            consecutive_limit_ups=consec,
        ))

    # D1: 5 个首板 (consec=1, 收盘=涨停价), 1 个平盘股
    for i in range(5):
        add(f"60000{i + 1}.SH", d1, 10.0, 11.0, 11.0, 11.0, 10.995, 9.005, 1)
    add("600010.SH", d1, 10.0, 10.0, 10.0, 10.1, 10.45, 8.55, 0)

    # D2: 600001 再涨停 (1进2 成功, 开=收=12.1)
    add("600001.SH", d2, 12.1, 12.1, 12.1, 12.1, 12.095, 9.895, 2)
    # 600002 高开 +5% 收 -6% → 大面
    add("600002.SH", d2, 11.55, 10.3, 10.3, 11.8, 12.095, 9.895, 0)
    # 600003 收 9.9 → 跌停 (核按钮)
    add("600003.SH", d2, 10.5, 9.9, 9.9, 10.6, 12.095, 9.905, 0)
    # 600004/600005 平盘出场 (溢价 0)
    add("600004.SH", d2, 11.0, 11.0, 11.0, 11.2, 12.095, 9.895, 0)
    add("600005.SH", d2, 11.0, 11.0, 11.0, 11.2, 12.095, 9.895, 0)
    # 600010 今日炸板: high 触板 12.095+, 收 10.5
    add("600010.SH", d2, 10.2, 10.5, 10.5, 12.1, 12.095, 9.895, 0)

    # ma20/change_pct: 聚合需要, 手工补列 (derive 不依赖, 聚合读)
    df = _jud_frame(rows).sort(["symbol", "date"])
    return df.with_columns(
        pl.lit(0.0).alias("change_pct"),
        pl.lit(10.0).alias("ma20"),
        pl.lit(1000.0).alias("volume"),
    )


def test_compute_daily_metrics():
    df = sd.derive_judgments(_metric_frame())
    rows = sd.compute_daily_metrics(df)
    assert [r["date"] for r in rows] == ["2026-01-05", "2026-01-06"]
    d1, d2 = rows
    # D1: 5 涨停 0 炸板, 首板 5, 连板 0, 最高 1 板
    assert d1["limit_up"] == 5 and d1["broken"] == 0
    assert d1["first_board"] == 5 and d1["ge2_count"] == 0 and d1["max_boards"] == 1
    assert d1["broken_rate"] == 0.0 and d1["seal_rate"] == 1.0
    # D2: 涨停 1 (600001), 炸板 1 (600010), 首板 0, 连板 1, 最高 2 板
    assert d2["limit_up"] == 1 and d2["broken"] == 1
    assert d2["first_board"] == 0 and d2["ge2_count"] == 1 and d2["max_boards"] == 2
    assert d2["broken_rate"] == 0.5 and d2["seal_rate"] == 0.5
    # 1进2: 池 5, 成功 1 → 0.2
    assert d2["promo_1to2_pool"] == 5 and d2["promo_1to2"] == 0.2
    # 昨日涨停池: 5 家 (今日均有行情)
    assert d2["cohort_count"] == 5
    # 溢价中位数: 开盘 [10%, 5%, -4.5%(10.5/11-1), 0, 0] → 中位 0;
    #             收盘 [10%, -6.36%, -10%, 0, 0] → 中位 0
    assert d2["open_premium_median"] == 0.0
    assert d2["close_premium_median"] == 0.0
    # 大面: 600002 (-6.36%) 与 600003 (-10%) → 2; 核按钮: 600003 → 1
    assert d2["big_face"] == 2 and d2["nuke"] == 1
    # MA20 宽度: D2 收盘 >= 10 的有 5/6 (仅 600003 收 9.9 在下方)
    assert d2["above_ma20_pct"] == round(5 / 6, 4)


def test_compute_daily_metrics_promo_pool_below_minimum():
    """1进2 样本池 < 5 → null (不伪装成 0)。"""
    d1, d2 = date(2026, 1, 5), date(2026, 1, 6)
    rows = [
        dict(symbol="600001.SH", date=d1, open=10.0, close=11.0, raw_close=11.0,
             raw_high=11.0, limit_up_price=10.995, limit_down_price=9.005,
             consecutive_limit_ups=1),
        dict(symbol="600001.SH", date=d2, open=12.1, close=12.1, raw_close=12.1,
             raw_high=12.1, limit_up_price=12.095, limit_down_price=9.895,
             consecutive_limit_ups=2),
    ]
    df = sd.derive_judgments(_jud_frame(rows)).with_columns(
        pl.lit(0.0).alias("change_pct"), pl.lit(10.0).alias("ma20"),
    )
    out = sd.compute_daily_metrics(df)
    assert out[1]["promo_1to2_pool"] == 1
    assert out[1]["promo_1to2"] is None


# ───────────────────────── 口径过滤 ─────────────────────────


def test_apply_universe_excludes_st_bj_and_halt():
    df = pl.DataFrame({
        "symbol": ["600001.SH", "600002.SH", "800001.BJ", "600003.SH", "600004.SH"],
        "volume": [100.0, 100.0, 100.0, 0.0, 0.0],
        "change_pct": [0.01, 0.02, 0.03, 0.0, None],
    })
    out = sd._apply_universe(df, frozenset({"600002.SH"}))
    # ST(600002) 与北交所被剔除; volume=0 且无涨跌幅的停牌行被剔除;
    # volume=0 但 change_pct 为 null → fill_null(0) == 0 → 也剔除 (停牌)
    assert set(out["symbol"].to_list()) == {"600001.SH"}


# ───────────────────────── 闸门 ─────────────────────────


def _gate_rows(overrides: dict | None = None):
    """近 20 日基线: 炸板率均值 0.3, 晋级率均值 0.3, 大面/核按钮 0 家。

    overrides: {行号: {字段: 值}} 修改指定交易日的读数。
    """
    rows = []
    for i in range(20):
        r = {
            "date": f"2026-12-{i + 1:02d}",
            "broken_rate": 0.3, "promo_1to2": 0.3,
            "close_premium_median": 0.01, "open_premium_median": 0.01,
            "big_face": 0, "nuke": 0,
            "limit_up": 50, "limit_down": 5, "broken": 20, "seal_rate": 0.7,
            "max_boards": 5, "ge2_count": 10, "first_board": 40,
            "promo_1to2_pool": 40, "cohort_count": 50,
            "above_ma20_pct": 0.5, "total": 5000, "up_count": 2500,
            "down_count": 2400, "median_pct": 0.0,
        }
        if overrides and i in overrides:
            r.update(overrides[i])
        rows.append(r)
    return rows


def test_gate_attack_when_all_normal():
    gate = sd.compute_gate(_gate_rows())
    assert gate["level"] == sd.GATE_ATTACK


def test_gate_defense_premium_and_broken():
    rows = _gate_rows({19: {"close_premium_median": -0.01, "broken_rate": 0.45}})
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_DEFENSE
    assert gate["conditions"]["close_premium_negative"]
    assert gate["conditions"]["broken_rate_above_mean"]


def test_gate_defense_by_nuke_high():
    rows = _gate_rows({19: {"nuke": 5}})  # 基线全 0 → 5 家为高位
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_DEFENSE
    assert gate["conditions"]["nuke_high_quantile"]


def test_gate_defense_by_big_face_high():
    rows = _gate_rows({19: {"big_face": 4}})
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_DEFENSE
    assert gate["conditions"]["big_face_high_quantile"]


def test_gate_light_single_condition():
    # 仅溢价为负 (炸板率未超均值) → 轻仓
    rows = _gate_rows({19: {"close_premium_median": -0.01}})
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_LIGHT


def test_gate_light_by_promo_below_mean():
    rows = _gate_rows({19: {"promo_1to2": 0.1}})
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_LIGHT
    assert gate["conditions"]["promo_1to2_below_mean"]


def test_gate_defense_takes_precedence_over_light():
    # 同时满足防守(双条件)与轻仓条件 → 防守
    rows = _gate_rows({19: {
        "close_premium_median": -0.01, "broken_rate": 0.45, "promo_1to2": 0.1,
    }})
    gate = sd.compute_gate(rows)
    assert gate["level"] == sd.GATE_DEFENSE


def test_gate_short_history_notes_reason():
    rows = _gate_rows()[:5]
    gate = sd.compute_gate(rows)
    assert gate["window_days"] == 5
    assert any("不足" in r for r in gate["reasons"])


# ───────────────────────── 渲染与写盘 ─────────────────────────


def test_render_markdown_structure():
    payload = {
        "date": "2026-12-28",
        "calibration": dict(sd.CALIBRATION),
        "metrics": _gate_rows()[-1],
        "gate": sd.compute_gate(_gate_rows()),
        "history": _gate_rows(),
    }
    md = sd.render_markdown(payload)
    assert "情绪温度计 2026-12-28" in md
    assert "【出击】" in md
    assert "| 日期 | 涨停 | 跌停 | 炸板 |" in md
    assert md.count("\n| 2026-12-") == 10  # 默认近 10 日明细
    assert "advisory" in md


def test_write_outputs(tmp_path):
    payload = {
        "date": "2026-12-28",
        "calibration": dict(sd.CALIBRATION),
        "metrics": _gate_rows()[-1],
        "gate": sd.compute_gate(_gate_rows()),
        "history": _gate_rows(),
    }
    paths = sd.write_outputs(tmp_path, payload)
    assert paths["json"].endswith("sentiment/2026-12-28.json")
    with open(paths["json"], encoding="utf-8") as f:
        data = json.load(f)
    assert data["date"] == "2026-12-28"
    assert "universe" in data["calibration"]
    assert data["gate"]["advisory"] is True
    assert len(data["history"]) == 20
    with open(paths["markdown"], encoding="utf-8") as f:
        assert "情绪温度计" in f.read()


# ───────────────────────── 端到端 (tmp 数据区 + 真实引擎) ─────────────────────────


def _write_e2e_data(root):
    """构造 tmp 数据区: 30 个交易日 × 多标的的 enriched 分区 + instruments。

    事件设计 (D29=昨日, D30=目标日):
    - 5 个标的 D29 首板 (收 11.0, 昨收 10.0, 10% 板);
    - 其中 600001.SH D30 再涨停 (1进2), 600005.SH D30 大面, 600006.SH D30 核按钮;
    - 600010.SH D30 炸板 (触 11.0 收 10.5);
    - *ST001.SH 与 800001.BJ 不应进入任何统计。
    """
    days = [date(2026, 1, 1) + timedelta(days=i) for i in range(30)]
    d29, d30 = days[-2], days[-1]
    enriched = root / "kline_daily_enriched"
    enriched.mkdir(parents=True)

    first_board_syms = ["600001.SH", "600002.SH", "600003.SH", "600005.SH", "600006.SH"]
    other_syms = ["600010.SH", "600011.SH", "ST001.SH", "800001.BJ"]

    def rows_for(sym, d):
        if d < d29:
            return dict(open=10.0, high=10.1, low=9.9, close=10.0, raw_close=10.0,
                        raw_high=10.1, raw_low=9.9, volume=1000.0, amount=1e6)
        if d == d29:
            if sym in first_board_syms:
                return dict(open=10.0, high=11.0, low=10.0, close=11.0, raw_close=11.0,
                            raw_high=11.0, raw_low=10.0, volume=2000.0, amount=2e6)
            return dict(open=10.0, high=10.2, low=9.9, close=10.0, raw_close=10.0,
                        raw_high=10.2, raw_low=9.9, volume=1000.0, amount=1e6)
        # d30
        if sym == "600001.SH":  # 1进2: 收 12.1 (11.0 的 10% 板)
            return dict(open=12.1, high=12.1, low=12.1, close=12.1, raw_close=12.1,
                        raw_high=12.1, raw_low=12.1, volume=3000.0, amount=3e6)
        if sym == "600005.SH":  # 大面: 收 10.3 (< 11.0*0.95 = 10.45)
            return dict(open=10.8, high=10.8, low=10.2, close=10.3, raw_close=10.3,
                        raw_high=10.8, raw_low=10.2, volume=2500.0, amount=2.5e6)
        if sym == "600006.SH":  # 核按钮: 收 9.9 (11.0 的 -10%)
            return dict(open=10.5, high=10.6, low=9.9, close=9.9, raw_close=9.9,
                        raw_high=10.6, raw_low=9.9, volume=2500.0, amount=2.5e6)
        if sym == "600010.SH":  # 炸板: 触 11.0 收 10.5
            return dict(open=10.2, high=11.0, low=10.1, close=10.5, raw_close=10.5,
                        raw_high=11.0, raw_low=10.1, volume=1500.0, amount=1.5e6)
        # 其余: 昨收 10.0 的普通表现 (溢价约 -3.6%, 不触大面)
        return dict(open=10.8, high=10.9, low=10.5, close=10.6, raw_close=10.6,
                    raw_high=10.9, raw_low=10.5, volume=1000.0, amount=1e6)

    for d in days:
        part = enriched / f"date={d.isoformat()}" / "part.parquet"
        part.parent.mkdir(parents=True, exist_ok=True)
        recs = []
        for sym in first_board_syms + other_syms:
            recs.append({"symbol": sym, "date": d, **rows_for(sym, d)})
        pl.DataFrame(recs).write_parquet(part)

    inst = root / "instruments"
    inst.mkdir(parents=True)
    pl.DataFrame({
        "symbol": first_board_syms + other_syms,
        "name": ["正常甲", "正常乙", "正常丙", "正常戊", "正常己",
                 "正常庚", "正常辛", "ST坏", "北交坏"],
        "listing_date": [date(2020, 1, 1)] * 9,
    }).write_parquet(inst / "instruments.parquet")
    return d30


def test_build_dashboard_end_to_end(tmp_path):
    d30 = _write_e2e_data(tmp_path)
    payload = sd.build_dashboard(tmp_path, as_of=d30, history_days=20)
    m = payload["metrics"]
    # ST 与北交所被剔除 → D30 全市场样本 7 家
    assert m["total"] == 7
    # 涨停 1 (600001), 炸板 1 (600010)
    assert m["limit_up"] == 1 and m["broken"] == 1
    assert m["max_boards"] == 2 and m["ge2_count"] == 1 and m["first_board"] == 0
    # 1进2: 池 5 (D29 首板), 成功 1
    assert m["promo_1to2"] == 0.2 and m["promo_1to2_pool"] == 5
    # 昨日涨停池 5 家; 大面 2 (600005 -6.4% 与 600006 -10%), 核按钮 1 (600006)
    assert m["cohort_count"] == 5
    assert m["big_face"] == 2 and m["nuke"] == 1
    # 收盘溢价: [+10%, -3.6%, -3.6%, -6.4%, -10%] → 中位 -3.6%
    assert abs(m["close_premium_median"] - (10.6 / 11.0 - 1)) < 1e-4
    # 历史序列含目标日, 长度 20
    assert payload["history"][-1]["date"] == d30.isoformat()
    assert len(payload["history"]) == 20
    # D29 的指标也正确 (首板 5, 涨停 5)
    d29_row = payload["history"][-2]
    assert d29_row["limit_up"] == 5 and d29_row["first_board"] == 5
    # 闸门: 大面/核按钮 1 家在 20 日窗口内是高位 (其余日全 0) → 防守
    assert payload["gate"]["level"] == sd.GATE_DEFENSE
    # 口径字段写入 JSON
    assert "universe" in payload["calibration"]
