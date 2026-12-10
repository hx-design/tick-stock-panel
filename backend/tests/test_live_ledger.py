"""实盘账本 (live) 测试 — 追加/幂等/成本现金重算/空仓边界/资金调整/快照与 API 契约。

域语义对齐 PanWatch book.apply: 买入费进加权成本(保本价)、卖出不改成本、
cash_delta=∓(毛额±费)、摊薄成本=加权成本−已实现÷持股、清仓后新一轮重新起算。
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.paper import router
from app.strategy import live_ledger
from app.strategy.live_ledger import DuplicateFillError


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    return tmp_path


def _fill(data_dir, **kw):
    kw.setdefault("symbol", "600206")
    kw.setdefault("side", "buy")
    kw.setdefault("qty", 1000)
    kw.setdefault("price", 10.0)
    kw.setdefault("traded_at", "2026-12-11 09:31:00")
    kw.setdefault("source", "api")
    return live_ledger.append_fill(data_dir, **kw)


def _seed_cash(data_dir, amount=100000.0):
    return live_ledger.append_cash_adjustment(
        data_dir, amount=amount, reason="期初资金", kind="seed")


# ── 域: 追加与成本/现金重算 ─────────────────────────────
def test_buy_fee_into_cost_and_cash(data_dir):
    _seed_cash(data_dir, 100000.0)
    out = _fill(data_dir)  # 1000股 @10.0, 费率: 佣金0.85+过户0.1=0.95
    r = out["result"]
    assert r["cash_after"] == pytest.approx(100000.0 - 10000.0 - 0.95, abs=0.01)
    assert r["qty_after"] == 1000
    assert r["cost_avg_after"] == pytest.approx(10.00095, abs=1e-4)  # 买入费摊进成本
    f = out["fill"]
    assert f["cash_delta"] == pytest.approx(-10000.95, abs=0.01)
    assert f["fees"]["stamp"] == 0.0 and f["fees"]["commission"] == 0.85
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["cash"] == r["cash_after"]
    assert snap["positions"]["600206.SH"]["cost_diluted"] == pytest.approx(r["cost_avg_after"], abs=1e-3)


def test_sell_realized_cost_unchanged_diluted(data_dir):
    _seed_cash(data_dir, 100000.0)
    _fill(data_dir)                                   # 1000@10.0 成本 10.00095
    out = _fill(data_dir, side="sell", qty=500, price=11.0,
                traded_at="2026-12-11 10:00:00")      # 卖费: 0.47+2.75+0.06=3.28
    r = out["result"]
    # 已实现 = (11.0 - 10.00095)×500 - 3.28 = 496.25
    assert r["realized_after"] == pytest.approx(496.25, abs=0.02)
    assert r["cost_avg_after"] == pytest.approx(10.00095, abs=1e-4)   # 卖出不改成本
    # 摊薄 = 10.00095 - 496.25/500 = 9.0089
    assert r["cost_diluted_after"] == pytest.approx(9.0089, abs=0.001)
    assert r["cash_after"] == pytest.approx(100000.0 - 10000.95 + 5500.0 - 3.28, abs=0.01)
    # cash 恒等式: Σ调整 + Σcash_delta
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["cash"] == pytest.approx(100000.0 - 10000.95 + 5496.72, abs=0.01)
    assert snap["cash_from_adjustments"] == 100000.0


def test_round_trip_flat_then_new_round_resets(data_dir):
    _seed_cash(data_dir, 100000.0)
    _fill(data_dir)
    out = _fill(data_dir, side="sell", qty=1000, price=10.0,
                traded_at="2026-12-11 14:00:00")      # 平价清仓, 亏双边费
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["positions"] == {}                    # 空仓边界: 持仓清空
    # 卖费 0.85+5.00+0.10=5.95
    assert snap["cash"] == pytest.approx(100000.0 - 10000.95 + (10000.0 - 5.95), abs=0.02)
    assert out["result"]["realized_after"] == pytest.approx(-0.95 - 5.95, abs=0.01)
    # 新一轮: 重新买入, realized 从零起算 (PanWatch 2026-08-26 拍板)
    out = _fill(data_dir, qty=100, price=9.0, traded_at="2026-12-12 09:31:00")
    assert out["result"]["realized_after"] == 0.0        # 试算口径同样重置
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["positions"]["600206.SH"]["realized"] == 0.0


def test_sell_without_position_rejected(data_dir):
    _seed_cash(data_dir)
    with pytest.raises(ValueError, match="持仓"):
        _fill(data_dir, side="sell", qty=100, price=10.0,
              traded_at="2026-12-11 09:31:00")


def test_sell_more_than_holding_rejected(data_dir):
    _seed_cash(data_dir)
    _fill(data_dir, qty=300)
    with pytest.raises(ValueError, match="持仓"):
        _fill(data_dir, side="sell", qty=400, price=10.0,
              traded_at="2026-12-11 10:00:00")


def test_buy_over_cash_rejected_no_write(data_dir):
    _seed_cash(data_dir, 5000.0)
    with pytest.raises(ValueError, match="可用资金"):
        _fill(data_dir, qty=1000, price=10.0)
    assert live_ledger.load_fills(data_dir) == []     # 拒收不写盘


def test_duplicate_fill_rejected(data_dir):
    _seed_cash(data_dir)
    _fill(data_dir)
    with pytest.raises(DuplicateFillError):
        _fill(data_dir)                               # 完全相同的一笔
    assert len(live_ledger.load_fills(data_dir)) == 1
    # 字段有任一不同 (如价格) → 不是重复, 正常入账
    _fill(data_dir, price=10.5)
    assert len(live_ledger.load_fills(data_dir)) == 2


def test_opening_row_skipped_in_replay(data_dir):
    """book_kind='opening' (期初持仓文档行): 重放整体跳过, 不建仓不动现金。

    历史实证 (2026-12-10 演练): 002407/600900 的底仓卖出已含在真实成交里,
    opening 行若参与重放会双记出残仓 (3300/1100 股)。"""
    _seed_cash(data_dir, 1000.0)
    live_ledger._append_jsonl(live_ledger._fills_path(data_dir), {
        "trade_date": "2026-07-01", "traded_at": "2026-07-01 09:30:00",
        "symbol": "002407.SZ", "side": "buy", "qty": 3300, "price": 32.9918,
        "fee": 0.0, "cash_delta": None, "book_kind": "opening",
        "source": "e2_backfill", "kind": "opening"})
    live_ledger.write_snapshot(data_dir)
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["cash"] == 1000.0                     # 现金没动
    assert snap["positions"] == {}                    # 也不建仓 (文档行)


def test_dry_run_no_write(data_dir):
    _seed_cash(data_dir)
    out = _fill(data_dir, dry_run=True)
    assert out["dry_run"] is True and out["result"]["qty_after"] == 1000
    assert live_ledger.load_fills(data_dir) == []     # 未写盘
    snap = live_ledger.read_snapshot(data_dir)
    assert snap["positions"] == {} and snap["cash"] == 100000.0  # 台账没变


def test_cash_adjustment_and_reason_required(data_dir):
    out = live_ledger.append_cash_adjustment(data_dir, amount=60000.0, reason="同花顺转入")
    assert out["cash_after"] == 60000.0
    with pytest.raises(ValueError, match="名目"):
        live_ledger.append_cash_adjustment(data_dir, amount=1.0, reason="  ")


def test_traded_at_required_and_qty_multiple(data_dir):
    _seed_cash(data_dir)
    with pytest.raises(ValueError, match="traded_at"):
        _fill(data_dir, traded_at="")
    with pytest.raises(ValueError, match="100"):
        _fill(data_dir, qty=150)


# ── API 契约 (裸 app, 镜像 test_paper_api.py) ──────────
@pytest.fixture
def client(tmp_path: Path) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    app.state.repo = SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path))
    return TestClient(app)


def test_api_fill_snapshot_and_duplicate(client: TestClient):
    client.post("/api/paper/live/cash", json={"amount": 100000.0, "reason": "seed"})
    r = client.post("/api/paper/live/fill", json={
        "symbol": "600206", "side": "buy", "qty": 1000, "price": 10.0,
        "traded_at": "09:31:00", "trade_date": "2026-12-11"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True and body["fill"]["symbol"] == "600206.SH"
    # 重复提交 → 409
    r2 = client.post("/api/paper/live/fill", json={
        "symbol": "600206.SH", "side": "buy", "qty": 1000, "price": 10.0,
        "traded_at": "2026-12-11 09:31:00"})
    assert r2.status_code == 409
    # 非法 → 400
    r3 = client.post("/api/paper/live/fill", json={
        "symbol": "600206", "side": "sell", "qty": 2000, "price": 10.0,
        "traded_at": "10:00:00", "trade_date": "2026-12-11"})
    assert r3.status_code == 400
    # 快照 GET
    snap = client.get("/api/paper/live/snapshot").json()["snapshot"]
    assert snap["cash"] == body["result"]["cash_after"]
    fills = client.get("/api/paper/live/fills").json()
    assert fills["total"] == 1 and fills["fills"][0]["qty"] == 1000


def test_api_dry_run_leaves_no_trace(client: TestClient):
    client.post("/api/paper/live/cash", json={"amount": 100000.0, "reason": "seed"})
    r = client.post("/api/paper/live/fill", json={
        "symbol": "300030", "side": "buy", "qty": 100, "price": 5.0,
        "traded_at": "09:35:00", "trade_date": "2026-12-11", "dry_run": True})
    assert r.status_code == 200 and r.json()["dry_run"] is True
    assert client.get("/api/paper/live/fills").json()["total"] == 0
