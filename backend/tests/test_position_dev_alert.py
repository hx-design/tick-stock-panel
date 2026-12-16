"""持仓价均偏离规则托管 (position_dev_alert) — live 账本 → pda_* 规则同步。

覆盖: 缺则建 / 清仓则删 / 已有不覆盖 (手动改阈值文案以用户为准) / 停用尊重 /
删除自愈 / 快照指纹门控 / 快照缺失保现状 / 只托管 pda_ 前缀。
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.services import position_dev_alert
from app.strategy import monitor_rules
from app.strategy.monitor import MonitorRuleEngine


class _FakeAppState:
    """paper_watch.sync_from_state 的最小替身 (记录调用)。"""

    def __init__(self):
        self.synced = 0

    # paper_watch.sync_from_state(app_state, data_dir) 只被传参, 不在测试里执行


@pytest.fixture(autouse=True)
def _reset_cache():
    position_dev_alert.reset_cache()
    yield
    position_dev_alert.reset_cache()


def _write_snapshot(data_dir: Path, positions: dict) -> None:
    path = data_dir / "paper" / "accounts" / "live" / "snapshot.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"positions": positions}, ensure_ascii=False), encoding="utf-8")


def _pos(qty: int) -> dict:
    return {"qty": qty, "cost_avg": 10.0, "cost_diluted": 10.0, "realized": 0.0, "lots": []}


def _sync(tmp_path, app_state=None, name_map_fn=None) -> bool:
    engine = MonitorRuleEngine()
    return position_dev_alert.sync_position_dev_rules(
        app_state or _FakeAppState(), tmp_path, engine, name_map_fn=name_map_fn,
    )


def test_creates_rules_for_held_positions(tmp_path):
    _write_snapshot(tmp_path, {
        "300418.SZ": _pos(1800), "600206.SH": _pos(200), "000002.SZ": _pos(0),
    })
    assert _sync(tmp_path, name_map_fn=lambda: {"300418.SZ": "昆仑万维"}) is True
    rules = {r["id"]: r for r in monitor_rules.load_all(tmp_path)}
    # qty>0 才托管; 零股/已清仓挂账不动
    assert set(rules) == {"pda_300418", "pda_600206"}
    r = rules["pda_300418"]
    assert r["symbols"] == ["300418.SZ"]
    assert r["edge_trigger"] is True
    assert r["conditions"] == [{"field": "vwap_dev", "op": ">=", "value": 0.035}]
    assert r["cooldown_seconds"] == 0
    assert r["severity"] == "critical"
    assert r["webhook_channels"] == ["feishu"]
    assert "偏离{vwap_dev:+.1%}" in r["message"]
    assert "冲高偏离+3.5%" in r["message"]
    assert "昆仑万维" in r["name"]


def test_idempotent_and_fingerprint_gated(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(1800)})
    assert _sync(tmp_path) is True
    # 未变化: 指纹门控直接跳过 (返回 False, 不产生新 IO)
    assert _sync(tmp_path) is False
    assert len(monitor_rules.load_all(tmp_path)) == 1


def test_never_overwrites_existing_rule(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(1800)})
    _sync(tmp_path)
    # 用户手动改阈值与文案
    rule = monitor_rules.load_one(tmp_path, "pda_300418")
    rule["conditions"] = [{"field": "vwap_dev", "op": ">=", "value": 0.05}]
    rule["message"] = "自定义文案"
    monitor_rules.save_one(tmp_path, rule)
    # 持仓变化触发重扫 (快照指纹变化): 已有规则不被覆盖, 同步自身无变更
    _write_snapshot(tmp_path, {"300418.SZ": _pos(2000)})
    assert _sync(tmp_path) is False
    rule2 = monitor_rules.load_one(tmp_path, "pda_300418")
    assert rule2["conditions"][0]["value"] == 0.05
    assert rule2["message"] == "自定义文案"
    assert rule2["symbols"] == ["300418.SZ"]


def test_sells_off_recycles_rule(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(1800), "600206.SH": _pos(200)})
    _sync(tmp_path)
    # 清仓 300418 → 规则回收; 新买入 000001 → 新建
    _write_snapshot(tmp_path, {"600206.SH": _pos(200), "000001.SZ": _pos(100)})
    assert _sync(tmp_path) is True
    ids = {r["id"] for r in monitor_rules.load_all(tmp_path)}
    assert ids == {"pda_600206", "pda_000001"}


def test_disabled_rule_respected_and_deleted_rule_rebuilt(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(1800)})
    _sync(tmp_path)
    # 停用: 保留 (不覆盖、不删除)
    rule = monitor_rules.load_one(tmp_path, "pda_300418")
    rule["enabled"] = False
    monitor_rules.save_one(tmp_path, rule)
    _write_snapshot(tmp_path, {"300418.SZ": _pos(2000)})
    _sync(tmp_path)
    assert monitor_rules.load_one(tmp_path, "pda_300418")["enabled"] is False
    # 删除: 持仓仍在 → 规则目录指纹变化触发自愈重建
    monitor_rules.delete_one(tmp_path, "pda_300418")
    assert _sync(tmp_path) is True
    assert monitor_rules.load_one(tmp_path, "pda_300418") is not None


def test_missing_snapshot_keeps_status_quo(tmp_path):
    # 快照不存在: 不建不删, 返回 False
    assert _sync(tmp_path) is False
    assert monitor_rules.load_all(tmp_path) == []
    # 已有规则 + 快照消失 → 同样保现状
    _write_snapshot(tmp_path, {"300418.SZ": _pos(100)})
    _sync(tmp_path)
    (tmp_path / "paper" / "accounts" / "live" / "snapshot.json").unlink()
    assert _sync(tmp_path) is False
    assert monitor_rules.load_one(tmp_path, "pda_300418") is not None


def test_only_manages_pda_prefix(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(100)})
    other = monitor_rules.normalize({
        "id": "plan_other", "name": "既有规则", "type": "price",
        "scope": "symbols", "symbols": ["000002.SZ"],
        "conditions": [{"field": "close", "op": "<=", "value": 10}],
    })
    monitor_rules.save_one(tmp_path, other)
    _sync(tmp_path)
    # 清仓后: 只回收 pda_, 既有规则原样
    _write_snapshot(tmp_path, {})
    _sync(tmp_path)
    ids = {r["id"] for r in monitor_rules.load_all(tmp_path)}
    assert ids == {"plan_other"}


def test_empty_positions_removes_all_managed(tmp_path):
    _write_snapshot(tmp_path, {"300418.SZ": _pos(100)})
    _sync(tmp_path)
    _write_snapshot(tmp_path, {})
    assert _sync(tmp_path) is True
    assert monitor_rules.load_all(tmp_path) == []
