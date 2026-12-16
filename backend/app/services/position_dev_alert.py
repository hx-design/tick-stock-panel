"""持仓价均偏离规则托管 — live 账本持仓变化时自动增删 pda_* 监控规则。

背景 (2026-12-15 owner 拍板, SOP v1.2): 持仓「价均偏离 ≥ +3.5%」要边沿式秒推
高抛/反T 提醒。作用对象 = live 实盘账本 (data/paper/accounts/live/) 当前持仓,
账本变了规则集跟着变 —— 新买入下一轮监控评估即生效, 清仓自动回收。

托管边界 (红线):
  - 只托管 pda_ 前缀规则, 其余任何规则一概不碰 (不删不改用户规则);
  - 已存在的 pda_ 规则**绝不覆盖** —— 用户手动调阈值/severity/文案以手动编辑为准,
    账本同步只做「缺则建 / 清仓则删」;
  - 想停某只持仓的偏离提醒 → 把规则**停用** (同步尊重 enabled=false);
    直接删除会被下一轮同步自愈重建 (持仓仍在就该有提醒, 漏报代价大于误建);
  - live 快照读取失败 → 本轮整体跳过, 保现状 (取不到 ≠ 空仓);
  - 规则本体走原生 monitor_rules 存储 + MonitorRuleEngine 边沿评估
    (edge_trigger=true, 进入阈值发一次, 回落再进入才再发), 无并行实现。

调用方: quote_service._evaluate_monitors 每轮评估前调用 (snapshot.json 与
monitor_rules 目录双 mtime+size 门控, 无变化时零 IO 之外的整轮跳过)。
"""
from __future__ import annotations

import json
import logging
import threading
from pathlib import Path

from app.strategy import live_ledger, monitor_rules

logger = logging.getLogger(__name__)

RULE_PREFIX = "pda_"          # position deviation alert
DEFAULT_THRESHOLD = 0.035     # 价均偏离 ≥ +3.5% (小数制, 与条件字段口径一致)

# 状态门控: (live 快照, monitor_rules 目录) 的 (mtime_ns, size) 指纹未变则整轮
# 跳过 —— 持仓变化与用户改规则都是低频事件; 规则目录纳入门控是为了用户删规则后
# 立即自愈重建 (持仓仍在就该有提醒)。
_state_lock = threading.Lock()
_snapshot_fingerprint: tuple[int, int] | None = None
_rules_fingerprint: tuple[int, int] | None = None


def _default_rule(symbol: str, name: str | None, threshold: float) -> dict:
    """新持仓的缺省规则 (用户可后续手动编辑, 托管不覆盖)。"""
    code = symbol.partition(".")[0]
    display = f"{code} {name}" if name else code
    pct_text = f"{threshold * 100:g}"
    # message 占位符由引擎边沿触发时渲染 (monitor._render_message);
    # 推送正文最终形态: "300418.SZ 昆仑万维 现价 35.05 偏离+4.4%｜冲高偏离+3.5%，…"
    # (webhook 层会在 message 前拼 symbol+name, 故 message 不再重复代码/名称)
    message = (
        f"现价 {{price}} 偏离{{vwap_dev:+.1%}}｜冲高偏离+{pct_text}%，"
        f"看反抽力度决定高抛/反T"
    )
    return {
        "id": f"{RULE_PREFIX}{code.lower()}",
        "name": f"持仓偏离·{display}",
        "enabled": True,
        "type": "price",
        "asset_type": "stock",
        "scope": "symbols",
        "symbols": [symbol],
        "conditions": [{"field": "vwap_dev", "op": ">=", "value": threshold}],
        "logic": "and",
        "cooldown_seconds": 0,       # 边沿语义自身去重, 无冷却复读
        "edge_trigger": True,
        "severity": "critical",
        "webhook_channels": ["feishu"],
        "message": message,
    }


def reset_cache() -> None:
    """测试/强制重扫: 清空指纹缓存。"""
    global _snapshot_fingerprint, _rules_fingerprint
    with _state_lock:
        _snapshot_fingerprint = None
        _rules_fingerprint = None


def _dir_fingerprint(path: Path) -> tuple[int, int]:
    """目录级 mtime+size 汇总 (规则文件一对象一文件, 文件数不大, 直接求和)。"""
    total_mtime = 0
    total_size = 0
    try:
        for entry in path.iterdir():
            try:
                st = entry.stat()
            except OSError:
                continue
            total_mtime += st.st_mtime_ns
            total_size += st.st_size
    except OSError:
        pass
    return (total_mtime, total_size)


def sync_position_dev_rules(
    app_state, data_dir: Path, engine, name_map_fn=None,
) -> bool:
    """live 持仓 → pda_* 规则集幂等同步。返回是否有变更。

    快照与规则目录均未变化 → 直接返回 (零成本); 读取失败 → 保现状。
    有变更时整表 reload 进引擎 (与监控规则 API 保存后的 _sync_engine 同款收口,
    含 paper_watch 合成规则重注入)。
    """
    global _snapshot_fingerprint, _rules_fingerprint
    data_dir = Path(data_dir)
    snap_path = data_dir / "paper" / "accounts" / live_ledger.LIVE_ACCOUNT_ID / "snapshot.json"
    rules_dir = data_dir / "user_data" / "monitor_rules"
    try:
        snap_fp = snap_path.stat()
        snapshot_fingerprint = (snap_fp.st_mtime_ns, snap_fp.st_size)
    except OSError:
        return False  # 快照不存在: 不动任何规则 (fail-safe)
    rules_fingerprint = _dir_fingerprint(rules_dir)
    with _state_lock:
        if (
            snapshot_fingerprint == _snapshot_fingerprint
            and rules_fingerprint == _rules_fingerprint
        ):
            return False
    try:
        snap = json.loads(snap_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("pda: live 快照读取失败, 本轮跳过 (保现状): %s", e)
        return False

    positions = snap.get("positions") or {}
    held = {
        str(sym)
        for sym, v in positions.items()
        if isinstance(v, dict) and float(v.get("qty") or 0) > 0
    }

    rules = monitor_rules.load_all(data_dir)
    managed: dict[str, dict] = {
        str(r.get("id")): r for r in rules if str(r.get("id", "")).startswith(RULE_PREFIX)
    }
    # 已托管的标的集 (按规则自身 symbols 判定, id 推导仅作新建键)
    covered_symbols = {
        str(r.get("symbols", [""])[0])
        for r in managed.values()
        if r.get("symbols")
    }
    changed = False
    # 股票名仅在确需建规则时解析 (维表查询不进每轮热路径)
    name_map: dict[str, str] = {}

    def _names() -> dict[str, str]:
        if not name_map and name_map_fn is not None:
            try:
                name_map.update(name_map_fn() or {})
            except Exception as e:  # noqa: BLE001
                logger.debug("pda: 名称映射解析失败 (规则名退化为代码): %s", e)
        return name_map

    # 1. 缺则建: 持仓尚无对应规则 (含用户删除后的自愈重建; 停用不算缺)
    for sym in sorted(held):
        if sym in covered_symbols:
            continue
        rule = monitor_rules.normalize(_default_rule(sym, _names().get(sym), DEFAULT_THRESHOLD))
        try:
            monitor_rules.validate(rule)
        except ValueError as e:
            logger.warning("pda: 缺省规则校验失败, 跳过 %s: %s", sym, e)
            continue
        if rule["id"] in managed:
            # 同 id 但 symbol 不同的历史残留: 不覆盖, 只留痕 (手动修复项)
            logger.warning("pda: 规则 id %s 已存在但标的不符, 跳过新建 %s", rule["id"], sym)
            continue
        monitor_rules.save_one(data_dir, rule)
        logger.info("pda: 新增持仓偏离规则 %s (%s)", rule["id"], sym)
        changed = True

    # 2. 清仓则删: 规则标的已不在持仓 → 回收 (想保留规则可先改标的或停用)
    for rid, rule in managed.items():
        rule_symbols = {str(s) for s in rule.get("symbols", []) if s}
        if rule_symbols & held:
            continue
        monitor_rules.delete_one(data_dir, rid)
        logger.info("pda: 回收清仓持仓偏离规则 %s (%s)", rid, ",".join(sorted(rule_symbols)))
        changed = True

    if changed:
        try:
            engine.set_rules(monitor_rules.load_all(data_dir))
            from app.strategy import paper_watch

            paper_watch.sync_from_state(app_state, data_dir)
        except Exception as e:  # noqa: BLE001
            logger.warning("pda: 引擎规则重载失败 (下轮持仓变化时重试): %s", e)
            return changed
    with _state_lock:
        _snapshot_fingerprint = snapshot_fingerprint
        _rules_fingerprint = rules_fingerprint
    return changed
