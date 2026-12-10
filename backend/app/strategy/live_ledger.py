"""实盘账本 (live) — PanWatch 退役后的真钱成交记账入口 (2026-12-10 建)。

位置: data/paper/accounts/live/。目录里**故意不放 account.json** —— TSP paper
引擎 (盘中撮合钩子 / 盘后结算 / 自动规则) 只认 accounts/*/account.json, 缺了它
整个目录对引擎不可见: "实盘不经撮合引擎" 由结构保证, 不靠配置开关, 也就不会
被 settle_day 自动除权或净值定版碰过。

文件:
    fills.jsonl             成交台账 (append-only, 唯一事实源; 历史自 panwatch.db 迁入)
    cash_adjustments.jsonl  资金调整 (seed / 出入金 / 冲销 / 内部往来)
    snapshot.json           持仓+资金快照 (每笔写入后重算落盘; 缺失时读侧现算补齐)

账务口径 (对齐 PanWatch book.py / settlement.cash_of, 2026-05-18 起同一本账):
    可用资金 = Σ cash_adjustments.amount + Σ fills.cash_delta
    cash_delta: 买入 = -(qty×price + fee), 卖出 = +(qty×price - fee)
    加权成本含买入费 (保本价口径); 卖出不改加权成本
    摊薄成本 = 加权成本 − 已实现盈亏 ÷ 持股数 (PanWatch formula.cost_diluted 同式)
    已实现盈亏按轮次归集: 持仓清零后重新起算 (PanWatch 2026-08-26 拍板)
    book_kind='opening' 行是期初持仓的文档行 (PanWatch 口径「与真实成交隔离」):
    重放整体跳过 —— 底仓的卖出已含在真实成交里, 再建仓会双记

只记账: 不做撮合、不做T运算、不接行情 —— 承接原 PanWatch /api/trading/trade
的核心语义 (摊薄成本 / cash_delta / 买入资金硬闸 / 幂等拒重), 其余一概不做。
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime
from pathlib import Path

from app.market_time import cn_now, cn_today
from app.services.fs_utils import atomic_write_text

logger = logging.getLogger(__name__)

LIVE_LOCK = threading.RLock()          # 进程内全部写操作互斥 (与 paper.PAPER_LOCK 分开)
LIVE_ACCOUNT_ID = "live"

# 费率缺省 — 与 PanWatch book.py 同源 (华宝交割单实证, 无最低佣金):
# 佣金万0.854 + 过户费万0.1 双边; 印花税万5 仅卖出。
COMMISSION_RATE = 0.854 / 10000
TRANSFER_RATE = 0.100 / 10000
STAMP_RATE = 5.00 / 10000

_FILL_KEYS = ("trade_date", "traded_at", "symbol", "side", "qty", "price")


class DuplicateFillError(ValueError):
    """同 trade_date+traded_at+symbol+side+qty+price 的成交已入账 (幂等拒重)。"""


def live_dir(data_dir: Path) -> Path:
    d = Path(data_dir) / "paper" / "accounts" / LIVE_ACCOUNT_ID
    d.mkdir(parents=True, exist_ok=True)
    return d


def _fills_path(data_dir: Path) -> Path:
    return live_dir(data_dir) / "fills.jsonl"


def _adjustments_path(data_dir: Path) -> Path:
    return live_dir(data_dir) / "cash_adjustments.jsonl"


def _snapshot_path(data_dir: Path) -> Path:
    return live_dir(data_dir) / "snapshot.json"


def _append_jsonl(path: Path, row: dict) -> None:
    record = json.dumps(row, ensure_ascii=False).encode("utf-8") + b"\n"
    with path.open("a+b") as stream:
        if stream.tell():
            stream.seek(-1, 2)
            if stream.read(1) != b"\n":
                record = b"\n" + record   # 上次追加只留半行, 补换行保独立可重放
        stream.write(record)


def _load_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out: list[dict] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            out.append(json.loads(line))
        except ValueError as e:
            logger.warning("live ledger 行跳过 (%s): %s", path.name, e)
    return out


def load_fills(data_dir: Path) -> list[dict]:
    return _load_jsonl(_fills_path(data_dir))


def load_cash_adjustments(data_dir: Path) -> list[dict]:
    return _load_jsonl(_adjustments_path(data_dir))


# ── 重放 (唯一权威推导) ─────────────────────────────────
def replay(fills: list[dict], adjustments: list[dict]) -> tuple[dict[str, dict], float]:
    """由台账重放 (持仓, 现金)。纯函数 — 快照与校验的唯一实现。

    持仓: {symbol: {qty, cost_avg, realized, lots: [{date, qty}]}}
    现金走行内 cash_delta (历史行是既定事实, 不用字段重算); 缺失按 0。
    """
    cash = round(sum(float(a.get("amount") or 0.0) for a in adjustments), 2)
    positions: dict[str, dict] = {}

    def _pos(sym: str, fill: dict) -> dict:
        return positions.setdefault(sym, {"qty": 0, "cost_avg": 0.0, "realized": 0.0, "lots": []})

    for f in fills:
        sym = f.get("symbol")
        if not sym:
            continue
        # opening 行 = 期初持仓补录的文档行 (PanWatch 口径「与真实成交隔离, 不参与
        # 金额统计」): 底仓的卖出已含在真实成交里, 再建仓会双记 → 重放整体跳过。
        if (f.get("book_kind") or "live") == "opening":
            continue
        side = f.get("side")
        if side not in ("buy", "sell"):
            continue
        try:
            qty, price = int(f["qty"]), float(f["price"])
        except (KeyError, TypeError, ValueError):
            logger.warning("live replay 行字段缺失, 跳过: %s", f)
            continue
        fee = float(f.get("fee") or 0.0)
        pos = _pos(sym, f)
        if side == "buy":
            if pos["qty"] == 0:
                pos["realized"] = 0.0   # 新一轮: 买回清仓票, 已实现从零起算 (PanWatch 2026-08-26 拍板)
            cd = f.get("cash_delta")
            cash = round(cash + (float(cd) if cd is not None else -(qty * price + fee)), 2)
            total = pos["cost_avg"] * pos["qty"] + qty * price + fee
            pos["qty"] += qty
            pos["cost_avg"] = round(total / pos["qty"], 6) if pos["qty"] else 0.0
            pos["lots"].append({"date": f.get("trade_date") or f.get("date") or "", "qty": qty})
        else:
            cd = f.get("cash_delta")
            cash = round(cash + (float(cd) if cd is not None else qty * price - fee), 2)
            pos["realized"] = round(pos["realized"] + (price - pos["cost_avg"]) * qty - fee, 2)
            remain = qty
            for lot in pos["lots"]:            # FIFO 消耗批次 (可卖 T+1 口径靠它)
                if remain <= 0:
                    break
                take = min(lot["qty"], remain)
                lot["qty"] -= take
                remain -= take
            pos["lots"] = [lot for lot in pos["lots"] if lot["qty"] > 1e-9]
            pos["qty"] = max(0, pos["qty"] - qty)
            if pos["qty"] == 0:
                pos["cost_avg"] = 0.0          # 清仓: 成本清零, realized 留到下一轮买入选重置
    return positions, cash


def _available_of(pos: dict, today: str | None = None) -> int:
    """T+1 可卖: buy_date < today 的批次之和; today 为空 = 全部可卖。"""
    lots = pos.get("lots") or []
    if today is None:
        return int(sum(l["qty"] for l in lots))
    return int(sum(l["qty"] for l in lots if l["date"] < today))


def _cost_diluted(pos: dict) -> float:
    """摊薄成本 = 加权成本 − 已实现盈亏 ÷ 持股数 (PanWatch formula.cost_diluted 同式)。"""
    if not pos["qty"]:
        return pos["cost_avg"]
    return round(pos["cost_avg"] - pos["realized"] / pos["qty"], 4)


def _build_snapshot(data_dir: Path) -> dict:
    fills = load_fills(data_dir)
    adjustments = load_cash_adjustments(data_dir)
    positions, cash = replay(fills, adjustments)
    today = cn_today().isoformat()
    out_pos = {}
    for sym, pos in sorted(positions.items()):
        if pos["qty"] <= 0:
            continue
        out_pos[sym] = {
            "code": sym.split(".")[0],
            "qty": pos["qty"],
            "cost_avg": pos["cost_avg"],
            "cost_diluted": _cost_diluted(pos),
            "realized": pos["realized"],
            "available_qty": _available_of(pos, today),
            "lots": pos["lots"],
        }
    return {
        "account": LIVE_ACCOUNT_ID,
        "updated_at": cn_now().isoformat(),
        "cash": cash,
        "cash_from_adjustments": round(sum(float(a.get("amount") or 0.0) for a in adjustments), 2),
        "cash_from_fills": round(cash - sum(float(a.get("amount") or 0.0) for a in adjustments), 2),
        "n_fills": len(fills),
        "n_adjustments": len(adjustments),
        "positions": out_pos,
    }


def write_snapshot(data_dir: Path) -> dict:
    """重算并落盘快照 (每笔写入后调用; 读侧 read_snapshot 缺文件时也会现算)。"""
    snap = _build_snapshot(data_dir)
    atomic_write_text(_snapshot_path(data_dir), json.dumps(snap, ensure_ascii=False, indent=2))
    return snap


def read_snapshot(data_dir: Path) -> dict:
    """快照读入口: 文件在则直读, 不在 (导入后首读) 现算补齐落盘。"""
    p = _snapshot_path(data_dir)
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except ValueError:
            logger.warning("live snapshot 损坏, 重算")
    return write_snapshot(data_dir)


# ── 写入 (记账入口) ─────────────────────────────────────
def default_fees(side: str, qty: int, price: float) -> dict:
    """按 PanWatch 费率现算三费 (华宝口径, 无最低佣金)。"""
    gross = qty * price
    return {
        "commission": round(gross * COMMISSION_RATE, 2),
        "stamp": round(gross * STAMP_RATE, 2) if side == "sell" else 0.0,
        "transfer": round(gross * TRANSFER_RATE, 2),
    }


def normalize_symbol(symbol: str) -> str:
    """裸码 → 带交易所后缀 (6/9 开头沪, 其余深; 已带后缀原样)。"""
    s = (symbol or "").strip().upper()
    if "." in s:
        return s
    if not s or not s.isdigit():
        raise ValueError(f"symbol 非法: {symbol!r}")
    return f"{s}.SH" if s.startswith(("6", "9")) else f"{s}.SZ"


def _normalize_traded_at(traded_at: str, trade_date: str | None) -> tuple[str, str]:
    """接受 'HH:MM[:SS]' 或完整时间; 返回 (trade_date, 'YYYY-MM-DD HH:MM:SS')。"""
    s = (traded_at or "").strip()
    if not s:
        raise ValueError("traded_at 必填 —— 成交时刻不许猜 (PanWatch 纪律)")
    if len(s) <= 8 and ":" in s and "-" not in s:
        if not trade_date:
            raise ValueError("traded_at 只有时刻时必须同时给 trade_date")
        s = f"{trade_date} {s}"
    try:
        ts = datetime.fromisoformat(s.replace("T", " "))
    except ValueError as e:
        raise ValueError(f"traded_at 无法解析: {traded_at!r}") from e
    return ts.date().isoformat(), ts.strftime("%Y-%m-%d %H:%M:%S")


def append_fill(
    data_dir: Path,
    *,
    symbol: str,
    side: str,
    qty: int,
    price: float,
    traded_at: str,
    trade_date: str | None = None,
    fees: dict | None = None,
    source: str = "api",
    kind: str = "",
    t_role: str | None = None,
    note: str = "",
    dry_run: bool = False,
) -> dict:
    """记一笔实盘成交 (切换后唯一记账入口)。返回 {fill, result}; 不合法抛 ValueError。

    校验 (fail closed, 对齐 PanWatch book.apply):
      · side ∈ buy/sell; qty 为正且 100 整数倍; price 为正
      · traded_at 必填 (成交时刻不许猜)
      · 买入 ≤ 可用资金 (theo 2026-08-13 拍板「直接拦回」; 缺口先记入金)
      · 卖出 ≤ 当前持仓 (补录不能让持仓变负)
      · 幂等: 同 trade_date+traded_at+symbol+side+qty+price 重复提交拒绝
    dry_run=True 只做校验与试算, 不写盘 (M6 验收用)。
    """
    if side not in ("buy", "sell"):
        raise ValueError(f"side 非法: {side!r}")
    if not isinstance(qty, int) or isinstance(qty, bool) or qty <= 0 or qty % 100 != 0:
        raise ValueError(f"qty={qty} 不是 100 的整数倍 (A股按手成交)")
    if not isinstance(price, (int, float)) or price <= 0:
        raise ValueError("price 必须为正")
    symbol = normalize_symbol(symbol)
    trade_date, traded_at_norm = _normalize_traded_at(traded_at, trade_date)

    f = dict(fees or {}) if fees else default_fees(side, qty, price)
    fees_out = {
        "commission": float(f.get("commission") or 0.0),
        "stamp": float(f.get("stamp") or 0.0),
        "transfer": float(f.get("transfer") or 0.0),
    }
    fee = round(sum(fees_out.values()), 2)
    gross = round(qty * price, 2)
    cash_delta = round(-(gross + fee), 2) if side == "buy" else round(gross - fee, 2)

    with LIVE_LOCK:
        fills = load_fills(data_dir)
        for row in fills:
            if all(row.get(k) == v for k, v in zip(_FILL_KEYS, (
                    trade_date, traded_at_norm, symbol, side, qty, float(price)))):
                raise DuplicateFillError(
                    f"这笔已入账 (trade_date={trade_date} traded_at={traded_at_norm} "
                    f"{symbol} {side} {qty}@{price:g}) —— 幂等拒重, 不重复记账")

        positions, cash = replay(fills, load_cash_adjustments(data_dir))
        pos = positions.get(symbol) or {"qty": 0, "cost_avg": 0.0, "realized": 0.0, "lots": []}
        if side == "buy":
            if -cash_delta > cash + 1e-6:
                raise ValueError(
                    f"买入 {qty}股×{price:g} = {-cash_delta:,.2f} 元, 超过可用资金 {cash:,.2f} 元。"
                    f"账本拒收不写盘 —— 若券商确实成交, 先 POST /api/paper/live/cash 补记入金再重记")
            new_round = pos["qty"] == 0
            total = pos["cost_avg"] * pos["qty"] + gross + fee
            qty_after = pos["qty"] + qty
            cost_after = round(total / qty_after, 6) if qty_after else 0.0
            realized_after = 0.0 if new_round else pos["realized"]  # 买回清仓票 = 新一轮重新起算
        else:
            if qty > pos["qty"]:
                raise ValueError(
                    f"卖出 {qty} 股 > 当前持仓 {pos['qty']} 股 —— 补录不能让持仓变负; "
                    f"先确认这笔是否已记过")
            qty_after = pos["qty"] - qty
            cost_after = pos["cost_avg"] if qty_after else 0.0
            realized_after = round(pos["realized"] + (price - pos["cost_avg"]) * qty - fee, 2)

        fill = {
            "seq": int(cn_now().timestamp() * 1000),
            "ts": cn_now().isoformat(),
            "trade_date": trade_date,
            "traded_at": traded_at_norm,
            "symbol": symbol,
            "asset_type": "stock",
            "side": side,
            "qty": qty,
            "price": float(price),
            "fees": fees_out,
            "fee": fee,
            "cash_delta": cash_delta,
            "source": source,
            "book_kind": "live",
            "kind": kind,
            "t_role": t_role,
            "note": note,
            "pw_id": None,
        }
        if dry_run:
            return {"fill": fill, "dry_run": True, "result": {
                "cash_after": round(cash + cash_delta, 2),
                "qty_after": qty_after,
                "cost_avg_after": cost_after,
                "cost_diluted_after": (round(cost_after - realized_after / qty_after, 4)
                                       if qty_after else cost_after),
                "realized_after": realized_after,
            }}
        _append_jsonl(_fills_path(data_dir), fill)
        snap = write_snapshot(data_dir)
        logger.info("live fill: %s %s %d x %g fee %.2f cash_after %.2f",
                    side, symbol, qty, price, fee, snap["cash"])
        return {"fill": fill, "snapshot": snap, "result": {
            "cash_after": snap["cash"],
            "qty_after": qty_after,
            "cost_avg_after": cost_after,
            "cost_diluted_after": (round(cost_after - realized_after / qty_after, 4)
                                   if qty_after else cost_after),
            "realized_after": realized_after,
        }}


def append_cash_adjustment(
    data_dir: Path,
    *,
    amount: float,
    reason: str,
    at: str | None = None,
    kind: str = "",
    source: str = "api",
    note: str = "",
) -> dict:
    """记一笔资金调整 (入金/出金/冲销/内部往来)。reason 必填 —— 空名目事后无法判断性质。"""
    if not isinstance(amount, (int, float)) or isinstance(amount, bool) or amount == 0:
        raise ValueError("amount 必须为非零数 (正=入金, 负=出金/冲销)")
    if not (reason or "").strip():
        raise ValueError("reason 必填 —— 资金调整没有名目, 事后无法判断性质")
    if not kind:
        kind = "deposit" if amount > 0 else "withdraw"
    ts = (at or "").strip() or cn_now().strftime("%Y-%m-%dT%H:%M:%S")
    row = {
        "seq": int(cn_now().timestamp() * 1000),
        "ts": ts,
        "at": ts,
        "amount": round(float(amount), 2),
        "kind": kind,
        "reason": reason.strip(),
        "source": source,
        "note": note,
    }
    with LIVE_LOCK:
        _append_jsonl(_adjustments_path(data_dir), row)
        snap = write_snapshot(data_dir)
        return {"adjustment": row, "cash_after": snap["cash"]}
