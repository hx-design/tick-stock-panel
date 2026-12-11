"""关键位边沿监控: 9:27 竞价名单写入的 key_levels.json → 盘中穿越提醒。

数据契约 (tsp-autosync 9:27 自动化写入):
    {"date": "2026-12-11",
     "levels": {"603273": {"name": "天元智能",
                           "levels": [{"price": 14.14, "label": "昨低", "dir": "below"},
                                      {"price": 15.14, "label": "前高", "dir": "above"}],
                           "written_at": "..."}}}
dir: above=关注上穿(站上该价), below=关注下穿(跌破该价)。

设计:
- 数据源: quote_service 每轮全市场快照 (stock_records), 不另起轮询
- 边沿触发: 上一 tick 在关注位一侧、本 tick 穿越到另一侧才报 (首轮只建基准)
- 去重: (symbol, price, dir) 当天只报一次, 反向穿回再穿越也只报首次
- 热加载: 文件 mtime 变化即重读; date 非当日整份忽略; 重载不清去重状态
- 动态位 (2026-12-10 加, PanWatch 退役承接): VWAP(分时均价) 与日内高点/低点,
  不写进 key_levels.json (监控端自算); 每类每方向当天只报首次。MA55 等慢均线
  不做 —— 业内调研: 日内权重低, 短线日级的 MA5 已由 9:27 静态位覆盖。
- 动态位降噪 (2026-12-11, 上线首日噪音轰炸后): 只对持仓票生效 (live 账户
  持仓快照, mtime 热加载; 读不到/空仓=全部按非持仓); VWAP 加 ±0.2% 滞回带
  (带内抖动不报, 回带不报, 反向穿出带才报对侧); 日内高低需 ±0.5% 真突破;
  09:30-10:00 早盘静默只建状态不触发。静态位一律不受影响。
- 投递: 由 quote_service 侧复用 _WEBHOOK_EXECUTOR + 飞书 webhook (与监控告警同链路)
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path

from app.market_time import CN_TZ, cn_now

logger = logging.getLogger(__name__)

DEFAULT_KEY_LEVELS_PATH = Path("/root/workspace/work/record/gupiao/tsp-autosync/key_levels.json")


def positions_snapshot_path(data_dir: Path | str) -> Path:
    """live 账户持仓快照路径 (与 app.strategy.live_ledger 落盘位置一致)。"""
    return Path(data_dir) / "paper" / "accounts" / "live" / "snapshot.json"


DEFAULT_POSITIONS_PATH = positions_snapshot_path(Path(__file__).resolve().parents[3] / "data")

# 检查窗口 (北京时间, 含 9:30 不含 15:00); 窗口外不检查也不累计基准价,
# 避免竞价/盘后快照被当成穿越基准。
_CHECK_START = (9, 30)
_CHECK_END = (15, 0)
# 动态位早盘静默: 09:30-10:00 只建状态不触发 (开盘噪声窗口), 10:00 起按规则。
_DYNAMIC_START = (10, 0)
# VWAP 滞回带 ±0.2%: 上穿需现价 ≥ VWAP×1.002, 下穿需 ≤ VWAP×0.998。
_VWAP_BAND = 0.002
# 日内高低真突破余量: 上穿前高需 ≥ 前高×1.005, 下穿前低需 ≤ 前低×0.995。
_BREAK_MARGIN = 0.005


def format_key_level_message(ev: dict) -> str:
    """触发消息: 价格与数据时间必须来自行情快照, 不杜撰。

    例: 【关键位】天元智能(603273) 14.25 上穿 昨低14.14（数据时间 10:32:05）
        【关键位·动态】天元智能(603273) 14.50 上穿 分时均价14.49（数据时间 10:32:05）
    """
    arrow = "上穿" if ev["dir"] == "above" else "下穿"
    ts_ms = ev.get("timestamp")
    if isinstance(ts_ms, (int, float)) and ts_ms > 0:
        ts_str = datetime.fromtimestamp(ts_ms / 1000.0, tz=CN_TZ).strftime("%H:%M:%S")
        time_tail = f"（数据时间 {ts_str}）"
    else:
        time_tail = ""
    label = f"{ev['label']}{ev['level']:g}" if ev.get("label") else f"{ev['level']:g}"
    prefix = "【关键位·动态】" if ev.get("kind") == "dynamic" else "【关键位】"
    return f"{prefix}{ev['name']}({ev['symbol']}) {ev['price']:.2f} {arrow} {label}{time_tail}"


class KeyLevelMonitor:
    """key_levels.json 的当日关键位边沿检查器 (进程内状态, 无持久化)。"""

    def __init__(self, path: Path | str = DEFAULT_KEY_LEVELS_PATH, clock=None,
                 positions_path: Path | str | None = None):
        self._path = Path(path)
        self._clock = clock or cn_now  # 测试可注入固定时钟
        self._mtime: float | None = None
        self._levels: dict[str, dict] = {}
        self._date: str = ""
        self._prev: dict[str, float] = {}  # symbol → 上轮现价 (穿越基准)
        self._prev_ext: dict[str, tuple[float, float]] = {}  # symbol → 上轮 (日内高, 日内低)
        self._fired: set[tuple[str, float, str]] = set()
        self._fired_dyn: set[tuple[str, str, str]] = set()  # (symbol, 类别, dir)
        self._positions_path = Path(positions_path) if positions_path else DEFAULT_POSITIONS_PATH
        self._pos_mtime: float | None = None
        self._positions: set[str] = set()  # 持仓票纯代码集合 (动态位白名单)
        self._vwap_state: dict[str, str] = {}  # symbol → "above"/"below"/"in" (VWAP 滞回状态)

    def set_positions_snapshot_path(self, path: Path | str) -> None:
        """运行时指定持仓快照路径 (quote_service 注入 repo 后调用, 以 data_dir 为准)。"""
        p = Path(path)
        if p != self._positions_path:
            self._positions_path = p
            self._pos_mtime = None
            self._positions = set()

    def _reload_if_changed(self) -> None:
        """mtime 变化即重读; 失败保留上次名单 (取不到 ≠ 无名单)。"""
        try:
            mtime = self._path.stat().st_mtime
        except OSError:
            return  # 文件还不存在 (9:27 前) → 无名单
        if mtime == self._mtime:
            return
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.warning("key_levels.json 读取失败 (保留上次名单): %s", e)
            return
        self._mtime = mtime
        if raw.get("date") != self._date_today():
            self._levels = {}  # 非当日 (昨日残留) → 整份忽略
            return
        levels = raw.get("levels")
        self._levels = {str(k): v for k, v in levels.items()} if isinstance(levels, dict) else {}
        logger.info("key_levels.json 已加载: %d 只票", len(self._levels))
        # 热重载不清 _fired/_prev: 同一天内文件被重写不应重置去重

    def _reload_positions_if_changed(self) -> None:
        """持仓快照热加载 (owner 盘中可能新增持仓): mtime 变化即重读。

        读不到/空仓 = 全部按非持仓处理 (动态位关, 静态位不受影响)。
        解析失败保留上次集合并下轮重试 —— 快照是原子 rename 落盘, 解析失败
        只可能是瞬态, 贸然清空会把全天动态位误关。
        """
        try:
            mtime = self._positions_path.stat().st_mtime
        except OSError:
            self._pos_mtime = None
            if self._positions:
                logger.info("持仓快照不可读 (按非持仓处理): %s", self._positions_path)
            self._positions = set()
            return
        if mtime == self._pos_mtime:
            return
        try:
            raw = json.loads(self._positions_path.read_text(encoding="utf-8"))
            pos = raw.get("positions") if isinstance(raw, dict) else None
            if isinstance(pos, dict):
                held = {
                    str(k).split(".")[0]
                    for k, v in pos.items()
                    if isinstance(v, dict) and float(v.get("qty") or 0) > 0
                }
            else:
                held = set()
        except (OSError, ValueError, TypeError) as e:
            logger.warning("持仓快照读取失败 (保留上次持仓集合): %s", e)
            return
        self._pos_mtime = mtime
        if held != self._positions:
            logger.info("持仓快照已加载: %d 只持仓", len(held))
        self._positions = held

    def _date_today(self) -> str:
        return self._clock().strftime("%Y-%m-%d")

    def check(self, stock_records: list[dict]) -> list[dict]:
        """每轮行情刷新后调用; 返回本轮触发的告警事件 (可能为空)。

        stock_records: quote_service 的原始快照行, 用 symbol / last_price / timestamp(ms)。
        """
        now = self._clock()
        t = (now.hour, now.minute)
        if not (_CHECK_START <= t < _CHECK_END):
            return []
        self._reload_if_changed()
        if not self._levels:
            return []
        self._reload_positions_if_changed()
        today = self._date_today()
        if self._date != today:  # 跨日 (服务跨天常驻) 清基准与去重
            self._date = today
            self._prev = {}
            self._prev_ext = {}
            self._fired = set()
            self._fired_dyn = set()
            self._vwap_state = {}

        dyn_ready = t >= _DYNAMIC_START  # 早盘静默: 10:00 前动态位只建状态
        events: list[dict] = []
        for r in stock_records:
            # TSP 快照 symbol 带交易所后缀 (600000.SH), key_levels.json key 为纯代码
            sym = str(r.get("symbol") or "").split(".")[0]
            info = self._levels.get(sym)
            if not info:
                continue
            cur = r.get("last_price")
            if not isinstance(cur, (int, float)):
                continue
            cur = float(cur)
            prev = self._prev.get(sym)
            prev_ext = self._prev_ext.get(sym)  # 先取上轮基准, 下面才更新
            self._prev[sym] = cur
            hi, lo = r.get("high"), r.get("low")
            if isinstance(hi, (int, float)) and isinstance(lo, (int, float)):
                self._prev_ext[sym] = (float(hi), float(lo))  # 基准首轮也要建 (continue 之前)
            if prev is None:
                continue  # 首轮只建基准, 不判穿越
            for lv in info.get("levels") or []:
                price = lv.get("price")
                direction = lv.get("dir")
                if not isinstance(price, (int, float)) or direction not in ("above", "below"):
                    continue
                key = (sym, float(price), direction)
                if key in self._fired:
                    continue
                # above: 上轮在价位下方(含等于)、本轮严格站上; below 对称
                crossed = (prev <= price < cur) if direction == "above" else (prev >= price > cur)
                if crossed:
                    self._fired.add(key)
                    events.append({
                        "symbol": sym,
                        "name": info.get("name") or sym,
                        "price": cur,
                        "level": float(price),
                        "label": lv.get("label") or "",
                        "dir": direction,
                        "timestamp": r.get("timestamp"),
                    })
            if sym in self._positions:  # 动态位只对持仓票生效
                self._check_dynamic(sym, info, r, prev_ext, cur, events, dyn_ready)
        return events

    def _check_dynamic(
        self, sym: str, info: dict, r: dict,
        prev_ext: tuple[float, float] | None, cur: float, events: list[dict],
        allow_fire: bool,
    ) -> None:
        """动态位: VWAP(分时均价) 与日内高低 — 只对持仓票附加, 每类每方向当日只报首次。

        - VWAP = 当日累计成交额 ÷ (累计成交量[手] × 100), 快照字段直接算。
          滞回带: 上穿需现价 ≥ VWAP×1.002, 下穿需 ≤ VWAP×0.998; 带内不报,
          从带外回到带内不报, 反向穿出带才报对侧; 首个快照只建状态不当作
          穿越 (服务重启后不会对每只持仓票集中补报)。
        - 日内高低取**上一轮**快照的当日 high/low —— 本轮 high 已含现价,
          拿它判"上穿"恒不成立; 真突破需越过前高×1.005 / 前低×0.995
          (每创 1 分钱新高就报是噪音), 每方向每日一次去重保持。
        - allow_fire=False (09:30-10:00 早盘静默) 时只推进状态不触发。
        - volume/amount/high/low 缺失时跳过对应检查 (无价位可判, 不杜撰)。
        """
        name = info.get("name") or sym
        ts = r.get("timestamp")

        vol, amt = r.get("volume"), r.get("amount")
        if isinstance(vol, (int, float)) and isinstance(amt, (int, float)) and vol > 0 and amt > 0:
            vwap = float(amt) / (float(vol) * 100.0)
            if cur >= vwap * (1 + _VWAP_BAND):
                side = "above"
            elif cur <= vwap * (1 - _VWAP_BAND):
                side = "below"
            else:
                side = "in"
            prev_side = self._vwap_state.get(sym)
            self._vwap_state[sym] = side
            if (allow_fire and prev_side is not None
                    and side != prev_side and side != "in"
                    and (sym, "vwap", side) not in self._fired_dyn):
                self._fired_dyn.add((sym, "vwap", side))
                events.append({
                    "symbol": sym, "name": name, "price": cur,
                    "level": round(vwap, 2), "label": "分时均价", "dir": side,
                    "timestamp": ts, "kind": "dynamic",
                })

        if prev_ext is None:
            return
        ph, pl = prev_ext
        if (allow_fire and cur >= ph * (1 + _BREAK_MARGIN)
                and (sym, "high", "above") not in self._fired_dyn):
            self._fired_dyn.add((sym, "high", "above"))
            events.append({
                "symbol": sym, "name": name, "price": cur,
                "level": ph, "label": "日内高点", "dir": "above",
                "timestamp": ts, "kind": "dynamic",
            })
        if (allow_fire and cur <= pl * (1 - _BREAK_MARGIN)
                and (sym, "low", "below") not in self._fired_dyn):
            self._fired_dyn.add((sym, "low", "below"))
            events.append({
                "symbol": sym, "name": name, "price": cur,
                "level": pl, "label": "日内低点", "dir": "below",
                "timestamp": ts, "kind": "dynamic",
            })

# 分钟放量确认: 分钟数据新鲜度未过验收, 本次不接。
# 接入点在 check() 返回事件之后、飞书投递之前 (quote_service._check_key_levels),
# 届时按事件里的 symbol + 触发时刻回看分钟量比再决定是否放行/标注。
