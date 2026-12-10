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
- 去重: (symbol, price, dir) 当天只报一次, 反复穿越只报首次
- 热加载: 文件 mtime 变化即重读; date 非当日整份忽略; 重载不清去重状态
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

# 检查窗口 (北京时间, 含 9:30 不含 15:00); 窗口外不检查也不累计基准价,
# 避免竞价/盘后快照被当成穿越基准。
_CHECK_START = (9, 30)
_CHECK_END = (15, 0)


def format_key_level_message(ev: dict) -> str:
    """触发消息: 价格与数据时间必须来自行情快照, 不杜撰。

    例: 【关键位】天元智能(603273) 14.25 上穿 昨低14.14（数据时间 10:32:05）
    """
    arrow = "上穿" if ev["dir"] == "above" else "下穿"
    ts_ms = ev.get("timestamp")
    if isinstance(ts_ms, (int, float)) and ts_ms > 0:
        ts_str = datetime.fromtimestamp(ts_ms / 1000.0, tz=CN_TZ).strftime("%H:%M:%S")
        time_tail = f"（数据时间 {ts_str}）"
    else:
        time_tail = ""
    label = f"{ev['label']}{ev['level']:g}" if ev.get("label") else f"{ev['level']:g}"
    return f"【关键位】{ev['name']}({ev['symbol']}) {ev['price']:.2f} {arrow} {label}{time_tail}"


class KeyLevelMonitor:
    """key_levels.json 的当日关键位边沿检查器 (进程内状态, 无持久化)。"""

    def __init__(self, path: Path | str = DEFAULT_KEY_LEVELS_PATH, clock=None):
        self._path = Path(path)
        self._clock = clock or cn_now  # 测试可注入固定时钟
        self._mtime: float | None = None
        self._levels: dict[str, dict] = {}
        self._date: str = ""
        self._prev: dict[str, float] = {}  # symbol → 上轮现价 (穿越基准)
        self._fired: set[tuple[str, float, str]] = set()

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
        today = self._date_today()
        if self._date != today:  # 跨日 (服务跨天常驻) 清基准与去重
            self._date = today
            self._prev = {}
            self._fired = set()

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
            self._prev[sym] = cur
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
        return events

# 分钟放量确认: 分钟数据新鲜度未过验收, 本次不接。
# 接入点在 check() 返回事件之后、飞书投递之前 (quote_service._check_key_levels),
# 届时按事件里的 symbol + 触发时刻回看分钟量比再决定是否放行/标注。
