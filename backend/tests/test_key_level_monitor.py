"""关键位边沿监控测试: 边沿检测/去重/热加载/过期 date/dir 语义/检查窗口/
动态位降噪 (持仓白名单/VWAP 滞回带/高低突破余量/早盘静默)。"""
from __future__ import annotations

import json
from datetime import datetime

from app.market_time import CN_TZ
from app.services.key_level_monitor import KeyLevelMonitor, format_key_level_message

TODAY = "2026-12-11"


def _clock(h=10, m=32):
    """固定时钟 (北京时间, 默认盘中且已过早盘静默窗口)。"""
    now = datetime(2026, 12, 11, h, m, 5, tzinfo=CN_TZ)
    return lambda: now


def _write(path, date=TODAY, levels=None):
    path.write_text(json.dumps({
        "date": date,
        "levels": levels if levels is not None else {
            "603273": {"name": "天元智能", "levels": [
                {"price": 14.14, "label": "昨低", "dir": "below"},
                {"price": 15.14, "label": "前高", "dir": "above"},
            ]},
        },
    }, ensure_ascii=False), encoding="utf-8")


def _write_positions(path, codes=("603273",)):
    """live 账户持仓快照 (qty>0 才算持仓)。"""
    path.write_text(json.dumps({
        "account": "live",
        "positions": {f"{c}.SZ": {"code": c, "qty": 1000} for c in codes},
    }, ensure_ascii=False), encoding="utf-8")


def _rec(price, ts_ms=1765903205000):
    """一条快照行; ts_ms 固定为盘中某时刻。"""
    return {"symbol": "603273", "last_price": price, "timestamp": ts_ms}


def test_above_crossing_fires_once_then_dedupe(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    assert mon.check([_rec(15.00)]) == []          # 首轮只建基准
    evs = mon.check([_rec(15.20)])                  # 上穿 15.14
    assert len(evs) == 1
    assert evs[0]["dir"] == "above" and evs[0]["level"] == 15.14
    assert mon.check([_rec(15.30)]) == []           # 同侧不动不报
    mon.check([_rec(15.00)])                        # 跌回下方 (below 位不匹配, above 未到)
    assert mon.check([_rec(15.20)]) == []           # 反复穿越只报首次


def test_below_crossing_and_dir_semantics(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    mon.check([_rec(14.20)])
    evs = mon.check([_rec(14.10)])                  # 下穿 14.14
    assert len(evs) == 1 and evs[0]["dir"] == "below"
    # 上穿 15.14 的价位被向下穿越不报; below 价位向上回穿不报
    mon.check([_rec(14.20)])
    assert mon.check([_rec(14.05)]) == []           # below 已报过, 去重
    # above 价位: 从上方跌到下方不触发 (dir 语义)
    mon2 = KeyLevelMonitor(path=f, clock=_clock())
    mon2.check([_rec(15.50)])
    assert mon2.check([_rec(15.00)]) == []          # 下穿 above 位 → 不报


def test_equal_price_is_not_crossing(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    mon.check([_rec(15.00)])
    assert mon.check([_rec(15.14)]) == []           # 恰好停在价位上 = 未站上
    assert mon.check([_rec(15.15)]) != []           # 再上一分才算上穿


def test_stale_date_ignored(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f, date="2026-12-10")                    # 昨日残留
    mon = KeyLevelMonitor(path=f, clock=_clock())
    mon.check([_rec(15.00)])
    assert mon.check([_rec(15.20)]) == []


def test_hot_reload_and_dedupe_survives(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    mon.check([_rec(15.00)])
    assert mon.check([_rec(15.20)]) != []           # 首次上穿已报
    f.write_text(json.dumps({                       # 重写文件 (mtime 变化): 换一只票
        "date": TODAY,
        "levels": {"600000": {"name": "平安银行", "levels": [
            {"price": 11.00, "label": "昨收-1%", "dir": "above"}]}},
    }, ensure_ascii=False), encoding="utf-8")
    # 文件系统 mtime 粒度可能同 tick, 显式推进保证热加载被识别
    import os
    st = f.stat()
    os.utime(f, (st.st_atime + 10, st.st_mtime + 10))
    mon.check([{"symbol": "600000", "last_price": 10.95, "timestamp": 1765903205000}])
    evs = mon.check([{"symbol": "600000", "last_price": 11.05, "timestamp": 1765903205000}])
    assert len(evs) == 1 and evs[0]["symbol"] == "600000"
    assert mon.check([_rec(15.00)]) == []           # 旧票已被新名单替换


def test_out_of_window_no_check_no_baseline(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    # 9:29 (窗口外): 不检查也不建基准
    mon = KeyLevelMonitor(path=f, clock=_clock(h=9, m=29))
    assert mon.check([_rec(15.00)]) == []
    # 进入窗口后首轮仍是建基准, 不会把 9:29 的价当成穿越基准误报
    mon2 = KeyLevelMonitor(path=f, clock=_clock(h=9, m=31))
    assert mon2.check([_rec(15.00)]) == []
    assert mon2.check([_rec(15.20)]) != []
    # 15:00 收盘后: 不再报
    mon3 = KeyLevelMonitor(path=f, clock=_clock(h=15, m=0))
    mon3.check([_rec(15.00)])
    assert mon3.check([_rec(15.20)]) == []


def test_message_format_from_real_snapshot_fields():
    msg = format_key_level_message({
        "symbol": "603273", "name": "天元智能", "price": 14.25,
        "level": 14.14, "label": "昨低", "dir": "above",
        "timestamp": 1765903925000,  # 2026-12-16? 只验证格式, 不验证日期
    })
    assert msg.startswith("【关键位】天元智能(603273) 14.25 上穿 昨低14.14（数据时间 ")
    assert msg.endswith("）")
    # 无 timestamp 时不杜撰时间
    msg2 = format_key_level_message({
        "symbol": "603273", "name": "天元智能", "price": 14.25,
        "level": 14.14, "label": "昨低", "dir": "below", "timestamp": None,
    })
    assert msg2 == "【关键位】天元智能(603273) 14.25 下穿 昨低14.14"


def test_symbol_suffix_normalized(tmp_path):
    """TSP 快照 symbol 带 .SH/.SZ 后缀, key_levels.json key 为纯代码 — 必须匹配上。"""
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    rec = lambda p: {"symbol": "603273.SH", "last_price": p, "timestamp": 1765903205000}
    mon.check([rec(15.00)])
    evs = mon.check([rec(15.20)])
    assert len(evs) == 1 and evs[0]["symbol"] == "603273"
    assert format_key_level_message(evs[0]).startswith("【关键位】天元智能(603273)")


def test_missing_file_and_missing_symbol(tmp_path):
    mon = KeyLevelMonitor(path=tmp_path / "nope.json", clock=_clock())
    assert mon.check([_rec(15.00)]) == []           # 文件不存在 → 无名单, 不报也不炸
    f = tmp_path / "key_levels.json"
    _write(f)
    mon = KeyLevelMonitor(path=f, clock=_clock())
    mon.check([{"symbol": "999999", "last_price": 15.20, "timestamp": 1}])  # 不在名单
    assert mon.check([{"symbol": "999999", "last_price": 15.30, "timestamp": 1}]) == []


# ── 动态位 (VWAP / 日内高低; 2026-12-11 降噪: 持仓白名单+滞回带+突破余量+早盘静默) ──
def _drec(price, ts_ms=1765903205000, volume=None, amount=None, high=None, low=None):
    """带动态位字段的快照行 (volume 单位=手, amount 单位=元)。"""
    r = {"symbol": "603273", "last_price": price, "timestamp": ts_ms}
    if volume is not None:
        r["volume"] = volume
    if amount is not None:
        r["amount"] = amount
    if high is not None:
        r["high"] = high
    if low is not None:
        r["low"] = low
    return r


def _mon(tmp_path, clock=None, held=("603273",)):
    """持仓 603273 的监控器 (动态位只对持仓票生效)。"""
    f = tmp_path / "key_levels.json"
    _write(f)
    pos = tmp_path / "snapshot.json"
    _write_positions(pos, codes=held)
    return KeyLevelMonitor(path=f, clock=clock or _clock(), positions_path=pos)


def test_dynamic_only_for_held_positions(tmp_path):
    """非持仓票 (名单内但未持仓) 不触发动态位; 静态位照常。"""
    mon = _mon(tmp_path, held=("600000",))          # 持仓另一只, 603273 只在名单
    mon.check([_drec(14.00, high=14.50, low=13.80)])
    assert mon.check([_drec(14.60, high=14.60, low=13.80)]) == []  # 未持仓 → 动静全无
    evs = mon.check([_drec(15.20, high=15.20, low=13.80)])         # 静态前高照常报
    assert len(evs) == 1 and evs[0].get("kind") is None and evs[0]["level"] == 15.14


def test_dynamic_vwap_hysteresis_band(tmp_path):
    """VWAP 滞回带 ±0.2%: 带内抖动不报, 穿出带报一次, 回带不报, 反向穿出报对侧。"""
    mon = _mon(tmp_path)
    # 各轮 VWAP 恒为 20.00 → 上带 20.04, 下带 19.96
    mon.check([_drec(20.00, volume=10_000, amount=20_000_000)])    # 带内, 建状态
    assert mon.check([_drec(20.03, volume=10_050, amount=20_100_000)]) == []  # 带内上抖
    assert mon.check([_drec(19.98, volume=10_100, amount=20_200_000)]) == []  # 带内下抖
    evs = mon.check([_drec(20.05, volume=10_150, amount=20_300_000)])         # 穿出上带
    assert len(evs) == 1 and evs[0]["kind"] == "dynamic"
    assert evs[0]["label"] == "分时均价" and evs[0]["dir"] == "above"
    assert evs[0]["level"] == 20.0
    assert mon.check([_drec(20.00, volume=10_200, amount=20_400_000)]) == []  # 回带不报
    assert mon.check([_drec(20.10, volume=10_250, amount=20_500_000)]) == []  # 同侧再穿出已去重
    evs = mon.check([_drec(19.90, volume=10_300, amount=20_600_000)])         # 反向穿出下带
    assert len(evs) == 1 and evs[0]["dir"] == "below" and evs[0]["label"] == "分时均价"


def test_dynamic_vwap_first_observation_builds_state_only(tmp_path):
    """首个快照在带外不当作穿越 (服务午休重启后不会对每只持仓票集中补报)。"""
    mon = _mon(tmp_path)
    mon.check([_drec(20.10, volume=10_000, amount=20_000_000)])    # 首轮建基准
    assert mon.check([_drec(20.20, volume=10_050, amount=20_100_000)]) == []  # 带外上方: 只建状态
    evs = mon.check([_drec(19.90, volume=10_100, amount=20_200_000)])         # 反向穿出下带
    assert len(evs) == 1 and evs[0]["dir"] == "below"


def test_dynamic_vwap_requires_volume_amount(tmp_path):
    mon = _mon(tmp_path)
    mon.check([_drec(19.80)])                       # 缺 volume/amount → 无 VWAP
    assert mon.check([_drec(20.50)]) == []          # 静态位之上但动态位无从判, 不报


def test_dynamic_high_low_break_margin(tmp_path):
    """日内高低真突破 ±0.5%: +0.4% 假突破不报, 越过 (抬升后前高×1.005) 才报; 下破对称。"""
    mon = _mon(tmp_path)
    mon.check([_drec(14.00, high=15.00, low=14.00)])               # 基准: 前高 15.00
    assert mon.check([_drec(15.06, high=15.06, low=14.00)]) == []  # +0.4% < 15.075 → 不报
    evs = mon.check([_drec(15.21, high=15.21, low=14.00)])         # 越过 15.06×1.005=15.135 → 报
    dyn = [e for e in evs if e.get("kind") == "dynamic"]
    assert len(dyn) == 1 and dyn[0]["label"] == "日内高点" and dyn[0]["level"] == 15.06
    assert any(e.get("kind") is None and e["level"] == 15.14 for e in evs)  # 静态前高照常
    mon2 = _mon(tmp_path)
    mon2.check([_drec(14.00, high=15.00, low=14.00)])              # 基准: 前低 14.00
    assert mon2.check([_drec(13.95, high=15.00, low=13.95)]) == []  # -0.36% > 13.93 → 不报
    evs = mon2.check([_drec(13.85, high=15.00, low=13.85)])         # 越过 13.95×0.995=13.88 → 报
    assert len(evs) == 1 and evs[0]["label"] == "日内低点" and evs[0]["dir"] == "below"


def test_dynamic_morning_silence_before_10(tmp_path):
    """早盘静默: 09:30-10:00 动态位只建状态不触发; 静态位不受影响; 10:00 起按规则报。"""
    now = {"t": datetime(2026, 12, 11, 9, 45, 0, tzinfo=CN_TZ)}
    mon = _mon(tmp_path, clock=lambda: now["t"])
    mon.check([_drec(14.00, high=14.50, low=13.80)])
    assert mon.check([_drec(14.60, high=14.60, low=13.80)]) == []  # 9:45 突破前高: 静默
    evs = mon.check([_drec(15.20, high=15.20, low=13.80)])         # 静态前高照常报
    assert len(evs) == 1 and evs[0].get("kind") is None and evs[0]["level"] == 15.14
    now["t"] = datetime(2026, 12, 11, 10, 1, 0, tzinfo=CN_TZ)
    assert mon.check([_drec(15.00, high=15.20, low=13.80)]) == []  # 静默期内的突破不补报
    evs = mon.check([_drec(15.40, high=15.40, low=13.80)])         # 10:01 后真突破 (≥15.276)
    assert len(evs) == 1 and evs[0]["label"] == "日内高点" and evs[0]["kind"] == "dynamic"


def test_dynamic_positions_hot_reload(tmp_path):
    """持仓集合热加载: 盘中新增持仓 (快照 mtime 变化) 后动态位开始生效。"""
    import os
    f = tmp_path / "key_levels.json"
    _write(f)
    pos = tmp_path / "snapshot.json"
    _write_positions(pos, codes=())                  # 空仓 → 动态位全关
    mon = KeyLevelMonitor(path=f, clock=_clock(), positions_path=pos)
    mon.check([_drec(14.00, high=14.50, low=13.80)])
    assert mon.check([_drec(14.60, high=14.60, low=13.80)]) == []
    _write_positions(pos, codes=("603273",))         # 盘中买入 603273
    st = pos.stat()
    os.utime(pos, (st.st_atime + 10, st.st_mtime + 10))
    evs = mon.check([_drec(14.70, high=14.70, low=13.80)])         # 新持仓的真突破
    assert len(evs) == 1 and evs[0]["label"] == "日内高点" and evs[0]["kind"] == "dynamic"


def test_dynamic_dedup_resets_next_day_and_static_untouched(tmp_path):
    f = tmp_path / "key_levels.json"
    _write(f)
    pos = tmp_path / "snapshot.json"
    _write_positions(pos)
    mon = KeyLevelMonitor(
        path=f, positions_path=pos,
        clock=lambda: datetime(2026, 12, 11, 10, 0, 0, tzinfo=CN_TZ))
    mon.check([_drec(20.10, high=20.20, low=19.90)])
    evs = mon.check([_drec(20.40, high=20.40, low=19.90)])         # 真突破 (≥20.301)
    assert len(evs) == 1 and evs[0]["label"] == "日内高点"
    # 次日: 基准与去重清空, 高点可再报
    _write(f, date="2026-12-12")
    import os
    st = f.stat()
    os.utime(f, (st.st_atime + 10, st.st_mtime + 10))
    mon2 = KeyLevelMonitor(
        path=f, positions_path=pos,
        clock=lambda: datetime(2026, 12, 12, 10, 0, 0, tzinfo=CN_TZ))
    mon2.check([_drec(20.10, high=20.20, low=19.90)])
    evs = mon2.check([_drec(20.40, high=20.40, low=19.90)])
    assert len(evs) == 1 and evs[0]["label"] == "日内高点"


def test_dynamic_message_format():
    msg = format_key_level_message({
        "symbol": "603273", "name": "天元智能", "price": 14.50,
        "level": 14.49, "label": "分时均价", "dir": "above",
        "timestamp": None, "kind": "dynamic",
    })
    assert msg == "【关键位·动态】天元智能(603273) 14.50 上穿 分时均价14.49"
    msg2 = format_key_level_message({
        "symbol": "603273", "name": "天元智能", "price": 14.90,
        "level": 14.5, "label": "日内高点", "dir": "above",
        "timestamp": None, "kind": "dynamic",
    })
    assert msg2 == "【关键位·动态】天元智能(603273) 14.90 上穿 日内高点14.5"
