"""不完整的交易所响应不得覆盖证券维表或标记为当日完整快照。

回归背景 (上游 issue #539/#573): tickflow 免费通道单交易所间歇 503 时,
旧实现只记 warning 仍用残表整表覆盖, 该交易所全部标的从维表静默消失,
依赖维表名称的页面只剩代码。修复后任一交易所失败 (异常或空返回) 即
raise 保留原文件。
"""
from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import polars as pl
import pytest

from app.services import instrument_sync


def _client(monkeypatch, failed_exchange=None, *, empty=False):
    def fetch(exchange, *, instrument_type):
        assert instrument_type == "stock"
        if exchange == failed_exchange:
            if empty:
                return []
            raise RuntimeError("503 Service Unavailable")
        symbol = {"SH": "600000.SH", "SZ": "000001.SZ", "BJ": "920001.BJ"}[exchange]
        return [{"symbol": symbol, "name": exchange, "exchange": exchange}]

    monkeypatch.setattr(instrument_sync, "_fetch_instruments_via_provider", lambda: None)
    monkeypatch.setattr(instrument_sync, "get_client", lambda: SimpleNamespace(
        exchanges=SimpleNamespace(get_instruments=fetch),
    ))
    monkeypatch.setattr(instrument_sync.tf_client, "current_mode", lambda: "free")


@pytest.mark.parametrize("exchange", ["SH", "SZ", "BJ"])
@pytest.mark.parametrize("empty", [False, True])
def test_incomplete_response_preserves_existing_bytes(tmp_path, monkeypatch, exchange, empty):
    target = tmp_path / "instruments/instruments.parquet"
    target.parent.mkdir()
    pl.DataFrame({"symbol": ["000001.SZ"], "name": ["原名称"],
                  "as_of": [date(2026, 1, 1)]}).write_parquet(target)
    before = target.read_bytes()
    _client(monkeypatch, exchange, empty=empty)

    with pytest.raises(RuntimeError, match=exchange):
        instrument_sync.sync_instruments(tmp_path)

    assert target.read_bytes() == before


@pytest.mark.parametrize("empty", [False, True])
def test_incomplete_cold_start_does_not_publish_partial_table(tmp_path, monkeypatch, empty):
    _client(monkeypatch, "SZ", empty=empty)
    with pytest.raises(RuntimeError, match="SZ"):
        instrument_sync.sync_instruments(tmp_path)
    assert not (tmp_path / "instruments/instruments.parquet").exists()


def test_complete_response_is_published(tmp_path, monkeypatch):
    _client(monkeypatch)
    assert instrument_sync.sync_instruments(tmp_path) == 3
    result = pl.read_parquet(tmp_path / "instruments/instruments.parquet")
    assert set(result["exchange"]) == {"SH", "SZ", "BJ"}
    assert result["as_of"].to_list() == [instrument_sync.cn_today()] * 3


# ---- 瞬时 503 重试 (issue #573, 2026-12-10 09:10/15:35 两次实锤) ----

def _retry_client(monkeypatch, outcomes: dict):
    """outcomes: exchange → 异常列表 (逐次抛出, 耗尽后返回正常数据)。"""
    calls: list[str] = []

    def fetch(exchange, *, instrument_type):
        calls.append(exchange)
        seq = outcomes.get(exchange) or []
        if calls.count(exchange) <= len(seq):
            raise seq[calls.count(exchange) - 1]
        symbol = {"SH": "600000.SH", "SZ": "000001.SZ", "BJ": "920001.BJ"}[exchange]
        return [{"symbol": symbol, "name": exchange, "exchange": exchange}]

    monkeypatch.setattr(instrument_sync, "_fetch_instruments_via_provider", lambda: None)
    monkeypatch.setattr(instrument_sync, "get_client", lambda: SimpleNamespace(
        exchanges=SimpleNamespace(get_instruments=fetch),
    ))
    monkeypatch.setattr(instrument_sync.tf_client, "current_mode", lambda: "free")
    sleeps: list[float] = []
    monkeypatch.setattr(instrument_sync.time, "sleep", sleeps.append)
    return sleeps


def _server_error(msg: str):
    from tickflow import InternalServerError

    return InternalServerError(msg, code="PARSE_ERROR", status_code=503)


def test_transient_503_retries_then_succeeds(tmp_path, monkeypatch):
    from tickflow import InternalServerError  # noqa: F401 -- 见 _server_error

    sleeps = _retry_client(monkeypatch, {"SZ": [_server_error("<html>503</html>")] * 2})
    assert instrument_sync.sync_instruments(tmp_path) == 3
    # 两次失败 → 15s/30s 两次长退避后第三次成功, 维表照常发布
    assert sleeps == [15.0, 30.0]
    result = pl.read_parquet(tmp_path / "instruments/instruments.parquet")
    assert set(result["exchange"]) == {"SH", "SZ", "BJ"}


def test_sustained_503_exhausts_retries_and_preserves_file(tmp_path, monkeypatch):
    target = tmp_path / "instruments/instruments.parquet"
    target.parent.mkdir()
    pl.DataFrame({"symbol": ["000001.SZ"], "name": ["原名称"],
                  "as_of": [date(2026, 1, 1)]}).write_parquet(target)
    before = target.read_bytes()

    sleeps = _retry_client(monkeypatch, {"SZ": [_server_error("503")] * 10})
    with pytest.raises(RuntimeError, match="SZ"):
        instrument_sync.sync_instruments(tmp_path)

    # 3 次长退避 (15/30/60s) 全部耗尽后上抛, 原文件字节不变
    assert sleeps == [15.0, 30.0, 60.0]
    assert target.read_bytes() == before


def test_non_retryable_error_fails_fast(tmp_path, monkeypatch):
    sleeps = _retry_client(monkeypatch, {"SZ": [RuntimeError("boom")]})
    with pytest.raises(RuntimeError, match="证券维表同步不完整"):
        instrument_sync.sync_instruments(tmp_path)
    assert sleeps == []  # 非可重试错误不睡不重试
