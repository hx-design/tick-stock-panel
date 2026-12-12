from __future__ import annotations

import io
import json
import sys
import zipfile
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from app.extensions import BACKEND_EXTENSION_API_VERSION, ExtensionContext
from app.extensions.packages import ExtensionPackageStore, start_managed_extensions
from app.extensions.registry import BackendExtensionRegistry
from app.services import recap_seats, webhook_adapter
from app.services.ext_data import ExtConfigStore
from app.services.ext_pull import fetch_and_ingest
from app.services.recap_seat_labels import seat_label
from fastapi import FastAPI

SOURCE = Path(__file__).resolve().parents[2] / "packages" / "recap-seats"
DAY1, DAY2, DAY3 = [date(2026, 12, day) for day in (9, 10, 11)]
STOCK = "002642.SZ"
SEAT = "某证券营业部"


def _seat(day, net, scope="single", start=None):
    return {
        "date": day.isoformat(), "row_id": "0000", "kind": "seat", "symbol": STOCK,
        "stock": "荣联科技", "seat": SEAT, "scope": scope,
        "start_date": start or day.isoformat(), "buy": 2e4, "sell": 2e4 - net, "net": net,
    }


def _install(root):
    app = FastAPI()
    app.state.extension_registry = BackendExtensionRegistry()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.write(SOURCE / "extension.yaml", "extension.yaml")
        for path in (SOURCE / "backend").glob("*.py"):
            archive.write(path, f"backend/{path.name}")
    data = buf.getvalue()
    store = ExtensionPackageStore(root)
    preview = store.inspect(data)
    store.install(data, preview["digest"], preview["revision"])
    start_managed_extensions(app, ExtensionContext(BACKEND_EXTENSION_API_VERSION, root, SimpleNamespace()))
    assert app.state.managed_extension_versions == {"tsp.recap-seats": "1.0.1"}
    return app.state


def test_as_of_history_and_late_board_are_date_scoped():
    future = date(2026, 12, 14)
    books = {
        DAY1: [_seat(DAY1, 1e4)],
        DAY2: [_seat(DAY2, 2e4)],
        DAY3: [_seat(DAY3, -1e4), {
            **_seat(DAY3, 2e4, "multi", DAY1.isoformat()), "seat": "另一证券营业部"
        }],
        future: [{**_seat(future, -2e4), "stock": "不可穿越"}],
    }
    days = [DAY1, DAY2, DAY3, future]
    pending = recap_seats.render(DAY3, days, {k: v for k, v in books.items() if k != DAY3},
                                {STOCK}, {}, "未发布，待更新")
    assert f"{DAY3} 当日未发布" in pending and f"{DAY2} 前次披露回看" in pending
    assert "连续净买" in pending and "转净卖" not in pending and "不可穿越" not in pending

    after = recap_seats.render(future, days, {k: v for k, v in books.items() if k != future},
                              {STOCK}, {}, "取数失败，待补采")
    assert "当日取数失败" in after and f"{DAY3} 前次披露回看" in after
    assert "转净卖" in after and "隔日再披露转卖 1/2" in after and "多日榜" in after
    assert "不可穿越" not in after


def test_existing_rows_get_display_aliases_without_changing_disclosure_identity():
    xian = "开源证券股份有限公司西安西大街证券营业部"
    chengdu = "国泰海通证券股份有限公司成都天府大道证券营业"
    row = {**_seat(DAY3, -1e4), "seat": xian}
    chengdu_row = {**_seat(DAY3, 1e4), "seat": chengdu, "alias": "成都系", "alias_source": "扶摇"}
    connect = {**_seat(DAY3, 3e4), "seat": "深股通专用"}
    similar = {**_seat(DAY3, 4e4), "seat": "开源证券股份有限公司西安太华路证券营业部"}
    assert seat_label(similar)["seat_nickname"] is None
    assert seat_label(row)["seat_nickname_url"].endswith("/10046745")
    assert seat_label(chengdu_row)["seat_nickname_alternative"] == "成都帮"
    report = recap_seats.render(DAY3, [DAY3], {DAY3: [row, chengdu_row, connect, similar]},
                               {STOCK}, {}, "")
    assert f"开源量化（西安系）（开源证券西安西大街）〔平台量化标签〕〔牛牛股；原名 {xian}〕" in report
    assert "成都系（国泰海通证券成都天府大道）〔扶摇；牛牛股称成都帮" in report
    assert "深股通专用〔互联互通通道〕 净+3.0万" in report
    assert "alias" not in row and row["seat"] == xian


@pytest.mark.asyncio
async def test_managed_collection_retries_gaps_and_preserves_good_partition(tmp_path, monkeypatch):
    state = _install(tmp_path)
    config = ExtConfigStore(tmp_path).get(recap_seats.CONFIG_ID)
    implementation = state.extension_registry.get_ext_collector("tsp.recap-seats").implementation
    module = sys.modules[type(implementation).__module__]
    calls = []
    rows = {DAY2: [_seat(DAY2, 1e4)], DAY3: [_seat(DAY3, -1e4)]}

    def collect(_, day):
        calls.append(day)
        if day not in rows:
            raise ValueError("partial board")
        return rows[day]

    monkeypatch.setattr(module, "_collect_market", collect)
    monkeypatch.setattr(module, "cn_today", lambda: DAY3)
    monkeypatch.setattr(module, "_local_trading_days", lambda _: [DAY1, DAY2, DAY3])

    async def ingest(day):
        return await fetch_and_ingest(config, tmp_path, day, app_state=state)

    first = await ingest(DAY2)
    path = recap_seats.partition_path(tmp_path, DAY2)
    saved = path.read_bytes()
    assert first.status == "success"
    assert (await ingest(DAY2)).status == "skipped"
    assert path.read_bytes() == saved and calls == [DAY2]
    with pytest.raises(ValueError, match="partial board"):
        await ingest(DAY1)
    assert not recap_seats.partition_path(tmp_path, DAY1).exists()
    rows[DAY1] = [_seat(DAY1, 1e4)]
    assert (await ingest(DAY3)).status == "success"
    assert recap_seats.partition_path(tmp_path, DAY1).is_file()
    assert recap_seats.partition_path(tmp_path, DAY3).is_file()
    assert path.read_bytes() == saved


def test_long_feishu_card_keeps_section_and_fits_serialized_body(monkeypatch):
    payloads = []
    monkeypatch.setattr(webhook_adapter, "_post_feishu",
                        lambda _url, payload, _secret, **kwargs: payloads.append((payload, kwargs)) or True)
    section = recap_seats.HEADING + "\n荣联科技（公开席位）"
    ok = webhook_adapter.send_feishu_card(
        webhook_adapter.FEISHU_HOOK_PREFIX + "test", "每日复盘", str(DAY3),
        '中文"\\\n' * 10000, "test-secret", tail_md=section,
    )
    assert ok and len(payloads) == 1
    payload, kwargs = payloads[0]
    assert kwargs == {"max_attempts": 1}
    assert payload["msg_type"] == "interactive"
    assert payload["card"]["elements"][-1]["text"]["content"] == section
    assert len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()) < 20000
