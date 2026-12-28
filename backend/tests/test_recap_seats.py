from __future__ import annotations

import io
import json
import sys
import zipfile
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI

from app.extensions import BACKEND_EXTENSION_API_VERSION, ExtensionContext
from app.extensions.packages import ExtensionPackageStore, start_managed_extensions
from app.extensions.registry import BackendExtensionRegistry
from app.services import recap_seats, webhook_adapter
from app.services.ext_data import ExtConfigStore
from app.services.ext_pull import fetch_and_ingest
from app.services.recap_seat_labels import seat_label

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
    assert app.state.managed_extension_versions == {"tsp.recap-seats": "1.2.2"}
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
    monkeypatch.setattr(module.shanghai, "fetch", lambda *_: [])
    monkeypatch.setattr(module, "_web_rows", lambda *_: [])
    monkeypatch.setattr(module, "cn_now", lambda: datetime(2026, 12, 11, 20, 25))
    monkeypatch.setattr(module.capital, "collect_scheduled", lambda *_, **__: None)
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


@pytest.mark.asyncio
async def test_saved_shenzhen_partition_gets_shanghai_and_web_without_replacing_rows(tmp_path, monkeypatch):
    state = _install(tmp_path)
    config = ExtConfigStore(tmp_path).get(recap_seats.CONFIG_ID)
    plugin = state.extension_registry.get_ext_collector("tsp.recap-seats").implementation
    module = sys.modules[type(plugin).__module__]
    monkeypatch.setattr(module, "cn_today", lambda: DAY3)
    monkeypatch.setattr(module, "_local_trading_days", lambda _: [DAY3])
    monkeypatch.setattr(module.capital, "collect_scheduled", lambda *_, **__: None)
    monkeypatch.setattr(module, "_collect_market", lambda *_: [{**_seat(DAY3, 1e4), "source": "深交所"}])
    monkeypatch.setattr(module, "_web_rows", lambda *_: [])
    ready = set()

    def fetch(day, board):
        if board not in ready:
            raise ValueError("temporary failure")
        code = "600000.SH" if board == "sh_main" else "688130.SH"
        return [{**_seat(day, 0), "symbol": code, "net": None, "buy": 12_000., "sell": None,
                 "source": "上交所", "row_id": board + ":0"}]

    monkeypatch.setattr(module.shanghai, "fetch", fetch)

    async def run():
        return await fetch_and_ingest(config, tmp_path, DAY3, app_state=state)

    assert (await run()).status == "partial"
    original = [r for r in module._saved(tmp_path, DAY3) if r["kind"] == "seat"]
    ready.add("sh_main")
    assert (await run()).status == "partial"
    partial = recap_seats.render(DAY3, [DAY3], {DAY3: module._saved(tmp_path, DAY3)}, {"688130.SH"}, {}, "")
    assert "当日所属交易所披露待齐" in partial and "当日未上榜" not in partial
    ready.add("sh_star")
    monkeypatch.setattr(module, "_web_rows", lambda *_: [
        {"kind": "web", "symbol": STOCK, "scope": "unknown", "source": "牛牛股"},
    ])
    assert (await run()).status == "success"
    path = recap_seats.partition_path(tmp_path, DAY3)
    complete = path.read_bytes()
    assert (await run()).status == "skipped"
    assert path.read_bytes() == complete
    all_rows = module._saved(tmp_path, DAY3)
    assert [r for r in all_rows if r["source"] == "深交所"] == original
    assert len([r for r in all_rows if r["source"] == "上交所"]) == 2
    text = recap_seats.render(DAY3, [DAY3], {DAY3: all_rows}, {"600000.SH"}, {}, "")
    assert "买+1.2万 卖未知 净未知" in text


def test_shanghai_uses_official_dates_and_local_units(tmp_path):
    plugin = _install(tmp_path).extension_registry.get_ext_collector("tsp.recap-seats").implementation
    shanghai = sys.modules[type(plugin).__module__].shanghai
    d = "20261211"
    a = {"secType": "A", "secCode": "600000", "secAbbr": "浦发银行", "tradeDate": d,
         "abnormalStart": d, "abnormalEnd": d, "refType": "11",
         "branchNameB": "甲,机构专用,机构专用", "branchTxAmtB": "200,400,400",
         "branchNameS": "甲,机构专用,乙", "branchTxAmtS": "100,300,10"}
    batch = [a, {**a, "refType": "13"}]
    official = {"pageHelp": {"data": batch}}
    rows = shanghai.parse(DAY3, "sh_main", official)
    assert len(rows) == 5
    assert next(r for r in rows if r["seat"] == "甲")["net"] == 100
    assert next(r for r in rows if r["seat"] == "乙")["buy"] is None
    assert all(r["net"] is None for r in rows if r["seat"] == "机构专用")
    assert len({r["row_id"] for r in rows}) == len(rows)
    kcb = {"pageHelp": {"data": [{**a, "secCode": "688130", "unnormalStartDate": "20261209", "unnormalEndDate": d,
                                "deptNameB": "甲", "deptTxAmtB": "2", "deptNameS": "甲", "deptTxAmtS": "1.1"}]}}
    star, = shanghai.parse(DAY3, "sh_star", kcb)
    assert (star["net"], star["scope"], star["start_date"]) == (9000, "multi", "2026-12-09")
    with pytest.raises(ValueError, match="日期错位"):
        shanghai.parse(DAY2, "sh_main", official)


def test_shanghai_main_mixed_seats_and_investor_categories(tmp_path):
    plugin = _install(tmp_path).extension_registry.get_ext_collector("tsp.recap-seats").implementation
    shanghai = sys.modules[type(plugin).__module__].shanghai
    day = date(2026, 12, 14)
    ordinary = {
        "secType": "A", "secCode": "603890", "secAbbr": "春秋电子", "tradeDate": "20261214",
        "refType": "1", "abnormalStart": "20261210", "abnormalEnd": "20261214",
        "branchNameB": "某营业部", "branchTxAmtB": "200", "branchNameS": "某营业部", "branchTxAmtS": "100",
    }
    aggregate = {
        "secType": "A", "secCode": "603359", "secAbbr": "*ST东珠", "tradeDate": "20261214",
        "refType": "Z6", "unnormalStart": "20261204", "unnormalEnd": "20261214",
        "A00": {"investorDesc": "自然人", "investorTxAmtB": "6768.61"},
    }

    def parse(*batch):
        return shanghai.parse(day, "sh_main", {"pageHelp": {"data": list(batch)}})

    summary, seat = parse(ordinary, aggregate)
    assert summary["kind"] == "listed" and summary["scope"] == "multi"
    assert summary["start_date"] == "2026-12-04" and summary["symbol"] == "603359.SH"
    assert summary["seat"] is summary["buy"] is summary["sell"] is summary["net"] is None
    assert "严重异常" in summary["reason"]
    assert seat["kind"] == "seat" and seat["net"] == 100 and seat["start_date"] == "2026-12-10"
    with pytest.raises(ValueError, match="期间"):
        parse(ordinary, {**aggregate, "refType": "11"})
    with pytest.raises(ValueError, match="期间"):
        parse(ordinary, {**aggregate, "unnormalEnd": "20261213"})
    with pytest.raises(ValueError, match="明细"):
        parse({k: v for k, v in ordinary.items() if not k.startswith("branch")})
    star = {
        **aggregate, "secCode": "688066", "refType": "10",
        "unnormalStartDate": "20261204", "unnormalEndDate": "20261214",
    }
    row, = shanghai.parse(day, "sh_star", {"pageHelp": {"data": [star]}})
    assert row["kind"] == "listed" and row["seat"] is None and row["start_date"] == "2026-12-04"


def test_capital_rank_missing_and_partial_pages_leave_no_coverage(tmp_path, monkeypatch):
    from app.services.recap_capital import CAPITAL_ID, read_day

    plugin = _install(tmp_path).extension_registry.get_ext_collector("tsp.recap-seats").implementation
    capital = sys.modules[type(plugin).__module__].capital
    day = date(2026, 12, 28)
    monkeypatch.setattr(capital, "cn_today", lambda: date(2026, 12, 29))
    monkeypatch.setattr(capital.sources, "sz_blocks", lambda _: [])
    monkeypatch.setattr(capital.sources, "sh_blocks", lambda _: [])
    config = ExtConfigStore(tmp_path).get(CAPITAL_ID)
    url = capital.sources.RANK_URL + str(day)

    def serve(status, html):
        def get(actual_url, **kwargs):
            assert actual_url == url and not kwargs["follow_redirects"]
            return httpx.Response(status, text=html, request=httpx.Request("GET", url))

        monkeypatch.setattr(capital.sources.httpx, "get", get)

    serve(404, "<h1>2026-12-28 暂无持仓数据</h1>")
    assert capital.sync_day(tmp_path, day, config)["rank"] == "待披露"
    serve(404, "<h1>Not Found</h1>")
    assert capital.sync_day(tmp_path, day, config)["rank"] == "取数失败"
    serve(200, "<h1>2026-12-25 主力资金净流入榜</h1>")
    assert capital.sync_day(tmp_path, day, config)["rank"] == "取数失败"
    serve(200, "<h1>2026-12-28 主力资金净流入榜</h1><h2>主力净流入前 50 名</h2><table></table>")
    assert capital.sync_day(tmp_path, day, config)["rank"] == "取数失败"
    assert {row["kind"] for row in read_day(tmp_path, day)} == {"coverage_block_sz", "coverage_block_sh"}

    def table(direction, size, code, net):
        header = f"排名 股票 代码 涨跌幅 收盘价 主力净流{direction} 净占比 换手率 成交额".split()
        items = [header, *([
            n, "示例股票", f"{code + n:06d}", "1%", "10", net, "2%", "3%", "1亿元",
        ] for n in range(1, size + 1))]
        return (
            f"<h2>主力净流{direction}前 {size} 名</h2><table>"
            + "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in cells) + "</tr>" for cells in items)
            + "</table>"
        )

    complete = (
        "<h1>2026-12-28 主力资金净流入榜</h1>"
        + table("入", 50, 600000, "1万元")
        + table("出", 20, 300000, "-1万元")
    )
    serve(200, complete.replace("<td>50</td>", "<td>49</td>", 1))
    assert capital.sync_day(tmp_path, day, config)["rank"] == "取数失败"
    serve(200, complete)
    assert capital.sync_day(tmp_path, day, config) == {"rank": 70}
    assert sum(row["kind"] == "coverage_rank" for row in read_day(tmp_path, day)) == 1
    serve(503, "")
    assert capital.sync_day(tmp_path, day, config) == {}
    assert sum(row["kind"] == "rank" for row in read_day(tmp_path, day)) == 70


def test_long_feishu_card_keeps_section_and_fits_serialized_body(monkeypatch):
    payloads = []
    def capture(_url, payload, _secret, max_attempts):
        payloads.append((payload, max_attempts))
        return True

    monkeypatch.setattr(webhook_adapter, "_post_feishu", capture)
    section = recap_seats.HEADING + "\n荣联科技（公开席位）"
    ok = webhook_adapter.send_feishu_card(
        webhook_adapter.FEISHU_HOOK_PREFIX + "test", "每日复盘", str(DAY3),
        '中文"\\\n' * 10000, "test-secret", tail_md=section,
    )
    assert ok and len(payloads) == 1
    payload, max_attempts = payloads[0]
    # 2026-12-16 15:41 复盘卡 DNS 瞬时失败丢卡后, tail_md 分支改走全量退避重试
    # (不再固定 max_attempts=1); 卡片尺寸二分与末节保留行为不变
    assert max_attempts == 4
    assert payload["msg_type"] == "interactive"
    assert payload["card"]["elements"][-1]["text"]["content"] == section
    assert len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()) < 20000


def test_capital_uses_weighted_complete_windows_and_reports_nonlisting(tmp_path, monkeypatch):
    from app.services import recap_capital as cap

    other = "300308.SZ"
    rows = {
        DAY1: [{"kind": "rank", "symbol": STOCK, "stock": "荣联科技", "net": -2e7, "amount": 2e8,
                "change": -.01, "turnover": .15, "source": "牛牛股"}],
        DAY2: [{"kind": "rank", "symbol": STOCK, "stock": "荣联科技", "net": -1e7, "amount": 1e8,
                "change": -.02, "turnover": .15, "source": "牛牛股"}],
        DAY3: [
            {"kind": "coverage_rank"}, {"kind": "coverage_block_sz"},
            {"kind": "rank", "symbol": STOCK, "stock": "荣联科技", "net": -6e6, "amount": 3e8,
             "change": .015, "turnover": .47, "source": "牛牛股"},
            {"kind": "rank", "symbol": other, "stock": "中际旭创", "net": 11.48e8, "amount": 197.9e8,
             "change": .0077, "turnover": .0444, "source": "牛牛股"},
            {"kind": "block_sz", "symbol": other, "stock": "中际旭创", "amount": 224253200.,
             "buyer": "机构专用", "seller": "机构专用", "method": "协议大宗", "source": "深交所"},
        ],
    }
    monkeypatch.setattr(cap, "read_day", lambda _, day: rows.get(day, []))
    lhbs = {DAY1: [_seat(DAY1, 2e4)], DAY2: [_seat(DAY2, 1e4)],
            DAY3: [{**_seat(DAY3, 1e4), "symbol": "002100.SZ"}]}
    output = cap.render_capital(tmp_path, DAY3, [DAY1, DAY2, DAY3, date(2026, 12, 14)],
                                lhbs, {STOCK}, {})
    assert "净流入 · 中际旭创+11.48亿" in output and "净流出 · 荣联科技-0.06亿" in output
    assert "近3日未上榜观察 · 中际旭创 前一交易日缺数" in output
    assert "3日-0.36亿（-6.0%）" in output and "5日缺数（3/5）" in output
    assert "当日只有榜单净额，缺分档" in output
    assert "连续3个交易日净流出" in output
    assert "当日未上榜，同席买卖未知" in output
    assert "深交所协议大宗 · 中际旭创 1笔，成交+2.24亿，机构买+2.24亿、卖+2.24亿" in output
    assert "沪市成交申报大宗暂无当日已验证分区" in output


def test_capital_history_uses_complete_single_source_and_dated_reference(tmp_path, monkeypatch):
    from app.services import recap_capital as cap

    days = [date(2026, 12, d) for d in (7, 8, 9, 10, 11)]
    end = days[-1].isoformat()
    history = {"kind": "flow_history", "symbol": STOCK, "net": -1e8, "amount": 2e8,
               "source": "证券之星", "source_date": end}
    main = {"kind": "flow", "symbol": STOCK, "net": 2e8, "amount": 2e8,
            "source": "牛牛股", "change": 0}
    rows = {day: [history] for day in days}
    for day in days[-3:]:
        rows[day].append(main)
    rows[days[-1]].append({"kind": "industry_history", "symbol": STOCK, "industry": "软件服务",
                           "change": -.015, "source_date": days[0].isoformat()})
    monkeypatch.setattr(cap, "read_day", lambda _, day: rows.get(day, []))

    def render(day):
        return cap.render_capital(tmp_path, day, days, {}, {STOCK}, {})

    assert "3日+6.00亿（+100.0%） / 5日-5.00亿（-50.0%，证星补录）" in render(days[-1])
    assert "软件服务同期参考中位涨跌-1.5%" in render(days[-1])
    assert "证星补录" not in render(days[1])
    rows[days[0]] = []
    assert "5日缺数（3/5）" in render(days[-1])


def test_public_flow_retries_recent_holes_without_overwriting(tmp_path, monkeypatch):
    from app.services.recap_capital import CAPITAL_ID, read_day

    plugin = _install(tmp_path).extension_registry.get_ext_collector("tsp.recap-seats").implementation
    capital = sys.modules[type(plugin).__module__].capital
    config = ExtConfigStore(tmp_path).get(CAPITAL_ID)
    monkeypatch.setattr(capital, "cn_now", lambda: datetime(2026, 12, 11, 18))
    monkeypatch.setattr(capital, "activity", lambda *_, **__: [])
    tracked = "002242.SZ"

    def flow(day, net):
        return {"kind": "flow", "symbol": tracked, "stock": "九阳股份", "date": day.isoformat(),
                "row_id": "flow", "net": net, "amount": 1e8, "source": "牛牛股"}

    capital.rows_to_parquet([flow(DAY3, 42)], config, tmp_path, snapshot_date=DAY3)
    calls = []

    def fetch(symbol):
        calls.append(symbol)
        if len(calls) == 1:
            raise ValueError("source missing")
        return [flow(DAY2, 10), flow(DAY3, 5), flow(date(2026, 12, 14), -1)]

    monkeypatch.setattr(capital.sources, "stock_flows", fetch)
    for _ in range(2):
        capital._supplement_public_flow(tmp_path, DAY3, config, [DAY1, DAY2, DAY3], {tracked}, {tracked})
    assert calls == [tracked, tracked]
    assert read_day(tmp_path, DAY2)[0]["net"] == 10
    assert read_day(tmp_path, DAY3)[0]["net"] == 42
    assert not read_day(tmp_path, date(2026, 12, 14))


def _flow_capital_plugin(tmp_path, monkeypatch):
    from app.services.recap_capital import CAPITAL_ID

    plugin = _install(tmp_path).extension_registry.get_ext_collector("tsp.recap-seats").implementation
    capital = sys.modules[type(plugin).__module__].capital
    config = ExtConfigStore(tmp_path).get(CAPITAL_ID)
    monkeypatch.setattr(capital, "cn_now", lambda: datetime(2026, 12, 11, 18))
    monkeypatch.setattr(capital, "activity", lambda *_, **__: [])
    return capital, config


def test_public_flow_prioritizes_live_positions_and_keeps_missing_honest(tmp_path, monkeypatch):
    """回归 12-21 验收①: 持仓票不在公开活跃榜也要拉个股页; 牛牛股无数据时如实缺数不虚构。"""
    from app.services.recap_capital import read_day

    capital, config = _flow_capital_plugin(tmp_path, monkeypatch)
    held, disclosed = "600206.SH", "002086.SZ"
    live_dir = tmp_path / "paper" / "accounts" / "live"
    live_dir.mkdir(parents=True)
    (live_dir / "snapshot.json").write_text(json.dumps({
        "positions": {held: {"qty": 100}, "000001.SZ": {"qty": 0}},
    }), encoding="utf-8")
    calls = []

    def fetch(symbol):
        calls.append(symbol)
        if symbol != held:
            raise ValueError("个股页无数据")
        return [{"kind": "flow", "symbol": held, "stock": "有研新材", "date": DAY3.isoformat(),
                 "net": 5e7, "amount": 1e8, "source": "牛牛股"}]

    monkeypatch.setattr(capital.sources, "stock_flows", fetch)
    # disclosed 票连续上榜进优先位; 持仓票必须排在其前, 不与轮换预算竞争
    capital._supplement_public_flow(tmp_path, DAY3, config, [DAY1, DAY2, DAY3],
                                    {disclosed}, {disclosed})
    assert calls[0] == held and calls == [held, disclosed]
    flow_rows = [r for r in read_day(tmp_path, DAY3) if r["kind"] == "flow"]
    assert [r["symbol"] for r in flow_rows] == [held]
    assert flow_rows[0]["row_id"] == f"flow:{held}"
    # 无数据的公开样本不写行; 下一轮仍会重试 (pending 未消除)
    capital._supplement_public_flow(tmp_path, DAY3, config, [DAY1, DAY2, DAY3],
                                    {disclosed}, {disclosed})
    assert calls[-1] == disclosed and len(calls) == 4
    assert not [r for r in read_day(tmp_path, DAY3) if r["kind"] == "flow" and r["symbol"] == disclosed]


def test_flow_row_ids_carry_stock_key_and_coexist_with_legacy_rows(tmp_path, monkeypatch):
    """回归 12-21 验收②: flow 行 row_id 拼股票键; 历史分区 row_id="flow" 行不回填不误删。"""
    from app.services.recap_capital import read_day

    capital, config = _flow_capital_plugin(tmp_path, monkeypatch)
    legacy, held = "002242.SZ", "600206.SH"
    # 模拟历史风格分区: 同日 7 行 flow 共用字面量 row_id="flow"
    capital.rows_to_parquet([
        {"kind": "flow", "symbol": legacy, "stock": "九阳股份", "date": DAY3.isoformat(),
         "row_id": "flow", "net": 42, "amount": 1e8, "source": "牛牛股"},
    ], config, tmp_path, snapshot_date=DAY3)
    live_dir = tmp_path / "paper" / "accounts" / "live"
    live_dir.mkdir(parents=True)
    (live_dir / "snapshot.json").write_text(json.dumps({"positions": {held: {"qty": 100}}}),
                                            encoding="utf-8")

    def fetch(symbol):
        if symbol == held:
            return [{"kind": "flow", "symbol": held, "stock": "有研新材", "date": DAY3.isoformat(),
                     "net": 5e7, "amount": 1e8, "source": "牛牛股"}]
        return [{"kind": "flow", "symbol": legacy, "stock": "九阳股份", "date": day.isoformat(),
                 "net": 1, "amount": 1e8, "source": "牛牛股"} for day in (DAY2, DAY3)]

    monkeypatch.setattr(capital.sources, "stock_flows", fetch)
    capital._supplement_public_flow(tmp_path, DAY3, config, [DAY1, DAY2, DAY3],
                                    {legacy}, {legacy})
    # 当日分区: legacy 旧行原样保留 (symbol 守卫不重写), held 新行带股票键; 两行 row_id 不冲突
    day3 = [r for r in read_day(tmp_path, DAY3) if r["kind"] == "flow"]
    assert {r["symbol"] for r in day3} == {legacy, held} and len(day3) == 2
    assert {r["row_id"] for r in day3} == {"flow", f"flow:{held}"}
    # 历史分区补写的行同样带股票键
    day2 = [r for r in read_day(tmp_path, DAY2) if r["kind"] == "flow"]
    assert [r["row_id"] for r in day2] == [f"flow:{legacy}"]


def test_capital_retains_complete_sources_and_retries_incomplete_source(tmp_path, monkeypatch):
    from app.services.recap_capital import CAPITAL_ID, read_day

    state = _install(tmp_path)
    registered = state.extension_registry.get_ext_collector("tsp.recap-seats").implementation
    impl = sys.modules[type(registered).__module__].capital
    config = ExtConfigStore(tmp_path).get(CAPITAL_ID)
    assert config and not config.pull.enabled
    calls = []

    def rank(day):
        calls.append("rank")
        return [{"symbol": STOCK, "date": day.isoformat(), "kind": "rank", "net": 2e6}]

    def incomplete(_):
        raise ValueError("partial pagination")

    def sh(_):
        return []

    monkeypatch.setattr(impl.sources, "market_ranks", rank)
    monkeypatch.setattr(impl.sources, "sz_blocks", incomplete)
    monkeypatch.setattr(impl.sources, "sh_blocks", sh)
    assert impl.sync_day(tmp_path, DAY3, config)["block_sz"] == "取数失败"
    assert {r["kind"] for r in read_day(tmp_path, DAY3)} == {"rank", "coverage_rank", "coverage_block_sh"}

    def sz(day):
        row = {"symbol": STOCK, "date": day.isoformat(), "kind": "block_sz", "amount": 8e6}
        return [row, row.copy()]

    monkeypatch.setattr(impl.sources, "sz_blocks", sz)
    assert impl.sync_day(tmp_path, DAY3, config) == {"block_sz": 2}
    assert not impl.sync_day(tmp_path, DAY3, config)
    assert calls == ["rank"]
    books = read_day(tmp_path, DAY3)
    assert sum(r["kind"] == "block_sz" for r in books) == 2
    assert next(r["net"] for r in books if r["kind"] == "rank") == 2e6
