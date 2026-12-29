# 每日市场情绪仪表盘（sentiment dashboard）

本文说明每日市场情绪快照的**固定口径**、指标定义、退潮共振闸门规则与运行方式。它面向「每日预案头部」的场景：一行温度计 + 近若干交易日明细表，供盘中展示与预案参考。输出为建议性（advisory）标签，**不接入任何选股、审批或放行逻辑**。

代码入口：`backend/app/services/sentiment_dashboard.py`（纯计算 + 渲染），脚本 `backend/scripts/build_sentiment_dashboard.py`（手动运行，无调度）。

## 功能边界

- 回答"今天整市场投机情绪什么温度、是否处于退潮共振"，与[市场环境](./market-phase.md)的 5 档 `state` / 6 阶段 `phase` 并存，互不替代。
- 只读本地已存储数据（`kline_daily_enriched` 分区、`instruments` 维表），不拉外部数据、不新增付费依赖。
- 不做实时：每日盘后运行一次，输出当日快照与近 20 交易日序列。
- 闸门档位（防守/轻仓/出击）全部用**相对自身近 20 交易日**的基线，不用固定阈值，避免牛熊市基准漂移。

## 固定口径（单一事实源）

口径定义在 `sentiment_dashboard.CALIBRATION`，并原样写入每个 JSON 的 `calibration` 字段。**一旦固定不可漂移**；如需变更必须全量重算历史并更新本文。

| 项 | 口径 |
| --- | --- |
| 样本空间 | 沪深两市全部股票；**剔除 ST/\*ST（含 S\*ST，按维表名称快照）与北交所（.BJ）**；ETF/指数不计入 |
| 涨停 | 收盘封住：`raw_close >= limit_up_price`（引擎判定价，含**一字板**） |
| 跌停 | 收盘封住：`raw_close <= limit_down_price` |
| 炸板 | 盘中触板收盘未封：`raw_high >= limit_up_price` 且 `raw_close < limit_up_price` |
| 炸板率/封板率 | 炸板/(涨停+炸板)、涨停/(涨停+炸板) |
| 连板口径 | 引擎递推列 `consecutive_limit_ups`；最高连板、连板家数（≥2 板）、首板（=1 板）由它派生 |
| 新股 | 上市初期无涨跌幅限制日判定价为 null，**不产生涨停/跌停/炸板**（天然剔除）；涨跌家数、MA20 宽度照常计入 |
| 1进2晋级率 | 昨日首板（consec=1）今日 2 板的家数 / 昨日首板家数；样本池 <5 家记 null（不伪装成 0） |
| 昨涨停溢价 | 昨日涨停股（昨 consec≥1，含一字板）今日开盘/收盘相对**昨收除权参考价**的涨幅；取中位数（偶数样本取中间两数均值），不含今日停牌股 |
| 大面 | 昨日涨停股今日收盘溢价 ≤ −5% |
| 核按钮 | 昨日涨停股今日收盘封住跌停（与大面允许重叠，二者为独立定义） |
| 市场宽度 | 收盘 ≥ MA20 家数 / MA20 有效家数（停牌过滤后） |
| 停牌行 | 剔除 `volume<=0` 且涨跌幅为 0/空的行（与看板总览一致） |
| 滚动基线 | 近 20 个交易日（含当日） |

判定不依赖用户可编辑的自定义信号（`signal_limit_up` 等），而是直接用引擎判定价列（`limit_up_price`/`limit_down_price`，由 `compute_limit_signals` 产出），保证口径不随用户配置漂移。除权参考价复刻引擎 `_prev_raw_close` 逻辑：相邻两日复权比例变化时用 `前复权昨收 ÷ 当日复权比例` 还原为交易所除权参考价，否则用原始昨收。该公式在 enriched「历史分区共用复权基准 + 除权日新分区新基准」的存储方案下已用真实除权样本验证（000596.SZ 2026-12-28：104.55×0.990435=103.55）。

已知偏差（与既有模块相同的限制）：ST 判定用当前维表快照，无历史版本，历史回算时以今日快照为准。

## 退潮共振闸门（advisory）

对当日读数与近 20 日基线（含当日）比较：

- **防守**：(昨涨停今收溢价中位数 < 0 **且** 炸板率 > 20 日均值) **或** (大面或核按钮家数 ≥ 近 20 日 80 分位且 > 0)
- **轻仓**：未触发防守，且 (前两个条件恰满足其一，**或** 1进2晋级率 < 20 日均值)
- **出击**：其余

基线样本不足 20 日时相应条件记 False，并在 `reasons` 中注明；不因数据缺失伪装成任何档位。输出包含档位、各分项布尔、基线值与触发原因，全部写入 JSON `gate` 字段。

## 输出

- `<data_dir>/sentiment/YYYY-MM-DD.json`：`date` / `generated_at` / `calibration` / `metrics`（当日全量指标）/ `gate` / `history`（近 20 交易日序列，支撑滚动基线）。
- `<data_dir>/sentiment/YYYY-MM-DD.md`：预案头部渲染块——一行温度计 + 近 10 交易日明细表。

## 运行方式

```bash
cd backend
uv run python -m scripts.build_sentiment_dashboard                    # 最新交易日
uv run python -m scripts.build_sentiment_dashboard --date 2026-12-28  # 指定日期
DATA_DIR=/path/to/data uv run python -m scripts.build_sentiment_dashboard --stdout
```

只读 enriched/instruments，只写 `sentiment/` 目录；重复运行按日期覆盖同名文件。无任何调度或自动化，由使用者手动或自行集成。

## 盘中 live 快照（item 781）

日档定版之外，交易时段内由**独立守护进程**维护当日实时情绪读数，播报 engine 与各 Agent 即读即得，绝不取用时现算。

**文件契约（优先）**：`<data_dir>/sentiment/live.json`，字段：`schema`（`tsp.sentiment.live/1`）、`as_of`（快照时戳，北京时间）、`trade_date`、`session`（morning/afternoon/standby/weekend）、`is_closed`（15:00 后首笔成功快照置 true 并保留末态，当日不再拉取）、`calibration`（盘中口径，含与日档的差异声明）、`metrics`（实时涨停/跌停/炸板池/炸板率/封板率/最高板/连板/首板/实时1进2/昨涨停开溢价与当前溢价中位/大面/核按钮/涨跌家数/全市场中位涨跌/>MA20 宽度）、`gate_preview`（日档闸门口径的盘中预览，advisory）、`baselines`（近 20 日滚动基线，会话启动时从日档 JSON 读一次，盘中只读）。读取端可 `from app.services.sentiment_live import read_live_snapshot` 直调，缺失/损坏返回 None。

**选型**：不挂接 TSP 服务进程（需重启且行情回调线程禁止重计算），而是独立进程直接消费本机已配置的自定义行情源，对 TSP 运行路径与四窗链路零改动。行情源默认 `--source fuyao`（扶摇内置插件全市场快照，字段契约与实时帧一致，股票名由维表关联补齐）；eltdx.yaml → 127.0.0.1:3021 tick adapter 亦可作候选，但其 `/realtime` 上游 akshare 断供时不可用（`/minute` 的 TDX 通道不受影响）。涨跌停判定价/连板递推复用引擎盘中路径 `_compute_limit_signals_today`，与日档同源。

**节奏与待机**：工作日 09:25–11:30:30 / 12:59–15:05（北京时间）按 `--interval`（默认 45s，下限 10s）拉取；其余时间安静待机（仅时钟检查，不拉数据）。拉取失败保留上一份 live.json 并记日志，进程不退出。日志默认在 `<data_dir>/sentiment/live-daemon.log`。

```bash
# 常驻 (推荐): systemd 瞬态 unit — 归属 PID1 而非启动会话, 会话结束进程不被清理;
# 且不继承启动 shell 的环境变量 (本机 shell 的 SOCKS/HTTP 代理变量会劫持 httpx,
# 导致 YAML 源加载失败与行情请求超时)。unit 已存在时会拒绝重复创建, 天然防重复拉起。
systemd-run --unit=tsp-sentiment-live --property=Restart=on-failure \
  --working-directory=/root/workspace/work/record/gupiao/tick-stock-panel/backend \
  /root/workspace/work/record/gupiao/tick-stock-panel/backend/.venv/bin/python \
  -m scripts.run_sentiment_live \
  --data-dir /root/workspace/work/record/gupiao/tick-stock-panel/data --source fuyao

cd backend
.venv/bin/python -m scripts.run_sentiment_live --once --source fuyao   # 单次快照(调试)
systemctl status tsp-sentiment-live                                    # 查看状态
systemctl stop tsp-sentiment-live                                      # 停止
```

**已知偏差（相对日档定版）**：溢价参考价优先用快照 `prev_close`（交易所参考价），缺失回退昨日原始收盘（除权日个别标的可能偏差）；>MA20 用原始价 MA20（日档为前复权口径，仅近 20 日内除权标的可能有差异）；盘中 1进2 随封板状态变化，以日档定版为准。

**回放验证**（`scripts/replay_sentiment_live --date YYYY-MM-DD`，用 `kline_minute` 全市场分钟 K 重建历史时点快照）：2026-12-25 收盘末态与日档定版 12 项核心指标中 9 项逐位一致（涨停 24、最高 4 板、连板 7、首板 17、1进2=7.27%、开/收溢价中位数、大面 22、核按钮 5 全部相同）；差异 3 项均为回放保真度问题而非计算缺陷——分钟线不含 09:25 集合竞价极值（当日 2092 只股票日内高点高于分钟线最高价，炸板 17 vs 21）、1 只股票收盘价分钟线与日 K 不一致（跌停 68 vs 69）、原始价 vs 复权 MA20（宽度 23.56% vs 23.21%）。生产 live 快照的 `high` 来自与日 K 同源的 TDX 全推行情（含竞价极值），预期无此缺口。2026-12-28 分钟数据仅到 11:30（午后采集缺失），仅作盘中演化定性参考，不用于收盘对比。


## 与既有模块的关系（盘点结论）

| 模块 | 计算 | 复用方式 |
| --- | --- | --- |
| `indicators/pipeline.compute_limit_signals` | 涨跌停判定价（ST 5%、新股无涨跌幅窗口、北交所 30% 内建） | 直接调用（引擎权威） |
| `services/market_overview_builder` | 单日实时总览（涨停/炸板/封板率/梯队/MA20 宽度） | 口径参照，不复用（面向实时单日，含 ST/北交所） |
| `services/regime_builder` | 多日环境时序（口径随 preferences 剔 ST 开关漂移） | 聚合模式参照，不读其产物 |
| `services/market_phase` | 梯队指标与情绪周期阶段 | 概念参照，阈值不共用 |
| `services/emotion_score` | 6 维可配置情绪分 | 不复用（本模块要原始读数，不要合成分） |

本模块补齐的缺口：1进2晋级率（首板口径）、昨涨停今开/收溢价中位数、大面、核按钮、退潮共振闸门、JSON/Markdown 产出。
