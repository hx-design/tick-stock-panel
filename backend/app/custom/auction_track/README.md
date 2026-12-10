# 集合竞价轨迹

fuyao 两表在交易日北京时间 09:15 至 09:25 每 30 秒拉取，按日分区，以 `symbol, time` 合并重采数据。全市场表 `ext_auction_track` 使用工作台配置的实时行情源，池表 `ext_auction_track_pool` 使用扶摇竞价接口 `stage=live`，每批最多 100 只，并记录轮询名单。

池表取上一交易日的双池成员，来源两份并集：`tsp-autosync/state.json` 的 `last_pool`/`last_pool_cand`（15:25 快照，9:27 门槛实际读的名单真源）与 `strategy_cache.json` 的 `broken_board_recovery`、`strict_board_recovery`（盘后重算，策略定义或数据在 15:25 后变更即与快照漂移，2026-12-10 曾致昨主池 17 只仅 7 只被轮询）。再并入 TSP 自选和 `collector_params.extra_symbols`；`collector_params.pool_state_json` 可覆盖双池快照路径（默认 `/root/workspace/work/record/gupiao/tsp-autosync/state.json`）。任一来源缺失、过期或批次缺数时，有效行仍写入，状态为 `partial`，缺源逐一报错。9:27 分析先查池表，缺票再查全市场表；两表均无轨迹时标记缺数据。

## 竞价过程全量表 `ext_auction_process`（eltdx 0x056A）

fuyao 末笔是 09:24:5x 指示价，39.8% 的票与实际开盘偏差 >0.5%（审计 2026-12-10），形态判读不可靠。本表为权威过程源（owner 2026-12-10 批准投产，eltdx Research-Only 许可灰度已知悉）：

- **调度**：交易日 09:26 一次性（`schedule_time`，非轮询），补拉窗口至 09:30；重启安全（当日已拉不重复），过窗跳过当日。失败当日可经 `POST /api/ext-data/ext_auction_process/pull/run` 手动补拉（重拉幂等）。
- **数据源**：数据源标准路由（设置 → 数据源 → 竞价过程，preferences `auction_process_data_provider`，当前 `eltdx_rpc` 插件 → 本机 eltdx-gateway `127.0.0.1:8001`，与 `/api/auction/process` 同一条路由；原 `collector_params.gateway_url` 参数已随直连切换移除，生产配置无需清理——`collector_params` 为空）。过程点窗口与撮合行口径由 provider 侧负责；无可用源 fail-closed（对齐 API 503 语义）。
- **名单**：与池表同源（`resolve_pool_symbols`：双池快照∪策略缓存∪自选∪附加）。
- **行粒度**：过程逐笔一行（`kind=process`，`time` 为秒级 `HH:MM:SS`，仅 [09:15:00, 09:25:00) 窗口，撮合时刻后的虚撮合点与尾盘段丢弃）；正式撮合一票一行（`kind=match`，`time=09:25:00`）。字段：`price`（元，`price_milli/1000`）、`matched_volume`（手）、`unmatched_volume`（手）、`unmatched_dir`（-1 卖盘过剩 / +1 买盘过剩 / 0 平衡）、`order_count`（match 行撮合订单数）。
- **时限**：4 线程并发，9:26:25 截止（给 9:27 名单留余量）；超时名单降级进 `partial_errors` 注明，单票失败不拖垮整批，全部失败 fail-closed。
- **对照**：fuyao 两表保留照常采集，用于交叉验证与降级。

## 启用与验收

1. 服务加载扩展后，按需启用各表。启动时保留已有配置。配置目录为 `data/ext_data/<表名>/config.json`。
2. 每个交易日盘后用 TSP 登录会话提交 `POST /api/screener/run_all`，将 `as_of` 设为当日，`strategy_ids` 设为上述两个策略 ID。核对 `data/user_data/strategy_cache.json` 中两个结果的日期及 `rows`。单跑 `run_preset` 只更新已存在的同日缓存。外部 THS 同步状态缺少独立的候选池完成日期。
3. 在下个交易日核对 PullScheduler 状态及各表当日分区。fuyao 两表同一标的应有多轮快照；过程表每票应有数十条 `process` 行 + 1 条 `match` 行，末过程点与 `match` 行价差即「末 6 秒真实订单流」偏差。用池表原生竞价价量交叉验证全市场表在 09:15 至 09:25 的匹配价、匹配量语义，并检查 `auction_unmatched`（fuyao 正=买盘过剩）与 `unmatched_dir`（eltdx +1=买盘过剩）方向一致性。
