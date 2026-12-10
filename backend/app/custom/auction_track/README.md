# 集合竞价轨迹

两个扩展表在交易日北京时间 09:15 至 09:25 每 30 秒拉取，按日分区，以 `symbol, time` 合并重采数据。全市场表 `ext_auction_track` 使用工作台配置的实时行情源，池表 `ext_auction_track_pool` 使用扶摇竞价接口 `stage=live`，每批最多 100 只，并记录轮询名单。

池表取上一交易日的双池成员，来源两份并集：`tsp-autosync/state.json` 的 `last_pool`/`last_pool_cand`（15:25 快照，9:27 门槛实际读的名单真源）与 `strategy_cache.json` 的 `broken_board_recovery`、`strict_board_recovery`（盘后重算，策略定义或数据在 15:25 后变更即与快照漂移，2026-12-10 曾致昨主池 17 只仅 7 只被轮询）。再并入 TSP 自选和 `collector_params.extra_symbols`；`collector_params.pool_state_json` 可覆盖双池快照路径（默认 `/root/workspace/work/record/gupiao/tsp-autosync/state.json`）。任一来源缺失、过期或批次缺数时，有效行仍写入，状态为 `partial`，缺源逐一报错。9:27 分析先查池表，缺票再查全市场表；两表均无轨迹时标记缺数据。

## 启用与验收

1. 服务加载扩展后，按需启用两表。启动时保留已有配置。配置目录为 `data/ext_data/<表名>/config.json`。
2. 每个交易日盘后用 TSP 登录会话提交 `POST /api/screener/run_all`，将 `as_of` 设为当日，`strategy_ids` 设为上述两个策略 ID。核对 `data/user_data/strategy_cache.json` 中两个结果的日期及 `rows`。单跑 `run_preset` 只更新已存在的同日缓存。外部 THS 同步状态缺少独立的候选池完成日期。
3. 在下个交易日核对 PullScheduler 状态及两表当日分区。同一标的应有多轮快照。用池表原生竞价价量交叉验证全市场表在 09:15 至 09:25 的匹配价、匹配量语义，并检查 `auction_unmatched`。
