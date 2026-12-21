# 复盘游资席位追踪

每日定时复盘在模型完成后读取本地席位数据，将同一节写入归档和原飞书卡片。选择范围是按复盘日回放的 TSP live 正持仓与当前「核心监控」自选组的并集。持仓股数、余额、交易记录、分组名和来源不进入席位正文、外部采集请求或模型提示。手动历史查询使用扩展数据中的公共榜单。自选组成员关系没有历史快照，历史回放应提供当日标的集合。

## 安装与查询

打包目录为 `packages/recap-seats`。以 `extension.yaml`、`backend/*.py` 为 ZIP 根目录内容，在「设置 → 导入与备份」预检、确认信任并安装，再重启 TSP。启动时建立「数据 → 扩展数据 → 游资席位追踪」采集配置。使用现有扩展数据调度，在交易日 15:28–21:30 内每 25 分钟检查，成功分区跳过重复下载。每次至多补一个最近十个交易日内的漏日。收盘复盘仍按现行设置和日线就绪条件运行。

- 保存路径为 `data/ext_data/recap_seats/timeseries/date=YYYY-MM-DD/part.parquet`，另有 `config.json`。
- 读取 `GET /api/ext-data/recap_seats/rows?date=YYYY-MM-DD&filter=symbol:002642.SZ`。可使用 `start_date`、`end_date` 按区间查询，或用 `filter=seat:席位原名`、`filter=alias:游资标签` 过滤。
- 插件的本地 CLI 默认只读分区。以下命令从插件目录运行，使用 TSP 后端虚拟环境，将 `PYTHONPATH` 指向 TSP 的 `backend` 路径并指定实际数据目录。
- 复盘与飞书用「昵称（席位简称）」并列出来源和披露原名。CLI 保留 `seat`、`alias` 及来源原字段，并输出 `seat_display`、`seat_nickname`、`seat_nickname_source`、`seat_nickname_url` 和 `seat_category`。同一席位的不同平台称呼可通过 `--seat` 查询。没有可靠昵称时显示地名简称。新标签在读取时生成，不改旧分区和旧归档，也不参与交易信号。

```sh
python -m backend.cli --data-dir /path/to/tsp/data --date 2026-12-11 --symbol 002642
python -m backend.cli --data-dir /path/to/tsp/data --seat 章盟主
python -m backend.cli --web daily --date 2026-12-11 --symbol 002642
python -m backend.cli --web flow --seat 章盟主
python -m backend.cli --web profile --seat 江苏路
```

`--web` 显式读取单个公开页面，查询条件在本地过滤。个人研究用。大波浪流水当前只配置已核对的章盟主地址。股叉叉画像保留页面统计区间、上榜次数及 1/3/5 日标的收盘表现，两个不同营业部原名分别返回。最新画像只供查询，不回填历史报告。

## 数据与时间口径

- [扶摇](https://fuyao.aicubes.cn/docs)提供全市场龙虎榜、机构合计与游资标签。扶摇没有交易所营业部原名或买卖双榜，所以没有匹配明细的标签只能显示其披露净额。
- [深交所交易公开信息](https://www.szse.cn/disclosure/deal/public/)及上交所[主板](https://www.sse.com.cn/disclosure/diclosure/public/dailydata/)和[科创板](https://www.sse.com.cn/disclosure/diclosure/public/dailydatatib/)提供竞价席位。沪市源表按侧披露，缺对侧金额时显示未知。具名席位仅在同一披露双侧各有一条时计算净额，机构匿名项分侧保留。单日和多日按原披露期间分别去重。北交所使用扶摇可得的公开汇总和标签。
- 当日有已保存分区仍可补采。扶摇与深交所底表、沪市主板和科创板各有完成状态，网页补充独立重试。一轮最多补一个历史不完整交易日，写入独立行号并保留已在分区的记录。交易所覆盖缺失时只显示待齐。
- [牛牛股日期页](https://niuniugu.cn/seo/seats/)的公开静态路径允许抓取，按日补头部席位流水，不叠加排行或其他分组汇总。日期或页面结构对不上时丢弃该补充，完整披露仍可保存。仅在简称与原席位及净额对得上时使用其标签。
- [大波浪](https://www.yyqyx.com/hot-money/zhangmengzhu)和[股叉叉](https://guchacha.com/seats)提供公开流水与画像查询。网页金额可能已四舍五入或聚合。扶摇标签按同股、同期间净额唯一对应时才附到原席位，保留对应来源。标签不是个人身份认定。
- 西安西大街的「开源量化（西安系）」来自[牛牛股 10046745](https://niuniugu.cn/seo/seats/dept/10046745)。成都天府大道保留扶摇「成都系」与[牛牛股 10026897](https://niuniugu.cn/seo/seats/dept/10026897)「成都帮」，其他成都营业部独立显示。沪深股通标为互联互通通道，已核实的散户通道单列平台归类。
- [恢恢量化](https://www.hhxg.top/youzi.html)说明其数据经 Tushare，约 20:30 更新，官方自动化权限需订阅。[准上市](https://www.zhunshangshi.com/hm/)声明次日上午 09:00 前完成整理，日表合并机构且不含榜期。[CodeClawBot](https://www.codeclawbot.com/disclaimer)限制未许可抓取原创内容。[KlineShare](https://data.klineshare.cn/docs/topics/#lhb)龙虎榜接口需授权。新浪与上述站点可作人工交叉核对。
- 隔日转卖以相邻交易日都披露同股、同席、单日榜为样本。以首日净买的可配对次数为分母。缺榜、跨期间和金额冲突不纳入。不同原因披露同席不同金额时，只给所见净额区间，不把不同披露相加。没有席位成交股数，无法算席位成本、余仓和持有周期。
- 未发布、取数失败、已取得榜单但个股未上榜分别显示。未齐时保留原复盘发送条件，显示最近本地披露日。补到的分区立即可查，随后复盘按所属日回看。采集不生成复盘、不修改旧归档，也不发送第二张卡片。历史回读不能证明自然日首次可见时刻。

## 资金与大宗观察

插件 1.1.0 沿用席位采集时段，将三个来源独立保存至 `data/ext_data/recap_capital/timeseries/date=YYYY-MM-DD/part.parquet`。TSP「数据 → 扩展数据 → 复盘资金与大宗」可按日、标的或记录类型查询。资金和大宗只有校验通过才写入成功标记，失败源在后续轮次补齐。交易日 17:15 后才尝试抓当日大宗，空响应待下轮确认。

- 市场样本取[牛牛股净流入前50、净流出前20](https://niuniugu.cn/seo/moneyflow)与本地 TSP 日成交额前50的并集。分档采集每轮至多 8 只，live 账本持仓票最优先（不在活跃榜也逐只拉个股页，牛牛股无数据时如实缺数），其后是当天公开龙虎榜，连续上榜优先，再从公开资金榜和成交额活跃股票轮转。账户和核心组只与已落盘公共数据在本地交叉。网页只提供最近三个交易日分档，已有较早分档保留，早期缺失日按窗口单列。`flow` 行 `row_id` 携带股票键（`flow:<symbol>`），历史分区的字面量 `flow` 行不回填不改写。
- 大单与超大单相加。1、3、5 日占比取区间净额合计除以该区间成交额合计。缺一个交易日即列缺失日期，只有市场榜净额时注明缺分档。网页四舍五入可带来小差异。资金方向无法确定席位和个人身份。
- 现有资金分区可通过扩展数据导入补充 `flow_history`。证券之星行情中心的超大单、大单以 100 元为展示步长，成交额用对应交易日本地日线。复盘主窗口缺日时，只用覆盖整个窗口的同源补录并标「证星补录」。补录仍可逐日查询，保留源快照日期和核验时间。行情中心中单、报道中的游资分组及龙虎榜席位各有独立口径。
- `industry_history` 用有日期的本地历史行业成员和相应日线计算同业中位涨跌，保存成员日期、样本数和来源。复盘显示「同期参考」，用于补充同日背景。
- 短线观察限资金榜两侧前五、绝对净占比至少 3%、最近三个交易日龙虎榜都有数据且该股未披露。前日方向相反或小于门槛才标本日新触发。展示涨跌、换手、有日期证据的行业同业中位涨跌和反证。连续至少两个交易日大单净流出且当日上涨标背离，缺日中断。
- 原龙虎榜同席用完整原名匹配，回看前五个交易日的单日净买披露。再次上榜标实际披露区间。缺榜时可观察股价和大单方向，同席交易仍未知。
- [深交所协议大宗](https://www.szse.cn/disclosure/deal/block/equity/index.html)和[上交所成交申报大宗](https://www.sse.com.cn/disclosure/diclosure/block/deal/dzjyxx/)各自按日校验完整分页。只保留沪深 A 股成交，机构专用的买卖金额单列，保留同一交易中两边均为机构的情况。协议成交和竞价资金流不能相加。盘后定价或非 A 股交易不在该表覆盖内。

```sh
python -m backend.cli --capital --date 2026-12-11 --symbol 300308
python -m backend.cli --capital --date 2026-12-11 --seat 机构专用
```
