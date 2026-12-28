# DataPulse 指标口径（Gold 层）

本文档定义 4 张 Gold 指标表的业务含义、粒度、公式与边界。Gold 只读取 Silver 的合法数据；所有日期均按 `Asia/Shanghai` 自然日解释。

## 1. 时间字段与归属

| 字段 | 来源 | 含义 |
| --- | --- | --- |
| `event_date` | `CAST(event_time AT TIME ZONE 'Asia/Shanghai' AS DATE)` | 行为发生自然日；流量与漏斗按此归属 |
| `landing_date` | Landing 文件分区 `dt=` | 数据落地日；迟到会话的 `event_date` 会早于它 |
| `order_date` | `created_at` 的本地自然日 | 下单日；创建订单数/取消订单数按此归属 |
| `paid_date` | `paid_at` 的本地自然日 | 支付日；所有收入类指标按此归属 |

迟到处理：生成器按**会话整体**注入迟到——只移动非转化会话的全部事件，且同一会话的事件一起前移 1–3 天，因此一个会话不会跨多个 `event_date`；转化会话不移动，`order_paid` 事件时间与订单 `paid_at` 保持一致。下游仍保留迟到事件并打 `is_late` 标记。

## 2. gold.daily_metrics（日期粒度，1 行/天）

来源：`silver.events`、`silver.orders` 按日期全外连接；日期集合为事件日、支付日、下单日的并集，无业务发生的日期若出现在任一来源中则保留并补 0（迟到会话会带来只有流量、没有订单的早期日期）。

| 字段 | 口径 |
| --- | --- |
| `gmv_cents` | 当日 `paid_date` 对应、`status = 'paid'` 的订单 `order_amount_cents` 之和（单位：分；已扣除折扣） |
| `paid_orders` | 当日支付订单数 |
| `paying_users` | 当日支付用户去重数（仅当日粒度，不能跨日相加当期间活跃买家） |
| `units_sold` | 当日支付订单的 `quantity` 之和 |
| `aov_cents` | `ROUND(gmv_cents / paid_orders)`；无支付订单时为 0 |
| `created_orders` | 当日 `order_date` 创建的订单数（含 paid 与 cancelled） |
| `cancelled_orders` | 当日创建、`status = 'cancelled'` 的订单数 |
| `cancel_rate` | `cancelled_orders / created_orders`，保留 6 位小数；分母为 0 时为 0 |
| `events` | 当日 `event_date` 的 Silver 事件数 |
| `sessions` | 当日有事件的去重会话数 |
| `active_users` | 当日有事件的去重用户数 |
| `session_conversion_rate` | 当日有 `order_paid` 的会话数 ÷ 当日会话数；保留 6 位小数 |

## 3. gold.funnel_daily（日期 × 漏斗阶段，5 行/天）

**口径**：会话级严格漏斗（strictly sequential）。先按 `(event_date, session_id)` 聚合出会话是否出现各事件类型，再按顺序累积：

1. `page_view`：会话有 `page_view`
2. `product_view`：满足第 1 阶段且有 `product_view`
3. `add_to_cart`：满足第 2 阶段且有 `add_to_cart`
4. `checkout_started`：满足第 3 阶段且有 `checkout_started`
5. `order_paid`：满足第 4 阶段且有 `order_paid`

字段：

| 字段 | 口径 |
| --- | --- |
| `date` | `event_date` |
| `stage_order` | 1–5，对应上述阶段顺序 |
| `stage` | 事件类型名（page_view 等） |
| `sessions` | 到达该阶段的会话数 |
| `conversion_from_previous` | 当前阶段会话数 ÷ 上一阶段会话数；第 1 阶段固定为 1.0；NULLIF 分母为 0 时记 0 |
| `conversion_from_first` | 当前阶段会话数 ÷ 第 1 阶段会话数；分母为 0 时记 0 |

看板的“会话支付转化率”KPI = 所选期间 `order_paid` 阶段会话数之和 ÷ `page_view` 阶段会话数之和；相邻环节转化比例由看板按所选期间聚合后的各阶段会话数重新计算。

**为什么用会话级**：同一个用户可以有多个会话，用用户数算转化会重复计数；用事件数算转化会忽略“必须先到上一阶段才能到下一阶段”。看板聚合直接对各日会话数求和——本数据集中会话不跨天，因此不会重复计数。

## 4. gold.retention_cohort（队列 × 距首购天数，D0–D7）

**首购队列**：仅基于 `status = 'paid'` 且 `paid_date` 非空的订单；对每个 `user_id` 取数据窗口内最早的 `paid_date` 作为 `cohort_date`。一个用户只属于一个队列。

| 字段 | 口径 |
| --- | --- |
| `cohort_date` | 用户首次支付日（数据窗口内） |
| `day_number` | 距首购日的天数，0–7 |
| `cohort_size` | 该队列用户数 |
| `retained_users` | 队列中在 `cohort_date + day_number` 当天再次发生支付（任意 paid 订单）的去重用户数 |
| `retention_rate` | `retained_users / cohort_size`，保留 6 位小数 |

- D0 恒等于 100%：队列中每个用户在首购日都有一笔支付。
- 只输出**可观测**的日期偏移：`cohort_date + day_number <= 数据窗口内最大 paid_date`。例如窗口最后一天的队列只有 D0，不会把尚未到来的 D1 记成 0。
- 这是“复购留存”，不是登录/活跃留存；数据为合成数据，购买留存较低属正常现象。
- 看板的日期筛选按**队列日期**过滤，不重新计算首购日；Dn 的观测窗口基于全量 Gold 数据窗口。

## 5. gold.hourly_metrics（日期 × 小时，24 小时制）

来源：Silver 事件按 `event_date` + 小时（`event_time` 的 `Asia/Shanghai` 小时）；Silver 支付订单按 `paid_date` + 小时（`paid_at` 的本地小时），按 `(date, hour)` 全外连接。没有活动的组合不生成行；看板在展示时会补全 0–23 的空白小时。

| 字段 | 口径 |
| --- | --- |
| `events` | 该日期该小时事件数 |
| `active_users` | 该日期该小时去重活跃用户数（按天小时去重，不能跨天相加当唯一用户） |
| `sessions` | 该日期该小时去重会话数 |
| `paid_orders` | 该日期该小时支付订单数 |
| `paying_users` | 该日期该小时支付用户去重数 |
| `gmv_cents` | 该日期该小时支付订单金额之和 |

看板“分时流量与成交”把所选期间按小时汇总：柱 = 小时 GMV 合计，线 = 小时事件数合计。

## 6. 不包含什么

- 仅已支付订单计入 GMV/销量/支付订单；`cancelled` 单不计收入，但计入创建订单与取消订单。
- 不建模退款、退货、运费、税费、优惠券核销、多币种；`order_amount_cents` 已扣除订单折扣。
- MVP 一个订单只包含一个商品，因此 AOV 也近似等于单件成交价。
- 不建模跨设备/跨账号身份合并，用户即 `user_id`。
- 不建模 CDC/upsert 订单状态变更合并：Silver 去重仍按 `(landing_date, source_file, line_no)` 最早落地胜出；跨午夜会话未单独切分。

## 7. 分区存储与增量刷新语义

端到端增量刷新设计详见 [ADR 0002](ADR/0002-incremental-silver-gold.md)，所有指标公式与 `sql/gold/*.sql` 模型均为唯一口径来源，增量模式不维护第二套指标 SQL：

- **分区路径与旧布局兼容**：
  - Silver 事实表与隔离区按 `landing_date` 分区存储（`silver/{events,orders}/YYYY-MM-DD/part-00000.parquet`、`silver/quarantine/{events,orders}/YYYY-MM-DD/part-00000.parquet`），维度小表（`users.parquet`、`products.parquet`）全量刷新。
  - Gold 日期集市按业务 `date` 分区存储（`gold/{daily_metrics,funnel_daily,hourly_metrics}/YYYY-MM-DD/part-00000.parquet`），`gold.retention_cohort` 按 `cohort_date` 分区存储（`gold/retention_cohort/YYYY-MM-DD/part-00000.parquet`）。各分区目录保留空 `_empty/part-00000.parquet` 哨兵文件避免空结果视图报错。
  - 旧版本单文件布局（如 `silver/events.parquet`、`gold/daily_metrics.parquet`）仍可只读兼容；首次增量写入遇到旧布局时，自动回退一次全量重建并升级到分区布局。
- **默认全量与 `ops.stage_modes` 模式跟随**：
  - 默认 `datapulse run`（以及 `datapulse transform --full`、`datapulse gold --full`）始终执行全量重建。
  - `datapulse run --incremental` 与 `datapulse backfill` 串联触发端到端增量刷新（`ingest → transform → gold`）。
  - 手动执行 `datapulse transform` / `datapulse gold` 支持 `--incremental` 与 `--full`（互斥）；不传参时通过 `ops.stage_modes` 沿用上游最近一次成功模式——`transform` 跟随最近一次成功 `ingest` 模式（`incremental`/`backfill` 走增量，`full` 走全量），`gold` 跟随最近一次成功 `transform` 模式（`incremental` 走增量，从而间接跟随最近 `ingest` 模式）。
  - 注意：`datapulse dagster` 的 `--incremental` 仅传递给 `ingest_op`，`transform_op` 与 `gold_op` 仍调用默认全量阶段函数。
- **受影响日期窗口与迟到传播**：
  - `ingest` 将新增/回填的落地日期写入 `ops.pending_changes`（全量写 `*`）；`transform` 消费后按落地日期分区刷新脏 Silver（处理维度/订单引用依赖与跨分区重复键闭包），再取旧/新 Silver 行的真实业务日期写入 `ops.pending_changes` 供 `gold` 消费：
    - `daily_metrics`：`event_date ∪ order_date ∪ paid_date`
    - `funnel_daily`：`event_date`
    - `hourly_metrics`：`event_date ∪ paid_date`
  - 迟到事件按真实 `event_date` 进入受影响集合；回填落地日期 D 时刷新由旧/新 Silver 行实际 `event_date` / `order_date` / `paid_date` 决定的业务日期窗口（生成器当前对非转化会话注入 1–3 天迟到，因此常覆盖 D 之前 1–3 天，但窗口不硬编码）。
  - 上述 3 张日期集市在增量模式下向 `sql/gold/*.sql` 的 `FROM silver.events` / `FROM silver.orders` 注入日期谓词并只重写受影响日期分区；若某日期不再有行则删除旧分区文件。
- **`retention_cohort` 的特殊语义**：
  - 因首购日（全量 `MIN(paid_date)`）与可观测 D0–D7 上界（全局 `MAX(paid_date)`）具有全局依赖，只要订单 Silver 分区有变化（`pending_changes` 写入 `'*'`），就完整执行 `retention_cohort.sql`，再按 `cohort_date` 与已有分区逐行比较，只重写发生变化的队列分区并删除不再存在的队列文件。这是“全局计算、按队列增量写回”，不是聚合层完全增量。
- **no-op、回填与幂等性**：
  - 无新增/回填 Landing 分区时，`transform` 与 `gold` 直接返回 `mode='incremental', noop=True`，不重写任何 Silver/Gold 文件；质量门禁仍执行并生成报告。
  - 空增量、重复增量与重复回填均幂等，不重复计数，且 4 张 Gold 表的最终内容与同输入全量重建逐行一致。

## 8. 质量与对账

Gold 层有 4 份质量契约（共 48 个检查）：日期/阶段非空、日期×阶段/日期×小时/队列×偏移唯一、比率在 0–1、金额与数量非负、漏斗阶段顺序覆盖、D0 留存等于队列人数、留存人数不超过队列人数、支付订单与 GMV 同步出现等。加上 4 张 Silver 表共 **107 个检查**。

在 7 天合成参考运行（`seed=42`, `--end-date 2026-12-28`）下，Gold 4 张表参考行数为 `daily_metrics=10`、`funnel_daily=50`、`retention_cohort=28`、`hourly_metrics=190`，汇总 GMV 为 **¥389,477.62**、支付订单 **676** 笔。

测试额外验证：

- `gold.daily_metrics` 每日 GMV/支付订单/付费用户/销量与 Silver 支付订单按 `paid_date` 聚合完全一致；每日 AOV 公式一致；创建/取消订单合计与 Silver 一致。
- 漏斗各阶段汇总等于测试中独立 SQL 重算的会话级严格漏斗；`order_paid` 阶段会话数等于支付订单数；`page_view` 阶段会话数等于去重会话数；每天恰好 5 个阶段且阶段顺序固定；相邻转化率符合公式。
- 首购队列人数与独立重算一致；所有队列人数之和等于去重支付用户数；D0 = 100%；逐行 retained_users/retention_rate 与独立重算一致；不输出不可观测偏移。
- 分时事件数/支付订单/GMV 合计与 Silver 全量一致；无重复 `(date, hour)`；小时在 0–23；`paid_orders > 0` 当且仅当 `gmv_cents > 0`。
- 对 Silver 数据篡改后质量门禁必须变为 FAIL（门禁失效测试）。
- 增量端到端测试额外验证：events/orders 异步到达后事件重新校验、最终 Silver/Gold（4 张表）与同输入全量重建逐行一致、回填只改目标窗口且重复执行幂等。
