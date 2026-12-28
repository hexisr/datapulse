# ADR 0002：端到端增量刷新（Landing → Bronze → Silver → Gold）

- 状态：已接受（M3c）
- 日期：2026-12-28
- 相关代码：`src/datapulse/{changes,ingest,transform,gold,runs,db,cli}.py`、`tests/test_incremental_end_to_end.py`
- 相关文档：[ARCHITECTURE.md](../ARCHITECTURE.md)、[METRICS.md](../METRICS.md)、[ROADMAP.md](../ROADMAP.md)

## 1. 背景与目标

M3b 只在 Landing → Bronze 实现增量摄取、水位线与日期范围回填；`transform_warehouse`
与 `build_gold` 每次仍删除并重建整个 Silver/Gold 目录。本 ADR 将增量推进到端到端：

1. `datapulse run --incremental`、以及 `ingest --incremental` 后的手动
   `transform` / `gold` 路径，在没有新增或回填 Landing 分区时跳过 Silver/Gold，
   不重写任何事实/指标 Parquet。
2. 有新分区时只重算受影响范围，结果与同输入全量重建一致。
3. `datapulse backfill` 触发目标落地日期区间及下游受影响业务日期窗口的刷新。
4. 默认 `datapulse run` 仍是全量重建模式（回滚/完整重建入口），既有
   `ops.pipeline_runs`、CLI 退出码与成功语义不变。
5. 质量门禁继续运行并通过；空增量与重复增量幂等，不重复计数。

## 2. 存储布局与兼容性

| 层 | 分区键 | 路径（相对 `data/warehouse/`） | DuckDB 视图 |
| --- | --- | --- | --- |
| Bronze events/orders | `landing_date` | `bronze/{events,orders}/dt=YYYY-MM-DD/part-00000.parquet` | `bronze.*` |
| Silver events/orders | `landing_date` | `silver/{events,orders}/YYYY-MM-DD/part-00000.parquet` | `silver.events` / `silver.orders` |
| Silver 隔离区 | `landing_date` | `silver/quarantine/{events,orders}/YYYY-MM-DD/part-00000.parquet` | `silver.quarantine_events` / `silver.quarantine_orders` |
| Silver users/products | 全量小表 | `silver/users.parquet`、`silver/products.parquet` | `silver.users` / `silver.products` |
| Gold daily/funnel/hourly | 业务 `date` | `gold/<model>/YYYY-MM-DD/part-00000.parquet` | `gold.*` |
| Gold retention_cohort | `cohort_date` | `gold/retention_cohort/YYYY-MM-DD/part-00000.parquet` | `gold.retention_cohort` |

- 所有消费方（`contracts/*.yaml`、quality、dashboard、CLI、已有测试）仍然只读
  `silver.*` / `gold.*` 视图，视图名和列不变；视图由 glob 覆盖当期分区，并保留一个
  空的 `_empty/part-00000.parquet` 哨兵文件，避免“所有日期被清空后 glob 无文件”
  导致视图无法创建。
- 旧版本仓库的单文件布局（如 `silver/events.parquet`、`gold/daily_metrics.parquet`）
  仍可由 `register_silver_views` / `register_gold_views` 只读兼容；一旦需要增量写入，
  transform/gold 会先回退一次全量重建，升级到分区布局。
- 同一份 Gold SQL 模型仍是唯一口径来源，不复制第二套“增量 SQL”。

## 3. 变更传播：`ops.pending_changes`

在 `warehouse.duckdb` 新增 `ops.pending_changes(stage, dataset, partition_value,
recorded_at)`，主键为 `(stage, dataset, partition_value)`，随目录重建保留：

- `ingest` 成功后写 `stage='transform'`：
  - 增量/回填：按 source 写实际新增或替换的 `landing_date`；
  - 全量：写 `('*', '*')`，表示下游必须全量重建。
- `transform` 成功消费后清空 transform 行，并写 `stage='gold'`：
  - 由旧/新 Silver 行的业务日期集合得到 `event_date`、`order_date`、`paid_date`
    受影响集合；
  - `daily_metrics` 记录三类日期并集，`funnel_daily` 记录 `event_date`，
    `hourly_metrics` 记录 `event_date ∪ paid_date`；
  - 只要有订单落地分区被重算，`retention_cohort` 记录 `'*'`（见 §5）。
- `gold` 成功消费后清空 gold 行。只有文件成功提交并刷新视图后才清理待处理记录；
  失败时记录保留，重跑可幂等修复。
- 另建 `ops.stage_modes` 记录最近一次成功 `ingest`/`transform`/`gold` 的模式。
  CLI 的 `transform` / `gold` 在未显式传参时沿用该模式：最近一次 ingest 是增量/
  回填则走增量（无待处理变更即 no-op），最近一次是全量 ingest 则沿用原来的全量
  重建；`--full` 可强制全量，`--incremental` 可显式增量。

## 4. Silver：按落地日期分区 + 依赖闭包

`transform_warehouse(..., incremental=True)` 读取 transform 待处理行：

1. **种子脏分区**：待处理的 events/orders `landing_date`；回填区间内的两个 source
   都算脏（即使其中一个文件内容未变）。
2. **维度变化反查历史**：先用 Bronze 维表重建 Silver 维度（小表全量），比较新旧
   `user_id` / `product_id` 键集合。若集合变化，则扫描 Bronze orders/events 中引用
   这些键的所有落地分区，加入脏集合（例如补回一个此前缺失的用户，会让历史“孤儿”
   订单/事件重新变为合法）。
3. **订单有效性传播到事件**：重算脏订单分区后，比较“旧 Silver 合法 `order_id` 集合”
   与“旧非脏分区 + 新脏分区”的合法集合；其对称差中的所有 `order_id`，反查 Bronze
   events 中引用它们的所有落地分区，加入事件脏集合。
4. **跨分区重复键闭包**：对脏落地分区的所有主键，找更晚落地分区中同主键的行，
   迭代加入脏集合。因为去重是全局 `ROW_NUMBER() PARTITION BY pk ORDER BY
   landing_date, source_file, line_no`，更早分区的胜者变化可能让更晚分区的重复/
   合法状态改变。
5. **只物化脏分区**：对每个脏 `landing_date`，从 Bronze 取出“脏分区所有行 +
   与脏分区主键相同的其他分区行”，用与全量相同的契约评分和全局去重排序；只把
   `landing_date IN 脏集合` 的合法行写入 Silver、把无效/重复/解析失败行写入对应
   落地日期的隔离区文件。规则与全量逐行一致，因此隔离区按落地日期合并、不会重复。
6. **维度与提交**：脏分区文件先写临时目录，替换时逐个文件备份旧版本；任何失败都会
   回滚已替换文件并恢复视图。成功后再刷新视图、清理待处理记录、写入 Gold 待处理行。

**为什么等价于全量**：契约评分（含引用完整性）读取的是当前完整维度、当前完整有效
订单集合和当前 Bronze；去重排序包含目标主键在所有落地分区的全部候选；输出过滤条件
只限定写哪些落地分区，不改变任何一行的评分/排名结果。脏集合是依赖闭包的超集，
宁可多重写一个分区，也保证可能变化的行都被重新计算。

**迟到窗口**：迟到 1–3 天不是硬编码窗口。回填/新增 Landing 分区 D 时，D 中的迟到
事件仍按真实 `event_time` 派生 `event_date`，旧/新 Silver 行的全部 `event_date`
（可能早于 D 1–3 天或更多）都会进入 Gold 受影响集合；代码按实际日期集合传播。

## 5. Gold：按业务日期/队列刷新

- `daily_metrics`、`funnel_daily`、`hourly_metrics`：读取 gold 待处理的业务日期集合，
  用日期谓词包裹 Gold SQL 中 `FROM silver.events` / `FROM silver.orders` 的读取
  （例如 `daily_metrics` 的订单谓词为 `paid_date IN dates OR order_date IN dates`），
  仍然执行 `sql/gold/*.sql` 的同一套逻辑；只把结果中受影响日期的分区写入新文件。
  某日期不再有结果时删除该日期旧分区。日期之间在模型中相互独立（按日期分组），
  因此局部结果与全量重建的同日期结果逐行相同。
- `retention_cohort`：首购队列是用户跨多日的 `MIN(paid_date)`，可观测 D0–D7 依赖
  全局最大 `paid_date`，无法只按某个落地日局部推导。因此只要订单 Silver 分区被
  重算，就执行完整 retention SQL，再按 `cohort_date` 与已有分区**逐行比较**，只重写
  真正变化的队列（并删除已不存在的队列文件）。这是“全局计算、按队列增量写回”，
  不是聚合层面的完全增量；在文档与面试口径中必须如实说明。
- Gold 视图在所有受影响分区提交后通过 `register_gold_views` 重建；未受影响分区的
  文件 mtime 保持不变（保留/新建哨兵除外）。

## 6. 无新数据、重复执行与回填

- 无新增/回填 Landing 分区：`ingest` 为 no-op，不写 `pending_changes`；`transform`
  因无待处理行直接返回 `mode='incremental', noop=True`，不重写 Silver；`gold`
  同理 no-op。运行元数据仍是 `status='success'`，摘要中记录 `mode` 与 `noop`，
  `ops.pipeline_runs` 结构与退出码语义不变；质量阶段仍执行并记录报告。
- 空增量/重复增量：水位线阻止重复摄取；回填同一范围会按日期替换 Bronze 与 Silver
  分区，重复写入不累积重复行或重复 parse error；全局去重保证跨分区重复投递只保留
  最早落地记录。
- 回填只影响目标窗口：Bronze 仅替换 `[start_date, end_date]`；Silver 脏落地分区
  由这批 source 分区及依赖闭包决定；Gold 业务日期由旧/新行的实际业务日期决定。
  目标范围之外的 Silver 分区和 Gold 业务日期分区不重写。维度小表与非 no-op 的
  Bronze 增量/回填一样会刷新（既有行为），Gold 不读取维度表。
- 默认全量：`datapulse run`（不带 `--incremental`、不是 backfill）仍传
  `incremental=False`，`transform_warehouse` / `build_gold` 的默认参数也仍是全量；
  这条路径保持原有产物和回滚能力。

## 7. 质量门禁与测试

- `contracts/*.yaml` 引用的 `silver.*` / `gold.*` 关系名和列保持不变；quality 在
  transform/gold 之后对视图独立复核，质量失败仍使 `datapulse run/backfill` 退出码 1，
  并阻断后续阶段。
- 新增 `tests/test_incremental_end_to_end.py` 覆盖：
  1. 无新分区时 Silver/Gold 文件 mtime 不变、候选阶段 noop、CLI/`ops.pipeline_runs`
     元数据与质量状态正确，以及手动 `transform`/`gold` 在增量 ingest 后的默认 no-op；
  2. events 与 orders 异步到达（先 events 后 orders）后重算事件引用、最终 Silver
     events/orders、隔离区与 4 张 Gold 表与全量重建逐行一致（忽略 `ingested_at`）；
  3. 回填只重写目标落地/业务日期窗口、GMV 增量正确、重复回填幂等；
  4. 维度新增用户后历史孤儿订单/事件重新校验，与同输入全量重建一致；
  5. 跨 Landing 分区重复投递在回填后保留最早记录、隔离区计数与全量一致、不重复计数。
- 全量 `pytest` 与 `ruff check .` 必须通过；原有 56 个测试不改动并保持通过。

## 8. 边界与未解决风险

1. **不是 CDC/upsert 合并**：同一主键仍由最早 `(landing_date, source_file, line_no)`
   胜出，后续记录即使内容不同也作为重复进入隔离区；要支持冲突更新需引入更新时间
   与 CDC 语义，不在本 ADR 范围。
2. **依赖闭包是保守超集**：若一个主键在大量落地分区重复，或维度键/订单引用大量
   变化，可能重写比最小集合更多的分区；正确性优先于最小写放大。
3. **retention_cohort 只做到增量写回**：每次订单变化仍全量计算 retention SQL 再按
   队列对比，规模很大时需要改为按受影响用户/队列的增量聚合（需额外维护每个用户的
   首购日与支付日支撑表）。
4. **维度小表全量刷新**：非 no-op 的 ingest 仍重写 `users.parquet`/`products.parquet`；
   transform 也比较键集合，但若维度键集合未变，仅属性变化不会触发事实重算（当前
   契约只引用维度键）。若未来契约引用属性，需要扩展依赖跟踪。
5. **文件级提交非跨文件事务**：Silver/Gold 都先写 staging、替换前备份旧文件、失败
   回滚；进程崩溃在备份/替换之间仍可能留下待处理记录与文件不一致，依赖重跑同一
   增量范围做幂等修复。全量重建仍是彻底清理陈旧分区的兜底路径。
6. **删除 Landing 分区**：增量/回填不会删除未处理的 Bronze 分区；全量 ingest 才会
   整体替换 Bronze。若手工删除 Landing 分区，需要显式全量重建或另行实现分区删除
   传播。
7. **质量契约与 SQL 变化**：增量 Gold 通过对 `FROM silver.events/orders` 注入日期
   谓词实现，若未来改写模型 SQL 的基础引用形式，注入会抛错提示更新映射；这比静默
   算错可接受，但仍需在修改 Gold SQL 时同步检查 `_incremental_sql` 与
   `tests/test_incremental_end_to_end.py`。
8. **失败重试、调度器与告警**：本 ADR 不包含自动重试策略、Prefect/Dagster 集成或
   告警；这些仍在 M3 后续待办。本地 DuckDB 单机假设不变，千万级/流式扩展仍属 M4。
