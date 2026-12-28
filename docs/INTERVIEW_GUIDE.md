# DataPulse 面试指南（校招 / 实习）

> 本文档面向数据工程 / 数据开发岗位的实习与校招面试准备。所有技术细节、数据数字与代码路径均对照仓库当前实现整理，**禁止在面试中夸大未实现功能或虚构生产规模**。

---

## 1. 项目介绍口述稿

### 1.1 30 秒版本（自我介绍顺带带出 / 电梯演讲）

> “我最近做了一个叫 **DataPulse** 的端到端电商数据管道与指标平台，是一个本地优先、全合成数据的开源作品集项目。整个链路采用 **Landing → Bronze → Silver → Gold** 分层架构，底层基于 **Python + DuckDB + Parquet**，围绕数据工程最核心的‘**脏数据隔离与对账、迟到数据归属、声明式质量门禁、运行元数据与增量水位线**’来设计。
>
> 在 7 天合成参考数据（`seed=42`，约 3.94 万条事件和 772 笔订单）上，流水线能把非法 JSON、重复行和业务校验失败行全部隔离进 Quarantine 并精确对账，保留并标记 389 条迟到事件归入正确业务日；同一套 YAML 数据契约同时驱动转换隔离和 8 张表 107 项质量门禁；同时通过 `ops.pipeline_runs`、`ops.ingest_watermarks` 和 `ops.pending_changes` 实现了运行追踪、Landing 到 Gold 的端到端增量与日期回填，配合 61 个 `pytest` 测试和 Streamlit 看板完成闭环。目前它故意定位在单机可复现，后续会在下一阶段做千万级压测和 Spark / 流式扩展。”

### 1.2 2 分钟版本（面试官让“详细介绍一下 DataPulse”）

> “DataPulse 是我为了系统训练数据工程核心能力做的一个端到端电商数仓与质量平台，全部使用固定种子的合成数据，不涉及真实隐私数据。做这个项目时我没有一开始堆砌集群组件，而是重点解决数据开发实际落地时的四个核心问题：**脏数据怎么隔离且不丢不错、迟到和乱序怎么归属业务日、指标口径如何跨层对账、管道怎么可观测可重跑**。
>
> **在架构上**，分为四层外加隔离区和运维表：
> 1. **Landing → Bronze**：原始层有维度 CSV、事件 JSONL 和订单 CSV，按落地日期 `dt=` 分区。`datapulse ingest` 逐行容错解析 JSON，把格式损坏的行送入 `parse_errors.parquet`，其余字段原样保存为字符串写进 ZSTD 压缩的 Parquet，避免单条坏数据打断整批任务。
> 2. **Bronze → Silver + Quarantine**：`datapulse transform` 用 `TRY_CAST` 做类型转换，并用一套 YAML 契约（[contracts/](../contracts/README.md)）把行级规则编译成 SQL 布尔表达式打标。不合格行进入隔离区 `silver.quarantine_*` 并带上逗号分隔的失败原因 `reasons`；合格行按主键做确定性去重（保留 `(landing_date, source_file, line_no)` 最早的一条），被淘汰的重复行同样进隔离区。这样原始行数恒等于 Silver 行数加隔离区行数，7 天基准运行下 39,379 条原始事件精确拆分为 38,905 条 Silver 和 474 条隔离（388 重复 + 10 非法 JSON + 76 业务校验失败），772 笔订单拆分为 759 条 Silver（676 支付 + 83 取消）和 13 条隔离。
> 3. **Silver → Gold + 看板**：`datapulse gold` 执行 `sql/gold/` 下的 4 个独立 SQL 模型，产出 `daily_metrics`、`funnel_daily`、`retention_cohort` 和 `hourly_metrics`，口径严格区分 `event_date`、`order_date` 和 `paid_date`（全部显式换算到 `Asia/Shanghai`）。随后 `datapulse quality` 用同一份 YAML 契约对 4 张 Silver 和 4 张 Gold 表做 107 项检查，阻断级失败直接返回退出码 1。Streamlit 看板只读 Gold 表和质量报告 JSON，与上游解耦。
> 4. **编排、增量与可验证性**：我在 DuckDB 的 `ops` schema 中实现了 `ops.pipeline_runs` 记录每次串联运行的 `run_id`、阶段耗时与错误摘要，`ops.ingest_watermarks` 维护 Landing 到 Bronze 的按源水位线，`ops.pending_changes` 传递端到端增量待处理的落地分区与业务日期，支持 `datapulse run --incremental` 幂等空跑与 `datapulse backfill` 历史日期范围回填（水位线只进不退）。Silver 按落地日期分区、Gold 按业务日期/队列分区，无新分区时 transform/gold 为 no-op；有变化时只重算受影响窗口。整个项目配了 61 个 `pytest` 测试和 `ruff` 检查，以及已在 GitHub Actions 远端跑通的 CI 工作流。
>
> **关于目前的边界**：端到端增量已经落地，但不是 CDC/upsert：去重仍保留最早落地记录；`retention_cohort` 因首购队列和最大支付日的全局依赖，每次订单变化完整计算 SQL 后按队列逐行比较、只重写变化队列；维度小表仍全量刷新；失败重试和 Prefect/Dagster 调度还在后续计划中。默认 `datapulse run` 仍保留全量重建作为回滚入口。我做这些取舍是因为在几万行本地规模下先打磨好建模、口径对账、质量门禁和可证明等价的增量边界，比过早引入重型调度和分布式框架更有实质工程价值。”

---

## 2. 高频面试问题与参考答案（18 题）

### 一、架构分层与技术选型

#### Q1：为什么划分 Landing / Bronze / Silver / Gold 四层？为什么还要单独加 Quarantine（隔离区）？
**参考答案**：
- **分层职责分离**：
  - **Landing**（`data/raw/`）：保存原始 CSV/JSONL 和生成器 `_manifest.json`，作为不可变原始落盘区。
  - **Bronze**（`data/warehouse/bronze/`）：只做格式解析与落盘（字段全存为字符串、附加 `landing_date` / `source_file` / `line_no` / `ingested_at`），不掺杂业务校验，保证原始信息可追溯；非法 JSON/CSV 写入 `parse_errors.parquet`。
  - **Silver**（`data/warehouse/silver/`）：完成类型转换（`TRY_CAST`）、契约清洗、主键去重、时区自然日派生（`event_date`、`order_date`、`paid_date`）与迟到标记（`is_late`），是下游唯一可信明细层。
  - **Gold**（`data/warehouse/gold/`）：按统一业务口径聚合出 4 张面向分析与看板的指标集市表，UI 只读 Gold。
- **为什么设 Quarantine**：如果坏数据直接丢弃，下游无法排查问题源头，也无法证明“没有静默丢数据”；如果强行放行进 Silver，会污染 GMV 和漏斗。隔离区把“解析错误 + 业务校验失败 + 重复淘汰行”都带上 `reasons` 落盘，实现 `Landing 原始行 = Silver + Quarantine` 的精确对账。

#### Q2：为什么选 DuckDB + Parquet 而不是一开始就上 Hive / Spark / ClickHouse？后续数据量大了怎么演进？
**参考答案**：
- **当前选型理由**：
  1. **零运维本地可复现**：作品集的核心目标是任何人 clone 后不依赖 Docker/Hadoop 集群就能运行全流程与 61 个测试。DuckDB 作为嵌入式分析引擎直接查询 ZSTD 压缩的 Parquet，支持窗口函数、`AT TIME ZONE`、CTE 和事务性元数据表。
  2. **计算与存储解耦**：底层数据依然是标准分区 Parquet（`events/dt=YYYY-MM-DD/`），DuckDB 只通过 `CREATE OR REPLACE VIEW ... read_parquet(...)` 暴露视图。
  3. **规模匹配**：当前参考运行约 3.94 万条事件，DuckDB 在单机毫秒/秒级就能完成端到端构建与质量校验，引入 Spark 反而只有 JVM 启动开销。
- **扩展路径（已规划在 M4，尚未实施）**：当事件规模上升到千万/亿级或需要流式接入时，Landing/Bronze 可以迁移到对象存储（如 S3/MinIO）+ Kafka/Redpanda，计算引擎替换为 PySpark / Flink；由于 `sql/gold/` 的逻辑和 `contracts/*.yaml` 契约已经标准化，核心口径和校验规则可以平滑迁移，避免推倒重来。

---

### 二、脏数据、去重、迟到与全链路对账

#### Q3：Landing 层出现截断的非法 JSON 或字段类型错误怎么办？为什么 `ingest` 阶段不做类型转换？
**参考答案**：
- **容错解析策略**：在 [src/datapulse/ingest.py](../src/datapulse/ingest.py) 中，`_read_events_file` 逐行 `json.loads`，遇到 `json.JSONDecodeError` 或顶层不是 JSON 对象（`not isinstance(payload, dict)`）时，不抛异常中断整批，而是写入 `parse_errors.parquet`（保留 `raw_line`、行号、错误信息）；订单 CSV 字段数与表头不一致同理记入 `parse_errors`。
- **为什么类型转换后置到 Silver**：如果 `ingest` 阶段强转 `INT`/`TIMESTAMPTZ` 失败，要么整个文件崩溃，要么整行进 `parse_errors` 丢失其他合法字段。我们选择 `ingest` 全保留为字符串，在 `transform` 阶段（[src/datapulse/transform.py](../src/datapulse/transform.py)）用 `TRY_CAST(NULLIF(TRIM(col), '') AS ...)`。转换失败会变成 `NULL`，再由质量契约的 `not_null` 等规则打标并送入隔离区，这样能保留完整的业务列和具体失败原因，便于审计。

#### Q4：重复数据怎么处理？为什么按 `(landing_date, source_file, line_no)` 保留第一条？如果同一主键有更新怎么办？
**参考答案**：
- **确定性去重**：在 Silver 构造时，先过滤出契约校验合格的行，再用窗口函数：
  ```sql
  ROW_NUMBER() OVER (
      PARTITION BY pk
      ORDER BY landing_date, source_file, line_no
  ) AS _rn
  ```
  取 `_rn = 1` 进入 Silver，`_rn > 1` 以 `duplicate_event_id` / `duplicate_order_id` 原因写入隔离区。
- **为什么用这个排序键**：
  1. **最早落地优先**：模拟“同主键重复投递时最早到达的那条生效”。
  2. **结果确定性**：因为 `source_file` 和文件内 `line_no` 唯一确定位置，不会因为 Parquet 读取并行度或文件扫描顺序变化导致每次重跑选出不同的行，保证幂等。
- **已知边界（主动坦诚）**：当前去重只处理“同主键完全重复或保留首条”，如果现实业务中同一 `order_id` 后续到达了状态变更（如 `paid → refunded` 或字段修改），MVP 策略会把后到的记录当重复隔离。要支持更新（CDC/Upsert），需要引入 `updated_at` / 事件版本号并改用最新记录胜出的 `MERGE` 逻辑，这在 [docs/ARCHITECTURE.md](ARCHITECTURE.md) 中已列为后续扩展边界。

#### Q5：迟到数据（Late Arriving Data）是怎么定义和处理的？为什么显式指定时区和依赖 `tzdata`？
**参考答案**：
- **区分落地日与业务日**：原始文件按 `dt=YYYY-MM-DD` 落地分区（`landing_date`），但 Silver 层会把 `event_time` 转换到 `Asia/Shanghai` 自然日得出 `event_date`，并派生 `is_late = (event_date < landing_date)`。
- **不丢弃但严防未来时间**：迟到事件（在 7 天基准运行中有 389 条）依然保留进 Silver 并标记 `is_late=true`，在 Gold 层按 `event_date` 归属到真实发生日期（例如把 `2026-12-22 ~ 12-28` 落地的迟到会话归回 `12-19 ~ 12-21`）。同时，契约规则 `event_time_not_after_landing` 会拦截 `event_date > landing_date` 的“未来时间脏数据”。
- **时区显式化**：在 [src/datapulse/db.py](../src/datapulse/db.py) 建立 DuckDB 连接时强制执行 `SET TimeZone = 'Asia/Shanghai'`，SQL 中显式使用 `CAST(col AT TIME ZONE 'Asia/Shanghai' AS DATE)`。因为 Windows 本地默认没有完整的 IANA 时区库，所以在 `pyproject.toml` 中显式把 `tzdata>=2024.1` 列入核心依赖，防止不同操作系统或 UTC 容器下跨零点日期错位 8 小时。

#### Q6：你如何验证全链路没有静默丢失或重复计算？参考运行数据怎么对账？
**参考答案**：
- 在端到端测试（[tests/test_pipeline.py](../tests/test_pipeline.py)）中利用生成器产出的 `_manifest.json` 做精确数学对账，恒等式包括：
  1. `Landing 原始行 = Bronze 可解析行 + parse_errors`
  2. `Landing 原始行 = Silver 合法行 + Quarantine 隔离行`
  3. `Quarantine = 业务校验失败 + 重复移除 + 解析失败`
- **7 天参考运行（`seed=42`, `--end-date 2026-12-28`）对账结果**：
  - `events`：原始 **39,379** 行 → Bronze **39,369** 条 JSON + **10** 条 parse error → Silver **38,905** 条（含 **389** 条迟到标记）+ Quarantine **474** 条（**388** 重复 + **10** 非法 JSON + **76** 业务校验失败）。`38,905 + 474 = 39,379`，完全平账。
  - `orders`：原始 **772** 行 → Bronze **772** 行 → Silver **759** 条（**676** `paid` + **83** `cancelled`）+ Quarantine **13** 条（**7** 重复 + **6** 业务校验失败）。`759 + 13 = 772`，完全平账。

---

### 三、YAML 契约质量引擎

#### Q7：基于 YAML 的数据质量契约引擎是如何实现的？它怎样同时驱动转换隔离和质量门禁？
**参考答案**：
- **设计动机**：很多项目中“清洗脚本里的 if/else”和“质量检查脚本里的 SQL”是分开写的，规则改了一处忘了改另一处就会漂移。DataPulse 让 `contracts/*.yaml` 成为唯一真实来源（Single Source of Truth）。
- **核心模块**（[src/datapulse/quality/](../src/datapulse/quality/engine.py)）：
  - `models.py` + `loader.py`：用 Pydantic v2 严格校验 YAML 结构（`ConfigDict(extra="forbid")`、正则校验标识符和表名，防止非法字段）。
  - `sql.py`：支持 8 种规则类型——6 种行级规则（`not_null`、`accepted_values`、`range`、`referential_integrity`、`required_when`、`custom`）和 2 种表级规则（`unique`、`min_rows`）。`violation_sql()` 把每条行级规则编译成以 `src` 为别名的 SQL 违规布尔表达式（违规 = `TRUE`）。
- **一处配置、两处复用**：
  1. 在 `transform` 阶段：`build_scoring_sql()` 为每条行级规则生成 `_dq_0`, `_dq_1`... 标记列，聚合成 `_dq_is_invalid` 和逗号拼接的 `_dq_reasons`，不合规行直接分流去 Quarantine，而 `unique` 由窗口去重承担。
  2. 在 `quality` 阶段：`run_quality()` 在最终的 4 张 Silver 和 4 张 Gold 表（共 **107** 项检查）上重新执行全量检查，按 `severity`（`error` / `warn`）判定门禁状态：只有 `error` 失败才会导致数据集和总体状态变为 `fail` 并以退出码 `1` 阻断流水线；`warn` 只记入 `quality_report.json` 和 `quality_report.md` 附带最多 5 条失败样例。

---

### 四、指标口径与建模（Gold 层）

#### Q8：`gold.daily_metrics` 里收入和流量分别按什么日期归属？为什么金额全部存成“分”？
**参考答案**：
- **三套日期归属口径**（详见 [sql/gold/daily_metrics.sql](../sql/gold/daily_metrics.sql) 与 [docs/METRICS.md](METRICS.md)）：
  1. **收入类**（`gmv_cents`、`paid_orders`、`paying_users`、`units_sold`、`aov_cents`）：按订单支付日 `paid_date` 归属，且只统计 `status = 'paid'`。
  2. **订单创建/取消类**（`created_orders`、`cancelled_orders`、`cancel_rate`）：按订单创建日 `order_date` 归属，否则未支付的取消单没有 `paid_date` 会丢失。
  3. **流量类**（`events`、`sessions`、`active_users`、`session_conversion_rate`）：按行为发生日 `event_date` 归属。
  - SQL 通过 `all_dates`（三者日期 `UNION`）再 `LEFT JOIN`，所以即使早期日期（如 `12-19 ~ 12-21`）只有迟到流量没有订单，也会产出 10 行中的对应日期行并补 `0`。
- **为什么金额存成 `BIGINT` 分**：避免 `FLOAT/DOUBLE` 累加产生的浮点精度误差（例如 `0.1 + 0.2 != 0.3`），只有在最终看板或导出展示时才除以 `100`。参考运行全量 GMV 为 `38,947,762` 分，即 **¥389,477.62**。

#### Q9：为什么漏斗要用“会话级严格顺序漏斗”？你在这块遇到过什么真实 Bug？
**参考答案**：
- **口径选择**（[sql/gold/funnel_daily.sql](../sql/gold/funnel_daily.sql)）：
  - 先按 `(event_date, session_id)` 聚合成各环节布尔标记，再按 `page_view → product_view → add_to_cart → checkout_started → order_paid` 严格递进过滤（必须经过上一阶段才计入下一阶段）。
  - **为什么不用用户级或简单事件计数**：同一个用户一天可能有多个会话，按用户算会抹平多会话转化；直接 count 事件则会导致某会话如果缺失了中间步骤或多次浏览，漏斗出现倒挂（下一层大于上一层）。
- **真实调试案例（面试加分项）**：
  - **现象**：早期版本生成合成数据时，是按**单个事件**随机抽样前移 1–3 天来模拟迟到的。跑完对账测试时发现，漏斗的 `order_paid` 阶段会话数是 **669**，而 Silver/Gold 的支付订单数却是 **688**（早期种子/参数下的对照运行发现不一致）。
   - **定位**：同一个转化会话里的 `page_view`/前序事件被单独前移到了不同的 `event_date`，而 `order_paid` 仍在原落地日；按 `(event_date, session_id)` 聚合时，前序阶段在昨天、支付事件在今天，今天那组因为缺少前面的 `page_view` 被严格漏斗过滤掉了。生成器当时已经把 `order_paid` 排除在迟到改写之外以保持与 `orders.paid_at` 一致，因此问题只在漏斗的日期归属，而不是支付时间对不上。
  - **修复与固化**：将 [src/datapulse/generate.py](../src/datapulse/generate.py) 改为“**只对非转化会话整体前移 1–3 天**”，保证同一会话所有事件在同一 `event_date` 内，转化会话的 `order_paid` 与 `orders.paid_at` 一致；并在 [tests/test_pipeline.py](../tests/test_pipeline.py) 中加上断言 `HAVING COUNT(DISTINCT event_date) > 1` 必须为 0。修复后在当前 7 天参考运行（`seed=42`）下，漏斗 `order_paid` 会话数与支付订单数严格相等，均为 **676**。
  - **延伸反思**：这也提醒我，如果未来接真实业务存在跨午夜会话，需要在 Silver 层明确定义 `session_date`（如取会话首事件日期），不能直接按事件日期切分会话。

#### Q10：`gold.retention_cohort` 和 `gold.hourly_metrics` 的口径边界是什么？
**参考答案**：
- **留存队列**（[sql/gold/retention_cohort.sql](../sql/gold/retention_cohort.sql)）：
  - 口径是**数据窗口内首次支付日队列的复购留存**（不是登录/活跃留存）。`D0` 恒为 100%。
  - 关键细节是只输出**可观测偏移**：通过 `WHERE c.cohort_date + o.day_number <= m.max_date` 过滤。比如窗口最后一天 `12-28` 的首购队列只输出 `D0`，不会把还没发生的 `D1~D7` 错误记成 `0%` 拉低留存曲线。
- **分时指标**（[sql/gold/hourly_metrics.sql](../sql/gold/hourly_metrics.sql)）：
  - 事件按 `event_time AT TIME ZONE 'Asia/Shanghai'` 取小时，支付按 `paid_at` 本地小时，二者做 `FULL OUTER JOIN`。某小时既无流量又无成交时不产生空行（7 天参考运行下为 190 行），由看板展示层补齐 0–23 小时坐标轴。

---

### 五、幂等、增量水位线、回填与工程化

#### Q11：重跑 pipeline 会产生重复指标或主键冲突吗？`ops.pipeline_runs` 怎么设计的？
**参考答案**：
- **重跑幂等性**：
  - 全量 `ingest`、每次 `transform` 和 `gold` 会重建各自 Parquet 目录并刷新 DuckDB 视图，因此同输入重跑结果完全一致（`tests/test_pipeline_run.py` 专门测了连续运行两次数值完全相等）。
  - `ops.pipeline_runs` 保存在 `warehouse.duckdb` 的 `ops` schema 中，**不会**随 `data/warehouse/` 目录清空而丢失历史记录。主键是 `(run_id, stage)`，`run_id` 采用 `YYYYMMDDTHHMMSSZ-<uuid12>`，同一秒内并发或连续触发也不会发生主键冲突。
- **串联失败阻断**：`datapulse run` 调用 [src/datapulse/runs.py](../src/datapulse/runs.py) 中的 `run_pipeline()`，让 `ingest → transform → gold → quality` 共享同一个 `run_id`。任一阶段抛异常或 `quality` 出现 `error` 级失败，当前阶段以 `status='failed'` 落库并保留报错或摘要 JSON，立刻停止下游阶段并以退出码 `1` 退出。

#### Q12：Landing → Bronze 增量摄取和水位线（`ops.ingest_watermarks`）是怎么设计的？如果两个源到达进度不一致怎么办？
**参考答案**：
- **按源独立水位线**：在 `ops.ingest_watermarks` 表中，以 `source`（限定 `'events'` / `'orders'`）为主键，各自维护 `watermark_date` 和 UTC `updated_at`。如果某天只到了 `events` 分区而 `orders` 还没到，两路互不阻塞，各自只摄取 `dt > watermark_date` 的新分区。
- **幂等 no-op 与暂存提交**：
  - 若两路都没有 `dt > watermark_date` 的新分区，`ingest_landing()` 检查既有 Bronze 文件与视图完备后直接返回 `noop=True`，不重写 Parquet 也不更新水位线。
   - 若有新分区，先把维度表、新分区 Parquet、合并后的 `parse_errors.parquet` 写进临时 `.bronze_staging_*` 目录，全部读取与校验成功后再用 `os.replace` 替换目标文件（全量模式为目录级切换），最后刷新视图并更新水位线。读取、解析或校验阶段报错不会污染既有 Bronze 或推进水位线（`tests/test_incremental.py` 有专门故障注入测试验证这一点）；但增量/回填的多文件替换不是跨文件事务，极端文件系统故障下不保证整体回滚，重跑同一范围可幂等修复。

#### Q13：历史回填（`datapulse backfill`）时，怎么防止水位线倒退和 `parse_errors` 重复累积？
**参考答案**：
- **单调水位线**：`_compute_watermarks()` 规定只有 `mode == "full"`、原无水位线或 `candidate > prev` 时才更新水位线。例如当前水位线是 `2026-12-28`，执行 `datapulse backfill --start-date 2026-12-22 --end-date 2026-12-24` 时，只替换 `12-22 ~ 12-24` 三个日期分区，水位线依然保持 `2026-12-28` 不倒退；之后运行 `datapulse run --incremental` 不会重复拉取旧分区。
- **`parse_errors.parquet` 按 `(source, landing_date)` 维护**：`_merge_parse_errors()` 在增量或回填模式下读取已有 `parse_errors.parquet`，剔除本次处理日期对应的旧错误行，保留其他日期和其他源的错误行，再与本次新错误合并排序后原子替换。这样反复回填同一天也不会导致解析错误翻倍。

#### Q14：端到端 Silver/Gold 增量怎么设计？当前实现到什么程度？
**参考答案**：
- **变更传递**：`ingest` 成功后把新增/替换的 `events`/`orders` 落地日期写入 `ops.pending_changes`（全量 ingest 写 `*` 要求下游全量重建）；`transform` 消费后把受影响的 Gold 业务日期写回，`gold` 消费后清理。记录在 `warehouse.duckdb` 中，跨目录重建保留。
- **Silver**：事实和隔离区按 `landing_date` 分区，维度小表全量重建。脏集合从待处理落地日期开始，再合并维度键集合变化影响的 orders/events、订单合法 `order_id` 集合对称差影响的事件，以及按主键向更晚落地分区传播的重复键闭包。对每个脏分区，用“脏分区行 + 同主键在全部分区的行”执行与全量相同的契约评分和全局 `ROW_NUMBER` 去重，只写出该分区的合法行与隔离区；先写 staging、替换前备份、失败回滚。
- **Gold**：`daily_metrics` 用旧/新 Silver 行的 `event_date ∪ order_date ∪ paid_date`，`funnel_daily` 用 `event_date`，`hourly_metrics` 用 `event_date ∪ paid_date` 作为受影响日期；仍执行 `sql/gold/*.sql` 同一套 SQL，只向基础 Silver 读取注入日期谓词，只写受影响日期分区。迟到 1–3 天不是硬编码窗口，旧/新行的真实业务日期全部进入集合。`retention_cohort` 的首购日与最大支付日是全局依赖，所以每次订单变化完整计算 SQL，再按 `cohort_date` 逐行比较只写变化队列（“全局计算、按队列增量写回”，不是聚合层完全增量）。
- **无变更与回填**：无新增 Landing 分区时 transform/gold 记录 `mode=incremental, noop=true`、不重写文件，`ops.pipeline_runs` 状态仍为 success；回填只替换目标落地日期区间的 Bronze，下游只重写目标落地分区及其真实业务日期窗口。`datapulse run` 默认仍全量重建。设计取舍与风险记录在 [ADR 0002](ADR/0002-incremental-silver-gold.md)，端到端测试在 [tests/test_incremental_end_to_end.py](../tests/test_incremental_end_to_end.py)。

---

### 六、测试、CI、看板、性能与安全

#### Q15：项目有 61 个测试，怎么测 SQL 口径和 Streamlit 看板的？怎么避免“拿错的 SQL 测错的 SQL”？
**参考答案**：
- 测试覆盖分布在 9 个文件（`tests/test_*.py`）：
  - **独立对账而非复用代码**：在 [tests/test_gold.py](../tests/test_gold.py) 中，测试不调用 `sql/gold/` 的查询字符串，而是用独立手写的汇总 SQL 和 Silver 表直接核对（例如日指标 GMV 对 `silver.orders`、漏斗对全局会话严格递进过滤和 `manifest["orders"]["paid_rows"]`、留存对 `first_paid` 和 `D0=100%`），形成交叉验证。
   - **故障注入与门禁测试**：[tests/test_pipeline.py](../tests/test_pipeline.py) 的 `test_quality_gate_fails_when_silver_is_tampered` 会复制一份重复的 Silver events Parquet 并替换视图，重新运行质量评估后验证 `event_id_unique` 失败、报告变为 FAIL；[tests/test_pipeline_run.py](../tests/test_pipeline_run.py) 进一步通过 CLI 验证质量门禁失败时 `datapulse run` 退出码为 1；[tests/test_incremental.py](../tests/test_incremental.py) 覆盖增量与全量等价、非法参数零副作用与读取/校验失败时不推水位线；[tests/test_incremental_end_to_end.py](../tests/test_incremental_end_to_end.py) 验证无变更不重写、异步到达与维度刷新后与全量逐行等价、回填只影响目标窗口、跨分区重复不重复计数，以及质量/CLI 元数据正确。
  - **看板自动化测试**：[tests/test_dashboard.py](../tests/test_dashboard.py) 使用 `streamlit.testing.v1.AppTest` 模拟用户打开看板、修改日期筛选器以及数据库缺失时的友好报错，确保 UI 代码变更不会破坏渲染。

#### Q16：GitHub Actions CI 配置了什么？`ruff` 和 `pydantic` 起什么作用？
**参考答案**：
- [../.github/workflows/ci.yml](../.github/workflows/ci.yml) 配置了在 `push` 和 `pull_request` 时于 `ubuntu-latest` + Python 3.12 环境下安装 `.[dev,dashboard]`，依次运行 `ruff check .` 和 `pytest`。仓库已推送至 GitHub，**此前 56 个测试版本已在远端 CI 运行通过**；本次新增到 61 个测试后，本地已通过 `ruff check .` 与全量 `pytest`，推送后由同一工作流验证。
- `ruff` 统一代码风格与常见静态缺陷检查（`E`, `F`, `I`, `UP`, `B`）；`pydantic` 在 `quality/models.py` 和 `runs.py` 中对 YAML 契约和运行结果做强 Schema 校验，把配置错误拦在解析阶段而不是运行半途。

#### Q17：看板为什么只读 Gold 和报告文件？目前的性能瓶颈在哪里？
**参考答案**：
- **读写解耦**：[src/datapulse/dashboard/app.py](../src/datapulse/dashboard/app.py) 只查 `gold.*` 视图和读取 `quality_report.json`，不接触 `bronze` 或 `silver` 明细表，并利用 `@st.cache_data(ttl=30)` 缓存查询。上游字段或隔离逻辑重构时，只要 Gold 契约不变，看板零改动。
- **当前性能边界**：
  1. Silver 和 Gold 全量重写在百万级以下很快，千万级以上时每次重建全部历史分区以及 `ingest` 里把 CSV/JSONL 全量读入 Python 列表再转 PyArrow Table 会出现内存和耗时瓶颈。
  2. 增量模式下全量读写 `parse_errors.parquet` 属于单文件重写，如果错误行数巨大需要改为按 `dt=` 分区存放 `parse_errors`。
  3. 基准测试（10 万/100 万/1000 万规模对比）规划在 M4，当前尚未做正式大规模压测。

#### Q18：项目的数据安全、隐私合规与代码安全性怎么保障？
**参考答案**：
- **数据合规**：严格遵守“零真实用户数据”边界，全量使用 `datapulse generate` 产出的合成数据，且 `.gitignore` 排除了 `data/` 产出与临时文件，避免误提交数据资产。
- **SQL 安全**：在 [src/datapulse/db.py](../src/datapulse/db.py) 中，表名和列名都通过正则白名单校验（`quote_ident` / `quote_relation`），标量通过 `sql_literal` 转义，看板参数查询全部使用 DuckDB 参数化绑定（`WHERE date BETWEEN ? AND ?`）。唯一例外是契约中的 `custom` / `required_when` SQL 条件表达式直接嵌入查询，因此在 [contracts/README.md](../contracts/README.md) 中明确标注契约属于维护者编写的受信任代码，禁止加载不可信外部 YAML。

---

## 3. 追问陷阱与诚实回答策略（7 个高频深坑）

> **面试诚信底线**：校招/实习面试官考察的不是你有没有搭出一个工业级集群，而是**你对代码的理解深度、工程取舍的真实性、以及是否诚实可信**。以下陷阱一旦吹牛，几句追问就会露馅；按“事实边界 + 真实思考”回答反而最加分。

### 陷阱 1：“这项目是不是 AI 帮你写的？AI 参与了多少，你自己做了什么？”
- **千万别这样答**：“全部是我从零自己手写的。”（面试官让你现场解释 `build_scoring_sql` 或 `_commit_staged_bronze` 细节时很容易卡壳露馅。）
- **诚实且加分的答法（先真的做到，再这样说）**：
   > “这个项目是在 AI 辅助下完成开发的，代码、测试和文档的相当一部分由 AI 生成，我负责提出选题和目标、逐步验收、追问口径和边界，并把每个模块读懂、跑通、能够修改。比如开发中遇到过早期按单事件注入迟到导致漏斗支付会话（669）和支付订单（688）对不上的问题，我参与定位会话跨天成因、确认改用非转化会话整体前移并加断言测试。我对放进简历的功能能讲清取舍，也会如实说明哪些工作是 AI 完成的。”
   >
   > **使用前提**：只有你确实完成了走读、复跑和修改，才能使用上述说法。如果目前只是让 AI 全权完成，请先按第 4、5 节的路径补课，不要声称“主要是我做的”或“AI 只写样板代码”。

### 陷阱 2：“几万条数据用 DuckDB 单机跑，这能算大数据项目吗？”
- **千万别这样答**：“我虽然本地只跑了 4 万条，但架构已经支持千万级甚至 PB 级分布式处理了。”
- **诚实且加分的答法**：
  > “从数据体量来看，它目前确实是本地单机中小规模（7 天参考运行约 3.94 万条事件），并不是真正的分布式生产大数据。我现阶段故意没有上 Hadoop/Spark 集群，是因为学生作品集如果只靠 Docker 拉起几个服务跑 WordCount 或简单 ETL，面试时往往经不起数据质量、口对账和幂等回填的追问。我先用 DuckDB + Parquet 把分层模型、确定性去重、迟到归属、YAML 质量门禁、端到端增量水位线与单调回填这些**和引擎无关的数据工程核心问题**做扎实、写成 61 个可验证测试；下一阶段（M4）再在此基础上做 10 万到 1000 万级基准测试和 Spark/Kafka 迁移。”

### 陷阱 3：“你做了增量和回填，那 Silver/Gold 也做增量了吗？有失败重试和调度器吗？”
- **千万别这样答**：“全链路都支持增量了，还能自动重试调度。”
- **诚实且加分的答法**：
  > “增量已经做到端到端：`ops.ingest_watermarks` 驱动 Landing → Bronze，`ops.pending_changes` 把脏落地分区传给 Silver、再把受影响的业务日期传给 Gold。Silver 按落地日期分区，处理维度/订单引用依赖和跨分区重复键闭包；Gold 的日期集市按受影响业务日重写，`retention_cohort` 因为首购队列和最大支付日是全局依赖，目前是完整计算 SQL 后按队列逐行比较、只重写变化队列。默认 `datapulse run` 仍保留全量重建。还没有实现失败自动重试、Prefect/Dagster 调度和 CDC/upsert 冲突合并；这些边界在 ADR 0002 和路线图里都明确列着，我不会把 retention 的全局计算说成聚合层完全增量。”

### 陷阱 4：“为什么自己写 YAML 质量引擎，而不用 Great Expectations 或 dbt tests？”
- **千万别这样答**：“Great Expectations 太差了，我的引擎比它更强大。”
- **诚实且加分的答法**：
  > “Great Expectations 和 dbt tests 是生产环境非常成熟的选择。我自研这个约两三百行核心代码的轻量引擎，主要出于两个实际原因：第一，它能直接服务‘**同一份契约同时驱动 Silver 隔离打标 + Quality 最终门禁**’的需求，原生工具更多只做断言报告而不直接生成行级 `_dq_reasons` 分流隔离；第二，它依赖极轻（Pydantic + PyYAML + DuckDB SQL 编译），让我能亲手写一遍规则编译、SQL 注入防护和门禁报告生成。如果到企业真实环境，我会优先评估 dbt tests / Soda / GE 等现成生态。”

### 陷阱 5：“如果同一个 `order_id` 在后面的分区里状态从 `paid` 变成了退款或取消，你现在的去重不就把最新状态丢了吗？”
- **千万别这样答**：“不会丢，我支持 CDC 更新。”
- **诚实且加分的答法**：
  > “是的，你指出的正是当前去重策略的明确边界。目前 `transform.py` 用 `ORDER BY landing_date, source_file, line_no` 保留最早到达的那一条，这只适合‘同一条事件/订单被客户端重复投递’的场景（append-only deduplication）。如果上游是订单状态变更流（CDC），同一个 `order_id` 会出现多条不同状态，按‘最早胜出’确实会丢弃更新。要支持更新场景，需要在订单表引入业务版本号或 `updated_at`，按最新更新时间取 `_rn = 1` 并用 `MERGE` / 覆盖更新，同时处理退款对历史日 GMV 口径的影响（冲正还是当日扣减）。”

### 陷阱 6：“真实电商里用户晚上 23:55 浏览、凌晨 00:05 支付，你漏斗按 `(event_date, session_id)` 分组不就断开了吗？”
- **千万别这样答**：“我的 SQL 已经兼容跨午夜会话了。”
- **诚实且加分的答法**：
  > “按目前 `sql/gold/funnel_daily.sql` 的实现，如果真有跨零点会话，按 `(event_date, session_id)` 分组确实会被拆到两天，导致第二天缺少 `page_view` 而无法通过严格漏斗。当前在合成数据生成器里我让会话保持在单日内不跨天（并在 `test_pipeline.py` 断言检查）。如果上线到真实业务，解法是在 Silver 层先按 `session_id` 窗口算出每个会话的 `MIN(event_date)` 作为归属日 `session_date`，或者用 30 分钟超时切分会话并归属到首事件日，Gold 漏斗改为按 `(session_date, session_id)` 聚合。”

### 陷阱 7：“GitHub Actions CI 已经跑绿了吗？有没有做过千万级性能测试？”
- **千万别这样答**：“CI 全绿了，千万级也能秒级跑完。”
- **诚实且加分的答法**：
   > “CI 方面，`.github/workflows/ci.yml` 已推送到 GitHub，此前 56 个测试版本在 `ubuntu-latest` 上实际运行通过；本次扩展到 61 个测试后本地已通过 `ruff check .` 与全量 `pytest`，推送后由同一工作流验证。但千万级性能基准测试是 M4 里程碑的任务，目前只用 7 天约 4 万事件做过参考运行，没有用千万级真实运行数字支撑性能结论，所以简历和介绍里我只写本地可复现的实际数字。”

---

## 4. 代码走读路径（按面试高频考察顺序）

面试前务必按下面顺序亲手打开读一遍，并能口述每个文件的输入、输出和核心函数：

1. **CLI 入口与全局配置**
   - [src/datapulse/config.py](../src/datapulse/config.py)：默认目录常量（`data/raw`、`data/warehouse`、`data/warehouse.duckdb`、`contracts`、`sql/gold`、`data/reports/quality`）。
   - [src/datapulse/cli.py](../src/datapulse/cli.py)：`generate`、`ingest`、`transform`、`gold`、`quality`、`run`、`backfill`、`dashboard` 命令与参数校验。
2. **数据生成与真实调试点**
   - [src/datapulse/generate.py](../src/datapulse/generate.py)：看 `GeneratorConfig`、`_generate_day()`、非转化会话整体前移逻辑（搜索 `Late-arriving sessions` 注释）、`_corrupt_event()` / `_corrupt_order()`、`manifest` 生成。
3. **Landing → Bronze、水位线与回填**
   - [src/datapulse/ingest.py](../src/datapulse/ingest.py)：看 `resolve_ingest_options()`、`_INGEST_WATERMARKS_DDL`、`_read_events_file()` 容错 JSON 解析、`_merge_parse_errors()`、`_compute_watermarks()` 单调更新逻辑、`_commit_staged_bronze()` 暂存与替换、`ingest_landing()`。
4. **Bronze → Silver 与隔离区**
   - [src/datapulse/transform.py](../src/datapulse/transform.py)：看 `_EVENTS_STAGING` / `_ORDERS_STAGING` 的 `TRY_CAST`、`Asia/Shanghai` 自然日与 `is_late` 派生、`_build_fact()` 的 `ROW_NUMBER()` 去重与三段 `UNION ALL` 构造 Quarantine（业务失败 + 重复 + `bronze.parse_errors`）。
5. **YAML 契约质量引擎**
   - [src/datapulse/quality/models.py](../src/datapulse/quality/models.py)：Pydantic 规则校验模型。
   - [src/datapulse/quality/sql.py](../src/datapulse/quality/sql.py)：`violation_sql()` 规则编译与 `build_scoring_sql()` 聚合 `_dq_reasons`。
   - [src/datapulse/quality/engine.py](../src/datapulse/quality/engine.py)：`evaluate_contract()` 与 `run_quality()` 门禁判定。
6. **Gold SQL 模型与指标聚合**
   - [src/datapulse/gold.py](../src/datapulse/gold.py) 与 [sql/gold/](../sql/gold/daily_metrics.sql)：依次读 `daily_metrics.sql`、`funnel_daily.sql`、`retention_cohort.sql`、`hourly_metrics.sql`。
7. **串联编排与元数据**
   - [src/datapulse/runs.py](../src/datapulse/runs.py)：看 `_PIPELINE_RUNS_DDL`、`generate_run_id()`、`_execute_stage()` 与 `run_pipeline()` 失败阻断机制。
8. **看板与对账测试**
   - [src/datapulse/dashboard/app.py](../src/datapulse/dashboard/app.py)：只读 Gold 与 `quality_report.json` 的缓存查询和 Altair 图表。
   - [tests/test_pipeline.py](../tests/test_pipeline.py)、[tests/test_gold.py](../tests/test_gold.py)、[tests/test_incremental.py](../tests/test_incremental.py)、[tests/test_pipeline_run.py](../tests/test_pipeline_run.py)：重点看对账断言与边界测试。

---

## 5. 面试前自检复习清单

- [ ] **复现全流程**：不看文档，在 PowerShell 用 `datapulse generate ...` → `datapulse run` → `datapulse dashboard` 从零跑通一次，确认数字与 7 天参考运行一致。
- [ ] **亲手改一处代码/契约**：尝试在 `contracts/silver_orders.yaml` 临时加一个严格规则或改坏测试数据，观察 `datapulse quality` 如何输出 FAIL 与退出码 1（演示后记得改回原状）。
- [ ] **白板手写核心 SQL**：能不看文件写出两段 SQL——（1）Silver 按主键确定性去重 `ROW_NUMBER()`；（2）会话级严格漏斗或首次支付队列 `D0–D7` 留存。
- [ ] **熟背关键数字与对账公式**：`39,379 = 38,905 + 474`、`772 = 759 + 13`、GMV `¥389,477.62` / 支付订单 `676`、8 张表 `107` 项质量检查、669 vs 688 → 676 的跨天会话修复经历。
- [ ] **核对诚实边界**：能脱口而出“哪些已做（Landing→Bronze 增量与回填、`ops.pipeline_runs`、56 测试、GitHub Actions 远端 CI 已跑绿）”、“哪些没做（Silver/Gold 增量、自动重试、Prefect/Dagster、Spark/Flink、千万级压测）”。
