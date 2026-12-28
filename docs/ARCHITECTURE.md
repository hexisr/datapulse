# DataPulse 架构与关键设计

## 1. 链路总览

```text
Landing (JSONL / CSV)
        │  datapulse ingest
        ▼
Bronze Parquet + parse_errors.parquet
        │  datapulse transform: TRY_CAST 类型化 → 契约逐行打标
        ├── 不合格行 ───────────────────────────────► Quarantine（reasons + raw_line）
        └── 合格行 → 按主键确定性去重 ── 重复行 ───► Quarantine（duplicate_* 原因）
                                      └── 首条 ──► Silver（typed Parquet + views）
                                                         │
                          ┌──────────────────────────────┴──────────────┐
                          │ datapulse gold                              │ datapulse quality
                          ▼                                             ▼
                 Gold 指标集市（4 张表）                   JSON / Markdown 报告 + 退出码门禁
                          │
                          ▼
                 Streamlit 看板（只读 Gold + 报告）
```

Mermaid 版本（GitHub 可直接渲染）：

```mermaid
flowchart LR
    L[Landing<br/>events JSONL / orders CSV / dims CSV] --> I[ingest]
    I --> B[Bronze Parquet<br/>+ parse_errors]
    B --> S[staging<br/>TRY_CAST typed]
    S --> DQ[contract scoring]
    DQ -->|invalid| Q[Quarantine Parquet<br/>reasons]
    DQ -->|valid| DD[dedupe by PK]
    DD -->|later duplicates| Q
    DD -->|first row| SV[Silver Parquet]
    SV --> G[Gold marts via SQL]
    G --> UI[Streamlit dashboard]
    G --> QG[quality gate]
    C[contracts/*.yaml] --> DQ
    C --> QG
    QG --> R[quality_report.json / .md]
```

## 2. 分层职责

| 层 | 位置 | 存什么 | 不做什么 |
| --- | --- | --- | --- |
| Landing | `data/raw/` | 原始 JSONL/CSV + 生成 manifest | 不做解析或清洗 |
| Bronze | `data/warehouse/bronze/` | 可解析的原始内容（统一为字符串）+ 落地日期、来源文件、行号、入库时间；非法行进入 `parse_errors` | 不做业务规则判断 |
| Silver | `data/warehouse/silver/` | 类型化、通过契约校验、按主键去重后的事实与维度；迟到标记、自然日派生列 | 不做业务聚合 |
| Quarantine | `data/warehouse/silver/quarantine/` | 未通过校验/重复/解析失败的行 + 原因 | 不参与业务指标 |
| Gold | `data/warehouse/gold/` | 按统一口径聚合的 4 张指标表（SQL 模型见 `sql/gold/`） | 不直接读取 Landing；不重复实现业务规则 |
| 看板 | Streamlit 运行时（`src/datapulse/dashboard/app.py`） | 只读 Gold 指标表 + 质量报告 | 不直接读取 Silver/Landing |
| 报告 | `data/reports/quality/` | 机器可读 JSON 与人工可读 Markdown | 不是数据源 |
| 运行元数据与水位线 | `data/warehouse.duckdb`（`ops.pipeline_runs`、`ops.ingest_watermarks`、`ops.pipeline_retries`） | 每次 `datapulse run` / `backfill` / `retry` / 单阶段命令 / Dagster job 的 `run_id`、状态、UTC 起止时间、耗时、摘要 JSON 与错误；`events` / `orders` 的 `landing_date` 水位线与 UTC 更新时间；重试运行的 `retry_of` / 起点 / 来源失败阶段 | 不参与业务聚合；不放进 Parquet 目录 |
| 运行历史与重试 | `ops.pipeline_runs` + `ops.pipeline_retries` + `src/datapulse/{history,retry}.py`（CLI：`datapulse runs` / `datapulse retry`） | 只读查询运行历史与水位线；根据失败阶段以新 `run_id` 重跑失败阶段到 `quality`，并在已执行阶段的 `summary_json` 与 `ops.pipeline_retries` 中记录 `retry_of` 血缘 | 不自动保存/恢复历史路径参数或 ingest 模式；不为跳过阶段伪造成功记录 |
| Dagster 本地编排 | `src/datapulse/orchestration/dagster_job.py`（可选依赖 `orchestration`） | 把 `ingest → transform → gold → quality` 组织为 4 个 op，复用阶段函数，共享 Dagster `run_id`，阶段元数据仍写 `ops.pipeline_runs` | 不替代 `ops` 元数据表；仅本地 in-process / `dagster dev`，不做远程调度或告警 |

所有 Parquet 文件由 DuckDB 视图暴露：`bronze.*`、`silver.*`、`silver.quarantine_*`、`gold.*`。全量模式下的 `ingest` 与每次 `transform`、`gold` 各自重建 `data/warehouse/{bronze,silver,gold}/` 下的 Parquet 目录并通过 `CREATE OR REPLACE VIEW` 刷新视图；增量或回填模式下的 `ingest` 仅新增或替换目标日期的 Bronze Parquet 分区、刷新维度表并按日期维护 `parse_errors.parquet`。这些操作都不会删除 `warehouse.duckdb` 或 `ops` schema，因此 `ops.pipeline_runs` 与 `ops.ingest_watermarks` 跨目录重建保留。

## 3. 关键设计决策

### 3.1 容错解析前置，类型转换后置

- **问题**：脏数据可能不是合法 JSON，或字段值无法转成目标类型；一条坏记录不应让整个批次失败。
- **选择**：`ingest` 逐行解析 JSONL，只把非法 JSON/非对象送入 `parse_errors`；其余原样写入 Bronze。`transform` 用 `TRY_CAST` 把字符串转为目标类型，解析失败变成 NULL，再由 `not_null` 等规则拦截并隔离。
- **收益**：可恢复、可审计；解析层与业务校验层职责清晰。

### 3.2 区分落地日期与事件日期，迟到事件不丢

- **问题**：事件可能在发生后 1–3 天才到达；如果按落地日期聚合，GMV/漏斗会错位。
- **选择**：Landing/Bronze 按 `landing_date` 分区；Silver 在 `Asia/Shanghai` 时区下计算 `event_date` / `order_date` / `paid_date`，并派生 `is_late = event_date < landing_date`。迟到事件仍进入 Silver。生成器按**会话整体**注入迟到（仅非转化会话，整组事件一起前移 1–3 天），避免人为制造跨天会话；转化会话不迁移，保持 `order_paid` 与 `orders.paid_at` 一致。
- **校验**：`event_date` 不得晚于 `landing_date`（拦截未来时间脏数据）；收入/漏斗指标在 Gold 层按业务自然日归属。

### 3.3 去重采用“最早落地记录胜出”

- **问题**：重复投递、客户端重试可能产生多条相同主键记录；不同输入顺序会导致结果漂移。
- **选择**：按主键分区，`ROW_NUMBER() OVER (PARTITION BY pk ORDER BY landing_date, source_file, line_no)` 取第一条；被淘汰的行以 `duplicate_event_id` / `duplicate_order_id` 进入隔离区。
- **收益**：相同输入重跑结果一致；重复数量可对账而不是静默消失。
- **边界**：如果同一主键的两条记录内容不同（真正的冲突更新），MVP 只保留最早到达者，不实现基于更新时间的 upsert/CDC 合并；这属于后续增量模型范围，面试时可主动说明。

### 3.4 所有拒绝都可解释、可对账

每个被隔离的行都携带 `reasons`（失败检查名列表，重复/解析失败用专门原因）。测试使用生成器 manifest 精确断言：

```text
Landing 原始行数 = Bronze 可解析行数 + parse_errors 行数
Landing 原始行数 = Silver 行数 + Quarantine 行数
Quarantine = 业务校验失败 + 重复移除 + 解析失败
```

本次参考运行（7 天、seed=42，2026-12-28）实际结果：

| 表 | 原始 | Silver | Quarantine | 构成 |
| --- | ---: | ---: | ---: | --- |
| events | 39,379 | 38,905 | 474 | 76 业务失败 + 388 重复 + 10 非法 JSON |
| orders | 772 | 759 | 13 | 6 业务失败 + 7 重复 |

其中 389 条迟到事件（来自非转化会话）全部保留在 Silver 并标记为 `is_late=true`。

### 3.5 契约是“隔离条件”和“最终复核”的同一来源

- `contracts/*.yaml` 同时驱动 Silver 的逐行打标与 `datapulse quality` 的独立复核，避免转换逻辑和校验规则各写一套导致漂移。
- 行级规则会被编译成 SQL 布尔表达式（违规 = TRUE）；每行聚合出 `_dq_reasons`。`unique` 由确定性去重负责，`min_rows` 在 quality 阶段单独检查。
- `severity: error` 的失败会让命令以退出码 1 结束；`warn` 只记录。这样它可以作为批处理流水线中的质量门禁。

### 3.6 本地优先、时区显式

- DuckDB + Parquet 让任何 Windows/Linux 开发机无需 Docker 即可完整演示。
- 会话时区显式设为 `Asia/Shanghai`，并在 Windows 上依赖 `tzdata`；SQL 中用 `AT TIME ZONE` 显式换时区后再取日期，避免依赖运行机器本地时区。

### 3.7 Gold 层用独立 SQL 模型表达指标口径

- 4 张 Gold 表各对应 `sql/gold/` 下一个 SQL 文件：`daily_metrics`、`funnel_daily`、`retention_cohort`、`hourly_metrics`。`datapulse gold` 重建 Gold Parquet 并把它们注册为 `gold.*` 视图，可独立于上游重跑。
- 收入按 `paid_date` 归属，流量与漏斗按 `event_date` 归属；只统计已支付订单，取消单只进入创建/取消口径。完整定义与边界见 [METRICS.md](METRICS.md)。
- 漏斗用会话级严格顺序（会话必须依次经过上一阶段），避免用户级重复计数；留存采用“数据窗口内首次支付日”队列的复购留存，仅输出可观测的 D0–D7 偏移。
- Gold 也有自己的 YAML 契约与对账测试：测试独立重算日汇总、漏斗、队列留存、小时汇总并与 Gold 结果逐项核对，防止指标口径与 SQL 实现漂移。

### 3.8 看板只读 Gold，质量状态来自同一份门禁报告

- Streamlit 看板只查询 `gold.*` 与 `data/reports/quality/quality_report.json`，不直接依赖 Silver 结构；上游重构不会破坏 UI。
- 侧栏可按业务日期筛选，默认从首个有订单的日期开始（迟到会话归属的更早日期可手动扩展选择）。图表用 Altair，包含 GMV 趋势、会话漏斗、队列留存热力图、分时流量与成交。
- 看板用 `streamlit.testing.v1.AppTest` 做自动化渲染/筛选测试；截图由本机 Playwright 驱动 Edge 无头模式生成，不依赖手工截图。

### 3.9 运行元数据与串联编排（`ops.pipeline_runs` 与 `datapulse run`）

- **元数据落库而不是放进 Parquet 目录**：`ingest`、`transform`、`gold` 每次都会重建各自的 `data/warehouse/{bronze,silver,gold}/` 目录；因此运行元数据表 `ops.pipeline_runs` 直接保存在 `warehouse.duckdb` 的 `ops` schema 中，并在写入时通过 `CREATE SCHEMA IF NOT EXISTS` / `CREATE TABLE IF NOT EXISTS` 自动建表，确保目录重建不会清掉历史运行记录。
- **表结构与约束**：列为 `run_id VARCHAR`、`stage VARCHAR`、`status VARCHAR`（`success` / `failed`）、`started_at TIMESTAMPTZ`、`finished_at TIMESTAMPTZ`、`duration_ms BIGINT`、`summary_json VARCHAR`、`error VARCHAR`，主键为 `(run_id, stage)`。时间在记录和查询时均以 UTC 为基准，`run_id` 采用 UTC 时间戳 + 随机 UUID 前缀，保证同一秒内连续重跑也不会产生主键冲突。
- **可测试编排层（`src/datapulse/runs.py`）**：
  - `run_pipeline` 依次调用 `ingest → transform → gold → quality`，四个阶段共用同一个 `run_id`，并返回结构化的 `PipelineRunResult`（包含每个已执行阶段的 `StageRunResult`）。
  - 任一阶段抛出异常，或 `quality` 返回非 `pass` 门禁状态时，立即将当前阶段以 `status='failed'` 写入 `ops.pipeline_runs`（`quality` 门禁失败仍保留报告摘要 `summary_json` 并在 `error` 中记录失败明细），随后停止后续阶段执行并让 `datapulse run` 以退出码 `1` 退出。
  - 单阶段 CLI 命令 `ingest`、`transform`、`gold`、`quality` 各自生成新的 `run_id` 并写入一条 `stage` 等于命令名的记录，同时保持原有输出与退出码兼容；`generate`、`version`、`dashboard` 不写运行元数据。

### 3.10 Landing → Bronze 增量摄取、水位线与日期范围回填

- **水位线存储（`ops.ingest_watermarks`）**：在 `warehouse.duckdb` 的 `ops` schema 自动建表，列为 `source VARCHAR PRIMARY KEY`（限定 `events` / `orders`）、`watermark_date DATE NOT NULL`、`updated_at TIMESTAMPTZ NOT NULL`（写入 UTC 时间）。水位线以 `landing_date`（`dt=`）为粒度按 source 分别维护，跨 `data/warehouse/` 目录重建保留。
- **三种模式与严格校验**：`ingest_landing` 支持全量（默认）、增量（`incremental=True`）和日期范围回填（同时提供 `start_date` 与 `end_date`）。`incremental` 与日期范围互斥，`start_date`/`end_date` 必须成对提供且满足 `start_date <= end_date`；非法组合先于任何目录/数据库读写抛出 `ValueError`（CLI 给出明确错误并以 `1` 退出），不产生副作用也不推进水位线。
- **阶段化提交与容错**：所有模式先完成读取与校验，并把 Parquet 产物构建在临时暂存目录；全部成功后才替换进 `bronze/`（全量模式为目录级整体切换，增量/回填模式逐个用 `os.replace` 替换目标文件），随后刷新 `bronze.*` 视图并写入水位线。读取、解析或参数校验失败不会写入 Bronze 或推进水位线；增量/回填的多文件替换不是跨文件事务，极端文件系统故障下不保证整体回滚，但重跑同一范围可幂等修复。
- **增量与幂等 no-op**：全量模式重建 Bronze 并把两路水位线重置为各自 Landing 最大 `landing_date`；增量模式保留既有 Bronze，仅处理 `dt > watermark_date` 的 Landing 分区（无水位线时处理全部），且当没有新分区时跳过 Parquet 重写与水位线更新（严格幂等 no-op）。
- **部分模式下的维度与 `parse_errors` 维护**：非 no-op 的增量/回填模式仍会刷新 `users` / `products` 维度表，并按 `(source, landing_date)` 替换已处理日期的 `bronze/parse_errors.parquet` 行、保留未处理日期与其他 source 的行，重复回填同一范围不会累积重复解析错误。
- **回填与水位线单调性**：回填模式仅处理 `start_date <= dt <= end_date`（含端点，不受水位线限制）的 Landing 分区并替换对应 Bronze 分区，其他日期分区保持不动；水位线只能前进不能后退（仅当处理到更晚日期或原本无水位线时推进，回填历史日期不降低水位线）。
- **编排集成与边界**：`datapulse run --incremental` 将增量标志传入 `run_pipeline`，`datapulse backfill --start-date ... --end-date ...` 以回填模式串联运行 `ingest → transform → gold → quality`，四阶段继续共享同一 `run_id` 写入 `ops.pipeline_runs` 并失败即停。**需明确的是：当前增量与分区替换仅实现在 Landing → Bronze 层，Silver 与 Gold 仍从 Bronze 全量重建，尚未实现端到端增量存储。**

### 3.11 运行历史查询与失败重试（`datapulse runs` / `datapulse retry`）

- **只读历史查询**：`src/datapulse/history.py` 以 `duckdb.connect(..., read_only=True)` 读取 `ops.pipeline_runs` 与 `ops.ingest_watermarks`，查询前校验参数并检查数据库文件/表是否存在。数据库不存在、文件为 0 字节、缺少 `ops.pipeline_runs`、无记录、过滤无匹配，或 `--stage/--status/--limit/--run-id` 非法时抛出 `RunHistoryError`，CLI 输出清晰错误并以退出码 1 结束；查询不创建数据库或表、不修改任何数据。`--stage` 只接受 `ingest/transform/gold/quality`，`--status` 只接受 `success/failed`，`--limit` 取 1–10000。
- **过滤与输出**：过滤作用于阶段记录，结果按 `run_id` 分组（组内按流水线阶段顺序）；`--limit` 在过滤后按 run 的最新 `started_at` 倒序截断返回的 run 组数。终端输出逐个 run 展示阶段状态、UTC 时间、耗时、摘要与错误，并附带当前 `ops.ingest_watermarks`；`--json` 输出结构化结果（解析后的阶段摘要、重试血缘、水位线、匹配计数）。`ops.ingest_watermarks` 表缺失时仍可查看运行历史，水位线显示为无记录。
- **重试计划**：`src/datapulse/retry.py` 只读旧运行的阶段记录，取最早的一条 `status='failed'` 的流水线阶段作为 `source_failed_stage`。旧 `run_id` 不存在，或没有任何失败阶段（包括全部成功、或只有成功记录的不完整运行）时抛出 `RunRetryError`，CLI 以退出码 1 结束且不执行任何阶段。`--from-stage` 可显式指定不晚于失败阶段的起点（允许提前重跑上游，禁止跳过失败阶段）；默认从失败阶段开始。
- **执行与元数据**：重试生成新 `run_id`，从起点阶段依次执行到 `quality`，复用 `run_ingest_stage` / `run_transform_stage` / `run_gold_stage` / `run_quality_stage` 与共享的 `execute_stage_sequence`，因此仍遵守“异常或阻断级质量失败即停、失败阶段写 `status='failed'`、退出码 1”。每个实际执行阶段各写一条新记录，起点之前的跳过阶段不写任何记录。为不改变既有 `ops.pipeline_runs` 表结构（既有测试精确断言列与主键），重试血缘写入两处：每个有摘要的已执行阶段在 `summary_json` 顶层记录 `retry_of`（旧 `run_id`）、`retry_from_stage`（本次起点）、`retry_source_failed_stage`（旧运行失败阶段）；同时在 `warehouse.duckdb` 的兼容扩展表 `ops.pipeline_retries`（`run_id` 主键、`retry_of`、`from_stage`、`source_failed_stage`、`created_at TIMESTAMPTZ`）为每次重试写一行。阶段抛异常时遵循既有语义 `summary_json` 为 `NULL`，但 `ops.pipeline_retries` 仍保留血缘；`datapulse runs` 会用该表补全 run 级别的重试信息。
- **边界**：`ops.pipeline_runs` 不保存文件系统路径、契约目录、报告目录或 ingest 模式/日期范围，重试不会读取或恢复它们；调用者需传入与旧运行一致的路径（未传则使用 CLI 默认路径）。若重试从 `ingest` 开始，该阶段以全量模式执行；增量/回填请使用 `datapulse run --incremental` / `datapulse backfill`。可对重试运行再次重试，`retry_of` 指向直接来源运行；旧运行记录保持不变。

### 3.12 Dagster 本地编排（可选依赖）

- **可选依赖与隔离**：`pyproject.toml` 增加 `orchestration = ["dagster>=1.13"]`，CI 安装命令为 `pip install -e ".[dev,dashboard,orchestration]"`。Dagster 只在 `datapulse.orchestration.dagster_job` 中导入；核心 `datapulse` CLI、`run`/`backfill` 与单阶段命令不依赖 Dagster。`datapulse dagster` 先检查 `dagster` 是否可导入，缺失时提示安装 extras 并以退出码 1 结束；测试在缺 Dagster 时合理 skip。
- **Job 与 op**：`src/datapulse/orchestration/dagster_job.py` 定义 `PipelineSettings(ConfigurableResource)`（`raw_dir`、`store_dir`、`db_path`、`contracts_dir`、`gold_sql_dir`、`reports_dir`、`sample_limit`、`incremental`）、4 个具名 op（`ingest`、`transform`、`gold`、`quality`）、`datapulse_job`（job 名 `datapulse_pipeline`）与 `defs = Definitions(...)`。每个 op 直接调用对应的 `run_*_stage(..., run_id=...)`，并把同一个 `run_id` 作为输出传给下游：`ingest` 使用 `context.run_id` 并返回，后续 op 以显式输入依赖串行执行；该 `run_id` 即写入 `ops.pipeline_runs` 的值，可在 Dagster 与运行历史之间对照。每个成功 op 通过 `context.add_output_metadata` 暴露 `run_id`、`stage`、`status`、`duration_ms`、起止时间与 `summary`（JSON）；阶段失败时 op 在记录日志后抛出 `RuntimeError`，失败详情见 Dagster step failure、错误日志与 `ops.pipeline_runs` 的 `error` 列。
- **失败语义**：阶段函数把每次执行（成功或失败）写入 `ops.pipeline_runs` 后返回结构化结果；op 检查 `status`，非 `success` 时记录日志并抛出 `RuntimeError`，使 Dagster 将该 op 标记为失败并停止下游 op（质量门禁失败同样使 `quality` op 失败）。质量报告、`ops.pipeline_runs` 与 Dagster 事件保持一致，不另建第二套元数据。
- **本地入口**：`datapulse dagster [--raw ... --incremental]` 与 `python -m datapulse.orchestration.dagster_job [同样参数]` 都调用 `run_dagster_pipeline()`，通过 `datapulse_job.execute_in_process(run_config=...)` 本地执行，再从 `ops.pipeline_runs` 读回本次运行各阶段并输出摘要；Dagster 失败或缺少落库记录时退出码 1。需要 UI 时可运行 `dagster dev -f src/datapulse/orchestration/dagster_job.py`（默认路径相对当前工作目录，可通过 Dagster run config 覆盖 `settings` 资源）。Dagster 自身 run 历史用于本地开发观察，业务运行元数据仍以 `ops.pipeline_runs` 为准。
- **未做/边界**：仅本地编排，不包含远程调度、告警通知、容器部署或 Dagster 生产实例配置；未在 op 上设置自动重试策略，失败后先修复再用 `datapulse retry` 重试；Silver 与 Gold 仍全量重建。

## 4. 当前测试覆盖

- 生成器：分区与 manifest、全部脏数据类型注入、零注入纯净模式、固定 seed 可复现、非法参数拒绝。
- 质量引擎：7 类行级/数据集级规则的正反例、`min_rows`、`warn` 语义、缺失关系、合约加载校验、报告输出。
- 端到端：`generate → ingest → transform → gold → quality` 的精确对账、迟到标记、只保留合法行、重复重建结果一致、CLI 全流程、篡改 Silver 后门禁失败。
- 编排与运行元数据：`datapulse run` 成功路径与四阶段共享 `run_id`、阶段异常即时阻断、质量门禁阻断与 `warn` 放行、单阶段 CLI 与非管道命令行为区分、重复运行无主键冲突且数值稳定（`tests/test_pipeline_run.py`）。
- 增量摄取与回填：`ops.ingest_watermarks` 建表与抗目录重建、增量分区过滤与幂等 no-op、跨源异步到达、增量结果与完整全量重建等价、历史回填不退水位线与 `parse_errors` 按日期防重、非法参数拒绝与中途中止无副作用、`datapulse ingest --incremental` / `run --incremental` / `backfill` 成功与失败路径（`tests/test_incremental.py`）。
- 运行历史与重试：`datapulse runs` 对缺失库、0 字节库、缺表、空表、过滤无匹配与非法参数清晰报错且不建库/不改数据；文本与 JSON 输出、过滤、`--limit` 分组语义、水位线展示及缺水位线表容错；`datapulse retry` 从失败 transform/ingest 重试成功、拒绝全成功/不存在/缺 `--run-id` 的运行、`--from-stage` 提前/相等/晚于失败阶段/非法值、重试再次失败即停（不执行 quality）、质量门禁失败、跳过阶段无记录、重试血缘写入 `summary_json` 与 `ops.pipeline_retries`（`tests/test_ops_and_dagster.py`）。
- Dagster 本地编排：4 个具名 op 成功执行并共享 Dagster `run_id`、输出元数据可观察、阶段写入 `ops.pipeline_runs`；gold 失败时停止且不执行 quality；质量门禁失败使 quality op 失败；`datapulse dagster` CLI 成功/失败退出码（缺 Dagster 时相关测试 skip）（`tests/test_ops_and_dagster.py`）。
- Gold：每日/漏斗/留存/小时指标与独立 SQL 重算逐项对账；形成 107 项质量检查（4 张 Silver + 4 张 Gold）。
- 看板：AppTest 渲染核心指标、日期筛选、缺失数据库错误提示；当前共 70 个测试（56 个既有测试 + 14 个新增测试）。

## 5. 已知边界（会被面试官追问，提前准备）

1. **Silver / Gold 仍从 Bronze 全量重建**：M3b 已落地 Landing → Bronze 增量摄取（`ops.ingest_watermarks`）、日期范围回填及 `datapulse run --incremental` / `datapulse backfill` 编排，但 `transform_warehouse` 与 `build_gold` 仍每次全量重建 Silver 与 Gold，尚未实现端到端增量存储。
2. 质量引擎是行级规则 + `min_rows`；Gold 指标对账目前通过测试独立重算验证，尚未做成通用质量规则。新鲜度、行数异常与通用跨表对账在 M3 后续扩展。
3. 隔离区保留业务列与原因，只有解析失败的行保留 `raw_line`；不是完整的原始字节重放系统。
4. 仍是单机 DuckDB；千万级/流式扩展在 M4 用 Spark/Flink 对比并记录基准。
5. M3 已补充 `datapulse run` / `backfill` / `retry` CLI 串联与重试、Dagster 本地编排（可选依赖，仅本地运行）与 GitHub Actions CI 工作流（`ruff check .` + `pytest`）；本次改动在本地通过 ruff + pytest，尚未 push，远端 CI 需推送后确认。Prefect 集成、远程调度、告警通知与容器部署仍在后续范围。
6. 漏斗按 `event_date + session_id` 定义；如果真实业务会话跨越午夜，需要先定义会话归属日（如按会话开始日或最晚事件日）并在 Silver 中派生 `session_date`，当前合成数据保证会话不跨天并有测试断言。
7. Gold 留存为购买队列留存；没有活跃留存或登录留存，也未处理多商品订单、退款与币种。
