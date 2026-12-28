# DataPulse 架构与关键设计

## 1. 链路总览

![DataPulse 数据管道架构](images/architecture.svg)

*DataPulse 真实数据流与运行边界（对应 main `9878dfb`）。矢量原图：[architecture.svg](images/architecture.svg)；2× 位图：[architecture.png](images/architecture.png)；可编辑 Mermaid 源码：[diagrams/architecture.mmd](diagrams/architecture.mmd)。*

读图要点：

- `ingest` 只把非法 JSON / CSV 行放入 `parse_errors.parquet`，其余字段原样（字符串）写入 Bronze；`transform` 负责 `TRY_CAST` 类型化、契约逐行打标与按主键确定性去重，合法行写入 Silver，不合格行与重复行写入 Quarantine。
- **增量 / 回填只作用在 Landing → Bronze**：增量仅处理 `dt > 水位线` 的 Landing 分区（无新分区为幂等 no-op），回填只替换指定日期区间的 Bronze 分区且水位线只进不退；`transform` 与 `gold` 仍从 Bronze 全量重建 Silver 与 Gold。
- `quality` 用同一份 YAML 契约独立复核 4 张 Silver + 4 张 Gold 表（参考运行 8 张表 / 107 项检查全部 PASS）；`severity: error` 失败时退出码为 1，串联运行记为 `failed` 并停止后续阶段。
- Streamlit 看板只读 `gold.*` 与 `quality_report.json`，不直接读取 Silver 或 Landing。
- 图中 **Roadmap 区域**（下游增量存储、失败重试、Prefect/Dagster 调度、Spark/Flink 流式与千万级基准）均为**尚未实现**的规划项，不在主链路中。

Mermaid 版本（GitHub 可直接渲染，源文件：[diagrams/architecture.mmd](diagrams/architecture.mmd)）：

```mermaid
%% DataPulse architecture — canonical Mermaid source, aligned with docs/images/architecture.svg
%% Baseline: main @ 9878dfb. Incremental/backfill scope is Landing -> Bronze only;
%% Silver and Gold are rebuilt in full by transform / gold. Prefect / Dagster / Spark
%% are roadmap items and are intentionally NOT drawn as implemented.
flowchart LR
    subgraph SRC["合成数据源 · datapulse generate"]
        direction TB
        GEN["events JSONL · orders CSV<br/>users / products CSV · _manifest.json"]
    end

    subgraph INCR["增量 / 回填作用域（分区级：仅 Landing → Bronze）"]
        direction LR
        L["Landing<br/>data/raw/ · events 与 orders 按 dt=YYYY-MM-DD 分区<br/>users / products CSV · _manifest.json"]
        I["ingest<br/>容错解析 · 按 dt 分区摄取"]
        B["Bronze<br/>events / orders（字符串 Parquet）<br/>users / products · parse_errors.parquet"]
    end

    subgraph FULL["全量重建作用域（transform / gold 每次全量）"]
        direction LR
        T["transform<br/>TRY_CAST · 契约逐行打标 · 主键去重"]
        S["Silver<br/>events / orders / users / products<br/>类型化 Parquet + 视图"]
        Q["Quarantine<br/>业务校验失败 · 重复行 · 解析失败<br/>reasons；仅解析失败保留 raw_line"]
        G["Gold · 4 张指标集市表<br/>daily_metrics<br/>funnel_daily<br/>retention_cohort<br/>hourly_metrics"]
    end

    subgraph GOV["质量与运维"]
        direction TB
        C["contracts/*.yaml（8 份）"]
        RUN["datapulse run / backfill<br/>串联 ingest → transform → gold → quality<br/>共享 run_id · 失败即停"]
        QG["datapulse quality · 质量门禁<br/>Silver 4 表 + Gold 4 表 = 107 项检查<br/>error → 退出码 1；warn 仅记录"]
        R["quality_report.json / .md"]
        OPS["warehouse.duckdb · ops schema<br/>ops.pipeline_runs<br/>ops.ingest_watermarks"]
    end

    UI["Streamlit 驾驶舱<br/>只读 gold.* 与 quality_report.json"]

    GEN --> L
    L --> I --> B
    B --> T
    T --> S
    T -->|业务失败 / 重复行| Q
    S --> G
    C -->|逐行契约打标| T
    C -->|独立复核| QG
    S -->|复核| QG
    G -->|复核| QG
    QG --> R
    G -->|只读| UI
    R -->|质量面板| UI
    I -.->|run 元数据 / 水位线| OPS
    T -.->|run 元数据| OPS
    G -.->|run 元数据| OPS
    QG -.->|run 元数据| OPS
    RUN -.->|编排| I
    RUN -.->|编排| T
    RUN -.->|编排| G
    RUN -.->|编排| QG

    classDef source fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef landing fill:#ccfbf1,stroke:#0d9488,color:#134e4a
    classDef bronze fill:#fef3c7,stroke:#b45309,color:#78350f
    classDef silver fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a
    classDef quarantine fill:#fee2e2,stroke:#b91c1c,color:#7f1d1d
    classDef gold fill:#ede9fe,stroke:#6d28d9,color:#4c1d95
    classDef quality fill:#d1fae5,stroke:#047857,color:#064e3b
    classDef ui fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef ops fill:#f3e8ff,stroke:#7c3aed,color:#4c1d95
    classDef cmd fill:#eff6ff,stroke:#2563eb,color:#1e3a8a

    class GEN source
    class L landing
    class I,T,RUN cmd
    class B bronze
    class S silver
    class Q quarantine
    class G gold
    class C,QG,R quality
    class UI ui
    class OPS ops
```

## 2. 分层职责

| 层 | 位置 | 存什么 | 不做什么 |
| --- | --- | --- | --- |
| Landing | `data/raw/` | 原始 JSONL/CSV + 生成 manifest | 不做解析或清洗 |
| Bronze | `data/warehouse/bronze/` | 可解析的原始内容（统一为字符串）+ 落地日期、来源文件、行号、入库时间；非法行进入 `parse_errors` | 不做业务规则判断 |
| Silver | `data/warehouse/silver/` | 类型化、通过契约校验、按主键去重后的事实与维度；事实按 `landing_date` 分区，迟到标记、自然日派生列 | 不做业务聚合 |
| Quarantine | `data/warehouse/silver/quarantine/` | 未通过校验/重复/解析失败的行 + 原因，按 `landing_date` 分区 | 不参与业务指标 |
| Gold | `data/warehouse/gold/` | 按统一口径聚合的 4 张指标表（SQL 模型见 `sql/gold/`）；日期集市按业务 `date` 分区，留存按 `cohort_date` 分区 | 不直接读取 Landing；不重复实现业务规则 |
| 看板 | Streamlit 运行时（`src/datapulse/dashboard/app.py`） | 只读 Gold 指标表 + 质量报告 | 不直接读取 Silver/Landing |
| 报告 | `data/reports/quality/` | 机器可读 JSON 与人工可读 Markdown | 不是数据源 |
| 运行元数据、水位线与增量状态 | `data/warehouse.duckdb`（`ops.pipeline_runs`、`ops.ingest_watermarks`、`ops.pending_changes`、`ops.stage_modes`） | 每次 `datapulse run` / `backfill` / 单阶段命令的 `run_id`、状态、UTC 起止时间、耗时、摘要 JSON 与错误；`events` / `orders` 的 `landing_date` 水位线；跨阶段待处理的脏分区/业务日期与最近一次阶段模式 | 不参与业务聚合；不放进 Parquet 目录 |

所有 Parquet 文件由 DuckDB 视图暴露：`bronze.*`、`silver.*`、`silver.quarantine_*`、`gold.*`。全量模式下的 `ingest` 与每次 `transform`、`gold` 各自重建 `data/warehouse/{bronze,silver,gold}/` 下的 Parquet 目录并通过 `CREATE OR REPLACE VIEW` 刷新视图；增量或回填模式下的 `ingest` 仅新增或替换目标日期的 Bronze Parquet 分区、刷新维度表并按日期维护 `parse_errors.parquet`。增量 `transform`/`gold` 只替换受影响的落地日期或业务日期/队列分区文件，视图通过 glob 重新注册；旧版单文件 Silver/Gold 布局仍可只读兼容，首次增量写入会回退一次全量重建以升级布局。这些操作都不会删除 `warehouse.duckdb` 或 `ops` schema，因此 `ops.pipeline_runs`、`ops.ingest_watermarks`、`ops.pending_changes` 与 `ops.stage_modes` 跨目录重建保留。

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

- 4 张 Gold 表各对应 `sql/gold/` 下一个 SQL 文件：`daily_metrics`、`funnel_daily`、`retention_cohort`、`hourly_metrics`。`datapulse gold` 重建 Gold Parquet 并把它们注册为 `gold.*` 视图，可独立于上游重跑。Gold SQL 是唯一口径来源：增量模式通过向基础 Silver 读取注入日期谓词复用同一 SQL，不复制第二套指标逻辑。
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
- **编排集成与边界**：`datapulse run --incremental` 将增量标志传入 `run_pipeline`，`datapulse backfill --start-date ... --end-date ...` 以回填模式串联运行 `ingest → transform → gold → quality`，四阶段继续共享同一 `run_id` 写入 `ops.pipeline_runs` 并失败即停。增量与回填模式下 transform/gold 走增量刷新；默认 `datapulse run` 仍为全量重建。端到端增量设计见 3.11 与 [ADR 0002](ADR/0002-incremental-silver-gold.md)。

### 3.11 端到端增量刷新（Silver/Gold 增量模型）

- **变更队列**：`ops.pending_changes(stage, dataset, partition_value, recorded_at)` 保存在 `warehouse.duckdb`。ingest 成功后为 transform 写入新增/替换的 `events`/`orders` `landing_date`（全量 ingest 写 `('*','*')` 要求下游全量重建）；transform 成功后写出受影响的 Gold 业务日期/队列标记；gold 消费后清理。只有输出文件成功提交后才清理，失败保留待处理记录以支持重跑修复。`ops.stage_modes` 记录最近一次 stage 模式，供 CLI 默认选择增量或全量。
- **Silver 分区与依赖闭包**：Silver events/orders 及隔离区按 `landing_date` 分区，维度小表全量重建。transform 增量先以变更落地日期为种子，再合并：维度键集合变化所影响的 orders/events 落地分区；订单合法 `order_id` 集合对称差所影响的事件落地分区；以及按主键向更晚落地分区传播的重复键闭包。对每个脏落地分区，评分与去重针对“脏分区行 + 同主键在所有落地分区的行”执行与全量相同的契约 SQL 和 `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY landing_date, source_file, line_no)`，只写出该落地分区的合法行与隔离区（无效、重复、解析失败）。替换文件前先备份旧文件，失败回滚并恢复视图。
- **Gold 刷新**：`daily_metrics` 受影响日期 = 旧/新 Silver 行的 `event_date ∪ order_date ∪ paid_date`；`funnel_daily` = `event_date`；`hourly_metrics` = `event_date ∪ paid_date`。迟到事件不设硬编码窗口：落地分区重算后，旧/新行的真实业务日期全部进入受影响集合（生成器当前注入 1–3 天迟到，因此会自然覆盖目标落地日及更早 1–3 天）。Gold SQL 通过向 `FROM silver.events` / `FROM silver.orders` 注入日期谓词执行，只写受影响日期分区；日期消失时删除旧分区。`retention_cohort` 的首购队列与最大支付日依赖全量支付订单：只要订单 Silver 分区被重算就执行完整 retention SQL，再按 `cohort_date` 与已有文件逐行比较，只写变化队列并删除过期队列文件。
- **无变更 no-op**：transform 无待处理行时返回 `mode='incremental', noop=True`，不重写 Silver；gold 无待处理行同理。`ops.pipeline_runs` 中阶段仍为 `status='success'`，摘要保留 `mode`/`noop` 及重写分区列表；quality 阶段仍执行。默认 `datapulse run` 全量路径不使用增量标志。
- **回填与兼容性**：`datapulse backfill` 先替换目标落地日期区间的 Bronze（两个 source 都按区间替换，因此区间内 events/orders 落地分区都会进入 Silver 脏集合），下游 Gold 再按实际旧/新业务日期刷新；目标窗口之外的分区不重写。视图名、列与质量契约引用保持 `silver.*` / `gold.*` 不变；旧单文件布局可读，首次增量写入会回退全量重建。边界与风险（retention 全局计算、维度小表全量刷新、依赖闭包保守、无 CDC/upsert、文件级提交非事务、失败重试/调度未实现）详见 ADR 0002。

## 4. 当前测试覆盖

- 生成器：分区与 manifest、全部脏数据类型注入、零注入纯净模式、固定 seed 可复现、非法参数拒绝。
- 质量引擎：7 类行级/数据集级规则的正反例、`min_rows`、`warn` 语义、缺失关系、合约加载校验、报告输出。
- 端到端：`generate → ingest → transform → gold → quality` 的精确对账、迟到标记、只保留合法行、重复重建结果一致、CLI 全流程、篡改 Silver 后门禁失败。
- 编排与运行元数据：`datapulse run` 成功路径与四阶段共享 `run_id`、阶段异常即时阻断、质量门禁阻断与 `warn` 放行、单阶段 CLI 与非管道命令行为区分、重复运行无主键冲突且数值稳定（`tests/test_pipeline_run.py`）。
- 增量摄取与回填：`ops.ingest_watermarks` 建表与抗目录重建、增量分区过滤与幂等 no-op、跨源异步到达、增量结果与完整全量重建等价、历史回填不退水位线与 `parse_errors` 按日期防重、非法参数拒绝与中途中止无副作用、`datapulse ingest --incremental` / `run --incremental` / `backfill` 成功与失败路径（`tests/test_incremental.py`）。
- 端到端增量（`tests/test_incremental_end_to_end.py`）：无新分区时 Silver/Gold 文件 mtime 不变、transform/gold no-op 与 CLI/`ops.pipeline_runs` 元数据及质量状态；events/orders 异步到达后事件重新校验；最终 Silver events/orders、隔离区与 4 张 Gold 表同全量重建逐行一致；回填只改目标窗口且重复执行幂等；维度新增用户后历史孤儿行重新校验；跨落地分区重复投递保留最早记录且不重复计数。
- Gold：每日/漏斗/留存/小时指标与独立 SQL 重算逐项对账；形成 107 项质量检查（4 张 Silver + 4 张 Gold）。
- 看板：AppTest 渲染核心指标、日期筛选、缺失数据库错误提示；当前共 61 个测试。

## 5. 已知边界（会被面试官追问，提前准备）

1. **增量不是 CDC/upsert，且 retention 只做增量写回**：Silver/Gold 已按落地日/业务日（留存按队列）分区刷新，去重仍是最早落地记录胜出；`retention_cohort` 每次订单变化完整计算 SQL 后按队列对比只重写变化文件；维度小表仍全量刷新；依赖闭包保守时可能多重写分区；旧单文件布局首次增量会回退全量重建。默认 `datapulse run` 全量路径保留，详见 [ADR 0002](ADR/0002-incremental-silver-gold.md)。
2. 质量引擎是行级规则 + `min_rows`；Gold 指标对账目前通过测试独立重算验证，尚未做成通用质量规则。新鲜度、行数异常与通用跨表对账在 M3 后续扩展。
3. 隔离区保留业务列与原因，只有解析失败的行保留 `raw_line`；不是完整的原始字节重放系统。
4. 仍是单机 DuckDB；千万级/流式扩展在 M4 用 Spark/Flink 对比并记录基准。
5. M3 已补充 `datapulse run` / `backfill` CLI 串联执行、端到端增量刷新与 GitHub Actions CI 工作流（`ruff check .` + `pytest`）；CI 已在 GitHub Actions 远端运行通过。失败重试、Prefect/Dagster 调度、告警通知与容器部署仍在后续范围。
6. 漏斗按 `event_date + session_id` 定义；如果真实业务会话跨越午夜，需要先定义会话归属日（如按会话开始日或最晚事件日）并在 Silver 中派生 `session_date`，当前合成数据保证会话不跨天并有测试断言。
7. Gold 留存为购买队列留存；没有活跃留存或登录留存，也未处理多商品订单、退款与币种。
