# DataPulse 架构与关键设计

## 1. 链路总览

![DataPulse 数据管道架构](images/architecture.svg)

*DataPulse 完整数据流、增量作用域、运维元数据与能力边界。矢量原图：[architecture.svg](images/architecture.svg)；2× 位图：[architecture.png](images/architecture.png)；可编辑 Mermaid 源码：[diagrams/architecture.mmd](diagrams/architecture.mmd)。*

读图要点：

- `ingest` 只把非法 JSON / CSV 行放入 `parse_errors.parquet`，其余字段原样（字符串）写入 Bronze；`transform` 负责 `TRY_CAST` 类型化、契约逐行打标与按主键确定性去重，合法行写入 Silver，不合格行与重复行写入 Quarantine。
- **端到端增量 / 回填已贯通 Landing → Bronze → Silver → Gold**：默认 `datapulse run` 仍走全量重建作为兜底/回滚入口；`datapulse run --incremental` 仅处理 `dt > 水位线` 的 Landing 分区，并通过 `ops.pending_changes` 只重算受影响的 Silver 落地分区与 Gold 业务日期/队列分区（无新增分区时三阶段均为严格幂等 `no-op`）；`datapulse backfill` 替换指定落地日期区间的 Bronze 分区并增量刷新下游受影响窗口，水位线只进不退。边界包括：`retention_cohort` 全局计算后按队列逐行对比写回、维度小表全量刷新、不做 CDC/upsert、文件级 staged 提交非跨文件事务（详见 [ADR 0002](ADR/0002-incremental-silver-gold.md)）。
- **运维、重试与本地编排**：`warehouse.duckdb` 的 `ops` schema 持久保存 5 张元数据表（`ops.pipeline_runs`、`ops.ingest_watermarks`、`ops.pending_changes`、`ops.stage_modes`、`ops.pipeline_retries`），跨 Parquet 目录重建保留。`datapulse runs` 只读查询历史与水位线；`datapulse retry` 以新 `run_id` 从失败（或更早）阶段重试并记录血缘、被跳过阶段不写假成功；Dagster 1.13 提供本地 4-op 编排（共享 `run_id`、写 `ops.pipeline_runs`、失败即停；但**只有 `ingest_op` 传递 `settings.incremental`，`transform_op` / `gold_op` 仍调用默认全量**）。
- `quality` 用同一份 YAML 契约独立复核 4 张 Silver + 4 张 Gold 表（7 天参考运行与 10M 规模基准均为 8 张表 / 107 项检查全部 PASS）；增量 no-op 后质量门禁仍会执行；`severity: error` 失败时退出码为 1，串联运行与 Dagster 均记为 `failed` 并立即停止。
- Streamlit 看板只读 `gold.*` 与 `quality_report.json`，不直接读取 Silver 或 Landing。
- 图中 **Roadmap 区域**只列真正尚未实现的规划项：Prefect、Spark / Flink / Kafka（Redpanda）流式与流批对比、远程定时调度 / 告警 / 容器与云端部署、CDC / upsert 冲突合并、1 亿级 / 云端基准、带旁白完整录屏与作者验收。

Mermaid 版本（GitHub 可直接渲染，源文件：[diagrams/architecture.mmd](diagrams/architecture.mmd)）：

```mermaid
%% DataPulse architecture — canonical Mermaid source, aligned with docs/images/architecture.svg
%% End-to-end incremental & backfill spans Landing -> Bronze -> Silver -> Gold
%% (default `datapulse run` stays full rebuild; retention_cohort recomputes globally
%% then diffs by cohort; dimension tables refresh in full; not CDC/upsert).
%% Dagster local orchestration passes settings.incremental to ingest_op only;
%% transform_op / gold_op still run full rebuilds.
%% Prefect / Spark / Flink / Kafka / remote scheduling / CDC upsert / 100M / cloud
%% remain unimplemented roadmap items.
flowchart LR
    subgraph SRC["合成数据源 · datapulse generate"]
        direction TB
        GEN["events JSONL · orders CSV<br/>users / products CSV · _manifest.json<br/>7 天参考运行：39,379 事件 · 772 订单"]
    end

    subgraph E2E["端到端增量 / 回填作用域（Landing → Bronze → Silver → Gold；默认 run 仍全量，无变更 no-op，非 CDC）"]
        direction LR
        L["Landing<br/>data/raw/ · events / orders 按 dt=YYYY-MM-DD 分区<br/>users / products CSV · _manifest.json"]
        I["ingest<br/>容错解析 · 全量 / dt&gt;水位线增量 / 日期回填"]
        B["Bronze<br/>events / orders（字符串 Parquet）<br/>users / products（维表全量）· parse_errors.parquet"]
        T["transform<br/>TRY_CAST · 契约逐行打标 · 最早落地去重<br/>增量闭包：维表 / 有效订单 / 跨分区重复"]
        S["Silver<br/>events / orders（按 landing_date 分区）<br/>users / products（小表全量）· 旧单文件只读"]
        Q["Quarantine（按 landing_date 分区）<br/>业务校验失败 · 重复行 · 解析失败<br/>reasons；仅解析失败保留 raw_line"]
        G["Gold · 4 张指标集市表（sql/gold/*.sql）<br/>daily_metrics / funnel_daily / hourly_metrics（按业务 date 分区）<br/>retention_cohort（全局计算后按 cohort_date 对比写回）"]
    end

    subgraph GOV["契约、质量门禁与运维元数据"]
        direction TB
        C["contracts/*.yaml（8 份）<br/>4 Silver + 4 Gold · 同一来源两处复用"]
        QG["datapulse quality · 质量门禁<br/>8 张表 / 107 项检查 · 增量 no-op 后仍复核<br/>error → 退出码 1；warn 仅记录"]
        R["quality_report.json / .md"]
        OPS["warehouse.duckdb · ops schema（跨目录重建保留）<br/>ops.pipeline_runs · ops.ingest_watermarks<br/>ops.pending_changes · ops.stage_modes · ops.pipeline_retries"]
    end

    subgraph ORC["编排、历史查询与失败重试"]
        direction TB
        CLI["CLI 编排与运维<br/>datapulse run（全量）/ run --incremental / backfill<br/>datapulse runs（只读历史与水位线 / --json）<br/>datapulse retry（新 run_id · 跳过阶段不记假成功 · 不恢复历史路径/模式）"]
        DAG["Dagster 1.13 本地 4-op 编排<br/>datapulse dagster / dagster dev -f ...<br/>4-op 共享 run_id · 写 ops.pipeline_runs · 失败即停<br/>边界：仅 ingest_op 透传 incremental，transform/gold 仍全量"]
    end

    subgraph BENCH["M4 单机规模基准（已实测 · 全量模式 · 107/107 PASS）"]
        direction TB
        BM["benchmarks/benchmark_pipeline.py（30 天 · seed=42）<br/>100k: 5.16s 管道 / 421 MiB · 1M: 14.02s / 814 MiB<br/>10M（10,005,023 有效事件）: 115.47s 管道 · 197.83s 总 · 3.39 GiB RSS"]
    end

    UI["Streamlit 驾驶舱<br/>只读 gold.* 与 quality_report.json<br/>不直接读 Silver / Landing"]

    subgraph ROADMAP["ROADMAP · 尚未实现"]
        direction TB
        RM["Prefect · Spark / Flink / Kafka 流式 · 远程调度/告警/容器<br/>CDC upsert · 1 亿级 / 云端基准 · 带旁白录屏与作者验收"]
    end

    GEN --> L
    L --> I --> B --> T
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
    I -.->|run / 水位线 / pending| OPS
    T -.->|run / pending / mode| OPS
    G -.->|run / pending / mode| OPS
    QG -.->|run 元数据| OPS
    CLI -.->|编排 / 查询 / 重试血缘| OPS
    DAG -.->|4-op 共享 run_id| OPS

    classDef source fill:#f1f5f9,stroke:#64748b,color:#0f172a
    classDef landing fill:#ccfbf1,stroke:#0d9488,color:#134e4a
    classDef bronze fill:#fef3c7,stroke:#b45309,color:#78350f
    classDef silver fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a
    classDef quarantine fill:#fee2e2,stroke:#b91c1c,color:#7f1d1d
    classDef gold fill:#ede9fe,stroke:#6d28d9,color:#4c1d95
    classDef quality fill:#d1fae5,stroke:#047857,color:#064e3b
    classDef ui fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef ops fill:#f3e8ff,stroke:#7c3aed,color:#4c1d95
    classDef cmd fill:#eef2ff,stroke:#4f46e5,color:#312e81
    classDef bench fill:#f0f9ff,stroke:#0284c7,color:#0c4a6e
    classDef roadmap fill:#f8fafc,stroke:#94a3b8,stroke-dasharray:5 5,color:#475569

    class GEN source
    class L landing
    class I,T,CLI,DAG cmd
    class B bronze
    class S silver
    class Q quarantine
    class G gold
    class C,QG,R quality
    class UI ui
    class OPS ops
    class BM bench
    class RM roadmap
```

## 2. 分层职责

| 层 | 位置 | 存什么 | 不做什么 |
| --- | --- | --- | --- |
| Landing | `data/raw/` | 原始 JSONL/CSV + 生成 `_manifest.json` | 不做解析或清洗 |
| Bronze | `data/warehouse/bronze/` | 可解析的原始内容（统一为字符串）+ 落地日期、来源文件、行号、入库时间；非法行进入 `parse_errors.parquet` | 不做业务规则判断 |
| Silver | `data/warehouse/silver/` | 类型化、通过契约校验、按主键去重后的事实与维度；事实按 `landing_date` 分区，维度为小表文件，带迟到标记与自然日派生列 | 不做业务聚合 |
| Quarantine | `data/warehouse/silver/quarantine/` | 未通过校验 / 重复 / 解析失败的行 + `reasons`，按 `landing_date` 分区；仅解析失败保留 `raw_line` | 不参与业务指标 |
| Gold | `data/warehouse/gold/` | 按统一口径聚合的 4 张指标表（SQL 模型见 `sql/gold/`）；`daily_metrics` / `funnel_daily` / `hourly_metrics` 按业务 `date` 分区，`retention_cohort` 按 `cohort_date` 分区 | 不直接读取 Landing；不复制第二套口径 SQL |
| 看板 | Streamlit 运行时（`src/datapulse/dashboard/app.py`） | 只读 `gold.*` 指标表 + `quality_report.json` | 不直接读取 Silver / Landing |
| 报告 | `data/reports/quality/` | 机器可读 JSON 与人工可读 Markdown | 不是数据源 |
| 运维元数据与状态 | `data/warehouse.duckdb`（`ops.pipeline_runs`、`ops.ingest_watermarks`、`ops.pending_changes`、`ops.stage_modes`、`ops.pipeline_retries`） | 每次管道与单阶段运行的 `run_id`、状态、UTC 起止、耗时、摘要 JSON 与错误；`events` / `orders` 的 `landing_date` 水位线；跨阶段待处理的脏分区 / 业务日期队列；最近阶段模式；失败重试血缘 | 不参与业务聚合；不存放在 Parquet 目录 |

所有 Parquet 文件由 DuckDB 视图暴露：`bronze.*`、`silver.*`、`silver.quarantine_*`、`gold.*`。全量模式下的 `ingest`、`transform`、`gold` 各自重建 `data/warehouse/{bronze,silver,gold}/` 下的 Parquet 目录并经 `CREATE OR REPLACE VIEW` 刷新视图；增量或回填模式下，各阶段仅写入或替换受影响的日期/队列分区文件（并在非 no-op 时刷新维度小表及按 `(source, landing_date)` 维护 `parse_errors.parquet`），未受影响分区文件保持不变。旧版单文件 Silver/Gold 布局仍可只读兼容，首次增量写入会自动回退一次全量重建以升级到分区布局。上述目录重建或分区替换都不会删除 `warehouse.duckdb` 或 `ops` schema，因此 5 张 `ops.*` 元数据表在重建后完整保留。

## 3. 关键设计决策

### 3.1 容错解析前置，类型转换后置

- **问题**：脏数据可能不是合法 JSON，或字段值无法转成目标类型；一条坏记录不应让整个批次失败。
- **选择**：`ingest` 逐行解析 JSONL，只把非法 JSON / 非对象送入 `parse_errors`；其余原样写入 Bronze。`transform` 用 `TRY_CAST` 把字符串转为目标类型，解析失败变成 NULL，再由 `not_null` 等规则拦截并隔离。
- **收益**：可恢复、可审计；解析层与业务校验层职责清晰。

### 3.2 区分落地日期与事件日期，迟到事件不丢

- **问题**：事件可能在发生后 1–3 天才到达；如果按落地日期聚合，GMV / 漏斗会错位。
- **选择**：Landing / Bronze / Silver 均按 `landing_date` 分区；Silver 在 `Asia/Shanghai` 时区下计算 `event_date` / `order_date` / `paid_date`，并派生 `is_late = event_date < landing_date`。迟到事件仍进入 Silver。生成器按**会话整体**注入迟到（仅非转化会话，整组事件一起前移 1–3 天），避免人为制造跨天会话；转化会话不迁移，保持 `order_paid` 与 `orders.paid_at` 一致。
- **校验**：`event_date` 不得晚于 `landing_date`（拦截未来时间脏数据）；收入 / 漏斗指标在 Gold 层按业务自然日归属。

### 3.3 去重采用“最早落地记录胜出”

- **问题**：重复投递、客户端重试可能产生多条相同主键记录；不同输入顺序会导致结果漂移。
- **选择**：按主键分区，`ROW_NUMBER() OVER (PARTITION BY pk ORDER BY landing_date, source_file, line_no)` 取第一条；被淘汰的行以 `duplicate_event_id` / `duplicate_order_id` 进入隔离区。
- **收益**：相同输入重跑结果一致；重复数量可对账而不是静默消失。
- **边界**：如果同一主键的两条记录内容不同（真正的冲突更新），当前仍保留最早到达者，不实现基于更新时间的 upsert / CDC 合并。

### 3.4 所有拒绝都可解释、可对账

每个被隔离的行都携带 `reasons`（失败检查名列表，重复 / 解析失败用专门原因）。测试使用生成器 `_manifest.json` 精确断言：

```text
Landing 原始行数 = Bronze 可解析行数 + parse_errors 行数
Landing 原始行数 = Silver 行数 + Quarantine 行数
Quarantine = 业务校验失败 + 重复移除 + 解析失败
```

7 天参考运行（`seed=42`，`--end-date 2026-12-28`）实际结果：

| 表 | 原始 | Silver | Quarantine | 构成 |
| --- | ---: | ---: | ---: | --- |
| events | 39,379 | 38,905 | 474 | 76 业务失败 + 388 重复 + 10 非法 JSON |
| orders | 772 | 759 | 13 | 6 业务失败 + 7 重复 |

其中 389 条迟到事件（来自非转化会话）全部保留在 Silver 并标记为 `is_late=true`；Gold 产出 `daily_metrics` 10 行、`funnel_daily` 50 行、`retention_cohort` 28 行、`hourly_metrics` 190 行，全量 GMV ¥389,477.62、支付订单 676 笔。

### 3.5 契约是“隔离条件”和“最终复核”的同一来源

- `contracts/*.yaml`（4 份 Silver + 4 份 Gold）同时驱动 Silver 的逐行打标与 `datapulse quality` 的独立复核，避免转换逻辑和校验规则各写一套导致漂移。
- 行级规则编译成 SQL 布尔表达式（违规 = TRUE）；每行聚合出 `_dq_reasons`。`unique` 由确定性去重负责，`min_rows` 在 quality 阶段单独检查。
- `severity: error` 的失败使命令以退出码 1 结束；`warn` 仅记录不阻断。

### 3.6 本地优先、时区显式

- DuckDB + Parquet 让 Windows / Linux 开发机无需 Docker 即可完整演示。
- 会话时区显式设为 `Asia/Shanghai`，并在 Windows 上依赖 `tzdata`；SQL 中用 `AT TIME ZONE` 显式换算时区后再取日期，避免依赖宿主机时区。

### 3.7 Gold 层用独立 SQL 模型表达指标口径

- 4 张 Gold 表各对应 `sql/gold/` 下一个 SQL 文件：`daily_metrics`、`funnel_daily`、`retention_cohort`、`hourly_metrics`。Gold SQL 是唯一口径来源：全量模式全表输出并按业务日期 / 队列落盘；增量模式向基础 `FROM silver.events` / `FROM silver.orders` 注入日期谓词复用同一 SQL，不复制第二套指标逻辑。
- 收入按 `paid_date` 归属，流量与漏斗按 `event_date` 归属；只统计已支付订单，取消单只进入创建 / 取消口径。完整定义与边界见 [METRICS.md](METRICS.md)。
- 漏斗用会话级严格顺序，避免用户级重复计数；留存采用“数据窗口内首次支付日”队列复购留存，仅输出可观测的 D0–D7 偏移。

### 3.8 看板只读 Gold，质量状态来自同一份门禁报告

- Streamlit 看板只查询 `gold.*` 与 `data/reports/quality/quality_report.json`，不直接依赖 Silver 或 Landing。
- 侧栏支持按业务日期筛选，默认从首个有订单日开始（可扩展查看迟到会话归属日）；图表使用 Altair，包含 GMV 趋势、会话漏斗、队列留存热力图与分时流量成交，底部提供日指标明细与 CSV 导出。
- 看板通过 `streamlit.testing.v1.AppTest` 做自动化测试；静态截图与 10 帧演示 GIF 均由本机 Playwright 驱动无头浏览器采集真实运行界面生成。

### 3.9 运行元数据与串联编排（`ops.pipeline_runs` 与 `datapulse run`）

- `ops.pipeline_runs` 保存在 `warehouse.duckdb` 的 `ops` schema 中，主键为 `(run_id, stage)`，记录 `status`（`success` / `failed`）、UTC 起止时间、`duration_ms`、`summary_json` 与 `error`；`run_id` 为 UTC 时间戳 + 随机 UUID 前缀。
- `src/datapulse/runs.py` 提供共享的 `execute_stage_sequence` 与 `run_pipeline`：按 `ingest → transform → gold → quality` 顺序执行并共享 `run_id`；任一阶段抛异常或 `quality` 门禁失败时立即记为 `failed`（保留 `summary_json` 报告摘要）并停止后续阶段，CLI 以退出码 `1` 退出。
- 单阶段命令 `ingest`、`transform`、`gold`、`quality` 各自生成独立 `run_id` 写入一条阶段记录；`generate`、`version`、`dashboard`、`runs` 不写入运行元数据。

### 3.10 Landing → Bronze 增量摄取、水位线与日期范围回填

- `ops.ingest_watermarks` 按 `source`（`events` / `orders`）维护 `landing_date` 粒度水位线，跨目录重建保留。
- `ingest_landing` 支持全量（默认）、增量（`--incremental`）和日期范围回填（`--start-date` + `--end-date`）；增量与日期范围互斥，日期参数必须成对且 `start_date <= end_date`，非法参数在触盘前以 `ValueError` / 退出码 1 拒绝。
- 阶段化提交：先将 Parquet 产出写入临时暂存目录，全部成功后再切换 / `os.replace` 替换至 `bronze/`、刷新视图并更新水位线；非 no-op 增量 / 回填会刷新 `users` / `products` 维度表，并按 `(source, landing_date)` 替换已处理日期的 `parse_errors.parquet`。回填历史日期不降低水位线。

### 3.11 端到端增量刷新（Silver / Gold 增量模型）

端到端增量实现在 `src/datapulse/{changes,ingest,transform,gold,runs,cli}.py`，完整决策记录见 [ADR 0002](ADR/0002-incremental-silver-gold.md)：

- **变更队列与模式记忆**：`ops.pending_changes(stage, dataset, partition_value, recorded_at)` 传递跨阶段脏分区与受影响业务日期；仅在下游文件提交并刷新视图后清理，失败时保留以支持重跑修复。`ops.stage_modes` 记录最近一次成功 stage 模式，供手动调用 `datapulse transform` / `gold` 未传参时默认延续增量或全量；也可显式指定 `--incremental` 或 `--full`。
- **Silver 落地日分区 + 依赖闭包**：Silver 事实表与隔离区按 `landing_date` 分区（维度小表全量刷新）。增量 `transform` 从待处理落地日期出发，依次扩展：（1）维度 `user_id` / `product_id` 键集合变化反查受影响的历史订单与事件落地分区；（2）订单合法 `order_id` 集合对称差反查受影响的事件落地分区；（3）按主键向更晚落地分区传播的跨分区重复键闭包。每个脏分区与全量使用相同的契约 SQL 和全局 `ROW_NUMBER()` 去重排序，再通过临时目录 + 旧文件备份回滚提交。
- **Gold 业务日期 / 队列分区刷新**：`daily_metrics`、`funnel_daily`、`hourly_metrics` 按旧 / 新 Silver 行的真实业务日期并集（自然覆盖迟到事件对应的更早业务日，无硬编码窗口）注入日期谓词局部重算并替换分区（日期消失则删旧分区）。`retention_cohort` 因首购日与最大可观测支付日依赖全量支付订单，在订单分区重算时完整执行 SQL，再按 `cohort_date` 与现有分区逐行比较，仅写回变化队列并删除过期队列。
- **无变更 no-op 与默认全量**：无新增或回填 Landing 分区时，`datapulse run --incremental` 中 `ingest` / `transform` / `gold` 均返回 `mode='incremental', noop=True`、`status='success'`，不重写任何 Parquet 文件，`quality` 仍执行复核。默认 `datapulse run` 保持全量重建。旧版单文件 Silver / Gold 布局只读兼容，首次增量写入自动回退全量重建升级。

### 3.12 运行历史查询、失败重试与 Dagster 本地编排

- **只读历史查询（`src/datapulse/history.py` / `datapulse runs`）**：
  - 全程以 DuckDB `read_only=True` 打开数据库，并在查询前校验文件存在与过滤参数合法性，**绝不创建或修改数据库文件**。
  - 支持 `--run-id`、`--stage`、`--status`、`--limit`（按 `run_id` 分组后的最近运行数）与 `--json` 机器可读输出；合并展示 `ops.pipeline_runs`、`ops.ingest_watermarks` 及重试血缘字段。
- **失败重试（`src/datapulse/retry.py` / `datapulse retry`）**：
  - 仅允许重试存在失败阶段的 `run_id`（拒绝未知或全成功运行）；默认从最早失败阶段重启，支持 `--from-stage` 回退到更早阶段，禁止晚于失败阶段。
  - 每次重试分配**新的 `run_id`**，沿用 `execute_stage_sequence` 的失败即停语义；被跳过的上游阶段**不执行、不写入假成功记录**。
  - 重试血缘同时持久化在 `ops.pipeline_retries(run_id, retry_of, from_stage, source_failed_stage, created_at)` 与已执行阶段的 `summary_json` 中，不破坏既有 `ops.pipeline_runs` 表结构。
  - **边界**：`ops.pipeline_runs` 不持久化历史命令行路径参数或原始 ingest 模式，因此 `datapulse retry` **不自动恢复历史路径与 ingest 模式**；调用方需传入对应路径（默认同标准路径），若从 `ingest` 重试则以全量模式执行，后续 `transform` / `gold` 也走默认全量阶段。
- **Dagster 1.13 本地 4-op 编排（`src/datapulse/orchestration/dagster_job.py`）**：
  - 作为可选依赖 `.[orchestration]` 集成，提供 `ingest_op → transform_op → gold_op → quality_op` 四个可观测 op 与 `datapulse_job` / `defs`，通过 `PipelineSettings` 资源注入路径与配置。
  - 四个 op 直接复用 `run_ingest_stage` / `run_transform_stage` / `run_gold_stage` / `run_quality_stage`，共享同一个 Dagster `run_id` 写入 `ops.pipeline_runs`，向 Dagster 附加结构化输出元数据；任一阶段失败（包括 `quality` 阻断门禁失败）即抛出异常，Dagster 标记失败并跳过全部下游 op。
  - 支持三种本地运行方式：`datapulse dagster`（进程内执行）、`python -m datapulse.orchestration.dagster_job` 与 `dagster dev -f src/datapulse/orchestration/dagster_job.py`（本地 Dagster UI）。
  - **特别边界（增量作用域）**：当前实现中**只有 `ingest_op` 将 `settings.incremental` 传递给 `run_ingest_stage`；`transform_op` 与 `gold_op` 仍调用默认全量阶段**（未透传 `incremental=True`）。因此 Dagster 路径提供本地 4-op 编排、共享 `run_id`、元数据记录与失败即停，**不作为端到端增量路径**；端到端增量请走 `datapulse run --incremental` 或 `datapulse backfill`。此外仅支持本地运行，不含远程调度、告警或容器部署。

### 3.13 单机规模基准与瓶颈特征（M4 已实测）

`benchmarks/benchmark_pipeline.py` 与 `src/datapulse/benchmarking.py` 复用 `generate_dataset` 与 `datapulse.runs` 的四个阶段函数，配合 `psutil` 50 ms 后台线程采样进程 RSS，已在本地单机完成 10 万 / 100 万（各 3 次重复中位数）/ 1000 万（单次）实测（30 天、`seed=42`、全量模式）：

| 目标规模 | 实际有效事件 | 四阶段管道耗时 | 含生成总耗时 | 峰值 RSS | 工作区磁盘 | 质量门禁 |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100k | 99,884 | 5.159 s | 6.543 s | 420.9 MiB | 31.4 MiB | 107/107 PASS |
| 1M | 1,001,187 | 14.021 s | 22.739 s | 814.0 MiB | 283.7 MiB | 107/107 PASS |
| 10M | 10,005,023 | 115.467 s | 197.825 s | 3.39 GiB（3,474.1 MiB） | 2.72 GiB | 107/107 PASS |

- **主要瓶颈**：10M 四阶段管道中 `ingest` 占 61.4%（70.95 s，Python 逐行 `json.loads` 与 Arrow 构表），`transform` 占 27.0%（31.20 s，也是全量去重窗口带来的 3.39 GiB RSS 峰值来源），`quality` 占 8.2%（9.53 s，多次扫描单表），`gold` 仅占 3.3%（3.80 s）。
- **压缩比**：10M 下原始 JSONL / CSV 占 2.38 GiB，Bronze + Silver + Gold Parquet 合计约 345.8 MiB（约 7.05× 压缩）。
- 完整实验环境、复现命令、结果证据（`benchmarks/results/`）与向 Spark / Flink 演进路线见 [BENCHMARKS.md](BENCHMARKS.md)。

## 4. 当前测试覆盖（86 个测试 / 11 个测试文件）

| 测试文件 | 覆盖范围 |
| --- | --- |
| `tests/test_smoke.py` | 包导入与基础 CLI 冒烟 |
| `tests/test_generate.py` | 分区与 `_manifest.json`、全类脏数据注入、零注入纯净模式、固定 seed 可复现、非法参数拒绝 |
| `tests/test_quality.py` | 7 类行级 / 数据集级规则正反例、`min_rows`、`warn` 语义、缺失关系、契约校验与报告输出 |
| `tests/test_pipeline.py` | `generate → ingest → transform → gold → quality` 精确对账、迟到标记、重复重建等价、CLI 全流程、篡改 Silver 后门禁失败 |
| `tests/test_gold.py` | 日汇总 / 漏斗 / 队列留存 / 小时指标与独立 SQL 重算逐项对账、107 项质量检查与会话不跨天断言 |
| `tests/test_dashboard.py` | Streamlit `AppTest` 渲染核心 KPI、日期筛选交互与缺失数据库错误提示 |
| `tests/test_pipeline_run.py` | `datapulse run` 共享 `run_id`、阶段异常即时阻断、质量门禁阻断与 `warn` 放行、单阶段 CLI 区分、重复运行无主键冲突 |
| `tests/test_incremental.py` | `ops.ingest_watermarks` 建表与抗目录重建、增量分区过滤与幂等 no-op、异步到达、全量等价、历史回填不退水位线与 `parse_errors` 防重、非法参数与中断无副作用 |
| `tests/test_incremental_end_to_end.py` | 无新分区时 Silver / Gold mtime 不变与 no-op、events / orders 异步到达重算、Silver / 隔离区 / Gold 同全量逐行等价、回填窗口隔离与幂等、维度新增反查历史孤儿行、跨分区重复投递最早胜出 |
| `tests/test_ops_and_dagster.py` | `datapulse runs` 只读不创建/不修改 DB 与过滤/`--json`/缺表容错；`datapulse retry` 从失败或更早阶段重试、拒绝全成功/晚于失败阶段、血缘持久化与二次失败阻断；Dagster 4-op 共享 `run_id`、失败即停、质量门禁失败转为 op 失败及 CLI 退出码 |
| `tests/test_benchmarking.py` | 基准纯函数单测：期望事件数、`sessions_per_day` 规划、非法输入拒绝、目录与 Parquet 统计、重复汇总与 Markdown 渲染 |

- **本地与 CI 状态**：本地 86 项 pytest 与 `ruff check .` 全部通过；`.github/workflows/ci.yml` 安装 `.[dev,dashboard,orchestration]` 后执行 `ruff check .` 与 `pytest`。此前 56 测试版本已在 GitHub Actions 远端通过；当前 86 测试版本尚未推送验证，推送后将自动触发远端 CI（实时状态见 README 徽章）。

## 5. 已知边界（面试高频追问，提前对齐）

1. **增量不是 CDC / upsert，且 `retention_cohort` 仅做到按队列增量写回**：去重始终是最早落地记录胜出；`retention_cohort` 在订单变化时完整计算 SQL 再按队列逐行比对写回；维度小表（`users` / `products`）非 no-op 时全量刷新；依赖闭包偏保守，可能重写比最小集合略多的分区；文件级 staged 替换加失败回滚不是跨文件事务；默认 `datapulse run` 仍保留全量重建兜底。详见 [ADR 0002](ADR/0002-incremental-silver-gold.md)。
2. **Dagster 本地编排增量边界**：`src/datapulse/orchestration/dagster_job.py` 中只有 `ingest_op` 传递 `settings.incremental`，`transform_op` / `gold_op` 仍调用默认全量阶段；不宣称 Dagster 路径支持端到端增量，也不含远程调度、告警或容器化部署。
3. **重试不恢复历史上下文**：`datapulse retry` 不会自动恢复原失败运行的路径参数或 `ingest` 模式（从 `ingest` 重试默认全量），也不为跳过的上游阶段伪造成功记录。
4. **质量引擎边界**：当前是行级规则 + `min_rows`，Gold 跨表对账由 pytest 独立重算保障，尚未抽象为通用声明式跨表对账、新鲜度或行数波动规则。
5. **隔离区不是完整字节重放系统**：仅解析失败行保留 `raw_line`，业务校验失败与重复行保留类型化业务列与 `reasons`。
6. **单机基准与分布式未实现项**：100k / 1M / 10M 基准均为本地单机合成数据实测；Prefect、Spark / Flink / Kafka（Redpanda）流式实现、流批一致性、1 亿级与云端性能/成本基准、告警通知与容器部署均尚未实现。
7. **业务口径边界**：漏斗按 `event_date + session_id` 定义（合成数据保证会话不跨午夜，真实业务跨午夜需先派生 `session_date`）；留存为购买队列复购留存，不含活跃/登录留存、多商品订单、退款与多币种。
