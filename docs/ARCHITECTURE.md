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

所有 Parquet 文件由 DuckDB 视图暴露：`bronze.*`、`silver.*`、`silver.quarantine_*`、`gold.*`。每个命令都会重建自己的输出目录并通过 `CREATE OR REPLACE VIEW` 刷新视图，因此本地重复执行结果是确定的。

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

## 4. 当前测试覆盖

- 生成器：分区与 manifest、全部脏数据类型注入、零注入纯净模式、固定 seed 可复现、非法参数拒绝。
- 质量引擎：7 类行级/数据集级规则的正反例、`min_rows`、`warn` 语义、缺失关系、合约加载校验、报告输出。
- 端到端：`generate → ingest → transform → gold → quality` 的精确对账、迟到标记、只保留合法行、重复重建结果一致、CLI 全流程、篡改 Silver 后门禁失败。
- Gold：每日/漏斗/留存/小时指标与独立 SQL 重算逐项对账；形成 107 项质量检查（4 张 Silver + 4 张 Gold）。
- 看板：AppTest 渲染核心指标、日期筛选、缺失数据库错误提示；当前共 40 个测试。

## 5. 已知边界（会被面试官追问，提前准备）

1. MVP 采用**全量重建**而非增量；M3 会引入批次/水位线/回填与运行元数据。
2. 质量引擎是行级规则 + `min_rows`；Gold 指标对账目前通过测试独立重算验证，尚未做成通用质量规则。新鲜度、行数异常与通用跨表对账在 M3 扩展。
3. 隔离区保留业务列与原因，只有解析失败的行保留 `raw_line`；不是完整的原始字节重放系统。
4. 仍是单机 DuckDB；千万级/流式扩展在 M4 用 Spark/Flink 对比并记录基准。
5. 没有调度、告警通知与部署；当前通过 CLI 顺序执行，M3 引入 Prefect/Dagster 与 CI。
6. 漏斗按 `event_date + session_id` 定义；如果真实业务会话跨越午夜，需要先定义会话归属日（如按会话开始日或最晚事件日）并在 Silver 中派生 `session_date`，当前合成数据保证会话不跨天并有测试断言。
7. Gold 留存为购买队列留存；没有活跃留存或登录留存，也未处理多商品订单、退款与币种。
