# DataPulse 路线图与个人节奏

> 适用对象：大数据专业，预计 2029 年或更晚毕业，每周可投入 10–20 小时。
> 原则：**不赶进度，不堆烂尾项目；实习前有能讲的深度，校招前有可验证的成果。**
>
> 当前进度（2026-12-28）：**M0–M3 已全部完成；M4 规模基准子项已完成，Spark / Flink / Docker / Kafka 流式待做；M5 展示材料已完成（可选旁白录屏与作者独立讲解自测待完成）**。M3 已实现 `ops.pipeline_runs` 运行元数据、`ops.ingest_watermarks` 水位线、Landing→Bronze 增量摄取与日期范围回填、`datapulse run` / `datapulse backfill` 串联、**M3c 端到端 Silver/Gold 增量刷新**（`ops.pending_changes`、`ops.stage_modes`，Silver 按落地日分区、Gold 按业务日/队列分区，无变更 no-op，默认 `datapulse run` 仍全量，见 [ADR 0002](ADR/0002-incremental-silver-gold.md)）、**M3d 运维与本地编排**（`datapulse runs` 运行历史只读查询、`datapulse retry` 与 `ops.pipeline_retries` 失败阶段重试、Dagster 1.13 本地 4-op 编排，其中 Dagster 仅本地执行且 `--incremental` 仅传递到 `ingest_op`，非端到端增量），以及 GitHub Actions CI 工作流（安装 `.[dev,dashboard,orchestration]`；此前 56 测试版本远端已通过，当前 86 测试 / 11 个测试文件与 `ruff` 已在本地通过，尚未推送，推送后由同一工作流验证，状态见 README 徽章）。M4 已完成 10 万 / 100 万 / 1000 万单机合成事件规模基准与瓶颈报告（全量重建路径，增量未单独基准，见 [BENCHMARKS.md](BENCHMARKS.md)）。M5 已完成架构图、真实看板 GIF、面试指南、演示脚本、中英文简历要点与作品集验收清单。

## 1. 岗位能力倒推

数据工程 / 数据开发岗位常见要求（校招/实习）：

- SQL 与数据建模：事实表、维度表、宽表、指标口径、窗口函数、查询优化。
- 大数据组件：Hadoop/Hive、Spark、Flink、Kafka、ClickHouse、调度工具。
- 编程：Python 熟练，Java/Scala 至少能读写；Linux、Shell、Git。
- 数据可靠性：质量校验、幂等、重跑、回填、监控告警、对账。
- 工程素养：测试、CI、文档、排障、清晰的取舍表达。

本项目先证明前两项中的 SQL/建模/可靠性/工程化，再向 Spark/Flink 与 Java/Scala 延伸。

## 2. 时间线（按 2029 年毕业，2028 年秋招倒排）

### 阶段 A：2026.12 – 2027.02（打底 + MVP）

- 项目：完成 DataPulse M0–M2，M3 启动。
- 学习：Python 进阶、SQL 窗口函数/CTE、Git、Linux 基础、数据建模（星型模型）。
- 产出：可运行 MVP、README、首次演示截图、学习笔记。

### 阶段 B：2027.03 – 2027.05（可靠性 + 第一次投递练手）

- 项目：完成 M3（编排/增量/幂等/CI），补性能基准。
- 学习：Spark 基础与 PySpark，Spark SQL 执行计划入门；Docker/WSL 基础。
- 投递：2027 暑期实习可尝试中小厂/数据标注分析类岗位练手。**不把 2027 实习当最终目标**，重点是面试反馈。

### 阶段 C：2027.06 – 2027.08（暑期集中）

- 项目：M4，引入 Redpanda/Kafka + PySpark/Flink 的流式模块；Docker Compose 一键环境。
- 学习：Java/Scala 二选一入门（推荐 Java，再按目标岗位学 Flink 或 Spark），并发、消息队列、状态与窗口。
- 产出：流批对比报告、更新版简历。

### 阶段 D：2027.09 – 2028.04（第二项目 + 深度 + 投递暑期实习）

- 项目：辅助项目 **LineageLens**（SQL 列级血缘与影响分析），或从 DataPulse 抽离的数据契约工具。
- 学习：Hive 数仓、Spark/Flink 调优、ClickHouse、操作系统/计算机网络/数据库面试基础；保持 LeetCode。
- 投递：**2028 暑期实习是重点**，2028 年 2–5 月集中投递。

### 阶段 E：2028.07 – 2028.10（秋招主战）

- 项目：冻结功能，整理架构图、演示视频、指标数据、面试问答。
- 投递：2028 年秋招（面向 2029 届）；复盘面试，补齐弱项。

### 阶段 F：2029（毕业冲刺）

- 春招补录、毕业设计、入职准备；持续维护项目。

> 如果你实际毕业时间与 2029 不同，告诉我，我会平移时间线。

## 3. DataPulse 里程碑

### M0 仓库与环境（已完成）

- 文档：README、项目章程、路线图。
- 环境：项目 venv、依赖、Git、.gitignore、许可证。
- 验收：可激活 venv 并导入包。

### M1 数据与质量底座（已完成）

- 合成数据生成器（事件 + 用户 + 商品，支持 seed/规模/脏数据比例）。
- Landing → Bronze → Silver：清洗、去重、迟到标记、隔离坏数据。
- YAML 数据契约引擎与质量报告。
- 验收：生成 7 天数据、跑完两层转换，测试证明脏数据被隔离且合格数据不丢。

### M2 指标集市与看板（已完成）

- Gold 层 SQL：日指标、转化漏斗、留存、小时趋势。
- 统一指标口径文档与对账测试。
- Streamlit 看板：KPI、趋势、漏斗、留存、质量面板。
- 验收：本地启动看板，截图入 README。

### M3 可靠性与工程化（已完成）

- [x] 运行元数据表 `ops.pipeline_runs`（在 `warehouse.duckdb` 记录 `run_id`、阶段、状态、UTC 起止时间、耗时、摘要 JSON 与错误，目录重建不清理）。
- [x] `datapulse run` 串联命令（依次执行 `ingest → transform → gold → quality`，共享 `run_id`，异常或质量门禁失败立即阻断并记录）。
- [x] 重复运行幂等与数值稳定验证（无主键冲突，重复执行结果一致）。
- [x] GitHub Actions CI 工作流（`push` / `pull_request` 安装 `.[dev,dashboard,orchestration]` 并运行 `ruff check .` 与 `pytest`；此前 56 测试版本在 GitHub Actions 远端已通过，当前 86 测试 / 11 个测试文件合并版本本地已通过、推送后由同一工作流验证，状态见 README 徽章）。
- [x] Landing → Bronze 增量摄取与水位线机制（`ops.ingest_watermarks` 按 `events` / `orders` 维护 `landing_date` 水位线，无新分区时幂等 no-op，并与全量重建等价）。
- [x] 日期范围回填与增量串联（`datapulse ingest --incremental` / `--start-date --end-date`、`datapulse run --incremental`、`datapulse backfill`，按日期维护 `parse_errors`、水位线只进不退且共享四阶段 `run_id`）。
- [x] 端到端 Silver / Gold 增量刷新（M3c）：`ops.pending_changes` 传递变更、`ops.stage_modes` 记录各阶段最近成功模式；Silver 按落地日期分区并处理维度/订单引用依赖与跨分区重复键闭包，只重写脏分区（维度小表全量刷新）；Gold 的 3 张日期集市按受影响业务日期重写，`retention_cohort` 全局计算后按队列逐行比较只写变化队列；无新分区时 `transform`/`gold` 为 no-op；支持 `transform`/`gold` `--incremental`/`--full` 及旧单文件布局只读兼容/首次增量自动回退全量；默认 `datapulse run` 仍保留全量重建，详见 [ADR 0002](ADR/0002-incremental-silver-gold.md)。
- [x] 运行历史只读查询与失败重试机制（M3d）：`datapulse runs`（支持 `--run-id`/`--stage`/`--status`/`--limit`/`--json`，只读不建库不改库）；`datapulse retry` 从失败阶段或更早阶段（`--from-stage`）起跑并生成新 `run_id`，通过 `ops.pipeline_retries` 与执行阶段 `summary_json` 记录血缘，跳过阶段不写假记录；边界：不自动恢复历史路径与原 ingest 模式，从 `ingest` 重试走全量模式。
- [x] 集成 Dagster 1.13 本地 4-op 编排（M3d）：可选依赖 `orchestration`（`dagster>=1.13`），支持 `datapulse dagster`、`python -m datapulse.orchestration.dagster_job` 与 `dagster dev -f src/datapulse/orchestration/dagster_job.py`；4 个 op 复用阶段函数、共享 `run_id`、写 `ops.pipeline_runs`、失败即停；边界：仅本地编排，无 Prefect、无远程调度/告警/容器，且仅 `ingest_op` 传递 `settings.incremental`，`transform_op`/`gold_op`/`quality_op` 仍调用默认全量阶段函数（非端到端增量）。
- 验收：同批次重跑指标一致；坏数据触发质量门禁（8 表 107 项检查）；86 个测试与 `ruff` 本地全通过，推送后由 GitHub Actions 同一工作流验证（此前 56 测试版本远端已通过）。

### M4 规模化与流式（进行中：规模基准已完成，Spark / Flink / 流式待做）

- [x] 10 万 / 100 万 / 1000 万单机合成事件规模基准与瓶颈报告（默认全量重建路径，107/107 质量门禁通过；10 万/100 万 3 次中位数、1000 万单次实际完成；增量路径未单独基准，见 [BENCHMARKS.md](BENCHMARKS.md)）。
- [ ] Parquet 分区布局对比实验、增量路径单独基准、1 亿规模与云端成本实测。
- [ ] Docker 环境；Kafka / Redpanda + PySpark 或 Flink 流式作业。
- [ ] 流批结果一致性校验与延迟指标。
- 验收：规模基准报告已完成；流式演示与分布式架构升级待完成。

### M5 作品集化（展示材料已完成，可选旁白录屏与作者自测待完成）

- [x] 独立架构图（[architecture.mmd](diagrams/architecture.mmd)、[architecture.svg](images/architecture.svg)、[architecture.png](images/architecture.png)）与真实看板截图/动图（[dashboard.png](images/dashboard.png)、[demo.gif](images/demo.gif)）
- [x] 面试问答、追问陷阱与代码走读（[INTERVIEW_GUIDE.md](INTERVIEW_GUIDE.md)）
- [x] 现场演示脚本（5 分钟 / 10 分钟版，[DEMO_SCRIPT.md](DEMO_SCRIPT.md)）
- [x] 中英文简历要点与面试自检（[RESUME_BULLETS.md](RESUME_BULLETS.md)）
- [x] 作品集验收清单（[PORTFOLIO_CHECKLIST.md](PORTFOLIO_CHECKLIST.md)）
- [ ] （可选）带旁白的完整演示录屏
- [ ] 作者独立 10–15 分钟项目讲解与追问自测验收
- 验收：展示资产与求职文档已齐备，待作者完成代码走读、全流程复现与 10–15 分钟独立讲解验收。

## 4. 辅助项目候选

### 首选：LineageLens（SQL 列级血缘与影响分析）

- 输入：一组 SQL 模型 / dbt 风格文件。
- 能力：基于 sqlglot 解析，构建表级与列级血缘；模拟 schema 变更，输出受影响的下游模型与字段；支持 Mermaid 可视化；CI 检查破坏性改动。
- 理由：与 DataPulse 互补，展示 SQL 解析、图数据结构与工程能力；在面试中比第二个 CRUD 项目更有区分度。

### 备选：DataPulse 数据契约引擎独立化

- 把 M1 的质量引擎抽成独立 CLI，支持 CSV/Parquet/DuckDB、HTML 报告、退出码门禁。

## 5. 可持续学习安排（每周 10–20 小时）

- 项目开发：约 70%（拆分小步提交，每周至少一次可运行状态）。
- 基础学习：约 20%（SQL → Python → Linux/Git → Spark/Flink/Java）。
- 复盘输出：约 10%（学习笔记、面试题、周报）。

每周固定节奏建议：

- 一次 30 分钟周会：我汇报进展/风险；你复述本周核心代码。
- 一次 20 分钟自测：3 道原理题 + 1 道手写 SQL + 1 道代码阅读。
- 每完成一个里程碑：更新 README、打 tag、录 1–2 分钟演示。

## 6. AI 使用守则（避免“项目很强、人不会”）

1. 每个模块最后由你口述“输入、输出、关键取舍、失败模式”。
2. 每个里程碑至少亲手改 1 个功能、修 1 个 bug、写 1 个测试。
3. 不把未理解的代码直接放进简历项目。
4. 数据、性能数字必须来自真实运行，不编造。
5. 公司/客户代码与密钥绝不进入第三方 AI 服务。

## 7. 下一个动作

- [x] 建立 DataPulse Python 环境与项目骨架（M0）。
- [x] 实现生成器、分层数仓、质量门禁、指标集市、端到端增量、运维重试与本地 Dagster 编排（M1–M3）。
- [x] 完成单机 10 万 / 100 万 / 1000 万合成事件规模基准与作品集静态/动图展示材料（M4 基准子项 + M5 材料）。
- [ ] 推送当前 86 测试合并版本至远端，确认 GitHub Actions CI 通过（状态见 README 徽章）。
- [ ] 作者本人走读核心源码、复现全流程，并完成 10–15 分钟脱稿讲解与追问自测（可选补录带旁白完整演示视频）。
- [ ] 推进 M4 剩余项：增量路径单独基准与 Parquet 布局对照实验、Docker + Kafka/Redpanda + PySpark/Flink 流式作业与流批一致性校验。
