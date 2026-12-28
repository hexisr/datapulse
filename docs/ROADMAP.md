# DataPulse 路线图与个人节奏

> 适用对象：大数据专业，预计 2029 年或更晚毕业，每周可投入 10–20 小时。
> 原则：**不赶进度，不堆烂尾项目；实习前有能讲的深度，校招前有可验证的成果。**
>
> 当前进度（2026-12-28）：**M0–M2 已完成，M3 进行中，M5 求职文档部分完成**。M3 已实现 `ops.pipeline_runs` 运行元数据、`ops.ingest_watermarks` 水位线、Landing→Bronze 增量摄取与日期范围回填、`datapulse run --incremental` / `datapulse backfill` 编排、`datapulse runs` 运行历史查询、`datapulse retry` 失败重试、Dagster 本地编排（可选依赖）与 GitHub Actions CI 工作流（共 70 个测试；本次改动仅在本地完成 ruff/pytest，尚未 push，远端 CI 待确认）。当前 Silver 与 Gold 仍从 Bronze 全量重建，端到端 Silver/Gold 增量存储待推进；Dagster 仅支持本地运行，尚未实现远程调度/告警。M5 已补齐面试问答、演示脚本与中英文简历要点，架构图导出、演示视频与最终打磨待完成。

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

### M3 可靠性与工程化（进行中）

- [x] 运行元数据表 `ops.pipeline_runs`（在 `warehouse.duckdb` 记录 `run_id`、阶段、状态、UTC 起止时间、耗时、摘要 JSON 与错误，目录重建不清理）。
- [x] `datapulse run` 串联命令（依次执行 `ingest → transform → gold → quality`，共享 `run_id`，异常或质量门禁失败立即阻断并记录）。
- [x] 重复运行幂等与数值稳定验证（无主键冲突，重复执行结果一致）。
- [x] GitHub Actions CI 工作流（`push` / `pull_request` 运行 `ruff check .` 与 `pytest`；本地与 GitHub Actions 远端均已验证通过）。
- [x] Landing → Bronze 增量摄取与水位线机制（`ops.ingest_watermarks` 按 `events` / `orders` 维护 `landing_date` 水位线，无新分区时幂等 no-op，并与全量重建等价）。
- [x] 日期范围回填与增量串联（`datapulse ingest --incremental` / `--start-date --end-date`、`datapulse run --incremental`、`datapulse backfill`，按日期维护 `parse_errors`、水位线只进不退且共享四阶段 `run_id`）。
- [x] 运行历史查询 `datapulse runs`（只读 `ops.pipeline_runs` 与 `ops.ingest_watermarks`，支持 `--run-id` / `--stage` / `--status` / `--limit` / `--json`；空库、无记录、非法参数清晰报错并以退出码 1 结束，不创建/破坏数据）。
- [x] 失败重试机制 `datapulse retry --run-id <旧run_id> [--from-stage]`（定位最早失败阶段，以新 `run_id` 从失败/更早阶段执行到 `quality`，失败即停；`summary_json` 与兼容扩展表 `ops.pipeline_retries` 记录 `retry_of` 血缘；跳过阶段不写记录；路径参数与 ingest 模式不自动恢复）。
- [x] Dagster 本地编排（`src/datapulse/orchestration/dagster_job.py` 的 4 个 op 复用阶段函数、共享 Dagster `run_id`、写入 `ops.pipeline_runs`，可本地 `execute_in_process` 运行与测试；`datapulse dagster` / `python -m datapulse.orchestration.dagster_job` 入口；可选依赖 `orchestration = ["dagster>=1.13"]`；未实现远程调度/告警）。
- [ ] 端到端 Silver / Gold 增量存储模型（当前 Silver 与 Gold 仍从 Bronze 全量重建）。
- 验收：同批次重跑指标一致；坏数据触发质量门禁；本地 ruff + pytest 绿灯（本次改动未推送，远端 CI 待确认）；失败重试与 Dagster 本地编排已完成，端到端 Silver/Gold 增量待补；未集成 Prefect，未实现远程调度/告警。

### M4 规模化与流式

- 10 万 / 100 万 / 1000 万事件基准与 Parquet 分区优化。
- Docker 环境；Kafka/Redpanda + PySpark 或 Flink 流式作业。
- 流批结果一致性校验与延迟指标。
- 验收：基准报告、流式演示、架构升级说明。

### M5 作品集化（求职文档已补齐，视频与最终打磨待完成）

- [x] 面试问答、追问陷阱与代码走读（[INTERVIEW_GUIDE.md](INTERVIEW_GUIDE.md)）
- [x] 现场演示脚本（5 分钟 / 10 分钟版，[DEMO_SCRIPT.md](DEMO_SCRIPT.md)）
- [x] 中英文简历要点与面试自检（[RESUME_BULLETS.md](RESUME_BULLETS.md)）
- [ ] 独立架构图、演示 GIF / 视频与最终打磨
- 验收：作者可独立完成 10–15 分钟项目讲解并回答追问。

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

- [ ] 建立 DataPulse Python 环境与项目骨架（M0）。
- [ ] 实现生成器最小版本并产出第一批样本数据（M1）。
- [ ] 约定第一次周会时间 / 周报格式。
