# DataPulse 简历要点与面试自检

> 本文档提供可直接放入简历的中文/英文项目描述、技术关键词，以及面试前必须能够脱稿讲清楚的三个核心问题。所有可量化数字均来自仓库实际 7 天参考运行（`seed=42`, `--end-date 2026-12-28`）、30 天单机合成规模基准（全量模式，见 [BENCHMARKS.md](BENCHMARKS.md)）与本地测试，**不虚构生产用户量、营收、集群规模或未实现能力**。

> **使用前提**：这是 AI 辅助开发的作品集项目。投递前请本人走读核心源码、在本地复现全流程并亲手做过修改，确保能独立解释每一层设计与边界，并在面试时如实说明 AI 参与范围；下方内容只有在你能够独立讲清楚时再写进简历。

---

## 1. 项目简介（2–3 句，可直接放项目标题下方）

- **中文版**：
  **DataPulse — 本地优先端到端电商数据管道与质量平台（个人开源作品集，全合成数据）**
  面向数据工程核心可靠性问题设计的 Python + DuckDB + Parquet 批处理数仓平台，覆盖 Landing / Bronze / Silver / Gold 四层架构、隔离区对账、YAML 声明式数据契约（8 表 107 项检查）、SQL 指标集市、端到端 Silver/Gold 分区增量与单调水位线回填、只读运行历史与失败阶段重试、Dagster 1.13 本地 4-op 编排及 Streamlit 解耦看板（配架构图与真实演示 GIF）。项目配备 **86 个 `pytest` 测试（11 个测试文件）**与 `ruff` 校验，本地全绿，GitHub Actions 工作流（安装 `.[dev,dashboard,orchestration]`）在此前 56 测试版本上已通过远端 CI，当前合并版本推送后由同一工作流验证；并在单机全量路径下完成 10 万 / 100 万 / 1000 万合成事件规模基准实测（1000 万事件管道 115.47 秒、107/107 质量通过）。

- **English Version**：
  **DataPulse — Local-First End-to-End E-Commerce Data Pipeline & Quality Platform (Open-Source Portfolio, Synthetic Data)**
  A reproducible Python, DuckDB, and Parquet batch data warehouse engineered around core data reliability practices: Landing/Bronze/Silver/Gold layering, deterministic deduplication and quarantine reconciliation, YAML-driven data contracts (8 datasets / 107 checks), SQL metric marts, end-to-end partitioned Silver/Gold incremental refresh with monotonic backfill, read-only run history and failed-stage retry, local 4-op Dagster 1.13 orchestration, and a decoupled Streamlit dashboard with architecture diagram and demo GIF. Verified with **86 `pytest` tests across 11 files** and `ruff` locally (GitHub Actions workflow verified on the prior 56-test release; current merged build verified on push), plus reproducible single-machine synthetic scale benchmarks up to 10M events on the full-rebuild path.

---

## 2. 技术关键词行（匹配校招 / 实习 JD）

`Python 3.12 · DuckDB · Parquet (ZSTD) · PyArrow · SQL (CTE / Window Functions) · Data Modeling (Bronze / Silver / Gold) · YAML Data Contracts · Data Quality Gate · End-to-End Incremental Refresh & Watermark Backfill · Retry Lineage · Dagster (Local 4-Op Orchestration) · Scale Benchmarking · Typer · Pydantic · Streamlit · Altair · pytest · ruff · GitHub Actions`

---

## 3. 中文简历要点（数据工程 / 数据开发方向，4 条）

> 使用建议：若简历篇幅紧张，保留前 3 条即可；投递偏数仓开发岗位可重点保留第 1、2 条，投递偏数据平台/工程研发岗位可重点保留第 3、4 条。

- **分层数仓、脏数据隔离与声明式契约门禁**：基于 **Python + DuckDB + PyArrow + Parquet (ZSTD)** 构建 `Landing → Bronze → Silver → Gold` 分层流水线，实现 JSONL/CSV 逐行容错解析、`TRY_CAST` 延迟类型转换、`Asia/Shanghai` 业务日/迟到标记（`is_late`）与 `ROW_NUMBER()` 确定性去重，在 7 天合成参考数据（`seed=42`）上实现 **39,379** 条事件（38,905 Silver 含 389 迟到 + 474 隔离）与 **772** 笔订单（759 Silver + 13 隔离）100% 精确平账；以 **Pydantic + SQL 编译**自研支持 8 类规则的 YAML 契约引擎，同一套配置驱动 Silver 行级隔离打标与 **8 张表 107 项质量门禁**（阻断级失败返回非零退出码并输出 JSON/Markdown 报告与样例）。
- **指标集市建模、口径排错与解耦看板**：基于独立 SQL 模型构建 `daily_metrics`、`funnel_daily`、`retention_cohort`（D0–D7 首购队列可观测复购留存）与 `hourly_metrics` 4 张 Gold 表及 **Streamlit + Altair** 解耦看板（7 天参考行数 10/50/28/190，GMV **¥389,477.62**、支付订单 **676** 笔，配独立架构图与看板实录 GIF）；定位并修复早期单事件迟到导致跨天会话的漏斗偏差，改为非转化会话整体前移使严格会话漏斗支付数与支付订单数严格对齐（**676 = 676**），并通过独立 SQL 重算对账测试固化校验。
- **端到端增量、运维重试与本地 Dagster 编排**：在 DuckDB `ops` schema 中构建 `pipeline_runs`、`ingest_watermarks`、`pending_changes`、`stage_modes` 与 `pipeline_retries` 运维表族，实现 `datapulse run --incremental` / `backfill` 端到端增量（Silver 按落地日分区并做维度/订单引用依赖与跨分区重复键闭包；Gold 日期集市按业务日分区重写，`retention_cohort` 全局计算后按队列逐行比较写回；无变更时下游 no-op，默认 `datapulse run` 仍保留全量重建）；实现只读 `datapulse runs` 查询、从失败/更早阶段重跑并记录血缘的 `datapulse retry` 与 **Dagster 1.13 本地 4-op 编排**（复用阶段函数、共享 `run_id`、失败即停；`--incremental` 仅作用于 `ingest`）；编写覆盖对账、增量等价、重试编排与看板 AppTest 的 **86 个 `pytest` 测试（11 个文件）**与 `ruff` 校验，本地全通过，推送后由 GitHub Actions 工作流验证（此前 56 测试版本远端已通过）。
- **单机千万级合成事件基准与瓶颈定位**：编写可复现基准工具，在单机默认全量重建路径下完成 30 天合成数据 **10 万 / 100 万（3 次中位数）**与 **1000 万（单次实测）**规模测试，三档均通过 **107/107** 质量门禁；1000 万档（10,005,023 有效事件）四阶段管道耗时 **115.47 s**（总耗时 197.83 s）、峰值 RSS **3.39 GiB**、工作区 **2.72 GiB**（10 万 5.16 s / 420.9 MiB，100 万 14.02 s / 814.0 MiB），量化定位 `ingest` 逐行 JSON 解析占管道 **61.4%**、`transform` 全量窗口去重贡献内存峰值，输出面向 Spark/Flink 演进的基准报告（明确单机全量口径，增量路径未单独基准）。

---

## 4. 英文简历要点（Data Engineering / Data Analytics Engineering, 4 Bullets）

- **Medallion Warehouse & Contract-Driven Quality Gate**: Built a local-first `Landing -> Bronze -> Silver -> Gold` pipeline with **Python, DuckDB, PyArrow, and ZSTD Parquet** featuring fault-tolerant JSONL/CSV ingestion, deferred `TRY_CAST` typing, `Asia/Shanghai` business-date late-event tagging (`is_late`), and deterministic `ROW_NUMBER()` deduplication, reconciling **39,379** synthetic events and **772** orders (`seed=42`) with zero silent drops (**38,905** Silver / **474** quarantined events; **759** Silver / **13** quarantined orders); implemented a **Pydantic-validated YAML contract engine** (8 check types compiled to DuckDB SQL) unifying Silver quarantine scoring and an **8-dataset / 107-check** blocking quality gate.
- **Gold Metric Marts, Funnel Bug Fix & Decoupled Dashboard**: Authored 4 Gold SQL marts (`daily_metrics`, `funnel_daily`, `retention_cohort`, `hourly_metrics`) and a decoupled **Streamlit + Altair** dashboard (supported by architecture diagrams and demo GIF) tracking **¥389,477.62** synthetic GMV and **676** paid orders across 10/50/28/190 Gold rows; diagnosed and fixed a cross-day session split caused by per-event lateness injection by shifting non-converting sessions holistically, aligning strict sequential `order_paid` sessions with paid orders (**676 = 676**) under independent SQL reconciliation tests.
- **End-to-End Incremental Refresh, Retry Lineage & Local Dagster Orchestration**: Engineered DuckDB `ops` tables (`pipeline_runs`, `ingest_watermarks`, `pending_changes`, `stage_modes`, `pipeline_retries`) powering `datapulse run --incremental` and `backfill` across Landing-to-Gold (landing-date partitioned Silver with dimension/order dependency and duplicate-key closure; business-date partitioned Gold marts; full-SQL recompute with cohort-level diff writeback for `retention_cohort`; no-op on unchanged inputs; full rebuild preserved as default); added read-only `runs` inspection, failed-stage `retry` with lineage, and **local 4-op Dagster 1.13 orchestration** (shared `run_id`, fail-fast; `--incremental` scoped to `ingest` only), backed by **86 `pytest` tests across 11 files** and `ruff` passing locally (CI workflow verified on the prior 56-test release; merged build verified on push).
- **Single-Machine Scale Benchmarking (100K–10M Synthetic Events)**: Built a reproducible benchmark harness evaluating the full-rebuild pipeline on 30-day synthetic workloads at **100K / 1M (3-run median)** and **10M (single run)** valid events with **107/107** quality checks passing at every tier; processed **10,005,023** valid events in **115.47 s** pipeline wall time (**197.83 s** end-to-end including generation), **3.39 GiB** sampled peak RSS, and **2.72 GiB** workspace footprint, identifying Python row-wise JSON parsing (**61.4%** of pipeline time) and full-window deduplication memory as primary bottlenecks to guide future Spark/Flink evolution (single-machine synthetic full-rebuild path; incremental path not separately benchmarked).

---

## 5. 面试前必须自己能讲清楚的三件事

在把 DataPulse 写入简历并投递前，请务必用自己的话不看文档回答以下三件事；任何一件事卡壳，都先回去走读对应源码：

### 第一件事：数据怎么分层流动，怎么证明没有“静默丢数”或“重复计数”？
- **自检核心**：能口述从 `data/raw/`（Landing）→ `ingest.py`（`parse_errors.parquet` 接住非法 JSON/CSV，业务字段保持字符串）→ `transform.py`（`TRY_CAST` + `contracts/*.yaml` 行级打标分流 + `ORDER BY landing_date, source_file, line_no` 确定性去重）→ `silver/quarantine/` 的完整路径。
- **必背对账关系**：`原始行 = Silver + Quarantine`，`Quarantine = 业务校验失败 + 重复 + 解析失败`。用 7 天参考运行的真实数字（`39,379 = 38,905 + 474`、`772 = 759 + 13`）走一遍即可自证。

### 第二件事：4 张 Gold 表的日期口径为什么不一样，以及那个 669 vs 688 真实调试经历是怎么回事？
- **自检核心**：
  1. 收入（GMV、支付订单）按 `paid_date`；订单创建/取消按 `order_date`；流量和漏斗按 `event_date`；全链路显式绑定 `Asia/Shanghai` 与 `tzdata`。
  2. 能清晰复述“早期按单事件迟到前移 1–3 天 → 同一个转化会话被拆到多天 → 按 `(event_date, session_id)` 计算的严格漏斗支付会话数 669 少于支付订单数 688 → 在 `generate.py` 改为非转化会话整体前移并加跨天会话为 0 的测试断言 → 修复后二者严格相等（7 天参考运行均为 676）”的完整因果。

### 第三件事：当前的工程化与规模基准做到了哪一步，明确没做到哪一步？
- **自检核心**：
  - **已做到**：M0–M3 全部完成——`ops` 5 张运维表、Landing→Gold 端到端分区增量与无变更 no-op、单调回填、只读 `runs` 查询、失败阶段 `retry` 与血缘、Dagster 1.13 本地 4-op 编排；M4 完成单机全量路径 10 万/100 万/1000 万合成事件基准与瓶颈报告（三档 107/107 PASS）；M5 展示资产齐备；86 个 `pytest` 测试（11 个文件）与 `ruff` 本地全绿。
  - **明确边界与未做到**：非 CDC/upsert 冲突更新（最早落地胜出）；`retention_cohort` 是全局计算后按队列逐行比较写回；维度小表全量刷新；文件级 staging+备份回滚非跨文件事务；Landing 分区删除不自动传播需全量重建；Dagster 仅本地执行且 `--incremental` 只影响 `ingest_op`（`transform`/`gold`/`quality` 仍全量，非 Dagster 端到端增量），无 Prefect/远程调度/告警/容器；`retry` 不自动恢复历史路径与 ingest 模式且从 `ingest` 重试走全量；1000 万是单机合成数据全量路径基准（非生产大数据、增量路径未单独基准）；Spark/Flink/Kafka 流式、Parquet 布局对比、1 亿规模、云端成本与可选旁白录屏均未做；当前 86 测试合并版本尚未推送，推送后由同一 GitHub Actions 工作流验证。
  - **诚信底线**：先真正读懂源码、亲手复现并改过代码，再把要点放进简历；面试时如实披露 AI 辅助参与范围。
