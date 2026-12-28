# DataPulse 简历要点与面试自检

> 本文档提供可直接放入简历的中文/英文项目描述、技术关键词，以及面试前必须能够脱稿讲清楚的三个核心问题。所有可量化数字均来自仓库实际 7 天参考运行（`seed=42`, `--end-date 2026-12-28`）与本地测试，**不虚构生产用户量、营收或集群规模**。

> **使用前提**：这是 AI 辅助开发的作品集项目。投递前请本人走读并复现全流程，确保能解释每一层设计与取舍，面试时如实说明 AI 参与范围；下方内容只有在你能够独立讲清楚时再写进简历。

---

## 1. 项目简介（2–3 句，可直接放项目标题下方）

- **中文版**：
  **DataPulse — 本地优先端到端电商数据管道与质量平台（个人开源作品集，全合成数据）**
  面向数据工程核心可靠性问题设计的 Python + DuckDB + Parquet 批处理数仓平台，涵盖 Landing / Bronze / Silver / Gold 四层架构、隔离区对账、YAML 声明式数据契约、指标集市、运行元数据/水位线回填、端到端 Silver/Gold 增量刷新与 Streamlit 看板。项目配备 61 个 `pytest` 单元及端到端对账测试，本地通过 `ruff` 与全量测试，GitHub Actions 工作流已配置并在此前 56 个测试版本上通过远端 CI，所有运行数字均可基于固定种子在本地一键复现。

- **English Version**：
  **DataPulse — Local-First End-to-End E-Commerce Data Pipeline & Quality Platform (Open-Source Portfolio, Synthetic Data)**
  A reproducible Python, DuckDB, and Parquet batch data warehouse built around core data engineering reliability practices: Landing/Bronze/Silver/Gold layering, deterministic deduplication and quarantine reconciliation, YAML-driven data contracts, SQL metric marts, operational run metadata with Landing-to-Bronze watermarks, and a Streamlit dashboard, backed by 56 automated `pytest` tests.

---

## 2. 技术关键词行（匹配校招 / 实习 JD）

`Python 3.12 · DuckDB · Parquet (ZSTD) · PyArrow · SQL (CTE / Window Functions) · Data Modeling (Bronze / Silver / Gold) · YAML Data Contracts · Data Quality Gate · Idempotency & Watermark Backfill · Typer · Pydantic · Streamlit · Altair · pytest · ruff · GitHub Actions`

---

## 3. 中文简历要点（数据工程 / 数据开发方向，4 条）

> 使用建议：若简历篇幅紧张，保留前 3 条即可；投递偏数仓开发岗位可重点保留第 1、3 条，投递偏数据平台/工程工具岗位可重点保留第 2、4 条。

- **分层数仓与脏数据隔离对账**：设计并实现基于 **DuckDB + Parquet** 的 `Landing → Bronze → Silver → Gold` 分层流水线；通过逐行容错解析与 `TRY_CAST` 延迟类型转换隔离坏行，结合 `ROW_NUMBER()` 确定性主键去重及 `Asia/Shanghai` 业务日/迟到事件标记（`is_late`），在 7 天合成参考数据集（`seed=42`）上实现 **39,379** 条事件与 **772** 笔订单 100% 精确对账（成功入库 Silver 38,905 条事件含 389 条迟到及 759 笔订单，隔离并记录原因 474 条事件与 13 笔订单）。
- **声明式 YAML 数据契约引擎**：使用 **Pydantic + SQL 编译**实现支持 8 类规则（非空、唯一、枚举、范围、外键引用、条件必填、自定义表达式、最小行数）的质量引擎；以同一套 `contracts/*.yaml` 契约同时驱动 Silver 行级打标隔离与 Gold/Silver 独立质量门禁，在 **8 张表 107 项检查**上自动产出 JSON/Markdown 报告与失败样例，并在阻断级校验失败时返回非零退出码阻断下游。
- **指标集市建模与口径一致性排查**：基于独立 SQL 模型构建 `daily_metrics`、`funnel_daily`、`retention_cohort`（D0–D7 首购队列复购留存）与 `hourly_metrics` 4 张 Gold 表及 **Streamlit + Altair** 解耦看板（参考运行全量 GMV **¥389,477.62**、支付订单 **676** 笔）；定位并修复早期单事件迟到导致跨天会话的口径缺陷，使严格会话漏斗支付数与支付订单数严格对齐为 **676**，并通过独立 SQL 重算对账测试固化校验。
- **管道编排、端到端增量与工程化测试**：在 DuckDB 中构建 `ops.pipeline_runs`、`ops.ingest_watermarks` 与 `ops.pending_changes` 元数据表，封装 `datapulse run / backfill` CLI 命令支持 **Landing → Bronze → Silver → Gold 端到端增量**（Silver 按落地日分区并处理维度/订单引用依赖与跨分区重复闭包；Gold 的日期集市按受影响业务日重写，retention 全局计算后按队列增量写回；无新分区时下游 no-op）与单调水位线日期范围回填，默认 `datapulse run` 仍保留全量重建；编写覆盖生成器、质量规则、指标对账、增量等价/回填窗口/幂等及看板 AppTest 的 **61 个 `pytest` 测试**，通过 `ruff` 静态检查，GitHub Actions 远端 CI 在此前 56 个测试版本上运行通过。

---

## 4. 英文简历要点（Data Engineering / Data Analytics Engineering, 4 Bullets）

- **Medallion Architecture & Quarantine Reconciliation**: Built a local-first `Landing -> Bronze -> Silver -> Gold` batch pipeline using **Python, DuckDB, PyArrow, and ZSTD Parquet**; implemented fault-tolerant JSONL/CSV ingestion, deferred `TRY_CAST` typing, `Asia/Shanghai` business-date late-event tagging (`is_late`), and deterministic `ROW_NUMBER()` deduplication, reconciling **39,379** synthetic events and **772** orders (`seed=42`) with zero silent drops (**38,905** valid / **474** quarantined events; **759** valid / **13** quarantined orders).
- **Contract-Driven Data Quality Engine**: Developed a **Pydantic-validated YAML contract engine** compiling 8 check types (nullability, uniqueness, accepted values, range, referential integrity, conditional requirements, custom SQL, minimum rows) into DuckDB SQL; unified Silver row-level quarantine scoring and post-build quality gating across **8 datasets and 107 checks**, emitting JSON/Markdown diagnostics and non-zero exit codes on blocking failures.
- **Metric Mart Modeling & Funnel Reconciliation**: Authored 4 Gold SQL marts (`daily_metrics`, `funnel_daily`, `retention_cohort`, `hourly_metrics`) and a decoupled **Streamlit + Altair** dashboard tracking **¥389,477.62** synthetic GMV and **676** paid orders; resolved a cross-day session splitting bug caused by per-event lateness injection by shifting non-converting sessions holistically, aligning sequential `order_paid` funnel sessions with paid orders (**676 = 676**) under independent SQL reconciliation tests.
- **Operational Metadata, Watermark Ingestion & Testing**: Implemented DuckDB operational tables (`ops.pipeline_runs`, `ops.ingest_watermarks`) and **Typer** CLI orchestration (`datapulse run --incremental`, `datapulse backfill`) supporting idempotent no-op runs and monotonic watermark backfills at the Landing-to-Bronze boundary (with full Silver/Gold rebuilds); verified pipeline reliability with **56 `pytest` tests** (including `AppTest`), `ruff` linting, and a passing GitHub Actions CI run.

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

### 第三件事：当前的工程化做到了哪一步，明确没做到哪一步？
- **自检核心**：既要讲得出当前已实现的能力——`ops.pipeline_runs` 全阶段元数据、增量水位线与单调回填、端到端 Silver/Gold 分区增量与 no-op、61 个包含独立 SQL 对账与 UI 的测试；也要**坦诚划出边界**——增量不做 CDC/upsert 合并、`retention_cohort` 是全局计算后按队列增量写回、维度小表全量刷新，失败自动重试与 Prefect/Dagster 调度尚未实现、Spark/Flink 与千万级压测属于后续 M4。面试前必须真正读懂并能独立解释和修改核心逻辑，同时如实说明代码开发中有 AI 辅助。
