# DataPulse

[![CI](https://github.com/hexisr/datapulse/actions/workflows/ci.yml/badge.svg)](https://github.com/hexisr/datapulse/actions/workflows/ci.yml)

> 端到端电商数据管道与指标平台 —— 面向数据工程 / 数据开发岗位的开源作品集项目（[GitHub 仓库](https://github.com/hexisr/datapulse)）

> 状态：**M0–M3 全部完成；M4 本地单机规模基准（100k / 1M / 10M）已完成，Spark / Flink / Kafka 流式扩展待做；M5 作品集文档、架构图与真实看板演示 GIF 已完成，带旁白完整录屏与作者自测待完成**。
>
> 测试与 CI：本地 **86 项 pytest 测试（11 个测试文件）**与 `ruff check .` 全部通过；GitHub Actions CI 工作流安装 `.[dev,dashboard,orchestration]` 并运行 `ruff check .` 与 `pytest`（此前 56 测试版本已在远端 CI 通过，当前 86 测试版本尚未推送验证，远端 CI 将在推送后自动运行，实时状态见顶部徽章）。

## 系统架构

![DataPulse 数据管道与指标平台架构](docs/images/architecture.svg)

*架构总览（矢量原图：[architecture.svg](docs/images/architecture.svg) · 2× 位图：[architecture.png](docs/images/architecture.png) · Mermaid 源码：[architecture.mmd](docs/diagrams/architecture.mmd)）。覆盖 Landing → Bronze → Silver（+ Quarantine）→ Gold 端到端增量与回填、YAML 数据契约与质量门禁、5 张 `ops.*` 元数据表、`runs` / `retry`、Dagster 本地编排与 M4 实测基准。*

## 看板演示

![DataPulse 看板交互演示 GIF](docs/images/demo.gif)

*真实 Streamlit 看板 10 帧操作演示（无旁白 GIF）：展示默认业务日期区间、将日期选择器前移至 12-19 ~ 12-21 查看迟到非转化流量、日指标明细与 CSV 导出、漏斗与支付订单对账及 8 表 / 107 项质量门禁。*

<details>
<summary>查看看板全页静态截图（docs/images/dashboard.png）</summary>

![DataPulse 数据驾驶舱](docs/images/dashboard.png)

*DataPulse 驾驶舱全页视图：核心 KPI、每日 GMV 趋势、会话严格漏斗、首购队列留存热力图、分时流量成交与质量门禁面板。*

</details>

## 这个项目解决什么问题

项目完整模拟电商业务从“用户行为日志 + 订单 / 支付数据”到“经营指标集市与质量门禁”的数据工程闭环：

```text
合成数据源 → Landing → Bronze（容错解析）→ Silver（契约清洗 / 去重 / 隔离）→ Gold（指标集市）→ 质量门禁 / Streamlit 看板
```

它聚焦数据工程岗位高频考察的核心工程问题：

- 重复、迟到、乱序、缺字段、非法 JSON、孤儿外键、未来时间、金额不一致如何可审计地处理？
- 重跑会不会重复计数？如何做端到端分区级增量、历史回填与无变更 no-op？
- 指标口径如何统一定义并与底层明细逐项对账？
- 数据质量如何成为阻断式流水线门禁，且失败后如何查询历史、定位阶段并安全重试？
- 单机从 10 万扩展到 1000 万有效事件时，瓶颈、内存峰值、磁盘压缩与向分布式演进的拐点在哪？

## 核心能力与技术栈

| 维度 | 选型与实现 | 说明 |
| --- | --- | --- |
| 语言与 CLI | Python 3.12 + Typer + Rich | 统一命令入口：`generate` / `ingest` / `transform` / `gold` / `quality` / `run` / `backfill` / `runs` / `retry` / `dagster` / `dashboard` |
| 存储与计算 | DuckDB + Parquet（ZSTD） | 本地优先，无需 Docker 即可完整演示；按 Landing / Bronze / Silver（+ Quarantine）/ Gold 分层 |
| 端到端增量与回填 | `ops.ingest_watermarks` + `ops.pending_changes` + `ops.stage_modes` | Landing → Bronze → Silver → Gold 全链路增量与回填、无变更 no-op、旧单文件只读兼容；默认 `datapulse run` 保留全量重建（见 [ADR 0002](docs/ADR/0002-incremental-silver-gold.md)） |
| 数据质量契约 | 自研 YAML 规则引擎（`contracts/*.yaml`） | 同一份契约同时驱动 Silver 逐行打标隔离与 `quality` 独立门禁复核（8 张表、107 项检查；`error` 退出码 1，`warn` 仅记录） |
| 指标集市 | 独立 SQL 模型（`sql/gold/*.sql`） | `gold.daily_metrics`、`gold.funnel_daily`、`gold.retention_cohort`、`gold.hourly_metrics`，口径见 [docs/METRICS.md](docs/METRICS.md) |
| 运行元数据与重试 | `ops.pipeline_runs` + `ops.pipeline_retries` | 四阶段共享 `run_id`、失败即停；`datapulse runs` 只读查询历史与水位线；`datapulse retry` 以新 `run_id` 从失败/更早阶段重试并记录血缘 |
| 本地编排 | CLI 编排 + Dagster 1.13（可选 `.[orchestration]`） | 提供 `datapulse dagster` / `python -m datapulse.orchestration.dagster_job` / `dagster dev -f ...` 四 op 本地编排 |
| 看板 | Streamlit + Altair（可选 `.[dashboard]`） | 只读 `gold.*` 与 `quality_report.json`，含日期筛选、明细导出与质量门禁面板 |
| 规模基准 | `benchmarks/benchmark_pipeline.py` + `psutil` | 实测 100k / 1M / 10M 三档规模的耗时、RSS 峰值与存储压缩，结果提交至 `benchmarks/results/` 与 [docs/BENCHMARKS.md](docs/BENCHMARKS.md) |
| 测试与 CI | pytest（86 测试 / 11 文件）+ ruff + GitHub Actions | 覆盖生成器、质量引擎、端到端对账、增量/回填、`runs`/`retry`、Dagster、基准纯函数与 Streamlit AppTest |

## 快速开始

> 建议先创建并激活 Python 3.12 虚拟环境，再安装全部开发、看板与编排可选依赖：
>
> ```powershell
> python -m venv .venv
> .\.venv\Scripts\Activate.ps1
> pip install -e ".[dev,dashboard,orchestration]"
> ```
>
> 国内网络可加镜像参数：`-i https://mirrors.aliyun.com/pypi/simple/`。
> Windows 依赖 `tzdata`（已列入项目核心依赖），用于 DuckDB 正确解析 `Asia/Shanghai` 时区。若 PowerShell 限制 `.ps1` 执行，可直接调用 `.\.venv\Scripts\datapulse.exe` 或 `.\.venv\Scripts\python.exe -m datapulse.cli`。

### 1. 生成数据与运行全链路 / 增量 / 回填

```powershell
# 生成 7 天合成电商数据（固定 seed=42，可复现）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 默认全量串联：ingest -> transform -> gold -> quality（共享 run_id，失败即停）
datapulse run

# 端到端增量模式：仅摄取 dt > 水位线的 Landing 分区，仅重算受影响的 Silver 落地分区
# 与 Gold 业务日期/队列分区；无新分区时 ingest / transform / gold 均为幂等 no-op
datapulse run --incremental

# 日期范围回填：仅替换指定落地日期区间（含端点）的 Bronze 分区并增量刷新下游受影响窗口
datapulse backfill --start-date 2026-12-22 --end-date 2026-12-24
```

### 2. 分阶段执行与模式控制

```powershell
# Landing -> Bronze（支持全量 / --incremental / --start-date & --end-date）
datapulse ingest
datapulse ingest --incremental
datapulse ingest --start-date 2026-12-22 --end-date 2026-12-24

# Bronze -> Silver + Quarantine
# 未显式传参时沿用 ops.stage_modes 中最近一次 ingest 模式；可显式指定 --incremental 或 --full
datapulse transform
datapulse transform --incremental
datapulse transform --full

# Silver -> Gold（默认跟随 transform 模式，同样支持 --incremental / --full）
datapulse gold
datapulse gold --incremental
datapulse gold --full

# 独立复核 Silver + Gold 质量契约（存在 error 级失败时退出码为 1）
datapulse quality
```

### 3. 运行历史查询、失败重试与 Dagster 本地编排

```powershell
# 只读查询 ops.pipeline_runs 与 ops.ingest_watermarks（不创建也不修改 DuckDB 文件）
datapulse runs --limit 5
datapulse runs --status failed --json
datapulse runs --run-id <run_id>

# 从失败阶段重试（以新 run_id 执行失败阶段及后续阶段，写入 ops.pipeline_retries 血缘）
datapulse retry --run-id <failed_run_id>
# 也可显式从更早阶段重试（不可晚于失败阶段）
datapulse retry --run-id <failed_run_id> --from-stage transform

# Dagster 1.13 本地 4-op 编排（需安装 .[orchestration]）
# 三种等价本地入口（共享 run_id 写 ops.pipeline_runs，失败即停）：
datapulse dagster
python -m datapulse.orchestration.dagster_job
dagster dev -f src/datapulse/orchestration/dagster_job.py
```

> **注意（Dagster 增量边界）**：当前 Dagster 本地编排中只有 `ingest_op` 透传 `settings.incremental`（`datapulse dagster --incremental`），`transform_op` 与 `gold_op` 仍调用默认全量重建。端到端增量路径请使用 `datapulse run --incremental` 或 `datapulse backfill`。

### 4. 启动看板、运行规模基准与本地测试

```powershell
# 启动 Streamlit 看板（默认 http://localhost:8501）
datapulse dashboard

# 运行单机规模基准（默认使用系统临时目录并在结束后自动清理；可指定 --workdir）
python benchmarks/benchmark_pipeline.py `
  --target-events 100000 --days 30 --users 20000 --products 5000 `
  --seed 42 --end-date 2026-12-28 --repeats 3

# 运行测试与静态检查
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\ruff.exe check .
```

所有管道命令均默认使用 `data/raw`、`data/warehouse`、`data/warehouse.duckdb`、`contracts`、`sql/gold`、`data/reports/quality`，并支持通过 `--raw`、`--store`、`--db`、`--contracts`、`--gold-sql`、`--reports-dir`、`--sample-limit` 覆盖。

## 一次 7 天参考运行（2026-12-28，seed=42）

| 表 | Landing 原始 | Bronze | Silver（合法） | 隔离区 | 隔离构成 |
| --- | ---: | ---: | ---: | ---: | --- |
| events | 39,379 行 | 39,369 条 JSON + 10 条 parse error | 38,905 条（含 389 条迟到，保留并标记） | 474 条 | 388 重复 + 10 非法 JSON + 76 业务校验失败 |
| orders | 772 行 | 772 行 | 759 条（676 paid + 83 cancelled） | 13 条 | 7 重复 + 6 业务校验失败 |

- **Gold 产出**：`daily_metrics` 10 行、`funnel_daily` 50 行、`retention_cohort` 28 行、`hourly_metrics` 190 行；全量 GMV **¥389,477.62**、支付订单 **676** 笔。
- **质量门禁**：**8 张表（4 Silver + 4 Gold）、107 项检查全部 PASS**（报告位于本地 `data/reports/quality/`，不入库）；所有计数可与 `data/raw/_manifest.json` 精确对账。
- **看板默认窗口**：默认聚焦首个有订单日 `2026-12-22 ~ 12-28`，侧栏可扩展到 `12-19 ~ 12-21` 查看迟到非转化会话。

## 单机规模基准摘要（M4 实测）

使用 `benchmarks/benchmark_pipeline.py`（30 天、20,000 用户、5,000 商品、`seed=42`，全量模式）在单机开发笔记本（i7-14650HX / 15.6 GiB RAM / Windows 11 / DuckDB 2.0.1）上实测三档规模：

| 目标规模 | 实际有效事件 | 四阶段管道耗时 | 含生成总耗时 | 峰值 RSS | 工作区磁盘 | 质量门禁 |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100k（3 次中位数） | 99,884 | 5.16 s | 6.54 s | 420.9 MiB（最大） | 31.4 MiB | 107/107 PASS |
| 1M（3 次中位数） | 1,001,187 | 14.02 s | 22.74 s | 814.0 MiB（最大） | 283.7 MiB | 107/107 PASS |
| **10M（单次）** | **10,005,023** | **115.467 s** | **197.825 s** | **3.39 GiB** | **2.72 GiB** | **107/107 PASS** |

10M 四阶段管道中，`ingest` 占 **61.4%**（70.95 s，Python 逐行 JSON 解析与 Arrow 构表），`transform` 占 **27.0%**（31.20 s，也是 3.39 GiB RSS 峰值来源），`quality` 占 **8.2%**（9.53 s），`gold` 占 **3.3%**（3.80 s）。完整方法论、复现命令、瓶颈分析与向 Spark / Flink 演进建议见 [docs/BENCHMARKS.md](docs/BENCHMARKS.md)，原始 JSON / Markdown 证据见 `benchmarks/results/`。

> 该基准为**单机本地合成数据基准**，不代表生产级大数据压测性能。

## 仓库结构

```text
datapulse/
├── .github/workflows/
│   └── ci.yml                       # GitHub Actions：安装 .[dev,dashboard,orchestration]，跑 ruff + pytest
├── src/datapulse/
│   ├── cli.py                       # datapulse CLI 命令入口
│   ├── config.py                    # 默认路径与运行配置
│   ├── db.py                        # DuckDB 连接与 Parquet 视图注册
│   ├── generate.py                  # 固定种子的合成电商数据生成器
│   ├── ingest.py                    # Landing -> Bronze（全量 / 水位线增量 / 日期回填）
│   ├── changes.py                   # ops.pending_changes 与 ops.stage_modes 变更队列
│   ├── transform.py                 # Bronze -> Silver + Quarantine（全量 / 落地日增量闭包）
│   ├── gold.py                      # Silver -> Gold 指标集市（全量 / 业务日或队列增量）
│   ├── runs.py                      # 四阶段串联编排与 ops.pipeline_runs 运行元数据
│   ├── history.py                   # datapulse runs 只读历史与水位线查询
│   ├── retry.py                     # datapulse retry 失败重试与 ops.pipeline_retries 血缘
│   ├── benchmarking.py              # 规模基准执行器、RSS 采样与汇总逻辑
│   ├── orchestration/
│   │   └── dagster_job.py           # Dagster 1.13 本地 4-op 编排定义与执行入口
│   ├── quality/                     # YAML 契约模型、SQL 编译、执行引擎、JSON/MD 报告
│   └── dashboard/app.py             # Streamlit 数据驾驶舱
├── benchmarks/
│   ├── benchmark_pipeline.py        # 规模基准 CLI 入口脚本
│   └── results/                     # 100k / 1M / 10M 实测 JSON 与 Markdown 证据
├── contracts/                       # 8 份 YAML 数据质量契约（4 Silver + 4 Gold）与说明
├── sql/gold/                        # 4 个独立 Gold SQL 模型
├── tests/                           # 11 个测试文件、86 个 pytest 用例
├── docs/
│   ├── ADR/
│   │   └── 0002-incremental-silver-gold.md  # 端到端增量架构决策记录
│   ├── diagrams/architecture.mmd    # 架构图 Mermaid 源码
│   ├── images/                      # architecture.svg / .png、demo.gif、dashboard.png
│   ├── ARCHITECTURE.md              # 分层架构、增量、重试、Dagster、基准与边界
│   ├── BENCHMARKS.md                # 100k / 1M / 10M 实测基准报告
│   ├── DATA_DICTIONARY.md           # 字段定义、脏数据类型与处理语义
│   ├── METRICS.md                   # 4 张 Gold 指标表口径与边界
│   ├── INTERVIEW_GUIDE.md           # 面试介绍稿、高频问答、追问陷阱与代码走读
│   ├── DEMO_SCRIPT.md               # 5 分钟 / 10 分钟本地现场演示脚本与兜底预案
│   ├── RESUME_BULLETS.md            # 中英文简历要点与面试自检
│   ├── PORTFOLIO_CHECKLIST.md       # 作品集展示资产、验证记录与边界清单
│   ├── ROADMAP.md                   # M0–M5 里程碑规划
│   └── PROJECT_CHARTER.md           # 项目范围与设计原则
├── .streamlit/config.toml
├── data/                            # 本地运行数据（不入库，仅保留 .gitkeep）
├── pyproject.toml
└── LICENSE
```

## 文档索引

| 类别 | 文档 | 说明 |
| --- | --- | --- |
| 架构与设计 | [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | 链路总览、分层职责、端到端增量、运行历史/重试、Dagster 本地编排与已知边界 |
| 架构决策 | [docs/ADR/0002-incremental-silver-gold.md](docs/ADR/0002-incremental-silver-gold.md) | 端到端 Silver/Gold 增量分区、依赖闭包、no-op 与兼容性设计 |
| 性能基准 | [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | 100k / 1M / 10M 本地单机实测结果、阶段瓶颈分析与 Spark/Flink 演进建议 |
| 数据与口径 | [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) / [docs/METRICS.md](docs/METRICS.md) | 原始/仓层字段定义、脏数据规则与 4 张 Gold 指标统一口径 |
| 求职与演示 | [docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md) / [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md) / [docs/RESUME_BULLETS.md](docs/RESUME_BULLETS.md) | 面试问答与代码走读、5/10 分钟实操脚本、中英文简历要点 |
| 作品集与规划 | [docs/PORTFOLIO_CHECKLIST.md](docs/PORTFOLIO_CHECKLIST.md) / [docs/ROADMAP.md](docs/ROADMAP.md) / [docs/PROJECT_CHARTER.md](docs/PROJECT_CHARTER.md) | 作品集资产与验证核对清单、里程碑路线图、项目章程 |

## 当前进度与诚实边界

### 里程碑进度

- [x] **M0**：仓库骨架、Python 3.12 环境、项目章程与路线图
- [x] **M1**：固定种子合成数据生成、Bronze / Silver / Quarantine 分层与 YAML 契约引擎
- [x] **M2**：4 张 Gold 指标集市、指标对账测试、107 项质量检查与 Streamlit 驾驶舱
- [x] **M3**：编排、增量、幂等、可观测与 CI（全部完成）
  - [x] `ops.pipeline_runs` 运行元数据与 `datapulse run` 串联执行
  - [x] Landing → Bronze 增量摄取与水位线（`ops.ingest_watermarks`）、日期回填（`datapulse backfill`）
  - [x] 端到端 Silver / Gold 分区增量刷新（`ops.pending_changes` / `ops.stage_modes`、无变更 no-op；见 [ADR 0002](docs/ADR/0002-incremental-silver-gold.md)）
  - [x] 运行历史只读查询（`datapulse runs`）、失败重试与血缘（`datapulse retry` / `ops.pipeline_retries`）与 Dagster 1.13 本地 4-op 编排
  - [x] GitHub Actions CI 配置（安装 `.[dev,dashboard,orchestration]`，运行 `ruff` + `pytest`）
- [ ] **M4**：性能基准与分布式 / 流式扩展（单机基准完成，分布式与流式待做）
  - [x] 100k / 1M / 10M 单机真实规模基准、瓶颈分析与结果归档（[docs/BENCHMARKS.md](docs/BENCHMARKS.md)）
  - [ ] Spark / Flink / Kafka（Redpanda）流式实现、流批一致性与 1 亿级 / 云端基准
- [ ] **M5**：作品集交付与求职材料（文档、架构图与 GIF 已完成，录屏与作者验收待完成）
  - [x] 正式架构图（SVG / 2× PNG / Mermaid）、真实看板 10 帧演示 GIF
  - [x] 面试指南、演示脚本、中英文简历要点与作品集核对清单
  - [ ] 带旁白的完整演示录屏与作者本人演练验收

### 已知边界（明确说明，不夸大）

1. **端到端增量边界**：默认 `datapulse run` 仍全量重建；`retention_cohort` 每次订单变化全局重算 SQL 后按队列逐行对比写回（非聚合级增量）；用户/商品维度小表在非 no-op 时全量刷新；去重仍为“最早落地记录胜出”，不做 CDC / upsert 冲突合并；文件级 staged 替换加失败回滚非跨文件事务。
2. **Dagster 本地编排边界**：`dagster_job.py` 仅 `ingest_op` 传递 `settings.incremental`，`transform_op` 与 `gold_op` 仍调用默认全量阶段；不提供远程定时调度、告警或容器化部署。
3. **重试边界**：`datapulse retry` 仅重启失败阶段及下游，跳过阶段不写假成功记录；不自动恢复历史路径参数或原始 ingest 模式（从 `ingest` 重试默认走全量）。
4. **未实现项**：Prefect 集成、Spark / Flink / Kafka 流式作业、远程调度 / 告警 / 容器部署、CDC / upsert、1 亿级与云端性能/成本基准、带旁白录屏与作者自测；项目全部基于合成数据，不宣称生产级高可用。

## 许可证

采用 MIT License，详见 [LICENSE](LICENSE)。
