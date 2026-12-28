# DataPulse

[![CI](https://github.com/hexisr/datapulse/actions/workflows/ci.yml/badge.svg)](https://github.com/hexisr/datapulse/actions/workflows/ci.yml)

> 端到端电商数据管道与指标平台 —— 面向数据工程 / 数据开发岗位的开源作品集项目

> 状态：**M0–M2 完成，M3 进行中，M4 规模基准与报告已完成（10 万 / 100 万 / 1000 万事件本机真实运行，1000 万为单次运行且已完成），M5 求职文档已补齐（演示视频与最终打磨待完成）**。本地已可运行 `generate → datapulse run / backfill → dashboard`：合成数据生成、Bronze/Silver/Gold 分层、Landing→Bronze 增量摄取与水位线（`ops.ingest_watermarks`）、日期范围回填（`datapulse backfill`）、数据质量契约与隔离区、指标集市、`ops.pipeline_runs` 运行元数据、Streamlit 看板与 GitHub Actions CI 工作流均已落地（GitHub Actions 远端 CI 已运行通过）；当前 Silver 与 Gold 仍从 Bronze 全量重建，端到端 Silver/Gold 增量存储、失败重试与 Prefect/Dagster 调度将在 M3 后续推进；**M4 目前只完成可复现规模基准与 [docs/BENCHMARKS.md](docs/BENCHMARKS.md) 报告，Docker、Kafka/Redpanda + PySpark/Flink 流式作业及流批一致性校验尚未实现**；面试问答、演示脚本与简历要点已整理至 `docs/`，演示视频与最终打磨待完成。

![DataPulse 数据驾驶舱](docs/images/dashboard.png)

*DataPulse 驾驶舱：GMV、会话转化漏斗、首购队列留存、分时流量与成交，以及 8 张表 / 107 项检查的质量门禁面板。*

## 这个项目解决什么问题

一个模拟电商业务从“用户行为日志 + 订单/支付数据”到“经营指标”的完整链路：

```
合成数据源 → 原始落地层 → 清洗与校验 → 分层数仓 → 指标集市 → 看板 / 质量报告
```

它关注的不是“跑通一个脚本”，而是数据工程岗位真正会问的问题：

- 重复、迟到、乱序、字段缺失、金额异常的数据怎么处理？
- 重跑会不会重复计数？能不能安全回填历史分区？
- 指标口径如何统一定义、如何对账？
- 数据质量如何变成流水线的门禁，而不是事后补报表？
- 数据量从 10 万涨到 1000 万时，存储布局和查询性能怎么变？

## MVP 范围（本地可运行）

| 模块 | 内容 |
| --- | --- |
| 数据生成 | 固定随机种子的电商行为/订单/支付模拟器，主动注入重复、迟到会话、缺字段、非法 JSON、孤儿用户、未来时间、金额不一致等问题 |
| 存储 | Parquet 分区 + DuckDB 本地分析，按 Landing / Bronze / Silver / Gold 分层 |
| 数据质量 | 基于 YAML 契约的规则引擎：非空、唯一、枚举、范围、引用完整性、条件必填、自定义 SQL 表达式、最小行数；支持隔离与阻断门禁 |
| 指标集市 | `gold.daily_metrics`、`gold.funnel_daily`、`gold.retention_cohort`、`gold.hourly_metrics`，口径见 [docs/METRICS.md](docs/METRICS.md) |
| 看板 | Streamlit 数据驾驶舱：核心 KPI、GMV 趋势、会话漏斗、队列留存热力图、分时流量与成交、明细导出、质量门禁面板 |
| 工程化 | CLI（含 `datapulse run` 串联编排）、`ops.pipeline_runs` 运行元数据、pytest 单元/集成测试（含 Streamlit AppTest）、ruff、GitHub Actions CI |

**MVP 明确不做**：不接真实用户数据，不宣称生产级高可用，不追求“大而全”的组件堆砌；流式与 Spark/Flink 仍为未完成里程碑（M4 目前只完成本地规模基准与报告）。

## 计划技术栈

| 层 | 选型 | 说明 |
| --- | --- | --- |
| 语言 | Python 3.12 | 数据生成、管道、质量引擎与看板；后续补充 Java/Scala 或 PySpark |
| 查询/存储 | DuckDB + Parquet | 本地优先，无需 Docker 即可演示；后续演进到 Spark/Flink + 对象存储 |
| CLI | Typer + Rich | 统一入口与清晰输出 |
| 校验 | 自研轻量数据契约引擎 | 同时驱动 Silver 隔离与质量门禁；后续可抽离为独立开源工具 |
| 看板 | Streamlit + Altair | 快速做出可演示的内部指标看板 |
| 测试 | pytest + ruff | 生成器、质量规则、指标对账、看板渲染均有测试 |
| 持续集成 | GitHub Actions | 已配置 `push` / `pull_request` 运行 `ruff check .` 与 `pytest`（已在 GitHub Actions 远端运行通过） |

## 快速开始

> 开发机已预先创建 `.venv`。从全新环境开始时先执行 `python -m venv .venv`，
> 再安装依赖：`pip install -e ".[dev,dashboard]"`。国内网络可使用镜像：
> `pip install -e ".[dev,dashboard]" -i https://mirrors.aliyun.com/pypi/simple/`。
> Windows 需要 `tzdata`（已列入依赖），否则 DuckDB 无法识别 `Asia/Shanghai`。

```powershell
# 生成 7 天合成电商数据（固定随机种子，可复现）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 一键串联运行 ingest → transform → gold → quality（共享 run_id，记录到 ops.pipeline_runs）
datapulse run

# 增量模式：仅摄取 dt > ops.ingest_watermarks 水位线的 Landing 分区，随后全量重建 Silver/Gold
datapulse run --incremental

# 日期范围回填：重算指定落地日期区间（含端点）的 Bronze 分区，并串联运行 transform → gold → quality
datapulse backfill --start-date 2026-12-22 --end-date 2026-12-24

# 也可按阶段单独执行（同样会向 ops.pipeline_runs 写入单阶段运行记录）
# Landing → Bronze（容错 JSON 解析，坏行进 parse_errors 不中断批次）
datapulse ingest
datapulse ingest --incremental
datapulse ingest --start-date 2026-12-22 --end-date 2026-12-24

# Bronze → Silver（契约校验、去重、迟到标记、坏行/重复行隔离）
datapulse transform

# Silver → Gold（4 张指标集市表）
datapulse gold

# 在 Silver + Gold 上复核质量；存在阻断级失败时退出码为 1
datapulse quality

# 启动 Streamlit 看板（默认 http://localhost:8501）
datapulse dashboard

# 运行测试与 lint
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\ruff.exe check .
```

各命令的默认参数即 `data/raw`、`data/warehouse`、`data/warehouse.duckdb`、`contracts`、`sql/gold`、`data/reports/quality`。直接运行 `datapulse run`（或依次运行 `datapulse ingest`、`datapulse transform`、`datapulse gold`、`datapulse quality`）后再执行 `datapulse dashboard` 即可完成全流程。`datapulse run` 与 `datapulse backfill` 支持 `--raw`、`--store`、`--db`、`--contracts`、`--gold-sql`、`--reports-dir`、`--sample-limit` 覆盖默认路径。

**增量与回填说明及当前限制**：
- `ops.ingest_watermarks` 在 `warehouse.duckdb` 中按 `events` 与 `orders` 分别维护 `landing_date`（`dt=`）水位线，重建 `data/warehouse/` 目录不会清除水位线；`--incremental` 下无新分区时为幂等 no-op，不重写 Bronze 与水位线。
- 日期范围回填（`datapulse ingest --start-date ... --end-date ...` 或 `datapulse backfill`）仅替换指定落地日期区间的 Bronze 分区并按 `(source, landing_date)` 维护 `parse_errors`，保留其他日期分区；回填旧日期不会降低水位线，处理到更晚日期时才会推进。
- **边界限制**：当前增量与按分区替换仅实现在 **Landing → Bronze** 阶段；**Silver 与 Gold 仍从 Bronze 全量重建**，尚未实现端到端 Silver/Gold 增量存储。

看板默认聚焦“首个有订单的日期 → 最后日期”（本次为 2026-12-22 ~ 12-28）；侧栏日期选择器可扩展到 12-19 ~ 12-21（迟到会话归属日）。

### 一次 7 天参考运行（2026-12-28，seed=42）

| 表 | Landing 原始 | Bronze | Silver（合法） | 隔离区 | 其中 |
| --- | ---: | ---: | ---: | ---: | --- |
| events | 39,379 行 | 39,369 条 JSON + 10 条 parse error | 38,905 条（389 条迟到，保留并标记） | 474 条 | 388 重复 + 10 非法 JSON + 76 业务校验失败 |
| orders | 772 行 | 772 行 | 759 条（676 paid + 83 cancelled） | 13 条 | 7 重复 + 6 业务校验失败 |

Gold 产出：`daily_metrics` 10 行、`funnel_daily` 50 行、`retention_cohort` 28 行、`hourly_metrics` 190 行；全量 GMV 为 ¥389,477.62，支付订单 676 笔。

最终 **8 张表（4 Silver + 4 Gold）、107 个质量检查项全部 PASS**，报告在 `data/reports/quality/`（本地生成，不入库）。可把上述数字与 `data/raw/_manifest.json` 中注入数量对账，测试也做了同样的断言。

### 规模基准摘要（10 万 / 100 万 / 1000 万事件）

2026-12-28 在本机真实运行（Windows 11、Intel i7-14650HX 16 核 / 24 线程、15.61 GiB RAM、Python 3.12.14、DuckDB 2.0.1、seed=42、30 天、2026-11-29 ~ 2026-12-28）；**1000 万有效事件规模已完成**，1000 万为单次运行：

| 目标有效事件 | 实际有效事件 | Landing 事件原始行 | 四阶段管道耗时 | generate + 管道总耗时 | 峰值 RSS | 工作区磁盘 | 质量门禁 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 10 万 | 99,884 | 101,102 | 5.16 s（3 次中位数） | 6.54 s（3 次中位数） | 420.9 MiB（3 次最大） | 31.4 MiB | 107/107 PASS |
| 100 万 | 1,001,187 | 1,013,218 | 14.02 s（3 次中位数） | 22.74 s（3 次中位数） | 814.0 MiB（3 次最大） | 283.7 MiB | 107/107 PASS |
| 1000 万 | 10,005,023 | 10,125,093 | 115.47 s（单次） | 197.83 s（单次） | 3.39 GiB（单次） | 2.72 GiB | 107/107 PASS |

完整方法、环境、分阶段瓶颈分析、可扩展性与 Spark/Flink 演进建议、边界说明见 [docs/BENCHMARKS.md](docs/BENCHMARKS.md)；可复现脚本为 [benchmarks/benchmark_pipeline.py](benchmarks/benchmark_pipeline.py)，原始 JSON/Markdown 结果在 [benchmarks/results/](benchmarks/results/)。数据是合成数据、单机本地测量，不代表生产级大数据性能；没有做 Spark/Flink 流式对照。

字段定义、脏数据类型和预期处理见 [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md)；分层设计、去重与隔离语义见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)；指标口径见 [docs/METRICS.md](docs/METRICS.md)。

## 当前仓库结构

```text
datapulse/
├── .github/workflows/
│   └── ci.yml            # GitHub Actions：ruff check + pytest
├── benchmarks/
│   ├── benchmark_pipeline.py  # 可复现规模基准入口
│   └── results/               # 10 万 / 100 万 / 1000 万真实运行 JSON/Markdown
├── src/datapulse/        # Python 包
│   ├── cli.py            # datapulse 命令入口
│   ├── config.py         # 路径与运行配置
│   ├── db.py             # DuckDB 连接、Parquet 视图
│   ├── generate.py       # 合成数据生成
│   ├── benchmarking.py   # 规模基准、内存采样与报告生成
│   ├── ingest.py         # 原始层 → Bronze
│   ├── transform.py      # Bronze → Silver + 隔离区
│   ├── gold.py           # Silver → Gold 指标集市
│   ├── runs.py           # 串联编排与 ops.pipeline_runs 运行元数据
│   ├── quality/          # 契约模型、SQL 编译、执行引擎、报告
│   └── dashboard/app.py  # Streamlit 数据驾驶舱
├── sql/gold/             # 4 个 Gold SQL 模型
├── contracts/            # 数据质量契约（YAML）与规则说明
├── tests/                # 单元、端到端、编排元数据、指标对账、看板测试
├── docs/                 # 章程、路线图、架构、数据字典、指标口径、规模基准、求职材料、看板截图
├── .streamlit/config.toml
├── data/                 # 本地数据（不入库，仅保留 .gitkeep）
├── pyproject.toml
└── LICENSE
```

## 求职材料

面向数据工程 / 数据开发实习与校招的准备材料已整理在 `docs/` 下（仅基于当前已实现功能与本地合成数据事实）：

- [docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md)：30 秒 / 2 分钟介绍稿、18 个高频面试问答、7 个追问陷阱与诚实回答策略、代码走读路径及自检清单
- [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)：5 分钟 / 10 分钟本地现场演示脚本、PowerShell 命令、看板讲解要点与故障兜底
- [docs/RESUME_BULLETS.md](docs/RESUME_BULLETS.md)：项目简介、技术关键词、中英文简历要点（含真实可量化数字）与面试前必讲清的三件事

## 当前进度

- [x] 项目定位、MVP 范围与路线图
- [x] M0：仓库骨架、Python 环境、Git 初始化
- [x] M1：数据生成 + Bronze/Silver + 质量校验
  - [x] 合成数据生成器（事件 / 订单 / 维度表 + 问题数据 + manifest）
  - [x] Bronze / Silver 转换（容错解析、去重、迟到标记、隔离区）
  - [x] YAML 数据质量契约引擎与 JSON/Markdown 报告
- [x] M2：Gold 指标 + 看板
  - [x] 4 张 Gold 指标表与 48 个 Gold 质量检查
  - [x] 指标口径文档与与 Silver 对账测试
  - [x] Streamlit 看板、看板测试与截图
- [ ] M3：编排、增量、幂等与 CI（进行中）
  - [x] `ops.pipeline_runs` 运行元数据与 `datapulse run` 串联执行
  - [x] GitHub Actions CI 工作流（`ruff check .` + `pytest`；已在 GitHub Actions 远端运行通过）
  - [x] Landing → Bronze 增量摄取与水位线（`ops.ingest_watermarks`）、日期范围回填（`datapulse backfill`）及 `datapulse run --incremental`（Silver/Gold 仍从 Bronze 全量重建）
  - [ ] 端到端 Silver / Gold 增量存储、失败重试
  - [ ] Prefect 或 Dagster 本地编排集成
- [ ] M4：Spark / 流式扩展与性能基准（进行中；本地规模基准已完成）
  - [x] 可复现规模基准脚本与报告（[docs/BENCHMARKS.md](docs/BENCHMARKS.md)；10 万 / 100 万 / 1000 万事件本机真实运行，1000 万为单次运行且已完成）
  - [ ] Docker 环境
  - [ ] Kafka/Redpanda + PySpark 或 Flink 流式作业
  - [ ] 流批结果一致性校验与延迟指标
- [ ] M5：演示视频、架构图与面试材料（求职文档已补齐，演示视频与最终打磨待完成）
  - [x] 面试问答、追问陷阱与代码走读（[docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md)）
  - [x] 5 分钟 / 10 分钟演示脚本（[docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md)）
  - [x] 中英文简历要点与面试自检（[docs/RESUME_BULLETS.md](docs/RESUME_BULLETS.md)）
  - [ ] 独立架构图、演示视频 / GIF 与最终打磨

详细计划见 [docs/ROADMAP.md](docs/ROADMAP.md)，项目范围见 [docs/PROJECT_CHARTER.md](docs/PROJECT_CHARTER.md)。

## 许可证

采用 MIT License，详见 [LICENSE](LICENSE)。
