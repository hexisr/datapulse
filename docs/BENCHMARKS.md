# DataPulse 规模基准报告

> 运行日期：2026-12-28（UTC 约 10:11–10:18）。本报告的性能数字全部来自本机真实运行；机器可读的完整证据（每次重复的阶段耗时、内存采样峰值、各层文件字节数与行数、质量结果、环境信息）保存在 [`benchmarks/results/`](../benchmarks/results/) 下的 JSON 文件中。
>
> **1000 万有效事件规模已在本机实际完成（单次运行）**，107 项质量检查全部 PASS；但它是单机本地合成数据基准，不是生产级大数据测试，Spark/Flink 流式作业尚未实现。

## 1. 结论摘要

| 目标规模（有效事件） | 实际有效事件 | Landing 事件原始行 | 四阶段管道 | 生成 + 管道总耗时 | 峰值 RSS | 工作区磁盘 | 质量门禁 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 10 万 | 99,884 | 101,102 | 5.16 s（3 次中位数） | 6.54 s（3 次中位数） | 420.9 MiB（3 次最大） | 31.4 MiB | 107/107 PASS |
| 100 万 | 1,001,187 | 1,013,218 | 14.02 s（3 次中位数） | 22.74 s（3 次中位数） | 814.0 MiB（3 次最大） | 283.7 MiB | 107/107 PASS |
| 1000 万 | 10,005,023 | 10,125,093 | 115.47 s（单次） | 197.83 s（单次） | 3,474.1 MiB（3.39 GiB，单次） | 2.72 GiB（2,785.6 MiB） | 107/107 PASS |

- 1000 万规模：生成 81.90 s、ingest 70.95 s、transform 31.20 s、gold 3.80 s、quality 9.53 s。
- 10 倍数据（100 万 → 1000 万）：四阶段管道耗时约为 8.24 倍，峰值 RSS 约为 4.27 倍，工作区约为 9.82 倍，接近线性但内存增长慢于数据增长。
- 1000 万规模的四阶段管道中，**ingest 占 61.4%**、transform 占 27.0%、quality 占 8.2%、gold 占 3.3%；如果把生成阶段也算进端到端墙钟时间，generate 占 41.4%、ingest 占 35.9%。
- 所有运行结束后临时数据均已删除（`workdir_cleaned=true`，`cleanup_errors=[]`）；仓库只提交脚本、测试、报告与本次 JSON/Markdown 结果。

## 2. 方法与可复现性

### 2.1 机器与软件环境

| 项 | 值 |
| --- | --- |
| 机器 | ASUSTeK TX Gaming FX608JPR（笔记本电脑） |
| CPU | Intel Core i7-14650HX，16 物理核 / 24 逻辑核 |
| 内存 | 15.61 GiB（16,763,240,448 字节） |
| 操作系统 | Windows 11 家庭版中文版，版本 10.0.26200；`platform.platform()` = `Windows-11-10.0.26200-SP0` |
| 工作目录所在卷 | E:（NTFS，50 GB 卷）；运行时可用空间约 4.08–4.14 GiB（`disk_free_bytes_at_start`：10 万 4,442,066,944 B；100 万 4,375,814,144 B；1000 万 4,448,391,168 B） |
| Python | 3.12.14（MSC v.1944 64-bit） |
| DataPulse | 0.1.0 |
| DuckDB | 2.0.1 |
| PyArrow | 26.0.1 |
| psutil | 7.2.2 |
| 运行时间（UTC） | 10 万/100 万三轮重复：约 10:16–10:17:50；1000 万单轮：10:12:51–10:16:09；另有被重跑的早期 100 万/10 万单轮，不进入本报告数字 |

说明：这是一台开发机，未做 CPU 绑核、未清空操作系统文件缓存、未关闭后台程序，也没有独立采集 CPU 利用率；测量期间机器上可能存在其他开发/测试进程，因此时间数字包含共享环境噪声。10 万与 100 万各做了 3 次独立重复（每次重新生成数据、使用全新的临时目录），1000 万因耗时与磁盘占用只做 1 次；报告对各阶段给出 3 次重复的中位数与范围，1000 万给出单次值。

### 2.2 基准脚本与测量口径

- 入口：`benchmarks/benchmark_pipeline.py`（薄封装，直接运行时会把 `src/` 加入 `sys.path`），核心逻辑在 `src/datapulse/benchmarking.py`；不改动 `cli.py` 与既有业务流程。可用 `python -m datapulse.benchmarking` 或直接运行入口脚本。
- 流程：先用 `datapulse.generate.generate_dataset` 生成数据，再通过 `datapulse.runs` 的 `run_ingest_stage`、`run_transform_stage`、`run_gold_stage`、`run_quality_stage` 依次执行 ingest → transform → gold → quality。这四个阶段函数正是 `datapulse run` 调用的同一套阶段执行器，四阶段共享同一个 `run_id` 并写入 `ops.pipeline_runs`（每次运行的 `ops_pipeline_runs_for_run_id=4`）。基准不启动 CLI 子进程，因此**不包含** Python 解释器冷启动、Typer/Rich CLI 解析与 shell 进程开销，也不包含调度器开销。
- 计时：每阶段外层用 `time.perf_counter_ns()` 测墙钟耗时，精确到毫秒；`duration_ms_recorded` 是阶段结果里 `ops.pipeline_runs` 记录的同阶段耗时（只计阶段动作本身，不计元数据落库）。表格使用外层墙钟值；它包含阶段元数据写入 `ops.pipeline_runs` 的很小开销。`pipeline_duration_ms` 是四个阶段外层耗时之和；总耗时从一次运行的生成开始计入，包含 generate、四阶段管道以及少量大小统计开销，不含清理临时目录的时间。
- 运行模式：本基准使用全量模式（默认 `datapulse run` 路径，在合并前的全量阶段执行器上完成），ingest、transform、gold 均走全量重建，quality 执行全部 8 张表/107 项检查，`sample_limit` 使用默认值 5。当前代码已支持端到端 Silver/Gold 增量刷新（见 [ADR 0002](ADR/0002-incremental-silver-gold.md)），但本次未单独基准增量路径；本报告数字只代表全量重建路径。
- 内存：用 psutil 在后台线程每 50 ms 采样当前 Python 进程的 RSS（工作集），每阶段结束时取该阶段内采样峰值。它包含同进程内 DuckDB 与 PyArrow 的内存；阶段峰值包含之前阶段尚未归还给操作系统的内存，所以**不能简单相加**，也是近似值。总体峰值取整次运行中的最大值。
- 大小：磁盘大小是运行目录内实际文件字节数之和；Parquet 由现有管道以 ZSTD 压缩写入。`workspace_total_bytes` 是管道结束后 `raw + warehouse(Parquet) + warehouse.duckdb + reports` 的实际占用，不含运行中临时暂存目录（这些目录在成功提交后已被移动/清理）。各阶段后的大小记录在 JSON 的 `sizes_after` 中。
- 临时目录：脚本默认在系统临时目录下用 `tempfile.mkdtemp` 为每次重复创建独立目录；本次运行显式使用 `--workdir .tmp\bench`（位于仓库根目录下、被 `.gitignore` 忽略），结束后删除。没有写入主仓库的 `data/`。预检按 400 B/目标事件（最小 64 MiB）估算所需空间并检查可用磁盘；1000 万规模预估约 4.0 GB，实测工作区 2.92 GB。
- 可复现性：固定 `seed=42`、固定日期范围与脏数据比例；同参数下 manifest 的计数可复现。生成时间戳、临时目录随机名与运行时耗时当然不可复现，它们会记录在结果 JSON 中。

### 2.3 数据生成参数与实际规模

三档使用完全相同的生成器参数，仅改变 `sessions_per_day` 以命中目标规模；用户与商品维度固定，避免维度基数随规模变化干扰对比。

| 参数 | 10 万 | 100 万 | 1000 万 |
| --- | ---: | ---: | ---: |
| 目标有效事件（`--target-events`） | 100,000 | 1,000,000 | 10,000,000 |
| 天数（`--days`） | 30 | 30 | 30 |
| 日期范围（manifest） | 2026-11-29 ~ 2026-12-28 | 同左 | 同左 |
| `sessions_per_day` | 1,203 | 12,029 | 120,288 |
| 总会话数（天数 × 每日会话） | 36,090 | 360,870 | 3,608,640 |
| 用户数 / 商品数 | 20,000 / 5,000 | 20,000 / 5,000 | 20,000 / 5,000 |
| seed | 42 | 42 | 42 |
| duplicate_rate / late_rate / bad_rate | 0.01 / 0.01 / 0.002 | 同左 | 同左 |
| 每会话实际有效事件数 | 2.767636 | 2.774370 | 2.772519 |
| 实际有效事件（manifest `valid_events`） | 99,884 | 1,001,187 | 10,005,023 |
| Landing 事件原始行（`total_raw_rows`） | 101,102 | 1,013,218 | 10,125,093 |
| 迟到事件 | 841 | 8,748 | 89,581 |
| 重复事件行 | 1,000 | 10,015 | 100,051 |
| 注入坏事件行 | 218 | 2,016 | 20,019 |
| 清洗后订单（clean） | 2,009 | 20,387 | 202,674 |
| 其中 paid / cancelled | 1,777 / 232 | 18,036 / 2,351 | 178,644 / 24,030 |
| Landing 订单原始行 | 2,045 | 20,628 | 205,113 |
| 事件/订单 Landing 分区数 | 30 / 30 | 30 / 30 | 30 / 30 |

“目标有效事件”用于推算 `sessions_per_day = ceil(target / (days × 2.7711491328))`，其中 2.7711491328 来自生成器各阶段概率分支的理论期望；实际有效事件数受随机采样影响，以上表 manifest 数字为准。30 天而非 7 天是为了在相同分区语义下把单日事件量控制在可接受范围（1000 万规模约 33.75 万事件/天），同时让所有规模保持同一分区数。

### 2.4 复现命令

前提：已在仓库根目录建好 `.venv` 并安装项目依赖（及用于内存采样的 `psutil`）。在仓库根目录执行以下相对命令（将 `PYTHONPATH` 指向 `.\src`）：

```powershell
$env:PYTHONPATH = ".\src"
$python = ".\.venv\Scripts\python.exe"

# 10 万与 100 万：3 次重复，取中位数与范围
& $python benchmarks/benchmark_pipeline.py `
  --target-events 100000 --days 30 --users 20000 --products 5000 `
  --seed 42 --end-date 2026-12-28 --repeats 3 --workdir .tmp\bench `
  --json-out benchmarks\results\scale-100k.json --markdown-out benchmarks\results\scale-100k.md

& $python benchmarks/benchmark_pipeline.py `
  --target-events 1000000 --days 30 --users 20000 --products 5000 `
  --seed 42 --end-date 2026-12-28 --repeats 3 --workdir .tmp\bench `
  --json-out benchmarks\results\scale-1m.json --markdown-out benchmarks\results\scale-1m.md

# 1000 万：本次为单次运行（不传 --repeats，默认 1）
& $python benchmarks/benchmark_pipeline.py `
  --target-events 10000000 --days 30 --users 20000 --products 5000 `
  --seed 42 --end-date 2026-12-28 --workdir .tmp\bench `
  --json-out benchmarks\results\scale-10m.json --markdown-out benchmarks\results\scale-10m.md
```

更换机器复现时，把 `--workdir` 指向一个至少有约 4 GB 可用空间的临时/忽略目录即可（预检按 400 B/目标事件估算；1000 万实测工作区 2.92 GB）；脚本会在结束后自动清理数据。目标事件数可以用 `--sessions-per-day` 覆盖（此时不再按目标事件推算每日会话数），也可调整 `--sample-limit`、`--sample-interval-ms`；运行 `--help` 可查看全部选项（`--duplicate-rate`、`--late-rate`、`--bad-rate`、`--keep-workdir` 等）。

## 3. 实测结果

### 3.1 端到端与分阶段耗时

10 万与 100 万为 3 次重复的中位数，括号内为最小–最大；1000 万为单次运行。

| 阶段 | 10 万 | 100 万 | 1000 万 |
| --- | ---: | ---: | ---: |
| generate | 1.008 s (1.002–1.034) | 8.399 s (8.364–9.191) | 81.900 s |
| ingest | 2.053 s (1.543–2.097) | 7.655 s (7.367–7.830) | 70.948 s |
| transform | 1.553 s (1.414–2.406) | 4.177 s (3.056–4.210) | 31.199 s |
| gold | 0.447 s (0.341–0.708) | 0.737 s (0.617–0.887) | 3.795 s |
| quality | 0.915 s (0.819–0.984) | 1.501 s (1.415–1.557) | 9.525 s |
| 四阶段管道（单次运行记录值） | 5.159 s (4.810–5.311) | 14.021 s (12.918–14.070) | 115.467 s |
| 总耗时（generate + 管道 + 少量统计开销） | 6.543 s (6.255–6.703) | 22.739 s (22.516–22.852) | 197.825 s |

注意：管道耗时是每次运行 `ingest+transform+gold+quality` 之和的中位数，不等于上表各阶段中位数直接相加（中位数的和不等于和的中位数）；10 万、100 万各次单独运行的阶段值见结果 JSON 的 `runs[*].stages`。1000 万的原始行数口径下，总耗时 197.825 s 包含生成 81.9 s 与管道 115.467 s，另有约 0.46 s 的大小统计/收尾开销，不含清理临时目录。

端到端吞吐（以实际有效事件计）：

| 规模 | 有效事件/秒（总耗时） | 有效事件/秒（仅四阶段管道） | 每百万有效事件管道耗时 |
| --- | ---: | ---: | ---: |
| 10 万 | 15,266 | 19,361 | 51.65 s |
| 100 万 | 44,030 | 71,406 | 14.00 s |
| 1000 万 | 50,575 | 86,648 | 11.54 s |

### 3.2 内存峰值（psutil 采样 RSS）

| 阶段 | 10 万 | 100 万 | 1000 万 |
| --- | ---: | ---: | ---: |
| generate 阶段峰值 | 187.7 MiB（3 次最大） | 260.0 MiB（3 次最大） | 509.4 MiB |
| ingest 阶段峰值 | 206.1 MiB | 277.8 MiB | 600.4 MiB |
| transform 阶段峰值 | 420.9 MiB | 814.0 MiB | 3,474.1 MiB |
| gold 阶段峰值 | 262.3 MiB | 534.7 MiB | 1,755.9 MiB |
| quality 阶段峰值 | 287.2 MiB | 638.7 MiB | 2,911.3 MiB |
| 整次运行总体峰值 | 420.9 MiB | 814.0 MiB | 3,474.1 MiB |

峰值随阶段累积保留的 Python 分配器/DuckDB 内存而抬升，因此后一阶段峰值通常包含前面阶段的保留内存；例如 1000 万时 transform 的 3.39 GiB 是全局最高点，之后 gold、quality 的采样峰值低于它但仍较高。该口径无法区分“当前阶段新分配”与“之前未归还”，这也是 JSON 中同时给出 `rss_delta_bytes`（相对阶段开始时的增量）的原因；1000 万 transform 的阶段内增量为约 3.06 GiB，quality 约 2.72 GiB。

### 3.3 存储大小与行数

磁盘大小（管道结束后的工作目录实际占用，Parquet 为 ZSTD 压缩）：

| 产物 | 10 万 | 100 万 | 1000 万 |
| --- | ---: | ---: | ---: |
| Landing 原始数据合计 | 25.37 MiB | 244.93 MiB | 2,438.0 MiB（2.38 GiB） |
| ├─ events JSONL | 24.07 MiB | 241.23 MiB | 2,410.6 MiB |
| └─ orders CSV（含维度与 manifest 在内合计见左列） | 0.27 MiB | 2.66 MiB | 26.41 MiB |
| Bronze Parquet（含维度与 parse_errors） | 2.28 MiB | 18.20 MiB | 139.36 MiB |
| Silver Parquet（含隔离区与维度） | 1.96 MiB | 18.75 MiB | 206.41 MiB |
| Gold Parquet（4 张表） | 16.84 KiB | 19.10 KiB | 20.44 KiB |
| `warehouse.duckdb`（ops/视图） | 1.76 MiB | 1.76 MiB | 1.76 MiB |
| 质量报告 | 46.5 KiB | 46.6 KiB | 46.6 KiB |
| **工作目录合计** | **31.44 MiB（32,966,799 B）** | **283.74 MiB（297,483,714 B）** | **2,785.6 MiB / 2.72 GiB（2,920,954,820 B）** |

1000 万的原始数据占工作区约 87.5%；Bronze、Silver、Gold 合计约 345.8 MiB，相对原始 JSONL/CSV 约压缩 **7.05 倍**（仅事件原始 2,527,686,852 B 到 Silver 事件 207,733,276 B 约 12.17 倍）。工作区按有效事件归一化：10 万约 330 B/事件、100 万约 297 B/事件、1000 万约 292 B/事件。

行数对账（三档规模；更细的按表行数见结果 JSON）：

| 层 | 10 万 | 100 万 | 1000 万 |
| --- | ---: | ---: | ---: |
| Bronze events（可解析 JSON 行） | 101,075 | 1,012,994 | 10,122,817 |
| Bronze orders | 2,045 | 20,628 | 205,113 |
| Bronze parse_errors | 27 | 224 | 2,276 |
| Bronze 全部 Parquet 行（含 20,000 用户 + 5,000 商品） | 128,147 | 1,058,846 | 10,355,206 |
| Silver events | 99,884 | 1,001,187 | 10,005,023 |
| Silver orders | 2,009 | 20,387 | 202,674 |
| Silver quarantine events | 1,218 | 12,031 | 120,070 |
| Silver quarantine orders | 36 | 241 | 2,439 |
| Silver 全部 Parquet 行（含维度与隔离区） | 128,147 | 1,058,846 | 10,355,206 |
| Gold 总行数（daily / funnel / retention / hourly） | 1,108（33/165/212/698） | 1,155（33/165/212/745） | 1,166（33/165/209/759） |

质量门禁在三档的全部运行中均为 **8 个数据集、107 个检查项、107 PASS、0 FAIL**；1000 万的 bad/duplicate/迟到计数与 manifest 精确一致，Silver + Quarantine 行数守恒。

## 4. 按阶段的瓶颈分析

### 4.1 1000 万规模的实际时间去向

| 阶段 | 外层耗时 | 占四阶段管道 | 占含生成总耗时 | 规模从 100 万到 1000 万（10 倍数据）的耗时倍数 |
| --- | ---: | ---: | ---: | ---: |
| generate | 81.900 s | — | 41.4% | 9.75× |
| ingest | 70.948 s | 61.4% | 35.9% | 9.27× |
| transform | 31.199 s | 27.0% | 15.8% | 7.47× |
| gold | 3.795 s | 3.3% | 1.9% | 5.15× |
| quality | 9.525 s | 8.2% | 4.8% | 6.35× |
| 四阶段管道 | 115.467 s | 100% | 58.4% | 8.24× |

（占比按含生成的总耗时 197.825 s 和管道耗时 115.467 s 分别计算，存在四舍五入。）

**JSONL 逐行解析与 Python→PyArrow→Parquet 写入（ingest）是管道中最大的固定瓶颈。** 1000 万规模下 ingest 需要 70.95 s，处理约 1,012.5 万条原始事件行，折合约 14.3 万行/秒（包含 `json.loads`、dict 构造、按天 `pa.Table.from_pylist`、ZSTD 压缩写入 Parquet 以及视图注册）。当前实现对每个 Landing 日把整日事件读入 Python `list[dict]`，再一次性构建 Arrow 表并写一个 Parquet 文件，因此单阶段内存峰值只有约 600 MiB（30 天分摊后每天约 33.75 万事件），但 CPU 主要消耗在 Python 逐行解析和类型/元数据构造上，吞吐难以随 CPU 核数伸缩（基准是单进程）。100 万到 1000 万 ingest 增长 9.27 倍，基本线性。这是最值得优先优化的环节：可用 `pyarrow.json.read_json`/DuckDB `read_json`/Spark 原生 JSON 解析替代逐行 Python 解析，或改为流式批次摄取；这些会改变核心实现，本次基准未修改业务流程。

**transform 是第二瓶颈，也是内存峰值来源。** 31.20 s 处理 10,005,023 条 Silver 事件（约 32.1 万事件/秒），但峰值 RSS 3.39 GiB，且随数据量增长 4.27 倍（100 万 814 MiB → 1000 万 3,474 MiB），低于时间的线性增长。原因在 SQL：先按契约表达式给每行打标，再用 `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY landing_date, source_file, line_no)` 对全量事件做窗口去重，并把非法行、重复行、解析失败行 UNION 成隔离区。窗口排序/哈希与多份中间列放大内存；本基准使用全量模式（默认 `datapulse run` 路径）；当前代码已支持按落地日期/业务日期分区的端到端增量刷新（见 [ADR 0002](ADR/0002-incremental-silver-gold.md)），但本次未单独基准增量路径，此处数字只代表全量重建路径。10 倍数据时 transform 增长 7.47 倍，说明 DuckDB 的扫描/聚合有较好的摊销，但单机内存会成为全量路径下 1 亿条以上规模的上限。可行优化：对增量分区路径单独基准验证、在全量路径按落地日期分批物化并合并（降低窗口工作集）、在契约打分前裁剪列/提前过滤，或迁移到 Spark/Flink 的分布式/状态化去重。

**gold 聚合成本最低。** 3.80 s 扫描 Silver 事件与订单并产出 4 张表共 1,166 行；10 倍数据只增长 5.15 倍，因为主要成本是扫描与按 `(event_date, session_id)`/`(date, hour)` 分组，输出规模很小且 DuckDB 列式扫描、聚合效率高。它占管道 3.3%，不是瓶颈。

**quality 是第三位但不可忽略。** 9.53 s 执行 107 项检查，占管道 8.2%；10 倍数据（100 万 → 1000 万）耗时增长 6.35 倍，可能受益于文件缓存与 DuckDB 列裁剪。质量引擎对每张表逐项检查，很多检查各自扫描一遍 `silver.events`，`unique` 检查使用 `COUNT(*) OVER (PARTITION BY key)` 窗口并额外取样，重复扫描会随行数线性放大。当前 9.5 s 在总成本中不算主导，但如果质量规则、数据量继续增长，建议合并单表检查为一次扫描/多条聚合表达式、缓存唯一性与引用完整性结果，或在 Spark 侧用 Deequ/期望类库分布式执行。

**generate 不在 `datapulse run` 内，但占“生成 + 管道”总时间的 41.4%。** Python 模拟循环 + JSON 序列化在 1000 万规模下需要 81.9 s（约 12.2 万有效事件/秒），按天内存峰值约 509 MiB，10 倍规模耗时增长 9.75 倍，高度线性且 CPU 密集。如果只需复测管道，可复用已生成的 raw 数据而跳过 generate；但本基准为了每次重复都得到干净、可复现的数据，每轮都重新生成。1000 万规模下按天生成 120,288 个会话，单日内存受控；更大规模可以增加 `--days` 降低每日会话数，或为生成器引入更快序列化/并行化。

**小规模由固定开销主导。** 四阶段管道 10 万 → 100 万 → 1000 万分别为 5.16 s、14.02 s、115.47 s；归一化为每百万有效事件是 51.65 s、14.00 s、11.54 s。100 万到 1000 万仅 8.24 倍时间（数据 10 倍），说明 Python/duckdb 初始化、契约加载、固定 DDL/视图操作等开销在大规模被摊薄。因此不应把 10 万规模的耗时简单线性外推到更大数据量——固定开销占比较高。

### 4.2 扩展性观察

| 指标 | 100 万 | 1000 万 | 10 倍数据下的倍数 |
| --- | ---: | ---: | ---: |
| 四阶段管道耗时 | 14.021 s | 115.467 s | 8.24× |
| 总耗时（含生成） | 22.739 s | 197.825 s | 8.70× |
| 峰值 RSS | 814.0 MiB | 3,474.1 MiB | 4.27× |
| 工作区磁盘 | 283.74 MiB | 2,785.6 MiB | 9.82× |
| 有效事件数 | 1,001,187 | 10,005,023 | 9.99× |
| Landing 事件原始行 | 1,013,218 | 10,125,093 | 9.99× |

- 时间：除 generate/ingest 的 Python 固定成本外，DuckDB 阶段增长慢于数据增长，10 倍数据总耗时 8.7 倍；吞吐随规模上升后趋稳（总吞吐约 5.06 万有效事件/秒，管道约 8.66 万有效事件/秒）。
- 内存：1000 万实测峰值 3.39 GiB，约为 100 万（0.79 GiB）的 4.27 倍。但不能据此推断 1 亿规模一定安全：transform 的窗口去重、quality 的窗口检查与多表扫描会随行数增长，且本次 1000 万已经占用约 22% 的本机内存；1 亿规模需实测（很可能会溢出到磁盘或需要分布式执行）。
- 磁盘：工作区从 31.4 MiB → 283.7 MiB → 2,785.6 MiB，几乎线性（每有效事件约 292–330 B，其中原始 JSONL/CSV 占绝大部分）。本机测试时 E: 仅剩约 4.1 GiB，1000 万工作区峰值约 2.72 GiB，仍能完成并在结束后释放；若同时保留其他副本或做重复运行，需要更多磁盘。本次 1000 万实际完成，没有因磁盘/内存/时间中止。
- 成本讨论（无云端实测，仅做本机外推）：本机一次 1000 万端到端约 198 s，按有效事件约 20 s/百万；四阶段管道约 11.5 s/百万；工作区约 0.29 GB/百万有效事件（其中原始数据约 0.26 GB/百万）。因此本地重复跑基准的主要成本是磁盘（保留 raw+Parquet 四层）和单核墙钟时间；若在云上按机时付费，多数阶段是单进程 CPU 密集，增加核心数不会让 generate/ingest 线性加速，除非先把摄取与生成并行化/分布式化。1 亿的粗略线性外推（**推测，非实测**）约 29 GB 工作区、30 分钟级时间，并且 3.4 GiB × 10 的内存轨迹会超过本机 15.6 GiB，必须先做分区/分批或 Spark/Flink 化。

## 5. 向 Spark / Flink 演进建议

当前基准仍是单机 DuckDB + Python。以下是把同一链路迁移到分布式/流式时的方向，**本次均未实现，不能作为已完成能力引用**：

| 环节 | 当前实现 | Spark 方向 | Flink 方向 |
| --- | --- | --- | --- |
| 数据生成/接入 | Python 生成 JSONL/CSV 落地 | 保留 Python 生成器作为压测数据源；生产数据可用 Kafka/对象存储接入 | Redpanda/Kafka 作为事件源；使用 Flink Kafka source |
| Landing → Bronze 摄取 | Python 逐行 `json.loads` + PyArrow 写 Parquet | Spark `readStream.format("json")`/`from_json` 显式 schema，或批处理 `spark.read.json`；解析失败送死信/隔离路径；避免 Python UDF | Flink `JsonDeserializationSchema` 或 Table API `json_format`，配置 checkpoint 与事件时间 watermark；坏数据走 side output |
| Bronze → Silver 校验/去重 | DuckDB SQL：TRY_CAST、契约打分、`ROW_NUMBER` 去重、隔离 | Spark SQL/DataFrame 做类型转换、规则表达式与窗口去重；用 Delta Lake/Iceberg `MERGE` 实现幂等 upsert；隔离区单独写表 | KeyedProcessFunction 以 `event_id`/`order_id` 为 key 做去重，状态 TTL + checkpoint；迟到事件用 watermark/allowed lateness；数据质量失败走 side output |
| Gold 指标 | DuckDB SQL 读取 Silver 聚合 | Spark SQL 批处理或 Structured Streaming 聚合，结果写入 Delta/Iceberg 表；按事件日期/支付日期分区 | Flink Table/SQL 窗口聚合（事件时间），输出幂等到 OLAP/湖表；会话漏斗需会话窗口或按 session 状态聚合 |
| 质量门禁 | 自研 YAML 契约 + DuckDB 检查；107 项 | Deequ/Great Expectations/自研 Spark DataFrame 规则；质量结果作为作业失败条件 | Flink 指标/侧输出 + 外部质量服务；把关键规则下推到流式校验 |
| 编排与存储 | 本机 DuckDB + Parquet + Python CLI + Dagster 1.13 本地 4-op 编排（无远程调度/告警/容器） | Docker Compose + Spark + MinIO/S3/本地对象存储 + Airflow/Dagster；分区裁剪与文件合并 | Redpanda/Kafka + Flink + 对象存储/湖表；checkpoint/Savepoint 与监控告警 |
| 研发验证 | 本基准（单机、全量重建路径；增量路径未单独基准） | 用同一份 10 万/100 万/1000 万数据对比 Spark 本地模式耗时/内存/磁盘；再扩展到多节点 | 对比流批一致性（一数两算）、端到端延迟、故障恢复 |

建议的演进顺序（与本项目 M4 路线一致）：

1. **先解决 ingest 的 Python 逐行瓶颈**：在单机内先用 DuckDB `read_json` 或 PyArrow JSON reader 做对照实验，量化 JSONL 解析/写入的加速；这一步不需要引入分布式组件。
2. **量化单机增量路径并向湖表 MERGE 演进**：当前单机代码已通过 [ADR 0002](ADR/0002-incremental-silver-gold.md) 实现 Silver 按落地日分区、Gold 按业务日/队列分区的端到端增量刷新（本次未单独基准），下一步可先量化增量与回填路径在日常小批更新下的耗时/内存收益，再在分布式阶段引入 Delta Lake/Iceberg 增量 `MERGE`，保留隔离区与迟到语义。
3. **容器化 + 流式演示**：Docker Compose 启动 Redpanda/Kafka 与 Spark 或 Flink，使用生成器持续发送数据；用同一份源数据跑批与流两条路径，对比 Gold 指标一致性、端到端延迟和恢复时间。
4. **只在有数据支撑时上分布式**：当前 1000 万在本机 15.6 GiB 内存、4 GiB 可用磁盘、约 3.3 分钟内完成；只有目标规模、并发或 SLA 超过单机边界（例如 1 亿+、多租户、低延迟流式）时，Spark/Flink 的运维成本才值得付出。不要把本次本地基准包装成“生产大数据实战”。

## 6. 边界与不作宣称

1. **合成数据**：所有数据由 `datapulse.generate` 生成，分布固定、schema 固定（`events`/`orders` 宽度固定、JSONL 字段固定），没有真实业务倾斜、长尾、超宽事件、压缩包/嵌套 JSON、乱码字符集、网络传输或多租户隔离等复杂情况。
2. **单机、本地、无并发**：单台 Windows 11 笔记本、本地 NTFS 卷、单进程 Python + 内嵌 DuckDB；未测多节点、对象存储、网络文件系统、并发写入、故障注入、冷启动/缓存清空、CPU 利用率或 I/O 计数。机器上可能有其他进程共享资源，尤其 10 万/100 万早期单次数据出现波动，因此对它们做了 3 次重复；1000 万只做了一次。
3. **内存是采样近似**：psutil 每 50 ms 采样进程 RSS，可能漏掉极短的尖峰；RSS 包含 DuckDB/PyArrow 与 Python 分配器已保留的内存，阶段间不独立；没有记录 swap、磁盘溢出或独立子进程内存。
4. **计时口径**：基准在现有 Python 进程内调用与 `datapulse run` 相同的阶段执行器，因此不含 CLI 进程启动与调度器开销，但包含阶段元数据写入；没有单独测 `datapulse run` 子进程总耗时。所有数字是墙钟时间，不是 CPU time。
5. **没有做的优化/对比**：本次基准只测了全量重建路径，没有对当前代码已实现的端到端增量路径（[ADR 0002](ADR/0002-incremental-silver-gold.md)）单独基准；没有做 Parquet 分区布局对比实验（本轮沿用按 `dt=` 分区的 30 个 Landing/Bronze 分区），没有做 10 万/100 万/1000 万的多种子、多轮统计显著性分析，没有做 1 亿规模、没有做 Spark/Flink 流式实现、没有做流批一致性或延迟指标、没有做成本（美元）实测。M4 的 Docker、Kafka/Redpanda、PySpark/Flink 与流式一致性校验仍是未完成项。
6. **质量门禁范围**：107 项质量检查全部 PASS 只说明当前 YAML 契约覆盖的规则在本次合成数据上通过，不等于生产数据质量或系统正确性的完整保证。
7. **可复现性限制**：seed 固定使数据计数可复现，但耗时/内存受硬件、后台负载、文件缓存、DuckDB 版本与电源状态影响；在不同机器或版本上复现会得到不同数字。结果 JSON 中的 `command`、`environment`、`parameters`、`dataset` 与每阶段明细可用于核对。

## 7. 产物与验证

- 基准入口：[`benchmarks/benchmark_pipeline.py`](../benchmarks/benchmark_pipeline.py)
- 核心实现：[`src/datapulse/benchmarking.py`](../src/datapulse/benchmarking.py)
- 轻量单测：[`tests/test_benchmarking.py`](../tests/test_benchmarking.py)（生成器期望事件数、`sessions_per_day` 规划、目录/Parquet 统计、重复运行汇总、Markdown 渲染等纯函数；不运行真实大规模数据）
- 本次真实运行结果：
  - [`benchmarks/results/scale-100k.json`](../benchmarks/results/scale-100k.json) / [`scale-100k.md`](../benchmarks/results/scale-100k.md)（3 次重复）
  - [`benchmarks/results/scale-1m.json`](../benchmarks/results/scale-1m.json) / [`scale-1m.md`](../benchmarks/results/scale-1m.md)（3 次重复）
  - [`benchmarks/results/scale-10m.json`](../benchmarks/results/scale-10m.json) / [`scale-10m.md`](../benchmarks/results/scale-10m.md)（单次运行，完整成功）
- 端到端增量设计参考：[ADR 0002](ADR/0002-incremental-silver-gold.md)（说明当前增量架构；本次基准未测增量路径）
- 本地全量测试与 lint 通过；既有测试断言未做任何修改来掩盖回归。临时数据在 `.tmp\bench`（被忽略，运行结束后已删除），没有写入主仓库的 `data/`，也没有改动项目 `.venv`。

## 8. 已知限制与后续动作

- 若继续提高规模，优先实验：(a) ingest 改用向量化/原生 JSON 解析；(b) 对当前已实现的端到端增量路径（[ADR 0002](ADR/0002-incremental-silver-gold.md)）单独基准，并评估全量路径下分批物化以降低 3.39 GiB 级别的内存峰值；(c) quality 合并扫描；(d) 生成器复用 raw 或并行生成（仅在需要复测管道时）。
- 复测建议：在负载稳定的独占环境重新做 3 次以上重复并记录 CPU 利用率/磁盘 I/O；对比 Spark local[*] 与 Flink 本地 mini-cluster 使用同一份 10M 数据的墙钟时间、内存、磁盘与恢复行为。
- 本报告的结论仅适用于上述机器、版本、合成数据与单机实现；在对外简历/面试中请把它表述为“本地单机 1000 万条合成事件基准”，不要表述为生产级大数据性能。
