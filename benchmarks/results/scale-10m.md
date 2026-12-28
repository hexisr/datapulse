# DataPulse 规模基准：10m

- 状态：**success**
- 生成时间 (UTC)：2026-12-28T10:16:09+00:00
- 复现命令：`python benchmarks/benchmark_pipeline.py --target-events 10000000 --days 30 --users 20000 --products 5000 --seed 42 --end-date 2026-12-28 --workdir '.tmp\bench' --json-out 'benchmarks\results\scale-10m.json' --markdown-out 'benchmarks\results\scale-10m.md'`

## 环境

| 项 | 值 |
| --- | --- |
| 操作系统 | Windows-11-10.0.26200-SP0 |
| CPU | Intel(R) Core(TM) i7-14650HX |
| 物理 CPU 核数 | 16 |
| 逻辑 CPU 核数 | 24 |
| 内存 (RAM) | 15.61 GiB |
| 工作目录磁盘可用空间（开始时） | 4.14 GiB |
| Python | 3.12.14 |
| DataPulse | 0.1.0 |
| DuckDB | 2.0.1 |
| PyArrow | 26.0.1 |
| psutil | 7.2.2 |

## 参数与实际数据规模

| 项 | 值 |
| --- | --- |
| 目标事件数 | 10000000 |
| 天数 | 30 |
| 每日会话数（生成器参数） | 120288 |
| 用户数 | 20000 |
| 商品数 | 5000 |
| seed | 42 |
| 结束日期参数 | 2026-12-28 |
| 重复次数 | 1 |
| manifest 起始日期 | 2026-11-29 |
| manifest 结束日期 | 2026-12-28 |
| Landing 事件原始行数 | 10125093 |
| 合法事件数（manifest valid_events） | 10005023 |
| 迟到事件数 | 89581 |
| 重复事件行数 | 100051 |
| 注入坏事件行数 | 20019 |
| 订单原始行数 | 205113 |
| 清洗后订单数 (paid / cancelled) | 202674 (178644 paid / 24030 cancelled) |
| 实际事件/会话 | 2.772519 |

## 分阶段耗时与峰值内存

| 阶段 | 状态 | 耗时 (s) | 采样峰值 RSS (MiB) | 备注 |
| --- | --- | ---: | ---: | --- |
| generate | success | 81.900 | 509.4 |  |
| ingest | success | 70.948 | 600.4 |  |
| transform | success | 31.199 | 3474.1 |  |
| gold | success | 3.795 | 1755.9 |  |
| quality | success | 9.525 | 2911.3 |  |

## 输出大小

| 产物 | 大小 | 行数 |
| --- | ---: | ---: |
| Landing 原始数据 | 2.38 GiB | 见上表 |
| Bronze Parquet | 139.36 MiB | 10355206 |
| Silver Parquet | 206.41 MiB | 10355206 |
| Gold Parquet | 20.44 KiB | 1166 |
| DuckDB 仓库文件 | 1.76 MiB | — |
| 质量报告 | 46.63 KiB | — |
| 工作目录合计 | 2.72 GiB | — |

## 说明

- Durations are wall-clock milliseconds measured with time.perf_counter_ns(); per-stage durations for ingest, transform, gold and quality are also recorded by ops.pipeline_runs as duration_ms_recorded.
- RSS is sampled from the current Python process with psutil (default every 50 ms) and includes in-process DuckDB and PyArrow allocations. Values are approximate and a stage peak includes memory retained from earlier stages.
- ingest, transform, gold and quality use the same stage runners as datapulse run, share one run_id, and are executed in-process; no CLI subprocess or scheduler overhead is included.
- Each repeat regenerates data with the same seed in a fresh temporary directory; the workspace is deleted afterwards unless --keep-workdir is set.
- Synthetic data on a single local machine; results are not a claim about production-scale distributed systems.
