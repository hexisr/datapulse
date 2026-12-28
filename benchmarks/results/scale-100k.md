# DataPulse 规模基准：100k

- 状态：**success**
- 生成时间 (UTC)：2026-12-28T10:16:39+00:00
- 复现命令：`python benchmarks/benchmark_pipeline.py --target-events 100000 --days 30 --users 20000 --products 5000 --seed 42 --end-date 2026-12-28 --repeats 3 --workdir '.tmp\bench' --json-out 'benchmarks\results\scale-100k.json' --markdown-out 'benchmarks\results\scale-100k.md'`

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
| 目标事件数 | 100000 |
| 天数 | 30 |
| 每日会话数（生成器参数） | 1203 |
| 用户数 | 20000 |
| 商品数 | 5000 |
| seed | 42 |
| 结束日期参数 | 2026-12-28 |
| 重复次数 | 3 |
| manifest 起始日期 | 2026-11-29 |
| manifest 结束日期 | 2026-12-28 |
| Landing 事件原始行数 | 101102 |
| 合法事件数（manifest valid_events） | 99884 |
| 迟到事件数 | 841 |
| 重复事件行数 | 1000 |
| 注入坏事件行数 | 218 |
| 订单原始行数 | 2045 |
| 清洗后订单数 (paid / cancelled) | 2009 (1777 paid / 232 cancelled) |
| 实际事件/会话 | 2.767636 |

## 分阶段耗时与峰值内存

| 阶段 | 状态 | 耗时 (s) | 采样峰值 RSS (MiB) | 备注 |
| --- | --- | ---: | ---: | --- |
| generate（第 1 次） | success | 1.034 | 75.5 |  |
| ingest（第 1 次） | success | 2.097 | 164.1 |  |
| transform（第 1 次） | success | 1.553 | 293.9 |  |
| gold（第 1 次） | success | 0.341 | 245.7 |  |
| quality（第 1 次） | success | 0.819 | 265.4 |  |
| generate（第 2 次） | success | 1.002 | 174.5 |  |
| ingest（第 2 次） | success | 1.543 | 200.6 |  |
| transform（第 2 次） | success | 2.406 | 420.9 |  |
| gold（第 2 次） | success | 0.447 | 262.3 |  |
| quality（第 2 次） | success | 0.915 | 287.2 |  |
| generate（第 3 次） | success | 1.008 | 187.7 |  |
| ingest（第 3 次） | success | 2.053 | 206.1 |  |
| transform（第 3 次） | success | 1.414 | 372.2 |  |
| gold（第 3 次） | success | 0.708 | 257.4 |  |
| quality（第 3 次） | success | 0.984 | 281.6 |  |

### 多次运行汇总

| 阶段 | 样本数 | 最短 (s) | 中位数 (s) | 最长 (s) |
| --- | ---: | ---: | ---: | ---: |
| generate | 3 | 1.002 | 1.008 | 1.034 |
| ingest | 3 | 1.543 | 2.053 | 2.097 |
| transform | 3 | 1.414 | 1.553 | 2.406 |
| gold | 3 | 0.341 | 0.447 | 0.708 |
| quality | 3 | 0.819 | 0.915 | 0.984 |

## 输出大小

| 产物 | 大小 | 行数 |
| --- | ---: | ---: |
| Landing 原始数据 | 25.37 MiB | 见上表 |
| Bronze Parquet | 2.28 MiB | 128147 |
| Silver Parquet | 1.96 MiB | 128147 |
| Gold Parquet | 16.84 KiB | 1108 |
| DuckDB 仓库文件 | 1.76 MiB | — |
| 质量报告 | 46.50 KiB | — |
| 工作目录合计 | 31.44 MiB | — |

## 说明

- Durations are wall-clock milliseconds measured with time.perf_counter_ns(); per-stage durations for ingest, transform, gold and quality are also recorded by ops.pipeline_runs as duration_ms_recorded.
- RSS is sampled from the current Python process with psutil (default every 50 ms) and includes in-process DuckDB and PyArrow allocations. Values are approximate and a stage peak includes memory retained from earlier stages.
- ingest, transform, gold and quality use the same stage runners as datapulse run, share one run_id, and are executed in-process; no CLI subprocess or scheduler overhead is included.
- Each repeat regenerates data with the same seed in a fresh temporary directory; the workspace is deleted afterwards unless --keep-workdir is set.
- Synthetic data on a single local machine; results are not a claim about production-scale distributed systems.
