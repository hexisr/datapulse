# DataPulse 规模基准：1m

- 状态：**success**
- 生成时间 (UTC)：2026-12-28T10:17:50+00:00
- 复现命令：`python benchmarks/benchmark_pipeline.py --target-events 1000000 --days 30 --users 20000 --products 5000 --seed 42 --end-date 2026-12-28 --repeats 3 --workdir '.tmp\bench' --json-out 'benchmarks\results\scale-1m.json' --markdown-out 'benchmarks\results\scale-1m.md'`

## 环境

| 项 | 值 |
| --- | --- |
| 操作系统 | Windows-11-10.0.26200-SP0 |
| CPU | Intel(R) Core(TM) i7-14650HX |
| 物理 CPU 核数 | 16 |
| 逻辑 CPU 核数 | 24 |
| 内存 (RAM) | 15.61 GiB |
| 工作目录磁盘可用空间（开始时） | 4.08 GiB |
| Python | 3.12.14 |
| DataPulse | 0.1.0 |
| DuckDB | 2.0.1 |
| PyArrow | 26.0.1 |
| psutil | 7.2.2 |

## 参数与实际数据规模

| 项 | 值 |
| --- | --- |
| 目标事件数 | 1000000 |
| 天数 | 30 |
| 每日会话数（生成器参数） | 12029 |
| 用户数 | 20000 |
| 商品数 | 5000 |
| seed | 42 |
| 结束日期参数 | 2026-12-28 |
| 重复次数 | 3 |
| manifest 起始日期 | 2026-11-29 |
| manifest 结束日期 | 2026-12-28 |
| Landing 事件原始行数 | 1013218 |
| 合法事件数（manifest valid_events） | 1001187 |
| 迟到事件数 | 8748 |
| 重复事件行数 | 10015 |
| 注入坏事件行数 | 2016 |
| 订单原始行数 | 20628 |
| 清洗后订单数 (paid / cancelled) | 20387 (18036 paid / 2351 cancelled) |
| 实际事件/会话 | 2.77437 |

## 分阶段耗时与峰值内存

| 阶段 | 状态 | 耗时 (s) | 采样峰值 RSS (MiB) | 备注 |
| --- | --- | ---: | ---: | --- |
| generate（第 1 次） | success | 9.191 | 116.5 |  |
| ingest（第 1 次） | success | 7.830 | 212.1 |  |
| transform（第 1 次） | success | 3.056 | 718.6 |  |
| gold（第 1 次） | success | 0.617 | 493.7 |  |
| quality（第 1 次） | success | 1.415 | 574.3 |  |
| generate（第 2 次） | success | 8.399 | 222.8 |  |
| ingest（第 2 次） | success | 7.655 | 270.6 |  |
| transform（第 2 次） | success | 4.177 | 753.1 |  |
| gold（第 2 次） | success | 0.737 | 534.7 |  |
| quality（第 2 次） | success | 1.501 | 638.7 |  |
| generate（第 3 次） | success | 8.364 | 260.0 |  |
| ingest（第 3 次） | success | 7.367 | 277.8 |  |
| transform（第 3 次） | success | 4.210 | 814.0 |  |
| gold（第 3 次） | success | 0.887 | 496.5 |  |
| quality（第 3 次） | success | 1.557 | 559.0 |  |

### 多次运行汇总

| 阶段 | 样本数 | 最短 (s) | 中位数 (s) | 最长 (s) |
| --- | ---: | ---: | ---: | ---: |
| generate | 3 | 8.364 | 8.399 | 9.191 |
| ingest | 3 | 7.367 | 7.655 | 7.830 |
| transform | 3 | 3.056 | 4.177 | 4.210 |
| gold | 3 | 0.617 | 0.737 | 0.887 |
| quality | 3 | 1.415 | 1.501 | 1.557 |

## 输出大小

| 产物 | 大小 | 行数 |
| --- | ---: | ---: |
| Landing 原始数据 | 244.93 MiB | 见上表 |
| Bronze Parquet | 18.20 MiB | 1058846 |
| Silver Parquet | 18.75 MiB | 1058846 |
| Gold Parquet | 19.10 KiB | 1155 |
| DuckDB 仓库文件 | 1.76 MiB | — |
| 质量报告 | 46.58 KiB | — |
| 工作目录合计 | 283.70 MiB | — |

## 说明

- Durations are wall-clock milliseconds measured with time.perf_counter_ns(); per-stage durations for ingest, transform, gold and quality are also recorded by ops.pipeline_runs as duration_ms_recorded.
- RSS is sampled from the current Python process with psutil (default every 50 ms) and includes in-process DuckDB and PyArrow allocations. Values are approximate and a stage peak includes memory retained from earlier stages.
- ingest, transform, gold and quality use the same stage runners as datapulse run, share one run_id, and are executed in-process; no CLI subprocess or scheduler overhead is included.
- Each repeat regenerates data with the same seed in a fresh temporary directory; the workspace is deleted afterwards unless --keep-workdir is set.
- Synthetic data on a single local machine; results are not a claim about production-scale distributed systems.
