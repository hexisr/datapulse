# DataPulse 现场演示脚本（5 分钟 / 10 分钟）

> 本脚本针对 Windows PowerShell 环境与仓库最终已实现的 CLI 命令编写，所有命令、参数与默认路径均与源码一致。演示前建议在仓库根目录打开终端并准备一个浏览器窗口。

---

## 0. 演示前 1 分钟准备检查

在进入面试屏幕共享或录制前，切换到 DataPulse 仓库根目录检查环境：

```powershell
# 1. 激活虚拟环境（若 PowerShell 执行策略限制激活脚本，可直接调用 .\.venv\Scripts\datapulse.exe）
.\.venv\Scripts\Activate.ps1

# 2. 检查 CLI 可用性（全部可选依赖可通过 pip install -e ".[dev,dashboard,orchestration]" 安装）
datapulse version

# 3. 确认是否已有现成的 7 天参考数据（如没有，按下面脚本现场生成）
Test-Path data/warehouse.duckdb
```

> **提示**：**10 分钟完整演示**建议现场走完分阶段、端到端增量 no-op、回填窗口、`runs` / `retry`、可选 Dagster 与基准结论；**5 分钟紧凑演示**可直接跑 `generate` → `run` → `run --incremental`（展示全链路 no-op）→ `dashboard`，整个终端阶段只需几秒。

---

## 1. 5 分钟紧凑版演示脚本（适合线上面试屏幕共享）

> **时间分配**：0:00–0:45 架构图开场 → 0:45–2:15 全量生成运行 + 端到端增量 no-op 与 `runs` → 2:15–4:15 看板交互与口径讲解 → 4:15–5:00 质量门禁、基准摘要与诚实边界

### 第 1 步：架构开场（0:00 – 0:45）
- 屏幕展示 [../README.md](../README.md) 中的架构图（[images/architecture.svg](images/architecture.svg)）与 [ARCHITECTURE.md](ARCHITECTURE.md) 分层总览。
- **口述要点**：
  - “DataPulse 是基于 DuckDB + Parquet 的本地优先电商数据管道，全量使用固定种子的合成数据，不依赖外部容器即可复现。”
  - “重点打通五件事：坏数据容错隔离、迟到事件按业务日归属、YAML 契约同时驱动清洗与门禁、Landing 到 Gold 端到端分区增量与回填、以及运行历史/失败重试/Dagster 本地编排与千万级单机基准。”

### 第 2 步：一键运行、端到端增量 no-op 与历史查询（0:45 – 2:15）

在终端直接执行：

```powershell
# 1. 生成 7 天合成数据（seed=42，含重复、迟到、非法 JSON、业务异常）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 2. 默认全量串联：ingest -> transform -> gold -> quality（共享 run_id，失败即停）
datapulse run

# 3. 端到端增量验证（无新分区 → 全链路幂等 no-op）
datapulse run --incremental

# 4. 只读查询运行历史与水位线（不修改 DuckDB）
datapulse runs --limit 2
```

- **指给面试官看的终端输出**：
  1. `generate` 输出：事件与订单分别打印出 valid/clean、late、duplicate、bad rows，并生成 `data/raw/_manifest.json`。
  2. `datapulse run` 输出：四阶段（`ingest`、`transform`、`gold`、`quality`）共享同一个 `run_id`，`watermarks={'events': '2026-12-28', 'orders': '2026-12-28'}`，最后 `quality status: PASS`。
  3. `datapulse run --incremental` 输出：
     - `ingest detail`: `events new=0 skipped=7, orders new=0 skipped=7`
     - `transform detail`: `mode=incremental noop=True events rewritten=0 orders rewritten=0`
     - `gold detail`: `mode=incremental noop=True partitions rewritten=0`
     - `quality status: PASS`（强调：**无新分区时 Silver/Gold 任何 Parquet 都不会重写，但质量门禁仍会复核**）。
  4. `datapulse runs --limit 2`：只读展示最近两次运行记录、各阶段耗时摘要与 `ops.ingest_watermarks`。

### 第 3 步：看板交互与口径讲解（2:15 – 4:15）

```powershell
datapulse dashboard
```
浏览器打开 `http://localhost:8501`（若演示前已启动，直接切到浏览器并点击侧栏 `刷新数据`）。按从上到下顺序讲 4 个重点：

1. **侧边栏**：
   - `业务日期范围` 默认是首个有订单日 `2026-12-22 ~ 2026-12-28`。
   - **关键交互**：把开始日期前移至 `2026-12-19`，展示 `12-19 ~ 12-21` 有流量与漏斗但 GMV 为 0——这就是被识别为 `is_late=true` 的非转化迟到会话，落盘在 22 日之后但正确归属到发生日；随后调回 `2026-12-22 ~ 2026-12-28`。
   - 指出侧栏底部的**质量门禁**摘要（`PASS · 8 张表 · 107 项检查 · 0 阻断失败`）。
2. **顶部 6 张 KPI 卡**：
   - 7 天参考运行全量 GMV 约 **¥389,478**（精确值 **¥389,477.62**）、支付订单 **676** 笔、销售件数、客单价（AOV）、会话支付转化率、订单取消率。
   - 强调：**收入按 `paid_date` 归属，取消单不计入 GMV 但计入取消率分母**。
3. **每日 GMV 趋势 & 会话转化漏斗**：
   - 会话级严格顺序漏斗（`浏览 → 商详 → 加购 → 结算 → 支付`），最终 `支付` 会话数恰好为 **676**，与支付订单数严格对齐。
4. **首购留存热力图 & 分时流量成交**：
   - `D0` 恒为 100%，只展示可观测的 `D0–D7`（右侧留白不误标 0）；分时图左轴柱状 GMV、右轴折线事件数。

### 第 4 步：质量门禁、基准结论与诚实收尾（4:15 – 5:00）
- 滚至底部 `数据质量门禁` 面板：8 张表（4 Silver + 4 Gold）、107 项检查全部 `PASS`、`0 / 0` 阻断失败/告警。
- 按 `Ctrl+C` 停止看板（或切回文档），用两句话收尾：
  > “以上就是完整本地闭环。工程化方面 M0–M3 已经全部落地：端到端增量与回填、只读运行历史 `runs`、失败重试与血缘 `retry`、以及 Dagster 本地 4-op 编排；M4 也在单机完成了 10 万 / 100 万 / 1000 万实测基准（1000 万有效事件四阶段 115.5 秒、峰值 RSS 3.39 GiB、107/107 PASS，瓶颈集中在 ingest 的 Python JSON 解析）。诚实的边界也很清楚：retention 是全局重算后按队列对比写回、维度小表全量刷新、增量不做 CDC upsert、Dagster 路径目前仅 ingest 支持 incremental，而 Prefect、Spark/Flink/Kafka 流式、远程调度/告警/容器与 1 亿级云端基准尚未实现。”

---

## 2. 10 分钟完整版演示脚本（深度技术面 / 作品集录屏脚本）

> **时间分配**：0:00–1:00 结构与契约 → 1:00–3:00 分阶段运行与对账 → 3:00–5:30 端到端增量、回填、`runs`/`retry` 与可选 Dagster → 5:30–7:45 看板深讲 → 7:45–9:15 基准摘要、测试与 CI → 9:15–10:00 边界收尾

### 阶段 1：工程结构与契约展示（0:00 – 1:00）
- 展示 [../README.md](../README.md) 仓库结构与 [images/architecture.svg](images/architecture.svg)：
  - `src/datapulse/`：核心管道、增量状态（`changes.py`）、运维查询与重试（`history.py`、`retry.py`）、Dagster 本地编排（`orchestration/dagster_job.py`）与基准模块（`benchmarking.py`）
  - `contracts/`：8 份 YAML 质量契约；`sql/gold/`：4 个独立 Gold SQL 模型
  - `benchmarks/`：基准入口脚本与 `benchmarks/results/` 三档实测结果
  - `tests/`：**11 个测试文件、86 个 pytest 用例**
- 快速打开 [../contracts/silver_orders.yaml](../contracts/silver_orders.yaml) 与 [../sql/gold/funnel_daily.sql](../sql/gold/funnel_daily.sql)，点出“**单一契约复用**”与“**单一 Gold SQL 注入日期谓词支持增量**”。

### 阶段 2：分阶段运行与全链路对账（1:00 – 3:00）

```powershell
# 1. 生成 7 天参考数据
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 2. Landing -> Bronze（容错解析）
datapulse ingest

# 3. Bronze -> Silver + Quarantine（全量重建；支持显式 --incremental / --full）
datapulse transform

# 4. Silver -> Gold（4 张指标集市表；支持显式 --incremental / --full）
datapulse gold

# 5. 独立质量门禁复核
datapulse quality
```

- **逐层核对终端数字**：
  - `ingest`：`event_raw_rows=39369`、`parse_errors=10 ({'events': 10})`、`order_raw_rows=772`。
  - `transform`：`38905 events (389 late)`、`quarantine events: 474 rows (76 invalid, 388 duplicates, 10 parse errors)`；`759 orders`、`quarantine orders: 13 rows (6 invalid, 7 duplicates, 0 parse errors)`。
  - `gold`：`daily_metrics=10, funnel_daily=50, retention_cohort=28, hourly_metrics=190`，`GMV=389,477.62 | paid_orders=676`。
  - `quality`：8 张表 / 107 项检查全部 `PASS`；查看报告头部：
    ```powershell
    Get-Content data/reports/quality/quality_report.md -TotalCount 30
    ```

### 阶段 3：端到端增量 no-op、回填窗口、`runs` / `retry` 与可选 Dagster（3:00 – 5:30）

```powershell
# 1. 端到端增量无变更 no-op（ingest / transform / gold 均不重写 Parquet，quality 仍复核）
datapulse run --incremental

# 2. 历史日期范围回填：只替换 12-22 ~ 12-24 的 Bronze 分区，并增量刷新受影响的 Silver 落地分区
#    与 Gold 业务日期窗口；水位线保持 2026-12-28 只进不退
datapulse backfill --start-date 2026-12-22 --end-date 2026-12-24

# 3. 只读查看运行历史、阶段摘要与水位线（支持 --status / --stage / --run-id / --json）
datapulse runs --limit 5
```

- **讲解要点**：
  - `backfill --start-date 2026-12-22 --end-date 2026-12-24` 会在终端直接输出 `transform detail` 与 `gold detail` 重写的分区数量（仅受影响窗口，非受影响落地/业务分区 mtime 不变），同时 `ops.ingest_watermarks` 维持 `2026-12-28` 不回退。
  - `datapulse runs` 以 DuckDB 只读模式查询 `ops.pipeline_runs`、`ops.ingest_watermarks` 与 `ops.pipeline_retries`，既不创建也不修改数据库文件。
  - **失败重试（`datapulse retry`）演示说明**：
    - 可向面试官说明（或在有失败 `run_id` 时直接执行）：
      ```powershell
      # 查询失败运行
      datapulse runs --status failed --limit 3
      # 从失败阶段重试（分配新 run_id，写入 ops.pipeline_retries 血缘；跳过阶段不写假成功）
      datapulse retry --run-id <failed_run_id>
      # 也可指定 --from-stage 回退到更早阶段（不可晚于失败阶段）
      datapulse retry --run-id <failed_run_id> --from-stage transform
      ```
    - 主动点出边界：`retry` 不自动恢复历史路径参数或原始 `ingest` 模式（从 `ingest` 重试默认走全量），被跳过的上游阶段不写假成功记录。
  - **可选：Dagster 1.13 本地 4-op 编排**（若时间充裕或面试官关心编排器）：
    ```powershell
    datapulse dagster
    # 或模块入口：python -m datapulse.orchestration.dagster_job
    # 或本地 UI：dagster dev -f src/datapulse/orchestration/dagster_job.py
    ```
    - 指出 4 个 op（`ingest → transform → gold → quality`）共享 Dagster `run_id` 写入 `ops.pipeline_runs`，任一 op（含质量门禁）失败即终止并跳过下游。
    - **必须主动说明的边界**：Dagster 路径中只有 `ingest_op` 透传 `settings.incremental`，`transform_op` 和 `gold_op` 仍走默认全量，因此不宣称 Dagster 路径是端到端增量。

### 阶段 4：看板深讲与 CSV 导出（5:30 – 7:45）

```powershell
datapulse dashboard
```
按 5 分钟版节奏浏览 `http://localhost:8501`，重点补充两个细节：
1. 展开底部的 **`日指标明细与导出`**：说明底层 `gmv_cents` 存整型分（38,947,762），明细表与 `下载日指标 CSV` 保留两位小数（合计 ¥389,477.62），顶部 KPI 卡为保持版面紧凑取整显示（¥389,478）。
2. 将侧栏日期前移到 `12-19 ~ 12-28`，结合 12-19 ~ 12-21 的零 GMV 迟到流量日，简述“**按会话整体注入迟到，避免单事件错位导致漏斗支付会话与订单数对不上**”的建模与调试故事。

### 阶段 5：规模基准摘要、测试与 CI 闭环（7:45 – 9:15）

切回终端按 `Ctrl+C` 停止看板：

1. **打开 [BENCHMARKS.md](BENCHMARKS.md) 结论摘要表**：
   - 展示本地单机真实跑完的 100k / 1M / 10M 对比：10M 有效事件 **10,005,023** 条，四阶段管道 **115.467 s**、含生成总耗时 **197.825 s**、峰值 RSS **3.39 GiB**、工作区磁盘 **2.72 GiB**、质量门禁 **107/107 PASS**。
   - 一句话讲透瓶颈：`ingest` 占四阶段 61.4%（Python 逐行 `json.loads`），`transform` 占 27.0% 也是 3.39 GiB 内存峰值来源，`gold` 仅占 3.3%；强调这是单机本地合成数据基准，向 Spark / Flink 演进前应先用 DuckDB / PyArrow 原生 JSON 解析优化单机摄取。
2. **展示测试与静态检查**（时间紧张时可展示最后几行结果或只跑 `ruff` + 目标测试文件）：
   ```powershell
   .\.venv\Scripts\ruff.exe check .
   .\.venv\Scripts\python.exe -m pytest
   ```
   - 说明当前共有 **86 个 pytest 测试（11 个测试文件）**且本地与 `ruff` 全部通过；打开 [../.github/workflows/ci.yml](../.github/workflows/ci.yml) 说明 CI 安装 `.[dev,dashboard,orchestration]` 并运行 `ruff` 与 `pytest`（此前 56 测试版本远端已绿，当前 86 测试版本推送后触发远端验证，实时状态见 README 徽章）。

### 阶段 6：边界总结与收尾（9:15 – 10:00）
- 诚实收尾：M0–M3 全部完成，M4 本地 10M 基准已完成；未实现项包括 Prefect、Spark / Flink / Kafka 流式作业、远程调度 / 告警 / 容器部署、CDC / upsert、1 亿级与云端基准、带旁白完整录屏。随后转入面试官问答。

---

## 3. 错误兜底与应急预案

| 故障现象 | 可能原因 | 现场兜底处理（PowerShell / 演示切换） |
| --- | --- | --- |
| `datapulse` 报“无法加载文件...因为在此系统上禁止运行脚本” | Windows PowerShell 默认禁止执行 `.ps1` 激活脚本 | 不执行 `Activate.ps1`，改用 `.\.venv\Scripts\datapulse.exe run` 或 `.\.venv\Scripts\python.exe -m datapulse.cli run` |
| `datapulse dagster` 提示 Dagster 未安装 | 未安装 `orchestration` 可选依赖 | 运行 `pip install -e ".[dev,dashboard,orchestration]"`；若演示时间紧，直接跳过 Dagster，展示 `datapulse runs` 与 `src/datapulse/orchestration/dagster_job.py` 源码 |
| `datapulse dashboard` 报错端口 `8501` 被占用 | 上一次 Streamlit 进程未关闭或本机端口冲突 | 换端口启动：`datapulse dashboard --port 8502`，访问 `http://localhost:8502` |
| 看板打开后提示 `无法读取 Gold 指标表` 或图表为空 | 尚未运行管道或路径不一致 | 先运行 `datapulse generate ...` 与 `datapulse run`；若使用自定义路径，显式传 `--db` 与 `--quality-report` |
| 浏览器白屏、卡死或本地渲染异常 | 浏览器或 Streamlit 临时异常 | 立即切换到仓库自带的 10 帧真实看板 GIF [images/demo.gif](images/demo.gif) 或静态全页截图 [images/dashboard.png](images/dashboard.png)，并配合终端查看 `data/reports/quality/quality_report.md` |
| Windows 报错无法识别时区 `Asia/Shanghai` | 使用了缺少 `tzdata` 的全局 Python | 确认调用的是 `.venv` 内的 Python（项目依赖已含 `tzdata>=2024.1`） |
| **演示超时预警**（第 3 分钟还没进入看板） | 命令行细节展开过多 | 跳过分阶段与 Dagster，只跑 `datapulse run` + `datapulse run --incremental` + `datapulse runs --limit 2`，立刻切入看板与 `BENCHMARKS.md` 摘要 |

---

## 4. 演示结束语与常见即时追问

### 结束语参考
> “以上就是 DataPulse 从合成数据源、容错入库、契约清洗隔离、端到端分区增量、失败重试与本地 Dagster 编排，到质量门禁、千万级单机基准和看板的完整演示。这个项目没有堆砌没有真实负载的分布式组件，而是先把分层建模、精确对账、增量闭包、幂等回填和性能剖析这些数据工程基本功打穿并写进 86 个自动化测试里。接下来我可以结合您最关心的模块直接走读源码。”

### 演示后高频即时追问（简答版）
1. **“为什么看板上日指标 GMV 加起来是 ¥389,477.62，KPI 卡显示 ¥389,478？”**
   - 答：底层 `gmv_cents` 全部存整型“分”（38,947,762 分），看板顶部卡片 `_money()` 用 `:,.0f` 做整数四舍五入以保持版面紧凑，底部明细表与 CSV 导出保留两位小数。
2. **“端到端增量时，如果新增了用户维度或晚到的订单，历史孤儿事件会被重新算对吗？”**
   - 答：会。[src/datapulse/transform.py](../src/datapulse/transform.py) 在增量模式下会先重建维度小表并求新旧 `user_id` / `product_id` 对称差，反查引用这些键的历史 Bronze 落地分区；重算脏订单分区后再求有效 `order_id` 对称差反查事件分区；并向更晚落地分区传播跨分区重复主键闭包，保证增量结果与全量重建逐行等价（有 `tests/test_incremental_end_to_end.py` 回归断言）。
3. **“为什么 `retention_cohort` 不是纯增量聚合，而 Dagster 路径也不是端到端增量？”**
   - 答：两处都是有意做出的透明边界：第一，首购队列依赖每个用户全历史最早支付日和全局最大支付日，所以订单变化时先重算 retention SQL、再按 `cohort_date` 逐行对比仅写回变化队列文件；第二，`dagster_job.py` 当前只把 `settings.incremental` 传给 `ingest_op`，`transform_op` / `gold_op` 仍调用默认全量阶段，端到端增量统一走 `datapulse run --incremental` 和 `backfill`。
4. **“`datapulse retry` 重试时，之前已经成功的阶段怎么处理？历史路径会自动记下来吗？”**
   - 答：重试会生成新的 `run_id`，从最早失败阶段（或 `--from-stage` 指定的更早阶段）开始执行到 `quality`，血缘记录在 `ops.pipeline_retries` 与阶段 `summary_json` 中；**跳过的前序阶段不会执行，也不会写入假成功记录**。`ops.pipeline_runs` 不存储命令行路径与原始 ingest 模式，所以重试不自动恢复历史路径或增量模式，需要调用方传入一致的路径。
5. **“单机 1000 万数据跑完要 3 分钟，如果数据量再涨 10 倍到 1 亿，你们会先改哪一步？”**
   - 答：根据 [BENCHMARKS.md](BENCHMARKS.md) 的实测剖析，不会一上来硬上集群：第一步先把占四阶段 61.4% 的 Python 逐行 JSON 解析替换为 DuckDB `read_json` 或 PyArrow 原生 JSON reader；第二步在批量场景启用我们已实现的按 `landing_date` 分区增量来压低 `transform` 的 3.39 GiB 窗口内存峰值；第三步合并 `quality` 的单表重复扫描；只有突破单机内存/吞吐或出现实时低延迟 SLA 时，才迁移到 Spark / Flink + Kafka。
