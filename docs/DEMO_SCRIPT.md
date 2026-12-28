# DataPulse 现场演示脚本（5 分钟 / 10 分钟）

> 本脚本针对 Windows PowerShell 环境与实际已实现的 CLI 命令编写，所有命令、参数与默认路径均与仓库代码一致。演示时建议提前在仓库根目录打开终端并准备一个浏览器窗口。

---

## 0. 演示前 1 分钟准备检查

在进入面试屏幕共享或录制前，先切换到 DataPulse 仓库根目录检查环境：

```powershell
# 1. 激活虚拟环境（若 PowerShell 执行策略限制激活脚本，可直接用 .\.venv\Scripts\datapulse.exe）
.\.venv\Scripts\Activate.ps1

# 2. 检查 CLI 可用性
datapulse version

# 3. 确认是否已有现成的 7 天参考数据（如没有，按下面脚本现场生成）
Test-Path data/warehouse.duckdb
```

> **提示**：为了避免演示时临时等待或突发异常，**10 分钟完整演示**推荐清空/重建展示全流程；**5 分钟快讲**可以直接在“刚跑完或现成数据”的基础上展示 `datapulse run --incremental` + `dashboard` 即可，若需现场跑全流程也只需几秒。

---

## 1. 5 分钟紧凑版演示脚本（适合线上面试屏幕共享）

> **时间分配**：0:00–0:45 背景与架构图 → 0:45–2:15 一键生成与运行管道 → 2:15–4:15 看板核心图表与口径讲解 → 4:15–5:00 质量报告与边界总结

### 第 1 步：架构开场（0:00 – 0:45）
- 屏幕展示 [../README.md](../README.md) 中的架构图（[images/architecture.svg](images/architecture.svg)）与 [ARCHITECTURE.md](ARCHITECTURE.md) 的分层说明。
- **口述要点**：
  - “DataPulse 是基于 DuckDB + Parquet 的本地优先电商数据管道，全量使用固定种子的合成数据。”
  - “重点解决四件事：坏数据容错隔离、迟到事件按发生日归属、YAML 契约同时驱动清洗和门禁、运行元数据与水位线增量。”

### 第 2 步：一键生成并串联运行（0:45 – 2:15）

在终端直接执行：

```powershell
# 生成 7 天合成数据（seed=42，含重复、迟到、非法 JSON、业务异常）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 一键串联 ingest -> transform -> gold -> quality
datapulse run
```

- **指给面试官看的终端输出**：
  1. `generate` 输出：事件与订单分别打印出 valid/clean、late、duplicate、bad rows，并生成 `data/raw/_manifest.json`。
  2. `run` 输出：4 个阶段（`ingest`、`transform`、`gold`、`quality`）共享同一个 `run_id`，打印各自耗时和 `watermarks={'events': '2026-12-28', 'orders': '2026-12-28'}`，最后 `quality status: PASS`。
- **顺带验证幂等重跑（可选 10 秒）**：
  ```powershell
  datapulse run --incremental
  ```
  指出输出中的 `events new=0 skipped=7, orders new=0 skipped=7`，说明水位线已生效，增量触发严格幂等 no-op。

### 第 3 步：看板交互与口径讲解（2:15 – 4:15）

```powershell
datapulse dashboard
```
浏览器打开 `http://localhost:8501`（若演示前已启动，直接切到浏览器窗口并点击侧栏 `刷新数据`）。按从上到下顺序讲 4 个重点：

1. **侧边栏**：
   - 指明 `业务日期范围` 默认是首个有订单日 `2026-12-22 ~ 2026-12-28`。
   - **关键演示动作**：把开始日期向前拉到 `2026-12-19`，说明 `12-19 ~ 12-21` 这 3 天出现流量和漏斗但 GMV 为 0——这就是被识别为 `is_late=true` 的非转化迟到会话，它们落盘在 22 号之后但正确归属到了发生日。然后改回 `2026-12-22 ~ 2026-12-28`。
   - 指出侧栏底部的**质量门禁**摘要（`PASS · 8 张表 · 107 项检查 · 0 项阻断失败`）与口径提示。
2. **顶部 6 张 KPI 卡**：
   - 点出全量 7 天参考运行数据：GMV 约 **¥389,478**（精确值 ¥389,477.62）、支付订单 **676** 笔、销售件数、客单价（AOV）、会话支付转化率、订单取消率。
   - 强调：**收入按支付日 `paid_date` 归属，取消单不计入 GMV 但计入取消率分母**。
3. **每日 GMV 趋势 & 会话转化漏斗**：
   - 强调漏斗是**会话级严格顺序漏斗**（`浏览 → 商详 → 加购 → 结算 → 支付`），最后一层 `支付` 会话数恰好等于 **676**，与支付订单数严格对齐。
4. **首购留存热力图 & 分时流量成交**：
   - 留存热力图：`D0` 恒为 100%，只展示可观测的 `D0–D7`（右侧斜切留白说明没有把未到来日期错标为 0）。
   - 分时图：左轴柱状 GMV、右轴折线事件数，展示白天到晚间的流量峰值规律。

### 第 4 步：质量门禁面板与诚实收尾（4:15 – 5:00）
- 滚到页面最底部 `数据质量门禁` 面板：展示 8 张表（4 张 Silver + 4 张 Gold）、107 项检查全部 `PASS`、`0 / 0` 阻断失败/告警。
- 按 `Ctrl+C` 停止看板（或切回编辑器），用一句话收尾：
  > “这就是完整的本地端到端链路。目前增量与回填已经从 Landing 贯通到 Bronze、Silver 和 Gold：Silver 按落地日期分区、Gold 按业务日期/队列分区，无新分区时下游 no-op；订单有效性和维度变化会反查历史事件，迟到窗口按真实业务日期传播。诚实的边界是 retention_cohort 仍是全局计算后按队列增量写回，维度小表全量刷新，失败重试、调度器和分布式基准测试还在后续里程碑。”

---

## 2. 10 分钟完整版演示脚本（深度技术面 / 作品集视频脚本）

> **时间分配**：0:00–1:00 定位与结构 → 1:00–3:30 分阶段运行与对账 → 3:30–5:30 增量水位线与回填实操 → 5:30–8:00 看板与口径深讲 → 8:00–9:30 测试、门禁与元数据查看 → 9:30–10:00 边界总结

### 阶段 1：工程结构与契约展示（0:00 – 1:00）
- 展开目录树（或展示 [../README.md](../README.md) 的仓库结构）：
  - `src/datapulse/`：管道与 CLI 核心模块
  - `contracts/`：8 份 YAML 质量契约
  - `sql/gold/`：4 个独立 Gold SQL 模型
  - `tests/`：9 个测试文件（61 个用例）
- 快速打开 [../contracts/silver_orders.yaml](../contracts/silver_orders.yaml) 与 [../sql/gold/funnel_daily.sql](../sql/gold/funnel_daily.sql)，点明“**契约同时驱动转换隔离和最终门禁**”和“**SQL 单独文件管理口径**”。

### 阶段 2：分阶段运行与全链路对账（1:00 – 3:30）

与 5 分钟版直接跑 `datapulse run` 不同，10 分钟版建议拆开跑一遍（或先跑完 `ingest/transform/gold/quality`），展示每层产出：

```powershell
# 1. 生成带固定种子的合成数据
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# 2. Landing -> Bronze（容错解析）
datapulse ingest

# 3. Bronze -> Silver + Quarantine（契约打标 + 去重）
datapulse transform

# 4. Silver -> Gold（4 张指标表）
datapulse gold

# 5. 独立质量门禁复核
datapulse quality
```

- **讲解与核对终端输出**：
  - `ingest`：`event_raw_rows=39369`、`parse_errors=10 ({'events': 10})`、`order_raw_rows=772`。
  - `transform`：`38905 events (389 late)`、`quarantine events: 474 rows (76 invalid, 388 duplicates, 10 parse errors)`；`759 orders`、`quarantine orders: 13 rows (6 invalid, 7 duplicates, 0 parse errors)`。
  - `gold`：展示 `daily_metrics=10, funnel_daily=50, retention_cohort=28, hourly_metrics=190`，`GMV=389,477.62 | paid_orders=676`。
  - `quality`：展示 8 张表共 107 项检查 PASS，并打开报告摘要：
    ```powershell
    Get-Content data/reports/quality/quality_report.md -TotalCount 30
    ```

### 阶段 3：增量水位线、回填与运行元数据实操（3:30 – 5:30）

演示 M3 已落地的工程可靠性特性：

```powershell
# 1. 增量无新分区时的幂等 no-op
datapulse run --incremental

# 2. 历史日期范围回填（重算 12-22 ~ 12-24 的 Bronze 分区并串联下游）
datapulse backfill --start-date 2026-12-22 --end-date 2026-12-24

# 3. 直接用 Python 查询 DuckDB 的 ops 运行元数据表与水位线表
.\.venv\Scripts\python.exe -c "
import duckdb
con = duckdb.connect('data/warehouse.duckdb', read_only=True)
print('=== ops.ingest_watermarks ===')
print(con.execute('SELECT source, watermark_date, updated_at FROM ops.ingest_watermarks ORDER BY source').fetchall())
print('=== recent ops.pipeline_runs ===')
for row in con.execute('SELECT run_id, stage, status, duration_ms FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 8').fetchall():
    print(row)
"
```

- **讲解要点**：
  - 回填 `12-22 ~ 12-24` 后，`ops.ingest_watermarks` 的水位线依然保持 `2026-12-28` **只进不退**。
  - `ops.pipeline_runs` 记录了单阶段运行（各自新 `run_id`）和 `datapulse backfill` / `datapulse run` 串联运行（4 阶段共享同一个 `run_id`）。
  - `parse_errors.parquet` 按 `(source, landing_date)` 局部替换，反复回填同一批日期不会翻倍报错行。

### 阶段 4：看板深讲与 CSV 导出（5:30 – 8:00）

```powershell
datapulse dashboard
```
在 `http://localhost:8501` 中按 5 分钟版节奏完整演示，同时多展开两个细节：
1. 展开底部的 **`日指标明细与导出`**：展示每日 GMV（元）、支付订单、取消率、会话转化率明细表格，指出这里展示精确两位小数（合计 ¥389,477.62），而顶部 KPI 卡做了整数舍入（¥389,478），并展示 `下载日指标 CSV` 按钮。
2. 结合侧栏时间范围拉到 `12-19 ~ 12-28`，主动讲出“**早期单事件迟到导致 669 vs 688 漏斗订单对不上的调试故事**”，说明现在漏斗支付会话与支付订单严格等于 `676`。

### 阶段 5：质量验证与测试闭环（8:00 – 9:30）

切回终端按 `Ctrl+C` 停止看板，运行测试与静态检查：

```powershell
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\python.exe -m pytest
```

- 展示 61 个测试通过与 `ruff` 零警告；并顺带打开 [../.github/workflows/ci.yml](../.github/workflows/ci.yml) 说明该检查已固化进 CI 配置，且已在 GitHub Actions 远端运行通过。

### 阶段 6：总结边界与下步演进（9:30 – 10:00）
- 诚实总结：当前已完成 M0–M2 与 M3 核心工程化（元数据、端到端增量/回填、CI 配置）；retention 全局计算后按队列增量写回、维度小表全量刷新、无 CDC/upsert。未做失败重试、调度器集成与千万级 Spark/流式压测。随后进入 QA 问答。

---

## 3. 错误兜底与应急预案

| 故障现象 | 可能原因 | 现场兜底处理（PowerShell / 演示切换） |
| --- | --- | --- |
| `datapulse` 报“无法加载文件...因为在此系统上禁止运行脚本” | Windows PowerShell 默认禁止执行 `.ps1` 激活脚本 | 不要执行 `Activate.ps1`，直接运行 `.\.venv\Scripts\datapulse.exe run` 或 `.\.venv\Scripts\python.exe -m datapulse.cli run` |
| `datapulse dashboard` 报错端口 `8501` 被占用 | 上一次 Streamlit 进程未关闭或本机已有服务 | 更换端口启动：`datapulse dashboard --port 8502`，浏览器改访问 `http://localhost:8502` |
| 看板打开后提示 `无法读取 Gold 指标表` 或图表为空 | 尚未运行管道或路径不对 | 按顺序执行 `datapulse generate ...` 与 `datapulse run`；若数据放在自定义路径，显式加 `--db` 与 `--quality-report` |
| 浏览器白屏、卡死或没有网络加载字体导致视觉异常 | 本地浏览器环境阻塞 | 立即切换到仓库自带的演示 GIF [images/demo.gif](images/demo.gif) 或预渲染截图 [images/dashboard.png](images/dashboard.png) 讲解各图表区域，同时用终端展示 `data/reports/quality/quality_report.md` |
| Windows 报错无法识别时区 `Asia/Shanghai` | 缺少 `tzdata` 包 | 确认使用的是 `.venv` 内的 Python（依赖已安装 `tzdata>=2024.1`），避免用到系统全局 Python |
| **演示超时预警**（第 3 分钟还没进入看板） | 命令讲解过细或临场被提问打断 | 跳过分阶段和回填实操，直接跑 `datapulse run` 后切入看板截图/页面讲 KPI + 漏斗 + 留存 + 质量门禁，把增量原理留到问答阶段展开 |

---

## 4. 演示结束语与常见即时追问

### 结束语参考
> “以上就是 DataPulse 从合成数据源、容错入库、契约清洗隔离、指标建模到质量门禁和看板的完整演示。这个项目我没有去堆砌没有真实负载的分布式组件，而是先把分层设计、数据对账、迟到归属和幂等回填这几个数据工程基本功打穿、做透、写进自动化测试里。接下来我可以结合您关心的模块展开聊源码实现。”

### 演示后高频即时追问（简答版）
1. **“为什么看板上日指标 GMV 加起来是 ¥389,477.62，KPI 卡显示 ¥389,478？”**
   - 答：底层 `gmv_cents` 全部存整型“分”（38,947,762 分），看板顶部卡片 `_money()` 用 `:,.0f` 做整数四舍五入展示以保持版面紧凑，下面的明细表和 CSV 导出保留两位小数。
2. **“如果 `datapulse quality` 发现阻断错误退出码是 1，在串联运行里会发生什么？”**
   - 答：在 `run_pipeline()` 里，前序已执行的 `ingest`、`transform`、`gold` 依然保留状态，`quality` 阶段会以 `status='failed'` 写入 `ops.pipeline_runs`（同时保留 `quality_report.json/.md` 供排障），然后 `datapulse run` 以退出码 `1` 停止，防止下游或外部调度把脏报表当成成功。
3. **“增量和回填的时候，维度表 `users` 和 `products` 会更新吗？”**
   - 答：只要不是无新分区的 `noop` 模式，[src/datapulse/ingest.py](../src/datapulse/ingest.py) 在增量或回填时会重新读取 `users.csv` 和 `products.csv` 刷新维度表，避免新分区出现新注册用户或新上架商品时，下游 Silver 外键引用校验误杀。
4. **“你能现场证明 `quality` 门禁真的能拦住脏数据吗？”**
   - 答：可以引用 [tests/test_pipeline.py](../tests/test_pipeline.py) 中的 `test_quality_gate_fails_when_silver_is_tampered`：该测试会在 `transform` 后把 `silver.events` 的一段数据与自身重复复制成一个篡改后的 Parquet 并替换视图，再重跑质量评估，验证 `event_id_unique` 失败、总体状态变为 FAIL；[tests/test_pipeline_run.py](../tests/test_pipeline_run.py) 里另有 CLI 测试验证 quality 门禁失败时 `datapulse run` 退出码为 1、`ops.pipeline_runs` 记为 failed。
5. **“下一步要加一个新指标（比如按支付方式拆分的订单分布），改动路径是什么？”**
   - 答：只需要在 `sql/gold/` 新建或修改对应 SQL 模型（并在 `src/datapulse/gold.py` 注册模型名），在 `contracts/` 加一份对应 YAML 契约，并在 `tests/test_gold.py` 写独立 SQL 对账测试即可，Bronze 和 Silver 结构无需修改。
