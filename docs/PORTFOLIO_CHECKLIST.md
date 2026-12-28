# DataPulse 作品集资产清单

> 本清单汇总 DataPulse 最终作品集资产、仓库工程验证状态与诚实边界。所有图片、GIF、基准数字与测试计数均来自仓库真实实现与真实运行，不包含伪造界面或未实现能力宣称。最后核对日期：2026-12-28。

## 1. 展示与图表资产

| 资产 | 路径 | 规格 | 说明 |
| --- | --- | --- | --- |
| 架构图（矢量） | [images/architecture.svg](images/architecture.svg) | 1440 × 1112，约 40 KB（40,923 B） | 正式作品集最终版；覆盖 Landing → Bronze → Silver（+ Quarantine）→ Gold 端到端增量/回填作用域、YAML 契约与 107 项质量门禁、5 张 `ops.*` 表、`runs` / `retry`、Dagster 本地 4-op 编排（含增量边界注脚）、M4 100k/1M/10M 基准摘要与精简后的真实 Roadmap |
| 架构图（位图） | [images/architecture.png](images/architecture.png) | 2880 × 2224，约 1.2 MB（1,231,490 B） | 由 Playwright 无头 Edge 对 `architecture.svg` 进行 2× 渲染导出，与 SVG 100% 一致，适合简历附件与幻灯片 |
| 架构图 Mermaid 源码 | [diagrams/architecture.mmd](diagrams/architecture.mmd) | 文本 | 与 `architecture.svg` 口径一致，并与 [ARCHITECTURE.md](ARCHITECTURE.md) 内嵌 Mermaid 逐行同步，GitHub 可直接渲染 |
| 看板演示 GIF | [images/demo.gif](images/demo.gif) | 1200 × 812，10 帧，26.7 s，无限循环，约 1.45 MB | 保留真实 Streamlit 看板逐帧操作合成 GIF，展示 10 个核心交互与视图 |
| 看板静态截图 | [images/dashboard.png](images/dashboard.png) | 1600 × 1700，约 252 KB | 初始全页截图，与 7 天参考运行（seed=42）一致 |

## 2. 演示 GIF 内容（全部来自真实看板，保留复用）

| 帧 | 内容 | 时长 |
| ---: | --- | ---: |
| 01 | 初始看板：默认 2026-12-22 ~ 12-28，GMV ¥389,478、支付订单 676 | 2.4 s |
| 02 | 每日 GMV 趋势（按支付日归属）与会话级严格漏斗 | 2.5 s |
| 03 | 首购队列留存 D0–D7 与分时流量成交 | 2.5 s |
| 04 | 打开侧栏业务日期选择器 | 1.9 s |
| 05 | 在日期选择器中将开始日期前移到 2026-12-19 | 2.4 s |
| 06 | 12-19 ~ 12-28 视图：12-19 ~ 12-21 有流量但 GMV 为 0（迟到会话归入发生日） | 2.9 s |
| 07 | 展开「日指标明细与导出」：零 GMV 迟到流量日、7 天交易明细、CSV 导出按钮 | 3.2 s |
| 08 | 恢复默认区间，漏斗支付会话 676 = 支付订单 676 | 2.5 s |
| 09 | 数据质量门禁：PASS · 8 张表 · 107 项检查 · 0 阻断失败 / 0 告警 | 3.6 s |
| 10 | 回到初始看板收尾 | 2.8 s |

**来源与制作方式**：在本地虚拟环境中运行 7 天参考数据（`seed=42`、`--end-date 2026-12-28`），由 Playwright 驱动无头 Microsoft Edge 打开本地 Streamlit 看板并真实操作日期控件，截取 1600 × 1000 视口后经 Pillow 缩放为 1200 px 宽合成 GIF。底部 62 px 字幕条为合成说明文字，未覆盖或改动应用界面；**不是**录屏，也没有旁白。

**7 天参考运行核对**：Landing 原始事件 39,379 条 → 38,905 Silver（含 389 条迟到）+ 474 隔离；原始订单 772 笔 → 759 Silver（676 paid + 83 cancelled）+ 13 隔离；Gold 行数 10 / 50 / 28 / 190；全量 GMV ¥389,477.62、支付订单 676 笔；质量门禁 **8 张表 / 107 项检查全部 PASS**。

## 3. 文档、基准与工程资产

| 资产 / 文档 | 路径 | 用途与核对状态 |
| --- | --- | --- |
| 项目门面 | [../README.md](../README.md) | 定位、技术栈、架构图、演示 GIF、完整命令集（含增量/回填/runs/retry/dagster/benchmark）、7 天参考表、10M 基准摘要、进度与边界 |
| 架构设计 | [ARCHITECTURE.md](ARCHITECTURE.md) | 分层职责、端到端增量、运行历史与失败重试、Dagster 本地编排及增量边界、M4 基准摘要、86 测试覆盖与已知边界 |
| 架构决策记录 | [ADR/0002-incremental-silver-gold.md](ADR/0002-incremental-silver-gold.md) | M3c 端到端 Silver/Gold 分区增量、依赖闭包、`ops.pending_changes` / `ops.stage_modes` 与旧单文件只读兼容设计 |
| 规模基准报告 | [BENCHMARKS.md](BENCHMARKS.md) | M4 100k / 1M / 10M 本地单机真实运行报告（10M：10,005,023 有效事件、四阶段 115.467 s、总 197.825 s、峰值 RSS 3.39 GiB、107/107 PASS）与 Spark/Flink 演进建议 |
| 基准脚本与原始证据 | [../benchmarks/benchmark_pipeline.py](../benchmarks/benchmark_pipeline.py) / [../benchmarks/results/](../benchmarks/results/) | 基准可复现入口脚本与 `scale-{100k,1m,10m}.{json,md}` 机器可读证据 |
| 指标与数据口径 | [METRICS.md](METRICS.md) / [DATA_DICTIONARY.md](DATA_DICTIONARY.md) | 4 张 Gold 指标口径定义、字段字典、脏数据类型与处理语义 |
| 求职与面试材料 | [INTERVIEW_GUIDE.md](INTERVIEW_GUIDE.md) / [DEMO_SCRIPT.md](DEMO_SCRIPT.md) / [RESUME_BULLETS.md](RESUME_BULLETS.md) | 面试问答与代码走读、5/10 分钟现场演示脚本（含增量 no-op/backfill/runs/retry/Dagster/基准）、中英文简历要点 |
| 规划与章程 | [ROADMAP.md](ROADMAP.md) / [PROJECT_CHARTER.md](PROJECT_CHARTER.md) | M0–M5 里程碑规划与项目边界原则 |
| 测试与 CI | [../tests/](../tests/) / [../.github/workflows/ci.yml](../.github/workflows/ci.yml) | **11 个测试文件、86 个 pytest 用例**与 `ruff check .` 本地全部通过；GitHub Actions 安装 `.[dev,dashboard,orchestration]`（此前 56 测试版本远端已绿，当前 86 测试版本尚未推送验证，推送后自动运行，状态见 README 徽章） |

## 4. 尚未完成与诚实边界（不夸大）

### 真正尚未实现的规划项
- **带旁白的完整演示录屏与作者本人演练验收**：当前仅有无声 10 帧看板 GIF（[images/demo.gif](images/demo.gif)），尚未录制带语音讲解的 5–10 分钟演示视频。
- **Prefect 编排集成**：本地编排已选用并落地 Dagster 1.13，未集成 Prefect。
- **Spark / Flink / Kafka（Redpanda）流式与流批对比**：M4 已完成单机 100k/1M/10M 真实基准，但分布式计算、流式作业与流批一致性尚未实现。
- **远程定时调度、告警通知、容器与云端部署**：所有执行（含 Dagster）均为本地单机模式。
- **CDC / 基于更新时间的 upsert 冲突合并**：重复主键仍采用“最早落地记录胜出”。
- **1 亿级规模与云端性能 / 成本基准**：当前 10M 仅代表单机本地合成数据基准，不代表生产级大数据压测或云端成本实测。

### 已实现功能的明确边界
- **Dagster 本地编排增量边界**：`src/datapulse/orchestration/dagster_job.py` 仅 `ingest_op` 透传 `settings.incremental`，`transform_op` 与 `gold_op` 仍调用默认全量阶段；不宣称 Dagster 路径为端到端增量。
- **端到端增量设计边界**：默认 `datapulse run` 仍全量重建；`retention_cohort` 为全局重算 SQL 后按队列逐行对比写回（非聚合级增量）；维度小表（`users` / `products`）非 no-op 时全量刷新；文件级 staged 替换加失败回滚非跨文件事务。
- **失败重试边界**：`datapulse retry` 不自动恢复历史路径参数或原始 `ingest` 模式，被跳过的上游阶段不写入假成功记录。
- **数据定位边界**：全量使用固定种子合成数据，不接入真实用户数据，不宣称生产级高可用。

## 5. 复现与验证记录

### 快速复现命令

```powershell
# 安装完整开发、看板与编排依赖
pip install -e ".[dev,dashboard,orchestration]"

# 生成 7 天参考数据并运行全量、增量 no-op、历史查询与看板
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28
datapulse run
datapulse run --incremental
datapulse runs --limit 3
datapulse dashboard
```

### 验证记录（2026-12-28）

- **测试与静态检查（主干合并后）**：11 个测试文件共 **86 个 pytest 用例**与 `ruff check .` 本地全部通过；质量门禁 8 张表 / 107 项检查在 7 天参考运行与 100k / 1M / 10M 基准运行中全部 `PASS`。GitHub Actions 远端 CI 此前在 56 测试版本已绿，当前 86 测试版本尚未推送，待推送后由远端工作流验证。
- **架构图与 Mermaid 收尾验证**：
  - `docs/images/architecture.svg` 通过 Python `xml.etree.ElementTree` XML 解析校验；尺寸 `1440 × 1112`，不再固定旧提交哈希，覆盖端到端增量、5 张 `ops.*` 表、`runs`/`retry`、Dagster 本地编排边界、M4 基准摘要与精简 Roadmap。
  - `docs/images/architecture.png` 通过本机 Playwright + 无头 Microsoft Edge 以 2× 缩放导出（`2880 × 2224`，Pillow 核验尺寸与可读性，并人工目视检查无重叠/裁切）。
  - `docs/diagrams/architecture.mmd` 与 [ARCHITECTURE.md](ARCHITECTURE.md) 内嵌 Mermaid 代码块完全一致。
- **真实看板 GIF（保留）**：沿用此前真实 Streamlit 看板 + 无头 Edge + Pillow 验证的 `1200 × 812`、10 帧、26.7 s、`loop=0`、约 1.45 MB 文件（[images/demo.gif](images/demo.gif)）。
- **文档链接与边界检查**：已用本地脚本校验 `README.md`、`docs/ARCHITECTURE.md`、`docs/DEMO_SCRIPT.md`、`docs/PORTFOLIO_CHECKLIST.md` 中的全部本地相对链接有效、无本机私有绝对路径、无过时增量范围或旧测试数口径。本次收尾仅更新文档与架构图，未改动 `src/`、`tests/`、`data/`，未重跑全量 pytest。
