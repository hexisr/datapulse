# DataPulse 作品集资产清单

> 本清单对应作品集展示分支（基于 main `9878dfb`），所有图片、GIF、数字均来自仓库真实实现与真实运行，不包含伪造界面或未实现功能。最后核对日期：2026-12-28。

## 1. 展示资产

| 资产 | 路径 | 规格 | 说明 |
| --- | --- | --- | --- |
| 架构图（矢量） | [images/architecture.svg](images/architecture.svg) | 1440 × 1024，约 30 KB | 正式作品集版；覆盖 Landing → Bronze → Silver（+ Quarantine）→ Gold 4 张表 → 质量门禁 → Streamlit，标注 parse_errors、ops 元数据与增量 / 回填边界 |
| 架构图（位图） | [images/architecture.png](images/architecture.png) | 2880 × 2048，约 1.1 MB | SVG 的 2× 导出，适合简历附件或幻灯片 |
| 架构图 Mermaid 源码 | [diagrams/architecture.mmd](diagrams/architecture.mmd) | 文本 | 与 SVG 口径一致，GitHub 可直接渲染；同时内嵌于 [ARCHITECTURE.md](ARCHITECTURE.md) |
| 看板演示 GIF | [images/demo.gif](images/demo.gif) | 1200 × 812，10 帧，26.7 s，无限循环，约 1.45 MB | 由真实 Streamlit 看板逐帧截图合成，展示 10 个关键操作与视图 |
| 看板静态截图 | [images/dashboard.png](images/dashboard.png) | 1600 × 1700 | 初始全页截图，与 7 天参考运行（seed=42）一致 |

## 2. 演示 GIF 内容（全部来自真实看板）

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

**来源与制作方式**：在 worktree 内以共享虚拟环境运行 `generate → run → dashboard`（7 天、seed=42、`--end-date 2026-12-28`，临时数据放在忽略目录），由 Playwright 驱动本机 Microsoft Edge 无头模式打开本地 Streamlit 看板并真实操作日期控件，截取 1600 × 1000 视口，再用 Pillow 缩放为 1200 px 宽并合成 GIF。GIF 底部 62 px 字幕条是合成时添加的说明文字，位于截图下方、未覆盖或改动应用界面；**不是**录屏，也没有旁白。

**参考运行核对**：7 天合成数据得到 39,379 条 Landing 原始事件、772 笔原始订单；质量门禁 `pass`，8 张表（4 Silver + 4 Gold）共 107 项检查；全量 GMV ¥389,477.62、支付订单 676 笔；日期筛选到 12-19 ~ 12-28 时，12-19 ~ 12-21 共 112 条事件 / 44 个会话、GMV 为 0（明细见 GIF 第 07 帧）。

## 3. 文本材料

| 文档 | 用途 |
| --- | --- |
| [README.md](../README.md) | 项目门面：定位、技术栈、架构图、演示 GIF、快速开始与当前进度 |
| [ARCHITECTURE.md](ARCHITECTURE.md) | 分层职责、关键设计决策、运行元数据与增量边界 |
| [METRICS.md](METRICS.md) | 4 张 Gold 指标表的统一口径与边界 |
| [DATA_DICTIONARY.md](DATA_DICTIONARY.md) | 字段定义、脏数据类型与处理方式 |
| [INTERVIEW_GUIDE.md](INTERVIEW_GUIDE.md) | 30 秒 / 2 分钟介绍稿、18 个面试问答、追问陷阱与代码走读 |
| [DEMO_SCRIPT.md](DEMO_SCRIPT.md) | 5 分钟 / 10 分钟现场演示脚本与故障兜底 |
| [RESUME_BULLETS.md](RESUME_BULLETS.md) | 中英文简历要点与面试前自检 |
| [ROADMAP.md](ROADMAP.md) | M0–M5 里程碑与后续计划 |
| [PROJECT_CHARTER.md](PROJECT_CHARTER.md) | 项目范围、原则与明确不做的事 |

## 4. 当前未完成 / 不在范围内（不夸大）

- **未录制带旁白的 10–15 分钟完整演示视频**；目前只有无声的分步演示 GIF。作者讲解验收也待本人自测完成。
- **Silver / Gold 仍从 Bronze 全量重建**；增量与回填仅实现在 Landing → Bronze。下游增量存储尚未实现。
- **失败重试、Prefect / Dagster 调度、告警通知、容器部署**均未实现，仅列在 Roadmap。
- **M4 的 Spark / Flink 流式扩展与千万级性能基准**未实施；当前性能数字只来自本地 7 天合成数据。
- 不使用真实用户数据，不宣称生产级高可用或生产规模。

## 5. 复现与验证

```powershell
# 生成 7 天参考数据并跑完整链路（默认路径 data/ 已在 .gitignore 中忽略）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28
datapulse run
datapulse dashboard
```

本次资产生成的验证记录（2026-12-28）：

- 真实管道运行成功：`Pipeline SUCCESS`，`quality status: PASS`；报告 8 个数据集 / 107 项检查。
- Streamlit 在 worktree 源码与临时仓库数据上启动成功，10 张截图全部经 Edge 无头模式采集；日期控件输入 `19` 并失焦后，主内容标题的数据区间真实变为 `2026-12-19 ~ 2026-12-28`，图表同步出现零 GMV 日期。
- GIF 经 Pillow 核验：`1200 × 812`、10 帧、`loop=0`（无限循环）、总时长 26.7 s、约 1.45 MB。
- 文档相对链接已用脚本检查（README.md 与 docs/*.md 中的本地路径全部存在）。
- 本次只修改文档与展示资产，未改动源代码和测试；因此未重跑 pytest，GIF 中呈现的看板行为来自实际运行的 Streamlit 应用。
