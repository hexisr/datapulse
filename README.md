# DataPulse

> 端到端电商数据管道与指标平台 —— 面向数据工程 / 数据开发岗位的开源作品集项目

> 状态：**规划完成，进入 M1 开发**。当前仓库只有文档与骨架，功能尚在实现中，README 会随里程碑持续更新。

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
| 数据生成 | 固定随机种子的电商行为/订单/支付模拟器，主动注入重复、迟到、乱序与脏数据 |
| 存储 | Parquet 分区 + DuckDB 本地分析，按 Bronze / Silver / Gold 分层 |
| 数据质量 | 基于 YAML 契约的规则引擎：非空、唯一、枚举、范围、引用完整性、新鲜度、行数异常、对账 |
| 指标集市 | GMV、支付订单数、付费用户数、客单价、转化漏斗、留存、小时级实时趋势 |
| 看板 | 本期用 Streamlit 做内部指标看板，展示核心指标与数据质量状态 |
| 工程化 | CLI、结构化日志、运行元数据、pytest 单元/集成测试、ruff、CI |

**MVP 明确不做**：不接真实用户数据，不宣称生产级高可用，不追求“大而全”的组件堆砌；流式与 Spark/Flink 放到后续里程碑。

## 计划技术栈

| 层 | 选型 | 说明 |
| --- | --- | --- |
| 语言 | Python 3.12 | 数据生成、管道与工具；后续补充 Java/Scala 或 PySpark |
| 查询/存储 | DuckDB + Parquet | 本地优先，无需 Docker 即可演示；后续演进到 Spark/Flink + 对象存储 |
| CLI | Typer + Rich | 统一入口与清晰输出 |
| 校验 | 自研轻量数据契约引擎 | 先满足本项目，后续可抽离为独立开源工具 |
| 看板 | Streamlit + Altair/Plotly | 快速做出可演示的内部指标看板 |
| 测试 | pytest + ruff | 每个转换与质量规则都要有测试 |
| 持续集成 | GitHub Actions | 每次提交跑 lint + tests |

## 目标仓库结构（规划）

```text
datapulse/
├── src/datapulse/        # Python 包
│   ├── cli.py            # datapulse 命令入口
│   ├── config.py         # 路径与运行配置
│   ├── generate.py       # 合成数据生成
│   ├── ingest.py         # 原始层 → Bronze
│   ├── transform.py      # 分层 SQL 执行
│   ├── quality/          # 数据契约与规则引擎
│   └── dashboard/        # Streamlit 看板
├── sql/                  # Silver / Gold 模型 SQL
├── contracts/            # 数据质量契约（YAML）
├── tests/                # 单元与端到端测试
├── docs/                 # 章程、路线图、架构、ADR、运行手册
├── data/                 # 本地数据（不入库，仅保留 .gitkeep）
└── pyproject.toml
```

## 当前进度

- [x] 项目定位、MVP 范围与路线图
- [ ] M0：仓库骨架、Python 环境、Git 初始化
- [ ] M1：数据生成 + Bronze/Silver + 质量校验
- [ ] M2：Gold 指标 + 看板
- [ ] M3：编排、增量、幂等与 CI
- [ ] M4：Spark / 流式扩展与性能基准
- [ ] M5：演示视频、架构图与面试材料

详细计划见 [docs/ROADMAP.md](docs/ROADMAP.md)，项目范围见 [docs/PROJECT_CHARTER.md](docs/PROJECT_CHARTER.md)。

## 许可证

计划采用 MIT License，正式发布前补充 LICENSE 文件。
