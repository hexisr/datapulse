# DataPulse

> 端到端电商数据管道与指标平台 —— 面向数据工程 / 数据开发岗位的开源作品集项目

> 状态：**M0、M1 完成**。本地已可运行 `generate → ingest → transform → quality`：合成数据生成、Bronze/Silver 分层、数据质量契约与隔离区均已可用；下一步是 M2 指标集市与看板。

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
| 数据质量 | 基于 YAML 契约的规则引擎：非空、唯一、枚举、范围、引用完整性、条件必填、自定义 SQL 表达式、最小行数；支持隔离与门禁 |
| 指标集市 | GMV、支付订单数、付费用户数、客单价、转化漏斗、留存、小时级实时趋势 |
| 看板 | 本期用 Streamlit 做内部指标看板，展示核心指标与数据质量状态 |
| 工程化 | CLI、pytest 单元/集成测试、ruff；结构化日志、运行元数据、CI 在 M3 补齐 |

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

## 快速开始

> 开发机已预先创建 `.venv`。从全新环境开始时先执行 `python -m venv .venv`，
> 再安装依赖：`pip install -e ".[dev]"`。国内网络可使用镜像：
> `pip install -e ".[dev]" -i https://mirrors.aliyun.com/pypi/simple/`。

```powershell
# 方式一：直接使用虚拟环境里的可执行文件（Windows PowerShell）
.\.venv\Scripts\datapulse.exe version

# 方式二：激活虚拟环境后使用
.\.venv\Scripts\Activate.ps1
datapulse version

# 生成 7 天合成电商数据（固定随机种子，可复现）
datapulse generate --out data/raw --days 7 --sessions-per-day 2000 `
  --users 2000 --products 300 --seed 42 --end-date 2026-12-28

# Landing → Bronze（容错 JSON 解析，坏行进 parse_errors 不中断批次）
datapulse ingest --raw data/raw --store data/warehouse --db data/warehouse.duckdb

# Bronze → Silver（契约校验、去重、迟到标记、坏行/重复行隔离）
datapulse transform --store data/warehouse --db data/warehouse.duckdb --contracts contracts

# 在最终 Silver 表上复核质量；存在阻断级失败时退出码为 1
datapulse quality --db data/warehouse.duckdb --contracts contracts --out data/reports/quality

# 运行测试与 lint
.\.venv\Scripts\python.exe -m pytest
.\.venv\Scripts\ruff.exe check .
```

`ingest`、`transform`、`quality` 的默认参数就是上面示例中的路径，所以也可以直接运行 `datapulse ingest`、`datapulse transform`、`datapulse quality`。

### 一次 7 天参考运行（2026-12-28，seed=42）

| 表 | Landing 原始 | Bronze | Silver（合法） | 隔离区 | 其中 |
| --- | ---: | ---: | ---: | ---: | --- |
| events | 39,419 行 | 39,410 条 JSON + 9 条 parse error | 38,942 条（384 条迟到，保留并标记） | 477 条 | 391 重复 + 9 非法 JSON + 77 业务校验失败 |
| orders | 786 行 | 786 行 | 773 条 | 13 条 | 7 重复 + 6 业务校验失败 |

最终 4 张 Silver 表、59 个质量检查项全部 PASS，报告在 `data/reports/quality/`（本地生成，不入库）。可把上述数字与 `data/raw/_manifest.json` 中注入数量对账，测试也做了同样的断言。

字段定义、脏数据类型和预期处理见 [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md)；分层设计、去重与隔离语义见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

## 当前仓库结构

```text
datapulse/
├── src/datapulse/        # Python 包
│   ├── cli.py            # datapulse 命令入口
│   ├── config.py         # 路径与运行配置
│   ├── db.py             # DuckDB 连接、Parquet 视图
│   ├── generate.py       # 合成数据生成
│   ├── ingest.py         # 原始层 → Bronze
│   ├── transform.py      # Bronze → Silver + 隔离区
│   └── quality/          # 契约模型、SQL 编译、执行引擎、报告
│       # dashboard/ 与 Gold SQL 在 M2 加入
├── contracts/            # 数据质量契约（YAML）与规则说明
├── tests/                # 单元与端到端测试
├── docs/                 # 章程、路线图、架构、数据字典
├── data/                 # 本地数据（不入库，仅保留 .gitkeep）
├── pyproject.toml
└── LICENSE
```

## 当前进度

- [x] 项目定位、MVP 范围与路线图
- [x] M0：仓库骨架、Python 环境、Git 初始化
- [x] M1：数据生成 + Bronze/Silver + 质量校验
  - [x] 合成数据生成器（事件 / 订单 / 维度表 + 问题数据 + manifest）
  - [x] Bronze / Silver 转换（容错解析、去重、迟到标记、隔离区）
  - [x] YAML 数据质量契约引擎与 JSON/Markdown 报告
- [ ] M2：Gold 指标 + 看板（next）
- [ ] M3：编排、增量、幂等与 CI
- [ ] M4：Spark / 流式扩展与性能基准
- [ ] M5：演示视频、架构图与面试材料

详细计划见 [docs/ROADMAP.md](docs/ROADMAP.md)，项目范围见 [docs/PROJECT_CHARTER.md](docs/PROJECT_CHARTER.md)。

## 许可证

采用 MIT License，详见 [LICENSE](LICENSE)。
