# 原始数据字典（Landing 层）

由 `datapulse generate` 产出，全部为合成数据。

## 1. 目录布局

```text
data/raw/
├── users/users.csv
├── products/products.csv
├── events/dt=YYYY-MM-DD/part-00000.jsonl
├── orders/dt=YYYY-MM-DD/part-00000.csv
└── _manifest.json
```

`dt` 是**落地日期**（landing date），不一定等于事件发生时间。迟到事件的 `event_time` 日期会早于所在分区。

## 2. 维度表

### users/users.csv

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| user_id | string | 主键，格式 `u_00001` |
| signup_date | date | 注册日期 |
| city | string | 城市 |
| age_group | string | 年龄段（取值由数据字典约定） |
| acquisition_channel | string | 获客渠道：organic / paid_ads / social / referral / email |

### products/products.csv

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| product_id | string | 主键，格式 `p_00001` |
| product_name | string | 商品名称 |
| category | string | 类目（electronics / home / apparel / beauty / grocery / books） |
| list_price_cents | int | 标价，单位：分 |
| cost_cents | int | 成本，单位：分 |
| is_active | boolean string | 是否在售，原始值为 `true` |

## 3. 事件日志

### events/dt=.../part-00000.jsonl

每行一个 JSON 对象，字段固定为：

| 字段 | 类型 | 是否必填 | 说明 |
| --- | --- | --- | --- |
| event_id | string | 是 | 事件唯一标识 |
| event_type | string | 是 | page_view / product_view / add_to_cart / checkout_started / order_paid |
| event_time | timestamp | 是 | 事件发生时间，ISO-8601，带 `+08:00` 时区 |
| user_id | string | 是 | 关联 users |
| session_id | string | 是 | 会话标识 |
| device | string | 是 | web / ios / android |
| channel | string | 是 | 获客渠道 |
| page | string | 是 | 事件所在页面 |
| product_id | string / null | 部分事件必填 | 浏览、加购、下单类事件必须存在 |
| order_id | string / null | order_paid 必填 | 支付事件关联订单 |

业务约束：

- `page_view` 是每个会话的第一个事件。
- 漏斗路径：`session 有 page_view → 有 product_view → 有 add_to_cart → 有 checkout_started → 有 order_paid`。
- 一个会话最多产生一个订单；订单数应等于 `order_paid` 事件数（针对干净数据）。

## 4. 订单事实

### orders/dt=.../part-00000.csv

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| order_id | string | 主键 |
| user_id | string | 下单用户 |
| session_id | string | 来源会话 |
| product_id | string | 商品（MVP 一单一品） |
| quantity | int | 数量（干净数据应为 1–3） |
| unit_price_cents | int | 成交单价，分 |
| discount_cents | int | 折扣金额，分 |
| order_amount_cents | int | 应付金额，分；应等于 `quantity * unit_price_cents - discount_cents` |
| status | string | paid / cancelled |
| created_at | timestamp | 下单时间 |
| paid_at | timestamp / null | 支付时间；status=paid 时必填，且不早于 created_at |
| payment_method | string / null | alipay / wechat_pay / card；仅已支付订单有值 |

## 5. 故意注入的数据问题

生成器的“问题数据比例”参数以概率注入，**当 `bad_rate > 0` 时，各类坏数据至少出现一次**，用于覆盖测试。

### 事件

| 类型 | 含义 | 预期处理 |
| --- | --- | --- |
| late session | 合法会话整体迟到：非转化会话的全部事件一起前移 1–3 天，event_time 早于落地分区；转化会话不参与 | 保留并打迟到标记，进入正确业务日期；会话不跨多个 event_date |
| duplicate line | 与已有事件完全相同的重复行 | 按 event_id 去重 |
| malformed_json | 截断的非法 JSON | 隔离到坏数据区并计数 |
| missing_event_id | 缺少 event_id | 隔离 |
| missing_event_type | 缺少 event_type | 隔离 |
| missing_user_id | 缺少 user_id | 隔离 |
| missing_event_time | 缺少 event_time | 隔离 |
| invalid_event_type | 未知 event_type | 隔离 |
| orphan_user | user_id 不在用户维表 | 隔离 |
| missing_product_id | 商品类事件缺少 product_id | 隔离 |
| future_event_time | 事件时间晚于落地日期 3 天 | 隔离 |

### 订单

| 类型 | 含义 | 预期处理 |
| --- | --- | --- |
| duplicate row | 完全相同的重复行 | 按 order_id 去重 |
| negative_quantity | 数量为负 | 隔离 |
| amount_mismatch | 金额 ≠ 数量 × 单价 − 折扣 | 隔离 |
| orphan_user | user_id 不在用户维表 | 隔离 |
| paid_before_created | paid_at 早于 created_at | 隔离 |
| paid_without_paid_at | status=paid 但 paid_at 为空 | 隔离 |
| unknown_status | 非法状态值 | 隔离 |

## 6. Manifest（data/raw/_manifest.json）

记录本次生成的参数、日期范围、维度数量、每类问题数据的精确条数和每个分区的原始行数。它是测试断言与“注入 → 拦截”对账的依据，不进入业务数仓。

## 7. Bronze 层

位于 `data/warehouse/bronze/`，全部为 Parquet（ZSTD）。默认 `datapulse ingest` 全量重建，`--incremental` / 日期范围回填只新增或替换目标日期分区并刷新维度表。

| 文件 | 内容 |
| --- | --- |
| `users/users.parquet` | 用户维度原始字符串 + `source_file`、`line_no`、`ingested_at` |
| `products/products.parquet` | 商品维度原始字符串 + 同上元数据 |
| `events/dt=YYYY-MM-DD/part-00000.parquet` | 可解析为 JSON 对象的事件行，业务字段保持原始字符串，另含 `landing_date`、`source_file`、`line_no`、`ingested_at` |
| `orders/dt=YYYY-MM-DD/part-00000.parquet` | 订单原始字符串，空 CSV 字段转为 NULL，另含同样的元数据 |
| `parse_errors.parquet` | 无法解析的行：`source`、`source_file`、`landing_date`、`line_no`、`raw_line`、`error`、`ingested_at` |

设计要点：

- 事件 JSONL 逐行容错解析；非法 JSON 或非 JSON 对象写入 `parse_errors`，不会让整批任务失败。
- Bronze 不做业务判断、不丢数据，保留原值（仅统一为字符串）。
- `ingested_at` 是本次 ingestion 的运行时间（UTC，带时区）。

## 8. Silver 层

位于 `data/warehouse/silver/`，是后续 Gold 与看板的唯一可信输入。默认 `datapulse transform` 全量重建；增量模式只刷新受影响的落地日期分区（事实与隔离区按 `YYYY-MM-DD` 分区），维度小表仍全量刷新。

### silver.users

`user_id`, `signup_date` (DATE), `city`, `age_group`, `acquisition_channel`

### silver.products

`product_id`, `product_name`, `category`, `list_price_cents` (BIGINT), `cost_cents` (BIGINT), `is_active` (BOOLEAN)

### silver.events

`event_id`, `event_type`, `event_time` (TIMESTAMPTZ), `user_id`, `session_id`, `device`, `channel`, `page`, `product_id`, `order_id`, `landing_date` (DATE), `event_date` (DATE，Asia/Shanghai 自然日), `is_late` (BOOLEAN), `source_file`, `line_no`, `ingested_at`

- 只保留通过契约校验、且按 `event_id` 去重后的合法事件。
- 迟到事件不丢弃：`event_date < landing_date` 时 `is_late = true`；业务指标应按 `event_date` 归属。
- 合法事件中 `event_date` 不会大于 `landing_date`。

### silver.orders

`order_id`, `user_id`, `session_id`, `product_id`, `quantity` (INTEGER), `unit_price_cents` (BIGINT), `discount_cents` (BIGINT), `order_amount_cents` (BIGINT), `status`, `created_at` (TIMESTAMPTZ), `paid_at` (TIMESTAMPTZ, nullable), `payment_method` (nullable), `landing_date` (DATE), `order_date` (DATE，下单自然日), `paid_date` (DATE，支付自然日，nullable), `source_file`, `line_no`, `ingested_at`

- 只保留通过契约校验、且按 `order_id` 去重后的合法订单。
- `order_date` 与 `paid_date` 均按 `Asia/Shanghai` 从时间戳取自然日；收入类指标建议按 `paid_date` 归属。

### 隔离区

路径：`silver/quarantine/events/YYYY-MM-DD/part-00000.parquet`、`silver/quarantine/orders/YYYY-MM-DD/part-00000.parquet`（旧单文件布局 `silver/quarantine/events.parquet`、`orders.parquet` 仍可只读兼容）；DuckDB 视图为 `silver.quarantine_events`、`silver.quarantine_orders`。

- 列 = 对应 Silver 业务列（去掉 `ingested_at`）+ `reasons` + `raw_line`。
- `reasons`：逗号分隔的失败检查名；重复记录单独标记为 `duplicate_event_id` / `duplicate_order_id`；无法解析的事件标记为 `malformed_json`（解析坏行通过 `raw_line` 保留原文）。
- 去重规则：按主键分区，按 `(landing_date, source_file, line_no)` 升序保留第一条，因此更早落地的记录胜出。
- 非法行与重复行都会进入隔离区并计入 manifest 对账，而不是静默丢弃。

## 9. 质量报告

`datapulse quality` 在 Silver 上按 `contracts/*.yaml` 复核，输出：

- `data/reports/quality/quality_report.json`：适合机器读取，含每个检查的失败行数、错误与样例。
- `data/reports/quality/quality_report.md`：适合人工查看与放进面试材料。

合约字段与规则语义见 [../contracts/README.md](../contracts/README.md)。

Gold 指标表（`gold.daily_metrics`、`gold.funnel_daily`、`gold.retention_cohort`、`gold.hourly_metrics`）的字段与口径见 [METRICS.md](METRICS.md)。
