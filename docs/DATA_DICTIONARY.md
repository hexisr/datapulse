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
| late event | 合法事件，但 event_time 早于落地分区 1–3 天 | 保留并打迟到标记，进入正确业务日期 |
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
