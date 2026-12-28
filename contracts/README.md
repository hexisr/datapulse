# 数据质量契约（Contracts）

每个 YAML 文件描述一个 DuckDB 关系（`dataset`）的数据质量规则。`datapulse transform` 使用这些规则把不合格记录隔离；`datapulse quality` 在最终 Silver 表上独立复核并生成报告。

## 契约格式

```yaml
version: 1
dataset: silver.events
description: 可选说明
checks:
  - name: check_name          # 同一契约内唯一，小写字母/数字/下划线
    type: not_null            # 规则类型
    severity: error           # error（阻断）或 warn（仅告警）；默认 error
    column: event_id          # 单列规则使用
    columns: [event_id]       # unique 使用
    values: [a, b]            # accepted_values 使用
    min: 1                    # range / min_rows 使用
    max: 10                   # range 使用
    references: silver.users.user_id
    condition: >-             # required_when / custom 使用
      src."status" = 'paid'
```

## 规则类型

| 类型 | 语义 | 判定为违规的条件 |
| --- | --- | --- |
| `not_null` | 列必填 | 列为 NULL 或空字符串 |
| `unique` | 列/列组合唯一 | 在非 NULL 行中，同一组合出现多行；所有重复行都计为失败 |
| `accepted_values` | 枚举校验 | 列非 NULL 且不在允许列表中（NULL 由 `not_null` 负责） |
| `range` | 数值范围（闭区间） | 列非 NULL 且小于 `min` 或大于 `max` |
| `referential_integrity` | 外键引用 | 列非 NULL 且在引用表中找不到对应值 |
| `required_when` | 条件必填 | `condition` 为真时该列为 NULL 或空字符串 |
| `custom` | 自定义行级表达式 | SQL 布尔表达式为 TRUE；表达式为违规条件本身 |
| `min_rows` | 最小行数 | 表总行数小于 `min` |

## 约定

- 行级表达式里的当前行别名固定为 `src`，例如 `src."paid_at" < src."created_at"`。
- 数据库会话时区固定为 `Asia/Shanghai`；在 DuckDB 里把 `TIMESTAMPTZ` 转成自然日时请使用
  `CAST(col AT TIME ZONE 'Asia/Shanghai' AS DATE)`。
- `severity: error` 的失败会使数据集和总体状态变为 FAIL；`warn` 只记录，不阻断。
- `unique` 与 `min_rows` 是数据集级规则，不参与逐行打标；Silver 构建阶段通过确定性去重解决重复主键，并把被去掉的重复行单独隔离。
- 表达式由项目维护者编写，等同于受信任代码；不要从不可信来源加载契约文件。
