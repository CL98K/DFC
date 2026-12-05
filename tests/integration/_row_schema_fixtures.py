"""step / worker 集成测试共用的**冻结行 schema** 夹具（§6.3.3）。

`dfc.runtime.connectors.base.payload_blob` / `_require_schema` 要求封块自带冻结行 schema：
载荷的列序与类型只能来自冻结计划，**绝不按数据样本猜**。两个集成测试文件建的
`rt_step_*` / `rt_worker_*` 表同构（`id integer`、`name text`、`amount numeric(12,2)`），
所以共用一个 schema 声明；改表结构时只改这里。

注意两点：
- `RowSchema` 没有 `to_json()`，冻结文档是属性 `.document`（写进计划的 `row_schema`
  键，由 `dfc.runtime.step.plan._row_schema_of` / `RowSchema.from_document` 读回）。
- decimal 必须带精度（`decimal(12,2)`）；裸 `decimal` 会抛 `rowschema.schema_invalid`。
"""

from __future__ import annotations

from dfc.common import rowschema

__all__ = ["COLUMNS", "INPUT_SCHEMA", "SCHEMA", "SCHEMA_DOCUMENT"]

#: 与 `_create_tables` 建的三列一一对应；列序即冻结列序（ReadSpec.columns 也按这个顺序）。
COLUMNS = ["id", "name", "amount"]

#: 三列的平台声明（`dfc.runtime.operators.types.Schema.from_json` 的形状）。
#: `nullable=False` 与建表的 NOT NULL 一致；amount 的精度照抄 `numeric(12,2)`。
PLATFORM_FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "name", "type": "string", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)", "nullable": False},
]

#: 变换链的**入边类型声明**（`TransformPlan.input_schema`，附录 C.1：算子链必须先有入边
#: 声明）。直通链的输出 schema 就是它，输出块的行 schema 也从这里派生。
INPUT_SCHEMA = {"fields": PLATFORM_FIELDS}

SCHEMA = rowschema.RowSchema.from_platform_schema(PLATFORM_FIELDS)

#: 计划里的 `row_schema` 文档（= `RowSchema.document`：schema_version/fields/unique_key/
#: row_order/extra_fields，§6.3.3 绑定摘要用；`RowSchema` 没有 `to_json()`）。
SCHEMA_DOCUMENT = SCHEMA.document
