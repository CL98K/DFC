"""#3（单元）：数据源对象形状与「驱动已下线」的降级。

设计侧 27 项交接表第 3 项（`docs/impl/文档与实现差异.md` §5.3）要求列表、详情、
创建/更新回显共用同一目标形状：`source_class`、`config`（脱敏）、`capabilities`
（固定六键，能力未知不能报 true）。集成层已由 `tests/integration/test_meta_api.py`
覆盖正常路径；这里补两条列表最容易踩的边界：

1. 正常行：三键齐备、口令被抹、`created_at` 为 None 时原样 None（不用取数时刻补值）；
2. 库里存着驱动已不在登记的旧类型：**整页列表不能因此 400**，这一行降级成
   「能力未知」六键，类别照库里原样给，不猜。
"""

from __future__ import annotations

from typing import Any

from dfc.services.meta import datasource as svc
from dfc.services.meta import drivers


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": "ds_1",
        "name": "订单库",
        "type": "postgresql",
        "type_label": "PostgreSQL",
        "host": "10.0.0.21:5432",
        "db_name": "orders",
        "db_user": "dfc_readonly",
        "status": "ready",
        "table_count": 12,
        "last_probe": None,
        "created_at": None,
        "remark": "",
        "config": {"host": "10.0.0.21", "port": 5432, "db_name": "orders", "password": "pa55"},
        "workspace_id": "ws_1",
        "category_id": "cat_1",
        "source_class": "sql",
        "revision": 3,
    }
    row.update(overrides)
    return row


def test_object_carries_contract_fields_and_masks_secrets() -> None:
    obj = svc._row_object(_row(), {"cat_1": "业务库"})
    assert obj["source_class"] == drivers.SOURCE_CLASS_SQL
    assert obj["config"]["password"] == drivers.MASK
    assert obj["config"]["host"] == "10.0.0.21"
    assert set(obj["capabilities"]) == {
        "can_read",
        "can_write",
        "stable_order",
        "checkpoint_kind",
        "block_atomic",
        "driver_installed",
    }
    # 没有创建时点就照实给 null，不拿取数时刻顶替；分类展示名由调用方传入。
    assert obj["created_at"] is None
    assert obj["last_probe"] is None
    assert obj["category_name"] == "业务库"
    assert obj["revision"] == 3


def test_unknown_type_degrades_instead_of_failing_the_list() -> None:
    obj = svc._row_object(_row(type="legacy_oracle", source_class="sql"))
    # 不抛 `datasource.unsupported_type`：一行的类型过期不该拖垮整页列表。
    assert obj["source_class"] == "sql"
    assert obj["capabilities"] == svc._UNKNOWN_CAPABILITIES
    assert not any(v for v in obj["capabilities"].values())

    # 库里连类别都没有时保持 null，不回退去猜（契约：不从旧 SQL 字段猜类别）。
    assert svc._row_object(_row(type="legacy_oracle", source_class=None))["source_class"] is None
