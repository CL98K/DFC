"""B4 × B3：`dispatch.open_lookup_router` 把冻结版本接到资源层真解析器。

lead m03603：资源层解析器在 `dfc/services/resource/lookup.py`（**单数**），签名是
`MaterializedLookupResolver.lookup(base, table, key)` 与
`build_resolver(db, version_id, *, resource_id, base, table, key_column, directory)`（async，`resource_id` 必给）。这里用
真的物化产物（`materialize(..., keep=True, directory=tmp_path)`）把整条链接起来：

`子进程 LookupOp` → `BlockingLookupBridge` → `serve_lookup_call` → `LookupRouter`
→ `VersionedProvider` → `MaterializedLookupResolver` → 冻结索引。

三条失败口径必须在真实现上也成立：计划里没有 `lookup_pins`（未冻结）→ `lookup_unfrozen`；
版本没冻结索引 → `lookup_index_absent`；请求别的表 → 明确失败，**不回退读活表**。
"""

from __future__ import annotations

from rt_ports import PORTS

import asyncio
from functools import partial
from typing import Any

import pytest

from dfc.runtime.operators.chain import compile_chain
from dfc.runtime.operators.types import Schema
from dfc.runtime.resources import codec, materialize
from dfc.runtime.worker import dispatch, lookup
from dfc.services.resource import lookup as resource_lookup

ROWS = [{"id": 1, "region": "EU"}, {"id": 2, "region": "US"}]

_SPEC: dict[str, Any] = {
    "op": "lookup",
    "base": "dim",
    "table": "customer",
    "key": "customer_id",
    "column": "region",
    "to": "region",
    "type": "string",
}


class _Plan:
    """只带 `open_lookup_router` 需要的最小形状（`StepPlan` 还没有 `lookup_pins`）。"""

    step_id = "s1"

    def __init__(self, pins: dict[str, Any] | None = None) -> None:
        self.lookup_pins = dict(pins or {})


class _FakeDb:
    """只回答 `build_resolver` 的那一条版本查询。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    async def fetch_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        """与 `Database.fetch_all` 同形：b3 的 `_fetch_rows` 优先走它。"""
        return list(self._rows)


def _artifact(tmp_path: Any, *, with_index: bool = True) -> Any:
    payload = codec.encode(ROWS)
    return materialize.materialize(
        payload,
        resource_id="res-1",
        version_id="ver-1",
        sha256=codec.digest(payload),
        size_bytes=len(payload),
        directory=str(tmp_path),
        index_specs=(
            [{"binding_id": "by_id", "columns": ["id"], "unique": True}] if with_index else None
        ),
        keep=True,  # 句柄关掉后产物要留着给 build_resolver 读
    )


def _version_row(version: Any) -> dict[str, Any]:
    return {
        "id": "ver-1",
        "resource_id": "res-1",
        "sha256": version.digest,
        "size_bytes": version.size_bytes,
        "row_count": version.row_count,
        "columns": ",".join(version.columns),
    }


def _wire(tmp_path: Any, version: Any, *, pins: dict[str, Any] | None = None) -> Any:
    """按真实产物构造 router（把 `directory` 钉到 tmp_path）。"""
    version.close()
    db = _FakeDb([_version_row(version)])
    provider = asyncio.run(
        lookup.open_provider(
            db,
            [{"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}],
            ports=PORTS,
            factory=partial(resource_lookup.build_resolver, directory=str(tmp_path)),
        )
    )
    return lookup.LookupRouter(
        provider, pins if pins is not None else {"dim": {"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}}
    )


def test_router_without_pins_fails_unfrozen() -> None:
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(dispatch.open_lookup_router(_FakeDb([]), _Plan(), ports=PORTS))
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "lookup_pins" in excinfo.value.message


def test_open_lookup_router_uses_the_frozen_version(tmp_path: Any, monkeypatch) -> None:
    version = _artifact(tmp_path)
    row = _version_row(version)
    version.close()
    # 生产里 `directory` 用配置的产物根；测试把它钉到 tmp_path。
    monkeypatch.setattr(
        lookup,
        "resolver_factory",
        lambda ports: partial(resource_lookup.build_resolver, directory=str(tmp_path)),
    )
    router = asyncio.run(
        dispatch.open_lookup_router(_FakeDb([row]), _Plan({"dim": {"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}}), ports=PORTS)
    )
    assert router("dim", "customer", 2) == [{"id": 2, "region": "US"}]
    assert router.calls == 1


def test_router_refuses_a_version_without_index(tmp_path: Any) -> None:
    router = _wire(tmp_path, _artifact(tmp_path, with_index=False))
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        router("dim", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_INDEX_ABSENT


def test_router_refuses_a_foreign_table_without_reading_live_data(tmp_path: Any) -> None:
    router = _wire(tmp_path, _artifact(tmp_path))
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        router("dim", "orders", 1)
    assert excinfo.value.kind == lookup.KIND_RESOLVER_FAILED
    assert "不回退读活表" in excinfo.value.message


def test_missing_version_row_is_unfrozen_not_empty(tmp_path: Any) -> None:
    version = _artifact(tmp_path)
    version.close()
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(
            lookup.open_provider(
                _FakeDb([]),
                [{"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}],
                ports=PORTS,
                factory=partial(resource_lookup.build_resolver, directory=str(tmp_path)),
            )
        )
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "查不到" in excinfo.value.message


def test_version_only_pin_is_refused_instead_of_read_as_someone_elses_table() -> None:
    """计划里只钉了版本号、没钉资源号 → 明确 `lookup_unfrozen`，不猜资源、不读活表。"""
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(dispatch.open_lookup_router(_FakeDb([]), _Plan({"dim": "ver-1"}), ports=PORTS))
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "resource_id" in excinfo.value.message


def test_lookup_op_gets_the_column_through_the_real_resolver(tmp_path: Any) -> None:
    router = _wire(tmp_path, _artifact(tmp_path))
    schema = Schema.from_json(
        [{"name": "customer_id", "type": "int"}, {"name": "amount", "type": "int"}]
    )
    chain = compile_chain([dict(_SPEC)], schema, lookup=router)
    out = chain.run([{"customer_id": 1, "amount": 10}])
    assert out == [{"customer_id": 1, "amount": 10, "region": "EU"}]
    assert "region" in [field.name for field in chain.output_schema.fields]
