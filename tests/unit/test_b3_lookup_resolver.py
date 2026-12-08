"""B3/B4：冻结版本 lookup 解析器（`dfc/services/resource/lookup.py`）。

合同（lead 裁决第 7 项）：lookup 只能命中发布时**冻结**的索引，不能回落读活表；
非冻结版本、缺索引、版本不匹配一律 `LookupUnavailable`（带 `kind` 便于调用方分层）。

假数据库必须照抄真实语义：`dfc.store.pg.Database.execute` 只回**行数**，取行要用
`fetch_all`（见 `dfc/store/pg.py:90/:106`）。上一版夹具让 `execute` 直接回行列表，
把「用错 API」这个真 bug 藏了很久。
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, materialize
from dfc.services.resource.lookup import (
    LookupUnavailable,
    MaterializedLookupResolver,
    build_resolver,
    lookup_index_demands,
)

ROWS = [{"id": 1, "region": "EU"}, {"id": 2, "region": "US"}, {"id": 3, "region": "EU"}]


def _artifact(tmp_path, rows=ROWS, *, index_specs=None):
    payload = codec.encode(rows)
    return materialize.materialize(
        payload,
        resource_id="res-1",
        version_id="ver-1",
        sha256=codec.digest(payload),
        size_bytes=len(payload),
        directory=str(tmp_path),
        index_specs=index_specs,
        keep=True,  # 句柄关掉后产物要留着给 build_resolver 读
    )


def _spec(columns=("id",), *, binding_id="by_id", unique=True):
    return [{"binding_id": binding_id, "columns": list(columns), "unique": unique}]


def _resolver(version, *, base="dim", table="customer", binding_id="by_id", **kwargs):
    return MaterializedLookupResolver(
        version=version, base=base, table=table, binding_id=binding_id, **kwargs
    )


class _RowDb:
    """只实现 `fetch_all` 的 `Database` 替身。"""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str, Any]] = []

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        self.calls.append((sql, tuple(params)))
        return [dict(row) for row in self._rows]

    async def execute(self, sql: str, params: Any = ()) -> int:  # pragma: no cover
        raise AssertionError("取行不该走 execute：它只回行数")


class _CountOnlyDb:
    """只有 `execute`、且按真实语义回**行数**的替身。"""

    async def execute(self, sql: str, params: Any = ()) -> int:
        return 0


def _version_row(version, **overrides):
    row = {
        "id": "ver-1",
        "resource_id": "res-1",
        "sha256": version.digest,
        "size_bytes": version.size_bytes,
        "row_count": version.row_count,
        "columns": ",".join(version.columns),
    }
    row.update(overrides)
    return row


def _build(tmp_path, version, *, rows=None, **kwargs):
    db = _RowDb([_version_row(version)] if rows is None else list(rows))
    version.close()
    kwargs.setdefault("directory", str(tmp_path))
    kwargs.setdefault("resource_id", "res-1")
    return asyncio.run(build_resolver(db, "ver-1", **kwargs))


def test_unique_hit_returns_the_frozen_row(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        assert resolver.lookup("dim", "customer", 2) == [{"id": 2, "region": "US"}]


def test_miss_returns_empty_list(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        assert resolver.lookup("dim", "customer", 999) == []


def test_index_is_type_sensitive(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        # 1 与 True 在 Python 里相等，索引口径必须区分
        assert resolver.lookup("dim", "customer", True) == []


def test_index_missing_is_rejected(tmp_path):
    version = _artifact(tmp_path)  # 物化时没声明索引
    with _resolver(version, binding_id=None) as resolver:
        assert resolver.binding_id is None
        with pytest.raises(LookupUnavailable) as caught:
            resolver.lookup("dim", "customer", 1)
    assert caught.value.kind == "unwired"
    assert "没有可用于 lookup 的唯一索引" in str(caught.value)


def test_build_resolver_reports_missing_index(tmp_path):
    version = _artifact(tmp_path)
    resolver = _build(tmp_path, version)
    assert resolver is not None
    with resolver, pytest.raises(LookupUnavailable) as caught:
        resolver.lookup("dim", "customer", 1)
    assert "没有冻结任何 lookup 索引" in str(caught.value)


def test_build_resolver_rejects_version_mismatch(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    rows = [_version_row(version, row_count=version.row_count + 5)]
    with pytest.raises(LookupUnavailable) as caught:
        _build(tmp_path, version, rows=rows)
    assert caught.value.kind == "mismatch"
    assert "行数不符" in str(caught.value)


def test_build_resolver_returns_none_for_unknown_version():
    resolver = asyncio.run(
        build_resolver(_RowDb([]), "nope", resource_id="res-1")
    )
    assert resolver is None


def test_build_resolver_requires_a_row_api():
    with pytest.raises(TypeError) as caught:
        asyncio.run(build_resolver(_CountOnlyDb(), "ver-1", resource_id="res-1"))
    assert "fetch_all" in str(caught.value)


def test_build_resolver_finds_the_frozen_row(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    resolver = _build(tmp_path, version, base="dim", table="customer")
    assert resolver is not None
    with resolver:
        assert resolver.version_id == "ver-1"
        assert resolver.resource_id == "res-1"
        assert resolver.lookup("dim", "customer", 1) == [{"id": 1, "region": "EU"}]


def test_build_resolver_queries_by_version_and_resource(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    db_rows = [_version_row(version)]
    version.close()
    db = _RowDb(db_rows)
    resolved = asyncio.run(
        build_resolver(db, "ver-1", resource_id="res-1", directory=str(tmp_path))
    )
    assert resolved is not None
    resolved.close()
    sql, params = db.calls[0]
    assert "resource_id = %s" in sql
    assert params == ("ver-1", "res-1")


def test_read_rows_returns_the_whole_frozen_table(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        assert resolver.read_rows() == ROWS


def test_location_lists_frozen_files_with_digests(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        location = resolver.location()
    assert os.path.isdir(location["path"])
    assert location["digest"] == version.digest
    names = {item["name"] for item in location["files"]}
    assert {"rows.bin", "offsets.bin", "meta.json"} <= names
    assert any(name.startswith("index-") for name in names)
    assert all(len(item["sha256"]) == 64 for item in location["files"])
    assert all(os.path.isfile(item["path"]) for item in location["files"])


def test_manifest_allowlist_rejects_unexpected_file(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    allowed = [os.path.join(version.path, "manifest.json")]
    with pytest.raises(LookupUnavailable) as caught:
        _resolver(version, manifest_allowlist=allowed)
    assert caught.value.kind == "mismatch"
    assert "不在冻结清单里" in str(caught.value)


def test_foreign_base_or_table_is_rejected(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    with _resolver(version) as resolver:
        with pytest.raises(LookupUnavailable) as caught:
            resolver.lookup("dim", "orders", 1)
    assert caught.value.kind == "mismatch"
    assert "不服务" in str(caught.value)


def test_closed_resolver_refuses_further_lookups(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    resolver = _resolver(version)
    resolver.close()
    with pytest.raises(LookupUnavailable):
        resolver.lookup("dim", "customer", 1)


def test_manifest_freezes_the_index_contract(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec())
    manifest = json.loads(open(version.manifest_path, "rb").read())
    (index,) = manifest["indexes"]
    assert set(index) == {"binding_id", "columns", "unique", "spec_sha256", "rows", "files"}
    assert index["binding_id"] == "by_id"
    assert index["columns"] == ["id"]
    assert index["unique"] is True
    assert int(index["rows"]) == len(ROWS)
    (index_file,) = index["files"]
    assert index_file["name"].startswith("index-") and index_file["name"].endswith(".idx")
    assert index_file["name"] in {entry["name"] for entry in manifest["files"]}

    contract = version.index_contracts[0]
    assert contract.key_column == "id"
    assert contract.unique is True
    assert contract.rows == len(ROWS)
    assert contract.spec_sha256 == index["spec_sha256"]
    assert version.manifest["indexes"] == manifest["indexes"]
    version.close()


def test_reuse_does_not_serve_an_artifact_without_the_requested_index(tmp_path):
    """先物化「无索引」的同版本产物，再按发布需求请求索引时必须重建。"""
    version = _artifact(tmp_path)
    assert version.index_contracts == ()
    version.close()

    payload = codec.encode(ROWS)
    again = materialize.materialize(
        payload,
        resource_id="res-1",
        version_id="ver-1",
        sha256=codec.digest(payload),
        size_bytes=len(payload),
        directory=str(tmp_path),
        index_specs=_spec(),
        keep=True,
    )
    assert [contract.binding_id for contract in again.index_contracts] == ["by_id"]
    with _resolver(again) as resolver:
        assert resolver.lookup("dim", "customer", 3) == [{"id": 3, "region": "EU"}]


def test_non_unique_index_returns_every_row_of_the_key(tmp_path):
    version = _artifact(tmp_path, index_specs=_spec(columns=("region",), unique=False))
    with _resolver(version) as resolver:
        assert resolver.lookup("dim", "customer", "EU") == [
            {"id": 1, "region": "EU"},
            {"id": 3, "region": "EU"},
        ]
    version.close()


def test_duplicate_value_in_unique_index_is_refused(tmp_path):
    with pytest.raises(ApiError) as caught:
        _artifact(tmp_path, index_specs=_spec(columns=("region",), unique=True))
    assert "重复值" in caught.value.message


def test_multi_column_index_is_refused(tmp_path):
    with pytest.raises(ApiError) as caught:
        _artifact(tmp_path, index_specs=_spec(columns=("id", "region")))
    assert "单列" in caught.value.message


def test_index_column_must_be_frozen(tmp_path):
    with pytest.raises(ApiError) as caught:
        _artifact(tmp_path, index_specs=_spec(columns=("missing",)))
    assert "不在冻结列里" in caught.value.message


def _lookup_node(node_id, *, base="dim", table="customer", key="customer_id"):
    return {
        "id": node_id,
        "type": "operator",
        "spec": {
            "operator_ref": {"op": "lookup"},
            "param_values": {"base": base, "table": table, "key": key},
        },
    }


def _resource_node(node_id, *, alias=None, resource_id="res-1", version_id="ver-1"):
    spec: dict[str, Any] = {"resource_id": resource_id, "resource_version_id": version_id}
    if alias:
        spec["alias"] = alias
    return {"id": node_id, "type": "resource", "spec": spec}


def test_lookup_index_demands_derive_unique_single_column_indexes():
    nodes = [
        _resource_node("res", alias="dim"),
        _lookup_node("lk", base="dim", table="customer", key="customer_id"),
    ]
    demands = lookup_index_demands(nodes)
    assert demands == [
        {
            "resource_id": "res-1",
            "resource_version_id": "ver-1",
            "node_id": "res",
            "table": "customer",
            "binding_id": "dim.customer.customer_id",
            "columns": ["customer_id"],
        }
    ]


def test_lookup_index_demands_skip_unfrozen_and_incomplete_nodes():
    nodes = [
        _resource_node("draft", resource_id="", version_id=""),
        _resource_node("res", alias="dim"),
        _lookup_node("frozen-base", base="dim", table="customer", key="customer_id"),
        _lookup_node("draft-base", base="draft", table="customer", key="customer_id"),
        _lookup_node("incomplete", base="dim", table="", key="customer_id"),
    ]
    assert [item["binding_id"] for item in lookup_index_demands(nodes)] == [
        "dim.customer.customer_id"
    ]
