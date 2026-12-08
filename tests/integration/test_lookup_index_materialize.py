# -*- coding: utf-8 -*-
"""发布→物化→`build_resolver`→`lookup` 端到端（裁决 7 第一部分，真库 + 真文件）。

链路：`dfc_resource_version` 里登记的真实 payload → `publish.collect_lookup_bindings()`
（D2 发布期唯一入口：推导八键绑定并自动为 lookup 需求物化唯一索引）→
`dfc_resource_store.materialize_version()` → `lookup.build_resolver()` 打开同一份冻结产物
→ `resolver.lookup()` 命中。

为什么不从 HTTP `request_publish` 起：本用例要覆盖的是「发布期推导/物化」与「运行期解析器」
之间的真实对接（产物在磁盘上、索引在 manifest 里冻结、解析器只读冻结版本、不回落活表），
HTTP 层还需要流程编排与包冻结，超出 D2 的接线面。

需要 `DFC_PGPW`（缺省由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过）。
"""

from __future__ import annotations

import json
import os
from typing import Any

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources import materialize as mat
from dfc.runtime.resources import store as resource_store
from dfc.services.model import publish as publish_service
from dfc.services.resource import lookup as lookup_module
from dfc.store.pg import Database

ROWS = [
    {"id": 1, "region": "EU"},
    {"id": 2, "region": "US"},
    {"id": 3, "region": "EU"},
]

BINDING_ID = "dim.customer.id"


# --------------------------------------------------------------------------- #
# 夹具与种子
# --------------------------------------------------------------------------- #
def _run(api_db, scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="dfc-test-lookup-index", min_size=1, max_size=2)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


async def _seed_version(db: Database, resource_id: str, version_id: str) -> None:
    """落一个资源 + 一个真实版本（payload 由 `codec.pack` 生成，摘要与登记一致）。"""
    created_by = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert created_by is not None
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id)"
        " VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        (
            resource_id,
            f"资源-{resource_id}",
            "upload",
            created_by,
            timeutil.fmt(),
            None,  # `fk_resource_current` 要求先有版本行，稍后再回填
            "ws_test",
        ),
    )
    snapshot = codec.pack(ROWS)
    await db.execute(
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_by, created_at)"
        " VALUES (%s, %s, 1, %s, %s, %s, %s, %s, %s, %s)",
        (
            version_id,
            resource_id,
            snapshot.payload,
            snapshot.sha256,
            snapshot.size_bytes,
            snapshot.row_count,
            json.dumps(list(snapshot.columns), ensure_ascii=False),
            created_by,
            timeutil.fmt(),
        ),
    )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s", (version_id, resource_id)
    )


def _nodes(
    resource_id: str,
    version_id: str,
    *,
    node_id: str = "res_dim",
    alias: str = "dim",
    table: str = "customer",
    key: str = "id",
    sha256: str | None = None,
) -> list[dict[str, Any]]:
    """一个已冻结资源节点 + 一个引用它的 lookup 算子节点（发布画布形态）。"""
    resource = {
        "id": node_id,
        "type": "resource",
        "spec": {
            "resource_id": resource_id,
            "resource_version_id": version_id,
            "alias": alias,
            "sha256": sha256 or codec.pack(ROWS).sha256,
        },
    }
    lookup = {
        "id": "lk_dim",
        "type": "workflow",
        "spec": {
            "_operator_ref": {"op": "lookup"},
            "operator_ref": {"op": "lookup"},
            "param_values": {"base": alias, "table": table, "key": key},
        },
    }
    return [resource, lookup]


# --------------------------------------------------------------------------- #
# 1. 发布期物化 → 解析器 → 命中 / 未命中
# --------------------------------------------------------------------------- #
def test_publish_materialises_the_frozen_index_and_the_resolver_hits(api_db, tmp_path, monkeypatch):
    monkeypatch.setenv(mat.ENV_DIR, str(tmp_path))
    resource_id = "r-lookup-1"
    version_id = "r-lookup-1-v1"

    async def scenario(db: Database) -> None:
        await _seed_version(db, resource_id, version_id)

        # 发布期那一段：推导八键绑定并按 lookup 需求物化唯一索引（真实落盘）
        bindings = await publish_service.collect_lookup_bindings(db, _nodes(resource_id, version_id))
        assert bindings == [
            {
                "node_id": "res_dim",
                "resource_id": resource_id,
                "resource_version_id": version_id,
                "base": "res_dim",
                "table": "customer",
                "sha256": codec.pack(ROWS).sha256,
                "schema_sha256": bindings[0]["schema_sha256"],
                "index_spec_sha256": bindings[0]["index_spec_sha256"],
            }
        ]
        assert len(bindings[0]["schema_sha256"]) == 64
        assert len(bindings[0]["index_spec_sha256"]) == 64

        resolver = await lookup_module.build_resolver(
            db,
            version_id,
            resource_id=resource_id,
            base="dim",
            table="customer",
            key_column="id",
            directory=str(tmp_path),
        )
        assert resolver is not None
        try:
            assert resolver.version_id == version_id
            assert resolver.resource_id == resource_id
            assert resolver.binding_id == BINDING_ID

            assert resolver.lookup("dim", "customer", 2) == [{"id": 2, "region": "US"}]
            assert resolver.lookup("dim", "customer", 99) == []
            # 同一份冻结产物里，整表也读得出来（`read` 类算子用）
            assert resolver.read_rows() == ROWS

            location = resolver.location()
            names = [item["name"] for item in location["files"]]
            assert set(names) == {"rows.bin", "offsets.bin", "meta.json", f"index-{BINDING_ID}.idx"}
            assert location["digest"] == codec.digest(codec.pack(ROWS).payload)
            assert all(len(item["sha256"]) == 64 for item in location["files"])
        finally:
            resolver.close()

        # 冻结索引真的进了 manifest（不是内存里的临时映射）
        handle = mat.open_artifact(
            mat.artifact_path(
                resource_id=resource_id,
                version_id=version_id,
                sha256=codec.pack(ROWS).sha256,
                directory=str(tmp_path),
            ),
            keep=True,
            verify=True,
        )
        try:
            indexes = handle.manifest["indexes"]
            assert [item["binding_id"] for item in indexes] == [BINDING_ID]
            assert list(indexes[0]["columns"]) == ["id"]
            assert indexes[0]["unique"] is True
            assert int(indexes[0]["rows"]) == len(ROWS)
            contract, entries = handle.read_index(BINDING_ID)
            assert contract.key_column == "id"
            # 键就是 JSON 标量本身（行序即索引顺序）；`_key_of` 只在内存里加类型前缀
            assert entries == tuple((row["id"], index) for index, row in enumerate(ROWS))
        finally:
            handle.close()

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. 没物化索引的版本：明确拒绝，不当成「空维表」
# --------------------------------------------------------------------------- #
def test_version_without_frozen_index_is_refused(api_db, tmp_path, monkeypatch):
    monkeypatch.setenv(mat.ENV_DIR, str(tmp_path))
    resource_id = "r-lookup-2"
    version_id = "r-lookup-2-v1"

    async def scenario(db: Database) -> None:
        await _seed_version(db, resource_id, version_id)
        # 只物化产物，不声明索引（模拟历史上没有索引的发布）：产物本身能读，
        # 但解析器拿不到冻结索引，第一次查询就必须明确报错（绝不回落扫活表）。
        await resource_store.materialize_version(db, resource_id, version_id=version_id, keep=True)

        resolver = await lookup_module.build_resolver(
            db, version_id, resource_id=resource_id, directory=str(tmp_path)
        )
        assert resolver is not None
        try:
            with pytest.raises(lookup_module.LookupUnavailable) as caught:
                resolver.lookup("dim", "customer", 1)
        finally:
            resolver.close()
        assert caught.value.kind == lookup_module.KIND_UNWIRED
        assert "索引" in caught.value.message

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. 物化失败（版本不存在）→ 发布期 409，而不是半成品
# --------------------------------------------------------------------------- #
def test_materialisation_failure_becomes_not_publishable(api_db, tmp_path, monkeypatch):
    monkeypatch.setenv(mat.ENV_DIR, str(tmp_path))
    resource_id = "r-lookup-3"

    async def scenario(db: Database) -> None:
        await _seed_version(db, resource_id, "r-lookup-3-v1")
        with pytest.raises(ApiError) as caught:
            await publish_service.collect_lookup_bindings(
                db, _nodes(resource_id, "不存在", sha256="0" * 64)
            )
        assert caught.value.err == "model.not_publishable"
        assert "索引" in caught.value.message

    _run(api_db, scenario)
