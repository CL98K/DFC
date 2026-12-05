"""D3：`dfc-schema-manifest-v1` 语义投影 / JCS / 摘要 / 差异明细（单测，注入行集合）。

不依赖真实数据库：所有目录行都是本地 dict，键名与
`dfc.store.manifest_projection` 的 SQL 别名一致。真实库用例在
`tests/integration/test_schema_manifest_deep.py`。
"""

from __future__ import annotations

import copy
import json

import pytest

from dfc.common.jsonx import canonical_digest
from dfc.store import manifest_projection as mp
from dfc.store import schema as db_schema


# ---------------------------------------------------------------------------
# 行集合夹具
# ---------------------------------------------------------------------------


def _meta(*, owner: str = "postgres", version: int = 190000) -> list[dict]:
    return [{"server_version_num": version, "schema": "public", "schema_owner": owner}]


def _relation(
    name: str,
    oid: int,
    *,
    kind: str = "r",
    owner: str = "postgres",
    seq: bool = False,
) -> dict:
    row = {
        "oid": oid,
        "schema": "public",
        "name": name,
        "relkind": kind,
        "owner": owner,
        "persistence": "p",
        "row_security": False,
        "force_row_security": False,
        "is_partition": False,
        "partition_bound": None,
        "view_definition": "SELECT 1" if kind in ("v", "m") else None,
        "seq_start": None,
        "seq_increment": None,
        "seq_min": None,
        "seq_max": None,
        "seq_cache": None,
        "seq_cycle": None,
        "parents": [],
        "owned_by": None,
    }
    if seq:
        row.update(
            {
                "seq_start": "1",
                "seq_increment": "1",
                "seq_min": "1",
                "seq_max": "9223372036854775807",
                "seq_cache": "1",
                "seq_cycle": False,
                "owned_by": {"schema": "public", "table": "t_a", "column": "id"},
            }
        )
    return row


def _column(
    relation: str,
    ordinal: int,
    name: str,
    *,
    type_schema: str = "pg_catalog",
    type_name: str = "text",
    typmod: int = -1,
    not_null: bool = False,
) -> dict:
    return {
        "relation": relation,
        "ordinal": ordinal,
        "name": name,
        "type_schema": type_schema,
        "type_name": type_name,
        "typmod": typmod,
        "array_dims": 0,
        "element_schema": None,
        "element_name": None,
        "collation_schema": "pg_catalog",
        "collation_name": "default",
        "not_null": not_null,
        "default_text": None,
        "generated": "",
        "identity": "",
        "acl": [],
    }


def _constraint(
    relation: str,
    name: str,
    *,
    kind: str = "p",
    keys: list[str] | None = None,
    ref: dict | None = None,
    definition: str | None = None,
) -> dict:
    return {
        "relation": relation,
        "name": name,
        "kind": kind,
        "keys": keys or [],
        "ref_schema": ref["schema"] if ref else None,
        "ref_relation": ref["table"] if ref else None,
        "ref_relkind": "r" if ref else None,
        "ref_keys": ref["columns"] if ref else [],
        "on_update": "a" if ref else " ",
        "on_delete": "a" if ref else " ",
        "match_type": "s" if ref else " ",
        "deferrable": False,
        "deferred": False,
        "validated": True,
        "no_inherit": False,
        "is_local": True,
        "inherit_count": 0,
        "definition": definition,
    }


def _index(
    relation: str,
    name: str,
    *,
    constraint: str | None = None,
    key_column: str = "id",
    unique: bool = True,
    primary: bool = True,
) -> dict:
    return {
        "relation": relation,
        "name": name,
        "constraint_name": constraint,
        "is_unique": unique,
        "is_valid": True,
        "is_ready": True,
        "is_primary": primary,
        "method": "btree",
        "predicate": None,
        "keys": [
            {
                "position": 1,
                "column": key_column,
                "expression": None,
                "descending": False,
                "nulls_first": False,
                "opclass_schema": "pg_catalog",
                "opclass": "text_ops",
            }
        ],
        "include_columns": [],
    }


def _function(
    name: str,
    oid: int,
    *,
    owner: str = "dfc_alert_writer",
    arguments: list[dict] | None = None,
) -> dict:
    return {
        "oid": oid,
        "schema": "public",
        "name": name,
        "kind": "f",
        "language": "plpgsql",
        "arguments": arguments
        if arguments is not None
        else [{"schema": "pg_catalog", "name": "text"}],
        "returns_schema": "pg_catalog",
        "returns_name": "bool",
        "returns_set": False,
        "volatility": "v",
        "security_definer": True,
        "strict": False,
        "leakproof": False,
        "parallel": "u",
        "config": ["search_path=pg_catalog, public"],
        "source": "BEGIN RETURN true; END;",
        "sql_body": None,
        "argument_defaults": None,
        "owner": owner,
    }


def _acl_row(
    object_kind: str,
    object_oid: int,
    *,
    privilege: str = "SELECT",
    grantee: str = "postgres",
    grantor: str = "postgres",
    grantable: bool = False,
    object_name: str = "",
) -> dict:
    return {
        "object_kind": object_kind,
        "object_oid": object_oid,
        "object_schema": "public",
        "object_name": object_name,
        "grantee": grantee,
        "grantor": grantor,
        "privilege": privilege,
        "grantable": grantable,
    }


def _rows() -> dict[str, list[dict]]:
    return {
        "meta": _meta(),
        "relations": [
            _relation("t_a", 100),
            _relation("t_b", 101),
            _relation("v_a", 102, kind="v"),
            _relation("s_a", 103, kind="S", seq=True),
        ],
        "columns": [
            _column("t_a", 1, "id", not_null=True),
            _column("t_a", 2, "name"),
            _column("t_b", 1, "id", not_null=True),
            _column("t_b", 2, "a_id"),
            _column("v_a", 1, "id"),
        ],
        "constraints": [
            _constraint("t_a", "t_a_pkey", keys=["id"], definition="PRIMARY KEY (id)"),
            _constraint("t_b", "t_b_pkey", keys=["id"], definition="PRIMARY KEY (id)"),
            _constraint(
                "t_b",
                "t_b_a_id_fkey",
                kind="f",
                keys=["a_id"],
                ref={"schema": "public", "table": "t_a", "columns": ["id"]},
                definition="FOREIGN KEY (a_id) REFERENCES t_a(id)",
            ),
        ],
        "indexes": [
            _index("t_a", "t_a_pkey", constraint="t_a_pkey"),
            _index("t_b", "t_b_pkey", constraint="t_b_pkey"),
        ],
        "functions": [_function("f_health", 200)],
        "acl": [
            _acl_row("schema", 10, privilege="USAGE", object_name="public"),
            _acl_row("schema", 10, privilege="CREATE", object_name="public"),
            _acl_row("relation", 100, object_name="t_a"),
            _acl_row(
                "function", 200, privilege="EXECUTE", object_name="f_health"
            ),
        ],
        "default_acl": [],
        "view_dependencies": [
            {
                "view_schema": "public",
                "view_name": "v_a",
                "view_relkind": "v",
                "ref_schema": "public",
                "ref_name": "t_a",
                "ref_relkind": "r",
            }
        ],
    }


def _digest(rows, **kwargs) -> str:
    return mp.digest_of(mp.projection_from_rows(rows, **kwargs))


# ---------------------------------------------------------------------------
# 投影与摘要
# ---------------------------------------------------------------------------


def test_projection_has_exact_root_and_is_stable():
    rows = _rows()
    first = mp.projection_from_rows(rows)
    second = mp.projection_from_rows(copy.deepcopy(rows))
    assert set(first) == set(mp.ROOT_FIELDS)
    assert first["format"] == "dfc-schema-manifest-v1"
    assert first["pg_major"] == 19
    assert first["schema"] == "public"
    assert first == second
    assert mp.digest_of(first) == mp.digest_of(second)
    assert mp.digest_of(first) == canonical_digest(first)


def test_objects_sorted_and_identity_has_no_oid():
    manifest = mp.projection_from_rows(_rows())
    identities = [tuple(obj["identity"]) for obj in manifest["objects"]]
    assert identities == sorted(identities)
    assert all(not any(part.isdigit() for part in identity[:1]) for identity in identities)
    assert any(obj["identity"] == ["table", "public", "t_a"] for obj in manifest["objects"])
    assert any(
        obj["identity"] == ["function", "public", "f_health", "pg_catalog.text"]
        for obj in manifest["objects"]
    )
    assert any(obj["kind"] == "sequence" for obj in manifest["objects"])


def test_foreign_key_dependency_is_managed_and_view_dependency_present():
    manifest = mp.projection_from_rows(_rows())
    assert {
        "dependent": ["table", "public", "t_b"],
        "referenced": ["table", "public", "t_a"],
        "kind": "foreign_key",
        "external": False,
    } in manifest["dependencies"]
    assert {
        "dependent": ["view", "public", "v_a"],
        "referenced": ["table", "public", "t_a"],
        "kind": "view_dependency",
        "external": False,
    } in manifest["dependencies"]
    assert manifest["dependencies"] == sorted(
        manifest["dependencies"],
        key=lambda dep: (
            json.dumps(dep["dependent"], ensure_ascii=False),
            json.dumps(dep["referenced"], ensure_ascii=False),
            dep["kind"],
        ),
    )


def test_comments_oids_and_unknown_row_keys_do_not_change_digest():
    """注释/排版/oid/时间不入摘要：多出 comments 行、改 oid 但 ACL 同步改，摘要不变。"""
    base = _digest(_rows())
    mutated = copy.deepcopy(_rows())
    mutated["comments"] = [
        {"object_kind": "relation", "object_oid": 100, "comment": "t131 起说明"},
    ]
    for row in mutated["relations"]:
        row["oid"] = row["oid"] + 5000
    for row in mutated["functions"]:
        row["oid"] = row["oid"] + 5000
    for row in mutated["acl"]:
        if row["object_oid"] in (100, 200, 10):
            row["object_oid"] = row["object_oid"] + 5000
    assert _digest(mutated) == base


def test_column_order_changes_digest_and_diff_is_readable():
    base_rows = _rows()
    base = _digest(base_rows)
    mutated = copy.deepcopy(base_rows)
    mutated["columns"][0]["ordinal"] = 3  # t_a.id 从第 1 列挪到第 3 列
    assert _digest(mutated) != base

    actual = mp.projection_from_rows(mutated)
    expected = mp.projection_from_rows(base_rows)
    differences = mp.manifest_differences(expected, actual)
    assert differences
    assert any("columns[ordinal=3]" in item for item in differences) or any(
        "columns" in item for item in differences
    )
    assert differences == mp.manifest_differences(expected, actual)


def test_added_index_changes_digest_and_reports_extra_object_field():
    base_rows = _rows()
    mutated = copy.deepcopy(base_rows)
    mutated["indexes"].append(
        _index("t_b", "idx_t_b_a_id", key_column="a_id", constraint=None, unique=False, primary=False)
    )
    assert _digest(mutated) != _digest(base_rows)
    differences = mp.manifest_differences(
        mp.projection_from_rows(base_rows), mp.projection_from_rows(mutated)
    )
    assert any("indexes[name=idx_t_b_a_id]" in item for item in differences)


def test_acl_change_changes_digest_only_with_acl():
    base_rows = _rows()
    mutated = copy.deepcopy(base_rows)
    mutated["acl"].append(_acl_row("relation", 100, privilege="INSERT", object_name="t_a"))
    assert _digest(mutated) != _digest(base_rows)
    differences = mp.manifest_differences(
        mp.projection_from_rows(base_rows), mp.projection_from_rows(mutated)
    )
    assert any(
        "对象[table / public / t_a].definition.acl" in item for item in differences
    )


def test_include_owner_switch_ignores_owner_changes():
    left = _rows()
    right = copy.deepcopy(left)
    right["meta"][0]["schema_owner"] = "other_owner"
    for row in right["relations"]:
        if row["name"] == "t_a":
            row["owner"] = "other_owner"
    assert _digest(left) != _digest(right)
    assert _digest(left, include_owner=False) == _digest(right, include_owner=False)


def test_missing_and_extra_objects_are_reported_deterministically():
    base = mp.projection_from_rows(_rows())
    mutated = copy.deepcopy(base)
    mutated["objects"] = [obj for obj in mutated["objects"] if obj["identity"] != ["table", "public", "t_b"]]
    differences = mp.manifest_differences(base, mutated)
    assert any("缺少对象" in item and "t_b" in item for item in differences)
    assert differences == mp.manifest_differences(base, mutated)


def test_dependencies_differ_when_foreign_key_disappears():
    base_rows = _rows()
    mutated = copy.deepcopy(base_rows)
    mutated["constraints"] = [
        c for c in mutated["constraints"] if c["name"] != "t_b_a_id_fkey"
    ]
    differences = mp.manifest_differences(
        mp.projection_from_rows(base_rows), mp.projection_from_rows(mutated)
    )
    assert any("manifest.dependencies" in item for item in differences)


# ---------------------------------------------------------------------------
# fail closed
# ---------------------------------------------------------------------------


def test_unknown_relkind_fails_closed():
    rows = _rows()
    rows["relations"][0]["relkind"] = "f"  # 外部表：当前不予表示
    with pytest.raises(mp.ManifestProjectionError, match="relkind"):
        mp.projection_from_rows(rows)


def test_duplicate_identity_fails_closed():
    rows = _rows()
    rows["functions"].append(_function("f_health", 201))  # 同名同参 → 同一 identity
    with pytest.raises(mp.ManifestProjectionError, match="身份重复"):
        mp.projection_from_rows(rows)


def test_missing_section_fails_closed():
    rows = _rows()
    del rows["indexes"]
    with pytest.raises(mp.ManifestProjectionError, match="缺少区段"):
        mp.projection_from_rows(rows)


def test_unprojected_acl_target_fails_closed():
    rows = _rows()
    rows["acl"].append(_acl_row("relation", 999, object_name="ghost"))
    with pytest.raises(mp.ManifestProjectionError, match="未投影"):
        mp.projection_from_rows(rows)


def test_manifest_shape_is_validated():
    manifest = mp.projection_from_rows(_rows())
    assert mp.digest_of(manifest)
    drifted = dict(manifest)
    drifted["extra"] = True
    with pytest.raises(mp.ManifestProjectionError, match="根字段"):
        mp.digest_of(drifted)


def test_load_manifest_roundtrip_and_errors(tmp_path):
    manifest = mp.projection_from_rows(_rows())
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    assert mp.load_manifest(path) == manifest
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(mp.ManifestProjectionError, match="不是合法 JSON"):
        mp.load_manifest(bad)


# ---------------------------------------------------------------------------
# schema.check_manifest 的深检开关
# ---------------------------------------------------------------------------


def test_check_manifest_deep_without_conn_keeps_legacy_behavior():
    assert db_schema.check_manifest("same", expected="same") == "same"
    with pytest.raises(db_schema.SchemaError, match="尚未初始化"):
        db_schema.check_manifest(None, expected="same")
    with pytest.raises(db_schema.SchemaError, match="不一致"):
        db_schema.check_manifest("other", expected="same")


def test_check_manifest_deep_requires_trusted_manifest():
    with pytest.raises(db_schema.SchemaError, match="缺少可信 manifest"):
        db_schema.check_manifest("same", expected="same", conn=object())


def test_check_manifest_deep_compares_projection_digest(monkeypatch):
    monkeypatch.setattr(mp, "manifest_digest", lambda conn, **kwargs: "a" * 64)
    assert (
        db_schema.check_manifest(
            "same", expected="same", conn=object(), manifest="a" * 64
        )
        == "same"
    )
    with pytest.raises(db_schema.SchemaError, match="语义投影摘要"):
        db_schema.check_manifest(
            "same", expected="same", conn=object(), manifest="b" * 64
        )


def test_check_manifest_deep_compares_manifest_object(monkeypatch):
    manifest = mp.projection_from_rows(_rows())
    monkeypatch.setattr(mp, "project_manifest", lambda conn, **kwargs: manifest)
    assert (
        db_schema.check_manifest("same", expected="same", conn=object(), manifest=manifest)
        == "same"
    )
    drifted = copy.deepcopy(manifest)
    drifted["owner"] = "other_owner"
    with pytest.raises(db_schema.SchemaError, match="语义投影"):
        db_schema.check_manifest(
            "same", expected="same", conn=object(), manifest=drifted
        )
