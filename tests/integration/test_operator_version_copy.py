"""D-236：跨空间复制必须搬「有 DEFAULT / 可空」的声明列 —— 集成测试（真实 HTTP + 真实 PG）。

背景（`docs/impl/文档与实现差异.md` D-236）：`dfc/services/workspace/transfer.py` 的复制
SQL 用的是显式列清单，漏一列不会报错——只要那列有 DEFAULT 或可空，副本就会被**默认值
静默兜底**，把源资产的声明抹成「空声明」。本文件钉住四类：

1. `dfc_operator_version.input_schema` / `output_schema` / `io_schema_sha256`
   —— D-236 本体（DEFAULT `'{"fields": []}'` / 可空）；
2. `dfc_model_edge.edge_type` —— DEFAULT `'stream'`，漏抄则 union/trigger/table 边
   在副本里退化成主链实线（D-236 同类，普查发现）；
3. `dfc_resource.source_config` —— DEFAULT `'{}'`，漏抄则来源契约留痕（D-215）被抹平；
4. `dfc_operator.category_id` —— 业务分类（非空 + 复合外键），副本一律落在目标空间指定的分类。

每例都真跑 `POST /asset-transfers/validate` + `POST /asset-transfers`，再回查副本行；
断言的是「副本列值 == 源列值」，而不仅是「不报错」——默认值兜底恰好也不报错。
"""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

import support
from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import assets_transfer as transfer_handlers

DOMAIN_ROUTES = list(transfer_handlers.ROUTES)

SHA256_RE = r"^[0-9a-f]{64}$"
DEFAULT_SCHEMA = {"fields": []}


# --------------------------------------------------------------------------- #
# 布线 / 造数
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-opver-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-opver-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()):
    rows = await _fetch_all(dsn, sql, params)
    assert rows, f"没有查到期望的行：{sql}"
    return rows[0]


async def _user_id(dsn: str, account: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    return str(row["id"])


def _key() -> str:
    return str(uuid.uuid4())


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


async def _create_workspace(
    api: support.Api, token: str, dsn: str, name: str, *, members: list[str],
    direction: str = "datasource",
) -> dict:
    resp = await api.post(
        "/workspaces",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "remark": "", "direction": direction, "members": list(members)},
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    # 资产头 `category_id` 非空、外键是 (workspace_id, category_id)：每个空间都得有自己的
    # 分类；`dfc_asset_classification.id` 是全局主键，故按空间派生 id。
    workspace_id = str(resp.data["id"])
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, false, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (f"cat_{workspace_id}", workspace_id, name),
    )
    return resp.data


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _transfer(
    api: support.Api, token: str, dsn: str, *, source_id: str, target_id: str,
    owner_id: str, assets: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """validate + apply 走完整链路，返回 `{kind: copied_item}`。"""
    permission = await _permission_revision(api, token, source_id)
    body: dict[str, Any] = {
        "mode": "copy_new_ids",
        "source_workspace_id": source_id,
        "target_workspace_id": target_id,
        "target_owner_id": owner_id,
        "target_category_id": f"cat_{target_id}",
        "assets": assets,
        "expected_permission_revision": permission,
    }
    validated = await api.post("/asset-transfers/validate", token=token, body=body)
    assert validated.status == 200, validated.raw
    assert validated.data["ok"] is True, validated.data
    apply_body = dict(body)
    apply_body["plan_hash"] = validated.data["plan_hash"]
    applied = await api.post(
        "/asset-transfers", token=token, headers={"Idempotency-Key": _key()}, body=apply_body
    )
    assert applied.status == 201, applied.raw
    return {item["kind"]: item for item in applied.data["copied"]}


async def _seed_operator(
    dsn: str, op: str, *, workspace_id: str, owner_id: str,
    input_schema: dict[str, Any], output_schema: dict[str, Any], io_sha: str | None,
    versions: list[int] | None = None,
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, revision, category_id)"
        " VALUES (%s, %s, %s, 1, %s, %s, 1, %s)",
        (op, owner_id, f"复制算子-{op}", stamp, workspace_id, f"cat_{workspace_id}"),
    )
    for version in versions or [1]:
        await _execute(
            dsn,
            "INSERT INTO dfc_operator_version"
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
            "  test_report, published_test_id, created_at, note, input_schema, output_schema,"
            "  io_schema_sha256)"
            " VALUES (%s, %s, 'row', 'rows', '{}'::jsonb, '复制用算子', 'def run(ctx): pass', %s,"
            " 'published', '{}'::jsonb, NULL, %s, NULL, %s, %s, %s)",
            (
                op,
                version,
                _sha("def run(ctx): pass"),
                stamp,
                json.dumps(input_schema, ensure_ascii=False),
                json.dumps(output_schema, ensure_ascii=False),
                io_sha,
            ),
        )
    return op


async def _seed_datasource(dsn: str, ds_id: str, *, workspace_id: str, created_by: str) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader',"
        " 'connected', 1, %s, %s, 'sql', '{}'::jsonb, %s, %s, 1, ('cat_' || %s))",
        (ds_id, f"复制源-{ds_id}", stamp, stamp, created_by, workspace_id, workspace_id),
    )
    return ds_id


async def _seed_resource(
    dsn: str, rid: str, *, workspace_id: str, created_by: str, ds_id: str | None = None,
    source_config: dict[str, Any],
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_resource (id, name, remark, source_kind, source_ds_id, source_ref,"
        " source_sql, refresh_cron, current_version_id, last_checked_at, created_by, created_at,"
        " workspace_id, revision, source_revision, refresh_schedule, source_config, category_id)"
        " VALUES (%s, %s, NULL, 'query', %s, NULL, 'select 1 as sku', NULL, NULL, NULL, %s, %s,"
        " %s, 1, 1, NULL, %s, ('cat_' || %s))",
        (
            rid,
            f"复制资源-{rid}",
            ds_id,
            created_by,
            stamp,
            workspace_id,
            json.dumps(source_config, ensure_ascii=False),
            workspace_id,
        ),
    )
    return rid


async def _seed_model_with_edges(
    dsn: str, model_id: str, *, workspace_id: str, owner_account: str,
    edges: list[tuple[str, str, str, str]],
) -> str:
    stamp = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v1', 1, 'draft', %s, '复制模型', %s, %s, %s, ('cat_' || %s))",
        (model_id, f"复制模型-{model_id}", owner_account, stamp, stamp, workspace_id, workspace_id),
    )
    for node_id in ("n_start", "n_input", "n_end"):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_node"
            " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
            " VALUES (%s, %s, %s, %s, '', 0, 0, 100, 40, '{}'::jsonb)",
            (model_id, node_id, node_id.split("_", 1)[1], node_id),
        )
    for edge_id, from_node, to_node, edge_type in edges:
        await _execute(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label, edge_type)"
            " VALUES (%s, %s, %s, %s, NULL, %s)",
            (model_id, edge_id, from_node, to_node, edge_type),
        )
    return model_id


# --------------------------------------------------------------------------- #
# 一、D-236 本体：算子版本的 IO 声明
# --------------------------------------------------------------------------- #
async def _scenario_operator_version_io(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "复制源空间", members=[admin_id], direction="operator")
    target = await _create_workspace(api, admin, dsn, "复制目标空间", members=[admin_id], direction="operator")

    input_schema = {
        "fields": [
            {"name": "sku", "type": "string", "nullable": False},
            {"name": "amount", "type": "decimal", "precision": 12, "scale": 2},
        ]
    }
    output_schema = {"fields": [{"name": "sku", "type": "string"}, {"name": "cnt", "type": "int"}]}
    io_sha = _sha(json.dumps([input_schema, output_schema], sort_keys=True, ensure_ascii=False))
    op = await _seed_operator(
        dsn, "op_io_declared", workspace_id=source["id"], owner_id=admin_id,
        input_schema=input_schema, output_schema=output_schema,
        io_sha=io_sha, versions=[1, 2],
    )

    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "operator", "id": op, "expected_revision": 1}],
    )
    new_op = copied["operator"]["target_id"]
    assert new_op != op, "副本必须换新 ID"

    rows = await _fetch_all(
        dsn,
        "SELECT version, input_schema, output_schema, io_schema_sha256"
        " FROM dfc_operator_version WHERE op = %s ORDER BY version",
        (new_op,),
    )
    assert [row["version"] for row in rows] == [1, 2], rows

    src = await _fetch_all(
        dsn,
        "SELECT version, input_schema, output_schema, io_schema_sha256"
        " FROM dfc_operator_version WHERE op = %s ORDER BY version",
        (op,),
    )
    for got, want in zip(rows, src):
        # jsonb 是规范化输出：相等即逐键逐值相等（键序无关，值不受空格影响）。
        assert got["input_schema"] == want["input_schema"] == input_schema, got
        assert got["output_schema"] == want["output_schema"] == output_schema, got
        # 哈希按源原样搬，不重算也不清空。
        assert got["io_schema_sha256"] == want["io_schema_sha256"] == io_sha, got


async def _scenario_operator_version_no_default(api: support.Api, dsn: str) -> None:
    """`{"fields": []}` 恰好是列 DEFAULT：只断言“不报错”会让默认值兜底蒙混过关。"""
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "无默认源空间", members=[admin_id], direction="operator")
    target = await _create_workspace(api, admin, dsn, "无默认目标空间", members=[admin_id], direction="operator")

    input_schema = {"fields": [{"name": "order_id", "type": "string"}]}
    output_schema = {"fields": [{"name": "order_id", "type": "string"}, {"name": "ok", "type": "bool"}]}
    op = await _seed_operator(
        dsn, "op_io_nondefault", workspace_id=source["id"], owner_id=admin_id,
        input_schema=input_schema, output_schema=output_schema,
        io_sha=_sha("declared-io"), versions=[1],
    )

    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "operator", "id": op, "expected_revision": 1}],
    )
    new_op = copied["operator"]["target_id"]

    row = await _fetch_one(
        dsn,
        "SELECT input_schema, output_schema, io_schema_sha256 FROM dfc_operator_version"
        " WHERE op = %s AND version = 1",
        (new_op,),
    )
    assert row["input_schema"] == input_schema, row
    assert row["output_schema"] == output_schema, row
    # 反「默认值兜底」：声明既不是空 schema，也不是 NULL。
    assert row["input_schema"] != DEFAULT_SCHEMA, row
    assert row["output_schema"] != DEFAULT_SCHEMA, row
    assert row["io_schema_sha256"] is not None, row


async def _scenario_io_schema_sha256(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "哈希源空间", members=[admin_id], direction="operator")
    target = await _create_workspace(api, admin, dsn, "哈希目标空间", members=[admin_id], direction="operator")

    io_sha = _sha("io-schema-v1")
    op = await _seed_operator(
        dsn, "op_io_sha", workspace_id=source["id"], owner_id=admin_id,
        input_schema={"fields": [{"name": "a", "type": "string"}]},
        output_schema={"fields": [{"name": "b", "type": "string"}]},
        io_sha=io_sha, versions=[1],
    )
    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "operator", "id": op, "expected_revision": 1}],
    )
    new_op = copied["operator"]["target_id"]
    row = await _fetch_one(
        dsn,
        "SELECT io_schema_sha256 FROM dfc_operator_version WHERE op = %s AND version = 1",
        (new_op,),
    )
    got = row["io_schema_sha256"]
    assert got == io_sha, (got, io_sha)
    assert len(got) == 64 and all(ch in "0123456789abcdef" for ch in got), got


async def _scenario_legacy_empty_declarations(api: support.Api, dsn: str) -> None:
    """存量版本可能本来就是空声明（0032 之前没有这两列，DEFAULT 让存量行可读）。"""
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "空声明源空间", members=[admin_id], direction="operator")
    target = await _create_workspace(api, admin, dsn, "空声明目标空间", members=[admin_id], direction="operator")

    op = await _seed_operator(
        dsn, "op_io_legacy", workspace_id=source["id"], owner_id=admin_id,
        input_schema=DEFAULT_SCHEMA, output_schema=DEFAULT_SCHEMA, io_sha=None, versions=[1],
    )
    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "operator", "id": op, "expected_revision": 1}],
    )
    new_op = copied["operator"]["target_id"]
    row = await _fetch_one(
        dsn,
        "SELECT input_schema, output_schema, io_schema_sha256 FROM dfc_operator_version"
        " WHERE op = %s AND version = 1",
        (new_op,),
    )
    assert row["input_schema"] == DEFAULT_SCHEMA, row
    assert row["output_schema"] == DEFAULT_SCHEMA, row
    assert row["io_schema_sha256"] is None, row


# --------------------------------------------------------------------------- #
# 二、普查同款：模型边语义 / 资源来源契约 / 算子分类
# --------------------------------------------------------------------------- #
async def _scenario_model_edge_type(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "边语义源空间", members=[admin_id], direction="model")
    target = await _create_workspace(api, admin, dsn, "边语义目标空间", members=[admin_id], direction="model")

    edges = [
        ("e_stream", "start", "input", "stream"),
        ("e_union", "input", "end", "union"),
        ("e_trigger", "start", "end", "trigger"),
        ("e_table", "start", "input", "table"),
    ]
    model_id = await _seed_model_with_edges(
        dsn, "mdl_edge_type", workspace_id=source["id"], owner_account=support.ADMIN_ACCOUNT,
        edges=edges,
    )
    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "model", "id": model_id, "expected_revision": 1}],
    )
    new_model = copied["model"]["target_id"]
    rows = await _fetch_all(
        dsn,
        "SELECT edge_id, edge_type FROM dfc_model_edge WHERE model_id = %s"
        " ORDER BY edge_id, edge_type",
        (new_model,),
    )
    # `edge_id` 是模型内作用域、原样搬；`edge_type` 必须逐条相等。
    got = sorted((row["edge_id"], row["edge_type"]) for row in rows)
    assert got == sorted((e[0], e[3]) for e in edges), got
    assert {row["edge_type"] for row in rows} == {"stream", "union", "trigger", "table"}, rows


async def _scenario_resource_source_config(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "来源契约源空间", members=[admin_id], direction="resource")
    target = await _create_workspace(api, admin, dsn, "来源契约目标空间", members=[admin_id], direction="resource")

    # 正例：只用**不带数据源引用**的资源，验证 D-215「来源契约 source_config 原样复制」。
    # 带 `source_ds_id` 的资源复制必然把 datasource 拉进依赖闭包，而 resource 方向只装
    # resource 类资产（`scope.DIRECTION_ASSET_KINDS`），在任何方向都无法整体复制
    # （契约 §9.9.3，`transfer._assert_direction_compatible`），故负例单列在下方。
    source_config = {"kind": "sql", "sql": "select 1 as sku"}
    rid = await _seed_resource(
        dsn, "rs_srccfg_src", workspace_id=source["id"], created_by=admin_id,
        ds_id=None, source_config=source_config,
    )
    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "resource", "id": rid, "expected_revision": 1}],
    )
    new_rid = copied["resource"]["target_id"]
    row = await _fetch_one(
        dsn,
        "SELECT source_kind, source_config, source_ds_id FROM dfc_resource WHERE id = %s",
        (new_rid,),
    )
    assert row["source_kind"] == "query", row
    # 来源契约整份留痕（D-215）：原样搬；无活引用，`source_ds_id` 仍为 NULL。
    assert row["source_config"] == source_config, row
    assert row["source_config"] != {}, row
    assert row["source_config"]["kind"] == "sql", row
    assert row["source_ds_id"] is None, row

    # 负例：带 `source_ds_id` 的资源复制会把 datasource 拉进闭包，跨类 → 409。
    ds_id = await _seed_datasource(dsn, "ds_srccfg_src", workspace_id=source["id"], created_by=admin_id)
    rid_ds = await _seed_resource(
        dsn, "rs_srccfg_ds", workspace_id=source["id"], created_by=admin_id,
        ds_id=ds_id, source_config={"kind": "query", "datasource_id": ds_id, "sql": "select 1 as sku"},
    )
    body: dict[str, Any] = {
        "mode": "copy_new_ids",
        "source_workspace_id": source["id"],
        "target_workspace_id": target["id"],
        "target_owner_id": admin_id,
        "target_category_id": f"cat_{target['id']}",
        "assets": [{"kind": "resource", "id": rid_ds, "expected_revision": 1}],
        "expected_permission_revision": await _permission_revision(api, admin, source["id"]),
    }
    rejected = await api.post("/asset-transfers/validate", token=admin, body=body)
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "workspace.direction_incompatible", rejected.raw
    assert rejected.data == {
        "kind": "datasource",
        "id": ds_id,
        "target_direction": "resource",
    }, rejected.data


async def _scenario_operator_category(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    source = await _create_workspace(api, admin, dsn, "分类源空间", members=[admin_id], direction="operator")
    target = await _create_workspace(api, admin, dsn, "分类目标空间", members=[admin_id], direction="operator")

    op = await _seed_operator(
        dsn, "op_category", workspace_id=source["id"], owner_id=admin_id,
        input_schema=DEFAULT_SCHEMA, output_schema=DEFAULT_SCHEMA,
        io_sha=None, versions=[1],
    )
    copied = await _transfer(
        api, admin, dsn, source_id=source["id"], target_id=target["id"], owner_id=admin_id,
        assets=[{"kind": "operator", "id": op, "expected_revision": 1}],
    )
    new_op = copied["operator"]["target_id"]
    row = await _fetch_one(dsn, "SELECT category_id FROM dfc_operator WHERE op = %s", (new_op,))
    # 新口径：副本落在调用方指定的目标分类，源空间的业务分类不随复制迁移。
    assert row["category_id"] == f"cat_{target['id']}", row


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_operator_version_io_declarations_are_copied_verbatim(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_version_io)


def test_copied_version_does_not_fall_back_to_default_schema(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_version_no_default)


def test_copied_io_schema_sha256_matches_source_and_pattern(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_io_schema_sha256)


def test_legacy_empty_declarations_can_be_copied(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_legacy_empty_declarations)


def test_model_edges_keep_edge_type(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_model_edge_type)


def test_resource_source_config_is_copied(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_resource_source_config)


def test_operator_category_is_copied(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_category)
