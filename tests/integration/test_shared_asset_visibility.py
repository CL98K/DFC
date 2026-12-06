"""共享资产可见性：published 模型/算子对非成员的读用（契约 §9.3 `:896`、`:930`）。

非成员（有 `model` / `operator` 模块访问权，但不是源空间成员）只能看到：

- 资产所在业务分类**当前** `shared=true`；
- 资产已发布，且版本当前允许新引用（`published` + 已上线）；
- 只拿到对外安全契约投影：模型恰好 10 键，算子只含签名/类型/语义。

关闭 `shared` 后新发现立即消失，且详情与版本入口都回 `*.not_found`（403 会泄露
存在性）。成员侧的 DTO 与画布读取保持原样。`contract_hash` 是
`{schema_version:1, asset_id, version, input_spec, output_spec}` 的 RFC 8785 JCS
UTF-8 字节 SHA-256（小写 hex）；测试里用 `json.dumps(sort_keys=True,
separators=(",", ":"))` 独立手算，不复用服务层函数。
"""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers import operator as operator_handlers
from dfc.web.handlers.ext import model_versions as versions_handlers
from dfc.web.handlers.ext import publication as publication_handlers

#: 共享非成员模型投影：恰好这 10 键（契约 §9.3 `:896`）。
SHARED_MODEL_KEYS = {
    "id",
    "name",
    "desc",
    "workspace_id",
    "category_id",
    "version",
    "status",
    "input_spec",
    "output_spec",
    "contract_hash",
}

#: 成员列表的既有 DTO（15 键，2026-12-06 恢复 created_at），非成员路径不能改变它。
MEMBER_LIST_KEYS = {
    "id",
    "name",
    "version",
    "current_version",
    "promoted_at",
    "publication_operation_id",
    "status",
    "owner",
    "updated_at",
    "desc",
    "workspace_id",
    "category_id",
    "category_name",
    "revision",
    "created_at",
}

#: 成员版本历史既有 DTO（12 键）。
MEMBER_VERSION_KEYS = {
    "version",
    "status",
    "owner",
    "ts",
    "note",
    "fp_source",
    "fp_package",
    "fp_env",
    "snapshot_schema_version",
    "snapshot_id",
    "package_ref",
    "operation_id",
}

#: 共享非成员算子列表项：公开安全契约键 + engine/contract_summary + category_name。
SHARED_OPERATOR_ITEM_KEYS = {
    "op",
    "name",
    "kind",
    "engine",
    "workspace_id",
    "category_id",
    "status",
    "version",
    "rows_effect",
    "contract_summary",
    "contract_hash",
    "category_name",
}

DOMAIN_ROUTES = (
    list(model_handlers.ROUTES)
    + list(operator_handlers.ROUTES)
    + list(versions_handlers.ROUTES)
    # 版本详情/快照入口在发布域（`GET /models/{id}/versions/{version}`）。
    + list(publication_handlers.ROUTES)
)


def _mount_routes(monkeypatch) -> None:
    """把本域路由插到 `/api/v1/.*` 兜底之前（重复调用幂等）。"""
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 独立手算契约哈希（RFC 8785 JCS 在此载荷上等价于 sort_keys + 紧凑分隔符）
# --------------------------------------------------------------------------- #
def _jcs_sha256(payload: dict[str, Any]) -> str:
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _contract_hash(asset_id: str, version: str, input_spec: Any, output_spec: Any) -> str:
    return _jcs_sha256(
        {
            "schema_version": 1,
            "asset_id": asset_id,
            "version": version,
            "input_spec": input_spec,
            "output_spec": output_spec,
        }
    )


def _legacy_model_spec(fields: list[dict[str, Any]]) -> dict[str, Any]:
    """历史 `{fields}` 快照在共享投影里的形状（`dfc/services/model/shared.py:250`
    `_project`：没有树时 `structure` 恒为 `None`，字段只留 name/type/nullable）。"""
    return {
        "structure": None,
        "fields": [
            {key: item[key] for key in ("name", "type", "nullable") if key in item}
            for item in fields
        ],
    }


# --------------------------------------------------------------------------- #
# 种数据
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-shared-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _seed_space(
    dsn: str, workspace_id: str, category_id: str, *, direction: str, shared: bool = False,
    category_name: str = "共享分类",
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace"
        " (id, name, status, revision, created_by, created_at, remark, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), '共享测试', %s, 'business')"
        " ON CONFLICT (id) DO NOTHING",
        (workspace_id, f"空间 {workspace_id}", direction),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, %s, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (category_id, workspace_id, category_name, shared),
    )


async def _set_shared(dsn: str, category_id: str, shared: bool) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_asset_classification SET shared = %s WHERE id = %s",
        (shared, category_id),
    )


def _snapshot(
    asset_id: str,
    version: str,
    *,
    name: str,
    desc: str,
    workspace_id: str,
    input_fields: list[dict[str, Any]],
    output_fields: list[dict[str, Any]],
) -> dict[str, Any]:
    """published 快照的最小形状（真实发布由 gate._build_model_snapshot 冻结）。"""
    return {
        "schema_version": 1,
        "workspace_id": workspace_id,
        "asset_kind": "model",
        "asset_id": asset_id,
        "version": version,
        "source_draft_revision": 1,
        "header": {"name": name, "desc": desc},
        "nodes": [
            {
                "node_id": "snap_input",
                "node_type": "input",
                "title": "接入",
                "sub": "订单结构",
                "spec": {
                    "fields": [dict(item) for item in input_fields],
                    # 样本必须永远不出现在共享契约里。
                    "samples": [{"order_id": "A-1", "amount": 12.5}],
                },
                "input_schema": {"fields": [dict(item) for item in input_fields]},
                "output_schema": {},
            },
            {
                "node_id": "snap_mid",
                "node_type": "operator",
                "title": "换算",
                "sub": "×100",
                "spec": {"op": "$cleanse"},
                "input_schema": {},
                "output_schema": {},
            },
            {
                "node_id": "snap_sink",
                "node_type": "output",
                "title": "写出",
                "sub": "",
                "spec": {"fields": [dict(item) for item in output_fields]},
                "input_schema": {},
                "output_schema": {"fields": [dict(item) for item in output_fields]},
            },
        ],
        "edges": [],
    }


async def _insert_snapshot(
    dsn: str, *, asset_id: str, workspace_id: str, version: str, snapshot: dict[str, Any]
) -> str:
    snapshot_id = f"snap_{uuid.uuid4().hex[:12]}"
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_snapshot"
        " (snapshot_id, workspace_id, asset_kind, asset_id, kind, source_draft_revision,"
        "  version, snapshot_json, content_hash, created_by, created_at)"
        " VALUES (%s, %s, 'model', %s, 'published', 1, %s, %s::jsonb, %s,"
        "  (SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1), now())",
        (
            snapshot_id,
            workspace_id,
            asset_id,
            version,
            json.dumps(snapshot, ensure_ascii=False),
            _jcs_sha256(snapshot),
        ),
    )
    return snapshot_id


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    workspace_id: str,
    category_id: str,
    status: str,
    current_version: str | None,
    versions: list[tuple[str, str, bool, dict[str, Any] | None]],
    name: str = "共享订单清洗",
    desc: str = "把订单金额换算成元",
    owner: str = "admin",
) -> None:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model"
        " (id, name, version, draft_revision, status, owner, descr, created_at, updated_at,"
        "  workspace_id, category_id, current_version, promoted_at)"
        " VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            model_id,
            name,
            "v1",
            status,
            owner,
            desc,
            stamp,
            stamp,
            workspace_id,
            category_id,
            current_version,
            stamp if current_version else None,
        ),
    )
    for version, v_status, promoted, snapshot in versions:
        snapshot_id = None
        if snapshot is not None:
            snapshot_id = await _insert_snapshot(
                dsn,
                asset_id=model_id,
                workspace_id=workspace_id,
                version=version,
                snapshot=snapshot,
            )
        await _execute(
            dsn,
            "INSERT INTO dfc_model_version"
            " (model_id, version, status, owner, note, created_at, workspace_id, snapshot_id,"
            "  promoted_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                version,
                v_status,
                owner,
                f"{version} 发布说明",
                stamp,
                workspace_id,
                snapshot_id,
                stamp if promoted else None,
            ),
        )
    # nodes 草稿（成员详情必须还能看到画布）
    for node in support.publish_nodes("draft"):
        await _execute(
            dsn,
            "INSERT INTO dfc_model_node"
            " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                node["id"],
                node["type"],
                node.get("title", ""),
                node.get("sub", ""),
                node["x"],
                node["y"],
                node["w"],
                node["h"],
                json.dumps(node.get("spec", {}), ensure_ascii=False),
            ),
        )


async def _seed_operator(
    dsn: str,
    op: str,
    *,
    workspace_id: str,
    category_id: str,
    latest_version: int = 2,
    input_schema: dict[str, Any] | None = None,
    output_schema: dict[str, Any] | None = None,
    code: str = "print('internal')",
    owner: str = "admin",
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, category_id,"
        "  revision)"
        " SELECT %s, u.id, '共享算子', %s, now(), %s, %s, 1 FROM dfc_user u"
        "  WHERE u.account = %s",
        (op, latest_version, workspace_id, category_id, owner),
    )
    stmt = (
        "INSERT INTO dfc_operator_version"
        " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
        "  test_report, created_at, note, input_schema, output_schema, io_schema_sha256)"
        " VALUES (%s, %s, 'value', 'one_to_one', '{}', %s, %s, %s, %s,"
        "  '{\"reports\": {}}'::jsonb, now(), %s, %s::jsonb, %s::jsonb, NULL)"
    )
    # v1 是草稿：任何非成员都看不到，用来验证「指定不可见版本 404」。
    await _execute(
        dsn,
        stmt,
        (op, 1, "草稿说明", code, "deadbeef", "draft", "v1 草稿", '{"fields": []}',
         '{"fields": []}'),
    )
    await _execute(
        dsn,
        stmt,
        (
            op,
            2,
            "对外说明",
            code,
            "deadbeef",
            "published",
            "v2 发布",
            json.dumps(input_schema or {"fields": []}, ensure_ascii=False),
            json.dumps(output_schema or {"fields": []}, ensure_ascii=False),
        ),
    )


async def _join(dsn: str, account: str, workspace_id: str) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at)"
        " SELECT %s, u.id, 'active', 1, 'system', now() FROM dfc_user u"
        "  WHERE u.account = %s ON CONFLICT DO NOTHING",
        (workspace_id, account),
    )


async def _login_normal(api: support.Api, admin: str, account: str) -> str:
    created = await api.create_user(admin, account, password="Shared#2026aa")
    assert created.status in (200, 201), created.raw
    return await api.login_token(account, "Shared#2026aa")


async def _list_ids(api: support.Api, token: str) -> dict[str, dict[str, Any]]:
    resp = await api.get("/models", token=token)
    assert resp.status == 200, resp.raw
    return {item["id"]: item for item in resp.data}


# --------------------------------------------------------------------------- #
# 1. 模型：成员不变 / 非成员 10 键投影 / 关 shared 立即消失
# --------------------------------------------------------------------------- #
async def _scenario_model_shared(api: support.Api, dsn: str) -> None:
    ws = "ws_shared"
    cat = "cat_shared"
    await _seed_space(dsn, ws, cat, direction="model")
    await _seed_space(dsn, "ws_secret", "cat_secret", direction="model", category_name="私有分类")
    published_v3 = _snapshot(
        "mdl_shared",
        "v3",
        name="共享订单清洗",
        desc="对外安全契约",
        workspace_id=ws,
        input_fields=[
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "float"},
        ],
        output_fields=[{"name": "order_id", "type": "string"}],
    )
    published_v2 = _snapshot(
        "mdl_shared",
        "v2",
        name="旧版共享订单清洗",
        desc="旧版对外契约",
        workspace_id=ws,
        input_fields=[{"name": "legacy_id", "type": "int"}],
        output_fields=[{"name": "legacy_id", "type": "int"}],
    )
    await _seed_model(
        dsn,
        "mdl_shared",
        workspace_id=ws,
        category_id=cat,
        status="published",
        current_version="v3",
        name="共享订单清洗",
        desc="把订单金额换算成元",
        versions=[
            ("v1", "building", False, None),
            ("v2", "published", True, published_v2),
            ("v3", "published", True, published_v3),
        ],
    )
    # 同分类的草稿模型：非成员永远发现不了。
    await _seed_model(
        dsn,
        "mdl_draft",
        workspace_id=ws,
        category_id=cat,
        status="draft",
        current_version=None,
        name="共享分类下的草稿",
        versions=[],
    )
    # 私有分类里的已发布模型：分类不 shared，同样不可见。
    await _seed_model(
        dsn,
        "mdl_secret",
        workspace_id="ws_secret",
        category_id="cat_secret",
        status="published",
        current_version="v1",
        name="私有模型",
        versions=[("v1", "published", True, None)],
    )

    admin = await api.ready_token()
    # 成员行为不变：管理员（super）看到 15 键列表 + 画布详情 + 完整版本历史。
    member_list = await _list_ids(api, admin)
    assert member_list["mdl_shared"]["status"] == "published"
    assert set(member_list["mdl_shared"]) == MEMBER_LIST_KEYS, member_list["mdl_shared"]
    member_detail = await api.get("/models/mdl_shared", token=admin)
    assert member_detail.status == 200, member_detail.raw
    assert member_detail.data["nodes"] and member_detail.data["edges"] == []
    assert member_detail.data["owner"] == "admin"
    member_versions = await api.get("/models/mdl_shared/versions", token=admin)
    assert member_versions.status == 200, member_versions.raw
    assert set(member_versions.data[0]) == MEMBER_VERSION_KEYS

    outsider = await _login_normal(api, admin, "s_outsider")
    member = await _login_normal(api, admin, "s_member")
    await _join(dsn, "s_member", ws)

    # 1) 分类未 shared：非成员列表没有、详情/版本 404（无任何共享分类时同样适用）。
    outsider_list = await _list_ids(api, outsider)
    assert "mdl_shared" not in outsider_list and "mdl_secret" not in outsider_list
    hidden = await api.get("/models/mdl_shared", token=outsider)
    assert hidden.status == 404 and hidden.err == "model.not_found", hidden.raw
    hidden_versions = await api.get("/models/mdl_shared/versions", token=outsider)
    assert hidden_versions.status == 404 and hidden_versions.err == "model.not_found"

    # 2) 成员（空间 active 成员）在 shared=false 时照旧：15 键 + 画布。
    member_sees = await _list_ids(api, member)
    assert set(member_sees["mdl_shared"]) == MEMBER_LIST_KEYS
    member_canvas = await api.get("/models/mdl_shared", token=member)
    assert member_canvas.status == 200 and member_canvas.data["nodes"]

    # 3) 打开 shared：非成员只拿到 10 键安全契约投影。
    await _set_shared(dsn, cat, True)
    outsider_list = await _list_ids(api, outsider)
    assert "mdl_shared" in outsider_list, outsider_list
    shared = outsider_list["mdl_shared"]
    assert set(shared) == SHARED_MODEL_KEYS, f"共享投影必须恰好 10 键：{sorted(shared)}"
    assert shared["status"] == "published"
    assert shared["version"] == "v3", "必须是对外发布的确切不可变版本"
    assert shared["workspace_id"] == ws and shared["category_id"] == cat
    assert shared["desc"] == "对外安全契约", "名称/描述走冻结快照的对外头"
    for leaked in ("owner", "nodes", "edges", "draft_revision", "snapshot_id", "revision",
                   "package_ref", "publication_operation_id", "current_version"):
        assert leaked not in shared, f"共享投影不得泄露 {leaked}"

    detail = await api.get("/models/mdl_shared", token=outsider)
    assert detail.status == 200, detail.raw
    assert set(detail.data) == SHARED_MODEL_KEYS
    assert "nodes" not in detail.data and "edges" not in detail.data
    expected_input = _legacy_model_spec(
        [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "float"},
        ]
    )
    expected_output = _legacy_model_spec([{"name": "order_id", "type": "string"}])
    assert detail.data["input_spec"] == expected_input, "只保留对外字段名/类型，剥掉样本"
    assert detail.data["output_spec"] == expected_output
    expected_hash = _contract_hash("mdl_shared", "v3", expected_input, expected_output)
    assert detail.data["contract_hash"] == expected_hash, detail.data["contract_hash"]
    assert shared["contract_hash"] == expected_hash
    again = await api.get("/models/mdl_shared", token=outsider)
    assert again.data["contract_hash"] == expected_hash, "两次请求的契约哈希必须稳定"

    # 4) 草稿与私有分类不因 shared 打开而出现。
    outsider_list = await _list_ids(api, outsider)
    assert "mdl_draft" not in outsider_list, "草稿不可见"
    assert "mdl_secret" not in outsider_list, "私有分类不可见"
    draft_404 = await api.get("/models/mdl_draft", token=outsider)
    assert draft_404.status == 404 and draft_404.err == "model.not_found"

    # 5) 版本入口：非成员只列当前可引用的 published 版本，逐项同一投影。
    versions = await api.get("/models/mdl_shared/versions", token=outsider)
    assert versions.status == 200, versions.raw
    assert [item["version"] for item in versions.data] == ["v3", "v2"], versions.data
    for item in versions.data:
        assert set(item) == SHARED_MODEL_KEYS, sorted(item)
        assert item["status"] == "published"
    assert versions.data[0]["contract_hash"] == expected_hash
    assert versions.data[1]["contract_hash"] == _contract_hash(
        "mdl_shared",
        "v2",
        _legacy_model_spec(published_v2["nodes"][0]["spec"]["fields"]),
        _legacy_model_spec(published_v2["nodes"][2]["spec"]["fields"]),
    )

    # 6) 关 shared：新发现立即消失，详情/版本回到 404；既有成员不受影响。
    await _set_shared(dsn, cat, False)
    after = await _list_ids(api, outsider)
    assert "mdl_shared" not in after
    after_404 = await api.get("/models/mdl_shared", token=outsider)
    assert after_404.status == 404 and after_404.err == "model.not_found"
    after_versions = await api.get("/models/mdl_shared/versions", token=outsider)
    assert after_versions.status == 404 and after_versions.err == "model.not_found"
    still_member = await _list_ids(api, member)
    assert set(still_member["mdl_shared"]) == MEMBER_LIST_KEYS


def test_model_shared_contract_projection(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_model_shared)


# --------------------------------------------------------------------------- #
# 2. 算子：非成员只拿公开安全契约，implementation/code 不外泄
# --------------------------------------------------------------------------- #
async def _scenario_operator_shared(api: support.Api, dsn: str) -> None:
    ws = "ws_op_shared"
    cat = "cat_op_shared"
    await _seed_space(dsn, ws, cat, direction="operator", category_name="共享算子分类")
    op = "u.admin.op_shared"
    input_schema = {"fields": [{"name": "in", "type": "any", "nullable": True}]}
    output_schema = {"fields": [{"name": "out", "type": "any"}]}
    await _seed_operator(
        dsn,
        op,
        workspace_id=ws,
        category_id=cat,
        input_schema=input_schema,
        output_schema=output_schema,
        code="def run(row):\n    return {'secret': 'internal-only'}\n",
    )

    admin = await api.ready_token()
    outsider = await _login_normal(api, admin, "o_outsider")
    member = await _login_normal(api, admin, "o_member")
    await _join(dsn, "o_member", ws)

    def _find(items: list[dict[str, Any]]) -> dict[str, Any] | None:
        return next((item for item in items if item.get("op") == op), None)

    # 未 shared：非成员 404 / 列表没有；成员照旧（详情含 code 之外的既有字段）。
    hidden = await api.get(f"/operators/{op}", token=outsider)
    assert hidden.status == 404 and hidden.err == "operator.not_found", hidden.raw
    hidden_list = await api.get("/operators?kind=user&size=200", token=outsider)
    assert hidden_list.status == 200 and _find(hidden_list.data["items"]) is None, hidden_list.raw
    member_detail = await api.get(f"/operators/{op}", token=member)
    assert member_detail.status == 200, member_detail.raw
    assert member_detail.data["op"] == op and member_detail.data["versions"]
    assert "code" not in member_detail.data, "普通成员不因成员身份拿到源码"

    await _set_shared(dsn, cat, True)

    detail = await api.get(f"/operators/{op}", token=outsider)
    assert detail.status == 200, detail.raw
    data = detail.data
    expected_input = {"fields": [{"name": "in", "type": "any", "nullable": True}]}
    expected_output = {"fields": [{"name": "out", "type": "any"}]}
    expected_hash = _contract_hash(op, "v2", expected_input, expected_output)
    assert data["version"] == "v2" and data["status"] == "published"
    assert data["input_spec"] == expected_input and data["output_spec"] == expected_output
    assert data["contract_hash"] == expected_hash
    for leaked in ("code", "code_sha256", "implementation", "versions", "owner",
                   "revision", "test_report", "published_test_id", "note"):
        assert leaked not in data, f"共享算子契约不得泄露 {leaked}"
    # 两次请求稳定
    assert (await api.get(f"/operators/{op}", token=outsider)).data["contract_hash"] == (
        expected_hash
    )
    # 指定不可见版本（草稿 v1）→ 与不存在同响应，不能用版本号猜存在性。
    draft_version = await api.get(f"/operators/{op}?version=1", token=outsider)
    assert draft_version.status == 404 and draft_version.err == "operator.not_found"

    listed = await api.get("/operators?kind=user&size=200", token=outsider)
    assert listed.status == 200, listed.raw
    item = _find(listed.data["items"])
    assert item is not None, "共享分类下的已发布算子必须出现在非成员列表"
    assert set(item) == SHARED_OPERATOR_ITEM_KEYS, f"共享列表项字段：{sorted(item)}"
    assert item["contract_hash"] == expected_hash

    # SUPER 仍是完整的维护视图（成员/super 行为不变），能读到 code。
    super_detail = await api.get(f"/operators/{op}", token=admin)
    assert super_detail.status == 200 and "code" in super_detail.data

    await _set_shared(dsn, cat, False)
    after = await api.get(f"/operators/{op}", token=outsider)
    assert after.status == 404 and after.err == "operator.not_found"
    after_list = await api.get("/operators?kind=user&size=200", token=outsider)
    assert _find(after_list.data["items"]) is None
    assert (await api.get(f"/operators/{op}", token=member)).status == 200


def test_operator_shared_contract_projection(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_shared)


# --------------------------------------------------------------------------- #
# 3. 列表排序裁决（2026-12-03）：成员优先 / 同时间 id 升序 / 共享组仅 id 升序 /
#    跨组按资产去重后计数与返回条数一致（两个列表端点均为裸数组，无分页参数）。
# --------------------------------------------------------------------------- #
async def _set_updated_at(dsn: str, model_id: str, value: str) -> None:
    await _execute(
        dsn,
        "UPDATE dfc_model SET updated_at = %s::timestamptz WHERE id = %s",
        (value, model_id),
    )


async def _scenario_model_list_ordering(api: support.Api, dsn: str) -> None:
    ws_member, cat_member = "ws_ord_member", "cat_ord_member"
    ws_shared, cat_shared = "ws_ord_shared", "cat_ord_shared"
    await _seed_space(dsn, ws_member, cat_member, direction="model")
    await _seed_space(dsn, ws_shared, cat_shared, direction="model", shared=True)
    # 成员空间分类也置 shared：这些行仍按成员完整 DTO 返回，且不得再以共享项重复出现。
    await _set_shared(dsn, cat_member, True)

    drafts = [
        ("mdl_ord_late", "2026-12-03 10:00:00+08"),
        ("mdl_ord_tie_b", "2026-12-02 10:00:00+08"),
        ("mdl_ord_tie_a", "2026-12-02 10:00:00+08"),
        ("mdl_ord_early", "2026-12-01 10:00:00+08"),
    ]
    for model_id, stamp in drafts:
        await _seed_model(
            dsn,
            model_id,
            workspace_id=ws_member,
            category_id=cat_member,
            status="draft",
            current_version=None,
            versions=[],
            name=f"成员模型 {model_id}",
            owner="admin",
        )
        await _set_updated_at(dsn, model_id, stamp)

    # 共享空间的 updated_at 故意比所有成员行都新：若按时间混排会排到最前。
    shared_models = [
        ("mdl_ord_shared_b", "2026-12-09 10:00:00+08"),
        ("mdl_ord_shared_a", "2026-12-08 10:00:00+08"),
    ]
    for model_id, stamp in shared_models:
        snap = _snapshot(
            model_id,
            "v1",
            name=f"共享模型 {model_id}",
            desc="对外安全契约",
            workspace_id=ws_shared,
            input_fields=[{"name": "order_id", "type": "string"}],
            output_fields=[{"name": "order_id", "type": "string"}],
        )
        await _seed_model(
            dsn,
            model_id,
            workspace_id=ws_shared,
            category_id=cat_shared,
            status="published",
            current_version="v1",
            versions=[("v1", "published", True, snap)],
            name=f"共享模型 {model_id}",
            desc="对外安全契约",
            owner="admin",
        )
        await _set_updated_at(dsn, model_id, stamp)

    admin = await api.ready_token()
    token = await _login_normal(api, admin, "a1_ord_member")
    await _join(dsn, "a1_ord_member", ws_member)
    resp = await api.get("/models", token=token)
    assert resp.status == 200, resp.raw
    body = resp.data
    assert isinstance(body, list), "GET /models 是裸数组，没有 page/size/total 字段"
    ids = [item["id"] for item in body]
    assert ids == [
        "mdl_ord_late",
        "mdl_ord_tie_a",
        "mdl_ord_tie_b",
        "mdl_ord_early",
        "mdl_ord_shared_a",
        "mdl_ord_shared_b",
    ], ids
    # 跨组去重：成员分类 shared 后资产仍只出现一次，返回条数 == 唯一资产数。
    assert len(ids) == len(set(ids)) == 6
    member_items = body[:4]
    shared_items = body[4:]
    for item in member_items:
        assert set(item) == MEMBER_LIST_KEYS
    for item in shared_items:
        assert set(item) == SHARED_MODEL_KEYS
        assert "nodes" not in item and "edges" not in item


async def _scenario_operator_list_ordering(api: support.Api, dsn: str) -> None:
    ws_member, cat_member = "ws_ord_op_member", "cat_ord_op_member"
    ws_shared, cat_shared = "ws_ord_op_shared", "cat_ord_op_shared"
    await _seed_space(dsn, ws_member, cat_member, direction="operator")
    await _seed_space(dsn, ws_shared, cat_shared, direction="operator", shared=True)
    await _seed_operator(
        dsn,
        "zzz_ord_member",
        workspace_id=ws_member,
        category_id=cat_member,
    )
    # 共享算子按 op 排在成员算子之前；成员优先规则要求它仍出现在所有成员项之后。
    await _seed_operator(
        dsn,
        "aaa_ord_shared",
        workspace_id=ws_shared,
        category_id=cat_shared,
        input_schema={"fields": [{"name": "in", "type": "any"}]},
        output_schema={"fields": [{"name": "out", "type": "any"}]},
    )

    admin = await api.ready_token()
    token = await _login_normal(api, admin, "a1_ord_op_member")
    await _join(dsn, "a1_ord_op_member", ws_member)
    resp = await api.get("/operators?size=200", token=token)
    assert resp.status == 200, resp.raw
    body = resp.data["items"]
    assert isinstance(body, list)
    ops = [item["op"] for item in body]
    assert len(ops) == len(set(ops)), "同一算子不得因成员身份与共享分类重复出现"
    assert "aaa_ord_shared" in ops and "zzz_ord_member" in ops
    # 共享项在成员组（含内置）之后，且是最后一个（共享组只按 op 升序）。
    assert ops[-1] == "aaa_ord_shared", ops[-3:]
    assert ops.index("zzz_ord_member") < ops.index("aaa_ord_shared")
    shared_item = body[ops.index("aaa_ord_shared")]
    assert set(shared_item) == SHARED_OPERATOR_ITEM_KEYS
    assert "owner" not in shared_item and "ts" not in shared_item


def test_model_list_member_priority_ordering(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_model_list_ordering)


def test_operator_list_member_priority_ordering(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_list_ordering)


# --------------------------------------------------------------------------- #
# 5. 版本详情/快照入口：非成员与列表/详情同一投影，且不靠 403 泄露存在性
# --------------------------------------------------------------------------- #
MEMBER_VERSION_DETAIL_KEYS = frozenset(
    {
        "version",
        "status",
        "owner",
        "note",
        "created_at",
        "snapshot_schema_version",
        "snapshot_id",
        "package_ref",
        "resource_version_refs",
        "checks",
        "fp_source",
        "fp_package",
        "fp_env",
        "build_id",
        "operation_id",
        "snapshot",
    }
)


async def _scalar(dsn: str, sql: str, params: tuple = ()) -> Any:
    db = Database(dsn, name="dfc-test-shared-scalar", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_value(sql, params)
    finally:
        await db.close()


async def _audits(dsn: str, action: str, target: str) -> int:
    return int(
        await _scalar(
            dsn, "SELECT count(*) FROM dfc_audit WHERE action = %s AND target = %s", (action, target)
        )
        or 0
    )


async def _scenario_model_version_detail(api: support.Api, dsn: str) -> None:
    ws, cat = "ws_v_detail", "cat_v_detail"
    await _seed_space(dsn, ws, cat, direction="model", shared=True, category_name="共享版本分类")
    await _seed_space(dsn, "ws_v_secret", "cat_v_secret", direction="model", category_name="私有版本分类")
    snap_v3 = _snapshot(
        "mdl_v",
        "v3",
        name="共享版本对外",
        desc="共享版本对外契约",
        workspace_id=ws,
        input_fields=[{"name": "order_id", "type": "string"}],
        output_fields=[{"name": "amount", "type": "float"}],
    )
    # 冻结依赖：成员看得到 resource_version_refs，非成员连字段名都拿不到。
    snap_v3["dependencies"] = [{"kind": "operator", "id": "u.admin.op_dep", "version": 1}]
    snap_v2 = _snapshot(
        "mdl_v",
        "v2",
        name="共享版本旧契约",
        desc="共享版本旧契约",
        workspace_id=ws,
        input_fields=[{"name": "legacy_id", "type": "int"}],
        output_fields=[{"name": "legacy_id", "type": "int"}],
    )
    await _seed_model(
        dsn,
        "mdl_v",
        workspace_id=ws,
        category_id=cat,
        status="published",
        current_version="v3",
        name="共享版本对外",
        desc="把订单金额换算成元",
        versions=[
            ("v1", "building", False, None),
            ("v2", "published", True, snap_v2),
            ("v3", "published", True, snap_v3),
        ],
    )
    await _seed_model(
        dsn,
        "mdl_v_secret",
        workspace_id="ws_v_secret",
        category_id="cat_v_secret",
        status="published",
        current_version="v1",
        name="私有版本模型",
        versions=[
            (
                "v1",
                "published",
                True,
                _snapshot(
                    "mdl_v_secret",
                    "v1",
                    name="私有版本模型",
                    desc="私有",
                    workspace_id="ws_v_secret",
                    input_fields=[{"name": "x", "type": "int"}],
                    output_fields=[{"name": "y", "type": "int"}],
                ),
            )
        ],
    )
    await _seed_operator(dsn, "u.admin.op_dep", workspace_id="ws_v_secret", category_id="cat_v_secret")

    admin = await api.ready_token()
    outsider = await _login_normal(api, admin, "v_outsider")
    member = await _login_normal(api, admin, "v_member")
    await _join(dsn, "v_member", ws)

    expected_v3 = _contract_hash(
        "mdl_v",
        "v3",
        _legacy_model_spec(snap_v3["nodes"][0]["spec"]["fields"]),
        _legacy_model_spec(snap_v3["nodes"][2]["spec"]["fields"]),
    )

    # 1) 成员：完整版本详情 16 键，冻结依赖可见。
    member_detail = await api.get("/models/mdl_v/versions/v3", token=member)
    assert member_detail.status == 200, member_detail.raw
    assert set(member_detail.data) == MEMBER_VERSION_DETAIL_KEYS, sorted(member_detail.data)
    assert member_detail.data["snapshot"], "成员应拿到冻结快照"
    assert member_detail.data["resource_version_refs"] == [
        {"kind": "operator", "id": "u.admin.op_dep", "version": 1}
    ]
    # 成员的未发布版本照旧可见（与「非成员只看已发布」不同）。
    member_building = await api.get("/models/mdl_v/versions/v1", token=member)
    assert member_building.status == 200 and member_building.data["snapshot"] is None

    # 2) 非成员：同一共享投影（10 键），与列表项逐字段一致。
    shared_detail = await api.get("/models/mdl_v/versions/v3", token=outsider)
    assert shared_detail.status == 200, shared_detail.raw
    assert set(shared_detail.data) == SHARED_MODEL_KEYS, sorted(shared_detail.data)
    assert shared_detail.data["contract_hash"] == expected_v3
    assert shared_detail.data["version"] == "v3" and shared_detail.data["status"] == "published"
    for leaked in (
        "snapshot",
        "owner",
        "snapshot_id",
        "package_ref",
        "operation_id",
        "checks",
        "resource_version_refs",
        "fp_source",
        "fp_package",
        "fp_env",
        "build_id",
        "created_at",
        "note",
    ):
        assert leaked not in shared_detail.data, f"版本详情共享投影不得泄露 {leaked}"
    listed = (await _list_ids(api, outsider))["mdl_v"]
    assert listed == shared_detail.data, "列表与版本详情必须是同一投影"

    # 3) 未发布版本、猜测版本号、私有分类、不存在的模型：一律 404（不能是 403）。
    for path, label in (
        ("/models/mdl_v/versions/v1", "未发布版本"),
        ("/models/mdl_v/versions/v9", "猜测版本号"),
        ("/models/mdl_v_secret/versions/v1", "私有分类"),
        ("/models/mdl_ghost/versions/v3", "不存在的模型"),
    ):
        hidden = await api.get(path, token=outsider)
        assert hidden.status == 404, f"{label} 必须 404：{hidden.raw}"
        assert hidden.err == "model.not_found", f"{label} 的错误码不得泄露差异：{hidden.raw}"

    # 4) 封装受控依赖：非成员拿不到依赖浏览权，也读不到被依赖的算子与源空间分类。
    dep = await api.get("/operators/u.admin.op_dep", token=outsider)
    assert dep.status == 404 and dep.err == "operator.not_found", dep.raw
    categories = await api.get("/workspaces/ws_v_secret/categories", token=outsider)
    assert categories.status in (403, 404), categories.raw

    # 5) 关 shared：版本详情与列表一起回到 404，成员不受影响。
    await _set_shared(dsn, cat, False)
    closed = await api.get("/models/mdl_v/versions/v3", token=outsider)
    assert closed.status == 404 and closed.err == "model.not_found", closed.raw
    await _set_shared(dsn, cat, True)
    still_member = await api.get("/models/mdl_v/versions/v3", token=member)
    assert set(still_member.data) == MEMBER_VERSION_DETAIL_KEYS


def test_model_version_detail_shared_projection(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_model_version_detail)


# --------------------------------------------------------------------------- #
# 6. contract_hash：发布落列、读侧优先取列、历史行只回填一次并审计
# --------------------------------------------------------------------------- #
async def _scenario_contract_hash_persisted(api: support.Api, dsn: str) -> None:
    ws, cat = "ws_hash", "cat_hash"
    await _seed_space(dsn, ws, cat, direction="model", shared=True, category_name="摘要分类")
    snap = _snapshot(
        "mdl_h",
        "v3",
        name="摘要模型",
        desc="摘要模型契约",
        workspace_id=ws,
        input_fields=[{"name": "order_id", "type": "string"}],
        output_fields=[{"name": "amount", "type": "float"}],
    )
    await _seed_model(
        dsn,
        "mdl_h",
        workspace_id=ws,
        category_id=cat,
        status="published",
        current_version="v3",
        name="摘要模型",
        versions=[("v3", "published", True, snap)],
    )
    expected = _contract_hash(
        "mdl_h",
        "v3",
        _legacy_model_spec(snap["nodes"][0]["spec"]["fields"]),
        _legacy_model_spec(snap["nodes"][2]["spec"]["fields"]),
    )
    column_sql = "SELECT contract_hash FROM dfc_model_version WHERE model_id = %s AND version = %s"
    # 历史行（永续发布之前的版本行）没有摘要列值。
    assert await _scalar(dsn, column_sql, ("mdl_h", "v3")) is None

    admin = await api.ready_token()
    outsider = await _login_normal(api, admin, "h_outsider")
    first = await api.get("/models/mdl_h", token=outsider)
    assert first.status == 200, first.raw
    assert first.data["contract_hash"] == expected
    # 首次读取按同一算法回填一次并落库、留审计。
    assert await _scalar(dsn, column_sql, ("mdl_h", "v3")) == expected
    assert await _audits(dsn, "回填模型版本合同摘要", "mdl_h@v3") == 1

    second = await api.get("/models/mdl_h", token=outsider)
    assert second.data["contract_hash"] == expected
    assert await _audits(dsn, "回填模型版本合同摘要", "mdl_h@v3") == 1, "回填只能发生一次"

    # 读侧优先取列：列值不被读路径重算覆盖（只允许一套算法，不允许读时另算一套）。
    replacement = "a" * 64
    await _execute(
        dsn,
        "UPDATE dfc_model_version SET contract_hash = %s WHERE model_id = %s AND version = %s",
        (replacement, "mdl_h", "v3"),
    )
    third = await api.get("/models/mdl_h", token=outsider)
    assert third.data["contract_hash"] == replacement, "读取必须优先使用持久化列值"
    assert await _audits(dsn, "回填模型版本合同摘要", "mdl_h@v3") == 1


def test_contract_hash_persisted_and_backfilled_once(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_contract_hash_persisted)


# --------------------------------------------------------------------------- #
# 7. 算子封装：摘要同样落列/回填，且源码、样本与执行凭据一律不外泄
# --------------------------------------------------------------------------- #
async def _scenario_operator_encapsulation(api: support.Api, dsn: str) -> None:
    ws, cat = "ws_op_enc", "cat_op_enc"
    await _seed_space(dsn, ws, cat, direction="operator", shared=True, category_name="封装算子分类")
    input_schema = {"fields": [{"name": "order_id", "type": "string"}]}
    output_schema = {"fields": [{"name": "amount", "type": "float"}]}
    await _seed_operator(
        dsn,
        "u.admin.op_enc",
        workspace_id=ws,
        category_id=cat,
        input_schema=input_schema,
        output_schema=output_schema,
        code="def run(x):  # internal-implementation\n    return x",
    )
    # 算子版本对外写作 `v2`（与成员侧 DTO 同口径），摘要也按这个版本字符串算。
    expected = _contract_hash("u.admin.op_enc", "v2", input_schema, output_schema)
    column_sql = "SELECT contract_hash FROM dfc_operator_version WHERE op = %s AND version = %s"
    assert await _scalar(dsn, column_sql, ("u.admin.op_enc", 2)) is None

    admin = await api.ready_token()
    outsider = await _login_normal(api, admin, "e_outsider")
    detail = await api.get("/operators/u.admin.op_enc", token=outsider)
    assert detail.status == 200, detail.raw
    body = detail.data
    assert body["contract_hash"] == expected
    assert body["version"] == "v2" and body["status"] == "published"
    for leaked in ("code", "code_sha256", "test_report", "owner", "revision", "ts", "created_at"):
        assert leaked not in body, f"共享算子投影不得泄露 {leaked}"
    assert "internal-implementation" not in json.dumps(body, ensure_ascii=False), "实现不得外泄"
    for field in body["input_spec"]["fields"] + body["output_spec"]["fields"]:
        assert set(field) <= {"name", "type", "nullable"}, f"只公开字段形状：{field}"
    for credential in ("token", "credential", "secret", "super", "permissions", "package_ref"):
        assert credential not in body, f"共享投影不得携带执行凭据 {credential}"

    # 回填一次并审计；再次读取不重复。
    assert await _scalar(dsn, column_sql, ("u.admin.op_enc", 2)) == expected
    assert await _audits(dsn, "回填算子版本合同摘要", "u.admin.op_enc@2") == 1
    await api.get("/operators/u.admin.op_enc", token=outsider)
    assert await _audits(dsn, "回填算子版本合同摘要", "u.admin.op_enc@2") == 1

    # 指定不可见版本（v1 草稿）仍 404，不能借共享分类看到内部版本。
    draft = await api.get("/operators/u.admin.op_enc?version=1", token=outsider)
    assert draft.status == 404 and draft.err == "operator.not_found", draft.raw


def test_operator_encapsulation_and_contract_hash(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_operator_encapsulation)
