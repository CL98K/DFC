"""A6 流程编排域集成测试：真实 HTTP + 真实 PG。

`dfc/web/routes.py` 属于 Lead 的写域，本测试把流程域各模块的 `ROUTES`
临时合并进 `dfc.app.ROUTES`，然后用 `support.running_api` 起真实服务端。

覆盖：列表/详情（键集、归属 404、auditor 全读）、乐观锁保存（400/409/副作用）、
发布前校验（7 项固定名字与顺序）、release 只受理候选（6 键 DTO、幂等重放、不切线上指针）、
门禁链（grayscale → approve → promote）后的 run（201 执行对象本体）、
`/publish` 旧路由不注册（契约 :1142，POST 得 404 失败体）、releases/layout、offline 状态机、
schedule revision + ETag。
"""

from __future__ import annotations

import json
import re
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.exec import no_data as no_data_service
from dfc.services.flow import flow as flow_service
from dfc.services.publication import gate as gate_service
from dfc.store.pg import Database
from dfc.web.handlers import flow as flow_handlers
from dfc.web.handlers.ext import flow_offline as offline_handlers
from dfc.web.handlers.ext import flow_releases as releases_handlers
from dfc.web.handlers.ext import flow_schedule as schedule_handlers
from dfc.web.handlers.ext import publication as publication_handlers

DOMAIN_ROUTES = (
    list(flow_handlers.ROUTES)
    + list(releases_handlers.ROUTES)
    + list(releases_handlers.ROUTES)
    + list(offline_handlers.ROUTES)
    + list(schedule_handlers.ROUTES)
    # 门禁用例（grayscale/approve/promote）属于 publication 处理类
    + list(publication_handlers.ROUTES)
)

#: 列表项 = 契约 §9.4（`docs/design/接口契约.md:917`）的 9 键 + 归属 4 键
#: （`workspace_id`/`category_id`/`category_name`/`revision`，其中 `revision` 取
#: `draft_revision`，即 `POST /assets/move` 的 `expected_revision`）。
LIST_KEYS = {
    "id",
    "name",
    "status",
    "release",
    "promoted_at",
    "publication_operation_id",
    "cron",
    "owner",
    "updated_at",
    "workspace_id",
    "category_id",
    "category_name",
    "revision",
}
DETAIL_KEYS = {
    "id",
    "name",
    "status",
    "release",
    "promoted_at",
    "publication_operation_id",
    "draft_revision",
    "cron",
    "owner",
    "retention_age_min",
    "retention_bytes_gb",
    "max_chain",
    "created_at",
    "updated_at",
}
STEP_KEYS = {
    "id",
    "name",
    "kind",
    "model_ref",
    "topic_out",
    "inputs",
    "read",
    "write",
    "x",
    "y",
    "w",
    "h",
    "descr",
}
EDGE_KEYS = {"from", "to", "role"}
#: release 受理候选的响应：契约 §9.4（`docs/design/接口契约.md:990`）的 6 键 DTO
#: + `message`。HTTP 200 只表示候选已持久冻结，**不改线上指针**（`promoted_at` 恒 null）。
RELEASE_KEYS = {
    "release",
    "build_status",
    "promoted_at",
    "publication_operation_id",
    "operation_url",
    "snapshot_schema_version",
    "message",
}
CANDIDATE_MESSAGE = "候选快照已冻结，待灰度及人工门禁，原线上指针保持不变"
RELEASE_ITEM_KEYS = {"release", "status", "owner", "ts", "steps"}
SCHEDULE_KEYS = {
    "enabled",
    "cron",
    "timezone",
    "next_run",
    "last_run",
    "paused_reason",
    "revision",
    "effective_at",
    "timezone_version",
    "misfire_policy",
    "overlap_policy",
}
LAYOUT_KEYS = {"release", "runnable", "nodes", "stages", "edges", "table_barriers"}
CHECK_NAMES = [
    "入口唯一",
    "出口唯一",
    "最长链 ≤ max_chain",
    "入边条数",
    "io_contract 与模型包对账",
    "分片数与分片键互斥",
    "源区间互不重叠",
]
TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

MODEL_ID = "mdl_order_wide"
MODEL_VERSION = "v3"
MODEL_REF = f"{MODEL_ID}@{MODEL_VERSION}"


# ---------------------------------------------------------------------------
# 路由挂载与执行骨架
# ---------------------------------------------------------------------------


def _mount_routes(monkeypatch) -> None:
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


def _key() -> str:
    return str(uuid.uuid4())


def _header(response: support.Response, name: str) -> str | None:
    for key, value in response.headers.items():
        if key.lower() == name.lower():
            return value
    return None


# ---------------------------------------------------------------------------
# 造数（全部 async：都在已运行的事件循环里被 await）
# ---------------------------------------------------------------------------


def _steps_s1_to_s3(model_ref: str = MODEL_REF) -> list[dict[str, Any]]:
    return [
        {
            "id": "s1",
            "name": "抽取-订单",
            "kind": "extract",
            "read": {
                "ds_id": "ds_src",
                "table": "orders",
                "sql": "SELECT order_no, amt FROM orders",
                "cursor": "task_state",
            },
            "x": 60,
            "y": 60,
            "w": 200,
            "h": 100,
            "descr": "订单主表",
        },
        {
            "id": "s2",
            "name": "抽取-明细",
            "kind": "extract",
            "read": {
                "ds_id": "ds_src",
                "table": "order_items",
                "sql": "SELECT order_no, sku FROM order_items",
            },
            "x": 60,
            "y": 220,
            "w": 200,
            "h": 100,
        },
        {
            "id": "s3",
            "name": "融合-订单宽表",
            "kind": "transform",
            "model_ref": model_ref,
            "x": 340,
            "y": 140,
            "w": 220,
            "h": 120,
            "descr": "宽表模型",
        },
        {
            "id": "s4",
            "name": "写入-宽表",
            "kind": "load",
            "write": {
                "ds_id": "ds_sink",
                "table": "order_wide",
                "mode": "upsert",
                "mapping": {"order_no": "id", "amt": "amt"},
                "match_keys": ["id"],
                "update_columns": ["amt"],
            },
            "x": 620,
            "y": 140,
            "w": 200,
            "h": 100,
        },
    ]


def _edges_standard() -> list[dict[str, str]]:
    return [
        {"from": "s1", "to": "s3", "role": "stream"},
        {"from": "s2", "to": "s3", "role": "table"},
        {"from": "s3", "to": "s4", "role": "stream"},
    ]


async def _write(dsn: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    db = Database(dsn, name="dfc-test-flow-seed", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            for sql, params in statements:
                await conn.execute(sql, params)
    finally:
        await db.close()


async def _seed_base(dsn: str) -> None:
    """数据源 / 列 / 模型 / package：validate 第 5 项需要它。"""
    stamp = timeutil.utcnow()
    manifest = {
        "io_contract": {
            # entry 会被应用到每一个 extract 步骤，因此只能写两边都有的列
            "entry": ["order_no"],
            "exit": ["order_no", "amt"],
        }
    }
    datasource_sql = (
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user, "
        "status, created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')"
    )
    column_sql = (
        "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal, col_name, data_type) "
        "VALUES (%s, %s, %s, %s, %s, %s)"
    )
    statements: list[tuple[str, tuple[Any, ...]]] = [
        (
            datasource_sql,
            ("ds_src", "订单源库", "mysql", "MySQL", "10.0.0.1", "shop", "reader", "connected", stamp, stamp),
        ),
        (
            datasource_sql,
            ("ds_sink", "宽表库", "postgres", "PostgreSQL", "10.0.0.2", "dw", "writer", "connected", stamp, stamp),
        ),
        (column_sql, ("ds_src", "", "orders", 1, "order_no", "varchar")),
        (column_sql, ("ds_src", "", "orders", 2, "amt", "numeric")),
        (column_sql, ("ds_src", "", "order_items", 1, "order_no", "varchar")),
        (column_sql, ("ds_src", "", "order_items", 2, "sku", "varchar")),
        (column_sql, ("ds_sink", "", "order_wide", 1, "id", "varchar")),
        (column_sql, ("ds_sink", "", "order_wide", 2, "amt", "numeric")),
        (
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr, "
            "created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            (MODEL_ID, "订单宽表", MODEL_VERSION, 3, "published", "zhangwei", "宽表", stamp, stamp),
        ),
        (
            "INSERT INTO dfc_package (model_id, version, status, package_ref, manifest_json, "
            "fp_source, fp_package, fp_env, built_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                MODEL_ID,
                MODEL_VERSION,
                "released",
                f"{MODEL_ID}/{MODEL_VERSION}",
                json.dumps(manifest, ensure_ascii=False),
                "fp-src",
                "fp-pkg",
                "fp-env",
                stamp,
            ),
        ),
    ]
    await _write(dsn, statements)


async def _seed_node(dsn: str, node_id: str = "node-01") -> None:
    await _write(
        dsn,
        [
            (
                # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
                "INSERT INTO dfc_node (id, name, ip, status, cpu_logical_cores, mem_total_mb, cpu_pct, "
                "mem_mb, quota, running, registered_at, sampled_at, install_dir, "
                "os_username_cipher, os_password_cipher) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, '/opt/dfc/nats', "
                "'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
                (
                    node_id,
                    f"节点-{node_id}",
                    "10.9.0.1",
                    "online",
                    8,
                    16384,
                    5,
                    2048,
                    4,
                    0,
                    timeutil.utcnow(),
                    timeutil.utcnow(),
                ),
            )
        ],
    )


async def _seed_flow(
    dsn: str,
    flow_id: str,
    *,
    owner: str = "admin",
    steps: list[dict[str, Any]] | None = None,
    edges: list[dict[str, str]] | None = None,
    workspace_id: str = support.TEST_WORKSPACE_ID,
    category_id: str = support.TEST_CATEGORY_ID,
) -> None:
    payload = {
        "id": flow_id,
        "name": "订单宽表日跑",
        "workspace_id": workspace_id,
        "category_id": category_id,
        "cron": "0 2 * * *",
        "max_chain": 5,
        "steps": steps if steps is not None else _steps_s1_to_s3(),
        "edges": edges if edges is not None else _edges_standard(),
    }
    user = {"id": "seed-user", "account": owner, "name": owner, "role": "super"}
    db = Database(dsn, name="dfc-test-flow-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await flow_service.create_flow(db, user, payload)
    finally:
        await db.close()


async def _fetch_all(
    dsn: str, sql: str, params: tuple[Any, ...] = ()
) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-flow-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _admin(api: support.Api) -> str:
    return await api.ready_token()


def _if_match(revision: int) -> dict[str, str]:
    """publication 门禁的强 ETag：`state_revision` 走 `If-Match`（契约 §9.11）。"""
    return {"If-Match": f'"publication-{revision}"'}


async def _flow_revision(dsn: str, flow_id: str) -> int:
    row = await _fetch_one(dsn, "SELECT draft_revision FROM dfc_flow WHERE id = %s", (flow_id,))
    assert row is not None, f"流程 {flow_id} 不存在"
    return int(row["draft_revision"])


async def _make_reviewer(
    api: support.Api, token: str, account: str, password: str, *, role_key: str
) -> str:
    """造一个能做发布确认的第二人（申请人与确认人必须不同，契约 §9.11）。

    `super` / `auditor` 是单槽角色，不能再建第二个；这里从 `normal` 复制出自定义
    角色，再显式给全 16 个模块布尔（`model` / `flow` 打开，其余沿用 normal 的出厂位），
    最后建账号并登录。
    """
    # 契约 §9.9.1：角色创建/授权都属安全变更，必须带全局 permission_revision 做 CAS；
    # 每次成功都会推进版本，所以第二次写入前要重新读取。
    created = await api.post(
        "/roles",
        token=token,
        body={
            "key": role_key,
            "name": f"发布确认人-{role_key}",
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(token),
        },
    )
    assert created.status == 201, created.raw
    saved = await api.put(
        f"/permissions/{role_key}",
        token=token,
        body={
            "expected_permission_revision": await api.permission_revision(token),
            # 契约 §9.7：请求体只认整份 16 项 modules（旧 entries 三态格子直接 400）。
            "modules": {
                module_id: module_id not in ("identity", "service_log") for module_id in perm.MODULE_IDS
            },
        },
    )
    assert saved.status == 200, saved.raw
    # 旧动作映射：model.read / draft.write / publish → `model`；flow.* → `flow`。
    assert saved.data["modules"]["model"] is True, saved.raw
    assert saved.data["modules"]["flow"] is True, saved.raw
    made = await api.create_user(token, account, role=role_key, password=password)
    assert made.status == 201, made.raw
    return await api.login_token(account, password)


async def _promote_flow(
    api: support.Api,
    token: str,
    flow_id: str,
    release: str,
    *,
    reviewer: str,
) -> str:
    """走完门禁链 grayscale → approve → promote，返回 `operation_id`。

    `state_revision` 轨迹（契约 §9.11）：候选 operation 从 1 起，灰度推进到 4、
    人工确认到 5、promote 到 6。只有 promote CAS 成功才切线上指针。
    """
    grey = await api.post(
        f"/flows/{flow_id}/releases/{release}/grayscale",
        token=token,
        body={"block_limit": 1},
        headers={"Idempotency-Key": _key(), **_if_match(1)},
    )
    assert grey.status == 202, grey.raw
    assert grey.data["state_revision"] == 4, grey.data
    operation_id = str(grey.data["operation_id"])

    approved = await api.post(
        f"/flows/{flow_id}/releases/{release}/approve",
        token=reviewer,
        body={"decision": "approve"},
        headers={"Idempotency-Key": _key(), **_if_match(4)},
    )
    assert approved.status == 200, approved.raw
    assert approved.data["state_revision"] == 5, approved.data

    promoted = await api.post(
        f"/flows/{flow_id}/releases/{release}/promote",
        token=token,
        body={},
        headers={"Idempotency-Key": _key(), **_if_match(5)},
    )
    assert promoted.status == 200, promoted.raw
    assert promoted.data["publication_operation_id"] == operation_id, promoted.data
    assert promoted.data["release"] == release and promoted.data["status"] == "running"
    assert promoted.data["promoted_at"], promoted.data
    return operation_id


# ---------------------------------------------------------------------------
# 1. 列表 / 详情 / 数据级归属
# ---------------------------------------------------------------------------


async def _list_detail_ownership(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="f_zhang")
    await _seed_flow(dsn, "flow_b", owner="f_li")

    anonymous = await api.get("/flows")
    assert anonymous.status == 401, anonymous.raw

    admin = await _admin(api)
    await api.create_user(admin, "f_zhang", role="normal", password="Zhang#2026a")
    await api.create_user(admin, "f_li", role="normal", password="Li#2026aa")
    await api.create_user(admin, "f_auditor", role="auditor", password="Audit#2026a")
    zhang = await api.login_token("f_zhang", "Zhang#2026a")
    li = await api.login_token("f_li", "Li#2026aa")
    auditor = await api.login_token("f_auditor", "Audit#2026a")

    listed = await api.get("/flows", token=zhang)
    assert listed.status == 200 and listed.code == 0, listed.raw
    items = listed.data
    assert [item["id"] for item in items] == ["flow_a"], items
    for item in items:
        assert set(item) == LIST_KEYS, f"列表项只能是契约 7 键 + 目录 3 键：{sorted(item)}"
        assert item["owner"] == "f_zhang"

    hidden = await api.get("/flows/flow_a", token=li)
    assert hidden.status == 404 and hidden.err == "flow.not_found", hidden.raw
    hidden_put = await api.put(
        "/flows/flow_a", token=li, body={"expected_draft_revision": 1}
    )
    assert hidden_put.status == 404 and hidden_put.err == "flow.not_found", hidden_put.raw

    # 契约 §9.9：AUDITOR 出厂只有 `audit` 模块，不持有任何业务模块 → 直接 403。
    all_items = await api.get("/flows", token=auditor)
    assert all_items.status == 403 and all_items.err == "auth.forbidden", all_items.raw
    assert all_items.data["module_id"] == "flow", all_items.data

    detail = await api.get("/flows/flow_a", token=zhang)
    assert detail.status == 200, detail.raw
    data = detail.data
    assert set(data) == DETAIL_KEYS | {"steps", "edges"}, sorted(data)
    assert data["draft_revision"] == 1
    assert data["status"] == "draft"
    assert data["owner"] == "f_zhang"
    assert len(data["steps"]) == 4 and len(data["edges"]) == 3
    for step in data["steps"]:
        assert set(step) == STEP_KEYS, sorted(step)
    for edge in data["edges"]:
        assert set(edge) == EDGE_KEYS, sorted(edge)
    assert [edge["role"] for edge in data["edges"]] == ["stream", "table", "stream"]
    s3 = next(step for step in data["steps"] if step["id"] == "s3")
    assert s3["model_ref"] == MODEL_REF
    assert s3["read"] is None and s3["write"] is None
    assert s3["inputs"] == [
        {"from": "s1", "role": "stream"},
        {"from": "s2", "role": "table"},
    ], s3["inputs"]

    missing = await api.get("/flows/flow_none", token=zhang)
    assert missing.status == 404 and missing.err == "flow.not_found", missing.raw


def test_flow_list_detail_ownership(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _list_detail_ownership)


# ---------------------------------------------------------------------------
# 1b. 空间 / 目录过滤（GET /flows?workspace_id=&category_id=）
# ---------------------------------------------------------------------------


async def _list_filters(api: support.Api, dsn: str) -> None:
    """列表项暴露空间与业务分类归属，且两者都可过滤。"""
    await _seed_base(dsn)
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
                " direction, module_type)"
                " VALUES ('ws_flow_other', '空间丙', 'active', 1, 'admin', now(), 'flow', 'business')",
                (),
            ),
            (
                "INSERT INTO dfc_asset_classification"
                " (id, workspace_id, name, revision, created_by, created_at)"
                " VALUES ('cat_flow_other', 'ws_flow_other', '丙空间分类', 1, 'admin', now())",
                (),
            ),
            (
                "INSERT INTO dfc_asset_classification"
                " (id, workspace_id, name, revision, created_by, created_at)"
                " VALUES ('cat_flow_b', 'ws_test', '流程乙分类', 1, 'admin', now())",
                (),
            ),
        ],
    )
    await _seed_flow(dsn, "flow_a")
    await _seed_flow(dsn, "flow_b", category_id="cat_flow_b")
    await _seed_flow(
        dsn, "flow_other_ws", workspace_id="ws_flow_other", category_id="cat_flow_other"
    )
    await _write(
        dsn,
        [("UPDATE dfc_flow SET draft_revision = 5 WHERE id = 'flow_a'", ())],
    )

    admin = await _admin(api)
    listed = await api.get("/flows", token=admin)
    assert listed.status == 200 and listed.code == 0, listed.raw
    by_id = {item["id"]: item for item in listed.data}
    assert {"flow_a", "flow_b", "flow_other_ws"} <= set(by_id)
    for item in listed.data:
        assert set(item) == LIST_KEYS, sorted(item)
    assert by_id["flow_a"]["workspace_id"] == "ws_test"
    assert by_id["flow_a"]["category_id"] == "cat_test"
    assert by_id["flow_a"]["category_name"] == "默认分类"
    assert by_id["flow_b"]["category_id"] == "cat_flow_b"
    assert by_id["flow_b"]["category_name"] == "流程乙分类"
    assert by_id["flow_other_ws"]["workspace_id"] == "ws_flow_other"
    # revision 就是 move 的 expected_revision，取自 draft_revision
    assert by_id["flow_a"]["revision"] == 5, by_id["flow_a"]

    by_workspace = await api.get("/flows?workspace_id=ws_test", token=admin)
    assert by_workspace.status == 200, by_workspace.raw
    ids = {item["id"] for item in by_workspace.data}
    assert {"flow_a", "flow_b"} <= ids
    assert "flow_other_ws" not in ids

    by_category = await api.get("/flows?category_id=cat_flow_b", token=admin)
    assert by_category.status == 200, by_category.raw
    assert [item["id"] for item in by_category.data] == ["flow_b"]

    combined = await api.get("/flows?workspace_id=ws_test&category_id=cat_flow_b", token=admin)
    assert [item["id"] for item in combined.data] == ["flow_b"]

    cross_workspace = await api.get("/flows?workspace_id=ws_flow_other", token=admin)
    assert [item["id"] for item in cross_workspace.data] == ["flow_other_ws"]
    assert cross_workspace.data[0]["category_name"] == "丙空间分类"

    empty_category = await api.get("/flows?category_id=", token=admin)
    assert {"flow_a", "flow_b", "flow_other_ws"} <= {
        item["id"] for item in empty_category.data
    }, "空串必须归一成 None（不按业务分类过滤）"


def test_flow_list_workspace_category_filters(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _list_filters)


# ---------------------------------------------------------------------------
# 2. 乐观锁保存
# ---------------------------------------------------------------------------


async def _save_optimistic_lock(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    no_revision = await api.put("/flows/flow_a", token=admin, body={"name": "改名"})
    assert no_revision.status == 400 and no_revision.err == "common.bad_param", no_revision.raw
    assert "expected_draft_revision" not in no_revision.message, no_revision.message
    assert "请按提示填写" in no_revision.message

    stale = await api.put(
        "/flows/flow_a",
        token=admin,
        body={"expected_draft_revision": 99, "name": "改名"},
    )
    assert stale.status == 409 and stale.err == "flow.version_conflict", stale.raw
    assert "99" in stale.message

    saved = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 1,
            "name": "订单宽表日跑-改",
            "steps": _steps_s1_to_s3(),
            "edges": _edges_standard(),
        },
    )
    assert saved.status == 200 and saved.code == 0, saved.raw
    assert saved.data["draft_revision"] == 2, saved.data
    assert saved.data["name"] == "订单宽表日跑-改"
    assert saved.data["status"] == "draft"

    again = await api.put(
        "/flows/flow_a", token=admin, body={"expected_draft_revision": 1, "name": "再改"}
    )
    assert again.status == 409 and again.err == "flow.version_conflict", again.raw

    inputs = await _fetch_all(
        dsn,
        "SELECT step_id, from_step, role FROM dfc_flow_step_input WHERE flow_id = %s "
        "ORDER BY step_id, from_step",
        ("flow_a",),
    )
    assert inputs == [
        {"step_id": "s3", "from_step": "s1", "role": "stream"},
        {"step_id": "s3", "from_step": "s2", "role": "table"},
        {"step_id": "s4", "from_step": "s3", "role": "stream"},
    ], inputs

    # 形状校验：transform 没有 stream 入边 → 400 flow.invalid_inputs
    no_stream = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "steps": _steps_s1_to_s3(),
            "edges": [
                {"from": "s2", "to": "s3", "role": "table"},
                {"from": "s3", "to": "s4", "role": "stream"},
            ],
        },
    )
    assert no_stream.status == 400 and no_stream.err == "flow.invalid_inputs", no_stream.raw
    assert "没有 stream 入边" in no_stream.message, no_stream.message

    # 成环 → 400 flow.invalid_inputs
    cyclic = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "steps": _steps_s1_to_s3(),
            "edges": [
                {"from": "s1", "to": "s3", "role": "stream"},
                {"from": "s2", "to": "s3", "role": "table"},
                {"from": "s3", "to": "s4", "role": "stream"},
                {"from": "s4", "to": "s1", "role": "stream"},
            ],
        },
    )
    assert cyclic.status == 400 and cyclic.err == "flow.invalid_inputs", cyclic.raw
    assert "环" in cyclic.message, cyclic.message

    # 边指向不存在的步骤 → 400
    dangling = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 2,
            "steps": _steps_s1_to_s3(),
            "edges": [{"from": "s1", "to": "s9", "role": "stream"}],
        },
    )
    assert dangling.status == 400 and dangling.err == "flow.invalid_inputs", dangling.raw

    # 数据源不存在 → 400
    steps = _steps_s1_to_s3()
    steps[0]["read"] = {"ds_id": "ds_ghost", "table": "orders"}
    ghost = await api.put(
        "/flows/flow_a",
        token=admin,
        body={"expected_draft_revision": 2, "steps": steps, "edges": _edges_standard()},
    )
    assert ghost.status == 400 and ghost.err == "flow.invalid_inputs", ghost.raw
    assert "ds_ghost" in ghost.message, ghost.message

    # 失败的保存不得消耗 revision
    after = await api.get("/flows/flow_a", token=admin)
    assert after.data["draft_revision"] == 2, after.data["draft_revision"]

    # auditor 只读：改流程 403
    await api.create_user(admin, "f_auditor", role="auditor", password="Audit#2026a")
    auditor = await api.login_token("f_auditor", "Audit#2026a")
    denied = await api.put(
        "/flows/flow_a", token=auditor, body={"expected_draft_revision": 2, "name": "audit"}
    )
    assert denied.status == 403 and denied.err == "auth.forbidden", denied.raw


def test_flow_save_optimistic_lock(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _save_optimistic_lock)


# ---------------------------------------------------------------------------
# 3. 发布前校验
# ---------------------------------------------------------------------------


async def _validate_checks(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    ok = await api.post("/flows/flow_a/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert ok.status == 200 and ok.code == 0, ok.raw
    data = ok.data
    assert set(data) == {"ok", "chain_len", "checks"}, sorted(data)
    assert data["ok"] is True, data
    assert data["chain_len"] == 3, data["chain_len"]
    assert [check["name"] for check in data["checks"]] == CHECK_NAMES, data["checks"]
    for check in data["checks"]:
        assert set(check) == {"name", "ok", "detail"}, sorted(check)
        assert check["ok"] is True, check

    # 校验是只读的：不改 draft_revision
    head = await _fetch_one(dsn, "SELECT draft_revision FROM dfc_flow WHERE id = %s", ("flow_a",))
    assert head["draft_revision"] == 1

    # 模型没有 package → 第 5 项失败，但仍 HTTP 200
    broken = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 1,
            "steps": _steps_s1_to_s3(model_ref="mdl_ghost@v1"),
            "edges": _edges_standard(),
        },
    )
    assert broken.status == 200, broken.raw

    failed = await api.post("/flows/flow_a/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert failed.status == 200 and failed.code == 0, failed.raw
    assert failed.data["ok"] is False, failed.data
    checks = {check["name"]: check for check in failed.data["checks"]}
    assert checks["io_contract 与模型包对账"]["ok"] is False
    assert "mdl_ghost 不存在" in checks["io_contract 与模型包对账"]["detail"], checks

    # 未发布（校验不通过）的流程不能 release
    denied = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 2},
        headers={"Idempotency-Key": _key()},
    )
    assert denied.status == 409 and denied.err == "flow.not_runnable", denied.raw
    assert "io_contract 与模型包对账" in denied.message, denied.message


def test_flow_validate_checks(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _validate_checks)


async def _validate_requires_transform_ancestor(api: support.Api, dsn: str) -> None:
    """load 没有 transform 祖先必须在校验阶段被拦住。

    派工层 `placement.py` 对非 extract 步骤要求能沿血缘取到 transform 算子
    （`no_operators`），而 `write.mapping` 的方向是「模型输出字段 → 目标列」。
    以前校验层放过 extract → load 直连，导致「校验通过、派工失败」。
    """
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    saved = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": 1,
            "steps": [
                {
                    "id": "s1",
                    "name": "抽取-订单",
                    "kind": "extract",
                    "read": {"ds_id": "ds_src", "table": "orders"},
                },
                {
                    "id": "s2",
                    "name": "写入-宽表",
                    "kind": "load",
                    "write": {
                        "ds_id": "ds_sink",
                        "table": "order_wide",
                        "mode": "upsert",
                        "mapping": {"order_no": "id", "amt": "amt"},
                    },
                },
            ],
            "edges": [{"from": "s1", "to": "s2", "role": "stream"}],
        },
    )
    assert saved.status == 200, saved.raw

    report = await api.post("/flows/flow_a/validate", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert report.status == 200 and report.code == 0, report.raw
    assert report.data["ok"] is False, report.data
    checks = {check["name"]: check for check in report.data["checks"]}
    detail = checks["io_contract 与模型包对账"]["detail"]
    assert "s2 没有 transform 祖先" in detail, detail


def test_flow_validate_requires_transform_ancestor(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _validate_requires_transform_ancestor)


# ---------------------------------------------------------------------------
# 4. release 冻结 + 幂等
# ---------------------------------------------------------------------------


async def _release_freeze(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    # 缺 Idempotency-Key → 400
    no_key = await api.post(
        "/flows/flow_a/release", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1}
    )
    assert no_key.status == 400 and no_key.err == "common.bad_param", no_key.raw
    assert "Idempotency-Key" not in no_key.message, no_key.message
    assert "请刷新页面后重新提交" in no_key.message

    # 缺 expected_draft_revision → 400
    bad_body = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, },
        headers={"Idempotency-Key": _key()},
    )
    assert bad_body.status == 400 and bad_body.err == "common.bad_param", bad_body.raw

    key = _key()
    first = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1, "note": "首发"},
        headers={"Idempotency-Key": key},
    )
    assert first.status == 200 and first.code == 0, first.raw
    assert set(first.data) == RELEASE_KEYS, sorted(first.data)
    assert first.data["release"] == "v1", first.data
    # 契约 §9.4 `:990`：HTTP200 只表示候选已持久冻结，不代表正式发布
    assert first.data["build_status"] == "succeeded", first.data
    assert first.data["promoted_at"] is None, first.data
    assert first.data["snapshot_schema_version"] == 1, first.data
    assert first.data["operation_url"] == (
        f"/api/v1/publication-operations/{first.data['publication_operation_id']}"
    ), first.data
    assert first.data["message"] == CANDIDATE_MESSAGE, first.data

    # 重放：同键同体 → 同一响应、同一个 release
    replay = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1, "note": "首发"},
        headers={"Idempotency-Key": key},
    )
    assert replay.status == 200, replay.raw
    assert replay.data == first.data, replay.data

    # 同键不同体 → 409
    conflict = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1, "note": "换了备注"},
        headers={"Idempotency-Key": key},
    )
    assert conflict.status == 409 and conflict.err == "idempotency.conflict", conflict.raw

    # 契约 `:992`：受理候选**不切线上指针**、不写 promoted_at、不推进 draft_revision
    head = await _fetch_one(
        dsn,
        "SELECT status, release, draft_revision, promoted_at, publication_operation_id"
        " FROM dfc_flow WHERE id = %s",
        ("flow_a",),
    )
    assert head == {
        "status": "draft",
        "release": None,
        "draft_revision": 1,
        "promoted_at": None,
        "publication_operation_id": None,
    }, head

    # 同事务已创建 §9.11 publication operation，初始阶段 building
    operation = await _fetch_one(
        dsn,
        "SELECT id, phase, version, state_revision FROM dfc_publication_operation"
        " WHERE asset_kind = 'flow' AND asset_id = %s",
        ("flow_a",),
    )
    assert operation is not None, "release 必须建 dfc_publication_operation"
    assert str(operation["id"]) == first.data["publication_operation_id"], operation
    assert operation["phase"] == "building" and operation["version"] == "v1", operation
    assert int(operation["state_revision"]) == 1, operation

    rows = await _fetch_all(
        dsn,
        "SELECT release, status, owner, created_at, note FROM dfc_flow_release WHERE flow_id = %s",
        ("flow_a",),
    )
    assert len(rows) == 1, rows
    assert rows[0]["release"] == "v1" and rows[0]["status"] == "running"
    assert rows[0]["note"] == "首发"

    snapshot_row = await _fetch_one(
        dsn,
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        ("flow_a", "v1"),
    )
    frozen = json.loads(snapshot_row["snapshot_json"])
    assert frozen["release_id"] == "v1"
    assert frozen["flow_id"] == "flow_a"
    assert frozen["run_id"], frozen
    assert [node["step_id"] for node in frozen["nodes"]] == ["s1", "s2", "s3", "s4"]
    assert [node["role"] for node in frozen["nodes"]] == [
        "source",
        "source",
        "transform",
        "sink",
    ], frozen["nodes"]
    s3 = next(node for node in frozen["nodes"] if node["step_id"] == "s3")
    assert s3["package_ref"] == f"{MODEL_ID}/{MODEL_VERSION}", s3
    assert s3["fp_package"] == "fp-pkg", s3

    # 再受理一个候选：v2。候选不推进 draft_revision（契约 `:992`），故仍用 1
    second = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert second.status == 200, second.raw
    assert second.data["release"] == "v2", second.data
    releases = await _fetch_all(
        dsn,
        "SELECT release, status FROM dfc_flow_release WHERE flow_id = %s ORDER BY release",
        ("flow_a",),
    )
    assert releases == [
        {"release": "v1", "status": "running"},
        {"release": "v2", "status": "running"},
    ], releases

    # 现有 release 号无法解析 → 409 flow.invalid_release
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, "
                "created_at, workspace_id) VALUES (%s, %s, %s, %s, %s, %s, 'ws_test')",
                ("flow_a", "v1.2", "running", "admin", "{}", timeutil.utcnow()),
            )
        ],
    )
    unreleased = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert unreleased.status == 409 and unreleased.err == "flow.invalid_release", unreleased.raw


def test_flow_release_freeze(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _release_freeze)


# ---------------------------------------------------------------------------
# 5. run：受理并返回执行对象本体（201）
# ---------------------------------------------------------------------------


async def _run_execution(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    not_published = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert not_published.status == 409 and not_published.err == "flow.not_runnable", (
        not_published.raw
    )
    assert "draft" in not_published.message, not_published.message

    released = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert released.status == 200, released.raw

    # 契约 `:999`：候选未完成门禁时 run 必须拒绝，且绝不自动 promote
    pending = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert pending.status == 409 and pending.err == "publication.gate_not_ready", pending.raw

    # 走完门禁链：grayscale → approve → promote，线上指针才真正切换
    reviewer = await _make_reviewer(api, admin, "run_rev", "Run#2026aa", role_key="run_reviewer")
    await _promote_flow(api, admin, "flow_a", "v1", reviewer=reviewer)

    key = _key()
    started = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": key}
    )
    assert started.status == 201 and started.code == 0, started.raw
    execution = started.data
    assert execution["flow"] == "flow_a" and execution["flow_id"] == "flow_a"
    assert execution["release"] == "v1"
    assert execution["status"] == "running"
    assert execution["trigger"] == "manual"
    assert execution["trigger_kind"] == "manual"
    assert execution["trigger_label"] == "手动触发"
    assert execution["steps_total"] == 4
    assert execution["flow_owner"] == "admin"
    assert execution["run_id"].startswith("run_"), execution
    assert TIME_RE.match(execution["started_at"]), execution["started_at"]

    replay = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": key}
    )
    assert replay.status == 201, replay.raw
    assert replay.data["id"] == execution["id"], replay.data

    # 换新键：同一 run_id（冻结发布），但新的 execution_id
    again = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert again.status == 201, again.raw
    assert again.data["id"] != execution["id"]
    assert again.data["run_id"] == execution["run_id"]

    rows = await _fetch_all(
        dsn,
        "SELECT id, flow_id, release, run_id, status, trigger_kind, created_by, flow_owner "
        "FROM dfc_execution ORDER BY id",
    )
    assert len(rows) == 2, rows
    for row in rows:
        assert row["flow_id"] == "flow_a" and row["release"] == "v1"
        assert row["status"] == "running" and row["trigger_kind"] == "manual"
        assert row["created_by"] == "admin" and row["flow_owner"] == "admin"

    steps = await _fetch_all(
        dsn,
        "SELECT step_id, name, status FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (execution["id"],),
    )
    assert [step["step_id"] for step in steps] == ["s1", "s2", "s3", "s4"], steps
    assert {step["status"] for step in steps} == {"pending"}, steps


def test_flow_run_execution(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _run_execution)


# ---------------------------------------------------------------------------
# 6. 旧 /publish 路由不注册（契约 :1142）
# ---------------------------------------------------------------------------


async def _legacy_publish_route_absent(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    body = {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "expected_draft_revision": 1,
    }
    response = await api.post(
        "/flows/flow_a/publish",
        token=admin,
        body=body,
        headers={"Idempotency-Key": _key()},
    )
    assert response.status == 404, response.raw
    assert response.code == 404, response.raw
    assert response.err == "common.route_not_found", response.raw
    # 拒绝必须没有副作用：没有因此冻结出任何 release
    rows = await _fetch_all(dsn, "SELECT release FROM dfc_flow_release WHERE flow_id = %s", ("flow_a",))
    assert rows == [], rows


def test_flow_legacy_publish_route_not_registered(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _legacy_publish_route_absent)


# ---------------------------------------------------------------------------
# 7. releases 列表 + layout
# ---------------------------------------------------------------------------


async def _releases_and_layout(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    empty = await api.get("/flows/flow_a/releases", token=admin)
    assert empty.status == 200 and empty.data == [], empty.raw

    # 受理两个候选。候选不推进 draft_revision（契约 `:992`），两次都用同一版本号
    for _ in (1, 2):
        released = await api.post(
            "/flows/flow_a/release",
            token=admin,
            body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
            headers={"Idempotency-Key": _key()},
        )
        assert released.status == 200, released.raw

    listed = await api.get("/flows/flow_a/releases", token=admin)
    assert listed.status == 200, listed.raw
    assert len(listed.data) == 2, listed.data
    for item in listed.data:
        assert set(item) == RELEASE_ITEM_KEYS, sorted(item)
        assert item["status"] == "running"
        assert item["owner"] == "admin"
        assert item["steps"] == 4
        assert TIME_RE.match(item["ts"]), item["ts"]
    assert {item["release"] for item in listed.data} == {"v1", "v2"}

    # 没有节点样本 → 不声明 runnable，但结构完整
    bare = await api.get("/flows/flow_a/releases/v1/layout", token=admin)
    assert bare.status == 200 and bare.code == 0, bare.raw
    data = bare.data
    assert set(data) == LAYOUT_KEYS, sorted(data)
    assert data["release"] == "v1"
    assert data["runnable"] is False, data
    assert data["nodes"] == [], data["nodes"]

    # 加入一个新鲜节点后可以排布：链 s1→s3→s4 常驻 3 个 slot
    await _seed_node(dsn, "node-01")
    placed = await api.get("/flows/flow_a/releases/v1/layout", token=admin)
    assert placed.status == 200, placed.raw
    layout = placed.data
    assert layout["runnable"] is True, layout
    # stage 只按 stream 边聚簇；table 边是屏障，s2 自成一段
    assert [stage["resident_steps"] for stage in layout["stages"]] == [
        ["s1", "s3", "s4"],
        ["s2"],
    ], layout["stages"]
    stream_stage, table_stage = layout["stages"]
    assert set(stream_stage) == {
        "stage_id",
        "resident_steps",
        "slots",
        "mem_budget_mb",
        "proposed_nodes",
    }, sorted(stream_stage)
    assert stream_stage["stage_id"] != table_stage["stage_id"], layout["stages"]
    assert stream_stage["slots"] == 3 and table_stage["slots"] == 1, layout["stages"]
    assert stream_stage["proposed_nodes"] == ["node-01"], stream_stage
    assert table_stage["proposed_nodes"] == ["node-01"], table_stage
    node = layout["nodes"][0]
    assert node["node"] == "node-01"
    assert node["quota"] == 4 and node["quota_cap"] == 8, node
    assert node["free_mb"] == 16384 - 2048, node
    assert node["can_co_host"] is True, node
    assert sorted(node["steps"]) == ["s1", "s2", "s3", "s4"], node
    # 逐条 stream 入边保留；table 依赖只进 table_barriers
    assert [(edge["from"], edge["to"]) for edge in layout["edges"]] == [
        ("s1", "s3"),
        ("s3", "s4"),
    ], layout["edges"]
    for edge in layout["edges"]:
        assert set(edge) == {"from", "to", "same_node", "reason"}, sorted(edge)
        assert edge["reason"] in {"intrinsic", "fit", "split"}, edge
        assert edge["same_node"] is True, edge
        assert edge["reason"] == "intrinsic", edge

    # 模拟不落库、不动执行记录
    assert await _fetch_all(dsn, "SELECT id FROM dfc_execution") == []

    bad_release = await api.get("/flows/flow_a/releases/v9/layout", token=admin)
    assert bad_release.status == 404 and bad_release.err == "flow.release_not_found", (
        bad_release.raw
    )

    unparsable = await api.get("/flows/flow_a/releases/vX/layout", token=admin)
    assert unparsable.status == 409 and unparsable.err == "flow.invalid_release", unparsable.raw

    missing_flow = await api.get("/flows/flow_ghost/releases", token=admin)
    assert missing_flow.status == 404 and missing_flow.err == "flow.not_found", missing_flow.raw


def test_flow_releases_and_layout(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _releases_and_layout)


# ---------------------------------------------------------------------------
# 8. offline 状态机
# ---------------------------------------------------------------------------


async def _offline(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    # 未发布 → 不能下线
    not_yet = await api.post("/flows/flow_a/offline", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert not_yet.status == 409 and not_yet.err == "flow.not_runnable", not_yet.raw

    released = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert released.status == 200, released.raw

    # 受理候选后线上指针还没切（`dfc_flow.release` 仍为空）→ 先进门禁再下线
    reviewer = await _make_reviewer(api, admin, "off_rev", "Off#2026aa", role_key="off_reviewer")
    await _promote_flow(api, admin, "flow_a", "v1", reviewer=reviewer)

    stopped = await api.post("/flows/flow_a/offline", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert stopped.status == 200 and stopped.code == 0, stopped.raw
    assert stopped.data == {
        "release": "v1",
        "status": "offline",
        "message": "release v1 已下线",
    }, stopped.data

    head = await _fetch_one(dsn, "SELECT status FROM dfc_flow WHERE id = %s", ("flow_a",))
    assert head["status"] == "offline", head
    rows = await _fetch_all(
        dsn, "SELECT status, offline_at FROM dfc_flow_release WHERE flow_id = %s", ("flow_a",)
    )
    assert rows[0]["status"] == "offline", rows
    assert rows[0]["offline_at"], rows

    repeat = await api.post("/flows/flow_a/offline", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })
    assert repeat.status == 409 and repeat.err == "flow.already_offline", repeat.raw

    # 下线后不能再手动触发
    blocked = await api.post(
        "/flows/flow_a/run", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, }, headers={"Idempotency-Key": _key()}
    )
    assert blocked.status == 409 and blocked.err == "flow.not_runnable", blocked.raw
    assert "offline" in blocked.message, blocked.message


def test_flow_offline(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _offline)


# ---------------------------------------------------------------------------
# 9. schedule：revision 乐观锁 + 强 ETag
# ---------------------------------------------------------------------------


async def _schedule(api: support.Api, dsn: str) -> None:
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a", owner="admin")
    admin = await _admin(api)

    without = await api.put(
        "/flows/flow_a/schedule", token=admin, body={"enabled": True, "cron": "0 2 * * *"}
    )
    assert without.status == 428, without.raw
    assert without.err == "common.precondition_required", without.raw

    wildcard = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": True, "cron": "0 2 * * *"},
        headers={"If-Match": "*"},
    )
    assert wildcard.status == 400 and wildcard.err == "common.bad_param", wildcard.raw

    malformed = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": True, "cron": "0 2 * * *"},
        headers={"If-Match": "schedule-abc"},
    )
    assert malformed.status == 400 and malformed.err == "common.bad_param", malformed.raw

    bad_cron = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": True, "cron": "70 2 * * *"},
        headers={"If-Match": "schedule-0"},
    )
    assert bad_cron.status == 400 and bad_cron.err == "common.bad_param", bad_cron.raw
    assert "cron" not in bad_cron.message, bad_cron.message
    assert "请按提示填写" in bad_cron.message

    policy = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"cron": "0 2 * * *", "overlap_policy": "queue"},
        headers={"If-Match": "schedule-0"},
    )
    assert policy.status == 400 and policy.err == "common.bad_param", policy.raw

    created = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": True, "cron": "0 2 * * *"},
        headers={"If-Match": "schedule-0"},
    )
    assert created.status == 200 and created.code == 0, created.raw
    payload = created.data
    assert set(payload) == SCHEDULE_KEYS, sorted(payload)
    assert payload["enabled"] is True
    assert payload["cron"] == "0 2 * * *"
    assert payload["timezone"] == "Asia/Shanghai"
    assert payload["misfire_policy"] == "coalesce_latest"
    assert payload["overlap_policy"] == "skip"
    assert payload["revision"] == 1, payload
    assert payload["paused_reason"] == "", payload
    assert re.match(r"^\d{4}-\d{2}-\d{2} 02:00:00$", payload["next_run"]), payload["next_run"]
    assert TIME_RE.match(payload["effective_at"]), payload["effective_at"]
    assert _header(created, "ETag") == '"schedule-1"', created.headers

    stale = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": False},
        headers={"If-Match": "schedule-0"},
    )
    assert stale.status == 409 and stale.err == "schedule.version_conflict", stale.raw
    assert "revision 1" in stale.message, stale.message

    paused = await api.put(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": False},
        headers={"If-Match": "schedule-1"},
    )
    assert paused.status == 200, paused.raw
    assert paused.data["enabled"] is False
    assert paused.data["paused_reason"] == "人工暂停", paused.data
    assert paused.data["next_run"] is None, paused.data
    assert paused.data["revision"] == 2, paused.data
    assert _header(paused, "ETag") == '"schedule-2"', paused.headers

    # 旧 POST 方法不注册、不转发（契约 :536）：同一路径只认 PUT；POST 必须是 405，
    # 且不改库（revision 仍是 2、cron 仍是 "0 2 * * *"）
    posted = await api.post(
        "/flows/flow_a/schedule",
        token=admin,
        body={"enabled": True, "cron": "30 1 * * 1-5"},
        headers={"If-Match": "schedule-2"},
    )
    assert posted.status == 405, posted.raw
    assert posted.err == "common.method_not_allowed", posted.raw

    head = await _fetch_one(dsn, "SELECT cron FROM dfc_flow WHERE id = %s", ("flow_a",))
    assert head["cron"] == "0 2 * * *", head

    # 别人的流程 → 404；auditor → 403
    await api.create_user(admin, "f_li", role="normal", password="Li#2026aa")
    await api.create_user(admin, "f_auditor", role="auditor", password="Audit#2026a")
    li = await api.login_token("f_li", "Li#2026aa")
    auditor = await api.login_token("f_auditor", "Audit#2026a")
    hidden = await api.put(
        "/flows/flow_a/schedule",
        token=li,
        body={"enabled": True},
        headers={"If-Match": "schedule-2"},
    )
    assert hidden.status == 404 and hidden.err == "flow.not_found", hidden.raw
    denied = await api.put(
        "/flows/flow_a/schedule",
        token=auditor,
        body={"enabled": True},
        headers={"If-Match": "schedule-2"},
    )
    assert denied.status == 403 and denied.err == "auth.forbidden", denied.raw


def test_flow_schedule(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _schedule)


# ---------------------------------------------------------------------------
# D-100（第一阶段）：`spec.no_data_alert` 写入校验 / 冻结 / 运行期判定事实
#
# 需求来源：`docs/design/接口契约.md:966`（写入与拒绝码）、
# `docs/design/未决项.md:49`（告警身份与 resolve 语义）、
# `docs/impl/文档与实现差异.md:83`（D-100 行）。
# 本阶段只到「冻结 + 判定事实」，不写 `dfc_alert`（第二阶段由 Lead 接）。
# ---------------------------------------------------------------------------

KAFKA_DS = "ds_kafka"
KAFKA_TOPIC = "order_events"


async def _seed_kafka(dsn: str) -> None:
    """连续源（契约：首发仅 kafka）。故意不写 `dfc_ds_column`，第 5 项投影对账跳过。"""
    stamp = timeutil.utcnow()
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user, "
                "status, created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
                (
                    KAFKA_DS,
                    "订单事件流",
                    "kafka",
                    "Kafka",
                    "10.0.0.3",
                    "biz",
                    "consumer",
                    "connected",
                    stamp,
                    stamp,
                ),
            )
        ],
    )


def _alert(**overrides: Any) -> dict[str, Any]:
    """enabled=true 的四键完整形态（契约要求四项均显式）。"""
    values: dict[str, Any] = {
        "enabled": True,
        "timeout_sec": 600,
        "startup_grace_sec": 120,
        "severity": "warning",
    }
    values.update(overrides)
    return values


def _steps_stream_alert(
    alert: Any, *, ds_id: str = KAFKA_DS, table: str = KAFKA_TOPIC
) -> list[dict[str, Any]]:
    """把 s2（extract）改成连续源读取并挂上 no_data_alert。"""
    steps = _steps_s1_to_s3()
    steps[1]["read"] = {"ds_id": ds_id, "table": table, "no_data_alert": alert}
    return steps


async def _draft_revision(dsn: str, flow_id: str) -> int:
    row = await _fetch_one(dsn, "SELECT draft_revision FROM dfc_flow WHERE id = %s", (flow_id,))
    assert row is not None, f"流程 {flow_id} 不存在"
    return int(row["draft_revision"])


async def _frozen_snapshot(dsn: str, flow_id: str, release: str) -> dict[str, Any]:
    row = await _fetch_one(
        dsn,
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (flow_id, release),
    )
    assert row is not None, f"release {release} 不存在"
    return json.loads(row["snapshot_json"])


def _source_node_read(snapshot: dict[str, Any], step_id: str) -> dict[str, Any]:
    for node in snapshot["nodes"]:
        if node["step_id"] == step_id:
            return node["read"]
    raise AssertionError(f"快照里没有步骤 {step_id}：{[n['step_id'] for n in snapshot['nodes']]}")


async def _no_data_save(api: support.Api, dsn: str) -> None:
    """写入校验：非法输入 400 flow.invalid_inputs（沿用既有错误码）+ 合法配置原样入库。"""
    admin = await _admin(api)
    await _seed_base(dsn)
    await _seed_kafka(dsn)
    await _seed_flow(dsn, "flow_a")
    revision = await _draft_revision(dsn, "flow_a")

    async def rejected(
        alert: Any,
        *,
        expect: str,
        ds_id: str = KAFKA_DS,
        table: str = KAFKA_TOPIC,
    ) -> None:
        response = await api.put(
            "/flows/flow_a",
            token=admin,
            body={
                "expected_draft_revision": revision,
                "steps": _steps_stream_alert(alert, ds_id=ds_id, table=table),
                "edges": _edges_standard(),
            },
        )
        assert response.status == 400, response.raw
        assert response.err == "flow.invalid_inputs", response.raw
        assert expect in response.message, response.message
        # 校验失败不得落库、不得推进 draft_revision
        assert await _draft_revision(dsn, "flow_a") == revision, "非法配置改写了草稿"

    # enabled=true 但漏 severity → 必须显式
    await rejected(
        {"enabled": True, "timeout_sec": 600, "startup_grace_sec": 120}, expect="severity"
    )
    # 三键越界
    await rejected(_alert(timeout_sec=59), expect="60..604800")
    await rejected(_alert(timeout_sec=604801), expect="60..604800")
    await rejected(_alert(startup_grace_sec=-1), expect="0..604800")
    await rejected(_alert(startup_grace_sec=604801), expect="0..604800")
    await rejected(_alert(severity="fatal"), expect="critical|warning|info")
    # 未知字段不得静默忽略
    await rejected(_alert(retry=3), expect="未知字段")
    # enabled 必填且必须是布尔
    await rejected({"timeout_sec": 600}, expect="enabled 必填")
    await rejected(_alert(enabled="yes"), expect="enabled 必须是布尔值")
    # 有限批源（mysql）开启预警 → 拒绝，不静默忽略
    await rejected(_alert(), expect="continuous", ds_id="ds_src", table="orders")

    saved = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": revision,
            "steps": _steps_stream_alert(_alert()),
            "edges": _edges_standard(),
        },
    )
    assert saved.status == 200 and saved.code == 0, saved.raw
    assert saved.data["draft_revision"] == revision + 1, saved.data
    steps = {step["id"]: step for step in saved.data["steps"]}
    assert steps["s2"]["read"]["no_data_alert"] == _alert(), steps["s2"]["read"]

    row = await _fetch_one(
        dsn,
        "SELECT read_json FROM dfc_flow_step WHERE flow_id = %s AND step_id = %s",
        ("flow_a", "s2"),
    )
    stored = json.loads(row["read_json"])
    assert stored["no_data_alert"] == _alert(), stored
    assert stored["ds_id"] == KAFKA_DS

    # 关闭（enabled=false，其余省略）→ 落库为关闭形态
    closed = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": revision + 1,
            "steps": _steps_stream_alert({"enabled": False}),
            "edges": _edges_standard(),
        },
    )
    assert closed.status == 200, closed.raw
    steps = {step["id"]: step for step in closed.data["steps"]}
    assert steps["s2"]["read"]["no_data_alert"] == {
        "enabled": False,
        "timeout_sec": 300,
        "startup_grace_sec": 300,
        "severity": "warning",
    }, steps["s2"]["read"]


def test_flow_no_data_alert_save(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _no_data_save)


async def _no_data_freeze(api: support.Api, dsn: str) -> None:
    """冻结：配置随 read_json 进快照；改草稿不回写已发布版本；运行期只读冻结快照。"""
    admin = await _admin(api)
    await _seed_base(dsn)
    await _seed_kafka(dsn)
    await _seed_flow(dsn, "flow_a", steps=_steps_stream_alert(_alert()))
    revision = await _draft_revision(dsn, "flow_a")

    first = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": revision, "note": "含无数据预警"},
        headers={"Idempotency-Key": _key()},
    )
    assert first.status == 200 and first.code == 0, first.raw
    assert first.data["release"] == "v1", first.data

    frozen = await _frozen_snapshot(dsn, "flow_a", "v1")
    read = _source_node_read(frozen, "s2")
    assert read["no_data_alert"] == _alert(), read
    assert read["ds_id"] == KAFKA_DS

    # 草稿改 severity/timeout（不影响 v1）
    changed = await api.put(
        "/flows/flow_a",
        token=admin,
        body={
            "expected_draft_revision": revision,
            "steps": _steps_stream_alert(_alert(severity="critical", timeout_sec=900)),
            "edges": _edges_standard(),
        },
    )
    assert changed.status == 200, changed.raw

    frozen_again = await _frozen_snapshot(dsn, "flow_a", "v1")
    assert _source_node_read(frozen_again, "s2")["no_data_alert"] == _alert(), (
        "改流程不得回写已发布版本"
    )

    second = await api.post(
        "/flows/flow_a/release",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "expected_draft_revision": await _draft_revision(dsn, "flow_a"), "note": "改预警"},
        headers={"Idempotency-Key": _key()},
    )
    assert second.status == 200, second.raw
    assert second.data["release"] == "v2", second.data
    frozen_v2 = await _frozen_snapshot(dsn, "flow_a", "v2")
    assert _source_node_read(frozen_v2, "s2")["no_data_alert"] == _alert(
        severity="critical", timeout_sec=900
    ), frozen_v2

    # 运行期适配器读的是指定 execution 的冻结 release，而不是最新草稿
    db = Database(dsn, name="dfc-test-nodata-plan", min_size=1, max_size=2)
    await db.open()
    try:
        plans_v1 = await no_data_service.load_plans_for(db, "flow_a", "v1")
    finally:
        await db.close()
    assert [plan.resource_id for plan in plans_v1] == ["s2"], plans_v1
    assert plans_v1[0].ds_id == KAFKA_DS, plans_v1[0]
    assert plans_v1[0].alert == _alert(), plans_v1[0].alert


def test_flow_no_data_alert_frozen_with_release(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _no_data_freeze)


async def _no_data_publish_reject(api: support.Api, dsn: str) -> None:
    """发布链兜底：绕过保存期校验的脏快照（非连续源 + 预警）必须在建快照前拒绝。"""
    admin = await _admin(api)
    await _seed_base(dsn)
    await _seed_flow(dsn, "flow_a")

    dirty = {
        "release_id": "rel_dirty",
        "flow_id": "flow_a",
        "run_id": "run_dirty",
        "nodes": [
            {
                "step_id": "s1",
                "role": "source",
                "read": {"ds_id": "ds_src", "table": "orders", "no_data_alert": _alert()},
            },
            {"step_id": "s2", "role": "source", "read": {"ds_id": "ds_src", "table": "order_items"}},
            {"step_id": "s3", "role": "transform"},
            {"step_id": "s4", "role": "sink"},
        ],
    }
    await _write(
        dsn,
        [
            (
                "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, "
                "created_at, workspace_id) VALUES (%s, %s, %s, %s, %s, %s, 'ws_test')",
                (
                    "flow_a",
                    "v1",
                    "running",
                    "admin",
                    json.dumps(dirty, ensure_ascii=False),
                    timeutil.utcnow(),
                ),
            )
        ],
    )

    user = {"id": "seed-user", "account": "admin", "name": "admin", "role": "super"}
    db = Database(dsn, name="dfc-test-nodata-gate", min_size=1, max_size=2)
    await db.open()
    try:
        async with db.transaction() as conn:
            try:
                await gate_service.ensure_flow_operation(conn, user, "flow_a", "v1", write=True)
            except ApiError as exc:
                assert exc.err == "flow.invalid_inputs", exc.err
                assert exc.http_status == 400, exc.http_status
                assert "no_data_alert" in exc.message, exc.message
                assert "continuous" in exc.message, exc.message
            else:
                raise AssertionError("非连续源上的 no_data_alert 必须在发布链被拒绝")
    finally:
        await db.close()

    # 拒绝发生在建快照之前：不应留下任何 publication 操作/快照行
    ops = await _fetch_all(
        dsn, "SELECT id FROM dfc_publication_operation WHERE asset_id = %s", ("flow_a",)
    )
    assert ops == [], ops
    snapshots = await _fetch_all(
        dsn, "SELECT snapshot_id FROM dfc_asset_snapshot WHERE asset_id = %s", ("flow_a",)
    )
    assert snapshots == [], snapshots


def test_flow_no_data_alert_publish_rejects(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _no_data_publish_reject)
