"""受控依赖（共享模型封装执行段）：非成员拿到的「持久只读依赖」能被执行消费，但不产生内部读取权。

设计条文（每条断言都在用例内注明「依据 文件:行号」）：

* `docs/design/接口契约.md:1598`：仅 published 算子/模型保留**分类共享**例外；目标引用是
  仅供该空间模型/流程绑定的受限能力，不产生浏览源空间、源 rows 或转授其他空间权限。
* `docs/design/接口契约.md:1602`：共享模型是封装发布契约，执行使用发布时冻结且仍由平台
  控制的服务绑定，不冒用 SUPER，不向消费者发放依赖浏览权、连接秘密或任意执行凭据。
* `docs/design/接口契约.md:1582`：每次执行冻结都重验引用（含 super）。
* `docs/design/接口契约.md:1599`：既有引用不随源成员/共享/分类变化隐式失效——解析只核
  目标动作、引用状态、源未删除与版本/摘要。
* `docs/design/数织云DFC架构设计.md:176`：非成员共享模型 list/detail/version 统一只返
  contract DTO，不含图、源码、spec、内部依赖、草稿、样本……持久引用也不授予内部读取权限。
* `docs/design/数织云DFC架构设计.md:178`：共享模型封装执行冻结内部依赖，内部绑定由受控
  执行身份、冻结凭据及沙箱使用，不返回秘密或内部源码，不冒充 SUPER。
* `docs/design/未决项.md:42`：共享模型封装冻结受控依赖，不逐依赖公开、不泄密、不 SUPER 冒充。
* `docs/design/测试与验收.md:407`（W-SHARED-MODEL-ENCAPSULATION）：当前列表发现仍查
  share，share 关闭后不再发现，但**既有精确版本持久引用仍按执行合同可用且不授内部读取权**；
  受控依赖不可用或安全校验失败明确拒绝，不绕过执行 fencing。
* `docs/design/可观测性.md:259`：同旨——持久执行能力不转换为内部读取权。

缺口（本文件存在的理由）：`tests/integration/test_shared_asset_visibility.py` 断言了「非成员
只拿 10 键契约 DTO、关共享即消失、拿不到依赖算子与源分类」（`:991-995`、`:1077-1130`），
`tests/integration/test_workspace_reference_guard.py` 断言了「**成员**建的引用被撤销/失效后
构建与执行被拦」，但**没有用例把两段接起来**——非成员凭什么（`classification_shared`，而非
`source_member`/`super`）拿到依赖、这条依赖能被**执行冻结复验**接受、消费期间仍看不到源空间
内部资产、共享关闭后既有持久引用仍可用而发现面消失、依赖失效后执行明确拒绝且 super 不能绕过。
本文件就是这条链；可见性侧已覆盖的断言不重复，只做「同一条依赖两端都成立」的交叉验证。

说明：引用撤销按契约只允许平台管理员（`reference.revoke_reference` 的 `assert_super`），
所以撤销用 admin token；被撤销后的「执行消费」分别用普通成员与 admin 自身去试，后者证明
「不冒用 SUPER」。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.exec import execution as execution_service
from dfc.services.model.shared import SHARED_MODEL_KEYS
from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import scope
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(model_handlers.ROUTES) + list(workspace_handlers.ROUTES)

#: 源空间（已发布模型所在，分类 shared=true）+ 目标空间（消费方，只建引用不建资产）
SOURCE_WS = "ws_ctrl_src"
TARGET_WS = "ws_ctrl_dst"
SOURCE_CAT = "cat_ctrl_src"
TARGET_CAT = "cat_ctrl_dst"

#: 被共享的已发布模型与其精确版本
MODEL_ID = "mdl_ctrl_dep"
VERSION = "v1"

#: 消费方流程的冻结发布（执行复验按它的 `snapshot_json.nodes[].model_ref` 解析依赖边）
FLOW_ID = "flow_ctrl_dep"
RELEASE = "r1"

#: 普通账号（源空间**不是**其成员）；密码只为登录取 token
NORMAL_ACCOUNT = "ctrl_dep_normal"
NORMAL_PASSWORD = "CtrlDep#2026aa"

#: 目标空间的成员动作：建引用要 model.update，执行消费只看 active 成员
#: 消费空间的动作授权：引用创建要 model/update；执行冻结复验按 guard 的
#: flow/use 判定（`dfc/services/exec/execution.py:789-790` 显式传 target_module="flow"）。
TARGET_ACTIONS = {"model": ["read", "use", "update"], "flow": ["read", "use", "update"]}

#: 引用撤销/复验失败的稳定错误码（`dfc/services/workspace/guard.py` 三条拒绝路径共用）
REFERENCE_IN_USE = "workspace.reference_in_use"


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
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
# 连接与种子
# --------------------------------------------------------------------------- #
async def _open(dsn: str) -> Database:
    db = Database(dsn, name="dfc-test-ctrl-dep", min_size=1, max_size=2)
    await db.open()
    return db


async def _with_db(dsn: str, action: Any) -> Any:
    db = await _open(dsn)
    try:
        return await action(db)
    finally:
        await db.close()


async def _reference_row(dsn: str, reference_id: Any) -> dict[str, Any] | None:
    async def action(db: Database) -> dict[str, Any] | None:
        rows = await db.fetch_all(
            "SELECT admission, source_contract_hash FROM dfc_workspace_reference"
            " WHERE id = %s",
            (reference_id,),
        )
        return dict(rows[0]) if rows else None

    return await _with_db(dsn, action)


async def _write(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    async def action(conn: Any) -> None:
        await conn.execute(sql, params)

    async def run(db: Database) -> None:
        async with db.transaction() as conn:
            await action(conn)

    await _with_db(dsn, run)


async def _row(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    async def run(db: Database) -> dict[str, Any] | None:
        return await scope.row(db, sql, params)

    return await _with_db(dsn, run)


async def _value(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> Any:
    async def run(db: Database) -> Any:
        return await scope.value(db, sql, params)

    return await _with_db(dsn, run)


async def _seed_space(dsn: str, workspace_id: str, category_id: str, *, shared: bool) -> None:
    """种一个 model 方向的业务空间与它唯一的业务分类（资产表的 category_id 非空）。"""
    stamp = timeutil.utcnow()
    await _write(
        dsn,
        "INSERT INTO dfc_workspace (id, name, direction, module_type, status, revision,"
        " created_by, created_at) VALUES (%s, %s, 'model', 'business', 'active', 1, 'system', %s)",
        (workspace_id, f"空间 {workspace_id}", stamp),
    )
    await _write(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, %s, 1, 'system', %s)",
        (category_id, workspace_id, "共享分类" if shared else "私有分类", shared, stamp),
    )


async def _set_shared(dsn: str, category_id: str, shared: bool) -> None:
    await _write(dsn, "UPDATE dfc_asset_classification SET shared = %s WHERE id = %s",
                 (shared, category_id))


def _snapshot(model_id: str, *, workspace_id: str, name: str, desc: str) -> dict[str, Any]:
    """published 快照的最小形状（真实发布由 gate 冻结；这里只保留投影要读的键）。

    刻意放 `samples`：共享投影必须剥掉样本（架构 `:176`「不含样本」）。
    """
    return {
        "schema_version": 1,
        "workspace_id": workspace_id,
        "asset_kind": "model",
        "asset_id": model_id,
        "version": VERSION,
        "source_draft_revision": 1,
        "header": {"name": name, "desc": desc},
        "nodes": [
            {
                "node_id": "snap_input",
                "node_type": "input",
                "title": "接入",
                "spec": {
                    "fields": [{"name": "order_id", "type": "string"}],
                    "samples": [{"order_id": "A-1"}],
                },
                "input_schema": {"fields": [{"name": "order_id", "type": "string"}]},
                "output_schema": {},
            },
            {
                "node_id": "snap_sink",
                "node_type": "output",
                "title": "写出",
                "spec": {"fields": [{"name": "order_id", "type": "string"}]},
                "input_schema": {},
                "output_schema": {"fields": [{"name": "order_id", "type": "string"}]},
            },
        ],
        "edges": [],
    }


async def _seed_model(
    dsn: str,
    model_id: str,
    *,
    workspace_id: str,
    category_id: str,
    name: str = "共享订单清洗",
    desc: str = "对外安全契约",
) -> str:
    """种一个已发布模型（头 + 已提升的版本行 + 资产快照），返回与建引用同口径的合约摘要。

    摘要不手算：取 `contract_service.contract_hash('model', …)`，与 `reference.py`
    建引用时写进 `source_contract_hash` 的是同一个函数——否则复验必然判「契约已变」。
    """
    stamp = timeutil.utcnow()
    await _write(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id, current_version, promoted_at)"
        " VALUES (%s, %s, %s, 1, 'published', 'system', %s, %s, %s, %s, %s, %s, %s)",
        (model_id, name, VERSION, desc, stamp, stamp, workspace_id, category_id, VERSION, stamp),
    )
    snapshot = _snapshot(model_id, workspace_id=workspace_id, name=name, desc=desc)
    snapshot_id = f"snap_{uuid.uuid4().hex[:12]}"
    await _write(
        dsn,
        "INSERT INTO dfc_asset_snapshot (snapshot_id, workspace_id, asset_kind, asset_id, kind,"
        " source_draft_revision, version, snapshot_json, content_hash, created_by, created_at)"
        " VALUES (%s, %s, 'model', %s, 'published', 1, %s, %s::jsonb, %s,"
        " (SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1), now())",
        (
            snapshot_id,
            workspace_id,
            model_id,
            VERSION,
            json.dumps(snapshot, ensure_ascii=False),
            # 快照内容哈希只需稳定，不是被断言的对象
            uuid.uuid4().hex,
        ),
    )
    await _write(
        dsn,
        "INSERT INTO dfc_model_version (model_id, version, status, owner, note, created_at,"
        " workspace_id, snapshot_id, promoted_at)"
        " VALUES (%s, %s, 'published', 'system', %s, %s, %s, %s, %s)",
        (model_id, VERSION, "对外发布", stamp, workspace_id, snapshot_id, stamp),
    )
    columns = ", ".join(contract_service.CONTRACT_FIELDS["model"])
    frozen = await _row(
        dsn,
        f"SELECT {columns} FROM dfc_model_version WHERE model_id = %s AND version = %s",
        (model_id, VERSION),
    )
    assert frozen is not None
    return contract_service.contract_hash("model", model_id, VERSION, frozen)


async def _seed_flow_release(dsn: str, workspace_id: str, model_id: str) -> None:
    """种消费方的冻结发布：唯一依赖边是 `nodes[0].model_ref = "<model>@<version>"`。

    执行侧 `execution._assert_references_usable` 只按这份快照解析依赖
    （`dfc/services/exec/execution.py:745`-`:786`），所以夹具必须真的种 `dfc_flow`
    + `dfc_flow_release`，不能只在内存里拼 dict。
    """
    stamp = timeutil.utcnow()
    await _write(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, draft_revision, owner, created_at,"
        " updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'released', %s, 1, 'system', %s, %s, %s, %s)",
        (FLOW_ID, "消费方流程", RELEASE, stamp, stamp, workspace_id, TARGET_CAT),
    )
    snapshot = {
        "schema_version": 1,
        "workspace_id": workspace_id,
        "asset_kind": "flow",
        "asset_id": FLOW_ID,
        "version": RELEASE,
        "nodes": [
            {
                "step_id": "s1",
                "model_ref": f"{model_id}@{VERSION}",
                "model_version": VERSION,
            }
        ],
        "edges": [],
    }
    await _write(
        dsn,
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
        " created_at, workspace_id) VALUES (%s, %s, 'released', 'system', %s, %s, %s)",
        (FLOW_ID, RELEASE, json.dumps(snapshot, ensure_ascii=False), stamp, workspace_id),
    )


async def _member(dsn: str, workspace_id: str, user_id: str,
                  actions: dict[str, list[str]] | None = None) -> None:
    await _write(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " VALUES (%s, %s, 'active', 1, %s, %s, %s::jsonb)",
        (workspace_id, user_id, user_id, timeutil.utcnow(),
         json.dumps(TARGET_ACTIONS if actions is None else actions)),
    )


async def _prepare(api: support.Api, dsn: str) -> tuple[str, dict[str, Any], str]:
    """种「源空间共享分类 + 已发布模型 + 消费方流程」，建一个只在目标空间的普通账号。

    返回 (普通用户 token, 普通用户身份, 源版本合约摘要, 管理员 token)。
    """
    await _seed_space(dsn, SOURCE_WS, SOURCE_CAT, shared=True)
    await _seed_space(dsn, TARGET_WS, TARGET_CAT, shared=False)
    frozen_hash = await _seed_model(dsn, MODEL_ID, workspace_id=SOURCE_WS,
                                    category_id=SOURCE_CAT)
    await _seed_flow_release(dsn, TARGET_WS, MODEL_ID)

    admin = await api.ready_token()
    created = await api.create_user(admin, NORMAL_ACCOUNT, password=NORMAL_PASSWORD)
    assert created.status == 201, created.raw
    user_id = str(created.data["id"])
    # 只有目标空间的成员身份：源空间刻意不加——这正是「非成员」的前提
    await _member(dsn, TARGET_WS, user_id)
    # 权限矩阵是进程内缓存，夹具直写成员行后必须显式失效（`perm.gate()` 只在修订号变化时重载）
    perm.gate().reset()
    token = await api.login_token(NORMAL_ACCOUNT, NORMAL_PASSWORD)
    return token, {"id": user_id, "account": NORMAL_ACCOUNT, "name": NORMAL_ACCOUNT,
                   "role": "normal"}, frozen_hash, admin


async def _create_reference(
    api: support.Api, token: str, *, model_id: str = MODEL_ID, version: str = VERSION
) -> support.Response:
    return await api.post(
        f"/workspaces/{TARGET_WS}/references",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={
            "target_module": "model",
            "source_workspace_id": SOURCE_WS,
            "source_asset_kind": "model",
            "source_asset_id": model_id,
            "source_version_id": version,
        },
    )


async def _assert_dependency_usable(dsn: str, user: dict[str, Any]) -> None:
    """跑执行侧真正调用的那条复验（`execution._assert_references_usable`，含事务）。"""

    async def action(db: Database) -> None:
        async with db.transaction() as conn:
            await execution_service._assert_references_usable(
                conn, {"flow_id": FLOW_ID, "release": RELEASE}, user
            )

    await _with_db(dsn, action)


def _reference_in_use(exc: ApiError) -> bool:
    return exc.err == REFERENCE_IN_USE


# --------------------------------------------------------------------------- #
# 1. 非成员凭分类共享拿到受控依赖；依赖可被执行消费，但不产生内部读取权
# --------------------------------------------------------------------------- #
async def _scenario_shared_dependency(api: support.Api, dsn: str) -> None:
    token, caller, frozen_hash, _admin = await _prepare(api, dsn)

    # 1.1 非成员建引用成功，准入来源记为「分类共享」而不是 SUPER。
    created = await _create_reference(api, token)
    assert created.status == 201, created.raw
    # 依据 docs/design/接口契约.md:1598（仅 published 模型/算子保留分类共享例外）：
    # 请求人不是源空间成员，唯一成立的准入就是 classification_shared。
    # 依据 docs/design/接口契约.md:1612-1613（响应 DTO 只含白名单字段）：
    # 准入来源与合约摘要仍落库、仍参与复验，但不随响应出站，只能查库断言。
    row = await _reference_row(dsn, created.data["reference_id"])
    assert row is not None, created.data
    assert row["admission"] == "classification_shared", row
    # 依据 docs/design/数织云DFC架构设计.md:178 + 未决项.md:42（不冒用 SUPER）：
    # 准入不得记成 super，依赖不是靠平台管理员身份借来的。
    assert row["admission"] != "super", row
    # 依据 docs/design/测试与验收.md:407：引用固定到「精确版本」且初始状态 active。
    assert created.data["source_version_id"] == VERSION
    assert created.data["state"] == "active"
    assert row["source_contract_hash"] == frozen_hash, row

    # 1.2 这条依赖能被执行消费：跑执行侧真正调用的复验函数。
    # 依据 docs/design/测试与验收.md:407「既有精确版本持久引用仍按执行合同可用」
    #      + docs/design/接口契约.md:1582「每次执行冻结都重验」。
    await _assert_dependency_usable(dsn, caller)

    # 1.3 消费依赖 ≠ 拿到内部读取权：源模型 detail 仍是 10 键契约投影。
    # 依据 docs/design/数织云DFC架构设计.md:176（只返 contract DTO，不含图/源码/spec/
    # 内部依赖/草稿/样本）与 docs/design/可观测性.md:259（不转换为内部读取权）。
    detail = await api.get(f"/models/{MODEL_ID}", token=token)
    assert detail.status == 200, detail.raw
    assert set(detail.data) == set(SHARED_MODEL_KEYS), sorted(detail.data)
    for leaked in ("nodes", "edges", "deps", "dependencies", "source_code", "code",
                   "draft_revision", "snapshot_id", "package_ref", "operation",
                   "publication_operation_id", "owner", "current_version"):
        assert leaked not in detail.data, f"受控依赖不得泄露内部资产字段 {leaked}"
    # 依据 架构设计.md:176「不含样本」：字段只保留 name/type/nullable
    for field in detail.data["input_spec"]["fields"] + detail.data["output_spec"]["fields"]:
        assert set(field) <= {"name", "type", "nullable"}, field

    # 1.4 源空间本身对非成员不可见（不产生浏览源空间的能力）。
    # 依据 docs/design/接口契约.md:1598「不产生浏览源空间、源 rows」。
    hidden = await api.get(f"/workspaces/{SOURCE_WS}", token=token)
    assert hidden.status == 404 and hidden.err == "workspace.not_found", hidden.raw


def test_shared_dependency_is_usable_without_internal_read(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_shared_dependency)


# --------------------------------------------------------------------------- #
# 2. 共享关闭：既有持久引用仍可用（不隐式失效），但内部读取权同时消失
# --------------------------------------------------------------------------- #
async def _scenario_share_off_keeps_reference(api: support.Api, dsn: str) -> None:
    token, caller, _, admin = await _prepare(api, dsn)
    created = await _create_reference(api, token)
    assert created.status == 201, created.raw

    await _set_shared(dsn, SOURCE_CAT, False)

    # 2.1 依据 docs/design/接口契约.md:1599 + docs/design/测试与验收.md:407：
    #     「share 关闭后既有精确版本持久引用仍按执行合同可用」——不随共享/成员变化隐式失效。
    await _assert_dependency_usable(dsn, caller)

    # 2.2 依据 docs/design/测试与验收.md:407 + docs/design/可观测性.md:259：
    #     「(可用)且不授内部读取权」——同一时刻 detail 必须回到 404。
    gone = await api.get(f"/models/{MODEL_ID}", token=token)
    assert gone.status == 404 and gone.err == "model.not_found", gone.raw

    # 2.3 依据 docs/design/接口契约.md:1598：共享例外只看「当前分类是否 shared」，
    #     关掉之后新的依赖不能再建（另一份未共享资产直接 403）。
    await _seed_model(dsn, "mdl_ctrl_other", workspace_id=SOURCE_WS,
                      category_id=SOURCE_CAT, name="未共享模型")
    denied = await _create_reference(api, token, model_id="mdl_ctrl_other")
    assert denied.status == 403 and denied.err == "auth.forbidden", denied.raw


def test_share_off_keeps_dependency_but_not_read_access(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_share_off_keeps_reference)


# --------------------------------------------------------------------------- #
# 3. 依赖失效：撤销后执行明确拒绝，且 super 不能绕过
# --------------------------------------------------------------------------- #
async def _scenario_revoked_dependency_is_fenced(api: support.Api, dsn: str) -> None:
    token, caller, _, admin = await _prepare(api, dsn)
    created = await _create_reference(api, token)
    assert created.status == 201, created.raw
    reference_id = str(created.data["reference_id"])

    revoked = await api.delete(
        f"/workspaces/{TARGET_WS}/references/{reference_id}",
        token=admin,
        headers={
            "If-Match": f'"workspace-reference-{created.data["revision"]}"',
            # 写接口统一要求重复提交标记（`common.bad_param`「这次提交缺少重复提交标记」）。
            "Idempotency-Key": str(uuid.uuid4()),
        },
    )
    assert revoked.status == 200, revoked.raw
    assert revoked.data["state"] == "revoked", revoked.data

    # 3.1 依据 docs/design/测试与验收.md:407「受控依赖不可用或安全校验失败明确拒绝，
    #     不绕过执行 fencing」+ docs/design/接口契约.md:1582（每次执行冻结都重验）：
    #     普通成员下一次执行消费被明确 409 拒绝。
    try:
        await _assert_dependency_usable(dsn, caller)
    except ApiError as exc:
        assert _reference_in_use(exc), f"期望 {REFERENCE_IN_USE}，实际 {exc.err}：{exc.message}"
    else:
        raise AssertionError("撤销后的依赖不得再被解析")

    # 3.2 依据 docs/design/接口契约.md:1602 + 架构设计.md:178（不冒用 SUPER）：
    #     同一复验换 super 身份也要拒绝——SUPER 给的是全局业务权，不是绕开依赖状态的通道。
    super_user = {"id": str((await _row(dsn, "SELECT id FROM dfc_user WHERE account = %s",
                                        (support.ADMIN_ACCOUNT,)))["id"]),
                  "account": support.ADMIN_ACCOUNT, "name": "管理员", "role": "super"}
    try:
        await _assert_dependency_usable(dsn, super_user)
    except ApiError as exc:
        assert _reference_in_use(exc), f"期望 {REFERENCE_IN_USE}，实际 {exc.err}：{exc.message}"
    else:
        raise AssertionError("SUPER 不得绕过已撤销的受控依赖")


def test_revoked_dependency_is_fenced_even_for_super(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_revoked_dependency_is_fenced)
