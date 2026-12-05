"""跨空间引用的冻结期复验（task-87 / D-207 缺口 B；task-108 按 A13/P1 口径重校）。

`docs/design/接口契约.md:1596` 与 `docs/design/数织云DFC架构设计.md:178` 自 2026-12-05 起
改为「资源共享」口径（`docs/impl/design-sync-20261205.md`、`dfc/services/workspace/guard.py`
头注释 A13/P1）：冻结期复验只要求

1. 调用者对**本（目标）空间**有目标模块的动作（`target_module` + `target_action`；
   不传时退化为「是本空间 active 成员」）；
2. 引用行 `state='active'`（撤销即 409）；
3. 源空间、源资产**未删除**（归档不算删除，不撤销既有引用）；
4. 源版本仍在，且内容与建引用时固化的 `source_contract_hash` 一致。

不再回查源空间成员、也不再要求对源模块的 read —— 旧口径的「两侧成员」断言在本文件里
已按新口径反转；判据的细粒度覆盖另有 `tests/unit/test_workspace_reference_guard_a13.py`。

本文件验证两件事：

1. **判据本身**（`dfc/services/workspace/guard.py`）：无引用放行、没有引用行跳过、
   撤销 409、源空间/源资产删除 409、源版本缺失与契约漂移 409、源空间归档放行、
   调用者非源成员放行、目标空间缺动作 403、super 不绕过引用状态、未知资产类跳过；
2. **三条冻结路径真的接上了它**（模型发布、流程发布冻结、执行冻结），并且失败发生在
   **写任何冻结产物之前**：用会抛错的替身替换 guard，再断言 `dfc_flow_release`、
   `dfc_execution`、`dfc_build_intent` / `dfc_model_version` 里没有半成品行。

为什么不用 HTTP：三条路径的 HTTP 入口在此之前还有幂等键、发布门禁等一堆前置，本文件要
盯的是「服务函数内 guard 的位置」。真实 HTTP 的端到端形态由 `test_flow_api.py` /
`test_publication_api.py` 覆盖；那两个文件在 guard 接线后必须仍全绿（无引用时照常成功）。
"""

from __future__ import annotations

import json
from typing import Any

import support
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.exec import execution as execution_service
from dfc.services.flow import flow as flow_service
from dfc.services.model import publish as model_publish
from dfc.services.release import release as release_service
from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import guard as reference_guard
from dfc.services.workspace import scope
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database

ADMIN_ACCOUNT = support.ADMIN_ACCOUNT

#: 假想的非成员账号 id：成员表没有它的行，用来验证「super 也必须先是成员」
OUTSIDER_ID = "usr_guard_outsider"

SOURCE_WS = "ws_guard_src"
TARGET_WS = "ws_guard_dst"
REF_ID = "wref_guard_1"
MODEL_ID = "mdl_guard_ref"
ASSET_MODEL = "mdl_guard_asset"
FLOW_ID = "flow_guard"

#: 画布上钉住的用户算子（非内置 → 发布冻结会把它记成 `(operator, OP_GUARD)` 引用）
OP_GUARD = "op_guard_pinned"

#: 夹具写入的声明都是 {"fields": []}（合法空声明），摘要取服务层同一函数、不手算。
#: D-263：发布期要求算子 IO 摘要已确认；历史 NULL 的 fail-closed 由
#: tests/integration/test_build_operator_io_digest.py 覆盖。
EMPTY_IO_SHA = operator_service._io_schema_hash({"fields": []}, {"fields": []})

#: guard 的对外文案（中文、说清为什么+怎么办，不带字段名与错误码）
REVOKED_MESSAGE = "该引用指向的源资产授权已被撤销，不能用于新的构建、发布或执行；请重新建立引用或改为使用本空间的资产"


# ----------------------------------------------------------------------
# 连接与种子
# ----------------------------------------------------------------------


async def _open(dsn: str) -> Database:
    db = Database(dsn, name="dfc-test-wref-guard", min_size=1, max_size=2)
    await db.open()
    return db


async def _with_db(dsn: str, action: Any) -> Any:
    db = await _open(dsn)
    try:
        return await action(db)
    finally:
        await db.close()


async def _write(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    async def action(db: Database) -> None:
        async with db.transaction() as conn:
            await conn.execute(sql, params)

    await _with_db(dsn, action)


async def _value(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> Any:
    async def action(db: Database) -> Any:
        return await scope.value(db, sql, params)

    return await _with_db(dsn, action)


async def _row(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    async def action(db: Database) -> dict[str, Any] | None:
        return await scope.row(db, sql, params)

    return await _with_db(dsn, action)


async def _count(dsn: str, table: str, where: str = "", params: tuple[Any, ...] = ()) -> int:
    sql = f"SELECT count(*) FROM {table}"
    if where:
        sql += f" WHERE {where}"
    return int(await _value(dsn, sql, params) or 0)


async def _admin_id(dsn: str) -> str:
    return str(await _value(dsn, "SELECT id FROM dfc_user WHERE account = %s", (ADMIN_ACCOUNT,)))


async def _workspace(
    dsn: str, workspace_id: str, *, status: str = "active", name: str | None = None
) -> None:
    await _write(
        dsn,
        "INSERT INTO dfc_workspace (id, name, direction, module_type, status, revision,"
        " created_by, created_at) VALUES (%s, %s, 'model', 'business', %s, 1, 'system', %s)",
        (workspace_id, name or workspace_id, status, timeutil.utcnow()),
    )
    # 资产表的 `category_id` 非空，空间没有默认分类：夹具按空间自带一条分类。
    await _write(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, '夹具分类', false, 1, 'system', %s)",
        (_category_id(workspace_id), workspace_id, timeutil.utcnow()),
    )


def _category_id(workspace_id: str) -> str:
    return f"{workspace_id}_cat"


async def _seed_source_asset(
    dsn: str, *, asset_id: str = ASSET_MODEL, deleted: bool = False, version: str = "v1"
) -> str:
    """种源空间的模型资产头 + 版本行，返回按服务层同一函数算出的合约摘要。

    A13/P1 的复验除了引用状态与目标空间权限，还核对「源空间/源资产未删除、源版本仍在、
    版本内容与建引用时固化的 `source_contract_hash` 一致」
    （`dfc/services/workspace/guard.py` 的 `_assert_source_alive` / `_assert_contract_matches`）。
    因此夹具必须真的种出资产与版本；摘要不手算，直接取 `contract_service.contract_hash`。
    """
    stamp = timeutil.utcnow()
    await _write(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id, current_version, deleted_at)"
        " VALUES (%s, %s, %s, 1, 'published', 'system', '守卫源模型', %s, %s, %s, %s, %s, %s)",
        (
            asset_id,
            f"守卫源模型-{asset_id}",
            version,
            stamp,
            stamp,
            SOURCE_WS,
            _category_id(SOURCE_WS),
            version,
            stamp if deleted else None,
        ),
    )
    if deleted:
        return ""
    await _write(
        dsn,
        "INSERT INTO dfc_model_version (model_id, version, status, owner, created_at, workspace_id)"
        " VALUES (%s, %s, 'published', 'system', %s, %s)",
        (asset_id, version, stamp, SOURCE_WS),
    )
    columns = ", ".join(contract_service.CONTRACT_FIELDS["model"])
    frozen = await _row(
        dsn,
        f"SELECT {columns} FROM dfc_model_version WHERE model_id = %s AND version = %s",
        (asset_id, version),
    )
    assert frozen is not None
    return contract_service.contract_hash("model", asset_id, version, frozen)


#: 成员默认拿到的模块动作：读 + 用（引用复验要的是源资产 read、目标侧成员身份）。
_MEMBER_ACTIONS = {"model": ["read", "use"], "operator": ["read", "use"]}


async def _member(
    dsn: str,
    workspace_id: str,
    user_id: str,
    *,
    status: str = "active",
    actions: dict[str, list[str]] | None = None,
) -> None:
    await _write(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, module_actions)"
        " VALUES (%s, %s, %s, 1, %s, %s, %s::jsonb)",
        (
            workspace_id,
            user_id,
            status,
            user_id,
            timeutil.utcnow(),
            json.dumps(_MEMBER_ACTIONS if actions is None else actions),
        ),
    )


async def _reference(
    dsn: str,
    *,
    state: str = "active",
    source: str = SOURCE_WS,
    target: str = TARGET_WS,
    kind: str = "model",
    asset_id: str = ASSET_MODEL,
    version_id: str = "v1",
    contract_hash: str | None = None,
) -> None:
    """插一条引用行。`contract_hash` 传源版本的真摘要（A13 起要核契约兼容）；撤销路径不看它。"""
    await _write(
        dsn,
        "INSERT INTO dfc_workspace_reference"
        " (id, target_workspace_id, source_workspace_id, source_asset_kind, source_asset_id,"
        "  source_version_id, admission, source_contract_hash, state, revision, created_by,"
        "  created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, 'source_member', %s, %s, 1, 'system', %s)",
        (
            REF_ID,
            target,
            source,
            kind,
            asset_id,
            version_id,
            contract_hash or "a" * 64,
            state,
            timeutil.utcnow(),
        ),
    )


def _user(user_id: str, role: str = "super") -> dict[str, Any]:
    """调用者身份。`role` 决定权限位（`perm.can` 只看 role_key），成员关系只看 `id`。"""
    return {"id": user_id, "account": ADMIN_ACCOUNT, "name": "守卫测试账号", "role": role}


async def _prepare(
    dsn: str,
    *,
    source_status: str = "active",
    ref_state: str = "active",
    member_source: bool = True,
    member_target: bool = True,
    role: str = "normal",
    caller_id: str | None = None,
    with_reference: bool = True,
    with_asset: bool = True,
    asset_deleted: bool = False,
    module_actions: dict[str, list[str]] | None = None,
) -> tuple[str, dict[str, Any]]:
    """种两个业务空间（源 + 目标）、源资产、成员关系与一条引用，返回 (admin_id, 调用者)。"""
    await _workspace(dsn, SOURCE_WS, status=source_status, name="源空间")
    await _workspace(dsn, TARGET_WS, name="目标空间")
    admin_id = await _admin_id(dsn)
    caller = caller_id or admin_id
    if member_source:
        await _member(dsn, SOURCE_WS, caller, actions=module_actions)
    if member_target:
        await _member(dsn, TARGET_WS, caller, actions=module_actions)
    frozen = ""
    if with_asset:
        frozen = await _seed_source_asset(dsn, deleted=asset_deleted)
    if with_reference:
        # 引用固定源资产 + 精确版本 + 合约摘要：摘要与源版本行一致时才是「兼容」的引用。
        await _reference(dsn, state=ref_state, contract_hash=frozen)
    # 权限快照是进程级缓存、只在修订号变化时重载；夹具直接写成员行，必须显式失效，
    # 否则 `perm.assert_space` 会拿着上一个用例的成员动作判定（本文件会断言动作门禁）。
    perm.gate().reset()
    return admin_id, _user(caller, role)


async def _expect_api_error(awaitable: Any, err: str) -> ApiError:
    try:
        await awaitable
    except ApiError as exc:
        assert exc.err == err, f"期望 {err}，实际 {exc.err}：{exc.message}"
        return exc
    raise AssertionError(f"期望 ApiError({err})，但调用成功了")


# ----------------------------------------------------------------------
# 一、判据本身
# ----------------------------------------------------------------------


async def _case_no_usage_passes(dsn: str) -> None:
    _, user = await _prepare(dsn)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        # 空列表与 None 都是「本次冻结没有用到任何跨空间资产」
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [])
        await reference_guard.assert_references_usable(db, user, TARGET_WS, None)
        await reference_guard.assert_references_usable(db, user, None, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_usage_without_reference_row_passes(dsn: str) -> None:
    """本空间资产（没有引用行）不需要任何成员/权限校验。"""
    _, user = await _prepare(dsn, with_reference=False)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_active_reference_with_members_passes(dsn: str) -> None:
    _, user = await _prepare(dsn)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        # normal 角色按内置矩阵对 model.read 有权限，两侧成员 active → 放行
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_revoked_reference_is_rejected(dsn: str) -> None:
    _, user = await _prepare(dsn, ref_state="revoked")
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        with_db = reference_guard.assert_references_usable(
            db, user, TARGET_WS, [("model", ASSET_MODEL)]
        )
        exc = await _expect_api_error(with_db, "workspace.reference_in_use")
        assert "已被撤销" in exc.message
    finally:
        await db.close()


async def _case_archived_source_workspace_is_usable(dsn: str) -> None:
    """源空间**归档**不撤销既有引用（设计 `:178`、可观测性 `:248`）：复验只看 `deleted_at`。"""
    _, user = await _prepare(dsn, source_status="archived")
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_deleted_source_workspace_is_rejected(dsn: str) -> None:
    """源空间已删除 → 409（源侧唯一的「消失」判据）。"""
    _, user = await _prepare(dsn)
    await _write(
        dsn,
        "UPDATE dfc_workspace SET deleted_at = %s WHERE id = %s",
        (timeutil.utcnow(), SOURCE_WS),
    )
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "workspace.reference_in_use",
        )
        assert "源业务空间已被删除" in exc.message
    finally:
        await db.close()


async def _case_deleted_source_asset_is_rejected(dsn: str) -> None:
    """源资产自身已删除 → 409。"""
    _, user = await _prepare(dsn, asset_deleted=True)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "workspace.reference_in_use",
        )
        assert "源资产已被删除" in exc.message
    finally:
        await db.close()


async def _case_source_version_gone_is_rejected(dsn: str) -> None:
    """源版本行被删（资产头还在）→ 409：引用固化的版本不可再解析。"""
    _, user = await _prepare(dsn)
    await _write(dsn, "DELETE FROM dfc_model_version WHERE model_id = %s", (ASSET_MODEL,))
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "workspace.reference_in_use",
        )
        assert "源版本已不存在" in exc.message
    finally:
        await db.close()


async def _case_contract_drift_is_rejected(dsn: str) -> None:
    """版本内容变了（合约摘要不再匹配）→ 409：引用只对建引用时的那份内容有效。"""
    _, user = await _prepare(dsn)
    await _write(
        dsn,
        "UPDATE dfc_model_version SET package_ref = %s WHERE model_id = %s",
        ("pkg:drifted", ASSET_MODEL),
    )
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "workspace.reference_in_use",
        )
        assert "契约不兼容" in exc.message
    finally:
        await db.close()


async def _case_missing_target_membership_is_forbidden(dsn: str) -> None:
    _, user = await _prepare(dsn, member_target=False)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "auth.forbidden",
        )
        assert "不是该业务空间的成员" in exc.message
    finally:
        await db.close()


async def _case_missing_source_membership_is_usable(dsn: str) -> None:
    """A13：冻结期**不再回查源空间成员**，调用者只加入目标空间即可用该引用。"""
    _, user = await _prepare(dsn, member_source=False)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_member_without_target_action_is_forbidden(dsn: str) -> None:
    """声明了消费模块时按**目标空间动作**判定：成员动作里没有 model.publish → 403。"""
    _, user = await _prepare(dsn, module_actions={"model": ["read", "use"]})
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(
                db,
                user,
                TARGET_WS,
                [("model", ASSET_MODEL)],
                target_module="model",
                target_action="publish",
            ),
            "auth.forbidden",
        )
        assert "动作权限" in exc.message
        assert exc.data.get("module_id") == "model"
        assert exc.data.get("action") == "publish"
    finally:
        await db.close()


async def _case_target_action_granted_passes(dsn: str) -> None:
    """同一份引用，成员动作给了 model.publish → 放行（判定的是动作而不是通用读）。"""
    _, user = await _prepare(dsn, module_actions={"model": ["read", "publish"]})
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        await reference_guard.assert_references_usable(
            db,
            user,
            TARGET_WS,
            [("model", ASSET_MODEL)],
            target_module="model",
            target_action="publish",
        )
    finally:
        await db.close()


async def _case_super_is_global_member(dsn: str) -> None:
    """super 按平台身份全局放行成员校验（`scope.assert_member` 的既有口径），但仍要过引用状态。"""
    _, user = await _prepare(
        dsn,
        role="super",
        member_source=False,
        member_target=False,
        caller_id=OUTSIDER_ID,
    )
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        await reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)])
    finally:
        await db.close()


async def _case_super_cannot_bypass_revoked_reference(dsn: str) -> None:
    """super 的全局身份不豁免引用状态：引用撤销后照样 409。"""
    _, user = await _prepare(
        dsn,
        role="super",
        ref_state="revoked",
        member_source=False,
        member_target=False,
        caller_id=OUTSIDER_ID,
    )
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        exc = await _expect_api_error(
            reference_guard.assert_references_usable(db, user, TARGET_WS, [("model", ASSET_MODEL)]),
            "workspace.reference_in_use",
        )
        assert "已被撤销" in exc.message
    finally:
        await db.close()


async def _case_unknown_asset_kind_is_skipped(dsn: str) -> None:
    _, user = await _prepare(dsn, with_reference=False)
    db = await _open(dsn)
    try:
        await perm.gate().ensure_fresh(db)
        # 没有 read 权限映射的资产类不参与校验（guard 只认 ASSET_READ_PERMS 里的类）
        await reference_guard.assert_references_usable(
            db, user, TARGET_WS, [("bogus_kind", "x1"), "not-a-usage"]
        )
    finally:
        await db.close()


# ----------------------------------------------------------------------
# 二、三条冻结路径的接线（失败必须发生在写冻结产物之前）
# ----------------------------------------------------------------------


async def _seed_flow_row(
    dsn: str,
    *,
    status: str = "draft",
    release: str | None = None,
    promoted_at: Any = None,
    publication_operation_id: str | None = None,
) -> None:
    now = timeutil.fmt()
    await _write(
        dsn,
        "INSERT INTO dfc_flow"
        " (id, name, status, release, draft_revision, cron, retention_age_min,"
        "  retention_bytes_gb, max_chain, owner, created_at, updated_at, workspace_id,"
        "  category_id, promoted_at, publication_operation_id)"
        " VALUES (%s, %s, %s, %s, 1, '0 2 * * *', 30, 30, 5, %s, %s, %s, %s, %s, %s, %s)",
        (
            FLOW_ID,
            "守卫流程",
            status,
            release,
            ADMIN_ACCOUNT,
            now,
            now,
            TARGET_WS,
            _category_id(TARGET_WS),
            promoted_at,
            publication_operation_id,
        ),
    )


def _guard_snapshot() -> dict[str, Any]:
    return {
        "run_id": "run_guard",
        "nodes": [
            {"step_id": "s1", "name": "读订单", "kind": "extract", "read": {"ds_id": "ds_guard"}},
            {"step_id": "s2", "name": "宽表", "kind": "transform", "model_ref": "mdl_guard_asset@v1"},
        ],
        "edges": [],
    }


async def _case_flow_freeze_calls_guard_before_writing(dsn: str, monkeypatch: Any) -> None:
    await _workspace(dsn, TARGET_WS, name="目标空间")
    await _seed_flow_row(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)

    async def _ok_draft(conn: Any, head: Any, draft: Any) -> dict[str, Any]:
        return {"ok": True, "checks": []}

    async def _fake_snapshot(conn: Any, head: Any, draft: Any, release: str) -> dict[str, Any]:
        return _guard_snapshot()

    calls: list[tuple[Any, list[tuple[str, str]], Any]] = []

    async def _fake_guard(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        calls.append((caller.get("id"), reference_guard._collect(usages), target, kw))
        raise ApiError("workspace.reference_in_use", REVOKED_MESSAGE)

    monkeypatch.setattr(flow_service, "check_draft", _ok_draft)
    monkeypatch.setattr(release_service, "_build_snapshot", _fake_snapshot)
    monkeypatch.setattr(reference_guard, "assert_references_usable", _fake_guard)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            exc = await _expect_api_error(
                release_service.request_release(
                    conn, user, FLOW_ID, {"expected_draft_revision": 1}
                ),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert "已被撤销" in exc.message
    # 接线证据：guard 收到的目标空间与本次快照实际用到的资产
    assert len(calls) == 1
    assert calls[0][0] == admin_id
    assert calls[0][2] == TARGET_WS
    assert set(calls[0][1]) == {("model", "mdl_guard_asset"), ("datasource", "ds_guard")}
    # A13：发布冻结必须按自己空间的动作判定，而不是「通用可读」
    assert calls[0][3] == {"target_module": "flow", "target_action": "publish"}
    # 失败发生在写之前：没有半条 release 行
    assert await _count(dsn, "dfc_flow_release", "flow_id = %s", (FLOW_ID,)) == 0


async def _case_flow_freeze_without_reference_succeeds(dsn: str, monkeypatch: Any) -> None:
    """反向用例：本空间资产没有引用行时，冻结照常成功（guard 是空操作）。"""
    await _workspace(dsn, TARGET_WS, name="目标空间")
    await _seed_flow_row(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)

    async def _ok_draft(conn: Any, head: Any, draft: Any) -> dict[str, Any]:
        return {"ok": True, "checks": []}

    async def _fake_snapshot(conn: Any, head: Any, draft: Any, release: str) -> dict[str, Any]:
        return _guard_snapshot()

    monkeypatch.setattr(flow_service, "check_draft", _ok_draft)
    monkeypatch.setattr(release_service, "_build_snapshot", _fake_snapshot)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            status, data = await release_service.request_release(
                conn, user, FLOW_ID, {"expected_draft_revision": 1}
            )
    finally:
        await db.close()

    assert status == 200
    assert data["release"] == "v1"
    assert await _count(dsn, "dfc_flow_release", "flow_id = %s", (FLOW_ID,)) == 1


async def _seed_published_flow(dsn: str) -> None:
    """种一条已 promote 的线上指针 + 同版本的 completed 发布操作（request_run 的前置）。"""
    now = timeutil.fmt()
    await _workspace(dsn, TARGET_WS, name="目标空间")
    await _seed_flow_row(
        dsn,
        status="published",
        release="v1",
        promoted_at=now,
        publication_operation_id="pop_guard",
    )
    admin_id = await _admin_id(dsn)
    # 发布操作先落库：`dfc_flow_release.publication_operation_id` 有外键指向它
    await _write(
        dsn,
        "INSERT INTO dfc_publication_operation"
        " (id, workspace_id, asset_kind, asset_id, version, requested_by, frozen_draft_revision,"
        "  content_hash, settings_snapshot_json, candidate_nodes_json, phase, created_at, updated_at)"
        " VALUES (%s, %s, 'flow', %s, 'v1', %s, 1, %s, %s, %s, 'completed', %s, %s)",
        (
            "pop_guard",
            TARGET_WS,
            FLOW_ID,
            admin_id,
            "hash-guard",
            json.dumps({}, ensure_ascii=False),
            json.dumps([], ensure_ascii=False),
            timeutil.utcnow(),
            timeutil.utcnow(),
        ),
    )
    await _write(
        dsn,
        "INSERT INTO dfc_flow_release"
        " (flow_id, release, status, owner, snapshot_json, created_at, note, workspace_id,"
        "  promoted_at, publication_operation_id)"
        " VALUES (%s, 'v1', 'running', %s, %s, %s, NULL, %s, %s, 'pop_guard')",
        (
            FLOW_ID,
            ADMIN_ACCOUNT,
            json.dumps(_guard_snapshot(), ensure_ascii=False),
            timeutil.utcnow(),
            TARGET_WS,
            timeutil.utcnow(),
        ),
    )


async def _case_run_calls_guard_before_writing(dsn: str, monkeypatch: Any) -> None:
    await _seed_published_flow(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)
    calls: list[Any] = []

    async def _fake_guard(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        calls.append((target, reference_guard._collect(usages), kw))
        raise ApiError("workspace.reference_in_use", REVOKED_MESSAGE)

    monkeypatch.setattr(reference_guard, "assert_references_usable", _fake_guard)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                release_service.request_run(conn, user, FLOW_ID),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert len(calls) == 1
    assert calls[0][0] == TARGET_WS
    assert set(calls[0][1]) == {("model", "mdl_guard_asset"), ("datasource", "ds_guard")}
    # A13：执行冻结要的是本空间 flow/use
    assert calls[0][2] == {"target_module": "flow", "target_action": "use"}
    # 失败发生在写之前：没有执行行，也没有步骤行
    assert await _count(dsn, "dfc_execution", "flow_id = %s", (FLOW_ID,)) == 0
    assert await _count(dsn, "dfc_exec_step") == 0


async def _case_run_without_reference_succeeds(dsn: str, monkeypatch: Any) -> None:
    """反向用例：没有引用行时执行冻结照常成功。"""
    await _seed_published_flow(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            status, data = await release_service.request_run(conn, user, FLOW_ID)
    finally:
        await db.close()

    assert status == 201
    assert data["flow_id"] == FLOW_ID
    assert await _count(dsn, "dfc_execution", "flow_id = %s", (FLOW_ID,)) == 1
    assert await _count(dsn, "dfc_exec_step") == 2


async def _case_model_publish_calls_guard_before_writing(dsn: str, monkeypatch: Any) -> None:
    await _workspace(dsn, TARGET_WS, name="目标空间")
    now = timeutil.fmt()
    await _write(
        dsn,
        "INSERT INTO dfc_model"
        " (id, name, version, draft_revision, status, owner, created_at, updated_at, workspace_id,"
        "  category_id)"
        " VALUES (%s, %s, 'v1', 1, 'draft', %s, %s, %s, %s, %s)",
        (MODEL_ID, "守卫模型", ADMIN_ACCOUNT, now, now, TARGET_WS, _category_id(TARGET_WS)),
    )
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)
    calls: list[Any] = []

    async def _fake_guard(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        calls.append((target, reference_guard._collect(usages), kw))
        raise ApiError("workspace.reference_in_use", REVOKED_MESSAGE)

    async def _fake_frozen(one: Any, nodes: Any) -> list[dict[str, Any]]:
        return [{"op": "op_guard_pinned", "version": "v1", "code_sha256": "sha-guard"}]

    monkeypatch.setattr(model_publish, "_canvas_problem", lambda nodes, edges: None)
    monkeypatch.setattr(model_publish, "_frozen_candidates", _fake_frozen)
    monkeypatch.setattr(reference_guard, "assert_references_usable", _fake_guard)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                model_publish.request_publish(
                    conn, user, MODEL_ID, {"expected_draft_revision": 1}
                ),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert len(calls) == 1
    assert calls[0][0] == TARGET_WS
    assert calls[0][1] == [("operator", "op_guard_pinned")]
    # A13：模型发布冻结要的是本空间 model/publish
    assert calls[0][2] == {"target_module": "model", "target_action": "publish"}
    # 失败发生在写之前：没有受理记录、没有 building 版本行
    assert await _count(dsn, "dfc_build_intent", "model_id = %s", (MODEL_ID,)) == 0
    assert await _count(dsn, "dfc_model_version", "model_id = %s", (MODEL_ID,)) == 0


async def _seed_operator(dsn: str, op: str, *, version: int = 1, status: str = "published") -> None:
    """种一个用户算子 + 一个版本（`_frozen_candidates` 只认 `status='published'`）。"""
    admin_id = await _admin_id(dsn)
    stamp = timeutil.fmt()
    await _write(
        dsn,
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, category_id)"
        " VALUES (%s, %s, '守卫算子', %s, %s, %s, %s)",
        (op, admin_id, version, stamp, TARGET_WS, _category_id(TARGET_WS)),
    )
    await _write(
        dsn,
        "INSERT INTO dfc_operator_version"
        # 0090 起 input_schema/output_schema 无 DEFAULT，夹具显式给三列
        #（显式 {"fields": []} 是合法空声明；摘要由服务层同一函数算出、不手算）。
        # D-263：发布期要求算子 IO 摘要已确认；历史 NULL 的 fail-closed 由
        # tests/integration/test_build_operator_io_digest.py 覆盖。
        " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
        "  test_report, created_at, input_schema, output_schema, io_schema_sha256)"
        " VALUES (%s, %s, 'value', 'one_to_one', '{}', '', '', 'sha-guard', %s,"
        "         '{\"reports\": {}}'::jsonb, %s,"
        "         '{\"fields\": []}'::jsonb, '{\"fields\": []}'::jsonb, %s)",
        (op, version, status, stamp, EMPTY_IO_SHA),
    )


async def _seed_model_canvas(dsn: str, *, model_id: str = MODEL_ID, op: str = OP_GUARD) -> None:
    """种一个最小可发布画布（`tests/support.py:publish_nodes/publish_edges`，算子钉住 `op@v1`）。"""
    nodes = support.publish_nodes("p", operator_spec={"operator_ref": {"op": op, "version": 1}})
    edges = support.publish_edges("p")
    stamp = timeutil.fmt()
    await _write(
        dsn,
        "INSERT INTO dfc_model"
        " (id, name, version, draft_revision, status, owner, created_at, updated_at, workspace_id,"
        "  category_id)"
        " VALUES (%s, '守卫模型', 'v1', 1, 'draft', %s, %s, %s, %s, %s)",
        (model_id, ADMIN_ACCOUNT, stamp, stamp, TARGET_WS, _category_id(TARGET_WS)),
    )
    for node in nodes:
        await _write(
            dsn,
            "INSERT INTO dfc_model_node"
            " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                node["id"],
                node["type"],
                node["title"],
                node["sub"],
                node["x"],
                node["y"],
                node["w"],
                node["h"],
                json.dumps(node["spec"], ensure_ascii=False),
            ),
        )
    for edge in edges:
        await _write(
            dsn,
            "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
            " VALUES (%s, %s, %s, %s, %s)",
            (model_id, edge["id"], edge["from"], edge["to"], edge["label"]),
        )


async def _case_model_publish_without_reference_succeeds(
    dsn: str, monkeypatch: Any
) -> None:
    """无引用时模型发布照常落地：真 guard 看得到算子引用，但库上没有引用行 → 不拦。"""
    await _workspace(dsn, TARGET_WS, name="目标空间")
    await _seed_operator(dsn, OP_GUARD)
    await _seed_model_canvas(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)

    seen: list[Any] = []
    real = reference_guard.assert_references_usable

    async def _recording(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        seen.append((target, reference_guard._collect(usages), kw))
        await real(db, caller, target, usages, **kw)

    monkeypatch.setattr(reference_guard, "assert_references_usable", _recording)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            status, data = await model_publish.request_publish(
                conn, user, MODEL_ID, {"expected_draft_revision": 1}
            )
    finally:
        await db.close()

    assert status == 200
    assert data["build_status"] == "building"
    assert data["version"] == "v2", "受理后的版本号按 dfc_model.version 递增"
    # guard 确实被调用、且带上了画布上钉住的算子；没有引用行 → 放行
    expected_kw = {"target_module": "model", "target_action": "publish"}
    assert seen == [(TARGET_WS, [("operator", OP_GUARD)], expected_kw)]
    assert await _count(dsn, "dfc_build_intent", "model_id = %s", (MODEL_ID,)) == 1
    assert (
        await _count(dsn, "dfc_model_version", "model_id = %s AND status = 'building'", (MODEL_ID,))
        == 1
    )


# ----------------------------------------------------------------------
# 四、执行侧三条新入口：重试 / 补数 / 重算
# ----------------------------------------------------------------------
#
# `dfc/services/exec/execution.py:_create_execution` 是「复制一条执行」的公共出口，
# 重试 / 补数 / 重算都从它写 `dfc_execution`/`dfc_exec_step`，引用复验就钉在它写之前。
# 三条入口的判据并不相同：重试与补数复制全部 step（→ 用整份快照的边），重算只解析选中
# step 的下游闭包（→ 只验闭包内的边）。


async def _seed_run(dsn: str) -> tuple[str, dict[str, Any]]:
    """用真实 `request_run` 种一条已受理执行：s1 extract 读 ds_guard，s2 transform 用模型。"""
    await _seed_published_flow(dsn)
    admin_id = await _admin_id(dsn)
    user = _user(admin_id)
    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            status, data = await release_service.request_run(conn, user, FLOW_ID)
    finally:
        await db.close()
    assert status == 201, f"种执行失败：HTTP {status}"
    return str(data["id"]), user


async def _seed_source_plan(dsn: str, execution_id: str, *, step_id: str = "s1") -> None:
    """给 step 补一条冻结读取计划，并显式声明补数能力（`backfill_execution` 的前置）。"""
    await _write(
        dsn,
        "INSERT INTO dfc_source_plan"
        " (execution_id, step_id, plan_id, source_identity, read_spec, source_version,"
        "  manifest, format_version, encoding_version, plan_hash, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, NULL, 'dfc-plan-v1', 'pickle5-v1', %s, %s)",
        (
            execution_id,
            step_id,
            f"plan_guard_{step_id}",
            json.dumps({"ds_id": "ds_guard"}, ensure_ascii=False),
            json.dumps(
                {"ds_id": "ds_guard", "backfill_capability": {"time_type": "datetime"}},
                ensure_ascii=False,
            ),
            json.dumps({"version": "v1"}, ensure_ascii=False),
            "hash-guard",
            timeutil.utcnow(),
        ),
    )


async def _seed_revoked_reference(
    dsn: str, *, kind: str = "model", asset_id: str = ASSET_MODEL
) -> dict[str, Any]:
    """在已种好的目标空间旁补：源空间、调用者的两侧成员、一条**已撤销**引用。"""
    await _workspace(dsn, SOURCE_WS, name="源空间")
    admin_id = await _admin_id(dsn)
    await _member(dsn, SOURCE_WS, admin_id)
    await _member(dsn, TARGET_WS, admin_id)
    await _reference(dsn, state="revoked", kind=kind, asset_id=asset_id)
    perm.gate().reset()
    return _user(admin_id)


async def _set_execution_status(dsn: str, execution_id: str, status: str) -> None:
    await _write(dsn, "UPDATE dfc_execution SET status = %s WHERE id = %s", (status, execution_id))


async def _set_step_status(dsn: str, execution_id: str, step_id: str, status: str) -> None:
    await _write(
        dsn,
        "UPDATE dfc_exec_step SET status = %s WHERE execution_id = %s AND step_id = %s",
        (status, execution_id, step_id),
    )


async def _case_retry_rejects_revoked_reference(dsn: str) -> None:
    """重试：引用已撤销 → 409，且没有新建执行/步骤行。"""
    execution_id, _ = await _seed_run(dsn)
    await _set_execution_status(dsn, execution_id, "failed")
    user = await _seed_revoked_reference(dsn)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                execution_service.retry_execution(conn, user, execution_id),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    # 失败发生在写之前：只有种下的那一条执行与它的 2 个 step
    assert await _count(dsn, "dfc_execution") == 1
    assert await _count(dsn, "dfc_exec_step", "execution_id = %s", (execution_id,)) == 2


async def _case_backfill_rejects_revoked_reference(dsn: str) -> None:
    """补数：引用已撤销 → 409，且没有新建执行行。"""
    execution_id, _ = await _seed_run(dsn)
    await _seed_source_plan(dsn, execution_id)
    user = await _seed_revoked_reference(dsn)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                execution_service.backfill_execution(
                    conn,
                    user,
                    execution_id,
                    from_value="2026-11-01T00:00:00+00:00",
                    to_value="2026-11-02T00:00:00+00:00",
                ),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert await _count(dsn, "dfc_execution") == 1


async def _case_rerun_rejects_revoked_reference(dsn: str) -> None:
    """重算：闭包内的数据源引用已撤销 → 409，且没有新建执行行。"""
    execution_id, _ = await _seed_run(dsn)
    await _set_step_status(dsn, execution_id, "s1", "failed")
    # s1 只读 ds_guard：撤销的正是这条边，故引用类型取 datasource
    user = await _seed_revoked_reference(dsn, kind="datasource", asset_id="ds_guard")

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                execution_service.rerun_step(conn, user, execution_id, "s1"),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert await _count(dsn, "dfc_execution") == 1


async def _case_retry_backfill_rerun_without_reference_succeed(dsn: str) -> None:
    """反向用例：没有引用行时三条入口照常受理（不因缺引用而误拦）。"""
    execution_id, user = await _seed_run(dsn)
    await _seed_source_plan(dsn, execution_id)
    await _set_execution_status(dsn, execution_id, "failed")
    await _set_step_status(dsn, execution_id, "s1", "failed")

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            retried = await execution_service.retry_execution(conn, user, execution_id)
        async with db.transaction() as conn:
            backfilled = await execution_service.backfill_execution(
                conn,
                user,
                execution_id,
                from_value="2026-11-01T00:00:00+00:00",
                to_value="2026-11-02T00:00:00+00:00",
            )
        async with db.transaction() as conn:
            rerun = await execution_service.rerun_step(conn, user, execution_id, "s1")
    finally:
        await db.close()

    retry_id = str(retried["execution"]["id"])
    backfill_id = str(backfilled["execution"]["id"])
    rerun_id = str(rerun["execution"]["id"])
    assert retry_id.startswith("exe_rt_")
    assert backfill_id.startswith("exe_bf_")
    assert rerun_id.startswith("exe_rr_")
    assert backfilled["window"] == {
        "from": "2026-11-01T00:00:00+00:00",
        "to": "2026-11-02T00:00:00+00:00",
    }
    assert rerun["selected_step_id"] == "s1"
    # 种下的 1 条 + 三条入口各 1 条
    assert await _count(dsn, "dfc_execution") == 4
    # 重算只复制闭包内的 s1
    assert await _count(dsn, "dfc_exec_step", "execution_id = %s", (rerun_id,)) == 1


async def _case_backfill_verifies_all_edges(dsn: str, monkeypatch: Any) -> None:
    """补数复制全部 step → 复验用整份快照的边（模型 + 数据源都在内）。"""
    execution_id, user = await _seed_run(dsn)
    await _seed_source_plan(dsn, execution_id)
    calls: list[Any] = []

    async def _fake_guard(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        calls.append((target, set(reference_guard._collect(usages))))
        raise ApiError("workspace.reference_in_use", REVOKED_MESSAGE)

    monkeypatch.setattr(reference_guard, "assert_references_usable", _fake_guard)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await _expect_api_error(
                execution_service.backfill_execution(
                    conn,
                    user,
                    execution_id,
                    from_value="2026-11-01T00:00:00+00:00",
                    to_value="2026-11-02T00:00:00+00:00",
                ),
                "workspace.reference_in_use",
            )
    finally:
        await db.close()

    assert len(calls) == 1
    assert calls[0][0] == TARGET_WS
    assert calls[0][1] == {("model", "mdl_guard_asset"), ("datasource", "ds_guard")}
    assert await _count(dsn, "dfc_execution") == 1


async def _case_rerun_only_verifies_closure(dsn: str, monkeypatch: Any) -> None:
    """重算只取闭包内的边：s2 的模型引用在闭包外，故复验集合里没有它。"""
    execution_id, user = await _seed_run(dsn)
    await _set_step_status(dsn, execution_id, "s1", "failed")
    calls: list[Any] = []

    async def _fake_guard(
        db: Any, caller: Any, target: Any, usages: Any, **kw: Any
    ) -> None:
        calls.append((target, set(reference_guard._collect(usages))))

    monkeypatch.setattr(reference_guard, "assert_references_usable", _fake_guard)

    db = await _open(dsn)
    try:
        async with db.transaction() as conn:
            await execution_service.rerun_step(conn, user, execution_id, "s1")
    finally:
        await db.close()

    assert len(calls) == 1
    assert calls[0][0] == TARGET_WS
    assert calls[0][1] == {("datasource", "ds_guard")}
    assert await _count(dsn, "dfc_execution") == 2


# ----------------------------------------------------------------------
# 用例
# ----------------------------------------------------------------------


def test_no_usage_passes(api_db: str) -> None:
    support.run(lambda: _case_no_usage_passes(api_db))


def test_usage_without_reference_row_passes(api_db: str) -> None:
    support.run(lambda: _case_usage_without_reference_row_passes(api_db))


def test_active_reference_with_members_passes(api_db: str) -> None:
    support.run(lambda: _case_active_reference_with_members_passes(api_db))


def test_revoked_reference_is_rejected(api_db: str) -> None:
    support.run(lambda: _case_revoked_reference_is_rejected(api_db))


def test_archived_source_workspace_is_usable(api_db: str) -> None:
    support.run(lambda: _case_archived_source_workspace_is_usable(api_db))


def test_deleted_source_workspace_is_rejected(api_db: str) -> None:
    support.run(lambda: _case_deleted_source_workspace_is_rejected(api_db))


def test_deleted_source_asset_is_rejected(api_db: str) -> None:
    support.run(lambda: _case_deleted_source_asset_is_rejected(api_db))


def test_source_version_gone_is_rejected(api_db: str) -> None:
    support.run(lambda: _case_source_version_gone_is_rejected(api_db))


def test_contract_drift_is_rejected(api_db: str) -> None:
    support.run(lambda: _case_contract_drift_is_rejected(api_db))


def test_missing_target_membership_is_forbidden(api_db: str) -> None:
    support.run(lambda: _case_missing_target_membership_is_forbidden(api_db))


def test_missing_source_membership_is_usable(api_db: str) -> None:
    support.run(lambda: _case_missing_source_membership_is_usable(api_db))


def test_member_without_target_action_is_forbidden(api_db: str) -> None:
    support.run(lambda: _case_member_without_target_action_is_forbidden(api_db))


def test_target_action_granted_passes(api_db: str) -> None:
    support.run(lambda: _case_target_action_granted_passes(api_db))


def test_super_is_global_member(api_db: str) -> None:
    support.run(lambda: _case_super_is_global_member(api_db))


def test_super_cannot_bypass_revoked_reference(api_db: str) -> None:
    support.run(lambda: _case_super_cannot_bypass_revoked_reference(api_db))


def test_unknown_asset_kind_is_skipped(api_db: str) -> None:
    support.run(lambda: _case_unknown_asset_kind_is_skipped(api_db))


def test_flow_freeze_calls_guard_before_writing(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_flow_freeze_calls_guard_before_writing(api_db, monkeypatch))


def test_flow_freeze_without_reference_succeeds(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_flow_freeze_without_reference_succeeds(api_db, monkeypatch))


def test_run_calls_guard_before_writing(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_run_calls_guard_before_writing(api_db, monkeypatch))


def test_run_without_reference_succeeds(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_run_without_reference_succeeds(api_db, monkeypatch))


def test_model_publish_calls_guard_before_writing(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_model_publish_calls_guard_before_writing(api_db, monkeypatch))


def test_retry_rejects_revoked_reference(api_db: str) -> None:
    support.run(lambda: _case_retry_rejects_revoked_reference(api_db))


def test_backfill_rejects_revoked_reference(api_db: str) -> None:
    support.run(lambda: _case_backfill_rejects_revoked_reference(api_db))


def test_rerun_rejects_revoked_reference(api_db: str) -> None:
    support.run(lambda: _case_rerun_rejects_revoked_reference(api_db))


def test_retry_backfill_rerun_without_reference_succeed(api_db: str) -> None:
    support.run(lambda: _case_retry_backfill_rerun_without_reference_succeed(api_db))


def test_backfill_verifies_all_edges(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_backfill_verifies_all_edges(api_db, monkeypatch))


def test_rerun_only_verifies_closure(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_rerun_only_verifies_closure(api_db, monkeypatch))


def test_model_publish_without_reference_succeeds(api_db: str, monkeypatch: Any) -> None:
    support.run(lambda: _case_model_publish_without_reference_succeeds(api_db, monkeypatch))
