"""W-SPACE-PURGE-RETENTION：业务空间永久删除的**现有**行为（真实 PG + 真实 HTTP）。

判据 `docs/design/测试与验收.md:343`：完成态须证明在线业务行已清除、审计与删除墓碑
保留、同名**仅完成后**可复用且新建新 ID；日志/对账口径（`unknown` 冻结、按原
`operation_id` 查询对账、D-05 独立恢复日志合并去重、自有 payload 清理）在该判据里
属于「未实现能力」——`dfc/services/workspace/purge.py` 不存在，`dfc/services/setting.py`
的保留期键也没有 workspace 墓碑项，故本文件**只钉已实现分支**，未实现部分登记在
`docs/impl/文档与实现差异.md` 的 D-228，不造桩、不跳过、不为它写空断言。

实现依据 `dfc/services/workspace/space.py::delete_workspace`（`:777`）与
`get_deletion`（`:992`）：
* 受理即同事务登记墓碑 `state=pending`、`phase=cleaning`、`revision=1`；
* 清理复核有在途副作用 → 墓碑转 `blocked`+`blocked_reasons`（`revision=2`），
  **空间一行不动**、不 bump 权限版本、不写审计，202 回 `blocked`；
* 无阻塞 → 软删空间（`deleted_at` 非空、`deletion_phase=completed`、`revision+1`）、
  墓碑转 `completed`（`revision=2`、`workspace_revision=revision+1`）、写审计并
  bump 权限版本，202 仍回 `pending`（契约 `:1600` 的 202 只允许受理态）。
* 墓碑 `revision` 每次状态迁移 +1；空间名唯一索引是局部索引
  `uq_workspace_name_live ON dfc_workspace (name) WHERE deleted_at IS NULL`
  （迁移 `0050_workspace_deletion.sql:43`）⇒ 名字在 `deleted_at` 置位后才释放。

说明：`dfc/web/routes.py` 不在本卡写域内，这里沿用同域测试的做法把本域 `ROUTES`
插到 `/api/v1/.*` 兜底之前（幂等）。
"""

from __future__ import annotations

import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.store.pg import Database
from dfc.web.handlers.ext import workspaces as workspace_handlers

DOMAIN_ROUTES = list(workspace_handlers.ROUTES)

#: 契约 `docs/design/接口契约.md:1601`：`GET /workspaces/{wid}/deletion` 固定 8 键
DELETION_KEYS = {
    "workspace_id",
    "operation_id",
    "state",
    "revision",
    "workspace_revision",
    "phase",
    "blocked_reasons",
    "updated_at",
}
#: 契约 `:1600`：`DELETE /workspaces/{wid}` 的 202 只回受理态五键
ACCEPT_KEYS = {"workspace_id", "operation_id", "state", "revision", "status_url"}


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据 / 读回
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-purge-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-purge-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert rows, f"账号不存在：{account}"
    return str(rows[0]["id"])


def _key() -> str:
    """每次写请求用一把新的幂等键（UUIDv4，契约 §5.3）。"""
    return str(uuid.uuid4())


async def _create_workspace(
    api: support.Api, token: str, name: str, *, direction: str
) -> dict:
    """建空间：direction 必填（契约 `:1587`，D-228 第 ② 条）。"""
    resp = await api.post(
        "/workspaces",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "direction": direction},
    )
    assert resp.status == 201, f"建空间失败：{resp.status} {resp.raw}"
    return resp.data


async def _retire_creator(dsn: str, workspace_id: str) -> None:
    """把创建者移出空间（置 removed）。

    契约 §9.9.2 要求创建者自动在册并拿全部动作，而 §9.9 的永久删除门禁
    （`space.py:_purge_blockers`）在还有 active 成员时一律 409
    `workspace.not_empty` —— 所以「建完就删」的用例必须先把创建者移出。
    """
    await _execute(
        dsn,
        "UPDATE dfc_workspace_member SET status = 'removed',"
        " removed_at = now(), updated_at = now()"
        " WHERE workspace_id = %s AND status = 'active'",
        (workspace_id,),
    )


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    resp = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert resp.status == 200, resp.raw
    return int(resp.data["permission_revision"])


async def _archived_workspace(
    api: support.Api, admin: str, name: str, dsn: str | None = None
) -> dict:
    """建空间并立即归档，返回归档后的详情（带新 etag、revision == 2）。"""
    created = await _create_workspace(api, admin, name, direction="datasource")
    if dsn is not None:
        await _retire_creator(dsn, created["id"])
    closed = await api.put(
        f"/workspaces/{created['id']}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": created["etag"]},
        body={
            "status": "archived",
            "expected_permission_revision": await _permission_revision(
                api, admin, created["id"]
            ),
        },
    )
    assert closed.status == 200, closed.raw
    return closed.data


async def _seed_planned_transfer(dsn: str, transfer_id: str, workspace_id: str) -> None:
    """造一条在途资产转移：`_cleanup_blockers` 的 `active_transfer` 分支。"""
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_transfer (id, workspace_id_from, workspace_id_to, mode,"
        " plan_hash, plan_json, state, created_by, created_at, expires_at, revision)"
        " VALUES (%s, %s, 'ws_test', 'copy_new_ids', 'planhash',"
        " '{}'::jsonb, 'planned', %s, %s, %s, 1)",
        (transfer_id, workspace_id, admin_id, stamp, stamp),
    )


async def _workspace_row(dsn: str, workspace_id: str) -> dict[str, Any]:
    rows = await _fetch_all(
        dsn,
        "SELECT name, revision, deleted_at, deletion_operation_id, deletion_phase,"
        " deletion_requested_by, deletion_revision"
        " FROM dfc_workspace WHERE id = %s",
        (workspace_id,),
    )
    assert len(rows) == 1, rows
    return rows[0]


async def _tombstones(dsn: str, workspace_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT workspace_id, deletion_operation_id, state, phase, revision,"
        " workspace_revision, blocked_reasons, requested_by, requested_at, completed_at"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )


async def _purge_audit(dsn: str, workspace_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT action, target, result, target_kind, before_revision, after_revision"
        " FROM dfc_audit WHERE action = %s AND target_id = %s",
        ("永久删除业务空间", workspace_id),
    )


# --------------------------------------------------------------------------- #
# 场景一：完成后在线业务行清除、墓碑与审计保留
# --------------------------------------------------------------------------- #
async def _scenario_completed(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    archived = await _archived_workspace(api, admin, "空间永删甲", dsn)
    wid = archived["id"]
    assert archived["revision"] == 2, archived
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)

    accepted = await api.delete(
        f"/workspaces/{wid}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": archived["etag"]},
    )
    assert accepted.status == 202, accepted.raw
    assert set(accepted.data) == ACCEPT_KEYS, accepted.data
    assert accepted.data["workspace_id"] == wid, accepted.data
    assert accepted.data["state"] == "pending", accepted.data
    operation_id = accepted.data["operation_id"]
    assert operation_id.startswith("del_"), operation_id

    # 在线业务行：软删后对一切新请求都不存在（详情 404、列表不含）
    detail = await api.get(f"/workspaces/{wid}", token=admin)
    assert detail.status == 404 and detail.err == "workspace.not_found", detail.raw
    listed = await api.get("/workspaces?page=1&size=200&direction=datasource", token=admin)
    assert listed.status == 200, listed.raw
    assert wid not in {item["id"] for item in listed.data["items"]}, listed.data

    # 正例：不给 direction 即不限方向、跨全部八方向返回（契约 `:1569`，业务空间页默认全部）
    everything = await api.get("/workspaces?page=1&size=200", token=admin)
    assert everything.status == 200, everything.raw
    assert wid not in {item["id"] for item in everything.data["items"]}, everything.data

    # 行本身留着当墓碑：deleted_at 非空、清理阶段 completed、版本号 +1
    row = await _workspace_row(dsn, wid)
    assert row["deleted_at"] is not None, row
    assert row["deletion_phase"] == "completed", row
    assert row["deletion_operation_id"] == operation_id, row
    assert row["deletion_requested_by"] == admin_id, row
    assert row["deletion_revision"] == 1, row
    assert row["revision"] == int(archived["revision"]) + 1 == 3, row

    # 删除墓碑：一条、completed、revision 走完 INSERT(1) → completed(2)
    tombs = await _tombstones(dsn, wid)
    assert len(tombs) == 1, tombs
    tomb = tombs[0]
    assert tomb["deletion_operation_id"] == operation_id, tomb
    assert tomb["state"] == "completed" and tomb["phase"] == "completed", tomb
    assert tomb["revision"] == 2, tomb
    assert tomb["workspace_revision"] == 3, tomb
    assert tomb["requested_by"] == admin_id, tomb
    assert tomb["requested_at"] is not None and tomb["completed_at"] is not None, tomb
    assert tomb["requested_at"] <= tomb["completed_at"], tomb

    # 审计保留：一条不可删除的「永久删除业务空间」，记了变更前后版本号
    audit = await _purge_audit(dsn, wid)
    assert len(audit) == 1, audit
    assert audit[0]["result"] == "ok" and audit[0]["target_kind"] == "workspace", audit[0]
    assert wid in (audit[0]["target"] or ""), audit[0]
    assert (audit[0]["before_revision"], audit[0]["after_revision"]) == (2, 3), audit[0]

    # GET /deletion 读墓碑（不推进）：8 键，终态 completed
    status = await api.get(f"/workspaces/{wid}/deletion", token=admin)
    assert status.status == 200, status.raw
    assert set(status.data) == DELETION_KEYS, status.data
    assert status.data["operation_id"] == operation_id, status.data
    assert status.data["state"] == "completed", status.data
    assert status.data["phase"] == "completed", status.data
    assert status.data["revision"] == 2, status.data
    assert status.data["workspace_revision"] == 3, status.data
    assert status.data["blocked_reasons"] == [], status.data
    assert status.data["updated_at"], status.data


# --------------------------------------------------------------------------- #
# 场景二：空间名仅在完成后释放（blocked 时仍占用）
# --------------------------------------------------------------------------- #
async def _scenario_name_released_only_after_completion(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    name = "空间永删乙"
    archived = await _archived_workspace(api, admin, name, dsn)
    wid = archived["id"]
    headers = {"Idempotency-Key": _key(), "If-Match": archived["etag"]}

    # 先让它 blocked：有在途转移时空间没被删，名字必须仍然占着
    await _seed_planned_transfer(dsn, "atr_wsp_name_hold", wid)
    blocked = await api.delete(f"/workspaces/{wid}", token=admin, headers=headers)
    assert blocked.status == 202, blocked.raw
    assert blocked.data["state"] == "blocked", blocked.data
    row = await _workspace_row(dsn, wid)
    assert row["deleted_at"] is None, "被挡住时空间不能被软删，名字因此不能释放"

    taken = await api.post(
        "/workspaces",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "direction": "datasource"},
    )
    assert taken.status == 409, taken.raw
    assert taken.err == "workspace.name_taken", taken.raw
    assert name in (taken.message or ""), taken.raw

    # 解除阻塞后重试：同一墓碑推进到 completed，空间真被软删
    await _execute(dsn, "DELETE FROM dfc_asset_transfer WHERE id = 'atr_wsp_name_hold'")
    retried = await api.delete(
        f"/workspaces/{wid}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": archived["etag"]},
    )
    assert retried.status == 202, retried.raw
    assert retried.data["state"] == "pending", retried.data
    assert retried.data["operation_id"] == blocked.data["operation_id"], "沿用同一条墓碑"
    status = await api.get(f"/workspaces/{wid}/deletion", token=admin)
    assert status.data["state"] == "completed", status.data

    # 墓碑 revision 四次迁移：INSERT(1) → blocked(2) → 重试 pending(3) → completed(4)
    tombs = await _tombstones(dsn, wid)
    assert len(tombs) == 1, tombs
    assert tombs[0]["revision"] == 4, tombs[0]
    assert tombs[0]["state"] == "completed", tombs[0]

    # 完成之后同名可复用，且新建的是新 ID
    reuse = await api.post(
        "/workspaces",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "direction": "datasource"},
    )
    assert reuse.status == 201, reuse.raw
    assert reuse.data["id"] != wid, reuse.data
    assert reuse.data["name"] == name, reuse.data


# --------------------------------------------------------------------------- #
# 场景三：blocked 不删行、不写审计、不 bump 权限版本
# --------------------------------------------------------------------------- #
async def _scenario_blocked_leaves_workspace_untouched(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    archived = await _archived_workspace(api, admin, "空间永删丙", dsn)
    wid = archived["id"]
    await _seed_planned_transfer(dsn, "atr_wsp_block", wid)

    before_row = await _workspace_row(dsn, wid)
    before_perm = await _permission_revision(api, admin, wid)
    audit_before = await _purge_audit(dsn, wid)

    blocked = await api.delete(
        f"/workspaces/{wid}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": archived["etag"]},
    )
    assert blocked.status == 202, blocked.raw
    assert set(blocked.data) == ACCEPT_KEYS, blocked.data
    assert blocked.data["state"] == "blocked", blocked.data
    assert blocked.data["revision"] == archived["revision"], "revision 仍是空间头版本"

    # 空间一行没动：逐列与退前快照相同（尤其 deleted_at 仍为空）
    after_row = await _workspace_row(dsn, wid)
    assert after_row == before_row, (before_row, after_row)
    assert after_row["deleted_at"] is None, after_row
    assert after_row["deletion_phase"] is None, after_row
    assert after_row["deletion_operation_id"] is None, after_row
    assert await _permission_revision(api, admin, wid) == before_perm, "blocked 不 bump 权限版本"

    # 不写成功审计
    assert await _purge_audit(dsn, wid) == audit_before, "被挡住的一趟什么都没落地"

    # 墓碑记 blocked 并解释「为什么还没删」
    tombs = await _tombstones(dsn, wid)
    assert len(tombs) == 1, tombs
    assert tombs[0]["state"] == "blocked" and tombs[0]["phase"] == "blocked", tombs[0]
    assert tombs[0]["revision"] == 2, tombs[0]
    assert tombs[0]["completed_at"] is None, tombs[0]
    reasons = tombs[0]["blocked_reasons"]
    assert isinstance(reasons, list) and reasons, tombs[0]

    status = await api.get(f"/workspaces/{wid}/deletion", token=admin)
    assert status.status == 200, status.raw
    assert set(status.data) == DELETION_KEYS, status.data
    assert status.data["state"] == "blocked" and status.data["phase"] == "blocked", status.data
    reported = status.data["blocked_reasons"]
    assert isinstance(reported, list) and reported, status.data
    assert reported[0]["reason"] == "active_transfer", reported
    assert reported[0]["count"] >= 1, reported
    assert reported[0]["message"], reported

    # 空间仍可读、仍归档态（只是被挡住，不是被删）
    detail = await api.get(f"/workspaces/{wid}", token=admin)
    assert detail.status == 200 and detail.data["status"] == "archived", detail.raw


# --------------------------------------------------------------------------- #
# 场景四：同 Idempotency-Key 重放零副作用；换键打已删空间 → 404
# --------------------------------------------------------------------------- #
async def _scenario_replay_no_side_effects(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    archived = await _archived_workspace(api, admin, "空间永删丁", dsn)
    wid = archived["id"]
    headers = {"Idempotency-Key": _key(), "If-Match": archived["etag"]}

    first = await api.delete(f"/workspaces/{wid}", token=admin, headers=headers)
    assert first.status == 202, first.raw
    row_after_first = await _workspace_row(dsn, wid)
    tomb_after_first = await _tombstones(dsn, wid)
    audit_after_first = await _purge_audit(dsn, wid)
    assert len(tomb_after_first) == 1 and len(audit_after_first) == 1, (
        tomb_after_first,
        audit_after_first,
    )

    # 同键同体重放：回原回执，不再登记墓碑、不再写审计、不再推进任何版本
    replay = await api.delete(f"/workspaces/{wid}", token=admin, headers=headers)
    assert replay.status == 202, replay.raw
    assert replay.data == first.data, (first.data, replay.data)
    assert await _workspace_row(dsn, wid) == row_after_first, "重放不得改动空间行"
    assert await _tombstones(dsn, wid) == tomb_after_first, "重放不得新增/推进墓碑"
    assert await _purge_audit(dsn, wid) == audit_after_first, "重放不得重复写审计"

    # 换一把幂等键再打同一个已删空间：行已墓碑（deleted_at 非空）⇒ 404，不是再删一次
    again = await api.delete(
        f"/workspaces/{wid}",
        token=admin,
        headers={"Idempotency-Key": _key(), "If-Match": f'"workspace-{row_after_first["revision"]}"'},
    )
    assert again.status == 404, again.raw
    assert again.err == "workspace.not_found", again.raw
    assert len(await _tombstones(dsn, wid)) == 1, "不得为已删空间新开墓碑"
    assert len(await _purge_audit(dsn, wid)) == 1, "不得为已删空间再写审计"


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_purge_completed_clears_live_row_keeps_tombstone_and_audit(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_completed)


def test_purge_releases_name_only_after_completion(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_name_released_only_after_completion)


def test_purge_blocked_leaves_workspace_untouched(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_blocked_leaves_workspace_untouched)


def test_purge_replay_same_key_has_no_side_effects(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_no_side_effects)
