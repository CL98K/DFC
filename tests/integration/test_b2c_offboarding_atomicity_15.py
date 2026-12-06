"""§5.3 #15（S04）——离职移交的原子暂停、并发/重复离职、新 owner 启用授权。

条款（`docs/design/接口契约.md` 空间/离岗条款 + 交接表 §5.3 #15）：
- 原 owner 事先捕获的计划集合**原子暂停**，不自动启用、不补跑；
- 已在跑的 execution 继续冻结空间/服务身份（不在本文件断言范围内，由 exec 侧覆盖）；
- 新 owner 想恢复节奏必须**显式**启用，并且要有该流程的写权限。

三条断言维度：
1. 重复离职（同一账号第二次提交）必须被拒，且**不改写**第一次的结果（调度仍停、无第二条
   `dfc_offboarding`）；
2. 暂停之后任何一步失败 → 整笔事务回滚：调度仍是启用、归属未变、账号仍是 active、
   没有离职记录（`paused` 与「移交/禁用/撤会话」在同一事务，不能留半成品）；
3. 转交后的调度对新 owner 是「显式可启用」，对无该流程写权限的账号是拒绝。
"""

from __future__ import annotations

from typing import Any

import support
from dfc.services.workspace import transfer as transfer_service
from test_b2_offboarding_scope import (  # noqa: F401  同目录既有夹具复用
    _create_user,
    _fetch_all,
    _fetch_one,
    _join,
    _key,
    _offboarding_plan,
    _plan_body,
    _run,
    _seed_flow,
    _user_id,
)

WORKSPACE = "ws_test"


# --------------------------------------------------------------------------- #
# 1) 重复离职：第二次必须被拒，且不改写第一次的结果
# --------------------------------------------------------------------------- #
async def _scenario_duplicate(api: support.Api, dsn: str, admin: str, admin_id: str) -> None:
    off_id = await _create_user(api, admin, "b2c_off_dup", "OffDup#2026aa")
    flow_id = "flw_b2c_off_dup"
    await _seed_flow(dsn, flow_id, owner="b2c_off_dup")
    await _join(dsn, WORKSPACE, admin_id)

    plan = await _offboarding_plan(api, admin, off_id)
    body = _plan_body(plan, workspace_id=WORKSPACE, to_user_id=admin_id)
    first = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert first.status == 200, first.raw
    assert first.data["paused_schedule_ids"] == [flow_id], first.data

    # 换一把幂等键再提交同一份计划：不是「重放」，是一次新的离职请求。
    second = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert second.status == 409, second.raw
    assert second.err == "user.offboarding_required", second.raw

    # 第一次的结果没有被第二次改写
    schedule = await _fetch_one(
        dsn, "SELECT enabled, next_run, paused_reason FROM dfc_schedule WHERE flow_id = %s", (flow_id,)
    )
    assert schedule["enabled"] == 0, schedule
    assert schedule["next_run"] is None, schedule
    assert schedule["paused_reason"] == "owner_offboarded", schedule
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_offboarding WHERE user_id = %s", (off_id,))
    assert len(rows) == 1, rows
    user_row = await _fetch_one(dsn, "SELECT status FROM dfc_user WHERE id = %s", (off_id,))
    assert user_row["status"] == "disabled", user_row


# --------------------------------------------------------------------------- #
# 2) 暂停之后的步骤失败 → 整笔回滚（暂停不能先落地）
# --------------------------------------------------------------------------- #
async def _scenario_rollback(
    api: support.Api, dsn: str, admin: str, admin_id: str, monkeypatch: Any
) -> None:
    off_id = await _create_user(api, admin, "b2c_off_rb", "OffRb#2026aa")
    flow_id = "flw_b2c_off_rb"
    await _seed_flow(dsn, flow_id, owner="b2c_off_rb")

    plan = await _offboarding_plan(api, admin, off_id)
    body = _plan_body(plan, workspace_id=WORKSPACE, to_user_id=admin_id)

    async def _boom(db: Any, account: str, reason: str = "") -> int:
        raise RuntimeError("b2c 注入失败：暂停之后、提交之前")

    monkeypatch.setattr(transfer_service.session_service, "revoke_account", _boom)
    try:
        resp = await api.post(
            f"/users/{off_id}/offboarding",
            token=admin,
            headers={"Idempotency-Key": _key()},
            body=body,
        )
    finally:
        monkeypatch.undo()

    assert resp.status == 500, resp.raw

    # 事务整体回滚：调度仍启用、归属未变、账号仍可用、无离职记录
    schedule = await _fetch_one(
        dsn, "SELECT enabled, paused_reason FROM dfc_schedule WHERE flow_id = %s", (flow_id,)
    )
    assert schedule["enabled"] == 1, schedule
    assert not schedule["paused_reason"], schedule
    owner_row = await _fetch_one(dsn, "SELECT owner FROM dfc_flow WHERE id = %s", (flow_id,))
    assert owner_row["owner"] == "b2c_off_rb", owner_row
    user_row = await _fetch_one(dsn, "SELECT status FROM dfc_user WHERE id = %s", (off_id,))
    assert user_row["status"] == "active", user_row
    rows = await _fetch_all(dsn, "SELECT id FROM dfc_offboarding WHERE user_id = %s", (off_id,))
    assert rows == [], rows


# --------------------------------------------------------------------------- #
# 3) 转交后的调度：新 owner 显式启用；无写权限的账号被拒
# --------------------------------------------------------------------------- #
async def _schedule_revision(dsn: str, flow_id: str) -> int:
    row = await _fetch_one(dsn, "SELECT revision FROM dfc_schedule WHERE flow_id = %s", (flow_id,))
    return int(row["revision"])


async def _scenario_enable_after_transfer(
    api: support.Api, dsn: str, admin: str, admin_id: str
) -> None:
    off_id = await _create_user(api, admin, "b2c_off_en", "OffEn#2026aa")
    flow_id = "flw_b2c_off_en"
    await _seed_flow(dsn, flow_id, owner="b2c_off_en")
    await _join(dsn, WORKSPACE, admin_id)

    plan = await _offboarding_plan(api, admin, off_id)
    body = _plan_body(plan, workspace_id=WORKSPACE, to_user_id=admin_id)
    done = await api.post(
        f"/users/{off_id}/offboarding",
        token=admin,
        headers={"Idempotency-Key": _key()},
        body=body,
    )
    assert done.status == 200, done.raw
    assert (await _fetch_one(
        dsn, "SELECT enabled FROM dfc_schedule WHERE flow_id = %s", (flow_id,)
    ))["enabled"] == 0

    # 新 owner 是 ws_test 的启用成员 → 显式启用成功，paused_reason 清空
    revision = await _schedule_revision(dsn, flow_id)
    enabled = await api.put(
        f"/flows/{flow_id}/schedule",
        token=admin,
        headers={"If-Match": f'"schedule-{revision}"'},
        body={"enabled": True, "cron": "0 3 * * *"},
    )
    assert enabled.status == 200, enabled.raw
    assert enabled.data["enabled"] is True, enabled.data
    assert not enabled.data["paused_reason"], enabled.data

    # 与空间无关的账号：没有该流程的写权限 → 拒绝，且不改动调度
    outsider = await _create_user(api, admin, "b2c_off_out", "OffOut#2026aa")
    assert outsider
    token = await api.login_token("b2c_off_out", "OffOut#2026aa")
    revision = await _schedule_revision(dsn, flow_id)
    denied = await api.put(
        f"/flows/{flow_id}/schedule",
        token=token,
        headers={"If-Match": f'"schedule-{revision}"'},
        body={"enabled": False},
    )
    assert denied.status in (403, 404), denied.raw
    assert denied.err not in ("", None), denied.raw
    row = await _fetch_one(dsn, "SELECT enabled, revision FROM dfc_schedule WHERE flow_id = %s", (flow_id,))
    assert row["enabled"] == 1, row
    assert int(row["revision"]) == revision, row


# --------------------------------------------------------------------------- #
# 入口：同一进程内顺序跑（`ready_token()` 每库只能调一次）
# --------------------------------------------------------------------------- #
async def _scenario_all(api: support.Api, dsn: str, monkeypatch: Any) -> None:
    admin = await api.ready_token()
    admin_id = await _user_id(dsn, support.ADMIN_ACCOUNT)
    await _scenario_duplicate(api, dsn, admin, admin_id)
    await _scenario_rollback(api, dsn, admin, admin_id, monkeypatch)
    await _scenario_enable_after_transfer(api, dsn, admin, admin_id)


def test_offboarding_atomic_pause_and_enable(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, lambda api, dsn: _scenario_all(api, dsn, monkeypatch))
