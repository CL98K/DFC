"""运行期资源更新「逐冻结候选独立准备授权」的集成测试（契约 §9.10.3 :1725-1730）。

设计依据：
- `docs/design/接口契约.md` §9.10.3：`accepted→preparing` 为每个冻结候选持久创建独立准备
  授权，绑定 `{preparation_id,generation,execution_id,step_id,update_id,resource_set_id,
  node_id,principal_id,worker_boot_id,manifest_sha256,indexes_sha256}`；授权与定向投递
  outbox 同事务写入；准备事件走既有 `POST /internal/nodes/{id}/tasks/{task}/events`
  （`event_type=resource_update.prepared`），**只有它按准备授权判权、不要求 runtime lease**；
  同 `event_id` 重放返原回执但不复活旧代际收据；撤销身份 → 旧代次撤销且收据不可计数。
- `docs/design/数织云DFC架构设计.md` §3.2.5。

本文件验的正是差异文档 §9.39 记的那条缺口：原先准备权绑死唯一 runtime lease，于是
「A 持 lease、B 只是被要求准备的节点」不可行。用例分六组：

1. 授权逐候选独立：两个冻结候选各有自己的 preparation_id/generation/principal，且都冻结成
   同一份 `resource_update.prepare` v1 指令进 outbox；非冻结候选被 fenced。
2. 授权与 outbox 同事务：outbox 写入失败时，授权行（含旧代次撤销）一起回滚。
3. 旧代际收据：被撤销代次的收据拒收且不推进 ready；换代次（boot 变更）后新收据才计数。
4. A 持 lease / B 仅准备：B 不带 attempt/epoch 只带准备授权即被接受；A 拿 B 的授权被 fenced。
5. 重放与跨重启：同 event_id 重放、以及换新连接（模拟重启，服务层无内存态）都不重计数。
6. 撤销身份后拒绝准备：授权作废、outbox 失败、旧收据不可计数、撤销身份的收据被拒。
"""

from __future__ import annotations

import json

import pytest

import support

from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.services.exec import resource_update as ru
from dfc.store.pg import Database

import test_identity_prepared_event as identity_base
import test_resource_prepared_channel as channel

#: 三个节点：A 持 lease、B 只是准备、C 从未被冻结。
NODE_A = "node-01"
NODE_B = "node-02"
NODE_C = "node-03"

DOMAIN_ROUTES = list(channel.DOMAIN_ROUTES) + list(identity_base.DOMAIN_ROUTES)


# --------------------------------------------------------------------------- #
# 运行器（与同域既有集成测试同款，路由取两个文件的并集）
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    seen = {pattern for pattern, _ in app_module.ROUTES}
    merged: list = []
    for item in DOMAIN_ROUTES:
        if item[0] in seen:
            continue
        seen.add(item[0])
        merged.append(item)
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            db = Database(api_db, name="dfc-test-ru-preparation", min_size=1, max_size=2)
            await db.open()
            try:
                await scenario(api, db, api_db, monkeypatch)
            finally:
                await db.close()

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种子：身份、流程、一次受理并推进到 preparing
# --------------------------------------------------------------------------- #
async def _identities(api, db, admin: str) -> dict[str, dict]:
    """给三个节点各签发一份身份；`admin` 是已经完成强制改密的超管 token。"""
    credentials: dict[str, dict] = {}
    for node_id in (NODE_A, NODE_B, NODE_C):
        await identity_base._seed_node(db, node_id)
        credentials[node_id] = await identity_base._issue_identity(api, admin, node_id)
    return credentials


async def _start(api, db, *, token: str, flow_id: str, worker: str = NODE_A, attempt: int = 1, epoch: int = 1):
    """种流程与资源 → 跑起来 → s1 进入 running（租约归 `worker`）。"""
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    await channel._seed_runnable_flow(db, flow_id, steps=["s1"])
    await channel._seed_resource(
        db, "res_a", created_by=admin_id, versions=[("ver_a1", channel.SNAPSHOT_A)]
    )
    started = await api.post(
        f"/flows/{flow_id}/run", token=token, body={}, headers={"Idempotency-Key": channel._key()}
    )
    assert started.status == 201, started.raw
    execution_id = started.data["id"]
    await channel._mark_step_running(db, execution_id, "s1", worker=worker, attempt=attempt, epoch=epoch)
    return token, execution_id


async def _to_preparing(api, token, db, execution_id: str) -> dict:
    accepted = await channel._post(
        api,
        token,
        execution_id,
        channel._body(1, [channel._step_body("s1", [channel._target("b1", "res_a", "ver_a1", channel.SHA_A)])]),
    )
    assert accepted.status == 202, accepted.raw
    update = accepted.data
    stats = await ru.advance_updates(db, limit=10)
    assert stats["preparing"] >= 1, stats
    row = await channel._update_row(db, execution_id, update["update_id"])
    assert row["state"] == "preparing", row
    return update


async def _add_candidate(db, update: dict, node_id: str) -> dict:
    """在已冻结的候选后追加一个同样在跑该步骤的候选（模拟 DFC 派工把同一冻结集给多节点）。"""
    row = await db.fetch_one(
        "SELECT frozen_candidates FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (update["execution_id"], update["update_id"], "s1"),
    )
    candidates = list(row["frozen_candidates"] or [])
    assert candidates, row
    extra = {
        **dict(candidates[0]),
        "worker": node_id,
        "owner_instance_id": f"inst-{node_id}",
        "attempt": 1,
        "epoch": 1,
    }
    candidates.append(extra)
    await db.execute(
        "UPDATE dfc_resource_update_step SET frozen_candidates = %s::jsonb"
        " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
        (
            json.dumps(candidates, ensure_ascii=False),
            update["execution_id"],
            update["update_id"],
            "s1",
        ),
    )
    return extra


async def _prep_row(db, preparation_id: str, generation: int) -> dict:
    row = await db.fetch_one(
        "SELECT * FROM dfc_resource_preparation WHERE preparation_id = %s AND generation = %s",
        (preparation_id, generation),
    )
    assert row is not None, (preparation_id, generation)
    return dict(row)


async def _outbox_row(db, preparation_id: str, generation: int) -> dict:
    row = await db.fetch_one(
        "SELECT * FROM dfc_resource_preparation_outbox"
        " WHERE preparation_id = %s AND generation = %s",
        (preparation_id, generation),
    )
    assert row is not None, (preparation_id, generation)
    return dict(row)


async def _prep_rows(db, update: dict) -> list[dict]:
    rows = await db.fetch_all(
        "SELECT node_id, generation, state, principal_id, worker_boot_id"
        " FROM dfc_resource_preparation WHERE update_id = %s ORDER BY node_id, generation",
        (update["update_id"],),
    )
    return [dict(row) for row in rows]


async def _receipt_kwargs(db, update: dict, preparation: dict, *, principal_id: str = "", **extra) -> dict:
    """按该步骤真实冻结事实拼收据参数，并带上准备授权域的四元组。"""
    kwargs = await channel._prepared(db, update, "s1", bindings=[("b1", channel.SHA_A)])
    kwargs.update(
        {
            "preparation_id": preparation["preparation_id"],
            "generation": preparation["generation"],
            "worker_boot_id": preparation["worker_boot_id"],
            "principal_id": principal_id,
        }
    )
    kwargs.update(extra)
    return kwargs


async def _post_event(api, credentials: dict, node_id: str, execution_id: str, body: dict):
    return await api.post(
        f"/internal/nodes/{node_id}/tasks/{execution_id}/events",
        body=body,
        headers=identity_base._node_headers(credentials),
    )


async def _prepare_event_body(db, update: dict, **overrides) -> dict:
    """合法准备事件载荷：默认是 node-01 用租约域（带 attempt/epoch）；覆盖项可切授权域。"""
    body = await identity_base._event_body(db, update, **overrides)
    return body


# --------------------------------------------------------------------------- #
# 1. 授权逐冻结候选独立 + outbox 冻结指令
# --------------------------------------------------------------------------- #
async def _scenario_per_candidate_authorization(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_candidates")
    update = await _to_preparing(api, token, db, execution_id)
    target = await channel._set_row(db, update["steps"][0]["target_resource_set_id"])

    prep_a = await ru.current_preparation(db, execution_id, "s1", NODE_A)
    assert prep_a is not None, "accepted→preparing 必须为冻结候选开出准备授权"
    assert prep_a["generation"] == 1
    assert prep_a["manifest_sha256"] == target["manifest_sha256"]
    assert prep_a["principal_id"] == credentials[NODE_A]["principal_id"], prep_a

    # 定向投递的指令是冻结的规范载荷：同 preparation/generation 重发不改内容。
    outbox = await _outbox_row(db, prep_a["preparation_id"], 1)
    payload = outbox["payload"]
    assert payload["type"] == "resource_update.prepare"
    assert payload["version"] == 1
    assert payload["target_resources"] == target["members"]
    authorization = payload["authorization"]
    assert authorization["preparation_id"] == prep_a["preparation_id"]
    assert authorization["generation"] == 1
    assert authorization["node_id"] == NODE_A
    assert authorization["resource_set_id"] == update["steps"][0]["target_resource_set_id"]
    assert authorization["manifest_sha256"] == target["manifest_sha256"]
    assert outbox["payload_sha256"] == jsonx.canonical_digest(payload)
    assert outbox["state"] == "pending"

    # 非冻结候选不能凭空拿到授权。
    with pytest.raises(ApiError) as frozen:
        await ru.authorize_preparation(
            db, execution_id, update["update_id"], "s1", node_id=NODE_C
        )
    assert frozen.value.err == "resource_update.preparation_fenced", frozen.value.message

    # B 被派工到同一冻结集：自己的授权、自己的 generation 命名空间、自己的 boot 绑定。
    await _add_candidate(db, update, NODE_B)
    prep_b = await ru.authorize_preparation(
        db,
        execution_id,
        update["update_id"],
        "s1",
        node_id=NODE_B,
        principal_id=credentials[NODE_B]["principal_id"],
        worker_boot_id="boot-node-02",
    )
    assert prep_b["preparation_id"] != prep_a["preparation_id"]
    assert prep_b["generation"] == 1, "generation 是按候选自己的代次计数，不是全局"
    assert prep_b["node_id"] == NODE_B
    assert prep_b["worker_boot_id"] == "boot-node-02"
    assert prep_b["principal_id"] == credentials[NODE_B]["principal_id"]

    rows = await _prep_rows(db, update)
    assert [(row["node_id"], row["generation"], row["state"]) for row in rows] == [
        (NODE_A, 1, "active"),
        (NODE_B, 1, "active"),
    ]
    outbox_b = await _outbox_row(db, prep_b["preparation_id"], 1)
    assert outbox_b["payload"]["authorization"]["node_id"] == NODE_B
    assert outbox_b["payload"]["authorization"]["worker_boot_id"] == "boot-node-02"


def test_preparation_authorization_is_per_candidate(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_per_candidate_authorization)


# --------------------------------------------------------------------------- #
# 2. 授权与 outbox 同事务（outbox 写失败 → 授权、旧代次撤销一起回滚）
# --------------------------------------------------------------------------- #
async def _scenario_authorization_and_outbox_atomic(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_atomic")
    update = await _to_preparing(api, token, db, execution_id)
    prep = await ru.current_preparation(db, execution_id, "s1", NODE_A)
    before_rows = await _prep_rows(db, update)
    before_outbox = await db.fetch_value(
        "SELECT count(*) FROM dfc_resource_preparation_outbox WHERE preparation_id = %s",
        (prep["preparation_id"],),
    )
    before_revision = (await channel._update_row(db, execution_id, update["update_id"]))["revision"]

    real_run = ru._run

    async def _failing_run(handle, sql, params=()):
        if "dfc_resource_preparation_outbox" in sql:
            raise RuntimeError("simulated outbox insert failure")
        return await real_run(handle, sql, params)

    # 换 boot 会先撤销旧代次再插新代次；outbox 写失败必须把两者一起回滚。
    with pytest.raises(RuntimeError):
        with monkeypatch.context() as patch:
            patch.setattr(ru, "_run", _failing_run)
            await ru.authorize_preparation(
                db,
                execution_id,
                update["update_id"],
                "s1",
                node_id=NODE_A,
                worker_boot_id="boot-rebuild",
            )

    assert await _prep_rows(db, update) == before_rows, "授权行必须与 outbox 同事务：不能留下孤授权"
    assert (
        await db.fetch_value(
            "SELECT count(*) FROM dfc_resource_preparation_outbox WHERE preparation_id = %s",
            (prep["preparation_id"],),
        )
        == before_outbox
    )
    row = await _prep_row(db, prep["preparation_id"], 1)
    assert row["state"] == "active", "旧代次撤销也随事务回滚（否则收据会被无谓作废）"
    assert (await channel._update_row(db, execution_id, update["update_id"]))["revision"] == before_revision


def test_preparation_authorization_and_outbox_are_one_transaction(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_authorization_and_outbox_atomic)


# --------------------------------------------------------------------------- #
# 3. 旧代际收据：拒收、不计数；换代次后新收据才计数
# --------------------------------------------------------------------------- #
async def _scenario_stale_generation_receipt(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_stale")
    update = await _to_preparing(api, token, db, execution_id)
    prep_first = await ru.current_preparation(db, execution_id, "s1", NODE_A)
    principal_a = credentials[NODE_A]["principal_id"]

    first_kwargs = await _receipt_kwargs(db, update, prep_first, principal_id=principal_a)
    await ru.record_prepared_receipt(db, execution_id, update["update_id"], "s1", **first_kwargs)
    assert await channel._receipt_count(db, execution_id, update["update_id"], "s1") == 1

    # 撤销身份/换 boot/重派都会重建代次：旧代次转 revoked，新代次是唯一可计数的那一代。
    prep_next = await ru.authorize_preparation(
        db,
        execution_id,
        update["update_id"],
        "s1",
        node_id=NODE_A,
        principal_id=principal_a,
        worker_boot_id="boot-rebuild",
    )
    assert prep_next["generation"] == 2, prep_next
    assert (await _prep_row(db, prep_first["preparation_id"], 1))["state"] == "revoked"
    assert (await _outbox_row(db, prep_first["preparation_id"], 1))["state"] == "failed"

    with pytest.raises(ApiError) as stale:
        await ru.record_prepared_receipt(db, execution_id, update["update_id"], "s1", **first_kwargs)
    assert stale.value.err == "resource_update.preparation_fenced", stale.value.message

    promoted = await ru.promote_ready(db, execution_id, update["update_id"])
    assert promoted["advanced"] is False, promoted
    assert promoted["reason"] == "not_ready", promoted
    assert promoted.get("pending_steps") == ["s1"], promoted
    assert (await channel._update_row(db, execution_id, update["update_id"]))["state"] == "preparing"
    # 旧代次的回执仍留在史册里（可审计），但不参与计数。
    assert await channel._receipt_count(db, execution_id, update["update_id"], "s1") == 1

    await ru.record_prepared_receipt(
        db,
        execution_id,
        update["update_id"],
        "s1",
        **await _receipt_kwargs(db, update, prep_next, principal_id=principal_a),
    )
    done = await ru.promote_ready(db, execution_id, update["update_id"])
    assert done["advanced"] is True and done["reason"] == "ready", done
    scope = await channel._scope(db, execution_id, "s1")
    assert scope["active_resource_set_id"] == update["steps"][0]["target_resource_set_id"]
    stamped = await _prep_row(db, prep_next["preparation_id"], 2)
    assert stamped["receipt_index_sha256"], "授权行要有持久回执指纹，便于重发判重"


def test_stale_generation_receipt_is_fenced_and_not_counted(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_stale_generation_receipt)


# --------------------------------------------------------------------------- #
# 4. A 持 lease / B 仅准备（反例矩阵）
# --------------------------------------------------------------------------- #
async def _scenario_lease_holder_versus_preparer(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    # A 持有 s1 的第 5 代租约；B 只是被要求准备，从不持 lease。
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_no_lease", attempt=5, epoch=5)
    update = await _to_preparing(api, token, db, execution_id)
    await _add_candidate(db, update, NODE_B)
    prep_b = await ru.authorize_preparation(
        db,
        execution_id,
        update["update_id"],
        "s1",
        node_id=NODE_B,
        principal_id=credentials[NODE_B]["principal_id"],
        worker_boot_id="boot-node-02",
    )

    # 租约域反例：B 不带 attempt/epoch、也不持 lease，但带准备授权 → 接受。
    body = await _prepare_event_body(
        db,
        update,
        owner=NODE_B,
        preparation_id=prep_b["preparation_id"],
        generation=1,
        worker_boot_id="boot-node-02",
        principal_id=credentials[NODE_B]["principal_id"],
    )
    body.pop("attempt", None)
    body.pop("epoch", None)
    posted = await _post_event(api, credentials[NODE_B], NODE_B, execution_id, body)
    assert posted.status == 202, posted.raw

    receipts = await identity_base._receipts(db, execution_id, update["update_id"], "s1")
    assert len(receipts) == 1, receipts
    assert receipts[0]["node_id"] == NODE_B
    assert receipts[0]["preparation_id"] == prep_b["preparation_id"]
    assert receipts[0]["generation"] == 1

    # 反例：A 持着 lease，但拿 B 的准备授权（授权不是租约的附属品，也不能跨节点借用）。
    forged = await _prepare_event_body(
        db,
        update,
        owner=NODE_A,
        preparation_id=prep_b["preparation_id"],
        generation=1,
        worker_boot_id="boot-node-02",
        principal_id=credentials[NODE_A]["principal_id"],
    )
    rejected = await _post_event(api, credentials[NODE_A], NODE_A, execution_id, forged)
    assert rejected.status == 409, rejected.raw
    assert rejected.err == "resource_update.preparation_fenced", rejected.err
    assert await channel._receipt_count(db, execution_id, update["update_id"], "s1") == 1

    # 反例：A 没被开过授权时，纯租约域的准备事件仍然按原口径拒收（A 也没准备过）。
    promoted = await ru.promote_ready(db, execution_id, update["update_id"])
    assert promoted["advanced"] is False and promoted.get("pending_steps") == ["s1"], promoted


def test_lease_holder_cannot_borrow_preparation_and_preparer_needs_no_lease(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_lease_holder_versus_preparer)


# --------------------------------------------------------------------------- #
# 5. 重放与跨重启：同一准备不重计数
# --------------------------------------------------------------------------- #
async def _scenario_replay_does_not_recount(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_replay")
    update = await _to_preparing(api, token, db, execution_id)
    await _add_candidate(db, update, NODE_B)
    prep_b = await ru.authorize_preparation(
        db,
        execution_id,
        update["update_id"],
        "s1",
        node_id=NODE_B,
        principal_id=credentials[NODE_B]["principal_id"],
        worker_boot_id="boot-node-02",
    )
    body = await _prepare_event_body(
        db,
        update,
        owner=NODE_B,
        preparation_id=prep_b["preparation_id"],
        generation=1,
        worker_boot_id="boot-node-02",
        principal_id=credentials[NODE_B]["principal_id"],
    )
    body.pop("attempt", None)
    body.pop("epoch", None)
    original = dict(body)
    first = await _post_event(api, credentials[NODE_B], NODE_B, execution_id, body)
    assert first.status == 202, first.raw
    assert await channel._receipt_count(db, execution_id, update["update_id"], "s1") == 1

    # 同 event_id 重放（worker 崩溃重启后重发）：返原回执，账不加倍。
    replay = await _post_event(api, credentials[NODE_B], NODE_B, execution_id, original)
    assert replay.status in (200, 202), replay.raw
    # 新 event_id、同证明：同一准备事实只记一条。
    again = dict(original)
    again["event_id"] = channel._key()
    second = await _post_event(api, credentials[NODE_B], NODE_B, execution_id, again)
    assert second.status in (200, 202), second.raw
    assert await channel._receipt_count(db, execution_id, update["update_id"], "s1") == 1

    # 「重启」：服务层没有内存态，换一个新连接读同一份持久收据，计数与指纹都不变。
    restarted = Database(api_db, name="dfc-test-ru-preparation-restart", min_size=1, max_size=1)
    await restarted.open()
    try:
        receipts = await identity_base._receipts(restarted, execution_id, update["update_id"], "s1")
        assert len(receipts) == 1, receipts
        prep = await restarted.fetch_one(
            "SELECT receipt_index_sha256, receipt_at, state FROM dfc_resource_preparation"
            " WHERE preparation_id = %s AND generation = %s",
            (prep_b["preparation_id"], 1),
        )
        assert prep["state"] == "active"
        assert prep["receipt_index_sha256"], prep
        assert prep["receipt_at"] is not None
        # 重启后再推进一次：不重复计数、也不会因为「又记了一笔」而改判。
        promoted = await ru.promote_ready(restarted, execution_id, update["update_id"])
        assert promoted["advanced"] is False, promoted
        assert promoted.get("pending_steps") == ["s1"], promoted
    finally:
        await restarted.close()


def test_prepared_receipt_replay_does_not_recount_over_restart(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_does_not_recount)


# --------------------------------------------------------------------------- #
# 6. 撤销身份后拒绝准备
# --------------------------------------------------------------------------- #
async def _scenario_revoked_identity_cannot_prepare(api: support.Api, db: Database, api_db, monkeypatch) -> None:
    admin = await api.ready_token()
    credentials = await _identities(api, db, admin)
    token, execution_id = await _start(api, db, token=admin, flow_id="flow_prep_revoked")
    update = await _to_preparing(api, token, db, execution_id)
    prep = await ru.current_preparation(db, execution_id, "s1", NODE_A)
    principal_a = credentials[NODE_A]["principal_id"]

    # 撤销前先记一笔，验证「撤销后旧代次收据不可计数」。
    await ru.record_prepared_receipt(
        db, execution_id, update["update_id"], "s1",
        **await _receipt_kwargs(db, update, prep, principal_id=principal_a),
    )
    identity_revision = await db.fetch_value(
        "SELECT revision FROM dfc_node_identity WHERE node_id = %s AND principal = %s",
        (NODE_A, principal_a),
    )
    revoked = await api.post(
        f"/nodes/{NODE_A}/identities/{principal_a}/revoke",
        token=admin,
        body={"reason": "集成测试：撤销后不得再准备", "expected_identity_revision": identity_revision},
        headers={"Idempotency-Key": channel._key()},
    )
    assert revoked.status == 200, revoked.raw

    row = await _prep_row(db, prep["preparation_id"], 1)
    assert row["state"] == "revoked", row
    assert row["revoke_reason"], row
    assert await ru.current_preparation(db, execution_id, "s1", NODE_A) is None
    assert (await _outbox_row(db, prep["preparation_id"], 1))["state"] == "failed"

    # 撤销后的旧收据：拒收，且不推进 ready（旧代次既不复活也不计数）。
    with pytest.raises(ApiError) as denied:
        await ru.record_prepared_receipt(
            db, execution_id, update["update_id"], "s1",
            **await _receipt_kwargs(db, update, prep, principal_id=principal_a),
        )
    assert denied.value.err == "resource_update.preparation_fenced", denied.value.message
    promoted = await ru.promote_ready(db, execution_id, update["update_id"])
    assert promoted["advanced"] is False and promoted["reason"] == "not_ready", promoted

    # 已撤销身份的 token 连事件通道都进不去（身份层 401，fail-closed）。
    body = await _prepare_event_body(
        db,
        update,
        owner=NODE_A,
        preparation_id=prep["preparation_id"],
        generation=1,
        principal_id=principal_a,
    )
    rejected = await _post_event(api, credentials[NODE_A], NODE_A, execution_id, body)
    assert rejected.status == 401, rejected.raw

    # 若有人显式把已撤销的身份重新绑进一张新授权，收据仍被身份检查挡住（403 identity.invalid）。
    prep_again = await ru.authorize_preparation(
        db, execution_id, update["update_id"], "s1", node_id=NODE_A, principal_id=principal_a
    )
    assert prep_again["generation"] == 2, prep_again
    with pytest.raises(ApiError) as invalid:
        await ru.record_prepared_receipt(
            db, execution_id, update["update_id"], "s1",
            **await _receipt_kwargs(db, update, prep_again, principal_id=principal_a),
        )
    assert invalid.value.err == "identity.invalid", invalid.value.message


def test_revoked_identity_cannot_prepare(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_revoked_identity_cannot_prepare)
