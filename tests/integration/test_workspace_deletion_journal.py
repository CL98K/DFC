"""业务空间永久删除的独立恢复日志（D-05 上半）验收。

设计原文：`docs/design/部署与运维.md:394-402`（§6.2）。

判据只有一句：**独立持久 + 回读校验 + PG CAS 三者完成，DELETE 才能返回 202**；
任何一环失败必须 503 `common.not_ready`，并且保留冻结（墓碑 pending）、
幂等占位与 outbox 待派发，不得删空间、不得写成功审计、不得推进权限版本。

覆盖：
  a 成功路径：202 之后墓碑三列已写、outbox confirmed、日志有记录且签名可验；
  b 同 Idempotency-Key 重放：不新增日志记录、head.sequence 不动；
  c 同 Idempotency-Key 异请求 hash：409 `idempotency.conflict`；
  d 日志目录不可用：503，空间未删、墓碑 pending、outbox pending、无成功审计；
  e 日志里已有同 event_id 的**不同**冻结内容：quarantine 且 503，绝不 202；
  f 日志断链：`verify_chain()` 抛「断链」；
  g 同 event_id 的签名被破坏：quarantine 且 503，绝不 202；
  h 并发两次 DELETE 同一空间：只有一条日志记录、一条 outbox 行；
  i blocked 分支：返回 202 blocked 之前同样已完成日志确认；
  j append 同 id 同内容幂等、异内容 JournalConflict；
  k 未配置日志（journal_dir=None）：503，空间未删、墓碑与 outbox 都 pending。
"""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from pathlib import Path
from typing import Any

import pytest

import support
from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.workspace import deletion_outbox, journal_service
from dfc.store.pg import Database

# 202 的响应体只允许这五个键（契约 `:1600`）。
DELETE_KEYS = {"workspace_id", "operation_id", "state", "revision", "status_url"}


# -- 脚手架 ---------------------------------------------------------------- #


def _key() -> str:
    return str(uuid.uuid4())


def _headers(if_match: str) -> dict[str, str]:
    return {"Idempotency-Key": _key(), "If-Match": if_match}


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-journal-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    db = Database(dsn, name="dfc-test-journal-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _user_id(dsn: str, account: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", (account,))
    assert row is not None, f"没有账号 {account}"
    return str(row["id"])


async def _create_workspace(
    api: support.Api, token: str, name: str, direction: str = "datasource"
) -> dict[str, Any]:
    created = await api.post(
        "/workspaces",
        token=token,
        headers={"Idempotency-Key": _key()},
        body={"name": name, "remark": "", "direction": direction},
    )
    assert created.status == 201, created.raw
    # 创建者会被自动入册（`space.py::create_workspace` 同一事务里写入
    # `initial_members`），而永久删除前 `_purge_blockers` 只放行
    # members=0 的空间。这里要的是空空间，建完即把创建者置为 removed
    # （`status` 非 active 就不计数，不必删行）。
    await _remove_creator(api, token, created.data["id"])
    return created.data


async def _remove_creator(api: support.Api, token: str, workspace_id: str) -> dict[str, Any]:
    """把自动入册的创建者移出。

    成员变更要现读 `member_etag`（每次变更 +1）与权限版本，且
    `module_actions` 必填（移除时给空字典）。
    """
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    removed = await api.put(
        f"/workspaces/{workspace_id}/members/{detail.data['created_by']}",
        token=token,
        headers=_headers(detail.data["member_etag"]),
        body={
            "status": "removed",
            "module_actions": {},
            "expected_permission_revision": int(detail.data["permission_revision"]),
        },
    )
    assert removed.status == 200, removed.raw
    return removed.data


async def _permission_revision(api: support.Api, token: str, workspace_id: str) -> int:
    detail = await api.get(f"/workspaces/{workspace_id}", token=token)
    assert detail.status == 200, detail.raw
    return int(detail.data["permission_revision"])


async def _archived_workspace(api: support.Api, admin: str, name: str) -> dict[str, Any]:
    created = await _create_workspace(api, admin, name)
    closed = await api.put(
        f"/workspaces/{created['id']}",
        token=admin,
        headers=_headers(created["etag"]),
        body={
            "status": "archived",
            "expected_permission_revision": await _permission_revision(api, admin, created["id"]),
        },
    )
    assert closed.status == 200, closed.raw
    return closed.data


async def _tombstone_row(dsn: str, workspace_id: str) -> dict[str, Any] | None:
    return await _fetch_one(
        dsn,
        "SELECT state, phase, revision, workspace_revision, deletion_operation_id, "
        "recovery_journal_ref, recovery_journal_hash, recovery_journaled_at "
        "FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (workspace_id,),
    )


async def _outbox_rows(dsn: str, workspace_id: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash, "
        "event_type, payload, state, journal_ref, journal_hash, journal_sequence, last_error "
        "FROM dfc_workspace_deletion_outbox WHERE workspace_id = %s ORDER BY created_at",
        (workspace_id,),
    )


# -- a：成功路径先持久再 202 -------------------------------------------------- #


async def _scenario_confirm_before_202(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间日志甲")
        purged = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert purged.status == 202, purged.raw
        assert set(purged.data) == DELETE_KEYS

        # 202 返回时，墓碑的独立日志三列必须已经落库（不是事后再补）。
        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None
        assert tomb["state"] == "completed"
        assert tomb["recovery_journal_ref"], "恢复日志引用未写"
        assert tomb["recovery_journal_hash"], "恢复日志 hash 未写"
        assert tomb["recovery_journaled_at"] is not None

        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1
        row = rows[0]
        assert row["state"] == "confirmed"
        assert int(row["journal_sequence"]) >= 1
        assert row["journal_hash"] == tomb["recovery_journal_hash"]
        assert row["event_id"].endswith(":completed")

        service = journal_service.service()
        assert await service.verify_chain() == 1
        record = await service.fetch(row["event_id"])
        assert record is not None
        assert record["record_hash"] == row["journal_hash"]
        assert record["workspace_id"] == live["id"]
        assert record["operation_id"] == purged.data["operation_id"]
        assert record["event_type"] == deletion_outbox.EVENT_COMPLETED
        assert record["signature"]
        assert (await service.head())["sequence"] == 1

        # 收尾是在 handler 里做完日志确认之后跑的，审计必须挂在真正发起删除的人身上
        # （后台 dispatcher 收尾时没有请求上下文，只能留空；同步路径不该留空）。
        audit = await _fetch_one(
            api_db,
            "SELECT user_id, account, ip, result, before_revision, after_revision"
            " FROM dfc_audit WHERE target_kind = 'workspace' AND target_id = %s",
            (live["id"],),
        )
        assert audit is not None, "删除没有写审计"
        admin_id = await _user_id(api_db, support.ADMIN_ACCOUNT)
        assert audit["user_id"] == admin_id
        assert audit["account"] == support.ADMIN_ACCOUNT
        assert audit["ip"]
        assert audit["result"] == "ok"


def test_deletion_journal_confirms_before_202(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_confirm_before_202(api_db, str(tmp_path / "journal-a")))


# -- b：幂等重放不重复追加 ---------------------------------------------------- #


async def _scenario_replay_is_idempotent(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间重放")
        headers = _headers(live["etag"])

        first = await api.delete(f"/workspaces/{live['id']}", token=admin, headers=headers)
        assert first.status == 202, first.raw
        service = journal_service.service()
        head_before = await service.head()
        tomb_before = await _tombstone_row(api_db, live["id"])

        second = await api.delete(f"/workspaces/{live['id']}", token=admin, headers=headers)
        assert second.status == 202, second.raw
        assert second.data["operation_id"] == first.data["operation_id"]
        assert set(second.data) == DELETE_KEYS

        assert await service.head() == head_before, "重放又追加了一条日志记录"
        assert await service.verify_chain() == 1
        assert len(await _outbox_rows(api_db, live["id"])) == 1
        assert await _tombstone_row(api_db, live["id"]) == tomb_before


def test_deletion_journal_replay_adds_nothing(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_replay_is_idempotent(api_db, str(tmp_path / "journal-b")))


# -- c：同键异 hash 拒绝 ------------------------------------------------------ #


async def _scenario_key_reuse_conflicts(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间冲突")
        headers = _headers(live["etag"])
        purged = await api.delete(f"/workspaces/{live['id']}", token=admin, headers=headers)
        assert purged.status == 202, purged.raw

        user_row = await _fetch_one(
            api_db, "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
        )
        assert user_row is not None

        db = Database(api_db, name="dfc-test-journal-idem", min_size=1, max_size=2)
        await db.open()
        try:

            async def action(conn: Any) -> Any:
                return 200, {"reached": True}

            with pytest.raises(ApiError) as caught:
                await idempotency.run(
                    db,
                    user={"id": user_row["id"]},
                    method="DELETE",
                    canonical_path=f"/workspaces/{live['id']}",
                    key=headers["Idempotency-Key"],
                    request_body={"force": True},
                    action=action,
                )
        finally:
            await db.close()

        # 同 (user, method, path, key) 但规范请求 hash 不同：必须拒绝重放，
        # 不能把另一份删除意图当成同一次删除（运维 `:396`）。
        assert caught.value.err == "idempotency.conflict"
        assert caught.value.http_status == 409


def test_deletion_journal_key_reuse_conflicts(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_key_reuse_conflicts(api_db, str(tmp_path / "journal-c")))


# -- d：日志不可用必须 503 且什么都不删 --------------------------------------- #


async def _scenario_unavailable_is_503(api_db: str, blocked: Path) -> None:
    async with support.running_api(api_db, journal_dir=str(blocked)) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间不可写")
        attempt = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert attempt.status == 503, attempt.raw
        assert attempt.err == "common.not_ready"

        # 空间没被删、墓碑冻结在 pending、outbox 待派发。
        still = await api.get(f"/workspaces/{live['id']}", token=admin)
        assert still.status == 200, still.raw
        assert still.data["status"] == "active"

        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "pending"
        assert tomb["recovery_journal_ref"] is None

        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1 and rows[0]["state"] == "pending"
        assert rows[0]["last_error"], "失败原因没记进 outbox"

        audit = await _fetch_all(
            api_db,
            "SELECT action FROM dfc_audit WHERE action = %s AND target_id = %s",
            ("永久删除业务空间", live["id"]),
        )
        assert audit == [], "202 之前失败却写了成功审计"


def test_deletion_journal_unavailable_is_503(api_db: str, tmp_path: Path) -> None:
    blocked = tmp_path / "journal-not-a-dir"
    blocked.write_bytes(b"")
    support.run(lambda: _scenario_unavailable_is_503(api_db, blocked))


# -- 手工构造日志内容（用于 e / f / g 的篡改场景） --------------------------- #


def _private_key() -> Any:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    return Ed25519PrivateKey.from_private_bytes(bytes.fromhex(support.JOURNAL_TEST_KEY))


def _signed(
    body: dict[str, Any], *, sequence: int, previous: str | None, signer: Any
) -> dict[str, Any]:
    """按 journal_service 的规范字节构造一条签名合法的记录。"""
    payload = dict(body)
    payload["previous_record_hash"] = previous
    payload["key_version"] = "k1"
    payload["sequence"] = sequence
    digest = jsonx.canonical_digest(payload)
    record = {**payload, "record_hash": digest}
    record["signature"] = base64.b64encode(signer.sign(jsonx.canonical_bytes(record))).decode("ascii")
    return record


def _write_log(root: Path, records: list[dict[str, Any]]) -> None:
    root.mkdir(parents=True, exist_ok=True)
    lines = b"".join(jsonx.canonical_bytes(record) + b"\n" for record in records)
    (root / journal_service.LOG_NAME).write_bytes(lines)
    last = records[-1]
    head = {
        "sequence": int(last["sequence"]),
        "record_hash": last["record_hash"],
        "updated_at": last["requested_at"],
    }
    (root / journal_service.HEAD_NAME).write_bytes(jsonx.canonical_bytes(head))


def _frozen_body(row: dict[str, Any]) -> dict[str, Any]:
    record = deletion_outbox._record(row)
    return {
        "schema_version": journal_service.SCHEMA_VERSION,
        "event_type": record["event_type"],
        "event_id": record["event_id"],
        "workspace_id": record["workspace_id"],
        "operation_id": record["operation_id"],
        "workspace_revision": int(record["workspace_revision"]),
        "requested_at": record["requested_at"],
        "requested_by": record["requested_by"],
        "request_hash": record["request_hash"],
        "audit_snapshot": record["audit_snapshot"],
    }


async def _pending_event(
    api_db: str, blocked: Path, name: str
) -> tuple[dict[str, Any], dict[str, Any]]:
    """制造一条 pending outbox：日志不可写导致 503，但冻结意图已落库。"""
    async with support.running_api(api_db, journal_dir=str(blocked)) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, name)
        attempt = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert attempt.status == 503, attempt.raw
        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1 and rows[0]["state"] == "pending"
        return live, rows[0]


async def _retry_expects_503(api_db: str, live: dict[str, Any], journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        # 同一用例里 _pending_event 已经 ready_token() 改过密，这里只能直接用新密码登录。
        admin = await api.login_token(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)
        retried = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert retried.status == 503, retried.raw
        assert retried.err == "common.not_ready"

        still = await api.get(f"/workspaces/{live['id']}", token=admin)
        assert still.status == 200, "日志校验失败却把空间删了"

        rows = await _outbox_rows(api_db, live["id"])
        assert rows[0]["state"] == "quarantine", "异内容/坏签名必须隔离，不能重投掩盖"
        assert rows[0]["last_error"], "隔离原因没写进 outbox"

        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "pending"


# -- e：同 event_id 异内容 ---------------------------------------------------- #


def test_deletion_journal_conflicting_content_is_quarantined(api_db: str, tmp_path: Path) -> None:
    blocked = tmp_path / "journal-e-blocked"
    blocked.write_bytes(b"")
    result: dict[str, Any] = {}

    async def _prepare() -> None:
        live, row = await _pending_event(api_db, blocked, "空间异内容")
        result["live"] = live
        result["row"] = row

    support.run(_prepare)

    root = tmp_path / "journal-e"
    body = _frozen_body(result["row"])
    body["requested_by"] = "intruder"  # 内容与冻结意图不符，但签名本身合法
    _write_log(root, [_signed(body, sequence=1, previous=None, signer=_private_key())])

    async def _retry() -> None:
        with support.journal_settings(root, key=support.JOURNAL_TEST_KEY):
            journal_service.reset()
            await _retry_expects_503(api_db, result["live"], str(root))

    support.run(_retry)


# -- g：签名被破坏 ----------------------------------------------------------- #


def test_deletion_journal_broken_signature_is_quarantined(api_db: str, tmp_path: Path) -> None:
    blocked = tmp_path / "journal-g-blocked"
    blocked.write_bytes(b"")
    result: dict[str, Any] = {}

    async def _prepare() -> None:
        live, row = await _pending_event(api_db, blocked, "空间坏签名")
        result["live"] = live
        result["row"] = row

    support.run(_prepare)

    root = tmp_path / "journal-g"
    record = _signed(_frozen_body(result["row"]), sequence=1, previous=None, signer=_private_key())
    # 内容完全等于冻结意图，但签名换成 64 个 0：形状合法、验签必败。
    record["signature"] = base64.b64encode(bytes(64)).decode("ascii")
    _write_log(root, [record])

    async def _retry() -> None:
        with support.journal_settings(root, key=support.JOURNAL_TEST_KEY):
            journal_service.reset()
            await _retry_expects_503(api_db, result["live"], str(root))

    support.run(_retry)


# -- f：断链检测（日志层） ---------------------------------------------------- #


async def _scenario_broken_chain(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        service = journal_service.service()
        live = await _create_workspace(api, admin, "空间链一")
        purged = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert purged.status == 202, purged.raw
        assert await service.verify_chain() == 1

        first = await service.fetch((await _outbox_rows(api_db, live["id"]))[0]["event_id"])
        assert first is not None

        # 再追加一条签名合法、sequence 连续、但前序 hash 指向空的记录：
        # 这正是「head 被回退/日志被拼接」后会出现的样子。
        body = {
            "schema_version": journal_service.SCHEMA_VERSION,
            "event_type": deletion_outbox.EVENT_COMPLETED,
            "event_id": "evt-chain-second",
            "workspace_id": live["id"],
            "operation_id": purged.data["operation_id"],
            "workspace_revision": int(live["revision"]) + 1,
            "requested_at": "2026-01-01T00:00:00Z",
            "requested_by": support.ADMIN_ACCOUNT,
            "request_hash": "deadbeef",
            "audit_snapshot": {},
        }
        second = _signed(body, sequence=2, previous=None, signer=_private_key())
        log = Path(journal_dir) / journal_service.LOG_NAME
        with log.open("ab") as handle:
            handle.write(jsonx.canonical_bytes(second) + b"\n")
        head = {
            "sequence": 2,
            "record_hash": second["record_hash"],
            "updated_at": second["requested_at"],
        }
        (Path(journal_dir) / journal_service.HEAD_NAME).write_bytes(jsonx.canonical_bytes(head))
        journal_service.reset()

        with pytest.raises(journal_service.JournalIntegrityError) as caught:
            await journal_service.service().verify_chain()
        assert "断链" in str(caught.value), str(caught.value)


def test_deletion_journal_detects_broken_chain(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_broken_chain(api_db, str(tmp_path / "journal-f")))


# -- h：并发删除只有一条链记录 ------------------------------------------------ #


async def _scenario_concurrent_delete(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间并发")
        etag = live["etag"]
        path = f"/workspaces/{live['id']}"

        async def _one() -> int:
            response = await api.delete(path, token=admin, headers=_headers(etag))
            return response.status

        statuses = sorted(await asyncio.gather(_one(), _one()))
        # 并发下第二个请求可能落在「冻结已提交、收尾未跑」的窗口里：它复用同一
        # operation_id 再拿一次 202 是允许的（幂等语义），也可能已被删成 404。
        # 判据是「只有一条链记录、一条 outbox、最终只删一次」，不是状态码组合。
        #
        # 已知实现竞态（不要为它放宽断言）：`dfc/services/workspace/deletion_outbox.py`
        # 的 `settle_inline` 先 SELECT 后 CAS，第二个请求若读到尚未 confirmed 的快照，
        # 会走 `freeze_and_confirm` → `confirm_inline` 的 `state = ANY(OPEN_STATES)`
        # CAS 而必败，抛 `JournalIntegrityError`（「PG 确认 CAS 未命中（冻结状态已被改动）」），
        # 由 `dfc/web/handlers/ext/workspaces.py` 转成 503 common.not_ready。
        # 契约 `docs/design/接口契约.md` 的 DELETE /workspaces/{wid} 只允许 202 / 409，
        # 所以这里会偶发见红（本文件单跑约 1/3 概率）。改实现才是正解；测试保持严格断言，
        # 以免这个并发缺陷被永久藏起来。
        assert statuses[0] == 202 or statuses[1] == 202, statuses
        assert set(statuses) <= {202, 404}, statuses

        service = journal_service.service()
        assert await service.verify_chain() == 1
        assert (await service.head())["sequence"] == 1
        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1, rows
        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "completed"
        assert (await api.get(path, token=admin)).status == 404


def test_deletion_journal_concurrent_delete_single_record(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_concurrent_delete(api_db, str(tmp_path / "journal-h")))


# -- i：blocked 分支同样先确认 ----------------------------------------------- #


async def _scenario_blocked_confirms(api_db: str, journal_dir: str) -> None:
    async with support.running_api(api_db, journal_dir=journal_dir) as api:
        admin = await api.ready_token()
        archived = await _archived_workspace(api, admin, "空间阻塞日志")
        admin_id = await _user_id(api_db, support.ADMIN_ACCOUNT)
        await _execute(
            api_db,
            "INSERT INTO dfc_asset_transfer (id, workspace_id_from, workspace_id_to, mode, "
            "plan_hash, plan_json, state, created_by, created_at, expires_at, revision) "
            "VALUES ('atr_journal_block', %s, 'ws_test', 'copy_new_ids', 'planhash', "
            "'{}'::jsonb, 'planned', %s, now(), now() + interval '1 hour', 1)",
            (archived["id"], admin_id),
        )
        purged = await api.delete(
            f"/workspaces/{archived['id']}", token=admin, headers=_headers(archived["etag"])
        )
        assert purged.status == 202, purged.raw
        assert set(purged.data) == DELETE_KEYS
        assert purged.data["state"] == "blocked"

        rows = await _outbox_rows(api_db, archived["id"])
        assert len(rows) == 1
        row = rows[0]
        assert row["event_type"] == deletion_outbox.EVENT_BLOCKED
        assert row["state"] == "confirmed", "blocked 分支 202 之前也必须完成日志确认"
        assert int(row["journal_sequence"]) == 1

        service = journal_service.service()
        record = await service.fetch(row["event_id"])
        assert record is not None and record["event_type"] == deletion_outbox.EVENT_BLOCKED
        assert await service.verify_chain() == 1

        tomb = await _tombstone_row(api_db, archived["id"])
        assert tomb is not None and tomb["state"] == "blocked"


def test_deletion_journal_blocked_branch_confirms_first(api_db: str, tmp_path: Path) -> None:
    support.run(lambda: _scenario_blocked_confirms(api_db, str(tmp_path / "journal-i")))


# -- j：append 自身幂等 / 冲突 ----------------------------------------------- #


def test_deletion_journal_append_is_idempotent(api_db: str, tmp_path: Path) -> None:
    record = {
        "event_type": deletion_outbox.EVENT_COMPLETED,
        "event_id": "evt-manual-1",
        "workspace_id": "ws_manual",
        "operation_id": "op_manual",
        "workspace_revision": 4,
        "requested_at": "2026-01-01T00:00:00Z",
        "requested_by": "admin",
        "request_hash": "deadbeef",
        "audit_snapshot": {"workspace_id": "ws_manual", "reason": "test"},
    }

    async def _main() -> None:
        service = journal_service.service()
        first = await service.append(dict(record))
        second = await service.append(dict(record))
        assert first["sequence"] == second["sequence"] == 1
        assert first["record_hash"] == second["record_hash"]
        assert (await service.head())["sequence"] == 1
        assert await service.verify_chain() == 1

        with pytest.raises(journal_service.JournalConflict):
            await service.append({**record, "requested_by": "someone-else"})
        # 冲突不改原链。
        assert (await service.head())["sequence"] == 1
        assert await service.verify_chain() == 1

    with support.journal_settings(tmp_path / "journal-j", key=support.JOURNAL_TEST_KEY):
        support.run(_main)


# -- k：未配置日志 fail closed ----------------------------------------------- #


async def _scenario_not_configured(api_db: str) -> None:
    async with support.running_api(api_db, journal_dir=None) as api:
        admin = await api.ready_token()
        live = await _create_workspace(api, admin, "空间未配置")
        attempt = await api.delete(
            f"/workspaces/{live['id']}", token=admin, headers=_headers(live["etag"])
        )
        assert attempt.status == 503, attempt.raw
        assert attempt.err == "common.not_ready"

        still = await api.get(f"/workspaces/{live['id']}", token=admin)
        assert still.status == 200
        tomb = await _tombstone_row(api_db, live["id"])
        assert tomb is not None and tomb["state"] == "pending"
        rows = await _outbox_rows(api_db, live["id"])
        assert len(rows) == 1 and rows[0]["state"] == "pending"


def test_deletion_journal_not_configured_fails_closed(api_db: str) -> None:
    support.run(lambda: _scenario_not_configured(api_db))