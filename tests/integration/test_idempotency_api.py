"""六条「产生实体 / 停止·下线 intent」的 POST 现已强制 `Idempotency-Key`（契约 §5.3）。

`docs/design/接口契约.md:450`：目录里标「否 / 近似」不构成豁免——除 login、只读
validate / 探测 / 预览外，**产生实体、版本、发布 / 停止 / 恢复 intent 与 ack 的 POST
一律按 §5.3 用 `Idempotency-Key` 防重**。据此本文件钉住六条端点：

    POST /datasources            （建数据源实体，契约 :463 表里标「否」）
    POST /models                 （建模型实体，§9.11 :1707 标 I；§8.10 目录 :648 漏标，D-218）
    POST /flows                  （建流程实体，:660 `flow.draft.write`）
    POST /executions/{id}/stop   （停止 intent，:529 标「近似」）
    POST /flows/{id}/offline     （下线 intent，:517 标「否」）
    POST /lineage/unknown        （写人工血缘修正记录，:590 标「否」）
    POST /roles                  （建角色实体，:563 标「否」）

每条钉四件事（与 `dfc/services/idempotency.py` 的口径一致）：
1. 不带键 → 400 `common.bad_param`（不是 201，也不是 500）；
2. 同键同体重放 → 原回执：同状态码 + 同响应体，且**不再产生实体、不重复写审计**；
3. 同键异体 → 409 `idempotency.conflict`；
4. 业务失败（4xx）后键被交还：同一个键换个条件重试拿到业务结论，而不是 conflict
   （`idempotency._perform` 的 `except ApiError → _release`）。

夹具 `support.Api` 默认替这些 POST 补一个新 UUIDv4 键（模拟正常客户端，与
`create_user` 同一口径）；要断言「缺键」就显式传 `idempotency_key=None`。
"""

from __future__ import annotations

import uuid
from typing import Any

import psycopg
import pytest
import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services import idempotency as idem_service
from dfc.services.auth import audit as audit_service
from dfc.store.pg import Database

#: 六条被强制的 POST；`body=None` 表示该端点不需要请求体。
_KEYED_POSTS: tuple[tuple[str, Any], ...] = (
    (
        "/datasources",
        {
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "缺键数据源",
            "type": "postgresql",
            "config": {"host": "10.0.0.41", "port": 5432, "db_name": "orders", "user": "reader"},
        },
    ),
    (
        "/models",
        {
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "name": "缺键模型",
        },
    ),
    (
        "/flows",
        {
            "workspace_id": support.TEST_WORKSPACE_ID,
            "category_id": support.TEST_CATEGORY_ID,
            "id": "flow_nokey",
            "name": "缺键流程",
        },
    ),
    ("/executions/exe_nokey/stop", None),
    ("/flows/flow_nokey/offline", {}),
    ("/lineage/unknown", {"field": "pay_flag"}),
    ("/roles", {"key": "nokey_role", "name": "缺键角色"}),
)


def _key() -> str:
    return str(uuid.uuid4())


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql, params)


def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.row_factory = psycopg.rows.dict_row
        return conn.execute(sql, params).fetchall()


def _pg_body(name: str = "幂等源") -> dict[str, Any]:
    return {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "type": "postgresql",
        "config": {"host": "10.0.0.41", "port": 5432, "db_name": "orders", "user": "reader"},
    }


def _seed_execution(dsn: str, execution_id: str, *, owner: str = "admin", status: str = "running") -> str:
    _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total, created_by,"
        " flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_a",
            "r1",
            f"run_{execution_id}",
            status,
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            20,
            10,
            100,
            1,
            2,
            owner,
            owner,
            "ready",
            support.TEST_WORKSPACE_ID,
        ),
    )
    return execution_id


# --------------------------------------------------------------------------- #
# 1. 六条端点缺键一律 400 common.bad_param（权限通过后第一件事就是取键）
# --------------------------------------------------------------------------- #
async def _scenario_require_key(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    for path, body in _KEYED_POSTS:
        resp = await api.post(path, token=admin, body=body, idempotency_key=None)
        assert resp.status == 400, (path, resp.status, resp.raw)
        assert resp.err == "common.bad_param", (path, resp.raw)
        assert "重复提交标记" in (resp.message or ""), (path, resp.raw)

    # 缺键时不能有任何副作用：既没建实体，也没留下幂等记录
    assert _fetch_all(dsn, "SELECT id FROM dfc_flow") == []
    assert _fetch_all(dsn, "SELECT id FROM dfc_datasource") == []
    assert _fetch_all(dsn, "SELECT id FROM dfc_model") == []
    assert _fetch_all(dsn, "SELECT key FROM dfc_role WHERE key = %s", ("nokey_role",)) == []
    assert _fetch_all(dsn, "SELECT key FROM dfc_idempotency") == []


def test_keyed_posts_require_idempotency_key(api_db: str) -> None:
    _run(api_db, _scenario_require_key)


# --------------------------------------------------------------------------- #
# 2. POST /datasources：同键重放不建第二个数据源，异体 409
# --------------------------------------------------------------------------- #
async def _scenario_datasource(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    key = _key()
    body = _pg_body()

    first = await api.post("/datasources", token=admin, body=body, idempotency_key=key)
    assert first.status == 201, first.raw
    ds_id = first.data["id"]
    assert first.data["name"] == "幂等源"

    replay = await api.post("/datasources", token=admin, body=body, idempotency_key=key)
    assert replay.status == 201, replay.raw
    assert replay.data == first.data, (first.data, replay.data)

    rows = _fetch_all(dsn, "SELECT id FROM dfc_datasource")
    assert [row["id"] for row in rows] == [ds_id], rows

    conflict = await api.post(
        "/datasources", token=admin, body=_pg_body("改了名字"), idempotency_key=key
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict", conflict.err
    assert len(_fetch_all(dsn, "SELECT id FROM dfc_datasource")) == 1


def test_datasource_create_replays_and_conflicts(api_db: str) -> None:
    _run(api_db, _scenario_datasource)


# --------------------------------------------------------------------------- #
# 3. POST /flows：请求体里的 id 属于摘要的一部分（同键异 id 必须 409）
# --------------------------------------------------------------------------- #
async def _scenario_flow(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    key = _key()
    body = {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "id": "flow_idem",
        "name": "幂等流程",
    }

    first = await api.post("/flows", token=admin, body=body, idempotency_key=key)
    assert first.status == 201, first.raw
    assert first.data["id"] == "flow_idem", first.data

    replay = await api.post("/flows", token=admin, body=body, idempotency_key=key)
    assert replay.status == 201, replay.raw
    assert replay.data == first.data, (first.data, replay.data)
    assert [row["id"] for row in _fetch_all(dsn, "SELECT id FROM dfc_flow")] == ["flow_idem"]

    # id 在请求体里：同键换 id 就是另一个请求体 → 409，且新 id 不能被建出来
    conflict = await api.post(
        "/flows",
        token=admin,
        body={**body, "id": "flow_idem2"},
        idempotency_key=key,
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict"
    assert [row["id"] for row in _fetch_all(dsn, "SELECT id FROM dfc_flow")] == ["flow_idem"]


def test_flow_create_replays_and_conflicts(api_db: str) -> None:
    _run(api_db, _scenario_flow)


# --------------------------------------------------------------------------- #
# 4. POST /executions/{id}/stop：重放不得二次写审计
# --------------------------------------------------------------------------- #
async def _scenario_stop(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = _seed_execution(dsn, "exe_idem_stop")
    key = _key()

    first = await api.post(f"/executions/{execution_id}/stop", token=admin, idempotency_key=key)
    assert first.status == 200, first.raw
    assert first.data["execution"]["status"] == "running"
    audits = _fetch_all(
        dsn, "SELECT id FROM dfc_audit WHERE action = %s AND target LIKE %s",
        ("停止执行", f"%{execution_id}%"),
    )
    assert len(audits) == 1, audits
    revisions = _fetch_all(
        dsn, "SELECT control_revision FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    assert revisions[0]["control_revision"] == 1

    replay = await api.post(f"/executions/{execution_id}/stop", token=admin, idempotency_key=key)
    assert replay.status == 200, replay.raw
    assert replay.data == first.data, (first.data, replay.data)
    # 重放是读回执：不写第二条审计、不再推 revision
    audits = _fetch_all(
        dsn, "SELECT id FROM dfc_audit WHERE action = %s AND target LIKE %s",
        ("停止执行", f"%{execution_id}%"),
    )
    assert len(audits) == 1, audits
    revisions = _fetch_all(
        dsn, "SELECT control_revision FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    assert revisions[0]["control_revision"] == 1

    # 异体（多带一个 note）→ 409
    conflict = await api.post(
        f"/executions/{execution_id}/stop", token=admin, body={"note": "再点一次"},
        idempotency_key=key,
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict"


def test_execution_stop_replays_without_second_audit(api_db: str) -> None:
    _run(api_db, _scenario_stop)


# --------------------------------------------------------------------------- #
# 5/6. 业务失败要交还键：同一个键再试拿到业务结论，而不是 idempotency.conflict
# --------------------------------------------------------------------------- #
async def _scenario_business_failure_releases_key(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    offline_key = _key()
    missing = await api.post(
        "/flows/flow_ghost/offline", token=admin, body={}, idempotency_key=offline_key
    )
    assert missing.status == 404, missing.raw
    assert missing.err == "flow.not_found", missing.err
    again = await api.post(
        "/flows/flow_ghost/offline", token=admin, body={}, idempotency_key=offline_key
    )
    assert again.status == 404 and again.err == "flow.not_found", again.raw
    assert _fetch_all(dsn, "SELECT key FROM dfc_idempotency") == []

    lineage_key = _key()
    incomplete = await api.post(
        "/lineage/unknown", token=admin, body={"field": "pay_flag"}, idempotency_key=lineage_key
    )
    assert incomplete.status == 400, incomplete.raw
    assert incomplete.err == "lineage.fields_required", incomplete.err
    replay = await api.post(
        "/lineage/unknown", token=admin, body={"field": "pay_flag"}, idempotency_key=lineage_key
    )
    assert replay.status == 400 and replay.err == "lineage.fields_required", replay.raw


def test_business_failure_releases_key(api_db: str) -> None:
    _run(api_db, _scenario_business_failure_releases_key)


# --------------------------------------------------------------------------- #
# 7. POST /roles：同键重放不建第二个角色，异体 409
# --------------------------------------------------------------------------- #
async def _scenario_roles(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    key = _key()
    # 契约 §9.9.1：角色的 CAS 基线只能从 `GET /permissions` 取，建角色必须给
    revision = await api.permission_revision(admin)
    body = {"key": "idem_role", "name": "幂等角色", "expected_permission_revision": revision}

    first = await api.post("/roles", token=admin, body=body, idempotency_key=key)
    assert first.status == 201, first.raw
    assert first.data["key"] == "idem_role", first.data

    replay = await api.post("/roles", token=admin, body=body, idempotency_key=key)
    assert replay.status == 201, replay.raw
    assert replay.data == first.data, (first.data, replay.data)
    assert len(_fetch_all(dsn, "SELECT key FROM dfc_role WHERE key = %s", ("idem_role",))) == 1

    conflict = await api.post(
        "/roles",
        token=admin,
        body={"key": "idem_role", "name": "改了名字", "expected_permission_revision": revision},
        idempotency_key=key,
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict"


def test_role_create_replays_and_conflicts(api_db: str) -> None:
    _run(api_db, _scenario_roles)


# --------------------------------------------------------------------------- #
# 8. `ConnDatabase` 只是接线适配器：action 里已写入的行必须随业务异常一起回滚
# --------------------------------------------------------------------------- #
_CANARY_ACTION = "幂等回滚探针"


async def _scenario_action_rollback(dsn: str) -> None:
    db = Database(dsn, name="test-idempotency-api-rollback", min_size=1, max_size=2)
    await db.open()
    try:
        user = await db.fetch_one(
            "SELECT id, account, name, role FROM dfc_user WHERE role = 'super' LIMIT 1"
        )
        assert user, "测试库里没有 super 账号"
        key = _key()

        async def failing(conn: Any) -> Any:
            wrapped = idem_service.ConnDatabase(conn)
            # 先真写一行（经 ConnDatabase.transaction() 的 SAVEPOINT），再抛业务异常
            async with wrapped.transaction() as inner:
                await audit_service.record_for(
                    None,
                    user,
                    _CANARY_ACTION,
                    "rollback_probe",
                    conn=idem_service.ConnDatabase(inner),
                )
            raise ApiError("flow.not_runnable", "流程还没发布")

        with pytest.raises(ApiError):
            await idem_service.run(
                db,
                user=user,
                method="POST",
                canonical_path="/rollback_probe",
                key=key,
                request_body={"probe": 1},
                action=failing,
            )

        # 外层事务整体回滚：action 里写的行和幂等行都不许留半成品
        assert (
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", (_CANARY_ACTION,)
            )
            == 0
        )
        assert (
            await db.fetch_value("SELECT count(*) FROM dfc_idempotency WHERE key = %s", (key,))
            == 0
        )

        # 键被交还：同一个键能重新提交并成功（不是 conflict / in_progress）
        async def succeed(conn: Any) -> tuple[int, dict[str, Any]]:
            return 201, {"probe": "ok"}

        retried = await idem_service.run(
            db,
            user=user,
            method="POST",
            canonical_path="/rollback_probe",
            key=key,
            request_body={"probe": 1},
            action=succeed,
        )
        assert retried.replayed is False
        assert retried.status == 201 and retried.data == {"probe": "ok"}

        # 结果未知的异常（非 ApiError）：保留 in_progress，同样不留半成品行
        unknown_key = _key()

        async def crashing(conn: Any) -> Any:
            await audit_service.record_for(
                None,
                user,
                _CANARY_ACTION,
                "rollback_probe",
                conn=idem_service.ConnDatabase(conn),
            )
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError):
            await idem_service.run(
                db,
                user=user,
                method="POST",
                canonical_path="/rollback_probe",
                key=unknown_key,
                request_body={"probe": 2},
                action=crashing,
            )
        assert (
            await db.fetch_value(
                "SELECT count(*) FROM dfc_audit WHERE action = %s", (_CANARY_ACTION,)
            )
            == 0
        )
        assert (
            await db.fetch_value(
                "SELECT state FROM dfc_idempotency WHERE key = %s", (unknown_key,)
            )
            == "in_progress"
        )
    finally:
        await db.close()


def test_action_exception_rolls_back_without_partial_rows(api_db: str) -> None:
    support.run(lambda: _scenario_action_rollback(api_db))


# --------------------------------------------------------------------------- #
# 9. 夹具的自动补键不是「无条件补」：显式 `idempotency_key=None` 必须真没发键
# --------------------------------------------------------------------------- #
async def _scenario_autokey_is_explicit(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    seen: list[dict[str, str]] = []
    real_fetch = api._client.fetch

    async def spy(url: str, **kwargs: Any):
        seen.append(
            {str(k).lower(): str(v) for k, v in dict(kwargs.get("headers") or {}).items()}
        )
        return await real_fetch(url, **kwargs)

    api._client.fetch = spy  # type: ignore[method-assign]
    try:
        auto = await api.post("/datasources", token=admin, body=_pg_body("自动键"))
        assert auto.status == 201, auto.raw
        assert "idempotency-key" in seen[-1], seen[-1]

        seen.clear()
        explicit = await api.post(
            "/datasources", token=admin, body=_pg_body("显式无键"), idempotency_key=None
        )
        assert explicit.status == 400, explicit.raw
        assert explicit.err == "common.bad_param", explicit.err
        assert "idempotency-key" not in seen[-1], seen[-1]
    finally:
        api._client.fetch = real_fetch


def test_autokey_skips_header_when_explicitly_disabled(api_db: str) -> None:
    _run(api_db, _scenario_autokey_is_explicit)


# --------------------------------------------------------------------------- #
# 10. POST /models：同键重放不建第二个模型，异体 409（键依据总则 :450/:1573）
# --------------------------------------------------------------------------- #
async def _scenario_model(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    key = _key()
    body = {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "name": "幂等模型",
    }

    first = await api.post("/models", token=admin, body=body, idempotency_key=key)
    assert first.status == 201, first.raw
    model_id = first.data["id"]
    assert first.data["draft_revision"] == 1, first.data

    replay = await api.post("/models", token=admin, body=body, idempotency_key=key)
    assert replay.status == 201, replay.raw
    assert replay.data == first.data, (first.data, replay.data)
    rows = _fetch_all(dsn, "SELECT id FROM dfc_model")
    assert [row["id"] for row in rows] == [model_id], rows

    conflict = await api.post(
        "/models", token=admin, body={**body, "name": "改了名字"}, idempotency_key=key
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict", conflict.err
    assert len(_fetch_all(dsn, "SELECT id FROM dfc_model")) == 1


def test_model_create_replays_and_conflicts(api_db: str) -> None:
    _run(api_db, _scenario_model)


# --------------------------------------------------------------------------- #
# 11. 幂等键只认 header：body 里出现 idempotency_key 一律 400（契约 :362）
#     12-04 合同取消了 body 兜底，不提取、忽略或归一。
# --------------------------------------------------------------------------- #
async def _scenario_body_key_rejected(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    body = {**_pg_body("体键源"), "idempotency_key": _key()}

    rejected = await api.post("/datasources", token=admin, body=body, idempotency_key=_key())
    assert rejected.status == 400, rejected.raw
    assert rejected.err == "common.bad_param", rejected.err
    assert "idempotency_key" in rejected.message, rejected.message

    rows = _fetch_all(dsn, "SELECT id FROM dfc_datasource WHERE name = %s", ("体键源",))
    assert rows == [], rows


def test_body_idempotency_key_is_rejected(api_db: str) -> None:
    _run(api_db, _scenario_body_key_rejected)
