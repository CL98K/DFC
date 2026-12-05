"""撤权后的缓存窗口：不得放行敏感操作，多进程下也必须一致。

设计口径（`docs/design/接口契约.md`）：

- :1555 / :1593 撤权屏障：移除成员、收回模块授权之后，**缓存窗口内也不得再放行
  敏感操作**（读敏感明细、写操作）；权限快照只能整体发布，不得出现「版本号已新、
  矩阵还旧」的半新状态。
- §5.5.4 判权失败必须 fail closed：读不到权限版本时拒绝服务，而不是沿用旧矩阵。

本文件按三个面覆盖：

1. 空间动作缓存：成员 `module_actions` 收回后，同一进程的下一次请求就必须 403；
2. 角色模块缓存：角色 17 个模块布尔收回后，模块级端点下一次请求必须 403；
3. 不可核验/跨进程：`PermissionGate` 加载期间版本漂移或读库失败时必须拒绝发布旧
   矩阵；A 实例撤权后 B 实例的 HTTP 必须立刻 403、B 实例的 WS 订阅必须被撤销。

跨机网络分区、真实的多机时钟漂移本机无法制造，见各用例注释与汇报。
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Any

import pytest
from tornado.websocket import websocket_connect

import support
from dfc.services.auth import perm
from dfc.store.pg import Database

import test_datasource_catalog as catalog
import test_multi_instance_ordering as multi
import test_node_api as base
import test_ws_http_snapshot_parity as parity

ADMIN_PASSWORD = support.ADMIN_PASSWORD
USER_PASSWORD = "DfcUser#2026"

USER_ACCOUNT = "perm_cached_user"
WORKSPACE_NAME = "perm-cache-ws"


# --------------------------------------------------------------------------- #
# 公共小工具
# --------------------------------------------------------------------------- #
@pytest.fixture()
def pair(api_db: str, tmp_path):
    """两个真实实例（A/B），同一个 DSN、不同端口；与多实例文件同款。"""
    started: list[Any] = []
    try:
        for name in ("a", "b"):
            started.append(multi._start_instance(api_db, tmp_path / f"instance-{name}.log"))
        yield started[0], started[1]
    finally:
        for instance in started:
            instance.stop()


async def _user_id(dsn: str, account: str) -> str:
    row = multi._fetch_one(dsn, "SELECT id FROM dfc_user WHERE account=%s", (account,))
    assert row is not None, f"用户 {account} 不存在"
    return str(row[0])


async def _revision_in_db(dsn: str) -> int:
    row = multi._fetch_one(
        dsn,
        "SELECT value FROM dfc_setting WHERE key=%s",
        (perm.PERMISSION_REVISION_KEY,),
    )
    assert row is not None, "dfc_setting 里没有权限版本号"
    return int(row[0])


def _all_modules(**granted: bool) -> dict[str, bool]:
    table = {module_id: False for module_id in perm.MODULE_IDS}
    table.update(granted)
    return table


async def _create_role(api: support.Api, admin: str, key: str) -> None:
    """`copy_from=normal` 建一个自定义角色（与 `test_datasource_catalog` 同口径）。"""
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": key,
            "name": key,
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw


async def _set_modules(api: support.Api, admin: str, key: str, granted: dict[str, bool]) -> int:
    """整体覆盖角色的 17 个模块布尔，返回新的权限版本。"""
    before = await api.permission_revision(admin)
    resp = await api.put(
        f"/permissions/{key}",
        token=admin,
        body={
            "modules": _all_modules(**granted),
            "expected_permission_revision": before,
        },
    )
    assert resp.status == 200, resp.raw
    after = int(resp.json["data"]["permission_revision"])
    assert after > before, "改动模块授权必须推进权限版本"
    return after


async def _create_workspace(api: support.Api, admin: str) -> dict[str, Any]:
    created = await api.post(
        "/workspaces",
        token=admin,
        idempotency_key=str(uuid.uuid4()),
        body={"name": WORKSPACE_NAME, "direction": "datasource"},
    )
    assert created.status == 201, created.raw
    wid = str(created.json["data"]["id"])
    detail = await api.get(f"/workspaces/{wid}", token=admin)
    assert detail.status == 200, detail.raw
    payload = dict(detail.json["data"])
    payload["id"] = wid
    return payload


async def _put_member(
    api: support.Api,
    admin: str,
    wid: str,
    user_id: str,
    *,
    etag: str,
    module_actions: dict[str, list[str]] | None = None,
    status: str = "active",
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "status": status,
        "expected_permission_revision": await api.permission_revision(admin),
    }
    # 契约 §9.9.2：PUT 体里 `module_actions` 必填（撤权即 `{}`）
    body["module_actions"] = module_actions or {}
    resp = await api.put(
        f"/workspaces/{wid}/members/{user_id}",
        token=admin,
        headers={"If-Match": etag},
        idempotency_key=str(uuid.uuid4()),
        body=body,
    )
    assert resp.status == 200, resp.raw
    return dict(resp.json["data"])


async def _seed_datasource(dsn: str, ds_id: str, wid: str, created_by: str) -> None:
    """空间内建 `cat_perm` 分类 + 一条数据源行（`cat_test` 是 ws_test 的全局主键，不能复用）。"""
    await catalog._execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, created_by, created_at)"
        " VALUES ('cat_perm', %s, '默认分类', false, %s, now())",
        (wid, created_by),
    )
    await catalog._execute(
        dsn,
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, last_probe, created_at, updated_at, source_class,"
        " workspace_id, category_id)"
        " VALUES (%s, '订单库', 'postgresql', 'PostgreSQL', '10.0.0.31', 'shop', 'reader',"
        " 'connected', 0, now(), now(), now(), 'sql', %s, 'cat_perm')",
        (ds_id, wid),
    )


def _ids(resp: support.Response) -> list[str]:
    assert isinstance(resp.data, list), resp.raw
    return [str(item["id"]) for item in resp.data]


# --------------------------------------------------------------------------- #
# 1. 空间动作缓存：成员 module_actions 撤权后立刻生效
# --------------------------------------------------------------------------- #
async def _scenario_member_module_actions(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    role_key = "perm_space"
    await _create_role(api, admin, role_key)
    await _set_modules(api, admin, role_key, {"datasource": True})
    await api.create_user(admin, USER_ACCOUNT, role=role_key, password=USER_PASSWORD)
    uid = await _user_id(dsn, USER_ACCOUNT)
    user = await api.login_token(USER_ACCOUNT, USER_PASSWORD)

    workspace = await _create_workspace(api, admin)
    wid = workspace["id"]
    granted = await _put_member(
        api,
        admin,
        wid,
        uid,
        etag=workspace["member_etag"],
        module_actions={"datasource": ["read", "update", "probe"]},
    )
    await _seed_datasource(dsn, "ds_perm", wid, uid)

    # 撤权前：读敏感明细、写操作都放行（写探针用空 body，避免真的改数据）
    read = await api.get(f"/datasources?workspace_id={wid}", token=user)
    assert read.status == 200, read.raw
    assert _ids(read) == ["ds_perm"], read.raw
    tables = await api.get("/datasources/ds_perm/tables", token=user)
    assert tables.status == 200, tables.raw
    write = await api.put("/datasources/ds_perm", token=user, body={})
    assert write.status != 403, f"撤权前的写探针不该被拒：{write.status} {write.raw}"

    # 收回动作（不删成员）：下一次请求就必须 403，不能等缓存窗口
    revoked = await _put_member(
        api,
        admin,
        wid,
        uid,
        etag=granted["etag"],
        module_actions={},
    )
    assert int(revoked["permission_revision"]) > int(granted["permission_revision"])

    read = await api.get(f"/datasources?workspace_id={wid}", token=user)
    assert read.status == 403, read.raw
    assert read.err == "auth.forbidden", read.raw
    tables = await api.get("/datasources/ds_perm/tables", token=user)
    assert tables.status == 403, tables.raw
    write = await api.put("/datasources/ds_perm", token=user, body={})
    assert write.status == 403, write.raw

    row = multi._fetch_one(
        dsn,
        "SELECT module_actions FROM dfc_workspace_member WHERE workspace_id=%s AND user_id=%s",
        (wid, uid),
    )
    assert row is not None and str(row[0]) in ("{}", ""), row

    # 移除成员：空间本身也不可见了（404，不借状态码确认资源存在）
    await _put_member(api, admin, wid, uid, etag=revoked["etag"], status="removed")
    gone = await api.get(f"/datasources?workspace_id={wid}", token=user)
    assert gone.status == 404, gone.raw
    assert gone.err == "workspace.not_found", gone.raw
    detail = await api.get("/datasources/ds_perm", token=user)
    assert detail.status == 404, detail.raw
    assert detail.err == "datasource.not_found", detail.raw


def test_member_module_actions_revoked_take_effect_immediately(api_db: str, monkeypatch) -> None:
    base._run(api_db, monkeypatch, _scenario_member_module_actions)


# --------------------------------------------------------------------------- #
# 2. 角色模块缓存：模块级端点撤权后立刻生效
# --------------------------------------------------------------------------- #
async def _scenario_role_module_revocation(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    role_key = "perm_module"
    await _create_role(api, admin, role_key)
    await _set_modules(api, admin, role_key, {"datasource": True, "node": True})
    await api.create_user(admin, USER_ACCOUNT, role=role_key, password=USER_PASSWORD)
    user = await api.login_token(USER_ACCOUNT, USER_PASSWORD)
    baseline = await _revision_in_db(dsn)

    # 撤权前两个模块级端点都放行
    assert (await api.get("/datasources", token=user)).status == 200
    assert (await api.get("/nodes", token=user)).status == 200

    after = await _set_modules(api, admin, role_key, {})
    assert after > baseline

    # 同一进程、同一连接池、没有任何缓存窗口：下一次请求必须 403
    for path in ("/datasources", "/nodes"):
        resp = await api.get(path, token=user)
        assert resp.status == 403, (path, resp.raw)
        assert resp.err == "auth.forbidden", (path, resp.raw)

    # 无关的写操作同样进不来（模块级判权先于一切参数解析）
    created = await api.post(
        "/datasources",
        token=user,
        body={"name": "nope", "type": "postgresql", "workspace_id": "ws_x"},
    )
    assert created.status == 403, created.raw
    # 恢复只读授权后立刻可用，证明 403 来自缓存刷新而不是别的状态
    await _set_modules(api, admin, role_key, {"datasource": True})
    assert (await api.get("/datasources", token=user)).status == 200


def test_role_module_revocation_takes_effect_immediately(api_db: str, monkeypatch) -> None:
    base._run(api_db, monkeypatch, _scenario_role_module_revocation)


# --------------------------------------------------------------------------- #
# 3. PermissionGate：加载期间版本漂移必须拒绝发布（整体发布 / fail closed）
# --------------------------------------------------------------------------- #
async def _scenario_reload_rejects_spanning_revision(
    api: support.Api, dsn: str, monkeypatch
) -> None:
    gate = perm.PermissionGate()
    async with Database(dsn) as db:
        await gate.reload(db)
        assert gate.revision >= 0
        assert gate.modules_of("normal"), "正常角色应该至少有一个模块"

        counter = {"n": 10_000}

        async def _drifting(_db: Any) -> int:
            counter["n"] += 1
            return counter["n"]

        monkeypatch.setattr(perm, "current_revision", _drifting)
        with pytest.raises(perm.PermissionSnapshotUnstable):
            await gate.reload(db)
        # 三次重试都不稳定 → 不得发布任何矩阵，缓存回到「未加载」
        assert gate.revision == -1
        assert gate.modules_of("normal") == frozenset()
        assert gate.member_actions("u", "ws_any") is None

        # 版本稳定后可以重新发布（失败不是永久毒化）
        async def _stable(_db: Any) -> int:
            return 424_242

        monkeypatch.setattr(perm, "current_revision", _stable)
        await gate.reload(db)
        assert gate.revision == 424_242
        assert gate.modules_of("normal")


def test_reload_refuses_snapshot_spanning_revisions(api_db: str, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        await _scenario_reload_rejects_spanning_revision(api, dsn, monkeypatch)

    base._run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# 4. PermissionGate：版本号读不到时 fail closed（不得吞异常当成「一致」）
# --------------------------------------------------------------------------- #
async def _scenario_unreadable_revision_fails_closed(
    api: support.Api, dsn: str, monkeypatch
) -> None:
    gate = perm.PermissionGate()
    async with Database(dsn) as db:
        await gate.reload(db)
        assert gate.revision >= 0

        async def _broken(_db: Any) -> int:
            raise RuntimeError("permission revision unreadable")

        monkeypatch.setattr(perm, "current_revision", _broken)
        # 旧实现把异常吞成 -1，于是 ensure_fresh 会「重载成空矩阵」并返回成功；
        # 现在必须把异常抛给调用方（HTTP prepare / WS 复查据此 fail closed）。
        with pytest.raises(RuntimeError):
            await gate.ensure_fresh(db)


def test_unreadable_revision_is_not_swallowed(api_db: str, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        await _scenario_unreadable_revision_fails_closed(api, dsn, monkeypatch)

    base._run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# 5. 双实例：A 撤权 → B 的 HTTP 立刻 403、B 的 WS 订阅被撤销
# --------------------------------------------------------------------------- #
def test_two_instances_revocation_denies_http_and_stops_ws(pair, api_db: str, monkeypatch) -> None:
    inst_a, inst_b = pair

    async def _main() -> None:
        api_a = multi._api(inst_a)
        api_b = multi._api(inst_b)
        admin = await api_a.ready_token()
        role_key = "perm_multi"
        await _create_role(api_a, admin, role_key)
        await _set_modules(
            api_a, admin, role_key, {"datasource": True, "node": True, "workspace": True}
        )
        await api_a.create_user(admin, USER_ACCOUNT, role=role_key, password=USER_PASSWORD)
        uid = await _user_id(api_db, USER_ACCOUNT)
        user = await api_a.login_token(USER_ACCOUNT, USER_PASSWORD)

        workspace = await _create_workspace(api_a, admin)
        wid = workspace["id"]
        member = await _put_member(
            api_a,
            admin,
            wid,
            uid,
            etag=workspace["member_etag"],
            module_actions={"datasource": ["read"]},
        )
        await _seed_datasource(api_db, "ds_perm", wid, uid)
        baseline = await _revision_in_db(api_db)

        # B 进程：WS 订阅 nodes 成功
        client = await parity._connect(api_b, user)
        try:
            answer = await parity._subscribe_nodes(client, {"topic": "nodes", "page": 1, "size": 50})
            assert isinstance(answer, dict)
            # B 进程：撤权前空间读放行（B 的 gate 缓存里是该成员的动作）
            listed = await api_b.get(f"/datasources?workspace_id={wid}", token=user)
            assert listed.status == 200, listed.raw

            # A 进程收回成员的空间动作；B 进程立即拒绝（不得等缓存窗口）
            revoked = await _put_member(
                api_a, admin, wid, uid, etag=member["etag"], module_actions={}
            )
            assert int(revoked["permission_revision"]) > baseline
            listed = await api_b.get(f"/datasources?workspace_id={wid}", token=user)
            assert listed.status == 403, listed.raw
            assert listed.err == "auth.forbidden", listed.raw

            # A 进程收回角色模块授权（node）；B 进程的 WS 订阅必须被撤销
            await _set_modules(api_a, admin, role_key, {})
            frame = await client.read_event("topic.revoked", timeout=20.0)
            data = frame["data"]
            assert data["payload"]["topic"] == "nodes", frame
            nodes = await api_b.get("/nodes", token=user)
            assert nodes.status == 403, nodes.raw

            # 恢复模块级授权后移除成员：B 进程连空间都看不见（404，而非 403）
            await _set_modules(api_a, admin, role_key, {"datasource": True, "workspace": True})
            await _put_member(api_a, admin, wid, uid, etag=revoked["etag"], status="removed")
            gone = await api_b.get(f"/datasources?workspace_id={wid}", token=user)
            assert gone.status == 404, gone.raw
            assert gone.err == "workspace.not_found", gone.raw
            detail = await api_b.get(f"/workspaces/{wid}", token=user)
            assert detail.status == 404, detail.raw
        finally:
            client.close()

    support.run(_main)


# --------------------------------------------------------------------------- #
# 6. WS：权限无法核验时必须 fail closed（不发旧矩阵的增量）
# --------------------------------------------------------------------------- #
def test_ws_fails_closed_when_permission_unverifiable(api_db: str, monkeypatch) -> None:
    from dfc.web.handlers import ws as ws_handler

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            admin = await api.ready_token()
            client = await parity._connect(api, admin)
            try:
                await parity._subscribe_nodes(client, {"topic": "nodes", "page": 1, "size": 50})

                async def _broken(_db: Any) -> int:
                    raise RuntimeError("permission revision unreadable")

                monkeypatch.setattr(ws_handler.snapshot_provider, "revision", _broken)
                db = ws_handler._RUNTIME.hub._db
                await ws_handler._recheck_revision(db)
                frame = await client.read_until("closing", timeout=10.0)
                assert frame["data"]["reason"] == "permission unverifiable", frame
                assert int(frame["data"]["code"]) == int(ws_handler.ws.CLOSE_POLICY), frame
            finally:
                client.close()

    support.run(_main)
