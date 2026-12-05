"""D-155 回归：幂等回放前必须复核对象「仍存在且当前用户仍可见」（handler 级）。

服务层的语义由 `tests/integration/test_idempotency_replay_visibility.py` 直接验证；
本文件走真实 HTTP，证明 `dfc/web/handlers/**` 的调用点确实把 `replay_guard` 接上了：

- 首放成功 → 对象被删除 → 同键重放 404 `resource.not_found`，响应体不再回放旧结果，
  副作用没有重跑（审计行数不变、资源没有被"复活"）；
- 对象仍在 → 同键重放仍 200，与首放响应逐字段相同，且对象状态没有被再推进一次。

选 `PUT /resources/{rid}` 作为探针，是因为该 handler 在受理幂等之前**不预读**资源，
对象删除后只有 `replay_guard` 能拦住重放——正是 D-155 描述的缺口。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

import support

from dfc.store.pg import Database
from dfc.web.handlers.ext import resources as resource_handlers

DOMAIN_ROUTES = list(resource_handlers.ROUTES)
DEFAULT_WORKSPACE = "ws_test"


def _mount_routes(monkeypatch) -> None:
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


def _key() -> str:
    return str(uuid.uuid4())


def _schema() -> dict[str, Any]:
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
        ]
    }


async def _create(api: Any, token: str, name: str) -> dict[str, Any]:
    body = {
        "workspace_id": DEFAULT_WORKSPACE,
        # 资产头 `category_id` 非空且外键指向同空间分类（契约要求显式给业务分类）
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "source_kind": "manual",
        "schema": _schema(),
        "unique_key": ["sku"],
    }
    resp = await api.post(
        "/resources", token=token, headers={"Idempotency-Key": _key()}, body=body
    )
    assert resp.status == 201, resp.raw
    return resp.data


class _Read:
    """一次性只读连接，用于校验副作用与幂等行。"""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._db: Database | None = None

    async def __aenter__(self) -> Database:
        self._db = Database(self._dsn, name="dfc-test-replay-guard", min_size=1, max_size=2)
        await self._db.open()
        return self._db

    async def __aexit__(self, *exc: Any) -> None:
        assert self._db is not None
        await self._db.close()


async def _audit_count(dsn: str, rid: str) -> int:
    async with _Read(dsn) as db:
        return await db.fetch_value(
            "SELECT count(*) FROM dfc_audit WHERE target = %s", (f"resource:{rid}",)
        )


async def _idem_row(dsn: str, key: str) -> dict[str, Any]:
    async with _Read(dsn) as db:
        row = await db.fetch_one(
            "SELECT state, response_status, response_json FROM dfc_idempotency WHERE key = %s",
            (key,),
        )
    assert row is not None, "幂等行不该消失"
    return row


async def _resource_state(dsn: str, rid: str) -> dict[str, Any] | None:
    async with _Read(dsn) as db:
        return await db.fetch_one(
            "SELECT id, revision, deleted_at FROM dfc_resource WHERE id = %s", (rid,)
        )


# --------------------------------------------------------------------------- #
# 1. 对象被删 → 同键重放 404，不回放旧结果、不重跑副作用
# --------------------------------------------------------------------------- #
async def _scenario_replay_after_delete(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "会被删掉的字典")
    rid = created["id"]
    audits_after_create = await _audit_count(dsn, rid)

    key = _key()
    first_headers = {"Idempotency-Key": key, "If-Match": '"resource-1"'}
    first = await api.put(
        f"/resources/{rid}", token=token, headers=first_headers, body={"name": "改名一次"}
    )
    assert first.status == 200, first.raw
    assert first.data["revision"] == 2
    # 首放真的改了对象：审计多一条（建资源本身也会记一条同 target 的审计）
    assert await _audit_count(dsn, rid) == audits_after_create + 1

    gone = await api.delete(
        f"/resources/{rid}",
        token=token,
        headers={"Idempotency-Key": _key(), "If-Match": '"resource-2"'},
    )
    assert gone.status == 200, gone.raw
    audits_after_delete = await _audit_count(dsn, rid)

    # 同一个幂等键、同一个请求体重放：对象已不可见 → 404，且不得回放首放的旧结果
    replay = await api.put(
        f"/resources/{rid}", token=token, headers=first_headers, body={"name": "改名一次"}
    )
    assert replay.status == 404, replay.raw
    assert replay.err == "resource.not_found"
    assert "改名一次" not in replay.raw, "404 不得泄漏已删除对象的旧结果"

    # 幂等行仍是首放的 200 结果：守卫拦截既不写回、也不改写已存响应
    row = await _idem_row(dsn, key)
    assert row["state"] == "completed"
    assert row["response_status"] == 200
    assert "改名一次" in json.dumps(row["response_json"], ensure_ascii=False)

    # 副作用没有重跑：审计行数不变，资源也没有被"复活"
    assert await _audit_count(dsn, rid) == audits_after_delete
    state = await _resource_state(dsn, rid)
    assert state is not None and state["deleted_at"] is not None


# --------------------------------------------------------------------------- #
# 2. 对象仍在 → 同键重放仍 200，原样回放且不再推进状态
# --------------------------------------------------------------------------- #
async def _scenario_replay_while_visible(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    created = await _create(api, token, "还在的字典")
    rid = created["id"]

    key = _key()
    headers = {"Idempotency-Key": key, "If-Match": '"resource-1"'}
    first = await api.put(
        f"/resources/{rid}", token=token, headers=headers, body={"name": "改名一次"}
    )
    assert first.status == 200, first.raw
    audits_after_first = await _audit_count(dsn, rid)

    replay = await api.put(
        f"/resources/{rid}", token=token, headers=headers, body={"name": "改名一次"}
    )
    assert replay.status == 200, replay.raw
    assert replay.data == first.data, "重放必须原样回放首放响应"

    # 没有第二次改名：审计没多一条，revision 也没被推进到 3
    assert await _audit_count(dsn, rid) == audits_after_first
    state = await _resource_state(dsn, rid)
    assert state is not None and state["revision"] == 2 and state["deleted_at"] is None

    # 同一个键换请求体 → 仍然是幂等冲突，守卫不参与这条路径
    conflict = await api.put(
        f"/resources/{rid}", token=token, headers=headers, body={"name": "换个名字"}
    )
    assert conflict.status == 409, conflict.raw
    assert conflict.err == "idempotency.conflict"


def test_idempotent_replay_after_object_deleted(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_after_delete)


def test_idempotent_replay_while_object_visible(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_replay_while_visible)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
