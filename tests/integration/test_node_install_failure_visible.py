"""部署被受理侧拒绝时必须留下可见痕迹（task-47）。

用户口径（2026-12-03）：「这台 wsl 从来没部署成功，也没有任何解释，现在想删也删不掉」。

改动前的行为：节点登记时 `os`/`arch` 允许留空（`dfc/services/node/node.py::create_node`
不传按「未提供」落 NULL），而 install 受理必须先知道平台才能挑安装包
（`dfc/services/node/operations.py::_frozen_artifact` → `bootstrap.plan` 抛
`node.platform_unset`）。异常发生在事务内，`idempotency.run` 整体回滚：

- `dfc_node_operation` 一行都没有（`ck_node_operation_artifact` 等约束本来也不允许
  记录一条「平台未知的 install 意图」）；
- 节点行的 `last_error` 没被写；
- 审计没有记录；
- 前端只弹一次 toast，刷新后什么都看不到。

于是「没上报平台 → 装不了 → 更不会上报平台」形成死锁，且全程没有任何解释。

本文件固化修复后的判据：受理拒绝（`node.platform_unset` / `node.platform_unsupported`）
必须
1) 在回执里说清「这次部署没有登记、没向目标机派发」，并给 `data.next_step`；
2) 在 `dfc_node.last_error` 留下可读原因（带错误码）；
3) 在审计里留一条「受理节点部署被拒」；
4) **不伪造** `dfc_node_operation` 行。

不覆盖：前端持久提示条（Vue 侧 `registerRefusal`，见 `web/src/components/prod/NodeOperations.vue`）；
真机执行器的安装行为。
"""

from __future__ import annotations

import base64
import json
import uuid
import zlib
from typing import Any

import psycopg
import pytest

import support

from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
    + list(node_identity_handlers.ROUTES)
)

ROOTS_LINUX = ["/opt/dfc", "/srv/dfc"]
ROOTS_WINDOWS = ["C:\\DFC"]
REGISTERED_DIR = "/opt/dfc/never-installed"
REGISTERED_DIR_WINDOWS = "C:\\DFC\\app"
#: 每个节点必须登记受保护目录，否则受理侧先以 `node.operation_invalid` 拒绝安装
#: （`install_policy` 的 fail-closed），到不了平台判定这一步。清单允许混写风格。
PROTECTED = ["/opt/dfc/data", "/opt/dfc/nats", "C:\\DFC\\data"]
NODE_IDS = ("refused-unset", "refused-unsupported")


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(ROOTS_WINDOWS))
    monkeypatch.setenv(
        "DFC_NODE_PROTECTED_PATHS", json.dumps({node_id: PROTECTED for node_id in NODE_IDS})
    )


def _mount_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: pytest.MonkeyPatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _seeded_ip(node_id: str) -> str:
    n = zlib.crc32(node_id.encode("utf-8")) % 250 + 2
    return f"10.68.{(zlib.crc32(node_id.encode('utf-8')) // 250) % 250}.{n}"


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            columns = [d.name for d in cur.description or ()]
            row = await cur.fetchone()
            return dict(zip(columns, row)) if row is not None else None


async def _fetch_value(dsn: str, sql: str, params: tuple = ()) -> Any:
    row = await _fetch_one(dsn, sql, params)
    assert row is not None
    return next(iter(row.values()))


async def _seed_node(
    dsn: str,
    node_id: str,
    *,
    os_name: str | None = None,
    arch: str | None = None,
    control_revision: int = 2,
    install_dir: str = REGISTERED_DIR,
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " registered_at, heartbeat_at, os, arch, quota_source, quota_revision,"
        " control_revision, install_dir, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'pending', 1, 0, '2.0.0', now(), NULL, %s, %s,"
        " 'cpu_default', 0, %s, %s, 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点-{node_id}",
            _seeded_ip(node_id),
            os_name,
            arch,
            control_revision,
            install_dir,
        ),
    )


async def _register_install(api: Any, token: str, node_id: str, revision: int) -> Any:
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body={
            "operation_id": str(uuid.uuid4()),
            "kind": "install",
            "components": ["worker"],
            "expected_control_revision": revision,
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )


async def _assert_refusal_is_visible(
    dsn: str, node_id: str, resp: Any, *, code: str, status: int = 409
) -> None:
    """两种拒绝共用的可见性判据：回执、last_error、审计、无操作行。

    `node.platform_unset` 在错误登记表里是 409（状态冲突：节点缺平台，补上即可）；
    `node.platform_unsupported` 没有登记，走到 `ApiError` 的默认 400（请求的这组平台
    本身不受理）。两者都必须把原因落到节点行与审计里。
    """
    assert resp.status == status, resp.raw
    assert resp.err == code, resp.raw
    assert resp.data["install_registered"] is False, resp.raw
    assert resp.data["next_step"] == "install_executor_on_target", resp.raw
    assert "没有登记" in resp.message or "未登记" in resp.message, resp.message

    node = await _fetch_one(dsn, "SELECT last_error FROM dfc_node WHERE id = %s", (node_id,))
    assert node is not None
    assert node["last_error"], "部署被拒必须写进节点 last_error，否则刷新后用户看不到任何解释"
    assert code in node["last_error"]
    assert "未登记" in node["last_error"]

    audit = await _fetch_one(
        dsn,
        "SELECT action, target, target_kind, target_id, result FROM dfc_audit"
        " WHERE action = '受理节点部署被拒' AND target_id = %s",
        (node_id,),
    )
    assert audit is not None, "拒绝必须审计留痕（谁、何时、哪个节点、什么码）"
    assert audit["target_kind"] == "node"
    assert code in (audit["target"] or "")

    count = await _fetch_value(
        dsn, "SELECT count(*) FROM dfc_node_operation WHERE node_id = %s", (node_id,)
    )
    assert count == 0, "平台未知的 install 不能伪造操作行"


def test_install_refused_platform_unset_is_visible(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "refused-unset"
        await _seed_node(dsn, node_id)

        resp = await _register_install(api, token, node_id, 2)
        await _assert_refusal_is_visible(dsn, node_id, resp, code="node.platform_unset")

    _run(api_db, monkeypatch, scenario)


def test_install_refused_platform_unsupported_is_visible(
    api_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node_id = "refused-unsupported"
        # 平台已登记但不支持（windows/arm64 在 UNSUPPORTED_PLATFORMS 里）：
        # 同样属于「受理前就没法做」，必须可见
        await _seed_node(
            dsn,
            node_id,
            os_name="windows",
            arch="arm64",
            install_dir=REGISTERED_DIR_WINDOWS,
        )

        resp = await _register_install(api, token, node_id, 2)
        await _assert_refusal_is_visible(
            dsn, node_id, resp, code="node.platform_unsupported", status=400
        )

    _run(api_db, monkeypatch, scenario)
