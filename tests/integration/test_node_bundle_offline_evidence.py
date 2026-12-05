"""W-NODE-BUNDLE-OFFLINE 的**代码可断言**部分：受理侧 fail closed + 环境预检闭集。

为什么单独一个文件：`docs/design/测试与验收.md:347` 那条验收项要求「离线目标机上
装得起来」，本仓库当前没有一台隔离 Linux 机（无外网、不挂控制端源码树、不设源码树
`PYTHONPATH`、只拷 `tar.gz`），所以整条验收**仍是 unrun**（见 `.tmp/bundle_offline_report.md`
与 `docs/impl/文档与实现差异.md` D-174 缺口 3）。本文件只固化其中两条**在控制面侧就能
证伪**的判据，不冒充真机验收：

1. **源码包不可取时必须在受理前拒绝**（契约 `:1318`「安装仅在 `available=true` 且
   `supported=true` 时受理」）：`POST /nodes/{id}/operations` kind=install 回 400
   `node.operation_invalid`，文案含「自举源码包当前不可取」，且**不落任何
   `dfc_node_operation` 行**——不能先登记一条未结操作再让执行器去撞
   `os.transport_unavailable`，那会把单节点互斥占死。
2. **环境预检 `environment_check` 是闭集**（契约 `:1669`、`:1712`）：越界键（`env` 等）
   一律 400，合法 `{status, reason_code}` 回 202 且回执只带这两个字段，未上报时如实回
   `unknown` / `not_reported`（不谎称预检通过）。

不覆盖（不许在这里假装）：真机上 `install → status → stop → uninstall` 的端到端、
`start.sh` 内的 Python 版本闸、`dfc-report` 是否会真的发出 `environment_check`
（当前 `dfc/cli/reporter.py::build_report` 不产生该键，属实现未做，已单独立卡）。

说明：`dfc/web/routes.py` 已汇总本域 `ROUTES`，这里仍沿用同目录既有测试的做法把本域
`ROUTES` 幂等插到 `/api/v1/.*` 兜底之前，避免并行开发期间路由文件被别的写域改动。
"""

from __future__ import annotations

import asyncio
import base64
import copy
import json
import uuid
import zlib
from typing import Any

import psycopg
import pytest

import support

from dfc.cli import reporter
from dfc.services.node import bootstrap, operations
from dfc.store.pg import Database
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

#: 管理员允许的安装根（部署键 `DFC_NODE_INSTALL_ROOTS_LINUX`）；未配置等于没有任何根。
ROOTS_LINUX = ["/opt/dfc", "/srv/dfc", "/usr/local/dfc", "/data/dfc"]
ROOTS_WINDOWS = ["C:\\DFC", "C:\\Program Files\\DFC"]

#: 直插节点行时写的安装目录：契约 `:1217` 安装归属在登记时固定，`:1694` 维护操作不再接受路径。
REGISTERED_DIR = "/opt/dfc/nats"

#: 登记节点（走 API）时用的 OS 账号口令；平台回执绝不回显。
REGISTER_USER = "ops-bundle"
REGISTER_PASSWORD = "Bundle-Passw0rd!2026"
REGISTER_DIR = "/opt/dfc/bundle-node"

#: 每个节点的受保护目录（部署键 `DFC_NODE_PROTECTED_PATHS` 的一个值）。
PROTECTED_PATHS = ["/var/lib/dfc", "/var/backups/dfc", "/etc/dfc", "C:\\Windows"]


# --------------------------------------------------------------------------- #
# 部署键 / 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """装上平台密钥环与允许根：登记与受理都走真实的加密/路径校验（不 mock 它们）。

    `dfc/services/node/credentials.py` 每次调用都读 `config.load_keyring()` 的环境变量，
    所以必须 setenv（`support.running_api` 注入的 `AppContext.keyring` 它不看）。
    """
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(ROOTS_WINDOWS))
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{}")


def _bind_policy(node_id: str) -> None:
    """把该节点写进受保护目录清单（清单按 node_id 索引，node_id 运行时才有）。"""
    raw = json.dumps({node_id: list(PROTECTED_PATHS)})
    json.loads(raw)  # 自检：必须是合法 JSON，受理侧会原样解析
    import os

    os.environ["DFC_NODE_PROTECTED_PATHS"] = raw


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
# 种数据 / 直读库
# --------------------------------------------------------------------------- #
def _seeded_ip(node_id: str) -> str:
    """按 node_id 派生稳定的测试 IP（同一 node_id 重复种数据不撞 `dfc_node.ip` 唯一约束）。"""
    n = zlib.crc32(node_id.encode("utf-8")) % 250 + 2
    return f"10.66.{(zlib.crc32(node_id.encode('utf-8')) // 250) % 250}.{n}"


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            columns = [d.name for d in cur.description or ()]
            return [dict(zip(columns, row)) for row in await cur.fetchall()]


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _seed_node(dsn: str, node_id: str, *, os_name: str = "linux", arch: str = "amd64") -> str:
    """直插一台在线节点，并写入登记期固定的安装目录。

    0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本文件不触发解密，占位形似即可。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', 1, 0, '1.0.0', now(), now(), now(), %s, %s, %s,"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点 {node_id}", _seeded_ip(node_id), os_name, arch, REGISTERED_DIR),
    )
    _bind_policy(node_id)
    return node_id


def _key() -> str:
    return str(uuid.uuid4())


def _op_id() -> str:
    """`operation_id` 必须是 UUID（`8-4-4-4-12` 十六进制），见 `node.operation_invalid` 文案。"""
    return str(uuid.uuid4())


async def _register(api: Any, token: str, node_id: str, **overrides: Any) -> Any:
    """按契约 `:1694` 组装 install 登记体（不带 install_dir / 凭据 / 命令 / 脚本）。"""
    body: dict[str, Any] = {
        "operation_id": overrides.pop("operation_id", _op_id()),
        "kind": overrides.pop("kind", "install"),
        "components": overrides.pop("components", ["worker", "nats"]),
        "expected_control_revision": overrides.pop("expected_control_revision", 1),
    }
    body.update(overrides)
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": _key()},
    )


def _register_body(name: str, **extra: Any) -> dict[str, Any]:
    """契约 `:1217` 登记请求体：`name`,`install_dir`,`username`,`password`[,`os`,`arch`]。"""
    body: dict[str, Any] = {
        "name": name,
        "install_dir": REGISTER_DIR,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    body.update(extra)
    return body


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    """签发该节点的上报令牌（秘密只在首次 201 出现）。"""
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler"],
            "expected_identity_set_revision": listed.data["identity_set_revision"],
        },
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    token = created.data["token_once"]
    assert isinstance(token, str) and token
    return token


def _unavailable_plan() -> dict[str, Any]:
    """一份「平台受支持、源码包不可取」的 plan（真实 plan 的深拷贝改两个字段）。

    为什么改 plan 而不是替换 `_frozen_artifact`：卡面写的是「monkeypatch `_frozen_artifact`」，
    但 `available=false` 的 400 就产生在 `_frozen_artifact` **内部**（`:1120-1125`），替换它
    等于绕过被测代码。这里只伪造输入事实（源码包取不到），让那条分支真的执行。
    """
    plan = copy.deepcopy(bootstrap.plan({"os": "linux", "arch": "amd64"}))
    assert plan["source_bundle"]["available"] is True, "前提变了：真实 linux/amd64 源码包应当可取"
    plan["platform"]["supported"] = True
    bundle = plan["source_bundle"]
    bundle["available"] = False
    bundle["sha256"] = None
    bundle["size_bytes"] = None
    bundle["message"] = bootstrap.SYSTEM_BUNDLE_MISSING_NOTE
    return plan


# --------------------------------------------------------------------------- #
# 1. 源码包不可取 → 受理前 fail closed，且不留下未结操作
# --------------------------------------------------------------------------- #
def test_install_is_refused_before_registration_when_source_bundle_is_unavailable(
    api_db, monkeypatch
) -> None:
    """`available=false` → 400 `node.operation_invalid`，且 `dfc_node_operation` 不留行。

    契约 `:1318`：安装仅在 `available=true` 且 `supported=true` 时受理。源码包取不到就没有
    可信落点，必须在受理前拒绝；否则会登记一条未结操作，把单节点互斥占死，等执行器在
    `connect_verify` 撞 `os.transport_unavailable` 才失败。
    """

    async def scenario(api: Any, dsn: str) -> None:
        admin = await api.ready_token()

        # 对照组：源码包可取时同样请求必须受理（201），证明下面的 400 不是别的原因造成的
        await _seed_node(dsn, "node-bundle-ok")
        accepted = await _register(api, admin, "node-bundle-ok")
        assert accepted.status == 201, accepted.raw
        assert accepted.data["state"] == "awaiting_report", accepted.raw

        # 被测：源码包不可取
        await _seed_node(dsn, "node-bundle-missing")
        before = await _fetch_one(
            dsn,
            "SELECT status, control_revision FROM dfc_node WHERE id = %s",
            ("node-bundle-missing",),
        )
        assert before is not None

        fake = _unavailable_plan()
        monkeypatch.setattr(operations.bootstrap, "plan", lambda node, **kw: copy.deepcopy(fake))

        refused = await _register(api, admin, "node-bundle-missing")
        assert refused.status == 400, refused.raw
        assert refused.err == "node.operation_invalid", refused.raw
        assert "自举源码包当前不可取" in refused.message, refused.message
        # 文案要能行动：带上取不到的是哪一份**源码包**（source_bundle.artifact，
        # 不是 NATS 制品名——那是另一个东西），以及为什么算不上
        assert fake["source_bundle"]["artifact"] in refused.message, refused.message
        assert bootstrap.SYSTEM_BUNDLE_MISSING_NOTE in refused.message, refused.message

        # 关键：一条都没有落库（不是「落了再回滚」也不是「落了但结不了」）
        rows = await _fetch_all(
            dsn, "SELECT id, state FROM dfc_node_operation WHERE node_id = %s", ("node-bundle-missing",)
        )
        assert rows == [], rows
        # 节点本身不被这次拒绝改动（没有限额修订、没有被占上互斥）
        after = await _fetch_one(
            dsn,
            "SELECT status, control_revision FROM dfc_node WHERE id = %s",
            ("node-bundle-missing",),
        )
        assert after == before, (before, after)

    _run(api_db, monkeypatch, scenario)


def test_stop_and_uninstall_are_unaffected_by_a_missing_source_bundle(api_db, monkeypatch) -> None:
    """源码包只影响 install：stop / uninstall 照旧受理（202）。

    这条是上一条的**反面**：拒绝的理由是「安装要把节点自举起来」，不该顺手把停机与卸载
    也拦掉——那会让一台已经装坏的机器没法收拾。
    """

    async def scenario(api: Any, dsn: str) -> None:
        admin = await api.ready_token()
        fake = _unavailable_plan()
        monkeypatch.setattr(operations.bootstrap, "plan", lambda node, **kw: copy.deepcopy(fake))

        # 每个 kind 用独立节点：同一节点同时只允许一个未结维护操作
        # （`node.operation_conflict`），连发会撞单节点互斥，与被测的「源码包只影响 install」无关
        for kind in ("stop", "uninstall"):
            node_id = f"node-bundle-{kind}"
            await _seed_node(dsn, node_id)
            resp = await _register(api, admin, node_id, kind=kind)
            assert resp.status == 202, (kind, resp.raw)
            assert resp.data["kind"] == kind, resp.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 环境预检闭集：越界键 400
# --------------------------------------------------------------------------- #
def test_environment_check_rejects_forbidden_keys(api_db, monkeypatch) -> None:
    """`environment_check` 里塞 `env` / `argv` 等键 → 400，且不建 boot 游标。

    契约 `:1712`：预检只核 Python 版本与必需依赖；环境变量、命令行、秘密一律不得出现在
    上报里（`identity.FORBIDDEN_REPORT_KEYS`，`:130`），由 `_reject_forbidden_keys`（`:335`）
    递归拦截。**递归**这点很重要：藏在子对象里同样要被抓到。
    """

    async def scenario(api: Any, dsn: str) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-env-forbidden", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)
        url = reporter.reports_url(api.base_url, node_id)

        cases = [
            {"status": "passed", "reason_code": "ok", "env": {"DFC_SECRET_KEY": "x"}},
            {"status": "passed", "reason_code": "ok", "details": {"argv": ["python", "-m", "dfc"]}},
            {"status": "passed", "reason_code": "ok", "password": "S3cret-口令"},
        ]
        for index, environment in enumerate(cases, start=1):
            payload = reporter.build_report(
                boot_id="boot-env", report_seq=index, monotonic_elapsed_ms=1000 + index
            )
            payload["environment_check"] = environment
            code, body = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
            assert code == 400, (environment, code, body)
            assert body.get("err") == "common.bad_param", (environment, body)
            assert "报告不能携带命令/路径/凭据" in body.get("message", ""), body

        # 三次都被拒 → 该 boot 一条游标、一份报告都没留下
        cursors = await _fetch_all(
            dsn,
            "SELECT boot_id, last_report_seq FROM dfc_node_report_cursor WHERE node_id = %s",
            (node_id,),
        )
        assert cursors == [], cursors

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 环境预检闭集：合法两字段落库只留两字段；未上报如实回 unknown
# --------------------------------------------------------------------------- #
def test_environment_check_is_accepted_and_receipt_keeps_only_two_fields(
    api_db, monkeypatch
) -> None:
    """合法 `{status, reason_code}` → 202 且回执只有这两个字段；未上报 → `unknown`/`not_reported`。

    契约 `:1669`：`reported=False` 时 status 恒 unknown、reason_code=not_reported，让运维
    一眼分清「没预检」与「预检结论未知」；客户端补齐后自然变成显式结论。
    """

    async def scenario(api: Any, dsn: str) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-env-ok", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)
        url = reporter.reports_url(api.base_url, node_id)

        # (a) 老客户端：整块不报 → 202，回执如实说「没预检」
        absent = reporter.build_report(boot_id="boot-env", report_seq=1, monotonic_elapsed_ms=1000)
        assert "environment_check" not in absent, "reporter.build_report 目前不产生该键"
        code, receipt = await asyncio.to_thread(reporter._post, url, token, absent, 10.0)
        assert code == 202, (code, receipt)
        assert receipt["data"]["environment_check"] == {
            "status": "unknown",
            "reason_code": "not_reported",
        }, receipt["data"]

        # (b) 新客户端：显式结论 → 202，回执只有两个字段（不许把额外键回显出来）
        reported = reporter.build_report(boot_id="boot-env", report_seq=2, monotonic_elapsed_ms=2000)
        reported["environment_check"] = {
            "status": "passed",
            "reason_code": "ok",
            # 额外无害键不进规范摘要，也不进回执（`:1655-1661`）
            "checked_at": "2026-01-01T00:00:00Z",
        }
        code, receipt = await asyncio.to_thread(reporter._post, url, token, reported, 10.0)
        assert code == 202, (code, receipt)
        block = receipt["data"]["environment_check"]
        assert block == {"status": "passed", "reason_code": "ok"}, block
        assert set(block) == {"status", "reason_code"}, block

    _run(api_db, monkeypatch, scenario)
