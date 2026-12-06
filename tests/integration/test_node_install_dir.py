"""节点安装目录（`install_dir`）归属：登记期校验 + 维护操作不接受路径。

设计与契约口径：

- 接口契约 :1217 —— `POST /nodes` 的请求体是
  `{name!,ip!,install_dir!,ssh_port?,username!,password!,os?,arch?}`。`install_dir` 是登记时
  声明的「目标安装目录」，**os 已知时登记即校验**（路径语法/绝对路径/允许根/已知保护目录冲突），
  os 未知时保留登记值延迟校验。维护操作请求里不再带路径。
- 接口契约 :1694 —— `POST /nodes/{id}/operations` 的请求体是
  `{operation_id,kind,components,note?,expected_control_revision!,drain_operation_id?}`；
  **不接受 install_dir、username、password 或其它连接覆盖字段**，也不接受通用命令/脚本/任意路径；
  字段非法一律 400 `node.operation_invalid`。
- 接口契约 :1694 + 迁移 0054 —— `kind` 是闭集 `install/stop/uninstall/drain/resume`，
  产品操作集合里没有 `upgrade`（部署与运维 :55-63 同口径）。
- 接口契约 :1221 —— 登记缺字段/非法字段的错误码：
  `node.install_dir_required`、`node.install_dir_invalid`、`node.ssh_port_invalid` 等。

允许根与受保护目录都是部署侧受控配置（`DFC_NODE_INSTALL_ROOTS_LINUX` /
`DFC_NODE_INSTALL_ROOTS_WINDOWS` / `DFC_NODE_PROTECTED_PATHS`，部署与运维 :102-103），
本文件所有用例都在「管理员已配好允许根」的前提下跑。

**设计歧义（见回报）**：契约 :1217 要求「os 已知时**登记期**按对应 OS 校验……已知保护目录
冲突」，而《部署与运维》:103 把受保护目录清单定义成「JSON 对象，键为**已登记** node_id」——
登记那一刻 node_id 由服务端生成、配置里不可能已有该条目。因此本文件把受保护目录冲突的
断言放在 design 也能落地的位置：**install 受理期**（该节点已登记、清单可查），登记期只断言
与节点无关的那部分（语法/绝对路径/允许根，契约 :1217/:1221）。
"""

from __future__ import annotations

import json
import os
import uuid
from typing import Any

import support

from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
)

ROOTS_LINUX = ["/opt/dfc", "/srv/dfc", "/usr/local/dfc", "/data/dfc"]
ROOTS_WINDOWS = ["C:\\\\DFC", "C:\\\\Program Files\\\\DFC"]

#: 一个自选安装目录（白名单撤销后不再要求它落在某个允许根内）
GOOD_DIR = "/opt/dfc/nats"
#: 另一个自选安装目录（同理，与 GOOD_DIR 互不为祖先）
OTHER_DIR = "/srv/dfc/nats"

REGISTER_USER = "ops-installdir"
REGISTER_PASSWORD = "Installdir-Pass!2026"


# --------------------------------------------------------------------------- #
# 部署键（受控配置）
# --------------------------------------------------------------------------- #
def _install_policy(monkeypatch) -> None:
    """把**旧实现**的安装允许根部署键设成一套值（每个用例单独生效、跑完自动还原）。

    契约 :1336 与部署与运维 §3.1「安装位置（旧配置说明）」已经撤销安装根白名单：
    `DFC_NODE_INSTALL_ROOTS_LINUX/_WINDOWS` 只记录旧实现，控制面不再读取。这里仍然写它们，
    正是为了让本文件的用例能证明「配了白名单也不影响用户自选位置」。

    `DFC_NODE_PROTECTED_PATHS` 是「按已登记 node_id 索引的 JSON 对象」（部署与运维 §3.1），
    登记期还拿不到 node id，所以这里不预置；需要 install 受理成功的用例用 `_protect(node_id)`
    在该节点登记完成之后补上它的清单。
    """
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(ROOTS_WINDOWS))


#: 当前用例的 monkeypatch（`_protect` 用它写环境变量，用例结束自动还原）
_ACTIVE_MONKEYPATCH: list[Any] = []

#: 受保护目录示例（该节点的数据目录）：与 GOOD_DIR / OTHER_DIR 既不相同也不互为祖先
PROTECTED_DIR = "/opt/dfc/data"


def _protect(node_id: str, *paths: str) -> None:
    """给已登记节点补上受保护目录清单（部署与运维 :103）。

    清单是部署配置里的 JSON 对象、键为该节点 id；install 受理时缺这份清单就 fail-closed。
    """
    data: dict[str, Any] = {}
    raw = os.environ.get("DFC_NODE_PROTECTED_PATHS")
    if raw:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            data = dict(parsed)
    data[str(node_id)] = list(paths) or [PROTECTED_DIR]
    value = json.dumps(data)
    if _ACTIVE_MONKEYPATCH:
        _ACTIVE_MONKEYPATCH[-1].setenv("DFC_NODE_PROTECTED_PATHS", value)
    else:  # pragma: no cover - 只在直接调 helper 时走到
        os.environ["DFC_NODE_PROTECTED_PATHS"] = value


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器 / 小工具
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _install_policy(monkeypatch)
    _ACTIVE_MONKEYPATCH.append(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    try:
        support.run(_main)
    finally:
        _ACTIVE_MONKEYPATCH.pop()


def _key() -> str:
    return str(uuid.uuid4())


def _op_id() -> str:
    return str(uuid.uuid4())


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-installdir-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


def _register_body(
    name: str,
    ip: str,
    *,
    install_dir: Any = GOOD_DIR,
    os_name: str | None = "linux",
    arch: str | None = "amd64",
    **extra: Any,
) -> dict[str, Any]:
    """接口契约 :1217 的登记请求体。"""
    body: dict[str, Any] = {
        "name": name,
        "ip": ip,
        "install_dir": install_dir,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    if os_name is not None:
        body["os"] = os_name
    if arch is not None:
        body["arch"] = arch
    body.update(extra)
    return body


async def _register(api, token: str, name: str, ip: str, **kwargs: Any) -> Any:
    return await api.post("/nodes", token=token, body=_register_body(name, ip, **kwargs), headers={"Idempotency-Key": _key()})


async def _register_ok(api, token: str, name: str, ip: str, **kwargs: Any) -> Any:
    resp = await _register(api, token, name, ip, **kwargs)
    assert resp.status == 201, resp.raw
    return resp


async def _operation(
    api,
    token: str,
    node_id: str,
    *,
    kind: str = "install",
    operation_id: str | None = None,
    components: list[str] | None = None,
    expected_control_revision: Any = 1,
    key: str | None = None,
    **extra: Any,
) -> Any:
    """接口契约 :1694 的维护操作请求体（**不带** install_dir/凭据，除非用例故意传）。"""
    body: dict[str, Any] = {
        "operation_id": operation_id or _op_id(),
        "kind": kind,
        "components": components if components is not None else ["worker"],
        "expected_control_revision": expected_control_revision,
    }
    body.update(extra)
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


# --------------------------------------------------------------------------- #
# 1) 登记必填：install_dir 缺失/空白
# --------------------------------------------------------------------------- #
def test_register_requires_install_dir(api_db, monkeypatch):
    """接口契约 :1217 / :1221：install_dir 必填，缺失或空白 400 node.install_dir_required。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        missing = _register_body("node-dir-missing", "10.11.0.1")
        missing.pop("install_dir")
        resp = await api.post("/nodes", token=token, body=missing, headers={"Idempotency-Key": _key()})
        assert resp.status == 400, resp.raw
        assert resp.err == "node.install_dir_required", resp.raw

        for index, blank in enumerate(("", "   ", "\t")):
            resp = await _register(api, token, f"node-dir-blank-{index}", f"10.11.0.{index + 2}", install_dir=blank)
            assert resp.status == 400, (blank, resp.raw)
            assert resp.err == "node.install_dir_required", (blank, resp.raw)

        # 400 发生在写入之前：没有节点行
        rows = await _fetch_all(
            dsn,
            "SELECT id FROM dfc_node WHERE name LIKE %s OR name LIKE %s",
            ("node-dir-missing%", "node-dir-blank%"),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2) 形态：相对路径、穿越、根目录、UNC、控制字符
# --------------------------------------------------------------------------- #
def test_register_install_dir_rejects_relative_traversal_root_and_unc(api_db, monkeypatch):
    """接口契约 :1217：登记期校验路径语法（绝对路径、无穿越、非根目录、非 UNC）。"""

    bad = [
        "opt/dfc/nats",            # 相对路径
        "./opt/dfc/nats",          # 相对路径
        "/opt/dfc/../etc",         # 穿越
        "/opt/dfc/nats/../../..",  # 穿越到根
        "/opt/dfc/./nats",         # `.` 段
        "/",                       # 根目录
        "//server/share/dfc",      # UNC
        "/opt/dfc/na\x00ts",       # 控制字符
    ]

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        for index, raw in enumerate(bad):
            resp = await _register(api, token, f"node-dir-bad-{index}", f"10.11.1.{index + 1}", install_dir=raw)
            assert resp.status == 400, f"{raw!r} 应被拒：{resp.raw}"
            assert resp.err == "node.install_dir_invalid", (raw, resp.raw)

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node WHERE name LIKE %s", ("node-dir-bad-%",)
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3) 允许根白名单已撤销：自选绝对路径一律放行
# --------------------------------------------------------------------------- #
def test_register_install_dir_accepts_self_chosen_path(api_db, monkeypatch):
    """契约 :1331/:1336 + 部署与运维 §3.1：不以安装根白名单拒绝合法自选位置。

    旧用例断言「不在 `ROOTS_LINUX` 里的目录必须 400」；白名单撤销后 `/opt/dfcx/nats`、
    `/opt`、`/tmp/dfc/nats` 这类自选位置登记即 201（登记期只判语法与已知保护目录冲突）。
    """

    outside = ["/opt/dfcx/nats", "/home/black/dfc/nats", "/opt", "/tmp/dfc/nats"]

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        # `_run` → `_install_policy` 已写入旧允许根键（ROOTS_LINUX / ROOTS_WINDOWS），
        # 下面这些目录都不在其中——它们仍然 201，正是「白名单不参与判定」的证据。

        created_ids: list[str] = []
        for index, raw in enumerate(outside):
            created = await _register_ok(
                api, token, f"node-dir-out-{index}", f"10.11.2.{index + 1}", install_dir=raw
            )
            created_ids.append(created.data["id"])
            assert created.data["name"] == f"node-dir-out-{index}"
            assert created.data["os"] == "linux"
            # 契约 :1335 / :1218：登记响应不返回任何凭据形态
            body = json.dumps(created.data, ensure_ascii=False, default=str)
            assert REGISTER_PASSWORD not in body and REGISTER_USER not in body, body
            for forbidden in ("password", "passwd", "cipher", "credential", "username"):
                assert forbidden not in body, (forbidden, body)

        rows = await _fetch_all(
            dsn,
            "SELECT name, install_dir FROM dfc_node WHERE id = ANY(%s)",
            (created_ids,),
        )
        assert {row["install_dir"] for row in rows} == set(outside), rows

        # 白名单里那两条组成的根也不是前置条件：别的自选位置照样放行
        other = await _register_ok(api, token, "node-dir-good-2", "10.11.2.11", install_dir=OTHER_DIR)
        assert other.status == 201

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4) 已知保护目录：不许把程序装进数据/恢复目录
# --------------------------------------------------------------------------- #
def test_install_rejects_protected_dir_conflicts(api_db, monkeypatch):
    """契约 :1331/:1336 + 部署与运维 §3.1：安装目录与受保护目录相同或互为祖先都拒绝。

    受保护目录清单是按**已登记** node_id 索引的部署配置（部署与运维 §3.1），所以这条冲突
    要在节点登记完成之后才判；登记期只用清单里**已经登记的其他条目**判「已知保护目录」
    （见 test_node_install_policy.py::test_registration_rejects_known_protected_dir_conflicts）。

    **顺序很重要**：先把三个节点全部登记完（此刻 `DFC_NODE_PROTECTED_PATHS` 还没有条目），
    再逐个补上该节点的清单并受理 install——否则先登记的那台已经把
    `/opt/dfc/data/nats` 写进部署清单，后一台登记 `/opt/dfc/data` 会与它互为祖先，
    在登记期就 400，测不到受理期的判定。三种冲突形态（落在里面、就是它本身、是它的祖先）
    全部 400 `node.operation_invalid`，且不落维护流水；对照组（互不冲突）仍能受理。
    """

    protected = PROTECTED_DIR
    cases = [
        (protected + "/nats", [protected], "落在受保护目录里"),
        (protected, [protected], "就是受保护目录本身"),
        (GOOD_DIR, [GOOD_DIR + "/data"], "是受保护目录的祖先"),
    ]

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        # 阶段一：登记（此时部署清单为空，登记期不会因保护目录冲突拒绝）
        nodes: list[tuple[str, dict[str, Any]]] = []
        for index, (raw, protected_paths, reason) in enumerate(cases):
            node = await _register_ok(
                api, token, f"node-dir-prot-{index}", f"10.11.3.{index + 1}", install_dir=raw
            )
            nodes.append((node.data["id"], {"raw": raw, "paths": protected_paths, "reason": reason}))
        control = await _register_ok(
            api, token, "node-dir-prot-control", "10.11.3.9", install_dir=GOOD_DIR
        )

        # 阶段二：补清单 → 受理 install
        for node_id, case in nodes:
            _protect(node_id, *case["paths"])
            resp = await _operation(api, token, node_id, kind="install")
            assert resp.status == 400, (case["reason"], case["raw"], resp.raw)
            assert resp.err == "node.operation_invalid", (case["reason"], case["raw"], resp.raw)
            rows = await _fetch_all(
                dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", (node_id,)
            )
            assert rows == [], (case["reason"], rows)

        control_id = control.data["id"]
        _protect(control_id, protected)
        accepted = await _operation(api, token, control_id, kind="install")
        assert accepted.status == 201, accepted.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5) 维护操作不接受 install_dir：所有 kind 都一样
# --------------------------------------------------------------------------- #
def test_operations_reject_install_dir_for_all_kinds(api_db, monkeypatch):
    """接口契约 :1694：install/stop/uninstall/drain/resume 的请求体都不接受 install_dir。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node = await _register_ok(api, token, "node-op-dir", "10.11.4.1")
        node_id = node.data["id"]
        _protect(node_id)  # 部署与运维 :103：install 受理要该节点的受保护目录清单

        for index, kind in enumerate(("install", "stop", "uninstall", "drain", "resume")):
            extra: dict[str, Any] = {"install_dir": GOOD_DIR}
            if kind == "resume":
                extra["drain_operation_id"] = _op_id()
            resp = await _operation(
                api, token, node_id, kind=kind, operation_id=_op_id(), **extra
            )
            assert resp.status == 400, (kind, resp.raw)
            assert resp.err == "node.operation_invalid", (kind, resp.raw)

        # 全部被拒：没有留下维护流水
        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", (node_id,)
        )
        assert rows == [], rows

        # 带合法请求体的 install 仍然受理（安装目录来自登记，不是请求体）
        accepted = await _operation(api, token, node_id, kind="install")
        assert accepted.status == 201, accepted.raw
        assert accepted.data["kind"] == "install"
        assert accepted.data["node_id"] == node_id

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6) 维护操作不接受连接覆盖字段（用户名/口令/端口）
# --------------------------------------------------------------------------- #
def test_operations_reject_connection_overrides(api_db, monkeypatch):
    """接口契约 :1694：维护操作不得覆盖传输用户名、凭据或连接端点。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node = await _register_ok(api, token, "node-op-conn", "10.11.5.1")
        node_id = node.data["id"]

        for index, override in enumerate(
            (
                {"username": "ops-root"},
                {"password": "Sup3r-Secret!"},
                {"ssh_port": 2222},
                {"ip": "10.99.0.1"},
                {"command": "/bin/sh -c id"},
                {"script": "rm -rf /"},
                {"path": "/tmp/x"},
            )
        ):
            resp = await _operation(
                api, token, node_id, kind="stop", operation_id=_op_id(), **override
            )
            assert resp.status == 400, (override, resp.raw)
            assert resp.err == "node.operation_invalid", (override, resp.raw)
            # 错误信息不回显秘密
            assert "Sup3r-Secret!" not in (resp.raw or ""), resp.raw

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", (node_id,)
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7) kind 闭集：upgrade 不再是操作
# --------------------------------------------------------------------------- #
def test_upgrade_is_rejected_as_unknown_kind(api_db, monkeypatch):
    """接口契约 :1694 + 迁移 0054：kind 闭集只有 install/stop/uninstall/drain/resume。

    迁移 0054 已把 `dfc_node_operation.kind` 收敛为这五个；`upgrade` 是作废机制
    （`docs/impl/文档与实现差异.md` 节点段：取消 upgrade），请求它只能是
    400 node.operation_invalid，且不写任何流水。
    """

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node = await _register_ok(api, token, "node-op-upgrade", "10.11.6.1")
        node_id = node.data["id"]

        resp = await _operation(api, token, node_id, kind="upgrade")
        assert resp.status == 400, resp.raw
        assert resp.err == "node.operation_invalid", resp.raw

        rows = await _fetch_all(
            dsn, "SELECT kind FROM dfc_node_operation WHERE node_id = %s", (node_id,)
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 8) 登记的安装目录是后续 install 的归属来源（不是请求体）
# --------------------------------------------------------------------------- #
def test_install_uses_registered_dir_not_request_body(api_db, monkeypatch):
    """接口契约 :1694 / :1697：install 只沿登记的安装目录走，请求体给不出别的目录。

    登记 `GOOD_DIR` 之后，install 请求不带路径 → 受理；维护流水里的安装目录只能是登记值
    （或者为空，等执行侧回填），绝不能是调用方临时给的值。
    """

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        node = await _register_ok(api, token, "node-install-own", "10.11.7.1", install_dir=GOOD_DIR)
        node_id = node.data["id"]
        _protect(node_id)  # 部署与运维 :103：install 受理要该节点的受保护目录清单

        resp = await _operation(
            api, token, node_id, kind="install", install_dir="/srv/dfc/evil", operation_id="11111111-2222-4333-8444-555555555555"
        )
        assert resp.status == 400, resp.raw
        assert resp.err == "node.operation_invalid", resp.raw

        accepted = await _operation(
            api,
            token,
            node_id,
            kind="install",
            operation_id="66666666-7777-4888-8999-aaaaaaaaaaaa",
        )
        assert accepted.status == 201, accepted.raw

        row = await _fetch_all(
            dsn,
            "SELECT install_dir FROM dfc_node_operation WHERE id = %s",
            (accepted.data["operation_id"],),
        )
        assert len(row) == 1, row
        assert row[0]["install_dir"] in (None, GOOD_DIR), row

    _run(api_db, monkeypatch, scenario)
