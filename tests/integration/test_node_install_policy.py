"""节点安装目录策略：部署键的 fail-closed 语义，作用点是**登记**而不是维护操作。

依据：

- 接口契约 :1217 —— `POST /nodes` 必须带 `install_dir`；os 已知时**登记即校验**
  路径语法/绝对路径/允许根/已知保护目录冲突；os 未知则保留登记值、延迟校验、不得据此 install。
- 接口契约 :1694 —— `POST /nodes/{id}/operations` 的请求体**不接受** `install_dir`、
  `username`、`password` 或其它连接覆盖字段；因此旧的「install 受理期冻结策略摘要
  `install_policy_sha256` + 策略一变就 409」这套机制（D-139）已作废。
- 接口契约 :1221 —— 登记期字段非法一律 400 `node.install_dir_invalid` /
  `node.install_dir_required`，不是 500。
- 接口契约 :1697 / 部署与运维 :55-63 —— 首次安装保存非秘密安装归属记录，后续 stop/uninstall
  只沿这条记录走；维护操作不再重新拿调用方或当前策略去判定安装目录。

**设计歧义（待 Lead/实现方定）**：契约 :1217 要求「os 已知时**登记期**校验……已知保护目录
冲突」，但《部署与运维》:103 把 `DFC_NODE_PROTECTED_PATHS` 定义成「JSON 对象，键为**已登记**
node_id」——登记那一刻 node_id 由服务端生成、配置里不可能已有该条目。本文件的处理：登记期
只断言与节点无关的部分（允许根缺失/坏配置 ⇒ 400 且不落行），受保护目录清单的 fail-closed
性质放到**能定位到该节点之后**（install 受理期，见 `test_install_blocked_when_protected_list_broken`）。

允许根与受保护目录都是部署侧受控配置（`DFC_NODE_INSTALL_ROOTS_LINUX` /
`DFC_NODE_INSTALL_ROOTS_WINDOWS` / `DFC_NODE_PROTECTED_PATHS`，部署与运维 :102-103）。
"""

from __future__ import annotations

import json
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

ROOTS_LINUX_ENV = "DFC_NODE_INSTALL_ROOTS_LINUX"
ROOTS_WINDOWS_ENV = "DFC_NODE_INSTALL_ROOTS_WINDOWS"
PROTECTED_PATHS_ENV = "DFC_NODE_PROTECTED_PATHS"

GOOD_DIR = "/opt/dfc/nats"
GOOD_DIR_WINDOWS = "C:\\\\DFC\\\\nats"
#: 该节点的受保护目录示例（数据目录）：与 GOOD_DIR 既不相同也不互为祖先
PROTECTED_DIR = "/opt/dfc/data"

REGISTER_USER = "ops-policy"
REGISTER_PASSWORD = "Policy-Passw0rd!2026"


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
    _ACTIVE_MONKEYPATCH.append(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    try:
        support.run(_main)
    finally:
        _ACTIVE_MONKEYPATCH.pop()


#: 当前用例的 monkeypatch（`_protect` 用它写环境变量，用例结束自动还原）
_ACTIVE_MONKEYPATCH: list[Any] = []


def _protect(node_id: str, *paths: str) -> None:
    """给已登记节点补上受保护目录清单（部署与运维 :103，键为该节点 id）。"""
    data: dict[str, Any] = {}
    raw = os.environ.get(PROTECTED_PATHS_ENV)
    if raw:
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            data = dict(parsed)
    data[str(node_id)] = list(paths) or [PROTECTED_DIR]
    value = json.dumps(data)
    if _ACTIVE_MONKEYPATCH:
        _ACTIVE_MONKEYPATCH[-1].setenv(PROTECTED_PATHS_ENV, value)
    else:  # pragma: no cover - 只在直接调 helper 时走到
        os.environ[PROTECTED_PATHS_ENV] = value


def _key() -> str:
    return str(uuid.uuid4())


def _op_id() -> str:
    return str(uuid.uuid4())


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-installpolicy-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


def _set_roots(
    monkeypatch,
    *,
    linux: Any = None,
    windows: Any = None,
    protected: Any = "{}",
) -> None:
    """配置允许根/受保护清单。

    `linux` / `windows` 为 `None` 表示**不配**这一项（= 该目标 OS 默认空，拒绝）；
    传字符串则原样写进环境（用来造「坏配置」）；传 list 则序列化成 JSON 数组。
    """
    for name, value in ((ROOTS_LINUX_ENV, linux), (ROOTS_WINDOWS_ENV, windows)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        elif isinstance(value, str):
            monkeypatch.setenv(name, value)
        else:
            monkeypatch.setenv(name, json.dumps(list(value)))

    if protected is None:
        monkeypatch.delenv(PROTECTED_PATHS_ENV, raising=False)
    elif isinstance(protected, str):
        monkeypatch.setenv(PROTECTED_PATHS_ENV, protected)
    else:
        monkeypatch.setenv(PROTECTED_PATHS_ENV, json.dumps(protected))


def _register_body(
    name: str,
    ip: str,
    *,
    install_dir: Any = GOOD_DIR,
    os_name: str | None = "linux",
    arch: str | None = "amd64",
    **extra: Any,
) -> dict[str, Any]:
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
    resp = await api.post("/nodes", token=token, body=_register_body(name, ip, **kwargs), headers={"Idempotency-Key": _key()})
    return resp


def _assert_rejected(resp, *, name: str) -> None:
    """登记策略不通过：400 + node.install_dir_invalid（绝不是 500、也不是 201）。"""
    assert resp.status == 400, (name, resp.raw)
    assert resp.err == "node.install_dir_invalid", (name, resp.raw)


# --------------------------------------------------------------------------- #
# 1) 允许根默认空 ⇒ 登记被拒；显式配好才放行
# --------------------------------------------------------------------------- #
def test_registration_requires_configured_allowlist(api_db, monkeypatch):
    """接口契约 :1217 + 架构 :1458：允许根默认空，登记期即 fail closed。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        _set_roots(monkeypatch)  # 两个 OS 都不配允许根
        rejected = await _register(api, token, "node-pol-noroot", "10.12.0.1")
        _assert_rejected(rejected, name="no-roots")

        rows = await _fetch_all(dsn, "SELECT id FROM dfc_node WHERE name = 'node-pol-noroot'")
        assert rows == [], rows

        # 配好允许根后，同一个 install_dir 就放行
        _set_roots(monkeypatch, linux=["/opt/dfc"])
        accepted = await _register(api, token, "node-pol-noroot", "10.12.0.1")
        assert accepted.status == 201, accepted.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2) 允许根配置本身坏了 ⇒ 拒绝（不是 500）
# --------------------------------------------------------------------------- #
def test_unparseable_allowlist_fails_closed(api_db, monkeypatch):
    """接口契约 :1217 / :1221：策略不可解析时登记必须 400，不能 500，也不能放行。"""

    bad_configs: list[tuple[str, Any]] = [
        ("not-json", "not-json"),
        ("empty-string", ""),
        ("object-not-array", '{"linux": "/opt/dfc"}'),
        ("non-string-item", '["/opt/dfc", 5]'),
        ("nested-array", '[["/opt/dfc"]]'),
    ]

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        for index, (label, raw) in enumerate(bad_configs):
            _set_roots(monkeypatch, linux=raw)
            resp = await _register(api, token, f"node-pol-badroot-{index}", f"10.12.1.{index + 1}")
            _assert_rejected(resp, name=label)

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node WHERE name LIKE %s", ("node-pol-badroot-%",)
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3) 允许根按目标 OS 分开
# --------------------------------------------------------------------------- #
def test_allowlist_is_per_target_os(api_db, monkeypatch):
    """接口契约 :1217 / :1219：允许根按目标 os 取；别的 OS 的根不给我用。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        _set_roots(monkeypatch, linux=None, windows=["C:\\\\DFC"])
        # linux 目标：没有 linux 允许根 ⇒ 拒
        _assert_rejected(
            await _register(api, token, "node-pol-os-linux", "10.12.2.1", os_name="linux", arch="amd64"),
            name="linux-without-linux-roots",
        )
        # windows 目标：windows 根命中 ⇒ 放行
        accepted = await _register(
            api,
            token,
            "node-pol-os-windows",
            "10.12.2.2",
            os_name="windows",
            arch="amd64",
            install_dir=GOOD_DIR_WINDOWS,
        )
        assert accepted.status == 201, accepted.raw

        # os 未知：保留登记值延迟校验，不据此 install；登记本身不做路径判定
        _set_roots(monkeypatch, linux=None, windows=None)
        deferred = await _register(api, token, "node-pol-os-unknown", "10.12.2.3", os_name=None, arch=None)
        assert deferred.status == 201, deferred.raw
        assert deferred.data["os"] is None and deferred.data["arch"] is None

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4) 受保护目录清单坏了 ⇒ 拒绝安装（不是 500）
# --------------------------------------------------------------------------- #
def test_install_blocked_when_protected_list_broken(api_db, monkeypatch):
    """部署与运维 :103 + 接口契约 :1217：受保护清单不可确认时 install 必须 fail closed。

    清单按 node_id 索引（部署与运维 :103），因此只能在节点存在之后判定；登记期不据它拒绝
    （见模块 docstring 的设计歧义）。
    """

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        for index, raw in enumerate(("not-json", "[]", '"strings"', "{bad json}")):
            _set_roots(monkeypatch, linux=["/opt/dfc"])
            created = await _register(api, token, f"node-pol-badprot-{index}", f"10.12.3.{index + 1}")
            assert created.status == 201, created.raw
            node_id = created.data["id"]

            # 该节点的清单不可解析/为空/不是对象 ⇒ 无法确认，拒绝安装
            _set_roots(monkeypatch, linux=["/opt/dfc"], protected=raw)
            resp = await api.post(
                f"/nodes/{node_id}/operations",
                token=token,
                body={
                    "operation_id": _op_id(),
                    "kind": "install",
                    "components": ["worker"],
                    "expected_control_revision": 1,
                },
                headers={"Idempotency-Key": _key()},
            )
            assert resp.status == 400, (raw, resp.raw)
            assert resp.err == "node.operation_invalid", (raw, resp.raw)

        rows = await _fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation WHERE node_id LIKE %s",
            ("node-pol-badprot-%",),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5) 策略只在登记期起作用：已登记节点的维护操作不再看允许根
# --------------------------------------------------------------------------- #
def test_maintenance_uses_registered_ownership_not_current_policy(api_db, monkeypatch):
    """接口契约 :1694 / :1697：维护操作不带路径，也不重新按当前允许根判定。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        _set_roots(monkeypatch, linux=["/opt/dfc"])
        created = await _register(api, token, "node-pol-own", "10.12.4.1", install_dir=GOOD_DIR)
        assert created.status == 201, created.raw
        node_id = created.data["id"]

        # 允许根被撤掉（部署改配置）后，已登记节点的 install 仍沿登记归属走
        _set_roots(monkeypatch, linux=None, protected={node_id: [PROTECTED_DIR]})
        resp = await api.post(
            f"/nodes/{node_id}/operations",
            token=token,
            body={
                "operation_id": _op_id(),
                "kind": "install",
                "components": ["worker"],
                "expected_control_revision": 1,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert resp.status == 201, resp.raw

        row = await _fetch_all(
            dsn, "SELECT install_dir FROM dfc_node_operation WHERE id = %s", (resp.data["operation_id"],)
        )
        assert len(row) == 1, row
        assert row[0]["install_dir"] in (None, GOOD_DIR), row

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6) upgrade 不再是操作（闭集），也不是策略问题
# --------------------------------------------------------------------------- #
def test_upgrade_kind_is_rejected_by_closed_set(api_db, monkeypatch):
    """接口契约 :1694 + 迁移 0054：kind 闭集没有 upgrade；配置好坏都不影响这条判定。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        _set_roots(monkeypatch, linux=["/opt/dfc"])
        created = await _register(api, token, "node-pol-upgrade", "10.12.5.1")
        assert created.status == 201, created.raw
        node_id = created.data["id"]

        for roots in (["/opt/dfc"], None):
            _set_roots(monkeypatch, linux=roots)
            resp = await api.post(
                f"/nodes/{node_id}/operations",
                token=token,
                body={
                    "operation_id": _op_id(),
                    "kind": "upgrade",
                    "components": ["worker"],
                    "expected_control_revision": 1,
                    "install_dir": GOOD_DIR,
                },
                headers={"Idempotency-Key": _key()},
            )
            assert resp.status == 400, (roots, resp.raw)
            assert resp.err == "node.operation_invalid", (roots, resp.raw)

        rows = await _fetch_all(
            dsn, "SELECT kind FROM dfc_node_operation WHERE node_id = %s", (node_id,)
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)
