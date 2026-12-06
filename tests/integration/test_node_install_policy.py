"""节点安装目录策略：位置由用户自选，登记期只做语法与**已知**保护目录判定。

依据：

- 接口契约 :1331 —— `POST /nodes` 必须带 `install_dir`；os 已知时按对应 OS 校验路径语法、
  绝对本地路径及**已知保护目录冲突**；安装位置由用户自选，**不限定盘符、目录名、本地挂载点
  或安装根白名单**；os 未知则延迟校验；拒绝根、UNC/设备命名空间、穿越与受保护目录重叠，
  无法确认即 fail closed。
- 接口契约 :1336 —— 拒绝码 `400 node.install_dir_invalid` 明确「不以未列入安装根白名单
  为由拒绝」，因此 `DFC_NODE_INSTALL_ROOTS_LINUX/_WINDOWS` 已从登记准入移除。
- 部署与运维 §3.1「安装位置（旧配置说明）」—— 两个允许根键只记录旧实现，不能作为安装前置
  条件，不因未配置或空白名单拒绝安装。
- 接口契约 :1694 —— `POST /nodes/{id}/operations` 的请求体**不接受** `install_dir`、
  `username`、`password` 或其它连接覆盖字段；旧的「install 受理期冻结策略摘要
  `install_policy_sha256` + 策略一变就 409」这套机制（D-139）已作废。
- 接口契约 :1697 / 部署与运维 :55-63 —— 首次安装保存非秘密安装归属记录，后续 stop/uninstall
  只沿这条记录走；维护操作不再重新拿调用方或当前策略去判定安装目录。

**登记期的保护目录口径**：`DFC_NODE_PROTECTED_PATHS` 按**已登记** node_id 索引（部署与运维
§3.1），登记那一刻新 node_id 由服务端生成、清单里不可能已有该条目。因此登记期用清单里
**所有已登记条目**的并集判「相同或互为祖先」（实现见 `dfc/services/node/node.py`
的 `_install_dir_value` / `_known_protected_entries`），该节点自己的清单与远端路径真实性
留在 install 受理/执行期由 `install_policy.check_install_dir()` 复核（fail closed，见
`test_install_blocked_when_protected_list_broken`）。

允许根与受保护目录都是部署侧受控配置（`DFC_NODE_INSTALL_ROOTS_LINUX` /
`DFC_NODE_INSTALL_ROOTS_WINDOWS` / `DFC_NODE_PROTECTED_PATHS`，部署与运维 :102-103），
其中前两者已不参与判定。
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
    """配置部署键。

    `linux` / `windows` 写的是**旧实现**的允许根键（`DFC_NODE_INSTALL_ROOTS_*`）；控制面
    已按契约 :1336 / 部署与运维 §3.1 不再读取它们，这里仍写是为了证明「不配、配坏、配在
    别处都不影响登记」。`None` 表示不配这一项；字符串原样写进环境（用来造坏配置）；
    list 序列化成 JSON 数组。

    `protected` 是 `DFC_NODE_PROTECTED_PATHS`（JSON 对象，键=已登记 node_id）。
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
# 1) 安装位置由用户自选：不配任何允许根也放行（白名单已撤销）
# --------------------------------------------------------------------------- #
def test_registration_accepts_self_chosen_path(api_db, monkeypatch):
    """接口契约 :1331/:1336 + 部署与运维 §3.1：不以安装根白名单拒绝合法自选位置。

    旧用例断言「不配允许根 ⇒ 400」；`DFC_NODE_INSTALL_ROOTS_LINUX/_WINDOWS` 已按契约
    :1336「不以未列入安装根白名单为由拒绝」从登记准入移除，故按新口径改为 201。
    """

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()

        _set_roots(monkeypatch)  # 两个 OS 都不配允许根，受保护清单为空
        chosen = ["/opt/dfcx/nats", "/home/black/dfc/nats", "/srv/dfc/nats"]
        for index, raw in enumerate(chosen):
            resp = await _register(
                api, token, f"node-pol-free-{index}", f"10.12.0.{index + 1}", install_dir=raw
            )
            assert resp.status == 201, (raw, resp.raw)
            # 登记响应不返回任何凭据形态（契约 :1335）
            body = json.dumps(resp.data, ensure_ascii=False, default=str)
            assert REGISTER_PASSWORD not in body and REGISTER_USER not in body, body

        rows = await _fetch_all(
            dsn, "SELECT install_dir FROM dfc_node WHERE name LIKE %s", ("node-pol-free-%",)
        )
        assert {row["install_dir"] for row in rows} == set(chosen), rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2) 允许根配置缺失或坏掉都不阻断登记（旧「坏配置 fail closed」口径作废）
# --------------------------------------------------------------------------- #
def test_broken_allowlist_config_does_not_block_registration(api_db, monkeypatch):
    """契约 :1336 / 部署与运维 §3.1：不因未配置或空白名单拒绝安装，也不因配置不可解析而 500。

    旧用例断言坏配置必须 400 且不落行；白名单撤销后这些部署键既不读也不校验，登记照常 201。
    """

    bad_configs: list[tuple[str, Any]] = [
        ("not-json", "not-json"),
        ("empty-string", ""),
        ("object-not-array", '{"linux": "/opt/dfc"}'),
        ("non-string-item", '["/opt/dfc", 5]'),
        ("nested-array", '[["/opt/dfc"]]'),
        ("list-of-str", ["/opt/dfc"]),
    ]

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        _set_roots(monkeypatch)
        for index, (label, raw) in enumerate(bad_configs):
            _set_roots(monkeypatch, linux=raw, windows=raw)
            resp = await _register(api, token, f"node-pol-badroot-{index}", f"10.12.1.{index + 1}")
            assert resp.status == 201, (label, resp.raw)

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node WHERE name LIKE %s", ("node-pol-badroot-%",)
        )
        assert len(rows) == len(bad_configs), rows

        # 旧键配的是别处的根（/opt/dfc），自选位置照样放行
        _set_roots(monkeypatch, linux=["/opt/dfc"], windows=["C:\\DFC"])
        accepted = await _register(
            api, token, "node-pol-badroot-other", "10.12.1.99", install_dir="/srv/dfc/elsewhere"
        )
        assert accepted.status == 201, accepted.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3) 登记期按目标 OS 校验路径语法（与允许根无关）
# --------------------------------------------------------------------------- #
def test_install_dir_syntax_is_checked_per_target_os(api_db, monkeypatch):
    """契约 :1331：os 已知时按对应 OS 校验语法与绝对性；os 未知则延迟校验。"""

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        _set_roots(monkeypatch)  # 无允许根、无保护目录条目

        # windows 目标：盘符绝对路径放行（旧用例要靠 windows 允许根才放行）
        windows_ok = await _register(
            api,
            token,
            "node-pol-os-windows",
            "10.12.2.2",
            os_name="windows",
            arch="amd64",
            install_dir=GOOD_DIR_WINDOWS,
        )
        assert windows_ok.status == 201, windows_ok.raw

        # windows 目标：设备命名空间 / UNC 网络共享 / 盘根 一律拒（契约 :1331）
        for index, raw in enumerate(("\\\\?\\C:\\DFC\\nats", "\\\\server\\share\\dfc", "C:\\")):
            _assert_rejected(
                await _register(
                    api,
                    token,
                    f"node-pol-os-win-bad-{index}",
                    f"10.12.2.{10 + index}",
                    os_name="windows",
                    arch="amd64",
                    install_dir=raw,
                ),
                name=f"windows-{raw}",
            )

        # linux 目标：自选位置放行；相对 / 穿越 / UNC / 根 拒
        linux_ok = await _register(
            api, token, "node-pol-os-linux", "10.12.2.1", install_dir="/srv/dfc/only-here"
        )
        assert linux_ok.status == 201, linux_ok.raw
        for index, raw in enumerate(("srv/dfc", "/srv/dfc/../etc", "//server/share/dfc", "/")):
            _assert_rejected(
                await _register(
                    api,
                    token,
                    f"node-pol-os-linux-bad-{index}",
                    f"10.12.3.{index + 1}",
                    install_dir=raw,
                ),
                name=f"linux-{raw}",
            )

        # os 未知：保留登记值延迟校验，登记本身不据此 install
        deferred = await _register(
            api,
            token,
            "node-pol-os-unknown",
            "10.12.2.3",
            os_name=None,
            arch=None,
            install_dir="/srv/dfc/nats",
        )
        assert deferred.status == 201, deferred.raw
        assert deferred.data["os"] is None and deferred.data["arch"] is None

        # 登记值保留用户写的绝对路径（落库以规范化形式保存，见上方 free/ok 用例的 SELECT）
        rows = await _fetch_all(
            dsn, "SELECT install_dir FROM dfc_node WHERE name = 'node-pol-os-unknown'"
        )
        assert [row["install_dir"] for row in rows] == ["/srv/dfc/nats"], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3b) 登记期拒「与已登记保护目录相同或互为祖先」
# --------------------------------------------------------------------------- #
def test_registration_rejects_known_protected_dir_conflicts(api_db, monkeypatch):
    """契约 :1331/:1336 + 部署与运维 §3.1：已知保护目录冲突在登记期即 400，且不落行。

    清单按已登记 node_id 索引，登记期用清单内**所有条目**的并集判定；按段比较，不用前缀
    字符串（`/opt/dfcx` 不是 `/opt/dfc` 的后代）。
    """

    async def scenario(api: support.Api, dsn: str) -> None:
        token = await api.ready_token()
        _set_roots(monkeypatch, protected={"registered-node": [PROTECTED_DIR]})

        conflicts = [
            PROTECTED_DIR,  # 相同
            f"{PROTECTED_DIR}/nats",  # 后代
            "/opt/dfc",  # 祖先
            f"{PROTECTED_DIR}/a/b",  # 多层后代
        ]
        for index, raw in enumerate(conflicts):
            _assert_rejected(
                await _register(
                    api,
                    token,
                    f"node-pol-protect-{index}",
                    f"10.12.4.{index + 1}",
                    install_dir=raw,
                ),
                name=raw,
            )

        # 兄弟目录放行
        sibling = await _register(
            api, token, "node-pol-protect-sibling", "10.12.4.20", install_dir=GOOD_DIR
        )
        assert sibling.status == 201, sibling.raw

        # 前缀相近但不是同一棵子树：/opt/dfcx/nats 不在 /opt/dfc 之下，放行
        _set_roots(monkeypatch, protected={"registered-node": ["/opt/dfc"]})
        near = await _register(
            api, token, "node-pol-protect-near", "10.12.4.21", install_dir="/opt/dfcx/nats"
        )
        assert near.status == 201, near.raw

        rows = await _fetch_all(
            dsn,
            "SELECT name FROM dfc_node WHERE name LIKE %s ORDER BY name",
            ("node-pol-protect-%",),
        )
        assert [row["name"] for row in rows] == [
            "node-pol-protect-near",
            "node-pol-protect-sibling",
        ], rows

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4) 受保护目录清单坏了 ⇒ 拒绝安装（不是 500）
# --------------------------------------------------------------------------- #
def test_install_blocked_when_protected_list_broken(api_db, monkeypatch):
    """部署与运维 §3.1 + 接口契约 :1331：受保护清单不可确认时 install 必须 fail closed。

    清单按 node_id 索引（部署与运维 §3.1），登记期只能拿跨节点并集做「已知保护目录」判定
    （见 `test_registration_rejects_known_protected_dir_conflicts`）；该节点自己的清单是否
    可解析、是否覆盖数据目录，只能在节点存在之后判定，故放在 install 受理期复核。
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
