"""D-185：节点运维读与流程校验的权限落点（行为断言）。

设计与实现的既有分歧记录在 `docs/impl/文档与实现差异.md` 的 D-185。本文件把「分歧点
两侧到底按哪个模块放行」变成可执行断言：`required_perms` 的声明必须是 `perm` 里真实
存在的「模块 ID + 动作」，接口拒绝时回给客户端的 `data.module_id`（业务模块另带
`data.action`）必须与声明一致。因此本文件不出现中文模块名，也不硬编码模块数（§9.9.1：
模块数与中文文案都不是契约常量）。

契约依据（`docs/design/接口契约.md`）：

- §9.9.1：`required_perms` 现在的形状是 `{方法: (模块 ID, 动作)}`——**模块 ID** 取 16 个
  稳定标识之一（`perm.MODULE_IDS`），**动作**取该业务模块的动作词表（`perm.SPACE_ACTIONS`）；
  平台模块的动作位留空串（平台是固定政策，不存在空间动作，见 `base.py` 的
  `_check_permission`）。角色只授模块 BOOLEAN，业务动作另看 active 成员与
  `module_actions`（本文件不造空间动作，那一层在 `test_permission_matrix.py` 与空间用例里）。
- `:566` / `:1302`：`/nodes/{id}/processes` 是「**对应模块授权者只读**」——判据只有
  `perm.can_platform(user, "node")`，没有角色集合这一维（历史实现 `node_ops.py` 用过
  `("super","auditor")` 白名单，已按契约删除）。
- `:1338` / `:2007`（2026-12 设计更新）：旧 `/nodes/{id}/logs` **不再注册**——节点日志
  只走 §9.17 的 `/nodes/{id}/runtime-logs`（`service_log.py`），未登记路由回
  `404 common.route_not_found`（`docs/design/可观测性.md:55` 亦禁止整节点文本下载）。
  因此本文件对任何角色（super / service_log-only / AUDITOR）都断言旧 logs 404，而
  「只开 service_log、关掉 node」的角色 processes 仍 403。
  `node_identity.py::_assert_identity_read` 的角色第二维仍保留（契约 `:665` 的 identity
  模块本身就是平台 `super` 政策，无需角色维，但 handler 里仍有保险断言）。
- `:682` / `:1764`「`GET /nodes/{id}/identities` = 身份管理模块，仅 SUPER」——新模型把
  `identity` 定为平台保留模块（`perm.PLATFORM_POLICY["identity"] == "super"`），AUDITOR
  出厂只有 `audit=true`，**不得借 identity 读取**（`perm.can_platform` 对 auditor 只放行
  `audit`）。
- 契约 `:527` / `:658`：`POST /flows/{id}/validate` 是只读校验，动作是 `flow.test`∩成员，
  声明为 `("flow", "test")`（不是 `update`：只有 update 的账号不该能跑校验，只有 test 的
  也不该被外层门禁挡掉）；只声明 `("flow", "read")` 的 `GET /flows/{id}` 是另一条。

验证边界：本文件只断言**授权闸的放行/拒绝**与响应信封里的模块位，不断言进程快照的内容
质量、也不断言日志文件本身的字节（那属于 `/processes`、`/runtime-logs` 各自的用例），
旧 `/logs` 只断言「路由不存在」这一个事实。
"""

from __future__ import annotations

import uuid
from typing import Any, Awaitable, Callable, Mapping

import support
from dfc.services.auth import perm
from dfc.services.flow import flow as flow_service
from dfc.store.pg import Database
from dfc.web.handlers import flow as flow_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

#: 平台模块的声明 = `(模块 ID, "")`：动作位留空串表示「模块级读」，能做什么由平台固定
#: 政策决定（`perm.PLATFORM_POLICY`），不存在空间动作。
IDENTITY_READ = ("identity", "")
NODE_READ = ("node", "")
#: `service_log` 现为平台 `read` 政策（展示名「系统状态」），normal 出厂不自动授权，
#: 管理员可在角色矩阵里显式开启（§9.17）。它不再是旧 `/nodes/{id}/logs` 的闸门，
#: 新版日志入口是 `/nodes/{id}/runtime-logs`。
SERVICE_LOG_READ = ("service_log", "")
#: 业务模块的声明 = `(模块 ID, 动作)`：动作必须在该模块词表里（`perm.ACTIONS_BY_MODULE`）。
#: 契约 `:527` / `:658`：`POST /flows/{id}/validate` 是只读校验，动作是 `flow.test`。
FLOW_TEST = ("flow", "test")

IDENTITY_PAYLOAD_KEYS = {"node_id", "identity_set_revision", "items", "total", "page", "size"}
PROCESS_PAYLOAD_KEYS = {"sampled_at", "quality", "quality_reason", "processes"}

NODE_PASSWORD = "Perm#Node2026aa"
AUDITOR_ACCOUNT = "perm_behavior_auditor"
AUDITOR_PASSWORD = "Auditor#2026aa"

#: `copy_from="normal"` 的出厂位（`bootstrap.ensure_role_modules`）：除保留模块
#: （`perm.RESERVED_MODULES` = identity）外全开，并显式排除 service_log（初始化不自动
#: 授权；service_log 不再是保留位，管理员可显式开启）。自定义角色改位就在这份表上覆盖；
#: PUT 必须提交恰含 17 项的完整替换（契约 §9.7），identity 只能是 false（提交 true 会被
#: 强制回 false），service_log 可以 true 并保留。
NORMAL_MODULES: dict[str, bool] = {
    module_id: module_id not in perm.RESERVED_MODULES and module_id != "service_log"
    for module_id in perm.MODULE_IDS
}


# --------------------------------------------------------------------------- 基本断言


def _assert_module_row(pair: tuple[str, str]) -> None:
    """断言声明落在真实的「模块 + 动作」词表里——不是随手编的字符串。"""
    module_id, action = pair
    module = perm.MODULE_INDEX.get(module_id)
    assert module is not None, pair
    if action:
        # 只有业务模块有空间动作词表；平台模块的动作位必须是空串。
        assert module.module_type == "business", (pair, module.module_type)
        assert action in perm.ACTIONS_BY_MODULE[module_id], pair
    else:
        assert module.module_type == "platform", pair


def _assert_denied(response: support.Response, pair: tuple[str, str]) -> None:
    """权限闸拒绝：403 + `auth.forbidden` + 信封里回的就是这条声明。"""
    assert response.status == 403, response.raw
    assert response.code == 403, response.json
    assert response.err == "auth.forbidden", response.json
    data = response.data or {}
    assert data.get("module_id") == pair[0], data
    if pair[1]:
        assert data.get("action") == pair[1], data
    else:
        # 平台模块的读拒绝只回模块位：平台侧没有空间动作可报。
        assert "action" not in data, data


# --------------------------------------------------------------------------- 造数帮手


async def _db(dsn: str) -> Database:
    database = Database(dsn, name="dfc-test-perms-behavior", min_size=1, max_size=2)
    await database.open()
    return database


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    database = await _db(dsn)
    try:
        await database.execute(sql, params)
    finally:
        await database.close()


async def _seed_node(dsn: str, node_id: str, ip: str) -> str:
    """直插一个活跃节点行。

    0060 的 `ck_node_active_row_credentials` 要求活跃行同时有安装目录与两列凭据密文；
    本文件不触发解密，占位密文形似即可（`v1:<key_id>:<nonce>:<ct>`）。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir, "
        "os_username_cipher, os_password_cipher) "
        "VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', %s, %s)",
        (
            node_id,
            node_id,
            ip,
            "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
            "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
        ),
    )
    return node_id


SEED_USER: dict[str, Any] = {
    "id": "perm-seed-user",
    "account": "admin",
    "name": "admin",
    "role": "super",
}


async def _seed_flow(dsn: str, flow_id: str, *, owner: str | None = None) -> str:
    """用服务层建一个草稿流程（契约没有创建路由，造数走 `create_flow`）。

    `workspace_id` / `category_id` 现在都是必填（架构 §A.1.R：没有默认空间兜底），
    指向 `conftest.py` 每用例播好的测试空间与默认分类。造数账号是内置超管，
    `create_flow` 里的空间成员校验按平台身份放行。
    """
    payload: dict[str, Any] = {
        "id": flow_id,
        "name": flow_id,
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
    }
    if owner is not None:
        payload["owner"] = owner
    database = await _db(dsn)
    try:
        await flow_service.create_flow(database, SEED_USER, payload)
    finally:
        await database.close()
    return flow_id


async def _make_role(
    api: support.Api,
    admin: str,
    key: str,
    name: str,
    overrides: Mapping[str, bool] | None = None,
) -> None:
    """建一个 `copy_from="normal"` 的自定义角色，再按 17 模块布尔表覆盖指定位。

    契约 §9.7：`PUT /permissions/{role}` 的 `modules` 是**恰含 17 项的完整替换**，
    所以这里在 `NORMAL_MODULES` 上覆盖，而不是只发被改的那几项。
    """
    modules = dict(NORMAL_MODULES)
    for module_id, allowed in (overrides or {}).items():
        assert module_id in perm.MODULE_INDEX, module_id
        modules[module_id] = bool(allowed)
    created = await api.post(
        "/roles",
        token=admin,
        body={
            "key": key,
            "name": name,
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert created.status == 201, created.raw
    saved = await api.put(
        f"/permissions/{key}",
        token=admin,
        body={
            "modules": modules,
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert saved.status == 200, saved.raw
    # identity 是唯一保留位：即使请求里写 true 也会被强制回 false（契约 §9.7）。
    assert saved.data["modules"]["identity"] is False, saved.data


async def _make_user(api: support.Api, admin: str, account: str, role: str) -> str:
    created = await api.create_user(admin, account, role=role, password=NODE_PASSWORD)
    assert created.status == 201, created.raw
    return await api.login_token(account, NODE_PASSWORD)


async def _auditor_token(api: support.Api, admin: str) -> str:
    created = await api.create_user(
        admin, AUDITOR_ACCOUNT, role="auditor", password=AUDITOR_PASSWORD
    )
    assert created.status == 201, created.raw
    return await api.login_token(AUDITOR_ACCOUNT, AUDITOR_PASSWORD)


# --------------------------------------------------------------------------- 1. 声明来自词表


def test_declared_perms_are_catalog_rows() -> None:
    """四个端点的 `required_perms` 必须是「模块 + 动作」词表里的行，且与本文件的落点一致。

    这条用例同时钉住 D-185 的落点：`GET /nodes/{id}/identities` 在契约里两处口径不同
    （§8.10 `:665` 写 `node.operate`，§9.13 `:1743` / `:1764` 写身份模块），实现取后者：
    模块位是 `identity`、动作位留空（平台固定政策 `super`），角色维度由 handler 的
    `IDENTITY_READ_ROLES` 二次收口。若将来契约方定成 `node`，这条会先红，提示同步改
    行为断言。

    平台端点（identities / processes）的动作位是空串：平台模块只有模块级读，不存在可
    声明的空间动作；`POST /flows/{id}/validate` 是业务模块，动作是 `test`。
    """
    cases: tuple[tuple[type, str, tuple[str, str]], ...] = (
        (node_identity_handlers.NodeIdentitiesHandler, "GET", IDENTITY_READ),
        (flow_handlers.FlowValidateHandler, "POST", FLOW_TEST),
    )
    for handler, method, pair in cases:
        spec = handler.required_perms[method]
        assert (spec[0], spec[1]) == pair, (handler.__name__, method, spec)
        assert len(spec) == 2, (handler.__name__, method, spec)
        _assert_module_row(pair)

    # `/nodes/{id}/processes` 的模块闸 = node：handler 走 `required_perms = {}` +
    # `auth_only_methods = {"GET"}`，由 handler 内的 `_assert_ops_read` 调
    # `perm.can_platform` 收口，使 403 信封的 data.module_id 稳定回 node（而不是 base
    # 缺声明时的默认位）。旧 `/nodes/{id}/logs` 已整条删除（`:1338` / `:2007`）。
    handler = node_ops_handlers.NodeProcessHandler
    assert "GET" not in handler.required_perms, handler.__name__
    assert "GET" in handler.auth_only_methods, handler.__name__
    assert not hasattr(node_ops_handlers, "NodeLogsHandler"), "旧 logs handler 应已删除"


# --------------------------------------------------------------------------- 2. identities


async def _scenario_identities(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    node_id = await _seed_node(dsn, "node-perm-identities", "10.6.1.1")

    # identity 是平台保留模块（`PLATFORM_POLICY["identity"] == "super"`）：normal 出厂
    # 就是 false，角色里也授不出来（`_make_role` 里断言了 PUT 后的回读）。
    await _make_role(api, admin, "idreadnone", "无身份读", {"identity": True})
    blocked = await _make_user(api, admin, "idreadnone", "idreadnone")
    _assert_denied(await api.get(f"/nodes/{node_id}/identities", token=blocked), IDENTITY_READ)

    # 契约 §9.9.1：AUDITOR 固定只开 audit，不得借 identity 读取（旧模型里它靠
    # `identity.read=read` 能进，新模型的模块闸直接拒绝）。
    auditor = await _auditor_token(api, admin)
    _assert_denied(await api.get(f"/nodes/{node_id}/identities", token=auditor), IDENTITY_READ)

    ok = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert ok.status == 200, ok.raw
    assert set(ok.data) == IDENTITY_PAYLOAD_KEYS, ok.data
    assert ok.data["items"] == [], ok.data


def test_node_identities_get_requires_identity_read(api_db: str) -> None:
    _run(_scenario_identities, api_db)


# --------------------------------------------------------------------------- 3. processes


async def _scenario_processes(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    node_id = await _seed_node(dsn, "node-perm-processes", "10.6.1.2")

    await _make_role(api, admin, "nodereadnone", "无节点读", {"node": False})
    blocked = await _make_user(api, admin, "nodereadnone", "nodereadnone")
    _assert_denied(await api.get(f"/nodes/{node_id}/processes", token=blocked), NODE_READ)

    # auditor 同样进不来：节点模块是平台 `read` 政策，但 auditor 的模块布尔只有 audit。
    auditor = await _auditor_token(api, admin)
    _assert_denied(await api.get(f"/nodes/{node_id}/processes", token=auditor), NODE_READ)

    ok = await api.get(f"/nodes/{node_id}/processes", token=admin)
    assert ok.status == 200, ok.raw
    assert set(ok.data) == PROCESS_PAYLOAD_KEYS, ok.data


def test_node_processes_require_node_read(api_db: str) -> None:
    _run(_scenario_processes, api_db)


# --------------------------------------------------------------------------- 4. logs


def _assert_route_gone(resp: support.Response) -> None:
    """映射表里没有这条路径：框架兜底 404 `common.route_not_found`，无 data。"""
    assert resp.status == 404, resp.raw
    assert resp.err == "common.route_not_found", resp.raw
    assert resp.data is None, resp.data
    assert resp.headers.get("Content-Type", "").startswith("application/json"), resp.headers


async def _scenario_legacy_logs_gone(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    node_id = await _seed_node(dsn, "node-perm-logs", "10.6.1.3")

    # 旧 `/nodes/{id}/logs` 已下线（`:1338` / `:2007`）：不论角色与模块位一律 404。
    await _make_role(api, admin, "nologread", "无日志读", {"node": False})
    blocked = await _make_user(api, admin, "nologread", "nologread")
    _assert_route_gone(await api.get(f"/nodes/{node_id}/logs", token=blocked))

    auditor = await _auditor_token(api, admin)
    _assert_route_gone(await api.get(f"/nodes/{node_id}/logs", token=auditor))

    # 只开 service_log、关掉 node：过去会放行下载，现在仍是 404；但同一角色读进程
    # 快照仍因缺 node 而 403（服务日志授权不外溢到进程诊断）。
    await _make_role(
        api, admin, "svclogon", "仅系统状态", {"node": False, "service_log": True}
    )
    svc_only = await _make_user(api, admin, "svclogon", "svclogon")
    _assert_route_gone(await api.get(f"/nodes/{node_id}/logs", token=svc_only))
    _assert_denied(
        await api.get(f"/nodes/{node_id}/processes", token=svc_only), NODE_READ
    )

    _assert_route_gone(await api.get(f"/nodes/{node_id}/logs", token=admin))


def test_legacy_node_logs_route_is_gone(api_db: str) -> None:
    _run(_scenario_legacy_logs_gone, api_db)


# --------------------------------------------------------------------------- 5. node 模块即闸门


async def _scenario_ops_role_gate(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    node_id = await _seed_node(dsn, "node-perm-ops", "10.6.1.4")

    # 进程诊断读只认 node 模块布尔（`:566` / `:1302`）；旧日志下载路由已删除，
    # 故只有 node 的自定义角色进程 200、旧 logs 仍 404。
    await _make_role(api, admin, "nodefull", "节点读全量", {"node": True})
    full_reader = await _make_user(api, admin, "nodefull", "nodefull")

    processes = await api.get(f"/nodes/{node_id}/processes", token=full_reader)
    assert processes.status == 200, processes.raw
    assert set(processes.data) == PROCESS_PAYLOAD_KEYS, processes.data

    _assert_route_gone(await api.get(f"/nodes/{node_id}/logs", token=full_reader))

    ok = await api.get(f"/nodes/{node_id}/processes", token=admin)
    assert ok.status == 200, ok.raw
    assert set(ok.data) == PROCESS_PAYLOAD_KEYS, ok.data


def test_ops_read_limited_to_node_module_holders(api_db: str) -> None:
    _run(_scenario_ops_role_gate, api_db)


# --------------------------------------------------------------------------- 6. validate


async def _scenario_flow_validate(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # 读与写是两条声明（`("flow","read")` / `("flow","update")`），共用 `flow` 模块位：
    # 模块关掉时两条都 403，且信封里的 action 必须各是各自声明的那一个。
    await _make_role(api, admin, "noflow", "无流程", {"flow": False})
    reader = await _make_user(api, admin, "noflow", "noflow")
    flow_id = await _seed_flow(dsn, "flow-perm-validate", owner="noflow")

    _assert_denied(await api.get(f"/flows/{flow_id}", token=reader), ("flow", "read"))
    # 校验是只读 7 项检查（契约 :527）：缺 `flow` 时 403，动作位回的是 `test`。
    _assert_denied(
        await api.post(
            f"/flows/{flow_id}/validate",
            token=reader,
            body={},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        ),
        FLOW_TEST,
    )

    ok = await api.post(
        f"/flows/{flow_id}/validate",
        token=admin,
        body={},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert ok.status == 200, ok.raw
    assert "ok" in ok.data, ok.data


def test_flow_validate_requires_flow_test(api_db: str) -> None:
    _run(_scenario_flow_validate, api_db)


# --------------------------------------------------------------------------- 运行脚手架

Scenario = Callable[[support.Api, str], Awaitable[None]]


async def _main(scenario: Scenario, dsn: str) -> None:
    async with support.running_api(dsn) as api:
        await scenario(api, dsn)


def _run(scenario: Scenario, dsn: str) -> None:
    support.run(lambda: _main(scenario, dsn))
