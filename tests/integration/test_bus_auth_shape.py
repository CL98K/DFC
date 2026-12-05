"""`GET /bus/overview` 与 `GET /nodes/{id}/bus` 的授权**形状**（契约 §9.14 / §9.9.1）。

拆开两条独立的半边来断言，避免和 `test_bus_api.py` 里那个把「平台门 + 业务投影」
串起来跑的大用例混在一起：

1. **平台半边（模块门）**：`/bus/overview` 要 `bus` 模块、`/nodes/{id}/bus` 要 `node`
   模块，`perm.can_platform` 判定。`auditor` 只持有 `audit`，两个端点恒 403；
   `super` 恒通过。403 的安全详情只给 `{"module_id": ...}`——平台模块不按 workspace
   授权，故不带 `action` / `workspace_id`（§2.2 允许模块门 action 缺席）。
2. **判定顺序**：平台门在 `_visible_executions` 之前，所以 `auditor` 传一个
   **不可见**的 `workspace_id` 也只能拿到 403 `auth.forbidden`，而不是 404
   `workspace.not_found`——不泄露该空间是否存在。
3. **404 只在平台门通过后**才可能出现：`super` 传不存在的 `workspace_id` 回
   404 `workspace.not_found`（与「存在但无权」同形）。
4. **节点门**：不存在的节点在 `node` 模块通过后才回 404 `node.not_found`。

这些用例都不造任何总线样本——授权发生在采样之前，`items` 为空不影响判定。
"""

from __future__ import annotations

import support
from dfc.services.auth import perm
from test_bus_api import (
    BUS_READ_PATHS,
    _base_seed,
    _create_user,
    _perm_revision,
    _run,
    _seed,
)

BUS_MODULE_OF_PATH = {"/bus/overview": "bus", "/nodes/nd_broker/bus": "node"}


def test_bus_auth_platform_gate_shape(api_db):
    """平台门的三种主体 + 403 详情形状 + 与 workspace_id 的判定顺序。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()

        # 1) 匿名：401 auth.required（auth_only_methods 只要求先登录，不放行匿名）
        for path in BUS_READ_PATHS:
            anon = await api.get(path)
            assert anon.status == 401, anon.json
            assert anon.err == "auth.required", anon.json

        # 2) super：两个端点都 200
        for path in BUS_READ_PATHS:
            ok = await api.get(path, token=admin)
            assert ok.status == 200, f"{path}: {ok.json}"

        # 3) auditor：只有 audit 模块 → 两个端点都 403，详情只含 module_id
        _, auditor = await _create_user(api, admin, "bus_shape_auditor", role="auditor")
        for path in BUS_READ_PATHS:
            denied = await api.get(path, token=auditor)
            assert denied.status == 403, f"{path}: {denied.json}"
            assert denied.err == "auth.forbidden", denied.json
            assert denied.data == {"module_id": BUS_MODULE_OF_PATH[path]}, denied.data

        # 4) 判定顺序：auditor 带一个不可见 workspace_id，仍是 403（平台门在前），
        #    不能变成 404 workspace.not_found（那会泄露空间存在性）。
        for path in BUS_READ_PATHS:
            denied = await api.get(path + "?workspace_id=ws_does_not_exist", token=auditor)
            assert denied.status == 403, f"{path}: {denied.json}"
            assert denied.err == "auth.forbidden", denied.json
            assert denied.data == {"module_id": BUS_MODULE_OF_PATH[path]}, denied.data

        # 5) 平台门通过后，不存在的 workspace_id 才回 404（super 有 bus 模块）
        missing = await api.get("/bus/overview?workspace_id=ws_does_not_exist", token=admin)
        assert missing.status == 404, missing.json
        assert missing.err == "workspace.not_found", missing.json
        assert missing.data is None, missing.data

        # 6) 节点门通过后，不存在的节点才回 404 node.not_found
        missing_node = await api.get("/nodes/nd_does_not_exist/bus", token=admin)
        assert missing_node.status == 404, missing_node.json
        assert missing_node.err == "node.not_found", missing_node.json

    _run(api_db, scenario)


def test_bus_auth_requires_each_module_independently(api_db):
    """`bus` 与 `node` 是两个独立模块：关掉一个不影响另一个的平台门。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()
        _, token = await _create_user(api, admin, "bus_shape_normal", role="normal")

        # 出厂 normal 有 bus + node（唯一保留模块是 identity，service_log 初始化不自动授权）→ 都 200
        for path in BUS_READ_PATHS:
            ok = await api.get(path, token=token)
            assert ok.status == 200, f"{path}: {ok.json}"

        # 只保留 bus，关掉 node → overview 200、节点钻取 403(node)
        only_bus = await api.put(
            "/permissions/normal",
            token=admin,
            body={
                "modules": {module_id: module_id == "bus" for module_id in perm.MODULE_IDS},
                "expected_permission_revision": await _perm_revision(api, admin),
            },
        )
        assert only_bus.status == 200, only_bus.json
        assert (await api.get("/bus/overview", token=token)).status == 200
        node_denied = await api.get("/nodes/nd_broker/bus", token=token)
        assert node_denied.status == 403, node_denied.json
        assert node_denied.data == {"module_id": "node"}, node_denied.data

        # 反过来只保留 node，关掉 bus → 节点钻取 200、overview 403(bus)
        only_node = await api.put(
            "/permissions/normal",
            token=admin,
            body={
                "modules": {module_id: module_id == "node" for module_id in perm.MODULE_IDS},
                "expected_permission_revision": await _perm_revision(api, admin),
            },
        )
        assert only_node.status == 200, only_node.json
        assert (await api.get("/nodes/nd_broker/bus", token=token)).status == 200
        bus_denied = await api.get("/bus/overview", token=token)
        assert bus_denied.status == 403, bus_denied.json
        assert bus_denied.data == {"module_id": "bus"}, bus_denied.data

    _run(api_db, scenario)
