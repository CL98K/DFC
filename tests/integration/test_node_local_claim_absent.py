"""`W-NODE-LOCAL-CLAIM`：执行器侧「本地认领」路由在服务端**不存在**——负向 e2e + 正向对照。

设计依据：`docs/design/测试与验收.md:261` 明确执行器（worker）**不做维护**，维护动作只走
平台侧 `POST /api/v1/nodes/{id}/operations` 并等节点回报；因此「节点自己来领一条本地维护
任务」这类路由不该存在。本文件用四层互相独立的证据证明它确实不存在，而不是只断言某个
状态码。

## 判定口径（为什么不能只看状态码）

`dfc/app.py::make_app` 的手册列表尾部是：

    (r"/assets/(.*)", AssetHandler, ...)
    (r"/(.*)", FrontendHandler, ...)

也就是**任意**未注册路径都会命中 SPA 回退，`FrontendHandler.get` 在 `web/dist/index.html`
不存在时直接 `finish(NO_BUILD_HINT)`（200 `text/html`「前端还没构建」），存在时回 `index.html`。
所以 `/internal/...` 这类路径拿到的**永远是 200 HTML**，既不是 404 也不是 405——用它当
「不存在」的判据会把「泛化兜底」误读成「显式拒绝」。真正带契约失败体的兜底只有
`dfc/web/routes.py:78` 的 `(API_PREFIX + r"/.*", ApiNotFoundHandler)`，且只覆盖 `/api/v1/*`
（`err = "common.route_not_found"`，见 `dfc/web/handlers/base.py:80`）。

本文件因此把「不存在」拆成：

1. **运行时反射**：真实 `Application` 的 `PathMatches` 规则里没有任何本地认领形状，五个假
   路径只落在 `/(.*)` → `FrontendHandler` 上（`test_served_router_has_no_local_claim_rule`）；
2. **处理器路由表**：`dfc.web.handlers` 与 `dfc.web.handlers.ext` 各模块的 `ROUTES` 也没有
   （`test_domain_route_tables_have_no_local_claim_rule`）；
3. **HTTP 行为**：裸路径打到 SPA 回退 = 不是 API 信封、非 500、不漏栈/仓库路径
   （`test_fake_paths_are_not_answered_by_any_api_handler`）；`/api/v1` 前缀的同形状路径落
   `ApiNotFoundHandler` 泛化兜底 → 404 `common.route_not_found`
   （`test_api_prefixed_fake_paths_fall_to_the_generic_api_404`）；
4. **正向对照**：平台侧 operations 面确实可用（登记 → 202（`stop`）、详情 → 200），证明「维护能力存在，
   只是不经执行器本地认领」（`test_platform_operations_api_is_the_real_maintenance_surface`）。

外加一条**反向证据**：`test_probe_catches_a_registered_local_claim_route` 往规则集里塞一条
假路由，探测函数必须报出违规——否则第 1 层断言可能只是空转。

未覆盖：这些用例不启动真实节点进程，也没有真实 worker 会去「尝试认领」；它们证明的是
**服务端没有这条路由**，而不是「worker 侧代码里没有调用点」（后者由执行器单测负责）。
"""

from __future__ import annotations

import importlib
import pkgutil
import re
import uuid
import zlib
from datetime import datetime, timezone
from typing import Any

import pytest
from tornado.routing import PathMatches, RuleRouter

import dfc.app as app_module
import dfc.web.handlers as handlers_pkg
import support
from dfc.store.pg import Database

#: 探针里用的假节点 / 假操作号（不落库，只出现在 URL 里）。
NODE_ID = "node-local-claim-probe"
OPERATION_ID = "op-local-claim-probe"

#: 本地认领**形状**：只盯「节点自己领维护任务」的语义，不用 `internal` / `ack` 单词判定——
#: `dfc/web/handlers/ext/node_identity.py:352-360` 的机器上报与 `ext/alerts.py:173` 的告警
#: 确认都是**合法存在**的端点，一刀切会把它们误判成违规。
_LOCAL_CLAIM_SHAPE = re.compile(r"local[-_]?(operations|claim)|/claim(?:/|$)", re.IGNORECASE)

#: 五个「假如执行器侧本地认领存在，最可能长这样」的路径（方法按读写语义给）。
FAKE_ENDPOINTS: tuple[tuple[str, str], ...] = (
    ("GET", "/internal/nodes/{node}/local-operations"),
    ("GET", "/internal/nodes/{node}/local-operations/next"),
    ("POST", "/internal/nodes/{node}/local-operations/{operation}/ack"),
    ("POST", "/internal/nodes/{node}/tasks/claim"),
    ("POST", "/internal/nodes/{node}/tasks/{task}/ack"),
)

#: `POST /nodes/{id}/operations` 的登记摘要字段（契约 §9.13.1 第 1 行的子集）。
SUMMARY_KEYS = {"operation_id", "node_id", "kind", "state", "revision", "created_at"}


# --------------------------------------------------------------------------- #
# 路由反射
# --------------------------------------------------------------------------- #
def _served_rules(app: Any) -> list[tuple[str, Any]]:
    """真实装配的 `PathMatches` 规则：`(正则, target)`，按手册顺序。

    `Application` 的 `default_router` 是 `RuleRouter([Rule(HostMatches, [Rule(PathMatches, …)])])`，
    外层 host 规则不是路径规则，所以要下钻；`RuleRouter` 之外的分支（如嵌套的子应用）同样
    递归处理，避免漏看。
    """
    found: list[tuple[str, Any]] = []

    def walk(rules: Any) -> None:
        for rule in rules:
            matcher = rule.matcher
            if isinstance(matcher, PathMatches):
                found.append((matcher.regex.pattern, rule.target))
            target = rule.target
            if isinstance(target, RuleRouter):
                walk(target.rules)

    walk(app.default_router.rules)
    return found


def _handler_name(target: Any) -> str:
    """`Rule` 的 target 可能是处理类，也可能是 `(处理类, kwargs)` 二元组。"""
    if isinstance(target, tuple):
        target = target[0]
    return getattr(target, "__name__", repr(target))


def _is_local_claim(pattern: str) -> bool:
    """该路由模式是否表达「执行器本地认领」。

    `internal` + `/ack` 单独出现都不算（见 `_LOCAL_CLAIM_SHAPE` 上的说明），必须两者同时
    出现，或命中 `local-operations` / `/claim` 形状。
    """
    if _LOCAL_CLAIM_SHAPE.search(pattern):
        return True
    # `PathMatches` 的正则带 `$` 锚，所以 `/ack` 之后可能是 `/`、行尾、或字面量 `$`。
    has_ack = re.search(r"/ack(?:/|\$|$)", pattern) is not None
    return "internal" in pattern.lower() and has_ack


def _violations(rules: list[tuple[str, Any]]) -> list[tuple[str, str]]:
    return [(pattern, _handler_name(target)) for pattern, target in rules if _is_local_claim(pattern)]


def _matched_handlers(rules: list[tuple[str, Any]], path: str) -> list[str]:
    """该路径会被哪些处理类接住（`re.match` 足够：`PathMatches` 的正则自带 `$`）。"""
    return [_handler_name(target) for pattern, target in rules if re.match(pattern, path)]


def _domain_route_tables() -> list[tuple[str, list[tuple[str, Any]]]]:
    """`dfc.web.handlers` 及其子包各模块导出的 `ROUTES`。"""
    tables: list[tuple[str, list[tuple[str, Any]]]] = []
    own = getattr(handlers_pkg, "ROUTES", None)
    if own:
        tables.append(("dfc.web.handlers", list(own)))
    for info in pkgutil.walk_packages(handlers_pkg.__path__, prefix=f"{handlers_pkg.__name__}."):
        module = importlib.import_module(info.name)
        routes = getattr(module, "ROUTES", None)
        if routes:
            tables.append((info.name, list(routes)))
    return tables


def _fake_paths() -> list[tuple[str, str]]:
    return [
        (
            method,
            template.format(node=NODE_ID, operation=OPERATION_ID, task="task-local-claim-probe"),
        )
        for method, template in FAKE_ENDPOINTS
    ]


# --------------------------------------------------------------------------- #
# 1. 运行时反射：真实 Application 里没有这条路由
# --------------------------------------------------------------------------- #
def test_served_router_has_no_local_claim_rule() -> None:
    app = app_module.make_app(None)
    rules = _served_rules(app)

    # 防空转：手册确实被读到了，而且尾部就是 SPA 回退 + API 兜底。
    assert len(rules) > 100, f"只读到 {len(rules)} 条规则，反射本身失效"
    assert ("/(.*)$", "FrontendHandler") in [(p, _handler_name(t)) for p, t in rules]
    assert any(p == "/api/v1/.*$" for p, _ in rules), "缺少 /api/v1 兜底规则"

    assert _violations(rules) == [], "执行器侧本地认领路由被注册进了真实应用"

    # 五个假路径没有任何 API 处理类接住，只落在 SPA 回退 `/(.*)` 上。
    for method, path in _fake_paths():
        handlers = _matched_handlers(rules, path)
        assert handlers, f"{method} {path} 居然没有任何规则匹配"
        assert handlers == ["FrontendHandler"], f"{method} {path} 被 {handlers} 接住"


# --------------------------------------------------------------------------- #
# 2. 处理器路由表：各领域模块也没有导出这条路由
# --------------------------------------------------------------------------- #
def test_domain_route_tables_have_no_local_claim_rule() -> None:
    tables = _domain_route_tables()
    assert len(tables) > 10, f"只读到 {len(tables)} 个模块的路由表，遍历本身失效"

    total = sum(len(routes) for _, routes in tables)
    assert total > 100, f"共读到 {total} 条领域路由，少于手册规模，遍历可能漏模块"

    violations = [
        (module_name, pattern)
        for module_name, routes in tables
        for pattern, _handler in routes
        if _is_local_claim(pattern)
    ]
    assert violations == [], f"某模块导出了本地认领路由：{violations}"

    # 精确性对照：合法的机器上报与告警确认都在表里，且都没被判成违规。
    patterns = {pattern for _, routes in tables for pattern, _handler in routes}
    assert "/api/v1/internal/nodes/([^/]+)/reports" in patterns
    assert "/api/v1/alerts/([^/]+)/ack" in patterns


# --------------------------------------------------------------------------- #
# 3. HTTP：裸路径只落到 SPA 回退（200 HTML，不是 API 信封、不漏栈）
# --------------------------------------------------------------------------- #
def test_fake_paths_are_not_answered_by_any_api_handler(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        for method, path in _fake_paths():
            resp = await api.request(method, path, path_prefix="")

            assert resp.status != 500, f"{method} {path} 打出了 500（未处理异常）：{resp.raw[:400]}"
            # 不是 API 信封：本地认领若存在就会回 `code/err/data`，这里必须解析不出 JSON。
            assert resp.json is None, f"{method} {path} 回了 API 信封：{resp.raw[:400]}"
            assert "text/html" in resp.headers.get("Content-Type", ""), resp.headers
            # 兜底页不能把实现细节漏给调用方。
            for leak in ("Traceback", '.py", line', "dfc/web", "dfc\\\\web"):
                assert leak not in resp.raw, f"{method} {path} 的响应漏了 {leak!r}"

    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


# --------------------------------------------------------------------------- #
# 4. `/api/v1` 前缀的同形状路径 → 泛化 API 404（口径见模块 docstring）
# --------------------------------------------------------------------------- #
def test_api_prefixed_fake_paths_fall_to_the_generic_api_404(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        for method, path in _fake_paths():
            full = f"/api/v1{path}"
            resp = await api.request(method, full, path_prefix="")

            # 这条断言只说明「没有**具体**路由」，落的是 `ApiNotFoundHandler` 泛化兜底
            # （`dfc/web/routes.py:78`）；与第 1、3 层合起来才是「不存在」的完整证据。
            assert resp.status == 404, f"{method} {full} 期望 404，实得 {resp.status}：{resp.raw[:400]}"
            assert resp.err == "common.route_not_found", resp.json
            assert resp.code == 404, resp.json

    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


# --------------------------------------------------------------------------- #
# 5. 正向对照：平台侧 operations 面才是真正的维护入口
# --------------------------------------------------------------------------- #
def _seeded_ip(node_id: str) -> str:
    """由 node_id 稳定派生 IP（`uq_node_ip` 要求同库唯一；`hash()` 带进程盐不可用）。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.8.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-local-claim-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _seed_node(dsn: str, node_id: str) -> None:
    """直插一台在线节点（迁移 0060 约束 B：活跃行必须同时有安装目录与两列凭据密文）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', 1, 0, '1.0.0', NULL, NULL, %s, 'linux', 'amd64',"
        " '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (node_id, f"节点 {node_id}", _seeded_ip(node_id), datetime.now(timezone.utc)),
    )


def test_platform_operations_api_is_the_real_maintenance_surface(api_db: str) -> None:
    node_id = f"node-local-claim-{uuid.uuid4().hex[:12]}"
    operation_id = str(uuid.uuid4())

    async def scenario(api: support.Api) -> None:
        await _seed_node(api_db, node_id)
        token = await api.ready_token()

        created = await api.post(
            f"/nodes/{node_id}/operations",
            token=token,
            body={
                "operation_id": operation_id,
                "kind": "stop",
                "components": ["worker", "nats"],
                "expected_control_revision": 1,
            },
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        # `CREATED_STATUS`（`dfc/services/node/operations.py:191`）：install 201、stop/uninstall 202、
        # drain 202、resume 200；本用例用 stop，因此期望 202。
        assert created.status == 202, created.raw
        assert SUMMARY_KEYS <= set(created.data), created.data
        assert created.data["operation_id"] == operation_id
        assert created.data["node_id"] == node_id
        assert created.data["kind"] == "stop"

        detail = await api.get(f"/nodes/{node_id}/operations/{operation_id}", token=token)
        assert detail.status == 200, detail.raw
        assert detail.data["operation_id"] == operation_id
        assert detail.data["state"] == created.data["state"]

        listing = await api.get(f"/nodes/{node_id}/operations", token=token)
        assert listing.status == 200, listing.raw
        # 分页信封 `dfc/common/paging.py:85`：`{items,total,page,size}`。
        assert [row["operation_id"] for row in listing.data["items"]] == [operation_id]
        assert listing.data["total"] == 1

        # 同一台节点、同一个号：本地认领形状的路径依然不是 API（不是 201/200 信封）。
        for method, path in _fake_paths():
            resp = await api.request(method, path, token=token, path_prefix="")
            assert resp.json is None, f"{method} {path} 带 token 也回了 API 信封：{resp.raw[:400]}"

    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


# --------------------------------------------------------------------------- #
# 6. 反向证据：塞一条假路由进去，探测必须报违规
# --------------------------------------------------------------------------- #
class _LocalClaimHandler:  # pragma: no cover - 只作为假 target 参与反射
    """假想中的「本地认领」处理类；不被任何手册引用。"""


def test_probe_catches_a_registered_local_claim_route() -> None:
    app = app_module.make_app(None)
    rules = _served_rules(app)
    assert _violations(rules) == []

    # 「注册了就会红」：形状命中与 internal+ack 命中各来一条。
    injected = [
        *rules,
        (r"/api/v1/internal/nodes/([^/]+)/local-operations$", _LocalClaimHandler),
        (r"/api/v1/internal/nodes/([^/]+)/tasks/([^/]+)/ack$", _LocalClaimHandler),
    ]
    caught = _violations(injected)
    assert len(caught) == 2, caught
    assert {pattern for pattern, _name in caught} == {
        "/api/v1/internal/nodes/([^/]+)/local-operations$",
        "/api/v1/internal/nodes/([^/]+)/tasks/([^/]+)/ack$",
    }
    assert all(name == "_LocalClaimHandler" for _pattern, name in caught), caught

    # 假路由会让第 1 层断言失败（复现「断言必红」），而恢复后重新为空。
    assert _violations(rules) == []
