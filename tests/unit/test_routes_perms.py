"""A4：路由权限声明必须齐全（契约 §9.6「缺声明一律拒绝」）。

这条纪律靠「每请求检查」在运行时兜底，但错误应该在测试期暴露：
凡是 `ApiHandler` 子类支持的 HTTP 方法，都必须在 `required_perms` 里显式声明
（`anonymous` / `perm_free` 例外），且声明的 `(module_id, action)` 必须是合法值——
契约 §9.9.1：`module_id` 是 16 个模块之一，业务模块的动作取自空间动作词表；
平台模块只有固定政策，声明空串表示「模块级」判读，声明锁定动作
（见 `perm.PLATFORM_LOCKED_ACTIONS`，如 `node.operate`、`settings.write`）
表示写/运维动作，只有内置 SUPER 能过。

`auth_only_methods` 是等同强度的**另一种显式声明**（契约 §9.9.1 的两层授权：
动作权限 ∩ active 空间成员身份）。它不豁免声明，只是把「声明什么」从
一条 `(module_id, action)` 换成「此处只要求登录，授权由服务层按空间成员身份与
逐资产动作权限判定」。因此下面的检查把二者都算作已声明，同时保证：

* 同一方法不能既在 `required_perms` 又在 `auth_only_methods`（两种口径并存会让
  读者无法判断到底哪一层在判）；
* `auth_only_methods` 里的方法必须真的被实现（写错方法名等于静默放行）。

WebSocket 处理器不是 `ApiHandler` 子类（首帧认证、没有 `required_perms`），但**不能**
因此从这条纪律里消失：新增一条 WS 通道要么进 `EXEMPT_HANDLERS`（说明认证发生在哪里），
要么进 `WS_HANDLERS_WITH_AUTH`，并在这里证明判权真的落在某处（契约 §9.13.2 的交互终端
就是「handler 只做首帧认证，判权在服务层」的形态）。「跳过所有 websocket 类」等于把新增
WS 通道的权限检查从 CI 里摘掉，不允许。
"""

from __future__ import annotations

import inspect
from typing import Any

import pytest
import tornado.websocket

from dfc.services.auth import perm
from dfc.services.node import terminal as terminal_service
from dfc.web.handlers.base import ApiHandler, implements
from dfc.web.routes import ROUTES

#: 不是 `ApiHandler` 子类、本就不参与权限矩阵的路由（运维探针 / 404 兜底 / WebSocket）
#: `/api/v1/ws` 的认证发生在首帧 `auth`（架构 §8.11.2），不走 Bearer 头，也没有
#: `required_perms`：它的权限判定在订阅时按 topic 逐个做（§8.14.4）。
EXEMPT_HANDLERS = {
    "HealthHandler",
    "ReadyHandler",
    "ApiNotFoundHandler",
    "WSHandler",
}

HTTP_METHODS = ("get", "post", "put", "patch", "delete", "head")

#: 不继承 `ApiHandler`（因此没有 `required_perms`）、但**有**权限校验的 WebSocket 处理器。
#: 名字 → (鉴权口径说明, 类体内必须出现的鉴权落点)。落点是「委派给服务层」时，
#: `DELEGATED_AUTH` 继续核对服务层函数里真的有断言——两级都查，避免只钉住一句注释。
WS_HANDLERS_WITH_AUTH: dict[str, tuple[str, str]] = {
    "NodeTerminalWSHandler": (
        "首帧 `auth` 里解析 token 后交给 `terminal.attach`，由它做 node.operate ∩ assert_super"
        "（契约 §9.13.2、dfc/services/node/terminal.py:844-845）",
        "terminal.attach(",
    ),
}

#: 「判权委派给服务层」的落点 → (服务层函数, 该函数源码里必须出现的断言)
DELEGATED_AUTH: dict[str, tuple[Any, tuple[str, ...]]] = {
    "terminal.attach(": (terminal_service.attach, ("assert_can(", "assert_super(")),
}

def _declaration_problem(module_id: Any, action: Any) -> str | None:
    """一条 `(module_id, action)` 声明是否合法；合法返回 `None`，否则返回原因。"""
    if not isinstance(module_id, str) or module_id not in perm.MODULE_INDEX:
        return f"未知模块 {module_id!r}"
    if perm.is_platform(module_id):
        if action:
            locked = perm.PLATFORM_LOCKED_ACTIONS.get(module_id, frozenset())
            if action not in locked:
                return f"平台模块 {module_id} 没有锁定动作 {action!r}"
            return None
        if module_id not in perm.PLATFORM_POLICY:
            return f"平台模块 {module_id} 缺少固定政策"
        return None
    if module_id not in perm.ACTIONS_BY_MODULE:
        return f"业务模块 {module_id} 缺少动作词表"
    if action not in perm.ACTIONS_BY_MODULE[module_id]:
        return f"模块 {module_id} 没有动作 {action!r}"
    return None


def _supported_methods(handler_cls: type) -> list[str]:
    """只统计处理器**自己实现**的方法（RequestHandler 的默认实现抛 405，不算支持）。"""
    return [method.upper() for method in HTTP_METHODS if implements(handler_cls, method)]


def _api_handlers():
    seen: dict[str, type] = {}
    for _pattern, handler_cls, *_rest in ROUTES:
        seen.setdefault(handler_cls.__name__, handler_cls)
    return seen


def _ws_handlers() -> dict[str, type]:
    """路由里出现的 WebSocket 处理器（`ApiHandler` 之外的另一套认证形态）。"""
    return {
        name: handler_cls
        for name, handler_cls in _api_handlers().items()
        if issubclass(handler_cls, tornado.websocket.WebSocketHandler)
    }


def test_every_api_handler_declares_required_perms() -> None:
    missing: list[str] = []
    for name, handler_cls in _api_handlers().items():
        if name in EXEMPT_HANDLERS:
            assert not issubclass(handler_cls, ApiHandler), f"{name} 不应继承 ApiHandler"
            continue
        if issubclass(handler_cls, tornado.websocket.WebSocketHandler):
            # WS 处理器不继承 `ApiHandler`，也就没有 `required_perms` 可声明；但**不许**
            # 无声跳过：必须进白名单，并在 test_websocket_handlers_prove_authorization
            # 里证明判权落在某处。
            assert name in WS_HANDLERS_WITH_AUTH, (
                f"{name} 是 WebSocket 处理器：要么进 EXEMPT_HANDLERS（说明认证发生在哪里），"
                "要么进 WS_HANDLERS_WITH_AUTH 并给出类体内的鉴权落点"
            )
            continue
        assert issubclass(handler_cls, ApiHandler), f"{name} 必须继承 ApiHandler"
        if handler_cls.anonymous or handler_cls.perm_free:
            continue
        declared = set(handler_cls.required_perms) | set(handler_cls.auth_only_methods)
        for method in _supported_methods(handler_cls):
            if method not in declared:
                missing.append(f"{name}.{method}")
    assert missing == [], f"以下方法缺少权限声明（缺声明=拒绝访问）：{missing}"


def test_websocket_handlers_prove_authorization() -> None:
    """WS 白名单的三条约束：登记的名字还在路由里、类体里能查到判权落点、服务层真的有断言。"""
    handlers = _ws_handlers()
    problems: list[str] = []
    for name, (reason, marker) in WS_HANDLERS_WITH_AUTH.items():
        if name not in handlers:
            problems.append(f"白名单里的 {name} 已不在路由里（登记过期）：{reason}")
            continue
        if name in EXEMPT_HANDLERS:
            problems.append(f"{name} 同时出现在 EXEMPT_HANDLERS 与 WS_HANDLERS_WITH_AUTH")
            continue
        source = inspect.getsource(handlers[name])
        if marker not in source:
            problems.append(f"{name} 里找不到鉴权落点 {marker!r}：{reason}")
            continue
        delegated = DELEGATED_AUTH.get(marker)
        if delegated is not None:
            func, expected = delegated
            body = inspect.getsource(func)
            for needle in expected:
                if needle not in body:
                    problems.append(
                        f"{name} 委派的 {func.__qualname__} 里找不到权限断言 {needle!r}"
                    )
    uncovered = sorted(set(handlers) - set(WS_HANDLERS_WITH_AUTH) - EXEMPT_HANDLERS)
    if uncovered:
        problems.append(f"这些 WebSocket 处理器没有登记鉴权口径：{uncovered}")
    assert problems == [], "WebSocket 处理器的鉴权口径不成立：\n" + "\n".join(problems)


def test_auth_only_methods_are_exclusive_and_implemented() -> None:
    """`auth_only_methods` 的两种误用都要在测试期拦住。"""
    problems: list[str] = []
    for name, handler_cls in _api_handlers().items():
        if not issubclass(handler_cls, ApiHandler):
            continue
        both = set(handler_cls.required_perms) & set(handler_cls.auth_only_methods)
        if both:
            problems.append(f"{name} 同时用两种口径声明了 {sorted(both)}")
        supported = set(_supported_methods(handler_cls))
        for method in sorted(set(handler_cls.auth_only_methods) - supported):
            problems.append(f"{name}.{method} 在 auth_only_methods 里但没有实现")
    assert problems == [], "auth_only_methods 用法不当：\n" + "\n".join(problems)


def test_declared_perms_reference_real_matrix_rows() -> None:
    """每条声明都必须是 `(module_id, action)`，且指向真实模块与真实动作。"""
    bad: list[str] = []
    for name, handler_cls in _api_handlers().items():
        if not issubclass(handler_cls, ApiHandler):
            continue
        for method, spec in handler_cls.required_perms.items():
            assert method.isupper(), f"{name} 的方法名必须是大写：{method}"
            assert isinstance(spec, tuple) and len(spec) == 2, (
                f"{name}.{method} 必须是 (module_id, action) 二元组，实际 {spec!r}"
            )
            problem = _declaration_problem(*spec)
            if problem is not None:
                bad.append(f"{name}.{method} → {spec!r}：{problem}")
    assert bad == [], "权限声明不合法：\n" + "\n".join(bad)


def test_module_catalog_and_action_vocabulary_are_consistent() -> None:
    """16 模块目录与空间动作词表必须自洽；计数一律由目录派生。

    契约 §9.9.1：8 个业务模块各有动作词表，8 个平台模块只有模块布尔 + 固定政策；
    角色矩阵按 16 模块存布尔（`docs/design/数织云DFC架构设计.md` §9.6），
    不存在「每角色 N 个动作」的旧口径。
    """
    # 目录与索引同源，ID 全局唯一且类型划分完整
    assert perm.MODULE_IDS == tuple(item.module_id for item in perm.MODULES)
    assert len(perm.MODULE_IDS) == len(set(perm.MODULE_IDS)), "module_id 必须唯一"
    assert set(perm.BUSINESS_MODULES) | set(perm.PLATFORM_MODULES) == set(perm.MODULE_IDS)
    assert not set(perm.BUSINESS_MODULES) & set(perm.PLATFORM_MODULES)
    assert set(perm.MODULE_INDEX) == set(perm.MODULE_IDS)

    for item in perm.MODULES:
        assert item.module_type in {"business", "platform"}, item.module_id
        assert item.label, item.module_id
        assert item.description, item.module_id
        assert perm.module_label(item.module_id) == item.label
        assert perm.is_business(item.module_id) is (item.module_type == "business")
        assert perm.is_platform(item.module_id) is (item.module_type == "platform")

    # 动作词表只覆盖业务模块，且每个业务模块至少一个动作
    assert set(perm.SPACE_ACTIONS) == set(perm.BUSINESS_MODULES)
    assert set(perm.ACTIONS_BY_MODULE) == set(perm.SPACE_ACTIONS)
    for module_id, actions in perm.SPACE_ACTIONS.items():
        assert isinstance(actions, tuple), module_id
        assert actions, module_id
        assert len(actions) == len(set(actions)), f"{module_id} 的动作不能重复"
        assert perm.ACTIONS_BY_MODULE[module_id] == frozenset(actions)
        for action in actions:
            assert action and action == action.strip(), (module_id, action)
    # 动作互不隐含：词表里不出现通配或等价别名
    flat = {action for actions in perm.SPACE_ACTIONS.values() for action in actions}
    assert not {action for action in flat if action in {"all", "*", "manage"}}, flat

    # 平台模块：固定政策覆盖全部平台模块，没有动作词表
    assert set(perm.PLATFORM_POLICY) == set(perm.PLATFORM_MODULES)
    for module_id, policy in perm.PLATFORM_POLICY.items():
        assert policy in {"read", "super"}, (module_id, policy)
        assert module_id not in perm.SPACE_ACTIONS


def test_roles_route_serves_get_and_post() -> None:
    """回归：Tornado 不做方法级回退，`/roles` 必须由一个类同时支持 GET 与 POST。"""
    from dfc.web.handlers import ext

    matches = [entry for entry in ROUTES if entry[0].endswith("/roles")]
    assert len(matches) == 1, f"/roles 只能有一条规则，实际 {len(matches)} 条"
    handler_cls = matches[0][1]
    assert handler_cls is ext.RoleCreateHandler
    methods = _supported_methods(handler_cls)
    assert "GET" in methods and "POST" in methods
    assert set(handler_cls.required_perms) == {"GET", "POST"}


def test_no_duplicate_route_patterns() -> None:
    patterns = [entry[0] for entry in ROUTES]
    assert len(patterns) == len(set(patterns)), "存在重复的路由模式"


def test_api_routes_are_versioned_except_probes() -> None:
    """契约：`/api/v1` 只在 routes 定义；`/healthz`、`/readyz` 不带前缀。"""
    for pattern, handler_cls, *_rest in ROUTES:
        if handler_cls.__name__ in {"HealthHandler", "ReadyHandler"}:
            assert not pattern.startswith("/api/v1"), f"{pattern} 不应带版本前缀"
        else:
            assert pattern.startswith("/api/v1"), f"{pattern} 缺少 /api/v1 前缀"


def test_anonymous_handlers_are_only_login() -> None:
    anonymous = [name for name, cls in _api_handlers().items() if issubclass(cls, ApiHandler) and cls.anonymous]
    assert anonymous == ["LoginHandler"]
