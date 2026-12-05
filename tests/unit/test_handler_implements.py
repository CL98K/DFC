"""D-202：`implements()` 的大小写行为 + 「已实现但未声明权限」的判定分支。

背景（差异文档 D-202）：`dfc/web/handlers/base.py` 的 `_check_permission()` 传进来的是
`self.request.method`（大写 `"GET"`），而 Tornado 的处理器方法名是小写 `get`。
修好前 `implements()` 直接 `getattr(handler_cls, "GET")`，恒为 `None` ⇒ **恒 False**，
于是「处理器实现了这个方法、但忘了在 `required_perms` 里声明」的请求被当成
「这个方法根本没实现」回 `405 common.method_not_allowed`，把权限缺口掩盖成 405。

本文件锁死三件事：
1. `implements()` 对大小写两种写法给出**同一答案**（内部折成小写）；
2. 未实现的方法仍然返回 False（405 那条分支不能失效）；
3. `_check_permission()` 对「已实现但未声明」给出 403 `auth.forbidden` + 错误日志，
   对「真的没实现」给出 405 —— 两条分支不许再互换。
"""

from __future__ import annotations

import logging
from types import SimpleNamespace
from typing import Any

import pytest
import tornado.web

from dfc.common.errors import ApiError
from dfc.web.handlers.base import ApiHandler, implements
from dfc.web.routes import ROUTES

HTTP_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD")


class _GetOnly(ApiHandler):
    """只实现 GET、且故意不声明权限（`required_perms` 继承空字典）。"""

    def get(self, *args: Any, **kwargs: Any) -> None:  # pragma: no cover - 不会被调用
        self.finish()


class _Nothing(ApiHandler):
    """什么都没实现（全部落到 `RequestHandler` 的 405 默认实现）。"""


def _bare(handler_cls: type, method: str) -> Any:
    """造一个不带 Tornado 生命周期的实例：只需要 `request.method` 与本类方法表。"""
    inst = object.__new__(handler_cls)
    inst.request = SimpleNamespace(method=method, path="/api/v1/unit-test-implements")
    return inst


# ----------------------------------------------------------------------
# 1. implements() 的大小写语义
# ----------------------------------------------------------------------


@pytest.mark.parametrize("method", ["get", "GET", "Get", "  get  "])
def test_implements_accepts_either_case(method: str) -> None:
    assert implements(_GetOnly, method) is True


@pytest.mark.parametrize("method", ["put", "PUT", "delete", "DELETE", "head", "HEAD"])
def test_implements_is_false_for_methods_the_handler_does_not_define(method: str) -> None:
    assert implements(_GetOnly, method) is False


@pytest.mark.parametrize("method", ["get", "GET", "post", "POST"])
def test_implements_is_false_for_a_handler_that_defines_nothing(method: str) -> None:
    """`RequestHandler` 的默认实现抛 405，不能算「支持这个方法」。"""
    assert implements(_Nothing, method) is False


def test_implements_rejects_blank_method() -> None:
    assert implements(_GetOnly, "") is False
    assert implements(_GetOnly, "   ") is False


def test_implements_distinguishes_real_implementations() -> None:
    """正向证据：至少有一个方法被认出来（修前这里是 0，恒 False）。"""
    assert implements(_GetOnly, "get") is True
    assert implements(tornado.web.RequestHandler, "get") is False


def test_implements_case_parity_across_every_registered_route() -> None:
    """全站回归：每条路由的每个方法，大小写两种写法必须给出同一答案。

    修前大写口径恒 0 命中、小写口径命中上百条，这种「同一函数两种答案」正是
    405 掩盖权限缺口的来源。
    """
    mismatches: list[str] = []
    upper_hits = 0
    for pattern, handler_cls, *_rest in ROUTES:
        if not isinstance(handler_cls, type):
            continue
        for method in HTTP_METHODS:
            upper = implements(handler_cls, method)
            lower = implements(handler_cls, method.lower())
            if upper:
                upper_hits += 1
            if upper != lower:
                mismatches.append(f"{pattern} {method} → {handler_cls.__name__}")
    assert mismatches == [], "implements() 对同一方法给出两种答案：\n" + "\n".join(mismatches)
    assert upper_hits > 0, "大写口径一次都没命中：implements() 又变回恒 False 了"


# ----------------------------------------------------------------------
# 2. _check_permission() 的两条分支
# ----------------------------------------------------------------------


def test_implemented_but_undeclared_is_forbidden_not_405(caplog: pytest.LogCaptureFixture) -> None:
    """已实现但漏声明 → 403 `auth.forbidden`（并且要留一条错误日志）。

    这条是 D-202 的核心：修前这里是 405，看起来像「接口不支持这个方法」。
    """
    handler = _bare(_GetOnly, "GET")
    assert _GetOnly.required_perms == {}
    with caplog.at_level(logging.ERROR, logger="dfc.web.handlers.base"):
        with pytest.raises(ApiError) as excinfo:
            _run(_GetOnly._check_permission(handler))
    assert excinfo.value.err == "auth.forbidden"
    assert any("缺少权限声明" in record.getMessage() for record in caplog.records)


def test_undeclared_and_unimplemented_is_405() -> None:
    """真的没实现这个方法 → 405（Tornado 语义：接口不支持此方法）。"""
    handler = _bare(_GetOnly, "PUT")
    with pytest.raises(tornado.web.HTTPError) as excinfo:
        _run(_GetOnly._check_permission(handler))
    assert excinfo.value.status_code == 405


def test_auth_only_methods_skip_the_matrix() -> None:
    """`auth_only_methods` 里的方法只要求登录，不进动作权限判定。"""

    class _ServiceLayerAuthorized(ApiHandler):
        auth_only_methods = frozenset({"GET"})

        def get(self, *args: Any, **kwargs: Any) -> None:  # pragma: no cover
            self.finish()

    handler = _bare(_ServiceLayerAuthorized, "GET")
    _run(_ServiceLayerAuthorized._check_permission(handler))  # 不抛异常即通过


def _run(coro: Any) -> Any:
    """跑一个协程（这些分支不碰数据库，不需要事件循环策略设置）。"""
    import asyncio

    return asyncio.run(coro)
