"""旧 API 地址没有被注册回来（差异台账 §3.7 第 39 条 (a)）。

只读路由表：不连 PG、不起 HTTP 服务、不读 `web/dist`。旧地址清单在
`dfc/web/legacy_addresses.py`，本文件负责三件事：

1. 清单里每条旧地址在 `dfc.web.routes.ROUTES` 里都接不住——整条不存在（→ 请求落
   `ApiNotFoundHandler`，404 JSON 信封），或规范路径还在但旧方法未实现（→ 405），
   或被更宽的不透明 ID 段路由吃掉（→ 拿到别的资源的 404/400，见清单的
   `SHADOWED_BY_OPAQUE_ROUTE`）；
2. 兜底规则本身没有变味：`/api/v1/.*` 必须是最后一条且是 `ApiNotFoundHandler`
   （前缀内旧地址才会是 404；前缀外掉进 SPA 兜底，那是 `dfc.app:163` 的既定行为）；
3. 回潮回归：路由表里不得再出现「节点 `/logs` 结尾」的模式，也不得出现清单里的模板。

为什么用 `re.compile(pattern + "$")` 逐条比对而不是发真实请求：本卡要求离线可做、
不依赖数据库与前端产物；路由正则就是唯一真相，HTTP 层只是它的结果
（`tests/integration/test_route_catalog.py` 已在真实 socket 上钉过同一批路径的 404 信封）。
"""

from __future__ import annotations

import re

import pytest

from dfc.web import legacy_addresses as legacy
from dfc.web.handlers.base import ApiNotFoundHandler, implements
from dfc.web.routes import ROUTES

#: 非业务兜底：`/api/v1/.*`（JSON 404）、静态资源、SPA 回退。它们「匹配一切」，
#: 比对旧地址时必须排除，否则任何旧路径都「被接住了」。
CATCH_ALL_PATTERNS = frozenset({r"/api/v1/.*", r"/assets/(.*)", r"/(.*)"})

#: 本文件比对的业务路由数（写进 `docs/impl/subagents/api-scan.md`，避免口径漂移）。
BUSINESS_ROUTES = tuple((pattern, handler) for pattern, handler in ROUTES if pattern not in CATCH_ALL_PATTERNS)


def _compiled() -> list[tuple[str, type, re.Pattern[str]]]:
    return [(pattern, handler, re.compile(pattern + "$")) for pattern, handler in BUSINESS_ROUTES]


def test_catch_all_is_last_and_is_the_api_not_found_handler() -> None:
    """`/api/v1/.*` 必须是最后一条路由，且回 404 JSON 信封。"""

    assert BUSINESS_ROUTES, "路由表为空，下面的断言全都会变成空转"
    pattern, handler = ROUTES[-1]
    assert pattern == r"/api/v1/.*"
    assert handler is ApiNotFoundHandler
    assert len(CATCH_ALL_PATTERNS) == 3


def test_legacy_list_is_well_formed() -> None:
    """清单自身不自相矛盾：前缀、字段、去重、依据齐全。"""

    seen: set[tuple[str, str]] = set()

    assert legacy.LEGACY_ADDRESSES, "旧地址清单为空，等于没有扫"

    for address in legacy.LEGACY_ADDRESSES:
        assert address.method in {"GET", "POST", "PUT", "DELETE", "PATCH"}, address
        assert address.path.startswith(legacy.API_PREFIX + "/"), (
            f"{address.path} 不在 {legacy.API_PREFIX} 之内：前缀外的同形路径会被 SPA 兜底成"
            " 200 text/html，写 404 断言是假证据"
        )
        assert address.template.startswith(legacy.API_PREFIX), address.template
        assert address.kind in {
            legacy.ROUTE_ABSENT,
            legacy.METHOD_ABSENT,
            legacy.SHADOWED_BY_OPAQUE_ROUTE,
        }, address
        # 依据必须能落到仓库里的一行：带行号、文件或日期，不允许「凭印象」。
        assert len(address.reason) >= 20 and re.search(r":\d+|\.py|\.js|\.md|20\d\d-", address.reason), address
        key = (address.method, address.path)
        assert key not in seen, f"清单里重复了 {key}"
        seen.add(key)


@pytest.mark.parametrize(
    "address",
    legacy.LEGACY_ADDRESSES,
    ids=[f"{item.method}-{item.path}" for item in legacy.LEGACY_ADDRESSES],
)
def test_legacy_address_is_gone_from_route_table(address: legacy.LegacyAddress) -> None:
    """逐条：旧调用要么没有路由接它，要么接住它的处理器没有实现该旧方法。"""

    matched = [(pattern, handler) for pattern, handler, regex in _compiled() if regex.match(address.path)]

    if address.kind == legacy.ROUTE_ABSENT:
        assert matched == [], (
            f"{address.method} {address.path} 仍被这些模式接住：{[pattern for pattern, _ in matched]}"
            f"（依据：{address.reason}）"
        )
        return

    if address.kind == legacy.SHADOWED_BY_OPAQUE_ROUTE:
        # 没有专用路由，但会被更宽的不透明 ID 段路由吃掉：断言「接住它的模式里
        # 没有一条认这个字面尾段」，也就是旧地址拿到的永远是别的资源的响应
        # （例如 `/operators/([^/]+)` 把 `categories` 当成算子标识 → 该算子不存在）。
        assert matched, (
            f"{address.method} {address.path} 连不透明 ID 路由都没命中，清单 kind 写错了"
            f"（依据：{address.reason}）"
        )
        tail = address.path.rsplit("/", 1)[-1]
        assert tail.isalpha(), f"用例假设旧地址尾段是字面量：{address.path}"
        for pattern, _handler in matched:
            assert tail not in pattern, (
                f"{pattern} 认了旧地址的字面尾段 {tail!r}，说明有专用路由回来了"
                f"（依据：{address.reason}）"
            )
        return

    assert matched, (
        f"{address.method} {address.path} 本应命中规范路径、只让旧方法 405，结果一条都没命中；"
        f"清单 kind 写错了（依据：{address.reason}）"
    )
    for pattern, handler in matched:
        assert not implements(handler, address.method), (
            f"{pattern} 的 {handler.__name__} 实现了旧方法 {address.method}，"
            f"旧调用会被当成合法请求（依据：{address.reason}）"
        )


def test_legacy_templates_are_not_registered() -> None:
    """规范化模板（带 `([^/]+)` 占位符的写法）本身不得出现在路由表里。

    `METHOD_ABSENT` 例外：那条地址的规范路径本来就在（只是旧方法没实现），
    模板出现在路由表里是正确状态，由逐条用例负责 405 断言。
    """

    patterns = {pattern for pattern, _ in ROUTES}
    for address in legacy.LEGACY_ADDRESSES:
        if address.kind == legacy.METHOD_ABSENT:
            continue
        assert address.template not in patterns, f"{address.template} 回到了路由表：{address.reason}"


def test_no_node_logs_pattern_is_back() -> None:
    """节点侧日志只允许 `runtime-logs`；任何 `/nodes/…/logs` 结尾模式都算回潮（§9.17）。"""

    suspicious = sorted(pattern for pattern, _ in ROUTES if "/nodes/" in pattern and pattern.endswith("/logs"))
    assert suspicious == [], f"路由表里又出现了节点 /logs 路径：{suspicious}"
