"""路由总表防回归：下线的旧路径不得再被任何处理器匹配（受控命令 + 旧节点日志）。

受控节点命令的 HTTP 面已按设计下线——`docs/design/接口契约.md`（2016 行版）全文没有
`commands` / `command_id` / 「节点命令」字样，路由总表（`:554-558`、`:682-707`）与 §9.13.1
只剩 operations / terminal-sessions / uploads / identities / bus / processes / logs /
quota / bootstrap / credentials；历史 one-shot 命令台账 `dfc_node_command` 表保留
（`docs/design/数织云DFC架构设计.md:3957`「本设计不删除它」），差异见 D-251。

本文件只锁「路径不再匹配」这一件事，分两层取证：

1. **路由表**：`/api/v1/nodes/([^/]+)/commands` 与 `/api/v1/nodes/([^/]+)/commands/([^/]+)`
   不出现在 `dfc.web.routes.ROUTES`（即 `dfc.app` 实际挂载的表）里，且没有任何已注册模式
   能匹配到这两类路径。
2. **真实 HTTP**：这两类路径打过去不再进业务处理器——
   - `/api/v1` 前缀下由 `dfc/web/handlers/base.py:352 ApiNotFoundHandler` 兜底，返回 404
     JSON 信封（`err == "common.route_not_found"`、`data is None`）；
   - 非 `/api/v1` 前缀的同类路径由 `dfc/app.py` 末端的 `(r"/(.*)", FrontendHandler)` 接住，
     返回 200 `text/html`（前端产物缺失时是「前端还没构建」提示），**不是** 404。

这两条一起才能说明「端点真的没了」：只看路由表会被兜底模式掩盖，只看状态码又会把
SPA 兜底误读成「路由还在」。

同形的第二组是旧节点日志下载 `GET /api/v1/nodes/{id}/logs`：`docs/design/接口契约.md:1338`
与 `:2007` 要求它不注册、不提供整节点文本下载或转发（`docs/design/可观测性.md:55`），
节点日志只走 `/nodes/{id}/runtime-logs`（`test_node_api.py` 的
`test_legacy_node_logs_route_removed` 验内容面，本文件验路由面）。
"""

from __future__ import annotations

import re

import support

from dfc.web import routes as routes_module

#: 下线前的两条模式（原 `dfc/web/handlers/ext/node_command.py:136-139` 逐字）
REMOVED_PATTERNS = (
    r"/api/v1/nodes/([^/]+)/commands",
    r"/api/v1/nodes/([^/]+)/commands/([^/]+)",
)

#: 用真实路径验证「没有模式能匹配」的样例（列表与详情两层）
REMOVED_PATHS = (
    "/api/v1/nodes/node-x/commands",
    "/api/v1/nodes/node-x/commands/cmd-1",
)

#: `/api/v1/*` 未注册路径的框架错误码（`dfc/web/handlers/base.py:_FRAMEWORK_ERRS`）
FRAMEWORK_NOT_FOUND = "common.route_not_found"

#: 旧节点日志下载的模式与样例路径（原 `dfc/web/handlers/ext/node_ops.py:149` 逐字）
LEGACY_LOG_PATTERNS = (r"/api/v1/nodes/([^/]+)/logs",)
LEGACY_LOG_PATHS = ("/api/v1/nodes/node-x/logs",)

#: 两条万能兜底（`dfc/web/routes.py` 尾部）：它们匹配一切路径，不构成「有业务路由接这条路径」
CATCH_ALL = ("/api/v1/.*", "/.*")


def _registered_patterns() -> list[str]:
    """当前实际挂载的路由模式（`dfc.app.make_app` 就是拿这张表起 HTTPServer）。"""
    return [pattern for pattern, _handler, *_rest in routes_module.ROUTES]


def _run(api_db: str, scenario) -> None:
    """在真实 HTTP 服务上跑一个 scenario（`/api/v1` 兜底与 SPA 兜底都只有真实请求能验）。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def test_removed_command_patterns_are_absent_from_route_table() -> None:
    """两条旧模式不在路由总表里。"""
    patterns = _registered_patterns()

    for removed in REMOVED_PATTERNS:
        assert removed not in patterns, f"{removed} 仍在路由表里：受控命令端点没有下线"

    # 顺带确认整张表里没有任何 patterns 提到受控命令（防止换个写法又挂回来）。
    suspicious = [p for p in patterns if re.search(r"/commands(?:/|$)", p)]
    assert suspicious == [], f"路由表里还有受控命令路径：{suspicious}"


def test_no_registered_pattern_matches_removed_command_paths() -> None:
    """真实路径逐条比对：除框架兜底外没有任何已注册模式能匹配，故必然落到兜底处理器。

    tornado 的 `PathMatches` 是 `re.compile(pattern + "$")` 后 `match()`（整串锚定），
    这里照抄同一语义；两条万能兜底 `/api/v1/.*`（`ApiNotFoundHandler`）与 `/.*`
    （`FrontendHandler`）本来就匹配一切，不算「还有人接这个路径」。
    """
    compiled = [
        (pattern, re.compile(pattern + "$"))
        for pattern in _registered_patterns()
        if pattern not in CATCH_ALL
    ]

    for path in REMOVED_PATHS:
        matches = [pattern for pattern, regex in compiled if regex.match(path)]
        assert matches == [], f"{path} 仍被这些模式匹配：{matches}"


def test_removed_command_path_under_api_prefix_is_framework_404(api_db: str) -> None:
    """`/api/v1` 前缀下的旧路径 → 404 JSON 信封（不是 200 html、不是 405）。"""

    async def scenario(api: support.Api) -> None:
        for path in REMOVED_PATHS:
            # REMOVED_PATHS 已带 `/api/v1` 前缀，故 path_prefix 置空（否则会拼成
            # `/api/v1/api/v1/...`，那样 404 是拼错的假证据）。
            resp = await api.post(path, body={}, path_prefix="")
            assert resp.status == 404, (path, resp.status, resp.raw)
            assert resp.err == FRAMEWORK_NOT_FOUND, (path, resp.raw)
            assert resp.data is None, (path, resp.raw)
            assert resp.headers.get("Content-Type", "").startswith("application/json"), (
                path,
                resp.headers.get("Content-Type"),
            )

    _run(api_db, scenario)


def test_removed_command_path_outside_api_prefix_hits_spa_fallback(api_db: str) -> None:
    """非 `/api/v1` 前缀的同类路径 → 200 text/html（SPA 兜底），证明确实没有业务路由接它。"""

    async def scenario(api: support.Api) -> None:
        for path in ("/nodes/node-x/commands", "/nodes/node-x/commands/cmd-1"):
            resp = await api.get(path, path_prefix="")
            assert resp.status == 200, (path, resp.status, resp.raw)
            assert resp.headers.get("Content-Type", "").startswith("text/html"), (
                path,
                resp.headers.get("Content-Type"),
            )

    _run(api_db, scenario)


def test_legacy_node_logs_pattern_absent_from_route_table() -> None:
    """旧 `/nodes/{id}/logs` 不在路由总表里，且没有别的写法把「节点日志」挂回来。"""
    patterns = _registered_patterns()

    for removed in LEGACY_LOG_PATTERNS:
        assert removed not in patterns, f"{removed} 仍在路由表里：旧节点日志下载没有下线"

    # 节点侧的日志路径只允许 runtime-logs（§9.17）；`/logs` 结尾的节点模式一律视为回潮。
    suspicious = [p for p in patterns if "/nodes/" in p and p.endswith("/logs")]
    assert suspicious == [], f"路由表里还有节点 /logs 路径：{suspicious}"


def test_no_registered_pattern_matches_legacy_node_logs_path() -> None:
    """真实路径逐条比对：除两条万能兜底外没有模式能匹配旧 logs 路径。"""
    compiled = [
        (pattern, re.compile(pattern + "$"))
        for pattern in _registered_patterns()
        if pattern not in CATCH_ALL
    ]

    for path in LEGACY_LOG_PATHS:
        matches = [pattern for pattern, regex in compiled if regex.match(path)]
        assert matches == [], f"{path} 仍被这些模式匹配：{matches}"


def test_legacy_node_logs_path_under_api_prefix_is_framework_404(api_db: str) -> None:
    """`GET /api/v1/nodes/{id}/logs` → 404 JSON 信封，不再是 text/plain 附件下载。"""

    async def scenario(api: support.Api) -> None:
        for path in LEGACY_LOG_PATHS:
            resp = await api.get(path, path_prefix="")
            assert resp.status == 404, (path, resp.status, resp.raw)
            assert resp.err == FRAMEWORK_NOT_FOUND, (path, resp.raw)
            assert resp.data is None, (path, resp.raw)
            assert resp.headers.get("Content-Type", "").startswith("application/json"), (
                path,
                resp.headers.get("Content-Type"),
            )
            assert resp.headers.get("Content-Disposition") is None, (
                path,
                resp.headers.get("Content-Disposition"),
            )

    _run(api_db, scenario)


def test_legacy_node_logs_path_outside_api_prefix_hits_spa_fallback(api_db: str) -> None:
    """非 `/api/v1` 前缀的旧 logs 路径 → 200 text/html（SPA 兜底），确实没有业务路由接它。"""

    async def scenario(api: support.Api) -> None:
        for path in ("/nodes/node-x/logs",):
            resp = await api.get(path, path_prefix="")
            assert resp.status == 200, (path, resp.status, resp.raw)
            assert resp.headers.get("Content-Type", "").startswith("text/html"), (
                path,
                resp.headers.get("Content-Type"),
            )

    _run(api_db, scenario)
