"""契约 §8 路由总表 ↔ 实际注册表 的一致性测试。

`docs/design/接口契约.md` §8 的表是**目标清单**：每一条「方法 + 路径」都必须真的挂在
`dfc.web.routes.ROUTES` 上，而且对应处理类必须
1. 真的实现了那个 HTTP 方法（否则 Tornado 回默认 405，契约里却写着 200/201）；
2. 在 `required_perms` 里声明了该方法（不声明 = 权限门一律 403）；
3. 声明的 intent 与契约「权限」列自洽：`read` → `read`，`full` → `maintenance`。

静态资源与 SPA 回退（§8.9 的 `/assets/(.*)`、`/(.*)`）由 `dfc.app.make_app` 追加，不在
`ROUTES` 里，因此本测试跳过它们。
"""

from __future__ import annotations

import re
from pathlib import Path

from tornado.routing import PathMatches

from dfc.web.handlers.base import implements
from dfc.web.routes import ROUTES

CONTRACT = Path(__file__).resolve().parents[2] / "docs" / "design" / "接口契约.md"
ROW = re.compile(r"^\|\s*(GET|POST|PUT|DELETE|PATCH)\s*\|\s*`([^`]+)`\s*\|(.*)$")
PLACEHOLDER = re.compile(r"\{[a-z_]+\}")
STATIC_PATTERNS = {r"/assets/(.*)", r"/(.*)"}
INTENT_OF_PERM = {"read": "read", "full": "maintenance"}
#: §8 里被**文档自身**标为废弃/兼容保留窗口的「处理类」单元格内容。
#: 这些行不参与注册校验：契约原话是「实现及当前是否注册未核验」，要求它们必须挂上
#: 就是要求实现一个文档已声明要退役的入口。
#: 2026-12-04：`GET /executions/{id}/chunks/{chunk}` 已按契约 :3/:2073（不提供弃用
#: 窗口）彻底删除，当前没有此类行；保留该集合是为了覆盖文档再次出现此类声明的情况。
DEPRECATED_HANDLER_CELLS = ("历史兼容入口", "已废弃", "兼容入口", "弃用")

#: 契约 §8 列出、但**实现已被用户明确要求移除**的端点。契约文档由设计方维护，
#: 本项目不改 `docs/design/`，因此在这里显式登记进度侧已知偏差（验收报告同步记录），
#: 既不让「契约要求 = 必须注册」退化成永远为真的空检查，也不假装契约与实现一致。
#: 2026-11-23：用户要求删除全局搜索，前后端实现与用例已整体移除。
USER_REMOVED_ROUTES = {
    ("GET", "/search"),
    # 2026-12-01：取消全局固定算子分类，改由资产业务分类（`category_id`）表达归属，
    # `PUT /operators/{op}/category` 与 `GET /operators/categories` 一并删除。
    ("PUT", "/operators/{op}/category"),
}


def _is_deprecated(cells: list[str]) -> bool:
    handler_cell = cells[0] if cells else ""
    return any(marker in handler_cell for marker in DEPRECATED_HANDLER_CELLS)


def contract_pairs() -> list[tuple[str, str, str]]:
    """从 §8 抽出 [(method, pattern, 权限列)]，占位符统一换成 `([^/]+)`。"""
    lines = CONTRACT.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("## 8. 路由总表"))
    end = next(i for i, line in enumerate(lines) if line.startswith("## 9."))
    pairs: list[tuple[str, str, str]] = []
    for line in lines[start:end]:
        match = ROW.match(line.strip())
        if not match:
            continue
        method, path, rest = match.group(1), match.group(2).strip(), match.group(3)
        if path in STATIC_PATTERNS:
            continue
        cells = [cell.strip() for cell in rest.split("|")]
        if _is_deprecated(cells):
            continue
        if (method, path) in USER_REMOVED_ROUTES:
            continue
        perm = cells[-2] if len(cells) >= 2 else ""
        pairs.append((method, PLACEHOLDER.sub("([^/]+)", path), perm))
    return pairs


def registered_handler(concrete: str):
    """按注册顺序找第一个能全匹配该路径的处理类（与 Tornado 的行为一致）。"""
    for pattern, handler in ROUTES:
        if PathMatches(pattern).regex.fullmatch(concrete):
            return pattern, handler
    return None, None


def test_contract_table_is_parsed():
    pairs = contract_pairs()
    assert len(pairs) > 80, f"§8 解析出来的方法路径对太少（{len(pairs)}），表格格式可能变了"


def test_every_contract_route_is_registered_with_permission():
    problems: list[str] = []
    for method, pattern, perm in contract_pairs():
        concrete = "/api/v1" + pattern.replace("([^/]+)", "X")
        registered, handler = registered_handler(concrete)
        label = f"{method} {pattern}"
        if handler is None:
            problems.append(f"{label}：未注册")
            continue
        if not implements(handler, method.lower()):
            problems.append(f"{label}：{handler.__name__} 未实现 {method}")
            continue
        if getattr(handler, "anonymous", False) or getattr(handler, "perm_free", False):
            continue
        declared = getattr(handler, "required_perms", {})
        if method not in declared:
            # §9.9.1 的两层授权端点用 `auth_only_methods` 显式声明「只要求登录，
            # 授权由服务层按空间成员身份 + 逐资产动作权限判定」，这里同样算已声明；
            # 但它没有单一 (组, 动作)，故不做 intent 比对。
            if method in getattr(handler, "auth_only_methods", frozenset()):
                continue
            problems.append(f"{label}：{handler.__name__} 未声明 {method} 的权限")
            continue
        expected = INTENT_OF_PERM.get(perm)
        if expected is not None and declared[method][2] != expected:
            problems.append(
                f"{label}：intent 不符（契约 {perm} → 期望 {expected}，实际 {declared[method][2]}）"
            )
    assert not problems, "契约 §8 与实际注册表不一致：\n" + "\n".join(problems)


def test_every_registered_handler_declares_permission_for_implemented_methods():
    """反向检查：ROUTES 里的处理类，凡真实现了的写方法都必须在 required_perms 里声明。

    只查 API 处理类（`ApiHandler` 子类），且跳过契约里公开或豁免的端点。
    """
    from dfc.web.handlers.base import ApiHandler

    problems: list[str] = []
    for pattern, handler in ROUTES:
        if not (isinstance(handler, type) and issubclass(handler, ApiHandler)):
            continue
        if getattr(handler, "anonymous", False) or getattr(handler, "perm_free", False):
            continue
        # 两种显式声明都算数：`required_perms`（单一动作）与 `auth_only_methods`
        # （多维授权，由服务层判定）。两者在运行时都一律先过登录态。
        declared = set(getattr(handler, "required_perms", {})) | set(
            getattr(handler, "auth_only_methods", frozenset())
        )
        for method in ("GET", "POST", "PUT", "DELETE", "PATCH"):
            if implements(handler, method.lower()) and method not in declared:
                problems.append(f"{pattern} {method} → {handler.__name__} 未声明权限")
    assert not problems, "存在未声明权限的已实现方法：\n" + "\n".join(problems)
