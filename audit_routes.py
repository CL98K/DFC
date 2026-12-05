"""契约 §8/§9 端点表 vs 实际注册路由 差异审计（一次性脚本）。"""
from __future__ import annotations

import importlib
import pkgutil
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from dfc.web.handlers import ext as ext_pkg  # noqa: E402
from dfc.web.routes import ROUTES as CORE_ROUTES  # noqa: E402

CONTRACT = ROOT / "docs/design/接口契约.md"
METHODS = ("GET", "POST", "PUT", "DELETE", "PATCH")


def handler_modules():
    yield importlib.import_module("dfc.web.handlers.node")
    for info in pkgutil.walk_packages(ext_pkg.__path__, ext_pkg.__name__ + "."):
        yield importlib.import_module(info.name)


ENTRIES = list(CORE_ROUTES)
for _mod in handler_modules():
    ENTRIES.extend(getattr(_mod, "ROUTES", []) or [])


def norm(pattern: str) -> str:
    p = pattern
    p = p.replace(r"^", "").replace(r"$", "")
    p = re.sub(r"\(\?P<[^>]+>", "(", p)
    p = re.sub(r"\(\?!\^\)", "", p)
    p = re.sub(r"\(\?:", "(", p)
    # 所有「匹配一段路径」的组都归一成 {p}
    while True:
        new = re.sub(r"\((?:\^)?\[[^\]]*\]\[[^\]]*\]\*\)", "{p}", p)
        new = re.sub(r"\(\[\^/\]\+\)", "{p}", new)
        new = re.sub(r"\(\[\^/\]\*\)", "{p}", new)
        new = re.sub(r"\(\w+\\d\+\)", "{p}", new)
        new = re.sub(r"\(\d\+\)", "{p}", new)
        new = re.sub(r"\(([^()]*\|[^()]*)\)", "{p}", new)
        new = re.sub(r"\(\[[^\]]*\]\+\)", "{p}", new)
        if new == p:
            break
        p = new
    p = re.sub(r"\\(.)", r"\1", p)
    p = re.sub(r"^/api/v1", "", p)
    return p


def implemented():
    table = {}
    for pattern, handler in ENTRIES:
        path = norm(pattern)
        for method in METHODS:
            fn = getattr(handler, method.lower(), None)
            if fn is None:
                continue
            owner = None
            for klass in handler.__mro__:
                if method.lower() in klass.__dict__:
                    owner = klass.__name__
                    break
            if owner in ("RequestHandler", "ApiHandler", "WebSocketHandler", "StaticFileHandler"):
                continue
            table.setdefault(method, set()).add(path)
    return table


def contract_endpoints():
    out = []
    for lineno, line in enumerate(CONTRACT.read_text(encoding="utf-8").splitlines(), 1):
        if "`/" not in line:
            continue
        for m in re.finditer(r"`(/(?:[^`]*?))`", line):
            raw = m.group(1)
            path = raw.split("?")[0].split(" ")[0].strip()
            if not path.startswith("/") or path.startswith("/api/v1/ws"):
                continue
            head = line[: m.start()]
            method = ""
            for cand in METHODS:
                idx = head.upper().rfind(cand)
                if idx >= 0:
                    method = cand
            if not method:
                continue
            out.append((method, path, lineno))
    return out


def to_pattern(path: str) -> str:
    p = re.sub(r"\{[^}]*\}", "{p}", path)
    return p


def main():
    impl = implemented()
    gaps = []
    for method, path, lineno in contract_endpoints():
        cand = to_pattern(path)
        if cand in impl.get(method, set()):
            continue
        gaps.append((method, path, lineno))
    print("=== 契约有、实现未注册 ===")
    seen = set()
    for method, path, lineno in gaps:
        key = (method, path)
        if key in seen:
            continue
        seen.add(key)
        print(f"{method:7} {path:62} 契约:{lineno}")
    print(f"\n未匹配 {len(seen)} 条 / 契约候选 {len(contract_endpoints())} 条")
    print("\n=== 已注册模式 ===")
    for pattern in sorted({e[0] for e in ENTRIES}):
        print(pattern)


if __name__ == "__main__":
    main()