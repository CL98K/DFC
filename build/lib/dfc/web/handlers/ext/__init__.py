"""`ext` 处理类命名空间（契约 §8 的处理类名是 `ext.XxxHandler`）。

契约把「一个资源里跨多个领域」的动作处理类都放在 `ext` 名下（表预览、模型发布、
流程下线、执行重跑、节点诊断、系统设置、血缘补录……）。为了不让这些互不相关的
端点挤在同一个上千行的文件里，这里把它做成**包**：每个领域一个子模块，`__init__`
自动汇总并重新导出，于是 `ext.TablePreviewHandler` 这类契约名照旧可用。

新增子模块只要放进本目录即可被发现——**不需要改这个文件**（团队并行时避免冲突）。
"""

from __future__ import annotations

import importlib
import pkgutil

_SUBMODULES = sorted(
    module.name
    for module in pkgutil.iter_modules(__path__)
    if not module.name.startswith("_")
)

def _collect_routes() -> list:
    """汇总各子模块的 `ROUTES`。

    顺序取子模块名的字典序（`alerts` → `node_ops` → …），对模式互不重叠的这批
    端点足够；万一将来出现同形模式，请在子模块里改用更具体的路径，而不是依赖
    导入顺序。
    """
    merged: list = []
    seen: set[str] = set()
    for name in _SUBMODULES:
        module = importlib.import_module(f"{__name__}.{name}")
        for pattern, handler in getattr(module, "ROUTES", ()):
            if pattern in seen:
                raise RuntimeError(f"ext 路由模式重复注册：{pattern}（{name}）")
            seen.add(pattern)
            merged.append((pattern, handler))
    return merged


for _name in _SUBMODULES:
    _module = importlib.import_module(f"{__name__}.{_name}")
    for _attr in getattr(_module, "__all__", None) or dir(_module):
        if _attr.startswith("_"):
            continue
        globals().setdefault(_attr, getattr(_module, _attr))

ROUTES = _collect_routes()

__all__ = sorted(name for name in globals() if not name.startswith("_") and name not in _SUBMODULES)