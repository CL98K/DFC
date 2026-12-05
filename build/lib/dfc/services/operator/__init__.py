"""算子库域（契约 §9.3.1）。

- `operator.py`：内置算子表 + 用户算子 CRUD / 版本 / 试算 / 发布 / 下线；
- `sandbox.py`：试算的隔离子进程执行器（**API 进程绝不 import 用户模块**）。
"""

from __future__ import annotations

__all__ = ["operator", "sandbox"]
