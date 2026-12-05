"""系统域服务（概览读模型、告警）。

两个模块都只读业务表、不缓存：概览给 WebSocket 每 500ms 拉一次，告警是「页面一
打开就要最新」的东西，缓存只会让运维看到过期的红字。

`search` 模块已按用户要求移除（2026-11-23），`GET /api/v1/search` 不再提供。
"""

from dfc.services.system import alerts, overview  # noqa: F401  (re-export)

__all__ = ["alerts", "overview"]
