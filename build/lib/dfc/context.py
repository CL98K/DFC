"""进程级运行上下文（api 进程唯一一份）。

所有跨请求共享的资源（连接池、权限缓存、密钥环）都挂在 `AppContext` 上，
经 `tornado.web.Application.settings["dfc"]` 注入 handler，避免模块级全局可变状态。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from dfc import config


@dataclass
class AppContext:
    """api 进程的运行上下文。"""

    db: Any
    keyring: Any = None
    trusted_proxies: tuple[str, ...] = field(default_factory=tuple)

    @property
    def settings(self) -> dict[str, Any]:
        """`Application(settings=...)` 需要的字典。"""
        return {"dfc": self}

    def client_ip(self, handler) -> str:
        """真实客户端 IP：只有受信代理才读 `X-Forwarded-For` 最左段。"""
        remote = (handler.request.remote_ip or "").strip()
        if remote and remote in self.trusted_proxies:
            forwarded = (handler.request.headers.get("X-Forwarded-For") or "").strip()
            if forwarded:
                return forwarded.split(",")[0].strip()
        return remote


def build_context(db, keyring=None) -> AppContext:
    return AppContext(db=db, keyring=keyring, trusted_proxies=tuple(config.TRUSTED_PROXIES))
