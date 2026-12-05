"""健康检查：`/healthz` 与 `/readyz`（契约 §7.4、可观测性 §2.2、部署与运维 §2.1）。

运维原始 JSON（不是业务信封）：`/healthz` 只报进程存活；`/readyz` 额外按**本角色
实际依赖**做短超时检查，200/503，且不泄 DSN、路径或 secret。

设计口径（`docs/design/部署与运维.md:74`）：「healthz 仅活性；readyz 短超时核必要
PG 结构/查询及角色实际依赖，200/503 有界且不泄 DSN/路径。」因此这里检查：

- ``database``：连接池可用（`ping`）；
- ``schema``：`dfc_schema_version` 的最大版本与本地迁移的**最大版本号**一致（结构到位，
  落后或超前都 503 —— 启动门禁同一判据，避免带着旧结构对外服务）。注意这不是「迁移
  文件个数」：版本号允许不连续（重编/删除迁移），只有「最大对最大」才是同一把尺子，
  见 D-221；
- ``keyring``：会话/令牌密钥环已装载（API 角色的实际依赖，缺它任何受权请求都会失败）；
- ``settings`` / ``lease`` / ``backup``：只读启动门禁（`dfc.cli.startup_gates`）的三项
  汇总，见 `docs/design/部署与运维.md:340-356`。它们读不到时一律 ``unknown``——不当
  成功、不填 0；``ok``/``failed``/``unknown`` 三态随每项 ``reason_code`` 与
  ``checked_at`` 给出。

`dependencies` 的值是 ``{state, reason_code, checked_at}`` 对象，三态闭集
``ok``/``failed``/``unknown``。是否让 503 由 ``REQUIRED_BY_ROLE`` 决定：非本角色的
必需项不参与判定（例如 API 不看 backup），但结果照样如实回显——不隐藏、不放行。

每项检查独立短超时（``PROBE_TIMEOUT_SECONDS``），单项失败只影响该项，不让探针本身
拖住或抛错。角色取自 `dfc.cli.startup_gates.resolve_role`（上下文 → `DFC_ROLE` →
``api``），`/healthz` 与 `/readyz` 同源。
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import tornado.web

from dfc import config
from dfc.cli import startup_gates
from dfc.store import schema as db_schema
from dfc.web.handlers.base import apply_security_headers

log = logging.getLogger(__name__)

#: 单项依赖检查的超时（秒）：探针必须「有界」，不能被慢查询拖死。
READY_TIMEOUT_SECONDS = 2.0


def expected_schema_checksum() -> str:
    """代码侧目标 schema manifest 的摘要（唯一判据）。"""
    return db_schema.manifest_checksum()


def check_schema_checksum(current: str | None, expected: str) -> None:
    """库内登记的 manifest 摘要必须**恰好等于**代码侧摘要。

    缺少登记、结构落后与结构超前都算不可用，一律报错——不做 ``>=`` 之类的放宽，
    也不吞异常，否则探针会在结构真的不对时给出 200。
    """
    if str(current or "") != expected:
        raise startup_gates.SchemaMismatch("数据库 schema 摘要与代码 manifest 不一致")


def _role_of(ctx) -> str:
    """本进程角色：上下文显式值 → `DFC_ROLE` → `api`（见 `startup_gates.resolve_role`）。

    做成模块级函数而不是只留 `_Base` 方法：单元测试里的假 handler 只复制 `get`
    与三个检查方法，不继承 `_Base`，但它们都有 `ctx`。
    """
    return startup_gates.resolve_role(getattr(ctx, "role", None))


class _Base(tornado.web.RequestHandler):
    def initialize(self, **kwargs) -> None:
        self.ctx = self.settings.get("dfc")

    def set_default_headers(self) -> None:
        self.set_header("Content-Type", "application/json; charset=UTF-8")
        self.set_header("Cache-Control", "no-store")
        # 探针与 API 的响应头保持一致（CSP 对 JSON 无害）；HSTS 仍只在 TLS 启用时下发，
        # 见 `dfc/web/handlers/base.py` 的 `security_headers()`。判据与状态码不在此处。
        apply_security_headers(self)

    def write_payload(self, status: int, payload: dict) -> None:
        import json

        self.set_status(status)
        self.finish(json.dumps(payload, ensure_ascii=False))

    def _role(self) -> str:
        """本进程的实际角色（`api` / `scheduler` / `worker` / `monitor` / `report`）。"""
        return _role_of(self.ctx)

    def options(self, *args, **kwargs) -> None:
        self.set_status(204)
        self.finish()


class HealthHandler(_Base):
    """/healthz：进程存活即 200（只报 liveness，键集不扩）。"""

    async def get(self) -> None:
        self.write_payload(
            200, {"ok": True, "role": self._role(), "instance": self._instance()}
        )


class ReadyHandler(_Base):
    """/readyz：依赖全部可用 200，任一不可用 503。"""

    async def _database(self) -> None:
        await asyncio.wait_for(self.ctx.db.ping(), READY_TIMEOUT_SECONDS)

    async def _schema(self) -> None:
        expected = expected_schema_checksum()
        current = await asyncio.wait_for(
            self.ctx.db.fetch_value(db_schema.manifest_query()),
            READY_TIMEOUT_SECONDS,
        )
        check_schema_checksum(current, expected)

    async def _keyring(self) -> None:
        keyring = getattr(self.ctx, "keyring", None)
        if keyring is None:
            raise startup_gates.KeyringMissing("keyring 未装载")

    async def get(self) -> None:
        role = _role_of(self.ctx)
        checks = {
            "database": self._database,
            "schema": self._schema,
            "keyring": self._keyring,
        }
        dependencies = await startup_gates.evaluate(
            self.ctx, role=role, overrides=checks
        )
        ok, blocked = startup_gates.admit(dependencies, role)
        for name in blocked:
            log.error(
                "就绪检查未通过：%s（state=%s reason=%s）",
                name,
                dependencies[name].get("state"),
                dependencies[name].get("reason_code"),
            )
        self.write_payload(
            200 if ok else 503,
            {"ok": ok, "role": role, "instance": self._instance(), "dependencies": dependencies},
        )


class _InstanceMixin:  # pragma: no cover - 仅用于文档可读性
    def _instance(self) -> str:  # type: ignore[override]
        return ""


for _cls in (HealthHandler, ReadyHandler):
    _cls._instance = lambda self: getattr(self.settings.get("dfc"), "instance_id", "api-0")  # type: ignore[attr-defined]
