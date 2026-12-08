"""`dfc.runtime.ports` 的服务层实现（适配器）。

执行层通过 `RuntimePorts` 声明「我需要哪些能力」，这里把每个端口接到真正干活的
服务模块上。适配器只做两件事：转发调用、转发常量与**异常类**——后者不能省：执行层
用 `except ports.heartbeat.policy_error` 分档，异常类必须是服务真正抛出的那一个，
另立一个同名类是假隔离（`except` 抓不到，错误语义静默改变）。

为什么不把 `dfc.services.*` 的函数直接塞进端口字段：端口是接口对象，装配时能换
实现（测试、单进程演示、未来搬到别的进程）；直接塞函数等于让调用点继续依赖具体
模块的对象身份。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Sequence

from dfc.runtime import ports as runtime_ports
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm as perm_service
from dfc.services import setting as setting_service
from dfc.services.crypto import CredentialError, unpack_credentials
from dfc.services.exec import eval_context as eval_context_service
from dfc.services.exec import resource_update as resource_update_service
from dfc.services.flow import flow as flow_service
from dfc.services.lineage import writer as lineage_writer
from dfc.services.meta import drivers as drivers_service
from dfc.services.meta import file_input as file_input_service
from dfc.services.node import heartbeat as heartbeat_service
from dfc.services.node import identity as identity_service
from dfc.services.release import release as release_service
from dfc.services.schedule import schedule as schedule_service
from dfc.services.resource import receipts as receipts_service
from dfc.services.resource import sources as sources_service
from dfc.services.resource import tabular as tabular_service
from dfc.services.workspace import scope as scope_service

try:  # 资源层维表解析器（B3）尚未交付时保持「明确失败」语义
    from dfc.services.resource import lookup as lookup_service
except ImportError:  # pragma: no cover - 交付后不再走到
    lookup_service = None  # type: ignore[assignment]


class _ResolverAbsent(Exception):
    """资源层解析器缺失时占位，保证端口上的异常类永远可用。"""


__all__ = ["service_ports"]

class _Audit:
    RESULT_ERROR = audit_service.RESULT_ERROR
    SUMMARY_MAX = audit_service.SUMMARY_MAX

    async def record(self, db: Any, **kwargs: Any) -> None:
        await audit_service.record(db, **kwargs)


class _Heartbeat:
    policy_error = heartbeat_service.HeartbeatPolicyError

    def normalize_policy(self, policy: Any) -> dict[str, int] | None:
        return heartbeat_service.normalize_policy(policy)

    async def snapshot_from_settings(self, conn: Any) -> Any:
        return await heartbeat_service.snapshot_from_settings(conn)


class _Identity:
    def isolation_block_sql(self, node_expr: str, *, alias: str = "gi") -> str:
        return identity_service.isolation_block_sql(node_expr, alias=alias)

    async def isolation_block_reason(self, handle: Any, node_id: str) -> str | None:
        return await identity_service.isolation_block_reason(handle, node_id)


class _EvalContext:
    error = eval_context_service.EvalContextError

    def dispatch_context(self, execution: Any, *, execution_id: str) -> Any:
        return eval_context_service.dispatch_context(execution, execution_id=execution_id)

    def for_step(self, context: Any, *, step_id: str) -> Any:
        return eval_context_service.for_step(context, step_id=step_id)


class _Flow:
    KIND_LOAD = flow_service.KIND_LOAD
    ROLE_STREAM = flow_service.ROLE_STREAM


class _Release:
    ROLE_STREAM = release_service.ROLE_STREAM

    def snapshot_edges(self, snapshot: Any) -> list[Any]:
        return release_service._snapshot_edges(snapshot)

    def components(self, step_ids: Sequence[str], edges: Sequence[Any]) -> list[list[str]]:
        return release_service._components(step_ids, edges)

    def order_within(self, step_ids: Sequence[str], edges: Sequence[Any]) -> list[str]:
        return release_service._order_within(step_ids, edges)


class _Permissions:
    async def current_revision(self, conn_or_db: Any) -> Any:
        return await perm_service.current_revision(conn_or_db)

    def can(self, user: Any, group: str, action: str, intent: str) -> bool:
        return perm_service.can(user, group, action, intent)

    async def gate_ensure_fresh(self, db: Any) -> None:
        await perm_service.gate().ensure_fresh(db)


class _Workspace:
    async def member_workspace_ids(self, db: Any, user: Any) -> Any:
        return await scope_service.member_workspace_ids(db, user)

    def filter_visible(self, workspace_ids: Any, candidate: str) -> Any:
        return scope_service.filter_visible(workspace_ids, candidate)


class _Receipts:
    FINISHED_STATES = receipts_service.FINISHED_STATES

    async def get_receipt(
        self, db: Any, resource_id: str, refresh_id: str
    ) -> dict[str, Any] | None:
        return await receipts_service.get_receipt(db, resource_id, refresh_id)

    async def active_receipt(self, db: Any, resource_id: str) -> dict[str, Any] | None:
        return await receipts_service.active_receipt(db, resource_id)

    async def frozen_snapshot(self, db: Any, refresh_id: str) -> Any:
        return await receipts_service.frozen_snapshot(db, refresh_id)

    async def open_receipt(self, conn: Any, **kwargs: Any) -> Any:
        return await receipts_service.open_receipt(conn, **kwargs)

    async def mark_running(
        self,
        conn: Any,
        refresh_id: str,
        *,
        owner_instance: str | None = None,
        when: datetime | None = None,
    ) -> Any:
        return await receipts_service.mark_running(
            conn, refresh_id, owner_instance=owner_instance, when=when
        )

    async def finish_receipt(
        self,
        conn: Any,
        refresh_id: str,
        *,
        state: str,
        version_id: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        when: datetime | None = None,
    ) -> Any:
        return await receipts_service.finish_receipt(
            conn,
            refresh_id,
            state=state,
            version_id=version_id,
            error_code=error_code,
            error_message=error_message,
            when=when,
        )

    async def mark_failed(
        self,
        conn: Any,
        refresh_id: str,
        *,
        code: str,
        message: str,
        when: datetime | None = None,
    ) -> Any:
        return await receipts_service.mark_failed(
            conn, refresh_id, code=code, message=message, when=when
        )

    async def record_skipped(self, conn: Any, **kwargs: Any) -> Any:
        return await receipts_service.record_skipped(conn, **kwargs)


class _Sources:
    def schedule_enabled(self, row: dict[str, Any]) -> Any:
        return sources_service.schedule_enabled(row)

    def timezone_of(self, schedule: Any) -> Any:
        return sources_service.timezone_of(schedule)

    def policy_of(self, schedule: Any, field: str) -> Any:
        return sources_service.policy_of(schedule, field)

    def source_view(self, row: dict[str, Any]) -> dict[str, Any]:
        return sources_service.source_view(row)

    def schedule_view(self, row: dict[str, Any]) -> dict[str, Any]:
        return sources_service.schedule_view(row)


class _Temp:
    def make_writable_temp_dir(self, prefix: str, *, purpose: str) -> Any:
        return tabular_service.make_writable_temp_dir(prefix, purpose=purpose)


class _Vocabulary:
    SOURCE_CLASS_SQL = drivers_service.SOURCE_CLASS_SQL


class _ResourceUpdate:
    async def register_lease_input(self, handle: Any, **kwargs: Any) -> Any:
        return await resource_update_service.register_lease_input(handle, **kwargs)

    async def finish_open_updates(
        self, handle: Any, execution_id: str, *, reason: str, trace_id: str | None = None
    ) -> Any:
        return await resource_update_service.finish_open_updates(
            handle, execution_id, reason=reason, trace_id=trace_id
        )


class _Lineage:
    async def backfill_for_execution(self, db: Any, execution_id: str) -> dict[str, Any]:
        return await lineage_writer.backfill_for_execution(db, execution_id)


class _Crypto:
    credential_error = CredentialError

    def unpack_credentials(self, keyring: Any, datasource_id: str, blob: Any) -> Any:
        return unpack_credentials(keyring, datasource_id, blob)


class _FileInput:
    def content_path(self, input_id: str) -> Any:
        return file_input_service.content_path(input_id)


class _Settings:
    async def get_int(self, db: Any, key: str) -> int:
        return await setting_service.get_int(db, key)


class _Schedule:
    def parse_cron(self, raw: str) -> Any:
        return schedule_service.parse_cron(raw)

    def next_run(self, spec: Any, after: Any, *, tz: Any = None) -> Any:
        return schedule_service.next_run(spec, after, tz=tz)


class _Lookup:
    builder = getattr(lookup_service, "build_resolver", None)
    unavailable_error = getattr(lookup_service, "LookupUnavailable", _ResolverAbsent)


def service_ports() -> runtime_ports.RuntimePorts:
    """服务层实现的一套端口。由 `dfc.runtime.assembly` / `dfc.cli.*` 装配后传下去。"""
    return runtime_ports.RuntimePorts(
        audit=_Audit(),
        heartbeat=_Heartbeat(),
        identity=_Identity(),
        eval_context=_EvalContext(),
        flow=_Flow(),
        release=_Release(),
        permissions=_Permissions(),
        workspace=_Workspace(),
        receipts=_Receipts(),
        sources=_Sources(),
        vocabulary=_Vocabulary(),
        temp=_Temp(),
        resource_update=_ResourceUpdate(),
        lineage=_Lineage(),
        crypto=_Crypto(),
        file_input=_FileInput(),
        settings=_Settings(),
        schedule=_Schedule(),
        lookup=_Lookup(),
    )
