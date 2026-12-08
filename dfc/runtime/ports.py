"""运行时用到的外部能力端口。

`dfc.runtime` 是执行层，模块级**不得** import `dfc.services`（台账第 75 条：执行层
反向依赖服务层，服务层一改动执行器就跟着炸，且执行器无法在没有服务层的环境下单独
装配与测试）。执行期真正需要的每项能力在这里声明成 `Protocol`，实现由
`dfc.services.runtime_ports` 提供、由 `dfc.runtime.assembly` 装进 `RuntimePorts`，
再**显式**传给需要的函数或对象。

为什么声明在 runtime 侧而不是 services 侧：端口是执行层的需求（我需要什么），不是
服务层的供给（我提供什么）。声明跟着需求走，服务层实现端口时被端口约束；反过来
会让执行层为了看一眼签名去 import 服务层，依赖又长回去。

本模块只依赖标准库——它一旦 import 服务层，反向依赖只是换个文件存在。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, Sequence

# 端口里的 DTO 用 `Any`：那些类型（`EvalContext`、`StageEdge`、回执 dict……）属于
# 服务层/契约层，若在本模块 import 就又把 runtime 拽回 services。端口约束的是「有没
# 有这个能力、参数长什么样」，不是值的完整类型。

__all__ = [
    "AuditPort",
    "EvalContextPort",
    "FlowPort",
    "HeartbeatPort",
    "IdentityPort",
    "PermissionPort",
    "ReceiptPort",
    "ReleasePort",
    "RuntimePorts",
    "SourcePort",
    "TempDirPort",
    "VocabularyPort",
    "WorkspacePort",
]


class AuditPort(Protocol):
    """审计。`RESULT_ERROR`/`SUMMARY_MAX` 经端口转发，避免在 runtime 里复制字面量。"""

    RESULT_ERROR: str
    SUMMARY_MAX: int

    async def record(
        self,
        db: Any,
        *,
        account: str,
        name: str,
        role: str,
        action: str,
        target: str | None = None,
        result: str = "ok",
        ip: str | None = None,
        user_id: str | None = None,
        conn: Any = None,
        trace_id: str | None = None,
        workspace_id: str | None = None,
        target_kind: str | None = None,
        target_id: str | None = None,
        before_revision: int | None = None,
        after_revision: int | None = None,
        masked_summary: str | None = None,
        change_summary: dict[str, Any] | None = None,
        raw_input: bytes | None = None,
    ) -> None: ...


class HeartbeatPort(Protocol):
    """心跳策略。

    `policy_error` 是服务侧 `HeartbeatPolicyError` 的类型对象：dispatch 要按它做
    `except` 分档（策略写坏＝派工配置错，不是运行时故障），异常类原样透传才能保住
    既有语义，若在端口里另立一个异常类，服务抛的错误就漏出 `except`。
    """

    policy_error: type[BaseException]

    def normalize_policy(self, policy: Any) -> dict[str, int] | None: ...

    async def snapshot_from_settings(self, conn: Any) -> Any: ...


class IdentityPort(Protocol):
    """节点隔离判定。"""

    def isolation_block_sql(self, node_expr: str, *, alias: str = "gi") -> str: ...

    async def isolation_block_reason(self, handle: Any, node_id: str) -> str | None: ...


class EvalContextPort(Protocol):
    """表达式求值上下文。`error` 同 `HeartbeatPort.policy_error`：异常类透传。"""

    error: type[BaseException]

    def dispatch_context(self, execution: Any, *, execution_id: str) -> Any: ...

    def for_step(self, context: Any, *, step_id: str) -> Any: ...


class FlowPort(Protocol):
    """流程语义常量（节点种类、边角色）。"""

    KIND_LOAD: str
    ROLE_STREAM: str


class ReleasePort(Protocol):
    """发布边与阶段分组（阶段调度的静态分析）。"""

    ROLE_STREAM: str

    def snapshot_edges(self, snapshot: Any) -> list[Any]: ...

    def components(self, step_ids: Sequence[str], edges: Sequence[Any]) -> list[list[str]]: ...

    def order_within(self, step_ids: Sequence[str], edges: Sequence[Any]) -> list[str]: ...


class PermissionPort(Protocol):
    """权限。`gate_ensure_fresh` 合并了服务侧 `gate().ensure_fresh(db)` 两步。"""

    async def current_revision(self, conn_or_db: Any) -> Any: ...

    def can(self, user: Any, group: str, action: str, intent: str) -> bool: ...

    async def gate_ensure_fresh(self, db: Any) -> None: ...


class WorkspacePort(Protocol):
    """工作空间可见性。"""

    async def member_workspace_ids(self, db: Any, user: Any) -> Any: ...

    def filter_visible(self, workspace_ids: Any, candidate: str) -> Any: ...


class ReceiptPort(Protocol):
    """资源刷新回执。"""

    FINISHED_STATES: Any

    async def get_receipt(self, db: Any, resource_id: str, refresh_id: str) -> dict[str, Any] | None: ...

    async def active_receipt(self, db: Any, resource_id: str) -> dict[str, Any] | None: ...

    async def frozen_snapshot(self, db: Any, refresh_id: str) -> Any: ...

    async def open_receipt(
        self,
        conn: Any,
        *,
        resource_id: str,
        source_revision: int,
        trigger: str,
        source_snapshot: Any,
        request_sha256: str,
        refresh_id: str,
        requested_by: str,
        scheduled_at_utc: datetime | None,
        permission_revision: Any,
        when: datetime | None,
    ) -> Any: ...

    async def mark_running(
        self,
        conn: Any,
        refresh_id: str,
        *,
        owner_instance: str | None = None,
        when: datetime | None = None,
    ) -> Any: ...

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
    ) -> Any: ...

    async def mark_failed(
        self,
        conn: Any,
        refresh_id: str,
        *,
        code: str,
        message: str,
        when: datetime | None,
    ) -> Any: ...

    async def record_skipped(
        self,
        conn: Any,
        *,
        resource_id: str,
        source_revision: int,
        source_snapshot: Any,
        request_sha256: str,
        refresh_id: str,
        requested_by: str,
        scheduled_at_utc: datetime | None,
        code: str,
        message: str,
        when: datetime | None,
    ) -> Any: ...


class SourcePort(Protocol):
    """资源来源与刷新计划的只读视图。"""

    def schedule_enabled(self, row: dict[str, Any]) -> Any: ...

    def timezone_of(self, schedule: Any) -> Any: ...

    def policy_of(self, schedule: Any, field: str) -> Any: ...

    def source_view(self, row: dict[str, Any]) -> dict[str, Any]: ...

    def schedule_view(self, row: dict[str, Any]) -> dict[str, Any]: ...


class TempDirPort(Protocol):
    """临时目录（刷新要落文件快照到本地盘）。"""

    def make_writable_temp_dir(self, prefix: str, *, purpose: str) -> Any: ...


class VocabularyPort(Protocol):
    """数据源分类等跨层词汇常量。"""

    SOURCE_CLASS_SQL: str


class ResourceUpdatePort(Protocol):
    """执行期资源输入的物化登记与收尾（D-160 / D-229）。"""

    async def register_lease_input(
        self,
        handle: Any,
        *,
        execution_id: str,
        step_id: str,
        node_id: str,
        owner_instance_id: str | None = None,
        lease_id: str = "",
        epoch: int = 0,
        attempt: int = 0,
    ) -> Any: ...

    async def finish_open_updates(
        self, handle: Any, execution_id: str, *, reason: str, trace_id: str | None = None
    ) -> Any: ...


class LineagePort(Protocol):
    """执行收尾时的血缘回填（§6.3.7）。"""

    async def backfill_for_execution(self, db: Any, execution_id: str) -> dict[str, Any]: ...


class CryptoPort(Protocol):
    """凭据解密（§3.4.1：只在父进程解，子进程拿不到密文与密钥环）。"""

    credential_error: type[BaseException]

    def unpack_credentials(self, keyring: Any, datasource_id: str, blob: Any) -> Any: ...


class FileInputPort(Protocol):
    """文件型来源的内容路径解析。"""

    def content_path(self, input_id: str) -> Any: ...


class SettingPort(Protocol):
    """运行期设置项读取。"""

    async def get_int(self, db: Any, key: str) -> int: ...


class SchedulePort(Protocol):
    """cron 解析与下次触发时刻推算（纯函数，无 IO）。"""

    def parse_cron(self, raw: str) -> Any: ...

    def next_run(self, spec: Any, after: Any, *, tz: Any = None) -> Any: ...


class LookupPort(Protocol):
    """维表解析器构建（资源层交付物）。`builder is None` 表示资源层未交付。"""

    builder: Any
    unavailable_error: type[BaseException]


@dataclass(frozen=True, slots=True)
class RuntimePorts:
    """一个执行器/调度器跑起来所需的全部能力。

    字段**全部必给**：不留默认实现，也不在模块级建单例——那等于把服务定位器换个
    名字塞回执行层，装配点会重新散落到每个 import 处。装配只在
    `dfc.runtime.assembly`（与 `dfc.cli.*` 入口）发生。
    """

    audit: AuditPort
    heartbeat: HeartbeatPort
    identity: IdentityPort
    eval_context: EvalContextPort
    flow: FlowPort
    release: ReleasePort
    permissions: PermissionPort
    workspace: WorkspacePort
    receipts: ReceiptPort
    sources: SourcePort
    vocabulary: VocabularyPort
    temp: TempDirPort
    resource_update: ResourceUpdatePort
    lineage: LineagePort
    crypto: CryptoPort
    file_input: FileInputPort
    settings: SettingPort
    schedule: SchedulePort
    lookup: LookupPort
