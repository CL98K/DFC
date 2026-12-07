"""worker 父进程：租约 + 子进程监管 + step 元数据权威（§6.2、§6.2.2、§6.2.3、§6.3）。

父进程只做四件事，其余都交给子进程：
1. **租约**（`dfc_role_lease`）：epoch 单调递增；旧 epoch 的控制事件/上报一律拒收（§6.3）。
2. **拉起并监管子进程**：`multiprocessing.Process` + `Pipe`，帧走 §8.12 信封。
3. **心跳**：按 `dfc_setting.heartbeat_task`（默认 30s）续租并刷 `dfc_exec_step.lease_expire`；
   失租立刻终止子进程并把 step 记 `lost`（§6.2.3）。
4. **幂等收据**：子进程的每个事件写一行 `dfc_ipc_receipt`（PK 四元组），重复事件按
   payload_hash 判定为「重放」而幂等丢弃，同一 event_seq 不同内容则视为分叉直接报错。

两条硬规矩（§6.2.1、§6.4）：
- **final flush 成功后才提交成功终态**：子进程的终帧读完、子进程退出、计数器写进库之后，
  才允许把 step 置 `succeeded`；任何一步失败都不许提前报成功。
- **DB 不可用先背压**：DB 写失败时原地重试（此时不继续读管道，子进程写满管道自然停下），
  超过 `backend_seconds` 才终止子进程并记 `lost`（写清 `recovery_reason`）。

时间列写法（容易踩的坑，D-092/迁移 0066 后分两类）：
- **TIMESTAMPTZ 列**：`dfc_exec_step.started_at/finished_at`（0066 起）、`lease_until`、
  `lease_expire`、`finalized_at` —— 必须写**带时区瞬时**（`timeutil.now()` / `timeutil.utcnow()`）。
  会话时区固定 UTC，塞 `timeutil.fmt()` 的无后缀墙钟串会被当 UTC 再存，整体早 8 小时；
  字符串比较（如 `started_at = ''`）也会直接抛 `invalid input syntax`。
- **迁移 0081 之后**：`dfc_execution.started_at/stopped_at` 也已转 TIMESTAMPTZ，与
  `finalized_at` 一样写 aware 瞬时（`timeutil.now()` / `timeutil.utcnow()`）；至此
  执行/步骤两张表里没有任何需要 `timeutil.fmt()` 墙钟串的时刻列。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import multiprocessing as mp
import os
import re
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Callable

from psycopg.types.json import Jsonb  # jsonb 参数必须显式包 Jsonb，psycopg3 不会自己适配 dict

from dfc.common import errors as error_spec
from dfc.common import jsonx, timeutil
from dfc.runtime.step import plan as step_plan
from dfc.runtime.step import remote_store
from dfc.runtime.step import runner as step_runner
from dfc.runtime.step import store as step_store
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.transport import factory as bus_factory
from dfc.runtime.transport.protocol import BusManifest, TransportError, subject_for
from dfc.runtime.worker import child as child_mod
from dfc.runtime.worker.finalize import finalize_execution
from dfc.runtime.worker import ipc
from dfc.runtime.worker import lookup as worker_lookup
from dfc.runtime.worker.stop_evidence import STOP_DRAIN_SECONDS, StopDrain, StopEvidence
from dfc.runtime import ports as runtime_ports

log = logging.getLogger("dfc.runtime.worker")


def _stage_failure_reason(exc: BaseException) -> str:
    """准备/上报失败的短原因：只留错误码与文案（不含路径、行值、凭据）。"""
    code = str(getattr(exc, "err", "") or "").strip()
    message = str(getattr(exc, "message", "") or "").strip()
    if code and message:
        return f"{code}: {message}"[:200]
    if message:
        return message[:200]
    if code:
        return code[:200]
    return type(exc).__name__

#: D-229：步骤失败的审计动作名与摘要上限。摘要只许留「判定结论」——
#: `fail_kind` 与已注册的错误码；载荷、凭据、路径一律不进审计。
FAILED_AUDIT_ACTION = "执行步骤失败"
FAILED_AUDIT_SUMMARY_MAX = 120
#: 从失败原因里认错误码用的形状（只认 `resource.refresh_failed` 这种带点的码）
_AUDIT_CODE_RE = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
#: `fail_kind` 只可能是 network/overload/internal 这类短标识，其余字符一律削掉
_AUDIT_KIND_RE = re.compile(r"[^a-z0-9_.]+")


def audit_kind(value: str | None, *, limit: int = 32) -> str:
    """把 fail_kind 归一成一个短标识；归不出东西就返回空串。"""
    if not value:
        return ""
    return _AUDIT_KIND_RE.sub("", str(value).strip().lower())[:limit]


def audit_code(reason: str | None) -> str:
    """从失败原因里取出**已注册**的错误码（`dfc/common/errors.py` 的 `ERR_SPEC`）。

    只认注册表里有的码：否则 `db.local:5432` 这类主机名会被当成「错误码」写进审计，
    这既骗人又漏了基础设施信息。
    """
    if not reason:
        return ""
    for token in _AUDIT_CODE_RE.findall(str(reason)):
        if token in error_spec.ERR_SPEC:
            return token[:48]
    return ""


def failed_audit_summary(fail_kind: str | None, reason: str | None) -> str:
    """终态失败的脱敏摘要：只有结论，没有载荷（D-229）。"""
    kind = audit_kind(fail_kind) or "internal"
    code = audit_code(reason) or kind
    return f"status=failed；fail_kind={kind}；错误码={code}"[:FAILED_AUDIT_SUMMARY_MAX]


#: 租约角色：worker 按节点作用域持租（§6.2.5 放置后同节点内共享）
LEASE_ROLE = "worker"
#: 租约/心跳时长。§6.2.3：任务心跳 30s、自最后有效心跳满 90s 判 LOST
LEASE_TTL_SECONDS = 90.0
DEFAULT_HEARTBEAT_SECONDS = 30.0
#: DB 不可用时的背压总时长，超过就终止子进程并记 lost（§6.4）
DEFAULT_BACKEND_SECONDS = 30.0
#: 管道轮询间隔：既不太吃 CPU，也不会让心跳迟到
DEFAULT_POLL_SECONDS = 0.05

#: 需要转成停止帧的控制意图（架构 §6.4 / 可观测性：control_intent = run/pause/stop/abort）。
#: `pause` 不在这里：暂停要保留原计划与 checkpoint 且不发送 EOF，属恢复流程，不是停止。
STOP_INTENTS = ("stop", "abort")

#: 子进程可请父进程代执行的持久化 op（§3.6.3 PREPARE）。键名与 `dfc.runtime.step.store`
#: 的函数名一一对应；`load_limits` 是只读例外（块上限由父进程下发，见 §2.2）。
STORE_OPS = {
    "record_chunk": step_store.record_chunk,
    "record_log": step_store.record_log,
    "raise_alert": step_store.raise_alert,
    "record_source_chunk": step_store.record_source_chunk,
    "record_transform_chunk": step_store.record_transform_chunk,
    "record_transform_completion": step_store.record_transform_completion,
    "record_sink_effect": step_store.record_sink_effect,
    # A05：transform/load 只能消费上游冻结块，没有回源重读的退路（`数据源块切分设计.md:19`）。
    "read_frozen_inputs": step_store.read_frozen_inputs,
    "record_source_plan": step_store.record_source_plan,
    # D1（`文档与实现差异.md:2102`）：PREPARED → 实际 PubAck → PG 确认 → checkpoint。
    "confirm_source_chunk": step_store.confirm_source_chunk,
    # R13：确认返回 False 时区分「已经确认过（重试）」与「根本没 prepare 过」。
    "source_chunk_state": step_store.source_chunk_state,
    "source_publish_checkpoint": step_store.source_publish_checkpoint,
}
#: 只有这两个 op 的 payload 是真正的块字节，允许带 spool 描述；其余 op 带 payload 直接拒。
STORE_PAYLOAD_OPS = ("record_source_chunk", "record_transform_chunk")

#: step 状态机（§6.2.2）
STEP_PENDING = "pending"
STEP_LEASED = "leased"
STEP_RUNNING = "running"
STEP_SUCCEEDED = step_runner.STEP_SUCCEEDED
STEP_FAILED = step_runner.STEP_FAILED
STEP_CANCELLED = step_runner.STEP_CANCELLED
STEP_REJECTED = "rejected"
STEP_LOST = "lost"

TERMINAL_STEP_STATUSES = (
    STEP_SUCCEEDED,
    STEP_FAILED,
    STEP_CANCELLED,
    STEP_REJECTED,
    STEP_LOST,
)

#: 可重试的「库/连接不可用」异常；psycopg 未安装时退化成内置连接异常
try:  # pragma: no cover - 仅影响异常分类
    import psycopg as _psycopg
    import psycopg_pool as _psycopg_pool

    DB_UNAVAILABLE_ERRORS: tuple[type[BaseException], ...] = (
        _psycopg.OperationalError,
        _psycopg_pool.PoolTimeout,
        _psycopg_pool.PoolClosed,
        ConnectionError,
        TimeoutError,
    )
except Exception:  # noqa: BLE001 - 缺驱动不应让模块导入失败
    DB_UNAVAILABLE_ERRORS = (ConnectionError, TimeoutError)


class SupervisorError(RuntimeError):
    """父进程侧的不可恢复错误（step 不存在、子进程拉不起来等）。"""


class LeaseHeld(SupervisorError):
    """租约被另一个存活实例持有（scope 冲突）。"""


class LeaseLost(SupervisorError):
    """续租失败：本实例已被 fence，必须停手（§6.2.3）。"""


class StaleEpoch(SupervisorError):
    """旧 epoch 事件被拒收：控制面已把 step 交给别人（§6.3）。"""


class BackpressureTimeout(SupervisorError):
    """DB 持续不可用超过背压上限（§6.4：此时停止子进程并记 lost）。"""


class IpcDivergence(SupervisorError):
    """同一 (epoch, event_seq) 收到内容不同的两个事件：分叉，不可自愈。"""


class StoreCallRejected(SupervisorError):
    """子进程的持久化请求不可接受（未知 op / payload 越权 / 同 ID 不同摘要，§3.6.3）。"""


#: 节点准入查询：一次取回判定所需的三列，让「不存在 / 已删除 / 已退役」三种拒绝可区分。
#: 存活性口径与 `dfc/services/node/node.py::load_alive_node` 一致（`deleted_at IS NULL`
#: 且 `legacy_retired_at IS NULL`）；删除与退役都只保留历史，不再接受上报或派工
#: （`docs/design/接口契约.md:1341`、`docs/design/部署与运维.md:102`）。
_ADMISSION_NODE_SQL = (
    "SELECT status, deleted_at, legacy_retired_at FROM dfc_node WHERE id = %s"
)


def _admission_rejection_reason(row: Any) -> str | None:
    """`dfc_node` 行 → 拒绝原因；`None` 表示该节点可准入。

    只看「行在不在、删没删、退没退」：`status`/`scheduling_disabled` 是**任务级**
    调度准入（`dfc/runtime/worker/dispatch.py` 的 SQL 已在用），不在这里重复判，
    否则节点短暂心跳滞后就会让 worker 起不来（`docs/design/部署与运维.md:61`：
    依赖暂时不可用应保持进程存活并有界轮询，而不是退出）。
    """
    if row is None:
        return "missing"
    if row.get("deleted_at") is not None:
        return "deleted"
    if row.get("legacy_retired_at") is not None:
        return "retired"
    return None


#: 节点准入失败原因 → 给运维看的短说明（对外错误码统一 `worker.node_not_registered`）。
_NODE_ADMISSION_REASONS = {
    "missing": "dfc_node 无此行：节点未登记，或 --node-id 与本机注册 id 不一致",
    "deleted": "dfc_node.deleted_at 非空：节点已逻辑删除，不再准入/不再派工",
    "retired": "dfc_node.legacy_retired_at 非空：节点已逻辑退役，不再准入",
}


class NodeNotAdmitted(SupervisorError):
    """节点没有可准入的 `dfc_node` 行（未登记 / 已删除 / 已退役）：拒绝取 worker 租约。

    缺陷背景：只按 scope 字符串抢租约时，`--node-id node_does_not_exist` 也能拿到租约
    并对外报 `worker_ready`（`deploy/evidence/task38-node-isolation-admission.txt`）。

    `code` 同时是日志事件名，运维可按码检索；退出码沿用 `dfc.cli.common.launch` 对
    未知 `SupervisorError` 的既有约定（`EXIT_FAILURE`）。
    """

    code = "worker.node_not_registered"

    def __init__(self, node_id: str, reason: str) -> None:
        self.node_id = node_id
        self.reason = reason
        detail = _NODE_ADMISSION_REASONS.get(reason, reason)
        super().__init__(
            f"节点 {node_id} 不可准入（{reason}：{detail}），拒绝取 worker 租约"
        )


@dataclass
class StepOutcome:
    """一次 run_step 的结果；无论成功失败，父进程都要能凭它解释「库里为什么是这状态」。"""

    execution_id: str
    step_id: str
    epoch: int
    status: str
    blocks_in: int = 0
    blocks_out: int = 0
    rows: int = 0
    bytes_out: int = 0
    elapsed_ms: int = 0
    fail_kind: str | None = None
    fail_reason: str | None = None
    events: int = 0
    stale_events: int = 0
    child_pid: int | None = None
    child_exitcode: int | None = None
    #: 终态是否真的落库；False 表示 DB 在收尾阶段也不可用（需要上层告警）
    persisted: bool = True

    @property
    def ok(self) -> bool:
        return self.status == STEP_SUCCEEDED

    def to_json(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "step_id": self.step_id,
            "epoch": self.epoch,
            "status": self.status,
            "blocks_in": self.blocks_in,
            "blocks_out": self.blocks_out,
            "rows": self.rows,
            "bytes_out": self.bytes_out,
            "elapsed_ms": self.elapsed_ms,
            "fail_kind": self.fail_kind,
            "fail_reason": self.fail_reason,
            "events": self.events,
            "stale_events": self.stale_events,
            "child_pid": self.child_pid,
            "child_exitcode": self.child_exitcode,
            "persisted": self.persisted,
        }


#: 排空观察（A08）：一次读齐「边界内还有多少没终态」与「还有多少 PREPARED 块没发布」。
#: 只数行不取载荷；`count(p.partition_id)` 而非 `count(*)`，免得 LEFT JOIN 在无分区时把
#: NULL 行数成 1 个分区。
_STOP_DRAIN_SQL = """
SELECT count(p.partition_id) AS partitions,
       count(p.partition_id) FILTER (WHERE p.stop_control_revision IS NOT NULL) AS frozen,
       count(p.partition_id) FILTER (WHERE p.stop_control_revision = e.control_revision) AS at_revision,
       (SELECT count(*) FROM dfc_source_chunk c
          JOIN dfc_source_plan sp2 ON sp2.plan_id = c.plan_id
         WHERE sp2.execution_id = e.id AND c.state = 'PREPARED')
     + (SELECT count(*) FROM dfc_transform_chunk t
         WHERE t.execution_id = e.id AND t.state = 'PREPARED') AS prepared,
       (SELECT count(*) FROM dfc_exec_step s
         WHERE s.execution_id = e.id
           AND s.status IN ('pending', 'leased', 'running')) AS active
  FROM dfc_execution e
  LEFT JOIN dfc_source_plan sp ON sp.execution_id = e.id
  LEFT JOIN dfc_source_partition p ON p.plan_id = sp.plan_id
 WHERE e.id = %s
 GROUP BY e.id
"""


class WorkerSupervisor:
    """一个 worker 父进程实例。整个实例只持有一条执行面连接（不与接口面共用，附录 D.1）。"""

    def __init__(
        self,
        db: Any,
        dsn: str,
        *,
        node_id: str = "local",
        owner_instance_id: str | None = None,
        lease_ttl: float = LEASE_TTL_SECONDS,
        heartbeat_seconds: float | None = None,
        backend_seconds: float = DEFAULT_BACKEND_SECONDS,
        poll_seconds: float = DEFAULT_POLL_SECONDS,
        stage_payload: bool = False,
        child_target: Callable[..., None] | None = None,
        stop_drain_seconds: float | None = None,
        bus: Any = None,
        require_bus: bool = False,
        ports: runtime_ports.RuntimePorts,
    ) -> None:
        self.db = db
        #: 跨层能力（审计/心跳/身份/租约/维表…）。执行层只认端口，不认识服务模块。
        self.ports = ports
        self.dsn = dsn
        self.node_id = node_id
        # D1（`文档与实现差异.md:2102`）：派发与结果回传都经数据总线。父进程只做
        # 「provision + 记账」，Bus 对象不能 pickle 给 spawn 子进程，真正收发在子进程里
        # 各自 `build_bus()`；两边靠同一份环境配置与已 provision 的 stream/durable 对齐。
        self._bus = bus
        #: 生产入口置真：没有总线就拒绝派发，绝不退回「落库即已发布」的直连账本。
        self.require_bus = bool(require_bus)
        self.owner_instance_id = owner_instance_id or f"{node_id}:{os.getpid()}"
        self.lease_scope = node_id
        self.lease_epoch = 0
        self.lease_ttl = float(lease_ttl)
        self.heartbeat_seconds = float(heartbeat_seconds) if heartbeat_seconds else 0.0
        self.backend_seconds = float(backend_seconds)
        self.poll_seconds = float(poll_seconds)
        self.stage_payload = stage_payload
        self.child_target = child_target or child_mod.child_entry
        #: 停止后等待排空的上限（A08：有界排空；超时按强制停止先隔离旧写者）
        self.stop_drain_seconds = float(stop_drain_seconds) if stop_drain_seconds else STOP_DRAIN_SECONDS
        #: 正在跑的子进程管道（`cancel_step` 用它发停止意图）
        self._control_conn: Any = None
        #: 本 step 是否已把停止意图转成停止帧（只发一次，避免每个心跳刷一遍日志）
        self._stop_sent = False
        #: 本次停止的排空窗口与证据（A08）；没收到停止意图时为 None
        self._stop_drain: StopDrain | None = None
        #: R14：`_run_store_op` 的「本代 + 本 owner」核对结果的缓存截止时刻（`time.monotonic`）。
        #: 每个块都核一次会把一次 store 往返变成两次；用 `heartbeat_seconds` 做 TTL，与心跳
        #: 自身的围栏节奏对齐，最长窗口不超过一个心跳周期。
        self._fence_valid_until: float = 0.0
        #: 本 step 的维表解析器（`LookupRouter`）或构造失败的原因（`LookupUnavailable`）：
        #: 一个 step 可能查很多行，解析器必须复用；失败也缓存，避免每行重试一次
        #: 昂贵的失败路径（连库 + 打开产物）。
        self._lookup_routers: dict[str, Any] = {}

    # -- 准入 ---------------------------------------------------------------- #
    async def require_node_admission(self, node_id: str) -> dict[str, Any]:
        """租约准入闸门：本节点在 `dfc_node` 里必须存在且仍存活，否则拒绝接活。

        设计依据：`docs/design/部署与运维.md:102`（删除第一阶段即冻结新准入）、
        `:401`（无合格节点保持待调度，**不造 failure execution / 空 lease**）、
        `docs/design/接口契约.md:1341`（逻辑删除后不再接受上报、不再派工）。

        * 行缺失 / `deleted_at` 非空 / `legacy_retired_at` 非空 → `NodeNotAdmitted`
          （`worker.node_not_registered`）。判定发生在写 `dfc_role_lease` **之前**，
          所以不会留下任何 lease 行、也不会推进 epoch。
        * 读不到（DB 不可达、无权限、表缺失等）→ 记 `worker.node_admission_unverified`
          后**原样抛出**：交给 `dfc.cli.common.launch` 按既有约定落 `EXIT_DB` /
          `EXIT_FAILURE`。绝不吞异常放行——「不知道」不是「可准入」
          （`docs/design/部署与运维.md:391`：unknown 保留为保护事实）。
        """
        try:
            row = await self.db.fetch_one(_ADMISSION_NODE_SQL, (node_id,))
        except Exception as exc:  # noqa: BLE001 - 分类后再决定：一律不放行
            log.error(
                "节点准入无法核对：node=%s 读 dfc_node 失败（%s），拒绝取租约",
                node_id,
                type(exc).__name__,
                extra={
                    "event": "worker.node_admission_unverified",
                    "fields": {
                        "code": "worker.node_admission_unverified",
                        "node_id": node_id,
                        "error": type(exc).__name__,
                    },
                },
            )
            raise
        reason = _admission_rejection_reason(row)
        if reason is not None:
            log.error(
                "节点准入拒绝：node=%s reason=%s（%s），不取租约",
                node_id,
                reason,
                _NODE_ADMISSION_REASONS.get(reason, ""),
                extra={
                    "event": NodeNotAdmitted.code,
                    "fields": {
                        "code": NodeNotAdmitted.code,
                        "node_id": node_id,
                        "reason": reason,
                    },
                },
            )
            raise NodeNotAdmitted(node_id, reason)
        return row

    # -- 租约 ---------------------------------------------------------------- #
    async def acquire_lease(self, scope: str | None = None) -> int:
        """取或续租；同一 owner 续租不涨 epoch，换 owner 则 epoch+1（§6.3 单调递增）。

        别人还在租期内且不是我 → `LeaseHeld`，绝不抢租。

        抢租约前先做节点准入（`require_node_admission`）：租约 scope 就是本节点身份时，
        `dfc_node` 里没有这一行（未登记 / 已删除 / 已退役）一律拒绝——否则
        `--node-id node_does_not_exist` 也会 `worker_ready`
        （`deploy/evidence/task38-node-isolation-admission.txt`）。显式传入的其它 scope
        （不绑定节点的临时/测试 scope）保持既有语义，不校验 `dfc_node`。
        """
        scope = scope or self.lease_scope
        if scope == self.node_id:
            await self.require_node_admission(scope)
        now = timeutil.utcnow()
        until = now + timedelta(seconds=self.lease_ttl)
        row = await self._with_backpressure(
            lambda: self.db.fetch_one(
                """
                INSERT INTO dfc_role_lease (role, scope, owner_instance_id, epoch, lease_until)
                VALUES (%s, %s, %s, 1, %s)
                ON CONFLICT (role, scope) DO UPDATE
                   SET owner_instance_id = EXCLUDED.owner_instance_id,
                       epoch = dfc_role_lease.epoch
                               + CASE WHEN dfc_role_lease.owner_instance_id = EXCLUDED.owner_instance_id
                                      THEN 0 ELSE 1 END,
                       lease_until = EXCLUDED.lease_until
                 WHERE dfc_role_lease.lease_until < %s
                    OR dfc_role_lease.owner_instance_id = EXCLUDED.owner_instance_id
                RETURNING epoch
                """,
                (LEASE_ROLE, scope, self.owner_instance_id, until, now),
            ),
            action="取 worker 租约",
        )
        if row is None:
            current = await self.db.fetch_one(
                "SELECT owner_instance_id, epoch, lease_until FROM dfc_role_lease WHERE role=%s AND scope=%s",
                (LEASE_ROLE, scope),
            )
            raise LeaseHeld(
                f"租约 {LEASE_ROLE}/{scope} 被 {current and current['owner_instance_id']} 持有"
                f"（epoch={current and current['epoch']}），本实例 {self.owner_instance_id} 不抢租"
            )
        self.lease_scope = scope
        self.lease_epoch = int(row["epoch"])
        log.info("持租：role=%s scope=%s epoch=%s until=%s", LEASE_ROLE, scope, self.lease_epoch, until)
        return self.lease_epoch

    async def renew_lease(self) -> bool:
        """续租；返回 False 代表已失租（被更强 epoch 接管）。"""
        until = timeutil.utcnow() + timedelta(seconds=self.lease_ttl)
        changed = await self._with_backpressure(
            lambda: self.db.execute(
                """
                UPDATE dfc_role_lease SET lease_until = %s
                 WHERE role = %s AND scope = %s AND owner_instance_id = %s AND epoch = %s
                """,
                (until, LEASE_ROLE, self.lease_scope, self.owner_instance_id, self.lease_epoch),
            ),
            action="续租",
        )
        return bool(changed)

    async def release_lease(self) -> None:
        """主动放租：只把租期作废，**不删行**（§6.3 epoch 必须单调递增）。

        删行会让下一个持有者从 epoch=1 重新开始，等于允许旧 epoch 的持有者复活，
        fencing 就失效了；因此这里把 `lease_until` 拨到现在，行与 epoch 都保留，
        下一位走 `acquire_lease` 的 ON CONFLICT 分支自然拿到 epoch+1。
        """
        if not self.lease_epoch:
            return
        try:
            await self.db.execute(
                """
                UPDATE dfc_role_lease SET lease_until = %s
                 WHERE role = %s AND scope = %s AND owner_instance_id = %s AND epoch = %s
                """,
                (timeutil.utcnow(), LEASE_ROLE, self.lease_scope, self.owner_instance_id, self.lease_epoch),
            )
        except Exception as exc:  # noqa: BLE001 - 放租失败不该影响调用方收尾
            log.warning("放租失败：%s", exc)

    # -- 对外主流程 ---------------------------------------------------------- #
    async def _prepare_bus(self, plan: StepPlan) -> None:
        """派发前把数据总线准备好：解出上游边 → `provision` → 记账（D1）。

        为什么在父进程做 provision 而收发在子进程：`Bus` 不可跨 `spawn` 传递，父进程
        能做的只有「把 stream/durable 立起来并写进 `dfc_execution`」，真正的 publish /
        consume 由子进程各自 `build_bus()` 完成（同一份 `DFC_BUS`/`DFC_BUS_DIR`/`DFC_NATS_URL`）。

        上游 step 的取法与 `store.read_frozen_inputs` 一致：**不是**沿血缘猜，而是看本次
        执行里 `dfc_source_plan` 记了谁的源计划——块在谁名下，就订阅谁的输出边。
        """
        if not (self.require_bus or bus_factory.bus_configured()):
            # `DFC_BUS` 没被显式写过时这里不做任何接线：dev/test 仍是直连账本的老路径，
            # 生产角色走 `require_bus=True`，永远不会落到这个早退分支。
            return
        if self._bus is None:
            self._bus = bus_factory.build_bus(require=self.require_bus)
        bus = self._bus
        upstream = await self._resolve_upstream_step(plan)
        if upstream:
            # 计划里没写 `upstream` 时补上：子进程据此订阅「上游 step 的 out 边」，
            # 不再回 PG 直读 `dfc_source_chunk`（那是 dev/test 的直连账本形态）。
            plan.upstream = {"step_id": upstream, **(dict(plan.upstream or {}))}
        subjects: list[str] = []
        if upstream:
            subjects.append(subject_for(plan.execution_id, upstream, step_runner.OUTPUT_EDGE))
        # R11：本步要发哪几条边由计划里的**声明**说话——`placement.declared_output_edges`
        # 由发布快照的 `topic_out` × 冻结 stream 出边推出（二者不一致在放置期就被拒）。
        # 以前这里只看 `plan.source is not None`，于是 transform→transform 的边从来没被
        # provision 过：子进程即便想发也会拿到 `unknown_subject`，下游只能回退成 PG 直读。
        for edge in getattr(plan, "output_edges", None) or []:
            if edge not in subjects:
                subjects.append(edge)
        if plan.source is not None and not getattr(plan, "output_edges", None):
            # 旧格式计划（R11 之前落盘的 JSON）没有 `output_edges`：提取阶段仍按老规矩
            # provision 自己的 out 边，行为与升级前完全一致。
            subjects.append(subject_for(plan.execution_id, plan.step_id, step_runner.OUTPUT_EDGE))
        if not subjects:
            return
        try:
            manifest = await bus.provision(plan.execution_id, subjects)
        except TransportError:
            # 生产执行面拿不到总线就是这一步跑不了：原样上抛（`run_step` 折成失败），
            # 绝不降级成局部文件总线或「落库即已发布」。
            raise
        # 总线已就绪 ⇒ 子进程必须经总线收发（publish/consume），不许退回直连账本；
        # 生产角色连「拿不到 Bus 就退回直连」也不允许。
        plan.use_bus = True
        plan.require_bus = self.require_bus
        await self.db.execute(
            "UPDATE dfc_execution SET bus_state = 'ready', bus_manifest = %s,"
            " bus_placement = COALESCE(bus_placement, %s),"
            " broker_node_id = COALESCE(NULLIF(broker_node_id, ''), %s)"
            " WHERE id = %s",
            (
                Jsonb(manifest.to_json()),
                Jsonb(
                    {
                        "backend": manifest.backend,
                        "stream": manifest.stream,
                        "subjects": list(manifest.subjects),
                        "producer_step_id": plan.step_id,
                        "upstream_step_id": upstream or "",
                        "node_id": self.node_id,
                        "generation": manifest.generation,
                    }
                ),
                self.node_id,
                plan.execution_id,
            ),
        )

    async def _resolve_upstream_step(self, plan: StepPlan) -> str:
        """本 step 的输入边来自哪个 step（没有入边返回 ""）。"""
        if plan.source is not None:
            return ""  # 提取阶段从数据源读，没有上游总线边
        declared = str((plan.upstream or {}).get("step_id") or "")
        if declared:
            return declared
        rows = await self.db.fetch_all(
            "SELECT DISTINCT step_id FROM dfc_source_plan"
            " WHERE execution_id = %s AND step_id <> %s ORDER BY step_id",
            (plan.execution_id, plan.step_id),
        )
        steps = [str(row["step_id"]) for row in rows]
        if not steps:
            return ""
        if len(steps) > 1:
            raise ValueError(
                f"本执行有 {len(steps)} 个上游源计划（{steps}），"
                f"step {plan.step_id} 无法确定唯一的上游输出边（A05）"
            )
        return steps[0]

    async def close_bus(self) -> None:
        if self._bus is None:
            return
        bus, self._bus = self._bus, None
        with contextlib.suppress(Exception):
            await bus.close()

    async def cleanup_bus(self, execution_id: str) -> None:
        """D1：执行终态回收本执行的 stream/durable。

        JetStream 的 `max_bytes` 是**预留**，不随消息确认释放；执行完不删流，下一个执行
        建流就会撞 broker 的 `max_storage`（实测第二个流即
        `insufficient storage resources available`）。回收失败只告警，不影响终态。
        """
        bus = self._bus
        if bus is None or getattr(bus, "backend", "") != "nats":
            return
        with contextlib.suppress(Exception):
            await bus.cleanup(execution_id)

    async def run_step(self, plan: StepPlan, *, finalize: bool = False) -> StepOutcome:
        """跑一个 step 的全过程：取租 → 起子进程 → 监管 → 提交终态。"""
        # D1：先把数据总线立起来（fail-closed）。放在取租/建行之前，是为了让「拿不到
        # 总线」变成一个干净的派发失败：不占租约、不留下一条 leased 的僵尸 step。
        await self._prepare_bus(plan)
        await self._ensure_heartbeat_seconds()
        self._stop_sent = False
        self._stop_drain = None
        await self.acquire_lease(plan.worker or self.node_id)
        epoch = await self._ensure_step(plan)
        # R14：新计划开跑时清掉上一代的围栏缓存，第一次副作用必须重新核对归属
        self._fence_valid_until = 0.0
        outcome = StepOutcome(
            execution_id=plan.execution_id,
            step_id=plan.step_id,
            epoch=epoch,
            status=STEP_PENDING,
        )
        await self._set_nonterminal(plan, STEP_LEASED)
        outcome.status = STEP_LEASED
        # L4 独立 staging 阶段：领到租约之后、起子进程之前，把「本次更新的目标集」
        # 准备好并上报准备收据。失败只 warning（fail-open on step, fail-closed on receipt）。
        await self._stage_target_resources(plan, epoch=epoch)
        started = time.monotonic()

        proc, conn = self._spawn(plan)
        outcome.child_pid = proc.pid
        self._control_conn = conn
        try:
            await self._supervise(proc, conn, plan, outcome)
        finally:
            self._control_conn = None
            conn.close()
        outcome.elapsed_ms = int((time.monotonic() - started) * 1000)

        if finalize:
            # A08：收尾必须带上本次排空的观察证据；没有停止意图（或一次观察都没拿到）时传
            # None，由 finalize 按「无活跃 step 才算排空完成」自行推断——绝不凭空断言排空。
            drain = self._stop_drain
            stop_evidence: StopEvidence | None = (
                drain.to_evidence() if drain is not None and drain.observations else None
            )
            await finalize_execution(
                self.db, plan.execution_id, ports=self.ports, stop_evidence=stop_evidence
            )
            # D1：终态回收该执行的 stream，释放 JetStream 的 max_bytes 预留。
            if getattr(plan, "use_bus", False):
                await self.cleanup_bus(plan.execution_id)
        return outcome

    async def _stage_target_resources(self, plan: StepPlan, *, epoch: int) -> None:
        """L4：把本次资源更新的目标集 staging 到本地并上报准备收据（失败也不挡步骤）。

        三条显式判据在 `execution_inputs.stage_target_set` 里（没有 preparing 更新 /
        本步骤不在该更新里 / 冻结候选不是本节点本代次），任一不成立就直接返回。
        子进程仍按**当前生效集**跑：目标集在 `promote_ready` 之前不生效，
        切到新版是下一次派工的事（D-160「热更新边界」）。
        """
        from dfc.runtime.resources import execution_inputs as input_module
        from dfc.runtime.worker import prepared_report

        node_id = plan.worker or self.node_id
        try:
            staged = await input_module.stage_target_set(
                self.db,
                execution_id=plan.execution_id,
                step_id=plan.step_id,
                attempt=plan.attempt,
                epoch=epoch,
                worker=node_id,
            )
        except Exception as exc:  # noqa: BLE001 - 准备失败不许影响步骤执行
            log.warning(
                "目标集准备失败，本步按旧集继续：execution=%s step=%s 原因=%s",
                plan.execution_id,
                plan.step_id,
                _stage_failure_reason(exc),
            )
            return
        if staged is None:
            return
        try:
            # 上报走异步外壳：`reporter._post` 是同步 urllib 调用（最坏
            # `PREPARED_TIMEOUT_SECONDS`），必须卸载到 `prepared_report._EXECUTOR`，
            # 否则这一步会把整个 worker 进程的派工、心跳、租约续期一起冻住
            # （契约 `接口契约.md:1723`）。
            await prepared_report.report_prepared_async(staged, node_id=node_id)
        except Exception as exc:  # noqa: BLE001 - 上报失败同样只 warning
            log.warning(
                "准备收据上报失败：execution=%s step=%s 原因=%s",
                plan.execution_id,
                plan.step_id,
                _stage_failure_reason(exc),
            )

    async def _release_slot(self, plan: StepPlan) -> None:
        """step 到终态就归还节点槽位（派工时 `dfc_node.running + n`，这里减回来）。

        漏掉这一步的后果不是「数字不准」：`pick_node` 只挑 `running < quota` 的节点，
        槽位只增不减会让节点在跑满 quota 个 step 之后永久退出调度。
        """
        from dfc.runtime.worker import dispatch as dispatch_mod

        node_id = plan.worker or self.node_id
        try:
            await dispatch_mod.release_node_slots(self.db, node_id, count=1)
        except Exception as exc:  # noqa: BLE001 - 归还失败不该盖住 step 的真实结果
            log.warning("归还节点槽位失败：node=%s %s", node_id, exc)

    async def cancel_step(self, plan: StepPlan, *, reason: str = "收到停止意图") -> bool:
        """发停止意图：子进程在下一个块边界退出，已提交的块不回滚（§6.4）。

        停止是**合作式**的：只发帧，不 kill，这样 sink 已提交的块不会被撕成半截。
        """
        conn = self._control_conn
        if conn is None:
            log.warning("没有在跑的子进程，停止意图忽略：step=%s", plan.step_id)
            return False
        try:
            ipc.send_frame(conn, ipc.make_frame(ipc.FRAME_STOP, {"reason": reason, "step_id": plan.step_id}))
        except (OSError, ValueError) as exc:
            log.warning("发送停止意图失败（子进程可能已退出）：%s", exc)
            return False
        log.info("已向 step %s 发送停止意图：%s", plan.step_id, reason)
        return True

    # -- 子进程 -------------------------------------------------------------- #
    def _spawn(self, plan: StepPlan) -> tuple[Any, Any]:
        """起子进程。spawn 是 Windows 上唯一可靠的 start method，也天然避免继承父进程句柄。"""
        ctx = mp.get_context("spawn")
        parent_conn, child_conn = ctx.Pipe(duplex=True)
        proc = ctx.Process(
            target=self.child_target,
            args=(child_conn, plan, self.dsn),
            kwargs={"worker": self.owner_instance_id, "stage_payload": self.stage_payload},
            name=f"dfc-step-{plan.step_id}",
        )
        proc.start()
        child_conn.close()
        log.info("拉起子进程 pid=%s step=%s epoch=%s", proc.pid, plan.step_id, plan.epoch)
        return proc, parent_conn

    def _terminate(self, proc: Any) -> None:
        if proc is None:
            return
        try:
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
            if proc.is_alive():
                proc.kill()
                proc.join(2)
        except Exception as exc:  # noqa: BLE001 - 进程可能已自然退出
            log.warning("终止子进程失败：%s", exc)

    async def _wait_child(self, proc: Any, timeout: float = 10.0) -> int | None:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, proc.join, timeout)
        if proc.is_alive():
            log.warning("子进程 %s 未在 %.0fs 内退出，强制终止", proc.pid, timeout)
            self._terminate(proc)
        return proc.exitcode

    async def _poll_frame(self, conn: Any) -> dict[str, Any] | None:
        """轮询一帧；管道已断（子进程崩掉/正常退出）返回 None，不当异常抛出。

        子进程 `os._exit()` 或收尾时关管道后，Windows 上 `conn.poll()` 会抛
        `BrokenPipeError: [WinError 109]`；这属于「子进程没了」的正常可判定状态，
        由 `_supervise` 的 `proc.is_alive()` 分支统一处理（未提交终帧 → 记 lost）。
        """
        loop = asyncio.get_running_loop()

        def _poll() -> bool:
            try:
                return bool(conn.poll(self.poll_seconds))
            except (BrokenPipeError, EOFError, OSError, ValueError):
                return False

        ready = await loop.run_in_executor(None, _poll)
        if not ready:
            return None
        return await loop.run_in_executor(None, ipc.recv_frame, conn)

    # -- 子进程持久化请求（§3.6.3 PREPARE → PREPARED_ACK） -------------------- #
    async def _serve_store_call(
        self,
        proc: Any,
        conn: Any,
        plan: StepPlan,
        data: dict[str, Any],
        *,
        next_heartbeat: float,
    ) -> float:
        """在父进程执行一次子进程的持久化请求，并回 `store_result`（§3.6.3）。

        三条规矩：
        - **子进程必须等**：只有在 `store.*` 真正落库成功后才回 `ok: true`；任何异常
          都回 `ok: false`，由子进程失败（绝不静默跳过）。
        - **等的时候不失租、可停**：等待期间照常心跳续租、读控制意图，所以子进程
          卡在这条往返上也不会把租约拖过期。
        - **不留悬挂 task**：子进程崩溃/管道断开时取消并收掉在跑的任务。
        """
        call_id = str(data.get("call_id") or "")
        op = str(data.get("op") or "")
        raw_args = data.get("args")
        args = dict(raw_args) if isinstance(raw_args, dict) else None
        if not call_id or args is None:
            # 连应答地址都没有的畸形请求：尽量回一个错，让子进程立刻失败而不是干等
            log.error("store_call 缺 call_id/args（op=%r，step=%s），拒绝", op, plan.step_id)
            await self._reply_store_call(conn, plan, call_id, ok=False, error="store_call 缺 call_id 或 args")
            return next_heartbeat

        task = asyncio.create_task(self._run_store_op(plan, op, args))
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=self.poll_seconds)
                if done:
                    break
                if not proc.is_alive():
                    # 子进程在等应答时死了：这条写不再有意义（重派时会重放），收掉任务
                    log.warning("子进程在等 store_result 时退出（op=%s，step=%s）", op, plan.step_id)
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task
                    return next_heartbeat
                if time.monotonic() >= next_heartbeat:
                    try:
                        await self._heartbeat(plan)
                    except LeaseLost:
                        task.cancel()
                        with contextlib.suppress(BaseException):
                            await task
                        await self._reply_store_call(conn, plan, call_id, ok=False, error="父进程失租，无法确认持久化")
                        raise
                    await self._consume_control_intent(plan)
                    next_heartbeat = time.monotonic() + self.heartbeat_seconds
        except asyncio.CancelledError:
            task.cancel()
            raise
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
            elif not task.cancelled() and task.exception() is not None:
                task.exception()  # 取走异常，避免 "Task exception was never retrieved"

        exc = task.exception()
        if exc is not None:
            log.error("代执行 %s 失败（step=%s）：%s", op, plan.step_id, exc, exc_info=exc)
            await self._reply_store_call(conn, plan, call_id, ok=False, error=f"{type(exc).__name__}: {exc}")
            if isinstance(exc, (BackpressureTimeout, LeaseLost, StaleEpoch, IpcDivergence)):
                raise exc
            return next_heartbeat
        await self._reply_store_call(
            conn, plan, call_id, ok=True, result=None if task.result() is None else task.result()
        )
        return next_heartbeat

    async def _lookup_router_for(self, plan: StepPlan) -> Any:
        """本 step 的维表解析器：`base → 冻结资源版本 → 该版本的真实索引`。

        拿不到就抛 `LookupUnavailable`（带 `lookup_*` kind），**绝不返回空表路由器**：
        空表会把「没接线」伪装成「维表没有这一行」，`strategy=one` 于是静默补 NULL。
        """
        cached = self._lookup_routers.get(plan.step_id)
        if cached is not None:
            if isinstance(cached, worker_lookup.LookupUnavailable):
                raise cached
            return cached
        # 延迟导入：`dispatch` 依赖 step/store 等，模块级导入会把环拉回 worker 包。
        from dfc.runtime.worker import dispatch as dispatch_mod

        try:
            router = await dispatch_mod.open_lookup_router(self.db, plan, ports=self.ports)
        except worker_lookup.LookupUnavailable as exc:
            log.warning(
                "step=%s 维表解析器不可用：kind=%s %s", plan.step_id, exc.kind, exc.message
            )
            self._lookup_routers[plan.step_id] = exc
            raise
        self._lookup_routers[plan.step_id] = router
        return router

    async def _lookup_frame(self, plan: StepPlan, data: dict[str, Any]) -> dict[str, Any]:
        """把一次子进程查询变成结果帧（成功带 `rows`，失败带 `kind` + 文案）。"""
        call_id = str(data.get("call_id") or "")
        try:
            router = await self._lookup_router_for(plan)
        except worker_lookup.LookupUnavailable as exc:
            return worker_lookup.lookup_result(
                call_id, kind=exc.kind, error=exc.message, step_id=plan.step_id
            )
        return await worker_lookup.serve_lookup_call(router, {**data, "id": plan.step_id})

    async def _serve_lookup_call(
        self,
        proc: Any,
        conn: Any,
        plan: StepPlan,
        data: dict[str, Any],
        *,
        next_heartbeat: float,
    ) -> float:
        """在父进程执行一次子进程的维表查询，并回 `lookup_result`。

        与 `_serve_store_call` 同三条规矩：子进程在等应答，父进程必须回（否则它一直阻塞在
        管道 `recv_bytes` 上）；等待期间照常续租、读控制意图（一条慢查询不该把租约拖过期）；
        子进程死掉就收掉任务，不留悬挂 task。差别：维表查询只读，失败不需要撤销副作用，
        所以一律回 `ok:false` 带 kind，由子进程按 kind 明确失败。
        """
        task = asyncio.create_task(self._lookup_frame(plan, data))
        call_id = str(data.get("call_id") or "")
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=self.poll_seconds)
                if done:
                    break
                if not proc.is_alive():
                    log.warning(
                        "子进程在等 lookup_result 时退出（step=%s，call=%s）",
                        plan.step_id,
                        call_id,
                    )
                    return next_heartbeat
                if time.monotonic() >= next_heartbeat:
                    try:
                        await self._heartbeat(plan)
                    except LeaseLost:
                        self._reply_frame(
                            conn,
                            worker_lookup.lookup_result(
                                call_id,
                                kind=worker_lookup.KIND_BRIDGE_BROKEN,
                                error="父进程失租，维表查询未确认",
                                step_id=plan.step_id,
                            ),
                            plan,
                        )
                        raise
                    await self._consume_control_intent(plan)
                    next_heartbeat = time.monotonic() + self.heartbeat_seconds
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(BaseException):
                    await task
                return next_heartbeat

        exc = task.exception()
        if exc is not None:
            log.error("代查维表失败（step=%s）：%s", plan.step_id, exc, exc_info=exc)
            frame = worker_lookup.lookup_result(
                call_id,
                kind=worker_lookup.KIND_RESOLVER_FAILED,
                error=f"{type(exc).__name__}: {exc}",
                step_id=plan.step_id,
            )
        else:
            frame = task.result()
        self._reply_frame(conn, frame, plan)
        return next_heartbeat

    def _reply_frame(self, conn: Any, frame: dict[str, Any], plan: StepPlan) -> None:
        """回一帧给子进程；管道已断不是错误（子进程已经死了，重派时会重放）。"""
        try:
            ipc.send_frame(conn, frame)
        except (OSError, ValueError) as exc:
            log.warning("回帧失败（step=%s）：%s", plan.step_id, exc)

    async def _run_store_op(self, plan: StepPlan, op: str, args: dict[str, Any]) -> Any:
        """真正执行一次持久化：校验身份/摘要 → `store.*` → 清理 spool（§3.6.3）。"""
        # R14：先核「本代仍归本实例」，再碰任何副作用——只核 execution_id/step_id
        # （`_assert_plan_scope`）挡不住被接管的旧子进程拿同一对 id 继续写账本。
        await self._assert_step_current(plan)
        payload_ref = args.pop("payload_ref", None)
        if op == "load_limits":
            limits = await self._with_backpressure(lambda: step_plan.load_limits(self.db), action="读块上限")
            return limits.to_json()
        func = STORE_OPS.get(op)
        if func is None:
            raise StoreCallRejected(f"未知 store op：{op!r}（白名单：{sorted(STORE_OPS)} + load_limits）")
        if payload_ref is not None and op not in STORE_PAYLOAD_OPS:
            raise StoreCallRejected(f"op {op!r} 不接受 payload（只有 {list(STORE_PAYLOAD_OPS)} 可以带块字节）")
        self._assert_plan_scope(plan, op, args)
        if payload_ref is not None:
            # 32K/64K 帧上限的解法：字节从不进帧，只在 spool 里；这里按路径+长度+摘要校验
            payload = remote_store.read_spooled_payload(dict(payload_ref))
            declared_sha = str(args.get("payload_sha256") or "")
            if declared_sha and declared_sha != str(payload_ref.get("sha256") or ""):
                raise StoreCallRejected(
                    f"spool 摘要与声明不一致（op={op}，chunk={payload_ref.get('chunk_id')}，§3.6.3 同 ID 不同摘要立即拒绝）"
                )
            declared_bytes = args.get("payload_bytes")
            if declared_bytes is not None and int(declared_bytes) != len(payload):
                raise StoreCallRejected(
                    f"payload 长度与声明不一致（op={op}，chunk={payload_ref.get('chunk_id')}）："
                    f"{len(payload)} != {declared_bytes}"
                )
            args["payload"] = payload

        async def _write() -> Any:
            await self._guard_same_id_digest(op, args)
            return await func(self.db, **args)

        result = await self._with_backpressure(_write, action=f"代执行 {op}")
        if payload_ref is not None:
            # 落库成功后才清理（失败时保留，便于排查/重放）
            remote_store.cleanup_spool_file(str(payload_ref.get("path") or ""))
        return result

    def _assert_plan_scope(self, plan: StepPlan, op: str, args: dict[str, Any]) -> None:
        """拒绝越界的写：请求里的 execution_id/step_id 必须是本 step 的（§2.2 元数据权威）。"""
        execution_id = args.get("execution_id")
        if execution_id is not None and str(execution_id) != plan.execution_id:
            raise StoreCallRejected(f"op {op!r} 的 execution_id={execution_id!r} 不属于本 step（{plan.execution_id}）")
        step_id = args.get("step_id")
        if step_id is not None and str(step_id) != plan.step_id:
            raise StoreCallRejected(f"op {op!r} 的 step_id={step_id!r} 不是本 step（{plan.step_id}）")

    async def _assert_step_current(self, plan: StepPlan) -> None:
        """执行副作用前核对「本 step 的这一代仍归本实例」（R14，§6.2.3 / §6.3）。

        只核 execution_id/step_id 挡不住被接管的旧子进程：它能用同一对 id 继续写账本。
        这里再核库里的 `epoch` 与 `owner_instance_id`；结果按 `heartbeat_seconds` 缓存
        （心跳成功同样会刷新缓存），把每个块多出来的一次往返摊到一个心跳周期里。
        """
        now = time.monotonic()
        if now < self._fence_valid_until:
            return
        row = await self._with_backpressure(
            lambda: self.db.fetch_one(
                "SELECT epoch, owner_instance_id FROM dfc_exec_step"
                " WHERE execution_id = %s AND step_id = %s",
                (plan.execution_id, plan.step_id),
            ),
            action="核对 step 属主",
        )
        if (
            row is None
            or int(row["epoch"]) != int(plan.epoch)
            or str(row["owner_instance_id"] or "") != self.owner_instance_id
        ):
            current = "行不存在" if row is None else (
                f"epoch={row['epoch']} owner={row['owner_instance_id'] or '-'}"
            )
            raise StaleEpoch(
                f"step {plan.execution_id}/{plan.step_id} 已不归本实例（库里 {current}，"
                f"计划 epoch={plan.epoch} owner={self.owner_instance_id}）：旧代次不得写账本（§6.3）"
            )
        self._fence_valid_until = now + max(1.0, self.heartbeat_seconds)

    async def _guard_same_id_digest(self, op: str, args: dict[str, Any]) -> None:
        """同 ID 不同摘要立即拒绝（§3.6.3）；同 ID 同摘要放行，由 `store.*` 自己幂等。"""
        digest = args.get("payload_sha256")
        if not digest:
            return
        queries = {
            "record_chunk": (
                "SELECT payload_sha256 FROM dfc_exec_chunk"
                " WHERE execution_id = %s AND step_id = %s AND edge_id = %s AND partition_id = %s"
                "   AND chunk_id = %s AND attempt = %s AND epoch = %s",
                ("execution_id", "step_id", "edge_id", "partition_id", "chunk_id", "attempt", "epoch"),
            ),
            "record_source_chunk": (
                "SELECT payload_sha256 FROM dfc_source_chunk WHERE plan_id = %s AND partition_id = %s AND chunk_id = %s",
                ("plan_id", "partition_id", "chunk_id"),
            ),
            "record_transform_chunk": (
                "SELECT payload_sha256 FROM dfc_transform_chunk WHERE execution_id = %s AND step_id = %s AND output_chunk_id = %s",
                ("execution_id", "step_id", "output_chunk_id"),
            ),
            "record_sink_effect": (
                "SELECT payload_sha256 FROM dfc_sink_effect"
                " WHERE execution_id = %s AND step_id = %s AND partition_id = %s AND chunk_id = %s",
                ("execution_id", "step_id", "partition_id", "chunk_id"),
            ),
        }
        spec = queries.get(op)
        if spec is None:
            return
        sql, keys = spec
        values = tuple(args.get(key) for key in keys)
        if any(value is None for value in values):
            raise StoreCallRejected(f"op {op!r} 缺身份字段（需要 {list(keys)}），无法判定摘要一致性")
        existing = await self.db.fetch_value(sql, values)
        if existing is not None and str(existing) != str(digest):
            raise StoreCallRejected(
                f"op {op!r} 同身份已有不同摘要（现有 {existing}，来件 {digest}，§3.6.3 立即拒绝）"
            )

    async def _reply_store_call(
        self, conn: Any, plan: StepPlan, call_id: str, *, ok: bool, result: Any = None, error: str = ""
    ) -> None:
        """回 `store_result`（§3.6.3 PREPARED_ACK）。管道已断只告警，由监管循环判 lost。"""
        data: dict[str, Any] = {"call_id": call_id, "ok": bool(ok)}
        if ok:
            data[remote_store.RESULT_KEY] = result
        else:
            data["error"] = (str(error) or "父进程拒绝")[:2000]
        frame = ipc.make_frame(ipc.FRAME_STORE_RESULT, data, id_=plan.step_id)
        try:
            ipc.send_frame(conn, frame)
            return
        except ValueError as exc:  # FrameError：应答本身就超限（不该发生）
            log.error("store_result 帧超过上限（step=%s）：%s", plan.step_id, exc)
            fallback = ipc.make_frame(
                ipc.FRAME_STORE_RESULT,
                {"call_id": call_id, "ok": False, "error": "父进程应答过大，已按失败处理"},
                id_=plan.step_id,
            )
            try:
                ipc.send_frame(conn, fallback)
            except (OSError, EOFError, ValueError) as exc2:
                log.warning("回 store_result 失败（step=%s）：%s", plan.step_id, exc2)
            return
        except (OSError, EOFError) as exc:
            log.warning("回 store_result 失败（子进程可能已退出，step=%s）：%s", plan.step_id, exc)

    async def _service_tick(
        self, proc: Any, plan: StepPlan, outcome: StepOutcome, next_heartbeat: float
    ) -> tuple[float, bool]:
        """一拍监管动作：续租 → 读停止意图 → 观察排空；返回 (下次心跳时刻, 是否继续监管)。

        R15：这一拍原来只在「管道读空」的那个分支里做，`_supervise` 处理完任何一帧都
        `continue` 回到轮询；出帧密集的 step（高频 progress、连续 store_call）因此可以把
        续租无限推后，租约到期后被 `reclaim_expired_steps` 判 lost。现在每帧之后都调用
        这里，只有真正到点时才续租，未到点只是空转（返回原时刻）。
        """
        if time.monotonic() < next_heartbeat:
            return next_heartbeat, True
        try:
            await self._heartbeat(plan)
        except LeaseLost as exc:
            log.error("失租，终止子进程：%s", exc)
            outcome.fail_kind = "lease_lost"
            outcome.fail_reason = str(exc)
            outcome.status = STEP_LOST
            self._terminate(proc)
            return next_heartbeat, False
        # 停止意图（§6.4）：与心跳同频读一次，命中就发停止帧，子进程在块边界退出
        await self._consume_control_intent(plan)
        # A08：停止后的每一拍都观察一次排空进度（有界、可观察；超时先 fence）
        await self._observe_drain(plan, proc, outcome)
        return time.monotonic() + self.heartbeat_seconds, True

    async def _supervise(self, proc: Any, conn: Any, plan: StepPlan, outcome: StepOutcome) -> None:
        """监管循环：读帧、落收据、推计数、心跳；终帧出现后仍把管道读空再收尾。"""
        done: dict[str, Any] | None = None
        error: dict[str, Any] | None = None
        next_heartbeat = time.monotonic() + self.heartbeat_seconds
        try:
            while True:
                frame = await self._poll_frame(conn)
                if frame is not None:
                    kind = frame.get("type")
                    data = frame.get("data") or {}
                    if kind == ipc.FRAME_HELLO:
                        await self._on_hello(plan, outcome, data)
                        if outcome.status == STEP_REJECTED:
                            self._terminate(proc)
                    elif kind == ipc.FRAME_PROGRESS:
                        await self._on_progress(plan, outcome, data)
                    elif kind == ipc.FRAME_DONE:
                        done = dict(data)
                    elif kind == ipc.FRAME_ERROR:
                        error = dict(data)
                    elif kind == ipc.FRAME_LOOKUP_CALL:
                        # C.2.4.3：算子不做 IO，维表查询只能落到连库的父进程。
                        # 只读、不推进状态；失败回 `ok:false` 带 `lookup_*` kind。
                        next_heartbeat = await self._serve_lookup_call(
                            proc, conn, plan, data, next_heartbeat=next_heartbeat
                        )
                    elif kind == ipc.FRAME_STORE_CALL:
                        # §3.6.3：子进程的持久化请求由父进程代执行；子进程阻塞等
                        # PREPARED_ACK，期间这里照常续租、读控制意图（可发 stop）。
                        next_heartbeat = await self._serve_store_call(
                            proc, conn, plan, data, next_heartbeat=next_heartbeat
                        )
                    else:
                        log.warning("忽略未知帧类型 %r（step=%s）", kind, plan.step_id)
                if not proc.is_alive():
                    break
                # R15：处理完一帧**不**直接 continue——原来只在「管道读空」那一拍续租，
                # 出帧密集（高频 progress/store_call）的 step 会被自己的管道节奏把续租
                # 一直推后，租约过期后 `reclaim_expired_steps` 把正常执行判成 lost。
                next_heartbeat, alive = await self._service_tick(proc, plan, outcome, next_heartbeat)
                if not alive:
                    break
        except BackpressureTimeout as exc:
            log.error("数据库不可用超过背压上限，终止子进程：%s", exc)
            outcome.fail_kind = "db_unavailable"
            outcome.fail_reason = str(exc)
            self._terminate(proc)
            await self._mark_lost_safe(plan, f"数据库不可用超过 {self.backend_seconds:.0f}s，已停止子进程：{exc}", outcome)
            return
        except StaleEpoch as exc:
            log.warning("旧 epoch 事件被拒收：%s", exc)
            outcome.stale_events += 1
            outcome.fail_kind = "stale_epoch"
            outcome.fail_reason = str(exc)
            outcome.status = STEP_LOST
            self._terminate(proc)
            return
        except IpcDivergence as exc:
            log.error("IPC 分叉：%s", exc)
            outcome.fail_kind = "ipc_divergence"
            outcome.fail_reason = str(exc)
            self._terminate(proc)
            await self._mark_lost_safe(plan, str(exc), outcome)
            return

        # §6.2.1：父进程 final flush 且子进程退出后才允许提交成功终态
        outcome.child_exitcode = await self._wait_child(proc)
        if done is not None:
            await self._finish_from_result(plan, outcome, done)
        elif error is not None:
            await self._commit_terminal(
                plan,
                outcome,
                STEP_FAILED,
                fail_kind=str(error.get("kind") or "internal"),
                fail_reason=str(error.get("message") or "子进程报错"),
            )
        elif outcome.status in TERMINAL_STEP_STATUSES:
            await self._commit_terminal(
                plan, outcome, outcome.status, fail_kind=outcome.fail_kind, fail_reason=outcome.fail_reason
            )
        else:
            await self._mark_lost_safe(
                plan,
                f"子进程未提交终帧即退出（exitcode={outcome.child_exitcode}）",
                outcome,
            )

    async def _on_hello(self, plan: StepPlan, outcome: StepOutcome, data: dict[str, Any]) -> None:
        report = data.get("selfcheck") or {}
        if report.get("ok"):
            outcome.status = STEP_RUNNING
            await self._set_nonterminal(plan, STEP_RUNNING)
            return
        # 自检失败＝环境/制品问题，按 §6.2.2 归 REJECTED，不盲目重派
        outcome.status = STEP_REJECTED
        outcome.fail_kind = "selfcheck"
        outcome.fail_reason = f"子进程自检失败：{report.get('error') or '未知原因'}"

    async def _on_progress(self, plan: StepPlan, outcome: StepOutcome, data: dict[str, Any]) -> None:
        counters = {key: int(data.get(key) or 0) for key in ("blocks_in", "blocks_out", "rows", "bytes_out")}
        await self._persist_event(plan, data, counters=counters)
        outcome.blocks_in = max(outcome.blocks_in, counters["blocks_in"])
        outcome.blocks_out = max(outcome.blocks_out, counters["blocks_out"])
        outcome.rows = max(outcome.rows, counters["rows"])
        outcome.bytes_out = max(outcome.bytes_out, counters["bytes_out"])
        outcome.events += 1
        if outcome.status in (STEP_LEASED, STEP_PENDING):
            outcome.status = STEP_RUNNING

    async def _finish_from_result(self, plan: StepPlan, outcome: StepOutcome, data: dict[str, Any]) -> None:
        status = str(data.get("status") or STEP_FAILED)
        if status not in TERMINAL_STEP_STATUSES:
            status = STEP_FAILED
        fail_kind = data.get("fail_kind")
        fail_reason = data.get("fail_reason")
        # R15：终帧说成功、子进程却非零退出时不报成功。§6.2.1 要求「父进程 final flush
        # 且子进程退出后」才允许提交成功终态；退出码非零说明终帧之前/之后有崩溃
        # （收尾、析构、atexit 里抛错），产物与账本是否一致不可知。
        if status == STEP_SUCCEEDED and outcome.child_exitcode not in (None, 0):
            status = STEP_FAILED
            fail_kind = "child_exit"
            fail_reason = (
                f"子进程申告成功但非零退出（exitcode={outcome.child_exitcode}）："
                "终帧不可信，不得提交成功终态（§6.2.1）"
            )
        await self._persist_event(plan, data)
        outcome.blocks_in = max(outcome.blocks_in, int(data.get("blocks_in") or 0))
        outcome.blocks_out = max(outcome.blocks_out, int(data.get("blocks_out") or 0))
        outcome.rows = max(outcome.rows, int(data.get("rows") or 0))
        outcome.bytes_out = max(outcome.bytes_out, int(data.get("bytes_out") or 0))
        outcome.elapsed_ms = int(data.get("elapsed_ms") or outcome.elapsed_ms)
        outcome.events += 1
        await self._commit_terminal(
            plan,
            outcome,
            status,
            fail_kind=fail_kind,
            fail_reason=fail_reason,
        )

    # -- 落库 ---------------------------------------------------------------- #
    async def _persist_event(
        self,
        plan: StepPlan,
        data: dict[str, Any],
        *,
        counters: dict[str, int] | None = None,
    ) -> None:
        """写一条 IPC 收据（+ 可选推进计数）。重复事件幂等丢弃，同序号不同内容是分叉。"""
        seq = int(data.get("event_seq") or 0)
        if seq <= 0:
            raise IpcDivergence(f"子进程事件缺 event_seq（step={plan.step_id}，keys={sorted(data)}）")
        payload_hash = jsonx.canonical_digest(data)
        result_json = {
            "type": "counter" if counters else "event",
            "epoch": plan.epoch,
            "blocks_in": (counters or {}).get("blocks_in", 0),
            "blocks_out": (counters or {}).get("blocks_out", 0),
            "rows": (counters or {}).get("rows", 0),
            "chunk_id": data.get("chunk_id"),
            "status": data.get("status"),
        }
        # D-115：把源侧上报的逐分区读取事实一并落进收据，供无数据预警聚合侧读取。
        # 为 `None`（批式源 / 旧子进程）时不写该键，保持旧收据形状不变。
        read_facts = data.get("read_facts")
        if read_facts is not None:
            result_json["read_facts"] = read_facts

        async def _write() -> None:
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    """
                    INSERT INTO dfc_ipc_receipt
                        (execution_id, step_id, epoch, event_seq, payload_hash, result_json)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (execution_id, step_id, epoch, event_seq) DO NOTHING
                    """,
                    (plan.execution_id, plan.step_id, plan.epoch, seq, payload_hash, Jsonb(result_json)),
                )
                if cur.rowcount == 0:
                    cur = await conn.execute(
                        """
                        SELECT payload_hash FROM dfc_ipc_receipt
                         WHERE execution_id=%s AND step_id=%s AND epoch=%s AND event_seq=%s
                        """,
                        (plan.execution_id, plan.step_id, plan.epoch, seq),
                    )
                    row = await cur.fetchone()
                    if row is not None and row["payload_hash"] != payload_hash:
                        raise IpcDivergence(
                            f"step {plan.step_id} 的 epoch={plan.epoch} event_seq={seq} 收到了两份不同内容"
                        )
                    return  # 重放帧：幂等丢弃
                if counters is None:
                    return
                cur = await conn.execute(
                    """
                    UPDATE dfc_exec_step
                       SET blocks_in = %s, blocks_out = %s, rows = %s, lag = %s, rev = rev + 1
                     WHERE execution_id = %s AND step_id = %s AND epoch = %s
                    """,
                    (
                        counters["blocks_in"],
                        counters["blocks_out"],
                        counters["rows"],
                        max(0, counters["blocks_in"] - counters["blocks_out"]),
                        plan.execution_id,
                        plan.step_id,
                        plan.epoch,
                    ),
                )
                if cur.rowcount == 0:
                    raise StaleEpoch(
                        f"step {plan.step_id} 的 epoch={plan.epoch} 已不是当前 epoch，拒收进度事件（§6.3）"
                    )

        await self._with_backpressure(_write, action="写 IPC 收据")

    async def _ensure_step(self, plan: StepPlan) -> int:
        """确保 step 行存在（调度器正常会建，但父进程要能自愈），返回库里的当前 epoch。"""

        async def _write() -> None:
            async with self.db.transaction() as conn:
                await conn.execute(
                    """
                    INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (execution_id, step_id) DO NOTHING
                    """,
                    (
                        plan.execution_id,
                        plan.step_id,
                        plan.name or plan.step_id,
                        STEP_PENDING,
                        plan.epoch,
                        plan.attempt,
                    ),
                )

        await self._with_backpressure(_write, action="确保 step 行存在")
        row = await self._with_backpressure(
            lambda: self.db.fetch_one(
                "SELECT epoch FROM dfc_exec_step WHERE execution_id=%s AND step_id=%s",
                (plan.execution_id, plan.step_id),
            ),
            action="读取 step epoch",
        )
        if row is None:
            raise SupervisorError(f"step 行不存在且无法创建：{plan.execution_id}/{plan.step_id}")
        epoch = int(row["epoch"])
        if epoch != int(plan.epoch):
            raise StaleEpoch(
                f"计划 epoch={plan.epoch} 与库内 epoch={epoch} 不一致，本次尝试不得开跑（§6.3）"
            )
        return epoch

    async def _set_nonterminal(self, plan: StepPlan, status: str) -> None:
        """非终态推进（leased/running）：epoch 不符直接视为被 fence。"""

        async def _write() -> None:
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    """
                    UPDATE dfc_exec_step
                       SET status = %s,
                           worker = %s,
                           owner_instance_id = %s,
                           attempt = %s,
                           started_at = CASE WHEN started_at IS NULL THEN %s
                                             ELSE started_at END,
                           rev = rev + 1
                     WHERE execution_id = %s AND step_id = %s AND epoch = %s
                    """,
                    (
                        status,
                        self.owner_instance_id,
                        self.owner_instance_id,
                        plan.attempt,
                        timeutil.now(),
                        plan.execution_id,
                        plan.step_id,
                        plan.epoch,
                    ),
                )
                if cur.rowcount == 0:
                    raise StaleEpoch(f"step {plan.step_id} 的 epoch={plan.epoch} 已被接管（§6.3）")

        await self._with_backpressure(_write, action=f"推进 step 状态为 {status}")

    async def _audit_step_failed(
        self,
        conn: Any,
        plan: StepPlan,
        *,
        fail_kind: str | None,
        reason: str | None,
    ) -> None:
        """给终态失败补一条审计（D-229），返回时步骤状态一定会照常提交。

        审计写库套在**保存点**里：它失败只回滚这条审计，不会连带回滚刚刚判定的
        failed 状态——「库里失败、审计也丢了」正是这一步要堵的洞。反过来「审计
        先提交、状态更新失败」会让审计撒谎，所以两条必须共享同一个事务。
        """
        summary = failed_audit_summary(fail_kind, reason)
        try:
            async with conn.transaction():
                await self.ports.audit.record(
                    None,
                    conn=conn,
                    account="",
                    name="",
                    role="system",
                    action=FAILED_AUDIT_ACTION,
                    target=f"{plan.execution_id}/{plan.step_id}",
                    result=self.ports.audit.RESULT_ERROR,
                    target_kind="step",
                    target_id=plan.step_id,
                    trace_id=plan.trace_id or None,
                    masked_summary=summary,
                )
        except Exception:  # noqa: BLE001 - 审计失败绝不回滚已判定的步骤状态
            log.exception(
                "写步骤失败审计失败（步骤状态照常提交）：execution=%s step=%s",
                plan.execution_id,
                plan.step_id,
            )

    async def _commit_terminal(
        self,
        plan: StepPlan,
        outcome: StepOutcome,
        status: str,
        *,
        fail_kind: str | None = None,
        fail_reason: str | None = None,
    ) -> None:
        """提交终态。这是 final flush 的最后一步：计数器已在之前写进库，此处一次提交。"""
        reason = fail_reason
        if status != STEP_SUCCEEDED and not reason:
            reason = fail_kind or "未知原因"

        async def _write() -> bool:
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    """
                    UPDATE dfc_exec_step
                       SET status = %s, blocks_in = %s, blocks_out = %s, rows = %s, lag = 0,
                           fail_reason = %s, finished_at = %s, cost_ms = %s, rev = rev + 1
                     WHERE execution_id = %s AND step_id = %s AND epoch = %s
                    """,
                    (
                        status,
                        outcome.blocks_in,
                        outcome.blocks_out,
                        outcome.rows,
                        reason,
                        timeutil.now(),
                        outcome.elapsed_ms,
                        plan.execution_id,
                        plan.step_id,
                        plan.epoch,
                    ),
                )
                changed = cur.rowcount > 0
                if changed and status == STEP_FAILED:
                    # 失败必须留下可查的审计（D-229）；与状态同事务，用保存点隔离。
                    await self._audit_step_failed(conn, plan, fail_kind=fail_kind, reason=reason)
                return changed

        try:
            changed = await self._with_backpressure(_write, action=f"提交 step 终态 {status}")
        except BackpressureTimeout as exc:
            log.error("提交终态失败（DB 不可用）：%s", exc)
            outcome.status = status
            outcome.fail_kind = fail_kind
            outcome.fail_reason = reason
            outcome.persisted = False
            return
        if not changed:
            log.warning(
                "终态提交被拒：step=%s epoch=%s 已过期（旧 epoch 上报必须丢弃，§6.3）",
                plan.step_id,
                plan.epoch,
            )
            outcome.stale_events += 1
            outcome.persisted = False
            outcome.status = STEP_LOST
            outcome.fail_reason = outcome.fail_reason or "旧 epoch 的终态被拒收"
            return
        await self._release_slot(plan)
        outcome.status = status
        outcome.fail_kind = fail_kind
        outcome.fail_reason = reason
        log.info(
            "step 终态：%s status=%s blocks_in=%s blocks_out=%s rows=%s",
            plan.step_id,
            status,
            outcome.blocks_in,
            outcome.blocks_out,
            outcome.rows,
        )

    async def _mark_lost_safe(self, plan: StepPlan, reason: str, outcome: StepOutcome) -> None:
        """记 lost 并写清 recovery_reason；DB 也不可用时只能如实标记未落库。"""
        outcome.status = STEP_LOST
        outcome.fail_reason = reason

        async def _write() -> None:
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    """
                    UPDATE dfc_exec_step
                       SET status = %s, fail_reason = %s, finished_at = %s,
                           blocks_in = %s, blocks_out = %s, rows = %s, rev = rev + 1
                     WHERE execution_id = %s AND step_id = %s AND epoch = %s
                    """,
                    (
                        STEP_LOST,
                        reason,
                        timeutil.now(),
                        outcome.blocks_in,
                        outcome.blocks_out,
                        outcome.rows,
                        plan.execution_id,
                        plan.step_id,
                        plan.epoch,
                    ),
                )
                if cur.rowcount == 0:
                    raise StaleEpoch(f"step {plan.step_id} 的 epoch={plan.epoch} 已被接管，不写 lost")
                await conn.execute(
                    "UPDATE dfc_execution SET recovery_reason = %s, rev = rev + 1 WHERE id = %s",
                    (reason, plan.execution_id),
                )

        try:
            await self._with_backpressure(_write, action="标记 step lost")
        except (BackpressureTimeout, StaleEpoch) as exc:
            log.error("标记 lost 失败：%s", exc)
            outcome.persisted = False
            return
        await self._release_slot(plan)

    async def _consume_control_intent(self, plan: StepPlan) -> None:
        """把 `dfc_execution.control_intent` 转成停止帧（架构 §6.4 合作式停止）。

        `control_intent` 只有写方（`dfc/services/exec/execution.py::stop_execution`），
        执行面此前没有任何读取方，导致「停止」请求永远不生效。这里在每个心跳周期读一次：
        命中 `stop` / `abort` 就向子进程发停止帧，由子进程在**下一个块边界**退出
        （已提交的块不回滚、sink 不撕半截），并沿 `STEP_CANCELLED` 收敛终态。

        A08：发帧的同时打开**有界排空窗口**并取一次冻结边界的快照——`cancelled` 只说明子
        进程退出了，不是停止的完成证明；排空进度与冻结事实由 `_observe_drain` 一路记下来，
        收尾时交给 finalize 的证据闸（`docs/impl/design-sync-20261205.md` A08）。
        """
        try:
            intent = await self.db.fetch_value(
                "SELECT control_intent FROM dfc_execution WHERE id = %s", (plan.execution_id,)
            )
        except Exception as exc:  # noqa: BLE001 - 读意图失败不该打断正在跑的 step
            log.warning("读取控制意图失败（execution=%s）：%s", plan.execution_id, exc)
            return
        if str(intent or "run") not in STOP_INTENTS or self._stop_sent:
            return
        self._stop_drain = await self._open_stop_drain(plan)
        self._stop_sent = await self.cancel_step(plan, reason=f"收到停止意图（control_intent={intent}）")
        if self._stop_sent:
            drain = self._stop_drain
            log.info(
                "停止意图已转成停止帧：execution=%s step=%s 冻结分区=%s/%s（本次 control_revision 上 %s）"
                " PREPARED=%s，进入有界排空 ≤%.0fs",
                plan.execution_id,
                plan.step_id,
                drain.frozen if drain is not None else 0,
                drain.partitions if drain is not None else 0,
                drain.at_revision if drain is not None else 0,
                drain.prepared if drain is not None else 0,
                self.stop_drain_seconds,
            )

    async def _open_stop_drain(self, plan: StepPlan) -> StopDrain | None:
        """取冻结边界快照并开一个有界排空窗口。

        读失败返回 ``None``：拿不到库内事实就不产生证据（收尾时 finalize 会自己重读库内事实
        推断），绝不把「读失败」当成「已冻结」。
        """
        try:
            row = await self.db.fetch_one(_STOP_DRAIN_SQL, (plan.execution_id,)) or {}
        except Exception as exc:  # noqa: BLE001 - 观察失败不挡停止意图下发
            log.warning("读取停止边界失败（execution=%s）：%s", plan.execution_id, exc)
            return None
        drain = StopDrain(deadline_seconds=self.stop_drain_seconds)
        drain.partitions = int(row.get("partitions") or 0)
        drain.frozen = int(row.get("frozen") or 0)
        drain.at_revision = int(row.get("at_revision") or 0)
        drain.prepared = int(row.get("prepared") or 0)
        drain.active_steps = int(row.get("active") or 0)
        return drain

    async def _observe_drain(self, plan: StepPlan, proc: Any, outcome: StepOutcome) -> None:
        """排空观察（A08）：每个心跳看一次边界内还剩多少；窗口有界，超时先隔离旧写者。

        设计 `数织云DFC架构设计.md:2026`「强制停止、排空超时或所有者丢失须先隔离旧写者，
        保留安全检查点、准备账、发布未知及目标写入未知事实；明确报告未完成排空，不宣称
        回滚或成功」——所以超时只终止子进程（fence 旧写者），证据里记 `timeout`，最终由
        finalize 落 `blocked_unknown`，绝不报 `stopped`。
        """
        drain = self._stop_drain
        if drain is None or drain.expired:
            return
        try:
            row = await self.db.fetch_one(_STOP_DRAIN_SQL, (plan.execution_id,)) or {}
        except Exception as exc:  # noqa: BLE001 - 观察失败不挡监管循环
            log.warning("排空观察失败（step=%s）：%s", plan.step_id, exc)
            return
        drain.observe(int(row.get("active") or 0), int(row.get("prepared") or 0))
        log.info(
            "停止排空观察：execution=%s step=%s 未终态=%s PREPARED=%s 冻结=%s/%s 用时=%.1fs/%.0fs",
            plan.execution_id,
            plan.step_id,
            drain.active_steps,
            drain.prepared_now,
            drain.frozen,
            drain.partitions,
            drain.elapsed(),
            self.stop_drain_seconds,
        )
        if drain.expired:
            log.warning(
                "排空窗口超时：execution=%s step=%s 仍有 %s 个 step 未终态——先隔离旧写者，"
                "该执行不得报 stopped",
                plan.execution_id,
                plan.step_id,
                drain.active_steps,
            )
            outcome.fail_kind = "drain_timeout"
            outcome.fail_reason = (
                f"排空窗口 {self.stop_drain_seconds:.0f}s 超时，"
                f"仍有 {drain.active_steps} 个 step 未终态"
            )
            self._terminate(proc)

    async def _heartbeat(self, plan: StepPlan) -> None:
        """心跳：续租 + 刷 step.lease_expire（§6.2.3 任务心跳 30s）。

        R14：刷 `lease_expire` 的条件 UPDATE 必须看 `rowcount`。落到 0 行说明库里的
        epoch 已经不是本代（被重派推进）或行被删——续租成功不代表这一步还归自己，
        这时必须抛 `StaleEpoch` 让父进程收手，而不是当作心跳"成功"继续写账本。
        """
        if not await self.renew_lease():
            raise LeaseLost(f"续租失败：{LEASE_ROLE}/{self.lease_scope} epoch={self.lease_epoch} 已失效")
        expire = timeutil.utcnow() + timedelta(seconds=self.lease_ttl)

        async def _write() -> bool:
            async with self.db.transaction() as conn:
                cur = await conn.execute(
                    """
                    UPDATE dfc_exec_step SET lease_expire = %s, rev = rev + 1
                     WHERE execution_id = %s AND step_id = %s AND epoch = %s
                    """,
                    (expire, plan.execution_id, plan.step_id, plan.epoch),
                )
                return cur.rowcount > 0

        if not await self._with_backpressure(_write, action="刷新 step 心跳"):
            raise StaleEpoch(
                f"step 心跳被 fence：{plan.execution_id}/{plan.step_id} epoch={plan.epoch} "
                f"已不是库里的当前代际（§6.3 旧代次不得续活）"
            )
        # 心跳刚证明了「本代仍归本实例」，store 副作用的核对可以沿用这个结论
        self._fence_valid_until = time.monotonic() + max(1.0, self.heartbeat_seconds)

    async def _ensure_heartbeat_seconds(self) -> None:
        if self.heartbeat_seconds:
            return
        value = await self.db.fetch_value("SELECT value FROM dfc_setting WHERE key = %s", ("heartbeat_task",))
        try:
            self.heartbeat_seconds = max(1.0, float(value))
        except (TypeError, ValueError):
            self.heartbeat_seconds = DEFAULT_HEARTBEAT_SECONDS

    async def _with_backpressure(self, fn: Callable[[], Any], *, action: str) -> Any:
        """DB 写失败的背压重试。

        这里**不继续读管道**：子进程写满管道后自己会在块边界停下，比主动丢块更安全
        （§6.4「DB 不可用先背压，不硬失败不丢块」）。超过 `backend_seconds` 才抛
        `BackpressureTimeout`，由调用方终止子进程并记 lost。
        """
        deadline = time.monotonic() + self.backend_seconds
        delay = 0.05
        while True:
            try:
                return await fn()
            except DB_UNAVAILABLE_ERRORS as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise BackpressureTimeout(f"{action}时数据库持续不可用（{self.backend_seconds:.0f}s）：{exc}") from exc
                log.warning("背压：%s 失败（%.2fs 后重试）：%s", action, delay, exc)
                await asyncio.sleep(min(delay, max(0.0, remaining)))
                delay = min(delay * 2, 1.0)
