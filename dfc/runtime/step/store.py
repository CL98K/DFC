"""执行面的 PG 写入（只写运行时表，且**只写摘要**）。

三条不可协商的边界（§10、§2.5）：

1. `dfc_exec_chunk` **只存摘要**（`payload_sha256` + 行数/字节），载荷走总线或
   目标库；库里绝不会出现 payload 列——所以这里的 INSERT 里没有 payload 字段。
2. 事务内禁止 NATS 与源库 IO：本模块每个函数都是「一条小事务、一次 PG 往返」，
   调用方必须在外部 IO（读源、写目标、发总线）**之外**调用它们。
3. 所有写都是幂等可重放的（块摘要 `ON CONFLICT DO UPDATE ... revision+1`，副作用
   收据 `ON CONFLICT DO NOTHING`），这样重派/重复消费不会造成状态漂移（§6.3）。

为什么不走 `dfc.services.*` 的 repository：§2.4 有两条硬约束——「worker 父进程通过
受限 repository 写元库」「step 子进程不导入元库 repository」。执行面直连 store 层
写运行表，正好满足这两条，也避免 runtime → services 的反向依赖。
"""

from __future__ import annotations

import logging
from typing import Any, Mapping, Sequence

from psycopg.types.json import Jsonb

from dfc.common import jsonx, timeutil
from dfc.common.ids import new_id
from dfc.runtime.connectors.base import ENCODING_VERSION

log = logging.getLogger(__name__)

#: 块状态（与 `dfc/services/exec/execution.py::CHUNK_STATES` 保持一致）
CHUNK_COMMITTED = "committed"
CHUNK_PRODUCING = "producing"
CHUNK_DISCARDED = "discarded"
#: `dfc_transform_chunk.state` / `dfc_source_chunk.state` 的两个值（prepare → publish
#: 两段式，§8.2.1）。**必须与迁移里的 CHECK 字面量一致（全大写）**：
#: `dfc/store/migrations/0009_runtime_ledger.sql` 写的是
#: `CHECK(state IN ('PREPARED','PUBLISHED'))`。此前这里是小写 `prepared`/`published`，
#: 因默认 `stage_payload=False` 而从未真跑过，一开就 `CheckViolation`。
STAGE_PREPARED = "PREPARED"
STAGE_PUBLISHED = "PUBLISHED"
#: 副作用收据状态：unknown 是对外结果不可判定，禁止自动盲重放（§6.3.5）
#: `dfc_sink_effect.state` 的取值，**必须与迁移里的 CHECK 字面量一致（全大写）**：
#: `dfc/store/migrations/0009_runtime_ledger.sql` 写的是
#: `CHECK(state IN ('INTENT','SUCCEEDED','KNOWN_FAILED','BLOCKED_UNKNOWN'))`。
#: 这里分四态而不是两态，因为 §6.3.5 要求「意图先落库、结果再落库、不可判定要显式停留」：
#: 只写「成功/失败」两态无法区分「根本没发出去」与「发出去了但不知道结果」。
EFFECT_INTENT = "INTENT"
EFFECT_SUCCEEDED = "SUCCEEDED"
EFFECT_KNOWN_FAILED = "KNOWN_FAILED"
EFFECT_BLOCKED_UNKNOWN = "BLOCKED_UNKNOWN"
#: 变换输入的第三种状态：零产出但**业务上已完成**（D-245）。
#: `dfc_transform_input.state` 的 CHECK 是 `PREPARING / COMPLETE / ACKED`
#: （`dfc/store/migrations/0009_runtime_ledger.sql`）。
STAGE_COMPLETE = "COMPLETE"
#: 「零产出完成事实」在 `dfc_transform_input.input_identity` 上的身份前缀。
#:
#: **故意不用** `dfc.transform_input.v1`：那个前缀是
#: `dfc/services/exec/resource_update.py::adopt_input` 的**资源清单绑定**身份
#: （`f"{TRANSFORM_INPUT_IDENTITY}:{manifest_sha256}"`，见 `plan.py`）。两者落同一张表
#: 却是两件不同的事实——一件是「这份资源清单被采用」，一件是「这个输入块变换后零产出、
#: 已完成」——共用一个前缀会让后者把前者当成同一个 `input_identity` 覆盖/冲突。
#: 设计 `数据源块切分设计.md:52` 只规定「冻结 `output_manifest=[]`、`output_count=0`
#: 及空清单规范摘要」，**没有规定这笔完成事实的身份键怎么构造**，这里取
#: 「父块集合的规范 JSON 摘要」：同一组父块重放恒得同一身份，天然幂等。
TRANSFORM_COMPLETION_IDENTITY = "dfc.transform_completion.v1"


def _json_or_empty(value: Any, empty: Any) -> Jsonb:
    return Jsonb(value if value is not None else empty)


def _remote_facade(db: Any) -> Any:
    """子进程侧的远端门面（`dfc.runtime.step.remote_store`）；本地 `Database` 返回 `None`。

    §2.2 / 附录 D.1 / §3.6.3：**子进程不连 PG**，所有持久化都经 IPC 请父进程代执行。
    远端门面与本地 `Database` 形状不同（一个按 op 走 IPC，一个直接执行 SQL），所以
    这里按 `is_remote_store` 标记分流；延迟导入避免本地路径（父进程、进程内测试）
    引入 worker 依赖。
    """
    if not getattr(db, "is_remote_store", False):
        return None
    from dfc.runtime.step import remote_store

    return remote_store


def _rpc_args(frame: dict[str, Any]) -> dict[str, Any]:
    """把当前函数的实参（局部变量快照）转成 RPC 关键字参数。"""
    return {key: value for key, value in frame.items() if key not in {"db", "facade"}}


async def record_chunk(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    chunk_id: str,
    kind: str,
    payload_sha256: str,
    rows: int,
    bytes_: int,
    attempt: int,
    epoch: int,
    trace_id: str,
    edge_id: str = "__source__",
    partition_id: str = "__single__",
    output_index: int | None = None,
    chunk_no: int | None = None,
    parent_chunk_ids: Sequence[str] = (),
    close_reason: str = "rows",
    status: str = CHUNK_COMMITTED,
    cost_ms: int | None = None,
    worker: str | None = None,
    encoding_version: str | None = None,
) -> None:
    """写一条块**摘要**（§9.5 chunks 形状、§10 只存摘要）。

    `revision` 用 `+1` 自增：契约要求同一个复合身份 (execution, edge, partition,
    chunk, attempt, epoch) 的 revision 单调，重放同一块时不能覆盖成更小的值。

    `encoding_version` 与 `record_transform_chunk` 同口径（架构
    `数织云DFC架构设计.md:3505`：「执行块展示账与变换恢复账都必须持久化非空编码版本」，
    迁移 0075 已加该列）：没传就落 `ENCODING_VERSION`，绝不写空串——空值在读侧等于
    「未记录编码」，会让 `dfc/services/exec/chunks.py` 按隔离处理。冲突重放时
    `COALESCE(dfc_exec_chunk.encoding_version, EXCLUDED.encoding_version)`：已经记下的
    版本不被改写（那是当时编码的事实），只有历史 NULL 才补上本次版本。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_chunk(db, **_rpc_args(locals()))
        return

    await db.execute(
        """
        INSERT INTO dfc_exec_chunk (
            execution_id, step_id, partition_id, chunk_id, edge_id, output_index,
            parent_chunk_ids, payload_sha256, revision, trace_id, chunk_no, kind,
            attempt, epoch, rows, bytes, status, close_reason, cost_ms, worker,
            encoding_version, created_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, 0, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s
        )
        ON CONFLICT (execution_id, step_id, edge_id, partition_id, chunk_id, attempt, epoch)
        DO UPDATE SET
            payload_sha256 = EXCLUDED.payload_sha256,
            rows = EXCLUDED.rows,
            bytes = EXCLUDED.bytes,
            status = EXCLUDED.status,
            close_reason = EXCLUDED.close_reason,
            cost_ms = EXCLUDED.cost_ms,
            encoding_version = COALESCE(
                dfc_exec_chunk.encoding_version, EXCLUDED.encoding_version
            ),
            revision = dfc_exec_chunk.revision + 1
        """,
        (
            execution_id,
            step_id,
            partition_id,
            chunk_id,
            edge_id,
            output_index,
            _json_or_empty(list(parent_chunk_ids), []),
            payload_sha256,
            trace_id,
            chunk_no,
            kind,
            attempt,
            epoch,
            int(rows),
            int(bytes_),
            status,
            close_reason,
            cost_ms,
            worker,
            encoding_version or ENCODING_VERSION,
            timeutil.now(),
        ),
    )


async def record_log(
    db: Any,
    *,
    execution_id: str,
    step_id: str | None,
    level: str,
    msg: str,
    trace_id: str = "",
) -> None:
    """执行日志（契约 §9.5 logs：只保留最近 50 条，由读取侧截断）。

    `dfc_exec_log.step_id` 是 NOT NULL，所以 step 级别的日志必须带 step_id；
    执行级日志用 `__flow__` 占位，避免为了写日志而放宽 DDL（DDL 不在我的写域）。

    `dfc_exec_log.workspace_id` 同样是 NOT NULL 且无默认值，归属不猜：给了
    `execution_id` 就按 `dfc_execution.workspace_id` 反查（与 `raise_alert` 同一取法）。
    反查不到说明执行行已被保留期清理，这行日志已经没有可读面，跳过而不是编一个空间；
    远端路径下 worker 自己查自己的库，所以不需要经 RPC 转发该字段。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_log(db, **_rpc_args(locals()))
        return

    workspace_id = await db.fetch_value(
        "SELECT workspace_id FROM dfc_execution WHERE id = %s", (execution_id,)
    )
    if not workspace_id:
        log.warning("执行 %s 的 workspace 已不可查，跳过一条 %s 级执行日志", execution_id, level)
        return
    await db.execute(
        """
        INSERT INTO dfc_exec_log (
            execution_id, step_id, ts, level, msg, trace_id, workspace_id
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (
            execution_id,
            step_id or "__flow__",
            timeutil.now(),
            level,
            msg,
            trace_id or "",
            workspace_id,
        ),
    )


#: 告警级别机器码（迁移 0020 `ck_alert_level_code` 只认这三个英文值，或旧中文展示值）。
#: 执行面一律写新码；`warn`/`error` 这类半截码会被 CHECK 拒绝。
ALERT_CRITICAL = "critical"
ALERT_WARNING = "warning"
ALERT_INFO = "info"
ALERT_LEVELS = (ALERT_CRITICAL, ALERT_WARNING, ALERT_INFO)


async def raise_alert(
    db: Any,
    *,
    level: str,
    type_: str,
    title: str,
    target: str | None = None,
    execution_id: str = "",
    step_id: str = "",
    epoch: int | None = None,
    trace_id: str = "",
    component: str = "dfc-worker",
    role: str = "worker",
    safe_message: str = "",
) -> str:
    """写一条告警（`type='source_not_found'` 见 §3.9 失败分类）。

    `dfc_alert.id` 是 text 且无默认值，必须自己生成；这里用 `alert-` 前缀的短 id。

    结构化列（§A.1.9 / §9.15）不是装饰：`scope` 决定这条告警谁能看见，
    `trace_id` 是串到执行链路的唯一线索，`component`/`role` 定位发出者。
    迁移 0020 为了兼容存量只能把它们建成可空（存量行没有这些信息，不补假值），
    所以**写入路径必须自己给真值**——否则列表里会出现「不知道谁发的」告警。

    归属判定不猜：给了 `execution_id` 就按 `dfc_execution.workspace_id` 反查，
    反查不到（例如执行已被保留期清理）就退回 `platform` 可见面，而不是编一个空间。
    """
    facade = _remote_facade(db)
    if facade is not None:
        return await facade.raise_alert(db, **_rpc_args(locals()))

    if level not in ALERT_LEVELS:
        raise ValueError(f"告警级别必须是 {ALERT_LEVELS} 之一，收到 {level!r}")

    workspace_id: str | None = None
    if execution_id:
        workspace_id = await db.fetch_value(
            "SELECT workspace_id FROM dfc_execution WHERE id = %s", (execution_id,)
        )
    scope = "workspace" if workspace_id else "platform"

    alert_id = new_id("alert")
    await db.execute(
        """
        INSERT INTO dfc_alert (
            id, level, type, title, target, ts, status, scope, workspace_id,
            execution_id, step_id, epoch, trace_id, component, role, safe_message
        ) VALUES (
            %s, %s, %s, %s, %s, %s, 'open', %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        """,
        (
            alert_id,
            level,
            type_,
            title,
            target,
            timeutil.utcnow(),
            scope,
            workspace_id,
            execution_id or None,
            step_id or None,
            epoch,
            trace_id,
            component,
            role,
            # safe_message 是不含客户值/宿主路径的一句话；调用方没给就用 title，
            # 因为本函数的所有调用点传的都是系统自述文案，不含业务数据。
            safe_message or title,
        ),
    )
    return alert_id


async def record_source_plan(db: Any, row: dict[str, Any], *, worker: str = "", epoch: int = 0) -> None:
    """登记源侧计划本体（`dfc_source_plan` + 该计划的 `dfc_source_partition` 行）。

    设计语义是「计划在真正读取前原子写定，随后只读」（`数据源块切分设计.md:19`），
    块行对 `(plan_id, partition_id)` 有外键，所以计划与分区必须一起落到库里。
    派工阶段（`placement.record_source_plan`）会先写一遍；执行阶段在写第一个块之前
    再幂等写一遍，保证任何跑到 `StepRunner` 的提取步骤都不会把块写成孤行
    （恢复、夹具直接造计划的路径也成立）。
    `row` 用 `SourcePlan.to_row()` 的形状：凭据已在 `to_row` 里剥掉。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_source_plan(db, **_rpc_args(locals()))
        return

    read_spec = dict(row.get("read_spec") or {})
    manifest = row.get("manifest")
    await db.execute(
        "INSERT INTO dfc_source_plan"
        " (execution_id, step_id, plan_id, source_identity, read_spec, source_version,"
        "  manifest, format_version, encoding_version, plan_hash, created_at)"
        " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
        " ON CONFLICT (execution_id, step_id) DO UPDATE SET"
        "  plan_id = EXCLUDED.plan_id,"
        "  source_identity = EXCLUDED.source_identity,"
        "  read_spec = EXCLUDED.read_spec,"
        "  source_version = EXCLUDED.source_version,"
        "  manifest = EXCLUDED.manifest,"
        "  format_version = EXCLUDED.format_version,"
        "  encoding_version = EXCLUDED.encoding_version,"
        "  plan_hash = EXCLUDED.plan_hash",
        (
            row["execution_id"],
            row["step_id"],
            row["plan_id"],
            Jsonb(dict(row.get("source_identity") or {})),
            Jsonb(read_spec),
            Jsonb(dict(row.get("source_version") or {})),
            Jsonb(manifest) if manifest is not None else None,
            row["format_version"],
            row["encoding_version"],
            row["plan_hash"],
            timeutil.utcnow(),
        ),
    )
    await _ensure_source_partition(
        db,
        plan_id=str(row["plan_id"]),
        partition_id=str(read_spec.get("partition_id") or "__single__"),
        anchor_spec={"read_spec": read_spec, "source_version": dict(row.get("source_version") or {})},
        owner_instance_id=worker,
        epoch=epoch,
    )


async def _ensure_source_partition(
    db: Any,
    *,
    plan_id: str,
    partition_id: str,
    anchor_spec: dict[str, Any],
    owner_instance_id: str,
    epoch: int,
) -> None:
    """兜底登记分区行：`dfc_source_chunk` 靠这条外键才能落库。

    分区行只在缺失时插入，`ON CONFLICT DO NOTHING` 保证不覆盖派工侧写定的锚点、
    租约与进度（`dfc_source_partition.read_position` 等）
    """
    await db.execute(
        """
        INSERT INTO dfc_source_partition (
            plan_id, partition_id, anchor_spec, committed_ordinal, owner_instance_id,
            lease_until, generation, epoch, updated_at
        ) VALUES (%s, %s, %s, -1, %s, %s, 1, %s, %s)
        ON CONFLICT (plan_id, partition_id) DO NOTHING
        """,
        (
            plan_id,
            partition_id,
            Jsonb(dict(anchor_spec or {})),
            owner_instance_id,
            timeutil.utcnow(),
            int(epoch),
            timeutil.utcnow(),
        ),
    )


async def record_source_chunk(
    db: Any,
    *,
    plan_id: str,
    partition_id: str,
    kind: str,
    seq_id: int,
    chunk_id: str,
    record_range: dict[str, Any],
    source_version: dict[str, Any],
    encoding_version: str,
    payload_sha256: str,
    payload_bytes: int,
    row_count: int,
    prepared_epoch: int,
    ordinal: int | None = None,
    eof_sequence: int | None = None,
    payload: bytes | None = None,
    rebuild_spec: dict[str, Any] | None = None,
    state: str = STAGE_PREPARED,
    broker_sequence: int | None = None,
) -> None:
    """源侧块暂存（`dfc_source_chunk`）：payload 可留可弃，摘要必须齐。

    这里是「prepare」半步：载荷最长留到 publish 成功，之后由保留策略清（§8.9）。
    表上有 4 个唯一索引（PK + chunk_id + ordinal + eof_sequence），所以重放同一块
    必须走 `ON CONFLICT DO NOTHING` 而不是 UPDATE——重放块的摘要不会变。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_source_chunk(db, **_rpc_args(locals()))
        return

    # 分区行必须先于块行存在：`dfc_source_chunk` 对 `(plan_id, partition_id)` 有外键
    # （`base.sql:3165` 的 `dfc_source_partition_pkey`）。正常链路由派工阶段随源计划一起
    # 登记（`record_source_plan`）；这里再兜底一次，任何写块路径（含恢复、
    # 直接造计划的夹具）都不能因为缺一行分区把已经读出来的块丢掉。
    await _ensure_source_partition(
        db,
        plan_id=plan_id,
        partition_id=partition_id,
        anchor_spec={"kind": kind},
        owner_instance_id="",
        epoch=int(prepared_epoch),
    )

    await db.execute(
        """
        INSERT INTO dfc_source_chunk (
            plan_id, partition_id, kind, seq_id, ordinal, eof_sequence, chunk_id,
            record_range, source_version, encoding_version, payload_sha256, payload_bytes,
            row_count, payload, rebuild_spec, state, prepared_epoch, broker_sequence, prepared_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT DO NOTHING
        """,
        (
            plan_id,
            partition_id,
            kind,
            int(seq_id),
            ordinal,
            eof_sequence,
            chunk_id,
            _json_or_empty(record_range, {}),
            _json_or_empty(source_version, {}),
            encoding_version,
            payload_sha256,
            int(payload_bytes),
            int(row_count),
            payload,
            _json_or_empty(rebuild_spec, {}),
            state,
            int(prepared_epoch),
            broker_sequence,
            timeutil.now(),
        ),
    )


async def confirm_source_chunk(
    db: Any,
    *,
    plan_id: str,
    partition_id: str,
    chunk_id: str,
    broker_sequence: int,
) -> bool:
    """把 `PREPARED` 行确认为 `PUBLISHED`：**只有拿到实际 PubAck 的序号才允许调**。

    发送链（`接口契约.md:1279`、`测试与验收.md:448` W-DECISION-BUS-WIRING）：

    1. `record_source_chunk(state=PREPARED)` 落库并拿到持久 ACK——此后块可重放；
    2. `bus.publish(...)` 拿到 broker 实际返回的序号（`PubAck.seq`）；
    3. 本函数把「已发布」写回 PG（`state='PUBLISHED'`、`broker_sequence`、`published_at`）；
    4. 连续确认前缀即 checkpoint（`source_publish_checkpoint`）。

    `WHERE state = 'PREPARED'` 让这一步幂等且**单调**：已确认的行不会被改小，重放同一
    `chunk_id` 不会把 `PUBLISHED` 打回中间态。返回 False 表示这一行不在 `PREPARED`
    （已经确认过，或根本没 prepare 过）——两种都意味着调用方不该把本次发布记成新的账。
    """
    facade = _remote_facade(db)
    if facade is not None:
        return bool(await facade.confirm_source_chunk(db, **_rpc_args(locals())))

    confirmed = await db.fetch_value(
        "UPDATE dfc_source_chunk"
        "   SET state = %s, broker_sequence = %s, published_at = %s"
        " WHERE plan_id = %s AND partition_id = %s AND chunk_id = %s AND state = %s"
        " RETURNING seq_id",
        (
            STAGE_PUBLISHED,
            int(broker_sequence),
            timeutil.now(),
            plan_id,
            partition_id,
            chunk_id,
            STAGE_PREPARED,
        ),
    )
    return confirmed is not None


async def source_chunk_state(
    db: Any,
    *,
    plan_id: str,
    partition_id: str,
    chunk_id: str,
) -> str | None:
    """某一块在源块账本里的状态（`PREPARED`/`PUBLISHED`）；没有这一行返回 `None`。

    `confirm_source_chunk` 返回 False 有两种含义（已经确认过 / 根本没 prepare 过），
    调用方要区分它们才能不把「重试时重复确认」误报成发布事实不一致（R13）。
    """
    facade = _remote_facade(db)
    if facade is not None:
        return await facade.source_chunk_state(db, **_rpc_args(locals()))

    value = await db.fetch_value(
        "SELECT state FROM dfc_source_chunk"
        " WHERE plan_id = %s AND partition_id = %s AND chunk_id = %s",
        (plan_id, partition_id, chunk_id),
    )
    return None if value is None else str(value)


async def source_publish_checkpoint(db: Any, *, plan_id: str) -> dict[str, Any]:
    """本计划的**连续确认前缀**（checkpoint）与仍未确认的块号（§8.9、A05）。

    「连续」是硬要求：块 3 已发布而块 2 没发布时，前缀只能是 1——否则拿前缀当恢复点时
    会跳过块 2，下游就会读到一段缺口的逻辑序列。EOF 单独判（它的 `seq_id` 恒为 0，
    和 DATA 的序号不共享空间）。

    返回 `{"confirmed_prefix": n, "confirmed": [...], "pending": [...], "eof_confirmed": bool}`：
    `confirmed_prefix` = DATA 中从 0 起连续 `PUBLISHED` 的块数。
    """
    facade = _remote_facade(db)
    if facade is not None:
        return await facade.source_publish_checkpoint(db, **_rpc_args(locals()))

    rows = await db.fetch_all(
        "SELECT kind, seq_id, state FROM dfc_source_chunk"
        " WHERE plan_id = %s ORDER BY kind, seq_id",
        (plan_id,),
    )
    prefix = 0
    pending: list[int] = []
    eof_confirmed = False
    for row in rows:
        kind = str(row["kind"])
        seq_id = int(row["seq_id"])
        published = str(row["state"]) == STAGE_PUBLISHED
        if kind == "EOF":
            eof_confirmed = published
            continue
        if not published:
            pending.append(seq_id)
            continue
        if seq_id == prefix:
            prefix += 1
    return {
        "confirmed_prefix": prefix,
        "confirmed": list(range(prefix)),
        "pending": pending,
        "eof_confirmed": eof_confirmed,
    }


async def read_frozen_inputs(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    after_partition: str = "",
    after_ordinal: int = -1,
    limit: int = 32,
    spool: bool = False,
) -> dict[str, Any]:
    """读本执行里上游步骤的冻结块（A05：transform/load 的**唯一**输入）。

    设计依据：`数据源块切分设计.md:19`（源计划在真正读取前原子写定、随后只读）、
    `:23`（每次动态封块再写定准确 range/固定 ordinal/载荷摘要，之后才能首次发布）、
    `数织云DFC架构设计.md:1727`（变换必须持久化输入处理账与完整输出清单，冻结后再发布）。

    语义里**没有**「上游拿不到就回源重读」这条退路：

    - 本执行没有上游源计划（纯 sink step）→ `upstream_step_id=None`，调用方按空输入处理；
    - 上游源计划存在却一块也没有 → 报错：宁可这一步失败，也不让源变化溜进本次批次；
    - 只认已发布（`state='PUBLISHED'`）的块与 EOF：`PREPARED` 的块还在等 PubAck，
      读走它等于绕过「首次发布之后才允许下游读」的边界（R12）；
    - 块要封口（存在 `kind='EOF'` 的结束标记）才算完整，未封口同样报错。

    `spool=True` 时块字节落 `spool/<execution_id>/<step_id>/<chunk_id>.bin`，帧里只带
    路径 + 摘要 + 长度（32K/64K 帧上限），由子进程 `read_spooled_payload` 校验后读回。
    """
    facade = _remote_facade(db)
    if facade is not None:
        # 注意：`_rpc_args(locals())` 会把本函数此刻的所有局部变量都当参数转发，
        # 所以 `remote_store` 的导入必须放在这次调用之后（否则会多传一个模块对象）。
        return await facade.read_frozen_inputs(db, **_rpc_args(locals()))

    plans = await db.fetch_all(
        "SELECT plan_id, step_id FROM dfc_source_plan"
        " WHERE execution_id = %s AND step_id <> %s ORDER BY step_id",
        (execution_id, step_id),
    )
    if not plans:
        return {
            "upstream_step_id": None,
            "plan_id": None,
            "chunks": [],
            "final": True,
            "sealed": False,
            "next_partition": after_partition,
            "next_ordinal": after_ordinal,
        }
    upstream_step_id = str(plans[0]["step_id"])
    plan_ids = sorted({str(row["plan_id"]) for row in plans})
    if len(plan_ids) > 1:
        raise ValueError(
            f"本执行有 {len(plan_ids)} 个上游源计划（{plan_ids}），"
            f"step {step_id} 无法确定唯一的上游冻结块（A05 待设计裁决）"
        )
    plan_id = plan_ids[0]

    # 只有 `PUBLISHED` 的块才算冻结输入：`PREPARED` 表示「已落库、还没拿到 PubAck」
    # （`confirm_source_chunk` 的发送链），此时下游读走它就等于绕过了「首次发布之后
    # 才允许下游读」的边界（R12）。EOF 同理——PREPARED 的 EOF 不能把上游判成封口。
    sealed = bool(
        await db.fetch_value(
            "SELECT 1 FROM dfc_source_chunk"
            " WHERE plan_id = %s AND kind = 'EOF' AND state = %s LIMIT 1",
            (plan_id, STAGE_PUBLISHED),
        )
    )
    rows = await db.fetch_all(
        "SELECT chunk_id, partition_id, kind, ordinal, record_range, source_version,"
        "       encoding_version, payload_sha256, payload_bytes, row_count, payload"
        "  FROM dfc_source_chunk"
        " WHERE plan_id = %s AND kind = 'DATA' AND state = %s"
        "   AND (partition_id, ordinal) > (%s, %s)"
        " ORDER BY partition_id, ordinal LIMIT %s",
        (plan_id, STAGE_PUBLISHED, after_partition, int(after_ordinal), int(limit)),
    )
    if not rows and after_ordinal < 0 and not sealed:
        raise ValueError(
            f"上游源计划 {plan_id}（step {upstream_step_id}）还没有冻结块；"
            f"本次执行不允许退回重新读源，也不允许带着非冻结块继续（A05）"
        )

    from dfc.runtime.step import remote_store  # 放在 facade 分支之后：见上面的 locals() 说明

    chunks: list[dict[str, Any]] = []
    for row in rows:
        chunk_id = str(row["chunk_id"])
        entry: dict[str, Any] = {
            "chunk_id": chunk_id,
            "partition_id": str(row["partition_id"]),
            "kind": str(row["kind"]),
            "ordinal": int(row["ordinal"]),
            "record_range": dict(row["record_range"] or {}),
            "source_version": dict(row["source_version"] or {}),
            "encoding_version": str(row["encoding_version"] or ""),
            "payload_sha256": str(row["payload_sha256"] or ""),
            "payload_bytes": int(row["payload_bytes"] or 0),
            "row_count": int(row["row_count"] or 0),
        }
        blob = bytes(row["payload"] or b"")
        if not blob:
            raise ValueError(
                f"上游冻结块 {chunk_id} 只有重建依据、没有载荷，transform 不能重放"
                f"（A05 待设计裁决：重建路径未实现）"
            )
        if spool:
            entry["payload_ref"] = remote_store.write_spooled_payload(
                {
                    "execution_id": execution_id,
                    "step_id": step_id,
                    "chunk_id": chunk_id,
                    "path": str(remote_store.spool_path(execution_id, step_id, chunk_id)),
                },
                blob,
            )
        else:
            entry["payload"] = blob
        chunks.append(entry)

    last = chunks[-1] if chunks else None
    return {
        "upstream_step_id": upstream_step_id,
        "plan_id": plan_id,
        "chunks": chunks,
        "final": len(rows) < int(limit),
        "sealed": sealed,
        "next_partition": last["partition_id"] if last else after_partition,
        "next_ordinal": last["ordinal"] if last else after_ordinal,
    }


async def _replay_output_index(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    output_chunk_id: str,
) -> int | None:
    """重放取已分配的输出序号。

    `dfc_transform_chunk` 的 `UNIQUE(execution_id, step_id, partition_id, output_chunk_id)`
    （`0009_runtime_ledger.sql:95`，**不含 attempt/epoch**）规定了「同一个输出块身份只许
    有一个序号」，所以重放必须先按身份取回原值。
    """
    value = await db.fetch_value(
        "SELECT output_index FROM dfc_transform_chunk"
        " WHERE execution_id = %s AND step_id = %s AND partition_id = %s AND output_chunk_id = %s"
        " ORDER BY attempt DESC, epoch DESC LIMIT 1",
        (execution_id, step_id, partition_id, output_chunk_id),
    )
    return None if value is None else int(value)


async def _next_output_index(
    db: Any, *, execution_id: str, step_id: str, partition_id: str
) -> int:
    """分区内下一个输出序号（`架构:3693`「output_index 在 step 输出分区内连续」）。"""
    value = await db.fetch_value(
        "SELECT COALESCE(MAX(output_index), -1) + 1 FROM dfc_transform_chunk"
        " WHERE execution_id = %s AND step_id = %s AND partition_id = %s",
        (execution_id, step_id, partition_id),
    )
    return 0 if value is None else int(value)


async def allocate_output_index(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    output_chunk_id: str,
) -> int:
    """输出序号的**持久**分配：重放取原值，新块取分区内下一个连续值（D-245）。

    互斥性来自调度面的既有保证——同一 step 同一时刻只有一个租约/一个子进程在写
    （`架构:1051`「一租约一子进程」、§6.2.4 的 fencing），所以「先查后插」不需要额外
    的锁；即便并发漏进来，`record_transform_chunk` 的 `ON CONFLICT DO NOTHING` 也不会
    让库变形，只是那一条产出会按设计被丢弃。
    """
    existing = await _replay_output_index(
        db,
        execution_id=execution_id,
        step_id=step_id,
        partition_id=partition_id,
        output_chunk_id=output_chunk_id,
    )
    if existing is not None:
        return existing
    return await _next_output_index(
        db, execution_id=execution_id, step_id=step_id, partition_id=partition_id
    )


async def record_transform_chunk(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    output_index: int,
    attempt: int,
    epoch: int,
    parent_chunk_ids: Sequence[str],
    output_kind: str,
    output_chunk_id: str,
    payload_sha256: str,
    payload_bytes: int,
    row_count: int,
    payload: bytes | None = None,
    state: str = STAGE_PREPARED,
    encoding_version: str | None = None,
    row_schema: Mapping[str, Any] | None = None,
) -> None:
    """变换产出块暂存（`dfc_transform_chunk`）：两块式 prepare/publish 的前半步。

    设计 `数织云DFC架构设计.md:1238`：执行块展示账与变换恢复账都必须持久化**非空**编码版本，
    读取侧据此解码，未知版本报 409 而不是猜。`encoding_version` 省略时取当前编码器版本。

    D-245 / `数织云DFC架构设计.md:3693`「output_index 在 step 输出分区内连续，重放绑定同一
    parent_chunk_ids 与稳定 output_chunk_id」：序号是**持久分配、可重放**的事实，所以落库值
    以库为准（重放取原值，新块取 `MAX+1`），入参 `output_index` 降级为「进程内游标提示」
    ——形参保留只为兼容既有 IPC 契约。根因：此前直接用 `StepRunner._output_index` 这个内存
    字典递增，重派后它从 0 重来，第二个输入块的产出就撞
    `PRIMARY KEY(execution_id, step_id, partition_id, output_index, attempt, epoch)`
    并被 `ON CONFLICT DO NOTHING` **静默丢弃**。

    `row_schema` 是封块时冻的行 schema 文档（§6.3.3 的 S，`RowSchema.document`）：
    `dfc-msgpack-rows-v1` 的行按冻结列序编码，没有它就无从校验，所以必须与字节一起落库
    （读侧 `dfc/services/exec/chunks.py` 用 `RowSchema.from_document` 还原后才解码）。
    省略则写 NULL —— 这只对「没有 schema 可写」的历史行成立，读侧对 NULL 一律隔离，
    不按样本或列名猜列序。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_transform_chunk(db, **_rpc_args(locals()))
        return

    # 只有真正的行 schema 文档才落库：传对象（`RowSchema`）不算，避免 JSON 里出现字符串
    # 化的「看起来像 schema」的东西。
    schema_value = None if row_schema is None else Jsonb(dict(row_schema))

    allocated = await allocate_output_index(
        db,
        execution_id=execution_id,
        step_id=step_id,
        partition_id=partition_id,
        output_chunk_id=output_chunk_id,
    )

    await db.execute(
        """
        INSERT INTO dfc_transform_chunk (
            execution_id, step_id, partition_id, output_index, attempt, epoch,
            parent_chunk_ids, output_kind, output_chunk_id, payload_sha256, payload_bytes,
            row_count, payload, state, created_at, encoding_version, row_schema
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
        """,
        (
            execution_id,
            step_id,
            partition_id,
            int(allocated),
            int(attempt),
            int(epoch),
            _json_or_empty(list(parent_chunk_ids), []),
            output_kind,
            output_chunk_id,
            payload_sha256,
            int(payload_bytes),
            int(row_count),
            payload,
            state,
            timeutil.now(),
            encoding_version or ENCODING_VERSION,
            schema_value,
        ),
    )


async def record_transform_completion(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    parent_chunk_ids: Sequence[str],
    attempt: int,
    epoch: int,
    trace_id: str = "",
) -> str:
    """零产出输入的**控制面完成事实**（D-245）：`dfc_transform_input` 的 COMPLETE 行。

    设计 `docs/design/数据源块切分设计.md:52`（逐字）：「`ZERO` 只是零输出的控制面完成事实
    名称，不是第三种外部 kind，也不是一条空 DATA……变换过滤全部行时冻结
    `output_manifest=[]`、`output_count=0` 及空清单规范摘要，并将输入行由 `PREPARING`
    原子置 `COMPLETE`……完成零输出不插入 source/transform/edge ZERO 行、不调用 publish、
    不伪造 PubAck/broker sequence，也不预留任何输出边 message/wire/payload 预算。」

    所以这里只写一行账：`output_manifest='[]'`、`output_count=0`、
    `manifest_sha256=canonical_digest([])`、`state='COMPLETE'`。**不插任何块的 ZERO 行、
    不发总线、不占 `output_index`。**

    身份键：`dfc.transform_completion.v1:<父块集合规范摘要>`。同一组父块重放恒得同一
    `input_identity`，配合 `ON CONFLICT DO NOTHING` 天然幂等。设计没有规定这笔完成事实的
    身份怎么构造（:52 只说「冻结清单 + 置 COMPLETE」），这是本实现的选择，已列入回报。

    `partition_id` 只为调用侧对称保留：`dfc_transform_input` **没有**这一列（`0009:68-76`），
    分区信息已经由 `parent_chunk_ids` 唯一确定，不重复存。

    返回落库使用的 `input_identity`（便于测试与日志对账）。
    """
    facade = _remote_facade(db)
    if facade is not None:
        return await facade.record_transform_completion(db, **_rpc_args(locals()))

    parents = list(parent_chunk_ids)
    empty_manifest: list[Any] = []
    identity = f"{TRANSFORM_COMPLETION_IDENTITY}:{jsonx.canonical_digest(parents)}"
    await db.execute(
        """
        INSERT INTO dfc_transform_input (
            execution_id, step_id, input_identity, parent_chunk_ids, output_manifest,
            output_count, manifest_sha256, state, attempt, epoch, trace_id
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (execution_id, step_id, input_identity) DO NOTHING
        """,
        (
            execution_id,
            step_id,
            identity,
            _json_or_empty(parents, []),
            Jsonb(empty_manifest),
            len(empty_manifest),
            jsonx.canonical_digest(empty_manifest),
            STAGE_COMPLETE,
            int(attempt),
            int(epoch),
            trace_id,
        ),
    )
    return identity


async def record_sink_effect(
    db: Any,
    *,
    execution_id: str,
    step_id: str,
    partition_id: str,
    chunk_id: str,
    payload_sha256: str,
    idempotency_key: str,
    state: str = EFFECT_SUCCEEDED,
    target_receipt: dict[str, Any] | None = None,
    attempt: int = 1,
    epoch: int = 0,
) -> None:
    """副作用收据（`dfc_sink_effect`）：块级幂等的唯一落点（§5、§6.3.5）。

    写成功之后才写这条；写结果不可判定时用 `state=EFFECT_BLOCKED_UNKNOWN`
    显式停留，绝不自动重放（§6.3.5 禁止盲重放）。
    """
    facade = _remote_facade(db)
    if facade is not None:
        await facade.record_sink_effect(db, **_rpc_args(locals()))
        return

    await db.execute(
        """
        INSERT INTO dfc_sink_effect (
            execution_id, step_id, partition_id, chunk_id, payload_sha256,
            idempotency_key, state, target_receipt, attempt, epoch, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (execution_id, step_id, partition_id, chunk_id) DO NOTHING
        """,
        (
            execution_id,
            step_id,
            partition_id,
            chunk_id,
            payload_sha256,
            idempotency_key,
            state,
            _json_or_empty(target_receipt, {}) if target_receipt is not None else None,
            int(attempt),
            int(epoch),
            timeutil.now(),
            # created_at 与 updated_at 复用同一个时刻，所以占位符写两遍（psycopg3 用
            # `%s` 位置绑定，不像 `$n` 能引用同一个序号）
            timeutil.now(),
        ),
    )