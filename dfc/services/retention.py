"""保留期清理（设计 §10.6）：按数据类别分批删除过期行。

六类数据各有独立保留天数（`dfc_setting` 的 `retention_*_days`），**每轮都重新读
配置**，所以改完设置下一轮就生效，不需要重启进程。

硬约束（设计 §10.6.1 / §10.6.3 / §10.6.4）：

1. 分批删除，批大小与批间停顿取自设置项 `gc_batch_rows` / `gc_batch_pause_ms`
   （默认每批 5000 行、批间 `sleep 0.05`），**每轮开头读一次并冻结**：运行中改设置
   下一轮生效，同一轮内不换节奏（契约 §9.16 `:1396`）。避免一条大 DELETE 长时间
   持锁；`DELETE ... WHERE ts < cutoff` 本身幂等，重跑不会多删。
2. `dfc_audit` 不可关闭，且**先归档再删**：归档写 `data/archive/<table>-YYYYMMDD.jsonl`
   （每行一条 JSON），导出失败就不删这一类（下一轮再试）。
3. 删 `dfc_execution` 必须**子 → 父**：`dfc_exec_step` / `dfc_exec_chunk` 等子表到
   `dfc_execution` 的外键是 `NO ACTION`，不走级联；并且只删 `finalized_at` 已到期、
   `recovery_state='ready'`、没有消费未确认行、没有被 `dfc_resource_version_pin`
   钉住的执行。
4. 单实例：`pg_try_advisory_lock` 拿不到锁就跳过本轮（多副本同时清理会互相抢行）。
5. 每轮写一条 `dfc_audit`（`action="retention.run"`，target 带每类删了多少行）；
   连续 3 轮失败写一条 P2 告警（`dfc_alert`，`level='warning'`）。
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, AsyncIterator

import psycopg
from dataclasses import dataclass

from dfc import config
from dfc.common import ids, timeutil
from dfc.services import setting as setting_service
from dfc.services.auth import audit as audit_service

log = logging.getLogger("dfc.services.retention")

#: 多副本选主用的 advisory lock key（'dfc_ret\0'，与迁移锁 0x6466635F6D696700 错开）
ADVISORY_LOCK_KEY = 0x6466635F72657400
#: 每批删除的行数（设计 §10.6.4）
BATCH_SIZE = 5_000
#: 批间停顿秒数：让出锁与 WAL，别的业务写入不必等一整批
BATCH_PAUSE_SECONDS = 0.05
#: 连续失败多少轮后发 P2 告警
ALERT_AFTER_FAILURES = 3


@dataclass(frozen=True)
class _GcBudget:
    """一轮清理冻结下来的批量参数（`gc_batch_rows` / `gc_batch_pause_ms`）。

    契约 §9.16（`:1396`）：清理调度变更「下一轮开始生效并冻结配置 revision，运行中
    周期沿用旧快照」。所以每轮开头读一次并冻结，本轮所有分批删除都用这一份值；
    运行中改设置只影响下一轮。
    """

    batch_size: int
    pause_seconds: float
    revision: int | None = None


async def _gc_budget(db) -> _GcBudget:
    """读一次 `gc_batch_rows` / `gc_batch_pause_ms`，读不到就退回内置默认值。

    这两个键是「如何清理」的运行参数，不是保留期本身：值坏了只该让本轮退回默认
    节奏，不该像保留期那样禁掉清理（那会把过期数据无限堆下去）。
    """
    try:
        batch_size = await setting_service.get_int(db, "gc_batch_rows")
        pause_ms = await setting_service.get_int(db, "gc_batch_pause_ms")
        revision = await setting_service.revision(db)
    except Exception:  # 库内数据损坏/未迁移：按内置默认节奏继续清理
        log.warning("清理批量设置不可读，本轮使用内置默认值", exc_info=True)
        return _GcBudget(BATCH_SIZE, BATCH_PAUSE_SECONDS)
    return _GcBudget(max(1, batch_size), max(0, pause_ms) / 1000.0, revision)
#: P2 告警等级（设计 §10.6.4：清理失败属于 P2）
ALERT_LEVEL = "warning"
ALERT_TYPE = "retention.failed"
#: 保留配置未就绪（缺键/非法值）的告警类型
ALERT_TYPE_CONFIG = "retention.config_not_ready"

#: 连续失败轮数（模块级计数器，任一轮成功即清零）。
#:
#: 审计 SYS11（`dfc/services/retention.py:473-481`）：原实现发完告警就 `_failed_passes = 0`，
#: 于是「连续失败」永远只显示 3，下一轮又从 1 开始数——既丢了真实连续轮数，也让「同一个
#: 故障一直在坏」看起来像「刚坏了一次」。现在计数器只增不减、成功才清零；告警按
#: ``ALERT_AFTER_FAILURES`` 的整数倍节流（3、6、9…），节流不再靠复位计数器实现。
_failed_passes = 0


class RetentionPassIncomplete(RuntimeError):
    """一轮清理里有类别失败，其余类别已照常完成。

    审计 SYS11（`:551-562`）：原实现把审计归档失败降级成 ``dfc_audit: 0`` 后继续往下走，
    这一轮于是「看起来成功」——``run_once`` 不累加失败轮数、不发 P2 告警、还照样写一条
    ``RESULT_OK`` 审计。归档失败必须可见（``run_once`` 的 docstring 本来就写着「任何表处理
    失败都会向上抛」），但也不该因为审计导出坏掉就停掉其余类别的清理，所以把失败汇总到
    轮末抛出：计数/告警/审计结果都按失败处理，别的类别该删的照删。

    ``counts`` 是失败前已完成的部分，``failures`` 是「类别键 → 异常」明细。
    """

    def __init__(self, counts: dict[str, int], failures: list[tuple[str, Exception]]) -> None:
        detail = "；".join(f"{key}: {type(exc).__name__}: {exc}" for key, exc in failures)
        super().__init__(f"保留期清理有 {len(failures)} 个类别失败（已完成的删除不回滚）：{detail}")
        self.counts = dict(counts)
        self.failures = list(failures)


# ---------------------------------------------------------------------------
# 单实例守卫
# ---------------------------------------------------------------------------
@contextlib.asynccontextmanager
async def _single_instance_guard(db) -> AsyncIterator[bool]:
    """用会话级 advisory lock 保证同一时刻只有一份清理在跑。

    `pg_try_advisory_lock` 是**会话级**的，必须跑在 autocommit 连接上：否则锁落在
    一个随事务提交/回滚结束的隐式事务里，等于没锁（``dfc/store/migrate.py`` 同理）。
    锁的持有者是这条池连接，借出期间不会归还池，因此整轮清理都在锁的保护下。
    """
    async with db.connection() as conn:
        await conn.set_autocommit(True)
        try:
            cursor = await conn.execute("SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
            row = await cursor.fetchone()
            acquired = bool(next(iter(row.values()))) if row else False
            try:
                yield acquired
            finally:
                if acquired:
                    try:
                        await conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
                    except psycopg.Error:  # 解锁失败让连接回收兜底，别掩盖主流程结果
                        log.warning("保留期清理的 advisory lock 释放失败", exc_info=True)
        finally:
            await conn.set_autocommit(False)


# ---------------------------------------------------------------------------
# 分批删除
# ---------------------------------------------------------------------------
async def _delete_batched(
    db, table: str, ts_column: str, cutoff: datetime, *, budget: _GcBudget
) -> int:
    """按 ctid 分批删 `<ts_column> < cutoff` 的行，返回删除行数。

    `table` / `ts_column` 只来自本模块的常量表，不含外部输入。迁移 0081 之后本函数
    服务的时刻列（`dfc_exec_log.ts`、`dfc_exec_chunk.created_at`、
    `dfc_login_attempt.ts`、`dfc_alert.ts`）全是 TIMESTAMPTZ，`cutoff` 必须是 aware
    `datetime`、比较直接下推到列（不再 `::timestamp` 去时区，否则窗口会错算 8 小时）。
    批大小与批间停顿取自本轮冻结的 `budget`（`gc_batch_rows` / `gc_batch_pause_ms`）。
    """
    sql = (
        f"DELETE FROM {table} WHERE ctid = ANY(ARRAY("
        f"SELECT ctid FROM {table}"
        f" WHERE {ts_column} < %s LIMIT {budget.batch_size}))"
    )
    total = 0
    while True:
        removed = await db.execute(sql, (cutoff,))
        total += removed
        if removed < budget.batch_size:
            return total
        await asyncio.sleep(budget.pause_seconds)


# ---------------------------------------------------------------------------
# 审计表：先归档再删
# ---------------------------------------------------------------------------
def _archive_path(table: str, now: datetime) -> Path:
    return config.DATA_DIR / "archive" / f"{table}-{now:%Y%m%d}.jsonl"


#: 审计归档列的**唯一清单**（A12 / P1）：必须与 `dfc/store/schema/base.sql` 的
#: `CREATE TABLE public.dfc_audit` 当前列一一对应。只 SELECT 旧十列会让新增的
#: `trace_id` / `workspace_id` / `target_kind` / `target_id` / 版本号 / 摘要 /
#: 原始输入帧随原行删除一起永久丢失。新增表列时必须同步改这里（缺列会在归档前
#: 直接失败，绝不「少归档几列再删」）。
AUDIT_ARCHIVE_COLUMNS: tuple[str, ...] = (
    "id",
    "ts",
    "user_id",
    "account",
    "name",
    "role",
    "action",
    "target",
    "result",
    "ip",
    "trace_id",
    "workspace_id",
    "target_kind",
    "target_id",
    "before_revision",
    "after_revision",
    "masked_summary",
    "change_summary",
    "input_frame",
)


class AuditArchiveError(RuntimeError):
    """归档不完整、落盘未确认或删除行数不符：调用方必须放弃本批删除。"""


def _archive_value(column: str, value: Any) -> Any:
    """把一列转成 JSONL 可无损还原的表示。

    - `ts` 统一成 `YYYY-MM-DD HH:MM:SS`，保持 JSONL 归档的历史形状（不把
      `datetime` 退化成 `str()` 的 `2026-01-01 10:00:00+08:00`）；
    - `bytea`（当前只有 `input_frame`）用 `{"encoding":"base64","data":...}`
      包一层：既避免 `default=str` 产生不可还原的 `"b'...'"`，也不额外增加
      顶层字段（归档行的键集合仍与表列一致）。
    """
    if column == "ts" and isinstance(value, datetime):
        return timeutil.fmt(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return {
            "encoding": "base64",
            "data": base64.b64encode(raw).decode("ascii"),
        }
    return value


def _archive_row(row: dict[str, Any]) -> dict[str, Any]:
    """按显式全列清单取一整行；缺列立即失败，调用方不会走到删除。"""
    missing = [column for column in AUDIT_ARCHIVE_COLUMNS if column not in row]
    if missing:
        raise AuditArchiveError(
            "审计归档缺列，拒绝删除："
            f"缺失 {', '.join(missing)}；"
            f"期望列 {', '.join(AUDIT_ARCHIVE_COLUMNS)}"
        )
    return {
        column: _archive_value(column, row[column])
        for column in AUDIT_ARCHIVE_COLUMNS
    }


def _append_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    """把一批审计行追加进 JSONL 归档，并确认**持久化落地**后才返回。

    确认顺序：写入 → `flush` → `os.fsync` → `stat` 字节数 → 回读文件尾部逐字节
    比对。任何一步失败都抛 `AuditArchiveError`，调用方据此保留原行（§10.6.3-3
    「导出失败则不删」）。只返回成功，不返回「大概写成功」。
    """
    if not rows:
        return
    payload = "".join(
        json.dumps(row, ensure_ascii=False, default=str) + "\n" for row in rows
    ).encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    # 追加前先确认旧文件以换行收尾：若上一次写到一半就失败，尾部是半行 JSON，
    # 这时再追加会让归档永久夹着一条坏行。宁可拒绝本轮删除，让人工核对归档。
    if path.exists() and path.stat().st_size:
        with path.open("rb") as handle:
            handle.seek(-1, os.SEEK_END)
            if handle.read() != b"\n":
                raise AuditArchiveError(
                    "审计归档尾部不是完整 JSONL 行，拒绝追加与删除，请人工核对归档文件"
                )
    with path.open("ab") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    size = path.stat().st_size
    if size < len(payload):  # 追加后文件不可能比本批字节还短
        raise AuditArchiveError(
            f"审计归档未完整落盘：文件 {size} 字节，本批 {len(payload)} 字节"
        )
    with path.open("rb") as handle:
        handle.seek(size - len(payload))
        if handle.read() != payload:
            raise AuditArchiveError("审计归档回读校验失败：文件尾部与本批内容不一致")


async def _archive_and_delete_audit(
    db, cutoff: datetime, *, now: datetime, budget: _GcBudget | None = None
) -> int:
    """归档 `dfc_audit` 的过期行，**确认落盘后**在显式事务里删除。

    迁移 0037（D-112）后 `dfc_audit.ts` 是 TIMESTAMPTZ，`cutoff` 必须是 `datetime`，
    比较直接下推到列上（不再 `::timestamp` 去掉时区）。

    A12（P1）要求归档完整当前事件，而不是旧十列：
    - SELECT 与归档都使用 `AUDIT_ARCHIVE_COLUMNS` 显式全列（不写 `SELECT *`，
      表结构变化时宁可缺列报错，也不静默多选/少选）；
    - 写盘由 `_append_jsonl` 完成 `fsync` + 回读校验，未确认就不进入删除；
    - DELETE 放在显式事务里，`rowcount` 与归档行数不符就抛错回滚，原行保留，
      下一轮重试。若归档成功而删除回滚，下一轮会重复归档同一行——这是刻意
      选择：宁可归档重复，也不可少归档后删除。

    `budget` 缺省时退回内置默认节奏：`run_once`/`_run_pass` 总会传入本轮冻结的那份，
    只有单测或人工修复直接调这个函数时才走默认值（仍然分批、仍然边删边睡）。
    """
    budget = budget or _GcBudget(BATCH_SIZE, BATCH_PAUSE_SECONDS)
    path = _archive_path("dfc_audit", now)
    sql_select = (
        f"SELECT {', '.join(AUDIT_ARCHIVE_COLUMNS)}"
        " FROM dfc_audit WHERE ts < %s ORDER BY id LIMIT %s"
    )
    total = 0
    while True:
        rows = await db.fetch_all(sql_select, (cutoff, budget.batch_size))
        if not rows:
            return total
        row_ids = [row["id"] for row in rows]
        archived = [_archive_row(row) for row in rows]
        # 归档必须确认持久化才允许删：异常在这里冒出去，这批行保持原样。
        _append_jsonl(path, archived)
        delete_sql = "DELETE FROM dfc_audit WHERE id = ANY(%s)"
        async with db.transaction() as conn:
            cursor = await conn.execute(delete_sql, (row_ids,))
            removed = cursor.rowcount
            if removed != len(row_ids):
                raise AuditArchiveError(
                    "审计归档行数与删除行数不一致："
                    f"已归档 {len(row_ids)} 行，实际删除 {removed} 行；"
                    "本批删除回滚，原行保留"
                )
        total += removed
        if len(rows) < budget.batch_size:
            return total
        await asyncio.sleep(budget.pause_seconds)


# ---------------------------------------------------------------------------
# 执行记录：先子后父 + 引用检查
# ---------------------------------------------------------------------------
#: 可删的执行：已 finalize 且到期、恢复态安全、没有未确认的消费/未发布产物、
#: 且没有被资源版本 pin 钉住（设计 §10.6.1「finalized 且无 consumer/recovery/
#: unknown/pins 后显式子→父删除」）。
_EXECUTION_CANDIDATE_PREDICATE = """e.finalized_at IS NOT NULL
   AND e.finalized_at < %s
   AND e.recovery_state = 'ready'
   AND NOT EXISTS (SELECT 1 FROM dfc_resource_version_pin p
                    WHERE p.pin_kind = 'execution' AND p.holder_id = e.id)
   AND NOT EXISTS (SELECT 1 FROM dfc_edge_chunk c
                    WHERE c.execution_id = e.id AND c.consumer_state <> 'ACKED')
   AND NOT EXISTS (SELECT 1 FROM dfc_transform_chunk t
                    WHERE t.execution_id = e.id AND t.state <> 'PUBLISHED')
   AND NOT EXISTS (SELECT 1 FROM dfc_transform_input i
                    WHERE i.execution_id = e.id AND i.state <> 'ACKED')
   AND NOT EXISTS (SELECT 1 FROM dfc_sink_effect s
                    WHERE s.execution_id = e.id AND s.state IN ('INTENT','BLOCKED_UNKNOWN'))
   AND NOT EXISTS (SELECT 1 FROM dfc_source_plan p2
                    JOIN dfc_source_partition pa ON pa.plan_id = p2.plan_id
                    JOIN dfc_source_chunk sc ON sc.plan_id = pa.plan_id
                                            AND sc.partition_id = pa.partition_id
                    WHERE p2.execution_id = e.id AND sc.state = 'PREPARED')"""

_EXECUTION_CANDIDATES_SQL = f"""
SELECT e.id FROM dfc_execution e
 WHERE {_EXECUTION_CANDIDATE_PREDICATE}
 ORDER BY e.finalized_at
 LIMIT %s
"""

#: 事务内重验（审计 SYS11 / `:368,372-376`）。候选是在事务外读的，到真正删子表之间
#: 状态可能已经变了（新落一条 `PREPARED` 块、被 pin 钉住、恢复态不再是 ready）；只按
#: 外面那份候选删，就会删掉「此刻已经不合格」的执行记录的子行。
#:
#: `FOR UPDATE` 锁的是父行本身：子表的外键插入要对父行取 `FOR KEY SHARE`，与
#: `FOR UPDATE` 冲突，所以并发写入的那条新引用会被挡到本事务结束——重验与删除之间
#: 不再有窗口。谓词与候选共用同一份 `_EXECUTION_CANDIDATE_PREDICATE`，免得两处漂移。
_EXECUTION_RELOCK_SQL = f"""
SELECT e.id FROM dfc_execution e
 WHERE {_EXECUTION_CANDIDATE_PREDICATE}
   AND e.id = ANY(%s)
 ORDER BY e.finalized_at
 FOR UPDATE
"""

#: 子表删除顺序（必须先清子再删父；`dfc_exec_log` 有自己的保留期，这里不动）
_CHILD_DELETE_SQL = (
    "DELETE FROM dfc_sink_effect WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_transform_chunk WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_transform_input WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_edge_chunk WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_edge_checkpoint WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_ipc_receipt WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_source_chunk WHERE (plan_id, partition_id) IN ("
    "SELECT plan_id, partition_id FROM dfc_source_partition WHERE plan_id IN ("
    "SELECT plan_id FROM dfc_source_plan WHERE execution_id = ANY(%s)))",
    "DELETE FROM dfc_source_partition WHERE plan_id IN ("
    "SELECT plan_id FROM dfc_source_plan WHERE execution_id = ANY(%s))",
    "DELETE FROM dfc_source_plan WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_exec_chunk WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_exec_step WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_stage_node_reservation WHERE execution_id = ANY(%s)",
    "DELETE FROM dfc_trigger_receipt WHERE execution_id = ANY(%s)",
)


async def _delete_expired_executions(
    db, cutoff: datetime, *, budget: _GcBudget
) -> int:
    """分批删到期执行：同一事务里先清子表再删父行，返回删掉的执行数。"""
    total = 0
    while True:
        rows = await db.fetch_all(_EXECUTION_CANDIDATES_SQL, (cutoff, budget.batch_size))
        if not rows:
            return total
        exec_ids = [row["id"] for row in rows]
        async with db.transaction() as conn:
            # 重验：只有此刻仍然满足全部删除条件、且被本事务锁住的父行才允许删子行。
            cursor = await conn.execute(_EXECUTION_RELOCK_SQL, (cutoff, exec_ids))
            locked = [row["id"] for row in await cursor.fetchall()]
            if len(locked) != len(exec_ids):
                log.info(
                    "执行记录候选在事务内重验后不再满足删除条件：候选 %s 条，通过 %s 条",
                    len(exec_ids),
                    len(locked),
                )
            if not locked:
                # 全部失效：本轮不再对这批做任何删除，交给下一轮重新选（避免空转）。
                if len(rows) < budget.batch_size:
                    return total
                await asyncio.sleep(budget.pause_seconds)
                continue
            for sql in _CHILD_DELETE_SQL:
                await conn.execute(sql, (locked,))
            cursor = await conn.execute(
                "DELETE FROM dfc_execution WHERE id = ANY(%s)", (locked,)
            )
            removed = cursor.rowcount
        total += removed
        if removed < len(exec_ids):
            log.info("执行记录删除被并发改动削减：计划 %s 条，删除 %s 条", len(exec_ids), removed)
        if len(rows) < budget.batch_size:
            return total
        await asyncio.sleep(budget.pause_seconds)


# ---------------------------------------------------------------------------
# 告警 / 审计
# ---------------------------------------------------------------------------
async def _raise_config_alert(db, problems: dict[str, str]) -> None:
    """保留配置未就绪时写一条 P2 告警（每轮一条，不按小时刷屏由调用方控制节流）。"""
    try:
        detail = "；".join(f"{key} {reason}" for key, reason in problems.items())
        await db.execute(
            "INSERT INTO dfc_alert ("
            " id, level, type, title, target, ts, status, scope,"
            " component, role, trace_id, safe_message"
            ") VALUES (%s, %s, %s, %s, %s, %s, 'open', 'platform', %s, %s, %s, %s)",
            (
                ids.new_id("alert"),
                ALERT_LEVEL,
                ALERT_TYPE_CONFIG,
                "保留配置未就绪，相关类别清理已暂停",
                "dfc-sched/retention",
                timeutil.utcnow(),
                "dfc-sched/retention",
                "scheduler",
                ids.new_id("trace"),
                f"缺失或非法的保留键：{detail}。请用受控迁移补齐或由 S 显式修正",
            ),
        )
    except Exception:
        log.exception("保留配置未就绪告警写入失败")


async def _raise_failure_alert(db, failures: int) -> None:
    """连续失败达到阈值写一条 P2 告警（`dfc_alert.level='warning'`）。

    平台级事件（保留期清理不属于任何业务空间），所以 `scope='platform'`、
    `workspace_id`/`flow_id`/`execution_id` 全空——迁移 0020 的
    `ck_alert_scope` 正是这么约束的。结构化列（§A.1.9）也必须给真值：
    `component`/`role`/`trace_id`/`safe_message` 缺失会让告警在运维页面上
    「看不见是谁发的」，而这正是清理失败时最需要的信息。
    """
    try:
        await db.execute(
            "INSERT INTO dfc_alert ("
            " id, level, type, title, target, ts, status, scope,"
            " component, role, trace_id, safe_message"
            ") VALUES (%s, %s, %s, %s, %s, %s, 'open', 'platform', %s, %s, %s, %s)",
            (
                ids.new_id("alert"),
                ALERT_LEVEL,
                ALERT_TYPE,
                f"保留期清理连续 {failures} 轮失败，历史数据未按策略清理",
                "dfc-sched/retention",
                timeutil.utcnow(),
                "dfc-sched/retention",
                "scheduler",
                ids.new_id("trace"),
                f"保留期清理连续 {failures} 轮失败，详见 dfc_exec_log 与审计日志",
            ),
        )
    except Exception:  # 告警写不进去不能再把原始失败吞掉
        log.exception("保留期清理失败告警写入失败")


def _summary_target(counts: dict[str, int]) -> str:
    if not counts:
        return "无过期数据"
    return "、".join(f"{table}={removed}" for table, removed in counts.items())


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------
async def run_once(
    db, *, actor: str = "retention", now: datetime | None = None
) -> dict[str, int]:
    """跑一轮保留期清理，返回「表名 → 删除行数」。

    拿不到 advisory lock（另一个副本在跑）时返回空字典并记一条 info。任何表处理
    失败都会向上抛：调用方据此计数，连续失败达阈值会发 P2 告警；已删的批不受影响
    （`DELETE ... WHERE ts < cutoff` 幂等）。
    """
    global _failed_passes
    moment = now or timeutil.now()
    async with _single_instance_guard(db) as acquired:
        if not acquired:
            log.info("另一实例正在执行保留期清理，本轮跳过")
            return {}
        try:
            counts = await _run_pass(db, moment)
        except Exception:
            _failed_passes += 1
            log.exception("保留期清理第 %s 轮连续失败", _failed_passes)
            if _failed_passes % ALERT_AFTER_FAILURES == 0:
                # 按阈值整数倍节流（3、6、9…），不再把计数器清零：清零会把「连续 30 轮
                # 都在失败」报成「连续 3 轮」，也丢掉真实连续轮数（审计 SYS11）。
                await _raise_failure_alert(db, _failed_passes)
            raise
    _failed_passes = 0
    await audit_service.record(
        db,
        account=actor,
        name=actor,
        role="system",
        action="retention.run",
        target=_summary_target(counts),
        result=audit_service.RESULT_OK,
    )
    log.info("保留期清理完成：%s", _summary_target(counts), extra={"counts": counts})
    return counts


async def _run_pass(db, moment: datetime) -> dict[str, int]:
    """按六类保留期逐表清理；`dfc_audit` 先归档再删。

    保留配置缺失或非法时**不猜默认值**：该类别本轮跳过并写一条告警，其余类别照常
    清理（契约 §9.16「运行时缺任一 PG 保留键或值非法，立即禁该类别清理并告警」）。
    """
    days, problems = await setting_service.retention_days(db)
    if problems:
        log.warning("保留配置未就绪，相关类别本轮暂停：%s", problems)
        await _raise_config_alert(db, problems)
    if not days:
        return {}

    # 本轮冻结的批量参数：运行中改 `gc_batch_rows`/`gc_batch_pause_ms`，下一轮才生效
    budget = await _gc_budget(db)
    log.debug(
        "本轮清理批量参数：每批 %s 行，批间暂停 %s 秒（配置版本 %s）",
        budget.batch_size,
        budget.pause_seconds,
        budget.revision,
    )

    def ready(key: str) -> bool:
        return key in days

    # 迁移 0081 之后这些表的时刻列都是 TIMESTAMPTZ（`dfc_audit.ts` 自 0037 起就是）：
    # cutoff 直接传 aware `datetime`，不能再传 `timeutil.fmt` 的墙钟串（会话时区
    # 固定 UTC，墙钟串会被当成 UTC，清理窗口整体早 8 小时、等于多删）。
    cutoffs = {
        key: moment - timedelta(days=value) for key, value in days.items()
    }
    counts: dict[str, int] = {}
    #: 本轮失败的类别（键 → 异常）；轮末统一抛出，见 `RetentionPassIncomplete`。
    failures: list[tuple[str, Exception]] = []

    # 1) 无外键依赖的三张流水表：直接按时间列分批删
    for key, table, ts_column in (
        ("retention_exec_log_days", "dfc_exec_log", "ts"),
        ("retention_alert_days", "dfc_alert", "ts"),
        ("retention_login_attempt_days", "dfc_login_attempt", "ts"),
    ):
        if not ready(key):
            continue
        counts[table] = await _delete_batched(
            db, table, ts_column, cutoffs[key], budget=budget
        )
        log.debug("保留期清理 %s 删除 %s 行", table, counts[table])

    # 2) 执行块：子表，可以独立于执行记录先删
    if ready("retention_exec_chunk_days"):
        counts["dfc_exec_chunk"] = await _delete_batched(
            db,
            "dfc_exec_chunk",
            "created_at",
            cutoffs["retention_exec_chunk_days"],
            budget=budget,
        )

    # 3) 审计表：先归档再删；归档失败则不删（下一轮重试），但**不能**把它记成 0 行静默
    #    通过（审计 SYS11）：失败留到轮末抛出，失败轮数与 P2 告警才看得见。
    if ready("retention_audit_days"):
        try:
            counts["dfc_audit"] = await _archive_and_delete_audit(
                db,
                moment - timedelta(days=days["retention_audit_days"]),
                now=moment,
                budget=budget,
            )
        except Exception as exc:
            log.warning("审计归档导出失败，本轮不删除 dfc_audit 过期行", exc_info=True)
            failures.append(("dfc_audit", exc))

    # 4) 执行记录：子 → 父显式删除，且只删无引用者
    if ready("retention_execution_days"):
        counts["dfc_execution"] = await _delete_expired_executions(
            db, cutoffs["retention_execution_days"], budget=budget
        )
    if failures:
        # 其余类别已经删完（幂等，下一轮不会重复删），这里只把失败如实报上去。
        raise RetentionPassIncomplete(counts, failures)
    return counts