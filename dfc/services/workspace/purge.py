"""业务空间删除墓碑的保留期清理（D-228 第 6 条）。

**为什么需要这一层。** `space.delete_workspace` 完成后把墓碑置 `state='completed'`，
墓碑是「这个空间曾经存在、由谁在什么时候删的」的唯一持久记录，必须留着给对账与
审计追溯；但它不是永久事实——`docs/impl/文档与实现差异.md` 的 D-228 第 6 条要求
「完成态墓碑按保留期清理」。本模块就做这一件事：只删**完成态且已过保留期**的行。

**为什么复用审计保留期键而不新增键。** 新增一个 `retention_tombstone_days` 要动
`dfc/services/setting.py` 的登记表、默认值、区间与前端设置页，等于给运维多一个必须
理解的旋钮；而在「空间已删、只剩一条对账记录」这个量级上，墓碑留着比审计日志更久
没有意义——审计日志本身就是墓碑删除的证据链。所以直接复用 `retention_audit_days`，
并把下限钉在 `RETENTION_FLOOR_DAYS`：合规要求「删除记录至少可追溯 90 天」，谁把
保留期配成 30 天也不能让墓碑提前消失。

**一律不动这些行：** `state` 为 `pending`（还在清理）、`blocked`（有阻塞待人工处理）、
`unknown`（冻结待对账）的墓碑，以及 `completed` 但 `completed_at` 为空的行——
`completed_at` 是保留期的唯一计时起点，没有它就无从判断「过期」，宁可不删。

**「过期」之外还有三道闸（D-228 第 1/6 条、D-05 §6.2）。** 表注释要求墓碑「必须留到
所有可恢复备份链过期、恢复保护验证过之后」（`dfc/store/schema/base.sql` 的
`dfc_workspace_tombstone` 表注释），验收项 W-SPACE-PURGE-RETENTION 也要求按**原
`operation_id`** 与独立恢复日志对账，而不是只看时间列：

* **恢复保护对账（本模块 `_reconcile`）。** 完成态墓碑必须能按
  `deletion_operation_id` 找到独立追加日志（Ed25519 JSONL journal）里同
  `operation_id` 的完成事件，且 `record_hash` 与墓碑/outbox 里落下的
  `recovery_journal_hash` 一致、字段（workspace_id/request_hash/event_id/
  workspace_revision/sequence）与 outbox 的 `confirmed` 行一致。日志里没有这条、
  摘要不同、outbox 没确认、引用格式不对——一律**拒绝清理并把墓碑冻结为
  `unknown`**，留给对账/人工，绝不「按时间删掉」。
* **未知态冻结（`unknown`）。** `state` 不是 `completed` 的墓碑一律不是候选；
  `unknown` 是冻结待对账态，既不算过期也不改回 `completed`。
* **备份链到期（`backup_protection.protection_evidence`）。** 只要还有创建于
  `completed_at` 之前、尚未 `released` 的可恢复备份链，或还有 `tombstone`/`audit`
  引用按着这条墓碑，就**保留**（不是冻结：等链释放后下一轮仍可清理）。读不到
  catalog 镜像 → 整轮拒绝。证据不足时只保留、不删，宁可多留一轮。

日志不可用/链校验失败时**整轮拒绝**且不改任何行：临时性故障（目录没挂上）不能被
当成「这些墓碑都坏了」而批量冻结。冻结只用于「日志可达、但对不上账」的确定不一致。

**审计。** 每次真的删了行才写一条审计（`action` = 「清理业务空间删除记录」），
`change_summary` 只放数量与被打掉的 `workspace_id` 列表（截断到 `AUDIT_ID_LIMIT` 个），
不放空间名、请求哈希等任何业务载荷。删 0 行不写审计：这条清理每小时跑一轮，
「无事发生」也落一行会把审计表按 24 行/天涨起来，而审计表自己的保留期正是本模块
读的那个键。

**多实例并发：不引入 advisory lock。** 两个副本同时到点也不会有问题——`DELETE` 本身
是原子的，第二个实例的 `RETURNING` 拿到空集，于是 `deleted=0`，按上面那条「删 0 行
不写审计」的口径也不会多记一条审计。`dfc/services/retention.py` 里那把
`pg_try_advisory_lock` 解决的是「同一行被两个实例各算一次保留期」，与这里「删一批
行」的语义不同，为一致性而加锁只会多一个失败模式（多副本下互相跳过）。
"""

from __future__ import annotations

import contextlib
import json
import logging
from datetime import datetime, timedelta
from typing import Any, AsyncIterator

from dfc.common import timeutil
from dfc.services.auth import audit as audit_service
from dfc.services.system import backup_catalog, backup_protection
from dfc.services.workspace import deletion_outbox, journal_service, scope

log = logging.getLogger(__name__)

#: 保留期复用的设置键（`dfc/services/setting.py` 的 `RETENTION_KEYS`，审计日志保留天数）。
RETENTION_KEY = "retention_audit_days"

#: 保留期下限（天）：合规要求删除记录至少可追溯 90 天，配置再小也不低于它。
RETENTION_FLOOR_DAYS = 90

#: 设置缺失/不可解析时使用的默认保留期（天）。与引导期种入的值
#: （`dfc/services/auth/bootstrap.py` 的 `retention_audit_days = "180"`）保持一致。
DEFAULT_RETENTION_DAYS = 180

#: 单轮最多删除的墓碑行数。一条墓碑一行、没有级联，200 行足够一小时一轮的吞吐，
#: 又不会让单条 `DELETE` 长时间持有行锁。
PURGE_BATCH_LIMIT = 200

#: 审计动作名（客户可读，不含内部字段名）。
PURGE_ACTION = "清理业务空间删除记录"

#: 审计里最多记下的 `workspace_id` 个数（其余只体现在数量里）。
AUDIT_ID_LIMIT = 10

#: 系统任务的审计主体。
PURGE_ACCOUNT = "tombstone-purge"
PURGE_NAME = "业务空间墓碑保留期清理"

_TABLE = "dfc_workspace_tombstone"

#: 「物理删除必须同时满足」的 SQL 谓词：完成态、有计时起点、已过保留期，且**恢复保护
#: 核验过**（`recovery_journaled_at` 非空）。集中在两处使用（计数与删除），避免口径漂移。
_EXPIRED_PREDICATE = (
    " state = 'completed' AND completed_at IS NOT NULL"
    " AND recovery_journaled_at IS NOT NULL AND completed_at < %s"
)

#: 完成事件在 outbox / 独立日志里的 id 后缀（与 `space._completed_event_id` 同一约定）。
_COMPLETED_EVENT_SUFFIX = ":completed"

#: 对账失败后的冻结态：`unknown` 在契约里就是「待对账/隔离」，不会被再次清理。
FREEZE_STATE = "unknown"
FREEZE_PHASE = "frozen"
FROZEN_SOURCE = "tombstone_purge"

#: 单条墓碑最多保留的冻结原因数（防止手工反复改库把 jsonb 撑大）。
FREEZE_REASON_LIMIT = 20

#: 备份链/catalog 读取失败时的阻塞原因码（整轮拒绝，不写任何行）。
REASON_CATALOG = "backup_catalog_unavailable"

#: 文件备份 catalog（§6.1 的 chain catalog）闸门的原因码与闭集错误码。
#: 与 `backup_protection`（PG 镜像）互补：镜像判「这一代是否还引用该空间」，
#: 这里判「部署里到底有没有在保留期内的可用恢复点」——HEAD 空/指向不存在的代/
#: 最新代已 released 都意味着没有可恢复备份链，此时不得物理删除墓碑。
CATALOG_ENV = "DFC_BACKUP_CATALOG_DIR"
REASON_GENERATION_MISSING = "backup_generation_missing"
REASON_GENERATION_EXPIRED = "backup_generation_expired"
REASON_CATALOG_UNREADABLE = "backup_catalog_unreadable"
ERR_PURGE_BACKUP_MISSING = "workspace.purge_backup_generation_missing"
ERR_PURGE_BACKUP_EXPIRED = "workspace.purge_backup_generation_expired"
ERR_PURGE_BACKUP_UNAVAILABLE = "workspace.purge_backup_catalog_unavailable"

#: 不删也不冻结的候选（备份链未到期等）：等条件变化后下一轮再看。
BLOCK = "block"
DELETE = "delete"
FREEZE = "freeze"
ABORT = "abort"


@contextlib.asynccontextmanager
async def _transaction(handle: Any) -> AsyncIterator[Any]:
    """拿到一个可执行语句的连接：`Database` 开新事务，已经是事务连接就直接用。

    与 `dfc/services/node/node.py::_transaction` 同形：`Database` 有 `fetch_one`
    快捷方法，psycopg 的事务连接只有 `execute` + 游标；这里按前者是否存在区分。
    `DELETE ... RETURNING` 需要读游标，所以调用方要的是连接而不是 `Database.execute`
    的行数。
    """
    if hasattr(handle, "fetch_one"):
        async with handle.transaction() as conn:
            yield conn
        return
    yield handle


def _clamp_days(days: int) -> int:
    return max(RETENTION_FLOOR_DAYS, int(days))


async def retention_days(db: Any, *, now: datetime | None = None) -> int:
    """读取墓碑保留期（天）：设置缺失或不可解析时用 180，且永不低于 90。

    刻意**不走** `setting.get_int`：那个函数在键行缺失时回落到登记默认值 90，
    而这里要的是「控制面还没配置就按 180 留」；同时它会因为「保留配置未就绪」
    抛 `setting.config_not_ready`——清理任务不该被一个读不懂的配置键整轮打断，
    降级到默认值并记一条 warning 更合适（下限 90 已经兜住合规要求）。

    `now` 只用于与调用方共用同一轮时间基准（保留天数本身与时刻无关），保留在
    签名里方便调用方统一传。
    """
    row = await scope.row(db, "SELECT value FROM dfc_setting WHERE key = %s", (RETENTION_KEY,))
    raw = str((row or {}).get("value") or "").strip()
    if not raw:
        log.warning("保留期设置 %s 缺失，墓碑清理按默认 %s 天执行", RETENTION_KEY, DEFAULT_RETENTION_DAYS)
        return _clamp_days(DEFAULT_RETENTION_DAYS)
    try:
        days = int(raw, 10)
    except (TypeError, ValueError):
        log.warning(
            "保留期设置 %s 不是整数（%r），墓碑清理按默认 %s 天执行",
            RETENTION_KEY,
            raw,
            DEFAULT_RETENTION_DAYS,
        )
        return _clamp_days(DEFAULT_RETENTION_DAYS)
    if days < RETENTION_FLOOR_DAYS:
        log.warning(
            "保留期设置 %s=%s 低于下限，墓碑清理按 %s 天执行",
            RETENTION_KEY,
            days,
            RETENTION_FLOOR_DAYS,
        )
    return _clamp_days(days)


async def _count_expired(conn: Any, cutoff: datetime) -> int:
    """数一轮里「够条件删」的墓碑总数（含本轮批大小之外的部分）。"""
    rows = await scope.rows(
        conn,
        f"SELECT count(*) AS total FROM {_TABLE} WHERE {_EXPIRED_PREDICATE}",
        (cutoff,),
    )
    if not rows:
        return 0
    return int(rows[0].get("total") or 0)


async def _candidates(conn: Any, cutoff: datetime, limit: int) -> list[dict[str, Any]]:
    """锁定本轮候选（过期、完成态、有恢复保护时间），最多 `limit` 条。

    `FOR UPDATE` 让对账/冻结/删除期间不会有并发改行；排序固定，保证多轮能向前推进。
    """
    return await scope.rows(
        conn,
        f"SELECT workspace_id, workspace_name, deletion_operation_id, request_hash,"
        f" requested_by, requested_at, workspace_revision, completed_at,"
        f" audit_snapshot, recovery_journal_ref, recovery_journal_hash,"
        f" recovery_journaled_at, blocked_reasons, revision, state"
        f" FROM {_TABLE} WHERE {_EXPIRED_PREDICATE}"
        f" ORDER BY completed_at, workspace_id LIMIT %s FOR UPDATE",
        (cutoff, limit),
    )


async def _freeze(conn: Any, row: dict[str, Any], *, code: str, detail: str, now: datetime) -> bool:
    """把对不上账的墓碑冻结为 `unknown`，返回是否真的改了行。

    只在仍为 `completed` 时改，避免把并发改成 blocked/unknown 的行覆盖掉；`blocked_reasons`
    是 JSON 数组，错误码用于后续对账脚本，message 留给人看。
    """
    existing = row.get("blocked_reasons") or []
    if isinstance(existing, str):
        try:
            existing = json.loads(existing)
        except ValueError:
            existing = []
    reasons = list(existing) if isinstance(existing, list) else []
    reasons.append(
        {
            "code": code,
            "message": detail,
            "at": now.isoformat(),
            "source": FROZEN_SOURCE,
        }
    )
    cursor = await conn.execute(
        f"UPDATE {_TABLE} SET state = %s, phase = %s, blocked_reasons = %s::jsonb,"
        f" revision = revision + 1, updated_at = %s"
        f" WHERE workspace_id = %s AND state = %s RETURNING workspace_id",
        (
            FREEZE_STATE,
            FREEZE_PHASE,
            json.dumps(reasons[-FREEZE_REASON_LIMIT:], ensure_ascii=False, default=str),
            now,
            str(row["workspace_id"]),
            "completed",
        ),
    )
    frozen = await cursor.fetchone()
    return frozen is not None


def _int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


async def _outbox_events(conn: Any, operation_id: str) -> list[dict[str, Any]]:
    """同一 `operation_id` 在 outbox 里的全部事件（blocked 与 completed）。"""
    return await scope.rows(
        conn,
        "SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        " event_type, state, journal_ref, journal_hash, journal_sequence, journaled_at"
        " FROM dfc_workspace_deletion_outbox WHERE operation_id = %s"
        " ORDER BY event_type, event_id",
        (operation_id,),
    )


async def _events_incomplete(
    journal: Any,
    events: list[dict[str, Any]],
    *,
    workspace_id: str,
    operation_id: str,
    request_hash: str,
    completed_event: str,
) -> str | None:
    """核对「事件齐全」：同一 operation 的非完成事件也必须确认且能在日志回读。

    删除流程可能先落 `workspace.deletion.blocked` 再落 completed；只核对完成事件
    会漏掉事件集不齐。完成事件由 `_reconcile` 按墓碑字段另行核对，这里跳过。
    """
    for event in events:
        event_id = str(event.get("event_id") or "")
        event_type = str(event.get("event_type") or "")
        if event_type == deletion_outbox.EVENT_COMPLETED or event_id == completed_event:
            continue
        if event_type != deletion_outbox.EVENT_BLOCKED:
            return f"outbox 出现未知事件类型 {event_type!r}（{event_id!r}）"
        if str(event.get("state") or "") != "confirmed":
            return f"outbox 事件 {event_id!r} 仍是 {event.get('state')!r}，事件集未确认完"
        if (
            not event.get("journal_ref")
            or not event.get("journal_hash")
            or event.get("journal_sequence") is None
            or event.get("journaled_at") is None
        ):
            return f"outbox 事件 {event_id!r} 缺少日志确认字段"
        if (
            str(event.get("workspace_id") or "") != workspace_id
            or str(event.get("operation_id") or "") != operation_id
            or str(event.get("request_hash") or "") != request_hash
        ):
            return f"outbox 事件 {event_id!r} 的身份字段与墓碑不一致"
        try:
            record = await journal.fetch(event_id)
        except journal_service.JournalIntegrityError as exc:
            return f"独立日志事件 {event_id!r} 校验失败：{exc}"
        if record is None:
            return f"独立日志缺少事件 {event_id!r}"
        if str(record.get("record_hash") or "") != str(event.get("journal_hash") or ""):
            return f"事件 {event_id!r} 的日志摘要与 outbox 不一致"
        if _int(record.get("sequence")) != _int(event.get("journal_sequence")):
            return f"事件 {event_id!r} 的日志 sequence 与 outbox 不一致"
        if (
            str(record.get("workspace_id") or "") != workspace_id
            or str(record.get("operation_id") or "") != operation_id
        ):
            return f"事件 {event_id!r} 的日志身份与墓碑不一致"
    return None


def _drift_chain_evidence(
    row: dict[str, Any],
    *,
    outbox_revision: int,
    tombstone_revision: int,
    operation_id: str,
    expected_event: str,
    expected_hash: str,
) -> str | None:
    """墓碑版本 ≠ 完成事件下一版时，按墓碑里落下的推进证据链核对。

    返回 `None` 表示证据齐全、可以继续清理；否则返回具体原因（调用方按冻结处理）。
    证据由 `deletion_outbox._assess_evidence` 在**锁内**生成、随收尾写进
    `audit_snapshot.deletion_evidence`（schema `DRIFT_EVIDENCE_SCHEMA`）；这里只核对
    它是否覆盖本次 operation/事件/版本，不重算、不假设 `head = frozen + 1`。
    """

    snapshot = row.get("audit_snapshot") or {}
    if isinstance(snapshot, str):
        try:
            snapshot = json.loads(snapshot)
        except ValueError:
            snapshot = {}
    evidence = snapshot.get("deletion_evidence") if isinstance(snapshot, dict) else None
    if not isinstance(evidence, dict):
        return "墓碑 workspace_revision 不是完成事件之后的下一版，且墓碑里没有推进证据链"
    if str(evidence.get("schema") or "") != deletion_outbox.DRIFT_EVIDENCE_SCHEMA:
        return "墓碑推进证据链 schema 不符，不能据此放行清理"
    if str(evidence.get("result") or "") != "attributable":
        return "墓碑推进证据链结论不是 attributable"
    for field, want in (
        ("operation_id", operation_id),
        ("event_id", expected_event),
        ("workspace_id", str(row.get("workspace_id") or "")),
    ):
        if str(evidence.get(field) or "") != want:
            return f"墓碑推进证据链 {field} 与墓碑不一致"
    if _int(evidence.get("frozen_revision")) != outbox_revision:
        return "墓碑推进证据链冻结版本与完成事件不一致"
    if _int(evidence.get("observed_head_revision")) != tombstone_revision - 1:
        return "墓碑推进证据链的 observed_head_revision 与墓碑版本对不上（不是下一版）"
    attribution = evidence.get("attribution") or {}
    if not isinstance(attribution, dict) or not attribution.get("ok") or attribution.get("blocking"):
        return "墓碑推进证据链的漂移归因未通过"
    journal_evidence = evidence.get("journal") or {}
    if (
        not isinstance(journal_evidence, dict)
        or str(journal_evidence.get("record_hash") or "") != expected_hash
    ):
        return "墓碑推进证据链的日志摘要与 recovery_journal_hash 不一致"
    return None


async def _reconcile(
    conn: Any,
    row: dict[str, Any],
    journal: Any,
    *,
    head: dict[str, Any] | None,
    now: datetime,
) -> dict[str, str]:
    """按 `operation_id` 把墓碑与独立恢复日志对账，返回处置决定。

    返回 `{action, code, detail}`：`delete` 表示证据齐全可删；`freeze` 表示确定不一致，
    墓碑要冻结；`abort` 表示日志中途不可用，整轮放弃且不删任何行。
    """
    workspace_id = str(row["workspace_id"])
    operation_id = str(row.get("deletion_operation_id") or "")
    if not operation_id:
        return {
            "action": FREEZE,
            "code": "operation_id_missing",
            "detail": "墓碑没有 deletion_operation_id，无法与恢复日志对账",
        }
    expected_event = operation_id + _COMPLETED_EVENT_SUFFIX
    ref = str(row.get("recovery_journal_ref") or "")
    if not ref:
        return {
            "action": FREEZE,
            "code": "journal_ref_missing",
            "detail": "墓碑没有 recovery_journal_ref，恢复保护未核验",
        }
    if "#" not in ref:
        return {
            "action": FREEZE,
            "code": "journal_ref_malformed",
            "detail": f"recovery_journal_ref 格式不对：{ref!r}",
        }
    if ref.rsplit("#", 1)[1] != expected_event:
        return {
            "action": FREEZE,
            "code": "journal_ref_mismatch",
            "detail": f"recovery_journal_ref 指向 {ref.rsplit('#', 1)[1]!r}，"
            f"与 operation_id 推出的 {expected_event!r} 不一致",
        }
    expected_hash = str(row.get("recovery_journal_hash") or "")
    if not expected_hash:
        return {
            "action": FREEZE,
            "code": "journal_hash_missing",
            "detail": "墓碑没有 recovery_journal_hash，无法核对记录摘要",
        }

    outbox = await scope.row(
        conn,
        "SELECT event_id, operation_id, workspace_id, workspace_revision, request_hash,"
        " state, journal_ref, journal_hash, journal_sequence, journaled_at"
        " FROM dfc_workspace_deletion_outbox WHERE event_id = %s AND event_type = %s",
        (expected_event, deletion_outbox.EVENT_COMPLETED),
    )
    if outbox is None:
        return {
            "action": FREEZE,
            "code": "outbox_missing",
            "detail": f"outbox 里没有 {expected_event!r} 的完成事件，无法证明日志确认已持久化",
        }
    if str(outbox.get("state") or "") != "confirmed":
        return {
            "action": FREEZE,
            "code": "outbox_unconfirmed",
            "detail": f"outbox 完成事件仍是 {outbox.get('state')!r}，日志确认未持久化",
        }
    for field, want in (
        ("operation_id", operation_id),
        ("workspace_id", workspace_id),
        ("request_hash", str(row.get("request_hash") or "")),
    ):
        if str(outbox.get(field) or "") != want:
            return {
                "action": FREEZE,
                "code": "outbox_mismatch",
                "detail": f"outbox {field} 与墓碑不一致",
            }
    if str(outbox.get("journal_hash") or "") != expected_hash:
        return {
            "action": FREEZE,
            "code": "outbox_mismatch",
            "detail": "outbox journal_hash 与墓碑 recovery_journal_hash 不一致",
        }
    if outbox.get("journal_sequence") is None or outbox.get("journaled_at") is None:
        return {
            "action": FREEZE,
            "code": "outbox_unconfirmed",
            "detail": "outbox 缺少 journal_sequence/journaled_at，确认不完整",
        }

    try:
        record = await journal.fetch(expected_event)
    except journal_service.JournalIntegrityError as exc:
        return {
            "action": FREEZE,
            "code": "journal_integrity",
            "detail": f"独立日志里 {expected_event!r} 的摘要/签名校验失败：{exc}",
        }
    except journal_service.JournalUnavailable as exc:
        return {
            "action": ABORT,
            "code": "journal_unavailable",
            "detail": f"独立日志中途不可用：{exc}",
        }
    if record is None:
        return {
            "action": FREEZE,
            "code": "journal_record_missing",
            "detail": f"独立日志里没有 operation_id={operation_id!r} 的完成记录 {expected_event!r}",
        }

    if str(record.get("event_type") or "") != deletion_outbox.EVENT_COMPLETED:
        return {
            "action": FREEZE,
            "code": "journal_event_type_mismatch",
            "detail": "日志记录的 event_type 不是完成事件",
        }
    for field, want in (
        ("operation_id", operation_id),
        ("workspace_id", workspace_id),
        ("request_hash", str(row.get("request_hash") or "")),
    ):
        if str(record.get(field) or "") != want:
            return {
                "action": FREEZE,
                "code": "journal_identity_mismatch",
                "detail": f"日志记录 {field} 与墓碑不一致",
            }
    if str(record.get("record_hash") or "") != expected_hash:
        return {
            "action": FREEZE,
            "code": "journal_digest_mismatch",
            "detail": "日志记录 record_hash 与墓碑/outbox 的摘要不一致",
        }
    record_sequence = _int(record.get("sequence"))
    outbox_sequence = _int(outbox.get("journal_sequence"))
    if record_sequence is None or record_sequence != outbox_sequence:
        return {
            "action": FREEZE,
            "code": "journal_sequence_mismatch",
            "detail": f"日志 sequence={record_sequence!r} 与 outbox={outbox_sequence!r} 不一致",
        }
    head_sequence = _int((head or {}).get("sequence"))
    if head_sequence is None:
        return {
            "action": FREEZE,
            "code": "journal_head_mismatch",
            "detail": "独立恢复日志 head 不可读，无法确认墓碑记录仍在当前链上",
        }
    if record_sequence > head_sequence:
        return {
            "action": FREEZE,
            "code": "journal_head_mismatch",
            "detail": f"日志 head sequence={head_sequence} 未覆盖墓碑记录 sequence={record_sequence}",
        }
    if record_sequence == head_sequence and str((head or {}).get("record_hash") or "") != expected_hash:
        return {
            "action": FREEZE,
            "code": "journal_head_mismatch",
            "detail": "日志 head 摘要与墓碑记录摘要不一致",
        }
    try:
        incomplete = await _events_incomplete(
            journal,
            await _outbox_events(conn, operation_id),
            workspace_id=workspace_id,
            operation_id=operation_id,
            request_hash=str(row.get("request_hash") or ""),
            completed_event=expected_event,
        )
    except journal_service.JournalUnavailable as exc:
        return {
            "action": ABORT,
            "code": "journal_unavailable",
            "detail": f"独立日志中途不可用：{exc}",
        }
    if incomplete is not None:
        return {
            "action": FREEZE,
            "code": "journal_events_incomplete",
            "detail": incomplete,
        }
    record_revision = _int(record.get("workspace_revision"))
    outbox_revision = _int(outbox.get("workspace_revision"))
    if record_revision is None or record_revision != outbox_revision:
        return {
            "action": FREEZE,
            "code": "journal_identity_mismatch",
            "detail": "日志 workspace_revision 与 outbox 不一致",
        }
    tombstone_revision = _int(row.get("workspace_revision"))
    if tombstone_revision != (outbox_revision + 1 if outbox_revision else None):
        drift = _drift_chain_evidence(
            row,
            outbox_revision=outbox_revision or 0,
            tombstone_revision=tombstone_revision or 0,
            operation_id=operation_id,
            expected_event=expected_event,
            expected_hash=expected_hash,
        )
        if drift is not None:
            return {
                "action": FREEZE,
                "code": "revision_drift_unproven",
                "detail": drift,
            }
    return {"action": DELETE, "code": "", "detail": ""}


def _note_blocked_reason(acc: list[dict[str, Any]], evidence: dict[str, Any]) -> None:
    """把本轮阻塞原因按 `(reason, code)` 去重累计，供调用方与报告说明「为什么没删」。"""
    entry = {
        "reason": str(evidence.get("reason") or ""),
        "code": str(evidence.get("code") or ""),
        "message": str(evidence.get("message") or ""),
    }
    for item in acc:
        if item["reason"] == entry["reason"] and item["code"] == entry["code"]:
            item["count"] = int(item.get("count") or 0) + 1
            return
    entry["count"] = 1
    acc.append(entry)


def _gate_refusal(reason: str, code: str, message: str) -> dict[str, Any]:
    """阻塞证据的公共形状（与 `backup_protection.protection_evidence` 对齐并多带闭集错误码）。"""
    return {"ok": False, "reason": reason, "code": code, "message": message, "blocking": []}


def catalog_gate(cutoff: datetime, *, root: Any = None) -> dict[str, Any] | None:
    """部署级备份代次闸门：最新可用代次缺失/过期 → 返回阻塞证据；`None` 表示通过。

    只在这个部署配了文件备份 catalog（`DFC_BACKUP_CATALOG_DIR` 或显式 `root`）时生效：
    没配 catalog 的部署没有代次清单，沿用 `backup_protection` 的镜像判定（它把「一张
    代都没有」当空真）。这是**有意的作用域**——设计要求的「墓碑不得早于所有可恢复
    备份链到期」只在真有备份链时才成立；对无 catalog 的部署硬性阻塞会把只依赖
    journal 证据的清理路径全部堵死，等于把「没有备份系统」判成「删除永远不可用」。

    判定口径（保守，宁可拒绝）：

    * catalog 读不出来 / HEAD 读不出来 → 拒绝 `workspace.purge_backup_catalog_unavailable`；
    * HEAD 为空，或 HEAD 指向的代不在 catalog 里 → 拒绝 `..._generation_missing`；
    * HEAD 指向的代不是 verified+usable（含已 released）→ 拒绝 `..._generation_expired`
      （没有可用恢复点 = 链已到期）；
    * 该代 `created_at` 早于本轮保留期分界 `cutoff` → 拒绝 `..._generation_expired`。
    """
    try:
        catalog_root = root if root is not None else backup_catalog.configured_dir()
    except Exception as exc:  # noqa: BLE001 —— 配置都读不出来就别删
        return _gate_refusal(
            REASON_CATALOG_UNREADABLE,
            ERR_PURGE_BACKUP_UNAVAILABLE,
            f"读取备份 catalog 配置失败：{exc}",
        )
    if catalog_root is None:
        return None
    try:
        catalog = backup_catalog.open_catalog(catalog_root)
        if catalog is None:
            return None
        head = catalog.head()
        if not head:
            return _gate_refusal(
                REASON_GENERATION_MISSING,
                ERR_PURGE_BACKUP_MISSING,
                f"备份 catalog {catalog_root} 没有可用代次（HEAD 为空）",
            )
        generation_id = str(head.get("generation_id") or "")
        items = {str(item.get("generation_id") or ""): item for item in catalog.list_generations()}
        current = items.get(generation_id)
        if current is None:
            return _gate_refusal(
                REASON_GENERATION_MISSING,
                ERR_PURGE_BACKUP_MISSING,
                f"HEAD 指向的备份代 {generation_id} 不在 catalog 里",
            )
        if not current.get("usable") or str(current.get("state") or "") != "verified":
            return _gate_refusal(
                REASON_GENERATION_EXPIRED,
                ERR_PURGE_BACKUP_EXPIRED,
                f"最新备份代 {generation_id} 不可用（state={current.get('state')}），没有可恢复的备份链",
            )
        created_at = timeutil.parse(current.get("created_at"))
    except Exception as exc:  # noqa: BLE001 —— 读不到就不能证明链还在保留期内
        log.exception("purge: 读取文件备份 catalog 失败，保留墓碑")
        return _gate_refusal(
            REASON_CATALOG_UNREADABLE,
            ERR_PURGE_BACKUP_UNAVAILABLE,
            f"读取备份 catalog {catalog_root} 失败：{exc}",
        )
    if created_at < cutoff:
        return _gate_refusal(
            REASON_GENERATION_EXPIRED,
            ERR_PURGE_BACKUP_EXPIRED,
            f"最新备份代 {generation_id} 创建于 {timeutil.fmt(created_at)}，"
            f"早于保留期分界 {timeutil.fmt(cutoff)}",
        )
    return None


async def _protection(
    conn: Any, row: dict[str, Any], *, cutoff: datetime
) -> dict[str, Any] | None:
    """检查备份链是否仍可能恢复这条墓碑；`None` 表示可以删。

    先过部署级代次闸门（`catalog_gate`，只在配了文件 catalog 时生效），再查 PG 镜像
    里的引用。用 savepoint 包住只读查询：catalog 镜像缺失/查询失败时回滚到 savepoint，
    返回阻塞证据，**保留**这条墓碑（不是冻结，链释放后下一轮仍可清理）。
    """
    gate = catalog_gate(cutoff)
    if gate is not None:
        return gate
    try:
        async with conn.transaction():
            evidence = await backup_protection.protection_evidence(
                conn,
                workspace_id=str(row["workspace_id"]),
                completed_at=row.get("completed_at"),
            )
    except Exception as exc:  # noqa: BLE001 —— 读不到证据就必须保留
        log.exception("purge: 读取备份链证据失败，保留 workspace=%s", row["workspace_id"])
        return {
            "ok": False,
            "reason": REASON_CATALOG,
            "message": f"读取备份链证据失败：{exc}",
            "blocking": [],
        }
    if evidence.get("ok"):
        return None
    return evidence


async def _delete_ids(conn: Any, workspace_ids: list[str], cutoff: datetime) -> list[str]:
    """按 workspace_id 删除仍满足谓词的行（事务内已锁，正常不会少删）。"""
    if not workspace_ids:
        return []
    cursor = await conn.execute(
        f"DELETE FROM {_TABLE} WHERE workspace_id = ANY(%s)"
        f" AND {_EXPIRED_PREDICATE} RETURNING workspace_id",
        (workspace_ids, cutoff),
    )
    rows = await cursor.fetchall()
    return [str(row["workspace_id"]) for row in rows if row.get("workspace_id")]


def _audit_target(deleted: int, workspace_ids: list[str]) -> str:
    shown = "、".join(workspace_ids[:AUDIT_ID_LIMIT])
    if deleted > len(workspace_ids[:AUDIT_ID_LIMIT]):
        return f"已清理 {deleted} 条完成态删除记录（含 {shown} 等）"
    return f"已清理 {deleted} 条完成态删除记录（{shown}）"


async def purge_completed_tombstones(
    db: Any, *, now: datetime | None = None, limit: int = PURGE_BATCH_LIMIT
) -> dict[str, Any]:
    """清理一轮过期墓碑。

    返回 `{scanned, deleted, retention_days, cutoff, frozen, blocked, round_refused,
    blocked_reasons, backup_gate_mode}`。

    * `scanned`：本轮「够条件进候选」的墓碑总数（可能大于 `deleted`，因为单轮只删一批，
      且证据不足的会被冻结/保留）；
    * `deleted`：本轮真正删掉的行数；
    * `frozen`：对账不一致、被冻结为 `unknown` 的行数；
    * `blocked`：备份链仍未到期/证据不可读而保留（未冻结）的行数；
    * `round_refused`：整轮拒绝原因（`journal_unavailable`/`journal_integrity`），非空时
      `deleted` 必为 0；
    * `blocked_reasons`：本轮阻塞原因（按 `reason`+`code` 去重，带计数），空表示没有阻塞；
    * `backup_gate_mode`：本轮用的是哪套备份证据 —— `catalog`（配了
      `DFC_BACKUP_CATALOG_DIR`，先过部署级代次闸门）或 `mirror`（没配，只用
      PG 镜像里「这一代是否还引用该空间」）。**这个字段是给 operator 看的**：它回答
      「这轮清理到底有没有核过恢复点」，不要把它当装饰；
    * `retention_days`：本轮实际使用的保留期（已按 90 天下限收敛）；
    * `cutoff`：本轮的分界时刻（ISO 8601，UTC 偏移），早于它的完成态墓碑视为过期。

    顺序是硬性的：先按 `operation_id` 与独立恢复日志对账（摘要/身份/outbox 确认），
    再核备份链是否仍可能恢复（部署级代次闸门 + PG 镜像引用），最后才允许物理删除；
    删除与审计在**同一事务**里。任何一步缺证据都只会保留或冻结，不会删。`limit` 小于
    1 时按 1 处理。
    """
    moment = now or timeutil.now()
    days = await retention_days(db, now=moment)
    cutoff = moment - timedelta(days=days)
    batch = max(1, int(limit))
    gate_mode = "catalog" if backup_catalog.configured_dir() is not None else "mirror"

    deleted_ids: list[str] = []
    frozen = 0
    blocked = 0
    blocked_reasons: list[dict[str, Any]] = []
    round_refused: str | None = None
    async with _transaction(db) as conn:
        scanned = await _count_expired(conn, cutoff)
        delete_ids: list[str] = []
        if scanned:
            journal = None
            head: dict[str, Any] | None = None
            try:
                journal = journal_service.service()
                await journal.verify_chain()
                head = await journal.head()
            except journal_service.JournalUnavailable as exc:
                round_refused = "journal_unavailable"
                log.warning("purge: 独立恢复日志不可用，本轮拒绝清理：%s", exc)
            except journal_service.JournalIntegrityError as exc:
                round_refused = "journal_integrity"
                log.error("purge: 独立恢复日志链校验失败，本轮拒绝清理：%s", exc)
            if round_refused is not None or journal is None:
                delete_ids = []
            else:
                for row in await _candidates(conn, cutoff, batch):
                    verdict = await _reconcile(conn, row, journal, head=head, now=moment)
                    action = verdict["action"]
                    if action == ABORT:
                        round_refused = verdict["code"]
                        log.warning(
                            "purge: 对账中途放弃本轮（%s），workspace=%s",
                            verdict["detail"],
                            row["workspace_id"],
                        )
                        delete_ids = []
                        break
                    if action == FREEZE:
                        if await _freeze(
                            conn,
                            row,
                            code=verdict["code"],
                            detail=verdict["detail"],
                            now=moment,
                        ):
                            frozen += 1
                        log.warning(
                            "purge: 冻结 workspace=%s（%s）：%s",
                            row["workspace_id"],
                            verdict["code"],
                            verdict["detail"],
                        )
                        continue
                    evidence = await _protection(conn, row, cutoff=cutoff)
                    if evidence is not None:
                        blocked += 1
                        _note_blocked_reason(blocked_reasons, evidence)
                        log.info(
                            "purge: 保留 workspace=%s，备份链证据不足（%s）",
                            row["workspace_id"],
                            evidence.get("reason"),
                        )
                        continue
                    delete_ids.append(str(row["workspace_id"]))
        if delete_ids:
            deleted_ids = await _delete_ids(conn, delete_ids, cutoff)
            if len(deleted_ids) != len(delete_ids):
                log.warning(
                    "purge: 计划删除 %d 行，实际删除 %d 行（并发改写？）",
                    len(delete_ids),
                    len(deleted_ids),
                )
        if deleted_ids:
            await audit_service.record(
                db,
                account=PURGE_ACCOUNT,
                name=PURGE_NAME,
                role="system",
                action=PURGE_ACTION,
                target=_audit_target(len(deleted_ids), deleted_ids),
                result=audit_service.RESULT_OK,
                target_kind="workspace",
                change_summary={
                    "deleted": len(deleted_ids),
                    "retention_days": days,
                    "workspace_ids": deleted_ids[:AUDIT_ID_LIMIT],
                    "frozen": frozen,
                    "blocked": blocked,
                },
                conn=conn,
            )

    return {
        "scanned": scanned,
        "deleted": len(deleted_ids),
        "retention_days": days,
        "cutoff": cutoff.isoformat(),
        "frozen": frozen,
        "blocked": blocked,
        "blocked_reasons": blocked_reasons,
        "backup_gate_mode": gate_mode,
        "round_refused": round_refused,
    }
