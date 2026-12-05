"""备份台账与备份就绪度（设计 §10.7、部署与运维 §6、契约 §9.13 `/readiness`）。

**这一层保护什么、不保护什么（诚实边界，务必先读）。**

设计把备份范围写成「全部保护对象」：PG 基础备份与连续 WAL 链、源 plan/partition/
chunk/payload、状态/草稿/版本/指针/pins、包/算子/FILE/table、配置，以及**独立的全部
所需密钥版本**（部署与运维 §6 表格）。本实现**只做 PG 的逻辑备份（`pg_dump -Fc`）**：

* 不备份密钥环（`DFC_SECRET_KEY` / `DFC_SECRET_KEY_OLD`）—— 恢复时密钥由 operator
  另行提供，缺失则密文不可解；
* 不备份对象存储 / 独立故障域副本 —— `--staging-dir`（默认 `<BASE_DIR>/data/backup`）
  与数据库在**同一台主机同一块盘**上，它不是独立故障域，宿主机整体丢失时备份随之
  丢失；异地副本必须由 operator 另做（rsync / 对象存储 / 磁带）；
* 不做连续 WAL 归档 —— 只有周期性 `pg_dump`，两次 dump 之间的提交只能靠
  「重做上一轮之后的业务输入」，不满足「连续恢复点」。

因此 **RPO 目标（≤15 分钟）是对全部保护对象而言的目标，当前实现未达成**；台账里的
`rpo_seconds` 是「本次备份与上一个成功恢复点的间隔」，它度量的是 PG 逻辑备份的
新鲜度，**不是**「故障可容忍的数据丢失上限」，也不构成 RPO 达成的证明。同理
`dfc_backup_drill.rto_seconds` 是**一次隔离库真实恢复的实测耗时**，不含发现、决策、
取回、在途对账、旧 writer 隔离与切流量（部署与运维 §6 的 RTO 定义含这些），所以它
是 RTO 的一个**下界片段**，不能当成「RTO ≤1 小时已达成」。

**台账 = 事实，不是承诺。** 表上的 CHECK（见 `0027_backup_ledger.sql`）钉住三件事：

1. `state='succeeded'` 时 `finished_at` / `size_bytes` / `checksum_sha256` /
   `artifact_ref` 全非空 —— 「成功」不可能没有产物；
2. `(state IN ('succeeded','failed')) = (finished_at IS NOT NULL)` —— 终态必须带完成
   时刻，非终态不得带；
3. `verified_ok = true` 时 `restored_tables` 与 `rto_seconds` 非空 —— 「演练通过」
   必须说得出恢复了几张表、花了多久。

**状态机（严格，不推断）。** `running → succeeded` 或 `running → failed`，终态不可
再改。`finish_run` / `fail_run` 对「同一终态的同内容重放」返回原行（幂等），对
「把 succeeded 改成 failed」「把 failed 改成 succeeded」「已经 succeeded 但 checksum
不同」一律抛 `BackupStateError`，不静默覆盖。`record_run` 用 `run_key` 做幂等键：
同一 key 重试不新建行（唯一索引兜底，并发两次 run 也只落一行）。

**`pg_restore --list` 的条目数不是还原验证。** `completed_tables` 只表示归档的目录
（TOC）能解析出多少张表，证明的是「文件头与目录完整」，不是「灌进库能跑」。
部署与运维 §6 原文：「pg_restore 列表/表数不等于还原验证，默认不 dropdb」。真正的
恢复验证只在 `dfc_backup_drill` 里，且必须建 `<db>_drill_<ts>` 隔离库、`pg_restore -d`
灌进去、比对 `dfc_schema_version` 与核心表行数，才允许 `verified_ok = true`。
"""

from __future__ import annotations

import contextlib
from datetime import datetime, timedelta
from typing import Any, AsyncIterator, Sequence

from dfc.common import ids, timeutil

#: 契约 §9.13 / 部署与运维 §6：RPO 目标 15 分钟（**对全部保护对象而言**，见模块头）
RPO_TARGET_SECONDS = 900
#: 契约 §9.13：RTO 目标 1 小时（含发现/取回/还原/校验/对账/切流量，本实现只覆盖还原片段）
RTO_TARGET_SECONDS = 3600
#: 部署与运维 §6：完整恢复链保留 ≥30 天
RETENTION_DAYS = 30

#: `dfc_backup_run.kind` 的封闭取值（与 0027 的 CHECK 一致）
KINDS = ("full", "incremental", "drill")
#: `dfc_backup_run.state` 的封闭取值
RUN_STATES = ("running", "succeeded", "failed", "unknown")
#: 终态：不可再改
TERMINAL_STATES = ("succeeded", "failed")
#: 契约 §4 的通用分页上限
MAX_LIST_SIZE = 200
DEFAULT_LIST_SIZE = 50


class BackupError(RuntimeError):
    """备份台账层的基础异常类型。"""


class BackupStateError(BackupError):
    """状态机冲突：终态不可改、事实与已有记录不符、非法迁移。"""


class BackupRunNotFound(BackupError):
    """指定的 run_id 不存在。"""

    def __init__(self, run_id: str) -> None:
        super().__init__(f"备份运行不存在：{run_id}")
        self.run_id = run_id


# --------------------------------------------------------------------------- #
# 适配层：`Database`（dict_row）与 psycopg 连接都能跑同一段 SQL
#
# 与 `dfc/services/node/identity.py::_fetch_one` 同口径，但这里额外把「非 dict_row
# 连接」返回的元组按 cursor.description 映射成 dict —— 状态机需要按列名取值，
# 不能依赖位置。
# --------------------------------------------------------------------------- #
def _row_dict(cursor: Any, row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    if isinstance(row, dict):
        return dict(row)
    names = [column.name for column in (getattr(cursor, "description", None) or ())]
    return dict(zip(names, row))


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    rows = await cursor.fetchall()
    return [item for item in (_row_dict(cursor, row) for row in rows) if item is not None]


async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        row = await handle.fetch_one(sql, params)
        return None if row is None else dict(row)
    cursor = await handle.execute(sql, params)
    return _row_dict(cursor, await cursor.fetchone())


@contextlib.asynccontextmanager
async def _transaction(handle: Any) -> AsyncIterator[Any]:
    """在 `Database` 或 psycopg 连接上开一个事务，产出可 `execute` 的连接。"""
    if not hasattr(handle, "transaction"):
        raise TypeError("备份台账需要一个 Database 或 psycopg 连接（需支持 transaction()）")
    async with handle.transaction() as conn:  # type: ignore[misc]
        yield conn


async def _fetch_one_tx(conn: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    cursor = await conn.execute(sql, params)
    return _row_dict(cursor, await cursor.fetchone())


# --------------------------------------------------------------------------- #
# 行 → 响应体（时间列一律 `timeutil.fmt`：驱动回 datetime，直接塞给 json.dumps 会 500）
# --------------------------------------------------------------------------- #
def _ts_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


def _as_aware(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timeutil.TZ)
    return None


def _run_out(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id"),
        "run_key": row.get("run_key"),
        "kind": row.get("kind"),
        "state": row.get("state"),
        "started_at": _ts_text(row.get("started_at")),
        "finished_at": _ts_text(row.get("finished_at")),
        "size_bytes": row.get("size_bytes"),
        "checksum_sha256": row.get("checksum_sha256"),
        "artifact_ref": row.get("artifact_ref"),
        "completed_tables": row.get("completed_tables"),
        "schema_version": row.get("schema_version"),
        "duration_ms": row.get("duration_ms"),
        "rpo_seconds": row.get("rpo_seconds"),
        "rpo_target_seconds": row.get("rpo_target_seconds"),
        "error_code": row.get("error_code"),
        "error_detail": row.get("error_detail"),
        "triggered_by": row.get("triggered_by"),
        "created_at": _ts_text(row.get("created_at")),
    }


def _drill_out(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id"),
        "run_id": row.get("run_id"),
        "planned_at": _ts_text(row.get("planned_at")),
        "started_at": _ts_text(row.get("started_at")),
        "finished_at": _ts_text(row.get("finished_at")),
        "restored_tables": row.get("restored_tables"),
        "verified_ok": row.get("verified_ok"),
        "verification_detail": row.get("verification_detail"),
        "rpo_seconds": row.get("rpo_seconds"),
        "rto_seconds": row.get("rto_seconds"),
        "approved_by": row.get("approved_by"),
        "created_at": _ts_text(row.get("created_at")),
    }


# --------------------------------------------------------------------------- #
# 写入：record_run / finish_run / fail_run
# --------------------------------------------------------------------------- #
async def record_run(
    handle: Any,
    *,
    kind: str,
    triggered_by: str,
    run_key: str | None = None,
    started_at: datetime | None = None,
    schema_version: int | None = None,
    rpo_seconds: int | None = None,
    rpo_target_seconds: int = RPO_TARGET_SECONDS,
    run_id: str | None = None,
) -> dict[str, Any]:
    """登记一次备份开始（`state='running'`），返回台账行。

    * `run_key`：幂等键。同 key 重放**返回已有行、不新建**（并发两次 run 也只落一行，
      由 `uq_backup_run_key` 兜底）。
    * `rpo_seconds`：不传则按「本行 started_at − 上一个成功恢复点 finished_at」现算；
      没有上一个成功点时为 `None`（**不填 0**：0 会被读成「零数据丢失」，那是假话）。
    """
    if kind not in KINDS:
        raise BackupError(f"非法备份类型：{kind}")
    if not triggered_by:
        raise BackupError("triggered_by 不能为空：备份必须说得出谁触发的")
    moment = started_at or timeutil.utcnow()
    if rpo_seconds is None:
        # 取原始 datetime（走适配层，兼容 Database 与 psycopg 连接）
        previous_at = await _previous_success_at(handle)
        if previous_at is not None:
            rpo_seconds = max(0, int((moment - previous_at).total_seconds()))
    row_id = run_id or ids.new_id("bkp_")

    async with _transaction(handle) as conn:
        if run_key is not None:
            cursor = await conn.execute(
                "INSERT INTO dfc_backup_run"
                " (id, run_key, kind, state, started_at, schema_version, rpo_seconds,"
                "  rpo_target_seconds, triggered_by, created_at)"
                " VALUES (%s,%s,%s,'running',%s,%s,%s,%s,%s,%s)"
                " ON CONFLICT (run_key) WHERE run_key IS NOT NULL DO NOTHING"
                " RETURNING *",
                (
                    row_id,
                    run_key,
                    kind,
                    moment,
                    schema_version,
                    rpo_seconds,
                    rpo_target_seconds,
                    triggered_by,
                    moment,
                ),
            )
            inserted = _row_dict(cursor, await cursor.fetchone())
            if inserted is not None:
                return _run_out(inserted)
            # 幂等命中：返回已有行（不覆盖它的事实）
            existing = await _fetch_one_tx(
                conn, "SELECT * FROM dfc_backup_run WHERE run_key = %s", (run_key,)
            )
            if existing is None:  # pragma: no cover - 唯一索引与查询不可能同时落空
                raise BackupError(f"幂等键 {run_key} 冲突但取不到已有行")
            return _run_out(existing)

        cursor = await conn.execute(
            "INSERT INTO dfc_backup_run"
            " (id, run_key, kind, state, started_at, schema_version, rpo_seconds,"
            "  rpo_target_seconds, triggered_by, created_at)"
            " VALUES (%s,NULL,%s,'running',%s,%s,%s,%s,%s,%s)"
            " RETURNING *",
            (
                row_id,
                kind,
                moment,
                schema_version,
                rpo_seconds,
                rpo_target_seconds,
                triggered_by,
                moment,
            ),
        )
        inserted = _row_dict(cursor, await cursor.fetchone())
    assert inserted is not None
    return _run_out(inserted)


async def _previous_success_at(handle: Any) -> datetime | None:
    row = await _fetch_one(
        handle,
        "SELECT finished_at FROM dfc_backup_run WHERE state = 'succeeded'"
        " ORDER BY finished_at DESC LIMIT 1",
    )
    return _as_aware(row.get("finished_at")) if row else None


async def _load_for_update(conn: Any, run_id: str) -> dict[str, Any]:
    row = await _fetch_one_tx(conn, "SELECT * FROM dfc_backup_run WHERE id = %s FOR UPDATE", (run_id,))
    if row is None:
        raise BackupRunNotFound(run_id)
    return row


async def finish_run(
    handle: Any,
    run_id: str,
    *,
    size_bytes: int,
    checksum_sha256: str,
    artifact_ref: str,
    completed_tables: int | None = None,
    schema_version: int | None = None,
    duration_ms: int | None = None,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """`running → succeeded`。终态不可改；同内容重放幂等返回原行。

    四个产物事实（大小 / checksum / 引用 / 完成时刻）缺一不可 —— 库里的 CHECK 也会
    再挡一次，这里先挡是为了给出说得清的错误而不是 23514。
    """
    if not checksum_sha256:
        raise BackupError("checksum_sha256 为空：成功必须有可校验的产物")
    if not artifact_ref:
        raise BackupError("artifact_ref 为空：成功必须有产物引用")
    if size_bytes is None or int(size_bytes) < 0:
        raise BackupError("size_bytes 非法：成功必须有非负的产物大小")
    moment = finished_at or timeutil.utcnow()

    async with _transaction(handle) as conn:
        row = await _load_for_update(conn, run_id)
        state = row["state"]
        if state == "succeeded":
            # 幂等重放：同一份产物重复结算不报错；换了产物就是改历史，必须拒绝
            if row.get("checksum_sha256") != checksum_sha256 or row.get("artifact_ref") != artifact_ref:
                raise BackupStateError(
                    f"备份 {run_id} 已成功且产物不同（checksum/artifact_ref 与已有记录不符），拒绝改写"
                )
            return _run_out(row)
        if state == "failed":
            raise BackupStateError(f"备份 {run_id} 已是失败终态，不能改成成功")
        if state != "running":
            raise BackupStateError(f"备份 {run_id} 当前状态 {state} 不能结算为成功")
        cursor = await conn.execute(
            "UPDATE dfc_backup_run SET state = 'succeeded', finished_at = %s,"
            " size_bytes = %s, checksum_sha256 = %s, artifact_ref = %s,"
            " completed_tables = COALESCE(%s, completed_tables),"
            " schema_version = COALESCE(%s, schema_version),"
            " duration_ms = COALESCE(%s, EXTRACT(EPOCH FROM (%s::timestamptz - started_at)) * 1000)"
            " WHERE id = %s AND state = 'running'"
            " RETURNING *",
            (
                moment,
                int(size_bytes),
                checksum_sha256,
                artifact_ref,
                completed_tables,
                schema_version,
                duration_ms,
                moment,
                run_id,
            ),
        )
        updated = _row_dict(cursor, await cursor.fetchone())
        if updated is None:  # pragma: no cover - 行已 FOR UPDATE 锁定
            raise BackupStateError(f"备份 {run_id} 结算时状态被并发改动")
    return _run_out(updated)


async def fail_run(
    handle: Any,
    run_id: str,
    *,
    error_code: str,
    error_detail: str | None = None,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """`running → failed`。已成功不可改；同 error_code 重放幂等。"""
    if not error_code:
        raise BackupError("error_code 为空：失败必须说得出原因")
    moment = finished_at or timeutil.utcnow()

    async with _transaction(handle) as conn:
        row = await _load_for_update(conn, run_id)
        state = row["state"]
        if state == "succeeded":
            raise BackupStateError(f"备份 {run_id} 已成功，不能改写成失败")
        if state == "failed":
            if row.get("error_code") != error_code:
                raise BackupStateError(
                    f"备份 {run_id} 已是失败终态（{row.get('error_code')}），拒绝改写成 {error_code}"
                )
            return _run_out(row)
        if state != "running":
            raise BackupStateError(f"备份 {run_id} 当前状态 {state} 不能结算为失败")
        cursor = await conn.execute(
            "UPDATE dfc_backup_run SET state = 'failed', finished_at = %s,"
            " error_code = %s, error_detail = %s,"
            " duration_ms = COALESCE(duration_ms, EXTRACT(EPOCH FROM (%s::timestamptz - started_at)) * 1000)"
            " WHERE id = %s AND state = 'running'"
            " RETURNING *",
            (moment, error_code, error_detail, moment, run_id),
        )
        updated = _row_dict(cursor, await cursor.fetchone())
        if updated is None:  # pragma: no cover - 行已 FOR UPDATE 锁定
            raise BackupStateError(f"备份 {run_id} 结算时状态被并发改动")
    return _run_out(updated)


# --------------------------------------------------------------------------- #
# 读取：latest_success / list_runs / latest_drill
# --------------------------------------------------------------------------- #
async def latest_success(handle: Any) -> dict[str, Any] | None:
    """最近一次成功的备份行；从未成功过则 `None`（不编造）。"""
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_backup_run WHERE state = 'succeeded'"
        " ORDER BY finished_at DESC, id DESC LIMIT 1",
    )
    return None if row is None else _run_out(row)


async def latest_run(handle: Any) -> dict[str, Any] | None:
    """最近一次备份执行（任意状态），用于判断「最近一次是否失败」。"""
    row = await _fetch_one(
        handle, "SELECT * FROM dfc_backup_run ORDER BY started_at DESC, id DESC LIMIT 1"
    )
    return None if row is None else _run_out(row)


async def latest_drill(handle: Any) -> dict[str, Any] | None:
    """最近一次隔离恢复演练（无论成败；成败看 `verified_ok`）。"""
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_backup_drill ORDER BY finished_at DESC, id DESC LIMIT 1",
    )
    return None if row is None else _drill_out(row)


async def list_runs(
    handle: Any,
    *,
    limit: int = DEFAULT_LIST_SIZE,
    offset: int = 0,
    kind: str | None = None,
    state: str | None = None,
) -> dict[str, Any]:
    """分页列举台账（新→旧）。`limit` 夹取到 1..200，`offset` 非负。"""
    if kind is not None and kind not in KINDS:
        raise BackupError(f"非法备份类型：{kind}")
    if state is not None and state not in RUN_STATES:
        raise BackupError(f"非法备份状态：{state}")
    size = max(1, min(int(limit), MAX_LIST_SIZE))
    skip = max(0, int(offset))

    clauses: list[str] = []
    params: list[Any] = []
    if kind is not None:
        clauses.append("kind = %s")
        params.append(kind)
    if state is not None:
        clauses.append("state = %s")
        params.append(state)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""

    total_row = await _fetch_one(handle, f"SELECT count(*) AS n FROM dfc_backup_run{where}", tuple(params))
    total = int(total_row["n"]) if total_row else 0
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_backup_run"
        f"{where} ORDER BY started_at DESC, id DESC LIMIT %s OFFSET %s",
        tuple(params) + (size, skip),
    )
    return {"items": [_run_out(row) for row in rows], "total": total, "limit": size, "offset": skip}


# --------------------------------------------------------------------------- #
# 演练
# --------------------------------------------------------------------------- #
async def record_drill(
    handle: Any,
    *,
    run_id: str,
    planned_at: datetime,
    started_at: datetime,
    finished_at: datetime,
    verified_ok: bool,
    verification_detail: str,
    restored_tables: int | None = None,
    rpo_seconds: int | None = None,
    rto_seconds: int | None = None,
    approved_by: str | None = None,
    drill_id: str | None = None,
) -> dict[str, Any]:
    """登记一次隔离恢复演练的**实测**结果。

    `verified_ok=True` 必须给 `restored_tables` 与 `rto_seconds`：通过演练必须说得出
    恢复了多少张表、花了多久。`verified_ok=False` 时 `verification_detail` 必须写清
    是哪一步断的（建隔离库 / pg_restore / 版本比对 / 行数比对），不得留空或写「未知」。
    """
    if finished_at < started_at:
        raise BackupError("finished_at 早于 started_at")
    if verified_ok and (restored_tables is None or rto_seconds is None):
        raise BackupError("演练通过必须记录 restored_tables 与 rto_seconds")
    if not (verification_detail or "").strip():
        raise BackupError("verification_detail 不能为空：失败也要写清哪一步断的")
    if rto_seconds is None:
        rto_seconds = max(0, int((finished_at - started_at).total_seconds()))
    row_id = drill_id or ids.new_id("drl_")

    async with _transaction(handle) as conn:
        cursor = await conn.execute(
            "INSERT INTO dfc_backup_drill"
            " (id, run_id, planned_at, started_at, finished_at, restored_tables,"
            "  verified_ok, verification_detail, rpo_seconds, rto_seconds,"
            "  approved_by, created_at)"
            " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
            " RETURNING *",
            (
                row_id,
                run_id,
                planned_at,
                started_at,
                finished_at,
                restored_tables,
                bool(verified_ok),
                verification_detail,
                rpo_seconds,
                rto_seconds,
                approved_by,
                timeutil.utcnow(),
            ),
        )
        inserted = _row_dict(cursor, await cursor.fetchone())
    assert inserted is not None
    return _drill_out(inserted)


# --------------------------------------------------------------------------- #
# 保留期
# --------------------------------------------------------------------------- #
async def prune_runs(
    handle: Any, *, retention_days: int = RETENTION_DAYS, now: datetime | None = None
) -> int:
    """删除超过保留期的**台账行**，返回删除条数。**不删任何备份文件。**

    三条保守规则（宁可少删，不可让台账失去证据）：

    1. 只删终态行（`succeeded` / `failed`）；`running` / `unknown` 有在途或未定事实，
       删掉就再也查不到「那轮到底跑完没有」。
    2. 最近一次成功的备份行**永远保留**：如果备份已经坏了 40 天，删掉最后那条成功
       记录会让 readiness 从 `stale` 退回 `unknown` —— 把「知道它坏了」变成「不知道」。
    3. 被 `dfc_backup_drill` 引用的行不删（外键会挡，这里先排除，避免整批 DELETE
       因一行冲突全部失败）。
    """
    if retention_days < 0:
        raise BackupError("retention_days 不能为负")
    moment = now or timeutil.utcnow()
    cutoff = moment - timedelta(days=int(retention_days))
    async with _transaction(handle) as conn:
        cursor = await conn.execute(
            "DELETE FROM dfc_backup_run r"
            " WHERE r.state IN ('succeeded', 'failed')"
            "   AND r.finished_at IS NOT NULL"
            "   AND r.finished_at < %s"
            "   AND NOT EXISTS (SELECT 1 FROM dfc_backup_drill d WHERE d.run_id = r.id)"
            "   AND r.id IS DISTINCT FROM ("
            "     SELECT s.id FROM dfc_backup_run s WHERE s.state = 'succeeded'"
            "     ORDER BY s.finished_at DESC, s.id DESC LIMIT 1)",
            (cutoff,),
        )
        return int(cursor.rowcount or 0)


# --------------------------------------------------------------------------- #
# 备份 catalog 镜像台账（设计 §6.1：真值在文件 catalog root，PG 只做镜像）
# --------------------------------------------------------------------------- #
#: 镜像台账里允许的 catalog 状态（与 0094 的 `ck_backup_catalog_generation_state` 一致）
CATALOG_MIRROR_STATES = ("verified", "quarantined", "released")
#: 引用持有者的封闭取值（与 0094 的 `ck_backup_catalog_ref_holder_kind` 一致）
CATALOG_HOLDER_KINDS = ("drill", "tombstone", "audit", "manual")


def _catalog_out(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "generation_id": row.get("generation_id"),
        "manifest_hash": row.get("manifest_hash"),
        "head_sequence": row.get("head_sequence"),
        "usable": row.get("usable"),
        "state": row.get("state"),
        "created_at": _ts_text(row.get("created_at")),
        "promoted_at": _ts_text(row.get("promoted_at")),
        "released_at": _ts_text(row.get("released_at")),
        "released_by": row.get("released_by"),
        "release_reason": row.get("release_reason"),
        "recorded_by": row.get("recorded_by"),
        "checked_at": _ts_text(row.get("checked_at")),
        "check_reason": row.get("check_reason"),
    }


def _catalog_ref_out(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "generation_id": row.get("generation_id"),
        "holder_kind": row.get("holder_kind"),
        "holder_id": row.get("holder_id"),
        "created_at": _ts_text(row.get("created_at")),
    }


async def record_catalog_generation(
    handle: Any,
    *,
    generation_id: str,
    manifest_hash: str,
    state: str,
    usable: bool,
    head_sequence: int | None = None,
    recorded_by: str | None = None,
    check_reason: str | None = None,
    checked_at: datetime | None = None,
    promoted_at: datetime | None = None,
    released_at: datetime | None = None,
    released_by: str | None = None,
    release_reason: str | None = None,
) -> dict[str, Any]:
    """把一代 catalog 的登记**镜像**进 PG（幂等 upsert，按 `generation_id`）。

    **这不是真值。** 真值是文件系统上的 catalog root（manifest/HEAD/每代状态/引用/
    签名公钥，见 `dfc/services/system/backup_catalog.py`）；本函数只让运维能在 SQL 里
    查「哪几代通过过回读校验」，删掉这张表不会让任何一代失去可恢复性。

    调用方（`dfc/cli/backup.py`）必须把本函数的异常降级成 warning：**PG 镜像写不进去
    不等于备份链不可用**，也不等于备份失败。
    """
    if not generation_id or not manifest_hash:
        raise BackupError("catalog 镜像需要 generation_id 与 manifest_hash")
    if state not in CATALOG_MIRROR_STATES:
        raise BackupError(f"catalog 状态不在封闭取值内：{state}")
    if state != "verified" and usable:
        # 0094 的 ck_backup_catalog_generation_usable：未通过回读校验的代不许冒充可用恢复点
        raise BackupError(f"catalog 代 {generation_id} 状态为 {state} 时不能标记 usable")
    moment = timeutil.utcnow()
    if state == "released" and released_at is None:
        # 0094 的 ck_backup_catalog_generation_released：释放必须留痕
        released_at = moment
    row = await _fetch_one(
        handle,
        "INSERT INTO dfc_backup_catalog_generation ("
        "  generation_id, manifest_hash, head_sequence, usable, state, created_at,"
        "  promoted_at, released_at, released_by, release_reason, recorded_by,"
        "  checked_at, check_reason"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (generation_id) DO UPDATE SET"
        "  manifest_hash = EXCLUDED.manifest_hash,"
        "  head_sequence = COALESCE(EXCLUDED.head_sequence,"
        "                           dfc_backup_catalog_generation.head_sequence),"
        "  usable = EXCLUDED.usable,"
        "  state = EXCLUDED.state,"
        "  promoted_at = COALESCE(EXCLUDED.promoted_at,"
        "                         dfc_backup_catalog_generation.promoted_at),"
        "  released_at = EXCLUDED.released_at,"
        "  released_by = EXCLUDED.released_by,"
        "  release_reason = EXCLUDED.release_reason,"
        "  recorded_by = EXCLUDED.recorded_by,"
        "  checked_at = COALESCE(EXCLUDED.checked_at,"
        "                        dfc_backup_catalog_generation.checked_at),"
        "  check_reason = EXCLUDED.check_reason "
        "RETURNING *",
        (
            generation_id,
            manifest_hash,
            head_sequence,
            bool(usable),
            state,
            moment,
            promoted_at,
            released_at,
            released_by,
            release_reason,
            recorded_by,
            checked_at,
            check_reason,
        ),
    )
    if row is None:
        raise BackupError(f"catalog 代 {generation_id} 的镜像写入没有返回行")
    return _catalog_out(row)


async def record_catalog_ref(
    handle: Any,
    *,
    generation_id: str,
    holder_kind: str,
    holder_id: str,
    created_at: datetime | None = None,
) -> dict[str, Any]:
    """登记一个「按住这一代」的持有者（drill/tombstone/audit/manual），幂等。"""
    if holder_kind not in CATALOG_HOLDER_KINDS:
        raise BackupError(f"catalog 持有者类型不在封闭取值内：{holder_kind}")
    if not generation_id or not holder_id:
        raise BackupError("catalog 引用需要 generation_id 与 holder_id")
    moment = created_at or timeutil.utcnow()
    row = await _fetch_one(
        handle,
        "INSERT INTO dfc_backup_catalog_ref (generation_id, holder_kind, holder_id, created_at) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (generation_id, holder_kind, holder_id) DO UPDATE SET"
        "  created_at = EXCLUDED.created_at "
        "RETURNING *",
        (generation_id, holder_kind, holder_id, moment),
    )
    if row is None:
        raise BackupError(f"catalog 引用 {generation_id}/{holder_kind}/{holder_id} 的镜像写入没有返回行")
    return _catalog_ref_out(row)


async def drop_catalog_ref(
    handle: Any,
    *,
    generation_id: str,
    holder_kind: str,
    holder_id: str,
) -> bool:
    """删除一个引用镜像；返回是否真的删掉了一行（幂等，不存在也返回 False）。"""
    if holder_kind not in CATALOG_HOLDER_KINDS:
        raise BackupError(f"catalog 持有者类型不在封闭取值内：{holder_kind}")
    async with _transaction(handle) as conn:
        cursor = await conn.execute(
            "DELETE FROM dfc_backup_catalog_ref "
            "WHERE generation_id = %s AND holder_kind = %s AND holder_id = %s",
            (generation_id, holder_kind, holder_id),
        )
        return int(cursor.rowcount or 0) > 0


async def catalog_generation(handle: Any, generation_id: str) -> dict[str, Any] | None:
    """读一代的镜像台账（含持有者）；不存在返回 None。只读，不碰文件 catalog。"""
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_backup_catalog_generation WHERE generation_id = %s",
        (generation_id,),
    )
    if row is None:
        return None
    payload = _catalog_out(row)
    holders = await _fetch_all(
        handle,
        "SELECT * FROM dfc_backup_catalog_ref WHERE generation_id = %s "
        "ORDER BY holder_kind, holder_id",
        (generation_id,),
    )
    payload["holders"] = [_catalog_ref_out(item) for item in holders]
    return payload


async def list_catalog_generations(
    handle: Any,
    *,
    limit: int = DEFAULT_LIST_SIZE,
    offset: int = 0,
) -> dict[str, Any]:
    """分页列出镜像台账（`limit` 夹取 1..MAX_LIST_SIZE，`offset` 不小于 0）。"""
    size = max(1, min(int(limit), MAX_LIST_SIZE))
    skip = max(0, int(offset))
    total = await _fetch_one(handle, "SELECT count(*) AS n FROM dfc_backup_catalog_generation")
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_backup_catalog_generation "
        "ORDER BY created_at DESC, generation_id DESC LIMIT %s OFFSET %s",
        (size, skip),
    )
    return {
        "items": [_catalog_out(row) for row in rows],
        "total": int((total or {}).get("n") or 0),
        "limit": size,
        "offset": skip,
    }


# --------------------------------------------------------------------------- #
# 就绪度（契约 §9.13 `dependencies.backup`）
# --------------------------------------------------------------------------- #
async def readiness(handle: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """`dependencies.backup` 块：**只读台账，不执行备份、不探测、不重启**（契约原话）。

    字段名与契约 :1567 逐字一致，外加 `state` 与 `detail`：

    ```
    {last_success_at, age_seconds, rpo_target_seconds, rto_target_seconds,
     retention_days, drill_at, state, detail}
    ```

    `state` 语义（数字照实，不补 0）：

    * `unknown` —— 台账里一次成功都没有（含「从来没有备份」与「有行但从未成功」）；
    * `failed`  —— 最近一次**执行**是失败终态（「以为有备份」比「没有备份」更危险，
      所以失败优先于「上次成功还很新」）；
    * `ok`      —— 有成功恢复点且 `age_seconds <= rpo_target_seconds`；
    * `stale`   —— 有成功恢复点但已超过 RPO 目标。

    `drill_at` 是最近一次演练的完成时刻（**无论成败**），是否通过看 `detail` 里
    写的 `verified_ok`。`detail` 同时说明本实现的保护范围只有 PG。
    """
    moment = now or timeutil.utcnow()
    payload: dict[str, Any] = {
        "state": "unknown",
        "last_success_at": None,
        "age_seconds": None,
        "rpo_target_seconds": RPO_TARGET_SECONDS,
        "rto_target_seconds": RTO_TARGET_SECONDS,
        "retention_days": RETENTION_DAYS,
        "drill_at": None,
        "detail": "",
    }

    success_row = await _fetch_one(
        handle,
        "SELECT finished_at, artifact_ref, checksum_sha256 FROM dfc_backup_run"
        " WHERE state = 'succeeded' ORDER BY finished_at DESC, id DESC LIMIT 1",
    )
    last_run_row = await _fetch_one(
        handle,
        "SELECT state, error_code, finished_at FROM dfc_backup_run"
        " ORDER BY started_at DESC, id DESC LIMIT 1",
    )
    drill_row = await _fetch_one(
        handle,
        "SELECT finished_at, verified_ok FROM dfc_backup_drill"
        " ORDER BY finished_at DESC, id DESC LIMIT 1",
    )

    if drill_row is not None:
        payload["drill_at"] = _ts_text(drill_row.get("finished_at"))

    success_at = _as_aware(success_row.get("finished_at")) if success_row else None
    if success_at is not None:
        age = int((moment - success_at).total_seconds())
        payload["last_success_at"] = _ts_text(success_at)
        payload["age_seconds"] = max(0, age)

    last_state = last_run_row.get("state") if last_run_row else None
    last_error = last_run_row.get("error_code") if last_run_row else None

    if last_state == "failed":
        payload["state"] = "failed"
        payload["detail"] = (
            f"最近一次备份失败（{last_error or '未记录 error_code'}）；"
            + (
                f"上一个成功恢复点 {payload['last_success_at']}，已过去 {payload['age_seconds']} 秒"
                if success_at is not None
                else "台账中没有任何成功恢复点"
            )
        )
    elif success_at is None:
        payload["state"] = "unknown"
        payload["detail"] = (
            "台账中没有任何成功备份记录"
            if last_run_row is None
            else f"台账中有运行记录但从未成功（最近一次 state={last_state}）"
        )
    elif int(payload["age_seconds"] or 0) <= RPO_TARGET_SECONDS:
        payload["state"] = "ok"
        payload["detail"] = f"最近成功恢复点距今 {payload['age_seconds']} 秒，未超过 RPO 目标 {RPO_TARGET_SECONDS} 秒"
    else:
        payload["state"] = "stale"
        payload["detail"] = (
            f"最近成功恢复点距今 {payload['age_seconds']} 秒，已超过 RPO 目标 {RPO_TARGET_SECONDS} 秒"
        )

    if payload["state"] == "ok":
        payload["detail"] += "；注意：本实现仅保护 PostgreSQL，不含密钥环/对象存储/异地副本，" \
            "RPO 目标对全部保护对象而言尚未达成"

    if drill_row is not None:
        verified = bool(drill_row.get("verified_ok"))
        payload["detail"] += (
            f"；最近一次隔离恢复演练 {payload['drill_at']} "
            f"{'验证通过' if verified else '未通过（见 dfc_backup_drill.verification_detail）'}"
        )
    else:
        payload["detail"] += "；从未执行过隔离恢复演练（dfc_backup_drill 为空）"

    return payload