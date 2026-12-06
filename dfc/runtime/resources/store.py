"""资源版本的读写（§3.2 快照定版、§3431 每资源保留最近 10 版）。

三条写库纪律：
1. **定版在事务内完成**：读当前版本指纹 → 比对新快照 → 插入新版本 → 改
   `dfc_resource.current_version_id`，四步在同一个事务里，且先 `SELECT ... FOR UPDATE`
   锁住 `dfc_resource` 行。否则两个 `dfc-resource` 同时刷新会各插一版，`version_no`
   撞唯一索引，或者 `current_version_id` 指到一个已被清理的版本（§10「事务内禁止外部 IO」，
   本模块只碰 PG）。
2. **同哈希不产生新版本**：只更新 `last_checked_at`。设计明确「比对时间与是否产生新
   版本无关」（`0011_resource_and_operator.sql:16`），刷新没发现变化不该制造版本来污染
   血缘与灰度判断。
3. **不删干净就删不动**：清理时必须跳过 `dfc_resource_version_pin` 里被钉住的版本，
   否则跑到一半的执行会读到一个已经被删掉的版本号（§293 执行固定版本）。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Sequence

from psycopg.types.json import Jsonb

from dfc.common import ids, jsonx, timeutil
from dfc.runtime.resources import codec
from dfc.runtime.resources.codec import Snapshot, digest

#: 每资源保留的版本数（§3431：最近 10 版）
KEEP_VERSIONS = 10
#: 大快照流进 PG 的块大小（§3.2.2 `:248-250`：按块处理，内存不随资源总量增长）
PAYLOAD_CHUNK_BYTES = 1024 * 1024


def schema_fingerprint(schema: Any, unique_key: Any = None) -> str:
    """`schema` + `unique_key` 的规范摘要（版本冻结列 `schema_digest` 的口径）。

    手工发布（`dfc/services/resource/dictionary.py`)与定时刷新都要写这一列，两处各算
    一份迟早分叉：分叉之后「同内容不产生新版本」的判定会把同一份数据判成两版。
    所以公式只放在这里，`dictionary.schema_digest` 也转调它。
    """
    body = {
        "schema": schema if isinstance(schema, dict) and schema else
        {"fields": [], "codec_version": codec.FORMAT_VERSION},
        "unique_key": [str(item) for item in (unique_key or ())],
    }
    return jsonx.canonical_digest(body)


async def _stage_payload(conn: Any, snapshot: Snapshot) -> str | None:
    """把快照临时文件按块读进事务内临时表，返回聚合 SQL；小快照返回 None。

    客户端每次只持有一块，`string_agg` 在服务端拼成整份 bytea；不把整份 payload
    作为单个参数交给驱动。
    """
    path = snapshot.payload_path
    if not path:
        return None
    await conn.execute(
        "CREATE TEMP TABLE _dfc_payload_parts"
        " (seq integer PRIMARY KEY, part bytea NOT NULL) ON COMMIT DROP"
    )

    def _parts() -> Any:
        seq = 0
        with open(os.fspath(path), "rb") as handle:
            while True:
                chunk = handle.read(PAYLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                yield (seq, chunk)
                seq += 1

    async with conn.cursor() as cursor:
        await cursor.executemany(
            "INSERT INTO _dfc_payload_parts (seq, part) VALUES (%s, %s)", _parts()
        )
    return "(SELECT string_agg(part, ''::bytea ORDER BY seq) FROM _dfc_payload_parts)"


class ResourceError(RuntimeError):
    """资源层失败；`kind` 供上层写结构化事件，不靠解析自然语言。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


@dataclass(frozen=True)
class ResourceVersion:
    """`dfc_resource_version` 一行（`payload` 可按需不取）。"""

    id: str
    resource_id: str
    version_no: int
    sha256: str
    size_bytes: int
    row_count: int
    columns: str
    payload: bytes | None = None
    created_at: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "resource_id": self.resource_id,
            "version_no": self.version_no,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "row_count": self.row_count,
            "columns": self.columns,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class PublishResult:
    """一次定版的结果：`created=False` 说明内容没变，只是复核了时间。"""

    resource_id: str
    created: bool
    version: ResourceVersion
    previous_version_id: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "resource_id": self.resource_id,
            "created": self.created,
            "version": self.version.to_json(),
            "previous_version_id": self.previous_version_id,
        }


_VERSION_COLUMNS = (
    "id, resource_id, version_no, sha256, size_bytes, row_count, columns, created_at"
)


def _row_to_version(row: dict[str, Any], *, payload: bytes | None = None) -> ResourceVersion:
    return ResourceVersion(
        id=str(row["id"]),
        resource_id=str(row["resource_id"]),
        version_no=int(row["version_no"]),
        sha256=str(row["sha256"]),
        size_bytes=int(row["size_bytes"]),
        row_count=int(row["row_count"]),
        columns=str(row["columns"] or ""),
        payload=payload,
        # D-092：created_at 已是 TIMESTAMPTZ，驱动交回 datetime，直接 str() 会带 +00:00，
        # 与契约的 `YYYY-MM-DD HH:MM:SS`（Asia/Shanghai）不符，必须过 fmt()。
        created_at=timeutil.fmt(row["created_at"]) if row.get("created_at") is not None else None,
    )


async def current_version_id(db: Any, resource_id: str) -> str | None:
    value = await db.fetch_value(
        "SELECT current_version_id FROM dfc_resource WHERE id = %s", (resource_id,)
    )
    return str(value) if value else None


async def get_version(
    db: Any,
    resource_id: str,
    *,
    version_no: int | None = None,
    version_id: str | None = None,
    with_payload: bool = False,
) -> ResourceVersion | None:
    """按版本号或版本 id 取一版；都不给时取 `current_version_id` 指向的那版。"""
    columns = _VERSION_COLUMNS + (", payload" if with_payload else "")
    if version_id:
        row = await db.fetch_one(
            f"SELECT {columns} FROM dfc_resource_version WHERE id = %s AND resource_id = %s",
            (version_id, resource_id),
        )
    elif version_no is not None:
        row = await db.fetch_one(
            f"SELECT {columns} FROM dfc_resource_version"
            " WHERE resource_id = %s AND version_no = %s",
            (resource_id, int(version_no)),
        )
    else:
        row = await db.fetch_one(
            f"SELECT {columns} FROM dfc_resource_version"
            " WHERE resource_id = %s AND id = (SELECT current_version_id FROM dfc_resource WHERE id = %s)",
            (resource_id, resource_id),
        )
    if not row:
        return None
    payload = row.get("payload") if with_payload else None
    return _row_to_version(row, payload=bytes(payload) if payload is not None else None)


async def list_versions(db: Any, resource_id: str, *, limit: int = KEEP_VERSIONS) -> list[ResourceVersion]:
    rows = await db.fetch_all(
        f"SELECT {_VERSION_COLUMNS} FROM dfc_resource_version"
        " WHERE resource_id = %s ORDER BY version_no DESC LIMIT %s",
        (resource_id, int(limit)),
    )
    return [_row_to_version(row) for row in rows]


async def touch(db: Any, resource_id: str, *, when: datetime | None = None) -> None:
    """只更新比对时间（内容没变时用，§3.2「比对时间与是否产生新版本无关」）。"""
    # D-092：last_checked_at 是 TIMESTAMPTZ，写瞬时（UTC aware），不写 fmt() 的墙钟串。
    stamp = when or timeutil.utcnow()
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE dfc_resource SET last_checked_at = %s WHERE id = %s", (stamp, resource_id)
        )


async def publish(
    db: Any,
    *,
    resource_id: str,
    snapshot: Snapshot,
    created_by: str | None = None,
    keep: int = KEEP_VERSIONS,
    when: datetime | None = None,
    unique_key: Sequence[str] | None = None,
    schema_digest: str | None = None,
    note: str | None = None,
    codec_version: int | None = None,
) -> PublishResult:
    """把一份快照定版；内容与当前版本一致时只更新 `last_checked_at`。

    全程单事务、先锁资源行（理由见模块 docstring）。`created_by` 取该资源已有的
    `created_by`（`dfc_resource.created_by` 是 NOT NULL 外键到 `dfc_user`）。

    0046 起版本表还冻结 `unique_key` / `codec_version` / `schema_digest` / `note` 四列
    （契约 §9.10.2）。刷新定版必须把它们一起写进去：只写 payload 的版本在读侧会被判成
    「未冻结」的 `legacy`，下游既不知道这版是按什么键去重的，也复现不出同一份内容。
    """
    import psycopg.types.json  # noqa: F401  (仅为保持与其它模块一致的适配器导入习惯)

    # D-092：version.created_at / resource.last_checked_at 都是 TIMESTAMPTZ，写瞬时。
    stamp = when or timeutil.utcnow()
    async with db.transaction() as conn:
        row = await (
            await conn.execute(
                "SELECT current_version_id, created_by FROM dfc_resource WHERE id = %s FOR UPDATE",
                (resource_id,),
            )
        ).fetchone()
        if not row:
            raise ResourceError("not_found", f"资源不存在：{resource_id}")
        previous_id = row["current_version_id"]
        owner = created_by or row["created_by"]
        current_sha = None
        if previous_id:
            current = await (
                await conn.execute(
                    "SELECT id, sha256 FROM dfc_resource_version WHERE id = %s AND resource_id = %s",
                    (previous_id, resource_id),
                )
            ).fetchone()
            if current:
                current_sha = str(current["sha256"])
                if current_sha == snapshot.sha256:
                    await conn.execute(
                        "UPDATE dfc_resource SET last_checked_at = %s,"
                        " refresh_processed_through ="
                        " GREATEST(COALESCE(refresh_processed_through, %s), %s)"
                        " WHERE id = %s",
                        (stamp, stamp, stamp, resource_id),
                    )
                    version = await _fetch_version(conn, resource_id, str(previous_id))
                    return PublishResult(
                        resource_id=resource_id,
                        created=False,
                        version=version,
                        previous_version_id=previous_id,
                    )
        next_row = await (
            await conn.execute(
                "SELECT COALESCE(MAX(version_no), 0) + 1 AS next FROM dfc_resource_version"
                " WHERE resource_id = %s",
                (resource_id,),
            )
        ).fetchone()
        version_no = int(next_row["next"])
        version_id = ids.new_id("rv")
        # D-215：版本行同时冻结「列定义契约 + 其摘要」与「来源/内容快照」（架构 :4225）。
        # 形态与手工发布那条路径（dfc/services/resource/dictionary.py 的版本 INSERT）
        # 逐字段一致；这里拿不到 schema 本身（入参只有 schema_digest），所以契约用
        # 「本版列名 + schema 摘要 + 编解码版本」表达，不猜列类型。
        contract = {
            "columns": [str(item) for item in snapshot.columns],
            "schema_digest": str(schema_digest or ""),
            "codec_version": int(codec_version or codec.FORMAT_VERSION),
        }
        snapshot_meta = {
            "sha256": str(snapshot.sha256),
            "row_count": int(snapshot.row_count),
            "size_bytes": int(snapshot.size_bytes),
        }
        payload_sql = await _stage_payload(conn, snapshot)
        payload_params: tuple[Any, ...] = ()
        if payload_sql is None:
            payload_sql, payload_params = "%s", (snapshot.payload,)
        await conn.execute(
            "INSERT INTO dfc_resource_version"
            " (id, resource_id, version_no, payload, sha256, size_bytes, row_count, columns,"
            "  created_by, created_at, unique_key, codec_version, schema_digest, note,"
            "  schema_contract, schema_sha256, source_snapshot)"
            f" VALUES (%s, %s, %s, {payload_sql}, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                resource_id,
                version_no,
                *payload_params,
                snapshot.sha256,
                snapshot.size_bytes,
                snapshot.row_count,
                _columns_text(snapshot.columns),
                owner,
                stamp,
                Jsonb(list(unique_key or ())),
                int(codec_version or codec.FORMAT_VERSION),
                str(schema_digest or ""),
                None if note is None else str(note),
                Jsonb(contract),
                jsonx.canonical_digest(contract),
                Jsonb(snapshot_meta),
            ),
        )
        await conn.execute(
            "UPDATE dfc_resource SET current_version_id = %s, last_checked_at = %s,"
            " refresh_processed_through ="
            " GREATEST(COALESCE(refresh_processed_through, %s), %s)"
            " WHERE id = %s",
            (version_id, stamp, stamp, stamp, resource_id),
        )
        await _prune(conn, resource_id, keep=int(keep), keep_id=version_id)
        version = await _fetch_version(conn, resource_id, version_id)
        return PublishResult(
            resource_id=resource_id,
            created=True,
            version=version,
            previous_version_id=previous_id,
        )


async def _fetch_version(conn: Any, resource_id: str, version_id: str) -> ResourceVersion:
    row = await (
        await conn.execute(
            f"SELECT {_VERSION_COLUMNS} FROM dfc_resource_version WHERE id = %s AND resource_id = %s",
            (version_id, resource_id),
        )
    ).fetchone()
    if not row:
        raise ResourceError("not_found", f"版本刚写入却取不到：{resource_id}/{version_id}")
    return _row_to_version(row)


async def prune_versions(
    conn: Any, resource_id: str, *, keep: int, keep_id: str | None = None
) -> int:
    """只保留最近 `keep` 版；被 pin 住的与当前版本永不删（§293）。

    手工发布（`dfc/services/resource/dictionary.py`）与刷新定版共用这一条裁剪路径：
    两处各写一份 SQL 迟早会在 pin/当前版本的保护上分叉。`keep_id` 传「本次刚写入的
    版本」，它也一定等于 `current_version_id`，两个条件都保留只是让调用方不必假设这点。

    返回本次删掉的版本数（0 表示没有可裁剪的旧版）。
    """
    if keep <= 0:
        return 0
    cursor = await conn.execute(
        "DELETE FROM dfc_resource_version v"
        " WHERE v.resource_id = %s"
        "   AND (%s::text IS NULL OR v.id <> %s::text)"
        "   AND v.id <> COALESCE((SELECT current_version_id FROM dfc_resource WHERE id = %s), '')"
        "   AND v.version_no <= (SELECT MAX(version_no) FROM dfc_resource_version WHERE resource_id = %s) - %s"
        "   AND NOT EXISTS (SELECT 1 FROM dfc_resource_version_pin p"
        "                    WHERE p.resource_id = v.resource_id AND p.version_id = v.id)",
        (resource_id, keep_id, keep_id, resource_id, resource_id, int(keep)),
    )
    return int(getattr(cursor, "rowcount", 0) or 0)


async def _prune(conn: Any, resource_id: str, *, keep: int, keep_id: str) -> None:
    await prune_versions(conn, resource_id, keep=keep, keep_id=keep_id)


#: `dfc_resource_version_pin.pin_kind` 的闭集（0028 的 CHECK 已经钉死）。
PIN_KINDS = ("build", "release", "execution", "backup")


async def pins_of(db: Any, resource_id: str, *, version_id: str | None = None) -> dict[str, int]:
    """按引用类型汇总（`{build: n, release: n, execution: n, backup: n}`，缺省补 0）。

    这张表的**唯一写入口**在 `dfc/services/exec/resource_update.py::_pin_members`：
    资源更新受理时按冻结成员内联 `INSERT ... ON CONFLICT DO NOTHING`，由
    `finish_open_updates` 统一释放。它必须在 exec 句柄的事务里跑（`_run(handle, ...)`），
    所以 store 侧不再保留一份接收裸 `conn` 的 `pin_version`/`unpin_version`——
    §3.2 / §293 的「钉住」只有一份写法，两份同义 SQL 迟早漂成两种语义。

    读侧统一走这里：裁剪守卫（`prune_versions`）、删除保护
    （`dictionary.delete_resource`）与版本详情的 `pins_summary` 都调它。
    """
    sql = (
        "SELECT pin_kind, count(*) AS n FROM dfc_resource_version_pin WHERE resource_id = %s"
    )
    params: list[Any] = [resource_id]
    if version_id:
        sql += " AND version_id = %s"
        params.append(version_id)
    sql += " GROUP BY pin_kind"
    summary = {kind: 0 for kind in PIN_KINDS}
    if hasattr(db, "fetch_all"):
        rows = await db.fetch_all(sql, tuple(params))
    else:
        cursor = await db.execute(sql, tuple(params))
        rows = await cursor.fetchall()
    for row in rows or ():
        summary[str(row["pin_kind"])] = int(row["n"])
    return summary


def _columns_text(columns: Sequence[str] | tuple[str, ...]) -> str:
    """列名用 JSON 数组文本存（`dfc_resource_version.columns` 是 TEXT）。"""
    import json

    return json.dumps([str(name) for name in columns], ensure_ascii=False)


def verify_payload_bytes(
    payload: bytes | None, *, sha256: str, size_bytes: int, version_id: str
) -> None:
    """校验快照字节与登记指纹一致；不一致说明存储被改过，必须硬失败（§293）。

    收字节而不是 `ResourceVersion`：唯一接点 `dfc/services/resource/dictionary.py`
    的 `rows()` 手里是版本行的 dict（`_version_row(..., with_payload=True)`），
    为校验硬造一个 dataclass 只会引入第二条构造路径。
    """
    if payload is None:
        raise ResourceError("missing_payload", f"版本 {version_id} 没有 payload")
    actual = digest(payload)
    if actual != sha256:
        raise ResourceError(
            "checksum_mismatch",
            f"版本 {version_id} 指纹不符：登记 {str(sha256)[:12]}，实际 {actual[:12]}",
        )
    if len(payload) != int(size_bytes):
        raise ResourceError(
            "size_mismatch",
            f"版本 {version_id} 字节数不符：登记 {size_bytes}，实际 {len(payload)}",
        )


def _columns_list(text: Any) -> tuple[str, ...]:
    """`dfc_resource_version.columns`（JSON 数组文本）→ 列名元组；坏文本当作没登记。"""
    import json

    if not text:
        return ()
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return ()
    if not isinstance(parsed, list):
        return ()
    return tuple(str(name) for name in parsed)


async def materialize_version(
    db: Any,
    resource_id: str,
    *,
    version_id: str | None = None,
    version_no: int | None = None,
    directory: str | None = None,
    keep: bool = False,
    index_specs: Any = None,
) -> Any:
    """把一个**冻结版本**落成本机只读 mmap 句柄（§3.2.4「父进程校验后原子生成只读 mmap」）。

    顺序是设计指定的：从 PG 取精确版本材料（含 payload）→ 用登记指纹校验字节
    （`verify_payload_bytes`，§293「执行固定版本」）→ 校验通过才落盘（`materialize`）。
    两步之间不允许有「先写文件后校验」的路径：校验失败时磁盘上不该出现半成品。

    版本不存在返回 404 `resource.version_not_found`；字节缺失/不符、产物不可解码、
    分配或落盘失败一律 `common.internal_error` + 脱敏文案（§3.2.3「报告脱敏原因」），
    具体理由交给日志而不是响应体。

    **生产消费者已接上**：执行面的 `adopt_input` / `register_lease_input` 落完租约后，
    `execution_inputs.ensure_lease_inputs` 会在这里取只读句柄，先按登记指纹校验 payload
    字节、再核对执行期冻结摘要；不符即终态失败（D-160 残留洞 1 已由 task-85 收口，见 D-227）。
    """
    from dfc.common.errors import ApiError

    # 延迟导入：`dfc.runtime.resources.__init__` 会 import 本模块，模块级导入成环
    from dfc.runtime.resources import materialize as materialize_module

    version = await get_version(
        db, resource_id, version_id=version_id, version_no=version_no, with_payload=True
    )
    if version is None:
        raise ApiError("resource.version_not_found")

    try:
        verify_payload_bytes(
            version.payload,
            sha256=version.sha256,
            size_bytes=version.size_bytes,
            version_id=version.id,
        )
    except ResourceError:
        raise ApiError(
            "common.internal_error", "资源版本内容校验未通过（请重新发布该资源）"
        ) from None

    return materialize_module.materialize(
        version.payload,
        resource_id=version.resource_id,
        version_id=version.id,
        sha256=version.sha256,
        size_bytes=version.size_bytes,
        columns=_columns_list(version.columns),
        directory=directory,
        keep=keep,
        index_specs=index_specs,
    )
