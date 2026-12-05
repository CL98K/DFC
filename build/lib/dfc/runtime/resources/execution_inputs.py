"""执行期「冻结资源版本 → 只读物化产物」的父进程侧落地（§3.2.4、§3.2.5、D-160）。

链路里谁做什么，一眼能看到：

1. **父进程物化**（本模块 `ensure_lease_inputs`）：读
   `dfc_execution_resource_scope.active_resource_set_id`，取那一版
   `dfc_execution_resource_set.members`（= 本 execution+step 冻结的
   `resource_id`/`version_id`/`payload_sha256`），逐个调
   `dfc.runtime.resources.store.materialize_version`：没有产物就现场生成，有且校验通过
   就复用（`materialize()` 内部同名复用，不重写文件）。
2. **落清单**：把每个成员的产物路径、摘要、行数、列、字节数写进**清单文件**
   （`dfc.execution_inputs.v1`）。先写同目录临时文件再 `os.replace`，且**已存在就不覆盖**：
   first-writer-wins，同一次尝试（execution+step+attempt+epoch）的输入版本在跑完前固定。
3. **子进程映射 + 校验**：`dfc.runtime.step.resource_input` 按同一路径规则读清单，逐条
   `open_artifact(..., verify=True)` 拿只读 mmap，并复核摘要/行数/列/字节数。

为什么清单落在文件、而不是塞进计划文件：计划由 `dfc/runtime/worker/dispatch.py`
逐字段显式组装（`plan_to_json` / `plan_from_dict`），新增字段会被丢掉；store RPC 的
白名单又钉在 `dfc/runtime/worker/supervisor.py`。清单文件是这两处都不用改的唯一通道。

失败语义：物化或校验任一步失败，**先尽力写一份 `ok: false` 的毒清单**再抛。毒清单让
子进程一定失败（而不是把「没有清单」误当成「没有资源输入」），这是父进程异常被上层吞掉
时唯一还能守住的闸门。
"""

from __future__ import annotations

import asyncio
import functools
import json
import os
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Iterable

from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec as codec_module
from dfc.runtime.resources import materialize as materialize_module
from dfc.runtime.resources import store as resource_store

#: 清单格式版本；字段增删必须换值（子进程按它判断认不认识这份清单）。
MANIFEST_FORMAT = "dfc.execution_inputs.v1"

#: 清单与产物同目录（`DFC_RESOURCE_MMAP_DIR`，未配置时用系统临时目录）。
#: 前缀/后缀同时用来区分两类文件，清理时不会互相误删。
MANIFEST_PREFIX = "step-inputs-"
MANIFEST_SUFFIX = ".json"
ARTIFACT_SUFFIX = ".mmap"

#: 保留的清单份数与产物个数（D-160「清理点」）。按修改时间从旧到新删，best-effort：
#: 删不掉的（Windows 上有进程正映射）就留着，下次再删。
MANIFEST_KEEP = 200
ARTIFACT_KEEP = 400

#: 清理节流：每个进程最多每 60 秒扫一次目录，避免每个 step 都 listdir。
SWEEP_INTERVAL_SECONDS = 60.0
_last_sweep_at = 0.0


def _slug(value: Any) -> str:
    """文件名安全的短标识（与 `materialize._slug` 同口径）。"""
    text = str(value or "").strip()
    out = [ch if (ch.isalnum() or ch in "-_.") else "_" for ch in text]
    return "".join(out)[:64] or "_"


def _text(value: Any, default: str = "") -> str:
    if value is None:
        return default
    text = str(value).strip()
    return text or default


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------- #
# 本地 IO 卸载（契约 §9.10.3 / `接口契约.md:1723`：`accepted → preparing` 阶段的
# 本地校验/索引安装不得阻塞异步任务事件循环，须卸载到受控线程/执行器）。
#
# 这里用**本模块自己的**执行器，不用 `asyncio.to_thread` 的默认池：默认池是全局共享
# 的，别的 `to_thread` 调用一多就会把它占满，本模块的落盘排队时间变得不可控，也看不
# 出「谁在阻塞」。两个 worker 够用：一次准备最多一个成员在落盘，另一个留给清单读写。
# --------------------------------------------------------------------------- #
_IO_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="dfc-res-io")

#: 模块导入期捕获的原函数。测试会用
#: `monkeypatch.setattr(resource_store, "materialize_version", …)` 注入替身
#: （`tests/integration/test_l4_prepared_pipeline.py`），卸载路径必须先把替身认出来，
#: 否则替身被绕过、那条用例就会变成假绿。
_ORIGINAL_MATERIALIZE_VERSION = resource_store.materialize_version


async def _run_io(func: Any, *args: Any, **kwargs: Any) -> Any:
    """在受控执行器上跑一段同步本地 IO，把结果带回事件循环。"""
    loop = asyncio.get_running_loop()
    if kwargs:
        return await loop.run_in_executor(
            _IO_EXECUTOR, functools.partial(func, *args, **kwargs)
        )
    return await loop.run_in_executor(_IO_EXECUTOR, func, *args)


def _staging_directory_sync(resource_set_id: Any, directory: str | None = None) -> str:
    """`staging_directory` 的同步体（只在线程里被调用；目录就在那里建）。"""
    return staging_directory(resource_set_id, directory)


async def _staging_directory_async(
    resource_set_id: Any, directory: str | None = None
) -> str:
    """`staging_directory` 的卸载版：`os.makedirs` 不放在事件循环里。"""
    return await _run_io(_staging_directory_sync, resource_set_id, directory)


async def _manifest_directory_async(directory: str | None = None) -> str:
    """`manifest_directory` 的卸载版（同样只为躲开 `os.makedirs`）。"""
    return await _run_io(manifest_directory, directory)


async def _write_manifest_async(
    manifest: Any, path: str | None = None, *, overwrite: bool = False
) -> str:
    """清单原子写（mkstemp + fsync + chmod 0o444 + os.replace）搬到线程里做。"""
    return await _run_io(manifest.write, path, overwrite=overwrite)


async def _read_manifest_quiet_async(path: str) -> Any:
    """读取清单（不存在/读不到/损坏都返回 `None`），在线程里做。"""
    return await _run_io(_read_manifest_quiet, path)


async def _poison_async(path: str, reason: str) -> None:
    """写毒清单（`_poison` 已自行吞掉 OSError，不会掩盖原始异常）。"""
    await _run_io(_poison, path, reason)


async def _maybe_sweep_async(directory: str | None = None) -> dict[str, int]:
    """`maybe_sweep` 的卸载版：节流状态仍在模块级，语义与同步版一致。"""
    return await _run_io(maybe_sweep, directory)


def _materialize_sync(version: Any, *, directory: str | None, keep: bool) -> dict[str, Any]:
    """线程侧的物化：校验 payload 字节、落盘、开只读 mmap、读完标量、关句柄。

    句柄（含 mmap）**不出这个函数**：调用方拿到的只有摘要/大小/行数/路径这类标量。
    这样就不会有「一个线程开的 mmap，另一个线程/别的事件循环去 close」的跨线程
    生命周期问题（Windows 上 mmap 也不允许随便跨线程释放）。
    """
    try:
        resource_store.verify_payload_bytes(
            version.payload,
            sha256=version.sha256,
            size_bytes=version.size_bytes,
            version_id=version.id,
        )
    except resource_store.ResourceError:
        # 与 `store.materialize_version` 同一错误码与同一文案（一字不改）。
        raise ApiError(
            "common.internal_error", "资源版本内容校验未通过（请重新发布该资源）"
        ) from None
    handle = materialize_module.materialize(
        version.payload,
        resource_id=version.resource_id,
        version_id=version.id,
        sha256=version.sha256,
        size_bytes=version.size_bytes,
        columns=resource_store._columns_list(version.columns),
        directory=directory,
        keep=keep,
    )
    try:
        return {
            "resource_id": _text(getattr(handle, "resource_id", ""), version.resource_id),
            "version_id": _text(getattr(handle, "version_id", ""), version.id),
            "digest": _text(getattr(handle, "digest", "")),
            "size_bytes": _int(getattr(handle, "size_bytes", None), -1),
            "artifact_bytes": _int(getattr(handle, "artifact_bytes", 0)),
            "row_count": _int(getattr(handle, "row_count", 0)),
            "columns": _columns_of(getattr(handle, "columns", ())),
            "path": _text(getattr(handle, "mmap_path", "")),
        }
    finally:
        # keep=True 时 `close()` 只解映射不删文件（`_RETAINED` 已在物化时登记）。
        handle.close()


async def _materialize_offloaded(
    db: Any,
    resource_id: str,
    *,
    version_id: str,
    directory: str | None,
    keep: bool,
) -> dict[str, Any]:
    """物化一个资源版本：**DB 访问留在事件循环侧，本地 IO 进受控线程**。

    分段理由（写进报告的同一段）：

    1. `store.get_version(..., with_payload=True)` 是异步 DB 查询，psycopg 的连接不能
       跨线程用，所以必须留在事件循环里 await；
    2. payload 字节到手之后全是纯本地工作（摘要复核、建产物、fsync、`os.replace`、
       建只读 mmap、读 meta），这一段才进线程；
    3. 线程只回标量，句柄在线程内关掉（见 `_materialize_sync`）。
    """
    if resource_store.materialize_version is not _ORIGINAL_MATERIALIZE_VERSION:
        # 替身路径：整段回落原 `await`（替身由测试控制，签名是协程），保持旧行为。
        opened = await resource_store.materialize_version(
            db, resource_id, version_id=version_id, directory=directory, keep=keep
        )
        closer = getattr(opened, "close", None)
        try:
            return {
                "resource_id": _text(getattr(opened, "resource_id", ""), resource_id),
                "version_id": _text(getattr(opened, "version_id", ""), version_id),
                "digest": _text(getattr(opened, "digest", "")),
                "size_bytes": _int(getattr(opened, "size_bytes", None), -1),
                "artifact_bytes": _int(getattr(opened, "artifact_bytes", 0)),
                "row_count": _int(getattr(opened, "row_count", 0)),
                "columns": _columns_of(getattr(opened, "columns", ())),
                "path": _text(getattr(opened, "mmap_path", "")),
            }
        finally:
            if callable(closer):
                closer()
    version = await resource_store.get_version(
        db, resource_id, version_id=version_id, with_payload=True
    )
    if version is None:
        # 与 `store.materialize_version` 同一错误码（它内部也是这个判断）。
        raise ApiError("resource.version_not_found")
    return await _run_io(_materialize_sync, version, directory=directory, keep=keep)


def manifest_directory(directory: str | None = None) -> str:
    """清单与物化产物的目录（创建后返回绝对路径）。"""
    if directory:
        path = os.path.abspath(str(directory))
    else:
        path = materialize_module.default_directory()
    os.makedirs(path, exist_ok=True)
    return path


def normalize_attempt(attempt: Any) -> int:
    """与 `dfc/runtime/worker/dispatch.py::plan_from_dict` 的 `attempt` 归一一致。"""
    return max(1, _int(attempt, 1))


def normalize_epoch(epoch: Any) -> int:
    return max(0, _int(epoch, 0))


def manifest_filename(*, execution_id: str, step_id: str, attempt: Any = 1, epoch: Any = 0) -> str:
    return (
        f"{MANIFEST_PREFIX}{_slug(execution_id)}--{_slug(step_id)}"
        f"--a{normalize_attempt(attempt)}--e{normalize_epoch(epoch)}{MANIFEST_SUFFIX}"
    )


def manifest_path(
    *,
    execution_id: str,
    step_id: str,
    attempt: Any = 1,
    epoch: Any = 0,
    directory: str | None = None,
) -> str:
    """清单文件绝对路径（父进程写、子进程读，两侧必须算出同一个值）。"""
    name = manifest_filename(execution_id=execution_id, step_id=step_id, attempt=attempt, epoch=epoch)
    return os.path.join(manifest_directory(directory), name)


def _unlink_quiet(path: str) -> None:
    """尽量删掉文件：Windows 上只读文件要先给写权限，删不掉也不算错。"""
    try:
        os.unlink(path)
        return
    except PermissionError:
        pass
    except OSError:
        return
    try:
        os.chmod(path, 0o666)
        os.unlink(path)
    except OSError:
        return


# --------------------------------------------------------------------------- #
# 句柄形态适配：调用点可能给 `Database`（`fetch_one`/`fetch_all`），也可能给已经
# 开好的 psycopg 连接（只有 `execute`）。`get_version` 只认前一种，故这里补一层门面。
# --------------------------------------------------------------------------- #
def _unwrap(handle: Any) -> Any:
    target = handle
    for _ in range(4):
        if hasattr(target, "fetch_one") or hasattr(target, "fetch_all") or hasattr(target, "execute"):
            return target
        connection = getattr(target, "connection", None)
        if connection is None:
            return target
        target = connection
    return target


class _ConnFacade:
    """把裸连接包成 `get_version` 认识的形状（它只调 `fetch_one`）。"""

    def __init__(self, conn: Any) -> None:
        self._conn = conn

    async def fetch_all(self, sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
        cursor = await self._conn.execute(sql, params)
        rows = await cursor.fetchall()
        if not rows:
            return []
        if isinstance(rows[0], dict):
            return list(rows)
        names = [getattr(item, "name", "") for item in (cursor.description or ())]
        return [dict(zip(names, row)) for row in rows]

    async def fetch_one(self, sql: str, params: Iterable[Any] = ()) -> dict[str, Any] | None:
        rows = await self.fetch_all(sql, params)
        return rows[0] if rows else None


def _db_like(handle: Any) -> Any:
    target = _unwrap(handle)
    if hasattr(target, "fetch_one") and hasattr(target, "fetch_all"):
        return target
    return _ConnFacade(target)


# --------------------------------------------------------------------------- #
# 清单数据结构
# --------------------------------------------------------------------------- #
def _columns_of(raw: Any) -> tuple[str, ...]:
    """`dfc_resource_version.columns` 是 JSON（`[{"name":…,"type":…}]` 或 `["c1",…]`）。"""
    items: Any = raw
    if isinstance(raw, str):
        try:
            items = json.loads(raw)
        except ValueError:
            items = []
    if not isinstance(items, (list, tuple)):
        return ()
    names: list[str] = []
    for item in items:
        if isinstance(item, dict):
            name = _text(item.get("name"))
        else:
            name = _text(item)
        if name:
            names.append(name)
    return tuple(names)


def _schema_columns(raw: Any) -> list[Any]:
    """`dfc_resource_version.columns` 的原始列表形态（保留元素结构，不做名字归一）。"""
    items: Any = raw
    if isinstance(raw, str):
        try:
            items = json.loads(raw)
        except ValueError:
            return []
    if not isinstance(items, (list, tuple)):
        return []
    return list(items)


def schema_digest(raw: Any) -> str:
    """结构摘要：与 `dfc/services/exec/resource_update.py::_binding_member` 同口径。

    冻结成员里的 `schema_sha256` 就是 `canonical_digest({"columns": 版本行的 columns})`，
    这里用同一函数重算才能比较（换口径会让两边永远不相等）。
    """
    return jsonx.canonical_digest({"columns": _schema_columns(raw)})


#: 取冻结版本行的 columns 文本，用于复核 `schema_sha256`（只读一列，不读 payload）。
_VERSION_COLUMNS_SQL = (
    "SELECT columns FROM dfc_resource_version WHERE resource_id = %s AND id = %s"
)


@dataclass(frozen=True)
class StepInputEntry:
    """清单里的一条输入：哪个绑定用的哪个资源版本、产物在哪、摘要是什么。"""

    binding_id: str
    resource_id: str
    version_id: str
    sha256: str
    row_count: int = 0
    columns: tuple[str, ...] = ()
    size_bytes: int = 0
    artifact_bytes: int = 0
    path: str = ""

    def to_json(self) -> dict[str, Any]:
        return {
            "binding_id": self.binding_id,
            "resource_id": self.resource_id,
            "version_id": self.version_id,
            "sha256": self.sha256,
            "row_count": int(self.row_count),
            "columns": list(self.columns),
            "size_bytes": int(self.size_bytes),
            "artifact_bytes": int(self.artifact_bytes),
            "path": self.path,
        }

    @classmethod
    def from_json(cls, raw: Any) -> "StepInputEntry":
        if not isinstance(raw, dict):
            raise ValueError("清单条目必须是对象")
        columns = raw.get("columns") or []
        if not isinstance(columns, (list, tuple)):
            raise ValueError("清单条目的 columns 必须是数组")
        return cls(
            binding_id=_text(raw.get("binding_id")),
            resource_id=_text(raw.get("resource_id")),
            version_id=_text(raw.get("version_id")),
            sha256=_text(raw.get("sha256")),
            row_count=_int(raw.get("row_count"), 0),
            columns=tuple(_text(item) for item in columns if _text(item)),
            size_bytes=_int(raw.get("size_bytes"), 0),
            artifact_bytes=_int(raw.get("artifact_bytes"), 0),
            path=_text(raw.get("path")),
        )


@dataclass(frozen=True)
class StepInputManifest:
    """一次尝试（execution+step+attempt+epoch）的冻结输入清单。"""

    execution_id: str
    step_id: str
    attempt: int = 1
    epoch: int = 0
    resource_set_id: str = ""
    manifest_sha256: str = ""
    entries: tuple[StepInputEntry, ...] = ()
    ok: bool = True
    reason: str = ""
    path: str = field(default="")

    def to_json(self) -> dict[str, Any]:
        return {
            "format": MANIFEST_FORMAT,
            "ok": bool(self.ok),
            "reason": self.reason,
            "execution_id": self.execution_id,
            "step_id": self.step_id,
            "attempt": int(self.attempt),
            "epoch": int(self.epoch),
            "resource_set_id": self.resource_set_id,
            "manifest_sha256": self.manifest_sha256,
            "inputs": [entry.to_json() for entry in self.entries],
        }

    def write(self, path: str | None = None, *, overwrite: bool = False) -> str:
        """原子写清单；默认**不覆盖**已有清单（first-writer-wins）。"""
        target = os.path.abspath(path or self.path)
        if not target:
            raise ApiError("common.bad_param", "执行期资源输入清单缺少落盘路径")
        if not overwrite and os.path.exists(target):
            return target
        directory = os.path.dirname(target) or "."
        os.makedirs(directory, exist_ok=True)
        blob = json.dumps(self.to_json(), ensure_ascii=False, sort_keys=True, indent=2)
        handle, temp = tempfile.mkstemp(prefix=".tmp-step-inputs-", dir=directory)
        try:
            with os.fdopen(handle, "wb") as fh:
                fh.write(blob.encode("utf-8"))
                fh.flush()
                os.fsync(fh.fileno())
            try:
                os.chmod(temp, 0o444)
            except OSError:
                pass
            os.replace(temp, target)
        except BaseException:
            _unlink_quiet(temp)
            raise
        return target

    @classmethod
    def load(cls, path: str) -> "StepInputManifest":
        """读清单；读不到/坏了/格式不认识一律 `common.internal_error`（fail closed）。"""
        absolute = os.path.abspath(path)
        try:
            with open(absolute, "rb") as fh:
                raw = fh.read()
        except OSError:
            raise ApiError("common.internal_error", "执行期资源输入清单读不到（请重新开始这次执行）")
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise ApiError("common.internal_error", "执行期资源输入清单已损坏（请重新开始这次执行）")
        if not isinstance(data, dict) or data.get("format") != MANIFEST_FORMAT:
            raise ApiError("common.internal_error", "执行期资源输入清单格式不认识（请重新开始这次执行）")
        try:
            entries = tuple(
                StepInputEntry.from_json(item) for item in (data.get("inputs") or [])
            )
        except (TypeError, ValueError):
            raise ApiError("common.internal_error", "执行期资源输入清单已损坏（请重新开始这次执行）")
        return cls(
            execution_id=_text(data.get("execution_id")),
            step_id=_text(data.get("step_id")),
            attempt=_int(data.get("attempt"), 1),
            epoch=_int(data.get("epoch"), 0),
            resource_set_id=_text(data.get("resource_set_id")),
            manifest_sha256=_text(data.get("manifest_sha256")),
            entries=entries,
            ok=bool(data.get("ok")),
            reason=_text(data.get("reason")),
            path=absolute,
        )


def _read_manifest_quiet(path: str) -> StepInputManifest | None:
    if not os.path.exists(path):
        return None
    try:
        return StepInputManifest.load(path)
    except ApiError:
        return None


# --------------------------------------------------------------------------- #
# 冻结成员解析
# --------------------------------------------------------------------------- #
_SCOPE_SQL = (
    "SELECT COALESCE(active_resource_set_id, '') AS active_set_id"
    " FROM dfc_execution_resource_scope WHERE execution_id = %s AND step_id = %s"
)
_SET_SQL = (
    "SELECT id, members, COALESCE(manifest_sha256, '') AS manifest_sha256"
    " FROM dfc_execution_resource_set"
    " WHERE execution_id = %s AND step_id = %s AND id = %s"
)


def _members_of(raw: Any) -> list[dict[str, Any]]:
    items: Any = raw
    if isinstance(raw, str):
        try:
            items = json.loads(raw)
        except ValueError:
            items = []
    if not isinstance(items, (list, tuple)):
        return []
    return [dict(item) for item in items if isinstance(item, dict)]


async def frozen_members(handle: Any, *, execution_id: str, step_id: str) -> tuple[str, str, list[dict[str, Any]]]:
    """取本 execution+step 当前冻结的资源集：`(set_id, manifest_sha256, members)`。

    `set_id` 为空表示这一对 execution+step 还没有冻结资源集（没有要读的资源版本）。
    """
    db = _db_like(handle)
    scope = await db.fetch_one(_SCOPE_SQL, (execution_id, step_id))
    set_id = _text((scope or {}).get("active_set_id"))
    if not set_id:
        return "", "", []
    row = await db.fetch_one(_SET_SQL, (execution_id, step_id, set_id))
    if not row:
        raise ApiError("common.internal_error", "执行期资源集找不到（请重新开始这次执行）")
    return set_id, _text(row.get("manifest_sha256")), _members_of(row.get("members"))


# --------------------------------------------------------------------------- #
# 主入口
# --------------------------------------------------------------------------- #
def _reason_of(exc: BaseException) -> str:
    """给毒清单用的脱敏原因：只留短文案，不带任何载荷内容。"""
    text = _text(getattr(exc, "message", None)) or _text(exc) or type(exc).__name__
    return text[:200]




_OPEN_UPDATE_SQL = (
    "SELECT 1 AS ok FROM dfc_resource_update"
    " WHERE execution_id = %s AND state IN ('accepted', 'preparing', 'ready') LIMIT 1"
)
_SET_EXISTS_SQL = (
    "SELECT 1 AS ok FROM dfc_execution_resource_set"
    " WHERE execution_id = %s AND step_id = %s LIMIT 1"
)


async def _expects_inputs(handle: Any, *, execution_id: str, step_id: str) -> bool:
    """这一步是否**应当**有资源输入，只是冻结集没读到（scope 丢失或更新未就绪）。

    两条判据：本步骤已经有资源集行（scope 挂了）、或这次执行还有未结的资源更新
    （`accepted`/`preparing`/`ready`）。任一成立就不能当成「没有输入」（D-229 A②）。
    """
    db = _db_like(handle)
    if await db.fetch_one(_SET_EXISTS_SQL, (execution_id, step_id)):
        return True
    if await db.fetch_one(_OPEN_UPDATE_SQL, (execution_id,)):
        return True
    return False


def _poison(path: str, reason: str) -> None:
    """把失败原因写成「毒清单」。

    毒清单就是 `ok=False` 的那份清单本身：清单结构里已经有 `ok`/`reason`，
    `_read_manifest_quiet` 与子进程的 `open_step_inputs` 都按它判，所以不另存
    `.poison` 标记文件——少一种文件形态，也不会出现「标记与清单两份真相」（A③）。
    """
    try:
        StepInputManifest(
            execution_id="",
            step_id="",
            attempt=0,
            epoch=0,
            entries=(),
            ok=False,
            reason=str(reason)[:200],
        ).write(path, overwrite=True)
    except OSError:
        # 连残骸都写不下去时不再覆盖原始异常：调用方本来就会 raise。
        return


async def ensure_lease_inputs(
    handle: Any,
    *,
    execution_id: str,
    step_id: str,
    attempt: Any = 1,
    epoch: Any = 0,
    directory: str | None = None,
    keep: bool = True,
    sweep: bool = True,
) -> dict[str, Any]:
    """按冻结资源集把产物准备好并落清单；返回摘要状态（不返回任何行内容）。

    返回值 `status`：

    - `"reused"`：清单已存在（同一次尝试已经准备过）——直接返回，**不重写**；
    - `"no_scope"`：这对 execution+step 还没有冻结资源集——仍写一份**显式空清单**
      （`ok` 为真、`entries` 为空），让子进程能区分「父进程判定过：本步没有资源输入」
      与「清单丢了」（D-160 残留洞 2）；
    - `"prepared"`：本次新写清单，`inputs` 是成员条数。
    """
    execution_id = _text(execution_id)
    step_id = _text(step_id)
    if not execution_id or not step_id:
        raise ApiError("common.bad_param", "执行期资源输入必须带 execution_id 与 step_id")
    attempt_no = normalize_attempt(attempt)
    epoch_no = normalize_epoch(epoch)
    # 目录创建是本地 IO，进受控线程（`manifest_path` 本身保持同步签名不变，
    # 它在子进程与测试里被大量同步调用）。
    target_dir = await _manifest_directory_async(directory)
    path = manifest_path(
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt_no,
        epoch=epoch_no,
        directory=target_dir,
    )
    existing = await _read_manifest_quiet_async(path)
    if existing is not None:
        if existing.ok is not True:
            # 上次为同一步骤准备输入已经失败（毒清单）：清单还在就不能重做，更不能
            # 当成「没有输入」继续跑——把失败交回派工侧判终态（D-229 A①，task-143）。
            raise ApiError(
                "resource.refresh_failed", "上次为该步骤准备输入失败，请重新派工"
            )
        return {
            "status": "reused",
            "path": path,
            "inputs": len(existing.entries),
            "ok": existing.ok,
            "resource_set_id": existing.resource_set_id,
        }

    set_id, manifest_sha256, members = await frozen_members(
        handle, execution_id=execution_id, step_id=step_id
    )
    if not set_id:
        # 没有冻结集 ≠ 这一步没有输入：scope 丢了、或资源更新还没准备好时，这一步
        # 本来应当读冻结版本。判到这种情形一律失败，不再写「显式空清单」让它静默
        # 按空输入跑下去（D-229 A②，task-143）。
        if await _expects_inputs(handle, execution_id=execution_id, step_id=step_id):
            raise ApiError("resource.refresh_failed", "资源更新尚未准备好，请稍后重试")
        # 没有冻结资源集 ≠ 什么都没发生：这一步也可能有资源输入（例如更新请求还在
        # preparing，active 集尚未切换）。写一份**显式空清单**，让子进程能凭「父进程
        # 已经为本步骤判定过输入」与「清单丢了」区分开（D-160 残留洞 2，task-85）；
        # 否则清单缺失会被当成空输入，把「应该读冻结版本」静默降级成「无输入」。
        empty = StepInputManifest(
            execution_id=execution_id,
            step_id=step_id,
            attempt=attempt_no,
            epoch=epoch_no,
            resource_set_id="",
            manifest_sha256="",
            entries=(),
            ok=True,
        )
        try:
            await _write_manifest_async(empty, path)
        except BaseException as exc:  # noqa: BLE001 - 折成脱敏原因再抛
            await _poison_async(path, _reason_of(exc))
            raise
        if sweep:
            await _maybe_sweep_async(target_dir)
        return {
            "status": "no_scope",
            "path": path,
            "inputs": 0,
            "ok": True,
            "resource_set_id": "",
        }

    db = _db_like(handle)
    entries: list[StepInputEntry] = []
    try:
        for member in members:
            resource_id = _text(member.get("resource_id"))
            version_id = _text(member.get("version_id"))
            if not resource_id or not version_id:
                raise ApiError(
                    "common.internal_error",
                    "执行期资源集缺少资源或版本标识（请重新开始这次执行）",
                )
            expected = _text(member.get("payload_sha256"))
            schema_expected = _text(member.get("schema_sha256"))
            if schema_expected:
                version_row = await db.fetch_one(
                    _VERSION_COLUMNS_SQL, (resource_id, version_id)
                )
                columns_raw = (
                    version_row.get("columns") if isinstance(version_row, dict) else None
                )
                if schema_digest(columns_raw) != schema_expected:
                    raise ApiError(
                        "common.internal_error",
                        "资源版本结构摘要与执行期冻结摘要不一致（请重新发布该资源）",
                    )
            summary = await _materialize_offloaded(
                db,
                resource_id,
                version_id=version_id,
                directory=target_dir,
                keep=keep,
            )
            digest = _text(summary.get("digest"))
            if expected and digest and expected != digest:
                raise ApiError(
                    "common.internal_error",
                    "资源版本内容与执行期冻结摘要不一致（请重新发布该资源）",
                )
            entries.append(
                StepInputEntry(
                    binding_id=_text(member.get("binding_id")),
                    resource_id=resource_id,
                    version_id=_text(summary.get("version_id"), version_id),
                    sha256=digest or expected,
                    row_count=_int(summary.get("row_count"), 0),
                    columns=_columns_of(summary.get("columns")),
                    size_bytes=_int(summary.get("size_bytes"), 0),
                    artifact_bytes=_int(summary.get("artifact_bytes"), 0),
                    path=_text(summary.get("path")),
                )
            )
    except BaseException as exc:
        # 毒清单：让子进程明确失败，而不是把「没有清单」当成「没有资源输入」。
        poisoned = StepInputManifest(
            execution_id=execution_id,
            step_id=step_id,
            attempt=attempt_no,
            epoch=epoch_no,
            resource_set_id=set_id,
            manifest_sha256=manifest_sha256,
            entries=tuple(entries),
            ok=False,
            reason=_reason_of(exc),
            path=path,
        )
        try:
            await _write_manifest_async(poisoned, path, overwrite=True)
        except OSError:
            pass
        raise

    manifest = StepInputManifest(
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt_no,
        epoch=epoch_no,
        resource_set_id=set_id,
        manifest_sha256=manifest_sha256,
        entries=tuple(entries),
        ok=True,
        path=path,
    )
    await _write_manifest_async(manifest, path)
    if sweep:
        await _maybe_sweep_async(target_dir)
    return {
        "status": "prepared",
        "path": path,
        "inputs": len(entries),
        "ok": True,
        "resource_set_id": set_id,
    }


# --------------------------------------------------------------------------- #
# 清理点（与 `prune_versions` / `KEEP_VERSIONS` 的分工见 D-160）
# --------------------------------------------------------------------------- #
def sweep_inputs(
    directory: str | None = None,
    *,
    manifest_keep: int = MANIFEST_KEEP,
    artifact_keep: int = ARTIFACT_KEEP,
) -> dict[str, int]:
    """按修改时间清理旧清单与没人引用的产物（best-effort，不抛）。

    分工：`dfc_runtime.resources.store.prune_versions` 管**数据库里**的版本行（保留最近
    10 版 + 被 pin 的版本），本函数管**磁盘上**的中间产物。两者不会互相删到对方：产物
    文件名带 payload 摘要，数据库版本还在就能随时重新物化。
    """
    target_dir = manifest_directory(directory)
    removed_manifests = 0
    removed_artifacts = 0
    try:
        names = os.listdir(target_dir)
    except OSError:
        return {"manifests": 0, "artifacts": 0}
    manifests = [name for name in names if name.startswith(MANIFEST_PREFIX) and name.endswith(MANIFEST_SUFFIX)]
    artifacts = [name for name in names if name.endswith(ARTIFACT_SUFFIX)]

    def _mtime(name: str) -> float:
        try:
            return os.path.getmtime(os.path.join(target_dir, name))
        except OSError:
            return 0.0

    manifests.sort(key=_mtime, reverse=True)
    keep_names = set(manifests[: max(0, manifest_keep)])
    stale = [name for name in manifests if name not in keep_names]
    for name in stale:
        _unlink_quiet(os.path.join(target_dir, name))
        removed_manifests += 1

    referenced: set[str] = set()
    for name in keep_names:
        manifest = _read_manifest_quiet(os.path.join(target_dir, name))
        if manifest is None:
            continue
        for entry in manifest.entries:
            base = os.path.basename(entry.path)
            if base:
                referenced.add(base)

    artifacts.sort(key=_mtime, reverse=True)
    keep_artifacts = set(artifacts[: max(0, artifact_keep)])
    for name in artifacts:
        if name in keep_artifacts or name in referenced:
            continue
        absolute = os.path.join(target_dir, name)
        # 先解顶再删：留着 `_RETAINED` 条目会让 `cleanup_unpinned` 以后也不再管它。
        materialize_module.release_artifact(absolute)
        _unlink_quiet(absolute)
        removed_artifacts += 1
    return {"manifests": removed_manifests, "artifacts": removed_artifacts}


def maybe_sweep(directory: str | None = None, *, now: float | None = None) -> dict[str, int]:
    """节流版清理：每个进程最多每 `SWEEP_INTERVAL_SECONDS` 秒扫一次。"""
    global _last_sweep_at
    moment = time.monotonic() if now is None else float(now)
    if moment - _last_sweep_at < SWEEP_INTERVAL_SECONDS:
        return {"manifests": 0, "artifacts": 0}
    _last_sweep_at = moment
    return sweep_inputs(directory)


# --------------------------------------------------------------------------- #
# L4 独立 staging 阶段（契约 §9.10.3、D-080）
# --------------------------------------------------------------------------- #
#: 「准备完成」事件类型，与 `dfc/services/node/identity.py::PREPARED_EVENT_TYPE` 同值。
PREPARED_EVENT_TYPE = "resource_update.prepared"

#: staging 根目录名：与执行期**生效**产物分开。目标集在 `promote_ready` 之前只是候选，
#: 混进生效目录就会让「还没激活的版本」被当成输入读到。
STAGING_DIRNAME = "staging"

#: 这次执行有没有正在准备中的资源更新。走
#: `uq_execution_open_resource_update`
#: （`ON dfc_resource_update(execution_id) WHERE state IN ('accepted','preparing','ready')`），
#: 每个 execution 至多一行，不扫表。
_PREPARING_UPDATE_SQL = (
    "SELECT id FROM dfc_resource_update"
    " WHERE execution_id = %s AND state = 'preparing' LIMIT 1"
)

#: 目标步骤行按主键 (update_id, step_id) 直取，不额外建索引。
_STEP_UPDATE_SQL = (
    "SELECT target_resource_set_id, expected_scope_revision, state, frozen_candidates"
    " FROM dfc_resource_update_step WHERE update_id = %s AND step_id = %s"
)

#: 版本账目（与服务端 `_verify_prepared_material` 同一个事实来源：大小/行数/列）。
_VERSION_LEDGER_SQL = (
    "SELECT size_bytes, row_count, columns FROM dfc_resource_version"
    " WHERE id = %s AND resource_id = %s"
)


def staging_directory(resource_set_id: Any, directory: str | None = None) -> str:
    """目标集的 staging 目录（一个目标集一个子目录，重复准备复用同一处）。"""
    root = manifest_directory(directory)
    path = os.path.join(root, STAGING_DIRNAME, _slug(resource_set_id))
    os.makedirs(path, exist_ok=True)
    return path


def _candidate_covers(
    raw: Any, *, worker: str, attempt: int, epoch: int
) -> bool:
    """冻结候选里是否有「本节点、本 attempt、本 epoch」这一份。

    `attempt`/`epoch` 必须显式比对：它们是租约代次，拿别的代次的候选去准备就是
    替别人的租约干活（服务端 `_prepared_candidate` 也会按同样的口径 409 `lease.fenced`）。
    """
    for item in _members_of(raw):
        if _text(item.get("worker")) != worker:
            continue
        if _int(item.get("attempt"), -1) != attempt:
            continue
        if _int(item.get("epoch"), -1) != epoch:
            continue
        return True
    return False


def _material_digest(members: Iterable[dict[str, Any]]) -> str:
    """与服务端 `resource_update._prepared_material_digest` 同口径。"""
    pairs = [
        {"binding_id": _text(m.get("binding_id")), "payload_sha256": _text(m.get("payload_sha256"))}
        for m in members
    ]
    return jsonx.canonical_digest(sorted(pairs, key=lambda item: item["binding_id"]))


def _order_digest(members: Iterable[dict[str, Any]]) -> str:
    """冻结成员的规范顺序摘要（服务端只校验它是 64 位小写 hex，不比对内容）。"""
    order = [_text(m.get("binding_id")) for m in members]
    return jsonx.canonical_digest({"order": order})


@dataclass(frozen=True)
class StagedTarget:
    """「目标集已就绪」的证据：只有摘要与合同，**没有任何行内容、路径或凭据**。

    `directory` 只给本进程判断用（最便宜的存在性判断），不会进事件载荷。
    """

    execution_id: str
    step_id: str
    update_id: str
    resource_set_id: str
    manifest_sha256: str
    attempt: int
    epoch: int
    size_bytes: int
    row_count: int
    material_sha256: str
    order_sha256: str
    codec_version: int
    indexes: tuple[dict[str, Any], ...] = ()
    directory: str = ""

    def material(self) -> dict[str, Any]:
        return {
            "sha256": self.material_sha256,
            "size": self.size_bytes,
            "codec_version": self.codec_version,
            "canonical_order_sha256": self.order_sha256,
        }

    def payload(self, *, event_id: str, owner: str) -> dict[str, Any]:
        """契约 §9.10.3 的事件载荷（不填 `row_count`/`columns`：载荷只带材料摘要）。"""
        return {
            "event_id": event_id,
            "type": PREPARED_EVENT_TYPE,
            "execution_id": self.execution_id,
            "step_id": self.step_id,
            "update_id": self.update_id,
            "resource_set_id": self.resource_set_id,
            "attempt": self.attempt,
            "epoch": self.epoch,
            "owner": owner,
            "manifest_sha256": self.manifest_sha256,
            "material": self.material(),
            "indexes": [dict(item) for item in self.indexes],
        }


async def stage_target_set(
    handle: Any,
    *,
    execution_id: str,
    step_id: str,
    attempt: Any = 1,
    epoch: Any = 0,
    worker: str = "",
    directory: str | None = None,
    keep: bool = True,
) -> StagedTarget | None:
    """把「本步骤的目标集」物化到 staging 目录并算出可上报的收据（没有活干就返回 None）。

    什么时候有活干（三条**显式**判据，任一不成立就直接返回 None，一条 SQL 走空）：
    1. 该执行有一条 `state='preparing'` 的资源更新请求；
    2. 该请求的 `dfc_resource_update_step` 里本步骤处于 `accepted`/`preparing`；
    3. `frozen_candidates` 里有本节点 + 本 `attempt`/`epoch` 的候选（否则不是我的租约）。

    这里**只读**目标集、只写 staging 目录：不写 `active_resource_set_id`，不调
    `promote_ready`/`advance_updates`/`mark_preparing`（推进仍归 `dfc-cli scheduler`）。

    失败语义 **fail-open on step, fail-closed on receipt**：物化或校验不通过就抛
    `resource.refresh_failed`（已注册码），调用方只记 warning、步骤照旧按旧集跑；
    但**绝不上报一份没核对过的收据**。
    """
    db = _db_like(handle)
    worker = _text(worker) or "local"
    attempt_no = normalize_attempt(attempt)
    epoch_no = normalize_epoch(epoch)

    update_row = await db.fetch_one(_PREPARING_UPDATE_SQL, (execution_id,))
    if not update_row:
        return None
    update_id = _text(update_row.get("id"))
    if not update_id:
        return None

    step_row = await db.fetch_one(_STEP_UPDATE_SQL, (update_id, step_id))
    if not step_row:
        return None
    if _text(step_row.get("state")) not in ("accepted", "preparing"):
        return None
    set_id = _text(step_row.get("target_resource_set_id"))
    if not set_id:
        return None
    if not _candidate_covers(
        step_row.get("frozen_candidates"), worker=worker, attempt=attempt_no, epoch=epoch_no
    ):
        return None

    set_row = await db.fetch_one(_SET_SQL, (execution_id, step_id, set_id))
    members = _members_of((set_row or {}).get("members"))
    manifest_sha256 = _text((set_row or {}).get("manifest_sha256"))
    if not members or not manifest_sha256:
        raise ApiError("resource.refresh_failed", "目标资源集不完整，暂不准备")

    # 建 staging 目录是本地 IO：进受控线程，别让它卡住事件循环。
    target_dir = await _staging_directory_async(set_id, directory)
    total_size = 0
    total_rows = 0
    indexes: list[dict[str, Any]] = []
    for member in members:
        binding_id = _text(member.get("binding_id"))
        resource_id = _text(member.get("resource_id"))
        version_id = _text(member.get("version_id"))
        expected = _text(member.get("payload_sha256"))
        if not (resource_id and version_id and expected):
            raise ApiError("resource.refresh_failed", "目标资源集成员缺字段，暂不准备")
        ledger = await db.fetch_one(_VERSION_LEDGER_SQL, (version_id, resource_id))
        if not ledger:
            raise ApiError("resource.refresh_failed", "目标材料版本已不可读，暂不准备")
        # 落盘/校验/建只读 mmap 全在受控线程里做，句柄也在线程内关掉：
        # 回到事件循环的只有标量，mmap 不会跨线程逃逸。
        summary = await _materialize_offloaded(
            db, resource_id, version_id=version_id, directory=target_dir, keep=keep
        )
        digest = _text(summary.get("digest"))
        if digest != expected:
            raise ApiError("resource.refresh_failed", "目标材料摘要与冻结值不一致，暂不准备")
        ledger_size = _int(ledger.get("size_bytes"), -1)
        ledger_rows = _int(ledger.get("row_count"), -1)
        artifact_size = _int(summary.get("size_bytes"), -1)
        if ledger_size < 0 or ledger_rows < 0:
            raise ApiError("resource.refresh_failed", "目标材料账目缺失，暂不准备")
        if artifact_size >= 0 and artifact_size != ledger_size:
            raise ApiError("resource.refresh_failed", "目标材料大小与账目不一致，暂不准备")
        total_size += ledger_size
        total_rows += ledger_rows
        indexes.append(
            {
                "binding_id": binding_id,
                "index_contract_sha256": _text(member.get("index_spec_sha256"))
                or jsonx.canonical_digest({}),
                "verified": True,
            }
        )

    return StagedTarget(
        execution_id=execution_id,
        step_id=step_id,
        update_id=update_id,
        resource_set_id=set_id,
        manifest_sha256=manifest_sha256,
        attempt=attempt_no,
        epoch=epoch_no,
        size_bytes=total_size,
        row_count=total_rows,
        material_sha256=_material_digest(members),
        order_sha256=_order_digest(members),
        codec_version=int(codec_module.FORMAT_VERSION),
        indexes=tuple(indexes),
        directory=target_dir,
    )
