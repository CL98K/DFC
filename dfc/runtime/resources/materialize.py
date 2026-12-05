"""资源版本的只读物化：一份冻结版本 → 本机只读 mmap 文件 + 完整行索引（D-160 / §3.2）。

设计依据（`docs/design/数织云DFC架构设计.md`）：

- `:226-231`（§3.2.1）每台 worker 机按版本生成只读 mmap 快照文件与查找索引，
  step 子进程只读映射，**不得修改源文件**；父进程校验内容摘要、管理引用与文件生命周期；
  **不设单资源或整机总容量上限、不提供缓存容量配置**，引用中的版本不淘汰。
- `:232`（§3.2.2）不以资源大小作缓存门禁：本模块因此没有任何行数/字节数/容量判断，
  只在真正分配或落盘失败时硬失败。
- `:250-258`（§3.2.5 步骤 3 后台准备）在全部冻结候选节点准备新材料与只读 mmap，
  **保持旧句柄可用**：产物文件名带「资源 + 冻结版本 + 源摘要」，新版本只会落成新文件，
  旧版本文件不会被替换，旧句柄在 `close()` 之前一直可读。
- `:270`（§3.2.4）父进程从 PostgreSQL 读取精确版本材料，**校验 SHA-256 后原子生成只读
  mmap**；子进程仅映射并通过读接口访问。原子性由「同目录临时文件 + `os.replace`」保证，
  打开产物的进程永远只会看到完整文件或没有文件。
- `:256`（§3.2.3）索引构建、分配或落盘失败时**停止本次操作**，保留旧可用版本并报告
  脱敏原因。本模块把失败统一折成 `ApiError("common.internal_error", …)`：错误文案只说
  粗粒度原因（内存不足 / 磁盘空间不足 / 无写入权限 / 文件写入失败），不带路径、不带
  异常文本，符合 `dfc/common/errors.py` 开头 §3.3 的「不得把异常文本、绝对路径当 message」。

## 产物布局（一个小端二进制文件，整份只映射一次）

```
0   8   magic  b"DFCMATL1"
8   4   uint32 header_len
12  4   uint32 artifact_format（= ARTIFACT_FORMAT）
16  8   uint64 index_len
24  8   uint64 rows_len
32      header（UTF-8 JSON，长度 header_len）
32+h    index（每行一条 <QQ>：行字节在 rows 区内的偏移、长度）
32+h+i  rows（每行一份规范化 pickle 字节，首尾相接）
```

行区按行独立编码（键排序 + `codec.PICKLE_PROTOCOL`，与 `codec.encode` 同款规范化），
因此第 N 行可以只解那一行的字节——这正是「随机访问不全量扫描」的实现方式，而
`dfc_resource_version.payload` 是一整条 pickle 流，没有可切分的行边界。

摘要口径与库里一致：header 的 `sha256` 就是 `dfc_resource_version.sha256`
（`codec.digest(payload)`），落盘前由调用方（`store.materialize_version`）用
`verify_payload_bytes` 与登记值核对过；header 另记 `index_sha256` 与 `rows_sha256`
两个产物自身摘要，打开时逐个复核，文件被改一个字节就会被发现。

## 生命周期

产物默认落在 `DFC_RESOURCE_MMAP_DIR`，未配置时落到共享数据目录下的 `data/dfc-resource-mmap/`
（由 `config.DATA_DIR` 推出，父进程与子进程必须算出同一个路径）。
`keep=False` 的句柄在 `close()` 时尽力删除产物；进程退出时
`atexit` 还会清理本进程生成且未 `retain()` 的产物。删除一律「尽力而为」：别的进程还
映射着同一个文件时（Windows 会拒绝删除），保留文件比让读取方崩溃更重要。
"""

from __future__ import annotations

import atexit
import errno
import hashlib
import json
import mmap
import os
import pickle
import re
import struct
import tempfile
import threading
import weakref
from typing import Any, Iterator, NoReturn, Sequence

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources.restricted import RestrictedPickleError, loads_row

#: 产物格式版本（布局或行编码规则变了就必须加一）
ARTIFACT_FORMAT = 1

#: 产物魔数，长度固定 8 字节（与 `_HEADER` 的第一个字段对齐）
MAGIC = b"DFCMATL1"

#: 定长头：magic / header_len / format / index_len / rows_len
_HEADER = struct.Struct("<8sIIQQ")

#: 索引记录：行字节在 rows 区内的偏移与长度
_INDEX_RECORD = struct.Struct("<QQ")

#: 产物目录的环境变量（与 `DFC_*` 其它配置同风格；不配置就用系统临时目录）
ENV_DIR = "DFC_RESOURCE_MMAP_DIR"

_DIR_NAME = "dfc-resource-mmap"
_SLUG_UNSAFE = re.compile(r"[^0-9A-Za-z_.-]")

# 对外文案（脱敏：不含路径、不含异常文本、不含异常类名）——§3.3 与 §3.2.3
_MISSING = "资源版本内容缺失（请重新发布该资源）"
_MISMATCH = "资源版本内容校验未通过（请重新发布该资源）"
_UNDECODABLE = "资源版本内容不可解码（请重新发布该资源）"
_FIELD = "资源版本字段与登记列不一致（请重新发布该资源）"
_ARTIFACT_BAD = "资源版本只读物化文件校验未通过（请重新发布该资源）"
_ARTIFACT_MISSING = "资源版本只读物化文件不存在（请重新生成该资源版本）"
_WRITE_FAILED = "资源版本只读物化失败：{reason}"


def _fail(message: str) -> NoReturn:
    """物化链路的失败一律是服务端内部故障（`common.internal_error`，500）。

    不新造错误码：`dfc/common/errors.py` 没有物化/mmap 专用码，而 §3.2.3 要求的是
    「停止本次操作 + 报告脱敏原因」，不是让客户改参数。先例见
    `dfc/services/resource/dictionary.py:3115-3132`（`ResourceError` → 同一个码）。
    """
    raise ApiError("common.internal_error", message)


# --------------------------------------------------------------------------- #
# 目录与文件名
# --------------------------------------------------------------------------- #
def default_directory() -> str:
    """产物/清单目录：`DFC_RESOURCE_MMAP_DIR` 优先，否则系统临时目录下的 `dfc-resource-mmap/`。

    默认系统 temp 是 `docs/design/部署与运维.md:231` 的约定（`DFC_RESOURCE_MMAP_DIR`
    默认系统 temp/dfc-resource-mmap），生产部署要显式指定到**两侧共享**的绝对路径。
    跨主机部署（Windows 派工 + WSL/远程执行）下两侧 temp 各自独立，父进程写下的清单
    子进程读不到；这时由计划里的 `input_manifest_dir` 把父进程实际用过的目录带过去
    （见 `dfc/runtime/step/resource_input.py`），不靠猜默认目录。
    """
    configured = os.environ.get(ENV_DIR, "").strip()
    if configured:
        return configured
    return os.path.join(tempfile.gettempdir(), _DIR_NAME)


def _slug(value: Any) -> str:
    text = _SLUG_UNSAFE.sub("_", str(value or "")).strip("._-")
    return text[:80] or "x"


def artifact_filename(*, resource_id: str, version_id: str, sha256: str) -> str:
    """产物文件名：资源 + **冻结版本** + 源摘要前缀（版本与摘要都在名字里，§3.2.5）。"""
    return f"{_slug(resource_id)}--{_slug(version_id)}--{str(sha256)[:16]}.mmap"


def artifact_path(
    *,
    resource_id: str,
    version_id: str,
    sha256: str,
    directory: str | os.PathLike[str] | None = None,
) -> str:
    """产物的绝对路径（不创建目录、不碰磁盘）。"""
    base = os.fspath(directory) if directory is not None else default_directory()
    return os.path.abspath(
        os.path.join(
            base, artifact_filename(resource_id=resource_id, version_id=version_id, sha256=sha256)
        )
    )


# --------------------------------------------------------------------------- #
# 生成
# --------------------------------------------------------------------------- #
def _payload_bytes(payload: Any) -> bytes:
    """接受字节、字节视图，或「已经落盘的 payload 文件路径」。"""
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return bytes(payload)
    if isinstance(payload, (str, os.PathLike)):
        path = os.fspath(payload)
        try:
            with open(path, "rb") as handle:
                return handle.read()
        except OSError:
            _fail(f"{_MISSING}（无法读取待物化的快照字节）")
    _fail(_MISSING)


def _row_bytes(row: dict[str, Any]) -> bytes:
    """单行的规范化字节：键排序 + protocol 5，与 `codec.encode` 的规范化规则同款。

    不复用 `codec.encode` 是因为它一次吞整表、产出一条流，而行区要的是「一行一段」。
    规范化规则必须和它逐字一致，否则同一个版本在不同路径上会得到不同的行字节。
    """
    return pickle.dumps({str(key): row[key] for key in sorted(row)}, protocol=codec.PICKLE_PROTOCOL)


def _type_name(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "bytes"
    if isinstance(value, dict):
        return "dict"
    if isinstance(value, (list, tuple)):
        return "list"
    return type(value).__name__


def _column_types(rows: Sequence[dict[str, Any]], columns: Sequence[str]) -> dict[str, list[str]]:
    """每列实际出现过的类型名（排序去重）；空列给空列表，不猜。"""
    seen: dict[str, set[str]] = {str(name): set() for name in columns}
    for row in rows:
        for key, value in row.items():
            seen.setdefault(str(key), set()).add(_type_name(value))
    return {name: sorted(kinds) for name, kinds in seen.items()}


def _build(
    data: bytes,
    *,
    resource_id: str,
    version_id: str,
    columns: Sequence[str] | None,
) -> tuple[bytes, bytes, bytes]:
    """解码一次、按行切段、建索引；返回 (header, index, rows)。"""
    try:
        rows = codec.decode(data)
    except codec.CodecError:
        _fail(_UNDECODABLE)

    registered = tuple(str(name) for name in (columns or ()))
    observed = codec.columns_of(rows)
    if registered:
        # §3.2.5 步骤 3：准备阶段严格核对字段身份，登记列之外出现新列就是换了材料
        unknown = [name for name in observed if name not in registered]
        if unknown:
            _fail(_FIELD)
        names: tuple[str, ...] = registered
    else:
        names = observed

    index = bytearray()
    parts: list[bytes] = []
    cursor = 0
    for row in rows:
        blob = _row_bytes(row)
        index += _INDEX_RECORD.pack(cursor, len(blob))
        parts.append(blob)
        cursor += len(blob)
    rows_blob = b"".join(parts)
    index_blob = bytes(index)

    meta = {
        "artifact_format": ARTIFACT_FORMAT,
        "codec_version": codec.FORMAT_VERSION,
        "resource_id": str(resource_id),
        "version_id": str(version_id),
        # 与 `dfc_resource_version.sha256` 同口径（`codec.digest(payload)`）
        "sha256": codec.digest(data),
        "size_bytes": len(data),
        "row_count": len(rows),
        "columns": list(names),
        "columns_observed": list(observed),
        "column_types": _column_types(rows, names),
        "index_sha256": hashlib.sha256(index_blob).hexdigest(),
        "rows_sha256": hashlib.sha256(rows_blob).hexdigest(),
    }
    header_blob = json.dumps(meta, ensure_ascii=False, sort_keys=True).encode("utf-8")
    header = _HEADER.pack(MAGIC, len(header_blob), ARTIFACT_FORMAT, len(index_blob), len(rows_blob))
    return header + header_blob, index_blob, rows_blob


def _io_reason(exc: OSError) -> str:
    """把 OSError 折成粗粒度中文原因（不带路径、不带 errno 文本）。"""
    if exc.errno == errno.ENOSPC:
        return "磁盘空间不足"
    if exc.errno == errno.EROFS:
        return "文件系统只读"
    if exc.errno in (errno.EACCES, errno.EPERM):
        return "没有写入权限"
    return "文件写入失败"


def _unlink_quiet(path: str) -> bool:
    """尽力删除产物；返回是否删掉。

    Windows 不允许删除只读文件（`PermissionError`），而产物按设计就是 0o444，所以先放开
    写位再删——这一步只影响「即将被回收」的文件，不影响任何还在读它的映射。
    """
    try:
        os.chmod(path, 0o666)
    except OSError:
        pass
    try:
        os.unlink(path)
        return True
    except OSError:
        return False


def _write_artifact(*, target: str, header: bytes, index: bytes, rows: bytes) -> None:
    """同目录临时文件 + `os.replace` 原子就绪，落盘后把产物置为只读（§3.2.4/§3.2.1）。"""
    directory = os.path.dirname(target) or "."
    try:
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".dfc-mat-", suffix=".tmp", dir=directory)
    except MemoryError:
        _fail(_WRITE_FAILED.format(reason="内存不足"))
    except OSError as exc:
        _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))

    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(header)
            handle.write(index)
            handle.write(rows)
            handle.flush()
            os.fsync(handle.fileno())
        # 只读在替换之前设：任何进程都只能看到「完整的只读产物」
        os.chmod(tmp, 0o444)
        if os.path.exists(target):
            # 只读目标在 Windows 上无法被 os.replace 覆盖，先放开写位再替换
            try:
                os.chmod(target, 0o666)
            except OSError:
                pass
        os.replace(tmp, target)
    except MemoryError:
        _unlink_quiet(tmp)
        _fail(_WRITE_FAILED.format(reason="内存不足"))
    except OSError as exc:
        _unlink_quiet(tmp)
        _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))


# --------------------------------------------------------------------------- #
# 句柄
# --------------------------------------------------------------------------- #
#: 本进程生成过的产物路径（atexit 清理未 retain 的那些）
_BUILT: set[str] = set()
#: 被 retain() 顶住、进程退出也不清理的产物路径
_RETAINED: set[str] = set()
#: path -> 仍打开着的句柄数（还有句柄时不删文件）
_OPEN_COUNT: dict[str, int] = {}
_REGISTRY_LOCK = threading.Lock()


def _register_built(path: str) -> None:
    with _REGISTRY_LOCK:
        _BUILT.add(path)


def retain_artifact(path: str) -> None:
    """顶住一份产物：进程退出时不清理它（引用还没释放的版本必须有这一句）。"""
    with _REGISTRY_LOCK:
        _RETAINED.add(os.path.abspath(path))


def release_artifact(path: str) -> None:
    """解除 `retain_artifact` 的顶住（引用释放后按保留策略回收）。"""
    with _REGISTRY_LOCK:
        _RETAINED.discard(os.path.abspath(path))


def cleanup_unpinned() -> int:
    """清理本进程生成、未 retain、也没有打开句柄的产物；返回删掉的个数。

    挂在 `atexit` 上（模块末尾已注册）。删除是尽力而为：文件被别的进程映射着时
    Windows 会拒绝，这里吞掉异常而不是让进程退出路径报错。
    """
    with _REGISTRY_LOCK:
        candidates = sorted(_BUILT - _RETAINED)
    removed = 0
    for path in candidates:
        with _REGISTRY_LOCK:
            if _OPEN_COUNT.get(path):
                continue
        if _unlink_quiet(path):
            removed += 1
        with _REGISTRY_LOCK:
            _BUILT.discard(path)
    return removed


class MaterializedVersion:
    """一份只读物化产物的句柄（§3.2.4「版本句柄」）。

    只读两件事：索引（行偏移/长度）与行字节。`row_count` / `columns` / `digest` 在打开
    时从 header 读出，`read_row(i)` 只解第 i 行那一段字节，`iter_rows()` 顺序走同一批
    字节——两条路径读到的是同一份 mmap 内容，不会出现「随机访问与全量扫描不一致」。
    """

    __slots__ = (
        "__weakref__",
        "_path",
        "_file",
        "_mm",
        "_meta",
        "_index_offset",
        "_rows_offset",
        "_artifact_bytes",
        "_closed",
        "_keep",
        "_lock",
        "_finalizer",
    )

    def __init__(self, *_ignored: Any, **_kwargs: Any) -> None:
        raise TypeError("请用 materialize() / open_artifact() 打开物化产物")

    @classmethod
    def _open(cls, path: str, *, keep: bool, verify: bool) -> "MaterializedVersion":
        absolute = os.path.abspath(path)
        try:
            handle = open(absolute, "rb")
        except OSError:
            _fail(_ARTIFACT_MISSING)
        mm = None
        try:
            head = handle.read(_HEADER.size)
            if len(head) != _HEADER.size:
                _fail(_ARTIFACT_BAD)
            magic, header_len, artifact_format, index_len, rows_len = _HEADER.unpack(head)
            if magic != MAGIC or artifact_format != ARTIFACT_FORMAT:
                _fail(_ARTIFACT_BAD)
            artifact_bytes = os.fstat(handle.fileno()).st_size
            index_offset = _HEADER.size + header_len
            rows_offset = index_offset + index_len
            if rows_offset + rows_len != artifact_bytes:
                _fail(_ARTIFACT_BAD)
            handle.seek(_HEADER.size)
            header_blob = handle.read(header_len)
            if len(header_blob) != header_len:
                _fail(_ARTIFACT_BAD)
            try:
                meta = json.loads(header_blob.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                _fail(_ARTIFACT_BAD)
            if not isinstance(meta, dict):
                _fail(_ARTIFACT_BAD)
            row_count = int(meta.get("row_count") or 0)
            if row_count < 0 or row_count * _INDEX_RECORD.size != index_len:
                _fail(_ARTIFACT_BAD)
            mm = mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ)
            if verify:
                index_blob = mm[index_offset:rows_offset]
                if hashlib.sha256(index_blob).hexdigest() != str(meta.get("index_sha256") or ""):
                    _fail(_ARTIFACT_BAD)
                rows_blob = mm[rows_offset:rows_offset + rows_len]
                if hashlib.sha256(rows_blob).hexdigest() != str(meta.get("rows_sha256") or ""):
                    _fail(_ARTIFACT_BAD)
        except BaseException:
            try:
                if mm is not None:
                    mm.close()
            finally:
                handle.close()
            raise

        instance = object.__new__(cls)
        instance._path = absolute
        instance._file = handle
        instance._mm = mm
        instance._meta = meta
        instance._index_offset = index_offset
        instance._rows_offset = rows_offset
        instance._artifact_bytes = artifact_bytes
        instance._closed = False
        instance._keep = bool(keep)
        instance._lock = threading.Lock()
        instance._finalizer = weakref.finalize(instance, _release_on_collect, absolute)
        with _REGISTRY_LOCK:
            _OPEN_COUNT[absolute] = _OPEN_COUNT.get(absolute, 0) + 1
        if keep:
            retain_artifact(absolute)
        return instance

    # -- 只读属性 --------------------------------------------------------- #
    @property
    def mmap_path(self) -> str:
        """产物文件的绝对路径（子进程按它映射同一份文件）。"""
        return self._path

    @property
    def resource_id(self) -> str:
        return str(self._meta.get("resource_id") or "")

    @property
    def version_id(self) -> str:
        return str(self._meta.get("version_id") or "")

    @property
    def digest(self) -> str:
        """源快照摘要，与 `dfc_resource_version.sha256` 同口径。"""
        return str(self._meta.get("sha256") or "")

    @property
    def index_digest(self) -> str:
        return str(self._meta.get("index_sha256") or "")

    @property
    def rows_digest(self) -> str:
        return str(self._meta.get("rows_sha256") or "")

    @property
    def size_bytes(self) -> int:
        """源 payload 的字节数（登记值，不是产物文件大小）。"""
        return int(self._meta.get("size_bytes") or 0)

    @property
    def artifact_bytes(self) -> int:
        return self._artifact_bytes

    @property
    def row_count(self) -> int:
        return int(self._meta.get("row_count") or 0)

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(str(name) for name in (self._meta.get("columns") or ()))

    @property
    def column_types(self) -> dict[str, list[str]]:
        raw = self._meta.get("column_types") or {}
        return {str(name): [str(kind) for kind in kinds] for name, kinds in raw.items()}

    @property
    def keep(self) -> bool:
        """进程当前是否顶住这份产物（以注册表为准，`release_artifact` 之后即为 False）。"""
        with _REGISTRY_LOCK:
            return self._path in _RETAINED

    @property
    def closed(self) -> bool:
        return self._closed

    def __len__(self) -> int:
        return self.row_count

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return (
            f"<MaterializedVersion {self.resource_id}/{self.version_id}"
            f" rows={self.row_count} {state} path={self._path}>"
        )

    # -- 读 --------------------------------------------------------------- #
    def _ensure_open(self) -> None:
        if self._closed:
            raise ValueError("物化句柄已关闭")

    def read_row(self, index: int) -> dict[str, Any]:
        """读第 `index` 行（0 起，支持负数）；只解这一段字节，不扫全表。"""
        self._ensure_open()
        position = int(index)
        if position < 0:
            position += self.row_count
        if not 0 <= position < self.row_count:
            raise IndexError(f"行号超出范围：0..{self.row_count - 1}，请求 {index}")
        offset, length = _INDEX_RECORD.unpack_from(
            self._mm, self._index_offset + position * _INDEX_RECORD.size
        )
        start = self._rows_offset + int(offset)
        blob = self._mm[start:start + int(length)]
        if len(blob) != int(length):
            _fail(_ARTIFACT_BAD)
        try:
            row = loads_row(blob)
        except RestrictedPickleError:  # noqa: PERF203 - 坏字节只可能是产物损坏，统一折成内部故障
            _fail(_UNDECODABLE)
        if not isinstance(row, dict):
            _fail(_UNDECODABLE)
        return dict(row)

    def iter_rows(self) -> Iterator[dict[str, Any]]:
        """顺序遍历全部行（与 `read_row(i)` 走同一批字节）。"""
        self._ensure_open()
        for position in range(self.row_count):
            yield self.read_row(position)

    # -- 生命周期 --------------------------------------------------------- #
    def retain(self) -> "MaterializedVersion":
        """顶住产物：本句柄关闭或进程退出都不删它（还有引用时用）。"""
        with self._lock:
            self._keep = True
        retain_artifact(self._path)
        return self

    def close(self) -> None:
        """关闭映射；未 retain 的产物尽力删除（§3.2「引用释放后按保留策略回收」）。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._mm.close()
            except (BufferError, ValueError):
                pass
            try:
                self._file.close()
            except OSError:
                pass
            with _REGISTRY_LOCK:
                remaining = _OPEN_COUNT.get(self._path, 0) - 1
                if remaining > 0:
                    _OPEN_COUNT[self._path] = remaining
                else:
                    _OPEN_COUNT.pop(self._path, None)
                kept = self._path in _RETAINED
            # 是否保留以注册表为准：`release_artifact` 之后即使打开时 keep=True 也要回收
            if not kept:
                _unlink_quiet(self._path)
                with _REGISTRY_LOCK:
                    _BUILT.discard(self._path)
            self._finalizer.detach()

    def __enter__(self) -> "MaterializedVersion":
        self._ensure_open()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001 - 析构里不允许抛
            pass


def _release_on_collect(path: str) -> None:
    """句柄被回收（没有显式 close）时的兜底：未 retain 就删产物，引用计数先减。"""
    with _REGISTRY_LOCK:
        remaining = _OPEN_COUNT.get(path, 0) - 1
        if remaining > 0:
            _OPEN_COUNT[path] = remaining
        else:
            _OPEN_COUNT.pop(path, None)
        kept = path in _RETAINED
    if not kept and remaining <= 0:
        if _unlink_quiet(path):
            with _REGISTRY_LOCK:
                _BUILT.discard(path)


# --------------------------------------------------------------------------- #
# 对外入口
# --------------------------------------------------------------------------- #
def materialize(
    payload: bytes | bytearray | memoryview | str | os.PathLike[str],
    *,
    resource_id: str,
    version_id: str,
    sha256: str | None = None,
    size_bytes: int | None = None,
    columns: Sequence[str] | None = None,
    directory: str | os.PathLike[str] | None = None,
    keep: bool = False,
) -> MaterializedVersion:
    """把一版冻结快照落成本机只读 mmap 产物并打开句柄（§3.2.4）。

    `payload` 是字节或已落盘的快照文件路径；给了 `sha256` / `size_bytes` 就先与登记值
    核对（不一致硬失败，落盘前停下，§3.2.3/§3.2.4）。同名产物已存在且核验通过时直接
    复用——同一版本重复准备不重写文件，也就不会打扰正在读它的其它进程。
    """
    data = _payload_bytes(payload)
    if not data:
        _fail(_MISSING)
    actual = codec.digest(data)
    if sha256 is not None and actual != str(sha256).strip().lower():
        _fail(_MISMATCH)
    if size_bytes is not None and int(size_bytes) != len(data):
        _fail(_MISMATCH)

    target = artifact_path(
        resource_id=resource_id, version_id=version_id, sha256=actual, directory=directory
    )
    if os.path.exists(target):
        try:
            existing = MaterializedVersion._open(target, keep=keep, verify=True)
        except ApiError:
            existing = None
        if existing is not None:
            if (
                existing.digest == actual
                and existing.version_id == str(version_id)
                and existing.resource_id == str(resource_id)
            ):
                _register_built(target)
                return existing
            existing.close()

    header, index, rows = _build(
        data, resource_id=resource_id, version_id=version_id, columns=columns
    )
    _write_artifact(target=target, header=header, index=index, rows=rows)
    _register_built(target)
    return MaterializedVersion._open(target, keep=keep, verify=True)


def open_artifact(
    path: str | os.PathLike[str], *, keep: bool = False, verify: bool = True
) -> MaterializedVersion:
    """打开已存在的产物（子进程读父进程准备的同一份文件时用这个）。

    `verify=True` 会复核索引与行区摘要（改一个字节就失败）；`verify=False` 只校验定长头
    与区域边界，适合「父进程刚校验过、子进程要尽快映射」的路径。
    """
    return MaterializedVersion._open(os.fspath(path), keep=keep, verify=verify)


atexit.register(cleanup_unpinned)
