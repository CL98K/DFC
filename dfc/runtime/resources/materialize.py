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
- `:248`（§3.2.1 快照→mmap 转换）父进程先核完整字节数与 SHA-256，再**第二趟顺序逐行
  转换**。本模块因此是两趟流式：第一趟只算摘要与字节数（路径**不 `read()` 整份**），
  第二趟用 `restricted.iter_rows` 逐行转换，行区与索引区外排到磁盘、最后按块拼成产物；
  内存峰值只跟读块与单行有关。不构造整表 `list[dict]`，也不对资源总字节/行数设门禁。
  失败分类也按 `:256` 分开：字节/类型/形状/字段不一致属于内容损坏（建议重发）；解析
  窗口、内存或磁盘不足属于**本机实现能力不足**，用 `_CAPACITY` 文案，既不标成「不可
  解码」，也不建议重发同一个版本。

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
import io
import json
import mmap
import os
import pickle
import re
import struct
import tempfile
import threading
import weakref
from typing import Any, BinaryIO, Iterator, NoReturn, Sequence

from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources.restricted import (
    ResourceWorksetError,
    RestrictedPickleError,
    iter_rows,
    loads_row,
)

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
#: 本机能力不足（解析窗口/内存/磁盘）——**不是**内容损坏，不得建议重发同一版本（§3.2.3）
_CAPACITY = "资源版本只读物化失败：{reason}"
#: 读取期环境故障（映射失败、映射中途失效、EIO）——同样不是内容损坏，也不建议重发
_IO_FAULT = "资源版本只读物化读取失败：{reason}"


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
#: 单次顺序读写的块大小：两趟都按块走，任何一步都不把整份快照读进内存（§3.2.1）。
_READ_CHUNK = 1 << 20


def _open_payload(payload: Any) -> tuple[BinaryIO, bool]:
    """打开待物化的快照字节；返回 `(file, 是否由调用方负责关闭)`。

    接受字节、已落盘的快照文件路径与已打开的文件对象。路径**不做 `read()`**：第一趟按
    块算摘要，第二趟再逐行转换——「先读完整份再解码」正是 §3.2.1 明令禁止的做法。
    """
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return io.BytesIO(bytes(payload)), True
    if isinstance(payload, (str, os.PathLike)):
        path = os.fspath(payload)
        try:
            return open(path, "rb", buffering=_READ_CHUNK), True
        except OSError:
            _fail(f"{_MISSING}（无法读取待物化的快照字节）")
    if callable(getattr(payload, "read", None)):
        return payload, False
    _fail(_MISSING)


def _digest_stream(source: BinaryIO) -> tuple[str, int]:
    """第一趟：顺序读完整份字节，只留下 SHA-256 与字节数（内容不驻留）。"""
    digest = hashlib.sha256()
    size = 0
    while True:
        chunk = source.read(_READ_CHUNK)
        if not chunk:
            break
        digest.update(chunk)
        size += len(chunk)
    return digest.hexdigest(), size


class _Spool:
    """第二趟的磁盘外排：边写边算摘要，内容不驻留内存（§3.2.1 的「索引外排」）。"""

    __slots__ = ("path", "size", "digest", "_file")

    def __init__(self, *, prefix: str, directory: str) -> None:
        self.path = ""
        self.size = 0
        self.digest = hashlib.sha256()
        self._file: BinaryIO | None = None
        try:
            fd, path = tempfile.mkstemp(prefix=prefix, suffix=".tmp", dir=directory)
            self._file = os.fdopen(fd, "wb")
        except MemoryError:
            _fail(_WRITE_FAILED.format(reason="内存不足"))
        except OSError as exc:
            _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))
        self.path = path

    def write(self, blob: bytes) -> None:
        try:
            self._file.write(blob)  # type: ignore[union-attr]
        except MemoryError:
            _fail(_WRITE_FAILED.format(reason="内存不足"))
        except OSError as exc:
            _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))
        self.digest.update(blob)
        self.size += len(blob)

    def hexdigest(self) -> str:
        return self.digest.hexdigest()

    def finish(self) -> None:
        """flush + fsync：拼接产物前把外排内容真正落到磁盘。"""
        try:
            self._file.flush()  # type: ignore[union-attr]
            os.fsync(self._file.fileno())  # type: ignore[union-attr]
        except OSError as exc:
            _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))

    def discard(self) -> None:
        """关闭并删掉外排文件（拼接成功后与任何失败路径都走这里）。"""
        handle, self._file = self._file, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass
        if self.path:
            _unlink_quiet(self.path)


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


def _convert(
    source: BinaryIO,
    *,
    resource_id: str,
    version_id: str,
    columns: Sequence[str] | None,
    directory: str,
    digest: str,
    size_bytes: int,
) -> tuple[bytes, _Spool, _Spool]:
    """第二趟：逐行转换、外排索引与行区，再按同一口径生成 header（§3.2.1）。

    返回 `(header 字节, 索引外排, 行区外排)`。用 `restricted.iter_rows` 而不是
    `codec.decode`，两个原因：整表解码会先拼出完整的 `list[dict]`；而 `codec.CodecError`
    把「当前解析窗口不够用」和「字节坏了」折成同一个异常，§3.2.3 要求分开报。
    """
    registered = tuple(str(name) for name in (columns or ()))
    observed: dict[str, None] = {}  # 保序：首次出现的列序（与 `codec.columns_of` 同口径）
    kinds: dict[str, set[str]] = {name: set() for name in registered}
    row_count = 0
    cursor = 0
    index = _Spool(prefix=".dfc-mat-index-", directory=directory)
    rows = _Spool(prefix=".dfc-mat-rows-", directory=directory)
    try:
        for row in iter_rows(source):
            for key, value in row.items():
                name = str(key)
                observed.setdefault(name, None)
                kinds.setdefault(name, set()).add(_type_name(value))
                if registered and name not in registered:
                    # §3.2.5 步骤 3：登记列之外出现新列就是换了材料
                    _fail(_FIELD)
            blob = _row_bytes(row)
            index.write(_INDEX_RECORD.pack(cursor, len(blob)))
            rows.write(blob)
            cursor += len(blob)
            row_count += 1
        index.finish()
        rows.finish()

        names: tuple[str, ...] = registered or tuple(observed)
        meta = {
            "artifact_format": ARTIFACT_FORMAT,
            "codec_version": codec.FORMAT_VERSION,
            "resource_id": str(resource_id),
            "version_id": str(version_id),
            # 与 `dfc_resource_version.sha256` 同口径（`codec.digest(payload)`），第一趟流式算出
            "sha256": digest,
            "size_bytes": size_bytes,
            "row_count": row_count,
            "columns": list(names),
            "columns_observed": list(observed),
            "column_types": {name: sorted(kinds.get(name, set())) for name in names},
            "index_sha256": index.hexdigest(),
            "rows_sha256": rows.hexdigest(),
        }
        header_blob = json.dumps(meta, ensure_ascii=False, sort_keys=True).encode("utf-8")
        header = _HEADER.pack(MAGIC, len(header_blob), ARTIFACT_FORMAT, index.size, rows.size)
    except ResourceWorksetError:
        index.discard()
        rows.discard()
        _fail(_CAPACITY.format(reason="当前解析/外排工作集超过本机实现上限"))
    except MemoryError:
        index.discard()
        rows.discard()
        _fail(_CAPACITY.format(reason="内存不足"))
    except RestrictedPickleError:
        index.discard()
        rows.discard()
        _fail(_UNDECODABLE)
    except BaseException:
        index.discard()
        rows.discard()
        raise
    return header + header_blob, index, rows


def _io_reason(exc: OSError) -> str:
    """把 OSError 折成粗粒度中文原因（不带路径、不带 errno 文本）。"""
    if exc.errno == errno.ENOSPC:
        return "磁盘空间不足"
    if exc.errno == errno.EROFS:
        return "文件系统只读"
    if exc.errno in (errno.EACCES, errno.EPERM):
        return "没有写入权限"
    if exc.errno == errno.EIO:
        return "设备读写出错"
    return "文件写入失败"


def _read_reason(exc: OSError) -> str:
    """读侧原因（不带路径、不带 errno 数字）：映射读故障不等于写故障。"""
    if exc.errno == errno.EIO:
        return "设备读取出错"
    if exc.errno in (errno.ENOMEM, errno.ENOSPC):
        return "所需内存或页面缓冲不足"
    return "映射读取出错"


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


def _copy_into(destination: BinaryIO, path: str, length: int) -> None:
    """把外排文件按块拷进产物：产物再大，内存里也只有这一个读块。"""
    remaining = length
    with open(path, "rb", buffering=_READ_CHUNK) as source:
        while remaining > 0:
            chunk = source.read(min(_READ_CHUNK, remaining))
            if not chunk:
                raise OSError(errno.EIO, "外排临时文件提前结束")
            destination.write(chunk)
            remaining -= len(chunk)


def _region_sha256(mm: mmap.mmap, offset: int, length: int) -> str:
    """分块计算映射区某一段的 SHA-256（打开期校验用，不整段复制）。"""
    digest = hashlib.sha256()
    remaining = int(length)
    cursor = int(offset)
    while remaining > 0:
        span = min(_READ_CHUNK, remaining)
        digest.update(mm[cursor:cursor + span])
        cursor += span
        remaining -= span
    return digest.hexdigest()


def _write_artifact(
    *,
    target: str,
    header: bytes,
    index_path: str,
    index_len: int,
    rows_path: str,
    rows_len: int,
) -> None:
    """同目录临时文件 + `os.replace` 原子就绪，落盘后把产物置为只读（§3.2.4/§3.2.1）。

    行区与索引区已经是磁盘上的外排文件，这里按块拼接后一次 `replace`：内存里只有
    header（很小），落盘前的可见性由临时文件保证。
    """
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
            _copy_into(handle, index_path, index_len)
            _copy_into(handle, rows_path, rows_len)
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
            try:
                mm = mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ)
            except MemoryError:
                _fail(_CAPACITY.format(reason="映射只读物化文件所需内存不足"))
            except OSError as exc:
                _fail(_CAPACITY.format(reason=f"映射只读物化文件失败（{_read_reason(exc)}）"))
            if verify:
                # 分块哈希：映射区整段切片会临时复制出与 payload 同阶的 bytes，把峰值
                # 重新拉回「整份读入」的量级（§3.2.1 要求峰值只随当前批共增长）。
                if _region_sha256(mm, index_offset, index_len) != str(
                    meta.get("index_sha256") or ""
                ):
                    _fail(_ARTIFACT_BAD)
                if _region_sha256(mm, rows_offset, rows_len) != str(
                    meta.get("rows_sha256") or ""
                ):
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

    def _read_region(self, offset: int, length: int) -> bytes:
        """从只读映射取一段字节。

        唯一的"读映射"接缝：分类测试在这里注入 ENOSPC/EIO/映射失效，避免另造一条
        不经过真实读路径的假分支。
        """
        return self._mm[offset : offset + length]

    def read_row(self, index: int) -> dict[str, Any]:
        """读第 `index` 行（0 起，支持负数）；只解这一段字节，不扫全表。"""
        self._ensure_open()
        position = int(index)
        if position < 0:
            position += self.row_count
        if not 0 <= position < self.row_count:
            raise IndexError(f"行号超出范围：0..{self.row_count - 1}，请求 {index}")
        try:
            offset, length = _INDEX_RECORD.unpack(
                self._read_region(
                    self._index_offset + position * _INDEX_RECORD.size, _INDEX_RECORD.size
                )
            )
            start = self._rows_offset + int(offset)
            blob = self._read_region(start, int(length))
        except OSError as exc:
            # 映射在中途失效（基础文件被截断/换盘、页读 EIO）：可诊断，但仍是环境故障，
            # 不能报成内容损坏（§3.2.3）
            _fail(_IO_FAULT.format(reason=f"产物映射读取失败（{_read_reason(exc)}）"))
        except (ValueError, struct.error):
            _fail(_IO_FAULT.format(reason="产物映射已失效（基础文件被截断或卸载）"))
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
    payload: bytes | bytearray | memoryview | str | os.PathLike[str] | BinaryIO,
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

    `payload` 是字节、已落盘的快照文件路径，或已经打开的可重读字节流。两趟流式：第一趟
    只算 SHA-256 与字节数并与登记值核对（不一致硬失败，转换前停下，§3.2.3/§3.2.4），
    第二趟逐行转换 + 外排，再按块拼成产物。同名产物已存在且核验通过时直接复用——同一
    版本重复准备不重写文件，也就不会打扰正在读它的其它进程。
    """
    source, owned = _open_payload(payload)
    index: _Spool | None = None
    rows: _Spool | None = None
    try:
        digest, size = _digest_stream(source)
        if not size:
            _fail(_MISSING)
        if sha256 is not None and digest != str(sha256).strip().lower():
            _fail(_MISMATCH)
        if size_bytes is not None and int(size_bytes) != size:
            _fail(_MISMATCH)

        target = artifact_path(
            resource_id=resource_id, version_id=version_id, sha256=digest, directory=directory
        )
        if os.path.exists(target):
            try:
                existing = MaterializedVersion._open(target, keep=keep, verify=True)
            except ApiError:
                existing = None
            if existing is not None:
                if (
                    existing.digest == digest
                    and existing.version_id == str(version_id)
                    and existing.resource_id == str(resource_id)
                ):
                    _register_built(target)
                    return existing
                existing.close()

        # 外排文件与产物同目录（同一块盘、同一套权限），目录必须先建出来
        work_directory = os.path.dirname(target) or "."
        try:
            os.makedirs(work_directory, exist_ok=True)
        except OSError as exc:
            _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))

        # 第二趟：回到起点按块重读，逐行转换（不重读、不 seek 的源无法流式处理）
        try:
            source.seek(0)
        except (AttributeError, OSError):
            _fail(_WRITE_FAILED.format(reason="待物化的字节流不可重读"))
        header, index, rows = _convert(
            source,
            resource_id=resource_id,
            version_id=version_id,
            columns=columns,
            directory=work_directory,
            digest=digest,
            size_bytes=size,
        )
        _write_artifact(
            target=target,
            header=header,
            index_path=index.path,
            index_len=index.size,
            rows_path=rows.path,
            rows_len=rows.size,
        )
        _register_built(target)
        return MaterializedVersion._open(target, keep=keep, verify=True)
    finally:
        for spool in (index, rows):
            if spool is not None:
                spool.discard()
        if owned:
            source.close()


def open_artifact(
    path: str | os.PathLike[str], *, keep: bool = False, verify: bool = True
) -> MaterializedVersion:
    """打开已存在的产物（子进程读父进程准备的同一份文件时用这个）。

    `verify=True` 会复核索引与行区摘要（改一个字节就失败）；`verify=False` 只校验定长头
    与区域边界，适合「父进程刚校验过、子进程要尽快映射」的路径。
    """
    return MaterializedVersion._open(os.fspath(path), keep=keep, verify=verify)


atexit.register(cleanup_unpinned)
