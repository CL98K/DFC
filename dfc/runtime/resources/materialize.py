"""资源版本的只读物化：一份冻结版本 → 本机只读 mmap 版本目录（`dfc-resource-mmap-v1`）。

设计依据（`docs/design/数织云DFC架构设计.md:248`，§3.2.1 快照→mmap 转换）：

- 派生产物是一个**版本目录**，根下必有 `rows.bin` 与 `offsets.bin`，另有 `meta.json`
  与 JCS 的 `manifest.json`；不在根 `files` 里的只有 manifest 自己。
- `rows.bin` 顺次保存每行的**完整规范 MessagePack 行数组字节**（按冻结列序取值的数组，
  不含总 envelope、不含每行长度前缀）；`offsets.bin` 是 N+1 个小端 uint64 行偏移，首项 0、
  末项等于 `rows.bin` 长度，其余严格递增；空资源只有偏移 0。
- `manifest.json` 是 JCS（`dfc/common/jsonx.py`）UTF-8 字节，精确键
  `{format, codec_version, schema_sha256, payload_sha256, payload_size, row_count, files, indexes}`；
  `files`/`indexes` 分别按 name/binding_id 的 UTF-8 字节序排序、无重复；`payload_size`、
  `row_count` 及所有文件 `size` 都是**无前导零的非负十进制字符串**（免 JCS 数字失真），
  偏移仍是二进制 uint64；文件名是受控相对路径，不允许逃逸版本目录。
- 使用前核 manifest 身份、所有文件大小/摘要、偏移范围/末端与行数，逐行解析仍核列序。
  物理布局不影响原 payload 的 `sha256`/`size_bytes`，所以准备收据里的 `material.size`
  不变。
- 原材料摘要不符 → 转换前停下；落盘走「同目录 staging + `os.replace` 原子目录安装」，
  打开产物的进程只会看到完整目录或没有目录。旧 `DFCMATL1` 单文件产物已停用：读到即
  **失败关闭**（不嗅探回落、不自动迁移、不双读），材料本身不被改动或清除。
- 索引（`indexes`）只在显式请求时构建：每个索引入口冻结「绑定名、列、唯一性、行数、
  契约摘要、文件大小/摘要」，索引文件与行区/偏移一样进 manifest 的 `files` 统一校验；
  没有请求索引时写空数组（不构建就不声明，绝不用行偏移冒充索引）。

## 生命周期

产物默认落在 `DFC_RESOURCE_MMAP_DIR`，未配置时落到系统临时目录下的 `dfc-resource-mmap/`
（父进程与子进程必须算出同一个路径）。`keep=False` 的句柄在 `close()` 时尽力删除版本
目录；进程退出时 `atexit` 清理本进程生成且未 `retain()` 的产物。删除一律「尽力而为」：
别的进程还映射着同一份文件时（Windows 会拒绝删除），保留文件比让读取方崩溃更重要。
"""

from __future__ import annotations

import atexit
import errno
import hashlib
import io
import mmap
import os
import re
import shutil
import struct
import tempfile
import threading
import weakref
from typing import Any, BinaryIO, Iterator, Mapping, NoReturn, Sequence

import msgpack

from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.runtime.resources import capacity, codec
from dfc.runtime.resources.restricted import (
    ResourceWorksetError,
    RestrictedPickleError,
    iter_rows,
)

#: 产物格式标识（合同里的 `format`；不再是整数版本号）
ARTIFACT_FORMAT = "dfc-resource-mmap-v1"

#: 行编码口径（合同里的 `codec_version`）
PAYLOAD_CODEC = "dfc-resource-pickle5-v1"

#: 版本目录里的固定文件名
ROWS_FILE = "rows.bin"
OFFSETS_FILE = "offsets.bin"
META_FILE = "meta.json"
MANIFEST_FILE = "manifest.json"

#: 行偏移：小端 uint64
_OFFSET = struct.Struct("<Q")

#: 冻结行 schema 的身份口径（列序文档；materialize 只拿得到列名）
SCHEMA_FORMAT = "dfc-resource-row-schema-v1"

#: 产物目录的环境变量（与 `DFC_*` 其它配置同风格；不配置就用系统临时目录）
ENV_DIR = "DFC_RESOURCE_MMAP_DIR"

_DIR_NAME = "dfc-resource-mmap"
_SLUG_UNSAFE = re.compile(r"[^0-9A-Za-z_.-]")

#: 产物根下固定出现的文件名（受控相对路径：只有单段名字）；索引文件另按 `_INDEX_NAME`
_ALLOWED_FILES = frozenset({ROWS_FILE, OFFSETS_FILE, META_FILE})

#: 索引契约的身份口径（绑定名 + 列 + 唯一性；JCS 摘要进 manifest 的 `indexes`）
INDEX_FORMAT = "dfc-lookup-index-v1"

#: 索引文件名：固定前缀 + 受控 slug，且必须出现在 manifest 的 `files` 里
INDEX_FILE_PREFIX = "index-"
_INDEX_NAME = re.compile(r"^index-[0-9A-Za-z_.-]{1,80}\.idx$")

#: 索引行数上限：键与行号常驻内存，超过本机实现上限就失败关闭（不静默跳过索引）
MAX_INDEX_ROWS = 4_000_000

#: 历史单文件产物的魔数（合同切换前的 `DFCMATL1`）。运行期**只认这 8 字节**：
#: 不按后缀猜、不读魔数之后的内容、不解析、不转换——旧文件的收敛是离线清单
#: （`deploy/scripts/dfc_artifact_consolidate.py`）的事，不是读取方的事。
LEGACY_MAGIC = b"DFCMATL1"

#: 拒绝历史产物时给运维的线索（用例与脚本按这句对齐，改动会直接红）
LEGACY_HINT = "历史格式留待 consolidate 清单认领"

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

# 索引构建期的失败文案（脱敏：只给列名，不含路径与值）
_INDEX_FIELD = "资源版本索引列「{column}」不在冻结列里（请重新发布该资源）"
_INDEX_KEY = "资源版本索引列「{column}」的值不是标量，无法作为 lookup 键（请更换索引列）"
_INDEX_DUP = "资源版本唯一索引列「{column}」出现重复值（请改选唯一列或声明非唯一索引）"


def _fail(message: str) -> NoReturn:
    """物化链路的失败一律是服务端内部故障（`common.internal_error`，500）。

    不新造错误码：`dfc/common/errors.py` 没有物化/mmap 专用码，而 §3.2.3 要求的是
    「停止本次操作 + 报告脱敏原因」，不是让客户改参数。
    """
    raise ApiError("common.internal_error", message)


#: 历史单文件产物的拒绝文案（脱敏：不含路径；只给格式与收敛出口）
_LEGACY = (
    f"资源版本产物是历史 `DFCMATL1` 单文件格式，本进程不再读取"
    f"（{LEGACY_HINT}，请重新生成该资源版本）"
)


def _fail_legacy() -> NoReturn:
    """历史产物：用现成闭集码 `resource.materialize_corrupt` 拒绝（§8.2.3）。

    和其它物化失败（`common.internal_error`）刻意分开：这条是「格式已停用」，
    不是「内容坏了」，运维要按 `consolidate` 清单认领而不是让客户重发同一份旧产物。
    """
    raise ApiError("resource.materialize_corrupt", _LEGACY)


def is_legacy_artifact(path: str | os.PathLike[str]) -> bool:
    """`path` 是否是历史 `DFCMATL1` 单文件产物（普通文件 + 前 8 字节魔数）。

    只读 8 字节：读不了（不存在/是目录/无权限）一律 `False`，交给调用方原样报错。
    """
    candidate = os.fspath(path)
    try:
        if not os.path.isfile(candidate):
            return False
        with open(candidate, "rb") as handle:
            return handle.read(len(LEGACY_MAGIC)) == LEGACY_MAGIC
    except OSError:
        return False


# --------------------------------------------------------------------------- #
# 目录与文件名
# --------------------------------------------------------------------------- #
def default_directory() -> str:
    """产物/清单目录：`DFC_RESOURCE_MMAP_DIR` 优先，否则系统临时目录下的 `dfc-resource-mmap/`。"""
    configured = os.environ.get(ENV_DIR, "").strip()
    if configured:
        return configured
    return os.path.join(tempfile.gettempdir(), _DIR_NAME)


def _slug(value: Any) -> str:
    text = _SLUG_UNSAFE.sub("_", str(value or "")).strip("._-")
    return text[:80] or "x"


def artifact_filename(*, resource_id: str, version_id: str, sha256: str) -> str:
    """产物目录名：资源 + **冻结版本** + 源摘要前缀（版本与摘要都在名字里）。"""
    return f"{_slug(resource_id)}--{_slug(version_id)}--{str(sha256)[:16]}.mmap"


def artifact_path(
    *,
    resource_id: str,
    version_id: str,
    sha256: str,
    directory: str | os.PathLike[str] | None = None,
) -> str:
    """产物目录的绝对路径（不创建目录、不碰磁盘）。"""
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
#: meta / manifest 这类小文件的上限：超限即按坏产物处理，读取按块累加，
#: 不按上限一次性分配缓冲（`read(n)` 会先把 n 字节分配出来，见 d210 峰值用例）。
_SMALL_FILE_LIMIT = 8 << 20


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
        """flush + fsync + 关闭：安装阶段要把外排文件直接搬进版本目录。"""
        handle, self._file = self._file, None
        if handle is None:
            return
        try:
            handle.flush()
            os.fsync(handle.fileno())
        except OSError as exc:
            _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))
        finally:
            try:
                handle.close()
            except OSError:
                pass

    def discard(self, *, failed: bool = False) -> None:
        """关闭并删掉外排文件（安装成功后与任何失败路径都走这里）。

        `failed=True` 表示这是失败路径：`DFC_RESOURCE_FAILED_KEEP` 打开时**只关闭不删**，
        把外排文件留在原地供诊断（它们不是产物，reader 看不到半成品）。
        """
        handle, self._file = self._file, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass
        if not self.path:
            return
        if failed and capacity.retain_failed():
            return
        _unlink_quiet(self.path)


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


def _encode_row(names: Sequence[str], row: dict[str, Any]) -> bytes:
    """一行的规范 MessagePack 行数组字节（按冻结列序取值，`strict_types` 拒子类型）。"""
    values = [row.get(name) for name in names]
    return msgpack.packb(values, use_bin_type=True, strict_types=True)


def _decode_row(names: Sequence[str], blob: bytes) -> dict[str, Any]:
    """解析一行数组字节；列数不符即产物损坏（行数组必须与冻结列一一对应）。"""
    try:
        values = msgpack.unpackb(blob, raw=False, strict_map_key=False)
    except (msgpack.exceptions.UnpackException, ValueError) as exc:  # type: ignore[attr-defined]
        raise _CorruptArtifact() from exc
    if not isinstance(values, list) or len(values) != len(names):
        raise _CorruptArtifact()
    return dict(zip(names, values))


class _CorruptArtifact(Exception):
    """产物字节不符合本模块写下的规范（内部信号，统一折成 `_ARTIFACT_BAD`）。"""


def _index_filename(binding_id: str) -> str:
    """索引文件名：绑定名 slug 化（只留受控字符），`.idx` 结尾。"""
    return f"{INDEX_FILE_PREFIX}{_slug(binding_id)}.idx"


def _index_spec_digest(binding_id: str, columns: Sequence[str], unique: bool) -> str:
    """冻结索引契约的摘要（绑定名 + 列序 + 唯一性）：口径一改摘要就变，读侧能发现。"""
    return jsonx.canonical_digest(
        {
            "format": INDEX_FORMAT,
            "binding_id": str(binding_id),
            "columns": [str(column) for column in columns],
            "unique": bool(unique),
        }
    )


def _index_key(value: Any, *, column: str) -> Any:
    """索引键只收标量（JCS 可表达的 JSON 标量）；`True`/`1`/`1.0` 归一为同一个键。"""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    _fail(_INDEX_KEY.format(column=column))


def _indexes_satisfied(version: Any, specs: Sequence[Mapping[str, Any]]) -> bool:
    """已有产物是否已经冻结了本次要求的索引。

    复用判定必须带上这一条：先物化过「无索引」的同版本产物，再按发布需求请求索引时，
    若只比摘要就会静默返回旧产物，lookup 永远报「没有冻结索引」。
    """
    if not specs:
        return True
    by_id = {contract.binding_id: contract for contract in version.index_contracts}
    for spec in specs:
        contract = by_id.get(str(spec["binding_id"]))
        if contract is None:
            return False
        if list(contract.columns) != list(spec["columns"]):
            return False
        if bool(contract.unique) != bool(spec["unique"]):
            return False
    return True


def _normalise_index_specs(specs: Any) -> list[dict[str, Any]]:
    """核对调用方给的索引声明，返回按绑定名排序的规范列表（空输入返回空列表）。"""
    if specs is None:
        return []
    if isinstance(specs, (str, bytes, Mapping)):
        _fail("资源版本索引声明必须是一个数组（每项给出 binding_id 与 columns）")
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for spec in specs:
        if not isinstance(spec, Mapping):
            _fail("资源版本索引声明必须是对象（binding_id + columns）")
        binding_id = str(spec.get("binding_id") or "").strip()
        if not binding_id:
            _fail("资源版本索引缺少 binding_id")
        if binding_id in seen:
            _fail(f"资源版本索引「{binding_id}」重复声明")
        columns = spec.get("columns")
        if not isinstance(columns, (list, tuple)) or not columns:
            _fail(f"资源版本索引「{binding_id}」缺少 columns")
        names = [str(name) for name in columns]
        if any(not name for name in names) or len(set(names)) != len(names):
            _fail(f"资源版本索引「{binding_id}」的 columns 不能为空或有重复")
        if len(names) != 1:
            _fail(f"资源版本索引「{binding_id}」目前只支持单列索引（lookup 按单列等值）")
        unique = spec.get("unique", True)
        if not isinstance(unique, bool):
            _fail(f"资源版本索引「{binding_id}」的 unique 只能是布尔值")
        seen.add(binding_id)
        result.append({"binding_id": binding_id, "columns": names, "unique": unique})
    result.sort(key=lambda item: item["binding_id"].encode("utf-8"))
    return result


class _IndexTracker:
    """单趟构建一个冻结索引：键 → 行序号，唯一性在建索引时当场核（不靠事后扫描）。"""

    __slots__ = ("spec", "unique", "entries", "_seen")

    def __init__(self, spec: Mapping[str, Any]) -> None:
        self.spec = dict(spec)
        self.unique = bool(spec["unique"])
        self.entries: list[list[Any]] = []
        self._seen: dict[tuple[str, Any], int] = {}

    @property
    def spec_sha256(self) -> str:
        return _index_spec_digest(str(self.spec["binding_id"]), list(self.spec["columns"]), self.unique)

    def feed(self, row: Mapping[str, Any], index: int) -> None:
        column = str(self.spec["columns"][0])
        if column not in row:
            _fail(_INDEX_FIELD.format(column=column))
        value = _index_key(row[column], column=column)
        if len(self.entries) >= MAX_INDEX_ROWS:
            _fail(_CAPACITY.format(reason=f"索引「{self.spec['binding_id']}」超过本机实现上限"))
        if self.unique:
            holder = (type(value).__name__, value)
            if holder in self._seen:
                _fail(_INDEX_DUP.format(column=column))
            self._seen[holder] = int(index)
        self.entries.append([value, int(index)])

    def document(self) -> dict[str, Any]:
        """索引文件内容（JCS 文档）：契约身份 + [(键, 行号)]，键序即基表行序。"""
        return {
            "format": INDEX_FORMAT,
            "binding_id": str(self.spec["binding_id"]),
            "columns": [str(column) for column in self.spec["columns"]],
            "unique": bool(self.unique),
            "spec_sha256": self.spec_sha256,
            "rows": str(len(self.entries)),
            "entries": [list(entry) for entry in self.entries],
        }


class FrozenIndex:
    """manifest 里一个冻结索引的只读合同（列、唯一性、行数、契约摘要、文件名/大小/摘要）。"""

    __slots__ = ("binding_id", "columns", "unique", "rows", "spec_sha256", "filename", "size", "sha256")

    def __init__(self, entry: Mapping[str, Any]) -> None:
        self.binding_id = str(entry["binding_id"])
        self.columns = tuple(str(column) for column in entry["columns"])
        self.unique = bool(entry["unique"])
        self.rows = _declared_int(entry["rows"])
        self.spec_sha256 = str(entry["spec_sha256"])
        files = entry["files"]
        self.filename = str(files[0]["name"])
        self.size = _declared_int(files[0]["size"])
        self.sha256 = str(files[0]["sha256"])

    @property
    def key_column(self) -> str:
        """等值查找用的列（当前只冻单列索引）。"""
        return self.columns[0]


def _verify_indexes(manifest: Mapping[str, Any]) -> None:
    """核 manifest 的 `indexes`：形状、排序、契约摘要自洽、文件已在 `files` 里登记。"""
    entries = manifest.get("indexes")
    if not isinstance(entries, list):
        _fail(_ARTIFACT_BAD)
    if not entries:
        return
    binding_ids = [str(item.get("binding_id")) for item in entries if isinstance(item, dict)]
    if len(binding_ids) != len(entries) or len(set(binding_ids)) != len(binding_ids):
        _fail(_ARTIFACT_BAD)
    if list(binding_ids) != sorted(binding_ids, key=lambda value: value.encode("utf-8")):
        _fail(_ARTIFACT_BAD)
    declared = {str(item["name"]) for item in manifest["files"] if isinstance(item, dict)}
    for item in entries:
        if set(item) != {"binding_id", "columns", "unique", "spec_sha256", "rows", "files"}:
            _fail(_ARTIFACT_BAD)
        columns = item["columns"]
        if not isinstance(columns, list) or not columns:
            _fail(_ARTIFACT_BAD)
        if any(not isinstance(column, str) for column in columns):
            _fail(_ARTIFACT_BAD)
        if not isinstance(item["unique"], bool):
            _fail(_ARTIFACT_BAD)
        _declared_int(item["rows"])
        if str(item["spec_sha256"]) != _index_spec_digest(str(item["binding_id"]), columns, bool(item["unique"])):
            _fail(_ARTIFACT_BAD)
        files = item["files"]
        if not isinstance(files, list) or len(files) != 1 or not isinstance(files[0], dict):
            _fail(_ARTIFACT_BAD)
        name = str(files[0].get("name"))
        if not _INDEX_NAME.match(name) or name not in declared:
            _fail(_ARTIFACT_BAD)
        _declared_int(files[0].get("size"))
        digest = str(files[0].get("sha256"))
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            _fail(_ARTIFACT_BAD)


def _schema_digest(names: Sequence[str]) -> str:
    """冻结行 schema 的身份：列序文档的 JCS 摘要（列名 + 顺序，不含类型）。"""
    return jsonx.canonical_digest({"format": SCHEMA_FORMAT, "columns": [str(name) for name in names]})


def _manifest_bytes(*, schema_sha256: str, payload_sha256: str, payload_size: int,
                    row_count: int, files: Sequence[tuple[str, int, str]],
                    indexes: Sequence[Mapping[str, Any]] = ()) -> bytes:
    """合同里的 `manifest.json`：JCS 字节，计数一律无前导零十进制字符串。"""
    document = {
        "format": ARTIFACT_FORMAT,
        "codec_version": PAYLOAD_CODEC,
        "schema_sha256": str(schema_sha256),
        "payload_sha256": str(payload_sha256),
        "payload_size": str(int(payload_size)),
        "row_count": str(int(row_count)),
        "files": [
            {"name": name, "size": str(int(size)), "sha256": sha256}
            for name, size, sha256 in sorted(files, key=lambda item: item[0].encode("utf-8"))
        ],
        "indexes": [
            dict(item)
            for item in sorted(indexes, key=lambda entry: str(entry["binding_id"]).encode("utf-8"))
        ],
    }
    return jsonx.canonical_bytes(document)


def _convert(
    source: BinaryIO,
    *,
    resource_id: str,
    version_id: str,
    columns: Sequence[str] | None,
    directory: str,
    digest: str,
    size_bytes: int,
    index_specs: Sequence[Mapping[str, Any]] = (),
    budget: capacity.DiskBudget | None = None,
) -> tuple[dict[str, Any], _Spool, _Spool, list[_IndexTracker]]:
    """第二趟：逐行编码、外排行区与偏移，产出 meta（§3.2.1）。

    返回 `(meta, 偏移外排, 行区外排)`。用 `restricted.iter_rows` 而不是 `codec.decode`：
    整表解码会先拼出完整的 `list[dict]`，而 `codec.CodecError` 把「解析窗口不够」和
    「字节坏了」折成同一个异常，§3.2.3 要求分开报。

    `budget`（来自 `capacity.disk_budget` 的预检）在这里**逐批**推进：每批按实际写出的
    外排字节 `charge`，盘在物化期间被别人吃满也能停下来（容量级，不截断、不留半成品）。
    """
    registered = tuple(str(name) for name in (columns or ()))
    observed: dict[str, None] = {}  # 保序：首次出现的列序
    kinds: dict[str, set[str]] = {name: set() for name in registered}
    row_count = 0
    cursor = 0
    offsets = _Spool(prefix=".dfc-mat-offsets-", directory=directory)
    rows = _Spool(prefix=".dfc-mat-rows-", directory=directory)
    trackers = [_IndexTracker(spec) for spec in index_specs]
    try:
        names: tuple[str, ...] = registered
        if not names:
            # 没有登记列时才需要先扫一趟拿列序：行数组必须按同一列序编码
            for batch in capacity.iter_row_batches(source):
                for row in batch:
                    for key in row:
                        observed.setdefault(str(key), None)
            source.seek(0)
            names = tuple(observed)
            kinds = {name: set() for name in names}
        offsets.write(_OFFSET.pack(0))
        for batch in capacity.iter_row_batches(source):
            batch_bytes = _OFFSET.size * len(batch)
            for row in batch:
                for key, value in row.items():
                    name = str(key)
                    observed.setdefault(name, None)
                    kinds.setdefault(name, set()).add(_type_name(value))
                    if registered and name not in registered:
                        # §3.2.5 步骤 3：登记列之外出现新列就是换了材料
                        _fail(_FIELD)
                blob = _encode_row(names, row)
                for tracker in trackers:
                    tracker.feed(row, row_count)
                rows.write(blob)
                cursor += len(blob)
                batch_bytes += len(blob)
                row_count += 1
                offsets.write(_OFFSET.pack(cursor))
            if budget is not None:
                # 逐批增量：按**本批实测写出字节**推进目标盘预算（含偏移区）
                budget = budget.charge(batch_bytes, directory)
        offsets.finish()
        rows.finish()

        meta = {
            "artifact_format": ARTIFACT_FORMAT,
            "codec_version": PAYLOAD_CODEC,
            "codec_format_version": codec.FORMAT_VERSION,
            "schema_format": SCHEMA_FORMAT,
            "schema_sha256": _schema_digest(names),
            "resource_id": str(resource_id),
            "version_id": str(version_id),
            # 与 `dfc_resource_version.sha256` 同口径（`codec.digest(payload)`）
            "sha256": digest,
            "size_bytes": int(size_bytes),
            "row_count": row_count,
            "columns": list(names),
            "columns_observed": list(observed),
            "column_types": {name: sorted(kinds.get(name, set())) for name in names},
        }
    except capacity.CapacityError as exc:
        # 物理能力不足（目标盘空间/写入预算）：容量级，不是内容损坏，也不建议重发
        offsets.discard(failed=True)
        rows.discard(failed=True)
        _fail(_CAPACITY.format(reason=str(exc)))
    except ResourceWorksetError:
        offsets.discard(failed=True)
        rows.discard(failed=True)
        _fail(_CAPACITY.format(reason="当前解析/外排工作集超过本机实现上限"))
    except MemoryError:
        offsets.discard(failed=True)
        rows.discard(failed=True)
        _fail(_CAPACITY.format(reason="内存不足"))
    except RestrictedPickleError:
        offsets.discard(failed=True)
        rows.discard(failed=True)
        _fail(_UNDECODABLE)
    except (TypeError, ValueError):
        # msgpack 拒收的值类型（如未经 codec 归一化的 Decimal/日期）——内容不可解码
        offsets.discard(failed=True)
        rows.discard(failed=True)
        _fail(_UNDECODABLE)
    except BaseException:
        offsets.discard(failed=True)
        rows.discard(failed=True)
        raise
    return meta, offsets, rows, trackers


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
    """尽力删除产物（文件或版本目录）；返回是否删掉。

    Windows 不允许删除只读文件（`PermissionError`），而产物按设计就是只读，所以先把
    权限放开再删——这一步只影响「即将被回收」的产物，不影响任何还在读它的映射。
    """
    try:
        if os.path.isdir(path):
            for name in os.listdir(path):
                try:
                    os.chmod(os.path.join(path, name), 0o666)
                except OSError:
                    pass
            os.chmod(path, 0o777)
            shutil.rmtree(path, ignore_errors=True)
            return not os.path.exists(path)
        os.chmod(path, 0o666)
    except OSError:
        pass
    try:
        os.unlink(path)
        return True
    except OSError:
        return False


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


def _file_sha256(path: str) -> tuple[str, int]:
    """按块算文件摘要与字节数（打开期核 manifest 用）。"""
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb", buffering=_READ_CHUNK) as handle:
        while True:
            chunk = handle.read(_READ_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _install_artifact(
    target: str,
    *,
    meta: dict[str, Any],
    offsets: _Spool,
    rows: _Spool,
    index_entries: Sequence[_IndexTracker] = (),
) -> None:
    """同目录 staging 目录 + `os.replace` 原子安装，安装前把文件与目录置为只读。

    行区/偏移已是磁盘上的外排文件，这里只搬进 staging（同卷 rename），再写 meta 与
    manifest：内存里只有几十字节的 JSON，可见性由「staging 完整才 replace」保证。
    """
    parent = os.path.dirname(target) or "."
    staging = ""
    try:
        os.makedirs(parent, exist_ok=True)
        staging = tempfile.mkdtemp(prefix=".dfc-mat-", dir=parent)
        os.replace(rows.path, os.path.join(staging, ROWS_FILE))
        os.replace(offsets.path, os.path.join(staging, OFFSETS_FILE))
        files = [
            (name, _size(os.path.join(staging, name)), _sha(os.path.join(staging, name)))
            for name in (ROWS_FILE, OFFSETS_FILE)
        ]
        meta_blob = jsonx.canonical_bytes(meta)
        _write_file(os.path.join(staging, META_FILE), meta_blob)
        files.append((META_FILE, len(meta_blob), hashlib.sha256(meta_blob).hexdigest()))
        index_declarations: list[dict[str, Any]] = []
        for tracker in index_entries:
            binding_id = str(tracker.spec["binding_id"])
            index_blob = jsonx.canonical_bytes(tracker.document())
            index_name = _index_filename(binding_id)
            _write_file(os.path.join(staging, index_name), index_blob)
            index_size = len(index_blob)
            index_sha = hashlib.sha256(index_blob).hexdigest()
            files.append((index_name, index_size, index_sha))
            index_declarations.append(
                {
                    "binding_id": binding_id,
                    "columns": [str(column) for column in tracker.spec["columns"]],
                    "unique": bool(tracker.unique),
                    "spec_sha256": tracker.spec_sha256,
                    "rows": str(len(tracker.entries)),
                    "files": [{"name": index_name, "size": str(index_size), "sha256": index_sha}],
                }
            )
        _write_file(
            os.path.join(staging, MANIFEST_FILE),
            _manifest_bytes(
                schema_sha256=str(meta["schema_sha256"]),
                payload_sha256=str(meta["sha256"]),
                payload_size=int(meta["size_bytes"]),
                row_count=int(meta["row_count"]),
                files=files,
                indexes=index_declarations,
            ),
        )
        # 只读在安装之前设：任何进程都只能看到「完整的只读产物」
        for name in os.listdir(staging):
            os.chmod(os.path.join(staging, name), 0o444)
        os.chmod(staging, 0o555)
        if os.path.exists(target):
            # 同名残留（校验未通过）才走到这里：先回收再安装，活跃产物在复用路径就返回了
            _unlink_quiet(target)
        os.replace(staging, target)
        staging = ""
    except MemoryError:
        _fail(_WRITE_FAILED.format(reason="内存不足"))
    except OSError as exc:
        _fail(_WRITE_FAILED.format(reason=_io_reason(exc)))
    finally:
        if staging and not capacity.retain_failed():
            _unlink_quiet(staging)


def _size(path: str) -> int:
    return os.stat(path).st_size


def _sha(path: str) -> str:
    return _file_sha256(path)[0]


def _write_file(path: str, blob: bytes) -> None:
    with open(path, "wb") as handle:
        handle.write(blob)
        handle.flush()
        os.fsync(handle.fileno())


def _read_small_file(path: str) -> bytes:
    """按块读一个应当很小的文件；超过 `_SMALL_FILE_LIMIT` 视为坏产物。

    与 `handle.read(_SMALL_FILE_LIMIT)` 的区别：不按上限一次性分配缓冲，常见几百字节
    的 meta / manifest 只占几百字节，峰值不随上限走。
    """
    chunks = bytearray()
    with open(path, "rb", buffering=_READ_CHUNK) as handle:
        while True:
            if len(chunks) > _SMALL_FILE_LIMIT:
                break
            chunk = handle.read(64 * 1024)
            if not chunk:
                break
            chunks += chunk
    if len(chunks) > _SMALL_FILE_LIMIT:
        _fail(_ARTIFACT_BAD)
    return bytes(chunks)


# --------------------------------------------------------------------------- #
# 句柄
# --------------------------------------------------------------------------- #
#: 本进程生成过的产物路径（atexit 清理未 retain 的那些）
_BUILT: set[str] = set()
#: 被 retain() 顶住、进程退出也不清理的产物路径
_RETAINED: set[str] = set()
#: path -> 仍打开着的句柄数（还有句柄时不删产物）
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
    """清理本进程生成、未 retain、也没有打开句柄的产物；返回删掉的个数。"""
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


def _read_manifest(path: str, *, verify: bool = True) -> tuple[dict[str, Any], dict[str, Any]]:
    """核 manifest 身份并返回 `(manifest, meta)`；任何不符都失败关闭。

    `verify=False` 只核声明与文件大小、不逐文件重算摘要（`open_artifact` 的快速路径：
    调用方已校验过的同一份产物），行区/偏移区的摘要校验仍由 `_open` 的 `verify` 负责。
    """
    manifest_path = os.path.join(path, MANIFEST_FILE)
    try:
        raw = _read_small_file(manifest_path)
    except OSError:
        _fail(_ARTIFACT_MISSING)
    try:
        manifest = jsonx.loads_strict(raw)
    except ValueError:
        _fail(_ARTIFACT_BAD)
    if not isinstance(manifest, dict):
        _fail(_ARTIFACT_BAD)
    expected = {
        "format",
        "codec_version",
        "schema_sha256",
        "payload_sha256",
        "payload_size",
        "row_count",
        "files",
        "indexes",
    }
    if set(manifest) != expected:
        _fail(_ARTIFACT_BAD)
    if manifest["format"] != ARTIFACT_FORMAT or manifest["codec_version"] != PAYLOAD_CODEC:
        _fail(_ARTIFACT_BAD)
    if not isinstance(manifest["indexes"], list):
        _fail(_ARTIFACT_BAD)
    entries = manifest["files"]
    if not isinstance(entries, list) or not entries:
        _fail(_ARTIFACT_BAD)
    names = [entry.get("name") for entry in entries if isinstance(entry, dict)]
    if len(names) != len(entries) or len(set(names)) != len(names):
        _fail(_ARTIFACT_BAD)
    if list(names) != sorted(names, key=lambda value: str(value).encode("utf-8")):
        _fail(_ARTIFACT_BAD)
    if not {ROWS_FILE, OFFSETS_FILE} <= set(names):
        _fail(_ARTIFACT_BAD)
    for entry in entries:
        name = str(entry["name"])
        if name not in _ALLOWED_FILES and not _INDEX_NAME.match(name):
            _fail(_ARTIFACT_BAD)
        declared_size = _declared_int(entry.get("size"))
        entry_path = os.path.join(path, name)
        if not os.path.isfile(entry_path) or os.stat(entry_path).st_size != declared_size:
            _fail(_ARTIFACT_BAD)
        if verify:
            digest, actual_size = _file_sha256_quiet(entry_path)
            if digest is None or actual_size != declared_size or digest != str(entry.get("sha256")):
                _fail(_ARTIFACT_BAD)
    meta_path = os.path.join(path, META_FILE)
    try:
        meta_raw = _read_small_file(meta_path)
        meta = jsonx.loads_strict(meta_raw)
    except OSError:
        _fail(_ARTIFACT_BAD)
    except ValueError:
        _fail(_ARTIFACT_BAD)
    if not isinstance(meta, dict):
        _fail(_ARTIFACT_BAD)
    if (
        meta.get("artifact_format") != ARTIFACT_FORMAT
        or meta.get("codec_version") != PAYLOAD_CODEC
        or str(meta.get("sha256")) != str(manifest["payload_sha256"])
        or str(meta.get("schema_sha256")) != str(manifest["schema_sha256"])
        or _declared_int(meta.get("size_bytes")) != _declared_int(manifest["payload_size"])
        or _declared_int(meta.get("row_count")) != _declared_int(manifest["row_count"])
    ):
        _fail(_ARTIFACT_BAD)
    return manifest, meta


def _declared_int(value: Any) -> int:
    """manifest/meta 里的计数与大小是无前导零十进制字符串；也接受等价整数。"""
    text = str(value)
    if not text.isdigit() or (len(text) > 1 and text.startswith("0")):
        _fail(_ARTIFACT_BAD)
    return int(text)


def _file_sha256_quiet(path: str) -> tuple[str | None, int]:
    try:
        return _file_sha256(path)
    except OSError:
        return None, -1


def _offsets_bounds(mm: mmap.mmap, row_count: int, rows_size: int) -> None:
    """核 N+1 个小端 uint64 偏移：首 0、末等于行区长度、其余严格递增。"""
    if mm.size() != (row_count + 1) * _OFFSET.size:
        _fail(_ARTIFACT_BAD)
    previous = -1
    for index in range(row_count + 1):
        (value,) = _OFFSET.unpack(mm[index * _OFFSET.size:(index + 1) * _OFFSET.size])
        if index == 0 and value != 0:
            _fail(_ARTIFACT_BAD)
        if index and value <= previous:
            _fail(_ARTIFACT_BAD)
        previous = value
    if previous > rows_size or (row_count == 0 and previous != 0):
        _fail(_ARTIFACT_BAD)
    if row_count and previous != rows_size:
        _fail(_ARTIFACT_BAD)


class MaterializedVersion:
    """一份只读物化产物的句柄（§3.2.4「版本句柄」）。

    只读两件事：偏移（行边界）与行字节。`row_count`/`columns`/`digest` 在打开时从
    `meta.json` 读出并与 manifest 核对，`read_row(i)` 只解第 i 行那一段字节，
    `iter_rows()` 顺序走同一批字节——不会出现「随机访问与全量扫描不一致」。
    """

    __slots__ = (
        "__weakref__",
        "_path",
        "_files",
        "_mm",
        "_offsets",
        "_meta",
        "_manifest",
        "_artifact_bytes",
        "_indexes",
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
        if not os.path.isdir(absolute):
            if is_legacy_artifact(absolute):
                # 历史 `DFCMATL1` 单文件：合同已切换，明确拒绝（不嗅探回落、不迁移）
                _fail_legacy()
            _fail(_ARTIFACT_MISSING if not os.path.exists(absolute) else _ARTIFACT_BAD)
        try:
            manifest, meta = _read_manifest(absolute, verify=verify)
        except ApiError:
            raise
        _verify_indexes(manifest)
        indexes = tuple(FrozenIndex(item) for item in manifest["indexes"])
        files: list[BinaryIO] = []
        offsets = rows_mm = None
        try:
            rows_path = os.path.join(absolute, ROWS_FILE)
            offsets_path = os.path.join(absolute, OFFSETS_FILE)
            try:
                rows_handle = open(rows_path, "rb")
                offsets_handle = open(offsets_path, "rb")
            except OSError:
                _fail(_ARTIFACT_MISSING)
            files.extend((rows_handle, offsets_handle))
            row_count = _declared_int(manifest["row_count"])
            rows_size = os.fstat(rows_handle.fileno()).st_size
            try:
                rows_mm = mmap.mmap(rows_handle.fileno(), 0, access=mmap.ACCESS_READ) if rows_size else None
                offsets = mmap.mmap(
                    offsets_handle.fileno(), 0, access=mmap.ACCESS_READ
                )
            except MemoryError:
                _fail(_CAPACITY.format(reason="映射只读物化文件所需内存不足"))
            except OSError as exc:
                _fail(_CAPACITY.format(reason=f"映射只读物化文件失败（{_read_reason(exc)}）"))
            _offsets_bounds(offsets, row_count, rows_size)
            if verify and _region_sha256_quiet(rows_path, rows_size, mm=rows_mm) != _manifest_digest(
                manifest, ROWS_FILE
            ):
                _fail(_ARTIFACT_BAD)
            if verify and _region_sha256_quiet(offsets_path, (row_count + 1) * _OFFSET.size, mm=offsets) \
                    != _manifest_digest(manifest, OFFSETS_FILE):
                _fail(_ARTIFACT_BAD)
        except BaseException:
            for handle in files:
                try:
                    handle.close()
                except OSError:
                    pass
            for mm in (rows_mm, offsets):
                if mm is not None:
                    try:
                        mm.close()
                    except (BufferError, ValueError):
                        pass
            raise

        instance = object.__new__(cls)
        instance._path = absolute
        instance._files = files
        instance._mm = rows_mm
        instance._offsets = offsets
        instance._meta = meta
        instance._manifest = manifest
        instance._artifact_bytes = _directory_bytes(absolute)
        instance._indexes = indexes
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
        """产物**目录**的绝对路径（子进程按它映射同一份产物）。"""
        return self._path

    @property
    def rows_path(self) -> str:
        return os.path.join(self._path, ROWS_FILE)

    @property
    def offsets_path(self) -> str:
        return os.path.join(self._path, OFFSETS_FILE)

    @property
    def manifest_path(self) -> str:
        return os.path.join(self._path, MANIFEST_FILE)

    @property
    def path(self) -> str:
        """产物目录的宿主路径（绝对路径）。"""
        return os.path.abspath(self._path)

    @property
    def manifest(self) -> dict[str, Any]:
        """manifest 的只读副本；内容已被 `_read_manifest` 按字节摘要核过。"""
        return dict(self._manifest)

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
        """偏移文件摘要（manifest 里的 `offsets.bin` 摘要）。"""
        return _manifest_digest(self._manifest, OFFSETS_FILE)

    @property
    def rows_digest(self) -> str:
        """行区文件摘要（manifest 里的 `rows.bin` 摘要）。"""
        return _manifest_digest(self._manifest, ROWS_FILE)

    @property
    def index_contracts(self) -> tuple[FrozenIndex, ...]:
        """冻结索引合同（manifest 里声明的那些；没有索引就是空元组）。"""
        return self._indexes

    def index_contract(self, binding_id: str) -> FrozenIndex | None:
        """按绑定名取一个冻结索引合同（没有就 None，不退回「扫全表」）。"""
        for contract in self._indexes:
            if contract.binding_id == str(binding_id):
                return contract
        return None

    def read_index(self, binding_id: str) -> tuple[FrozenIndex, tuple[tuple[Any, int], ...]]:
        """读一个冻结索引：返回 `(合同, ((键, 行号), ...))`；内容与合同不符即失败关闭。"""
        contract = self.index_contract(binding_id)
        if contract is None:
            _fail(_ARTIFACT_BAD)
        path = os.path.join(self._path, contract.filename)
        try:
            with open(path, "rb") as handle:
                raw = handle.read(1 << 28)
        except OSError:
            _fail(_ARTIFACT_MISSING)
        try:
            document = jsonx.loads_strict(raw)
        except ValueError:
            _fail(_ARTIFACT_BAD)
        if not isinstance(document, dict) or document.get("format") != INDEX_FORMAT:
            _fail(_ARTIFACT_BAD)
        if (
            str(document.get("binding_id")) != contract.binding_id
            or [str(column) for column in (document.get("columns") or ())] != list(contract.columns)
            or document.get("unique") is not contract.unique
            or str(document.get("spec_sha256")) != contract.spec_sha256
            or _declared_int(document.get("rows")) != contract.rows
        ):
            _fail(_ARTIFACT_BAD)
        entries = document.get("entries")
        if not isinstance(entries, list) or len(entries) != contract.rows:
            _fail(_ARTIFACT_BAD)
        pairs: list[tuple[Any, int]] = []
        for entry in entries:
            if not isinstance(entry, list) or len(entry) != 2:
                _fail(_ARTIFACT_BAD)
            row = entry[1]
            if isinstance(row, bool) or not isinstance(row, int) or row < 0 or row >= self.row_count:
                _fail(_ARTIFACT_BAD)
            pairs.append((entry[0], row))
        return contract, tuple(pairs)

    @property
    def schema_digest(self) -> str:
        return str(self._meta.get("schema_sha256") or "")

    @property
    def manifest_digest(self) -> str:
        return hashlib.sha256(jsonx.canonical_bytes(self._manifest)).hexdigest()

    @property
    def size_bytes(self) -> int:
        """源 payload 的字节数（登记值，不是产物大小）。"""
        return int(self._meta.get("size_bytes") or 0)

    @property
    def artifact_bytes(self) -> int:
        """产物目录内全部文件的字节数之和（父进程与子进程算出同一个值）。"""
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
        """从只读行映射取一段字节（唯一的「读映射」接缝，便于注入 EIO/截断）。"""
        if self._mm is None or not length:
            return b""
        return self._mm[offset : offset + length]

    def _bounds(self, position: int) -> tuple[int, int]:
        start = _OFFSET.unpack(self._offsets[position * _OFFSET.size : (position + 1) * _OFFSET.size])[0]
        end = _OFFSET.unpack(
            self._offsets[(position + 1) * _OFFSET.size : (position + 2) * _OFFSET.size]
        )[0]
        return int(start), int(end) - int(start)

    def read_row(self, index: int) -> dict[str, Any]:
        """读第 `index` 行（0 起，支持负数）；只解这一段字节，不扫全表。"""
        self._ensure_open()
        position = int(index)
        if position < 0:
            position += self.row_count
        if not 0 <= position < self.row_count:
            raise IndexError(f"行号超出范围：0..{self.row_count - 1}，请求 {index}")
        try:
            start, length = self._bounds(position)
            blob = self._read_region(start, length)
        except OSError as exc:
            _fail(_IO_FAULT.format(reason=f"产物映射读取失败（{_read_reason(exc)}）"))
        except (ValueError, struct.error):
            _fail(_IO_FAULT.format(reason="产物映射已失效（基础文件被截断或卸载）"))
        if len(blob) != int(length):
            _fail(_ARTIFACT_BAD)
        try:
            return _decode_row(self.columns, blob)
        except _CorruptArtifact:
            _fail(_UNDECODABLE)

    def iter_rows(self) -> Iterator[dict[str, Any]]:
        """顺序遍历全部行（与 `read_row(i)` 走同一批字节）。"""
        self._ensure_open()
        for position in range(self.row_count):
            yield self.read_row(position)

    # -- 生命周期 --------------------------------------------------------- #
    def retain(self) -> "MaterializedVersion":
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
            for mm in (self._mm, self._offsets):
                if mm is None:
                    continue
                try:
                    mm.close()
                except (BufferError, ValueError):
                    pass
            for handle in self._files:
                try:
                    handle.close()
                except OSError:
                    pass
            with _REGISTRY_LOCK:
                remaining = _OPEN_COUNT.get(self._path, 0) - 1
                if remaining > 0:
                    _OPEN_COUNT[self._path] = remaining
                else:
                    _OPEN_COUNT.pop(self._path, None)
                kept = self._path in _RETAINED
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


def _manifest_digest(manifest: dict[str, Any], name: str) -> str:
    for entry in manifest.get("files") or ():
        if isinstance(entry, dict) and entry.get("name") == name:
            return str(entry.get("sha256") or "")
    return ""


def _region_sha256_quiet(path: Any, length: int, *, mm: Any = None) -> str:
    """算文件/映射区摘要；无法读时返回空串（调用方按不符处理）。"""
    try:
        if isinstance(path, (bytes, bytearray)) or mm is not None:
            target = mm if mm is not None else path
            if target is None:
                return hashlib.sha256(b"").hexdigest() if not length else ""
            return _region_sha256(target, 0, length)
        return _file_sha256(path)[0]
    except OSError:
        return ""


def _directory_bytes(path: str) -> int:
    total = 0
    try:
        for name in sorted(os.listdir(path)):
            candidate = os.path.join(path, name)
            if os.path.isfile(candidate):
                total += os.path.getsize(candidate)
    except OSError:
        return 0
    return total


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
    index_specs: Sequence[Mapping[str, Any]] | None = None,
    directory: str | os.PathLike[str] | None = None,
    keep: bool = False,
) -> MaterializedVersion:
    """把一版冻结快照落成本机只读 mmap 产物并打开句柄（§3.2.4 / `:248`）。

    两趟流式：第一趟只算 SHA-256 与字节数并与登记值核对（不一致硬失败，转换前停下），
    第二趟逐行编码 + 外排，再按块拼成版本目录。同名产物已存在且核验通过时直接复用——
    同一版本重复准备不重写文件，也就不会打扰正在读它的其它进程。
    """
    source, owned = _open_payload(payload)
    offsets: _Spool | None = None
    rows: _Spool | None = None
    installed = False
    frozen_indexes = _normalise_index_specs(index_specs)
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
        if is_legacy_artifact(target):
            # 同名位置是历史单文件：**不覆盖**（`_install_artifact` 会先 unlink 同名文件，
            # 那等于把旧产物静默迁移成新格式，违反 §8.2.3「不批量重写、不静默转格式」）
            _fail_legacy()
        if os.path.isdir(target):
            try:
                existing = MaterializedVersion._open(target, keep=keep, verify=True)
            except ApiError:
                existing = None
            if existing is not None:
                if (
                    existing.digest == digest
                    and existing.version_id == str(version_id)
                    and existing.resource_id == str(resource_id)
                    and _indexes_satisfied(existing, frozen_indexes)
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

        # 预检（§3.2.1 三阈值）：合同字节上限 → 目标盘剩余空间与写入预算。
        # 这一步只看「源快照字节数」估出的量级，还没解码任何行；超限直接容量级拒绝，
        # 不建外排文件、不留半成品、不触碰已存在的产物。
        estimate = capacity.estimate_write(size, len(columns or ()))
        capacity.check_capacity_bytes(estimate)
        budget = capacity.disk_budget(
            work_directory, estimate, index_estimate=capacity.reserve_for(len(frozen_indexes))
        )

        # 第二趟：回到起点按块重读，逐行转换（不重读、不 seek 的源无法流式处理）
        try:
            source.seek(0)
        except (AttributeError, OSError):
            _fail(_WRITE_FAILED.format(reason="待物化的字节流不可重读"))
        meta, offsets, rows, trackers = _convert(
            source,
            resource_id=resource_id,
            version_id=version_id,
            columns=columns,
            directory=work_directory,
            digest=digest,
            size_bytes=size,
            index_specs=frozen_indexes,
            budget=budget,
        )
        _install_artifact(target, meta=meta, offsets=offsets, rows=rows, index_entries=trackers)
        installed = True
        _register_built(target)
        return MaterializedVersion._open(target, keep=keep, verify=True)
    finally:
        for spool in (offsets, rows):
            if spool is not None:
                spool.discard(failed=not installed)
        if owned:
            source.close()


def open_artifact(
    path: str | os.PathLike[str], *, keep: bool = False, verify: bool = True
) -> MaterializedVersion:
    """打开已存在的产物目录（子进程读父进程准备的同一份产物时用这个）。

    `verify=True` 会复核行区与偏移摘要（改一个字节就失败）；`verify=False` 只核 manifest、
    文件大小与偏移边界，适合「父进程刚校验过、子进程要尽快映射」的路径。
    """
    return MaterializedVersion._open(os.fspath(path), keep=keep, verify=verify)


atexit.register(cleanup_unpinned)
