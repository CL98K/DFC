"""资源字典的表格编解码（契约 §9.10.2 import/export，`dfc-text-v1`）。

为什么单独一个模块
------------------
CSV/XLSX 的「单元格 ↔ 有类型值」是一套**与 HTTP、数据库无关**的协议：它要能被
导出、导入、将来的批量校验共用。放进 `dictionary.py` 会把那里已经 2300 行的
校验逻辑搅在一起，也会让 `openpyxl` 被所有只读路径连带 import。

协议要点（契约 §9.10.2 原文）
---------------------------
- 空单元格 = 空串（**不做**空串→NULL 的隐式转换；非字符串列的空串会按类型校验失败，
  想表达 NULL 必须写 `~null`）；
- `~null` = NULL，`~missing` = 该单元格不存在（PATCH 语义）；
- 字面文本以 `~` 开头、或去掉前导空白/控制字符后以 `= + - @` 开头时，导出加
  `~text:` 前缀，导入只剥一次前缀（防 CSV 公式注入且可无损往返）；
- 其他单元格按目标类型解释；XLSX 导出全部为显式文本，导入时原生数值只在
  整数/布尔可无损时接受。

失败一律抛 `TabularError(kind, message)`：`kind` 只有 `unsupported`（格式不支持）、
`too_large`（超限）、`invalid`（内容不合法），由上层翻成客户可见错误。

导入预算与并发闸门（D-136，契约 :1533）
--------------------------------------
文件导入除「体积 / 行数」外还受解压量、压缩比、列数、单元格总数、解析时长、解析内存、
暂存盘与并发数限制。这些键在部署文档里尚未定义，故由本模块定名并给默认值：

======================  ==================================  ==================
环境变量                含义                                缺省
======================  ==================================  ==================
`…_SCRATCH_DIR`         文件导入的暂存目录（必填）           **无**，未配置即拒
`…_CONCURRENCY`         同时解析的文件导入数                1
`…_MAX_UNCOMPRESSED_BYTES`  XLSX 解压后总字节                256 兆字节
`…_MAX_COMPRESSION_RATIO`   XLSX 解压量 / 原文件字节            100
`…_MAX_COLUMNS`         单表列数（含表头）                  256
`…_MAX_CELLS`           单元格总数                          1000000
`…_MAX_SECONDS`         解析时长（单调时钟）                30
`…_MAX_PARSE_BYTES`     解析内存估算                        256 兆字节
======================  ==================================  ==================

变量前缀统一为 `DFC_RESOURCE_IMPORT_`。除暂存目录外，缺配置时用上表默认值并记一条
`log.warning`（每键每进程一次，D-136 报告的偏离项）；取值非数字同样回退默认值并告警。
超限一律抛 `too_large`，由上层翻成「导入内容超过系统限制」的客户可见错误（§5）。
"""

from __future__ import annotations

import csv
import io
import logging
import os
import re
import shutil
import tempfile
import threading
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from dfc import config
from dfc.common.errors import ApiError

log = logging.getLogger("dfc.services.resource.tabular")

#: 契约里唯一支持的两种文件格式。
SUPPORTED_FORMATS = ("csv", "xlsx")

#: `~missing` 用哨兵表示，避免和「值恰好是 None」混淆。
MISSING = object()

#: 出口单元格的类型前缀（导入只剥一次，见 `decode_cell`）。
TEXT_PREFIX = "~text:"

#: 去掉前导空白/控制字符后命中这些字符的文本会被 Excel/CSV 当公式解析。
_FORMULA_LEAD = "=+-@"

_CONTROL_LEAD = re.compile(r"^[\s\x00-\x1f]*")

#: CSV/XLSX 一律 UTF-8；导出带 BOM 便于 Excel 直接双击打开不乱码。
CSV_BOM = "\ufeff"


class TabularError(Exception):
    """表格编解码失败；`kind` ∈ {unsupported, too_large, invalid, mapping_required}。"""

    def __init__(self, kind: str, message: str, *, limit: str = "") -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        #: 命中的预算名（如 `max_cells`），只给服务端与测试用，不进客户文案。
        self.limit = limit


# ---------------------------------------------------------------------------
# 临时目录（D-211）
# ---------------------------------------------------------------------------

#: 临时目录的权限降级链：先按属主独占（0o700）用，写不进去再逐级放宽。
#:
#: 为什么需要降级：受控沙箱与部分加固过的 Windows 上，`mode=0700` 的目录创建后
#: 当前进程反而写不进去（ACL 被宿主接管），而 `tempfile.mkdtemp()` /
#: `TemporaryDirectory()` 默认就是 0700。降级不降低数据隔离要求——这些目录只活
#: 在一次刷新 / 导入期间，用完即删，且放宽后的权限仍然不给其他用户写。
_DIR_MODE_FALLBACKS: tuple[int, ...] = (0o750, 0o770, 0o755)

#: 探测失败时的 `data` 形状：只给失败类别，不回显宿主路径与异常原文（契约 §3.2）。
_PROBE_FAILED_DATA = {"probe": "failed"}


def _dir_is_writable(path: Path) -> bool:
    """真的往目录里写一个探针文件并删掉——只看 `os.access` 在 Windows 上会骗人。

    故意不用 `tempfile.mkstemp()`：宿主接管 ACL 时它在 0700 目录里会卡住（实测挂死，
    见 D-211），而内置 `open()` 会干脆利落地抛 `PermissionError`。
    """
    name = path / f"dfc-write-probe-{os.getpid()}-{time.time_ns()}.tmp"
    try:
        with name.open("wb") as probe:
            probe.write(b"dfc-write-probe")
    except OSError:
        return False
    try:
        name.unlink()
    except OSError:  # pragma: no cover - 探针清理失败不影响主流程
        pass
    return True


def _temp_dir_name(prefix: str, attempt: int) -> Path:
    """给出一个几乎不可能撞名的临时目录路径（不用 `tempfile.mktemp`，它不安全）。"""
    return Path(tempfile.gettempdir()) / f"{prefix}{os.getpid()}-{time.time_ns()}-{attempt}"


def _discard_dir(path: Path) -> None:
    """尽力删掉自己刚建出来的目录；宿主锁着 ACL 时删不掉也不能影响主流程。"""
    try:
        os.rmdir(path)
    except OSError:  # pragma: no cover - 沙箱里 0700 目录连 rmdir 都会被拒
        pass


def make_writable_temp_dir(prefix: str, *, purpose: str) -> str:
    """建一个本次操作专用的临时目录，确认能写后返回路径。

    权限在**创建时**就按 `0o700 → 0o750 → 0o770 → 0o755` 逐个尝试：宿主接管 ACL 时
    0700 的目录建出来就写不进去，事后 `os.chmod` 也改不动（Windows 上 chmod 只动只读
    位），所以只能换一个更宽的权限另建一个，而不是事后放宽。`refresh.py` 复用同一套
    规则（D-211），不各写一份。
    """
    for attempt, mode in enumerate((0o700, *_DIR_MODE_FALLBACKS)):
        path = _temp_dir_name(prefix, attempt)
        try:
            os.mkdir(path, mode)
        except FileExistsError:  # pragma: no cover - 时间戳撞名，换下一个
            continue
        except OSError:
            continue
        if _dir_is_writable(path):
            if mode != 0o700:
                log.warning(
                    "临时目录权限降级：%s 在 0o700 下不可写，已按 0o%03o 创建",
                    purpose,
                    mode,
                )
            return str(path)
        _discard_dir(path)
    raise ApiError(
        "common.not_ready",
        f"{purpose}现在建不出来（权限受限），这次操作暂时做不了；请稍后重试，"
        "若一直这样请联系维护人员检查运行环境的临时目录权限",
        data=dict(_PROBE_FAILED_DATA),
    )


def _probe_failed(purpose: str) -> ApiError:
    """「探测失败」（读不到 / 写不进）与「空间不足」是两回事，错误码也必须分开。"""
    return ApiError(
        "common.not_ready",
        f"{purpose}当前无法探测，这次操作暂时做不了；请稍后重试，"
        "若一直这样请联系维护人员检查运行环境的临时目录与磁盘状态",
        data=dict(_PROBE_FAILED_DATA),
    )


# ---------------------------------------------------------------------------
# 导入预算（D-136）
# ---------------------------------------------------------------------------

#: 键前缀由 `dfc.config` 统一定义（D-194）；保留这个私有别名是因为测试夹具按
#: `tabular._ENV_PREFIX + "SCRATCH_DIR"` 拼键名注入环境。
_ENV_PREFIX = config.RESOURCE_IMPORT_ENV_PREFIX

#: 【偏离项】除暂存目录外，这些缺省值在未配置时直接生效（并记一次告警）。
DEFAULT_CONCURRENCY = 1
DEFAULT_MAX_UNCOMPRESSED_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_COMPRESSION_RATIO = 100
DEFAULT_MAX_COLUMNS = 256
DEFAULT_MAX_CELLS = 1_000_000
DEFAULT_MAX_SECONDS = 30
DEFAULT_MAX_PARSE_BYTES = 256 * 1024 * 1024

#: 每个单元格的解析内存估算（Python 字符串对象 + 列表槽位，含对象头开销）。
CELL_BYTES = 160

#: 压缩比只对不小于这个体积的文件生效：小文件本身解压开销占比高，容易被误判。
RATIO_MIN_BYTES = 64 * 1024

#: 每处理这么多行才检查一次时长，避免每格都读单调钟。
DEADLINE_EVERY = 2048

_warned: set[str] = set()
_gate_lock = threading.Lock()
_gate_in_flight = 0


@dataclass(frozen=True)
class Budget:
    """一次文件导入的预算快照（每次解析重新读环境变量，便于运维热改与测试注入）。"""

    concurrency: int
    max_uncompressed_bytes: int
    max_compression_ratio: int
    max_columns: int
    max_cells: int
    max_seconds: int
    max_parse_bytes: int
    scratch_dir: str


def _warn_once(key: str, message: str) -> None:
    if key in _warned:
        return
    _warned.add(key)
    log.warning("%s", message)


def _env_int(suffix: str, default: int) -> int:
    """读正整数预算；缺失用默认值、写坏同样回退默认值，两种情况各告警一次。

    键名与原始文本都经 :mod:`dfc.config` 取（D-194：部署键只有一个出口，不再各自
    直接读 `os.environ`），这里只负责解析、范围判断与告警。
    """
    name = config.resource_import_key(suffix)
    raw = config.resource_import_env(suffix)
    if raw is None or not raw.strip():
        _warn_once(
            name,
            f"导入预算 {name} 未配置，使用默认值 {default}（部署与运维文档暂无此键，见 D-136）",
        )
        return default
    try:
        value = int(str(raw).strip())
    except ValueError:
        value = 0
    if value < 1:
        _warn_once(
            f"{name}!invalid",
            f"导入预算 {name} 的取值 {raw!r} 不是正整数，已回退默认值 {default}",
        )
        return default
    return value


def budget() -> Budget:
    """当前生效的导入预算；`DFC_RESOURCE_IMPORT_SCRATCH_DIR` 没有默认值（未配置即拒）。"""
    return Budget(
        concurrency=_env_int("CONCURRENCY", DEFAULT_CONCURRENCY),
        max_uncompressed_bytes=_env_int("MAX_UNCOMPRESSED_BYTES", DEFAULT_MAX_UNCOMPRESSED_BYTES),
        max_compression_ratio=_env_int("MAX_COMPRESSION_RATIO", DEFAULT_MAX_COMPRESSION_RATIO),
        max_columns=_env_int("MAX_COLUMNS", DEFAULT_MAX_COLUMNS),
        max_cells=_env_int("MAX_CELLS", DEFAULT_MAX_CELLS),
        max_seconds=_env_int("MAX_SECONDS", DEFAULT_MAX_SECONDS),
        max_parse_bytes=_env_int("MAX_PARSE_BYTES", DEFAULT_MAX_PARSE_BYTES),
        scratch_dir=str(config.resource_import_env("SCRATCH_DIR") or "").strip(),
    )


def _megabytes(size: int) -> int:
    return max(1, (int(size) + 1024 * 1024 - 1) // (1024 * 1024))


def _scratch_probe(size_bytes: int, plan: Budget) -> None:
    """确认暂存目录可用（已配置、存在、可写、剩余空间够这次解析）并做一次真实落盘。"""
    if not plan.scratch_dir:
        raise TabularError(
            "too_large",
            "系统还没有配置文件导入的暂存目录，请联系管理员配置一个可写的目录后再导入文件",
            limit="scratch_dir",
        )
    path = Path(plan.scratch_dir)
    if not path.is_dir():
        raise TabularError(
            "too_large",
            "文件导入的暂存目录不存在或不是目录，请联系管理员检查部署配置",
            limit="scratch_dir",
        )
    need = min(plan.max_parse_bytes, max(int(size_bytes) * 8, 8 * 1024 * 1024))
    # D-211：先确认真能写进去，再读剩余空间。
    # 顺序不能反：宿主对目录权限更严时连 `shutil.disk_usage()` 都会抛 OSError，
    # 放在后面就会把「读不到磁盘状态」误报成「空间不足」。
    # 这里只探测、不改管理员配的目录权限：写不进去是环境问题，如实报「依赖未就绪」。
    if not _dir_is_writable(path):
        raise ApiError(
            "common.not_ready",
            "文件导入的暂存目录当前写不进去，这次导入暂时做不了；请稍后重试，"
            "若一直这样请联系维护人员检查该目录的权限",
            data=dict(_PROBE_FAILED_DATA),
        )
    # D-211：「探测失败」不是「空间不足」。以前这里 `except OSError: free = 0`，
    # 于是权限/宿主异常被翻译成 413 `dictionary.import_too_large` + `limit="scratch_dir"`，
    # 用户看到的是「磁盘不够」，真实原因却是读不到磁盘信息——静默误导。
    try:
        free = shutil.disk_usage(str(path)).free
    except OSError:
        raise _probe_failed("文件导入的暂存目录的剩余空间") from None
    if free < need:
        raise TabularError(
            "too_large",
            f"文件导入的暂存目录剩余空间不足，这次解析预计需要约 {_megabytes(need)} 兆字节，"
            "请联系管理员清理该目录或换一个空间更大的目录",
            limit="scratch_dir",
        )


class _Gate:
    """并发闸门：满员直接拒绝（不排队挂死），退出时一定归还名额。"""

    def __init__(self, limit: int) -> None:
        self.limit = max(1, int(limit))

    def __enter__(self) -> "_Gate":
        global _gate_in_flight
        with _gate_lock:
            if _gate_in_flight >= self.limit:
                raise TabularError(
                    "too_large",
                    "当前还有别的文件导入正在解析，请等它完成后再试；"
                    "如果确实需要同时导入多个文件，请联系管理员调大文件导入的并发数",
                    limit="concurrency",
                )
            _gate_in_flight += 1
        return self

    def __exit__(self, *_exc: Any) -> None:
        global _gate_in_flight
        with _gate_lock:
            if _gate_in_flight > 0:
                _gate_in_flight -= 1


class _Deadline:
    """解析时长闸门（单调时钟），每 `DEADLINE_EVERY` 步检查一次。"""

    def __init__(self, plan: Budget) -> None:
        self.limit = max(1, int(plan.max_seconds))
        self.started = time.monotonic()

    def tick(self, step: int = 0) -> None:
        if step % DEADLINE_EVERY:
            return
        if time.monotonic() - self.started > self.limit:
            raise TabularError(
                "too_large",
                f"文件解析超过 {self.limit} 秒仍未完成，已自动中止；"
                "请把文件按行拆分后分批导入，或先删掉多余的空白行列再试",
                limit="max_seconds",
            )


def _check_columns(count: int, plan: Budget) -> None:
    if count > plan.max_columns:
        raise TabularError(
            "too_large",
            f"文件里有 {count} 列，超过单表 {plan.max_columns} 列的上限；"
            "请删除不需要的列后重新导出再导入",
            limit="max_columns",
        )


def _check_cells(count: int, plan: Budget) -> None:
    if count > plan.max_cells:
        raise TabularError(
            "too_large",
            f"文件里有约 {count} 个单元格，超过 {plan.max_cells} 个的上限；"
            "请按行拆分后分批导入",
            limit="max_cells",
        )
    estimate = count * CELL_BYTES
    if estimate > plan.max_parse_bytes:
        raise TabularError(
            "too_large",
            f"这次解析预计占用约 {_megabytes(estimate)} 兆字节内存，"
            f"超过 {_megabytes(plan.max_parse_bytes)} 兆字节的上限；请按行拆分后分批导入",
            limit="max_parse_bytes",
        )


def _check_uncompressed(payload: bytes, plan: Budget) -> None:
    """XLSX 解压预算：读中央目录累计解压字节，超总量或压缩比过高即拒（zip bomb）。"""
    try:
        archive = zipfile.ZipFile(io.BytesIO(payload))
    except (zipfile.BadZipFile, OSError, ValueError):
        raise TabularError("invalid", "文件不是有效的 Excel 工作簿") from None
    payload_size = len(payload)
    try:
        total = 0
        ratio_limit = plan.max_compression_ratio
        for info in archive.infolist():
            total += int(info.file_size)
            if total > plan.max_uncompressed_bytes:
                raise TabularError(
                    "too_large",
                    f"文件解压后超过 {_megabytes(plan.max_uncompressed_bytes)} 兆字节的解压上限；"
                    "请拆分后分批导入",
                    limit="max_uncompressed_bytes",
                )
            if (
                payload_size >= RATIO_MIN_BYTES
                and payload_size > 0
                and total > payload_size * ratio_limit
            ):
                raise TabularError(
                    "too_large",
                    f"文件的压缩比过高（解压后体积是原文件的 {total // payload_size} 倍，"
                    f"上限 {ratio_limit} 倍）；请用未压缩的原始工作簿重新导出后导入",
                    limit="max_compression_ratio",
                )
    finally:
        archive.close()


def _field_type(field: Mapping[str, Any]) -> str:
    return str(field.get("type") or "")


def _needs_text_guard(text: str) -> bool:
    if text.startswith("~"):
        return True
    return _CONTROL_LEAD.sub("", text)[:1] in tuple(_FORMULA_LEAD) and bool(text)


def encode_cell(field: Mapping[str, Any], value: Any) -> str:
    """有类型值 → 单元格文本（导出方向）。`value is MISSING` 输出 `~missing`。"""
    if value is MISSING:
        return "~missing"
    if value is None:
        return "~null"
    ftype = _field_type(field)
    if ftype == "bool":
        return "true" if value else "false"
    if ftype == "binary":
        text = str(value)
    elif ftype in ("int64", "decimal"):
        text = str(value)
    else:
        text = str(value)
    if _needs_text_guard(text):
        return TEXT_PREFIX + text
    return text


def decode_cell(field: Mapping[str, Any], raw: Any) -> tuple[str, Any]:
    """单元格 → `(state, value)`；`state` ∈ {`value`,`null`,`missing`}。"""
    if raw is MISSING or raw is None:
        # CSV 侧用 MISSING 表示「这一列不存在」；XLSX 的空单元格是 None，按契约
        # :1725「空单元格表示空文本」，不是 NULL——表达 NULL 请写 `~null`。
        if raw is MISSING:
            return "missing", None
        if _field_type(field) == "string":
            return "value", ""
        raise TabularError("invalid", "空单元格只能用于文本列；表达空值请写 ~null")
    ftype = _field_type(field)
    # 原生数值/布尔只在**无损**时接受（契约：XLSX 导入原生数值仅整数/布尔可无损时接受）。
    if isinstance(raw, bool):
        if ftype == "bool":
            return "value", raw
        if ftype == "string":
            return "value", ("true" if raw else "false")
        raise TabularError("invalid", "布尔单元格只能导入到布尔或文本列")
    if isinstance(raw, int):
        if ftype in ("int64", "decimal"):
            return "value", str(raw)
        if ftype == "string":
            return "value", str(raw)
        raise TabularError("invalid", "数值单元格只能导入到数值或文本列")
    if isinstance(raw, float):
        raise TabularError("invalid", "不支持小数单元格，请按文本填写以免精度丢失")
    text = str(raw)
    if text == "~null":
        return "null", None
    if text == "~missing":
        return "missing", None
    if text.startswith(TEXT_PREFIX):
        text = text[len(TEXT_PREFIX):]
    if text == "":
        # 契约：空单元格 = 空串。非字符串列会按类型校验失败，不隐式转 NULL。
        if ftype == "string":
            return "value", ""
        raise TabularError("invalid", "空单元格只能用于文本列；表达空值请写 ~null")
    if ftype == "bool":
        lowered = text.strip().lower()
        if lowered in ("true", "1"):
            return "value", True
        if lowered in ("false", "0"):
            return "value", False
        raise TabularError("invalid", "布尔列只接受 true/false")
    return "value", text


def column_fields(
    headers: Sequence[Any],
    schema: Mapping[str, Any],
    column_mapping: Mapping[str, str] | None = None,
) -> list[str | None]:
    """表头 → `field_id`（`None` 表示该列忽略）。

    契约 :1551 要求 `column_mapping` 是「文件列名 → 稳定 field_id 的一一映射」，
    未映射的列一律拒绝：文件里的列名是客户数据的一部分，可能刚好和某个字段的显示
    名相同，也可能被改名后指向另一个字段。按名称/标识就近推断会让「看起来对上了」
    的列静默写进错误的字段，比直接拒绝危险得多。因此这里**不再猜列**——没有映射
    就报 `mapping_required`，由调用方转成客户可读的说明。
    """
    fields = [item for item in (schema.get("fields") or []) if isinstance(item, dict)]
    by_id = {str(item.get("field_id")): str(item.get("field_id")) for item in fields}
    if not column_mapping:
        raise TabularError("mapping_required", "这份数据还没有配置列对应关系，请先逐列指定")
    mapping: dict[str, str] = {}
    for key, value in column_mapping.items():
        key_text, value_text = str(key), str(value)
        if key_text in by_id and value_text not in by_id:
            # 也接受 field_id → 表头 的写法。
            mapping[value_text] = key_text
        else:
            mapping[key_text] = value_text
    seen: set[str] = set()
    out: list[str | None] = []
    for header in headers:
        text = "" if header is None else str(header).strip()
        if not text:
            raise TabularError("invalid", "文件表头存在空列名，请先补全表头后再上传")
        field_id = mapping.get(text)
        if field_id is None or field_id not in by_id:
            raise TabularError("invalid", f"文件里存在没有配置对应关系的列：{text}")
        if field_id in seen:
            raise TabularError("invalid", f"文件里存在重复的列：{text}")
        seen.add(field_id)
        out.append(field_id)
    return out


def build_csv(schema: Mapping[str, Any], rows: Iterable[Mapping[str, Any]]) -> bytes:
    """按 `schema` 顺序导出 CSV（UTF-8 + BOM，RFC4180，首行唯一列名）。"""
    fields = [item for item in (schema.get("fields") or []) if isinstance(item, dict)]
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow([str(item.get("name")) for item in fields])
    for cells in rows:
        writer.writerow([encode_cell(item, cells.get(str(item.get("field_id")), MISSING)) for item in fields])
    return (CSV_BOM + buffer.getvalue()).encode("utf-8")


def parse_csv(payload: bytes, *, limit_bytes: int) -> tuple[list[str], list[list[str]]]:
    if len(payload) > limit_bytes:
        raise TabularError("too_large", "文件超过导入体积上限")
    plan = budget()
    with _Gate(plan.concurrency):
        _scratch_probe(len(payload), plan)
        try:
            text = payload.decode("utf-8-sig")
        except UnicodeDecodeError:
            raise TabularError("invalid", "文件必须是 UTF-8 编码的 CSV") from None
        reader = csv.reader(io.StringIO(text, newline=""))
        clock = _Deadline(plan)
        rows: list[list[str]] = []
        cells = 0
        try:
            for index, row in enumerate(reader):
                clock.tick(index)
                # 按真实行宽、在入缓存之前增量计量：CSV 允许宽行（行宽不齐由导入侧
                # 以 `row_width_mismatch` 拒绝，那条规则要等解析完才跑），只按表头宽做
                # 后验会让「窄表头 + 极宽行」在校验前就把整个文件放大进内存。
                cells += len(row)
                _check_cells(cells, plan)
                rows.append(row)
        except csv.Error:
            raise TabularError("invalid", "CSV 解析失败，请检查引号是否配对") from None
    if not rows:
        raise TabularError("invalid", "文件里没有表头")
    headers = [str(item).strip() for item in rows[0]]
    data = rows[1:]
    _check_columns(len(headers), plan)
    return headers, data


def _openpyxl():
    try:
        from openpyxl import Workbook, load_workbook
        from openpyxl.styles import Font
    except ImportError:  # pragma: no cover - 依赖缺失只在部署环境出现
        raise TabularError("unsupported", "当前环境不支持 Excel 文件") from None
    return Workbook, load_workbook, Font


def _force_text_cell(cell: Any) -> None:
    """把单元格钉成显式文本（契约 :1725「XLSX 导出所有数据单元格为显式文本」）。

    openpyxl 按内容推断类型：`=...` 会变成公式（`data_type == "f"`）、`#N/A` 等
    会变成错误值（`"e"`）。导出件是客户回填的模板，必须保持 `"s"`，否则客户把它
    原样传回来时会被 `inspect_xlsx_security` 当成公式/错误单元格拒绝。
    """

    cell.data_type = "s"
    cell.number_format = "@"


def build_xlsx(
    schema: Mapping[str, Any],
    rows: Iterable[Mapping[str, Any]],
    *,
    unique_key: Sequence[str] = (),
    resource_name: str = "",
) -> bytes:
    """`data` 页放数据（全部显式文本），`schema` 页放字段说明与协议提示。"""
    Workbook, _, Font = _openpyxl()
    fields = [item for item in (schema.get("fields") or []) if isinstance(item, dict)]
    keys = {str(item) for item in unique_key}
    book = Workbook()
    data = book.active
    data.title = "data"
    data.append([str(item.get("name")) for item in fields])
    for cell in data[1]:
        cell.font = Font(bold=True)
        _force_text_cell(cell)
    for cells in rows:
        data.append(
            [encode_cell(item, cells.get(str(item.get("field_id")), MISSING)) for item in fields]
        )
        for cell in data[data.max_row]:
            _force_text_cell(cell)
    for column in data.columns:
        width = max((len(str(item.value or "")) for item in column), default=8)
        data.column_dimensions[column[0].column_letter].width = min(60, max(10, width + 2))
    sheet = book.create_sheet("schema")
    sheet.append(["字段", "标识", "类型", "可空", "唯一键"])
    for cell in sheet[1]:
        cell.font = Font(bold=True)
        _force_text_cell(cell)
    for item in fields:
        field_id = str(item.get("field_id"))
        sheet.append([
            str(item.get("name")),
            field_id,
            str(item.get("type")),
            "是" if item.get("nullable") else "否",
            "是" if field_id in keys else "",
        ])
        for cell in sheet[sheet.max_row]:
            _force_text_cell(cell)
    notes = [
        "填写说明（dfc-text-v1）",
        "1) 数据请填在 data 页；列名可以调换顺序，但不要改名。",
        "2) 空单元格表示空文本；要表示空值请填 ~null。",
        "3) 以 ~ 开头、或以 = + - @ 开头的文本，请保留导出时的 ~text: 前缀。",
        "4) 请勿在 data 页插入小计行或合并单元格。",
    ]
    if resource_name:
        notes.insert(1, f"资源：{resource_name}")
    # 说明从最后一个字段行之后开始写；旧实现把首行硬编码成第 3 行，字段数 ≥2 时
    # 会覆盖说明页的字段行（审计 Q03）。
    start = sheet.max_row + 1
    for index, line in enumerate(notes):
        _force_text_cell(sheet.cell(row=start + index, column=1, value=line))
    buffer = io.BytesIO()
    book.save(buffer)
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# 上传建字典的 XLSX 安全体检（契约 §9.10.2 上传建字典合同）
# ---------------------------------------------------------------------------

#: 包内被禁的路径前缀：外部链接、嵌入对象、ActiveX 控件。
_BLOCKED_XLSX_PREFIXES = (
    "xl/externallinks/",
    "xl/embeddings/",
    "xl/activex/",
)

_WORKBOOK_XML = "xl/workbook.xml"
_WORKBOOK_RELS = "xl/_rels/workbook.xml.rels"

_SHEET_TAG_RE = re.compile(rb"<(?:\w+:)?sheet\b([^>]*?)/?>")
_REL_TAG_RE = re.compile(rb"<(?:\w+:)?Relationship\b([^>]*?)/?>")
_FORMULA_CELL_RE = re.compile(rb"<(?:\w+:)?f[\s/>]")
_ERROR_CELL_RE = re.compile(rb'<(?:\w+:)?c\b[^>]*\bt="e"')
_MERGE_CELL_RE = re.compile(rb'<(?:\w+:)?mergeCell\b[^>]*\bref="([^"]+)"')
_DIMENSION_RE = re.compile(rb'<(?:\w+:)?dimension\b[^>]*\bref="([^"]+)"')
_CELL_REF_RE = re.compile(rb"^\$?([A-Za-z]{1,3})\$?(\d+)$")

_ATTR_CACHE: dict[str, re.Pattern[bytes]] = {}

#: XML 预定义实体；工作表名等属性值里可能出现。
_XML_ENTITIES = (
    ("&lt;", "<"),
    ("&gt;", ">"),
    ("&quot;", '"'),
    ("&apos;", "'"),
    ("&amp;", "&"),
)


def _xml_text(raw: bytes) -> str:
    """属性值 / 文本节点解码（含 XML 预定义实体）。"""
    text = raw.decode("utf-8", "replace")
    for entity, char in _XML_ENTITIES:
        text = text.replace(entity, char)
    return text


def _xml_attr(tag: bytes, name: str) -> str:
    """从一个已抓到的元素起始标签里取属性值（属性顺序不固定，故逐个找）。"""
    pattern = _ATTR_CACHE.get(name)
    if pattern is None:
        pattern = re.compile(rb"\b" + name.encode("ascii") + rb'="([^"]*)"')
        _ATTR_CACHE[name] = pattern
    found = pattern.search(tag)
    return _xml_text(found.group(1)) if found else ""


def _cell_ref(ref: str) -> tuple[int, int] | None:
    """`B7` / `$B$7` → (列号, 行号)，1 起算；解析不了返回 None。"""
    found = _CELL_REF_RE.match(ref.strip().encode("ascii", "replace"))
    if not found:
        return None
    column = 0
    for char in found.group(1).decode("ascii").upper():
        column = column * 26 + (ord(char) - 64)
    return column, int(found.group(2))


def _a1_range(ref: str) -> tuple[int, int, int, int] | None:
    """`A1:F9` → (min_col, min_row, max_col, max_row)；单格则四值相等。"""
    parts = ref.split(":")
    first = _cell_ref(parts[0])
    if first is None:
        return None
    if len(parts) == 1:
        return first[0], first[1], first[0], first[1]
    second = _cell_ref(parts[1])
    if second is None:
        return None
    return (
        min(first[0], second[0]),
        min(first[1], second[1]),
        max(first[0], second[0]),
        max(first[1], second[1]),
    )


def _overlaps(left: tuple[int, int, int, int], right: tuple[int, int, int, int]) -> bool:
    return (
        left[0] <= right[2]
        and left[2] >= right[0]
        and left[1] <= right[3]
        and left[3] >= right[1]
    )


def _sheet_entries(archive: zipfile.ZipFile, workbook: bytes) -> list[dict[str, str]]:
    """从 `xl/workbook.xml` + `xl/_rels/workbook.xml.rels` 还原页表（含隐藏页）。"""
    relations: dict[str, str] = {}
    try:
        rels = archive.read(_WORKBOOK_RELS)
    except KeyError:
        rels = b""
    for tag in _REL_TAG_RE.findall(rels):
        rel_id = _xml_attr(tag, "Id")
        target = _xml_attr(tag, "Target")
        if rel_id and target:
            relations[rel_id] = target

    entries: list[dict[str, str]] = []
    for position, tag in enumerate(_SHEET_TAG_RE.findall(workbook), start=1):
        name = _xml_attr(tag, "name")
        path = relations.get(_xml_attr(tag, "r:id")) or f"worksheets/sheet{position}.xml"
        path = path.lstrip("/")
        if not path.startswith("xl/"):
            path = "xl/" + path
        entries.append(
            {
                "name": name,
                "state": _xml_attr(tag, "state") or "visible",
                # 关系目标里可能用 `../worksheets/sheet1.xml` 这类相对路径。
                "path": path.replace("xl/../", "xl/").replace("/../", "/"),
            }
        )
    return entries


def inspect_xlsx_security(payload: bytes, *, sheet: str | None = None) -> str:
    """上传建字典的 XLSX 安全体检，返回要解析的数据页名。

    为什么需要这一层
    ----------------
    `parse_xlsx` 用 openpyxl 的 `read_only=True, data_only=True` 只读值：公式单元格
    读成 `None`、看不到合并单元格、也只看得到一页。契约 §9.10.2「上传建字典合同」
    要求上传入口在上表之前就把公式、宏、外部链接、嵌入对象、错误单元格与合并单元格
    拒掉，并且要**检查所有页**（不能只看选中页），所以这里自己解一遍 zip。

    选页规则（同一节）
    ------------------
    - 指定 `sheet`：必须存在且可见；
    - 未指定：除 `schema` 页外必须**恰好一张**可见工作表（不限页名 `data`）；
    - 不合并多页、不偷读隐藏页。

    失败抛 `TabularError`：`unsupported`（宏工作簿）/`invalid`（其余内容问题），
    由 `_tabular_error` 翻成 415 / 422。
    """
    plan = budget()
    _check_uncompressed(payload, plan)

    try:
        archive = zipfile.ZipFile(io.BytesIO(payload))
    except (zipfile.BadZipFile, OSError) as exc:
        raise TabularError("invalid", "文件不是有效的 Excel 工作簿") from exc

    with archive:
        names = archive.namelist()
        for name in names:
            lowered = name.lower()
            if lowered.endswith("vbaproject.bin"):
                raise TabularError(
                    "unsupported", "不支持启用宏的工作簿（.xlsm），请另存为 .xlsx 后重试"
                )
            if any(lowered.startswith(prefix) for prefix in _BLOCKED_XLSX_PREFIXES):
                raise TabularError(
                    "invalid", "工作簿不允许外部链接、嵌入对象或 ActiveX 控件，请先删除后重试"
                )

        try:
            workbook = archive.read(_WORKBOOK_XML)
        except KeyError as exc:
            raise TabularError("invalid", "文件不是有效的 Excel 工作簿") from exc

        entries = _sheet_entries(archive, workbook)
        if not entries:
            raise TabularError("invalid", "工作簿里没有工作表")

        if sheet:
            wanted = str(sheet).strip()
            picked = next((item for item in entries if item["name"] == wanted), None)
            if picked is None:
                raise TabularError("invalid", f"工作表「{wanted}」不存在")
            if picked["state"] != "visible":
                raise TabularError("invalid", f"工作表「{wanted}」不是可见工作表")
        else:
            candidates = [
                item for item in entries if item["state"] == "visible" and item["name"] != "schema"
            ]
            if len(candidates) != 1:
                raise TabularError(
                    "invalid",
                    "未指定 sheet 时，除 schema 页外必须恰好有一张可见工作表；"
                    "请在 sheet 字段点名要导入的数据页",
                )
            picked = candidates[0]

        # 所有页都要检查，不能只看选中页：隐藏页同样可能带公式/错误值。
        bodies: dict[str, bytes] = {}
        for item in entries:
            try:
                body = archive.read(item["path"])
            except KeyError as exc:
                raise TabularError("invalid", "文件不是有效的 Excel 工作簿") from exc
            bodies[item["name"]] = body
            if _FORMULA_CELL_RE.search(body):
                raise TabularError(
                    "invalid",
                    f"工作表「{item['name']}」含公式单元格，请先「粘贴为值」后再上传",
                )
            if _ERROR_CELL_RE.search(body):
                raise TabularError(
                    "invalid",
                    f"工作表「{item['name']}」含错误单元格（#REF!/#VALUE! 等），请先修正",
                )

        data_body = bodies.get(picked["name"], b"")

    dimension = _DIMENSION_RE.search(data_body)
    bounds = _a1_range(_xml_text(dimension.group(1))) if dimension else None
    for raw_ref in _MERGE_CELL_RE.findall(data_body):
        merged = _a1_range(_xml_text(raw_ref))
        if merged is None:
            continue
        if bounds is None or _overlaps(merged, bounds):
            raise TabularError(
                "invalid", "数据区域含合并单元格，请先取消合并（或改成单行表头）后再上传"
            )

    return picked["name"]

def parse_xlsx(
    payload: bytes, *, limit_bytes: int, sheet: str | None = None
) -> tuple[list[str], list[list[Any]]]:
    """读 `data` 页（或指定页）：首行表头，其余为单元格原始值（`None` 表示空）。"""
    if len(payload) > limit_bytes:
        raise TabularError("too_large", "文件超过导入体积上限")
    plan = budget()
    with _Gate(plan.concurrency):
        _scratch_probe(len(payload), plan)
        _check_uncompressed(payload, plan)
        _, load_workbook, _ = _openpyxl()
        try:
            book = load_workbook(io.BytesIO(payload), read_only=True, data_only=True)
        except Exception:  # noqa: BLE001 - 损坏/非 xlsx 都是同一类客户端错误
            raise TabularError("invalid", "文件不是有效的 Excel 工作簿") from None
        try:
            title = sheet or ("data" if "data" in book.sheetnames else book.sheetnames[0])
            if title not in book.sheetnames:
                raise TabularError("invalid", "工作表不存在")
            worksheet = book[title]
            iterator = worksheet.iter_rows(values_only=True)
            try:
                header_row = next(iterator)
            except StopIteration:
                raise TabularError("invalid", "文件里没有表头") from None
            headers = ["" if item is None else str(item).strip() for item in header_row]
            _check_columns(len(headers), plan)
            clock = _Deadline(plan)
            width = max(1, len(headers))
            rows: list[list[Any]] = []
            for index, row in enumerate(iterator):
                clock.tick(index)
                rows.append(list(row))
                if not (index + 2) % DEADLINE_EVERY:
                    # 边读边核算单元格与内存估算，超限就地中止，不会先把整本工作簿读进内存。
                    _check_cells((index + 2) * width, plan)
        finally:
            book.close()
    while rows and all(item is None or str(item).strip() == "" for item in rows[-1]):
        rows.pop()
    _check_cells((len(rows) + 1) * max(1, len(headers)), plan)
    return headers, rows
