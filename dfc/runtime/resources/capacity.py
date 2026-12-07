"""资源快照流式物化的**显式容量阈值**（`capacity_live`，架构 `:242`/`:248`/`:256`）。

设计只承认三类「容量」理由可以拒绝**本次完整物化**，其余一律不得拒绝：

1. **单值上限**（`restricted.SCALAR_LIMIT_BYTES`，默认 64 MiB）：一行的某个字符串/字节值
   超限。这一条本来就在读取侧，本模块只负责把它算进「三阈值」的统一口径；
2. **活动工作集**（本模块 `live_limits`）：*当前批* 的行数与估算字节、*当前行* 的长度；
   **不是**累计行数/累计字节/累计节点数。设计 `:248` 明令「累计资源大小本身不是该拒绝
   条件」，所以这里所有累计量只记账、不判限；
3. **物理能力**（本模块 `disk_budget` / `_Spool`）：目标盘剩余空间与本次物化的写入预算。
   预算来自启动预检（剩余空间 × 比例上限，或被 `DFC_RESOURCE_CAPACITY_BYTES` 解掉）
   加逐批 **实际写入增量** 检查（冻结余量兜住其它进程的瞬时占用）。

超出任何一条都是**容量级失败**：`ResourceWorksetError` / `CapacityError` 向上抛，由
`materialize` 折成既有的 `common.internal_error`（不新增公开错误码），文案复用
`_CAPACITY`（「资源版本只读物化失败：{reason}」），不含「不可解码」「重新发布」。
不静默截断、不丢行：被拒的版本不安装、不发布 ready；外排临时文件默认回收，失败保留
用 `DFC_RESOURCE_FAILED_KEEP` 显式打开（仅供诊断，`.dfc-mat-*` 前缀不会被当成产物）。

## 默认值依据（都是「本机实现能力」，不是合同容量上限）

- `DFC_RESOURCE_WORKSET_ROWS`（默认 8_000_000，当前批行数）：生产者按
  `codec.BATCH_ROWS`=1000 行切批，读取侧 `restricted.MAX_BATCH_ROWS`=4000 是**单批**
  硬上限；物化侧再按 schema 列数放宽代理批次，默认取「4000 × 2000 列」，与索引上限
  `MAX_INDEX_ROWS`=4_000_000 同一量级，足够覆盖宽表批次，远小于「整份资源」。
- `DFC_RESOURCE_WORKSET_BYTES`（默认 2 GiB，当前批估算字节）：批内行按「每列 32 字节
  估算 + 各字符串/字节值真实长度」计；2 GiB 与 `_SMALL_FILE_LIMIT`、外排块大小同量级，
  约为常见 worker 单核可用内存的 1/8（§3.2.1「须监控并由运维人工规划」，不设配额）。
- `DFC_RESOURCE_ROW_BYTES`（默认 1 GiB，单行估算字节）：介于单值上限 64 MiB 与批上限
  2 GiB 之间；关键是**转换前**就拒绝超长行，而不是先把它编码进外排再发现。
- `DFC_RESOURCE_CAPACITY_BYTES`（默认 0 = 不设固定上限）：物化派生产物的合同字节上限。
  设计 `:248` 明确「512 MiB 一类实现常量不是合同容量上限」，因此默认 **不设** 固定值；
  配置了才在预估与逐批检查时生效。
- `DFC_RESOURCE_DISK_HEADROOM`（默认 0.10）：预检与逐批检查都预留目标盘剩余空间的
  10% 给并发进程与本进程后续写入；低于它即有 ENOSPC 风险。
- `DFC_RESOURCE_DISK_RATIO`（默认 0.25）：预估派生产物最多占用「剩余空间 − 预留」的
  1/4。依据是 §3.2.1「不设单资源或整机总容量上限」——一次物化不该把一台 worker 的
  工作盘用掉大半，否则同机其它版本的物化/索引会撞 ENOSPC；需要更激进时用
  `DFC_RESOURCE_CAPACITY_BYTES` 或 `DFC_RESOURCE_DISK_RATIO` 显式放宽。
- `DFC_RESOURCE_FAILED_KEEP`（默认 0）：失败后是否保留 `.dfc-mat-*` 外排临时文件（诊断用）。

所有环境变量每次调用都重读（与 `restricted._env_int` 同风格），非法值回落到默认值。
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

#: 当前批（代理批次）的行数上限——工作集阈值之一
WORKSET_ROWS_ENV = "DFC_RESOURCE_WORKSET_ROWS"
WORKSET_ROWS = 8_000_000

#: 当前批的行内容估算字节上限——工作集阈值之一
WORKSET_BYTES_ENV = "DFC_RESOURCE_WORKSET_BYTES"
WORKSET_BYTES = 2 * 1024 * 1024 * 1024

#: 单个源行按估算口径的字节上限（在编码进外排**之前**判）
ROW_BYTES_ENV = "DFC_RESOURCE_ROW_BYTES"
ROW_BYTES = 1024 * 1024 * 1024

#: 物化派生产物的合同字节上限；0 = 不设固定上限（设计 `:248`：不得凭实现常量封顶）
CAPACITY_BYTES_ENV = "DFC_RESOURCE_CAPACITY_BYTES"
CAPACITY_BYTES = 0

#: 目标盘剩余空间里必须留出的比例（预检与逐批都按它判）
DISK_HEADROOM_ENV = "DFC_RESOURCE_DISK_HEADROOM"
DISK_HEADROOM = 0.10

#: 预估派生产物最多占「剩余空间 − 预留」的比例
DISK_RATIO_ENV = "DFC_RESOURCE_DISK_RATIO"
DISK_RATIO = 0.25

#: 失败后是否保留 `.dfc-mat-*` 外排临时文件（诊断用；默认回收）
FAILED_KEEP_ENV = "DFC_RESOURCE_FAILED_KEEP"

#: 估算一行时每列的固定开销（键、MessagePack 头、Python 对象头）
COLUMN_OVERHEAD = 32

#: 实测写入量（工作集）与派生产物大小的比例：派的 ≈ 3.6 倍（定长行实测），
#: 这里不靠它判限，只用于向调用方**报告**同一量级的估算值（`_Spool.estimate`）。
WRITE_TO_PAYLOAD = 4.0


class CapacityError(RuntimeError):
    """物化的物理能力不足（目标盘剩余空间/写入预算/映射地址空间）。

    与 `restricted.ResourceWorksetError` 一样属于「本机实现能力不足」，**不是**内容损坏：
    `materialize` 把它与 `ResourceWorksetError`、`MemoryError` 一起折成
    `_CAPACITY`（`common.internal_error`），不套用「不可解码/重新发布」措辞。
    """


# --------------------------------------------------------------------------- #
# 参数：每次调用都重读环境变量
# --------------------------------------------------------------------------- #
def _env_int(name: str, default: int, *, allow_zero: bool = False) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    if value < 0 or (value == 0 and not allow_zero):
        return default
    return value


def _env_ratio(name: str, default: float) -> float:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not (0.0 <= value < 1.0):
        return default
    return value


def _env_flag(name: str) -> bool:
    return (os.environ.get(name) or "").strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class LiveLimits:
    """三阈值里属于本模块的两类（活动工作集 + 合同字节上限）的当前取值。"""

    workset_rows: int
    workset_bytes: int
    row_bytes: int
    capacity_bytes: int

    def describe(self) -> str:
        """运维可读的一行（进证据与日志）：带 env 名，便于对照。"""
        return (
            f"活动工作集: 当前批行数≤{self.workset_rows}（{WORKSET_ROWS_ENV}）、"
            f"当前批字节≤{self.workset_bytes}（{WORKSET_BYTES_ENV}）、"
            f"单行字节≤{self.row_bytes}（{ROW_BYTES_ENV}）；"
            f"合同字节上限={self.capacity_bytes or '未设'}（{CAPACITY_BYTES_ENV}）；"
            f"索引行数≤{_index_rows()}（本机实现上限）"
        )


def _index_rows() -> int:
    from dfc.runtime.resources import materialize as _materialize

    return int(_materialize.MAX_INDEX_ROWS)


def live_limits() -> LiveLimits:
    """读取当前生效的工作集阈值（环境变量优先，非法值回落默认值）。"""
    return LiveLimits(
        workset_rows=_env_int(WORKSET_ROWS_ENV, WORKSET_ROWS),
        workset_bytes=_env_int(WORKSET_BYTES_ENV, WORKSET_BYTES),
        row_bytes=_env_int(ROW_BYTES_ENV, ROW_BYTES),
        capacity_bytes=_env_int(CAPACITY_BYTES_ENV, CAPACITY_BYTES, allow_zero=True),
    )


def failed_keep() -> bool:
    """失败后是否保留外排临时文件（默认否：只在需要诊断时打开）。"""
    return _env_flag(FAILED_KEEP_ENV)


# --------------------------------------------------------------------------- #
# 活动工作集：量当前行/当前批（累计量只记账）
# --------------------------------------------------------------------------- #
def measure_row(row: Any) -> int:
    """一行的估算字节：每列固定开销 + 各字符串/字节值的真实长度（其余标量按开销计）。

    这是**工作集**口径（内存里这一行占多少），不是线格式字节数——判限要在编码之前
    就能算出来，否则「先分配后计量」。
    """
    total = 0
    for name, value in row.items():
        total += COLUMN_OVERHEAD
        if isinstance(value, str):
            total += len(value.encode("utf-8", "surrogatepass"))
        elif isinstance(value, (bytes, bytearray, memoryview)):
            total += len(value)
    return max(total, COLUMN_OVERHEAD)


class WorksetMeter:
    """逐行推进的**活动工作集**计数器：只保留当前批的累计，跨批清零。

    `rows_total` / `bytes_total` 只是记账（报告用），**不参与判限**——累计资源大小本身
    不是拒绝条件（设计 `:248`）。
    """

    __slots__ = ("limits", "batch_rows", "batch_bytes", "rows_total", "bytes_total")

    def __init__(self, limits: LiveLimits) -> None:
        self.limits = limits
        self.batch_rows = 0
        self.batch_bytes = 0
        self.rows_total = 0
        self.bytes_total = 0

    # -- 判限 ------------------------------------------------------------ #
    def start_row(self) -> None:
        """一批开始时调用（读取侧每交付一批，就开一个新的活动工作集）。"""
        self.batch_rows = 0
        self.batch_bytes = 0

    def add(self, size: int) -> None:
        """记入一行；越过活动工作集就抛 `ResourceWorksetError`（容量级）。"""
        from dfc.runtime.resources.restricted import ResourceWorksetError

        limits = self.limits
        if size > limits.row_bytes:
            raise ResourceWorksetError(
                f"单行估算 {size} 字节超过当前行工作集上限 {limits.row_bytes}"
                f"（{ROW_BYTES_ENV}）；拒绝本次完整物化，不截断该行"
            )
        self.batch_rows += 1
        self.batch_bytes += size
        self.rows_total += 1
        self.bytes_total += size
        if self.batch_rows > limits.workset_rows:
            raise ResourceWorksetError(
                f"当前批行数超过活动工作集 {limits.workset_rows} 行"
                f"（{WORKSET_ROWS_ENV}；累计 {self.rows_total} 行不是拒绝理由）；"
                "拒绝本次完整物化，不截断剩余行"
            )
        if self.batch_bytes > limits.workset_bytes:
            raise ResourceWorksetError(
                f"当前批估算字节超过活动工作集 {limits.workset_bytes}"
                f"（{WORKSET_BYTES_ENV}；累计 {self.bytes_total} 字节不是拒绝理由）；"
                "拒绝本次完整物化，不截断剩余行"
            )


def check_capacity_bytes(estimate: int) -> None:
    """合同字节上限（`DFC_RESOURCE_CAPACITY_BYTES`，未配置则永不拒绝）。"""
    limit = live_limits().capacity_bytes
    if limit and estimate > limit:
        raise CapacityError(
            f"预估派生产物 {estimate} 字节超过物化容量上限 {limit}"
            f"（{CAPACITY_BYTES_ENV}）；拒绝本次完整物化，不截断、不发布半成品"
        )


# --------------------------------------------------------------------------- #
# 物理能力：目标盘剩余空间与写入预算
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class DiskBudget:
    """一次物化的目标盘预算快照（预检时算一次，逐批按实际写入增量推进）。

    `spent` 是**实测**已写入的外排字节（逐批累加）；`reserve` 给索引/meta/manifest 这类
    安装期小文件留余量。越界一律抛 `CapacityError`，不截断当前批、不发布半成品。
    """

    free: int
    headroom: int
    limit: int
    #: 已预占的写入量（实测外排字节），逐批累加
    spent: int = 0
    #: 安装期小文件（索引/meta/manifest）的预留写入量
    reserve: int = 0

    def allowed(self) -> int:
        """本次物化可写入的上限（≤ 剩余空间 − 预留）。"""
        return min(self.limit, max(self.free - self.headroom, 0))

    def charge(self, would: int, directory: str | os.PathLike[str] | None = None) -> DiskBudget:
        """逐批增量检查：把「下一批还要写多少」记到已用额上，越界抛 `CapacityError`。

        给了 `directory` 就**重新**取一次实际剩余空间（同机其它进程在本次物化期间把盘
        吃满也能发现；`headroom` 兜住瞬时占用）。返回值是推进后的预算，调用方自己持有。
        """
        current = recheck_disk(self, directory) if directory is not None else self
        allowed = current.allowed()
        if current.spent + current.reserve + would > allowed:
            raise CapacityError(_write_reason(allowed, current.spent + current.reserve, would))
        object.__setattr__(current, "spent", current.spent + would)
        return current


def recheck_disk(
    budget: DiskBudget, directory: str | os.PathLike[str] | None
) -> DiskBudget:
    """按**当前**剩余空间刷新预算（保留已用额与预检时的上限）；盘查询失败抛 `CapacityError`。

    `limit` 保持预检时算出的值，不随本次自己的写入一起缩小——否则 `spent` 与变小的
    `limit` 会把同一笔写入算两遍，实际能写的量远小于预检承诺。外部进程吃掉空间时
    `free - headroom` 这一项会先掉下来，`allowed()` 取两者较小值仍能提前发现。
    """
    if directory is None:
        return budget
    path = os.fspath(directory)
    try:
        usage = shutil.disk_usage(path)
    except OSError as exc:
        raise CapacityError(
            f"无法读取物化目标盘的剩余空间（{exc.strerror or '磁盘查询失败'}）"
        ) from exc
    headroom_ratio = _env_ratio(DISK_HEADROOM_ENV, DISK_HEADROOM)
    headroom = int(usage.free * headroom_ratio)
    return DiskBudget(
        free=usage.free,
        headroom=headroom,
        limit=budget.limit,
        spent=budget.spent,
        reserve=budget.reserve,
    )


def disk_budget(
    directory: str | os.PathLike[str], estimate: int, *, index_estimate: int = 0
) -> DiskBudget:
    """预检：目标目录所在盘的剩余空间是否覆盖「本次预估写入 + 预留」。

    `estimate` 是本次外排/产物写入量的估算；`index_estimate` 是索引文件的预估字节。
    超限抛 `CapacityError`（容量级），文案给出剩余/预留/预算三个数便于运维判断。
    """
    path = os.fspath(directory)
    try:
        usage = shutil.disk_usage(path)
    except OSError as exc:
        raise CapacityError(f"无法读取物化目标盘的剩余空间（{exc.strerror or '磁盘查询失败'}）") from exc
    headroom_ratio = _env_ratio(DISK_HEADROOM_ENV, DISK_HEADROOM)
    ratio = _env_ratio(DISK_RATIO_ENV, DISK_RATIO)
    headroom = int(usage.free * headroom_ratio)
    usable = max(usage.free - headroom, 0)
    limit = int(usable * ratio)
    if estimate + index_estimate > limit:
        raise CapacityError(
            f"物化目标盘空间不足：本次预估写入 {estimate + index_estimate} 字节，"
            f"可用预算 {limit} 字节（剩余 {usage.free}、预留 {headroom}；"
            f"{DISK_RATIO_ENV}={ratio:g}、{DISK_HEADROOM_ENV}={headroom_ratio:g}）；"
            "拒绝本次完整物化，不发布半成品"
        )
    return DiskBudget(
        free=usage.free, headroom=headroom, limit=limit, reserve=int(index_estimate)
    )


#: 单个索引文件在安装期的预留写入量（索引行远比行区小，但也会随行数增长）
INDEX_FILE_RESERVE = 1 << 20


def reserve_for(index_count: int) -> int:
    """安装期小文件（每个索引 + meta/manifest）的预留写入量。

    预留只影响 `DiskBudget.charge` 的余量，不影响「能不能开始物化」的预检判断——
    预检已经把同一笔量算进 `index_estimate`。
    """
    return INDEX_FILE_RESERVE * max(int(index_count), 0) + (64 << 10)


def estimate_write(size_bytes: int, column_count: int) -> int:
    """不依赖行内容的写入量估算：按源快照字节数 × `WRITE_TO_PAYLOAD` 定界。

    只用于**预检**（此时还没解码任何行）。实际写入量由 `_Spool` 逐批实测，预检估算
    偏保守只会更早拒绝，不会放过超预算的物化。
    """
    return int(int(size_bytes) * WRITE_TO_PAYLOAD) + COLUMN_OVERHEAD * max(int(column_count), 1)


def _write_reason(allowed: int, spent: int, would: int) -> str:
    return (
        f"物化目标盘写入预算不足：本次允许写入 {allowed} 字节，"
        f"已写 {spent} 字节，下一批还需 {would} 字节；拒绝本次完整物化，不发布半成品"
    )


# --------------------------------------------------------------------------- #
# 批流：把「读取侧的批边界」与「逐批判限」接在一起
# --------------------------------------------------------------------------- #
def iter_row_batches(
    source: Any,
    *,
    limits: LiveLimits | None = None,
    **read_limits: Any,
) -> Iterable[list[dict[str, Any]]]:
    """逐批交付快照行，并按**活动工作集**判限（每批一个工作集，批末清零）。

    读取侧（`restricted.iter_rows`）本身就是逐批交付的，但对外只暴露行流；物化侧需要
    在「当前批」边界上清零工作集，所以这里直接驱动 `iter_batches()`，批边界与
    `codec.BATCH_ROWS` 的编码批次严格对齐（1030 行的窄行用例就是靠这一点跨过旧 20M
    累计节点门禁）。读取侧的失败分类原样上抛（内容损坏 / 工作集不足两级不变）。
    """
    from dfc.runtime.resources.restricted import iter_batches as _iter_batches

    current = limits if limits is not None else live_limits()
    meter = WorksetMeter(current)
    for batch in _iter_batches(source, **read_limits):
        meter.start_row()
        for row in batch:
            meter.add(measure_row(row))
        yield batch


# --------------------------------------------------------------------------- #
# 失败保留（诊断）与清理
# --------------------------------------------------------------------------- #
def retain_failed() -> bool:
    """失败后是否保留本次的外排临时文件（`DFC_RESOURCE_FAILED_KEEP`）。"""
    return failed_keep()


def cleanup_failed(
    targets: Iterable[str | os.PathLike[str]] | str | os.PathLike[str],
    *,
    keep: bool | None = None,
) -> list[str]:
    """失败清理：删掉**本次物化自己的**外排/暂存文件，返回删掉的名字。

    只收显式给出的路径，**不按目录通配删**：同一目录里可能还有其它进程正在物化的
    `.dfc-mat-*` 外排文件，按前缀扫会把别人的临时文件删掉（对方随后写入就变 OSError）。
    因此清理的单位是「本次调用拿到的路径」，由调用方（`_convert` 的外排句柄、
    `_install_artifact` 的 staging）自己交出来。

    `keep`/`DFC_RESOURCE_FAILED_KEEP` 打开时**只保留、不删除**：这些文件不是产物
    （`_install_artifact` 只在 staging 完整后 `os.replace` 成版本目录），保留它们不会让
    reader 看到半成品，只为诊断。成功路径不经过这里（外排句柄 `discard()` + staging 回收）。
    """
    retained = failed_keep() if keep is None else bool(keep)
    if retained:
        return []
    if isinstance(targets, (str, os.PathLike)):
        paths = [targets]
    else:
        paths = list(targets)
    removed: list[str] = []
    for target in paths:
        entry = Path(os.fspath(target))
        name = entry.name
        if not name:
            continue
        try:
            if entry.is_dir():
                for child in entry.iterdir():
                    try:
                        os.chmod(child, 0o666)
                    except OSError:
                        pass
                os.chmod(entry, 0o777)
                shutil.rmtree(entry, ignore_errors=True)
            elif entry.exists():
                os.chmod(entry, 0o666)
                os.unlink(entry)
            else:
                continue
        except OSError:
            continue
        removed.append(name)
    return removed


def describe(limits: LiveLimits | None = None) -> dict[str, Any]:
    """当前生效阈值（进证据/日志；不参与判限）。"""
    current = limits if limits is not None else live_limits()
    return {
        "workset_rows": current.workset_rows,
        "workset_bytes": current.workset_bytes,
        "row_bytes": current.row_bytes,
        "capacity_bytes": current.capacity_bytes,
        "disk_headroom": _env_ratio(DISK_HEADROOM_ENV, DISK_HEADROOM),
        "disk_ratio": _env_ratio(DISK_RATIO_ENV, DISK_RATIO),
        "failed_keep": failed_keep(),
        "env": {
            "workset_rows": WORKSET_ROWS_ENV,
            "workset_bytes": WORKSET_BYTES_ENV,
            "row_bytes": ROW_BYTES_ENV,
            "capacity_bytes": CAPACITY_BYTES_ENV,
            "disk_headroom": DISK_HEADROOM_ENV,
            "disk_ratio": DISK_RATIO_ENV,
            "failed_keep": FAILED_KEEP_ENV,
        },
    }


__all__: Sequence[str] = (
    "CAPACITY_BYTES",
    "CAPACITY_BYTES_ENV",
    "CapacityError",
    "COLUMN_OVERHEAD",
    "DISK_HEADROOM",
    "DISK_HEADROOM_ENV",
    "DISK_RATIO",
    "DISK_RATIO_ENV",
    "DiskBudget",
    "FAILED_KEEP_ENV",
    "INDEX_FILE_RESERVE",
    "LiveLimits",
    "ROW_BYTES",
    "ROW_BYTES_ENV",
    "WORKSET_BYTES",
    "WORKSET_BYTES_ENV",
    "WORKSET_ROWS",
    "WORKSET_ROWS_ENV",
    "WRITE_TO_PAYLOAD",
    "WorksetMeter",
    "check_capacity_bytes",
    "cleanup_failed",
    "describe",
    "disk_budget",
    "estimate_write",
    "failed_keep",
    "iter_row_batches",
    "live_limits",
    "measure_row",
    "reserve_for",
    "retain_failed",
)
