"""节点服务（契约 §9.6）：清单 / 注册 / 删除 / 进程 / 日志 / 配额。

节点是共享资源，清单不做数据级归属过滤（所有已登录角色都能看到同一份节点表）。

配额口径（设计 §7.1.1，:1335-1355；附录 A.1.6，:3838 起）：

- `quota` 是**持久**的 JSON 正整数，最小 1（设计 :1339-1341、契约 :1156-1157）；
  `quota_source` 只有 `cpu_default` / `manual` 两种来源，`quota_revision` 是独立单调
  CAS 修订；生效值就是已保存的 `quota`，不引入第二套自动配额（设计 :1345）。
- 当前**可设置上限**只由可信主机逻辑核心数决定：`cpu_logical_cores` 已知时等于该值，
  未知时为 8（设计 :1339、:1495、:1503）。这一上限**不**由采样新鲜度推导——采样过期只让
  监控值变 unknown/null（契约 :1157），既不清除已持久配额，也不改变可设置上限；
  设计要求「CPU变化仅更新观测值与可设置上限」，且「资源观测另带采样时间与未知状态，
  不引入容量评估状态或评估结论」（设计 :1344、:1350-1351）。
- 节点接口返回已保存配额、来源、修订、可信主机逻辑核心数、当前可设置上限、生效配额、
  未释放预留槽位与可新增槽位（设计 :1350-1351、契约 :1150-1157）。
  `effective_quota` 恒等于 `quota`；`available_slots = max(0, effective_quota -
  active_reserved_slots)`；不得用 `running` 冒充预留账（契约 :1157）。
- `active_reserved_slots` 取自 `dfc_stage_node_reservation`：该表 `state` 只有
  `active` / `released` 两态（`dfc/store/migrations/0008_runtime_exec.sql:42`），
  「结果 unknown 未确认释放」在本 schema 里就是尚未置 `released`、仍为 `active` 的行，
  因此按 `state = 'active'` 求和 `slots`（槽数而非行数）即为全部未释放预留
  （设计 :1070、:1347-1348、契约 :1157）。
- 监控值（`cpu` / `mem` / `mem_total_mb`）缺失或超过 180s 一律返回 null，不用 0 冒充
  未知；`cpu_logical_cores` / `cpu_cores` 是可信报告落库的机器事实（未知为 null），
  不是人工配额，也不随采样过期被改写（契约 :1153、:1157）。

本模块**不做**容量评估：没有 `capacity_status` 之类结论（设计 :1350-1351 明确要求
不引入容量评估状态或评估结论）。`capacity_of()` 只为兼容既有执行布局调用方保留，
其中 `capacity_status` 恒为 null（中性投影），`quota_cap` 即上述「当前可设置上限」。
"""

from __future__ import annotations

import contextlib
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Sequence

from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import ids, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged
from dfc.services.auth import audit as audit_service
from dfc.services.node import credentials as credential_service
from dfc.services.node import install_policy
from dfc.services.node import offline as offline_service

log = logging.getLogger(__name__)

#: 采样新鲜度阈值（秒）：只用于把过期监控值投影成 null（契约 :1157「超过180秒为 unknown」）
SAMPLE_TTL_SECONDS = 180

#: 节点平台口径（与迁移 0015_node_platform.sql 的 ck_node_os / ck_node_arch 一致）：
#: NATS 按 Windows / Linux / ARM 分平台部署，注册时按节点平台选对应 broker。
OS_VALUES = ("windows", "linux")
ARCH_VALUES = ("amd64", "arm64")
OS_MESSAGE = "只能是 windows 或 linux"
ARCH_MESSAGE = "只能是 amd64 或 arm64"

#: 仍在节点上占用的 step 状态
BUSY_STEP_STATUSES = ("leased", "running")
#: 未结束的维护操作要挡住下线（契约 :1196「未结束维护阻止删除」）。三类 OS 动作由
#: 契约 §9.13.1 固定（`install / stop / uninstall`）；`upgrade` 已随 0054 迁移退出闭集，
#: `deploy` 早已被 `install` 取代（架构 :1460），所以这里都不再含它们。
#: 与 `dfc/services/node/operations.py` 的 `OS_KINDS` 是同一口径——本模块不能反向导入
#: 那个模块（它导入本模块），故就地定义一份。
OS_OPERATION_KINDS = ("install", "stop", "uninstall")
#: 操作「未结束」的三个状态（`unknown` 也算未结束：副作用不明，不能当没有）。
UNFINISHED_OPERATION_STATES = ("awaiting_report", "running", "unknown")

#: 可信 CPU 逻辑核心数未知时的可设置上限（设计 :1339、:1495、:1503）
UNKNOWN_CPU_CAP = 8

#: 配额来源口径（附录 A.1.6 ck_node_quota_source）
QUOTA_SOURCE_DEFAULT = "cpu_default"
QUOTA_SOURCE_MANUAL = "manual"

#: 节点远程维护（SSH / WinRM）的登记口径：端口省略为 22（契约 §9.6 :1215-1216、
#: 《部署与运维》:55-63），迁移 0056 的 ck_node_ssh_port 与之同口径。
DEFAULT_SSH_PORT = 22
MIN_SSH_PORT = 1
MAX_SSH_PORT = 65535

QUOTA_RANGE_MESSAGE = "配额必须是 1 与当前可设置上限之间的整数"
#: 客户文案里说「版本号」，不出现 `expected_revision` / `quota_revision` 这类字段名
#: （`docs/impl/handler-conventions.md` §5）。
QUOTA_REVISION_MESSAGE = "版本号必须是当前配额版本的非负整数"

#: 节点状态闭集（迁移 0002_node.sql:9 的 ck_node_status_closed，0028 起含 draining）。
#: 列表的 `status` 过滤只认这四个值（契约 :1278）。
NODE_STATUSES = ("pending", "online", "lost", "draining")

#: 冻结页固定存活时间（秒，契约 :1279「固定 60 秒到期、不滑动」）。
SNAPSHOT_TTL_SECONDS = 60
#: 每个会话主体最多同时保留两页，再建第 3 页时淘汰最早的那页（契约 :1279）。
SNAPSHOT_MAX_PER_SUBJECT = 2

#: 进程内冻结页表：`snapshot_id` -> 记录。只放**授权后的非敏感 DTO**（契约 :1279
#: 「只存授权非敏感 DTO」），不落库、无过期任务。契约 :1279 的冻结对象是**一页**
#: （绑定 page/size 与规范化过滤），不是一个可翻页的集合：同一 ID 只回建立时那一页，
#: 「不承诺跨页一致遍历」。进程重启即失效，客户端按 §7.6 重新取。
_SNAPSHOTS: dict[str, dict[str, Any]] = {}


# ---- 取值清洗 --------------------------------------------------------------


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _opt_text(value: Any) -> str | None:
    return None if value in (None, "") else str(value)


def _int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _opt_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def platform_value(
    value: Any, allowed: Sequence[str], name: str, message: str
) -> str | None:
    """把 `os` / `arch` 归一化成库内口径。

    `None` / 空串（含纯空白）视为「未提供」→ `None`（存量与旧客户端都是未知，不猜默认值）；
    其它非字符串或不在口径内的值一律 400 `common.bad_param`（错误码已在 ERR_SPEC 登记）。
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise bad_param(name, message)
    clean = value.strip().lower()
    if not clean:
        return None
    if clean not in allowed:
        raise bad_param(name, message)
    return clean


def _actor_ref(actor: Any) -> str | None:
    """当前账号的落库标识（`deleted_by`）：账号对象取 `id`，字符串原样使用。"""
    if actor is None:
        return None
    if isinstance(actor, str):
        return _opt_text(actor)
    for attr in ("id", "user_id", "username", "name"):
        value = getattr(actor, attr, None)
        if value not in (None, ""):
            return str(value)
    return None


def _as_aware(value: Any) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _is_fresh(value: Any, now: datetime | None = None) -> bool:
    sampled = _as_aware(value)
    if sampled is None:
        return False
    reference = _as_aware(now) or datetime.now(timezone.utc)
    return (reference - sampled).total_seconds() <= SAMPLE_TTL_SECONDS


def _time_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


# ---- 配额与观测投影 --------------------------------------------------------


def logical_cores_of(row: dict[str, Any]) -> int | None:
    """可信主机逻辑核心数（落库机器事实）：未知为 null，绝不拿 0 冒充。

    设计 :1339-1341 与 :1350-1351：接口返回「可信主机逻辑核心数」；它是机器事实，
    不是人工配额，也不随采样过期被清除（契约 :1153、:1157）。
    """
    cores = _opt_int(row.get("cpu_logical_cores"))
    return cores if cores is not None and cores > 0 else None


def quota_cap_of(row: dict[str, Any]) -> int:
    """当前可设置上限：CPU 已知=逻辑核心数，未知=8（设计 :1339、:1495、:1503）。"""
    cores = logical_cores_of(row)
    return cores if cores is not None else UNKNOWN_CPU_CAP


def capacity_of(row: dict[str, Any], *, now: datetime | None = None) -> dict[str, Any]:
    """兼容投影：配额上限 + 监控值（过期一律 null）。

    `capacity_status` 恒为 None —— 设计 :1350-1351 要求「不引入容量评估状态或评估结论」，
    此字段仅为既有调用方（`dfc/services/exec/execution.py` 的执行布局）保留中性占位。
    """
    fresh = _is_fresh(row.get("sampled_at"), now)
    cores = logical_cores_of(row)
    return {
        "capacity_status": None,
        "quota_cap": cores if cores is not None else UNKNOWN_CPU_CAP,
        "fresh": fresh,
        "cpu_pct": _opt_int(row.get("cpu_pct")) if fresh else None,
        "mem_used_mb": _opt_int(row.get("mem_mb")) if fresh else None,
        "mem_total_mb": _opt_int(row.get("mem_total_mb")) if fresh else None,
        "cpu_cores": cores,
    }


def node_item(
    row: dict[str, Any],
    *,
    steps: Sequence[str] = (),
    now: datetime | None = None,
    active_reserved_slots: int = 0,
    include_tombstones: bool = False,
    include_ownership: bool = False,
) -> dict[str, Any]:
    """节点 DTO（契约 §9.6 :1204）：配额字段 + 监控字段（+ 详情墓碑三键）。

    `quota` / `quota_source` / `quota_revision` 是持久值；`effective_quota` 恒等于 `quota`；
    `active_reserved_slots` 是未释放预留槽位；`available_slots` 为可新增槽位（负数按 0）。
    `cpu_cores` 是 `cpu_logical_cores` 的兼容别名。

    字段集合与契约 §9.6 :1204 逐项一致：没有 `quota_cap`（可设置上限只在配额错误的
    文案里出现），也没有任何 OS 账号/口令事实（架构 §9.5.7 明确这些密文不出任何 API）。
    列表 DTO（契约 :1204）不含墓碑三键，只有详情（契约 :1230）追加
    `deleted_at` / `deleted_by` / `delete_operation_id`（活动节点三者为 null）；
    因此这三键由 `include_tombstones=True` 控制，`get_node` 传 True、`list_nodes` 不传。

    另外详情还要带四项**非秘密**的登记/凭据事实（D-175 定稿结论：http 契约 §9.6 :1230
    的详情扩展、`docs/impl/文档与实现差异.md` D-175）：
    `install_dir`（安装目录，存量行可能为 null）、`ssh_port`（1..65535，登记省略时为 22）、
    `credentials_revision`（凭据修订号）、`credentials_updated_at`（凭据更新时间）。
    这四项由**独立的** `include_ownership=True` 控制而不是复用 `include_tombstones`：
    列表（契约 :1204）一个字都不许变，历史墓碑详情与 `node_item` 的其它调用方
    （如 `dfc/services/realtime/watcher.py` 的推送、单测直接构造行）也不该被动多出四键。
    注意这里只投影「路径 / 端口 / 修订号 / 时间」四类非秘密事实——**绝不**投影
    `os_username_cipher` / `os_password_cipher` 或任何用户名、口令、密文、key_id、nonce
    （架构 §9.5.7 与 D-175 的死线：这些密文不出任何 API，只在执行器内存里解开）。
    """
    capacity = capacity_of(row, now=now)
    quota = _int(row.get("quota"), 1)
    reserved = max(0, _int(active_reserved_slots))
    item = {
        "id": _text(row.get("id")),
        "name": _text(row.get("name")),
        "ip": _text(row.get("ip")),
        # 平台口径：存量节点为 NULL（未知），绝不编造默认值
        "os": _opt_text(row.get("os")),
        "arch": _opt_text(row.get("arch")),
        "status": _text(row.get("status")),
        # 可信主机逻辑核心数（机器事实）与兼容别名，未知均为 null
        "cpu_logical_cores": capacity["cpu_cores"],
        "cpu_cores": capacity["cpu_cores"],
        "mem_total_mb": capacity["mem_total_mb"],
        "cpu": capacity["cpu_pct"],
        "mem": capacity["mem_used_mb"],
        "quota": quota,
        "quota_source": _opt_text(row.get("quota_source")) or QUOTA_SOURCE_DEFAULT,
        "quota_revision": _int(row.get("quota_revision")),
        # 控制面三键（0028 落列；契约 §9.6 :1174 的顺序就在配额之后）。
        # 全部取持久列真实值：`control_revision` 是独立单调 CAS（初值 1），
        # `scheduling_disabled` 是本机维护门禁，`active_drain_operation_id` 是当前排空操作。
        # 注册 / 报告 / 配额写入都不得清除它们，所以这里只读不派生。
        "control_revision": _int(row.get("control_revision"), 1),
        "scheduling_disabled": bool(row.get("scheduling_disabled")),
        "active_drain_operation_id": _opt_text(row.get("active_drain_operation_id")),
        "effective_quota": quota,
        "active_reserved_slots": reserved,
        "available_slots": max(0, quota - reserved),
        "running": _int(row.get("running")),
        "steps": list(steps),
        "heartbeat_at": _time_text(row.get("heartbeat_at")),
        "sampled_at": _time_text(row.get("sampled_at")),
        "sample_attempt_at": _time_text(row.get("sample_attempt_at")),
        "version": _opt_text(row.get("version")),
        "last_error": _opt_text(row.get("last_error")),
    }
    if include_tombstones:
        # 墓碑三键（契约 :1230）：只有已删除的历史节点非 null，活动节点为 null
        item["deleted_at"] = _time_text(row.get("deleted_at"))
        item["deleted_by"] = _opt_text(row.get("deleted_by"))
        item["delete_operation_id"] = _opt_text(row.get("delete_operation_id"))
    if include_ownership:
        # 归属与凭据的四项非秘密事实（D-175；列由迁移 0056 落库）。
        # `install_dir` 对 0060 之前登记的存量行为 NULL，如实返回 null，不编造默认路径；
        # `ssh_port` 是 NOT NULL DEFAULT 22，缺列按 22 兜底与登记语义一致；
        # 修订号与更新时间只描述「哪一版凭据、什么时候换的」，本身不含任何秘密。
        item["install_dir"] = _opt_text(row.get("install_dir"))
        item["ssh_port"] = _int(row.get("ssh_port"), 22)
        item["credentials_revision"] = _int(row.get("credentials_revision"))
        item["credentials_updated_at"] = _time_text(row.get("credentials_updated_at"))
    return item


# ---- 查询 ------------------------------------------------------------------


async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return await handle.fetch_all(sql, params)
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


def _unwrap_handle(handle: Any) -> Any:
    """取到能真正执行 SQL 的句柄。

    psycopg 的事务对象（`AsyncTransaction`）只有 `.connection`，没有 `execute/fetch_one`；
    服务层既可能收到 `Database`、连接，也可能收到已经开着事务的句柄（幂等回调就是这种），
    统一在这里解包（与 `dfc/services/exec/resource_update.py:912` 同一写法）。
    """
    target = handle
    for _ in range(4):
        if hasattr(target, "execute") or hasattr(target, "fetch_one") or hasattr(
            target, "fetch_all"
        ):
            return target
        inner = getattr(target, "connection", None)
        if inner is None:
            return target
        target = inner
    return target


@contextlib.asynccontextmanager
async def _transaction(handle: Any) -> Any:
    """已有可用连接就直接用，独立句柄（`Database`）就自己开一个事务。"""
    target = _unwrap_handle(handle)
    if hasattr(target, "transaction"):
        async with target.transaction() as conn:
            yield _unwrap_handle(conn)
    else:
        yield target


_RUNNING_STEPS_SQL = (
    "SELECT r.node_id AS node_id, s.step_id AS step_id, s.status AS status"
    " FROM dfc_stage_node_reservation r"
    " JOIN dfc_exec_step s ON s.execution_id = r.execution_id AND s.reservation_id = r.id"
    " WHERE r.state = 'active' AND s.status = ANY(%s)"
)

RUNTIME_BUSY_SQL = (
    "SELECT count(*) AS n FROM dfc_stage_node_reservation r"
    " JOIN dfc_exec_step s ON s.execution_id = r.execution_id AND s.reservation_id = r.id"
    " WHERE r.state = 'active' AND r.node_id = %s AND s.status = ANY(%s)"
)

#: 未释放预留槽位账（契约 :1157）：state 只有 active/released 两态，未置 released 即未释放
_ACTIVE_SLOTS_SQL = (
    "SELECT node_id AS node_id, COALESCE(sum(slots), 0) AS slots"
    " FROM dfc_stage_node_reservation WHERE state = 'active'"
)


async def _running_steps_by_node(handle: Any, node_id: str | None = None) -> dict[str, list[str]]:
    params: list[Any] = [list(BUSY_STEP_STATUSES)]
    sql = _RUNNING_STEPS_SQL
    if node_id is not None:
        sql += " AND r.node_id = %s"
        params.append(node_id)
    rows = await _fetch_all(handle, sql + " ORDER BY r.node_id, s.step_id", params)
    grouped: dict[str, list[str]] = {}
    for row in rows:
        grouped.setdefault(_text(row.get("node_id")), []).append(_text(row.get("step_id")))
    return grouped


async def _active_slots_by_node(handle: Any, node_id: str | None = None) -> dict[str, int]:
    params: list[Any] = []
    sql = _ACTIVE_SLOTS_SQL
    if node_id is not None:
        sql += " AND node_id = %s"
        params.append(node_id)
    rows = await _fetch_all(handle, sql + " GROUP BY node_id", params)
    return {_text(row.get("node_id")): _int(row.get("slots")) for row in rows}


async def load_node(handle: Any, node_id: str, *, for_update: bool = False) -> dict[str, Any]:
    """取节点行（**含已逻辑删除的墓碑行**）。

    保留这个入口给历史读取方（操作/身份/预留等按原权限可读，见未决项 D-15）；
    任何「把节点当成还活着」的路径都必须用 `load_alive_node`。
    """
    sql = "SELECT * FROM dfc_node WHERE id = %s"
    if for_update:
        sql += " FOR UPDATE"
    row = await _fetch_one(handle, sql, (node_id,))
    if row is None:
        raise ApiError("node.not_found", f"节点 {node_id} 不存在")
    return row


async def load_alive_node(
    handle: Any, node_id: str, *, for_update: bool = False
) -> dict[str, Any]:
    """取存活节点（`deleted_at IS NULL` 且未逻辑退役）；删除/退役与不存在同样按 404 处理。

    未决项 D-15：删除只移除注册信息、保留历史，所以已删节点的历史行仍可查，
    但节点本身不再出现在详情/清单/配额/进程等「活节点」入口。

    D-165 遗留节点逻辑退役（架构 :2554）：缺安装目录/凭据的存量节点用独立
    `legacy_retired_at` 标记退役，保留节点标识、操作、身份与审计历史，不物理删除。
    退役行同样不得被当成「还活着」——调度、远程维护、上报入口都走本函数，
    因此在这里统一排除，而不是逐个消费者改。
    """
    sql = (
        "SELECT * FROM dfc_node WHERE id = %s"
        " AND deleted_at IS NULL AND legacy_retired_at IS NULL"
    )
    if for_update:
        sql += " FOR UPDATE"
    row = await _fetch_one(handle, sql, (node_id,))
    if row is None:
        raise ApiError("node.not_found", f"节点 {node_id} 不存在")
    return row


async def node_alive(handle: Any, node_id: str) -> bool:
    """节点是否仍存活（未逻辑删除且未逻辑退役）。

    **待接线点**：上报/心跳入口（`dfc/services/bus/*`、`dfc/services/node/identity.py`
    的上报解析）目前尚未调用本函数——本任务的写域只有 `dfc/services/node/node.py`，
    接线由后续任务在那些文件里完成；在接线前，已删节点的旧上报不会经由本模块复活
    （本模块所有活节点查询都已排除 `deleted_at`），但上报是否被拒要等接线后才成立。
    """
    row = await _fetch_one(
        handle,
        "SELECT 1 AS alive FROM dfc_node"
        " WHERE id = %s AND deleted_at IS NULL AND legacy_retired_at IS NULL",
        (node_id,),
    )
    return row is not None


async def list_nodes(db: Any, *, include_deleted: bool = False) -> list[dict[str, Any]]:
    """节点清单：共享资源，全量可见，返回数组（不套分页）。

    默认不含已逻辑删除的节点；`include_deleted=True` 时把墓碑行一并返回
    （契约 :1230：历史节点可查，详情带墓碑三键）。

    逻辑退役（D-165）的历史行**任何情况下都不进清单**：它们只保留历史可查性，
    通过详情 `get_node(..., include_deleted=True)` 读取，不参与任何运营视图。
    """
    where = " WHERE legacy_retired_at IS NULL"
    if not include_deleted:
        where += " AND deleted_at IS NULL"
    rows = await db.fetch_all(f"SELECT * FROM dfc_node{where} ORDER BY name, id")
    running = await _running_steps_by_node(db)
    reserved = await _active_slots_by_node(db)
    now = datetime.now(timezone.utc)
    return [
        node_item(
            row,
            steps=running.get(_text(row.get("id")), ()),
            now=now,
            active_reserved_slots=reserved.get(_text(row.get("id")), 0),
        )
        for row in rows
    ]


def normalize_node_status(status: Any) -> str | None:
    """把 `status` 查询参数收敛到闭集（契约 :1278 只四值）。

    空白视为「不过滤」；其余不在闭集里的值一律 400 `common.bad_param`，
    与 `dfc/services/exec/execution.py:380` 的既有写法一致。
    """
    text = _text(status).strip()
    if not text:
        return None
    if text not in NODE_STATUSES:
        raise bad_param("status", f"必须是 {'/'.join(NODE_STATUSES)} 之一")
    return text


def _list_nodes_rows_sql(*, status: str | None, include_deleted: bool) -> tuple[str, list[Any]]:
    """列表/计数共用的那条读：过滤条件拼装 + 稳定排序 `id ASC`。

    排序按契约 :1278「稳定按 id ASC」——`id` 是主键、天然唯一，所以它本身就是确定性
    tiebreaker（不需要再叠 `name`）；`ORDER BY id` 还能吃到主键索引。
    """
    where = " WHERE legacy_retired_at IS NULL"
    params: list[Any] = []
    if not include_deleted:
        where += " AND deleted_at IS NULL"
    if status is not None:
        where += " AND status = %s"
        params.append(status)
    return f"SELECT * FROM dfc_node{where} ORDER BY id ASC", params


def _snapshot_prune(now: float) -> None:
    """清掉已过期的冻结页（固定到期，不因访问而续命）。"""
    for key in [key for key, record in _SNAPSHOTS.items() if record["expires_at"] <= now]:
        _SNAPSHOTS.pop(key, None)


def _snapshot_put(
    *,
    subject: str | None,
    revision: int,
    status: str | None,
    include_deleted: bool,
    page: int,
    size: int,
    items: list[dict[str, Any]],
    total: int,
    online_count: int,
) -> dict[str, Any]:
    """登记一页冻结快照，并按「每主体最多两页」淘汰最早的那页。

    `page` 与 `size` 一起成为这一页的身份（契约 :1279）：同一 `snapshot_id` 只认
    建立时的那一页，换 page 或换 size 都是「参数不符」。
    """
    now = time.monotonic()
    _snapshot_prune(now)
    snapshot_id = ids.new_id("snp_")
    record = {
        "id": snapshot_id,
        "subject": subject,
        "revision": revision,
        "status": status,
        "include_deleted": include_deleted,
        "page": page,
        "size": size,
        "created_at": now,
        "expires_at": now + SNAPSHOT_TTL_SECONDS,
        "items": items,
        "total": total,
        "online_count": online_count,
    }
    _SNAPSHOTS[snapshot_id] = record
    mine = [key for key, other in _SNAPSHOTS.items() if other["subject"] == subject]
    if len(mine) > SNAPSHOT_MAX_PER_SUBJECT:
        mine.sort(key=lambda key: _SNAPSHOTS[key]["created_at"])
        for stale in mine[: len(mine) - SNAPSHOT_MAX_PER_SUBJECT]:
            _SNAPSHOTS.pop(stale, None)
    return record


def _snapshot_get(snapshot_id: str, *, subject: str | None, revision: int) -> dict[str, Any]:
    """取回冻结页；不存在 / 过期 / 不是本主体 / 权限版本已变 → 统一 404。

    契约 :1279：不存在、过期、其他会话的 ID「统一 404 `node.snapshot_not_found`」；
    「撤权不返回缓存」落在这里——权限版本一变，旧快照立即视为失效，让客户端按
    当前权限重新取第一页，而不是继续读到按旧权限冻结的成员。
    """
    now = time.monotonic()
    _snapshot_prune(now)
    record = _SNAPSHOTS.get(snapshot_id or "")
    if record is None or record["expires_at"] <= now:
        raise ApiError("node.snapshot_not_found")
    if record["subject"] != subject or record["revision"] != revision:
        raise ApiError("node.snapshot_not_found")
    return record


def _page_window(items: list[dict[str, Any]], page: int, size: int) -> list[dict[str, Any]]:
    """从（冻结的）有序清单里取一页；越界返回空 `items`（`dfc/common/paging.py` 的口径）。"""
    start = (page - 1) * size
    if start >= len(items):
        return []
    return items[start : start + size]


async def list_nodes_page(
    db: Any,
    *,
    page: int,
    size: int,
    status: Any = None,
    include_deleted: bool = False,
    subject: str | None = None,
    revision: int = 0,
    snapshot_id: Any = None,
) -> dict[str, Any]:
    """节点列表的一页（契约 :1278 / :1279）：返回 7 键 envelope。

    `total` / `online_count` / `items` 都出自**同一次读**：先把过滤后的行一次取回，
    计数直接在这批行上算（在线数=未删除且 `status='online'`，draining 不计）。这比
    「先 count 再分页」少一条查询，也不会出现两条语句跨一致性问题——而且冻结页本来
    就需要整份有序清单，顺手得到计数是零成本的。

    `snapshot_id` 语义（契约 :1279）：冻结的对象是**一页**。不带 ID 请求创建快照并
    把 ID 回给客户端；带 ID 时校验主体、权限版本、规范化过滤、page 与 size，全部相符
    才「仅返回原冻结页」，任一不符 400 `common.bad_param`。契约同时写明「不承诺跨页
    一致遍历」——换页必须去掉 snapshot_id 重新取，新的一页就是一份新快照。
    """
    wanted = normalize_node_status(status)
    if snapshot_id:
        record = _snapshot_get(_text(snapshot_id), subject=subject, revision=revision)
        if record["status"] != wanted or record["include_deleted"] != include_deleted:
            raise bad_param(
                "snapshot_id",
                "这个快照是用另一组过滤条件建立的；请去掉 snapshot_id 重新取第一页",
            )
        if record["size"] != size:
            raise bad_param("size", "同一轮翻页必须沿用同一个 size；请去掉 snapshot_id 重新取第一页")
        if record["page"] != page:
            raise bad_param(
                "page", "同一快照只返回建立时的那一页；换页请去掉 snapshot_id 重新取"
            )
        return paged(
            _page_window(record["items"], record["page"], record["size"]),
            record["total"],
            page,
            size,
            online_count=record["online_count"],
            snapshot_id=record["id"],
            revision=record["revision"],
        )

    sql, params = _list_nodes_rows_sql(status=wanted, include_deleted=include_deleted)
    rows = await _fetch_all(db, sql, params)
    running = await _running_steps_by_node(db)
    reserved = await _active_slots_by_node(db)
    now = datetime.now(timezone.utc)
    items = [
        node_item(
            row,
            steps=running.get(_text(row.get("id")), ()),
            now=now,
            active_reserved_slots=reserved.get(_text(row.get("id")), 0),
        )
        for row in rows
    ]
    total = len(items)
    online_count = sum(
        1
        for row in rows
        if row.get("deleted_at") is None and _text(row.get("status")) == "online"
    )
    record = _snapshot_put(
        subject=subject,
        revision=revision,
        status=wanted,
        include_deleted=include_deleted,
        page=page,
        size=size,
        items=items,
        total=total,
        online_count=online_count,
    )
    return paged(
        _page_window(items, page, size),
        total,
        page,
        size,
        online_count=online_count,
        snapshot_id=record["id"],
        revision=revision,
    )


async def get_node(db: Any, node_id: str, *, include_deleted: bool = False) -> dict[str, Any]:
    """节点详情。默认只取活节点；`include_deleted=True` 时可直读墓碑详情（契约 :1230）。

    详情在列表字段之外追加墓碑三键与四项归属/凭据非秘密事实（D-175：
    `install_dir` / `ssh_port` / `credentials_revision` / `credentials_updated_at`），
    列表仍然只有 27 键 —— 两处不要合并成同一个投影开关。
    """
    row = await (load_node if include_deleted else load_alive_node)(db, node_id)
    running = await _running_steps_by_node(db, node_id)
    reserved = await _active_slots_by_node(db, node_id)
    return node_item(
        row,
        steps=running.get(node_id, ()),
        now=datetime.now(timezone.utc),
        active_reserved_slots=reserved.get(node_id, 0),
        include_tombstones=True,
        include_ownership=True,
    )


# ---- 注册 / 删除 / 配额 ----------------------------------------------------


def _path_parts(path: str, *, windows: bool) -> tuple[str, ...]:
    """把已规范化的路径切成比较用的段（Windows 盘符/大小写不敏感）。"""
    unified = str(path).replace("\\", "/").strip()
    if windows:
        unified = unified.lower()
    return tuple(part for part in unified.split("/") if part)


def _path_is_ancestor_or_same(outer: Sequence[str], inner: Sequence[str]) -> bool:
    """`outer` 是 `inner` 的同一目录或祖先目录（按段比较，避免 `/opt/dfc` 命中 `/opt/dfcx`）。"""
    return len(outer) <= len(inner) and tuple(inner[: len(outer)]) == tuple(outer)


def _install_dir_value(value: Any, *, os_value: str | None) -> str:
    """安装目录登记值：**必填**，登记期完成静态校验（契约 §9.6 :1215-1217）。

    校验顺序（《部署与运维》:55-63、架构 §9.5.7 :2551-2552）：

    1. 缺失 / 空白 / 非文本 → 400 `node.install_dir_required`；
    2. 纯语法：相对路径、穿越（`..`、`.`）、根目录、UNC/设备命名空间、控制字符、
       目标 OS 非法字符 → 400 `node.install_dir_invalid`（`normalize_install_dir`）；
    3. 安装位置由用户自选（契约 :1331/:1336「不限定…安装根白名单」「不以未列入安装
       根白名单为由拒绝」）：控制面已按契约 :1336 移除安装允许根部署键（`DFC_NODE_INSTALL_ROOTS_*`
       不再读取），登记期只查
       部署清单里**已登记**的保护目录是否与它相同或互为祖先
       （`_known_protected_entries`）；该节点专属清单、远端路径真实性与链接逃逸留在
       install 受理/执行前由 `install_policy.check_install_dir()` 复核（fail closed）。

    登记期**不调用** `install_policy.check_install_dir()`：它第一步就取该 `node_id`
    的受保护目录清单，而清单按节点在执行期配置，刚生成的节点不可能命中，会把所有
    登记误判为失败。受保护目录冲突与远端真实路径复核留在 install 受理/执行期
    （`operations.py` 已调 `check_install_dir`）。本函数**不连接目标机**、不宣称
    远端路径存在。
    """
    if not isinstance(value, str):
        raise ApiError("node.install_dir_required", "登记节点必须给出安装目录")
    if not value.strip():
        raise ApiError("node.install_dir_required", "登记节点必须给出安装目录")
    # 语法口径（契约 :1216-1217「安装地址登记时按目标 OS 校验语法」）：
    # - `os` 未知：按 POSIX 先做静态校验，其余复核延迟到安装受理/执行前（契约 :1216）；
    # - `os` 已知：按**路径风格**选语法（`C:\DFC\nats` → Windows、`/opt/dfc/nats` → POSIX），
    #   这样 `os` 与路径风格不一致的登记值仍按其真实写法规整、并按**同一风格**复核，
    #   不会把 POSIX 路径套上 Windows 语法判死（等价 `install_policy._path_entries` 的混写口径）。
    if os_value is None:
        windows = False
    else:
        windows = install_policy._looks_windows(value)
    try:
        normalized = install_policy.normalize_install_dir(
            value,
            windows=windows,
            source="安装目录",
        )
    except install_policy.InstallPolicyError as exc:
        raise ApiError("node.install_dir_invalid", str(exc)) from exc
    if os_value is None:  # os 未知：延迟校验（契约 :1216）
        return normalized
    # 契约 :1331/:1336：安装位置由用户自选，「不以未列入安装根白名单为由拒绝」。
    # 允许根因此不再参与登记准入；登记期只查**部署清单里已登记**的保护目录，
    # 该节点专属清单与远端路径真实性留在 install 受理/执行前 fail closed 复核。
    target = _path_parts(normalized, windows=windows)
    for blocked in _known_protected_entries():
        blocked_parts = _path_parts(blocked, windows=windows)
        if _path_is_ancestor_or_same(
            blocked_parts, target
        ) or _path_is_ancestor_or_same(target, blocked_parts):
            raise ApiError(
                "node.install_dir_invalid",
                f"安装目录 {normalized} 与部署清单里已登记的保护目录 {blocked} "
                "相同或互为上级/下级（那些位置要保留数据、恢复与配置），"
                "请换一个只放程序的目录",
            )
    return normalized


def _known_protected_entries() -> tuple[str, ...]:
    """部署清单里已登记的受保护目录并集；表缺省/不可解析时返回空。

    登记期只拿得到「已经写在 `DFC_NODE_PROTECTED_PATHS` 里的位置」：新节点此刻还没有
    自己的清单（`install_policy._declared_protected(node_id)` 必然抛「还没登记」），所以
    这里用跨节点并集做**已知**保护目录冲突判定（契约 :1336）。清单缺失本身不构成登记
    拒绝理由——install 受理与执行前会按该节点完整清单 fail closed 复核。
    """
    data = install_policy._load_json_env(
        install_policy.PROTECTED_PATHS_ENV, config.node_protected_paths()
    )
    if not isinstance(data, dict):
        return ()
    entries: list[str] = []
    for raw in data.values():
        if not isinstance(raw, list):
            continue
        for item in raw:
            if not isinstance(item, str) or not item.strip():
                continue
            try:
                entries.append(
                    install_policy.normalize_install_dir(
                        item,
                        windows=install_policy._looks_windows(item),
                        source=install_policy.PROTECTED_PATHS_ENV,
                    )
                )
            except install_policy.InstallPolicyError:
                continue  # 清单里写坏的项由 install 期报错，不影响登记准入
    return tuple(entries)


def _port_value(value: Any) -> int:
    """SSH 端口：省略按 22（契约 :1215-1216），必须是 1..65535 的整数。"""
    if value is None or (isinstance(value, str) and not value.strip()):
        return DEFAULT_SSH_PORT
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApiError("node.ssh_port_invalid")
    if not MIN_SSH_PORT <= value <= MAX_SSH_PORT:
        raise ApiError("node.ssh_port_invalid")
    return value


def _require_credentials(username: Any, password: Any) -> None:
    """OS 传输凭据成对必填（契约 §9.6 :1216：只有成对写入，没有部分更新/清空）。"""
    if not isinstance(username, str) or not username.strip():
        raise ApiError("node.username_required")
    if not isinstance(password, str) or not password.strip():
        raise ApiError("node.password_required")


async def create_node(
    db: Any,
    *,
    name: Any,
    ip: Any = None,
    os: Any = None,
    arch: Any = None,
    install_dir: Any = None,
    ssh_port: Any = None,
    username: Any = None,
    password: Any = None,
    keyring: Any = None,
) -> dict[str, Any]:
    """注册节点：保存默认配额 1、默认来源 `cpu_default`、初始修订 0（设计 :1340-1342）。

    `os` / `arch` 是可选平台口径（按平台选源包时据此判断）：
    不传、空串或纯空白都按「未提供」落 NULL；`Windows` / `ARM64` 之类大小写与空白
    变体归一化后落库；非法值 400 `common.bad_param`。

    `install_dir` / `ssh_port` / `username` / `password` 是节点远程维护的**登记必填事实**
    （架构 §9.5.7 :2551-2552、契约 §9.6 :1215-1216、《部署与运维》:55-63）；
    服务层无条件校验，缺失/非法直接 400（不因调用方省略而降级为「历史兼容」）：

    - `ip` 必填（400 `node.ip_required`），不再用节点名兜底当地址；
    - `install_dir` 必填（400 `node.install_dir_required`）；相对路径、穿越、根目录、
      UNC/设备命名空间、控制字符、目标 OS 非法字符、以及与部署清单里已登记的保护目录
      相同或互为上级/下级 → 400 `node.install_dir_invalid`。只登记归属、**不连接目标机**、不宣称
      远端已存在；执行前另行复核真实路径与保护目录。同时写 `dfc_node.install_dir` 与
      `dfc_node_installation` 首行（唯一归属语义，已存在归属时不覆盖）。
    - `ssh_port` 省略为 22，必须是 1..65535 的整数（400 `node.ssh_port_invalid`）。
    - `username` / `password` **成对必填**（400 `node.username_required` /
      `node.password_required`）；两列各自用 `credentials.encrypt_pair` 加密
      （AES-256-GCM，AAD 绑定节点 id + 字段用途 + 格式版本），落
      `os_username_cipher` / `os_password_cipher`；明文只在内存，不写日志/审计/回执。

    请求不接受 quota（契约 :1215：初始 `quota=1, quota_source='cpu_default',
    quota_revision=0`）；首次合法可信报告在同节点行事务内按同一初始修订 CAS 初始化。
    """
    clean_name = name.strip() if isinstance(name, str) else ""
    if not clean_name:
        raise ApiError("node.name_required", "节点名称必填")
    clean_ip = ip.strip() if isinstance(ip, str) else ""
    if not clean_ip:  # 契约 §9.6 :1215：ip 必填（不再用节点名兜底）
        raise ApiError("node.ip_required")
    address = clean_ip
    clean_os = platform_value(os, OS_VALUES, "os", OS_MESSAGE)
    clean_arch = platform_value(arch, ARCH_VALUES, "arch", ARCH_MESSAGE)
    clean_install_dir = _install_dir_value(install_dir, os_value=clean_os)
    port = _port_value(ssh_port)
    _require_credentials(username, password)
    node_id = ids.new_id("node_")
    username_cipher, password_cipher = credential_service.encrypt_pair(
        node_id=node_id,
        username=username if isinstance(username, str) else "",
        password=password if isinstance(password, str) else "",
        keyring=keyring,
    )
    registered_at = datetime.now(timezone.utc)
    credentials_updated_at = registered_at
    credentials_revision = 1

    async with _transaction(db) as conn:
        duplicated = await _fetch_one(
            conn,
            "SELECT id, name, ip FROM dfc_node"
            " WHERE (name = %s OR ip = %s) AND deleted_at IS NULL LIMIT 1",
            (clean_name, address),
        )
        if duplicated is not None:
            raise ApiError("node.exists", f"节点 {clean_name} 已存在（同名或同 IP）")
        try:
            cursor = await conn.execute(
                "INSERT INTO dfc_node (id, name, ip, os, arch, install_dir, ssh_port,"
                " os_username_cipher, os_password_cipher, credentials_updated_at,"
                " credentials_revision, status, quota, quota_source, quota_revision,"
                " running, registered_at)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', 1,"
                " 'cpu_default', 0, 0, %s) RETURNING *",
                (
                    node_id,
                    clean_name,
                    address,
                    clean_os,
                    clean_arch,
                    clean_install_dir,
                    port,
                    username_cipher,
                    password_cipher,
                    credentials_updated_at,
                    credentials_revision,
                    registered_at,
                ),
            )
        except pg_errors.UniqueViolation as exc:  # 唯一索引 uq_node_name/uq_node_ip 兜底
            raise ApiError(
                "node.exists", f"节点 {clean_name} 已存在（同名或同 IP）"
            ) from exc
        created = await cursor.fetchone()
        if clean_install_dir:
            # 安装归属唯一：节点新增登记即固定（《部署与运维》:55-63）。
            # `ON CONFLICT DO NOTHING` 保证既有归属不被覆盖（同 operations.record_installation
            # 的语义）。
            await conn.execute(
                "INSERT INTO dfc_node_installation (node_id, install_dir, instance_id,"
                " artifact_version, protected_paths, created_at, updated_at)"
                " VALUES (%s, %s, %s, NULL, %s, %s, %s)"
                " ON CONFLICT (node_id) DO NOTHING",
                (
                    node_id,
                    clean_install_dir,
                    str(uuid.uuid4()),
                    Jsonb([clean_install_dir]),
                    registered_at,
                    registered_at,
                ),
            )
    return node_item(
        created
        or {
            "id": node_id,
            "name": clean_name,
            "ip": address,
            "os": clean_os,
            "arch": clean_arch,
            "status": "pending",
            "quota": 1,
            "quota_source": QUOTA_SOURCE_DEFAULT,
            "quota_revision": 0,
            "running": 0,
            "credentials_revision": credentials_revision,
        }
    )


# ---- 远程维护凭据（架构 §9.5.7）-------------------------------------------


def _actor_fields(actor: Any) -> tuple[str, str, str, str | None]:
    """把当前账号归一成审计要的 (account, name, role, user_id)。

    `actor` 可能是 `dfc_user` 行（dict）、用户对象或纯字符串标识；缺项一律空串，
    审计不因取不到显示名而失败。
    """
    if actor is None:
        return "", "", "", None
    if isinstance(actor, str):
        return actor, actor, "", _opt_text(actor)

    def pick(*keys: str) -> str:
        for key in keys:
            if isinstance(actor, dict):
                value = actor.get(key)
            else:
                value = getattr(actor, key, None)
            if value not in (None, ""):
                return str(value)
        return ""

    account = pick("account", "username", "name")
    name = pick("name", "account", "username")
    role = pick("role", "role_key")
    user_id = pick("id", "user_id") or None
    return account, name, role, user_id


async def replace_credentials(
    db: Any,
    *,
    node_id: str,
    username: Any,
    password: Any,
    actor: Any = None,
    keyring: Any = None,
) -> dict[str, Any]:
    """成对替换节点 OS 传输凭据（契约 §9.6 :1225、架构 §9.5.7 :2551-2552）。

    只有「成对写入」一种语义：不提供读取、部分更新或清空（新设计没有读/清空 API）。
    两列各自 AES-256-GCM 加密（AAD 绑定节点 id + 字段用途 + 格式版本），明文只在内存，
    不进入日志、审计、回执或异常文案；审计只记操作者 / 节点 / 结果 / 密钥版本。

    `credentials_revision` 单调 +1，`credentials_updated_at` 同步刷新；业务变更与审计
    **同一事务**。节点不存在 404 `node.not_found`；已删除（墓碑）节点按不存在拒绝。

    回执固定三键：`{node_id, credentials_updated_at, revision}`（契约 :1225）。
    """
    async with _transaction(db) as conn:
        _require_credentials(username, password)
        row = await load_alive_node(conn, node_id, for_update=True)
        previous_revision = _int(row.get("credentials_revision"))
        username_cipher, password_cipher = credential_service.encrypt_pair(
            node_id=node_id, username=username, password=password, keyring=keyring
        )
        updated_at = datetime.now(timezone.utc)
        cursor = await conn.execute(
            "UPDATE dfc_node SET os_username_cipher = %s, os_password_cipher = %s,"
            " credentials_updated_at = %s, credentials_revision = credentials_revision + 1"
            " WHERE id = %s AND deleted_at IS NULL"
            " RETURNING credentials_updated_at, credentials_revision",
            (username_cipher, password_cipher, updated_at, node_id),
        )
        updated = await cursor.fetchone()
        if updated is None:  # 并发删除：与 load_alive_node 同口径按不存在处理
            raise ApiError("node.not_found", f"节点 {node_id} 不存在")
        revision = _int(updated.get("credentials_revision"), previous_revision + 1)
        account, name, role, user_id = _actor_fields(actor)
        await audit_service.record(
            None,
            conn=conn,
            account=account,
            name=name,
            role=role,
            user_id=user_id,
            action="替换节点远程维护凭据",
            target=_text(row.get("name")) or node_id,
            target_kind="node",
            target_id=node_id,
            before_revision=previous_revision,
            after_revision=revision,
            # D-189（本次唯一改动）：给这条审计补结构化快照。只放「换了哪几类字段」
            # 与版本前后值——账号、口令、密文、nonce、key_id 一律不进审计。
            change_summary={
                "fields": ["账号", "口令"],
                "revision_before": previous_revision,
                "revision_after": revision,
            },
        )
    return {
        "node_id": node_id,
        "credentials_updated_at": _time_text(updated.get("credentials_updated_at")) or "",
        "revision": revision,
    }


async def load_credentials(
    db: Any, node_id: str, *, keyring: Any = None
) -> tuple[str, str]:
    """按节点授权取出 OS 传输凭据并**只在内存**解密（架构 §9.5.7）。

    供执行器在发起 SSH / WinRM 连接前调用；缺失或解不开时 fail closed 抛
    `ApiError`（不降级为匿名/明文回退），异常文案不含任何凭据内容。
    """
    row = await load_node(db, node_id)
    if row.get("legacy_retired_at") is not None:
        # D-165：逻辑退役行即使密文还没清干净也不得解密（不降级、不回退）。
        raise ApiError(
            "setting.config_not_ready",
            f"节点 {node_id} 已逻辑退役，节点维护暂不可用，请联系维护人员",
        )
    username_cipher = _opt_text(row.get("os_username_cipher"))
    password_cipher = _opt_text(row.get("os_password_cipher"))
    if not username_cipher or not password_cipher:
        raise ApiError(
            "setting.config_not_ready",
            f"节点 {node_id} 没有登记远程维护凭据，节点维护暂不可用，请联系维护人员",
        )
    return credential_service.decrypt_pair(
        node_id=node_id,
        username_cipher=username_cipher,
        password_cipher=password_cipher,
        keyring=keyring,
    )


async def _delete_intent_author(conn: Any, actor: Any) -> str:
    """解析删除意图的 `created_by`：`dfc_node_operation.created_by` 是 `dfc_user(id)` 外键。

    当前账号能对上真实用户（id 或账号名）就用它；对不上时按契约 :1206 的「权威审计仍在
    `dfc_audit`」退回最早的 super、再退回最早的用户——墓碑与意图必须留一个可追溯的真实
    账号，拿 `actor` 字符串直填会撞外键。库里一个用户都没有时 409 `node.operation_conflict`：
    先建管理员账号再删除，而不是写一条没有归属的维护操作。
    """
    _, _, _, user_id = _actor_fields(actor)
    candidate = user_id or _actor_ref(actor)
    if candidate:
        hit = await _fetch_one(
            conn,
            "SELECT id FROM dfc_user WHERE id = %s OR account = %s LIMIT 1",
            (candidate, candidate),
        )
        if hit is not None:
            return _text(hit.get("id"))
    for sql in (
        "SELECT id FROM dfc_user WHERE role = 'super' ORDER BY created_at, id LIMIT 1",
        "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1",
    ):
        hit = await _fetch_one(conn, sql)
        if hit is not None:
            return _text(hit.get("id"))
    raise ApiError(
        "node.operation_conflict",
        "删除节点要登记一条下线（uninstall）维护操作，必须记真实操作者账号；"
        "当前系统里还没有任何账号，请先创建管理员账号再删除节点",
    )


async def delete_request_blockers(
    conn: Any, node_row: dict[str, Any], node_id: str
) -> list[dict[str, str]]:
    """删除请求阶段的占用复核（契约 :1291）：有占用就只能 409，不建意图、不改控制状态。

    三项与收尾阶段的前三项同源：在跑 step / 未释放的 stage 占位 / 仍归属本节点的 FILE 物料。
    身份是否 active **不在**这里判：设计要求后台自己撤销身份（设计 :1540）。
    """
    blockers: list[dict[str, str]] = []
    busy = await _fetch_one(conn, RUNTIME_BUSY_SQL, (node_id, list(BUSY_STEP_STATUSES))) or {}
    # `running` 是节点行上的采样计数，与 step 表同源取大值，任一非零都算没排空
    busy_count = max(_int(busy.get("n")), _int(node_row.get("running")))
    if busy_count > 0:
        blockers.append(
            {"code": "unfinished_step", "detail": f"{busy_count} 个 step 仍在跑"}
        )
    placement = await _fetch_one(
        conn,
        "SELECT count(*) AS n FROM dfc_stage_node_reservation"
        " WHERE node_id = %s AND state = 'active'",
        (node_id,),
    ) or {}
    placement_count = _int(placement.get("n"))
    if placement_count > 0:
        blockers.append(
            {"code": "active_reservation", "detail": f"{placement_count} 个执行占位未释放"}
        )
    file_input = await _fetch_one(
        conn,
        "SELECT count(*) AS n FROM dfc_file_input_distribution WHERE node_id = %s",
        (node_id,),
    ) or {}
    file_count = _int(file_input.get("n"))
    if file_count > 0:
        blockers.append(
            {"code": "material_protection", "detail": f"{file_count} 份 FILE 输入物料仍归属本节点"}
        )
    return blockers


async def _delete_blockers(
    conn: Any,
    node_row: dict[str, Any],
    node_id: str,
    *,
    intent_id: str,
) -> list[dict[str, str]]:
    """删除收尾前的同节点锁内安全复核（设计 :1540、契约 :1293）。

    返回脱敏的阻塞项（`code` + 中文 `detail`）；空列表表示可以在同一事务里原子撤销节点
    身份并写删除标记。四项与请求阶段的门禁同源，但**不再把「身份仍是 active」当阻塞**：
    设计要求后台自己「原子撤销节点身份」（设计 :1540），身份是否可撤销由本事务负责。

    这里刻意**不复用** `operations._collect_blocked_reasons`：那个函数的
    `auto_start_not_persisted_disabled` 现在按「最近一次成功的生命周期操作是否留下成功的
    `disable_auto_start` 步骤」判定（`operations._auto_start_disabled`），而本删除意图自己就是
    一条 `awaiting_report` 的 uninstall 操作、尚未成功，节点最近一次成功的操作通常还是 install
    ⇒ 复用会恒阻塞，让任何节点都删不掉。目标机侧的「停用受管自动拉起」由该 uninstall 操作的
    `disable_auto_start` 步骤承担；作为残余风险记在 `.tmp/survey/node_delete_note.md`。
    """
    blockers = await delete_request_blockers(conn, node_row, node_id)
    # 删除意图自己就是一条 `awaiting_report` 的 uninstall 操作，必须排除，否则永远阻塞
    pending_ops = await _fetch_one(
        conn,
        "SELECT count(*) AS n FROM dfc_node_operation"
        " WHERE node_id = %s AND id <> %s AND kind = ANY(%s) AND state = ANY(%s)",
        (
            node_id,
            intent_id,
            list(OS_OPERATION_KINDS),
            list(UNFINISHED_OPERATION_STATES),
        ),
    ) or {}
    pending_count = _int(pending_ops.get("n"))
    if pending_count > 0:
        blockers.append(
            {
                "code": "unfinished_operation",
                "detail": f"{pending_count} 个维护操作未结束",
            }
        )
    # 独立 NATS 授权撤销后的连接隔离：已撤销身份若还有未确认隔离的，不能越过核验删除
    # （契约 :1294「单独 succeeded 进度报告不能越过核验」）。
    from dfc.services.node import identity as identity_service

    isolation = await identity_service.isolation_block_reason(conn, node_id)
    if isolation:
        blockers.append(
            {"code": "isolation_unconfirmed", "detail": "仍有已撤销身份未确认连接隔离"}
        )
    return blockers


#: 意图还停在「等执行器 / 正在跑」的两个状态。
_DELETE_INTENT_PENDING_STATES = ("awaiting_report", "running")


async def _delete_intent_blockers(
    conn: Any, node_id: str, intent_id: str
) -> list[dict[str, str]]:
    """删除收尾的**执行证据闸**：卸载意图必须由固定 OS 执行器跑成功才放行。

    设计 :1540 要求后台「复核全部服务退出……再原子撤销节点身份、写删除标记和成功结果」。
    这里的「成功结果」只能是执行器自己报出来的事实，不能由收尾凭「现在没有占用」代答：
    真机 C1 就是这样丢的 —— DELETE 之后 25 秒，sweep 把意图直接写成 `succeeded`
    （`last_received_at=null`、0 条事件），而目标机 8 个程序全在。

    两类执行痕迹任一存在即视为「执行器真的跑过」：`last_received_at`（执行器上报事件的
    到达时间）、`dfc_node_operation_event` 里的进度事件（`steps[]` 是它的事件投影，
    不是独立列）。
    """
    intent = await _fetch_one(
        conn,
        "SELECT state, last_received_at FROM dfc_node_operation"
        " WHERE node_id = %s AND id = %s FOR UPDATE",
        (node_id, intent_id),
    )
    if intent is None:
        return [{"code": "uninstall_missing", "detail": "墓碑关联的下线操作已不存在"}]
    state = _text(intent.get("state"))
    if state in _DELETE_INTENT_PENDING_STATES:
        return [
            {
                "code": "uninstall_pending",
                "detail": "下线操作还没执行完，等固定执行器跑完再收尾",
            }
        ]
    if state == "failed":
        return [
            {
                "code": "uninstall_failed",
                "detail": "下线操作执行失败，节点未删除；请重新派发下线操作",
            }
        ]
    if state == "unknown":
        return [
            {
                "code": "uninstall_unknown",
                "detail": "下线操作结果未知，节点未删除；请核对目标机后重新派发",
            }
        ]
    if state != "succeeded":
        return [
            {
                "code": "uninstall_pending",
                "detail": f"下线操作停在 {state or '(空)'}，不能据此删除节点",
            }
        ]
    if intent.get("last_received_at") is not None:
        return []
    event = await _fetch_one(
        conn,
        "SELECT 1 AS one FROM dfc_node_operation_event WHERE operation_id = %s LIMIT 1",
        (intent_id,),
    )
    if event is not None:
        return []
    return [
        {
            "code": "uninstall_unverified",
            "detail": "下线操作没有执行器的步骤或事件记录，不能据此删除节点",
        }
    ]


async def delete_node(db: Any, node_id: str, *, actor: Any = None) -> str:
    """删除收尾：同节点锁内复核 → 原子撤销身份 → 写删除标记（设计 :1540、契约 :1293）。

    **请求阶段只登记意图，本函数只做收尾**（契约 :1291-1292）：`DELETE /nodes/{id}` 走
    `operations.create_delete_intent`（无安装事实且无进行中操作时直接清理为墓碑并返回 200，
    否则在同一事务里持久禁用调度、把唯一 `uninstall` 意图挂到 `dfc_node.delete_operation_id`
    并递增 `control_revision`，返回 202 处理中回执）。因此「处理中或仅进度成功都不等于已删除」，
    墓碑只能由这里的后台收尾（或清理路径）写。

    收尾顺序（同一事务、同一节点行锁）：

    1. 先确保删除意图存在（复用行上 `delete_operation_id` → 同节点既有 `uninstall` → 就地
       补登记，`created_by` 落真实账号，见 `_delete_intent_author`）；墓碑的
       `delete_operation_id` 必须指向**同一节点**的操作行（`fk_node_delete_operation`）。
    2. `_delete_blockers` 复核在跑 step / 未释放 stage 占位 / FILE 物料 / 除本意图外未结束
       的维护操作 / 未确认连接隔离；`_delete_intent_blockers` 复核意图本身的执行证据
       （必须 `succeeded` 且执行器留下了步骤或事件）。任一存在则**不写墓碑**，只把阻塞项
       写回意图行的 `blocked_reasons`（`Jsonb(list)`，满足
       `ck_node_operation_blocked_reasons`）。
    3. 通过则原子撤销本节点全部 active 身份（`state='revoked'` 必须同时写 `revoked_at`，
       满足 `ck_node_identity_revoked`）、关闭上报游标、递增 `identity_set_revision`，再写
       `deleted_at`/`deleted_by`/`status='lost'`/`scheduling_disabled=TRUE`（满足
       `ck_node_tombstone_actor` 与 `ck_node_tombstone_not_schedulable`）。意图的终态
       `succeeded` 与 `finished_at` 是**执行器**写的，这里只清空 `blocked_reasons`。
    4. **不再**物理清理 step/预留/操作事件/身份/绑定/登记：历史按原权限可读（契约 :1196）。

    已删除节点再删按 404 `node.not_found` 处理（`load_alive_node` 先行拦下，墓碑 UPDATE 的
    `AND deleted_at IS NULL` 兜住并发）。名称/IP 唯一索引带 `WHERE deleted_at IS NULL`，
    同一 IP 可重新登记并拿到新 ID。

    `actor` 是收尾的当前账号（落 `deleted_by`）；后台扫描调用时传 NULL，此时用意图行的
    `created_by` 兜底，保证 `deleted_by` 非空、不写违反 `ck_node_tombstone_actor` 的墓碑。
    """
    async with db.transaction() as conn:
        row = await load_alive_node(conn, node_id, for_update=True)
        # 删除意图：墓碑的 `delete_operation_id` 必须非空且指向同一节点的操作行
        # （`ck_node_tombstone_not_schedulable`、`fk_node_delete_operation`）。设计 :3790
        # 的口径是「引用同节点既有 uninstall 操作」，所以先复用行上已有的意图，其次复用同
        # 节点既有 uninstall 操作（未结束的优先），都没有才补登记一条。
        intent_id = _opt_text(row.get("delete_operation_id"))
        if not intent_id:
            existing_intent = await _fetch_one(
                conn,
                "SELECT id FROM dfc_node_operation"
                " WHERE node_id = %s AND kind = 'uninstall'"
                " ORDER BY CASE WHEN state IN ('awaiting_report', 'running', 'unknown')"
                " THEN 0 ELSE 1 END, created_at DESC, id DESC LIMIT 1",
                (node_id,),
            )
            intent_id = _opt_text((existing_intent or {}).get("id"))
        if not intent_id:
            # 局部导入：`operations` 模块级导入了本模块，顶层互相导入会成环。
            from dfc.services.node import operations as operation_service

            intent_id = str(uuid.uuid4())
            try:
                await operation_service._insert_operation_row(
                    conn,
                    operation_id=intent_id,
                    node_id=node_id,
                    kind="uninstall",
                    created_by=await _delete_intent_author(conn, actor),
                    created_at=timeutil.utcnow(),
                    components=sorted(operation_service.COMPONENT_VALUES),
                    note="节点删除意图（墓碑关联），尚未派发",
                    expected_control_revision=max(
                        1, _int(row.get("control_revision"), 1)
                    ),
                    node_row=row,
                )
            except pg_errors.UniqueViolation as exc:
                raise ApiError(
                    "node.operation_conflict",
                    f"节点 {node_id} 上已经有一条没结束的下线操作，等它结束再删除",
                ) from exc
        blockers = await _delete_blockers(conn, row, node_id, intent_id=intent_id)
        # 第二道门：卸载意图必须由固定 OS 执行器真跑成功。少了这一道，「现在没有占用」
        # 就被当成「卸载已完成」，墓碑照写、意图照置 succeeded（真机 C1）。
        blockers.extend(await _delete_intent_blockers(conn, node_id, intent_id))
        if blockers:
            # 复核没过：保持意图、不动墓碑，把阻塞项写回意图行供控制面/用户看
            await conn.execute(
                "UPDATE dfc_node_operation SET blocked_reasons = %s"
                " WHERE node_id = %s AND id = %s",
                (Jsonb(blockers), node_id, intent_id),
            )
            return node_id
        intent = await _fetch_one(
            conn,
            "SELECT created_by FROM dfc_node_operation WHERE node_id = %s AND id = %s",
            (node_id, intent_id),
        ) or {}
        finished_at = timeutil.utcnow()
        # 原子撤销本节点全部 active 身份：`state='revoked'` 与 `revoked_at` 必须成对
        # （`CHECK ((state = 'revoked') = (revoked_at IS NOT NULL))`），修订号同步递增。
        await conn.execute(
            "UPDATE dfc_node_identity SET state = 'revoked', revoked_at = %s,"
            " revision = revision + 1"
            " WHERE node_id = %s AND state = 'active'",
            (finished_at, node_id),
        )
        # 上报游标按节点收尾关掉，旧注册/心跳不能复活（设计 :1540 末段）
        await conn.execute(
            "UPDATE dfc_node_report_cursor SET closed_at = %s"
            " WHERE node_id = %s AND closed_at IS NULL",
            (finished_at, node_id),
        )
        cursor = await conn.execute(
            "UPDATE dfc_node SET deleted_at = %s, deleted_by = %s,"
            " delete_operation_id = %s, status = 'lost', scheduling_disabled = TRUE,"
            " identity_set_revision = identity_set_revision + 1"
            " WHERE id = %s AND deleted_at IS NULL RETURNING id",
            (
                finished_at,
                _actor_ref(actor) or _opt_text(intent.get("created_by")),
                intent_id,
                node_id,
            ),
        )
        if await cursor.fetchone() is None:
            raise ApiError("node.not_found", f"节点 {node_id} 不存在")
        # 逻辑删除终止监控：该节点仍 `active` 的失联告警按 `monitoring_ended` 收口，
        # 证据保持 `lost`、绝不回写 `online`（差异文档 §94-96）。删除后旧心跳/重放
        # 无法再复活它，残留的 `active` 会永远挂在告警中心。
        ended = await offline_service.terminate_deleted(conn, node_id, now=finished_at)
        if ended:
            log.info("节点 %s 删除终止监控，收口失联告警 %s 条", node_id, len(ended))
        # 执行器已经把意图结成功（`state`/`finished_at` 由它写，`dfc_node_operation_check`
        # 要求终态与时间戳成对）。收尾只清掉历史阻塞项，**不再改 `state`/`finished_at`**：
        # 这一步是「复核执行结果」，不是「宣布执行成功」。
        await conn.execute(
            "UPDATE dfc_node_operation SET blocked_reasons = %s"
            " WHERE node_id = %s AND id = %s AND state = 'succeeded'",
            (Jsonb([]), node_id, intent_id),
        )
        await audit_service.record_for(
            None,
            actor if isinstance(actor, dict) else None,
            action="删除节点（后台收尾）",
            target=f"{node_id} operation={intent_id}",
            conn=conn,
            target_kind="node",
            target_id=node_id,
            change_summary={
                "kind": "node_delete_finalize",
                "node_id": node_id,
                "delete_operation_id": intent_id,
            },
        )
    return node_id


async def sweep_delete_intents(db: Any) -> dict[str, int]:
    """后台扫描已登记删除意图的节点并收尾（设计 :1540、契约 :1293）。

    由 `dfc/app.py` 的节点扫描循环按 `NODE_SWEEP_INTERVAL_SECONDS` 调用。只挑
    「已登记 `delete_operation_id` 但还没写 `deleted_at`」的节点，逐个交给 `delete_node`
    在同节点行锁下复核并收尾；单个节点的异常只记日志，不影响同一轮其他节点。
    """
    rows = await _fetch_all(
        db,
        "SELECT id FROM dfc_node"
        " WHERE delete_operation_id IS NOT NULL AND deleted_at IS NULL"
        " ORDER BY registered_at, id",
    )
    finalized = 0
    blocked = 0
    for row in rows:
        node_id = _text(row.get("id"))
        if not node_id:
            continue
        try:
            before = await _fetch_one(
                db, "SELECT deleted_at FROM dfc_node WHERE id = %s", (node_id,)
            )
            if (before or {}).get("deleted_at") is not None:
                continue
            await delete_node(db, node_id)
            after = await _fetch_one(
                db, "SELECT deleted_at FROM dfc_node WHERE id = %s", (node_id,)
            )
            if (after or {}).get("deleted_at") is not None:
                finalized += 1
            else:
                blocked += 1
        except ApiError as exc:
            if exc.err == "node.not_found":
                continue
            log.warning("节点删除收尾跳过 node=%s err=%s", node_id, exc.err)
            blocked += 1
        except Exception:  # noqa: BLE001 - 单节点失败不能拖垮整轮扫描
            log.exception("节点删除收尾失败 node=%s", node_id)
            blocked += 1
    return {"scanned": len(rows), "finalized": finalized, "blocked": blocked}


# ---- 遗留节点逻辑退役（D-165）---------------------------------------------

LEGACY_RETIREMENT_DEFAULT_REASON = "缺少安装目录或远程维护凭据的存量节点，按设计逻辑退役"

# 三值缺一即「存量不完整」：install_dir / os_username_cipher / os_password_cipher（设计 :3761-3764）
_LEGACY_REQUIRED_COLUMNS = ("install_dir", "os_username_cipher", "os_password_cipher")


def _missing_legacy_columns(row: dict[str, Any]) -> list[str]:
    """该行缺哪些设计要求的必填列（空串、纯空白按缺失算）。

    空白也算缺失：`install_dir` 要过 `install_policy.normalize_install_dir`、密文要能
    解密，纯空白值两者都不可用，按「缺」处理才符合 fail closed。
    """
    missing: list[str] = []
    for column in _LEGACY_REQUIRED_COLUMNS:
        value = row.get(column)
        if value is None or not str(value).strip():
            missing.append(column)
    return missing


async def retire_legacy_node(
    db: Any,
    node_id: str,
    *,
    actor: Any = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """把「缺安装目录或缺远程维护凭据」的存量节点按逻辑退役（D-165 / 架构 :2554）。

    设计 :2554 与 `docs/design/测试与验收.md:304`（W-NODE-LEGACY-RETIREMENT）：
    这类节点只做逻辑退役 —— 打独立的 `legacy_retired_at/by/reason` 标记（**不复用
    uninstall 删除墓碑**），清空活动凭据密文与安装目录、持久禁调度，保留节点标识、
    操作、身份与审计历史，不物理删除、不级联清理历史。

    守卫（迁移 `0060_node_active_row_invariants.sql` 之后）：约束 B 让「未退役且三值有空」
    在库里不可表示，所以合法退役对象收窄为**已软删未退役的墓碑行**与 restore/import 带进来的
    历史行。三值齐全的行（包括活跃的健康节点）一律 400 `node.operation_invalid` 拒绝——
    退役会清密文、禁调度且不可逆，绝不能把健康节点误标成退役；活跃且完整、又不该退役的
    节点走正常下线流程。已退役与不存在的节点一律 404 `node.not_found`。

    `legacy_retired_by` 是 `dfc_user` 外键，必须给真实操作者；取不到就 400 拒绝，
    不做「随便挑一个账号」的假归属。
    """
    async with _transaction(db) as conn:
        # 这里要用含墓碑的 `load_node`：0060 之后三值有空的只剩已软删的历史行，
        # `load_alive_node` 会把它们一并 404 掉，导致退役动作永远不可用。
        row = await load_node(conn, node_id, for_update=True)
        if row.get("legacy_retired_at") is not None:
            raise ApiError("node.not_found", f"节点 {node_id} 不存在")
        if not _missing_legacy_columns(row):
            # 前置守卫：三值齐全 = 完整的历史行/健康节点，退役会清密文并禁调度且不可逆
            raise ApiError(
                "node.operation_invalid",
                f"节点 {node_id} 不是历史遗留行（安装目录与凭据齐全），不需要逻辑退役；"
                "请按正常下线流程处理",
            )
        account, name, role, user_id = _actor_fields(actor)
        retired_by = user_id or _actor_ref(actor)
        if not retired_by:
            raise ApiError(
                "node.operation_invalid",
                "逻辑退役必须记录真实操作者账号；当前请求里取不到操作者身份",
            )
        operator = await _fetch_one(
            conn, "SELECT 1 AS ok FROM dfc_user WHERE id = %s", (retired_by,)
        )
        if operator is None:
            raise ApiError(
                "node.operation_invalid",
                f"逻辑退役的操作者账号 {retired_by} 不存在",
            )
        clean_reason = _opt_text(reason) or LEGACY_RETIREMENT_DEFAULT_REASON
        cursor = await conn.execute(
            "UPDATE dfc_node SET legacy_retired_at = now(), legacy_retired_by = %s,"
            " legacy_retirement_reason = %s, install_dir = NULL,"
            " os_username_cipher = NULL, os_password_cipher = NULL,"
            " scheduling_disabled = TRUE,"
            " status = CASE WHEN status = 'online' THEN 'lost' ELSE status END"
            " WHERE id = %s AND legacy_retired_at IS NULL"
            " RETURNING legacy_retired_at, legacy_retired_by, legacy_retirement_reason",
            (retired_by, clean_reason, node_id),
        )
        retired = await cursor.fetchone()
        if retired is None:  # 并发退役：与 load_alive_node 同口径按不存在处理
            raise ApiError("node.not_found", f"节点 {node_id} 不存在")
        await audit_service.record(
            None,
            conn=conn,
            account=account,
            name=name,
            role=role,
            user_id=user_id,
            action="逻辑退役遗留节点",
            target=_text(row.get("name")) or node_id,
            target_kind="node",
            target_id=node_id,
        )
    return {
        "node_id": node_id,
        "legacy_retired_at": _time_text(retired.get("legacy_retired_at")),
        "legacy_retired_by": _opt_text(retired.get("legacy_retired_by")),
        "legacy_retirement_reason": _opt_text(retired.get("legacy_retirement_reason")),
    }


def _quota_value(quota: Any) -> int:
    """`quota` 必须是 JSON 整数：bool / 小数 / 字符串 / null 一律 400 `node.quota_range`。

    设计 :1339-1340「只接受JSON正整数，最小值为1。拒绝布尔、浮点、小数、字符串、0、负数」；
    契约 :1191「quota须JSON整数且不溢出……布尔、字符串、小数及null非法」。
    """
    if isinstance(quota, bool) or quota is None or isinstance(quota, float):
        raise ApiError("node.quota_range", QUOTA_RANGE_MESSAGE)
    if isinstance(quota, int):
        return quota
    raise ApiError("node.quota_range", QUOTA_RANGE_MESSAGE)


def _revision_value(expected_revision: Any) -> int:
    """`expected_revision` 必须是当前配额修订（非负 JSON 整数）；格式非法 400 common.bad_param。"""
    if isinstance(expected_revision, bool) or expected_revision is None:
        raise bad_param("expected_revision", QUOTA_REVISION_MESSAGE)
    if not isinstance(expected_revision, int):
        raise bad_param("expected_revision", QUOTA_REVISION_MESSAGE)
    if expected_revision < 0:
        raise bad_param("expected_revision", QUOTA_REVISION_MESSAGE)
    return expected_revision


async def set_quota(
    db: Any, node_id: str, quota: Any, expected_revision: Any
) -> dict[str, Any]:
    """人工调整配额（契约 :1189-1193、设计 :1344）。

    - 不要求容量就绪：没有报告或监控过期不妨碍人工 PUT，CPU 未知也可设 1..8；
    - 上限只由可信主机逻辑核心数决定（known=逻辑核数，unknown=8），下限 1；
    - 在节点行锁内核对 `expected_revision`，成功即持久化 `quota_source='manual'`、
      请求 quota 并 `quota_revision+1`；即使请求值与旧值相同也算一次成功 CAS；
    - 陈旧修订 → 409 `node.quota_conflict` 且不写入。
    """
    value = _quota_value(quota)
    revision = _revision_value(expected_revision)

    async with db.transaction() as conn:
        row = await load_alive_node(conn, node_id, for_update=True)
        cap = quota_cap_of(row)
        if value < 1 or value > cap:
            raise ApiError(
                "node.quota_range",
                f"配额必须是 1 与当前可设置上限（{cap}）之间的整数",
            )
        cursor = await conn.execute(
            "UPDATE dfc_node SET quota = %s, quota_source = 'manual',"
            " quota_revision = quota_revision + 1"
            " WHERE id = %s AND quota_revision = %s RETURNING *",
            (value, node_id, revision),
        )
        updated = await cursor.fetchone()
        if updated is None:
            raise ApiError(
                "node.quota_conflict",
                "节点配额已变化，请重新读取后提交",
            )
        running = await _running_steps_by_node(conn, node_id)
        reserved = await _active_slots_by_node(conn, node_id)
    return node_item(
        updated,
        steps=running.get(node_id, ()),
        now=datetime.now(timezone.utc),
        active_reserved_slots=reserved.get(node_id, 0),
    )


# ---- 进程 / 日志 -----------------------------------------------------------


async def list_processes(db: Any, node_id: str) -> dict[str, Any]:
    """节点进程快照：只对存活节点开放（已逻辑删除 → 404 `node.not_found`）。

    返回形状见契约 :1219：`{sampled_at, quality, quality_reason, processes}`。
    这是**只读诊断**接口，不在节点上做任何探测：质量与新鲜度全部来自上报时落库的事实
    （迁移 0042 的 `process_sampled_at / process_quality / process_quality_reason`）。
    """
    node_row = await load_alive_node(db, node_id)
    rows = await db.fetch_all(
        "SELECT * FROM dfc_node_process WHERE node_id = %s ORDER BY pid",
        (node_id,),
    )
    return process_snapshot_dto(node_row, rows)


def process_snapshot_dto(
    node_row: dict[str, Any],
    rows: Sequence[dict[str, Any]],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """把「节点级质量列 + 进程行」拼成诊断视图的响应体。

    口径（架构 §7.3、契约 :1219）：

    - `quality='valid'` 且快照龄 ≤ `PROCESS_SNAPSHOT_STALE_SECONDS` → 回行清单（可能是空数组，
      那是「受管范围确实为空」的结论）；
    - 快照龄超阈值 → `quality='unknown'` + `quality_reason='stale'`，`processes=null`；
    - 上报里省略/被拒（超限、字段非法）→ 库里就是 `unknown` + 具体原因，`processes=null`；
    - 任何 `unknown` 都不回行：旧行是「上一次成功采样」的历史，不是当前事实，回空数组或原样
      返回都会被读成「现在就是这些进程」。
    """
    from dfc.services.node.identity import PROCESS_SNAPSHOT_STALE_SECONDS  # 循环依赖：延迟导入

    quality = _text(node_row.get("process_quality")).strip() or "unknown"
    reason = _opt_text(node_row.get("process_quality_reason"))
    sampled_at = _as_aware(node_row.get("process_sampled_at"))
    if quality not in ("valid", "unknown"):
        # 库里理论上被 CHECK 挡住；读路径仍兜住，不把不认识的质量当成可信
        quality, reason = "unknown", reason or "unknown"
    if quality == "valid":
        if sampled_at is None:
            quality, reason = "unknown", "missing"
        else:
            reference = _as_aware(now) or datetime.now(timezone.utc)
            if (reference - sampled_at).total_seconds() > PROCESS_SNAPSHOT_STALE_SECONDS:
                quality, reason = "unknown", "stale"
    elif reason is None:
        reason = "missing"

    processes = (
        [
            {
                "pid": _int(row.get("pid")),
                "component": _opt_text(row.get("component")),
                "step": _opt_text(row.get("step_id")),
                "execution": _opt_text(row.get("execution_id")),
                "cpu": _opt_int(row.get("cpu_pct")),
                "mem": _opt_int(row.get("mem_mb")),
                "uptime_s": _opt_int(row.get("uptime_s")),
            }
            for row in rows
        ]
        if quality == "valid"
        else None
    )
    return {
        "sampled_at": _time_text(sampled_at),
        "quality": quality,
        "quality_reason": None if quality == "valid" else reason,
        "processes": processes,
    }


async def update_node(
    db: Any,
    node_id: str,
    *,
    name: Any = None,
    ip: Any = None,
    os: Any = None,
    arch: Any = None,
    install_dir: Any = None,
    ssh_port: Any = None,
    actor: Any = None,
) -> dict[str, Any]:
    """人工修改节点基本信息（名称/地址/平台/架构/安装目录/SSH 端口）。

    UI 期新增入口（用户 2026-12-06 要求操作列提供「编辑」）：只改登记事实，
    **不碰**凭据（凭据仍只走 `PUT /nodes/{id}/credentials` 成对替换）、不碰状态、
    不连目标机、不触发安装。字段校验与 `create_node` 同口径：`platform_value`
    大小写归一，`_install_dir_value` 按最终 OS 做静态校验，`_port_value` 校验范围；
    未传的字段保持原值。

    写入在节点行锁内完成：名称/地址唯一性排除自身（撞名撞 IP → `node.exists`），
    成功即 `control_revision + 1`（删除/配额等 CAS 的基线随之推进），并写一条
    `node.update` 审计，`change_summary` 只记「改了哪些字段 + 修订前后」，
    不含凭据、密文或地址以外的敏感事实。
    """
    clean_name = _text(name).strip()
    if not clean_name:
        raise bad_param("name", "节点名称不能为空")

    async with _transaction(db) as conn:
        row = await load_alive_node(conn, node_id, for_update=True)
        clean_os = (
            platform_value(os, OS_VALUES, "os", "操作系统必须是 windows 或 linux")
            if os is not None
            else _opt_text(row.get("os"))
        )
        clean_arch = (
            platform_value(arch, ARCH_VALUES, "arch", "平台架构必须是 amd64 或 arm64")
            if arch is not None
            else _opt_text(row.get("arch"))
        )
        clean_install = _install_dir_value(
            install_dir if install_dir is not None else row.get("install_dir"),
            os_value=clean_os,
        )
        clean_port = (
            _port_value(ssh_port) if ssh_port is not None else _int(row.get("ssh_port"))
        )
        clean_ip = _text(ip).strip() if ip is not None else _text(row.get("ip"))
        if not clean_ip:
            raise bad_param("ip", "节点地址不能为空")

        duplicated = await _fetch_one(
            conn,
            "SELECT id FROM dfc_node"
            " WHERE id <> %s AND (name = %s OR ip = %s) AND deleted_at IS NULL LIMIT 1",
            (node_id, clean_name, clean_ip),
        )
        if duplicated is not None:
            raise ApiError("node.exists", f"节点 {clean_name} 已存在（同名或同 IP）")

        before_revision = _int(row.get("control_revision"))
        cursor = await conn.execute(
            "UPDATE dfc_node SET name = %s, ip = %s, os = %s, arch = %s,"
            " install_dir = %s, ssh_port = %s, control_revision = control_revision + 1"
            " WHERE id = %s AND deleted_at IS NULL"
            " RETURNING control_revision",
            (
                clean_name,
                clean_ip,
                clean_os,
                clean_arch,
                clean_install,
                clean_port,
                node_id,
            ),
        )
        updated = await cursor.fetchone()
        if updated is None:
            raise ApiError("node.not_found", f"节点 {node_id} 不存在")
        revision = _int(updated.get("control_revision"), before_revision + 1)

        changed = []
        if clean_name != _text(row.get("name")):
            changed.append("名称")
        if clean_ip != _text(row.get("ip")):
            changed.append("地址")
        if clean_os != _opt_text(row.get("os")):
            changed.append("操作系统")
        if clean_arch != _opt_text(row.get("arch")):
            changed.append("平台架构")
        if clean_install != _text(row.get("install_dir")):
            changed.append("安装目录")
        if clean_port != _int(row.get("ssh_port")):
            changed.append("SSH 端口")
        account, actor_name, role, user_id = _actor_fields(actor)
        await audit_service.record(
            None,
            conn=conn,
            account=account,
            name=actor_name,
            role=role,
            user_id=user_id,
            action="编辑节点",
            target=clean_name,
            target_kind="node",
            target_id=node_id,
            before_revision=before_revision,
            after_revision=revision,
            change_summary={
                "fields": changed,
                "revision_before": before_revision,
                "revision_after": revision,
            },
        )
    return await get_node(db, node_id)
