"""节点受控命令台账（契约 §9.13.2、架构 §7.3.1、契约 §9.13.1 第 5~7 行）。

# 为什么单独一个模块

`dfc_node_operation` 是「维护操作」：固定生命周期入口（install/upgrade/stop/
uninstall/drain/resume）、带进度事件与未结槽位互斥。`dfc_node_command` 是
「一次性命令」：只有受理记录与台账，状态机是 accepted→running→succeeded|
failed|unknown。两者的校验口径、响应形状与失败语义都不同；混进 `operations.py`
会让「命令不替代固定生命周期入口」（契约 :1726）这条边界变模糊。所以命令单独成
模块，只复用 `operations` 的公开入口，不改它的任何实现。

# 受理（POST）在同一个 PG 事务里落四样东西

任一写入失败则整体回滚、不返回 202（契约 :1726）：

1. 影响类命令所需的排空：`may_affect_tasks` / `unknown` 先调
   `operations.create_operation(kind="drain")`——操作行、禁用调度、CAS
   `control_revision`、审计都由它负责；节点已处于排空态时直接沿用其
   `active_drain_operation_id`，不新建（同命令重复提交不会多出排空）。
2. `dfc_node_command` 台账行（`state='accepted'`、`revision=1`）。
3. 完整命令正文与影响声明写进现有追加式 `dfc_audit`（`target` 列，契约 :1718
   「受理审计保存完整命令正文及影响声明」）；`masked_summary` 只放**不含正文**
   的摘要（影响程度、超时、字节数、正文摘要、关联排空、影响面核查结论）。
4. 幂等状态行：由 `idempotency.run` 在同一事务里写（见 handler 模块）。

影响类命令的执行前核查结论（活动预留 / 租约中的步骤 / 未收尾物料分发 /
未结执行 / broker 未收尾）只记进受理审计摘要，**不**进台账行：台账只保存状态、
revision、时间与 drain 关联（契约 :1726）。

# 读（GET）不返回正文、没有副作用

`_COMMAND_COLUMNS` 里根本没有 `command_text`，所以列表与详情都不可能回显正文；
正文只存在于审计（按既有权限和保留期读）。查询不解密、不回显秘密、不返回完整
输出，也不触发执行、重试、探测或状态修复（契约 :1723/:1724、§9.13.1 第 7 行）。

# 不派发、不推断、不重试

本模块**不执行远端命令**：仓库当前没有 AsyncSSH 依赖，远端执行属于固定执行器的
职责（契约 :1718「经 AsyncSSH 使用部署方凭据并验证主机密钥」，fail-closed 的
主机密钥校验见 `dfc/services/node/executor.py`）。`mark_running` / `finish_command`
是执行器回写台账的入口，只做 CAS 与完成审计。超时、断连、控制面回执未知一律落
`unknown`（含义是「效果待核实」，**不是**失败），不自动重试，只能按
command_id / revision 对账原命令。

# 影响程度由调用方声明

系统不能可靠推断一条 shell 命令会不会动到任务（契约 :1726），所以 `impact` 是
必填的调用方声明。`read_only` 同样要授权，但它的声明**不构成系统验证**。
"""

from __future__ import annotations

import hashlib
import re
import uuid
from datetime import datetime
from typing import Any, Sequence

from psycopg import errors as pg_errors

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged, parse_paging
from dfc.services import idempotency as idempotency_service
from dfc.services.auth import audit as audit_service
from dfc.services.node import node as node_service
from dfc.services.node import operations as operation_service
from dfc.services.workspace import scope

#: 命令正文上限：16384 字节 UTF-8（契约 :1722；迁移 0055 的同名 CHECK）
MAX_COMMAND_BYTES = 16384

#: 执行/连接超时口径（契约 :1722/:1726「默认 60s、上限 60s」）
MIN_TIMEOUT_MS = 1000
MAX_TIMEOUT_MS = 60000
DEFAULT_TIMEOUT_MS = 60000

#: 影响声明闭集（契约 :1722）。系统不推断，只记录调用方的声明。
IMPACTS = ("read_only", "may_affect_tasks", "unknown")
#: 需要先持久排空并关联 drain 的影响程度（契约 :1722、§9.13.1 第 5 行）
AFFECTING_IMPACTS = ("may_affect_tasks", "unknown")

#: 命令状态闭集（迁移 0055）
STATES = ("accepted", "running", "succeeded", "failed", "unknown")
#: 终态：`unknown` 是「效果待核实」，不是失败（契约 :1726）
TERMINAL_STATES = ("succeeded", "failed", "unknown")

#: 合法迁移：目标状态 → 允许的来源状态（CAS 之外的语义校验）
TRANSITIONS: dict[str, tuple[str, ...]] = {
    "running": ("accepted",),
    "succeeded": ("running",),
    "failed": ("running",),
    "unknown": ("accepted", "running"),
}

#: 排空时申请处理的受管组件（与 operations 的组件口径一致）
DRAIN_COMPONENTS = ["nats", "report", "worker"]

#: 列表页大小上限（契约 :1723「size ≤ 100」）
MAX_LIST_SIZE = 100

#: 完成审计里的输出预览上限（契约 :1726「最多 4096 字节脱敏预览」）
MAX_PREVIEW_BYTES = 4096
PREVIEW_MARKER = "\n--- 输出预览（脱敏，最多 4096 字节）---\n"
PREVIEW_OMITTED = "\n--- 预览超长已截断 ---"

UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

#: 台账可读列——**故意不含 command_text**：GET 无论怎么拼都回显不出正文。
_COMMAND_COLUMNS = (
    "command_id, node_id, state, revision, impact, command_sha256, timeout_ms,"
    " drain_operation_id, created_by, created_at, updated_at, started_at,"
    " finished_at, exit_status, safe_error_code, result_preview"
)

#: 排空/收尾判定用到的执行状态口径（迁移 0008 + 0025 的 CHECK 闭集）
_OPEN_EXECUTION_STATES = ("running",)
_OPEN_BUS_STATES = ("planned", "provisioning", "ready", "cleanup_pending", "deleting")
_LEASED_STEP_STATES = ("pending", "leased", "running", "lost")
_OPEN_DISTRIBUTION_STATES = ("planned", "copying", "ready")

#: 预览脱敏：疑似秘密的赋值片段与私钥块
_SECRET_ASSIGN_RE = re.compile(
    r"(?i)\b(?:[A-Za-z0-9_.-]*(?:password|passwd|secret|token|api[_-]?key|access[_-]?key"
    r"|private[_-]?key)[A-Za-z0-9_.-]*)\s*[:=]\s*\S+"
)
_PEM_BLOCK_RE = re.compile(
    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    re.S,
)


# --------------------------------------------------------------------------- #
# 取值清洗与校验
# --------------------------------------------------------------------------- #
async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _ts(value: Any) -> str | None:
    """TIMESTAMPTZ 列 → 控制面时间文本；未知（NULL）如实回 null。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    text = str(value).strip()
    return text or None


def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _invalid(message: str) -> ApiError:
    """契约 §9.13.2 的字段非法码（400 `node.command_invalid`）。"""
    return ApiError("node.command_invalid", message)


def _conflict(message: str) -> ApiError:
    """同命令编号异内容（409 `node.command_conflict`）。"""
    return ApiError("node.command_conflict", message)


def _control_conflict(message: str) -> ApiError:
    """节点控制基线不符（409 `node.control_conflict`，沿用 operations 的口径）。"""
    return ApiError("node.control_conflict", message)


def _operation_conflict(message: str) -> ApiError:
    """节点上已有未结的维护操作挡路（409 `node.operation_conflict`）。

    契约 :1292「不同键遇已有删除意图返回 `409 node.operation_conflict`，不再启动停机」，
    `:193` 的码表也把「节点维护操作状态已变化」归到该码。这里**不新造错误码**：
    受控命令撞上「节点正在下线」属于同一类冲突，用同一个码。
    """
    return ApiError("node.operation_conflict", message)


def _require_object(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise _invalid("请求内容必须是一个 JSON 对象")
    return payload


def _command_id(payload: dict[str, Any]) -> str:
    raw = payload.get("command_id")
    if not isinstance(raw, str) or not UUID_RE.match(raw.strip().lower()):
        raise _invalid("命令编号必须是 UUID（8-4-4-4-12 位十六进制），请生成一个新的命令编号后重试")
    return raw.strip().lower()


def _command_text(payload: dict[str, Any]) -> tuple[str, bytes, str]:
    """校验命令正文，返回 (正文, UTF-8 字节, sha256)。

    契约 :1722：非空 UTF-8 文本、≤16384 字节、不得含 NUL。正文按调用方给的原样
    保存（不 strip、不改写）——它是审计里唯一的事实来源，改动等于伪造证据。
    """
    raw = payload.get("command")
    if not isinstance(raw, str):
        raise _invalid("命令正文必填，且必须是文本")
    if not raw.strip():
        raise _invalid("命令正文不能为空")
    if "\x00" in raw:
        raise _invalid("命令正文不能包含空字符（NUL），请去掉后重新提交")
    try:
        encoded = raw.encode("utf-8")
    except UnicodeEncodeError:
        raise _invalid("命令正文必须是合法的 UTF-8 文本，请检查后重新提交") from None
    if len(encoded) > MAX_COMMAND_BYTES:
        raise _invalid(
            f"命令正文最多 {MAX_COMMAND_BYTES} 字节（UTF-8），本次提交 {len(encoded)} 字节；"
            "请精简后重新提交"
        )
    return raw, encoded, hashlib.sha256(encoded).hexdigest()


def _impact(payload: dict[str, Any]) -> str:
    raw = payload.get("impact")
    if not isinstance(raw, str) or raw.strip().lower() not in IMPACTS:
        raise _invalid(
            "影响程度必填，只能是 " + " / ".join(IMPACTS) + " 之一；"
            "系统不替你推断，请按这条命令的真实影响如实声明"
        )
    return raw.strip().lower()


def _timeout_ms(payload: dict[str, Any]) -> int:
    raw = payload.get("timeout_ms")
    if raw is None:
        return DEFAULT_TIMEOUT_MS
    if isinstance(raw, bool):
        raise _invalid(f"超时时间必须是 {MIN_TIMEOUT_MS} 到 {MAX_TIMEOUT_MS} 毫秒之间的整数")
    if isinstance(raw, str):
        text = raw.strip()
        if not text.isdigit():
            raise _invalid(f"超时时间必须是 {MIN_TIMEOUT_MS} 到 {MAX_TIMEOUT_MS} 毫秒之间的整数")
        raw = int(text, 10)
    if not isinstance(raw, int):
        raise _invalid(f"超时时间必须是 {MIN_TIMEOUT_MS} 到 {MAX_TIMEOUT_MS} 毫秒之间的整数")
    if raw < MIN_TIMEOUT_MS or raw > MAX_TIMEOUT_MS:
        raise _invalid(
            f"超时时间必须在 {MIN_TIMEOUT_MS} 到 {MAX_TIMEOUT_MS} 毫秒之间"
            f"（命令最长执行 {MAX_TIMEOUT_MS // 1000} 秒），本次提交 {raw} 毫秒"
        )
    return raw


def _expected_revision(payload: dict[str, Any]) -> int:
    """提交前读到的节点控制版本号（必填）：命令与排空都以此为并发基线。"""
    raw = payload.get("expected_control_revision")
    if isinstance(raw, bool) or raw is None:
        raise _invalid("版本号必填，且必须是正整数（提交前读取到的节点版本号）")
    if isinstance(raw, str):
        text = raw.strip()
        if not text.isdigit():
            raise _invalid("版本号必填，且必须是正整数（提交前读取到的节点版本号）")
        raw = int(text, 10)
    if not isinstance(raw, int) or raw < 1:
        raise _invalid("版本号必填，且必须是正整数（提交前读取到的节点版本号）")
    return raw


def _assert_linux(node_row: dict[str, Any], node_id: str) -> None:
    """命令 API 只面向**已登记的 Linux 节点**（契约 :1722）。

    `dfc_node.os` 为 NULL 是「平台未知」，既不是 Windows 也不是 Linux，
    所以未知同样拒绝：命令不猜平台（迁移 0015 的注释：NULL 不回填、不默认）。
    """
    platform = _text(node_row.get("os")).strip().lower() or None
    if platform == "linux":
        return
    if platform is None:
        raise _invalid(
            f"节点 {node_id} 的平台还没登记，无法确认能不能执行受控命令；"
            "请先让该节点上报平台后重试"
        )
    raise _invalid(f"只有已登记的 Linux 节点可以执行受控命令，节点 {node_id} 的平台是 {platform}")


# --------------------------------------------------------------------------- #
# 输出形状（契约逐字给的三组字段集）
# --------------------------------------------------------------------------- #
def _acceptance(row: dict[str, Any]) -> dict[str, Any]:
    """202 受理回执（契约 :1722）：`{command_id,node_id,state,revision,created_at,
    drain_operation_id?}`——没有排空关联时不带该键。"""
    receipt: dict[str, Any] = {
        "command_id": _text(row.get("command_id")),
        "node_id": _text(row.get("node_id")),
        "state": _text(row.get("state")),
        "revision": _int_or_none(row.get("revision")) or 1,
        "created_at": _ts(row.get("created_at")),
    }
    drain_id = _text(row.get("drain_operation_id"))
    if drain_id:
        receipt["drain_operation_id"] = drain_id
    return receipt


def _detail(row: dict[str, Any]) -> dict[str, Any]:
    """详情（契约 :1724）的字段集；不含正文、不含完整输出。"""
    return {
        "command_id": _text(row.get("command_id")),
        "node_id": _text(row.get("node_id")),
        "state": _text(row.get("state")),
        "revision": _int_or_none(row.get("revision")) or 1,
        "created_at": _ts(row.get("created_at")),
        "updated_at": _ts(row.get("updated_at")),
        "started_at": _ts(row.get("started_at")),
        "finished_at": _ts(row.get("finished_at")),
        "drain_operation_id": _text(row.get("drain_operation_id")) or None,
    }


def _list_item(row: dict[str, Any]) -> dict[str, Any]:
    """列表项（契约 :1723）：命令 ID、状态、revision、时间、影响声明、排空关联。"""
    item = _detail(row)
    item["impact"] = _text(row.get("impact")) or None
    return item


# --------------------------------------------------------------------------- #
# 影响类命令：执行前的真实事实核查
# --------------------------------------------------------------------------- #
async def _count(conn: Any, sql: str, params: Sequence[Any]) -> int:
    row = await _fetch_one(conn, sql, params)
    return _int_or_none((row or {}).get("total")) or 0


async def _affected_facts(conn: Any, node_row: dict[str, Any], node_id: str) -> str:
    """核清该节点上仍与「任务 / 预留 / 物料 / 执行 / broker」相关的事实。

    契约 :1722 要求 `may_affect_tasks` / `unknown` 先核清 lease / reservation /
    pins / 恢复引用 / broker 使用才执行。这里只写**查得到的计数**，读不出来的
    情形（`dfc_file_input_pin` / `dfc_resource_version_pin` 没有 node 列，角色租约
    的 scope 不归因到单节点）如实写明「无法归因」，按保守口径视为可能受影响，
    绝不编造「已排空」。

    返回一行中文摘要，写进受理审计的 `masked_summary`（台账行不存核查结论）。
    """
    reservations = await _count(
        conn,
        "SELECT count(*) AS total FROM dfc_stage_node_reservation"
        " WHERE node_id = %s AND state = 'active'",
        (node_id,),
    )
    leased_steps = await _count(
        conn,
        "SELECT count(*) AS total FROM dfc_exec_step s"
        " JOIN dfc_stage_node_reservation r ON r.id = s.reservation_id"
        " WHERE r.node_id = %s AND s.status = ANY(%s)",
        (node_id, list(_LEASED_STEP_STATES)),
    )
    material = await _count(
        conn,
        "SELECT count(*) AS total FROM dfc_file_input_distribution"
        " WHERE node_id = %s AND state = ANY(%s)",
        (node_id, list(_OPEN_DISTRIBUTION_STATES)),
    )
    executions = await _count(
        conn,
        "SELECT count(*) AS total FROM dfc_execution"
        " WHERE home_node = %s AND status = ANY(%s)",
        (node_id, list(_OPEN_EXECUTION_STATES)),
    )
    brokers = await _count(
        conn,
        "SELECT count(*) AS total FROM dfc_execution"
        " WHERE broker_node_id = %s AND bus_state = ANY(%s)",
        (node_id, list(_OPEN_BUS_STATES)),
    )
    running = _int_or_none(node_row.get("running")) or 0
    return (
        "影响面核查：活动预留 {r} 个、租约/未结步骤 {s} 个、未收尾物料分发 {m} 份、"
        "未结执行 {e} 个、broker 未收尾 {b} 个、节点自报运行中任务 {t} 个；"
        "文件输入占用 / 资源版本占用无法归因到单节点（保守视为可能受影响）"
    ).format(r=reservations, s=leased_steps, m=material, e=executions, b=brokers, t=running)


# --------------------------------------------------------------------------- #
# 输出预览脱敏
# --------------------------------------------------------------------------- #
def redact_preview(value: Any) -> str | None:
    """完成审计里的输出预览：脱敏 + **整体**不超过 4096 字节（契约 :1726）。

    只做两件保守的事：抹掉私钥块、抹掉疑似秘密赋值片段的值；然后按字节截断。
    截断标记本身也算进 4096 字节里（迁移 0055 的 CHECK 量的是整列），否则写库会
    被 CHECK 拒绝。完整标准输出/错误输出**不落库**——调用方要完整结果，必须回
    节点本机按原命令对账，不能指望控制面留档。
    """
    if value is None:
        return None
    text = value if isinstance(value, str) else str(value)
    if not text:
        return None
    text = _PEM_BLOCK_RE.sub("[已隐去私钥块]", text)
    text = _SECRET_ASSIGN_RE.sub(lambda m: m.group(0).split(":")[0].split("=")[0] + "=***", text)
    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_PREVIEW_BYTES:
        return text
    budget = MAX_PREVIEW_BYTES - len(PREVIEW_OMITTED.encode("utf-8"))
    return encoded[:budget].decode("utf-8", "ignore") + PREVIEW_OMITTED


# --------------------------------------------------------------------------- #
# POST /nodes/{id}/commands —— 受理
# --------------------------------------------------------------------------- #
async def _existing(conn: Any, command_id: str) -> dict[str, Any] | None:
    return await _fetch_one(
        conn,
        f"SELECT {_COMMAND_COLUMNS}, command_text FROM dfc_node_command WHERE command_id = %s",
        (command_id,),
    )


async def _existing_by_key(
    conn: Any, *, node_id: str, created_by: str, idempotency_key: str
) -> dict[str, Any] | None:
    """同一个幂等键下已经登记过的那条命令（台账级幂等身份，D-190）。"""
    return await _fetch_one(
        conn,
        f"SELECT {_COMMAND_COLUMNS}, command_text, idempotency_key, request_sha256"
        " FROM dfc_node_command"
        " WHERE node_id = %s AND created_by = %s AND idempotency_key = %s",
        (node_id, created_by, idempotency_key),
    )


def _same_request(row: dict[str, Any], *, node_id: str, sha: str, impact: str, timeout_ms: int) -> bool:
    """同命令编号下「是不是同一个请求」：节点、正文摘要、影响声明与超时都要一致。"""
    return (
        _text(row.get("node_id")) == node_id
        and _text(row.get("command_sha256")) == sha
        and _text(row.get("impact")) == impact
        and (_int_or_none(row.get("timeout_ms")) or DEFAULT_TIMEOUT_MS) == timeout_ms
    )


async def _ensure_drain(
    conn: Any,
    user: dict[str, Any],
    node_id: str,
    node_row: dict[str, Any],
    *,
    impact: str,
    ip: str | None,
) -> str | None:
    """影响类命令先持久排空并返回要关联的排空操作 id（契约 :1722、§9.13.1 第 5 行）。

    节点已在排空态 → 沿用其 `active_drain_operation_id`（重复受理不会多出排空）；
    否则复用 `operations.create_operation`（kind=drain）落排空操作、禁用调度、
    CAS 控制版本号并写它自己的审计——本模块不自己写 `dfc_node_operation`。

    节点有**进行中的删除意图**（`delete_operation_id` 非空且未写 `deleted_at`）时
    直接拒：删除流程（`node.delete_node` / `node.sweep_delete_intents`）走的是
    「只停用调度、不建 drain」的路线，节点同样是 `scheduling_disabled=TRUE` 但
    查不到 `kind=drain` 的操作；若落到下面那句「查不到进行中的排空操作」，用户会
    被导向一个不存在的排空操作去核对。这里改报 409 `node.operation_conflict` 并
    点明下线正在走（契约 :1292「不同键遇已有删除意图返回 409 node.operation_conflict」）。
    """
    active = _text(node_row.get("active_drain_operation_id"))
    if active:
        return active
    delete_intent = _text(node_row.get("delete_operation_id"))
    if delete_intent and node_row.get("deleted_at") is None:
        raise _operation_conflict(
            f"节点 {node_id} 正在下线（删除意图 {delete_intent} 进行中），这条受控命令不能受理；"
            "请等删除收尾结束后重新登记节点，或先按该操作查看下线进度"
        )
    if bool(node_row.get("scheduling_disabled")):
        raise _control_conflict(
            f"节点 {node_id} 已停用调度，但查不到进行中的排空操作，无法把这条命令关联到排空；"
            "请先核对该节点的控制状态后重试"
        )
    payload = {
        "operation_id": str(uuid.uuid4()),
        "kind": "drain",
        "components": list(DRAIN_COMPONENTS),
        "note": f"提交受控命令前先排空（影响程度 {impact}）",
        "expected_control_revision": _int_or_none(node_row.get("control_revision")) or 0,
    }
    _status, receipt = await operation_service.create_operation(
        conn, user, node_id, payload, ip=ip
    )
    drain_id = _text((receipt or {}).get("drain_operation_id"))
    if not drain_id:
        raise _control_conflict(
            f"节点 {node_id} 的排空操作没有返回可关联的排空编号，命令未受理；请重试或在操作列表里核对"
        )
    return drain_id


def _acceptance_summary(
    *,
    impact: str,
    timeout_ms: int,
    size: int,
    sha: str,
    drain_id: str | None,
    facts: str | None,
) -> str:
    """受理审计的脱敏摘要：**不含命令正文**（正文在 `target`）。"""
    parts = [
        f"影响程度={impact}",
        f"超时={timeout_ms}ms",
        f"正文={size} 字节",
        f"正文摘要={sha[:16]}",
    ]
    parts.append(f"关联排空={drain_id}" if drain_id else "关联排空=无（只读命令不排空）")
    if facts:
        parts.append(facts)
    return "；".join(parts)


async def create_command(
    conn: Any,
    user: dict[str, Any],
    node_id: str,
    payload: Any,
    *,
    ip: str | None = None,
    idempotency_key: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """受理一条受控命令（契约 §9.13.2 第 1 行）。

    由 handler 在 `idempotency.run` 的事务里调用，所以这里做的每一笔写入
    （排空操作、台账行、受理审计）与幂等状态行同属一个 PG 事务：任一失败整体回滚，
    不会出现「返回 202 但审计没落地」或「排空留下了、命令没登记」。

    失败口径：同命令编号同内容 → 原回执（202，幂等由 `idempotency.run` 覆盖
    重放）；同编号异内容 → 409 `node.command_conflict`；正文/影响程度/超时/版本号
    不合法、节点平台不是已登记的 Linux → 400 `node.command_invalid`；节点不存在
    或不可见 → 404 `node.not_found`；控制版本号已变 → 409 `node.control_conflict`。

    台账级幂等（D-190）：`idempotency_key` 与请求体摘要 `request_sha256` 落在命令行上。
    同一个键 + 同一摘要 = 同一个请求（回原回执，不写第二行）；同一个键 + 不同摘要 =
    冲突 409 `node.command_conflict`。这样即使 `dfc_idempotency` 的幂等台账被保留期
    清理（§9.16），同一个键也不会落下第二条命令。
    """
    scope.assert_super(user)
    body = _require_object(payload)

    command_id = _command_id(body)
    text, encoded, sha = _command_text(body)
    impact = _impact(body)
    timeout_ms = _timeout_ms(body)
    expected = _expected_revision(body)
    # 请求体摘要（剔除 idempotency_key 子字段的规范 JSON），与
    # dfc.services.idempotency.request_hash 同口径：同键重发时用它判「是不是同一个请求」。
    request_sha256 = idempotency_service.request_hash(body)

    # 锁序与维护操作一致：先节点行（FOR UPDATE），再写操作/命令行。
    node_row = await node_service.load_alive_node(conn, node_id, for_update=True)
    _assert_linux(node_row, node_id)

    current = _int_or_none(node_row.get("control_revision")) or 0
    if current != expected:
        raise _control_conflict(
            f"期间有人改过这个节点（当前控制版本号 {current}，提交时是 {expected}），请复核后重试"
        )

    existing = await _existing(conn, command_id)
    if existing is not None:
        if _same_request(existing, node_id=node_id, sha=sha, impact=impact, timeout_ms=timeout_ms):
            # 同编号同内容：原回执（幂等重放由 idempotency 负责，这里兜住跨幂等键的重发）。
            return 202, _acceptance(existing)
        raise _conflict(
            f"命令编号 {command_id} 下已经登记过内容不同的命令；"
            "请换一个新的命令编号重新提交，或按原来的内容原样重发"
        )

    if idempotency_key is not None:
        keyed = await _existing_by_key(
            conn,
            node_id=node_id,
            created_by=_text(user.get("id")),
            idempotency_key=idempotency_key,
        )
        if keyed is not None:
            if _text(keyed.get("request_sha256")) == request_sha256:
                # 同键同内容：原回执（幂等台账过期或被清理后仍能判重放）。
                return 202, _acceptance(keyed)
            raise _conflict(
                f"这个重复提交标记 {idempotency_key} 之前已经用过，但当时的请求内容不一样；"
                "请核对后换一个新的标记重新提交，或按原来的内容原样重发"
            )

    facts: str | None = None
    drain_id: str | None = None
    if impact in AFFECTING_IMPACTS:
        # 先排空、再登记：影响类命令必须先有持久 drain 才能返回 202（契约 :1722）。
        facts = await _affected_facts(conn, node_row, node_id)
        drain_id = await _ensure_drain(conn, user, node_id, node_row, impact=impact, ip=ip)

    created_at = timeutil.utcnow()
    created_by = _text(user.get("id"))
    try:
        row = await _fetch_one(
            conn,
            "INSERT INTO dfc_node_command (command_id, node_id, state, revision, impact,"
            " command_text, command_sha256, timeout_ms, drain_operation_id, created_by,"
            " created_at, updated_at, idempotency_key, request_sha256)"
            " VALUES (%s, %s, 'accepted', 1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            f" RETURNING {_COMMAND_COLUMNS}",
            (
                command_id,
                node_id,
                impact,
                text,
                sha,
                timeout_ms,
                drain_id,
                created_by,
                created_at,
                created_at,
                idempotency_key,
                request_sha256,
            ),
        )
    except pg_errors.UniqueViolation:
        # 同一个幂等键被并发提交抢先（唯一索引 uq_node_command_idempotency）。
        # 事务已作废，只能整体回滚后由调用方重试：绝不允许同一个键落两行命令。
        raise _conflict(
            f"这个重复提交标记 {idempotency_key} 刚刚被另一次提交用掉了；"
            "请刷新后按原内容重发，或换一个新的标记"
        ) from None

    # 受理审计：完整命令正文与影响声明落在 target（契约 :1718：「完整命令正文及
    # 影响声明」），target_kind/target_id 把受理与完成审计串成同一条命令的时间线。
    await audit_service.record_for(
        db=None,
        user=user,
        action="提交节点命令",
        target=text,
        ip=ip or "",
        conn=conn,
        target_kind="node_command",
        target_id=command_id,
        after_revision=1,
        masked_summary=_acceptance_summary(
            impact=impact,
            timeout_ms=timeout_ms,
            size=len(encoded),
            sha=sha,
            drain_id=drain_id,
            facts=facts,
        ),
        # 结构化快照（D-189）：命令正文与影响声明同时留一份机器可读的，
        # `masked_summary` 只是给人看的一行摘要，读端要按键取值才能不靠正则。
        change_summary={
            "kind": "node_command",
            "node_id": node_id,
            "command_id": command_id,
            "command": text,
            "command_bytes": len(encoded),
            "command_sha256": sha,
            "impact": impact,
            "timeout_ms": timeout_ms,
            "idempotency_key": idempotency_key,
            "drain_operation_id": drain_id,
        },
    )
    return 202, _acceptance(row or {})


# --------------------------------------------------------------------------- #
# GET /nodes/{id}/commands —— 列表
# --------------------------------------------------------------------------- #
def _query_text(handler: Any, name: str) -> str | None:
    raw = handler.get_query_argument(name, None)
    if raw is None:
        return None
    text = raw.strip()
    return text or None


def _query_time(handler: Any, name: str) -> datetime | None:
    text = _query_text(handler, name)
    if text is None:
        return None
    try:
        return timeutil.parse(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise bad_param(name, "必须是 %Y-%m-%d %H:%M:%S 或 ISO-8601 时间") from None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timeutil.TZ)


async def list_commands(
    db: Any, user: dict[str, Any] | None, node_id: str, handler: Any
) -> dict[str, Any]:
    """授权节点命令摘要列表（契约 :1723）。

    权限 O：仅超级管理员与审计员（与维护操作共用 `assert_ops_read` 的口径），
    每次请求都重新校验，不做任何缓存。排序 `created_at DESC, command_id DESC`
    与索引 `idx_node_command_node_created` 同向，同刻多条也不会翻页乱序。
    `size > 100` 按通用分页口径夹到 100（契约 §4「size 必须夹取上限」）。
    不返回命令正文、密文、完整输出或任何秘密。
    """
    operation_service.assert_ops_read(user)
    await node_service.load_node(db, node_id)

    state = _query_text(handler, "state")
    if state is not None and state not in STATES:
        raise bad_param("状态", "只能是 " + "/".join(STATES))
    from_at = _query_time(handler, "from")
    to_at = _query_time(handler, "to")

    where = ["node_id = %s"]
    params: list[Any] = [node_id]
    if state is not None:
        where.append("state = %s")
        params.append(state)
    if from_at is not None:
        where.append("created_at >= %s")
        params.append(from_at)
    if to_at is not None:
        where.append("created_at <= %s")
        params.append(to_at)
    clause = " WHERE " + " AND ".join(where)

    page, size = parse_paging(handler)
    size = min(size, MAX_LIST_SIZE)

    total = int(
        await db.fetch_value(
            f"SELECT count(*) AS c FROM dfc_node_command{clause}", tuple(params)
        )
        or 0
    )
    rows = await db.fetch_all(
        f"SELECT {_COMMAND_COLUMNS} FROM dfc_node_command{clause}"
        " ORDER BY created_at DESC, command_id DESC LIMIT %s OFFSET %s",
        tuple(params) + (size, (page - 1) * size),
    )
    return paged([_list_item(row) for row in rows], total, page, size)


# --------------------------------------------------------------------------- #
# GET /nodes/{id}/commands/{command_id} —— 详情
# --------------------------------------------------------------------------- #
async def _load_command(db: Any, node_id: str, command_id: str) -> dict[str, Any]:
    """按「路径 + 节点归属」取命令行；不属于该节点与不存在都回 404。

    查询没有副作用：不解密、不回显正文、不触发执行或重试（契约 :1724）。
    """
    row = await _fetch_one(
        db,
        f"SELECT {_COMMAND_COLUMNS} FROM dfc_node_command WHERE command_id = %s AND node_id = %s",
        (command_id, node_id),
    )
    if row is None:
        raise ApiError("node.command_not_found", f"节点 {node_id} 下没有这个命令")
    return row


async def get_command(
    db: Any, user: dict[str, Any] | None, node_id: str, command_id: str
) -> dict[str, Any]:
    """单条命令台账（契约 :1724）。

    结果细节与最终审计按既有权限另查（审计入口），这里只给台账字段；
    不返回命令正文或完整输出。
    """
    operation_service.assert_ops_read(user)
    await node_service.load_node(db, node_id)
    return _detail(await _load_command(db, node_id, command_id))


# --------------------------------------------------------------------------- #
# 台账推进（执行器回写；本模块不执行远端命令）
# --------------------------------------------------------------------------- #
def _assert_transition(current: str, target: str, command_id: str) -> None:
    allowed = TRANSITIONS.get(target, ())
    if current in allowed:
        return
    raise _conflict(
        f"命令 {command_id} 不能从 {current} 变成 {target}"
        + ("；它已经是终态，不重复记录" if current in TERMINAL_STATES else "")
        + "，请按 command_id 与版本号对账原命令"
    )


async def _cas(
    conn: Any,
    command_id: str,
    *,
    expected_revision: int,
    target: str,
    assignments: str,
    extra: Sequence[Any],
) -> dict[str, Any]:
    """状态 CAS：`WHERE command_id = %s AND revision = %s`，revision 单调 +1。"""
    now = timeutil.utcnow()
    row = await _fetch_one(
        conn,
        "UPDATE dfc_node_command SET state = %s, revision = revision + 1, updated_at = %s"
        + (", " + assignments if assignments else "")
        + " WHERE command_id = %s AND revision = %s"
        f" RETURNING {_COMMAND_COLUMNS}",
        (target, now, *extra, command_id, expected_revision),
    )
    if row is None:
        raise _conflict(
            f"命令 {command_id} 的版本号已经不是 {expected_revision}（期间被推进过），"
            "本次回写未生效；请按 command_id 与版本号对账原命令，不要重新执行"
        )
    return row


async def _lock_command(conn: Any, command_id: str) -> dict[str, Any]:
    row = await _fetch_one(
        conn,
        f"SELECT {_COMMAND_COLUMNS} FROM dfc_node_command WHERE command_id = %s FOR UPDATE",
        (command_id,),
    )
    if row is None:
        raise ApiError("node.command_not_found", f"没有命令 {command_id}")
    return row


async def mark_running(
    conn: Any,
    command_id: str,
    *,
    expected_revision: int,
) -> dict[str, Any]:
    """accepted → running（执行器开始执行时回写）。

    台账只记状态、revision、时间（契约 :1726）；running 不产生完成审计——
    契约只要求受理审计与完成审计两次追加。
    """
    row = await _lock_command(conn, command_id)
    if (_int_or_none(row.get("revision")) or 1) != expected_revision:
        raise _conflict(
            f"命令 {command_id} 的版本号已经不是 {expected_revision}（期间被推进过）；"
            "请按 command_id 与版本号对账原命令，不要重新执行"
        )
    _assert_transition(_text(row.get("state")), "running", command_id)
    started_at = timeutil.utcnow()
    return await _cas(
        conn,
        command_id,
        expected_revision=expected_revision,
        target="running",
        assignments="started_at = COALESCE(started_at, %s)",
        extra=(started_at,),
    )


async def finish_command(
    conn: Any,
    command_id: str,
    *,
    expected_revision: int,
    state: str,
    exit_status: str | None = None,
    safe_error_code: str | None = None,
    result_preview: Any = None,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """running → succeeded|failed|unknown，连同完成审计在同一 PG 事务提交。

    契约 :1726 的三条硬约束：
    - 状态 CAS 与完成审计同事务：CAS 没成功就不写审计，审计写过就一定有状态；
    - 完成审计只记退出状态、安全错误码和 ≤4096 字节脱敏预览，**不存完整
      标准输出/错误输出**；
    - 超时、断连、效果不明一律传 `state="unknown"`（待核实，不是失败），
      不自动重试：调用方只能按 command_id/revision 对账原命令。
    """
    if state not in TERMINAL_STATES:
        raise _invalid("命令终态只能是 " + " / ".join(TERMINAL_STATES) + " 之一")
    row = await _lock_command(conn, command_id)
    if (_int_or_none(row.get("revision")) or 1) != expected_revision:
        raise _conflict(
            f"命令 {command_id} 的版本号已经不是 {expected_revision}（期间被推进过）；"
            "请按 command_id 与版本号对账原命令，不要重新执行"
        )
    _assert_transition(_text(row.get("state")), state, command_id)

    preview = redact_preview(result_preview)
    finished_at = timeutil.utcnow()
    updated = await _cas(
        conn,
        command_id,
        expected_revision=expected_revision,
        target=state,
        assignments=(
            "finished_at = %s, exit_status = %s, safe_error_code = %s, result_preview = %s"
        ),
        extra=(finished_at, exit_status, safe_error_code, preview),
    )

    node_id = _text(updated.get("node_id"))
    head = (
        f"{node_id} command={command_id} state={state}"
        f" exit_status={_text(exit_status) or '(无)'}"
        f" safe_error_code={_text(safe_error_code) or '(无)'}"
    )
    # 预览 ≤4096 字节，是这份审计里唯一可能较长的部分；正文不在这里重复写。
    target = head + (PREVIEW_MARKER + preview if preview else "")
    await audit_service.record_for(
        db=None,
        user=user,
        action="节点命令完成",
        target=target,
        ip=ip or "",
        conn=conn,
        target_kind="node_command",
        target_id=command_id,
        before_revision=expected_revision,
        after_revision=expected_revision + 1,
        masked_summary=(
            f"结果={state}；退出状态={_text(exit_status) or '(无)'}；"
            f"安全错误码={_text(safe_error_code) or '(无)'}；"
            f"预览={len(preview.encode('utf-8')) if preview else 0} 字节（已脱敏）"
        ),
    )
    return updated
