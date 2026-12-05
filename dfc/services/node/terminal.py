"""交互终端会话（契约 §9.13.2 / 架构 §A.1.6.2，差异项 D-234）。

这是「节点远程能力三条路径」里的第三条、也是**唯一**一条允许交互输入的路径：

1. 生命周期操作 —— `dfc/services/node/operations.py`（固定 kind、幂等、有 drain）；
2. 单次受管命令 —— `dfc/services/node/command.py`（完整命令正文入审计）；
3. **交互终端（本模块）** —— `dfc-api` 的独立会话子系统经 AsyncSSH 直连已登记节点、
   分配 PTY，不复用 `/api/v1/ws`（那是通知推送）、不建 operation、不触发 drain，
   也**不经过 `dfc-worker`**。

与本模块相关的硬约束，逐条落在代码里：

- **只有超级用户**：`node.operate` 之后还叠加 `assert_super`（契约里 `node.operate` 的
  权限列是 `S`）。别的角色能读节点不等于能开终端 —— 读权限在任何一帧都不放行。
- **目标不接受覆盖**：地址/端口/操作系统账户/凭据/known_hosts 全部来自 `dfc_node`
  登记行与部署配置（`DFC_KNOWN_HOSTS`），请求只带节点 id。因此这里**没有**任何
  host / username / password / cwd / command 参数。
- **host key 必须校验**：只认预置 `known_hosts` 文件，缺文件或条目不符一律拒绝；
  不提供「首次连接自动信任」，也不接受调用方传 known_hosts。
- **先审计后转发**：每个输入帧先把「原始 UTF-8 字节」的长度与 sha256 写进
  `dfc_audit`（不落明文、不落正文），`Database.execute` 提交返回后才 `write` 到通道。
  审计写不进去 → 本帧不转发并立刻关闭会话。
- **fail closed**：认证/权限/节点身份/会话有效期/审计任一失效立即关闭，不重连、不重放
  （帧序号必须严格递增）。
- **输出只转发**：终端输出永不落库、不进审计、不写日志；本模块只把它交给 `send`。
- **不宣称隔离**：审计只提供追溯。终端是节点操作系统账户的 shell，没有沙箱语义。

预算（`DFC_NODE_TERMINAL_*`）**全部必填**，缺失或越界一律 503 `common.not_ready`；
契约明写「不提供无界默认」，所以这里不设兜底常数。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import codecs
import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.common.ids import new_id
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm as perm_service
from dfc.services.node import credentials as credential_service
from dfc.services.node import node as node_service
from dfc.services.workspace import scope as scope_service

log = logging.getLogger(__name__)

#: 独立 WS 端点模板（契约 :694）。**不是** `/api/v1/ws`。
WS_PATH = "/api/v1/node-terminal/{session_id}"

#: 会话 id 前缀；`new_id("term", 24)` → `term` + 12 位十六进制。
SESSION_ID_PREFIX = "term"

#: host key 的部署期来源，与 `dfc/cli/node_agent.py:195`、`node_upload.py:41` 同名同义。
KNOWN_HOSTS_ENV = "DFC_KNOWN_HOSTS"

#: 预算键（部署与运维 §3.1 的 `DFC_<域>_<键>` 命名，与 `DFC_NODE_UPLOAD_*` 同族）。
SESSION_SECONDS_ENV = "DFC_NODE_TERMINAL_SESSION_SECONDS"
MAX_FRAMES_ENV = "DFC_NODE_TERMINAL_MAX_FRAMES"
MAX_FRAME_BYTES_ENV = "DFC_NODE_TERMINAL_MAX_FRAME_BYTES"
MAX_INFLIGHT_ENV = "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES"
OUTPUT_CHUNK_ENV = "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES"
MAX_SESSIONS_ENV = "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE"

#: 审计动作名（人读）；结构化快照里的 `kind` 是机器读的。
ACTION_INPUT = "终端输入"
ACTION_OPEN = "打开节点交互终端"
ACTION_CLOSE = "关闭节点交互终端"
SUMMARY_KIND_INPUT = "node_terminal_input"

#: 对外必须同时说出口的那句话（约束⑩）：审计≠隔离。
ISOLATION_NOTICE = (
    "审计只提供追溯，不构成本次终端的隔离或安全沙箱：终端里的操作会以节点操作系统账户的权限直接生效，"
    "可以影响同一台机器上的 worker / NATS 与数据。"
)

# ---- 关闭原因（WS 关闭帧 `reason` 只给短文案，不带错误码） ------------------ #
#: 契约 §9.13.2 要求关闭帧给「关闭原因」，而关闭帧不是 HTTP 响应，没有错误码字段。
#: 这里全部控制在 24 字以内，具体错误码只在 HTTP 受理响应与日志里出现。
REASON_EXPIRED = "会话已过期"
REASON_REVOKED = "权限已撤销"
REASON_AUTH_LOST = "会话认证失效"
REASON_SESSION_GONE = "会话已关闭"
REASON_NODE_GONE = "节点已失效或退役"
REASON_AUDIT_DOWN = "审计不可用"
REASON_BAD_FRAME = "帧格式不合法"
REASON_SEQ = "帧序号不合法"
REASON_TOO_MANY = "输入超出会话预算"
REASON_CLIENT = "客户端关闭"
REASON_HOST_KEY = "主机身份校验失败"
REASON_KNOWN_HOSTS = "缺少 known_hosts"
REASON_CREDENTIAL = "节点凭据不可用"
REASON_CHANNEL = "终端通道不可用"
REASON_BUDGET = "终端预算未配置"

#: 关闭原因的最大字数（契约 :1833 要求「安全错误/关闭原因」，前端按短文案展示）。
REASON_MAX = 24

#: 单帧原帧落审计的上限（服务端）：超出就**不落库、不截断**，按既有预算原因关会话。
#: 客户端单帧本就 ≤ `DFC_NODE_TERMINAL_MAX_FRAME_BYTES`（4000 B 量级），64 KiB
#: 是给「原帧逐字节入列」留的硬上限，防止审计表被超长 blob 拖垮。
MAX_AUDIT_FRAME_BYTES = 64 * 1024


# --------------------------------------------------------------------------- #
# 预算
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Budget:
    """一次终端会话的硬预算；全部来自部署配置，没有代码里的兜底值。"""

    session_seconds: int
    max_frames: int
    max_frame_bytes: int
    max_inflight: int
    output_chunk_bytes: int
    max_sessions: int


#: (预算键, 下限, 上限)。上下限是「防止把预算配成无界」的硬边界，不是建议值：
#: 上限 3600s 保证会话不会变成半永久通道；单帧上限 1 MiB 与契约的文件/请求预算同量级。
_BUDGET_SPEC: tuple[tuple[str, int, int], ...] = (
    (SESSION_SECONDS_ENV, 30, 3600),
    (MAX_FRAMES_ENV, 1, 1_000_000),
    (MAX_FRAME_BYTES_ENV, 1, 1_048_576),
    (MAX_INFLIGHT_ENV, 1, 1024),
    (OUTPUT_CHUNK_ENV, 256, 65_536),
    (MAX_SESSIONS_ENV, 1, 64),
)


def _budget_int(name: str, *, low: int, high: int) -> int:
    raw = config.deploy_env(name)
    if raw is None or not str(raw).strip():
        raise ApiError(
            "common.not_ready",
            f"终端预算 {name} 未配置；交互终端按 fail-closed 拒绝（契约 §9.13.2 不允许无界默认）",
        )
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        raise ApiError(
            "common.not_ready", f"终端预算 {name} 不是整数；交互终端按 fail-closed 拒绝"
        ) from None
    if not low <= value <= high:
        raise ApiError(
            "common.not_ready",
            f"终端预算 {name} 超出允许范围 {low}..{high}；交互终端按 fail-closed 拒绝",
        )
    return value


def budget() -> Budget:
    """读全部终端预算；任一缺失/非法即 503，**不**回退到默认值。"""
    values = {name: _budget_int(name, low=low, high=high) for name, low, high in _BUDGET_SPEC}
    return Budget(
        session_seconds=values[SESSION_SECONDS_ENV],
        max_frames=values[MAX_FRAMES_ENV],
        max_frame_bytes=values[MAX_FRAME_BYTES_ENV],
        max_inflight=values[MAX_INFLIGHT_ENV],
        output_chunk_bytes=values[OUTPUT_CHUNK_ENV],
        max_sessions=values[MAX_SESSIONS_ENV],
    )


def budget_ready() -> bool:
    """预算是否齐备（给健康检查/测试用，不抛异常）。"""
    try:
        budget()
    except ApiError:
        return False
    return True


# --------------------------------------------------------------------------- #
# SQL
# --------------------------------------------------------------------------- #
_INSERT_SQL = (
    "INSERT INTO dfc_node_terminal_session("
    " id, node_id, created_by, state, created_at, expires_at"
    ") VALUES (%s, %s, %s, 'opening', %s, %s)"
    " RETURNING id, node_id, created_by, state, created_at, expires_at"
)

_ACTIVE_SQL = (
    "UPDATE dfc_node_terminal_session SET state='active'"
    " WHERE id = %s AND state = 'opening' AND expires_at > now()"
)

_CLOSE_SQL = (
    "UPDATE dfc_node_terminal_session"
    " SET state = %s, closed_at = now(), close_reason = %s"
    " WHERE id = %s AND state IN ('opening','active')"
)

_ROW_SQL = (
    "SELECT id, node_id, created_by, state, created_at, expires_at, closed_at, close_reason"
    " FROM dfc_node_terminal_session WHERE id = %s"
)

#: 本进程内已 attach 的活动会话；GET 元数据时用它补 `last_acked_seq`。
#: 只存内存、不落库：设计 DDL（架构 §A.1.6.2）没有这一列，重启即归零，
#: 与契约「未确认输入时 last_acked_seq=0」的语义一致。
_LIVE: dict[str, Any] = {}


def live_acked_seq(session_id: str) -> int:
    session = _LIVE.get(str(session_id))
    return int(getattr(session, "last_acked_seq", 0) or 0)


#: 活会话计数：只认「未过期且未关闭」。过期但没来得及关的行不占额度，
#: 否则一次进程崩溃就会把节点的终端额度永久占死。
_OPEN_COUNT_SQL = (
    "SELECT count(*) AS open_sessions FROM dfc_node_terminal_session"
    " WHERE node_id = %s AND state IN ('opening','active') AND expires_at > now()"
)


# --------------------------------------------------------------------------- #
# 通道抽象
# --------------------------------------------------------------------------- #
class TerminalChannel:
    """一条已建立的终端通道（真实现走 AsyncSSH，测试里是替身）。

    只有三件事：写输入字节、改窗口尺寸、关闭。输出由通道通过 `on_output` 回调推上来，
    本模块只负责把它原样交给 `send`。
    """

    async def write(self, data: bytes) -> None:  # pragma: no cover - 协议声明
        raise NotImplementedError

    async def resize(self, cols: int, rows: int) -> None:  # pragma: no cover
        raise NotImplementedError

    async def close(self) -> None:  # pragma: no cover
        raise NotImplementedError


#: 通道工厂：真实现由本模块提供，测试注入替身（**绝不**为了测试去连真机）。
ChannelFactory = Callable[..., Awaitable[TerminalChannel]]


class _AsyncSSHChannel(TerminalChannel):
    """AsyncSSH 通道：连接 + PTY 进程，输出泵把 stdout 交给 `on_output`。

    `known_hosts` 只接受预置文件路径（`asyncssh` 对文件里没有的 host 一律
    `HostKeyNotVerifiable`）——不传 `known_hosts=None`，那等于信任任何主机。
    """

    def __init__(self, conn: Any, process: Any, pump: "asyncio.Task[None]") -> None:
        self._conn = conn
        self._process = process
        self._pump = pump
        self._closed = False

    async def write(self, data: bytes) -> None:
        if self._closed:
            return
        # `encoding=None` 建出来的进程，stdin 是字节流：逐帧写原始字节，不做换行改写。
        self._process.stdin.write(data)

    async def resize(self, cols: int, rows: int) -> None:
        if self._closed:
            return
        self._process.channel.change_terminal_size(cols, rows)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pump.cancel()
        try:
            self._process.close()
        except Exception:  # pragma: no cover - 关闭阶段的异常不影响会话结论
            pass
        try:
            self._conn.close()
        except Exception:  # pragma: no cover
            pass


async def asyncssh_channel(
    *,
    node_row: dict[str, Any],
    username: str,
    password: str,
    known_hosts: str,
    on_output: Callable[[bytes], Awaitable[None]],
    geometry: tuple[int, int] = (80, 24),
    budget: Budget | None = None,
) -> TerminalChannel:
    """真通道：AsyncSSH 直连登记节点并分配 PTY。

    没有 `asyncssh`、目标不可达、认证失败、host key 不在 known_hosts 里，全部向上抛
    异常由调用方折成 fail-closed 关闭（不降级、不重试）。
    """
    import asyncssh  # 延迟导入：没装 asyncssh 的环境仍可加载本模块并 fail closed

    host = str(node_row.get("ip") or "").strip()
    port = int(node_row.get("ssh_port") or 22)
    conn = await asyncssh.connect(
        host,
        port=port,
        username=username,
        password=password,
        known_hosts=known_hosts,
        login_timeout=15,
        # 明确关掉 agent/密钥链路：凭据只来自登记行的密文，不接受本机 ~/.ssh 里的身份。
        agent_path=None,
        client_keys=None,
        preferred_auth="password",
    )
    try:
        process = await conn.create_process(
            term_type="xterm-256color",
            term_size=geometry,
            encoding=None,
        )
    except Exception:
        conn.close()
        raise

    # 每次读多少字节由部署预算决定（缺失时 budget() 已经 fail closed，这里是兜底默认）。
    chunk_size = budget.output_chunk_bytes if budget is not None else 65_536

    async def pump() -> None:
        """把 stdout 的字节原样推给会话；读到 EOF 即结束（不重连）。"""
        try:
            while True:
                chunk = await process.stdout.read(chunk_size)
                if not chunk:
                    break
                await on_output(chunk)
        except asyncio.CancelledError:  # pragma: no cover - 正常取消路径
            raise
        except Exception:  # pragma: no cover - 读失败等价于通道中断
            return

    task = asyncio.ensure_future(pump())
    return _AsyncSSHChannel(conn, process, task)


# --------------------------------------------------------------------------- #
# 对外：HTTP 受理
# --------------------------------------------------------------------------- #
def _platform_of(node_row: dict[str, Any]) -> str:
    return str(node_row.get("os") or "").strip().lower()


def _ts_text(value: Any) -> str:
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value or "")


async def create_session(
    db: Any,
    user: dict[str, Any],
    node_id: str,
    *,
    ip: str | None = None,
    audit: Any = None,
) -> dict[str, Any]:
    """POST /nodes/{id}/terminal-sessions：登记一个短时会话并返回 WS 地址。

    这里**不**连接目标：连接发生在 WS 首帧认证之后（契约 :694「首帧绑定会话」）。
    这样「创建一个没人用的会话」不会在目标机上留一个空 shell。

    拒绝顺序即错误语义：预算缺失(503) → 权限(403) → 节点(404) → 平台(400)
    → 凭据/额度(409)。
    """
    limits = budget()
    # `node.operate` 的权限列是 `S`：动作权限 + 仍是 super，两者都不能少。
    perm_service.assert_can(user, "node", "node.operate", "maintenance")
    scope_service.assert_super(user)

    node_row = await node_service.load_alive_node(db, node_id)
    if _platform_of(node_row) != "linux":
        raise ApiError("node.platform_unsupported", "交互终端只支持 Linux 节点")
    if not (node_row.get("os_username_cipher") and node_row.get("os_password_cipher")):
        raise ApiError(
            "node.control_conflict",
            "节点没有可用的操作系统凭据，无法建立交互终端（请在节点登记或改密时补齐）",
        )

    open_sessions = await scope_service.value(db, _OPEN_COUNT_SQL, (node_id,))
    if int(open_sessions or 0) >= limits.max_sessions:
        raise ApiError(
            "node.control_conflict",
            f"该节点已有 {int(open_sessions or 0)} 个未结束的交互终端会话，达到部署预算上限",
        )

    created_at = timeutil.utcnow()
    expires_at = created_at + timedelta(seconds=limits.session_seconds)
    session_id = new_id(SESSION_ID_PREFIX, 24)
    row = await scope_service.row(
        db,
        _INSERT_SQL,
        (session_id, node_id, str((user or {}).get("id") or ""), created_at, expires_at),
    ) or {}

    writer = audit if audit is not None else audit_service
    try:
        await writer.record_for(
            db,
            user,
            ACTION_OPEN,
            f"节点 {node_id}",
            ip=ip or "",
            target_kind="node",
            target_id=node_id,
            change_summary={
                "kind": "node_terminal_session",
                "node_id": node_id,
                "session_id": session_id,
                "state": str(row.get("state") or ""),
                "expires_at": _ts_text(row.get("expires_at") or expires_at),
            },
        )
    except Exception:
        # 会话登记了却审计不下来：撤销登记，按 fail closed 拒绝（不留无审计的会话）。
        await _drop_session(db, session_id)
        raise ApiError(
            "common.not_ready", "审计不可写，已按 fail-closed 拒绝创建交互终端会话"
        ) from None

    return {
        "session_id": session_id,
        "node_id": node_id,
        "state": str(row.get("state") or "opening"),
        "created_at": _ts_text(row.get("created_at") or created_at),
        "expires_at": _ts_text(row.get("expires_at") or expires_at),
        "ws_path": WS_PATH.format(session_id=session_id),
        "transport": "asyncssh-pty",
        "audit_is_not_isolation": True,
        "notice": ISOLATION_NOTICE,
    }


async def _drop_session(db: Any, session_id: str) -> None:
    try:
        await db.execute("DELETE FROM dfc_node_terminal_session WHERE id = %s", (session_id,))
    except Exception:  # pragma: no cover - 清理失败只能记日志，不能盖住原始错误
        log.warning("node_terminal_session_drop_failed session=%s", session_id)


async def load_session(
    db: Any, session_id: str, *, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """按 session_id 取会话行；不存在与不匹配同样按 404（不泄露「有但你没权限」）。"""
    row = await scope_service.row(db, _ROW_SQL, (session_id,))
    if row is None:
        raise ApiError("node.not_found", f"终端会话 {session_id} 不存在或已过期")
    if user is not None and str(row.get("created_by") or "") != str((user or {}).get("id") or ""):
        raise ApiError("node.not_found", f"终端会话 {session_id} 不存在或已过期")
    return row


# --------------------------------------------------------------------------- #
# 对外：会话实体
# --------------------------------------------------------------------------- #
async def session_metadata(db: Any, node_id: str, session_id: str) -> dict[str, Any]:
    """GET /nodes/{id}/terminal-sessions/{session_id}：纯元数据只读（契约 :1816）。

    只读登记行：不 attach、不探测、不修复，不返回输入/输出。会话不存在、不属该
    节点、或已不可见，统一 404 `node.not_found`（不泄露「有但你没权限」）。
    设计 DDL（架构 §A.1.6.2）没有 `close_code` / `last_acked_seq` 列，`close_code`
    只来自 WS closed 帧（正常为 null）；`last_acked_seq` 取本进程内活动会话的
    内存值，没有活动会话时按「未确认输入」返回 0。
    """
    row = await load_session(db, session_id)
    if str(row.get("node_id") or "") != str(node_id):
        raise ApiError("node.not_found", f"终端会话 {session_id} 不存在或已过期")
    closed_at = row.get("closed_at")
    close_reason = row.get("close_reason")
    return {
        "session_id": str(row.get("id") or ""),
        "node_id": str(row.get("node_id") or ""),
        "created_by": str(row.get("created_by") or ""),
        "state": str(row.get("state") or ""),
        "created_at": _ts_text(row.get("created_at")),
        "expires_at": _ts_text(row.get("expires_at")),
        "closed_at": _ts_text(closed_at) if closed_at is not None else None,
        "close_code": None,
        "close_reason": str(close_reason) if close_reason is not None else None,
        "last_acked_seq": live_acked_seq(session_id),
    }


def _short(reason: str) -> str:
    """关闭原因统一截到 `REASON_MAX`：长原因进日志，短原因给客户端。"""
    text = str(reason or "").strip() or REASON_SESSION_GONE
    return text[:REASON_MAX]


def _parse_frame(raw: Any) -> dict[str, Any] | None:
    """帧只接受「带类型的 JSON 对象」；其余一律 None（→ 关闭）。"""
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = bytes(raw).decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    if not isinstance(parsed.get("type"), str):
        return None
    return parsed


def _decode_input(value: Any) -> bytes | None:
    """`data` 是 base64 的原始 UTF-8 字节；解不开或不是合法 UTF-8 一律拒绝。

    不做任何「容错」：契约要求逐帧完整保留原始字节，替换/截断都会让审计与真实输入不符。
    """
    if not isinstance(value, str):
        return None
    try:
        data = base64.b64decode(value.encode("ascii"), validate=True)
    except (binascii.Error, ValueError, UnicodeEncodeError):
        return None
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return data


def remaining_text(decoder: Any) -> str:
    """冲掉增量解码器缓冲里的残字节，返回可直接下发的文本（会话结束专用）。

    不完整的 UTF-8 序列由解码器的 `replace` 策略变成 U+FFFD —— 截断要可见，不要静默丢字。
    解码器已在终态（重复 flush）时返回空串，不抛。
    """
    try:
        return decoder.decode(b"", final=True)
    except Exception:  # pragma: no cover - 解码器已被关闭
        return ""


def _valid_size(value: Any) -> bool:
    """PTY 尺寸：非布尔整数且在 1..1000（契约 §9.13.2 的闭集范围）。"""
    if not isinstance(value, int) or isinstance(value, bool):
        return False
    return 1 <= value <= 1000


class TerminalSession:
    """一个已认证的终端会话：负责帧循环、审计顺序、fail closed 关闭。

    与传输无关：`send` 收到的是要发给客户端的帧（dict），由 handler 序列化；
    `revalidate` 由 handler 提供（重新按 token 解析登录态），本类不碰 token。
    """

    def __init__(
        self,
        *,
        db: Any,
        keyring: Any,
        row: dict[str, Any],
        user: dict[str, Any],
        limits: Budget,
        send: Callable[[dict[str, Any]], Awaitable[None]],
        ip: str | None = None,
        factory: ChannelFactory | None = None,
        audit: Any = None,
        revalidate: Callable[[], Awaitable[dict[str, Any] | None]] | None = None,
    ) -> None:
        self._db = db
        self._keyring = keyring
        self._row = row
        self._user = user
        self._limits = limits
        self._send = send
        self._ip = ip or ""
        self._factory = factory
        self._audit = audit if audit is not None else audit_service
        self._revalidate = revalidate

        self.session_id = str(row.get("id") or "")
        self.node_id = str(row.get("node_id") or "")
        self.operator_id = str(row.get("created_by") or "")
        self.started_at = timeutil.utcnow()
        self.expires_at = row.get("expires_at")

        self.frame_seq = 0
        # `frames` 只计 input（转发成功的帧数）；`client_frames` 计**所有**客户端帧
        # （input/resize/close/非法帧），契约的 `MAX_FRAMES` 按后者算。
        self.frames = 0
        self.client_frames = 0
        self.last_acked_seq = 0
        self.inflight = 0
        self.closed = False
        self.close_reason: str | None = None
        self._channel: TerminalChannel | None = None
        self._send_ok = True
        # 同一会话的帧必须按到达顺序串行处理。`handle_frame` 全程有多个 await
        # （`_still_allowed` 每帧 4-5 次 DB 往返、`_audit_frame` 一次 INSERT、通道
        # write），而 handler 侧是「一帧一个回调任务」（`node_terminal.py` 的
        # `on_message` → `add_callback(_handle_frame)`）。不串行时两帧会在这些
        # await 点交错：`frame_seq` 的读改写会倒退或抢先，导致后一帧先写、前一帧
        # 被判 `REASON_SEQ` 丢弃 —— 输入顺序即语义，重排就是缺陷。
        # 锁只保证顺序：`close()` 不取锁（幂等，且可从锁内触发），各会话各自一把。
        self._gate = asyncio.Lock()
        # 输出解码必须是**会话独立**的增量解码器：SSH 的 chunk 边界会落在多字节
        # UTF-8 字符中间，逐块 `decode(..., "replace")` 会把半个汉字变成 U+FFFD
        # 并丢掉那半个字符；增量解码器把残字节留在自己的缓冲里等下一块。
        self._decoder = codecs.getincrementaldecoder("utf-8")("replace")

    def _flush_output(self) -> str:
        """把解码器缓冲里剩下的字节冲出来（会话结束时用）。

        通道断在半个多字节字符中间时，`_on_output` 会把那半个字符留在缓冲里等下一块；
        会话一结束就再没有下一块了 —— 不冲出来就是**静默丢字**：用户只看到话没说完，
        不知道断在哪个字符上。`final=True` 会把不完整的序列变成 U+FFFD，让截断可见。
        """
        return remaining_text(self._decoder)

    # ---- 生命周期 ------------------------------------------------------- #
    def _expired(self) -> bool:
        expires = self.expires_at
        if not isinstance(expires, datetime):
            return True  # 拿不到有效期 = 不能证明还有效 → fail closed
        return timeutil.utcnow() >= expires

    async def start(self) -> bool:
        """连目标并进入 `active`。失败即 fail closed 关闭并返回 False（不抛给调用方）。"""
        if self.closed:
            return False
        if self._expired():
            await self.close(REASON_EXPIRED)
            return False
        try:
            node_row = await node_service.load_alive_node(self._db, self.node_id)
        except ApiError:
            await self.close(REASON_NODE_GONE)
            return False
        if _platform_of(node_row) != "linux":
            await self.close(REASON_NODE_GONE)
            return False

        known_hosts = (config.deploy_env(KNOWN_HOSTS_ENV) or "").strip()
        if not known_hosts or not os.path.isfile(known_hosts):
            # 与执行器/上传同口径：缺 known_hosts 一律不开通道（不 TOFU）。
            await self.close(REASON_KNOWN_HOSTS)
            return False

        try:
            username, password = credential_service.decrypt_pair(
                node_id=self.node_id,
                username_cipher=str(node_row.get("os_username_cipher") or ""),
                password_cipher=str(node_row.get("os_password_cipher") or ""),
                keyring=self._keyring,
            )
        except Exception:
            # 缺钥、未知密钥版本、密文损坏：一律不可用，绝不回退明文。
            await self.close(REASON_CREDENTIAL)
            return False

        factory = self._factory or asyncssh_channel
        try:
            channel = await factory(
                node_row=node_row,
                username=username,
                password=password,
                known_hosts=known_hosts,
                on_output=self._on_output,
                budget=self._limits,
            )
        except Exception as exc:
            # 只在类型名里判定「是 host key 问题」——错误正文可能含目标地址，不进客户端。
            name = type(exc).__name__
            reason = REASON_HOST_KEY if "HostKey" in name or "hostkey" in name.lower() else REASON_CHANNEL
            log.warning(
                "node_terminal_open_failed session=%s node=%s kind=%s", self.session_id, self.node_id, name
            )
            await self.close(reason, state="failed")
            return False
        finally:
            # 凭据只在内存里活到连接建立为止：不在本对象的属性上留副本。
            password = ""

        self._channel = channel
        await self._db.execute(_ACTIVE_SQL, (self.session_id,))
        return True

    async def _on_output(self, chunk: bytes) -> None:
        """终端输出：原样转发。**不**写库、不写审计、不写日志。

        按契约用会话级增量解码器：跨 chunk 的多字节字符要拼回来，不能因为字符
        边界恰好落在两次 read 之间就丢字节或出现 U+FFFD。
        """
        if self.closed or not chunk:
            return
        text = self._decoder.decode(chunk)
        if not text:
            # 这一块只包含半个字符：残字节留在解码器缓冲里，等下一块一起出。
            return
        await self._emit({"type": "output", "data": text})

    async def _emit(self, frame: dict[str, Any]) -> None:
        if not self._send_ok:
            return
        try:
            await self._send(frame)
        except Exception:
            # 传输侧断了：会话按断线处理（约束⑨：不重连）。
            self._send_ok = False
            await self.close(REASON_CHANNEL)

    # ---- 每帧的复验 ----------------------------------------------------- #
    async def _still_allowed(self) -> str | None:
        """返回 None 表示仍可继续；否则返回关闭原因。

        三件事每帧都查：会话行还在且未关闭（库是事实源）、未过期、登录态与权限还在。
        任一不满足都立刻关闭，不「下次再说」。
        """
        row = await scope_service.row(self._db, _ROW_SQL, (self.session_id,))
        if row is None:
            return REASON_SESSION_GONE
        if str(row.get("state") or "") not in ("opening", "active"):
            return REASON_SESSION_GONE
        expires = row.get("expires_at")
        if not isinstance(expires, datetime) or timeutil.utcnow() >= expires:
            return REASON_EXPIRED
        if str(row.get("created_by") or "") != self.operator_id:
            return REASON_SESSION_GONE

        user = self._user
        if self._revalidate is not None:
            fresh = await self._revalidate()
            if not fresh:
                return REASON_AUTH_LOST
            user = fresh
        try:
            perm_service.assert_can(user, "node", "node.operate", "maintenance")
            scope_service.assert_super(user)
        except ApiError:
            return REASON_REVOKED
        try:
            await node_service.load_alive_node(self._db, self.node_id)
        except ApiError:
            return REASON_NODE_GONE
        self._user = user
        return None

    # ---- 帧处理 --------------------------------------------------------- #
    async def handle_frame(self, raw: Any) -> None:
        """处理一个客户端帧。顺序即安全语义：复验 → 解析 → 审计 → 转发。

        整段（复验 → 解析 → 序号判定 → 审计 → 转发/关闭）都在 `self._gate` 内
        串行执行：同一会话的帧按到达顺序逐帧走完，不会在 `_still_allowed`、
        `_audit_frame` 或通道 write 的 await 点被后一帧插队，因此 `frame_seq`
        的读改写、审计提交与真正写出三者的顺序对每一帧都成立。
        `inflight` 在锁外只做「是否已到并发上限」的判断与一次增减（进锁前 +1、
        出锁后 -1），既不泄漏也不重复递减；锁只串行化顺序，不放宽上限。
        """
        if self.closed:
            return
        if self.inflight >= self._limits.max_inflight:
            await self.close(REASON_TOO_MANY)
            return
        self.inflight += 1
        try:
            async with self._gate:
                if self.closed:
                    # 排队期间会话可能已被（另一帧或断线）关闭，进锁后重判。
                    return
                # 契约：`MAX_FRAMES` 计**所有**客户端帧（input/resize/close/非法帧），
                # 且在解析与排队之前先检界限。计数在锁内做，避免并发帧漏计。
                self.client_frames += 1
                if self.client_frames > self._limits.max_frames:
                    await self.close(REASON_TOO_MANY)
                    return
                reason = await self._still_allowed()
                if reason is not None:
                    await self.close(reason)
                    return
                payload = _parse_frame(raw)
                if payload is None:
                    await self.close(REASON_BAD_FRAME)
                    return
                kind = str(payload.get("type"))
                if kind == "input":
                    await self._frame_input(payload)
                elif kind == "resize":
                    await self._frame_resize(payload)
                elif kind == "close":
                    await self.close(REASON_CLIENT)
                else:
                    await self.close(REASON_BAD_FRAME)
        finally:
            self.inflight -= 1

    async def _frame_input(self, payload: dict[str, Any]) -> None:
        limits = self._limits
        if self.frames + 1 > limits.max_frames:
            await self.close(REASON_TOO_MANY)
            return
        seq = payload.get("seq")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq <= self.frame_seq:
            # 严格递增：重复或倒退的序号就是重放，直接关（约束⑨）。
            await self.close(REASON_SEQ)
            return
        data = _decode_input(payload.get("data"))
        if data is None:
            await self.close(REASON_BAD_FRAME)
            return
        if len(data) > limits.max_frame_bytes:
            await self.close(REASON_TOO_MANY)
            return
        if len(data) > MAX_AUDIT_FRAME_BYTES:
            # 原帧要逐字节进审计，超上限就不能「截断着写」——直接拒绝这一帧。
            await self.close(REASON_TOO_MANY)
            return
        if self._channel is None:
            await self.close(REASON_CHANNEL)
            return

        # **先审计、确认落库，再转发**。`record` 内部走 `Database.execute`（自带事务），
        # 返回即已提交；写不进去就一个字节都不转发。
        try:
            await self._audit_frame(seq, data)
        except Exception as exc:
            log.warning(
                "node_terminal_audit_failed session=%s seq=%s kind=%s",
                self.session_id,
                seq,
                type(exc).__name__,
            )
            await self.close(REASON_AUDIT_DOWN, state="failed")
            return

        self.frame_seq = seq
        self.frames += 1
        try:
            await self._channel.write(data)
        except Exception:
            await self.close(REASON_CHANNEL)
            return
        # 契约 §9.13.2：只有「审计已持久确认 + 这一次 SSH write 成功返回」之后才发
        # ack。ack 丢失/写结果不明一律不重试、不重放（上面的序号严格递增也会把
        # 重放帧拒掉）。
        self.last_acked_seq = seq
        await self._emit({"type": "ack", "seq": seq})
        # 让出一次事件循环：本帧的转发不阻塞后续帧的复验（不是「等审计」——上面已经等了）。
        await asyncio.sleep(0)

    async def _frame_resize(self, payload: dict[str, Any]) -> None:
        """resize：契约形状是 `{"type":"resize","data":{"cols":…,"rows":…}}`。

        为了兼容早前只发扁平 `cols`/`rows` 的客户端，两种形状都收；两种都要求
        非布尔整数且在 1..1000 之间（契约明写范围，0 或超大值一律拒）。
        """
        data = payload.get("data")
        if isinstance(data, dict):
            cols = data.get("cols")
            rows = data.get("rows")
        else:
            cols = payload.get("cols")
            rows = payload.get("rows")
        if not _valid_size(cols) or not _valid_size(rows):
            await self.close(REASON_BAD_FRAME)
            return
        if self._channel is None:
            await self.close(REASON_CHANNEL)
            return
        try:
            await self._channel.resize(cols, rows)
        except Exception:
            await self.close(REASON_CHANNEL)

    async def _audit_frame(self, seq: int, data: bytes) -> None:
        """把一帧输入**逐字节**写进审计的原帧通道（迁移 0091 的 `dfc_audit.input_frame`）。

        `raw_input` 不过脱敏、不截断、不合并（D-15/D-117/D-244 的已裁定例外）；
        `change_summary` 仍只放可检索的元数据（序号/长度/摘要），正文不进 JSON。
        """
        digest = hashlib.sha256(data).hexdigest()
        await self._audit.record_for(
            self._db,
            self._user,
            ACTION_INPUT,
            f"节点 {self.node_id}",
            ip=self._ip,
            target_kind="node",
            target_id=self.node_id,
            masked_summary=f"{ACTION_INPUT}：会话 {self.session_id} 第 {seq} 帧 {len(data)} 字节",
            change_summary={
                "kind": SUMMARY_KIND_INPUT,
                "node_id": self.node_id,
                "session_id": self.session_id,
                "frame_seq": seq,
                "frame_bytes": len(data),
                "frame_sha256": digest,
            },
            raw_input=data,
        )

    # ---- 关闭 ----------------------------------------------------------- #
    async def close(self, reason: str = REASON_SESSION_GONE, *, state: str = "closed") -> None:
        """关闭会话：先断通道（不再转发），再落库，再告知客户端，最后补一条关闭审计。

        幂等：第二次调用直接返回。`state` 只允许 `closed` / `failed`（设计闭集）。
        """
        if self.closed:
            return
        self.closed = True
        _LIVE.pop(self.session_id, None)
        self.close_reason = _short(reason)
        if state not in ("closed", "failed"):
            state = "closed"

        channel, self._channel = self._channel, None
        if channel is not None:
            try:
                await channel.close()
            except Exception:  # pragma: no cover - 关闭阶段异常不影响结论
                pass

        try:
            await self._db.execute(_CLOSE_SQL, (state, self.close_reason, self.session_id))
        except Exception:
            log.warning("node_terminal_close_write_failed session=%s", self.session_id)

        # 通道已断，不会再有下一块输出：把解码器里残留的半个字符冲出来，再发 closed 帧。
        # 放在 closed 之前，前端才有机会把这段尾巴写进终端（closed 之后不再收 output）。
        tail = self._flush_output()
        if tail:
            await self._emit({"type": "output", "data": tail})

        await self._emit(
            {
                "type": "closed",
                # 契约形状是 `data:{state,code,reason,last_acked_seq}`；这里先保留
                # 扁平字段再补齐其余三项（平铺读取的前端还没切，切换由 task-222 做）。
                "reason": self.close_reason,
                "state": state,
                "code": None,
                "last_acked_seq": self.last_acked_seq,
            }
        )

        try:
            await self._audit.record_for(
                self._db,
                self._user,
                ACTION_CLOSE,
                f"节点 {self.node_id}",
                ip=self._ip,
                target_kind="node",
                target_id=self.node_id,
                change_summary={
                    "kind": "node_terminal_session",
                    "node_id": self.node_id,
                    "session_id": self.session_id,
                    "state": state,
                    "close_reason": self.close_reason,
                    "frames": self.frames,
                },
            )
        except Exception:  # pragma: no cover - 关闭审计失败不能盖住关闭结论
            log.warning("node_terminal_close_audit_failed session=%s", self.session_id)


async def attach(
    db: Any,
    *,
    session_id: str,
    user: dict[str, Any],
    keyring: Any,
    send: Callable[[dict[str, Any]], Awaitable[None]],
    ip: str | None = None,
    factory: ChannelFactory | None = None,
    audit: Any = None,
    revalidate: Callable[[], Awaitable[dict[str, Any] | None]] | None = None,
) -> TerminalSession:
    """WS 首帧认证通过后：校验会话归属与状态，返回会话实体（尚未连目标）。

    失败与 HTTP 一样用已登记错误码（`node.not_found` / `node.control_conflict`），
    由 handler 折成关闭帧。
    """
    limits = budget()
    perm_service.assert_can(user, "node", "node.operate", "maintenance")
    scope_service.assert_super(user)
    row = await load_session(db, session_id, user=user)
    if str(row.get("state") or "") not in ("opening", "active"):
        raise ApiError("node.control_conflict", "交互终端会话已关闭")
    expires = row.get("expires_at")
    if not isinstance(expires, datetime) or timeutil.utcnow() >= expires:
        raise ApiError("node.control_conflict", "交互终端会话已过期")
    session = TerminalSession(
        db=db,
        keyring=keyring,
        row=row,
        user=user,
        limits=limits,
        send=send,
        ip=ip,
        factory=factory,
        audit=audit,
        revalidate=revalidate,
    )
    # 只登记本进程内的活动会话，供 `session_metadata` 补 `last_acked_seq`；
    # 关闭时 `close()` 会移除。崩溃重启后自然归零，符合「未确认输入=0」。
    _LIVE[session_id] = session
    return session


__all__ = [
    "ACTION_CLOSE",
    "ACTION_INPUT",
    "ACTION_OPEN",
    "Budget",
    "ISOLATION_NOTICE",
    "KNOWN_HOSTS_ENV",
    "REASON_*",
    "SESSION_ID_PREFIX",
    "TerminalChannel",
    "TerminalSession",
    "WS_PATH",
    "asyncssh_channel",
    "attach",
    "budget",
    "budget_ready",
    "create_session",
    "live_acked_seq",
    "load_session",
    "session_metadata",
]
