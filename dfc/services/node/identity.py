"""节点身份（每节点独立 Bearer token）、内部上报与运维 readiness
（契约 §9.13 / 设计《部署与运维》§15、§A.1.6）。

本模块只做控制面：super 直接签发/撤销节点身份、接收节点主动上报（幂等 + 顺序 +
新 boot 封闭旧 boot）、按角色给出 readiness。契约 `docs/design/接口契约.md:1615`
的口径是「super 直接签发」，**无 enrollment、exchange、CSR、证链上传、rotate 或
pending activate 流程**，本模块不实现这些不存在的流程。

身份模型（定稿口径：普通 HTTPS 服务端 TLS + 每节点独立 Bearer token）：

1. **不要求客户端证书**：`/internal/**` 用 `Authorization: Bearer <token>` 认证；服务端
   只保存 `sha256(token)`（`token_hash`），明文只在首次成功交付的响应里出现一次（字段
   `token_once`，响应带 `Cache-Control: no-store`）。令牌用 `secrets.token_urlsafe(48)`
   （≈384 bit 熵，≥ 契约要求的 256 bit）。不要求节点提交任何公钥材料。
2. **只有 active / revoked**：签发即 `active`；撤销即刻失效（HTTP 401）并封闭该身份的
   上报游标。签发与撤销都递增 `dfc_node.identity_set_revision`。
3. **签发是 CAS**：`expected_identity_set_revision` 必填（缺失/非法 → 400
   `common.bad_param`，与 `dfc_node.identity_set_revision` 不符 → 409
   `identity.version_conflict`，见契约 `docs/design/接口契约.md:1618`）；成功后同事务把
   `dfc_node.identity_set_revision` 加 1。
4. **幂等签发**：`(created_by, issuance_method, issuance_path, issuance_idempotency_key)`
   唯一。并发/重放同一幂等键只会产生一个主体，且**不再返回令牌**（回执带
   `secret_available: false`）。`GET /nodes/{id}/identities?idempotency_key=<原I>`
   回查同一次签发（同 201 形状、`secret_available: false`、不含 `token_once`）。
5. **上报幂等与顺序**：`(node_id, principal, boot_id, report_seq)` 唯一；同 seq 同 hash
   重放原 receipt 且**不推进任何 last_seen**；同 seq 异 hash → 409 `node.report_conflict`；
   seq 回退 → 409 `node.report_out_of_order`；新 boot 封闭旧 boot，旧 boot 不允许复活。
6. **客户端时间不可信**：`received_at` 永远取服务端时钟；`collected_at` 与服务端偏差 > 60s
   时仍确认合法 receipt（防重放游标照常推进），但 `metric_quality=unknown` /
   `quality_reason=clock_skew`，且**不推进** `sampled_at`/`heartbeat_at`/租约、**不初始化配额**。
   节点心跳只由独立通过身份/序列/时间校验的合法心跳消息确认，未知指标报告不能续心跳。
7. **readiness 不执行副作用**：只读现有行（含 `dfc_backup_run`/`dfc_backup_drill` 台账与
   进程内总线快照）；未检查的依赖一律 `unknown`；只报告台账事实，**不声称已达成 RPO/RTO**，
   也不据此宣称单 PG 高可用。
8. **任务事件幂等（D-236 / 迁移 0082）**：`(node_id, event_id)` 唯一，台账在
   `dfc_task_event`。同 id 同载荷重放**原样回吐**首次 202 回执（含原 `event_revision` /
   `received_at`）且不重复任何副作用（`resource_update.prepared` 也不会二次涨 revision 或
   改 `ready_at`）；同 id 异载荷 → 409 `task.event_conflict`。查重发生在 epoch fence 之前：
   重放是「已受理结果的回放」，不该被此后推进的租约代次判成 fencing。摘要只取**客户端
   payload** 的规范化 JSON（键排序 + 紧凑分隔符 + UTF-8 原文）再 sha256，不掺服务器生成字段。

未实现（如实记录，见交付报告）：撤销身份时**没有**关闭该身份的 WebSocket 连接、也**没有**
撤销 NATS 独立主体凭据/ACL —— 本仓库没有 WS 会话表，也没有 NATS 账户/ACL 管理面。
HTTP 侧「撤销即 401」已生效（契约 `docs/design/接口契约.md:1625`：撤销回执含
`isolation_state: pending/confirmed/unknown`，NATS 独立主体授权撤销**实际确认后**才
`confirmed`；因此撤销回执如实回 `isolation_state`，不谎称已确认）。
8. **撤销后的隔离确认与派工门禁**（D-035）：撤销只保证 HTTP 401，不等于数据面（NATS 独立
   主体凭据/ACL）已隔离。因此「已撤销但 `isolation_state <> 'confirmed'`」的身份所在节点
   一律不得接**新任务**——`dispatch.pick_node`/`lease_pending_steps` 与
   `reservation.pick_node_for_stage`/`reserve_stage` 共用本模块
   `isolation_block_sql()` 的同一谓词。`pending`（默认）与 `unknown` 都阻断。
   确认结论的**登记写入路径**是本模块 `confirm_isolation()`（服务层，`evidence` 必填，
   写 `isolation_state='confirmed'` 并落一条「确认节点身份隔离」审计）。D-110 裁决后它有了
   对应端点 `POST /nodes/{id}/identities/{principal_id}/isolation-confirm`（S；I，见
   `dfc/web/handlers/ext/node_identity.py`），不再是「契约没有端点」的自造 URL。

   **隔离回执是一次性固定事实**：迁移 0036 给 `dfc_node_identity` 加了
   `isolation_evidence` / `isolation_confirmed_at` / `isolation_confirmed_by` 三列与
   CHECK `ck_identity_isolation_receipt`（`confirmed` ⟺ `confirmed_at IS NOT NULL`）。
   首次确认把 `evidence` 与 `confirmed_at` **原子固化**进这三列；此后重放逐字段返回该
   固定回执（`replayed=true`），绝不用本次请求的 `evidence` 或撤销时刻 `revoked_at`
   顶替，也不重复写审计。

9. **准备收据事件**：`resource_update.prepared` 是唯一带副作用的事件类型——按契约
   §9.10.3 `:1697` 把目标材料摘要与索引核验落成**候选收据**
   （`resource_update.record_prepared_receipt`），何时 ready 仍由执行的推进器决定，**事件
   本身不推进 ready**。同一 `(node_id, attempt, epoch)` 只认一份准备证明：同证明重放返回
   原收据（不重复写、不动 revision 与 `ready_at`），异证明 → 409 `task.event_conflict`。
   `event_id` 维度不落库（控制面无事件表），差异见 D-235。
"""

from __future__ import annotations

import json
import logging
import re
import secrets
import uuid
from datetime import datetime
from typing import Any, Sequence

from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.jsonx import JsonBodyError, canonical_bytes, canonical_digest, sha256_hex
from dfc.services.auth import audit as audit_service
from dfc.services.node import heartbeat
from dfc.services.node import node as node_service
from dfc.services.node import preflight as preflight_service
from dfc.services.node import preflight_store
from dfc.services.system import backup as backup_service
from dfc.services.system import bus_ingest, bus_snapshot
from dfc.services.system import components as components_service
from dfc.services.system import self_status
from dfc.services.workspace import scope

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# 常量（数值来自契约原文与迁移 0019 的 CHECK）
# --------------------------------------------------------------------------- #
#: 服务端角色 allowlist。节点侧「批准配置」在本仓库没有存储（`dfc_node` 无该列），
#: 因此取值为 allowlist 本身；任何不在其中的角色一律 400 `common.bad_param`。
#:
#: `report` 是节点侧运行日志上送身份（契约 §9.13 `/nodes/{id}/runtime-log-batches`
#: 要求 `allowed_roles=report`）：缺它时 report 组件永远 403「没有运行日志上报角色」，
#: 节点详情「运行日志」页签拿不到真实日志（见 docs/impl/文档与实现差异.md）。
#: 该角色只开运行日志一个端点，不参与维护进度上报（`node_operations.py` 显式只认
#: worker/sampler），因此不属于控制面托管角色的扩权。
SERVER_ROLE_ALLOWLIST = ("worker", "sampler", "report")

#: 上报/心跳/事件的协议版本（契约 §9.13 固定 1）
REPORT_SCHEMA_VERSION = 1

#: 客户端 `collected_at` 允许的服务端偏差（秒），超过即 `clock_skew`
CLOCK_SKEW_SECONDS = 60

#: 机器端点凭据头（定稿口径：普通 HTTPS + 每节点独立 Bearer token，不要客户端证书）
NODE_TOKEN_HEADER = "Authorization"
NODE_TOKEN_SCHEME = "bearer"

#: 可选的身份代次头：只用于「代次不符」这类排障断言，不是认证要素
NODE_KEY_ID_HEADER = "X-Node-Key-Id"

#: 每节点独立令牌的熵：`secrets.token_urlsafe(48)` ≈ 384 bit ≥ 契约要求的 256 bit
IDENTITY_TOKEN_BYTES = 48

#: 身份状态枚举（迁移 0028 的 CHECK：**只有** active / revoked）
IDENTITY_STATES = ("active", "revoked")

#: 隔离/凭据撤销确认状态（契约 §9.13：撤销须取得确认，未知主体隔离且不得接新任务）
ISOLATION_STATES = ("pending", "confirmed", "unknown")

#: 明文令牌字段名：幂等层据此在重放时脱敏并回 `secret_available: false`
IDENTITY_SECRET_FIELD = "token_once"

#: 上报里**不接受**的字段（契约：报告不含任意命令/路径，不能变成远程执行通道）
FORBIDDEN_REPORT_KEYS = (
    "command", "commands", "cmd", "shell", "script", "scripts", "script_path",
    "exec", "executable", "argv", "args", "password", "passwd", "secret", "token",
    "private_key", "sql", "path", "cwd", "env", "environment",
)

#: 收下的上报块（其余顶层字段一律忽略，不因未知字段报错）
REPORT_BLOCKS = ("components", "capacity", "processes", "broker_observations")

#: 任务事件允许的枚举（契约：有限事件枚举）
#: `resource_update.prepared` 是唯一带副作用的类型：它按 §9.10.3 上报准备收据，服务端
#: 核验后才记账（其余类型只做身份 / epoch fence 校验，什么也不落库）。
EVENT_TYPES = (
    "started",
    "progress",
    "warning",
    "recovered",
    "failed",
    "finished",
    "log",
    "resource_update.prepared",
)

#: 准备收据事件类型（契约 §9.10.3 :1697）
PREPARED_EVENT_TYPE = "resource_update.prepared"

#: 事件幂等台账（迁移 0082 / D-236）：主键 `(node_id, event_id)`，存首份回执原文。
#: 节点重发同一 `event_id` 时原样回吐 `response_json`，跨 event_id 才走正常分支。
TASK_EVENT_TABLE = "dfc_task_event"

#: 单个准备收据事件的上限字节数（契约 §9.10.3 :1697「单事件 ≤16 KiB」）。
#: 按 UTF-8 规范化 JSON 计长，超限整份拒绝，不截断、不落半份收据。
PREPARED_RECEIPT_MAX_BYTES = 16 * 1024

#: 单次上报最多携带的进程条数（契约 §9.13 / D-118：256 条，超限**整份样本拒绝**，不截断）
MAX_REPORT_PROCESSES = 256

#: 进程快照的陈旧阈值（秒）。进程新鲜度独立于心跳：读路径按 `process_sampled_at` 判，
#: 超过它就把快照质量记 `unknown` 并回 `processes: null`（读路径见 `node.list_processes`）。
PROCESS_SNAPSHOT_STALE_SECONDS = 180

#: 进程行允许的组件归属（架构 A.1.6 `dfc_node_process.component` 的 CHECK 枚举）。
#: 上报器按角色 `dfc-report / dfc-worker / nats-server / step` 映射成这里的短名。
PROCESS_COMPONENTS = ("report", "worker", "nats", "step")

#: 环境预检结论（契约 :1669、:1712；架构 :1436、:1455）。只回报 Python 版本与必需
#: 依赖的兼容性，**不回报**环境变量、命令行或秘密（这类键由 `_reject_forbidden_keys`
#: 递归拦下，本模块不给它们开口子）。
ENVIRONMENT_STATUSES = ("passed", "failed", "unknown")

#: 未上报 `environment_check` 时的回执原因码：与客户端**显式**报 `unknown` 区分开，
#: 便于运维判断「节点没做预检」还是「预检做了但结论未知」。
ENV_NOT_REPORTED = "not_reported"

#: `environment_check.reason_code` 的形态：有限原因码（进回执与日志，不进客户文案）
ENV_REASON_CODE_MAX = 64

#: 防重标识 nonce 的长度上限与允许字符集（契约 :1669：重试沿用原值、不依赖 HMAC）
NONCE_MAX_LENGTH = 128
NONCE_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")

#: readiness 的备份 SLA 口径（契约 §9.13 写死）
BACKUP_RPO_TARGET_SECONDS = 900
BACKUP_RETENTION_DAYS = 30

#: 总线样本 stale 判据的**默认值**别名（不是判据来源）。
#: 真正生效的值由设置 `bus_sample_interval_sec` 推导：`dfc/services/system/bus_snapshot.py`
#: 的 `stale_seconds()` = `3 × sample_interval_seconds()`（契约 §9.14 /《可观测性》§5.3：默认 10 秒采样 ⇒ 默认 30 秒 stale）。
#: 保留这个别名只为：① 与本文件其它「默认口径」常量（如 `PROCESS_SNAPSHOT_STALE_SECONDS`）样式一致；
#: ② 让不读设置的调用方能拿到「未配置时的兜底秒数」。**任何判定都必须走 `bus_snapshot.stale_seconds()`**，
#: 否则同一份样本会在总线视图与节点自检里各判一套阈值。
BUS_STALE_SECONDS = bus_snapshot.STALE_SECONDS


# --------------------------------------------------------------------------- #
# 适配层：`Database` 与 psycopg `conn` 都能跑同一段 SQL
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


async def _fetch_value(handle: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    row = await _fetch_one(handle, sql, params)
    if row is None:
        return None
    return next(iter(row.values()))


async def _execute(handle: Any, sql: str, params: Sequence[Any] = ()) -> int:
    if hasattr(handle, "execute") and hasattr(handle, "fetch_one"):
        return int(await handle.execute(sql, params) or 0)
    cursor = await handle.execute(sql, params)
    return int(cursor.rowcount or 0)


def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _opt_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _ts_text(value: Any) -> str | None:
    """TIMESTAMPTZ 列 → 响应体文本。

    驱动返回的是 `datetime`，直接塞进响应体会让 `json.dumps` 抛 `TypeError` → 500，
    所以一律走 `timeutil.fmt`（与 `dfc/services/workspace/space.py::_ts_text` 同口径）。
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value)


def _as_aware(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timeutil.TZ)
    return None


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _require_object(payload: Any, name: str = "请求体") -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ApiError("common.bad_json", f"{name}必须是 JSON 对象")
    return payload


def _require_text(payload: dict[str, Any], field: str) -> str:
    value = payload.get(field)
    text = "" if value is None else str(value).strip()
    if not text:
        raise bad_param(field, "不能为空")
    return text


def _require_evidence(payload: dict[str, Any]) -> str:
    """隔离确认证据（必填）。对象/数组按稳定键序序列化成文本，标量取原文本。

    证据最终落 `dfc_node_identity.isolation_evidence`（JSONB）并**一次性固化**，
    所以这里先规范化成字符串：同一份证据无论客户端键序如何，重放比对都是同一份事实。
    dict/list 不能像 `_require_text` 那样 `str(...)`（会得到 Python repr，既不是合法
    JSON 也不稳定），标量也不能落成 `"None"`。
    """
    value = payload.get("evidence")
    if value is None:
        raise bad_param("evidence", "不能为空")
    if isinstance(value, (dict, list)):
        text = json.dumps(value, ensure_ascii=False, sort_keys=True).strip()
    elif isinstance(value, bool):
        raise bad_param("evidence", "必须是文本或 JSON 对象/数组")
    else:
        text = str(value).strip()
    if not text:
        raise bad_param("evidence", "不能为空")
    return text


def _evidence_text(value: Any) -> str | None:
    """`isolation_evidence`（JSONB）回读成响应体文本；NULL 如实返回 None。

    迁移 0036 之前的历史行没有本列（NULL）——**不能**拿 `revoked_at` 或本次请求的
    evidence 顶替，否则回执就不再是「那次确认的固定事实」。
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _reject_forbidden_keys(value: Any, *, depth: int = 0) -> None:
    if depth > 4:
        raise ApiError("common.bad_param", "上报内容嵌套过深")
    if isinstance(value, dict):
        for key, child in value.items():
            if _text(key).strip().lower() in FORBIDDEN_REPORT_KEYS:
                raise ApiError("common.bad_param", f"上报不接受字段 {key}（报告不能携带命令/路径/凭据）")
            _reject_forbidden_keys(child, depth=depth + 1)
    elif isinstance(value, list):
        for child in value:
            _reject_forbidden_keys(child, depth=depth + 1)


# --------------------------------------------------------------------------- #
# 节点身份：Bearer token 签发 / 列举 / 撤销（契约 §9.13）
# --------------------------------------------------------------------------- #
def _identity_token_hash(token: str) -> str:
    """库内只存 sha256(明文)：令牌本身不落库、不写日志、不进 audit。"""
    return sha256_hex(token)


def _bearer_token(header_value: Any) -> str:
    """从 `Authorization` 头取出 Bearer 令牌。

    契约要求 `Bearer <token>`；为兼容手工排障，也接受直接给裸令牌。
    """
    raw = _text(header_value).strip()
    if not raw:
        return ""
    parts = raw.split(None, 1)
    if len(parts) == 2 and parts[0].lower() == NODE_TOKEN_SCHEME:
        return parts[1].strip()
    return raw


def _identity_state(row: dict[str, Any], at: datetime | None = None) -> str:
    """迁移 0028 之后身份只有 `active` / `revoked`；撤销以 `revoked_at` 为准。"""
    del at  # 契约已取消有效期/待激活两态，保留参数只为调用方兼容
    return "revoked" if _as_aware(row.get("revoked_at")) else "active"


def _allowed_roles(row: dict[str, Any]) -> list[str]:
    roles: list[str] = []
    for item in _json_list(row.get("allowed_roles_json")):
        role = _text(item)
        if role and role not in roles:
            roles.append(role)
    return roles


def _key_id(row: dict[str, Any]) -> str:
    """`key_id` 是服务端签发的身份代次标记，落在 `issuance_receipt`（表中无该列）。"""
    return _text(_json_obj(row.get("issuance_receipt")).get("key_id"))


def _isolation_state(row: dict[str, Any]) -> str:
    state = _text(row.get("isolation_state"))
    return state if state in ISOLATION_STATES else "unknown"


async def _load_bindings(
    handle: Any, node_id: str, principal_id: str
) -> list[dict[str, Any]]:
    rows = await _fetch_all(
        handle,
        "SELECT role, principal, revision FROM dfc_node_identity_binding "
        "WHERE node_id = %s AND principal = %s ORDER BY role",
        (node_id, principal_id),
    )
    return [
        {
            "role": _text(item.get("role")),
            "principal_id": _text(item.get("principal")),
            "revision": int(item.get("revision") or 0),
        }
        for item in rows
    ]


def identity_item(
    row: dict[str, Any], *, bindings: Sequence[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """身份的对外形态：**不含**明文令牌，也**不含** `token_hash`。"""
    return {
        "principal_id": _text(row.get("principal")),
        "key_id": _key_id(row),
        "node_id": _text(row.get("node_id")),
        "allowed_roles": _allowed_roles(row),
        "state": _identity_state(row),
        "revision": int(row.get("revision") or 0),
        "created_at": _ts_text(row.get("created_at")),
        "revoked_at": _ts_text(row.get("revoked_at")),
        "replaced_by": _text(row.get("replaced_by")) or None,
        "isolation_state": _isolation_state(row),
        "bindings": list(bindings or []),
    }


def identity_receipt(
    row: dict[str, Any],
    *,
    identity_set_revision: int | None = None,
    token_once: str | None = None,
    secret_available: bool | None = None,
) -> dict[str, Any]:
    """签发回执。`token_once` 只在首次成功交付时出现（其余回执不含秘密）。"""
    stored = _json_obj(row.get("issuance_receipt"))
    payload: dict[str, Any] = {
        "principal_id": _text(row.get("principal")),
        "key_id": _text(stored.get("key_id")),
        "node_id": _text(row.get("node_id")),
        "allowed_roles": _allowed_roles(row),
        "state": _identity_state(row),
        "revision": int(row.get("revision") or 0),
        "identity_set_revision": int(
            identity_set_revision
            if identity_set_revision is not None
            else stored.get("identity_set_revision") or 0
        ),
        "receipt": {
            "receipt_id": _text(stored.get("receipt_id")),
            "issuance_method": _text(stored.get("issuance_method")),
            "issuance_path": _text(stored.get("issuance_path")),
            "issuance_idempotency_key": _text(stored.get("issuance_idempotency_key")),
            "issued_at": _ts_text(stored.get("issued_at")),
            "replaced_principal_id": _text(stored.get("replaced_principal_id")) or None,
        },
    }
    if token_once is not None:
        payload[IDENTITY_SECRET_FIELD] = token_once
    if secret_available is not None:
        payload["secret_available"] = secret_available
    return payload


async def _load_identity(
    handle: Any,
    node_id: str,
    principal_id: str,
    *,
    for_update: bool = False,
) -> dict[str, Any]:
    sql = "SELECT * FROM dfc_node_identity WHERE node_id = %s AND principal = %s"
    if for_update:
        sql += " FOR UPDATE"
    row = await _fetch_one(handle, sql, (node_id, principal_id))
    if row is None:
        raise ApiError("node.not_found", f"节点 {node_id} 下不存在身份 {principal_id}")
    return row


def _normalize_roles(value: Any) -> list[str]:
    """签发身份的 `allowed_roles`：非空数组、限服务端 allowlist、去重保序。"""
    if not isinstance(value, (list, tuple)) or not value:
        raise bad_param("allowed_roles", "必须是非空数组")
    roles: list[str] = []
    for item in value:
        role = _text(item).strip()
        if not role:
            raise bad_param("allowed_roles", "角色不能为空")
        if role not in SERVER_ROLE_ALLOWLIST:
            raise bad_param("allowed_roles", f"角色 {role} 不在服务端允许集内，不能扩权")
        if role not in roles:
            roles.append(role)
    return roles


async def issue_identity(
    conn: Any,
    user: dict[str, Any] | None,
    node_id: str,
    payload: Any,
    *,
    idempotency_key: str,
    issuance_path: str,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /nodes/{id}/identities`（S；I）：签发每节点独立 Bearer token。

    - 令牌 `secrets.token_urlsafe(48)`，只在本次 201 响应出现；库里只有 sha256。
    - `issuance_*` 六列 + `dfc_node_identity_binding` 同事务写入，`identity_set_revision+1`。
    - 同一 `(created_by, issuance_method, issuance_path, idempotency_key)` 并发/重放只产生
      一个主体，且**不再返回令牌**（回执 `secret_available: false`）。
    - 签发是 CAS：`expected_identity_set_revision` 必填（缺失/非法 → 400
      `common.bad_param`，与 `dfc_node.identity_set_revision` 不符 → 409
      `identity.version_conflict`）；成功后同事务把它加 1。
    - 替换旧身份必须显式 `replaces_principal_id`，且旧身份已 revoked、角色不扩权、
      绑定集合与 `expected_bindings` 精确一致。撤销即刻拒 HTTP，因此不再要求
      `isolation_state == confirmed`（契约 `docs/design/接口契约.md:1615` 无 pending
      activate 流程；`isolation_state` 只作台账如实回报）。
    """
    scope.assert_super(user)
    payload = _require_object(payload)
    # 已逻辑删除（D-15，`deleted_at` 非空）的节点不得再签发身份：注册信息已移除，
    # 旧节点只能按原权限读历史，不能拿新令牌重新上报。
    node = await node_service.load_alive_node(conn, node_id, for_update=True)
    roles = _normalize_roles(payload.get("allowed_roles"))

    try:
        import uuid as _uuid

        issuance_key = _uuid.UUID(_text(idempotency_key))
    except (AttributeError, TypeError, ValueError):
        raise bad_param("idempotency_key", "必须是 UUID") from None

    request_sha256 = canonical_digest(payload)
    expected_set = _opt_int(payload.get("expected_identity_set_revision"))
    if expected_set is None:
        raise bad_param(
            "expected_identity_set_revision",
            "必填：签发是 CAS，必须带上最近一次读到的 identity_set_revision",
        )
    scope.require_revision_match(
        expected_set,
        node.get("identity_set_revision"),
        err="identity.version_conflict",
    )

    replaces = _text(payload.get("replaces_principal_id")).strip() or None
    expected_identity_revision = _opt_int(payload.get("expected_identity_revision"))
    expected_bindings = payload.get("expected_bindings")
    replaced_row: dict[str, Any] | None = None
    if replaces:
        replaced_row = await _load_identity(conn, node_id, replaces, for_update=True)
        if _identity_state(replaced_row) != "revoked":
            raise ApiError(
                "identity.version_conflict",
                f"旧身份 {replaces} 尚未撤销，不能作为替换目标",
            )
        # 判据 :1665 / :1678：接管旧主体的绑定之前，旧身份的隔离必须已 **confirmed**。
        # 撤销只让旧令牌立刻失效（HTTP 已拒），但主机上可能还留着它的数据/进程；
        # 未确认隔离就把角色交给新主体，等于让新主体接手一台没清理干净的主机。
        old_isolation = _isolation_state(replaced_row)
        if old_isolation != "confirmed":
            raise ApiError(
                "identity.version_conflict",
                f"旧身份 {replaces} 的隔离尚未确认（当前为 {old_isolation}），"
                "不能作为替换目标；请先完成该主机的隔离确认再接管",
            )
        actual_bindings = await _load_bindings(conn, node_id, replaces)
        if actual_bindings:
            # 契约 :1665：有绑定的接管，版本号与绑定集合必须**完整**给出——
            # 缺任何一个都是「盲接管」，无法证明调用方读到过旧主体的当前状态。
            if expected_identity_revision is None:
                raise bad_param(
                    "expected_identity_revision",
                    "接管已有绑定的身份时必填：请带上你读到的旧身份版本号",
                )
            if expected_bindings is None:
                raise bad_param(
                    "expected_bindings",
                    "接管已有绑定的身份时必填：请带上旧身份当前的绑定集合",
                )
        elif expected_identity_revision is not None or expected_bindings is not None:
            raise bad_param(
                "expected_bindings",
                "旧身份当前没有任何绑定，无需也无法比对版本号与绑定集合，请去掉这两个字段",
            )
        if expected_identity_revision is not None:
            scope.require_revision_match(
                expected_identity_revision,
                replaced_row.get("revision"),
                err="identity.version_conflict",
            )
        old_roles = set(_allowed_roles(replaced_row))
        extra = [role for role in roles if role not in old_roles]
        if extra:
            raise ApiError(
                "identity.version_conflict",
                f"替换不得扩权：角色 {', '.join(sorted(extra))} 不在旧身份的授权集合内",
            )
        if expected_bindings is not None:
            wanted = _json_list(expected_bindings)
            normalized = [
                {
                    "role": _text(_json_obj(item).get("role")),
                    "principal_id": _text(_json_obj(item).get("principal_id")),
                    "revision": _opt_int(_json_obj(item).get("revision")),
                }
                for item in wanted
            ]
            if normalized != [
                {
                    "role": item["role"],
                    "principal_id": item["principal_id"],
                    "revision": item["revision"],
                }
                for item in actual_bindings
            ]:
                raise ApiError(
                    "identity.version_conflict",
                    "expected_bindings 与旧身份当前的绑定集合不精确一致",
                )
    elif expected_identity_revision is not None or expected_bindings is not None:
        # 契约 :1665：没有接管目标时这两个字段禁止出现（它们只对被接管的旧身份有意义）。
        raise bad_param(
            "replaces_principal_id",
            "没有指定要接管的旧身份时，不能带上旧身份的版本号或绑定集合",
        )

    occupied = await _fetch_all(
        conn,
        "SELECT role, principal FROM dfc_node_identity_binding "
        "WHERE node_id = %s AND role = ANY(%s)",
        (node_id, roles),
    )
    for row in occupied:
        holder = _text(row.get("principal"))
        if holder and holder != replaces:
            raise ApiError(
                "identity.version_conflict",
                f"角色 {_text(row.get('role'))} 已绑定到身份 {holder}；"
                "接管该角色必须显式 replaces_principal_id",
            )

    created_at = timeutil.utcnow()
    principal = new_id("idn_")
    key_id = new_id("key_")
    token_once = secrets.token_urlsafe(IDENTITY_TOKEN_BYTES)
    token_hash = _identity_token_hash(token_once)
    receipt_id = new_id("rcpt_")
    next_set_revision = int(node.get("identity_set_revision") or 1) + 1
    stored_receipt = {
        "receipt_id": receipt_id,
        "key_id": key_id,
        "issuance_method": "POST",
        "issuance_path": issuance_path,
        "issuance_idempotency_key": str(issuance_key),
        "issued_at": timeutil.fmt(created_at),
        "identity_set_revision": next_set_revision,
        "replaced_principal_id": replaces,
    }

    inserted = await _fetch_one(
        conn,
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json, "
        "state, isolation_state, created_by, created_at, issuance_method, "
        "issuance_path, issuance_idempotency_key, issuance_request_sha256, issuance_receipt, "
        "revision) VALUES (%s, %s, %s, %s, 'active', 'pending', %s, %s, 'POST', %s, %s, "
        "%s, %s, 1) "
        "ON CONFLICT (created_by, issuance_method, issuance_path, issuance_idempotency_key) "
        "DO NOTHING RETURNING principal",
        (
            principal,
            node_id,
            token_hash,
            Jsonb(roles),
            _text(user.get("id")),
            created_at,
            issuance_path,
            str(issuance_key),
            request_sha256,
            Jsonb(stored_receipt),
        ),
    )

    if inserted is None:
        # 并发/重放：同一幂等键已经有主体。回同一主体，**绝不**再交付令牌。
        existing = await _fetch_one(
            conn,
            "SELECT * FROM dfc_node_identity WHERE created_by = %s AND issuance_method = 'POST' "
            "AND issuance_path = %s AND issuance_idempotency_key = %s",
            (_text(user.get("id")), issuance_path, str(issuance_key)),
        )
        if existing is None:  # pragma: no cover - 唯一冲突后行必然存在
            raise ApiError("idempotency.conflict", "幂等键状态异常，请重新读取后重试")
        if _text(existing.get("issuance_request_sha256")) != request_sha256:
            raise ApiError(
                "idempotency.conflict",
                "同一 Idempotency-Key 的请求体与首次签发不一致",
            )
        fresh = await _fetch_value(
            conn, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", (node_id,)
        )
        return 201, identity_receipt(
            existing,
            identity_set_revision=int(fresh or 1),
            secret_available=False,
        )

    for role in roles:
        await _execute(
            conn,
            "INSERT INTO dfc_node_identity_binding (node_id, role, principal, revision) "
            "VALUES (%s, %s, %s, 1) "
            "ON CONFLICT (node_id, role) DO UPDATE "
            "SET principal = EXCLUDED.principal, revision = dfc_node_identity_binding.revision + 1",
            (node_id, role, principal),
        )
    if replaces:
        await _execute(
            conn,
            "UPDATE dfc_node_identity SET replaced_by = %s, revision = revision + 1 "
            "WHERE principal = %s",
            (principal, replaces),
        )
    await _execute(
        conn,
        "UPDATE dfc_node SET identity_set_revision = identity_set_revision + 1 WHERE id = %s",
        (node_id,),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="签发节点身份",
        target=f"{node_id}（{principal}）",
        ip=ip,
        conn=conn,
    )
    return 201, identity_receipt(
        {
            "principal": principal,
            "node_id": node_id,
            "allowed_roles_json": list(roles),
            "revoked_at": None,
            "revision": 1,
            "issuance_receipt": stored_receipt,
        },
        identity_set_revision=next_set_revision,
        token_once=token_once,
    )


async def identity_receipt_for_key(
    handle: Any,
    user: dict[str, Any] | None,
    node_id: str,
    idempotency_key: str,
    *,
    issuance_path: str,
) -> dict[str, Any]:
    """`GET /nodes/{id}/identities?idempotency_key=...`：回原签发，**不含秘密**。

    返回与首次 201 **同一形状**（契约 `docs/design/接口契约.md:1631` 的回查口径），
    但 `secret_available: false` 且**没有** `token_once`——丢失响应时先查原请求，
    不要重签。

    权限口径（D-185）：本函数**不再**要求超级管理员。回执查询天然按签发人收敛——
    下面 SQL 带 `created_by = 当前登录用户`，审计员查别人签发的键一定落空，走既有的
    `node.not_found`；自己签发的又不可能不是 super（签发本身锁定 `identity.manage`），
    因此不存在越权读。调用方（handler）负责「仅 super / auditor」的角色判定。
    """
    await node_service.load_node(handle, node_id)
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_node_identity WHERE created_by = %s AND issuance_method = 'POST' "
        "AND issuance_path = %s AND issuance_idempotency_key = %s AND node_id = %s",
        (_text(user.get("id")), issuance_path, _text(idempotency_key), node_id),
    )
    if row is None:
        raise ApiError("node.not_found", f"节点 {node_id} 下没有该幂等键对应的身份签发回执")
    fresh = await _fetch_value(
        handle, "SELECT identity_set_revision FROM dfc_node WHERE id = %s", (node_id,)
    )
    return identity_receipt(row, identity_set_revision=int(fresh or 1), secret_available=False)


async def authenticate_node(
    handle: Any,
    node_id: str,
    *,
    token: str | None,
    key_id: str | None = None,
    principal: str | None = None,
) -> dict[str, Any]:
    """`Authorization: Bearer <token>` → 该节点 `state='active'` 的身份行。

    只比对 `dfc_node_identity.token_hash`（库内无明文）；撤销立即失效。失败一律
    401 `auth.required`（契约：撤销后立即拒绝 HTTP），且不区分「令牌不存在」「令牌属于
    别的节点」——不给攻击者做枚举。
    """
    candidate = _bearer_token(token)
    if not candidate:
        raise ApiError(
            "auth.required",
            f"缺少节点身份凭据（请求头 {NODE_TOKEN_HEADER}: Bearer <token>）",
        )
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_node_identity WHERE token_hash = %s",
        (_identity_token_hash(candidate),),
    )
    if row is None:
        raise ApiError("auth.required", "节点身份凭据无效（令牌不存在）")
    if _text(row.get("node_id")) != node_id:
        raise ApiError("auth.required", f"节点身份不属于节点 {node_id}")
    if _identity_state(row) != "active":
        raise ApiError("auth.required", f"节点身份 {node_id} 已撤销，立即拒绝访问")
    # 逻辑删除（D-15）：墓碑行仍留着历史身份，但节点已下线——旧上报不得把它复活
    # （`ck_node_deleted_not_schedulable` 也禁止 `deleted_at` 非空却 online）。
    # 与撤销同口径：401 拒绝，且不区分「已删除」与「凭据无效」，不做节点枚举。
    alive = await _fetch_value(
        handle,
        "SELECT 1 AS alive FROM dfc_node WHERE id = %s AND deleted_at IS NULL",
        (node_id,),
    )
    if alive is None:
        raise ApiError("auth.required", f"节点 {node_id} 已下线，立即拒绝上报")
    if principal and _text(principal) != _text(row.get("principal")):
        raise ApiError("auth.required", "节点身份凭据与声明的 principal_id 不一致")
    if key_id:
        current = _key_id(row)
        if current and _text(key_id).strip() != current:
            raise ApiError("auth.required", "key_id 不是该身份的当前密钥代次")
    return row


async def list_identities(
    handle: Any,
    user: dict[str, Any] | None,
    node_id: str,
    *,
    page: int,
    size: int,
) -> dict[str, Any]:
    """`GET /nodes/{id}/identities`（`identity.read`：super / auditor）：该节点的身份清单（纯读，不含秘密）。

    权限口径（D-185）：契约 `接口契约.md:682`/`:1764` 把本端点定为 `identity.read`
    （出厂 super + auditor，normal 为 none）。矩阵层与路由层都已照此配置，本函数
    因此**不再**叠加 `assert_super`；角色判定由 handler 的 `_assert_identity_read`
    统一负责，写类动作（签发 / 撤销 / 隔离确认）仍锁定 super。
    """
    node = await node_service.load_node(handle, node_id)
    total = int(
        await _fetch_value(
            handle,
            "SELECT count(*) FROM dfc_node_identity WHERE node_id = %s",
            (node_id,),
        )
        or 0
    )
    offset = max(0, (int(page) - 1) * int(size))
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_node_identity WHERE node_id = %s "
        "ORDER BY created_at DESC, principal LIMIT %s OFFSET %s",
        (node_id, int(size), offset),
    )
    bindings = await _fetch_all(
        handle,
        "SELECT role, principal, revision FROM dfc_node_identity_binding "
        "WHERE node_id = %s ORDER BY role",
        (node_id,),
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in bindings:
        grouped.setdefault(_text(item.get("principal")), []).append(
            {
                "role": _text(item.get("role")),
                "principal_id": _text(item.get("principal")),
                "revision": int(item.get("revision") or 0),
            }
        )
    return {
        "node_id": node_id,
        "identity_set_revision": int(node.get("identity_set_revision") or 1),
        "items": [
            identity_item(row, bindings=grouped.get(_text(row.get("principal")), []))
            for row in rows
        ],
        "total": total,
        "page": int(page),
        "size": int(size),
    }


async def revoke_identity(
    conn: Any,
    user: dict[str, Any] | None,
    node_id: str,
    principal_id: str,
    payload: Any,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /nodes/{id}/identities/{principal_id}/revoke`（S；I）。

    撤销 = `state='revoked'` + `revoked_at` + 封闭该身份的上报游标 + `identity_set_revision+1`。
    撤销后该 token 的 HTTP 请求立即 401。重复撤销回原事实（幂等），不重复递增版本。
    """
    scope.assert_super(user)
    payload = _require_object(payload)
    reason = _require_text(payload, "reason")
    row = await _load_identity(conn, node_id, principal_id, for_update=True)
    node = await node_service.load_node(conn, node_id, for_update=True)

    expected = _opt_int(payload.get("expected_identity_revision"))
    if expected is None:
        # 契约 :1667：撤销体是 `{expected_identity_revision, reason}`，版本号必填——
        # 撤销同时封闭上报游标、递增集合版本，是并发敏感的写操作，不能盲撤。
        raise bad_param(
            "expected_identity_revision",
            "撤销要比对版本号：请带上你读到的那个版本号，避免覆盖他人期间做过的改动",
        )
    replaced_by = _text(payload.get("replaced_by")).strip() or None
    if replaced_by:
        target = await _fetch_one(
            conn,
            "SELECT principal FROM dfc_node_identity WHERE node_id = %s AND principal = %s",
            (node_id, replaced_by),
        )
        if target is None:
            raise bad_param("replaced_by", f"节点 {node_id} 下不存在身份 {replaced_by}")

    if _identity_state(row) == "revoked":
        return 200, {
            "principal_id": principal_id,
            "state": "revoked",
            "revoked_at": _ts_text(row.get("revoked_at")),
            "revision": int(row.get("revision") or 0),
            "identity_set_revision": int(node.get("identity_set_revision") or 1),
            "isolation_state": _isolation_state(row),
            "reason": reason,
            "replayed": True,
        }

    # 只有「首次撤销」比对版本号：已撤销的重放必须回原事实（契约 :1667），
    # 而重试方带上来的往往仍是撤销前读到的那个版本号。
    scope.require_revision_match(
        expected, row.get("revision"), err="identity.version_conflict"
    )

    now_utc = timeutil.utcnow()
    new_revision = int(row.get("revision") or 0) + 1
    await _execute(
        conn,
        "UPDATE dfc_node_identity SET state = 'revoked', revoked_at = %s, "
        "replaced_by = COALESCE(%s, replaced_by), revision = %s WHERE principal = %s",
        (now_utc, replaced_by, new_revision, principal_id),
    )
    await _execute(
        conn,
        "UPDATE dfc_node_report_cursor SET closed_at = %s "
        "WHERE node_id = %s AND principal = %s AND closed_at IS NULL",
        (now_utc, node_id, principal_id),
    )
    new_set_revision = int(node.get("identity_set_revision") or 1) + 1
    await _execute(
        conn,
        "UPDATE dfc_node SET identity_set_revision = %s WHERE id = %s",
        (new_set_revision, node_id),
    )
    # 身份撤销与准备授权串行（契约 §9.10.3 :1725）：同一事务内把该候选仍在 preparing
    # 的准备授权置 revoked、其 outbox 指令置 failed。之后同代次的准备事件按授权判权
    # 直接 403 `identity.invalid`，旧代次的收据也不可重新计数（收据计数只认 active 代）。
    from dfc.services.exec import resource_update as resource_update_service

    await resource_update_service.revoke_preparations_for_identity(
        conn,
        node_id=node_id,
        principal_id=principal_id,
        reason=f"identity revoked: {reason}",
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="撤销节点身份",
        target=f"{node_id}（{principal_id}）：{reason}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "principal_id": principal_id,
        "state": "revoked",
        "revoked_at": timeutil.fmt(now_utc),
        "revision": new_revision,
        "identity_set_revision": new_set_revision,
        "isolation_state": _isolation_state(row),
        "reason": reason,
        "replayed": False,
    }


# --------------------------------------------------------------------------- #
# 隔离确认与派工门禁（D-035）
# --------------------------------------------------------------------------- #
#: 派工/预留门禁的**规范谓词**：节点上只要还有「已撤销但隔离未确认」的身份，就不得接
#: 任何新任务（《部署与运维》§1.1「必须取得凭据撤销确认，未知主体隔离且不得接新任务」；
#: 契约 `docs/design/接口契约.md:1637`「pending/unknown 均禁止相关新任务，PG revoked
#: 不等于数据面隔离」）。
#:
#: **必须限定 `state = 'revoked'`**：`issue_identity` 给每个**活跃**身份写的就是
#: `isolation_state = 'pending'`（本模块 INSERT 里显式写死），拿 `isolation_state` 单独
#: 当判据会把所有持有一把有效 token 的在线节点全部挡死。
#:
#: `{node}` 由调用方给出节点表的表达式（`dfc_node.id` 或别名 `n.id`），`{alias}` 是子查询
#: 别名。`dispatch.pick_node` / `dispatch.lease_pending_steps` /
#: `reservation.pick_node_for_stage` / `reservation.reserve_stage` 共用这一份定义。
ISOLATION_BLOCK_PREDICATE = (
    "EXISTS (SELECT 1 FROM dfc_node_identity {alias}"
    " WHERE {alias}.node_id = {node} AND {alias}.state = 'revoked'"
    " AND {alias}.isolation_state <> 'confirmed')"
)


def isolation_block_sql(node_expr: str, *, alias: str = "gi") -> str:
    """渲染门禁谓词，供各派工/预留 SQL 直接拼进 `WHERE`/`SELECT`（单一定义）。"""
    return ISOLATION_BLOCK_PREDICATE.format(node=node_expr, alias=alias)


async def isolation_block_reason(handle: Any, node_id: str) -> str | None:
    """节点被隔离门禁挡下的原因；可以接新任务时返回 `None`。

    形如 `isolation-unconfirmed:<principal>:<pending|unknown>,…`——把「谁、卡在哪个状态」
    带给调用方写日志，便于运维据此登记确认后重试。
    """
    rows = await _fetch_all(
        handle,
        "SELECT principal, isolation_state FROM dfc_node_identity"
        " WHERE node_id = %s AND state = 'revoked' AND isolation_state <> 'confirmed'"
        " ORDER BY principal",
        (node_id,),
    )
    if not rows:
        return None
    detail = ",".join(
        f"{_text(item.get('principal'))}:{_isolation_state(item)}" for item in rows
    )
    return f"isolation-unconfirmed:{detail}"


async def confirm_isolation(
    conn: Any,
    user: dict[str, Any] | None,
    node_id: str,
    principal_id: str,
    payload: Any,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /nodes/{id}/identities/{principal_id}/isolation-confirm`（S；I，D-110）。

    登记「该身份的独立 NATS 主体凭据/ACL 已实际撤销」这一**外部事实**。服务层同时是
    HTTP 处理器（`NodeIdentityIsolationConfirmHandler`）与受控运维脚本/工具调用的入口
    （`user=None` 时审计按匿名运维事实落 `account/name/role` 空串，`isolation_confirmed_by`
    记 NULL）。

    **不越界声称**：本函数不撤销任何 NATS 凭据、不连 NATS、不验证 NATS 侧事实，只登记已
    取得的确认结论；`evidence` 必填（证据来源 / 时间 / 执行人 / 工具回执编号）。

    **一次性固定回执**（D-110 的核心）：首次成功在同一条 UPDATE 里原子写入
    `isolation_state='confirmed'` + `isolation_evidence` + `isolation_confirmed_at=now()` +
    `isolation_confirmed_by`（并递增 `revision`）。此后重放逐字段返回**那次固化的回执**，
    置 `replayed=true`：不读本次入参的 `evidence`、不拿撤销时刻 `revoked_at` 冒充
    `confirmed_at`、不写审计、不改任何列。

    规则：
    - 只接受 `state='revoked'` 的身份；活跃身份不能预先「确认隔离」（400 `common.bad_param`）。
    - `expected_identity_revision` 可选 CAS，不符 409 `identity.version_conflict`。
    - 幂等：已 `confirmed` 再调只回固定回执，不重复写审计。
    - 不动 `dfc_node.identity_set_revision`（身份**集合**没变）。
    - 没有反向「解除隔离」接口：排空解除仍走受控 resume。
    """
    scope.assert_super(user)
    payload = _require_object(payload)
    evidence = _require_evidence(payload)
    row = await _load_identity(conn, node_id, principal_id, for_update=True)
    node = await node_service.load_node(conn, node_id, for_update=True)

    raw_expected = payload.get("expected_identity_revision")
    expected = _opt_int(raw_expected)
    # CAS 值类型写错时必须 400，不能像 `_opt_int` 那样当成「没传」而静默跳过乐观锁：
    # 客户端以为自己在防并发，实际什么都没校验。契约里这个字段是整数版本号。
    if isinstance(raw_expected, bool) or (
        raw_expected not in (None, "") and not isinstance(expected, int)
    ):
        raise bad_param("expected_identity_revision", "必须是整数版本号")
    if expected is not None:
        scope.require_revision_match(
            expected, row.get("revision"), err="identity.version_conflict"
        )

    if _identity_state(row) != "revoked":
        raise bad_param("state", "身份尚未撤销，不能登记隔离确认（须先撤销该身份）")

    set_revision = int(node.get("identity_set_revision") or 1)
    if _isolation_state(row) == "confirmed":
        # 重放：只回**首次确认时固化的回执**。这里刻意不读本次入参的 `evidence`（客户端
        # 换了证据也不能改写历史事实），也不用 `revoked_at` 顶替 `confirmed_at`（撤销时刻
        # 与隔离确认时刻是两个不同的外部事实）。不写审计、不改任何列。
        return 200, {
            "principal_id": principal_id,
            "node_id": node_id,
            "state": "revoked",
            "isolation_state": "confirmed",
            "revision": int(row.get("revision") or 0),
            "identity_set_revision": set_revision,
            "evidence": _evidence_text(row.get("isolation_evidence")),
            "confirmed_at": _ts_text(row.get("isolation_confirmed_at")),
            "confirmed_by": row.get("isolation_confirmed_by"),
            "replayed": True,
        }

    # 首次确认：一条 UPDATE 原子固化回执（state + evidence + confirmed_at + confirmed_by
    # + revision 同生共死）。迁移 0036 的 `ck_identity_isolation_receipt` 要求
    # `confirmed ⟺ confirmed_at IS NOT NULL`，所以四列必须同一条语句写，不能分开提交。
    now_utc = timeutil.utcnow()
    confirmed_by = _text((user or {}).get("account")) or None
    new_revision = int(row.get("revision") or 0) + 1
    await _execute(
        conn,
        "UPDATE dfc_node_identity SET isolation_state = 'confirmed',"
        " isolation_evidence = %s, isolation_confirmed_at = %s,"
        " isolation_confirmed_by = %s, revision = %s"
        " WHERE node_id = %s AND principal = %s AND state = 'revoked'",
        (
            Jsonb(evidence),
            now_utc,
            confirmed_by,
            new_revision,
            node_id,
            principal_id,
        ),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="确认节点身份隔离",
        target=f"{node_id}（{principal_id}）：{evidence}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "principal_id": principal_id,
        "node_id": node_id,
        "state": "revoked",
        "isolation_state": "confirmed",
        "revision": new_revision,
        "identity_set_revision": set_revision,
        "evidence": evidence,
        "confirmed_at": timeutil.fmt(now_utc),
        "confirmed_by": confirmed_by,
        "replayed": False,
    }


# --------------------------------------------------------------------------- #
# 节点主动上报（幂等 + 顺序 + 新 boot 封闭旧 boot）
# --------------------------------------------------------------------------- #
def _report_nonce(payload: dict[str, Any]) -> str:
    """防重标识 `nonce`（契约 :1669：该主体/boot 的 UUIDv4，重试沿用原值）。

    契约写的是 UUIDv4，但仓内唯一客户端 `dfc/cli/reporter.py` 发的是
    `secrets.token_hex(8)`（16 位 hex），而该文件属 task-49 写域、本任务不能改。
    因此这里按 **UUIDv4 兼容** 校验：必须非空、≤128 字符、只含
    `[A-Za-z0-9._-]`；形态是 36 位 UUID 时再加校 version 4。这样既不接受空值、
    空格、换行这类垃圾（防重标识必须可用作游标与日志键），也不会把正在跑的节点打掉。
    """
    text = _text(payload.get("nonce")).strip()
    if not text:
        raise bad_param("nonce", "上报必须带防重标识，重试时沿用同一个值")
    if len(text) > NONCE_MAX_LENGTH:
        raise bad_param("nonce", f"防重标识最多 {NONCE_MAX_LENGTH} 个字符")
    if not NONCE_PATTERN.match(text):
        raise bad_param("nonce", "防重标识只能包含字母、数字、点、下划线和连字符")
    if len(text) == 36 and text.count("-") == 4:
        try:
            parsed = uuid.UUID(text)
        except ValueError as exc:  # 36 位带连字符但不是合法 UUID 文本
            raise bad_param("nonce", "防重标识看起来是 UUID 但并不合法") from exc
        if parsed.version != 4:
            raise bad_param("nonce", "UUID 形态的防重标识必须是 v4")
    return text


def _report_monotonic_ms(payload: dict[str, Any]) -> int | None:
    """自本次启动以来的单调毫秒数（契约 :1669）：可省略，给了必须是非负整数。

    与 `collected_at` 这类**可被客户端改写**的墙钟不同，单调计时用于判断采样间隔是否
    合理，所以不接受 bool、浮点（`12.5` 会被 `int()` 静默截断成 12）或字符串数字，
    也不接受负数。
    """
    raw = payload.get("monotonic_elapsed_ms")
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        raise bad_param("monotonic_elapsed_ms", "单调计时必须是自本次启动以来的非负整数毫秒数")
    return raw


def _environment_check(payload: dict[str, Any]) -> dict[str, Any]:
    """环境预检结论（契约 :1669、:1712）：`{status, reason_code?}` → 内部规范化块。

    返回 `{"status", "reason_code", "reported"}`：

    - `reported=True` 表示客户端**显式**做了预检并给了结论；`failed`/`unknown` 时节点
      必须保持未就绪、不得接任务（架构 :1436、:1455），由 `_advance_node_sample` 落地。
    - `reported=False` 表示旧客户端没带这一块。仓内 `dfc/cli/reporter.py` 属 task-49
      写域，本任务不能改它，所以这里按**未上报 = 不阻断**处理，否则所有在跑的节点会
      因缺字段被永久卡在 pending；客户端补齐后自然变成显式 `passed`。回执里如实回
      `status: unknown` / `reason_code: not_reported`，不谎称预检通过。

    只核 Python 版本与必需依赖：环境变量、命令行、秘密由 `_reject_forbidden_keys`
    递归拦下（`env`/`argv`/`token` 等键一律 400），本函数不再另开口子。

    `status` 不采信客户端自报：一律由 `reason_code` 按契约闭集派生
    （`dfc/services/node/preflight.py`），闭集外或 status/reason 打架降级
    `unknown`/`invalid_result`，绝不把「报 passed」当成通过。
    """
    raw = payload.get("environment_check")
    if raw is not None and not isinstance(raw, dict):
        raise bad_param("environment_check", "必须是对象，形如 {status, reason_code}")
    try:
        return preflight_service.normalize_report(raw)
    except preflight_service.PreflightReportError as exc:
        raise bad_param(exc.field, str(exc)) from exc


def _report_logical_cores(capacity: dict[str, Any]) -> int | None:
    """上报里的主机逻辑核数 → `dfc_node.cpu_logical_cores`（未知返回 None）。

    契约 :1161-1169 与架构 §7.1.1：CPU 已知时配额上限=逻辑核数；CPU 未知时列存 NULL、
    上限按 8。**非法 CPU 报告必须 400**（`common.bad_param`），不能静默落成 0 让
    迁移 0025 的 `ck_node_cpu_logical_cores` 把上报打成 500，也不能当成「未知」蒙过门禁。
    """
    raw = capacity.get("cpu_cores", capacity.get("host_logical_cpus"))
    if raw is None or raw == "":
        return None
    # 必须是 JSON 整数：不接受 bool、不接受 3.5 这种「能 int() 截断」的小数，
    # 也不接受 "8" 这种字符串——契约 §12 要求「非法 CPU 类型/范围」直接 400，
    # 而 int(3.5) == 3、int("8") == 8 会把错误类型的上报静默改成看似合法的核数。
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise bad_param("capacity.cpu_cores", "主机逻辑核数必须是正整数")
    return raw


async def _advance_node_sample(
    conn: Any,
    node_id: str,
    payload: dict[str, Any],
    received_at: datetime,
    *,
    environment: dict[str, Any] | None = None,
) -> None:
    """只在质量可信时推进节点采样列（心跳/采样时间/容量/版本）。

    同时落地契约 :1161-1169 的**首次默认配额初始化**：以
    `quota_source = 'cpu_default' AND quota_revision = 0` 为 CAS 条件，在同一条
    UPDATE（同一事务、同一节点行）里把「主机逻辑核数已知取该正整数，未知取 1」写为默认配额
    并把 `quota_revision` 递增一次。由此：

    - 只初始化一次——修订一旦非 0 即不再命中，后续报告不自动调整配额；
    - 人工 PUT 先提交则来源已变 `manual`、修订已非 0，本 CAS 不命中，报告不覆盖人工值；
    - 报告先提交则客户端手里的旧 `expected_revision` 在 PUT 时必然 409 `node.quota_conflict`；
    - PostgreSQL 的 SET 表达式都读**旧行值**，故 `quota_revision = quota_revision + 1`
      与 CASE 判断条件不会互相干扰，重复执行也不会二次递增。

    合格报告（`metric_quality='good'`，时钟偏移已在 `record_report` 提前返回）还能让
    `lost` 节点恢复：`status IN ('pending','lost')` → `online` 并清 `last_error`；
    `draining` 由停机流程自己管状态，本函数不动它。同一条 UPDATE 内置此语义，
    重复收到合格报告只是把同值再写一次（幂等），不产生状态抖动。

    时钟偏移（`clock_skew`）的上报在 `record_report` 里已提前返回，不会走到这里，
    因此在「不可信/时间非法」时不会初始化配额。

    **心跳策略快照**（架构 :3696「建立在线周期时原子写入完整快照」，:1054-1063
    「现存周期沿用原值，设置更新只用于新在线周期」）：这里的 `pending|lost → online`
    就是「建立在线周期」的唯一路径，因此快照也只在这里写 —— 当且仅当节点正处于
    `pending|lost` 且**尚无快照**时，`heartbeat.snapshot_from_settings` 读当前设置冻结
    六键，并与状态转换放在**同一条 UPDATE** 里原子写入（`COALESCE(heartbeat_policy, 新值)`）。
    已在线的节点每一次续心跳都不替换快照，故设置被调小/调大都不会追溯改变已经建立的周期。
    设置缺键或交叉校验不过时 `snapshot_from_settings` 抛 409 `setting.config_not_ready`，
    整个事务回滚：节点**不能上线**（无快照不能上线），绝不静默用默认值顶上。

    **环境预检门禁**（契约 :1669、:1712；架构 :1436、:1455）：`environment` 是
    `_environment_check` 规范化后的块。显式 `failed`/`unknown` 时这里**不建立在线周期**
    （`pending`/`lost` 不转 `online`、不写快照），并把已在线节点降回 `pending` —— 这是
    本模块唯一能落地的「不得分配任务」闸门：`dispatch.pick_node`、
    `dispatch.lease_pending_steps`、`reservation.pick_node_for_stage` 以及租约表写入都要求
    `status='online'`，不碰那三个文件也能立刻停止派工。`reported=False`（旧客户端没带这一块）
    按不阻断处理，理由见 `_environment_check`。采样列（`sampled_at`）照常推进：这份报告在
    序号与时钟上合法、样本可信，只是**未就绪**。`heartbeat_at` 不在这里——§9.13.0
    「普通 reports 永不推进 heartbeat_at 或续租」，节点活着由独立心跳通道证明。
    """
    capacity = _json_obj(payload.get("capacity"))
    components = _json_obj(payload.get("components"))
    version = _text(components.get("worker_version") or components.get("version")) or None
    cpu_logical_cores = _report_logical_cores(capacity)
    env_block = environment or {
        "status": "unknown",
        "reason_code": ENV_NOT_REPORTED,
        "reported": False,
    }
    # 执行器自己探到的结论优先（契约 §2.2）：那是受信解释器 + 源包里那份固定脚本的
    # 输出，节点侧只是转发者。没有落库记录（未迁移/没装过）时才看出现在上报里的块。
    persisted = await preflight_store.load(conn, node_id)
    persisted_status = _text((persisted or {}).get("status"))
    persisted_reason = _text((persisted or {}).get("reason_code"))
    if persisted_status in preflight_service.ENVIRONMENT_STATUSES and persisted_reason:
        env_block = {
            "status": persisted_status,
            "reason_code": persisted_reason,
            "reported": True,
        }
    env_status = _text(env_block.get("status")) or "unknown"
    # 未上报（旧客户端）不阻断；显式 passed 才允许建立/维持在线周期。
    environment_ready = not env_block.get("reported") or env_status == "passed"
    # 存活门禁：已逻辑删除（`deleted_at` 非空）的墓碑节点按 `node.not_found` 拒绝。
    # 这里必须用 `load_alive_node`（node.py）而不是裸查：给墓碑节点续在线周期会绕过
    # 0029 的 `ck_node_deleted_not_schedulable`（deleted → 不得 online），把它留在
    # 「已删除却仍在线可调度」的矛盾状态；入库入口已由 `authenticate_node` 先挡一次，
    # 本处是纵深防御。
    current = await node_service.load_alive_node(conn, node_id)
    establishing = (
        environment_ready
        and _text(current.get("status")) in ("pending", "lost")
        and current.get("heartbeat_policy") is None
    )
    # 只有「建立新在线周期」才读设置冻结快照；已有快照在线续心跳不重算（架构 :1054-1063）。
    policy = await heartbeat.snapshot_from_settings(conn) if establishing else None
    if not establishing and current.get("heartbeat_policy") is None:
        # online 但无快照：迁移 0030 未覆盖的遗留行。不在这里补写（那等于把「无快照」洗白），
        # 按架构 :3696「无快照不可调度」处理：coordinator 不判死、lease 不授租，
        # 恢复要走「受控重新建立在线周期」。只留告警便于运维定位。
        log.warning(
            "节点 %s 处于 %s 但无 heartbeat_policy 快照：不可判失联、不可授租，需受控重新建立在线周期",
            node_id,
            _text(current.get("status")),
        )
    if environment_ready:
        state_sql = (
            "status = CASE WHEN status IN ('pending', 'lost') THEN 'online' ELSE status END, "
            "heartbeat_policy = CASE WHEN status IN ('pending', 'lost') "
            "THEN COALESCE(heartbeat_policy, %s) ELSE heartbeat_policy END, "
        )
        state_params: tuple[Any, ...] = (Jsonb(policy) if policy is not None else None,)
        report_error: str | None = None
    else:
        # 显式 failed/unknown：不建立在线周期，已在线节点降回 pending（见 docstring 门禁段）。
        # 采样列照常推进——报文在序号与时钟上合法，只是这台机器「未就绪」。
        state_sql = (
            "status = CASE WHEN status = 'online' THEN 'pending' ELSE status END, "
            "heartbeat_policy = heartbeat_policy, "
        )
        state_params = ()
        report_error = f"环境预检未通过（{env_status}）：节点保持未就绪，不接任务"
    await _execute(
        conn,
        "UPDATE dfc_node SET "
        + state_sql
        # 时间列单调推进：跨实例并发/乱序上报时较早的 received_at 不得覆盖较晚值
        # （契约 §6 node.report：旧快照不覆盖新状态；PG 的 GREATEST 忽略 NULL）。
        # `heartbeat_at` **不在这里**：§9.13.0「普通 reports 永不推进 heartbeat_at 或续租」，
        # 该列的唯一写入方是独立心跳通道（`heartbeat_ingest.accept_heartbeat`）。
        + "sampled_at = GREATEST(sampled_at, %s), "
        "sample_attempt_at = GREATEST(sample_attempt_at, %s), "
        "cpu_pct = COALESCE(%s, cpu_pct), mem_mb = COALESCE(%s, mem_mb), "
        "cpu_logical_cores = COALESCE(%s, cpu_logical_cores), mem_total_mb = COALESCE(%s, mem_total_mb), "
        "disk_free_mb = COALESCE(%s, disk_free_mb), version = COALESCE(%s, version), "
        "quota = CASE WHEN quota_source = 'cpu_default' AND quota_revision = 0 "
        "THEN COALESCE(%s, 1) ELSE quota END, "
        "quota_revision = CASE WHEN quota_source = 'cpu_default' AND quota_revision = 0 "
        "THEN quota_revision + 1 ELSE quota_revision END, "
        "last_error = %s WHERE id = %s",
        state_params
        + (
            received_at,
            received_at,
            capacity.get("cpu_pct"),
            capacity.get("mem_mb"),
            cpu_logical_cores,
            capacity.get("mem_total_mb"),
            capacity.get("disk_free_mb"),
            version,
            cpu_logical_cores,
            report_error,
            node_id,
        ),
    )


class ProcessSampleInvalid(ValueError):
    """进程快照不合法或超限：整份样本拒绝（不截断、不部分成功）。"""


def _opt_number(value: Any) -> float | None:
    """数字字段（cpu/mem）：只接受真数字，拒绝 bool 与字符串（字符串数字也算「字段无效」）。"""
    if value is None or isinstance(value, (bool, str, bytes)):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _uptime_seconds(value: Any) -> int | None:
    """`uptime_s`：秒是整数；`3.0` 这种整值浮点放过，`1.5` 这种带小数的按字段无效处理。"""
    if value is None or isinstance(value, (bool, str, bytes)):
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    if seconds < 0 or seconds != int(seconds):
        return None
    return int(seconds)


def _process_sample_invalid(reason: str, reported: int | None = None) -> dict[str, Any]:
    return {"present": True, "reported": reported, "rows": None, "quality": "unknown", "reason": reason}


def _process_sample(payload: dict[str, Any]) -> dict[str, Any]:
    """校验上报里的进程快照，返回快照状态（进 receipt）与规范化后的行。

    契约（`接口契约.md:1220`、`未决项.md` D-118）：

    1. **省略 `processes` 键** ≠ 空数组：按「未提供」记 `unknown/missing`，不刷新进度快照时间；
    2. 合法的完整 `[]` 才表示「受管范围确实为空」，记 `good`，并把该节点快照原子替换成空；
    3. 超过 `MAX_REPORT_PROCESSES` 条、元素不是 dict、字段非法 → **整份样本拒绝**
       （`quality=unknown` + 具体 reason），不截断、不部分成功、不写任何进程行、不推进采样；
    4. 拒绝不等于清空：旧快照原样保留，只有合格样本才替换。

    返回值里 `rows` 已经规范化成 `dfc_node_process` 的列（pid/component/step_id/execution_id/
    cpu_pct/mem_mb/uptime_s）；`name` 之类只供人读的标签不落库。`component` 只接受
    `PROCESS_COMPONENTS` 里的短名（迁移 0042 的 CHECK 枚举），其余取值整份拒绝。
    """
    if "processes" not in payload or payload.get("processes") is None:
        return {
            "present": False,
            "reported": None,
            "rows": None,
            "quality": "unknown",
            "reason": "missing",
        }
    raw = payload.get("processes")
    if not isinstance(raw, list):
        return _process_sample_invalid("processes_not_list")
    reported = len(raw)
    if reported > MAX_REPORT_PROCESSES:
        return _process_sample_invalid("too_many_processes", reported)

    rows: list[dict[str, Any]] = []
    seen: set[int] = set()
    for item in raw:
        if not isinstance(item, dict):
            return _process_sample_invalid("process_not_object", reported)
        pid_value = item.get("pid")
        pid = _opt_int(pid_value)
        if isinstance(pid_value, bool) or pid is None or pid <= 0:
            return _process_sample_invalid("process_pid_invalid", reported)
        if pid in seen:
            return _process_sample_invalid("process_pid_duplicate", reported)
        seen.add(pid)
        component_value = item.get("component")
        if component_value is None:
            component: str | None = None
        else:
            component = _text(component_value).strip()
            # 组件归属进 CHECK 枚举（迁移 0042）；取值不认识就整份拒绝——
            # 不能把「这是哪类进程」猜成 worker，那等于伪造事实。
            if component not in PROCESS_COMPONENTS:
                return _process_sample_invalid("process_component_invalid", reported)
        row: dict[str, Any] = {
            "pid": pid,
            "component": component,
            "step_id": _text(item.get("step_id")).strip() or None,
            "execution_id": _text(item.get("execution_id")).strip() or None,
        }
        for name in ("cpu_pct", "mem_mb"):
            value = item.get(name)
            if value is None:
                row[name] = None
                continue
            number = _opt_number(value)
            if number is None or number < 0:
                return _process_sample_invalid(f"process_{name}_invalid", reported)
            # 列类型是 INTEGER（0002_node.sql:32-33）：四舍五入成整数，避免小数被静默截断
            row[name] = int(round(number))
        uptime_value = item.get("uptime_s")
        if uptime_value is None:
            row["uptime_s"] = None
        else:
            seconds = _uptime_seconds(uptime_value)
            if seconds is None:
                return _process_sample_invalid("process_uptime_invalid", reported)
            row["uptime_s"] = seconds
        rows.append(row)
    return {"present": True, "reported": reported, "rows": rows, "quality": "good", "reason": None}


async def _store_processes(
    conn: Any, node_id: str, rows: list[dict[str, Any]], received_at: datetime
) -> int:
    """原子替换该节点的进程快照，返回落库条数。

    调用方只在**样本合格**时进来（见 `_process_sample`），所以 `rows == []` 是「受管范围确实
    为空」的合法结论——清空该节点快照；而不是「采集失败」（那种情况整块不写、旧行保留）。
    一个事务内「先删不属于本轮的 pid，再逐条 upsert」，不会出现半份快照。
    """
    if not isinstance(rows, list):
        raise TypeError("rows 必须是已校验的进程行列表")
    pids = [int(row["pid"]) for row in rows]
    if pids:
        await _execute(
            conn,
            "DELETE FROM dfc_node_process WHERE node_id = %s AND NOT (pid = ANY(%s::int[]))",
            (node_id, pids),
        )
    else:
        await _execute(conn, "DELETE FROM dfc_node_process WHERE node_id = %s", (node_id,))
    for row in rows:
        await _execute(
            conn,
            "INSERT INTO dfc_node_process "
            "(node_id, pid, component, step_id, execution_id, cpu_pct, mem_mb, uptime_s, sampled_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (node_id, pid) DO UPDATE SET component = EXCLUDED.component, "
            "step_id = EXCLUDED.step_id, "
            "execution_id = EXCLUDED.execution_id, cpu_pct = EXCLUDED.cpu_pct, "
            "mem_mb = EXCLUDED.mem_mb, uptime_s = EXCLUDED.uptime_s, sampled_at = EXCLUDED.sampled_at",
            (
                node_id,
                row["pid"],
                row.get("component"),
                row["step_id"],
                row["execution_id"],
                row["cpu_pct"],
                row["mem_mb"],
                row["uptime_s"],
                received_at,
            ),
        )
    return len(rows)


async def _set_process_quality(
    conn: Any,
    node_id: str,
    quality: str,
    reason: str | None,
    sampled_at: datetime | None = None,
) -> None:
    """写节点级的「最新一份完整快照」质量（迁移 0042 的三列，成对 CHECK）。

    - `quality='valid'`：与 `_store_processes` 同一事务，`process_sampled_at` 记本次接收时间、
      原因清空。只有合格样本才走这里。
    - `quality='unknown'`：**不动** `process_sampled_at`（那是上一次成功的采样时刻），
      只写原因。省略、超限、字段非法、陈旧都由这条路径表达，绝不把未知改写成「空快照」。
    """
    if quality == "valid":
        # 跨实例并发时后到的合法样本可能带着更早的接收时间：只用 GREATEST 单调推进，
        # 避免旧样本把过程快照的采样时刻回退（契约 §6 `process_sampled_at` 原子替换）。
        await _execute(
            conn,
            "UPDATE dfc_node SET process_quality = 'valid', "
            "process_sampled_at = GREATEST(process_sampled_at, %s), "
            "process_quality_reason = NULL WHERE id = %s",
            (sampled_at, node_id),
        )
        return
    await _execute(
        conn,
        "UPDATE dfc_node SET process_quality = 'unknown', process_quality_reason = %s "
        "WHERE id = %s",
        (reason or "unknown", node_id),
    )


async def _ingest_bus_samples(
    conn: Any,
    node_id: str,
    identity: dict[str, Any],
    report_seq: int,
    observations: Any,
    received_at: datetime,
) -> None:
    """把上报里的 `broker_observations` 交给进程内总线快照（**不落库**）。

    历史表的时代已经过去：`dfc_bus_metric_sample` 已由迁移 0028 删除，总线改为
    「只保留有界实时短窗、不存历史」（《可观测性》§5.4 / 契约 §9.14）。写入实现见
    `dfc/services/system/bus_ingest.py`（那里负责枚举校验、桶对齐、归属纠正），最终只
    `bus_snapshot.remember(...)` 进进程内存，重启即清空。

    口径：
    1. `received_at` 用服务端时钟（本函数已过 clock_skew 提前返回），客户端时间只进
       `observed_at` 字段，不参与桶取整（桶宽 = 当前生效采样节拍）。
    2. 整份样本校验不过 → `BusIngestRejected`，这里**跳过写样本但不否定本次上报**：
       A.1.13 明确观测缺失不得影响业务账，诊断数据坏了不能把节点合法的采样/心跳一起回滚。
       拒绝原因只进受控日志（不含客户数据），上报照常 202。
    3. 其它异常（PG 故障等）不吞：那是平台故障，必须暴露而不是静默丢样本。
    4. 幂等重放（同 seq 同内容）在 `record_report` 已提前返回，走不到这里。
    """
    if observations is None:
        return
    try:
        written = await bus_ingest.ingest_broker_observations_async(
            conn,
            node_id=node_id,
            identity=identity,
            report_seq=report_seq,
            payload=observations,
            received_at=received_at,
        )
    except bus_ingest.BusIngestRejected as exc:
        log.warning(
            "节点 %s 的总线观测被拒绝，整份不落样本（不影响本次上报）：%s（report_seq=%s）",
            node_id,
            exc,
            report_seq,
        )
        return
    if written:
        log.debug("节点 %s 落 %d 条总线样本（report_seq=%s）", node_id, written, report_seq)


async def _reserve_report_cursor(
    conn: Any,
    *,
    node_id: str,
    principal: str,
    boot_id: str,
    report_seq: int,
    payload_sha256: str,
    received_at: datetime,
) -> bool:
    """封闭旧 boot 并为当前 boot 占位一行游标（并发安全），返回本事务是否新建了该行。

    两个实例同时首报同一个 boot 时，`SELECT ... FOR UPDATE` 都拿不到行锁（行还不存在），
    普通 INSERT 会撞主键 `dfc_node_report_cursor_pkey`，把一次完全合法的上报变成 500。
    这里用 `ON CONFLICT (node_id, principal, boot_id) DO NOTHING`：后到的事务会等对方
    提交后放弃插入，调用方重读到的就是对方的行，从而走「重放 200 / 内容不一致 409」路径。

    占位行只在当前事务内可见（未提交），随后由调用方写入 receipt；`boot_id <> %s` 保证
    并发占位时不会把对方刚插入的本 boot 行当成旧 boot 关掉。
    """
    await _execute(
        conn,
        "UPDATE dfc_node_report_cursor SET closed_at = %s "
        "WHERE node_id = %s AND principal = %s AND closed_at IS NULL AND boot_id <> %s",
        (received_at, node_id, principal, boot_id),
    )
    # `ck_node_report_cursor_seq` 要求 `last_report_seq > 0`，所以占位直接写本次的 seq 与摘要
    # （两者在占位时已知）；receipt 由调用方在同一事务里补齐。
    inserted = await _fetch_one(
        conn,
        "INSERT INTO dfc_node_report_cursor"
        " (node_id, principal, boot_id, last_report_seq, last_received_at, payload_sha256, last_receipt)"
        " VALUES (%s, %s, %s, %s, %s, %s, '{}'::jsonb)"
        " ON CONFLICT (node_id, principal, boot_id) DO NOTHING RETURNING 1",
        (node_id, principal, boot_id, report_seq, received_at, payload_sha256),
    )
    return inserted is not None


async def record_report(
    conn: Any,
    node_id: str,
    identity: dict[str, Any],
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /internal/nodes/{id}/reports`（契约 §9.13）。

    202 = 新上报已收；200 = 同 seq 同内容重放（回原 receipt，且不推进任何 last_seen）。
    """
    payload = _require_object(payload)
    _reject_forbidden_keys(payload)
    principal = _text(identity.get("principal"))
    schema_version = _opt_int(payload.get("report_schema_version"))
    if schema_version != REPORT_SCHEMA_VERSION:
        raise bad_param("report_schema_version", f"上报协议版本必须是 {REPORT_SCHEMA_VERSION}")
    boot_id = _require_text(payload, "boot_id")
    report_seq = _opt_int(payload.get("report_seq"))
    if report_seq is None or report_seq <= 0:
        raise bad_param("report_seq", "必须是正整数")
    key_id = _text(payload.get("key_id")).strip()
    if key_id and _key_id(identity) and key_id != _key_id(identity):
        raise ApiError(
            "auth.required", "key_id 不是该身份的当前密钥代次（上报体的 key_id 已过期）"
        )
    nonce = _report_nonce(payload)
    monotonic_elapsed_ms = _report_monotonic_ms(payload)
    environment = _environment_check(payload)

    payload_sha256 = canonical_digest(
        {
            "key_id": _text(payload.get("key_id")),
            "boot_id": boot_id,
            "report_seq": report_seq,
            "nonce": nonce,
            "collected_at": _text(payload.get("collected_at")),
            "monotonic_elapsed_ms": monotonic_elapsed_ms,
            # 环境预检结论也进规范摘要：同 seq 换了结论即内容不一致（409 node.report_conflict），
            # 否则重放判定会把「先前报 failed、现在报 passed」当成同一条报文放过。
            "environment_check": {
                "status": environment["status"],
                "reason_code": environment["reason_code"],
            },
            "components": payload.get("components"),
            "capacity": payload.get("capacity"),
            "processes": payload.get("processes"),
            "broker_observations": payload.get("broker_observations"),
        }
    )

    received_at = timeutil.utcnow()
    cursor = await _fetch_one(
        conn,
        "SELECT * FROM dfc_node_report_cursor WHERE node_id = %s AND principal = %s AND boot_id = %s FOR UPDATE",
        (node_id, principal, boot_id),
    )
    reserved = False
    if cursor is None:
        # 新 boot：先封闭该（node,principal）下仍然打开的旧 boot（旧 boot 不允许复活），
        # 再用 `ON CONFLICT DO NOTHING` 占位本 boot（并发首报时后到者会等对方提交后放弃插入），
        # 然后重读一次按「已存在」路径判定（重放 200 / 冲突 409 / 序号回退 409）。
        reserved = await _reserve_report_cursor(
            conn,
            node_id=node_id,
            principal=principal,
            boot_id=boot_id,
            report_seq=report_seq,
            payload_sha256=payload_sha256,
            received_at=received_at,
        )
        cursor = await _fetch_one(
            conn,
            "SELECT * FROM dfc_node_report_cursor"
            " WHERE node_id = %s AND principal = %s AND boot_id = %s FOR UPDATE",
            (node_id, principal, boot_id),
        )
        if cursor is None:  # 理论上不可达：`ON CONFLICT` 已等到唯一约束的结论
            reserved = True
            await _execute(
                conn,
                "INSERT INTO dfc_node_report_cursor"
                " (node_id, principal, boot_id, last_report_seq, last_received_at,"
                " payload_sha256, last_receipt)"
                " VALUES (%s, %s, %s, %s, %s, %s, '{}'::jsonb)",
                (node_id, principal, boot_id, report_seq, received_at, payload_sha256),
            )
            cursor = await _fetch_one(
                conn,
                "SELECT * FROM dfc_node_report_cursor"
                " WHERE node_id = %s AND principal = %s AND boot_id = %s FOR UPDATE",
                (node_id, principal, boot_id),
            )
    if cursor is not None and cursor.get("closed_at") is not None:
        raise ApiError("node.report_out_of_order", "该 boot 已封闭，旧 boot 不允许复活")

    # `reserved` 为真说明这一行是本事务刚占位的（值已是本次 seq/摘要），不能当成重放。
    if cursor is not None and not reserved:
        last_seq = _opt_int(cursor.get("last_report_seq")) or 0
        if report_seq == last_seq:
            if payload_sha256 == _text(cursor.get("payload_sha256")):
                # 幂等重放：原 receipt 原样返回，**不推进** last_received_at / sampled_at / heartbeat_at。
                return 200, _json_obj(cursor.get("last_receipt"))
            raise ApiError("node.report_conflict", "同一上报序号的内容与已收记录不一致")
        if report_seq < last_seq:
            raise ApiError("node.report_out_of_order", "上报序号不递增")

    collected_at = payload.get("collected_at")
    attempted = timeutil.parse(_text(collected_at)) if _text(collected_at) else None
    skew_seconds: float | None = None
    if attempted is not None:
        skew_seconds = abs((received_at - attempted).total_seconds())
    clock_skew = skew_seconds is not None and skew_seconds > CLOCK_SKEW_SECONDS
    metric_quality = "unknown" if clock_skew else "good"
    quality_reason = "clock_skew" if clock_skew else None

    # 进程快照独立校验（省略 ≠ 空数组；超限/非法整份拒绝，见 `_process_sample`）。
    sample = _process_sample(payload)
    if not clock_skew and sample["present"] and sample["quality"] != "good":
        # 超限或字段非法：整份样本按 invalid 处理，本轮质量记 unknown 并带上具体原因。
        # 不静默截断、不部分成功、不推进采样，也不刷新进程快照的采样时间。
        metric_quality = "unknown"
        quality_reason = sample["reason"]

    process_snapshot: dict[str, Any] = {
        "present": sample["present"],
        "reported": sample["reported"],
        "accepted": sample["quality"] == "good",
        "quality": sample["quality"],
        "reason": sample["reason"],
        "sampled_at": None,
    }
    if clock_skew:
        # 客户端时间不可信：这份快照不能算「本次采样」，也不能刷新任何时间戳。
        process_snapshot.update({"accepted": False, "quality": "unknown", "reason": "clock_skew"})
    elif process_snapshot["accepted"]:
        process_snapshot["sampled_at"] = timeutil.fmt(received_at)

    receipt = {
        "node_id": node_id,
        "principal_id": principal,
        "boot_id": boot_id,
        "report_seq": report_seq,
        "received_at": timeutil.fmt(received_at),
        "accepted": True,
        "metric_quality": metric_quality,
        "quality_reason": quality_reason,
        # 环境预检结论原样回执（契约 :1669）：`reported=False` 时 status 恒 unknown /
        # reason_code=not_reported，让运维一眼分清「没预检」与「预检结论未知」。
        # 不含环境变量、命令行或任何秘密——这些键进不了上报体（`_reject_forbidden_keys`）。
        "environment_check": {
            "status": environment["status"],
            "reason_code": environment["reason_code"],
        },
        # 区分「省略 processes」与「有效空数组」：present=False 表示本轮没有快照（质量 unknown），
        # present=True + reported=0 + accepted=True 才是「受管范围确实为空」。
        "process_snapshot": process_snapshot,
    }

    # 游标行此时一定存在：要么是既有行，要么是本事务刚占位的行（已是本次 seq/摘要）。
    await _execute(
        conn,
        "UPDATE dfc_node_report_cursor SET last_report_seq = %s, last_received_at = %s, "
        "payload_sha256 = %s, last_receipt = %s WHERE node_id = %s AND principal = %s AND boot_id = %s",
        (report_seq, received_at, payload_sha256, Jsonb(receipt), node_id, principal, boot_id),
    )

    # 组件状态必须与「受理报告」同一事务落库（契约 §9.17.4）：重放（200）与冲突（409）
    # 已在上方返回，这里只处理本轮新报告。时钟偏差时也落一条 unknown 证据——旧 alive
    # 不能被继续读成当前事实，且 unknown 证据不推进 last_seen_at。
    await components_service.update_from_report(
        conn,
        node_id=node_id,
        boot_id=boot_id,
        report_seq=report_seq,
        collected_at=collected_at,
        processes=payload.get("processes"),
        received_at=received_at,
    )

    if clock_skew:
        # 只确认合法 receipt + 推进防重放游标，绝不用客户端时间刷新 sampled_at/heartbeat_at/租约。
        return 202, receipt

    # 进程快照的「行 + 三列」必须整体一致：改之前先锁节点行（架构 :1450「在节点行锁内…原子替换」），
    # 否则两个并发上报可能交错出「新行 + 旧质量」或「valid 却带着另一份样本的采样时间」。
    await node_service.load_alive_node(conn, node_id, for_update=True)

    if sample["present"] and sample["quality"] != "good":
        # 进程样本被整份拒绝：不推进节点采样/心跳（不伪造 last_success），不动进程行（旧快照保留），
        # 但质量必须降为 unknown 并写清原因——旧行不能被读成「当前事实」。
        # 上报本身收下了（游标已推进），总线观测仍照常入库。
        await _set_process_quality(conn, node_id, "unknown", sample["reason"])
        await _ingest_bus_samples(
            conn, node_id, identity, report_seq, payload.get("broker_observations"), received_at
        )
        return 202, receipt

    await _advance_node_sample(conn, node_id, payload, received_at, environment=environment)
    if sample["quality"] == "good":
        # 只有合格样本才原子替换快照并盖采样时间；省略 processes 时旧快照与采样时间都保持原样。
        await _store_processes(conn, node_id, sample["rows"], received_at)
        await _set_process_quality(conn, node_id, "valid", None, received_at)
    else:
        # 省略 processes（present=False）：行与 process_sampled_at 都不动，但质量降为 unknown/missing，
        # 「没上报快照」绝不能被读成「上一份快照仍然可信」。
        await _set_process_quality(conn, node_id, "unknown", sample["reason"] or "missing")
    await _ingest_bus_samples(
        conn, node_id, identity, report_seq, payload.get("broker_observations"), received_at
    )
    return 202, receipt


# --------------------------------------------------------------------------- #
# 任务心跳 / 事件（只做身份 + epoch fence 校验；见报告「未验证项」）
# --------------------------------------------------------------------------- #
async def _load_step(conn: Any, execution_id: str, step_id: str) -> dict[str, Any]:
    row = await _fetch_one(
        conn,
        "SELECT execution_id, step_id, status, epoch, attempt, rev FROM dfc_exec_step "
        "WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    if row is None:
        raise ApiError("execution.step_not_found", f"执行 {execution_id} 的步骤 {step_id} 不存在")
    return row


def _check_epoch(payload: dict[str, Any], step: dict[str, Any]) -> int:
    epoch = _opt_int(payload.get("epoch"))
    if epoch is None:
        raise bad_param("epoch", "必须是整数")
    current = _opt_int(step.get("epoch")) or 0
    if epoch < current:
        # 契约 §9.13：旧 epoch 必须 409 `lease.fenced` —— 换租约方要能让旧持有者区分
        # 「自己被 fencing 了」与「别人刚好改了同一行」，前者要自行退出而不是重试。
        raise ApiError("lease.fenced", f"任务租约已推进到 epoch {current}，epoch {epoch} 已被 fencing")
    return epoch


async def record_heartbeat(
    conn: Any,
    node_id: str,
    identity: dict[str, Any],
    task_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /internal/nodes/{id}/tasks/{task}/heartbeat`（契约 §9.13）。"""
    payload = _require_object(payload)
    _reject_forbidden_keys(payload)
    body_task = _text(payload.get("task_id")).strip()
    if body_task and body_task != task_id:
        raise bad_param("task_id", "路径与请求体的 task_id 不一致")
    execution_id = _require_text(payload, "execution_id")
    step_id = _require_text(payload, "step_id")
    boot_id = _require_text(payload, "boot_id")
    _opt_int(payload.get("sequence"))
    step = await _load_step(conn, execution_id, step_id)
    _check_epoch(payload, step)
    received_at = timeutil.utcnow()
    return 202, {
        "accepted": True,
        "received_at": timeutil.fmt(received_at),
        "task_revision": _opt_int(step.get("rev")) or 0,
        "task_id": task_id,
        "execution_id": execution_id,
        "step_id": step_id,
        "boot_id": boot_id,
        "principal_id": _text(identity.get("principal")),
        "node_id": node_id,
    }


def _prepared_event_facts(payload: dict[str, Any]) -> dict[str, Any]:
    """`resource_update.prepared` 事件的形状校验（契约 §9.10.3 :1697）。

    事件载荷只带「目标材料摘要 + 索引核验 + 租约代次」，不带行数与列名：行数/列名由
    服务端按 `dfc_resource_version` 的账目取期望值再逐项比对（见
    `resource_update.record_prepared_receipt`）。超限整份拒绝，不截断、不落半份收据。
    """
    try:
        raw = canonical_bytes(payload)
    except JsonBodyError as exc:
        raise bad_param("payload", str(exc)) from exc
    if len(raw) > PREPARED_RECEIPT_MAX_BYTES:
        raise bad_param(
            "payload",
            f"准备收据事件不能超过 {PREPARED_RECEIPT_MAX_BYTES} 字节，收到 {len(raw)} 字节",
        )
    material = payload.get("material")
    if not isinstance(material, dict):
        raise bad_param(
            "material",
            "准备收据必须给出目标材料摘要（sha256 / size / codec_version / canonical_order_sha256）",
        )
    for field in ("sha256", "size", "codec_version", "canonical_order_sha256"):
        if material.get(field) is None:
            raise bad_param(f"material.{field}", "不能为空")
    indexes = payload.get("indexes")
    if not isinstance(indexes, list) or not indexes:
        raise bad_param("indexes", "必须给出每一个冻结绑定的索引核验记录")
    attempt = _opt_int(payload.get("attempt"))
    # 准备授权域（契约 §9.10.3 :1726）：带 preparation_id 的事件按准备授权判权，
    # 上报者不必持有该步骤唯一的 runtime lease，因此 attempt/epoch 允许缺省。
    preparation_id = _text(payload.get("preparation_id")).strip()
    generation = 0
    if preparation_id:
        generation = _opt_int(payload.get("generation")) or 0
        if generation <= 0:
            raise bad_param("generation", "必须是与准备授权一致的正整数代次")
    elif attempt is None:
        raise bad_param("attempt", "必须是整数")
    return {
        "update_id": _require_text(payload, "update_id"),
        "attempt": attempt,
        "preparation_id": preparation_id,
        "generation": generation,
        "material": material,
        "indexes": indexes,
    }


async def _record_prepared_receipt_event(
    conn: Any,
    node_id: str,
    payload: dict[str, Any],
    execution_id: str,
    step_id: str,
    *,
    principal: str = "",
) -> dict[str, Any]:
    """把 `resource_update.prepared` 事件落成候选收据（只记账，不推进 ready）。

    上报身份取认证主体 `node_id`；载荷里的 `owner` 只用来核对（不一致就是拿别人的
    租约上报，直接 `lease.fenced`）。事件通道本身不推进执行：本函数只调
    `record_prepared_receipt`，不碰 `promote_ready` / `advance_updates`。
    """
    from dfc.services.exec import resource_update as resource_update_service

    facts = _prepared_event_facts(payload)
    owner = _text(payload.get("owner")).strip()
    if owner and owner != node_id:
        raise ApiError(
            "lease.fenced",
            f"准备收据只能由当前候选 {node_id} 上报，请求声明的 owner 是 {owner}",
        )
    material = facts["material"]
    result = await resource_update_service.record_prepared_receipt(
        conn,
        execution_id,
        facts["update_id"],
        step_id,
        worker=node_id,
        manifest_sha256=payload.get("manifest_sha256"),
        material_sha256=material.get("sha256"),
        size_bytes=material.get("size"),
        codec=material.get("codec_version"),
        order_sha256=material.get("canonical_order_sha256"),
        indexes=facts["indexes"],
        owner=node_id,
        owner_instance_id=payload.get("owner_instance_id"),
        lease_id=payload.get("lease_id"),
        attempt=facts["attempt"],
        epoch=_opt_int(payload.get("epoch")),
        preparation_id=facts["preparation_id"] or None,
        generation=facts["generation"] or None,
        worker_boot_id=payload.get("worker_boot_id"),
        principal_id=payload.get("principal_id") or principal,
    )
    stored = result.get("receipt") if isinstance(result, dict) else None
    stored = stored if isinstance(stored, dict) else {}
    return {
        "update_id": facts["update_id"],
        "step_id": step_id,
        "set_manifest_sha256": _text(stored.get("set_manifest_sha256")),
        "index_sha256": _text(stored.get("index_sha256")),
        "ready_at": _text(stored.get("ready_at")),
    }


def _event_payload_digest(payload: dict[str, Any]) -> str:
    """客户端载荷的规范化摘要（D-236）。

    只摘要**客户端送来的 payload**：键排序、紧凑分隔符、`ensure_ascii=False` 保原文，
    再取 sha256 小写十六进制。不掺 `received_at` / `event_revision` / `principal_id` 这类
    服务器生成字段 —— 掺了就每算一次都不一样，幂等形同虚设。也不用 `hash()`（进程随机化）
    或 `repr()`（字段顺序不稳）。
    """
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256_hex(text)


async def _lock_task_event(conn: Any, node_id: str, event_id: str) -> None:
    """按 `(node_id, event_id)` 取事务级咨询锁，把同一事件的重发串行化。

    没有它，两个并发重发会同时「查到无行」再一起 INSERT，撞主键变 500。锁是 xact 级的，
    随 `record_events` 所在事务提交 / 回滚释放；每个请求只取一把锁，无嵌套、无死锁面。
    """
    await _fetch_value(
        conn,
        "SELECT pg_advisory_xact_lock(hashtext(%s))",
        (f"{TASK_EVENT_TABLE}:{node_id}:{event_id}",),
    )


async def _load_task_event(conn: Any, node_id: str, event_id: str) -> dict[str, Any] | None:
    """读已受理过的事件行；没有就是首次上报。"""
    return await _fetch_one(
        conn,
        "SELECT payload_sha256, event_type, response_json FROM dfc_task_event"
        " WHERE node_id = %s AND event_id = %s",
        (node_id, event_id),
    )


async def _store_task_event(
    conn: Any,
    *,
    node_id: str,
    event_id: str,
    task_id: str,
    execution_id: str,
    step_id: str,
    event_type: str,
    payload_sha256: str,
    body: dict[str, Any],
    received_at: datetime,
) -> None:
    """落首份回执。`received_at` 与 body 里的是同一瞬时，重放时不再刷新。"""
    await _execute(
        conn,
        f"INSERT INTO {TASK_EVENT_TABLE}"
        " (node_id, event_id, task_id, execution_id, step_id, event_type,"
        " payload_sha256, response_json, received_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            node_id,
            event_id,
            task_id,
            execution_id,
            step_id,
            event_type,
            payload_sha256,
            Jsonb(body),
            received_at,
        ),
    )


async def record_events(
    conn: Any,
    node_id: str,
    identity: dict[str, Any],
    task_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /internal/nodes/{id}/tasks/{task}/events`（契约 §9.13，有限事件枚举）。

    幂等口径（D-236 / 迁移 0082）：同一 `(node_id, event_id)` 只受理一次 —— 同载荷重发原样
    回吐首次回执（`response_json` 逐字相同、不再执行任何副作用），异载荷 409
    `task.event_conflict`。查重放在 `type` 校验之后、`_load_step` / `_check_epoch` 之前：
    重放是「已受理结果的回放」，不该被此后推进的 epoch 判成 fencing。
    """
    payload = _require_object(payload)
    _reject_forbidden_keys(payload)
    body_task = _text(payload.get("task_id")).strip()
    if body_task and body_task != task_id:
        raise bad_param("task_id", "路径与请求体的 task_id 不一致")
    execution_id = _require_text(payload, "execution_id")
    step_id = _require_text(payload, "step_id")
    event_id = _require_text(payload, "event_id")
    event_type = _require_text(payload, "type")
    if event_type not in EVENT_TYPES:
        raise bad_param("type", f"事件类型必须是 {list(EVENT_TYPES)} 之一")
    digest = _event_payload_digest(payload)
    await _lock_task_event(conn, node_id, event_id)
    stored_event = await _load_task_event(conn, node_id, event_id)
    if stored_event is not None:
        if _text(stored_event.get("payload_sha256")) != digest:
            raise ApiError(
                "task.event_conflict",
                f"事件 {event_id} 已用于不同载荷，请换一个 event_id 重新上报",
            )
        # 重放：回吐首次受理时的 body（含原 `event_revision` / `received_at`），
        # 不重算、不重新落库、不重复任何副作用（prepared 收据也不会再涨 revision）。
        replay = stored_event.get("response_json")
        return 202, dict(replay) if isinstance(replay, dict) else {}
    step = await _load_step(conn, execution_id, step_id)
    # `resource_update.prepared` 带 preparation_id 时按准备授权判权（契约 §9.10.3
    # :1726），不再受该步骤唯一 runtime lease 的 epoch 约束：允许 A 持租约、B 仅准备。
    if not (event_type == PREPARED_EVENT_TYPE and _text(payload.get("preparation_id")).strip()):
        _check_epoch(payload, step)
    # `resource_update.prepared` 是唯一带副作用的类型：落候选收据（契约 §9.10.3）。
    # 其余类型一行都不改：它们只做身份 / epoch fence 校验，什么都不落库。
    prepared: dict[str, Any] | None = None
    if event_type == PREPARED_EVENT_TYPE:
        prepared = await _record_prepared_receipt_event(
            conn,
            node_id,
            payload,
            execution_id,
            step_id,
            principal=_text(identity.get("principal")),
        )
    received_at = timeutil.utcnow()
    body: dict[str, Any] = {
        "accepted": True,
        "event_revision": (_opt_int(step.get("rev")) or 0) + 1,
        "received_at": timeutil.fmt(received_at),
        "event_id": _text(payload.get("event_id")),
        "event_type": event_type,
        "task_id": task_id,
        "principal_id": _text(identity.get("principal")),
        "node_id": node_id,
    }
    if prepared is not None:
        body["resource_update"] = prepared
    # 首份回执与业务副作用（prepared 收据）在同一事务里落库：节点侧拿到的 202
    # 与台账里的那条记录是同一个事实，不存在「回执已返回、事件行没写」的窗口。
    await _store_task_event(
        conn,
        node_id=node_id,
        event_id=event_id,
        task_id=task_id,
        execution_id=execution_id,
        step_id=step_id,
        event_type=event_type,
        payload_sha256=digest,
        body=body,
        received_at=received_at,
    )
    return 202, body


# --------------------------------------------------------------------------- #
# readiness（契约 §9.13：只读，不执行任何副作用）
# --------------------------------------------------------------------------- #
async def _check_schema(handle: Any) -> dict[str, Any]:
    from dfc.store import schema as db_schema

    try:
        expected = db_schema.manifest_checksum()
    except Exception as exc:  # noqa: BLE001 - manifest 损坏也要如实报 unknown
        return {"name": "schema", "ok": False, "state": "unknown", "detail": f"schema manifest 不可读：{exc}"}
    applied = await _fetch_value(handle, db_schema.manifest_query())
    ok = str(applied or "") == expected
    return {
        "name": "schema",
        "ok": ok,
        "state": "ok" if ok else "pending",
        "detail": "目标 schema manifest 一致" if ok else "目标 schema manifest 不一致",
    }


async def _check_bus(handle: Any) -> dict[str, Any]:
    """总线观测时效：读进程内快照（`dfc_bus_metric_sample` 已被迁移 0028 删除）。

    `handle` 保留形参只为与其它 `_check_*` 同签名；这里不查库、不产生副作用。
    """
    del handle
    latest = _as_aware(bus_snapshot.latest_sample_time())
    if latest is None:
        return {"name": "bus_backend", "ok": True, "state": "unknown", "detail": "没有总线观测样本"}
    # 阈值与总线视图同源：`bus_snapshot.stale_seconds()` = 3 × 当前生效采样节拍（设置
    # `bus_sample_interval_sec`，默认 10 秒 ⇒ 默认 30 秒）。这里不再用本文件的
    # `BUS_STALE_SECONDS`（它只是默认值别名），否则同一份样本会在两处各判一套。
    threshold = bus_snapshot.stale_seconds()
    age = (timeutil.utcnow() - latest).total_seconds()
    fresh = age <= threshold
    return {
        "name": "bus_backend",
        "ok": fresh,
        "state": "ok" if fresh else "stale",
        "detail": f"最近样本 {int(age)} 秒前（stale 阈值 {threshold} 秒）",
    }


#: `/readiness` 的 `roles` 只列服务主机的四个控制角色（契约 §9.13：
#: 「roles 为 api/sched/resource/node 四个单实例」）。worker 属 NODE 侧组件，
#: 由节点 OS/servicectl 监管，其租约不属于服务主机 readiness 的角色表。
_CONTROL_ROLES: tuple[str, ...] = ("api", "sched", "resource", "node")

#: 租约表里调度器的事实角色名是 ``scheduler``（dfc/cli/scheduler.py 的 LEASE_ROLE），
#: 契约与 monitor 对外用短名 ``sched``；读取时接受两种写法，输出统一成契约名。
_LEASE_ROLE_ALIASES: dict[str, str] = {"scheduler": "sched"}
_LEASE_ROLE_NAMES: tuple[str, ...] = ("sched", "scheduler", "resource", "node")


async def _role_rows(handle: Any, *, alive: bool = True) -> list[dict[str, Any]]:
    """按契约固定顺序返回 api/sched/resource/node 四项，不静默省略任一角色。

    * ``api``：正在响应本次 readiness 的 api 进程自身（``角色@主机:pid``，与
      ``self_status`` 自报同口径）。api 从不在 ``dfc_role_lease`` 抢租约，故由进程
      如实自报，``state=active``、``last_heartbeat_at=null``，不伪造租约行；
    * ``sched``/``resource``/``node``：仍按租约行判定，活跃 ``active``、过期
      ``expired``；无租约行时以 ``state=unknown``、``instance_id=null`` 占位——
      「没在跑」与「没上报」对调用方必须可区分；
    * ``worker`` 等 NODE 侧角色不进入本表。
    """
    by_role: dict[str, dict[str, Any]] = {}
    lease_epochs: dict[str, int] = {}
    if alive:
        try:
            rows = await _fetch_all(
                handle,
                "SELECT role, scope, owner_instance_id, epoch, lease_until FROM dfc_role_lease "
                "WHERE role = ANY(%s)",
                (list(_LEASE_ROLE_NAMES),),
            )
        except Exception:  # noqa: BLE001 - readiness 只读视图不应因租约读取失败而 500
            log.warning("readiness 读取角色租约失败，控制角色按 unknown 占位", exc_info=True)
            rows = []
        moment = timeutil.utcnow()
        for row in rows:
            role = _LEASE_ROLE_ALIASES.get(_text(row.get("role")), _text(row.get("role")))
            if role not in _CONTROL_ROLES:
                continue
            lease_until = _as_aware(row.get("lease_until"))
            alive_lease = lease_until is not None and lease_until > moment
            item = {
                "role": role,
                "instance_id": _text(row.get("owner_instance_id")),
                "state": "active" if alive_lease else "expired",
                # 租约表没有单独的心跳列：契约字段如实返回 null，不用 lease_until 顶替。
                "last_heartbeat_at": None,
            }
            # 同一控制角色若同时存在 ``sched``/``scheduler`` 两行，取 epoch 较新的一行。
            epoch = _opt_int(row.get("epoch")) or 0
            if role not in by_role or epoch > lease_epochs.get(role, 0):
                by_role[role] = item
                lease_epochs[role] = epoch
    items: list[dict[str, Any]] = [
        # api 是本次响应的进程自身；它没有租约，也不该为它造租约行。
        {
            "role": "api",
            "instance_id": self_status.instance_id("api"),
            "state": "active",
            "last_heartbeat_at": None,
        }
    ]
    for role in _CONTROL_ROLES[1:]:
        item = by_role.get(role)
        if item is None:
            item = {
                "role": role,
                "instance_id": None,
                "state": "unknown",
                "last_heartbeat_at": None,
            }
        else:
            item = {key: item[key] for key in ("role", "instance_id", "state", "last_heartbeat_at")}
        items.append(item)
    return items


async def _backup_dependency(handle: Any, *, alive: bool) -> dict[str, Any]:
    """备份台账 → readiness 的 `backup` 依赖块（只报告事实，不声称达成 RPO/RTO）。

    数据来源是迁移 0028 之前就存在的 `dfc_backup_run` / `dfc_backup_drill`：
    最近一次成功备份的完成时间、最近一次运行的成败、最近一次演练结果。
    `state`：`ok`（在 RPO 目标内）/ `stale`（有备份但超出目标）/ `failed`（最近一次失败）/
    `unknown`（没有任何台账）。`age_seconds` 与目标一起给出，供调用方自行判断。
    """
    fallback = {
        "state": "unknown",
        "last_success_at": None,
        "age_seconds": None,
        "rpo_target_seconds": backup_service.RPO_TARGET_SECONDS,
        "rto_target_seconds": backup_service.RTO_TARGET_SECONDS,
        "retention_days": backup_service.RETENTION_DAYS,
        "drill_at": None,
    }
    if not alive:
        return {**fallback, "detail": "数据库不可用，未读取备份台账"}
    try:
        snapshot = await backup_service.readiness(handle)
    except Exception as exc:  # pragma: no cover - 台账不可读时如实降级
        log.warning("读取备份台账失败：%s", exc)
        return {
            **fallback,
            "detail": f"备份台账不可读：{type(exc).__name__}: {exc}",
        }
    detail = _text(snapshot.get("detail"))
    return {
        "state": _text(snapshot.get("state")) or "unknown",
        "last_success_at": _ts_text(snapshot.get("last_success_at")),
        "age_seconds": snapshot.get("age_seconds"),
        "rpo_target_seconds": int(
            snapshot.get("rpo_target_seconds") or backup_service.RPO_TARGET_SECONDS
        ),
        "rto_target_seconds": int(
            snapshot.get("rto_target_seconds") or backup_service.RTO_TARGET_SECONDS
        ),
        "retention_days": int(
            snapshot.get("retention_days") or backup_service.RETENTION_DAYS
        ),
        "drill_at": _ts_text(snapshot.get("drill_at")),
        "detail": f"{detail}（readiness 只报告台账事实，不声称已达成 RPO/RTO）",
    }


#: worker 隔离状态在本服务的**登记闭集**：首版只允许 ``unknown``。
#:
#: 契约（``docs/design/可观测性.md:112-114``、§5.3 第 23 条）要求
#: ``dependencies.worker_isolation`` 只是服务主机的信息投影：worker 跑在 NODE 主机、
#: 由节点 OS/servicectl 监管，控制面不观测它的进程，因此**不支持** ``not_provided``，
#: 也不允许 ``ok/isolated/verified``。真正的隔离证据只能由目标 NODE 的受信 OS 入口
#: 与 worker 本地执行门产生，report 仅转送、不得自报提升；闭集外的一切（含自报字符串）
#: 一律回落成 ``unknown``，避免把别人的说法投影成我们的结论。
WORKER_ISOLATION_STATES: frozenset[str] = frozenset({"unknown"})

#: 明确**不得**当作 PASS 的 worker 隔离状态（§5.3 第 23 条点名四项 + 失败类）。
WORKER_ISOLATION_NON_PASS: frozenset[str] = frozenset(
    {
        "unknown",
        "missing",
        "partial",
        "unavailable",
        "error",
        "failed",
        "not_isolated",
    }
)


def worker_isolation_projection(state: object = None) -> dict[str, str]:
    """把任意来源的 worker 隔离状态投影成登记闭集（当前恒 ``unknown``）。

    返回值只含 ``state``：契约不允许这里带自由 ``detail``（那会把「控制面看到了什么」
    写成一坨不可核对、也没人能担保的散文）。``state`` 落在闭集外——包括探针判据里的
    PASS 词、NODE 侧自报字符串、非字符串输入——一律投影回 ``unknown``，绝不猜。
    """
    text = _text(state).strip().lower()
    if text not in WORKER_ISOLATION_STATES:
        text = "unknown"
    return {"state": text}


#: worker 隔离状态在本服务的**登记闭集**：首版只允许 ``unknown``。
#:
#: 契约（``docs/design/可观测性.md:112-114``、§5.3 第 23 条）要求
#: ``dependencies.worker_isolation`` 只是服务主机的信息投影：worker 跑在 NODE 主机、
#: 由节点 OS/servicectl 监管，控制面不观测它的进程，因此**不支持** ``not_provided``，
#: 也不允许 ``ok/isolated/verified``。真正的隔离证据只能由目标 NODE 的受信 OS 入口
#: 与 worker 本地执行门产生，report 仅转送、不得自报提升；闭集外的一切（含自报字符串）
#: 一律回落成 ``unknown``，避免把别人的说法投影成我们的结论。
WORKER_ISOLATION_STATES: frozenset[str] = frozenset({"unknown"})

#: 明确**不得**当作 PASS 的 worker 隔离状态（§5.3 第 23 条点名四项 + 失败类）。
WORKER_ISOLATION_NON_PASS: frozenset[str] = frozenset(
    {
        "unknown",
        "missing",
        "partial",
        "unavailable",
        "error",
        "failed",
        "not_isolated",
    }
)


def worker_isolation_projection(state: object = None) -> dict[str, str]:
    """把任意来源的 worker 隔离状态投影成登记闭集（当前恒 ``unknown``）。

    返回值只含 ``state``：契约不允许这里带自由 ``detail``（那会把「控制面看到了什么」
    写成一坨不可核对、也没人能担保的散文）。``state`` 落在闭集外——包括探针判据里的
    PASS 词、NODE 侧自报字符串、非字符串输入——一律投影回 ``unknown``，绝不猜。
    """
    text = _text(state).strip().lower()
    if text not in WORKER_ISOLATION_STATES:
        text = "unknown"
    return {"state": text}


async def readiness(handle: Any, *, keyring_present: bool) -> dict[str, Any]:
    """`GET /readiness`（契约 §9.13，O）：分角色 + 依赖状态，只读不探测副作用。

    返回体同时给契约的 `dependencies`（固定四键）与 `checks`
    （服务主机自身依赖：DB 连通 / 迁移版本 / 密钥 / bus 后端）。worker 属 NODE 侧
    组件、由节点 OS/servicectl 监管，不作为服务主机就绪门，也不进入 `roles`。

    `roles` 恒为契约的四项 api/sched/resource/node：`api` 由本次响应的 api 进程
    自报（它从不抢租约），其余按租约判定；无租约行的角色以 `state=unknown` 占位，
    不静默省略——否则调用方无法区分「没在跑」与「没上报」。
    """
    sampled_at = timeutil.utcnow()
    checked_at = timeutil.fmt(sampled_at)

    database_state = "ok"
    database_detail = "连接可用"
    try:
        if hasattr(handle, "ping"):
            alive = bool(await handle.ping())
        else:
            alive = await _fetch_value(handle, "SELECT 1") is not None
    except Exception as exc:  # noqa: BLE001 - 连通性检查必须不抛
        alive = False
        database_detail = f"{type(exc).__name__}: {exc}"
    if not alive:
        database_state = "error"
        database_detail = database_detail if database_detail != "连接可用" else "连接失败"

    checks: list[dict[str, Any]] = [
        {"name": "postgresql", "ok": alive, "state": "ok" if alive else "error", "detail": database_detail},
    ]
    if alive:
        checks.append(await _check_schema(handle))
        checks.append(await _check_bus(handle))
    else:
        for name in ("schema", "bus_backend"):
            checks.append({"name": name, "ok": False, "state": "unknown", "detail": "数据库不可用，未检查"})
    checks.insert(
        3,
        {
            "name": "keyring",
            "ok": keyring_present,
            "state": "ok" if keyring_present else "missing",
            "detail": "DFC_SECRET_KEY 已配置" if keyring_present else "未配置 DFC_SECRET_KEY（数据源凭据无法加解密）",
        },
    )

    roles = await _role_rows(handle, alive=alive)
    backup_dependency = await _backup_dependency(handle, alive=alive)
    blocked = [item["name"] for item in checks if not item["ok"]]

    payload = {
        "sampled_at": checked_at,
        "roles": roles,
        "checks": checks,
        "dependencies": {
            "postgresql": {"state": database_state, "checked_at": checked_at},
            # 本构建没有 TLS 监听（明文 HTTPServer），未配置即 unknown，不假称已启用。
            "tls": {"state": "unknown", "detail": "本构建未配置 TLS 监听/mTLS 终结"},
            # worker 在 NODE 主机上、由节点 OS/servicectl 监管；控制面不观测其进程，
            # worker 是 NODE 侧组件、由节点 OS/servicectl 监管，控制面不观测其进程，
            # 因此不参与 worker 的租约/就绪判定，也不进入 blocked_reasons
            # （``unknown`` 不会把 /readiness 打成 503）。状态走登记闭集投影，
            # 且不带自由 detail：§5.3 第 23 条。
            "worker_isolation": worker_isolation_projection(),
            "backup": backup_dependency,
            # 契约明令：不得仅凭 readiness 宣称单 PG 高可用。
            "high_availability": {
                "state": "not_provided",
                "detail": "单一 PostgreSQL 实例，未提供复制/故障切换；readiness 不构成 HA 声明",
            },
        },
        "ready": not blocked,
        "blocked_reasons": blocked,
    }
    return payload