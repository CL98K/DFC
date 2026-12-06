"""幂等受理（契约 §5）：同一 `Idempotency-Key` 只允许产生一次副作用。

调用方的合同
-------------
需要防重的端点用 :func:`run` 包住它的**全部**副作用::

    result = await idempotency.run(
        self.db,
        user=self.current_user,
        method="POST",
        canonical_path=f"/flows/{flow_id}/release",   # 真实对象 ID，旧 /publish 归一到 /release
        key=key,
        request_body=body,                            # 参与 hash；idempotency_key 已剔除
        action=lambda conn: flows.release(self.db, conn=conn, ...),
    )
    self.write_json(result.data, status=result.status)

`action` 收到一个**同一个事务**的连接，它必须把业务实体、审计、响应数据都写在该
连接上（"全提交或全回滚"）。它返回 `(status, data)` 或 `Result(status, data)`。

关键字段是路径里的**真实对象 ID**：同一把 key 用在 `/flows/A/release` 与
`/flows/B/release` 上是两件事，唯一的约束是 `(user_id, method, canonical_path, key)`。

状态机
------
`in_progress` → `completed`。同键同 hash 且已完成 → **重放首次响应**（含 201）；
同键不同 hash → 409 `idempotency.conflict`（客户文案只有一条：`CONFLICT_MESSAGE`）；
处理中 → 409 `idempotency.in_progress`（`IN_PROGRESS_MESSAGE`）。
completed 行保留 24h（`expires_at`），过期后同键可被重新受理。
`action` 抛出 `ApiError`（校验不过、状态冲突等**已判定**的失败）时，事务已整体回滚、
没有任何副作用，因此立即交还幂等键——客户端用同一个键重试会重新受理，而不是拿到
误导性的 409 `idempotency.in_progress`。

崩溃恢复
--------
幂等权行先独立提交为 `in_progress`，业务写入随后在**一个**事务里与
"置 completed + 存响应"一起提交。所以进程在业务事务中间崩溃时业务效果全部回滚，
只剩一枚 `in_progress` 残留行。超过 `IN_PROGRESS_GRACE` 的残留行按"已中止"处理：
允许同 hash 的新请求接管并重跑（重跑是安全的，因为上一次没有任何写入提交），
接管会写审计。**不按 TTL 删除 in_progress**（契约 §5.3），只是允许接管。
"""

from __future__ import annotations

import contextlib
import datetime as dt
import logging
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence

from dfc.common import jsonx
from dfc.common.errors import ApiError
from dfc.common.timeutil import TZ, fmt, now

log = logging.getLogger(__name__)

#: 规范 UUIDv4：36 个小写 ASCII 字符
UUID4_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
#: completed 行的保留期（契约 §5.3）
COMPLETED_TTL = dt.timedelta(hours=24)
#: in_progress 残留行可被同 hash 接管的宽限期
IN_PROGRESS_GRACE = dt.timedelta(minutes=10)
HEADER = "Idempotency-Key"
BODY_FIELD = "idempotency_key"

#: 幂等冲突（同键、不同内容）的**唯一权威客户文案**：契约 §5.3 / §7.2 的两种旧写法与实现
#: 里另写第三套的情况曾并存（D-148），统一到这里，别处不要再写字面量。不提键名、错误码、
#: HTTP 码（`docs/impl/handler-conventions.md` §5），只说「发生了什么 + 怎么办」。
CONFLICT_MESSAGE = "这次提交与上次内容不同，请核对后重提"

#: 上一次仍在处理中的客户文案：抢占失败与残留行未被接管共用这一句。
IN_PROGRESS_MESSAGE = "上次提交还在处理，请稍后重提一次"

#: 一次性秘密字段名（契约 §5.3「一次性秘密例外」）：只在首次响应里交付一次，
#: 绝不写进 `response_json`（也就不会被重放、不会被日志/审计/备份二次带出）。
REDACT_KEYS = ("token_once", "initial_password", "password", "secret", "client_secret")

#: `response_json` 内的剥离标记键（保留字，业务响应体不会用它）。
#: 有秘密被剥离时落库形状为 `{REDACTION_MARKER: [路径...], "body": 剥离后的响应体}`；
#: 没有秘密时仍是原样的响应体，重放与原样回吐完全一致（旧行为不变）。
REDACTION_MARKER = "__dfc_redacted_secrets__"

#: 固定回执字段名（契约 §5.3：首次响应与重放都带它）。
RECEIPT_FIELD = "receipt"
#: 重放时告知客户端「秘密已交付过、不会再给」的字段。
SECRET_AVAILABLE_FIELD = "secret_available"
#: 回执的**通用**键（契约 §5.3：操作标识、提交时间、一次性秘密标记）。
#: 目标 ID 的键名**随资源而定**（账号操作 `user_id`、节点操作 `node_id`），
#: 由调用方用 ``target_field`` 指定；完整键位见 :func:`receipt_keys`。
RECEIPT_KEYS = ("operation_id", "committed_at", "secret_delivered_once")
#: 资源专属目标键的允许取值（契约 §5.3「目标 ID」按资源命名，不用泛化名）。
TARGET_FIELDS = ("user_id", "node_id")
DEFAULT_TARGET_FIELD = "user_id"


def receipt_keys(target_field: str = DEFAULT_TARGET_FIELD) -> tuple[str, ...]:
    """回执的完整键位：操作标识 + 资源专属目标键 + 提交时间 + 秘密标记。"""
    if target_field not in TARGET_FIELDS:
        raise ValueError(f"未知的回执目标字段：{target_field}")
    return ("operation_id", target_field, "committed_at", "secret_delivered_once")


@dataclass(frozen=True)
class Result:
    """一次受理的结果（首次执行或重放）。"""

    status: int
    data: Any
    #: 信封 message（契约 §2.1：成功恒为 "ok"）。它**不**参与 `request_hash`，也**不**入库
    #: （`_finish` 只持久化 state/response_status/response_json/expires_at），因此重放得到的
    #: 回执 `message` 一律是默认值 "ok" —— 业务提示必须放 `data` 的业务字段，否则重放与首次
    #: 会出现信封文案不一致。失败路径由 `write_error` 单独给安全可变文案，与此字段无关。
    message: str = "ok"
    replayed: bool = False
    #: 只有在「业务事务已提交、但还有一步必须在其后才能做的确认」时才填（见
    #: `space.delete_workspace` → 运维 §6.2 `:400` 的独立日志确认）。它**不**进
    #: `response_json`、不随重放回给客户端：`_finish` 只持久化 status/data，handler 消费它
    #: 之后响应体仍是业务本身那几键。
    pending_event_id: str = ""


Action = Callable[[Any], Awaitable[Any]]

#: 幂等占位所有权（fence）：`(request_hash, created_at)`。
#: 这两列在表上已有（`dfc_idempotency` 主键是四键），用它们精确标识「哪一次占位」：
#: 接管会把 `created_at` 换成新瞬时，于是旧所有者的 fenced 写入/交还自然落空，
#: 不会误删或误改新所有者正在跑的占位（审计 S03）。
Fence = tuple[str, Any]


def _coerce(value: Any) -> Result:
    if isinstance(value, Result):
        return value
    if isinstance(value, tuple) and len(value) == 2:
        status, data = value
        return Result(int(status), data)
    raise TypeError("幂等动作必须返回 (status, data) 或 Result")


class ConnDatabase:
    """把幂等动作拿到的**事务连接**包成 `Database` 的样子。

    **定位**：这只是一个「接线适配器」——仅用于把既有的 `Database` 风格服务函数接到
    :func:`run` 交给 ``action`` 的裸连接上，让实体、审计与幂等回执落在同一个事务里。
    它**不是**新的数据库抽象，不替代 `dfc.store.pg.Database`，也不该被业务代码当作
    正常依赖注入；新写的服务函数请按 ``conn`` 优先（或 ``conn=`` 关键字）设计，
    只有既有函数需要它。

    :func:`run` 的 ``action`` 收到的是同一个事务里的裸连接（psycopg
    ``AsyncConnection``）：业务实体、审计与幂等回执必须同处一个事务，所以不能给它
    换一条新连接。但既有服务层函数是按 `Database` 写的，会调 ``db.fetch_one`` /
    ``db.fetch_value`` / ``db.transaction()``，直接塞裸连接会在第一处 ``fetch_*`` 崩。

    这里用**同一条连接**补齐这几个方法：

    * ``fetch_*`` / ``execute`` / ``executemany`` 直接落在这条连接上，能读到本事务
      尚未提交的写入；
    * ``transaction()`` 走 psycopg 的嵌套事务（SAVEPOINT）：退出时只释放保存点，
      **不会提前提交**外层事务——提交还是回滚仍由 :func:`run` 决定。

    用法::

        async def action(conn):
            data = await datasource_service.create(
                idempotency.ConnDatabase(conn), keyring=..., user=..., body=payload
            )
            return 201, data
    """

    def __init__(self, conn: Any) -> None:
        self._conn = conn

    @property
    def raw(self) -> Any:
        """底层连接，供需要直接 `execute` 的调用点使用。"""
        return self._conn

    @contextlib.asynccontextmanager
    async def connection(self):
        """不借新连接，也不额外开事务：就是用手上这条。"""
        yield self._conn

    @contextlib.asynccontextmanager
    async def transaction(self):
        """嵌套事务（SAVEPOINT）；不提交外层，异常只回滚到保存点。"""
        async with self._conn.transaction():
            yield self._conn

    async def fetch_all(
        self, sql: str, params: Sequence[Any] = ()
    ) -> list[dict[str, Any]]:
        cursor = await self._conn.execute(sql, params)
        return list(await cursor.fetchall())

    async def fetch_one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        cursor = await self._conn.execute(sql, params)
        return await cursor.fetchone()

    async def fetch_value(self, sql: str, params: Sequence[Any] = ()) -> Any:
        row = await self.fetch_one(sql, params)
        if row is None:
            return None
        return next(iter(row.values()))

    async def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        cursor = await self._conn.execute(sql, params)
        return cursor.rowcount

    async def executemany(self, sql: str, params_seq: Sequence[Sequence[Any]]) -> int:
        if not params_seq:
            return 0
        async with self._conn.cursor() as cursor:
            await cursor.executemany(sql, params_seq)
            return cursor.rowcount


def extract_key(handler: Any, body: dict[str, Any] | None) -> str:
    """取并校验幂等键：只认 `Idempotency-Key` header（契约 §5.3 :362）。

    body 里出现 `idempotency_key` 一律 400 `common.bad_param`：不提取、不忽略、不归一。
    """
    header = (handler.request.headers.get(HEADER) or "").strip()
    if body is not None and BODY_FIELD in body:
        raise ApiError(
            "common.bad_param",
            "重复提交标记只能放在请求头 Idempotency-Key 里，请从请求体里删掉 idempotency_key 后重试",
        )
    key = header
    if not key:
        raise ApiError(
            "common.bad_param",
            "这次提交缺少重复提交标记，请刷新页面后重新提交",
        )
    if not UUID4_RE.match(key):
        raise ApiError(
            "common.bad_param",
            "重复提交标记的格式不对，请刷新页面后重新提交",
        )
    return key


def optional_key(handler: Any, body: dict[str, Any] | None) -> str | None:
    """取**可选**的幂等键：两者都没给返回 ``None``（端点保持不带键的旧行为）。

    给了就按 :func:`extract_key` 的规则严格校验（缺 UUIDv4 形状仍 400）；
    这样同一个端点既能被前端的 ``action()``（自动带键）用，也能被既有脚本/测试
    （不带键）用，不会因为多出必填头而 400。
    """
    header = (handler.request.headers.get(HEADER) or "").strip()
    body_key = body.get(BODY_FIELD) if body else None
    if not header and body_key in (None, ""):
        return None
    return extract_key(handler, body)


def strip_body_key(body: dict[str, Any] | None) -> dict[str, Any]:
    """返回剔除 `idempotency_key` 的副本（该字段不参与请求 hash）。"""
    if not body:
        return {}
    return {key: value for key, value in body.items() if key != BODY_FIELD}


def request_hash(body: dict[str, Any] | None) -> str:
    """规范 JSON 的 SHA-256（键排序、紧凑分隔符、不转义非 ASCII）。"""
    return jsonx.canonical_digest(strip_body_key(body))


async def _load(db: Any, params: Sequence[Any]) -> dict[str, Any] | None:
    return await db.fetch_one(
        """
        SELECT user_id, method, canonical_path, key, request_hash, state,
               response_status, response_json, created_at, expires_at
          FROM dfc_idempotency
         WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
        """,
        params,
    )


async def _claim(db: Any, params: Sequence[Any], digest: str) -> dt.datetime | None:
    """尝试独占这枚幂等键；成功返回占位瞬时（fence 的一半），已被占用返回 None。"""
    row = await db.fetch_one(
        """
        INSERT INTO dfc_idempotency
            (user_id, method, canonical_path, key, request_hash, state, created_at, expires_at)
        VALUES (%s, %s, %s, %s, %s, 'in_progress', %s, %s)
        ON CONFLICT (user_id, method, canonical_path, key) DO NOTHING
        RETURNING created_at
        """,
        (*params, digest, now(), now() + COMPLETED_TTL),
    )
    return None if row is None else row["created_at"]


async def _takeover(db: Any, params: Sequence[Any], digest: str) -> dt.datetime | None:
    """接管一条过期的 `in_progress` 残留行（上一次受理已随事务回滚）。

    成功返回**新的**占位瞬时：行上的 `created_at` 被换成这一刻，旧所有者手里的
    旧瞬时随即失效（fence 换主）。
    """
    cutoff = now() - IN_PROGRESS_GRACE
    row = await db.fetch_one(
        """
        UPDATE dfc_idempotency
           SET request_hash = %s, created_at = %s, expires_at = %s
         WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
           AND state = 'in_progress' AND request_hash = %s AND created_at < %s
        RETURNING created_at
        """,
        (digest, now(), now() + COMPLETED_TTL, *params, digest, cutoff),
    )
    return None if row is None else row["created_at"]


async def _finish(
    conn: Any,
    params: Sequence[Any],
    status: int,
    payload: Any,
    secret_not_replayable: bool,
    fence: Fence,
) -> int:
    """在业务事务里把占位改成 completed；返回受影响行数（0 = 占位已不归本方）。

    `state = 'in_progress'` 与 fence 两列一起进 `WHERE`：旁证是「这条占位此刻仍
    属于本次受理」。被接管后旧所有者即便事务尚未结束，也拿不到 1 行，整个业务事务
    随之回滚，不会出现「两个受理都提交副作用」。
    """
    digest, created_at = fence
    cursor = await conn.execute(
        """
        UPDATE dfc_idempotency
           SET state = 'completed', response_status = %s, response_json = %s,
               expires_at = %s, secret_not_replayable = %s
         WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
           AND state = 'in_progress' AND request_hash = %s AND created_at = %s
        """,
        (
            status,
            jsonx_dumps(payload),
            now() + COMPLETED_TTL,
            secret_not_replayable,
            *params,
            digest,
            created_at,
        ),
    )
    return int(getattr(cursor, "rowcount", 0) or 0)


def jsonx_dumps(data: Any) -> str:
    """把响应 data 存进 JSONB（psycopg 需要合法 JSON 文本）。"""
    import json

    return json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=False)


def redact_secrets(data: Any) -> tuple[Any, list[str]]:
    """返回 ``(剥离一次性秘密后的副本, 被剥离字段的路径列表)``。

    契约 §5.3「一次性秘密例外」：`initial_password` / `password` / `token_once` 这类
    秘密只在**首次**响应里交付一次，不得写进 `response_json`（因而也不进日志、审计、
    备份或后续重放）。这里按 :data:`REDACT_KEYS` 递归剥离，**不改动**传入对象；
    其它字段（含 receipt 里的标识、时间、角色）原样保留。

    路径只用于说明"剥了什么"（如 ``token_once`` / ``config.client_secret``），
    本身不含秘密值，可以安全落库与打日志。
    """
    removed: list[str] = []

    def walk(node: Any, prefix: str) -> Any:
        if isinstance(node, dict):
            out: dict[str, Any] = {}
            for name, value in node.items():
                path = f"{prefix}{name}"
                if name in REDACT_KEYS:
                    removed.append(path)
                    continue
                out[name] = walk(value, f"{path}.")
            return out
        if isinstance(node, list):
            return [walk(item, prefix) for item in node]
        return node

    return walk(data, ""), removed


async def make_receipt(
    conn: Any,
    operation: str,
    target_id: Any,
    data: Any = None,
    *,
    target_field: str = DEFAULT_TARGET_FIELD,
) -> dict[str, Any]:
    """生成固定回执（契约 §5.3）。

    字段**只有** :func:`receipt_keys` 给出的那四个：操作标识、目标 ID（键名随资源，
    账号操作是 ``user_id``、节点操作是 ``node_id``）、提交时间和
    ``secret_delivered_once: true``。回执里**绝不放秘密本身，也不放它的哈希**——
    它要进 `response_json`、进重放、进前端展示，任何可还原秘密的东西都不能进来。

    ``target_id`` 可以是字符串，也可以是 ``callable(data)``（新建账号这类
    「ID 要等业务做完才知道」的场景）。

    ``committed_at`` 取**同一事务内**的数据库时钟（``SELECT now()``），不取进程时钟：
    回执表达的是「这次提交的时间」，本机时钟偏差或跳变不能改写它。格式按契约 §7.2
    的控制面展示时间（`%Y-%m-%d %H:%M:%S`，Asia/Shanghai，不带时区），与
    created_at/updated_at 一致，不给前端留第二种时间形状。
    """
    resolved = target_id(data) if callable(target_id) else target_id
    stamp = await _db_now(conn)
    return {
        "operation_id": operation,
        target_field: resolved,
        "committed_at": fmt(stamp),
        "secret_delivered_once": True,
    }


async def _db_now(conn: Any) -> dt.datetime:
    """同一事务内的数据库时钟（回执 ``committed_at`` 的唯一来源）。"""
    async with conn.cursor() as cur:
        await cur.execute("SELECT now() AS now")
        row = await cur.fetchone()
    value = row["now"] if isinstance(row, dict) else row[0]
    return value if value.tzinfo is not None else value.replace(tzinfo=TZ)


def prepare_response_for_storage(data: Any, receipt: dict[str, Any] | None = None) -> Any:
    """落库前的响应体：剥离一次性秘密，并写一条"剥过秘密"的标记。

    没有秘密也没有回执时原样返回（重放与原样回吐完全一致，旧行为不变）。
    有秘密或有回执时落库形状为::

        {REDACTION_MARKER: ["token_once"], "body": {剥离后的响应体}, "receipt": {...}}

    用保留键 + ``body`` 包一层，而不是在响应体里插字段，是为了保证重放出来的
    body 与首次响应除秘密外**逐字段相同**；标记同时让重放知道要回
    ``secret_available: false``。回执提到顶层，是因为重放**只**回回执
    （契约 §5.3：同键重试 ``{receipt, secret_available: false}``）。
    """
    redacted, removed = redact_secrets(data)
    if receipt is None and not removed:
        return redacted
    stored: dict[str, Any] = {}
    if isinstance(redacted, dict):
        body = dict(redacted)
        if receipt is not None:
            body.pop(RECEIPT_FIELD, None)  # 回执只在顶层出现一次
    else:
        body = redacted
    stored["body"] = body
    if receipt is not None:
        stored[RECEIPT_FIELD] = receipt
    if removed:
        stored[REDACTION_MARKER] = sorted(removed)
    return stored


def replay_response(stored: Any) -> Any:
    """把库里的 `response_json` 还原成可以回给客户端的响应体。

    三种形状：

    * 有固定回执的行 → ``{receipt, secret_available: false}``（契约 §5.3：同键重试
      只回回执，不重新生成、也不再返回秘密，甚至连剥过秘密的 body 都不再回）；
    * 只有剥离标记的行（一次性秘密例外，但没有回执，例如节点注册旧路径）→
      剥离后的 body 加 ``secret_available: false``；
    * 其它行 → 原样返回（普通 JSON 原样重放，旧行为不变）。
    """
    if not isinstance(stored, dict):
        return stored
    if RECEIPT_FIELD in stored and isinstance(stored[RECEIPT_FIELD], dict):
        return {RECEIPT_FIELD: stored[RECEIPT_FIELD], SECRET_AVAILABLE_FIELD: False}
    if set(stored) != {REDACTION_MARKER, "body"}:
        return stored
    body = stored["body"]
    if isinstance(body, dict):
        replayed = dict(body)
        replayed[SECRET_AVAILABLE_FIELD] = False
        return replayed
    # 非对象响应体装不下 secret_available：只回标记，绝不回可能残留秘密的原文。
    return {SECRET_AVAILABLE_FIELD: False}


async def _audit_takeover(db: Any, user: dict[str, Any], canonical_path: str, key: str) -> None:
    """接管残留的 in_progress 行要留痕（幂等恢复属于影响正确性的动作）。"""
    from dfc.services.auth import audit as audit_service

    try:
        await audit_service.record_for(
            db,
            user,
            "幂等受理恢复",
            f"{canonical_path} key={key}",
            result=audit_service.RESULT_OK,
            ip="",
        )
    except Exception:  # 审计失败不能盖住业务结果
        log.exception("幂等接管审计写入失败 path=%s", canonical_path)


async def run(
    db: Any,
    *,
    user: dict[str, Any],
    method: str,
    canonical_path: str,
    key: str,
    request_body: dict[str, Any] | None,
    action: Action,
    operation: str | None = None,
    target_id: Any = None,
    target_field: str = DEFAULT_TARGET_FIELD,
    replay_guard: Callable[[], Awaitable[None]] | None = None,
) -> Result:
    """受理一次带幂等键的动作；返回首次结果或重放结果。

    ``operation`` 给了才生成固定回执（一次性秘密例外，契约 §5.3）：首次响应 =
    业务数据 + 秘密 + receipt，重放 = ``{receipt, secret_available: false}``。
    没给则是普通幂等端点（原样重放），旧行为不变。

    ``replay_guard``：重放前的**可见性复核**（契约 §5.3「重放前重查认证、模块权限与
    可见性」）。认证与模块权限由 `ApiHandler.prepare` 在进入本函数前重查，但「这个
    对象现在还看得见吗」只有处理器知道，所以由调用方以回调形式给出：目标对象已被删除
    或已移出当前业务空间时，回调抛当前语义的 `ApiError`（`<entity>.not_found` 等），
    于是就**不会**回放旧成功体。不传则保持旧行为（不复核）。
    """
    params = (user["id"], method.upper(), canonical_path, key)
    digest = request_hash(request_body)

    # 先取权；拿到 fence（本次占位的 created_at）后，后续所有写入/交还都带上它，
    # 于是从被接管的那一刻起，旧所有者再也动不了这行（审计 S03）。
    stamp = await _claim(db, params, digest)
    if stamp is None:
        row = await _load(db, params)
        if row is None:  # 竞态：行刚被清理，重试一次
            stamp = await _claim(db, params, digest)
            if stamp is None:
                raise ApiError("idempotency.in_progress", IN_PROGRESS_MESSAGE)
        else:
            if row["request_hash"] != digest:
                raise ApiError("idempotency.conflict", CONFLICT_MESSAGE)
            if row["state"] == "completed":
                expires_at = row["expires_at"]
                if expires_at is not None and expires_at > now():
                    if replay_guard is not None:
                        # 复核不过由回调自己抛 ApiError（对象已删/已移出空间），
                        # 幂等行保持 completed，不因一次不可见就改写历史结果。
                        await replay_guard()
                    return Result(
                        int(row["response_status"] or 200),
                        replay_response(row["response_json"]),
                        replayed=True,
                    )
            # 过期 completed 或残留 in_progress：接管（占位瞬时换主，旧 fence 失效）
            stamp = await _takeover(db, params, digest)
            if stamp is None:
                raise ApiError("idempotency.in_progress", IN_PROGRESS_MESSAGE)
            if row["state"] != "completed":
                await _audit_takeover(db, user, canonical_path, key)

    return await _perform(
        db,
        params,
        key,
        action,
        canonical_path,
        user,
        operation,
        target_id,
        target_field,
        fence=(digest, stamp),
    )


async def _perform(
    db: Any,
    params: Sequence[Any],
    key: str,
    action: Action,
    canonical_path: str,
    user: dict[str, Any],
    operation: str | None = None,
    target_id: Any = None,
    target_field: str = DEFAULT_TARGET_FIELD,
    *,
    fence: Fence,
) -> Result:
    """执行副作用并把响应与 completed 标记写在同一事务里。

    `fence` 是本次占位的所有权凭据：事务开头先 `SELECT … FOR UPDATE` 复核占位仍
    属于本方（同一 digest、同一 `created_at`、仍 `in_progress`），不属于就直接
    回滚，**不执行**副作用（审计 S03：旧 owner 被接管后不得再跑业务）。行锁同时把
    并发接管串行化——接管方的 `UPDATE` 会等本事务结束，届时占位已 `completed`，
    它自然拿不到新 fence。
    """
    digest, created_at = fence
    try:
        async with db.transaction() as conn:
            guard = await conn.execute(
                """
                SELECT 1 AS held
                  FROM dfc_idempotency
                 WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
                   AND state = 'in_progress' AND request_hash = %s AND created_at = %s
                   FOR UPDATE
                """,
                (*params, digest, created_at),
            )
            if await guard.fetchone() is None:
                raise ApiError("idempotency.in_progress", IN_PROGRESS_MESSAGE)
            result = _coerce(await action(conn))
            # 固定回执在事务内生成：`committed_at` 就是这次提交的库时钟时间，
            # 业务变更、审计（action 里写）与回执一起提交，不留半截状态。
            receipt = (
                await make_receipt(
                    conn, operation, target_id, result.data, target_field=target_field
                )
                if operation is not None
                else None
            )
            data = _attach_receipt(result.data, receipt)
            # 一次性秘密（token_once / initial_password …）只回给首次响应，
            # 落库的是剥掉秘密的副本 + 标记（契约 §5.3「一次性秘密例外」）。
            payload = prepare_response_for_storage(data, receipt)
            # D-215：落库响应剥过一次性秘密 → 这一行显式记「不可重放秘密」，审计与
            # 数据清理才有索引级依据（不再只能靠 response_json 里的隐式标记判断）。
            secret_not_replayable = isinstance(payload, dict) and REDACTION_MARKER in payload
            if secret_not_replayable:
                log.info(
                    "幂等响应已剥离一次性秘密 path=%s keys=%s",
                    canonical_path,
                    payload[REDACTION_MARKER],
                )
            affected = await _finish(
                conn, params, result.status, payload, secret_not_replayable, fence
            )
            if affected != 1:
                # 占位在本次事务期间被接管或清理：提交前拦下，业务变更一起回滚
                raise ApiError("idempotency.in_progress", IN_PROGRESS_MESSAGE)
    except ApiError:
        # 已判定的业务失败（校验不过、状态冲突…）：事务已整体回滚，没有留下任何副作用，
        # 因此必须交还幂等权，否则客户端用同一个键重试只会拿到误导性的
        # 409 idempotency.in_progress，白白等满 IN_PROGRESS_GRACE。
        # 契约 §5.3-5 的口径是「取权与写响应在同一事务，提交或回滚」——回滚即不留行。
        await _release(db, params, fence)
        raise
    except BaseException:
        # 提交结果未知（如 COMMIT 时连接中断）：保留 in_progress，等接管/人工终止，
        # 绝不能当成「没发生」让调用方重跑整段业务事务。
        raise
    return Result(
        result.status, data, result.message, result.replayed, result.pending_event_id
    )


async def perform_once(
    db: Any,
    action: Action,
    *,
    operation: str | None = None,
    target_id: Any = None,
    target_field: str = DEFAULT_TARGET_FIELD,
) -> Result:
    """不带幂等键时的一次性执行：业务变更与审计在同一事务里提交。

    与 :func:`run` 共用同一段业务代码（`action(conn)`）与同一套回执规则，只是不写
    `dfc_idempotency` 行、没有重放：老客户端（不带 `Idempotency-Key`）仍然是
    「秘密 + receipt + `Cache-Control: no-store`」，行为只增不减。
    """
    async with db.transaction() as conn:
        result = _coerce(await action(conn))
        if operation is None:
            return result
        # 回执在**同一事务内**生成：`committed_at` 取库时钟，且回执不会出现在
        # 一次已回滚的业务之后（契约 §5.3「与业务同一提交」）。
        receipt = await make_receipt(
            conn, operation, target_id, result.data, target_field=target_field
        )
    return Result(result.status, _attach_receipt(result.data, receipt), result.message)


def _attach_receipt(data: Any, receipt: dict[str, Any] | None) -> Any:
    """把回执挂到响应体顶层（非对象响应体无法附回执，原样返回）。"""
    if receipt is None or not isinstance(data, dict):
        return data
    return {**data, RECEIPT_FIELD: receipt}


async def _release(db: Any, params: Sequence[Any], fence: Fence) -> None:
    """交还幂等权（只删自己这条 in_progress 占位，绝不碰 completed，也不碰接管后的占位）。

    `fence` 里的 `created_at` 让「旧所有者」的交还落空：占位一旦被接管，
    `created_at` 已换成新瞬时，旧所有者删不掉别人的行（审计 S03）。
    """
    digest, created_at = fence
    try:
        await db.execute(
            """
            DELETE FROM dfc_idempotency
             WHERE user_id = %s AND method = %s AND canonical_path = %s AND key = %s
               AND state = 'in_progress' AND request_hash = %s AND created_at = %s
            """,
            (*params, digest, created_at),
        )
    except Exception:  # 交还失败不能让原始错误被盖住
        log.exception("幂等权交还失败 params=%s", format_key_hint(str(params[-1])))


async def cleanup_expired(db: Any) -> int:
    """清理过期的 completed 行（in_progress 不删，等恢复/终止）。"""
    return await db.execute(
        "DELETE FROM dfc_idempotency WHERE state = 'completed' AND expires_at < %s",
        (now(),),
    )


def format_key_hint(key: str) -> str:
    """日志用的键掩码（不把完整幂等键写进日志以外的位置）。"""
    return f"{key[:8]}…" if len(key) > 8 else key


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def shanghai_now() -> dt.datetime:
    return dt.datetime.now(TZ)