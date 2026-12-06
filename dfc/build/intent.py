"""durable build intent：构建意图先落库，外部构建不进事务（架构设计 §4.14、§5.3）。

为什么需要「意图」这张表：

- 发布动作是用户点一下按钮，但构建要读草稿、生成 schema、编译、落盘，几十秒到几分钟。
  这期间进程可能崩、可能被滚动发布杀掉。如果只在内存里记「我要构建 v7」，崩了就没人知道
  这份包该不该存在。所以意图先落库（durable），构建结果再回填。
- **幂等**：同一个 `(model_id, target_version)` 只会有一条意图（表上 `UNIQUE(model_id,
  target_version)`）。重复发布不产生第二条、也不会把已经成功的包重做一遍。
- **唯一权**：抢到意图的那一个实例才去构建（`attempt` 递增即 fencing token）；租约过期后
  别的实例可以接管，接管必须递增 `attempt`，旧 `attempt` 的结果一律**不**回填
  （同 §6.3 的 epoch 规则：旧代际的终态上报必须拒收）。

事务边界（§10.3 不可协商）：`dfc_build_intent` 的插入/续租/回填各自一条小事务；**编译与
落盘发生在事务之外**——往事务里塞文件 IO 会长时间持锁，而且崩了就得到一个「事务回滚但
磁盘上已经有包」的假象。
"""

from __future__ import annotations

import inspect
from dataclasses import dataclass, field as dc_field
from typing import Any, Awaitable, Callable

from psycopg.types.json import Jsonb

from dfc.common import jsonx, timeutil

#: 意图快照/结果的格式版本，写进 `result_json` 便于将来兼容老行。
INTENT_FORMAT = "dfc.build.intent.v1"

STATE_PENDING = "pending"
STATE_RUNNING = "running"
STATE_SUCCEEDED = "succeeded"
STATE_FAILED = "failed"

#: 与 `dfc_build_intent.state` 的 CHECK 一致。
STATES = (STATE_PENDING, STATE_RUNNING, STATE_SUCCEEDED, STATE_FAILED)

#: 终态：再发布同一版本时直接复用，不重做（幂等的落点）。
TERMINAL_STATES = (STATE_SUCCEEDED, STATE_FAILED)

#: 默认构建租约。构建是分钟级动作，两次心跳之间要留足余量。
DEFAULT_LEASE_SECONDS = 900


def _normalize_frozen_candidates(raw: Any) -> list[dict[str, Any]]:
    """把 `frozen_candidates` 归一成**列表**形状。

    发布期写进 `dfc_build_intent.frozen_candidates` 的是 list
    （`[{"op","version","code_sha256","io_schema_sha256"}]`），历史行里也可能出现
    `{"operators": [...]}` 包裹形状。此前这里按 `dict(...)` 处理，遇到 list 会直接
    `ValueError` 崩掉；两种形状都归一成 list，取不到内容时给空列表。
    """
    if raw is None or raw == "":
        return []
    if isinstance(raw, list):
        return [dict(item) for item in raw if isinstance(item, dict)]
    if isinstance(raw, dict):
        inner = raw.get("operators")
        if isinstance(inner, list):
            return [dict(item) for item in inner if isinstance(item, dict)]
        return []
    return []

#: 抢占/接管原因，给日志和测试用（不要拿字符串子串猜状态）。
REASON_NEW = "new"
REASON_RESUME = "resume"
REASON_TAKEOVER = "takeover"
REASON_REVISION_CHANGED = "revision_changed"
REASON_RUNNING = "exists_running"
REASON_DONE = "exists_succeeded"
REASON_FAILED_EXISTS = "exists_failed"


class IntentError(RuntimeError):
    """意图状态机被违反（例如拿过期 attempt 回填结果）。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"[{kind}] {message}")
        self.kind = kind
        self.message = message


def intent_id(model_id: str, target_version: str) -> str:
    """确定性 id：同一 `(model_id, target_version)` 永远算出同一个 id。

    这样即使并发插入走不同分支，PK 与唯一键都指向同一行，不会出现「两条意图都在跑」。
    """
    digest = jsonx.canonical_digest({"model_id": model_id, "target_version": target_version})
    return "bi_" + digest


@dataclass
class BuildIntent:
    """`dfc_build_intent` 一行。字段名与 DDL 一一对齐，不做改名。"""

    id: str
    model_id: str
    draft_revision: int
    target_version: str
    owner_instance_id: str | None = None
    frozen_candidates: list[dict[str, Any]] = dc_field(default_factory=list)
    snapshot_json: dict[str, Any] = dc_field(default_factory=dict)
    state: str = STATE_PENDING
    attempt: int = 0
    lease_until: Any = None
    result_json: Any = None
    created_at: Any = None
    updated_at: Any = None

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL_STATES

    @property
    def succeeded(self) -> bool:
        return self.state == STATE_SUCCEEDED

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "model_id": self.model_id,
            "draft_revision": self.draft_revision,
            "target_version": self.target_version,
            "owner_instance_id": self.owner_instance_id,
            "state": self.state,
            "attempt": self.attempt,
            "result": self.result_json,
        }

    @classmethod
    def from_row(cls, row: Any) -> "BuildIntent":
        data = dict(row)
        return cls(
            id=str(data["id"]),
            model_id=str(data["model_id"]),
            draft_revision=int(data.get("draft_revision") or 0),
            target_version=str(data["target_version"]),
            owner_instance_id=data.get("owner_instance_id"),
            frozen_candidates=_normalize_frozen_candidates(data.get("frozen_candidates")),
            snapshot_json=dict(data.get("snapshot_json") or {}),
            state=str(data["state"]),
            attempt=int(data.get("attempt") or 0),
            lease_until=data.get("lease_until"),
            result_json=data.get("result_json"),
            created_at=data.get("created_at"),
            updated_at=data.get("updated_at"),
        )


@dataclass
class Claim:
    """抢占结果。`claimed=False` 表示「这条意图已经有人在跑/已经跑完了」。"""

    intent: BuildIntent
    claimed: bool
    reason: str

    def __bool__(self) -> bool:  # 让调用方可以 `if claim:`
        return self.claimed


_SELECT_COLUMNS = (
    "id, model_id, draft_revision, target_version, owner_instance_id, frozen_candidates, "
    "snapshot_json, state, attempt, lease_until, result_json, created_at, updated_at"
)


async def _fetch_one(conn: Any, sql: str, params: tuple[Any, ...]) -> Any:
    cur = await conn.execute(sql, params)
    return await cur.fetchone()


async def claim(
    db: Any,
    *,
    model_id: str,
    target_version: str,
    snapshot: dict[str, Any],
    draft_revision: int = 0,
    frozen_candidates: dict[str, Any] | list[dict[str, Any]] | None = None,
    owner_instance_id: str | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> Claim:
    """在**一条**事务里抢构建权（§4.14 第 ⑤ 步之前的那次写库）。

    规则（都是幂等要求推出来的）：

    - 没有该行 → 插入 pending 并直接进入 running（`attempt = 1`），`claimed=True`。
    - 已有行且已成功 → 不重做，`claimed=False`；调用方拿 `result_json` 当缓存用。
    - 已有行在 running 且租约未过期 → 别人在构建，`claimed=False`。
    - 已有行在 running 但租约过期 → 接管，`attempt + 1`（旧 attempt 的结果以后会被拒收）。
    - 已有行在 pending → 同一份草稿续跑，草稿变过则换新草稿，`attempt + 1`。
    - 已有行在 failed → **草稿变过**才用新草稿接管（`attempt + 1`）；草稿没变不自动重试
      （确定性失败自动重试会变成无限循环，重试策略在调度侧而不是意图里）。
    """
    oid = intent_id(model_id, target_version)
    now = timeutil.utcnow()
    lease = timeutil.shift_seconds(now, lease_seconds) if hasattr(timeutil, "shift_seconds") else None
    if lease is None:  # 兼容 timeutil 没有 shift_seconds 的版本
        from datetime import timedelta

        lease = now + timedelta(seconds=lease_seconds)
    candidates = _normalize_frozen_candidates(frozen_candidates)
    async with db.transaction() as conn:
        row = await _fetch_one(
            conn,
            "INSERT INTO dfc_build_intent "
            "(id, model_id, draft_revision, target_version, owner_instance_id, frozen_candidates, "
            " snapshot_json, state, attempt, lease_until, result_json, created_at, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s) "
            "ON CONFLICT DO NOTHING "
            f"RETURNING {_SELECT_COLUMNS}",
            (
                oid,
                model_id,
                int(draft_revision),
                target_version,
                owner_instance_id,
                Jsonb(candidates),
                Jsonb(dict(snapshot)),
                STATE_RUNNING,
                1,
                lease,
                now,
                now,
            ),
        )
        if row is not None:
            return Claim(intent=BuildIntent.from_row(row), claimed=True, reason=REASON_NEW)

        row = await _fetch_one(
            conn,
            f"SELECT {_SELECT_COLUMNS} FROM dfc_build_intent WHERE model_id = %s AND target_version = %s FOR UPDATE",
            (model_id, target_version),
        )
        if row is None:  # 并发下另一事务刚删掉，按「未抢到」返回，由调用方重试
            raise IntentError("intent_missing", f"意图 {model_id}@{target_version} 插入冲突却查不到行，请重试")
        existing = BuildIntent.from_row(row)
        if existing.state == STATE_SUCCEEDED:
            return Claim(intent=existing, claimed=False, reason=REASON_DONE)
        if existing.state == STATE_RUNNING:
            valid = existing.lease_until is not None and existing.lease_until > now
            if valid:
                return Claim(intent=existing, claimed=False, reason=REASON_RUNNING)
            reason = REASON_TAKEOVER
        else:  # pending 或 failed：同一份草稿就续跑，草稿变过就换新草稿接管
            # failed 也是终态，但只要**草稿变过**就必须能用新草稿接管：否则用户改完草稿
            # 再发布同一版本号时，这个版本号会永远停在 failed（B16）。
            same_draft = jsonx.canonical_digest(existing.snapshot_json) == jsonx.canonical_digest(snapshot)
            if same_draft:
                if existing.state == STATE_FAILED:
                    # 草稿没变：确定性失败不自动重试，重试策略在调度侧，不在意图里。
                    return Claim(intent=existing, claimed=False, reason=REASON_FAILED_EXISTS)
                reason = REASON_RESUME
            else:
                reason = REASON_REVISION_CHANGED

        cur = await conn.execute(
            "UPDATE dfc_build_intent SET state = %s, attempt = attempt + 1, owner_instance_id = %s, "
            f"frozen_candidates = %s, snapshot_json = %s, draft_revision = %s, lease_until = %s, updated_at = %s "
            "WHERE id = %s AND state IN ('pending', 'running', 'failed') "
            f"RETURNING {_SELECT_COLUMNS}",
            (
                STATE_RUNNING,
                owner_instance_id,
                Jsonb(candidates),
                Jsonb(dict(snapshot)),
                int(draft_revision),
                lease,
                now,
                existing.id,
            ),
        )
        updated = await cur.fetchone()
        if updated is None:  # 竞态：被别的事务抢先改了，按未抢到处理
            return Claim(intent=existing, claimed=False, reason=REASON_RUNNING)
        return Claim(intent=BuildIntent.from_row(updated), claimed=True, reason=reason)


async def heartbeat(
    db: Any, intent: BuildIntent, *, lease_seconds: int = DEFAULT_LEASE_SECONDS
) -> bool:
    """续租。返回 False 表示自己已经被接管（`attempt` 变了），必须停手。"""
    now = timeutil.utcnow()
    from datetime import timedelta

    lease = now + timedelta(seconds=lease_seconds)
    async with db.transaction() as conn:
        cur = await conn.execute(
            "UPDATE dfc_build_intent SET lease_until = %s, updated_at = %s "
            "WHERE id = %s AND attempt = %s AND state = %s RETURNING id",
            (lease, now, intent.id, intent.attempt, STATE_RUNNING),
        )
        return await cur.fetchone() is not None


async def finish(
    db: Any,
    intent: BuildIntent,
    *,
    ok: bool,
    result: dict[str, Any] | None = None,
    error: str | None = None,
) -> BuildIntent:
    """回填终态。

    两道围栏（§6.3、B16）：

    - `attempt`：租约过期被别人接管后，自己算出的结果**不能**覆盖新代际；
    - `state = running`：终态只能由本代际写**一次**。若已回填过，晚到的上报不许把
      `succeeded` 改写成 `failed`（反之亦然）——那会让同一个版本号的成功与失败互相覆盖，
      下游按 `result_json` 做的幂等判断全部失效（对照 `heartbeat` 的 state fence）。

    两道围栏都由条件 UPDATE 的 `RETURNING` 判定，不满足时抛 `IntentLost`（`kind="intent_lost"`）
    而不是静默忽略，让调用方知道自己的成果作废了。
    """
    now = timeutil.utcnow()
    payload = {
        "format": INTENT_FORMAT,
        "ok": bool(ok),
        "error": error,
        **dict(result or {}),
    }
    target = STATE_SUCCEEDED if ok else STATE_FAILED
    async with db.transaction() as conn:
        # 失败也要写终态：否则同一个版本号会永远卡在 running，谁也发不出去。
        cur = await conn.execute(
            "UPDATE dfc_build_intent SET state = %s, result_json = %s, lease_until = NULL, "
            f"updated_at = %s WHERE id = %s AND attempt = %s AND state = %s RETURNING {_SELECT_COLUMNS}",
            (target, Jsonb(payload), now, intent.id, intent.attempt, STATE_RUNNING),
        )
        row = await cur.fetchone()
        current = None
        if row is None:  # 没打到行：读一次现状，好让错误信息说清是「被接管」还是「已回填过」
            current = await _fetch_one(
                conn, "SELECT state, attempt FROM dfc_build_intent WHERE id = %s", (intent.id,)
            )
    if row is None:
        if current is None:
            raise IntentError(
                "intent_lost", f"意图 {intent.id} 已不存在（attempt={intent.attempt}），本次构建结果作废"
            )
        state = str(current["state"])
        attempt = int(current["attempt"] or 0)
        if attempt != intent.attempt:
            raise IntentError(
                "intent_lost",
                f"意图 {intent.id} 的 attempt={intent.attempt} 已被接管（当前 attempt={attempt}），"
                "本次构建结果作废（§6.3 旧代际上报拒收）",
            )
        raise IntentError(
            "intent_lost",
            f"意图 {intent.id} 的 attempt={intent.attempt} 已经回填过终态（state={state}），"
            f"本次 {'成功' if ok else '失败'}上报被拒收：终态只能由本代际写一次（§6.3）",
        )
    return BuildIntent.from_row(row)


async def load(db: Any, intent: str) -> BuildIntent | None:
    """按 id 读意图（只读，一条查询）。"""
    row = await db.fetch_one(
        f"SELECT {_SELECT_COLUMNS} FROM dfc_build_intent WHERE id = %s", (intent,)
    )
    return BuildIntent.from_row(row) if row is not None else None


async def find(db: Any, model_id: str, target_version: str) -> BuildIntent | None:
    """按 `(model_id, target_version)` 读意图——发布接口用它判断「是否已在构建」。"""
    row = await db.fetch_one(
        f"SELECT {_SELECT_COLUMNS} FROM dfc_build_intent WHERE model_id = %s AND target_version = %s",
        (model_id, target_version),
    )
    return BuildIntent.from_row(row) if row is not None else None


BuildFn = Callable[[BuildIntent], Any] | Callable[[BuildIntent], Awaitable[Any]]


@dataclass
class BuildOutcome:
    """一次「带意图的构建」的结果：谁抢到的、构建结果、是否命中缓存。"""

    intent: BuildIntent
    claimed: bool
    reason: str
    result: Any = None

    def to_json(self) -> dict[str, Any]:
        return {
            "intent_id": self.intent.id,
            "model_id": self.intent.model_id,
            "target_version": self.intent.target_version,
            "state": self.intent.state,
            "attempt": self.intent.attempt,
            "claimed": self.claimed,
            "reason": self.reason,
        }


async def run_build(
    db: Any,
    *,
    model_id: str,
    target_version: str,
    snapshot: dict[str, Any],
    draft_revision: int = 0,
    frozen_candidates: dict[str, Any] | list[dict[str, Any]] | None = None,
    owner_instance_id: str | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    build_fn: BuildFn | None = None,
    db_builder: Callable[[], Any] | None = None,
) -> BuildOutcome:
    """抢意图 → **事务外**构建 → 短事务回填。

    `build_fn` 可以是同步函数（`compile_snapshot`）也可以是协程；它拿到已落库的意图，
    按 §4.14 的 ①②③④ 干活（自检、schema、编译、落盘），**不允许**自己开事务。
    构建期间可以用 `heartbeat` 续租，但本函数不做自动续租——长时间构建该由调用方起
    后台任务续，避免在一个函数里塞调度逻辑。

    `db_builder`：构建函数如果需要自己读库（例如 `compile_model(db, ...)`），传一个
    返回 Database 的工厂，构建期间用它自己的连接；因为外部构建与意图事务**不能**共用
    连接池（同 §3.3 执行面与接口面连接池分离的道理）。
    """
    claim_result = await claim(
        db,
        model_id=model_id,
        target_version=target_version,
        snapshot=snapshot,
        draft_revision=draft_revision,
        frozen_candidates=frozen_candidates,
        owner_instance_id=owner_instance_id,
        lease_seconds=lease_seconds,
    )
    intent = claim_result.intent
    if not claim_result.claimed:
        return BuildOutcome(
            intent=intent, claimed=False, reason=claim_result.reason, result=intent.result_json
        )
    if build_fn is None:
        return BuildOutcome(intent=intent, claimed=True, reason=claim_result.reason, result=None)
    builder_db = db_builder() if db_builder is not None else None
    try:
        produced = build_fn(intent, builder_db) if builder_db is not None else build_fn(intent)
        if inspect.isawaitable(produced):
            produced = await produced
        payload = _result_payload(produced)
    except Exception as exc:  # 构建失败也要落终态，否则永远卡 running
        await finish(db, intent, ok=False, error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        if builder_db is not None and hasattr(builder_db, "close"):
            closer = builder_db.close()
            if inspect.isawaitable(closer):
                await closer
    intent = await finish(db, intent, ok=True, result=payload)
    return BuildOutcome(intent=intent, claimed=True, reason=claim_result.reason, result=produced)


def _result_payload(produced: Any) -> dict[str, Any]:
    """把编译产物折成 `result_json` 里那个可查的小对象（不塞整包）。

    只保留「查得到、对得上账」的记账字段：包 id、目标版本、三指纹、step 清单。
    整包（尤其 `steps[].operators` 与 schema 对象）不进 result_json ——
    §4.14 第 4 步已经把产物落盘，重复塞进 intent 表只会让这一行随时间膨胀。
    """
    if produced is None:
        return {}
    if isinstance(produced, dict):
        data = produced
    else:
        to_json = getattr(produced, "to_json", None)
        if not callable(to_json):
            return {"value": repr(produced)}
        data = to_json()
        if not isinstance(data, dict):
            return {"value": data}
    fingerprints = data.get("fingerprints") or {}
    steps = data.get("steps") or ()
    if isinstance(steps, dict):
        names = steps.keys()
    else:
        names = [getattr(item, "step_id", item) for item in steps]
    return {
        "package_id": data.get("package_id"),
        "target_version": data.get("target_version"),
        "fingerprints": dict(fingerprints),
        "steps": sorted(str(name) for name in names),
    }


__all__ = [
    "BuildIntent",
    "BuildOutcome",
    "Claim",
    "DEFAULT_LEASE_SECONDS",
    "INTENT_FORMAT",
    "IntentError",
    "STATE_FAILED",
    "STATE_PENDING",
    "STATE_RUNNING",
    "STATE_SUCCEEDED",
    "STATES",
    "claim",
    "find",
    "finish",
    "heartbeat",
    "intent_id",
    "load",
    "run_build",
]
