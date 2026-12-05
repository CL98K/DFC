"""心跳策略快照的纯逻辑层（`dfc_node.heartbeat_policy` / `dfc_exec_step.heartbeat_policy`）。

设计依据：

- `docs/design/数织云DFC架构设计.md:3696`：节点与执行步骤**共用**同一闭合结构
  `{revision, node_period_seconds, task_period_seconds, missing_times,
  node_timeout_seconds, task_timeout_seconds}`，全部为可存储正整数；
  `timeout = period × missing_times`；任务周期必须**小于**节点周期；
  「建立在线周期及授租时分别原子写入完整快照；**无快照不能上线、不能授租**」。
- `docs/design/数织云DFC架构设计.md:1054-1063`：节点心跳 60 s、缺 3 次 → 180 s 判失联；
  任务心跳 30 s → 90 s 判 LOST；扫描 10 s 另计。「现存周期/租约沿用原值，设置更新只用于
  新在线周期/新租约，不能追溯缩短」；「节点重新登记或受控重新建立在线周期时原子固定新修订；
  任务父进程在授租回执中取得固定周期」。
- `docs/design/接口契约.md` 的 17 个业务键含 `heartbeat_node=60` / `heartbeat_task=30` /
  `missing_times=3`，并交叉校验 `heartbeat_task < heartbeat_node`。

本模块**只做纯逻辑**：快照的构造、校验、过期判定，以及「从 `dfc_setting` 读当前修订」
这一条读路径。写库由调用方负责，并且必须与自己的状态写入在**同一事务**里：

- 节点上线/恢复：`dfc/services/node/identity.py::_advance_node_sample`（`pending|lost → online`
  的同一条 UPDATE 里 `COALESCE(heartbeat_policy, <快照>)`）；
- 步骤授租：`dfc/runtime/worker/dispatch.py::lease_pending_steps`（`status='leased'`
  的同一条 UPDATE 里写 `heartbeat_policy`）。

为什么快照要冻结而不是每次现读：设计 :1054-1063 明确「现存周期/租约沿用原值」，
配置被调小不能追溯缩短已经在跑的在线周期与租约，否则一次设置误操作会把健康节点/健康任务
成批判死。

未决（如实记录）：`revision` 取「三个心跳键的 `max(revision)`」，而 `setting.revision()`
取全部业务键的 `max(revision)`；两者只在「只改过非心跳键」时不同。快照只需要能说明
「这份冻结值来自哪一版心跳配置」，故取前者；`0` 是 `dfc_setting.revision` 的初始值
（`bootstrap.ensure_settings` 以 `revision=0` 补齐默认值），因此 `revision` 允许为 0，
其余五键必须是正整数。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services import setting as setting_service

#: 快照的**闭合**结构（顺序即文档顺序）。多一个键、少一个键都不合法。
POLICY_KEYS: tuple[str, ...] = (
    "revision",
    "node_period_seconds",
    "task_period_seconds",
    "missing_times",
    "node_timeout_seconds",
    "task_timeout_seconds",
)

#: 快照来源设置键（架构 :1054-1063 的两个心跳周期 + 缺失次数）
SETTING_KEYS: tuple[str, ...] = ("heartbeat_node", "heartbeat_task", "missing_times")

#: 心跳配置不可用（缺键/非整数/越界/交叉校验不过）时对外拒绝的统一错误码。
#: 复用契约已登记的 `setting.config_not_ready`（409「PG保留键缺失或非法，受控迁移/修正
#: 尚未完成」），不新增错误码：这里确实就是「配置未就绪，不能据此建立周期」。
CONFIG_NOT_READY = "setting.config_not_ready"


class HeartbeatPolicyError(ValueError):
    """快照结构/数值不合法（缺键、多余键、非整数、算术不自洽、周期倒挂）。"""


# --------------------------------------------------------------------------- #
# 构造与校验（纯函数）
# --------------------------------------------------------------------------- #
def _int_strict(name: str, value: Any) -> int:
    """只接受 JSON 整数：拒绝 bool（`True == 1`）与浮点/字符串（不猜意图）。"""
    if isinstance(value, bool) or not isinstance(value, int):
        raise HeartbeatPolicyError(f"{name} 必须是整数：{value!r}")
    return value


def build_policy(
    *,
    revision: int,
    node_period_seconds: int,
    task_period_seconds: int,
    missing_times: int,
) -> dict[str, int]:
    """按四个源值算出**完整**六键快照（两个 timeout 由 `period × missing_times` 推导）。

    推导而不是让调用方填，是为了让「timeout 与 period/missing_times 对不上」这种
    数据在写入前就不可能存在（架构 :3696 的等式是硬约束，不是展示口径）。
    """
    policy = {
        "revision": _int_strict("revision", revision),
        "node_period_seconds": _int_strict("node_period_seconds", node_period_seconds),
        "task_period_seconds": _int_strict("task_period_seconds", task_period_seconds),
        "missing_times": _int_strict("missing_times", missing_times),
        "node_timeout_seconds": node_period_seconds * missing_times,
        "task_timeout_seconds": task_period_seconds * missing_times,
    }
    return validate_policy(policy)


def validate_policy(policy: Any) -> dict[str, int]:
    """校验并规范化一份快照，返回**新的** dict（不改调用方对象）。

    校验项（全部来自架构 :3696，缺一不可）：

    1. 闭合结构：键集合必须**恰好**是 `POLICY_KEYS`（多键=别处塞了私有字段，
       少键=不完整快照，两者都不能当快照用）；
    2. 整数：六个值都要是 JSON 整数，bool/浮点/字符串一律不接受（`True == 1`
       混进来会让 `missing_times` 变成 1 而看不出错）；
    3. 正数：`revision >= 0`（0 是 `dfc_setting` 的初始修订），其余五键 `>= 1`；
    4. 算术自洽：`node_timeout_seconds == node_period_seconds × missing_times`，
       `task_timeout_seconds == task_period_seconds × missing_times`；
    5. 周期次序：`task_period_seconds < node_period_seconds`（否则任务故障会晚于整机
       失联被发现，监控就失去意义——与 `PUT /settings` 的交叉校验同一口径）。

    违反任一条抛 `HeartbeatPolicyError`；不返回「修好的」快照，也不静默补默认值：
    坏快照必须被调用方拒绝（无快照=不可调度），不能被猜成一份看似合法的值。
    """
    if not isinstance(policy, Mapping):
        raise HeartbeatPolicyError(f"心跳策略快照必须是 JSON 对象：{type(policy).__name__}")
    keys = set(policy)
    missing = [key for key in POLICY_KEYS if key not in keys]
    extra = sorted(keys - set(POLICY_KEYS))
    if missing:
        raise HeartbeatPolicyError("心跳策略快照缺键：" + "、".join(missing))
    if extra:
        raise HeartbeatPolicyError("心跳策略快照有多余键（闭合结构）：" + "、".join(extra))

    values = {key: _int_strict(key, policy[key]) for key in POLICY_KEYS}
    if values["revision"] < 0:
        raise HeartbeatPolicyError(f"revision 不能为负：{values['revision']}")
    for key in POLICY_KEYS[1:]:
        if values[key] < 1:
            raise HeartbeatPolicyError(f"{key} 必须是正整数：{values[key]}")
    for prefix in ("node", "task"):
        period = values[f"{prefix}_period_seconds"]
        expected = period * values["missing_times"]
        actual = values[f"{prefix}_timeout_seconds"]
        if actual != expected:
            raise HeartbeatPolicyError(
                f"{prefix}_timeout_seconds 必须等于 {prefix}_period_seconds × missing_times"
                f"（{period} × {values['missing_times']} = {expected}，实际 {actual}）"
            )
    if not values["task_period_seconds"] < values["node_period_seconds"]:
        raise HeartbeatPolicyError(
            f"任务心跳周期({values['task_period_seconds']}s)必须小于节点心跳周期"
            f"({values['node_period_seconds']}s)"
        )
    return values


def normalize_policy(policy: Any) -> dict[str, int] | None:
    """`None`（无快照）原样返回 `None`；有值则校验并规范化。

    调用方用它区分两件事：**没有快照**（不能上线/不能授租/不能判失联）与
    **快照坏了**（同上，但必须报错或告警，不能当正常值用）。
    """
    if policy is None:
        return None
    return validate_policy(policy)


def node_timeout_seconds(policy: Any) -> int:
    """节点失联判据秒数（`node_timeout_seconds`，架构 :3696「timeout = period × missing_times」）。"""
    return validate_policy(policy)["node_timeout_seconds"]


def task_timeout_seconds(policy: Any) -> int:
    """任务失联判据秒数（`task_timeout_seconds`）。"""
    return validate_policy(policy)["task_timeout_seconds"]


def is_expired(
    policy: Any,
    last_heartbeat_at: datetime | None,
    now: datetime | None = None,
) -> bool:
    """节点在线周期是否已按**冻结的** `node_timeout_seconds` 过期。

    与 `dfc/services/node/coordinator.py::sweep` 的 SQL 判定等价（那里逐行按
    `heartbeat_policy->>'node_timeout_seconds'` 比较，不是全局常量），本函数是它的
    参考实现，测试用它钉住语义。

    - `policy is None`：**没有快照 → 既不判活也不判死**，返回 `False`，
      调度侧按「无快照不可调度」处理（架构 :3696）；
    - `last_heartbeat_at is None`：从没记过心跳的行由调用方决定退回哪一列
      （`sweep` 退回 `registered_at`），本函数不猜，返回 `False`；
    - `>= 超时` 即过期（文档口径「满 N 秒」）。

    时间比较统一按 UTC 瞬时：naive datetime 视为 UTC（库内 TIMESTAMPTZ 一律带时区，
    naive 只会来自测试构造）。
    """
    normalized = normalize_policy(policy)
    if normalized is None or last_heartbeat_at is None:
        return False
    moment = _as_utc(now or timeutil.utcnow())
    last = _as_utc(last_heartbeat_at)
    return (moment - last).total_seconds() >= float(normalized["node_timeout_seconds"])


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


# --------------------------------------------------------------------------- #
# 读设置（同一事务内）
# --------------------------------------------------------------------------- #
def _is_database(handle: Any) -> bool:
    """`dfc.store.pg.Database` 有 `fetch_all`；`psycopg.AsyncConnection` 没有。"""
    return callable(getattr(handle, "fetch_all", None))


async def _fetch_all(
    handle: Any, sql: str, params: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    if _is_database(handle):
        return [dict(row) for row in await handle.fetch_all(sql, params)]
    cursor = await handle.execute(sql, params)
    return [dict(row) for row in await cursor.fetchall()]


async def read_settings(handle: Any) -> dict[str, int]:
    """在调用方的事务里读三个心跳设置键 → `{heartbeat_node, heartbeat_task, missing_times, revision}`。

    **缺失不猜默认值**：与 `dfc/services/setting.py::_retention_problem` 同一口径——
    `SETTING_DEFAULTS` 只服务于受控迁移的一次性补齐，运行期缺行意味着配置被删或迁移没跑完，
    此时按默认值建在线周期就是伪造配置。缺行/非整数/超出 `INT_RANGES`/周期倒挂一律
    抛 409 `setting.config_not_ready`，调用方据此**拒绝上线**（架构 :3696「无快照不能上线」）。

    这里是只读的一次 `SELECT ... WHERE key = ANY(...)`：同一事务里的读是一致的，
    不需要 `FOR UPDATE`（快照写入是 `COALESCE(heartbeat_policy, 新值)`，并发报告只会
    都算出同一份值，先写者胜，不会互相覆盖）。
    """
    rows = await _fetch_all(
        handle,
        "SELECT key, value, revision FROM dfc_setting WHERE key = ANY(%s)",
        (list(SETTING_KEYS),),
    )
    raw = {str(row["key"]): row for row in rows}
    values: dict[str, int] = {}
    problems: dict[str, str] = {}
    for key in SETTING_KEYS:
        row = raw.get(key)
        if row is None:
            problems[key] = "缺失"
            continue
        text = str(row.get("value") or "").strip()
        try:
            number = int(text, 10)
        except (TypeError, ValueError):
            problems[key] = f"值 {text!r} 不是整数"
            continue
        low, high = setting_service.INT_RANGES[key]
        if not low <= number <= high:
            problems[key] = f"值 {number} 超出允许范围 {low}..{high}"
            continue
        values[key] = number
    if problems:
        raise ApiError(
            CONFIG_NOT_READY,
            "心跳配置尚未就绪："
            + "；".join(f"{key} {reason}" for key, reason in problems.items())
            + "。无可靠心跳配置不能建立在线周期或授租（架构设计 :3696）",
            data={"keys": sorted(problems), "problems": problems},
        )
    if not values["heartbeat_task"] < values["heartbeat_node"]:
        raise ApiError(
            CONFIG_NOT_READY,
            f"心跳配置不合法：任务心跳周期({values['heartbeat_task']}s)必须小于"
            f"节点心跳周期({values['heartbeat_node']}s)，否则任务故障会晚于整机失联被发现",
            data={"keys": ["heartbeat_node", "heartbeat_task"]},
        )
    values["revision"] = max(int(row.get("revision") or 0) for row in raw.values())
    return values


async def snapshot_from_settings(handle: Any) -> dict[str, int]:
    """读当前设置并冻结成**完整六键**快照（调用方必须在同一事务里原子写入）。

    失败即抛 409 `setting.config_not_ready`——这正是「无快照不能上线、不能授租」的
    实现：拿不到可靠配置就没有快照，调用方必须拒绝上线/拒绝授租，不能静默用默认值。

    `revision` 口径见模块 docstring（三个心跳键的 `max(revision)`）。
    """
    values = await read_settings(handle)
    return build_policy(
        revision=values["revision"],
        node_period_seconds=values["heartbeat_node"],
        task_period_seconds=values["heartbeat_task"],
        missing_times=values["missing_times"],
    )
