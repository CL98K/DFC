"""总线实时快照：有界最新样本 + 内存相邻样本短窗口 + 不可变快照缓存。

为什么有这个模块（P13 总线实时化）
----------------------------------
契约 §9.14 与《可观测性》§5.4、《部署与运维》§7 的权威口径是：

    「每 10 秒收样，只维护有界最新快照及内存相邻样本短窗口；不保存任何总线监控
    历史，不建时序表、历史聚合、监控保留或 GC。」

旧实现把样本写进时序表 `dfc_bus_metric_sample`、查询按 `from/to/resolution` 取历史桶、
还回显 `aggregation_json`——那是「历史监控」模型，与实时-only 目标直接冲突
（`docs/design/未决项.md` §4）。本模块是这条口径的唯一实现载体：

1. **不落库**：样本只进进程内存（`_rings`），进程重启即清空（契约要求「重启不补 0」）。
2. **有界**：每条 `(execution_id, leg)` 只留最近 `SAMPLE_RING` 个相邻样本；
   超过 `LEG_KEY_TTL_SECONDS` 没新样本的腿整条淘汰；键数超 `MAX_LEG_KEYS` 再按最旧淘汰。
3. **快照不可变**：`build()` 把当前内存样本固化成 `Snapshot`（含 `snapshot_id`），
   快照只保留 `SNAPSHOT_CACHE_MAX` 个、`SNAPSHOT_TTL_SECONDS` 秒；
   分页 cursor 绑定 `snapshot_id` + 授权/过滤指纹，快照淘汰或权限变化 → 409
   `bus.snapshot_stale`（不为分页保留历史快照）。
4. **未知 ≠ 0 / 陈旧 ≠ 0**：没有样本 → 该腿 DTO 不存在（`null`）；超过 30 秒没有新样本
   → `quality="stale"`、当前数值全部 `null`，只留 `sample_time`/`observed_at` 供算年龄。

与 `bus.py` 的分工：本模块只管「样本怎么存、快照怎么固化和淘汰、腿 DTO 怎么算」，
授权过滤、workspace 404、分页参数、错误码映射全部留在 `bus.py`。
"""

from __future__ import annotations

import hashlib
import logging
import math
import secrets
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable, Mapping, Sequence

from dfc.common.timeutil import now as _now

# --------------------------------------------------------------------------- #
# 常量：全部来自契约 / 可观测性 §5.4，不允许在别处再定义一份
# --------------------------------------------------------------------------- #
#: 契约：每 10 秒收样（快照桶宽 = 采样节拍）
SAMPLE_INTERVAL_SECONDS = 10
#: 契约：bus 超过 30s 没有新样本 → stale（数值 unknown/null，不填 0）
STALE_SECONDS = 30
#: 每腿保留的相邻样本数（10s 一采 ⇒ 约 50 秒短窗，用于同 epoch 首末差算窗口速率）
SAMPLE_RING = 6
#: 腿的存活期：超过这么久没有新样本，整条腿从内存淘汰（有界内存）
LEG_KEY_TTL_SECONDS = 900
#: 内存里最多保留多少条腿（execution × leg），超出按最旧样本淘汰
MAX_LEG_KEYS = 8192
#: 快照缓存：有界 LRU + TTL（cursor 只在这段窗口内可复用）
SNAPSHOT_CACHE_MAX = 8
SNAPSHOT_TTL_SECONDS = 60
#: 单快照最多固化的执行数：超过则不缓存快照（只服务当前请求，不下发 cursor）
SNAPSHOT_MAX_EXECUTIONS = 2048
#: 超查询预算时的安全重试提示（契约：安全详情只给 retry_after_s）
RETRY_AFTER_S = 10

# --------------------------------------------------------------------------- #
# 运行时生效值：默认常量 + 设置驱动（`bus_sample_interval_sec`，契约 §9.16）
#
# 设计口径（《可观测性》§4.1 / 《部署与运维》§3.2）：采样间隔与 stale 阈值是
# 「默认值」而不是写死的常量，每轮读取一次冻结设置修订后生效，且 `stale = 3 × interval`。
# 上面的 `SAMPLE_INTERVAL_SECONDS` / `STALE_SECONDS` 保持原值不动：`bus.py:45` 与
# `execution.py:64` 都在 import 时求值成别名，改成运行时可变量会让它们僵化。
# --------------------------------------------------------------------------- #
#: `bus_sample_interval_sec` 的取值区间（与 `setting.INT_RANGES` 同值）
INTERVAL_MIN_SECONDS = 1
INTERVAL_MAX_SECONDS = 60

_interval_seconds: int = SAMPLE_INTERVAL_SECONDS
_stale_seconds: int = STALE_SECONDS
_interval_source: str = "default"

log = logging.getLogger(__name__)


def configure(*, interval_seconds: int | None = None) -> dict[str, Any]:
    """设定本进程的收样节拍，`stale` 派生为 `3 × interval`。

    `interval_seconds=None` 表示恢复契约默认（10 秒）。越界不静默吞掉：夹到
    `[INTERVAL_MIN_SECONDS, INTERVAL_MAX_SECONDS]` 并在返回值里如实给出
    `requested/applied/clamped/reason`，由调用方决定是否记日志。
    """
    global _interval_seconds, _stale_seconds, _interval_source
    if interval_seconds is None:
        _interval_seconds = SAMPLE_INTERVAL_SECONDS
        _stale_seconds = STALE_SECONDS
        _interval_source = "default"
        return {
            "requested": None,
            "applied": _interval_seconds,
            "clamped": False,
            "reason": "",
            "source": _interval_source,
        }
    requested = int(interval_seconds)
    applied = requested
    reason = ""
    if applied < INTERVAL_MIN_SECONDS:
        applied = INTERVAL_MIN_SECONDS
        reason = f"bus_sample_interval_sec={requested} 小于下限 {INTERVAL_MIN_SECONDS}"
    elif applied > INTERVAL_MAX_SECONDS:
        applied = INTERVAL_MAX_SECONDS
        reason = f"bus_sample_interval_sec={requested} 超过上限 {INTERVAL_MAX_SECONDS}"
    _interval_seconds = applied
    _stale_seconds = 3 * applied
    _interval_source = "setting"
    return {
        "requested": requested,
        "applied": applied,
        "clamped": bool(reason),
        "reason": reason,
        "source": _interval_source,
    }


async def refresh(db: Any) -> dict[str, Any]:
    """从控制面设置里读一次 `bus_sample_interval_sec`，冻结到本次快照使用。

    每轮只读一次（`get_int` 缺行回落 `FULL_DEFAULTS`），读失败如实回落默认而不是
    假装生效——「读不到」与「默认值」在返回值 `source` 上可区分。
    """
    # 延迟导入：避免模块级循环依赖（setting → auth.audit 不反向依赖本模块）
    from dfc.services import setting

    try:
        value = await setting.get_int(db, "bus_sample_interval_sec")
    except Exception as exc:  # 库内数据损坏/连接问题：回落默认并在返回值里说明
        result = configure(interval_seconds=None)
        result["reason"] = f"读取 bus_sample_interval_sec 失败，回落默认：{exc}"
        result["source"] = "fallback"
        log.warning("总线采样节拍读取失败，回落默认 %s 秒：%s", SAMPLE_INTERVAL_SECONDS, exc)
        return result
    result = configure(interval_seconds=value)
    if result["clamped"]:
        log.warning("总线采样节拍越界已夹取：%s", result["reason"])
    return result


def sample_interval_seconds() -> int:
    """当前生效的收样节拍（秒）。"""
    return _interval_seconds


def stale_seconds() -> int:
    """当前生效的 stale 阈值（秒），恒为 `3 × sample_interval_seconds()`。"""
    return _stale_seconds


def interval_source() -> str:
    """当前节拍的来源：`default` / `setting` / `fallback`（诊断用）。"""
    return _interval_source


PRODUCER_LEG = "producer_broker"
CONSUMER_LEG = "broker_consumer"
LEGS = (PRODUCER_LEG, CONSUMER_LEG)

QUALITIES = ("fresh", "idle", "unknown", "stale", "blocked")
QUALITY_RANK = {"blocked": 0, "stale": 1, "unknown": 2, "fresh": 3, "idle": 4}

#: 陈旧时被置空的「当前数值」字段（时间戳与样本计数保留，供算年龄/覆盖）
_MASKED_ON_STALE = (
    "payload_bytes_total",
    "rows_total",
    "chunks_total",
    "payload_bytes_per_sec",
    "wire_bytes_total",
    "num_pending",
    "num_ack_pending",
    "oldest_unacked_age_s",
    "pending_messages",
    "lag",
    "window_payload_bytes",
    "window_rows",
    "window_chunks",
    "window_messages",
    "messages_per_sec",
    "covered_seconds",
    "bytes_per_sec",
)


# --------------------------------------------------------------------------- #
# 内存样本仓：{ (execution_id, leg): deque[样本] }
# --------------------------------------------------------------------------- #
_rings: dict[tuple[str, str], deque[dict[str, Any]]] = {}


def _key(sample: Mapping[str, Any]) -> tuple[str, str]:
    return str(sample.get("execution_id") or ""), str(sample.get("leg") or "")


def _stamp(sample: Mapping[str, Any]) -> datetime:
    value = sample.get("sample_time")
    return value if isinstance(value, datetime) else _now()


def _observed(sample: Mapping[str, Any]) -> datetime:
    value = sample.get("observed_at")
    return value if isinstance(value, datetime) else _stamp(sample)


def _prune(at: datetime | None = None) -> None:
    """淘汰过期腿（有界内存）：太久没有新样本的 `(execution_id, leg)` 整条丢弃。"""
    moment = at or _now()
    for key in list(_rings):
        ring = _rings[key]
        if not ring or (moment - _stamp(ring[-1])).total_seconds() > LEG_KEY_TTL_SECONDS:
            del _rings[key]


def _enforce_key_cap() -> None:
    if len(_rings) <= MAX_LEG_KEYS:
        return
    ordered = sorted(_rings.items(), key=lambda item: _stamp(item[1][-1]))
    for key, _ring in ordered[: len(_rings) - MAX_LEG_KEYS]:
        del _rings[key]


def reset() -> None:
    """清空全部内存样本与快照（进程重启等价；测试每个用例也用它隔离）。"""
    _rings.clear()
    _snapshots.clear()
    _builds.clear()


def remember(rows: Iterable[Mapping[str, Any]]) -> int:
    """把规范化后的样本放进短窗口，返回真正被接收的条数。

    - 同一 `(execution_id, leg)`、**同** `sample_time` 的重送就地替换（幂等）；
    - 比窗口里最新样本更旧的样本直接拒收（乱序重放不得覆盖更新的观测）；
    - 永不写库：本函数只碰进程内存。
    """
    accepted = 0
    for row in rows:
        key = _key(row)
        if not key[0] or key[1] not in LEGS:
            continue
        stamp = _stamp(row)
        ring = _rings.get(key)
        if ring is None:
            ring = deque(maxlen=SAMPLE_RING)
            _rings[key] = ring
        if ring:
            newest = _stamp(ring[-1])
            if stamp < newest:
                continue
            if stamp == newest:
                ring[-1] = dict(row)
                accepted += 1
                continue
        ring.append(dict(row))
        accepted += 1
    _prune()
    _enforce_key_cap()
    return accepted


def samples(execution_id: str, leg: str) -> list[dict[str, Any]]:
    """该腿当前的相邻样本短窗口（由旧到新）；没有样本返回空列表。"""
    ring = _rings.get((execution_id, leg))
    return list(ring) if ring else []


def leg_keys() -> list[tuple[str, str]]:
    """当前内存里的 `(execution_id, leg)` 列表（测试/诊断用，只读快照）。"""
    return list(_rings)


def latest_sample_time() -> datetime | None:
    """内存里最新的 `sample_time`（健康检查用：等价于旧实现查 `max(observed_at)`）。"""
    newest: datetime | None = None
    for ring in _rings.values():
        if ring:
            stamp = _stamp(ring[-1])
            if newest is None or stamp > newest:
                newest = stamp
    return newest


# --------------------------------------------------------------------------- #
# 腿 DTO：窗口值只用「同 counter_epoch 首末累计差 ÷ 有效覆盖秒数」
# --------------------------------------------------------------------------- #
def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _delta(last: Mapping[str, Any], first: Mapping[str, Any], field: str) -> int | None:
    """同 epoch 首末累计差；端点缺失或倒退 → `null`（不补 0）。"""
    tail = _int_or_none(last.get(field))
    head = _int_or_none(first.get(field))
    if tail is None or head is None:
        return None
    return tail - head if tail >= head else None


def worst_quality(values: Sequence[str | None]) -> str:
    """按 `QUALITY_RANK` 取最差质量（`None` 忽略；全空 → unknown）。"""
    picked: str | None = None
    for value in values:
        if not value:
            continue
        if picked is None or QUALITY_RANK.get(value, 99) < QUALITY_RANK.get(picked, 99):
            picked = value
    return picked or "unknown"


def _age_seconds(sample: Mapping[str, Any], at: datetime) -> float | None:
    """样本年龄：用服务器侧的 `sample_time`（客户端 `observed_at` 不参与判定）。"""
    stamp = sample.get("sample_time")
    if not isinstance(stamp, datetime):
        return None
    return (at - stamp).total_seconds()


def leg_dto(leg: str, ring: Sequence[Mapping[str, Any]], *, at: datetime | None = None) -> dict[str, Any]:
    """一条腿的对外 DTO；所有不可证字段是 `null`，陈旧时当前数值一律 `null`。"""
    moment = at or _now()
    last = ring[-1]
    epoch = last.get("counter_epoch")
    if epoch is None:
        # 契约 `docs/design/接口契约.md:2010`：计数器 reset 会换 epoch，只有同代的
        # 两个样本才能相减。epoch 未知（null）时无法证明同代——旧实现把「都是 null」
        # 的样本当成同一窗口，跨 reset 的计数器会被算成一个巨大的窗口增量。
        same_epoch = [last]
    else:
        same_epoch = [row for row in ring if row.get("counter_epoch") == epoch]
    first = same_epoch[0]
    sample_count = len(same_epoch)
    has_pair = len(same_epoch) >= 2

    covered: float | None = None
    if has_pair:
        head_at = first.get("window_start")
        tail_at = last.get("window_end")
        if isinstance(head_at, datetime) and isinstance(tail_at, datetime):
            seconds = (tail_at - head_at).total_seconds()
            covered = seconds if seconds > 0 else None

    window_bytes = _delta(last, first, "payload_bytes_total") if has_pair else None
    window_rows = _delta(last, first, "rows_total") if has_pair else None
    window_chunks = _delta(last, first, "chunks_total") if has_pair else None

    rate = None
    if window_bytes is not None and covered:
        rate = window_bytes / covered
    # 算不出来就是 null：客户端上报的 `payload_bytes_per_sec` 只是它自己的估计值，
    # 只做透传（契约 `:2010`「未观测、不可证明的指标为 null」，见
    # `tests/integration/test_bus_api.py:8`）。旧实现在这里回落，把「不可证」
    # 说成了「已测」，首页速率会跟着上报端的口径漂。

    expected_samples = 1
    if covered:
        expected_samples = max(1, int(math.ceil(covered / sample_interval_seconds())))
    missing = max(expected_samples - sample_count, 0)

    num_pending = _int_or_none(last.get("num_pending"))
    num_ack_pending = _int_or_none(last.get("num_ack_pending"))
    lag = None
    if num_pending is not None or num_ack_pending is not None:
        lag = (num_pending or 0) + (num_ack_pending or 0)

    quality = str(last.get("quality") or "unknown")
    quality_reason = last.get("quality_reason")
    age = _age_seconds(last, moment)
    if age is not None and age > stale_seconds():
        # blocked 不能豁免过期：样本停了就不可证（契约 `:2002` 的 stale 定义是
        # 「3 × 采样节拍无新样本 → 当前数值 unknown/null」，没有给 blocked 开例外）。
        # 否则一个卡死在上报端的链路会永远顶着 blocked 和一份过期数值。
        # 契约：stale = 3 × 采样节拍（默认 30 秒）无新样本 → stale，当前数值 unknown/null（不续心跳、不填 0）
        quality = "stale"
        quality_reason = "sample_not_updated"

    dto: dict[str, Any] = {
        "leg": leg,
        "placement_revision": _int_or_none(last.get("placement_revision")),
        "counter_epoch": epoch,
        "report_seq": _int_or_none(last.get("report_seq")),
        "sample_time": _text(last.get("sample_time")),
        "observed_at": _text(last.get("observed_at")),
        "window_start": _text(last.get("window_start")),
        "window_end": _text(last.get("window_end")),
        "payload_bytes_total": _int_or_none(last.get("payload_bytes_total")),
        "rows_total": _int_or_none(last.get("rows_total")),
        "chunks_total": _int_or_none(last.get("chunks_total")),
        "payload_bytes_per_sec": _float_or_none(last.get("payload_bytes_per_sec")),
        "wire_bytes_total": _int_or_none(last.get("wire_bytes_total")),
        "num_pending": num_pending,
        "num_ack_pending": num_ack_pending,
        "oldest_unacked_age_s": _float_or_none(last.get("oldest_unacked_age_s")),
        "quality": quality,
        "quality_reason": quality_reason,
        # 兼容别名：旧字段名 pending_messages 只是 num_pending 的别名
        "pending_messages": num_pending,
        # 积压 ≠ 延迟：lag 是合成量，但仍是条数，不与 age 混用
        "lag": lag,
        "window_payload_bytes": window_bytes,
        "window_rows": window_rows,
        "window_chunks": window_chunks,
        # broker 侧未提供消息计数（逻辑块 ≠ 消息），不可证即 null
        "window_messages": None,
        "messages_per_sec": None,
        "covered_seconds": covered,
        "sample_count": sample_count,
        "expected_samples": expected_samples,
        "missing_samples": missing,
        "bytes_per_sec": rate,
    }
    if quality == "stale":
        for field in _MASKED_ON_STALE:
            dto[field] = None
    return dto


def _text(value: Any) -> str | None:
    """时间戳转 ISO-8601（UTC，Z 结尾）；非时间值原样返回 `None`。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        from dfc.common.timeutil import fmt

        return fmt(value)
    return str(value)


# --------------------------------------------------------------------------- #
# 不可变快照 + 有界 LRU 缓存
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Snapshot:
    """某一采样桶的固化视图（不随时间变化，供分页 cursor 绑定）。"""

    snapshot_id: str
    bucket: int
    sampled_at: datetime | None
    quality: str
    quality_reason: str | None
    scope_fingerprint: str
    executions: tuple[str, ...]
    legs: dict[str, dict[str, dict[str, Any]]]
    #: `placements[execution_id][leg] = {producer_node_id, broker_id, consumer_node_id}`：
    #: 节点钻取要用它判断「这台机器在哪条腿上」，但它不进对外 DTO（避免泄露目标地址）
    placements: dict[str, dict[str, dict[str, Any]]]
    series: int
    #: 是否留在有界快照缓存里（False ⇒ 不下发 cursor，只能按 page/size 重取）
    retained: bool
    #: 采样桶建立时刻（TTL 判定基准）
    built_at: datetime


_snapshots: OrderedDict[str, Snapshot] = OrderedDict()
#: 同桶同指纹的同一次构建（幂等：本进程内只固化一份，不为同一请求建第二份）
_builds: dict[tuple[int, str], Snapshot] = {}

#: 本进程的启动代：不可复用（重启/另一实例必然不同），进 `snapshot_id` 让旧 cursor 失效
_INCIDENT: str = secrets.token_hex(8)
#: 启动代内的快照序列：单调递增，同进程内不同构建不会撞 id
_SEQUENCE: int = 0


def start_incarnation() -> str:
    """当前进程的启动代 token（诊断/日志用；不可复用、不进任何持久化）。"""
    return _INCIDENT


def fingerprint(*parts: Any) -> str:
    """授权 scope + 过滤条件的指纹：cursor 只对「同样的授权与过滤」有效。"""
    payload = "\x1f".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _bucket_of(moment: datetime) -> int:
    return int(moment.timestamp() // sample_interval_seconds())


def _expire(at: datetime) -> None:
    for snapshot_id, snapshot in list(_snapshots.items()):
        if (at - snapshot.built_at).total_seconds() > SNAPSHOT_TTL_SECONDS:
            _snapshots.pop(snapshot_id, None)
    for key, snapshot in list(_builds.items()):
        if (at - snapshot.built_at).total_seconds() > SNAPSHOT_TTL_SECONDS:
            _builds.pop(key, None)


def build(
    execution_ids: Sequence[str],
    *,
    scope_fingerprint: str,
    at: datetime | None = None,
) -> Snapshot:
    """固化当前内存样本为快照（同桶同指纹幂等，不产生第二份数据）。

    `execution_ids` 必须是**已按授权过滤并排序**的列表（授权在 `bus.py` 完成）：
    本模块不做任何可见性判断，也不认识 workspace。
    """
    moment = at or _now()
    _prune(moment)
    _expire(moment)
    bucket = _bucket_of(moment)
    cache_key = (bucket, scope_fingerprint)
    cached = _builds.get(cache_key)
    if cached is not None:
        return cached

    global _SEQUENCE
    _SEQUENCE += 1

    ordered = tuple(sorted(execution_ids))
    capped = ordered[:SNAPSHOT_MAX_EXECUTIONS]
    retained = len(capped) == len(ordered)

    legs: dict[str, dict[str, dict[str, Any]]] = {}
    placements: dict[str, dict[str, dict[str, Any]]] = {}
    sampled_at: datetime | None = None
    quality_values: list[str | None] = []
    reasons: list[str | None] = []
    series = 0
    for execution_id in capped:
        per_execution: dict[str, dict[str, Any]] = {}
        node_ids: dict[str, dict[str, Any]] = {}
        for leg in LEGS:
            ring = _rings.get((execution_id, leg))
            if not ring:
                continue
            dto = leg_dto(leg, ring, at=moment)
            per_execution[leg] = dto
            newest = ring[-1]
            node_ids[leg] = {
                "producer_node_id": newest.get("producer_node_id"),
                "broker_id": newest.get("broker_id"),
                "consumer_node_id": newest.get("consumer_node_id"),
            }
            series += 1
            quality_values.append(dto["quality"])
            reasons.append(dto.get("quality_reason"))
            observed = ring[-1].get("observed_at")
            if isinstance(observed, datetime) and (sampled_at is None or observed > sampled_at):
                sampled_at = observed
        if per_execution:
            legs[execution_id] = per_execution
            placements[execution_id] = node_ids

    quality = worst_quality(quality_values) if quality_values else "unknown"
    quality_reason = None
    if quality_values:
        quality_reason = next((reason for reason in reversed(reasons) if reason), None)
    else:
        quality_reason = "no_samples"

    snapshot = Snapshot(
        snapshot_id=f"{bucket}-{scope_fingerprint}-{_INCIDENT}-{_SEQUENCE}",
        bucket=bucket,
        sampled_at=sampled_at,
        quality=quality,
        quality_reason=quality_reason,
        scope_fingerprint=scope_fingerprint,
        executions=capped,
        legs=legs,
        placements=placements,
        series=series,
        retained=retained,
        built_at=moment,
    )
    if retained:
        _builds[cache_key] = snapshot
        _snapshots[snapshot.snapshot_id] = snapshot
        _snapshots.move_to_end(snapshot.snapshot_id)
        while len(_snapshots) > SNAPSHOT_CACHE_MAX:
            dropped, _value = _snapshots.popitem(last=False)
            for key in [k for k, value in _builds.items() if value.snapshot_id == dropped]:
                _builds.pop(key, None)
    return snapshot


def load(snapshot_id: str, *, at: datetime | None = None) -> Snapshot | None:
    """按 `snapshot_id` 取回仍被保留的快照；已淘汰/过期返回 `None`（调用方回 409）。"""
    moment = at or _now()
    _expire(moment)
    snapshot = _snapshots.get(snapshot_id)
    if snapshot is None:
        return None
    _snapshots.move_to_end(snapshot_id)
    return snapshot


def encode_cursor(snapshot_id: str, offset: int) -> str:
    """cursor = `snapshot_id.offset`：绑定快照，不携带任何历史数据。

    `snapshot_id` 已含「启动代 + 序列」（`build()` 生成），所以重启或换实例后同一
    采样桶同指纹也不会复用旧 id：旧 cursor 在 `load()` 里取不到 → 上层 409。
    """
    return f"{snapshot_id}.{max(offset, 0)}"


def decode_cursor(cursor: str) -> tuple[str, int]:
    """解析 cursor；格式非法 → `ValueError`（调用方映射 400 common.bad_param）。"""
    head, _, tail = str(cursor).rpartition(".")
    if not head or not tail:
        raise ValueError("cursor 不是合法分页游标")
    try:
        offset = int(tail, 10)
    except ValueError:
        raise ValueError("cursor 不是合法分页游标") from None
    if offset < 0:
        raise ValueError("cursor 不是合法分页游标")
    return head, offset


def snapshot_ids() -> list[str]:
    """当前保留的快照 id（测试/诊断用）。"""
    return list(_snapshots)
