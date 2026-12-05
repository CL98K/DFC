"""节点上报 -> 总线样本（内存有界快照写入方，P13 总线实时化）。

背景（为什么这个模块现在不写库了）
----------------------------------
契约 §9.14 与《可观测性》§5.4、《部署与运维》§7 的权威口径是「每 10 秒收样，只维护
有界最新快照及内存相邻样本短窗口；不保存任何总线监控历史，不建时序表、历史聚合、
监控保留或 GC」。旧实现把样本写进时序表 `dfc_bus_metric_sample` 再按
`from/to/resolution` 查历史桶，属于「历史监控」，与实时-only 目标冲突
（`docs/design/未决项.md` §4）。因此本模块只做三件事：

1. 把节点上报的 `broker_observations` 逐条**严格校验**成规范化样本；
2. 用 `dfc_execution.workspace_id` 权威纠正样本归属（不信任上报里的 workspace）；
3. 交给 `bus_snapshot.remember(...)` 放进进程内存的相邻样本短窗口。

**不写任何表**：不建时序表、不留历史、没有 GC；进程重启窗口即清空（契约要求
「重启不补 0」）。`conn` 参数仍然保留并只用于只读校验，是为了不改调用点
（`dfc/services/node/identity.py::_ingest_bus_samples` 依赖现有签名与本模块的
事务边界：不 begin / 不 commit / 不 rollback）。

调用契约（identity.py 里已经这样接线，不要改）
--------------------------------------------
    written = bus_ingest.ingest_broker_observations(        # 同步事务
        conn, node_id=..., identity=..., report_seq=..., payload=..., received_at=...,
    )
    written = await bus_ingest.ingest_broker_observations_async(...)   # 异步句柄

- 返回：实际进入短窗口的样本条数（同 `(execution_id, leg)` 同 `sample_time` 的重送就地
  覆盖、更旧的重放被拒收）；
- 校验不过 -> 抛 `BusIngestRejected`。调用方应 `except` 后跳过样本、记日志；
  **不要**让它变成 500。

几条不可破的口径（与 bus.py / 契约 §9.14 DTO 对齐）
-------------------------------------------------
1. **绝不写假样本**：枚举非法、负数、窗口倒置、缺必填身份字段 -> 拒绝整份上报
   （先全量校验再入库，任何一条非法都不会留下半份数据）。
2. **`sample_time` 只用服务器收到时间**：`received_at` 按收样节拍（固定 10 秒）向下取整；
   上报里的 `observed_at` 只作参考值写入样本，绝不参与陈旧判定（客户端时钟不能
   把样本算成 fresh 或塞进历史）。上报的 `resolution` 只作标签保留，不参与取整，
   否则 60s/1h 分辨率的报告一进来就会超过 30 秒的 stale 阈值。
3. **未知 != 0**：缺 `payload_bytes_total`（两腿速率的分母）-> `quality='unknown'` +
   `quality_reason='payload_bytes_total_missing'`，数值字段保持 `null`；上报方没给
   `quality` -> `unknown/quality_missing`。任何情况下都不把缺失量填 0。
4. **不落 `aggregation_json`**：契约明确响应里不再有 `aggregation_json`/历史聚合，
   样本里的该键只在内存里保留兼容，不参与任何计算，也不再进任何表。
"""

from __future__ import annotations

import logging
import math
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

from dfc.common import timeutil
from dfc.services.system import bus_snapshot

log = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# 常量：枚举直接照抄 0020_bus_alert_ops.sql 的 CHECK 与 bus.py 的服务端口径
# --------------------------------------------------------------------------- #
#: 0020_bus_alert_ops.sql `ck_bus_resolution`：resolution IN ('10s','60s','1h')
RESOLUTIONS = ("10s", "60s", "1h")
RESOLUTION_SECONDS = {"10s": 10, "60s": 60, "1h": 3600}

#: `sample_time` 的取整桶标签：取「服务器收样节拍」这一档。
#:
#: 实际桶宽**不**取 `RESOLUTION_SECONDS[SAMPLE_BUCKET_RESOLUTION]`，而是取当前生效的
#: `bus_snapshot.sample_interval_seconds()`（来自设置 `bus_sample_interval_sec`，
#: 默认 10 秒）。`bucket_floor(..., seconds=...)` 显式传入，就是这条口径的落点。
#:
#: 为什么不按上报的 `resolution` 取整：`sample_time` 是"服务器何时收到这条观测"的时刻戳，
#: 契约 §9.14 的口径是「每 N 秒收样（默认 10），stale = 3 × N 无新样本才标 stale」。
#: 若按 60s/1h 桶取整，样本一进来就已经比 now 旧最多 60s/3600s，`bus_snapshot.leg_dto`
#: 的 stale 判定会把一份刚刚上报的 60s/1h 分辨率报告永久标成 stale。
#: `resolution` 仍按上报原样保留为标签（窗口粒度由 window_start/window_end 自己表达）。
SAMPLE_BUCKET_RESOLUTION = "10s"

#: 0020_bus_alert_ops.sql `ck_bus_leg`：leg IN ('producer_broker','broker_consumer')
LEG_PRODUCER = "producer_broker"
LEG_CONSUMER = "broker_consumer"
LEGS = (LEG_PRODUCER, LEG_CONSUMER)

#: 0020_bus_alert_ops.sql `ck_bus_quality`；注意顺序与 bus.py `QUALITIES` 一致
QUALITIES = ("fresh", "idle", "unknown", "stale", "blocked")
#: 缺省质量（未声明）
QUALITY_UNKNOWN = "unknown"

#: 单次上报最多落库的样本行数。
#:
#: 依据：上报是节点 wire 的一部分（`POST /internal/nodes/{id}/reports`），
#: 与 identity.py `MAX_REPORT_PROCESSES = 200`（"防止把上报当批量导入用"）同量级；
#: 一条上报的自然上限是「本机在跑的 execution × 两条腿」，200 足够覆盖满配节点，
#: 再多就只能是客户端批量灌库 —— 截断而不是照单全收，避免一条 1MB 上报把表写爆。
MAX_REPORT_SAMPLES = 200


# --------------------------------------------------------------------------- #
# 可识别异常：调用方 except 这一种即可安全跳过
# --------------------------------------------------------------------------- #
class BusIngestRejected(Exception):
    """上报内容不符合告警/总线样本口径，整份拒绝（不写任何行）。

    调用方（identity.py）应当 `except BusIngestRejected` 后安全跳过写样本并把
    `str(exc)`/`exc.code` 记进 last_error 或告警；**不要**把其它异常也吞掉。
    """

    #: 稳定的拒绝大类（可进日志/告警，不是给终端用户看的错误码）
    code = "bus.ingest_rejected"

    def __init__(self, reason: str, *, field: str | None = None, index: int | None = None):
        self.reason = reason
        self.field = field
        self.index = index
        parts = [reason]
        if index is not None:
            parts.append(f"第 {index} 条样本")
        if field:
            parts.append(f"字段 {field}")
        super().__init__("，".join(parts))


# --------------------------------------------------------------------------- #
# 纯校验/规范化：不接触数据库
# --------------------------------------------------------------------------- #
def _reject(reason: str, *, field: str | None = None, index: int | None = None) -> None:
    raise BusIngestRejected(reason, field=field, index=index)


def _as_int(value: Any, *, field: str, index: int, minimum: int | None = None) -> int | None:
    """整数解析（`bool` 不算整数：`True` 当 1 会伪造一个计数）。"""
    if value is None:
        return None
    # `bool` 不算整数：`True` 当 1 会凭空伪造一个计数
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        _reject(f"{field} 必须是整数", field=field, index=index)
    try:
        number = int(value)
    except (TypeError, ValueError):
        _reject(f"{field} 必须是整数", field=field, index=index)
        raise AssertionError("unreachable")  # pragma: no cover
    if isinstance(value, float) and not float(value).is_integer():
        _reject(f"{field} 必须是整数", field=field, index=index)
    if minimum is not None and number < minimum:
        _reject(f"{field} 不得小于 {minimum}", field=field, index=index)
    return number


def _as_float(value: Any, *, field: str, index: int, minimum: float | None = None) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        _reject(f"{field} 必须是数字", field=field, index=index)
    try:
        number = float(value)
    except (TypeError, ValueError):
        _reject(f"{field} 必须是数字", field=field, index=index)
        raise AssertionError("unreachable")  # pragma: no cover
    if math.isnan(number) or math.isinf(number):
        _reject(f"{field} 必须是有限数字", field=field, index=index)
    if minimum is not None and number < minimum:
        _reject(f"{field} 不得小于 {minimum}", field=field, index=index)
    return number


def _as_text(value: Any, *, field: str, index: int, required: bool = False) -> str:
    if value is None or (isinstance(value, str) and not value.strip()):
        if required:
            _reject(f"缺少必填字段 {field}", field=field, index=index)
        return ""
    if not isinstance(value, str):
        _reject(f"{field} 必须是字符串", field=field, index=index)
    return value.strip()


def _as_instant(value: Any, *, field: str, index: int) -> datetime | None:
    """时间字段解析：控制面格式（+08:00）或带时区 ISO-8601；**拒绝裸时间**。

    裸时间无法判定是哪台机器的墙钟，按任何时区猜都是在替上报方编造事实，
    所以这里跟 bus.py `_parse_instant`（bus.py:150-224）一样拒绝 naive 值。
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            _reject(f"{field} 必须带时区", field=field, index=index)
        return value.astimezone(timezone.utc)
    if not isinstance(value, str):
        _reject(f"{field} 必须是时间字符串或 datetime", field=field, index=index)
    text = value.strip()
    try:
        return timeutil.parse(text).astimezone(timezone.utc)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        _reject(f"{field} 不是合法时间", field=field, index=index)
        raise AssertionError("unreachable")  # pragma: no cover
    if parsed.tzinfo is None:
        _reject(f"{field} 必须带时区", field=field, index=index)
    return parsed.astimezone(timezone.utc)


def bucket_floor(
    instant: datetime, resolution: str, *, seconds: int | None = None
) -> datetime:
    """把服务器时刻对齐到该分辨率的时间桶（UTC）。

    为什么取整：`sample_time` 是服务器收到这条观测的时刻戳，同一次观测的重送
    （新 `report_seq`、新的 `received_at`）理应落在同一个桶里，才谈得上幂等。

    `seconds` 由调用方给出**当前生效的收样节拍**（`bus_snapshot.sample_interval_seconds()`，
    来自设置 `bus_sample_interval_sec`）；缺省时退回 `RESOLUTION_SECONDS[resolution]`。
    注意：不能用上报的 `resolution` 桶宽取整，否则 60s/1h 报告一进来就已经比 now 旧
    最多 60s/3600s，`leg_dto` 的 stale 判定会把刚上报的样本永久标成 stale。
    """
    width = seconds if seconds is not None else RESOLUTION_SECONDS[resolution]
    stamp = math.floor(instant.timestamp() / width) * width
    return datetime.fromtimestamp(stamp, tz=timezone.utc)


def _observations(payload: Any) -> list[Any]:
    """取上报里的观测列表。`None`/缺省/空 = 未查询，返回空列表（不是 0 值样本）。"""
    if payload is None:
        return []
    if isinstance(payload, list):
        return payload
    if isinstance(payload, Mapping):
        # 兼容 `{"samples": [...]}` 与 `{"observations": [...]}` 两种自然形态
        for key in ("samples", "observations"):
            value = payload.get(key)
            if isinstance(value, list):
                return value
        if not payload:
            return []
        _reject("broker_observations 必须是样本列表（或 {samples: [...]}）", field="broker_observations")
    _reject("broker_observations 必须是样本列表（或 {samples: [...]}）", field="broker_observations")
    raise AssertionError("unreachable")  # pragma: no cover


def normalize_broker_observations(
    *,
    node_id: str,
    identity: Mapping[str, Any] | None,
    report_seq: int,
    payload: Any,
    received_at: datetime,
) -> list[dict[str, Any]]:
    """把一份 `broker_observations` 规范化成待插入的行（纯函数，零副作用）。

    任一条非法即抛 `BusIngestRejected` —— 先全量校验、再统一插入，保证拒绝时库里零行。
    `workspace_id` 允许留空，由 `_resolve_workspaces` 从 `dfc_execution` 权威表补。
    """
    if received_at.tzinfo is None:
        raise ValueError("received_at 必须是带时区的服务器时间（timeutil.utcnow()）")
    observations = _observations(payload)
    if len(observations) > MAX_REPORT_SAMPLES:
        log.warning(
            "节点 %s 上报 %d 条总线观测，超过单次上限 %d，按上限截断（report_seq=%s principal=%s）",
            node_id,
            len(observations),
            MAX_REPORT_SAMPLES,
            report_seq,
            (identity or {}).get("principal"),
        )
        observations = observations[:MAX_REPORT_SAMPLES]

    rows: list[dict[str, Any]] = []
    for index, raw in enumerate(observations):
        if not isinstance(raw, Mapping):
            _reject("样本必须是对象", index=index, field="observation")

        resolution = _as_text(raw.get("resolution"), field="resolution", index=index, required=True)
        if resolution not in RESOLUTIONS:
            _reject(
                f"resolution 必须属于 {RESOLUTIONS}",
                field="resolution",
                index=index,
            )
        leg = _as_text(raw.get("leg"), field="leg", index=index, required=True)
        if leg not in LEGS:
            _reject(f"leg 必须属于 {LEGS}", field="leg", index=index)

        execution_id = _as_text(raw.get("execution_id"), field="execution_id", index=index, required=True)

        window_start = _as_instant(raw.get("window_start"), field="window_start", index=index)
        window_end = _as_instant(raw.get("window_end"), field="window_end", index=index)
        if window_start is None or window_end is None:
            _reject("缺少测量窗口 window_start/window_end", field="window_start", index=index)
        if window_end <= window_start:
            # 0020 的 `ck_bus_window`：window_end > window_start
            _reject("window_end 必须大于 window_start", field="window_end", index=index)

        # 质量：显式声明就严格校验；未声明 → unknown（绝不猜 fresh）
        quality_raw = raw.get("quality")
        if quality_raw is None or (isinstance(quality_raw, str) and not quality_raw.strip()):
            quality = QUALITY_UNKNOWN
            quality_reason = "quality_missing"
        else:
            quality = _as_text(quality_raw, field="quality", index=index, required=True)
            if quality not in QUALITIES:
                _reject(f"quality 必须属于 {QUALITIES}", field="quality", index=index)
            quality_reason = _as_text(raw.get("quality_reason"), field="quality_reason", index=index) or None

        payload_bytes_total = _as_int(
            raw.get("payload_bytes_total"), field="payload_bytes_total", index=index, minimum=0
        )
        rows_total = _as_int(raw.get("rows_total"), field="rows_total", index=index, minimum=0)
        chunks_total = _as_int(raw.get("chunks_total"), field="chunks_total", index=index, minimum=0)
        wire_bytes_total = _as_int(
            raw.get("wire_bytes_total"), field="wire_bytes_total", index=index, minimum=0
        )
        num_pending = _as_int(raw.get("num_pending"), field="num_pending", index=index, minimum=0)
        num_ack_pending = _as_int(
            raw.get("num_ack_pending"), field="num_ack_pending", index=index, minimum=0
        )
        payload_bytes_per_sec = _as_float(
            raw.get("payload_bytes_per_sec"), field="payload_bytes_per_sec", index=index, minimum=0.0
        )
        oldest_unacked_age_s = _as_float(
            raw.get("oldest_unacked_age_s"), field="oldest_unacked_age_s", index=index, minimum=0.0
        )

        if payload_bytes_total is None:
            # 累计载荷字节是两腿速率的分母；没有它就只能如实记 unknown，
            # 不能填 0（"零流量" 与 "没测到" 是两个事实，见 bus.py 文件头第 4 条）。
            if quality != QUALITY_UNKNOWN:
                quality = QUALITY_UNKNOWN
                quality_reason = "payload_bytes_total_missing"
            elif quality_reason is None:
                quality_reason = "payload_bytes_total_missing"

        sample_time = bucket_floor(
        received_at, SAMPLE_BUCKET_RESOLUTION, seconds=bus_snapshot.sample_interval_seconds()
    )
        observed_at = (
            _as_instant(raw.get("observed_at"), field="observed_at", index=index) or received_at
        )

        aggregation = raw.get("aggregation_json", raw.get("aggregation"))
        if aggregation is None:
            # `aggregation_json` 是 NOT NULL JSONB；`{}` 的 schema_version 缺失，
            # bus.py `_check_aggregation_schema`（bus.py:330-340）直接 continue，
            # 且该列不参与任何计算，因此这是唯一"既不炸查询也不伪造口径"的缺省值。
            aggregation_value: Any = {}
        elif isinstance(aggregation, Mapping):
            aggregation_value = dict(aggregation)
        else:
            _reject("aggregation_json 必须是对象", field="aggregation_json", index=index)

        rows.append(
            {
                "sample_time": sample_time,
                "resolution": resolution,
                # `workspace_id` 是 NOT NULL 外键；留空由 _resolve_workspaces 从执行行补
                "workspace_id": _as_text(
                    raw.get("workspace_id"), field="workspace_id", index=index
                )
                or None,
                "execution_id": execution_id,
                # 未知步骤/边/分区记空串：不伪造 step id 去冒充某个真实步骤
                "step_id": _as_text(raw.get("step_id"), field="step_id", index=index),
                "attempt": _as_int(raw.get("attempt"), field="attempt", index=index, minimum=0) or 0,
                "epoch": _as_int(raw.get("epoch"), field="epoch", index=index, minimum=0) or 0,
                "edge_id": _as_text(raw.get("edge_id"), field="edge_id", index=index),
                "partition_id": _as_text(raw.get("partition_id"), field="partition_id", index=index),
                "placement_revision": _as_int(
                    raw.get("placement_revision"), field="placement_revision", index=index, minimum=0
                )
                or 0,
                # 节点身份：本节点报的就是本节点的事实；另一腿/中介方未声明则留空串
                # （bus.py `_node_roles` 用等值比较，空串永远不会被误认成某台节点）
                "producer_node_id": _as_text(
                    raw.get("producer_node_id"), field="producer_node_id", index=index
                )
                or (node_id if leg == LEG_PRODUCER else ""),
                "broker_id": _as_text(raw.get("broker_id"), field="broker_id", index=index),
                "consumer_node_id": _as_text(
                    raw.get("consumer_node_id"), field="consumer_node_id", index=index
                )
                or (node_id if leg == LEG_CONSUMER else ""),
                "leg": leg,
                "counter_epoch": _as_text(raw.get("counter_epoch"), field="counter_epoch", index=index),
                # report_seq 用**服务端确认过的**上报序号（identity.py 已校验递增/幂等），
                # 不采信 payload 里客户端自填的那一份
                "report_seq": int(report_seq),
                "observed_at": observed_at,
                "window_start": window_start,
                "window_end": window_end,
                "payload_bytes_total": payload_bytes_total,
                "rows_total": rows_total,
                "chunks_total": chunks_total,
                "payload_bytes_per_sec": payload_bytes_per_sec,
                "wire_bytes_total": wire_bytes_total,
                "num_pending": num_pending,
                "num_ack_pending": num_ack_pending,
                "oldest_unacked_age_s": oldest_unacked_age_s,
                "quality": quality,
                "quality_reason": quality_reason,
                "aggregation_json": aggregation_value,
            }
        )
    return rows


def _row_field(row: Any, name: str, index: int) -> Any:
    """兼容 psycopg 默认 tuple 行与 `dict_row`。"""
    if isinstance(row, Mapping):
        return row.get(name)
    return row[index]


def _fill_workspaces(rows: Sequence[dict[str, Any]], found: Mapping[str, str]) -> None:
    """用 `dfc_execution.workspace_id`（权威归属）补齐/纠正样本的 workspace。

    为什么不信任上报里的 `workspace_id`：它是 NOT NULL 外键，一旦客户端给错
    （或给成自己看不见的 space），要么 FK 违约变 500，要么把样本记到别人空间。
    执行行的归属才是冻结事实，写错就等于伪造授权边界。
    """
    for row in rows:
        execution_id = row["execution_id"]
        authoritative = found.get(execution_id)
        if authoritative is None:
            raise BusIngestRejected(
                f"执行 {execution_id} 不存在，无法落总线样本",
                field="execution_id",
            )
        row["workspace_id"] = authoritative


def _execution_ids(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    return sorted({row["execution_id"] for row in rows})


# --------------------------------------------------------------------------- #
# 同步入口：调用方事务里的 conn（psycopg 同步连接）
# --------------------------------------------------------------------------- #
def ingest_broker_observations(
    conn: Any,
    *,
    node_id: str,
    identity: Mapping[str, Any] | None,
    report_seq: int,
    payload: Any,
    received_at: datetime,
) -> int:
    """把节点上报的 `broker_observations` 放进内存有界短窗口（不写任何表）。

    `conn` 只用于只读校验执行归属，**不 begin、不 commit、不 rollback**，
    保持调用方事务边界不变。返回实际进入窗口的样本条数。
    """
    rows = normalize_broker_observations(
        node_id=node_id,
        identity=identity,
        report_seq=report_seq,
        payload=payload,
        received_at=received_at,
    )
    if not rows:
        return 0

    cursor = conn.execute(
        "SELECT id, workspace_id FROM dfc_execution WHERE id = ANY(%s)",
        (_execution_ids(rows),),
    )
    found = {
        _row_field(record, "id", 0): _row_field(record, "workspace_id", 1)
        for record in cursor.fetchall()
    }
    _fill_workspaces(rows, found)

    # 只进内存有界短窗口：不写表、不留历史（契约 §9.14 / 可观测性 §5.4）
    return bus_snapshot.remember(rows)


# --------------------------------------------------------------------------- #
# 异步入口（可选）：句柄是 `Database`/异步池连接时用这个，语义完全一致
# --------------------------------------------------------------------------- #
async def ingest_broker_observations_async(
    conn: Any,
    *,
    node_id: str,
    identity: Mapping[str, Any] | None,
    report_seq: int,
    payload: Any,
    received_at: datetime,
) -> int:
    """`ingest_broker_observations` 的 await 版（同一校验、同一内存窗口）。"""
    rows = normalize_broker_observations(
        node_id=node_id,
        identity=identity,
        report_seq=report_seq,
        payload=payload,
        received_at=received_at,
    )
    if not rows:
        return 0

    sql = "SELECT id, workspace_id FROM dfc_execution WHERE id = ANY(%s)"
    params = (_execution_ids(rows),)
    if hasattr(conn, "fetch_all"):
        records = list(await conn.fetch_all(sql, params))
    else:
        cursor = await conn.execute(sql, params)
        records = list(await cursor.fetchall())
    found = {
        _row_field(record, "id", 0): _row_field(record, "workspace_id", 1) for record in records
    }
    _fill_workspaces(rows, found)

    # 只进内存有界短窗口：不写表、不留历史（契约 §9.14 / 可观测性 §5.4）
    return bus_snapshot.remember(rows)
