"""数据总线两腿真实样本采集（只读投影）。

为什么单拉一个模块：`dfc/cli/reporter.py` 的 `build_report` 之前根本没有
`broker_observations` 这一块，于是 `/bus/overview` 永远只有
`expected_legs=N, observed_legs=0, quality=unknown/quality_reason=no_samples`
（差异文档 §9.42 / §9.44 第 1 条的同一处缺口）。采集必须发生在**已经跑起来的
生产路径旁边**，不能另起探针：设计 `docs/design/可观测性.md:162` 明确
「reporter 沿受信身份上报真实 `broker_observations`；仅补一个闲置本机 NATS 的
采集不构成闭环；接口只读，不能为了监控创建 stream 或修改业务账」。

契约来源（服务端怎么吃）：
- `dfc/services/node/identity.py` 的 `_ingest_bus_samples`：报告块白名单里有
  `broker_observations`，取出后交给下面两个函数。
- `dfc/services/system/bus_ingest.py:243 normalize_broker_observations`：每条
  必需 `resolution∈("10s","60s","1h")`、`leg∈("producer_broker","broker_consumer")`、
  `execution_id`、`window_start<window_end`；`quality` 缺省即 unknown；
  `payload_bytes_total` 缺失会被强制 unknown + `payload_bytes_total_missing`。
- `dfc/services/system/bus_snapshot.py` 记住两腿，`bus.py` 的 `overview` 用
  `observed_legs += len(legs)` 统计。

本模块的诚实约束（与设计同一条）：**读不到的字节就给 `None`，绝不补 0**。
- `local` 后端：消息日志是 `<seq>.bin` + `<seq>.hdr.json`（`local_backend.py`
  的 `publish` 落盘、`_record_paths` 定义布局），headers 里有执行面写进去的
  `payload_bytes`/`row_count`，因此两腿的**字节与行数都是真实值**。
- `nats` 后端：JetStream 只给 per-stream 的 `state.messages/state.bytes` 与
  per-subject 的**条数**，没有 per-subject 字节，consumer 侧只有
  `num_pending`/`num_ack_pending`/连贯计数；所以 NATS 腿的 `payload_bytes_total`
  如实留空（→ unknown），只报真实计数与积压。

只读实现，不调用 `provision`/`publish`/`consume`，也不实例化 `LocalBus`
（它的 `__init__` 会 `mkdir`），避免「为了监控去动业务账」。
"""

from __future__ import annotations

import asyncio
import json
import os
from datetime import timedelta
from pathlib import Path
from typing import Any, Iterable

from dfc.common import timeutil
from dfc.runtime.transport import factory as bus_factory
from dfc.runtime.transport.protocol import decode_headers

#: 与服务端 `bus_ingest.RESOLUTIONS` 对齐；10s 是采样桶粒度（`SAMPLE_BUCKET_RESOLUTION`）。
RESOLUTION = "10s"

LEG_PRODUCER = "producer_broker"
LEG_CONSUMER = "broker_consumer"

#: 采集上限：单轮最多扫这么多执行、这么多条记录头，避免监控拖垮 reporter。
MAX_EXECUTIONS = 200
MAX_RECORDS = 5000

#: `local` 后端的组目录里，`offset.json` 中的键名与 `local_backend._write_offset` 一致。
_OFFSET_FILE = "offset.json"
_MANIFEST_FILE = "manifest.json"


def collect(*, interval: float = 10.0) -> list[dict[str, Any]] | None:
    """采集一轮两腿样本；`None` 表示「本进程没配总线，什么都不该报」。

    `None` 与 `[]` 语义不同：`None` 时调用方不写 `broker_observations` 键
    （dev/test 走直连账本，本来就没有总线可观测），`[]` 表示配置了总线但这轮
    没读到任何执行。
    """
    if not bus_factory.bus_configured():
        return None
    kind = bus_factory.bus_kind()
    window_start, window_end = _window(interval)
    try:
        if kind == "nats":
            return _nats_observations(window_start, window_end)
        return _local_observations(window_start, window_end)
    except Exception as exc:  # noqa: BLE001 - 采集失败只影响这一块，不能拖垮状态报告
        raise BusSampleError(f"总线样本采集失败（kind={kind}）：{exc}") from exc


class BusSampleError(RuntimeError):
    """采集失败（连接不到 broker、目录不可读等）；调用方应记日志并省略该块。"""


# ---------------------------------------------------------------- 时间窗口


def _window(interval: float) -> tuple[str, str]:
    """把「最近一个 interval」对齐成整桶，按 `(window_start, window_end)` 返回。

    服务端按 `(execution_id, leg, resolution, sample_time)` 归并，桶不齐会让同一
    秒里出现重叠窗口，因此这里主动向下取整到 interval 的整数倍。

    顺序固定为「起点在前、终点在后」：`bus_ingest.normalize_broker_observations`
    要求 `window_start < window_end`，返回反了会让整批样本被判为不合法。
    """
    now = timeutil.utcnow()
    span = max(1.0, float(interval))
    epoch = now.timestamp()
    end = now - timedelta(seconds=(epoch % span))
    start = end - timedelta(seconds=span)
    return timeutil.fmt(start), timeutil.fmt(end)


def _now_text(at: Any) -> str:
    return timeutil.fmt(at)


# ---------------------------------------------------------------- local 后端


def _local_observations(window_start: str, window_end: str) -> list[dict[str, Any]]:
    root = Path(os.environ.get("DFC_BUS_DIR") or (Path(config_data_dir()) / "bus"))
    if not root.is_dir():
        return []
    observations: list[dict[str, Any]] = []
    for execution_dir in _execution_dirs(root):
        manifest = _read_json(execution_dir / _MANIFEST_FILE)
        if not isinstance(manifest, dict):
            continue
        execution_id = str(manifest.get("execution_id") or execution_dir.name)
        for subject in manifest.get("subjects") or []:
            parts = _subject_parts(subject)
            if parts is None or parts[0] != execution_id:
                continue
            _, step_id, edge_id = parts
            subject_dir = execution_dir.joinpath(*subject.split("."))
            records = _records(subject_dir)
            if records is not None:
                observations.append(
                    _producer_observation(
                        execution_id=execution_id,
                        step_id=step_id,
                        edge_id=edge_id,
                        records=records,
                        window_start=window_start,
                        window_end=window_end,
                    )
                )
            for group, group_dir in _group_dirs(execution_dir):
                observations.extend(
                    _consumer_observations(
                        execution_id=execution_id,
                        subject=subject,
                        group=group,
                        group_dir=group_dir,
                        records=records or [],
                        window_start=window_start,
                        window_end=window_end,
                    )
                )
    return observations


def config_data_dir() -> str:
    """`LocalBus` 的默认根（`local_backend.py` 的 `__init__`）用的同一份配置。"""
    from dfc import config

    return config.DATA_DIR


def _execution_dirs(root: Path) -> list[Path]:
    found: list[Path] = []
    try:
        entries = sorted(root.iterdir())
    except OSError:
        return found
    for entry in entries:
        if not entry.is_dir():
            continue
        if (entry / "deleted.json").exists():
            # 已清理的执行不留样本：账都删了，再报就是伪造
            continue
        found.append(entry)
        if len(found) >= MAX_EXECUTIONS:
            break
    return found


def _subject_parts(subject: Any) -> tuple[str, str, str] | None:
    parts = str(subject).split(".")
    if len(parts) != 5 or parts[0] != "dfc" or parts[1] != "exec":
        return None
    return parts[2], parts[3], parts[4]


def _records(subject_dir: Path) -> list[dict[str, Any]] | None:
    """读 `<seq>.hdr.json`；头文件出现才算消息存在（与 `LocalBus.publish` 同判据）。"""
    try:
        headers = sorted(subject_dir.glob("*.hdr.json"))
    except OSError:
        return None
    if not headers:
        return []
    records: list[dict[str, Any]] = []
    for path in headers[:MAX_RECORDS]:
        data = _read_json(path)
        if not isinstance(data, dict):
            continue
        # hdr 里的 headers 是 `encode_headers` 的 JSON 文本值，先还原再取行数/字节
        headers_map = decode_headers(data.get("headers") or {})
        records.append(
            {
                "seq": _as_int(data.get("seq")) or 0,
                "bytes": _as_int(data.get("bytes")) or 0,
                "rows": _as_int(headers_map.get("row_count")) or 0,
                "kind": str(headers_map.get("chunk_kind") or "").upper(),
                "created_at": data.get("created_at"),
            }
        )
    records.sort(key=lambda item: item["seq"])
    return records


def _group_dirs(execution_dir: Path) -> Iterable[tuple[str, Path]]:
    base = execution_dir / "groups"
    try:
        entries = sorted(base.iterdir())
    except OSError:
        return []
    return [(entry.name, entry) for entry in entries if entry.is_dir()]


def _producer_observation(
    *,
    execution_id: str,
    step_id: str,
    edge_id: str,
    records: list[dict[str, Any]],
    window_start: str,
    window_end: str,
) -> dict[str, Any]:
    data = [item for item in records if item["kind"] != "EOF"]
    payload = sum(item["bytes"] for item in data)
    rows = sum(item["rows"] for item in data)
    last_at = data[-1]["created_at"] if data else None
    return {
        "resolution": RESOLUTION,
        "leg": LEG_PRODUCER,
        "execution_id": execution_id,
        "step_id": step_id,
        "edge_id": edge_id,
        "window_start": window_start,
        "window_end": window_end,
        "observed_at": last_at or window_end,
        # 发布腿就是「已写进总线日志的消息」：条数/字节/行数全是从盘上数出来的真值
        "chunks_total": len(data),
        "payload_bytes_total": payload,
        "rows_total": rows,
        "quality": "fresh" if data else "idle",
        "aggregation_json": {"backend": "local", "source": "journal_headers"},
    }


def _consumer_observations(
    *,
    execution_id: str,
    subject: str,
    group: str,
    group_dir: Path,
    records: list[dict[str, Any]],
    window_start: str,
    window_end: str,
) -> list[dict[str, Any]]:
    """消费腿：按组目录下的 `subjects/<step>/<edge>/offset.json` 还原边与进度。"""
    subject_root = group_dir / "subjects"
    target = subject_root.joinpath(*subject.split("."))
    if not target.is_dir():
        return []
    parts = [part for part in target.relative_to(subject_root).parts]
    if len(parts) != 5 or parts[0] != "dfc" or parts[1] != "exec":
        return []
    step_id, edge_id = parts[3], parts[4]
    offset = _offset_of(target / _OFFSET_FILE)
    acknowledged = [item for item in records if item["kind"] != "EOF" and item["seq"] <= offset]
    pending = [item for item in records if item["kind"] != "EOF" and item["seq"] > offset]
    pending_count = len(pending)
    return [
        {
            "resolution": RESOLUTION,
            "leg": LEG_CONSUMER,
            "execution_id": execution_id,
            "step_id": step_id,
            "edge_id": edge_id,
            "window_start": window_start,
            "window_end": window_end,
            "observed_at": (pending[0].get("created_at") if pending else window_end),
            "chunks_total": len(acknowledged),
            # 消费腿的「已送达字节」= 已被该组确认过的消息字节
            "payload_bytes_total": sum(item["bytes"] for item in acknowledged),
            "rows_total": sum(item["rows"] for item in acknowledged),
            "num_pending": pending_count,
            "num_ack_pending": pending_count,
            "oldest_unacked_age_s": _age_of(pending[0]) if pending else None,
            "quality": "fresh" if pending_count else "idle",
            "aggregation_json": {
                "backend": "local",
                "source": "journal_headers",
                "group": group,
                "offset": offset,
            },
        }
    ]


def _age_of(record: dict[str, Any]) -> float | None:
    raw = record.get("created_at")
    if not raw:
        return None
    try:
        created = timeutil.parse(str(raw))
    except Exception:  # noqa: BLE001 - 时间戳坏了就报「不知道」，不猜
        return None
    delta = (timeutil.utcnow() - created).total_seconds()
    return max(0.0, round(delta, 3))


def _offset_of(path: Path) -> int:
    data = _read_json(path)
    if not isinstance(data, dict):
        return 0
    return _as_int(data.get("offset")) or 0


# ---------------------------------------------------------------- nats 后端


def _nats_observations(window_start: str, window_end: str) -> list[dict[str, Any]]:
    """形参顺序与 `_local_observations`、与 `_window` 的返回值一致：起点在前。"""
    return asyncio.run(_nats_observations_async(window_start, window_end))


async def _nats_observations_async(window_start: str, window_end: str) -> list[dict[str, Any]]:
    """只读 JetStream 管理接口：`streams_info` 给发布腿、`consumers_info` 给消费腿。

    不建 stream、不改 consumer 形状（设计：接口只读）。JetStream 没有 per-subject
    字节，所以这里不填 `payload_bytes_total`，服务端会如实记 unknown。
    """
    import nats

    from dfc.runtime.transport import nats_backend

    url = nats_backend._url()  # noqa: SLF001 - 与后端同一份 DFC_NATS_URL 解析
    try:
        nc = await nats.connect(url, connect_timeout=2, allow_reconnect=False)
    except Exception as exc:  # noqa: BLE001 - 连不上 broker 就是采集失败
        raise BusSampleError(f"连不上 NATS（{url}）：{exc}") from exc
    try:
        js = nc.jetstream()
        observations: list[dict[str, Any]] = []
        streams = await js.streams_info()
        for info in list(streams)[:MAX_EXECUTIONS]:
            config = getattr(info, "config", None)
            name = str(getattr(config, "name", "") or "")
            if not name.startswith("DFC_EXEC_"):
                continue
            state = getattr(info, "state", None)
            execution_id = name[len("DFC_EXEC_") :].lower() or None
            subjects = list(getattr(config, "subjects", None) or [])
            producers = _nats_producer_observations(
                execution_id=execution_id,
                subjects=subjects,
                state=state,
                window_start=window_start,
                window_end=window_end,
            )
            observations.extend(producers)
            consumers = await js.consumers_info(name)
            for consumer in consumers or []:
                observation = _nats_consumer_observation(
                    execution_id=execution_id,
                    consumer=consumer,
                    window_start=window_start,
                    window_end=window_end,
                )
                if observation is not None:
                    observations.append(observation)
        return observations
    finally:
        await nc.close()


def _nats_producer_observations(
    *,
    execution_id: str | None,
    subjects: list[str],
    state: Any,
    window_start: str,
    window_end: str,
) -> list[dict[str, Any]]:
    if not execution_id:
        return []
    per_subject = dict(getattr(state, "subjects", None) or {})
    observations: list[dict[str, Any]] = []
    for subject, count in per_subject.items():
        parts = _subject_parts(subject)
        if parts is None:
            continue
        _, step_id, edge_id = parts
        observations.append(
            {
                "resolution": RESOLUTION,
                "leg": LEG_PRODUCER,
                "execution_id": execution_id,
                "step_id": step_id,
                "edge_id": edge_id,
                "window_start": window_start,
                "window_end": window_end,
                "observed_at": window_end,
                # 条数是 stream state 里按 subject 的真实计数
                "chunks_total": int(count),
                # JetStream 不提供 per-subject 字节 → 留空（服务端记 unknown，绝不补 0）
                "quality": "fresh" if int(count) else "idle",
                "aggregation_json": {
                    "backend": "nats",
                    "source": "stream_state_subjects",
                    "stream_messages": getattr(state, "messages", None),
                    "stream_bytes": getattr(state, "bytes", None),
                    "bytes_semantics": "stream_total_includes_subject_and_headers",
                },
            }
        )
    if observations:
        return observations
    # 一个 subject 都没有（还没发过消息）：用声明的 subject 报 0 条 idle 样本
    for subject in subjects:
        parts = _subject_parts(subject)
        if parts is None:
            continue
        _, step_id, edge_id = parts
        observations.append(
            {
                "resolution": RESOLUTION,
                "leg": LEG_PRODUCER,
                "execution_id": execution_id,
                "step_id": step_id,
                "edge_id": edge_id,
                "window_start": window_start,
                "window_end": window_end,
                "observed_at": window_end,
                "chunks_total": 0,
                "quality": "idle",
                "aggregation_json": {"backend": "nats", "source": "stream_config_subjects"},
            }
        )
    return observations


def _nats_consumer_observation(
    *,
    execution_id: str | None,
    consumer: Any,
    window_start: str,
    window_end: str,
) -> dict[str, Any] | None:
    if not execution_id:
        return None
    config = getattr(consumer, "config", None)
    filter_subject = str(getattr(config, "filter_subject", "") or "")
    parts = _subject_parts(filter_subject)
    step_id = parts[1] if parts else ""
    edge_id = parts[2] if parts else ""
    num_pending = getattr(consumer, "num_pending", None)
    num_ack_pending = getattr(consumer, "num_ack_pending", None)
    delivered = getattr(consumer, "delivered", None)
    ack_floor = getattr(consumer, "ack_floor", None)
    delivered_seq = getattr(delivered, "stream_seq", None)
    return {
        "resolution": RESOLUTION,
        "leg": LEG_CONSUMER,
        "execution_id": execution_id,
        "step_id": step_id,
        "edge_id": edge_id,
        "window_start": window_start,
        "window_end": window_end,
        "observed_at": window_end,
        "chunks_total": int(delivered_seq) if delivered_seq is not None else None,
        "num_pending": int(num_pending) if num_pending is not None else None,
        "num_ack_pending": int(num_ack_pending) if num_ack_pending is not None else None,
        "quality": "fresh" if (num_pending or num_ack_pending) else "idle",
        "aggregation_json": {
            "backend": "nats",
            "source": "consumer_info",
            "durable": getattr(consumer, "name", ""),
            "ack_floor_stream_seq": getattr(ack_floor, "stream_seq", None),
            "filter_subject": filter_subject,
        },
    }


# ---------------------------------------------------------------- 小工具


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None
