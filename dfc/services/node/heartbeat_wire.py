"""独立节点心跳的 wire 层（契约 `docs/design/接口契约.md` §9.13.0；定稿 83）。

**为什么单独一层**：心跳的判定（首次/重放/异体同序/乱序/已封闭 boot）是纯函数，
库里那部分要拿行锁、要写游标，而生产侧（`dfc/cli/reporter.py`）既要发同样形状的
报文，又不能把 psycopg 拖进节点侧运行时。三者共用这一份「字段集 + 形态 + 摘要 + 判定」，
所以本模块只用标准库和 `dfc.common`（`errors` / `jsonx`），**不 import psycopg、不 import
`identity.py`**。

**为什么心跳必须独立于上报**：此前节点在线判据只由上报表推进
（`identity.py::_advance_node_sample` 写 `heartbeat_at`），于是「只上报指标、心跳已死」
与「活着但采集卡住」在库里长得一样。定稿 83 因此规定：心跳是新端点、新游标、
封闭字段集，且「普通 reports 永不推进 `heartbeat_at` 或续租」；心跳也不携带
指标/进程/任务信息，故它的存活**不**证明 worker/NATS/任务健康。

**字段与时间**（§9.13.0）：`heartbeat_schema_version=1`、`key_id`、`boot_id`、
`heartbeat_seq`（1..2^63-1，拒 bool，首次 1、严格递增、允许缺号）、`nonce`
（规范 UUIDv4，每个新序号新建、重试沿用原 body）、`sent_at`（UTC RFC3339 毫秒，
`YYYY-MM-DDTHH:mm:ss.SSSZ`）。多一个字段就 400：**不**做「忽略未知字段」，否则
客户端会以为自己能传指标/探活结论。

**游标键** `(node_id, principal, boot_id)`：同一 boot 内序号单调，换 boot 从 1 重新开始；
boot 关闭后只留 tombstone，**永不重开**。
"""

from __future__ import annotations

import datetime as dt
import re
import uuid
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional

from dfc.common.errors import ApiError, bad_param
from dfc.common.jsonx import canonical_digest

#: 心跳协议版本（唯此一版；升级要新版本号，不能就地改语义）。
HEARTBEAT_SCHEMA_VERSION = 1

#: 心跳端点（契约 §9.13.0：只新增这一个端点，不复用 reports，也不新开端口/WS/HMAC）。
HEARTBEAT_PATH = "/api/v1/internal/nodes/{node_id}/heartbeat"

#: 请求体封闭字段集（多一个字段即 400）。
FIELD_NAMES = frozenset(
    {
        "heartbeat_schema_version",
        "key_id",
        "boot_id",
        "heartbeat_seq",
        "nonce",
        "sent_at",
    }
)

#: 序号上限：PG `bigint` 的正向范围，拒 bool（`True == 1` 会让布尔字段静默变成序号）。
MAX_SEQ = 2**63 - 1

#: 服务端时钟窗（§9.13.0）：新序号 |sent_at - received_at| 超过它就 400 `clock_skew`。
CLOCK_SKEW_SECONDS = 60.0

#: `boot_id` / `key_id` 的文本长度上限（防滥用；与 `identity.NONCE_MAX_LENGTH` 同量级）。
TEXT_MAX_LENGTH = 128

#: 判定结论（`classify` 的全集）。
ACCEPT = "accept"
REPLAY = "replay"
CONFLICT = "conflict"
OUT_OF_ORDER = "out_of_order"
VERDICTS = (ACCEPT, REPLAY, CONFLICT, OUT_OF_ORDER)

_SENT_AT_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")

#: 规范 UUIDv4：小写、`4` 版号、variant 段以 8/9/a/b 开头。客户端「重试沿用原完整 body」
#: 靠的就是 nonce 逐字不变，所以形态必须唯一，不能收 32 位 hex 或大写。
_UUID4_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)

UTC = dt.timezone.utc


@dataclass(frozen=True)
class Heartbeat:
    """一份已校验的心跳体（`digest` 是重放判定的唯一依据）。"""

    key_id: str
    boot_id: str
    seq: int
    nonce: str
    sent_at: dt.datetime
    sent_at_text: str
    digest: str

    def as_wire(self) -> Dict[str, Any]:
        """回成线上形状（原样六字段，供回执/测试比对）。"""
        return {
            "heartbeat_schema_version": HEARTBEAT_SCHEMA_VERSION,
            "key_id": self.key_id,
            "boot_id": self.boot_id,
            "heartbeat_seq": self.seq,
            "nonce": self.nonce,
            "sent_at": self.sent_at_text,
        }


def is_uuid4(text: Any) -> bool:
    """是否为规范 UUIDv4 文本（小写、version 4、RFC 4122 variant）。"""
    return isinstance(text, str) and bool(_UUID4_PATTERN.match(text))


def heartbeat_url(api_url: str, node_id: str) -> str:
    """心跳端点完整 URL（与 `reporter.reports_url` 同一套拼接规则）。"""
    return f"{api_url.rstrip('/')}" + HEARTBEAT_PATH.format(node_id=node_id)


def sent_at_text(moment: dt.datetime) -> str:
    """把时间点写成 `YYYY-MM-DDTHH:mm:ss.SSSZ`（截到毫秒，不带微秒尾巴）。"""
    if moment.tzinfo is None:
        raise ValueError("sent_at 必须带时区")
    moment = moment.astimezone(UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def parse_sent_at(text: str) -> dt.datetime:
    """解析 RFC3339 毫秒时间串（只认 `Z` 结尾的 UTC）。"""
    if not _SENT_AT_PATTERN.match(text):
        raise ValueError(f"不是 UTC RFC3339 毫秒时间：{text!r}")
    return dt.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)


def _require_text(payload: Mapping[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise bad_param(field, "必须是非空字符串")
    if len(value) > TEXT_MAX_LENGTH:
        raise bad_param(field, f"长度不能超过 {TEXT_MAX_LENGTH}")
    return value


def normalize_body(payload: Any) -> Heartbeat:
    """校验并归一请求体；任何不符合 §9.13.0 的形态都抛 `common.bad_param`（400）。

    未知字段必须拒：客户端若被允许塞 `metrics`/`services`，就会以为心跳能代替上报，
    而这恰是定稿 83 要消灭的「用报告延命」。
    """
    if not isinstance(payload, Mapping):
        raise ApiError("common.bad_param", "心跳体必须是 JSON 对象")
    unknown = sorted(set(payload) - FIELD_NAMES)
    if unknown:
        raise bad_param(unknown[0], "不是心跳体允许的字段")
    missing = sorted(FIELD_NAMES - set(payload))
    if missing:
        raise bad_param(missing[0], "不能为空")

    version = payload.get("heartbeat_schema_version")
    if isinstance(version, bool) or version != HEARTBEAT_SCHEMA_VERSION:
        raise bad_param("heartbeat_schema_version", f"心跳协议版本必须是 {HEARTBEAT_SCHEMA_VERSION}")

    key_id = payload.get("key_id")
    # `key_id` 允许空串＝「本次未声明密钥代次」（与 `record_report` 同口径：两边都有值才比对，
    # 老身份没有 `issuance_receipt.key_id` 时不能因此拒心跳）。
    if not isinstance(key_id, str) or len(key_id) > TEXT_MAX_LENGTH:
        raise bad_param("key_id", "必须是不超过 %d 个字符的字符串" % TEXT_MAX_LENGTH)

    boot_id = _require_text(payload, "boot_id")
    seq = payload.get("heartbeat_seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1 or seq > MAX_SEQ:
        raise bad_param("heartbeat_seq", f"必须是 1..{MAX_SEQ} 的整数")
    nonce = payload.get("nonce")
    if not isinstance(nonce, str) or not is_uuid4(nonce):
        raise bad_param("nonce", "必须是规范 UUIDv4（小写）")
    raw_sent_at = payload.get("sent_at")
    if not isinstance(raw_sent_at, str):
        raise bad_param("sent_at", "必须是 UTC RFC3339 毫秒时间")
    try:
        sent_at = parse_sent_at(raw_sent_at)
    except ValueError:
        raise bad_param("sent_at", "必须是 UTC RFC3339 毫秒时间（YYYY-MM-DDTHH:mm:ss.SSSZ）")

    digest = canonical_digest(
        {
            "heartbeat_schema_version": HEARTBEAT_SCHEMA_VERSION,
            "key_id": key_id,
            "boot_id": boot_id,
            # 序号按十进制文本进摘要：契约允许 1..2^63-1，而仓内规范 JSON
            # （`dfc/common/jsonx.py::_format_int`）拒绝超过 ±2^53-1 的整数
            # （IEEE-754 无法精确表示）。摘要只用于「内容是否同一」，用文本既不丢信息
            # 也不让 `canonical_digest` 在合法报文上抛 `JsonBodyError`。
            "heartbeat_seq": str(seq),
            "nonce": nonce,
            "sent_at": sent_at_text(sent_at),
        }
    )
    return Heartbeat(
        key_id=key_id,
        boot_id=boot_id,
        seq=seq,
        nonce=nonce,
        sent_at=sent_at,
        sent_at_text=sent_at_text(sent_at),
        digest=digest,
    )


def build_body(
    *,
    boot_id: str,
    seq: int,
    nonce: Optional[str] = None,
    sent_at: Optional[dt.datetime] = None,
    key_id: str = "",
) -> Dict[str, Any]:
    """造一份合法心跳体（生产侧用；与 `normalize_body` 互为逆运算）。"""
    return {
        "heartbeat_schema_version": HEARTBEAT_SCHEMA_VERSION,
        "key_id": key_id,
        "boot_id": boot_id,
        "heartbeat_seq": seq,
        "nonce": nonce or str(uuid.uuid4()),
        "sent_at": sent_at_text(sent_at or dt.datetime.now(UTC)),
    }


def classify(cursor: Optional[Mapping[str, Any]], body: Heartbeat) -> str:
    """按持久游标判定这次心跳（§9.13.0 的 202/200/409 分支）。

    `cursor` 为 None 表示该 `(node, principal, boot)` 还没有游标行：
    首次心跳必须从 `heartbeat_seq=1` 开始，报 3 不是「允许缺号」而是乱序——
    「允许缺号」只发生在已有游标之后（丢包/换进程探测对齐）。
    """
    if cursor is None:
        return ACCEPT if body.seq == 1 else OUT_OF_ORDER
    if cursor.get("closed_at") is not None:
        # 已封闭的 boot 永不重开：它代表的进程代次已经结束，复活只会伪造在线。
        return OUT_OF_ORDER
    last_seq = int(cursor.get("last_heartbeat_seq") or 0)
    last_nonce = cursor.get("last_nonce") or ""
    stored_digest = cursor.get("payload_sha256") or ""
    if body.seq == last_seq:
        return REPLAY if body.digest == stored_digest else CONFLICT
    if body.seq < last_seq:
        return OUT_OF_ORDER
    if last_nonce and body.nonce == last_nonce:
        # 同一 nonce 配新序号：客户端要么重写了序号、要么复用了报文，两种情况都不能受理。
        return CONFLICT
    return ACCEPT


def skew_seconds(received_at: dt.datetime, body: Heartbeat) -> float:
    """`|sent_at - received_at|` 秒数（服务端时间取锁后 DB 时钟，见 `heartbeat_ingest`）。"""
    return abs((received_at - body.sent_at).total_seconds())


def is_clock_skew(received_at: dt.datetime, body: Heartbeat) -> bool:
    return skew_seconds(received_at, body) > CLOCK_SKEW_SECONDS
