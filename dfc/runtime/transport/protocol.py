"""执行面块传输的总线抽象（架构设计 §8.4 接口契约、§8.13 消息类型）。

为什么要抽一层 `Bus`：设计把「块从上游 step 送到下游 step」交给 NATS JetStream
（§8.3），但本机既没有 nats-server 二进制也不能联网安装，所以必须有第二个语义等价
的后端跑单机开发与测试。两种后端共用同一套语义，否则测试通过不代表生产正确：

- subject 是 execution 级命名，形如 `dfc.exec.<execution_id>.<step_id>.<edge_id>`
  （§8.4）；`provision` 先把本次执行的拓扑冻结成 manifest，之后 publish 只允许落
  在已声明的 subject 上——subject 只是路由名，没有独立的 create/delete（契约 §9.5 bus）。
- 每条入边一个**独立消费组**，各自位点、互不影响；支持从指定位点重放，这是 §8.16
  序号补偿的前提。
- EOF 是**独立控制消息**，禁止挂在最后一条 DATA 上（§8.2.4）：下游要能区分
  「还没数据」和「不会再有数据」。
- headers 携带 execution/step/edge/chunk_id/kind/摘要等内部信封字段，业务行保持
  `list[dict]` 原样（附录 D.3：中间层不得改字段顺序、不得把元数据伪装成业务列）。
- 保留期缺口必须显式失败（§8.2.4、契约 §9.5），不能静默跳过当作 EOF；`cleanup`
  之后不可再消费，否则「读不到」会被误当成「这一步没产出」。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Protocol, Sequence, runtime_checkable

#: subject 根段（§8.4：`dfc.exec.<execution_id>.<step_id>.<edge_id>`）。
SUBJECT_ROOT = "dfc.exec"

#: step 输出边的名字。设计冻结的是 subject **形状**（`dfc.exec.<exec>.<step>.<edge>`，
#: `接口契约.md:1279`），而 `StepPlan` 没有 edge_id、一条 step 只有一个输出边，所以边名
#: 固定成 `out`：`dfc.exec.<exec>.<step>.out`，下游按「上游 step 的 out 边」订阅。
#: 放在协议层而不是各调用点写字面量：放置期（`worker/placement.py`）要把它写进计划、
#: 运行期（`step/runner.py`）要拿它发布，拼错一次就是「发了没人订阅」（R11）。
OUTPUT_EDGE = "out"

#: 单个 subject 段允许的字符集。NATS 用 `.` 分隔 token，空白与 `*`/`>` 是通配符，
#: 一旦混进 user 输入就会把「某一个边」变成「所有边」，所以这里先夹死。
_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_-]+$")

#: 单条消息 payload 上限：与块上限一致（附录 D.3 要求 NATS 实际消息大小还要容纳
#: header/protocol 开销，超出已配置上限须**发布前**失败，而不是让 broker 拒收）。
MAX_PAYLOAD_BYTES = 8 * 1024 * 1024

#: 单条消息 headers 序列化后的上限（内部信封只放摘要与身份，不放行数据）。
#: 口径是**序列化后 header 块的字节数**（`NATS/1.0` 行 + 每个字段一行 + 结尾 CRLF），
#: 不是键值长度的粗略求和——这样下面的 wire 预算可以直接由常量推出来，不必再拍一个
#: 「协议开销」常量。
MAX_HEADER_BYTES = 64 * 1024

#: NATS 控制行（`HPUB <subject> <reply> <hdr_len> <total_len>\r\n`）的上限：nats-server
#: 的 `max_control_line` 默认 4096 字节。subject 长度本身没有独立上限，只受这一行约束，
#: 所以冻结的 wire 预算用它兜住「控制行 + subject」这部分开销。
MAX_CONTROL_LINE_BYTES = 4096

#: **冻结的整条消息（wire）预算**（架构设计 §8.4 / `docs/design/数织云DFC架构设计.md:3617`）：
#: 一条消息在 wire 上的字节数上限，由三块合成——业务 payload（`MAX_PAYLOAD_BYTES`）、
#: 规范 envelope 与本模块有界 headers 序列化后的 header 块（`MAX_HEADER_BYTES`）、
#: 协议控制行开销（`MAX_CONTROL_LINE_BYTES`）。设计把它定为**冻结值**并要求部署侧
#: broker 的 `max_payload` 与 JetStream stream 的 `max_msg_size` **同时不小于**它，
#: 否则拒绝启动/发布（见 `verify_backend_limit`）。
#:
#: 为什么需要它：消息大小是 wire 上限，不是业务 payload 上限。payload 恰好 8 MiB 时，
#: 加上信封与 headers 已经超过 8 MiB；而 nats-py 客户端 publish 只按 `len(payload)` 判
#: （`nats/aio/client.py` 的 `publish`），含 headers 的消息会被客户端放过、被服务端拒收。
MAX_WIRE_MESSAGE_BYTES = MAX_CONTROL_LINE_BYTES + MAX_HEADER_BYTES + MAX_PAYLOAD_BYTES

#: nats-py 构造 header 块用的固定前缀与行尾（`_send_publish` 里 `NATS_HDR_LINE` + `\r\n`）。
_HEADER_PREAMBLE = b"NATS/1.0"
_CRLF = b"\r\n"


class TransportError(RuntimeError):
    """总线错误。

    `kind` 是稳定的机器可读分类，调用方（worker/step）按它决定背压、重试或失败：
    - `nats_unreachable`：broker 连不上（**不许静默降级**成别的后端）；
    - `nats_unavailable`：本机没有 nats-py 客户端；
    - `unknown_subject`：发布到本次执行未声明的 subject；
    - `bus_cleaned`：执行已 cleanup，subject 不可再消费；
    - `bus_gap`：日志/stream 出现序号缺口（保留期裁剪或损坏），必须显式失败；
    - `payload_too_large`：单条消息 payload 超过 `MAX_PAYLOAD_BYTES`；
    - `wire_too_large`：payload + 规范 envelope + headers 的**整条消息**超过冻结 wire 预算
      （有效上限可能比冻结值更小：取部署侧 broker/stream 上限的最小值）；
    - `wire_budget_invalid`：冻结预算自身非法（容不下 payload + 信封 + headers 的组合）；
    - `wire_budget_mismatch`：部署侧 broker `max_payload` / stream `max_msg_size` 小于冻结
      wire 预算，或拿不到该上限——启动/发布核验失败，**不许降级继续**。

    这些是传输层异常分类，不是对外 HTTP 错误码表（`dfc/common/errors.py`）的一部分。
    """

    def __init__(self, kind: str, message: str, *, detail: Any = None) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.detail = detail

    def __str__(self) -> str:  # pragma: no cover - 仅日志/测试断言用
        if self.detail:
            return f"[{self.kind}] {self.message}（{self.detail}）"
        return f"[{self.kind}] {self.message}"


def subject_for(execution_id: str, step_id: str, edge_id: str) -> str:
    """拼一条边（subject）的名字。

    参数来自库里的标识，仍然校验字符集：这些值最终会拼成文件路径（本地后端）或
    NATS token，含 `.`/`*`/`>` 时路由会串边（§8.4）。
    """
    for name, value in (("execution_id", execution_id), ("step_id", step_id), ("edge_id", edge_id)):
        if not isinstance(value, str) or not _SEGMENT_RE.match(value or ""):
            raise TransportError("bad_subject", f"{name} 不能用作 subject 段", detail=value)
    return f"{SUBJECT_ROOT}.{execution_id}.{step_id}.{edge_id}"


def parse_subject(subject: str) -> tuple[str, str, str]:
    """把 subject 拆回 `(execution_id, step_id, edge_id)`；格式不对抛 `TransportError`。"""
    parts = subject.split(".")
    if len(parts) != 5 or parts[0] != "dfc" or parts[1] != "exec":
        raise TransportError("bad_subject", "subject 必须形如 dfc.exec.<execution>.<step>.<edge>", detail=subject)
    for part in parts[2:]:
        if not _SEGMENT_RE.match(part):
            raise TransportError("bad_subject", "subject 段含非法字符", detail=subject)
    return parts[2], parts[3], parts[4]


def stream_name(execution_id: str) -> str:
    """JetStream stream 名（NATS 不允许 `.`，且要求全大写风格；execution 本身是 `exe_*`）。"""
    safe = re.sub(r"[^A-Za-z0-9_]", "_", execution_id)
    return f"DFC_EXEC_{safe.upper()}"


def durable_name(step_id: str, edge_id: str) -> str:
    """一条入边的 durable consumer 名：身份是「边」，不是「step 名」（契约 §9.5 bus）。

    consumer 明确到入边（upstream_step/downstream_step/edge），否则两条边共用一个
    durable 会互相偷位点，lag 也无法按边分别计算。
    """
    return re.sub(r"[^A-Za-z0-9_]", "_", f"dfc_{step_id}_{edge_id}").lower()


@dataclass(frozen=True)
class BusManifest:
    """本次执行的数据总线拓扑冻结结果（契约 §9.5 bus：`bus_manifest`）。

    只放可公开的拓扑、placement/config_hash/generation 与逐 durable，不放管理凭据。
    """

    execution_id: str
    stream: str
    subjects: tuple[str, ...]
    backend: str
    config: dict[str, Any] = field(default_factory=dict)
    generation: int = 1
    created_at: str = ""

    def to_json(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "stream": self.stream,
            "subjects": list(self.subjects),
            "backend": self.backend,
            "config": dict(self.config),
            "config_hash": self.config_hash(),
            "generation": self.generation,
            "created_at": self.created_at,
        }

    def config_hash(self) -> str:
        """配置指纹：manifest 变了就是新 generation，不能拿旧凭据混用（§8.4.7）。"""
        from dfc.common import jsonx

        return jsonx.canonical_digest(
            {"stream": self.stream, "subjects": list(self.subjects), "config": self.config}
        )

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "BusManifest":
        return cls(
            execution_id=str(data.get("execution_id", "")),
            stream=str(data.get("stream", "")),
            subjects=tuple(data.get("subjects") or ()),
            backend=str(data.get("backend", "")),
            config=dict(data.get("config") or {}),
            generation=int(data.get("generation") or 1),
            created_at=str(data.get("created_at") or ""),
        )


@runtime_checkable
class Bus(Protocol):
    """块传输后端。六件事：provision / publish / consume / eof / cleanup / close。"""

    backend: str

    async def provision(self, execution_id: str, subjects: Sequence[str]) -> BusManifest:
        """幂等建立本次执行的数据总线（stream + 每条边的 durable），返回冻结 manifest。"""
        ...

    async def publish(self, subject: str, payload: bytes, *, headers: dict[str, Any] | None = None) -> int:
        """发布一条消息，返回 broker 分配的**单调序号**（本地后端同样从 1 递增）。"""
        ...

    def consume(
        self,
        subject: str,
        group: str,
        from_seq: int | None = None,
        *,
        follow: bool = False,
        idle_timeout: float = 1.0,
        batch: int = 64,
    ) -> AsyncIterator[tuple[int, bytes, dict[str, Any]]]:
        """逐条消费。

        `from_seq=None` 时从该消费组已提交的位点续读；显式给 `from_seq` 就是**重放**
        （§8.16），不影响该组的持久位点。位点在拿到下一条时才提交，所以进程崩在
        处理中间会重投——整体语义是 at-least-once（§6.4）。
        `follow=True` 时空闲继续等；`follow=False` 读到当前末尾就结束。
        """
        ...

    async def eof(self, subject: str, group: str) -> bool:
        """该边是否「EOF 已发布且该组已消费到 EOF」。短暂读不到消息**不等于** EOF。"""
        ...

    async def cleanup(self, execution_id: str) -> None:
        """删除本次执行的总线资源；之后该执行不可再消费。"""
        ...

    async def close(self) -> None:
        """释放连接/句柄。"""
        ...


def encode_headers(headers: dict[str, Any] | None) -> dict[str, str]:
    """把内部信封规整成 `str -> str`（NATS headers 只能放 ASCII/UTF-8 文本）。

    值一律走 JSON 编码：null/bool 要与字符串 `"null"/"true"` 区分，否则下游读回
    `rows="0"` 之类的字符串再猜类型（附录 D.3 禁止把元数据伪装成业务列）。
    """
    from dfc.common import jsonx

    if not headers:
        return {}
    encoded: dict[str, str] = {}
    for key, value in headers.items():
        if not isinstance(key, str) or not key:
            raise TransportError("bad_headers", "header 键必须是非空字符串", detail=key)
        encoded[key] = jsonx.canonical_bytes(value).decode("utf-8")
    total = header_block_bytes(encoded)
    if total > MAX_HEADER_BYTES:
        raise TransportError(
            "bad_headers", "headers 序列化后超过上限", detail=f"{total}B > {MAX_HEADER_BYTES}B"
        )
    return encoded


def decode_headers(headers: dict[str, Any] | None) -> dict[str, Any]:
    """`encode_headers` 的逆操作；解不开的值原样返回（不让坏 header 拖垮整条边）。"""
    import json

    if not headers:
        return {}
    decoded: dict[str, Any] = {}
    for key, value in headers.items():
        if isinstance(value, bytes | bytearray):
            value = bytes(value).decode("utf-8", "replace")
        try:
            decoded[key] = json.loads(value)
        except (TypeError, ValueError):
            decoded[key] = value
    return decoded


#: 信封里「块类型」的 wire 键，与 `dfc/runtime/step/runner.py` 的 `HDR_KIND` 同值。
#: 在这里再写一份而不是 import 执行面模块：`protocol` 是执行面与后端的公共依赖，
#: 反向 import `runner` 会成环（§2.4 依赖方向）。
CHUNK_KIND_HEADER = "chunk_kind"
#: 历史上的同义键：早期消息写 `kind`。只读兼容，新消息一律写 `chunk_kind`。
_LEGACY_KIND_HEADER = "kind"


def is_eof_message(headers: dict[str, Any] | None) -> bool:
    """这条消息是不是 EOF 控制消息（§8.2.4：EOF 是独立控制消息）。

    为什么要有这个函数：发布侧把块类型写在 `chunk_kind`，而两个后端曾各自读 `kind`，
    于是 EOF 序号永远登记不上 —— `follow=True` 的消费循环永不结束、`eof()` 永远为假
    （审查 R10）。判据只留一处，后端不再各写一遍字符串比较。
    """
    if not headers:
        return False
    raw = headers.get(CHUNK_KIND_HEADER)
    if raw is None:
        raw = headers.get(_LEGACY_KIND_HEADER)
    if raw is None:
        return False
    return str(raw).strip().upper() == "EOF"


# --- wire 预算（冻结值、真实字节数、启动/发布核验）---------------------------


def header_block_bytes(headers: dict[str, str] | None) -> int:
    """header 块在 wire 上的**真实字节数**（与 nats-py 的编码逐字节对应）。

    nats-py `Client._send_publish` 的编码是：`NATS/1.0` + CRLF，然后每个字段
    `<key>: <value>` + CRLF（`: ` 与 CRLF 各占 2 字节），最后再补一个 CRLF。
    无 headers 时不写 header 块（走 `PUB` 而不是 `HPUB`），返回 0。
    """
    if not headers:
        return 0
    total = len(_HEADER_PREAMBLE) + 2 * len(_CRLF)
    for key, value in headers.items():
        total += len(str(key).strip().encode("utf-8")) + 2
        total += len(str(value).strip().encode("utf-8")) + len(_CRLF)
    return total


def wire_bytes(subject: str, payload: bytes, headers: dict[str, str] | None = None) -> int:
    """一条消息在 wire 上的真实字节数：控制行 + header 块 + payload + 结尾 CRLF。

    与 nats-py 的 `PUB`/`HPUB` 编码逐字节对应
    （`nats/protocol/command.py：pub_cmd/hpub_cmd`，reply 为空）：
    控制行带 subject 与两个长度字段、以 CRLF 结尾，例如 `PUB <subject>  <len>`（reply 为空
    时是两个连续空格）或 `HPUB <subject>  <hdr_len> <total>`。
    这就是「服务端看到的整条消息大小」，broker 的 `max_payload` 卡的是这个量级，
    所以不能用 `len(payload)` 当预算（含 headers 时必然低估）。
    """
    payload_len = len(payload)
    header_len = header_block_bytes(headers)
    if header_len:
        control = f"HPUB {subject}  {header_len} {header_len + payload_len}\r\n"
    else:
        control = f"PUB {subject}  {payload_len}\r\n"
    return len(control.encode("utf-8")) + header_len + payload_len + len(_CRLF)


def check_wire_budget(
    subject: str,
    payload: bytes,
    headers: dict[str, str] | None = None,
    *,
    budget: int = MAX_WIRE_MESSAGE_BYTES,
) -> int:
    """publish 前的统一预算判定，返回整条 wire 字节数。

    两级判据（对应 `接口契约.md:198` 的 `setting.block_too_large` 语义）：
    - payload 单品超过 `MAX_PAYLOAD_BYTES` → `payload_too_large`（保持既有分类不变）；
    - payload + 规范 envelope + headers 的整条消息超过有效上限 → `wire_too_large`。
      `budget` 默认是冻结值；部署侧上限更小时调用方传更小的有效值（取最小值）。

    `headers` 必须是 `encode_headers` 的结果（`str -> str`），否则字节数会算错。
    """
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise TransportError(
            "payload_too_large", "单条消息超过上限", detail=f"{len(payload)}B > {MAX_PAYLOAD_BYTES}B"
        )
    total = wire_bytes(subject, payload, headers)
    if total > budget:
        raise TransportError(
            "wire_too_large",
            "整条消息（payload + 信封 + headers）超过 wire 上限",
            detail=(
                f"wire {total}B > {budget}B（payload {len(payload)}B, "
                f"headers {header_block_bytes(headers)}B, subject {len(subject)}B）"
            ),
        )
    return total


def validate_wire_budget(
    *,
    max_payload_bytes: int = MAX_PAYLOAD_BYTES,
    max_wire_message_bytes: int = MAX_WIRE_MESSAGE_BYTES,
) -> int:
    """校验冻结预算**自身**合法，返回 wire 预算。

    设计（`docs/design/数织云DFC架构设计.md:3617`）要求 `max_wire_message_bytes`
    「至少容纳 payload、规范 envelope 及有界 headers」。把 wire 预算配成小于
    `payload + header 块 + 控制行` 不是「严格配置」，而是**配置非法**：合法的
    payload+信封组合根本发不出去，与 `setting.block_too_large` 的口径也冲突
    （对外说「不超过有效 max_payload」，实际却连 8 MiB payload 都发不了）。
    """
    if not isinstance(max_payload_bytes, int) or max_payload_bytes <= 0:
        raise TransportError("wire_budget_invalid", "payload 预算必须是正整数", detail=max_payload_bytes)
    if not isinstance(max_wire_message_bytes, int):
        raise TransportError(
            "wire_budget_invalid", "wire 预算必须是整数", detail=type(max_wire_message_bytes).__name__
        )
    required = MAX_CONTROL_LINE_BYTES + MAX_HEADER_BYTES + max_payload_bytes
    if max_wire_message_bytes < required:
        raise TransportError(
            "wire_budget_invalid",
            "冻结的 wire 预算容不下 payload + 信封 + headers",
            detail=f"wire {max_wire_message_bytes}B < 需要 {required}B（payload {max_payload_bytes}B）",
        )
    return max_wire_message_bytes


def verify_backend_limit(
    value: Any, *, what: str, budget: int = MAX_WIRE_MESSAGE_BYTES, where: str = ""
) -> int:
    """启动/发布核验：部署侧上限必须不小于冻结 wire 预算。

    用在两个真实上限来源上：broker 的 `max_payload`（NATS `INFO` 里读到的值，
    nats-py 暴露为 `nc.max_payload`）与 JetStream stream 的 `max_msg_size`。

    - `None` / 非整数：**拿不到上限**视为核验失败——设计明确禁止「以默认 `max_payload`
      推断含 headers 消息可用」（`接口契约.md:1369`），不猜也不降级；
    - `-1`：JetStream 的「无限制」约定，放行；
    - 其他小于 `budget`：`wire_budget_mismatch`，调用方据此拒绝启动/发布。
    """
    if value is None:
        raise TransportError(
            "wire_budget_mismatch",
            f"拿不到 {what}，无法确认能容纳冻结 wire 预算",
            detail=f"{where or '-'}（需要 ≥ {budget}B 或 -1 无限制）",
        )
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise TransportError(
            "wire_budget_mismatch", f"{what} 不是整数上限", detail=f"{where or '-'}: {value!r}"
        ) from exc
    if number < 0:
        return budget  # -1 = 无限制
    if number < budget:
        raise TransportError(
            "wire_budget_mismatch",
            f"{what} 小于冻结 wire 预算",
            detail=f"{number}B < {budget}B @ {where or '-'}",
        )
    return number
