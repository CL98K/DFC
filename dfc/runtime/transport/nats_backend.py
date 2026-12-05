"""NATS JetStream 后端（架构设计 §8.3 / §8.4）。

选择 JetStream 而不是 Core NATS 的理由（§8.3）：块必须能**重放**（下游崩溃后从指定位点
续读）、必须有**保留期**、必须能按消费组算 lag。Core NATS 是 fire-and-forget，以上全无。

与本地后端的语义对齐点：

- stream 一个执行一个（`DFC_EXEC_<id>`），subject 过滤 `dfc.exec.<id>.>`，保留期由常量
  `MAX_AGE_HOURS`（当前 1 小时，**不读环境变量**）控制；执行结束由 `cleanup` 显式删
  stream。按设计《部署与运维》§3.3（D-03）：stream 显式 `max_age=1h`，不能沿用旧 30 分钟
  或无限保留。D-03 与架构 §8.8 同时说明：1 小时只是**消息最大驻留上限**，它既不删除
  stream/durable，也不保证至少保留 1 小时（容量按字节上限先到先裁），更不能当作恢复承诺。
- 每条入边一个 **durable pull consumer**（`durable_name(step_id, edge_id)`）：位点由
  JetStream 持久，`from_seq` 重放用 `deliver_policy=by_start_sequence` 的临时订阅，
  不推进 durable 的 ack 位点。
- EOF 是一条独立消息（header `kind=EOF`），发布时把它的 stream seq 记进 KV 桶
  `<stream>_EOF`；`eof()` = 「KV 有记录」且「该组 ack_floor 已越过它」。短暂读不到
  消息不算 EOF（§8.2.4）。
- **消息大小按整条 wire 冻结**：payload ≤ 8 MiB 只是第一道；payload + 规范 envelope + headers
  的整条消息还要 ≤ 冻结的 `MAX_WIRE_MESSAGE_BYTES`。broker 的 `max_payload`（NATS `INFO`）
  与 stream 的 `max_msg_size` 都必须容得下它：连上就读 `INFO.max_payload` 核验，建流/复用流
  时核验 `max_msg_size`，任一更小或读不到就**拒绝启动/发布**（`接口契约.md:1369`），不降级继续。
- **PubAck 可能丢**：发布带由业务键派生的 `Nats-Msg-Id`（去重窗口内同 id 只存一条），拿不到
  PubAck 时按同一 id 至多重试 1 次；仍失败抛 `nats_publish_failed`（`detail.outcome=unknown`），
  由调用方按设计《数据源块切分》§:44 补账，不静默无限重试。
- **连接不上就抛 `TransportError("nats_unreachable")`**，绝不静默退回本地后端：生产上
  静默降级等于块流走单机文件，跨机执行会直接丢数据。

诚实说明：本机**没有常驻安装** nats-server（`deploy/nats/dist/` 里只有下载好的制品，按安装
门禁不自动安装）。因此本文件只做了**静态自检**（导入、参数、subject 映射）与「连不上时报
`nats_unreachable`」的失败路径验证，**本后端没有在真实 broker 上端到端跑过**。

相邻已实测（用 `deploy/nats/dist/` 制品起的**临时**实例，验完即清理）：Windows amd64 与
WSL linux amd64 两节点 `cluster routes` 建立（Windows→WSL 方向通）、跨节点 core pub/sub 通、
JetStream R=1/R=2 跨节点复制与 meta leader 选举通；WSL→Windows 方向被宿主机防火墙拦入站。
但那是**裸 NATS 客户端实验**，不经过本文件的 `NatsBus`。另外两节点同物理机、同内核，属同一
故障域，不能当作 HA 验收证据。见最终报告「未验证项」。
"""

from __future__ import annotations

import hashlib
import logging
import os
import ssl
from dataclasses import dataclass
from typing import Any, AsyncIterator, Sequence

from dfc import config
from dfc.common import jsonx, timeutil
from dfc.runtime.transport.protocol import (
    MAX_PAYLOAD_BYTES,
    MAX_WIRE_MESSAGE_BYTES,
    BusManifest,
    TransportError,
    check_wire_budget,
    decode_headers,
    durable_name,
    encode_headers,
    stream_name,
    verify_backend_limit,
)

log = logging.getLogger(__name__)

DEFAULT_NATS_URL = "nats://127.0.0.1:4222"
#: 连接超时：broker 不可达时要快速失败成「背压」而不是挂住整个 worker。
CONNECT_TIMEOUT_SECONDS = 5.0
#: 每轮取件条数：**恒为 1**（单块在途）。
#:
#: 依据《数织云DFC架构设计》`docs/design/数织云DFC架构设计.md:1705`「拉取式：worker 主动
#: fetch……单块在途：一个 worker 同一时刻只持有一块，`fetch(batch=1)`」与 `:1837`「每 worker
#: 单块在途」。批量取件会让一个 worker 同时持有 N 块：既扩大崩溃后的重投面（已取未 ack 的
#: 全要重投），又让 retry/背压要等整批处理完才生效。
FETCH_BATCH = 1
FETCH_TIMEOUT_SECONDS = 1.0
#: durable consumer 的确认等待（秒）与最多投递次数。
#:
#: 依据 `docs/design/数织云DFC架构设计.md:1836`「显式确认；示例等待 300 秒，必须大于单块
#: 最坏处理时间」与 `:1839`「示例最多投递 5 次、每 worker 单块在途」。300 秒与 5 次都是设计
#: **示例值**（不是压测得出的最坏处理时间）；取这两者的理由：等待太短会在慢块上误重投，
#: 次数不设上限则坏块会无限循环。
ACK_WAIT_SECONDS = 300
MAX_DELIVER = 5
#: stream 的字节上限（30 GiB）。
#:
#: 依据 `docs/design/数织云DFC架构设计.md:1826-1831`「流存储与保留：文件存储，按上限保留；
#: 示例字节上限 30 GiB，执行前冻结且运行中不缩短」。显式设 `max_bytes` 而不是交给 broker
#: 默认，是为了让「按上限保留」可核验；它和 `max_age=1h` 一起构成保留上限（先到先裁），
#: 不是恢复承诺。
MAX_STREAM_BYTES = 30 * 1024**3
#: stream 预订字节数由部署侧配置 `DFC_NATS_STREAM_MAX_BYTES` 覆盖（默认 30 GiB）。
#: 依据《可观测性》「预登记 stream max_bytes 总和」：JetStream 按 stream 的 max_bytes
#: **预留**存储，多条执行流各按 30 GiB 预留会把 broker 的 max_storage 吃穿（实测
#: 45 GiB 的 broker 第二个执行流就 `insufficient storage resources available`）。
#: 终态回收见 `RuntimeSupervisor.cleanup_bus()`；这里只保证「单流预留」可配可核。
STREAM_MAX_BYTES_ENV = "DFC_NATS_STREAM_MAX_BYTES"


def stream_max_bytes() -> int:
    """部署侧生效的单条执行流字节上限（字节），非法值按默认 30 GiB 处理并告警。"""
    raw = (os.environ.get(STREAM_MAX_BYTES_ENV) or "").strip()
    if not raw:
        return MAX_STREAM_BYTES
    try:
        value = int(raw)
    except ValueError:
        log.warning("%s=%r 不是整数，按默认 %d 字节处理", STREAM_MAX_BYTES_ENV, raw, MAX_STREAM_BYTES)
        return MAX_STREAM_BYTES
    if not 1024 * 1024 <= value <= 1024**4:
        log.warning(
            "%s=%d 超出 [1 MiB, 1 TiB]，按默认 %d 字节处理",
            STREAM_MAX_BYTES_ENV,
            value,
            MAX_STREAM_BYTES,
        )
        return MAX_STREAM_BYTES
    return value
#: stream 保留期（小时）。按《部署与运维》§3.3（D-03）与架构 §8.8：首发 R1 + 最多 1 小时
#: 中转保留，stream 创建时显式 `max_age=1h`（不沿用旧的 30 分钟或无限保留）。
#: 注意 1 小时只是消息**最大驻留上限**：容量按 `max_file_store` 先到先裁时会更早丢失，
#: 它既不删除 stream/durable，也不保证至少保留 1 小时，不能当作恢复承诺。
MAX_AGE_HOURS = 1
#: JetStream 去重键 header 名（nats-py 2.16 的 `JetStreamContext.publish` 没有 `msg_id=`
#: 形参，只能按 `nats.js.api.Header.MSG_ID` 把它塞进 headers）。
MSG_ID_HEADER = "Nats-Msg-Id"
#: 发布尝试次数：首次 + 至多 1 次同 id 重试（`docs/design/数据源块切分设计.md:44`）。
#: 不许无限重试：结果未知还继续重投会把不确定性放大成重复风暴。
PUBLISH_ATTEMPTS = 2


def _url() -> str:
    return os.environ.get("DFC_NATS_URL") or DEFAULT_NATS_URL


def _servers(url: str | None = None) -> list[str]:
    """`DFC_NATS_URL` 的种子列表 → `nats.connect` 要的地址列表。

    设计 §3.1（`docs/design/数与运维` 的 `DFC_NATS_URL` 项）约定「逗号分隔种子列表」，
    而 `nats-py` 只接受单个地址字符串或地址列表：把逗号串原样传进去会被当成一个非法 URL
    （`nats://a:4222,nats://b:4222` 解析失败）。故在此切分，并丢掉空项。
    """
    raw = url or _url()
    servers = [item.strip() for item in str(raw).split(",") if item.strip()]
    return servers or [DEFAULT_NATS_URL]


# --------------------------------------------------------------------------
# 客户端 mTLS：DFC_NATS_TLS_CA / DFC_NATS_TLS_CERT / DFC_NATS_TLS_KEY /
# DFC_NATS_TLS_VERIFY。直接用 os.environ 读取（不经 config.py，避免两处口径分叉）。
# --------------------------------------------------------------------------

NATS_TLS_CA_ENV = "DFC_NATS_TLS_CA"
NATS_TLS_CERT_ENV = "DFC_NATS_TLS_CERT"
NATS_TLS_KEY_ENV = "DFC_NATS_TLS_KEY"
NATS_TLS_VERIFY_ENV = "DFC_NATS_TLS_VERIFY"

# 集群种子：客户端拿到的是 cluster 端口（默认 6222）的若干 host:port，
# 由 nats-py 作为额外 seed 尝试；仅用于“主 seed 抖动时还有别的落点”，
# 不实现服务端 cluster 拓扑，也不改变 CONNECT 语义。
NATS_ROUTES_ENV = "DFC_NATS_ROUTES"

_TRUE_WORDS = frozenset({"1", "true", "yes", "on"})
_FALSE_WORDS = frozenset({"0", "false", "no", "off"})


def _env_text(name: str) -> str | None:
    """读一个环境变量；未设置、或只写了空白，都当“没配”（返回 None）。"""
    raw = os.environ.get(name)
    if raw is None:
        return None
    text = raw.strip()
    return text or None


def _env_switch(name: str) -> bool | None:
    """读布尔开关；未配置返回 None，取值不认识就 fail-closed 报错。"""
    text = _env_text(name)
    if text is None:
        return None
    lowered = text.lower()
    if lowered in _TRUE_WORDS:
        return True
    if lowered in _FALSE_WORDS:
        return False
    raise TransportError(
        "nats_tls_config",
        f"{name}={text!r} 不是合法开关值，只接受 "
        f"{sorted(_TRUE_WORDS)} / {sorted(_FALSE_WORDS)}",
    )


@dataclass(frozen=True)
class NatsTlsConfig:
    """nats-py 客户端 TLS 参数。

    - ``ca_file``：校验服务端证书用的 CA（服务端自签时就是那张证书本身）。
    - ``cert_file`` / ``key_file``：客户端证书与私钥，二者必须同时给出；
      broker 开 ``tls { verify: true }`` 时缺了它们会在握手阶段被拒。
    - ``verify_hostname``：既控制是否校验服务端证书链，也控制是否比对主机名。
      ``False`` 只用于本机调试；**不要**在生产环境用 ``DFC_NATS_TLS_VERIFY=0``。

    ``ssl_context()`` 交出的就是 ``nats.connect(tls=...)`` 接受的对象：nats-py
    对 ``ssl.SSLContext`` 直接透传给 ``asyncio.open_connection``，不再自己拼上下文。
    """

    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    verify_hostname: bool = True

    @classmethod
    def from_env(cls) -> NatsTlsConfig | None:
        """没配任何 TLS 键时返回 None（保持明文/口令连接的原状）。"""
        ca_file = _env_text(NATS_TLS_CA_ENV)
        cert_file = _env_text(NATS_TLS_CERT_ENV)
        key_file = _env_text(NATS_TLS_KEY_ENV)
        verify_hostname = _env_switch(NATS_TLS_VERIFY_ENV)
        if ca_file is None and cert_file is None and key_file is None and verify_hostname is None:
            return None
        return cls(
            ca_file=ca_file,
            cert_file=cert_file,
            key_file=key_file,
            verify_hostname=True if verify_hostname is None else verify_hostname,
        )

    def ssl_context(self) -> ssl.SSLContext:
        """按需构造 SSLContext；配置不自洽或文件读不了时抛 TransportError。

        宁可在建连前失败，也不要把半套配置丢给握手：握手阶段的报错会被
        nats-py 包成“连不上”，运维看不出是证书装错了。
        """
        if (self.cert_file is None) != (self.key_file is None):
            raise TransportError(
                "nats_tls_config",
                f"{NATS_TLS_CERT_ENV} 与 {NATS_TLS_KEY_ENV} 必须成对配置",
                detail=f"cert={self.cert_file!r} key={self.key_file!r}",
            )
        if self.cert_file is not None:
            for label, path in (
                (NATS_TLS_CERT_ENV, self.cert_file),
                (NATS_TLS_KEY_ENV, self.key_file),
            ):
                assert path is not None  # 成对校验已保证
                if not os.path.isfile(path):
                    raise TransportError(
                        "nats_tls_config",
                        f"{label} 指向的文件不存在：{path}",
                    )
        try:
            context = ssl.create_default_context(cafile=self.ca_file or None)
        except OSError as exc:
            raise TransportError(
                "nats_tls_config",
                f"读取 CA 失败：{self.ca_file}",
                detail=repr(exc),
            ) from exc
        if self.verify_hostname:
            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED
        else:
            # 先关 check_hostname 再降 verify_mode，否则新版 Python 直接抛 ValueError。
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        if self.cert_file is not None:
            try:
                context.load_cert_chain(certfile=self.cert_file, keyfile=self.key_file)
            except OSError as exc:
                raise TransportError(
                    "nats_tls_config",
                    f"加载客户端证书失败：{self.cert_file}",
                    detail=repr(exc),
                ) from exc
        return context


def _cluster_routes(raw: str | None = None) -> list[str]:
    """把 ``DFC_NATS_ROUTES``（逗号分隔的 ``host:port``）解析成 seed 列表。

    broker 的 cluster 端口不跑在 ``DFC_NATS_URL`` 上，运维最容易在这里写成
    ``nats://...`` 或漏端口；这里统一归一化成 ``nats://host:port`` 并去重，
    非法条目直接报错，而不是让 nats-py 静默跳过。
    """
    text = _env_text(NATS_ROUTES_ENV) if raw is None else raw
    if text is None or not text.strip():
        return []
    routes: list[str] = []
    seen: set[str] = set()
    for item in text.split(","):
        entry = item.strip()
        if not entry:
            continue
        host, sep, port_text = entry.rpartition(":")
        host = host.strip()
        if not sep or not host or not port_text.isdigit():
            raise TransportError(
                "nats_routes_config",
                f"{NATS_ROUTES_ENV} 里的 {entry!r} 不是 host:port",
            )
        port = int(port_text)
        if not 1 <= port <= 65535:
            raise TransportError(
                "nats_routes_config",
                f"{NATS_ROUTES_ENV} 里的端口越界：{entry!r}",
            )
        if any(ch in host for ch in " \t/@"):
            raise TransportError(
                "nats_routes_config",
                f"{NATS_ROUTES_ENV} 里的主机名非法：{entry!r}（只写 host:port，不要带 scheme）",
            )
        route = f"nats://{host}:{port}"
        if route in seen:
            continue
        seen.add(route)
        routes.append(route)
    return routes


def cluster_routes(raw: str | None = None) -> list[str]:
    """`DFC_NATS_ROUTES` 的公开入口（task-136 约定名），实现见 `_cluster_routes`。"""
    return _cluster_routes(raw)


def _connect_options() -> dict[str, Any]:
    """`nats.connect` 的 TLS/凭据实参（D-232）。

    部署侧 secure 模板（`deploy/nats/conf/nats-linux.secure.conf`）要求 TLS + 三个账号，
    而客户端此前只传地址，所以那份模板只能停在「待启用」。这里把 CA、校验开关、账号/口令、
    token 显式接上，规则与 fail-closed 边界：

    - 只给一半凭据（有账号没口令、有口令没账号）是**配置错误**，不静默退回匿名连接——
      匿名连上去在开了 authorization 的 broker 上只会得到一条难定位的 Authorization Violation；
    - `DFC_NATS_TOKEN` 与账号/口令二选一，同时给也是配置错误；
    - 未配置任何 TLS 键时**不传** `tls=`：维持原来的明文/机会式升级行为，便于没有 TLS 的
      单机部署（`deploy/nats/conf/nats-linux.conf`）继续工作；
    - 配了任一 TLS 键就构造 `ssl.SSLContext` 作为 `tls=` 交给 nats-py；客户端证书
      （`DFC_NATS_TLS_CERT`/`DFC_NATS_TLS_KEY`，必须成对）用于 broker 开 `verify: true`
      的双向 TLS。证书/私钥路径不对是 `TransportError("nats_tls_config")`，建连前就失败；
    - `DFC_NATS_TLS_VERIFY=0` 只放宽证书校验（自签/实验环境），仍走 TLS 握手，不降级明文。

    凭据仍读 `config`（账号/口令/token 的归一在那边做）；TLS 三项刻意直接读 `os.environ`，
    免得 `NatsTlsConfig` 与 `config` 各有一套默认值、部署时口径分叉。
    """
    user = config.nats_user()
    password = config.nats_password()
    token = config.nats_token()
    if token and (user or password):
        raise config.ConfigError("NATS 凭据冲突：token 与账号口令不可同给")
    if user and not password:
        raise config.ConfigError("NATS 凭据不完整：缺少口令")
    if password and not user:
        raise config.ConfigError("NATS 凭据不完整：缺少账号名")

    options: dict[str, Any] = {}
    tls = NatsTlsConfig.from_env()
    if tls is not None:
        # 未配证书时只校验服务端；配了就是 mTLS。self-signed 实验环境的 VERIFY=0
        # 仍在这里走 TLS，不会退回明文。
        options["tls"] = tls.ssl_context()
    if token:
        options["token"] = token
    elif user:
        options["user"] = user
        options["password"] = password
    return options


def _limit_of(source: Any, name: str) -> int | None:
    """读部署侧上限（broker `INFO.max_payload` / stream `config.max_msg_size`）。

    读不到返回 `None`——交给 `verify_backend_limit` 判为核验失败，而不是在这里先默认一个
    乐观值。设计点名禁止的正是「以默认 `max_payload` 推断含 headers 消息可用」。
    """
    value = getattr(source, name, None)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def message_id(subject: str, payload: bytes, headers: dict[str, Any] | None = None) -> str:
    """按业务键派生 JetStream 去重 id（`Nats-Msg-Id`）。

    同一条消息重投必须同 id：`数据源块切分设计.md:44` 要求「按原身份及 PREPARED payload
    重投……不得换序号或载荷」，所以 id 只由 subject、信封里的业务标识与 payload 摘要决定，
    **不含时间与随机数**（`uuid4` 会让每次重投都变成新消息，broker 去重窗口形同虚设）。
    """
    identity: dict[str, Any] = {"subject": subject}
    for key in ("kind", "chunk_id", "epoch", "attempt", "step_id", "edge_id"):
        value = (headers or {}).get(key)
        if value is not None:
            identity[key] = value
    identity["payload_sha256"] = hashlib.sha256(payload).hexdigest()
    return jsonx.canonical_digest(identity)


class NatsBus:
    """JetStream 实现。惰性连接：`provision` 才建立连接。"""

    backend = "nats"

    def __init__(self, url: str | None = None) -> None:
        self.url = url or _url()
        #: 地址列表（`DFC_NATS_URL` 可以是逗号种子列表）；报错信息仍用 `self.url` 原串。
        self.servers = _servers(self.url)
        #: 集群落点由 `DFC_NATS_ROUTES` 补（见 `_seeds`）：只在建连时解析，
        #: 这样进程内改环境变量/单测注入不会和构造时机绑死。
        self._nc: Any = None
        self._js: Any = None
        self._kv: dict[str, Any] = {}
        self._subs: dict[tuple[str, str, str], Any] = {}
        #: 部署侧上限：broker 的 `max_payload`（NATS `INFO`）与 stream 的 `max_msg_size`。
        #: 启动/建流时核验两者都不小于冻结 wire 预算（`接口契约.md:1369`），否则拒绝启动/发布。
        self._broker_max_payload: int | None = None
        self._stream_max_msg_size: int | None = None
        #: D-071：已知 stream 名与「上限可能已过期」标记。重连后（可能换了 broker）必须把
        #: 上限标记为过期，下次发送前回读 broker/stream 的**实际返回**配置再判，不沿用旧值。
        self._stream_name: str | None = None
        self._stream_stale = False

    # ---- 连接 -----------------------------------------------------------
    def _seeds(self) -> list[str]:
        """`DFC_NATS_URL` 的种子 + `DFC_NATS_ROUTES` 补的集群落点（归一化后去重）。

        cluster 端口（默认 6222）和应用端口（默认 4222）不是一回事，运维把两者
        混在 `DFC_NATS_URL` 里会让『主 seed 挂了』直接变成连不上；分开配更不容易写错。
        这里只影响客户端**尝试顺序/落点**，不改 CONNECT 语义，也不建服务端拓扑。
        """
        seeds = list(self.servers)
        for route in cluster_routes():
            if route not in seeds:
                seeds.append(route)
        return seeds

    async def _connect(self) -> None:
        if self._nc is not None and not self._nc.is_closed:
            return
        try:
            import nats
        except ModuleNotFoundError as exc:  # pragma: no cover - 本机已装 nats-py
            raise TransportError(
                "nats_unavailable", "缺少 nats-py 客户端，无法使用 NATS 后端", detail=str(exc)
            ) from exc
        # 凭据/TLS 组合先算：配置错误必须在建连之前就以 `ConfigError` 抛出，不能被下面的
        # 宽 except 包成 `nats_unreachable`（那会让人以为是网络问题，而实际是键配错了）。
        options = _connect_options()
        # 同理：`DFC_NATS_ROUTES` 写错（漏端口、带 scheme）也要在拨号前报
        # `nats_routes_config`，不能混进下面的 `nats_unreachable`。
        servers = self._seeds()
        try:
            self._nc = await nats.connect(
                servers=servers,
                connect_timeout=CONNECT_TIMEOUT_SECONDS,
                max_reconnect_attempts=3,
                # nats-py 2.16 的初始建连循环里，TCP 连上**之后**才失败的路径（TLS 握手、
                # 鉴权被拒、INFO 之后超时）只做 `_close`+重试、不累加 `reconnects`，
                # `max_reconnect_attempts` 因此永远不触发：配置漏了 CA 或口令写错时
                # `nats.connect` 会无限重试（实测 60s 仍未返回），部署上表现为启动卡死
                # 而不是 `nats_unreachable`。首连显式关掉重连 ⇒ 立刻把真实原因抛给上层；
                # 连上之后再打开自动重连（见 `_enable_auto_reconnect`）。
                allow_reconnect=False,
                # 自动重连成功 ⇒ 对端可能已是另一台 broker：把上限标记为过期，
                # 下一次 provision/publish 前重读实际配置（D-071）。
                reconnected_cb=self._on_reconnect,
                **options,
            )
            self._enable_auto_reconnect()
        except Exception as exc:  # nats 的异常族很宽：连不上/鉴权失败都归到这里
            message = f"连不上 NATS 服务器 {self.url}"
            if config.nats_token() or (config.nats_user() and config.nats_password()):
                # 首连已关掉重连（见上），凭据被拒时 nats-py 直接抛 `Authorization Violation`，
                # 但对外仍归到「连不上」这一类，原文只剩 broker 日志里一行 authentication error。
                # 配置了凭据时在文案里点出这层歧义，免得运维把口令问题当网络故障排查。
                message += "（已配置凭据；账号或口令被拒时客户端也报这个错，请看 broker 日志）"
            raise TransportError("nats_unreachable", message, detail=repr(exc)) from exc
        self._js = self._nc.jetstream()
        # nats-py 把 broker `INFO` 里的 `max_payload` 暴露成 `Client.max_payload`（broker 默认
        # 只有 1 MB，远小于 8 MiB 块）。连上就读真实值并核验，不匹配就拒绝启动。
        self._broker_max_payload = _limit_of(self._nc, "max_payload")
        self._verify_broker_limit()

    def _enable_auto_reconnect(self) -> None:
        """把首连时关掉的自动重连重新打开。

        首连必须关重连才能让 TLS/鉴权失败立刻冒出来（见 `_connect` 的注释）；连上之后
        D-071 依赖 broker 掉线后的自动重连与 `reconnected_cb`，所以这里还原开关。
        nats-py 2.16 只在 `Client.options` 里记这个标志，没有公开 setter。
        单测里的假客户端没有 `options`，跳过。
        """
        options = getattr(self._nc, "options", None)
        if isinstance(options, dict):
            options["allow_reconnect"] = True

    def _verify_broker_limit(self) -> None:
        """启动核验：broker 的 `max_payload` 必须容得下冻结 wire 预算。

        为什么要显式核验，而不是「连上了就能发」：nats-py 的 `publish` 只按 `len(payload)`
        比 `max_payload`（`nats/aio/client.py`），含 headers 的消息会被客户端放过、被**服务端**
        按整条消息（控制行 + header 块 + payload）拒收；broker 默认 `max_payload` 又只有 1 MB。
        所以这里读真实上限，不匹配就抛 `wire_budget_mismatch` 拒绝启动——降级继续等于块流
        在生产上直接发不出去。
        """
        try:
            verify_backend_limit(self._broker_max_payload, what="broker max_payload", where=self.url)
        except TransportError:
            log.error(
                "拒绝启动：NATS broker 的 max_payload 小于冻结 wire 预算（%sB < %sB @ %s）",
                self._broker_max_payload,
                MAX_WIRE_MESSAGE_BYTES,
                self.url,
            )
            raise

    async def _on_reconnect(self) -> None:
        """自动重连成功回调：上限全部作废，等下一次发送前重读实际配置。

        这里刻意不抛异常（回调里抛会打断 nats-py 的重连循环），只打标记：
        `_refresh_limits` 在每次 provision/publish 前重读 broker `max_payload`，
        并在标记过期时回读 stream 的 `max_msg_size`——读不到/不足照样阻断。
        """
        self._stream_stale = True
        log.warning(
            "NATS 连接已重连（%s）：broker/stream 上限标记为过期，发送前重读实际配置", self.url
        )

    async def _refresh_limits(self) -> None:
        """发送/建流前重读部署侧**实际返回**的上限（D-071）。

        不能沿用「初次连接读到的 broker 值」或「建流时请求的 stream 值」：broker 热改配置、
        执行中途切到另一台 broker、stream 被重建都会让旧值失真。读不到一律阻断（fail-closed），
        不做乐观降级。
        """
        self._broker_max_payload = _limit_of(self._nc, "max_payload")
        self._verify_broker_limit()
        if self._stream_name is not None and (self._stream_stale or self._stream_max_msg_size is None):
            await self._verify_stream_limit(self._stream_name)

    def _verify_stream_limit_value(self, name: str) -> None:
        try:
            verify_backend_limit(self._stream_max_msg_size, what="stream max_msg_size", where=name)
        except TransportError:
            log.error(
                "拒绝发布：stream %s 的实际 max_msg_size 小于冻结 wire 预算（%sB < %sB）",
                name,
                self._stream_max_msg_size,
                MAX_WIRE_MESSAGE_BYTES,
            )
            raise

    async def _verify_stream_limit(self, name: str) -> None:
        """回读 stream 的实际配置并核验（重连后、或建流没返回配置时用）。"""
        try:
            info = await self._js.stream_info(name)
        except Exception as exc:
            raise TransportError(
                "wire_budget_mismatch",
                "读不到 stream 的实际 max_msg_size，无法确认能容纳冻结 wire 预算",
                detail=f"{name} @ {self.url}: {exc!r}",
            ) from exc
        self._stream_max_msg_size = _limit_of(getattr(info, "config", None), "max_msg_size")
        self._stream_stale = False
        self._verify_stream_limit_value(name)

    def _effective_wire_budget(self) -> int:
        """publish 的有效上限 = 冻结预算与部署侧实际上限的最小值。

        启动/建流已核验「部署侧不小于冻结预算」，正常情况下就是冻结预算；这里再取一次最小
        值，是为了在 broker 热改配置或连接复用时仍然按更严的那条卡住。
        """
        limits = [MAX_WIRE_MESSAGE_BYTES]
        for value in (self._broker_max_payload, self._stream_max_msg_size):
            if value is not None and int(value) >= 0:
                limits.append(int(value))
        return min(limits)

    async def _ensure_stream(self, execution_id: str) -> str:
        from nats.js.api import RetentionPolicy, StreamConfig
        from nats.js.errors import NotFoundError

        name = stream_name(execution_id)
        subjects = [f"dfc.exec.{execution_id}.>"]
        config = StreamConfig(
            name=name,
            subjects=subjects,
            retention=RetentionPolicy.LIMITS,
            max_age=MAX_AGE_HOURS * 3600,
            # 按**整条 wire** 冻结值设，不是 payload 上限：设成 8 MiB 会把「payload 8 MiB +
            # 信封 + headers」这种合法消息挡在 stream 外面（含 headers 的消息按整条计）。
            max_msg_size=MAX_WIRE_MESSAGE_BYTES,
            # 按字节上限保留（架构 §8.8 / `:1826-1831`）：不设就是 broker 默认的「无上限」，
            # 「按上限保留」无从核验。
            max_bytes=stream_max_bytes(),
            storage="file",
            num_replicas=1,
        )
        try:
            info = await self._js.stream_info(name)
        except NotFoundError:
            created = await self._js.add_stream(config=config)
            log.info("已创建 JetStream stream %s", name)
            # D-071：读 broker **实际返回**的配置，不能把请求值当结果——旧 broker 可能忽略
            # 或截断 `max_msg_size`，沿用 `config.max_msg_size` 就是乐观假设。返回值没带配置
            # 时回读一次 `stream_info`，仍读不到 `_verify_stream_limit` 会 fail-closed。
            self._stream_max_msg_size = _limit_of(getattr(created, "config", None), "max_msg_size")
            if self._stream_max_msg_size is None:
                await self._verify_stream_limit(name)
            else:
                self._verify_stream_limit_value(name)
        else:
            # 已存在则只校验 subject 覆盖，不改配置：改配置会重建 stream 并丢掉待消费块。
            if subjects[0] not in tuple(getattr(info.config, "subjects", ()) or ()):
                raise TransportError(
                    "stream_conflict", "已有 stream 的 subject 不覆盖本次执行", detail=name
                )
            # 发布（建流）核验：已有 stream 的 max_msg_size 也必须容得下整条 wire 消息。
            # 旧版本把它设成 8 MiB（= payload 上限），含 headers 的消息会被 stream 拒收。
            self._stream_max_msg_size = _limit_of(getattr(info, "config", None), "max_msg_size")
            self._verify_stream_limit_value(name)
        self._stream_name = name
        self._stream_stale = False
        return name

    async def _eof_kv(self, stream: str) -> Any:
        """EOF 序号索引（KV 桶）。用来回答「EOF 发布了没有」，不依赖消费位点。"""
        kv = self._kv.get(stream)
        if kv is not None:
            return kv
        try:
            kv = await self._js.create_key_value(bucket=f"{stream}_EOF", history=1)
        except Exception:  # 桶已存在时 create 会报错，改用直接打开
            kv = await self._js.key_value(f"{stream}_EOF")
        self._kv[stream] = kv
        return kv

    # ---- 生命周期 -------------------------------------------------------
    async def provision(self, execution_id: str, subjects: Sequence[str]) -> BusManifest:
        await self._connect()
        # 连接被复用（`_connect` 直接返回）时 broker 上限同样可能已经变了：建流前重读一次。
        await self._refresh_limits()
        stream = await self._ensure_stream(execution_id)
        wanted = tuple(dict.fromkeys(str(s) for s in subjects))
        for subject in wanted:
            if not subject.startswith(f"dfc.exec.{execution_id}."):
                raise TransportError("bad_subject", "subject 与 execution 不匹配", detail=subject)
        # 每条边建 durable：consumer 明确到入边，否则两条边共用一个 durable 会互相偷位点。
        for subject in wanted:
            _, step_id, edge_id = self._split(subject)
            durable = durable_name(step_id, edge_id)
            try:
                await self._pull_subscribe(subject, durable, stream)
            except Exception as exc:
                raise TransportError(
                    "nats_consumer_failed", "创建 durable consumer 失败", detail=repr(exc)
                ) from exc
        return BusManifest(
            execution_id=execution_id,
            stream=stream,
            subjects=wanted,
            backend=self.backend,
            config={
                "url": self.url,
                "kind": "nats-jetstream",
                "max_age_hours": MAX_AGE_HOURS,
                "retention": "limits",
                # 预算与部署侧上限一起进 manifest：这就是「本次执行按什么上限发消息」的证据。
                "max_payload_bytes": MAX_PAYLOAD_BYTES,
                "max_wire_message_bytes": MAX_WIRE_MESSAGE_BYTES,
                "broker_max_payload": self._broker_max_payload,
                "stream_max_msg_size": self._stream_max_msg_size,
                # 投递语义与保留上限一起进 manifest：这就是「本次执行按什么确认/重投/保留策略
                # 消费」的证据（`架构设计.md:1836`/`:1839`/`:1826-1831`）。
                "ack_wait_seconds": ACK_WAIT_SECONDS,
                "max_deliver": MAX_DELIVER,
                "stream_max_bytes": stream_max_bytes(),
            },
            generation=1,
            created_at=timeutil.fmt(),
        )

    async def publish(self, subject: str, payload: bytes, *, headers: dict[str, Any] | None = None) -> int:
        execution_id, _, _ = self._split(subject)
        await self._connect()
        if not isinstance(payload, bytes | bytearray):
            raise TransportError("bad_payload", "payload 必须是 bytes", detail=type(payload).__name__)
        data = bytes(payload)
        # D-071：每次发送前重读部署侧实际有效上限；上限未知（拿不到配置、或还没建流）一律
        # 阻断，不用冻结预算冒充部署侧上限。
        await self._refresh_limits()
        if self._stream_max_msg_size is None:
            raise TransportError(
                "wire_budget_mismatch",
                "不知道 stream 的实际 max_msg_size，无法确认能容纳冻结 wire 预算，已阻断发送",
                detail=f"{self._stream_name or '-'} @ {self.url}",
            )
        encoded = encode_headers(headers)
        # D-229：PubAck 丢响应时消息可能已经落盘。重投必须「同身份同载荷」
        # （`数据源块切分设计.md:44`「不得换序号或载荷」），否则 broker 的去重窗口认不出
        # 是同一条，重试就变成两条。去重 id 由业务键派生，禁 uuid4。
        msg_id = message_id(subject, data, headers)
        wire_headers = {**encoded, MSG_ID_HEADER: msg_id}
        # payload 单品超限 → payload_too_large；payload + 信封 + headers 整条超限 →
        # wire_too_large。有效上限取冻结预算与部署侧上限的最小值。注：去重 header 真的会
        # 上网，必须计入预算核验，否则实际字节可能超过冻结上限。
        check_wire_budget(subject, data, wire_headers, budget=self._effective_wire_budget())
        ack: Any = None
        last: BaseException | None = None
        for attempt in range(1, PUBLISH_ATTEMPTS + 1):
            try:
                ack = await self._js.publish(subject, data, headers=wire_headers)
                break
            except Exception as exc:  # 超时/无响应者/连接中断：消息可能已落盘，结果未知
                last = exc
                log.warning(
                    "发布未确认（第 %d/%d 次）subject=%s msg_id=%s：%r",
                    attempt,
                    PUBLISH_ATTEMPTS,
                    subject,
                    msg_id,
                    exc,
                )
        if ack is None:
            # 有界重试已用完：不再重试，也不当它是「肯定没发出去」。结果未知要如实上抛，
            # 由调用方按合同处置（设计 :44「凭可验证 broker 记录补账」）。
            raise TransportError(
                "nats_publish_failed",
                f"发布失败（同一 msg_id 重试 {PUBLISH_ATTEMPTS - 1} 次仍未拿到 PubAck，结果未知）",
                detail={
                    "msg_id": msg_id,
                    "attempts": PUBLISH_ATTEMPTS,
                    "outcome": "unknown",
                    "cause": repr(last),
                },
            ) from last
        seq = int(getattr(ack, "seq", 0) or 0)
        if str((headers or {}).get("kind", "")).upper() == "EOF":
            # 记录 EOF 的 stream 序号：eof() 判定要用它，且不能依赖「本进程还记得」。
            kv = await self._eof_kv(stream_name(execution_id))
            try:
                await kv.put(subject, str(seq).encode())
            except Exception as exc:  # pragma: no cover - KV 写入失败属 broker 故障
                raise TransportError("nats_kv_failed", "登记 EOF 序号失败", detail=repr(exc)) from exc
        return seq

    @staticmethod
    def _consumer_config(durable: str | None = None, subject: str | None = None) -> Any:
        """durable consumer 的配置：显式确认 + 确认等待 + 投递上限（+ 过滤 subject）。

        依据 `docs/design/数织云DFC架构设计.md:1836`（显式确认、示例等待 300 秒，须大于单块
        最坏处理时间）与 `:1839`（示例最多投递 5 次、每 worker 单块在途）。`ack_policy`
        显式给 `explicit`：不 auto-ack，块才算「处理完才确认」。

        给了 `durable` 就把名字一起带上：`add_consumer()` 靠它找到同名 consumer 做对齐
        （见 `_align_consumer`）；不传则只建配置，供 `pull_subscribe(config=…)` 新建场景用。

        `subject` 是**必须一起带上**的过滤条件：一条执行流里每条入边各有自己的 durable，
        consumer 只该收本边 subject 的块。`pull_subscribe` 内部只在自己的 config 上补
        `filter_subject`，而对齐用的 `add_consumer` 是我们自己拼的 config —— 漏了就变成
        「这个 durable 收整条 stream 的所有 subject」，会把别的边的块抢过来（真机实测过：
        对齐后 `filter_subject` 变 `null`，正是漏了这一个字段）。
        """
        from nats.js.api import ConsumerConfig

        fields: dict[str, Any] = {
            "ack_policy": "explicit",
            "ack_wait": ACK_WAIT_SECONDS,
            "max_deliver": MAX_DELIVER,
        }
        if durable:
            fields["durable_name"] = durable
            fields["name"] = durable
        if subject:
            fields["filter_subject"] = subject
        return ConsumerConfig(**fields)

    @staticmethod
    def _consumer_shape(config: Any) -> tuple[float | None, int | None]:
        """从 `ConsumerConfig` / `ConsumerInfo.config` 里取 `(ack_wait 秒, max_deliver)`。

        nats-py 把 broker 的纳秒值换算成秒，所以这里直接是秒；拿不到就是 `None`（未知）。
        """
        ack_wait = getattr(config, "ack_wait", None)
        max_deliver = getattr(config, "max_deliver", None)
        if ack_wait is None and isinstance(config, dict):
            ack_wait = config.get("ack_wait")
            max_deliver = config.get("max_deliver")
        return (
            float(ack_wait) if ack_wait is not None else None,
            int(max_deliver) if max_deliver is not None else None,
        )

    async def _read_consumer_shape(self, stream: str, durable: str) -> tuple[float | None, int | None] | None:
        """读 broker 上同名 durable 的现有 `(ack_wait, max_deliver)`；读不到返回 `None`。"""
        consumer_info = getattr(self._js, "consumer_info", None)
        if consumer_info is None:
            return None
        try:
            info = await consumer_info(stream, durable)
        except Exception as exc:  # noqa: BLE001 - 读不到按「未知」处理，仍尝试对齐
            log.debug("读取 consumer 配置失败（按未知处理）：stream=%s durable=%s 错误=%r", stream, durable, exc)
            return None
        return self._consumer_shape(getattr(info, "config", info))

    async def _align_consumer(self, stream: str, durable: str, subject: str) -> None:
        """把已存在的同名 durable 对齐到 `_consumer_config()`（幂等、失败不阻断）。

        为什么需要：nats-py 的 `pull_subscribe(config=…)` 只在**新建** consumer 时使用配置，
        durable 已存在时走 `should_create=False`、`config` 被静默忽略（task-212 真机实测：旧
        `ack_wait=30s / max_deliver=1` 的 consumer 再 `provision()` 仍读回 30/1）。旧配置会让
        300 秒单块在途失效、重投提前到 30 秒，长步骤就会被第二个 worker 重复领取。

        补救只能走 `add_consumer()`（对同名 durable 是 upsert，实测能把 30/1 改回 300/5）；
        nats-py 2.17.0 没有 `update_consumer`，裸 `{"action": "update"}` 被服务端 400 拒
        （`err_code 10025`）。对齐是「尽力而为」：任何失败都只记 warning，绝不挡建连。
        """
        expected = (float(ACK_WAIT_SECONDS), MAX_DELIVER)
        actual = await self._read_consumer_shape(stream, durable)
        if actual == expected:
            log.debug(
                "durable consumer 配置已对齐，无需更新：stream=%s durable=%s ack_wait=%ss max_deliver=%s",
                stream,
                durable,
                expected[0],
                expected[1],
            )
            return
        add_consumer = getattr(self._js, "add_consumer", None)
        if add_consumer is None:
            log.warning(
                "JetStream 客户端没有 add_consumer，跳过 durable 配置对齐（broker 侧可能仍是旧配置）："
                "stream=%s durable=%s 期望 ack_wait=%ss max_deliver=%s 实际=%s",
                stream,
                durable,
                expected[0],
                expected[1],
                actual,
            )
            return
        try:
            info = await add_consumer(stream, config=self._consumer_config(durable, subject))
        except TypeError:
            log.warning(
                "add_consumer 不接受 config 形参，跳过 durable 配置对齐：stream=%s durable=%s "
                "期望 ack_wait=%ss max_deliver=%s 实际=%s",
                stream,
                durable,
                expected[0],
                expected[1],
                actual,
            )
            return
        except Exception as exc:  # noqa: BLE001 - 对齐失败不能让建连失败
            log.warning(
                "durable consumer 配置对齐失败（继续使用 broker 现有配置）：stream=%s durable=%s "
                "期望 ack_wait=%ss max_deliver=%s 实际=%s 错误=%r",
                stream,
                durable,
                expected[0],
                expected[1],
                actual,
                exc,
            )
            return
        after = self._consumer_shape(getattr(info, "config", info))
        if after == expected:
            log.info(
                "durable consumer 配置已对齐：stream=%s durable=%s ack_wait=%ss max_deliver=%s"
                "（原为 ack_wait=%s max_deliver=%s）",
                stream,
                durable,
                expected[0],
                expected[1],
                actual[0] if actual else None,
                actual[1] if actual else None,
            )
        else:
            log.warning(
                "durable consumer 配置对齐后仍不符：stream=%s durable=%s 期望 ack_wait=%ss "
                "max_deliver=%s 实际=%s",
                stream,
                durable,
                expected[0],
                expected[1],
                after,
            )

    async def _pull_subscribe(self, subject: str, durable: str, stream: str) -> Any:
        """建/取 durable pull consumer，把 `_consumer_config()` 带上去，并对齐已有 consumer。

        `config=` 是 nats-py `pull_subscribe` 的官方形参；但既有单测的假 JetStream 只实现了
        `(subject, durable, stream)` 三个形参，传 `config=` 会 `TypeError`。为了不改测试，这里
        在 `TypeError` 时退化为不传配置（等价于 broker 默认），并把退化事实记进日志——不能
        静默：真机上退化意味着 ack_wait/max_deliver 没生效。

        拿订阅后**还要再对齐一次**（`_align_consumer`）：`config=` 只在新建 consumer 时生效，
        durable 已存在时 nats-py 走 `should_create=False` 直接把配置丢掉（task-212 真机实测：
        旧 `ack_wait=30s / max_deliver=1` 的 consumer 再 `provision()` 仍读回 30/1）。不对齐
        就意味着 300 秒单块在途失效、30 秒后长步骤被重投给第二个 worker。
        """
        config = self._consumer_config(durable, subject)
        try:
            sub = await self._js.pull_subscribe(subject, durable=durable, stream=stream, config=config)
        except TypeError:
            log.warning(
                "pull_subscribe 不接受 consumer 配置，已退化为 broker 默认（ack_wait/max_deliver 未生效）：%s",
                durable,
            )
            sub = await self._js.pull_subscribe(subject, durable=durable, stream=stream)
        # 自愈是「尽力而为」：任何失败都只留日志，绝不能让建连失败（原订阅仍然可用）。
        try:
            await self._align_consumer(stream, durable, subject)
        except Exception as exc:  # noqa: BLE001 - 对齐失败不得影响建连
            log.warning(
                "durable consumer 配置对齐异常（继续使用现有订阅）：stream=%s durable=%s 错误=%r",
                stream,
                durable,
                exc,
            )
        return sub

    async def _subscription(self, subject: str, group: str, stream: str, *, replay_from: int | None) -> Any:
        if replay_from is not None:
            # 重放：临时 push 订阅按起始序号投递，不推进 durable 的位点（§8.16）。
            return await self._js.subscribe(
                subject,
                stream=stream,
                config={"deliver_policy": "by_start_sequence", "opt_start_seq": int(replay_from), "ack_policy": "explicit"},
            )
        key = (stream, subject, group)
        sub = self._subs.get(key)
        if sub is None:
            sub = await self._pull_subscribe(subject, group, stream)
            self._subs[key] = sub
        return sub

    async def consume(
        self,
        subject: str,
        group: str,
        from_seq: int | None = None,
        *,
        follow: bool = False,
        idle_timeout: float = 1.0,
        batch: int = FETCH_BATCH,
    ) -> AsyncIterator[tuple[int, bytes, dict[str, Any]]]:
        """逐条消费。取到消息 → 交给调用方 → 恢复执行时才 `ack`（at-least-once）。"""
        import nats.errors

        execution_id, _, _ = self._split(subject)
        await self._connect()
        stream = stream_name(execution_id)
        sub = await self._subscription(subject, group, stream, replay_from=from_seq)
        remaining = int(batch)
        while remaining > 0 or follow:
            try:
                messages = await sub.fetch(min(remaining, FETCH_BATCH) if remaining > 0 else FETCH_BATCH, timeout=idle_timeout)
            except nats.errors.TimeoutError:
                if not follow:
                    return
                if await self.eof(subject, group):
                    return
                continue
            except Exception as exc:
                raise TransportError("nats_fetch_failed", "拉取消息失败", detail=repr(exc)) from exc
            if not messages:
                if not follow:
                    return
                if await self.eof(subject, group):
                    return
                continue
            for message in messages:
                headers = decode_headers(dict(message.headers or {}))
                payload = bytes(message.data)
                seq = self._message_seq(message, headers)
                yield seq, payload, headers
                try:
                    await message.ack()
                except Exception as exc:  # pragma: no cover - ack 失败会让 broker 重投，属预期
                    log.warning("ack 失败（将重投）：%s", exc)
                remaining -= 1
                if remaining <= 0 and not follow:
                    return

    @staticmethod
    def _message_seq(message: Any, headers: dict[str, Any]) -> int:
        """消息序号：优先 stream seq（跨重启稳定），退化为 metadata 里的值。

        不能用「本地计数器」冒充序号：位点要跨进程续读，计数器一重启就归零。
        """
        meta = getattr(message, "metadata", None)
        if meta is not None:
            try:
                return int(meta.sequence.stream)
            except Exception:  # pragma: no cover
                pass
        try:
            reply = getattr(message, "reply", "") or ""
            token = reply.rsplit(".", 1)[-1]
            if token.isdigit():
                return int(token)
        except Exception:  # pragma: no cover
            pass
        return int(headers.get("seq", 0) or 0)

    async def eof(self, subject: str, group: str) -> bool:
        """EOF 已发布 **且** 该组已越过它（§8.2.4：短暂缺块不等于 EOF）。"""
        execution_id, _, _ = self._split(subject)
        await self._connect()
        stream = stream_name(execution_id)
        kv = await self._eof_kv(stream)
        try:
            raw = await kv.get(subject)
        except Exception:  # 键不存在
            return False
        try:
            eof_seq = int(raw.value.decode())
        except (TypeError, ValueError, AttributeError):
            return False
        try:
            info = await self._js.consumer_info(stream, group)
        except Exception:
            return False
        ack_floor = getattr(getattr(info, "ack_floor", None), "stream", 0)
        return int(ack_floor or 0) >= eof_seq

    async def cleanup(self, execution_id: str) -> None:
        await self._connect()
        name = stream_name(execution_id)
        for key in [k for k in self._subs if k[0] == name]:
            self._subs.pop(key, None)
        try:
            await self._js.delete_stream(name)
        except Exception as exc:
            log.warning("删除 stream %s 失败（可能已不存在）：%s", name, exc)
        kv = self._kv.pop(name, None)
        if kv is not None:
            try:
                await self._js.delete_key_value(f"{name}_EOF")
            except Exception:  # pragma: no cover - 桶可能已随 stream 消失
                pass

    async def close(self) -> None:
        self._subs.clear()
        if self._nc is not None and not self._nc.is_closed:
            try:
                await self._nc.drain()
            except Exception:  # pragma: no cover
                await self._nc.close()
        self._nc = None
        self._js = None
        self._kv.clear()

    # ---- 内部 -----------------------------------------------------------
    @staticmethod
    def _split(subject: str) -> tuple[str, str, str]:
        parts = str(subject).split(".")
        if len(parts) != 5 or parts[0] != "dfc" or parts[1] != "exec":
            raise TransportError("bad_subject", "subject 必须形如 dfc.exec.<execution>.<step>.<edge>", detail=subject)
        return parts[2], parts[3], parts[4]