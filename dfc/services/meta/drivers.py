"""数据源驱动登记表（契约 §9.2「首发白名单」）。

这里是**唯一**知道「某个驱动接受哪些 config 键、有哪些能力、装没装驱动」的地方。
handler 与服务层都只问本模块，不许在别处再写一份 type → 字段的映射。

设计纪律：

- 登记表是白名单。未登记的类型一律 `400 datasource.unsupported_type`，
  即便库里有历史行（老 DDL 注释里出现过 sqlserver/oracle/dameng/kingbase）。
- 只做**语法与目标策略**校验，保存时**不装驱动、不连客源**；真正连接发生在
  `POST /datasources/{id}/test`、结构探测与预览，那里也要按同一套目标策略复核
  （每次 DNS 解析与重定向后复核，不能只校验原始域名）。
- 口令类字段永远进 `credentials`（加密成 `cred_cipher`），不进 `config`；
  `config` 在响应里回显为脱敏形状，凭据字段连「是否已设置」都不给。
- `capabilities` 由登记表派生而不是入库：登记表升级后库内副本会过期。
- `driver_installed` 按**真实安装态**判定（模块可导入 + 版本满足 `pyproject.toml`
  声明的下限 + 声明的扩展存在），探测实现在 `dfc/runtime/connectors/driver_probe.py`：
  **不导入**驱动模块（避免在 API 进程里执行第三方驱动初始化代码），而「登记表里有
  这一行」或「模块名在 sys.path 上」都不再等于「已安装」。
"""

from __future__ import annotations

import ipaddress
import re
import socket
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from dfc import config
from dfc.common.errors import ApiError, bad_param
from dfc.runtime.connectors import driver_probe

SOURCE_CLASS_SQL = "sql"
SOURCE_CLASS_NOSQL = "nosql"
SOURCE_CLASS_MQ = "mq"
SOURCE_CLASS_OBJECT = "object"
SOURCE_CLASS_FILE = "file"

CLASS_LABELS = {
    SOURCE_CLASS_SQL: "关系型数据库",
    SOURCE_CLASS_NOSQL: "NoSQL",
    SOURCE_CLASS_MQ: "消息队列",
    SOURCE_CLASS_OBJECT: "对象存储",
    SOURCE_CLASS_FILE: "文件输入",
}

#: 云元数据与控制面地址：任何情况下都不允许被当作客户数据源
BLOCKED_HOSTS = {
    "169.254.169.254",  # 各云厂商元数据
    "100.100.100.200",  # 阿里云元数据
    "metadata.google.internal",
}

#: 凭据字段名（跨驱动统一按名字识别，防止口令被写进 config 回显出去）
SECRET_KEYS = frozenset(
    {"password", "passwd", "pwd", "secret", "secret_key", "token", "sasl_password", "access_key"}
)
MASK = "******"


@dataclass(frozen=True)
class DriverSpec:
    """一个驱动的全部静态知识。"""

    key: str
    label: str
    source_class: str
    driver_module: str | None
    required: tuple[str, ...]
    optional: tuple[str, ...] = ()
    secret_fields: tuple[str, ...] = ()
    default_port: int | None = None
    can_read: bool = True
    can_write: bool = True
    stable_order: bool = False
    checkpoint_kind: str = "none"
    block_atomic: bool = False

    @property
    def accepted(self) -> tuple[str, ...]:
        return self.required + self.optional


#: 首发白名单（契约 §9.2）。未出现于此的类型一律拒绝。
REGISTRY: dict[str, DriverSpec] = {
    "postgresql": DriverSpec(
        key="postgresql",
        label="PostgreSQL",
        source_class=SOURCE_CLASS_SQL,
        driver_module="psycopg",
        required=("host", "port", "db_name", "user"),
        optional=("ssl", "sslmode", "schema", "connect_timeout"),
        secret_fields=("password",),
        default_port=5432,
        can_read=True,
        can_write=True,
        stable_order=True,
        checkpoint_kind="key",
        block_atomic=True,
    ),
    "mysql": DriverSpec(
        key="mysql",
        label="MySQL",
        source_class=SOURCE_CLASS_SQL,
        driver_module="pymysql",
        required=("host", "port", "db_name", "user"),
        optional=("ssl", "ssl_ca", "charset", "connect_timeout"),
        secret_fields=("password",),
        default_port=3306,
        can_read=True,
        can_write=True,
        stable_order=True,
        checkpoint_kind="key",
        block_atomic=True,
    ),
    "kafka": DriverSpec(
        key="kafka",
        label="Kafka",
        source_class=SOURCE_CLASS_MQ,
        driver_module="kafka",
        required=("bootstrap_servers", "security_protocol"),
        optional=("sasl_mechanism", "sasl_username", "group_id", "ssl_ca", "client_id"),
        secret_fields=("sasl_password",),
        default_port=9092,
        can_read=True,
        can_write=True,
        stable_order=False,
        checkpoint_kind="offset",
        block_atomic=False,
    ),
    "mongodb": DriverSpec(
        key="mongodb",
        label="MongoDB",
        source_class=SOURCE_CLASS_NOSQL,
        driver_module="pymongo",
        required=("endpoints", "database", "auth_mode"),
        optional=("username", "replica_set", "auth_source", "tls", "connect_timeout"),
        secret_fields=("password",),
        default_port=27017,
        can_read=True,
        can_write=True,
        stable_order=False,
        checkpoint_kind="none",
        block_atomic=False,
    ),
    "redis": DriverSpec(
        key="redis",
        label="Redis",
        source_class=SOURCE_CLASS_NOSQL,
        driver_module="redis",
        required=("endpoints", "auth_mode"),
        optional=("db", "tls", "connect_timeout"),
        secret_fields=("password",),
        default_port=6379,
        can_read=True,
        can_write=True,
        stable_order=False,
        checkpoint_kind="none",
        block_atomic=False,
    ),
    "file": DriverSpec(
        key="file",
        label="文件输入",
        source_class=SOURCE_CLASS_FILE,
        driver_module=None,
        # FILE 只接收 §9.2.1 上传流程产生的 input_id，拒绝路径/URL/bucket。
        # input_id 不是建源必填：上传流程以「file 型数据源」为容器（POST 需要 ds_id），
        # 若建容器时就强制 input_id，则「先有源后有文件、先有源才能传文件」互为死锁。
        # 给了就必须是**本数据源下已就绪**的文件，校验在 datasource.create/update 里做。
        required=(),
        optional=("input_id",),
        can_read=True,
        can_write=False,
        stable_order=True,
        checkpoint_kind="row_index",
        block_atomic=True,
    ),
}

#: 明确禁用（附录 A 的历史类型 + 常见对象存储）：报错时提示首发白名单
DISABLED_TYPES = {
    "sqlserver": "SQL Server",
    "oracle": "Oracle",
    "dameng": "达梦",
    "kingbase": "人大金仓",
    "sqlite": "SQLite",
    "s3": "S3 / 对象存储",
    "minio": "MinIO",
    "oss": "阿里云 OSS",
}

WHITELIST_HINT = "首发白名单：PostgreSQL、MySQL、Kafka、MongoDB、Redis、文件输入"


def spec_of(ds_type: Any) -> DriverSpec:
    """取驱动登记；未知/禁用类型一律 400。"""
    key = ds_type.strip().lower() if isinstance(ds_type, str) else ""
    if not key:
        raise bad_param("type", "必须指定数据源类型")
    spec = REGISTRY.get(key)
    if spec is None:
        if key in DISABLED_TYPES:
            raise ApiError(
                "datasource.unsupported_type",
                f"暂不支持 {DISABLED_TYPES[key]} 类型；{WHITELIST_HINT}",
            )
        raise ApiError("datasource.unsupported_type", f"未知数据源类型「{key}」；{WHITELIST_HINT}")
    return spec


def driver_installed(spec: DriverSpec) -> bool:
    """真实安装态：模块可导入 + 版本匹配 + 声明的扩展存在（探测见 `driver_probe`）。

    只判本机安装态，**不发起外部连接**（契约 `:774`「配置保存不安装驱动、不自动访问
    客户系统」）；FILE 这类 `driver_module is None` 的类型不需要 Python 驱动。
    """
    if spec.driver_module is None:
        return True
    return driver_probe.installed(spec.key, spec.driver_module)


def capabilities(ds_type: str) -> dict[str, Any]:
    spec = spec_of(ds_type)
    return {
        "can_read": spec.can_read,
        "can_write": spec.can_write,
        "stable_order": spec.stable_order,
        "checkpoint_kind": spec.checkpoint_kind,
        "block_atomic": spec.block_atomic,
        "driver_installed": driver_installed(spec),
    }


def assert_allowed_target(host: str, port: int | None) -> None:
    """目标策略：禁止 loopback / 链路本地 / 云元数据 / 控制面地址。

    契约 §9.2 要求「每次解析与重定向后校验」，所以这里对**解析结果**逐 IP 校验，
    不能只看原始字符串。
    """
    text = (host or "").strip()
    if not text:
        raise bad_param("host", "地址不能为空")
    if "/" in text or "://" in text or text.startswith("-"):
        raise bad_param("host", "地址只能是主机名或 IP，不带协议、路径")
    lowered = text.lower()
    if lowered in BLOCKED_HOSTS:
        raise bad_param("host", "不允许连接云元数据或平台控制面地址")
    # 部署显式批准的回环目标（DFC_ALLOW_LOOPBACK_TARGETS /
    # DFC_LOOPBACK_SOURCE_ALLOWLIST 指向的白名单文件）；未批准时一律拒绝。
    # 同时用原文与 IP 标准写法比对：`::1` 的完整写法是
    # `0:0:0:0:0:0:0:1`，不归一化会让同一地址被误拒。
    try:
        loopback_key = str(ipaddress.ip_address(lowered))
    except ValueError:
        loopback_key = lowered
    loopback_allowed = (
        lowered in config.ALLOW_LOOPBACK_TARGETS
        or loopback_key in config.ALLOW_LOOPBACK_TARGETS
    )

    def _check_ip(raw: str) -> None:
        try:
            ip = ipaddress.ip_address(raw)
        except ValueError:
            return
        if ip.is_loopback and not loopback_allowed:
            raise bad_param("host", f"不允许连接本机回环地址 {raw}")
        if ip.is_link_local:
            raise bad_param("host", "不允许连接链路本地/元数据地址")
        if ip.is_multicast or ip.is_unspecified:
            raise bad_param("host", f"不允许连接特殊地址 {raw}")
        if ip.version == 4 and str(ip) == "169.254.169.254":
            raise bad_param("host", "不允许连接云元数据地址")

    _check_ip(lowered)
    try:
        infos = socket.getaddrinfo(lowered, None, proto=socket.IPPROTO_TCP)
    except (socket.gaierror, UnicodeError):
        # 解析不了不当场拒绝（客户内网域名可能只在部署环境可解析），
        # 但真连时解析失败会由 test / preview 报 datasource.upstream_error。
        return
    for info in infos:
        _check_ip(info[4][0])

    if port is not None and not -1 < int(port) < 65536:
        raise bad_param("port", "端口必须在 1..65535 之间")


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise bad_param(field, "必须是非空字符串")
    return value.strip()


def _port(value: Any, field: str = "port") -> int:
    if isinstance(value, bool):
        raise bad_param(field, "端口必须是整数")
    if isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip(), 10)
    elif isinstance(value, int):
        number = value
    else:
        raise bad_param(field, "端口必须是整数")
    if not 1 <= number <= 65535:
        raise bad_param(field, "端口必须在 1..65535 之间")
    return number


def _endpoints(value: Any, field: str = "endpoints", default_port: int | None = None) -> list[str]:
    """`["10.0.0.1:9092", ...]` 或 `"a:9092,b:9092"` → 规范化列表。"""
    items: list[str]
    if isinstance(value, str):
        items = [part for part in value.replace(";", ",").split(",") if part.strip()]
    elif isinstance(value, (list, tuple)):
        items = []
        for part in value:
            if not isinstance(part, str):
                raise bad_param(field, "元素必须是 host:port 字符串")
            if part.strip():
                items.append(part.strip())
    else:
        raise bad_param(field, "必须是字符串数组，或逗号分隔的 host:port")
    if not items:
        raise bad_param(field, "至少需要一个 host:port")
    result: list[str] = []
    for item in items:
        text = item.strip()
        if "://" in text:
            raise bad_param(field, "不要带协议前缀，只写 host:port")
        if ":" in text:
            host, _, port_text = text.rpartition(":")
            port = _port(port_text, field)
        else:
            host, port = text, default_port
            if port is None:
                raise bad_param(field, "缺少端口")
        assert_allowed_target(host, port)
        result.append(f"{host.strip()}:{port}")
    return result


def normalize_config(
    ds_type: str,
    config: Any,
    *,
    legacy: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, str], dict[str, str]]:
    """校验并归一 config。

    返回 `(config, credentials, columns)`：
    - `config`：可回显的脱敏配置（**不含**任何凭据字段）；
    - `credentials`：要从口令字段抽出来的键值（调用方负责加密）；
    - `columns`：为兼容既有列（`host` / `db_name` / `db_user` 是非空列）而派生的值。
    """
    spec = spec_of(ds_type)
    raw = dict(config or {})
    if legacy:
        # 兼容 SQL 旧入参 host/port/db_name/user 平铺在顶层：先归一，且不能与 config 冲突
        for old, new in (("host", "host"), ("port", "port"), ("db_name", "db_name"), ("user", "user")):
            if old not in legacy:
                continue
            value = legacy[old]
            if value in (None, ""):
                continue
            if new in raw and str(raw[new]).strip() != str(value).strip():
                raise bad_param(new, f"与兼容字段 {old} 冲突，只能保留一种写法")
            raw.setdefault(new, value)

    unknown = [key for key in raw if key not in spec.accepted and key not in SECRET_KEYS]
    if unknown:
        raise bad_param(unknown[0], f"{spec.label} 不支持该配置项；可填 {', '.join(spec.accepted)}")

    for field in spec.required:
        if field not in raw or raw[field] in (None, ""):
            raise bad_param(field, f"{spec.label} 必填")

    credentials: dict[str, str] = {}
    for key in list(raw):
        if key in SECRET_KEYS:
            value = raw.pop(key)
            if value not in (None, ""):
                credentials[key] = str(value)

    normalized: dict[str, Any] = {}
    if spec.source_class == SOURCE_CLASS_SQL:
        host = _text(raw["host"], "host")
        port = _port(raw["port"])
        assert_allowed_target(host, port)
        normalized["host"] = host
        normalized["port"] = port
        normalized["db_name"] = _text(raw["db_name"], "db_name")
        normalized["user"] = _text(raw["user"], "user")
        for key in spec.optional:
            if raw.get(key) not in (None, ""):
                normalized[key] = raw[key]
    elif spec.source_class == SOURCE_CLASS_MQ:
        servers = _endpoints(raw["bootstrap_servers"], "bootstrap_servers", spec.default_port)
        protocol = _text(raw["security_protocol"], "security_protocol").upper()
        if protocol not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
            raise bad_param(
                "security_protocol",
                "必须是 PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL",
            )
        normalized["bootstrap_servers"] = servers
        normalized["security_protocol"] = protocol
        if protocol.startswith("SASL"):
            mechanism = _text(raw.get("sasl_mechanism") or "", "sasl_mechanism").upper()
            if mechanism not in ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"):
                raise bad_param("sasl_mechanism", "SASL 模式必须给出 PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512")
            normalized["sasl_mechanism"] = mechanism
            normalized["sasl_username"] = _text(raw.get("sasl_username") or "", "sasl_username")
            if "sasl_password" not in credentials:
                raise bad_param("sasl_password", "SASL 模式必须给出口令")
        elif "sasl_mechanism" in raw or "sasl_username" in raw:
            raise bad_param("sasl_mechanism", "非 SASL 模式不应出现 SASL 配置")
        for key in spec.optional:
            if raw.get(key) not in (None, ""):
                normalized[key] = raw[key]
    elif spec.source_class == SOURCE_CLASS_NOSQL:
        endpoints = _endpoints(raw["endpoints"], "endpoints", spec.default_port)
        auth_mode = _text(raw["auth_mode"], "auth_mode").lower()
        if auth_mode not in ("none", "password", "uri"):
            raise bad_param("auth_mode", "必须是 none / password / uri")
        normalized["endpoints"] = endpoints
        normalized["auth_mode"] = auth_mode
        if auth_mode == "password":
            normalized["username"] = _text(raw.get("username") or "", "username")
            if "password" not in credentials:
                raise bad_param("password", "password 认证必须给出口令")
        if "database" in spec.required:
            normalized["database"] = _text(raw["database"], "database")
        if auth_mode != "password" and "username" in raw:
            raise bad_param("username", "仅在 auth_mode=password 时接受用户名")
        for key in spec.optional:
            if raw.get(key) not in (None, ""):
                normalized[key] = raw[key].strip() if isinstance(raw[key], str) else raw[key]
    else:  # FILE
        binder = raw.get("input_id")
        if isinstance(binder, str) and binder.strip():
            normalized["input_id"] = _text(binder, "input_id")
        for banned in ("path", "url", "bucket", "storage_ref"):
            if banned in raw:
                raise bad_param(banned, "文件输入只接受上传流程产生的 input_id，不接受路径/URL/bucket")

    columns = {
        "host": _endpoints(normalized["bootstrap_servers"], default_port=spec.default_port)[0]
        if spec.source_class == SOURCE_CLASS_MQ
        else normalized.get("host")
        or (normalized["endpoints"][0] if spec.source_class == SOURCE_CLASS_NOSQL else "")
        or (normalized.get("input_id", "") if spec.source_class == SOURCE_CLASS_FILE else ""),
        "db_name": normalized.get("db_name") or normalized.get("database") or "",
        "db_user": normalized.get("user") or normalized.get("username") or "",
    }
    return normalized, credentials, columns


def desensitize_config(config: Any) -> dict[str, Any]:
    """回显用配置：抹掉任何看起来像凭据的键（双保险，normalize 已抽走）。"""
    if not isinstance(config, dict):
        return {}
    return {
        key: (MASK if str(key).lower() in SECRET_KEYS else value)
        for key, value in config.items()
    }


def driver_hint() -> str:
    """给部署文档/前端用的白名单说明。"""
    return "、".join(f"{spec.label}({spec.key})" for spec in REGISTRY.values())


def split_target(host: Any) -> tuple[str, int | None]:
    """把 `dfc_datasource.host` 列里的 `host:port` 拆回 API 形状（架构 §3.4）。

    列里带端口是为了让旧表和运维脚本可读；API 契约把 host/port 拆成两个字段。
    规则：按最后一个 `:` 切，只有尾部全是数字才当端口，否则原样返回、端口为 None
    （FILE 类型的这一列存的是 `input_id`，MQ/NoSQL 存的是第一个端点）。
    """
    text = "" if host is None else str(host).strip()
    if not text:
        return ("", None)
    head, sep, tail = text.rpartition(":")
    if sep and tail.isdigit():
        port = int(tail, 10)
        if 1 <= port <= 65535:
            return (head, port)
    return (text, None)


_REDACTION_PATTERNS = (
    (r"(?i)(password|passwd|pwd)\s*=\s*[^ ;,)]*", r"\1=***"),
    (r"(?i)(sasl_password|secret|secret_key|token|access_key)\s*=\s*[^ ;,)]*", r"\1=***"),
    (r"(?i)//([^:/@\s]+):([^@/\s]+)@", r"//\1:***@"),
)


def desensitize_text(text: Any) -> str:
    """把驱动异常文本里的口令/连接串凭据替换成 `***`（§3.4.1 第三条纪律）。

    驱动 `OperationalError` 常带完整连接串，写进 `remark`/`last_error`/审计之前
    必须过一遍这里；`dfc/runtime/connectors/base.py::redact` 是执行面用的同规则副本。
    """
    cleaned = "" if text is None else str(text)
    for pattern, repl in _REDACTION_PATTERNS:
        cleaned = re.sub(pattern, repl, cleaned)
    return cleaned