"""运行配置。

所有可变项都来自进程环境变量 `DFC_*`，不读写 `.env`（避免把凭据落到仓库）。
契约 §9.5 的硬约束在这里生效：`DFC_SECRET_KEY` 必须是 base64 编码的 32 字节，
否则**拒绝启动**；密钥缺失时是否允许启动由调用方结合库内是否已有密文决定。
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import ipaddress
import logging
import os
from collections.abc import Mapping
from pathlib import Path

log = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent.parent
DOCS_DIR = BASE_DIR / "docs"
WEB_DIST = BASE_DIR / "web" / "dist"
LOG_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"

SECRET_KEY_ENV = "DFC_SECRET_KEY"
SECRET_KEY_OLD_ENV = "DFC_SECRET_KEY_OLD"

SECRET_KEY_BYTES = 32

GENERATE_SECRET_KEY_HINT = (
    'python -c "import base64,secrets;'
    "print(base64.b64encode(secrets.token_bytes(32)).decode())\""
)


class ConfigError(RuntimeError):
    """配置缺失或非法。启动期必须失败，不允许带病运行。"""


#: 运行环境闭集（`docs/design/部署与运维.md` §5.1 裁决、`:387` 环境合同）：值**大小写
#: 精确**，不设 `prod` 之类别名；**只有变量不存在**才按 production，显式空串、仅空白
#: 与其他非闭集值一律配置校验失败，不 trim、不改大小写、不把空串视为未声明。非法值
#: 必须让启动失败，绝不能归一成 dev/test —— 否则重建闸门会被一个拼错的变量悄悄打开。
ENV_ENV = "DFC_ENV"
ENVIRONMENTS: tuple[str, ...] = ("production", "dev", "test")
PRODUCTION_ENV = "production"


def environment(env: Mapping[str, str] | None = None) -> str:
    """读并校验 `DFC_ENV` 闭集；非法值抛 `ConfigError`（fail closed）。"""

    raw = (os.environ if env is None else env).get(ENV_ENV)
    # 只有「变量不存在」按 production（设计 `:387`）：显式空串也是非法值，
    # 不能当成未声明，否则空的 env 文件行会静默把环境降级成 production 口径。
    if raw is None:
        return PRODUCTION_ENV
    if raw not in ENVIRONMENTS:
        raise ConfigError(
            f"{ENV_ENV} 非法值 {raw!r}：只接受 {'|'.join(ENVIRONMENTS)}"
            "（大小写精确、无别名、不自动 strip）；只有未声明按 production，"
            "空串/空白串同属非法，非法值绝不归一为 dev/test"
        )
    return raw


def is_dev_or_test(env: Mapping[str, str] | None = None) -> bool:
    """仅显式声明 dev/test 才为真（重建授权的前提）。"""

    return environment(env) in ("dev", "test")


def _env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return default if value is None else value.strip()


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    try:
        return int(raw, 10)
    except ValueError:
        raise ConfigError(f"环境变量 {name} 必须是整数，当前为 {raw!r}") from None


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env(name).lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ConfigError(f"环境变量 {name} 必须是 0/1，当前为 {raw!r}")


HOST = _env("DFC_HOST", "127.0.0.1") or "127.0.0.1"
PORT = _env_int("DFC_PORT", 8899)
DEBUG = _env_bool("DFC_DEBUG", False)

#: PostgreSQL 连接串，形如 `postgresql://user:pass@host:5432/dfc`
DB_DSN = _env("DFC_DB_DSN")
#: api 进程读写池大小预算：`min(16, 2×CPU)`（部署与运维 §3.1）；显式设置时以显式值为准，
#: 缺省按本机核数推导，不再写死 8（D-194）。
DB_POOL_MIN = _env_int("DFC_DB_POOL_MIN", 1)
DB_POOL_MAX = _env_int("DFC_DB_POOL_MAX", min(16, 2 * (os.cpu_count() or 1)))
#: 取连接等待上限（秒）
DB_WAIT_TIMEOUT = float(_env("DFC_DB_WAIT_TIMEOUT", "15") or 15)
#: 单条语句上限（毫秒），防止列表查询拖垮实例
DB_STATEMENT_TIMEOUT_MS = _env_int("DFC_DB_STATEMENT_TIMEOUT_MS", 15000)

#: PG 连接是否必须 TLS + `verify-full`（差异台账 §3.6 第 28 条；设计依据
#: `docs/design/部署与运维.md:194`「跨主机 PG 使用服务端 TLS，客户端 `verify-full`
#: 及受信 CA/名称」、`:193` 远程连接须用已核服务端身份的 TLS 与 SCRAM）。
#: 缺省口径与 `DFC_ENV` 一致：未声明按 production（`:387`）即要求；只有显式
#: dev/test 才默认放行本机无 TLS 实例。显式 `DFC_PG_REQUIRE_TLS=0` 是部署豁免，
#: 只应用于本机/测试实例，不能用于跨主机生产库。
PG_REQUIRE_TLS_ENV = "DFC_PG_REQUIRE_TLS"


def pg_require_tls(env: Mapping[str, str] | None = None) -> bool:
    """按当前环境判定是否要求 PG TLS（`DFC_PG_REQUIRE_TLS` 显式值优先）。

    非法值抛 `ConfigError`（fail closed），不静默当 false——一个拼错的开关
    不能把跨主机连接降级为明文。
    """

    raw = (os.environ if env is None else env).get(PG_REQUIRE_TLS_ENV)
    if raw is None or not raw.strip():
        return environment(env) == PRODUCTION_ENV
    value = raw.strip().lower()
    if value in ("1", "true", "yes", "on"):
        return True
    if value in ("0", "false", "no", "off"):
        return False
    raise ConfigError(f"环境变量 {PG_REQUIRE_TLS_ENV} 必须是 0/1，当前为 {raw!r}")


#: 启动期快照；连接层（`dfc/store/dsn_policy.py`）按调用时环境重新求值，
#: 便于测试与配置重载。与 `pg_require_tls()` 同一口径。
PG_REQUIRE_TLS = pg_require_tls()

#: `verify-full` 使用的客户端信任根 CA（PEM 文件路径，`:194`「受信 CA/名称」）。
#: 连接串自身带 `sslrootcert` 时以连接串为准；两者都没有时拒绝升级（见 dsn_policy）。
PG_SSLROOTCERT_ENV = "DFC_PG_SSLROOTCERT"
PG_SSLROOTCERT = _env(PG_SSLROOTCERT_ENV)

#: 只有来自这些地址的请求才信任 `X-Forwarded-For`（默认空 = 不信任任何代理头）
TRUSTED_PROXIES = tuple(part for part in (p.strip() for p in _env("DFC_TRUSTED_PROXIES").split(",")) if part)

def _normalize_allowlist_host(value: str) -> str:
    """白名单主机归一化：主机名小写；IP 用标准写法（`::1` 与全零写法等价）。"""
    host = value.strip().lower()
    if not host:
        return ""
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        return host


def _loopback_allowlist() -> tuple[str, ...]:
    """部署显式批准的 loopback 目标（架构第 3 章「部署批准的目标策略」）。

    支持两种部署形态，合并去重：

    * ``DFC_ALLOW_LOOPBACK_TARGETS``：逗号分隔的主机名/IP（历史形态）；
    * ``DFC_LOOPBACK_SOURCE_ALLOWLIST``：**文件路径**，逐行一个主机名/IP，
      允许 ``#`` 注释与空行（Windows 部署当前使用的形态，内容如
      ``127.0.0.1`` / ``::1`` / ``localhost``）。

    默认空 = 一个都不批，数据源地址解析出回环地址即 400；不要写通配。
    文件读不到只告警、不拒绝启动：白名单是 allow 列表，读失败应保持「不批」，
    不能反过来放行。
    """
    approved: list[str] = []
    for part in _env("DFC_ALLOW_LOOPBACK_TARGETS").split(","):
        host = _normalize_allowlist_host(part)
        if host:
            approved.append(host)
    path = _env("DFC_LOOPBACK_SOURCE_ALLOWLIST")
    if path:
        try:
            lines = Path(path).read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            log.warning("回环白名单文件不可读（按未批准处理）：%s: %s", path, exc)
            lines = []
        for line in lines:
            host = _normalize_allowlist_host(line.split("#", 1)[0])
            if host:
                approved.append(host)
    return tuple(dict.fromkeys(approved))


#: 显式批准的 loopback 目标（host 已归一化；默认空 = 一个都不批）。
ALLOW_LOOPBACK_TARGETS = _loopback_allowlist()

#: 首次启动引导用的超级管理员账号（仅在库内没有任何用户时创建）
BOOTSTRAP_ACCOUNT = _env("DFC_BOOTSTRAP_ACCOUNT", "admin")
BOOTSTRAP_NAME = _env("DFC_BOOTSTRAP_NAME", "超级管理员")
BOOTSTRAP_PASSWORD = _env("DFC_BOOTSTRAP_PASSWORD")

#: 业务空间永久删除的独立恢复日志落盘目录（部署与运维 §6.2 / D-05）。
#: 空表示未配置：此时永久删除一律 503 `common.not_ready`，不删空间、不写审计、
#: 不 bump 权限版本（fail closed）——因为 outbox 不是独立持久证明，未确认日志
#: 就返回 202 会违反「只有独立持久 + 回读校验 + PG CAS 三者完成才可 202」。
JOURNAL_DIR = _env("DFC_JOURNAL_DIR")

#: 独立恢复日志的 Ed25519 私钥**凭据文件**：绝对路径，指向业务数据目录之外的普通文件，
#: 由 `dfc/services/security/credential_files.py` 校验（Linux 0600 / Windows 等价 ACL、
#: 非符号链接、大小上限），形状按设计 §6.2「独立凭据/信任配置」、§3.1.2「secret 由受限
#: 环境文件/凭据文件提供」、§4「配置/密钥 0600、Windows 等价 ACL」。启动期读一遍即拒错。
JOURNAL_KEY_FILE = _env("DFC_JOURNAL_KEY_FILE")

#: 独立恢复日志的 Ed25519 私钥：32 字节种子，base64 或十六进制均可。
#: 私钥只在日志写入侧使用，不随业务库备份、不回显在 API 响应里。
#: **已废弃**：环境变量会随进程环境、容器镜像与命令历史一起泄漏，且与业务库同源，
#: 不满足 §6.2「独立凭据」。保留只为旧部署能启动（会告警）；与新文件同时配置时以文件为准。
JOURNAL_KEY = _env("DFC_JOURNAL_KEY")

#: 日志记录里的密钥版本标签。轮换时换新版本号并保留旧公钥，历史记录仍可验签。
JOURNAL_KEY_VERSION = _env("DFC_JOURNAL_KEY_VERSION", "k1")

#: 独立日志的**取证副本**目录（WORM 风格：只追加、不覆盖，见
#: `dfc/services/audit_fault_domain.py`）。空表示不导出：`dfc.cli.audit export`
#: 会明确报错，而不是在临时目录里悄悄写一份假的「证据」。
#: 这不是设计 §6.2 要求的独立追加服务（同机同盘、无独立凭据），只是主库或
#: 日志目录不可用时仍能取证/自校验的最小副本。
JOURNAL_EXPORT_DIR = _env("DFC_JOURNAL_EXPORT_DIR")


def require_dsn() -> str:
    """取数据库连接串；缺失即启动失败。"""
    if not DB_DSN:
        raise ConfigError(
            "缺少环境变量 DFC_DB_DSN（形如 postgresql://dfc:***@127.0.0.1:5432/dfc）"
        )
    return DB_DSN


class SecretKeyring:
    """数据源凭据加密用的 AES-256-GCM 密钥环（契约 §9.5）。"""

    __slots__ = ("active_id", "active", "old_id", "old")

    def __init__(self, active_id: str, active: bytes, old_id: str | None = None, old: bytes | None = None) -> None:
        self.active_id = active_id
        self.active = active
        self.old_id = old_id
        self.old = old

    def fingerprint(self) -> str:
        """日志里只允许出现的密钥指纹。"""
        return hashlib.sha256(self.active).hexdigest()[:8]

    def get(self, key_id: str) -> bytes | None:
        if key_id == self.active_id:
            return self.active
        if self.old is not None and key_id == self.old_id:
            return self.old
        return None

    @property
    def all_ids(self) -> tuple[str, ...]:
        return (self.active_id,) if self.old_id is None else (self.active_id, self.old_id)


def _decode_key(raw: str, env_name: str) -> tuple[str, bytes]:
    try:
        key = base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError):
        raise ConfigError(
            f"环境变量 {env_name} 不是合法 base64；生成命令：{GENERATE_SECRET_KEY_HINT}"
        ) from None
    if len(key) != SECRET_KEY_BYTES:
        raise ConfigError(
            f"环境变量 {env_name} 解码后必须正好 {SECRET_KEY_BYTES} 字节，当前 {len(key)} 字节；"
            f"生成命令：{GENERATE_SECRET_KEY_HINT}"
        )
    return hashlib.sha256(key).hexdigest()[:8], key


def load_keyring() -> SecretKeyring | None:
    """读取密钥环；未配置返回 None（是否需要密钥由启动检查决定）。"""
    raw = _env(SECRET_KEY_ENV)
    if not raw:
        return None
    active_id, active = _decode_key(raw, SECRET_KEY_ENV)
    old_raw = _env(SECRET_KEY_OLD_ENV)
    if not old_raw:
        return SecretKeyring(active_id, active)
    old_id, old = _decode_key(old_raw, SECRET_KEY_OLD_ENV)
    if old_id == active_id:
        raise ConfigError(f"{SECRET_KEY_OLD_ENV} 不能与 {SECRET_KEY_ENV} 相同")
    return SecretKeyring(active_id, active, old_id, old)


# ---------------------------------------------------------------------------
# 启动期密钥门禁（D-183 / 架构 :2524-2528）
#
# 设计口径：**缺钥但库中存在密文时拒绝启动**，密钥长度/格式非法也拒绝启动；只有
# 「库里没有密文 + 没配密钥」才允许启动（开发态）。启动日志只记是否加载密钥与截短指纹。
# 密钥本身的解析与格式校验在 `load_keyring()`（非法 base64 / 非 32 字节 → `ConfigError`）；
# 这里只提供「哪些列存密文」的清单与拒启文案，探测动作在 `dfc/app.py`（需要连接）。
# ---------------------------------------------------------------------------

#: 存 AES-256-GCM 密文的表列（`(表名, 列名元组)`）；探测时表/列不存在按 0 处理。
KEYRING_CIPHER_COLUMNS: tuple[tuple[str, tuple[str, ...]], ...] = (
    # 节点远程维护凭据（§9.5.7 / 迁移 0056）
    ("dfc_node", ("os_username_cipher", "os_password_cipher")),
    # 数据源口令（§9.4 / 迁移 0003）
    ("dfc_datasource", ("cred_cipher",)),
)


def keyring_gate_message(cipher_rows: int) -> str:
    """缺钥但库里有密文时的拒启原因（只报行数，不含任何密文或密钥内容）。

    前缀「拒绝启动」由调用方（`dfc/app.py::main`）统一加，这里只给原因与处置办法。
    """
    return (
        f"检测到 {cipher_rows} 行已加密凭据但未配置 {SECRET_KEY_ENV}：没有密钥这些凭据"
        "无法解密，节点远程维护与数据源连接会全部失败；请先恢复密钥"
        f"（{GENERATE_SECRET_KEY_HINT}）或按运维流程清除这些凭据后重启"
    )


# ---------------------------------------------------------------------------
# 首发 FILE 输入与探测口径（契约 §9.2.1 / 架构第 3 章）
#
# 「限额未配置则入口关闭（fail closed）」：把对应 `DFC_FILE_*` 显式设为 0 即关闭该入口，
# 请求一律 413 `file_input.too_large`；不设则用下面的缺省值（可用），而不是悄悄放行。
# ---------------------------------------------------------------------------


def _env_bytes(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    try:
        value = int(raw, 10)
    except ValueError:
        raise ConfigError(f"环境变量 {name} 必须是整数字节数，当前为 {raw!r}") from None
    if value < 0:
        raise ConfigError(f"环境变量 {name} 不能为负，当前为 {value}")
    return value


#: 单次上传字节上限；0 = 关闭上传入口
FILE_UPLOAD_MAX_BYTES = _env_bytes("DFC_FILE_UPLOAD_MAX_BYTES", 200 * 1024 * 1024)
#: 同步校验字节上限（超过则只采样不整体载入）；0 = 关闭校验入口
FILE_VALIDATE_MAX_BYTES = _env_bytes("DFC_FILE_VALIDATE_MAX_BYTES", 64 * 1024 * 1024)
#: 同步校验采样行上限；0 = 不限制
FILE_VALIDATE_MAX_ROWS = _env_bytes("DFC_FILE_VALIDATE_MAX_ROWS", 20_000)
#: 探测/预览连接超时（秒）
PROBE_CONNECT_TIMEOUT = _env_int("DFC_PROBE_CONNECT_TIMEOUT", 5)
#: 探测/预览查询超时（毫秒）
PROBE_QUERY_TIMEOUT_MS = _env_int("DFC_PROBE_QUERY_TIMEOUT_MS", 10_000)


# ---------------------------------------------------------------------------
# 部署期配置键（部署与运维 §3.1，D-194）
#
# 与上面的模块常量不同，这一段**每次调用时实时读环境**：这些键由运维在部署时给出，
# 改完重启对应角色即生效，测试也要能用 `monkeypatch.setenv` 注入（模块级常量在 import
# 时冻结，注入就不生效了）。键名只在下面定义一处，服务模块通过 getter 读，不再各自
# 直接摸 `os.environ`。
#
# 值的**解析与校验仍留在各自领域模块**：安装目录策略抛 `InstallPolicyError`，导入预算
# 走 `tabular.TabularError`。理由是失败文案面向客户（告诉管理员去改哪份部署配置），
# 而且必须在受理期生效，不能因为一条 JSON 写错就让整个 api 起不来。
# 未设置一律返回 `None`（与「设成空串」区分），由调用方决定是否 fail closed。
# ---------------------------------------------------------------------------

#: NATS JetStream 种子地址（架构 §9.1：逗号分隔，单机配一个元素；文档未规定默认值）
NATS_URL_ENV = "DFC_NATS_URL"
#: NATS 客户端的 TLS 与凭据（部署与运维 §3.1、D-232）。secure 模板要求 TLS + 三账号，
#: 客户端此前只传地址，故这份模板长期停在「待启用」。组合校验与 fail-closed 在传输层
#: （`dfc/runtime/transport/nats_backend.py` 的 `_connect_options`）做，这里只给键名与取值。
NATS_TLS_CA_ENV = "DFC_NATS_TLS_CA"
NATS_TLS_VERIFY_ENV = "DFC_NATS_TLS_VERIFY"
NATS_USER_ENV = "DFC_NATS_USER"
NATS_PASSWORD_ENV = "DFC_NATS_PASSWORD"
NATS_TOKEN_ENV = "DFC_NATS_TOKEN"
#: 目标机 SSH host key 校验文件（known_hosts）。节点运维的远程通道共用这一份：交互终端
#: （`dfc/services/node/terminal.py`、`dfc/web/handlers/ext/node_terminal.py`）与节点文件
#: 上传（`dfc/services/node/upload.py`，D-234）。键名原先只在 `dfc/cli/node_agent.py` 里
#: 拼过一遍，现收敛到此处。
KNOWN_HOSTS_ENV = "DFC_KNOWN_HOSTS"
#: 安装允许根：JSON 绝对路径数组，默认均 `[]` = 不允许 install（部署与运维 §3.1）
NODE_INSTALL_ROOTS_LINUX_ENV = "DFC_NODE_INSTALL_ROOTS_LINUX"
NODE_INSTALL_ROOTS_WINDOWS_ENV = "DFC_NODE_INSTALL_ROOTS_WINDOWS"
#: 受保护目录清单：JSON 对象，键为已登记的 node_id（部署与运维 §3.1）
NODE_PROTECTED_PATHS_ENV = "DFC_NODE_PROTECTED_PATHS"
#: 资源文件导入预算的键前缀（7 个数值键 + `SCRATCH_DIR`，部署与运维 §3.1）
RESOURCE_IMPORT_ENV_PREFIX = "DFC_RESOURCE_IMPORT_"


def deploy_env(name: str) -> str | None:
    """读一个部署期键的原始文本；未设置返回 `None`，空串原样返回。"""
    return os.environ.get(name)


def nats_seeds() -> tuple[str, ...]:
    """NATS 种子地址元组（逗号分隔，去空白与空项）；未配置返回空元组。

    文档只规定「逗号分隔的种子地址」，**没有给默认值**，所以这里不自造 `localhost`：
    未配置就是没有种子（D-194 的「配置就位、消费方待接」）。
    """
    raw = deploy_env(NATS_URL_ENV) or ""
    return tuple(part for part in (p.strip() for p in raw.split(",")) if part)


def nats_tls_ca() -> str | None:
    """服务端 CA 证书文件路径；未配置返回 `None`（= 用系统信任库）。"""
    return deploy_env(NATS_TLS_CA_ENV) or None


def nats_tls_verify() -> bool:
    """是否校验服务端证书；**默认 True**（不给开关就等于开着，fail closed）。

    只放宽校验（自签/实验环境）时仍走 TLS 握手，不降级成明文——明文的失败方式见
    上一条 `nats_seeds` 的说明与《部署与运维》§4。
    """
    return _env_bool(NATS_TLS_VERIFY_ENV, True)


def nats_user() -> str | None:
    """NATS 账号名；未配置返回 `None`（匿名连接，仅在没有开启 authorization 时可用）。"""
    return deploy_env(NATS_USER_ENV) or None


def nats_password() -> str | None:
    """NATS 账号口令；未配置返回 `None`（与账号名成对由传输层校验）。"""
    return deploy_env(NATS_PASSWORD_ENV) or None


def nats_token() -> str | None:
    """NATS token 鉴权；与账号/口令**二选一**（同时给由传输层判为配置错误）。"""
    return deploy_env(NATS_TOKEN_ENV) or None


def known_hosts_path() -> str | None:
    """目标机 SSH host key 校验文件路径；未配置返回 `None`。

    未配置时**不回落**「首次连接自动信任」：调用方必须 fail closed（节点文件上传与交互
    终端都按 `common.not_ready` 拒绝，并点名本键）。空串等同于未配置。
    """
    return deploy_env(KNOWN_HOSTS_ENV) or None


def node_install_roots(windows: bool) -> str | None:
    """该目标 OS 的安装允许根原始 JSON 文本（解析与校验在安装目录策略里做）。"""
    return deploy_env(NODE_INSTALL_ROOTS_WINDOWS_ENV if windows else NODE_INSTALL_ROOTS_LINUX_ENV)


def node_protected_paths() -> str | None:
    """受保护目录清单原始 JSON 文本（按 node_id 分组，解析在安装目录策略里做）。"""
    return deploy_env(NODE_PROTECTED_PATHS_ENV)


def resource_import_key(suffix: str) -> str:
    """导入预算键的完整名字（`MAX_CELLS` → `DFC_RESOURCE_IMPORT_MAX_CELLS`）。"""
    return RESOURCE_IMPORT_ENV_PREFIX + suffix


def resource_import_env(suffix: str) -> str | None:
    """读一个导入预算键的原始文本；未设置返回 `None`。"""
    return deploy_env(resource_import_key(suffix))


# ---------------------------------------------------------------------------
# TLS 监听（部署与运维 §1.1：普通 HTTPS 服务端 TLS + 每节点独立 Bearer token）
#
# 设计口径：**不要求客户端证书、CSR、证链管理或双向 mTLS**；服务端证书/私钥由
# 管理员提供并置于受控权限存储。缺省**关闭**：开发/测试路径仍是明文 HTTP，
# `dfc.common.tls.status()` 如实返回 `not_configured`。
#
# 开启后监听改为 HTTPS，`cert_reqs=CERT_NONE`（不索要客户端证书）；只有遗留项
# `DFC_TLS_CLIENT_CA` 被显式配置时才升为 `CERT_REQUIRED` —— 它是旧实现配置事实，
# 不是目标方案或必配项。平台不自签、不代生成材料。
# ---------------------------------------------------------------------------

#: 是否启用 TLS 监听。关闭时保持既有明文 HTTP 行为。
TLS_ENABLED = _env_bool("DFC_TLS_ENABLED", False)
#: TLS 材料目录（遗留自签辅助函数的落盘位置）；空 = `DATA_DIR/tls`。
TLS_DIR = _env("DFC_TLS_DIR") or str(DATA_DIR / "tls")
#: 服务端证书 PEM；启用 TLS 时必填（管理员提供，平台不自签）。
TLS_CERTFILE = _env("DFC_TLS_CERTFILE")
#: 服务端私钥 PEM；与 `TLS_CERTFILE` 成对出现。
TLS_KEYFILE = _env("DFC_TLS_KEYFILE")
#: 遗留：客户端证书校验 CA；非空即升级为 `CERT_REQUIRED`（非目标方案、不必配）。
TLS_CLIENT_CA = _env("DFC_TLS_CLIENT_CA")

if TLS_CERTFILE and not TLS_KEYFILE:
    raise ConfigError("DFC_TLS_CERTFILE 与 DFC_TLS_KEYFILE 必须同时提供")
if TLS_KEYFILE and not TLS_CERTFILE:
    raise ConfigError("DFC_TLS_KEYFILE 与 DFC_TLS_CERTFILE 必须同时提供")
if TLS_ENABLED and not (TLS_CERTFILE and TLS_KEYFILE):
    raise ConfigError(
        "启用 TLS（DFC_TLS_ENABLED）必须提供 DFC_TLS_CERTFILE 与 DFC_TLS_KEYFILE；"
        "设计不要求客户端证书，也不由平台自签服务端证书"
    )
if TLS_ENABLED and TLS_CLIENT_CA and not Path(TLS_CLIENT_CA).is_file():
    raise ConfigError(f"DFC_TLS_CLIENT_CA 指向的文件不存在：{TLS_CLIENT_CA}")

for _name in ("PROBE_CONNECT_TIMEOUT", "PROBE_QUERY_TIMEOUT_MS"):
    if globals()[_name] <= 0:
        raise ConfigError(f"{_name} 必须为正数，当前为 {globals()[_name]}")
del _name


def validate_journal_key_file(path: str | None = None) -> None:
    """启动期校验 journal 私钥的凭据文件载体；未配置即返回。

    独立成函数（而不是把逻辑只写在模块级 `if` 里）是为了让测试能直接覆盖「宽权限 / 缺失 /
    符号链接 / 指错文件」几种拒收，不必 `importlib.reload` 整个配置模块——reload 会把其他
    模块手里的常量引用留在旧对象上。拒收消息只带路径与原因，密钥内容不进异常文本。
    """
    target = (JOURNAL_KEY_FILE if path is None else path or "").strip()
    if not target:
        return
    from dfc.services.security import credential_files

    try:
        credential_files.read_credential_file(target)
    except credential_files.CredentialFileError as exc:
        raise ConfigError(f"DFC_JOURNAL_KEY_FILE 不被接受：{exc}") from exc


# 独立恢复日志：配了目录就必须配私钥，否则启动期就停住——比运行到第一次
# 永久删除时才 503 更容易发现配置遗漏（部署与运维 §6.2）。
# 私钥优先走**独立凭据文件**：§6.2 要求签名在「独立凭据/信任配置」下，内联环境变量与
# 业务库同源，只是兼容旧部署的降级路径。
if JOURNAL_DIR and not (JOURNAL_KEY or JOURNAL_KEY_FILE):
    raise ConfigError(
        "配置了 DFC_JOURNAL_DIR 就必须提供 DFC_JOURNAL_KEY_FILE（推荐：独立凭据文件，"
        "Linux 0600 / Windows 等价 ACL 的绝对路径）或 DFC_JOURNAL_KEY（Ed25519 私钥，"
        "32 字节 base64 或十六进制，已废弃），否则无法为删除记录签名"
    )
if JOURNAL_KEY_FILE:
    if JOURNAL_KEY:
        log.warning(
            "同时配置了 DFC_JOURNAL_KEY_FILE 与 DFC_JOURNAL_KEY：以凭据文件为准，"
            "请移除内联私钥（设计 §3.1.2 要求 secret 走凭据文件/受控注入）"
        )
    validate_journal_key_file()
