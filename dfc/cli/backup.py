"""`dfc-backup` 进程入口：PG 逻辑备份单主 + 隔离库恢复演练（设计 §10.7、部署与运维 §6）。

**先读这里再读代码 —— 默认只保护 PostgreSQL，这一点不许含糊。**

设计 §10.7 与部署与运维 §6 的备份范围是「全部保护对象」：PG 基础备份与连续 WAL 链、
源 plan/partition/chunk/payload、状态/草稿/版本/指针/pins、包/算子/FILE/table、配置，
以及**独立的全部所需密钥版本**。本进程只做其中一小块：

* `pg_dump -Fc` 一份**周期性逻辑备份**，落在 `--staging-dir`（默认
  `<BASE_DIR>/data/backup`）；
* 备份台账（`dfc_backup_run`）与隔离恢复演练台账（`dfc_backup_drill`）；
* `--drill` 时**真的**建一个 `<db>_drill_<ts>` 隔离库、`pg_restore -d` 灌进去、
  比对 `dfc_schema_version` 与核心表行数、写台账、再 `DROP DATABASE`。
* `--protection` 时，除 `pg_dump` 外**按设计 §6.1 的六类对象**各登记一份可回读
  校验的条目（payload / 包 / FILE / 配置四类根目录逐文件复制 + sha256 摘要；
  数据源凭据密文按 datasource 复制成 `secret/<id>.enc`），六类任一有缺口则该代
  记为 `failed`、HEAD 不推进（错误码 `protection_incomplete`）。`dfc-backup
  protection` 是它的只读检查入口，不会自己造一代缺类的 catalog。
  默认仍只登记 `pg_dump`：老部署没有这些根目录，硬性要求会让每次备份都失败，
  所以它是显式开关（或 `DFC_BACKUP_PROTECTION=1`）。密钥材料只登记密文副本，
  **密钥本体不在备份里**——见下面未做到项 1。

**未做到的事（写在这里，也写进 `deploy/README.md`）：**

1. 不备份密钥环（`DFC_SECRET_KEY` / `DFC_SECRET_KEY_OLD`），恢复时须由 operator
   另行提供；缺密钥则 `dfc_datasource` 的密文不可解。
2. 不备份对象存储 / 不做异地副本。`--staging-dir` 与数据库同机同盘，**不是独立故障
   域**：宿主机整体丢失时备份一起丢。异地副本必须由 operator 另做（rsync / 对象存储
   / 磁带），本进程不假装做到了。
3. 不做连续 WAL 归档：两次 dump 之间的提交没有连续恢复点，只能重做业务输入。
   因此 **RPO 目标（≤15 分钟）对全部保护对象而言当前未达成**；台账里的
   `rpo_seconds` 只表示「本次备份距上一个成功恢复点多久」，是 PG 备份的新鲜度，
   不是可容忍的数据丢失上限。
4. `rto_seconds` 只覆盖「建隔离库 → pg_restore → 校验」的实测耗时，不含发现、决策、
   取回、在途对账、旧 writer 隔离与切流量（部署与运维 §6 的 RTO 定义含这些），
   所以它是 RTO 的一个**下界片段**，不能当作「RTO ≤1 小时已达成」。
5. `pg_restore --list` 的条目数（`completed_tables`）**不是**还原验证，只证明归档的
   文件头与目录（TOC）可解析。部署与运维 §6 原文：「pg_restore 列表/表数不等于还原
   验证，默认不 dropdb」。真正的验证只有 `--drill`。

**单主与口令纪律。** 抢 `dfc_role_lease(role='backup')`，抢不到就 `EXIT_LEASE`（另
一份进程正在备份，两份同时 `pg_dump` 只会互相拖慢并写出重复产物）。`pg_dump` /
`pg_restore` 的口令**只经 `PGPASSWORD` 环境变量**传递，绝不进命令行参数（会出现在
进程列表里）、也绝不写进台账或日志；`artifact_ref` 只存相对 staging 的文件名。

**为什么 subprocess 走 `asyncio.to_thread`。** Windows 上的 `SelectorEventLoop`
（psycopg 3 异步必需，见 `dfc/cli/common.py::configure_event_loop`）**不支持**
`asyncio.create_subprocess_exec`；直接用线程跑同步 `subprocess.run` 是跨平台可行的
唯一做法，代价是备份期间有一个工作线程在等外部进程。
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import psycopg
from psycopg import conninfo as pg_conninfo

from dfc import config
from dfc.cli import common
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services import crypto
from dfc.store import schema as db_schema
from dfc.services.auth import perm
from dfc.services.node import credentials as node_credentials
from dfc.services.system import backup as ledger
from dfc.services.system import backup_catalog
from dfc.services.system import backup_paths
from dfc.services.system import backup_schedule
from dfc.services.system import drill as drill_service
from dfc.services.system import wal_continuity

SERVICE = "dfc-backup"
LEASE_ROLE = "backup"
#: 真正实现的备份类型。`ledger.KINDS` 里还有 `incremental`（需连续 WAL/增量归档）和
#: `drill`（演练账，不是独立备份执行），本进程都不产出，所以不在可选项里。
SUPPORTED_KINDS = ("full",)
SUPPORTED_KIND = SUPPORTED_KINDS[0]
#: 契约 §9.13 / 部署与运维 §6：RPO 目标 15 分钟 —— 备份周期与它对齐
DEFAULT_INTERVAL = 900.0
DEFAULT_RETENTION_DAYS = ledger.RETENTION_DAYS
#: `pg_dump` / `pg_restore` 单次超时（秒）：大库能跑很久，但不允许永远挂着
TOOL_TIMEOUT_SECONDS = 1800.0
#: 探测 pg 工具目录的顺序：显式参数 → 环境变量 → PATH → 本机已知安装位置
PQ_BIN_ENV = "DFC_PG_BIN"
PQ_BIN_FALLBACKS = ("D:/LenovoSoftstore/pgsql/bin",)
#: 演练要核对行数的核心表（覆盖身份、权限、空间、流程、模型、配置与台账本身）
CORE_TABLES = (
    "dfc_schema_version",
    "dfc_user",
    "dfc_role",
    "dfc_role_module",
    "dfc_setting",
    "dfc_workspace",
    "dfc_flow",
    "dfc_model",
    "dfc_backup_run",
)
SHA256_CHUNK = 1024 * 1024
#: 契约 §9.6：16 个模块是唯一权威目录，每个角色在 `dfc_role_module` 里应有 16 条布尔行。
#: 数量从目录派生而不是写死常量 —— 模块增删时这里自动跟进，备份校验不会与实现漂移。
MODULES_PER_ROLE = len(perm.MODULE_IDS)


# --------------------------------------------------------------------------- #
# K3：完整保护对象集的类别目录（设计「部署与运维 §6.1」，docs/design/部署与运维.md:465）
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class ProtectionCategory:
    """设计列出的一个保护对象类别，以及它落到 catalog 里的方式。

    catalog 的 manifest 条目只认 `backup_catalog.ENTRY_KINDS` 七种类型，且
    `_normalize_entry` **拒绝额外字段**（dfc/services/system/backup_catalog.py:210），
    所以「设计类别」只能通过 ref 前缀与代级 `extra` 承载，不另造条目类型：

    * `pg_database` → `pg_dump` 产物文件（文件名即 ref）；
    * `payload` → `object` 类型，ref 前缀 `payload/`；
    * `package` → `package` 类型，ref 前缀 `packages/`；
    * `file` → `object` 类型，ref 前缀 `files/`；
    * `config` → `config` 类型，ref 前缀 `config/`；
    * `secret` → `secret` 类型，ref `secret/<datasource_id>.enc`（回读时按 key_id 解密）。
    """

    key: str
    kind: str
    label: str
    #: 内容根目录的环境变量名；空表示该类不由目录驱动（见类注释）
    root_env: str
    #: 落进 staging 的相对前缀，也是 manifest 里 ref 的前缀（用来还原设计类别）
    ref_prefix: str


PROTECTION_CATEGORIES: tuple[ProtectionCategory, ...] = (
    ProtectionCategory(
        "pg_database",
        "pg_dump",
        "PG 库（状态/草稿/版本/指针/pins/execution 账与 resource scope 等都在库内）",
        "",
        "",
    ),
    ProtectionCategory(
        "payload",
        "object",
        "源 plan/partition/chunk 与恢复所需 payload",
        "DFC_BACKUP_PAYLOAD_DIR",
        "payload",
    ),
    ProtectionCategory(
        "package",
        "package",
        "算子包",
        "DFC_BACKUP_PACKAGE_DIR",
        "packages",
    ),
    ProtectionCategory(
        "file",
        "object",
        "FILE 对象与 table 输入文件",
        "DFC_BACKUP_FILE_DIR",
        "files",
    ),
    ProtectionCategory(
        "config",
        "config",
        "配置（部署配置文件；库内配置由 pg_database 覆盖）",
        "DFC_BACKUP_CONFIG_DIR",
        "config",
    ),
    ProtectionCategory(
        "secret",
        "secret",
        "独立密钥材料：数据源凭据密文副本（密钥本体仍需 operator 另行保管）",
        "",
        "secret",
    ),
)
#: 开启「完整保护对象集」的环境变量；CLI 上对应的开关是 `--protection`
PROTECTION_ENV = "DFC_BACKUP_PROTECTION"
#: 已覆盖的状态：`collected`/`empty`/`partial` 不算缺口（`partial` 是 secret 类的诚实标注）
PROTECTION_COVERED = ("collected", "empty", "partial")
#: 退出码：把「备份没成」与「备份成了但恢复校验没过」分开，便于调用方决定重试还是查人
#: （`common` 已占用 0 成功 / 1 一般失败 / 2 配置 / 3 数据库 / 4 租约）
EXIT_BACKUP_FAILED = 5
EXIT_VERIFY_FAILED = 6

log = logging.getLogger("dfc.cli.backup")


# --------------------------------------------------------------------------- #
# 错误类型与退出码语义
# --------------------------------------------------------------------------- #
class BackupToolMissing(RuntimeError):
    """找不到 pg_dump / pg_restore：明确报错，不静默跳过备份。"""


class BackupFailure(RuntimeError):
    """一次备份执行失败，带稳定的 error_code 供台账使用。"""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


class BackupRunFailed(RuntimeError):
    """`--once` 下这一轮备份没有成功（退出码 5）。

    进程本身没崩、台账也写了，但产物不可用；调用方（systemd timer / 运维脚本）要能
    把它和「备份成了但校验没过」（6）以及普通异常（1）区分开，所以用独立异常+退出码。
    """


class BackupVerifyFailed(RuntimeError):
    """备份成功但恢复演练没通过（退出码 6）：产物在，但没证明可用。"""


#: `--json` 模式下逐条事件静音：stdout 只留最后那一份报告，方便调用方直接解析
_JSON_MODE = False
#: `common.emit` 的原始引用（下面 `_emit` 用它，避免自引用）
_raw_emit = common.emit


def _emit(event: str, **fields: Any) -> None:
    """事件出口：一般情况下等于 `common.emit`；`--json` 时整条静音。"""
    if _JSON_MODE:
        return
    _raw_emit(event, **fields)


# --------------------------------------------------------------------------- #
# 纯函数（单元测试直接打这些，不需要数据库）
# --------------------------------------------------------------------------- #
def sha256_file(path: Path, *, chunk: int = SHA256_CHUNK) -> str:
    """分块算文件 sha256（十六进制小写）。大文件不进内存。"""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while True:
            block = handle.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


#: `pg_restore --list` 的条目行：`dumpId; catalogId oid payload`
ARCHIVE_ENTRY_RE = re.compile(r"^(\d+);\s+(\d+)\s+(\d+)\s+(.*)$")
#: 多词 TOC 标签（先匹配长的，否则 "TABLE DATA" 会被当成 "TABLE" + 名字 "DATA"）
MULTIWORD_TAGS = (
    "MATERIALIZED VIEW DATA",
    "MATERIALIZED VIEW",
    "FOREIGN TABLE",
    "TABLE ATTACH",
    "TABLE DATA",
    "TABLE BLOB METADATA",
    "DEFAULT ACL",
    "FK CONSTRAINT",
    "ACCESS METHOD",
)
#: 单行其余的字段数（schema / name / owner）
TRAILER_FIELDS = 3


def _tokenize(text: str) -> list[str]:
    """按空白切分 `pg_restore --list` 的字段，双引号内的空白不切（名字可带空格）。"""
    tokens: list[str] = []
    buffer: list[str] = []
    quoted = False
    index = 0
    while index < len(text):
        char = text[index]
        if char == '"':
            if quoted and index + 1 < len(text) and text[index + 1] == '"':
                buffer.append('"')
                index += 2
                continue
            quoted = not quoted
            index += 1
            continue
        if char.isspace() and not quoted:
            if buffer:
                tokens.append("".join(buffer))
                buffer = []
            index += 1
            continue
        buffer.append(char)
        index += 1
    if buffer:
        tokens.append("".join(buffer))
    return tokens


def parse_archive_list(text: str) -> list[dict[str, Any]]:
    """把 `pg_restore --list` 输出解析成条目列表。

    每条形如 ``;`` 的注释行与非条目行都被跳过。条目字段：`dump_id` / `catalog_id` /
    `oid` / `tag` / `schema` / `name` / `owner`。名字带空格或大小写时 pg_restore 会
    加双引号，`_tokenize` 会去掉引号并还原 `""` 转义。
    """
    entries: list[dict[str, Any]] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(";"):
            continue
        matched = ARCHIVE_ENTRY_RE.match(line)
        if matched is None:
            continue
        dump_id, catalog_id, oid, payload = matched.groups()
        tokens = _tokenize(payload)
        if len(tokens) < TRAILER_FIELDS + 1:
            continue
        tag = tokens[0]
        consumed = 1
        for candidate in MULTIWORD_TAGS:
            words = candidate.split()
            if tokens[: len(words)] == words:
                tag = candidate
                consumed = len(words)
                break
        rest = tokens[consumed:]
        if len(rest) < TRAILER_FIELDS:
            continue
        schema, name, owner = rest[-TRAILER_FIELDS:]
        entries.append(
            {
                "dump_id": int(dump_id),
                "catalog_id": int(catalog_id),
                "oid": int(oid),
                "tag": tag,
                "schema": schema,
                "name": name,
                "owner": owner,
            }
        )
    return entries


def count_table_entries(entries: Sequence[dict[str, Any]]) -> int:
    """归档里的**表**条目数（`TABLE`，不含 `TABLE DATA` / 分区挂载）。

    这个数字证明归档目录可解析，**不证明**能恢复（见模块 docstring 第 5 条）。
    """
    seen: set[tuple[str, str]] = set()
    for entry in entries:
        if entry.get("tag") != "TABLE":
            continue
        seen.add((str(entry.get("schema")), str(entry.get("name"))))
    return len(seen)


# --------------------------------------------------------------------------- #
# pg 工具发现与 DSN 拆分
# --------------------------------------------------------------------------- #
def _tool(directory: Path, name: str) -> Path | None:
    for suffix in (".exe", ""):
        candidate = directory / f"{name}{suffix}"
        if candidate.is_file():
            return candidate
    return None


def resolve_pq_bin(explicit: str | None) -> Path:
    """定位含 `pg_dump` 与 `pg_restore` 的目录。

    顺序：`--pq-bin` → `DFC_PG_BIN` → PATH 上的 `pg_dump` → 本机已知安装目录。
    找不到时抛 `BackupToolMissing`（带候选清单），**不静默跳过**：没有 pg_dump 的
    「备份进程」比没有备份进程更危险——它会让人以为有备份。
    """
    tried: list[str] = []
    candidates: list[Path] = []
    if explicit:
        candidates.append(Path(explicit))
    from_env = os.environ.get(PQ_BIN_ENV, "").strip()
    if from_env:
        candidates.append(Path(from_env))
    on_path = shutil.which("pg_dump")
    if on_path:
        candidates.append(Path(on_path).parent)
    for fallback in PQ_BIN_FALLBACKS:
        candidates.append(Path(fallback))
    for candidate in candidates:
        tried.append(str(candidate))
        if _tool(candidate, "pg_dump") and _tool(candidate, "pg_restore"):
            return candidate
    raise BackupToolMissing(
        "找不到 pg_dump/pg_restore（两者都必须存在）。已尝试：" + ", ".join(tried or ["<无候选>"])
        + "；用 --pq-bin 或 DFC_PG_BIN 指定 bin 目录"
    )


#: DSN 里影响 TLS 的参数。`pg_dump` / `pg_restore` 没有 `--sslmode` 这类开关，只认
#: 连接串或 libpq 环境变量，所以这些键要原样搬到 `PGSSL*` 环境变量上（见 `_tool_env`）。
TLS_DSN_FIELDS: tuple[str, ...] = (
    "sslmode",
    "sslrootcert",
    "sslcert",
    "sslkey",
    "sslcrl",
    "sslcrldir",
    "sslsni",
)


def dsn_fields(dsn: str) -> dict[str, str]:
    """拆出 `pg_dump` 需要的连接字段（**不取口令**：口令只走 PGPASSWORD 环境变量）。

    TLS 参数（`sslmode` 与各类证书路径）一并带出：只留 host/port/user/dbname 时，
    `pg_dump`/`pg_restore` 会丢掉 DSN 声明的 `sslmode=verify-full` 与证书，退回 libpq
    默认 `prefer`（先明文再尝试 TLS）——线上「必须 TLS」的约定会被静默降级，而且台账
    上看不出来（审计 N01）。
    """
    data = pg_conninfo.conninfo_to_dict(dsn)
    fields = {
        "host": str(data.get("host") or os.environ.get("PGHOST") or "127.0.0.1"),
        "port": str(data.get("port") or os.environ.get("PGPORT") or "5432"),
        "user": str(data.get("user") or os.environ.get("PGUSER") or ""),
        "dbname": str(data.get("dbname") or ""),
    }
    if not fields["dbname"]:
        raise config.ConfigError("DSN 缺少 dbname，无法定位要备份的库")
    for key in TLS_DSN_FIELDS:
        value = data.get(key)
        if value:
            fields[key] = str(value)
    return fields


def dsn_password(dsn: str) -> str:
    """口令只从 DSN / 环境变量取出后立刻塞进 `PGPASSWORD`，不落盘、不进参数。"""
    data = pg_conninfo.conninfo_to_dict(dsn)
    password = data.get("password")
    if password:
        return str(password)
    return os.environ.get("PGPASSWORD", "")


def swap_database(dsn: str, database: str) -> str:
    """换掉 DSN 里的库名（建隔离库/连维护库用），保留其余参数。"""
    fields = {key: value for key, value in pg_conninfo.conninfo_to_dict(dsn).items() if value}
    fields["dbname"] = database
    parts = []
    for key, value in fields.items():
        text = str(value).replace("\\", "\\\\").replace("'", "\\'")
        parts.append(f"{key}='{text}'")
    return " ".join(parts)


def _plain_conninfo(fields: dict[str, str], database: str) -> str:
    """给 `pg_restore -d` 用：无口令的 URI（口令走 PGPASSWORD）。"""
    user = fields["user"]
    prefix = f"postgresql://{user}@" if user else "postgresql://"
    return f"{prefix}{fields['host']}:{fields['port']}/{database}"


def _tool_env(password: str, fields: dict[str, str] | None = None) -> dict[str, str]:
    """外部工具的进程环境：口令只走 `PGPASSWORD`，TLS 参数走 `PGSSL*`。

    `fields` 来自 `dsn_fields`；把 DSN 里的 TLS 参数写成 `PGSSLMODE`/`PGSSLROOTCERT` 等
    环境变量，并且**在复制 os.environ 之后**写入——DSN 是这次连接的显式约定，不能被
    环境里更弱的默认（例如 `PGSSLMODE=prefer`）悄悄改回去（审计 N01）。
    """
    env = dict(os.environ)
    if password:
        env["PGPASSWORD"] = password
    for key in TLS_DSN_FIELDS:
        value = (fields or {}).get(key)
        if value:
            env[f"PG{key.upper()}"] = str(value)
    env.setdefault("PGCONNECT_TIMEOUT", "10")
    return env


def _run_tool(argv: Sequence[str], *, env: dict[str, str], timeout: float) -> subprocess.CompletedProcess[str]:
    """同步跑外部工具（由 `asyncio.to_thread` 调用）。不设 `shell=True`。"""
    log.info("执行 %s", " ".join(argv))
    return subprocess.run(  # noqa: S603 - 参数列表固定，不含用户输入拼串
        list(argv),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        env=env,
        check=False,
    )


def _tail(text: str | None, limit: int = 400) -> str:
    if not text:
        return ""
    collapsed = " ".join(text.split())
    return collapsed[-limit:]


# --------------------------------------------------------------------------- #
# 单次备份
# --------------------------------------------------------------------------- #
async def _schema_version(handle: Any) -> int | None:
    row = await handle.fetch_one("SELECT max(version) AS v FROM dfc_schema_version")
    if row is None:
        return None
    value = row.get("v")
    return None if value is None else int(value)


def _catalog_checked_at(value: Any) -> datetime | None:
    """catalog 证据里的 `checked_at` 是控制面时间串（契约 §7.3），镜像进
    TIMESTAMPTZ 列前必须转回带时区的 datetime，否则 PG 会按会话时区解释。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return timeutil.parse(str(value))
    except ValueError:  # noqa: BLE001 - 解析不了就宁可留空，不写错时间
        log.warning("catalog 证据里的 checked_at 无法解析，镜像时为 NULL：%r", value)
        return None


# --------------------------------------------------------------------------- #
# WAL / LSN 证据：采集（只读）、随 manifest 落盘、恢复前连续性校验
# --------------------------------------------------------------------------- #
#
# 只采「备份时刻的 WAL 位置证据」，不做真 WAL 归档（archive_mode/archive_command）
# 与按 LSN 的时间点恢复 —— 见 dfc/services/system/wal_continuity.py 的模块说明。

WAL_POSITION_SQL = (
    "SELECT pg_current_wal_lsn()::text AS lsn, pg_is_in_recovery() AS in_recovery"
)
WAL_CHECKPOINT_SQL = (
    "SELECT checkpoint_lsn::text AS checkpoint_lsn, timeline_id::int AS timeline "
    "FROM pg_control_checkpoint()"
)


def _canonical_lsn(value: Any) -> str | None:
    """把 PG 的 `pg_lsn` 文本归一成 `wal_continuity.int_to_lsn` 的规范形式。

    PG 的 `pg_lsn` 输出会把低 32 位补足 8 位（`15/01B10580`），而校验结论里的
    `start_lsn`/`checkpoint_lsn` 与区间描述用无补零形式（`15/1B10580`）。两者数值
    相同但字符串不等，会让「证据里的 LSN 是否出现在恢复校验详情里」这类断言假失败，
    所以采集时就归一，存储只有一种写法。
    """
    if value is None:
        return None
    return wal_continuity.int_to_lsn(wal_continuity.lsn_to_int(str(value)))


async def collect_wal_evidence(handle: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """采集备份时刻的 WAL 证据；**任何失败都只记进 `error`，绝不抛出**。

    两条只读查询（`pg_current_wal_lsn()` 与 `pg_control_checkpoint()`），由备份自己的
    连接池串行执行、不等待复制、不触碰 `pg_wal` 目录，因此不会拖住 pg_dump 流程。
    `pg_control_checkpoint()` 在受限账号上可能无权限，这属于「没采到证据」而非备份
    失败：证据缺失时恢复闸门按旧记录跳过校验（见 `wal_continuity.verify_interval`）。
    """
    evidence: dict[str, Any] = {
        "start_lsn": None,
        "checkpoint_lsn": None,
        "timeline": None,
        "in_recovery": None,
        "collected_at": timeutil.fmt(now),
        "error": None,
    }
    errors: list[str] = []

    try:
        row = await handle.fetch_one(WAL_POSITION_SQL)
    except Exception as exc:  # noqa: BLE001 —— 采集失败不得影响备份
        row = None
        errors.append(f"pg_current_wal_lsn 查询失败：{type(exc).__name__}: {exc}")
    if row is not None:
        lsn = row.get("lsn") if hasattr(row, "get") else None
        try:
            evidence["start_lsn"] = _canonical_lsn(lsn)
        except ValueError as exc:
            evidence["start_lsn"] = None
            errors.append(f"pg_current_wal_lsn 返回值不可解析：{exc}")
        in_recovery = row.get("in_recovery") if hasattr(row, "get") else None
        evidence["in_recovery"] = None if in_recovery is None else bool(in_recovery)
        if evidence["start_lsn"] is None:
            errors.append("pg_current_wal_lsn 返回空值")

    try:
        control = await handle.fetch_one(WAL_CHECKPOINT_SQL)
    except Exception as exc:  # noqa: BLE001 —— 同上
        control = None
        errors.append(f"pg_control_checkpoint 查询失败：{type(exc).__name__}: {exc}")
    if control is not None:
        checkpoint = control.get("checkpoint_lsn") if hasattr(control, "get") else None
        timeline = control.get("timeline") if hasattr(control, "get") else None
        try:
            evidence["checkpoint_lsn"] = _canonical_lsn(checkpoint)
        except ValueError as exc:
            evidence["checkpoint_lsn"] = None
            errors.append(f"checkpoint_lsn 返回值不可解析：{exc}")
        evidence["timeline"] = None if timeline is None else int(timeline)

    if errors:
        evidence["error"] = "；".join(errors)
    return evidence


def verify_restore_wal(record: Any, *, expected_timeline: Any = None) -> dict[str, Any]:
    """恢复前的 WAL 连续性闸门：不连续一律 `BackupFailure("wal_discontinuous")`。

    返回 `wal_continuity.verify_interval` 的结论字典；`skipped=True` 表示**无法校验**
    （旧记录 / 采集失败 / 字段不全），调用方必须原样记进演练 detail，不得写成已验证。
    """
    try:
        return wal_continuity.verify_interval(record, expected_timeline=expected_timeline)
    except wal_continuity.WalDiscontinuity as exc:
        raise BackupFailure(
            "wal_discontinuous", f"WAL 证据不连续（{exc.reason}）：{exc.detail}"
        ) from exc


# --------------------------------------------------------------------------- #
# K3：六类对象的收集、登记与回读校验
# --------------------------------------------------------------------------- #
def protection_enabled(explicit: bool | None = None) -> bool:
    """完整保护对象集是否开启：显式参数优先，其次 `DFC_BACKUP_PROTECTION`。

    默认关闭，是因为设计 §6.1 的完整集要求 operator 先配好 payload/包/FILE/配置的
    内容根目录；没配就开，只会得到一代「看起来完整、实际缺类」的备份。关闭时
    `protection_plan()` 会把这些类别如实报告成缺口，供部署前检查。
    """
    if explicit is not None:
        return bool(explicit)
    return os.environ.get(PROTECTION_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


def protection_roots() -> dict[str, Path]:
    """读各内容根目录的环境变量；只返回真正配了的类别。"""
    roots: dict[str, Path] = {}
    for cat in PROTECTION_CATEGORIES:
        if not cat.root_env:
            continue
        raw = os.environ.get(cat.root_env, "").strip()
        if raw:
            roots[cat.key] = Path(raw).expanduser()
    return roots


def _protected_files(root: Path) -> tuple[list[Path], int]:
    """列出根目录下的常规文件（不跟符号链接），并统计被跳过的链接数。"""
    if not root.is_dir():
        return [], 0
    files: list[Path] = []
    skipped = 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            skipped += 1
            continue
        if path.is_file():
            files.append(path)
    return files, skipped


def _file_category_entries(
    cat: ProtectionCategory,
    root: Path,
    *,
    staging: Path | None,
    copy: bool,
) -> tuple[list[dict[str, Any]], str, str]:
    """把一个内容根目录下的文件登记成 catalog 条目。

    `copy=True` 时先把文件复制进 `staging/<ref>`，再对**副本**取摘要 —— 这样
    `verify_generation` 回读的是真正要拿去恢复的那份字节，而不是源目录。
    """
    if not root.exists():
        return [], "error", f"{cat.root_env}={root} 不存在（配了但读不到，算缺口）"
    if not root.is_dir():
        return [], "error", f"{cat.root_env}={root} 不是目录（算缺口）"
    files, skipped = _protected_files(root)
    if not files:
        note = f"{cat.root_env}={root} 内没有文件（本部署该类确实为空）"
        if skipped:
            note += f"；跳过 {skipped} 个符号链接"
        return [], "empty", note
    entries: list[dict[str, Any]] = []
    for path in files:
        rel = path.relative_to(root).as_posix()
        ref = f"{cat.ref_prefix}/{rel}" if cat.ref_prefix else rel
        source = path
        if copy:
            if staging is None:
                raise BackupFailure(
                    "protection_staging_missing", f"{cat.key} 类需要 staging 目录才能落副本"
                )
            target = staging / ref
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
            source = target
        size = source.stat().st_size
        entries.append(
            {
                "kind": cat.kind,
                "ref": ref,
                "sha256": sha256_file(source),
                "size_bytes": size,
            }
        )
    detail = f"{len(files)} 个文件来自 {root}"
    if skipped:
        detail += f"；跳过 {skipped} 个符号链接（不跟随，避免备份到根目录之外）"
    return entries, "collected", detail


async def _secret_category_entries(
    db: Any, *, staging: Path | None, copy: bool
) -> tuple[list[dict[str, Any]], str, str]:
    """密钥材料类：把 `dfc_datasource.cred_cipher` 的密文副本落成文本文件。

    `verify_generation` 对 `kind="secret"` 的条目会 `read_text().strip()` 后按
    `datasource_id` 解密（dfc/services/system/backup_catalog.py:477-488），所以 ref
    必须指向「含 base64 密文的文本文件」，只写数据库行号是校验不出密钥缺失的。

    **密钥本体不导出**（它仍在 `DFC_SECRET_KEY`/`DFC_SECRET_KEY_OLD` 里）：本类只证明
    「密文副本齐、且当前密钥环能解」。所以状态最多是 `partial` —— 这是如实标注，
    不是把它算成完整覆盖。
    """
    try:
        rows = await db.fetch_all(
            "SELECT id::text AS id, cred_cipher FROM dfc_datasource"
            " WHERE cred_cipher IS NOT NULL AND cred_cipher <> '' ORDER BY id"
        )
    except Exception as exc:  # noqa: BLE001 - 读不到密文就是缺口，不降级成「无密钥」
        return [], "error", f"读取 dfc_datasource.cred_cipher 失败：{type(exc).__name__}: {exc}"
    entries: list[dict[str, Any]] = []
    key_ids: set[str] = set()
    for row in rows:
        ds_id = str(row.get("id") or "").strip()
        blob = str(row.get("cred_cipher") or "").strip()
        if not ds_id or not blob:
            continue
        key_id = crypto.key_id_of(blob)
        if key_id:
            key_ids.add(key_id)
        ref = f"secret/{ds_id}.enc"
        payload = (blob + "\n").encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()
        size = len(payload)
        if copy:
            if staging is None:
                raise BackupFailure(
                    "protection_staging_missing", "secret 类需要 staging 目录才能落副本"
                )
            target = staging / ref
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
            digest = sha256_file(target)
            size = target.stat().st_size
        entries.append(
            {
                "kind": "secret",
                "ref": ref,
                "sha256": digest,
                "size_bytes": size,
                "datasource_id": ds_id,
                "key_version": key_id or "unknown",
            }
        )
    if not rows:
        return [], "empty", "dfc_datasource 里没有任何数据源密文凭据（本部署该类为空）"
    try:
        keyring = config.load_keyring()
    except config.ConfigError:
        keyring = None
    if keyring is None:
        return (
            entries,
            "error",
            f"已找到 {len(entries)} 份密文副本，但未配置 DFC_SECRET_KEY：回读无法解密（缺口）",
        )
    missing = [kid for kid in sorted(key_ids) if keyring.get(kid) is None]
    if missing:
        return (
            entries,
            "error",
            f"{len(entries)} 份密文副本里有 key_id={','.join(missing)} 不在当前密钥环（缺口："
            "轮换后旧密钥必须保留）",
        )
    return (
        entries,
        "partial",
        f"{len(entries)} 份密文副本已登记（key_id={','.join(sorted(key_ids)) or '未知'}）；"
        "密钥本体不导出，需 operator 另行保管",
    )


async def protection_plan(
    db: Any, *, staging: Path | None = None, copy: bool = False
) -> dict[str, Any]:
    """按设计六类逐个收集/校验保护对象，返回可读报告（**不**写 catalog）。

    `pg_database` 的状态是 `deferred`：PG 库由 `pg_dump` 产物在同一代里单独登记，
    这样「哪一类缺」不会被两条登记路径互相掩盖。
    """
    configured = protection_roots()
    categories: list[dict[str, Any]] = []
    entries: list[dict[str, Any]] = []
    for cat in PROTECTION_CATEGORIES:
        if cat.key == "pg_database":
            categories.append(
                {
                    "category": cat.key,
                    "kind": cat.kind,
                    "label": cat.label,
                    "status": "deferred",
                    "detail": "由 pg_dump 产物在本次备份里单独登记",
                    "files": 0,
                    "bytes": 0,
                }
            )
            continue
        if cat.key == "secret":
            items, status, detail = await _secret_category_entries(
                db, staging=staging, copy=copy
            )
        elif cat.key in configured:
            items, status, detail = _file_category_entries(
                cat, configured[cat.key], staging=staging, copy=copy
            )
        else:
            items, status, detail = (
                [],
                "unconfigured",
                f"未配置 {cat.root_env}：该类对象本次没有被保护（缺口，不静默跳过）",
            )
        categories.append(
            {
                "category": cat.key,
                "kind": cat.kind,
                "label": cat.label,
                "status": status,
                "detail": detail,
                "files": len(items),
                "bytes": sum(int(e["size_bytes"]) for e in items),
            }
        )
        entries.extend(items)
    gaps = [
        c["category"]
        for c in categories
        if c["status"] not in PROTECTION_COVERED and c["status"] != "deferred"
    ]
    return {
        "categories": categories,
        "entries": entries,
        "gaps": gaps,
        "summary": {
            c["category"]: {
                "kind": c["kind"],
                "status": c["status"],
                "files": c["files"],
                "bytes": c["bytes"],
                "detail": c["detail"],
            }
            for c in categories
        },
        "roots": {key: str(path) for key, path in configured.items()},
        "gaps_text": "；".join(
            f"{c['category']}({c['status']}): {c['detail']}"
            for c in categories
            if c["category"] in gaps
        ),
        "checked_at": timeutil.fmt(),
    }


async def run_backup(
    db: Any,
    *,
    kind: str,
    staging: Path,
    pq_bin: Path,
    dsn: str,
    owner: str,
    retention_days: int,
    run_key: str | None = None,
    catalog: Any | None = None,  # catalog root，或已打开的 Catalog（取 .root）
    protection: bool | None = None,
) -> dict[str, Any]:
    """执行一次备份：登记 → `pg_dump -Fc` → 算 sha256 → `pg_restore --list` → 结算。

    任何一步失败都落 `failed`（带稳定 error_code），不吞异常也不宣称成功。
    返回台账行（无论成败）。

    `protection`（默认读 `DFC_BACKUP_PROTECTION`）开启后，同一代里除 `pg_dump` 外
    还要登记设计 §6.1 的其余对象类别（payload/包/FILE/配置/密钥材料副本）；
    任一类有缺口 → `protection_incomplete`，该代不登记、HEAD 不推进 —— 这就是
    部署与运维 §6.1「任何副本/密钥/对象缺失不得推进 usable」的落地方式。
    """
    # 配置守卫（差异台账 §3.4 第 22 条）：catalog 与 PGDATA 同卷时，一次盘满/盘坏
    # 就能同时带走主库与唯一恢复路径。放在登记台账**之前**——配置不成立就不该留下
    # 一条悬着的 running 行，也不该让 readiness 以为「正在备份」。
    catalog_root = getattr(catalog, "root", catalog) if catalog is not None else None
    if catalog_root is not None:
        await backup_paths.catalog_volume_check_async(catalog_root, db=db)

    fields = dsn_fields(dsn)
    password = dsn_password(dsn)
    env = _tool_env(password, fields)
    version = await _schema_version(db)
    run = await ledger.record_run(
        db,
        kind=kind,
        triggered_by=owner,
        run_key=run_key,
        schema_version=version,
    )
    run_id = str(run["id"])
    started = time.monotonic()

    # try 必须从「登记成功之后的第一行」开始：staging 不可创建、产物名构造失败这类
    # 执行期故障也要落 failed。否则台账行会永久悬在 running，readiness 看不到失败，
    # 也就等于对外谎称「正在备份」。
    try:
        staging.mkdir(parents=True, exist_ok=True)
        stamp = timeutil.utcnow().strftime("%Y%m%dT%H%M%SZ")
        # 产物名不含口令、不含主机凭据；artifact_ref 只存文件名（相对 staging）
        name = f"{fields['dbname']}-{kind}-{stamp}-{run_id}.dump"
        target = staging / name
        argv = [str(_tool(pq_bin, "pg_dump")), "-Fc", "--no-password"]
        if fields["user"]:
            argv += ["-U", fields["user"]]
        argv += [
            "-h",
            fields["host"],
            "-p",
            fields["port"],
            "-d",
            fields["dbname"],
            "-f",
            str(target),
        ]
        completed = await asyncio.to_thread(
            _run_tool, argv, env=env, timeout=TOOL_TIMEOUT_SECONDS
        )
        if completed.returncode != 0:
            raise BackupFailure(
                "pg_dump_failed", f"rc={completed.returncode} {_tail(completed.stderr)}"
            )
        if not target.is_file() or target.stat().st_size <= 0:
            raise BackupFailure("artifact_empty", f"pg_dump 未产出文件或文件为空：{target}")

        size = target.stat().st_size
        checksum = await asyncio.to_thread(sha256_file, target)

        listing = await asyncio.to_thread(
            _run_tool,
            [str(_tool(pq_bin, "pg_restore")), "--list", str(target)],
            env=env,
            timeout=TOOL_TIMEOUT_SECONDS,
        )
        tables: int | None = None
        if listing.returncode != 0:
            # 目录读不出来 = 归档坏了。产物留着供排查，但这次备份不是成功。
            raise BackupFailure(
                "archive_unreadable", f"pg_restore --list rc={listing.returncode} {_tail(listing.stderr)}"
            )
        tables = count_table_entries(parse_archive_list(listing.stdout or ""))
        if tables <= 0:
            raise BackupFailure("archive_empty", "归档目录里没有任何表条目，不可用于恢复")

        duration_ms = int((time.monotonic() - started) * 1000)

        # WAL 位置证据（设计 §6.1 备份链）：采集失败只记 wal_error，不影响这一轮备份
        # —— 产物本身是 pg_dump 完整归档，WAL 只是「回到哪个点」的元数据。
        wal_evidence = await collect_wal_evidence(db)

        # 独立 catalog（设计 §6.1）：只有回读校验全通过才推进 HEAD；任一步失败都要让
        # 整次备份落 failed —— 产物存在 != 链可用，不能只报成功而恢复点不可信。
        catalog_evidence: dict[str, Any] | None = None
        protection_report: dict[str, Any] | None = None
        if catalog is not None:
            entries: list[dict[str, Any]] = [
                {
                    "kind": "pg_dump",
                    "ref": name,
                    "sha256": checksum,
                    "size_bytes": size,
                }
            ]
            # WAL 证据随 manifest 一起签名封存（`extra.wal`）；旧记录没有这个键，
            # 读取侧一律按「无证据」跳过校验，不做回溯改造。
            extra: dict[str, Any] = {"wal": wal_evidence}
            if protection_enabled(protection):
                # 设计 §6.1：其余五类对象要「复制全部对象/payload/包/配置/独立密钥版本
                # → 全副本回读核 hash」才允许登记。缺口就在这里拦住，不写成 usable。
                protection_report = await protection_plan(db, staging=staging, copy=True)
                entries.extend(protection_report["entries"])
                extra.update(
                    {
                        "protection": protection_report["summary"],
                        "protection_gaps": list(protection_report["gaps"]),
                        "protection_roots": protection_report["roots"],
                    }
                )
                if protection_report["gaps"]:
                    raise BackupFailure(
                        "protection_incomplete",
                        f"完整保护对象集有缺口：{protection_report['gaps_text']}",
                    )
            try:
                try:
                    keyring = config.load_keyring()
                except config.ConfigError:
                    keyring = None
                created = catalog.create_generation(entries, extra=extra)
                generation_id = str(created["generation_id"])
                verified = catalog.verify_generation(
                    generation_id, root=staging, keyring=keyring
                )
                if not verified.get("usable"):
                    raise BackupFailure(
                        "catalog_unverified",
                        f"catalog 代 {generation_id} 回读校验未通过：{verified.get('reason')}",
                    )
                promoted = catalog.promote(generation_id)
                catalog_evidence = {
                    "generation_id": generation_id,
                    "manifest_hash": created.get("manifest_hash"),
                    "state": verified.get("state"),
                    "usable": bool(verified.get("usable")),
                    "checked_at": verified.get("checked_at"),
                    "entries_total": verified.get("entries_total"),
                    "entries_ok": verified.get("entries_ok"),
                    "head_sequence": promoted.get("sequence"),
                }
                if protection_report is not None:
                    # 只在开了完整保护对象集时出现：默认路径的 evidence 形状不变
                    # （`tests/integration/test_backup_catalog.py` 钉死了键集）。
                    catalog_evidence["protection_gaps"] = list(protection_report["gaps"])
            except BackupFailure:
                raise
            except Exception as exc:  # noqa: BLE001 - catalog 故障要落台账，不能当成功
                raise BackupFailure(
                    "catalog_unverified", f"{type(exc).__name__}: {exc}"
                ) from exc

        row = await ledger.finish_run(
            db,
            run_id,
            size_bytes=size,
            checksum_sha256=checksum,
            artifact_ref=name,
            completed_tables=tables,
            schema_version=version,
            duration_ms=duration_ms,
        )
        row["catalog"] = catalog_evidence
        # 只有本进程能看到：持久化的 WAL 证据在 catalog manifest 的 extra.wal 里。
        row["wal"] = wal_evidence
        row["protection"] = (
            protection_report["summary"] if protection_report is not None else None
        )
        if catalog_evidence is not None:
            # 镜像台账：真值在文件 catalog，写不进 PG 不能否掉这一轮备份。
            try:
                await ledger.record_catalog_generation(
                    db,
                    generation_id=str(catalog_evidence["generation_id"]),
                    manifest_hash=str(catalog_evidence.get("manifest_hash") or ""),
                    state=str(catalog_evidence.get("state") or "quarantined"),
                    usable=bool(catalog_evidence.get("usable")),
                    head_sequence=catalog_evidence.get("head_sequence"),
                    recorded_by=owner,
                    checked_at=_catalog_checked_at(catalog_evidence.get("checked_at")),
                    check_reason=None,
                )
            except Exception as exc:  # noqa: BLE001 - 镜像失败只降级为 warning
                log.warning("备份 catalog 镜像台账写入失败（真值仍在文件 catalog）：%s", exc)
    except BackupFailure as exc:
        row = await ledger.fail_run(db, run_id, error_code=exc.code, error_detail=exc.detail)
        _emit(
            "backup_failed",
            run_id=run_id,
            owner_instance_id=owner,
            kind=kind,
            error_code=exc.code,
            error_detail=exc.detail,
        )
        return row
    except Exception as exc:  # noqa: BLE001 - 未预期失败也要落台账，不能悬在 running
        detail = f"{type(exc).__name__}: {exc}"
        row = await ledger.fail_run(db, run_id, error_code="unexpected", error_detail=detail)
        _emit(
            "backup_failed", run_id=run_id, owner_instance_id=owner, kind=kind,
            error_code="unexpected", error_detail=detail,
        )
        return row

    _emit(
        "backup_run",
        run_id=run_id,
        owner_instance_id=owner,
        kind=kind,
        size_bytes=row.get("size_bytes"),
        checksum_sha256=row.get("checksum_sha256"),
        artifact_ref=row.get("artifact_ref"),
        completed_tables=row.get("completed_tables"),
        duration_ms=row.get("duration_ms"),
        rpo_seconds=row.get("rpo_seconds"),
        # 老实说明：completed_tables 来自 --list，不是还原验证
        tables_source="pg_restore --list（目录条目，非还原验证）",
    )
    try:
        removed = await ledger.prune_runs(db, retention_days=int(retention_days))
    except Exception as exc:  # noqa: BLE001 - 清理失败不影响本次备份事实
        log.warning("台账保留期清理失败：%s", exc)
        removed = 0
    _emit("backup_pruned", owner_instance_id=owner, removed=removed, retention_days=retention_days)
    return row


# --------------------------------------------------------------------------- #
# 密钥材料自检与密文可解性抽查（只报指纹与结论，绝不落密钥/明文）
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class KeyringFacts:
    """密钥环的**非机密**事实：key_id 与 8 位指纹，够定位「用的是哪把钥」，不够重建它。"""

    configured: bool
    active_id: str | None = None
    fingerprint: str | None = None
    old_present: bool = False
    problem: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "configured": self.configured,
            "active_id": self.active_id,
            "fingerprint": self.fingerprint,
            "old_present": self.old_present,
            "problem": self.problem,
            "note": (
                "备份产物不含密钥环；这里只记指纹，恢复时 operator 需自行提供同一把"
                " DFC_SECRET_KEY（及需要的 DFC_SECRET_KEY_OLD）"
            ),
        }


def keyring_facts() -> KeyringFacts:
    """读 `DFC_SECRET_KEY`/`DFC_SECRET_KEY_OLD` 的摘要；不合法也不抛，如实记 problem。"""
    try:
        keyring = config.load_keyring()
    except config.ConfigError as exc:
        return KeyringFacts(configured=False, problem=f"密钥环不合法：{exc}")
    if keyring is None:
        return KeyringFacts(
            configured=False,
            problem=(
                f"未设置 {config.SECRET_KEY_ENV}：密文无法自检，恢复后需 operator 另行提供密钥"
            ),
        )
    return KeyringFacts(
        configured=True,
        active_id=keyring.active_id,
        fingerprint=keyring.fingerprint(),
        old_present=keyring.old is not None,
    )


def node_cipher_check(
    sample: dict[str, Any] | None, *, keyring: config.SecretKeyring | None
) -> dict[str, Any]:
    """对一行 `dfc_node` 密文做可解性抽查：只回结论，不回明文。

    `sample` 是 `_node_cipher_sample_sync` 的返回值（`id` + 两个 `*_cipher` 列）。
    没有带密文的节点时 `checked=false / ok=null`，这是「没得查」，不是「查过了没问题」。
    """
    result: dict[str, Any] = {
        "checked": False,
        "ok": None,
        "node_id": None,
        "fields": [],
        "key_id": None,
        "reason": None,
    }
    if sample is None:
        result["reason"] = "dfc_node 里没有带 OS 凭据密文的节点，本次未抽查"
        return result
    node_id = str(sample.get("id") or "")
    result["node_id"] = node_id
    decrypted: list[str] = []
    for field, column in (
        (node_credentials.FIELD_USERNAME, "os_username_cipher"),
        (node_credentials.FIELD_PASSWORD, "os_password_cipher"),
    ):
        blob = sample.get(column)
        if not blob:
            continue
        decrypted.append(field)
        result["key_id"] = result["key_id"] or crypto.key_id_of(str(blob))
        try:
            crypto.decrypt(
                keyring, node_credentials.field_aad_of(node_id, field), str(blob)
            )
        except Exception as exc:  # noqa: BLE001 - 解不开就是结论，不吞成「通过」
            result["checked"] = True
            result["ok"] = False
            result["fields"] = decrypted
            result["reason"] = f"{column} 解不开：{exc}"
            return result
    result["checked"] = bool(decrypted)
    result["ok"] = True if decrypted else None
    result["fields"] = decrypted
    if not decrypted:  # pragma: no cover - 与 sample 条件互斥，留作防御
        result["reason"] = "这一行没有可抽查的密文列"
    return result


def _node_cipher_sample_sync(dsn: str) -> dict[str, Any] | None:
    """取一行带 OS 凭据密文的节点（`ORDER BY id LIMIT 1`，结果稳定可比对）。"""
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        row = conn.execute(
            "SELECT id, os_username_cipher, os_password_cipher FROM dfc_node"
            " WHERE os_username_cipher IS NOT NULL OR os_password_cipher IS NOT NULL"
            " ORDER BY id LIMIT 1"
        ).fetchone()
    if row is None:
        return None
    return {"id": row[0], "os_username_cipher": row[1], "os_password_cipher": row[2]}


def module_grants_problem(grants: int, roles: int) -> str | None:
    """模块访问完整性判定：每角色应有 16 条模块布尔行（契约 §9.6.3）。

    通过返回 None，不通过返回可直接拼进 `verification_detail` 的中文结论。
    纯函数：单测不需要数据库。
    """
    expected = MODULES_PER_ROLE * roles
    if grants == expected:
        return None
    return (
        f"dfc_role_module 行数与角色数不匹配：恢复库 {grants} 行 / {roles} 个角色"
        f"（契约 §9.6.3 要求每角色 {MODULES_PER_ROLE} 条 = {expected}）"
    )


def _module_grant_counts_sync(dsn: str) -> dict[str, int]:
    """数 `dfc_role_module` 行数与角色数：每角色恰好 16 条模块布尔行。"""
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        grants = int(conn.execute("SELECT count(*) FROM dfc_role_module").fetchone()[0])
        roles = int(conn.execute("SELECT count(*) FROM dfc_role").fetchone()[0])
    return {"grants": grants, "roles": roles}


def _drill_extra_sync(dsn: str) -> dict[str, Any]:
    """恢复库上追加的两项离线校验：权限目录完整性 + 节点凭据密文可解性。

    同步实现（由 `asyncio.to_thread` 调用）；只读，不改恢复库。
    """
    facts = keyring_facts()
    keyring: config.SecretKeyring | None = None
    if facts.configured:
        try:
            keyring = config.load_keyring()
        except config.ConfigError:  # pragma: no cover - keyring_facts 已先探过
            keyring = None
    counts = _module_grant_counts_sync(dsn)
    counts["keyring"] = facts.as_dict()
    counts["cipher"] = node_cipher_check(_node_cipher_sample_sync(dsn), keyring=keyring)
    return counts


# --------------------------------------------------------------------------- #
# 隔离库真实恢复演练
# --------------------------------------------------------------------------- #
def _count_rows_sync(dsn: str, tables: Sequence[str]) -> dict[str, int]:
    """在目标库上数核心表行数（同步 psycopg，由 `asyncio.to_thread` 调用）。"""
    counts: dict[str, int] = {}
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        for table in tables:
            counts[table] = int(conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])
    return counts


def _schema_sync(dsn: str) -> dict[str, Any]:
    """读目标 schema 登记行：`version` 与 manifest `checksum`（架构 §A.1）。"""
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        row = conn.execute(
            "SELECT version, checksum FROM dfc_schema_version ORDER BY version DESC LIMIT 1"
        ).fetchone()
    if row is None:
        return {"version": None, "checksum": None}
    return {"version": int(row[0]), "checksum": row[1]}


def _create_database_sync(server_dsn: str, name: str) -> None:
    with psycopg.connect(server_dsn, autocommit=True, connect_timeout=10) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')


def _drop_database_sync(server_dsn: str, name: str) -> None:
    with psycopg.connect(server_dsn, autocommit=True, connect_timeout=10) as conn:
        # 先踢掉残留连接，否则 DROP 会被 "being accessed by other users" 挡住
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE datname = %s AND pid <> pg_backend_pid()",
            (name,),
        )
        conn.execute(f'DROP DATABASE IF EXISTS "{name}"')


class _LiveDrillRunner:
    """真机演练执行器：把本模块的同步助手接到 `drill` 编排层（一步一次调用）。

    步骤顺序、失败中止、清理必跑由 `drill.execute` 决定，这里只负责每一步「怎么做」；
    步骤之间传递的状态（期望摘要、源库行数、恢复库计数、埋点结论）最后供
    `detail()` 拼台账文字。任何失败都抛 `BackupFailure`，错误码原样进 evidence。
    """

    def __init__(
        self,
        *,
        dsn: str,
        fields: dict[str, Any],
        server_dsn: str,
        artifact: Path,
        pq_bin: Path,
        drill_db: str,
        run: dict[str, Any] | None = None,
    ) -> None:
        self.dsn = dsn
        self.fields = fields
        self.server_dsn = server_dsn
        self.artifact = artifact
        self.pq_bin = pq_bin
        self.drill_db = drill_db
        self.run = dict(run or {})
        self.drill_dsn = swap_database(dsn, drill_db)
        self.env = _tool_env(dsn_password(dsn), self.fields)
        self.created = False
        self.expected_checksum = ""
        self.source_counts: dict[str, int] = {}
        self.drill_counts: dict[str, int] = {}
        self.drill_schema: dict[str, Any] = {}
        self.extra: dict[str, Any] = {}
        self.restored_tables: int | None = None
        self.wal_gate: dict[str, Any] | None = None

    async def run_step(self, step_def: Any, plan: Any) -> dict[str, Any]:
        handler = getattr(self, f"_step_{step_def.name}", None)
        if handler is None:  # pragma: no cover - 编排层与执行器步骤集不一致才会走到
            raise BackupFailure("drill_step_undefined", f"演练步骤没有实现：{step_def.name}")
        return dict(await handler() or {})

    # -- 六步 -------------------------------------------------------------- #
    async def _step_create_db(self) -> dict[str, Any]:
        """先核产物与 WAL 证据、再读源库基线，最后才建库（不做无用 DDL）。"""
        if not self.artifact.is_file():
            raise BackupFailure("artifact_missing", f"产物不存在：{self.artifact}")
        # 恢复前先核 WAL 证据（解包/建库之前就拦）：不连续 ⇒ 这个恢复点不可信，
        # 直接拒绝而不是先把 dump 灌进隔离库再发现不对。旧记录没有证据则跳过。
        wal_gate = verify_restore_wal(self.run.get("wal"))
        self.wal_gate = wal_gate
        expected = await asyncio.to_thread(_schema_sync, self.dsn)
        self.expected_checksum = expected["checksum"] or db_schema.manifest_checksum()
        self.source_counts = await asyncio.to_thread(_count_rows_sync, self.dsn, CORE_TABLES)
        await asyncio.to_thread(_create_database_sync, self.server_dsn, self.drill_db)
        self.created = True
        return {
            "drill_db": self.drill_db,
            "endpoint": f"{self.fields.get('host')}:{self.fields.get('port')}",
            "artifact": self.artifact.name,
            "artifact_bytes": self.artifact.stat().st_size,
            "source_tables": len(self.source_counts),
            "expected_checksum": self.expected_checksum,
            "wal": wal_gate,
        }

    async def _step_restore(self) -> dict[str, Any]:
        completed = await asyncio.to_thread(
            _run_tool,
            [
                str(_tool(self.pq_bin, "pg_restore")),
                "--no-password",
                "-d",
                _plain_conninfo(self.fields, self.drill_db),
                str(self.artifact),
            ],
            env=self.env,
            timeout=TOOL_TIMEOUT_SECONDS,
        )
        stderr = completed.stderr or ""
        if completed.returncode != 0 or "error:" in stderr.lower():
            raise BackupFailure(
                "drill_restore_failed",
                f"pg_restore rc={completed.returncode} {_tail(stderr)}",
            )
        return {"pg_restore_rc": int(completed.returncode), "stderr": "", "artifact_bytes": self.artifact.stat().st_size}

    async def _step_migrate(self) -> dict[str, Any]:
        """把恢复库的结构收敛到当前冻结 manifest（摘要一致时只读放行，零 DDL）。"""
        try:
            state = await asyncio.to_thread(db_schema.apply_schema, self.drill_dsn)
        except Exception as exc:  # noqa: BLE001 - 收敛失败是演练结论，不是进程异常
            raise BackupFailure(
                "drill_migrate_failed", f"{type(exc).__name__}: {exc}"
            ) from exc
        return {"schema_state": str(state), "manifest_checksum": db_schema.manifest_checksum()}

    async def _step_smoke(self) -> dict[str, Any]:
        self.drill_counts = await asyncio.to_thread(_count_rows_sync, self.drill_dsn, CORE_TABLES)
        self.drill_schema = await asyncio.to_thread(_schema_sync, self.drill_dsn)
        self.restored_tables = len(self.drill_counts)
        diffs = [
            f"{table} 恢复 {self.drill_counts.get(table)} / 源 {self.source_counts.get(table)}"
            for table in CORE_TABLES
            if self.drill_counts.get(table) != self.source_counts.get(table)
        ]
        problems: list[str] = []
        if self.drill_schema.get("checksum") != self.expected_checksum:
            problems.append(
                f"schema 摘要不一致：恢复库 {self.drill_schema.get('checksum')}，"
                f"期望 {self.expected_checksum}"
            )
        if diffs:
            problems.append("核心表行数不一致（dump 之后源库可能有写入/删除）：" + "；".join(diffs))
        evidence = {
            "restored_tables": self.restored_tables,
            "schema_version": self.drill_schema.get("version"),
            "schema_checksum": self.drill_schema.get("checksum"),
            "expected_checksum": self.expected_checksum,
            "row_diffs": diffs,
        }
        if problems:
            raise BackupFailure("drill_verify_failed", "；".join(problems))
        return evidence

    async def _step_metrics(self) -> dict[str, Any]:
        self.extra = await asyncio.to_thread(_drill_extra_sync, self.drill_dsn)
        grants = int(self.extra.get("grants") or 0)
        roles = int(self.extra.get("roles") or 0)
        cipher = dict(self.extra.get("cipher") or {})
        problems: list[str] = []
        grant_problem = module_grants_problem(grants, roles)
        if grant_problem:
            problems.append(grant_problem)
        if cipher.get("ok") is False:
            problems.append(f"dfc_node 密文抽查失败：{cipher.get('reason')}")
        evidence = {
            "grants": grants,
            "roles": roles,
            "expected_grants": MODULES_PER_ROLE * roles,
            "keyring": dict(self.extra.get("keyring") or {}),
            # 只记 key_id/指纹/字段名，密文与明文都不进证据
            "cipher": {
                key: cipher.get(key)
                for key in ("ok", "checked", "node_id", "fields", "key_id", "reason")
                if key in cipher
            },
        }
        if problems:
            raise BackupFailure("drill_verify_failed", "；".join(problems))
        return evidence

    async def _step_cleanup(self) -> dict[str, Any]:
        """DROP 隔离库。前面任何一步失败都会走到这里（不然会留垃圾库）。"""
        if not self.created:
            return {"dropped": False, "reason": "隔离库未创建，无需清理"}
        await asyncio.to_thread(_drop_database_sync, self.server_dsn, self.drill_db)
        self.created = False
        return {"dropped": True, "drill_db": self.drill_db}

    # -- 台账文字 ---------------------------------------------------------- #
    def detail(self, report: dict[str, Any]) -> str:
        """成功时的 `verification_detail`（台账表结构冻结，结论只能走这段文字）。"""
        cipher = dict(self.extra.get("cipher") or {})
        ring = dict(self.extra.get("keyring") or {})
        grants = int(self.extra.get("grants") or 0)
        roles = int(self.extra.get("roles") or 0)
        if cipher.get("checked"):
            cipher_note = (
                f"dfc_node 密文抽查 {cipher.get('node_id')} 的 "
                f"{'/'.join(str(f) for f in cipher.get('fields') or [])} 可用"
                f"密钥 {ring.get('fingerprint') or '-'} 解开（key_id={cipher.get('key_id') or '-'}）"
            )
        else:
            cipher_note = "dfc_node 无带密文的节点，密文可解性未抽查"
        detail = (
            f"隔离库 {self.drill_db} 恢复成功：{self.restored_tables} 张核心表行数与源库一致，"
            f"schema 摘要 {str(self.drill_schema.get('checksum'))[:12]} 与期望一致，"
            f"dfc_role_module {grants} 行 = {roles} 个角色 × {MODULES_PER_ROLE}，"
            f"{cipher_note}；未覆盖对象存储/异地副本；"
            "密钥本身不在备份里（只记指纹），恢复时需 operator 提供同一把 DFC_SECRET_KEY"
        )
        cleanup = next(
            (
                row
                for row in report.get("steps") or []
                if row.get("step") == drill_service.CLEANUP_STEP
            ),
            None,
        )
        if cleanup is not None and cleanup.get("status") == "failed":
            detail += f"；DROP DATABASE {self.drill_db} 失败：{cleanup.get('error')}"
        # WAL 证据结论：跳过 ≠ 通过，必须写清是「没校验」还是「校验过」。
        wal = self.wal_gate
        if wal is None:
            detail += "；WAL 证据未校验（本次演练未带 WAL 证据）"
        elif wal.get("skipped"):
            detail += (
                f"；WAL 证据未校验（{wal.get('reason')}）：{wal.get('detail')}，"
                "恢复点只到 dump 时刻"
            )
        else:
            detail += f"；WAL 证据已校验：{wal.get('detail')}"
        return detail


async def run_drill(
    db: Any,
    *,
    run: dict[str, Any],
    staging: Path,
    pq_bin: Path,
    dsn: str,
    owner: str,
    approved_by: str | None = None,
    write_evidence: bool = True,
) -> dict[str, Any]:
    """对一次成功的备份做**真恢复**验证，返回演练台账行。

    编排（顺序、失败中止、清理必跑、证据文件）委托 `dfc.services.system.drill`，
    本函数只负责：建六步执行器、把报告收敛成台账字段、写 `dfc_backup_drill`、发事件。

    步骤（任何一步失败都落 `verified_ok=false` + `verification_detail`，不宣称通过）：
    1. 建隔离库 `<db>_drill_<ts>`（WAL 证据不连续则连库都不建）；
    2. `pg_restore -d <隔离库> <产物>`；
    3. `apply_schema` 把恢复库结构收敛到当前冻结 manifest（摘要一致时只读放行）；
    4. 逐表比对核心表行数与源库（dump 之后源库可能已变动，差异如实记入 detail）；
    5. 校验权限目录完整性（`dfc_role_module` 行数 = 角色数 × 模块数，契约 §9.9.1）
       并抽查一行 `dfc_node` 密文能否用当前密钥环解开（只报 key_id/指纹，不落明文）；
    6. `DROP DATABASE` 隔离库（无论验证成功与否都清理，避免留垃圾库）。
    7. 写 `dfc_backup_drill`（含实测 `rto_seconds`）。

    `write_evidence=False` 用于只要台账、不要 `deploy/evidence/drill-*.json` 的调用方。
    """
    fields = dsn_fields(dsn)
    artifact = staging / str(run.get("artifact_ref") or "")
    planned_at = timeutil.utcnow()
    started_at = timeutil.utcnow()
    clock = time.monotonic()
    drill_db = drill_service.default_drill_db(str(fields["dbname"]), now=started_at)
    server_dsn = swap_database(dsn, "postgres")
    runner = _LiveDrillRunner(
        dsn=dsn,
        fields=fields,
        server_dsn=server_dsn,
        artifact=artifact,
        pq_bin=pq_bin,
        drill_db=drill_db,
        run=run,
    )
    plan = drill_service.build_plan(
        source_db=str(fields["dbname"]),
        artifact=artifact,
        drill_db=drill_db,
        staging=staging,
        operator=approved_by or owner,
        endpoint=f"{fields.get('host')}:{fields.get('port')}",
        now=started_at,
    )
    report = await drill_service.execute(
        plan, runner, authorized=True, write_evidence=write_evidence
    )
    verified = bool(report.get("ok"))
    restored_tables = runner.restored_tables
    detail = runner.detail(report) if verified else drill_service.describe_failure(report)

    rto_seconds = int(time.monotonic() - clock)
    row = await ledger.record_drill(
        db,
        run_id=str(run["id"]),
        planned_at=planned_at,
        started_at=started_at,
        finished_at=timeutil.utcnow(),
        verified_ok=verified,
        verification_detail=detail,
        restored_tables=restored_tables,
        rpo_seconds=run.get("rpo_seconds"),
        rto_seconds=rto_seconds,
        approved_by=approved_by or owner,
    )
    _emit(
        "backup_drill",
        drill_id=row.get("id"),
        run_id=row.get("run_id"),
        owner_instance_id=owner,
        verified_ok=row.get("verified_ok"),
        restored_tables=row.get("restored_tables"),
        rto_seconds=row.get("rto_seconds"),
        detail=detail,
    )
    return row

# --------------------------------------------------------------------------- #
# 报告与估算（`--json` 的输出口径；纯函数，单测直接打）
# --------------------------------------------------------------------------- #
def build_estimates(
    *,
    backup_row: dict[str, Any] | None,
    drill_row: dict[str, Any] | None,
    keyring: dict[str, Any],
    interval: float,
) -> dict[str, Any]:
    """RPO/RTO 估算字段。**只报实测片段，不把目标当成达成**。"""
    rpo = None if backup_row is None else backup_row.get("rpo_seconds")
    rto = None if drill_row is None else drill_row.get("rto_seconds")
    return {
        "rpo_seconds": rpo,
        "rpo_target_seconds": ledger.RPO_TARGET_SECONDS,
        "rpo_interval_seconds": int(interval),
        "rpo_note": (
            "rpo_seconds 只是最近一次 PG 逻辑备份的新鲜度；没有连续 WAL 归档，"
            f"RPO≤{ledger.RPO_TARGET_SECONDS // 60} 分钟对全部保护对象未达成"
            "（密钥环/对象存储/异地副本都不在备份里）"
        ),
        "rto_seconds": rto,
        "rto_target_seconds": ledger.RTO_TARGET_SECONDS,
        "rto_note": (
            "rto_seconds 只是隔离库恢复这一段的本地耗时下界，"
            "不含取回产物、人工决策与业务切换时间"
        ),
        "drill_verified": None if drill_row is None else bool(drill_row.get("verified_ok")),
        "keyring_configured": bool(keyring.get("configured")),
        "keyring_fingerprint": keyring.get("fingerprint"),
    }


def build_report(
    *,
    owner: str,
    backup_row: dict[str, Any] | None,
    drill_row: dict[str, Any] | None,
    keyring: dict[str, Any],
    estimates: dict[str, Any],
    catalog: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """一份可 `json.loads` 的备份报告：`ok` 同时要求备份成功、演练没有明确失败。"""
    backup_state = None if backup_row is None else backup_row.get("state")
    drill_ok = None if drill_row is None else drill_row.get("verified_ok")
    return {
        "service": SERVICE,
        "owner_instance_id": owner,
        "ok": backup_state == "succeeded" and drill_ok is not False,
        "backup": {
            "run_id": None if backup_row is None else backup_row.get("id"),
            "state": backup_state,
            "error_code": None if backup_row is None else backup_row.get("error_code"),
            "artifact_ref": None if backup_row is None else backup_row.get("artifact_ref"),
            "size_bytes": None if backup_row is None else backup_row.get("size_bytes"),
            "checksum_sha256": (
                None if backup_row is None else backup_row.get("checksum_sha256")
            ),
            "completed_tables": (
                None if backup_row is None else backup_row.get("completed_tables")
            ),
            "schema_version": (
                None if backup_row is None else backup_row.get("schema_version")
            ),
            "tables_source": "pg_restore --list（目录条目，不是还原验证）",
        },
        "drill": {
            "run_id": None if drill_row is None else drill_row.get("run_id"),
            "verified_ok": drill_ok,
            "restored_tables": None if drill_row is None else drill_row.get("restored_tables"),
            "rto_seconds": None if drill_row is None else drill_row.get("rto_seconds"),
            "detail": None if drill_row is None else drill_row.get("verification_detail"),
        },
        "keyring": keyring,
        "estimates": estimates,
        "protects": "postgresql-only（不含密钥环/对象存储/异地副本/连续 WAL）",
        "catalog": catalog,
    }


# --------------------------------------------------------------------------- #
# 进程入口
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-backup",
        description="PG 逻辑备份单主 + 隔离库恢复演练（设计 §10.7；仅保护 PostgreSQL）",
    )
    common.add_dsn_args(parser)
    common.add_run_args(
        parser, interval=DEFAULT_INTERVAL, interval_help="备份周期（秒），默认 900 与 RPO 目标对齐"
    )
    parser.add_argument(
        "--kind",
        default="full",
        # 只暴露真正实现了的一种：`incremental` 需要 WAL/增量归档，本实现没有；
        # 若把它留在 choices 里，`--kind incremental` 会跑一次全库 dump 却把台账写成
        # incremental —— 那就是用台账撒谎。宁可让参数直接报错。
        choices=[SUPPORTED_KIND],
        help=f"备份类型；当前实现仅 {SUPPORTED_KIND}（pg_dump -Fc 全库逻辑备份）。"
        "incremental 需连续 WAL/增量归档，未实现，故不接受",
    )
    parser.add_argument(
        "--retention-days",
        type=int,
        default=DEFAULT_RETENTION_DAYS,
        metavar="N",
        help=f"台账保留天数（只删台账行，不删备份文件），默认 {DEFAULT_RETENTION_DAYS}",
    )
    parser.add_argument(
        "--drill",
        action="store_true",
        help="每轮备份后对刚产出的备份做一次隔离库真实恢复演练（配合 --once 即单次演练）",
    )
    parser.add_argument(
        "--staging-dir",
        default=None,
        metavar="PATH",
        help=f"备份产物目录，默认 {config.DATA_DIR / 'backup'}（同盘目录，不是独立故障域）",
    )
    parser.add_argument(
        "--pq-bin",
        default=None,
        metavar="PATH",
        help="pg_dump/pg_restore 所在目录（默认探测 DFC_PG_BIN、PATH、本机安装目录）",
    )
    parser.add_argument(
        "--approved-by",
        default=None,
        metavar="WHO",
        help="演练授权人（写入 dfc_backup_drill.approved_by，默认取实例 id）",
    )
    parser.add_argument("--node-id", default=None, metavar="ID", help="实例 id，默认 <host>:<pid>")
    parser.add_argument(
        "--catalog-dir",
        default=None,
        metavar="PATH",
        help=(
            "独立备份 catalog 目录（默认取 DFC_BACKUP_CATALOG_DIR；都未配置则不做"
            " catalog 校验，只留 PG 台账）"
        ),
    )
    parser.add_argument(
        "--protection",
        action="store_true",
        default=None,
        help=(
            "按设计 §6.1 的完整保护对象集登记：除 pg_dump 外还要有 payload/包/FILE/配置"
            " 四类根目录（DFC_BACKUP_PAYLOAD_DIR / PACKAGE_DIR / FILE_DIR / CONFIG_DIR）与"
            " 数据源密文副本；任一类缺口 → 本次备份落 failed、HEAD 不推进。"
            f"不给该开关时读 {PROTECTION_ENV}"
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="stdout 只输出一份 JSON 报告（逐条事件静音），含备份结果、演练结论与 RPO/RTO 估算",
    )
    return parser


async def _serve(args: argparse.Namespace, dsn: str, shutdown: common.Shutdown) -> None:
    global _JSON_MODE
    _JSON_MODE = bool(getattr(args, "json", False))
    owner = args.node_id or common.instance_id("backup")
    staging = Path(args.staging_dir) if args.staging_dir else (config.DATA_DIR / "backup")
    staging.mkdir(parents=True, exist_ok=True)
    pq_bin = resolve_pq_bin(args.pq_bin)
    catalog_dir = getattr(args, "catalog_dir", None) or backup_catalog.configured_dir()
    catalog = backup_catalog.open_catalog(catalog_dir)
    protection_on = protection_enabled(getattr(args, "protection", None))
    db = await common.open_database(dsn, role="backup")
    epoch: int | None = None
    backup_row: dict[str, Any] | None = None
    drill_row: dict[str, Any] | None = None
    try:
        # 起服务时先判一次卷隔离：配置不成立就不进入备份循环（退出码按配置错误）。
        # 结果并进 backup_ready 事件，让 bypassed=True 有可审计的痕迹。
        volume_guard = await backup_paths.catalog_volume_check_async(
            catalog.root if catalog is not None else None, db=db
        )
        epoch = await common.acquire_role_lease(
            db, role=LEASE_ROLE, scope=owner, owner_instance_id=owner
        )
        _emit(
            "backup_ready",
            owner_instance_id=owner,
            epoch=epoch,
            interval=args.interval,
            once=bool(args.once),
            kind=args.kind,
            drill=bool(args.drill),
            staging_dir=str(staging),
            pq_bin=str(pq_bin),
            retention_days=int(args.retention_days),
            protects=(
                "complete-protection-set（PG + payload/包/FILE/配置 + 密钥材料副本，"
                "密钥本体不外备）"
                if protection_on
                else "postgresql-only（不含密钥环/对象存储/异地副本/连续 WAL）"
            ),
            rpo_target_seconds=ledger.RPO_TARGET_SECONDS,
            rto_target_seconds=ledger.RTO_TARGET_SECONDS,
            catalog_dir=str(catalog.root) if catalog is not None else None,
            volume_guard=volume_guard,
            protection=protection_on,
            protection_roots={key: str(p) for key, p in protection_roots().items()},
        )
        while not shutdown.requested:
            row = await run_backup(
                db,
                kind=args.kind,
                staging=staging,
                pq_bin=pq_bin,
                dsn=dsn,
                owner=owner,
                retention_days=int(args.retention_days),
                catalog=catalog,
                protection=protection_on,
            )
            backup_row = row
            if args.drill and row.get("state") == "succeeded":
                drill_row = await run_drill(
                    db, run=row, staging=staging, pq_bin=pq_bin, dsn=dsn,
                    owner=owner, approved_by=args.approved_by,
                )
                if catalog is not None and row.get("catalog"):
                    try:
                        ledger_ref = str((row.get("catalog") or {}).get("generation_id"))
                        catalog.add_ref(ledger_ref, "drill", str(drill_row.get("id")))
                        await ledger.record_catalog_ref(
                            db,
                            generation_id=ledger_ref,
                            holder_kind="drill",
                            holder_id=str(drill_row.get("id")),
                        )
                    except Exception as exc:  # noqa: BLE001 - 引用登记失败不阻断演练结果
                        log.warning("备份 catalog drill 引用登记失败：%s", exc)
            elif args.drill:
                _emit(
                    "backup_drill_skipped",
                    run_id=row.get("id"),
                    owner_instance_id=owner,
                    reason="本轮备份未成功，无产物可演练",
                )
            done = str(row.get("state"))
            _emit(
                "backup_tick",
                owner_instance_id=owner,
                epoch=epoch,
                run_id=row.get("id"),
                state=done,
                error_code=row.get("error_code"),
            )
            if args.once:
                break
            renewed = await common.renew_role_lease(
                db, role=LEASE_ROLE, scope=owner, owner_instance_id=owner, epoch=epoch
            )
            if not renewed:
                epoch = await common.acquire_role_lease(
                    db, role=LEASE_ROLE, scope=owner, owner_instance_id=owner
                )
                _emit("backup_lease_reacquired", owner_instance_id=owner, epoch=epoch)
            await common.sleep_or_stop(shutdown, float(args.interval))
        # 报告在释放租约之前落盘：`--json` 时它就是 stdout 唯一的一份输出
        keyring = keyring_facts().as_dict()
        estimates = build_estimates(
            backup_row=backup_row,
            drill_row=drill_row,
            keyring=keyring,
            interval=float(args.interval),
        )
        report = build_report(
            owner=owner,
            backup_row=backup_row,
            drill_row=drill_row,
            keyring=keyring,
            estimates=estimates,
            catalog=None if backup_row is None else backup_row.get("catalog"),
        )
        if _JSON_MODE:
            print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
        else:
            _emit("backup_report", **report)
        if args.once:
            # 退出码要能区分「备份没成」（5）与「备份成了但校验没过」（6）；
            # `common.launch()` 忽略 service_main 的返回值，所以只能用异常表达。
            if backup_row is None or str(backup_row.get("state")) != "succeeded":
                raise BackupRunFailed(
                    "这一轮备份没有成功："
                    f"state={None if backup_row is None else backup_row.get('state')}"
                    f" error_code={None if backup_row is None else backup_row.get('error_code')}"
                )
            if drill_row is not None and not drill_row.get("verified_ok"):
                raise BackupVerifyFailed(
                    f"备份成功但恢复校验未通过：{drill_row.get('verification_detail')}"
                )
    finally:
        if epoch is not None:
            await common.release_role_lease(
                db, role=LEASE_ROLE, scope=owner, owner_instance_id=owner, epoch=epoch
            )
        await db.close()
        _emit("backup_stopped", owner_instance_id=owner)


# --------------------------------------------------------------------------- #
# §6.3/§6.4：retention 与 fence/reopen 子命令
# --------------------------------------------------------------------------- #
RETENTION_HELP = """对象级保留删除（设计 §6.3）与恢复门禁（§6.4）：

  dfc-backup retention plan     --catalog-dir DIR [--window-days 30] [--object-root DIR]
  dfc-backup retention approve  PLAN_ID --approver NAME [--dsn DSN] [--note TEXT]
                                [--signature B64 | --signature-file PATH]
                                [--key-version approval-1] [--approved-at ISO8601]
                                [--cosigner-signature B64 | --cosigner-signature-file PATH]
                                [--cosigner-key-version approval-2] [--require-dual-signature]
  dfc-backup retention execute  PLAN_ID --approval-id ID --executor E --reviewer R
                                [--object-root DIR] [--dsn DSN]
  dfc-backup fence   --journal-head PATH --old-pid N [--old-pid N ...] \
                     --host-isolated --credentials-revoked --broker-writes-blocked --authorized-by NAME
  dfc-backup reopen  FENCE_ID --journal-head PATH --authorized-by NAME

SUPER 签发由 `--dsn`（缺省取 DFC_DB_DSN）现场查询 pg_roles.rolsuper 得出，
查不到或不具 SUPER 一律拒绝；执行者/复核者必须与签发者互不相同。

签发同时带 Ed25519 签名与签发人公钥指纹（signer_fingerprint）：
- 不给 --signature 时用 catalog 本地签发密钥（keys/<key-version>.key）自签；
- 给了 --signature/--signature-file 时按 catalog 保留的公钥验签后才登记，
  配合 --approved-at 可以把私钥留在离线环境签发。
`--dsn` 同时把审批登记到 public.dfc_backup_retention_approval 台账。

双人签名是可选加固（设计 §6.3 只要求 SUPER 签发 + 独立执行 + 另一人复核，
不要求双人签名），默认关闭：不设开关时上面的单签名用法与行为完全不变。
打开方式二选一：环境变量 DFC_RETENTION_DUAL_SIGNATURE=1，或 --require-dual-signature。
打开后必须再给第二签发人（会签人）的签名与公钥：
- --cosigner-signature/--cosigner-signature-file 是**外部**签名，本工具不会代签；
  会签人对同一份审批内容签名（签名载荷 = 审批记录除两把签名、approval_hash、
  approval_path 外的全部字段），需要先按会签方公钥算出 cosigner_fingerprint；
- 两把公钥指纹必须不同（同一把公钥签两次会被拒）；任一签名验不过都拒绝登记；
- 开关打开后，只有单人签名的既有审批在执行前复核时会被拒（需重新签发）。

execute 的 `--dsn` 决定清理锁的作用域：给了 DSN 走 PG advisory lock（跨机唯一），
不给则退回本机 O_EXCL 文件锁（只在本机互斥，执行记录会标 lock.scope=host）。
"""


def _retention_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dfc-backup", description="备份保留删除与恢复门禁")
    parser.add_argument("--catalog-dir", default=None, help="catalog root（缺省读 DFC_BACKUP_CATALOG_DIR）")
    parser.add_argument("--json", action="store_true", help="输出 JSON（默认也是 JSON）")
    sub = parser.add_subparsers(dest="op", required=True)

    plan = sub.add_parser("retention-plan", help="dry-run：只列出候选与阻断，不删除")
    plan.add_argument("plan_id", nargs="?")
    plan.add_argument("--window-days", type=int, default=30)
    plan.add_argument("--object-root", default=None, help="对象文件的解析基准（staging 目录）")

    approve = sub.add_parser("retention-approve", help="SUPER 签发（绑定 plan hash + catalog 指纹）")
    approve.add_argument("plan_id")
    approve.add_argument("--approver", required=True)
    approve.add_argument("--dsn", default=None)
    approve.add_argument("--note", default="")
    approve.add_argument("--signature", default=None, help="Ed25519 签名（base64）；缺省用 catalog 密钥自签")
    approve.add_argument("--signature-file", default=None, help="从文件读签名（base64 文本或裸字节）")
    approve.add_argument("--key-version", default="approval-1", help="签发密钥版本：catalog keys/<ver>.key|.pub")
    approve.add_argument("--approved-at", default=None, help="外部签名时固定审批时间（ISO8601），使签名载荷可复现")
    approve.add_argument(
        "--require-dual-signature",
        action="store_true",
        help="双人签名（可选加固，等价 DFC_RETENTION_DUAL_SIGNATURE=1）：必须另给 --cosigner-signature",
    )
    approve.add_argument(
        "--cosigner-signature", default=None, help="第二签发人 Ed25519 签名（base64），只接受外部签名"
    )
    approve.add_argument(
        "--cosigner-signature-file", default=None, help="从文件读第二签发人签名（base64 文本或裸字节）"
    )
    approve.add_argument(
        "--cosigner-key-version", default="approval-2", help="会签公钥版本：catalog keys/<ver>.pub（须与 --key-version 不同）"
    )

    execute = sub.add_parser("retention-execute", help="独立执行 + 独立复核（四眼）")
    execute.add_argument("plan_id")
    execute.add_argument("--approval-id", required=True)
    execute.add_argument("--executor", required=True)
    execute.add_argument("--reviewer", required=True)
    execute.add_argument("--object-root", default=None)
    execute.add_argument("--dsn", default=None, help="PG DSN：给了才走跨机 advisory lock")

    fence = sub.add_parser("fence", help="恢复前 fence 旧 writer（§6.4 第一步）")
    fence.add_argument("--journal-head", required=True)
    fence.add_argument("--old-pid", type=int, action="append", default=[])
    fence.add_argument("--host-isolated", action="store_true")
    fence.add_argument("--credentials-revoked", action="store_true")
    fence.add_argument("--broker-writes-blocked", action="store_true")
    fence.add_argument("--authorized-by", required=True)
    fence.add_argument("--note", default="")

    reopen = sub.add_parser("reopen", help="恢复后重开 HEAD（要求 journal head 未变）")
    reopen.add_argument("fence_id")
    reopen.add_argument("--journal-head", required=True)
    reopen.add_argument("--authorized-by", required=True)
    for _sub in (plan, approve, execute, fence, reopen):
        _sub.add_argument("--catalog-dir", default=argparse.SUPPRESS)
    return parser


def _read_signature_file(path: Path) -> str:
    """读签名文件：base64 文本原样返回，裸二进制转成 base64（统一给服务层验签）。"""
    raw = path.read_bytes()
    text = raw.decode("ascii", errors="ignore").strip()
    try:
        base64.b64decode(text, validate=True)
    except Exception:  # noqa: BLE001 - 不是 base64 就按裸签名字节处理
        return base64.b64encode(raw).decode("ascii")
    return text


def retention_main(argv: Sequence[str]) -> int:
    from dfc.services.system import backup_retention as retention

    # 允许 `dfc-backup retention plan|approve|execute` 这种自然写法
    args = list(argv)
    if args and args[0] == "retention":
        args = args[1:]
        mapping = {
            "plan": "retention-plan",
            "approve": "retention-approve",
            "execute": "retention-execute",
        }
        if args and args[0] in mapping:
            args[0] = mapping[args[0]]
    parser = _retention_parser()
    ns = parser.parse_args(args)
    # 卷隔离守卫的可审计结果；只有 retention-execute 会填它
    volume_guard: dict[str, Any] | None = None
    try:
        catalog = retention.open_or_raise(ns.catalog_dir)
        if ns.op == "retention-plan":
            result = retention.plan(
                catalog,
                window_days=ns.window_days,
                object_root=Path(ns.object_root) if ns.object_root else None,
            )
        elif ns.op == "retention-approve":
            dsn = ns.dsn
            if not dsn:
                try:
                    dsn = config.require_dsn()
                except Exception as exc:  # noqa: BLE001
                    raise retention.RetentionError(f"没有 DSN，无法核 SUPER 签发：{exc}") from exc
            superuser = retention.superuser_check(dsn)
            signature = ns.signature
            if ns.signature_file:
                signature = _read_signature_file(Path(ns.signature_file))
            cosigner_signature = ns.cosigner_signature
            if ns.cosigner_signature_file:
                cosigner_signature = _read_signature_file(Path(ns.cosigner_signature_file))
            approved_at = retention._parse(ns.approved_at) if ns.approved_at else None
            result = retention.approve(
                catalog,
                ns.plan_id,
                approver=ns.approver,
                superuser=superuser,
                note=ns.note,
                signature=signature,
                key_version=ns.key_version,
                cosigner_signature=cosigner_signature,
                cosigner_key_version=ns.cosigner_key_version,
                require_dual_signature=True if ns.require_dual_signature else None,
                dsn=dsn,
                approved_at=approved_at,
            )
        elif ns.op == "retention-execute":
            object_root = Path(ns.object_root) if ns.object_root else None
            # 卷隔离守卫（差异台账 §3.4 第 22 条）：删除不可逆，配置不成立就不该开始。
            # catalog 与对象根都查；PGDATA 探不到只告警放行，同卷未旁路则拒绝执行。
            volume_guard = {
                "catalog": backup_paths.catalog_volume_check(catalog.root),
                "object_root": (
                    backup_paths.catalog_volume_check(object_root)
                    if object_root is not None
                    else {
                        "checked": False,
                        "reason": "unconfigured",
                        "same_volume": None,
                        "bypassed": False,
                    }
                ),
            }
            if any(bool(v.get("bypassed")) for v in volume_guard.values()):
                log.warning(
                    "retention execute 走了同卷旁路，需要在执行记录里能查到：%s",
                    json.dumps(volume_guard, ensure_ascii=False, default=str),
                )
            dsn = ns.dsn
            if not dsn:
                try:
                    dsn = config.require_dsn()
                except Exception:  # noqa: BLE001 - 没有 DSN 时退回本机文件锁
                    dsn = None
                    print(
                        "警告：没有 DSN，catalog 清理锁退回本机 O_EXCL 文件锁（只有本机互斥）",
                        file=sys.stderr,
                    )
            result = retention.execute(
                catalog,
                ns.plan_id,
                approval_id=ns.approval_id,
                executor=ns.executor,
                reviewer=ns.reviewer,
                object_root=object_root,
                dsn=dsn,
            )
        elif ns.op == "fence":
            result = retention.fence(
                catalog,
                journal_head_path=Path(ns.journal_head),
                old_pids=ns.old_pid,
                host_isolated=ns.host_isolated,
                credentials_revoked=ns.credentials_revoked,
                broker_writes_blocked=ns.broker_writes_blocked,
                authorized_by=ns.authorized_by,
                note=ns.note,
            )
        else:
            result = retention.reopen(
                catalog,
                ns.fence_id,
                journal_head_path=Path(ns.journal_head),
                authorized_by=ns.authorized_by,
            )
    except (retention.RetentionError, backup_catalog.CatalogError, backup_paths.BackupPathError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    except ApiError as exc:
        # 闭集错误统一按「配置/请求不成立」收敛为 2；以前这里读 `exc.code`（ApiError
        # 没有这个属性），真走到这条分支就是 NameError，白丢掉一行可读错误。
        print(
            json.dumps(
                {"ok": False, "err": exc.err, "message": exc.message},
                ensure_ascii=False,
                default=str,
            ),
            file=sys.stderr,
        )
        return common.EXIT_CONFIG
    print(
        json.dumps(
            {"ok": True, "result": result, "volume_guard": volume_guard},
            ensure_ascii=False,
            default=str,
        )
    )
    return 0


# --------------------------------------------------------------------------- #
# 定时调度：计划**定义**与到点**守护**（部署与运维 §6.1:483-485、§9.43）
#
# 这一组命令只做两件事：产出计划定义、做一次到点判定与执行。它们**不**调用
# `schtasks`、**不**注册任务、**不**改任务计划库——注册是部署方在授权窗口内的动作
# （§6.1:483「由部署方预登记」），代码只负责把「该注册成什么」写对。
# 月度完整演练同样只出清单：`--drill` 绝不被计划任务自动附带（§6.1:485）。
# --------------------------------------------------------------------------- #
def _schedule_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-backup schedule",
        description="生成 Windows 任务计划定义（XML）；不注册、不调用 schtasks",
    )
    parser.add_argument(
        "--task",
        choices=list(backup_schedule.TASKS),
        action="append",
        dest="tasks",
        default=None,
        help="只生成指定任务（可重复；缺省 backup 与 retention 都生成）",
    )
    parser.add_argument("--python", default=None, help="备份环境里固定解释器的绝对路径")
    parser.add_argument(
        "--env-file",
        default=backup_schedule.DEFAULT_ENV_FILE,
        help="受限备份环境的 env 文件（秘密只在它里面，不进 argv/XML）",
    )
    parser.add_argument("--repo", default=None, help="冻结发行包根目录（缺省从解释器推断）")
    parser.add_argument("--launcher", default=None, help="run_with_env.py 绝对路径（缺省取 repo 内）")
    parser.add_argument("--user", default=backup_schedule.DEFAULT_USER, help=r"运行任务的受限 OS 主体，如 DFC\dfc-backup")
    parser.add_argument(
        "--logon-type",
        choices=list(backup_schedule.LOGON_TYPES),
        default="Password",
        help="LogonType（Password 需要主体口令，口令不进 XML）",
    )
    parser.add_argument("--receipt-dir", default=None, help="回执目录（缺省 <repo>/data/backup/receipts）")
    parser.add_argument("--backup-at", default=backup_schedule.DEFAULT_DAILY_AT, help="备份到点时刻（UTC，HH:MM）")
    parser.add_argument("--retention-at", default=backup_schedule.DEFAULT_RETENTION_AT, help="保留核验到点时刻（UTC，HH:MM）")
    parser.add_argument("--print", action="store_true", dest="print_xml", help="把 XML 打到标准输出")
    parser.add_argument("--out", default=None, help="落盘路径：.xml 为单文件，其它为目录")
    return parser


def schedule_main(argv: Sequence[str]) -> int:
    parser = _schedule_parser()
    ns = parser.parse_args(list(argv))
    if not ns.print_xml and not ns.out:
        print(
            json.dumps(
                {
                    "ok": False,
                    "error": "必须给 --print 或 --out：本命令只产出计划定义，不注册任务"
                    "（注册由部署方在授权窗口内执行，§6.1:483）",
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return common.EXIT_CONFIG
    try:
        python = Path(ns.python).expanduser() if ns.python else Path(sys.executable)
        repo = Path(ns.repo).expanduser() if ns.repo else None
        receipt_dir = (
            Path(ns.receipt_dir).expanduser()
            if ns.receipt_dir
            else (repo or backup_schedule._default_repo(python)) / "data" / "backup" / "receipts"
        )
        specs = backup_schedule.build_schedules(
            list(ns.tasks or backup_schedule.TASKS),
            python=python,
            env_file=Path(ns.env_file).expanduser(),
            repo=repo,
            launcher=Path(ns.launcher).expanduser() if ns.launcher else None,
            user=ns.user,
            logon_type=ns.logon_type,
            receipt_dir=receipt_dir,
            backup_at=ns.backup_at,
            retention_at=ns.retention_at,
        )
        if ns.print_xml:
            for index, spec in enumerate(specs):
                if index:
                    sys.stdout.write("\n")
                sys.stdout.write(spec.xml())
        if ns.out:
            for path in backup_schedule.write_task_files(specs, Path(ns.out).expanduser()):
                print(f"已写出计划定义：{path}", file=sys.stderr)
    except backup_schedule.ScheduleError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    return common.EXIT_OK


def _guardian_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-backup guardian",
        description="计划任务每分钟触发的守护：一次到点判定 + 一次执行（幂等）",
    )
    parser.add_argument("--task", choices=list(backup_schedule.TASKS), default=backup_schedule.TASK_BACKUP)
    parser.add_argument("--receipt-dir", required=True, help="回执目录（同一 due 点只跑一次的证据）")
    parser.add_argument("--policy", choices=list(backup_schedule.POLICIES), default=backup_schedule.POLICY_DAILY)
    parser.add_argument("--at", default=None, help="日粒度到点时刻（UTC，HH:MM）")
    parser.add_argument("--interval-minutes", type=int, default=15, help="interval 粒度（分钟）")
    parser.add_argument(
        "--max-lateness-minutes",
        type=float,
        default=180.0,
        help="超过该延迟记 missed（不堆积补跑，§6.1:483「有界对账」）",
    )
    parser.add_argument("--dry-run", action="store_true", help="只判定不执行、不写回执")
    parser.add_argument("--note", default="")
    parser.add_argument("--catalog-dir", default=None, help="catalog root（缺省读 DFC_BACKUP_CATALOG_DIR）")
    parser.add_argument("--window-days", type=int, default=backup_schedule.DEFAULT_WINDOW_DAYS)
    parser.add_argument("--object-root", default=None, help="retention 对象解析基准（只读）")
    parser.add_argument("--reminder-dir", default=None, help="retention 提醒落盘目录（缺省 <receipt-dir>/retention）")
    # 仅 backup 任务需要的执行参数；retention 任务不会用到，也不会连库。
    parser.add_argument("--dsn", default=None)
    parser.add_argument("--staging-dir", default=None)
    parser.add_argument("--pq-bin", default=None)
    parser.add_argument("--retention-days", type=int, default=None)
    parser.add_argument("--node-id", default=None)
    parser.add_argument("--json", action="store_true", help="输出 JSON（默认也是 JSON）")
    return parser


def _scheduled_runner(ns: argparse.Namespace):
    """把一次到点判定变成一次真实备份（只在 backup 任务、非 dry-run 时构造）。

    `run_key` 用 due key：即便回执文件丢了，台账的唯一索引也保证同一 due 点只落一次，
    这是「同 due 点只跑一次」的第二道闸（第一道是回执的 O_EXCL）。
    """
    from dfc.services.system import backup_catalog as _catalog

    dsn = common.resolve_dsn(ns)
    staging = Path(ns.staging_dir).expanduser() if ns.staging_dir else config.DATA_DIR / "backup"
    pq_bin = resolve_pq_bin(ns.pq_bin)
    catalog_dir = ns.catalog_dir or _catalog.configured_dir()

    async def runner(due: backup_schedule.DuePoint) -> dict[str, Any]:
        catalog = _catalog.open_catalog(catalog_dir)
        db = await common.open_database(dsn, role="backup")
        try:
            return await run_backup(
                db,
                kind="full",
                staging=staging,
                pq_bin=pq_bin,
                dsn=dsn,
                owner=ns.node_id or common.instance_id("backup-sched"),
                retention_days=int(ns.retention_days if ns.retention_days is not None else 30),
                run_key=due.key,
                catalog=catalog,
            )
        finally:
            await db.close()

    return runner


def guardian_main(argv: Sequence[str]) -> int:
    parser = _guardian_parser()
    ns = parser.parse_args(list(argv))
    common.configure_event_loop()
    try:
        if ns.task == backup_schedule.TASK_RETENTION:
            result = asyncio.run(
                backup_schedule.run_retention_guardian(
                    receipt_dir=Path(ns.receipt_dir).expanduser(),
                    catalog_dir=ns.catalog_dir,
                    reminder_dir=Path(ns.reminder_dir).expanduser() if ns.reminder_dir else None,
                    window_days=ns.window_days,
                    object_root=Path(ns.object_root).expanduser() if ns.object_root else None,
                    dry_run=ns.dry_run,
                    max_lateness_minutes=ns.max_lateness_minutes,
                    policy=ns.policy if ns.policy != backup_schedule.POLICY_DAILY else backup_schedule.POLICY_DAILY,
                    at=ns.at or backup_schedule.DEFAULT_RETENTION_AT,
                    interval_minutes=ns.interval_minutes,
                    note=ns.note,
                )
            )
        else:
            runner = None if ns.dry_run else _scheduled_runner(ns)
            result = asyncio.run(
                backup_schedule.run_backup_guardian(
                    receipt_dir=Path(ns.receipt_dir).expanduser(),
                    runner=runner,
                    dry_run=ns.dry_run,
                    max_lateness_minutes=ns.max_lateness_minutes,
                    policy=ns.policy,
                    at=ns.at or backup_schedule.DEFAULT_DAILY_AT,
                    interval_minutes=ns.interval_minutes,
                    note=ns.note,
                )
            )
    except backup_schedule.GuardianError as exc:
        print(
            json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr
        )
        return common.EXIT_CONFIG
    except config.ConfigError as exc:
        print(f"配置错误：{exc}", file=sys.stderr)
        return common.EXIT_CONFIG
    except BackupToolMissing as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    except backup_paths.BackupPathError as exc:
        # 到点备份同样受卷隔离守卫约束：配置不成立按配置错误退出，不重试也不打栈。
        print(json.dumps({"ok": False, "err": exc.err, "error": exc.message}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    print(json.dumps(result.as_dict(), ensure_ascii=False, default=str))
    log.info(
        "guardian task=%s decision=%s exit=%s due=%s",
        result.task,
        result.decision,
        result.exit_code,
        result.due.key,
    )
    return result.exit_code


def _drill_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-backup drill",
        description=(
            "隔离库恢复演练。默认什么也不做：--plan 出月度清单，--dry-run 打印六步计划，"
            "真执行必须带 --authorized（逐次授权 §6.4）"
        ),
    )
    parser.add_argument(
        "--plan",
        action="store_true",
        help="产出月度演练清单（取回产物 / 人工决策 / 业务切换；不连库）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="打印六步演练计划（不连库、不建库、不写证据）",
    )
    parser.add_argument(
        "--authorized",
        action="store_true",
        help="已获得本次演练的人工授权：对最近一次成功备份做真恢复（§6.4）",
    )
    parser.add_argument("--catalog-dir", default=None, help="catalog root（缺省读 DFC_BACKUP_CATALOG_DIR）")
    parser.add_argument("--target-db", default="", help="隔离演练库名（清单里写它，密码/DSN 不进清单）")
    parser.add_argument("--operator", default="", help="演练负责人（真执行时记进 approved_by）")
    parser.add_argument("--restore-root", default="", help="产物取回根目录")
    parser.add_argument("--source-db", default="", help="源库标识（清单标注；dry-run 不连库时需显式给）")
    parser.add_argument("--last-drill-at", default=None, help="上次完整演练时刻（ISO8601，用于逾期判定）")
    parser.add_argument("--drill-db", default="", help="隔离库名（缺省 <源库>_drill_<UTC 时间戳>）")
    parser.add_argument(
        "--artifact",
        default="",
        help="直接指定产物路径（缺省由 --staging-dir + 运行行的 artifact_ref 拼）",
    )
    parser.add_argument("--staging-dir", default="", help="产物所在目录（真执行必需，不去猜）")
    parser.add_argument("--run-id", default="", help="要演练的备份运行 id（缺省取最近一次成功备份）")
    parser.add_argument("--pq-bin", default=None, help="PostgreSQL bin 目录（缺省按 --pq-bin / DFC_PG_BIN / PATH）")
    parser.add_argument("--out", default=None, help="落盘目录或 .md/.json 路径（只对 --plan 生效）")
    parser.add_argument("--json", action="store_true", help="打印 JSON 而不是 Markdown")
    common.add_dsn_args(parser)
    return parser


DRILL_AUTH_HINT = (
    "演练的执行需逐次授权（§6.4）：加 --authorized 才做真恢复；"
    "只看计划用 --dry-run，月度演练清单用 --plan"
)


def _drill_offline_source(ns: argparse.Namespace) -> tuple[str, str]:
    """离线推出 `(源库名, host:port)`：只解析 `--dsn` 字符串，不建立任何连接。"""
    raw = str(getattr(ns, "dsn", "") or "").strip()
    if not raw:
        return str(ns.source_db or ""), ""
    try:
        fields = dsn_fields(raw)
    except Exception:  # noqa: BLE001 - 连接串解析失败不该挡住「只看计划」
        return str(ns.source_db or ""), ""
    return str(ns.source_db or fields.get("dbname") or ""), f"{fields.get('host')}:{fields.get('port')}"


def _drill_plan_only(ns: argparse.Namespace) -> int:
    """`--dry-run`：只打印六步计划。**不连库、不建库、不写证据**。"""
    source_db, endpoint = _drill_offline_source(ns)
    if not source_db:
        print(
            json.dumps(
                {"ok": False, "error": "dry-run 不连库，需要 --source-db（或 --dsn）指明源库名"},
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return common.EXIT_CONFIG
    artifact = str(ns.artifact or "")
    if not artifact and ns.staging_dir:
        artifact = str(Path(ns.staging_dir).expanduser() / "<run 的 artifact_ref>")
    plan = drill_service.build_plan(
        source_db=source_db,
        artifact=artifact,
        drill_db=ns.drill_db or ns.target_db or None,
        staging=ns.staging_dir,
        operator=ns.operator,
        endpoint=endpoint,
    )
    report = asyncio.run(
        drill_service.execute(plan, drill_service.FunctionRunner({}), authorized=False)
    )
    if ns.json:
        print(json.dumps(report, ensure_ascii=False, default=str))
    else:
        sys.stdout.write(drill_service.render_report_markdown(report))
    return common.EXIT_OK


def _drill_execute(ns: argparse.Namespace) -> int:
    """`--authorized`：对一次成功备份做真恢复演练（§6.4 逐次授权）。"""
    try:
        dsn = common.resolve_dsn(ns)
    except config.ConfigError as exc:
        print(json.dumps({"ok": False, "error": f"没有 DSN：{exc}"}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    if not ns.staging_dir:
        print(
            json.dumps(
                {"ok": False, "error": "真执行需要 --staging-dir：产物目录必须显式给，不去猜"},
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return common.EXIT_CONFIG
    try:
        pq_bin = resolve_pq_bin(ns.pq_bin)
    except (BackupToolMissing, OSError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG

    async def _run() -> dict[str, Any]:
        db = await common.open_database(dsn, role=LEASE_ROLE)
        try:
            run: dict[str, Any] | None
            if ns.run_id:
                page = await ledger.list_runs(db, limit=200, state="succeeded")
                run = next(
                    (
                        row
                        for row in page.get("items") or []
                        if str(row.get("id")) == str(ns.run_id)
                    ),
                    None,
                )
            else:
                run = await ledger.latest_success(db)
            if run is None:
                return {
                    "ok": False,
                    "error": "没有可演练的成功备份（先跑一次成功备份，或核对 --run-id）",
                }
            row = await run_drill(
                db,
                run=run,
                staging=Path(ns.staging_dir).expanduser(),
                pq_bin=pq_bin,
                dsn=dsn,
                owner=common.instance_id(LEASE_ROLE),
                approved_by=ns.operator or None,
            )
            return {"ok": bool(row.get("verified_ok")), "drill": row}
        finally:
            await db.close()

    common.configure_event_loop()
    result = asyncio.run(_run())
    if "drill" not in result:
        print(json.dumps(result, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    drill_row = dict(result["drill"])
    if ns.json:
        print(json.dumps(result, ensure_ascii=False, default=str))
    else:
        sys.stdout.write(
            f"演练结论：{'通过' if result['ok'] else '未通过'}\n"
            f"{drill_row.get('verification_detail')}\n"
            f"实测 RTO：{drill_row.get('rto_seconds')}s；隔离库已清理"
            f"；证据目录：{drill_service.default_evidence_dir()}\n"
        )
    return common.EXIT_OK if result["ok"] else EXIT_VERIFY_FAILED


def drill_main(argv: Sequence[str]) -> int:
    parser = _drill_parser()
    ns = parser.parse_args(list(argv))
    if ns.plan:
        try:
            plan = backup_schedule.drill_plan(
                catalog_dir=ns.catalog_dir,
                target_db=ns.target_db,
                operator=ns.operator,
                restore_root=ns.restore_root,
                source_db=ns.source_db,
                last_drill_at=ns.last_drill_at,
            )
        except (backup_schedule.ScheduleError, backup_catalog.CatalogError) as exc:
            print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return common.EXIT_CONFIG
        if ns.out:
            written = backup_schedule.write_drill_plan(plan, Path(ns.out).expanduser())
            for path in written:
                print(f"已写出演练清单：{path}", file=sys.stderr)
            print(json.dumps({"ok": True, "files": [str(p) for p in written]}, ensure_ascii=False))
            return common.EXIT_OK
        if ns.json:
            print(json.dumps(plan, ensure_ascii=False, default=str))
        else:
            sys.stdout.write(backup_schedule.render_drill_plan(plan))
        return common.EXIT_OK
    if ns.dry_run:
        return _drill_plan_only(ns)
    if not ns.authorized:
        print(json.dumps({"ok": False, "error": DRILL_AUTH_HINT}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    return _drill_execute(ns)

# --------------------------------------------------------------------------- #
# K3：完整保护对象集检查子命令（只读，不造「不完整的一代」）
# --------------------------------------------------------------------------- #
PROTECTION_HELP = """按设计 §6.1 的六类对象检查「这一次备份到底保护了什么」：

  dfc-backup protection [--dsn DSN] [--json] [--requirements]

状态取值（逐类打印，缺口不会被静默跳过）：

  collected     已收集到条目（files/bytes 有数）
  empty         该类在本部署确实没有对象（已覆盖）
  partial       密钥材料：密文副本已登记，密钥本体不导出（如实标注，不算完整覆盖）
  unconfigured  没配根目录环境变量（缺口）
  error         配了但读不到 / 密钥环缺 key_id（缺口）
  deferred      pg_database：由 pg_dump 产物在同一代里登记

根目录环境变量：DFC_BACKUP_PAYLOAD_DIR / DFC_BACKUP_PACKAGE_DIR /
DFC_BACKUP_FILE_DIR / DFC_BACKUP_CONFIG_DIR。有缺口时退出码 6。

真正的登记发生在 `dfc-backup --once --protection`（同一代里包含全部类别）；
本子命令只是部署前的检查入口，不会自己造一代缺类的 catalog 出来。
"""


def _protection_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-backup protection",
        description="完整保护对象集检查（只读：不写 staging、不登记 catalog）",
    )
    common.add_dsn_args(parser)
    parser.add_argument("--json", action="store_true", help="输出 JSON 而不是文本")
    parser.add_argument(
        "--requirements",
        action="store_true",
        help="只打印每类对象的要求与当前根目录配置（不连库）",
    )
    return parser


def _render_protection(report: dict[str, Any]) -> str:
    roots = report.get("roots") or {}
    lines = ["完整保护对象集检查（设计 §6.1 六类）", ""]
    for cat in report["categories"]:
        root = roots.get(cat["category"]) or "-"
        lines.append(
            f"- {cat['category']:<12} {cat['status']:<13} "
            f"files={cat['files']:<4} bytes={cat['bytes']:<12} root={root}"
        )
        lines.append(f"  {cat['detail']}")
    lines.append("")
    if report["gaps"]:
        lines.append(f"缺口 {len(report['gaps'])} 类：{', '.join(report['gaps'])}")
        lines.append("带缺口时不允许推进到 usable（部署与运维 §6.1）。")
    else:
        lines.append(
            "六类均已覆盖；secret 类为 partial —— 密钥本体仍需 operator 另行保管（docstring 未做到项 1）。"
        )
    return "\n".join(lines) + "\n"


async def _protection_async(ns: argparse.Namespace) -> dict[str, Any]:
    dsn = common.resolve_dsn(ns)
    db = await common.open_database(dsn, role=LEASE_ROLE)
    try:
        return await protection_plan(db)
    finally:
        await db.close()


def protection_main(argv: Sequence[str]) -> int:
    ns = _protection_parser().parse_args(list(argv))
    if ns.requirements:
        print(PROTECTION_HELP)
        for cat in PROTECTION_CATEGORIES:
            env = cat.root_env or "（不由目录驱动）"
            raw = os.environ.get(cat.root_env, "").strip() if cat.root_env else ""
            print(f"- {cat.key:<12} kind={cat.kind:<8} {env} = {raw or '（未配置）'}")
        return common.EXIT_OK
    common.configure_event_loop()
    try:
        report = asyncio.run(_protection_async(ns))
    except config.ConfigError as exc:
        print(f"配置错误：{exc}", file=sys.stderr)
        return common.EXIT_CONFIG
    except psycopg.Error as exc:
        print(f"数据库错误：{exc}", file=sys.stderr)
        return common.EXIT_DB
    except BackupFailure as exc:
        print(
            json.dumps({"ok": False, "error": exc.code, "detail": exc.detail}, ensure_ascii=False),
            file=sys.stderr,
        )
        return EXIT_VERIFY_FAILED
    if ns.json:
        print(json.dumps({"ok": not report["gaps"], **report}, ensure_ascii=False, default=str))
    else:
        sys.stdout.write(_render_protection(report))
    return common.EXIT_OK if not report["gaps"] else EXIT_VERIFY_FAILED


def main(argv: Sequence[str] | None = None) -> int:
    args = list(argv if argv is not None else sys.argv[1:])
    if args and args[0] in {"retention", "fence", "reopen"}:
        return retention_main(args)
    if args and args[0] == "schedule":
        return schedule_main(args[1:])
    if args and args[0] == "guardian":
        return guardian_main(args[1:])
    if args and args[0] == "drill":
        return drill_main(args[1:])
    if args and args[0] == "protection":
        return protection_main(args[1:])
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        extra_handlers=(
            (common.LeaseHeldError, common.EXIT_LEASE),
            (BackupToolMissing, common.EXIT_CONFIG),
            (backup_paths.BackupPathError, common.EXIT_CONFIG),
            (BackupRunFailed, EXIT_BACKUP_FAILED),
            (BackupVerifyFailed, EXIT_VERIFY_FAILED),
        ),
        role="backup",
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())