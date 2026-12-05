"""`dfc-backup` 进程入口：PG 逻辑备份单主 + 隔离库恢复演练（设计 §10.7、部署与运维 §6）。

**先读这里再读代码 —— 本实现只保护 PostgreSQL，这一点不许含糊。**

设计 §10.7 与部署与运维 §6 的备份范围是「全部保护对象」：PG 基础备份与连续 WAL 链、
源 plan/partition/chunk/payload、状态/草稿/版本/指针/pins、包/算子/FILE/table、配置，
以及**独立的全部所需密钥版本**。本进程只做其中一小块：

* `pg_dump -Fc` 一份**周期性逻辑备份**，落在 `--staging-dir`（默认
  `<BASE_DIR>/data/backup`）；
* 备份台账（`dfc_backup_run`）与隔离恢复演练台账（`dfc_backup_drill`）；
* `--drill` 时**真的**建一个 `<db>_drill_<ts>` 隔离库、`pg_restore -d` 灌进去、
  比对 `dfc_schema_version` 与核心表行数、写台账、再 `DROP DATABASE`。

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
from dfc.services import crypto
from dfc.store import schema as db_schema
from dfc.services.auth import perm
from dfc.services.node import credentials as node_credentials
from dfc.services.system import backup as ledger
from dfc.services.system import backup_catalog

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


def dsn_fields(dsn: str) -> dict[str, str]:
    """拆出 `pg_dump` 需要的连接字段（**不取口令**：口令只走 PGPASSWORD 环境变量）。"""
    data = pg_conninfo.conninfo_to_dict(dsn)
    fields = {
        "host": str(data.get("host") or os.environ.get("PGHOST") or "127.0.0.1"),
        "port": str(data.get("port") or os.environ.get("PGPORT") or "5432"),
        "user": str(data.get("user") or os.environ.get("PGUSER") or ""),
        "dbname": str(data.get("dbname") or ""),
    }
    if not fields["dbname"]:
        raise config.ConfigError("DSN 缺少 dbname，无法定位要备份的库")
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


def _tool_env(password: str) -> dict[str, str]:
    env = dict(os.environ)
    if password:
        env["PGPASSWORD"] = password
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
    catalog: Path | None = None,
) -> dict[str, Any]:
    """执行一次备份：登记 → `pg_dump -Fc` → 算 sha256 → `pg_restore --list` → 结算。

    任何一步失败都落 `failed`（带稳定 error_code），不吞异常也不宣称成功。
    返回台账行（无论成败）。
    """
    fields = dsn_fields(dsn)
    password = dsn_password(dsn)
    env = _tool_env(password)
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

        # 独立 catalog（设计 §6.1）：只有回读校验全通过才推进 HEAD；任一步失败都要让
        # 整次备份落 failed —— 产物存在 != 链可用，不能只报成功而恢复点不可信。
        catalog_evidence: dict[str, Any] | None = None
        if catalog is not None:
            entries: list[dict[str, Any]] = [
                {
                    "kind": "pg_dump",
                    "ref": name,
                    "sha256": checksum,
                    "size_bytes": size,
                }
            ]
            try:
                try:
                    keyring = config.load_keyring()
                except config.ConfigError:
                    keyring = None
                created = catalog.create_generation(entries)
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


async def run_drill(
    db: Any,
    *,
    run: dict[str, Any],
    staging: Path,
    pq_bin: Path,
    dsn: str,
    owner: str,
    approved_by: str | None = None,
) -> dict[str, Any]:
    """对一次成功的备份做**真恢复**验证，返回演练台账行。

    步骤（任何一步失败都落 `verified_ok=false` + `verification_detail`，不宣称通过）：
    1. 建隔离库 `<db>_drill_<ts>`；
    2. `pg_restore -d <隔离库> <产物>`；
    3. 校验 `dfc_schema_version` 最高版本与核心表存在性；
    4. 逐表比对核心表行数与源库（dump 之后源库可能已变动，差异如实记入 detail）；
    5. 校验权限目录完整性（`dfc_perm` 行数 = 角色数 × 33，契约 §9.9.1）；
    6. 抽查一行 `dfc_node` 密文能否用当前密钥环解开（只报 key_id/指纹，不落明文）；
    7. 写 `dfc_backup_drill`（含实测 `rto_seconds`）；
    8. `DROP DATABASE` 隔离库（无论验证成功与否都清理，避免留垃圾库）。
    """
    fields = dsn_fields(dsn)
    password = dsn_password(dsn)
    env = _tool_env(password)
    artifact = staging / str(run.get("artifact_ref") or "")
    planned_at = timeutil.utcnow()
    started_at = timeutil.utcnow()
    clock = time.monotonic()
    drill_db = f"{fields['dbname']}_drill_{started_at.strftime('%Y%m%d%H%M%S')}"
    server_dsn = swap_database(dsn, "postgres")
    restored_tables: int | None = None
    verified = False
    detail = ""
    created = False

    try:
        if not artifact.is_file():
            raise BackupFailure("artifact_missing", f"产物不存在：{artifact}")
        expected_schema = await asyncio.to_thread(_schema_sync, dsn)
        expected_checksum = expected_schema["checksum"] or db_schema.manifest_checksum()
        source_counts = await asyncio.to_thread(_count_rows_sync, dsn, CORE_TABLES)

        await asyncio.to_thread(_create_database_sync, server_dsn, drill_db)
        created = True

        completed = await asyncio.to_thread(
            _run_tool,
            [
                str(_tool(pq_bin, "pg_restore")),
                "--no-password",
                "-d",
                _plain_conninfo(fields, drill_db),
                str(artifact),
            ],
            env=env,
            timeout=TOOL_TIMEOUT_SECONDS,
        )
        stderr = completed.stderr or ""
        if completed.returncode != 0 or "error:" in stderr.lower():
            raise BackupFailure(
                "drill_restore_failed",
                f"pg_restore rc={completed.returncode} {_tail(stderr)}",
            )

        drill_dsn = swap_database(dsn, drill_db)
        drill_counts = await asyncio.to_thread(_count_rows_sync, drill_dsn, CORE_TABLES)
        drill_schema = await asyncio.to_thread(_schema_sync, drill_dsn)
        restored_tables = len(drill_counts)

        problems: list[str] = []
        if drill_schema["checksum"] != expected_checksum:
            problems.append(
                f"schema 摘要不一致：恢复库 {drill_schema['checksum']}，期望 {expected_checksum}"
            )
        diffs = [
            f"{table} 恢复 {drill_counts[table]} / 源 {source_counts[table]}"
            for table in CORE_TABLES
            if drill_counts.get(table) != source_counts.get(table)
        ]
        if diffs:
            problems.append("核心表行数不一致（dump 之后源库可能有写入/删除）：" + "；".join(diffs))

        extra = await asyncio.to_thread(_drill_extra_sync, drill_dsn)
        grants = int(extra.get("grants") or 0)
        roles = int(extra.get("roles") or 0)
        grant_problem = module_grants_problem(grants, roles)
        if grant_problem:
            problems.append(grant_problem)
        cipher = dict(extra.get("cipher") or {})
        ring = dict(extra.get("keyring") or {})
        if cipher.get("ok") is False:
            problems.append(f"dfc_node 密文抽查失败：{cipher.get('reason')}")

        if problems:
            raise BackupFailure("drill_verify_failed", "；".join(problems))
        verified = True
        # 抽查结论进 detail：台账表结构是冻结的，新结论只能走这段文字 + restored_tables
        if cipher.get("checked"):
            cipher_note = (
                f"dfc_node 密文抽查 {cipher.get('node_id')} 的 "
                f"{'/'.join(str(f) for f in cipher.get('fields') or [])} 可用"
                f"密钥 {ring.get('fingerprint') or '-'} 解开（key_id={cipher.get('key_id') or '-'}）"
            )
        else:
            cipher_note = "dfc_node 无带密文的节点，密文可解性未抽查"
        detail = (
            f"隔离库 {drill_db} 恢复成功：{restored_tables} 张核心表行数与源库一致，"
            f"schema 摘要 {str(drill_schema['checksum'])[:12]} 与期望一致，"
            f"dfc_role_module {grants} 行 = {roles} 个角色 × {MODULES_PER_ROLE}，"
            f"{cipher_note}；未覆盖对象存储/异地副本；"
            "密钥本身不在备份里（只记指纹），恢复时需 operator 提供同一把 DFC_SECRET_KEY"
        )
    except BackupFailure as exc:
        verified = False
        detail = f"{exc.code}: {exc.detail}"
    except Exception as exc:  # noqa: BLE001 - 演练失败的每一步都必须留证据
        verified = False
        detail = f"unexpected: {type(exc).__name__}: {exc}"
    finally:
        if created:
            try:
                await asyncio.to_thread(_drop_database_sync, server_dsn, drill_db)
            except Exception as exc:  # noqa: BLE001 - 清理失败要留痕，但不能掩盖验证结论
                detail += f"；DROP DATABASE {drill_db} 失败：{type(exc).__name__}: {exc}"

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
    db = await common.open_database(dsn, role="backup")
    epoch: int | None = None
    backup_row: dict[str, Any] | None = None
    drill_row: dict[str, Any] | None = None
    try:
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
            protects="postgresql-only（不含密钥环/对象存储/异地副本/连续 WAL）",
            rpo_target_seconds=ledger.RPO_TARGET_SECONDS,
            rto_target_seconds=ledger.RTO_TARGET_SECONDS,
            catalog_dir=str(catalog.root) if catalog is not None else None,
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
  dfc-backup retention execute  PLAN_ID --approval-id ID --executor E --reviewer R [--object-root DIR]
  dfc-backup fence   --journal-head PATH --old-pid N [--old-pid N ...] \
                     --host-isolated --credentials-revoked --broker-writes-blocked --authorized-by NAME
  dfc-backup reopen  FENCE_ID --journal-head PATH --authorized-by NAME

SUPER 签发由 `--dsn`（缺省取 DFC_DB_DSN）现场查询 pg_roles.rolsuper 得出，
查不到或不具 SUPER 一律拒绝；执行者/复核者必须与签发者互不相同。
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

    execute = sub.add_parser("retention-execute", help="独立执行 + 独立复核（四眼）")
    execute.add_argument("plan_id")
    execute.add_argument("--approval-id", required=True)
    execute.add_argument("--executor", required=True)
    execute.add_argument("--reviewer", required=True)
    execute.add_argument("--object-root", default=None)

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
            result = retention.approve(
                catalog, ns.plan_id, approver=ns.approver, superuser=superuser, note=ns.note
            )
        elif ns.op == "retention-execute":
            result = retention.execute(
                catalog,
                ns.plan_id,
                approval_id=ns.approval_id,
                executor=ns.executor,
                reviewer=ns.reviewer,
                object_root=Path(ns.object_root) if ns.object_root else None,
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
    except (retention.RetentionError, backup_catalog.CatalogError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return common.EXIT_CONFIG
    except ApiError as exc:
        print(
            json.dumps({"ok": False, "code": exc.code, "message": exc.message}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 2
    print(json.dumps({"ok": True, "result": result}, ensure_ascii=False, default=str))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = list(argv if argv is not None else sys.argv[1:])
    if args and args[0] in {"retention", "fence", "reopen"}:
        return retention_main(args)
    return common.launch(
        service=SERVICE,
        build_parser=build_parser,
        service_main=_serve,
        argv=argv,
        extra_handlers=(
            (common.LeaseHeldError, common.EXIT_LEASE),
            (BackupToolMissing, common.EXIT_CONFIG),
            (BackupRunFailed, EXIT_BACKUP_FAILED),
            (BackupVerifyFailed, EXIT_VERIFY_FAILED),
        ),
        role="backup",
    )


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())