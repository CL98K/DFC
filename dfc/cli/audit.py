"""`python -m dfc.cli.audit`：审计/删除日志故障域的**只追加取证副本**与**只读校验**。

设计判据（`docs/design/部署与运维.md` §6.2、`docs/impl/文档与实现差异.md:47/:102`）：
独立追加服务还欠「独立主机/独立凭据」那一步，本命令只交付两件能落地的能力，
并在输出里把它们各自的证据边界说清楚：

- `export`：把日志目录里已确认的记录与**链头**追加写到一个独立目录（WORM 风格：
  记录只 `O_APPEND`、`source.json`/`keys/*.pub` 只创建不覆盖、`heads.log` 每次
  导出只追加一行）。主库或日志目录不可用时，运维只凭这个目录取证。
- `verify`：从磁盘重算整条 hash 链（逐条 `record_hash` 重算 + Ed25519 验签 +
  游标/前序 hash 连续性），再把链头与 PG 的 CAS 行
  （`dfc_workspace_deletion_outbox.journal_sequence/journal_hash/journal_ref`、
  墓碑 `recovery_journal_*`）比对。**只读**：不 append、不自愈 head、不隔离。

命令示例（`DFC_JOURNAL_DIR`/`DFC_JOURNAL_KEY`/`DFC_JOURNAL_EXPORT_DIR` 已配置）：

    python -m dfc.cli.audit export
    python -m dfc.cli.audit export --journal-dir D:/dfc/journal --export-dir E:/dfc-worm
    python -m dfc.cli.audit verify --head
    python -m dfc.cli.audit verify --head --offline        # 主库不可用时只凭导出文件
    python -m dfc.cli.audit verify --records --export-dir E:/dfc-worm

退出码：`0` 通过；`2` 配置缺失/非法（未配目录、导出与日志同目录、缺密钥）；
`3` 主库不可达（仍打印导出文件的结论；加 `--offline` 可显式只走导出路径）；
`6` 证据完整性失败（断链、验签失败、被篡改、缺文件、与 PG 不一致、覆盖缺口）。
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path
from typing import Any, Callable, Sequence

from dfc import config
from dfc.cli import common
from dfc.services import audit_fault_domain as fault
from dfc.services.security import credential_files
from dfc.services.workspace import journal_service
from dfc.store.pg import Database

SERVICE = "dfc-audit"

#: 证据完整性失败的退出码：与「配置错 2」「DB 不可达 3」分开，便于告警分流。
EXIT_EVIDENCE = 6

#: 建库工厂：默认真连 PG；测试注入一个抛 `psycopg.OperationalError` 的工厂来
#: 模拟「主库不可用」而不用真的制造一次网络故障。
DbFactory = Callable[[str], Any]


# --------------------------------------------------------------------------- #
# 参数
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dfc-audit",
        description="审计/删除日志的独立故障域取证副本与只读校验（设计 §6.2）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    export = sub.add_parser(
        "export",
        help="把日志记录与链头追加到独立目录（WORM：只追加、不覆盖）",
        description="按磁盘顺序把日志目录里尚未导出的记录与当前链头追加到取证目录。",
    )
    export.add_argument("--journal-dir", default="", help=f"日志目录；缺省读 DFC_JOURNAL_DIR")
    export.add_argument("--export-dir", default="", help="取证目录；缺省读 DFC_JOURNAL_EXPORT_DIR")

    verify = sub.add_parser(
        "verify",
        help="只读校验：重算 hash 链 + 与 PG CAS 行比对",
        description="只读校验链完整性与链头；主库不可用时可用 --offline 只凭导出文件给结论。",
    )
    verify.add_argument(
        "--head",
        action="store_true",
        help="链头级比对（默认）：整链重算 + PG 已确认的最大游标/链头 hash 是否被覆盖",
    )
    verify.add_argument(
        "--records",
        action="store_true",
        help="逐事件比对：PG 每条 journal 凭据的 event_id/ref/hash/sequence 是否都在链上",
    )
    verify.add_argument(
        "--offline",
        action="store_true",
        help="只凭本地/导出文件给结论，不连主库（主库不可用时的取证路径）",
    )
    verify.add_argument("--export-dir", default="", help="取证目录；缺省读 DFC_JOURNAL_EXPORT_DIR")
    verify.add_argument("--journal-dir", default="", help="日志目录；缺省读 DFC_JOURNAL_DIR")
    verify.add_argument(
        "--timeout",
        type=float,
        default=5.0,
        metavar="秒",
        help="连主库的超时（默认 5s）；超时即按「主库不可用」处理，不重试",
    )
    common.add_dsn_args(verify)
    return parser


# --------------------------------------------------------------------------- #
# 输出（§2.4：stdout 只放结构化事件）
# --------------------------------------------------------------------------- #
def _emit(event: str, **fields: Any) -> None:
    common.emit(event, **fields)


def _dir(name: str) -> Path | None:
    text = str(name or "").strip()
    return Path(text) if text else None


def _configured_public_key() -> tuple[str | None, bytes | None]:
    """当前配置的验签公钥（导出目录未必带本机公钥时用）。

    私钥能解析就派生公钥；解析不了（未配置/格式错）返回 (None, None)，由导出的
    `keys/<版本>.pub` 兜底——不能把「本机没密钥」当成「链不可信」。
    """
    try:
        service = journal_service.service()
    except (journal_service.JournalUnavailable, config.ConfigError):
        return None, None
    return service.key_version, service.public_key().public_bytes_raw()


# --------------------------------------------------------------------------- #
# verify
# --------------------------------------------------------------------------- #
async def _verify(args: argparse.Namespace, *, db_factory: DbFactory | None) -> int:
    export_dir = _dir(getattr(args, "export_dir", "")) or _dir(config.JOURNAL_EXPORT_DIR)
    journal_dir = _dir(getattr(args, "journal_dir", "")) or _dir(config.JOURNAL_DIR)
    if export_dir is None and journal_dir is None:
        raise fault.ExportUnavailable(
            "既未配置 DFC_JOURNAL_EXPORT_DIR/--export-dir，也未配置 "
            "DFC_JOURNAL_DIR/--journal-dir：没有可校验的证据目录"
        )
    if export_dir is not None and journal_dir is not None:
        try:
            same = export_dir.resolve() == journal_dir.resolve()
        except OSError:
            same = str(export_dir) == str(journal_dir)
        if same:
            raise fault.ExportUnavailable(
                f"导出目录不能与日志目录相同：{export_dir}（那就不是独立副本了）"
            )

    deep = bool(getattr(args, "records", False))
    if export_dir is not None:
        if not export_dir.exists():
            raise fault.EvidenceMissing(f"取证目录不存在：{export_dir}")
        version, public_key = _configured_public_key()
        evidence = await asyncio.to_thread(
            fault.verify_export,
            export_dir,
            current_key_version=version,
            current_public_key=public_key,
        )
    else:
        assert journal_dir is not None
        key = _journal_key(purpose="无法验签日志目录（导出副本可自带公钥）")
        evidence = await fault.verify_journal(
            journal_dir, key, config.JOURNAL_KEY_VERSION
        )

    _emit(
        "audit_verify_chain",
        **evidence.as_dict(),
        deep=deep,
        offline=bool(args.offline),
    )
    if not evidence.ok:
        _emit(
            "audit_verify_conclusion",
            ok=False,
            pg_checked=False,
            source=evidence.source,
            head_sequence=evidence.head_sequence,
            head_record_hash=evidence.head_record_hash,
            conclusion="证据链完整性失败：不能作为审计依据，先隔离并人工对账",
            problems=list(evidence.problems),
        )
        return EXIT_EVIDENCE

    if args.offline:
        _emit(
            "audit_verify_conclusion",
            ok=True,
            pg_checked=False,
            source=evidence.source,
            head_sequence=evidence.head_sequence,
            head_record_hash=evidence.head_record_hash,
            record_count=evidence.record_count,
            conclusion=(
                "仅凭本地/导出文件：链自校验通过（游标连续、前序 hash 相连、逐条验签）；"
                "未与 PG CAS 行比对（--offline），不能据此宣称 PG 侧已确认"
            ),
        )
        return common.EXIT_OK

    try:
        rows = await _pg_rows(args, db_factory=db_factory)
    except Exception as exc:  # noqa: BLE001 - 任何连接失败都走导出证据路径
        _emit(
            "audit_verify_pg_unavailable",
            error=f"{type(exc).__name__}: {exc}",
            source=evidence.source,
            root=evidence.root,
            record_count=evidence.record_count,
            head_sequence=evidence.head_sequence,
            head_record_hash=evidence.head_record_hash,
            problems=list(evidence.problems),
        )
        _emit(
            "audit_verify_conclusion",
            ok=True,
            pg_checked=False,
            source=evidence.source,
            head_sequence=evidence.head_sequence,
            head_record_hash=evidence.head_record_hash,
            record_count=evidence.record_count,
            conclusion=(
                "主库不可用：仅凭本地/导出文件，链自校验通过；未与 PG CAS 行比对。"
                "取证可用，但不得宣称独立故障域已确认"
            ),
        )
        return common.EXIT_DB

    problems = fault.compare_cas(evidence, rows, deep=deep)
    if problems:
        _emit(
            "audit_verify_conclusion",
            ok=False,
            pg_checked=True,
            source=evidence.source,
            head_sequence=evidence.head_sequence,
            head_record_hash=evidence.head_record_hash,
            record_count=evidence.record_count,
            pg_rows=len(rows),
            conclusion="链与 PG CAS 行不一致：以隔离/对账收尾，不得清理或重投",
            problems=problems,
        )
        return EXIT_EVIDENCE

    _emit(
        "audit_verify_conclusion",
        ok=True,
        pg_checked=True,
        source=evidence.source,
        head_sequence=evidence.head_sequence,
        head_record_hash=evidence.head_record_hash,
        record_count=evidence.record_count,
        pg_rows=len(rows),
        conclusion=(
            "链重算通过且与 PG CAS 行无矛盾"
            + ("（逐事件比对）" if deep else "（链头级比对）")
            + "；这仍不是设计 §6.2 的独立故障域确认"
        ),
    )
    return common.EXIT_OK


async def _pg_rows(args: argparse.Namespace, *, db_factory: DbFactory | None) -> list[dict[str, Any]]:
    dsn = common.resolve_dsn(args)
    timeout = float(getattr(args, "timeout", 5.0) or 5.0)
    db = (
        db_factory(dsn)
        if db_factory is not None
        else Database(dsn, name="dfc-audit-verify", min_size=1, max_size=1)
    )
    await db.open(wait=True, timeout=timeout)
    try:
        return await fault.fetch_cas_rows(db)
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# export
# --------------------------------------------------------------------------- #
def _journal_key(*, purpose: str) -> str:
    """按设计 §6.2 解析私钥载体：独立凭据文件优先，内联环境变量仅作废弃兼容。

    `purpose` 用于错误文案（导出/验链各自的后果不同：前者写不出可信副本，后者验不出链）。
    """
    # 以 `config` 的解析结果为准（import 期求值 + 测试可替换模块属性），但把两条载体
    # 统一交给 `credential_files` 判优先级：文件优先、内联只作废弃兼容。
    env = dict(os.environ)
    if (config.JOURNAL_KEY_FILE or "").strip():
        env[credential_files.KEY_FILE_ENV] = config.JOURNAL_KEY_FILE
    if (config.JOURNAL_KEY or "").strip():
        env[credential_files.INLINE_KEY_ENV] = config.JOURNAL_KEY
    try:
        source = credential_files.journal_key_source(env)
    except credential_files.CredentialFileError as exc:
        raise fault.ExportUnavailable(f"DFC_JOURNAL_KEY_FILE 不可用：{exc}（{purpose}）") from exc
    if source is None:
        raise fault.ExportUnavailable(
            f"未配置 DFC_JOURNAL_KEY_FILE 或 DFC_JOURNAL_KEY：{purpose}"
        )
    return source.key_text


async def _export(journal_dir: Path, export_dir: Path) -> dict[str, Any]:
    key = _journal_key(purpose="导出前必须能验签整条链（否则副本只是字节）")
    service = journal_service.service_at(
        journal_dir, key, config.JOURNAL_KEY_VERSION
    )
    records = await service.records()
    public_key = service.public_key().public_bytes_raw()
    return await asyncio.to_thread(
        fault.mirror,
        export_dir,
        records,
        source_root=journal_dir,
        current_key_version=service.key_version,
        current_public_key=public_key,
        journal_keys_dir=journal_dir / journal_service.KEYS_DIR,
    )


def _run_export(args: argparse.Namespace) -> int:
    journal_dir = _dir(getattr(args, "journal_dir", "")) or _dir(config.JOURNAL_DIR)
    export_dir = _dir(getattr(args, "export_dir", "")) or _dir(config.JOURNAL_EXPORT_DIR)
    if journal_dir is None:
        raise fault.ExportUnavailable(
            "未配置 DFC_JOURNAL_DIR/--journal-dir：不知道要导出哪个日志目录"
        )
    if export_dir is None:
        raise fault.ExportUnavailable(
            "未配置 DFC_JOURNAL_EXPORT_DIR/--export-dir：拒绝把取证副本写进日志目录"
        )
    if not journal_dir.exists():
        raise fault.EvidenceMissing(f"日志目录不存在：{journal_dir}")
    result = asyncio.run(_export(journal_dir, export_dir))
    _emit("audit_export", **result)
    _emit(
        "audit_export_conclusion",
        ok=True,
        conclusion=(
            "已把记录与链头追加到独立目录（只追加、不覆盖）；这是取证副本，"
            "不是设计 §6.2 的独立追加服务"
        ),
        **result,
    )
    return common.EXIT_OK


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def main(argv: Sequence[str] | None = None, *, db_factory: DbFactory | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(list(argv if argv is not None else sys.argv[1:]))
    except SystemExit as exc:  # argparse 自己的 0/2
        return int(exc.code or 0)

    common.configure_event_loop()
    try:
        if args.command == "export":
            return _run_export(args)
        if args.command == "verify":
            return asyncio.run(_verify(args, db_factory=db_factory))
        return common.EXIT_CONFIG
    except fault.EvidenceMissing as exc:
        _emit("audit_verify_error", kind="evidence_missing", error=str(exc))
        return EXIT_EVIDENCE
    except fault.EvidenceIntegrityError as exc:
        _emit("audit_verify_error", kind="evidence_integrity", error=str(exc))
        return EXIT_EVIDENCE
    except (fault.ExportUnavailable, journal_service.JournalUnavailable, config.ConfigError) as exc:
        _emit("audit_verify_error", kind="config", error=str(exc))
        return common.EXIT_CONFIG
    except Exception as exc:  # noqa: BLE001 - 未知失败也不能当成功
        _emit("audit_verify_error", kind="unexpected", error=f"{type(exc).__name__}: {exc}")
        return common.EXIT_FAILURE


if __name__ == "__main__":  # pragma: no cover - 进程入口
    raise SystemExit(main())
