"""审计/删除日志的独立故障域：取证副本（WORM）与只读校验的最小验证。

覆盖任务的四条验收（`docs/impl/文档与实现差异.md:47/:102` 的残余项）：

1. 链完好：导出副本重算链 + 只追加链头账自校验通过；
2. 篡改一条被检出：只改一个字节/字段就无法通过 `record_hash` 重算，且拒绝在其后追加；
3. 缺文件报错：删掉记录或链头文件必须报 `EvidenceMissing`，不能读成「0 条一切正常」；
4. 主库不可用：`verify --head` 只凭导出文件仍给出链头结论（退出码 3 区分主库故障）。

用假 DB 工厂模拟「主库连不上」——不制造真实网络故障，也不依赖测试库。
"""

from __future__ import annotations

import json

import psycopg
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import support
from dfc.cli import audit as audit_cli
from dfc.cli import common as cli_common
from dfc.common import jsonx
from dfc.services import audit_fault_domain as fault
from dfc.services.workspace import journal_service

PRIVATE = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(support.JOURNAL_TEST_KEY))


def _record(number: int) -> dict:
    return {
        "event_type": "workspace.deletion.completed",
        "event_id": f"evt-{number}",
        "workspace_id": f"ws-{number}",
        "operation_id": f"op-{number}",
        "workspace_revision": number,
        "requested_at": "2026-01-01T00:00:00+08:00",
        "requested_by": "admin",
        "request_hash": f"{number:064d}",
        "audit_snapshot": {"n": number},
    }


def _seed_journal(root) -> journal_service.JournalService:
    """在 `root` 里写一条真实的 2 记录链（走 JournalService 的 append 路径）。"""

    async def scenario():
        service = journal_service.JournalService(root, PRIVATE, "k1")
        await service.append(_record(1))
        await service.append(_record(2))
        return service

    return support.run(scenario)


def _export(tmp_path) -> tuple[object, object]:
    journal_dir = tmp_path / "journal"
    export_dir = tmp_path / "worm-export"
    _seed_journal(journal_dir)
    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        code = audit_cli.main(["export", "--export-dir", str(export_dir)])
    assert code == cli_common.EXIT_OK
    return journal_dir, export_dir


def _events(capsys) -> list[dict]:
    captured = capsys.readouterr().out
    return [json.loads(line) for line in captured.splitlines() if line.strip()]


def test_export_is_worm_and_chain_verifies(tmp_path):
    journal_dir, export_dir = _export(tmp_path)
    records_path = export_dir / fault.RECORDS_NAME
    heads_path = export_dir / fault.HEADS_NAME
    assert records_path.exists() and heads_path.exists()
    assert len(records_path.read_bytes().splitlines()) == 2
    assert len(heads_path.read_bytes().splitlines()) == 1
    # 公钥留档：没有它，另一台机器上验不了签，副本就不是证据。
    assert (export_dir / fault.KEYS_DIR / "k1.pub").exists()
    assert json.loads((export_dir / fault.SOURCE_NAME).read_bytes())["source_dir"] == str(
        journal_dir
    )

    evidence = fault.verify_export(
        export_dir,
        current_key_version="k1",
        current_public_key=PRIVATE.public_key().public_bytes_raw(),
    )
    assert evidence.ok, evidence.problems
    assert evidence.record_count == 2
    assert evidence.head_sequence == 2
    assert evidence.head_entries == 1

    # 再导出一次：记录不重复（只追加缺的那些），链头账多一行（仍是只追加）。
    with support.journal_settings(journal_dir, key=support.JOURNAL_TEST_KEY):
        code = audit_cli.main(["export", "--export-dir", str(export_dir)])
    assert code == cli_common.EXIT_OK
    assert len(records_path.read_bytes().splitlines()) == 2
    assert len(heads_path.read_bytes().splitlines()) == 2
    again = fault.verify_export(
        export_dir,
        current_key_version="k1",
        current_public_key=PRIVATE.public_key().public_bytes_raw(),
    )
    assert again.ok, again.problems

    # 只读校验的 CLI 入口：--offline 只凭导出文件给结论。
    code = audit_cli.main(["verify", "--head", "--offline", "--export-dir", str(export_dir)])
    assert code == cli_common.EXIT_OK


def test_tampered_record_is_detected_and_writes_refused(tmp_path):
    journal_dir, export_dir = _export(tmp_path)
    records_path = export_dir / fault.RECORDS_NAME
    lines = records_path.read_bytes().splitlines()
    tampered = json.loads(lines[1])
    tampered["workspace_id"] = "ws-evil"
    lines[1] = jsonx.canonical_bytes(tampered)
    records_path.write_bytes(b"\n".join(lines) + b"\n")

    evidence = fault.verify_export(export_dir)
    assert not evidence.ok
    assert any("evt-2" in item and "record_hash" in item for item in evidence.problems), (
        evidence.problems
    )

    # 取证副本一旦被改过，就不允许再往后追加（否则等于替攻击者补链）。
    with pytest.raises(fault.EvidenceIntegrityError):
        fault.mirror(
            export_dir,
            [json.loads(line) for line in JOURNAL_LINES(journal_dir)],
            source_root=journal_dir,
            current_key_version="k1",
            current_public_key=PRIVATE.public_key().public_bytes_raw(),
        )

    code = audit_cli.main(["verify", "--head", "--offline", "--export-dir", str(export_dir)])
    assert code == audit_cli.EXIT_EVIDENCE


def JOURNAL_LINES(journal_dir) -> list[bytes]:
    """读日志源自己的 records.log（用于证明「导出损坏时拒绝追加」）。"""
    return (journal_dir / journal_service.LOG_NAME).read_bytes().splitlines()


def test_missing_evidence_files_are_errors(tmp_path):
    _journal_dir, export_dir = _export(tmp_path)
    heads = export_dir / fault.HEADS_NAME
    heads.unlink()
    with pytest.raises(fault.EvidenceMissing) as excinfo:
        fault.verify_export(export_dir)
    assert "链头" in str(excinfo.value)
    assert audit_cli.main(
        ["verify", "--head", "--offline", "--export-dir", str(export_dir)]
    ) == audit_cli.EXIT_EVIDENCE

    records = export_dir / fault.RECORDS_NAME
    records.unlink()
    with pytest.raises(fault.EvidenceMissing) as excinfo:
        fault.verify_export(export_dir)
    assert "records.log" in str(excinfo.value)


def test_pg_unavailable_concludes_from_export_only(tmp_path, capsys):
    _journal_dir, export_dir = _export(tmp_path)
    capsys.readouterr()  # 丢掉 export 阶段的事件

    class _Refusing:
        def __init__(self, dsn):
            raise psycopg.OperationalError("connection refused（模拟主库不可用）")

    code = audit_cli.main(
        ["verify", "--head", "--export-dir", str(export_dir), "--dsn", "postgresql://x/y"],
        db_factory=_Refusing,
    )
    assert code == cli_common.EXIT_DB
    events = _events(capsys)
    unavailable = [item for item in events if item["event"] == "audit_verify_pg_unavailable"]
    conclusion = [item for item in events if item["event"] == "audit_verify_conclusion"][-1]
    assert unavailable and "connection refused" in unavailable[0]["error"]
    assert conclusion["ok"] is True and conclusion["pg_checked"] is False
    assert conclusion["head_sequence"] == 2
    assert conclusion["record_count"] == 2
    assert "主库不可用" in conclusion["conclusion"]

    # 显式 --offline：同一份导出文件，不连主库，退出码 0。
    capsys.readouterr()
    assert audit_cli.main(
        ["verify", "--head", "--offline", "--export-dir", str(export_dir)]
    ) == cli_common.EXIT_OK
    offline = _events(capsys)
    assert offline[-1]["event"] == "audit_verify_conclusion"
    assert offline[-1]["pg_checked"] is False


def _evidence(records: list[dict]) -> fault.ChainEvidence:
    tail = records[-1] if records else None
    return fault.ChainEvidence(
        root="mem",
        source="export",
        record_count=len(records),
        head_sequence=int(tail["sequence"]) if tail else 0,
        head_record_hash=str(tail["record_hash"]) if tail else None,
        head_entries=1,
        records_data=tuple(records),
    )


def test_compare_cas_detects_gap_and_event_mismatch():
    journal_dir_records = [
        {"event_id": "evt-1", "sequence": 1, "record_hash": "h1", "journal_ref": "log#evt-1"},
        {"event_id": "evt-2", "sequence": 2, "record_hash": "h2", "journal_ref": "log#evt-2"},
    ]
    evidence = _evidence(journal_dir_records)

    # 链头级：PG 已确认到 3 > 导出链头 2，就是覆盖缺口。
    gap = fault.compare_cas(
        evidence,
        [
            {
                "event_id": "evt-3",
                "journal_ref": "log#evt-3",
                "journal_hash": "h3",
                "journal_sequence": 3,
                "source": "outbox",
            }
        ],
    )
    assert any("覆盖缺口" in item for item in gap)

    # 逐事件：链上有 evt-2，但 PG 行的 hash/ref 对不上，必须报出来。
    mismatched = fault.compare_cas(
        evidence,
        [
            {
                "event_id": "evt-2",
                "journal_ref": "log#evt-9",
                "journal_hash": "hX",
                "journal_sequence": 1,
                "source": "outbox",
            }
        ],
        deep=True,
    )
    assert any("journal_ref" in item for item in mismatched)
    assert any("journal_sequence" in item for item in mismatched)
    assert any("journal_hash" in item for item in mismatched)

    # 一致的情形不报问题（既不漏报也不误报）。
    assert (
        fault.compare_cas(
            evidence,
            [
                {
                    "event_id": "evt-2",
                    "journal_ref": "log#evt-2",
                    "journal_hash": "h2",
                    "journal_sequence": 2,
                    "source": "outbox",
                }
            ],
            deep=True,
        )
        == []
    )
