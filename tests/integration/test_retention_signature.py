"""retention 审批签名与签发人指纹（设计 §6.3 :507-509）的集成测试。

覆盖 task-115 的第一件事：
1. 签发即带 Ed25519 签名 + `signer_fingerprint`（公钥原始 32 字节的 SHA-256），
   并登记进 PG 台账 `public.dfc_backup_retention_approval`；
2. 外部签名先验签再落盘（私钥可离线），非法 base64/错签名一律拒绝；
3. 审批文件被改（note/签名/指纹）后 `load_approval` 的 hash 校验或
   `verify_approval` 的签名/指纹复核会拒绝执行，且对象一个都不删。

设计原文只要求「SUPER 签发 + 独立执行 + 另一人复核」三方职责分离，没有要求
PKI 或双人签名，因此基线是**单签 + 记录签发人指纹**，四眼仍由签发/执行/复核
三个不同主体保证。task-128 在此基础上加**可选**双人签名开关
（`DFC_RETENTION_DUAL_SIGNATURE=1`），默认关闭时行为与本文件前 8 个用例完全一致；
开启后审批必须带第二把公钥的独立签名，两把公钥指纹必须不同（见第 4 节）。
"""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives import serialization

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.common.jsonx import canonical_digest
from dfc.services.system import backup_catalog, backup_retention
from dfc.services.system.backup_retention import (
    APPROVAL_KEY_VERSION,
    APPROVAL_PREFIX,
    COSIGNER_KEY_VERSION,
    DUAL_SIGNATURE_ENV,
    RetentionError,
    _approval_signing_payload,
    _dual_signature_enabled,
    _public_fingerprint,
    approve,
    execute,
    load_approval,
    plan,
    verify_approval,
)


# ---------------------------------------------------------------------------
# 夹具：catalog + 一代窗口外 released + HEAD
# ---------------------------------------------------------------------------
def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _entry(kind: str, path: Path) -> dict[str, Any]:
    return {
        "kind": kind,
        "ref": str(path),
        "sha256": _sha(path),
        "size_bytes": path.stat().st_size,
    }


class Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "catalog"
        self.objects = tmp_path / "objects"
        self.objects.mkdir(parents=True)
        self.catalog = backup_catalog.Catalog(self.root)

    def object(self, name: str, payload: bytes = b"payload") -> Path:
        path = self.objects / name
        path.write_bytes(payload)
        return path

    def generation(self, *, files: list[Path], days_old: float = 0) -> str:
        created = timeutil.now() - timedelta(days=days_old)
        generation = self.catalog.create_generation(
            [_entry("object", path) for path in files], now=created
        )
        gid = generation["generation_id"]
        verdict = self.catalog.verify_generation(gid, now=created)
        assert verdict.get("usable") is True, verdict
        return gid

    def released(self, *, files: list[Path], days_old: float = 40) -> str:
        gid = self.generation(files=files, days_old=days_old)
        self.catalog.release(gid, reason="测试：窗口外旧链", released_by="tester")
        return gid

    def ready_plan(self) -> dict[str, Any]:
        """造「一代窗口外 released + 一个 HEAD」，返回可直接签发的 dry-run 计划。"""
        old_file = self.object("old.bin", b"old-payload")
        self.released(files=[old_file])
        head = self.generation(files=[self.object("head.bin", b"head-payload")])
        self.catalog.promote(head)
        result = plan(self.catalog)
        assert result["summary"]["deletable_objects"] == 1, result["summary"]
        return result


def _approval_body_for_signing(
    rig: Rig, plan_doc: dict[str, Any], *, approver: str, approved_at: str, note: str = ""
) -> dict[str, Any]:
    """复现 `approve()` 构造的签名字段（离线签发方按同样口径算载荷）。

    探针：签名载荷含 signer_fingerprint 本身，所以离线签发方必须知道
    catalog 保留的那把公钥（这正是 `keys/<ver>.pub` 要做的事）。
    """
    return {
        "approval_id": APPROVAL_PREFIX
        + canonical_digest({"plan_hash": plan_doc["plan_hash"], "approver": approver})[:12],
        "plan_id": plan_doc["plan_id"],
        "plan_hash": plan_doc["plan_hash"],
        "fingerprint": plan_doc["fingerprint"],
        "approver": approver,
        "superuser": True,
        "note": note,
        "approved_at": approved_at,
        "signer_algorithm": "ed25519",
        "signer_key_version": APPROVAL_KEY_VERSION,
        "signer_fingerprint": _public_fingerprint(
            rig.catalog._load_public_key(APPROVAL_KEY_VERSION)
        ),
    }


def _rewrite_approval(rig: Rig, approval: dict[str, Any], mutate) -> dict[str, Any]:
    """改审批文件后重算 approval_hash（模拟「有人改了记录并把 hash 也算回去」）。"""
    path = Path(approval["approval_path"])
    data = json.loads(path.read_text(encoding="utf-8"))
    mutate(data)
    data["approval_hash"] = canonical_digest(
        {key: value for key, value in data.items() if key != "approval_hash"}
    )
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return data


# ---------------------------------------------------------------------------
# 1. 自签 + 指纹 + PG 台账
# ---------------------------------------------------------------------------
def test_approve_signs_and_records_signer_fingerprint(tmp_path: Path, migrated_dsn: str) -> None:
    import psycopg

    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(
        rig.catalog,
        doc["plan_id"],
        approver="alice",
        superuser=True,
        note="季度清理",
        dsn=migrated_dsn,
    )

    fingerprint = approval["signer_fingerprint"]
    assert len(fingerprint) == 64 and all(ch in "0123456789abcdef" for ch in fingerprint)
    assert approval["signer_algorithm"] == "ed25519"
    assert approval["signer_key_version"] == APPROVAL_KEY_VERSION
    signature = base64.b64decode(approval["signature"], validate=True)
    assert len(signature) == 64, "Ed25519 签名固定 64 字节"

    # 指纹必须等于 catalog 里那把公钥的原始字节 SHA-256（不是 PEM 文本）
    public_key = rig.catalog._load_public_key(APPROVAL_KEY_VERSION)
    raw = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    assert fingerprint == hashlib.sha256(raw).hexdigest()

    # 落盘文件带签名，且 load_approval 的 hash 校验能过
    stored = load_approval(rig.catalog, approval["approval_id"])
    assert stored["signature"] == approval["signature"]
    assert stored["signer_fingerprint"] == fingerprint

    # PG 台账：同一 approval_id 一行，signer_fingerprint 与文件一致
    with psycopg.connect(migrated_dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT plan_id, plan_hash, approver, superuser, signer_algorithm,"
            " signer_key_version, signer_fingerprint, signature"
            " FROM public.dfc_backup_retention_approval WHERE approval_id = %s",
            (approval["approval_id"],),
        ).fetchone()
    assert row is not None, "签发必须登记 PG 台账"
    assert row[0] == doc["plan_id"]
    assert row[1] == doc["plan_hash"]
    assert row[2] == "alice"
    assert row[3] is True
    assert row[4] == "ed25519"
    assert row[5] == APPROVAL_KEY_VERSION
    assert row[6] == fingerprint
    assert row[7] == approval["signature"]

    # 审计链里也留了指纹（异地保存 audit.log 时能对上台账）
    audit = (rig.root / "retention" / "audit.log").read_text(encoding="utf-8")
    assert fingerprint in audit


def test_approve_persists_signature_and_hash_chain(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    data = json.loads(Path(approval["approval_path"]).read_text(encoding="utf-8"))
    for key in (
        "signature",
        "signer_fingerprint",
        "signer_algorithm",
        "signer_key_version",
        "approval_hash",
    ):
        assert key in data, f"审批记录缺字段 {key}"
    # 载荷不含 signature/approval_hash/approval_path：重算后应能独立验签
    verify_approval(rig.catalog, data)


# ---------------------------------------------------------------------------
# 2. 外部签名（私钥离线）先验签再落盘
# ---------------------------------------------------------------------------
def test_external_signature_is_verified_before_it_is_recorded(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approver = "alice"
    approved_at = timeutil.fmt(timeutil.utcnow())
    # 先建签发密钥（keys/approval-1.key|.pub）；离线签发方只拿到 .pub + 私钥
    signer = rig.catalog._load_or_create_signer(APPROVAL_KEY_VERSION)
    body = _approval_body_for_signing(rig, doc, approver=approver, approved_at=approved_at)

    from dfc.services.system.backup_retention import _approval_signing_payload

    good = base64.b64encode(signer.sign(_approval_signing_payload(body))).decode("ascii")
    recorded = approve(
        rig.catalog,
        doc["plan_id"],
        approver=approver,
        superuser=True,
        signature=good,
        approved_at=timeutil.parse(approved_at),
    )
    assert recorded["approved_at"] == approved_at
    assert recorded["signature"] == good
    verify_approval(rig.catalog, recorded)

    # 同一计划 + 同一签发人 → 同一 approval_id；换成坏签名必须拒绝且不覆盖原记录
    broken = base64.b64encode(b"\x00" * 64).decode("ascii")
    with pytest.raises(ApiError) as denied:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver=approver,
            superuser=True,
            signature=broken,
            approved_at=timeutil.parse(approved_at),
        )
    assert denied.value.err == "auth.forbidden"
    still = load_approval(rig.catalog, recorded["approval_id"])
    assert still["signature"] == good

    with pytest.raises(ApiError) as bad_b64:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver="bob",
            superuser=True,
            signature="not-base64!!",
            approved_at=timeutil.parse(approved_at),
        )
    assert bad_b64.value.err == "auth.forbidden"


# ---------------------------------------------------------------------------
# 3. 审批文件被改 / 缺签名 / 指纹不符 → 拒绝执行且不删对象
# ---------------------------------------------------------------------------
def test_load_approval_rejects_tampered_record(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    path = Path(approval["approval_path"])
    data = json.loads(path.read_text(encoding="utf-8"))
    data["note"] = "偷偷改一下理由"
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(RetentionError) as denied:
        load_approval(rig.catalog, approval["approval_id"])
    assert "hash 不匹配" in str(denied.value)


def test_execute_rejects_approval_without_signature(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    _rewrite_approval(rig, approval, lambda data: data.pop("signature"))

    with pytest.raises(ApiError) as denied:
        execute(
            rig.catalog,
            doc["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="carol",
        )
    assert denied.value.err == "auth.forbidden"
    assert (rig.objects / "old.bin").exists(), "签名缺失时不得删除任何对象"


def test_execute_rejects_tampered_signature(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    _rewrite_approval(
        rig,
        approval,
        lambda data: data.__setitem__(
            "signature", base64.b64encode(b"\x01" * 64).decode("ascii")
        ),
    )
    with pytest.raises(ApiError) as denied:
        execute(
            rig.catalog,
            doc["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="carol",
        )
    assert denied.value.err == "auth.forbidden"
    assert "签名校验失败" in denied.value.message
    assert (rig.objects / "old.bin").exists()


def test_execute_rejects_fingerprint_mismatch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    _rewrite_approval(rig, approval, lambda data: data.__setitem__("signer_fingerprint", "0" * 64))
    with pytest.raises(ApiError) as denied:
        execute(
            rig.catalog,
            doc["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="carol",
        )
    assert denied.value.err == "auth.forbidden"
    assert "指纹" in denied.value.message
    assert (rig.objects / "old.bin").exists()


def test_valid_signature_still_executes_and_deletes(tmp_path: Path) -> None:
    """灯下黑检查：加签名后正常路径仍能删干净（签名不是只有拒绝分支）。"""
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1, result
    assert result["summary"]["unknown"] == 0
    assert not (rig.objects / "old.bin").exists()
    assert result["lock"]["scope"] in {"host", "cluster"}


# ---------------------------------------------------------------------------
# 4. 双人签名（task-128）：可选开关，默认关闭；开启后必须两把不同公钥各签一次
# ---------------------------------------------------------------------------
def _dual_body_and_cosignature(
    rig: Rig,
    doc: dict[str, Any],
    *,
    approver: str = "alice",
    note: str = "",
    approved_at: str | None = None,
    cosigner_key_version: str = COSIGNER_KEY_VERSION,
    signer_key_version: str = APPROVAL_KEY_VERSION,
) -> tuple[dict[str, Any], str]:
    """按 approve() 的口径造「含会签字段的审批正文」+ 会签人外部签名。"""
    moment = approved_at or timeutil.fmt(timeutil.utcnow())
    # 两把公钥必须先存在：指纹要进签名载荷（会签方离线持有自己的私钥）
    signer = rig.catalog._load_or_create_signer(signer_key_version)
    cosigner = rig.catalog._load_or_create_signer(cosigner_key_version)
    body: dict[str, Any] = {
        "approval_id": APPROVAL_PREFIX
        + canonical_digest({"plan_hash": doc["plan_hash"], "approver": approver})[:12],
        "plan_id": doc["plan_id"],
        "plan_hash": doc["plan_hash"],
        "fingerprint": doc["fingerprint"],
        "approver": approver,
        "superuser": True,
        "note": note,
        "approved_at": moment,
        "signer_algorithm": "ed25519",
        "signer_key_version": signer_key_version,
        "signer_fingerprint": _public_fingerprint(signer.public_key()),
        "cosigner_key_version": cosigner_key_version,
        "cosigner_fingerprint": _public_fingerprint(cosigner.public_key()),
    }
    signature = base64.b64encode(
        cosigner.sign(_approval_signing_payload(body))
    ).decode("ascii")
    return body, signature


def _approvals_dir(rig: Rig) -> Path:
    return rig.root / "retention" / "approvals"


def test_dual_signature_switch_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    """开关解析：默认关；只有 1/true/yes/on 打开；显式参数优先于环境变量。"""
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    assert _dual_signature_enabled() is False
    for value in ("1", "true", "TRUE", "yes", "on", " 1 "):
        monkeypatch.setenv(DUAL_SIGNATURE_ENV, value)
        assert _dual_signature_enabled() is True, value
    for value in ("", "0", "false", "no", "off", "enabled"):
        monkeypatch.setenv(DUAL_SIGNATURE_ENV, value)
        assert _dual_signature_enabled() is False, value
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    assert _dual_signature_enabled(False) is False, "显式参数必须优先"
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    assert _dual_signature_enabled(True) is True


def test_dual_signature_enabled_rejects_missing_cosigner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """开关开 + 缺第二签名 → 拒绝登记，审批文件与台账都不写。"""
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    rig = Rig(tmp_path)
    doc = rig.ready_plan()

    with pytest.raises(ApiError) as denied:
        approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    assert denied.value.err == "auth.forbidden"
    assert "第二签名" in denied.value.message
    assert not _approvals_dir(rig).exists(), "被拒的审批不得落盘"

    # 显式 require_dual_signature=True 与环境变量等价
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    with pytest.raises(ApiError) as denied2:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver="alice",
            superuser=True,
            require_dual_signature=True,
        )
    assert denied2.value.err == "auth.forbidden"
    assert not _approvals_dir(rig).exists()


def test_dual_signature_rejects_same_key_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """两把签名都由同一把公钥完成（指纹相同）→ 拒绝，不是双人签名。"""
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    # 同一版本 = 同一把公钥，自签一把、会签一把，指纹必然相同
    body, cosignature = _dual_body_and_cosignature(
        rig, doc, cosigner_key_version=APPROVAL_KEY_VERSION
    )
    assert body["cosigner_fingerprint"] == body["signer_fingerprint"]

    with pytest.raises(ApiError) as denied:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver="alice",
            superuser=True,
            cosigner_signature=cosignature,
            cosigner_key_version=APPROVAL_KEY_VERSION,
            approved_at=timeutil.parse(body["approved_at"]),
        )
    assert denied.value.err == "auth.forbidden"
    assert "两把不同公钥" in denied.value.message
    assert not _approvals_dir(rig).exists()


def test_dual_signature_accepts_two_distinct_keys_and_records_pg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, migrated_dsn: str
) -> None:
    """两把不同公钥、两把都合法 → 通过落盘，文件与 PG 台账都带会签证据。"""
    import psycopg

    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    body, cosignature = _dual_body_and_cosignature(rig, doc, note="季度清理")

    approval = approve(
        rig.catalog,
        doc["plan_id"],
        approver="alice",
        superuser=True,
        note="季度清理",
        cosigner_signature=cosignature,
        approved_at=timeutil.parse(body["approved_at"]),
        dsn=migrated_dsn,
    )
    assert approval["signer_fingerprint"] != approval["cosigner_fingerprint"]
    assert approval["cosigner_key_version"] == COSIGNER_KEY_VERSION
    assert approval["cosigner_fingerprint"] == _public_fingerprint(
        rig.catalog._load_public_key(COSIGNER_KEY_VERSION)
    )
    assert len(base64.b64decode(approval["cosigner_signature"], validate=True)) == 64

    stored = load_approval(rig.catalog, approval["approval_id"])
    for key in ("cosigner_fingerprint", "cosigner_signature", "cosigner_key_version"):
        assert stored[key] == approval[key], f"审批文件缺会签字段 {key}"
    verify_approval(rig.catalog, stored)

    with psycopg.connect(migrated_dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT cosigner_fingerprint, cosigner_signature, cosigner_key_version"
            " FROM public.dfc_backup_retention_approval WHERE approval_id = %s",
            (approval["approval_id"],),
        ).fetchone()
    assert row is not None
    assert row == (
        approval["cosigner_fingerprint"],
        approval["cosigner_signature"],
        COSIGNER_KEY_VERSION,
    )

    # 审计链也留会签指纹
    audit = (rig.root / "retention" / "audit.log").read_text(encoding="utf-8")
    assert approval["cosigner_fingerprint"] in audit

    # 关掉开关也不影响**已记录**的双人证据：执行前复核仍要求两把签名都在
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    verify_approval(rig.catalog, stored)


def test_dual_signature_rejects_bad_cosigner_signature(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """第二签名验不过 → 拒绝登记（错私钥/内容不符都归这一类）。"""
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    body, _ = _dual_body_and_cosignature(rig, doc)
    broken = base64.b64encode(bytes(range(64))).decode("ascii")

    with pytest.raises(ApiError) as denied:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver="alice",
            superuser=True,
            cosigner_signature=broken,
            approved_at=timeutil.parse(body["approved_at"]),
        )
    assert denied.value.err == "auth.forbidden"
    assert "第二签名校验失败" in denied.value.message
    assert not _approvals_dir(rig).exists()


def test_dual_signature_switch_off_keeps_single_signature_behavior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """开关关（默认）→ 单签名路径不变：无会签字段、可执行、可删干净。"""
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)
    for key in ("cosigner_fingerprint", "cosigner_signature", "cosigner_key_version"):
        assert key not in approval, f"单签名审批不应出现 {key}"

    # 开关关却给会签参数 → 明确拒绝（不静默丢签名材料）
    with pytest.raises(RetentionError) as denied:
        approve(
            rig.catalog,
            doc["plan_id"],
            approver="alice",
            superuser=True,
            cosigner_signature="AAAA",
        )
    assert "双人签名开关未开启" in str(denied.value)

    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1, result
    assert not (rig.objects / "old.bin").exists()


def test_dual_signature_env_on_rejects_legacy_single_approval_at_execute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """开关开 → 之前签的单人批准在执行前复核被拒；关回去才能执行。"""
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    approval = approve(rig.catalog, doc["plan_id"], approver="alice", superuser=True)

    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    with pytest.raises(ApiError) as denied:
        execute(
            rig.catalog,
            doc["plan_id"],
            approval_id=approval["approval_id"],
            executor="bob",
            reviewer="carol",
            object_root=rig.objects,
        )
    assert denied.value.err == "auth.forbidden"
    assert "只有单人签名" in denied.value.message
    assert (rig.objects / "old.bin").exists(), "复核不通过时不得删除任何对象"

    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1, result


def test_dual_signature_approval_executes_with_both_signatures(tmp_path: Path) -> None:
    """双人审批的正常路径：两把签名齐 → 执行并删干净（不是只有拒绝分支）。"""
    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    body, cosignature = _dual_body_and_cosignature(rig, doc)
    approval = approve(
        rig.catalog,
        doc["plan_id"],
        approver="alice",
        superuser=True,
        cosigner_signature=cosignature,
        require_dual_signature=True,
        approved_at=timeutil.parse(body["approved_at"]),
    )
    result = execute(
        rig.catalog,
        doc["plan_id"],
        approval_id=approval["approval_id"],
        executor="bob",
        reviewer="carol",
        object_root=rig.objects,
    )
    assert result["summary"]["deleted"] == 1, result
    assert not (rig.objects / "old.bin").exists()


# ---------------------------------------------------------------------------
# 5. CLI 回归：`retention approve --signature` 单签名路径不许被开关改坏
# ---------------------------------------------------------------------------
def test_retention_cli_single_signature_still_approves(
    tmp_path: Path, migrated_dsn: str, capsys: pytest.CaptureFixture[str]
) -> None:
    import json as _json

    import psycopg

    from dfc.cli import backup as backup_cli

    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    code = backup_cli.retention_main(
        [
            "retention",
            "approve",
            doc["plan_id"],
            "--approver",
            "alice",
            "--note",
            "cli 单签回归",
            "--dsn",
            migrated_dsn,
            "--catalog-dir",
            str(rig.root),
            "--approved-at",
            "2026-01-02T03:04:05Z",
        ]
    )
    assert code == 0
    payload = _json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    approval = payload["result"]
    assert "cosigner_signature" not in approval
    # --approved-at 的 03:04:05Z 按 Asia/Shanghai 归一成控制面时间字符串
    assert approval["approved_at"] == "2026-01-02 11:04:05"

    stored = load_approval(rig.catalog, approval["approval_id"])
    verify_approval(rig.catalog, stored)
    with psycopg.connect(migrated_dsn, autocommit=True) as conn:
        row = conn.execute(
            "SELECT cosigner_fingerprint FROM public.dfc_backup_retention_approval"
            " WHERE approval_id = %s",
            (approval["approval_id"],),
        ).fetchone()
    assert row == (None,)


def test_retention_cli_dual_signature_with_flag(
    tmp_path: Path, migrated_dsn: str, capsys: pytest.CaptureFixture[str]
) -> None:
    import json as _json

    from dfc.cli import backup as backup_cli

    rig = Rig(tmp_path)
    doc = rig.ready_plan()
    body, cosignature = _dual_body_and_cosignature(rig, doc, note="cli 双签")
    code = backup_cli.retention_main(
        [
            "retention",
            "approve",
            doc["plan_id"],
            "--approver",
            "alice",
            "--note",
            "cli 双签",
            "--dsn",
            migrated_dsn,
            "--catalog-dir",
            str(rig.root),
            "--approved-at",
            body["approved_at"],
            "--require-dual-signature",
            "--cosigner-signature",
            cosignature,
        ]
    )
    assert code == 0
    approval = _json.loads(capsys.readouterr().out)["result"]
    assert approval["cosigner_fingerprint"] == body["cosigner_fingerprint"]
    assert approval["cosigner_key_version"] == COSIGNER_KEY_VERSION
    verify_approval(rig.catalog, load_approval(rig.catalog, approval["approval_id"]))
