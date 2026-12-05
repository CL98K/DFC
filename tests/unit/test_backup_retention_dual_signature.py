"""retention 双人签名开关的纯函数单测（不起 PG、不碰 catalog 目录）。

集成证据（真落盘/真台账/真执行）在 tests/integration/test_retention_signature.py
第 4 节；这里只钉住两件容易悄悄回归的事：

1. 开关解析：默认关，只有 1/true/yes/on 打开，显式参数优先于环境变量；
2. 签名载荷：两把签名都不进载荷（否则会签后主签名验不过），且单签名审批的
   载荷字节与加开关之前一致（既有审批文件必须还能验过）。
"""

from __future__ import annotations

import json

import pytest

from dfc.common.jsonx import canonical_bytes
from dfc.services.system.backup_retention import (
    APPROVAL_KEY_VERSION,
    COSIGNER_KEY_VERSION,
    DUAL_SIGNATURE_ENV,
    _approval_signing_payload,
    _dual_signature_enabled,
)


def _legacy_body() -> dict[str, object]:
    """加开关之前签发出来的审批正文（没有 cosigner_* 字段）。"""
    return {
        "approval_id": "rta_0123456789ab",
        "plan_id": "rtp_0123456789ab",
        "plan_hash": "a" * 64,
        "fingerprint": "b" * 64,
        "approver": "alice",
        "superuser": True,
        "note": "季度清理",
        "approved_at": "2026-01-01T00:00:00Z",
        "signer_algorithm": "ed25519",
        "signer_key_version": APPROVAL_KEY_VERSION,
        "signer_fingerprint": "c" * 64,
        "signature": "c2lnbmF0dXJl",
        "approval_hash": "d" * 64,
    }


def test_dual_signature_disabled_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    assert _dual_signature_enabled() is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", " yes ", "on", "ON"])
def test_dual_signature_env_values_enable(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, value)
    assert _dual_signature_enabled() is True


@pytest.mark.parametrize("value", ["", "0", "false", "no", "off", "enabled", "2"])
def test_dual_signature_other_values_keep_disabled(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, value)
    assert _dual_signature_enabled() is False


def test_explicit_argument_overrides_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(DUAL_SIGNATURE_ENV, "1")
    assert _dual_signature_enabled(False) is False
    monkeypatch.delenv(DUAL_SIGNATURE_ENV, raising=False)
    assert _dual_signature_enabled(True) is True


def test_cosigner_key_version_is_a_different_key() -> None:
    # 两把签名必须来自不同公钥；默认密钥版本不能撞车
    assert COSIGNER_KEY_VERSION != APPROVAL_KEY_VERSION


def test_signing_payload_excludes_both_signatures() -> None:
    body = _legacy_body()
    body["cosigner_fingerprint"] = "e" * 64
    body["cosigner_key_version"] = COSIGNER_KEY_VERSION
    baseline = _approval_signing_payload(body)

    # 任一把签名/记录值变化都不得改变载荷，否则先签的那把必然验不过
    for key, value in (
        ("cosigner_signature", "b3RoZXI="),
        ("signature", "YW5vdGhlcg=="),
        ("approval_hash", "f" * 64),
        ("approval_path", "C:/tmp/approval.json"),
    ):
        mutated = dict(body)
        mutated[key] = value
        assert _approval_signing_payload(mutated) == baseline, key

    decoded = json.loads(baseline)
    assert "signature" not in decoded
    assert "cosigner_signature" not in decoded
    assert "approval_hash" not in decoded
    assert "approval_path" not in decoded
    # 会签字段本身必须进载荷：会签方就是对它们签名
    assert decoded["cosigner_fingerprint"] == "e" * 64
    assert decoded["cosigner_key_version"] == COSIGNER_KEY_VERSION


def test_legacy_single_signature_payload_is_unchanged() -> None:
    body = _legacy_body()
    expected = canonical_bytes(
        {
            key: value
            for key, value in body.items()
            if key not in ("signature", "approval_hash", "approval_path")
        }
    )
    assert _approval_signing_payload(body) == expected
    # 旧审批的载荷里不该凭空多出会签字段
    assert "cosigner" not in _approval_signing_payload(body).decode("utf-8")
