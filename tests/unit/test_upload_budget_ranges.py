"""S-06：上传四个预算键的双端闭区间与 `staging ≥ max_bytes` 交叉校验。

设计原文《部署与运维》§3.1（`docs/design/部署与运维.md:155-158`）给每键都是闭区间，
且 `DFC_NODE_UPLOAD_MAX_STAGING_BYTES` 额外要求「≥ MAX_BYTES」。这几条判定是纯函数
（读部署期 env → 校验），不需要库、网络或节点，所以放单测：上界与下界各一份，再加
交叉校验与「设计默认值不能被拒」的反向保护。
"""

from __future__ import annotations

import pytest

from dfc.services.node import upload as upload_service

#: 设计文档里的默认值：四个键全部合法，任何一条校验误伤默认值都会在这里暴露。
DEFAULTS = {
    upload_service.UPLOAD_MAX_BYTES_ENV: "4194304",
    upload_service.UPLOAD_MAX_STAGING_BYTES_ENV: "33554432",
    upload_service.UPLOAD_MAX_CONCURRENT_ENV: "4",
    upload_service.UPLOAD_TIMEOUT_ENV: "120",
}


def _install(monkeypatch: pytest.MonkeyPatch, overrides: dict[str, str] | None = None) -> None:
    """写入一套完整的部署期 env（未覆盖的键用设计默认值）。"""
    values = dict(DEFAULTS)
    values.update(overrides or {})
    for name in DEFAULTS:
        monkeypatch.delenv(name, raising=False)
    for name, raw in values.items():
        monkeypatch.setenv(name, raw)


def test_design_defaults_are_accepted(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch)
    budget = upload_service.upload_budget()
    assert budget.max_bytes == 4 * 1024 * 1024
    assert budget.max_staging_bytes == 32 * 1024 * 1024
    assert budget.max_concurrent == 4
    assert budget.timeout_seconds == 120.0


@pytest.mark.parametrize(
    ("name", "raw"),
    [
        # 1..8388608 bytes/文件
        (upload_service.UPLOAD_MAX_BYTES_ENV, "0"),
        (upload_service.UPLOAD_MAX_BYTES_ENV, str(8 * 1024 * 1024 + 1)),
        # 1048576..268435456 bytes（下界以下同时会破坏交叉校验，先撞区间判定）
        (upload_service.UPLOAD_MAX_STAGING_BYTES_ENV, str(1024 * 1024 - 1)),
        (upload_service.UPLOAD_MAX_STAGING_BYTES_ENV, str(256 * 1024 * 1024 + 1)),
        # 1..16 并发
        (upload_service.UPLOAD_MAX_CONCURRENT_ENV, "0"),
        (upload_service.UPLOAD_MAX_CONCURRENT_ENV, "17"),
        # 10..600 秒（旧实现只判 >0，100000 曾可接受）
        (upload_service.UPLOAD_TIMEOUT_ENV, "9"),
        (upload_service.UPLOAD_TIMEOUT_ENV, "601"),
    ],
    ids=[
        "max-bytes-low",
        "max-bytes-high",
        "staging-low",
        "staging-high",
        "concurrent-low",
        "concurrent-high",
        "timeout-low",
        "timeout-high",
    ],
)
def test_out_of_range_is_rejected(monkeypatch: pytest.MonkeyPatch, name: str, raw: str) -> None:
    _install(monkeypatch, {name: raw})
    with pytest.raises(upload_service.UploadPolicyError) as excinfo:
        upload_service.upload_budget()
    # 文案必须点名出问题的键，否则运维面对 503 无从下手
    assert name in str(excinfo.value)


@pytest.mark.parametrize("raw", ["inf", "-inf", "nan"])
def test_timeout_must_be_finite(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    _install(monkeypatch, {upload_service.UPLOAD_TIMEOUT_ENV: raw})
    with pytest.raises(upload_service.UploadPolicyError) as excinfo:
        upload_service.upload_budget()
    assert upload_service.UPLOAD_TIMEOUT_ENV in str(excinfo.value)


def test_staging_must_cover_one_full_file(monkeypatch: pytest.MonkeyPatch) -> None:
    """两个值各自都在区间内，但暂存装不下一个满额文件 → 配置错误，受理期拒绝。"""
    _install(
        monkeypatch,
        {
            upload_service.UPLOAD_MAX_BYTES_ENV: str(8 * 1024 * 1024),
            upload_service.UPLOAD_MAX_STAGING_BYTES_ENV: str(2 * 1024 * 1024),
        },
    )
    with pytest.raises(upload_service.UploadPolicyError) as excinfo:
        upload_service.upload_budget()
    message = str(excinfo.value)
    assert upload_service.UPLOAD_MAX_STAGING_BYTES_ENV in message
    assert upload_service.UPLOAD_MAX_BYTES_ENV in message
