"""回环目标白名单：``::1`` 放行、非白名单仍 400。

回归 D 项：部署已在 ``DFC_ALLOW_LOOPBACK_TARGETS`` / 白名单文件里批准
``::1``，但校验仍报「不允许连接本机回环地址 ::1」。这里钉住三种情况：

* 批准后 ``::1`` 与完整写法 ``0:0:0:0:0:0:0:1`` 都通过；
* 未批准的回环地址仍然 ``common.bad_param``（HTTP 400）；
* 白名单文件（``DFC_LOOPBACK_SOURCE_ALLOWLIST``）逐行解析、注释/空行可用。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dfc import config
from dfc.common.errors import ApiError
from dfc.services.meta import drivers


def _assert_bad_param(host: str) -> None:
    with pytest.raises(ApiError) as caught:
        drivers.assert_allowed_target(host, 4222)
    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == 400


def test_approved_ipv6_loopback_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "ALLOW_LOOPBACK_TARGETS", ("::1", "127.0.0.1", "localhost"))
    drivers.assert_allowed_target("::1", 4222)
    drivers.assert_allowed_target("0:0:0:0:0:0:0:1", 4222)
    drivers.assert_allowed_target("127.0.0.1", 5432)
    drivers.assert_allowed_target("localhost", 5432)


def test_unapproved_loopback_still_400(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "ALLOW_LOOPBACK_TARGETS", ("::1",))
    _assert_bad_param("127.0.0.1")
    _assert_bad_param("localhost")


def test_allowlist_file_is_parsed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    allowlist = tmp_path / "dfc-loopback-sources.txt"
    allowlist.write_text(
        "# 部署显式批准\n127.0.0.1\n::1\n\nlocalhost\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("DFC_ALLOW_LOOPBACK_TARGETS", raising=False)
    monkeypatch.setenv("DFC_LOOPBACK_SOURCE_ALLOWLIST", str(allowlist))

    assert config._loopback_allowlist() == ("127.0.0.1", "::1", "localhost")


def test_missing_allowlist_file_is_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_ALLOW_LOOPBACK_TARGETS", raising=False)
    monkeypatch.setenv("DFC_LOOPBACK_SOURCE_ALLOWLIST", str(tmp_path / "missing.txt"))

    assert config._loopback_allowlist() == ()
    monkeypatch.setattr(config, "ALLOW_LOOPBACK_TARGETS", ())
    _assert_bad_param("::1")
