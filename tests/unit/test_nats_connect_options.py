"""`nats.connect` 的 TLS/凭据实参（D-232）。

部署侧 secure 模板（`deploy/nats/conf/nats-linux.secure.conf`）要求 TLS + 三个账号，而
客户端早先只传地址，模板因此只能停在「待启用」。本文件把「拼实参」这一层钉死：

- 不碰真 broker：`nats` 模块被换成假的 `connect`，只抓实参，所以在 Windows 侧也能跑；
- 真连那一档在 `tests/integration/test_nats_secure_drill.py` 的第 8 例（要
  `DFC_NATS_DRILL=1` 且在 Linux 上解包 nats-server）；
- 证书文件不落地：`ssl.create_default_context` 被换成记录调用并返回空上下文的假函数，
  校验的是**本模块的策略**（要不要给 context、给不给校验），不是 OpenSSL 本身。
"""

from __future__ import annotations

import asyncio
import ssl
import sys
import types
from typing import Any

import pytest

from dfc import config
from dfc.runtime.transport import nats_backend
from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES

ENV_KEYS = (
    "DFC_NATS_TLS_CA",
    "DFC_NATS_TLS_VERIFY",
    "DFC_NATS_USER",
    "DFC_NATS_PASSWORD",
    "DFC_NATS_TOKEN",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """每个用例从「一个 NATS 键都没配」开始，避免开发机残留环境变量串味。"""
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


class _FakeClient:
    """只提供 `_connect` 之后用到的最小表面（`jetstream` 与 `max_payload`）。"""

    is_closed = False
    max_payload = MAX_WIRE_MESSAGE_BYTES

    def jetstream(self) -> Any:
        return object()


def _install_fake_nats(monkeypatch, captured: list[dict[str, Any]]) -> None:
    module = types.ModuleType("nats")

    async def connect(**kwargs: Any) -> _FakeClient:
        captured.append(kwargs)
        return _FakeClient()

    module.connect = connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "nats", module)


def _connect(captured: list[dict[str, Any]]) -> dict[str, Any]:
    """跑一次 `_connect` 并返回实际传给 `nats.connect` 的实参。"""
    asyncio.run(nats_backend.NatsBus(url="nats://127.0.0.1:4222")._connect())
    assert len(captured) == 1, captured
    return captured[0]


def test_without_keys_the_connect_call_is_unchanged(monkeypatch):
    """一个键都不配 ⇒ 不传 tls/user/password/token，保持原来的匿名明文行为。"""
    assert nats_backend._connect_options() == {}
    captured: list[dict[str, Any]] = []
    _install_fake_nats(monkeypatch, captured)
    kwargs = _connect(captured)
    assert "tls" not in kwargs and "user" not in kwargs and "token" not in kwargs, kwargs
    # 原有参数一个都没丢
    assert kwargs["servers"] == ["nats://127.0.0.1:4222"]
    assert kwargs["max_reconnect_attempts"] == 3
    assert callable(kwargs["reconnected_cb"])


def test_user_and_password_reach_the_connect_call(monkeypatch):
    """配了账号口令 ⇒ `user`/`password` 原样进实参（secure 模板的三个账号就靠这条）。"""
    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    monkeypatch.setenv("DFC_NATS_PASSWORD", "Drill-Api-9f2c7b41")
    assert nats_backend._connect_options() == {"user": "dfc-api", "password": "Drill-Api-9f2c7b41"}
    captured: list[dict[str, Any]] = []
    _install_fake_nats(monkeypatch, captured)
    kwargs = _connect(captured)
    assert kwargs["user"] == "dfc-api"
    assert kwargs["password"] == "Drill-Api-9f2c7b41"
    assert "token" not in kwargs, kwargs


def test_token_is_the_exclusive_alternative(monkeypatch):
    """token 与账号口令二选一：单独给 token 可用，同时给是配置错误。"""
    monkeypatch.setenv("DFC_NATS_TOKEN", "drill-token")
    assert nats_backend._connect_options() == {"token": "drill-token"}

    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    monkeypatch.setenv("DFC_NATS_PASSWORD", "Drill-Api-9f2c7b41")
    with pytest.raises(config.ConfigError) as caught:
        nats_backend._connect_options()
    assert "冲突" in str(caught.value), caught.value


def test_incomplete_credentials_fail_closed(monkeypatch):
    """只给一半凭据 ⇒ `ConfigError`，且**一个连接都不建立**（不静默退回匿名）。"""
    captured: list[dict[str, Any]] = []
    _install_fake_nats(monkeypatch, captured)

    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    with pytest.raises(config.ConfigError) as caught:
        asyncio.run(nats_backend.NatsBus(url="nats://127.0.0.1:4222")._connect())
    assert "口令" in str(caught.value), caught.value

    monkeypatch.delenv("DFC_NATS_USER")
    monkeypatch.setenv("DFC_NATS_PASSWORD", "Drill-Api-9f2c7b41")
    with pytest.raises(config.ConfigError) as caught:
        asyncio.run(nats_backend.NatsBus(url="nats://127.0.0.1:4222")._connect())
    assert "账号" in str(caught.value), caught.value

    assert captured == [], "凭据不完整时不该尝试连接"


def test_tls_context_follows_ca_and_verify_switch(monkeypatch):
    """CA 与校验开关：配了 CA 就校验；`VERIFY=0` 只放宽校验，仍给 TLS context。"""
    calls: list[str | None] = []

    def fake_create_default_context(*, cafile: str | None = None, capath: Any = None, cadata: Any = None):
        calls.append(cafile)
        return ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    monkeypatch.setattr(nats_backend.ssl, "create_default_context", fake_create_default_context)

    monkeypatch.setenv("DFC_NATS_TLS_CA", "/etc/dfc/tls/ca.crt")
    context = nats_backend._connect_options()["tls"]
    assert calls == ["/etc/dfc/tls/ca.crt"], calls
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True

    monkeypatch.setenv("DFC_NATS_TLS_VERIFY", "0")
    context = nats_backend._connect_options()["tls"]
    assert calls[-1] == "/etc/dfc/tls/ca.crt", calls
    assert context.verify_mode == ssl.CERT_NONE
    assert context.check_hostname is False

    # 关校验且不给 CA：仍要显式给 context，否则 nats-py 会退回「不加密」而不是「加密但不校验」
    monkeypatch.delenv("DFC_NATS_TLS_CA")
    context = nats_backend._connect_options()["tls"]
    assert calls[-1] is None, calls
    assert context.verify_mode == ssl.CERT_NONE
