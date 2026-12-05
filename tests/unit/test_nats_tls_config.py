"""NATS 客户端 mTLS 与集群落点的配置面（task-136）。

覆盖链条：环境变量 → `NatsTlsConfig.from_env()` → `ssl_context()`（真实
`ssl.SSLContext`）→ `nats.connect(tls=...)`；以及 `DFC_NATS_ROUTES` 的解析/去重
和它如何补进 `servers`。

**不连真 broker**：真 mTLS broker 是否愿意接受这张客户端证书、cluster 路由是否
真能互通，都不在这里判定（见 `docs/impl/subagents/nats-prod.md` 的未覆盖风险）。
这里的 `nats.connect` 一律是替身，所以这些用例可以在没有 4222 端口的机器上跑。
"""

from __future__ import annotations

import asyncio
import ssl
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dfc.runtime.transport.nats_backend import (
    NATS_TLS_CERT_ENV,
    NATS_TLS_KEY_ENV,
    NATS_TLS_VERIFY_ENV,
    NATS_ROUTES_ENV,
    NatsBus,
    NatsTlsConfig,
    _cluster_routes,
    _connect_options,
    cluster_routes,
)
from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES, TransportError

TLS_ENVS = (
    "DFC_NATS_TLS_CA",
    "DFC_NATS_TLS_CERT",
    "DFC_NATS_TLS_KEY",
    "DFC_NATS_TLS_VERIFY",
    "DFC_NATS_URL",
    NATS_ROUTES_ENV,
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """每个用例都从「什么都没配」开始，避免跑机上的真实部署变量污染断言。"""
    for name in TLS_ENVS:
        monkeypatch.delenv(name, raising=False)


# ---------------------------------------------------------------------------
# 证书材料：用 `cryptography` 现场签一张自签证书，只为了证明「这三条路径真的能被
# `create_default_context`/`load_cert_chain` 吃下去」。它不是任何环境的信任锚。
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pem_files(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path, Path]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    directory = tmp_path_factory.mktemp("nats-client-pem")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name(
        [
            x509.NameAttribute(NameOID.COMMON_NAME, "dfc-nats-client"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "DFC test"),
        ]
    )
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(hours=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False
        )
        .sign(key, hashes.SHA256())
    )
    ca_path = directory / "ca.pem"
    cert_path = directory / "client.pem"
    key_path = directory / "client.key"
    ca_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    cert_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return ca_path, cert_path, key_path


# ---------------------------------------------------------------------------
# 没配就是没配：不能因为「顺手加了 TLS 支持」而改变无 TLS 部署的行为。
# ---------------------------------------------------------------------------


def test_no_tls_keys_means_no_tls() -> None:
    assert NatsTlsConfig.from_env() is None
    assert _connect_options() == {}


@pytest.mark.parametrize("value", ["0", "false", "NO", " off "])
def test_verify_off_alone_still_enables_tls(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """只写 `DFC_NATS_TLS_VERIFY=0` 也要走 TLS，只是不校验证书。"""
    monkeypatch.setenv(NATS_TLS_VERIFY_ENV, value)
    config = NatsTlsConfig.from_env()
    assert config is not None
    assert config.verify_hostname is False
    context = config.ssl_context()
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_NONE
    assert context.check_hostname is False


@pytest.mark.parametrize("value", ["1", "true", "Yes", " ON "])
def test_verify_on_words(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(NATS_TLS_VERIFY_ENV, value)
    config = NatsTlsConfig.from_env()
    assert config is not None
    assert config.verify_hostname is True


def test_verify_word_is_rejected_when_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(NATS_TLS_VERIFY_ENV, "maybe")
    with pytest.raises(TransportError) as caught:
        NatsTlsConfig.from_env()
    assert caught.value.kind == "nats_tls_config"
    assert "DFC_NATS_TLS_VERIFY" in str(caught.value)


# ---------------------------------------------------------------------------
# 文件级校验：路径错/半套配置要在拨号前就失败，且错误类别可判别。
# ---------------------------------------------------------------------------


def test_ca_file_missing_is_transport_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(tmp_path / "absent-ca.pem"))
    with pytest.raises(TransportError) as caught:
        _connect_options()
    assert caught.value.kind == "nats_tls_config"
    assert "absent-ca.pem" in str(caught.value)


@pytest.mark.parametrize("missing", ["cert", "key"])
def test_missing_client_file_is_transport_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    pem_files: tuple[Path, Path, Path],
    missing: str,
) -> None:
    _, cert_path, key_path = pem_files
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(pem_files[0]))
    monkeypatch.setenv(
        NATS_TLS_CERT_ENV, str(cert_path) if missing == "key" else str(tmp_path / "absent.pem")
    )
    monkeypatch.setenv(
        NATS_TLS_KEY_ENV, str(key_path) if missing != "key" else str(tmp_path / "absent.pem")
    )
    with pytest.raises(TransportError) as caught:
        _connect_options()
    assert caught.value.kind == "nats_tls_config"
    assert "absent.pem" in str(caught.value)


@pytest.mark.parametrize("half", ["cert", "key"])
def test_half_of_client_pair_is_rejected(
    monkeypatch: pytest.MonkeyPatch, pem_files: tuple[Path, Path, Path], half: str
) -> None:
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(pem_files[0]))
    if half == "cert":
        monkeypatch.setenv(NATS_TLS_CERT_ENV, str(pem_files[1]))
    else:
        monkeypatch.setenv(NATS_TLS_KEY_ENV, str(pem_files[2]))
    config = NatsTlsConfig.from_env()
    assert config is not None
    with pytest.raises(TransportError) as caught:
        config.ssl_context()
    assert caught.value.kind == "nats_tls_config"
    assert "成对" in str(caught.value)


def test_non_pem_client_pair_is_transport_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """文件存在但不是 PEM：`load_cert_chain` 的 OSError 要归成配置错误，不是“连不上”。"""
    ca_path, cert_path, key_path = (tmp_path / name for name in ("ca.pem", "c.pem", "k.pem"))
    for path in (ca_path, cert_path, key_path):
        path.write_text("not a pem\n", encoding="utf-8")
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(ca_path))
    monkeypatch.setenv(NATS_TLS_CERT_ENV, str(cert_path))
    monkeypatch.setenv(NATS_TLS_KEY_ENV, str(key_path))
    with pytest.raises(TransportError) as caught:
        _connect_options()
    assert caught.value.kind == "nats_tls_config"


# ---------------------------------------------------------------------------
# 真 SSLContext：证明 CA 与客户端证书真的被 loaded，而不是只“传了参数”。
# ---------------------------------------------------------------------------


def test_full_mtls_builds_verifying_context(
    monkeypatch: pytest.MonkeyPatch, pem_files: tuple[Path, Path, Path]
) -> None:
    ca_path, cert_path, key_path = pem_files
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(ca_path))
    monkeypatch.setenv(NATS_TLS_CERT_ENV, str(cert_path))
    monkeypatch.setenv(NATS_TLS_KEY_ENV, str(key_path))

    options = _connect_options()
    context = options["tls"]
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    # 证书真的从 cafile 读进了 store（`get_ca_certs` 里能按组织名找到这张自签证书）。
    # 注意：Windows 系统根证书里有 subject 为空的条目；subject 是 RDN 序列，逐层取。
    organizations = {
        value
        for entry in context.get_ca_certs()
        for rdn in (entry.get("subject") or ())
        for key, value in rdn
        if key == "organizationName"
    }
    assert "DFC test" in organizations


# ---------------------------------------------------------------------------
# 交给 nats-py：`tls=` 就是这个 SSLContext，且 `servers` 里已含集群落点。
# ---------------------------------------------------------------------------


class _FakeClient:
    """`_connect` 之后要用到的最小表面。"""

    max_payload = MAX_WIRE_MESSAGE_BYTES
    is_closed = False

    def __init__(self) -> None:
        self.options: dict[str, object] = {}

    def jetstream(self) -> object:
        return object()


def _patch_connect(monkeypatch: pytest.MonkeyPatch, calls: list[dict[str, object]]) -> None:
    async def fake_connect(**kwargs: object) -> _FakeClient:
        calls.append(kwargs)
        return _FakeClient()

    monkeypatch.setattr("nats.connect", fake_connect)


def test_connect_passes_tls_context_and_routes(
    monkeypatch: pytest.MonkeyPatch, pem_files: tuple[Path, Path, Path]
) -> None:
    ca_path, cert_path, key_path = pem_files
    monkeypatch.setenv("DFC_NATS_URL", "nats://10.0.0.1:4222")
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(ca_path))
    monkeypatch.setenv(NATS_TLS_CERT_ENV, str(cert_path))
    monkeypatch.setenv(NATS_TLS_KEY_ENV, str(key_path))
    monkeypatch.setenv(NATS_ROUTES_ENV, "10.0.0.2:6222, 10.0.0.1:4222,10.0.0.2:6222")

    calls: list[dict[str, object]] = []
    _patch_connect(monkeypatch, calls)
    bus = NatsBus()
    asyncio.run(bus._connect())

    assert len(calls) == 1
    kwargs = calls[0]
    assert isinstance(kwargs["tls"], ssl.SSLContext)
    assert kwargs["tls"].verify_mode == ssl.CERT_REQUIRED
    # `10.0.0.1:4222` 已在 URL 种子里，不再重复；路由归一化成 nats:// 前缀。
    assert kwargs["servers"] == ["nats://10.0.0.1:4222", "nats://10.0.0.2:6222"]
    # 首连关重连、连上后打开（D-071）——TLS 改动不能碰掉这条既有契约。
    assert kwargs["allow_reconnect"] is False
    assert bus._nc.options["allow_reconnect"] is True


def test_connect_fails_before_dial_when_tls_files_are_broken(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """证书路径错 ⇒ 不拨号、抛 `nats_tls_config`（不是 `nats_unreachable`）。"""
    monkeypatch.setenv("DFC_NATS_TLS_CA", str(tmp_path / "absent-ca.pem"))
    dialed: list[object] = []

    async def fake_connect(**kwargs: object) -> _FakeClient:  # pragma: no cover
        dialed.append(kwargs)
        return _FakeClient()

    monkeypatch.setattr("nats.connect", fake_connect)
    with pytest.raises(TransportError) as caught:
        asyncio.run(NatsBus()._connect())
    assert caught.value.kind == "nats_tls_config"
    assert dialed == []


# ---------------------------------------------------------------------------
# DFC_NATS_ROUTES
# ---------------------------------------------------------------------------


def test_routes_empty_means_no_extra_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _cluster_routes() == []
    monkeypatch.setenv(NATS_ROUTES_ENV, "   ")
    assert _cluster_routes() == []


def test_routes_normalized_and_deduped(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(NATS_ROUTES_ENV, "cnt1:6222,cnt2:6223,cnt1:6222,[::1]:6224")
    expected = [
        "nats://cnt1:6222",
        "nats://cnt2:6223",
        "nats://[::1]:6224",
    ]
    assert _cluster_routes() == expected
    # 公开名（task-136 约定）与内部实现同一份逻辑，避免两处口径分叉。
    assert cluster_routes() == expected
    assert cluster_routes("cnt3:6222") == ["nats://cnt3:6222"]


@pytest.mark.parametrize(
    "raw",
    [
        "cnt1",  # 少端口
        "cnt1:",  # 空端口
        "cnt1:0",  # 端口越界
        "cnt1:70000",
        "cnt1:62 22",  # 端口带空格
        "nats://cnt1:6222",  # 带 scheme
        "user@cnt1:6222",  # 带账号
    ],
)
def test_routes_bad_entry_is_rejected(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    monkeypatch.setenv(NATS_ROUTES_ENV, raw)
    with pytest.raises(TransportError) as caught:
        _cluster_routes()
    assert caught.value.kind == "nats_routes_config"
    assert NATS_ROUTES_ENV in str(caught.value)


def test_seeds_do_not_duplicate_url_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_NATS_URL", "nats://10.0.0.1:4222,nats://10.0.0.2:6222")
    monkeypatch.setenv(NATS_ROUTES_ENV, "10.0.0.2:6222,10.0.0.3:6222")
    assert NatsBus()._seeds() == [
        "nats://10.0.0.1:4222",
        "nats://10.0.0.2:6222",
        "nats://10.0.0.3:6222",
    ]
