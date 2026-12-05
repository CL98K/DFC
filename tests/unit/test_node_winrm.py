"""WinRM HTTPS 信任入口与 WinSW 固定生命周期入口（task-148 / 差异台账第 35 条）。

为什么存在：`windows/amd64` 现在恒为 `supported=false`、`available=false`，台账记的原因是
「WinRM HTTPS 传输与包内生命周期入口（WinSW）还没完成实现与验收」。这一批用例把「实现」
这一侧能自动验的部分钉成可重复的形状，把「未验收」留给 `deploy/evidence/task35-winrm-winlock.md`：

- **连不上就不连**：没登记指纹、指纹不符、自签未登记、空证书，一律拒绝，而且拒绝发生在
  发命令之前（`run_fixed`/`run_winsw` 要求先拿到 probe 结果）；
- **只走 HTTPS 5986**：端口、scheme、证书校验开关、Basic 四道门槛不可打折；
- **WinSW 定义只在闭集内**：id、可执行文件名、工作目录、日志目录、`startmode`、
  `stoptimeout`、`log mode` 越界即拒；模板摘要对不上即拒；
- **生命周期 argv 只有一种形状**：`<install_dir>\\services\\<id>.exe <action>`；
- **闸门不在这里翻**：`bootstrap.plan()` 对 `windows/amd64` 仍然 `supported=false`，
  而 `windows_chain_status()` 在真机证据没到位时必须自称未就绪。

不联网：TLS 只用本机回环 + 自签证书做一次真实握手；pywinrm 一律替身模块。
"""

from __future__ import annotations

import asyncio
import shutil
import socket
import ssl
import sys
import threading
import types
from pathlib import Path
from typing import Any

import pytest

from dfc.services.node import bootstrap, winrm, winsw

REPO_ROOT = Path(__file__).resolve().parents[2]

#: 形状合法但从未登记过的指纹。
STRANGER_PIN = "0123456789abcdef" * 4


# --------------------------------------------------------------------------- 工具


def _install_fake_pywinrm(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """把 `pywinrm` 换成记账用的替身：不建 socket，只验证我们怎么调它。"""
    seen: dict[str, Any] = {"init": None, "runs": [], "closed": None, "cleaned": None}

    class Protocol:
        def __init__(self, **kwargs: Any) -> None:
            seen["init"] = kwargs

        def open_shell(self) -> str:
            return "shell-1"

        def run_command(self, shell_id: str, command: str, arguments: list[str]) -> str:
            seen["runs"].append((shell_id, command, list(arguments)))
            return "cmd-1"

        def get_command_output(self, shell_id: str, command_id: str) -> tuple[bytes, bytes, int]:
            return (b"RUNNING\n", b"", 0)

        def cleanup_command(self, shell_id: str, command_id: str) -> None:
            seen["cleaned"] = (shell_id, command_id)

        def close_shell(self, shell_id: str) -> None:
            seen["closed"] = shell_id

    module = types.ModuleType("winrm")
    protocol = types.ModuleType("winrm.protocol")
    protocol.Protocol = Protocol  # type: ignore[attr-defined]
    module.protocol = protocol  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "winrm", module)
    monkeypatch.setitem(sys.modules, "winrm.protocol", protocol)
    return seen


@pytest.fixture()
def self_signed(tmp_path: Path) -> dict[str, Any]:
    """一张本机自签证书（SAN=localhost/127.0.0.1），用来验真实握手路径。"""
    crypto = pytest.importorskip("cryptography")
    x509 = crypto.x509
    oid = x509.oid.NameOID
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    import datetime as _dt

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(oid.COMMON_NAME, "dfc-node-11")])
    now = _dt.datetime.now(_dt.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - _dt.timedelta(days=1))
        .not_valid_after(now + _dt.timedelta(days=30))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.DNSName("localhost"), x509.IPAddress(__import__("ipaddress").IPv4Address("127.0.0.1"))]
            ),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    der = cert.public_bytes(serialization.Encoding.DER)
    cert_pem = tmp_path / "server.crt"
    key_pem = tmp_path / "server.key"
    cert_pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_pem.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    return {"der": der, "cert_pem": str(cert_pem), "key_pem": str(key_pem), "sha256": winrm.fingerprint(der)}


@pytest.fixture()
def tls_loopback(self_signed: dict[str, Any]) -> Any:
    """本机回环 TLS 服务端：接受握手、读一个字节、断开。只用于取 `getpeercert`。"""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(self_signed["cert_pem"], self_signed["key_pem"])
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(4)
    listener.settimeout(0.2)
    stop = threading.Event()

    def handle(conn: socket.socket) -> None:
        try:
            with context.wrap_socket(conn, server_side=True) as tls:
                tls.settimeout(0.5)
                try:
                    tls.recv(1)
                except OSError:
                    pass
        except (ssl.SSLError, OSError):
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except (socket.timeout, TimeoutError):
                continue
            except OSError:
                return
            threading.Thread(target=handle, args=(conn,), daemon=True).start()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield {"address": "127.0.0.1", "port": listener.getsockname()[1]}
    finally:
        stop.set()
        thread.join(timeout=2.0)
        listener.close()


def _endpoint(trust: winrm.Trust | None = None, address: str = "10.0.0.21") -> dict[str, Any]:
    return winrm.build_endpoint(
        {"transport": "winrm", "address": address, "port": winrm.WINRM_PORT},
        trust or winrm.Trust(pins=(STRANGER_PIN,)),
    )


# --------------------------------------------------------------- 信任锚：登记与端口


def test_trust_requires_registered_fingerprint() -> None:
    """没有登记指纹：不是「降级连接」，而是不连接。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({})
    assert err.value.code == "os.transport_unavailable"
    assert "没有登记" in err.value.message


@pytest.mark.parametrize("raw", ["", "   ", " , ; ", "\n"])
def test_empty_pin_list_is_not_a_trust_anchor(raw: str) -> None:
    """空白/分隔符组成的「登记值」等同于没登记，不能当成放行。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({winrm.PINNED_ENV: raw})
    assert err.value.code == "os.transport_unavailable"


def test_trust_accepts_colons_uppercase_and_dedups() -> None:
    """登记值允许从证书工具里直接粘贴（大写 + 冒号），重复项折叠。"""
    pretty = ":".join(["AB"] * 32)
    trust = winrm.load_trust({winrm.PINNED_ENV: f"{pretty},{pretty}"})
    assert trust.pins == ("ab" * 32,)
    assert trust.port == winrm.WINRM_PORT
    assert trust.registers("ab" * 32)


@pytest.mark.parametrize("raw", ["deadbeef", "zz" * 32, "ab" * 31])
def test_trust_rejects_malformed_fingerprint(raw: str) -> None:
    """形状不对的指纹不能「先放着」，那等于没校验。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({winrm.PINNED_ENV: raw})
    assert err.value.code == "os.transport_rejected"


@pytest.mark.parametrize("port", ["5985", "80", "0", "abc"])
def test_trust_rejects_every_port_but_5986(port: str) -> None:
    """WinRM 的 HTTP/5985 没有开关，直接拒。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({winrm.PINNED_ENV: "ab" * 32, winrm.PORT_ENV: port})
    assert err.value.code == "os.transport_rejected"


@pytest.mark.parametrize("timeout", ["0", "-5", "601", "abc"])
def test_trust_rejects_impossible_timeout(timeout: str) -> None:
    """超时必须是正的有限值，且不接受「十分钟」这种把控制面拖死的值。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({winrm.PINNED_ENV: "ab" * 32, winrm.TIMEOUT_ENV: timeout})
    assert err.value.code == "os.transport_rejected"


def test_trust_ca_file_must_be_absolute_and_exist(tmp_path: Path) -> None:
    """CA 只接受绝对路径且必须存在：相对路径会随 cwd 漂移。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.load_trust({winrm.PINNED_ENV: "ab" * 32, winrm.CA_ENV: "certs/ca.pem"})
    assert err.value.code == "os.transport_rejected"
    with pytest.raises(winrm.WinRmError) as err2:
        winrm.load_trust({winrm.PINNED_ENV: "ab" * 32, winrm.CA_ENV: str(tmp_path / "absent.pem")})
    assert err2.value.code == "os.transport_unavailable"


def test_ca_context_verifies_chain_when_ca_given(self_signed: dict[str, Any]) -> None:
    """给了 CA 就要做链 + 主机名校验；不给 CA 时身份完全由指纹承担。"""
    pinned = winrm.Trust(pins=("ab" * 32,), ca_file=self_signed["cert_pem"])
    context, chain = winrm._client_context(pinned)
    assert chain is True
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    no_ca, chain2 = winrm._client_context(winrm.Trust(pins=("ab" * 32,)))
    assert chain2 is False
    assert no_ca.verify_mode == ssl.CERT_NONE


def test_trust_status_is_read_only_and_non_raising() -> None:
    """自检入口不抛错：它要能出现在只读状态接口里。"""
    bad = winrm.trust_status({})
    assert bad["configured"] is False and "reason" in bad
    good = winrm.trust_status({winrm.PINNED_ENV: "ab" * 32})
    assert good["configured"] is True and len(good["pins"]) == 1


# --------------------------------------------------------------- 端点：只走 5986/https


def test_endpoint_is_https_5986_with_validation() -> None:
    endpoint = _endpoint()
    assert endpoint["url"] == "https://10.0.0.21:5986/wsman"
    assert endpoint["scheme"] == "https"
    assert endpoint["port"] == winrm.WINRM_PORT
    assert endpoint["server_cert_validation"] == "validate"
    assert endpoint["verify_hostname"] is True
    assert endpoint["basic_allowed"] is False
    assert list(endpoint["pinned_sha256"]) == [STRANGER_PIN]


@pytest.mark.parametrize(
    "target",
    [
        {"transport": "ssh", "address": "10.0.0.21"},
        {"transport": "winrm", "address": ""},
        {"transport": "winrm", "address": "10.0.0.21", "port": 5985},
        {"transport": "http", "address": "10.0.0.21"},
    ],
)
def test_endpoint_rejects_wrong_transport_address_or_port(target: dict[str, Any]) -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winrm.build_endpoint(target, winrm.Trust(pins=(STRANGER_PIN,)))
    assert err.value.code in {"os.transport_rejected", "os.target_unverified"}


@pytest.mark.parametrize(
    "mutation",
    [
        {"scheme": "http"},
        {"port": 5985},
        {"server_cert_validation": "ignore"},
        {"verify_hostname": False},
        {"basic_allowed": True},
        {"url": "https://10.0.0.21/wsman"},
    ],
)
def test_assert_secure_endpoint_rejects_every_weakening(mutation: dict[str, Any]) -> None:
    """端点守卫独立可测：任何一处放松都必须是 `os.transport_rejected`。"""
    endpoint = _endpoint()
    endpoint.update(mutation)
    with pytest.raises(winrm.WinRmError) as err:
        winrm.assert_secure_endpoint(endpoint)
    assert err.value.code == "os.transport_rejected"


# --------------------------------------------------------------- 证书：自签必须登记


def test_fingerprint_of_empty_certificate_rejected() -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winrm.fingerprint(b"")
    assert err.value.code == "os.transport_unverified"


def test_self_signed_certificate_must_be_registered(self_signed: dict[str, Any]) -> None:
    """自签证书未登记：拒；登记了才放行——这就是「自签或换证」的唯一闸门。"""
    trust = winrm.Trust(pins=(STRANGER_PIN,))
    with pytest.raises(winrm.WinRmError) as err:
        winrm.verify_peer_certificate(self_signed["der"], trust)
    assert err.value.code == "os.transport_unverified"
    assert "未登记" in err.value.message

    facts = winrm.verify_peer_certificate(
        self_signed["der"], winrm.Trust(pins=(self_signed["sha256"],))
    )
    assert facts["pinned"] is True
    assert facts["fingerprint"] == self_signed["sha256"]
    assert facts["self_signed"] is True
    assert "dfc-node-11" in str(facts["subject"])


def test_certificate_facts_survive_unparsable_der() -> None:
    """解析不了 DER 时不能崩：指纹已经够做核验了，facts 只是补充信息。"""
    facts = winrm.certificate_facts(b"\x00\x01\x02")
    assert facts["parsed"] is False and "parse_error" in facts


def test_probe_accepts_registered_self_signed_loopback(
    self_signed: dict[str, Any], tls_loopback: dict[str, Any]
) -> None:
    """真实握手路径（本机回环）：取到 DER、指纹命中、标明链未校验。"""
    probe = winrm.probe_peer_certificate(
        tls_loopback["address"],
        tls_loopback["port"],
        trust=winrm.Trust(pins=(self_signed["sha256"],)),
        timeout=5.0,
        server_hostname="localhost",
    )
    assert probe["pinned"] is True
    assert probe["fingerprint"] == self_signed["sha256"]
    assert probe["self_signed"] is True
    assert probe["chain_checked"] is False
    assert probe["tls_version"].startswith("TLSv1")


def test_probe_rejects_unregistered_loopback_certificate(
    self_signed: dict[str, Any], tls_loopback: dict[str, Any]
) -> None:
    """同一台目标、换了一张没登记的证书：握手能完成，但我们仍拒（这是重点）。"""
    with pytest.raises(winrm.WinRmError) as err:
        winrm.probe_peer_certificate(
            tls_loopback["address"],
            tls_loopback["port"],
            trust=winrm.Trust(pins=(STRANGER_PIN,)),
            timeout=5.0,
            server_hostname="localhost",
        )
    assert err.value.code == "os.transport_unverified"


def test_probe_maps_connection_failure() -> None:
    """连不上是「结果不明」之外的传输失败，错误码不能是「证书未登记」。"""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    with pytest.raises(winrm.WinRmError) as err:
        winrm.probe_peer_certificate(
            "127.0.0.1", port, trust=winrm.Trust(pins=("ab" * 32,)), timeout=2.0
        )
    assert err.value.code == "os.transport_failed"


# --------------------------------------------------------------- 固定命令执行


def test_run_fixed_requires_probe_result() -> None:
    """没有 probe 结果就不发命令：pywinrm 里补不了指纹校验。"""
    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_fixed(
                endpoint=_endpoint(),
                username="dfc",
                password="pw",
                program=r"C:\dfc-node\services\dfc-worker.exe",
                arguments=["status"],
            )
        )
    assert err.value.code == "os.transport_unverified"


@pytest.mark.parametrize(
    "arguments",
    [
        "start && calc",
        ["install", "&", "whoami"],
        ["uninstall\r\nRemove-Item -Recurse C:\\"],
        ["stop;shutdown /r"],
    ],
)
def test_run_fixed_rejects_shell_metacharacters(arguments: Any) -> None:
    """参数是「程序+参数」，不接受整串命令行——否则闭集就漏了。"""
    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_fixed(
                endpoint=_endpoint(),
                username="dfc",
                password="pw",
                program=r"C:\dfc-node\services\dfc-worker.exe",
                arguments=arguments,
                pin_checked={"pinned": True},
            )
        )
    assert err.value.code == "os.command_rejected"


def test_run_fixed_requires_credentials() -> None:
    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_fixed(
                endpoint=_endpoint(),
                username="",
                password="pw",
                program=r"C:\dfc-node\services\dfc-worker.exe",
                arguments=[],
                pin_checked={"pinned": True},
            )
        )
    assert err.value.code == "os.credential_missing"


def test_run_fixed_without_pywinrm_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    """缺 pywinrm 时报「没装」，并且明说拒绝降级。"""
    monkeypatch.setitem(sys.modules, "winrm", None)
    monkeypatch.setitem(sys.modules, "winrm.protocol", None)
    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_fixed(
                endpoint=_endpoint(),
                username="dfc",
                password="pw",
                program=r"C:\dfc-node\services\dfc-worker.exe",
                arguments=["status"],
                pin_checked={"pinned": True},
            )
        )
    assert err.value.code == "os.transport_unavailable"
    assert "拒绝降级" in err.value.message


def test_run_fixed_uses_validate_ntlm_and_ca_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """替身 pywinrm：确认我们传的是 validate + ntlm + CA，且命令是程序+参数。"""
    seen = _install_fake_pywinrm(monkeypatch)
    ca = tmp_path / "ca.pem"
    ca.write_text("-----BEGIN CERTIFICATE-----\n", encoding="utf-8")
    endpoint = _endpoint(winrm.Trust(pins=("ab" * 32,), ca_file=str(ca)))

    result = asyncio.run(
        winrm.run_fixed(
            endpoint=endpoint,
            username="dfc",
            password="pw",
            program=r"C:\dfc-node\services\dfc-worker.exe",
            arguments=["status"],
            pin_checked={"pinned": True},
            timeout=30,
        )
    )
    assert result.status == 0
    assert result.stdout == "RUNNING\n"
    init = seen["init"]
    assert init["server_cert_validation"] == "validate"
    assert init["ca_trust_path"] == str(ca)
    assert init["transport"] == "ntlm"
    assert init["endpoint"] == "https://10.0.0.21:5986/wsman"
    assert init["read_timeout_sec"] == 30
    assert seen["runs"] == [
        ("shell-1", r"C:\dfc-node\services\dfc-worker.exe", ["status"])
    ]
    assert seen["closed"] == "shell-1"
    assert seen["cleaned"] == ("shell-1", "cmd-1")


def test_run_fixed_maps_client_error_to_unknown_outcome(monkeypatch: pytest.MonkeyPatch) -> None:
    """连接/认证失败不能让调用方以为「肯定没执行」——状态是 unknown。"""

    class Boom:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def open_shell(self) -> str:
            raise OSError("connection refused")

    protocol = types.ModuleType("winrm.protocol")
    protocol.Protocol = Boom  # type: ignore[attr-defined]
    module = types.ModuleType("winrm")
    module.protocol = protocol  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "winrm", module)
    monkeypatch.setitem(sys.modules, "winrm.protocol", protocol)

    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_fixed(
                endpoint=_endpoint(),
                username="dfc",
                password="pw",
                program=r"C:\dfc-node\services\dfc-worker.exe",
                arguments=["install"],
                pin_checked={"pinned": True},
            )
        )
    assert err.value.code == "os.transport_failed"
    assert err.value.state == "unknown"


def test_run_winsw_only_uses_fixed_entrypoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """`run_winsw` 的 argv 完全来自 `lifecycle_argv`，调用方无从拼命令行。"""
    recorded: dict[str, Any] = {}

    async def fake_run_fixed(**kwargs: Any) -> winrm.CommandResult:
        recorded.update(kwargs)
        return winrm.CommandResult(status=0, stdout="installed")

    monkeypatch.setattr(winrm, "run_fixed", fake_run_fixed)
    result = asyncio.run(
        winrm.run_winsw(
            endpoint=_endpoint(),
            username="dfc",
            password="pw",
            component="worker",
            action="install",
            install_dir=r"C:\dfc-node",
            pin_checked={"pinned": True},
        )
    )
    assert result.stdout == "installed"
    assert recorded["program"] == r"C:\dfc-node\services\dfc-worker.exe"
    assert recorded["arguments"] == ["install"]
    assert recorded["username"] == "dfc"
    assert recorded["pin_checked"] == {"pinned": True}
    assert recorded["endpoint"]["port"] == winrm.WINRM_PORT


def test_run_winsw_rejects_unknown_action(monkeypatch: pytest.MonkeyPatch) -> None:
    """动作闭集在调 `run_fixed` 之前就拦住，不会走到网络层。"""

    async def boom(**kwargs: Any) -> winrm.CommandResult:  # pragma: no cover - 不该被调
        raise AssertionError("不该走到 run_fixed")

    monkeypatch.setattr(winrm, "run_fixed", boom)
    with pytest.raises(winrm.WinRmError) as err:
        asyncio.run(
            winrm.run_winsw(
                endpoint=_endpoint(),
                username="dfc",
                password="pw",
                component="worker",
                action="restart",
                install_dir=r"C:\dfc-node",
                pin_checked={"pinned": True},
            )
        )
    assert err.value.code == "os.command_rejected"


# --------------------------------------------------------------- WinSW 模板与定义


def _render_reference(component: str, install_dir: str = r"C:\dfc-node") -> str:
    """按参考模板渲染一份定义（与 servicectl 生成物同形）。"""
    template = winsw.template_path(REPO_ROOT).read_text(encoding="utf-8")
    return winsw.render(
        template,
        service_id=winsw.SERVICE_IDS[component],
        name=f"DFC node {component}",
        description=f"DFC node {component} service",
        executable="\\".join([install_dir, *winsw.EXPECTED_EXECUTABLES[component]]),
        working_directory=install_dir,
        log_path=f"{install_dir}\\logs",
    )


def test_template_digest_matches_registered_sums() -> None:
    """仓库里的模板必须与 SHA256SUMS 一致，且占位符齐全。"""
    facts = winsw.verify_template(REPO_ROOT)
    assert facts["sha256"] == facts["expected"]
    assert facts["missing_tokens"] == []


def test_template_missing_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_template(tmp_path)
    assert err.value.code == "os.target_unverified"
    assert "模板缺失" in err.value.message


def test_template_without_checksum_is_rejected(tmp_path: Path) -> None:
    """没有登记摘要的模板不能用：否则「校验过」是假的。"""
    deploy = tmp_path / "deploy" / "winsw"
    deploy.mkdir(parents=True)
    (deploy / winsw.TEMPLATE_NAME).write_text(
        winsw.template_path(REPO_ROOT).read_text(encoding="utf-8"), encoding="utf-8"
    )
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_template(tmp_path)
    assert err.value.code == "os.target_unverified"
    assert "没有登记" in err.value.message


def test_tampered_template_is_rejected(tmp_path: Path) -> None:
    """摘要对不上就是被改过——哪怕只多一个换行。"""
    deploy = tmp_path / "deploy" / "winsw"
    deploy.mkdir(parents=True)
    (deploy / winsw.TEMPLATE_NAME).write_text(
        winsw.template_path(REPO_ROOT).read_text(encoding="utf-8") + "\n", encoding="utf-8"
    )
    original = winsw.template_digest(winsw.template_path(REPO_ROOT))
    (deploy / winsw.SUMS_NAME).write_text(
        f"{original}  {winsw.TEMPLATE_NAME}\n", encoding="utf-8"
    )
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_template(tmp_path)
    assert err.value.code == "os.target_unverified"
    assert "摘要不符" in err.value.message


def test_template_missing_token_is_rejected(tmp_path: Path) -> None:
    """摘要对得上但少了占位符：渲染会静默丢字段，同样要拒。"""
    deploy = tmp_path / "deploy" / "winsw"
    deploy.mkdir(parents=True)
    text = winsw.template_path(REPO_ROOT).read_text(encoding="utf-8")
    text = text.replace("  <logpath>@@LOGPATH@@</logpath>\n", "")
    target = deploy / winsw.TEMPLATE_NAME
    target.write_text(text, encoding="utf-8")
    (deploy / winsw.SUMS_NAME).write_text(
        f"{winsw.template_digest(target)}  {winsw.TEMPLATE_NAME}\n", encoding="utf-8"
    )
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_template(tmp_path)
    assert err.value.code == "os.target_unverified"
    assert "@@LOGPATH@@" in err.value.message


def test_reference_template_renders_each_service() -> None:
    """三份定义都能从参考模板渲染出来，且不带残留占位符。"""
    for component in winsw.SERVICE_IDS:
        rendered = _render_reference(component)
        assert "@@" not in rendered
        facts = winsw.verify_service_xml(
            rendered, install_dir=r"C:\dfc-node", component=component
        )
        assert facts["id"] == winsw.SERVICE_IDS[component]
        assert facts["startmode"] == "Manual"
        assert facts["executable"] == "\\".join(
            [r"C:\dfc-node", *winsw.EXPECTED_EXECUTABLES[component]]
        )
        assert facts["logpath"] == r"C:\dfc-node\logs"
        assert facts["stoptimeout"] == "60sec"


def test_reference_template_agrees_with_servicectl_output() -> None:
    """交叉校验：真实生成器（servicectl）产出的三份定义必须通过同一套校验。"""
    from dfc.cli import servicectl

    definitions = servicectl.render_service_definitions(r"C:\dfc-node", "windows")
    for name, component in (
        ("dfc-nats.xml", "nats"),
        ("dfc-worker.xml", "worker"),
        ("dfc-report.xml", "report"),
    ):
        facts = winsw.verify_service_xml(
            definitions[name], install_dir=r"C:\dfc-node", component=component
        )
        assert facts["id"] == winsw.SERVICE_IDS[component]
        assert facts["startmode"] == "Manual"
        assert facts["executable"].endswith("\\".join(winsw.EXPECTED_EXECUTABLES[component]))
        rendered_facts = winsw.verify_service_xml(
            _render_reference(component), install_dir=r"C:\dfc-node", component=component
        )
        assert rendered_facts["logpath"] == facts["logpath"]


@pytest.mark.parametrize(
    "old,new",
    [
        ("<id>dfc-worker</id>", "<id>dfc-nats</id>"),
        (
            r"<executable>C:\dfc-node\bin\dfc-worker.exe</executable>",
            r"<executable>C:\other\bin\dfc-worker.exe</executable>",
        ),
        (
            r"<workingdirectory>C:\dfc-node</workingdirectory>",
            r"<workingdirectory>C:\dfc-node\..\windows</workingdirectory>",
        ),
        (r"<logpath>C:\dfc-node\logs</logpath>", r"<logpath>C:\dfc-node\..\logs</logpath>"),
        ("<startmode>Manual</startmode>", "<startmode>Automatic</startmode>"),
        ("<stoptimeout>60sec</stoptimeout>", "<stoptimeout>sixty</stoptimeout>"),
        ('<log mode="roll"/>', '<log mode="nuke"/>'),
        ("<service>", "<configuration>"),
    ],
)
def test_service_definition_out_of_contract_is_rejected(old: str, new: str) -> None:
    """定义越界即拒：id/可执行/工作目录/日志/自启/超时/日志模式，各有各的理由。"""
    rendered = _render_reference("worker")
    assert old in rendered
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_service_xml(
            rendered.replace(old, new), install_dir=r"C:\dfc-node", component="worker"
        )
    assert err.value.code == "os.target_unverified"


def test_service_definition_malformed_xml_is_rejected() -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winsw.verify_service_xml(
            _render_reference("worker") + "<", install_dir=r"C:\dfc-node", component="worker"
        )
    assert err.value.code == "os.target_unverified"
    assert "XML" in err.value.message


def test_lifecycle_argv_has_exactly_one_shape() -> None:
    """`<install_dir>\\services\\<id>.exe <action>`，参数个数与内容都固定。"""
    for component in winsw.SERVICE_IDS:
        for action in winsw.ACTIONS:
            argv = winsw.lifecycle_argv(component, action, install_dir=r"C:\dfc-node")
            assert argv == [
                "\\".join([r"C:\dfc-node", "services", f"{winsw.SERVICE_IDS[component]}.exe"]),
                action,
            ]


@pytest.mark.parametrize("action", ["restart", "INSTALL", "", "install --force"])
def test_lifecycle_argv_rejects_unknown_action(action: str) -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winsw.lifecycle_argv("worker", action, install_dir=r"C:\dfc-node")
    assert err.value.code == "os.command_rejected"


def test_lifecycle_argv_rejects_unknown_component() -> None:
    with pytest.raises(winrm.WinRmError) as err:
        winsw.lifecycle_argv("postgres", "install", install_dir=r"C:\dfc-node")
    assert err.value.code == "os.command_rejected"


@pytest.mark.parametrize(
    "install_dir",
    ["", "dfc-node", r"C:\dfc-node\..\x", r"C:\dfc-node;calc", r"\\server\share"],
)
def test_install_dir_must_be_a_clean_drive_path(install_dir: str) -> None:
    """根目录不干净就不能拼命令行：这是 argv 注入的最后一道。"""
    with pytest.raises(winrm.WinRmError) as err:
        winsw.lifecycle_argv("worker", "install", install_dir=install_dir)
    assert err.value.code == "os.target_unverified"


def test_install_dir_forward_slashes_are_normalized() -> None:
    """`C:/dfc-node` 不拒，但拼出来必须是反斜杠形状——不留两种写法。"""
    argv = winsw.lifecycle_argv("worker", "install", install_dir="C:/dfc-node")
    assert argv == [r"C:\dfc-node\services\dfc-worker.exe", "install"]


def test_order_stops_worker_before_nats() -> None:
    """worker 停的时候会带走它拉起的 nats，所以必须先停 worker。"""
    assert winsw.ORDERS["install"] == ("nats", "worker", "report")
    assert winsw.ORDERS["stop"] == ("worker", "report", "nats")
    assert winsw.ORDERS["uninstall"] == ("report", "worker", "nats")
    assert set(winsw.ORDERS) == set(winsw.ACTIONS)


# --------------------------------------------------------------- 闸门：仍是 supported=false


def test_plan_keeps_windows_amd64_unsupported() -> None:
    """本卡不翻闸：plan() 对 windows/amd64 仍然 reported supported=false / available=false。"""
    plan = bootstrap.plan(
        {"id": "node_win_1", "name": "win-1", "os": "windows", "arch": "amd64"}
    )
    assert plan["platform"]["supported"] is False
    assert "WinSW" in plan["platform"]["reason"]
    bundle = plan["source_bundle"]
    assert bundle["available"] is False
    assert bundle["sha256"] is None and bundle["size_bytes"] is None
    assert "WinRM 未实现" in bundle["message"]


def test_chain_status_blocked_on_repo_state() -> None:
    """仓库当前状态：模板已登记、证据未执行、指纹未配置 → 未就绪。"""
    status = bootstrap.windows_chain_status(root=REPO_ROOT)
    assert status["supported"] is False
    assert status["ready"] is False
    assert status["checks"]["winsw_template"]["verified"] is True
    joined = " | ".join(status["blocked_by"])
    assert "winrm_trust" in joined
    assert "winlock_evidence" in joined


def test_shipped_evidence_template_does_not_claim_done() -> None:
    """模板里可以「写到」结论行作为填写说明，但不能出现整行 done。"""
    text = (REPO_ROOT / "deploy" / "evidence" / "task35-winrm-winlock.md").read_text(
        encoding="utf-8"
    )
    assert not any(line.strip() == bootstrap.EVIDENCE_DONE_MARKER for line in text.splitlines())
    evidence = bootstrap.windows_chain_status(root=REPO_ROOT)["checks"]["winlock_evidence"]
    assert evidence["exists"] is True
    assert evidence["executed"] is False


def test_chain_status_ready_only_with_trust_template_and_done_line(tmp_path: Path) -> None:
    deploy = tmp_path / "deploy"
    deploy.mkdir()
    shutil.copytree(winsw.template_path(REPO_ROOT).parent, deploy / "winsw")
    evidence = deploy / "evidence" / "task35-winrm-winlock.md"
    evidence.parent.mkdir()
    evidence.write_text("真机执行结论: 未执行\n", encoding="utf-8")
    env = {winrm.PINNED_ENV: "ab" * 32}

    not_yet = bootstrap.windows_chain_status(environ=env, root=tmp_path)
    assert not_yet["ready"] is False
    assert any(item.startswith("winlock_evidence") for item in not_yet["blocked_by"])
    assert len(not_yet["blocked_by"]) == 1

    evidence.write_text(
        f"真机执行结论: 未执行\n{bootstrap.EVIDENCE_DONE_MARKER}\n", encoding="utf-8"
    )
    ready = bootstrap.windows_chain_status(environ=env, root=tmp_path)
    assert ready["ready"] is True
    assert ready["blocked_by"] == []
    assert ready["supported"] is False, "自检通过也不自动翻闸"
