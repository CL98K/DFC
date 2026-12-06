"""`deploy/nats/conf/nats-linux.secure.conf` 的真 broker 演练（D-231 ②）。

这份加固模板（服务端 TLS + 三账号认证 + 主题 ACL）此前只做过文本审阅，没有任何测试能证明
「照它启动的 broker 真的按模板意图工作」。本文件在**真 nats-server**上逐条验证它：

1. 带 CA 的 TLS 客户端能以 `dfc-api` 账号连上；
2. 明文客户端被拒（INFO 宣称 `tls_required`，裸 socket 发 `CONNECT` 会被直接断开）；
3. 错口令被拒（`Authorization Violation` + broker 日志 `authentication error`）；
4. `dfc-observer` 向执行流发布被拒，且**不断连接**（subject 级 ACL，不是断连式）；
5. `dfc-observer` 能订阅 `dfc.exec.>` 并收到 `dfc-api` 发布的消息（只读账号真的只读可看）；
6. DFC 的 `NatsBus` 在**没有**配 `DFC_NATS_TLS_CA`/凭据时连不上这个 broker——客户端已有参数
   通道但默认不猜，所以不配这几项时模板仍是**待启用**，不是已生效；
7. EOF 记账用的 KV 桶（历史缺陷，**已修复**）：模板早先写的 `"$KV.DFC_EXEC_*>"` 不是合法
   NATS 通配（通配必须是**整 token** 的 `*` 或 `>`），于是 `$KV.DFC_EXEC_<id>_EOF.<key>`
   永不匹配 → 启用本模板后 DFC 的 EOF 记账（`dfc/runtime/transport/nats_backend.py:_eof_kv`）
   必被拒。手工 A/B 实测：`$KV.DFC_EXEC_*>` 与 `$KV.DFC_EXEC_>` 下 `put` 都被拒，只有
   `$KV.>` 成功（`put` → `rev=1`），可见「按桶名前缀授权」在 NATS ACL 里无法表达。
   现模板已把 api/worker 两个平台账号的 KV 权限放宽为 `$KV.>`（observer 仍无 KV 权限），
   因此本条是**正向**演练：`create_key_value` + `put` + `get` 必须成功。
8. 配好 CA 与凭据后 `NatsBus` 真能连上：`dfc-api`/`dfc-worker` 走 TLS 完成 KV 写入，
   `dfc-observer` 只能连不能写（写被服务端 ACL 拒），错口令被拒——注意 nats-py 会把
   「凭据被拒」重试到 `NoServersError()`，客户端只报 `nats_unreachable` 并附歧义提示，
   真实拒绝证据在 broker 日志的 `authentication error`。

## broker 从哪来（本机环境）

Windows 侧 pytest 驱动 WSL `Ubuntu-20.04` 里 LEAD 预装的 `/usr/local/bin/nats-server`
（v2.10.22，`--version` 在 fixture 里钉死）。WSL2 的 localhost 转发在本机不通，所以客户端
连 WSL 的 `172.x` 地址（`hostname -I` 第一个），不连 127.0.0.1。

证书用 `cryptography` 现场生成（CA + 服务端证书，SAN 含 `localhost`/`127.0.0.1`/WSL IP），
不依赖 `openssl` CLI（Windows 侧没有）。模板**只读**：复制到 `tmp_path` 后再改（只改端口、
监控口、`store_dir`、证书路径、三个口令占位），仓库里的 `deploy/nats/conf/*.conf` 一字不动；
任何一处待替换的片段找不到都会直接失败，而不是静默跳过。

## 为什么要一个环境开关

本文件会起真进程、监听端口、写 WSL `/tmp`。它不属于默认回归集（默认回归不依赖 WSL 与
真 broker），因此**只有显式设置 `DFC_NATS_DRILL=1` 时才运行**；其余情况整个模块 skip。
这是本文件唯一的 skip 理由：未设开关时它跑不了，而设了开关就**必须 8 条全绿**。

跑法（Windows + MSYS bash）::

    DFC_NATS_DRILL=1 python -m pytest tests/integration/test_nats_secure_drill.py -p no:randomly

## 边界（诚实说明）

- 不联网、不下载二进制：用 WSL 里预装的 nats-server，版本在 fixture 里断言为 2.10.22。
- 未覆盖：真机 systemd 单元、`tls { verify: true }`（双向 TLS 要求客户端证书，而客户端只支持
  服务端校验与 CA，未实现客户端证书）、`cluster`/`routes` 段（模板里整段是注释）、
  bcrypt 口令写法、`password_file` 轮换。
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
#: 本机 LEAD 预装的 broker 版本（`/usr/local/bin/nats-server`）。
NATS_VERSION = "2.10.22"
DEFAULT_DISTRO = "Ubuntu-20.04"
DEFAULT_BINARY = "/usr/local/bin/nats-server"
TEMPLATE = REPO / "deploy" / "nats" / "conf" / "nats-linux.secure.conf"

API_PASSWORD = "Drill-Api-9f2c7b41"
WORKER_PASSWORD = "Drill-Worker-3a8e5d02"
OBSERVER_PASSWORD = "Drill-Observer-6c1b4e93"

pytestmark = pytest.mark.skipif(
    os.environ.get("DFC_NATS_DRILL") != "1",
    reason="真 broker 演练需要起 nats-server 并监听端口；设 DFC_NATS_DRILL=1 开启",
)


# ---------------------------------------------------------------- 工具


def _decode(raw: bytes) -> str:
    """`wsl.exe` 的子进程输出可能是 UTF-8，也可能被转成 UTF-16LE。"""
    if b"\x00" in raw:
        return raw.decode("utf-16-le", errors="replace")
    return raw.decode("utf-8", errors="replace")


def _wsl(*args: str, input_text: str | None = None, timeout: float = 60.0) -> subprocess.CompletedProcess:
    distro = os.environ.get("DFC_NATS_WSL_DISTRO", DEFAULT_DISTRO)
    return subprocess.run(
        ["wsl.exe", "-d", distro, "-u", "root", "--", *args],
        input=input_text.encode("utf-8") if input_text is not None else None,
        capture_output=True,
        timeout=timeout,
    )


def _wsl_text(*args: str) -> str:
    return _decode(_wsl(*args).stdout)


def _wsl_ip() -> str:
    """取 WSL 的 172.x 地址（`hostname -I` 里第一个）。"""
    for token in _wsl_text("hostname", "-I").split():
        if token.startswith("172."):
            return token
    raise AssertionError("WSL 没有 172.x 地址，Windows 连不上")


def _wsl_free_port() -> int:
    text = _wsl_text(
        "python3",
        "-c",
        "import socket;s=socket.socket();s.bind(('0.0.0.0',0));print(s.getsockname()[1]);s.close()",
    ).strip()
    return int(text.splitlines()[-1])


def _to_wsl_path(path: Path) -> str:
    """`C:\\Users\\...` → `/mnt/c/Users/...`（broker 与配置都在 WSL 里读）。"""
    text = Path(path).resolve().as_posix()
    drive, rest = text[0].lower(), text[2:]
    if len(text) < 3 or text[1] != ":":
        raise AssertionError(f"不是 Windows 绝对路径：{path}")
    return f"/mnt/{drive}{rest}"


def _read_info(host: str, port: int, timeout: float = 15.0) -> dict:
    """等 broker 起来并返回它第一条 INFO（明文，TLS 握手之前）。"""
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2) as sock:
                data = b""
                while not data.endswith(b"\r\n"):
                    chunk = sock.recv(1)
                    if not chunk:
                        raise ConnectionError("broker 在 INFO 之前就断开")
                    data += chunk
                return json.loads(data.decode().split("INFO ", 1)[1])
        except Exception as exc:  # 端口还没起来
            last = exc
            time.sleep(0.1)
    raise AssertionError(f"broker 在 {timeout}s 内没有监听 {host}:{port}（{last!r}）")


def _plaintext_attempt(host: str, port: int) -> bytes:
    """按明文协议发 CONNECT + PING，返回 broker 回给我们的原始字节。"""
    with socket.create_connection((host, port), timeout=3) as sock:
        data = b""
        while not data.endswith(b"\r\n"):
            chunk = sock.recv(1)
            if not chunk:
                # 对端在 INFO 行结束前就关了连接：必须退出循环。早前这里是
                # `data += sock.recv(1)`，EOF 时 recv 立刻返回 b"" 且永不结束，
                # 演练会卡死到作业超时，而不是给出可读的失败。
                raise ConnectionError(
                    f"broker 在 INFO 行结束前就断开（已收到 {data[:80]!r}）"
                )
            data += chunk
        assert b"INFO " in data, data[:80]
        sock.sendall(b"CONNECT {}\r\nPING\r\n")
        sock.settimeout(3)
        reply = b""
        while True:
            try:
                chunk = sock.recv(1024)
            except socket.timeout:
                break
            if not chunk:
                break
            reply += chunk
        return reply


def _ca_context(ca: Path) -> ssl.SSLContext:
    return ssl.create_default_context(cafile=str(ca))


def _run(coro):
    """Windows 上 nats-py 需要 Selector 事件循环（默认 Proactor 连不上）。"""
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro)


def _generate_certs(cert_dir: Path, host_ips: list[str]) -> None:
    """生成 CA 与服务端证书（不依赖 openssl CLI）。

    Python 3.13 的 ssl 要求签发证书带 Authority Key Identifier，否则客户端校验证书时会
    报 `Missing Authority Key Identifier`——这是本演练第一版踩过的坑。
    """
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    now = datetime.now(timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "DFC Drill CA")])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=2))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )

    server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    san = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    san.extend(x509.IPAddress(ipaddress.ip_address(ip)) for ip in host_ips if ip != "127.0.0.1")
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "nats-server")]))
        .issuer_name(ca_cert.subject)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=2))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=True,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectAlternativeName(san), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(server_key.public_key()), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False
        )
        .sign(ca_key, hashes.SHA256())
    )

    cert_dir.mkdir(parents=True, exist_ok=True)
    (cert_dir / "ca.key").write_bytes(
        ca_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    (cert_dir / "ca.crt").write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    (cert_dir / "server.key").write_bytes(
        server_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    (cert_dir / "server.crt").write_bytes(server_cert.public_bytes(serialization.Encoding.PEM))


def _log(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


# ---------------------------------------------------------------- fixture


@pytest.fixture(scope="module")
def broker(tmp_path_factory):
    nats = pytest.importorskip("nats")

    if os.name != "nt":
        pytest.skip("本演练用 Windows 侧 pytest 驱动 WSL 内的 nats-server（本机环境）")
    if shutil.which("wsl.exe") is None:
        pytest.skip("找不到 wsl.exe，无法起真 broker")

    distro = os.environ.get("DFC_NATS_WSL_DISTRO", DEFAULT_DISTRO)
    binary = os.environ.get("DFC_NATS_SERVER_BIN", DEFAULT_BINARY)
    if _wsl("test", "-x", binary).returncode != 0:
        pytest.skip(f"WSL {distro} 里没有可执行的 nats-server：{binary}")
    version = _wsl_text(binary, "--version")
    assert NATS_VERSION in version, version

    host = _wsl_ip()
    tmp = tmp_path_factory.mktemp("natsdrill")

    # 1) 证书：CA + 服务端证书（SAN 含 localhost / 127.0.0.1 / WSL IP）
    cert_dir = tmp / "cert"
    _generate_certs(cert_dir, ["127.0.0.1", host])

    # 2) 模板副本：只改端口 / 监控口 / store_dir / 证书路径 / 三个口令占位；
    #    改不到就失败（防模板漂移）。路径要转成 WSL 能读的 /mnt/c/...。
    port, monitor = _wsl_free_port(), _wsl_free_port()
    while monitor == port:
        monitor = _wsl_free_port()
    token = uuid.uuid4().hex[:12]
    store_wsl = f"/tmp/dfc-secure-{token}"
    log = tmp / "broker.log"
    pidfile = f"/tmp/dfc-secure-{token}.pid"
    conf_text = TEMPLATE.read_text(encoding="utf-8")

    def swap(old: str, new: str) -> str:
        nonlocal conf_text
        assert conf_text.count(old) == 1, f"模板里 {old!r} 应恰好出现一次（模板漂移了？）"
        conf_text = conf_text.replace(old, new)
        return conf_text

    def swap_line(key: str, value: str) -> str:
        """换掉以 `key` 开头的**有效行**的值。

        不能直接 `str.replace`：注释里也成段提到同样的路径/端口（例如监控口绑回环、
        证书该放哪），整体替换会连注释一起改，也数不出「恰好一次」。
        """
        nonlocal conf_text
        lines = conf_text.splitlines(keepends=True)
        hits = 0
        for index, line in enumerate(lines):
            stripped = line.lstrip()
            if stripped.startswith("#") or not stripped.startswith(key):
                continue
            indent = line[: len(line) - len(stripped)]
            lines[index] = f"{indent}{key}{value}\n"
            hits += 1
        assert hits == 1, f"模板里以 {key!r} 开头的有效行应恰好一行，实际 {hits}"
        conf_text = "".join(lines)
        return conf_text

    swap_line("port:", f" {port}")
    swap_line("http:", f' "127.0.0.1:{monitor}"')
    swap_line("store_dir:", f' "{store_wsl}"')
    swap_line("cert_file:", f' "{_to_wsl_path(cert_dir / "server.crt")}"')
    swap_line("key_file:", f' "{_to_wsl_path(cert_dir / "server.key")}"')
    swap_line("ca_file:", f' "{_to_wsl_path(cert_dir / "ca.crt")}"')
    swap('"REPLACE_WITH_STRONG_PASSWORD_API"', f'"{API_PASSWORD}"')
    swap('"REPLACE_WITH_STRONG_PASSWORD_WORKER"', f'"{WORKER_PASSWORD}"')
    swap('"REPLACE_WITH_STRONG_PASSWORD_OBSERVER"', f'"{OBSERVER_PASSWORD}"')

    conf = tmp / "nats-secure.conf"
    conf.write_text(conf_text, encoding="utf-8")
    conf_wsl = _to_wsl_path(conf)
    log_wsl = _to_wsl_path(log)

    # 3) 配置本身先过 broker 的 `-t` 校验（模板语法错误会在这里暴露）
    check = _wsl(binary, "-c", conf_wsl, "-t")
    rendered = _decode(check.stdout) + _decode(check.stderr)
    assert check.returncode == 0, rendered[-800:]
    assert "is valid" in rendered, rendered[-800:]

    # 4) 起 broker：setsid + nohup，wsl.exe 退出后仍存活；pidfile 用于收尾。
    start = _wsl(
        "bash",
        "-lc",
        f"setsid nohup {binary} -c {conf_wsl} -P {pidfile} -l {log_wsl} >/dev/null 2>&1 & "
        f"sleep 2; cat {pidfile}",
    )
    if start.returncode != 0:
        _wsl("bash", "-lc", f"rm -rf {store_wsl} {pidfile}")
        pytest.fail(f"启动 secure nats-server 失败：{_decode(start.stderr)[-500:]}")
    try:
        info = _read_info(host, port)
        assert info.get("tls_required") is True, info
        assert info.get("auth_required") is True, info
        assert info.get("version") == NATS_VERSION, info.get("version")
        yield {
            "nats": nats,
            "url": f"nats://{host}:{port}",
            "host": host,
            "port": port,
            "ca": cert_dir / "ca.crt",
            "cert": cert_dir / "server.crt",
            "log": log,
            "info": info,
        }
    finally:
        _wsl(
            "bash",
            "-lc",
            f"kill $(cat {pidfile}) 2>/dev/null; sleep 1; rm -rf {store_wsl} {pidfile}",
        )


async def _connect(broker, user: str, password: str, *, tls: ssl.SSLContext | None):
    """连 broker；`tls=None` 表示不给 CA（用于证明客户端拿不到自签 CA 就连不上）。"""
    return await broker["nats"].connect(
        servers=[broker["url"]],
        tls=tls,
        user=user,
        password=password,
        connect_timeout=5,
        allow_reconnect=False,
        error_cb=None,
    )


# ---------------------------------------------------------------- 1~8


def test_case1_tls_with_ca_connects_as_dfc_api(broker):
    """① TLS + CA + `dfc-api` 账号能连上，且 broker 通告的 max_payload 容得下冻结 wire 预算。"""
    from dfc.runtime.transport.protocol import MAX_WIRE_MESSAGE_BYTES

    async def scenario():
        nc = await _connect(broker, "dfc-api", API_PASSWORD, tls=_ca_context(broker["ca"]))
        try:
            assert nc.is_connected is True
            assert nc.is_closed is False
            assert nc.max_payload >= MAX_WIRE_MESSAGE_BYTES, (
                nc.max_payload,
                MAX_WIRE_MESSAGE_BYTES,
            )
            await nc.flush(timeout=2)
            return nc.max_payload
        finally:
            await nc.close()

    max_payload = _run(scenario())
    assert max_payload == broker["info"]["max_payload"] == 16 * 1024 * 1024


def test_case2_plaintext_client_is_rejected(broker):
    """② 明文被拒：INFO 已宣称 tls_required，裸 socket 的明文 CONNECT 拿不到 +OK/PONG。"""
    info = broker["info"]
    assert info["tls_required"] is True

    reply = _plaintext_attempt(broker["host"], broker["port"])
    assert reply == b"", f"明文 CONNECT 竟然拿到了响应：{reply[:120]!r}"
    assert b"PONG" not in reply and b"+OK" not in reply

    # 客户端视角：nats-py 见到 tls_required 会机会式升级 TLS，而默认上下文不认自签 CA，
    # 于是「不带 CA 就连不上」表现为证书校验失败（而不是「明文发得出去」）。
    async def scenario():
        with pytest.raises(ssl.SSLCertVerificationError) as caught:
            await _connect(broker, "dfc-api", API_PASSWORD, tls=None)
        return str(caught.value)

    message = _run(scenario())
    assert "CERTIFICATE_VERIFY_FAILED" in message, message
    assert "TLS handshake error: EOF" in _log(broker["log"])


def test_case3_wrong_password_is_rejected(broker):
    """③ 错口令被拒：客户端见到 Authorization Violation，broker 日志记 authentication error。"""

    async def scenario():
        with pytest.raises(Exception) as caught:
            await _connect(broker, "dfc-api", "definitely-not-the-password", tls=_ca_context(broker["ca"]))
        exc = caught.value
        return exc, f"{type(exc).__name__}: {exc}"

    exc, rendered = _run(scenario())
    assert "Authorization Violation" in rendered, rendered
    # nats-py 2.16/2.17 用 nats.errors.Error 承载它，而不是 nats.errors.AuthorizationError
    assert type(exc).__name__ == "Error", rendered
    log = _log(broker["log"])
    assert 'authentication error - User "dfc-api"' in log, log[-800:]


def test_case4_observer_publish_is_denied_without_dropping_connection(broker):
    """④ `dfc-observer` 发布执行流被拒；subject 级 ACL 只拒这一条，连接不断。"""
    nats = broker["nats"]
    errors: list[str] = []

    async def on_error(exc):
        errors.append(f"{type(exc).__name__}: {exc}")

    async def scenario():
        nc = await nats.connect(
            servers=[broker["url"]],
            tls=_ca_context(broker["ca"]),
            user="dfc-observer",
            password=OBSERVER_PASSWORD,
            connect_timeout=5,
            allow_reconnect=False,
            error_cb=on_error,  # 必须是 async：同步回调会报 InvalidCallbackTypeError
        )
        try:
            started = time.monotonic()
            await nc.publish("dfc.exec.x.y.z", b"1")
            while not errors and time.monotonic() - started < 2.0:
                await asyncio.sleep(0.05)
            elapsed = time.monotonic() - started
            after_open = nc.is_connected is True and nc.is_closed is False
            await nc.flush(timeout=2)  # 被拒的是单条消息，不是连接
            return errors[:], elapsed, after_open
        finally:
            await nc.close()

    got, elapsed, still_open = _run(scenario())
    assert got, "2s 内没收到 permissions violation"
    assert "permissions violation for publish" in got[0], got
    assert "dfc.exec.x.y.z" in got[0], got
    assert still_open is True
    assert elapsed < 2.0, elapsed
    # 2.10 的日志行是 `Publish Violation - User "...", Subject "..."`（2.12 顺序相反），
    # 这里只钉「同一行里既有 observer、又有被拒 subject」，不依赖字段顺序。
    violations = [
        line for line in _log(broker["log"]).splitlines() if "Publish Violation" in line
    ]
    assert any(
        "dfc-observer" in line and 'Subject "dfc.exec.x.y.z"' in line for line in violations
    ), violations[-3:]


def test_case5_observer_subscribe_is_allowed(broker):
    """⑤ `dfc-observer` 订阅 `dfc.exec.>` 允许，且能收到 `dfc-api` 发布的消息。"""
    nats = broker["nats"]
    payload = b'{"kind":"EOF","seq":1}'

    async def scenario():
        observer = await nats.connect(
            servers=[broker["url"]],
            tls=_ca_context(broker["ca"]),
            user="dfc-observer",
            password=OBSERVER_PASSWORD,
            connect_timeout=5,
            allow_reconnect=False,
        )
        api = await nats.connect(
            servers=[broker["url"]],
            tls=_ca_context(broker["ca"]),
            user="dfc-api",
            password=API_PASSWORD,
            connect_timeout=5,
            allow_reconnect=False,
        )
        try:
            sub = await observer.subscribe("dfc.exec.>")
            assert sub.subject == "dfc.exec.>"
            await observer.flush(timeout=2)
            await api.publish("dfc.exec.e1.s1.eof", payload)
            await api.flush(timeout=2)
            msg = await sub.next_msg(timeout=3)
            return msg.subject, msg.data
        finally:
            await api.close()
            await observer.close()

    subject, data = _run(scenario())
    assert subject == "dfc.exec.e1.s1.eof", subject
    assert data == payload, data


def test_case6_nats_bus_cannot_connect_to_secure_broker(broker):
    """⑥ 没配 TLS/凭据时 `NatsBus` 仍连不上这份 broker。

    客户端已具备参数通道（第 8 例正向验证），但**默认不猜**：没有 `DFC_NATS_*` 键就按原样
    匿名明文连，于是被这份要求 TLS + 账号的 broker 拒绝。模板的「启用」必须由部署显式给键。
    """
    from dfc.runtime.transport.nats_backend import NatsBus
    from dfc.runtime.transport.protocol import TransportError

    bus = NatsBus(url=broker["url"])

    async def scenario():
        with pytest.raises(TransportError) as caught:
            await bus._connect()
        return caught.value

    exc = _run(scenario())
    rendered = f"{type(exc).__name__}: {exc}"
    assert "[nats_unreachable]" in rendered, rendered
    assert broker["url"] in rendered, rendered
    # 客户端**已能**传 TLS/凭据（D-232，见第 8 例），但本用例环境里一个键都没配：
    # `_connect_options()` 必须返回空、`_connect` 必须连不上。也就是「没配就匿名连」这件事
    # 必须表现为**连不上**，而不是静默降级成别的路径。
    source = (REPO / "dfc" / "runtime" / "transport" / "nats_backend.py").read_text(encoding="utf-8")
    connect_block = source.split("self._nc = await nats.connect(", 1)[1].split(")", 1)[0]
    assert "**options" in connect_block, connect_block
    from dfc.runtime.transport.nats_backend import _connect_options

    assert _connect_options() == {}, "演练环境不该有 NATS 凭据/TLS 键"


def test_case7_kv_acl_allows_eof_bookkeeping(broker):
    """⑦ EOF 记账用的 KV 桶在修复后的 ACL 下可读可写。

    历史：模板早先把 KV 权限写成 `"$KV.DFC_EXEC_*>"`，那不是合法通配——NATS 的通配只有
    **整 token** 的 `*` 与 `>`，`DFC_EXEC_*>` 里的 `*`/`>` 都嵌在 token 内部，被当成字面量、
    永不匹配。手工 A/B 已证：同一客户端代码在 `$KV.DFC_EXEC_*>` 与 `$KV.DFC_EXEC_>` 下
    `put` 都被拒（客户端表现为 `TimeoutError`，broker 侧 `permissions violation for publish`），
    只有 `$KV.>` 能成功。于是模板改为放开两个平台账号的**全部** KV 桶。

    本条做两件事：① 静态守卫——模板的非注释行里不得再出现那个非法通配，且必须恰好有四个
    ACL 行写 `"$KV.>"`；② 真跑 `dfc-api` 账号 `create_key_value` + `put` + `get`，并断言
    broker 日志里没有该桶的 Publish Violation。
    """
    template = TEMPLATE.read_text(encoding="utf-8")
    live = "\n".join(
        line for line in template.splitlines() if not line.lstrip().startswith("#")
    )
    assert "$KV.DFC_EXEC_*>" not in live, (
        "模板 ACL 又写回了非法通配（NATS 通配必须整 token）：\n" + live
    )
    assert live.count('"$KV.>"') == 4, live
    # 注释段保留历史缺陷说明是有意的，因此静态守卫只看非注释行。
    assert "$KV.DFC_EXEC_*>" in template, "注释里应保留历史缺陷说明"

    nats = broker["nats"]
    errors: list[str] = []

    async def on_error(exc):
        errors.append(f"{type(exc).__name__}: {exc}")

    async def scenario():
        nc = await nats.connect(
            servers=[broker["url"]],
            tls=_ca_context(broker["ca"]),
            user="dfc-api",
            password=API_PASSWORD,
            connect_timeout=5,
            allow_reconnect=False,
            error_cb=on_error,
        )
        try:
            js = nc.jetstream()
            kv = await js.create_key_value(bucket="DFC_EXEC_drill_EOF", history=1)
            prefix = kv._pre
            await kv.put("eof", b"7")
            entry = await kv.get("eof")
            return prefix, entry.value
        finally:
            await nc.close()

    prefix, value = _run(scenario())
    assert prefix == "$KV.DFC_EXEC_drill_EOF.", prefix
    assert value == b"7", value
    assert not errors, errors
    for line in _log(broker["log"]).splitlines():
        if "Publish Violation" in line:
            assert "dfc_exec_drill_eof" not in line.lower(), line


def test_case8_bus_connects_with_tls_and_credentials(broker, monkeypatch):
    """⑧ 客户端补齐后真连：`NatsBus` 用 CA + 账号口令连上 secure broker（D-232）。

    三档，证明凭据与权限是**按账号**生效，而不是客户端一律放行：
    - `dfc-api`：连上 + KV `put`/`get` 成功（EOF 记账走的就是这条）；
    - `dfc-worker`：连上 + 同样成功（模板里两个平台账号权限相同）；
    - `dfc-observer`：连上也成功（它有 `dfc.exec.>` 订阅权），但 KV 写入被拒。
    """
    from dfc.runtime.transport.nats_backend import NatsBus, _connect_options

    def configure(account: str, password: str) -> None:
        monkeypatch.setenv("DFC_NATS_TLS_CA", str(broker["ca"]))
        monkeypatch.setenv("DFC_NATS_USER", account)
        monkeypatch.setenv("DFC_NATS_PASSWORD", password)

    async def kv_roundtrip(bus: NatsBus, bucket: str) -> bytes:
        js = bus._nc.jetstream()
        kv = await js.create_key_value(bucket=bucket, history=1)
        await kv.put("eof", b"8")
        entry = await kv.get("eof")
        return entry.value

    async def scenario():
        configure("dfc-api", API_PASSWORD)
        api = NatsBus(url=broker["url"])
        # TLS 与凭据是 `_connect_options()` 拼进 `nats.connect` 的实参
        options = _connect_options()
        assert "tls" in options and options["user"] == "dfc-api", options
        await api._connect()
        try:
            api_value = await kv_roundtrip(api, "DFC_EXEC_case8_api_EOF")
        finally:
            await api.close()

        configure("dfc-worker", WORKER_PASSWORD)
        worker = NatsBus(url=broker["url"])
        await worker._connect()
        try:
            worker_value = await kv_roundtrip(worker, "DFC_EXEC_case8_worker_EOF")
        finally:
            await worker.close()

        configure("dfc-observer", OBSERVER_PASSWORD)
        observer = NatsBus(url=broker["url"])
        await observer._connect()  # 有 `dfc.exec.>` 订阅权：能连上
        try:
            await kv_roundtrip(observer, "DFC_EXEC_case8_observer_EOF")
            observer_error = None
        except Exception as exc:  # 权限违规在客户端表现为 JS API 超时
            observer_error = f"{type(exc).__name__}: {exc}"
        finally:
            await observer.close()

        # 错口令：拒绝发生在握手阶段。传输层目前把「broker 拒绝了凭据」也归到
        # `nats_unreachable`（`dfc/runtime/transport/protocol.py` 没有鉴权专属 kind，
        # `dfc/common/errors.py` 也没有对应的 `bus.*` 目录码），所以这里只钉「被拒 +
        # 原文可辨」，不伪造错误码——新增 kind 须先由设计侧确认。
        configure("dfc-api", "wrong-password-1234")
        bad = NatsBus(url=broker["url"])
        try:
            await bad._connect()
            wrong_password_error = None
        except Exception as exc:
            wrong_password_error = exc
        return api_value, worker_value, observer_error, wrong_password_error

    api_value, worker_value, observer_error, wrong_password_error = _run(scenario())
    assert api_value == b"8", api_value
    assert worker_value == b"8", worker_value
    assert observer_error is not None, "observer 不该有 KV 写权限"
    assert "Timeout" in observer_error or "Permission" in observer_error, observer_error
    # 错口令被拒。nats-py 会把「凭据被拒」重试到 `NoServersError()`，客户端拿不到
    # `Authorization Violation` 原文（只剩 broker 日志一行），所以这里钉的是「被拒 +
    # 文案点明这层歧义」，而不是伪造成某个具体错误码。
    assert wrong_password_error is not None, "错口令必须被拒"
    assert getattr(wrong_password_error, "kind", "") == "nats_unreachable", wrong_password_error
    assert "已配置凭据" in str(wrong_password_error), wrong_password_error
    assert 'authentication error - User "dfc-api"' in _log(broker["log"]), _log(broker["log"])
    # 拒绝发生在服务端：broker 日志里有 observer 的发布违规行。
    log = _log(broker["log"])
    violations = [line for line in log.splitlines() if "Publish Violation" in line and "dfc-observer" in line]
    assert violations, log
