"""WinRM over HTTPS 的**信任入口**：证书指纹登记、固定 CA、固定进程调用。

为什么需要这一层（`docs/design/接口契约.md:1870`「WinRM 必须使用 HTTPS 并验证 TLS
服务端身份」、`docs/design/部署与运维.md:81`「WinRM HTTPS / 固定 WinSW 入口通过验收
前 Windows 标记 supported=false」）：

`executor.py` 已经把**通道形状**钉住了（`:201` 只允许 5986、`:892-903` 拒 HTTP /
Basic / 关证书校验 / 不校验主机名、`:1166-1241` 用 `server_cert_validation="validate"`
走 pywinrm）。缺的是另外两件会让「验证 TLS 服务端身份」落不到实处的事：

1. **信任锚来自哪里**。自建 Windows 节点几乎必然用自签或私有 CA 证书；`validate`
   只认控制面进程的证书库，运维把私有 CA 装进系统证书库既不可审计、也无法按节点
   区分。这里改成**按节点登记 SHA-256 指纹**（`DFC_NODE_WINRM_PINNED_SHA256`），
   并可指一条 PEM CA（`DFC_NODE_WINRM_CA_FILE`）参与链校验。未登记的指纹一律拒绝，
   自签证书因此**必须**被显式登记过才连得上（`verify_peer_certificate`）。
2. **固定入口怎么调**。Windows 的生命周期入口是包内 WinSW（`deploy/winsw/`），而
   pywinrm 只接受「程序 + 参数」两段闭集；`run_winsw` 只允许
   `winsw.lifecycle_argv` 生成的那几个固定动作，不接受任意命令行。

边界：本模块**只**做握手核验与一条固定命令的调用，不落地文件、不改节点状态、不
写数据库、不重试。没有登记指纹时连不上——这是刻意的「先登记再连接」，不是缺陷。

`pywinrm` 与 `cryptography` 都按需引入：控制面没装 pywinrm 时错误是
`os.transport_unavailable`（与 `executor.run_winrm` 同码同文案口径），绝不降级成
HTTP 或 Basic。
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import socket
import ssl
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

__all__ = [
    "CA_ENV",
    "DEFAULT_TIMEOUT",
    "MAX_TIMEOUT",
    "PINNED_ENV",
    "PORT_ENV",
    "TIMEOUT_ENV",
    "CommandResult",
    "Trust",
    "WinRmError",
    "assert_secure_endpoint",
    "build_endpoint",
    "certificate_facts",
    "fingerprint",
    "load_trust",
    "normalize_fingerprint",
    "parse_pins",
    "probe_peer_certificate",
    "run_fixed",
    "run_winsw",
    "trust_status",
    "verify_peer_certificate",
    "WINRM_PORT",
]

#: 只接受这一个端口：5985（HTTP）在这里没有任何配置开关可以放行。
WINRM_PORT = 5986

#: 服务端证书 DER 的 SHA-256 列表，逗号分隔；**没有它就连不上**。
PINNED_ENV = "DFC_NODE_WINRM_PINNED_SHA256"

#: 可选：私有 CA 的 PEM 文件（绝对路径）。给了就参与链校验，不给就只有指纹这一道。
CA_ENV = "DFC_NODE_WINRM_CA_FILE"

#: 只允许 5986；给别的值是配置错误，不是「换个端口试试」。
PORT_ENV = "DFC_NODE_WINRM_PORT"

#: 单条固定命令的超时（秒）。
TIMEOUT_ENV = "DFC_NODE_WINRM_TIMEOUT"

DEFAULT_TIMEOUT = 180.0
MAX_TIMEOUT = 600.0

_HEX = set("0123456789abcdef")

#: 程序名/参数里出现这些字符就当成拼接攻击：固定动作不需要它们中的任何一个。
_FORBIDDEN_IN_ARG = "&|<>^\"'%;\r\n\t`"


class WinRmError(RuntimeError):
    """带已登记 `os.*` 码的失败。形态与 `executor.ExecutorError` 一致。"""

    def __init__(self, code: str, message: str, *, state: str = "failed") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.state = state

    def __str__(self) -> str:  # pragma: no cover - 只在日志里用
        return self.message


@dataclass(frozen=True)
class Trust:
    """一个目标节点的 WinRM 信任锚。构造后不可变，避免调用中途被换掉。"""

    pins: tuple[str, ...]
    ca_file: str | None = None
    port: int = WINRM_PORT
    timeout: float = DEFAULT_TIMEOUT

    def registers(self, der_sha256: str) -> bool:
        return der_sha256 in self.pins


@dataclass(frozen=True)
class CommandResult:
    """一条固定命令的结果；`timed_out` 为真是「结果不明」，调用方不得当成功。"""

    status: int | None
    stdout: str = ""
    stderr: str = ""
    timed_out: bool = False


# --------------------------------------------------------------------------- #
# 配置读取
# --------------------------------------------------------------------------- #


def normalize_fingerprint(value: str) -> str:
    """把 `AA:BB:…` / 大写 / 带空白 的指纹统一成 64 位小写十六进制。"""
    compact = value.strip().lower().replace(":", "").replace(" ", "").replace("-", "")
    if len(compact) != 64 or not set(compact) <= _HEX:
        raise WinRmError(
            "os.transport_rejected",
            f"WinRM 证书指纹不是 SHA-256 十六进制（{value.strip()[:24]!r}），拒绝使用",
        )
    return compact


def parse_pins(raw: str) -> tuple[str, ...]:
    """解析指纹列表；逗号/分号/空白都算分隔符，重复项只留一个。"""
    seen: dict[str, None] = {}
    for chunk in raw.replace(";", ",").replace("\n", ",").split(","):
        piece = chunk.strip()
        if not piece:
            continue
        seen[normalize_fingerprint(piece)] = None
    return tuple(seen)


def load_trust(environ: Mapping[str, str] | None = None) -> Trust:
    """从环境读信任锚。没有登记指纹就抛错——不猜、不放行。"""
    env = os.environ if environ is None else environ

    raw_pins = (env.get(PINNED_ENV) or "").strip()
    if not raw_pins:
        raise WinRmError(
            "os.transport_unavailable",
            f"没有登记 WinRM 服务端证书指纹（{PINNED_ENV}），Windows 节点不连接",
        )
    pins = parse_pins(raw_pins)
    if not pins:
        raise WinRmError(
            "os.transport_unavailable",
            f"{PINNED_ENV} 里没有有效指纹（只有分隔符），Windows 节点不连接",
        )

    raw_port = (env.get(PORT_ENV) or "").strip()
    port = WINRM_PORT
    if raw_port:
        try:
            port = int(raw_port)
        except ValueError as exc:
            raise WinRmError(
                "os.transport_rejected", f"{PORT_ENV} 不是整数（{raw_port!r}）"
            ) from exc
        if port != WINRM_PORT:
            raise WinRmError(
                "os.transport_rejected",
                f"WinRM 只走 {WINRM_PORT}/https，不接受 {port}（HTTP 无配置开关）",
            )

    raw_timeout = (env.get(TIMEOUT_ENV) or "").strip()
    timeout = DEFAULT_TIMEOUT
    if raw_timeout:
        try:
            timeout = float(raw_timeout)
        except ValueError as exc:
            raise WinRmError(
                "os.transport_rejected", f"{TIMEOUT_ENV} 不是数字（{raw_timeout!r}）"
            ) from exc
        if not 0 < timeout <= MAX_TIMEOUT:
            raise WinRmError(
                "os.transport_rejected",
                f"{TIMEOUT_ENV} 必须在 (0, {int(MAX_TIMEOUT)}] 秒内，收到 {timeout}",
            )

    ca_file = (env.get(CA_ENV) or "").strip() or None
    if ca_file is not None:
        if not os.path.isabs(ca_file):
            raise WinRmError(
                "os.transport_rejected", f"{CA_ENV} 必须是绝对路径（{ca_file!r}）"
            )
        if not os.path.isfile(ca_file):
            raise WinRmError(
                "os.transport_unavailable", f"{CA_ENV} 指向的文件不存在（{ca_file}）"
            )

    return Trust(pins=pins, ca_file=ca_file, port=port, timeout=timeout)


def trust_status(environ: Mapping[str, str] | None = None) -> dict[str, Any]:
    """自检形态的信任快照：不抛错，把「为什么连不上」列成 blocked_by。"""
    try:
        trust = load_trust(environ)
    except WinRmError as exc:
        return {"configured": False, "code": exc.code, "reason": exc.message}
    return {
        "configured": True,
        "pins": list(trust.pins),
        "ca_file": trust.ca_file,
        "port": trust.port,
        "timeout": trust.timeout,
    }


# --------------------------------------------------------------------------- #
# 证书核验
# --------------------------------------------------------------------------- #


def fingerprint(der: bytes) -> str:
    """服务端证书 DER 的 SHA-256（口径与 `openssl x509 -fingerprint -sha256` 一致）。"""
    if not isinstance(der, (bytes, bytearray)) or not der:
        raise WinRmError("os.transport_unverified", "目标没有提供证书 DER，无法核验身份")
    return hashlib.sha256(bytes(der)).hexdigest()


def certificate_facts(der: bytes) -> dict[str, Any]:
    """解析证书事实；没有 cryptography 时只回报「解析不可用」，不影响指纹比对。"""
    facts: dict[str, Any] = {"parsed": False}
    try:  # 依赖按需引入：证书解析只用于证据，不该让本模块因缺包不可用
        from cryptography import x509
    except ImportError:  # pragma: no cover - 环境未装 cryptography
        facts["parse_error"] = "cryptography 未安装，只能比对指纹"
        return facts
    try:
        cert = x509.load_der_x509_certificate(bytes(der))
    except Exception as exc:  # noqa: BLE001 - 解析失败按未核验处理
        facts["parse_error"] = f"{type(exc).__name__}: {exc}"
        return facts
    facts["parsed"] = True
    facts["subject"] = cert.subject.rfc4514_string()
    facts["issuer"] = cert.issuer.rfc4514_string()
    facts["self_signed"] = cert.issuer == cert.subject
    not_after = getattr(cert, "not_valid_after_utc", None)
    if not_after is not None:
        facts["not_after"] = not_after.isoformat()
    return facts


def verify_peer_certificate(der: bytes, trust: Trust) -> dict[str, Any]:
    """指纹必须是**已登记**的那一张；否则拒绝（自签未登记走的就是这条路）。"""
    if not trust.pins:
        raise WinRmError(
            "os.transport_unavailable",
            "信任锚为空：没有可登记的 WinRM 服务端证书指纹，不连接",
        )
    der_sha256 = fingerprint(der)
    if not trust.registers(der_sha256):
        raise WinRmError(
            "os.transport_unverified",
            f"WinRM 服务端证书指纹 {der_sha256[:16]}… 未登记（自签或换证？），"
            "不连接；确认目标后把新指纹写进 "
            f"{PINNED_ENV}",
        )
    info = {"fingerprint": der_sha256, "pin": der_sha256, "pinned": True}
    info.update(certificate_facts(der))
    return info


# --------------------------------------------------------------------------- #
# 端点
# --------------------------------------------------------------------------- #


def build_endpoint(target: Mapping[str, Any], trust: Trust) -> dict[str, Any]:
    """由节点连接信息构造 pywinrm 端点；形状与 `executor.build_winrm_endpoint` 对齐。"""
    transport = str(target.get("transport") or "").strip()
    if transport and transport != "winrm":
        raise WinRmError(
            "os.transport_rejected", f"Windows 目标只允许 winrm，收到 {transport!r}"
        )
    address = str(target.get("address") or target.get("ip") or "").strip()
    if not address:
        raise WinRmError("os.target_unverified", "目标地址为空，不连接目标")

    declared = target.get("port")
    if declared is not None and int(declared) != WINRM_PORT:
        raise WinRmError(
            "os.transport_rejected",
            f"WinRM 只走 {WINRM_PORT}/https，目标声明了 {declared}",
        )

    endpoint: dict[str, Any] = {
        "url": f"https://{address}:{WINRM_PORT}/wsman",
        "scheme": "https",
        "port": WINRM_PORT,
        "host": address,
        "server_cert_validation": "validate",
        "verify_hostname": True,
        "basic_allowed": False,
        "pinned_sha256": list(trust.pins),
        "ca_trust_path": trust.ca_file,
        "hostname": address,
    }
    assert_secure_endpoint(endpoint)
    return endpoint


def assert_secure_endpoint(endpoint: Mapping[str, Any]) -> None:
    """硬门槛：任何一条不满足就不发包（与 executor 同码同文案）。"""
    if str(endpoint.get("scheme") or "").lower() != "https":
        raise WinRmError("os.transport_rejected", "WinRM 必须走 HTTPS（禁止 Basic over HTTP）")
    if int(endpoint.get("port") or 0) != WINRM_PORT:
        raise WinRmError("os.transport_rejected", f"WinRM 只允许 {WINRM_PORT}")
    if str(endpoint.get("server_cert_validation") or "") != "validate":
        raise WinRmError("os.transport_rejected", "必须校验证书链")
    if endpoint.get("verify_hostname") is not True:
        raise WinRmError("os.transport_rejected", "必须校验证书主机名")
    if endpoint.get("basic_allowed") is not False:
        raise WinRmError("os.transport_rejected", "不允许 Basic 认证")
    url = str(endpoint.get("url") or "")
    if not url.startswith("https://"):
        raise WinRmError("os.transport_rejected", "WinRM 端点 URL 必须是 https://")
    # 端口必须写进 URL：`https://host/wsman` 会静默落到 443，那就不是 WinRM 了。
    if f":{WINRM_PORT}/" not in url:
        raise WinRmError(
            "os.transport_rejected", f"WinRM 端点 URL 必须显式带 :{WINRM_PORT}"
        )


def _client_context(trust: Trust) -> tuple[ssl.SSLContext, bool]:
    """握手上下文。返回 (context, 是否做了链校验)。

    没配 CA 时用 `CERT_NONE`：链无法验证（自签），身份由**指纹**承担——这正是
    「先登记再连接」的含义。配了 CA 就 `CERT_REQUIRED` + 校验主机名，链与指纹都要过。
    """
    if trust.ca_file:
        context = ssl.create_default_context(cafile=trust.ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = True
        return context, True
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context, False


def probe_peer_certificate(
    address: str,
    port: int = WINRM_PORT,
    *,
    trust: Trust,
    timeout: float = 10.0,
    server_hostname: str | None = None,
) -> dict[str, Any]:
    """只握手、不发命令：取服务端证书 DER 并按登记指纹核验。

    这是 `run_fixed` 之前的**必做**一步：pywinrm 只能做链 + 主机名校验，没有指纹
    接口；指纹这一道只能在这里闭合。
    """
    # 端口不在这里把关：endpoint 侧只允许 5986（`load_trust` / `build_endpoint`
    # 都拦非 5986），而核证与自测需要能把握手对到显式端口上，所以这里接受调用方
    # 给的端口，出网口仍由 endpoint 决定。
    if not str(address or "").strip():
        raise WinRmError("os.target_unverified", "目标地址为空，不连接目标")

    context, chain_checked = _client_context(trust)
    try:
        with socket.create_connection((address, port), timeout=timeout) as raw:
            with context.wrap_socket(
                raw, server_hostname=server_hostname or address
            ) as tls:
                der = tls.getpeercert(binary_form=True)
                version = tls.version()
    except (OSError, ssl.SSLError) as exc:
        raise WinRmError(
            "os.transport_failed",
            f"WinRM 握手失败（{type(exc).__name__}: {exc}）；目标不可达或证书链被拒",
        ) from exc

    info = verify_peer_certificate(der, trust)
    info.update({"address": address, "port": port, "tls_version": version})
    info["chain_checked"] = chain_checked
    return info


# --------------------------------------------------------------------------- #
# 固定命令调用
# --------------------------------------------------------------------------- #


def _assert_fixed_argv(program: str, arguments: Sequence[str]) -> tuple[str, list[str]]:
    """程序 + 参数都必须是闭集里的字面量：带 shell 元字符就拒绝。"""
    prog = str(program or "").strip()
    if not prog:
        raise WinRmError("os.command_rejected", "固定动作缺少程序名，拒绝执行")
    if set(prog) & set(_FORBIDDEN_IN_ARG):
        raise WinRmError("os.command_rejected", f"程序名包含非法字符（{prog!r}）")
    if isinstance(arguments, str) or not isinstance(arguments, Sequence):
        raise WinRmError("os.command_rejected", "参数必须是序列，不接受整串命令行")
    args = [str(item) for item in arguments]
    for item in args:
        if set(item) & set(_FORBIDDEN_IN_ARG):
            raise WinRmError(
                "os.command_rejected", f"参数包含 shell 元字符，拒绝执行（{item!r}）"
            )
    return prog, args


async def run_fixed(
    *,
    endpoint: Mapping[str, Any],
    username: str,
    password: str,
    program: str,
    arguments: Sequence[str] = (),
    timeout: float = DEFAULT_TIMEOUT,
    pin_checked: Mapping[str, Any] | None = None,
) -> CommandResult:
    """经 WinRM over HTTPS 跑一条**程序+参数**形式的固定命令。

    `pin_checked` 是 `probe_peer_certificate` 的结果：没有它就不调（不可能在
    pywinrm 里补指纹校验）。传输层仍是 `server_cert_validation="validate"` + 主机名。
    """
    assert_secure_endpoint(endpoint)
    prog, args = _assert_fixed_argv(program, arguments)
    if not pin_checked or pin_checked.get("pinned") is not True:
        raise WinRmError(
            "os.transport_unverified",
            "没有可用的证书指纹核验结果：先 probe_peer_certificate 再执行固定命令",
        )
    if not str(username or "").strip() or not password:
        raise WinRmError("os.credential_missing", "缺少 WinRM 账号口令，拒绝连接")

    try:  # 依赖按需引入：没装 pywinrm 时不该整机起不来
        from winrm.protocol import Protocol  # type: ignore[import-not-found]
    except ImportError as exc:
        raise WinRmError(
            "os.transport_unavailable",
            "控制面没有安装 pywinrm，无法用 WinRM over HTTPS 执行固定动作"
            "（拒绝降级为 HTTP 或 Basic）",
        ) from exc

    def _call() -> CommandResult:
        protocol = Protocol(
            endpoint=str(endpoint["url"]),
            transport="ntlm",
            username=username,
            password=password,
            server_cert_validation="validate",
            ca_trust_path=endpoint.get("ca_trust_path") or None,
            operation_timeout_sec=max(int(timeout) - 10, 10),
            read_timeout_sec=int(timeout),
        )
        shell_id = protocol.open_shell()
        command_id: str | None = None
        try:
            command_id = protocol.run_command(shell_id, prog, args)
            stdout, stderr, status = protocol.get_command_output(shell_id, command_id)
        finally:
            if command_id:
                try:
                    protocol.cleanup_command(shell_id, command_id)
                except Exception:  # noqa: BLE001 - 清理失败不影响结果
                    pass
            try:
                protocol.close_shell(shell_id)
            except Exception:  # noqa: BLE001
                pass
        return CommandResult(
            status=int(status),
            stdout=stdout.decode("utf-8", errors="replace") if stdout else "",
            stderr=stderr.decode("utf-8", errors="replace") if stderr else "",
        )

    try:
        return await asyncio.wait_for(asyncio.to_thread(_call), timeout=timeout + 10)
    except asyncio.TimeoutError as exc:
        raise WinRmError(
            "os.transport_failed",
            f"WinRM 固定命令超时（{timeout:g}s）；这条命令结果不明，不重试",
            state="unknown",
        ) from exc
    except Exception as exc:  # noqa: BLE001 - 连接/认证/证书失败都算「没连上」
        raise WinRmError(
            "os.transport_failed",
            f"WinRM over HTTPS 执行失败（{type(exc).__name__}: {exc}）；这条操作没有可靠结果",
            state="unknown",
        ) from exc


async def run_winsw(
    *,
    endpoint: Mapping[str, Any],
    username: str,
    password: str,
    component: str,
    action: str,
    install_dir: str,
    timeout: float = DEFAULT_TIMEOUT,
    pin_checked: Mapping[str, Any] | None = None,
) -> CommandResult:
    """在目标机上执行**包内固定入口** `<install_dir>\\services\\<id>.exe <action>`。

    参数完全来自 `winsw.lifecycle_argv`（闭集 install/start/status/stop/uninstall），
    调用方没有拼命令行的余地。
    """
    from . import winsw  # 局部引入：winsw 不依赖本模块，这里避免顶层互相牵扯

    program, *arguments = winsw.lifecycle_argv(component, action, install_dir=install_dir)
    return await run_fixed(
        endpoint=endpoint,
        username=username,
        password=password,
        program=program,
        arguments=arguments,
        timeout=timeout,
        pin_checked=pin_checked,
    )
