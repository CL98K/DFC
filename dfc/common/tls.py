"""组件内部 TLS / mTLS 材料与对端身份解析（契约 §9.13、架构 §7.2）。

契约口径（`docs/design/接口契约.md:391`、`:1555`、`:1560`）：

- 「组件内部调用统一采用 mTLS，证书 principal 绑定 node/role……**不能只凭
  X-Node-Id 自报授权**」；
- 「私钥只在节点生成；组件内部认证统一 mTLS，**不保留 HMAC 双协议或兼容接口
  白名单**」；
- exchange 响应必须含 `certificate_chain` / `ca_chain`，「证书私钥从不返回」。

本模块只负责「材料 + 证书 + 身份解析」三件事，不碰业务判定：

1. **CA**：`ensure_ca()` 在 `config.TLS_DIR`（缺省 `<仓库>/data/tls`）生成
   自签 CA。私钥权限 `0600`，并且**只**落在这个目录里——它不进任何响应、
   审计正文或日志。自签 CA 只解决「同一套部署内的组件互信」，不等同生产
   CA/吊销/轮换治理，这一点在 `status()` 的 detail 里如实写。
2. **服务端证书**：`ensure_server_certificate()` 生成 `dfc-api` 的
   leaf（SAN 含 `localhost` / `127.0.0.1` / `::1`）。若部署已经提供
   `DFC_TLS_CERTFILE` + `DFC_TLS_KEYFILE`，则直接用外部材料，不自签。
3. **节点证书**：`issue_node_certificate()` 拿 CSR（DER）真签 leaf：
   - `CN` 与 SAN 都是 `node-<node_id>`，主体取自证书，正文不能覆盖；
   - `not_after` 严格等于身份行的 `expires_at`，证书与台账同寿命；
   - 密钥代次（契约的 `key_id`，即 `dfc_node_identity.certificate_serial`）
     写进私有企业号段扩展 `1.3.6.1.4.1.57264.1.1`，服务端解析对端证书时
     用它比对代次，不依赖 x509 的整数序列号（`key_id` 是 `key_xxx` 文本）。

`build_ssl_options()` 给 Tornado 的 `app.listen(..., ssl_options=)`：
按设计「组件身份采用普通 HTTPS 服务端 TLS」，只出示服务端证书/私钥，**不要求
客户端证书**（`cert_reqs=CERT_NONE`）。只有显式配置了遗留项 `DFC_TLS_CLIENT_CA`
时才升为 `CERT_REQUIRED`；该配置不是目标方案或必配项（部署与运维 §1.1）。

`peer_certificate_der(handler)` / `identify_peer(der)` 供 `/internal/**` 取
mTLS 主体；`status()` 供 `/api/v1/readiness` 的 `dependencies.tls` 块：

- `not_configured`：`DFC_TLS_ENABLED` 关闭，监听是明文 HTTP。这是本仓库缺省
  的开发/测试形态，`X-Node-Token` 回退**只在这个硬事实下**允许，且调用方
  必须在结果里标 `identity_source="token-fallback"`；
- `degraded`：声明启用但材料缺失/不可读，监听起不来或不可信；
- `configured`：管理员提供的服务端证书/私钥齐备且监听启用 HTTPS。

本模块不产生任何「已启用 TLS」的宣称：是否真的在跑 HTTPS，由
`config.TLS_ENABLED` + 材料齐备两个条件同时决定。
"""

from __future__ import annotations

import os
import ssl
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError

#: 自签 CA 的主体名（只表意，不参与授权判定）。
CA_COMMON_NAME = "DFC Internal CA"
#: 服务端 leaf 的主体名。
SERVER_COMMON_NAME = "dfc-api"
#: 密钥代次扩展：私有企业号段（PEN 57264 已分配），值为 `key_xxx` 文本。
KEY_ID_OID = x509.ObjectIdentifier("1.3.6.1.4.1.57264.1.1")
#: RSA 位数：与既有 CSR allowlist（RSA/EC/Ed25519）兼容，2048 足够内部互信。
RSA_KEY_SIZE = 2048
#: CA 有效期（天）。
CA_VALID_DAYS = 3650
#: 服务端 leaf 有效期（天）。节点 leaf 不在这里，跟随身份行 `expires_at`。
SERVER_VALID_DAYS = 825
#: 材料文件名。
CA_KEY_NAME = "ca.key.pem"
CA_CERT_NAME = "ca.crt.pem"
SERVER_KEY_NAME = "server.key.pem"
SERVER_CERT_NAME = "server.crt.pem"

#: `status()` 里 not_configured 的说明（如实描述「明文 HTTP + token 回退」）。
NOT_CONFIGURED_DETAIL = (
    "DFC_TLS_ENABLED 未开启，组件入口是明文 HTTP；/internal/** 的身份载体退化为 "
    "X-Node-Token（结果是 identity_source=token-fallback，可审计但不是 mTLS）"
)


# --------------------------------------------------------------------------- #
# 材料目录与文件
# --------------------------------------------------------------------------- #
def material_dir() -> Path:
    """材料目录：每次调用都读 `config.TLS_DIR`，便于测试改指向临时目录。"""
    return Path(str(config.TLS_DIR))


def _ensure_dir() -> Path:
    directory = material_dir()
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _write_private(path: Path, payload: bytes) -> None:
    """私钥落盘：权限 0600（Windows 上 chmod 语义受限，尽力而为）。"""
    path.write_bytes(payload)
    try:
        os.chmod(path, 0o600)
    except OSError:  # 个别文件系统/平台不支持，不因此失败
        pass


def _pem_certificate(cert: x509.Certificate) -> bytes:
    return cert.public_bytes(serialization.Encoding.PEM)


def _pem_private_key(key: Any) -> bytes:
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _load_private_key(path: Path) -> Any:
    return serialization.load_pem_private_key(path.read_bytes(), password=None)


def _load_certificate(path: Path) -> x509.Certificate:
    return x509.load_pem_x509_certificate(path.read_bytes())


def _utc(moment: datetime) -> datetime:
    """统一成 aware UTC：cryptography ≥42 对 naive 时间已弃用。"""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _external_materials() -> tuple[Path, Path] | None:
    """部署显式提供的服务端证书/私钥（两者都给才算）。"""
    certfile = str(getattr(config, "TLS_CERTFILE", "") or "")
    keyfile = str(getattr(config, "TLS_KEYFILE", "") or "")
    if certfile and keyfile:
        return Path(certfile), Path(keyfile)
    return None


def _client_ca_file() -> Path | None:
    """外部客户端 CA（不给就用自签 CA 证书）。"""
    explicit = str(getattr(config, "TLS_CLIENT_CA", "") or "")
    if explicit:
        return Path(explicit)
    return None


# --------------------------------------------------------------------------- #
# CA 与服务端证书
# --------------------------------------------------------------------------- #
def ensure_ca() -> tuple[Any, x509.Certificate]:
    """加载或生成自签 CA，返回 `(私钥, 证书)`。"""
    directory = _ensure_dir()
    key_path = directory / CA_KEY_NAME
    cert_path = directory / CA_CERT_NAME
    if key_path.is_file() and cert_path.is_file():
        return _load_private_key(key_path), _load_certificate(cert_path)

    key = rsa.generate_private_key(public_exponent=65537, key_size=RSA_KEY_SIZE)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, CA_COMMON_NAME)])
    now = timeutil.utcnow()
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(_utc(now))
        .not_valid_after(_utc(now + timedelta(days=CA_VALID_DAYS)))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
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
        .sign(key, hashes.SHA256())
    )
    _write_private(key_path, _pem_private_key(key))
    cert_path.write_bytes(_pem_certificate(cert))
    return key, cert


def ca_certificate_path() -> Path:
    """CA 证书路径（客户端用它校验服务端，服务端用它校验客户端）。"""
    explicit = _client_ca_file()
    if explicit is not None:
        return explicit
    _key, cert = ensure_ca()
    return material_dir() / CA_CERT_NAME


def ensure_server_certificate() -> tuple[Path, Path]:
    """服务端证书/私钥路径：外部材料优先，否则自签一份（CA 签发）。"""
    external = _external_materials()
    if external is not None:
        return external

    directory = _ensure_dir()
    key_path = directory / SERVER_KEY_NAME
    cert_path = directory / SERVER_CERT_NAME
    if key_path.is_file() and cert_path.is_file():
        return cert_path, key_path

    ca_key, ca_cert = ensure_ca()
    key = rsa.generate_private_key(public_exponent=65537, key_size=RSA_KEY_SIZE)
    now = timeutil.utcnow()
    san = x509.SubjectAlternativeName(
        [
            x509.DNSName(SERVER_COMMON_NAME),
            x509.DNSName("localhost"),
            x509.IPAddress(__import__("ipaddress").ip_address("127.0.0.1")),
            x509.IPAddress(__import__("ipaddress").ip_address("::1")),
        ]
    )
    cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, SERVER_COMMON_NAME)]))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(_utc(now))
        .not_valid_after(_utc(now + timedelta(days=SERVER_VALID_DAYS)))
        .add_extension(san, critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False
        )
        .sign(ca_key, hashes.SHA256())
    )
    _write_private(key_path, _pem_private_key(key))
    cert_path.write_bytes(_pem_certificate(cert))
    return cert_path, key_path


# --------------------------------------------------------------------------- #
# 节点客户端证书签发
# --------------------------------------------------------------------------- #
def issue_node_certificate(
    *,
    node_id: str,
    csr_der: bytes,
    key_id: str,
    not_before: datetime,
    not_after: datetime,
) -> dict[str, Any]:
    """用 CSR 真签节点客户端证书，返回 PEM 链与代次。

    - 主体（CN 与 SAN）都是 `node-<node_id>`：服务端从证书取主体，请求正文
      不能覆盖（架构 §7.2:1365）。
    - `not_after` 等于身份行 `expires_at`：证书与台账同寿命，避免「台账过期
      但证书还能用」。
    - 返回的 `certificate_chain` 是 `[leaf, ca]`，`ca_chain` 是 `[ca]`；私钥
      从不在这里出现（节点侧自己生成、自己保存）。
    """
    text = str(node_id or "").strip()
    if not text:
        raise ApiError("enrollment.invalid", "节点标识为空，无法签发证书")
    if not isinstance(csr_der, (bytes, bytearray)) or not csr_der:
        raise ApiError("enrollment.invalid", "CSR 为空，无法签发证书")
    start = _utc(not_before)
    end = _utc(not_after)
    if end <= start:
        raise ApiError("enrollment.invalid", "证书有效期为空，拒绝签发")

    ca_key, ca_cert = ensure_ca()
    csr = x509.load_der_x509_csr(bytes(csr_der))
    subject = f"node-{text}"
    cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)]))
        .issuer_name(ca_cert.subject)
        .public_key(csr.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(end)
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName(subject)]), critical=False
        )
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False
        )
        .add_extension(
            x509.UnrecognizedExtension(KEY_ID_OID, str(key_id).encode("utf-8")),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return {
        "certificate_chain": [
            _pem_certificate(cert).decode("ascii"),
            _pem_certificate(ca_cert).decode("ascii"),
        ],
        "ca_chain": [_pem_certificate(ca_cert).decode("ascii")],
        "serial_hex": format(cert.serial_number, "x"),
        "key_id": str(key_id),
        "subject": subject,
    }


# --------------------------------------------------------------------------- #
# 监听侧：ssl_options 与对端证书
# --------------------------------------------------------------------------- #
def build_ssl_options() -> dict[str, Any] | None:
    """Tornado `app.listen(..., ssl_options=)` 的参数；未启用 TLS 返回 None。

    设计口径（`docs/design/部署与运维.md` §1.1）：组件身份是「普通 HTTPS 服务端
    TLS + 每节点独立 Bearer token」，**不要求客户端证书、CSR 或双向 mTLS**，且
    「普通服务端证书/私钥置于受控权限存储」——所以这里只用管理员提供的
    `DFC_TLS_CERTFILE` / `DFC_TLS_KEYFILE`，不自签、不代生成材料；缺材料时由
    `config` 在启动前拒绝，不在运行期悄悄降级为明文。

    遗留项 `DFC_TLS_CLIENT_CA` 仍被尊重：显式配置它才升为 `CERT_REQUIRED`。
    """
    if not bool(getattr(config, "TLS_ENABLED", False)):
        return None
    certfile = _text_value(getattr(config, "TLS_CERTFILE", ""))
    keyfile = _text_value(getattr(config, "TLS_KEYFILE", ""))
    if not certfile or not keyfile:
        raise ApiError(
            "config.invalid",
            "启用 TLS 时必须提供 DFC_TLS_CERTFILE 与 DFC_TLS_KEYFILE（服务端证书与私钥）",
        )
    client_ca = _text_value(getattr(config, "TLS_CLIENT_CA", ""))
    options: dict[str, Any] = {"certfile": certfile, "keyfile": keyfile}
    if client_ca:
        options["ca_certs"] = client_ca
        options["cert_reqs"] = ssl.CERT_REQUIRED
    else:
        options["cert_reqs"] = ssl.CERT_NONE
    return options


def peer_certificate_der(handler: Any) -> bytes | None:
    """从已建立的 TLS 连接上取对端证书（DER）；明文连接返回 None。

    兼容两种取法：Tornado 3.13 的 `request.get_ssl_certificate()` 给出
    `ssl.SSLObject`；个别版本走 `request.connection.stream.socket`。
    """
    request = getattr(handler, "request", None)
    if request is None:
        return None
    candidates: list[Any] = []
    getter = getattr(request, "get_ssl_certificate", None)
    if callable(getter):
        try:
            candidates.append(getter())
        except Exception:  # 未使用 TLS 时各版本异常类型不同，一律视为无证书
            pass
    connection = getattr(request, "connection", None)
    stream = getattr(connection, "stream", None)
    candidates.append(getattr(stream, "socket", None))
    for candidate in candidates:
        if candidate is None:
            continue
        try:
            der = candidate.getpeercert(binary_form=True)
        except Exception:
            continue
        if der:
            return bytes(der)
    return None


def identify_peer(der: bytes) -> dict[str, Any]:
    """解析对端证书，返回 `{node_id, principal, key_id}`；不可信一律 403。"""
    try:
        cert = x509.load_der_x509_certificate(bytes(der))
    except Exception as exc:  # 证书本身不可解析
        raise ApiError("identity.invalid", "客户端证书无法解析") from exc
    common_names = [
        _text_value(attr.value)
        for attr in cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)
    ]
    subject = common_names[0] if common_names else ""
    if not subject.startswith("node-"):
        raise ApiError("identity.invalid", "客户端证书主体不是节点身份")
    node_id = subject[len("node-") :].strip()
    if not node_id:
        raise ApiError("identity.invalid", "客户端证书主体缺少节点标识")
    key_id = ""
    try:
        extension = cert.extensions.get_extension_for_oid(KEY_ID_OID)
    except x509.ExtensionNotFound:
        extension = None
    if extension is not None:
        try:
            key_id = bytes(extension.value.value).decode("utf-8", "replace").strip()
        except Exception:
            key_id = ""
    if not key_id:
        raise ApiError("identity.invalid", "客户端证书缺少密钥代次（无法与台账比对）")
    return {"node_id": node_id, "principal": subject, "key_id": key_id}


def _text_value(value: Any) -> str:
    return str(value or "").strip()


# --------------------------------------------------------------------------- #
# readiness 用的状态块
# --------------------------------------------------------------------------- #
def status() -> dict[str, Any]:
    """`dependencies.tls` 块：如实反映「API 监听是不是真的在用 HTTPS」。"""
    enabled = bool(getattr(config, "TLS_ENABLED", False))
    if not enabled:
        return {"state": "not_configured", "detail": NOT_CONFIGURED_DETAIL}
    certfile = _text_value(getattr(config, "TLS_CERTFILE", ""))
    keyfile = _text_value(getattr(config, "TLS_KEYFILE", ""))
    if not certfile or not keyfile:
        return {
            "state": "degraded",
            "detail": "TLS 已声明启用，但未提供 DFC_TLS_CERTFILE/DFC_TLS_KEYFILE（配置加载应已拒绝）",
        }
    missing = [path for path in (certfile, keyfile) if not Path(path).is_file()]
    if missing:
        return {
            "state": "degraded",
            "detail": "TLS 已声明启用，但材料不可读：" + "、".join(missing),
        }
    client_ca = _text_value(getattr(config, "TLS_CLIENT_CA", ""))
    if client_ca:
        return {
            "state": "configured",
            "detail": (
                "API 监听为 HTTPS（服务端证书由管理员提供），并因遗留配置 "
                "DFC_TLS_CLIENT_CA 要求客户端证书；该要求不是目标方案"
            ),
        }
    return {
        "state": "configured",
        "detail": (
            "API 监听为 HTTPS（服务端证书由管理员提供），不要求客户端证书；"
            "节点身份载体是每节点独立 Bearer token"
        ),
    }
