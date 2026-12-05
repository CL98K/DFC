"""节点 OS 传输凭据的成对加密/解密（架构 §9.5.7，契约 §9.6）。

口径（全部来自架构 `docs/design/数织云DFC架构设计.md:2551-2552`）：

- 用户名与口令**都**用平台密钥环（AES-256-GCM）加密后分别写
  `dfc_node.os_username_cipher` / `dfc_node.os_password_cipher`（迁移 0056 加列）。
- AAD 绑定「node_id + 字段用途 + 格式版本」：两列密文不能互换，也不能跨节点复用。
- 明文只在内存里出现；本模块不写日志、不写审计、不返回任何明文供上层落盘。
- 缺钥 / 未知密钥版本 / 认证失败一律 fail closed：抛 `ApiError`，不降级为明文、
  不回退为「忽略凭据」，也不把密文当明文用。
- 只提供成对写入/替换（`encrypt_pair`）与执行期成对解密（`decrypt_pair`）；
  没有「读凭据」「清空凭据」的上层 API，替换由 `node.replace_credentials` 负责。
- 复用 `dfc/services/crypto.py` 的密钥环与轮换合同：密文自带 `key_id`，
  轮换时保留旧密钥即可解密旧密文。

本模块不做业务编排（不查库、不写审计）；必填与长度按契约 §9.6 :1221 的客户错误码
抛出（username → `node.username_required`、password → `node.password_required`）。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import ApiError, bad_param
from dfc.services import crypto

#: 密文格式版本；进 AAD，格式一旦升级必须换新版本号而不是静默重解释。
FORMAT_VERSION = "v1"

#: 字段用途；进 AAD，保证用户名密文与口令密文不能互换。
FIELD_USERNAME = "username"
FIELD_PASSWORD = "password"

USERNAME_MAX = 128
PASSWORD_MAX = 512

#: 密钥不可用 / 不可解时的客户文案（不含用户名、口令、密文或密钥本身）。
KEYRING_MISSING_MESSAGE = "平台这边的加密密钥不可用，现在还不能保存节点凭据，请联系维护人员"
ENVELOPE_UNREADABLE_MESSAGE = (
    "节点 OS 凭据解不开（密钥版本或密文完整性不符），节点维护暂不可用，请联系维护人员"
)

REQUIRED_MESSAGE = "必填"

#: 成对凭据各字段缺失/非法时对外的客户错误码（契约 §9.6 :1221）；其余字段退回 bad_param。
REQUIRED_CODES = {
    "username": "node.username_required",
    "password": "node.password_required",
}


def _reject(name: str, detail: str) -> None:
    """按字段给客户错误码；文案不含字段值。"""
    code = REQUIRED_CODES.get(name)
    if code is not None:
        raise ApiError(code, detail)
    raise bad_param(name, detail)


def aad_of(node_id: str) -> str:
    """节点级 AAD 前缀（保留给按节点绑定的调用方与旧引用）。"""
    return f"node:{node_id}"


def field_aad_of(node_id: str, field: str) -> str:
    """单字段 AAD：node_id + 字段用途 + 格式版本（架构 §9.5.7 要求三者都绑定）。"""
    return f"{aad_of(node_id)}:{field}:{FORMAT_VERSION}"


def key_version(blob: Any) -> str | None:
    """密文自带的密钥版本（`key_id`）；审计只记这个非秘密标识。"""
    return crypto.key_id_of(str(blob or ""))


def _require_text(value: Any, name: str, *, limit: int) -> str:
    """字段基础校验；错误文案不出现字段值，只说明「为什么」。"""
    if not isinstance(value, str):
        _reject(name, REQUIRED_MESSAGE)
    if not value.strip():
        _reject(name, REQUIRED_MESSAGE)
    if len(value) > limit:
        _reject(name, f"不能超过 {limit} 个字符")
    return value


def _require_keyring(keyring: Any):
    """校验调用方下传的密钥环；缺失就 fail closed（不降级、不写明文）。

    keyring 由调用链显式下传（`dfc/web/handlers/node.py` 用 `self.ctx.keyring`），
    本模块不自己读环境变量、也不取任何全局单例：线上应用在 `dfc/app.py` 里
    `config.load_keyring()` 之后把同一个 keyring 放进 `AppContext` 再显式下发。
    """
    if keyring is None:
        raise ApiError("setting.config_not_ready", KEYRING_MISSING_MESSAGE)
    return keyring


def encrypt_pair(
    *, node_id: str, username: str, password: str, keyring: Any
) -> tuple[str, str]:
    """把 OS 用户名与口令分别加密；返回 `(username_cipher, password_cipher)`。

    两列用同一密钥环、同一格式版本，但 AAD 不同，因此不能互换或跨节点搬运。
    """
    clean_node = _require_text(node_id, "node_id", limit=128)
    clean_username = _require_text(username, "username", limit=USERNAME_MAX)
    # 口令允许任意可见字符，但必须非空白；原样加密（不去空白、不改大小写）。
    if not isinstance(password, str) or not password.strip():
        _reject(FIELD_PASSWORD, REQUIRED_MESSAGE)
    if len(password) > PASSWORD_MAX:
        _reject(FIELD_PASSWORD, f"不能超过 {PASSWORD_MAX} 个字符")

    keyring = _require_keyring(keyring)
    try:
        username_cipher = crypto.encrypt(
            keyring, field_aad_of(clean_node, FIELD_USERNAME), clean_username.strip()
        )
        password_cipher = crypto.encrypt(
            keyring, field_aad_of(clean_node, FIELD_PASSWORD), password
        )
    except crypto.CredentialError as exc:
        raise ApiError("setting.config_not_ready", KEYRING_MISSING_MESSAGE) from exc
    return username_cipher, password_cipher


def decrypt_pair(
    *, node_id: str, username_cipher: str, password_cipher: str, keyring: Any
) -> tuple[str, str]:
    """成对解出 OS 用户名与口令（只在内存里）。

    缺值、密钥版本未知、AAD 不匹配或认证失败都 fail closed 抛 `ApiError`；
    异常文案不含用户名、口令或密文片段。
    """
    clean_node = str(node_id or "").strip()
    if not clean_node:
        raise bad_param("node_id", REQUIRED_MESSAGE)
    for name, blob in (
        ("os_username_cipher", username_cipher),
        ("os_password_cipher", password_cipher),
    ):
        if not isinstance(blob, str) or not blob.strip():
            raise ApiError("setting.config_not_ready", ENVELOPE_UNREADABLE_MESSAGE)

    keyring = _require_keyring(keyring)
    try:
        username = crypto.decrypt(
            keyring, field_aad_of(clean_node, FIELD_USERNAME), str(username_cipher)
        )
        password = crypto.decrypt(
            keyring, field_aad_of(clean_node, FIELD_PASSWORD), str(password_cipher)
        )
    except crypto.CredentialError as exc:
        raise ApiError("setting.config_not_ready", ENVELOPE_UNREADABLE_MESSAGE) from exc
    return username, password