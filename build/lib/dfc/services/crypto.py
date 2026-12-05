"""数据源凭据的静态加密（架构文档 §9.5.2–§9.5.4）。

只做一件事：把 {@code password} 之类的凭据加密成
`v1:<key_id>:<nonce_b64>:<ciphertext_b64>` 存进 `dfc_datasource.cred_cipher`，
需要时再解回来交给连接器。明文**永不**出现在响应体、日志和审计里。

两条硬纪律：

1. AAD 绑定数据源 `id`。把 A 数据源的密文拷到 B 数据源行上，解密会失败——
   否则一次误拷贝就能让连接器用错凭据连到错库。
2. 密钥不进库。缺密钥且库内已有密文时，调用方必须拒绝启动（见
   `dfc/services/auth/bootstrap.check_secret_key`），不能静默跳过，
   否则解密失败会被误报成"连接参数错误"。
"""

from __future__ import annotations

import base64
import binascii
import os
from typing import Any

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from dfc.common.errors import ApiError
from dfc.config import SecretKeyring

#: 密文格式前缀；`v1` 表示 AES-256-GCM + 四段格式
PREFIX = "v1"
#: GCM 要求的 96 bit 随机 IV
NONCE_BYTES = 12
SEGMENTS = 4


class CredentialError(RuntimeError):
    """密文无法解密（密钥缺失、AAD 不匹配或数据损坏）。"""


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def _unb64(text: str) -> bytes:
    try:
        return base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise CredentialError("密文段不是合法 base64") from exc


def _aad(datasource_id: str) -> bytes:
    if not datasource_id:
        raise CredentialError("AAD 需要数据源 id")
    return datasource_id.encode("utf-8")


def encrypt(keyring: SecretKeyring, datasource_id: str, plaintext: str) -> str:
    """加密一份凭据明文，返回可直接入库的四段字符串。"""
    if keyring is None:
        raise CredentialError("未配置 DFC_SECRET_KEY，不能保存数据源凭据")
    nonce = os.urandom(NONCE_BYTES)
    ciphertext = AESGCM(keyring.active).encrypt(nonce, plaintext.encode("utf-8"), _aad(datasource_id))
    return f"{PREFIX}:{keyring.active_id}:{_b64(nonce)}:{_b64(ciphertext)}"


def decrypt(keyring: SecretKeyring | None, datasource_id: str, blob: str) -> str:
    """解密一份凭据；密钥环里没有对应 `key_id` 时抛 `CredentialError`。"""
    if keyring is None:
        raise CredentialError("未配置 DFC_SECRET_KEY，不能读取数据源凭据")
    parts = blob.split(":")
    if len(parts) != SEGMENTS or parts[0] != PREFIX:
        raise CredentialError("密文格式不是 v1:<key_id>:<nonce>:<ciphertext>")
    key_id = parts[1]
    key = keyring.get(key_id)
    if key is None:
        raise CredentialError(f"密钥环里没有 key_id={key_id}，无法解密（需要保留旧密钥）")
    nonce = _unb64(parts[2])
    if len(nonce) != NONCE_BYTES:
        raise CredentialError("nonce 长度不是 12 字节")
    ciphertext = _unb64(parts[3])
    try:
        return AESGCM(key).decrypt(nonce, ciphertext, _aad(datasource_id)).decode("utf-8")
    except InvalidTag as exc:
        raise CredentialError("密文校验失败（AAD 不匹配或数据被篡改）") from exc
    except UnicodeDecodeError as exc:
        raise CredentialError("密文解出的字节不是 UTF-8") from exc


def key_id_of(blob: str) -> str | None:
    """从密文里取 `key_id`，用于轮换统计与启动检查。"""
    parts = blob.split(":")
    if len(parts) != SEGMENTS or parts[0] != PREFIX:
        return None
    return parts[1]


def _credentials_object(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ApiError("common.bad_param", "凭据内容不合法：应该是一组「名称 → 值」的配对，请按数据源要求的项目重新填写")
    merged: dict[str, str] = {}
    for name, item in value.items():
        if not isinstance(name, str) or not name:
            raise ApiError("common.bad_param", "凭据内容不合法：每一项都要有名称，请检查后重新填写")
        if item is None:
            continue
        if isinstance(item, bool) or not isinstance(item, (str, int, float)):
            raise ApiError("common.bad_param", "凭据内容不合法：这一项的值只能是文字或数字，请检查后重新填写")
        merged[name] = str(item)
    return merged


def pack_credentials(keyring: SecretKeyring, datasource_id: str, credentials: Any) -> str | None:
    """把请求里的 `credentials` 对象整体加密；空对象返回 None（无凭据）。"""
    if credentials is None:
        return None
    merged = _credentials_object(credentials)
    if not merged:
        return None
    import json

    return encrypt(keyring, datasource_id, json.dumps(merged, ensure_ascii=False, sort_keys=True))


def unpack_credentials(keyring: SecretKeyring | None, datasource_id: str, blob: str | None) -> dict[str, str]:
    """解出凭据对象给连接器用；没有密文返回空字典。"""
    if not blob:
        return {}
    import json

    plain = decrypt(keyring, datasource_id, blob)
    try:
        value = json.loads(plain)
    except json.JSONDecodeError as exc:
        raise CredentialError("凭据明文不是 JSON 对象") from exc
    if not isinstance(value, dict):
        raise CredentialError("凭据明文不是 JSON 对象")
    return {str(k): str(v) for k, v in value.items()}