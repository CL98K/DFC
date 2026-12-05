"""口令哈希与强度校验（架构设计 §9.3）。

算法：`hashlib.scrypt`，参数 `n=8192, r=8, p=1, dklen=32, maxmem=64MiB`。
`maxmem` 必须显式传：部分 OpenSSL 构建的内存估算偏低，不传会抛
`ValueError: memory limit exceeded`。

存储串：`scrypt$<n>$<r>$<p>$<salt_b64>$<hash_b64>`。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import string

from dfc.common.errors import ApiError

SCRYPT_N = 8192
SCRYPT_R = 8
SCRYPT_P = 1
SCRYPT_DKLEN = 32
SCRYPT_MAXMEM = 64 * 1024 * 1024

SALT_BYTES = 16
ALGORITHM = "scrypt"

PASSWORD_MIN_LENGTH = 8
PASSWORD_MAX_LENGTH = 128

#: 生成初始口令用字符集：去掉易混淆的 0O1lI
_RANDOM_ALPHABET = "".join(
    ch for ch in (string.ascii_letters + string.digits) if ch not in "0O1lI"
)


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def hash_password(password: str) -> str:
    """按当前参数哈希口令，返回可入库的存储串。"""
    salt = secrets.token_bytes(SALT_BYTES)
    digest = hashlib.scrypt(
        password.encode("utf-8"),
        salt=salt,
        n=SCRYPT_N,
        r=SCRYPT_R,
        p=SCRYPT_P,
        dklen=SCRYPT_DKLEN,
        maxmem=SCRYPT_MAXMEM,
    )
    return f"{ALGORITHM}${SCRYPT_N}${SCRYPT_R}${SCRYPT_P}${_b64(salt)}${_b64(digest)}"


def verify_password(password: str, stored: str) -> tuple[bool, bool]:
    """校验口令，返回 `(是否通过, 是否需要按当前参数重算)`。

    未知算法或损坏的存储串一律返回 `(False, False)`，绝不放行。
    """
    parts = (stored or "").split("$")
    if len(parts) != 6 or parts[0] != ALGORITHM:
        return False, False
    try:
        n = int(parts[1], 10)
        r = int(parts[2], 10)
        p = int(parts[3], 10)
        salt = base64.b64decode(parts[4], validate=True)
        expected = base64.b64decode(parts[5], validate=True)
    except (ValueError, TypeError):
        return False, False
    if not salt or not expected:
        return False, False
    try:
        candidate = hashlib.scrypt(
            password.encode("utf-8"),
            salt=salt,
            n=n,
            r=r,
            p=p,
            dklen=len(expected),
            maxmem=SCRYPT_MAXMEM,
        )
    except ValueError:  # 参数非法（例如存储串被篡改）
        return False, False
    ok = hmac.compare_digest(candidate, expected)
    needs_rehash = ok and (n, r, p, len(expected)) != (SCRYPT_N, SCRYPT_R, SCRYPT_P, SCRYPT_DKLEN)
    return ok, needs_rehash


def random_password(length: int = 12) -> str:
    """生成一次性初始口令（大小写 + 数字，剔除易混淆字符）。"""
    return "".join(secrets.choice(_RANDOM_ALPHABET) for _ in range(length))


def policy_violation(account: str, password: str) -> str | None:
    """返回不合规原因；合规返回 None。"""
    from dfc.services.auth.weak import is_weak

    if not isinstance(password, str) or not password:
        return "口令不能为空"
    if password != password.strip():
        return "口令不能以空白字符开头或结尾"
    if len(password) < PASSWORD_MIN_LENGTH or len(password) > PASSWORD_MAX_LENGTH:
        return f"口令长度必须在 {PASSWORD_MIN_LENGTH} 到 {PASSWORD_MAX_LENGTH} 个字符之间"
    if account and password.lower() in {account.lower(), account.lower() + "1", "1" + account.lower()}:
        return "口令不能与账号相同或过于接近"
    if is_weak(password):
        return "口令过于常见，请更换"
    return None


def assert_policy(account: str, password: str) -> None:
    """不合规即抛 `auth.password_policy`。"""
    reason = policy_violation(account, password)
    if reason is not None:
        raise ApiError("auth.password_policy", reason)


def dummy_verify(password: str) -> None:
    """账号不存在时也跑一次同代价哈希，压平时间侧信道。"""
    verify_password(password, _DUMMY_HASH)


_DUMMY_HASH = hash_password(secrets.token_urlsafe(16))
