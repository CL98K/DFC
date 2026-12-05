"""弱口令集（架构设计 §9.3 第 5 条）。

设计中要求内置 `dfc/services/auth/top5000.txt`（5000 条常见口令）。当前实现用
「基础词 + 常见后缀/大小写变形」**生成**同量级的候选集（约 4.3k 条），无需外部
数据文件；上线前把运维侧的标准弱口令表放进 `WEAK_LIST_PATH` 即可整体替换，
`is_weak()` 的调用方无需改动。
"""

from __future__ import annotations

from pathlib import Path

#: 若存在该文件，则以文件内容（每行一条，忽略空行与 # 注释）为准
WEAK_LIST_PATH = Path(__file__).with_name("top5000.txt")

_BASE_WORDS = """
123456 1234567 12345678 123456789 1234567890 111111 1111111 11111111 000000 666666 888888
123123 112233 121212 654321 520520 1314520 1qaz2wsx qazwsx qwerty qwertyuiop asdfgh asdfghjkl
zxcvbn zxcvbnm 1q2w3e4r 1qaz2wsx3edc qwe123 abc123 abcd1234 a123456 aa123456
password passw0rd p@ssw0rd password1 password123 pass1234 admin admin123 admin888 administrator
root toor test test123 guest user user123 manager system super superman master welcome
iloveyou princess sunshine monkey dragon shadow michael jennifer jordan hunter football
baseball batman starwars whatever letmein trustno1 hello hello123 freedom flower
woaini woaini1314 5201314 7758521 qq123456 wechat taobao alipay baidu google
changeme default secret secret123 temp temp123 p@ssword qwerty123 zxcvbnm123
dfc dfc123 dfc123456 dfc@1234 data fabric datafabric cloud datacloud
""".split()

_SUFFIXES = ("", "0", "1", "12", "123", "1234", "12345", "2024", "2025", "2026", "!", "@", "#", "1!", "123!", "!@#")


def _build() -> frozenset[str]:
    if WEAK_LIST_PATH.is_file():
        words = {
            line.strip()
            for line in WEAK_LIST_PATH.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
        return frozenset(words)
    generated: set[str] = set()
    for base in _BASE_WORDS:
        for suffix in _SUFFIXES:
            generated.add(base + suffix)
            generated.add(base.capitalize() + suffix)
            generated.add(base.upper() + suffix)
    return frozenset(generated)


_WEAK = _build()


def is_weak(password: str) -> bool:
    """口令是否落在弱口令集内（大小写不敏感）。"""
    return password.lower() in _WEAK or password in _WEAK


def size() -> int:
    """当前弱口令集规模（用于启动日志与报告）。"""
    return len(_WEAK)
