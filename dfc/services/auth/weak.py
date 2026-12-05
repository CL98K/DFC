"""弱口令集（架构设计 §9.3 第 5 条）。

设计 §9.3.6 要求内置 `dfc/services/auth/top5000.txt`（5000 条常见口令）。本模块：

- **文件为准**：`WEAK_LIST_PATH` 存在时逐行读取（忽略空行与 `#` 注释，每行一条）；
- **内置兜底**：文件缺失时用下面同一套确定性生成器产出**同一份 5000 条**集合，
  因此「少了一个数据文件」不会静默缩小防线，当前来源由 `source()` 暴露给启动日志；
- **归一化**：加载与查询两侧都对口令做 NFKC + 去首尾空白 + 小写，防止用全角字符或
  大小写变形绕过弱口令判定；
- **重新生成数据文件**：`python -m dfc.services.auth.weak --write`（无需网络）。

生成器按基词轮转，每个基词依次贡献 `+常见后缀` → `leet 化+后缀` → `+年份` →
`单字符 leet 化` → `基词重复`，全局去重后取前 `TABLE_SIZE` 条（逐个基词轮转可保证
截断时各基词的覆盖度均匀，不会出现「后面的基词完全没有年份变体」）。词表只来自本
文件的 `_BASE_WORDS`，不引入任何外部字典。
"""

from __future__ import annotations

import unicodedata
from collections.abc import Iterator
from pathlib import Path

#: 若存在该文件，则以文件内容（每行一条，忽略空行与 # 注释）为准
WEAK_LIST_PATH = Path(__file__).with_name("top5000.txt")

#: 设计 §9.3.6 要求的清单规模
TABLE_SIZE = 5000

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

_YEARS = tuple(str(year) for year in range(2000, 2027))

#: 全量 leet 替换（a/e/i/o/s → @/3/1/0/5）
_LEET = str.maketrans({"a": "@", "e": "3", "i": "1", "o": "0", "s": "5"})

#: 逐字符 leet 化时参与替换的字符
_LEET_SINGLE = "aeios"


def _normalize(text: str) -> str:
    """NFKC + 去首尾空白 + 小写（加载与查询共用同一口径）。"""
    return unicodedata.normalize("NFKC", text).strip().lower()


def _candidates() -> Iterator[str]:
    """按「基词轮转 + 变体优先级」产出候选（已归一化、流内去重）。"""
    seen: set[str] = set()
    bases: list[str] = []
    for word in _BASE_WORDS:
        base = _normalize(word)
        if base and base not in bases:
            bases.append(base)
    for base in bases:
        leet = base.translate(_LEET)
        variants: list[str] = [base + suffix for suffix in _SUFFIXES]
        variants += [leet + suffix for suffix in _SUFFIXES]
        variants += [base + year for year in _YEARS]
        variants += [
            base[:index] + base[index].translate(_LEET) + base[index + 1:] + suffix
            for index, char in enumerate(base)
            if char in _LEET_SINGLE
            for suffix in ("", "1", "123", "!")
        ]
        variants.append(base + base)
        for candidate in variants:
            if candidate in seen:
                continue
            seen.add(candidate)
            yield candidate


def _builtin() -> frozenset[str]:
    """内置生成集（文件缺失时的兜底，与数据文件内容一致）。"""
    rows: list[str] = []
    for candidate in _candidates():
        rows.append(candidate)
        if len(rows) >= TABLE_SIZE:
            break
    return frozenset(rows)


def _load_file(path: Path) -> frozenset[str] | None:
    """读数据文件；不存在或无有效行时返回 None。"""
    if not path.is_file():
        return None
    words = {
        _normalize(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }
    words.discard("")
    return frozenset(words) or None


def _build(path: Path | None = None) -> tuple[str, frozenset[str]]:
    """返回 `(来源, 集合)`；来源为 `"file"` 或 `"generated"`。"""
    loaded = _load_file(WEAK_LIST_PATH if path is None else path)
    if loaded is not None:
        return "file", loaded
    return "generated", _builtin()


_SOURCE, _WEAK = _build()


def is_weak(password: str) -> bool:
    """口令是否落在弱口令集内（大小写、全角、首尾空白不敏感）。"""
    if not isinstance(password, str):
        return False
    return _normalize(password) in _WEAK


def size() -> int:
    """当前弱口令集规模（用于启动日志与报告）。"""
    return len(_WEAK)


def source() -> str:
    """当前弱口令集来源：`"file"` 或 `"generated"`（供启动自检/日志）。"""
    return _SOURCE


def write_list(path: Path | None = None) -> Path:
    """把内置集合写成数据文件（LF、无 BOM、全小写、去重）。"""
    target = WEAK_LIST_PATH if path is None else path
    rows = sorted(_builtin())
    target.write_text("\n".join(rows) + "\n", encoding="utf-8", newline="\n")
    return target


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="dfc.services.auth.weak", description="弱口令表工具")
    parser.add_argument("--write", action="store_true", help=f"生成 {WEAK_LIST_PATH.name}")
    parser.add_argument("--stat", action="store_true", help="只打印规模与来源")
    args = parser.parse_args(argv)
    if args.write:
        target = write_list()
        print(f"written {target} ({TABLE_SIZE} rows)")
    if args.stat or not args.write:
        print(f"size={size()} source={source()} path={WEAK_LIST_PATH}")
    return 0


if __name__ == "__main__":  # pragma: no cover - 手工工具入口
    raise SystemExit(main())
