"""弱口令表：数据文件形状、加载口径与归一化（设计 §9.3.6）。

设计依据 `docs/design/数织云DFC架构设计.md:2526-2537`（§9.3.6 强度与常见口令表）：
设计要求「打包 5000 条常见口令清单到 `dfc/services/auth/top5000.txt`」，本文件把这
条要求钉成可执行的形状约束（条数/去重/小写/无 BOM/LF），并锁住三条容易漂移的性质：

1. **文件与内置生成集必须一致** —— 数据文件是 `weak.py` 生成器的物化产物，
   任一改动而不同步重新生成，都会被第 5 组用例打回；
2. **加载与查询同一归一化口径**（NFKC + 去首尾空白 + 小写），防止全角字符或大小写
   变形绕过弱口令判定；
3. **文件缺失时的兜底**是「同一份 5000 条」，不是空集也不是缩小集（fail-open 的
   保险由 `weak.source()` 暴露给启动日志，而非静默降级）。

`tests/unit/conftest.py` 已把仓库根加入 `sys.path`，故 `PYTHONPATH=.` 亦可直接运行。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dfc.services.auth import password as passwords
from dfc.services.auth import weak

#: 与设计 §9.3.6 一致
EXPECTED_ROWS = 5000

#: 命中用例：(口令, 说明)
HITS = (
    ("password1", "清单原文"),
    ("PASSWORD1", "大小写变形"),
    ("Password123", "首字母大写 + 数字后缀"),
    ("ｐａｓｓｗｏｒｄ１", "全角字符（NFKC 归一化）"),
    ("  password1  ", "首尾空白"),
    ("p@ssw0rd", "基词自带 leet 变体"),
    ("1234567890", "纯数字弱口令"),
)

#: 不命中用例
MISSES = (
    ("Tr0ub4dor&3xK9z", "长度 15 的随机串"),
    ("Zq7!vLm2@Rt9", "随机大小写符号混合"),
    ("", "空串（由调用方先做非空校验）"),
)


def _rows() -> list[str]:
    return weak.WEAK_LIST_PATH.read_text(encoding="utf-8").splitlines()


class TestFileShape:
    """数据文件本身必须满足设计对「5000 条清单」的形状要求。"""

    def test_file_exists(self):
        assert weak.WEAK_LIST_PATH.is_file(), f"缺少 {weak.WEAK_LIST_PATH}"
        assert weak.WEAK_LIST_PATH.name == "top5000.txt"

    def test_exactly_5000_rows(self):
        rows = _rows()
        assert len(rows) == EXPECTED_ROWS
        assert weak.TABLE_SIZE == EXPECTED_ROWS

    def test_no_blank_lines(self):
        rows = _rows()
        assert all(row.strip() for row in rows), "存在空行/纯空白行"

    def test_no_duplicates(self):
        rows = _rows()
        assert len(set(rows)) == len(rows) == EXPECTED_ROWS

    def test_all_lowercase_and_trimmed(self):
        rows = _rows()
        bad = [row for row in rows if row != row.strip() or row != row.lower()]
        assert not bad, f"存在非小写/含首尾空白的行：{bad[:5]}"

    def test_no_bom_and_lf_only(self):
        raw = weak.WEAK_LIST_PATH.read_bytes()
        assert not raw.startswith(b"\xef\xbb\xbf"), "文件带 UTF-8 BOM"
        assert b"\r" not in raw, "存在 CR（需为 LF 换行）"
        assert raw.endswith(b"\n"), "文件末尾缺换行"
        raw.decode("utf-8")  # 必须是合法 UTF-8

    def test_entries_fit_password_length_policy(self):
        """清单条目本身要能被当作「口令」比较，故不应超过长度上限。"""
        rows = _rows()
        assert max(len(row) for row in rows) <= passwords.PASSWORD_MAX_LENGTH
        assert min(len(row) for row in rows) >= 4


class TestLoad:
    """加载口径：文件优先、整表进集合、来源可观测。"""

    def test_source_is_file(self):
        assert weak.source() == "file", "数据文件存在时必须以文件为准"

    def test_size_matches_file(self):
        assert weak.size() == EXPECTED_ROWS == len(_rows())

    def test_every_row_loaded(self):
        assert weak._WEAK == frozenset(_rows())

    def test_lookup_is_constant_set_membership(self):
        assert isinstance(weak._WEAK, frozenset)

    def test_file_and_builtin_do_not_drift(self):
        """数据文件必须是生成器的物化产物；改生成器需重新 `--write`。"""
        assert weak._builtin() == frozenset(_rows()), (
            "top5000.txt 与 weak._builtin() 不一致："
            "请运行 `python -m dfc.services.auth.weak --write` 重新生成"
        )


class TestMissingFileFallback:
    """文件缺失的行为：兜底同一份 5000 条，并如实标注来源。"""

    def test_load_file_returns_none_when_absent(self, tmp_path: Path):
        assert weak._load_file(tmp_path / "top5000.txt") is None

    def test_build_falls_back_to_generated(self, tmp_path: Path):
        source, words = weak._build(tmp_path / "top5000.txt")
        assert source == "generated"
        assert len(words) == EXPECTED_ROWS
        assert words == weak._builtin()

    def test_fallback_is_not_smaller_than_file(self, tmp_path: Path):
        _, words = weak._build(tmp_path / "top5000.txt")
        assert len(words) == len(weak._WEAK), "兜底集不得小于数据文件"

    def test_blank_file_is_treated_as_absent(self, tmp_path: Path):
        path = tmp_path / "top5000.txt"
        path.write_text("\n# 只有注释\n\n", encoding="utf-8")
        assert weak._load_file(path) is None

    def test_comments_and_blank_lines_ignored(self, tmp_path: Path):
        path = tmp_path / "custom.txt"
        path.write_text("# 注释\nABC123\n\n  xyz789  \nabc123\n", encoding="utf-8")
        assert weak._load_file(path) == frozenset({"abc123", "xyz789"})


class TestIsWeak:
    """命中/不命中与归一化口径。"""

    @pytest.mark.parametrize(("password", "why"), HITS)
    def test_hits(self, password: str, why: str):
        assert weak.is_weak(password) is True, why

    @pytest.mark.parametrize(("password", "why"), MISSES)
    def test_misses(self, password: str, why: str):
        assert weak.is_weak(password) is False, why

    def test_non_string_is_not_weak(self):
        assert weak.is_weak(None) is False
        assert weak.is_weak(12345678) is False

    def test_normalize_rule(self):
        assert weak._normalize("  ＰＡＳＳＷＯＲＤ１ ") == "password1"

    def test_hit_matches_exact_file_row(self):
        row = _rows()[0]
        assert weak.is_weak(row) and weak.is_weak(row.upper())


class TestPolicyIntegration:
    """与 `password.policy_violation` 的组合口径（弱表只是其中一条规则）。"""

    def test_weak_password_rejected_with_message(self):
        reason = passwords.policy_violation("alice", "password1")
        assert reason == "口令过于常见，请更换"

    def test_whitespace_rejected_by_earlier_rule(self):
        reason = passwords.policy_violation("alice", " password1 ")
        assert reason == "口令不能以空白字符开头或结尾"

    def test_strong_password_passes(self):
        assert passwords.policy_violation("alice", "Tr0ub4dor&3xK9z") is None


class TestWriteList:
    """`--write` 的落盘形状（回归：重新生成必须幂等）。"""

    def test_write_is_idempotent(self, tmp_path: Path):
        target = tmp_path / "top5000.txt"
        weak.write_list(target)
        first = target.read_bytes()
        weak.write_list(target)
        assert target.read_bytes() == first
        assert len(first.decode("utf-8").splitlines()) == EXPECTED_ROWS
        assert not first.startswith(b"\xef\xbb\xbf")
        assert b"\r" not in first

    def test_write_matches_shipped_file(self, tmp_path: Path):
        target = tmp_path / "top5000.txt"
        weak.write_list(target)
        assert target.read_text(encoding="utf-8") == weak.WEAK_LIST_PATH.read_text(encoding="utf-8")
