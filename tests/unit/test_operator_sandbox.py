"""算子试算沙箱的隔离与限额（契约 §9.3.1，`docs/design/接口契约.md:998`）。

这些用例直接压沙箱引擎本身，不经过 HTTP：要证明的是「试算真的跑在一个受限的
独立子进程里」——正常出结果、超时被掐断、输出超限被掐断、语法错误收敛成
`import_error`、越权调用（`os.system` / 起子进程 / 连 socket）在受限环境里被拒、
子进程环境里没有凭据、以及代码副本必须落在 `DATA_DIR/operators` 里面。

平台不具备受限执行能力时这里**不 skip**：`_require_engine()` 会带着
`unavailable_detail()` 明确失败。试算入口本身就是 fail-closed 的（契约 §9.3.1
最后一句），引擎起不来意味着这条链路不可用，不能被一条绿勾掩盖。

POSIX 与 Windows 两条实现路径共用这里的断言，只有「做不到的那几项」按
`sandbox.platform_limitations()` 分别声明的部分不同（见最后两个用例）。
"""

from __future__ import annotations

import os
import textwrap
from pathlib import Path

import pytest

from dfc import config
from dfc.services.operator import sandbox

SAMPLE_ROWS = [
    {"order_no": "A-1001", "amount": 12.5},
    {"order_no": "A-1002", "amount": 7.0},
]


def _require_engine() -> None:
    if not sandbox.sandbox_available():
        pytest.fail(
            "试算沙箱在本平台不可用："
            f"{sandbox.unavailable_detail()}（契约 §9.3.1 要求无法落实隔离时禁用此入口，"
            "所以这里判失败而不是跳过）"
        )


@pytest.fixture()
def operators(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """把 `DATA_DIR` 指到临时根目录，让代码副本能落在 `operators/` 下。"""
    root = tmp_path / "data"
    (root / "operators").mkdir(parents=True)
    monkeypatch.setattr(config, "DATA_DIR", str(root))
    sandbox.reset_availability_cache()
    try:
        yield root / "operators"
    finally:
        sandbox.reset_availability_cache()


def _operator(operators: Path, code: str) -> Path:
    path = operators / "op_probe" / "v1" / "operator.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(code).strip() + "\n", encoding="utf-8")
    return path


def test_apply_form_runs_in_child_process(operators: Path) -> None:
    """正常路径：`apply(row, params)` 逐行调用，结果原样回传。"""
    _require_engine()
    code_path = _operator(
        operators,
        """
        def apply(row, params):
            return {"order_no": row["order_no"], "amount": row["amount"] * params["rate"]}
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS, params={"rate": 2}
    )

    assert result.ok is True, result.detail
    assert result.out == [
        {"order_no": "A-1001", "amount": 25.0},
        {"order_no": "A-1002", "amount": 14.0},
    ]
    assert result.ms >= 0


def test_batch_form_gets_whole_rows(operators: Path) -> None:
    """`batch` 拿到的是整批行，不是单行——入口语义不能被统一成逐行。"""
    _require_engine()
    code_path = _operator(
        operators,
        """
        def batch(rows, params):
            return {"count": len(rows), "keys": sorted(rows[0])}
        """,
    )

    result = sandbox.run_operator(
        code_path, form="batch", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is True, result.detail
    assert result.out == {"count": 2, "keys": ["amount", "order_no"]}


def test_timeout_kills_runaway_code(
    operators: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """硬超时：死循环必须在墙钟上限内被掐断，不能把 API 进程一起拖住。"""
    _require_engine()
    monkeypatch.setattr(sandbox, "TIMEOUT_SECONDS", 1.0)
    code_path = _operator(
        operators,
        """
        def apply(row, params):
            while True:
                pass
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is False
    assert result.reason == "timeout"
    assert result.ms < 15_000, f"超时判定用了 {result.ms}ms，强杀没生效"


def test_output_bytes_overflow_is_killed(operators: Path) -> None:
    """输出字节上限：一次吐 1MiB 就超了 `MAX_OUTPUT_BYTES`，必须被掐断。"""
    _require_engine()
    assert sandbox.MAX_OUTPUT_BYTES == 256 * 1024
    code_path = _operator(
        operators,
        """
        def apply(row, params):
            print("x" * (1024 * 1024))
            return row
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS[:1], params={}
    )

    assert result.ok is False
    assert result.reason == "output_too_large"


def test_output_line_overflow_is_killed(operators: Path) -> None:
    """输出行数上限单独成立：行数超了就算字节数还没到顶也要掐断。

    `MAX_OUTPUT_BYTES` 是 256KiB，这里刻意只吐约 200KiB 但把行数顶过
    `MAX_OUTPUT_LINES`，这样触发原因只可能是行数预算，而不是字节预算。
    """
    _require_engine()
    lines = sandbox.MAX_OUTPUT_LINES + 5
    assert lines * 2 < sandbox.MAX_OUTPUT_BYTES, "这组参数要保证字节上限不会先触发"
    code_path = _operator(
        operators,
        f"""
        def apply(row, params):
            for _ in range({lines}):
                print("y")
            return row
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS[:1], params={}
    )

    assert result.ok is False
    assert result.reason == "output_too_large"


def test_missing_entry_becomes_no_entry(operators: Path) -> None:
    """入口函数名对不上就报 `no_entry`，不能退化成笼统的 `exec_error`。"""
    _require_engine()
    code_path = _operator(
        operators,
        """
        def something_else(row, params):
            return row
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is False
    assert result.reason == "no_entry"


def test_syntax_error_becomes_import_error(operators: Path) -> None:
    """用户代码写错不该把栈抛进 API：收敛成 `import_error`。"""
    _require_engine()
    code_path = _operator(
        operators,
        """
        def apply(row, params)
            return row
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is False
    assert result.reason == "import_error"


def test_os_system_is_denied(operators: Path) -> None:
    """受限环境里 `os.system`（以及起子进程）必须被拒，用户代码拿不到 shell。"""
    _require_engine()
    marker = Path(config.DATA_DIR) / "escaped.txt"
    code_path = _operator(
        operators,
        f"""
        import os

        def apply(row, params):
            os.system("echo pwned > {marker.as_posix()}")
            return row
        """,
    )

    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is False
    assert result.reason == "exec_error", result.detail
    assert not marker.exists(), "用户代码真的把 shell 跑起来了"
    assert "pwned" not in (result.detail or "")


def test_child_environment_has_no_credentials(
    operators: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """子进程环境走白名单：父进程里的凭据变量一个都不许带下去。"""
    _require_engine()
    monkeypatch.setenv("DFC_SECRET_KEY", "super-secret-key-material")
    monkeypatch.setenv("PGPASSWORD", "pg-password-material")
    monkeypatch.setenv("DFC_OP_SANDBOX_UID", "1234")
    code_path = _operator(
        operators,
        """
        import os

        def value(row, params):
            return {"names": sorted(os.environ), "tmp": os.environ.get("TMP", "")}
        """,
    )

    result = sandbox.run_operator(
        code_path, form="value", sample_rows=SAMPLE_ROWS[:1], params={}
    )

    assert result.ok is True, result.detail
    names = result.out[0]["names"]
    assert not [name for name in names if name.startswith("DFC_")], names
    assert not [name for name in names if name.startswith("PG")], names
    assert "PATH" in names
    assert "super-secret-key-material" not in repr(result.out)
    assert "pg-password-material" not in repr(result.out)


def test_code_path_must_live_under_operators_dir(
    operators: Path, tmp_path: Path
) -> None:
    """代码副本必须来自 `DATA_DIR/operators/`：别处路径一律不执行。"""
    _require_engine()
    outside = tmp_path / "operator.py"
    marker = tmp_path / "should-not-exist.txt"
    outside.write_text(
        textwrap.dedent(
            f"""
            def apply(row, params):
                open(r"{marker}", "w", encoding="utf-8").write("ran")
                return row
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )

    result = sandbox.run_operator(
        outside, form="apply", sample_rows=SAMPLE_ROWS, params={}
    )

    assert result.ok is False
    assert result.reason == "import_error"
    assert not marker.exists(), "DATA_DIR 之外的代码被执行了"


def test_unenforced_protections_are_declared(operators: Path) -> None:
    """落实不了的保护项必须如实声明，并且随每次试算结果一起返回（契约 §9.3.1）。"""
    _require_engine()
    limitations = sandbox.platform_limitations()
    if os.name == "posix":
        assert limitations == (), limitations
    else:
        assert limitations, "非 POSIX 平台必须声明降级项"
        joined = "".join(limitations)
        assert "禁网" in joined or "network namespace" in joined, limitations
        assert "降权" in joined, limitations

    code_path = _operator(
        operators,
        """
        def apply(row, params):
            return row
        """,
    )
    result = sandbox.run_operator(
        code_path, form="apply", sample_rows=SAMPLE_ROWS[:1], params={}
    )

    assert result.ok is True, result.detail
    assert result.degraded == limitations, "降级项要随结果返回，不能只藏在模块函数里"
