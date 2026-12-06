"""`dfc.services.node.executor` 里「install 前目标机侧重核」的离线单测。

判据（`docs/design/接口契约.md`）：

- :1211「install 执行前再验证远端路径真实性、链接逃逸和完整保护目录集；失败 fail closed。」
- :1756「所有维护在受理与执行前重核节点/控制修订、目标实例及同节点互斥。install 校验登记的
  os/arch、源包版本/摘要及传输端点……」

被测的是纯函数与一条注入式流程（`preflight_install_dir`）：**不连数据库、不连 ssh / WinRM**，
远程解析那一步用 monkeypatch 换掉，只断言「拿到解析结果之后如何 fail closed」。

验证边界：真实目标机上的 `readlink -m` / `[System.IO.Path]::GetFullPath` 行为没有在真机验证过，
所以这里没有一条「真的连上了 / 真的解析对了」的断言。
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any

import pytest

from dfc.services.node import executor

INSTALL_DIR = "/opt/dfc/nats"
WINDOWS_INSTALL_DIR = "C:\\DFC\\nats"
DATA_DIR = "/opt/dfc/data"
NODE_ID = "node-1"
REMOTE = {"address": "10.0.0.5", "os": "linux", "arch": "amd64", "transport": "ssh", "port": 22}


def _code(exc_info: pytest.ExceptionInfo) -> str:
    return exc_info.value.code


def _install_operation(**overrides: Any) -> dict[str, Any]:
    operation = {
        "id": "op-1",
        "node_id": NODE_ID,
        "kind": "install",
        "install_dir": INSTALL_DIR,
        "state": "running",
    }
    operation.update(overrides)
    return operation


def _target(os_name: str = "linux", transport: str = "ssh", **overrides: Any) -> dict[str, Any]:
    target = dict(REMOTE)
    target["os"] = os_name
    target["transport"] = transport
    target.update(overrides)
    return target


def _pin_resolved(monkeypatch: pytest.MonkeyPatch, value: Any, *, calls: list[Any] | None = None):
    """把「目标机上解析真实路径」这一步换成固定返回值，并记录每次调用的参数。

    `value` 是 dict 时按 `path` 查表（未登记的路径原样返回）：§5.3-26 之后受保护目录也要
    在目标机上解析，这里要能分别给出「安装目录」和「每条受保护目录」的结果并锁住顺序。
    """

    async def fake(**kwargs: Any) -> Any:
        if calls is not None:
            calls.append(kwargs)
        if isinstance(value, dict):
            return value.get(kwargs["path"], kwargs["path"])
        return value

    monkeypatch.setattr(executor, "_resolve_target_path", fake)
    return fake


def _run_preflight(operation: dict[str, Any], node_row: dict[str, Any], *, target: dict[str, Any]):
    return asyncio.run(
        executor.preflight_install_dir(
            operation,
            node_row,
            target=target,
            username="ops",
            password="pw",
            config=executor.ExecutorConfig(),
        )
    )


# --------------------------------------------------------------------------- #
# preflight_command：只生成一条只读的路径解析命令
# --------------------------------------------------------------------------- #
def test_preflight_command_linux_is_a_readonly_readlink() -> None:
    command = executor.preflight_command(INSTALL_DIR, windows=False)

    assert command == "readlink -m -- '/opt/dfc/nats'"
    # 只读：没有任何写 / 删 / 启动动作，也没有命令分隔符
    for token in ("rm ", "mv ", "mkdir", "chmod", "chown", "systemctl", ";", "&&", "|", ">"):
        assert token not in command


def test_preflight_command_windows_is_one_fixed_powershell_expression() -> None:
    command = executor.preflight_command(WINDOWS_INSTALL_DIR, windows=True)

    assert command.startswith("powershell.exe -NoProfile -NonInteractive -Command ")
    assert "[System.IO.Path]::GetFullPath(" in command
    assert WINDOWS_INSTALL_DIR in command
    for token in ("rm ", "del ", "mkdir", "Remove-Item", ";", "&&", "|"):
        assert token not in command


@pytest.mark.parametrize(
    "path",
    ["", "/opt/dfc/it's", '/opt/dfc/say "hi"', "/opt/dfc/a\nb", "/opt/dfc/a\rb", "/opt/dfc/a\x00b", None],
)
def test_preflight_command_rejects_paths_that_could_break_out_of_quoting(path: Any) -> None:
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.preflight_command(path, windows=False)

    assert _code(exc_info) == "node.install_dir_invalid"
    assert exc_info.value.state == "failed"


def test_whitespace_only_dir_stays_inside_the_quoting_and_is_rejected_upstream() -> None:
    # 纯空白不含引号/换行，所以这里只会落在单引号里（无逃逸面）；
    # 「空安装目录」由 preflight_install_dir 的第一道判定（strip 后为空）拦掉。
    command = executor.preflight_command("   ", windows=False)

    assert command == "readlink -m -- '   '"
    assert command.count("'") == 2


def test_preflight_command_generates_quoted_path_without_shell_metacharacter_escape() -> None:
    # 引号与换行是唯一的逃逸面，被 preflight_command 直接拒掉；其余字符都落在单引号里。
    command = executor.preflight_command("/opt/dfc/a;rm -rf /", windows=False)

    assert command == "readlink -m -- '/opt/dfc/a;rm -rf /'"
    assert command.count("'") == 2


# --------------------------------------------------------------------------- #
# assert_preflight_command：重核通道的命令闭集闸
# --------------------------------------------------------------------------- #
def test_assert_preflight_command_accepts_the_two_generated_forms() -> None:
    linux = executor.preflight_command(INSTALL_DIR, windows=False)
    windows = executor.preflight_command(WINDOWS_INSTALL_DIR, windows=True)

    assert executor.assert_preflight_command(linux) == linux
    assert executor.assert_preflight_command(windows) == windows
    # 允许 -f 与 -m 两种解析方式（同一个只读动作）
    assert executor.assert_preflight_command("readlink -f -- '/opt/dfc/nats'") == (
        "readlink -f -- '/opt/dfc/nats'"
    )
    # 前后空白被 strip 掉，但形态本身仍是被允许的那一种
    assert executor.assert_preflight_command("  readlink -m -- '/a'  ") == "readlink -m -- '/a'"


@pytest.mark.parametrize(
    "command",
    [
        "readlink -f /etc",  # 没有 -- 也没有引号
        "readlink -m -- /opt/dfc",  # 路径没加引号
        "readlink -m -- '/opt/dfc' ; rm -rf /",  # 追加命令
        "readlink -m -- '/opt/dfc' && rm -rf /",  # 串联命令
        "readlink -m -- '/opt/dfc' | tee /tmp/x",  # 管道
        "readlink -m -- '/a'b",  # 引号没闭合
        "readlink -m -- '/a\nb'",  # 换行
        "/opt/dfc/bin/dfc-servicectl status --json",  # 固定动作不能走重核通道
        f"{executor.WINDOWS_TOOL} status --json",
        "powershell.exe -NoProfile -NonInteractive -Command \"Get-ChildItem C:\\\"",
        "powershell -c whoami",
        "sudo readlink -m -- '/a'",
        "",
        None,
        42,
    ],
)
def test_assert_preflight_command_rejects_anything_but_path_resolution(command: Any) -> None:
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_preflight_command(command)

    assert _code(exc_info) == "os.command_rejected"


def test_preflight_flag_routes_through_the_preflight_gate_not_the_fixed_action_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 同一条 readlink 命令：走重核通道时命令闸放行（随后因 known_hosts 未配置被拒），
    # 走固定动作通道时被当作「任意命令」拒掉。证明两条闸是分开的。
    command = executor.preflight_command(INSTALL_DIR, windows=False)
    monkeypatch.setattr(executor, "run_ssh", executor.run_ssh)  # 保持真实实现，只确认闸的位置

    with pytest.raises(executor.ExecutorError) as preflight_exc:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts="",
                username="ops",
                password="pw",
                command=command,
                preflight=True,
            )
        )
    assert _code(preflight_exc) == "os.known_hosts_missing"

    with pytest.raises(executor.ExecutorError) as fixed_exc:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts="",
                username="ops",
                password="pw",
                command=command,
                preflight=False,
            )
        )
    assert _code(fixed_exc) == "os.command_rejected"


def test_run_winrm_preflight_gate_accepts_path_resolution_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # winrm 依赖是否安装不该影响「闸在不在」的判断：把 winrm 模块钉成不可导入。
    monkeypatch.setitem(sys.modules, "winrm", None)
    endpoint = executor.build_winrm_endpoint(
        {"address": "10.0.0.9", "os": "windows", "transport": "winrm", "port": 5986}
    )
    command = executor.preflight_command(WINDOWS_INSTALL_DIR, windows=True)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_winrm(
                endpoint=endpoint,
                username="ops",
                password="pw",
                command=command,
                preflight=True,
            )
        )
    assert _code(exc_info) == "os.transport_unavailable"

    with pytest.raises(executor.ExecutorError) as fixed_exc:
        asyncio.run(
            executor.run_winrm(
                endpoint=endpoint,
                username="ops",
                password="pw",
                command=command,
                preflight=False,
            )
        )
    assert _code(fixed_exc) == "os.command_rejected"


# --------------------------------------------------------------------------- #
# _dir_key / _is_absolute / _is_same_or_ancestor：路径比较口径
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("path", "windows", "expected"),
    [
        ("/opt/dfc/nats", False, "/opt/dfc/nats"),
        ("/opt/dfc/nats/", False, "/opt/dfc/nats"),
        ("/opt/dfc/nats///", False, "/opt/dfc/nats"),
        ("  /opt/dfc/nats  ", False, "/opt/dfc/nats"),
        ("/opt/DFC", False, "/opt/DFC"),  # Linux 区分大小写
        ("/", False, "/"),
        ("", False, ""),
        (None, False, ""),
        ("C:\\DFC\\nats", True, "c:/dfc/nats"),
        ("c:/DFC/NATS/", True, "c:/dfc/nats"),
        ("C:\\DFC\\", True, "c:/dfc"),
        ("C:\\DFC\\nats", False, "C:/DFC/nats"),  # 同一条路径不加 windows 口径就保留大小写
    ],
)
def test_dir_key_normalizes_separators_trailing_slash_and_case(path: Any, windows: bool, expected: str) -> None:
    assert executor._dir_key(path, windows=windows) == expected


@pytest.mark.parametrize(
    ("path", "windows", "expected"),
    [
        ("/opt/dfc", False, True),
        ("/", False, True),
        ("opt/dfc", False, False),
        ("./opt/dfc", False, False),
        ("//server/share", False, False),  # UNC / 设备命名空间一律不算本机绝对路径
        ("", False, False),
        (None, False, False),
        ("C:\\DFC", True, True),
        ("C:/DFC", True, True),
        ("C:DFC", True, False),  # 只有盘符没有分隔符 = 盘符相对路径
        ("\\\\server\\share", True, False),
        ("/opt/dfc", True, False),  # Windows 目标上的 Linux 路径不是绝对路径
    ],
)
def test_is_absolute_matches_target_os_rules(path: Any, windows: bool, expected: bool) -> None:
    assert executor._is_absolute(path, windows=windows) is expected


@pytest.mark.parametrize(
    ("outer", "inner", "windows", "expected"),
    [
        ("/opt/dfc", "/opt/dfc/nats", False, True),
        ("/opt/dfc", "/opt/dfc", False, True),
        ("/opt/dfc/", "/opt/dfc/nats/", False, True),
        ("/opt/dfc", "/opt/dfcx", False, False),  # 段比较，不是字符串前缀
        ("/opt/dfcx", "/opt/dfc/nats", False, False),
        ("/opt/dfc/nats", "/opt/dfc", False, False),  # 反过来不是祖先
        ("/opt/DFC", "/opt/dfc/nats", False, False),  # Linux 区分大小写
        ("", "/opt/dfc", False, False),
        ("/", "/opt/dfc", False, False),  # 根目录在这里不算祖先（段数为 0，见已知边界）
        ("C:\\DFC", "c:/dfc/nats", True, True),  # Windows 不区分大小写
        ("C:\\DFC", "c:/dfc/nats", False, False),
        ("C:\\DFC\\nats", "C:\\DFC\\data", True, False),
    ],
)
def test_is_same_or_ancestor_compares_path_segments(
    outer: str, inner: str, windows: bool, expected: bool
) -> None:
    assert executor._is_same_or_ancestor(outer, inner, windows=windows) is expected


def test_root_as_protected_dir_is_a_known_gap_not_the_intended_semantics() -> None:
    """已知边界：把 `/` 登记成受保护目录时，段比较得到 0 段而返回 False。

    记录当前行为而不是断言「安全」：部署配置里不会把 `/` 当数据/配置/恢复目录登记，
    这条只用来固定实现现状，避免以后把「/ 也不拦」当成新引入的回归。
    """
    assert executor._is_same_or_ancestor("/", "/opt/dfc", windows=False) is False


# --------------------------------------------------------------------------- #
# _winrm_invocation：WinRM 侧 (程序, 参数表) 的拆法
# --------------------------------------------------------------------------- #
def test_winrm_invocation_runs_fixed_actions_through_servicectl() -> None:
    program, arguments = executor._winrm_invocation(f"{executor.WINDOWS_TOOL} status --json")

    assert program == executor.WINDOWS_TOOL
    assert arguments == ["status", "--json"]


def test_winrm_invocation_runs_path_resolution_through_powershell() -> None:
    command = executor.preflight_command(WINDOWS_INSTALL_DIR, windows=True)
    program, arguments = executor._winrm_invocation(command)

    assert program == "powershell.exe"
    assert arguments[:3] == ["-NoProfile", "-NonInteractive", "-Command"]
    # 整条 PowerShell 表达式必须作为一个参数，不能被拆成多个
    assert len(arguments) == 4
    assert "[System.IO.Path]::GetFullPath(" in arguments[3]


@pytest.mark.parametrize(
    "command",
    ["powershell -c whoami", "cmd /c dir", "C:\\Windows\\System32\\cmd.exe /c whoami", "", "   "],
)
def test_winrm_invocation_rejects_anything_outside_the_closed_set(command: str) -> None:
    # 非字符串根本到不了这一步：命令闸（assert_preflight_command / assert_fixed_command）
    # 会先把非 str 归一成空串并抛 os.command_rejected，见上面的参数化用例。
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor._winrm_invocation(command)

    assert _code(exc_info) == "os.command_rejected"


# --------------------------------------------------------------------------- #
# preflight_install_dir：六个 fail-closed 分支
# --------------------------------------------------------------------------- #
def test_preflight_rejects_when_the_operation_froze_no_install_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []
    _pin_resolved(monkeypatch, INSTALL_DIR, calls=calls)

    for frozen in ("", "   ", None):
        with pytest.raises(executor.ExecutorError) as exc_info:
            _run_preflight(
                _install_operation(install_dir=frozen), {"install_dir": INSTALL_DIR}, target=_target()
            )
        assert _code(exc_info) == "node.install_dir_invalid"
        assert exc_info.value.state == "failed"
        assert "没有冻结安装目录" in str(exc_info.value)

    assert calls == []  # 连目标机都不问


@pytest.mark.parametrize("bad", ["nats", "opt/dfc/nats", "./nats", "../nats", "//server/share"])
def test_preflight_rejects_registered_dir_that_is_not_absolute(
    monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    calls: list[Any] = []
    _pin_resolved(monkeypatch, bad, calls=calls)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(install_dir=bad), {"install_dir": bad}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "不是目标机上的绝对路径" in str(exc_info.value)
    assert calls == []


def test_preflight_rejects_relative_result_from_the_target_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    _pin_resolved(monkeypatch, "nats")

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "不是绝对路径" in str(exc_info.value)


@pytest.mark.parametrize("resolved", ["/opt/dfc/nats2", "/opt/dfc", "/opt/dfc/data/nats", "/mnt/data/dfc/nats"])
def test_preflight_rejects_resolved_path_that_drifted_from_the_registered_one(
    monkeypatch: pytest.MonkeyPatch, resolved: str
) -> None:
    _pin_resolved(monkeypatch, resolved)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "不一致" in str(exc_info.value)


def test_preflight_fails_closed_when_the_protected_list_is_not_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _pin_resolved(monkeypatch, INSTALL_DIR)
    monkeypatch.delenv("DFC_NODE_PROTECTED_PATHS", raising=False)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "受保护目录清单" in str(exc_info.value)


def test_preflight_fails_closed_when_the_protected_list_is_unparseable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _pin_resolved(monkeypatch, INSTALL_DIR)
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{not json")

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"


@pytest.mark.parametrize(
    "protected",
    [
        "/opt/dfc/nats",  # 与安装目录相同
        "/opt/dfc/nats/data",  # 落在安装目录之下
        "/opt/dfc",  # 是安装目录的上级
    ],
)
def test_preflight_rejects_install_dir_touching_a_protected_dir(
    monkeypatch: pytest.MonkeyPatch, protected: str
) -> None:
    _pin_resolved(monkeypatch, INSTALL_DIR)
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: [protected]}))

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "受保护目录" in str(exc_info.value)


def test_preflight_honours_extra_protected_paths_registered_on_the_node(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 部署配置的清单里没有它，但节点行上登记了额外保留位置 —— 完整保护集必须包含这一项。
    _pin_resolved(monkeypatch, INSTALL_DIR + "/keep")
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: [DATA_DIR]}))
    node_row = {"install_dir": INSTALL_DIR, "protected_paths": [INSTALL_DIR + "/keep"]}

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(_install_operation(install_dir=INSTALL_DIR + "/keep"), node_row, target=_target())

    assert _code(exc_info) == "node.install_dir_invalid"
    assert "受保护目录" in str(exc_info.value)


def test_preflight_passes_when_resolved_dir_is_identical_and_clear_of_protected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[Any] = []
    _pin_resolved(monkeypatch, {INSTALL_DIR: INSTALL_DIR, DATA_DIR: DATA_DIR}, calls=calls)
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: [DATA_DIR]}))

    _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())

    # 先核安装目录，再逐条核受保护目录（§5.3-26：两侧都按目标机真实路径比较）
    assert [call["path"] for call in calls] == [INSTALL_DIR, DATA_DIR]


def test_preflight_passes_when_only_the_trailing_slash_differs(monkeypatch: pytest.MonkeyPatch) -> None:
    _pin_resolved(monkeypatch, {INSTALL_DIR: "/opt/dfc/nats/", DATA_DIR: DATA_DIR})
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: [DATA_DIR]}))

    _run_preflight(_install_operation(), {"install_dir": INSTALL_DIR}, target=_target())


def test_preflight_windows_target_compares_case_insensitively(monkeypatch: pytest.MonkeyPatch) -> None:
    _pin_resolved(monkeypatch, {WINDOWS_INSTALL_DIR: "c:/dfc/nats", "C:\\DFC\\data": "C:\\DFC\\data"})
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: ["C:\\DFC\\data"]}))

    _run_preflight(
        _install_operation(install_dir=WINDOWS_INSTALL_DIR),
        {"install_dir": WINDOWS_INSTALL_DIR},
        target=_target(os_name="windows", address="10.0.0.9", port=5986),
    )


def test_preflight_windows_target_rejects_protected_dir_case_insensitively(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _pin_resolved(monkeypatch, "C:\\DFC\\NATS")
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", json.dumps({NODE_ID: ["c:\\dfc\\nats"]}))

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(
            _install_operation(install_dir=WINDOWS_INSTALL_DIR),
            {"install_dir": WINDOWS_INSTALL_DIR},
            target=_target(os_name="windows", address="10.0.0.9", port=5986),
        )

    assert _code(exc_info) == "node.install_dir_invalid"


def test_preflight_rejects_windows_relative_registered_dir_without_asking_the_target(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[Any] = []
    _pin_resolved(monkeypatch, "DFC\\nats", calls=calls)

    with pytest.raises(executor.ExecutorError) as exc_info:
        _run_preflight(
            _install_operation(install_dir="DFC\\nats"),
            {"install_dir": "DFC\\nats"},
            target=_target(os_name="windows", address="10.0.0.9", port=5986),
        )

    assert _code(exc_info) == "node.install_dir_invalid"
    assert calls == []