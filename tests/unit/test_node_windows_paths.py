"""Windows 路径面：登记目录在目标机上的形态判定（D-174 缺口 3 的前置条件）。

`docs/design/部署与运维.md:109`：路径要按「卷 + 规范化大小写/分隔符/重解析点」比较，
拒绝根目录、相对路径、UNC/设备命名空间与 `..` 穿越；`docs/design/部署与运维.md:61`：
install 不接受 `install_dir`，只按登记归属 —— 所以「登记的那个串能不能安全拼进固定命令」
就是这里要钉死的东西。

这些助手是 `dfc/services/node/executor.py` 的模块私有函数，但它们决定了
`step_command` / preflight 的输入是否合法，因此单独做行为级用例（而不是只靠调用方间接覆盖）。
"""

from __future__ import annotations

import pytest

from dfc.services.node import executor

#: Windows 登记目录的正常形态；含空格的那条单独用，因为它是「带空格也要能拼」的边界。
WINDOWS_DIR = r"C:\DFC\nats"


def _code(exc_info: pytest.ExceptionInfo[executor.ExecutorError]) -> str:
    return exc_info.value.code


# --------------------------------------------------------------------------- #
# 1. `_dir_key`：比较键（大小写/分隔符/尾斜杠归一）
# --------------------------------------------------------------------------- #
def test_dir_key_normalizes_windows_separators_and_case() -> None:
    assert executor._dir_key(r"C:\DFC\Nats\\", windows=True) == "c:/dfc/nats"
    assert executor._dir_key("C:/DFC/Nats", windows=True) == "c:/dfc/nats"
    # 两个写法归一后相等，才谈得上「同一个目录」
    assert executor._dir_key(r"C:\DFC\Nats", windows=True) == executor._dir_key(
        "c:/dfc/nats/", windows=True
    )


def test_dir_key_keeps_case_on_linux() -> None:
    """Linux 是大小写敏感的：归一不能把两个不同目录并成一个。"""
    assert executor._dir_key("/opt/DFC/Nats/", windows=False) == "/opt/DFC/Nats"
    assert executor._dir_key("/opt/DFC/Nats", windows=False) != executor._dir_key(
        "/opt/dfc/nats", windows=False
    )


# --------------------------------------------------------------------------- #
# 2. `_is_absolute`：各平台只认自己那一种绝对路径
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "path",
    [r"C:\DFC", "C:/DFC", r"C:\Program Files\DFC\node"],
)
def test_is_absolute_accepts_windows_drive_paths(path: str) -> None:
    assert executor._is_absolute(path, windows=True) is True


@pytest.mark.parametrize(
    "path",
    [
        "C:foo",  # 盘符相对路径：卷内相对，落到哪个目录由目标机 cwd 决定
        r"\\server\share\dfc",  # UNC：设备名由目标机解析，控制面不认
        "/opt/x",  # posix 形态不是 Windows 路径
        "nats",  # 纯相对
        "",
    ],
)
def test_is_absolute_rejects_windows_non_absolute(path: str) -> None:
    assert executor._is_absolute(path, windows=True) is False


@pytest.mark.parametrize("path", ["/opt/x", "/opt/dfc/nats"])
def test_is_absolute_accepts_posix_paths(path: str) -> None:
    assert executor._is_absolute(path, windows=False) is True


@pytest.mark.parametrize("path", ["//server/share", "opt/x", "", r"C:\DFC"])
def test_is_absolute_rejects_posix_non_absolute(path: str) -> None:
    assert executor._is_absolute(path, windows=False) is False


# --------------------------------------------------------------------------- #
# 3. `_is_same_or_ancestor`：按段比较，不做字符串前缀
# --------------------------------------------------------------------------- #
def test_is_same_or_ancestor_compares_by_segment() -> None:
    assert executor._is_same_or_ancestor(r"C:\DFC", r"C:\DFC\bin", windows=True) is True
    assert executor._is_same_or_ancestor(r"C:\DFC", r"C:\DFC", windows=True) is True
    # 字符串前缀会误判成父子：`C:\DFCX` 不在 `C:\DFC` 里
    assert executor._is_same_or_ancestor(r"C:\DFC", r"C:\DFCX", windows=True) is False
    # 反向不是包含关系
    assert executor._is_same_or_ancestor(r"C:\DFC\bin", r"C:\DFC", windows=True) is False


def test_is_same_or_ancestor_ignores_windows_case() -> None:
    assert executor._is_same_or_ancestor(r"c:\dfc", r"C:\DFC\bin", windows=True) is True
    assert executor._is_same_or_ancestor(r"C:\DFC", r"c:/dfc/bin", windows=True) is True


def test_is_same_or_ancestor_is_case_sensitive_on_linux() -> None:
    assert executor._is_same_or_ancestor("/opt/dfc", "/opt/dfc/nats", windows=False) is True
    assert executor._is_same_or_ancestor("/opt/dfc", "/opt/DFCX", windows=False) is False
    assert executor._is_same_or_ancestor("/opt/DFC", "/opt/dfc/nats", windows=False) is False


# --------------------------------------------------------------------------- #
# 4. `assert_install_dir_argument`：能不能安全拼进固定命令
# --------------------------------------------------------------------------- #
def test_assert_install_dir_argument_accepts_windows_path_with_spaces() -> None:
    """登记目录可以带空格（`C:\\Program Files\\...` 是常见布局），拼命令时要当一个整体参数。"""
    path = r"C:\Program Files\DFC\node"

    assert executor.assert_install_dir_argument(path, windows=True) == path
    command = executor.step_command("install_components", path, windows=True)
    assert command.endswith(f"{executor.INSTALL_DIR_OPTION} {path}")
    # 带空格的目录必须仍是一个参数，不能被拆成两个
    program, arguments = executor._winrm_invocation(command)
    # 命令里是投送到登记目录的那份工具（`<dir>\bin\dfc-servicectl.exe`），不是产品默认路径
    assert program == executor.tool_path(path, windows=True)
    assert arguments == ["install", executor.INSTALL_DIR_OPTION, path]


@pytest.mark.parametrize(
    "path",
    [
        r"C:\DFC\..\Windows",  # 穿越
        r'C:\DFC\na"ts',  # 引号：会让 powershell 表达式提前闭合
        r"C:\DFC\nats;rm -rf /",  # 命令拼接
        r"\\server\share\dfc",  # UNC
        "C:DFC",  # 盘符相对
        "nats",  # 相对
        "C:\\DFC\\nats`x",  # 反引号
        "",
    ],
)
def test_assert_install_dir_argument_rejects_hostile_windows_paths(path: str) -> None:
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_install_dir_argument(path, windows=True)

    assert _code(exc_info) == "node.install_dir_invalid"
    assert exc_info.value.state == "failed"


@pytest.mark.parametrize(
    "path",
    [
        "//server/share/dfc",  # UNC
        "opt/dfc",  # 相对
        "/opt/dfc/../etc",  # 穿越
        "/opt/dfc,rm",  # 命令拼接
        "/opt/dfc/nats;id",  # 命令拼接
    ],
)
def test_assert_install_dir_argument_rejects_hostile_posix_paths(path: str) -> None:
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_install_dir_argument(path, windows=False)

    assert _code(exc_info) == "node.install_dir_invalid"


def test_assert_install_dir_argument_keeps_posix_path() -> None:
    assert executor.assert_install_dir_argument("/opt/dfc/nats", windows=False) == (
        "/opt/dfc/nats"
    )
