"""Windows 安装链的整链证据（D-174 缺口 3）。

架构 `docs/design/数织云DFC架构设计.md:1457` 与 `:1464`：固定 lifecycle
install/stop/uninstall 走「**Windows WinRM HTTPS 固定入口**」，不接收调用方命令/路径；
`docs/design/部署与运维.md:55`：Windows 在 WinRM HTTPS、固定 WinSW/launcher 与生命周期包
通过验收前必须 `supported=false`，**不得受理安装**；`docs/design/接口契约.md:1301-1308`：
`source_bundle` 是唯一版本化安装制品，`supported=false` 时不受理安装。

这个文件补的是「代码事实」这一层：把**已经存在**的 Windows 支路逐条钉成断言
（固定命令行、平台分隔符、单条 preflight、WinRM over HTTPS 的实际调用参数、
超时/异常归类、受理侧的 `node.platform_unsupported` 门、WinSW 三份服务定义）。

**验证边界**：本机没有可 WinRM 的 Windows 目标机，所以这里没有任何「真的连上了
Windows」的断言；`supported` 也**不得**被本文件的测试推成 true —— 契约要求的是
「包内生命周期入口 + 执行链 + 一条真实 install→status→stop→uninstall 记录」，
第三条在本轮不成立。翻 true 就是造假，残余写进 `docs/impl/文档与实现差异.md` 的
D-174 缺口 3 段。
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import types
from typing import Any

import pytest

from dfc.cli import servicectl
from dfc.common import errors
from dfc.services.node import bootstrap, executor, operations

#: 与既有 Windows 用例保持一致的登记安装目录形态（含空格由单独用例覆盖）。
INSTALL_DIR = r"C:\DFC\nats"

#: 口令用可 grep 的假值：任何日志里出现它都说明有第二个落点。
SECRET = "S3cret-WinRM-9f2c"

#: 跨进程可 grep 的固定动词组合，来自 `executor.STEP_VERB`（闭集，不接受外部输入）。
EXPECTED_STEP_COMMANDS = {
    "install_components": r"C:\DFC\nats\bin\dfc-servicectl.exe install"
    r" --install-dir C:\DFC\nats",
    "stop_worker": r"C:\DFC\nats\bin\dfc-servicectl.exe stop worker"
    r" --install-dir C:\DFC\nats",
    "remove_programs": r"C:\DFC\nats\bin\dfc-servicectl.exe uninstall --keep-data"
    r" --install-dir C:\DFC\nats",
}


# --------------------------------------------------------------------------- #
# 测试替身：pywinrm 的 Protocol（真机不可用，只能替换这一个单点）
# --------------------------------------------------------------------------- #
class _FakeProtocol:
    """`winrm.protocol.Protocol` 的替身：记下构造参数与调用顺序。"""

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.calls: list[tuple[Any, ...]] = []
        self.outcome: tuple[bytes, bytes, int] = (b"ok\n", b"", 0)
        instances.append(self)

    def open_shell(self) -> str:
        self.calls.append(("open_shell",))
        return "shell-1"

    def run_command(self, shell_id: str, program: str, arguments: list[str]) -> str:
        self.calls.append(("run_command", shell_id, program, list(arguments)))
        return "cmd-1"

    def get_command_output(self, shell_id: str, command_id: str) -> tuple[bytes, bytes, int]:
        self.calls.append(("get_command_output", shell_id, command_id))
        return self.outcome

    def cleanup_command(self, shell_id: str, command_id: str) -> None:
        self.calls.append(("cleanup_command", shell_id, command_id))

    def close_shell(self, shell_id: str) -> None:
        self.calls.append(("close_shell", shell_id))


instances: list[_FakeProtocol] = []


def _install_fake_winrm(monkeypatch: pytest.MonkeyPatch, protocol_cls: type) -> None:
    """把 `winrm` / `winrm.protocol` 两个模块塞进 `sys.modules`。

    `run_winrm` 里是函数内 `from winrm.protocol import Protocol`（按需引入），
    所以替换点就是这两个模块对象。
    """
    protocol_module = types.ModuleType("winrm.protocol")
    protocol_module.Protocol = protocol_cls  # type: ignore[attr-defined]
    package_module = types.ModuleType("winrm")
    package_module.protocol = protocol_module  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "winrm", package_module)
    monkeypatch.setitem(sys.modules, "winrm.protocol", protocol_module)


def _endpoint() -> dict[str, Any]:
    return executor.build_winrm_endpoint(
        {"address": "10.0.0.9", "transport": "winrm", "port": 5986}
    )


def _code(exc_info: pytest.ExceptionInfo[executor.ExecutorError]) -> str:
    return exc_info.value.code


@pytest.fixture(autouse=True)
def _reset_instances() -> None:
    instances.clear()


# --------------------------------------------------------------------------- #
# 1. 固定命令行：Windows 生命周期三步逐字
# --------------------------------------------------------------------------- #
def test_windows_lifecycle_step_commands_are_verbatim() -> None:
    """契约 `:1690-1706` 的 kind 闭集在 Windows 上落成逐字命令行。

    命令只由「登记安装目录 + 包内 `dfc-servicectl.exe` + `STEP_VERB` 固定动词」拼成，
    没有任何调用方字符串；安装目录按平台用反斜杠。
    """
    for step_id, expected in EXPECTED_STEP_COMMANDS.items():
        command = executor.step_command(step_id, INSTALL_DIR, windows=True)

        assert command == expected, step_id
        assert executor.WINDOWS_TOOL_NAME in command
        assert executor.INSTALL_DIR_OPTION in command
        # 过闭集闸：这条命令的形状属于被允许的固定动作
        assert executor.assert_fixed_command(command) == command
        # 反斜杠是平台分隔符，不能被悄悄换成 `/`
        assert "/" not in command.split(INSTALL_DIR)[0]


def test_windows_artifact_transfer_uses_staging_dir_with_backslashes() -> None:
    """制品中转目录在 Windows 上用 `\\`，且 `--artifact-dir` 排在末尾。"""
    assert executor.staging_dir(INSTALL_DIR, windows=True) == r"C:\DFC\nats\.incoming"
    assert executor.staging_dir("/opt/dfc/nats", windows=False) == "/opt/dfc/nats/.incoming"

    staging = executor.staging_dir(INSTALL_DIR, windows=True)
    command = executor.step_command(
        "artifact_transfer", INSTALL_DIR, windows=True, artifact_dir=staging
    )

    assert command == (
        r"C:\DFC\nats\bin\dfc-servicectl.exe artifact verify"
        r" --install-dir C:\DFC\nats --artifact-dir C:\DFC\nats\.incoming"
    )
    assert executor.assert_fixed_command(command) == command


# --------------------------------------------------------------------------- #
# 2. preflight：只生成一条只读路径解析（Windows = 单条 powershell 表达式）
# --------------------------------------------------------------------------- #
def test_windows_preflight_is_one_readonly_powershell_expression() -> None:
    """契约 `:1301-1308`：重核只解析真实路径，不执行任何业务动作。"""
    command = executor.preflight_command(INSTALL_DIR, windows=True)

    assert command == (
        "powershell.exe -NoProfile -NonInteractive -Command "
        "\"[System.IO.Path]::GetFullPath('C:\\DFC\\nats')\""
    )
    assert executor.assert_preflight_command(command) == command
    # 引号/换行是唯一逃逸面：带进来就直接拒，不进命令
    for hostile in ('C:\\DFC\\na"ts', "C:\\DFC\\na\n ts", "C:\\DFC\\nats\r"):
        with pytest.raises(executor.ExecutorError) as exc_info:
            executor.preflight_command(hostile, windows=True)
        assert _code(exc_info) == "node.install_dir_invalid"


# --------------------------------------------------------------------------- #
# 3. run_winrm：真跑一遍逻辑（替身），重点是「参数对不对 + 失败怎么归类」
# --------------------------------------------------------------------------- #
def test_run_winrm_binds_https_endpoint_and_ntlm(monkeypatch: pytest.MonkeyPatch) -> None:
    """`run_winrm` 只把口令交给 pywinrm（NTLM），端点固定 HTTPS + 校验证书链。"""
    _install_fake_winrm(monkeypatch, _FakeProtocol)
    command = executor.step_command("install_components", INSTALL_DIR, windows=True)

    outcome = asyncio.run(
        executor.run_winrm(
            endpoint=_endpoint(), username="ops-root", password=SECRET, command=command
        )
    )

    assert outcome == executor.CommandOutcome(0, "ok\n", "")
    assert len(instances) == 1
    protocol = instances[0]
    kwargs = protocol.kwargs
    assert kwargs["endpoint"] == "https://10.0.0.9:5986/wsman"
    assert kwargs["transport"] == "ntlm"
    assert kwargs["username"] == "ops-root"
    assert kwargs["password"] == SECRET
    assert kwargs["server_cert_validation"] == "validate"
    assert kwargs["operation_timeout_sec"] == 170
    assert kwargs["read_timeout_sec"] == 180
    # 程序与参数来自闭集：包内 servicectl + 固定动词 + 登记目录（一个参数）
    assert protocol.calls == [
        ("open_shell",),
        (
            "run_command",
            "shell-1",
            executor.tool_path(INSTALL_DIR, windows=True),
            ["install", "--install-dir", INSTALL_DIR],
        ),
        ("get_command_output", "shell-1", "cmd-1"),
        ("cleanup_command", "shell-1", "cmd-1"),
        ("close_shell", "shell-1"),
    ]


def test_run_winrm_never_logs_the_password(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """`部署与运维.md:57`：口令不得进日志/命令/审计/响应/临时文件。"""
    _install_fake_winrm(monkeypatch, _FakeProtocol)
    command = executor.step_command("install_components", INSTALL_DIR, windows=True)

    with caplog.at_level(logging.DEBUG):
        asyncio.run(
            executor.run_winrm(
                endpoint=_endpoint(), username="ops-root", password=SECRET, command=command
            )
        )

    assert SECRET not in caplog.text
    # 命令行里也不能出现口令（它只作为 Protocol 参数进内存）
    assert SECRET not in command


def test_run_winrm_timeout_settles_as_unknown_result(monkeypatch: pytest.MonkeyPatch) -> None:
    """契约 `:1217` / `部署与运维.md:64`：超时 = 没有可靠结果，不是「失败」也不是成功。

    `timeout` 决定 `asyncio.wait_for(..., timeout + 10)`；给一个负值让等待窗口归零，
    这样断言是确定的，不依赖真机网络。
    """
    blocking = threading.Event()

    class _SlowProtocol(_FakeProtocol):
        def open_shell(self) -> str:  # pragma: no cover - 会被 wait_for 取消
            blocking.wait(5)
            return super().open_shell()

    _install_fake_winrm(monkeypatch, _SlowProtocol)
    command = executor.step_command("install_components", INSTALL_DIR, windows=True)

    try:
        outcome = asyncio.run(
            executor.run_winrm(
                endpoint=_endpoint(),
                username="ops-root",
                password=SECRET,
                command=command,
                timeout=-10.0,
            )
        )
    finally:
        blocking.set()

    assert outcome.timed_out is True
    assert outcome.returncode is None
    assert outcome.stdout == ""
    # 超时不能被归类成 transport_failed（那会让操作按「传输失败」结账）
    assert outcome == executor.CommandOutcome(None, "", "", timed_out=True)


def test_run_winrm_transport_error_is_unknown_and_not_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """连接/认证/证书校验失败 → `os.transport_failed` + state=unknown，且只试一次。"""
    attempts: list[int] = []

    class _BrokenProtocol(_FakeProtocol):
        def open_shell(self) -> str:
            attempts.append(1)
            raise OSError("connection reset by peer")

    _install_fake_winrm(monkeypatch, _BrokenProtocol)
    command = executor.step_command("install_components", INSTALL_DIR, windows=True)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_winrm(
                endpoint=_endpoint(), username="ops-root", password=SECRET, command=command
            )
        )

    assert _code(exc_info) == "os.transport_failed"
    assert exc_info.value.state == "unknown"
    assert "OSError" in str(exc_info.value)
    assert SECRET not in str(exc_info.value)
    # 不盲重试：一次连接尝试就是一次
    assert attempts == [1]
    assert len(instances) == 1


def test_run_winrm_without_pywinrm_refuses_to_downgrade(monkeypatch: pytest.MonkeyPatch) -> None:
    """没装 pywinrm 就 fail closed，绝不降级为 HTTP/Basic 或用命令行 `winrs`。"""
    monkeypatch.setitem(sys.modules, "winrm", None)
    monkeypatch.setitem(sys.modules, "winrm.protocol", None)
    command = executor.step_command("install_components", INSTALL_DIR, windows=True)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_winrm(
                endpoint=_endpoint(), username="ops-root", password=SECRET, command=command
            )
        )

    assert _code(exc_info) == "os.transport_unavailable"
    assert "拒绝降级" in str(exc_info.value)


# --------------------------------------------------------------------------- #
# 4. 受理侧：supported=false 必须在受理处就挡住（设计说不得受理安装）
# --------------------------------------------------------------------------- #
def test_windows_install_is_refused_at_acceptance_with_platform_and_reason() -> None:
    """`部署与运维.md:55` 的唯一机器可验证落点：受理即 400，且带 platform 与 reason。"""
    node_row = {"id": "node_win1", "name": "win-1", "os": "windows", "arch": "amd64"}

    with pytest.raises(errors.ApiError) as exc_info:
        operations._frozen_artifact(node_row)

    exc = exc_info.value
    assert exc.err == "node.platform_unsupported"
    assert errors.http_status_of(exc.err) == 400
    assert exc.data["platform"] == {"os": "windows", "arch": "amd64", "supported": False}
    assert exc.data["reason"] == bootstrap.UNCLOSED_PLATFORMS[("windows", "amd64")]
    assert "不受理安装" in str(exc)


def test_windows_plan_keeps_supported_false_with_source_bundle_unavailable() -> None:
    """有归档也不能报 `available=true`：否则用户按它去 install 只会撞未闭合的传输。"""
    plan = bootstrap.plan({"id": "node_win1", "name": "win-1", "os": "windows", "arch": "amd64"})

    assert plan["platform"]["supported"] is False
    assert plan["platform"]["reason"] == bootstrap.UNCLOSED_PLATFORMS[("windows", "amd64")]
    assert plan["source_bundle"]["available"] is False
    assert plan["source_bundle"]["artifact"] == "dfc-node-source-windows-amd64.tar.gz"


# --------------------------------------------------------------------------- #
# 5. 包内固定入口：WinSW 三份服务定义（不自动拉起、滚动日志）
# --------------------------------------------------------------------------- #
def test_windows_service_definitions_are_manual_and_rolling() -> None:
    """`部署与运维.md:55`：固定 WinSW/launcher；startmode=Manual 即不自动拉起。"""
    definitions = servicectl._windows_service_definitions(INSTALL_DIR)

    assert sorted(definitions) == ["dfc-nats.xml", "dfc-report.xml", "dfc-worker.xml"]
    expected_ids = {
        "dfc-nats.xml": "dfc-nats",
        "dfc-worker.xml": "dfc-worker",
        "dfc-report.xml": "dfc-report",
    }
    for name, service_id in expected_ids.items():
        xml = definitions[name]
        assert f"<id>{service_id}</id>" in xml
        assert "<startmode>Manual</startmode>" in xml
        assert '<log mode="roll"/>' in xml
        assert "<executable>" in xml
        assert INSTALL_DIR in xml

    report = definitions["dfc-report.xml"]
    assert "--token-file" in report
    assert "--interval 60" in report
    # 定义文件里不写口令：令牌走文件引用
    assert "password" not in report.lower()


# --------------------------------------------------------------------------- #
# 6. 整链串演：到「受理」就停，后面的每一步都是可断言的代码事实
# --------------------------------------------------------------------------- #
def test_chain_stops_at_acceptance_while_rest_is_code_fact() -> None:
    """把 D-174 缺口 3 的现状写死成一条链：已实现 → 缺真机验收 → 保持 false。

    顺序即真实判定顺序：`plan`（supported=false）→ 受理（400）→ 端点（HTTPS）
    → 固定命令（逐字）→ preflight（单条只读）。前两步决定「不得受理安装」，
    后三步是「真机上要用到的、已经存在的代码事实」。
    """
    node_row = {"id": "node_win1", "name": "win-1", "os": "windows", "arch": "amd64"}

    plan = bootstrap.plan(node_row)
    assert plan["platform"]["supported"] is False

    with pytest.raises(errors.ApiError) as exc_info:
        operations._frozen_artifact(node_row)
    assert exc_info.value.err == "node.platform_unsupported"

    endpoint = executor.build_winrm_endpoint(
        {"address": node_row["id"], "transport": "winrm", "port": executor.WINRM_PORT}
    )
    assert endpoint["url"].startswith("https://")
    assert endpoint["port"] == 5986
    assert endpoint["basic_allowed"] is False

    command = executor.step_command("install_components", INSTALL_DIR, windows=True)
    assert command == EXPECTED_STEP_COMMANDS["install_components"]
    assert executor.assert_preflight_command(
        executor.preflight_command(INSTALL_DIR, windows=True)
    )


# --------------------------------------------------------------------------- #
# 7. 「固定动作」判据只有一份：闸门与 WinRM 拆参数共用一个解析器（task-152 回归）
# --------------------------------------------------------------------------- #
def _argv_of(monkeypatch: pytest.MonkeyPatch, command: str) -> tuple[str, list[str]]:
    """真跑一次 `run_winrm`，取 fake 会话收到的 `(程序, 参数表)`。"""
    _install_fake_winrm(monkeypatch, _FakeProtocol)
    asyncio.run(
        executor.run_winrm(
            endpoint=_endpoint(), username="ops-root", password=SECRET, command=command
        )
    )
    calls = [call for call in instances[0].calls if call[0] == "run_command"]
    assert len(calls) == 1
    return calls[0][2], calls[0][3]


def test_artifact_transfer_binds_both_option_values(monkeypatch: pytest.MonkeyPatch) -> None:
    """两个选项两个值：`--install-dir X --artifact-dir Y` 不能被吞成一个参数。

    修之前 `_winrm_invocation` 把 `--install-dir` 之后的整段当值，于是 servicectl 收到
    `['artifact', 'verify', '--install-dir', 'C:\\DFC\\nats --artifact-dir C:\\DFC\\nats\\.incoming']`
    —— 制品校验在真机上会直接报参数错误。
    """
    staging = executor.staging_dir(INSTALL_DIR, windows=True)
    command = executor.step_command(
        "artifact_transfer", INSTALL_DIR, windows=True, artifact_dir=staging
    )

    program, arguments = _argv_of(monkeypatch, command)

    assert program == executor.tool_path(INSTALL_DIR, windows=True)
    assert arguments == [
        "artifact",
        "verify",
        executor.INSTALL_DIR_OPTION,
        INSTALL_DIR,
        executor.ARTIFACT_DIR_OPTION,
        staging,
    ]


@pytest.mark.parametrize("step_id", ["install_components", "stop_worker", "remove_programs"])
def test_lifecycle_commands_pass_the_gate_and_the_split(
    monkeypatch: pytest.MonkeyPatch, step_id: str
) -> None:
    """本次 bug 的正面回归：三步逐字命令闸门放行、WinRM 侧也真的拆得开并下发。

    修之前这三条在 `_winrm_invocation` 处就抛 `os.command_rejected`（闸门放行、执行层
    拒绝），Windows 生命周期一步都跑不出去。
    """
    command = executor.step_command(step_id, INSTALL_DIR, windows=True)
    assert executor.assert_fixed_command(command) == command

    program, arguments = _argv_of(monkeypatch, command)

    assert program == executor.tool_path(INSTALL_DIR, windows=True)
    assert arguments == [
        *executor.STEP_VERB[step_id].split(" "),
        executor.INSTALL_DIR_OPTION,
        INSTALL_DIR,
    ]


def test_foreign_program_is_rejected_by_gate_and_by_split() -> None:
    """非候选前缀（`cmd.exe /c ...`）两边都拒：闭集不因这次重构被放宽。"""
    command = r"C:\Windows\system32\cmd.exe /c whoami"

    with pytest.raises(executor.ExecutorError) as gate:
        executor.assert_fixed_command(command)
    assert _code(gate) == "os.command_rejected"

    with pytest.raises(executor.ExecutorError) as split:
        executor._winrm_invocation(command)
    assert _code(split) == "os.command_rejected"


def test_deployed_prefix_is_accepted_by_gate_and_by_split() -> None:
    """部署前缀 `<登记目录>\\bin\\dfc-servicectl.exe` 两边都认（含空格目录）。"""
    tool = executor.tool_path(INSTALL_DIR, windows=True)
    assert tool == r"C:\DFC\nats\bin\dfc-servicectl.exe"
    command = f"{tool} install {executor.INSTALL_DIR_OPTION} {INSTALL_DIR}"

    assert executor.assert_fixed_command(command) == command
    program, arguments = executor._winrm_invocation(command)
    assert program == tool
    assert arguments == ["install", executor.INSTALL_DIR_OPTION, INSTALL_DIR]

    spaced_dir = r"C:\Program Files\DFC\node"
    spaced_tool = executor.tool_path(spaced_dir, windows=True)
    spaced_command = f"{spaced_tool} install {executor.INSTALL_DIR_OPTION} {spaced_dir}"

    assert executor.assert_fixed_command(spaced_command) == spaced_command
    program, arguments = executor._winrm_invocation(spaced_command)
    assert program == spaced_tool
    # 空格的目录必须仍是一个参数：`--install-dir` 之后不能按空格切开
    assert arguments == ["install", executor.INSTALL_DIR_OPTION, spaced_dir]


#: 同一批命令同时喂给闸门与拆参数，两边结论必须一致。
CONSISTENCY_MATRIX = [
    r"C:\DFC\nats\bin\dfc-servicectl.exe install --install-dir C:\DFC\nats",
    r"C:\DFC\nats\bin\dfc-servicectl.exe stop worker --install-dir C:\DFC\nats",
    r"C:\DFC\nats\bin\dfc-servicectl.exe uninstall --keep-data --install-dir C:\DFC\nats",
    r"C:\DFC\nats\bin\dfc-servicectl.exe artifact verify --install-dir C:\DFC\nats"
    r" --artifact-dir C:\DFC\nats\.incoming",
    r"C:\Program Files\DFC\node\bin\dfc-servicectl.exe install"
    r" --install-dir C:\Program Files\DFC\node",
    executor.WINDOWS_TOOL + " install",
    # 以下都应拒：缺值、值以 `-` 开头、多出第三项、路径穿越、非候选程序、空串
    r"C:\DFC\nats\bin\dfc-servicectl.exe install --install-dir",
    r"C:\DFC\nats\bin\dfc-servicectl.exe install --install-dir --artifact-dir C:\DFC\nats\.incoming",
    r"C:\DFC\nats\bin\dfc-servicectl.exe install --install-dir C:\DFC\nats --force",
    r"C:\DFC\nats\bin\dfc-servicectl.exe install --install-dir C:\DFC\..\Windows",
    r"C:\Windows\system32\cmd.exe /c whoami",
    "",
]


@pytest.mark.parametrize("command", CONSISTENCY_MATRIX)
def test_gate_and_split_reach_the_same_conclusion(command: str) -> None:
    """闸门接受 ⟺ WinRM 侧拆得开。两套口径再分叉，这张表就会红。"""
    try:
        executor.assert_fixed_command(command)
    except executor.ExecutorError as exc:
        assert exc.code == "os.command_rejected"
        gate_ok = False
    else:
        gate_ok = True

    try:
        program, arguments = executor._winrm_invocation(command)
    except executor.ExecutorError as exc:
        assert exc.code == "os.command_rejected"
        split_ok = False
    else:
        split_ok = True
        assert program and arguments

    assert gate_ok is split_ok, command
