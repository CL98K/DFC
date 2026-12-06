"""`dfc.services.node.executor` 的纯逻辑单测。

覆盖的判据（`docs/design/数织云DFC架构设计.md` §7.3.1、`docs/design/接口契约.md` §9.13.1）：

- 动作闭集：只认 install/stop/uninstall（契约 :1690-1706 收敛后的 kind 闭集，upgrade 已取消），
  drain/resume 与任意 kind 一律拒绝（合同 1）。
- 固定动作：命令只来自 `STEP_VERB`，不接受命令/脚本/参数/路径/环境变量（合同 6）。
- 进度事件：`component/action/result` 按该 kind 的固定步骤与白名单校验（合同 10）。
- 连接安全：ssh 必须匹配预置 host key（禁 TOFU）；WinRM 只 HTTPS 且校验证书链与主机名（合同 7）。
- 受理冻结 + 执行前重核：credential_revision / host_identity 变化就不执行（合同 2、5）。
- 单节点串行：同节点还有未结/unknown 的 OS 操作就不执行（合同 4）。
- 超时/副作用不明 → unknown，且不盲重试（合同 8）；停机步骤顺序写死（合同 9）。

这里**不连数据库、不连 ssh/WinRM**：远程执行是 `run_ssh` / `run_winrm` 两个单点，
测试里 monkeypatch 掉；数据库用手写的假连接，只用来观察执行器写了什么 SQL 参数。

验证边界：`run_ssh` / `run_winrm` 与真实 Linux/Windows 目标上的 `dfc-servicectl`
命令行约定都还没有在真机验证过，所以下面没有任何「真的连上了」的断言。
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import types
from typing import Any

import pytest

from dfc.services import crypto
from dfc.services.node import credentials as credential_service
from dfc.services.node import executor, operations


# --------------------------------------------------------------------------- #
# 测试替身
# --------------------------------------------------------------------------- #
class _Cursor:
    """psycopg 游标的最小替身：`_one` / `_all` / `_exec` 只用到这几个成员。"""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = list(rows or [])
        self.rowcount = 1

    async def fetchone(self) -> dict[str, Any] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)


class _Recorder:
    """假事务连接：记下每条 SQL 与参数，供断言「执行器到底做了什么」。"""

    def __init__(self, rows: list[list[dict[str, Any]]] | None = None) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self._rows = list(rows or [])

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Cursor:
        self.calls.append((sql, params))
        rows = self._rows.pop(0) if self._rows else []
        return _Cursor(rows)

    def statements(self, needle: str) -> list[tuple[str, tuple[Any, ...]]]:
        return [(sql, params) for sql, params in self.calls if needle in sql]


def _operation(kind: str = "stop", **overrides: Any) -> dict[str, Any]:
    row = {
        "id": "op-1",
        "node_id": "node-1",
        "kind": kind,
        "state": "running",
        "created_by": "user-1",
        "revision": 1,
        "components": ["report", "worker", "nats"],
        "expected_control_revision": 3,
        "credential_revision": 2,
        "host_identity": operations.build_host_identity(_node_row()),
    }
    row.update(overrides)
    return row


def _node_row(**overrides: Any) -> dict[str, Any]:
    row = {
        "id": "node-1",
        "name": "node-a",
        "ip": "10.0.0.5",
        "os": "linux",
        "arch": "amd64",
        "credentials_revision": 2,
        # 架构 :1459-1463 / §9.5.7 :2548-2550：口令按节点分列加密存放，
        # 执行时才在内存里解开（0052 删的是旧的单列 os_credential_* 存储）。
        "os_username_cipher": "v1:key:nonce:usercipher",
        "os_password_cipher": "v1:key:nonce:passcipher",
    }
    row.update(overrides)
    return row


def _code(exc_info: pytest.ExceptionInfo[executor.ExecutorError]) -> str:
    return exc_info.value.code


# --------------------------------------------------------------------------- #
# 合同 1：动作闭集
# --------------------------------------------------------------------------- #
def test_os_kinds_are_exactly_install_stop_uninstall():
    """契约 :1690-1706：kind 闭集为 install/stop/uninstall（drain/resume 走平台状态）。"""
    assert operations.OS_KINDS == ("install", "stop", "uninstall")
    for kind in executor.REMOTE_KINDS:
        assert executor.operation_steps(kind), kind
    # `recover` 是固定组件拉起（契约 §9.13.2）：只拉起已安装实例，不装不删。
    assert executor.REMOTE_KINDS == (*operations.OS_KINDS, *operations.RECOVER_KINDS)


@pytest.mark.parametrize("kind", ["drain", "resume", "deploy", "deploy_rollback", "", "STOP"])
def test_operation_steps_reject_control_and_unknown_kinds(kind):
    """drain/resume 只改平台状态，执行器一律不接（合同 1）。"""
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.operation_steps(kind)

    assert _code(exc_info) == "os.kind_rejected"


# --------------------------------------------------------------------------- #
# 合同 9：停机步骤顺序写死
# --------------------------------------------------------------------------- #
def test_stop_order_disables_autostart_then_nats_then_worker_then_report():
    """停 NATS 并确认退出 → 停 worker → 最后停 report，且先持久禁用自动拉起。"""
    assert executor.operation_steps("stop") == (
        "connect_verify",
        "disable_auto_start",
        "worker_stop_nats",
        "stop_worker",
        "stop_report",
        "verify_exit",
    )


def test_uninstall_removes_programs_after_services_stopped():
    steps = executor.operation_steps("uninstall")

    assert steps.index("stop_report") < steps.index("remove_programs") < steps.index("verify_exit")
    assert steps[:5] == executor.operation_steps("stop")[:5]


def test_upgrade_is_rejected_after_kind_set_was_closed():
    """契约 :1690-1706 + 部署与运维 :55-63：没有 upgrade 操作，执行器必须拒绝。"""
    assert "upgrade" not in operations.OS_KINDS

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.operation_steps("upgrade")

    assert _code(exc_info) == "os.kind_rejected"


def test_every_step_has_component_action_and_verb():
    """固定步骤表必须自洽：漏一项，执行器就会在运行时 KeyError 而不是 fail-closed。"""
    for kind in executor.REMOTE_KINDS:
        for step_id in executor.operation_steps(kind):
            assert executor.STEP_COMPONENTS.get(step_id), step_id
            assert executor.STEP_ACTIONS.get(step_id), step_id
            assert executor.STEP_VERB.get(step_id), step_id


# --------------------------------------------------------------------------- #
# 合同 6：只允许固定动作，没有参数位
# --------------------------------------------------------------------------- #
_SHELL_METACHARACTERS = (";", "&", "|", "$", "`", ">", "<", "*", "\n", "\r", "(", ")")


def test_step_command_is_a_fixed_verb_without_any_argument():
    for kind in executor.REMOTE_KINDS:
        for step_id in executor.operation_steps(kind):
            command = executor.step_command(step_id)

            assert command.startswith(executor.LINUX_TOOL + " ")
            assert command == f"{executor.LINUX_TOOL} {executor.STEP_VERB[step_id]}"
            for bad in _SHELL_METACHARACTERS:
                assert bad not in command, (step_id, bad)
            # 只有「工具 + 动词」，没有第三个 token 能塞外部参数
            assert len(command.split()) <= 3, command


@pytest.mark.parametrize(
    "hostile",
    ["rm -rf /", "/opt/dfc/bin/dfc-servicectl stop; rm -rf /", "install --path /tmp/x", ""],
)
def test_step_command_rejects_any_step_outside_the_table(hostile):
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.step_command(hostile)

    assert _code(exc_info) == "os.progress_rejected"


def test_validate_progress_accepts_table_entries_only():
    executor.validate_progress(
        kind="stop",
        step_id="worker_stop_nats",
        component="nats",
        action="stop",
        result="running",
    )


def test_validate_progress_rejects_step_not_in_kind():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.validate_progress(
            kind="stop",
            step_id="remove_programs",  # 只有 uninstall 有这一步
            component="report",
            action="uninstall",
            result="running",
        )

    assert _code(exc_info) == "os.progress_rejected"


def test_validate_progress_rejects_component_outside_step_whitelist():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.validate_progress(
            kind="stop",
            step_id="disable_auto_start",  # 该步骤只允许 report/worker
            component="nats",
            action="disable_auto_start",
            result="running",
        )

    assert _code(exc_info) == "os.progress_rejected"


def test_validate_progress_rejects_action_and_result_outside_whitelist():
    with pytest.raises(executor.ExecutorError) as bad_action:
        executor.validate_progress(
            kind="stop",
            step_id="stop_report",
            component="report",
            action="kill -9",
            result="running",
        )
    with pytest.raises(executor.ExecutorError) as bad_result:
        executor.validate_progress(
            kind="stop",
            step_id="stop_report",
            component="report",
            action="stop",
            result="done",
        )

    assert _code(bad_action) == "os.progress_rejected"
    assert _code(bad_result) == "os.progress_rejected"


# --------------------------------------------------------------------------- #
# 合同 7：ssh 预置 host key / WinRM 只 HTTPS
# --------------------------------------------------------------------------- #
def _fake_asyncssh(monkeypatch, calls: dict[str, Any]) -> None:
    """把 `run_ssh` 里按需 import 的 asyncssh 换成记录连接参数的替身。"""
    module = types.ModuleType("asyncssh")

    class _Error(Exception):
        """`asyncssh.Error` 的最小替身。"""

    class _Connection:
        async def run(self, command: str, *, check: bool = False) -> Any:
            calls["command"] = command
            calls["check"] = check
            return types.SimpleNamespace(exit_status=0, stdout="ok\n", stderr="")

        async def __aenter__(self) -> Any:
            return self

        async def __aexit__(self, *exc: Any) -> bool:
            return False

    def _connect(address: str, **kwargs: Any) -> Any:
        calls["address"] = address
        calls["kwargs"] = kwargs
        return _Connection()

    module.Error = _Error  # type: ignore[attr-defined]
    module.connect = _connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "asyncssh", module)


def test_run_ssh_fails_closed_without_known_hosts(tmp_path) -> None:
    """没有预置 known_hosts 就不连接：不接受首次连接自动信任（合同 7）。"""
    command = executor.step_command("connect_verify")
    with pytest.raises(executor.ExecutorError) as no_config:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts=None,
                username="dfc",
                password="p",
                command=command,
            )
        )
    assert _code(no_config) == "os.known_hosts_missing"

    with pytest.raises(executor.ExecutorError) as no_file:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts=str(tmp_path / "absent_known_hosts"),
                username="dfc",
                password="p",
                command=command,
            )
        )
    assert _code(no_file) == "os.known_hosts_missing"


def test_run_ssh_passes_password_only_as_connect_argument(monkeypatch, tmp_path) -> None:
    """契约 :1218：口令只在发起连接那一刻解密到内存，作 `connect(password=...)` 实参。

    执行器不再拼 ssh 命令行，所以口令不进 argv；也不进环境变量、不落文件。host key 只认
    预置 known_hosts；认证只允许口令，不读 `~/.ssh` 私钥与 agent。
    """
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text(
        "10.0.0.5 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIexample\n", encoding="utf-8"
    )
    calls: dict[str, Any] = {}
    _fake_asyncssh(monkeypatch, calls)
    secret = "S3cret-Only-In-Memory!"  # noqa: S105 - 只在本用例内存里存在的假口令
    command = executor.step_command("connect_verify")

    outcome = asyncio.run(
        executor.run_ssh(
            address="10.0.0.5",
            known_hosts=str(known_hosts),
            username="dfc",
            password=secret,
            command=command,
            port=2222,
        )
    )

    assert outcome == executor.CommandOutcome(0, "ok\n", "")
    kwargs = calls["kwargs"]
    assert calls["address"] == "10.0.0.5"
    assert calls["command"] == command
    assert kwargs["password"] == secret
    assert kwargs["username"] == "dfc"
    assert kwargs["known_hosts"] == str(known_hosts)
    assert kwargs["port"] == 2222
    # 只允许口令认证：不读 agent、不读私钥文件
    assert kwargs["client_keys"] == []
    assert kwargs["agent_path"] is None
    assert kwargs["preferred_auth"] == ("password", "keyboard-interactive")
    # 口令没有第二个落点：环境变量里没有，argv 拼装出口也已不存在
    assert not [name for name, value in os.environ.items() if value == secret]
    assert not hasattr(executor, "build_ssh_argv")


def test_run_ssh_rejects_empty_address(tmp_path) -> None:
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("", encoding="utf-8")

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_ssh(
                address="",
                known_hosts=str(known_hosts),
                username="dfc",
                password="p",
                command=executor.step_command("connect_verify"),
            )
        )

    assert _code(exc_info) == "os.target_unverified"


def test_run_ssh_fails_closed_without_asyncssh(monkeypatch, tmp_path) -> None:
    """契约 :1218：连接手段缺失就 fail closed，不回退到命令行 ssh 或明文。"""
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "asyncssh", None)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts=str(known_hosts),
                username="dfc",
                password="p",
                command=executor.step_command("connect_verify"),
            )
        )

    assert _code(exc_info) == "os.transport_unavailable"


def test_build_winrm_endpoint_is_https_with_cert_and_hostname_validation():
    endpoint = executor.build_winrm_endpoint(
        {"address": "10.0.0.9", "transport": "winrm", "port": 5986}
    )

    assert endpoint["url"] == "https://10.0.0.9:5986/wsman"
    assert endpoint["scheme"] == "https"
    assert endpoint["server_cert_validation"] == "validate"
    assert endpoint["verify_hostname"] is True
    assert endpoint["basic_allowed"] is False


def test_build_winrm_endpoint_rejects_ssh_target():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.build_winrm_endpoint({"address": "10.0.0.5", "transport": "ssh", "port": 22})

    assert _code(exc_info) == "os.transport_rejected"


@pytest.mark.parametrize(
    "endpoint",
    [
        {"url": "http://h:5985/wsman", "scheme": "http"},
        {"url": "https://h:5986/wsman", "scheme": "https", "basic_allowed": True},
        {"url": "https://h:5986/wsman", "scheme": "https", "server_cert_validation": "ignore"},
        {"url": "https://h:5986/wsman", "scheme": "https", "verify_hostname": False},
    ],
)
def test_assert_secure_endpoint_blocks_http_basic_and_disabled_checks(endpoint):
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_secure_endpoint(endpoint)

    assert _code(exc_info) == "os.transport_rejected"


# --------------------------------------------------------------------------- #
# 合同 2：host_identity 是冻结的非秘密身份
# --------------------------------------------------------------------------- #
def test_build_host_identity_carries_target_but_no_secret():
    identity = operations.build_host_identity(_node_row())
    dumped = json.dumps(identity)

    assert identity["ip"] == "10.0.0.5"
    assert identity["os"] == "linux"
    assert identity["arch"] == "amd64"
    assert identity["connection"] == {"transport": "ssh", "port": 22, "address": "10.0.0.5"}
    for secret in ("cipher", "os_credential_ciphertext", "password", "v1:"):
        assert secret not in dumped
    for key in identity:
        assert "credential" not in key


def test_build_host_identity_picks_winrm_for_windows():
    identity = operations.build_host_identity(_node_row(os="windows", arch="amd64"))

    assert identity["connection"]["transport"] == "winrm"
    assert identity["connection"]["port"] == 5986


def test_target_of_accepts_both_transports():
    linux = executor.target_of(operations.build_host_identity(_node_row()))
    windows = executor.target_of(operations.build_host_identity(_node_row(os="windows")))

    assert (linux["transport"], linux["port"]) == ("ssh", 22)
    assert (windows["transport"], windows["port"]) == ("winrm", 5986)


def test_target_of_fails_closed_without_identity():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.target_of(None)

    assert _code(exc_info) == "os.host_identity_missing"


@pytest.mark.parametrize(
    "identity",
    [
        {"ip": "10.0.0.5"},  # 没有 connection
        # 地址回退到 ip 是允许的（见 target_of），所以「没有地址」要连 ip 一起缺
        {"name": "n1", "connection": {"transport": "ssh", "port": 22}},
        {"ip": "10.0.0.5", "connection": {"transport": "telnet", "port": 23, "address": "10.0.0.5"}},
        {"ip": "10.0.0.5", "connection": {"transport": "ssh", "port": None, "address": "10.0.0.5"}},
    ],
)
def test_target_of_rejects_incomplete_identity(identity):
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.target_of(identity)

    assert _code(exc_info) == "os.target_unverified"


# --------------------------------------------------------------------------- #
# 合同 5：执行前在节点锁下重核
# --------------------------------------------------------------------------- #
def test_recheck_credential_revision_passes_when_frozen_equals_current():
    executor.recheck_credential_revision(_operation(), _node_row())


def test_recheck_credential_revision_blocks_after_rotation():
    """受理后被改过凭据 → 不执行（否则可能用旧口令连到已换管理的机器）。"""
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_credential_revision(_operation(), _node_row(credentials_revision=3))

    assert _code(exc_info) == "os.credential_revision_changed"


def test_recheck_credential_revision_blocks_when_baseline_is_missing():
    """D-172：没有冻结凭据基线 → 拒绝执行（不再按 0 放行）。

    0052 删列到 0058 之间受理的历史行没有 `credential_revision`；裁定是服务层
    fail closed（docs/impl/文档与实现差异.md:21、:103-108），与「修订已变」同等处理。
    """
    operation = _operation()
    operation.pop("credential_revision")
    node_row = _node_row()
    node_row.pop("credentials_revision")

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_credential_revision(operation, node_row)

    assert _code(exc_info) == "os.credential_revision_changed"
    assert "没有冻结凭据基线" in str(exc_info.value)
    assert exc_info.value.state == "failed"


def test_recheck_credential_revision_blocks_when_frozen_missing_but_current_set():
    node_row = _node_row()
    node_row.pop("credentials_revision")

    assert operations.node_credential_revision(node_row) == 0
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_credential_revision(_operation(credential_revision=0), _node_row())

    assert _code(exc_info) == "os.credential_revision_changed"


def test_recheck_host_identity_ignores_rename_but_catches_ip_change():
    operation = _operation()

    executor.recheck_host_identity(operation, _node_row(name="node-renamed"))
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_host_identity(operation, _node_row(ip="10.0.0.6"))

    assert _code(exc_info) == "os.host_identity_changed"


def test_recheck_host_identity_catches_transport_change():
    operation = _operation()

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_host_identity(operation, _node_row(os="windows"))

    assert _code(exc_info) == "os.host_identity_changed"


def test_recheck_host_identity_requires_frozen_identity():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_host_identity(_operation(host_identity=None), _node_row())

    assert _code(exc_info) == "os.host_identity_missing"


def test_recheck_frozen_requires_existing_node():
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.recheck_frozen(_operation(), {})

    assert _code(exc_info) == "os.node_missing"


# --------------------------------------------------------------------------- #
# 合同 4：每节点同一时刻最多一个未结 OS 操作
# --------------------------------------------------------------------------- #
def test_serial_conflict_detects_another_active_operation_on_same_node():
    conflict = executor.serial_conflict(
        _operation(), [{"id": "op-2", "node_id": "node-1", "kind": "install", "state": "running"}]
    )

    assert isinstance(conflict, executor.ExecutorError)
    assert conflict.code == "os.operation_in_progress"


@pytest.mark.parametrize(
    "row",
    [
        {"id": "op-1", "node_id": "node-1", "kind": "stop", "state": "running"},  # 自己
        {"id": "op-2", "node_id": "node-2", "kind": "install", "state": "running"},  # 别的节点
        {"id": "op-3", "node_id": "node-1", "kind": "drain", "state": "running"},  # 控制类
        {"id": "op-4", "node_id": "node-1", "kind": "stop", "state": "succeeded"},  # 已结
    ],
)
def test_serial_conflict_allows_other_nodes_control_kinds_and_self(row):
    assert executor.serial_conflict(_operation(), [row]) is None


def test_serial_conflict_treats_unknown_as_still_holding_the_node():
    conflict = executor.serial_conflict(
        _operation(), [{"id": "op-2", "node_id": "node-1", "kind": "stop", "state": "unknown"}]
    )

    assert conflict is not None and conflict.code == "os.operation_in_progress"


# --------------------------------------------------------------------------- #
# 合同 8：超时 → unknown，不盲重试
# --------------------------------------------------------------------------- #
def test_classify_outcome_maps_timeout_to_unknown_not_failure():
    assert executor.classify_outcome(None, True) == "unknown"
    assert executor.classify_outcome(1, True) == "unknown"
    assert executor.classify_outcome(0, False) == "succeeded"
    assert executor.classify_outcome(2, False) == "failed"


def test_terminal_state_never_upgrades_unknown_to_success():
    ok = executor.StepOutcome("connect_verify", "succeeded")
    bad = executor.StepOutcome("stop_report", "failed")
    unsure = executor.StepOutcome("stop_worker", "unknown")

    assert executor.terminal_state([ok]) == "succeeded"
    assert executor.terminal_state([ok, bad]) == "failed"
    assert executor.terminal_state([ok, bad, unsure]) == "unknown"
    assert executor.terminal_state([]) == "succeeded"


def test_may_retry_blocks_unknown_until_reconciled():
    assert executor.may_retry(state="failed") is True
    assert executor.may_retry(state="succeeded") is True
    assert executor.may_retry(state="unknown") is False
    assert executor.may_retry(state="unknown", reconciled=True) is True


# --------------------------------------------------------------------------- #
# 凭据：解不开就 fail-closed，绝不「无凭据照跑」
# --------------------------------------------------------------------------- #
def test_load_credentials_fails_closed_without_ciphertext():
    """没有登记 OS 凭据就绝不明文/无凭据连接（架构 §9.5.7 :2548-2550）。"""
    for missing in ({"os_username_cipher": None}, {"os_password_cipher": None}, {"os_username_cipher": ""}):
        with pytest.raises(executor.ExecutorError) as exc_info:
            executor.load_credentials(_node_row(**missing))

        assert _code(exc_info) == "os.credential_missing"
        assert exc_info.value.state == "unknown"


def test_load_credentials_fails_closed_without_keyring(monkeypatch):
    """密钥环缺失（未配 DFC_SECRET_KEY）解不开密文 ⇒ 不连接目标。"""

    def _boom(**kwargs: Any) -> tuple[str, str]:
        raise crypto.CredentialError("未配置 DFC_SECRET_KEY，不能读取数据源凭据")

    monkeypatch.setattr(credential_service, "decrypt_pair", _boom, raising=False)

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.load_credentials(_node_row())

    assert _code(exc_info) == "os.credential_unusable"
    assert exc_info.value.state == "unknown"


def test_load_credentials_fails_closed_when_decrypt_raises(monkeypatch):
    def _boom(**kwargs: Any) -> tuple[str, str]:
        raise crypto.CredentialError("密文校验失败（AAD 不匹配或数据被篡改）")

    monkeypatch.setattr(credential_service, "decrypt_pair", _boom, raising=False)

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.load_credentials(_node_row())

    assert _code(exc_info) == "os.credential_unusable"


def test_load_credentials_rejects_incomplete_payload(monkeypatch):
    monkeypatch.setattr(credential_service, "decrypt_pair", lambda **k: ("", "p"), raising=False)

    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.load_credentials(_node_row())

    assert _code(exc_info) == "os.credential_unusable"


def test_load_credentials_returns_username_and_password(monkeypatch):
    monkeypatch.setattr(credential_service, "decrypt_pair", lambda **k: ("dfc", "p"), raising=False)

    assert executor.load_credentials(_node_row()) == ("dfc", "p")


# --------------------------------------------------------------------------- #
# 执行循环：unknown 立刻停手，不重试、不继续下一步
# --------------------------------------------------------------------------- #
def _run_steps(conn: _Recorder, operation: dict[str, Any], target: dict[str, Any]):
    # 固定动作现在必须带登记的安装目录（契约 :1217 / 架构 :1462）：操作行没冻结时
    # 取节点登记的 `dfc_node.install_dir`，所以这里按目标平台给一份登记值。
    windows = str(target.get("os") or "").strip().lower() == "windows"
    node_row = _node_row(
        os="windows" if windows else "linux",
        arch="amd64",
        install_dir=r"C:\Program Files\DFC\node" if windows else "/opt/dfc/node",
    )
    return asyncio.run(
        executor._run_steps(
            conn,
            operation,
            target=target,
            username="dfc",
            password="p",
            config=executor.ExecutorConfig(known_hosts="/etc/dfc/known_hosts"),
            node_row=node_row,
        )
    )


def _event_params(conn: _Recorder) -> list[tuple[Any, ...]]:
    return [params for sql, params in conn.statements("INSERT INTO dfc_node_operation_event")]


def test_run_steps_stops_at_first_failure_without_retrying(monkeypatch):
    calls: list[str] = []

    async def _fail(**kwargs: Any) -> executor.CommandOutcome:
        calls.append(kwargs["command"])
        return executor.CommandOutcome(1, "", "nats did not exit", timed_out=False)

    monkeypatch.setattr(executor, "run_ssh", _fail)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row()))

    results = _run_steps(conn, _operation("stop"), target)

    # connect_verify 成功不了就不再往下停服务：只跑了第一步，没有重试
    assert [item.step_id for item in results] == ["connect_verify"]
    assert results[0].status == "failed"
    assert results[0].code == "os.command_failed"
    assert len(calls) == 1


def test_run_steps_records_unknown_without_finished_at(monkeypatch):
    async def _timeout(**kwargs: Any) -> executor.CommandOutcome:
        return executor.CommandOutcome(None, "", "", timed_out=True)

    monkeypatch.setattr(executor, "run_ssh", _timeout)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row()))

    results = _run_steps(conn, _operation("stop"), target)

    assert [item.status for item in results] == ["unknown"]
    assert executor.terminal_state(results) == "unknown"
    assert executor.may_retry(state="unknown") is False
    events = _event_params(conn)
    terminal = events[-1]
    # 事件参数顺序：…, result(3), …, finished_at(13), summary(14)（reported_by 是 SQL 里的 NULL）
    assert terminal[3] == "unknown"
    assert terminal[13] is None
    assert "对账" in terminal[14]
    # 只写一条 running 与一条 unknown，没有重试事件
    assert [params[3] for params in events] == ["running", "unknown"]


def test_run_steps_follows_the_full_stop_order_when_everything_succeeds(monkeypatch):
    async def _ok(**kwargs: Any) -> executor.CommandOutcome:
        return executor.CommandOutcome(0, "{}", "", timed_out=False)

    monkeypatch.setattr(executor, "run_ssh", _ok)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row()))

    results = _run_steps(conn, _operation("stop"), target)

    assert [item.step_id for item in results] == list(executor.operation_steps("stop"))
    assert executor.terminal_state(results) == "succeeded"
    # 每步两条事件（running + 终态），且步骤顺序就是固定顺序
    events = _event_params(conn)
    assert [params[2] for params in events[0::2]] == list(executor.operation_steps("stop"))
    assert [params[3] for params in events[1::2]] == ["succeeded"] * 6


def test_run_steps_routes_windows_targets_to_winrm(monkeypatch):
    seen: list[dict[str, Any]] = []

    async def _ssh(**kwargs: Any) -> executor.CommandOutcome:  # pragma: no cover - 不该走到
        raise AssertionError("Windows 目标不能走 ssh")

    async def _winrm(**kwargs: Any) -> executor.CommandOutcome:
        seen.append(kwargs["endpoint"])
        return executor.CommandOutcome(0, "", "", timed_out=False)

    monkeypatch.setattr(executor, "run_ssh", _ssh)
    monkeypatch.setattr(executor, "run_winrm", _winrm)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row(os="windows")))

    results = _run_steps(conn, _operation("stop"), target)

    assert executor.terminal_state(results) == "succeeded"
    assert seen and seen[0]["scheme"] == "https"
    assert seen[0]["server_cert_validation"] == "validate"


def test_execute_once_reports_not_claimed_when_queue_is_empty():
    class _Db:
        # 真 Database.transaction() 是普通方法，返回异步上下文管理器（不是 coroutine）
        def transaction(self) -> _Tx:
            return _Tx()

    class _Tx:
        async def __aenter__(self) -> _Recorder:
            return _Recorder()

        async def __aexit__(self, *exc_info: Any) -> bool:
            return False

    result = asyncio.run(executor.execute_once(_Db(), config=executor.ExecutorConfig()))

    assert result == {"claimed": False}


# --------------------------------------------------------------------------- #
# 合同 6：只允许固定动作（拒绝任意命令 / 脚本 / 参数 / 路径 / 环境变量）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("windows", [False, True])
def test_step_command_only_appends_the_registered_install_dir(windows: bool) -> None:
    """契约 :1217 / 架构 :1462：固定动作只多一个参数——登记的绝对安装目录。"""
    install_dir = r"C:\Program Files\DFC\node" if windows else "/opt/dfc/node"
    verb = executor.STEP_VERB["connect_verify"]
    tool = executor.resolve_tool(windows=windows, install_dir=install_dir)

    command = executor.step_command("connect_verify", install_dir, windows=windows)

    assert command == f"{tool} {verb} {executor.INSTALL_DIR_OPTION} {install_dir}"
    # 还是闭集里的形态：工具 + 逐字子命令 + 唯一参数
    assert executor.assert_fixed_command(command) == command
    # 不带目录的老形态也仍然只认步骤表
    assert executor.step_command("connect_verify") == f"{executor.LINUX_TOOL} {verb}"
    # 子命令闭集没被扩大
    assert set(executor.STEP_VERBS) == set(executor.STEP_VERB.values())


@pytest.mark.parametrize(
    "hostile",
    [
        "/opt/dfc/../etc",
        "/opt/./dfc",
        "opt/dfc/nats",
        "/opt/dfc/nats; rm -rf /",
        "/opt/dfc/n ats\n",
        "/opt/dfc/na'ts",
        "",
    ],
)
def test_step_command_rejects_unregistered_install_dir(hostile: str) -> None:
    """路径只接受登记的规范绝对路径：注入、相对、`..`、引号、换行一律拒绝。"""
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.step_command("connect_verify", hostile)

    assert _code(exc_info) == "node.install_dir_invalid"


def test_assert_fixed_command_rejects_install_dir_injection() -> None:
    tool = executor.resolve_tool()
    verb = executor.STEP_VERB["connect_verify"]
    for hostile in (
        f"{tool} {verb} --install-dir /opt/dfc/nats; id",
        f"{tool} {verb} --install-dir /opt/dfc/nats --root /etc",
        f"{tool} {verb} --install-dir relative/dir",
        f"{tool} {verb} --install-dir /opt/dfc/../etc",
    ):
        with pytest.raises(executor.ExecutorError) as exc_info:
            executor.assert_fixed_command(hostile)

        assert _code(exc_info) == "os.command_rejected"


def test_run_steps_refuses_without_any_registered_install_dir(monkeypatch) -> None:
    """没冻结、节点也没登记 → fail closed，绝不退回默认 /opt/dfc/node。"""

    async def _ok(**kwargs: Any) -> executor.CommandOutcome:  # pragma: no cover - 不该走到
        raise AssertionError("没有安装目录就不能执行")

    monkeypatch.setattr(executor, "run_ssh", _ok)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row()))

    results = asyncio.run(
        executor._run_steps(
            conn,
            {key: value for key, value in _operation("stop").items() if key != "install_dir"},
            target=target,
            username="dfc",
            password="p",
            config=executor.ExecutorConfig(known_hosts="/etc/dfc/known_hosts"),
            node_row={key: value for key, value in _node_row().items() if key != "install_dir"},
        )
    )

    assert [item.status for item in results] == ["failed"]
    assert results[0].code == "node.install_dir_invalid"


def test_assert_fixed_command_accepts_every_step_command():
    seen = set()
    for kind in executor.REMOTE_KINDS:
        for step_id in executor.operation_steps(kind):
            command = executor.step_command(step_id)
            assert executor.assert_fixed_command(command) == command
            seen.add(command)

    # 闭集就是步骤表本身，没有表外命令被放行
    assert seen == set(executor.FIXED_COMMANDS)


@pytest.mark.parametrize(
    "command",
    [
        "rm -rf /",
        "/opt/dfc/bin/dfc-servicectl status --json; id",
        "/opt/dfc/bin/dfc-servicectl status --json && curl http://x",
        "/opt/dfc/bin/dfc-servicectl install --path /tmp/payload",
        "/opt/dfc/bin/dfc-servicectl stop worker extra-arg",
        "/opt/dfc/bin/dfc-servicectl $(whoami)",
        "",
        None,
    ],
)
def test_assert_fixed_command_rejects_anything_else(command):
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_fixed_command(command)

    assert _code(exc_info) == "os.command_rejected"


def test_run_ssh_rejects_arbitrary_command_before_spawning(monkeypatch):
    """闸门在启动 ssh 之前：任意命令既不会变成 argv，也不会连到目标。"""

    spawned = []

    async def _no_spawn(*args, **kwargs):
        spawned.append(args)
        raise AssertionError("不该启动 ssh 客户端")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _no_spawn)

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_ssh(
                address="10.0.0.5",
                known_hosts="/k",
                username="ops",
                password="pw",
                command="rm -rf /",
            )
        )

    assert _code(exc_info) == "os.command_rejected"
    assert spawned == []


def test_run_winrm_rejects_arbitrary_command_before_transport(monkeypatch):
    endpoint = executor.build_winrm_endpoint(
        {"address": "10.0.0.9", "transport": "winrm", "port": 5986}
    )

    with pytest.raises(executor.ExecutorError) as exc_info:
        asyncio.run(
            executor.run_winrm(
                endpoint=endpoint,
                username="ops",
                password="pw",
                command="powershell -c whoami",
            )
        )

    assert _code(exc_info) == "os.command_rejected"


def test_run_steps_settles_unexpected_exception_as_failure(monkeypatch):
    """非 ExecutorError 的意外异常也必须结账：failed + finished_at + 失败事件。

    真机事故（2026-11-28）：Selector 事件循环上 `create_subprocess_exec` 抛
    `NotImplementedError`，一路穿过 `_run_step` / `_run_steps` / `execute_once`，
    上层只看到「claimed: true」，操作永久停在 running 十五分钟。结账口径见
    契约 :1217（执行失败 fail closed）与架构 :1462（执行器是唯一执行点）。
    """

    async def _boom(**kwargs: Any) -> executor.CommandOutcome:
        raise RuntimeError("selector loop cannot spawn subprocess")

    monkeypatch.setattr(executor, "run_ssh", _boom)
    conn = _Recorder()
    target = executor.target_of(operations.build_host_identity(_node_row()))

    results = _run_steps(conn, _operation("stop"), target)

    assert [item.step_id for item in results] == ["connect_verify"]
    assert results[0].status == "failed"
    assert results[0].code == executor.unexpected_error(RuntimeError()).code
    assert executor.terminal_state(results) == "failed"
    events = _event_params(conn)
    assert [params[3] for params in events] == ["running", "failed"]
    terminal = events[-1]
    assert terminal[8] == "os.transport_failed"
    # safe_error_code 必须是 ASCII（库里/日志里不允许出现中文错误码）
    assert terminal[8].isascii()
    assert terminal[13] is not None  # failed 必须有 finished_at
    assert "RuntimeError" in terminal[14]


def test_same_platform_only_matches_the_local_platform(monkeypatch):
    monkeypatch.setattr(executor, "local_platform", lambda: ("windows", "amd64"))

    assert executor.same_platform(_node_row(os="windows", arch="amd64")) is True
    # 同一台机器上的另一个平台（WSL / 容器）必须走远端：地址是本机不代表平台一致
    assert executor.same_platform(_node_row(os="linux", arch="amd64")) is False
    assert executor.same_platform(_node_row(os="windows", arch="arm64")) is False
    # 节点没报平台就无法证明是本机，保守走远端
    assert executor.same_platform({}) is False
    assert executor.same_platform(None) is False


def test_run_local_falls_back_to_a_thread_when_subprocess_is_unavailable(monkeypatch):
    """Selector 事件循环上不能建子进程时，兜到线程 + 同步 subprocess。

    兜底路径同样要执行前绑定（§5.3-14）：用 `Popen` 才拿得到 pid 去挂作业树，
    所以这里替换的是 `Popen`，并注入假的隔离 binding。
    """

    def _no_subprocess(*args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("SelectorEventLoop does not support subprocesses")

    class _Completed:
        returncode = 0
        pid = 4321

        def communicate(self, timeout: float | None = None) -> tuple[bytes, bytes]:
            return b'{"installed": true}', b""

        def kill(self) -> None:  # pragma: no cover - 只在超时分支被调用
            self.returncode = -9

        def wait(self) -> int:  # pragma: no cover
            return self.returncode

    calls: list[list[str]] = []

    def _spawn(argv: list[str], **kwargs: Any) -> _Completed:
        calls.append(list(argv))
        return _Completed()

    class _Tree:
        def __init__(self, pid: int) -> None:
            self.pid = pid
            self.closed = 0

        def kill_tree(self) -> list[int]:
            return [self.pid]

        def close(self) -> None:
            self.closed += 1

    class _Binding:
        mechanism = "test"
        creationflags = 0
        preexec_fn = None
        handle_ref = "test"

        def attach(self, pid: int) -> _Tree:
            return _Tree(pid)

        def abort(self) -> None:  # pragma: no cover
            return None

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", _no_subprocess)
    monkeypatch.setattr(executor.subprocess, "Popen", _spawn)
    monkeypatch.setattr(executor.executor_isolation, "prepare", lambda **kwargs: _Binding())
    command = executor.step_command("connect_verify", "/opt/dfc/node")

    outcome = asyncio.run(executor.run_local(argv=tuple(command.split(" ")), timeout=5.0))

    assert outcome.returncode == 0
    assert outcome.timed_out is False
    assert outcome.stdout == '{"installed": true}'
    # D-174：带登记目录时工具就是 install 投到 `<root>/bin/` 的那份
    assert calls == [
        ["/opt/dfc/node/bin/dfc-servicectl", "status", "--json", "--install-dir", "/opt/dfc/node"]
    ]


# --------------------------------------------------------------------------- #
# 净机自举（D-174，task-78）：工具由 install 自己投送
# --------------------------------------------------------------------------- #
def test_step_command_uses_the_tool_install_deposited() -> None:
    """工具是 install 自己投到 `<root>/bin/` 的那份，不再要求 `/opt/dfc/bin/dfc-servicectl`
    事先存在；形态仍是「固定工具 + 逐字子命令 + 唯一参数」。"""
    root = "/opt/dfc/nats"
    verb = executor.STEP_VERB["connect_verify"]

    tool = executor.resolve_tool(install_dir=root)
    command = executor.step_command("connect_verify", root)

    assert tool == "/opt/dfc/nats/bin/dfc-servicectl"
    assert command == f"{tool} {verb} {executor.INSTALL_DIR_OPTION} {root}"
    assert executor.assert_fixed_command(command) == command
    assert executor.local_argv("connect_verify", install_dir=root) == (
        tool,
        *verb.split(" "),
        executor.INSTALL_DIR_OPTION,
        root,
    )
    # 没给目录时仍是产品默认路径（闭集自检用），两套形态都不扩大子命令集合
    assert executor.resolve_tool() == executor.LINUX_TOOL
    assert set(executor.STEP_VERBS) == set(executor.STEP_VERB.values())


@pytest.mark.parametrize(
    "command",
    [
        "/opt/dfc/../etc/bin/dfc-servicectl status --json",
        "bin/dfc-servicectl status --json",
        "/opt/dfc/nats/bin/dfc-servicectl rm -rf /",
        "/opt/dfc/nats/bin/dfc-other status --json",
        "/opt/dfc/nats/bin/dfc-servicectl status --json --root /etc",
    ],
)
def test_assert_fixed_command_rejects_deployed_tool_injection(command: str) -> None:
    """落位工具的形态只允许「登记目录 + 固定工具名 + 闭集子命令」。"""
    with pytest.raises(executor.ExecutorError) as exc_info:
        executor.assert_fixed_command(command)

    assert _code(exc_info) == "os.command_rejected"


def test_servicectl_payload_is_a_standalone_script() -> None:
    """投送的 `dfc-servicectl` 必须能直接执行：带 shebang、LF 行尾、不依赖 dfc 运行时。"""
    payload = executor.servicectl_payload()

    assert payload.startswith(b"#!")
    assert b"\r\n" not in payload
    assert b"import dfc" not in payload
    assert b"from dfc" not in payload


def test_deposit_tool_writes_the_script_under_the_install_dir(tmp_path) -> None:
    """本机目标：写到 `<root>/bin/dfc-servicectl[.exe]`，内容就是控制面这一份。"""
    root = str(tmp_path)
    target = {
        "address": "127.0.0.1",
        "os": "windows",
        "arch": "amd64",
        "transport": "ssh",
        "local": True,
    }

    remote = asyncio.run(
        executor.deposit_tool(
            operation={"kind": "install", "install_dir": root},
            node_row={},
            target=target,
            executor_config=executor.ExecutorConfig(),
            username="",
            password="",
        )
    )

    assert remote == executor.tool_path(root, windows=True)
    with open(remote, "rb") as handle:
        assert handle.read() == executor.servicectl_payload()
