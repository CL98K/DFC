"""执行侧的节点归属与非秘密环境注入（task-219）。

三件事各有一组用例：

1. **归属记录写节点 id**：`dfc-servicectl install` 在目标机上写 `ownership.json` 时，
   节点 id 只能来自执行器注入的环境变量 `DFC_NODE_ID`（继承自库里的操作行），
   缺了就是 `null` —— 这正是 C1 真机链量到的那条缺陷（`docs/impl/验收报告-真机链-C1.md`
   §6 第 2 条）。
2. **`status` 自己找得到安装目录**：没有 `--install-dir` 时可执行文件的部署位置、
   当前目录、默认根都没有依据时，要从 `ownership.json` 登记的 `install_dir` 认出来；
   一条线索都没有就如实 `installed=false` 并带 `reason_code`（不静默）。
   写操作（install / uninstall / stop / autostart disable）的根语义**不跟着兜底**。
3. **只领本节点的操作**：`claim_next_operation` 必须按节点过滤（契约 §9.13.5：
   `docs/design/接口契约.md:1838` 固定 OS 执行器只执行已提交给本节点的操作），
   拿不到自己是哪个节点就一条都不领，只留一条可诊断日志。

环境变量名与执行器的 `NODE_ID_ENV` 必须一致：这里不写字面量，全部引用
`executor.NODE_ID_ENV`，改一处就够。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import stat
import sys
import types
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dfc.cli import servicectl
from dfc.services.node import executor

# `status --json` 既有的十个键（与 tests/unit/test_servicectl.py::STATUS_KEYS 同源）：
# 兜底路径以外，键集必须一字不差，否则会悄悄改变对外契约。
STATUS_KEYS = {
    "tool",
    "version",
    "os",
    "root",
    "installed",
    "instance_id",
    "deployment",
    "components",
    "supervisor",
    "data_preserved",
}


# ---- 公共小工具 ---------------------------------------------------------


def run_async(coro: Any) -> Any:
    """在 Windows 上也用 Selector 事件循环跑一次协程（psycopg 异步连接需要）。"""
    policy_factory = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if policy_factory is not None:
        asyncio.set_event_loop_policy(policy_factory())
    return asyncio.run(coro)


def _artifact_check() -> Any:
    """`_build_record` 只需要制品三元组这三样。"""
    return SimpleNamespace(
        asset_name="dfc-node-source-linux-amd64.tar.gz",
        version="1.0.0",
        digest="0" * 64,
    )


def _write_ownership(root: Path, *, node_id: str | None) -> dict[str, Any]:
    """按安装器同一条路径真写一份 `ownership.json` 并返回记录。"""
    root.mkdir(parents=True, exist_ok=True)
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")
    previous = os.environ.get(executor.NODE_ID_ENV)
    try:
        if node_id is None:
            os.environ.pop(executor.NODE_ID_ENV, None)
        else:
            os.environ[executor.NODE_ID_ENV] = node_id
        record = servicectl._build_record(cfg, None, _artifact_check(), [])
        servicectl._write_record(root, record)
    finally:
        if previous is None:
            os.environ.pop(executor.NODE_ID_ENV, None)
        else:
            os.environ[executor.NODE_ID_ENV] = previous
    return record


@pytest.fixture(autouse=True)
def _isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """关掉宿主上可能存在的两处线索，用例自己决定给什么。"""
    monkeypatch.delenv(executor.NODE_ID_ENV, raising=False)
    monkeypatch.delenv("DFC_SERVICECTL_ROOT", raising=False)
    monkeypatch.delenv("DFC_NODE_INSTALL_DIR", raising=False)


# ---- 1. 环境变量只带节点 id，且不进命令串 -------------------------------


def test_target_env_carries_only_the_node_id() -> None:
    assert executor.target_env("node_abc") == {executor.NODE_ID_ENV: "node_abc"}
    # 空 / 空白 / None 都表示「没有归属」：一个变量都不带，绝不带空值
    assert executor.target_env("") == {}
    assert executor.target_env("   ") == {}
    assert executor.target_env(None) == {}


def test_operation_node_id_comes_from_the_stored_row() -> None:
    operation = {"node_id": "node_from_operation", "id": "op_1"}
    assert executor.operation_node_id(operation, {"id": "node_from_row"}) == "node_from_operation"
    # 操作行没带（理论上不会）才退回节点行：两条都是库里的值，不是调用方给的
    assert executor.operation_node_id({"id": "op_1"}, {"id": "node_from_row"}) == "node_from_row"
    assert executor.operation_node_id({"id": "op_1"}, None) == ""


class _FakeChild:
    """`asyncio.create_subprocess_exec` 的替身：只记录参数，不真起进程。"""

    def __init__(self, pid: int = 4321) -> None:
        self.returncode = 0
        self.pid = pid

    async def communicate(self) -> tuple[bytes, bytes]:
        return b'{"installed": true}\n', b""

    def kill(self) -> None:  # pragma: no cover - 只在超时分支被调用
        self.returncode = -9

    async def wait(self) -> int:  # pragma: no cover
        return self.returncode


def test_run_local_puts_the_node_id_into_the_child_environment(
    monkeypatch: pytest.MonkeyPatch, fake_isolation
) -> None:
    captured: dict[str, Any] = {}
    child = _FakeChild()

    async def fake_exec(*args: Any, **kwargs: Any) -> _FakeChild:
        captured["args"] = args
        captured["kwargs"] = kwargs
        return child

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", fake_exec)
    argv = executor.local_argv("verify_running", windows=False)
    outcome = run_async(
        executor.run_local(argv=argv, timeout=5.0, env=executor.target_env("node_local"))
    )

    assert outcome.returncode == 0
    assert outcome.stdout.startswith("{")
    # 命令字符串本身没有变：节点 id 只走环境，闭集闸不用为它开洞
    assert executor.NODE_ID_ENV not in " ".join(captured["args"])
    child_env = captured["kwargs"]["env"]
    assert child_env[executor.NODE_ID_ENV] == "node_local"
    # 继承宿主环境：只是追加，不是替换
    assert any(key.upper() == "PATH" for key in child_env)


def test_run_local_without_env_and_without_node_id_keeps_the_plain_call(
    monkeypatch: pytest.MonkeyPatch, fake_isolation
) -> None:
    captured: dict[str, Any] = {}

    async def fake_exec(*args: Any, **kwargs: Any) -> _FakeChild:
        captured["kwargs"] = kwargs
        return _FakeChild()

    monkeypatch.setattr(executor.asyncio, "create_subprocess_exec", fake_exec)
    run_async(executor.run_local(argv=executor.local_argv("verify_running", windows=False)))

    # 没有上下文就传 None（= 继承），而不是传一个空 dict（那会把宿主环境清空）
    assert captured["kwargs"]["env"] is None


@pytest.fixture()
def fake_isolation(monkeypatch: pytest.MonkeyPatch):
    """执行隔离的替身：`run_local` 现在要求作业树可证明（§5.3-14）。

    生产路径没有开关，只有测试能把 `prepare()` 换掉；这里返回的 binding 记录
    挂了哪个 pid，并给出一棵「回收即成功」的假树。
    """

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

        def __init__(self) -> None:
            self.attached: list[int] = []
            self.aborted = 0
            self.trees: list[_Tree] = []

        def attach(self, pid: int) -> _Tree:
            self.attached.append(pid)
            tree = _Tree(pid)
            self.trees.append(tree)
            return tree

        def abort(self) -> None:
            self.aborted += 1

    binding = _Binding()
    monkeypatch.setattr(executor.executor_isolation, "prepare", lambda **kwargs: binding)
    return binding


def _install_fake_asyncssh(monkeypatch: pytest.MonkeyPatch, sent: list[dict[str, Any]]) -> None:
    """把 asyncssh 换成一个只记录 `conn.run(...)` 关键字参数的替身。"""

    class _FakeConnection:
        async def run(self, command: str, **kwargs: Any) -> Any:
            sent.append({"command": command, **kwargs})
            return SimpleNamespace(exit_status=0, stdout="installed=true\n", stderr="")

        async def __aenter__(self) -> "_FakeConnection":
            return self

        async def __aexit__(self, *exc_info: object) -> bool:
            return False

    class _FakeError(Exception):
        pass

    module = types.ModuleType("asyncssh")
    module.Error = _FakeError  # type: ignore[attr-defined]
    module.connect = lambda address, **kwargs: _FakeConnection()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "asyncssh", module)


def test_run_ssh_forwards_the_node_id_as_process_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sent: list[dict[str, Any]] = []
    _install_fake_asyncssh(monkeypatch, sent)
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("127.0.0.1 ssh-ed25519 AAAA\n", encoding="utf-8")

    outcome = run_async(
        executor.run_ssh(
            address="127.0.0.1",
            known_hosts=str(known_hosts),
            username="xcl",
            password="111111",
            command=executor.step_command("verify_running", "/home/xcl/dfc/c1"),
            env=executor.target_env("node_ssh"),
        )
    )

    assert outcome.returncode == 0
    assert len(sent) == 1
    assert sent[0]["env"] == {executor.NODE_ID_ENV: "node_ssh"}
    assert executor.NODE_ID_ENV not in sent[0]["command"]


def test_run_ssh_without_env_does_not_send_an_empty_mapping(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sent: list[dict[str, Any]] = []
    _install_fake_asyncssh(monkeypatch, sent)
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("127.0.0.1 ssh-ed25519 AAAA\n", encoding="utf-8")

    run_async(
        executor.run_ssh(
            address="127.0.0.1",
            known_hosts=str(known_hosts),
            username="xcl",
            password="111111",
            command=executor.step_command("verify_running"),
        )
    )

    # 一个关键字都不传：接缝上的替身签名只有 (command, check=...) 时也不能炸
    assert "env" not in sent[0]


# ---- 2. 归属记录真的写下节点 id ----------------------------------------


def test_ownership_record_keeps_the_injected_node_id(tmp_path: Path) -> None:
    root = tmp_path / "installed"
    record = _write_ownership(root, node_id="node_recorded")

    on_disk = json.loads((root / "ownership.json").read_text(encoding="utf-8"))
    assert record["node_id"] == "node_recorded"
    assert on_disk["node_id"] == "node_recorded"
    assert on_disk["install_dir"] == str(root)


def test_ownership_record_without_node_id_stays_null(tmp_path: Path) -> None:
    root = tmp_path / "installed"
    _write_ownership(root, node_id=None)

    on_disk = json.loads((root / "ownership.json").read_text(encoding="utf-8"))
    # 这就是 C1 真机链量到的旧行为；用例把它钉住，避免「有没有注入」被悄悄抹平
    assert on_disk["node_id"] is None


# ---- 3. status 自己找安装目录 ------------------------------------------


def test_status_finds_the_install_dir_from_ownership_in_cwd(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    root = tmp_path / "installed"
    _write_ownership(root, node_id="node_status")
    # 默认根指向一个空目录，确保命中的是「当前目录里的 ownership.json」这条线索
    monkeypatch.setattr(servicectl, "default_root", lambda os_name=None: tmp_path / "nowhere")
    monkeypatch.chdir(root)

    cfg = servicectl.build_config(root=None, artifact_dir=None)
    assert cfg.root_source == servicectl.ROOT_SOURCE_DEFAULT
    payload = servicectl.build_status(cfg)

    assert payload["installed"] is True
    assert payload["root"] == str(root)
    assert payload["instance_id"] == _record_instance_id(root)
    assert "reason_code" not in payload
    assert set(payload) == STATUS_KEYS


def test_status_without_any_hint_reports_a_reason_code(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setattr(servicectl, "default_root", lambda os_name=None: tmp_path / "nowhere")
    monkeypatch.chdir(empty)

    payload = servicectl.build_status(servicectl.build_config(root=None, artifact_dir=None))

    assert payload["installed"] is False
    assert payload["reason_code"] == servicectl.REASON_NO_INSTALL_DIR_HINT
    assert payload["root_source"] == servicectl.ROOT_SOURCE_DEFAULT
    # 人读视图也要说清为什么，而不是只印一句「未安装」
    text = servicectl.render_status_text(payload)
    assert "ownership.json" in text


def test_status_fallback_does_not_move_the_lifecycle_root(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    installed = tmp_path / "installed"
    _write_ownership(installed, node_id="node_lifecycle")
    default = tmp_path / "nowhere"
    monkeypatch.setattr(servicectl, "default_root", lambda os_name=None: default)
    monkeypatch.chdir(installed)

    cfg = servicectl.build_config(root=None, artifact_dir=None)

    # 写操作仍然落在默认根上：兜底只服务 status，绝不把 install/uninstall 引到别处
    assert cfg.root == default
    status_root, reason = servicectl.resolve_status_root(cfg)
    assert status_root == installed
    assert reason is None


def test_explicit_root_keeps_the_old_payload_shape(tmp_path: Path) -> None:
    cfg = servicectl.Config(root=tmp_path / "node", os_name="linux", arch="amd64")

    payload = servicectl.build_status(cfg)

    assert cfg.root_source == servicectl.ROOT_SOURCE_ARGUMENT
    assert payload["installed"] is False
    assert set(payload) == STATUS_KEYS


def _record_instance_id(root: Path) -> str:
    return str(json.loads((root / "ownership.json").read_text(encoding="utf-8"))["instance_id"])


# ---- 4. 只领本节点的操作 -----------------------------------------------


class _RecordingConn:
    """只记录 SQL 与参数的连接替身（用于「拿不到归属」这条路径，不该被调用）。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def execute(self, sql: str, params: Any = ()) -> Any:  # pragma: no cover
        self.calls.append((sql, params))
        return SimpleNamespace(fetchone=lambda: _never())


async def _never() -> None:  # pragma: no cover
    return None


def test_claim_requires_a_node_binding(caplog: pytest.LogCaptureFixture) -> None:
    conn = _RecordingConn()
    with caplog.at_level("WARNING", logger=executor.log.name):
        claimed = run_async(executor.claim_next_operation(conn))

    assert claimed is None
    # 一条都不发：没有身份就不该碰任何节点的操作
    assert conn.calls == []
    assert any(executor.NODE_ID_ENV in record.getMessage() for record in caplog.records)


def test_resolve_node_binding_prefers_explicit_then_env_then_ownership(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _write_ownership(tmp_path, node_id="node_from_ownership")
    monkeypatch.setenv("DFC_SERVICECTL_ROOT", str(tmp_path))

    assert executor.resolve_node_binding(executor.ExecutorConfig(node_id="node_explicit")) == (
        "node_explicit"
    )

    monkeypatch.setenv(executor.NODE_ID_ENV, "node_from_env")
    assert executor.resolve_node_binding(executor.ExecutorConfig()) == "node_from_env"

    monkeypatch.delenv(executor.NODE_ID_ENV)
    assert executor.resolve_node_binding(executor.ExecutorConfig()) == "node_from_ownership"

    # 连本机线索也没有：空串（execute_once 会退化成 {"claimed": False}）
    monkeypatch.delenv("DFC_SERVICECTL_ROOT")
    monkeypatch.setattr(servicectl, "default_root", lambda os_name=None: tmp_path / "nowhere")
    assert executor.resolve_node_binding(executor.ExecutorConfig()) == ""


# ---- 5. 真库：跨节点的 awaiting_report 不会被误领 ----------------------

_SEED_ROLE = (
    "INSERT INTO dfc_role (key, name, builtin, created_at) "
    "VALUES (%s, %s, 1, now()) ON CONFLICT (key) DO NOTHING"
)
_SEED_USER = (
    "INSERT INTO dfc_user (id, account, name, role, password_hash, created_at) "
    "VALUES (%s, %s, %s, 'super', %s, now())"
)
_SEED_NODE = (
    "INSERT INTO dfc_node (id, name, ip, status, registered_at, process_quality, "
    "process_quality_reason, install_dir, os, arch, os_username_cipher, os_password_cipher) "
    "VALUES (%s, %s, %s, 'online', now(), 'unknown', 'missing', %s, 'linux', 'amd64', %s, %s)"
)
_SEED_OPERATION = (
    "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by, revision, "
    "created_at, expected_control_revision, safe_to_stop, blocked_reasons, components, "
    "host_identity) VALUES (%s, %s, 'stop', 'awaiting_report', %s, 1, now(), 1, false, "
    "'[]'::jsonb, '[\"worker\"]'::jsonb, %s::jsonb)"
)


def test_claim_only_takes_operations_of_its_own_node(migrated_dsn: str) -> None:
    from dfc.store.pg import Database

    suffix = uuid.uuid4().hex[:8]
    user_id = f"u_task219_{suffix}"
    node_a = f"node_task219_a_{suffix}"
    node_b = f"node_task219_b_{suffix}"
    operation_a = f"op_task219_a_{suffix}"
    operation_b = f"op_task219_b_{suffix}"
    missing_node = f"node_task219_missing_{suffix}"
    identity = json.dumps(
        {
            "ip": "10.0.0.1",
            "os": "linux",
            "arch": "amd64",
            "verified": True,
            "connection": {"port": 22, "address": "10.0.0.1", "transport": "ssh"},
        }
    )

    async def scenario() -> tuple[dict[str, Any] | None, dict[str, Any] | None, Any]:
        db = Database(migrated_dsn, name="dfc-test-lead219", min_size=1, max_size=2)
        await db.open()
        try:
            # dfc_user.role 是指向 dfc_role(key) 的外键，空库里没有角色种子（内置角色由
            # services/auth/bootstrap 播种，单测不走那条路），所以自己补一行。
            # 上一轮遗留的行会撞 uq_node_ip / 主键，先按前缀清掉（只动本用例自己的数据）。
            await db.execute(
                "DELETE FROM dfc_node_operation WHERE node_id LIKE %s", ("node_task219_%",)
            )
            await db.execute("DELETE FROM dfc_node WHERE id LIKE %s", ("node_task219_%",))
            # 全库只允许一个 super 账号（uk_user_one_super，0012_indexes.sql:45）。同一个
            # 测试库里别的用例（如 api_db 引导的 admin）可能已经留下一个，这时复用它，
            # 不再插第二个。
            await db.execute(_SEED_ROLE, ("super", "超级管理员"))
            existing = await db.fetch_one(
                "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1"
            )
            if existing is None:
                await db.execute(
                    _SEED_USER, (user_id, f"task219{suffix}", "任务用例", "x" * 12)
                )
                owner_id = user_id
            else:
                owner_id = str(existing["id"])
            # 两个节点必须用不同 IP（uq_node_ip 是全库唯一，与 deleted_at 无关）。
            for index, node_id in enumerate((node_a, node_b)):
                await db.execute(
                    _SEED_NODE,
                    (
                        node_id,
                        node_id,
                        "10.{}.{}.{}".format(
                            int(suffix[0:2], 16),
                            int(suffix[2:4], 16),
                            (int(suffix[4:6], 16) + index) % 256,
                        ),
                        f"/home/xcl/dfc/{node_id}",
                        "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
                        "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
                    ),
                )
            for operation_id, node_id in ((operation_a, node_a), (operation_b, node_b)):
                await db.execute(
                    _SEED_OPERATION, (operation_id, node_id, owner_id, identity)
                )
            async with db.transaction() as conn:
                own = await executor.claim_next_operation(conn, node_id=node_a)
            async with db.transaction() as conn:
                stranger = await executor.claim_next_operation(conn, node_id=missing_node)
            return own, stranger, await db.fetch_all(
                "SELECT id, node_id FROM dfc_node_operation WHERE id = ANY(%s) ORDER BY id",
                ([operation_a, operation_b],),
            )
        finally:
            await db.close()

    own, stranger, rows = run_async(scenario())

    assert own is not None
    assert own["id"] == operation_a
    assert own["node_id"] == node_a
    # 别的节点还有 awaiting_report，但这不是「我的」，一条都不能领
    assert stranger is None
    # 两次领取都不改状态：领取只锁行，结账由执行器完成
    assert [row["id"] for row in rows] == [operation_a, operation_b]


# ---- 5. 归属提示文件 `<安装目录>/node-id`（执行器投送、工具按 env→文件→记录取值）----


def _write_node_id_file(root: Path, text: str) -> None:
    """按执行器的形态把归属提示文件放到安装目录（0644、纯 id + 单个换行）。"""
    root.mkdir(parents=True, exist_ok=True)
    target = root / servicectl.NODE_ID_FILE_NAME
    target.write_bytes(executor.node_id_file_bytes(text))
    with contextlib.suppress(OSError):
        os.chmod(target, 0o644)


def test_node_id_file_supplies_the_node_id_when_env_is_missing(tmp_path: Path) -> None:
    """`DFC_NODE_ID` 经 sshd 的 AcceptEnv 会被丢掉，这时靠执行器投送的文件兜住。"""
    root = tmp_path / "installed"
    _write_node_id_file(root, "node_from_file")
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    record = servicectl._build_record(cfg, None, _artifact_check(), [])

    assert record["node_id"] == "node_from_file"
    assert record["node_id_source"] == servicectl.NODE_ID_SOURCE_FILE
    assert "node_id_previous" not in record


def test_env_wins_over_the_node_id_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    root = tmp_path / "installed"
    _write_node_id_file(root, "node_from_file")
    monkeypatch.setenv(executor.NODE_ID_ENV, "node_from_env")
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    record = servicectl._build_record(cfg, None, _artifact_check(), [])

    assert record["node_id"] == "node_from_env"
    assert record["node_id_source"] == servicectl.NODE_ID_SOURCE_ENV


def test_no_hint_at_all_leaves_node_id_null(tmp_path: Path) -> None:
    """两条线索都没有：如实记 null + source=none，不猜、不编。"""
    root = tmp_path / "installed"
    root.mkdir(parents=True, exist_ok=True)
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    record = servicectl._build_record(cfg, None, _artifact_check(), [])

    assert record["node_id"] is None
    assert record["node_id_source"] == servicectl.NODE_ID_SOURCE_NONE
    # status 的键集在显式给根时不受影响
    payload = servicectl.build_status(cfg)
    assert set(payload) == STATUS_KEYS


def test_node_id_file_overrides_the_previous_record(tmp_path: Path) -> None:
    """文件与既有记录不同 → 以文件为准，旧值留成 node_id_previous（不静默覆盖）。"""
    root = tmp_path / "installed"
    previous = _write_ownership(root, node_id="node_old")
    _write_node_id_file(root, "node_new")
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    record = servicectl._build_record(cfg, previous, _artifact_check(), [])

    assert record["node_id"] == "node_new"
    assert record["node_id_source"] == servicectl.NODE_ID_SOURCE_FILE
    assert record["node_id_previous"] == "node_old"


def test_invalid_node_id_file_is_not_adopted(tmp_path: Path) -> None:
    """内容不像节点 id 时不采用，并在 status 里带 reason_code（不静默当没有）。"""
    root = tmp_path / "installed"
    previous = _write_ownership(root, node_id="node_kept")
    (root / servicectl.NODE_ID_FILE_NAME).write_text("not a node id!", encoding="utf-8")
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    record = servicectl._build_record(cfg, previous, _artifact_check(), [])

    assert record["node_id"] == "node_kept"
    assert record["node_id_source"] == servicectl.NODE_ID_SOURCE_EXISTING

    # 只放了坏的 node-id、没有安装记录的目录：installed=false，且原因写明白
    bare = tmp_path / "bare"
    bare.mkdir()
    (bare / servicectl.NODE_ID_FILE_NAME).write_text("not a node id!", encoding="utf-8")
    bare_cfg = servicectl.Config(root=bare, os_name="linux", arch="amd64")
    payload = servicectl.build_status(bare_cfg)

    assert payload["installed"] is False
    assert payload["reason_code"] == servicectl.REASON_INVALID_NODE_ID_FILE
    assert servicectl.NODE_ID_FILE_NAME in servicectl.render_status_text(payload)


def test_deposit_tool_publishes_the_node_id_file(tmp_path: Path) -> None:
    """投送 `dfc-servicectl` 的同一条通路顺带写归属提示文件：内容纯 id + 换行。"""
    root = str(tmp_path)
    target = {
        "address": "127.0.0.1",
        "os": "windows",
        "arch": "amd64",
        "transport": "ssh",
        "local": True,
    }

    asyncio.run(
        executor.deposit_tool(
            operation={"kind": "install", "install_dir": root},
            node_row={"id": "node_deposited"},
            target=target,
            executor_config=executor.ExecutorConfig(),
            username="",
            password="",
        )
    )

    path = Path(executor.node_id_file_path(root, windows=True))
    assert path.read_bytes() == b"node_deposited\n"
    if os.name != "nt":
        assert stat.S_IMODE(path.stat().st_mode) == 0o644
