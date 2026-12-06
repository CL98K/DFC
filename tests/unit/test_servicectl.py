"""dfc-servicectl 的纯单元测试。

覆盖判据（task-21 / 架构 §7.3.1 / 接口契约 §9.13.1）：

1. 闭集九条固定动词（本版无 ``upgrade``），未知动词与多余参数一律退出码 2；
2. ``artifact verify`` 以 ``SHA256SUMS`` 为准，任何摘要不符 / 清单缺条目 / 缺本机制品都是退出码 4；
3. ``install`` 只落程序、配置、服务定义与归属记录，**不启动、不注册**，重复执行幂等且保留已改过的 nats.conf；
4. 安装目录参数位 ``--install-dir`` 与 ``--root`` 等价（D-143），两个不同值或缺值一律退出码 2；
5. ``uninstall --keep-data`` 只删登记过的程序与服务定义，conf / data（含 NATS store）保留，不递归删目录；
6. 判活口径是 ``<root>/run/<component>.lock`` 的独占锁，端口与 PID 文件存在都不算数；
7. 停机顺序 nats → worker → report，超时与「锁被占但没有可核实进程号」都退出码 5；
8. ``autostart disable`` 幂等、按平台分别走 systemctl / sc，且只读判定已被停用的就跳过；
9. ``status --json`` 字段齐全、可解析，未安装时语义为 false / null；
10. 客户可见文案不出现协议词汇（docs/impl/handler-conventions.md §5）。

这里**不碰系统目录、不注册系统服务、不真的停本机进程**：全部在一个 ``tmp_path``
假安装根里跑，平台命令与终止信号都是注入的假实现（``runner`` / ``terminator``）。

验证边界：Windows 服务注册与 ``sc`` 的真实行为、真实 nats-server 的启动与退出、
真实进程的终止、以及两个固定路径（``/opt/dfc/bin/dfc-servicectl``、
``C:\\Program Files\\DFC\\dfc-servicectl.exe``）上的可执行性都**没有在真机验证过**，
所以下面没有任何「真的把服务拉起来了」「真的把进程停掉了」的断言。
"""

from __future__ import annotations

import hashlib
import io
import json
import shutil
import tarfile
import zipfile
from pathlib import Path

import pytest

from dfc.cli import servicectl
from dfc.services.node import executor


# --------------------------------------------------------------------------- #
# 夹具：假制品树 + 假安装根
# --------------------------------------------------------------------------- #

REPO_ROOT = Path(servicectl.__file__).resolve().parents[2]

PROGRAM_PAYLOAD = b"MZ fake nats-server\n"
PROGRAM_PAYLOAD_POSIX = b"#!/bin/sh\necho fake nats-server\n"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _make_artifact_tree(tmp_path: Path, os_name: str = "linux", arch: str = "amd64") -> Path:
    """造一份 <tmp>/deploy/nats/{dist,SHA256SUMS,conf} 假制品树，返回 dist 目录。"""
    nats_root = tmp_path / "deploy" / "nats"
    dist = nats_root / "dist"
    conf_dir = nats_root / "conf"
    dist.mkdir(parents=True)
    conf_dir.mkdir(parents=True)

    name = servicectl.expected_asset(os_name, arch)
    asset = dist / name
    payload = PROGRAM_PAYLOAD if os_name == "windows" else PROGRAM_PAYLOAD_POSIX
    if name.endswith(".zip"):
        with zipfile.ZipFile(asset, "w") as archive:
            archive.writestr(f"nats-server-v9.9.9-{os_name}-{arch}/nats-server.exe", payload)
    else:
        info = tarfile.TarInfo(f"nats-server-v9.9.9-{os_name}-{arch}/nats-server")
        info.size = len(payload)
        info.mode = 0o755
        with tarfile.open(asset, "w:gz") as archive:
            archive.addfile(info, io.BytesIO(payload))

    # 源包必须带这两个薄启动器：契约 §9.13.1 要求源包包含 dfc_worker.py / dfc_report.py，
    # 安装入口负责把它们落成 <root>/py/*.py 与 <root>/bin/dfc-worker|dfc-report。
    for bundled in servicectl.BUNDLE_SOURCES.values():
        (nats_root / bundled).write_text(
            "# 假源包里的薄启动器\n", encoding="utf-8"
        )
    # §5.3-12/§5.3-21：意图预算模块也随源包下发（真实那份，install 要拿它落账）。
    shutil.copyfile(
        REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py",
        nats_root / servicectl.BUDGET_SOURCE,
    )

    (nats_root / "SHA256SUMS").write_text(f"{_sha256(asset.read_bytes())}  {name}\n", encoding="utf-8")

    template = REPO_ROOT / "deploy" / "nats" / "conf" / (
        "nats-windows.conf" if os_name == "windows" else "nats-linux.conf"
    )
    (conf_dir / template.name).write_text(template.read_text(encoding="utf-8"), encoding="utf-8")
    return dist


def _config(tmp_path: Path, *, os_name: str = "linux", arch: str = "amd64", with_artifacts: bool = True):
    dist = _make_artifact_tree(tmp_path, os_name, arch) if with_artifacts else None
    return servicectl.Config(
        root=tmp_path / "node",
        os_name=os_name,
        arch=arch,
        artifact_dir=dist,
    )


def _write_ownership(root: Path, **overrides) -> dict:
    root.mkdir(parents=True, exist_ok=True)
    record = {
        "tool": servicectl.TOOL_NAME,
        "record_format": 1,
        "install_dir": str(root),
        "instance_id": "0123456789abcdef0123456789abcdef",
        "removable_programs": [],
        "service_definitions": [],
        "protected_contents": ["conf", "data"],
    }
    record.update(overrides)
    servicectl.ownership_path(root).write_text(
        json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return record


def _hold_lock(root: Path, component: str, pid: int | None = 4242):
    """占住 <root>/run/<component>.lock，模拟「真有进程在跑」。返回需 release 的锁。"""
    run = root / "run"
    run.mkdir(parents=True, exist_ok=True)
    lock_path = run / f"{component}.lock"
    lock_path.write_text("" if pid is None else f"{pid}\n", encoding="utf-8")
    lock = servicectl.acquire_lock(lock_path)
    assert lock is not None, "测试自身应当能拿到刚造出来的锁"
    return lock


class FakeRunner:
    """假的平台命令执行器：记录 argv，按脚本返回结果，绝不真的调用 sc / systemctl。"""

    def __init__(self, results):
        self.results = list(results)
        self.calls: list[list[str]] = []

    def __call__(self, argv, *, timeout=servicectl.DEFAULT_COMMAND_TIMEOUT):
        self.calls.append([str(item) for item in argv])
        if not self.results:
            return servicectl.CommandResult(0, "", "")
        return self.results.pop(0)


@pytest.fixture
def posix_which(monkeypatch):
    """让 shutil.which 认为 systemctl / sc 存在，避免测试依赖宿主真装了什么。"""
    import types

    monkeypatch.setattr(
        servicectl,
        "shutil",
        types.SimpleNamespace(which=lambda name: f"/fake/bin/{name}"),
    )


@pytest.fixture
def forbid_platform_commands(monkeypatch):
    """任何对平台命令的调用都直接让测试失败：install/uninstall 不许执行外部命令。"""

    def explode(argv, **kwargs):
        raise AssertionError(f"不应调用平台命令：{argv}")

    monkeypatch.setattr(servicectl, "_run_command", explode)


# --------------------------------------------------------------------------- #
# 1. 闭集：十二条动词，一个不多一个不少（start <组件> 是 recover 的固定拉起入口）
# --------------------------------------------------------------------------- #


def test_closed_set_is_exactly_twelve_verbs_without_upgrade():
    # 本版已取消 upgrade（接口契约 §9.13.1）；start <组件> 是 recover 的固定拉起入口（§9.13.3）
    assert len(servicectl.PLATFORM_VERBS) == 12
    assert len(set(servicectl.PLATFORM_VERBS)) == 12
    assert "upgrade" not in servicectl.PLATFORM_VERBS
    assert "upgrade" not in servicectl._PLATFORM_VERB_SET


def test_closed_set_covers_every_executor_step_verb():
    """执行器发出的每条固定命令都必须是工具认的动词（执行器不许发明工具执行不了的动作）。

    反方向不成立也不要求成立：工具多认一条裸 ``stop``（人工/整体停机用），执行器按步骤
    只发具体的 ``stop nats`` / ``stop worker`` / ``stop report``，所以工具的闭集是执行器
    值域的超集，多出来的恰好就是 ``stop`` 这一条。
    """
    assert set(executor.STEP_VERB.values()) <= set(servicectl.PLATFORM_VERBS)
    assert set(servicectl.PLATFORM_VERBS) - set(executor.STEP_VERB.values()) == {"stop"}


def test_fixed_commands_only_differ_by_tool_path():
    expected = {
        "status --json",
        "artifact verify",
        "install",
        "stop",
        "autostart disable",
        "stop nats",
        "stop worker",
        "stop report",
        "start nats",
        "start worker",
        "start report",
        "uninstall --keep-data",
    }
    assert set(servicectl.PLATFORM_VERBS) == expected


@pytest.mark.parametrize("verb", servicectl.PLATFORM_VERBS)
def test_parse_cli_accepts_each_fixed_verb(verb):
    parsed = servicectl.parse_cli(verb.split())
    assert parsed.verb == verb


def test_parse_cli_accepts_globals_around_the_verb(tmp_path):
    parsed = servicectl.parse_cli(["--root", str(tmp_path), "install", "--artifact-dir", str(tmp_path)])
    assert parsed.verb == "install"
    assert parsed.root == str(tmp_path)
    assert parsed.artifact_dir == str(tmp_path)


def test_parse_cli_accepts_inline_equals_form(tmp_path):
    parsed = servicectl.parse_cli([f"--root={tmp_path}", "status", "--json"])
    assert parsed.verb == "status --json"
    assert parsed.root == str(tmp_path)
    assert parsed.as_json is True


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["bogus"],
        ["install", "extra"],
        ["stop", "nats", "extra"],
        ["stop", "bogus"],
        ["uninstall"],  # 缺 --keep-data
        ["uninstall", "--force"],
        ["status"],  # 裸 status 不在闭集里
        ["install", "--json"],  # 只有 status 接受 --json
        ["--json"],
        ["--root"],
        ["--install-dir"],
        ["--install-dir", "/data/dfc/node", "--root", "/srv/dfc/node", "install"],
        ["update"],
        ["upgrade"],  # 本版已取消升级动作
    ],
)
def test_parse_cli_rejects_anything_outside_the_closed_set(argv):
    with pytest.raises(servicectl.UsageError):
        servicectl.parse_cli(argv)


@pytest.mark.parametrize("argv", [["bogus"], ["install", "extra"], ["install", "--json"], []])
def test_main_usage_errors_exit_2_and_print_usage(argv, capsys):
    assert servicectl.main(argv) == 2
    captured = capsys.readouterr()
    assert "用法" in captured.err
    assert "错误" in captured.err


def test_main_help_exits_0_and_lists_all_closed_set_verbs(capsys):
    assert servicectl.main(["--help"]) == 0
    out = capsys.readouterr().out
    for verb in servicectl.PLATFORM_VERBS:
        assert f"dfc-servicectl {verb}" in out


def test_default_root_is_fixed_per_platform():
    def _slashed(path) -> str:
        return str(path).replace("\\", "/")

    assert _slashed(servicectl.default_root("windows")) == "C:/Program Files/DFC/node"
    assert _slashed(servicectl.default_root("linux")) == "/opt/dfc/node"


def test_root_precedence_explicit_then_env_then_default(tmp_path, monkeypatch):
    monkeypatch.setenv("DFC_SERVICECTL_ROOT", str(tmp_path / "from-env"))
    assert servicectl.resolve_root(str(tmp_path / "explicit")) == (tmp_path / "explicit").absolute()
    assert servicectl.resolve_root(None) == (tmp_path / "from-env").absolute()
    monkeypatch.delenv("DFC_SERVICECTL_ROOT")
    assert servicectl.resolve_root(None) == servicectl.default_root()


def test_bad_stop_timeout_env_is_usage_error(monkeypatch):
    monkeypatch.setenv("DFC_SERVICECTL_STOP_TIMEOUT", "not-a-number")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.build_config(root=None, artifact_dir=None)
    assert excinfo.value.code == servicectl.EXIT_USAGE


# --------------------------------------------------------------------------- #
# 2. artifact verify：摘要为唯一依据
# --------------------------------------------------------------------------- #


def test_artifact_verify_reports_ok(tmp_path, capsys):
    cfg = _config(tmp_path)
    assert servicectl.cmd_artifact_verify(cfg) == servicectl.EXIT_OK
    out = capsys.readouterr().out
    assert "校验结果：通过" in out
    assert servicectl.expected_asset("linux", "amd64") in out


def test_artifact_verify_tampered_asset_exits_4(tmp_path):
    cfg = _config(tmp_path)
    asset = cfg.artifact_dir / servicectl.expected_asset("linux", "amd64")
    asset.write_bytes(asset.read_bytes() + b"tampered")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_artifact_verify(cfg)
    assert excinfo.value.code == servicectl.EXIT_ARTIFACT
    assert "摘要不匹配" in excinfo.value.message


def test_artifact_verify_missing_sums_exits_4(tmp_path):
    cfg = _config(tmp_path)
    (cfg.artifact_dir.parent / "SHA256SUMS").unlink()
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_artifact_verify(cfg)
    assert excinfo.value.code == servicectl.EXIT_ARTIFACT
    assert "缺少校验清单" in excinfo.value.message


def test_artifact_verify_unlisted_file_exits_4(tmp_path):
    cfg = _config(tmp_path)
    (cfg.artifact_dir / "nats-server-v2.12.14-linux-arm64.tar.gz").write_bytes(b"not in sums")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_artifact_verify(cfg)
    assert excinfo.value.code == servicectl.EXIT_ARTIFACT
    assert "没有摘要" in excinfo.value.message


def test_artifact_verify_missing_platform_asset_exits_4(tmp_path):
    cfg = _config(tmp_path, os_name="linux", arch="amd64")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.verify_artifacts(cfg.artifact_dir, "windows", "amd64")
    assert excinfo.value.code == servicectl.EXIT_ARTIFACT
    assert "缺少本机所需制品" in excinfo.value.message


def test_artifact_verify_missing_directory_exits_4(tmp_path):
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.verify_artifacts(tmp_path / "nowhere", "linux", "amd64")
    assert excinfo.value.code == servicectl.EXIT_ARTIFACT
    assert "制品目录不存在" in excinfo.value.message


def test_main_artifact_verify_returns_4_on_tamper(tmp_path, capsys):
    cfg = _config(tmp_path)
    asset = cfg.artifact_dir / servicectl.expected_asset("linux", "amd64")
    asset.write_bytes(b"broken")
    code = servicectl.main(
        ["--root", str(cfg.root), "--artifact-dir", str(cfg.artifact_dir), "artifact", "verify"]
    )
    assert code == servicectl.EXIT_ARTIFACT
    assert "失败" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# 3. install：只落文件、幂等、保留配置
# --------------------------------------------------------------------------- #


def test_install_writes_layout_without_registration_when_entries_missing(
    tmp_path, capsys, forbid_platform_commands
):
    # §5.3-21：install = 注册+持久启用+启动，但随包固定入口缺失时 fail closed 不注册
    # （造出来的假源包没有入口，正好命中这条路径）；不论哪条路径都不许起进程。
    cfg = _config(tmp_path)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK

    root = cfg.root
    program = root / "bin" / "nats-server"
    assert program.is_file()
    assert program.read_bytes() == PROGRAM_PAYLOAD_POSIX

    conf = (root / "conf" / "nats.conf").read_text(encoding="utf-8")
    assert f'store_dir: "{root.as_posix()}/data"' in conf

    for name in servicectl.SERVICE_FILES["linux"]:
        assert (root / "services" / name).is_file()

    record = servicectl.load_ownership(root)
    assert record is not None
    assert record["install_dir"] == str(root)
    assert record["artifact"]["version"] == servicectl.NATS_VERSION
    assert record["removable_programs"] == [
        "bin/nats-server",
        "py/dfc_worker.py",
        "bin/dfc-worker",
        "py/dfc_report.py",
        "bin/dfc-report",
        "py/dfc_budget.py",
    ]
    assert record["protected_contents"] == ["conf", "data"]
    assert len(record["instance_id"]) == 32
    assert record["record_format"] == 1
    # 归属记录不许写进秘密
    raw = servicectl.ownership_path(root).read_text(encoding="utf-8").lower()
    for secret in ("token", "password", "secret", "private"):
        assert secret not in raw

    # 默认不启动：没有运行锁，也没有任何进程被登记
    assert list((root / "run").glob("*.lock")) == []
    out = capsys.readouterr().out
    # 入口缺失 ⇒ 不注册（否则留下一个起不来的服务），且明确说是哪几个入口
    assert "服务注册：未注册（固定入口缺失：" in out


def test_install_windows_layout_and_definitions(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path, os_name="windows")
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    root = cfg.root
    assert (root / "bin" / "nats-server.exe").read_bytes() == PROGRAM_PAYLOAD
    conf = (root / "conf" / "nats.conf").read_text(encoding="utf-8")
    escaped = str(root / "data").replace("\\", "\\\\")
    assert f'store_dir: "{escaped}"' in conf
    for name in servicectl.SERVICE_FILES["windows"]:
        assert (root / "services" / name).is_file()
    xml = (root / "services" / "dfc-nats.xml").read_text(encoding="utf-8")
    assert "<startmode>Manual</startmode>" in xml
    assert "nats-server.exe" in xml


def test_install_is_idempotent_and_keeps_existing_conf(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    conf = cfg.root / "conf" / "nats.conf"
    conf.write_text('server_name: "node-42"\nstore_dir: "/data/x"\n', encoding="utf-8")

    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    assert conf.read_text(encoding="utf-8") == 'server_name: "node-42"\nstore_dir: "/data/x"\n'
    assert "已存在，保持不变" in capsys.readouterr().out
    record = servicectl.load_ownership(cfg.root)
    assert record is not None


def test_two_installs_keep_the_same_instance_id(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    first = servicectl.load_ownership(cfg.root)["instance_id"]
    servicectl.cmd_install(cfg)
    assert servicectl.load_ownership(cfg.root)["instance_id"] == first


def test_install_refuses_record_pointing_elsewhere(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    _write_ownership(cfg.root, install_dir=str(tmp_path / "other-node"))
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_install(cfg)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "另一个安装目录" in excinfo.value.message


def test_install_refuses_when_component_running(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    lock = _hold_lock(cfg.root, "worker")
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.cmd_install(cfg)
    finally:
        lock.release()
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "仍在运行" in excinfo.value.message


def test_install_without_conf_template_fails_loudly(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    (cfg.artifact_dir.parent / "conf" / "nats-linux.conf").unlink()
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_install(cfg)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "缺少配置模板" in excinfo.value.message


#: 源包原包在中转目录里的子目录名（与 `executor.SOURCE_BUNDLE_DIR` 同名）。
def _add_source_bundle(dist: Path, members: dict[str, bytes], *, os_name="linux", arch="amd64") -> Path:
    """在 ``<nats_root>/node-source/<artifact>`` 放一份只含给定成员的源包原包。"""
    directory = dist.parent / servicectl.SOURCE_BUNDLE_DIR
    directory.mkdir(parents=True, exist_ok=True)
    archive_path = directory / f"dfc-node-source-{os_name}-{arch}.tar.gz"
    with tarfile.open(archive_path, "w:gz") as archive:
        for name, payload in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
    return archive_path


def test_install_reads_conf_from_source_bundle(tmp_path, forbid_platform_commands):
    """中转目录只摊平少数成员：`conf/` 在源包原包里，install 必须从包里取到。

    依据 `executor.bundle_members`：目标机的中转目录里只有 `SHA256SUMS`、`dist/<asset>`
    与两个启动器，`conf/nats-*.conf` 不会被摊平；早期实现因此让净机 install 卡在
    「缺少配置模板」（退出码 5）。源包是契约 §9.6 的制品真相，所以回原包取。
    """
    cfg = _config(tmp_path)
    conf_dir = cfg.artifact_dir.parent / "conf"
    (conf_dir / "nats-linux.conf").unlink()
    conf_dir.rmdir()
    template = (
        REPO_ROOT / "deploy" / "nats" / "conf" / "nats-linux.conf"
    ).read_bytes()
    _add_source_bundle(cfg.artifact_dir, {"conf/nats-linux.conf": template})

    servicectl.cmd_install(cfg)

    written = (cfg.root / "conf" / "nats.conf").read_text(encoding="utf-8")
    store_lines = [line for line in written.splitlines() if "store_dir" in line]
    assert len(store_lines) == 1
    # store_dir 被指到本安装的 <root>/data（路径按平台规范化，只认结尾），模板其余原样。
    assert store_lines[0].rstrip().endswith('data"')
    assert "/var/lib/dfc/nats" not in written
    assert "server_name" in written


def test_install_reports_missing_conf_when_bundle_lacks_it(tmp_path, forbid_platform_commands):
    """源包里也没有 conf 模板时仍然报缺，不自己编一份 NATS 配置。"""
    cfg = _config(tmp_path)
    conf_dir = cfg.artifact_dir.parent / "conf"
    (conf_dir / "nats-linux.conf").unlink()
    conf_dir.rmdir()
    _add_source_bundle(cfg.artifact_dir, {"dfc_worker.py": b"# worker\n"})

    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_install(cfg)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "缺少配置模板" in excinfo.value.message


def test_install_reads_component_entry_from_source_bundle(tmp_path, forbid_platform_commands):
    """摊平目录里没有启动器时同样回源包取，保证「包里有的就能装上」。"""
    cfg = _config(tmp_path)
    worker = cfg.artifact_dir.parent / "dfc_worker.py"
    payload = "# 源包里的 worker 本体\n".encode("utf-8")
    worker.unlink()
    _add_source_bundle(
        cfg.artifact_dir,
        {
            "dfc_worker.py": payload,
            "conf/nats-linux.conf": (
                REPO_ROOT / "deploy" / "nats" / "conf" / "nats-linux.conf"
            ).read_bytes(),
        },
    )

    servicectl.cmd_install(cfg)

    assert (cfg.root / "py" / "dfc_worker.py").read_bytes() == payload
    assert (cfg.root / "bin" / "dfc-worker").is_file()


# --------------------------------------------------------------------------- #
# 4. 安装目录参数位（D-143）：--install-dir 与 --root 等价
# --------------------------------------------------------------------------- #


def test_install_dir_and_root_are_the_same_option(tmp_path):
    via_flag = servicectl.parse_cli(["--install-dir", str(tmp_path), "install"])
    via_root = servicectl.parse_cli(["--root", str(tmp_path), "install"])
    assert via_flag.root == via_root.root == str(tmp_path)
    assert via_flag.verb == via_root.verb == "install"


def test_install_dir_accepts_inline_equals_form():
    parsed = servicectl.parse_cli(["--install-dir=/data/dfc/node", "uninstall", "--keep-data"])
    assert parsed.root == "/data/dfc/node"
    assert parsed.verb == "uninstall --keep-data"


def test_install_dir_does_not_widen_the_closed_set():
    """参数位只搬目录，不会让动词闭集变宽：多余词元照样退出码 2。"""
    with pytest.raises(servicectl.UsageError):
        servicectl.parse_cli(["--install-dir", "/data/dfc/node", "install", "--force"])
    with pytest.raises(servicectl.UsageError):
        servicectl.parse_cli(["--install-dir", "/data/dfc/node", "upgrade"])


def test_build_config_honours_the_install_dir_parameter(tmp_path, monkeypatch):
    """平台调用形状（工具路径 + 动词 + 目录）必须真的把目录带进配置，而不是悄悄用默认根。"""
    monkeypatch.setenv("DFC_SERVICECTL_ROOT", str(tmp_path / "from-env"))
    parsed = servicectl.parse_cli(["--install-dir", str(tmp_path / "registered"), "install"])
    cfg = servicectl.build_config(root=parsed.root, artifact_dir=parsed.artifact_dir)
    assert cfg.root == (tmp_path / "registered").absolute()
    assert str(cfg.root) != str((tmp_path / "from-env").absolute())


def test_main_reports_missing_install_dir_value(tmp_path, capsys):
    assert servicectl.main(["--install-dir"]) == servicectl.EXIT_USAGE
    assert "需要一个目录参数" in capsys.readouterr().err


# --------------------------------------------------------------------------- #
# 5. uninstall --keep-data
# --------------------------------------------------------------------------- #


def test_uninstall_keep_data_removes_programs_and_keeps_data(
    tmp_path, capsys, forbid_platform_commands
):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    root = cfg.root
    conf = root / "conf" / "nats.conf"
    conf_text = conf.read_text(encoding="utf-8")
    store = root / "data" / "jetstream" / "meta.inf"
    store.parent.mkdir(parents=True, exist_ok=True)
    store.write_bytes(b"meta")
    nested = root / "data" / "jetstream" / "streams" / "orders" / "1.blk"
    nested.parent.mkdir(parents=True, exist_ok=True)
    nested.write_bytes(b"blk")

    assert servicectl.cmd_uninstall(cfg) == servicectl.EXIT_OK

    assert not (root / "bin" / "nats-server").exists()
    for name in servicectl.SERVICE_FILES["linux"]:
        assert not (root / "services" / name).exists()
    assert not servicectl.ownership_path(root).exists()
    # 保留：conf 与 data（含 NATS store），且不做递归清理
    assert conf.read_text(encoding="utf-8") == conf_text
    assert store.read_bytes() == b"meta"
    assert nested.read_bytes() == b"blk"
    assert (root / "data").is_dir()
    out = capsys.readouterr().out
    assert "保留数据模式" in out
    assert "不做递归" not in out


def test_uninstall_does_not_touch_unlisted_files(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    log = cfg.root / "logs" / "nats.log"
    log.write_text("keep me", encoding="utf-8")
    keep = cfg.root / "data" / "note.txt"
    keep.write_text("keep me too", encoding="utf-8")

    servicectl.cmd_uninstall(cfg)

    assert log.read_text(encoding="utf-8") == "keep me"
    assert keep.read_text(encoding="utf-8") == "keep me too"


def test_uninstall_without_record_exits_3(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(cfg)
    assert excinfo.value.code == servicectl.EXIT_NOT_INSTALLED


def test_uninstall_refuses_while_running(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    lock = _hold_lock(cfg.root, "report")
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.cmd_uninstall(cfg)
    finally:
        lock.release()
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "仍在运行" in excinfo.value.message
    assert (cfg.root / "bin" / "nats-server").is_file()


def test_uninstall_rejects_path_outside_root(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    outside = tmp_path / "escape.exe"
    outside.write_bytes(b"do not delete")
    _write_ownership(cfg.root, removable_programs=["../escape.exe"])
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(cfg)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "不在安装目录内" in excinfo.value.message
    assert outside.read_bytes() == b"do not delete"


def test_uninstall_refuses_directory_entries(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path)
    _write_ownership(cfg.root, removable_programs=["bin"])
    (cfg.root / "bin").mkdir(parents=True)
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_uninstall(cfg)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "目录" in excinfo.value.message
    assert (cfg.root / "bin").is_dir()


# --------------------------------------------------------------------------- #
# 6. 判活：只看 <root>/run/<component>.lock 的独占锁
# --------------------------------------------------------------------------- #


def test_probe_ignores_program_and_pid_file_without_lock(tmp_path):
    root = tmp_path / "node"
    (root / "bin").mkdir(parents=True)
    (root / "bin" / "nats-server").write_bytes(b"x")
    (root / "run").mkdir(parents=True)
    (root / "run" / "nats.pid").write_text("999999\n", encoding="utf-8")

    state = servicectl.probe_component(root, "nats", "linux")
    assert state.program_present is True
    assert state.lock_held is False
    assert state.pid is None


def test_probe_sees_held_lock_and_reads_pid(tmp_path):
    root = tmp_path / "node"
    lock = _hold_lock(root, "worker", pid=1234567)
    try:
        state = servicectl.probe_component(root, "worker", "linux")
    finally:
        lock.release()
    assert state.lock_held is True
    assert state.pid == 1234567


def test_probe_on_free_lock_file_reports_not_running(tmp_path):
    root = tmp_path / "node"
    lock = _hold_lock(root, "nats")
    lock.release()
    assert servicectl.probe_component(root, "nats", "linux").lock_held is False


# --------------------------------------------------------------------------- #
# 7. stop：顺序、超时、无进程号
# --------------------------------------------------------------------------- #


def test_stop_components_follow_nats_worker_report(tmp_path, monkeypatch):
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    calls: list[str] = []

    def fake_stop(root, component, **kwargs):
        calls.append(component)
        return "not_running"

    monkeypatch.setattr(servicectl, "stop_component", fake_stop)
    assert servicectl.cmd_stop(cfg) == servicectl.EXIT_OK
    assert calls == ["nats", "worker", "report"]


def test_stop_single_component_only_touches_that_one(tmp_path, monkeypatch):
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    calls: list[str] = []

    def fake_stop(root, component, **kwargs):
        calls.append(component)
        return "not_running"

    monkeypatch.setattr(servicectl, "stop_component", fake_stop)
    assert servicectl.cmd_stop(cfg, "report") == servicectl.EXIT_OK
    assert calls == ["report"]


def test_stop_on_clean_root_exits_3(tmp_path, capsys):
    cfg = _config(tmp_path, with_artifacts=False)
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_stop(cfg)
    assert excinfo.value.code == servicectl.EXIT_NOT_INSTALLED
    assert "没有安装记录" in excinfo.value.message


def test_stop_component_confirms_exit_by_lock_release(tmp_path):
    root = tmp_path / "node"
    lock = _hold_lock(root, "nats", pid=4242)
    terminated: list[int] = []

    def terminator(pid):
        terminated.append(pid)
        lock.release()

    outcome = servicectl.stop_component(
        root, "nats", os_name="linux", timeout=5.0, terminator=terminator, sleep=lambda _s: None
    )
    assert outcome == "stopped"
    assert terminated == [4242]
    assert servicectl.probe_component(root, "nats", "linux").lock_held is False


def test_stop_component_times_out_with_actionable_message(tmp_path):
    root = tmp_path / "node"
    lock = _hold_lock(root, "worker", pid=4243)
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.stop_component(
                root,
                "worker",
                os_name="linux",
                timeout=0.0,
                terminator=lambda pid: None,
                sleep=lambda _s: None,
            )
    finally:
        lock.release()
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "无法确认已退出" in excinfo.value.message


def test_stop_component_refuses_unknown_pid(tmp_path):
    root = tmp_path / "node"
    lock = _hold_lock(root, "report", pid=None)
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.stop_component(
                root,
                "report",
                os_name="linux",
                timeout=1.0,
                terminator=lambda pid: pytest.fail("不应发送停止信号"),
                sleep=lambda _s: None,
            )
    finally:
        lock.release()
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "没有可核实的进程号" in excinfo.value.message


def test_stop_component_not_running_sends_no_signal(tmp_path):
    root = tmp_path / "node"
    (root / "run").mkdir(parents=True, exist_ok=True)
    outcome = servicectl.stop_component(
        root,
        "nats",
        os_name="linux",
        timeout=1.0,
        terminator=lambda pid: pytest.fail("不应发送停止信号"),
        sleep=lambda _s: None,
    )
    assert outcome == "not_running"


def test_stop_never_terminates_itself_or_pid_one():
    with pytest.raises(servicectl.Failure):
        servicectl._default_terminate(1)
    with pytest.raises(servicectl.Failure):
        servicectl._default_terminate(__import__("os").getpid())


def test_stop_components_reports_what_already_stopped(tmp_path):
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    calls: list[str] = []

    def flaky_stop(root, component, **kwargs):
        calls.append(component)
        if component == "worker":
            raise servicectl.Failure(servicectl.EXIT_FAILED, "worker 收不到退出确认")
        return "stopped"

    import types

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(servicectl, "stop_component", flaky_stop)
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.cmd_stop(cfg)
    finally:
        monkeypatch.undo()
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "本次已停止：nats" in excinfo.value.message
    assert calls == ["nats", "worker"]


# --------------------------------------------------------------------------- #
# 8. autostart disable：按平台、幂等
# --------------------------------------------------------------------------- #


def test_autostart_disable_without_definitions_is_a_noop(tmp_path, capsys):
    cfg = _config(tmp_path, with_artifacts=False)
    assert servicectl.cmd_autostart_disable(cfg) == servicectl.EXIT_OK
    assert "无需处理" in capsys.readouterr().out


def test_autostart_disable_linux_skips_already_disabled(tmp_path, posix_which):
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    runner = FakeRunner([servicectl.CommandResult(1, "disabled", "") for _ in range(3)])
    result = servicectl.autostart_disable(cfg.root, "linux", runner=runner, has_definitions=True)
    assert result["handled"] == []
    assert result["skipped"] == ["dfc-nats", "dfc-worker", "dfc-report"]
    assert all(call[1] == "is-enabled" for call in runner.calls)


def test_autostart_disable_linux_disables_enabled_unit(tmp_path, posix_which):
    cfg = _config(tmp_path, with_artifacts=False)
    runner = FakeRunner(
        [
            servicectl.CommandResult(0, "enabled", ""),
            servicectl.CommandResult(0, "", ""),
            servicectl.CommandResult(0, "disabled", ""),
            servicectl.CommandResult(0, "not-found", ""),
        ]
    )
    result = servicectl.autostart_disable(cfg.root, "linux", runner=runner, has_definitions=True)
    assert result["handled"] == ["dfc-nats"]
    assert result["skipped"] == ["dfc-worker", "dfc-report"]
    assert ["/fake/bin/systemctl", "disable", "dfc-nats"] in runner.calls


def test_autostart_disable_linux_reports_failure(tmp_path, posix_which):
    cfg = _config(tmp_path, with_artifacts=False)
    runner = FakeRunner(
        [
            servicectl.CommandResult(0, "enabled", ""),
            servicectl.CommandResult(1, "", "permission denied"),
        ]
    )
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.autostart_disable(cfg.root, "linux", runner=runner, has_definitions=True)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "管理员" in excinfo.value.message


def test_autostart_disable_windows_uses_sc(tmp_path, posix_which):
    cfg = _config(tmp_path, with_artifacts=False)
    runner = FakeRunner(
        [
            servicectl.CommandResult(0, "SERVICE_NAME: dfc-nats", ""),
            servicectl.CommandResult(0, "", ""),
            servicectl.CommandResult(0, "", ""),
            servicectl.CommandResult(1060, "", "does not exist"),
            servicectl.CommandResult(1060, "", "does not exist"),
        ]
    )
    result = servicectl.autostart_disable(cfg.root, "windows", runner=runner, has_definitions=True)
    assert result["handled"] == ["dfc-nats"]
    assert result["skipped"] == ["dfc-worker", "dfc-report"]
    assert ["/fake/bin/sc", "config", "dfc-nats", "start=", "disabled"] in runner.calls


def test_autostart_disable_requires_platform_tool(tmp_path, monkeypatch):
    import types

    monkeypatch.setattr(servicectl, "shutil", types.SimpleNamespace(which=lambda name: None))
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.autostart_disable(tmp_path, "linux", runner=FakeRunner([]), has_definitions=True)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "systemctl" in excinfo.value.message


def test_cmd_autostart_disable_is_idempotent_over_two_calls(tmp_path, posix_which):
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    runner = FakeRunner([servicectl.CommandResult(1, "disabled", "") for _ in range(3)])
    first = servicectl.autostart_disable(cfg.root, "linux", runner=runner, has_definitions=True)
    runner2 = FakeRunner([servicectl.CommandResult(1, "disabled", "") for _ in range(3)])
    second = servicectl.autostart_disable(cfg.root, "linux", runner=runner2, has_definitions=True)
    assert first["handled"] == second["handled"] == []


# --------------------------------------------------------------------------- #
# 9. status --json
# --------------------------------------------------------------------------- #

STATUS_KEYS = {
    "tool",
    "version",
    "os",
    "root",
    "installed",
    "instance_id",
    "deployment",
    "components",
    # 判活只认监管锁（node.lock）的 flock 竞争结果，不再看从不存在的 run/<component>.lock。
    "supervisor",
    "data_preserved",
}


def test_status_json_not_installed_semantics(tmp_path, capsys):
    cfg = _config(tmp_path, with_artifacts=False)
    assert servicectl.cmd_status(cfg, as_json=True) == servicectl.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert set(payload) == STATUS_KEYS
    assert payload["tool"] == servicectl.TOOL_NAME
    assert payload["os"] == "linux"
    assert payload["root"] == str(cfg.root)
    assert payload["installed"] is False
    assert payload["instance_id"] is None
    assert payload["deployment"] == "local"
    assert payload["data_preserved"] is True
    assert set(payload["components"]) == {"nats", "worker", "report"}
    for state in payload["components"].values():
        assert state == {"program_present": False, "lock_held": False, "pid": None}
    assert payload["supervisor"] == {"lock": "node.lock", "held": False, "pid": None}


def test_status_json_after_install(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    capsys.readouterr()
    assert servicectl.cmd_status(cfg, as_json=True) == servicectl.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["installed"] is True
    assert payload["instance_id"] == servicectl.load_ownership(cfg.root)["instance_id"]
    assert payload["components"]["nats"]["program_present"] is True
    assert payload["components"]["nats"]["lock_held"] is False
    # D-174：安装必须把 worker/report 的可执行入口落到安装目录里，
    # 否则 verify_running 之后的状态就该是 False，操作也不能算成功。
    assert payload["components"]["worker"]["program_present"] is True
    assert payload["components"]["report"]["program_present"] is True
    assert payload["supervisor"] == {"lock": "node.lock", "held": False, "pid": None}


def test_status_json_reflects_held_lock(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    lock = _hold_lock(cfg.root, "nats", pid=31337)
    try:
        capsys.readouterr()
        assert servicectl.cmd_status(cfg, as_json=True) == servicectl.EXIT_OK
        payload = json.loads(capsys.readouterr().out)
    finally:
        lock.release()
    assert payload["components"]["nats"] == {
        "program_present": True,
        "lock_held": True,
        "pid": 31337,
    }
    assert payload["supervisor"] == {"lock": "node.lock", "held": False, "pid": None}


def test_status_json_reports_supervisor_lock(tmp_path, capsys, forbid_platform_commands):
    """监管进程持锁时 status 必须如实报 supervisor.held=True（flock 竞争结果）。"""
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    lock = _hold_lock(cfg.root, "node", pid=5150)
    try:
        capsys.readouterr()
        assert servicectl.cmd_status(cfg, as_json=True) == servicectl.EXIT_OK
        payload = json.loads(capsys.readouterr().out)
    finally:
        lock.release()
    assert payload["supervisor"] == {"lock": "node.lock", "held": True, "pid": 5150}


def test_install_refuses_while_supervisor_running(tmp_path, forbid_platform_commands):
    """监管进程在跑时不许装：它管着三个组件，装到一半会被同时拉起。"""
    cfg = _config(tmp_path)
    lock = _hold_lock(cfg.root, "node", pid=5151)
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.cmd_install(cfg)
    finally:
        lock.release()
    assert "监管进程" in str(excinfo.value)


def test_stop_refuses_while_supervisor_running(tmp_path):
    """组件锁没人持有、但监管进程在跑时不许谎报 not_running。"""
    cfg = _config(tmp_path, with_artifacts=False)
    _write_ownership(cfg.root)
    lock = _hold_lock(cfg.root, "node", pid=5152)
    try:
        with pytest.raises(servicectl.Failure) as excinfo:
            servicectl.stop_component(cfg.root, "nats", os_name="linux", timeout=0.1)
    finally:
        lock.release()
    assert "监管进程" in str(excinfo.value)


def test_status_text_renders_human_readable_state(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    capsys.readouterr()
    assert servicectl.cmd_status(cfg, as_json=False) == servicectl.EXIT_OK
    out = capsys.readouterr().out
    assert "安装状态：已安装" in out
    assert "监管：未运行" in out
    assert "组件：" in out
    assert "受保护数据" in out


def test_status_via_main_is_parseable_json(tmp_path, capsys):
    cfg = _config(tmp_path, with_artifacts=False)
    assert servicectl.main(["status", "--json", "--root", str(cfg.root)]) == servicectl.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert set(payload) == STATUS_KEYS


def test_corrupt_ownership_record_fails_loudly(tmp_path):
    cfg = _config(tmp_path, with_artifacts=False)
    cfg.root.mkdir(parents=True, exist_ok=True)
    servicectl.ownership_path(cfg.root).write_text("{not json", encoding="utf-8")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.load_ownership(cfg.root)
    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "损坏" in excinfo.value.message
    # 状态查询不因为记录坏掉而崩，只是显示未安装
    assert servicectl.build_status(cfg)["installed"] is False


# --------------------------------------------------------------------------- #
# 10. 客户可见文案
# --------------------------------------------------------------------------- #

FORBIDDEN_WORDS = ("payload", "schema", "revision", "etag", "if-match", "http 4", "http 5")


def _assert_no_protocol_vocabulary(text: str) -> None:
    lowered = text.lower()
    for word in FORBIDDEN_WORDS:
        assert word not in lowered, f"客户可见文案不应出现 {word!r}：{text}"


def test_visible_text_avoids_protocol_vocabulary(tmp_path, capsys, forbid_platform_commands):
    cfg = _config(tmp_path)
    servicectl.cmd_install(cfg)
    servicectl.cmd_status(cfg, as_json=False)
    servicectl.cmd_uninstall(cfg)
    out = capsys.readouterr().out
    _assert_no_protocol_vocabulary(out)


def test_usage_text_lists_only_the_closed_set(capsys):
    text = servicectl.usage_text()
    for verb in servicectl.PLATFORM_VERBS:
        assert f"dfc-servicectl {verb}" in text
    assert "退出码 2" in text


# --------------------------------------------------------------------------- #
# recover：start 只在「租约被占」时有界等待
# --------------------------------------------------------------------------- #


def test_lease_held_detail_only_matches_lease_conflict():
    from dfc.cli.servicectl import _lease_held_detail

    assert _lease_held_detail("租约 worker/node_x 被 a:1 持有（epoch=16），本实例 b:2 不抢租")
    assert not _lease_held_detail("Traceback (most recent call last): boom")
    assert not _lease_held_detail("")


class _Clock:
    def __init__(self) -> None:
        self.value = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(round(seconds, 3))
        self.value += seconds


class _FakeLock:
    def __init__(self, fd: int) -> None:
        self.fd = fd
        self.detached = False

    def detach(self) -> None:
        self.detached = True

    def release(self) -> None:  # pragma: no cover - 只在异常路径
        self.detached = True


class _FakeChild:
    def __init__(self, pid: int, code: int | None) -> None:
        self.pid = pid
        self._code = code

    def poll(self) -> int | None:
        return self._code


def _install_root(tmp_path):
    root = tmp_path / "node"
    (root / "bin").mkdir(parents=True)
    (root / "bin" / "nats-server").write_text("x", encoding="utf-8")
    (root / "conf").mkdir()
    (root / "conf" / "nats.conf").write_text("x", encoding="utf-8")
    (root / "logs").mkdir()
    (root / "run").mkdir()
    return root


def test_start_component_waits_for_lease_then_succeeds(tmp_path, monkeypatch):
    import os as _os

    import dfc.cli.servicectl as sc

    root = _install_root(tmp_path)
    clock = _Clock()
    fd = _os.open(_os.devnull, _os.O_RDONLY)
    try:
        monkeypatch.setattr(sc, "require_ownership", lambda cfg: {})
        monkeypatch.setattr(sc, "probe_supervisor", lambda r: sc.SupervisorState(False, None, "", None))
        monkeypatch.setattr(sc, "_component_process_pids", lambda r, c: [])
        monkeypatch.setattr(sc, "acquire_lock", lambda path: _FakeLock(fd))
        monkeypatch.setattr(sc, "_write_lock_pid", lambda lock, pid: None)
        probes = {"n": 0}

        class _Probe:
            def __init__(self, held: bool, pid):
                self.lock_held = held
                self.pid = pid

        def fake_probe(r, c, os_name):
            probes["n"] += 1
            return _Probe(False, None) if probes["n"] == 1 else _Probe(True, 4242)

        monkeypatch.setattr(sc, "probe_component", fake_probe)
        monkeypatch.setattr(sc, "_log_tail", lambda p: "租约 nats/x 被 a:1 持有，本实例 b:2 不抢租")
        children = [_FakeChild(111, 5), _FakeChild(4242, None)]
        calls: list[list[str]] = []

        def fake_popen(argv, **kwargs):
            calls.append(list(argv))
            return children.pop(0)

        cfg = sc.Config(root=root, os_name="linux", arch="amd64")
        result = sc.start_component(
            cfg, "nats", popen=fake_popen, sleep=clock.sleep, now=clock.now
        )
    finally:
        _os.close(fd)
    assert result.status == "started" and result.pid == 4242
    assert len(calls) == 2, "租约被占应重新尝试一次"
    assert clock.sleeps and clock.sleeps[0] == 5.0, clock.sleeps


def test_start_component_does_not_retry_other_failures(tmp_path, monkeypatch):
    import os as _os

    import dfc.cli.servicectl as sc

    root = _install_root(tmp_path)
    clock = _Clock()
    fd = _os.open(_os.devnull, _os.O_RDONLY)
    try:
        monkeypatch.setattr(sc, "require_ownership", lambda cfg: {})
        monkeypatch.setattr(sc, "probe_supervisor", lambda r: sc.SupervisorState(False, None, "", None))
        monkeypatch.setattr(sc, "_component_process_pids", lambda r, c: [])

        class _Probe:
            lock_held = False
            pid = None

        monkeypatch.setattr(sc, "probe_component", lambda r, c, os_name: _Probe())
        monkeypatch.setattr(sc, "acquire_lock", lambda path: _FakeLock(fd))
        monkeypatch.setattr(sc, "_write_lock_pid", lambda lock, pid: None)
        monkeypatch.setattr(sc, "_log_tail", lambda p: "nats-server: syntax error near line 3")
        calls = []

        def fake_popen(argv, **kwargs):
            calls.append(list(argv))
            return _FakeChild(7, 1)

        cfg = sc.Config(root=root, os_name="linux", arch="amd64")
        try:
            sc.start_component(cfg, "nats", popen=fake_popen, sleep=clock.sleep, now=clock.now)
        except sc.Failure as exc:
            assert exc.code == sc.EXIT_FAILED
            assert "syntax error" in exc.message
        else:  # pragma: no cover
            raise AssertionError("非租约错误必须立即失败")
    finally:
        _os.close(fd)
    assert len(calls) == 1
    assert 5.0 not in clock.sleeps


# --------------------------------------------------------------------------- #
# 手工 recover 与故障预算（部署与运维.md §2.1.1 / 差异文档 §9.23）
# --------------------------------------------------------------------------- #


def _bundle_budget(root: Path) -> Path:
    """把随包下发的 `dfc_budget.py` 摆成「已安装」的位置：`<root>/py/dfc_budget.py`。"""
    source = Path("deploy/node-source/linux-amd64/dfc_budget.py")
    assert source.is_file(), source
    target = Path(root) / servicectl.PY_DIR / servicectl.BUDGET_SOURCE
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(source.read_bytes())
    return target


def _exhaust(root: Path, component: str) -> None:
    """把某个组件打到锁存：5 次「先记账、再确定失败」。"""
    module = servicectl._load_budget_module(root)
    assert module is not None
    now = [1000.0]

    def clock() -> float:
        return now[0]

    for _ in range(module.MAX_FAILURE_ATTEMPTS):
        decision = module.begin(root, component, source="crash_restart", clock=clock)
        assert decision["decision"] == "start", decision
        module.end(root, component, outcome="unexpected", reason_code="crash_exit", clock=clock)
        # 每次失败后都有退避窗口：跳过窗口再制造下一次「确定失败」
        now[0] += module.BACKOFF_SECONDS[-1] + 1.0
    state, _ = module.load(Path(root))
    assert state["components"][component]["exhausted"] is True


def test_clear_component_budget_without_module_is_none(tmp_path):
    root = _install_root(tmp_path)
    assert servicectl.clear_component_budget(root, "nats") is None


def test_clear_component_budget_only_clears_requested_component(tmp_path):
    root = _install_root(tmp_path)
    _bundle_budget(root)
    _exhaust(root, "nats")
    _exhaust(root, "report")

    cleared = servicectl.clear_component_budget(root, "nats", operation_id="op-1")

    assert cleared is not None and cleared["component"] == "nats"
    module = servicectl._load_budget_module(root)
    state, _ = module.load(Path(root))
    nats = state["components"]["nats"]
    report = state["components"]["report"]
    assert nats["exhausted"] is False and nats["failures"] == 0 and nats["attempts"] == 0
    assert nats["recovery_generation"] == 1
    assert report["exhausted"] is True, "只清被请求的组件，别的组件的锁存原样保留"
    events = [
        json.loads(line)
        for line in (Path(root) / "state" / "lifecycle.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [event["event"] for event in events].count("budget_cleared") == 1
    cleared_events = [event for event in events if event["event"] == "budget_cleared"]
    assert cleared_events[0]["source"] == "manual_operation"
    assert cleared_events[0]["operation_id"] == "op-1"
    assert cleared_events[0]["recovery_generation"] == 1


def test_cmd_start_records_manual_recover_and_os_target_unverified(tmp_path, monkeypatch, capsys):
    root = _install_root(tmp_path)
    _bundle_budget(root)
    _exhaust(root, "nats")
    # 人工恢复的身份只来自鉴权后的操作执行器（部署与运维.md §2.1.1）：
    # 不走命令行参数，调用方必须注入原 operation 与 actor。
    monkeypatch.setenv("DFC_OPERATION_ID", "op-recover-1")
    monkeypatch.setenv("DFC_ACTOR_ID", "user-42")
    # 安装时落账的归属与逐组件意图：已安装、已注册、已启用（recover 门禁要求可核验归属）
    _write_ownership(root, install_dir=str(root))
    module = servicectl._load_budget_module(root)
    module.set_intent(Path(root), "nats", installed=True, registered=True, enabled=True,
                      intent_revision="install/nats@1")

    monkeypatch.setattr(
        servicectl,
        "start_component",
        lambda cfg, component, **kwargs: servicectl.StartResult(
            component, "started", 4242, ("/opt/dfc/node/bin/nats-server",)
        ),
    )
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    code = servicectl.cmd_start(cfg, "nats")

    assert code == servicectl.EXIT_OK
    out = capsys.readouterr().out
    assert "recovery_generation=1" in out
    assert "os.target_unverified" in out
    module = servicectl._load_budget_module(root)
    state, _ = module.load(Path(root))
    assert state["components"]["nats"]["exhausted"] is False


def test_cmd_start_without_operation_refuses_latched_component(tmp_path, monkeypatch, capsys):
    """没有原操作就不是人工恢复：已锁存/已停用的组件不得被一次 start 拉起来或清预算。"""
    root = _install_root(tmp_path)
    _bundle_budget(root)
    _exhaust(root, "nats")

    def _must_not_start(*args, **kwargs):
        raise AssertionError("锁存组件在没有原操作时不得启动")

    monkeypatch.setattr(servicectl, "start_component", _must_not_start)
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    with pytest.raises(servicectl.Failure) as exc_info:
        servicectl.cmd_start(cfg, "nats")

    assert "锁存" in str(exc_info.value)
    assert "DFC_OPERATION_ID" in str(exc_info.value)
    module = servicectl._load_budget_module(root)
    state, _ = module.load(Path(root))
    assert state["components"]["nats"]["exhausted"] is True, "拒绝启动不等于清预算"
    assert state["components"]["nats"]["recovery_generation"] == 0


def test_cmd_start_without_operation_refuses_disabled_component(tmp_path, monkeypatch, capsys):
    """停用优先：意图是停用时，不带原操作的 start 不得拉起组件。"""
    root = _install_root(tmp_path)
    _bundle_budget(root)
    module = servicectl._load_budget_module(root)
    module.set_intent(Path(root), "report", enabled=False, installed=True, registered=True,
                      intent_revision="stop/report@1")

    def _must_not_start(*args, **kwargs):
        raise AssertionError("停用组件在没有原操作时不得启动")

    monkeypatch.setattr(servicectl, "start_component", _must_not_start)
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    with pytest.raises(servicectl.Failure) as exc_info:
        servicectl.cmd_start(cfg, "report")

    assert "停用" in str(exc_info.value)


def test_cmd_start_without_budget_module_still_succeeds(tmp_path, monkeypatch, capsys):
    root = _install_root(tmp_path)
    monkeypatch.setattr(
        servicectl,
        "start_component",
        lambda cfg, component, **kwargs: servicectl.StartResult(component, "already_running", 77, ()),
    )
    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")

    assert servicectl.cmd_start(cfg, "nats") == servicectl.EXIT_OK
    out = capsys.readouterr().out
    assert "旧包" in out
    assert "os.target_unverified" not in out, "verified no-op 不新拉起进程，不打 OS 侧核验提示"
