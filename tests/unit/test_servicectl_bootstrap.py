"""D-174（Windows 单机自举）的单元测试：自举注册描述 + 固定入口落位。

对位设计条款：

1. ``docs/design/部署与运维.md:81``：节点安装包必须带「平台启动入口」，Linux 固定
   ``start.sh``/``stop.sh``/``uninstall.sh``，Windows 用随包的固定生命周期入口；
2. ``docs/design/部署与运维.md:97``：install 在一次原操作里完成「固定入口落位 →
   注册并持久启用 → 启动」，**只写文件/unit 不等于安装成功**；
3. ``docs/design/可观测性.md:186``：已正确运行按**幂等**核验成功、未知先对账不重复拉起；
4. ``docs/design/部署与运维.md:483``（§9.43）：Windows 的周期/自举执行归属走
   部署级计划任务，GET/monitor 不创建、不修复、不执行任务。

本文件的边界（与任务卡一致，不越界）：

* 只验证**生成物**（计划任务 XML、bootstrap.json、注册命令描述）的结构、自检与幂等；
* 只验证 install 把随包入口**落位**、把描述写进归属记录，不执行任何注册；
* **不**真实执行 ``sc``/``schtasks``/``systemctl``：``forbid_platform_commands`` 让
  任何平台命令调用直接失败；``--print`` 干跑的落盘副作用为零。

未在真机验证的部分（写在报告「未验证项」）：真实 ``schtasks /create`` 后的开机行为、
任务计划程序对 ``RestartOnFailure`` 的实际调度、UTF-16 转码后的导入结果。
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import tarfile
import zipfile
from pathlib import Path
from xml.etree import ElementTree

import pytest

from dfc.cli import servicectl

REPO_ROOT = Path(servicectl.__file__).resolve().parents[2]

PROGRAM_PAYLOAD = b"MZ fake nats-server\n"
PROGRAM_PAYLOAD_POSIX = b"#!/bin/sh\necho fake nats-server\n"

#: 随包入口的假身：内容不重要，重要的是「源包有它 → 安装根有它」这一落位契约。
LIFECYCLE_PAYLOADS = {
    "start.sh": b"#!/bin/sh\n# fake fixed entry\n",
    "stop.sh": b"#!/bin/sh\n# fake fixed entry\n",
    "uninstall.sh": b"#!/bin/sh\n# fake fixed entry\n",
    "start.cmd": b"@echo off\r\nrem fake fixed entry\r\n",
    "stop.cmd": b"@echo off\r\nrem fake fixed entry\r\n",
    "uninstall.cmd": b"@echo off\r\nrem fake fixed entry\r\n",
    "dfc_node.ps1": b"# fake supervisor\n",
}


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def forbid_platform_commands(monkeypatch):
    """任何对平台命令的调用都直接让测试失败：自举只生成描述，不执行注册。"""

    def explode(argv, **kwargs):
        raise AssertionError(f"不应调用平台命令：{argv}")

    monkeypatch.setattr(servicectl, "_run_command", explode)


def _artifact_tree(
    tmp_path: Path,
    os_name: str = "linux",
    arch: str = "amd64",
    *,
    with_entries: bool = True,
) -> Path:
    """造一份假制品树（nats 制品 + 源包启动器 + 可选的固定入口），返回 dist 目录。"""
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

    for bundled in servicectl.BUNDLE_SOURCES.values():
        (nats_root / bundled).write_text("# 假源包里的薄启动器\n", encoding="utf-8")

    (nats_root / "py").mkdir(exist_ok=True)
    (nats_root / "py" / "dfc_budget.py").write_text(
        "# 假意图记录模块\n", encoding="utf-8"
    )

    if with_entries:
        for entry in list(servicectl.LIFECYCLE_ENTRIES[os_name]) + list(
            servicectl.LIFECYCLE_SUPPORT.get(os_name, ())
        ):
            (nats_root / entry).write_bytes(LIFECYCLE_PAYLOADS[entry])

    (nats_root / "SHA256SUMS").write_text(
        f"{_sha256(asset.read_bytes())}  {name}\n", encoding="utf-8"
    )

    template = REPO_ROOT / "deploy" / "nats" / "conf" / (
        "nats-windows.conf" if os_name == "windows" else "nats-linux.conf"
    )
    (conf_dir / template.name).write_text(template.read_text(encoding="utf-8"), encoding="utf-8")
    return dist


def _config(
    tmp_path: Path,
    *,
    os_name: str = "linux",
    arch: str = "amd64",
    with_entries: bool = True,
):
    dist = _artifact_tree(tmp_path, os_name, arch, with_entries=with_entries)
    return servicectl.Config(root=tmp_path / "node", os_name=os_name, arch=arch, artifact_dir=dist)


def _xml(root: str = r"C:\Program Files\DFC\node") -> ElementTree.Element:
    return ElementTree.fromstring(servicectl.render_boot_task_xml(root))


NS = "{http://schemas.microsoft.com/windows/2004/02/mit/task}"


# --------------------------------------------------------------------------- #
# 1. 生成物结构：计划任务定义（开机触发 / 崩溃重拉 / 重复启动拒绝 / 日志落地）
# --------------------------------------------------------------------------- #


def test_boot_task_xml_declares_boot_trigger_with_throttled_restart():
    task = _xml()
    boot = task.find(f"{NS}Triggers/{NS}BootTrigger")
    assert boot is not None, "缺少开机触发：开机不会自举"
    assert (boot.find(f"{NS}Delay").text or "").strip() == servicectl.BOOT_RESTART_INTERVAL
    assert boot.find(f"{NS}Enabled").text == "true"

    restart = task.find(f"{NS}Settings/{NS}RestartOnFailure")
    assert restart is not None, "缺少 RestartOnFailure：监管进程崩溃后 OS 不会重拉"
    assert (restart.find(f"{NS}Interval").text or "").strip() == servicectl.BOOT_RESTART_INTERVAL
    assert (restart.find(f"{NS}Count").text or "").strip() == str(servicectl.BOOT_RESTART_COUNT)


def test_boot_task_xml_refuses_duplicates_and_never_times_out():
    task = _xml()
    settings = task.find(f"{NS}Settings")
    policy = settings.find(f"{NS}MultipleInstancesPolicy")
    assert policy.text == "IgnoreNew", "重复启动必须拒绝第二个实例"
    limit = (settings.find(f"{NS}ExecutionTimeLimit").text or "").strip()
    assert limit == "PT0S", "监管是全寿命进程，任务不能设执行时长上限"
    assert settings.find(f"{NS}StartWhenAvailable").text == "true"
    assert settings.find(f"{NS}DisallowStartIfOnBatteries").text == "false"


def test_boot_task_xml_action_is_the_fixed_entry_under_the_install_dir():
    root = r"C:\Program Files\DFC\node"
    task = _xml(root)
    action = task.find(f"{NS}Actions/{NS}Exec")
    assert action is not None
    command = (action.find(f"{NS}Command").text or "").strip()
    arguments = (action.find(f"{NS}Arguments").text or "").strip()
    workdir = (action.find(f"{NS}WorkingDirectory").text or "").strip()
    assert command == os.path.join(root, "start.cmd")
    assert arguments == f'--install-dir "{root}"'
    assert workdir == root


def test_boot_task_xml_runs_as_system_with_highest_run_level():
    task = _xml()
    principal = task.find(f"{NS}Principals/{NS}Principal")
    assert principal.find(f"{NS}UserId").text == "S-1-5-18"
    assert principal.find(f"{NS}RunLevel").text == "HighestAvailable"


# --------------------------------------------------------------------------- #
# 2. 自愈口径只有一份真源：从刚生成的 unit / XML 里读回来
# --------------------------------------------------------------------------- #


def test_linux_plan_takes_restart_policy_from_the_units_it_rendered():
    root = "/opt/dfc/node"
    plan = servicectl.render_bootstrap_plan(root, "linux")
    units = plan["self_heal"]["systemd_units"]
    assert units["dfc-nats.service"] == "always/5s"
    assert units["dfc-worker.service"] == "on-failure/10s"
    assert units["dfc-report.service"] == "on-failure/30s"
    assert plan["self_heal"]["restart"] == units


def test_linux_plan_describes_enable_and_never_touches_winsw():
    plan = servicectl.render_bootstrap_plan("/opt/dfc/node", "linux")
    commands = plan["registration"]["commands"]
    assert any("systemctl enable --now" in command for command in commands)
    assert any("daemon-reload" in command for command in commands)
    assert plan["registration"]["mode"] == "systemd"
    assert plan["entry_lock"].endswith("/run/node.lock")


def test_windows_plan_uses_task_scheduler_and_not_winsw():
    # §9.43：Windows 的周期/自举执行归属是部署级计划任务，不是常驻 WinSW 服务
    plan = servicectl.render_bootstrap_plan(r"C:\Program Files\DFC\node", "windows")
    assert plan["registration"]["mode"] == "task_scheduler"
    assert plan["registration"]["definition"].endswith("dfc-node-boot.xml")
    joined = "\n".join(plan["registration"]["commands"])
    assert "schtasks /create" in joined
    assert "WinSW" not in joined
    assert plan["entry_lock"].endswith("node.lock")
    assert plan["log_dir"] == os.path.join(r"C:\Program Files\DFC\node", "logs")
    assert plan["self_heal"]["systemd_units"] == {}


@pytest.mark.parametrize("os_name", ["linux", "windows"])
def test_plan_self_check_passes_for_the_rendered_plan(os_name, tmp_path):
    root = str(tmp_path / "node")
    plan = servicectl.render_bootstrap_plan(root, os_name)
    assert servicectl.bootstrap_problems(plan) == []
    servicectl.validate_bootstrap_plan(plan)  # 不抛


# --------------------------------------------------------------------------- #
# 3. 自检的拒绝路径：缺自愈、入口越界、注册命令越界一律在写入前失败
# --------------------------------------------------------------------------- #


def test_self_check_refuses_plan_without_restart_throttle(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["restart"] = {}
    problems = servicectl.bootstrap_problems(plan)
    assert any("崩溃重拉节流" in problem for problem in problems)


def test_self_check_refuses_plan_without_boot_trigger(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["boot_trigger"] = "手动"
    problems = servicectl.bootstrap_problems(plan)
    assert any("BootTrigger" in problem for problem in problems)


def test_self_check_refuses_plan_that_allows_duplicates(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["duplicates"] = "Parallel"
    problems = servicectl.bootstrap_problems(plan)
    assert any("IgnoreNew" in problem for problem in problems)


def test_self_check_refuses_entry_outside_the_install_dir(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["entries"]["start"] = r"D:\elsewhere\start.cmd"
    with pytest.raises(servicectl.Failure) as caught:
        servicectl.validate_bootstrap_plan(plan)
    assert caught.value.code == servicectl.EXIT_FAILED
    assert "不在安装目录内" in caught.value.message


def test_self_check_refuses_registration_pointing_outside_the_install_dir(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["definition"] = r"C:\Windows\Temp\dfc-node-boot.xml"
    problems = servicectl.bootstrap_problems(plan)
    assert any("计划任务定义不在安装目录内" in problem for problem in problems)


def test_self_check_refuses_shell_chaining_in_registration_commands(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "linux")
    plan["registration"]["commands"].append("/bin/sh -c 'systemctl enable x && systemctl start x'")
    problems = servicectl.bootstrap_problems(plan)
    assert any("命令串联" in problem for problem in problems)


# --------------------------------------------------------------------------- #
# 4. `install --print`：干跑零副作用（不校制品、不建目录、不写文件、不注册）
# --------------------------------------------------------------------------- #


def test_install_print_writes_nothing_and_prints_the_registration(
    tmp_path, forbid_platform_commands, capsys
):
    root = tmp_path / "node"
    code = servicectl.main(["install", "--print", "--root", str(root)])
    captured = capsys.readouterr()
    assert code == servicectl.EXIT_OK
    assert not root.exists(), "干跑不得创建安装目录"
    assert "自举注册描述干跑" in captured.out
    assert "干跑：未校验制品、未建目录、未写任何文件、未注册、未启动" in captured.out
    if servicectl.platform_os() == "windows":
        assert "schtasks /create" in captured.out
        assert "<MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>" in captured.out
        assert "<BootTrigger>" in captured.out
    else:
        assert "systemctl enable --now" in captured.out
    assert captured.err == ""


def test_install_print_is_refused_for_every_other_verb(capsys):
    for verb in ("stop", "status --json", "uninstall --keep-data", "start nats"):
        assert servicectl.main([*verb.split(), "--print"]) == servicectl.EXIT_USAGE
        captured = capsys.readouterr()
        assert "不接受 --print" in captured.err


def test_install_print_is_accepted_before_or_after_the_verb(tmp_path, capsys):
    root = tmp_path / "node"
    assert servicectl.main(["--print", "install", "--root", str(root)]) == servicectl.EXIT_OK
    first = capsys.readouterr().out
    assert servicectl.main(["install", "--print", "--root", str(root)]) == servicectl.EXIT_OK
    second = capsys.readouterr().out
    assert first == second, "注册描述必须确定：同一安装目录两次干跑逐字相同"


# --------------------------------------------------------------------------- #
# 5. install 落位固定入口 + 落注册描述（不注册、不启动）
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("os_name", ["linux", "windows"])
def test_install_places_the_fixed_entries_and_describes_bootstrap(
    tmp_path, os_name, forbid_platform_commands
):
    cfg = _config(tmp_path, os_name=os_name)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK

    for entry in list(servicectl.LIFECYCLE_ENTRIES[os_name]) + list(
        servicectl.LIFECYCLE_SUPPORT.get(os_name, ())
    ):
        placed = cfg.root / entry
        assert placed.is_file(), f"固定入口没有落位：{entry}"
        assert placed.read_bytes() == LIFECYCLE_PAYLOADS[entry], f"{entry} 落位后被改动"
        if os_name == "linux" and os.name == "posix":
            assert placed.stat().st_mode & 0o111, f"{entry} 必须可执行"

    bootstrap = cfg.root / "services" / "bootstrap.json"
    plan = json.loads(bootstrap.read_text(encoding="utf-8"))
    assert plan["platform"] == os_name
    assert plan["install_dir"] == str(cfg.root)
    assert servicectl.bootstrap_problems(plan) == []

    if os_name == "windows":
        task_xml = cfg.root / "services" / "dfc-node-boot.xml"
        assert task_xml.is_file()
        task = ElementTree.fromstring(task_xml.read_text(encoding="utf-8"))
        assert task.find(f"{NS}Triggers/{NS}BootTrigger") is not None

    record = servicectl.load_ownership(cfg.root)
    assert record is not None
    for entry in servicectl.LIFECYCLE_ENTRIES[os_name]:
        assert entry in record["removable_programs"], "入口必须进归属记录，uninstall 才能删"
    assert "services/bootstrap.json" in record["service_definitions"]


def test_install_does_not_register_or_start_anything(
    tmp_path, forbid_platform_commands, capsys
):
    cfg = _config(tmp_path, os_name="linux")
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    captured = capsys.readouterr().out

    ownership = servicectl.load_ownership(cfg.root)
    assert ownership["service_definitions"], ownership
    # 写描述 ≠ 注册，写 unit ≠ 启用：install 明确报「只写文件，未注册、未启动」
    assert "只写文件，未注册、未启动" in captured
    assert "本工具只生成描述，不执行注册/启动" in captured
    # 没有监管被拉起：全寿命入口自己拿锁，install 不碰它
    assert not (cfg.root / "run" / "node.lock").exists()


def test_repeated_install_keeps_one_entry_and_one_instance_id(tmp_path, forbid_platform_commands):
    cfg = _config(tmp_path, os_name="windows")
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    first = servicectl.load_ownership(cfg.root)
    bootstrap_first = (cfg.root / "services" / "bootstrap.json").read_text(encoding="utf-8")

    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    second = servicectl.load_ownership(cfg.root)
    bootstrap_second = (cfg.root / "services" / "bootstrap.json").read_text(encoding="utf-8")

    assert first["instance_id"] == second["instance_id"], "重复 install 必须保持同一实例"
    assert bootstrap_first == bootstrap_second, "注册描述必须幂等"
    assert second["removable_programs"].count("start.cmd") == 1


def test_install_reports_missing_entries_instead_of_silently_passing(
    tmp_path, forbid_platform_commands, capsys
):
    cfg = _config(tmp_path, os_name="linux", with_entries=False)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    captured = capsys.readouterr()
    assert "固定入口缺失：start.sh" in captured.out
    assert "自举链不完整" in captured.out
    assert not (cfg.root / "start.sh").exists()


# --------------------------------------------------------------------------- #
# 6. 随包入口自身的可审计事实：唯一监管（重复启动拒绝）+ 有界重启 + 日志落地
#    这些是「OS 重拉」的对端契约——OS 拉起它，它负责组件；两边都不许并列第二个。
# --------------------------------------------------------------------------- #


def _bundle_entry(os_name: str, name: str) -> str:
    path = REPO_ROOT / "deploy" / "node-source" / f"{os_name}-amd64" / name
    if not path.is_file():
        pytest.skip(f"源包入口不存在：{path}")
    return path.read_text(encoding="utf-8", errors="replace")


def test_windows_entry_rejects_a_second_supervisor_with_exit_1():
    script = _bundle_entry("windows", "dfc_node.ps1")
    assert "Global\\DFC-NODE-" in script, "Windows 侧唯一监管必须是命名 Mutex"
    assert "只允许一个监管" in script
    assert re.search(r"WaitOne\(0\)", script)


def test_windows_entry_restarts_children_with_a_bound():
    script = _bundle_entry("windows", "dfc_node.ps1")
    assert re.search(r"\$restarts\['nats'\] -gt 5", script), "组件重启必须有上限"
    assert "有界退避重启" in script


def test_windows_entry_writes_component_logs_under_the_install_root():
    script = _bundle_entry("windows", "dfc_node.ps1")
    assert "'nats.out.log'" in script and "'worker.err.log'" in script
    cmd = _bundle_entry("windows", "start.cmd")
    assert "-Action start" in cmd
    assert "%ERRORLEVEL%" in cmd, "入口必须把失败退出码透给 OS，否则任务不会重拉"


def test_linux_entry_declares_exclusive_lock_and_restart_limit():
    script = _bundle_entry("linux", "start.sh")
    assert "flock" in script, "Linux 侧唯一监管必须是全寿命排他锁"
    assert "RESTART_LIMIT" in script
    assert "node.lock" in script
