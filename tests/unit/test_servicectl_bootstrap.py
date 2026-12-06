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
import shutil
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

    # 真实随包预算模块（与 dfc_worker.py 同在包根）：install 的 registered/enabled
    # 意图要真落账，假身读不出意图。
    shutil.copyfile(
        REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py",
        nats_root / "dfc_budget.py",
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


def _winsw(component: str, root: str = r"C:\Program Files\DFC\node") -> ElementTree.Element:
    """渲染一份 Windows WinSW 服务定义并解析成 XML 元素。"""
    definitions = servicectl.render_service_definitions(root, "windows")
    name = servicectl.SERVICE_NAMES[component]
    return ElementTree.fromstring(definitions[f"{name}.xml"])


@pytest.mark.parametrize("component", ["nats", "worker", "report"])
def test_windows_defines_three_independent_winsw_services(component):
    # §5.3-21 / §88-2：Windows 全生命周期 = 三个独立 WinSW 服务（NATS/worker/report），
    # 不是「一个整组启动的计划任务」。
    service = _winsw(component)
    service_id = servicectl.SERVICE_NAMES[component]
    assert service.tag == "service"
    assert (service.find("id").text or "").strip() == service_id
    # 模板一律 Manual：不自动拉起是部署与运维.md:55 的既有口径；开机自启由 install 的
    # `sc.exe config <id> start= auto` 显式写入（模板不改，注册时才是「启用」）。
    assert (service.find("startmode").text or "").strip() == "Manual"
    executable = (service.find("executable").text or "").strip()
    assert executable, "服务定义没有 executable：SCM 拉不起任何进程"
    assert executable.endswith(".exe")
    workdir = (service.find("workingdirectory").text or "").strip()
    assert workdir.startswith(r"C:\Program Files\DFC\node"), (
        f"{component}: 工作目录必须在安装根内（受保护目录），实际 {workdir}"
    )


def test_windows_services_carry_os_side_restart_policy():
    # 没有第二个 watchdog：崩溃重拉由服务自己的 onfailure/resetfailure 承担
    for component in servicectl.START_ORDER:
        service = _winsw(component)
        failures = service.findall("onfailure")
        assert [item.get("action") for item in failures] == ["restart", "restart"], (
            f"{component}: 缺少 OS 侧崩溃重拉（onfailure restart）"
        )
        assert [item.get("delay") for item in failures] == ["10 sec", "30 sec"]
        assert (service.find("resetfailure").text or "").strip() == "1 hour"


def test_windows_worker_depends_on_nats_and_others_do_not():
    depend = _winsw("worker").find("depend")
    assert depend is not None, "worker 必须先起 NATS：缺 <depend> 会连不上总线"
    assert (depend.text or "").strip() == "dfc-nats"
    assert _winsw("nats").find("depend") is None
    assert _winsw("report").find("depend") is None


def test_windows_services_roll_logs_under_the_install_root():
    root = r"C:\Program Files\DFC\node"
    for component in servicectl.START_ORDER:
        service = _winsw(component, root)
        assert (service.find("logpath").text or "").strip() == os.path.join(root, "logs")
        log = service.find("log")
        assert log is not None and log.get("mode") == "roll", "日志必须本地滚动，不能塞满磁盘"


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


def test_windows_plan_registers_three_winsw_services_and_no_scheduled_task():
    # §5.3-21 / §88-2：注册口径只有 WinSW 服务这一条路，旧计划任务零兼容
    plan = servicectl.render_bootstrap_plan(r"C:\Program Files\DFC\node", "windows")
    registration = plan["registration"]
    assert registration["mode"] == "winsw_services"
    assert [item["component"] for item in registration["services"]] == list(servicectl.START_ORDER)
    assert [item["id"] for item in registration["services"]] == [
        "dfc-nats",
        "dfc-worker",
        "dfc-report",
    ]
    joined = "\n".join(registration["commands"])
    assert "schtasks" not in joined, "§88-4 零兼容：不得再出现计划任务注册"
    assert "BootTrigger" not in joined
    assert "dfc-node-boot" not in joined
    for service_id in ("dfc-nats", "dfc-worker", "dfc-report"):
        assert f"sc.exe config {service_id} start= auto" in joined, (
            f"{service_id} 缺少持久启用：重启后不会自启"
        )
        assert f"{service_id}.exe install" in joined, f"{service_id} 缺少注册步骤"
        assert f"{service_id}.exe start" in joined, f"{service_id} 注册后没有启动"
    assert plan["self_heal"]["mechanism"] == "winsw"
    assert plan["self_heal"]["systemd_units"] == {}
    assert plan["entry_lock"].endswith("node.lock")
    assert plan["log_dir"] == os.path.join(r"C:\Program Files\DFC\node", "logs")


@pytest.mark.parametrize("os_name", ["linux", "windows"])
def test_plan_self_check_passes_for_the_rendered_plan(os_name, tmp_path):
    root = str(tmp_path / "node")
    plan = servicectl.render_bootstrap_plan(root, os_name)
    assert servicectl.bootstrap_problems(plan) == []
    servicectl.validate_bootstrap_plan(plan)  # 不抛


# --------------------------------------------------------------------------- #
# 3. 自检的拒绝路径：缺自愈、入口越界、注册命令越界一律在写入前失败
# --------------------------------------------------------------------------- #


def test_self_check_refuses_plan_that_still_counts_on_a_scheduled_task(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["commands"].append('schtasks /create /tn "DFC Node Boot" /xml x')
    problems = servicectl.bootstrap_problems(plan)
    assert any("计划任务口径" in problem for problem in problems)


def test_self_check_refuses_plan_without_persistent_enable(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["boot_trigger"] = "手动启动（重启后不自启）"
    problems = servicectl.bootstrap_problems(plan)
    assert any("start= auto" in problem for problem in problems)


def test_self_check_refuses_plan_without_restart_policy(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["restart"] = {}
    problems = servicectl.bootstrap_problems(plan)
    assert any("崩溃重拉策略" in problem for problem in problems)


def test_self_check_refuses_self_heal_by_something_other_than_winsw(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["self_heal"]["mechanism"] = "task_scheduler"
    problems = servicectl.bootstrap_problems(plan)
    assert any("WinSW 的 onfailure" in problem for problem in problems)


def test_self_check_refuses_a_service_list_that_is_not_three_independent_services(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["services"] = plan["registration"]["services"][:1]
    problems = servicectl.bootstrap_problems(plan)
    assert any("服务清单必须" in problem for problem in problems)


def test_self_check_refuses_winsw_executable_outside_the_install_dir(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["services"][1]["winsw_exe"] = r"C:\Windows\Temp\dfc-worker.exe"
    problems = servicectl.bootstrap_problems(plan)
    assert any("WinSW 可执行文件不在安装目录内" in problem for problem in problems)


def test_self_check_refuses_registration_pointing_outside_the_install_dir(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["services"][0]["definition"] = r"C:\Windows\Temp\dfc-nats.xml"
    problems = servicectl.bootstrap_problems(plan)
    assert any("服务定义不在安装目录内" in problem for problem in problems)


def test_self_check_refuses_plan_that_forgets_to_start_a_service(tmp_path):
    plan = servicectl.render_bootstrap_plan(str(tmp_path / "node"), "windows")
    plan["registration"]["commands"] = [
        command
        for command in plan["registration"]["commands"]
        if not command.rstrip().endswith("dfc-report.exe start")
    ]
    problems = servicectl.bootstrap_problems(plan)
    assert any("dfc-report 缺少 start 步骤" in problem for problem in problems)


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
        # §5.3-21：交付的是三份 WinSW 服务定义全文，不是一份计划任务 XML
        assert "WinSW 服务定义全文：services/dfc-nats.xml" in captured.out
        assert '<onfailure action="restart" delay="10 sec"/>' in captured.out
        assert "<startmode>Manual</startmode>" in captured.out
        assert "<MultipleInstancesPolicy>" not in captured.out
        assert "<BootTrigger>" not in captured.out
        assert "schtasks" not in captured.out
    else:
        assert "systemctl enable" in captured.out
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


@pytest.fixture
def recording_service_ops(monkeypatch):
    """服务命令观察器：记录 argv、按 ``fail_on`` 返回非零，绝不碰本机服务。"""

    calls: list[list[str]] = []
    fail_on: dict[str, int] = {}

    def fake_run(argv, **kwargs):
        argv = [str(item) for item in argv]
        calls.append(argv)
        joined = " ".join(argv)
        for needle, code in fail_on.items():
            if needle in joined:
                return servicectl.CommandResult(code=code, out="", err="boom")
        return servicectl.CommandResult(code=0, out="", err="")

    monkeypatch.setattr(servicectl, "_run_command", fake_run)
    return calls, fail_on


def _plant_winsw(cfg) -> None:
    """Windows 上真实的 WinSW 2.x 可执行文件随包分发：这里造假身。"""
    services = cfg.root / "services"
    services.mkdir(parents=True, exist_ok=True)
    for service_id in servicectl.SERVICE_NAMES.values():
        (services / f"{service_id}.exe").write_bytes(b"MZ fake winsw")


@pytest.mark.parametrize("os_name", ["linux", "windows"])
def test_install_places_the_fixed_entries_and_registers_the_services(
    tmp_path, os_name, recording_service_ops
):
    calls, _ = recording_service_ops
    cfg = _config(tmp_path, os_name=os_name)
    if os_name == "windows":
        _plant_winsw(cfg)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK

    for entry in list(servicectl.LIFECYCLE_ENTRIES[os_name]) + list(
        servicectl.LIFECYCLE_SUPPORT.get(os_name, ())
    ):
        placed = cfg.root / entry
        assert placed.is_file(), f"固定入口没有落位：{entry}"
        assert placed.read_bytes() == LIFECYCLE_PAYLOADS[entry], f"{entry} 落位后被改动"
        if os_name == "linux" and os.name == "posix":
            assert placed.stat().st_mode & 0o111, f"{entry} 必须可执行"

    budget = cfg.root / "py" / "dfc_budget.py"
    assert budget.is_file(), (
        "§5.3-12：意图预算模块没有随 install 落位，registered/enabled 意图无处可写"
    )
    assert budget.read_bytes() == (
        REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py"
    ).read_bytes()

    bootstrap = cfg.root / "services" / "bootstrap.json"
    plan = json.loads(bootstrap.read_text(encoding="utf-8"))
    assert plan["platform"] == os_name
    assert plan["install_dir"] == str(cfg.root)
    assert servicectl.bootstrap_problems(plan) == []

    if os_name == "windows":
        for service_id in servicectl.SERVICE_NAMES.values():
            assert (cfg.root / "services" / f"{service_id}.xml").is_file(), (
                f"{service_id}.xml 没有落盘：SCM 找不到服务定义"
            )
        assert not (cfg.root / "services" / "dfc-node-boot.xml").exists(), (
            "§5.3-21 零兼容：不得再生成计划任务定义"
        )

    # 注册真的发生了：按顺序「落位定义/注册 → 持久启用 → 启动」，且三者顺序固定。
    joined = [" ".join(call) for call in calls]
    for component in servicectl.START_ORDER:
        service_id = servicectl.SERVICE_NAMES[component]
        if os_name == "windows":
            install_needle = f"{service_id}.exe install"
            enable_needle = f"sc.exe config {service_id} start= auto"
            start_needle = f"{service_id}.exe start"
        else:
            install_needle = f"/etc/systemd/system/{service_id}.service"
            enable_needle = f"systemctl enable {service_id}.service"
            start_needle = f"systemctl start {service_id}.service"
        install_at = next(
            (index for index, line in enumerate(joined) if line.endswith(install_needle)), None
        )
        assert install_at is not None, f"{service_id} 未注册：{joined}"
        enable_at = next(
            (index for index, line in enumerate(joined) if line == enable_needle), None
        )
        assert enable_at is not None, f"{service_id} 缺少持久启用：{joined}"
        # Windows 的启动命令是绝对路径（<root>\services\dfc-<id>.exe start），
        # 与 install 断言同口径用后缀匹配；systemctl 那条是完整命令可直接比。
        start_at = next(
            (index for index, line in enumerate(joined) if line.endswith(start_needle)), None
        )
        assert start_at is not None, f"{service_id} 注册后没有启动：{joined}"
        assert install_at < enable_at < start_at, f"{service_id} 的注册/启用/启动顺序不对"

    record = servicectl.load_ownership(cfg.root)
    assert record is not None
    for entry in servicectl.LIFECYCLE_ENTRIES[os_name]:
        assert entry in record["removable_programs"], "入口必须进归属记录，uninstall 才能删"
    assert "services/bootstrap.json" in record["service_definitions"]
    assert "py/dfc_budget.py" in record["removable_programs"], (
        "预算模块也是随包程序，uninstall 要按归属记录删掉它"
    )


def test_install_records_registered_and_enabled_intent(tmp_path, recording_service_ops):
    cfg = _config(tmp_path, os_name="linux")
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    for component in servicectl.COMPONENTS:
        intent = servicectl.read_component_intent(cfg.root, component)
        assert intent is not None, component
        assert intent["installed"] is True
        assert intent["registered"] is True, "写入 unit ≠ 注册：注册真假以命令退出码为准"
        assert intent["enabled"] is True


def test_install_rolls_back_and_leaves_no_registered_intent(tmp_path, recording_service_ops):
    calls, fail_on = recording_service_ops
    cfg = _config(tmp_path, os_name="linux")
    fail_on["systemctl start dfc-worker"] = 1

    with pytest.raises(servicectl.Failure) as caught:
        servicectl.cmd_install(cfg)
    assert caught.value.code == servicectl.EXIT_FAILED
    assert "回滚" in caught.value.message

    joined = [" ".join(call) for call in calls]
    stopped = [line for line in joined if line.startswith("systemctl disable") or line.startswith("rm -f")]
    assert stopped, f"失败后没有按相反顺序回滚已注册项：{joined}"
    for component in servicectl.COMPONENTS:
        intent = servicectl.read_component_intent(cfg.root, component)
        assert intent is not None
        assert intent["registered"] is False, "注册失败却记了 registered=true"
        assert intent["enabled"] is False


def test_install_fails_closed_when_winsw_binary_is_missing(tmp_path, recording_service_ops):
    calls, _ = recording_service_ops
    cfg = _config(tmp_path, os_name="windows")
    with pytest.raises(servicectl.Failure) as caught:
        servicectl.cmd_install(cfg)
    assert "WinSW 可执行文件" in caught.value.message
    assert calls == [], f"缺 WinSW 时不得调用任何服务命令：{calls}"
    for component in servicectl.COMPONENTS:
        intent = servicectl.read_component_intent(cfg.root, component)
        assert intent["registered"] is False


def test_repeated_install_keeps_one_entry_and_one_instance_id(tmp_path, recording_service_ops):
    cfg = _config(tmp_path, os_name="windows")
    _plant_winsw(cfg)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    first = servicectl.load_ownership(cfg.root)
    bootstrap_first = (cfg.root / "services" / "bootstrap.json").read_text(encoding="utf-8")

    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    second = servicectl.load_ownership(cfg.root)
    bootstrap_second = (cfg.root / "services" / "bootstrap.json").read_text(encoding="utf-8")

    assert first["instance_id"] == second["instance_id"], "重复 install 必须保持同一实例"
    assert bootstrap_first == bootstrap_second, "注册描述必须幂等"
    assert second["removable_programs"].count("start.cmd") == 1


def test_install_reports_missing_entries_and_does_not_register(
    tmp_path, recording_service_ops, capsys
):
    calls, _ = recording_service_ops
    cfg = _config(tmp_path, os_name="linux", with_entries=False)
    assert servicectl.cmd_install(cfg) == servicectl.EXIT_OK
    captured = capsys.readouterr()
    assert "固定入口缺失：start.sh" in captured.out
    assert "自举链不完整" in captured.out
    assert "服务注册：未注册" in captured.out
    assert calls == [], "入口缺失时不允许注册：会得到一个起不来的服务"
    assert not (cfg.root / "start.sh").exists()
    for component in servicectl.COMPONENTS:
        assert servicectl.read_component_intent(cfg.root, component)["registered"] is False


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
