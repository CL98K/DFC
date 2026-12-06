"""Linux 源码包卸载入口 `uninstall.sh` 的行为回归（B5 / 审计 D03）。

合同（`deploy/node-source/linux-amd64/uninstall.sh` 头部注释、`docs/design/部署与运维.md`）：

* 只按首次安装登记的归属清单删除，**不触碰安装目录之外的东西**；
  登记项 `bin/nats-server` 在 `bin` 是符号链接时会把 `rm` 作用到目录外，必须在删除前拒绝。
* 必须先确认组件已停止：卸载全程要持有 `run/node.lock` 互斥，
  提前释放会让 `start.sh` 在删除过程中把组件重新拉起来（删一半的安装）。

这两个用例真的执行脚本（先找出一个当前机可用的 bash），不看文本猜行为：

* `test_parent_symlink_is_refused_before_any_delete`：造 `root/bin -> outside/`，
  断言目录外的 `nats-server` 还在、脚本非零退出。
* `test_lock_is_released_only_after_the_deletions`：用 `bash -x` 的真实执行轨迹，
  断言互斥**释放**发生在最后一次删除**之后**。
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path("deploy/node-source/linux-amd64/uninstall.sh")
_CANDIDATES = (
    shutil.which("bash"),
    r"C:\Program Files\Git\bin\bash.exe",
    r"C:\Program Files\Git\usr\bin\bash.exe",
)


def _bash() -> str | None:
    for candidate in _CANDIDATES:
        if not candidate or not Path(candidate).is_file():
            continue
        probe = subprocess.run(  # noqa: S603 - 只跑 printf
            [candidate, "-c", "printf ok"], capture_output=True, text=True, check=False
        )
        if probe.returncode == 0 and "ok" in probe.stdout:
            return candidate
    return None


BASH = _bash()

pytestmark = pytest.mark.skipif(BASH is None, reason="当前机没有可用的 bash，无法执行卸载脚本")


def _posix(path: Path) -> str:
    text = str(Path(path).resolve()).replace("\\", "/")
    if text[1:2] == ":":
        text = "/" + text[0].lower() + text[2:]
    return text


def _winp(path: Path) -> str:
    return str(Path(path).resolve()).replace("\\", "/")


def _build(root: Path, entries: list[str], *, symlink_bin_to: Path | None = None) -> None:
    for name in ("bin", "conf", "data", "run"):
        (root / name).mkdir(parents=True, exist_ok=True)
    (root / "conf" / "node.token").write_text("token", encoding="utf-8")
    if symlink_bin_to is not None:
        (root / "bin").rmdir()
        os.symlink(_winp(symlink_bin_to), root / "bin")
    else:
        (root / "bin" / "nats-server").write_text("program", encoding="utf-8")
    record = {
        "tool": "dfc-node-source",
        "record_format": 1,
        "install_dir": _winp(root),
        "instance_id": "b5-uninstall",
        "service_definitions": [],
        "removable_programs": entries,
        "protected_contents": ["conf", "data"],
    }
    (root / "ownership.json").write_text(json.dumps(record), encoding="utf-8")


def _run(root: Path, *, env_extra: dict[str, str] | None = None, trace: bool = False):
    env = dict(os.environ)
    env["DFC_PYTHON"] = sys.executable
    env.update(env_extra or {})
    argv = [BASH]
    if trace:
        argv.append("-x")
    argv += [_posix(SCRIPT), "--install-dir", _posix(root)]
    return subprocess.run(  # noqa: S603 - 固定参数，只跑仓库脚本
        argv, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env, check=False
    )


def test_parent_symlink_is_refused_before_any_delete(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    victim = outside / "nats-server"
    victim.write_text("outside-the-root", encoding="utf-8")
    root = tmp_path / "node"
    _build(root, ["bin/nats-server"], symlink_bin_to=outside)

    completed = _run(root)

    assert victim.is_file(), (
        "卸载顺着 `bin` 这一级符号链接删掉了安装目录之外的文件（D03）："
        + (completed.stdout or "")[-800:]
        + (completed.stderr or "")[-800:]
    )
    assert completed.returncode != 0, "存在符号链接父路径，卸载却给了成功退出码"
    assert "符号链接" in (completed.stderr or ""), (completed.stderr or "")[-800:]
    assert (root / "conf" / "node.token").is_file(), "conf 被删了"
    assert (root / "data").is_dir(), "data 被删了"


def test_lock_is_released_only_after_the_deletions(tmp_path: Path) -> None:
    root = tmp_path / "node"
    _build(root, ["bin/nats-server"])
    (root / "run" / "node.lock").write_text("", encoding="utf-8")

    # 本机 MSYS/Git bash 没有 flock；用一个只报「拿到了」的替身，让脚本走完加锁分支。
    fake_bin = tmp_path / "fakebin"
    fake_bin.mkdir()
    fake = fake_bin / "flock"
    fake.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(fake, 0o755)

    completed = _run(root, env_extra={"PATH": _posix(fake_bin) + ":" + os.environ.get("PATH", "")}, trace=True)

    assert completed.returncode == 0, (completed.stdout or "")[-800:] + (completed.stderr or "")[-800:]
    lines = (completed.stderr or "").splitlines()
    # bash -x 不打印重定向，`exec 9>>lock` 与 `exec 9>&-` 都显示成 `+ exec`：
    # 第 1 次是加锁，第 2 次是释放。
    execs = [index for index, line in enumerate(lines) if line.startswith("+ exec")]
    removes = [index for index, line in enumerate(lines) if line.startswith("+ rm -f")]
    assert len(execs) >= 2, "脚本没有走到「加锁→释放」两条路径：\n" + "\n".join(lines[:40])
    assert removes, "没有观察到删除动作，用例失去意义"
    assert execs[1] > removes[-1], (
        "互斥在删除完成之前就被释放了（D03）：start.sh 可以在删除过程中把组件拉起来\n"
        + "\n".join(lines[-25:])
    )
    assert not (root / "bin" / "nats-server").exists()
    assert (root / "conf" / "node.token").is_file(), "conf 被删了"
    assert (root / "data").is_dir(), "data 被删了"
    assert not (root / "ownership.json").exists()
