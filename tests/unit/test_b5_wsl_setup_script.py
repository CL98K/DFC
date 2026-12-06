"""B5 审计 D10：`scripts/e2e/wsl-node-setup.sh` 的预检 `|| true` 吞错。

审计原文（§15 D10）：`:24-28,58-65` 修 launcher/log symlink，`preflight || true`；
`scripts/e2e/wsl_node_e2e.py:389` 安装后人工 start…属于测试补偿/边界，不证明自然安装闭环。

缺陷：预检失败被 `|| true` 吞掉，脚本照样打印 `SETUP_OK`，调用方据此认为安装已通过验收。
修好后：预检非零 ⇒ 打印 `PREFLIGHT_RC`、`SETUP_FAILED` 并原样返回该退出码，不打印 `SETUP_OK`。

实际执行的是 Git bash（安装/降权命令用 shell 函数打桩，不碰真实系统目录）。
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "e2e" / "wsl-node-setup.sh"

BASH_CANDIDATES = (
    r"C:\Program Files\Git\bin\bash.exe",
    r"C:\Program Files (x86)\Git\bin\bash.exe",
    "/usr/bin/bash",
    "/bin/bash",
)


def _bash() -> str:
    for candidate in BASH_CANDIDATES:
        if os.path.exists(candidate):
            return candidate
    found = shutil.which("bash")
    if found:
        return found
    pytest.skip("没有可用的 bash")


PRELUDE = r"""
install() {
  local positional=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -o|-g|-m) shift 2 ;;
      *) positional+=("$1"); shift ;;
    esac
  done
  mkdir -p "$(dirname "${positional[-1]}")"
  cp "${positional[-2]}" "${positional[-1]}"
}
chown() { return 0; }
# 本机（Windows）不允许普通用户建符号链接，日志软链与 D10 无关，打桩跳过
ln() { return 0; }
runuser() {
  local rc="${FAKE_RUNUSER_RC:-0}"
  if [ "$rc" = "0" ]; then
    echo "PREFLIGHT OK: 12 项通过"
  else
    echo "PREFLIGHT FAIL: nats 不可达 / 证书缺失" >&2
  fi
  return "$rc"
}
"""


def _run_setup(tmp_path: Path, runuser_rc: int):
    import subprocess

    src = tmp_path / "src"
    src.mkdir()
    for name in ("start.sh", "stop.sh", "uninstall.sh"):
        (src / name).write_text("#!/bin/bash\nexit 0\n", encoding="utf-8", newline="\n")
    (src / "dfc_preflight.py").write_text("# fake\n", encoding="utf-8", newline="\n")

    target = tmp_path / "node"
    (target / "py").mkdir(parents=True)
    (target / "conf").mkdir()
    token = tmp_path / "node.token"
    token.write_text("tok-123", encoding="utf-8", newline="\n")

    prelude = tmp_path / "prelude.sh"
    prelude.write_text(PRELUDE, encoding="utf-8", newline="\n")

    env = dict(os.environ)
    env.update(
        {
            "SRC": src.as_posix(),
            "ROOT": target.as_posix(),
            "TOKEN_FILE": token.as_posix(),
            "CERT_DIR": (tmp_path / "certs").as_posix(),
            "RUNTIME_PY": "python3",
            "FAKE_RUNUSER_RC": str(runuser_rc),
            "PATH": os.environ.get("PATH", ""),
        }
    )
    env.pop("DFC_ENV", None)
    command = f'set -a; . "{prelude.as_posix()}"; . "{SCRIPT.as_posix()}"'
    proc = subprocess.run(
        [_bash(), "-c", command],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
    )
    return proc, target


def test_preflight_success_still_reports_setup_ok(tmp_path):
    proc, target = _run_setup(tmp_path, 0)
    out = proc.stdout + proc.stderr

    assert proc.returncode == 0, out
    assert "PREFLIGHT_RC=0" in out
    assert "SETUP_OK" in out
    assert (target / "conf" / "node.env").is_file()
    assert (target / "conf" / "node.token").read_text(encoding="utf-8") == "tok-123"


def test_preflight_failure_must_not_report_setup_ok(tmp_path):
    """RED 点：修复前预检失败仍 exit 0 且打印 SETUP_OK。"""
    proc, _target = _run_setup(tmp_path, 3)
    out = proc.stdout + proc.stderr

    assert proc.returncode == 3, f"预检失败没有传播退出码：{out}"
    assert "SETUP_OK" not in out, "预检失败仍宣称 SETUP_OK"
    assert "PREFLIGHT_RC=3" in out
    assert "SETUP_FAILED" in out


def test_preflight_invocation_has_no_error_swallowing():
    text = SCRIPT.read_bytes().decode("utf-8")
    lines = [line for line in text.splitlines() if "dfc_preflight.py" in line and line.lstrip().startswith("PRE=")]
    assert len(lines) == 1, lines
    assert "|| true" not in lines[0], "预检仍被 || true 吞错"
    assert text.rstrip().splitlines()[-1].strip() == "echo SETUP_OK"
    assert text.index('if [ "$PRE_RC" -ne 0 ]') < text.rindex("echo SETUP_OK"), \
        "SETUP_OK 必须在预检退出码判定之后"
