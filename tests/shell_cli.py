r"""在 bash 里跑「Windows 解释器 + 源包脚本」的 CLI 合同辅助。

为什么需要它：Windows 上 ``shutil.which("bash")`` 可能拿到 WSL 的
``C:\Windows\system32\bash.exe``（取决于 PATH），而 WSL 不认 ``C:\...`` 这种
Windows 路径，直接把 ``sys.executable`` 拼进 ``bash -c`` 会得到
``command not found`` → 127，把「退出码必须可被 shell 判别」的合同误判成失败。

这里的做法：
- 解释器与工作目录按**当前 bash 的口径**转换（WSL 用 ``wslpath -a``，MSYS/Cygwin
  用 ``cygpath -a``，都没有就原样）；
- 脚本与 ``--root`` 仍以 Windows 路径交给 ``python.exe``（Windows 程序只认这种口径）；
- 转换不到可执行形式时回退：把脚本复制到工作目录（复制时用转换后的源路径），再用
  bash 自带的 ``python3``/``python`` 以相对路径执行；
- 脚本经 stdin 喂给 ``bash -s``，不经过 ``bash -c`` 的 argv —— Windows→WSL 的
  命令行引号翻译会把多行脚本拆坏；最后一个命令用 ``exec``，退出码原样透传。
"""

from __future__ import annotations

from pathlib import Path
import subprocess

_TEMPLATE = """\
conv() {{
  if command -v wslpath >/dev/null 2>&1; then wslpath -a "$1"
  elif command -v cygpath >/dev/null 2>&1; then cygpath -a "$1"
  else printf '%s\\n' "$1"; fi
}}
py=$(conv {interpreter}) || py=
dir=$(conv {root}) || dir=
src=$(conv {script})
[ -n "$src" ] || src={script}
cd "$dir" 2>/dev/null || cd . || exit 126
if [ -n "$py" ] && [ -x "$py" ]; then
  exec "$py" {script} --root {root} {args}< /dev/null
fi
cp "$src" ./_cli_under_test.py 2>/dev/null || exit 127
for cand in python3 python; do
  cmd=$(command -v "$cand" 2>/dev/null) || continue
  [ -n "$cmd" ] && [ -s "$cmd" ] || continue
  exec "$cmd" ./_cli_under_test.py --root . {args}< /dev/null
done
echo "dfc-cli: bash({bash}) 里没有可用的 python（转换后=$py）" >&2
exit 127
"""


def _shq(text: str) -> str:
    """单引号包裹，内部单引号按 POSIX 惯例断开转义（路径含空格也安全）。"""
    return "'" + text.replace("'", "'\\''") + "'"


def run_python_cli(
    bash: str,
    interpreter: str | Path,
    script: Path,
    *args: str,
    root: Path,
) -> subprocess.CompletedProcess[str]:
    """``<interpreter> <script> --root <root> <args...>`` 在 ``bash`` 里执行并返回结果。"""
    body = _TEMPLATE.format(
        interpreter=_shq(str(interpreter)),
        script=_shq(str(script)),
        root=_shq(str(root)),
        args="".join(f"{_shq(item)} " for item in args),
        bash=_shq(bash),
    )
    # bytes 进 stdin：text 模式会把 "\n" 翻成 "\r\n"，WSL 的 bash 见 CR 直接语法错。
    done = subprocess.run(
        [bash, "-s"], input=body.encode("utf-8"), capture_output=True, check=False
    )
    return subprocess.CompletedProcess(
        done.args,
        done.returncode,
        done.stdout.decode("utf-8", "replace"),
        done.stderr.decode("utf-8", "replace"),
    )
