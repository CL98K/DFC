"""执行器侧预检：受信跑固定脚本 → 只信两字段结果（契约 §2.2 / 架构 :2.2）。

这次收口要区分三件事，而且**只有脚本自己能**给最后一件：

* 解释器在不在                          → 执行器按闭集候选找，找不到 `python_missing`；
* 脚本在不在、还是不是源包里那份        → `script_missing` / `hash_mismatch`；
* 环境到底合不合格（Python 版本、依赖）  → 脚本输出 `python_version` / `dependency_*`。

因此这里的断言全部是**离线**的：远程执行单点用注入的 `run_command` 换掉，不连 ssh /
WinRM、不连数据库、不碰真机。真实目标机上的 `python3` 解析与脚本退出码没有在真机验证过，
差异文档 §9.24 记着这一条。
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from dfc.services.node import executor, preflight, preflight_store


def _script_out(status: str, reason_code: str) -> str:
    return json.dumps({"status": status, "reason_code": reason_code})


class _Outcome:
    """`run_local` / `run_ssh` 的结果对象只需要这三个字段。"""

    def __init__(
        self,
        *,
        returncode: int = 0,
        stdout: str = "",
        stderr: str = "",
        timed_out: bool = False,
    ) -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr
        self.timed_out = timed_out


# -- 脚本 stdout 的解析：闭集、单行、恰好两个字段 -----------------------------


@pytest.mark.parametrize(
    ("status", "reason_code"),
    [("passed", "ok"), ("failed", "python_version"), ("unknown", "python_missing")],
)
def test_script_stdout_accepts_only_the_closed_set(status: str, reason_code: str) -> None:
    assert preflight.parse_script_stdout(_script_out(status, reason_code)) == {
        "status": status,
        "reason_code": reason_code,
    }


@pytest.mark.parametrize(
    "text",
    [
        "",
        "   ",
        "not json",
        _script_out("passed", "ok") + "\n" + _script_out("passed", "ok"),
        json.dumps({"status": "passed", "reason_code": "ok", "detail": "python 3.9"}),
        json.dumps({"status": "passed"}),
        json.dumps({"status": "passed", "reason_code": "python_too_old"}),
        json.dumps({"status": "failed", "reason_code": "ok"}),
        json.dumps({"status": 1, "reason_code": "ok"}),
        json.dumps(["passed", "ok"]),
    ],
)
def test_script_stdout_never_degrades_into_passed(text: str) -> None:
    assert preflight.parse_script_stdout(text) == {
        "status": "unknown",
        "reason_code": "invalid_result",
    }


def test_reported_block_ignores_extra_fields() -> None:
    """未知键忽略（前向兼容）：新客户端多报 checked_at/detail 仍按两字段收敛。"""
    block = preflight.normalize_report(
        {
            "status": "passed",
            "reason_code": "ok",
            "detail": "Python 3.11.4",
            "checked_at": "2026-01-01T00:00:00Z",
        }
    )
    assert block == {"status": "passed", "reason_code": "ok", "reported": True}


def test_reported_block_still_rejects_bad_required_fields() -> None:
    """忽略未知键不等于放宽必填与类型：status 缺失/取值非法仍 400。"""
    with pytest.raises(preflight.PreflightReportError) as excinfo:
        preflight.normalize_report({"reason_code": "ok", "detail": "x"})
    assert excinfo.value.field == "environment_check.status"


# -- 执行器自己的失败判定顺序 -------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        (
            {
                "interpreter_found": False,
                "script_present": True,
                "hash_matches": True,
            },
            {"status": "unknown", "reason_code": "python_missing"},
        ),
        (
            {
                "interpreter_found": True,
                "script_present": False,
                "hash_matches": True,
            },
            {"status": "unknown", "reason_code": "script_missing"},
        ),
        (
            {
                "interpreter_found": True,
                "script_present": True,
                "hash_matches": False,
            },
            {"status": "unknown", "reason_code": "hash_mismatch"},
        ),
        (
            {
                "interpreter_found": True,
                "script_present": True,
                "hash_matches": True,
                "timed_out": True,
            },
            {"status": "unknown", "reason_code": "timeout"},
        ),
        (
            {
                "interpreter_found": True,
                "script_present": True,
                "hash_matches": True,
                "returncode": 2,
            },
            {"status": "unknown", "reason_code": "invalid_result"},
        ),
        (
            {
                "interpreter_found": True,
                "script_present": True,
                "hash_matches": True,
                "returncode": 0,
                "stdout": _script_out("failed", "python_version"),
            },
            {"status": "failed", "reason_code": "python_version"},
        ),
    ],
)
def test_evaluate_probe_only_trusts_the_script_for_environment_codes(
    kwargs: dict[str, Any], expected: dict[str, str]
) -> None:
    assert preflight.evaluate_probe(**kwargs) == expected


# -- 固定命令的闭集：路径只能当参数，不能拼出任意 shell -----------------------


def test_probe_command_shape_is_closed() -> None:
    command = executor.probe_command("/opt/dfc", "/usr/bin/python3")
    assert command == "/usr/bin/python3 /opt/dfc/py/dfc_preflight.py"
    assert executor.assert_probe_command(command) == command
    for bad in (
        "/usr/bin/python3 /opt/dfc/py/dfc_preflight.py; id",
        "python3 /opt/dfc/py/dfc_preflight.py",
        "/usr/bin/python3 /opt/dfc/py/dfc_preflight.py --env X=1",
        "/usr/bin/python3 /opt/dfc/run.sh",
    ):
        with pytest.raises(executor.ExecutorError) as excinfo:
            executor.assert_probe_command(bad)
        assert excinfo.value.code == "os.command_rejected"


@pytest.mark.parametrize("install_dir", ["/opt/dfc", "/srv/a-b_c/d1", "/opt/dfc/"])
def test_probe_dir_accepts_plain_absolute_dirs(install_dir: str) -> None:
    assert executor.probe_dir_usable(install_dir) is not None


@pytest.mark.parametrize(
    "install_dir",
    [None, "", "relative/dir", "/opt/my dfc", "/opt/dfc'", "/opt/dfc/../etc", "/opt//dfc"],
)
def test_probe_dir_rejects_anything_it_cannot_quote_safely(install_dir: str | None) -> None:
    assert executor.probe_dir_usable(install_dir) is None


# -- 注入式探针：解释器顺序、短路、结论收敛 ----------------------------------


def test_probe_skips_windows_and_unusable_dirs_without_running_anything() -> None:
    calls: list[str] = []

    async def run_command(command: str) -> _Outcome:
        calls.append(command)
        return _Outcome()

    import asyncio

    assert (
        asyncio.run(executor.run_preflight_probe("/opt/dfc", windows=True, run_command=run_command))
        is None
    )
    assert (
        asyncio.run(
            executor.run_preflight_probe("/opt/my dfc", windows=False, run_command=run_command)
        )
        is None
    )
    assert calls == []


def test_probe_tries_interpreters_in_order_and_stops_at_the_first_success() -> None:
    import asyncio

    commands: list[str] = []

    async def run_command(command: str) -> _Outcome:
        commands.append(command)
        if len(commands) < 3:
            return _Outcome(returncode=127, stderr="python3: command not found")
        return _Outcome(returncode=0, stdout=_script_out("passed", "ok"))

    report = asyncio.run(
        executor.run_preflight_probe("/opt/dfc", windows=False, run_command=run_command)
    )
    assert report == {"status": "passed", "reason_code": "ok"}
    assert commands[:2] == [
        f"{interpreter} /opt/dfc/py/dfc_preflight.py"
        for interpreter in executor.PREFLIGHT_INTERPRETERS[:2]
    ]
    assert len(commands) == 3


def test_probe_stops_at_a_script_problem_instead_of_hunting_for_python() -> None:
    import asyncio

    commands: list[str] = []

    async def run_command(command: str) -> _Outcome:
        commands.append(command)
        return _Outcome(
            returncode=2,
            stderr="No such file or directory: '/opt/dfc/py/dfc_preflight.py'",
        )

    report = asyncio.run(
        executor.run_preflight_probe("/opt/dfc", windows=False, run_command=run_command)
    )
    assert report == {"status": "unknown", "reason_code": "script_missing"}
    assert len(commands) == 1, "脚本不在就换解释器没有意义"


def test_probe_reports_python_missing_only_after_the_whole_closed_set() -> None:
    import asyncio

    async def run_command(command: str) -> _Outcome:
        return _Outcome(returncode=127, stderr="bash: python3: command not found")

    report = asyncio.run(
        executor.run_preflight_probe("/opt/dfc", windows=False, run_command=run_command)
    )
    assert report == {"status": "unknown", "reason_code": "python_missing"}


# -- 落库：只收闭集，且校验口径与上报块一致 ----------------------------------


@pytest.mark.parametrize(
    ("status", "reason_code"),
    [("passed", "ok"), ("failed", "python_version"), ("unknown", "python_missing")],
)
def test_store_accepts_the_closed_pairs(status: str, reason_code: str) -> None:
    # 合法组合不抛即通过（返回值是规范化后的 (status, reason_code)）。
    assert preflight_store._validate(status, reason_code) == (status, reason_code)


@pytest.mark.parametrize(
    ("status", "reason_code"),
    [
        ("passed", "python_version"),
        ("failed", "ok"),
        ("unknown", "made_up"),
        ("ok", "passed"),
    ],
)
def test_store_rejects_broken_pairs(status: str, reason_code: str) -> None:
    with pytest.raises(preflight_store.PreflightStoreError):
        preflight_store._validate(status, reason_code)


# -- 执行器的落库入口：只有装完/升级成功才探，探针失败不翻转终态 -------------


def _operation(kind: str = "install") -> dict[str, Any]:
    return {
        "id": "op-1",
        "kind": kind,
        "node_id": "node-1",
        "install_dir": "/opt/dfc",
    }


def test_persist_preflight_ignores_kinds_that_do_not_put_a_bundle_on_the_host() -> None:
    import asyncio

    async def scenario() -> None:
        for kind in ("uninstall", "start", "upgrade_package"):
            assert (
                await executor._persist_preflight(
                    object(),
                    _operation(kind),
                    target={"address": "10.0.0.5", "os": "linux", "transport": "ssh", "port": 22},
                    username="u",
                    password="p",
                    config=executor.ExecutorConfig(),
                    node_row=None,
                )
                is None
            )

    asyncio.run(scenario())


def test_persist_preflight_skips_windows_targets_instead_of_guessing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    async def fail_probe(*args: Any, **kwargs: Any) -> Any:  # pragma: no cover - 不该被调用
        raise AssertionError("Windows 目标不该进入探针")

    monkeypatch.setattr(executor, "run_preflight_probe", fail_probe)

    async def scenario() -> None:
        assert (
            await executor._persist_preflight(
                object(),
                _operation(),
                target={
                    "address": "10.0.0.6",
                    "os": "windows",
                    "transport": "winrm",
                    "port": 5986,
                },
                username="u",
                password="p",
                config=executor.ExecutorConfig(),
                node_row=None,
            )
            is None
        )

    asyncio.run(scenario())


def test_persist_preflight_saves_the_script_verdict(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    saved: dict[str, Any] = {}

    async def fake_probe(install_dir, *, windows, run_command):
        assert install_dir == "/opt/dfc"
        assert windows is False
        return {"status": "failed", "reason_code": "dependency_version"}

    async def fake_save(conn, node_id, *, status, reason_code, checked_at=None):
        saved.update(
            {"node_id": node_id, "status": status, "reason_code": reason_code}
        )
        return {"persisted": True}

    monkeypatch.setattr(executor, "run_preflight_probe", fake_probe)
    monkeypatch.setattr(executor.preflight_store, "save", fake_save)

    async def scenario() -> Any:
        return await executor._persist_preflight(
            object(),
            _operation("upgrade"),
            target={"address": "10.0.0.5", "os": "linux", "transport": "ssh", "port": 22},
            username="u",
            password="p",
            config=executor.ExecutorConfig(),
            node_row=None,
        )

    assert asyncio.run(scenario()) == {"persisted": True}
    assert saved == {
        "node_id": "node-1",
        "status": "failed",
        "reason_code": "dependency_version",
    }


def test_persist_preflight_never_flips_a_successful_install_on_storage_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    async def fake_probe(install_dir, *, windows, run_command):
        return {"status": "passed", "reason_code": "ok"}

    async def boom(*args: Any, **kwargs: Any):
        raise RuntimeError("dfc_node_preflight 表还没迁移")

    monkeypatch.setattr(executor, "run_preflight_probe", fake_probe)
    monkeypatch.setattr(executor.preflight_store, "save", boom)

    async def scenario() -> Any:
        return await executor._persist_preflight(
            object(),
            _operation(),
            target={"address": "10.0.0.5", "os": "linux", "transport": "ssh", "port": 22},
            username="u",
            password="p",
            config=executor.ExecutorConfig(),
            node_row=None,
        )

    assert asyncio.run(scenario()) is None
