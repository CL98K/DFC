"""D-234 落盘通道判定与「落位失败分类」的单测（task-107）。

对齐的设计条款：

- `docs/design/接口契约.md` §9.13.3「提交原子性」：只允许「经确认支持的原子
  no-replace rename」或「经验证同文件系统的原子 hardlink no-replace」；目标端能力
  或同文件系统事实不能证明则**不提交**。
- `docs/design/数织云DFC架构设计.md:1547`：文件上传由 `dfc-api` 有界暂存后经已验证
  SFTP 写入独立预置上传根，**不覆盖**。

这里刻意不碰数据库与真实 SSH：判定函数与失败分类是纯函数/单对象，
注入替身就能覆盖全部拒绝路径。
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from dfc.common import errors
from dfc.services.node import upload


# --------------------------------------------------------------------------- #
# 替身
# --------------------------------------------------------------------------- #
class _FakeResult:
    def __init__(self, exit_status: int, stderr: str = "", stdout: str = "") -> None:
        self.exit_status = exit_status
        self.stderr = stderr
        self.stdout = stdout


class _FakeConnection:
    """只记录「目标端跑了哪条命令」与返回码，不连任何主机。"""

    def __init__(self, result: _FakeResult) -> None:
        self.result = result
        self.commands: list[str] = []
        self.closed = False

    async def run(self, command: str, check: bool = False) -> _FakeResult:  # noqa: ARG002
        self.commands.append(command)
        return self.result

    def close(self) -> None:
        self.closed = True


class _FakeSftp:
    def __init__(self) -> None:
        self.removed: list[str] = []

    async def remove(self, path: str) -> None:
        self.removed.append(path)


def _transport(result: _FakeResult, *, windows: bool) -> tuple[upload.SftpUploadTransport, _FakeConnection, _FakeSftp]:
    connection = _FakeConnection(result)
    sftp = _FakeSftp()
    return upload.SftpUploadTransport(connection, sftp, windows=windows), connection, sftp


def _force_local(monkeypatch: pytest.MonkeyPatch, value: bool) -> None:
    monkeypatch.setattr(upload, "_is_local_node", lambda row: value)


# --------------------------------------------------------------------------- #
# 1) 通道判定
# --------------------------------------------------------------------------- #
def test_plan_landing_sends_a_local_node_to_the_hardlink_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    _force_local(monkeypatch, True)
    plan = upload.plan_landing({"id": "n1", "os": "linux", "ip": "127.0.0.1"})
    assert plan.channel == upload.CHANNEL_LOCAL_HARDLINK
    assert plan.windows is False
    # 本机硬链接通道由 `local_landing` 直接 `os.link`，不经任何 shell
    assert plan.commit_command("/r/tmp.part", "/r/a.txt") == ""


def test_plan_landing_sends_a_remote_node_to_the_sftp_channel(monkeypatch: pytest.MonkeyPatch) -> None:
    _force_local(monkeypatch, False)
    plan = upload.plan_landing({"id": "n2", "os": "linux", "ip": "10.0.0.7"})
    assert plan.channel == upload.CHANNEL_SFTP_COMMIT
    assert plan.commit_command("/r/tmp.part", "/r/a.txt") == "ln -T -- /r/tmp.part /r/a.txt"


def test_plan_landing_gives_windows_targets_the_mklink_command(monkeypatch: pytest.MonkeyPatch) -> None:
    _force_local(monkeypatch, False)
    plan = upload.plan_landing({"id": "n3", "os": "Windows", "ip": "10.0.0.8"})
    assert plan.channel == upload.CHANNEL_SFTP_COMMIT
    assert plan.windows is True
    assert plan.commit_command(r"C:\up\tmp.part", r"C:\up\a.txt") == (
        'cmd /c mklink /H "C:\\up\\a.txt" "C:\\up\\tmp.part"'
    )


def test_plan_landing_local_windows_node_still_reports_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    _force_local(monkeypatch, True)
    plan = upload.plan_landing({"id": "n4", "os": "windows", "ip": "127.0.0.1"})
    assert plan.channel == upload.CHANNEL_LOCAL_HARDLINK
    assert plan.windows is True


@pytest.mark.parametrize("os_name", [None, "", "   ", "freebsd", "darwin", "Windows NT"])
def test_plan_landing_refuses_an_unprovable_target_os(
    monkeypatch: pytest.MonkeyPatch, os_name: Any
) -> None:
    """OS 不在 linux/windows：既不知道发 `ln` 还是 `mklink /H`，就不许猜一个发出去。"""
    _force_local(monkeypatch, False)
    with pytest.raises(errors.ApiError) as excinfo:
        upload.plan_landing({"id": "n5", "os": os_name, "ip": "10.0.0.9"})
    assert excinfo.value.err == "common.not_ready"
    assert "不提交" in str(excinfo.value)
    assert "os" in str(excinfo.value)


# --------------------------------------------------------------------------- #
# 2) 目标端失败分类
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("detail", "verdict"),
    [
        ("File exists", "exists"),
        ("ln: failed to create hard link '/u/.dfc-upload-1.part' => '/u/a.txt': File exists", "exists"),
        ("Cannot create a file when that file already exists.", "exists"),
        ("ln: failed to create hard link '/u/.dfc-upload-1.part' => '/u/a.txt': Invalid cross-device link", "unsupported"),
        ("ln: failed to create hard link: Operation not permitted", "unsupported"),
        ("The parameter is incorrect. NTFS hard links are not supported here.", "unsupported"),
        ("ln: 不支持硬链接", "unsupported"),
        ("The system cannot find the file specified.", "unknown"),
        ("", "unknown"),
        ("   ", "unknown"),
    ],
)
def test_classify_commit_failure(detail: str, verdict: str) -> None:
    assert upload.classify_commit_failure(detail) == verdict


# --------------------------------------------------------------------------- #
# 3) `commit_no_replace`：三类结果各自的落点
# --------------------------------------------------------------------------- #
def test_commit_no_replace_removes_the_temp_name_after_a_successful_link() -> None:
    transport, connection, sftp = _transport(_FakeResult(0), windows=False)
    asyncio.run(transport.commit_no_replace("/u/.dfc-upload-1.part", "/u/a.txt"))
    assert connection.commands == ["ln -T -- /u/.dfc-upload-1.part /u/a.txt"]
    assert sftp.removed == ["/u/.dfc-upload-1.part"]


def test_commit_no_replace_uses_mklink_for_windows_targets() -> None:
    transport, connection, sftp = _transport(_FakeResult(0), windows=True)
    asyncio.run(transport.commit_no_replace(r"C:\u\.dfc-upload-1.part", r"C:\u\a.txt"))
    assert connection.commands == [
        'cmd /c mklink /H "C:\\u\\a.txt" "C:\\u\\.dfc-upload-1.part"'
    ]
    assert sftp.removed == [r"C:\u\.dfc-upload-1.part"]


def test_commit_no_replace_reports_an_existing_target_as_a_conflict() -> None:
    transport, _connection, sftp = _transport(_FakeResult(1, "File exists"), windows=False)
    with pytest.raises(upload.UploadExistsError):
        asyncio.run(transport.commit_no_replace("/u/.dfc-upload-1.part", "/u/a.txt"))
    # 目标已存在时连临时名都不动（残留由运维按前缀清理，不擅自删）
    assert sftp.removed == []


def test_commit_no_replace_refuses_cross_device_without_copy_fallback() -> None:
    detail = "ln: failed to create hard link '/mnt/a/.dfc-upload-1.part' => '/mnt/b/a.txt': Invalid cross-device link"
    transport, _connection, sftp = _transport(_FakeResult(1, detail), windows=False)
    with pytest.raises(errors.ApiError) as excinfo:
        asyncio.run(transport.commit_no_replace("/mnt/b/.dfc-upload-1.part", "/mnt/b/a.txt"))
    assert excinfo.value.err == "common.not_ready"
    message = str(excinfo.value)
    assert "不提交" in message
    assert "不退化" in message
    # 关键：不偷偷换成可覆盖 rename / 复制，也不删临时文件
    assert sftp.removed == []


def test_commit_no_replace_keeps_failing_closed_on_an_unreadable_failure() -> None:
    transport, _connection, _sftp = _transport(_FakeResult(1, "The system cannot find the file specified."), windows=True)
    with pytest.raises(errors.ApiError) as excinfo:
        asyncio.run(transport.commit_no_replace(r"C:\u\.dfc-upload-1.part", r"C:\u\a.txt"))
    assert excinfo.value.err == "common.not_ready"
    assert "本次上传未生效" in str(excinfo.value)


# --------------------------------------------------------------------------- #
# 4) `deliver_upload` 把「通道判定不了」记成 failed（未写入，不是 unknown）
# --------------------------------------------------------------------------- #
def test_deliver_upload_marks_failed_when_the_channel_cannot_be_decided(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    finished: list[dict[str, Any]] = []

    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {"id": upload_id, "node_id": node_id, "state": upload.STATE_READY, "relative_path": "a/b.txt"}

    async def _find_intent(db: Any, upload_id: str) -> dict[str, Any]:
        return {"upload_id": upload_id}

    async def _load_alive_node(db: Any, node_id: str) -> dict[str, Any]:
        return {"id": node_id, "os": "", "ip": "10.0.0.9"}

    async def _finish(db: Any, user: Any, **kwargs: Any) -> dict[str, Any]:
        finished.append(kwargs)
        return {"upload_id": kwargs["identifier"], "state": kwargs["state"], "result_code": kwargs["result_code"]}

    monkeypatch.setattr(upload, "_load_row", _load_row)
    monkeypatch.setattr(upload, "_find_intent", _find_intent)
    monkeypatch.setattr(upload.node_service, "load_alive_node", _load_alive_node)
    monkeypatch.setattr(upload, "_finish", _finish)
    monkeypatch.setattr(upload, "staging_path", lambda upload_id: Path("staged.bin"))
    _force_local(monkeypatch, False)

    result = asyncio.run(upload.deliver_upload(None, "n1", "u1"))

    assert result["state"] == upload.STATE_FAILED
    assert result["result_code"] == "common.not_ready"
    assert len(finished) == 1
    # 一个字节都没写：丢弃暂存，绝不记 unknown（unknown 是「结果不明」）
    assert finished[0]["keep_staging"] is False
    assert finished[0]["state"] == upload.STATE_FAILED
