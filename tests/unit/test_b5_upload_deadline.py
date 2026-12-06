"""B5 / 审计 N08（dfc/services/node/upload.py）：投送链路的整体时限与「结果不明」处置。

两条必须成立的合同：

1. 约束 8「字节 / 并发 / 时限预算必须显式配置」——`timeout_seconds` 必须盖住整条投送
   链路（连接、建目录、两次 `realpath`、`commit_no_replace`、`close`），而不是只盖
   `put_file` 那一次传输。否则连接或 `realpath` 挂住会无限期占着投送槽位。
2. `deliver_upload` 的 docstring：「unknown 的语义：写入结果不明 ⇒ 保留暂存与证据，
   **不重发、不 rename、不删除**」。结果不明时不得再去目标机删临时名。
"""

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest

from dfc.services.node import upload


class _StubTransport:
    """只实现 `UploadTransport` 协议的最小替身，用来把某一步挂住/打挂。"""

    def __init__(self, *, hang: str = "", fail_put: BaseException | None = None) -> None:
        self.removed: list[str] = []
        self.closed = False
        self.committed_to: str | None = None
        self._hang = hang
        self._fail_put = fail_put

    async def realpath(self, path: str) -> str:
        if self._hang == "realpath":
            await asyncio.Event().wait()
        return path

    async def ensure_dir(self, path: str) -> None:
        if self._hang == "ensure_dir":
            await asyncio.Event().wait()

    async def put_file(self, remote: str, local: Path) -> None:
        if self._fail_put is not None:
            raise self._fail_put

    async def commit_no_replace(self, temp: str, final: str) -> None:
        if self._hang == "commit":
            await asyncio.Event().wait()
        self.committed_to = final

    async def remove(self, path: str) -> None:
        self.removed.append(path)

    async def close(self) -> None:
        self.closed = True


def _run_delivery(
    monkeypatch: pytest.MonkeyPatch,
    transport: _StubTransport,
    *,
    timeout_seconds: float = 30.0,
    tmp_path: Path | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]], _StubTransport, float]:
    finished: list[dict[str, Any]] = []
    staged = (tmp_path or Path.cwd()) / "staged.bin"

    async def _load_row(db: Any, node_id: str, upload_id: str, *, for_update: bool = False) -> dict[str, Any]:
        return {
            "id": upload_id,
            "node_id": node_id,
            "state": upload.STATE_READY,
            "relative_path": "sub/a.txt",
        }

    async def _find_intent(db: Any, upload_id: str) -> dict[str, Any]:
        return {"upload_id": upload_id}

    async def _load_alive_node(db: Any, node_id: str) -> dict[str, Any]:
        return {"id": node_id, "os": "linux", "ip": "10.0.0.9", "ssh_port": 22}

    async def _load_credentials(db: Any, node_id: str, *, keyring: Any = None) -> tuple[str, str]:
        return ("u", "p")

    async def _finish(db: Any, user: Any, **kwargs: Any) -> dict[str, Any]:
        finished.append(kwargs)
        return {
            "upload_id": kwargs["identifier"],
            "state": kwargs["state"],
            "result_code": kwargs["result_code"],
        }

    async def _factory(target: Any, **kwargs: Any) -> Any:  # noqa: ARG001
        return transport

    monkeypatch.setattr(upload, "_load_row", _load_row)
    monkeypatch.setattr(upload, "_find_intent", _find_intent)
    monkeypatch.setattr(upload.node_service, "load_alive_node", _load_alive_node)
    monkeypatch.setattr(upload.node_service, "load_credentials", _load_credentials)
    monkeypatch.setattr(upload, "_finish", _finish)
    monkeypatch.setattr(upload, "staging_path", lambda upload_id: staged)
    monkeypatch.setattr(upload, "upload_roots", lambda row: ["/srv/dfc/uploads"])
    monkeypatch.setattr(
        upload,
        "upload_budget",
        lambda: upload.UploadBudget(
            max_bytes=1024 * 1024,
            max_concurrent=2,
            timeout_seconds=timeout_seconds,
            max_staging_bytes=4 * 1024 * 1024,
        ),
    )
    monkeypatch.setattr(upload, "_is_local_node", lambda row: False)
    monkeypatch.setattr(upload, "_known_hosts", lambda: "/etc/dfc/known_hosts")

    # 外层再兜一个 5s 硬上限：修复前这里靠外层取消才收口（用例必须红，但不能挂死）
    started = time.monotonic()
    result = asyncio.run(
        asyncio.wait_for(upload.deliver_upload(None, "n1", "u1", transport_factory=_factory), timeout=5.0)
    )
    return result, finished, transport, time.monotonic() - started


def test_the_whole_delivery_is_bounded_by_the_configured_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`realpath` 挂住时，整体时限必须收口为 unknown，而不是无限期占着槽位。"""
    transport = _StubTransport(hang="realpath")

    result, finished, _, elapsed = _run_delivery(
        monkeypatch, transport, timeout_seconds=0.05, tmp_path=tmp_path
    )

    assert result["state"] == upload.STATE_UNKNOWN
    assert result["result_code"] == "transport_timeouterror"
    # 真正的判据：由配置的 0.05s 收口，而不是被外层 5s 取消（后者修复前也会「看起来通过」）
    assert elapsed < 1.0
    assert len(finished) == 1
    # 结果不明 ⇒ 保留暂存与证据
    assert finished[0]["keep_staging"] is True
    # 连接仍然被收掉（close 无副作用，不属于「对目标机再写一次」）
    assert transport.closed is True


def test_the_whole_delivery_is_bounded_when_directory_creation_hangs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`ensure_dir` 同样受整体时限约束（不只 `put_file` 有 wait_for）。"""
    transport = _StubTransport(hang="ensure_dir")

    result, _, _, elapsed = _run_delivery(
        monkeypatch, transport, timeout_seconds=0.05, tmp_path=tmp_path
    )

    assert result["state"] == upload.STATE_UNKNOWN
    assert elapsed < 1.0
    assert transport.closed is True


def test_the_whole_delivery_is_bounded_when_commit_hangs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`commit_no_replace`（落位的最后一步）超时也是 unknown，不是挂住。"""
    transport = _StubTransport(hang="commit")

    result, _, _, elapsed = _run_delivery(
        monkeypatch, transport, timeout_seconds=0.05, tmp_path=tmp_path
    )

    assert result["state"] == upload.STATE_UNKNOWN
    assert elapsed < 1.0
    assert transport.closed is True


def test_an_unknown_delivery_does_not_touch_the_target_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """写入结果不明时不得再去删目标端临时名（docstring：不重发、不 rename、不删除）。"""
    transport = _StubTransport(fail_put=ConnectionResetError("peer reset"))

    result, finished, _, _ = _run_delivery(monkeypatch, transport, tmp_path=tmp_path)

    assert result["state"] == upload.STATE_UNKNOWN
    assert result["result_code"] == "transport_connectionreseterror"
    assert finished[0]["keep_staging"] is True
    # 关键断言：没有对目标机的第二次动作
    assert transport.removed == []
    assert transport.closed is True


def test_a_successful_delivery_still_commits_without_extra_writes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """正向基线：整体时限不改变成功路径（无 remove、落到目标名、state=committed）。"""
    transport = _StubTransport()

    result, finished, _, _ = _run_delivery(monkeypatch, transport, tmp_path=tmp_path)

    assert result["state"] == upload.STATE_COMMITTED
    assert result["result_code"] is None
    assert transport.committed_to == "/srv/dfc/uploads/sub/a.txt"
    assert transport.removed == []
    assert finished[0]["keep_staging"] is False
