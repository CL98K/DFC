"""执行期资源物化的严格路径（D-210）。

生产路径只留一条：`store.get_version` → 受控线程里 `materialize_module.materialize`。
本文件锁死四件事：

1. 三档失败（行缺失 / 越权 / 载荷损坏）各有自己的闭集错误码、文案与毒清单 `reason`
   令牌，不能共用一句 `common.internal_error`；
2. 载荷损坏内部再按 `ResourceError.kind` 分档（缺载荷 / 指纹不符 / 字节数不符）；
3. 卸载通道不可用时 **fail-closed**（503），绝不回落到在事件循环里同步做；
4. 生产路径不再识别 `store.materialize_version` 的替身（假物化通道已删）。

全部用假 DB 与假物化句柄，不连 PostgreSQL。
"""

from __future__ import annotations

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import execution_inputs as ei
from dfc.runtime.resources import store as resource_store

PAYLOAD = b"a,b\n1,2\n"
GOOD_SHA = resource_store.digest(PAYLOAD)


# --------------------------------------------------------------------------- #
# 假对象
# --------------------------------------------------------------------------- #
class _FakeDb:
    """够 `_db_like` 认的假 DB：`fetch_all` 空、`fetch_one` 按给定行为返回或抛出。"""

    def __init__(self, *, row: Any = None, exc: BaseException | None = None) -> None:
        self.row = row
        self.exc = exc
        self.calls: list[tuple[str, tuple]] = []

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        return []

    async def fetch_one(self, sql: str, params: Any = ()) -> dict[str, Any] | None:
        self.calls.append((sql, tuple(params)))
        if self.exc is not None:
            raise self.exc
        return self.row


class _SetDb(_FakeDb):
    """带一份冻结资源集的假 DB（给 `ensure_lease_inputs` 的毒清单用）。"""

    MEMBER = {"binding_id": "bind_1", "resource_id": "res_1", "version_id": "ver_1"}

    async def fetch_one(self, sql: str, params: Any = ()) -> dict[str, Any] | None:
        self.calls.append((sql, tuple(params)))
        if self.exc is not None:
            raise self.exc
        if "dfc_execution_resource_scope" in sql:
            return {"active_set_id": "set_1"}
        if "dfc_execution_resource_set" in sql:
            return {
                "id": "set_1",
                "members": json.dumps([self.MEMBER]),
                "manifest_sha256": "m" * 64,
            }
        return None


class _PermissionDenied(Exception):
    """psycopg `InsufficientPrivilege` 的形状（只用 sqlstate 判）。"""

    sqlstate = "42501"


def _version(**over: Any) -> SimpleNamespace:
    base: dict[str, Any] = {
        "id": "ver_1",
        "resource_id": "res_1",
        "payload": PAYLOAD,
        "sha256": GOOD_SHA,
        "size_bytes": len(PAYLOAD),
        "columns": '["a","b"]',
    }
    base.update(over)
    return SimpleNamespace(**base)


def _handle(**over: Any) -> SimpleNamespace:
    base: dict[str, Any] = {
        "resource_id": "res_1",
        "version_id": "ver_1",
        "digest": "f" * 64,
        "size_bytes": len(PAYLOAD),
        "artifact_bytes": len(PAYLOAD),
        "row_count": 1,
        "columns": ("a", "b"),
        "mmap_path": "",
        "close": lambda: None,
    }
    base.update(over)
    return SimpleNamespace(**base)


def _materialize(
    db: Any, *, directory: str = ".", keep: bool = False
) -> dict[str, Any]:
    return asyncio.run(
        ei._materialize_offloaded(
            db, "res_1", version_id="ver_1", directory=directory, keep=keep
        )
    )


def _poison_of(exc: BaseException) -> str:
    """走生产同一条 `_reason_of`，等价于写进毒清单 `reason` 的那段文本。"""
    return ei._reason_of(exc)


# --------------------------------------------------------------------------- #
# 1. 行缺失
# --------------------------------------------------------------------------- #
def test_missing_version_row_fails_as_row_missing() -> None:
    with pytest.raises(ApiError) as info:
        _materialize(_FakeDb(row=None))

    err = info.value
    assert err.err == "resource.version_not_found"
    assert err.err == ei.ERR_VERSION_MISSING
    assert err.http_status == 404
    assert "被清理" in err.message
    reason = _poison_of(err)
    assert reason.startswith(err.message)
    assert ei.REASON_VERSION_MISSING in reason


# --------------------------------------------------------------------------- #
# 2. 越权
# --------------------------------------------------------------------------- #
def test_db_permission_denied_fails_as_forbidden() -> None:
    with pytest.raises(ApiError) as info:
        _materialize(_FakeDb(exc=_PermissionDenied("permission denied for table x")))

    err = info.value
    assert err.err == "resource.materialize_forbidden"
    assert err.err == ei.ERR_FORBIDDEN
    assert err.http_status == 403
    assert "越权" in err.message
    assert ei.REASON_FORBIDDEN in _poison_of(err)


def test_store_auth_forbidden_is_translated_to_forbidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _forbidden(*_args: Any, **_kwargs: Any) -> None:
        raise ApiError("auth.forbidden")

    monkeypatch.setattr(resource_store, "get_version", _forbidden)

    with pytest.raises(ApiError) as info:
        _materialize(_FakeDb(row=None))

    assert info.value.err == ei.ERR_FORBIDDEN
    assert ei.REASON_FORBIDDEN in _poison_of(info.value)


# --------------------------------------------------------------------------- #
# 3. 载荷损坏（三种 kind 各不相同）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("payload", "sha256", "size_bytes", "kind", "snippet"),
    [
        (None, GOOD_SHA, len(PAYLOAD), "missing_payload", "缺少载荷"),
        (PAYLOAD, "0" * 64, len(PAYLOAD), "checksum_mismatch", "登记指纹不符"),
        (PAYLOAD, GOOD_SHA, len(PAYLOAD) + 7, "size_mismatch", "字节数与登记不符"),
    ],
)
def test_corrupt_payload_kinds_are_distinguishable(
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes | None,
    sha256: str,
    size_bytes: int,
    kind: str,
    snippet: str,
) -> None:
    version = _version(payload=payload, sha256=sha256, size_bytes=size_bytes)

    async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
        return version

    monkeypatch.setattr(resource_store, "get_version", _get_version)

    with pytest.raises(ei.MaterializeFailure) as info:
        _materialize(_FakeDb(row=None))

    err = info.value
    assert err.err == ei.ERR_CORRUPT
    assert err.http_status == 500
    assert snippet in err.message
    assert err.reason == f"{ei.REASON_CORRUPT}:{kind}"
    assert err.reason in _poison_of(err)


def test_corrupt_kinds_never_share_one_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    messages: set[str] = set()
    reasons: set[str] = set()
    sha_bad = "0" * 64
    for payload, sha, size in (
        (None, GOOD_SHA, len(PAYLOAD)),
        (PAYLOAD, sha_bad, len(PAYLOAD)),
        (PAYLOAD, GOOD_SHA, len(PAYLOAD) + 7),
    ):
        version = _version(payload=payload, sha256=sha, size_bytes=size)

        async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
            return version

        monkeypatch.setattr(resource_store, "get_version", _get_version)
        with pytest.raises(ei.MaterializeFailure) as info:
            _materialize(_FakeDb(row=None))
        messages.add(info.value.message)
        reasons.add(info.value.reason)

    assert len(messages) == 3, messages
    assert len(reasons) == 3, reasons


def test_materialize_decode_failure_is_corrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    def _decode_boom(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("utf-8 解不开")

    monkeypatch.setattr(ei.materialize_module, "materialize", _decode_boom)

    async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
        return _version()

    monkeypatch.setattr(resource_store, "get_version", _get_version)

    with pytest.raises(ei.MaterializeFailure) as info:
        _materialize(_FakeDb(row=None))

    assert info.value.err == ei.ERR_CORRUPT
    assert info.value.reason == f"{ei.REASON_CORRUPT}:decode"
    assert "解码" in info.value.message


def test_materialize_artifact_io_failure_is_corrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _disk_full(*_args: Any, **_kwargs: Any) -> Any:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(ei.materialize_module, "materialize", _disk_full)

    async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
        return _version()

    monkeypatch.setattr(resource_store, "get_version", _get_version)

    with pytest.raises(ei.MaterializeFailure) as info:
        _materialize(_FakeDb(row=None))

    assert info.value.err == ei.ERR_CORRUPT
    assert info.value.reason == f"{ei.REASON_CORRUPT}:artifact_io"
    assert "落盘" in info.value.message


# --------------------------------------------------------------------------- #
# 4. 卸载不可用 → fail-closed
# --------------------------------------------------------------------------- #
def test_offload_unavailable_fails_closed_without_touching_materialize(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    dead = ThreadPoolExecutor(max_workers=1)
    dead.shutdown(wait=True)
    monkeypatch.setattr(ei, "_IO_EXECUTOR", dead)

    touched: list[int] = []

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        touched.append(1)
        raise AssertionError("卸载不可用时不许在事件循环里同步物化")

    monkeypatch.setattr(ei.materialize_module, "materialize", _boom)

    async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
        return _version()

    monkeypatch.setattr(resource_store, "get_version", _get_version)

    with pytest.raises(ei.MaterializeFailure) as info:
        _materialize(_FakeDb(row=None), directory=str(tmp_path))

    err = info.value
    assert err.err == "resource.offload_unavailable"
    assert err.err == ei.ERR_OFFLOAD_UNAVAILABLE
    assert err.http_status == 503
    assert err.reason == ei.REASON_OFFLOAD_UNAVAILABLE
    assert err.reason in _poison_of(err)
    assert touched == []


def test_run_io_rejects_shutdown_executor(monkeypatch: pytest.MonkeyPatch) -> None:
    dead = ThreadPoolExecutor(max_workers=1)
    dead.shutdown(wait=True)
    monkeypatch.setattr(ei, "_IO_EXECUTOR", dead)

    with pytest.raises(ei.MaterializeFailure) as info:
        asyncio.run(ei._run_io(lambda: 1))

    assert info.value.err == ei.ERR_OFFLOAD_UNAVAILABLE


# --------------------------------------------------------------------------- #
# 5. 假物化通道已删：store 层替身不再被识别
# --------------------------------------------------------------------------- #
def test_store_level_double_is_not_recognised_any_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert not hasattr(ei, "_ORIGINAL_MATERIALIZE_VERSION")

    hits: list[int] = []

    async def _bomb(*_args: Any, **_kwargs: Any) -> Any:
        hits.append(1)
        raise AssertionError("生产路径不该再认 store 层的 materialize_version 替身")

    monkeypatch.setattr(resource_store, "materialize_version", _bomb)
    monkeypatch.setattr(ei.materialize_module, "materialize", lambda *a, **k: _handle())

    async def _get_version(*_args: Any, **_kwargs: Any) -> Any:
        return _version()

    monkeypatch.setattr(resource_store, "get_version", _get_version)

    summary = _materialize(_FakeDb(row=None))

    assert summary["digest"] == "f" * 64
    assert summary["path"] == ""
    assert hits == []


# --------------------------------------------------------------------------- #
# 6. 毒清单里的 reason 可判定（子进程原样拼进错误文案）
# --------------------------------------------------------------------------- #
def test_poison_manifest_reason_carries_forbidden_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    async def _forbidden(*_args: Any, **_kwargs: Any) -> None:
        raise ApiError("auth.forbidden")

    monkeypatch.setattr(resource_store, "get_version", _forbidden)

    db = _SetDb()
    with pytest.raises(ei.MaterializeFailure) as info:
        asyncio.run(
            ei.ensure_lease_inputs(
                db,
                execution_id="ex_1",
                step_id="st_1",
                attempt=1,
                epoch=0,
                directory=str(tmp_path),
                sweep=False,
            )
        )
    assert info.value.err == ei.ERR_FORBIDDEN

    path = ei.manifest_path(
        execution_id="ex_1", step_id="st_1", attempt=1, epoch=0, directory=str(tmp_path)
    )
    manifest = ei.StepInputManifest.load(path)
    assert manifest.ok is False
    assert "无法准备输入" in manifest.reason
    assert ei.REASON_FORBIDDEN in manifest.reason
