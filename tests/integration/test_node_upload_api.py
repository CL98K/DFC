"""D-234 / 契约 §9.13.3：节点文件上传的**分阶段**（staged）流程。

设计依据（逐条对应）：

- `docs/design/接口契约.md:1854` `POST /nodes/{id}/uploads`：只登记 + 预留预算，
  状态 `receiving`，**此阶段没有 SFTP**；同 `Idempotency-Key` 固定回放原回执，
  异内容 `409 idempotency.conflict`。
- `docs/design/接口契约.md:1855` `PUT …/{upload_id}/content`：`Content-Length` 必须
  精确等于声明 `size_bytes`，长度 + sha256 校验通过且本地暂存持久确认后才 `ready`；
  **不连 SFTP**；重复 / 并发 PUT 一律 409（即使字节相同）；中断不支持续传。
- `docs/design/接口契约.md:1856` `POST …/{upload_id}/complete`：必须 `ready`；先持久
  唯一 submission intent 与元数据审计，再 202 受理；**响应之前不做 SFTP**。
- `docs/design/接口契约.md:1857-1858` `GET /nodes/{id}/uploads` 与 `GET …/{upload_id}`：
  node 模块安全只读政策（仅「对应模块授权者」；AUDITOR 出厂只开 audit，见 §9.9.1），
  统一 404 `node.not_found`，不返回内容/物理根/临时路径。
- `docs/design/接口契约.md:1909-1915`：预算键全 `DFC_NODE_UPLOAD_*`（MAX_BYTES 硬上限、
  MAX_STAGING_BYTES、MAX_CONCURRENT、TIMEOUT 均必需）；提交只用原子 no-replace；
  既存目标 409 `node.upload_exists`（大小/hash 相同也不算成功）；状态闭集
  `receiving→ready→committed/failed/unknown`，`completed_at` 仅 committed/failed 赋值；
  `unknown` 必须保留证据且**禁止自动重发**；文件内容绝不进 DB/审计/日志。

验证边界：本机没有 `asyncssh`，投送层一律用内存假替身（`_FakeTransport`），
**真 SFTP 投送未验证**；Windows 目标机路径未覆盖。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from pathlib import Path
from typing import Any

import pytest

import support
from dfc.services.node import credentials as credential_service
from dfc.services.node import upload as upload_service
from dfc.store.pg import Database

API_PREFIX = "/api/v1"
AUDITOR_ACCOUNT = "upload_auditor"
AUDITOR_PASSWORD = "Upload#Auditor2026"
NODE_USERNAME = "root"
NODE_PASSWORD = "S3cret#NodePw"

UPLOAD_ROOT = "/srv/dfc-upload"
AUDIT_ACTION = "上传节点文件"


# --------------------------------------------------------------------------- 假传输


class _FakeTransport:
    """内存里的目标机文件系统。

    `gate` 用来把「投送」这一步卡住：用例据此证明 `complete` 的 202 确实在
    任何 SFTP 动作之前返回（契约 :1906）。
    """

    def __init__(
        self,
        files: dict[str, bytes] | None = None,
        *,
        realpaths: dict[str, str] | None = None,
        gate: asyncio.Event | None = None,
        fail_put: BaseException | None = None,
        windows: bool = False,
    ) -> None:
        self.files: dict[str, bytes] = dict(files or {})
        self.realpaths: dict[str, str] = dict(realpaths or {})
        self.directories: list[str] = []
        self.puts: list[tuple[str, int]] = []
        self.closed = False
        self.gate = gate
        self.fail_put = fail_put
        self._windows = windows

    @property
    def windows(self) -> bool:
        return self._windows

    async def realpath(self, path: str) -> str:
        return self.realpaths.get(path, path)

    async def ensure_dir(self, path: str) -> None:
        self.directories.append(path)

    async def put_file(self, target: str, source: Path) -> None:
        if self.gate is not None:
            await self.gate.wait()
        if self.fail_put is not None:
            raise self.fail_put
        payload = Path(source).read_bytes()
        self.files[target] = payload
        self.puts.append((target, len(payload)))

    async def commit_no_replace(self, temp: str, target: str) -> None:
        if target in self.files:
            raise upload_service.UploadExistsError(target)
        self.files[target] = self.files.pop(temp, b"")

    async def remove(self, path: str) -> None:
        self.files.pop(path, None)

    async def close(self) -> None:
        self.closed = True


class _TransportBook:
    """一个场景共享一份内存文件系统：多次请求看到同一台目标机。"""

    def __init__(
        self,
        files: dict[str, bytes] | None = None,
        *,
        realpaths: dict[str, str] | None = None,
        gate: asyncio.Event | None = None,
        fail_put: BaseException | None = None,
    ) -> None:
        self.transport = _FakeTransport(
            files, realpaths=realpaths, gate=gate, fail_put=fail_put
        )
        self.opened = 0

    async def open(self, *args: Any, **kwargs: Any) -> _FakeTransport:
        self.opened += 1
        return self.transport


# --------------------------------------------------------------------------- 造数帮手


async def _db(dsn: str) -> Database:
    database = Database(dsn, name="dfc-test-node-upload", min_size=1, max_size=2)
    await database.open()
    return database


async def _execute(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> None:
    database = await _db(dsn)
    try:
        await database.execute(sql, params)
    finally:
        await database.close()


async def _fetch_all(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    database = await _db(dsn)
    try:
        return await database.fetch_all(sql, params)
    finally:
        await database.close()


async def _fetch_one(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> Any:
    database = await _db(dsn)
    try:
        return await database.fetch_one(sql, params)
    finally:
        await database.close()


def _key() -> str:
    return str(uuid.uuid4())


async def _seed_node(
    dsn: str,
    node_id: str,
    ip: str,
    *,
    os_name: str = "linux",
    with_credentials: bool = True,
) -> str:
    """直插一个活跃节点行（0060 要求安装目录与两列凭据密文同时非空）。"""
    if with_credentials:
        username_cipher, password_cipher = credential_service.encrypt_pair(
            node_id=node_id,
            username=NODE_USERNAME,
            password=NODE_PASSWORD,
            keyring=support.KEYRING,
        )
    else:
        username_cipher = "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB"
        password_cipher = "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD"
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, os, install_dir, "
        "os_username_cipher, os_password_cipher) "
        "VALUES (%s, %s, %s, 'online', now(), %s, '/opt/dfc/nats', %s, %s)",
        (node_id, node_id, ip, os_name, username_cipher, password_cipher),
    )
    return node_id


def _configure(
    monkeypatch: pytest.MonkeyPatch,
    node_id: str,
    staging: Path,
    *,
    max_bytes: int = 1024,
    max_staging: int = 1024 * 1024,
    max_concurrent: int = 2,
) -> None:
    """写入一族部署期配置（服务层每次调用实时读环境）。

    取值必须落在《部署与运维》§3.1 的闭区间内（单文件 1..8388608、全局暂存
    1048576..268435456 且 ≥ 单文件、并发 1..16、时限 10..600 秒）；服务层现在
    对越界值直接 503，所以这里的默认值不能再用「8 字节」那种玩具额度。
    """
    staging.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv(
        upload_service.UPLOAD_ROOTS_ENV, json.dumps({node_id: [UPLOAD_ROOT]}, ensure_ascii=False)
    )
    monkeypatch.setenv(upload_service.UPLOAD_MAX_BYTES_ENV, str(max_bytes))
    monkeypatch.setenv(upload_service.UPLOAD_MAX_CONCURRENT_ENV, str(max_concurrent))
    monkeypatch.setenv(upload_service.UPLOAD_TIMEOUT_ENV, "30")
    monkeypatch.setenv(upload_service.UPLOAD_MAX_STAGING_BYTES_ENV, str(max_staging))
    monkeypatch.setenv(upload_service.UPLOAD_STAGING_ENV, str(staging))


async def _auditor_token(api: support.Api, admin: str) -> str:
    """用已就绪的超管 token 建一个审计员账号并登录。

    不能在这里再调一次 `api.ready_token()`：它会把超管口令从引导口令改成
    `support.ADMIN_READY_PASSWORD`，第二次调用用引导口令登录必然 401。
    """
    await api.create_user(admin, AUDITOR_ACCOUNT, role="auditor", password=AUDITOR_PASSWORD)
    return await api.login_token(AUDITOR_ACCOUNT, AUDITOR_PASSWORD)


async def _create(
    api: support.Api,
    token: str,
    node_id: str,
    *,
    path: str,
    payload: bytes,
    key: str | None = None,
    sha256: str | None = None,
    size_bytes: int | None = None,
) -> support.Response:
    body = {
        "path": path,
        "size_bytes": len(payload) if size_bytes is None else size_bytes,
        "sha256": hashlib.sha256(payload).hexdigest() if sha256 is None else sha256,
    }
    return await api.post(
        f"/nodes/{node_id}/uploads",
        token=token,
        body=body,
        idempotency_key=key or _key(),
    )


async def _put_content(
    api: support.Api,
    token: str,
    node_id: str,
    upload_id: str,
    payload: bytes,
) -> tuple[int, dict[str, Any] | None]:
    """PUT 原始字节：`support.Api` 只会发 JSON，这里退回原始 HTTP 客户端。"""
    response = await api._client.fetch(  # noqa: SLF001 - 只为发 octet-stream
        api.base_url + API_PREFIX + f"/nodes/{node_id}/uploads/{upload_id}/content",
        method="PUT",
        body=payload,
        headers={
            "Content-Type": "application/octet-stream",
            "Authorization": f"Bearer {token}",
        },
        raise_error=False,
    )
    raw = response.body.decode("utf-8", "replace") if response.body else ""
    envelope = json.loads(raw) if raw else None
    # 信封是 `{"code","message","data","err"}`：成功回执在 `data` 里、失败码在 `err` 里。
    return response.code, envelope


async def _complete(
    api: support.Api, token: str, node_id: str, upload_id: str, *, key: str | None = None
) -> support.Response:
    return await api.post(
        f"/nodes/{node_id}/uploads/{upload_id}/complete",
        token=token,
        body={},
        idempotency_key=key or _key(),
    )


async def _row(dsn: str, upload_id: str) -> Any:
    return await _fetch_one(
        dsn,
        "SELECT id, node_id, relative_path, size_bytes, sha256, state, completed_at, "
        "result_code FROM dfc_node_upload WHERE id = %s",
        (upload_id,),
    )


async def _upload_rows(dsn: str, node_id: str) -> list[Any]:
    return await _fetch_all(
        dsn, "SELECT id, state FROM dfc_node_upload WHERE node_id = %s ORDER BY created_at", (node_id,)
    )


def _staged(staging: Path, upload_id: str) -> Path:
    return staging / f"{upload_service._TEMP_PREFIX}{upload_id}{upload_service._TEMP_SUFFIX}"


def _run(scenario: Any, *args: Any) -> None:
    support.run(lambda: scenario(*args))


# --------------------------------------------------------------------------- 用例


async def _case_permissions(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-perm"
    await _seed_node(dsn, node_id, "10.9.5.1")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"hello"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        admin = await api.ready_token()
        auditor = await _auditor_token(api, admin)
        denied = await _create(api, auditor, node_id, path="logs/a.txt", payload=payload)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.json
        data = denied.data or {}
        # 契约 §9.7 / base.py `_check_permission`：403 的 data 形状是
        # `{module_id, action}`（旧 `{group_id, action_id}` 已废弃）。
        # `node` 是平台模块，`node.operate` 这类锁定动作不在空间动作词表里：
        # 声明 `NODE_OPERATE = ("node", "")` 的动作位为空串，`base.py` 走
        # 「平台模块 + 非 SUPER」分支，只回模块位、不回 action 键
        # （与 test_routes_perms_behavior.py `_assert_denied` 的口径一致）。
        assert data.get("module_id") == "node", data
        assert "action" not in data, data
        # 权限闸在读节点、开连接之前就拒绝
        assert book.opened == 0, book.opened
        assert await _upload_rows(dsn, node_id) == []

        # 读：node 模块安全只读政策（契约 :1857「仅 对应模块授权者」）。
        # 内置 super 恒可读；AUDITOR 出厂只开 audit 模块（§9.9.1 固定政策），
        # 所以在模块闸就被拒，data 只回模块位、不回 action 键。
        listing = await api.get(f"/nodes/{node_id}/uploads", token=admin)
        assert listing.status == 200, listing.raw
        assert listing.data == {"items": [], "total": 0, "page": 1, "size": 20}, listing.data

        denied_read = await api.get(f"/nodes/{node_id}/uploads", token=auditor)
        assert denied_read.status == 403, denied_read.raw
        assert denied_read.err == "auth.forbidden", denied_read.json
        read_data = denied_read.data or {}
        assert read_data.get("module_id") == "node", read_data
        assert "action" not in read_data, read_data


def test_upload_requires_super_and_reads_are_platform_only(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_permissions, api_db, monkeypatch, tmp_path / "staging")


async def _case_create_reserves(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-create"
    await _seed_node(dsn, node_id, "10.9.5.2")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"payload-bytes\n"
    digest = hashlib.sha256(payload).hexdigest()

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        response = await _create(api, token, node_id, path="bundle/pkg/app.tar", payload=payload)
        assert response.status == 201, response.raw
        data = response.data or {}
        assert set(data) == {
            "upload_id",
            "node_id",
            "path",
            "size_bytes",
            "sha256",
            "state",
            "created_at",
            "completed_at",
            "result_code",
        }, data
        assert data["path"] == "bundle/pkg/app.tar"
        assert data["size_bytes"] == len(payload)
        assert data["sha256"] == digest
        assert data["state"] == upload_service.STATE_RECEIVING
        assert data["completed_at"] is None and data["result_code"] is None

        # 只登记，不连目标机、不占暂存字节
        assert book.opened == 0, book.opened
        assert book.transport.files == {}, book.transport.files
        assert _staged(staging, data["upload_id"]).exists() is False
        row = await _row(dsn, data["upload_id"])
        assert row["state"] == upload_service.STATE_RECEIVING, row


def test_create_reserves_staging_without_touching_the_target(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_create_reserves, api_db, monkeypatch, tmp_path / "staging")


async def _case_create_idempotent(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-idem"
    await _seed_node(dsn, node_id, "10.9.5.3")
    _configure(monkeypatch, node_id, staging)
    monkeypatch.setattr(upload_service, "open_sftp_transport", _TransportBook().open)
    payload = b"same-body"
    key = _key()

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        first = await _create(api, token, node_id, path="a/b.bin", payload=payload, key=key)
        assert first.status == 201, first.raw
        again = await _create(api, token, node_id, path="a/b.bin", payload=payload, key=key)
        assert again.status == 201, again.raw
        assert (again.data or {})["upload_id"] == (first.data or {})["upload_id"]
        assert len(await _upload_rows(dsn, node_id)) == 1

        # 同一个 I 换内容 → 409，不产生第二行
        contested = await _create(api, token, node_id, path="a/other.bin", payload=payload, key=key)
        assert contested.status == 409, contested.raw
        assert contested.err == "idempotency.conflict", contested.json
        assert len(await _upload_rows(dsn, node_id)) == 1


def test_create_is_idempotent_and_rejects_a_different_declaration(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_create_idempotent, api_db, monkeypatch, tmp_path / "staging")


async def _case_content_checks(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-digest"
    await _seed_node(dsn, node_id, "10.9.5.4")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"hello"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="x/y.txt", payload=payload)
        upload_id = (created.data or {})["upload_id"]

        # 长度与声明不符（声明 5，实到 4）
        short_code, short_body = await _put_content(api, token, node_id, upload_id, b"hell")
        assert short_code == 400, short_body
        assert (short_body or {}).get("err") == "common.bad_param", short_body
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_RECEIVING
        assert _staged(staging, upload_id).exists() is False

        # 长度对但摘要不符
        wrong_code, wrong_body = await _put_content(api, token, node_id, upload_id, b"world")
        assert wrong_code == 400, wrong_body
        assert (wrong_body or {}).get("err") == "common.bad_param", wrong_body
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_RECEIVING
        assert _staged(staging, upload_id).exists() is False
        # 全程不连目标机
        assert book.opened == 0, book.opened


def test_content_requires_exact_length_and_digest(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_content_checks, api_db, monkeypatch, tmp_path / "staging")


async def _case_content_ready(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-ready"
    await _seed_node(dsn, node_id, "10.9.5.5")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"line-1\nline-2\n"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="ready/file.txt", payload=payload)
        upload_id = (created.data or {})["upload_id"]

        code, body = await _put_content(api, token, node_id, upload_id, payload)
        assert code == 202, body
        assert body.get("data") == {
            "upload_id": upload_id,
            "received_bytes": len(payload),
            "state": upload_service.STATE_READY,
        }, body
        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_READY, row
        assert _staged(staging, upload_id).read_bytes() == payload
        # 收字节阶段不碰目标机（契约 :1905）
        assert book.opened == 0, book.opened

        # 重复 / 并发 PUT 一律 409（即使字节相同）
        again_code, again_body = await _put_content(api, token, node_id, upload_id, payload)
        assert again_code == 409, again_body
        assert (again_body or {}).get("err") == "idempotency.conflict", again_body
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_READY


def test_content_becomes_ready_and_is_single_use(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_content_ready, api_db, monkeypatch, tmp_path / "staging")


async def _case_unsafe_paths(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-paths"
    await _seed_node(dsn, node_id, "10.9.5.6")
    _configure(monkeypatch, node_id, staging, max_bytes=8)
    monkeypatch.setattr(upload_service, "open_sftp_transport", _TransportBook().open)

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        for bad in ("/etc/passwd", "../escape.txt", "a/../../b.txt", "C:/win.ini", "~/.ssh/id"):
            response = await _create(api, token, node_id, path=bad, payload=b"ok")
            assert response.status == 400, (bad, response.raw)
            assert response.err == "common.bad_param", (bad, response.json)
        assert await _upload_rows(dsn, node_id) == []

        # 声明字节超过单文件上限 → 413，且不登记
        oversize = await _create(api, token, node_id, path="big.bin", payload=b"x" * 32)
        assert oversize.status == 413, oversize.raw
        assert oversize.err == "common.request_too_large", oversize.json
        assert await _upload_rows(dsn, node_id) == []


def test_create_rejects_unsafe_paths_and_oversize(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_unsafe_paths, api_db, monkeypatch, tmp_path / "staging")


async def _case_budgets(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-budget"
    await _seed_node(dsn, node_id, "10.9.5.7")
    # 单文件 1MiB、全局暂存 1MiB、并发 1：额度取设计下界（暂存不能再小），
    # 用 600KiB 的载荷把它撞满。
    half = 600 * 1024
    _configure(
        monkeypatch,
        node_id,
        staging,
        max_bytes=1024 * 1024,
        max_staging=1024 * 1024,
        max_concurrent=1,
    )
    monkeypatch.setattr(upload_service, "open_sftp_transport", _TransportBook().open)

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        first = await _create(api, token, node_id, path="a.bin", payload=b"1" * half)
        assert first.status == 201, first.raw

        # 并发用尽 → 409 node.control_conflict
        busy = await _create(api, token, node_id, path="b.bin", payload=b"12")
        assert busy.status == 409, busy.raw
        assert busy.err == "node.control_conflict", busy.json
        assert len(await _upload_rows(dsn, node_id)) == 1

        # 放开并发后看全局暂存预算：已占 600KiB，再来 600KiB > 1MiB → 413
        monkeypatch.setenv(upload_service.UPLOAD_MAX_CONCURRENT_ENV, "4")
        over_staging = await _create(api, token, node_id, path="c.bin", payload=b"2" * half)
        assert over_staging.status == 413, over_staging.raw
        assert over_staging.err == "common.request_too_large", over_staging.json
        assert len(await _upload_rows(dsn, node_id)) == 1

        # 预算内仍可登记
        ok = await _create(api, token, node_id, path="d.bin", payload=b"12")
        assert ok.status == 201, ok.raw


def test_create_enforces_staging_and_concurrency_budgets(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_budgets, api_db, monkeypatch, tmp_path / "staging")


async def _case_complete_then_deliver(
    dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path
) -> None:
    node_id = "node-upload-deliver"
    await _seed_node(dsn, node_id, "10.9.5.8")
    _configure(monkeypatch, node_id, staging)
    gate = asyncio.Event()
    book = _TransportBook(gate=gate)
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"delivered-bytes"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="bundle/app.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        code, _ = await _put_content(api, token, node_id, upload_id, payload)
        assert code == 202

        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw
        assert accepted.data == {"upload_id": upload_id, "state": upload_service.STATE_READY}, (
            accepted.data
        )
        # 202 返回时投送还没动、状态仍是 ready：受理与投送分离（契约 :1906）
        assert book.transport.puts == [], book.transport.puts
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_READY

        gate.set()
        await upload_service.wait_pending_deliveries(timeout=30)

        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_COMMITTED, row
        assert row["completed_at"] is not None, row
        assert row["result_code"] is None, row
        target = f"{UPLOAD_ROOT}/bundle/app.bin"
        assert book.transport.files[target] == payload, book.transport.files
        # 只在提交阶段连一次目标机，且不留临时文件
        assert book.opened == 1, book.opened
        assert [name for name in book.transport.files if name.startswith(f"{UPLOAD_ROOT}/bundle/.")] == []
        assert book.transport.closed is True
        assert _staged(staging, upload_id).exists() is False


def test_complete_only_accepts_then_delivers_in_background(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_complete_then_deliver, api_db, monkeypatch, tmp_path / "staging")


async def _case_complete_replay(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-replay"
    await _seed_node(dsn, node_id, "10.9.5.9")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"replay-body"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="r/x.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        await _put_content(api, token, node_id, upload_id, payload)

        key = _key()
        first = await _complete(api, token, node_id, upload_id, key=key)
        assert first.status == 202, first.raw
        replay = await _complete(api, token, node_id, upload_id, key=key)
        assert replay.status == 202, replay.raw
        assert (replay.data or {})["upload_id"] == upload_id

        await upload_service.wait_pending_deliveries(timeout=30)
        # 重放不产生第二次投送
        assert len(book.transport.puts) == 1, book.transport.puts
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_COMMITTED

        # 换一个 I 想再提交一次 → 409，不产生第二次副作用
        contested = await _complete(api, token, node_id, upload_id, key=_key())
        assert contested.status == 409, contested.raw
        assert contested.err == "idempotency.conflict", contested.json
        assert len(book.transport.puts) == 1, book.transport.puts


def test_complete_replay_and_conflicting_key(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_complete_replay, api_db, monkeypatch, tmp_path / "staging")


async def _case_complete_needs_ready(
    dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path
) -> None:
    node_id = "node-upload-notready"
    await _seed_node(dsn, node_id, "10.9.5.10")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="n/x.bin", payload=b"abc")
        upload_id = (created.data or {})["upload_id"]

        rejected = await _complete(api, token, node_id, upload_id)
        assert rejected.status == 409, rejected.raw
        assert rejected.err == "idempotency.conflict", rejected.json
        row = await _row(dsn, upload_id)
        assert row["state"] == upload_service.STATE_RECEIVING, row
        assert row["completed_at"] is None, row
        assert book.opened == 0, book.opened


def test_complete_requires_ready(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_complete_needs_ready, api_db, monkeypatch, tmp_path / "staging")


async def _case_existing_target(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-exists"
    await _seed_node(dsn, node_id, "10.9.5.11")
    _configure(monkeypatch, node_id, staging)
    target = f"{UPLOAD_ROOT}/keep/app.bin"
    book = _TransportBook({target: b"original"})
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"new-bytes"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="keep/app.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        await _put_content(api, token, node_id, upload_id, payload)
        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw

        await upload_service.wait_pending_deliveries(timeout=30)
        row = await _row(dsn, upload_id)
        # 既存目标不算成功：failed + node.upload_exists，且原字节一字不动
        assert row["state"] == upload_service.STATE_FAILED, row
        assert row["result_code"] == upload_service.EXISTS_ERROR, row
        assert row["completed_at"] is not None, row
        assert book.transport.files[target] == b"original", book.transport.files
        assert _staged(staging, upload_id).exists() is False


def test_existing_target_fails_without_overwrite(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_existing_target, api_db, monkeypatch, tmp_path / "staging")


async def _case_unknown(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-unknown"
    await _seed_node(dsn, node_id, "10.9.5.12")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook(fail_put=OSError("connection reset"))
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"unknown-body"

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="u/x.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        await _put_content(api, token, node_id, upload_id, payload)
        accepted = await _complete(api, token, node_id, upload_id)
        assert accepted.status == 202, accepted.raw

        await upload_service.wait_pending_deliveries(timeout=30)
        row = await _row(dsn, upload_id)
        # 结果不明：unknown + 无 completed_at + 保留暂存证据
        assert row["state"] == upload_service.STATE_UNKNOWN, row
        assert row["completed_at"] is None, row
        assert str(row["result_code"] or "").startswith("transport_"), row
        assert _staged(staging, upload_id).read_bytes() == payload
        assert len(book.transport.puts) == 0, book.transport.puts

        # 禁止自动重发：再等一轮也不会多一次投送尝试
        await upload_service.wait_pending_deliveries(timeout=5)
        assert book.opened == 1, book.opened
        assert len(book.transport.puts) == 0, book.transport.puts
        assert (await _row(dsn, upload_id))["state"] == upload_service.STATE_UNKNOWN


def test_unknown_delivery_keeps_staging_and_never_retries(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_unknown, api_db, monkeypatch, tmp_path / "staging")


async def _case_audit_metadata(dsn: str, monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    node_id = "node-upload-audit"
    await _seed_node(dsn, node_id, "10.9.5.13")
    _configure(monkeypatch, node_id, staging)
    book = _TransportBook()
    monkeypatch.setattr(upload_service, "open_sftp_transport", book.open)
    payload = b"secret-in-file-password=hunter2\n"
    digest = hashlib.sha256(payload).hexdigest()

    async with support.running_api(dsn, keyring=support.KEYRING) as api:
        token = await api.ready_token()
        created = await _create(api, token, node_id, path="audit/x.bin", payload=payload)
        upload_id = (created.data or {})["upload_id"]
        await _put_content(api, token, node_id, upload_id, payload)
        await _complete(api, token, node_id, upload_id)
        await upload_service.wait_pending_deliveries(timeout=30)

        rows = await _fetch_all(
            dsn,
            "SELECT action, masked_summary, change_summary::text AS summary FROM dfc_audit "
            "WHERE action = %s ORDER BY ts, id",
            (AUDIT_ACTION,),
        )
        assert rows, "上传全程必须有审计"
        kinds = {json.loads(row["summary"] or "{}").get("kind") for row in rows}
        assert upload_service.INTENT_KIND in kinds, kinds
        assert "node_upload_state" in kinds, kinds

        blob = " ".join(f"{row['masked_summary']} {row['summary']}" for row in rows)
        # 文件内容绝不进审计（契约 :1908）
        assert "hunter2" not in blob, blob
        assert payload.decode("utf-8").strip() not in blob, blob
        # 元数据在：路径 / 大小 / sha256 / 状态
        assert "audit/x.bin" in blob, blob
        assert str(len(payload)) in blob, blob
        assert digest in blob, blob
        assert "submitted" in blob, blob


def test_audits_metadata_only(
    api_db: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _run(_case_audit_metadata, api_db, monkeypatch, tmp_path / "staging")
