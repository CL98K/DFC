"""D-234 真机验证面：交互终端 PTY 与分阶段上传 SFTP（task-242）。

为什么单独一个文件：`tests/integration/test_node_terminal_ws.py` 与
`tests/integration/test_node_upload_api.py` 里的通道/传输层全部是替身
（`FakeChannel` / `_FakeTransport`），它们钉的是「控制面语义与顺序」，从来没跨过
asyncssh 去碰真 sshd、真 PTY、真 SFTP。差异文档把「真机 PTY / 真 SFTP」列为 D-234
最后的两个未验证面，本文件就是去打穿它们：

  a) 终端：真 sshd 上开 PTY → 命令输出回得来（含中文）→ 半汉字跨 chunk 由会话级
     增量解码器拼回（不是 U+FFFD）→ 每一帧原始输入逐字节落在 `dfc_audit.input_frame`
     → 关闭后 `dfc_node_terminal_session` 终态是 `closed` 且 `closed_at`/`close_reason` 有值。
  b) 上传：真 SFTP 传 ≥1 MiB → 落盘大小/摘要与源一致 → 同 upload_id 重放不产生第二份
     文件 → 目标已存在时按 no-replace 报 `node.upload_exists` 而不是覆盖。

设计依据：`docs/design/接口契约.md:1878-1879`（§9.13.2 帧与 ACK/resize/output）、
`:1904-1915`（§9.13.3 分阶段上传与 unknown）、
`docs/design/数织云DFC架构设计.md:4135`（终端输入完整写审计的例外）、
`docs/impl/文档与实现差异.md:70`（D-244 原帧通道）。

**默认跳过**：需要一台可达的 Linux 目标机与它的 known_hosts，CI 上没有，所以缺变量即
`pytest.skip` 并把「缺哪个变量 / 怎么给」写进理由。显式启用：

    export DFC_RM_SSH_HOST=172.21.214.16
    export DFC_RM_SSH_USER=xcl
    export DFC_RM_SSH_PASSWORD=111111
    export DFC_RM_INSTALL_DIR=/home/xcl/dfc/c1     # 目标机上已存在的安装归属目录
    export DFC_RM_KNOWN_HOSTS=.tmp/kh_c1           # 含该 host 的 known_hosts
    export DFC_RM_SSH_PORT=22                      # 可选，默认 22

变量给全但目标不可达 / 认证失败则 **fail（不是 skip）**：那说明验证面没跑成，
不能拿「跳过」冒充通过。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import posixpath
import uuid
from dataclasses import dataclass
from typing import Any

import pytest
from tornado.websocket import websocket_connect

import support

from dfc.common import timeutil
from dfc.services.node import credentials
from dfc.services.node import terminal
from dfc.services.node import upload as upload_service
from dfc.store.pg import Database


# --------------------------------------------------------------------------- #
# 真机参数：缺一个就跳过（理由写清缺什么、怎么给）
# --------------------------------------------------------------------------- #
REQUIRED_ENVS = (
    "DFC_RM_SSH_HOST",
    "DFC_RM_SSH_USER",
    "DFC_RM_SSH_PASSWORD",
    "DFC_RM_INSTALL_DIR",
    "DFC_RM_KNOWN_HOSTS",
)

TERMINAL_BUDGETS = {
    "DFC_NODE_TERMINAL_SESSION_SECONDS": "300",
    "DFC_NODE_TERMINAL_MAX_FRAMES": "32",
    "DFC_NODE_TERMINAL_MAX_FRAME_BYTES": "4096",
    "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES": "4",
    # 故意给小：真 sshd 的输出按这个粒度 read，才好在同一会话里看到多个 output 帧。
    "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES": "256",
    "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE": "2",
}

UPLOAD_BUDGETS = {
    "DFC_NODE_UPLOAD_MAX_BYTES": str(8 * 1024 * 1024),
    "DFC_NODE_UPLOAD_MAX_STAGING_BYTES": str(64 * 1024 * 1024),
    "DFC_NODE_UPLOAD_MAX_CONCURRENT": "2",
    "DFC_NODE_UPLOAD_TIMEOUT": "180",
}


@dataclass(frozen=True)
class Realmachine:
    host: str
    port: int
    user: str
    password: str
    install_dir: str
    known_hosts: str
    upload_root: str


@pytest.fixture(scope="module")
def realmachine() -> Realmachine:
    """真机参数；缺变量跳过（不是通过），变量齐了但连不上则 fail。"""
    missing = [name for name in REQUIRED_ENVS if not (os.environ.get(name) or "").strip()]
    if missing:
        pytest.skip(
            "真机验证面需要真实 Linux 目标机，以下环境变量未设置："
            + "、".join(missing)
            + "。真机链路（sshd + PTY + SFTP）无法在 CI 上伪造，"
            "既有的替身用例已覆盖控制面语义，这里只补真链路；"
            "启用方式见本文件模块 docstring（DFC_RM_SSH_HOST/USER/PASSWORD/INSTALL_DIR/KNOWN_HOSTS）"
        )
    host = os.environ["DFC_RM_SSH_HOST"].strip()
    known_hosts = os.environ["DFC_RM_KNOWN_HOSTS"].strip()
    if not os.path.isfile(known_hosts):
        pytest.fail(f"DFC_RM_KNOWN_HOSTS 指向的文件不存在：{known_hosts}（必须是含该主机公钥的 known_hosts）")
    install_dir = os.environ["DFC_RM_INSTALL_DIR"].strip()
    # 上传根必须是独立目录：`dfc/services/node/upload.py:240 upload_roots` 明确禁止
    # 复用安装目录 / 资源目录 / 数据目录（重叠即 503 common.not_ready）。所以默认取
    # 安装目录的同级兄弟目录，可用 DFC_RM_UPLOAD_ROOT 覆盖。
    upload_root = (os.environ.get("DFC_RM_UPLOAD_ROOT") or "").strip() or posixpath.join(
        posixpath.dirname(install_dir.rstrip("/")) or "/", "dfc-upload"
    )
    return Realmachine(
        host=host,
        port=int((os.environ.get("DFC_RM_SSH_PORT") or "22").strip()),
        user=os.environ["DFC_RM_SSH_USER"].strip(),
        password=os.environ["DFC_RM_SSH_PASSWORD"],
        install_dir=install_dir,
        known_hosts=known_hosts,
        upload_root=upload_root,
    )


@pytest.fixture
def real_env(monkeypatch, realmachine: Realmachine) -> Realmachine:
    """把真机参数接进控制面的部署配置：终端与上传都只认 `DFC_KNOWN_HOSTS`。"""
    monkeypatch.setenv(terminal.KNOWN_HOSTS_ENV, realmachine.known_hosts)
    for name, value in TERMINAL_BUDGETS.items():
        monkeypatch.setenv(name, value)
    for name, value in UPLOAD_BUDGETS.items():
        monkeypatch.setenv(name, value)
    staging = os.path.abspath(os.path.join(".tmp", "rm-staging"))
    os.makedirs(staging, exist_ok=True)
    monkeypatch.setenv("DFC_NODE_UPLOAD_STAGING_DIR", staging)
    return realmachine


# --------------------------------------------------------------------------- #
# 通用小工具
# --------------------------------------------------------------------------- #
def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-rm-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-rm-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-rm-list", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_value(dsn: str, sql: str, params: tuple = ()) -> Any:
    db = Database(dsn, name="dfc-test-rm-value", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_value(sql, params)
    finally:
        await db.close()


async def _seed_real_node(dsn: str, node_id: str, realmachine: Realmachine) -> None:
    """登记一台指向真机的节点：地址/端口/凭据全部来自节点行（真机链同一口径）。"""
    username_cipher, password_cipher = credentials.encrypt_pair(
        node_id=node_id,
        username=realmachine.user,
        password=realmachine.password,
        keyring=support.KEYRING,
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher, ssh_port)"
        " VALUES (%s, %s, %s, 'online', 1, 0, '1.0.0', %s, %s, %s,"
        " 'linux', 'amd64', %s, %s, %s, %s)",
        (
            node_id,
            f"真机节点 {node_id}",
            realmachine.host,
            timeutil.now(),
            timeutil.now(),
            timeutil.now(),
            realmachine.install_dir,
            username_cipher,
            password_cipher,
            realmachine.port,
        ),
    )


async def _ssh_run(realmachine: Realmachine, command: str) -> str:
    """另开一条 SSH 连接做独立核对（不经过被测控制面，避免自证）。"""
    import asyncssh

    async with asyncssh.connect(
        realmachine.host,
        port=realmachine.port,
        username=realmachine.user,
        password=realmachine.password,
        known_hosts=realmachine.known_hosts,
        client_keys=[],
        agent_path=None,
        preferred_auth=("password",),
        connect_timeout=15,
    ) as conn:
        result = await conn.run(command, check=False)
        if result.exit_status != 0:
            raise AssertionError(f"目标机命令失败（{result.exit_status}）：{command}\n{result.stderr}")
        return result.stdout


def _b64(payload: bytes) -> str:
    return base64.b64encode(payload).decode("ascii")


def _input_frame(seq: int, payload: bytes) -> dict[str, Any]:
    return {"type": "input", "seq": seq, "data": _b64(payload)}


class Client:
    def __init__(self, ws) -> None:
        self._ws = ws
        self.frames: list[dict[str, Any]] = []

    @property
    def close_code(self):
        return self._ws.close_code

    async def read(self, timeout: float = 15.0) -> dict[str, Any] | None:
        message = await asyncio.wait_for(self._ws.read_message(), timeout)
        if message is None:
            return None
        frame = json.loads(message)
        self.frames.append(frame)
        return frame

    async def read_until(self, kind: str, timeout: float = 15.0) -> dict[str, Any]:
        while True:
            frame = await self.read(timeout)
            if frame is None:
                raise AssertionError(f"连接已关闭，没等到 {kind} 帧；已收到 {self.frames}")
            if frame.get("type") == kind:
                return frame

    async def collect_output(self, *, until: str, timeout: float = 20.0) -> tuple[str, int]:
        """读到输出里出现 `until` 为止，返回（拼好的输出文本, output 帧数）。"""
        text = ""
        frames = 0
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            frame = await self.read(timeout)
            if frame is None:
                raise AssertionError(f"连接在拿到「{until}」前关闭；已收到输出 {text!r}")
            if frame.get("type") == "output":
                frames += 1
                text += frame["data"]
                if until in text:
                    return text, frames
            elif frame.get("type") == "closed":
                raise AssertionError(f"会话提前关闭：{frame}；已收到输出 {text!r}")
        raise AssertionError(f"等待输出「{until}」超时；已收到 {text!r}（{frames} 帧）")

    async def send(self, frame: dict[str, Any]) -> None:
        await self._ws.write_message(json.dumps(frame, ensure_ascii=False))

    def close(self) -> None:
        self._ws.close()


async def _connect(api: support.Api, ws_path: str, token: str) -> Client:
    url = api.base_url.replace("http://", "ws://", 1) + ws_path
    client = Client(await websocket_connect(url))
    await client.send({"type": "auth", "data": {"token": token}})
    return client


# --------------------------------------------------------------------------- #
# a) 交互终端：真 sshd + 真 PTY
# --------------------------------------------------------------------------- #
def test_terminal_pty_brings_real_output_and_audits_raw_frames(
    api_db: str, real_env: Realmachine
) -> None:
    realmachine = real_env

    async def scenario(api: support.Api, dsn: str) -> None:
        node_id = "node-rm-terminal"
        await _seed_real_node(dsn, node_id, realmachine)
        admin = await api.ready_token()

        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        assert created.status == 201, created.raw
        assert created.data["transport"] == "asyncssh-pty"
        session_id = created.data["session_id"]

        client = await _connect(api, created.data["ws_path"], admin)
        try:
            ready = await client.read_until("ready")
            assert ready["node_id"] == node_id

            # ① 中文输出：真 shell 的 echo 结果必须原样回来（PTY 是逐字节转发的）。
            #    注意 marker 不能以连续字面量出现在命令行里：PTY 会把输入回显回来，
            #    否则 `until` 会在「命令行回显」处提前命中，验证不到真实输出。
            #    这里用 shell 的相邻串拼接 `DFC-真机-"中文输出现场"`：回显里带引号，
            #    真实输出行才是连续的 `DFC-真机-中文输出现场`。
            first = 'echo DFC-真机-"中文输出现场"\n'.encode("utf-8")
            await client.send(_input_frame(1, first))
            text, first_frames = await client.collect_output(until="DFC-真机-中文输出现场")
            assert "DFC-真机-中文输出现场" in text, text
            assert 'DFC-真机-"中文输出现场"' in text, f"没看到命令行回显，说明输出链路异常：{text!r}"
            assert "\ufffd" not in text, f"中文输出出现替换字符（编码链路坏了）：{text!r}"
            assert first_frames >= 1

            # ② 半汉字跨 chunk：两个字节分两次 printf，中间隔 0.8s，
            #    真 sshd 必然把它们读成两个 chunk；只有会话级增量解码器才拼得回「汉」。
            #    marker 同样拆成 `DFC-SPLIT-"DONE"`，避免 `until` 命中命令行回显。
            second = (
                b"printf '\\346\\261'; sleep 0.8; printf '\\211'; echo; echo DFC-SPLIT-\"DONE\"\n"
            )
            await client.send(_input_frame(2, second))
            text2, second_frames = await client.collect_output(until="DFC-SPLIT-DONE")
            assert "汉" in text2, f"跨 chunk 的半个汉字没能拼回来：{text2!r}"
            assert "\ufffd" not in text2, f"跨 chunk 解码产生了替换字符：{text2!r}"
            # 两个 printf 之间隔了 0.8s，输出必然分成多个 chunk → 多个 output 帧。
            assert second_frames >= 2, f"跨 chunk 用例只收到 {second_frames} 个 output 帧：{text2!r}"

            # ③ ACK：每帧写入成功后回 ack，序号与输入帧对应。
            acks = [f["seq"] for f in client.frames if f.get("type") == "ack"]
            assert acks == [1, 2], f"ack 序号与输入帧不对应：{client.frames}"

            # ④ 会话行在活动期是 active。
            row = await _fetch_one(
                dsn,
                "SELECT state, created_by, closed_at, close_reason"
                " FROM dfc_node_terminal_session WHERE id = %s",
                (session_id,),
            )
            assert row is not None
            assert row["state"] == "active", row

            await client.send({"type": "close"})
            closed = await client.read_until("closed")
            assert closed["reason"] == terminal.REASON_CLIENT, closed
        finally:
            client.close()

        # ⑤ 关闭后会话终态正确。
        row = await _fetch_one(
            dsn,
            "SELECT state, closed_at, close_reason FROM dfc_node_terminal_session WHERE id = %s",
            (session_id,),
        )
        assert row is not None
        assert row["state"] == "closed", row
        assert row["closed_at"] is not None, row
        assert (row["close_reason"] or "") != "", row

        # ⑥ 审计：每一帧原始输入逐字节落库，且顺序与 seq 一致。
        rows = await _fetch_all(
            dsn,
            "SELECT input_frame, change_summary FROM dfc_audit"
            " WHERE action = %s AND target_id = %s ORDER BY ts, id",
            (terminal.ACTION_INPUT, node_id),
        )
        assert len(rows) == 2, f"输入帧审计条数不对：{len(rows)}（应为 2）"
        stored = [bytes(r["input_frame"]) for r in rows]
        assert stored == [first, second], (
            f"审计里的原始帧与发送内容不一致：\nstored={stored!r}\nsent={[first, second]!r}"
        )
        seqs = [int(r["change_summary"]["frame_seq"]) for r in rows]
        assert seqs == [1, 2], seqs

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# b) 上传：真 SFTP
# --------------------------------------------------------------------------- #
def test_upload_over_real_sftp_is_verified_and_never_overwrites(
    api_db: str, real_env: Realmachine
) -> None:
    realmachine = real_env
    payload = os.urandom(1024 * 1024 + 12345)  # ≥1 MiB，且有非对齐余数
    source_sha = hashlib.sha256(payload).hexdigest()
    other = os.urandom(4096)
    other_sha = hashlib.sha256(other).hexdigest()

    async def scenario(api: support.Api, dsn: str) -> None:
        node_id = "node-rm-upload"
        await _seed_real_node(dsn, node_id, realmachine)
        # 上传根来自部署配置（JSON：节点 id → 允许根列表），不来自请求。
        # 根必须独立于安装目录（`dfc/services/node/upload.py:240 upload_roots`），
        # 所以这里用 DFC_RM_UPLOAD_ROOT / 安装目录的同级兄弟目录，并在目标机上先建好。
        os.environ["DFC_NODE_UPLOAD_ROOTS"] = json.dumps({node_id: [realmachine.upload_root]})
        await _ssh_run(realmachine, f"mkdir -p {realmachine.upload_root}")
        try:
            admin = await api.ready_token()
            # 每次运行用一个独立子目录：否则上一轮留下的文件会让「目录里只有一份」的
            # 断言随运行次数变化（本条用例必须可重复跑）。
            run_dir = f"rm-{uuid.uuid4().hex}"
            relative = f"{run_dir}/payload.bin"
            remote_path = f"{realmachine.upload_root}/{relative}"
            key = str(uuid.uuid4())

            # ① 登记 → 收字节 → 受理
            created = await api.post(
                f"/nodes/{node_id}/uploads",
                token=admin,
                body={"path": relative, "size_bytes": len(payload), "sha256": source_sha},
                headers={"Idempotency-Key": key},
            )
            assert created.status == 201, created.raw
            upload_id = created.data["upload_id"]
            assert created.data["state"] == upload_service.STATE_RECEIVING

            put = await api._client.fetch(
                api.base_url + f"/api/v1/nodes/{node_id}/uploads/{upload_id}/content",
                method="PUT",
                body=payload,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Authorization": f"Bearer {admin}",
                },
                raise_error=False,
            )
            assert put.code == 202, put.body
            assert json.loads(put.body)["data"]["received_bytes"] == len(payload)

            accepted = await api.post(
                f"/nodes/{node_id}/uploads/{upload_id}/complete",
                token=admin,
                body={},
                headers={"Idempotency-Key": key},
            )
            assert accepted.status == 202, accepted.raw

            await upload_service.wait_pending_deliveries(timeout=180)

            row = await _fetch_one(
                dsn,
                "SELECT state, completed_at, result_code, size_bytes, sha256"
                " FROM dfc_node_upload WHERE id = %s",
                (upload_id,),
            )
            assert row is not None
            assert row["state"] == upload_service.STATE_COMMITTED, row
            assert row["completed_at"] is not None, row

            # ② 独立核对落盘结果（另开 SSH，不经被测代码）
            size_out = await _ssh_run(realmachine, f"stat -c %s {remote_path}")
            assert int(size_out.strip()) == len(payload), size_out
            sha_out = await _ssh_run(realmachine, f"sha256sum {remote_path}")
            assert sha_out.split()[0] == source_sha, sha_out

            # ③ 同 upload_id 重放：不产生第二份文件，也不再写一次
            replay = await api.post(
                f"/nodes/{node_id}/uploads",
                token=admin,
                body={"path": relative, "size_bytes": len(payload), "sha256": source_sha},
                headers={"Idempotency-Key": key},
            )
            assert replay.status == 201, replay.raw
            assert replay.data["upload_id"] == upload_id, "同 Idempotency-Key 应回放同一 upload_id"

            put_again = await api._client.fetch(
                api.base_url + f"/api/v1/nodes/{node_id}/uploads/{upload_id}/content",
                method="PUT",
                body=payload,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Authorization": f"Bearer {admin}",
                },
                raise_error=False,
            )
            assert put_again.code == 409, put_again.body
            assert json.loads(put_again.body)["err"] == upload_service.CONFLICT_ERROR

            complete_again = await api.post(
                f"/nodes/{node_id}/uploads/{upload_id}/complete",
                token=admin,
                body={},
                headers={"Idempotency-Key": key},
            )
            assert complete_again.status == 202, complete_again.raw
            await upload_service.wait_pending_deliveries(timeout=60)

            files = await _ssh_run(
                realmachine, f"ls -1 {realmachine.upload_root}/{run_dir} | grep -c . || true"
            )
            assert int(files.strip() or 0) == 1, f"重放后目录里出现了多份文件：{files!r}"
            sha_after_replay = await _ssh_run(realmachine, f"sha256sum {remote_path}")
            assert sha_after_replay.split()[0] == source_sha, sha_after_replay

            # ④ 目标已存在：no-replace 必须报冲突，原字节一字不动
            second = await api.post(
                f"/nodes/{node_id}/uploads",
                token=admin,
                body={"path": relative, "size_bytes": len(other), "sha256": other_sha},
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            assert second.status == 201, second.raw
            second_id = second.data["upload_id"]
            put_second = await api._client.fetch(
                api.base_url + f"/api/v1/nodes/{node_id}/uploads/{second_id}/content",
                method="PUT",
                body=other,
                headers={
                    "Content-Type": "application/octet-stream",
                    "Authorization": f"Bearer {admin}",
                },
                raise_error=False,
            )
            assert put_second.code == 202, put_second.body
            accepted_second = await api.post(
                f"/nodes/{node_id}/uploads/{second_id}/complete",
                token=admin,
                body={},
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            assert accepted_second.status == 202, accepted_second.raw
            await upload_service.wait_pending_deliveries(timeout=180)

            conflict_row = await _fetch_one(
                dsn,
                "SELECT state, completed_at, result_code FROM dfc_node_upload WHERE id = %s",
                (second_id,),
            )
            assert conflict_row is not None
            assert conflict_row["state"] == upload_service.STATE_FAILED, conflict_row
            assert conflict_row["result_code"] == upload_service.EXISTS_ERROR, conflict_row
            assert conflict_row["completed_at"] is not None, conflict_row

            sha_after_conflict = await _ssh_run(realmachine, f"sha256sum {remote_path}")
            assert sha_after_conflict.split()[0] == source_sha, (
                f"目标已存在时被覆盖了：期望 {source_sha}，实际 {sha_after_conflict}"
            )
            leftovers = await _ssh_run(
                realmachine,
                f"ls -1a {realmachine.upload_root}/{run_dir} | grep -c '^\\.dfc-upload-' || true",
            )
            assert int(leftovers.strip() or 0) == 0, f"冲突路径留下了临时文件：{leftovers!r}"
        finally:
            os.environ.pop("DFC_NODE_UPLOAD_ROOTS", None)

    _run(api_db, scenario)
