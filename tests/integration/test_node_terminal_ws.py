"""D-234（交互终端半）：节点交互终端 —— 独立 WS + 每帧先审计后转发。

覆盖设计：`docs/design/接口契约.md:693-694`（路由表）、`:1831-1835`（§9.13.2 正文）、
`docs/design/数织云DFC架构设计.md:1463`（§9.5.x 远程维护与固定入口）、
`:3953-3974`（§A.1.6.2 `dfc_node_terminal_session` DDL）、
`docs/impl/文档与实现差异.md:33-37`（D-234）。

本文件逐条钉住 task-145 的 11 条硬性约束：
 ① 终端由 dfc-api 自己的会话直连节点，不经 worker —— 用假 AsyncSSH 适配器断言
    `terminal.asyncssh_channel` 是唯一出口，且只有一条连接；
 ② `node.operate` super-only —— 普通账号 403 `auth.forbidden`；
 ③ 目标地址/账号/凭据/目录/命令都不由调用方指定 —— 请求体出现即 400 `common.bad_param`，
    连接参数全部来自节点登记行（本文件用真 `encrypt_pair` 造密文，断言适配器拿到的
    正是解密后的明文，且明文不进库、不进审计、不留在会话对象上）；
 ④ 必须校验 host key —— 由执行器/上传同一套 `DFC_KNOWN_HOSTS` 缺省即拒（REASON_KNOWN_HOSTS
    见服务层用例）；host key 类异常折成「主机身份校验失败」并 fail closed；
 ⑤ 独立 WS，不挂 `/api/v1/ws` —— 路由为 `/api/v1/node-terminal/{id}`；
 ⑥ **每帧先持久化审计、确认落库后再转发** —— 假通道的 `write()` 里用另一条连接查
    `dfc_audit`，查不到就让转发失败（顺序颠倒时本组用例必红，反证见报告）；
 ⑦ 鉴权/权限/节点身份/审计任一失效立即关 —— 过期、断线、审计失败、凭据失败各一例；
 ⑧ 输出只转发不落盘 —— 断言输出帧内容正确且库里/审计里都没有它；
 ⑨ 断线不重连不重放 —— 断言适配器工厂只被调用一次、通道只关一次；
 ⑩ 不宣称「审计即隔离」—— `notice` 与 `audit_is_not_isolation` 字段语义断言；
 ⑪ 非 Linux 明确拒 —— 400 `node.platform_unsupported`。

会话状态闭集里没有设计 DDL 注释之外的新值：受理时 `opening`，连上目标后 `active`，
关掉后 `closed`（连目标失败记 `failed`）。这与设计文字「会话登记，关闭后只留审计」一致，
但设计 DDL 注释未写明 `opening/active` 的推进时序，属于实现补充，已在报告里列为 delta。

断言里出现的错误码都是既有登记码（本任务不新增 `node.terminal_*`）：
`auth.forbidden` 403 / `common.bad_param` 400 / `node.platform_unsupported` 400 /
`node.not_found` 404 / `common.not_ready` 503。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import zlib
from datetime import timedelta
from typing import Any

import pytest
from tornado.websocket import websocket_connect

import support

from dfc.common import timeutil
from dfc.common.ids import new_id
from dfc.services.auth import audit as audit_service
from dfc.services.node import credentials
from dfc.services.node import terminal
from dfc.store.pg import Database


# --------------------------------------------------------------------------- #
# 环境预算：六个键全部必填（服务层无兜底默认，缺一个就 503）
# --------------------------------------------------------------------------- #
KNOWN_HOSTS_ENV = terminal.KNOWN_HOSTS_ENV
BUDGET_ENVS = (
    "DFC_NODE_TERMINAL_SESSION_SECONDS",
    "DFC_NODE_TERMINAL_MAX_FRAMES",
    "DFC_NODE_TERMINAL_MAX_FRAME_BYTES",
    "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES",
    "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES",
    "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE",
)
BUDGET_VALUES = {
    "DFC_NODE_TERMINAL_SESSION_SECONDS": "120",
    "DFC_NODE_TERMINAL_MAX_FRAMES": "32",
    "DFC_NODE_TERMINAL_MAX_FRAME_BYTES": "4096",
    "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES": "4",
    "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES": "1024",
    "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE": "2",
}
PLAINTEXT_USER = "root"
PLAINTEXT_PASSWORD = "Node#S3cret1"


@pytest.fixture(autouse=True)
def _terminal_env(monkeypatch, tmp_path):
    """六个预算键 + 一个真实存在的 known_hosts 文件（不接受首次连接自动信任）。"""
    for name in BUDGET_ENVS:
        monkeypatch.setenv(name, BUDGET_VALUES[name])
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("[127.0.0.1]:22 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIterminal\n", encoding="utf-8")
    monkeypatch.setenv(KNOWN_HOSTS_ENV, str(known_hosts))
    return known_hosts


# --------------------------------------------------------------------------- #
# 通用小工具
# --------------------------------------------------------------------------- #
def _run(api_db: str, monkeypatch, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db, monkeypatch)

    support.run(_main)


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-term-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-term-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _fetch_value(dsn: str, sql: str, params: tuple = ()) -> Any:
    db = Database(dsn, name="dfc-test-term-value", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_value(sql, params)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    """由节点 ID 派生稳定 IP（内置 hash() 带进程盐，会撞 `uq_node_ip`）。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.41.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(
    dsn: str,
    node_id: str,
    *,
    os_name: str = "linux",
    arch: str = "amd64",
    status: str = "online",
    install_dir: str = "/opt/dfc/nats",
    username_cipher: str = "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
    password_cipher: str = "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
) -> None:
    await _execute(
        dsn,
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            status,
            "1.0.0",
            timeutil.now(),
            timeutil.now(),
            timeutil.now(),
            os_name,
            arch,
            install_dir,
            username_cipher,
            password_cipher,
        ),
    )


async def _seed_node_with_credentials(dsn: str, node_id: str, **kwargs) -> None:
    """用真实信封加密（同一 keyring）造凭据，服务层才解得开。"""
    username_cipher, password_cipher = credentials.encrypt_pair(
        node_id=node_id,
        username=PLAINTEXT_USER,
        password=PLAINTEXT_PASSWORD,
        keyring=support.KEYRING,
    )
    await _seed_node(
        dsn, node_id, username_cipher=username_cipher, password_cipher=password_cipher, **kwargs
    )


async def _seed_session(
    dsn: str,
    *,
    session_id: str,
    node_id: str,
    user_id: str,
    state: str = "opening",
    ttl_seconds: int = 120,
) -> None:
    now = timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_node_terminal_session (id, node_id, created_by, state,"
        " created_at, expires_at) VALUES (%s, %s, %s, %s, %s, %s)",
        (session_id, node_id, user_id, state, now, now + timedelta(seconds=ttl_seconds)),
    )


async def _admin_row(dsn: str) -> dict[str, Any]:
    row = await _fetch_one(
        dsn,
        "SELECT id, account, name, role FROM dfc_user WHERE account = %s",
        (support.ADMIN_ACCOUNT,),
    )
    assert row is not None, "引导超管未创建（api_db 夹具应先 bootstrap）"
    return row


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _input_frame(seq: int, text: str) -> dict[str, Any]:
    return {"type": "input", "seq": seq, "data": _b64(text)}


def _ws_url(api: support.Api, ws_path: str) -> str:
    return api.base_url.replace("http://", "ws://", 1) + ws_path


# --------------------------------------------------------------------------- #
# 假 AsyncSSH 适配器：不真的连目标
# --------------------------------------------------------------------------- #
class FakeHostKeyError(Exception):
    """类型名里带 HostKey —— 服务层据此折成「主机身份校验失败」。"""


class FakeChannel:
    def __init__(self, *, probe=None) -> None:
        self.written = bytearray()
        self.resizes: list[tuple[int, int]] = []
        self.close_calls = 0
        self.on_output = None
        self._probe = probe

    async def write(self, data: bytes) -> None:
        if self._probe is not None:
            # 关键：转发之前先确认这一帧的审计已经落库；查不到就让转发失败。
            await self._probe(bytes(data))
        self.written.extend(data)

    async def resize(self, cols: int, rows: int) -> None:
        self.resizes.append((cols, rows))

    async def close(self) -> None:
        self.close_calls += 1


def _install_factory(monkeypatch, channel: FakeChannel, calls: list[dict[str, Any]], *, error=None):
    async def _factory(**kwargs: Any) -> FakeChannel:
        calls.append(kwargs)
        channel.on_output = kwargs.get("on_output")
        if error is not None:
            raise error
        return channel

    monkeypatch.setattr(terminal, "asyncssh_channel", _factory)
    return _factory


def _audit_probe(dsn: str, observed: list[int] | None = None):
    """转发钩子：用另一条连接查 `dfc_audit` 里本帧的摘要。

    默认直接断言（转发前查不到就失败）；给了 `observed` 时只记录当次查到的行数，
    由用例在转发完成后统一断言 —— 这样「顺序被调换」会红在一条写明原因的断言上，
    而不是红在内部的异常吞并链里。
    """

    async def _probe(data: bytes) -> None:
        digest = hashlib.sha256(data).hexdigest()
        found = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit"
            " WHERE action = %s AND change_summary->>'frame_sha256' = %s",
            (terminal.ACTION_INPUT, digest),
        )
        count = int(found or 0)
        if observed is not None:
            observed.append(count)
            return
        assert count >= 1, (
            "转发前必须先落库本帧审计（约束⑥：先审计、确认落库、再转发）"
            f"：digest={digest} 查不到 {terminal.ACTION_INPUT} 记录"
        )

    return _probe


class FailingAudit:
    """审计写不进去（模拟库挂了/权限没了）。"""

    def __init__(self) -> None:
        self.calls = 0

    async def record_for(self, *args: Any, **kwargs: Any) -> None:
        self.calls += 1
        raise RuntimeError("audit unavailable")


# --------------------------------------------------------------------------- #
# WS 客户端小包装
# --------------------------------------------------------------------------- #
class Client:
    def __init__(self, ws) -> None:
        self._ws = ws
        self.frames: list[dict[str, Any]] = []

    @property
    def close_code(self):
        return self._ws.close_code

    @property
    def close_reason(self):
        return self._ws.close_reason

    async def read(self, timeout: float = 8.0) -> dict[str, Any] | None:
        message = await asyncio.wait_for(self._ws.read_message(), timeout)
        if message is None:
            return None
        frame = json.loads(message)
        self.frames.append(frame)
        return frame

    async def read_until(self, kind: str, timeout: float = 8.0) -> dict[str, Any]:
        while True:
            frame = await self.read(timeout)
            if frame is None:
                raise AssertionError(f"连接已关闭，没等到 {kind} 帧；已收到 {self.frames}")
            if frame.get("type") == kind:
                return frame

    async def send(self, frame: dict[str, Any]) -> None:
        await self._ws.write_message(json.dumps(frame, ensure_ascii=False))

    def close(self) -> None:
        self._ws.close()


async def _connect(api: support.Api, ws_path: str, token: str) -> Client:
    client = Client(await websocket_connect(_ws_url(api, ws_path)))
    await client.send({"type": "auth", "data": {"token": token}})
    return client


async def _wait_until(predicate, *, timeout: float = 8.0, what: str = "条件") -> Any:
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while True:
        value = await predicate()
        if value:
            return value
        if loop.time() > deadline:
            raise AssertionError(f"等待超时：{what}")
        await asyncio.sleep(0.05)


async def _session_row(dsn: str, session_id: str) -> dict[str, Any] | None:
    return await _fetch_one(
        dsn,
        "SELECT id, node_id, created_by, state, created_at, expires_at, closed_at,"
        " close_reason FROM dfc_node_terminal_session WHERE id = %s",
        (session_id,),
    )


# --------------------------------------------------------------------------- #
# 1) 受理请求：不接受任何连接覆盖字段（约束③）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("host", "10.0.0.9"),
        ("ip", "10.0.0.9"),
        ("port", 2222),
        ("username", "root"),
        ("password", "hunter2"),
        ("known_hosts", "/etc/ssh/ssh_known_hosts"),
        ("cwd", "/root"),
        ("command", "id"),
    ],
)
def test_create_session_rejects_connection_overrides(api_db, monkeypatch, field, value):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        # 节点故意不存在：字段检查必须发生在查节点之前，否则就成了 404。
        response = await api.post(
            "/nodes/nd-term-forbidden/terminal-sessions", token=admin, body={field: value}
        )
        assert response.status == 400, response.raw
        assert response.err == "common.bad_param", response.json
        assert field in response.message, response.message
        assert "节点登记" in response.message, response.message
        # 没有落任何会话行
        count = await _fetch_value(dsn, "SELECT count(*) FROM dfc_node_terminal_session")
        assert int(count) == 0

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2) 权限：node.operate 只给超级用户（约束②）
# --------------------------------------------------------------------------- #
def test_create_session_rejects_non_super(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        await _seed_node_with_credentials(dsn, "nd-term-nosuper")
        await api.create_user(admin, "term-normal", role="normal", password="Normal#2026aa")
        normal = await api.login_token("term-normal", "Normal#2026aa")

        response = await api.post("/nodes/nd-term-nosuper/terminal-sessions", token=normal, body={})
        assert response.status == 403, response.raw
        assert response.err == "auth.forbidden", response.json

        # 超管仍然可以（对照，证明失败只因为权限而不是其它）
        ok = await api.post("/nodes/nd-term-nosuper/terminal-sessions", token=admin, body={})
        assert ok.status == 201, ok.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3) 非 Linux 明确拒（约束⑪）、未知节点 404、预算缺失 503
# --------------------------------------------------------------------------- #
def test_create_session_rejects_non_linux_target(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        await _seed_node_with_credentials(dsn, "nd-term-win", os_name="windows")
        response = await api.post("/nodes/nd-term-win/terminal-sessions", token=admin, body={})
        assert response.status == 400, response.raw
        assert response.err == "node.platform_unsupported", response.json
        assert "交互终端只支持 Linux 节点" in response.message, response.message

    _run(api_db, monkeypatch, scenario)


def test_create_session_unknown_node(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        response = await api.post("/nodes/nd-term-missing/terminal-sessions", token=admin, body={})
        assert response.status == 404, response.raw
        assert response.err == "node.not_found", response.json

    _run(api_db, monkeypatch, scenario)


def test_create_session_requires_budget(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        await _seed_node_with_credentials(dsn, "nd-term-budget")
        assert terminal.budget_ready() is True
        mp.delenv("DFC_NODE_TERMINAL_MAX_FRAMES", raising=False)
        assert terminal.budget_ready() is False
        response = await api.post("/nodes/nd-term-budget/terminal-sessions", token=admin, body={})
        assert response.status == 503, response.raw
        assert response.err == "common.not_ready", response.json

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4) 主链路：ready → 每帧先审计后转发 → 关会话，凭据只在内存
# --------------------------------------------------------------------------- #
def test_ws_input_is_audited_before_forwarded(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-main"
        await _seed_node_with_credentials(dsn, node_id)

        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        assert created.status == 201, created.raw
        data = created.data
        session_id = data["session_id"]
        # ⑩ 不宣称「审计即隔离」
        assert data["audit_is_not_isolation"] is True
        assert "不构成" in data["notice"] and "隔离" in data["notice"]
        assert data["transport"] == "asyncssh-pty"
        assert data["ws_path"] == f"/api/v1/node-terminal/{session_id}"
        assert data["state"] == "opening"

        calls: list[dict[str, Any]] = []
        observed: list[int] = []
        channel = FakeChannel(probe=_audit_probe(dsn, observed))
        _install_factory(mp, channel, calls)

        client = await _connect(api, data["ws_path"], admin)
        ready = await client.read_until("ready")
        assert ready["session_id"] == session_id
        assert ready["node_id"] == node_id
        assert ready["audit_is_not_isolation"] is True

        # 约束③：连接参数来自节点登记行，且凭据是解密后的明文（内存里）
        assert len(calls) == 1, calls
        kwargs = calls[0]
        assert kwargs["username"] == PLAINTEXT_USER
        assert kwargs["password"] == PLAINTEXT_PASSWORD
        assert str(kwargs["known_hosts"]).endswith("known_hosts")
        assert kwargs["budget"].max_frame_bytes == 4096

        row = await _session_row(dsn, session_id)
        assert row is not None and row["state"] == "active"
        assert row["created_by"] == (await _admin_row(dsn))["id"]

        # 约束⑥：假通道的 write() 内部已断言「本帧审计已落库」，这里再双向确认一次
        await client.send(_input_frame(1, "whoami\n"))
        await client.send(_input_frame(2, "id -a\n"))
        await _wait_until(
            lambda: _check_written(channel, b"whoami\nid -a\n"),
            what="两帧输入被转发",
        )

        # 约束⑥（硬断言）：每一帧被转发的那一刻，它的审计记录必须已经在库里。
        # 把审计挪到 `write` 之后，这里的每个记录都会变成 0 —— 用例必红。
        assert observed and all(count >= 1 for count in observed), (
            "转发前必须先落库本帧审计（约束⑥：先审计、确认落库、再转发）："
            f"转发时刻查到的本帧审计行数 = {observed}"
        )

        # 输入正文不进库、不进审计（只有摘要）
        leaks = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE coalesce(masked_summary, '') LIKE %s"
            " OR change_summary::text LIKE %s",
            ("%whoami%", "%whoami%"),
        )
        assert int(leaks) == 0
        digests = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE action = %s AND target_id = %s",
            (terminal.ACTION_INPUT, node_id),
        )
        assert int(digests) == 2

        # 凭据明文既不在审计里，也不在会话行里，也不留在会话对象上
        for sql in (
            "SELECT count(*) FROM dfc_audit WHERE change_summary::text LIKE %s",
            "SELECT count(*) FROM dfc_node_terminal_session WHERE close_reason LIKE %s",
        ):
            assert int(await _fetch_value(dsn, sql, (f"%{PLAINTEXT_PASSWORD}%",))) == 0
        client.close()

    _run(api_db, monkeypatch, scenario)


class _SlowAudit:
    """真实审计套一层人为延迟（只对指定 `frame_seq`），不替换真实落库。

    用 0.5s（远大于任何一次 DB 往返，实测本机单帧全链路 2–40ms）把「两帧并发时
    后一帧会插队」变成必然而不是概率。
    """

    def __init__(self, *, frame_seq: int, seconds: float) -> None:
        self.frame_seq = frame_seq
        self.seconds = seconds
        self.calls = 0
        # 必须在打补丁之前抓住真实实现，否则这里会调回自己（无限递归）。
        self._original: Any = None

    async def record_for(self, *args: Any, **kwargs: Any) -> None:
        summary = kwargs.get("change_summary") or {}
        if int(summary.get("frame_seq") or 0) == self.frame_seq:
            self.calls += 1
            await asyncio.sleep(self.seconds)
        await self._original(*args, **kwargs)


class _StillAllowedDelay:
    """只让**第一帧**的 `_still_allowed`（复验）慢下来。

    用来钉住锁的**范围**：复验若留在锁外，帧2 会在帧1 复验睡着的时候直接进锁，
    先把 `frame_seq` 推到 2；帧1 醒来就撞 `REASON_SEQ` 被丢。只把「0.5s 审计延迟」
    当注入时这个洞不会被揭开（帧1 的复验仍先被调度、两帧顺序侥幸正确），这也是
    「锁缩到只罩 `_frame_input`」还能连跑 5 次全绿的原因。
    """

    def __init__(self, *, seconds: float) -> None:
        self.seconds = seconds
        self.calls = 0
        # 必须在打补丁之前抓住真实实现，否则这里会调回自己（无限递归）。
        self._original: Any = None

    async def wait(self, session: Any) -> Any:
        self.calls += 1
        if self.calls == 1:
            await asyncio.sleep(self.seconds)
        return await self._original(session)


class _FrameSpy:
    """记录 `_frame_input` 的进入顺序，并留下会话对象用于断言内部状态。"""

    def __init__(self) -> None:
        self.order: list[int] = []
        self.session: Any = None
        self._original: Any = None


def _install_slow_audit(monkeypatch, *, frame_seq: int, seconds: float) -> _SlowAudit:
    slow = _SlowAudit(frame_seq=frame_seq, seconds=seconds)
    slow._original = audit_service.record_for
    monkeypatch.setattr(audit_service, "record_for", slow.record_for)
    return slow


def _install_still_allowed_delay(monkeypatch, *, seconds: float) -> _StillAllowedDelay:
    delay = _StillAllowedDelay(seconds=seconds)
    delay._original = terminal.TerminalSession._still_allowed

    async def _still_allowed(session: Any) -> Any:
        # 装在类上必须是函数（函数才会被绑成方法），带 __call__ 的实例拿不到 self。
        return await delay.wait(session)

    monkeypatch.setattr(terminal.TerminalSession, "_still_allowed", _still_allowed)
    return delay


def _install_frame_spy(monkeypatch) -> _FrameSpy:
    spy = _FrameSpy()
    spy._original = terminal.TerminalSession._frame_input

    async def _spy(session: Any, payload: dict[str, Any]) -> None:
        # 装在类上必须是函数（函数才会被绑成方法），否则 self 不会传进来。
        spy.order.append(int(payload.get("seq") or 0))
        spy.session = session
        await spy._original(session, payload)

    monkeypatch.setattr(terminal.TerminalSession, "_frame_input", _spy)
    return spy


def test_ws_concurrent_frames_are_serialized_in_arrival_order(api_db, monkeypatch):
    """同一连接的帧按到达顺序串行处理（会话级锁的确定性回归）。

    注入：`seq==1` 那帧的审计人为慢 0.5s。没有会话级串行化时，`seq==2` 会在
    `seq==1` 睡着的时候插进 `handle_frame` 的 await 点，实测出现两种坏法：
      · 它先把 `frame_seq` 推到 2 → `seq==1` 的 `seq > frame_seq` 不成立，
        `_frame_input` 直接 `close(REASON_SEQ)`，第一帧被丢（`written` 只剩
        `b"id -a\n"`、会话被关）；
      · 两帧都过了序号检查，但 `write` 交错成 `b"id -a\nwhoami\n"`。
    `_check_written` 是严格相等，所以两种坏法都表现为这里的等待超时。
    另外把**第一帧的复验**（`_still_allowed`，每帧 4-5 次 DB 往返）也拖慢 0.3s：
    锁若只罩 `_frame_input`、复验留在锁外，帧2 会先抢到锁并写下 `id -a\n`，帧1
    醒来则撞 `REASON_SEQ` 被丢 —— 这条注入钉住的是「锁必须从复验开始罩」。
    有锁时两帧严格按到达顺序走完：`written` 是 `whoami\nid -a\n`、
    `frame_seq==2`、`frames==2`、会话不关。
    """

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-serial"
        await _seed_node_with_credentials(dsn, node_id)

        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        assert created.status == 201, created.raw
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)
        slow = _install_slow_audit(mp, frame_seq=1, seconds=0.5)
        verifier = _install_still_allowed_delay(mp, seconds=0.3)
        spy = _install_frame_spy(mp)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")

        # 两帧背靠背发出：handler 侧一帧一个回调任务，正是竞态的触发条件。
        await client.send(_input_frame(1, "whoami\n"))
        await client.send(_input_frame(2, "id -a\n"))
        await _wait_until(
            lambda: _check_written(channel, b"whoami\nid -a\n"),
            what="两帧按到达顺序串行转发",
        )

        # 顺序：先处理的必然是 seq==1（慢审计那一帧），不是「谁先醒谁先写」。
        assert spy.order == [1, 2], f"帧的进入顺序被重排：{spy.order}"
        session = spy.session
        assert session is not None
        assert session.frame_seq == 2, f"帧序号记账不对：frame_seq={session.frame_seq}"
        assert session.frames == 2, f"计帧数不对：frames={session.frames}"
        assert session.closed is False, f"会话被误关：{session.close_reason}"
        assert channel.close_calls == 0
        assert slow.calls == 1, "seq==1 的审计延迟注入没生效，本用例失去确定性"
        assert verifier.calls >= 1, "首帧复验延迟注入没生效，锁范围这条断言失去意义"

        row = await _session_row(dsn, session_id)
        assert row is not None and row["state"] == "active"
        # 两帧的审计都在库里（延迟只是拖慢，不是跳过落库）。
        audited = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE action = %s AND target_id = %s",
            (terminal.ACTION_INPUT, node_id),
        )
        assert int(audited) == 2
        client.close()

    _run(api_db, monkeypatch, scenario)


async def _check_written(channel: FakeChannel, expected: bytes) -> bool:
    return bytes(channel.written) == expected


def test_ws_output_forwarded_not_persisted(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-output"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel(probe=_audit_probe(dsn))
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")
        assert channel.on_output is not None

        marker = "dfc-terminal-marker-4f21"
        await channel.on_output((marker + "\n").encode("utf-8"))
        frame = await client.read_until("output")
        assert frame["data"] == marker + "\n"

        # 约束⑧：输出只转发，不落库、不写审计
        audit_hits = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE coalesce(masked_summary, '') LIKE %s"
            " OR change_summary::text LIKE %s",
            (f"%{marker}%", f"%{marker}%"),
        )
        assert int(audit_hits) == 0
        client.close()

    _run(api_db, monkeypatch, scenario)


def test_ws_resize_and_client_close(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-close"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel(probe=_audit_probe(dsn))
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")

        await client.send({"type": "resize", "cols": 132, "rows": 43})
        await _wait_until(lambda: _has_resize(channel, (132, 43)), what="resize 帧被应用")

        await client.send({"type": "close"})
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_CLIENT
        assert await client.read() is None  # 服务端收连接
        assert client.close_code == 1008

        row = await _wait_until(
            lambda: _session_state(dsn, session_id, "closed"), what="会话行落到 closed"
        )
        assert row["close_reason"] == terminal.REASON_CLIENT
        assert row["closed_at"] is not None
        assert channel.close_calls == 1
        assert len(calls) == 1  # 约束⑨：不重连

        # 关会话本身也要留审计
        assert int(
            await _fetch_value(
                dsn,
                "SELECT count(*) FROM dfc_audit WHERE action = %s AND target_id = %s",
                (terminal.ACTION_CLOSE, node_id),
            )
        ) == 1

    _run(api_db, monkeypatch, scenario)


async def _has_resize(channel: FakeChannel, expected: tuple[int, int]) -> bool:
    return expected in channel.resizes


async def _session_state(dsn: str, session_id: str, state: str) -> dict[str, Any] | None:
    row = await _session_row(dsn, session_id)
    if row is None or row["state"] != state:
        return None
    return row


# --------------------------------------------------------------------------- #
# 5) 失效路径：过期、序号重放、未认证、凭据不可解、host key 不符
# --------------------------------------------------------------------------- #
def test_ws_expired_session_closes_next_frame(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-expired"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel(probe=_audit_probe(dsn))
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")

        await _execute(
            dsn,
            "UPDATE dfc_node_terminal_session SET expires_at = now() - interval '1 second'"
            " WHERE id = %s",
            (session_id,),
        )
        await client.send(_input_frame(1, "true\n"))
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_EXPIRED
        assert bytes(channel.written) == b""  # 过期后不转发

        row = await _session_state(dsn, session_id, "closed")
        assert row is not None and row["close_reason"] == terminal.REASON_EXPIRED

    _run(api_db, monkeypatch, scenario)


def test_ws_sequence_replay_rejected(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-seq"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel(probe=_audit_probe(dsn))
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")
        await client.send(_input_frame(1, "a\n"))
        await _wait_until(lambda: _check_written(channel, b"a\n"), what="首帧转发")

        await client.send(_input_frame(1, "a\n"))  # 重放
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_SEQ
        assert bytes(channel.written) == b"a\n"  # 重放帧没有第二次转发

        row = await _session_state(dsn, session_id, "closed")
        assert row is not None and row["close_reason"] == terminal.REASON_SEQ

    _run(api_db, monkeypatch, scenario)


def test_ws_unauthenticated_frame_closes(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-noauth"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)

        client = Client(await websocket_connect(_ws_url(api, created.data["ws_path"])))
        await client.send(_input_frame(1, "id\n"))  # 首帧不是 auth
        assert await client.read() is None
        assert client.close_code == 1008
        assert client.close_reason == "not authenticated"
        assert bytes(channel.written) == b""
        assert calls == []  # 没认证就绝不连目标

    _run(api_db, monkeypatch, scenario)


def test_ws_credential_undecryptable_closes(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-badcred"
        # 占位密文解不开：服务层必须 fail closed（缺钥/未知版本/密文坏一个待遇）
        await _seed_node(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        assert created.status == 201, created.raw
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_CREDENTIAL
        assert await client.read() is None
        assert client.close_code == 1008
        assert calls == []  # 凭据解不开就不碰适配器
        assert bytes(channel.written) == b""

        row = await _wait_until(
            lambda: _session_state(dsn, session_id, "closed"), what="会话行落到 closed"
        )
        assert row["close_reason"] == terminal.REASON_CREDENTIAL

    _run(api_db, monkeypatch, scenario)


def test_ws_host_key_failure_closes(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-hostkey"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls, error=FakeHostKeyError("host key mismatch"))

        client = await _connect(api, created.data["ws_path"], admin)
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_HOST_KEY
        # 错误正文（可能含目标地址）不进客户端
        assert "mismatch" not in json.dumps(closed, ensure_ascii=False)
        assert await client.read() is None
        assert len(calls) == 1

        row = await _wait_until(
            lambda: _session_state(dsn, session_id, "failed"), what="会话行落到 failed"
        )
        assert row["close_reason"] == terminal.REASON_HOST_KEY

    _run(api_db, monkeypatch, scenario)


def test_missing_known_hosts_fails_closed(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-nokh"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)
        mp.setenv(KNOWN_HOSTS_ENV, "/nonexistent/known_hosts")

        client = await _connect(api, created.data["ws_path"], admin)
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_KNOWN_HOSTS
        assert calls == []  # 没有 known_hosts 就不校长连接

        row = await _wait_until(
            lambda: _session_state(dsn, session_id, "closed"), what="会话行落到 closed"
        )
        assert row["close_reason"] == terminal.REASON_KNOWN_HOSTS

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6) 断线：立即关会话、不重连（约束⑨）
# --------------------------------------------------------------------------- #
def test_ws_disconnect_closes_session_without_reconnect(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-drop"
        await _seed_node_with_credentials(dsn, node_id)
        created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
        session_id = created.data["session_id"]

        calls: list[dict[str, Any]] = []
        channel = FakeChannel(probe=_audit_probe(dsn))
        _install_factory(mp, channel, calls)

        client = await _connect(api, created.data["ws_path"], admin)
        await client.read_until("ready")
        client.close()

        row = await _wait_until(
            lambda: _session_state(dsn, session_id, "closed"), what="断线后会话行落到 closed"
        )
        assert row["close_reason"] == terminal.REASON_CHANNEL
        assert channel.close_calls == 1
        assert len(calls) == 1, "断线不得重连目标"
        # 断开后不再接受输入：会话已 closed，通道也不再被写
        assert bytes(channel.written) == b""

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7) 服务层：审计写不进去 → 不转发、会话失败关闭（约束⑥⑦）
# --------------------------------------------------------------------------- #
def test_service_audit_failure_blocks_forward(api_db, monkeypatch):
    async def scenario(api, dsn, mp):
        await api.ready_token()
        node_id = "nd-term-auditdown"
        await _seed_node_with_credentials(dsn, node_id)
        user = await _admin_row(dsn)
        session_id = new_id(terminal.SESSION_ID_PREFIX, 24)
        await _seed_session(dsn, session_id=session_id, node_id=node_id, user_id=user["id"])

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)

        sent: list[dict[str, Any]] = []

        async def _send(frame: dict[str, Any]) -> None:
            sent.append(frame)

        audit = FailingAudit()
        db = Database(dsn, name="dfc-test-term-audit", min_size=1, max_size=2)
        await db.open()
        try:
            session = await terminal.attach(
                db,
                session_id=session_id,
                user=user,
                keyring=support.KEYRING,
                send=_send,
                audit=audit,
            )
            assert await session.start() is True
            await session.handle_frame(
                json.dumps(_input_frame(1, "reboot\n")).encode("utf-8")
            )
            live = vars(session)
        finally:
            await db.close()

        assert bytes(channel.written) == b"", "审计失败时绝不能把输入转发出去"
        assert session.closed is True
        assert session.close_reason == terminal.REASON_AUDIT_DOWN
        assert audit.calls >= 1
        assert any(
            frame.get("type") == "closed" and frame.get("reason") == terminal.REASON_AUDIT_DOWN
            for frame in sent
        )
        assert not any(PLAINTEXT_PASSWORD in str(value) for value in live.values())

        row = await _session_state(dsn, session_id, "failed")
        assert row is not None and row["close_reason"] == terminal.REASON_AUDIT_DOWN

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 8) 路由自动发现：`dfc/web/routes.py` 一行未改（约束⑤，证据在报告里）
# --------------------------------------------------------------------------- #
def test_routes_are_auto_discovered(api_db, monkeypatch):
    from dfc.web.handlers.ext import node_terminal
    from dfc.web.routes import ROUTES

    registered = [(pattern, handler) for pattern, handler, *_rest in ROUTES]
    patterns = [pattern for pattern, _handler in registered]

    # 两条路由都在全局表里：靠 `ext/__init__.py` 的 pkgutil 自动汇总各模块 `ROUTES`，
    # `dfc/web/routes.py` 一行未改（证据：报告里贴 `grep -n node_terminal dfc/web/routes.py` = 空）。
    for pattern, handler in node_terminal.ROUTES:
        assert (pattern, handler) in registered, pattern
        assert patterns.count(pattern) == 1, f"路由模式重复注册：{pattern}"

    # 约束⑤：独立 WS，不挂 `/api/v1/ws`。WS 路由在模块 ROUTES 里的顺序不参与契约，
    # 按模式定位而不是按下标取（此前按下标取到的是会话元数据路由，属测试脆弱）。
    ws_routes = [
        (pattern, handler)
        for pattern, handler in node_terminal.ROUTES
        if pattern == r"/api/v1/node-terminal/([^/]+)"
    ]
    assert len(ws_routes) == 1, node_terminal.ROUTES
    ws_pattern, ws_handler = ws_routes[0]
    api_ws_handlers = [handler for pattern, handler in registered if pattern == r"/api/v1/ws"]
    assert ws_handler not in api_ws_handlers


# --------------------------------------------------------------------------- #
# 9) 契约 §9.13.2 的帧语义（task-214）：ack 时序、增量解码、resize 闭集、
#    计帧口径、原帧审计通道。每条都对着契约里一句可判定的要求，改成旧行为必红。
# --------------------------------------------------------------------------- #
def _input_frame_bytes(seq: int, payload: bytes) -> dict[str, Any]:
    """按原始字节造 input 帧（`_input_frame` 只收 str，跨 chunk 用例需要字节）。"""
    return {"type": "input", "seq": seq, "data": base64.b64encode(payload).decode("ascii")}


async def _open_for(api: support.Api, dsn: str, node_id: str, admin: str) -> dict[str, Any]:
    """种一个可解密凭据的 Linux 节点并建会话，返回 201 回执的 data。"""
    await _seed_node_with_credentials(dsn, node_id)
    created = await api.post(f"/nodes/{node_id}/terminal-sessions", token=admin, body={})
    assert created.status == 201, created.raw
    return created.data


def test_ws_ack_is_emitted_only_after_the_write(api_db, monkeypatch):
    """契约 §9.13.2：ack 只在「本帧原帧审计已持久确认 + 单次 SSH write 成功返回」后发出。"""

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-ack"
        data = await _open_for(api, dsn, node_id, admin)

        calls: list[dict[str, Any]] = []
        channel = FakeChannel()
        _install_factory(mp, channel, calls)

        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")

        await client.send(_input_frame(1, "ls -l\n"))
        ack = await client.read_until("ack")
        assert ack["seq"] == 1, ack
        # 收到 ack 的这一刻，通道里必须已经有完整字节：把 ack 挪到 write 之前，
        # 这里就会是空 bytes。
        assert bytes(channel.written) == b"ls -l\n", bytes(channel.written)

        await client.send({"type": "close"})
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_CLIENT, closed
        # 关闭帧必须带上「客户端最后被确认的序号」（契约 closed 帧字段）。
        assert closed["last_acked_seq"] == 1, closed
        assert (await _session_row(dsn, data["session_id"]))["state"] == "closed"

    _run(api_db, monkeypatch, scenario)


def test_ws_output_decodes_split_multibyte_characters(api_db, monkeypatch):
    """契约 §9.13.2：output 用会话级增量解码器，跨 chunk 的多字节字符要拼回来。

    逐块 `decode("utf-8", "replace")` 时，第一块只有半个「汉」，会变成 U+FFFD
    并把那半个字符丢掉 —— 本用例断言拼回来的正是「汉字」且没有替换字符。
    """

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-split"
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")
        assert channel.on_output is not None, "工厂没拿到输出回调"

        raw = "汉字".encode("utf-8")
        assert len(raw) == 6
        # 三个 chunk 各自切断一个多字节字符的边界。
        await channel.on_output(raw[:1])
        await channel.on_output(raw[1:4])
        await channel.on_output(raw[4:])

        text = ""
        frames = 0
        while len(text) < 2:
            frame = await client.read()
            assert frame is not None, f"输出没走完连接就断了；已收到 {text!r}"
            if frame.get("type") == "output":
                frames += 1
                text += frame["data"]
        assert text == "汉字", text
        assert "\ufffd" not in text, f"跨块字符被替换了：{text!r}"
        # 只含半个字符的那一块不产生空帧。
        assert frames == 2, frames

    _run(api_db, monkeypatch, scenario)


def test_ws_close_flushes_a_split_tail_instead_of_dropping_it(api_db, monkeypatch):
    """会话结束时缓冲里的半个字符要冲出来：截断可见，不静默丢字。

    通道断在「汉」的第 2 个字节之后，`on_output` 把残字节留在解码器里等下一块；
    会话一结束就没有下一块了。`close()` 必须在 closed 帧之前把这段尾巴作为一个
    output 帧发出去（`final=True` → U+FFFD），否则用户只看到话没说完却不知断在哪。
    """

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-flush"
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")
        assert channel.on_output is not None, "工厂没拿到输出回调"

        raw = "汉".encode("utf-8")
        await channel.on_output(raw[:2])  # 只有半个汉字：不该立刻出帧

        await client.send({"type": "close"})
        frames: list[dict[str, Any]] = []
        while True:
            frame = await client.read()
            assert frame is not None, f"连接在 closed 之前就断了；已收到 {frames!r}"
            frames.append(frame)
            if frame.get("type") == "closed":
                break

        kinds = [frame.get("type") for frame in frames]
        assert kinds == ["output", "closed"], kinds
        assert frames[0]["data"] == "\ufffd", frames[0]
        assert frames[1]["reason"] == terminal.REASON_CLIENT, frames[1]

    _run(api_db, monkeypatch, scenario)


def test_ws_resize_uses_the_contract_shape_and_closed_range(api_db, monkeypatch):
    """契约 §9.13.2：resize 是 `{type:"resize",data:{cols,rows}}`，非布尔 1..1000。"""

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-resize-contract"
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")

        await client.send({"type": "resize", "data": {"cols": 132, "rows": 43}})
        await _wait_until(
            lambda: _has_resize(channel, (132, 43)), what="契约形状的 resize 生效"
        )

        # 越界（1001 > 1000）：整帧拒绝并关会话，PTY 不能被改成越界尺寸。
        await client.send({"type": "resize", "data": {"cols": 1001, "rows": 43}})
        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_BAD_FRAME, closed
        assert channel.resizes == [(132, 43)], channel.resizes

    _run(api_db, monkeypatch, scenario)


def test_ws_max_frames_counts_every_client_frame(api_db, monkeypatch):
    """契约 §9.13.2：`MAX_FRAMES` 计**所有**客户端帧（不是只计 input）。"""

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-frames"
        mp.setenv("DFC_NODE_TERMINAL_MAX_FRAMES", "2")
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")

        # 两帧 resize 已经用满额度；只计 input 的实现会放第三个帧过去。
        await client.send({"type": "resize", "data": {"cols": 80, "rows": 24}})
        await client.send({"type": "resize", "data": {"cols": 81, "rows": 24}})
        await client.send(_input_frame(1, "rm -rf /\n"))

        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_TOO_MANY, closed
        assert bytes(channel.written) == b"", bytes(channel.written)
        # 超出额度的 input 帧连审计都不该写（先检界限再审计）。
        audits = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE action = %s AND target_id = %s",
            (terminal.ACTION_INPUT, node_id),
        )
        assert int(audits) == 0, audits

    _run(api_db, monkeypatch, scenario)


def test_ws_audit_keeps_raw_input_bytes_but_masks_the_summary(api_db, monkeypatch):
    """D-15/D-117/D-244：原帧逐字节进 `dfc_audit.input_frame`，常规摘要通道仍脱敏。

    同一帧里既有 `PASSWORD=` 又有 `sudo -S`：原帧必须一字不差地留在专用列里，
    而 `masked_summary` / `change_summary` 里不能出现那串口令（证明原帧没有
    被塞进通用摘要通道，否则会被脱敏或截断，违反设计对终端的例外规定）。
    """

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-raw"
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")

        payload = b"export PASSWORD=hunter2\nsudo -S id\n"
        await client.send(_input_frame_bytes(1, payload))
        ack = await client.read_until("ack")
        assert ack["seq"] == 1, ack

        row = await _fetch_one(
            dsn,
            "SELECT input_frame, masked_summary, change_summary::text AS summary_json"
            " FROM dfc_audit WHERE action = %s AND target_id = %s"
            " ORDER BY ts DESC, id DESC LIMIT 1",
            (terminal.ACTION_INPUT, node_id),
        )
        assert row is not None, "没有原帧审计行"
        # 逐字节、不截断。
        assert bytes(row["input_frame"]) == payload
        assert len(bytes(row["input_frame"])) == len(payload)
        # 通用摘要通道里不含口令原文。
        assert "hunter2" not in (row["masked_summary"] or ""), row["masked_summary"]
        assert "hunter2" not in (row["summary_json"] or ""), row["summary_json"]
        # 全库范围内也不该有任何一条把口令写进摘要通道。
        leaked = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE coalesce(masked_summary, '') LIKE %s"
            " OR change_summary::text LIKE %s",
            ("%hunter2%", "%hunter2%"),
        )
        assert int(leaked) == 0, leaked
        # 转发本身照常发生在 ack 之前（原帧通道不改变「先审计后转发」）。
        assert bytes(channel.written) == payload, bytes(channel.written)

    _run(api_db, monkeypatch, scenario)


def test_ws_frame_over_the_audit_cap_is_refused_without_persisting(api_db, monkeypatch):
    """原帧上限 64 KiB：超限不截断落库，直接按既有 REASON 关会话（不新造码）。"""

    async def scenario(api, dsn, mp):
        admin = await api.ready_token()
        node_id = "nd-term-cap"
        mp.setenv("DFC_NODE_TERMINAL_MAX_FRAME_BYTES", "200000")
        data = await _open_for(api, dsn, node_id, admin)

        channel = FakeChannel()
        _install_factory(mp, channel, [])
        client = await _connect(api, data["ws_path"], admin)
        await client.read_until("ready")

        payload = b"x" * (terminal.MAX_AUDIT_FRAME_BYTES + 1)
        await client.send(_input_frame_bytes(1, payload))

        closed = await client.read_until("closed")
        assert closed["reason"] == terminal.REASON_TOO_MANY, closed
        assert bytes(channel.written) == b"", bytes(channel.written)
        rows = await _fetch_value(
            dsn,
            "SELECT count(*) FROM dfc_audit WHERE action = %s AND input_frame IS NOT NULL",
            (terminal.ACTION_INPUT,),
        )
        assert int(rows) == 0, rows

    _run(api_db, monkeypatch, scenario)
