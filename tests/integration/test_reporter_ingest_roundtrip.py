"""dfc-report 上报端 → 服务端 spool → entries 读回的集成往返测试。

与 ``tests/integration/test_service_log_ingest.py`` 把批次直接 POST 给服务端不同，
本文件从**上报端**出发：真实构造 :class:`dfc.cli.reporter.LogUploader`，让它读本地
JSONL 日志、组批、发真实 HTTP 请求；请求打到同进程 ``support.running_api`` 起的服务
（``POST /api/v1/nodes/{id}/runtime-log-batches``，Bearer report 节点凭据），落进
spool 后由 ``GET /api/v1/service-logs/sources/{source_id}/entries`` 读回。

覆盖三条契约口径：

1. 首次上报 200，``accepted_through`` / ``source_generation`` 正确，本地
   checkpoint 随 ack 前进，且服务端读回同序同内容；
2. 同序同内容重投：模拟「ack 之后、checkpoint 落盘之前进程崩掉」，同一批重放仍
   200 幂等，服务端条目数/内容不变，本地水位不倒退（另验 ``_apply_ack`` 对服务端
   水位回退的拒绝）；
3. 同序异内容：409 ``log.sequence_conflict``，本地不覆盖不重编号，服务端保留原内容。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

import support
from dfc.cli import reporter
from dfc.services.system import service_log

NODE_ID = "nd_rl"
REPORT = "dfc-report"
SOURCE = f"node:{NODE_ID}:{REPORT}"
TOKEN = "rt-report-token-0123456789abcdef"
NODE_TOKEN_HEADER = "Authorization"


@pytest.fixture(autouse=True)
def _spool(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """每个用例独立 spool 目录，并清掉游标 key 的内存缓存。"""

    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    service_log.reset_cursor_key()
    yield


# --------------------------------------------------------------------------- #
# 夹具：node 身份（allowed_roles 含 report）与 HTTP 传输层
# --------------------------------------------------------------------------- #
def _seed_node_identity(dsn: str, *, roles: tuple[str, ...] = ("report",)) -> None:
    """建一个绑定 node_id、allowed_roles=report 的节点凭据。

    reporter 只持有 Bearer 明文 token，服务端存 ``sha256(token)`` 摘要；身份行
    ``instance_id`` 必须等于 ``node:<node_id>``，否则 ``authenticate_node`` 找不到。
    """

    digest = hashlib.sha256(TOKEN.encode("utf-8")).hexdigest()
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            (NODE_ID, f"{NODE_ID}-1", "10.0.0.21"),
        )
        conn.execute(
            "INSERT INTO dfc_node_identity (principal, node_id, token_hash,"
            " allowed_roles_json, state, created_by, created_at, issuance_method,"
            " issuance_path, issuance_idempotency_key, issuance_request_sha256,"
            " issuance_receipt)"
            " VALUES (%s, %s, %s, %s, 'active',"
            " (SELECT id::text FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s)",
            (
                f"node:{NODE_ID}",
                NODE_ID,
                digest,
                Jsonb(list(roles)),
                f"/nodes/{NODE_ID}/identities",
                str(uuid.uuid4()),
                "a" * 64,
                Jsonb({"node_id": NODE_ID}),
            ),
        )
        conn.commit()


class _HttpTransport:
    """reporter 的同步传输层：把请求原样打到本进程真实 HTTP 服务并记录往返。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self, url: str, token: str, body: bytes, timeout: float
    ) -> tuple[int, Any, dict[str, str]]:
        request = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                NODE_TOKEN_HEADER: f"Bearer {token}",
                "Content-Type": "application/json; charset=UTF-8",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read().decode("utf-8", "replace")
                status = response.status
                headers = dict(response.headers)
        except urllib.error.HTTPError as err:  # 4xx/5xx 也当作一次正常往返
            raw = err.read().decode("utf-8", "replace")
            status = err.code
            headers = dict(err.headers or {})
        parsed = json.loads(raw) if raw else None
        self.calls.append(
            {
                "url": url,
                "token": token,
                "payload": json.loads(body),
                "body": body,
                "status": status,
                "response": parsed,
            }
        )
        return (status, parsed, headers)


class _CannedTransport:
    """按脚本回放的传输层，用于只验证客户端 ack 处理的场景。"""

    def __init__(self, response: tuple[int, Any, dict[str, str]]) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self, url: str, token: str, body: bytes, timeout: float
    ) -> tuple[int, Any, dict[str, str]]:
        self.calls.append(json.loads(body))
        return self.response


# --------------------------------------------------------------------------- #
# 本地日志 / 状态辅助
# --------------------------------------------------------------------------- #
def _json_line(msg: str, *, stamp: str) -> str:
    return (
        json.dumps(
            {"ts": stamp, "level": "INFO", "logger": "dfc.report", "msg": msg},
            ensure_ascii=False,
        )
        + "\n"
    )


def _write_log(
    path: Path, msgs: list[str], *, stamp: str | None = None
) -> tuple[int, str]:
    """按 reporter 读取口径写 JSONL（LF 换行，字节级偏移可预测）。"""

    stamp = stamp or datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    text = "".join(_json_line(msg, stamp=stamp) for msg in msgs)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode("utf-8"))
    return len(text.encode("utf-8")), stamp


def _append_log(path: Path, msg: str, *, stamp: str) -> int:
    with path.open("ab") as handle:
        handle.write(_json_line(msg, stamp=stamp).encode("utf-8"))
    return path.stat().st_size


def _state_file(root: Path) -> Path:
    return root / "state" / f"{REPORT}.state.json"


def _state(root: Path) -> dict[str, Any]:
    return json.loads(_state_file(root).read_text("utf-8"))


def _uploader(api: support.Api, transport: Any, root: Path) -> reporter.LogUploader:
    return reporter.LogUploader(
        api_url=api.base_url,
        node_id=NODE_ID,
        token=TOKEN,
        log_dir=root / "logs",
        state_dir=root / "state",
        sources=(REPORT,),
        transport=transport,
        sleep=lambda _seconds: None,
        max_attempts=1,
    )


async def _drive(dsn: str, scenario: Any) -> None:
    async with support.running_api(dsn) as api:
        await scenario(api)


async def _entries(api: support.Api, admin: str) -> dict[str, Any]:
    resp = await api.get(f"/service-logs/sources/{SOURCE}/entries", token=admin)
    assert resp.status == 200, resp.raw
    return resp.data


# --------------------------------------------------------------------------- #
# 1. 首次上报：200 + 正确 ack + 本地 checkpoint + spool 读回
# --------------------------------------------------------------------------- #
def test_first_upload_lands_in_spool_and_serves_entries(
    api_db: str, tmp_path: Path
) -> None:
    _seed_node_identity(api_db)
    log_path = tmp_path / "logs" / f"{REPORT}.log"
    size, _stamp = _write_log(log_path, ["第 1 行", "第 2 行", "第 3 行"])

    async def scenario(api: support.Api) -> None:
        transport = _HttpTransport()
        uploader = _uploader(api, transport, tmp_path)

        exit_code = await asyncio.to_thread(uploader.run_once)
        assert exit_code == 0

        # 上报端只发一批，打到契约路径，带 report 节点 Bearer 凭据
        assert len(transport.calls) == 1, transport.calls
        call = transport.calls[0]
        assert call["url"] == (
            f"{api.base_url}/api/v1/nodes/{NODE_ID}/runtime-log-batches"
        )
        assert call["token"] == TOKEN
        assert call["payload"]["source_id"] == SOURCE
        assert call["payload"]["source_generation"] == 1
        assert [entry["sequence"] for entry in call["payload"]["entries"]] == [1, 2, 3]
        assert [entry["msg"] for entry in call["payload"]["entries"]] == [
            "第 1 行",
            "第 2 行",
            "第 3 行",
        ]
        assert call["payload"]["gaps"] == []

        # 服务端 200 的确认就是契约里的两个字段
        assert call["status"] == 200, call["response"]
        assert call["response"]["data"] == {
            "accepted_through": 3,
            "source_generation": 1,
        }

        # 本地 checkpoint 随 ack 前进
        state = _state(tmp_path)
        assert state["accepted_through"] == 3
        assert state["generation"] == 1
        assert state["acked_offset"] == size
        assert state["next_sequence"] == 4
        assert state["stopped"] is None

        # spool 侧元数据确实提交
        meta = service_log.load_source(SOURCE)
        assert meta is not None
        assert meta["accepted_through"] == 3
        assert meta["generation"] == 1

        # 契约端点读回同序同内容
        admin = await api.ready_token()
        data = await _entries(api, admin)
        assert [item["sequence"] for item in data["items"]] == [1, 2, 3]
        assert [item["msg"] for item in data["items"]] == [
            "第 1 行",
            "第 2 行",
            "第 3 行",
        ]
        assert {item["generation"] for item in data["items"]} == {1}
        assert data["source"]["source_id"] == SOURCE
        assert data["source"]["source_generation"] == 1
        assert data["collection_state"] == "available"
        assert data["gaps"] == []

    support.run(lambda: _drive(api_db, scenario))


# --------------------------------------------------------------------------- #
# 2. 同序同内容重投：200 幂等，条目数不变，本地水位不倒退
# --------------------------------------------------------------------------- #
def test_replay_of_same_batch_is_idempotent(api_db: str, tmp_path: Path) -> None:
    _seed_node_identity(api_db)
    log_path = tmp_path / "logs" / f"{REPORT}.log"
    size, stamp = _write_log(log_path, ["甲", "乙", "丙"])

    async def scenario(api: support.Api) -> None:
        transport = _HttpTransport()
        uploader = _uploader(api, transport, tmp_path)
        assert await asyncio.to_thread(uploader.run_once) == 0
        first_state = _state(tmp_path)
        assert first_state["accepted_through"] == 3

        admin = await api.ready_token()
        first_page = await _entries(api, admin)
        first_items = first_page["items"]

        # 模拟「ack 已收到、checkpoint 还没落盘进程就崩了」：状态文件丢失，
        # 重启后本地从字节 0 重放同一批日志。
        _state_file(tmp_path).unlink()

        assert await asyncio.to_thread(uploader.run_once) == 0
        assert len(transport.calls) == 2
        # 重放的请求体与首发逐字节相同（同序同内容）
        assert transport.calls[1]["body"] == transport.calls[0]["body"]
        assert transport.calls[1]["status"] == 200, transport.calls[1]["response"]
        assert transport.calls[1]["response"]["data"] == {
            "accepted_through": 3,
            "source_generation": 1,
        }

        # 本地水位不倒退，也不因重放而前移
        replay_state = _state(tmp_path)
        assert replay_state["accepted_through"] == first_state["accepted_through"] == 3
        assert replay_state["acked_offset"] == first_state["acked_offset"] == size
        assert replay_state["stopped"] is None

        # 服务端条目数与内容不变（幂等不是靠客户端少发换来的）
        second_page = await _entries(api, admin)
        assert second_page["items"] == first_items
        assert [item["sequence"] for item in second_page["items"]] == [1, 2, 3]
        assert service_log.load_source(SOURCE)["accepted_through"] == 3

        # 直接验证客户端 ack 处理：服务端回一个更低的水位时不得倒退本地
        # checkpoint（并以协议错误停源），第 4 行不会被确认。
        appended = _append_log(log_path, "丁", stamp=stamp)
        assert appended > size
        regress = _CannedTransport(
            (200, {"data": {"accepted_through": 2, "source_generation": 1}}, {})
        )
        uploader2 = _uploader(api, regress, tmp_path)
        assert await asyncio.to_thread(uploader2.run_once) == 0
        assert len(regress.calls) == 1
        assert [entry["sequence"] for entry in regress.calls[0]["entries"]] == [4]

        stopped = _state(tmp_path)
        assert stopped["stopped"]["code"] == "protocol.watermark_regression"
        assert stopped["accepted_through"] == 3
        assert stopped["acked_offset"] == size

    support.run(lambda: _drive(api_db, scenario))


# --------------------------------------------------------------------------- #
# 3. 同序异内容：409 log.sequence_conflict，服务端保留原内容
# --------------------------------------------------------------------------- #
def test_conflicting_content_same_sequence_409(api_db: str, tmp_path: Path) -> None:
    _seed_node_identity(api_db)
    log_path = tmp_path / "logs" / f"{REPORT}.log"
    _size, stamp = _write_log(log_path, ["一", "原始第二行", "三"])

    async def scenario(api: support.Api) -> None:
        transport = _HttpTransport()
        uploader = _uploader(api, transport, tmp_path)
        assert await asyncio.to_thread(uploader.run_once) == 0
        assert transport.calls[0]["status"] == 200

        admin = await api.ready_token()
        before = await _entries(api, admin)
        assert [item["msg"] for item in before["items"]] == ["一", "原始第二行", "三"]

        # 同序异内容：checkpoint 丢失后重放，但序号 2 的内容被改过。
        _state_file(tmp_path).unlink()
        _write_log(log_path, ["一", "改过的第二行", "三"], stamp=stamp)

        assert await asyncio.to_thread(uploader.run_once) == 0
        assert len(transport.calls) == 2
        conflict = transport.calls[1]
        assert [entry["sequence"] for entry in conflict["payload"]["entries"]] == [
            1,
            2,
            3,
        ]
        assert conflict["payload"]["entries"][1]["msg"] == "改过的第二行"
        assert conflict["status"] == 409, conflict["response"]
        assert conflict["response"]["err"] == "log.sequence_conflict"

        # 本地不覆盖、不重编号：源被停止，水位没被悄悄推进
        state = _state(tmp_path)
        assert state["stopped"]["code"] == "log.sequence_conflict"
        assert state["accepted_through"] == 0

        # 服务端一行都没落，原内容保留
        after = await _entries(api, admin)
        assert after["items"] == before["items"]
        assert after["items"][1]["msg"] == "原始第二行"
        assert [item["sequence"] for item in after["items"]] == [1, 2, 3]
        assert service_log.load_source(SOURCE)["accepted_through"] == 3

    support.run(lambda: _drive(api_db, scenario))
