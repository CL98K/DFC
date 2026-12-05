"""task-240：节点状态 WS 与 HTTP **共用同一个 `snapshot_id`** 的联合验证。

设计锚点（本文件逐条对应）：

* `docs/design/接口契约.md:443`（§7.6 `nodes` 订阅）：订阅参数与授权同 §9.6；每个订阅
  绑定一页及其过滤集；snapshot 含 `snapshot_id,revision,items,total,page,size,online_count`；
  「**超过 64KB 时由同一 `GET /nodes` 携 snapshot_id 获取冻结页**」——即 WS 与 HTTP 必须
  认同一个页身份，不能各造一套。
* `docs/design/接口契约.md:1279`（§9.6）：`snapshot_id` 是服务端不透明冻结页身份，绑定
  会话主体 / 权限版本 / 规范化过滤 / page / size / barrier revision；「**WS 兜底与 HTTP
  引用相同 ID**」；失效依 §7.6 重新取快照。
* `docs/design/可观测性.md:172`：状态 WS 仅「快照 + 在线增量」，`snapshot_id/base_seq`
  建立屏障；缺帧/溢出/断线一律取新快照，不做回放补偿。

实现口径：`dfc/services/realtime/snapshot.py::node_page` 主路径直接调
`dfc/services/node/node.py::list_nodes_page`（4A 已落地），因此 WS 首帧的
`snapshot_id/revision/total/online_count/page/size/items` 与同过滤 `GET /api/v1/nodes`
是**同一份**冻结页；`source == "http"` 是可观测证据（回落实现会标 `source == "local"`
并带 `fallback_reason`，本机集成测试不该走到那条路）。

验证边界：本机只有单实例、单进程内 `_SNAPSHOTS`；真实浏览器重连、多实例乱序、跨进程
快照共享不在本文件覆盖范围（已在报告「未验证」中点名）。
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import pytest
from tornado.websocket import websocket_connect

import support
import test_node_api as base

from dfc.common import timeutil
from dfc.services.node import node as node_service
from dfc.services.realtime import protocol as ws
from dfc.store.pg import Database

#: id 升序与插入顺序一致，便于断言「同一页」是同一批节点
NODE_IDS = [f"node-ws{i}" for i in range(1, 6)]


@pytest.fixture(autouse=True)
def _reset_snapshots():
    """冻结页是进程内状态（`dfc/services/node/node.py::_SNAPSHOTS`）。

    `tests/conftest.py::api_db` 每个用例都 TRUNCATE 库，节点 ID 会复用；不清空就会
    读到上一用例留下的冻结页，让「同 ID 同页」的断言变成假绿。
    """
    node_service._SNAPSHOTS.clear()
    yield
    node_service._SNAPSHOTS.clear()


def _run(api_db: str, monkeypatch, scenario) -> None:
    base._run(api_db, monkeypatch, scenario)


async def _seed(dsn: str, node_id: str, *, ip: str, status: str = "online") -> None:
    # `sampled_at` 必须是新鲜的：`dfc/services/node/node.py::capacity_of` 的
    # `_is_fresh(row["sampled_at"])` 不成立时 cpu/mem 一律投影为 None，
    # 那样增量里根本看不到指标变化（本用例靠 cpu 变化驱动 delta）。
    await base._seed_node(
        dsn,
        node_id,
        name=node_id,
        ip=ip,
        status=status,
        cpu_logical_cores=4,
        mem_total_mb=1024,
        cpu_pct=10,
        mem_mb=128,
        sampled_at=timeutil.now(),
        os_name="linux",
        arch="amd64",
    )


async def _seed_all(dsn: str, *, net: str) -> None:
    for index, node_id in enumerate(NODE_IDS, start=1):
        await _seed(dsn, node_id, ip=f"{net}.{index}")


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-ws-parity", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# WS 客户端小包装（只依赖 tornado，不引入真实浏览器）
# --------------------------------------------------------------------------- #
class _Client:
    def __init__(self, ws_conn) -> None:
        self._ws = ws_conn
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

    async def read_event(self, kind: str, timeout: float = 8.0) -> dict[str, Any]:
        """等一条 `event` 帧，其 `data.kind` 等于 `kind`。"""
        while True:
            frame = await self.read(timeout)
            if frame is None:
                raise AssertionError(f"连接已关闭，没等到 {kind}；已收到 {self.frames}")
            if frame.get("type") == ws.TYPE_EVENT and (frame.get("data") or {}).get("kind") == kind:
                return frame

    async def send(self, frame: dict[str, Any]) -> None:
        await self._ws.write_message(json.dumps(frame, ensure_ascii=False))

    def close(self) -> None:
        self._ws.close()


async def _connect(api: support.Api, token: str) -> _Client:
    url = api.base_url.replace("http://", "ws://", 1) + ws.WS_PATH
    client = _Client(await websocket_connect(url))
    await client.send({"type": ws.TYPE_AUTH, "data": {"token": token}})
    ready = await client.read_until(ws.TYPE_READY)
    assert (ready.get("data") or {}).get("protocol") == 1, ready
    return client


async def _subscribe_nodes(client: _Client, topic: dict[str, Any]) -> dict[str, Any]:
    await client.send({"type": ws.TYPE_SUBSCRIBE, "data": {"topics": [topic]}})
    frame = await client.read_until(ws.TYPE_SUBSCRIBED)
    answer = (frame.get("data") or {}).get("topics") or {}
    assert "nodes" in answer, answer
    return answer["nodes"]


async def _list(api: support.Api, token: str, query: str = "") -> dict[str, Any]:
    resp = await api.get(f"/nodes{query}", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


def _dump(items: Any) -> str:
    return json.dumps(items, sort_keys=True, ensure_ascii=False)


# --------------------------------------------------------------------------- #
# ① WS 首帧与 HTTP 是同一个冻结页（同 ID、同过滤、同内容）
# --------------------------------------------------------------------------- #
def test_ws_first_frame_reuses_http_frozen_page(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.40.0")

        envelope = await _list(api, admin, "?page=1&size=2")
        snapshot_id = envelope["snapshot_id"]
        assert snapshot_id.startswith("snp_"), envelope
        assert [item["id"] for item in envelope["items"]] == ["node-ws1", "node-ws2"], envelope

        client = await _connect(api, admin)
        try:
            answer = await _subscribe_nodes(
                client,
                {"topic": "nodes", "page": 1, "size": 2, "snapshot_id": snapshot_id},
            )
        finally:
            client.close()

        assert answer["replay"] == "snapshot", answer
        payload = answer["payload"]

        # 关键断言：WS 与 HTTP 认的是**同一个**页身份，而不是各造一套
        assert payload["snapshot_id"] == snapshot_id, payload
        assert payload["source"] == "http", payload  # 走了 list_nodes_page，未回落
        assert payload["revision"] == envelope["revision"], (payload, envelope)
        assert (payload["page"], payload["size"]) == (1, 2), payload
        assert payload["total"] == envelope["total"] == len(NODE_IDS), (payload, envelope)
        assert payload["online_count"] == envelope["online_count"] == len(NODE_IDS), payload
        # items 逐字节相同（前端一套渲染，WS 不另造 DTO）
        assert _dump(payload["items"]) == _dump(envelope["items"]), (payload, envelope)

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ② 同一 ID 反向再走 HTTP：仍返回建立时那一页（双向可引用）
# --------------------------------------------------------------------------- #
def test_http_can_reload_the_same_page_after_ws(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.40.1")

        created = await _list(api, admin, "?page=1&size=2")
        snapshot_id = created["snapshot_id"]

        client = await _connect(api, admin)
        try:
            answer = await _subscribe_nodes(
                client, {"topic": "nodes", "page": 1, "size": 2, "snapshot_id": snapshot_id}
            )
        finally:
            client.close()
        assert answer["payload"]["snapshot_id"] == snapshot_id, answer

        # §9.6 :1279「有 ID 请求须带相同参数，仅返回原冻结页」
        again = await _list(api, admin, f"?page=1&size=2&snapshot_id={snapshot_id}")
        assert again["snapshot_id"] == snapshot_id, again
        assert (again["page"], again["size"]) == (1, 2), again
        assert _dump(again["items"]) == _dump(created["items"]), again
        assert _dump(again["items"]) == _dump(answer["payload"]["items"]), again
        assert (again["total"], again["online_count"]) == (
            created["total"],
            created["online_count"],
        ), again
        assert again["revision"] == created["revision"], again

        # 参数不符（换 page）必须 400，不能悄悄给另一页
        wrong = await api.get(
            f"/nodes?page=2&size=2&snapshot_id={snapshot_id}", token=admin
        )
        assert wrong.status == 400, wrong.raw
        assert wrong.err == "common.bad_param", wrong.raw

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ③ 增量带同 `snapshot_id`；冻结页不因增量回填
# --------------------------------------------------------------------------- #
def test_ws_delta_carries_snapshot_id_and_page_stays_frozen(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.40.2")

        frozen = await _list(api, admin, "?page=1&size=2")
        snapshot_id = frozen["snapshot_id"]

        client = await _connect(api, admin)
        try:
            await _subscribe_nodes(
                client, {"topic": "nodes", "page": 1, "size": 2, "snapshot_id": snapshot_id}
            )
            # 首次扫描把 5 个节点都当变化推出来。本页只有 node-ws1/node-ws2：
            #   * 页内两个 → 带 snapshot_id 的 delta；
            #   * 页外三个 → 只发一次「重取快照」信号，**页面身份就地作废**，
            #     绝不下发页外节点（§7.6 :443「每个订阅绑定一页及其过滤集」）。
            resync_seen = False
            deltas: list[dict[str, Any]] = []
            deadline = asyncio.get_event_loop().time() + 8.0
            while not resync_seen and asyncio.get_event_loop().time() < deadline:
                try:
                    frame = await client.read()
                except asyncio.TimeoutError:
                    raise AssertionError(f"没等到 resync；已收到={client.frames}")
                if frame is None:
                    raise AssertionError("连接提前关闭")
                if frame.get("type") == ws.TYPE_RESYNC:
                    data = frame.get("data") or {}
                    assert data.get("kind") == ws.NODE_RESYNC_KIND, frame
                    assert data.get("snapshot_id") in ("", None), frame
                    assert data.get("reason"), frame
                    resync_seen = True
                    break
                if frame.get("type") == ws.TYPE_EVENT:
                    data = frame.get("data") or {}
                    assert data.get("kind") == ws.NODE_UPDATED_KIND, frame
                    assert data.get("snapshot_id") == snapshot_id, frame
                    payload = data.get("payload") or {}
                    assert str(payload.get("id") or "") in {"node-ws1", "node-ws2"}, frame
                    deltas.append(payload)
            assert resync_seen, f"没有收到「重取快照」信号；已收到 {client.frames}"
            assert deltas, "页内节点没有收到带 snapshot_id 的增量"
            # 关键反证：页外节点一个字节都没下发
            leaked = [nid for nid in ("node-ws3", "node-ws4", "node-ws5") if nid in json.dumps(client.frames, ensure_ascii=False)]
            assert leaked == [], (leaked, client.frames)

            # 页作废后不再推送任何节点事件（客户端必须重取快照，§7.6 :443）
            quiet: list[dict[str, Any]] = []
            try:
                while True:
                    frame = await client.read(timeout=2.0)
                    if frame is not None:
                        quiet.append(frame)
            except asyncio.TimeoutError:
                pass
            assert [f for f in quiet if f.get("type") == ws.TYPE_EVENT] == [], quiet

            # 按设计重取一页新的（不带 snapshot_id = 建新页），再让库里真的变一次
            fresh = await _subscribe_nodes(client, {"topic": "nodes", "page": 1, "size": 2})
            fresh_id = fresh["payload"]["snapshot_id"]
            assert fresh_id != snapshot_id and fresh["payload"]["source"] == "http", fresh

            await _execute(
                dsn, "UPDATE dfc_node SET cpu_pct = %s WHERE id = %s", (42.5, "node-ws1")
            )
            hit = None
            deadline = asyncio.get_event_loop().time() + 8.0
            while hit is None and asyncio.get_event_loop().time() < deadline:
                try:
                    frame = await client.read_event(ws.NODE_UPDATED_KIND)
                except asyncio.TimeoutError:
                    raise AssertionError(f"新页上无增量；最近帧={client.frames[-6:]}")
                data = frame.get("data") or {}
                assert data.get("snapshot_id") == fresh_id, frame
                payload = data.get("payload") or {}
                assert str(payload.get("id") or "") in {"node-ws1", "node-ws2"}, frame
                if str(payload.get("id")) == "node-ws1" and payload.get("cpu") == 42:
                    hit = payload
            assert hit is not None, "新页上没有收到 cpu 增量"
        finally:
            client.close()

        # HTTP 用旧 ID 仍返回建立时那一页：增量不回填冻结页（§9.6 :1278「仅返回原冻结页」）
        reloaded = await _list(api, admin, f"?page=1&size=2&snapshot_id={snapshot_id}")
        assert reloaded["snapshot_id"] == snapshot_id, reloaded
        assert _dump(reloaded["items"]) == _dump(frozen["items"]), (
            "冻结页被后续增量回填了",
            reloaded["items"],
            frozen["items"],
        )
        assert reloaded["items"][0].get("cpu") == 10, reloaded["items"][0]

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ④ 失效/未知页身份：HTTP 404 `node.snapshot_not_found`，WS 原样透传这个码
# --------------------------------------------------------------------------- #
def test_unknown_or_expired_page_is_not_found_on_both_paths(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.40.3")

        bogus = "snp_deadbeefdeadbeef"
        http_unknown = await api.get(f"/nodes?page=1&size=2&snapshot_id={bogus}", token=admin)
        assert http_unknown.status == 404, http_unknown.raw
        assert http_unknown.err == "node.snapshot_not_found", http_unknown.raw

        client = await _connect(api, admin)
        try:
            # WS 不新造码：把 HTTP 侧的既有登记码原样带回来
            await client.send(
                {
                    "type": ws.TYPE_SUBSCRIBE,
                    "data": {
                        "topics": [
                            {"topic": "nodes", "page": 1, "size": 2, "snapshot_id": bogus}
                        ]
                    },
                }
            )
            err = await client.read_until(ws.TYPE_ERROR)
            assert (err.get("data") or {}).get("code") == "node.snapshot_not_found", err
            assert "snp_" not in json.dumps(err, ensure_ascii=False), err
        finally:
            client.close()

        # 过期：把冻结页的 expires_at 拨到过去，HTTP 侧必须 404（固定 60s，不滑动）
        created = await _list(api, admin, "?page=1&size=2")
        record = node_service._SNAPSHOTS[created["snapshot_id"]]
        record["expires_at"] = time.monotonic() - 1.0
        http_expired = await api.get(
            f"/nodes?page=1&size=2&snapshot_id={created['snapshot_id']}", token=admin
        )
        assert http_expired.status == 404, http_expired.raw
        assert http_expired.err == "node.snapshot_not_found", http_expired.raw

    _run(api_db, monkeypatch, _scenario)