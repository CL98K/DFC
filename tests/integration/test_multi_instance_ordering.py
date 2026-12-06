"""task-15：同一 PG 上并行两个服务实例 + 节点上报的乱序 / 重复 / 跨实例并发。

设计锚点（本文件逐条对应）：

* `docs/design/接口契约.md:1764`（§6 `node.report` 顺序合同）：同一 `boot_id` 的
  `report_seq` 必须**严格递增**；`report_seq == last_report_seq` 且内容一致是幂等重放
  （原 receipt 原样返回，**不推进** `heartbeat_at/sampled_at/last_received_at`）；
  内容不一致 → 409 `node.report_conflict`；`report_seq < last_report_seq` →
  409 `node.report_out_of_order`。判据是**序号**，不是到达时间。
* `docs/design/接口契约.md:1302-1310`（§9.6 进程视图）：`process_sampled_at` 超
  180 秒 → 读路径判 `stale`，`quality=unknown`、`processes=null`，HTTP 200 降级，
  不报错。
* `docs/design/接口契约.md:1274`（§9.6 冻结页）：`snapshot_id` 是**服务端进程内**
  冻结页身份，60 秒固定到期，失效统一 404 `node.snapshot_not_found`；`:443`（§7.6）
  要求实例变换 / 失效时按新 `snapshot_id` 重取快照，**不做跨实例共享**。所以本文件
  对「A 造的 `snp_` 拿到 B 上用」只断言 **404 是合法边界**，并验证去掉 `snapshot_id`
  重取的页与 A 的页内容一致（状态不因实例不同而漂移）。
* 多实例写一致性：两个实例连同一个 `DFC_DB_DSN`，同一节点的状态只能以库为准；
  A 写 B 读、B 写 A 读必须看到同一份状态，任何一个实例都不得用进程内缓存覆盖库值。

验证边界（本机限制，已写进汇报）：跨实例的**时钟偏差**无法在真机上制造（进程时钟同源），
这里用 in-process 报告服务注入「后到的报告带更早的 `received_at`」来验证同一段
`GREATEST` 单调推进（`identity.py:1360-1362` / `:1564`）；真实的网络分区、跨机
时钟漂移不在本机覆盖范围。
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from tornado.httpclient import AsyncHTTPClient
from tornado.websocket import websocket_connect

import support
import test_node_api as base
import test_node_process_snapshot as snap
import test_ws_http_snapshot_parity as parity

from dfc.cli import reporter
from dfc.common import timeutil
from dfc.services.node import identity as identity_service
from dfc.services.node import node as node_service
from dfc.services.realtime import protocol as ws

ROOT = Path(__file__).resolve().parents[2]
LINUX_ROOT = "/opt/dfc"
READY_TIMEOUT = 120.0
#: 节点 DTO 里「状态」相关的键：多实例读必须完全一致（列表与详情同一套投影）。
STATE_KEYS = ("status", "running", "quota", "cpu", "mem", "heartbeat_at", "sampled_at")


# --------------------------------------------------------------------------- #
# 子进程实例
# --------------------------------------------------------------------------- #
def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _child_env(dsn: str) -> dict[str, str]:
    """子进程环境：同一个 DSN、同一套密钥环，但**不继承**重建 schema 的开关。"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        [str(ROOT), str(ROOT / ".venv" / "Lib" / "site-packages"), str(ROOT / "tests")]
    )
    env["DFC_DB_DSN"] = dsn
    env["DFC_SECRET_KEY"] = base64.b64encode(bytes(range(32))).decode("ascii")
    env.pop("DFC_SECRET_KEY_OLD", None)
    # 父进程的 conftest 会 setdefault 这个开关；子进程若继承就会在启动时重建 schema。
    env.pop("DFC_SCHEMA_REBUILD", None)
    env["DFC_ENV"] = "test"
    env["DFC_BUS"] = "local"
    env["PYTHONIOENCODING"] = "utf-8"
    env["DFC_NODE_INSTALL_ROOTS_LINUX"] = json.dumps([LINUX_ROOT])
    env.pop("DFC_NODE_INSTALL_ROOTS_WINDOWS", None)
    env.pop("DFC_PORT", None)
    return env


class _Instance:
    """一个真实 `dfc.cli.api` 子进程（独立进程、独立端口、共享 PG）。"""

    def __init__(self, port: int, proc: subprocess.Popen, log: Path) -> None:
        self.port = port
        self.proc = proc
        self.log = log

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def alive(self) -> bool:
        return self.proc.poll() is None

    def read_log(self) -> str:
        try:
            return self.log.read_text(encoding="utf-8", errors="replace")[-6000:]
        except OSError:
            return "<no log>"

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(10)


def _start_instance(dsn: str, log: Path) -> _Instance:
    port = _free_port()
    handle = log.open("wb")
    try:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "dfc.cli.api",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "WARNING",
            ],
            cwd=str(ROOT),
            env=_child_env(dsn),
            stdout=handle,
            stderr=subprocess.STDOUT,
        )
    finally:
        handle.close()
    instance = _Instance(port, proc, log)
    _wait_ready(instance)
    return instance


def _wait_ready(instance: _Instance) -> None:
    deadline = time.monotonic() + READY_TIMEOUT
    last: Any = None
    while time.monotonic() < deadline:
        if not instance.alive():
            raise AssertionError(
                f"实例 :{instance.port} 在就绪前退出（exit={instance.proc.returncode}）：\n"
                f"{instance.read_log()}"
            )
        try:
            with urllib.request.urlopen(instance.url + "/readyz", timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, OSError) as exc:  # 启动中
            last = exc
        time.sleep(0.2)
    raise AssertionError(f"实例 :{instance.port} 在 {READY_TIMEOUT}s 内未就绪：{last}")


@pytest.fixture(autouse=True)
def _node_env(monkeypatch: pytest.MonkeyPatch):
    """登记节点要真实走密钥环与允许根；冻结页是进程内状态，用例间必须清空。"""
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps([LINUX_ROOT]))
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", raising=False)
    node_service._SNAPSHOTS.clear()
    yield
    node_service._SNAPSHOTS.clear()


@pytest.fixture()
def pair(api_db: str, tmp_path: Path):
    """两个实例：A 与 B，不同端口，同一个 `DFC_DB_DSN`。"""
    started: list[_Instance] = []
    try:
        for name in ("a", "b"):
            started.append(_start_instance(api_db, tmp_path / f"instance-{name}.log"))
        yield started[0], started[1]
    finally:
        for instance in started:
            instance.stop()


def _api(instance: _Instance) -> support.Api:
    return support.Api(instance.url, AsyncHTTPClient())


def _run(dsn: str, monkeypatch, scenario) -> None:
    """in-process 用例（单实例）复用一个真实 HTTP 服务，与 `test_node_api._run` 同款。

    `test_node_api._run` 的 scenario 形参是 `(api, dsn)`；本文件的场景只需要 `api`。
    """

    async def _adapted(api, _dsn: str):
        return await scenario(api)

    base._run(dsn, monkeypatch, _adapted)


# --------------------------------------------------------------------------- #
# 直接看库
# --------------------------------------------------------------------------- #
def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> tuple:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()


def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def _node_row(dsn: str, node_id: str) -> dict[str, Any]:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT status, cpu_pct, mem_mb, quota, heartbeat_at, sampled_at"
            " FROM dfc_node WHERE id = %s",
            (node_id,),
        )
        row = cur.fetchone()
        assert row is not None, f"节点 {node_id} 不存在"
        return {
            "status": row[0],
            "cpu_pct": row[1],
            "mem_mb": row[2],
            "quota": row[3],
            "heartbeat_at": row[4],
            "sampled_at": row[5],
        }


def _cursor_row(dsn: str, node_id: str, boot_id: str) -> tuple:
    return _fetch_one(
        dsn,
        "SELECT last_report_seq, last_received_at, payload_sha256, last_receipt"
        " FROM dfc_node_report_cursor WHERE node_id = %s AND boot_id = %s",
        (node_id, boot_id),
    )


# --------------------------------------------------------------------------- #
# 契约字段投影：列表项 / 详情共用的状态键
# --------------------------------------------------------------------------- #
def _state_of(item: dict[str, Any]) -> dict[str, Any]:
    return {key: item.get(key) for key in STATE_KEYS}


async def _detail(api: support.Api, token: str, node_id: str) -> dict[str, Any]:
    resp = await api.get(f"/nodes/{node_id}", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


async def _listed(api: support.Api, token: str, node_id: str) -> dict[str, Any]:
    resp = await api.get("/nodes?page=1&size=100", token=token)
    assert resp.status == 200, resp.raw
    items = [item for item in resp.data["items"] if item["id"] == node_id]
    assert items, f"/nodes 列表里没有 {node_id}：{resp.data}"
    return items[0]


# --------------------------------------------------------------------------- #
# 1. 两个实例共享同一节点状态：A 写 B 读、B 写 A 读、WS 与 HTTP 一致
# --------------------------------------------------------------------------- #
def test_two_instances_share_node_state(api_db: str, pair) -> None:
    inst_a, inst_b = pair

    async def scenario() -> None:
        api_a, api_b = _api(inst_a), _api(inst_b)
        admin = await api_a.ready_token()
        name = f"node-multi-{uuid.uuid4().hex[:8]}"
        node_id, token = await snap._new_node(api_a, admin, name)
        boot_id = f"boot-{uuid.uuid4().hex[:10]}"

        # A 上第一条上报：节点状态落库后，B 必须读到同一份。
        first = reporter.build_report(
            boot_id=boot_id,
            report_seq=1,
            monotonic_elapsed_ms=10,
            capacity={"cpu_pct": 11, "mem_mb": 40, "cpu_logical_cores": 4, "mem_total_mb": 1024},
        )
        await snap._report(api_a, token, node_id, first)

        detail_a = await _detail(api_a, admin, node_id)
        detail_b = await _detail(api_b, admin, node_id)
        assert _state_of(detail_a) == _state_of(detail_b), (detail_a, detail_b)
        assert detail_a["cpu"] == 11, detail_a
        row = _node_row(api_db, node_id)
        assert row["cpu_pct"] == 11, row

        # WS 与 HTTP 读同一份状态：两个实例各连一条 WS，冻结页里的节点必须与详情一致。
        ws_a = await parity._connect(api_a, admin)
        ws_b = await parity._connect(api_b, admin)
        try:
            answer_a = await parity._subscribe_nodes(ws_a, {"topic": "nodes", "page": 1, "size": 100})
            answer_b = await parity._subscribe_nodes(ws_b, {"topic": "nodes", "page": 1, "size": 100})
            for answer in (answer_a, answer_b):
                # `subscribed` 帧的应答是 `{topic: {seq, replay, payload}}`（hub.subscribe），
                # `nodes` 的 payload 就是那一页：与 `GET /nodes` 的 data 同构。
                assert isinstance(answer, dict) and answer.get("replay") == "snapshot", answer
                payload = answer["payload"]
                assert payload["snapshot_id"].startswith("snp_"), payload
                items = payload["items"]
                mine = [item for item in items if item["id"] == node_id]
                assert mine, f"WS 冻结页缺 {node_id}：{items}"
                assert _state_of(mine[0]) == _state_of(detail_a), (mine[0], detail_a)

            # B 上写入（第二条上报，cpu 变化）：A 的 HTTP 与两条 WS 都要看到新值。
            second = reporter.build_report(
                boot_id=boot_id,
                report_seq=2,
                monotonic_elapsed_ms=20,
                capacity={"cpu_pct": 77, "mem_mb": 41, "cpu_logical_cores": 4, "mem_total_mb": 1024},
            )
            await snap._report(api_b, token, node_id, second)

            event_a = await ws_a.read_event("node.updated", timeout=10.0)
            event_b = await ws_b.read_event("node.updated", timeout=10.0)
            for event in (event_a, event_b):
                payload = event["data"]["payload"]
                assert payload["id"] == node_id, payload
                assert payload["cpu"] == 77, payload

            detail_a2 = await _detail(api_a, admin, node_id)
            detail_b2 = await _detail(api_b, admin, node_id)
            assert detail_a2["cpu"] == 77, detail_a2
            assert _state_of(detail_a2) == _state_of(detail_b2), (detail_a2, detail_b2)
            # 列表与详情同源：B 写入后 A 的列表项也必须是同一个状态。
            listed = await _listed(api_a, admin, node_id)
            assert _state_of(listed) == _state_of(detail_a2), (listed, detail_a2)
        finally:
            ws_a.close()
            ws_b.close()

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 2. 重复与乱序：序号是判据，跨实例也不例外
# --------------------------------------------------------------------------- #
def test_duplicate_and_out_of_order_across_instances(api_db: str, pair) -> None:
    inst_a, inst_b = pair

    async def scenario() -> None:
        api_a, api_b = _api(inst_a), _api(inst_b)
        admin = await api_a.ready_token()
        node_id, token = await snap._new_node(api_a, admin, f"node-order-{uuid.uuid4().hex[:8]}")
        url = reporter.reports_url(inst_a.url, node_id)
        boot_id = f"boot-{uuid.uuid4().hex[:10]}"

        report1 = reporter.build_report(
            boot_id=boot_id,
            report_seq=1,
            monotonic_elapsed_ms=10,
            capacity={"cpu_pct": 5, "mem_mb": 10, "cpu_logical_cores": 4, "mem_total_mb": 1024},
        )
        code, receipt = await asyncio.to_thread(reporter._post, url, token, report1, 10.0)
        assert code == 202, receipt
        first_receipt = receipt["data"]
        after_first = _node_row(api_db, node_id)
        assert after_first["cpu_pct"] == 5

        # 同一份内容在原样重发（跨实例）：200，原 receipt 原样返回，状态不推进。
        url_b = reporter.reports_url(inst_b.url, node_id)
        code, replay = await asyncio.to_thread(reporter._post, url_b, token, report1, 10.0)
        assert code == 200, replay
        assert replay["data"] == first_receipt, (replay, first_receipt)
        after_replay = _node_row(api_db, node_id)
        # §9.13.0：普通 reports 永不推进 heartbeat_at（唯一写入方是独立心跳通道），
        # 采样时间列才由 reports 单调推进；重放不推进任何一列。
        assert after_replay["heartbeat_at"] is None, after_replay
        assert after_replay["sampled_at"] == after_first["sampled_at"], (
            after_replay,
            after_first,
        )

        # 序号 2 先在 A 落库；随后序号 2 的**不同内容**到 B → 409 冲突，状态不动。
        report2 = reporter.build_report(
            boot_id=boot_id,
            report_seq=2,
            monotonic_elapsed_ms=20,
            capacity={"cpu_pct": 21, "mem_mb": 20, "cpu_logical_cores": 4, "mem_total_mb": 1024},
        )
        code, accepted = await asyncio.to_thread(reporter._post, url, token, report2, 10.0)
        assert code == 202, accepted
        after_second = _node_row(api_db, node_id)
        assert after_second["cpu_pct"] == 21

        report2_other = reporter.build_report(
            boot_id=boot_id,
            report_seq=2,
            monotonic_elapsed_ms=21,
            capacity={"cpu_pct": 22, "mem_mb": 20, "cpu_logical_cores": 4, "mem_total_mb": 1024},
        )
        code, conflict = await asyncio.to_thread(reporter._post, url_b, token, report2_other, 10.0)
        assert code == 409, conflict
        # `reporter._post` 返回的是完整信封：错误码在 `err`，HTTP 状态是第一个返回值。
        assert conflict["err"] == "node.report_conflict", conflict

        # 旧序号（1）打到 B：409 node.report_out_of_order，旧快照不得覆盖新状态。
        stale = reporter.build_report(
            boot_id=boot_id,
            report_seq=1,
            monotonic_elapsed_ms=30,
            capacity={"cpu_pct": 3, "mem_mb": 9, "cpu_logical_cores": 4, "mem_total_mb": 1024},
        )
        code, out_of_order = await asyncio.to_thread(reporter._post, url_b, token, stale, 10.0)
        assert code == 409, out_of_order
        assert out_of_order["err"] == "node.report_out_of_order", out_of_order
        after_stale = _node_row(api_db, node_id)
        assert after_stale == after_second, (after_stale, after_second)

        # 库里的游标只认序号 2；receipt 是序号 2 的那份。
        seq, received_at, _sha, cursor_receipt = _cursor_row(api_db, node_id, boot_id)
        assert seq == 2, seq
        assert received_at == after_second["sampled_at"], (received_at, after_second)
        # 游标里存的就是序号 2 那份 receipt（jsonb → dict）
        assert cursor_receipt["report_seq"] == 2, cursor_receipt

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 3. 跨实例并发的同序号上报：只能有一个 202
# --------------------------------------------------------------------------- #
def test_concurrent_same_seq_yields_single_accept(api_db: str, pair) -> None:
    inst_a, inst_b = pair

    async def scenario() -> None:
        api_a = _api(inst_a)
        admin = await api_a.ready_token()
        node_id, token = await snap._new_node(api_a, admin, f"node-race-{uuid.uuid4().hex[:8]}")
        urls = [reporter.reports_url(inst_a.url, node_id), reporter.reports_url(inst_b.url, node_id)]
        boot_id = f"boot-{uuid.uuid4().hex[:10]}"

        payload = reporter.build_report(
            boot_id=boot_id,
            report_seq=1,
            monotonic_elapsed_ms=10,
            capacity={"cpu_pct": 42, "mem_mb": 64, "cpu_logical_cores": 4, "mem_total_mb": 2048},
        )
        # 同一份内容同时打到两个实例：幂等重放语义下一个是 202（落库），另一个是 200。
        results = await asyncio.gather(
            *[asyncio.to_thread(reporter._post, url, token, payload, 15.0) for url in urls]
        )
        codes = sorted(code for code, _ in results)
        assert codes == [200, 202], results
        assert results[0][1]["data"] == results[1][1]["data"], results

        seq, _received_at, _sha, _receipt = _cursor_row(api_db, node_id, boot_id)
        assert seq == 1, seq
        assert len(_fetch_all(api_db, "SELECT 1 FROM dfc_node_report_cursor WHERE node_id = %s", (node_id,))) == 1
        assert _node_row(api_db, node_id)["cpu_pct"] == 42

        # 不同序号并发（2/3 交替打到两个实例）：全部 202，最终游标取最大序号，
        # 节点状态为「较新序号」的那份，不因并发乱序而回退。
        reports = {
            2: reporter.build_report(
                boot_id=boot_id, report_seq=2, monotonic_elapsed_ms=20,
                capacity={"cpu_pct": 50, "mem_mb": 65, "cpu_logical_cores": 4, "mem_total_mb": 2048},
            ),
            3: reporter.build_report(
                boot_id=boot_id, report_seq=3, monotonic_elapsed_ms=30,
                capacity={"cpu_pct": 60, "mem_mb": 66, "cpu_logical_cores": 4, "mem_total_mb": 2048},
            ),
        }
        # 严格顺序发送 2→3（跨实例）；seq 是判据，所以 3 先到也只会让 2 被 409 拒——
        # 这里断言的是合法顺序下两个实例都能推进，且最终状态等于最大序号那份。
        for seq_number in (2, 3):
            code, receipt = await asyncio.to_thread(
                reporter._post, urls[seq_number % 2], token, reports[seq_number], 15.0
            )
            assert code == 202, receipt
        final = _node_row(api_db, node_id)
        assert final["cpu_pct"] == 60, final
        assert _cursor_row(api_db, node_id, boot_id)[0] == 3

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 4. 后到的报告带更早的 received_at：状态时间列只进不退（GREATEST）
# --------------------------------------------------------------------------- #
class _ClockShim:
    """只替换 `dfc/services/node/identity.py` 里 `timeutil.utcnow` 的时钟（局部绑定）。

    `identity.py` 用 `from dfc.common import timeutil` 拿到模块对象；本 shim 只绑到
    **identity 模块的全局名**上，其它模块继续看真实时钟，避免污染会话/幂等链路。
    """

    def __init__(self, module: Any) -> None:
        self._module = module
        self.value: Any = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._module, name)

    def utcnow(self):  # noqa: ANN201 - 与 timeutil.utcnow 同签名
        return self.value


def test_late_report_with_older_received_at_does_not_regress(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await snap._new_node(api, admin, f"node-clock-{uuid.uuid4().hex[:8]}")
        boot_id = f"boot-{uuid.uuid4().hex[:10]}"
        received_base = timeutil.utcnow().replace(microsecond=0)
        url = reporter.reports_url(api.base_url, node_id)

        clock = _ClockShim(timeutil)
        clock.value = received_base
        monkeypatch.setattr(identity_service, "timeutil", clock, raising=True)

        newer = reporter.build_report(
            boot_id=boot_id,
            report_seq=1,
            monotonic_elapsed_ms=10,
            collected_at=timeutil.fmt(received_base),
            capacity={"cpu_pct": 7, "mem_mb": 8, "cpu_logical_cores": 4, "mem_total_mb": 512},
        )
        code, receipt = await asyncio.to_thread(reporter._post, url, token, newer, 10.0)
        assert code == 202, receipt
        first = _node_row(api_db, node_id)
        assert first["heartbeat_at"] is None, first
        assert first["sampled_at"] == received_base, first

        # 第二个实例的时钟慢 30 秒（仍在 60s 偏差容忍内）：序号更大 → 接受，
        # 但 heartbeat/sampled 只能前进，绝不能回退到 30 秒前。
        clock.value = received_base - timedelta(seconds=30)
        older = reporter.build_report(
            boot_id=boot_id,
            report_seq=2,
            monotonic_elapsed_ms=20,
            collected_at=timeutil.fmt(clock.value),
            capacity={"cpu_pct": 8, "mem_mb": 9, "cpu_logical_cores": 4, "mem_total_mb": 512},
        )
        code, receipt2 = await asyncio.to_thread(reporter._post, url, token, older, 10.0)
        assert code == 202, receipt2
        second = _node_row(api_db, node_id)
        # 序号更大的迟到报告：采样列只前进不回退（received_at 被时钟垫慢 30s），
        # 而 heartbeat_at 由独立心跳通道独占写，普通 reports 不碰（§9.13.0）。
        assert second["heartbeat_at"] is None, second
        assert second["sampled_at"] == received_base, second
        assert second["cpu_pct"] == 8, second
        assert _cursor_row(api_db, node_id, boot_id)[0] == 2

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 快照过期：60s 冻结页过期 / 180s 进程快照降级，都不报错
# --------------------------------------------------------------------------- #
def test_frozen_page_expires_after_ttl(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = f"node-ttl-{uuid.uuid4().hex[:8]}"
        await base._seed_node(api_db, node_id, status="online", cpu_logical_cores=2, mem_total_mb=256)

        first = await api.get("/nodes?page=1&size=1", token=admin)
        assert first.status == 200, first.raw
        snapshot_id = first.data["snapshot_id"]
        assert isinstance(snapshot_id, str) and snapshot_id.startswith("snp_"), first.data
        same = await api.get(f"/nodes?page=1&size=1&snapshot_id={snapshot_id}", token=admin)
        assert same.status == 200, same.raw
        assert same.data["items"] == first.data["items"]

        # 服务端 60s 固定到期（`node_service.SNAPSHOT_TTL_SECONDS`）：把到期时间拨到过去，
        # 同一 ID 立刻失效，统一 404 `node.snapshot_not_found`；去掉 ID 重取得到新页。
        node_service._SNAPSHOTS[snapshot_id]["expires_at"] = time.monotonic() - 1
        expired = await api.get(f"/nodes?page=1&size=1&snapshot_id={snapshot_id}", token=admin)
        assert expired.status == 404, expired.raw
        assert expired.err == "node.snapshot_not_found", expired.json
        assert node_service.SNAPSHOT_TTL_SECONDS == 60

        fresh = await api.get("/nodes?page=1&size=1", token=admin)
        assert fresh.status == 200, fresh.raw
        assert fresh.data["snapshot_id"] != snapshot_id
        assert fresh.data["items"] == first.data["items"]

    _run(api_db, monkeypatch, scenario)


def test_cross_instance_snapshot_id_is_rejected_not_shared(api_db: str, pair) -> None:
    """契约 :1274 / :443：冻结页不跨实例共享；A 的 `snp_` 在 B 上是 404，不是 500/串页。"""
    inst_a, inst_b = pair

    async def scenario() -> None:
        api_a, api_b = _api(inst_a), _api(inst_b)
        admin = await api_a.ready_token()
        node_id = f"node-xsnap-{uuid.uuid4().hex[:8]}"
        await base._seed_node(api_db, node_id, status="online")

        page_a = await api_a.get("/nodes?page=1&size=10", token=admin)
        assert page_a.status == 200, page_a.raw
        snapshot_id = page_a.data["snapshot_id"]

        cross = await api_b.get(f"/nodes?page=1&size=10&snapshot_id={snapshot_id}", token=admin)
        assert cross.status == 404, cross.raw
        assert cross.err == "node.snapshot_not_found", cross.json

        # 去掉 ID 重取：B 的页内容与 A 的页内容一致（实例不同，状态不漂移）。
        page_b = await api_b.get("/nodes?page=1&size=10", token=admin)
        assert page_b.status == 200, page_b.raw
        assert page_b.data["snapshot_id"] != snapshot_id
        assert [item["id"] for item in page_b.data["items"]] == [
            item["id"] for item in page_a.data["items"]
        ]
        assert page_b.data["total"] == page_a.data["total"]

    support.run(scenario)


def test_stale_process_snapshot_degrades_to_unknown(api_db: str, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await snap._new_node(api, admin, f"node-proc-{uuid.uuid4().hex[:8]}")
        await snap._report(
            api,
            token,
            node_id,
            reporter.build_report(
                boot_id=f"boot-{uuid.uuid4().hex[:10]}",
                report_seq=1,
                monotonic_elapsed_ms=10,
                capacity={"cpu_pct": 1, "mem_mb": 2, "cpu_logical_cores": 2, "mem_total_mb": 256},
                processes=[{"pid": 10, "component": "worker", "name": "dfc-worker"}],
            ),
        )
        fresh = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert fresh.status == 200, fresh.raw
        assert fresh.data["quality"] in snap.FRESH_QUALITY
        assert fresh.data["processes"], fresh.data

        # 180 秒没更新：读路径判 stale，降级为 unknown + processes=null，HTTP 仍 200。
        snap._age_snapshot(api_db, node_id, 181)
        stale = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert stale.status == 200, stale.raw
        assert stale.data["quality"] == "unknown", stale.data
        assert stale.data["quality_reason"] == "stale", stale.data
        assert stale.data["processes"] is None, stale.data

    _run(api_db, monkeypatch, scenario)
