"""节点侧上报客户端 `dfc-report`（`dfc/cli/reporter.py`）集成测试。

为什么要这个文件：平台侧「待接入 → 在线」只由**合格报告**建立
（`dfc/services/node/identity.py` 的 `_advance_node_sample`：`metric_quality == "good"`
才把 `pending|lost → online`）。此前仓库里只有接收端
（`POST /api/v1/internal/nodes/{id}/reports`），没有任何发送端，于是「登记 → 签发令牌 → 本机
部署」之后节点永远停在待接入。本用例把闭环跑成一条断言链：

1. 登记节点（带 os/arch，接入指引才给得出安装包）→ 状态 `pending`
2. `POST /nodes/{id}/identities` 签发一次性令牌（CAS：`expected_identity_set_revision`）
3. 用 `reporter.run(once=True)` 真的发一次 HTTP 上报
4. `GET /nodes/{id}` → `online`、`cpu_cores` 落库、`heartbeat_at`/`sampled_at` 有值、
   `quota` 按首次默认配额从 `cpu_default/0` 推进到 1 次修订
5. 同一份 payload 重发 → 200 幂等重放且**不推进**采样（`replayed: true`）
6. 令牌不对 → 客户端按「重试无意义」退出（返回 2），不会无限重试

`reporter.run` 是同步 urllib 实现，所以放在线程里跑（`asyncio.to_thread`），
否则会卡住同进程里的 tornado 事件循环。
"""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from typing import Any

import psycopg
import pytest

import support

from dfc.cli import reporter
from dfc.services.node import identity as identity_service
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers

#: 只挂本文件需要的路由（与 `test_node_identity_api.py` 同款：新 pattern 在前，幂等合并）。
DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_identity_handlers.ROUTES)

#: 契约 :1217：登记必填 `install_dir` + OS 账号口令；:1221 缺字段 400。
#: 这些常量只出现在请求里，平台回执绝不回显（`_register_body` 因此是唯一的构造点）。
REGISTER_USER = "ops-reporter"
REGISTER_PASSWORD = "Reporter-Passw0rd!2026"
INSTALL_DIR = "/opt/dfc/reporter"
#: 允许根是部署侧受控配置（部署与运维 :102），未配置等于「没有任何允许的根」。
LINUX_ROOT = "/opt/dfc"


def _register_body(name: str, ip: str | None = None, **extra: Any) -> dict[str, Any]:
    """契约 :1217 的登记请求体：`name`,`ip`,`install_dir`,`username`,`password`[,`os`,`arch`]。"""
    body: dict[str, Any] = {
        "name": name,
        "install_dir": INSTALL_DIR,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    if ip is not None:
        body["ip"] = ip
    body.update(extra)
    return body


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """装上平台密钥环与允许根，登记因此走真实的加密与路径校验路径（不 mock 它们）。

    `dfc/services/node/credentials.py` 走 `config.load_keyring()` 读环境变量（每次调用都读），
    所以必须在这里 setenv；`support.running_api` 注入的 `AppContext.keyring` 它不看。
    允许根未配置时登记一律 400 `node.install_dir_invalid`（D-139 fail closed）。
    """
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode("ascii"))
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps([LINUX_ROOT]))
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", raising=False)


# --------------------------------------------------------------------------- #
# harness
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    """签发该节点的上报令牌（秘密只在首次 201 出现）。"""
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    revision = listed.data["identity_set_revision"]
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler"],
            "expected_identity_set_revision": revision,
        },
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    token = created.data["token_once"]
    assert isinstance(token, str) and token
    return token


# --------------------------------------------------------------------------- #
# 1. 闭环：登记 → 令牌 → 上报 → 在线
# --------------------------------------------------------------------------- #
def test_reporter_brings_node_online(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-report", "10.9.0.1", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        assert created.data["status"] == "pending"  # 登记不等于在线
        assert created.data["heartbeat_at"] is None

        token = await _issue_token(api, admin, node_id)

        # 真的发一次（线程里，避免阻塞同进程的事件循环）
        code = await asyncio.to_thread(
            reporter.run,
            api_url=api.base_url,
            node_id=node_id,
            token=token,
            once=True,
            timeout=10.0,
        )
        assert code == 0

        after = await api.get(f"/nodes/{node_id}", token=admin)
        assert after.status == 200, after.raw
        data = after.data
        assert data["status"] == "online"  # 报告使节点从待接入转为在线
        assert data["heartbeat_at"] is not None
        assert data["sampled_at"] is not None
        # 容量落库：cpu_cores 来自报告，首次默认配额据此推进一次修订
        assert isinstance(data["cpu_cores"], int) and data["cpu_cores"] > 0
        assert data["quota_source"] == "cpu_default"
        assert data["quota_revision"] == 1
        assert data["quota"] == data["cpu_cores"]
        # 上报带上了客户端版本
        assert data["version"] not in (None, "")

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 重发幂等：不重复记账、不推进采样
# --------------------------------------------------------------------------- #
def test_reporter_replay_does_not_advance_sampling(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-replay", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)

        payload = reporter.build_report(
            boot_id="boot-1", report_seq=1, monotonic_elapsed_ms=1234
        )
        url = reporter.reports_url(api.base_url, node_id)
        # 契约：202 = 新上报已收；200 = 同 seq 同内容重放（回原 receipt，且不推进任何 last_seen）
        first_code, first_receipt = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
        assert first_code == 202, first_code
        sampled = (await api.get(f"/nodes/{node_id}", token=admin)).data["sampled_at"]
        assert sampled is not None

        second_code, second_receipt = await asyncio.to_thread(
            reporter._post, url, token, payload, 10.0
        )
        assert second_code == 200, second_code
        # 回的就是第一次那份 receipt，不另造一份
        assert second_receipt == first_receipt
        # 幂等重放不推进 last_seen：采样时间原样不变
        again = (await api.get(f"/nodes/{node_id}", token=admin)).data["sampled_at"]
        assert again == sampled

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 凭据错误：立刻放弃（不无限重试）
# --------------------------------------------------------------------------- #
def test_reporter_gives_up_on_bad_token(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-badtoken", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]

        code = await asyncio.to_thread(
            reporter.run,
            api_url=api.base_url,
            node_id=node_id,
            token="not-a-real-token",
            once=True,
            timeout=10.0,
        )
        assert code == 2  # 凭据/节点问题重试无意义

        still = await api.get(f"/nodes/{node_id}", token=admin)
        assert still.data["status"] == "pending"  # 没有合格报告就不会上线

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4. 进程快照超限：整份拒绝（receipt unknown），节点不因该样本上线
# --------------------------------------------------------------------------- #
def _process_rows(dsn: str, node_id: str) -> list[tuple]:
    """直接看库里的进程快照行（`dfc_node_process`），验证「原子替换 / 保留旧快照」。"""
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pid, sampled_at FROM dfc_node_process WHERE node_id = %s ORDER BY pid",
            (node_id,),
        )
        return cur.fetchall()


def test_report_with_too_many_processes_is_rejected_as_unknown(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-toomany", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)

        rows = [
            {"pid": pid, "name": "dfc-worker", "cpu_pct": 1, "mem_mb": 2, "uptime_s": 3}
            for pid in range(1, identity_service.MAX_REPORT_PROCESSES + 2)
        ]
        assert len(rows) == 257
        payload = reporter.build_report(
            boot_id="boot-toomany", report_seq=1, monotonic_elapsed_ms=10, processes=rows
        )
        # 客户端照实发 257 条（自己采集时就会整份拒绝，这里模拟绕过客户端校验的上报）
        assert len(payload["processes"]) == 257

        code, receipt = await asyncio.to_thread(
            reporter._post, reporter.reports_url(api.base_url, node_id), token, payload, 10.0
        )
        assert code == 202, receipt
        data = receipt["data"]
        assert data["metric_quality"] == "unknown"
        assert data["quality_reason"] == "too_many_processes"
        snapshot = data["process_snapshot"]
        assert (
            snapshot["present"],
            snapshot["reported"],
            snapshot["accepted"],
            snapshot["quality"],
            snapshot["reason"],
            snapshot["sampled_at"],
        ) == (True, 257, False, "unknown", "too_many_processes", None)

        after = (await api.get(f"/nodes/{node_id}", token=admin)).data
        assert after["status"] == "pending"  # 不合格样本绝不推进 last_success/在线状态
        assert after["heartbeat_at"] is None
        assert after["sampled_at"] is None
        assert _process_rows(api_db, node_id) == []  # 不截断写入前 256 条

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 「省略 processes」与「有效空数组」必须可区分
# --------------------------------------------------------------------------- #
def test_omitted_processes_is_distinct_from_valid_empty(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-snapshot", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)
        url = reporter.reports_url(api.base_url, node_id)

        # 1) 带一条合格进程：快照落库，节点上线
        seq1 = reporter.build_report(
            boot_id="boot-snapshot",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[{"pid": 4242, "name": "dfc-worker", "cpu_pct": 5, "mem_mb": 7, "uptime_s": 9}],
        )
        code, first = await asyncio.to_thread(reporter._post, url, token, seq1, 10.0)
        assert code == 202, first
        snap1 = first["data"]["process_snapshot"]
        assert (snap1["present"], snap1["reported"], snap1["accepted"], snap1["quality"]) == (
            True,
            1,
            True,
            "good",
        )
        assert snap1["sampled_at"] is not None
        stored = _process_rows(api_db, node_id)
        assert [row[0] for row in stored] == [4242]
        sampled_at = stored[0][1]
        assert (await api.get(f"/nodes/{node_id}", token=admin)).data["status"] == "online"

        # 2) 省略 processes：按「未提供」处理 —— 不刷新进程采样时间、旧快照原样保留
        seq2 = reporter.build_report(boot_id="boot-snapshot", report_seq=2, monotonic_elapsed_ms=20)
        assert "processes" not in seq2
        code, second = await asyncio.to_thread(reporter._post, url, token, seq2, 10.0)
        assert code == 202, second
        snap2 = second["data"]["process_snapshot"]
        assert (
            snap2["present"],
            snap2["reported"],
            snap2["accepted"],
            snap2["quality"],
            snap2["reason"],
            snap2["sampled_at"],
        ) == (False, None, False, "unknown", "missing", None)
        # 心跳照常推进（只有进程块记 missing），但进程快照的时间戳一个字节都不动
        assert second["data"]["metric_quality"] == "good"
        assert _process_rows(api_db, node_id) == [(4242, sampled_at)]

        # 3) 合法空数组：这才是「受管范围确实为空」，快照被原子替换成空
        seq3 = reporter.build_report(
            boot_id="boot-snapshot", report_seq=3, monotonic_elapsed_ms=30, processes=[]
        )
        code, third = await asyncio.to_thread(reporter._post, url, token, seq3, 10.0)
        assert code == 202, third
        snap3 = third["data"]["process_snapshot"]
        assert (
            snap3["present"],
            snap3["reported"],
            snap3["accepted"],
            snap3["quality"],
            snap3["reason"],
        ) == (True, 0, True, "good", None)
        assert snap3["sampled_at"] is not None
        assert _process_rows(api_db, node_id) == []

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. 容量落库：报告带了主机资源，详情就必须读得出
# --------------------------------------------------------------------------- #
def test_report_capacity_is_visible_in_detail(api_db, monkeypatch) -> None:
    """「CPU 内存总览没有任何数值」的归因用例。

    落库侧 `_advance_node_sample` 用 `COALESCE` 写 `cpu_pct` / `mem_mb` /
    `cpu_logical_cores` / `mem_total_mb`（`dfc/services/node/identity.py:1325-1342`）：
    报告里带了就必须落库、详情必须读得出。反过来说，详情为 `None` 说明这个节点
    **从未上报过这些键**（例如手工种行或旧客户端），不是实现丢字段。

    注意上报键名：逻辑核是 `capacity.cpu_cores`（兼容 `host_logical_cpus`），
    `_report_logical_cores`（同文件 :1204-1219）明确拒绝 bool/字符串/小数（400），
    不认识 `cpu_logical_cores` 这个键。
    """
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-capacity", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)

        payload = reporter.build_report(
            boot_id="boot-capacity",
            report_seq=1,
            monotonic_elapsed_ms=1000,
            capacity={
                "cpu_cores": 8,
                "mem_total_mb": 16384,
                "cpu_pct": 37,
                "mem_mb": 4096,
                "disk_free_mb": 51200,
            },
        )
        code, receipt = await asyncio.to_thread(
            reporter._post, reporter.reports_url(api.base_url, node_id), token, payload, 10.0
        )
        assert code == 202, receipt

        detail = await api.get(f"/nodes/{node_id}", token=admin)
        assert detail.status == 200, detail.raw
        data = detail.data
        # 机器事实：逻辑核与内存总量（详情同时给兼容别名 cpu_cores）
        assert data["cpu_logical_cores"] == 8, data
        assert data["cpu_cores"] == 8, data
        assert data["mem_total_mb"] == 16384, data
        # 使用率：报告里的 cpu_pct / mem_mb 落到 DTO 的 cpu / mem
        assert data["cpu"] == 37, data
        assert data["mem"] == 4096, data
        assert data["sampled_at"] is not None

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 组件状态：受理报告必须与报告同一事务落库（契约 §9.17.4）
# --------------------------------------------------------------------------- #
def _component_rows(dsn: str, node_id: str) -> dict[str, dict[str, Any]]:
    """直接看库里的 NODE 组件状态行（scope='node' 固定 worker/report/nats）。"""
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT component, liveness, readiness, instance_id, quality, last_seen_at,"
            " evidence_revision, received_at FROM dfc_component_status"
            " WHERE scope = 'node' AND node_id = %s ORDER BY component",
            (node_id,),
        )
        names = [column.name for column in cur.description]
        return {row[0]: dict(zip(names, row)) for row in cur.fetchall()}


def test_report_lands_component_status_and_replay_does_not(api_db, monkeypatch) -> None:
    """NODE 报告要落 `dfc_component_status`（此前 `update_from_report` 全仓零调用，
    `/system/components` 的 node 三项永远是 unknown）。同时钉住四条边界：

    1. 首次受理：三行都出现，worker/nats 来自进程快照、report 由「报告到了」证明；
    2. 幂等重放（200）：组件行一字不改（不推进 last_seen_at / received_at）；
    3. 同一 seq 不同内容（409 report_conflict）：不写组件状态；
    4. 旧 boot 的迟到报告：代际校验拒绝，不覆盖当前实例。
    """
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        created = await api.post(
            "/nodes",
            token=admin,
            body=_register_body("node-components", os="linux", arch="amd64"),
            headers={"Idempotency-Key": _key()},
        )
        assert created.status == 201, created.raw
        node_id = created.data["id"]
        token = await _issue_token(api, admin, node_id)
        url = reporter.reports_url(api.base_url, node_id)
        assert _component_rows(api_db, node_id) == {}  # 未上报前没有任何组件事实

        processes = [
            {"component": "worker", "pid": 4101, "name": "dfc-worker",
             "cpu_pct": 1.0, "mem_mb": 64.0, "uptime_s": 30},
            {"component": "nats", "pid": 4202, "name": "nats-server",
             "cpu_pct": 0.5, "mem_mb": 12.0, "uptime_s": 30},
            {"component": "report", "pid": 4303, "name": "dfc-report",
             "cpu_pct": 1.5, "mem_mb": 40.0, "uptime_s": 30},
        ]
        payload = reporter.build_report(
            boot_id="boot-components", report_seq=7, monotonic_elapsed_ms=1234,
            processes=processes, quality="good",
        )
        code, receipt = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
        assert code == 202, receipt

        rows = _component_rows(api_db, node_id)
        assert set(rows) == {"worker", "report", "nats"}
        observed = {
            name: (row["liveness"], row["readiness"], row["instance_id"], row["quality"])
            for name, row in rows.items()
        }
        assert observed == {
            "worker": ("alive", "unknown", "boot-components:4101", "valid"),
            "nats": ("alive", "unknown", "boot-components:4202", "valid"),
            "report": ("alive", "unknown", "boot-components:4303", "valid"),
        }
        assert all(row["last_seen_at"] is not None for row in rows.values())

        # 幂等重放：200 回原 receipt，组件行不变（同一份证据不重复记账）
        replay_code, replay_receipt = await asyncio.to_thread(
            reporter._post, url, token, payload, 10.0
        )
        assert replay_code == 200, replay_receipt
        assert replay_receipt == receipt
        assert _component_rows(api_db, node_id) == rows

        # 同一 seq 不同内容：409，且不写组件状态
        conflict = reporter.build_report(
            boot_id="boot-components", report_seq=7, monotonic_elapsed_ms=1235,
            processes=[{"component": "worker", "pid": 9999, "name": "dfc-worker",
                        "cpu_pct": 1.0, "mem_mb": 64.0, "uptime_s": 30}],
            quality="good",
        )
        conflict_code, conflict_body = await asyncio.to_thread(
            reporter._post, url, token, conflict, 10.0
        )
        assert conflict_code == 409, conflict_body
        assert _component_rows(api_db, node_id) == rows

        # 旧 boot 的迟到报告：新代际只接受 seq=1，旧 boot 的高序号不得覆盖当前实例
        stale = reporter.build_report(
            boot_id="boot-ancient", report_seq=9, monotonic_elapsed_ms=10,
            processes=[{"component": "worker", "pid": 1, "name": "dfc-worker",
                        "cpu_pct": 1.0, "mem_mb": 64.0, "uptime_s": 30}],
            quality="good",
        )
        stale_code, stale_body = await asyncio.to_thread(reporter._post, url, token, stale, 10.0)
        assert stale_code == 202, stale_body
        assert _component_rows(api_db, node_id) == rows

    _run(api_db, monkeypatch, scenario)
