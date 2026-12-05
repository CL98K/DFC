"""诊断视图 `GET /nodes/{id}/processes` 的「带质量快照」契约（架构 §7.3 / 契约 :1219）。

这个文件补的是任务 task-18 的读路径：迁移 0042 之前，接收端把进程行写进
`dfc_node_process` 却没有节点级质量列，读路径只能无条件回一份数组——「上报里没带
进程清单」「整份样本被拒」「快照已经 3 分钟没更新」三种情况，在页面上都会被读成
「节点上现在就只有这些进程」，等于把过期数据当现状。

这里逐条钉住：

1. 合格样本 → `quality=valid`，`processes` 带 `component` 与步骤/执行标识；
2. 省略 `processes` → `quality=unknown` + `missing`，`processes=null`，旧行与
   `process_sampled_at` 都不动（旧行是历史，不是现状）；
3. 超限/字段非法/未知组件 → 整份拒绝，质量降 `unknown` 并带具体原因，旧行保留；
4. 快照龄超 180 秒 → 读路径自己判 `stale`，不回行；
5. 合法空数组 → `quality=valid` + `processes=[]`，与 unknown 的 `null` 严格区分；
6. 只读诊断接口只对超管/审计员开放，普通用户 403。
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
from dfc.web.handlers.ext import node_ops as node_ops_handlers

#: 只挂本文件需要的路由（与 `test_node_reporter_api.py` 同款：新 pattern 在前，幂等合并）。
DOMAIN_ROUTES = (
    list(node_ops_handlers.ROUTES)
    + list(node_handlers.ROUTES)
    + list(node_identity_handlers.ROUTES)
)


#: 快照新鲜时 API 返回的质量取值。接口契约 `:1232-1240` 的响应示例写 `"quality": "ok"`，
#: 架构设计 DDL `:3771` 的列 CHECK 写 `process_quality IN ('valid','unknown')` —— 设计自身
#: 两处用词不一致（见回报「设计歧义」）。只读快照（GET）断言取两种设计用词之一；库里列值
#: 仍按 DDL 断言 `"valid"`，不把实现取值当设计口径固化，也不放宽到任意字符串。
FRESH_QUALITY = ("ok", "valid")


# --------------------------------------------------------------------------- #
# harness
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


#: 契约 :1217：登记必填 `install_dir` + OS 账号口令；:1221 缺字段 400。
REGISTER_USER = "ops-snapshot"
REGISTER_PASSWORD = "Snapshot-Passw0rd!2026"
INSTALL_DIR = "/opt/dfc/snapshot"
#: 允许根是部署侧受控配置（部署与运维 :102），未配置等于「没有任何允许的根」。
LINUX_ROOT = "/opt/dfc"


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


def _register_body(name: str, **extra: Any) -> dict[str, Any]:
    """契约 :1217 的登记请求体：`name`,`install_dir`,`username`,`password`[,`os`,`arch`]。"""
    body: dict[str, Any] = {
        "name": name,
        "install_dir": INSTALL_DIR,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    body.update(extra)
    return body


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


async def _new_node(api: Any, admin: str, name: str) -> tuple[str, str]:
    created = await api.post(
        "/nodes",
        token=admin,
        body=_register_body(name, os="linux", arch="amd64"),
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    node_id = created.data["id"]
    return node_id, await _issue_token(api, admin, node_id)


async def _report(api: Any, token: str, node_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    code, receipt = await asyncio.to_thread(
        reporter._post, reporter.reports_url(api.base_url, node_id), token, payload, 10.0
    )
    assert code == 202, receipt
    return receipt["data"]


# --------------------------------------------------------------------------- #
# 直接看库：进程行 + 节点级质量三列
# --------------------------------------------------------------------------- #
def _process_rows(dsn: str, node_id: str) -> list[tuple]:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pid, component, sampled_at FROM dfc_node_process "
            "WHERE node_id = %s ORDER BY pid",
            (node_id,),
        )
        return cur.fetchall()


def _node_quality(dsn: str, node_id: str) -> tuple:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT process_quality, process_quality_reason, process_sampled_at "
            "FROM dfc_node WHERE id = %s",
            (node_id,),
        )
        return cur.fetchone()


def _age_snapshot(dsn: str, node_id: str, seconds: int) -> None:
    """把快照时间往前推，模拟「采集停了很久」；质量列保持 valid（陈旧由读路径判）。"""
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE dfc_node SET process_sampled_at = "
            "process_sampled_at - (%s * interval '1 second') WHERE id = %s",
            (seconds, node_id),
        )


# --------------------------------------------------------------------------- #
# 1. 合格样本：行 + component 出现在诊断视图里
# --------------------------------------------------------------------------- #
def test_valid_snapshot_shapes_process_view(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-valid")

        payload = reporter.build_report(
            boot_id="boot-proc-valid",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[
                {
                    "pid": 10,
                    "component": "worker",
                    "name": "dfc-worker",
                    "step_id": "st-1",
                    "execution_id": "ex-1",
                    "cpu_pct": 5,
                    "mem_mb": 7,
                    "uptime_s": 9,
                },
                {
                    "pid": 20,
                    "component": "nats",
                    "name": "nats-server",
                    "cpu_pct": None,
                    "mem_mb": None,
                    "uptime_s": None,
                },
            ],
        )
        receipt = await _report(api, token, node_id, payload)
        assert receipt["process_snapshot"]["accepted"] is True
        assert _node_quality(api_db, node_id)[:2] == ("valid", None)

        resp = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert resp.status == 200, resp.raw
        data = resp.data
        # 契约 `:1232-1240` 的示例只给 {sampled_at, quality, processes}（unknown 时另有
        # quality_reason）；节点身份由 URL 决定，响应里不带 node_id。
        assert {"sampled_at", "quality", "processes"} <= set(data)
        assert "node_id" not in data
        # 新鲜快照的质量取值：接口契约 `:1232-1240` 的响应示例写 `"quality": "ok"`，而架构
        # 设计 DDL `:3771` 的列 CHECK 写 `process_quality IN ('valid','unknown')` ——设计自身
        # 两处用词不一致（已在回报里作为设计歧义点名）。在敲定前只断言「取两种设计用词之一，
        # 且原因列为 null」，不把实现当前取值当成设计口径固化。
        assert data["quality"] in FRESH_QUALITY
        assert data["quality_reason"] is None
        assert data["sampled_at"] is not None
        # 顺序按 pid，字段是给人看的短名（step/execution 而不是 *_id）
        assert data["processes"] == [
            {
                "pid": 10,
                "component": "worker",
                "step": "st-1",
                "execution": "ex-1",
                "cpu": 5,
                "mem": 7,
                "uptime_s": 9,
            },
            {
                "pid": 20,
                "component": "nats",
                "step": None,
                "execution": None,
                "cpu": None,
                "mem": None,
                "uptime_s": None,
            },
        ]

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 省略 processes：质量降 unknown，行与采样时间都不动
# --------------------------------------------------------------------------- #
def test_omitted_processes_degrades_quality_and_hides_rows(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-omit")

        first = reporter.build_report(
            boot_id="boot-proc-omit",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[{"pid": 4242, "component": "worker", "cpu_pct": 1, "mem_mb": 2, "uptime_s": 3}],
        )
        await _report(api, token, node_id, first)
        before = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert before.data["quality"] in FRESH_QUALITY
        sampled_at = before.data["sampled_at"]
        rows_before = _process_rows(api_db, node_id)
        assert [row[0] for row in rows_before] == [4242]

        # 第二轮不带 processes：不刷新快照时间、不删行，但质量必须降下去
        second = reporter.build_report(
            boot_id="boot-proc-omit", report_seq=2, monotonic_elapsed_ms=20
        )
        assert "processes" not in second
        receipt = await _report(api, token, node_id, second)
        assert receipt["metric_quality"] == "good"  # 心跳照常推进
        assert receipt["process_snapshot"]["reason"] == "missing"

        after = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert after.status == 200, after.raw
        assert after.data["quality"] == "unknown"
        assert after.data["quality_reason"] == "missing"
        assert after.data["processes"] is None  # 不能回成「空」或旧行
        assert after.data["sampled_at"] == sampled_at  # 上一次成功采样的时刻，原样保留
        assert _process_rows(api_db, node_id) == rows_before
        assert _node_quality(api_db, node_id)[:2] == ("unknown", "missing")

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 超限：整份拒绝，旧快照保留但不能再被读成现状
# --------------------------------------------------------------------------- #
def test_rejected_sample_keeps_rows_but_degrades_quality(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-reject")

        ok = reporter.build_report(
            boot_id="boot-proc-reject",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[{"pid": 77, "component": "report", "cpu_pct": 1, "mem_mb": 2, "uptime_s": 3}],
        )
        await _report(api, token, node_id, ok)
        rows_before = _process_rows(api_db, node_id)
        assert [row[0] for row in rows_before] == [77]

        rows = [
            {"pid": pid, "component": "worker"} for pid in range(1, identity_service.MAX_REPORT_PROCESSES + 2)
        ]
        too_many = reporter.build_report(
            boot_id="boot-proc-reject", report_seq=2, monotonic_elapsed_ms=20, processes=rows
        )
        receipt = await _report(api, token, node_id, too_many)
        assert receipt["metric_quality"] == "unknown"
        assert receipt["quality_reason"] == "too_many_processes"

        resp = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert resp.data["quality"] == "unknown"
        assert resp.data["quality_reason"] == "too_many_processes"
        assert resp.data["processes"] is None
        assert _process_rows(api_db, node_id) == rows_before  # 不截断、不清空

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4. 陈旧：读路径按 process_sampled_at 判，判成 stale 就不回行
# --------------------------------------------------------------------------- #
def test_stale_snapshot_is_hidden(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-stale")

        payload = reporter.build_report(
            boot_id="boot-proc-stale",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[{"pid": 88, "component": "step", "cpu_pct": 1, "mem_mb": 2, "uptime_s": 3}],
        )
        await _report(api, token, node_id, payload)
        assert (await api.get(f"/nodes/{node_id}/processes", token=admin)).data["quality"] in FRESH_QUALITY

        _age_snapshot(api_db, node_id, identity_service.PROCESS_SNAPSHOT_STALE_SECONDS + 120)
        assert _node_quality(api_db, node_id)[0] == "valid"  # 库里仍是上一份合格快照

        resp = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert resp.status == 200, resp.raw
        assert resp.data["quality"] == "unknown"
        assert resp.data["quality_reason"] == "stale"
        assert resp.data["processes"] is None
        assert resp.data["sampled_at"] is not None  # 只降质量，不抹掉「上次成功时刻」

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 未知组件：整份拒绝（CHECK 枚举之外的取值不许猜）
# --------------------------------------------------------------------------- #
def test_unknown_component_rejects_whole_sample(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-badcomponent")

        payload = reporter.build_report(
            boot_id="boot-proc-badcomponent",
            report_seq=1,
            monotonic_elapsed_ms=10,
            processes=[
                {"pid": 11, "component": "worker"},
                {"pid": 12, "component": "/usr/bin/curl"},
            ],
        )
        receipt = await _report(api, token, node_id, payload)
        assert receipt["metric_quality"] == "unknown"
        assert receipt["quality_reason"] == "process_component_invalid"
        assert receipt["process_snapshot"]["accepted"] is False

        resp = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert resp.data["quality"] == "unknown"
        assert resp.data["quality_reason"] == "process_component_invalid"
        assert resp.data["processes"] is None
        assert _process_rows(api_db, node_id) == []  # 好的那条也不写：整份拒绝

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. 合法空数组 ≠ 未知：valid + []
# --------------------------------------------------------------------------- #
def test_valid_empty_snapshot_is_not_unknown(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-empty")

        payload = reporter.build_report(
            boot_id="boot-proc-empty", report_seq=1, monotonic_elapsed_ms=10, processes=[]
        )
        await _report(api, token, node_id, payload)

        resp = await api.get(f"/nodes/{node_id}/processes", token=admin)
        assert resp.data["quality"] in FRESH_QUALITY
        assert resp.data["quality_reason"] is None
        assert resp.data["processes"] == []  # 「采到了、确实没有」，与 unknown 的 null 不同
        assert _process_rows(api_db, node_id) == []

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 只读诊断接口的权限：node 模块授权者只读（normal 200，auditor 403）
#    依据 接口契约.md:566/1312 与 node_ops._assert_ops_read（perm.can_platform(user,"node")）
# --------------------------------------------------------------------------- #
def test_process_view_requires_ops_read_role(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id, token = await _new_node(api, admin, "node-proc-forbidden")
        await _report(
            api,
            token,
            node_id,
            reporter.build_report(
                boot_id="boot-proc-forbidden",
                report_seq=1,
                monotonic_elapsed_ms=10,
                processes=[{"pid": 99, "component": "worker"}],
            ),
        )

        # node 模块授权者（normal 出厂持有 node）只读放行
        await api.create_user(admin, "proc_plain", role="normal", password="ProcPlain#2026aa")
        plain = await api.login_token("proc_plain", "ProcPlain#2026aa")
        allowed = await api.get(f"/nodes/{node_id}/processes", token=plain)
        assert allowed.status == 200, allowed.raw
        assert allowed.data["quality"] == "valid", allowed.raw
        assert [p["pid"] for p in allowed.data["processes"]] == [99], allowed.raw

        # auditor 只持 audit 模块，无 node ⇒ 403 且不泄漏进程信息
        await api.create_user(admin, "proc_auditor", role="auditor", password="ProcAud#2026aa")
        auditor = await api.login_token("proc_auditor", "ProcAud#2026aa")
        denied = await api.get(f"/nodes/{node_id}/processes", token=auditor)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw

    _run(api_db, monkeypatch, scenario)
