"""节点环境预检 `environment_check` 的上报链路（`dfc-report` → 平台）集成测试。

为什么要这个文件：设计收口表 D-241 / `接口契约.md:1852` 要求「节点上报 `environment_check`
走安全闭集，passed 才 ready」。接收端早已落地（`dfc/services/node/identity.py` 的
`_environment_check` 只认 `status`+`reason_code` 两键，`_advance_node_sample` 用
`environment_ready = not reported or status == "passed"` 决定要不要建立在线周期），但
**发送端一直没发**：`dfc/cli/reporter.py::build_report` 不产生这个键，`tests/integration/
test_node_bundle_offline_evidence.py:24-28` 也如实注明了「属实现未做，已单独立卡」。

本文件盯住四件事，都是「只做了一半就会静默出错」的地方：

1. 采集结果**键集是闭集**，且不含任何 `FORBIDDEN_REPORT_KEYS`（不得把环境变量/argv/secrets
   抖出去）——`tests/unit/test_node_reporter.py::test_payload_carries_no_forbidden_keys`
   只覆盖了 `build_report` 的默认载荷，采集块本身没人查。
2. **省略该块**与**带了 failed** 在服务端是两种语义：省略记 `not_reported` 且不阻断，带
   failed 才把节点按未就绪处理。所以 `run()` 必须**每轮都带同一份**——只在第一轮带会让
   后续轮次重新满足 `not reported → environment_ready`，把已判 failed 的节点抬成 online。
   这条只有真跑多轮才看得见，故用假 `_post` 抓两轮的真实载荷。
3. failed 的节点**不得上线**，但采样列（`heartbeat_at`/`sampled_at`）照常推进：报文本身
   合法，机器只是没装好依赖，不该表现成「失联」。
4. 回执如实回显 `status`/`reason_code`，便于现场对照（只回两键，不回 `checks` 细节）。
5. **两套闭集不同名，上报前必须归一化**：脚本 stdout 用契约闭集（`接口契约.md:1852`：
   `ok/python_version/dependency_missing/dependency_version/script_missing/hash_mismatch/
   timeout/invalid_result`），而平台侧 report 只认部署闭集（`部署与运维.md:76`：
   `ok/python_missing/python_too_old/dependency_missing/dependency_incompatible/
   artifact_invalid/check_failed/not_reported`）。平台只做 reason_code 的格式校验，闭集外的
   码它会照收，所以这条对齐只能在发送端做，且必须被测试钉住（见第 7 节参数化用例）。
   同时上报体**只留** `status`/`reason_code` 两键，`passed`/`python`/`platform`/`checks`
   是诊断事实，只落本机日志。
"""

from __future__ import annotations

import asyncio
import base64
import json
import threading
import uuid
from typing import Any

import pytest

import support

from dfc.cli import reporter
from dfc.services.node import identity as identity_service
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_identity as node_identity_handlers

#: 只挂本文件需要的路由（与 `test_node_reporter_api.py` 同款：新 pattern 在前，幂等合并）。
DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_identity_handlers.ROUTES)

REGISTER_USER = "ops-preflight"
REGISTER_PASSWORD = "Preflight-Passw0rd!2026"
INSTALL_DIR = "/opt/dfc/preflight"
LINUX_ROOT = "/opt/dfc"

#: 契约闭集（脚本 stdout，`接口契约.md:1852`）→ 部署闭集（上报体，`部署与运维.md:76`）。
#: `(脚本里的码, 上报的 status, 上报的 reason_code)`——这张表就是本卡的验收对象：
#: 改错任何一行，上报体里就会出现闭集外的码，或者出现 `passed` 与 `ok` 以外的码同现。
REASON_MAP_CASES = [
    ("ok", "passed", "ok"),
    ("python_version", "failed", "python_too_old"),
    ("dependency_missing", "failed", "dependency_missing"),
    ("dependency_version", "failed", "dependency_incompatible"),
    # 脚本缺失 / 摘要不符都属「制品校验失败」→ artifact_invalid（failed）。
    ("script_missing", "failed", "artifact_invalid"),
    ("hash_mismatch", "failed", "artifact_invalid"),
    # 执行失败（超时、非法结果）→ check_failed（unknown），不是 not-ready 之外的第三种。
    ("timeout", "unknown", "check_failed"),
    ("invalid_result", "unknown", "check_failed"),
]

#: 一份「依赖缺失」的采集结论：字段集合与 `reporter.collect_environment()` 一致。
FAILED_ENV: dict[str, Any] = {
    "status": "failed",
    "reason_code": "dependency_missing",
    "passed": False,
    "python": "3.8.10",
    "platform": {"os": "linux", "arch": "x86_64"},
    "checks": [
        {"name": "python", "ok": True, "detail": "3.8.10"},
        {"name": "dfc", "ok": False, "detail": "missing"},
    ],
}


def _register_body(name: str, **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": name,
        "install_dir": INSTALL_DIR,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
        "os": "linux",
        "arch": "amd64",
    }
    body.update(extra)
    return body


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """装上平台密钥环与允许根（登记走真实的加密与路径校验，不 mock 它们）。"""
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


async def _register(api: Any, admin: str, name: str) -> str:
    created = await api.post(
        "/nodes",
        token=admin,
        body=_register_body(name),
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    assert created.data["status"] == "pending"  # 登记不等于在线
    return created.data["id"]


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    assert listed.status == 200, listed.raw
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler"],
            "expected_identity_set_revision": listed.data["identity_set_revision"],
        },
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    token = created.data["token_once"]
    assert isinstance(token, str) and token
    return token


# --------------------------------------------------------------------------- #
# 1. 采集块本身：闭集 + 不含禁用键（不需要数据库）
# --------------------------------------------------------------------------- #
def test_collect_environment_is_a_closed_safe_block() -> None:
    """采集块是**诊断**块：6 键、无禁用键、status 闭集内；它本身不是上报体。"""
    env = reporter.collect_environment()
    assert set(env) == set(reporter.ENVIRONMENT_KEYS)
    # 服务端只读两键（`identity.py::_environment_check`），其余键是给人看的诊断信息，
    # 但**任何**键名都不许落进禁用表（`path`/`env`/`args`/… 一出现就是泄漏面）。
    forbidden = {key.lower() for key in identity_service.FORBIDDEN_REPORT_KEYS}
    assert not ({str(key).lower() for key in env} & forbidden)
    assert env["status"] in ("passed", "failed", "unknown")
    assert isinstance(env["reason_code"], str) and env["reason_code"]
    # `passed` 是给人读的冗余布尔，必须与 status 一致，否则现场会看到自相矛盾的两句结论。
    assert env["passed"] is (env["status"] == "passed")
    assert isinstance(env["checks"], list) and env["checks"]
    assert env["checks"][0]["name"] == "python"
    # 采集给出的是**契约**闭集（脚本 stdout 口径），不是上报闭集——两者在下一节对齐。
    assert env["reason_code"] in {
        "ok",
        "python_version",
        "dependency_missing",
        "dependency_version",
        "script_missing",
        "hash_mismatch",
        "timeout",
        "invalid_result",
    }


# --------------------------------------------------------------------------- #
# 2. 多轮上报：每轮都带同一份（不能只带第一轮）
# --------------------------------------------------------------------------- #
def test_run_attaches_environment_check_on_every_cycle(monkeypatch) -> None:
    payloads: list[dict[str, Any]] = []
    stop = threading.Event()

    def _fake_post(url, token, payload, timeout):  # noqa: ANN001 - 与 reporter._post 同签名
        # 心跳腿与状态报告共用模块级 `_post`（`HeartbeatLoop._post = post or _post`），
        # 心跳体只有 `heartbeat_seq`；这里只收状态报告（带 `report_seq` 的那种）。
        if "report_seq" in payload:
            payloads.append(payload)
            if len(payloads) >= 2:
                stop.set()
        return 202, {"data": {"metric_quality": "good"}}

    monkeypatch.setattr(reporter, "_post", _fake_post)
    code = reporter.run(
        api_url="http://127.0.0.1:1",
        node_id="node-fake",
        token="token-fake",
        interval=0.01,
        timeout=1.0,
        stop=stop,
    )
    assert code == 0
    assert len(payloads) == 2, payloads  # 假 _post 在第二轮置 stop，轮次可数
    assert [p["report_seq"] for p in payloads] == [1, 2]
    for payload in payloads:
        # 缺这个键 = 服务端记 `not_reported`，`environment_ready` 又会成立 → 已判 failed
        # 的节点被抬成 online。所以第二轮同样必须带。
        assert payload["environment_check"] == payloads[0]["environment_check"]
        assert payload["environment_check"]["status"] in ("passed", "failed", "unknown")
        # 上报体只允许两键：诊断键（python/platform/checks/passed）一个都不许出现。
        assert set(payload["environment_check"]) == set(reporter.ENVIRONMENT_REPORT_KEYS)


# --------------------------------------------------------------------------- #
# 3. 不传 environment 时仍不写这个键（旧调用方口径不能被改）
# --------------------------------------------------------------------------- #
def test_build_report_keeps_block_absent_without_environment() -> None:
    report = reporter.build_report(boot_id="boot-x", report_seq=1, monotonic_elapsed_ms=1)
    assert "environment_check" not in report


# --------------------------------------------------------------------------- #
# 4. 真发一次 failed：节点保持未就绪，但采样列照常推进
# --------------------------------------------------------------------------- #
def test_failed_environment_keeps_node_not_ready(api_db, monkeypatch) -> None:
    monkeypatch.setattr(reporter, "collect_environment", lambda: dict(FAILED_ENV))

    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-preflight-failed")
        token = await _issue_token(api, admin, node_id)

        code = await asyncio.to_thread(
            reporter.run,
            api_url=api.base_url,
            node_id=node_id,
            token=token,
            once=True,
            timeout=10.0,
        )
        assert code == 0  # 平台受理了这份报告（受理 ≠ 就绪）

        after = await api.get(f"/nodes/{node_id}", token=admin)
        assert after.status == 200, after.raw
        data = after.data
        # 门禁：`_advance_node_sample` 的 `environment_ready` 为假 → 不建立在线周期
        assert data["status"] == "pending"
        assert "环境预检未通过" in (data.get("last_error") or "")
        # 报文在序号与时钟上合法 → 采样列照常推进，不表现成失联
        assert data["heartbeat_at"] is not None
        assert data["sampled_at"] is not None

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 5. 回执如实回显两键（不回 checks 细节）
# --------------------------------------------------------------------------- #
def test_receipt_echoes_environment_status(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-preflight-receipt")
        token = await _issue_token(api, admin, node_id)

        payload = reporter.build_report(
            boot_id="boot-env",
            report_seq=1,
            monotonic_elapsed_ms=1000,
            environment=dict(FAILED_ENV),
        )
        url = reporter.reports_url(api.base_url, node_id)
        status, receipt = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
        assert status == 202, receipt
        echoed = receipt["data"]["environment_check"]
        assert echoed == {"status": "failed", "reason_code": "dependency_missing"}

        after = await api.get(f"/nodes/{node_id}", token=admin)
        assert after.data["status"] == "pending"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. `unknown` 同样不阻断受理，但仍不建立在线周期
# --------------------------------------------------------------------------- #
def test_unknown_environment_is_accepted_but_not_ready(api_db, monkeypatch) -> None:
    async def scenario(api: Any) -> None:
        admin = await api.ready_token()
        node_id = await _register(api, admin, "node-preflight-unknown")
        token = await _issue_token(api, admin, node_id)

        payload = reporter.build_report(
            boot_id="boot-env",
            report_seq=1,
            monotonic_elapsed_ms=1000,
            environment={
                "status": "unknown",
                "reason_code": "invalid_result",
                "passed": False,
                "python": "3.8.10",
                "platform": {"os": "linux", "arch": "x86_64"},
                "checks": [{"name": "python", "ok": True, "detail": "3.8.10"}],
            },
        )
        url = reporter.reports_url(api.base_url, node_id)
        status, receipt = await asyncio.to_thread(reporter._post, url, token, payload, 10.0)
        assert status == 202, receipt
        # 脚本的 `invalid_result` 归一化成部署闭集的 `check_failed`（仍是 unknown）。
        assert receipt["data"]["environment_check"] == {
            "status": "unknown",
            "reason_code": "check_failed",
        }

        after = await api.get(f"/nodes/{node_id}", token=admin)
        assert after.data["status"] == "pending"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 两套闭集的对齐表：逐条打表，且 status 只能由 reason 派生
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("raw", "status", "reason"), REASON_MAP_CASES)
def test_reason_code_is_normalized_to_deployment_closed_set(raw, status, reason) -> None:
    """每条脚本码都要落到部署闭集，且 `passed` 只与 `ok` 同现。

    入参故意给一个**矛盾的** `status="passed"`：归一化必须按 reason 派生 status，
    照抄入参就会把 `python_version` 报成 passed，节点被误判就绪。
    """
    block = reporter.environment_check_block(
        {
            "status": "passed",
            "reason_code": raw,
            "passed": True,
            "python": "3.8.10",
            "platform": {"os": "linux", "arch": "x86_64"},
            "checks": [{"name": "python", "ok": True, "detail": "3.8.10"}],
        }
    )
    assert block == {"status": status, "reason_code": reason}
    assert set(block) == set(reporter.ENVIRONMENT_REPORT_KEYS)
    assert block["reason_code"] in reporter.ENVIRONMENT_REPORT_REASONS
    assert block["status"] in ("passed", "failed", "unknown")
    # 设计原句：`passed` 只配 `ok`。
    assert (block["status"] == "passed") is (block["reason_code"] == "ok")
    # `failed` 不与 `ok`/`not_reported` 同现。
    assert not (block["status"] == "failed" and block["reason_code"] in ("ok", "not_reported"))


@pytest.mark.parametrize(
    "reason",
    [case[2] for case in REASON_MAP_CASES]
    + ["python_missing", "not_reported"],
)
def test_normalization_is_idempotent(reason) -> None:
    """已经在上报闭集里的码不能被二次归一化改掉（`run()` 与 `build_report` 会连续归一化）。"""
    once = reporter.environment_check_block({"reason_code": reason})
    assert once["reason_code"] == reason
    assert reporter.environment_check_block(once) == once


@pytest.mark.parametrize("environment", [None, {}, {"reason_code": ""}, {"reason_code": "brand_new"}])
def test_unknown_reason_code_fails_closed(environment) -> None:
    """认不出的码/缺失的码一律记 `check_failed`/`unknown`，绝不静默成 passed。"""
    assert reporter.environment_check_block(environment) == {
        "status": "unknown",
        "reason_code": "check_failed",
    }


def test_report_block_drops_diagnostic_keys() -> None:
    """6 键诊断块进 report 只剩两键：`passed/python/platform/checks` 一律不上传。"""
    report = reporter.build_report(
        boot_id="boot-two-keys",
        report_seq=1,
        monotonic_elapsed_ms=1,
        environment=dict(FAILED_ENV),
    )
    block = report["environment_check"]
    assert set(block) == set(reporter.ENVIRONMENT_REPORT_KEYS)
    assert block == {"status": "failed", "reason_code": "dependency_missing"}
    for diagnostic_key in ("passed", "python", "platform", "checks"):
        assert diagnostic_key not in block
