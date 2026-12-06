"""公共错误码目录与实现的一致性（D-243 / task-227）。

契约的验收口径写在 `docs/design/接口契约.md:244`（§3.2 表后注）：

    「错误码由本表、各端点明确列出的专用错误及 §9.9.1 通用错误共同定义；同名错误的状态
    与触发条件须一致，不以手写总数作为验收依据。HTTP 封闭集合以 §3.1 为准。」

也就是说 §3.2 表**不是**全集，但每个对外暴露的 `err` 必须能在契约里找到出处。据此本文件
锁住四件事：

1. §3.2 表里登记的每个码都在 `dfc/common/errors.py` 的 `ERR_SPEC` 里，且 HTTP 状态一致
   （「契约有、实现没登记」＝响应会 500，是真实缺口）。
2. §3.2 表内没有重复行（`idempotency.conflict` 曾在 `:182`/`:219` 各一行，D-243 已去重）。
3. 实现独有的码必须**有账可查**：要么契约正文别处（§9 各端点小节、§3.1）明确写了，
   要么只属于本文件声明的两个集合——内部专用（`INTERNAL_ONLY`，不得出现在响应体 `err`）
   或无调用点（`UNUSED`，登记保留待清理）。
4. 代表端点在真实 HTTP 上返回的 `err` 确实来自契约登记（`ERR_SPEC` + 契约正文），
   而不是实现自造的码。
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from pathlib import Path

import pytest
import tornado.web
from tornado.httpclient import AsyncHTTPClient
from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets

import support

from dfc.common.errors import ERR_SPEC, INTERNAL_ERR, INTERNAL_MESSAGE
from dfc.web.handlers.base import ApiHandler

#: 仓库根（`tests/integration/` 往上两级）
ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "docs" / "design" / "接口契约.md"
ERRORS_PY = ROOT / "dfc" / "common" / "errors.py"

#: 契约 §3.2 的数据行：`| \`code\` | 409 | 场景 | 模板 |`
_ROW = re.compile(r"^\|\s*`([^`]+)`\s*\|\s*(\d{3})\s*\|")

#: §3.2 表后注（`:244`）本身也含 `<entity>.not_found` 这类占位写法，解析时按 ␣ 排除
_PLACEHOLDER = "<entity>.not_found"

#: 内部专用：只在内核/CLI/台账校验里抛出，不经任何 handler，因此不得出现在响应体 `err`。
#: 见 `dfc/common/errors.py` 里同名分组注释（`# 内部专用…`）。
INTERNAL_ONLY = {
    # D-251：`/nodes/{id}/commands` 端点族已按设计移除，只剩 `dfc/services/node/command.py`
    # 的台账校验；表与既有行保留，端点不再挂路由。
    "node.command_conflict",
    "node.command_invalid",
    "node.command_not_found",
    # `dfc/common/tls.py` 启动期签发节点证书时的入参校验（进程启动即失败）。
    "enrollment.invalid",
    # `dfc/cli/scheduler.py` 排程循环的门禁跳过判定。
    "schedule.not_runnable",
}

#: 无调用点：全仓（除本表）零出现，契约正文也没有这三个/两个码，登记保留待与设计方确认。
UNUSED = {
    # 设计 §8.2.6（61 项）定稿的三条专用拒绝：已登记进 `ERR_SPEC`，但当前仓库没有
    # 抛点（没有 `dfc/services/catalog`、`dfc/services/registry`，`dfc/services/resource`
    # 也无「产物回收」概念），契约正文同样未收录，故先列在「无调用点」账目里，
    # 待设计方回填 §3.2 / §8.2.6 后再接真实抛点。
    "catalog.query.invalid",
    "registry.entry_backlog",
    "resource.artifact_reclaim_pending",
    "bus.invalid_window",
    "bus.schema_unsupported",
    "bus.window_unavailable",
    "enrollment.consumed",
    "enrollment.role_not_allowed",
}


def _contract_text() -> str:
    return CONTRACT.read_text(encoding="utf-8")


def _contract_rows() -> list[tuple[str, int]]:
    """按行号区间切 `### 3.2` → `### 3.3` 的表格行，返回 `(code, http)`。"""
    lines = _contract_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("### 3.2"))
    end = next(i for i, line in enumerate(lines) if line.startswith("### 3.3"))
    rows: list[tuple[str, int]] = []
    for line in lines[start:end]:
        match = _ROW.match(line)
        if match is None:
            continue
        code, status = match.group(1), int(match.group(2))
        if code == _PLACEHOLDER:
            continue
        rows.append((code, status))
    return rows


def test_contract_codes_are_registered_with_same_status() -> None:
    """§3.2 的每个码都在 `ERR_SPEC` 里，且 HTTP 状态一字不差。"""
    rows = _contract_rows()
    assert len(rows) >= 100, f"§3.2 表解析疑似失灵，只取到 {len(rows)} 行"
    missing: list[str] = []
    status_diff: list[str] = []
    for code, status in rows:
        spec = ERR_SPEC.get(code)
        if spec is None:
            missing.append(f"{code}({status})")
        elif spec[0] != status:
            status_diff.append(f"{code}: 契约 {status} / 实现 {spec[0]}")
    assert missing == [], f"契约登记但实现未登记（响应会 500）：{missing}"
    assert status_diff == [], f"同名错误状态不一致：{status_diff}"


def test_contract_table_has_no_duplicate_rows() -> None:
    """§3.2 不允许同一个码出现两行（D-243 修掉的 `idempotency.conflict` 就是这种）。"""
    codes = [code for code, _ in _contract_rows()]
    seen: dict[str, int] = {}
    for code in codes:
        seen[code] = seen.get(code, 0) + 1
    duplicated = {code: n for code, n in seen.items() if n > 1}
    assert duplicated == {}, f"§3.2 重复登记：{duplicated}"


def test_implementation_only_codes_are_accounted_for() -> None:
    """实现独有的码：要么契约正文别处写了，要么属于已声明的内部专用/无调用点集合。"""
    contract = _contract_text()
    table_codes = {code for code, _ in _contract_rows()}
    only_impl = set(ERR_SPEC) - table_codes
    unexplained = sorted(
        code
        for code in only_impl
        if code not in contract and code not in INTERNAL_ONLY and code not in UNUSED
    )
    assert unexplained == [], (
        "这些码既不在契约 §3.2 表、也不在正文任何位置，也没有被声明为内部专用/无调用点："
        f"{unexplained}"
    )


def test_zero_occurrence_codes_are_the_declared_sets() -> None:
    """契约全文零出现的码必须正好是「内部专用 ∪ 无调用点」里该出现的那些。

    `schedule.not_runnable` 在 §9.4（`:999`）有正文，所以它不在零出现集合里；其余 9 个
    应当零出现——一旦有人往契约里补登或从 `ERR_SPEC` 删码，这里会立刻变红提醒同步。
    """
    contract = _contract_text()
    absent = sorted(code for code in ERR_SPEC if code not in contract)
    expected = sorted((INTERNAL_ONLY - {"schedule.not_runnable"}) | UNUSED)
    assert absent == expected


def test_internal_only_codes_are_not_referenced_by_handlers() -> None:
    """内部专用的码不得出现在 `dfc/web/` 下——那是它们会进响应体 `err` 的唯一途径。"""
    offenders: list[str] = []
    for path in sorted((ROOT / "dfc" / "web").rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for code in sorted(INTERNAL_ONLY):
            if code in text:
                offenders.append(f"{path.relative_to(ROOT)}:{code}")
    assert offenders == [], f"内部专用码出现在 handler 层：{offenders}"


def test_internal_only_codes_are_documented_in_errors_py() -> None:
    """`dfc/common/errors.py` 里每个内部专用/无调用点码都带分组注释，别让它们无声存在。"""
    text = ERRORS_PY.read_text(encoding="utf-8")
    assert "内部专用" in text
    assert "无调用点" in text
    for code in sorted(INTERNAL_ONLY | UNUSED):
        assert f'"{code}"' in text, f"{code} 不在 ERR_SPEC 里"


def test_endpoint_errors_are_all_contract_registered(api_db: str, monkeypatch) -> None:
    """代表端点：真实 HTTP 返回的 `err` 必须是契约登记过的码，且 `code` 与状态码同值。"""

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            missing_flow = f"fl_missing_{uuid.uuid4().hex[:8]}"

            cases: list[tuple[str, object]] = []

            # 401：未带令牌（契约 §3.2 `auth.required`）
            cases.append(("401 未登录", await api.get("/flows")))
            # 404：未注册路径走兜底（契约 §8.9、§3.2 `common.route_not_found`）
            cases.append(("404 未注册路径", await api.get("/no-such-endpoint", token=token)))
            # 404：实体不存在（契约 §3.2 各实体 `*.not_found`）
            cases.append(("404 流程不存在", await api.get(f"/flows/{missing_flow}", token=token)))
            # 400：请求体缺必需字段 `id`（契约 §3.2 `common.bad_param`：参数形状不合法；
            # 业务字段值不合法是另一条路，由各实体 `*.invalid_inputs` 承担）
            cases.append(("400 缺必需字段", await api.post("/flows", token=token, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, })))
            # 415：请求体类型不受支持（契约 §7.1、§3.2 `common.unsupported_media_type`）
            cases.append(
                (
                    "415 非 JSON 请求体",
                    await api.request(
                        "POST",
                        "/flows",
                        token=token,
                        body="not-json",
                        headers={"Content-Type": "text/plain"},
                    ),
                )
            )
            # 400：幂等键格式非法（契约 §5.3 ①，`common.bad_param`）
            cases.append(
                (
                    "400 幂等键非 UUIDv4",
                    await api.post(
                        "/flows",
                        token=token,
                        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
                            "id": f"fl_{uuid.uuid4().hex[:8]}",
                            "name": "错误码目录用例",
                        },
                        headers={"Idempotency-Key": "not-a-uuid"},
                    ),
                )
            )

            # 409：同键异体（契约 §5.3 ④，`idempotency.conflict`）
            key = str(uuid.uuid4())
            first_body = {
                "workspace_id": support.TEST_WORKSPACE_ID,
                "category_id": support.TEST_CATEGORY_ID,
                "id": f"fl_{uuid.uuid4().hex[:8]}",
                "name": "错误码目录用例",
            }
            first = await api.post(
                "/flows", token=token, body=first_body, headers={"Idempotency-Key": key}
            )
            assert first.status == 201, first.raw
            cases.append(
                (
                    "409 同键异体",
                    await api.post(
                        "/flows",
                        token=token,
                        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "id": f"fl_{uuid.uuid4().hex[:8]}", "name": "另一个流程"},
                        headers={"Idempotency-Key": key},
                    ),
                )
            )

            contract = _contract_text()
            problems: list[str] = []
            for label, resp in cases:
                assert resp.code == resp.status, f"{label}: code 与 HTTP 状态不同值 {resp.raw}"
                assert resp.err, f"{label}: 失败体缺 err {resp.raw}"
                assert resp.err in ERR_SPEC, f"{label}: err 未在 ERR_SPEC 登记 {resp.err}"
                if resp.err not in contract:
                    problems.append(f"{label}: {resp.err}")
            assert problems == [], f"对外暴露的 err 在契约里找不到出处：{problems}"

            expected = {
                "401 未登录": "auth.required",
                "404 未注册路径": "common.route_not_found",
                "404 流程不存在": "flow.not_found",
                "400 缺必需字段": "common.bad_param",
                "415 非 JSON 请求体": "common.unsupported_media_type",
                "400 幂等键非 UUIDv4": "common.bad_param",
                "409 同键异体": "idempotency.conflict",
            }
            actual = {label: resp.err for label, resp in cases}
            assert actual == expected, actual

    support.run(_main)

# --------------------------------------------------------------------------- §8.2.6


def test_section_8_2_6_codes_are_registered() -> None:
    """设计 §8.2.6（61 项定稿）：目录查询、注册表积压、产物回收三条专用拒绝必须已登记。

    这三条此前没有专用码，只能落到泛化的 `common.internal_error`（500 + 同一句
    「服务端处理失败」），运维无法从响应或日志里区分是「查询语法错」还是「回收未完成」。
    """

    expected = {
        "catalog.query.invalid": 400,
        "registry.entry_backlog": 409,
        "resource.artifact_reclaim_pending": 503,
    }
    missing = sorted(code for code in expected if code not in ERR_SPEC)
    assert missing == [], f"§8.2.6 的码未登记（抛出来会 500）：{missing}"
    wrong = {
        code: ERR_SPEC[code][0]
        for code, status in expected.items()
        if ERR_SPEC[code][0] != status
    }
    assert wrong == {}, f"§8.2.6 的码状态与设计不一致：{wrong}"
    for code in sorted(expected):
        assert ERR_SPEC[code][1], f"{code} 缺默认文案"


def test_unhandled_exception_log_carries_code(caplog: pytest.LogCaptureFixture) -> None:
    """未捕获异常：响应 `err` 仍是安全信封，日志行必须带 `code=`，`detail` 不进响应。"""

    class _BoomHandler(ApiHandler):
        anonymous = True

        async def get(self) -> None:
            raise RuntimeError("boom: §8.2.6 日志码探针")

    async def scenario() -> None:
        app = tornado.web.Application([(r"/api/v1/_probe/code-boom", _BoomHandler)])
        sockets = bind_sockets(0, "127.0.0.1")
        server = HTTPServer(app)
        server.add_sockets(sockets)
        port = sockets[0].getsockname()[1]
        client = AsyncHTTPClient()
        try:
            caplog.clear()
            resp = await client.fetch(
                f"http://127.0.0.1:{port}/api/v1/_probe/code-boom", raise_error=False
            )
            body = json.loads(resp.body)
            assert resp.code == 500, (resp.code, body)
            assert body["err"] == INTERNAL_ERR, body
            assert body["message"] == INTERNAL_MESSAGE, body
            assert "boom" not in body["message"], body

            errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
            logged = [r.getMessage() for r in errors if f"code={INTERNAL_ERR}" in r.getMessage()]
            assert logged, [
                (r.name, r.getMessage()) for r in caplog.records if r.levelno >= logging.ERROR
            ]
            # detail 只进日志：异常原文出现在日志里，但绝不出现在响应体。
            assert any("boom" in r.getMessage() for r in caplog.records), [
                r.getMessage() for r in caplog.records
            ]
        finally:
            client.close()
            server.stop()

    caplog.set_level(logging.DEBUG)
    support.run(scenario)
