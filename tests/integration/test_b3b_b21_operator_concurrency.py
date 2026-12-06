"""B21（集成）：并发改版本必须得到 409，试算必须跑库里的代码。

审计依据 `docs/impl/full-repository-audit-2026-12-06.md:216`。这里是真库 + 真 HTTP，
只覆盖两件协议层能观察到的后果：

1. 两个同 `base_version` 的 PUT 并发 → 一个 200、一个 **409 `operator.version_conflict`**
   （原先读头不加锁，后到者撞唯一约束直接 500），且版本行恰好是 [1, 2]；
2. 落盘副本被改坏（或残留了旧内容）→ `/test` **仍然跑库里的代码**（原先只在文件不存在
   时才补写，坏副本会被拿去执行）。

夹具与断言口径沿用 `tests/integration/test_operator_api.py`（同域、同路由挂载方式）。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

import test_operator_api as base

from dfc.services.operator import operator as operator_service

OP_NAME = "b3b_race_conv"


def _put_body(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "base_version": 1,
        "code": base.CODE_OK,
        "input_spec": base.OP_INPUT_SCHEMA,
        "output_spec": base.OP_OUTPUT_SCHEMA,
    }
    body.update(overrides)
    return body


async def _versions(api, op: str, token: str) -> list[dict[str, Any]]:
    detail = await api.get(f"/operators/{op}", token=token)
    assert detail.status == 200, detail.raw
    return list(detail.data["versions"])


async def _scenario_concurrent_put(api, dsn: str) -> None:
    admin = await api.ready_token()
    op = await base._create(api, admin, OP_NAME)
    try:
        first, second = await asyncio.gather(
            api.put(
                f"/operators/{op}",
                token=admin,
                body=_put_body(base_version=1),
                headers={"Idempotency-Key": base._key()},
            ),
            api.put(
                f"/operators/{op}",
                token=admin,
                body=_put_body(base_version=1),
                headers={"Idempotency-Key": base._key()},
            ),
        )
        statuses = sorted([first.status, second.status])
        assert statuses == [200, 409], (
            "并发同 base_version 的 PUT 必须一个成功一个 409，实际："
            + repr([(r.status, r.raw) for r in (first, second)])
        )
        loser = first if first.status == 409 else second
        assert loser.err == "operator.version_conflict", loser.raw
        versions = [int(item["version"][1:]) for item in await _versions(api, op, admin)]
        assert sorted(versions) == [1, 2], versions
    finally:
        base._purge(op)


async def _scenario_test_uses_db_code(api, dsn: str) -> None:
    admin = await api.ready_token()
    op = await base._create(api, admin, OP_NAME + "_c")
    try:
        # 把落盘副本改成「返回错类型」的代码：它跑起来一定过不了类型关。
        copy = operator_service.op_dir(op, 1) / "operator.py"
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_text("def value(row, params):\n    return [1, 2]\n", encoding="utf-8")
        resp = await api.post(
            f"/operators/{op}/test",
            token=admin,
            body=base._test_body(),
            headers={"Idempotency-Key": base._key()},
        )
        assert resp.status == 200, (
            "试算跑的是落盘副本而不是库里的代码：" + json.dumps(resp.data, ensure_ascii=False)
        )
    finally:
        base._purge(op)


def _run(dsn: str, monkeypatch, scenario) -> None:
    base._run(dsn, monkeypatch, scenario)


@pytest.mark.parametrize("scenario", [_scenario_concurrent_put, _scenario_test_uses_db_code])
def test_b21_operator_concurrency(api_db: str, monkeypatch, scenario) -> None:
    _run(api_db, monkeypatch, scenario)
