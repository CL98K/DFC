"""契约 §9.14（`docs/design/接口契约.md:1918-1924`）：总线总览与节点钻取走 `limit` + `cursor`。

§4.3（`docs/design/接口契约.md:297`）允许专节明确 keyset/cursor 的接口覆盖通用 page/size 规则，
因此这两个端点：

1. `limit` 默认 50、上限 200；**超过 200 一律 400 `bus.invalid_limit`，拒绝、不夹取**
   （旧客户端的 `size` 等同于 `limit`，同口径拒绝）；
2. `limit` 非数字或低于 1 → 400 `common.bad_param`（不许 500，也不许静默纠正成默认值）；
3. 沿 `cursor` 翻页不重不漏、`total` 恒定、末页 `has_more=false` 且 `next_cursor` 为空；
4. `bus.snapshot_stale` 只在**带 cursor** 的路由上出现：快照被淘汰或授权范围变化时重新查询
   就能恢复，不带 cursor 的首屏请求永远不看旧快照；
5. 节点钻取的 `running_tasks` 与 `items` 沿**同一个** cursor 前进（同页不重复、跨页不丢），
   且每页不超过 200 条。

造数沿用 `test_bus_api.py` 的 helper（同一份 seed 与样本注入），避免两处口径漂移。
"""

from __future__ import annotations

import support
import test_bus_api as bus_api
from dfc.common import timeutil

_apply = bus_api._apply
_base_seed = bus_api._base_seed
_fresh_two_legs = bus_api._fresh_two_legs
_run = bus_api._run
_seed = bus_api._seed

EXTRA_EXECUTION = bus_api.EXTRA_EXECUTION


def _ids(data: dict) -> list[str]:
    return [entry["execution_id"] for entry in data["items"]]


# --------------------------------------------------------------------------- #
# 1. 上限：超过 200 拒绝，不夹取
# --------------------------------------------------------------------------- #
def test_limit_over_max_is_rejected_not_clamped(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()

        for query, param in (
            ("limit=201", "limit"),
            ("limit=1000", "limit"),
            ("size=500", "size"),
        ):
            resp = await api.get(f"/bus/overview?{query}", token=token)
            assert resp.status == 400, (query, resp.json)
            assert resp.err == "bus.invalid_limit", (query, resp.json)
            assert resp.data == {"param": param, "min": 1, "max": 200}, resp.data

        # 边界值仍然可用，且响应如实回显 limit（不是被夹取后的猜测值）
        ok = await api.get("/bus/overview?limit=200", token=token)
        assert ok.status == 200, ok.json
        assert ok.data["limit"] == 200

        ok_old = await api.get("/bus/overview?size=200", token=token)
        assert ok_old.status == 200, ok_old.json
        assert ok_old.data["limit"] == 200

        # 节点钻取同一口径
        node_over = await api.get("/nodes/nd_broker/bus?limit=1000", token=token)
        assert node_over.status == 400, node_over.json
        assert node_over.err == "bus.invalid_limit", node_over.json
        assert node_over.data == {"param": "limit", "min": 1, "max": 200}

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. 下限与数字形态：400 common.bad_param
# --------------------------------------------------------------------------- #
def test_limit_bad_number_is_bad_param(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()

        for query, param in (
            ("limit=0", "limit"),
            ("limit=-1", "limit"),
            ("limit=abc", "limit"),
            ("limit=1.5", "limit"),
            ("page=0", "page"),
        ):
            resp = await api.get(f"/bus/overview?{query}", token=token)
            assert resp.status == 400, (query, resp.json)
            assert resp.err == "common.bad_param", (query, resp.json)
            # 错误消息只给动作指引，不回显字段名（不泄露内部参数表）
            assert param not in resp.message, (query, resp.message)

        node_bad = await api.get("/nodes/nd_broker/bus?limit=0", token=token)
        assert node_bad.status == 400, node_bad.json
        assert node_bad.err == "common.bad_param", node_bad.json

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. cursor 翻页：不重不漏、total 恒定、末页收尾
# --------------------------------------------------------------------------- #
def test_cursor_walks_all_pages_without_dup_or_loss(api_db):
    _seed(api_db, _base_seed())
    _seed(api_db, EXTRA_EXECUTION)

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/bus/overview?limit=1", token=token)
        assert first.status == 200, first.json
        assert first.data["total"] == 3
        assert first.data["limit"] == 1
        assert first.data["has_more"] is True
        cursor = first.data["next_cursor"]
        assert isinstance(cursor, str) and cursor

        seen = _ids(first.data)
        pages = 1
        while cursor:
            page = await api.get(f"/bus/overview?limit=1&cursor={cursor}", token=token)
            assert page.status == 200, page.json
            # total 恒定：cursor 绑定同一快照，不随翻页重算
            assert page.data["total"] == 3, page.data
            assert page.data["limit"] == 1, page.data
            seen.extend(_ids(page.data))
            pages += 1
            cursor = page.data["next_cursor"]
            assert pages <= 5, "cursor 没有收敛，翻页可能被忽略"

        assert pages == 3, pages
        assert seen == ["exe_bus", "exe_new", "exe_other"], seen

        # 末页：has_more=false 且 next_cursor=None（不能给一个空 cursor 字符串）
        last = await api.get("/bus/overview?limit=3", token=token)
        assert last.status == 200, last.json
        assert last.data["total"] == 3
        assert len(last.data["items"]) == 3
        assert last.data["has_more"] is False
        assert last.data["next_cursor"] is None

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 409 只在 cursor 路由出现
# --------------------------------------------------------------------------- #
def test_snapshot_stale_only_on_cursor_route(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/bus/overview?limit=1", token=token)
        assert first.status == 200, first.json
        cursor = first.data["next_cursor"]
        assert cursor

        # 快照被淘汰（reset 模拟）：带 cursor 的续页必须 409
        bus_api.bus_snapshot.reset()
        gone = await api.get(f"/bus/overview?limit=1&cursor={cursor}", token=token)
        assert gone.status == 409, gone.json
        assert gone.err == "bus.snapshot_stale", gone.json
        assert gone.data == {"retry_after_s": 10}

        # 同一时刻不带 cursor 的首屏请求照常 200：它不看旧快照
        fresh = await api.get("/bus/overview?limit=1", token=token)
        assert fresh.status == 200, fresh.json
        assert fresh.data["total"] == 2

        assert _apply(_fresh_two_legs(now)) == 4
        stale = await api.get(f"/bus/overview?limit=1&cursor={cursor}", token=token)
        assert stale.status == 409, stale.json
        assert stale.err == "bus.snapshot_stale", stale.json

    _run(api_db, scenario)


def test_cursor_stale_when_scope_changes(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/bus/overview?limit=1", token=token)
        cursor = first.data["next_cursor"]
        assert first.data["total"] == 2 and cursor

        # 授权可见集合变大：cursor 绑定的 scope 指纹失效
        _seed(api_db, EXTRA_EXECUTION)

        stale = await api.get(f"/bus/overview?limit=1&cursor={cursor}", token=token)
        assert stale.status == 409, stale.json
        assert stale.err == "bus.snapshot_stale", stale.json
        assert stale.data == {"retry_after_s": 10}

        # 重新查询就能看到新的可见集合
        again = await api.get("/bus/overview?limit=1", token=token)
        assert again.status == 200, again.json
        assert again.data["total"] == 3

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 5. 节点钻取：running_tasks 与 items 同 cursor 前进
# --------------------------------------------------------------------------- #
#: `nd_broker` 上的第二个预留 + 步骤：让 items 与 running_tasks 都能翻出第二页
SECOND_TASK = [
    (
        "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
        " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'active')"
        " ON CONFLICT (id) DO NOTHING",
        ("res_3", "exe_new", "stg_3", "nd_broker", 1, 1, 1, 1, 268435456),
    ),
    (
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt,"
        " reservation_id, lease_expire) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
        " ON CONFLICT DO NOTHING",
        ("exe_new", "s9", "提取", "running", 1, 0, "res_3", timeutil.utcnow()),
    ),
]


def test_node_running_tasks_follow_same_cursor(api_db):
    _seed(api_db, _base_seed())
    _seed(api_db, EXTRA_EXECUTION)
    _seed(api_db, SECOND_TASK)

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/nodes/nd_broker/bus?limit=1", token=token)
        assert first.status == 200, first.json
        data = first.data
        assert data["total"] == 2, data
        assert data["limit"] == 1
        assert data["has_more"] is True
        assert _ids(data) == ["exe_bus"]
        assert [(task["execution_id"], task["step_id"]) for task in data["running_tasks"]] == [
            ("exe_bus", "s1")
        ]

        cursor = data["next_cursor"]
        assert cursor

        second = await api.get(f"/nodes/nd_broker/bus?limit=1&cursor={cursor}", token=token)
        assert second.status == 200, second.json
        assert second.data["total"] == 2
        assert second.data["limit"] == 1
        assert second.data["has_more"] is False
        assert second.data["next_cursor"] is None
        # 第二段不能重复第一段的执行，也不能把第一段的任务再报一遍
        assert _ids(second.data) == ["exe_new"], second.data
        assert [
            (task["execution_id"], task["step_id"]) for task in second.data["running_tasks"]
        ] == [("exe_new", "s9")]

        # 单页一次取完：两条任务都在，顺序按 execution_id/step_id 稳定
        whole = await api.get("/nodes/nd_broker/bus?limit=10", token=token)
        assert whole.status == 200, whole.json
        assert _ids(whole.data) == ["exe_bus", "exe_new"]
        assert [
            (task["execution_id"], task["step_id"]) for task in whole.data["running_tasks"]
        ] == [("exe_bus", "s1"), ("exe_new", "s9")]

    _run(api_db, scenario)


def test_node_running_tasks_never_exceed_page_limit(api_db):
    """`running_tasks` 每页不得超过 200 条，且不得越过 items 的段边界。"""
    _seed(api_db, _base_seed())
    _seed(api_db, EXTRA_EXECUTION)
    _seed(api_db, SECOND_TASK)

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        # 翻过末页：空 items 段里也不能夹带上一段的任务
        tail = await api.get("/nodes/nd_broker/bus?page=9&limit=1", token=token)
        assert tail.status == 200, tail.json
        assert tail.data["items"] == [], tail.data
        assert tail.data["running_tasks"] == [], tail.data

    _run(api_db, scenario)
