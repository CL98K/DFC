"""W-NODE-PAGE-SNAPSHOT（4A）：`GET /api/v1/nodes` 的分页信封与冻结页。

锚点：
* `docs/design/接口契约.md:1278`（§9.6）：列表请求只收 `page,size,status?,include_deleted?,snapshot_id?`；
  page 默认 1、size 默认 10 且 `>200` 夹取 200；status 闭集；**稳定 `id ASC`**；返回
  `{items,total,page,size,online_count,snapshot_id,revision}`；新增键只是信封元数据、
  item DTO 不扩；total 是授权/status/include_deleted 相交后**分页前**的总数；
  online_count 是同一集合里未删除且 `status='online'` 的数量。
* `docs/design/接口契约.md:1279`：`snapshot_id` 是**一页**的冻结身份，绑定会话主体/权限
  版本、规范化过滤/**page**/size 与屏障 revision；带 ID 请求必须带相同参数、只回原冻结页，
  参数不符 400 `common.bad_param`；不存在/过期/别的会话统一 404 `node.snapshot_not_found`；
  「不承诺跨页一致遍历」——换页要重新取（新的一页就是新快照）。
* `docs/design/测试与验收.md:374`（`W-NODE-PAGE-SNAPSHOT`，当前仍为 UNRUN）的断言清单。

验证边界：
* 本文件只验 4A（HTTP 分页 + 冻结页）。4B（WS 增量推送）不在本次范围，
  `dfc/services/realtime/**` 与 `dfc/web/handlers/ws.py` 未改，这里也不对它们下断言。
* 「翻页期间删除」用**逻辑退役**（`legacy_retired_at`，D-165）制造：它同样把节点从清单
  where 子句里拿掉，而墓碑（`deleted_at`）还要额外满足 `deleted_by` / `delete_operation_id` /
  `scheduling_disabled` 等四条不变式（迁移 0073），与本用例要验的快照冻结无关。
* 前端消费点是源码级桩校验（仓库不在 pytest 里跑打包），只锁「读 `items`」与「带齐参数」。
"""

from __future__ import annotations

import json
import re
import time
from pathlib import Path

import pytest

import support
import test_node_api as base

from dfc.common import paging
from dfc.services.node import node as node_service

#: 契约 :1278 的信封键集（逐键核对用；多一键少一键都要红）
ENVELOPE_KEYS = {
    "items",
    "total",
    "page",
    "size",
    "online_count",
    "snapshot_id",
    "revision",
}

#: id 长度一致，`id ASC` 与「注册顺序」一致，便于断言翻页不重不漏
NODE_IDS = [f"node-pg{i}" for i in range(1, 6)]

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _reset_snapshots():
    """冻结页是进程内状态；每个用例前清空，避免上一个用例的快照影响下一个。

    同一进程内 `_SNAPSHOTS` 跨用例存活，而 `tests/conftest.py::api_db` 每个用例都
    TRUNCATE 数据库（节点 ID 会复用），不清空就会读到上一用例的冻结页。
    """
    node_service._SNAPSHOTS.clear()
    yield
    node_service._SNAPSHOTS.clear()


def _run(api_db: str, monkeypatch, scenario) -> None:
    base._run(api_db, monkeypatch, scenario)


async def _seed(dsn: str, node_id: str, *, ip: str, name: str | None = None, status: str = "online") -> None:
    await base._seed_node(
        dsn,
        node_id,
        name=node_id if name is None else name,
        ip=ip,
        status=status,
        os_name="linux",
        arch="amd64",
    )


async def _seed_all(dsn: str, *, net: str) -> None:
    """种 5 台节点，**名字故意与 id 反序**。

    契约 :1278 要求稳定 `id ASC`；如果实现按 `name` 排（改造前的行为），
    名字反序就会让返回顺序变反 —— 这条数据设计让「排序」断言真的能咬住实现。
    """
    for index, node_id in enumerate(NODE_IDS, start=1):
        await _seed(
            dsn, node_id, ip=f"{net}.{index}", name=f"node-pg{len(NODE_IDS) + 1 - index}"
        )


async def _list(api: support.Api, token: str, query: str = "") -> dict:
    resp = await api.get(f"/nodes{query}", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


# --------------------------------------------------------------------------- #
# ① 7 键齐全、类型正确、item DTO 不因信封扩键
# --------------------------------------------------------------------------- #
def test_list_nodes_returns_contract_envelope(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.30.0")

        data = await _list(api, admin)

        assert set(data) == ENVELOPE_KEYS, data
        assert isinstance(data["items"], list), data
        assert isinstance(data["total"], int) and data["total"] == len(NODE_IDS), data
        assert isinstance(data["page"], int) and data["page"] == 1, data
        assert isinstance(data["size"], int), data
        # 契约 :1278：默认 page=1、size=10
        assert data["size"] == paging.DEFAULT_PAGE_SIZE, data
        assert isinstance(data["online_count"], int), data
        assert isinstance(data["revision"], int), data
        assert isinstance(data["snapshot_id"], str) and data["snapshot_id"], data

        # 契约 :1278：总分页前聚合、online_count 只数未删除且 online 的
        assert data["total"] == 5, data
        assert data["online_count"] == 5, data
        # 稳定 id ASC
        ids = [item["id"] for item in data["items"]]
        assert ids == NODE_IDS, data
        # item DTO 不扩键（27 键）
        for item in data["items"]:
            assert set(item) == base.LIST_KEYS, item

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ② 冻结页：同一 snapshot_id 只回建立时那一页；换 page 400；换页各自建快照
# --------------------------------------------------------------------------- #
def test_snapshot_binds_the_page_it_was_created_for(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.30.1")

        first = await _list(api, admin, "?page=1&size=2")
        snapshot_id = first["snapshot_id"]
        assert snapshot_id, first
        assert [item["id"] for item in first["items"]] == ["node-pg1", "node-pg2"], first

        # ① 同一 ID + 同一 page/size/status/include_deleted：ID 不变、items 逐字节相同
        again = await _list(api, admin, f"?page=1&size=2&snapshot_id={snapshot_id}")
        assert again["snapshot_id"] == snapshot_id, again
        assert again["page"] == 1 and again["size"] == 2, again
        assert (again["total"], again["online_count"]) == (5, 5), again
        assert json.dumps(
            again["items"], sort_keys=True, ensure_ascii=False
        ) == json.dumps(
            first["items"], sort_keys=True, ensure_ascii=False
        ), "同一快照的同一页必须逐字节相同"

        # ② 契约 :1279「有 ID 请求须带相同参数」：换 page 即参数不符 → 400
        other_page = await api.get(
            f"/nodes?page=2&size=2&snapshot_id={snapshot_id}", token=admin
        )
        assert other_page.status == 400, other_page.raw
        assert other_page.err == "common.bad_param", other_page.raw
        assert "同一快照只返回建立时的那一页" in (other_page.message or ""), (
            other_page.message
        )

        # ③ 换页要各自建快照：三个不同 ID，三页并集覆盖全量（不跨页拼快照）
        second = await _list(api, admin, "?page=2&size=2")
        assert second["snapshot_id"] and second["snapshot_id"] != snapshot_id, second
        assert [item["id"] for item in second["items"]] == ["node-pg3", "node-pg4"], second
        # 第 2 页的快照也把它自己那一页绑住：带它自己的 ID 重取仍是第 2 页的内容
        second_again = await _list(
            api, admin, f"?page=2&size=2&snapshot_id={second['snapshot_id']}"
        )
        assert second_again["snapshot_id"] == second["snapshot_id"], second_again
        assert second_again["page"] == 2 and second_again["size"] == 2, second_again
        assert [item["id"] for item in second_again["items"]] == ["node-pg3", "node-pg4"], (
            second_again
        )
        assert (second_again["total"], second_again["online_count"]) == (5, 5), second_again
        third = await _list(api, admin, "?page=3&size=2")
        assert third["snapshot_id"] not in (snapshot_id, second["snapshot_id"]), third
        assert [item["id"] for item in third["items"]] == ["node-pg5"], third

        seen = [item["id"] for item in first["items"]]
        seen.extend(item["id"] for item in second["items"])
        seen.extend(item["id"] for item in third["items"])
        assert seen == NODE_IDS, seen
        assert len(set(seen)) == len(seen), seen

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ③ 屏障：翻页期间新增/移除节点，已生成的快照不重不漏；参数不符 400、失效 404
# --------------------------------------------------------------------------- #
def test_snapshot_is_frozen_against_later_membership_changes(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.30.2")
        # 第二个会话主体（验「别的会话拿同一 ID → 404」）。必须在建快照**之前**创建：
        # 建用户会 bump 权限版本，若在快照之后建，404 就分不清是主体不符还是版本变了。
        # 主体必须**有 node 模块读权限**才走得到快照校验：auditor 出厂只开 audit
        # （bootstrap.ensure_role_modules），拿 ID 会被权限闸挡成 403，验不到主体绑定；
        # 故这里用 normal（除 identity 外全开）。
        await api.create_user(admin, "node_pg_other", role="normal", password="Pg#2026ab")
        other = await api.login_token("node_pg_other", "Pg#2026ab")

        first = await _list(api, admin, "?page=1&size=2")
        snapshot_id = first["snapshot_id"]
        assert [item["id"] for item in first["items"]] == ["node-pg1", "node-pg2"], first
        # 屏障之后：新插一台、再把**这一页里**的 node-pg2 逻辑退役（D-165，同样从
        # 清单 where 里消失）——这样「冻结页里的成员不因后续变动消失」才真被验到。
        await _seed(dsn, "node-pg9", ip="10.30.2.9")
        await base._execute(
            dsn,
            "UPDATE dfc_node SET legacy_retired_at = now(),"
            " legacy_retired_by = (SELECT id FROM dfc_user ORDER BY id LIMIT 1),"
            " legacy_retirement_reason = 'test-page-snapshot',"
            " install_dir = NULL, os_username_cipher = NULL, os_password_cipher = NULL,"
            " scheduling_disabled = TRUE"
            " WHERE id = %s",
            ("node-pg2",),
        )

        second = await _list(api, admin, f"?page=1&size=2&snapshot_id={snapshot_id}")
        # 冻结页照旧：新节点不出现、退役的仍在这一页里、计数不变
        assert [item["id"] for item in second["items"]] == ["node-pg1", "node-pg2"], second
        assert (second["total"], second["online_count"]) == (5, 5), second
        assert "node-pg9" not in {item["id"] for item in second["items"]}, second
        # 已退役的 node-pg2 仍在冻结页里（成员与计数都不变）
        assert "node-pg2" in {item["id"] for item in second["items"]}, second

        # 新的一次列表（不带 snapshot_id）才看得到变化
        fresh = await _list(api, admin)
        fresh_ids = {item["id"] for item in fresh["items"]}
        assert "node-pg9" in fresh_ids and "node-pg2" not in fresh_ids, fresh
        assert fresh["total"] == 5, fresh

        # 契约 :1279：同一 ID 换过滤条件或换 size → 400，不静默换页
        size_mismatch = await api.get(
            f"/nodes?page=1&size=3&snapshot_id={snapshot_id}", token=admin
        )
        assert size_mismatch.status == 400, size_mismatch.raw
        assert size_mismatch.err == "common.bad_param", size_mismatch.raw
        filter_mismatch = await api.get(
            f"/nodes?page=1&size=2&status=online&snapshot_id={snapshot_id}", token=admin
        )
        assert filter_mismatch.status == 400, filter_mismatch.raw
        assert filter_mismatch.err == "common.bad_param", filter_mismatch.raw

        # 不存在/别的会话的快照统一 404
        unknown = await api.get("/nodes?snapshot_id=snp_0000000000000000", token=admin)
        assert unknown.status == 404, unknown.raw
        assert unknown.err == "node.snapshot_not_found", unknown.raw

        # 别的会话主体拿着这个 ID → 404（不是 400、更不是 200）
        foreign = await api.get(
            f"/nodes?page=1&size=2&snapshot_id={snapshot_id}", token=other
        )
        assert foreign.status == 404, foreign.raw
        assert foreign.err == "node.snapshot_not_found", foreign.raw

        # 固定 60 秒到期、不滑动：把到期时间拨到过去即视为过期（进程内状态）
        node_service._SNAPSHOTS[snapshot_id]["expires_at"] = time.monotonic() - 1
        expired = await api.get(
            f"/nodes?page=1&size=2&snapshot_id={snapshot_id}", token=admin
        )
        assert expired.status == 404, expired.raw
        assert expired.err == "node.snapshot_not_found", expired.raw

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ④ size 夹取与查询参数校验
# --------------------------------------------------------------------------- #
def test_size_clamps_to_200_and_bad_queries_are_rejected(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.30.3")

        clamped = await _list(api, admin, "?page=1&size=201")
        # 契约 §4.3：`size>200` 夹取为 200，不是 400 也不是 201
        assert clamped["size"] == 200, clamped
        assert len(clamped["items"]) == 5, clamped

        # `bad_param` 把「哪个字段」放进 detail（机器标识不进客户文案），
        # 所以这里按 detail 的措辞断言，而不是按字段名。
        for query, expected_detail in (
            ("?size=0", "1 到 200"),
            ("?size=abc", "必须是整数"),
            ("?page=0", "必须大于等于 1"),
            ("?status=bogus", "draining"),
        ):
            resp = await api.get(f"/nodes{query}", token=admin)
            assert resp.status == 400, (query, resp.raw)
            assert resp.err == "common.bad_param", (query, resp.raw)
            assert expected_detail in (resp.message or ""), (query, resp.message)

        # status 闭集里的值必须被真正用上（不是 400 也不是被忽略）
        lost = await _list(api, admin, "?status=lost")
        assert lost["total"] == 0 and lost["items"] == [], lost
        assert lost["online_count"] == 0, lost

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ⑤ page 越界：空 items + 正确 total；过滤后分页前聚合的口径
# --------------------------------------------------------------------------- #
def test_page_beyond_last_is_empty_but_total_is_authoritative(api_db, monkeypatch) -> None:
    async def _scenario(api: support.Api, dsn: str) -> None:
        admin = await api.ready_token()
        await _seed_all(dsn, net="10.30.4")
        await _seed(dsn, "node-pg6", ip="10.30.4.6", status="lost")
        await _seed(dsn, "node-pg7", ip="10.30.4.7", status="lost")

        beyond = await _list(api, admin, "?page=99&size=2")
        assert beyond["items"] == [], beyond
        assert beyond["page"] == 99 and beyond["size"] == 2, beyond
        assert beyond["total"] == 7, beyond
        # draining 不计入 online，lost 也不计；在线数只数 online
        assert beyond["online_count"] == 5, beyond

        # status 过滤先于聚合：total / online_count 都是过滤后的口径
        lost = await _list(api, admin, "?status=lost&size=1")
        assert lost["total"] == 2, lost
        assert lost["online_count"] == 0, lost
        assert [item["id"] for item in lost["items"]] == ["node-pg6"], lost

        # 过滤 + 分页 + 计数在同一份冻结集合内自洽（第 2 页有它自己的快照）
        lost_first = lost["snapshot_id"]
        again = await _list(api, admin, f"?status=lost&size=1&page=1&snapshot_id={lost_first}")
        assert again["items"] == lost["items"], again
        second = await _list(api, admin, "?status=lost&size=1&page=2")
        assert [item["id"] for item in second["items"]] == ["node-pg7"], second
        assert second["total"] == 2 and second["online_count"] == 0, second
        assert second["snapshot_id"] != lost_first, second

    _run(api_db, monkeypatch, _scenario)


# --------------------------------------------------------------------------- #
# ⑥ 前端消费点：读信封的 items，并把翻页参数带到请求上
# --------------------------------------------------------------------------- #
def test_frontend_consumers_read_items_from_the_envelope() -> None:
    api_js = (REPO_ROOT / "web/src/api/nodes.js").read_text(encoding="utf-8")
    # 列表封装：参数名与查询键都对得上契约 :1278
    signature = re.search(r"export function listNodes\((?P<args>[^)]*)\)", api_js)
    assert signature is not None, "web/src/api/nodes.js 里找不到 listNodes"
    args = signature.group("args")
    for name in ("page", "size", "status", "snapshotId", "includeDeleted"):
        assert name in args, (name, args)
    assert "query.snapshot_id = snapshotId" in api_js, "snapshotId 必须映射成 snapshot_id 查询键"
    # page/size 进默认 query（其余按需追加），不能被吞掉
    assert "const query = { page, size }" in api_js, api_js
    assert "query.status = status" in api_js, api_js

    nodes_vue = (REPO_ROOT / "web/src/views/prod/Nodes.vue").read_text(encoding="utf-8")
    # task-241 起列表页统一走 `loadNodePage`（帧与 HTTP 兜底共用同一条信封路径），
    # 行仍只从信封的 `items` 取：`adoptPage(page)` 里 `page.items`。
    assert "loadNodePage(" in nodes_vue, "节点页必须走统一的信封取页封装"
    assert re.search(r"Array\.isArray\(page\.items\)", nodes_vue), "节点页必须从信封的 items 里取行"
    assert "rows.value = data" not in nodes_vue, "不能再把整个响应当成数组"

    bus_vue = (REPO_ROOT / "web/src/views/prod/Bus.vue").read_text(encoding="utf-8")
    assert "pageOf(await api.get('/nodes'" in bus_vue, "星图页必须走同一条信封封装"
    assert ".items" in bus_vue, bus_vue
