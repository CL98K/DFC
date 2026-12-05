"""D-159 验收：文件输入「不自动过期」+「显式删除」语义。

依据（每条断言旁的「依据」注释指向具体位置）：
- 差异文档 ``docs/impl/文档与实现差异.md`` D-159：文件输入保留至显式删除，不设置自动过期，
  ``expires_at`` 当前恒为 ``null``（不虚构有效期，也没有清理任务）。
- 接口契约 ``docs/design/接口契约.md`` §9.2.1：
  - ``:859`` 列表项固定六字段 ``{input_id,state,byte_size,sha256,created_at,expires_at}``；
  - ``:866`` 「文件输入当前不自动过期；``expires_at`` 恒为 ``null``，仅在显式删除请求后进入
    受控删除流程。不得据此推断已配置 TTL 或后台自动清理」；
  - ``:861`` 详情只回「状态、hash/字节、格式、冻结解析契约/schema、错误码及合法候选节点回执摘要」；
  - DELETE 行：「202 进入可审计删除流程；已 deleted 同身份 200；被引用 409 `file_input.in_use`」。
- 实现：``dfc/services/meta/file_input.py`` —— ``_list_object`` :327-337、``_input_object`` :235-253、
  ``_require_input`` :204-214、``get`` :623-628、``delete`` :630-704、``_delete_worker`` :827-838。

**与任务描述不一致处（按实现与契约如实断言，已在回报中单列）**：
删除后的详情 ``GET`` 仍返回 200 且 ``state=deleted``，**不是 404** —— 契约 :861 只要求回状态、
DELETE 行明确「已 deleted 同身份 200」、``_require_input`` 的 SQL 不带 ``deleted_at IS NULL``，
既有 ``tests/integration/test_meta_api.py`` 的 ``_wait_state`` 也依赖「删除后详情仍可读」这一点。
404 ``file_input.not_found`` 只用于「这个文件输入不存在 / 不属于这个数据源」。

真跑：真实 PostgreSQL + 真实 TCP（``tests/support.py``），不 mock。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
import uuid
from typing import Any

from dfc import config
from dfc.services.meta import file_input as file_input_service
from dfc.store.pg import Database

import support

KEYRING = config.SecretKeyring("k1", bytes(range(32)))

# 依据 契约 §9.2.1 :859 —— 列表项固定六字段，多一个少一个都算改契约。
LIST_ITEM_FIELDS = {"input_id", "state", "byte_size", "sha256", "created_at", "expires_at"}

CSV_BYTES = b"id,name,amount\n1,one,10.5\n2,two,20.0\n"


# --------------------------------------------------------------------------- #
# 工具：直连数据库核对落库状态（接口不回显的字段只能查库）
# --------------------------------------------------------------------------- #
async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-file-input", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _upload(api: support.Api, path: str, data: bytes, token: str) -> tuple[int, Any]:
    """PUT 原始字节（`support.Api.request` 只发 JSON，这里直接走底层 client）。"""
    url = api.base_url + "/api/v1" + path
    resp = await api._client.fetch(
        url,
        method="PUT",
        body=data,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/octet-stream",
            "Authorization": "Bearer " + token,
        },
        raise_error=False,
    )
    raw = resp.body.decode("utf-8", "replace") if resp.body else ""
    return resp.code, (json.loads(raw) if raw else None)


async def _wait_state(
    api: support.Api, path: str, token: str, wanted: str, *, timeout: float = 60.0
) -> dict[str, Any]:
    """轮询到目标状态（``complete`` 与删除都是「202 受理 + 后台推进」，结果只能轮询取）。"""
    deadline = time.monotonic() + timeout
    while True:
        resp = await api.get(path, token=token)
        # 依据 契约 §9.2.1 :861 + 实现 file_input.py:204-214：详情对 deleting/deleted 同样可读。
        assert resp.status == 200, resp.raw
        if resp.data["state"] == wanted:
            return resp.data
        assert time.monotonic() < deadline, f"{path} 未在 {timeout}s 内到达 {wanted}：{resp.data}"
        await asyncio.sleep(0.02)


async def _file_datasource(api: support.Api, token: str, name: str = "文件落地区") -> str:
    """建一个 FILE 类型数据源（文件输入挂在它下面）。"""
    created = await api.post(
        "/datasources",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": name, "type": "file", "config": {}, "remark": "FILE"},
    )
    assert created.status == 201, created.raw
    return created.data["id"]


async def _ready_input(
    api: support.Api,
    token: str,
    ds_id: str,
    *,
    filename: str = "orders.csv",
    payload: bytes = CSV_BYTES,
) -> str:
    """建一次上传并推进到 ``ready``，返回 ``input_id``（契约 §9.2.1 状态机）。"""
    created = await api.post(
        f"/datasources/{ds_id}/file-inputs",
        token=token,
        headers={"Idempotency-Key": str(uuid.uuid4())},
        body={
            "filename": filename,
            "byte_size": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "format": "csv",
            "compression": "none",
            "parse_options": {},
        },
    )
    assert created.status == 201, created.raw
    input_id = created.data["input_id"]

    status, uploaded = await _upload(
        api, f"/datasources/{ds_id}/file-inputs/{input_id}/content", payload, token
    )
    assert status == 200, uploaded
    assert uploaded["data"]["state"] == "uploaded", uploaded

    completed = await api.post(
        f"/datasources/{ds_id}/file-inputs/{input_id}/complete",
        token=token,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert completed.status == 202, completed.raw
    await _wait_state(api, f"/datasources/{ds_id}/file-inputs/{input_id}", token, "ready")
    return input_id


# --------------------------------------------------------------------------- #
# 1. 无自动过期：expires_at 恒为 null（且库里没有有效期列）
# --------------------------------------------------------------------------- #
async def _scenario_expires_at_is_null(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ds_id = await _file_datasource(api, admin)
    input_id = await _ready_input(api, admin, ds_id)

    listed = await api.get(f"/datasources/{ds_id}/file-inputs", token=admin)
    assert listed.status == 200, listed.raw
    items = listed.data["items"]
    assert len(items) == 1, listed.raw
    item = items[0]

    # 依据 契约 §9.2.1 :859 —— 字段集固定，不许悄悄多给字段（例如内部路径）。
    assert set(item) == LIST_ITEM_FIELDS, item
    assert item["input_id"] == input_id

    # 依据 契约 §9.2.1 :866 —— `expires_at` 恒为 null。
    # 严格 `is None`：不是缺键、不是空串、不是字符串 "null"、也不是 0。
    assert "expires_at" in item, item
    assert item["expires_at"] is None, item
    assert not isinstance(item["expires_at"], str), item
    # 原始字节层面再确认一次（防止编码层把 null 变成字符串）。
    raw_item = json.loads(listed.raw)["data"]["items"][0]
    assert raw_item["expires_at"] is None, listed.raw
    assert '"expires_at": null' in listed.raw.replace("\r", ""), listed.raw

    # 依据 契约 §9.2.1 :861 —— 详情未列 `expires_at`；实现也不虚构一个时间。
    detail = await api.get(f"/datasources/{ds_id}/file-inputs/{input_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["state"] == "ready", detail.raw
    assert "expires_at" not in detail.data, detail.raw

    # 依据 实现 file_input.py:327-337 的注释 —— `dfc_file_input` 没有有效期列
    # （0007 建表、0016 只加了空间/目录列），所以库里根本不存在「到期」这个事实。
    columns = await _fetch_all(
        dsn,
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = 'public' AND table_name = 'dfc_file_input'",
    )
    names = {str(row["column_name"]).lower() for row in columns}
    assert names, "dfc_file_input 表不存在？"
    assert not [name for name in names if "expire" in name or "ttl" in name], sorted(names)
    # 保留语义靠的是「显式删除」，所以这两列必须在（否则删除语义无从谈起）。
    assert {"state", "deleted_at"} <= names, sorted(names)

    # 依据 差异文档 D-159 —— 没有后台自动清理：把后台任务全部跑完、再等一会儿，
    # 文件仍然 ready 且 deleted_at 仍为 NULL，列表里还在。
    await file_input_service.settle()
    await asyncio.sleep(0.05)
    await file_input_service.settle()
    again = await api.get(f"/datasources/{ds_id}/file-inputs/{input_id}", token=admin)
    assert again.status == 200, again.raw
    assert again.data["state"] == "ready", again.raw
    row = await _fetch_one(
        dsn, "SELECT state, deleted_at FROM dfc_file_input WHERE id = %s", (input_id,)
    )
    assert row is not None
    assert row["state"] == "ready", row
    assert row["deleted_at"] is None, row
    still_listed = await api.get(f"/datasources/{ds_id}/file-inputs", token=admin)
    assert [obj["input_id"] for obj in still_listed.data["items"]] == [input_id]
    assert still_listed.data["items"][0]["expires_at"] is None


# --------------------------------------------------------------------------- #
# 2. 显式删除：202 → deleting → deleted（幂等 200），副本与列表一起消失
# --------------------------------------------------------------------------- #
async def _scenario_explicit_delete(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ds_id = await _file_datasource(api, admin)
    input_id = await _ready_input(api, admin, ds_id)
    detail_path = f"/datasources/{ds_id}/file-inputs/{input_id}"

    content_path = file_input_service.content_path(input_id)
    assert content_path.exists(), content_path

    deleted = await api.delete(
        detail_path, token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    # 依据 契约 §9.2.1 DELETE 行 + 实现 delete() :630-704 —— 202 进入受控删除流程。
    assert deleted.status == 202, deleted.raw
    assert deleted.data["state"] == "deleting", deleted.raw

    # 依据 实现 _delete_worker :827-838 —— 后台把 state 推到 deleted 并写 deleted_at。
    final = await _wait_state(api, detail_path, admin, "deleted")
    assert final["state"] == "deleted", final
    # 删除是「显式动作」，所以 deleted_at 必须真的落库（不是只改 state）。
    row = await _fetch_one(
        dsn, "SELECT state, deleted_at FROM dfc_file_input WHERE id = %s", (input_id,)
    )
    assert row is not None
    assert row["state"] == "deleted", row
    assert row["deleted_at"] is not None, row

    # 副本核销：内容文件与目录都不在了（契约「先互斥进 deleting，再核销副本与清单」）。
    assert not content_path.exists(), content_path
    assert not content_path.parent.exists(), content_path.parent

    # 依据 契约 §9.2.1 DELETE 行「已 deleted 同身份 200」+ 实现 delete() :646-647 —— 幂等。
    again = await api.delete(detail_path, token=admin, headers={"Idempotency-Key": str(uuid.uuid4())})
    assert again.status == 200, again.raw
    assert again.data["state"] == "deleted", again.raw

    # 依据 契约 §9.2.1 :859 + 实现 list_inputs :351 `deleted_at IS NULL` —— 删除后不再出现在列表。
    listed = await api.get(f"/datasources/{ds_id}/file-inputs", token=admin)
    assert listed.status == 200, listed.raw
    assert listed.data["items"] == [], listed.raw

    # 依据 实现 delete() :685-693 —— 删除进审计（「删除文件输入」，target 含 input_id）。
    audit = await _fetch_one(
        dsn,
        "SELECT action, target FROM dfc_audit WHERE action = %s AND target LIKE %s"
        " ORDER BY ts DESC LIMIT 1",
        ("删除文件输入", f"%{input_id}%"),
    )
    assert audit is not None, "删除没有落审计"
    assert input_id in str(audit["target"]), audit

    # 依据 实现 _require_input :204-214 —— 未知 input 才是 404，且用实现里注册的真实错误码。
    missing = await api.get(f"/datasources/{ds_id}/file-inputs/fi_not_exists", token=admin)
    assert missing.status == 404, missing.raw
    assert missing.err == "file_input.not_found", missing.raw
    # 错数据源下的真实 input 也按「不存在」处理（实现按 ds_id 过滤查询）。
    other_ds = await _file_datasource(api, admin, name="另一个落地区")
    foreign = await api.get(f"/datasources/{other_ds}/file-inputs/{input_id}", token=admin)
    assert foreign.status == 404, foreign.raw
    assert foreign.err == "file_input.not_found", foreign.raw

    # 契约里「不回显内部路径」在删除后依然成立。
    assert not re.search(r"file_inputs/|content\.bin|storage_ref", deleted.raw), deleted.raw


# --------------------------------------------------------------------------- #
# 3. 被删掉的输入不能再被引用（守卫真的在，且错误码是真实注册的码）
# --------------------------------------------------------------------------- #
async def _scenario_deleted_input_cannot_be_bound(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ds_id = await _file_datasource(api, admin)
    input_id = await _ready_input(api, admin, ds_id)

    # 删除前先证明绑定是可行的（否则下面的 409 说明不了「因为删除而被拒」）。
    bound = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "文件落地区", "config": {"input_id": input_id}, "remark": "FILE"},
    )
    assert bound.status == 200, bound.raw
    assert bound.data["config"]["input_id"] == input_id

    # 依据 实现 delete() :668-678 —— 数据源 config 绑定也是活动引用，解绑前删除要 409。
    blocked = await api.delete(
        f"/datasources/{ds_id}/file-inputs/{input_id}",
        token=admin,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "file_input.in_use", blocked.raw

    # 解绑要显式把 `input_id` 置空：`update()` 的 config 是**合并**语义
    # （datasource.py:636-638 `merged.update(_config_of(body))`），给 `{}` 只会保留旧绑定。
    unbound = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "文件落地区", "config": {"input_id": None}, "remark": "FILE"},
    )
    assert unbound.status == 200, unbound.raw
    assert not unbound.data["config"].get("input_id")

    deleted = await api.delete(
        f"/datasources/{ds_id}/file-inputs/{input_id}",
        token=admin,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert deleted.status == 202, deleted.raw
    await _wait_state(api, f"/datasources/{ds_id}/file-inputs/{input_id}", admin, "deleted")

    # 依据 实现 datasource.py _assert_file_binding（:507-542）—— 非 ready/failed 的状态
    # 一律 409 `file_input.state_conflict`：已删除的文件不可能再被绑上。
    rebind = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "文件落地区", "config": {"input_id": input_id}, "remark": "FILE"},
    )
    assert rebind.status == 409, rebind.raw
    assert rebind.err == "file_input.state_conflict", rebind.raw

    # 依据 实现 _assert_file_binding 的分源断言 —— 别的数据源下的输入是 400，不是 409。
    other_ds = await _file_datasource(api, admin, name="另一个落地区")
    live_id = await _ready_input(api, admin, ds_id, filename="orders2.csv")
    foreign = await api.put(
        f"/datasources/{other_ds}",
        token=admin,
        body={"name": "另一个落地区", "config": {"input_id": live_id}, "remark": "FILE"},
    )
    assert foreign.status == 400, foreign.raw
    assert foreign.err == "common.bad_param", foreign.raw
    assert "不在这个数据源" in str(foreign.message), foreign.raw


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def _run(dsn: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(dsn, keyring=KEYRING) as api:
            await scenario(api, dsn)

    support.run(_main)


def test_file_input_expires_at_is_explicit_null(api_db: str) -> None:
    """D-159：列表 `expires_at` 键存在且严格为 null，库里没有有效期列，也没有自动清理。"""
    _run(api_db, _scenario_expires_at_is_null)


def test_file_input_delete_is_explicit_and_idempotent(api_db: str) -> None:
    """D-159：删除是显式动作 —— 202→deleting→deleted、副本消失、列表移除、再删 200。"""
    _run(api_db, _scenario_explicit_delete)


def test_file_input_deleted_cannot_be_bound(api_db: str) -> None:
    """D-159：被删掉的输入不能再被引用；引用中删除要 409 `file_input.in_use`。"""
    _run(api_db, _scenario_deleted_input_cannot_be_bound)
