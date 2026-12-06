"""版本内容的完整性：引用汇总只有一份实现 + §293 校验先行真的生效（task-40 / D-135）。

两条断言对应两处曾经「实现了但没人用」的死码：

1. **引用汇总**：`store.pins_of` 现在同时被裁剪守卫、删除保护与版本详情
   （`pins_summary`）调用。以前 `dictionary.get_version` 与 `delete_resource` 各写一份
   内联 `SELECT pin_kind, count(*) ...` —— 同一张表两处口径，改一处忘一处就会「详情说
   没人引用、删除又说被引用」。这里用直接写库造 pin，再核对三个读点说的是同一件事。
2. **校验先行**：`store.verify_payload_bytes` 接在版本行读的 `codec.decode` **之前**。
   以前存储被改坏只会在解码时撞一个 `Exception`，指纹与字节数完全没人比对，§293 的
   「内容校验先行」等于没实现。这里改坏 size / 字节各一次，两处都必须硬失败，且客户只
   看到「重新发布」这一条出路（契约 §9.10、`docs/impl/handler-conventions.md` §5）。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import support

from dfc.runtime.resources import store as resource_store
from dfc.store.pg import Database
from dfc.web.handlers.ext import resources as resource_handlers

DOMAIN_ROUTES = list(resource_handlers.ROUTES)

DEFAULT_WORKSPACE = "ws_test"

#: 校验失败时客户看到的那句话（指纹、字节数、checksum 这些运维细节都不许出现）。
INTEGRITY_MESSAGE = "资源版本内容校验未通过（请重新发布该字典）"


# --------------------------------------------------------------------------- #
# 夹具与请求辅助（与 `tests/integration/test_resource_api.py` 同一套写法）
# --------------------------------------------------------------------------- #
def _schema() -> dict[str, Any]:
    """人工字典结构：`sku` 唯一键，`qty` 带默认值，`note` 可空但无默认值。"""
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
            {
                "field_id": "qty",
                "name": "数量",
                "type": "int64",
                "nullable": True,
                "default": {"present": True, "value": 0},
            },
            {"field_id": "note", "name": "备注", "type": "string", "nullable": True},
        ],
        "codec_version": 1,
    }


def _cells(sku: str, title: str = "标题") -> dict[str, Any]:
    """`note` 无默认值 → 行里必须显式给值，否则 422 `missing_field`。"""
    return {"sku": sku, "title": title, "note": ""}


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _write_headers(if_match: str | None = None) -> dict[str, str]:
    headers = {"Idempotency-Key": _key()}
    if if_match is not None:
        headers["If-Match"] = if_match
    return headers


async def _open_db(dsn: str) -> Database:
    db = Database(dsn, name="dfc-test-res-integrity", min_size=1, max_size=2)
    await db.open()
    return db


async def _create(api: Any, token: str, name: str) -> dict[str, Any]:
    resp = await api.post(
        "/resources",
        token=token,
        headers=_write_headers(),
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "workspace_id": DEFAULT_WORKSPACE,
            "name": name,
            "source_kind": "manual",
            "schema": _schema(),
            "unique_key": ["sku"],
        },
    )
    assert resp.status == 201, resp.raw
    return resp.data


async def _add_rows(api: Any, token: str, rid: str, skus: list[str], draft_revision: int) -> Any:
    return await api.post(
        f"/resources/{rid}/draft/rows",
        token=token,
        headers=_write_headers(),
        body={
            "expected_draft_revision": draft_revision,
            "rows": [{"cells": _cells(sku)} for sku in skus],
        },
    )


async def _publish(api: Any, token: str, rid: str, draft_revision: int) -> dict[str, Any]:
    resp = await api.post(
        f"/resources/{rid}/publish",
        token=token,
        headers=_write_headers(),
        body={"expected_draft_revision": draft_revision},
    )
    assert resp.status == 201, resp.raw
    return resp.data


async def _two_versions(api: Any, token: str, name: str) -> tuple[str, str, str]:
    """建一个资源并连续发布两版；返回 `(rid, v1, v2)`。"""
    created = await _create(api, token, name)
    rid = created["id"]
    first = await _add_rows(api, token, rid, ["A-1", "A-2"], 1)
    assert first.status == 201, first.raw
    v1 = (await _publish(api, token, rid, first.data["draft_revision"]))["resource_version_id"]
    second = await _add_rows(api, token, rid, ["A-3"], first.data["draft_revision"])
    assert second.status == 201, second.raw
    v2 = (await _publish(api, token, rid, second.data["draft_revision"]))["resource_version_id"]
    assert v1 != v2
    return rid, v1, v2


# --------------------------------------------------------------------------- #
# 1. 引用汇总：三个读点说同一件事，且 pin 真的挡住裁剪与删除
# --------------------------------------------------------------------------- #
async def _scenario_pin_summary(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    rid, vid1, vid2 = await _two_versions(api, token, "引用汇总")

    db = await _open_db(dsn)
    try:
        # 刚发布时没有任何引用：`pins_summary` 四个键齐全且都是 0（形状不变）。
        detail = await api.get(f"/resources/{rid}/versions/{vid1}", token=token)
        assert detail.status == 200, detail.raw
        assert set(detail.data["pins_summary"]) == set(resource_store.PIN_KINDS)
        assert set(detail.data["pins_summary"].values()) == {0}

        # 直接写库造三条引用（两个不同 holder 的 build + 一个 execution）：
        # 真实的写入口在 exec 受理链里，这里只需要「表里有行」这个前提。
        await db.execute(
            "INSERT INTO dfc_resource_version_pin (resource_id, version_id, pin_kind, holder_id)"
            " VALUES (%s, %s, 'build', 'mdl_a'), (%s, %s, 'build', 'mdl_b'),"
            " (%s, %s, 'execution', 'ru_a')",
            (rid, vid1, rid, vid1, rid, vid1),
        )

        detail = await api.get(f"/resources/{rid}/versions/{vid1}", token=token)
        assert detail.status == 200, detail.raw
        assert detail.data["pins_summary"] == {
            "build": 2,
            "release": 0,
            "execution": 1,
            "backup": 0,
        }, detail.data["pins_summary"]

        # 版本详情与 `store.pins_of` 是同一份汇总（脚本/运维直接调库时也拿到同样的数）。
        assert detail.data["pins_summary"] == await resource_store.pins_of(
            db, rid, version_id=vid1
        )
        # 不按版本过滤时汇总的是整个资源。
        assert await resource_store.pins_of(db, rid) == {
            "build": 2,
            "release": 0,
            "execution": 1,
            "backup": 0,
        }

        # keep=1 本该裁掉 v1，但 v1 被引用 → 一版都不许删。
        async with db.transaction() as conn:
            assert await resource_store.prune_versions(conn, rid, keep=1) == 0
        versions = await api.get(f"/resources/{rid}/versions", token=token)
        assert versions.data["total"] == 2, versions.data

        # 删除保护读的是同一份汇总：只报真正挡着删除的类型，不把 0 计数混进去。
        head = await api.get(f"/resources/{rid}", token=token)
        blocked = await api.delete(
            f"/resources/{rid}", token=token, headers=_write_headers(head.data["etag"])
        )
        assert blocked.status == 409, blocked.raw
        assert blocked.err == "resource.in_use"
        assert blocked.data["pins"] == {"build": 2, "execution": 1}, blocked.data
        # §5：客户看到的是中文类型名，不是 pin_kind 枚举值。
        assert "构建" in blocked.message and "执行" in blocked.message, blocked.message
        assert "build" not in blocked.message and "execution" not in blocked.message

        # 释放引用后守卫立刻失效，裁剪才真的删掉旧版。
        await db.execute(
            "DELETE FROM dfc_resource_version_pin WHERE resource_id = %s", (rid,)
        )
        async with db.transaction() as conn:
            assert await resource_store.prune_versions(conn, rid, keep=1) == 1
        versions = await api.get(f"/resources/{rid}/versions", token=token)
        assert versions.data["total"] == 1, versions.data
        assert versions.data["items"][0]["resource_version_id"] == vid2
        assert await resource_store.pins_of(db, rid, version_id=vid1) == {
            kind: 0 for kind in resource_store.PIN_KINDS
        }
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# 2. 校验先行：存储被改坏 → 硬失败，客户只看到「重新发布」
# --------------------------------------------------------------------------- #
def _leaks(body: dict[str, Any], sha256: str, *, size: int) -> list[str]:
    """客户文案里不该出现的运维细节（指纹、字节数、英文术语）。

    `trace_id` 是每次请求随机的十六进制串（`common.ids.new_trace_id`），其中的数字
    片段会与字节数偶发撞串（实测 `94f59c8a…` 撞上 `size=94`），不是客户文案泄露，
    故只对除 `trace_id` 之外的响应体做检查。
    """
    payload_text = json.dumps(
        {key: value for key, value in body.items() if key != "trace_id"},
        ensure_ascii=False,
    )
    leaks = []
    lower = payload_text.lower()
    for needle in ("checksum", "sha256", "size_bytes", "payload", "digest"):
        if needle in lower:
            leaks.append(needle)
    if sha256[:12] and sha256[:12].lower() in lower:
        leaks.append("sha256-prefix")
    if str(size) in payload_text and size > 3:  # 太短的数字容易撞正常文字，跳过
        leaks.append(f"size={size}")
    return leaks


async def _scenario_payload_integrity(api: Any, dsn: str) -> None:
    token = await api.ready_token()
    rid, vid1, vid2 = await _two_versions(api, token, "内容校验")

    db = await _open_db(dsn)
    try:
        row = await db.fetch_one(
            "SELECT sha256, size_bytes FROM dfc_resource_version WHERE id = %s", (vid1,)
        )
        sha256 = str(row["sha256"])
        size = int(row["size_bytes"])
        assert size > 0 and len(sha256) == 64

        # 健康的版本照常读。
        healthy = await api.get(f"/resources/{rid}/versions/{vid2}/rows", token=token)
        assert healthy.status == 200, healthy.raw

        # 2a. 登记字节数被改大 → 长度对不上。
        await db.execute(
            "UPDATE dfc_resource_version SET size_bytes = size_bytes + 1 WHERE id = %s", (vid1,)
        )
        bad_size = await api.get(f"/resources/{rid}/versions/{vid1}/rows", token=token)
        assert bad_size.status == 500, bad_size.raw
        assert bad_size.err == "common.internal_error"
        assert bad_size.message == INTEGRITY_MESSAGE, bad_size.message
        assert _leaks(bad_size.json, sha256, size=size) == []

        # 2b. 字节被改一个 → 指纹对不上；先把长度还原，确保这次失败只能来自指纹。
        await db.execute(
            "UPDATE dfc_resource_version SET size_bytes = octet_length(payload) WHERE id = %s",
            (vid1,),
        )
        await db.execute(
            "UPDATE dfc_resource_version"
            " SET payload = set_byte(payload, 0, mod(get_byte(payload, 0) + 1, 256))"
            " WHERE id = %s",
            (vid1,),
        )
        bad_hash = await api.get(f"/resources/{rid}/versions/{vid1}/rows", token=token)
        assert bad_hash.status == 500, bad_hash.raw
        assert bad_hash.err == "common.internal_error"
        assert bad_hash.message == INTEGRITY_MESSAGE, bad_hash.message
        assert _leaks(bad_hash.json, sha256, size=size) == []

        # 判断的是「这一版」，不是整个资源：同资源的另一版照旧可读。
        still_ok = await api.get(f"/resources/{rid}/versions/{vid2}/rows", token=token)
        assert still_ok.status == 200, still_ok.raw
        assert still_ok.data["row_count"] == 3
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# 测试入口（每个场景一个用例）
# --------------------------------------------------------------------------- #
def test_resource_pin_summary(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_pin_summary)


def test_resource_payload_integrity(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_payload_integrity)
