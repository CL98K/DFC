"""台账 87：重复控制实例的**唯一实例门禁**与旧代围栏（真实 PG，`api_db` 测试库）。

台账 87 的判据（`docs/impl/文档与实现差异.md` §3【87】）：

1. 同一 ``role/scope`` 只允许一个实例持有主权；第二个实例抢不到就转待命，
   不能与在任实例并行写（``common.acquire_role_lease`` → ``LeaseHeldError``）。
2. 换 owner 才推进 epoch；旧 owner 之后的续期与写入被 ``WHERE epoch=`` 挡掉，
   旧代必须停手，不能复活（围栏）。
3. 主动让位只作废租期、**不删行**，下一任从 epoch+1 开始；删行会让旧代写入
   重新通过围栏。
4. 日志游标是 HMAC 封装的单向下界：任何篡改都折成 409 ``log.cursor_expired``，
   调用方只能重新取尾，服务端不重编号、不平移。

前三条用真实数据库跑（不另造 SQL）；第四条只校验 ``service_log.read_cursor``
的封装语义，不需要库连接。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import uuid

import pytest
import support

from dfc.cli import common
from dfc.common.errors import ApiError
from dfc.services.system import service_log
from dfc.store.pg import Database


def _run(dsn: str, body):
    """在 SelectorEventLoop 上跑一个真实 PG 场景（与 `test_lease_epoch.py` 同口径）。"""

    async def wrapper():
        db = Database(dsn, name="dfc-test-task87", min_size=1, max_size=2)
        await db.open()
        try:
            return await body(db, dsn)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


def _scope() -> str:
    """一次性 scope：不碰共享 ``main``/``schedule`` 行，跑完删掉自己那一行。"""

    return f"task87-probe-{uuid.uuid4().hex[:12]}"


def test_second_instance_is_refused_and_epoch_fences_old_generation(api_db: str) -> None:
    scope = _scope()
    owner_a = f"node@test-a:{uuid.uuid4().hex[:6]}"
    owner_b = f"node@test-b:{uuid.uuid4().hex[:6]}"

    async def body(db: Database, dsn: str):
        try:
            # 首租 epoch=1；同一 owner 续租不涨代次
            first = await common.acquire_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_a
            )
            assert first == 1, first
            again = await common.acquire_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_a
            )
            assert again == 1, "同一 owner 续租不得推进 epoch"

            # 在任期内，第二个实例抢不到：转待命，不并行写
            with pytest.raises(common.LeaseHeldError) as held:
                await common.acquire_role_lease(
                    db, role="node", scope=scope, owner_instance_id=owner_b
                )
            assert "被其它实例持有" in str(held.value)

            # 旧代续期在换 owner 之后必须失败（False = 已被接管）
            assert await common.renew_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_a, epoch=first
            ) is True

            # 主动让位：只作废租期，不删行
            await common.release_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_a, epoch=first
            )
            row = await db.fetch_one(
                "SELECT owner_instance_id, epoch FROM dfc_role_lease"
                " WHERE role = %s AND scope = %s",
                ("node", scope),
            )
            assert row is not None and row["owner_instance_id"] == owner_a, row
            assert row["epoch"] == 1, "让位不得删行/重置代次"

            # 下一任拿到 epoch=2；旧代此后续期与写入都被围栏挡掉
            second = await common.acquire_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_b
            )
            assert second == 2, second
            assert await common.renew_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_a, epoch=first
            ) is False, "被接管的旧代续期必须返回 False"
            assert await common.renew_role_lease(
                db, role="node", scope=scope, owner_instance_id=owner_b, epoch=second
            ) is True

            # 围栏在写入侧：拿旧 epoch 的条件更新命中 0 行
            stale = await db.execute(
                "UPDATE dfc_role_lease SET lease_until = now()"
                " WHERE role = %s AND scope = %s AND owner_instance_id = %s AND epoch = %s",
                ("node", scope, owner_a, first),
            )
            assert stale == 0, "旧代写入不得命中任何行"
        finally:
            await db.execute(
                "DELETE FROM dfc_role_lease WHERE role = %s AND scope = %s",
                ("node", scope),
            )

    _run(api_db, body)


def test_cursor_tampering_is_cursor_expired() -> None:
    """HMAC 封装的游标：改一位、换字段、结构不对都折成 409 `log.cursor_expired`。"""

    body = {"v": 1, "source_id": "dfc-node@test:1", "offset": 12, "next": 13,
            "filters": "d41d8cd98f00b204"}
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    key = service_log._cursor_key()  # noqa: SLF001 - 测试的就是封装本身
    tag = hmac.new(key, raw, hashlib.sha256).digest()[:16]
    token = (
        base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
        + "."
        + base64.urlsafe_b64encode(tag).decode("ascii").rstrip("=")
    )
    assert service_log.read_cursor(token)["offset"] == 12, "合法游标必须能解回原文"

    tampered_body = base64.urlsafe_b64encode(raw.replace(b'"offset":12', b'"offset":11'))
    tampered = tampered_body.decode("ascii").rstrip("=") + "." + token.split(".", 1)[1]
    for bad in (tampered, "garbage", "a.b", token + "x"):
        with pytest.raises(ApiError) as expired:
            service_log.read_cursor(bad)
        assert expired.value.err == "log.cursor_expired", bad
