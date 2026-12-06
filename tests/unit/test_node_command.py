"""节点下线（delete intent）与受控命令受理的拒绝路径（离线：不连库、不起 API）。

钉住的是三条外部契约：

- DELETE /nodes/{id} 是**幂等**操作，重复提交标记只认 `Idempotency-Key` 请求头
  （接口契约 §8.6 :538、D-199；§5.3 :362）——缺键、键放错位置、键格式不对都是
  400 `common.bad_param`，不能当成「没带就算第一次」继续往下走；
- 下线请求必须带节点当前控制版本号（`expected_control_revision`），字段缺失或类型不对
  按参数错误拒绝（接口契约 §10 的一致性要求，handler `_require_delete_fields`）；
- 节点有**进行中的删除意图**时，其它受控命令一律 409 `node.operation_conflict`
  （接口契约 :1292「不同键遇已有删除意图返回 409 node.operation_conflict」），
  提示语要指向下线进度而不是一个不存在的排空操作。

实现里没有「删除确认短语」这一概念（全仓无对应校验）：产品裁决 2026-12-04 把处理方式
`service_action` 从请求体移除，DELETE 由服务端按节点事实自动分流。因此这里钉「缺幂等键 /
缺控制版本号 / 带旧处理方式字段」三条实际存在的拒绝路径。
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.node import command as command_service
from dfc.web.handlers import node as node_handler

NODE_ID = "node-ops2b-del"


class _FakeRequest:
    """只提供 `extract_key` 需要的 `request.headers.get`。"""

    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self.headers = dict(headers or {})


class _FakeHandler:
    """handler 的最小替身：DELETE 端点只用 `handler.request.headers` 取幂等键。"""

    def __init__(self, headers: dict[str, str] | None = None) -> None:
        self.request = _FakeRequest(headers)


# --------------------------------------------------------------------------- #
# 1. 幂等键：缺键 / 放错位置 / 格式不对都拒绝
# --------------------------------------------------------------------------- #
def test_delete_intent_without_idempotency_key_is_rejected() -> None:
    """接口契约 §8.6 :538：下线幂等=是，缺 `Idempotency-Key` 必须 400 而不是放行。"""

    with pytest.raises(ApiError) as exc:
        idempotency.extract_key(_FakeHandler(), {"expected_control_revision": 3})

    assert exc.value.err == "common.bad_param"
    assert exc.value.http_status == 400
    assert "重复提交标记" in exc.value.message


def test_delete_intent_rejects_key_placed_in_body() -> None:
    """接口契约 §5.3 :362：标记只认请求头；放进请求体一律 400，不提取也不忽略。"""

    key = str(uuid.uuid4())
    with pytest.raises(ApiError) as exc:
        idempotency.extract_key(
            _FakeHandler(), {"expected_control_revision": 3, "idempotency_key": key}
        )

    assert exc.value.err == "common.bad_param"
    assert "Idempotency-Key" in exc.value.message


def test_delete_intent_rejects_malformed_idempotency_key() -> None:
    """接口契约 §8.6 :538：键必须是 UUIDv4 形状，随手填的字符串不能算同一次提交。"""

    with pytest.raises(ApiError) as exc:
        idempotency.extract_key(_FakeHandler({idempotency.HEADER: "retry-1"}), {})

    assert exc.value.err == "common.bad_param"
    assert "格式不对" in exc.value.message


def test_delete_intent_accepts_header_key_and_control_revision() -> None:
    """正面对照：请求头带 UUIDv4、请求体只带控制版本号 → 通过字段级预校验。"""

    key = str(uuid.uuid4())
    body = {"expected_control_revision": 7}

    assert idempotency.extract_key(_FakeHandler({idempotency.HEADER: key}), body) == key
    assert node_handler._require_delete_fields(body) == 7
    assert idempotency.strip_body_key(body) == {"expected_control_revision": 7}


# --------------------------------------------------------------------------- #
# 2. 控制版本号与旧处理方式字段
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("body", "label"),
    [
        ({}, "完全没带控制版本号"),
        ({"expected_control_revision": None}, "带 null"),
        ({"expected_control_revision": "7"}, "带字符串"),
        ({"expected_control_revision": True}, "带布尔（bool 是 int 的子类，不能当版本号）"),
        ({"expected_control_revision": 7.0}, "带浮点"),
    ],
)
def test_delete_intent_requires_control_revision(body: dict[str, Any], label: str) -> None:
    """接口契约 §10：字段缺失或类型不对属参数错误（`common.bad_param`），不猜一个版本号。"""

    with pytest.raises(ApiError) as exc:
        node_handler._require_delete_fields(body)

    assert exc.value.err == "common.bad_param"
    assert exc.value.http_status == 400
    assert label


def test_delete_intent_rejects_legacy_service_action_field() -> None:
    """产品裁决 2026-12-04：`service_action` 已移除，旧客户端带着它提交必须被明确拒绝。"""

    with pytest.raises(ApiError) as exc:
        node_handler._require_delete_fields(
            {"expected_control_revision": 3, "service_action": "stop"}
        )

    assert exc.value.err == "common.bad_param"
    assert "处理方式" in exc.value.message


# --------------------------------------------------------------------------- #
# 3. 受控命令遇进行中的删除意图
# --------------------------------------------------------------------------- #
def test_controlled_command_rejected_while_delete_intent_is_active() -> None:
    """接口契约 :1292：删除意图进行中 → 409 `node.operation_conflict`，并指向下线进度。"""

    node_row = {
        "node_id": NODE_ID,
        "delete_operation_id": "op-del-ops2b",
        "deleted_at": None,
        "scheduling_disabled": True,
    }

    with pytest.raises(ApiError) as exc:
        asyncio.run(
            command_service._ensure_drain(
                None, {}, NODE_ID, node_row, impact="restart", ip=None
            )
        )

    assert exc.value.err == "node.operation_conflict"
    assert exc.value.http_status == 409
    assert "op-del-ops2b" in exc.value.message
    assert "下线" in exc.value.message


def test_controlled_command_rejected_when_scheduling_disabled_without_drain() -> None:
    """契约 §9.13.1 第 5 行：停用了调度却查不到排空操作 → 409 `node.control_conflict`。"""

    node_row = {"node_id": NODE_ID, "scheduling_disabled": True}

    with pytest.raises(ApiError) as exc:
        asyncio.run(
            command_service._ensure_drain(None, {}, NODE_ID, node_row, impact="restart", ip=None)
        )

    assert exc.value.err == "node.control_conflict"
    assert exc.value.http_status == 409


def test_controlled_command_reuses_existing_drain_operation() -> None:
    """契约 :1722：节点已在排空态 → 沿用 `active_drain_operation_id`，不再新建排空。"""

    node_row = {"node_id": NODE_ID, "active_drain_operation_id": "op-drain-ops2b"}

    drain_id = asyncio.run(
        command_service._ensure_drain(None, {}, NODE_ID, node_row, impact="restart", ip=None)
    )

    assert drain_id == "op-drain-ops2b"


def test_deleted_node_no_longer_counts_as_active_delete_intent() -> None:
    """边界：`deleted_at` 已写的删除意图不算「进行中」，不再按 409 `operation_conflict` 拒。

    此时仍会走到「停用了调度但查不到排空操作」的既有分支（409 `control_conflict`）——
    证明删除意图分支只对**进行中**的意图生效，不会把已下线节点永久卡成下线中。
    """

    node_row = {
        "node_id": NODE_ID,
        "delete_operation_id": "op-del-ops2b",
        "deleted_at": "2026-12-06T00:00:00Z",
        "scheduling_disabled": True,
    }

    with pytest.raises(ApiError) as exc:
        asyncio.run(
            command_service._ensure_drain(None, {}, NODE_ID, node_row, impact="restart", ip=None)
        )

    assert exc.value.err == "node.control_conflict"
    assert exc.value.http_status == 409
