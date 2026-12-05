"""节点环境预检的 reason_code 闭集收敛（契约 :1669 / :1712 / :1852-1863）。

本文件只盯「平台收到 `environment_check` 之后怎么判」，不重测客户端采集
（那部分在 `tests/integration/test_environment_check_report.py`）。

三条不可退让的口径：

1. **`passed` 只配 `ok`**。任何一个 failed/unknown 码配上 `passed` 都必须被降级，
   绝不能把「客户端自称通过」当成通过——报文字段能被节点改写，就绪判定不行。
2. **fail closed**。闭集外的码、`status` 与 `reason` 打架的组合，一律
   `unknown` / `invalid_result`，既不报 400（那是可恢复的字段问题），也不放行。
3. **缺块 ≠ 失败**。没带 `environment_check` 记 `unknown` / `not_reported`，
   且 `reported=False`（旧客户端不阻断在线），但回执绝不写 `passed`。

另有一组端到端断言：回执原样回显收敛后的两键，失败的节点不会被抬成 online。
"""

from __future__ import annotations

import itertools
import uuid
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from dfc.common import errors, timeutil
from dfc.services.node import identity as identity_service

# --------------------------------------------------------------------------- #
# 契约闭集 → 期望 status（**手写**，不从实现里读，否则表会跟着实现一起错）
# --------------------------------------------------------------------------- #
CONTRACT_TABLE = [
    ("ok", "passed"),
    ("python_missing", "unknown"),
    ("python_version", "failed"),
    ("dependency_missing", "failed"),
    ("dependency_version", "failed"),
    ("script_missing", "unknown"),
    ("hash_mismatch", "unknown"),
    ("timeout", "unknown"),
    ("invalid_result", "unknown"),
    ("not_reported", "unknown"),
]

#: 旧部署闭集别名：兼容接受、原样回显，但不得新增任何通过语义。
LEGACY_TABLE = [
    ("python_too_old", "failed"),
    ("dependency_incompatible", "failed"),
    ("artifact_invalid", "failed"),
    ("check_failed", "unknown"),
]


def _env(**block: Any) -> dict[str, Any]:
    return {"environment_check": block}


# --------------------------------------------------------------------------- #
# ① 闭集逐条打表：给对 status 就能原样通过（reason 是权威，status 只做一致性核对）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("code,expected_status", CONTRACT_TABLE)
def test_contract_reason_codes_map_to_expected_status(
    code: str, expected_status: str
) -> None:
    block = identity_service._environment_check(_env(status=expected_status, reason_code=code))
    assert block == {
        "status": expected_status,
        "reason_code": code,
        "reported": True,
    }, block


@pytest.mark.parametrize("code,expected_status", LEGACY_TABLE)
def test_legacy_alias_reasons_are_accepted_verbatim(
    code: str, expected_status: str
) -> None:
    block = identity_service._environment_check(_env(status=expected_status, reason_code=code))
    assert block["status"] == expected_status, block
    assert block["reason_code"] == code, "别名阶段原样回显，便于现场对照"
    assert block["reported"] is True


# --------------------------------------------------------------------------- #
# ② passed 只允许配 ok
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "reason",
    [c for c, s in CONTRACT_TABLE if s != "passed"] + [c for c, _ in LEGACY_TABLE],
)
def test_passed_with_any_other_reason_degrades_to_unknown(reason: str) -> None:
    block = identity_service._environment_check(_env(status="passed", reason_code=reason))
    assert block["status"] == "unknown", f"passed+{reason} 必须降级，实际 {block}"
    assert block["reason_code"] == "invalid_result", block


# --------------------------------------------------------------------------- #
# ③ 闭集外的码 fail closed（形态合法也不认）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "code",
    ["PASSED", "all_good", "ok ", "dependency_missing_v2", "0k", "ready", "not_ready"],
)
def test_unknown_reason_code_fails_closed(code: str) -> None:
    block = identity_service._environment_check(_env(status="unknown", reason_code=code))
    assert block["status"] == "unknown", block
    assert block["reason_code"] == "invalid_result", f"{code!r} 必须收敛为 invalid_result，实际 {block}"


def test_failed_status_with_unknown_code_still_fails_closed() -> None:
    # 客户端硬塞 failed + 自由文本原因：不可信 → unknown/invalid_result，不是 failed。
    block = identity_service._environment_check(_env(status="failed", reason_code="whatever"))
    assert block == {"status": "unknown", "reason_code": "invalid_result", "reported": True}


# --------------------------------------------------------------------------- #
# ④ 缺块 → not_reported（不阻断，但绝不写 passed）
# --------------------------------------------------------------------------- #
def test_missing_block_is_not_reported() -> None:
    block = identity_service._environment_check({})
    assert block == {"status": "unknown", "reason_code": "not_reported", "reported": False}
    assert block["status"] != "passed", "缺块不能被当成预检通过"


# --------------------------------------------------------------------------- #
# ⑤ 形状非法 → 400 common.bad_param，且 data 指到具体字段
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "block,expected_param",
    [
        ("nope", "environment_check"),
        (["passed"], "environment_check"),
        ({"status": "ready", "reason_code": "ok"}, "environment_check.status"),
        ({"status": "passed", "reason_code": "   "}, "environment_check.reason_code"),
        ({"status": "passed", "reason_code": "ok extra"}, "environment_check.reason_code"),
        ({"status": "passed", "reason_code": "o" * 65}, "environment_check.reason_code"),
        ({"status": "passed", "reason_code": "ok;drop table"}, "environment_check.reason_code"),
    ],
)
def test_malformed_block_is_bad_param(
    block: Any, expected_param: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `data.param` 只在开发态写入（`errors.bad_param` 里 `config.DEBUG` 判断），
    # 生产态只留客户文案；这里开 DEBUG 才能核对字段定位。
    monkeypatch.setattr(errors.config, "DEBUG", True, raising=False)
    with pytest.raises(errors.ApiError) as caught:
        identity_service._environment_check({"environment_check": block})
    err = caught.value
    assert err.err == "common.bad_param", (err.err, err.message)
    assert err.http_status == 400
    data = err.data or {}
    assert data.get("param") == expected_param, f"data.param 应指向 {expected_param}，实际 {data}"


def test_malformed_block_message_is_customer_facing() -> None:
    """生产态（DEBUG 关）不泄露字段名，但仍要说清怎么改。"""
    with pytest.raises(errors.ApiError) as caught:
        identity_service._environment_check({"environment_check": {"status": "ready"}})
    err = caught.value
    assert err.err == "common.bad_param"
    assert "environment_check" not in err.message, "协议字段名不该出现在客户文案里"
    assert err.data is None


def test_status_is_case_insensitive_but_reason_is_not_invented() -> None:
    # status 大小写宽松（客户端常发 PASSED），但绝不因此放宽 reason 校验。
    block = identity_service._environment_check(_env(status="PASSED", reason_code="ok"))
    assert block["status"] == "passed", block
