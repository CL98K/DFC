"""O08 回归：冻结产物的指纹与出口 schema 必须真校验。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O08）：
`dfc/runtime/operators/bridge.py:140` 只用 `not fingerprints.get(name)` 判「缺指纹」，
随便一个非空字符串（`"p"`）都能过；`:171-173` 允许 step 不带 `output_schema`，
`:215` 的出口对账只在 `output_schema is not None` 时做，于是「冻结的出口合同」可以被
整段省略而运行期毫无察觉。

编译器一侧的证据：`dfc/build/compiler.py:1076-1080` 三个指纹都来自
`jsonx.canonical_digest`（64 位十六进制），`:1051-1059` 每个 FrozenStep 都带
`output_schema`，`:436` `FrozenStep.to_json()` 无条件写 `output_schema`。
所以运行期要求「64 位十六进制 + 必须有 output_schema」不改变合法产物的语义。
"""

from __future__ import annotations

import pytest

from dfc.runtime.operators.bridge import FROZEN_FORMAT, FrozenError, package_from_json
from dfc.runtime.operators.types import Field, Schema, parse_type

INPUT = Schema(
    [
        Field("id", parse_type("int")),
        Field("name", parse_type("string")),
        Field("amount", parse_type("decimal(12,2)")),
        Field("tags", parse_type("string"), nullable=True),
    ]
)


def _package_json() -> dict:
    return {
        "format": FROZEN_FORMAT,
        "model_id": "mdl_1",
        "target_version": "v3",
        "fingerprints": {"fp_source": "a" * 64, "fp_package": "b" * 64, "fp_env": "c" * 64},
        "steps": {
            "step.load": {
                "node_id": "node.load",
                "node_type": "source",
                "operators": [{"op": "direct", "from": "id", "to": "uid"}],
                "input_schema": INPUT.to_json(),
                "output_schema": Schema(
                    [*INPUT.fields, Field("uid", parse_type("int"), source="id")]
                ).to_json(),
            }
        },
    }


def test_valid_package_still_parses() -> None:
    """基线：合法产物（64 位摘要 + 带 output_schema）照旧能解析。"""
    package = package_from_json(_package_json())

    assert package.fingerprints["fp_source"] == "a" * 64
    assert package.step("step.load").output_schema is not None


def test_fingerprint_must_be_a_digest_not_any_non_empty_string() -> None:
    """指纹必须是 64 位十六进制摘要，不能只判非空。"""
    data = _package_json()
    data["fingerprints"]["fp_source"] = "p"

    with pytest.raises(FrozenError) as excinfo:
        package_from_json(data)

    assert excinfo.value.kind == "artifact_broken"
    assert "指纹" in str(excinfo.value)


def test_output_schema_is_required() -> None:
    """step 必须带 output_schema，否则出口对账被整段跳过。"""
    data = _package_json()
    data["steps"]["step.load"].pop("output_schema")

    with pytest.raises(FrozenError) as excinfo:
        package_from_json(data)

    assert excinfo.value.kind == "artifact_broken"
    assert "output_schema" in str(excinfo.value)
