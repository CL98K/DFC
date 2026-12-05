"""DCG 目录/环境摘要工具（`dfc-dcg-manifest-v1`）的已知向量与负向用例。

依据：`docs/design/数织云DFC架构设计.md:4995-5000`「目录与环境摘要裁决（2026-12-03）」。
这里只测工具本身（规范序列化、H(x)、两段摘要复算、清单结构闸门），不读真实 DCG 目录，
也不 import dcg——DFC 运行时不会 import DCG（本任务 A 的边界）。
"""

from __future__ import annotations

import copy
import json

import pytest

from dfc.common import dcg_manifest as manifest


def _function(name: str = "dcg.alpha", *, suffix: str = "") -> dict:
    return {
        "callable_name": name,
        "classification_id": "pure_calculation",
        "signature": "(a: int, b: int) -> int" + suffix,
        "return_contract": "int" + suffix,
        "semantics": "返回两数之和" + suffix,
        "implementation_files": [["dcg/runtime.py", "d" * 64]],
    }


def _manifest() -> dict:
    return manifest.build_manifest(
        dcg_version="2.4.0",
        policy_sha256="a" * 64,
        runtime_sha256="b" * 64,
        functions=[_function("dcg.alpha"), _function("dcg.beta")],
        aliases=[["alpha", "dcg.alpha"]],
        environment={
            "python": "3.12.8",
            "platform": "win32-amd64",
            "dependencies_lock_sha256": "c" * 64,
        },
        compiler={
            "generator_version": "2.4.0",
            "codegen_files": [["dcg/codegen.py", "e" * 64]],
            "mode": "module",
            "inline_all": False,
            "options": {},
        },
    )


# --------------------------------------------------------------------------- #
# 规范序列化
# --------------------------------------------------------------------------- #
def test_canonical_json_sorts_keys_without_whitespace():
    value = {"b": [True, None, "x"], "a": 1, "A": 2}
    assert manifest.canonical_json(value) == '{"A":2,"a":1,"b":[true,null,"x"]}'


def test_canonical_json_sorts_keys_by_utf16_code_units():
    # 契约排序按 UTF-16 码元："key" < "kéy"（UTF-8 排序也是这个结果，但下面反过来验证）
    assert manifest.canonical_json({"kéy": 2, "key": 1}) == '{"key":1,"kéy":2}'


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, "0"),
        (1, "1"),
        (-7, "-7"),
        (10, "10"),
        (1.0, "1"),
        (-0.0, "0"),
        (4.5, "4.5"),
        (-1.5, "-1.5"),
        (0.1 + 0.2, "0.30000000000000004"),
        (0.000001, "0.000001"),
        (1e-7, "1e-7"),
        (-2e-8, "-2e-8"),
        (2e-3, "0.002"),
        (1e20, "100000000000000000000"),
        (1e21, "1e+21"),
        (1e30, "1e+30"),
        (333333333.33333329, "333333333.3333333"),
        (123.456, "123.456"),
        (5_000_000_000_000_000, "5000000000000000"),  # 2^53 以内，按整数精确输出
        (10.0**21, "1e+21"),
    ],
)
def test_canonical_json_numbers_follow_ecmascript(value, expected):
    assert manifest.canonical_json(value) == expected


def test_canonical_json_rejects_integer_beyond_double_precision():
    with pytest.raises(manifest.ManifestError, match="2\\^53"):
        manifest.canonical_json(2**53 + 1)


def test_canonical_json_rejects_nan_and_infinity():
    for value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(manifest.ManifestError, match="有限"):
            manifest.canonical_json(value)


def test_canonical_json_string_escapes_are_minimal():
    # 只转义引号/反斜杠/控制字符；非 ASCII 原样输出，控制字符用小写四位 \u
    assert manifest.canonical_json("€$\u000f\nA'B\"\\") == '"€$\\u000f\\nA\'B\\"\\\\"'


def test_canonical_json_rejects_lone_surrogate():
    with pytest.raises(manifest.ManifestError, match="代理项"):
        manifest.canonical_json("\ud800")


def test_hash_json_known_vector():
    assert (
        manifest.hash_json({"a": 1})
        == "015abd7f5cc57a2dd94b7590f04ad8084273905ee33ec5cebeae62276a97f862"
    )


# --------------------------------------------------------------------------- #
# 解析阶段的闸门
# --------------------------------------------------------------------------- #
def test_loads_rejects_duplicate_keys():
    with pytest.raises(manifest.ManifestError, match="重复的 JSON 键"):
        manifest.loads('{"a": 1, "a": 2}')


@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
def test_loads_rejects_non_finite_numbers(token):
    with pytest.raises(manifest.ManifestError, match="非有限数"):
        manifest.loads('{"a": ' + token + "}")


def test_loads_rejects_broken_json():
    with pytest.raises(manifest.ManifestError, match="不是合法 JSON"):
        manifest.loads('{"a": ')


def test_loads_keeps_order_insensitive_equality():
    assert manifest.loads('{"b": 1, "a": 2}') == {"a": 2, "b": 1}


# --------------------------------------------------------------------------- #
# 清单构建与复算
# --------------------------------------------------------------------------- #
def test_build_manifest_fills_both_digests_and_validates():
    built = _manifest()
    assert built["schema"] == "dfc-dcg-manifest-v1"
    assert built["registry_sha256"] == manifest.registry_sha256(built)
    assert built["environment_sha256"] == manifest.environment_sha256(built)
    manifest.validate_manifest(built)  # 不抛即通过

    # 清单可独立复算：换个进程/换个键序，摘要不变
    reordered = copy.deepcopy(built)
    reordered["functions"] = list(reversed(reordered["functions"]))
    reordered["functions"].sort(key=lambda item: item["callable_name"].encode("utf-8"))
    assert manifest.registry_sha256(reordered) == built["registry_sha256"]


def test_registry_payload_only_carries_the_six_declared_keys():
    built = _manifest()
    payload = manifest.registry_payload(built)
    assert tuple(sorted(payload)) == tuple(sorted(manifest.REGISTRY_PAYLOAD_KEYS))
    assert "environment" not in payload and "schema" not in payload


def test_known_full_text_round_trip_through_json_text():
    built = _manifest()
    text = manifest.canonical_json(built)
    assert manifest.validate_manifest(manifest.loads(text)) is None


# --------------------------------------------------------------------------- #
# 结构闸门（负向）
# --------------------------------------------------------------------------- #
def _broken_manifest() -> dict:
    return copy.deepcopy(_manifest())


def test_validate_rejects_missing_function_field():
    broken = _broken_manifest()
    del broken["functions"][0]["semantics"]
    with pytest.raises(manifest.ManifestError, match="semantics"):
        manifest.validate_manifest(broken)


def test_validate_rejects_empty_functions():
    broken = _broken_manifest()
    broken["functions"] = []
    with pytest.raises(manifest.ManifestError, match="非空数组"):
        manifest.validate_manifest(broken)


def test_validate_rejects_uppercase_digest():
    broken = _broken_manifest()
    broken["policy_sha256"] = "A" * 64
    with pytest.raises(manifest.ManifestError, match="64 位小写十六进制"):
        manifest.validate_manifest(broken)


def test_validate_rejects_unsorted_functions():
    broken = _broken_manifest()
    broken["functions"] = list(reversed(broken["functions"]))
    with pytest.raises(manifest.ManifestError, match="UTF-8 字节序"):
        manifest.validate_manifest(broken)


def test_validate_rejects_alias_to_unknown_function():
    broken = _broken_manifest()
    broken["aliases"] = [["alpha", "dcg.missing"]]
    with pytest.raises(manifest.ManifestError, match="不在 functions 里"):
        manifest.validate_manifest(broken)


def test_validate_rejects_unknown_compiler_option():
    broken = _broken_manifest()
    broken["compiler"]["options"] = {"speculative": True}
    with pytest.raises(manifest.ManifestError, match="未登记的选项"):
        manifest.validate_manifest(broken)


def test_validate_allows_declared_compiler_option():
    ok = _manifest()
    ok["compiler"]["options"] = {"speculative": True}
    ok["environment_sha256"] = manifest.environment_sha256(ok)
    manifest.validate_manifest(ok, known_options={"speculative"})


def test_validate_rejects_non_boolean_inline_all():
    broken = _broken_manifest()
    broken["compiler"]["inline_all"] = "false"
    with pytest.raises(manifest.ManifestError, match="inline_all 必须是布尔值"):
        manifest.validate_manifest(broken)


def test_validate_rejects_unknown_environment_value():
    broken = _broken_manifest()
    broken["environment"]["platform"] = "unknown"
    with pytest.raises(manifest.ManifestError, match="不能当可发布指纹"):
        manifest.validate_manifest(broken)


def test_validate_rejects_registry_digest_mismatch():
    broken = _broken_manifest()
    broken["dcg_version"] = "2.4.1"
    with pytest.raises(manifest.ManifestError, match="registry_sha256 与清单内容不符"):
        manifest.validate_manifest(broken)


def test_validate_rejects_environment_digest_mismatch():
    broken = _broken_manifest()
    broken["environment"]["python"] = "3.12.9"
    with pytest.raises(manifest.ManifestError, match="environment_sha256 与清单内容不符"):
        manifest.validate_manifest(broken)


def test_validate_rejects_unknown_top_level_key():
    broken = _broken_manifest()
    broken["extra"] = 1
    with pytest.raises(manifest.ManifestError, match="未登记的顶层键"):
        manifest.validate_manifest(broken)


def test_validate_rejects_wrong_schema_name():
    broken = _broken_manifest()
    broken["schema"] = "dcg-manifest-v0"
    with pytest.raises(manifest.ManifestError, match="dfc-dcg-manifest-v1"):
        manifest.validate_manifest(broken)


def test_validate_rejects_duplicate_callable_name():
    broken = _broken_manifest()
    broken["functions"] = [_function("dcg.alpha"), _function("dcg.alpha")]
    with pytest.raises(manifest.ManifestError, match="重复的 callable_name"):
        manifest.validate_manifest(broken)


def test_validate_rejects_unordered_implementation_files():
    broken = _broken_manifest()
    broken["functions"][0]["implementation_files"] = [
        ["z.py", "1" * 64],
        ["a.py", "2" * 64],
    ]
    with pytest.raises(manifest.ManifestError, match="按路径的 UTF-8 字节序"):
        manifest.validate_manifest(broken)


def test_validate_rejects_manifest_that_is_not_object():
    with pytest.raises(manifest.ManifestError, match="JSON 对象"):
        manifest.validate_manifest([1, 2, 3])


def test_validate_accepts_json_loaded_manifest():
    imported = json.loads(manifest.canonical_json(_manifest()))
    manifest.validate_manifest(imported)
