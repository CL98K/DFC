"""DCG 目录与环境摘要的规范序列化与复算（`dfc-dcg-manifest-v1`）。

设计裁决见[数织云 DFC 架构设计](../../docs/design/数织云DFC架构设计.md) §「目录与环境摘要
裁决（2026-12-03）」：新登记的目录版本用 `dfc-dcg-manifest-v1`，摘要函数是

    H(x) = SHA256(RFC8785(x) 的 UTF-8 字节)，输出小写 64 位十六进制

`registry_sha256` 覆盖 `{schema_version, dcg_version, policy_sha256, runtime_sha256,
functions, aliases}`；`environment_sha256` 覆盖 `{schema_version, registry_sha256,
environment, compiler}`。清单随不可变目录版本存档、可独立复算，因此**摘要常量只是校验
用的期望值，不是事实来源**：本模块按清单内容重算，不认历史字面量。

三条硬约束（裁决原文）：拒绝重复 JSON 键、非有限数与不完整清单；**不自行规范化源码
行尾、Unicode 或使用 `repr`**；环境不得填 `unknown` 冒充可发布指纹。另有工程边界：
DFC 运行时不 import dcg，本模块只处理清单数据，不 import 任何 DCG 代码。

为什么自己实现 RFC8785 而不加依赖：RFC8785 的核心规则（键按 UTF-16 码元排序、字符串
最小转义、数字用 ECMAScript `Number::toString`）实现量约百行，而引入一个 DSL 级依赖
只为生成一个摘要不划算；同时「拒绝重复键」必须发生在解析阶段（`object_pairs_hook`），
通用 `json.dumps` 做不到。
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any, Iterable, Mapping

#: 清单标记（裁决原文里的登记名）。
SCHEMA = "dfc-dcg-manifest-v1"
#: 清单内部版本；与 `SCHEMA` 分开，方便将来加字段而不改登记名。
SCHEMA_VERSION = 1
#: 摘要长度（SHA256 十六进制位）。
DIGEST_HEX_LENGTH = 64
#: ECMAScript 用科学计数法表示数字的两个门槛：指数 >21 或 < -6。
_EXPONENT_UPPER = 21
_EXPONENT_LOWER = -6

#: `registry_sha256` 的负载键（顺序无关，规范序列化会排序，这里只定义集合与文档）。
REGISTRY_PAYLOAD_KEYS = (
    "schema_version",
    "dcg_version",
    "policy_sha256",
    "runtime_sha256",
    "functions",
    "aliases",
)
#: `environment_sha256` 的负载键。
ENVIRONMENT_PAYLOAD_KEYS = (
    "schema_version",
    "registry_sha256",
    "environment",
    "compiler",
)
#: 单个函数条目必须齐全的键：签名/返回合同/语义是完整规范声明，不能省略。
FUNCTION_KEYS = (
    "callable_name",
    "classification_id",
    "signature",
    "return_contract",
    "semantics",
    "implementation_files",
)
#: `compiler` 段必须齐全的键；其中 `options` 的未知键由调用方声明已知集合后再放行。
COMPILER_KEYS = (
    "generator_version",
    "codegen_files",
    "mode",
    "inline_all",
    "options",
)
#: 清单顶层允许出现的键（`schema` 是登记名，不参与摘要；两个摘要字段在末尾自证）。
MANIFEST_KEYS = frozenset(
    {"schema", "registry_sha256", "environment_sha256", *REGISTRY_PAYLOAD_KEYS, "environment", "compiler"}
)

_SEMVER = re.compile(r"^\d+\.\d+\.\d+$")
_HEX = re.compile(r"^[0-9a-f]{64}$")
_NUMBER = re.compile(r"^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$")
_STRING_ESCAPES = {
    '"': '\\"',
    "\\": "\\\\",
    "\b": "\\b",
    "\f": "\\f",
    "\n": "\\n",
    "\r": "\\r",
    "\t": "\\t",
}


class ManifestError(ValueError):
    """清单不合法（重复键、非有限数、缺字段、摘要不符…）。消息为中文，可直接回给维护者。"""


# --------------------------------------------------------------------------- #
# 解析：拒绝重复键与非有限数
# --------------------------------------------------------------------------- #
def _pairs_without_duplicates(pairs: Iterable[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ManifestError(f"清单里有重复的 JSON 键「{key}」：摘要必须唯一可复算，重复键一律拒绝。")
        out[key] = value
    return out


def _reject_constant(token: str) -> Any:
    raise ManifestError(f"清单里出现了非有限数 {token}：JSON 数字必须是有限值。")


def loads(text: str | bytes) -> Any:
    """解析清单 JSON 文本，重复键与非有限数（`NaN`/`Infinity`）一律拒绝。"""
    try:
        return json.loads(
            text,
            object_pairs_hook=_pairs_without_duplicates,
            parse_constant=_reject_constant,
        )
    except ManifestError:
        raise
    except (ValueError, TypeError) as exc:  # json.JSONDecodeError 是 ValueError
        raise ManifestError(f"清单不是合法 JSON：{exc}") from exc


# --------------------------------------------------------------------------- #
# RFC8785 规范序列化
# --------------------------------------------------------------------------- #
def _string_text(value: str) -> str:
    """最小转义：只转 `"`、`\\` 与控制字符；非 ASCII 原样输出（不转 `\\uXXXX`）。"""
    out: list[str] = ['"']
    for char in value:
        escape = _STRING_ESCAPES.get(char)
        if escape is not None:
            out.append(escape)
            continue
        code = ord(char)
        if code < 0x20:
            out.append(f"\\u{code:04x}")
        elif 0xD800 <= code <= 0xDFFF:
            raise ManifestError("字符串里有孤立代理项（无法编码成 UTF-8），不能生成摘要。")
        else:
            out.append(char)
    out.append('"')
    return "".join(out)


def _number_from_digits(digits: str, exponent: int, *, negative: bool) -> str:
    """按 ECMAScript `Number::toString` 规则拼数字。`value = digits × 10**exponent`。

    `digits` 已去掉首尾多余的零（`"0"` 单独处理）。`k` 是小数点相对首位的偏移：
    `0 < k <= 21` 用定点，其余用科学计数法（指数无前导零、正数带 `+`）。
    """
    if digits == "0":
        return "0"
    count = len(digits)
    point = exponent + count  # 小数点位置：value = 0.<digits> × 10**point
    sign = "-" if negative else ""
    if 0 < point <= _EXPONENT_UPPER and count <= point:
        return sign + digits + "0" * (point - count)
    if 0 < point <= count:
        return sign + digits[:point] + "." + digits[point:]
    if _EXPONENT_LOWER < point <= 0:
        return sign + "0." + "0" * (-point) + digits
    mantissa = digits[0] + ("." + digits[1:] if count > 1 else "")
    exp = point - 1
    return f"{sign}{mantissa}e{'+' if exp >= 0 else '-'}{abs(exp)}"


#: IEEE-754 双精度能精确表示的整数上限；超出就跨实现无法逐字复算，直接拒绝。
_MAX_EXACT_INT = 2**53


def _int_text(value: int) -> str:
    if abs(value) > _MAX_EXACT_INT:
        raise ManifestError(
            f"整数 {value} 超出 IEEE-754 双精度精确表示范围（2^53）：跨实现复算会不一致，"
            "请改写成字符串或以对象承载。"
        )
    negative = value < 0
    digits = str(abs(value))
    exponent = 0
    while len(digits) > 1 and digits.endswith("0"):
        digits = digits[:-1]
        exponent += 1
    return _number_from_digits(digits, exponent, negative=negative)


def _float_text(value: float) -> str:
    if not math.isfinite(value):
        raise ManifestError("清单里有 NaN/Infinity：JSON 数字必须是有限值。")
    if value == 0.0:  # 含 -0.0：ECMAScript 序列化为 "0"
        return "0"
    # Python 的 repr 与 ECMAScript 都取「能唯一还原的最短十进制」，差别只在排版
    # （指数门槛、前导零、e 的大小写），所以借它拿数字串再按 ES 规则重排，不用 repr
    # 直接当输出（裁决明确禁止使用 repr）。
    match = _NUMBER.match(repr(value))
    if match is None:  # pragma: no cover - repr 的形态由 CPython 保证
        raise ManifestError(f"无法规范化的浮点数：{value!r}")
    sign, whole, fraction, exp_text = match.groups()
    fraction = fraction or ""
    digits = (whole + fraction).lstrip("0")
    exponent = (int(exp_text) if exp_text else 0) - len(fraction)
    if not digits:
        return "0"
    while len(digits) > 1 and digits.endswith("0"):
        digits = digits[:-1]
        exponent += 1
    return _number_from_digits(digits, exponent, negative=bool(sign))


def _utf16_key(value: str) -> bytes:
    """RFC8785 要求按 UTF-16 码元排序（`\\uffff` 与代理对的位置与 UTF-8 不同）。"""
    return value.encode("utf-16-be")


def canonical_json(value: Any) -> str:
    """RFC8785 规范 JSON 文本（键排序、无多余空白、数字/字符串按 ECMAScript 规则）。"""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        return _int_text(value)
    if isinstance(value, float):
        return _float_text(value)
    if isinstance(value, str):
        return _string_text(value)
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(canonical_json(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = []
        for key, item in value.items():
            if not isinstance(key, str):
                raise ManifestError(f"JSON 对象的键必须是字符串，收到 {type(key).__name__}。")
            items.append((_utf16_key(key), key, item))
        items.sort(key=lambda pair: pair[0])
        return (
            "{"
            + ",".join(_string_text(key) + ":" + canonical_json(item) for _, key, item in items)
            + "}"
        )
    raise ManifestError(f"清单里混入了不能序列化的类型 {type(value).__name__}。")


def hash_json(value: Any) -> str:
    """`H(x)`：规范序列化后的 UTF-8 字节做 SHA256，小写十六进制。"""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# 两段摘要的复算
# --------------------------------------------------------------------------- #
def registry_payload(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """`registry_sha256` 的负载（`REGISTRY_PAYLOAD_KEYS` 逐项取，不夹带别的东西）。"""
    missing = [key for key in REGISTRY_PAYLOAD_KEYS if key not in manifest]
    if missing:
        raise ManifestError(f"清单缺少字段：{'、'.join(missing)}。")
    return {key: manifest[key] for key in REGISTRY_PAYLOAD_KEYS}


def environment_payload(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """`environment_sha256` 的负载；`registry_sha256` 必须已在清单里（先算前者）。"""
    missing = [key for key in ENVIRONMENT_PAYLOAD_KEYS if key not in manifest]
    if missing:
        raise ManifestError(f"清单缺少字段：{'、'.join(missing)}。")
    return {key: manifest[key] for key in ENVIRONMENT_PAYLOAD_KEYS}


def registry_sha256(manifest: Mapping[str, Any]) -> str:
    """按清单内容重算 `registry_sha256`（不读历史字面量）。"""
    return hash_json(registry_payload(manifest))


def environment_sha256(manifest: Mapping[str, Any]) -> str:
    """按清单内容重算 `environment_sha256`（内含 `registry_sha256`）。"""
    return hash_json(environment_payload(manifest))


# --------------------------------------------------------------------------- #
# 结构校验
# --------------------------------------------------------------------------- #
def _require_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"{label}必须是非空字符串。")
    return value


def _require_digest(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _HEX.match(value):
        raise ManifestError(f"{label}必须是 64 位小写十六进制 SHA256，收到 {value!r}。")
    return value


def _require_pairs(value: Any, label: str, *, key_label: str) -> list[tuple[str, str]]:
    """`[键, 值]` 二元组清单：非空、键唯一、按键的 UTF-8 字节严格升序。"""
    if not isinstance(value, list) or not value:
        raise ManifestError(f"{label}必须是非空数组。")
    pairs: list[tuple[str, str]] = []
    for item in value:
        if not isinstance(item, list) or len(item) != 2:
            raise ManifestError(f"{label}的每一项必须是 [键, 值] 二元组。")
        key = _require_text(item[0], f"{label}的{key_label}")
        pairs.append((key, item[1] if isinstance(item[1], str) else _require_text(item[1], f"{label}的值")))
    keys = [key.encode("utf-8") for key, _ in pairs]
    if keys != sorted(keys):
        raise ManifestError(f"{label}必须按{key_label}的 UTF-8 字节序升序排列。")
    if len(set(keys)) != len(keys):
        raise ManifestError(f"{label}里有重复的{key_label}。")
    return pairs


def _check_implementation_files(value: Any, label: str) -> None:
    """`[路径, 原字节 SHA256]` 二元组清单；路径只做 UTF-8 排序校验，不改写内容。"""
    if not isinstance(value, list) or not value:
        raise ManifestError(f"{label}必须是非空数组（至少一个实现文件）。")
    keys: list[bytes] = []
    for item in value:
        if not isinstance(item, list) or len(item) != 2:
            raise ManifestError(f"{label}的每一项必须是 [路径, 原字节 SHA256] 二元组。")
        path = _require_text(item[0], f"{label}的路径")
        _require_digest(item[1], f"{label}「{path}」的摘要")
        keys.append(path.encode("utf-8"))
    if keys != sorted(keys):
        raise ManifestError(f"{label}必须按路径的 UTF-8 字节序升序排列。")
    if len(set(keys)) != len(keys):
        raise ManifestError(f"{label}里有重复的路径。")


def _check_functions(value: Any) -> None:
    if not isinstance(value, list) or not value:
        raise ManifestError("清单的 functions 必须是非空数组：不完整清单不能被登记。")
    names: list[bytes] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise ManifestError("functions 的每一项必须是对象。")
        if set(item) != set(FUNCTION_KEYS):
            missing = sorted(set(FUNCTION_KEYS) - set(item))
            unknown = sorted(set(item) - set(FUNCTION_KEYS))
            detail = []
            if missing:
                detail.append(f"缺少 {'、'.join(missing)}")
            if unknown:
                detail.append(f"多出 {'、'.join(unknown)}")
            raise ManifestError(f"函数条目的键必须恰好是 {list(FUNCTION_KEYS)}：{'；'.join(detail)}。")
        name = _require_text(item["callable_name"], "callable_name")
        _require_text(item["classification_id"], f"函数「{name}」的 classification_id")
        # 签名/返回合同/语义是完整规范声明，省略就等于另造一个未裁决的契约。
        _require_text(item["signature"], f"函数「{name}」的 signature")
        _require_text(item["return_contract"], f"函数「{name}」的 return_contract")
        _require_text(item["semantics"], f"函数「{name}」的 semantics")
        _check_implementation_files(
            item["implementation_files"], f"函数「{name}」的 implementation_files"
        )
        names.append(name.encode("utf-8"))
    if names != sorted(names):
        raise ManifestError("functions 必须按 callable_name 的 UTF-8 字节序升序排列。")
    if len(set(names)) != len(names):
        raise ManifestError("functions 里有重复的 callable_name。")


def _check_aliases(value: Any, function_names: set[str]) -> None:
    if not isinstance(value, list):
        raise ManifestError("清单的 aliases 必须是数组（可以为空）。")
    aliases: list[bytes] = []
    for item in value:
        if not isinstance(item, list) or len(item) != 2:
            raise ManifestError("aliases 的每一项必须是 [别名, callable_name] 二元组。")
        alias = _require_text(item[0], "aliases 的别名")
        canonical = _require_text(item[1], f"别名「{alias}」指向的 callable_name")
        if canonical not in function_names:
            raise ManifestError(f"别名「{alias}」指向的 {canonical} 不在 functions 里。")
        aliases.append(alias.encode("utf-8"))
    if aliases != sorted(aliases):
        raise ManifestError("aliases 必须按别名的 UTF-8 字节序升序排列。")
    if len(set(aliases)) != len(aliases):
        raise ManifestError("aliases 里有重复的别名。")


def check_compiler(value: Any, *, known_options: Iterable[str] = ()) -> None:
    """`compiler` 段：键闭集、`inline_all` 必须是真布尔、未知选项拒绝。

    `known_options` 由调用方（实际生成器）声明它认识的选项名；不声明就等于「不认任何
    选项」，出现选项即拒绝——裁决要求「拒绝未知选项」，而本模块不猜生成器的选项表。
    """
    if not isinstance(value, Mapping):
        raise ManifestError("清单的 compiler 必须是对象。")
    if set(value) != set(COMPILER_KEYS):
        missing = sorted(set(COMPILER_KEYS) - set(value))
        unknown = sorted(set(value) - set(COMPILER_KEYS))
        detail = []
        if missing:
            detail.append(f"缺少 {'、'.join(missing)}")
        if unknown:
            detail.append(f"多出 {'、'.join(unknown)}")
        raise ManifestError(f"compiler 的键必须恰好是 {list(COMPILER_KEYS)}：{'；'.join(detail)}。")
    _require_text(value["generator_version"], "compiler.generator_version")
    _require_text(value["mode"], "compiler.mode")
    _check_implementation_files(value["codegen_files"], "compiler.codegen_files")
    if not isinstance(value["inline_all"], bool):
        raise ManifestError("compiler.inline_all 必须是布尔值（新候选缺省 false 也要显式写出）。")
    options = value["options"]
    if not isinstance(options, Mapping):
        raise ManifestError("compiler.options 必须是对象。")
    known = set(known_options)
    unknown_opt = sorted(str(key) for key in options if str(key) not in known)
    if unknown_opt:
        raise ManifestError(f"compiler.options 里有未登记的选项：{'、'.join(unknown_opt)}。")
    for key, item in options.items():
        if not isinstance(item, (bool, int, float, str)):
            raise ManifestError(f"compiler.options.{key} 只能是标量。")
        if isinstance(item, float) and not math.isfinite(item):
            raise ManifestError(f"compiler.options.{key} 是 NaN/Infinity，不能进摘要。")


def check_environment(value: Any) -> None:
    """`environment` 段：非空映射，键/值都是非空字符串，且不得填 `unknown` 冒充指纹。"""
    if not isinstance(value, Mapping) or not value:
        raise ManifestError("清单的 environment 必须是非空对象（完整冻结清单，不能省略）。")
    for key, item in value.items():
        _require_text(str(key), "environment 的键")
        text = _require_text(item, f"environment.{key}")
        if text.strip().lower() in {"unknown", "n/a", "tbd", "?"}:
            raise ManifestError(
                f"environment.{key} 填了「{text}」：未观测的环境值不能当可发布指纹（裁决原文）。"
            )


def validate_manifest(manifest: Any, *, known_options: Iterable[str] = ()) -> None:
    """校验清单结构、排序与自证摘要；不合法即抛 `ManifestError`（含中文原因）。"""
    if not isinstance(manifest, Mapping):
        raise ManifestError("清单必须是 JSON 对象。")
    unknown = sorted(set(map(str, manifest)) - MANIFEST_KEYS)
    if unknown:
        raise ManifestError(f"清单里有未登记的顶层键：{'、'.join(unknown)}。")
    if manifest.get("schema") != SCHEMA:
        raise ManifestError(f"清单的 schema 必须是「{SCHEMA}」，收到 {manifest.get('schema')!r}。")
    missing = sorted(MANIFEST_KEYS - set(manifest) - {"schema"})
    if missing:
        raise ManifestError(f"清单缺少字段：{'、'.join(missing)}。")
    if manifest["schema_version"] != SCHEMA_VERSION or isinstance(
        manifest["schema_version"], bool
    ):
        raise ManifestError(f"schema_version 目前只支持 {SCHEMA_VERSION}。")

    dcg_version = _require_text(manifest["dcg_version"], "dcg_version")
    if not _SEMVER.match(dcg_version):
        raise ManifestError(f"dcg_version 必须是 x.y.z 形式的发布版本，收到「{dcg_version}」。")
    _require_digest(manifest["policy_sha256"], "policy_sha256")
    _require_digest(manifest["runtime_sha256"], "runtime_sha256")
    _check_functions(manifest["functions"])
    function_names = {str(item["callable_name"]) for item in manifest["functions"]}
    _check_aliases(manifest["aliases"], function_names)
    check_environment(manifest["environment"])
    check_compiler(manifest["compiler"], known_options=known_options)

    expected_registry = registry_sha256(manifest)
    if manifest["registry_sha256"] != expected_registry:
        raise ManifestError(
            "registry_sha256 与清单内容不符（期望 "
            f"{expected_registry}，收到 {manifest['registry_sha256']!r}）：摘要必须由清单复算。"
        )
    expected_environment = environment_sha256(manifest)
    if manifest["environment_sha256"] != expected_environment:
        raise ManifestError(
            "environment_sha256 与清单内容不符（期望 "
            f"{expected_environment}，收到 {manifest['environment_sha256']!r}）。"
        )


def build_manifest(
    *,
    dcg_version: str,
    policy_sha256: str,
    runtime_sha256: str,
    functions: list[dict[str, Any]],
    aliases: list[list[str]] | None = None,
    environment: Mapping[str, str],
    compiler: Mapping[str, Any],
    known_options: Iterable[str] = (),
) -> dict[str, Any]:
    """按裁决拼出完整清单并填两段摘要，最后整体校验一遍（返回可存档的字典）。"""
    manifest: dict[str, Any] = {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "dcg_version": dcg_version,
        "policy_sha256": policy_sha256,
        "runtime_sha256": runtime_sha256,
        "functions": functions,
        "aliases": aliases if aliases is not None else [],
    }
    manifest["registry_sha256"] = registry_sha256(manifest)
    manifest["environment"] = dict(environment)
    manifest["compiler"] = dict(compiler)
    manifest["environment_sha256"] = environment_sha256(manifest)
    validate_manifest(manifest, known_options=known_options)
    return manifest
