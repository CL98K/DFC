"""执行器输入解码能力矩阵：**如实登记「支持 / 不支持」，不支持就拒绝**。

契约依据：

- `docs/design/接口契约.md` §4.2：模型的 `input.spec` 闭集只有 `fields` / `samples`，
  没有解析协议描述；算子拿到的输入已经是「行 × 字段」的 JSON 结构。
- `docs/impl/文档与实现差异.md` §9.28.2（Protobuf 输入加工）：仓库里从来没有
  protobuf 解码器（`grep -rn protobuf dfc/**/*.py` 零命中），只有前端下拉与文档提到过
  「gRPC（Protobuf）」。按契约「不支持就拒绝」，这类声明必须明确拒绝，**不得**按文本或
  二进制猜着解析。

本模块是这份「能力矩阵」的唯一事实来源：`INPUT_FORMAT_MATRIX` 逐条写明该编码是否真有
解码路径。调用方（算子试算 `dfc/services/operator/operator.py`、前端协议下拉
`web/src/views/prod/ModelDetail.vue`）只读它，不各自再写一套判断。

矩阵不放独立 `.json`：`pyproject.toml` 只有 `[tool.setuptools.packages.find]`，
没有 `package-data`，json 文件装包后会静默丢失；这里的结构本身是 JSON 可序列化的
（`dict[str, dict[str, Any]]`），需要导出时直接 `json.dumps` 即可。
"""

from __future__ import annotations

import json
from typing import Any, Iterator, Mapping

__all__ = [
    "FORMAT_KEYS",
    "SUPPORTED_INPUT_FORMATS",
    "INPUT_FORMAT_MATRIX",
    "CAPABILITIES",
    "UnsupportedInputFormat",
    "normalize_format",
    "is_supported",
    "find_declared_formats",
    "reject_unsupported",
    "matrix_json",
]

#: 声明输入编码时可能用到的键名（算子 spec / 输入声明 / params 里都按这套键找）。
#: 只认这几个**完整**键名：`date_format`、`picture` 这类别的业务参数不受影响。
FORMAT_KEYS: frozenset[str] = frozenset(
    {"format", "input_format", "protocol", "codec", "decoder", "encoding"}
)

#: 闭集：本版本**真正**有解码路径的输入编码。JSON 数组 → 行是唯一实现。
SUPPORTED_INPUT_FORMATS: frozenset[str] = frozenset({"json"})

#: 能力矩阵（JSON 可序列化）。`supported=False` 的条目是**如实登记的伪能力**：
#: 前端下拉与设计文档出现过这些协议选项，但执行器没有解码器，声明即拒绝。
#: `reason` 是给客户看的拒绝理由（不含堆栈、类名、路径）。
INPUT_FORMAT_MATRIX: dict[str, dict[str, Any]] = {
    "json": {
        "label": "JSON",
        "supported": True,
        "decoder": "JSON 数组 → 行（input.spec 闭集只有 fields / samples）",
        "reason": "",
    },
    "protobuf": {
        "label": "gRPC（Protobuf）",
        "supported": False,
        "decoder": None,
        "reason": (
            "Protobuf 没有解码路径：设计 §4.2 的 input.spec 闭集只有 fields / samples，"
            "本版本不解析 protobuf，也不会按二进制猜测（差异文档 §9.28.2）"
        ),
    },
    "messagepack": {
        "label": "MessagePack",
        "supported": False,
        "decoder": None,
        "reason": (
            "MessagePack 没有解码路径：设计 §4.2 的 input.spec 闭集只有 fields / samples，"
            "本版本不解析 MessagePack"
        ),
    },
    "avro": {
        "label": "Apache Avro",
        "supported": False,
        "decoder": None,
        "reason": (
            "Avro 没有解码路径：设计 §4.2 的 input.spec 闭集只有 fields / samples，"
            "本版本不解析 Avro"
        ),
    },
}

#: 对外口径的扁平视图：`input.<编码>` → 是否支持。`input.protobuf is False` 就是
#: 「本版本不支持 protobuf 输入」这一条登记，前端能力说明与测试都按它断言。
CAPABILITIES: dict[str, bool] = {
    f"input.{codec}": bool(spec["supported"]) for codec, spec in INPUT_FORMAT_MATRIX.items()
}

#: 常见写法 → 矩阵键。归一后不在矩阵里的值**不算**编码声明（见 `normalize_format`）。
_ALIASES: dict[str, str] = {
    "": "json",
    "none": "json",
    "json": "json",
    "jsonarray": "json",
    "jsonl": "json",
    "protobuf": "protobuf",
    "proto": "protobuf",
    "proto3": "protobuf",
    "grpc": "protobuf",
    "grpc-protobuf": "protobuf",
    "messagepack": "messagepack",
    "msgpack": "messagepack",
    "avro": "avro",
}

#: 归一失败时的兜底：值里带这些词也认（前端文案形如「gRPC（Protobuf）」）。
_LOOSE = ("protobuf", "messagepack", "msgpack", "avro")

#: 递归扫描的深度上限：spec/params 是 JSON 树，正常不深于 4 层，防病态输入。
_MAX_DEPTH = 6


class UnsupportedInputFormat(ValueError):
    """声明了本执行器没有解码器的输入编码。

    `kind` 与闭集错误码同名（`operator.unsupported_input`），服务层据此转 422。
    """

    kind = "operator.unsupported_input"

    def __init__(self, declared: str, codec: str, where: str) -> None:
        self.declared = declared
        self.codec = codec
        self.where = where
        reason = INPUT_FORMAT_MATRIX[codec]["reason"]
        super().__init__(f"{where} 声明的输入编码 {declared} 不能用：{reason}")
        # 位置补在句子末尾，客户能照着改配置，又不把内部键名当主语。
        self.message = f"{super().__str__()}；声明位置：{where}"


def normalize_format(value: Any) -> str | None:
    """把声明值归一成矩阵键。

    `None` 表示**这不是一条编码声明**（例如 `format="yyyy-MM-dd"` 是日期格式参数），
    调用方应当忽略它——能力矩阵只对「认得出的编码」表态，不抢别的参数的解释权。
    """
    if not isinstance(value, str):
        return None
    text = value.strip().lower().replace("_", "-").replace(" ", "")
    if not text:
        return "json"  # 空串在前端等价于「无（JSON 数组）」
    if text in _ALIASES:
        return _ALIASES[text]
    for token in _LOOSE:
        if token in text:
            return _ALIASES[token]
    return None


def is_supported(value: Any) -> bool:
    """声明的输入编码是否真的能解码。认不出的值不阻止（见 `normalize_format`）。"""
    codec = normalize_format(value)
    if codec is None:
        return True
    return bool(INPUT_FORMAT_MATRIX[codec]["supported"])


def _walk(node: Any, path: str, depth: int) -> Iterator[tuple[str, Any]]:
    if depth > _MAX_DEPTH:
        return
    if isinstance(node, Mapping):
        for key, value in node.items():
            child = f"{path}.{key}" if path else str(key)
            if isinstance(key, str) and key.strip().lower() in FORMAT_KEYS:
                if isinstance(value, str):
                    yield child, value
                continue
            yield from _walk(value, child, depth + 1)
    elif isinstance(node, (list, tuple)):
        for index, value in enumerate(node):
            yield from _walk(value, f"{path}[{index}]", depth + 1)


def find_declared_formats(spec: Any, *, where: str = "") -> list[tuple[str, str]]:
    """找出 spec / params 里所有「输入编码声明」，返回 `(位置, 原值)`。"""
    return [
        (f"{where}.{path}" if where else path, value)
        for path, value in _walk(spec, "", 0)
    ]


def reject_unsupported(spec: Any, *, where: str) -> None:
    """声明了没有解码路径的编码就抛 `UnsupportedInputFormat`；支持/无关则静默返回。"""
    for path, value in find_declared_formats(spec, where=where):
        codec = normalize_format(value)
        if codec is None or INPUT_FORMAT_MATRIX[codec]["supported"]:
            continue
        raise UnsupportedInputFormat(value, codec, path)


def matrix_json() -> str:
    """能力矩阵的 JSON 形态（前端/文档要对照时用同一份数据）。"""
    return json.dumps(INPUT_FORMAT_MATRIX, ensure_ascii=False, indent=2, sort_keys=True)
