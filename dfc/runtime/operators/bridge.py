"""DCG 产物桥接：把 `dfc/build/` 冻结下来的算子链读出来并重建可执行链。

为什么需要这一层：step 子进程**不允许**读模型草稿或现编译（§2.4 依赖方向
`runtime → operators`，草稿在服务层）。子进程只认冻结产物：产物里的 `operators`
就是编译期通过 C.1.1/C.5 校验的 spec 列表。桥接层做两件事：

1. 读产物并校验格式/指纹字段齐全（结构坏的产物要报 `artifact_broken`，
   不能「尽量读懂」——半个定义跑起来比不跑危险得多）；
2. 用产物里的 `input_schema` 重新编译一遍链，并与产物里冻结的 `output_schema`
   对比。对比不过说明产物与当前算子实现不匹配（例如平台升级了类型系统），
   这时必须显式失败，而不是拿新语义跑老任务。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field as dc_field
from pathlib import Path
from typing import Any, Iterable, Sequence

from dfc.runtime.operators.chain import OperatorChain, compile_chain
from dfc.runtime.operators.types import Field, Schema, TypeSpecError, parse_type

#: 冻结产物格式版本。改形状就要换版本号，否则老产物会被新代码误读。
FROZEN_FORMAT = "dfc.dcg.frozen.v1"

#: 产物必须带这三个指纹（第 5 步 compiler 生成），缺一个都不许执行。
REQUIRED_FINGERPRINTS = ("fp_source", "fp_package", "fp_env")

#: 指纹形态：`jsonx.canonical_digest` 产出的小写十六进制 sha256（64 位）。
#: O08：只判「非空」的话 `"p"` 也能过，等于没校验。
_DIGEST_LENGTH = 64
_DIGEST_ALPHABET = frozenset("0123456789abcdef")


class FrozenError(ValueError):
    """冻结产物错误。`kind` 区分「产物坏了」与「产物与当前实现不匹配」。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(f"[{kind}] {message}")
        self.kind = kind
        self.message = message


@dataclass
class FrozenStep:
    step_id: str
    node_id: str
    node_type: str
    operators: list[dict[str, Any]]
    input_schema: Schema
    output_schema: Schema | None = None
    shape: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "step_id": self.step_id,
            "node_id": self.node_id,
            "node_type": self.node_type,
            "operators": [dict(spec) for spec in self.operators],
            "input_schema": self.input_schema.to_json(),
            "output_schema": self.output_schema.to_json() if self.output_schema else None,
            "shape": self.shape,
        }


@dataclass
class FrozenPackage:
    model_id: str
    target_version: str
    fingerprints: dict[str, str]
    steps: dict[str, FrozenStep]
    edges: list[dict[str, Any]] = dc_field(default_factory=list)
    env: dict[str, Any] = dc_field(default_factory=dict)
    # D2（契约 `:1266`）：发布期冻结的 lookup 八键绑定。运行期只认这份清单，
    # 不按资源名回查 current/latest；无 lookup 需求时为空列表（不是缺字段）。
    lookup_bindings: list[dict[str, str]] = dc_field(default_factory=list)
    format: str = FROZEN_FORMAT
    compiled_at: str | None = None

    def step(self, step_id: str) -> FrozenStep:
        try:
            return self.steps[step_id]
        except KeyError as exc:
            raise FrozenError("artifact_broken", f"冻结产物里没有 step {step_id!r}") from exc

    def chain(self, step_id: str) -> OperatorChain:
        return build_chain(self, step_id)

    def to_json(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "model_id": self.model_id,
            "target_version": self.target_version,
            "compiled_at": self.compiled_at,
            "fingerprints": dict(self.fingerprints),
            "env": dict(self.env),
            # D2：发布期冻结的八键绑定。空列表也要写出来，读的一侧才不用猜「字段缺失=旧包」。
            "lookup_bindings": [dict(binding) for binding in self.lookup_bindings],
            "edges": [dict(edge) for edge in self.edges],
            "steps": {step_id: step.to_json() for step_id, step in self.steps.items()},
        }


# ---- 读产物 -------------------------------------------------------------
def load_package(source: str | Path | bytes | dict[str, Any]) -> FrozenPackage:
    """从文件路径 / JSON 文本 / 已解析 dict 读冻结产物。

    判定顺序：dict → bytes（当 JSON 文本）→ Path（当文件）→ str（`{` 开头当 JSON 文本，
    否则当路径）。之所以允许路径，是因为 §2.4 说子进程只认冻结产物文件，不连元库。
    """
    if isinstance(source, dict):
        return package_from_json(source)
    if isinstance(source, (bytes, bytearray)):
        return _parse_json_text(bytes(source).decode("utf-8"))
    if isinstance(source, Path):
        return _read_path(source)
    if isinstance(source, str):
        if source.lstrip().startswith("{"):
            return _parse_json_text(source)
        return _read_path(Path(source))
    raise FrozenError("artifact_broken", f"不支持的产物来源类型 {type(source).__name__}")


def _read_path(path: Path) -> FrozenPackage:
    if not path.exists():
        raise FrozenError("artifact_missing", f"找不到冻结产物 {path}")
    return _parse_json_text(path.read_text(encoding="utf-8"))


def _parse_json_text(text: str) -> FrozenPackage:
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise FrozenError("artifact_broken", f"冻结产物不是合法 JSON：{exc}") from exc
    return package_from_json(data)


def _is_digest(value: Any) -> bool:
    """指纹是不是编译器产出的那种摘要（小写十六进制 sha256）。"""
    return (
        isinstance(value, str)
        and len(value) == _DIGEST_LENGTH
        and all(char in _DIGEST_ALPHABET for char in value)
    )


def package_from_json(data: dict[str, Any]) -> FrozenPackage:
    if not isinstance(data, dict):
        raise FrozenError("artifact_broken", "冻结产物根节点必须是对象")
    fmt = data.get("format")
    if fmt != FROZEN_FORMAT:
        raise FrozenError(
            "artifact_broken", f"冻结产物格式 {fmt!r} 与当前支持的 {FROZEN_FORMAT!r} 不一致"
        )
    fingerprints = data.get("fingerprints") or {}
    if not isinstance(fingerprints, dict):
        raise FrozenError("artifact_broken", "fingerprints 必须是对象")
    missing = [name for name in REQUIRED_FINGERPRINTS if not _is_digest(fingerprints.get(name))]
    if missing:
        raise FrozenError(
            "artifact_broken",
            f"冻结产物缺少指纹或指纹不是 64 位十六进制摘要：{missing}",
        )
    raw_bindings = data.get("lookup_bindings")
    if raw_bindings is None:
        raw_bindings = []
    if not isinstance(raw_bindings, list):
        raise FrozenError("artifact_broken", "lookup_bindings 必须是数组")
    bindings = [dict(item) for item in raw_bindings if isinstance(item, dict)]
    if len(bindings) != len(raw_bindings):
        raise FrozenError("artifact_broken", "lookup_bindings 的每一项都必须是对象")
    if bindings:
        from dfc.build.lookup_bindings import binding_problem

        problem = binding_problem(bindings)
        if problem is not None:
            raise FrozenError("artifact_broken", f"lookup_bindings 不合法：{problem}")
    raw_steps = data.get("steps")
    if not isinstance(raw_steps, dict) or not raw_steps:
        raise FrozenError("artifact_broken", "冻结产物没有 steps")
    steps: dict[str, FrozenStep] = {}
    for step_id, raw in raw_steps.items():
        steps[str(step_id)] = _step_from_json(str(step_id), raw)
    return FrozenPackage(
        model_id=str(data.get("model_id") or ""),
        target_version=str(data.get("target_version") or ""),
        fingerprints={str(k): str(v) for k, v in fingerprints.items()},
        steps=steps,
        edges=list(data.get("edges") or []),
        env=dict(data.get("env") or {}),
        lookup_bindings=bindings,
        format=fmt,
        compiled_at=data.get("compiled_at"),
    )


def _step_from_json(step_id: str, raw: Any) -> FrozenStep:
    if not isinstance(raw, dict):
        raise FrozenError("artifact_broken", f"step {step_id!r} 必须是对象")
    operators = raw.get("operators")
    if not isinstance(operators, list) or not operators:
        raise FrozenError("artifact_broken", f"step {step_id!r} 没有 operators")
    for index, spec in enumerate(operators):
        if not isinstance(spec, dict):
            raise FrozenError("artifact_broken", f"step {step_id!r} 的 operators[{index}] 必须是对象")
    input_schema = _schema_from_json(raw.get("input_schema"), step_id=step_id)
    # O08：出口合同不许省略。少了它 `build_chain` 的出口对账会被整段跳过，
    # 产物与当前算子实现不匹配也会静默跑下去；编译器（compiler.py:436/1057）
    # 每个 step 都写 output_schema，所以这里缺就是产物坏了。
    if raw.get("output_schema") is None:
        raise FrozenError("artifact_broken", f"step {step_id!r} 缺少 output_schema")
    output_schema = _schema_from_json(raw["output_schema"], step_id=step_id, what="output_schema")
    return FrozenStep(
        step_id=step_id,
        node_id=str(raw.get("node_id") or ""),
        node_type=str(raw.get("node_type") or ""),
        operators=[dict(spec) for spec in operators],
        input_schema=input_schema,
        output_schema=output_schema,
        shape=raw.get("shape"),
    )


def _schema_from_json(raw: Any, *, step_id: str, what: str = "input_schema") -> Schema:
    if raw is None:
        raise FrozenError("artifact_broken", f"step {step_id!r} 缺少 {what}")
    if not isinstance(raw, list):
        raise FrozenError("artifact_broken", f"step {step_id!r} 的 {what} 必须是数组")
    fields = []
    for item in raw:
        if not isinstance(item, dict) or not item.get("name"):
            raise FrozenError("artifact_broken", f"step {step_id!r} 的 input_schema 有条目缺 name")
        try:
            spec = parse_type(item.get("type"), field=str(item["name"]))
        except TypeSpecError as exc:
            raise FrozenError("artifact_broken", f"step {step_id!r} 字段类型非法：{exc}") from exc
        fields.append(
            Field(
                str(item["name"]),
                spec,
                nullable=bool(item.get("nullable", True)),
                optional=bool(item.get("optional", False)),
                source=item.get("source"),
            )
        )
    return Schema(fields)


# ---- 建链 ---------------------------------------------------------------
def build_chain(package: FrozenPackage, step_id: str) -> OperatorChain:
    """把冻结的 step 编译成可执行链，并与冻结的 output_schema 对账。"""
    step = package.step(step_id)
    chain = compile_chain(step.operators, step.input_schema)
    if step.output_schema is not None:
        mine = chain.output_schema.to_json() if chain.output_schema else []
        frozen = step.output_schema.to_json()
        if mine != frozen:
            raise FrozenError(
                "artifact_mismatch",
                f"step {step_id!r} 的冻结 output_schema 与当前算子实现不一致；请重新构建（不要拿新语义跑老任务）",
            )
    return chain


def chain_specs(package: FrozenPackage, step_id: str) -> list[dict[str, Any]]:
    """只取 spec（调试/审计用；执行请用 `build_chain`，那里有对账）。"""
    return [dict(spec) for spec in package.step(step_id).operators]


__all__ = [
    "FROZEN_FORMAT",
    "REQUIRED_FINGERPRINTS",
    "FrozenError",
    "FrozenStep",
    "FrozenPackage",
    "load_package",
    "package_from_json",
    "build_chain",
    "chain_specs",
]