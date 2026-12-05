"""差异文档 §9.28.2：Protobuf 输入按契约「不支持就拒绝」。

背景：仓库里从来没有 protobuf / MessagePack / Avro 解码器
（`grep -rn protobuf dfc/` 只命中一处文案），但前端协议下拉与设计文档出现过
「gRPC（Protobuf）」。能力只写在配置里、没有解码路径，就是伪能力：声明了它，
执行器要么按文本乱解、要么按二进制乱解。这里锁死三件事：

1. 能力矩阵如实登记 `input.protobuf is False`（唯一真实路径只有 JSON）；
2. 运行期声明 protobuf → **422 `operator.unsupported_input`**（闭集错误码，已登记）；
3. 拒绝发生在试算子进程与落库**之前**：门禁一过就不再读库、不进 `_run_checks`。

不测的东西（本轮范围外）：真正的 protobuf 解码（需要版本化 descriptor，见差异文档
§9.28.2 的后续项），以及前端构件（`web/src` 由 `npm run build` 自己把关）。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.common.errors import ERR_SPEC, ApiError
from dfc.runtime.operators import capabilities
from dfc.services.operator import operator as operator_service


# ----------------------------------------------------------------------
# 1. 能力矩阵：如实登记，protobuf=false
# ----------------------------------------------------------------------


def test_capability_matrix_registers_protobuf_as_unsupported() -> None:
    """任务口径：能力矩阵里 `input.protobuf=false`，且 JSON 是唯一支持的编码。"""
    assert capabilities.CAPABILITIES["input.protobuf"] is False
    assert capabilities.CAPABILITIES["input.json"] is True
    # 其它两个只在设计/前端出现过的协议同样如实登记为不支持
    assert capabilities.CAPABILITIES["input.messagepack"] is False
    assert capabilities.CAPABILITIES["input.avro"] is False
    supported = {key for key, ok in capabilities.CAPABILITIES.items() if ok}
    assert supported == {"input.json"}
    assert capabilities.SUPPORTED_INPUT_FORMATS == frozenset({"json"})


def test_matrix_entries_say_why_unsupported() -> None:
    """不支持的条目必须带拒绝理由，且理由里不能出现实现细节。"""
    for codec, spec in capabilities.INPUT_FORMAT_MATRIX.items():
        assert isinstance(spec["supported"], bool), codec
        if spec["supported"]:
            assert spec["decoder"], codec
            continue
        assert spec["decoder"] is None, codec
        reason = spec["reason"]
        assert reason.strip(), codec
        for leak in ("Traceback", "psycopg", "C:\\", "/home/", "Exception"):
            assert leak not in reason, f"{codec} 的拒绝理由泄露实现细节：{reason}"


def test_capability_matrix_is_json_serialisable() -> None:
    """矩阵要能当「能力矩阵 json」导出（包里没有单独的 .json 数据文件）。"""
    import json

    parsed = json.loads(capabilities.matrix_json())
    assert parsed["protobuf"]["supported"] is False
    assert parsed["json"]["supported"] is True


# ----------------------------------------------------------------------
# 2. 判定：认得出的编码才表态，认不出的不抢别人的解释权
# ----------------------------------------------------------------------


def test_normalize_format_accepts_common_spellings() -> None:
    assert capabilities.normalize_format("Protobuf") == "protobuf"
    assert capabilities.normalize_format("gRPC（Protobuf）") == "protobuf"
    assert capabilities.normalize_format("msgpack") == "messagepack"
    assert capabilities.normalize_format("none") == "json"
    assert capabilities.normalize_format("JSON") == "json"
    # 认不出 → None，交给原来的参数语义（例如日期格式化用的 format）
    assert capabilities.normalize_format("yyyy-MM-dd") is None
    assert capabilities.normalize_format(10) is None


def test_is_supported_only_for_json() -> None:
    assert capabilities.is_supported("json") is True
    assert capabilities.is_supported("protobuf") is False
    # 不是编码声明的值不阻止：能力矩阵不负责解释别的参数
    assert capabilities.is_supported("yyyy-MM-dd") is True


@pytest.mark.parametrize("codec", ["protobuf", "messagepack", "avro"])
def test_reject_unsupported_raises_with_reason(codec: str) -> None:
    with pytest.raises(capabilities.UnsupportedInputFormat) as caught:
        capabilities.reject_unsupported({"params": {"protocol": codec}}, where="算子参数")
    exc = caught.value
    assert exc.kind == "operator.unsupported_input"
    assert exc.codec == codec
    assert exc.where == "算子参数.params.protocol"
    assert codec in exc.message or "Protobuf" in exc.message


def test_reject_unsupported_walks_nested_declarations() -> None:
    """声明藏在嵌套结构里也要抓出来：编码声明可以出现在 spec 的任意层。"""
    spec: dict[str, Any] = {
        "fields": [{"name": "raw", "type": "string"}],
        "input": {"decode": {"protocol": "gRPC（Protobuf）"}},
    }
    found = [path for path, _value in capabilities.find_declared_formats(spec, where="input_spec")]
    assert found == ["input_spec.input.decode.protocol"]
    with pytest.raises(capabilities.UnsupportedInputFormat):
        capabilities.reject_unsupported(spec, where="input_spec")


def test_reject_unsupported_allows_json_and_unrelated_keys() -> None:
    capabilities.reject_unsupported(
        {
            "format": "json",
            "params": {"format": "yyyy-MM-dd", "input_format": "none"},
            "date_format": "protobuf-like-string",  # 键名不是完整键，不看
        },
        where="spec",
    )


# ----------------------------------------------------------------------
# 3. 运行期：422 闭集错误码，且不进入执行
# ----------------------------------------------------------------------


def test_closed_error_code_is_registered() -> None:
    status, message = ERR_SPEC["operator.unsupported_input"]
    assert status == 422, "声明不支持的解码能力必须是 422，不能是 400/500"
    assert "%s" in message


def test_service_gate_maps_to_422() -> None:
    with pytest.raises(ApiError) as caught:
        operator_service._reject_unsupported_input_formats("params", {"protocol": "protobuf"})
    exc = caught.value
    assert exc.err == "operator.unsupported_input"
    assert exc.http_status == 422
    assert "protobuf" in exc.message or "Protobuf" in exc.message


class _GateDb:
    """试算子之前的库：只回答「是不是内置算子」；其它查询一律视为门禁漏了。"""

    def __init__(self) -> None:
        self.sql: list[str] = []

    async def fetch_one(self, sql: str, params: Any = ()) -> dict[str, Any] | None:
        self.sql.append(sql)
        if "dfc_operator WHERE op" in sql:
            return None  # 没有这个算子 / 不是内置算子
        raise AssertionError(f"门禁没拦住，试算继续读库了：{sql}")

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        raise AssertionError(f"门禁没拦住，试算继续读库了：{sql}")


def test_trial_run_rejects_protobuf_before_execution(monkeypatch: pytest.MonkeyPatch) -> None:
    """`test_operator`：声明 protobuf → 422，且不进 `_run_checks`（更不进子进程）。"""
    entered: list[dict[str, Any]] = []

    def _boom(**kwargs: Any) -> Any:
        entered.append(kwargs)
        raise AssertionError("声明 protobuf 却进了试算执行")

    monkeypatch.setattr(operator_service, "_run_checks", _boom)

    db = _GateDb()
    body = {
        "version": 1,
        # 契约 :997：新写/新引用的算子声明不接受裸 string，夹具用显式长度
        "input_spec": {"fields": [{"name": "raw", "type": "string(64)"}]},
        "output_spec": {"fields": [{"name": "out", "type": "string(64)"}]},
        "params": {"protocol": "protobuf", "message": "Row", "fields": ["a"]},
        "sample_rows": [{"raw": "x"}],
    }
    with pytest.raises(ApiError) as caught:
        asyncio.run(
            operator_service.test_operator(
                db, {"role": "super", "username": "admin:1"}, "u.tester.op", body
            )
        )
    assert caught.value.err == "operator.unsupported_input"
    assert caught.value.http_status == 422
    assert entered == [], "门禁之后不得进入执行"
    # 只读了一次库（内置算子判定），之后再没有 DB 访问
    assert len(db.sql) == 1, db.sql


def test_trial_run_still_reaches_normal_path_with_json(monkeypatch: pytest.MonkeyPatch) -> None:
    """反向对照：声明 JSON 时门禁放行，流程继续走正常路径（这里是 404 算子不存在）。

    证明上一条的 422 是能力矩阵拦下的，不是门禁把一切都拦了。
    """
    entered: list[dict[str, Any]] = []

    def _stop(**kwargs: Any) -> Any:
        entered.append(kwargs)
        raise RuntimeError("走到 _run_checks 就够了")

    monkeypatch.setattr(operator_service, "_run_checks", _stop)
    db = _GateDb()
    body = {
        "version": 1,
        "input_spec": {"fields": [{"name": "raw", "type": "string(64)"}], "format": "json"},
        "output_spec": {"fields": [{"name": "out", "type": "string(64)"}]},
        "params": {"protocol": "json"},
        "sample_rows": [{"raw": "x"}],
    }
    with pytest.raises(ApiError) as caught:
        asyncio.run(
            operator_service.test_operator(
                db, {"role": "super", "username": "admin:1"}, "u.tester.op", body
            )
        )
    assert caught.value.err == "operator.not_found", "JSON 声明不该被能力矩阵拦下"
    assert caught.value.err != "operator.unsupported_input"
    # 门禁放行后确实继续读了算子表（内置判定 + 算子头行各一次）
    assert len(db.sql) == 2, db.sql
    assert entered == []  # 算子不存在，没走到试算执行
