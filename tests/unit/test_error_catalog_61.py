"""设计 §8.2.6（61 项定稿）：目录 / 注册表 / 资源三条专用拒绝码的登记与可抛性。

这三条码是本批新增的实现侧登记，仓库里暂时没有抛点（详见 `dfc/common/errors.py`
该组注释与 `tests/integration/test_error_catalog.py::UNUSED`），所以这里只锁「登记层」：

- 码必须已在 `ERR_SPEC` 且 HTTP 状态与设计一致（400 / 409 / 503）；
- 默认文案必须存在且**不等于**泛化的 `INTERNAL_MESSAGE`（否则等于没分码）；
- `ApiError(code)` 能直接构造，`http_status` 正确——服务端一接上抛点就能用；
- 泛化 500 信封（`common.internal_error`）不被这三条码改动。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ERR_SPEC, INTERNAL_ERR, INTERNAL_MESSAGE, ApiError

#: 设计 §8.2.6 定稿：码 → 期望 HTTP 状态。
SECTION_8_2_6: dict[str, int] = {
    "catalog.query.invalid": 400,
    "registry.entry_backlog": 409,
    "resource.artifact_reclaim_pending": 503,
}


def test_section_8_2_6_codes_are_registered_with_status() -> None:
    """三个码必须在目录里，且状态与设计一致（未登记时 `ApiError` 会直接 RuntimeError）。"""

    missing = sorted(code for code in SECTION_8_2_6 if code not in ERR_SPEC)
    assert missing == [], f"§8.2.6 的码未登记：{missing}"

    wrong = {
        code: ERR_SPEC[code][0]
        for code, status in SECTION_8_2_6.items()
        if ERR_SPEC[code][0] != status
    }
    assert wrong == {}, f"§8.2.6 的码状态与设计不一致：{wrong}"


def test_section_8_2_6_codes_have_specific_messages() -> None:
    """默认文案必须能区分场景，不能退化成泛化的 500 文案。"""

    for code in sorted(SECTION_8_2_6):
        message = ERR_SPEC[code][1]
        assert isinstance(message, str) and message.strip(), f"{code} 缺默认文案"
        assert message != INTERNAL_MESSAGE, f"{code} 仍在用泛化 500 文案"
        assert "服务端处理失败" not in message, f"{code} 文案没有说明具体原因：{message}"


@pytest.mark.parametrize("code,status", sorted(SECTION_8_2_6.items()))
def test_section_8_2_6_codes_are_raisable(code: str, status: int) -> None:
    """`ApiError(code)` 必须可直接抛出并带对的 HTTP 状态（接抛点时不需要再改目录）。"""

    err = ApiError(code)
    assert err.err == code
    assert err.http_status == status
    assert err.message == ERR_SPEC[code][1]
    assert err.data is None


def test_generic_internal_envelope_is_unchanged() -> None:
    """泛化 500 信封保持原样：三码不得改动兜底码与兜底文案。"""

    assert INTERNAL_ERR == "common.internal_error"
    assert INTERNAL_MESSAGE == "服务端处理失败，请稍后重试或联系管理员"
    assert ERR_SPEC[INTERNAL_ERR] == (500, INTERNAL_MESSAGE)


def test_unregistered_code_still_fails_fast() -> None:
    """未登记的码仍必须立刻报错（防止悄悄用上没登记的字符串）。"""

    with pytest.raises(RuntimeError) as excinfo:
        ApiError("catalog.query.not_registered")
    assert "未登记的 err" in str(excinfo.value)
