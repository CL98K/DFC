"""业务值规范编解码（契约 §9.2 预览 / 附录 C）。

控制面的展示格式（契约 §7.2）不适用于业务值：业务值来自客户源库，必须无损、
可判定类型，绝不允许「默认变 null」。

规则（与契约 §9.2 预览、数据源块切分设计 §7 的 codec 合同一致）：

| 源类型 | JSON 表示 | 说明 |
|---|---|---|
| `NULL` | `null` | 唯一的「无值」 |
| bool / int | `true` / `123` | 原样 |
| float | 数字 | 非有限数（NaN/±inf）**拒绝**，不静默变 null |
| `Decimal` | 十进制串 | `format(v, "f")`，保留声明精度、不使用指数 |
| `date` | `"YYYY-MM-DD"` | |
| `datetime`（墙时，无时区） | `"YYYY-MM-DDTHH:MM:SS.ffffff"` | `dfc-temporal-v1`：固定 6 位微秒，不平移 |
| `datetime`（瞬时值，带时区） | 同上 + `"Z"`，先归一到 UTC | timestamptz 规范化 UTC |
| `time` | `"HH:MM:SS[.ffffff]"` | |
| bytes / bytearray / memoryview | `{"$binary": "<base64>", "bytes": n}` | **附类型**，不冒充字符串 |
| `UUID` | 字符串 | |
| dict / list / tuple | 逐项递归 | 保持顺序 |

预览与执行用同一个入口（`:func:`encode_value`），不要在下游各写一份。

datetime 与 date 的文本口径以 :mod:`dfc.common.rowschema` 的 `dfc-temporal-v1`
（`:716 _format_temporal` / `:691 temporal_datetime_text`）为唯一实现：本模块只决定
语义（带时区即瞬时值、无时区即墙时），不另写一份格式。写路径只产出这一种形态；
读路径的宽松接受面（旧冻结文本可读、原样返回、不回写）在
`:721 rowschema.check_stored_datetime_text`，不在本模块。
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import math
import uuid
from typing import Any

from dfc.common.rowschema import RowCodecError, temporal_datetime_text

BINARY_TYPE_MARK = "$binary"

_DATE_FMT = "%Y-%m-%d"
_TIME_FMT = "%H:%M:%S"


class CodecError(ValueError):
    """业务值无法按合同无损表示为 JSON（例如非有限浮点数）。"""


def _encode_datetime(value: dt.datetime) -> str:
    """按 `dfc-temporal-v1` 写出：`T` 分隔、固定 6 位微秒；瞬时值归一到 UTC 并写 `Z`。

    语义只看 `tzinfo`：有偏移的是瞬时值（timestamptz），没有偏移的是墙时（timestamp），
    墙时不做任何偏移换算。格式本身由 :func:`rowschema.temporal_datetime_text` 产出，
    这里不重复实现。
    """
    semantics = "wall" if value.tzinfo is None else "instant"
    try:
        return temporal_datetime_text(value, semantics=semantics)
    except RowCodecError as exc:
        raise CodecError(f"datetime 不能按 dfc-temporal-v1 写出：{exc.message}") from None


def _encode_time(value: dt.time) -> str:
    text = value.strftime(_TIME_FMT)
    fraction = f"{value.microsecond:06d}".rstrip("0")
    return f"{text}.{fraction}" if fraction else text


def encode_value(value: Any) -> Any:
    """把一个业务值转成可 JSON 序列化的规范表示。"""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise CodecError("非有限浮点数不能按规范 codec 表示")
        return value
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise CodecError("非有限 Decimal 不能按规范 codec 表示")
        return format(value, "f")
    if isinstance(value, dt.datetime):
        return _encode_datetime(value)
    if isinstance(value, dt.date):
        return value.strftime(_DATE_FMT)
    if isinstance(value, dt.time):
        return _encode_time(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
        return {BINARY_TYPE_MARK: base64.b64encode(raw).decode("ascii"), "bytes": len(raw)}
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return {str(key): encode_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode_value(item) for item in value]
    # 源驱动可能返回区间、inet、json 等扩展类型：按其文本表示，不静默丢值
    return str(value)


def encode_row(row: Any) -> list[Any]:
    """把一行（序列）编码成二维数组的一行。"""
    return [encode_value(item) for item in row]