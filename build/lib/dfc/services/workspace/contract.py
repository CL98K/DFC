"""跨空间引用的源合约摘要（`dfc_workspace_reference.source_contract_hash`）。

**为什么要有它。** 目标空间借的是源空间「某一个已发布版本」，之后源空间可能升级
版本、下线资产、甚至删空间。`source_contract_hash` 记下建引用那一刻源版本的形状
（发布状态、内容指纹、schema 摘要等），撤销/审计时能回答「当时借的到底是哪份东西」，
而不必信任事后可能被改写的行。

**为什么必须是稳定函数。** 同一个源版本无论谁在什么时候建引用，哈希都必须一样，
否则「同一条引用」在幂等重放、审计比对、跨库迁移后都对不上。因此：

- 只取**不可变**的输入：`(kind, asset_id, version_id)` 与版本行里描述内容的列，
  绝不取 `created_at`、`revision`、`updated_by` 这类会随时间变化的列；
- 用规范 JSON（键排序、紧凑分隔、时间统一成 UTC ISO 串、非字符串统一转文本）后再
  求 SHA-256，输出固定 64 位小写十六进制（架构 A.1.R 的 `char(64)`）。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from typing import Any, Mapping

#: 每类资产「描述内容」的列。取不到版本行的资产（数据源/FILE 输入没有版本概念）
#: 故意给空元组：哈希退化成只覆盖 `(kind, id)`，语义仍是「引用的是哪一行」。
CONTRACT_FIELDS: dict[str, tuple[str, ...]] = {
    "model": ("status", "package_ref", "fp_source", "fp_package", "fp_env", "snapshot_id"),
    "flow": ("status", "snapshot_id"),
    # 算子版本的计算语义由代码指纹 + 形参 schema 决定；`doc`/`note` 是文档，不算合约。
    "operator": ("status", "form", "rows_effect", "code_sha256", "input_schema", "params_json"),
    "resource": ("sha256", "size_bytes", "row_count", "schema_digest", "codec_version"),
    "datasource": (),
    "file_input": (),
}


def _normalize(value: Any) -> Any:
    """把驱动交回的列值转成可稳定序列化的形态。

    `jsonb` 列会被驱动解成 dict/list（键序不保证），`bytea`/`numeric` 等交回的不是
    JSON 原生类型，`datetime` 还带时区——不做归一就会让同一版本算出两个哈希。
    """
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return moment.astimezone(timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(key): _normalize(item) for key, item in sorted(value.items(), key=str)}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return hashlib.sha256(bytes(value)).hexdigest()
    return str(value)


def digest(payload: Any) -> str:
    """规范 JSON 的 SHA-256（64 位小写十六进制）。"""
    text = json.dumps(
        _normalize(payload),
        ensure_ascii=True,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def contract_hash(
    kind: str,
    asset_id: str,
    version_id: str | None,
    contract: Mapping[str, Any] | None = None,
) -> str:
    """一条引用的源合约摘要。

    `contract` 只能装 `CONTRACT_FIELDS[kind]` 里的列；多传的键会被丢掉，这样调用方
    顺手把整行传进来也不会把易变列（`created_at` 之类）混进哈希。
    """
    fields = CONTRACT_FIELDS.get(str(kind), ())
    body = {
        "asset_kind": str(kind),
        "asset_id": str(asset_id),
        "version_id": "" if version_id is None else str(version_id),
        "contract": {
            name: (contract or {}).get(name)
            for name in fields
        },
    }
    return digest(body)
