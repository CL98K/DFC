"""B3/R08：`executed_inputs` 的「已验证」不能只由摘要+字节数推出。

审计 R08 指出 `execution_inputs.py` 在只比 `payload_sha256` 与 `size_bytes` 后就把
`verified=True` 写进索引合同。摘要与字节数只能证明「载荷原件没变」，证明不了「落地的
产物就是账目里那一条」（行数/列可能来自别的版本，或者产物与账目各自漂移）。
这里锁住的规则是：行数与列必须和 `dfc_resource_version` 的账目逐项一致。
"""

from __future__ import annotations

import pytest

from dfc.runtime.resources import execution_inputs


LEDGER = {"size_bytes": 128, "row_count": 3, "columns": '["code", "name"]'}
SUMMARY = {"digest": "abc", "size_bytes": 128, "row_count": 3, "columns": ("code", "name")}


def test_matching_ledger_and_artifact_have_no_problem() -> None:
    assert execution_inputs._artifact_ledger_disagreement(SUMMARY, LEDGER) is None


def test_row_count_mismatch_is_reported() -> None:
    summary = dict(SUMMARY, row_count=4)
    problem = execution_inputs._artifact_ledger_disagreement(summary, LEDGER)
    assert problem is not None and "行数" in problem


def test_column_mismatch_is_reported() -> None:
    summary = dict(SUMMARY, columns=("code",))
    problem = execution_inputs._artifact_ledger_disagreement(summary, LEDGER)
    assert problem is not None and "列" in problem


@pytest.mark.parametrize("raw", ["[1, 2]", None, ""])
def test_unreadable_ledger_columns_are_reported(raw: object) -> None:
    """账目列读不出来也算不一致：宁可暂不准备，也不要拿猜出来的列当真。"""
    ledger = dict(LEDGER, columns=raw)
    problem = execution_inputs._artifact_ledger_disagreement(SUMMARY, ledger)
    assert problem is not None
