"""B3 Q05-b（审计 §10 Q10）：CSV 单元格预算必须按**真实行宽**、在缓存前计量。

`parse_csv` 原先先用 `csv.reader` 把全部行读进 `rows`，再用
`(len(data) + 1) * len(headers)` 估算单元格数做后验（`dfc/services/resource/tabular.py`
的 `_check_cells`）。CSV 允许宽行（行宽不齐本身由导入侧以 `row_width_mismatch` 拒绝，
那条规则在解析之后才跑），于是「窄表头 + 极宽行」可以在任何校验之前把整个文件放大到
内存里，而估算值仍停在小数上——预算形同失效。

这里锁住两件事：宽行必须计入预算；预算命中要以 `too_large`/`max_cells` 报出（不是
解析完成后才抛，也不是把宽行悄悄接受）。
"""

from __future__ import annotations

import pytest

from dfc.services.resource import tabular

ENV_KEYS = (
    "CONCURRENCY",
    "MAX_UNCOMPRESSED_BYTES",
    "MAX_COMPRESSION_RATIO",
    "MAX_COLUMNS",
    "MAX_CELLS",
    "MAX_SECONDS",
    "MAX_PARSE_BYTES",
    "SCRATCH_DIR",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch, tmp_path):
    for key in ENV_KEYS:
        monkeypatch.delenv(tabular._ENV_PREFIX + key, raising=False)
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(tmp_path))
    return tmp_path


def _csv(rows: list[str]) -> bytes:
    return ("\n".join(rows) + "\n").encode("utf-8")


def test_wide_rows_count_towards_the_cell_budget(monkeypatch):
    """1 列表头 + 4 行 × 40 个单元格：真实 161 个，得按 161 判，不能按 (4+1)×1=5 判。"""

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "100")
    wide = ",".join(f"c{index}" for index in range(40))
    payload = _csv(["only"] + [wide] * 4)

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_cells"
    assert "个单元格" in excinfo.value.message


def test_wide_row_estimate_limit_uses_real_width(monkeypatch):
    """同一个缺陷的内存侧：窄表头 + 宽行不能再靠 `header × 行数` 估算蒙混过关。"""

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "1000000")
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_PARSE_BYTES", "4096")
    wide = ",".join(f"c{index}" for index in range(400))
    payload = _csv(["only"] + [wide] * 20)

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_parse_bytes"


def test_regular_csv_still_passes(monkeypatch):
    """对照：行宽等于表头宽的常规 CSV 不该被新计量误杀。"""

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "100")

    headers, data = tabular.parse_csv(
        _csv(["sku,title", "A001,一号", "A002,二号"]), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES
    )

    assert headers == ["sku", "title"]
    assert data == [["A001", "一号"], ["A002", "二号"]]
