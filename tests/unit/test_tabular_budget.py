"""D-136：文件导入的解析预算与并发闸门（`dfc/services/resource/tabular.py`）。

单测只打 `tabular` 这一层：预算读取（缺配置回退 + 告警一次）、暂存目录、并发闸门、
解压量/压缩比、列数与单元格上限、解析时长与内存估算。接口层的话术与状态码
（413 `dictionary.import_too_large`）在 `tests/integration/test_resource_import_budget.py`。
"""

from __future__ import annotations

import io
import zipfile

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
    """每个用例都从「全部未配置 + 一个可用暂存目录」出发，并清掉进程级告警/闸门状态。"""
    for key in ENV_KEYS:
        monkeypatch.delenv(tabular._ENV_PREFIX + key, raising=False)
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(tmp_path))
    return tmp_path


def _csv(rows: list[str]) -> bytes:
    return ("\n".join(rows) + "\n").encode("utf-8")


def _zip(entries: dict[str, int]) -> bytes:
    """造一个只含指定条目（内容为重复字节、可高度压缩）的 zip。"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, size in entries.items():
            archive.writestr(name, b"A" * size)
    return buffer.getvalue()


def _simple_csv() -> bytes:
    return _csv(["sku,title", "A001,一号", "A002,二号"])


def test_budget_without_env_uses_documented_defaults_and_warns_once():
    plan = tabular.budget()

    assert plan.concurrency == tabular.DEFAULT_CONCURRENCY == 1
    assert plan.max_uncompressed_bytes == tabular.DEFAULT_MAX_UNCOMPRESSED_BYTES
    assert plan.max_compression_ratio == tabular.DEFAULT_MAX_COMPRESSION_RATIO
    assert plan.max_columns == tabular.DEFAULT_MAX_COLUMNS
    assert plan.max_cells == tabular.DEFAULT_MAX_CELLS
    assert plan.max_seconds == tabular.DEFAULT_MAX_SECONDS
    assert plan.max_parse_bytes == tabular.DEFAULT_MAX_PARSE_BYTES

    warned = set(tabular._warned)
    assert warned, "缺配置必须留一条告警，不能静默"
    assert all(key.startswith(tabular._ENV_PREFIX) for key in warned)
    # 每键每进程只告警一次：再算一次不会重复累积。
    tabular.budget()
    assert set(tabular._warned) == warned


def test_budget_falls_back_on_invalid_value():
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COLUMNS", "not-a-number")
        plan = tabular.budget()
    finally:
        monkeypatch.undo()

    assert plan.max_columns == tabular.DEFAULT_MAX_COLUMNS
    assert tabular._ENV_PREFIX + "MAX_COLUMNS!invalid" in tabular._warned


def test_budget_reads_configured_values(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COLUMNS", "12")
    monkeypatch.setenv(tabular._ENV_PREFIX + "CONCURRENCY", "3")

    plan = tabular.budget()

    assert plan.max_columns == 12
    assert plan.concurrency == 3


def test_scratch_dir_is_required_for_file_import(monkeypatch):
    monkeypatch.delenv(tabular._ENV_PREFIX + "SCRATCH_DIR", raising=False)

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "scratch_dir"
    assert "暂存目录" in excinfo.value.message
    assert "管理员" in excinfo.value.message


def test_scratch_dir_must_exist(monkeypatch, tmp_path):
    missing = tmp_path / "not-created"
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(missing))

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.limit == "scratch_dir"
    assert "不存在" in excinfo.value.message


def test_concurrency_gate_rejects_instead_of_queueing(monkeypatch):
    monkeypatch.setattr(tabular, "_gate_in_flight", 1)

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "concurrency"
    assert "并发数" in excinfo.value.message
    # 拒绝不占名额，也不留下泄漏的计数。
    assert tabular._gate_in_flight == 1


def test_concurrency_gate_releases_slot_after_success():
    tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert tabular._gate_in_flight == 0


def test_columns_limit_rejects_wide_sheet(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COLUMNS", "3")

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(
            _csv(["a,b,c,d", "1,2,3,4"]), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES
        )

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_columns"
    assert "4 列" in excinfo.value.message
    assert "3 列" in excinfo.value.message


def test_cells_limit_rejects_large_sheet(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "10")

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(
            _csv(["a,b,c,d", "1,2,3,4", "5,6,7,8"]), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES
        )

    assert excinfo.value.limit == "max_cells"
    assert "个单元格" in excinfo.value.message


def test_parse_memory_estimate_limit(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "1000000")
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_PARSE_BYTES", "1")

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.limit == "max_parse_bytes"
    assert "兆字节" in excinfo.value.message


def test_xlsx_uncompressed_limit(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_UNCOMPRESSED_BYTES", "1024")
    payload = _zip({"xl/worksheets/sheet1.xml": 8192})

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_xlsx(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_uncompressed_bytes"
    assert "解压后" in excinfo.value.message


def test_xlsx_compression_ratio_limit(monkeypatch):
    monkeypatch.setattr(tabular, "RATIO_MIN_BYTES", 1)
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COMPRESSION_RATIO", "5")
    payload = _zip({"xl/worksheets/sheet1.xml": 200_000})

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_xlsx(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.limit == "max_compression_ratio"
    assert "压缩比过高" in excinfo.value.message


def test_xlsx_broken_archive_is_client_error(monkeypatch):
    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_xlsx(b"PK\x03\x04not-really-a-zip", limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "invalid"
    assert "Excel" in excinfo.value.message


def test_parse_deadline_aborts_long_parse(monkeypatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_SECONDS", "1")
    monkeypatch.setattr(tabular, "DEADLINE_EVERY", 1)
    ticks = iter([0.0, 0.0, 100.0, 200.0])
    monkeypatch.setattr(tabular.time, "monotonic", lambda: next(ticks, 1000.0))

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_seconds"
    assert "秒" in excinfo.value.message


def test_normal_csv_passes_all_gates():
    headers, rows = tabular.parse_csv(_simple_csv(), limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert headers == ["sku", "title"]
    assert rows == [["A001", "一号"], ["A002", "二号"]]


# --------------------------------------------------------------------------- #
# D-161 验收：导入预算的七个数值键（默认值与「配置真的生效」的证据）
#
# 依据：`docs/impl/文档与实现差异.md` D-161（设计方已确认的数值默认值与超限拒绝语义，
# 对应 `docs/design/接口契约.md` §9.10.2、`数织云DFC架构设计.md` §3.10、
# `部署与运维.md` §3.1）；实现是 `dfc/services/resource/tabular.py` 的
# `budget()` / `_env_int()`，而不是 `dfc/config.py`（那里只有
# `RESOURCE_IMPORT_ENV_PREFIX` / `resource_import_key()` / `resource_import_env()`）。
#
# 上面的用例只断 `== tabular.DEFAULT_*`（常量自证），这里补三件事：
# ①七键逐键对照**字面合同数值**；②非法值三态（非数字/负数/"0"）都回退默认值并告警；
# ③配对证明：同一份数据在默认预算下通过，调小预算后被拒 —— 只断默认值证明不了链路生效。
# --------------------------------------------------------------------------- #
CONTRACT_DEFAULTS = {
    # (环境变量后缀, 合同数值)
    "CONCURRENCY": 1,
    "MAX_UNCOMPRESSED_BYTES": 256 * 1024 * 1024,
    "MAX_COMPRESSION_RATIO": 100,
    "MAX_COLUMNS": 256,
    "MAX_CELLS": 1_000_000,
    "MAX_SECONDS": 30,
    "MAX_PARSE_BYTES": 256 * 1024 * 1024,
}


def test_d161_defaults_match_contract_numbers_key_by_key():
    """D-161：七键默认值逐键等于合同里写下的数字（不是「等于自己的常量」）。"""
    plan = tabular.budget()

    assert plan.concurrency == CONTRACT_DEFAULTS["CONCURRENCY"] == 1
    assert plan.max_uncompressed_bytes == CONTRACT_DEFAULTS["MAX_UNCOMPRESSED_BYTES"]
    assert plan.max_compression_ratio == CONTRACT_DEFAULTS["MAX_COMPRESSION_RATIO"] == 100
    assert plan.max_columns == CONTRACT_DEFAULTS["MAX_COLUMNS"] == 256
    assert plan.max_cells == CONTRACT_DEFAULTS["MAX_CELLS"] == 1_000_000
    assert plan.max_seconds == CONTRACT_DEFAULTS["MAX_SECONDS"] == 30
    assert plan.max_parse_bytes == CONTRACT_DEFAULTS["MAX_PARSE_BYTES"]

    # 暂存目录不在七个数值键里，但它是文件导入的硬前置（JSON 导入不需要，见 D-136）。
    assert plan.scratch_dir  # autouse fixture 给了 tmp_path


def test_d161_every_key_is_read_from_env(monkeypatch):
    """D-161：七个键都实时读环境（模块常量在 import 时冻结，注入必须能覆盖）。"""
    for suffix in CONTRACT_DEFAULTS:
        assert tabular._env_int(suffix, CONTRACT_DEFAULTS[suffix]) == CONTRACT_DEFAULTS[suffix]

    for index, suffix in enumerate(CONTRACT_DEFAULTS):
        monkeypatch.setenv(tabular._ENV_PREFIX + suffix, str(90 + index))

    plan = tabular.budget()
    assert plan.concurrency == 90
    assert plan.max_uncompressed_bytes == 91
    assert plan.max_compression_ratio == 92
    assert plan.max_columns == 93
    assert plan.max_cells == 94
    assert plan.max_seconds == 95
    assert plan.max_parse_bytes == 96


def test_d161_invalid_values_fall_back_to_defaults_and_warn(monkeypatch):
    """D-161：非数字 / 负数 / "0" 三种非法值都回退默认值，并各留一条告警。"""
    cases = {
        "MAX_COLUMNS": ("not-a-number", 256),
        "MAX_CELLS": ("-5", 1_000_000),
        "MAX_SECONDS": ("0", 30),
    }
    for suffix, (raw, expected) in cases.items():
        monkeypatch.setenv(tabular._ENV_PREFIX + suffix, raw)

    plan = tabular.budget()

    assert plan.max_columns == 256
    assert plan.max_cells == 1_000_000
    assert plan.max_seconds == 30
    for suffix, (_raw, expected) in cases.items():
        # 非法值与「未配置」用不同的告警键，运维能区分「没配」和「配错了」。
        assert f"{tabular._ENV_PREFIX}{suffix}!invalid" in tabular._warned, sorted(tabular._warned)
    assert plan.max_columns == cases["MAX_COLUMNS"][1]


def test_d161_shrinking_column_budget_turns_pass_into_reject(monkeypatch):
    """D-161 配对证明：同一份 CSV 默认预算通过，把 MAX_COLUMNS 调小后被拒。"""
    payload = _simple_csv()  # 2 列

    headers, rows = tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)
    assert headers == ["sku", "title"] and len(rows) == 2

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_COLUMNS", "1")
    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "max_columns"
    assert "1 列" in excinfo.value.message


def test_d161_shrinking_cell_budget_turns_pass_into_reject(monkeypatch):
    """D-161 配对证明：同一份 CSV 默认预算通过，把 MAX_CELLS 调小后被拒。

    2 行 + 表头 = 3 × 2 列 = 6 个单元格，把上限设成 5 就必然超。
    """
    payload = _simple_csv()

    tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "5")
    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.limit == "max_cells"
    assert "6 个单元格" in excinfo.value.message


def test_d161_shrinking_parse_budget_turns_pass_into_reject(monkeypatch):
    """D-161 配对证明：同一份 CSV 默认预算通过，把 MAX_PARSE_BYTES 调小后被拒。

    内存估算是「单元格数 × CELL_BYTES(160)」：6 × 160 = 960 字节，上限设 500 就超。
    """
    payload = _simple_csv()

    tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_PARSE_BYTES", "500")
    with pytest.raises(tabular.TabularError) as excinfo:
        tabular.parse_csv(payload, limit_bytes=tabular.DEFAULT_MAX_PARSE_BYTES)

    assert excinfo.value.limit == "max_parse_bytes"
