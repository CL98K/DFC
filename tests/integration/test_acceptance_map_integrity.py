"""R11 `acceptance-map.json` 完整性闸门：台账 §4.2 要求 141 条 UNRUN 逐条回填。

本用例只读 `docs/impl/acceptance-map.json` 与 `docs/design/*.md`，做三件事：

1. 结构完整性：`schema_version=2`、条目数 = `summary.total`、id 唯一、状态落在
   {PASS, FAIL, UNRUN} 闭集、`summary` 三方计数（pass/fail/unrun）与逐条状态一致；
2. 溯源完整性：每条 id 必须在 `docs/design/*.md` 里出现（回填要能指回设计条目）；
   已知 8 条在设计文档里查不到，是本轮记录在案的文档漂移（`KNOWN_UNTRACEABLE`），
   以「固定基线」形式断言——新增漂移会让本用例变红，已登记的不再重复报警；
3. 绑定缺口：`test_bindings` 为空数组，说明 141 条没有任何文件/用例级绑定；因此
   它们保持 UNRUN 的原因不是「被测实现缺失」，而是「没有逐条执行与证据」。
"""

from __future__ import annotations

import glob
import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = ROOT / "docs" / "impl" / "acceptance-map.json"
DESIGN_GLOB = str(ROOT / "docs" / "design" / "*.md")

STATUSES = {"PASS", "FAIL", "UNRUN"}

#: 设计文档里查不到的 id（12-05 实测，待文档侧收敛；新增漂移必须重新评估）。
KNOWN_UNTRACEABLE = {
    "C-DCG230",
    "C-WATERMARK-COMPAT",
    "C-SETTINGS-MIGRATION",
    "W-PERMISSION-ID-MIGRATION",
    "W-NODE-LEGACY-RETIREMENT",
    "W-OPERATOR-SPEC-COMPAT",
    "W-API-IO-CATEGORY-LEGACY",
    "W-TRACKER-RULING-REGRESSION",
}


def _load_map() -> dict:
    with MAP_PATH.open(encoding="utf-8") as handle:
        return json.load(handle)


def _design_text() -> str:
    texts = []
    for path in glob.glob(DESIGN_GLOB):
        texts.append(Path(path).read_text(encoding="utf-8", errors="replace"))
    return "\n".join(texts)


def _id_pattern(item_id: str) -> re.Pattern[str]:
    return re.compile(r"(?<![A-Za-z0-9\-])" + re.escape(item_id) + r"(?![A-Za-z0-9\-])")


def test_map_structure_and_summary_are_self_consistent() -> None:
    payload = _load_map()

    assert payload["schema_version"] == 2, payload.get("schema_version")
    assert isinstance(payload["design_source"], str) and payload["design_source"]
    assert (ROOT / payload["design_source"]).is_file(), payload["design_source"]

    items = payload["items"]
    assert isinstance(items, list) and items, items
    ids = [item["id"] for item in items]
    assert len(ids) == len(set(ids)), "acceptance-map 的 id 必须唯一"

    bad = sorted(str(item.get("status")) for item in items if item.get("status") not in STATUSES)
    assert not bad, f"状态必须落在 {sorted(STATUSES)}，实际出现：{bad[:5]}"

    summary = payload["summary"]
    assert summary["total"] == len(items), (summary, len(items))
    counted = {key: 0 for key in ("pass", "fail", "unrun")}
    for item in items:
        counted[item["status"].lower()] += 1
    assert counted == {key: summary[key] for key in counted}, (counted, summary)
    assert payload["status"] in STATUSES


def test_every_id_traces_back_to_design_document() -> None:
    payload = _load_map()
    design = _design_text()

    untraceable = {item["id"] for item in payload["items"] if not _id_pattern(item["id"]).search(design)}
    assert untraceable == KNOWN_UNTRACEABLE, (
        "acceptance-map 与设计文档的 id 漂移发生变化："
        f"新增 {sorted(untraceable - KNOWN_UNTRACEABLE)}，"
        f"已消失 {sorted(KNOWN_UNTRACEABLE - untraceable)}"
    )


def test_unrun_rows_have_no_test_binding_yet() -> None:
    payload = _load_map()
    bindings = payload["test_bindings"]

    assert isinstance(bindings, list)
    assert bindings == [], (
        "本轮实测 test_bindings 仍为空：141 条没有文件/用例级绑定，"
        f"实际是 {bindings!r}"
    )
    # 回填的最低形态：每条至少带一个可执行绑定；没有绑定就只能保持 UNRUN。
    for item in payload["items"]:
        if item["status"] == "PASS":
            pytest.fail(f"{item['id']} 标 PASS 但没有任何绑定证据")
