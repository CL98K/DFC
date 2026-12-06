"""R11 `acceptance-map.json` 完整性闸门：台账 §4.2 要求逐条回填（当前 185 条 UNRUN）。

本用例只读 `docs/impl/acceptance-map.json` 与 `docs/design/*.md`，做三件事：

1. 结构完整性：`schema_version=2`、条目数 = `summary.total`、id 唯一、状态落在
   {PASS, FAIL, UNRUN} 闭集、`summary` 三方计数（pass/fail/unrun）与逐条状态一致；
2. 溯源与撤回完整性（测试与验收 §8.1）：**有效 ID**（未被撤回的条目）必须在
   `docs/design/*.md` 里出现（回填要能指回设计条目）；**撤回 ID**（8 条旧名）只允许
   出现在 §8.1 撤回表里——不得靠「全文出现过旧名字」证明它仍是有效合同。撤回表与
   map 双向一致：旧 ID 集合相等、`superseded_by` 与表内替代目标逐一相等、替代目标
   存在且自身未被撤回、支持一对多/多对一、无自指与链式替代；有效 ID 与设计 ID 全集
   双向差集为零。任何新增漂移都会变红，没有「固定基线」可以放行；
3. 绑定闸门（R11）：`items[].bindings` 是「候选绑定」——每条给出 file（相对仓库
   根）与 case（pytest 用例/helper 名；为空表示只精确到文件），`verified` 一律
   false，只有真正执行过且拿到绿灯的绑定才允许 true，且只允许挂在 PASS 行。
   顶层 `test_bindings` 是这些绑定的汇总计数（rows/total/verified/unverified），
   不重复逐条数据，避免第二批维护时两处漂移。历史「无绑定」状态（行内没有
   bindings 或空列表）仍然合法：UNRUN 的原因可能是「没有逐条执行与证据」，
   而不是「被测实现缺失」。
"""

from __future__ import annotations

import glob
import json
import re
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[2]
MAP_PATH = ROOT / "docs" / "impl" / "acceptance-map.json"
DESIGN_GLOB = str(ROOT / "docs" / "design" / "*.md")

STATUSES = {"PASS", "FAIL", "UNRUN"}

#: 设计文档里的泛称（§22「各 W-DECISION 条目」），不是可核验的条目 ID。
GENERIC_IDS = {"W-DECISION"}

WITHDRAWAL_DOC = ROOT / "docs" / "design" / "测试与验收.md"
WITHDRAWAL_START = "### 8.1"
WITHDRAWAL_END = "### 8.2"

ID_RE = re.compile(r"(?<![A-Za-z0-9_-])((?:C|K|W)-[A-Z0-9]+(?:-[A-Z0-9]+)*)(?![A-Za-z0-9_-])")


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


def _split_withdrawal_section(text: str) -> tuple[str, str]:
    """把验收文档切成「§8.1 撤回表」与「其余正文」两段。"""
    start = text.find(WITHDRAWAL_START)
    end = text.find(WITHDRAWAL_END)
    assert 0 <= start < end, "验收文档缺失 §8.1–§8.2 撤回表章节"
    return text[start:end], text[:start] + text[end:]


def _design_text_outside_withdrawal() -> str:
    """除 §8.1 撤回表以外的设计正文：撤回 ID 不允许出现在这里。"""
    texts = []
    for path in glob.glob(DESIGN_GLOB):
        content = Path(path).read_text(encoding="utf-8", errors="replace")
        if Path(path).resolve() == WITHDRAWAL_DOC.resolve():
            _, content = _split_withdrawal_section(content)
        texts.append(content)
    return "\n".join(texts)


def _design_universe() -> set[str]:
    """设计文档里出现的正式 ID 集合（排除 `W-DECISION` 这类泛称）。"""
    ids: set[str] = set()
    for path in glob.glob(DESIGN_GLOB):
        text = Path(path).read_text(encoding="utf-8", errors="replace")
        ids.update(match.group(1) for match in ID_RE.finditer(text))
    return ids - GENERIC_IDS


def _withdrawal_table() -> dict[str, list[str]]:
    """解析 §8.1 撤回表：旧 ID -> 替代目标列表（`各 W-DECISION 条目` 展开为全部）。"""
    section, _ = _split_withdrawal_section(
        WITHDRAWAL_DOC.read_text(encoding="utf-8", errors="replace")
    )
    decision_ids = sorted(item for item in _design_universe() if item.startswith("W-DECISION-"))
    rows: dict[str, list[str]] = {}
    for line in section.splitlines():
        line = line.strip()
        if not line.startswith("| `"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) < 2:
            continue
        old = cells[0].strip("`").strip()
        if not ID_RE.fullmatch(old):
            continue
        targets = [m.group(1) for m in ID_RE.finditer(cells[1]) if m.group(1) not in GENERIC_IDS]
        if "各 W-DECISION" in cells[1]:
            targets.extend(decision_ids)
        assert targets, f"§8.1 撤回表没有给出替代目标：{old}"
        rows[old] = list(dict.fromkeys(target for target in targets if target != old))
    return rows


def _items_by_id(payload: dict) -> dict[str, dict]:
    return {item["id"]: item for item in payload["items"]}


def _withdrawn_ids(payload: dict) -> set[str]:
    return {item["id"] for item in payload["items"] if item.get("withdrawn")}


def _valid_items(payload: dict) -> list[dict]:
    return [item for item in payload["items"] if not item.get("withdrawn")]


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


def test_every_valid_id_traces_back_to_design_document() -> None:
    payload = _load_map()
    design = _design_text()
    outside = _design_text_outside_withdrawal()

    untraceable = sorted(
        item["id"] for item in _valid_items(payload) if not _id_pattern(item["id"]).search(design)
    )
    assert not untraceable, "有效 ID（未撤回）必须在设计文档里出现，查不到：" + str(untraceable)

    leaked = sorted(
        item_id for item_id in _withdrawn_ids(payload) if _id_pattern(item_id).search(outside)
    )
    assert not leaked, "撤回 ID 只允许出现在 §8.1 撤回表里，其余正文仍在引用：" + str(leaked)


def test_withdrawal_table_matches_map_bidirectionally() -> None:
    payload = _load_map()
    items = _items_by_id(payload)
    table = _withdrawal_table()
    assert table, "§8.1 撤回表必须给出撤回关系"

    withdrawn = _withdrawn_ids(payload)
    assert withdrawn == set(table), (
        "撤回集合与 §8.1 撤回表不一致："
        f"map 多出 {sorted(withdrawn - set(table))}，表内缺少 {sorted(set(table) - withdrawn)}"
    )

    reverse: dict[str, list[str]] = {}
    for old, targets in table.items():
        item = items[old]
        assert item["status"] == "UNRUN", f"撤回 ID 不继承旧证据，必须仍是 UNRUN：{old}"
        assert not item.get("bindings"), f"撤回 ID 不得保留旧绑定：{old}"
        assert item.get("superseded_by") == targets, (old, item.get("superseded_by"), targets)
        assert len(set(targets)) == len(targets), f"替代目标重复：{old} -> {targets}"
        for target in targets:
            assert target in items, f"替代目标不在 map：{target}（来自 {old}）"
            assert not items[target].get("withdrawn"), f"替代目标自身被撤回：{target}（来自 {old}）"
            assert old in (items[target].get("supersedes") or []), (
                f"{target} 缺少反指 supersedes: {old}"
            )
            assert _id_pattern(target).search(_design_text()), f"替代目标必须在设计文档里可溯源：{target}"
            reverse.setdefault(target, []).append(old)

    # 一对多必须被数据覆盖（W-TRACKER-RULING-REGRESSION 展开到 §17 与 §22 全部条目）；
    # 多对一则按「反向表 == 正向推导」逐目标核对，两种形态都不允许静默丢溯源。
    assert any(len(targets) > 1 for targets in table.values()), "撤回表必须能表达一对多替代"
    for target, olds in reverse.items():
        expected = sorted(old for old, targets in table.items() if target in targets)
        assert sorted(olds) == expected, (target, olds, expected)

    # 无链式替代、无自指：旧 ID 不得成为任何撤回行的替代目标。
    for old in table:
        assert old not in reverse, f"撤回 ID 不得作为替代目标（链式替代会丢掉溯源）：{old}"


def test_design_id_universe_matches_map() -> None:
    payload = _load_map()
    known = set(_items_by_id(payload))
    universe = _design_universe()

    missing = sorted(universe - known)
    assert not missing, "设计文档里有、acceptance-map 里没有的 ID：" + str(missing)

    orphans = sorted(item["id"] for item in _valid_items(payload) if item["id"] not in universe)
    assert not orphans, "acceptance-map 里有效但设计文档查不到的 ID：" + str(orphans)

    assert _withdrawn_ids(payload) <= universe, (
        "撤回 ID 也必须在设计文档（§8.1 撤回表）里出现："
        + str(sorted(_withdrawn_ids(payload) - universe))
    )


BINDING_KEYS = {"file", "case", "verified", "note"}
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _binding_errors(payload: dict) -> list[str]:
    """按 R11 绑定规则校验 `items[].bindings`，返回错误列表（空 = 通过）。

    - `bindings` 可缺省（等价空列表，历史状态合法），但一旦出现必须是列表；
    - 每项只允许 file/case/verified/note，file/case/verified 必填，`verified` 必须
      是布尔值；`verified:true` 只允许出现在 PASS 行，UNRUN/FAIL 行一律拒绝；
    - file 必须是仓库内真实存在的文件（相对仓库根，禁止 `..` 逃逸）；
    - case 为空表示「只精确到文件」；非空时必须是合法标识符且在文件里有 def/class
      定义——报告 §10 已提示 tests/ 可能被并行改动、case 名会漂移，静态校验把
      「登记了但文件里没有」变成红灯，doctor（collect-only）作为第二道闸门；
    - 顶层 `test_bindings` 只是汇总计数，必须与逐条数据一致。
    """
    errors: list[str] = []
    rows = total = verified = 0
    for item in payload["items"]:
        bindings = item.get("bindings", [])
        if not isinstance(bindings, list):
            errors.append(f"{item['id']}: bindings 必须是列表，实际 {type(bindings).__name__}")
            continue
        if bindings:
            rows += 1
        elif item["status"] != "UNRUN":
            errors.append(f"{item['id']}: 只有 UNRUN 允许空绑定，{item['status']} 行必须登记绑定")
        seen: set[tuple[str, str]] = set()
        for index, binding in enumerate(bindings):
            where = f"{item['id']}.bindings[{index}]"
            total += 1
            if not isinstance(binding, dict):
                errors.append(f"{where}: 必须是对象")
                continue
            unknown = sorted(set(binding) - BINDING_KEYS)
            if unknown:
                errors.append(f"{where}: 出现未知键 {unknown}，只允许 {sorted(BINDING_KEYS)}")
            missing = sorted({"file", "case", "verified"} - set(binding))
            if missing:
                errors.append(f"{where}: 缺少键 {missing}")
                continue
            is_verified = binding["verified"]
            if not isinstance(is_verified, bool):
                errors.append(f"{where}: verified 必须是布尔值，实际 {is_verified!r}")
                continue
            if is_verified:
                if item["status"] != "PASS":
                    errors.append(f"{where}: {item['status']} 行不允许 verified:true（本轮未执行）")
                verified += 1
            rel = binding["file"]
            if not isinstance(rel, str) or not rel.strip():
                errors.append(f"{where}: file 必须是非空字符串")
                continue
            if "::" in rel or "\\" in rel or rel.startswith("/"):
                errors.append(f"{where}: file 必须是相对仓库根的 POSIX 路径，实际 {rel!r}")
                continue
            if ".." in PurePosixPath(rel).parts:
                errors.append(f"{where}: file 不得用 .. 逃出仓库根，实际 {rel!r}")
                continue
            case = binding["case"]
            if not isinstance(case, str):
                errors.append(f"{where}: case 必须是字符串（文件级用空串）")
                continue
            key = (rel, case)
            if key in seen:
                errors.append(f"{where}: 同一行内重复绑定 {rel}::{case}")
            seen.add(key)
            path = (ROOT / rel).resolve()
            if ROOT.resolve() not in path.parents:
                errors.append(f"{where}: file 逃出了仓库根 {rel!r}")
                continue
            if not path.is_file():
                errors.append(f"{where}: file 不存在 {rel!r}")
                continue
            if not case:
                note = binding.get("note")
                if not isinstance(note, str) or not note.strip():
                    errors.append(f"{where}: 只精确到文件的绑定必须用 note 注明来源或行号")
                continue
            if not _IDENTIFIER.match(case):
                errors.append(f"{where}: case 不是合法标识符 {case!r}")
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            if not re.search(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+%s\s*[(:]" % re.escape(case), text):
                errors.append(f"{where}: 文件里找不到 def/class {case!r}，登记已漂移")

        if item["status"] == "PASS" and not any(
            isinstance(binding, dict) and binding.get("verified") is True for binding in bindings
        ):
            errors.append(f"{item['id']}: PASS 行至少要有一条 verified:true 绑定")

    summary_bindings = payload["test_bindings"]
    if not isinstance(summary_bindings, dict):
        errors.append(f"test_bindings 必须是汇总对象，实际 {type(summary_bindings).__name__}")
    elif summary_bindings.get("location") != "items[].bindings":
        errors.append(f"test_bindings.location 必须是 'items[].bindings'，实际 {summary_bindings.get('location')!r}")
    else:
        expected = {
            "rows": rows,
            "total": total,
            "verified": verified,
            "unverified": total - verified,
        }
        actual = {key: summary_bindings.get(key) for key in expected}
        if actual != expected:
            errors.append(f"test_bindings 汇总与逐条不一致：声明 {actual}，实际 {expected}")
    return errors


def test_unrun_rows_carry_only_unverified_bindings() -> None:
    payload = _load_map()
    errors = _binding_errors(payload)

    # 最低形态：UNRUN 行只能带候选绑定（verified:false）；PASS 行必须有已执行的绿灯绑定。
    assert not errors, "候选绑定不合法（" + str(len(errors)) + " 条）：\n" + "\n".join(errors[:12])
