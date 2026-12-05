# XLSX 首版数据单元格仅文本（task-142）

**结论**：`POST /resources/from-file` 无显式 schema 路径已收紧为「数据单元格必须是显式文本」。
`dictionary._text_cell` 现在只接受 `str`，原生 `int` / `float` / `bool` / `datetime` /
`date` / `time` / `timedelta` 一律 `cell_type_unsupported`（422，不回显原值）。
空单元格（`None`）仍是空串、`~null` / `~missing` 语义不变；有显式 schema 的 draft/import
路径未受影响。

## 依据（契约）

`docs/design/接口契约.md:1703`：

> 文件没有可信目标schema时默认按字符串保留解码后的原始文本，包括前导零、空白、长整数、
> 日期样文本和字面公式样文本……**首版XLSX数据要求显式文本单元格；原生数值/日期等要求
> 用户转为规范文本后重试，不能猜测其已丢失的精度**……需要typed列时使用显式schema创建加
> draft/import。

同章 `docs/design/接口契约.md:1696` 的「原生数值仅在目标整数/布尔可精确无损验证时接受」
限定的是**有显式 schema**的解码；from-file 没有可信 schema，因此不做类型判断。

## 改动清单（仅 `dfc/services/resource/dictionary.py`）

| 位置 | 改动 |
| --- | --- |
| `dfc/services/resource/dictionary.py:1353` `_text_cell` | 重写：`None → ("value","")`；非 `str` 抛 `_CellNotText`；`str` 走 `tabular.decode_cell({"type":"string","nullable":True}, raw)`。删掉原来的 `bool → "true"/"false"`、`int → str(int)`、超 `JSON_SAFE_INT` 判断三支 |
| `dfc/services/resource/dictionary.py:1286` 上方 | 删除常量 `_NON_TEXT_CELL_TYPES = (float, dt.date, dt.datetime, dt.time, dt.timedelta)` 及其注释（唯一使用点即 `_text_cell`；`dt` 在同文件 282/464/472/480/486 行仍使用，import 未失效） |
| `dfc/services/resource/dictionary.py:1571` | from-file 422 文案改为「文件里存在非文本单元格（原生数值、布尔或日期）：请把这些列改成规范文本后重试」（旧文案只举「原生小数/日期」，与收紧后的口径不符） |

未改 `_decode_cells`、`_schema_for`、`_verr`、`tabular.py` 任何代码；未改 `docs/design/**`、
未改台账、未执行 git 写操作。

## 行为口径

| 输入单元格（from-file，无显式 schema） | 结果 |
| --- | --- |
| `"00123"`、`"9007199254740993"`、`"3.14159265358979323846"` | 原样保留（不经 float / 安全整数判断） |
| `"true"`、`"2024-01-31"`、`"=SUM(A1:A2)"`、`" 空白两侧保留 "` | 原样保留（都是文本，不做类型推断） |
| `""` / `None`（空单元格） | `("value","")`，**不隐式转 NULL** |
| `"~null"` / `"~missing"` / `"~text:..."` | 仍按 codec 语义：null / missing / 剥一次前缀 |
| `42`、`0`、`-7`、`2**63-1`、`9007199254740993` | 422 `cell_type_unsupported`（原行为会 `str()` 成文本） |
| `1.5`、`0.0` | 422 `cell_type_unsupported`（与改动前一致） |
| `True` / `False` | 422 `cell_type_unsupported`（原行为会转 `"true"/"false"`） |
| `datetime` / `date` / `time` / `timedelta` | 422 `cell_type_unsupported`（与改动前一致） |

错误定位沿用既有 `_verr` 白名单键：`{"rule":"cell_type_unsupported","row_index":<数据行 1 基>,"field_id":"cN"}`；
`_CellNotText` 文案形如「第 7 行 c3 列不是文本单元格：int」，只有坐标和 `type(raw).__name__`，
**不含单元格原值**（异常本身也不外露，只被 `except _CellNotText` 吃掉）。

### 下游影响

- 失败单元格不落 `cells`，但该行其余文本单元格保留、行数不缺；缺列由现有行校验统一报 422
  （`default.present=False`）。因此「表格里有一列是数值」→ 客户看到的是「非文本单元格」+ 行校验
  两条线索，可直接定位到列坐标。
- `Excel 里的真公式单元格不是文本`：`parse_xlsx` 用 `data_only=True` 读缓存值，无缓存值时是
  `None`（→ 空串），有缓存值时是原生数值（→ 被拒绝）。这是既有 `tabular.parse_xlsx` 行为，
  本次未改动；契约要求的「字面公式样文本」需客户在 Excel 里以文本录入（前置单引号）。
- 显式 schema 路径（`_file_rows` → `tabular.decode_cell(fields[field_id], raw_cell)`）不经
  `_text_cell`，`int64` 收 `42`、`bool` 收 `True`、`float` 仍拒绝，均未变。

## 验证

新测试：`tests/unit/test_dictionary_text_cells.py`（33 例，覆盖上面每一行口径 + 真 XLSX 往返 +
显式 schema 对照）。命令与结果：

```bash
# 本地 python（无 venv），PYTHONIOENCODING=utf-8
python -m pytest tests/unit/test_dictionary_text_cells.py -v
# 33 passed in 2.67s

python -m pytest tests/unit -k "dictionary or tabular or resource"
# 200 passed, 3681 deselected in 7.30s
```

对 `dfc/services/resource/dictionary.py` 与测试文件均做了 `ast.parse` 自检（通过）。
`tests/integration/test_resource_from_file.py:349-358` 的原生小数用例（`1.5 → 422 +
cell_type_unsupported`）断言不受影响，但**未运行**（任务约束不跑全量集成，需 PostgreSQL 夹具）。

## 未验证 / 风险 / 回滚

- 未跑集成：from-file 的 HTTP 端到端 422 信封（`errors` / `truncated` 形状）未实际验证，
  仅按代码路径与既有 `_file_error` 推断未变。
- 兼容性：原先「XLSX 里整数列可静默导入」的客户会开始收到 422 —— 这是契约 §9.10.2 要求的行为，
  属于预期收紧；报错文案已指路「改成规范文本」。
- 回滚：`dictionary.py` 三处改动互相独立且局部，恢复 `_text_cell` 旧三支与 `_NON_TEXT_CELL_TYPES`
  常量、还原 1571 行文案即可；测试文件可整体删除。
