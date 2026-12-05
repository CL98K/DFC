# JSON 业务值时间文本统一到 dfc-temporal-v1（task-152）

**结论**：`dfc/common/codec.py` 的 `datetime` 编码不再是旧「空格分隔 + 去尾零 + `+00:00`」形态，
改为**复用** task-140 在 `dfc/common/rowschema.py` 建好的唯一实现（`:691 temporal_datetime_text`），
因此 JSON/DCG 业务值与行值写出的时间文本逐字符一致：墙时 `YYYY-MM-DDTHH:MM:SS.ffffff`、
瞬时值归一到 UTC 并写 `Z`。`dfc/common/fieldtype.py:277 _datetime_value` 随之收敛。
读入面未收紧：库内既有旧写法仍按 `:721 check_stored_datetime_text` 原样返回。
`rowschema.py` 未改动。

## 1. 契约出处

| 出处 | 原文要点 |
| --- | --- |
| `docs/design/数织云DFC架构设计.md:5536`（C.4.3.1） | 日期时间固定 6 位微秒：无时区墙时 `YYYY-MM-DDTHH:mm:ss.ffffff`，不转换时区；瞬时值 UTC 且以 `Z` 结尾。 |
| `docs/design/接口契约.md:997` | `dfc-temporal-v1` 的 T 分隔与固定 6 位微秒；墙时与 UTC 瞬时语义不得因接受多种文本而混同。 |
| `docs/impl/文档与实现差异.md` §3.1 第 53 条 | JSON 业务值与行值的时间文本必须同形；本条即本卡范围。 |

## 2. 改动清单

### 2.1 源码（2 个文件）

| 位置 | 改动 |
| --- | --- |
| `dfc/common/codec.py:15-16` | 模块 docstring 的编码表：`datetime` 行改为 `YYYY-MM-DDTHH:MM:SS.ffffff`（墙时不平移）与「同上 + `Z`、先归一到 UTC」（瞬时值）。 |
| `dfc/common/codec.py:24-28` | 新增说明段：datetime/date 文本口径的唯一实现在 `rowschema.py`（`:716 _format_temporal` / `:691 temporal_datetime_text`），读路径宽松面在 `:721 check_stored_datetime_text`；本模块只决定语义归类。 |
| `dfc/common/codec.py:40` | 新增 `from dfc.common.rowschema import RowCodecError, temporal_datetime_text`。无循环导入：`rowschema` 只依赖 `dfc.common.jsonx`。 |
| `dfc/common/codec.py:52-63` | `_encode_datetime` 重写：`semantics = "wall" if value.tzinfo is None else "instant"`，直接返回 `temporal_datetime_text(value, semantics=semantics)`；`rowschema` 的 `RowCodecError` 转成本模块 `CodecError`，消息 `f"datetime 不能按 dfc-temporal-v1 写出：{exc.message}"`。 |
| `dfc/common/fieldtype.py:18` | 类型表 `datetime` 行同步为 codec 写出的 `dfc-temporal-v1` 形态。 |
| `dfc/common/fieldtype.py:277-293` | `_datetime_value` 保留原有宽松前置检查（长度 ≥19、第 10 位空格或 `T`、第 13/16 位冒号）与 `fromisoformat`；新增 `iso = text[:-1] + "+00:00" if text.endswith("Z") else text`（`:285`），末尾仍 `codec.encode_value(parsed)`（`:291`）——即字面量入参也只经由 codec 归一，避免第二套格式。 |

`_encode_time`（`dfc/common/codec.py:66`）未改：dfc-temporal-v1 只约束 date/datetime，`time` 没有对应口径（见 §4 未覆盖项）。

### 2.2 测试

| 文件 | 改动 |
| --- | --- |
| `tests/unit/test_temporal_json_values.py`（新增） | 19 项（含参数化：JSON 值/行值同形 4 例、旧文本读入 5 例）：钉 T 分隔 + 固定 6 位微秒、微秒补零（`.5`→`.500000`、`5µs`→`.000005`）、瞬时跨偏移归一到 UTC 并写 `Z`（含跨日 `2024-01-01 03:00+08:00`→`2023-12-31T19:00:00.000000Z`）、墙时不偏移、JSON 值文本与行值文本逐字符相等、`fieldtype` 文案与 codec 一致且对规范文本幂等、5 种旧文本读入原样返回、语义错配仍拒绝、codec 永不写出旧形态。 |
| `tests/unit/test_fieldtype.py:104-116` | 仅 `test_canonical_value_datetime_follows_platform_codec` 的 5 条断言期望值随新口径更新（`T` 分隔 + 6 位微秒 + 瞬时 `Z`），断言仍为逐字符相等，未放宽。 |

**范围偏离声明**：任务卡写范围列了 `codec.py`、`fieldtype.py`、新测试文件与报告；实际多改了
`tests/unit/test_fieldtype.py` 的一个用例期望。原因：该用例把旧「空格 + 去尾零 + `+00:00`」写成合同断言，
不更新它会把新合同判红。改动限于期望值、断言强度不变。共触及 1 个既有测试文件，未达到「>3 个测试文件需暂停」的门槛。
`dfc/common/rowschema.py`、`delta.sql`、`docs/design/**`、差异台账均未触碰。

## 3. 语义边界（实现即合同）

| 输入 | 写出文本 |
| --- | --- |
| `datetime(2024,2,29,1,2,3)`（naive，wall） | `2024-02-29T01:02:03.000000` |
| `datetime(2024,2,29,1,2,3,450000)`（naive） | `2024-02-29T01:02:03.450000` |
| `datetime(2024,2,29,1,2,3,450000, tz=+08:00)` | `2024-02-28T17:02:03.450000Z` |
| `datetime(2024,1,1,3,0, tz=+08:00)`（跨日） | `2023-12-31T19:00:00.000000Z` |
| `datetime(..., tz=timezone.utc)` | `…Z`（不写 `+00:00`） |
| `fieldtype` 字面量 `"2026-12-03 08:00:00.5"` | `2026-12-03T08:00:00.500000`（wall） |
| `fieldtype` 字面量 `"2026-12-03T08:00:00+08:00"` | `2026-12-03T00:00:00.000000Z` |

**读入边界不变**：`2024-02-29 01:02:03`、`…03.5`、`…03.450000Z`、`…03.450000+00:00`、
`2024-02-29 09:02:03.450000+08:00` 经 `check_stored_datetime_text` 原样返回；墙时文本当成瞬时值解析（或反之）
仍抛 `rowschema.noncanonical`。

## 4. 验证证据

```
$ python -m pytest tests/unit/test_temporal_v1.py tests/unit/test_fieldtype.py \
    tests/unit/test_canonical_decode.py tests/unit/test_builtin_types.py \
    tests/unit/test_connectors_block_codec.py tests/unit/test_expr_temporal.py \
    tests/unit/test_temporal_json_values.py tests/unit/test_rowschema.py
267 passed in 3.84s
```

不含 `test_rowschema.py` 的同一集合为 236 项（改前基线 217 项 + 新增 19 项），同样全绿；
`tests/unit/test_temporal_v1.py` 的 34 项在其中全绿。

- `tests/unit/test_temporal_v1.py` 34 项全绿（task-140 的车道未被回退）。
- 同集合去掉新文件时的基线为 217 项全绿（改前、改后各跑一次）；改后红 1 项即上表那条期望值，
  更新期望后与本文件 19 项合计 236 项全绿。
- `python -c "import ast; ast.parse(...)"` 对 `codec.py`、`fieldtype.py`、`test_temporal_json_values.py`、
  `test_fieldtype.py` 四个文件均通过。

**回归面说明**：未运行集成测试（任务约束）。顺带跑 `python -m pytest tests/unit -q` 时出现过
`tests/unit/test_fault_inject_scripts.py`（6 项）与 `tests/unit/test_node_winrm.py`（5 项）失败，
伴随子进程读取线程的 `UnicodeDecodeError: 'gbk' codec can't decode byte 0xae`；这两个文件单独运行均全绿，
且其中不含 `codec` / `encode_value` 依赖，判定为全量顺序下的既有环境噪声，与本改动无关。

### 未覆盖 / 风险

1. `dfc/services/model/model.py:1432-1442` 的 `_default_type_problem` 用 `codec.encode_value(parsed)`
   与用户字面量比较（`text != canonical and text.replace("T", " ") != canonical`）。codec 收紧后，
   模型里以旧空格写法写的 datetime 默认值重校验时会被判「须按规范日期时间写法」。属写路径收紧的预期后果，
   但**不在本卡写范围，未改**，需下游卡片决定是否放宽该比较或迁移默认值。
2. `dfc/services/resource/dictionary.py:468-487` 自带 `DATETIME_RE`/`TIMESTAMPTZ_RE`（timestamptz 走
   `isoformat()` + `replace("Z")`，微秒不补足 6 位），仍是第二份口径，本次未合并。
3. `dfc/common/codec.py:66 _encode_time` 未统一：dfc-temporal-v1 不涵盖 `time`。
4. `_encode_datetime` 只捕获 `RowCodecError`；`tzinfo.utcoffset()` 返回 `None` 的病态 tzinfo 会抛原生
   `ValueError`，不在本次处理范围。
