# `$sum` 不可加元素类型失败（task-141）

日期：2026-12-05；范围：`dfc/runtime/operators/exprfuncs/numbers.py`、`tests/unit/test_expr_numbers.py`（本报告）。
未改：`dfc/services/operator/dcg_catalog.py`（目录原文即合同）、`dfc/runtime/operators/expr.py`、`builtin.py`、`docs/design/**`、差异台账、其它模块。

## 1. 结论

`$sum` 遇到不可加元素不再回 `U`，而是抛 `ExprError(kind="type_error")` 并带元素类型名；四条例外语义原样保留：

| 输入 | 结果 |
| --- | --- |
| `[]` / `()` | `0` |
| 输入 `U` | `U`（`undefined_policy="propagate"` 在注册表层先短路） |
| 数组内 `U` | 跳过，只累加其余元素 |
| 数值标量 | 提升为单元素数组后求和 |
| 对象 / `None` / 布尔 / 字符串 | `ExprError("type_error", "$sum 的元素不可加：<type>")` |
| 各自是数但彼此不可加（`Decimal` + `float`） | 同上，消息给两侧类型名 |

## 2. 实现（`numbers.py:528-548`）

- `if not _is_number(item)`：`dict`/`None`/`bool`/`str` 全部走类型错误；`_is_number` 本来就排除 `bool`，与目录 `:1120`「对象及不可加元素抛 `TypeError`」一致。
- 累加仍左折叠；`except TypeError` 不再 `return undefined()`，改为同样抛 `type_error`，覆盖 `Decimal` 与 `float` 混加的 Python 侧 `TypeError`。
- 错误用现有表达式错误类：`from . import ... error_type`（延迟回落 `ExprError`），`ExprError` 继承 `ValueError`、带 `kind`/`message`，与 `expr.py`/`exprfuncs` 现有抛错方式一致。
- 注册说明同步：`$sum` 的 `doc` 由「不可加元素 → U」改为「→ 类型错误」。
- `:4802` 的类型失败是**安全错误提示**：不再落入 `expr` 算子的 `UNDEFINED → optional/default` 分支。

`kind` 选 `type_error` 而不是新增 Python `TypeError` 的理由：表达式链路只捕获 `ExprError`（`builtin.py:230/259/292/305/611/634`）并转成 `OperatorError`，裸 `TypeError` 会绕过该转换；`type_error` 正是 `OperatorError` 既有的类型失败 kind（`builtin.py:199/241/272/334` 等），落到 runner 的 `fail_kind` 即为类型失败。

## 3. 上层不吞异常核对

- `Expression.eval`（`expr.py:804`）与各 AST `eval` 没有 `try/except`，异常原样上抛。
- `builtin.py` 的 6 处 `except ExprError` 全部 `raise OperatorError(exc.kind, ...)`，kind 透传，不转 `U`。
- `dfc/services/lineage/writer.py:223` 的 `except ExprError` 只用于静态解析 `Expression(source)`，不执行求值。
- `dfc/runtime/operators/exprfuncs` 内仅 `collections.py:97` 有 `except Exception`，属比较器回调，与 `$sum` 无关。
- 结论：无「吞成 U」的调用边界，无需越出写范围修改。

## 4. 测试（`tests/unit/test_expr_numbers.py`）

- 旧断言移除：`[[1,"a"]] → U`、`[{"a":1}] → U`、`[None] → U`（`:145-147` 旧语义）。
- 保留并补充：空数组 `0`、数组内 `U` 跳过、全 `U` 数组 `0`、输入 `U → U`、标量 `5`/`1.5`、元组提升。
- 新增 `test_sum_rejects_non_addable_elements`（8 个参数）：对象标量/数组内对象、`None` 标量/数组内 `None`、布尔标量/数组内布尔、字符串标量/数组内字符串；断言 `kind == "type_error"` 且消息含类型名。
- 新增 `test_sum_keeps_decimal_float_mixture_a_type_error`：`Decimal("1.5") + 2.5` 按类型失败。

实测（本地 python，`PYTHONIOENCODING=utf-8`）：

```bash
python -m pytest tests/unit/test_expr_numbers.py -q
# 136 passed（基线 128 passed）

python -m pytest tests/unit/test_expr_collections.py tests/unit/test_expr_grammar.py \
  tests/unit/test_expr_strings.py -q
# 302 passed

python -c "import ast,io; ..."   # 两文件 ast.parse 自检 → ast ok
```

未跑全量集成；未验证真实数组列（表达式文法与 `PLATFORM_TYPES` 仍无 `A<N>`，`test_aggregates_need_programmatic_arrays` 记录的边界不变）。

## 5. 风险与回滚

- 行为变更点：`$sum` 的不可加输入从 `U` 变显式失败；依赖「`$sum` 坏元素静默为 U」的调用方（仓库内未搜到其它 `$sum` 使用）会开始报 `type_error`。
- `Decimal`+`float` 由「静默 U」改为类型失败，是本次唯一超出目录字面列举的组合，逻辑归属「不可加元素」。
- 回滚：还原 `numbers.py:528-548` 与测试新增块即可，无 schema/接口变化。
