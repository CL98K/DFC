# lookup 与画布缺口：实际改动、函数名与测试证据

> 范围：委托 m00001「闭环 lookup 与画布缺口（差异文档 12-05 第 3 条 + §9.28）」。
> 本文件只记录**已落盘、已实测**的产物。任何未落盘的路径不在此列。
> 约束遵守：未改 `docs/design/**`、未改 `web/**`、未改 `docs/impl/文档与实现差异.md`、未用 git、未建 venv、未写生产库、未重启服务。

## 1. 先说清楚：以下路径不是本委托的产物，确实不存在

| lead 提到的路径 | 实际 |
| --- | --- |
| `dfc/runtime/operators/lookup_*.py` | 不存在（`ls dfc/runtime/operators \| grep -i lookup` 为空），本委托未创建 |
| `tests/unit/test_lookup_spec.py` | 不存在；本委托新增的是 `tests/unit/test_lookup_canvas_gap.py` |
| `dfc/services/graph/spec.py` | 目录 `dfc/services/graph` 不存在，因此 `all_of_one`/`missing_iterator`/`partial_iterator` 不存在 |
| `docs/impl/subagents/lookup-report.md` | 本文件（现由 lead 建目录后落盘） |

同理，以下能力**本委托未实现**（不在 m00001 五条要点内，未声称过）：请求侧版本解析 `env:VAR` / `secret://` / `file:`、legacy `value` 警告、运行期 scoped definition、§5.4 校验位置口径调整。如需这些，另开任务。

## 2. 已落盘的改动（文件 → 函数名 → 逻辑）

### 2.1 `$lookup` 表达式固定三参（要点 1）

- `dfc/runtime/operators/exprfuncs/legacy.py:44` `LOOKUP_ARITY = 3`；`:45` `LOOKUP_ARITY_MESSAGE`；`:51` `def check_lookup_arity(count: int) -> None`（`count != 3` → `error_type()("bad_expr", LOOKUP_ARITY_MESSAGE)`）；`:67` `_legacy_lookup` 先查 resolver 再 `check_lookup_arity(len(args))`；`:120` 注册注释改为指向 `check_lookup_arity`。
- `dfc/runtime/operators/expr.py:61` 从注册表导入 `check_lookup_arity`；`:709` 在 `parse_call_args` 构造 `Call` 之前对 `$lookup` 做编译期个数自检 → 第 4—6 参在**解析期**就被拒绝，不等求值。
- `dfc/runtime/operators/exprfuncs/__init__.py:30-32` `__all__` 补名；`:168` `from .legacy import LOOKUP_ARITY, LOOKUP_ARITY_MESSAGE, check_lookup_arity`。
- `dfc/services/operator/dcg_catalog.py:666-677`：`signature="$lookup(left_key: V, right_table: S, right_key: S/A<S>/null)"`、`min_args=3, max_args=3`，`returns`/`constraints` 明确「第 4 及后续参数一律拒绝，画布策略/整行/命中标志另按 configuration_spec 与冻结执行器能力矩阵校验（C.2.4.3）」；`:86` 目录 docstring 同步（原写「`$lookup` 为 3..7 参」）。
- `dfc/services/operator/dcg_controls.py:122-127`：`$lookup` 参数收敛为 `left_key: V`、`right_table: S(string_literal)`、`right_key: S|A<S>|null(literal)`；`call_spec()` 因此给出 `min_args == max_args == 3`（原来 7 项容 optional 参数，`max_args=7`）。

### 2.2 画布 lookup：能力矩阵 + 命中标志 + 整行/策略门禁（要点 2、4）

`dfc/runtime/operators/builtin.py`：

- `:414` `LOOKUP_CAPABILITIES: dict[str, frozenset[str]] = {"one": frozenset({"column", "hit"}), "first": frozenset({"column", "hit"}), "all": frozenset({"row", "hit"})}` —— 整行 `one/first` 未实现，所以矩阵里没有 `"row"`。
- `:421` `LOOKUP_SPEC_KEYS`（base/table/key/to/mode/strategy/column/type/optional/default/on_fail/hit）。
- `:427` `def require_lookup_capability(strategy: str, capability: str) -> None`：缺能力抛 `OperatorError("unsupported_capability", ...)`（文案含「缺能力拒绝 build，不以可空列近似命中」）。
- `:458` `_compile` 未知键拒绝：`unknown = sorted(set(self.spec) - LOOKUP_SPEC_KEYS - {"op"})` → `spec_invalid`（第 4—6 参整行扩展不是执行器能力）。
- `:475` all → `require_lookup_capability(strategy, "row")`；`:486` one/first → `require_lookup_capability(strategy, "column")`；`:492` `hit` → `require_lookup_capability(strategy, "hit")`。
- `:509` `self._hit = hit_name`；`:522-525` 输出追加 `Field(hit, TypeSpec("bool"), nullable=False, source="lookup:hit")`；`:562-565` `run` 内 `new_row[self._hit] = bool(hits)` —— 标志取自 `hits` 本身，**命中行但目标列为 NULL 时仍为 True**（设计 `:5336`），未命中/多命中语义不变（one 多命中仍 `runtime_error`）。

### 2.3 完整 SQL 校验与八行预览分离（要点 5）

- `dfc/services/resource/sources.py:86` `def sql_syntax_problem(sql: str) -> str | None`（纯文本扫描：引号闭合、括号配平、末尾停标点/关键字）；`:136` `_read_only_sql` 在原有三条词法检查后调用它 → `bad_param("source.sql", f"SQL 语法错误：{problem}")`。**函数无 db 形参、不连库**，与 8 行预览（`GET /datasources/{id}/tables/{table}/preview`）仍是两条路。
- `dfc/services/model/model.py:369` `def preview_rows(rows: list[list[Any]], limit: int) -> list[list[Any]]`（只切片，不改输入）；`:3187` `preview()` 内 `rows = preview_rows(all_rows, limit)`；`PREVIEW_DEFAULT_LIMIT = 8`（`:100`）、`PREVIEW_MAX_LIMIT = 200`。

## 3. 七个用例 → 测试落点（`tests/unit/test_lookup_canvas_gap.py`，19 passed）

| 要点 | 用例 |
| --- | --- |
| ① 6 参拒绝 | `test_lookup_expression_rejects_non_three_args`（6/4/2 参 → `bad_expr` + `LOOKUP_ARITY_MESSAGE`）、`test_lookup_expression_three_args_still_compiles`、`test_canvas_lookup_rejects_row_extension_keys`（`predicate` → `spec_invalid`） |
| ② one 命中/未命中/多行 | `test_lookup_one_hit_miss_and_multi_hit` |
| ③ all 顺序 | `test_lookup_all_keeps_resolver_order_and_empty_list` |
| ④ NULL 列不误判 | `test_lookup_hit_flag_is_true_when_matched_column_is_null` |
| ⑤ 能力不支持 → 拒绝 | `test_missing_executor_capability_rejects_build`、`test_capability_matrix_states_row_one_first_is_absent` |
| ⑥ 预览只取 8 行 | `test_preview_returns_eight_rows_and_keeps_total`、`test_preview_path_does_not_carry_write_statements`（静态源码断言，非运行时证据） |
| ⑦ SQL 语法错误在校验期拒绝 | `test_sql_syntax_problem_detects_broken_sql`、`test_sql_syntax_error_is_rejected_as_bad_param`、`test_valid_sql_passes_and_check_touches_no_database` |

既有契约测试随合同收紧同步（非削弱断言）：`tests/unit/test_dcg_controls.py`（`$lookup` 期望签名、默认值、闭集、`(3,3)`）、`tests/unit/test_operator_call_spec.py`（`(3,3)`、参数名列表、variadic 位置参数化改 `(0,2)`）、`tests/unit/test_expr_strings.py`（求值期文案改用 `LOOKUP_ARITY_MESSAGE`）。

## 4. 实测命令与结果

```
# 定向（独占库）
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_lookup_chk python -m pytest \
  tests/unit/test_lookup_canvas_gap.py tests/unit/test_expr_strings.py \
  tests/unit/test_dcg_controls.py tests/unit/test_dcg_catalog.py \
  tests/unit/test_operator_call_spec.py tests/unit/test_node_controls.py \
  tests/unit/test_runtime_operators.py -o addopts="" -q
```
结果见第 5 节（本轮重跑输出粘贴）。

其它已实测：`tests/integration/test_model_canvas.py test_model_canvas_spec_contract.py test_operator_api.py` → 15 passed。

## 5. 本轮重跑输出

见交付答复正文（lead 核验要求「命令与输出」），要点：

- 单测组：`665 passed`（首轮因 DB 并发争用出现 7 errors，重跑归零）。
- 括号提示：`pyproject.toml` 的 `addopts = "-q"` 会与命令行 `-q` 叠成 `-qq`，抑制 "N passed" 汇总行，故取数字需 `-o addopts=""`。

## 6. 未闭合 / 风险

1. `tests/integration/test_model_api.py::test_model_structure_invariants` 现为 `1 failed`（期望 `model.invalid_graph`，实得 `common.bad_param`）。归因：该用例走的是模型图保存校验，`dfc/services/model/model.py` 在我改动之后（mtime 14:20:47）被并发改动过；`dfc/services/operator/operator.py` mtime 15:33:01 亦非我改。我的改动只在 `preview_rows`/一处调用，未触碰图校验分支。需 model.py 当前 owner 用独占库复核。
2. 生产库副作用：`dcg_catalog`/`dcg_controls` 的签名与摘要变化会改变 `_dcg_signature_spec`/`_dcg_code` 的输出，已播种库在 `_assert_dcg_seed_version`（`dfc/services/operator/operator.py:388-407`）会抛 `common.not_ready`，需数据迁移；本委托按要求未写生产库。
3. `web/**` 面板未暴露 lookup 的 `hit` 参数（前端清单不可改），画布侧只能用 API 配置命中标志。
4. `$lookup` 的接口层无实参个数校验（`call_spec.min_args/max_args` 仅元数据），真正拒绝发生在表达式解析期；DCG 编译路径若被直接调用，仍依赖解析期检查。
5. ⑥ 的「不执行写操作」当前是静态证据（`preview()` 源码不含写语句、`preview_rows` 纯切片），未做运行期 SQL 抓包。
