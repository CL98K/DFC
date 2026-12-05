# 内置算子「声明类型」做实（task-123）

> 口径来源：`docs/design/接口契约.md:996-997`、`docs/design/数织云DFC架构设计.md:5492-5501`（C.4.1）、`:5536`（C.4.3.1）、`:1333`（资源合同）、`:5109`（`$sum` 语义）；缺口登记：`docs/impl/文档与实现差异.md` §3.1 第 10/11/12 条。设计文档与差异台账均未改动。

## 结论摘要

- **能做实的都做实了**：裸 `decimal`/`string` 在算子声明写路径与试算入口被真正拒绝（含 `list<…>`/`object<…>` 嵌套）；`dfc-temporal-v1` 读入端接受 T 分隔、6 位微秒与 `Z`，并按墙时/瞬时归一；模型兼容判定不再把 `any` 当通配符。
- **不能实做的说明理由**：写出端的「T 分隔 + 固定 6 位 + `Z`」没有静默切换（会改动已落库文本与 27 处既有断言，属版本迁移决策）；`$sum` 的 U vs TypeError、`min_max` 无实现、构建路径是否拒裸声明，均列为待裁决，未用改断言的方式凑绿。
- **任务卡行号已全部失效**：`dfc/runtime/operators/builtin.py` 现 971 行、只剩 13 个结构化图算子；`cast_temporal_formats`/`to_timestamp`/`json_path`/`to_lower`/`min_max` 全仓零命中。落地位置按语义重新定位（见 §0）。
- **测试**：新增 `tests/unit/test_builtin_types.py` 21 条全绿；`tests/unit -k "builtin or operator"` **295 passed**；全量 `tests/unit` **3513 passed, 3 skipped**（改动前基线 3430 passed, 3 skipped）。未跑集成（用户明确不跑）。

## 0. 旧任务口径 → 现树真实位置

| 旧任务卡引用 | 现状（本次已核实） |
| --- | --- |
| `builtin.py:719/767/919/944-946/972` | `builtin.py` 共 971 行，只有 `direct/const/expr/lookup/filter/expand/aggregate/router/select/rename/cast/union/clean` 13 个图算子；标量函数在 `dfc/runtime/operators/exprfuncs/`（`numbers.py`/`strings.py`/`temporal.py`…） |
| `builtin.py:1442/1448/1578/1598/1622/1633/1656` | 越界；算子声明与试算校验在 `dfc/services/operator/operator.py` |
| `cast_temporal_formats`、`to_timestamp` | 全仓零命中（`to_timestamp` 只剩 `dfc/worker/stage_admission.py` 的 SQL）。时序口径现在两处：`dfc/common/fieldtype.py`（声明侧读值）、`dfc/common/rowschema.py`（资源 codec，`TEMPORAL_CODEC = "dfc-temporal-v1"`） |
| `sum/avg/min/max` 对非 int64 拒绝、`min_max` 保持原形态 | `min_max` 全仓零命中；`$sum`/`$average`/`$min`/`$max` 在 `dfc/runtime/operators/exprfuncs/numbers.py:528/546/727/736`，语义是 DCG 的 U 传播（`tests/unit/test_expr_numbers.py:139-148` 断言 `$sum([None])` 为 U），不是 int64 强制点 |
| `to_lower/to_upper/length/trim/replace/json_path` 裸声明 `decimal`/`string` | `FunctionSpec` 只有 `name/min_args/max_args/call/undefined_policy/doc/deterministic`，**没有静态声明类型**；这些函数在 DCG 侧是 `$lowercase`/`$uppercase`/`$length`… 身份，参数值域写的是 S/A/N 等 DCG 值域，不是平台字段类型 |
| 台账第 12 条证据 `fieldtype.py:136` | 该行现为 `_positive_int` 附近；裸写法放行在 `parse_type`（`fieldtype.py:174-196` 注释「`decimal` 不带括号 = 不限精度」） |
| 台账第 10 条证据 `operator.py:681` | 现落在 `_parse_options` docstring 内，声明表早已重构 |

映射到现行台账（`docs/impl/文档与实现差异.md` §3.1）三条：第 12 条裸类型、第 11 条 `dfc-temporal-v1` 两处口径、第 10 条 `any`/`json`/`int64` 不可试算。

## 1. 第 12 条：裸 `decimal`/`string`

**设计口径原文**

- `docs/design/接口契约.md:996`：「type 只认……`decimal(p,s)`、`string(n)`……；`decimal`/`string` 的 n 必须是正整数，p、s 必须是合法的显式精度与小数位。」
- `docs/design/接口契约.md:997`（2026-12-03 补充）：「**新写及新引用版本的 `decimal(p,s)`/`string(n)` 不接受裸 `decimal`/`string`**；试算、参数/options、构建和实际执行同样检查范围/精度/长度，不能只在写声明时校验。」同段：「旧非法声明原样保全，但不因此获准用于新试算/发布/构建；缺合法适配的新引用必须明确失败，后续生成合规新版本（不迁移或回填旧版本，也不补猜测的长度或精度）。」
- `docs/design/数织云DFC架构设计.md:5492-5501`（C.4.1）七种平台类型的表格只有 `decimal(p,s)`/`string(n)` 两种写法，没有裸类型行。

**改法（读法不动，严格化只落在写路径 + 试算入口）**

- `dfc/common/fieldtype.py:80-105` 新增 `explicit_size_problem(desc) -> str | None`：裸 decimal → 「不接受裸 decimal，必须写成 decimal(精度,小数位)」，裸 string → 「不接受裸 string，必须写成 string(长度)」，并递归 `element`（前缀「元素类型」）与 `members`（前缀「成员 x 的类型」）。docstring 写明：`parse_type` 仍认旧写法，因为**读路径必须原样认得旧声明**（迁移/回填被 :997 明确禁止）。
- `dfc/services/operator/operator.py:756-762`：`_parse_schema` 在 `fieldtype.parse_type` 通过后立刻用 `explicit_size_problem` 判 400 `common.bad_param`。该函数是 create/update/test 三个写路径的公共入口，所以「试算客户端提交的声明同样被拦」自动成立。
- `dfc/services/operator/operator.py:2018-2040` 新增 `_sized_declaration_problem(schema, side)`，并在 `_run_checks` 第一关 `:2075-2079` 对入参、出参、`expected_scalar_schema` 三处调用：旧版本存量裸声明在新试算时明确失败，文案要求「旧声明原样保全，但不获准用于新试算，请生成带显式长度/精度的新版本」。

**为什么收紧而不是把 `parse_type` 改成全局拒绝**：`:997` 的射程是「新写及新引用版本」，同时要求「旧非法声明原样保全」。既有 6 个以上用例依赖裸写法读入（`tests/unit/test_canonical_decode.py:31-44`、`tests/unit/test_runtime_operators.py:34,36`、`tests/unit/test_compiler_operator_ref.py:109` 明写「历史版本行里 `type:"any"`……构建是读路径」）；资源层 `docs/design/数织云DFC架构设计.md:1333` 还允许 `{kind:"string",max_length:null}`。全局改读法会同时打穿读容忍和资源层，收益只是让断言变红，故选收紧而非改写。

**证据 / 测试**：`tests/unit/test_builtin_types.py:41-90`（读容忍、裸写法拒绝理由、嵌套、`_parse_schema` 四种裸写法 400、显式声明正例）、`:92-168`（试算门禁反例与正例）。`tests/unit/test_fieldtype.py` 57 条仍全绿。

## 2. 第 11 条：`dfc-temporal-v1` 两处口径不一致

**设计口径原文**

- `docs/design/接口契约.md:997`：「`dfc-temporal-v1` 按 C.4.3.1 的「`T` 分隔及固定 6 位微秒」进行校验和规范化（墙上时间与 UTC 瞬时语义不能因接受多种文本而混同）。」
- `docs/design/数织云DFC架构设计.md:5536`（C.4.3.1）：「date 使用 `YYYY-MM-DD`；datetime 固定 6 位微秒：无时区墙时 `YYYY-MM-DDTHH:mm:ss.ffffff`（不转换时区），瞬时值使用 UTC `YYYY-MM-DDTHH:mm:ss.ffffffZ`。」

**改前现状**：声明侧 `fieldtype._datetime_value` 接受 `text[10] in (" ", "T")`，而资源 codec `dfc/common/rowschema.py:649-652` 的 `_DATETIME_RE` 只认空格分隔、且 offset 正则不含 `Z` → 声明校验通过、codec 拒绝，正是台账说的「写入后回读失败」。

**改法**：`_DATETIME_RE` 改为 `[T ]` 分隔、`offset` 允许 `Z`（`rowschema.py:649-652`）；`temporal_datetime_text` 字符串分支在 `fromisoformat` 前把尾部 `Z` 归一成 `+00:00`（`rowschema.py:686-689`）。语义没有混同：带偏移/`Z` 仍只走瞬时语义（归一到 UTC `+00:00`），墙时值带时区仍然拒绝（`RowCodecError`「不能带时区偏移」）。

**没做实的一半（如实列为待裁决）**：写出端 `_format_wall` 仍是 `%Y-%m-%d %H:%M:%S` + 去尾零小数、瞬时值后缀 `+00:00`（`rowschema.py:695-698`），与 C.4.3.1 的「T 分隔 + 固定 6 位 + `Z`」不一致。这一半不能静默改：`tests/unit` 有 27 处对 `00:00:00`/空格分隔的时间文本断言，且已落库行是空格/去尾零写法；按 :997 的「旧行原样保全」应先有显式版本迁移口径。本卡只统一**读入端**（codec 接受两套写法并归一），写出端维持现状。

**证据 / 测试**：`tests/unit/test_builtin_types.py:171-214`（T+6 位往返、`Z` 瞬时归一、历史空格/`+08:00` 继续可读、墙时带 Z 拒绝、7 位/`.Z`/缺秒/偏移缺冒号四类畸形拒绝）。

## 3. 第 10 条：`any`/`json`/`int64` 不再「说了不算」

**设计口径原文**：`docs/design/接口契约.md:996` 的闭集里没有 `any`、没有 `json`、也没有 DCG 底层的 `int64/float64/str`；`:997` 末段：「builtin/user 身份不构成类型检查的豁免；DCG 函数底层宽泛值域由其冻结函数合同与显式平台边界适配校验，**不将 any/json/int64 直接当平台字段声明**。」「旧非法声明原样保全，但不因此获准用于新试算/发布/构建。」

**现状核实（与台账描述不同，已如实记录）**

- 9 个原语的 `_primitive_spec` 与 64 个 DCG 算子的 `_dcg_schemas()` 现在都返回 `{"fields": []}`（`dfc/services/operator/operator.py:186-195`、`:174-176`）——即「显式且通过结构校验的空字段声明」，不含 `any`/`json`/`int64`；DCG 的 `returns` 是 `"S 或 U；单值"` 这类值域字符串，不是字段类型。所以台账说的「内置算子声明仍含 any/json/int64」**在当前树不可复现**，`operator.py:681` 也已不是声明表。这一条已在 `test_builtin_and_dcg_declarations_stay_in_trial_closed_set` 下做成防回归断言。
- 真正「声明了但没强制」的位置在模型兼容判定：`_base_type` 认不出就返回 `"any"`，`_types_compatible` 原实现「任一侧是 any 就兼容」，于是缺 type、旧写法、任意类名、显式 any 都能白拿一次通过（`dfc/services/model/model.py:1315-1327`）。

**改法**：`_types_compatible` 的 `any` 分支改为 `return False`（`:1315-1327`），docstring 引 :996/:997 说明「说不清按未声明处理」；新增 `_undeclared(text)`（`:1332-1334`）；参数绑定（`:2636-2648`）与连边（`:2731-2741`）在 `_types_compatible` 之前先分流出可执行文案：「不是平台类型（契约 :996 的闭集里没有 any），请改成显式类型」／「没有可用的类型声明……请补成显式类型」，而不是笼统的「类型不兼容」。`int → float` 单向兼容、`float → int` 不兼容保持不变。

**为什么不做「显式白名单」**：台账的最小实现给了「收成可试算闭集（或冻结字段类型并给等价适配）」两个选项，当前声明已经是冻结的空字段（等价适配），不需要额外白名单；把 `any` 从兼容判定里拿掉才是这条缺口的实质。

**证据 / 测试**：`tests/unit/test_builtin_types.py:217-244`（`any` 两侧均 False、未知类型 False、`int→float` True、`float→int` False、`_undeclared` 判定；内置/DCG 声明不含禁用类型名）。

## 4. 顺带修正的既有夹具（未改任何断言）

`tests/unit/test_protobuf_input_rejected.py:175-176`、`:208-209` 的算子 spec 夹具 `"type": "string"` → `"string(64)"`。这两条用例在算子查表阶段就结束（`_run_checks` 被 monkeypatch），但夹具本身走 `_parse_schema`，属于 :997 定义的「新写声明」，必须带长度。断言（422 `operator.unsupported_input` / 404 `operator.not_found`）一条未动。

## 5. 测试（真跑输出）

环境：`export DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=. DFC_TEST_DB=dfc_test_t123b`，PATH 上的本地 Python 3.13，无 venv。

任务卡给的合并命令里 `tests/unit/test_builtin.py` 在当前树**不存在**（`tests/unit` 下只有 `test_builtin_types.py`，实测报 `ERROR: file or directory not found: tests/unit/test_builtin.py`），所以按要求分别运行实际存在的目标：

```
$ python -m pytest tests/unit/test_builtin_types.py -o addopts="" -q -p no:cacheprovider
.....................                                                    [100%]
21 passed in 0.75s

$ python -m pytest tests/unit -k "builtin or operator" -o addopts="" -q -p no:cacheprovider
295 passed, 3221 deselected in 27.21s

$ python -m pytest tests/unit -o addopts="" -q -p no:cacheprovider      # 回归（非任务要求，用于自证不误伤）
3513 passed, 3 skipped, 2 warnings in 213.24s
```

改动前全量基线：`3430 passed, 3 skipped, 2 warnings in 234.30s`（本卡新增 21 条 + 其他并行卡新增用例，故总数上升；无 failed/error）。两条 `PytestUnhandledThreadExceptionWarning` 是 `test_node_recovery_contract.py` 子进程输出按 GBK 解码的既有告警，基线同样存在，与本卡无关。

未跑集成（用户明确要求）。按静态扫描记录影响面：`tests/integration` 中有 91 处算子 spec 夹具使用裸 `"string"`（如 `test_operator_api.py`、`test_operator_binding.py`、`test_build_operator_io_digest.py:62-63`、`test_controlled_dependency.py:195-207` 等），另有 `tests/support.py:396 PUBLISH_FIELDS` 与 `tests/unit/test_compiler_operator_ref.py:24` 属模型画布字段（走九类 `FIELD_TYPE_ALIASES`，不受影响）。集成夹具需后续卡按 :997 同步为显式长度。

## 6. 未做实 / 需设计裁决

| # | 口径 | 现状 | 为什么不本卡做 |
| --- | --- | --- | --- |
| 1 | 时序**写出端**格式 | 空格 + 去尾零 + `+00:00`（`rowschema.py:695-698`） | C.4.3.1 要求 `T` + 固定 6 位 + `Z`；改动会重写已落库文本与 27 处既有断言，需版本迁移口径（:997 要求旧行原样保全） |
| 2 | `$sum` 对不可加元素 | 返回 U（`numbers.py:528`，`tests/unit/test_expr_numbers.py:139-148` 断言 U） | 架构 `:5109` 写的是「抛 TypeError」；设计与既有测试冲突，需裁决后择一改 |
| 3 | `min_max` 保持原形态 | 全仓无此算子 | 任务卡提到但现树无实现，属新功能，不冒充缺口修复 |
| 4 | 构建/发布路径是否拒裸声明 | create/update/test 已拒；试算入口对旧行失败；构建读旧版本**放行**（:997「旧行原样保全」） | 「旧版本不可构建/发布」需要新的失败口径与错误码，且会改变冻结版本语义，需设计确认 |
| 5 | 声明层九类 vs 运行期六类词表 | `FIELD_TYPE_ALIASES`（9 类，`decimal` 独立、`json→object`）与 `_TYPE_ALIASES`（6 类投影，`decimal→float`、`json→json`）并存（`model.py:125-126` 注明「刻意分开」） | 合并会改运行期数值语义（decimal 变 float 丢精度），超出本卡范围，仅记录 |

另：`docs/impl/文档与实现差异.md` §3.1 第 10/11/12 条在本卡后应更新为「已实现（10/12）/部分实现（11 读出端）」，因台账按指示不在本卡修改，留待维护者同步。
