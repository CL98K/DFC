# 契约 §3.3 第 51 条：旧非法声明「可读保全、新用途拒绝」

任务卡：`task-144`（范围：`dfc/services/operator/operator.py`、`dfc/services/publication/gate.py`、
`dfc/services/workspace/reference.py`、构建入口「或等价」、`tests/unit`、
`tests/integration/test_legacy_decl_gate.py`、本报告）。

## 结论

旧版本行上的裸 `string` / 裸 `decimal`（写路径严格化之前的声明）现在有统一的判定函数
`operator.version_declaration_problem()`，四个「新用途」入口全部接上：

| 入口 | 位置 | 失败码 | 拒绝时机 |
| --- | --- | --- | --- |
| 发布算子版本 | `dfc/services/operator/operator.py:2492` | `operator.not_publishable` (409) | 状态检查之前，走不到 `status='published'` 写入 |
| 模型发布钉算子版本 | `dfc/services/publication/gate.py:376` | `operator.not_publishable` (409) | 冻结快照之前，不写 `dfc_build_intent` |
| 构建守卫 | `dfc/build/compiler.py:1219` | `CompileError("bad_spec")` | 摘要三层比对之前，整包不进入切面执行 |
| 跨空间新引用 | `dfc/services/workspace/reference.py:179` | `operator.not_publishable` (409) | 写 `dfc_workspace_reference` 之前 |

读路径不动：`fieldtype.parse_type` / `explicit_size_problem` 的「读容忍、写严格」分工没有改，
历史行原样保全（`tests/unit/test_legacy_decl_gate_rules.py` 与集成用例都断言「拒绝之后行还在、
`status` 没被改、`type` 没被补成 `string(1)`」）。

## 改动清单（文件:行号）

**1. 判定函数（新增，唯一实现）** — `dfc/services/operator/operator.py:2051-2067`

```python
def version_declaration_problem(
    input_schema: Any, output_schema: Any, *, purpose: str
) -> str | None:
```

按版本行的 `input_schema`/`output_schema` 逐字段复用 `_sized_declaration_problem`（同一文件
`:2018-2048`，即试算入口一直在用的那套 `parse_type` + `fieldtype.explicit_size_problem`）。
设计要点：

- 纯函数、不碰库 —— 四个入口的查询方式不同（`_model_reader` / `scope.row` / `db.fetch_one`），
  共享 DB 代码只能各自写 SQL，所以共享的是判定。
- 结构损坏（非 dict）不在这里报，交给各入口自己的 `common.not_ready` / `bad_spec`，避免
  两条错误路径互相覆盖。
- `_sized_declaration_problem` 加了 `purpose` 关键字参数（`:2019`），默认值 `"新试算"`，
  既有试算文案与 `tests/unit/test_builtin_types.py:93` 的断言不受影响。

**2. 发布算子版本** — `dfc/services/operator/operator.py:2492-2496`

插在「没有输入输出声明摘要」检查之后、`sandbox.sandbox_available()` 之前：

```python
legacy_declaration = version_declaration_problem(
    row.get("input_schema"), row.get("output_schema"), purpose="发布"
)
if legacy_declaration:
    raise ApiError("operator.not_publishable", legacy_declaration)
```

放这里而不是放到 `status != "published"` 之后，是因为后者会先给出「版本状态不是 tested」，
把真正的原因（声明缺长度/精度）盖掉；也避免先做一遍沙箱可用性探测再拒绝。

**3. 模型发布（新引用算子版本）** — `dfc/services/publication/gate.py:357-384` 的
`_operator_pins`

`SELECT` 列清单从 `op, version, code_sha256` 扩到 `op, version, code_sha256, input_schema,
output_schema`，逐钉住版本判 `purpose="发布"`。返回给快照的 entry 仍是原来的三个键
（`id`/`version`/`sha256`），快照形状与 `frozen_candidates` 的摘要契约不变
（`tests/unit/test_legacy_decl_gate_rules.py:206 test_model_publish_pins_keep_entry_shape`）。

选这个位置而不是 `dfc/services/model/publish.py::_frozen_candidates`：后者属于画布写路径
（`task-19` 在改），而 `_operator_pins` 就在本次写范围内、且在冻结快照之前，同样能拦。
延迟 import 沿用该文件既有理由（算子服务 ↔ 模型服务成环）。

**4. 构建守卫** — `dfc/build/compiler.py:1219-1223`，`_assert_operator_io_digest` 内

放在 `row is None`（版本已不存在）之后、摘要比对之前：摘要三层一致但声明本身非法的老版本，
以前会一路进到切面编译。用户算子 `u.*` 在运行期没有内联执行路径，`compile_snapshot` 对它们
必抛 `unsupported_op`，所以构建面只能在这一层验证——与
`tests/integration/test_build_operator_io_digest.py` 的口径一致。

> 任务卡把构建入口写成「`dfc/services/operator/compiler.py`」，该文件不存在；真实实现在
> `dfc/build/compiler.py`（调用方 `dfc/runtime/worker/build_consumer.py:310`），据此按
> 「或等价」处理。

**5. 跨空间新引用** — `dfc/services/workspace/reference.py:157-186`，`_version_contract` 内

`CONTRACT_FIELDS["operator"]` 没有 `output_schema`（不能扩，会改既有
`source_contract_hash` 语义），所以用一条 `extra` 列清单顺带取回两个声明：

```python
extra = ", input_schema, output_schema" if kind == "operator" else ""
```

`kind == "operator"` 时判 `purpose="新引用"`。`_version_contract` 的唯一调用点是
`create_reference`（`:377`），所以模型 / 资源类引用的 SQL 一字未变
（`tests/unit/test_legacy_decl_gate_rules.py:304`）。

**6. 顺带修掉一个前置缺陷** — `dfc/services/workspace/reference.py:367`

```python
status_column = "" if kind in ("resource", "operator") else ", status"
```

`dfc_operator` 头表**没有 `status` 列**（状态在 `dfc_operator_version`，由 `_is_published`
读版本行）。原判断只排除了 `resource`，结果是**算子类跨空间引用建不起来**：
`psycopg.errors.UndefinedColumn: column "status" does not exist` → `POST
/api/v1/workspaces/{wid}/references` 返回 500。既有集成用例只覆盖 `model` 类引用，所以这个
缺陷此前没被发现；不修它，「新引用拒绝旧声明」这条根本走不到。

**未改**：`dfc/common/errors.py`（`operator.not_publishable` 等四个码均已登记）、
`tests/unit/test_errors.py`、`dfc/services/model/publish.py`、`dfc/services/model/model.py`。

## 测试与真实数字（`DFC_TEST_DB=dfc_test_t144 DFC_PGPW=111111`）

| 命令 | 结果 |
| --- | --- |
| `pytest tests/unit/test_legacy_decl_gate_rules.py -q` | **18 passed** |
| `pytest tests/integration/test_legacy_decl_gate.py -q` | **4 passed** |
| `pytest tests/integration/test_build_operator_io_digest.py -q` | **12 passed** |
| `pytest tests/integration/test_controlled_dependency.py tests/integration/test_workspace_reference.py -q` | **11 passed** |
| 上述 8 个文件一次跑（最接近 CI 形态） | **99 passed** |
| `pytest tests/unit -q` | **4179 passed, 11 skipped** |

早先一次 `pytest tests/unit` 曾出现 11 条失败（`test_fault_inject_scripts.py` 6 条 +
`test_node_winrm.py` 5 条），单跑该用例即绿、复跑全绿，判定为并发读库干扰，不是本卡回归。

改动的 7 个文件落盘后全部 `ast.parse` 通过（`operator.py`、`gate.py`、`compiler.py`、
`reference.py`、`test_legacy_decl_gate_rules.py`、`test_legacy_decl_gate.py`、
`test_build_operator_io_digest.py`）。

### 新增用例说明

`tests/unit/test_legacy_decl_gate_rules.py`（18 条）：

- `:45` `test_version_declaration_problem_flags_bare_text` — 裸 `string`
- `:55` `..._flags_bare_decimal_on_output` — 出参裸 `decimal`
- `:65` `..._flags_nested_sizes` — `list<string>` / `object<a:decimal>` 递归
- `:74` `..._passes_legal_declarations`
- `:82` `..._ignores_broken_structure`
- `:93` `test_trial_message_keeps_default_purpose` — 默认文案仍是「不获准用于新试算」
- `:149` `test_operator_publish_rejects_legacy_declaration`（409 + 文案）
- `:157` `test_operator_publish_moves_past_gate_for_legal_declaration`（合法声明推进到
  `common.not_ready`，证明拦点只有声明一条）
- `:198/:206/:211` `_operator_pins` 拒绝 / entry 三键形状 / 未钉住的旧行不牵连
- `:236/:252` 构建守卫拒绝 / 合法放行
- `:288/:298/:304` `_version_contract` 拒绝（且 SQL 含两个声明列）/ 合法放行 / model 类 SQL 不变
- `:312` `test_build_guard_still_skips_platform_assets` — `$upper` 与内置算子仍跳过
- `:324` `test_trial_entry_still_rejects_legacy_declaration` — 第五个入口（新试算）：出参裸
  `decimal` 在第一关 `_CHECK_SCHEMA` 失败，文案「不获准用于新试算」，与新增三处同源

`tests/integration/test_legacy_decl_gate.py`（4 条，真库 + 真 HTTP）：每条都是「旧声明被拒 +
对照组合法通过」成对写，断言拒绝理由文案、断言拒绝发生在写 `dfc_build_intent` /
`dfc_workspace_reference` 之前、断言历史行原样保全。

- `:402` 发布算子版本：旧 → 409 `operator.not_publishable`「不获准用于发布」；对照组 v2 合法
  → 409 `operator.test_stale`（报告失配），证明入口没坏
- `:407` 模型发布：旧 → 409，且 `dfc_build_intent` 无行；对照组改合法后 → 200 且
  `frozen_candidates[0]["op"] == OP`
- `:412` 构建守卫：旧 → `bad_spec`「不获准用于构建」；对照组合法 → 不抛
- `:417` 跨空间引用：旧 → 409「不获准用于新引用」且无引用行；对照组合法 → 201

### 既有用例与测试基建的三处必要修改

1. `tests/integration/test_build_operator_io_digest.py:65-66`：`IN_SCHEMA`/`OUT_SCHEMA` 原来是
   裸 `"string"`，本身即第 51 条禁止的历史写法，会被新门禁先一步拦掉。改成 `"string(8)"`
   并加注释指向新用例——这组用例测的是摘要三层一致性，不是声明合法性，换成合法声明才测到它
   原本要测的东西。
2. 两个集成文件里算子入参字段名 `in` → `order_id`（`test_legacy_decl_gate.py:44-45`、
   `test_build_operator_io_digest.py:65`）。原因：画布语义校验
   （`dfc/services/model/model.py:2758`）要求算子声明的入参名必须由上游节点输出覆盖，
   上游 `input` 节点只有 `order_id`/`amount`/`qty`；字段名对不上时发布先报
   `common.bad_param`「节点…需要的输入 in 没有从上游接进来」，测不到声明门禁这一层。
   类型保持原样（旧 `string` / 新 `string(8)`），对照关系不变。
3. 单测文件改名为 `tests/unit/test_legacy_decl_gate_rules.py`：`tests/unit` 与
   `tests/integration` 都没有 `__init__.py`，同名 basename 在同一个 pytest 会话里会被
   import 成同一个模块（`imported module 'test_legacy_decl_gate' has this __file__ …`），
   姊妹集成文件按任务卡保留原名。

## 未覆盖风险

1. **画布保存侧（`dfc/services/model/model.py:1714-1733 _closed_set_problems`）没有接这条
   判定。** 该文件属 `task-19` 的写范围，本卡不动；模型保存时把裸 `string`/`decimal` 写进
   节点声明仍然会通过（闭集解析容忍裸写法）。影响是「写的时候不拦」，但发布 / 构建 /
   引用三处已拦，最终产物仍合法。建议由 `task-19` 收口，或在保存侧复用
   `version_declaration_problem`。
2. **试算入口原本就合规，未重跑针对性验证**：`operator.py:2097-2105` 已在
   `_run_checks` 里查三处 schema，既有 `tests/unit/test_builtin_types.py:93` 覆盖；本卡只保证
   没有改坏它的文案（`:93` 已跑绿）。
3. **构建面只验到守卫层**：`compile_snapshot` 对用户算子必抛 `unsupported_op`，因此没有
   「合法声明 + 用户算子」成功编出切面的端到端用例——这是既有架构限制，不是本卡遗漏
   （`test_build_operator_io_digest.py` 同样只到守卫层）。
4. **只在 `dfc_test_t144` 上验证过**；生产库里的历史行是否真有裸声明未做普查（本卡不做数据
   迁移、不回填，符合契约「不迁移/回填旧版本」）。
5. **`operator_pins` 的拒绝是「整请求失败」**：一个画布钉了多个算子版本时，只要有一个是旧
   声明整个发布请求就 409，报错文案只点第一个命中的字段（不含 `operator@version` 前缀），
   多算子画布下定位成本略高。若要更精确可改成在文案前缀 op@version，本次为保持试算文案
   一致未做。
6. **并发改动协调**：`dfc/services/model/publish.py` 在本卡测试期间被另一张卡改过（画布语义
   校验接入发布路径），导致我先前跑绿的集成对照一度变红。已按新规则调整自己用例的字段名
   （见上「必要修改」第 2 条），当前全绿；若该文件继续收紧，我这 5 条对照断言可能需要再对齐。
