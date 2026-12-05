# ctrl-dep 报告（受控依赖独立用例 + 算子试算 precision/scale 透传）

> 任务：`task-116`（差异文档 `:114`「模型封装受控依赖无独立用例」、`:350` 残余③「运行期试算未接 precision/length」）。
> 执行人：子代理 ctrl-dep；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`；测试库固定 `dfc_test_t117`。
> 边界：只改 `dfc/services/operator/operator.py`（试算出参校验）、新增 `tests/integration/test_controlled_dependency.py`、新增 `tests/unit/test_operator_trial_types.py`；未动 `docs/design/**`、未改 `docs/impl/文档与实现差异.md`、未启用 venv、未执行任何 git 命令、未跑全量集成。

## 0. 一句话结论

两件都落盘并有可复跑证据。**交付一**是纯补用例：受控依赖语义在实现里本来就成立（`classification_shared` 准入、执行冻结复验、封装投影），缺口只是没有用例把「非成员拿依赖 → 依赖被执行消费 → 仍看不到内部资产 → 关共享后依赖仍在 → 撤销后普通与 super 都被挡」串成一条链，新文件补上这条链（**实现零改动**）。**交付二**是真缺口修补：样例试算出参校验原先只比基类型（`_type_ok` 把 `decimal(12,2)` 的 p/s、`string(n)` 的 n 全丢掉），试算会放过正式执行（`rowschema.encode_row` → `decimal_text`/`value_range`）必定拒收的值；现改为用 `fieldtype.parse_type` 的同一份结构描述调 `fieldtype.value_problem`，并删除失效的 `_TYPE_ALIASES`/`_base_type`/`_type_ok`。定向验证：**新增 11 passed**（3 集成 + 8 单测），**相关回归 77 passed**。

## 1. 交付一：`tests/integration/test_controlled_dependency.py`（503 行，新增）

### 1.1 为什么需要它（不重复已有覆盖）

| 已有用例 | 已覆盖 | 仍缺的那一段 |
| --- | --- | --- |
| `tests/integration/test_shared_asset_visibility.py`（`:991-995`、`:1077-1130`） | 非成员只拿 10 键 contract DTO、关 shared 即消失、拿不到依赖算子与源分类 | 用例全部只做**可见性**读取，没有一条「依赖能被**执行侧**接受」 |
| `tests/integration/test_workspace_reference_guard.py` | 引用被撤销/失效后构建与执行被拦、目标动作/源存活/摘要漂移 | 引用是**成员**（`source_member`）建的，未覆盖 `classification_shared` 准入，也未跨到「消费依赖≠读内部」 |
| 本文件 | 两段的**接缝** | 非成员经 `classification_shared` 建引用 → `execution._assert_references_usable` 接受 → 同时 detail 仍 10 键、源空间仍 404 → 关 shared 后依赖仍可用而发现面消失 → 撤销后普通与 super 均 409 |

### 1.2 断言 → 设计条文对照（每条在代码注释里也写明「依据 文件:行号」）

| 断言位置 | 断言 | 依据 |
| --- | --- | --- |
| `test_controlled_dependency.py:389` | 非成员建引用的 `admission == "classification_shared"` | `docs/design/接口契约.md:1598`（仅 published 算子/模型保留分类共享例外）；`docs/design/接口契约.md:1582` |
| `:392` | `admission != "super"` | `docs/design/数织云DFC架构设计.md:178`、`docs/design/未决项.md:42`（不冒用 SUPER） |
| `:394-396` | `source_version_id == "v1"`、`state == "active"`、`source_contract_hash` 等于本地手算的合约摘要 | `docs/design/测试与验收.md:407`（固定到精确版本）、`docs/design/接口契约.md:1599` |
| `:401`（`_assert_dependency_usable`，定义 `:362`） | 这条依赖**被执行的冻结复验接受**：真跑 `dfc/services/exec/execution.py:751-790` 的 `_assert_references_usable`（事务内）→ `dfc/services/workspace/guard.py:307-362` 的 `assert_references_usable` | `docs/design/测试与验收.md:407`「既有精确版本持久引用仍按执行合同可用」；`docs/design/接口契约.md:1582`「每次执行冻结都重验」 |
| `:408` | 同一时刻 `GET /models/mdl_ctrl_dep` 的键集**恰好**是 `SHARED_MODEL_KEYS`（10 键，`dfc/services/model/shared.py:35-46`） | `docs/design/数织云DFC架构设计.md:176`（统一只返 contract DTO） |
| `:412` | 投影里不含内部资产字段簇：`snapshot`/`spec`/`graph`/`nodes`/`resource_version_refs`/`package_ref`/`fp_source`/`fp_package`/`fp_env`/`build_id`/`owner`/`operation_id`/`checks`/`code`/`code_sha256`/`secret`/`credential`/`token` | `docs/design/数织云DFC架构设计.md:176`、`docs/design/可观测性.md:259`（持久执行能力不转换为内部读取权） |
| `:415` | `input_spec`/`output_spec` 的每个字段项 `⊆ {name,type,nullable}`（无 `samples`/数据源键） | `docs/design/数织云DFC架构设计.md:176`、`docs/design/接口契约.md:1598`（不泄内部依赖与样本） |
| `:420` | 非成员 `GET /workspaces/ws_ctrl_src` → `404 workspace.not_found` | `docs/design/接口契约.md:1598`「不产生浏览源空间、源 rows 或转授其他空间权限」 |
| `test_share_off_keeps_dependency_but_not_read_access:439`（场景 `:430`） | 把源分类 `shared` 置 `false` 后，**同一条引用仍被执行复验接受** | `docs/design/测试与验收.md:407`、`docs/design/接口契约.md:1599`（既有引用不随共享变化隐式失效） |
| `:444` | 同一时刻 detail 回到 `404 model.not_found` | `docs/design/测试与验收.md:407`、`docs/design/可观测性.md:259` |
| `:451` | 非成员仍进不了源空间：`403 auth.forbidden` | `docs/design/接口契约.md:1598` |
| `test_revoked_dependency_is_fenced_even_for_super:477`（场景 `:461`） | 平台管理员撤销成功，`state == "revoked"`（`reference.py:412` 的 `assert_super`、`If-Match: "workspace-reference-<rev>"`、`Idempotency-Key`） | `docs/design/测试与验收.md:407`（受控依赖不可用须明确拒绝） |
| `:483` | 撤销后普通成员执行复验 → `409 workspace.reference_in_use` | `docs/design/测试与验收.md:407`「不绕过执行 fencing」、`docs/design/接口契约.md:1582` |
| `:495` | 同一复验换 **super** 身份 → 同样 `409` | `docs/design/接口契约.md:1602`「不冒用 SUPER」、`docs/design/数织云DFC架构设计.md:178`、`dfc/services/exec/execution.py:757`（「含 super」） |

### 1.3 夹具说明（都是真实库播种，不走捷径）

- `_seed_space:153`：`dfc_workspace`（源 `direction='model'`、目标 `direction='model'`）+ `dfc_asset_classification`（delta 增列要求 `category_id` 的 `NOT NULL` 与复合 FK）；`_set_shared:171` 翻转分类共享。
- `_seed_model:214`：`dfc_model` → `dfc_asset_snapshot`（`kind='published'`、`snapshot_json` 含 `input_spec/output_spec/nodes`）→ `dfc_model_version`（`status='published'` + `promoted_at`，`shared._SNAPSHOT_IO_SQL:55-67` 的闸门）；
- `_seed_flow_release:271`：`dfc_flow` + `dfc_flow_release.snapshot_json`（**text 列，不是 jsonb**），让 `execution._FROZEN_RELEASE_SQL:745-748` 有真实冻结边可解析。
- `_prepare:321`：`api.ready_token()`（`login_token` 会撞 `auth.must_change_password`）→ 建普通用户 → 只在**目标空间**给 `module_actions`：`model: read/use/update`（建引用要 update）+ `flow: read/use`（`execution.py:789-790` 显式传 `target_module="flow"`）。**目标空间成员 + 源空间非成员**正是被测形态。
- 路由：`_mount_routes:90` 合并 `dfc.web.handlers.model.ROUTES` 与 `dfc.web.handlers.ext.workspaces.ROUTES` 到 `dfc.app.ROUTES`，`_run:101` 用 `support.running_api` 打真实 HTTP。

## 2. 交付二：算子试算出参校验接上 precision/scale/length（`dfc/services/operator/operator.py`，改 4 处 + 删 3 个失效函数）

### 2.1 缺口与修法

- 缺口（差异文档 `:350` 残余③，逐字）：「运行期（试算样例值）仍走 `_TYPE_ALIASES`/`_type_ok`，未把 precision/length 接到执行期，本轮只在算子写入与模型取值处校验」。
- 设计口径：`docs/design/接口契约.md:997`「试算、参数/options、构建和实际执行**同样检查**范围/精度/长度，不能只在写声明时校验」；`:1034`（第二关按 value/apply/batch/expand **验证返回类型**）；`docs/design/数织云DFC架构设计.md:5711`（输出列和类型严格符合声明）。
- 正式执行侧对照物：`dfc/common/rowschema.py` 的 `encode_row`（`:422`）→`_encode_value`（`:765`）对 `decimal` 调 `decimal_text(precision=, scale=)`（`:790-793`）、对 `string` 判长度（`:795-806`）、`int64` 判范围（`:775`）。试算要与它同口径。

| 位置（改后行号） | 改动 |
| --- | --- |
| `dfc/services/operator/operator.py:861-871` | 新增 `_output_problem(value, desc, *, nullable) -> str \| None`，实现就是 `fieldtype.value_problem(desc, value, nullable=nullable)`；docstring 记录依据与「按基类型比较会丢掉 p/s/n」的原因 |
| `:2064-2067` | `type_specs = {field["name"]: (fieldtype.parse_type(field["type"]), bool(field.get("nullable", True))) ...}`——出参声明逐字段解析成结构描述（`decimal(12,2)` → `precision=12, scale=2`，`string(3)` → `length=3`） |
| `:2075-2083` | `value` 形态：`expected_scalar_schema["fields"][0]` 的 `parse_type` + `nullable` 逐值校验，失败文案 `第 N 行的结果与 expected_scalar_schema 不符：<原因>` |
| `:2098-2105` | `apply` 形态：逐字段 `type_specs` 校验，失败文案 `第 N 行的字段 <key> 与 output_schema 不符：<原因>` |
| 删除（原 `:847`/`:857`/`:867`） | `_TYPE_ALIASES`、`_base_type`、`_type_ok`——grep 确认只有本函数的出参校验在用（`dfc/services/model/model.py:1263` 的 `_TYPE_ALIASES` 是同名不同物，服务于上下游兼容提示，未动） |

文案前缀沿用既有 check 名（`_CHECK_SAMPLE`），所以失败时 `checks[1]` 仍是「样例试算」且 `ok=false`，前端与既有断言不需要改；第三关照旧标记为「未校验行数契约」。

### 2.2 单测 `tests/unit/test_operator_trial_types.py`（191 行，8 条，新增）

全部用 `monkeypatch` 打桩 `svc.sandbox.run_operator` 返回 `sandbox.ExecResult(ok=True, out=..., ms=1)`，不起子进程、不建库：

| 用例 | 行 | 断言要点 | 依据 |
| --- | --- | --- | --- |
| `test_decimal_scale_and_precision_are_checked` | `:69` | `"1.505"` 被拒（小数位）、`"1.5"` 通过（补足 scale 由正式执行侧做） | 接口契约 `:997` |
| `test_string_length_is_checked` | `:83` | `string(3)` 上 4 字被拒 | 接口契约 `:997`/`:995` |
| `test_int64_range_and_nullability` | `:90` | `2**63` 被拒；`nullable=False` 的 `None` 被拒 | 接口契约 `:997` + rowschema `:439-443` |
| `test_value_form_rejects_scale_overflow` | `:102` | 三关结果：`checks[1].ok is False`、`detail` 同时含「第 1 行」与「小数位」、`checks[2].ok is False` | 接口契约 `:1034`、`:997` |
| `test_value_form_accepts_legal_decimal` | `:125` | 合法值三关全 True（防止修成「一律拒绝」） | 架构 `:5711` |
| `test_value_form_checks_nullability` | `:143` | 非空字段给 `None` 被拒 | 接口契约 `:1034` + rowschema `:439-443` |
| `test_apply_form_uses_each_field_declaration` | `:161` | 逐字段：`decimal(12,2)` + `string(2)`，第 2 行 3 字被拒且 `detail` 含字段名 `title` | 接口契约 `:997`、架构 `:5711` |
| `test_apply_form_passes_legal_rows` | `:180` | 声明内的行原样通过 | 架构 `:5711` |

## 3. 验证证据（真实命令与结果）

```
# 新增用例
DFC_TEST_DB=dfc_test_t117 DFC_PGPW=111111 PYTHONIOENCODING=utf-8 \
  python -m pytest tests/integration/test_controlled_dependency.py \
                   tests/unit/test_operator_trial_types.py -o addopts="" -q
→ 11 passed in 14.77s          # 3 集成 + 8 单测

# 相关回归（试算改动可能影响的既有面）
DFC_TEST_DB=dfc_test_t117 DFC_PGPW=111111 PYTHONIOENCODING=utf-8 \
  python -m pytest tests/integration/test_operator_controls.py \
                   tests/integration/test_operator_api.py \
                   tests/unit/test_fieldtype.py \
                   tests/unit/test_operator_sandbox.py -o addopts="" -q
→ 77 passed in 51.99s
```

（`-o addopts=""` 是因为 `pyproject.toml:53` 的 `addopts="-q"` 叠加后不再打印汇总行。）

## 4. 设计缺口 / 未做项（都不在我这次的写入范围或需要裁决）

1. **`batch`/`expand` 形态仍只查形状**（`dfc/services/operator/operator.py:2108-2120`）：只拒非对象元素与 `output_schema` 之外的字段，不校验字段类型/精度。要补齐需要先定这两形态的「行 = 声明字段集」语义（尤其 `expand` 的展开列），本轮不越界。
2. **入参样例值与 `params` 取值未按声明校验**（`_parse_params` `:611` 只查对象形状与字节上限）：`docs/design/接口契约.md:997` 的「参数」一段要求同样检查，但这正落在其它子代理的「operator 输入能力」改动面上，我按约定不碰，留给该线收口。
3. **模型预览不校验出参类型**（`dfc/services/model/model.py:3098-3117` 只按声明字段名投影）：若把 `:997` 的「试算」扩到模型预览，预览会开始拒绝越界值——那是用户可见行为变化（预览是排障视图），需要 lead 裁决后再动。
4. **差异文档需回填**：`docs/impl/文档与实现差异.md:114`（受控依赖已补用例）与 `:350` 残余③（试算出参已接 precision/length，剩余见本报告 §4.1/§4.2/§4.3）我按约定未改，请 lead 更新。
