# task-108 回归修复报告（regr-a）

验证命令（全程同一套）：

```bash
DFC_PGPW=111111 DFC_SECRET_KEY=$(sed -n 's/^DFC_SECRET_KEY=//p' /c/tmp/dfc-etc-prod/dfc-api.env) \
DFC_TEST_DB=dfc_test_regr_a python -m pytest <文件> -o addopts="" -q
```

## 一、改动列表

### 1. `tests/integration/test_windows_hardlink_upload.py`（只改测试）

`_configure()` 的 `max_staging` 默认值 65536 落在实现新增的闭区间之外。
`dfc/services/node/upload.py:72` 的 `UPLOAD_BUDGET_RANGES` 要求
`DFC_NODE_UPLOAD_MAX_STAGING_BYTES` ∈ 1 MiB..256 MiB，且 `upload_budget()`
还要求 staging ≥ max_bytes；staging 65536 直接触发 `UploadPolicyError`
→ 接口 503 `common.not_ready`，于是整组用例在准备阶段就失败。
改法：默认值取 `1024 * 1024`（区间下界，同时满足 ≥ max_bytes），并加注释说明这条
隐含约束，避免下次再从「越小越省」的方向调回去。

### 2. `tests/integration/test_operator_controls.py`（只改测试）

`dfc/services/model/model.py` 新增保存门禁 `_required_node_problems`
（`_REQUIRED_SINGLE_NODES` = start/input/end 必须各一个，且 output ≥ 1），旧的
3 节点图被判 400 `common.bad_param`（`data.missing`）。
改法：`_nodes()` 补 `n_input`(type input) 与 `n_end`(type end)，边改为
`n_start → n_input → n_mid → n_sink → n_end`；start 出边恰好 1 条，算子 stream
入边 ≤ 1，参数绑定的 `from_node="n_start"` 仍在上游。

### 3. `tests/integration/test_workspace_reference_guard.py`（只改测试，按 A13 口径重写）

实现侧 `dfc/services/workspace/guard.py` 已按 A13/P1 改判据：目标空间模块/成员/动作
＋引用 active＋源空间未删除＋源资产未删除＋版本存在且合约摘要兼容，**不再**回查源空间
成员与源模块 read。旧集成用例仍按「两侧成员 + 源 read」断言，9 例失败。
本文件改动：

- 新增 `_row()` 与 `_seed_source_asset()`：种 `dfc_model` + `dfc_model_version(v1)`，
  回读 `contract_service.CONTRACT_FIELDS["model"]` 用 `contract_hash()` 算真摘要
  （旧夹具只写 `"a"*64`，且**从未**种源资产行，全部撞 `_SOURCE_ASSET_GONE`）。
- `_reference(..., contract_hash=)`、`_prepare(..., with_asset=True, asset_deleted=False)`。
- 语义翻转 4 例：源空间归档→放行（归档不撤销引用）；源空间非成员→放行；
  `member_without_target_action_is_forbidden`（按 `target_module`/`target_action` 判权，
  断言 `data.module_id`/`data.action`）；`super_is_global_member`（super 全局放行）
  ＋ `super_cannot_bypass_revoked_reference`（super 仍不能绕过引用状态）。
- 新增 4 例 409：源空间 `deleted_at`、源资产 `deleted_at`、源版本行删除、合约漂移
  （改 `dfc_model_version.package_ref` 使摘要不再匹配）。
- 4 处替换 `assert_references_usable` 的替身补 `**kw`，并断言实参
  `flow/publish`、`flow/use`、`model/publish`（旧替身签名缺 kw → `TypeError`）。
- `_prepare`/`_seed_revoked_reference` 末尾加 `perm.gate().reset()`：权限快照是进程级
  缓存、只在修订号变化时重载；夹具直写成员行而不失效，会让动作门禁误用上一用例的
  成员动作（曾把「已授权」判成 403）。

### 4. `dfc/services/workspace/reference.py`（实现，LEAD 追加项）

`create_reference()` 在 `perm.assert_space()` 之前补 `target_module` 与目标空间
`direction` 一致性校验（不符 → 400 `common.bad_param`）。此前全文无 direction 判据，
可以把 flow 引用写进 model 方向空间：接口 201，之后该空间永远无法合法消费它——
惰性违规加残留状态。依据契约 §9.9.2「八个业务方向与八个业务模块一一对应」。

### 5. `tests/integration/test_resource_xref.py`（只改测试，对应第 4 项）

新增 `_scenario_target_module_must_match_direction` 与
`test_reference_target_module_must_match_direction`：flow 模块引用写进 model 方向空间
→ 400 `common.bad_param` 且 `dfc_workspace_reference` 无残留行；同模块同方向仍 201
（正对照，证明不是「一律拒绝」）。

## 二、测试数字（本次实际运行）

| 文件 | 结果 |
| --- | --- |
| `tests/integration/test_windows_hardlink_upload.py` | 9 passed（跨卷 `D:` 用例真跑） |
| `tests/integration/test_operator_controls.py` | 3 passed |
| `tests/integration/test_workspace_reference_guard.py` | 28 passed（原 22 例、9 failed） |
| `tests/integration/test_resource_xref.py` | 5 passed（含新增 1 例） |

修复前基线为 13 failed / 21 passed（三文件合计）；修复后为 0 failed。
上述 3 个卡内文件 + 第 5 项新增用例合并一次跑：**45 passed**（9 + 3 + 28 + 5，`152.57s`）。

引用域的连带验证（一次跑完，共 56 例）：

| 文件 | 结果 |
| --- | --- |
| `tests/integration/test_workspace_reference.py` | **1 failed** / 其余 passed（见未修项 1） |
| `tests/integration/test_reference_revoke_state.py` | passed |
| `tests/integration/test_workspace_reference_guard_a13.py` | passed |
| 合计 | 55 passed, 1 failed |

## 三、卡内第 4 项（stopped→failed）核查

卡内描述「定位 import/调用错误并按 A08 修用例」，但本卡三个验证文件里没有该用例；
对应的 A08 规格单测是 `tests/unit/test_stop_evidence.py`（`test_cancelled_without_
evidence_is_failed_not_stopped`、`test_active_steps_never_finalize_and_stopped_never_
regresses` 等）。实测该文件 **19 passed**，`import`/调用链无错误，未发现需要修的点，
因此**未改动任何文件**（该文件也不在本卡写范围）。若该项指的是别处的集成用例，请 LEAD
指明文件，我再定位。

## 四、未修项与原因

1. **`tests/integration/test_workspace_reference.py::test_workspace_reference_direction`
   现在失败（本卡写范围之外，未改）**：该用例在 `direction=datasource` 的空间上以
   `target_module="model"` 建引用并断言 201，注释写「方向不再拦引用，拦截点在移动资产」
   （引 `:1588`）。但契约 `:1613` 明确「两空间必须不同，**target_module 与目标
   direction 一致**」，所以新实现按契约返回 400 `common.bad_param`。这条断言属于同一
   类「旧口径」残留：`:1588` 那句说的是**源与目标两侧**方向不必不同，不是「目标
   `target_module` 可以不等于目标 `direction`」。建议 LEAD 把该用例改为：跨方向建引用
   400、同方向 201（本卡第 5 项已给出改写模板）。我未改，因不在本卡写范围。
2. **执行域调用未带目标动作**：`dfc/services/exec/execution.py:781` 调
   `assert_references_usable(...)` 不带 `target_module`/`target_action`，退化为「成员身份」
   判定，而 A13 规格要求按「目标模块/成员/动作」判。属执行域文件、不在本卡写范围，未改；
   建议 LEAD 单开一张卡（改动点很小，只需补 `flow`/`use` 两个 kwarg 与对应用例）。
3. **super 与目标空间成员校验**：契约 §9.9.2「此约束也适用于 super」与
   `scope.assert_member` 对 `role=super` 的全局放行有张力。测试按当前实现断言
   （super 作为全局成员放行），并保留「super 不能绕过引用状态（revoked → 409）」的覆盖。
   是否收紧属设计决策，不在本卡范围。
4. **全量回归未跑**：只跑了本卡三文件＋引用相关的 4 个兄弟文件
   （`test_workspace_reference.py`、`test_reference_revoke_state.py`、
   `test_workspace_reference_guard_a13.py`、`test_resource_xref.py`），未跑全仓。
5. `docs/design/**`、`docs/impl/文档与实现差异.md`、`web/**` 未改动，未执行任何 git 操作。
