# task-156：修正 5 个过时集成用例（只改测试）

## 结论

5 个用例都按**现行实现语义**修正了断言，没有放宽任何一条：取值类断言（409/状态码/原因/sha256 形状）全部保留，并补了“为什么现在是这样”的强断言（授权域收据绑定、`drained`/`recovery_state`、集合摘要 64 hex 与清单一致）。4 个文件 28 个用例全绿。

```
$ DFC_TEST_DB=dfc_test_stale DFC_PGPW=111111 DFC_SECRET_KEY=48x \
  python -m pytest tests/integration/test_l4_prepared_pipeline.py \
    tests/integration/test_resource_update_advance.py \
    tests/integration/test_resource_update_flow.py \
    tests/integration/test_resource_materialize_exec.py \
    -o addopts="" -v -p no:cacheprovider
platform win32 -- Python 3.13.3, pytest-9.1.1, pluggy-1.6.0
configfile: pyproject.toml
collected 28 items

test_l4_prepared_pipeline.py::test_prepared_event_records_receipt PASSED
test_l4_prepared_pipeline.py::test_stage_is_noop_without_preparing_update PASSED
test_l4_prepared_pipeline.py::test_material_mismatch_fails_closed_on_receipt_only PASSED
test_l4_prepared_pipeline.py::test_same_attempt_replay_keeps_receipt PASSED
test_l4_prepared_pipeline.py::test_old_epoch_is_fenced PASSED
test_l4_prepared_pipeline.py::test_missing_token_skips_report PASSED
test_l4_prepared_pipeline.py::test_payload_carries_no_paths_or_row_values PASSED
test_resource_update_advance.py::test_advance_accepted_to_ready_applied_finished PASSED
test_resource_update_advance.py::test_advance_is_idempotent PASSED
test_resource_update_advance.py::test_advance_failure_stops PASSED
test_resource_update_advance.py::test_advance_empty_queue PASSED
test_resource_update_advance.py::test_advance_side_effect_unknown PASSED
test_resource_update_advance.py::test_input_identity_is_manifest_derived PASSED
test_resource_update_advance.py::test_lease_registers_first_adoption PASSED
test_resource_update_advance.py::test_lease_without_ready_update PASSED
test_resource_update_flow.py::test_start_freezes_initial_scope PASSED
test_resource_update_flow.py::test_full_advance_to_applied PASSED
test_resource_update_flow.py::test_missing_receipt_does_not_advance PASSED
test_resource_update_flow.py::test_scope_revision_conflict_does_not_advance PASSED
test_resource_update_flow.py::test_candidate_failure_keeps_previous_active_set PASSED
test_resource_update_flow.py::test_execution_end_finishes_open_update PASSED
test_resource_update_flow.py::test_ready_update_keeps_open_gate PASSED
test_resource_update_flow.py::test_multi_step_adoption PASSED
test_resource_update_flow.py::test_execution_pin_blocks_delete_and_prune PASSED
test_resource_materialize_exec.py::test_register_lease_input_materializes_without_update PASSED
test_resource_materialize_exec.py::test_register_lease_input_replay_reuses_manifest PASSED
test_resource_materialize_exec.py::test_register_lease_input_fails_closed_on_digest_drift PASSED
test_resource_materialize_exec.py::test_lease_pending_steps_fails_step_when_inputs_not_ready PASSED

======================== 28 passed in 61.85s (0:01:01) ========================
```

落盘前对 4 个文件做过 `ast.parse`：全部 `AST OK`。改动只在 `tests/integration/` 的 4 个文件，未改业务代码、未动台账、未执行任何 git 命令。

## 5 个用例逐条

| # | 文件:行 | 用例 | 原预期 → 现行语义 |
| --- | --- | --- | --- |
| 1 | `tests/integration/test_l4_prepared_pipeline.py` `test_prepared_event_records_receipt` | 事件 `event_id` 只按 4 元组派生 | 载荷带准备授权时 `event_id` 再叠 `preparation_id`/`generation` |
| 2 | 同上 `test_old_epoch_is_fenced` | 换 epoch 后旧载荷 → 409 `lease.fenced` | 授权域判权按 `(preparation_id, generation)`；租约域仍按 epoch |
| 3 | `tests/integration/test_resource_update_advance.py` `test_advance_accepted_to_ready_applied_finished` | `status="stopped"` 原样报 stopped、原因 `execution stopped` | A08：排空证据不足 → 按 `failed` 收尾 + `blocked_unknown`、原因 `execution failed` |
| 4 | `tests/integration/test_resource_update_flow.py` `test_execution_end_finishes_open_update` | 同上 | 同上 |
| 5 | `tests/integration/test_resource_materialize_exec.py` `test_register_lease_input_materializes_without_update` | 集合行 `manifest_sha256` 可写占位串 | 冻结集摘要是成员规范 JSON 的摘要，必须是 64 hex |

### 1. `event_id` 派生（test_prepared_event_records_receipt）

- **原预期**：`prepared_event_id(update_id, step_id, attempt, epoch)` 的结果就是落库 `event_id`。
- **现行语义**：`dfc/runtime/worker/prepared_report.py:72-91` 在 `preparation_id` 非空时把名字扩成
  `f"{update_id}|{step_id}|{attempt}|{epoch}|{preparation_id}|{generation}"` 再取 `uuid5`；而
  `dfc/runtime/resources/execution_inputs.py:1200-1215` 命中 active 准备授权时一定走授权域，
  `StagedTarget.payload`（`:1141-1148`）也一定带 `preparation_id`/`generation`。
- **新断言**：`expected_event_id` 传 `preparation_id=staged.preparation_id, generation=staged.generation`，
  另加：`staged.preparation_id` 非空且 `staged.generation > 0`；授权域派生值 ≠ 旧 4 元组派生值；
  收据里 `preparation_id`/`generation` 与授权行一致（服务端 `resource_update.py:1835-1841` 追加）。

### 2. 旧代次被 fencing（test_old_epoch_is_fenced）

- **原预期**：`UPDATE dfc_exec_step SET epoch = 2` 后，用旧 epoch 的载荷（带授权字段）再投 → 409 `lease.fenced`。
- **现行语义**：`dfc/services/exec/resource_update.py:1574-1745` 按 `payload.preparation_id` 分流：
  带授权字段走 `_authorized_preparation`（`:2416-2493`），只看 `(preparation_id, generation)` 与
  execution/step/node/principal/boot，**不看 attempt/epoch**；代次被撤销 → 409
  `resource_update.preparation_fenced`。只有不带授权字段的载荷才落到 `_prepared_candidate`（`:1416-1468`），
  那里才按 epoch/lease 判 `lease.fenced`。
- **新断言**（两段，覆盖两个域，强度不减）：
  (a) 保留 `old_id != new_id`（epoch 仍参与派生）+ 新增“代次也参与派生”（授权域 id ≠ 旧 id）；
  去掉 `preparation_id`/`generation` 的旧 epoch 载荷再投 → 409 `lease.fenced` 且 `dfc_task_event` 无行；
  (b) 调 `ru.authorize_preparation(...)` 重建一代（`_insert_preparation`：旧代 `revoked`、新
  `preparation_id`、`generation+1`），再用旧代载荷（新 uuid4 `event_id`）投 → 409
  `resource_update.preparation_fenced` 且 `dfc_task_event` 无行。

### 3/4. 停止证据不足时的收尾（advance / flow）

- **原预期**：`finalize_execution(..., status="stopped")` 返回 `status == "stopped"`，更新请求 `reason == "execution stopped"`。
- **现行语义**（A08）：`dfc/runtime/worker/finalize.py:210-221` 先取证据再定终态，
  `gate_stop_status`（`dfc/runtime/worker/stop_evidence.py:129-153`）在 `drained` 为假或 `prepared > 0`
  时把 `stopped` 降级成 `failed` 并给出缺口文本；`finalize.py:261-277` 同事务写
  `recovery_state='blocked_unknown'` + `recovery_reason`（含“停止证据不足”）；`finalize.py:283-288`
  用 `reason=f"execution {final_status}"` 收敛未结束请求，所以原因变成 `execution failed`。
  两个场景都用 `_mark_step_running` 把 step 置 `running`，`finalize.py:91-117` 的
  `drained = observed.drained and active == 0` 因此为假。
- **新断言**：`final["status"] == "failed"`、`final["finalized"] is True`、
  `stop_evidence["drained"] is False`、`stop_evidence["prepared"] == 0`；
  `dfc_execution` 行 `status='failed'`、`recovery_state='blocked_unknown'`、`recovery_reason` 含
  “停止证据不足”；更新请求仍必须 `finished`/`finished_at` 非空/`reason="execution failed"`
  （flow 用例 `revision == 3`），步骤收敛与 `open_count == 0`、再收敛幂等断言原样保留
  （flow 里 `finish_open_updates(..., reason="execution failed") == []`）。

### 5. 冻结集摘要（test_register_lease_input_materializes_without_update）

- **原预期**：`_seed` 里集合行 `manifest_sha256` 写 `"m-set_exec_mat"` 占位就行。
- **现行语义**：生产建初始集用 `jsonx.canonical_digest(members)`（`dfc/services/exec/resource_update.py`；
  收据比对同口径 `:1706`），物化把行里的值原样写进清单，`dfc/runtime/step/resource_input.py:169-172`
  要求非空即 64 hex，否则 `_evidence_error("清单缺少冻结集的清单摘要")`。
- **新断言**：种子写 `jsonx.canonical_digest([member])`；用例读回集合行断言
  `len(set_manifest) == 64` 且 `manifest.manifest_sha256 == set_manifest`（清单声明的就是冻结集摘要）。

## 卡上路径与实际仓库的差异（供台账校正）

- 授权域判权与物化入口在 `dfc/runtime/resources/execution_inputs.py`，不在 `dfc/services/exec/execution_inputs.py`（后者不存在；`dfc/services/exec/` 下是 `chunks.py`、`execution.py`、`logs.py`、`no_data.py`、`resource_update.py`、`source_alerts.py`）。
- 清单摘要的 64 hex 校验在 `dfc/runtime/step/resource_input.py:169-172`，不在 `dfc/runtime/resources/resource_input.py`。
- 测试 5 的失败行是 `tests/integration/test_resource_materialize_exec.py:196`（`open_step_inputs`），根因在 `_seed` 的集合行摘要（同文件 :149-153），种子按生产口径写 `jsonx.canonical_digest(members)`，比卡上建议的任意 sha256 常量更能锁住“摘要必须是成员摘要”这一语义。

## 范围与未做项

- 只改 4 个测试文件与本文档；`dfc/` 下业务代码、设计/契约台账未动；没有 `git add/commit/push`。
- 没有跑这 4 个文件之外的全量测试（task 卡的验收范围就是这 4 个文件）；需要时请在集成验收里补跑。
- 用例 2 的 (b) 段依赖 `authorize_preparation` 作为“重建一代”的入口；该服务当前在本仓库内没有生产调用方
  （准备授权的发起方在编排侧），这里把它当作契约入口使用，语义由 `_insert_preparation` 的
  `revoke_reason` 分支保证。
