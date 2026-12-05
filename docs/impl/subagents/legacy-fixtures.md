# mpack 冻结行 schema 集成红点：扫描与复核（task-124）实施报告

- 任务：`task-124`「清理其余 mpack 冻结 schema 集成红点 + 复核 task-122 夹具」。写范围 `tests/integration/**`、`docs/impl/subagents/legacy-fixtures.md`；测试库 `DFC_TEST_DB=dfc_test_t124`。
- 结论：**mpack 冻结行 schema 造成的集成红点已全部转绿**。`test_runtime_step.py` 9/9、`test_runtime_worker.py` 14/14 通过；`test_exec_api.py`、`test_bus_wiring.py`、`test_exec_failure_boundary.py`、`test_bus_ingest.py`、`test_bus_api.py`、`test_exec_bus_dto.py`、`test_dispatch_input_paths.py`、`test_zero_block_semantics.py` 全绿。
- 本轮**没有任何断言被放宽或删除**：`test_runtime_step.py:142` 反而从「块是非空、长度够」收紧成与 `payload_bytes(chunk.rows, SCHEMA)` **逐字节相等**。
- 我**未改任何源码**。剩下 5 条红（`test_l4_prepared_pipeline.py` 2 条、`test_resource_input_child_e2e.py` 2 条、`test_resource_materialize_exec.py` 1 条）经核实**与 mpack 冻结行 schema 无关**，属其它任务在办项，列在 §5。
- 范围外（未触）：`dfc/**`、`docs/design/**`、`docs/impl/文档与实现差异.md`、任何 git 写；未跑全量集成（用户明确要求不跑）。

## 1. 红点 → 归属 → 状态

| 红点 | 哈希/报错（扫描时） | 根因 | 归属与结局 |
| --- | --- | --- | --- |
| `test_runtime_step.py::test_read_chunks_real_pg`、`::test_write_chunks_upsert_real_pg`、`::test_step_runner_end_to_end` | `ConnError: encoding: 封块缺少冻结行 schema（§6.3.3 …）`，抛点 `dfc/runtime/connectors/base.py:185` | 计划 `read_spec` / 造块数据没有冻结 schema | task-122（step-fixture）补夹具；本轮复核 9/9 绿 |
| `test_runtime_worker.py::test_worker_end_to_end_pg_to_pg`、`::test_decide_status_matrix`、`::test_child_process_has_no_pg_connection`、`::test_transform_payload_staged_as_bytes` | 同上；`test_decide_status_matrix` 另属 A08 契约（`cancelled` 无 evidence 现返回 `failed`） | 计划 `read_spec` 缺 schema；A08 是断言口径变化 | task-122；本轮复核 14/14 绿 |
| `test_exec_api.py::test_chunk_list_and_content`、`::test_chunk_block_encoding` | `TypeError: payload_blob() missing 1 required positional argument: 'schema'`（原 `test_exec_api.py:274`、`:895`） | 测试桩调 `payload_blob` 未给 schema；变换块 `row_schema` 未落库 | task-121（chunk-schema）已修：`dfc/store/schema/delta.sql` 加 `row_schema jsonb`，测试 `test_exec_api.py:45 CHUNK_SCHEMA`、`:301`、`:931`；本轮复核 12/12 绿 |
| `test_runtime_step.py` / `test_runtime_worker.py` 写回类 5 条（见 §4） | `AttributeError: 'WriteSpec' object has no attribute 'row_schema'`（`dfc/runtime/connectors/sql.py:554`） | 写回切批 `payload_bytes([row], spec.row_schema)`，此处 `spec` 是 `WriteSpec`，而 `dfc/runtime/connectors/base.py:431-444` 的 `WriteSpec` 没有该字段 | **实现缺陷，夹具改不了**；已报 LEAD，LEAD 采纳「按块取 schema」方案改 `dfc/runtime/connectors/sql.py:553-571`；本轮复核全绿 |

## 2. 夹具改动（task-122 落盘，我逐行复核）

新文件 `tests/integration/_row_schema_fixtures.py`（39 行，两个测试文件共用）：

```
:21     COLUMNS = ["id", "name", "amount"]                      # 冻结列序，与 ReadSpec.columns 一致
:25-29  PLATFORM_FIELDS = [
          {"name": "id",     "type": "int",           "nullable": False},
          {"name": "name",   "type": "string",        "nullable": False},
          {"name": "amount", "type": "decimal(12,2)", "nullable": False},
        ]
:33     INPUT_SCHEMA = {"fields": PLATFORM_FIELDS}              # TransformPlan.input_schema（附录 C.1 入边声明）
:35     SCHEMA = rowschema.RowSchema.from_platform_schema(PLATFORM_FIELDS)
:39     SCHEMA_DOCUMENT = SCHEMA.document                        # RowSchema 无 to_json()，冻结文档是 .document
```

`test_runtime_step.py`（551 行）：

```
:25   from _row_schema_fixtures import INPUT_SCHEMA, SCHEMA, SCHEMA_DOCUMENT
:125  row_schema=SCHEMA                        # ReadSpec（直连 connector 的真实读）
:142  assert chunk.bytes == payload_bytes(chunk.rows, SCHEMA)   # 断言收紧：逐字节相等
:214  Chunk(kind=CHUNK_KIND_DATA, …, rows=rows, schema=SCHEMA).seal()
:236  "row_schema": SCHEMA_DOCUMENT            # _source_plan 的 read_spec（runner 用它补 ReadSpec.row_schema）
:308  input_schema=INPUT_SCHEMA                # 变换计划入边声明
```

`test_runtime_worker.py`（36259 字节）：

```
:33   from _row_schema_fixtures import INPUT_SCHEMA, SCHEMA_DOCUMENT
:130  "row_schema": SCHEMA_DOCUMENT            # _build_plan 的 read_spec
:164  input_schema=INPUT_SCHEMA                # 变换计划入边声明
```

冻结文档的实际形状（`SCHEMA.document`，实测 `PYTHONPATH=. python -c`）：

```json
{"schema_version": 1, "unique_key": [], "row_order": [], "extra_fields": [],
 "fields": [
   {"field_id": "id",     "name": "id",     "nullable": false, "missing": false, "type": {"kind": "int64"}},
   {"field_id": "name",   "name": "name",   "nullable": false, "missing": false, "type": {"kind": "string", "max_length": null}},
   {"field_id": "amount", "name": "amount", "nullable": false, "missing": false,
    "type": {"kind": "decimal", "precision": 12, "scale": 2, "value_codec": "dfc-decimal-v1"}}]}
```

- `schema_hash` = `f198816cbdc83b2c3f756716a896397492662765b156a6fad5c820481bb34a25`；`RowSchema.from_document(SCHEMA_DOCUMENT)` 摘要一致（True）。
- 三列与 `test_runtime_step.py:79-95 _create_tables` 的桩表一致：`id integer PRIMARY KEY`、`name text NOT NULL`、`amount numeric(12,2) NOT NULL`；decimal 带精度，未出现裸 `decimal`（裸 decimal 会抛 `rowschema.schema_invalid`）。
- 该 schema 与源桩列同名同序，故 `ReadSpec.columns`、`mapping`、`payload_blob` 三处列序天然一致，**没有靠样本猜列序**。

### 断言强度核对方式

仓库禁用 git（无法 diff），改为：① 逐段人工审读两文件当前断言，与我基线冻结时的内容（`row_schema`/`RowSchema` 在两文件 0 命中）比对；② 确认 `pytest` 收集数与基线一致（step 9、worker 14，无 `deselect`/`skip`）；③ 复核 `test_runtime_worker.py:275`、`:766-770` 等处集中断言仍在（`"payload" not in columns`、`payload/payload_sha256/payload_bytes/row_count` 逐列校验）。结论：无放宽，`:142` 变强。

## 3. 报错机制（复核用到的契约）

- `dfc/runtime/connectors/base.py:180-190 _require_schema()`：非 `rowschema.RowSchema` 即 `ConnError("encoding", "封块缺少冻结行 schema…")`，**不按猜测的列序/类型编码**。
- `dfc/runtime/connectors/base.py:193-211 payload_blob()`：**空 `rows` 先返回 `b""`**（`:203-204`），之后才 `_require_schema` —— 空行夹具会「绿得没意义」，见 §6 风险 1。
- `dfc/runtime/connectors/base.py:332-353 Chunk.schema`：DATA 块封口即用 `payload_blob(self.rows, self.schema)`（`:373`）。
- `dfc/runtime/step/runner.py:180 _plan_row_schema()`：先 `transform.schema_fields()` → `RowSchema.from_platform_schema`，失败**静默**返回 `None`；再退到 `read_spec.row_schema`（`:150`/`plan.py:94`）。`runner.py:772-776` 打开源时用计划 schema 补 `ReadSpec.row_schema`。
- `dfc/runtime/connectors/base.py:431-444 WriteSpec` 无 `row_schema`；`dfc/runtime/step/plan.py:283-301 build_write_spec()` 用固定关键字列表构造，计划里多写 `write_spec.row_schema` 会被**静默忽略** —— 这正是夹具无法修复写回类红点的原因。

## 4. 本轮发现的实现缺陷（已由 LEAD 修复，记录以备回溯）

扫描时 `python -m pytest tests/integration/test_runtime_step.py tests/integration/test_runtime_worker.py -o addopts="" -q -p no:cacheprovider` → **5 failed, 18 passed in 56.31s**，五条红全部同因：

```
dfc\runtime\connectors\sql.py:554: AttributeError: 'WriteSpec' object has no attribute 'row_schema'
tests/integration/test_runtime_step.py:327: AssertionError: internal: AttributeError: … / assert 'failed' == 'succeeded'
tests/integration/test_runtime_worker.py:803: 同上
```

失败名单：`test_write_chunks_upsert_real_pg`、`test_step_runner_end_to_end`、`test_worker_end_to_end_pg_to_pg`、`test_child_process_has_no_pg_connection`、`test_transform_payload_staged_as_bytes`。

修法（LEAD 采纳并落盘 `dfc/runtime/connectors/sql.py:553-571`）：切批口径改跟块走 —— `schema = getattr(chunk, "schema", None)`，缺失即 `ConnError("encoding", "写回块缺少冻结行 schema…")`，然后 `payload_bytes([row], schema)`。理由：块封口算字节用的就是 `chunk.schema`，写侧再用别的 schema 量会与块自身口径不一致。

## 5. 每文件真实结果（本机 `DFC_TEST_DB=dfc_test_t124`，`-o addopts="" -q -p no:cacheprovider`）

| 文件 | 结果 |
| --- | --- |
| `tests/integration/test_runtime_step.py` | **9 passed** in 18.14s |
| `tests/integration/test_runtime_worker.py` | **14 passed** in 43.19s |
| （两文件合跑，复核 LEAD 的中间态疑问） | **23 passed** in 74.89s（`test_transform_payload_staged_as_bytes` 已绿，确认 LEAD 看到的 `b"\x93\xb3" == b"\x92\xb3"` 是编辑中间态） |
| `tests/integration/test_exec_api.py` | **12 passed** in 55.65s |
| `tests/integration/test_bus_wiring.py` | **9 passed, 1 skipped** in 4.49s |
| `tests/integration/test_exec_failure_boundary.py` | **8 passed** in 21.27s |
| `tests/integration/test_bus_ingest.py` | **9 passed** in 35.29s |
| `tests/integration/test_bus_api.py` | **16 passed** in 61.90s |
| `tests/integration/test_exec_bus_dto.py` | **4 passed** in 10.42s |
| `tests/integration/test_dispatch_input_paths.py` | **9 passed** in 23.21s |
| `tests/integration/test_zero_block_semantics.py` | **6 passed** in 15.65s |
| 以上 mpack 相关合计（10 文件逐个相加） | **96 passed, 1 skipped, 0 failed** |
| 以上 10 文件**一次合跑**（权威数字） | **96 passed, 1 skipped in 253.57s** |
| `tests/integration/test_l4_prepared_pipeline.py` | 2 failed, 5 passed in 24.72s（非本 scope） |
| `tests/integration/test_resource_input_child_e2e.py` | 2 failed, 2 passed in 16.79s（非本 scope） |
| `tests/integration/test_resource_materialize_exec.py` | 1 failed, 3 passed in 10.53s（非本 scope） |

复现命令：

```bash
export DFC_PGPW=111111 \
  DFC_SECRET_KEY=$(grep -m1 '^DFC_SECRET_KEY=' /c/tmp/dfc-etc-prod/dfc-api.env | cut -d= -f2- | tr -d '\r\n') \
  DFC_TEST_DB=dfc_test_t124 PYTHONIOENCODING=utf-8 PYTHONPATH=.
python -m pytest tests/integration/test_runtime_step.py tests/integration/test_runtime_worker.py \
  -o addopts="" -q -p no:cacheprovider
```

基线对照（task-122 开工前、由 step-fixture 实测）：step `3 failed, 6 passed`；worker `4 failed, 10 passed`。

## 6. 未解决项与风险（均非本任务可改，供 LEAD 决策）

1. **空行夹具会静默绿**：`base.py:203-204` 对 `rows` 为空直接返回 `b""`、跳过 `_require_schema`。集成里若某用例恰好没有数据行，它不会暴露「计划缺冻结 schema」。建议：给「封块前就必须有 schema」的路径加一条最小回归（例如 `payload_bytes([], None)` 的期望语义要写清），或让空块也校验 schema 是否声明。
2. **`test_bus_wiring.py:91-101 _chunk()` 是假物化替身**（预置 `payload=b"x"*size`、无 `schema`，`read_spec={"table":"t"}` 无 `row_schema`）。它**本来就不该走编码器**，所以不需要冻结构造；但它是「无 schema 也能绿」的合法反例——若将来有人把它改成 `.seal()`，会立刻因缺 schema 报错。已在 §1 表外单列，避免后续误判为漏改。
3. **`_plan_row_schema` 静默降级**：`dfc/runtime/step/runner.py:180` 对 `transform.input_schema` 用 `from_platform_schema`，遇到 `RowCodecError` 直接 `return None`，不记日志、不报错；若计划同时缺 `read_spec.row_schema`，错误会推到 connector 侧才以「封块缺少冻结行 schema」出现，排查成本高。建议后续在 `_plan_row_schema` 里 `log.warning` 带上原始 `RowCodecError.code`（属实现改动，未做）。
4. **5 条非 schema 红点（他人在办）**：
   - `test_l4_prepared_pipeline.py::test_prepared_event_records_receipt`（`:405` 断言 receipt 的幂等键列表不相符）、`::test_old_epoch_is_fenced`（`:591` 旧 epoch 的 prepared 事件仍 `accepted: true`，期望 409）——epoch/lease fencing 类。
   - `test_resource_input_child_e2e.py::test_full_execution_with_frozen_inputs_succeeds`（`:391` 子进程 `returncode=1`、`stderr=None`）、`::test_tampered_artifact_fails_the_step`（`:513` 期望「校验未通过」，实际 `ApiError: 执行期资源输入清单与本步骤的绑定证据不一致（请重新开始这次执行）：清单缺少冻结集的清单摘要`；抛点 `dfc/runtime/step/resource_input.py:172`）、`test_resource_materialize_exec.py::test_register_lease_input_materializes_without_update`（同「清单缺少冻结集的清单摘要」）——D-210 清单摘要类（task-125 / LEAD）。
5. 无害噪声：Windows 下子进程输出以 GBK 解码，出现 `UnicodeDecodeError: 'gbk' codec can't decode byte 0xa6 in position 539`（仅 `PytestUnhandledThreadExceptionWarning`，不影响结果）。建议后续给子进程读取加 `encoding="utf-8", errors="replace"`。

## 7. 未执行项

- 未跑全量集成（用户明确要求）；未跑 `tests/unit`（不在本任务范围，且我未改实现）。
- 未做 git 任何写操作（仓库规则）。
- 未修改 `dfc/**`（含 §4 的实现缺陷）——由 LEAD 落盘。
