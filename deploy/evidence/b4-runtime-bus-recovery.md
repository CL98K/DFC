# B4 运行时 / 总线 / 恢复批次证据

- 审计来源：`docs/impl/full-repository-audit-2026-12-06.md` §2（R01）、§12（R09–R19 P1 部分）、§13（O01–O09）。
- 工作方法：每条先写必红用例（记录真实失败串），再最小修复，再跑该用例与邻接。
- 测试环境：`DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_test9_b4b`；本机 Python（无 venv）；`-o addopts=` 关闭仓库默认 `-x`/覆盖率参数。
- 未执行：`commit` / `push`；未修改 `docs/**`（本批次仅在 `docs/impl/文档与实现差异.md` §5 追加一行索引）。

## 0. 汇总

| 编号 | 结论 | 新增/相关测试 |
| --- | --- | --- |
| R01 | 已修 | `tests/unit/test_b4_bus_inputs.py`（3） |
| R09 | 已修 | `tests/unit/test_b4b_extract_requires_frozen_schema.py`（4）、`tests/unit/test_b4_read_schema_fallback.py`（6）、`tests/integration/test_b4_extract_schema_gap.py`（2） |
| R10 | 已修 | `tests/unit/test_b4_transport_eof.py`（4） |
| R11 | 已修 | `tests/unit/test_b4b_transform_output_edges.py`（10） |
| R12 | 已修 | `tests/unit/test_b4_frozen_read_published.py`（3） |
| R13 | 已修 | `tests/unit/test_b4_publish_checkpoint.py`（4） |
| R16 | 已修 | `tests/integration/test_b4_build_intent_fence.py`（4） |
| R17 | 已修 | `tests/unit/test_b4_stage_candidates.py`（2）、`tests/integration/test_b4_stage_apply_fence.py`（2） |
| R18 | 已修 | `tests/unit/test_b4b_sink_effect_target.py`（4）、`tests/integration/test_exec_failure_boundary.py` |
| R19 | 已修 | `tests/unit/test_b4b_lookup_resolver.py`（6） |
| O01 | 已修 | `tests/unit/test_b4_redis_paging.py`（2） |
| O02/O03 | 已修 | `tests/unit/test_b4_kafka_assign_ack.py`（4） |
| O04 | 已修（Router 覆盖值）；声明列缺失仍开放 | `tests/unit/test_b4_router_types.py`（6） |
| O05 | 已修 | `tests/unit/test_b4_match_literal_pattern.py`（4） |
| O06 | 已修（file 流式读）；mongodb 部分不在本批范围 | `tests/unit/test_b4_parquet_streaming.py`（2） |
| O07 | 已修 | `tests/unit/test_b4b_sql_keyset.py`（4） |
| O08 | 已修 | `tests/unit/test_b4_bridge_fingerprint.py`（3） |
| O09 | 已修（运行期 + 受理侧冻结 + 派工闸门） | `tests/unit/test_b4_operator_eval_context.py`（9）、`tests/unit/test_b4_expr_clock_rng.py`（4）、`tests/integration/test_exec_eval_context.py`（5） |
| R14/R15 | 已修 | `tests/unit/test_b4b_supervisor_fence.py`（3）、`tests/unit/test_b4b_ipc_loop.py`（3） |
| B14–B18 | 未处理（同文件已被其他成员修改，见 §剩余风险） | — |

聚合实测（全部本机真跑）：

| 命令 | 结果 |
| --- | --- |
| `pytest tests/unit/test_b4_*.py -o addopts= -q`（13 文件，排除 `test_b4_operator_eval_context.py`） | **47 passed in 3.43s** |
| `pytest tests/unit/test_b4b_transform_output_edges.py test_b4b_lookup_resolver.py test_b4b_extract_requires_frozen_schema.py test_b4b_sink_effect_target.py test_b4b_sql_keyset.py test_b4b_supervisor_fence.py test_b4b_ipc_loop.py test_b4_operator_eval_context.py` | **43 passed in 11.60s** |
| `pytest tests/unit -k "b4 or bus or transport or dispatch or placement or supervisor or runner or plan or lookup or eval_context or operator or expr or chain" -o addopts= -q` | **1251 passed, 8 skipped, 3675 deselected in 30.15s** |
| `pytest tests/integration/test_runtime_step.py test_exec_eval_context.py test_exec_failure_boundary.py` | **22 passed in 37.38s** |
| `pytest tests/integration/test_exec_api.py test_exec_auth_scope.py` | **16 passed in 60.96s** |
| `pytest tests/integration/test_b4_build_intent_fence.py` / `test_b4_stage_apply_fence.py` / `test_b4_extract_schema_gap.py` | 4 passed / 2 passed / 2 passed |
| `--migrate-only` 三跑（库 `dfc_test9_b4_mig`） | run1 rebuild exit 0 `initialized`；run2/run3 exit 0 `ready`（列与 CHECK 均在） |

## R01 总线输入缺 `row_schema` → 首条 DATA `AttributeError`

- 调用链核实：`_open_bus_inputs()` 构造 `_BusInputs(...)`，`_BusInputs.__init__` 不设 `self.row_schema`，而 `_decode()` 要 `self.row_schema` 交给 `decode_payload`；`# type: ignore` 掩盖了属性缺失，运行到首条 DATA 才炸。
- 改动：`dfc/runtime/step/runner.py:376`（`_BusInputs.__init__` 新增 `row_schema: Any = None`）、`:385`（`self.row_schema = row_schema`）、`:437`（`decode_payload(blob, encoding, self.row_schema)`）、`:853`（`_open_bus_inputs` 传 `row_schema=_plan_row_schema(self.plan)`）、`:183-202`（`_plan_row_schema`：计划快照 `read_spec.row_schema`，缺则 `decode_payload` 明确报错）。
- 测试：`tests/unit/test_b4_bus_inputs.py` 3 例；红证据 `AttributeError: '_BusInputs' object has no attribute 'row_schema'`。
- 结果：13 文件合跑 **47 passed**。
- 剩余风险：无。

## R09 自动 extract 缺 transform schema 回退

- 调用链核实：`_open_source` 在 `read_spec.row_schema is None` 时拿「下游 transform 的入边声明」拼 schema；`build_plan` 同样回退。权威依据是 `dfc/services/exec/chunks.py:279-291 _source_row_schema`（源块 schema 只能来自发布快照冻结值）。
- 改动：`dfc/runtime/step/runner.py:794-806`（删回退，抛 `ConnError("encoding", …)`）；`dfc/runtime/worker/placement.py:471`（注释）、`:584`（`PlacementError("schema_unknown", …)`）。
- 测试：`tests/unit/test_b4b_extract_requires_frozen_schema.py` 4 例（用 `git show HEAD:` 旧源码动态装载证明 HEAD 会 `FABRICATED` / `row_schema=None`）、`tests/unit/test_b4_read_schema_fallback.py` 6 例、`tests/integration/test_b4_extract_schema_gap.py` 2 例。
- 结果：**4 + 6 + 2 passed**。
- 剩余风险：无（这是收紧，旧快照缺 `read_spec.row_schema` 的执行会失败而非猜 schema）。

## R10 HDR_KIND 与后端 EOF 判断不符

- 调用链核实：生产者写 `headers["chunk_kind"] == "EOF"`，`local_backend._eof`/`nats_backend.publish` 却读 `headers["kind"]`，永远不等 → 后端记不住 EOF 序号。
- 改动：`dfc/runtime/transport/protocol.py:283 is_eof_message(headers)`（同时认 `chunk_kind`/`kind`、大小写与 `Chunk.is_eof` 口径）；`dfc/runtime/transport/local_backend.py:411`、`dfc/runtime/transport/nats_backend.py:739` 改用它；`dfc/runtime/step/runner.py:417`（`_decode` 从 `HDR_KIND` 取 kind，缺省 DATA，EOF 分支不再当数据块解）。
- 测试：`tests/unit/test_b4_transport_eof.py` 4 例；红证据：EOF 后 `eof()` 返回 `None`。
- 结果：**4 passed**。
- 剩余风险：真实 NATS 未连（本机无 broker），只用内存/桩后端验。

## R11 transform 只写 sink/ledger 不发布 DATA

- 调用链核实（修复前）：`runner._run` 的 `for index, out in enumerate(outputs)` 只做 `_write_sink` + `record_sink_effect` + `_record_digest`，不 publish、不发 EOF；`supervisor._prepare_bus` 只 provision 上游边与 `plan.source is not None` 的本步边 → 下游 `TransportError("unknown_subject")` 或直接饿死。
- 合同（LEAD m01365）：只发**已声明**输出到冻结边；声明与冻结边缺失/多出/顺序不一致按**入口拒绝**；禁自动推断补边。
- 改动：
  - `dfc/runtime/transport/protocol.py:34 OUTPUT_EDGE = "out"`（放置期与运行期共用，原先是 `runner.py` 里的局部常量）。
  - `dfc/runtime/step/plan.py:348 output_edges: list[str] = field(default_factory=list)`。
  - `dfc/runtime/worker/placement.py:218 declared_output_edges(snapshot, step_id, execution_id)`：load 步骤恒 `[]`；`topic_out` 有声明而出边缺失 → `PlacementError("output_edge_missing", …)`；出边存在而 `topic_out` 为空（未声明）→ `PlacementError("output_undeclared", …)`；否则返回 `[subject_for(execution_id, step_id, OUTPUT_EDGE)]`。`:566` 写入 `StepPlan.output_edges`。
  - `dfc/runtime/worker/dispatch.py:107-110`（`plan_to_json` 带 `output_edges`）、`:173`（`plan_from_dict` 还原；R11 之前的旧计划 JSON 无此键 → 空列表）。
  - `dfc/runtime/step/runner.py:993 _publish_headers(...)`（从 `_publish_source_block` 抽出，统一 HEAD 常量）、`:1014 _publish_output_blocks(outputs)`、`:1041 _publish_output_eof()`（EOF chunk_id = `f"{plan.partition_id}-eof"`）；`_run` 接线 `:680`（sink 落定后发布每块）与 `:696`（输入循环结束后发本步出边 EOF，在 `record_log("取块结束")` 之前）。
  - `dfc/runtime/worker/supervisor.py:546-556`：按 `plan.output_edges` provision；旧格式计划（无该字段）且 `plan.source is not None` 时仍 provision 自己的 out 边，避免升级瞬间老计划打不通。
- 测试：`tests/unit/test_b4b_transform_output_edges.py` 10 例——计划往返、`declared_output_edges` 的四条判定、`_publish_output_blocks` 每块一条、EOF 一条、无声明边时不发、`bus is None` 时不发、`_prepare_bus` 只 provision 声明边 / 无声明时不 provision。红证据：`AttributeError: 'StepRunner' object has no attribute '_publish_output_blocks'`。
- 结果：**10 passed**（含在 43 passed 的批次内）。
- 剩余风险：
  1. `topic_out` 目前是「声明标记」，真正 wire subject 由 `protocol.subject_for` 决定；两者若将来分叉需重新裁决（当前 `placement` 只校验显式性，不校验字面值）。
  2. 「声明与冻结边顺序不一致」在单出边情形下不可触发；多出边需要发布快照先支持一步多出边（现快照一步只有一条 `out` 边）。
  3. 旧格式计划兼容分支是过渡措施，`use_bus`/`require_bus` 打开后应删除。

## R12 冻结读不限 PUBLISHED、任意 EOF 即 sealed

- 调用链核实（修复前）：`read_frozen_inputs` 读块不过滤 `state`，`sealed` 只要存在任意 EOF 行即为真 → `PREPARED`（等 PubAck）的块与 EOF 被下游读到，绕过「首次发布之后才允许下游读」。
- 改动：`dfc/runtime/step/store.py:660-668`（块读加 `state = STAGE_PUBLISHED`）、`:653-659`（`sealed` 只在 `state = STAGE_PUBLISHED` 的 EOF 上成立）、`:40`（`STAGE_PUBLISHED = "PUBLISHED"`，与 `CHECK(state IN ('PREPARED','PUBLISHED'))` 对齐）；`dfc/runtime/step/store.py:669-676`（`not rows and after_ordinal < 0 and not sealed` → 明确报「还没有冻结块」）。
- 测试：`tests/unit/test_b4_frozen_read_published.py` 3 例（PREPARED 块不可见、PREPARED EOF 不 sealed、PUBLISHED 后可见且 sealed）。
- 结果：**3 passed**。
- 剩余风险：无。

## R13 checkpoint 返回值丢弃、误报 bus_gap

- 调用链核实（修复前）：`source_publish_checkpoint` 的返回值被丢弃，`self.publish_checkpoint` 永远是 `{}`；重复确认同一 chunk（broker 去重）被当成 `bus_gap`。
- 改动：`dfc/runtime/step/runner.py:961-964`（`checkpoint = await store.source_publish_checkpoint(...)`、`self.publish_checkpoint = dict(checkpoint or {})`）、`:935-945`（同一 msg_id 去重路径不再报 `bus_gap`；`:522-525` 字段注释）。
- 测试：`tests/unit/test_b4_publish_checkpoint.py` 4 例。
- 结果：**4 passed**。
- 剩余风险：无。

## R16 build_consumer 无 owner/epoch/lease fence

- 调用链核实（修复前）：`publish_package` 直接写包/版本/模型头，不校验构建 intent 的 `attempt`；`fail_version` 无条件改状态 → 被接管的旧构建仍能落库。
- 改动：`dfc/runtime/worker/build_consumer.py:97`（`publish_package` 新增 `intent_id` / `attempt`）、`:106-160`（同一事务第一条语句即意图围栏 `WHERE id=%s AND attempt=%s AND state='running'`，被接管则整笔回滚并抛 `IntentError("intent_lost")`）、`:197`（`fail_version` 同样带 `intent_id`/`attempt` 围栏并返回 `bool`）、`:360`（收尾处 `intent_lost` 检查）。
- 测试：`tests/integration/test_b4_build_intent_fence.py` 4 例；红证据 `TypeError: fail_version() got an unexpected keyword argument 'intent_id'`。
- 结果：**4 passed**。
- 剩余风险：`fail_version` 的围栏在并发 takeover 与崩溃恢复叠加时才真正竞态，本批只用顺序用例复现；压测未做。

## R17 过滤无候选必需 step；CAS 结果被忽略、分节点提交、失败不撤 pointer

- 改动：
  - `dfc/runtime/worker/stage_policy.py:564-575`（必需 step 无候选 → `candidate_not_ready`，不再「少一个成员也 admitted」）、`:119 REASON_CANDIDATE_NOT_READY`、`:294-320`（structural 与 eligible 容量分开）。
  - `dfc/runtime/worker/reservation.py:901-930`（`stored = await stage_admission.record_decision(...)`，并 `ctx["stored"]`）、`:927-939`（CAS 落空即跳过授租，不再拿旧修订的 assignment 去占租）、`:971-996`（失败先 `dispatch.requeue_step(pointer)` 退指针，再 `release_stage`，最后把决议退回 `waiting`）。
- 测试：`tests/unit/test_b4_stage_candidates.py` 2 例、`tests/integration/test_b4_stage_apply_fence.py` 2 例。
- 结果：**2 + 2 passed**。
- 剩余风险：多节点同时授租的并发压测未做；`record_decision` 返回空 dict 的语义依赖 `stage_admission` 实现（本批读代码确认，未改）。

## R18 sink 效果回执无目标身份 / 未知效果可重放

- 调用链核实：只按「chunk + 摘要」记回执，同一 chunk 换目标库/表无法分辨；sink 写超时被记为可重试 `network` 错误 → 可能重复写。
- 改动（`dfc/runtime/step/runner.py`）：`_SECRET_KEYS`、`_unknown_effects: set[tuple[str, str]]`、`_effect_identity(chunk)`、`_effect_target()`（`{ds_type, ds, table, mode, match_keys}`，ds 里过滤密钥）、`_sink_effect_receipt(chunk, cost_ms)`、`_mark_effect_unknown(chunk, *, phase)`（写 `store.EFFECT_BLOCKED_UNKNOWN`）、`_effect_key` 摘要纳入 target；超时 kind 由 `network` 改为 `unknown` 并禁重放。
- 测试：`tests/unit/test_b4b_sink_effect_target.py` 4 例（红证据 `AttributeError: 'StepRunner' object has no attribute '_unknown_effects'`）；`tests/integration/test_exec_failure_boundary.py::test_sink_write_timeout_fails_step_without_retry` 断言同步为 `kind == "unknown"` / `retryable is False`（合同收紧，非放宽）；`tests/integration/test_runtime_step.py` 增 `target_receipt` 断言。
- 结果：**4 passed**、集成 **22 passed**。
- 剩余风险：
  1. `store.record_sink_effect` 是 `ON CONFLICT ... DO NOTHING` 且返回 `None`，目前没有「按幂等键对账 → 转 SUCCEEDED / KNOWN_FAILED」的运行期路径；`EFFECT_BLOCKED_UNKNOWN` 只能靠人工/运维收敛。
  2. `_unknown_effects` 是进程内集合，进程重启后丢失（持久事实在 `dfc_step_effect`）。

## R19 链未传 mounted inputs / lookup resolver

- 调用链核实：`runner._compile_chain` 只调 `compile_chain(plan.operators, plan.build_schema())`；`chain.run(..., lookup=None)` 支持注入，但 `compile_chain`/`run_chain_batches` 从不带 lookup；`builtin.py:534 LookupOp.run` 在 `lookup is None` 时抛 `OperatorError("rejected", "lookup 需要注入维表解析器（算子本身不做 IO）")`；全仓无维表 resolver 实现 → 声明了 lookup 的模型要么跑到一半才炸，要么被调用方当空维表跑。
- 合同（LEAD m01365）：只在「准备完成且 resolver 存在」时执行；缺失必须明确失败，不能当空结果；要覆盖「缺失」和「空结果」两条路径。
- 改动：
  - `dfc/runtime/operators/chain.py:36`（`OperatorChain.lookup: Callable[..., Any] | None = None`）、`:65 requires_lookup`、`:85`（`resolver = lookup if lookup is not None else self.lookup`，逐算子传 `lookup=resolver`）、`:128-149`（`compile_chain(specs, input_schema, *, lookup=None)`、`run_chain_batches` 回退 `chain.lookup`）。
  - `dfc/runtime/step/runner.py:506`（`StepRunner.__init__(..., lookup_resolver=...)`）、`:520`（`self.lookup_resolver`）、`_compile_chain` 内 `compile_chain(..., lookup=self.lookup_resolver)` 与「`chain.requires_lookup` 且无 resolver → `OperatorError("rejected", …)`」。
- 测试：`tests/unit/test_b4b_lookup_resolver.py` 6 例：resolver 透传到算子、`requires_lookup` 判定、`compile_chain(lookup=)` 生效、链声明 lookup 但无 resolver → 开跑前失败（缺失路径）、resolver 返回空映射 → 走 `LookupOp` 既有的未命中语义（空结果路径，与本步失败区分）、无 lookup 的链不受影响。红证据：`TypeError: compile_chain() got an unexpected keyword argument 'lookup'`、`AttributeError: 'OperatorChain' object has no attribute 'requires_lookup'`、`TypeError: StepRunner.__init__() got an unexpected keyword argument 'lookup_resolver'`。
- 结果：**6 passed**；`-k "... or lookup"` **1046 passed, 3 skipped**。
- 剩余风险：真实维表 resolver 全仓无实现，`StepRunner.lookup_resolver` 目前只能由调用方（`dfc/runtime/worker/supervisor.py`）注入；「谁提供 resolver（资源层？维表快照？）」「mounted inputs 由谁装配」属需设计裁决。

## O01 Redis SCAN 页内键被丢

- 改动：`dfc/runtime/connectors/redis.py:262-300`（`pending` / `page_cursor`：块在页中间被行数/字节上限截断时，剩余键留到下一块，并从该页入参游标重扫，不再随游标前进丢掉）；`:239-262`（probe 路径同一 `scan` 语义）。
- 测试：`tests/unit/test_b4_redis_paging.py` 2 例（页 [a,b,c]、`block_rows=1` 必须产出 3 块再 EOF）。红证据：修复前只产 `a` 后 EOF。
- 结果：**2 passed**。剩余风险：真实 Redis 未连接（用假客户端）。

## O02 / O03 Kafka assign 覆盖与 Future 错误未观察

- 改动：`dfc/runtime/connectors/kafka.py:274`（一次性 `consumer.assign(ordered)`，不再每分区 `assign([tp])` 覆盖）；`:563-574`（`send()` 返回的 Future 逐个 `future.get(timeout=max(query_timeout, 30))`，失败即抛，不再把 ACK_FAILED 算成 `rows_written`）。
- 测试：`tests/unit/test_b4_kafka_assign_ack.py` 4 例（两分区 seek 都成功；ACK_FAILED → 抛错且不计数）。
- 结果：**4 passed**。剩余风险：真实 broker 未连；不声称「真实丢 ACK 已复现」。

## O04 Router 未知字段 / 输出类型

- 改动：`dfc/runtime/operators/builtin.py:641-645`（`router.map` 的键必须在虚拟表内，未知字段 `reference_error`）、`:694-720`（覆盖值按目标列声明校验：`UNDEFINED` → `reference_error`；`None` 进 `nullable=False` 列 → `type_error`；其余过 `check_value`）。
- 测试：`tests/unit/test_b4_router_types.py` 6 例（错类型、int 列写文本、null 进非空列、null 进可空列、UNDEFINED、类型匹配放行）。
- 结果：**6 passed**。
- 剩余风险（需设计裁决）：`dfc/runtime/operators/types.py:288-301 decode_row` / `:141-142 check_value` 仍不校验「声明列缺失」与「非空列收到 None」——`Field` 没有 `required` 概念，Router 点路径已按列声明拦截，但其它算子的行入口没有统一闸门。是否要在 `decode_row` 层强制需要口径确认。

## O05 filter 0 保留行 / collections literal pattern

- 改动：`dfc/runtime/operators/builtin.py:311-325`（filter 只保留真值行：`UNDEFINED`/`None`/`False` 一律丢行，符合 C.2.5「undefined 视为假」）；`dfc/runtime/operators/exprfuncs/collections.py:138-174`（literal 模式断言改为编译期不越界约束，动态 pattern 由运行期 `re` 语义处理）。
- 测试：`tests/unit/test_b4_match_literal_pattern.py` 4 例。
- 结果：**4 passed**。剩余风险：未执行恶意正则，不报 ReDoS/RCE。

## O06 file 全读 / mongodb 超时

- 改动：`dfc/runtime/connectors/file.py:329-340`（`pq.ParquetFile(path).iter_batches(batch_size=PARQUET_BATCH_ROWS)` 取代 `pq.read_table`：probe/describe 只要一行也不再吃下全文件）。
- 测试：`tests/unit/test_b4_parquet_streaming.py` 2 例。
- 结果：**2 passed**。
- 剩余风险：`dfc/runtime/connectors/mongodb.py:217-271`（ObjectId 游标类型、`:61-90` 无查询/socket 超时）**不在本批文件范围**（LEAD 只给到 `{redis,kafka,file}.py`），保持现状待裁决。

## O08 bridge fingerprint 只非空、输出 schema 缺失允许

- 改动：`dfc/runtime/operators/bridge.py:151-159`（`fingerprints` 必须是对象，`REQUIRED_FINGERPRINTS` 缺项或不是 64 位十六进制摘要 → `FrozenError("artifact_broken", …)`）、`:206-210`（`_schema_from_json`：`input_schema`/`output_schema` 为 `None` 直接报错，不再「缺失就跳过对账」）。
- 测试：`tests/unit/test_b4_bridge_fingerprint.py` 3 例。
- 结果：**3 passed**。剩余风险：`dfc/runtime/operators/capabilities.py:162-175` 深度 > 6 的字段仍跳过（属 capabilities 合同，未在本批改）。

## O09 求值上下文（$random/$shuffle/$now 可重放）

- 合同依据：`docs/design/数织云DFC架构设计.md:712/714/716/718`——受理时原子冻结 `{version, clock_ms, seed_hex(32B), rng_algorithm}`；身份 `["dfc-eval-context-v1", step_id, operator_instance_id, input_edge_id, chunk_id, row_ordinal, field_id, call_path]`；`K = HMAC-SHA256(seed, JCS_UTF8(identity))`。
- 运行期改动：`dfc/runtime/operators/exprfuncs/nondeterministic.py`（`_HmacCounterRandom`、`_Snapshot`、`_identity_of`、`entropy_source`）；`dfc/runtime/operators/expr.py`（`Expression.eval(..., seed_hex=, eval_identity=, call_path=)`、`_Closure.invoke` 继承调用路径、`@dataclass(frozen=True) EvalExecution` 含 `replayable`/`from_frozen`/`with_operator`/`identity`/`context_kwargs`）；`chain.py` `run(..., evaltx=)`；`builtin.py` 13 个算子 `run(..., evaltx=None)` + `_eval_kwargs`；`plan.py StepPlan.eval_context`；`dispatch.py` 往返；`runner.py::_eval_execution`。
- 受理侧改动：新增 `dfc/services/exec/eval_context.py`（`new_eval_context`/`is_complete`/`dispatch_context`/`for_step`/`EvalContextError`/`ALLOW_LEGACY_ENV="DFC_ALLOW_LEGACY_EVAL_CONTEXT"`）；`dfc/store/schema/delta.sql` 增 `dfc_execution.eval_context jsonb` + CHECK + COMMENT；`dfc/services/exec/execution.py:795-821 _create_execution` 与 `dfc/services/release/release.py::request_run` 在受理事务内同写；`dfc/runtime/worker/placement.py:130 _execution_row` SELECT 带列、`:514-524` 在 `_step_row` 之前闸门（缺 context → `PlacementError(kind)` 拒绝派工）；`runner.py::_note_eval_fallback` 对无 context 的历史执行记 `warning`「不可重放」。
- 测试与红证据：
  - `tests/unit/test_b4_operator_eval_context.py` 9 例（黄金向量：seed `"00"*32` + 身份 `[…,"s1","o1","e1","c1","0","f1",[]]` → `$random()` = `1194758949503839/9007199254740992`；`clock_ms=1700000000123` → `$now() == "2023-11-14T22:13:20.123Z"`；同 seed 不同 chunk 序列不同；同一执行同输入逐位可重放）。红：`ImportError: cannot import name 'EvalExecution'`。
  - `tests/integration/test_exec_eval_context.py` 5 例：受理写入、派工读并下发、**新执行缺 context 拒绝派工**（`EvaluationContextMissing` 口径，无静默 fallback）、历史执行仅在 `DFC_ALLOW_LEGACY_EVAL_CONTEXT=1` 时放行且带不可重放标记、两 execution 序列不同。红：`column "eval_context" of relation "dfc_execution" does not exist`、`AttributeError: 'NoneType' object has no attribute 'fetch_one'`。
- 结果：**9 + 5 passed**；`-k "operator or expr or chain or runtime"` **1016 passed, 3 skipped**。
- 剩余风险 / 需设计裁决：
  1. `rng_algorithm` 取 `"hmac-sha256-counter-v1"`（与设计文档一致、运行期校验只认此值）；LEAD 口头描述为 `"hmac-sha256-counter"`，若以口头版为准需同步改运行期校验与已有冻结 context（未擅自改）。
  2. `DFC_ALLOW_LEGACY_EVAL_CONTEXT` 是过渡开关，何时下线、是否只在演练库开启，需裁决。
  3. `resolve` 时校验 `version==1` 与 `is_complete`，但历史执行若 `eval_context` 为非法结构只能整步失败，无「部分重放」路径（按合同应拒绝）。

## 剩余风险（批次级）

1. **R11 多出边**：发布快照 `dfc/services/release/release.py::_build_snapshot` 目前一步只产一条 `out` 边，`declared_output_edges` 的「顺序不一致」判定在单边情形不可触发；若要多出边需先扩快照。
2. **R19 resolver 提供方**：`StepRunner.lookup_resolver` 无默认实现，`supervisor` 未注入 → 生产路径上声明 lookup 的模型会以 `rejected` 失败（合同要求的明确失败），但功能未打通，需裁决由资源层还是维表快照提供。
3. **R18 未知效果收敛**：无运行期对账路径，`EFFECT_BLOCKED_UNKNOWN` 需人工处理。
4. **O04 行入口**：`types.decode_row`/`check_value` 不校验声明列缺失与非空列的 None，除 Router 外的算子行入口无统一闸门（需口径确认）。
5. **真库/真中间件覆盖**：Redis/Kafka/Parquet 用假客户端与小文件验证；NATS 只有桩。真实 Redis/Kafka/broker 未连。
6. **B14–B18 未处理**：核实时发现 `dfc/services/operator/operator.py`、`dfc/services/model/model.py`、`dfc/services/publication/gate.py` 在工作树中已有其他成员未提交的修改，为避免并发写冲突未动，交回 LEAD 归属确认。
7. **测试库隔离**：共享库 `dfc_test9` 有其他成员并发 `TRUNCATE`，本批集成测试统一用 `dfc_test9_b4b`，且要求逐文件单跑。

## §4.2.1 / §4.2.2 模型 I/O 合同（`spec.structure` + `spec.mapping`，运行期与冻结）

**分工**：声明级校验（版本、分支互斥、成员/映射重叠、能力门禁）由 `dfc/services/model/io_tree.py`（B3）负责；本批只在 `dfc/runtime/**` 与 `dfc/build/**` 补「执行 + 冻结」两侧，不重复实现声明校验。

| 位置 | 内容 |
| --- | --- |
| `dfc/runtime/io_adapter.py` | `check_value`（严格树校验：缺/多成员、tuple 长度、类型、nullable，深度 64 根计 1）、`adapt_input`（table=行内零基 index；json one=整值一行；json many=沿 `record_path` 的 sequence 逐元素成行并保序）、`adapt_output`（table 二维行；json one 必须恰好一行；json many 逆路径组装修回）、`io_contract_digest`（只覆盖 structure+mapping）、`io_wiring`（构建期产出冻结条目）。 |
| 预算（§4.2.2） | `MAX_MEMBERS=1024`、`MAX_TYPE_NODES=16384`、`MAX_KEY_BYTES=1 MiB`、`MAX_DOCUMENT_BYTES=8 MiB`、`MAX_WORKING_SET_BYTES=64 MiB`、`MAX_DEPTH=64`；全部在**分配之前**计数（`value_bytes`/`check_document_budget`/`check_structure_budget`），超限 413。 |
| 错误码矩阵（§4.2.1） | `PUBLIC_CODE`：`io.structure_invalid`/`io.mapping_invalid`→400 `common.bad_param`；`io.unsupported`→422 `model.io_unsupported`；`io.value_mismatch`/`io.path_missing`/`io.cardinality`→422 `model.io_value_invalid`；`io.budget_exceeded`→413 `model.io_budget_exceeded`；`IoAdapterError.data` 只给 `{node_id, field, path}`，不带业务值。 |
| `dfc/build/compiler.py` | `io_contract.io_wiring` 冻结每节点 `{node_id,node_type,kind,cardinality,record_path,columns,structure,mapping,digest}`；`IoAdapterError` → `CompileError(_COMPILE_IO_KIND[...])`：形状/映射 `bad_io_mapping`、能力 `io_unsupported`、预算 `io_budget_exceeded`。映射变化改 `fp_source`/`package_id`，纯布局不变。 |
| `dfc/runtime/step/io_binding.py` | 执行期取用层：`bindings_by_node`/`binding_for`（缺声明 → `io_binding_missing`，不猜映射）/`rows_in`/`value_out`；连接器只需一行接线。 |

**验证（真实命令）**

| 命令 | 结果 |
| --- | --- |
| `python -m pytest tests/unit/test_b4b_io_adapter.py tests/unit/test_b4b_io_mapping.py tests/unit/test_b4b_io_binding.py tests/unit/test_b4b_io_budget.py tests/unit/test_b4b_io_wiring_build.py` | 46 passed |
| `python -m pytest tests/unit -k "b4 or io_tree or io_mapping or io_wiring or io_budget or io_binding or lookup"` | 273 passed, 8 skipped, 4915 deselected |
| `DFC_TEST_DB=dfc_test9_b4g pytest tests/integration/test_model_restore_digest.py tests/integration/test_lineage_backfill.py` | 19 passed |

**剩余（未做 / 不属本写域）**

1. 连接器接线：`dfc/runtime/connectors/mongodb.py`（唯一有「文档边界」的连接器，`read_chunks` 逐 document）不在本批写域，需其 owner 调 `io_binding.binding_for(...)` + `rows_in`/`value_out` 一行接线；`file.py` 的按行/整文件读取同样待判边界口径。
2. `LOOKUP_RESOLVER_WIRED` 仍是 `False`：真实维表索引（`dfc/runtime/resources/materialize.py:21` `indexes` 为空）与 resolver 实现属资源层，未接通前 lookup 类声明在发布期被拒（fail-closed，符合合同）。
3. `tests/integration/test_publication_api.py` 8 例失败**不是本批引入**：`dfc/services/model/io_tree.py:785/826`（B3）要求输入/输出必填 `structure+mapping`，而这些 fixture 仍只写 `spec.fields` → 400 `common.bad_param`。需由 fixture owner 补声明或由设计裁决是否对旧模型保留只读兼容。
4. table 输入的「首张 vtable 取映射列」已由 B3 在 `dfc/services/model/model.py:1722/3056/3169`（`io_tree.mapping_columns`）完成，本批不重复。
