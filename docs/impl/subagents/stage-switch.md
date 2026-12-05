# 派工切换 `stage_fifo_fit_v1`（task-112）实施报告

- 任务：把调度器派工路径从 `first_fit` 切到设计冻结策略 `stage_fifo_fit_v1`（`docs/design/数织云DFC架构设计.md:1182-1221`、`docs/design/接口契约.md:1288`），并保留 `first_fit` 回退。
- 范围外（需另行授权）：`docs/design/**`、`docs/impl/文档与实现差异.md`、web 端、生产服务重启、git 操作。
- 本轮未触发的动作：任何 git 写、任何生产库写入（只写 `dfc_test_stage_sw` 测试库）、生产服务重启。

## 1. 条款 → 现状 → 交付 → 证据

| 条款 | 要求 | 本轮交付 | 证据（可复现） |
| --- | --- | --- | --- |
| `docs/design/数织云DFC架构设计.md:1182-1196` | 公平单位是已就绪 stage；`admission_seq` 首次满足外部屏障时持久化；排序 `(admission_seq, execution_id, stage_id)`；keyset 分批扫描到队尾重开 | 准入队列（`dfc_stage_admission`）由派工驱动入队；`reservation.dispatch_stage_steps` 用 `(admission_seq, execution_id, stage_id)` 严格大于游标分批扫描，不足一批即 `next_cursor = CURSOR_START` 从队头重开 | `tests/integration/test_stage_policy_wiring.py::test_admission_cursor_advances_then_wraps` |
| 同上 :1197-1204 | 三容量判定（structural / eligible / available）+ Dinic 最大流，等于驻留 step 数才可行 | 直接复用既有纯函数 `stage_policy.solve_stage`（`dfc/runtime/worker/stage_policy.py:552`），派工只负责喂 `StageFacts/NodeFacts` 并持久化决议 | `::test_dispatch_admits_stage_and_records_decision`、`::test_dispatch_defers_structurally_infeasible_stage`、`::test_dispatch_splits_stage_across_nodes` |
| 同上 :1205-1211 | 整装优先、60s `colocate_deadline` 不后移、拆分目标字典序 + 单步移动、最多 4096 次检查、预算耗尽 ≠ 无解 | `SolveOptions(defer_on_budget=True)` 让预算耗尽落 `search_deferred` 而非 `capacity_infeasible`；deadline 由 `record_decision` 的 `COALESCE(colocate_deadline, …)` 首次固定 | `tests/unit/test_stage_policy.py`（既有，纯函数）+ `::test_dispatch_splits_stage_across_nodes` |
| 同上 :1212-1216 | 老任务保护：等待 ≥60s 且 deadline 过才成候选；结构上不能整装时免 deadline 门禁；全平台至多一个 owner；保护不是 reservation、不建 lease | `reservation.dispatch_stage_steps` 用 `select_protection_owner` + `dfc_policy_control`（单例行）复算 owner，切换时 `acquire_protection`，失效时 `release_protection`；owner 作为 `SolveOptions.protection_owner` 传入求解器 | `::test_protection_owner_blocks_newer_execution`（`protection_owner_execution_id=sw-old`、恰 1 行 `protected=true`、老执行拿满、新执行 `slots_busy`） |
| 同上 :1217-1221 | 求解在计算 worker 内、不在主 tick 同步求解；最多一个活动求解；快照失效 → `search_deferred` 并推进 keyset | **未闭合**：当前仍在 `_tick` 内同步调用 `solve_stage`（见 §4 未做清单） | — |
| `docs/design/接口契约.md:1288-1291` | 每 stage `scheduling={policy_version,phase,reason,ready_at,colocate_deadline,protected,protection_revision,decision_revision,decided_at,assignment}`；纯读不跑求解器 | 派工把每条决议写回 `dfc_stage_admission`（`record_decision`，CAS `decision_revision`），列与闭集 reason/phase 已存在 | `::test_dispatch_admits_stage_and_records_decision`（`phase='reserved'`, `reason='ready'`, `assignment_json={step:node}`） |
| `docs/design/部署与运维.md:148` | 调度常量为版本化算法常量，**不增环境变量/在线覆盖**；不支持的旧版本标未就绪并告警，不静默套新策略 | 开关是代码级显式参数：`stage_policy.resolve_policy_version()`（模块导入即求值，未知值抛 `PolicyError` 拒启动）+ CLI `--stage-policy`；**未新增任何环境变量** | `python -c "from dfc.runtime.worker import stage_policy; stage_policy.resolve_policy_version('nope')"` → `PolicyError: unsupported stage policy 'nope'; supported: stage_fifo_fit_v1, first_fit` |

## 2. 开关（策略版本）与默认值

| 项 | 值 |
| --- | --- |
| 默认策略 | `stage_fifo_fit_v1`（`stage_policy.DEFAULT_POLICY`，等于 `POLICY_VERSION`） |
| 可选回退值 | `first_fit`（`stage_policy.POLICY_FIRST_FIT`，走既有 `lease_stage_steps` 首适配路径） |
| 解析函数 | `dfc/runtime/worker/stage_policy.py:94 resolve_policy_version(value: str \| None = None)`；`dfc/runtime/worker/reservation.py:213 resolve_policy(policy=None)` |
| 进程内生效点 | `dfc/cli/scheduler.py:84 STAGE_POLICY = stage_policy.resolve_policy_version()`（导入即 fail-fast） |
| CLI 入口 | `dfc/cli/scheduler.py:127 --stage-policy`（`choices=list(stage_policy.SUPPORTED_POLICIES)`），`_serve` 里 :561 再解析一次并写入 `scheduler_ready` 事件 |
| 未知值行为 | 抛 `stage_policy.PolicyError`（`ValueError` 子类）→ 调度器拒绝启动；不静默降级 |
| 环境变量 | 无（设计禁止新增；任务书中的 `DFC_STAGE_POLICY` 因此未实现，见 §4） |

## 3. 改动文件与关键函数（file:line）

```
dfc/runtime/worker/stage_policy.py      （+ 开关解析，纯函数求解器未改语义）
dfc/runtime/worker/reservation.py       （+ 准入队列派工，既有 reserve/lease 语义未改）
dfc/cli/scheduler.py                    （派工接线 + 光标 + 事件）
tests/integration/test_stage_policy_wiring.py   （新增，7 个用例）
docs/impl/subagents/stage-switch.md     （本报告）
```

### 3.1 `dfc/runtime/worker/stage_policy.py`

| 位置 | 内容 |
| --- | --- |
| `:79` | `POLICY_FIRST_FIT = "first_fit"` |
| `:84` | `SUPPORTED_POLICIES = (POLICY_VERSION, POLICY_FIRST_FIT)` |
| `:87` | `DEFAULT_POLICY = POLICY_VERSION` |
| `:90` | `class PolicyError(ValueError)` |
| `:94` | `def resolve_policy_version(value: str \| None = None) -> str` |

`solve_stage:552`、`accumulable_target_slots:744`、`stage_fingerprint:766`、`select_protection_owner:797` 未修改。

### 3.2 `dfc/runtime/worker/reservation.py`

| 位置 | 内容 |
| --- | --- |
| `:194` | `async def candidate_node_ids(db) -> list[str]`：通过节点门禁（`status='online'`、`quota>0`、`quota_revision>=1`、非隔离）的节点，`ORDER BY id` |
| `:213` | `def resolve_policy(policy: str \| None = None) -> str`：委托 `stage_policy.resolve_policy_version` |
| `:569` | `CURSOR_START: tuple[int, str, str] = (0, "", "")`（队列游标起点） |
| `:572` | `_QUEUE_SCAN_SQL`：`WHERE phase IN ('waiting','protected') AND (admission_seq, execution_id, stage_id) > (%s,%s,%s) ORDER BY admission_seq, execution_id, stage_id LIMIT %s`；整行读（求解要 `ready_at/colocate_deadline/protected`，CAS 要 `decision_revision`） |
| `:581` | `_PENDING_STEP_SQL`：待租 step（`status='pending'`、`owner_instance_id IS NULL`、execution `queued/running`） |
| `:590/:597/:612` | `_cursor`、`_epoch`（`datetime→float`，数值直通）、`_pending_steps(db, execution_id)` |
| `:624` | `_stage_edges(snapshot, members)`：stage 内边权一律代理权重 1 |
| `:642` | `_stage_facts(*, execution_id, stage_id, members, pending, snapshot, node_ids, admission=None) -> stage_policy.StageFacts`：每 step 候选=全部候选节点；`dependency_ready`=任一成员在待租集合；准入行提供 `admission_seq/ready_at/colocate_deadline/protected/protection_revision` |
| `:673` | `_enqueue_ready_stages(db, *, nodes, node_ids, limit)`：扫待租 step → 读快照 + 既有准入行 → 对外部屏障已满足且未入队的 stage 调 `stage_admission.enqueue_admission(policy_fingerprint=stage_policy.stage_fingerprint(...))` |
| `:717` | `_owner_from_control(control)`：从 `dfc_policy_control` 还原 `ProtectionOwner` |
| `:743` | `async def dispatch_stage_steps(db, *, limit=20, lease_seconds=120.0, node_id=None, policy=None, cursor=None, now=None) -> dict \| None`：`first_fit` 直接转调 `lease_stage_steps`（补 `policy/admissions/deferred/admission_seq/step_nodes/cursor`）；否则 `load_node_facts` → `candidate_node_ids` → `_enqueue_ready_stages` → keyset 扫队列 → 组装 `StageFacts` → `load_policy_control` + `select_protection_owner`（必要时 `acquire_protection`/`release_protection`）→ 逐 stage `solve_stage` + `record_decision(expected_revision=...)` → admitted 的按布局分节点 `reserve_stage` + `dispatch.lease_pending_steps(step_ids=...)`，无指针则 `release_stage` |
| `:218 reserve_stage` / `:468 lease_stage_steps` / `:1029 reconcile_reservations` | 语义未改（`lease_stage_steps` 仍是 `first_fit` 回退路径） |

`dispatch_stage_steps` 返回键：`node_id / execution_id / stage_id / slots / reservations / pointers / step_nodes / policy / admissions / deferred / admission_seq / cursor`。**全部等待时返回 `node_id=None` 的空布局 dict**（不返回 `None`），避免调用方回退到旧路径绕过容量判定；只有「没有任何可求解 stage」才返回 `None`。

### 3.3 `dfc/cli/scheduler.py`

| 位置 | 内容 |
| --- | --- |
| `:84` | `STAGE_POLICY = stage_policy.resolve_policy_version()` |
| `:88` | `_admission_cursor: tuple[int, str, str] = reservation.CURSOR_START`（进程内键集游标） |
| `:127` | `--stage-policy`（默认 `stage_fifo_fit_v1`，可选 `first_fit`） |
| `:139` | `async def _tick(..., policy: str \| None = None)`；`summary` 初值新增 `"admitted": 0, "deferred": 0`（`:168`） |
| `:232-246` | `global _admission_cursor` → `reservation.dispatch_stage_steps(..., policy=policy or STAGE_POLICY, cursor=_admission_cursor)` → 写回 `stage["cursor"]` → `summary["admitted"]` |
| `:251` | 新增事件 `stage_admissions`（`policy` + 每条决议 `execution_id/stage_id/phase/reason/admitted/admission_seq`） |
| `:269` | `stage_reserved` 事件新增 `policy` 字段 |
| `:292` | `_target(pointer)`：`step_nodes.get(step_id) or 默认节点`，供 `place_step`/`step_leased`/`step_planned`/`plan_write_failed`/`release_node_slots`/`requeue_step` 使用（同一 stage 可能跨节点） |
| `:561/:596` | `_serve` 解析 policy 并写入 `scheduler_ready` 事件 |

## 4. 未做 / 未验证（明确清单）

**未做（含设计未闭合项）**

1. **求解不在独立计算 worker 内**：`docs/design/数织云DFC架构设计.md:1214` 要求最大流在调度器单个计算 worker 中异步执行、每 10000 次残量边检查或 10ms 让出；当前仍在 `_tick` 内同步求解。这是既有 `stage_policy` 的调用方式，本轮未改。
2. **无 `DFC_STAGE_POLICY` 环境变量**：设计 `docs/design/部署与运维.md:148` 明确「不提供在线覆盖或新环境变量」，故开关只做代码级参数 + CLI `--stage-policy`。若确需 env 开关，属设计与任务书的冲突，需用户裁决后再加。
3. **逐 step 能力/制品候选派生缺失**：仓库没有把 step 能力/制品约束换算成候选节点集的函数（已 grep `dfc/runtime/worker/**`、`dfc/services/release/**`），`candidate_node_ids` 对每个 step 返回同一集合，属近似；`candidate_not_ready` 因此只会由「无在线节点/无快照」触发。
4. **stage 内边权用代理权重 1**：快照边只有 `{from,to,role}`，无字节估计（`release_service._snapshot_edges`）。
5. **keyset 游标不持久**：`dfc_policy_control` 无游标列、库里没有队列游标表（只有无关的 `dfc_node_report_cursor`/`dfc_component_monitor_cursor`）。游标现为调度器进程内全局，重启从头扫描（等价于设计允许的「到尾重开」）；等待年龄靠持久 `ready_at`，不丢。
6. **保护空槽未落表**：保护只写 `dfc_stage_admission.protected/protection_target_slots` 与 `dfc_policy_control`，不写预留账、不建 lease（符合设计「保护不是 reservation、不增 active_reserved_slots、不允许 worker 启动」）。
7. **`stage_admission.acquire_protection`/`release_protection` 不检查 UPDATE 命中行数**（owner 行不存在时静默 0 行）。属既有实现缺口，本轮未修（不在写范围），派工侧已保证先 `enqueue_admission` 再 `acquire_protection`。
8. **未实现「同一节点两执行竞争同一批 step」之外的租约抢占语义变更**：`lease_pending_steps` 的 `reservation_id/execution_id/step_ids` 用法未改，`reserve_stage` 的锁序（`policy_control → node FOR UPDATE → 汇总 → INSERT`）未改。

**未验证**

1. 多调度器实例并发下的游标与服务端保护竞争（需多进程/多节点实机）。
2. 重启后旧 protection 的恢复链路（`select_protection_owner(current=...)` 的真机恢复）。
3. `MAX_MOVE_CHECKS=4096` 预算耗尽 → `search_deferred` 的**接线层**触达（纯函数有既有单元测试，wiring 层未构造大 stage）。
4. 保护 owner 目标失效（节点离线/drain/配额变更/新 unknown 预留）后的短事务重算。
5. 回归批次中 6 个非本改动失败**未在干净树上对照**（该目录不是 git 仓库，`git status` 报 `fatal: not a git repository`），按失败文本判定为既有/环境问题，见 §5。
6. `C-SCHEDULE` / `C-STAGE-SLOTS` 行为验收未执行（差异文档口径仍是 UNRUN）。

## 5. 测试命令与结果

```bash
# 新接线测试
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_stage_sw python -m pytest \
  tests/integration/test_stage_policy_wiring.py -o addopts="" -q
# => 7 passed in 14.98s

# 回归批次（含既有 stage 纯函数/准入/预留测试 + 相关调度 CLI）
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_stage_sw python -m pytest \
  tests/unit/test_stage_policy.py \
  tests/integration/test_stage_admission.py \
  tests/integration/test_stage_reservation.py \
  tests/integration/test_stage_policy_wiring.py \
  tests/integration/test_runtime_cli.py \
  tests/integration/test_resource_update_tick_e2e.py \
  tests/integration/test_resource_refresh_schedule.py -o addopts="" -q
# => 6 failed, 54 passed in 148.47s
```

6 个失败全部落在本轮未改动的代码路径，且失败文本指向环境/契约问题：

| 测试 | 失败原因 |
| --- | --- |
| `test_runtime_cli.py::test_worker_runs_empty_plan_dir` | `dfc-worker` 启动即 `ERROR ... 未设置 DFC_BUS 时拒绝启动`（`assert 2 == 0`），测试进程未提供 `DFC_BUS` |
| `test_resource_refresh_schedule.py` 5 例（`test_refresh_run_all_catches_up`、`test_refresh_records_columns_and_processed_through`、`test_refresh_coalesce_latest_only_latest`、`test_refresh_queue_waits_for_active`、`test_scheduler_tick_drives_resource_refresh`） | `outcome.status == 'failed'`，detail 为 `ConnError: encoding: 缺少对象 schema…需要 dfc-row-schema-v1 摘要，拒绝写入`（连接器/行 schema 契约），与调度派工无关 |

新用例覆盖点：

| 用例 | 断言要点 |
| --- | --- |
| `test_dispatch_admits_stage_and_records_decision` | 2 步 stage 整装到单节点；`pointers` 2、`slots` 2；准入行 `phase='reserved'`/`reason='ready'`/`assignment_json={a:node,b:node}`；2 槽 active 预留；step 变 `leased` |
| `test_dispatch_defers_structurally_infeasible_stage` | quota 1 放不下 2 步 → `capacity_infeasible`，返回空布局（`node_id is None`，不是 `None`），无预留残留 |
| `test_dispatch_splits_stage_across_nodes` | 两节点各 1 槽 → 拆分布局、两步不同节点、两节点各 1 槽 |
| `test_admission_cursor_advances_then_wraps` | 三执行显式入队 + `limit=1`：游标按 `(admission_seq, execution_id, stage_id)` 严格递增；扫到尾后回到 `CURSOR_START` |
| `test_first_fit_policy_keeps_legacy_path` | `policy="first_fit"`：返回 `policy='first_fit'`、`admissions==()`、不写准入行、仍能领到 step |
| `test_protection_owner_blocks_newer_execution` | 老执行 `ready_at` 回拨 120s：`dfc_policy_control.protection_owner_execution_id='sw-old'`、恰 1 行 `protected=true`、`protection_target_slots={'sw-pa':1,'sw-pb':1}`、老执行拿满 2 槽、新执行 `waiting/slots_busy` |
| `test_scheduler_tick_wires_policy` | `_tick` 后 `summary['admitted']==1`、`summary['reserved']==2`、准入行 `reserved`、`_admission_cursor` 按键集语义推进/回卷 |

## 6. 风险与回滚

- 回滚：`dfc-sched --stage-policy first_fit`（或把 `scheduler.STAGE_POLICY` 传给默认值之外的策略），派工立即回到既有 `lease_stage_steps` 首适配路径，不需要改数据；已写入的 `dfc_stage_admission` 行在 `first_fit` 下被忽略，不影响既有租约。
- 风险：准入行会随运行累积（每个 stage 一行，随 execution 级联删除 `ON DELETE CASCADE`）；`_enqueue_ready_stages` 每 tick 扫待租 step（`LIMIT limit*5`），大执行下入队可能滞后于首次待租时刻，导致 `ready_at` 偏晚、保护年龄迟迟不到阈值——这是「只对已扫到的 stage 入队」的既有取数口径，需在真实负载下观察，未验证。
