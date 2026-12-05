# 台账 §4.2 UNRUN 条目实跑证据（A 组：R1/R2/R3/R5/R6/R7/R11/R12，task-157）

日期：2026-12-05；执行者：验证子代理 `unrun-a`。
环境：PG `127.0.0.1:5432`（密码 111111）；本卡自建并独占 `dfc_test_unrun` 与
`dfc_test_unrun_lock_a|b|c`，**未触碰 5432 实例配置、未 kill 任何 pytest/nats/postgres 进程、
未与 realm（5434）/stale-tests（`dfc_test_stale`）抢库**。未执行 `git` 任何写操作，未跑全量集成。
每份 `deploy/evidence/task47-*.txt` 首行记录了它自己的完整命令与执行时间；统一跑法（以下每条命令都带这层前缀）：

```bash
PYTHONPATH=. DFC_TEST_DB=dfc_test_unrun DFC_PGPW=111111 DFC_SECRET_KEY=48x \
  PYTHONIOENCODING=utf-8 python -m pytest <path> -o addopts="" -v -p no:cacheprovider
```

## 1. 结论

| # | 条目 | 三态 | 关键证据（证据文件均为实跑输出） |
| --- | --- | --- | --- |
| R1 | 64 MiB / 72 MiB 上传上限实测 | **通过** | `deploy/evidence/task47-r1-dict-import-limit.txt`：3 passed / 17.90s——恰好 64 MiB 真实 CSV 走 HTTP 入库成功；文件 +1 字节 → 413 `dictionary.import_too_large`；请求体 72 MiB+1 → 413 `common.request_too_large` |
| R2 | purge 不早于备份链到期 | **通过** | `task47-r2-purge-backup-window.txt`（新增 3 例，3 passed / 8.16s）+ `task47-r2-purge-existing-suites.txt`（既有 18 passed / 48.08s） |
| R3 | C-SCHEDULE / C-STAGE-SLOTS | **通过** | `task47-r3-sched-slots.txt`（14 passed / 29.66s）、`task47-r3-admission-multiinstance.txt`（14 passed / 52.14s）、`task47-r3-gate-recovery.txt`（新增门禁恢复 1 passed / 4.10s） |
| R5 | 算子 spec 合同运行期断言 | **部分通过** | `task47-r5-operator-unit.txt`（542 passed / 4.57s）、`task47-r5-operator-integration.txt`（26 passed / **8 failed** / 94.92s，失败全为过期用例，见 §5） |
| R6 | 五类告警目标作用域与探测 | **通过（子项）** | `task47-r6-alert-scope.txt`：53 passed / 12.50s（五类闭集 + 探测 + 平台/业务作用域 + AUDITOR 仅审计） |
| R7 | 整图类型一致性 | **通过** | `task47-r7-graph-types.txt`：新增 1 passed / 2.80s（输出字段类型与上游虚拟表不一致 → 400 且定位到节点标题；仅改名的 PUT 也按合并后整图复核） |
| R11 | acceptance-map 141 条逐条回填 | **无法构造（就「141 条全量回填」而言）** | `task47-r11-acceptance-map.txt`（新闸门 3 passed / 2.43s）+ `task47-r11-acceptance-map-index.txt`（141 行逐条索引）；回填内容本身未完成，见 §7 |
| R12 | 初始化锁真实竞争 | **通过** | `task47-r12-schema-lock-race.txt`：3 passed / 14.94s（锁被占超时零 DDL、持有者释放后接手、两实例同启恰一个 `initialized`） |

新增用例（本卡仅新增测试，**未改任何业务代码**）：

| 文件 | 用例 | 覆盖 |
| --- | --- | --- |
| `tests/integration/test_unrun_dict_import_limit.py` | 3 | R1 三档上限 |
| `tests/integration/test_unrun_purge_backup_window.py` | 3 | R2 链创建时刻/引用 holder/隔离代 |
| `tests/integration/test_unrun_schedule_gate_recovery.py` | 1 | R3 门禁等待 → 恢复只取最近点 |
| `tests/integration/test_unrun_model_graph_types.py` | 1 | R7 整图类型一致（保存 + 仅改名 PUT） |
| `tests/integration/test_acceptance_map_integrity.py` | 3 | R11 映射结构/溯源/绑定闸门 |
| `tests/integration/test_unrun_schema_lock_race.py` | 3 | R12 初始化锁三场景 |

## 2. R1 上传上限（64 MiB 文件 / 72 MiB 请求体）

实现位置（与卡片猜测一致）：

- 请求体闸门 `dfc/web/body_limit.py:82 DICTIONARY_MULTIPART_LIMIT = 72*1024*1024`，
  `:146 BodyLimitPolicy.limit_for` 只对 `POST` + `multipart/form-data` + 路径
  `/api/v1/resources/from-file`、`/api/v1/resources/{rid}/draft/import` 放宽到 72 MiB；
- 文件闸门 `dfc/services/resource/dictionary.py:100 FILE_IMPORT_MAX_BYTES = 64*1024*1024`，
  `:1521 if size > FILE_IMPORT_MAX_BYTES → ApiError("dictionary.import_too_large")`（`size=raw_size`，
  由 `dfc/web/handlers/ext/resources.py:246` 传 `len(file_payload)`）；
- `:1545 tabular.parse_csv(payload, limit_bytes=FILE_IMPORT_MAX_BYTES)`（解析阶段同界）。

实测（`-v` 全绿，17.90s）：

1. 恰好 64 MiB（`67108864` 字节）、10000 行、列 `code/note` 的真实 multipart 上传 →
   `201`，`row_count=10000`、`draft_revision=2`、`fields=[c1,c2]`、`unique_key=[c1]`：
   **上限本身不误拒**（行数也正好压在 `IMPORT_MAX_ROWS=10000`）。
2. 同文件 +1 字节（`67108865`）→ 请求体仍在 72 MiB 内（闸门放行），服务层 413：
   `dictionary.import_too_large`、`data.max_bytes=67108864`、`data.limit="bytes"`。
3. 只发头声明 `Content-Length = 72 MiB + 1` → 请求体闸门 413 `common.request_too_large`。

结论：两档上限**分档正确**且都在真实 HTTP 上生效；`from-file` 路由默认未挂载，
用例按 `tests/integration/test_body_limit_graded.py:35` 的既有做法把 `ext.resources.ROUTES`
并用例自带 `make_http_server(make_app(...))` 起真服务器（`tests/integration/conftest.py` **没有**
`client` fixture，卡片里写的 `client` 路径是猜测）。

## 3. R2 purge 保留链（备份链未到期不得清理）

实现位置：`dfc/services/workspace/purge.py`（候选谓词 `_EXPIRED_PREDICATE` 要求
`state='completed' AND completed_at < cutoff AND recovery_journaled_at NOT NULL`）、
`dfc/services/system/backup_protection.py`（规则 1–5）。

新增 3 例（`test_unrun_purge_backup_window.py`，3 passed / 8.16s，镜像模式 `backup_gate_mode=mirror`）：

| 场景 | 布置 | 断言 |
| --- | --- | --- |
| 链创建**晚于**删除完成 | 代 `created_at = completed_at + 1h`、`verified`、`usable=true`、无引用 | `deleted=1`、`blocked=0`、审计 `dfc_audit` 恰 1 条 —— 新链不得永久阻塞清理 |
| 同一条新代被 holder 引用 | 加 `dfc_backup_catalog_ref(holder_kind='tombstone', holder_id=<workspace>)` | `blocked=1`、原因码 `backup_holder_active`、审计 0；`released_at` 置上后 `deleted=1` |
| 隔离（quarantined）旧代 | 代 `created_at = completed_at - 1d`、`state='quarantined'` | `blocked=1`、原因码 `backup_chain_active` |

既有套件同环境复跑 18 passed / 48.08s：`test_workspace_purge_chain.py`（180 天分界、冻结态、
摘要不符冻结、`journal_record_missing` 保留、链未 released 阻塞、outbox 幂等）、
`test_space_purge_backup_gate.py`（catalog gate 的 fresh / 无 HEAD / 过代 / mirror 四例）、
`test_workspace_tombstone_purge.py`（审计、90 天下限、批大小、设置回落、零删不审计、证据缺口冻结）。

结论：R2 要求的「purge 不早于备份链到期」在**真实 journal_service + 真实 outbox + 真实
catalog 表**上双向成立（旧代阻塞、新代放行、引用未释放阻塞）。

## 4. R3 调度与槽位（C-SCHEDULE / C-STAGE-SLOTS）

四要素 → 证据对映：

| 卡片要求 | 证据 |
| --- | --- |
| 真实 sched 建执行 | `test_schedule_trigger.py`（3 例）：走 `dfc/cli/scheduler.py` 真 tick，到期点建 `dfc_execution` |
| 门禁等待后恢复 | **新增** `test_unrun_schedule_gate_recovery.py`（1 passed / 4.10s）：门禁未过时 `not_runnable=1, created=0`、无执行、无回执、`next_run` 不动且 `last_run` 为空；发布链打通后再 tick → `created=1`、执行 `trigger_kind='cron'`、回执 `state='created'` 指向该执行且 `schedule_revision=1`、`scheduled_at` 精确到点、`next_run` 前进；该 flow 回执总数恰 1（恢复只取最近点、不补历史） |
| 丢响应不多起 | `test_schedule_trigger.py` replay 场景（`duplicate==1`）+ `test_multi_instance_ordering.py`（同 seq 并发仅一接受、迟到 older `received_at` 不回退） |
| 槽位计数/整笔拒绝/单次释放 | `test_stage_reservation.py`（11 例）：步骤计 3、`quota - active >= slots` 整笔拒绝、`available` 来自预留台账、幂等、lease 不双扣、仅终态且仅一次释放、pending/未初始化拒绝、reconcile 释放残留、并发串行于 node 锁、无快照退避、plan 失败有界释放 |

实跑：`test_schedule_trigger.py + test_stage_reservation.py` 14 passed / 29.66s；
`test_stage_admission.py + test_multi_instance_ordering.py` 14 passed / 52.14s。

仍 **UNRUN** 的 C-SCHEDULE / C-STAGE-SLOTS 子句（本卡未覆盖，报告不冒充）：60s 老任务保护、
保护 owner 跨 target 布局、Dinic 确定性、降额不杀、结构不足/材料未就绪/占槽忙/deferred 的区分、
「候选受限满流两 step 仅 A」「A1/B9 无解」等候选受限用例。

## 5. R5 算子 spec 运行期断言：26 passed / 8 failed 的定性

失败 8 条全部**不是实现缺陷，而是用例写的是旧口径、实现已收紧**：

| 失败用例 | 用例写的 | 实现现在回的 |
| --- | --- | --- |
| `test_operator_api.py::test_operator_detail_update_versions`、`::test_operator_io_schema_sha256`、`::test_operator_schema_desc`、`test_operator_controls.py::test_operator_controls` | `currency: "string"` | 400 `common.bad_param`「字段 currency 的类型「string」不接受裸 string，必须写成 string(长度)」 |
| `test_operator_controls.py::test_operator_spec_type_closed_set` | `tags: "list<string>"` | 400「字段 tags 的类型「list<string>」元素类型不接受裸 string，必须写成 string(长度)」 |
| `test_operator_binding.py::test_unpublished_operator_ref_rejected`、`::test_missing_operator_version_rejected` | 期望 `409 model.not_publishable` | 保存校验先行 400「算子节点「…」的算子引用缺少版本，必须指定一个已发布的版本」/「引用的算子 … 第 1 版还没有发布」 |
| `test_model_canvas_spec_contract.py::test_field_declaration_contract_on_save` | datetime 默认值 `'2024-01-01 00:00:00'` | 400 要求 `2024-01-01T00:00:00.000000`（带时区先归一到 UTC） |

即：**合同断言确实存在且生效**（裸类型、list 元素类型、发布版本门禁、datetime 规范写法都被真实拒绝），
失败源于夹具未跟上收紧。按卡片边界，这些用例属 stale-tests（`docker/test_stale`、`dfc_test_stale`）车道，
本卡只记录、不改。unit 侧 `tests/unit/test_operator_call_spec.py:123-131` 冻结「64 个内置算子」并全部通过；
`test_model_spec_closed_set.py`、`test_compiler_operator_ref.py` 等 542 例全绿。

## 6. R6 告警作用域与探测

`dfc/services/system/alert_targets.py:52 TARGET_KINDS = ("identity","backup_chain","broker","host_budget","sampler")`、
`:116 reason_codes(kind)` 闭集、`:729 probe_for(kind)`；unit 断言五类与
`alerts_service.PLATFORM_TARGET_PROBE_RULES` 同名同义（`tests/unit/test_alert_targets.py`、
`test_platform_health_four_targets.py`）。

真实 HTTP 作用域证据（53 passed / 12.50s）：

- `test_alerts_auth_shape.py:109`：持 `alert` 模块的 normal 用户读平台告警 200；读业务告警 404
  `alert.not_found`（文案不泄露「权限」）；加 active 成员后 200 → 两块权限面**分别判定**；
- `:90`：AUDITOR 一律 403 `auth.forbidden`，`data == {"module_id":"alert","action":"read"}`（仅审计）；
- `test_alerts_api.py:164 / :241`：读权限覆盖两半、节点离线告警落在 node 域。

仍 **UNRUN**：node_component 逐进程身份/超时探测、列表 200 条 keyset 续扫、
`dfc_alert_target` 唯一 active 的并发约束。

## 7. R11 acceptance-map（141 条）——为什么本次「无法构造」全量回填

实测结构：`schema_version=2`、`status=UNRUN`、`summary={"total":141,"pass":0,"fail":0,"unrun":141}`、
`test_bindings: []`，每条只有 `{id, status}` 两个键。逐条索引见
`deploy/evidence/task47-r11-acceptance-map-index.txt`（141 行）。

三项实测结论：

1. 结构自洽（闸门 `test_acceptance_map_integrity.py` 3 passed / 2.43s）：141 条 id 唯一、
   状态闭集、summary 与逐条一致、`design_source` 文件存在。
2. **8 条 id 在 `docs/design/*.md` 里完全查不到**：`C-DCG230`、`C-WATERMARK-COMPAT`、
   `C-SETTINGS-MIGRATION`、`W-PERMISSION-ID-MIGRATION`、`W-NODE-LEGACY-RETIREMENT`、
   `W-OPERATOR-SPEC-COMPAT`、`W-API-IO-CATEGORY-LEGACY`、`W-TRACKER-RULING-REGRESSION`
   （133/141 可溯源；闸门把这 8 条固化成 `KNOWN_UNTRACEABLE` 基线，新增漂移会让用例变红）。
3. 反向：设计文档里另有 5 个 id 不在映射内——`C-DCG-CANDIDATE`、`C-RECOVER-STEPS`、
   `C-RESOURCE-CODEC`、`C-SETTINGS-INITIALIZATION`、`C-WATERMARK-SUMMARY`。

「逐条回填」需要为 141 条各自执行其验收用例并留证（本卡 8 个条目已占满预算），
故三态判为**无法构造**；本卡交付的是可执行的闸门 + 逐条索引 + 漂移清单，不冒充回填完成。
可立即回填的两条（本轮已有真实证据）是 `C-SCHEDULE`、`C-STAGE-SLOTS`（见 §4），
但它们仍是**部分覆盖**，不宜整条标 PASS。

## 8. R12 初始化锁真实竞争

实现：`dfc/store/schema.py:46 ADVISORY_LOCK_KEY=0x6466635F73636800`（会话级 advisory 锁）、
`:392 _acquire_lock` 以 `pg_try_advisory_lock` + 50 ms 轮询有界等待，
`:59 DFC_SCHEMA_LOCK_TIMEOUT`（默认 30 s）；超时文案
「等待 schema 初始化锁超时（{t:g}s 内未获得锁）…本次未执行任何 DDL，拒绝就绪」；
`:687` 摘要与对象都一致 → `ready`（并发实例不重复 DDL）。

新增 3 例（各用独立空库 `dfc_test_unrun_lock_a|b|c`，3 passed / 14.94s）：

| 场景 | 断言 |
| --- | --- |
| 另一会话占住锁 + `DFC_SCHEMA_LOCK_TIMEOUT=1` | `SchemaError` 含「等待 schema 初始化锁超时」「拒绝就绪」「本次未执行任何 DDL」；耗时 0.8–10 s 有界；`information_schema` 里 `dfc_*` 表数 **0**；释放后同库可 `initialized` |
| 持有者在 1 s 后释放 | 等待方在释放后才拿到锁并完成 `initialized`（`elapsed >= 0.9`，`released` 已置位） |
| 两实例同时启动（barrier 对齐） | 无异常，结果集合恰 `["initialized","ready"]`；结构就绪后第三次调用只读 `ready` |

## 9. 实现缺口与建议（不改业务代码）

1. **acceptance-map 无绑定机制**（R11）：`test_bindings: []`，141 条无法从「跑过的用例」自动回填。
   建议 §4.2 采纳 appendix 中的「逐条绑定字段 + 由 pytest 结果回填」方案。
2. **8 条 map id 在设计文档不可溯源 + 5 条设计 id 不在 map**：文档侧漂移，建议在
   `docs/impl/文档与实现差异.md` §4.2 appendix 记为「R11 附带发现」，由文档车道收敛。
3. **R5 的 8 条过期用例**：属 stale-tests 车道；建议其按上文四类分别修正夹具（裸类型→`string(n)`、
   publish 前置校验期望 400 `common.bad_param`、datetime 用 `YYYY-MM-DDTHH:MM:SS.ffffff`）。
4. **C-SCHEDULE / C-STAGE-SLOTS 仍有未覆盖子句**（§4 末段），建议保留 UNRUN 而不是整条标 PASS。

## 附：台账 §4.2 修改建议（appendix，未改原文件）

替换 R1/R2/R3/R6/R7/R12 行为：

```md
| ~~R1~~ | 64 MiB/72 MiB 上传上限实测 | §2.1 #3、nodes Y7 | **已闭合（12-05）**：`tests/integration/test_unrun_dict_import_limit.py` 3 passed；恰好 64 MiB → 201、+1 字节 → `dictionary.import_too_large`、请求体 72 MiB+1 → `common.request_too_large`（`deploy/evidence/task47-r1-dict-import-limit.txt`） |
| ~~R2~~ | W-SPACE-PURGE-RETENTION | nodes O2、core #18 | **已闭合（12-05）**：`test_workspace_purge_chain.py`+`test_space_purge_backup_gate.py`+`test_workspace_tombstone_purge.py` 18 passed、`test_unrun_purge_backup_window.py` 3 passed（旧代阻塞/新代放行/引用未释放阻塞），`deploy/evidence/task47-r2-*.txt` |
| ~~R3~~ | C-SCHEDULE / C-STAGE-SLOTS | nodes M2、§9.49② | **部分闭合（12-05）**：真实 tick/多实例/门禁恢复/丢响应 29 例通过（`task47-r3-*.txt`，含新增门禁恢复）；60s 保护、Dinic 确定性、候选受限等子句仍 UNRUN |
| ~~R6~~ | W-ALERT-SCOPE（子项：五类目标探测与作用域） | 旧台账 :319 | **子项闭合（12-05）**：53 passed，五类闭集/探测 + 平台 vs 业务 + AUDITOR 仅审计（`task47-r6-alert-scope.txt`）；逐进程身份、keyset 续扫、唯一 active 并发仍 UNRUN |
| ~~R7~~ | W-MODEL-GRAPH-TYPES（子项：整图类型一致性） | 旧台账 :210 | **子项闭合（12-05）**：`test_unrun_model_graph_types.py` 1 passed，输出字段类型与上游虚拟表不一致 → 400 定位到节点、仅改名 PUT 同样拦（`task47-r7-graph-types.txt`） |
| ~~R12~~ | 初始化锁真实竞争 | nodes R2、旧台账 :116-122 | **已闭合（12-05）**：`test_unrun_schema_lock_race.py` 3 passed，锁被占超时零 DDL / 释放后接手 / 双实例恰一个 initialized（`task47-r12-schema-lock-race.txt`） |
```

R11 行建议改为：

```md
| R11 | `acceptance-map.json` 141 条 unrun | 旧台账 :588 | **仍 UNRUN（12-05 实测）**：闸门与逐条索引已就绪（`test_acceptance_map_integrity.py` 3 passed、`task47-r11-acceptance-map-index.txt` 141 行）；`test_bindings` 为空、8 条 id 设计不可溯源、5 条设计 id 缺映射 → 回填需先建绑定字段（见本文件 §7） |
```

R5 行建议保留 UNRUN 并注明：「运行期断言已生效（542 unit + 26 integration passed）；
8 条过期用例归 stale-tests 车道（四类见 `docs/impl/subagents/unrun-a.md` §5）」。
