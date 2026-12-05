# 独立验收报告：task-95/96/100/103/99/105（vfy-batch）

- 环境：Windows 本机 `python` 3.13.3；`DFC_PGPW=111111`；`DFC_SECRET_KEY` 取自 `/c/tmp/dfc-etc-prod/dfc-api.env`；独占库 `dfc_test_vfy_n`；全部命令带 `-o addopts="" -q`。
- 跑测脚本：`tmp/vfy_run.sh <log> <pytest args...>`（导出上述环境后 `python -m pytest`）。
- 未改任何实现或测试文件；本报告是唯一新增文件。未 git 操作，未改 `docs/design/**` 与差异文档。

## 1. task-95 运行期资源更新 — 一致（含 1 项设计自认缺口）

- 设计：`docs/design/接口契约.md:1711` §9.10.3；`:1719` `POST /executions/{id}/resource-updates`（202 仅受理）；`:1723` 状态闭集（accepted/preparing/ready/applied/failed/finished）；`:1725-1733` 五步流程，其中 `:1728`「accepted→preparing 为每个冻结候选持久创建独立准备授权，不把同一步唯一 runtime lease 发给多个候选」，授权精确绑定 {preparation_id,generation,execution_id,step_id,update_id,resource_set_id,node_id,principal_id,worker_boot_id,manifest_sha256,indexes_sha256}，授权+投递 outbox 同事务；准备事件仅按准备授权判权、不要求 runtime lease；`:1730` 全部候选齐备后按 execution→scope 锁序一次性推进 active。
- 实现：`dfc/store/schema/delta.sql:1806-1913` 建 `dfc_resource_preparation`（PK(preparation_id,generation)；`CHECK generation>0`、manifest/indexes 64hex、revoked↔revoked_at、receipt 对偶；部分唯一索引 `uq_resource_preparation_active (update_id,step_id,node_id) WHERE state='active'`）+ `dfc_resource_preparation_outbox`（PK(preparation_id,generation)、payload jsonb+sha256、state pending|leased|delivered|failed、FK 到授权行）。
- `dfc/services/exec/resource_update.py`：`_insert_preparation:1999`（generation=MAX+1 per (update_id,step_id,node_id)；非空 revoke_reason 先撤销旧 active 并把旧 outbox 置 failed；随后同事务写授权行+outbox）；`_open_preparations:2125` 幂等逐候选；`authorize_preparation:2168` 锁 execution→scope→update→step，节点必须是 frozen_candidates，换节点 `_preparation_fenced`；`revoke_preparations_for_identity:2232`；`_authorized_preparation:2416` 核 active/逐字字段/身份代次（`identity.invalid`）；`record_prepared_receipt:1574` 带 preparation_id 时走授权域仍核 manifest==frozen + material 摘要 + `_verify_prepared_material` 全覆盖，幂等键 (node_id,preparation_id,generation)。
- `dfc/services/node/identity.py:2186-2202`：`resource_update.prepared` 带 `preparation_id` 时跳过 `_check_epoch`（即不要求 runtime lease）；`_prepared_event_facts:1971` 形状校验；replay `:2176-2185` 同 event_id 同摘要回吐、异体 `task.event_conflict`。
- 测试：`tests/integration/test_resource_preparation_authorization.py` → **6 passed in 18.92s（EXIT=0）**。
- 缺口/风险：①`dfc_resource_preparation_outbox` 全库无投递器，`authorize_preparation` 仅测试调用（设计 `:1728` 自认「具体传输接线仍属实施缺口」）；②带 preparation_id 时自报 attempt/epoch 不再校验；③`_dfc_node_identity` 读取未加锁，靠 execution 行锁串行。

## 2. task-96 跨空间引用 — 部分（1 处契约明文未实现）

- 设计：`docs/design/接口契约.md:1600` §9.9.2；引用表三行（GET/POST/DELETE `/workspaces/{wid}/references`，约 `:1589-1591`）：目标 model/flow 模块开启且 update+active；源需 read/use 成员授权或分类 shared 的 published；resource 只接受私有准入且版本已发布；「两空间必须不同，`target_module` 与目标 direction 一致」；同目标/源资产/版本去重。`:1689` 模型保存绑 `{resource_id,resource_version_id,sha256}` 须 active 精确引用；`:1720` execution 跨空间资源引用须指向冻结 flow 空间，模型空间引用不得转授。
- 实现：`dfc/services/workspace/reference.py:262-400 create_reference`（`REFERENCE_TARGET_MODULES`、`source_id==target_id` 拒绝、`_version_contract:114` published 校验、`_resolve_admission:152-190`、active 去重 200 幂等、UniqueViolation 兜底）；`_is_published:144`（resource 无 status，版本存在即已发布）；`revoke_reference:401-497`；`invalidate_source_references:498-520`；`active_reference_of:522`。
- 判权接线：`dfc/services/model/model.py:888`（保存）/`:1074`（发布）→ `_assert_resource_bindings:2313-2360`（`_RESOURCE_OWNER_SQL:2306` 同空间放行，跨空间需 active 引用否则 403）；`dfc/services/exec/resource_update.py:360` 以冻结 flow 空间为 target；`dfc/services/resource/dictionary.py:2036` 删除时 `invalidate_source_references`。
- 测试：`tests/integration/test_resource_xref.py` → **4 passed in 15.34s（EXIT=0）**。
- 真缺陷：`reference.py` 全文无 `direction` 判据（`grep -n direction` 无命中），而 `dfc_workspace.direction` 是 `dfc/store/schema/base.sql:3585-3586` 的必填列；契约明文要求「`target_module` 与目标 direction 一致」，现可把 `flow` 引用写进 model 方向空间（行落库但判权路径不消费，属惰性违规 + 残留状态）。测试亦无该用例。
- 风险：响应多出 `admission`/`source_contract_hash` 两键（`_payload:92-109`），超出契约列出的字段集。

## 3. task-100 mpack 行编解码 — 一致

- 设计：`docs/design/数织云DFC架构设计.md:1323-1354` §6.3.3；线格式 `:1327`；schema 摘要 `:1329`（`SHA-256(JCS(S))`）；规则表 `:1337-1350`（有序 array 禁 map、nil=显式 NULL、missing 唯一 ext8 len0 `c7 00 01`、int 最短、浮点一律 float64 且 NaN 规范 `0x7ff8000000000000`、严格 UTF-8、decimal/date/datetime 走规范文本、业务深度≤64）；严格解码 `:1352`（≤100000 行、payload≤8388608、错误 409 `execution.chunk_encoding_unsupported`）。
- 实现：`dfc/common/rowschema.py:61-78`（`MAX_PAYLOAD_BYTES=8*1024*1024`、`MAX_CHUNK_ROWS=100_000`、`MAX_BUSINESS_DEPTH=64`、`MAX_FIELD_COUNT=4096`、`NAN_BYTES`）；`:166`、`:1027/1032/1060-1070/1089-1094`、`:1114`、`:1128`、`:1135`、`:1146` 逐条对应规则表；`dfc/runtime/connectors/base.py:170-240`（`payload_blob` 唯一入口、`_require_schema` 缺冻结 schema 即 `ConnError("encoding")`、bytes/digest/sha256 同源）。
- 测试：`tests/unit/test_rowschema.py tests/unit/test_connectors_block_codec.py tests/unit/test_chunk_encoding.py tests/unit/test_canonical_decode.py` → **93 passed in 2.25s（EXIT=0）**。

## 4. task-103 共享资产可见性/成员排序 — 一致

- 设计：`docs/design/接口契约.md:1602`（共享模型为封装发布契约，不逐依赖公开）；`:930-938`（版本详情/快照受共享投影约束，不凭猜版本号访问）；`:896/:930` contract_hash=不可变版本 JCS SHA-256；差异文档排序裁决：成员优先（updated_at 倒序、同时间 id 升序、无时间排组尾）+ 非成员共享 id 升序 + 先过滤去重再计数分页。
- 实现（含 `docs/impl/subagents/perm-align-report.md` 的改动表）：`dfc/store/schema/base.sql:1463-1464`、`:2341,2343`；`dfc/store/schema/delta.sql:1915-1934`；`dfc/services/model/shared.py:53/:56/:158-208/:301/:385-420`；`dfc/services/publication/gate.py:1325-1338`（非成员 `auth.forbidden`→共享 10 键投影，否则 404 `model.not_found`）；`dfc/services/model/model.py:391-404 _member_order_key`；`dfc/services/operator/operator.py:1129/:1170-1171/:1301-1352`。
- 测试：`tests/integration/test_shared_asset_visibility.py tests/unit/test_model_member_order_keys.py` → **10 passed in 28.54s（EXIT=0）**，与报告 7+3 一致。
- 风险：发布写路径无集成直验；`delta.sql` 第 17 节未在存量库演练；报告自记的 `test_operator_controls.py::test_model_param_values` 400 未复跑（与本任务改动无关的回退对照已由实现方给出）。

## 5. task-99 节点故障/开机恢复 — 一致

- 设计：`docs/design/部署与运维.md:55` §2.1.1；`:61` 按已提交 enabled 意图逐组件恢复、report 独立；`:63` 独立故障预算（检测≤5s；五次退避至少 2/4/8/16/30s；每组件独立；初次安装启动不计；OS 开机/监管恢复不得获免费次数；exhausted 只阻断自动启动、不强杀存活实例；连续存活 600s 且无 pending 才重置；跨重启持久、时钟回退不重置）；`:65` 预算耗尽只能走 node+SUPER、I/CAS 的 recover 且只清指定组件；`:67` 来源闭集 manual_operation/os_boot/crash_restart/supervisor_recovery；`:69` 记账先于启动效果；`:73` 监管自身故障不得出现第二个 store writer；`:75` 分层恢复。
- 实现：`deploy/node-source/linux-amd64/dfc_budget.py:61`（`BACKOFF_SECONDS=(2,4,8,16,30)`）、`:63-67`（`MAX_ATTEMPTS=5`、`RESET_AFTER_SECONDS=600.0`）、`:70-73`（SOURCES/AUTO_SOURCES 闭集）、`:471-555`（exhausted→阻断、backoff→wait、attempts 先加再执行、失败按 `BACKOFF_SECONDS` 退避并在第 5 次锁存 exhausted）、`:559-590`（存活 600s 且无在途才清）、`:597-620`、`:694-791`（`recover_gate`：非 exhausted 不清预算、exhausted 必须带 verify 事实、同 operation_id 重投不另启、成功后建新恢复代次）。`start.sh:384-394` 以 `/proc/sys/kernel/random/boot_id` 是否已入账区分 `os_boot`/`supervisor_recovery`，`:400-418` 三组件各自过门禁、各自归因、各自失败域。`dfc/cli/servicectl.py:2710-2834`：`_recovery_verification` 核安装归属+旧树不存在，`gate_component_recovery` 走 `dfc_budget.recover_gate`，`start_component` 在人工 recover 未通过时拒绝。
- 测试：`tests/unit/test_node_recovery_contract.py tests/unit/test_node_budget.py` → **49 passed, 2 skipped in 19.65s（EXIT=0）**；2 跳过均为 `tests/unit/test_node_budget.py:232`（POSIX 权限位，Windows 不适用）的参数化实例，环境性跳过。
- 风险：①`start.sh` 的 `--` 参数只接受 install-dir/root/foreground，来源由 boot_id 推断，无法表达「首次安装的手工拉起」；初次启动不计预算实际靠 install 走 `servicectl.start_component` 直连组件（不经 `start.sh`）达成，属间接证据。②2 条 `PytestUnhandledThreadExceptionWarning`（`UnicodeDecodeError: 'gbk' codec ... position 37`，subprocess `_readerthread`）是 Windows 输出解码的夹具字符集问题，不影响断言。

## 6. task-105 节点自举与落盘通道 — 一致（均为「描述/干跑」，未注册）

- 设计：`docs/design/部署与运维.md:97`（install 内固定入口落位并给出可核验注册描述；只写文件/unit/enabled 不等于安装成功；Windows 在 WinRM HTTPS+固定 launcher+生命周期包验收前 `supported=false`，不得受理安装）、`:57`（固定脚本只承担幂等生命周期动作，不长期监管整组）、`:77`（Windows 开机拉起属宿主受控启动策略，登记身份与信任并实测，不由 DFC 新建守护）、`:483`（§9.43 只用任务计划程序、固定入口、禁并行重入、交付缺失即缺口）；`docs/design/接口契约.md:1942`（提交仅允许原子 no-replace rename 或已验证同文件系统 hardlink no-replace 后 unlink 临时名，能力/身份不可证则不提交）。
- 实现：`dfc/cli/servicectl.py:1706 render_boot_task_xml`（BootTrigger+PT1M 延迟、`IgnoreNew`、`RestartOnFailure PT1M/Count=3`、`ExecutionTimeLimit=PT0S`、S-1-5-18 + HighestAvailable、唯一动作 `<install_dir>\start.cmd --install-dir`）、`:1781 render_bootstrap_plan`（Windows=task_scheduler 描述，Linux=systemd `cp→daemon-reload→enable --now→is-enabled`）、`:1866 bootstrap_problems` / `:1921 validate_bootstrap_plan`（自检失败 `EXIT_FAILED=5`）、`:1950 write_bootstrap_description`、`:1967 install_lifecycle_entries`、`:2536 _install_print` 干跑；`dfc/services/node/upload.py:486 plan_landing`（OS 不在 {linux,windows} → `common.not_ready` 不提交本机判定→`local_hardlink`其余→`sftp_commit`）、`:453 classify_commit_failure`（exists→`node.upload_exists`，unsupported→`common.not_ready`）。Windows 安装受理由 `dfc/services/node/operations.py:1139`（`supported is False` → 400）挡住，与设计一致。
- 测试：`tests/unit/test_node_bootstrap.py tests/unit/test_servicectl_bootstrap.py tests/unit/test_node_landing_branch.py` → **65 passed in 2.15s（EXIT=0）**。
- 风险：①任务 XML 与 `bootstrap.json` 只是描述，install 不调用 `schtasks`/`systemctl`（与设计一致，属实施缺口而非缺陷）；②Windows 侧以 `dfc_node.ps1` 单进程监管三组件，与设计 `:73`「不存在必须存活的整组监管脚本」（Linux/systemd 口径）存在张力，需在 Windows 真机验收时定论；③`BootTrigger` 的 1min 重试节流与设计 `:63` 五次退避不同源（后者在 `dfc_budget.py` 入口内实现），两套节流并存需在验收时合并观察。

## 汇总

| 项 | 结论 | 数字 |
| --- | --- | --- |
| task-95 | 一致（设计自认 1 项接线缺口） | 6 passed |
| task-96 | 部分（缺 `target_module`↔direction 校验；响应多 2 键） | 4 passed |
| task-100 | 一致 | 93 passed |
| task-103 | 一致 | 10 passed |
| task-99 | 一致 | 49 passed, 2 skipped（环境） |
| task-105 | 一致（描述/干跑） | 65 passed |

改过的文件：仅新增本报告 `docs/impl/subagents/vfy-batch.md`。未修改任何实现或测试。
