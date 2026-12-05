# 域内差异条目核查（资源 / 工作空间 / 模型 / 执行 / 算子 / 审计）

- 核查者：subagent `triage-core`（只读；未改代码、未改 `docs/impl/文档与实现差异.md`）
- 对象：`docs/impl/文档与实现差异.md`（2134 行）中本域条目 + 本轮十项「已实现」点名的跨域条目
- 判定口径：真未实现 / 已实现但条目没删 / 口径已变；证据不足单列「未核」
- 测试：只读，独占库 `DFC_TEST_DB=dfc_test_triage_c`，`-o addopts="" -q`

## 一、统计

共判定 42 条：

| 判定 | 条数 | 含义 |
| --- | --- | --- |
| 已实现但条目没删 | 26 | 代码已落地（多为本轮十项），差异文档仍是旧文，删条即可 |
| 口径已变 | 7 | 条目所述与已裁决契约/设计相反，须改文而非改码 |
| 真未实现 | 5 | 代码里确无该能力（见第四节） |
| 未核 | 4 | 本轮未取证，保留为待验，不作为缺口对外宣称 |

十项点名项（运行期资源更新、跨空间引用、lookup 三参、mpack 行 schema、Sink 闭环、调度策略、备份调度、节点恢复、总线接线、nodeboot）**全部**落在「已实现但条目没删」，证据见第三节 1–10 行。

## 二、验证命令与结果

```
DFC_TEST_DB=dfc_test_triage_c python -m pytest tests/unit/test_rowschema.py \
  tests/unit/test_stage_policy.py tests/unit/test_backup_schedule_unit.py \
  tests/unit/test_node_bootstrap.py tests/unit/test_servicectl_bootstrap.py \
  -o addopts="" -q
→ 99 passed in 3.85s
```

```
ops_grep pattern="protobuf" glob=["**/*.py"] path=dfc        → matchedTotal=0（672 文件）
ops_grep pattern="(def|guard)\.?\s*(validate|check)_sql|sql_(check|validate|problems)" path=dfc → matchedTotal=0
```

## 三、逐条判定

### 3.1 资源域

| # | 条目（行） | 判定 | 证据 |
| --- | --- | --- | --- |
| 1 | `:9` 运行期资源更新 | 已实现但条目没删 | `dfc/services/exec/resource_update.py`（`parse_body:111`、`list_updates:414`、`_prepared_candidate:1416`、`record_prepared_receipt:1319`、`_referenced_into:344`、`_assert_resources_visible:370`）；收据按 `(attempt, epoch, generation)` 取代 `:1115-1135`，`generation` 正整数 `:1097-1099`，`worker_boot_id:1102`，`lease.fenced` `:1437-1456`；outbox/控制指令 `dfc/store/schema/delta.sql:1795-1910`（`:1883` 重发同份冻结载荷） |
| 2 | `:10` 跨空间资源链路 | 已实现但条目没删 | `dfc/services/workspace/reference.py`、`dfc/services/workspace/guard.py`、`dfc/services/model/shared.py`；`delta.sql:115-121` 新增 `dfc_workspace_reference.source_contract_hash`（NOT NULL + `^[0-9a-f]{64}$`）；运行期两端权限 `resource_update.py::_assert_resources_visible:370` |
| 3 | `:11` lookup 固定三参/能力矩阵 | 已实现但条目没删 | `dfc/runtime/operators/builtin.py:420`（第 4–6 参非能力闭集）、`require_lookup_capability:427`、`:462` 未知参数拒绝、`:469` 只 one/first/all、`:475/:486/:492` row/column/hit 门禁、`:477 all 必须整行`、`:480 all 只能 list`、`:534` 未注入解析器即报错 |
| 4 | `:12` service_log 显式模块授权 | 已实现但条目没删 | `dfc/web/handlers/ext/components.py:43-44 SYSTEM_STATUS_PERM = ("service_log","")`，`:8-10` 三个端点「只核 service_log 模块，不叠 SUPER/overview/node」 |
| 5 | `:12` DFC_ENV 空串非法 | 已实现但条目没删 | `dfc/config.py:46-47`（键与闭集）、`:52`「读并校验闭集；非法值抛 ConfigError（fail closed）」、`:59-61` |
| 6 | `:12` 算子分页默认 20/最大 200 | 已实现但条目没删 | `dfc/services/operator/operator.py:1041-1042 MAX_PAGE_SIZE = 200`、`:1195-1197`（缺省 20、`{items,total,page,size}` 信封）、`:1208-1211 _paging(default=20, cap=200)` |
| 7 | `:12` member_count 权限与快照 | 已实现但条目没删 | 差异文档 `:422` 自记 `test_workspace_list_category_count.py` 6 例 + `:438` AUDITOR 403 裁决（`perm.py:279 space_actions`） |
| 8 | `:14-19` 总线块 MessagePack 行 schema | 已实现但条目没删 | `dfc/common/rowschema.py:10 ENVELOPE_VERSION = "dfc-msgpack-rows-v1"`（`:20` 信封 `[version, schema_hash, rows]`）、`dfc/runtime/connectors/base.py:54,172,187,266`、`dfc/services/exec/chunks.py:12`（旧 `pickle5-v1`/`utf8-json-v1`/未知版本一律报错）、`dfc/runtime/step/runner.py:216`、`dfc/runtime/worker/placement.py:380` |
| 9 | `:16`、`:2130` 资源持久格式「通用 pickle.loads 整表还原」 | 已实现但条目没删 | `dfc/runtime/resources/codec.py:266`「不再用通用 `pickle.loads`——只放行行字典里的…」；protocol 5 增量编码 `:105,138,192,248`。**残余**：memo/栈/单值上限与 mmap 故障/峰值验收仍 UNRUN |
| 10 | `:1489 §9.28.2` Protobuf 输入加工 | **真未实现** | `grep protobuf dfc/**/*.py` → 0 命中；仅存配置项，无运行时解码 |
| 11 | `:1494 §9.28.3` SQL 过滤校验 | **真未实现** | `grep validate_sql|sql_check|parse_sql|sql_problems|explain` 于 `dfc/services/resource`、`dfc/**/*.py` → 0 命中；只有表可读性预览 |
| 12 | `:158` XLSX 原生 int/bool 记作偏差 | 口径已变 | `dictionary.py:1341 _schema_for`「首版一律 string，无显式结构不猜类型（契约 §9.10.2）」、`:1362-1373 _text_cell`「原生浮点/日期拒绝，整数/布尔可无损转文本故接受」——与 `:155` 设计裁决同向，不是缺口 |
| 13 | `:165/:168` 64 MiB 单文件 / 72 MiB multipart 与 8 MiB 冲突 | 口径已变 | `dictionary.py:100 FILE_IMPORT_MAX_BYTES = 64 MiB`；`dfc/web/handlers/ext/resources.py:480`「完整 multipart 上限 72 MiB（`body_limit.py`）」；`dfc/web/body_limit.py:126,351,360-373`（`BodyLimitPolicy.from_config`，默认 8 MiB 但按路由放宽）。**超大文件实测仍 UNRUN** |
| 14 | `:1489 §9.28.1` query 资源引导 | 未核 | 本轮未取证，不作为缺口 |
| 15 | `:12` DELETE 固定卸载、worker 不自卸载 | 未核 | 本轮未取证 |
| 16 | `:2072-2087 §9.42` 执行面未接消息总线 | 已实现但条目没删 | `dfc/runtime/step/runner.py:500-505`（PREPARED→实际 PubAck→PG 确认→checkpoint）、`:553 bus_not_configured`、`:706`「拿不到实际 PubAck 不得推进发布账」、`:815-892` 崩点重投同一 msg_id；`dfc/cli/reporter.py:780,817-820` 上报 `broker_observations`、`:2183-2201` 采集失败只丢该块；`dfc/runtime/transport/nats_backend.py` 15 处 NatsBus |

### 3.2 工作空间与审计域

| # | 条目（行） | 判定 | 证据 |
| --- | --- | --- | --- |
| 17 | `:33-35` D-05 §6.2 JCS/journal | 口径已变 | `dfc/common/jsonx.py` 已是 RFC 8785 JCS 且有 `tests/unit/test_jsonx_jcs.py` 附录向量；独立故障域部分见 #34 |
| 18 | `:98-102` D-228「不早于备份链到期」 | 口径已变 | 已接线到「备份代已 released」，仅 `W-SPACE-PURGE-RETENTION` UNRUN（证据缺口，非实现缺口） |
| 19 | `:470` 成员/分类补「创建时间」 | 未核 | 本轮未取证 |
| 20 | `:47` retention 审计链仅单机 append-only、审批人无 PKI | **真缺口** | 差异文档自记分支：`retention/audit.log` 链式但未接独立不可变存储；`dfc/cli/backup.py` 审批身份为命令行声明 + `pg_roles.rolsuper` 实时校验 |
| 21 | `:102` 独立故障域 append-only 服务未部署 | **真缺口** | 同 D-05 §6.2，无独立故障域取证 |
| 22 | `:305` 模型删除无 `deleted_by` 列 | 口径已变 | `base.sql:1352-1368` 只有 `deleted_at`；文档 `:305` 已裁决「不新增列以避免动冻结 manifest」，删除者落审计 `change_summary.deleted_by` |
| 23 | `:127` 系统状态页/审计日志菜单 | 已实现但条目没删 | 文档 `:127` 自记 WEB 已落地；后端 `components.py:43-44` 授权口径对齐 |

### 3.3 模型与算子域

| # | 条目（行） | 判定 | 证据 |
| --- | --- | --- | --- |
| 24 | `:242` business_name 必填未强制 | 已实现但条目没删 | `dfc/services/model/model.py:1462 label(..., *, require_business_name: bool = True)`、`:1467` 引契约 §9.3:915 三项必填、`:1500-1503` 保存路径必须拦、`:1576,1593,1598,1605` 透传 |
| 25 | `:243` resource_version_id 只校验非空 | 已实现但条目没删 | `model.py:2325`「资源版本属于别的空间 → 本空间必须持有 `(resource_id, resource_version_id)`」、`:2341`、`:2167/:2229` 取版本、`:2150` sha256 回填 |
| 26 | `:244` 空 spec 的 resource 节点放行 | 已实现但条目没删 | `model.py:1885 _resource_spec_problems`、`:1898` 空 spec 拒绝；`RESOURCE_SPEC_KEYS:176`（`resource_id/resource_version_id/sha256/alias`）、旧键拒绝 `:219-220,2216-2222` |
| 27 | `:245` output_field 存在性退化为 any | 已实现但条目没删 | `model.py:2597 field = binding.get("output_field")`、`:2615/:2705 offered = dict(output_fields(...))` 比对 |
| 28 | `:111` contract_hash 未持久化冻结 | 已实现但条目没删 | `base.sql:1463-1464`（model_version）、`:2341-2343`（operator_version）；`delta.sql:1918-1928` 新增两列 + COMMENT「读侧（共享列表/版本历史/版本详情/算子契约）直取」 |
| 29 | `:112` 模型版本详情未走共享投影 | 已实现但条目没删 | `dfc/services/publication/gate.py:46` 引 `dfc.services.model.shared`、`:1318 get_model_version`、`:1336 shared_contract.shared_model_version(...)` |
| 30 | `:298-305` 模型 DELETE 405 | 已实现但条目没删 | 文档 `:298` 自记 task-41 补齐（`dfc/web/handlers/model.py:113`、`model.py:1067/1119/1046/1042`、`errors.py:97`、7 passed） |
| 31 | `:340-350` 算子入参/出参闭集 | 已实现但条目没删 | `dfc/common/fieldtype.py:136/275/329`、`operator.py:681 _parse_schema`、`:1041 MAX_PAGE_SIZE`、`:467-474` 长度上限、`:655/692/723`（≤200 项、≤8 KiB、≤200 字段）；57 + 3 passed（文档 `:348`）。**残项**：试算未接 precision、内置算子含 any/json/int64 不可试算 |
| 32 | `:352-359` 画布字段声明/引用完整性 | 口径已变 | #24–27 已闭合；仅剩 `:359` restore 新草稿校验与 409 原子性 |
| 33 | `:460`、`:590` 混合排序 + `GET /operators` 分页信封 | 已实现但条目没删 | `operator.py:1195-1211`；信封 `{items,total,page,size}` 与契约 `:973-979` 一致 |
| 34 | `:113` 排序裁决/统一分页计数 | 未核 | `W-CLASSIFICATION-SHARE` UNRUN，本轮未取证 |
| 35 | `:114` 模型封装受控依赖无独立用例 | **真缺口（验证）** | `path=tests glob=**/*.py pattern="controlled_dependency|封装依赖|控制依赖"` → `matchedTotal=0`（313 个 py 全扫）；改查 `受控|dependency_lock|pinned_dependency` → 44 处命中但全在注释语境，无针对性用例标识；驱动 `installed` 只表示可发现 |

### 3.4 节点 / 调度 / 备份（用户本轮点名项）

| # | 条目（行） | 判定 | 证据 |
| --- | --- | --- | --- |
| 36 | `:93-96` D-174 nodeboot 三项 | 已实现但条目没删 | `dfc/cli/servicectl.py:1675-1677 LIFECYCLE_ENTRIES`（linux `start.sh/stop.sh/uninstall.sh`、windows `start.cmd/stop.cmd/uninstall.cmd`）、`install_lifecycle_entries:1967`（`:1977` 含 LIFECYCLE_SUPPORT）、`_entry_path:1763`、`render_bootstrap_plan:1781`（`:1789-1791`）、`render_boot_task_xml:1706`（BootTrigger+PT1M、IgnoreNew、RestartOnFailure PT1M×3、ExecutionTimeLimit=PT0S、S-1-5-18/HighestAvailable、唯一 Exec `<install_dir>\start.cmd --install-dir`）、`bootstrap_problems:1866`、`validate_bootstrap_plan:1921`（失败 5）、`_install_print:2536` 干跑；落盘通道 `dfc/services/node/upload.py:428 CHANNEL_LOCAL_HARDLINK`、`:430 CHANNEL_SFTP_COMMIT`、`:453 classify_commit_failure`、`:486 plan_landing` |
| 37 | `:93-96` 中「Windows 平台未闭合」表述 | 口径已变 | `dfc/services/node/bootstrap.py:135-140 UNCLOSED_PLATFORMS`、`:260 supported = key not in UNCLOSED_PLATFORMS`——契约 `:1304-1308` 要求无 WinRM 时保持 `supported=false`，属正确行为 |
| 38 | `:21-26` 节点故障与开机恢复 | 已实现但条目没删 | `dfc/services/node/executor.py:97-180` 固定五步 `connect_verify/report_start/worker_start/nats_start/verify_running` + `_RECOVER_COMPONENTS`（report/worker/nats 各一步） |
| 39 | `:87-91` 运行调度策略封口 | 已实现但条目没删 | `dfc/runtime/worker/stage_policy.py:1,71 POLICY_VERSION = "stage_fifo_fit_v1"`（纯函数求解器）；`delta.sql:1689,1704,1747,1767`（stage 准入/调度决策事实表，`policy_version default 'stage_fifo_fit_v1'`）；`test_stage_policy.py` 通过（见第二节） |
| 40 | `:42` 定时调度与副本级保留未做 | 已实现但条目没删 | `dfc/cli/backup.py schedule --print/--out`（`--task backup|retention`、`--backup-at 02:00`、`--retention-at 04:00 UTC`）；`dfc/services/system/backup_schedule.py:124 EXIT_UNKNOWN = 6`（due 判定、`O_CREAT\|O_EXCL` claim、missed exit 4、abandoned_unknown exit 6）；`deploy/servicectl/windows/backup-schedule.md:8-9`「生成器、守护、保留提醒、演练清单均已实现并有测试；**任务未在本机注册**」 |
| 41 | `:47` ≥30d 滚动窗口定时 dry-run/审批调度未做 | 已实现但条目没删 | 同上 `schedule --task retention` + `backup_schedule.py`；本机未注册属授权运维动作，不是代码缺口 |
| 42 | `:2132` 多点恢复触发最早点 | 已实现但条目没删 | `dfc/services/schedule/trigger.py:219 point = _latest_due(row.get("cron"), zone, stored, now)`（`:218`「coalesce_latest：停机跨过多个计划点触发**最近**到期点，不补跑最早的」）、`_advance:181` 以持久 `stored` 做 CAS |

## 四、Top 5 真缺口（含最小实现要点）

1. **SQL 过滤无法校验用户 SQL**（差异文档 `:1494` §9.28.3）
   - 证据：`grep 'validate_sql|sql_check|parse_sql|sql_problems|explain'` 于 `dfc/**/*.py` → 0 命中；现只有「表可读性预览」。
   - 最小实现：在 `dfc/services/resource/` 新增 `sql_guard.py`——只允许单条 `SELECT`、白名单表/列（复用资源 schema）、禁止子查询/函数/DML，返回 422 闭集错误码；预览仍固定 8 行且与校验分离；补 `tests/unit/test_sql_guard.py` 正反例。
2. **Protobuf 输入加工只有配置、无运行时解码**（`:1489` §9.28.2）
   - 证据：`grep protobuf dfc/**/*.py` → `matchedTotal=0`。
   - 最小实现：按契约「不支持就拒绝」——能力矩阵登记 `input.protobuf=false`，配置层出现 protobuf 即 422 `operator.unsupported_input`（不引入伪能力）；若确需支持，改为受限描述符解析（未知字段拒绝、深度/单值上限），并补拒绝用例。
3. **审计/恢复 journal 无独立故障域**（`:47`、`:102`，同 D-05 §6.2）
   - 证据：文档自记「独立故障域 append-only 服务未部署/未取证」；现有为单机 `retention/audit.log` 链 + PG CAS。
   - 最小实现：把链式审计 head/记录导出到独立存储（WORM 桶或独立审计进程），提供 `audit verify --head` 只读校验与「主库不可用仍可读」取证脚本；未部署前条目保持缺口，不得宣称闭合。
4. **retention 审批人无签名、跨机并发未验**（`:47`）
   - 证据：`dfc/cli/backup.py` 审批身份来自命令行声明 + `pg_roles.rolsuper` 校验；catalog 指纹 CAS 依赖本地 `O_EXCL` 文件锁。
   - 最小实现：签发/执行两端记录 `signer_fingerprint`（先落列为占位）+ 双人签名开关；把 `O_EXCL` 锁换成 PG advisory lock，并补跨进程并发用例。
5. **模型封装受控依赖无独立用例 + 算子试算未接 precision**（`:114`、`:350`）
   - 证据：无 `tests/**/test_controlled_dependency*.py`；`fieldtype.py:223 _decimal_value` 已有 scale，但试算路径未把 precision 传入 `canonical_value`。
   - 最小实现：补 `tests/integration/test_controlled_dependency.py`（封装模型被下游引用时依赖可见性/版本冻结正反例）；试算 handler 把字段 `precision/scale` 透传给 `canonical_value`。

## 五、给主控的删条建议

- 直接删除（已实现，共 26 条）：#1–#9、#16、#23、#24–#31、#33、#36、#38–#42；证据行可迁到 `docs/impl/design-sync-*`。
- 改口径（保留但不作缺口，共 7 条）：#12、#13、#17、#18、#22、#32、#37。
- 保留为缺口（共 5 条）：#10、#11、#20、#21、#35；另附验收 UNRUN 类：resource codec 有界性（`dfc/runtime/resources/codec.py:267` 声称 memo/栈/单值/总规模有界，`C-RESOURCE-CODEC` 未取证）、超大文件 64/72 MiB 实测、`W-CLASSIFICATION-SHARE`、`W-SPACE-PURGE-RETENTION`。
- 未核四条（#14、#15、#19、#34）请勿在本轮对外宣称闭合。
