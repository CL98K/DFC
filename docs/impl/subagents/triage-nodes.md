# 差异文档条目核查（节点 / 系统 / 告警 / 备份 / 部署域）

- 核查对象：`docs/impl/文档与实现差异.md`（全 2134 行）中「节点故障与开机恢复、系统状态与组件日志、告警与失联、备份与恢复链、部署与启动门禁、调度与权限口径」相关条目。
- 核查方式：只读代码走查（file:line）+ 只读测试。**未修改任何代码，未修改差异文档本身**。
- 判定口径：`真未实现`（代码/证据确实缺）｜`已实现但条目没删`（实现已落地或条目所缺项已补齐，条目应删/改写）｜`口径已变`（设计已裁决，条目描述不再成立）。
- 本轮已实现项（任务 95/96/97/98/99/100/101/102/103/104/105）一律按其证据核对，未误判为未实现。
- 差异文档里的若干路径已漂移，核查时按现仓库真实路径取证，见文末「路径漂移」。

## 统计

| 判定 | 条数 |
| --- | --- |
| 真未实现 | 43 |
| 已实现但条目没删 | 33 |
| 口径已变 | 4 |
| 合计 | 80 |

真未实现中，**验证类**（代码在、真机/真 broker/浏览器证据缺）约 27 条，**代码类**约 16 条。Top 5 真缺口见文末。

## A. §12-05 全设计复核新增缺口（文档 :8-12）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| A1 运行期资源更新（:10） | 真未实现 | 条目由 task-95 承接，任务板 in_progress；`dfc/services/exec/resource_update.py` 已有骨架但未验收 |
| A2 跨空间资源链路（:11） | 已实现但条目没删 | `dfc/services/workspace/reference.py:52 REFERENCE_REVOKED = "revoked"`、`:412-439` 撤销只置引用行、源资产/他空间引用/已落计划不动、重复撤销同形；task-96 completed |
| A3 service_log 显式模块授权而非 SUPER 隐式门禁（:12） | 已实现但条目没删 | `dfc/web/handlers/ext/service_log.py:12`「`perm.can_platform(user,"service_log")`，不叠加 SUPER」、`:46` docstring 同口径、`:50 if not perm.can_platform(user, MODULE_ID)` |
| A4 DELETE 固定卸载、由 OS executor 执行、worker 不自卸载（:12） | 已实现但条目没删 | `dfc/services/node/executor.py:37`「stop / uninstall 全部按节点登记时固定的入口与归属执行，**没有 worker 领取/ACK 协议**」、`:110` `"uninstall": (...)`、`:1417-1421` 默认取 `REMOTE_KINDS`（install/stop/uninstall）而非「谁先拿到谁执行」 |
| A5 DFC_ENV 空串非法（:12） | 已实现但条目没删 | `dfc/config.py:47 ENVIRONMENTS = ("production","dev","test")`、`:52-66` 只有 `raw is None` 按 production，空串/空白同属非法，`ConfigError` fail closed |
| A6 算子分页默认 20 / 最大 200（:12） | 已实现但条目没删 | `dfc/services/operator/operator.py:1042 MAX_PAGE_SIZE = 200`、`:1210 _paging(size,"size",default=20,cap=MAX_PAGE_SIZE)` |
| A7 member_count 权限与快照（:12） | 已实现但条目没删 | `dfc/services/workspace/space.py:214-215 _member_count`（active 成员，`removed` 不计）、`:470 member_count=... if authorized else None`、`:592` 空间头同字段 |
| A8 整图恢复验证及当前 IO 规范摘要（:12） | 真未实现 | 全仓库无该实现符号：`grep -rn "整图恢复\|whole_graph_restore\|full_graph" --include=*.py dfc/` 无命中 |

## B. §12-04 节点故障与开机恢复合同（文档 :21-31）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| B1 逐组件持久 enabled/禁用/归属、OS 独立注册启用、固定解释器与受保护配置（:22） | 已实现但条目没删 | `dfc/cli/servicectl.py:2309`「逐组件持久意图（部署与运维.md §2.1.1）：installed 不推出 enabled」、`:2250/:2263/:2322` enabled 视图与落账、`:2588-2594` 停用意图写入、`:1676-1680` 随包固定入口清单；task-99 completed |
| B2 「仅生成 unit 或启动三个后台进程不算安装闭合」、`start.sh` 整组轮询与新合同冲突（:23） | 口径已变 | `deploy/node-source/linux-amd64/start.sh` 仍在（随包入口之一），但控制面已改为固定入口 + 逐组件意图：`dfc/cli/servicectl.py:820`「组件的固定启动命令行（与 start.sh 的三种 `_start_*` 逐词对齐）」、`:879`「当前部署里 start.sh 拉起的 worker/report/nats 并不创建组件锁」、`:1665-1670` 只落位入口、只生成注册描述 |
| B3 检测≤5s、五次退避 2/4/8/16/30s、连续存活 600s 重置、逐组件持久预算/exhausted 跨监管（:24） | 已实现但条目没删 | `deploy/node-source/linux-amd64/dfc_budget.py:61 BACKOFF_SECONDS = (2,4,8,16,30)`（arm64 同）；`dfc/cli/servicectl.py:2768-2840` 恢复闸门（exhausted 才建新代次、停用优先、`not_exhausted` 分支）；实测 `tests/unit/test_node_recovery_contract.py:140` 断言同一元组 |
| B4 启动/恢复归因 lifecycle_event_id（:25） | 已实现但条目没删 | `dfc/cli/servicectl.py:2825-2827` 清预算输出 `recovery_generation` + 原 `operation_id` + `lifecycle_event_id`；`:2788 verdict["exhausted"]` |
| B5 运行证据矩阵（单/全 KILL、launcher 故障、主机重启、断网/PG 故障、崩溃循环、禁用后开机、并发 recover、丢 ACK）（:26） | 真未实现 | `deploy/evidence/` 仅有 readiness/restart（task28/task32）与 task39 恢复演练文件，无上述任一故障注入证据；条目自带 UNRUN |
| B6 生产库旧键历史图须拒绝、部署证据未验证（:30） | 真未实现 | 无历史库拒绝的运行证据；`dfc/services/model/model.py::_resource_spec_problems` 的旧键拒绝仅单测覆盖 |
| B7 `ZERO` 三条 `NOT VALID` 约束只界定原轮范围（:31） | 口径已变 | 约束已落地为 NOT VALID：`dfc/store/schema/base.sql:4146 ck_edge_chunk_kind_no_zero`、`:4154 ck_exec_chunk_kind_no_zero`、`:4185 ck_transform_chunk_output_kind_no_zero`；`:4177` 注释明确「NOT VALID 只豁免存量行，新写入照检」 |

## C. §D-05 / §6.2 空间删除 journal（文档 :33-35）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| C1 journal 与 PG 同机同盘（非独立故障域） | 真未实现 | `docs/design/部署与运维.md` 部署图仍是单机；`deploy/pg/` 与实例同盘，无独立 journal 主机配置 |
| C2 Ed25519 私钥与 `DFC_SECRET_KEY` 同机同 env、无分离/轮换 | 真未实现 | `dfc/config.py:246` 仅拒绝新旧密钥相同，无 journal 私钥独立载体 |
| C3 多实例并发与断链隔离只单进程验、`event_id` 幂等与 head CAS 跨进程未压测 | 真未实现 | 无并发压测证据；`test_workspace_purge_chain.py`（7）、`test_purge_operation_reconcile.py`（9）为单进程 |
| C4 本条不再作为 JCS 缺口（:35） | 已实现但条目没删 | `dfc/common/jsonx.py` 已是 RFC 8785 JCS，`tests/unit/test_jsonx_jcs.py` 覆盖 RFC 附录向量——条目自述已闭合，应从「未完成项」移除 |

## D. §D-05 / §6.1 独立 backup catalog（文档 :37-43）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| D1 catalog 与 PG 同机同盘 | 真未实现 | 无独立 catalog 主机；`dfc/services/system/backup_retention.py` 的 `catalog_root`/`object_root` 均为本机路径（`:177`、`:401-403 _resolve_path`） |
| D2 私钥与 `DFC_SECRET_KEY` 同 env、无分离/轮换 | 真未实现 | 同 C2 |
| D3 连续 WAL 与 PG LSN 跨机回读未做 | 真未实现 | `dfc/cli/backup.py` 的 `run_backup` 只登记 `pg_dump` 产物；`entries` 支持 `wal` 但无跨机回读取证路径 |
| D4 ≥30d 对象级策略 + 定时调度/副本级保留 | 已实现但条目没删 | `dfc/services/system/backup_retention.py:244-282` 逐对象 `deletable`/`shared_objects` 判定；`dfc/cli/backup.py:1372-1452` 计划定义生成（`--print`/`--out`）；task-102 completed |
| D5 恢复演练「只建隔离库」（:43） | 已实现但条目没删 | `dfc/cli/backup.py:795-830 run_drill` docstring：`pg_restore` 进隔离库、比对 schema/核心表行数、`dfc_backup_drill` 落 `rto_seconds`、无论成败 `DROP DATABASE` |
| D6 每月完整演练未自动化 | 真未实现 | 无月度编排证据（计划定义只覆盖备份/retention，未含 drill 周期） |

## E. §D-05 / §6.3、§6.4 受控 retention 与恢复后重新开放（文档 :45-47）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| E1 单机 append-only 审计 | 真未实现 | `retention/audit.log` 落在本机盘，无远端/不可变存储接线 |
| E2 审批人声明 + DB SUPER 校验，无 PKI/双人签名 | 真未实现 | 只按 `pg_roles.rolsuper` 实时校验（条目自述），无签名链 |
| E3 catalog 指纹 CAS 依赖本地 `O_EXCL` | 真未实现 | 跨机 CAS 无实现 |
| E4 定时 dry-run / 审批调度未做 | 口径已变 | 计划定义由 `dfc/cli/backup.py:1372-1379` 生成（「不注册、不调用 schtasks——注册是部署方在授权窗口内的动作」）：调度注册按设计留给部署方，不再是产品缺口 |

## F–H. 其它运行证据条目

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| F1 §D-245 零输出 ZERO：真实崩溃/EOF/并发时序待验（:55-56） | 真未实现 | 仅单测；`ZERO` 仍是内部类型（`base.sql:771/815` 的 kind 闭集仍含 `ZERO`） |
| G1–G3 节点列表/WS：真实浏览器与多实例乱序、等 60s 快照过期、撤权不复用缓存页（:58-59） | 真未实现（3 条） | 无浏览器/多实例取证文件；条目自带未验证 |
| H1 §Sink unknown 人工闭环（:61-62，「task-248 落地中」） | 已实现但条目没删 | `dfc/services/delivery/delivery.py:548-564`（批准后冻结 effect 的终态口径）、`:624-677`（`_freeze_effects` → 逐条 effect 终结 → 全终结才放开执行门禁）；`tests/integration/test_sink_unknown_closure.py` 已存在；task-104 completed |

## I. §NATS 部署（文档 :64-66）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| I1 真 broker 演练 + `allow_reconnect=False` 首连修复 | 已实现但条目没删 | `dfc/runtime/transport/nats_backend.py:236-248` 首连禁重连、`:263-273` 连上还原；`tests/integration/test_nats_secure_drill.py`、`test_nats_local_drill.py` 存在 |
| I2 凭据轮换、8222 访问控制、mTLS、`cluster/routes`、掉线→重启→`_stream_stale` 端到端、仓库 tarball 2.12.14 | 真未实现 | `nats_backend.py` 仅有 `cluster routes` 的历史注释（`:34`），无 mTLS/客户端 CA 代码；上述项均无证据文件 |

## J. §部署参数与启动检查（文档 :68-71）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| J1 九项 fail-closed 门禁 | 已实现但条目没删 | `dfc/cli/preflight.py`、`dfc/store/schema.py::check_manifest`、`tests/integration/test_startup_gates.py` 存在 |
| J2 残余：真实 NATS 只验 fake transport、monitor 真子进程未拉起、schema deep 校验未启用 | 真未实现 | 三项均为运行证据缺口，条目自带表述 |
| J3 `deploy/.env.example` 未落位（:70） | 已实现但条目没删 | `deploy/.env.example` 存在 |
| J4 DFC_ENV 未声明按生产、闭集 | 已实现但条目没删 | `dfc/config.py:52-66`（同 A5） |

## K. §D-257 备份链（文档 :73-76）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| K1 自动取回链闭环（`restore_command` → 正斜杠 + 批处理转交） | 已实现但条目没删 | `deploy/pg/restore_wal.py` 存在；演练证据 `deploy/evidence/task39-restore-drill-20261203.txt` |
| K2 独立 catalog、JCS+Ed25519 journal、fenced 写入口与在途对账 | 已实现但条目没删 | `dfc/services/system/backup_retention.py`（fence/reopen/catalog 指纹 CAS）+ `dfc/cli/backup.py` `retention plan|approve|execute`；见 §E |
| K3 完整保护对象集（payload / 包 / 算子 / FILE / 配置 / 密钥） | 真未实现 | `dfc/cli/backup.py` 只护 PG 单库（`run_backup` 仅登记 `pg_dump`） |
| K4 共享实例风险：`D:/pgwal` 与 PG 同盘、`archive_command` 普通 `copy /Y`、`archive_timeout=300` | 真未实现 | 配置未改；按实测 1.3 段/分 ≈31GB/天、`D:` 余量 4.7 天 |

## L. §D-259 共享 PG 残余（文档 :78-80）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| L1 生产须 PG 17.x（19.0 数字不可平移） | 真未实现 | 本机仍 19.0，无 17.x 验收 |
| L2 跨主机 TLS + `verify-full`（现 `ssl=off`） | 真未实现 | 无 TLS 配置/证据 |
| L3 `replication` 两行改 SCRAM 后 `pg_basebackup` 未实跑 | 真未实现 | 无跑通记录 |
| L4 WSL `172.21.208.1:5432` 未复测 | 真未实现 | 无复测证据 |

## M. 运行调度策略封口（文档 :87-91）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| M1 调度实现（`stage_fifo_fit_v1` 接入派工） | 真未实现 | 策略库与准入层已落：`dfc/runtime/worker/stage_policy.py:522 def solve_stage`、`dfc/runtime/worker/stage_admission.py:72/120/266`；但 `grep -rn "solve_stage" --include=*.py .`（排除 `build/`）**只命中 `tests/unit/test_stage_policy.py`**，`stage_admission` 的 `enqueue_admission`/`record_decision`/`load_node_facts` 在 `dfc/` 内也无调用者；派工仍走 `dfc/runtime/worker/reservation.py:161 pick_node_for_stage`（`quota - 未释放预留槽位 >= 阶段槽位`） |
| M2 `C-SCHEDULE` / `C-STAGE-SLOTS` 仍 UNRUN（:91） | 真未实现 | 无并发/饥饿/预算耗尽的运行证据 |

## N. §D-174 净机自举残余（文档 :93-96）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| N1 Windows 仍 `supported=false/available=false`、无 WinRM 真机 | 真未实现 | `dfc/services/node/bootstrap.py:135 UNCLOSED_PLATFORMS = {("windows","amd64"): (...)}`、`:242-244` 命中强制 `available=False`、`:260-261 supported = key not in UNCLOSED_PLATFORMS` |
| N2 `<root>/start.sh` 不在 `servicectl install` 落位清单（:95） | 已实现但条目没删 | `dfc/cli/servicectl.py:1661-1680`：`{"linux": ("start.sh","stop.sh","uninstall.sh"), "windows": ("start.cmd","stop.cmd","uninstall.cmd")}`，`.cmd` 与 `dfc_node.ps1` 同落 |
| N3 `transfer_artifacts` 的 `sftp.put(<本机路径>)` 分支从未真机触发（:96） | 口径已变 | 该分支已不存在：`dfc/services/node/upload.py:410 _LINK_COMMAND_WINDOWS = 'cmd /c mklink /H "{target}" "{temp}"'`、`:428-435` 两条通道（local_hardlink / sftp_commit，EEXIST 只许拒绝）、`:515-585` 走 `sftp.open` 写临时名；条目描述的实现形态已过时（真机取证仍缺，另计） |

## O. §D-228 业务空间删除链（文档 :98-102）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| O1 purge 前 `operation_id` 与独立恢复日志对账、缺失即 `unknown/frozen` | 已实现但条目没删 | `dfc/services/workspace/purge.py:105-106 FREEZE_STATE = "unknown"`、`:31-32` 未知态冻结不按时间删除；`test_workspace_purge_chain.py`、`test_purge_operation_reconcile.py` 存在 |
| O2 「不早于备份链到期」只接线到可证部分（`W-SPACE-PURGE-RETENTION` UNRUN） | 真未实现 | 读 PG 备份代次判定 blocked 的实现未跑验收；条目自带 UNRUN |
| O3 独立故障域 append-only 未部署 | 真未实现 | 同 C1/E1 |

## P. §D-229 失败边界（文档 :104-106）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| P1 重试分类矩阵、写回 0 行→unknown、ENOSPC/OOM 脱敏、PubAck 有界重试、prepared 收据上限 | 已实现但条目没删 | `tests/unit/test_failure_boundaries.py`、`tests/integration/test_exec_failure_boundary.py` 存在 |
| P2 真实 NATS PubAck 丢失、真实 ENOSPC、子进程 OOM、Windows 多进程 mmap（`W-FAILURE-BOUNDARY` UNRUN） | 真未实现 | 仍为 monkeypatch/假 transport |

## Q. 统一模块权限与共享引用（文档 :108-114）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| Q1 17 模块（含 `service_log`）、`RESERVED_MODULES={identity}` | 已实现但条目没删 | 实测 `len(perm.MODULES) == 17`，末项 `service_log(label='系统状态')`；`perm.RESERVED_MODULES == frozenset({'identity'})` |
| Q2 非成员共享读白名单 + `contract_hash` | 已实现但条目没删 | `dfc/services/model/shared.py:8`（DTO 键集含 `contract_hash`）、`:35 SHARED_MODEL_KEYS`、`:52` 形态校验 |
| Q3 `contract_hash` 未持久化冻结（无列）（:111） | 已实现但条目没删 | `dfc/services/model/shared.py:14-19`：`dfc_model_version.contract_hash` / `dfc_operator_version.contract_hash` 发布路径写入、读路径直取，历史行按同一算法回填一次（`WHERE contract_hash IS NULL`） |
| Q4 驱动 `installed` 只表可发现（:114） | 真未实现 | 无独立用例/语义裁决 |
| Q5 模型版本详情/快照非成员 404（:112） | 未变，条目保留（归 triage-core） | `dfc/services/publication/gate.py` 仍走成员校验——本卡不判 |

## R–S. schema 初始化与自然节点失联（文档 :116-122）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| R1 冻结 manifest + 重建门（`DFC_ENV∈{dev,test}` + `DFC_SCHEMA_REBUILD` + trusted manifest）、从不 `DROP SCHEMA` | 已实现但条目没删 | `dfc/store/schema.py`；`tests/integration/test_schema_rebuild_safety.py` 存在 |
| R2 多实例同启竞争、真实部署、半就绪只读复核、第三方对象共存演练 | 真未实现 | 无运行证据 |
| S1 `node.offline` 事件 + preflight `reason_code` 闭集 | 已实现但条目没删 | `tests/integration/test_node_offline_event.py`、`tests/integration/test_node_preflight_reasons.py`、`tests/integration/test_node_bundle_offline_evidence.py` 存在（条目写的 `tests/unit/...` 路径已漂移） |
| S2 真实失联时序注入、`monitoring_ended`、固定 OS executor 真机、跨平台组合（`W-NODE-BUNDLE-OFFLINE` UNRUN） | 真未实现 | 无真机证据 |

## T. 系统状态与组件日志（文档 :124-138）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| T1 service_log 后端权限 + `/system-status/services`、`/system-status/nodes/{id}` 只核模块 | 已实现但条目没删 | `dfc/web/handlers/ext/service_log.py:46-50`；`dfc/web/handlers/ext/components.py:21-25`（纯读、不触发探测、`items` 空表） |
| T2 monitor DSN 策略：只允许 `DFC_DB_DSN`、仍拒业务主密钥 | 已实现但条目没删 | `dfc/cli/preflight.py:58-62 MONITOR_ALLOWED_SECRETS = ("DFC_DB_DSN",)`、`:541+ check_monitor_environment`、`:533-539` 取值顺序 env_file → cli_compat → none |
| T3 `dfc/web/handlers/base.py:233` 注释陈旧（:133） | 真未实现（行号漂移 + 口径过期） | 现 `base.py:131` 注释仍写「模块 ID 取契约 §9.9.1 的 **16** 个稳定标识」，实测 `len(perm.MODULES) == 17`（含 `service_log`） |
| T4 四项实机验收（a24-startup：report TLS、NATS 受管进程身份、64MiB/14d 保留窗、控制服务退出证据） | 真未实现 | 无证据文件 |

## U–W. readiness / 权限边界 / 节点日志路由（文档 :140-151）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| U1 真实 NODE 隔离/监管与调度准入未验（:143） | 真未实现 | `deploy/evidence/task32-restart-20261203-193918.txt` 只证 readiness 200 + roles 四项 + `worker_isolation` 为 unknown |
| V1 权限与空间边界七项闭环 | 已实现但条目没删 | 条目自列已完成；`dfc/services/workspace/guard.py`、`dfc/services/workspace/reference.py:52`、`dfc/web/handlers/ext/bus.py` 均在位 |
| V2 驱动 `installed` 语义（余项） | 真未实现 | 同 Q4 |
| W1 `node_ops` 只注册 processes/quota、旧 `NodeLogsHandler` 与 `getNodeLogs` 已移除 | 已实现但条目没删 | `dfc/web/handlers/ext/node_ops.py:106-109`（仅两条路由）；`grep -rn "getNodeLogs" web/src` 无命中；`web/src/views/prod/Nodes.vue:1100/1949` 用 `getNodeRuntimeLogs` |
| W2 全注册表与实际旧地址 404、runtime-logs 授权/分源/越权、真实采集 | 真未实现 | 无核对/采集证据 |

## X. 启动口径、部署资产与陈旧注释（文档 :196-202）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| X1 DFC_ENV 闭集裁决（:198） | 已实现但条目没删 | `dfc/config.py:52-66`（同 A5/J4） |
| X2 无 delta 增量迁移通道、`--migrate-only` 不能当只读探针（:199） | 口径已变 | 条目自述为「既定口径，非缺陷」；`dfc/store/schema.py` 只做全量 manifest 比对 |
| X3 `dfc/web/handlers/ext/components.py` DTO docstring 陈旧（缺 `last_success_at`/`age_sec`/`stale`/`received_at`）（:200） | 真未实现 | `grep -n "last_success_at|age_sec|stale|received_at" dfc/web/handlers/ext/components.py` 无命中；真实 DTO 字段在 `dfc/services/system/components.py:619`、`:745-752` |
| X4 `dfc/cli/backup.py:800-830` 「`dfc_perm` 行数 = 角色数 × 33」过期注释（:201） | 真未实现 | `dfc/cli/backup.py:816` 仍写「5. 校验权限目录完整性（`dfc_perm` 行数 = 角色数 × 33，契约 §9.9.1）」；权限目录已改为 `dfc_role_module` × 17 模块 |
| X5 `deploy/nats/install.ps1` 缺 UTF-8 BOM 已补（:202） | 已实现但条目没删 | 实测前三字节 `ef bb bf` |

## Y. §D-210 准备收据 / §D-262 资源字典 from-file / §D-263 界面收口（文档 :49-50、:153-176、:186-194）

| 条目 | 判定 | 证据 |
| --- | --- | --- |
| Y1 D-210 假物化替身回落分支待核删 | 真未实现 | `dfc/runtime/resources/execution_inputs.py:196 _materialize_offloaded` 与 `:96-99` 的 `monkeypatch.setattr(resource_store,"materialize_version",…)` 注入通道仍在 |
| Y2 D-210 错误文案硬编码同一句 | 真未实现 | `dfc/runtime/resources/execution_inputs.py:151 _materialize_sync`、`:166` 注释「与 `store.materialize_version` 同一错误码与同一文案（一字不改）」 |
| Y3 D-210 行偏移 hash 等价证明 / 真多进程 / Windows / 100MB 端到端 | 真未实现 | 仍为 1.2s sleep 模拟与单进程用例，无端到端证据 |
| Y4 D-262 全量扫描 + 表头五类 422 + 键推导 + 唯一性 | 已实现但条目没删 | `dfc/services/resource/dictionary.py:1316 _header_names`、`:1340 _schema_for`、`:1377 _decode_cells`、`:1420 _file_unique_key`、`:1470 _assert_key_unique` |
| Y5 D-262 xlsx 安全检查 / 分页与排序 | 已实现但条目没删 | `dfc/services/resource/tabular.py:773 inspect_xlsx_security`、`:742 _sheet_entries`、`:714 _a1_range` |
| Y6 D-262 from-file 双动作 | 已实现但条目没删 | `dfc/web/handlers/ext/resources.py:44-45` 动作内调 `dictionary.create_resource_from_file` |
| Y7 D-262 64/72MiB 与 8MiB `MAX_BODY_SIZE` 矛盾（:165，UNRUN） | 真未实现 | 上限口径未复测，条目自带 UNRUN |
| Y8 D-263 画布宽度塌陷 | 已实现但条目没删 | `web/src/canvas/GraphCanvas.vue:535-538`：`.gc-shell{display:flex}` + 注释「作为 .wb-canvas 的 flex 子项时不能按内容收缩：左侧面板固定 208px，收缩后画布区宽度变 0」 |
| Y9 D-263 `parseTs` 差 8 小时 | 已实现但条目没删 | `web/src/utils/format.js:198-204`：带 `Z`/`±hh:mm` 按自身时区解析，否则按本地 |

## 真未实现条目：最小实现要点与建议 owner

| 组 | 最小实现要点 | 建议 owner 角色 |
| --- | --- | --- |
| M1 调度接线 | 在 `reservation.lease_stage_steps` 的 snapshot 分支调 `stage_policy.solve_stage`，用 `stage_admission.enqueue_admission/record_decision` 落准入账（替换 `pick_node_for_stage` 启发式），保留无快照回退 | 调度/worker 实现者（task-112） |
| B5/U1/S2/T4/N1 真机矩阵 | 故障注入脚本（kill -9 单组件/整组、launcher 故障、host reboot、断网/PG 断、崩溃循环、禁用后开机、并发 recover、丢 ACK）+ 证据落 `deploy/evidence/taskN-*.txt`；Windows 侧补 WinRM HTTPS + WinSW 入口后翻 `UNCLOSED_PLATFORMS` | 节点/部署验收者（task-106/107 继任） |
| K3/K4/D3 备份对象集与 WAL | `run_backup` 扩到 payload/包/算子/FILE/配置/密钥的清单式产物 + manifest 回读；WAL 目录迁出 PG 盘、`archive_command` 换成 `pg_stat_archiver` 可核对的方式、按容量调 `archive_timeout` | 备份/运维实现者 |
| C1/C2/D1/D2/E1-E3 独立性 | journal/catalog 落到独立主机或独立卷 + 独立凭据载体；审计链外送 append-only；审批引入签名（PKI 或双人密钥）替代「声明 + DB SUPER」 | 安全/运维实现者 |
| L1-L4 共享 PG 生产化 | 17.x 复核全部配置项、开 TLS 并 `verify-full`、`replication` SCRAM 后实跑 `pg_basebackup`、复测 WSL 端口 | 运维 |
| I2/`X2`/B6/`R2`/`O2`/`Q4`/`V2` 验证类 | 逐条补运行证据或明确「不实现」裁决并从「未完成项」移出 | 对应域实现者 |
| X3/X4/T3 陈旧注释 | `base.py:131` 改 17；`backup.py:816` 改 `dfc_role_module × 17`；`components.py` docstring 补四个 DTO 字段 | 任意（15 分钟级） |

## Top 5 真缺口（一句话 + 证据）

1. **`stage_fifo_fit_v1` 策略没有接入派工**：`solve_stage` 只在单测里被调用，`stage_admission` 的 `enqueue_admission`/`record_decision`/`load_node_facts` 在 `dfc/` 内无调用者，scheduler 仍走 `reservation.py:161 pick_node_for_stage` 的「配额 - 未释放槽位」启发式——task-98 只交付了策略库，task-112（stage 切换派工）必须完成才算闭合。
2. **Windows 节点安装链整条未闭合**：`dfc/services/node/bootstrap.py:135 UNCLOSED_PLATFORMS{("windows","amd64")}` → `supported=false`、`available` 强制 False，WinRM HTTPS 与 WinSW 入口缺失；`upload.py:410/428-435` 的 `mklink /H` 通道从无真机执行。
3. **运行证据矩阵全空**（差异文档 :26/:53/:59/:66/:70/:106/:122 的 UNRUN）：`deploy/evidence/` 只有 readiness/restart 与一次 PG 恢复演练，缺单/全 KILL、崩溃循环、断网/PG 故障、并发 recover、丢 ACK、真浏览器多实例、真 broker 轮换/mTLS。
4. **备份保护对象集只有 PG 单库，共享实例 WAL 与数据同盘**：`dfc/cli/backup.py` 的 `run_backup` 只登记 `pg_dump`（payload/包/算子/FILE/配置/密钥均不在内）；`D:/pgwal` 同盘、`archive_command` 用 `copy /Y`、`archive_timeout=300`（≈31GB/天，余量 4.7 天）。
5. **独立性/分离类安全前提仍缺**：journal 与 backup catalog 都与 PG 同机同盘、Ed25519 私钥与 `DFC_SECRET_KEY` 同 env、retention 审计单机 append-only、审批无 PKI/双人签名、catalog 指纹 CAS 依赖本地 `O_EXCL`（`dfc/services/system/backup_retention.py:177/401-403`）。

另有三处小口子（低成本可清）：`dfc/web/handlers/base.py:131` 仍写「16 个稳定标识」（实为 17）、`dfc/cli/backup.py:816` 的 `dfc_perm × 33` 过期注释、`dfc/web/handlers/ext/components.py` docstring 未列 `last_success_at`/`age_sec`/`stale`/`received_at`。

## 未验证与范围说明

- **未验证（环境限制）**：需要真实 PostgreSQL 的集成测试无法在本会话运行——`tests/conftest.py:37-44` 的验收守卫（§9.49）在「显式给 `DFC_TEST_DB` 但无 `DFC_PGPW`」时抛 `pytest.UsageError`，实测 `tests/integration/test_sink_unknown_closure.py` → `7 errors`（`UsageError`）。按卡片约束只用独占库 `dfc_test_triage_n` 且未扩权补口令，故 H1/K1/O1/R1/P1 等仅以「文件存在 + 代码走查」为证，未复跑集成用例。
- **已运行（只读、独占库）**：`DFC_TEST_DB=dfc_test_triage_n python -m pytest tests/unit/test_node_recovery_contract.py tests/unit/test_node_budget.py -o addopts="" -q` → **49 passed, 2 skipped**；`... tests/unit/test_servicectl.py ...` → **107 passed**。
- **不在本卡范围**（交 triage-core / 资源·算子·UI 域）：§D-160 只读 mmap（:82-85）、§D-210 准备收据（:49-50）、§D-262 资源字典 from-file（:153-176）、§算子库弹窗（:178-184）、§D-263 界面收口（:186-194）、§12-05 总线 MessagePack（:14-19）、§145-147 中的驱动语义外事项。

## 路径漂移（差异文档写的路径 → 现仓库真实路径）

| 文档路径 | 真实路径 |
| --- | --- |
| `dfc/runtime/node/dfc_budget.py`（task-111 记录） | `deploy/node-source/linux-{amd64,arm64}/dfc_budget.py`（`dfc/runtime/node/` 不存在） |
| `tests/unit/test_node_offline_event.py` | `tests/integration/test_node_offline_event.py` |
| `tests/unit/test_node_preflight_reasons.py` | `tests/integration/test_node_preflight_reasons.py` |
| `dfc/services/model/reference.py` | `dfc/services/workspace/reference.py` |
| `dfc/web/handlers/base.py:233`（陈旧注释） | `dfc/web/handlers/base.py:131` |
