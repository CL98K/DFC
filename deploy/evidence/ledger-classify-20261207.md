# 差异台账分类清点（2026-12-07 20:15，研发侧）

**依据**：用户 2026-12-07 20:10 指示「我要得已解决得问题从差异文档中删掉，不要留了，不符合目前设计得旧问题直接删除」。

**范围**：只读清点 `docs/impl/文档与实现差异.md`（549 行，HEAD `331b73b`，工作区 ` M`，未提交无暂存）中 §3、§4 的每一条，判定其属于下列哪一类，供主 Agent 决定删除与保留。

- **A 类（已解决，可删）**：该条陈述的缺口已被当前代码/证据消除，且证据可重复核验。删除不损失任何未完成信息。
- **B 类（旧问题/与现行设计不符，可删）**：条目或其关键论据引用已失效的行号、已删文件、已被现行设计取代的旧口径，或属于「不是缺口」的设计边界说明。保留会误导读者继续追寻不存在的问题。
- **C 类（真实未闭合，必须保留）**：存在具体缺失行为或缺失真机/真依赖证据，当前仍成立。

**本报告不改文档**。每个判定附可复核证据；判定为 A/B 但读者可能认为仍是缺口的，另在「争议」列写明理由。

**判定口径**（沿用 §3.4 与用户指示）：
- 「已修并实测」= 机制存在 + 单测/集成可在缺端口上重复跑；缺真实 broker/机器导致 skip 的仍算未闭合（C 类，标「部分」并写缺失条件）。
- 不因「文档已补/合同已定」判 A；合同补齐只说明待办已明确，行为未验证仍是 C。
- 不因历史记录存在判 C；若该历史记录已被更强的后续证据取代，判 A 或 B。

---

## 0. 计数现状与不一致

文档自身数字互相矛盾，删除前需先统一（只动标题与 §1 表格，不动条目正文）：

| 位置 | 文档现有说法 | 实际正文 |
| --- | --- | --- |
| §1:13 | 实施与验证缺口 **21** | §3 正文 21 条（9+1+4+7） |
| §1:20 | 未闭合 **26 条** = 21 + 0 + 1 + 4 | 21 + U1 + 4 = 26，与 :13 自洽 |
| §3.1:202 | **0 条** | 0（已清零） |
| §3.6:205 | **1 条**；31 真机 drill 归 §4 UNRUN | **0 条**（正文空；§4.2 也无 R31）← 过期 |
| §3.7:208 | **9 条** | 9 ✅ |
| §3.8:246 | **1 条** | 1 ✅ |
| §3.9:252 | **5 条** | **4 条**（71/81/82/83）← 过期 |
| §3.10:264 | **8 条**（含 80） | **7 条**（80 已删）← 过期 |
| §4.2:323 | **4 条** | 4 ✅ |
| §6.4:476 | 闭合 3 + 未闭合 2 + 部分 21 | 26 ✅（但 §3.6 无条目却有 31 计数） |

**建议**（属 B 类）：§3.6 若按本清点无可删条目，则整节连同「31」悬空引用删除，或补回第 31 条。二者必居其一，不能保留「1 条」标题却无正文。删除后 §1 计数应重算并只保留一个数字。

---

## A 类：已解决，可删（4 条）

| 条目 | 原缺口 | 当前证据（已核实） | 判定理由 |
| --- | --- | --- | --- |
| **41**（:233） | 控制服务退出证据未执行 | `deploy/evidence/task41-control-service-exit-20261207.txt:26` 记 `tests/integration/test_monitor_supervise.py` **5 passed in 51.32s**、`EXIT_BACKOFF=5` 生效 | 三项已落地（保留窗/TLS/NATS 身份）+ 第四项控制服务退出已实测，条目结尾「故本条整体记为部分闭合」已被证据推翻 |
| **81**（:257） | 缺配置按入口分别处理未核 | `dfc/services/setting.py:368 CONFIG_NOT_READY`、`:398-420 get_all(strict_retention=True)`；真 PG + 真 HTTP **76 passed**、retention **24 passed**；`tests/unit/test_monitor_role_environment.py:77/89/96/99/106` | ledger `3-8-3-9.md` 判定「闭合」；`tests/integration/test_retention.py:435`/`:462` 断言 `resp.err == "setting.config_not_ready"`。残留 `dfc/cli/startup_gates.py:214-226` 无独立单测，属间接覆盖，不单独成条 |
| **82**（:259） | EXIT_LEASE=4 未分类核实 | 真机双进程 `SECOND_EXIT=4`、`task-close-82-lease.txt` 两行 epoch=2、`tests/unit/test_servicectl*.py` **161 passed/1 skipped**、`test_b5_svc_lease_exit.py`+`test_cli_launch_lease.py` **11 passed**、`test_cli_lease_keeper.py` **7 passed** | 四类（启动抢占/运行期失租/受管身份/合法停止）均有独立证据。**唯一残留**：`dfc/cli/common.py:356` 文案「转为待命」与本账 :258「首版无 standby」措辞冲突，属文档措辞，不是行为缺口 |
| **R8**（:328） | 8899 旧进程实机复验 | `curl 127.0.0.1:8899/health` → **200**；`netstat -ano` → PID **77148** `python.exe -m dfc.app --port 8899`；新实例绑定 → `BIND_FAIL 10048`；`task-close-R8.txt` 记 health before 200 / after 仍 200 / 无残留 | §4.2 R8 行现写「旧进程观测证据缺失」，与上述实测直接矛盾；ledger `4.md` 判「闭合」。**记录性缺陷保留**：`dfc/app.py:555` `.listen()` 的 `OSError` 未捕获转约定码（实机观察到 exit 1 而非 2），但 `dfc/app.py` 不在本账写域，且不改变「拒绝重复监听」的目标行为 |

> 删除 A 类 4 条后，§1 计数应为 **实施与验证缺口 21−1(41)−1(81)−1(82)=18**、**UNRUN 4−1(R8)=3**，合计 **18+1(U1)+3 = 22 条**。

---

## B 类：旧问题/与现行设计不符，可删（7 条 + 3 处引用）

### B-1 条目级（7 条）

| 条目 | 为什么可删 | 证据 |
| --- | --- | --- |
| **84**（:237） | 「隔离探针 PASS_STATES 与现行合同错配」所指的错配**已修**：探针 CRITERIA 已是 v2.0，`PASS_STATES` 概念不再存在 | `deploy/scripts/node_isolation_probe.py:67` 起 `CRITERIA` v2.0 六条；`--print-criteria` exit 0、`--from-file` 两形状 exit 0、伪造 OK 均 exit 1（`task84-node-isolation-probe-20261207.txt:22/29/33/49/107`）；`dfc/services/node/identity.py:2409 WORKER_ISOLATION_STATES=frozenset({"unknown"})` 与合同一致 |
| **86**（:241） | 属「验证边界·非新增设计」——正文自述「跨实例缓存 404 不构成共享存储设计缺口」，即本条**不是缺口**。其「下一步」是设计侧边界说明 | 条目原文 :241–242；ledger `3-7.md` 对 86 的判定亦为边界观察（`task86-cross-instance-boundary.txt:6` readiness `high_availability={"state":"not_provided"}`） |
| **85**（:239） | 同上，自述「空表不证明写入实现缺失」，是**对历史误读的纠正**而非缺口。真实待办已由 §3.7 第 38 条的 report 链与 §6.2 承载 | :239–240；`task85-component-status-report-chain.txt:35/72` 10 passed、真链 `task38-real-chain-20261207.txt:11-22` |
| **87**（:243） | 同上，正文为「现行接口日志来源生命周期**已要求**旧 writer 隔离→关闭旧 generation→新身份」，即合同已覆盖；证据面 `test_task87_control_instance_fencing.py`+`test_lease_epoch.py`+`test_cli_lease_keeper.py` **12 passed**、`dfc_role_lease_pkey PRIMARY KEY (role, scope)`、spool generation 2 已闭合 1 代 | `task87-duplicate-control-instance.txt:21-24/26-28/32-37/50-51/108-112` |
| **75**（:273） | 所述「`runtime` 层反向依赖 `services`（21 条跨层 import）」**已消除**：全仓正则检索只剩 **1 处**，且是可信装配入口 | `grep -rnE "^\s*(from\|import)\s+dfc\.services" dfc/runtime --include=*.py` → 仅 `dfc/runtime/assembly.py:22 from dfc.services.runtime_ports import service_ports`；其余命中全在注释/docstring（`dispatch.py:17`、`lookup.py:6/49/214/343`、`placement.py:226/602`、`supervisor.py:210/1637` 等）。`dfc/runtime/ports.py:1-20` 12 个 Protocol 已建。**残留风险不是本条**：无 AST/导入图断言防回归，`C-RUNTIME-PORT-BOUNDARY` 在 acceptance-map 仍 UNRUN——但该 map 文件已被删除（见 B-3） |
| **78**（:285） | 九码已按接口 §3.2/§3.2.1 逐码定档（2 公开 422 / 7 内部），本条自述「合同已补·实施与行为验证待补，归并第 61 条」——**归属已移出本节** | 实证：`tests/integration/test_error_catalog.py -k 'not endpoint'` → **8 passed, 1 deselected**；`task-close-78.txt` 记九码一致、七内部码经真 `ApiHandler.write_error` 全落 500 `common.internal_error`、`X-Trace-ID` 在、泄漏=False。剩余（driver_missing 真 HTTP 触发、三条 resource.* 真物化链）应并入第 61 条而非留在此处 |
| **88**（:304） | 「本轮仅补合同，不实现产品或运行期解码」——正文自述**仅合同**。合同已定且实现基线已补，本条对读者的行动指引只剩「按合同核改」，无独立可执行缺口 | `dfc/services/model/io_tree.py:31 IO_TREE_VERSION="dfc-io-tree-v1"`/`:249-269 check_structure`；`dfc/runtime/io_adapter.py:33 STRUCTURE_VERSION`/`:334 check_structure_budget`；`tests/integration/test_io_tree_contract.py`+`tests/unit/test_model_io_tree.py` **82 passed**；`task88-io-tree-16-closure.txt` 5 文件 134 passed。**真实残留**：第 7/9 项（字段手填确认、草稿 restore 与执行恢复材料分离）、第 12/13 项真机 WinSW、第 16 项文档 JSON 逐字比对、真实外部 Mongo E2E——这些应作为**剩余验证项**保留，但不在「§3.10 缺口」位置上，宜并入 §5.3 或 §6.2 |

### B-2 §3.6 整节（0 条正文 + 悬空「31」）

`§3.6 数据库、部署与安全基线（1 条；31 真机 drill 归 §4 UNRUN）`（:205）标题声称 1 条并指向「31 归 §4 UNRUN」，但：
- 正文 :206–207 为空；
- §4.2 只有 R4/R8/R9/R10，**没有 R31**；「31 真机 drill」的实际载体是 §4.2 R4（`W-NODE-BUNDLE-OFFLINE`，依据列「nodes S2」）。

→ 整节可删（或改标题为 0 条并删除 31 指涉）。属 B 类。

### B-3 失效引用（3 处，随条目一并清理）

| 引用位置 | 失效原因 |
| --- | --- |
| :191（§2.x R11 段）、:312（§3.10-88）、:313（研发 16 项 ⑮）、:422（§6 回填表 R11 行）、:452（§6.3 第 2 项）、:484（§7 编号边界段） | `docs/impl/acceptance-map.json` **已在工作区被删除**：`git status --porcelain docs/impl/` → ` D docs/impl/acceptance-map.json`；`tests/integration/test_acceptance_map_integrity.py` **不存在**（`ls` → No such file）。所有「补到 186 条 / 5 passed / 双向替代关系以 map 为唯一机读登记」的表述均已失效 |
| :270（§3.10-73 旧实现索引） | 条目**自注**「旧实现索引：行号已随本轮按合同重写而失效」——保留只会引导读者核已废弃行号；现行状态在 :271 状态行，保留状态行即可 |
| :471（§6.4） | 括注「38/84 的探针修正只在未提交工作区（HEAD `331b73b` 的 CRITERIA 仍旧）」已过期：`deploy/scripts/node_isolation_probe.py:67` 现为 v2.0 CRITERIA |

---

## C 类：真实未闭合，必须保留（18 条）

逐条一句话说明**当前仍缺什么**（均为本轮或既有证据复核结论，非转抄）：

### §3.7（6 条）

| 条目 | 仍缺 |
| --- | --- |
| **35** | 真机 install→stop→uninstall 与四个反例从未执行；`deploy/evidence/task35-winrm-winsw-boundary.txt` 证实本机 WinRM **Stopped**、`5986` 无监听、非管理员 `quickconfig exit=1`；`dfc/services/node/bootstrap.py:135 UNCLOSED_PLATFORMS` 仍含 windows、`:242-246` 两标志 false。制品投送 `executor.py:1924` 仍不支持 |
| **36** | 10 类矩阵只完成 2 类（单组件 KILL、并发 recover）；其余 8 类无 `dfc-*` 服务（`sc query dfc-worker` → 1060）、需共享 PG/NATS、需真实主机重启，全部 UNRUN |
| **38** | 真实 stage 派工与准入端到端未验：`dfc_flow`/`dfc_execution`/`dfc_exec_step` **全 0**（`task38-dispatch-tables-20261207.txt:17`），节点心跳后 `component_status` 无 node 行、`dfc_node.sampled_at` NULL。**证据实际不成立**：正文 :228 记「`tests/unit/test_worker_admission.py` 17 例通过」，本轮实跑 **6 failed, 11 passed**（`TypeError: WorkerSupervisor.__init__() missing 1 required keyword-only argument: 'ports'`，`dfc/runtime/worker/supervisor.py:337` 构造签名新增 `ports`，测试未同步）。该文件已从「通过」退化为「半数失败」，须单列 |
| **39** | `runtime-log-batches`/`entries`/`sources` 三端点未在真实派工链核对——阻塞原因同 38（无已发布 flow、无 `POST /api/v1/executions`）。分源采集（sources=8）与水位已证 |
| **42** | 无 broker 预算事实源接线：库内无 broker/quota 表，`dfc/services/system/alert_targets.py:512` 无源即 `status=unknown/reason_code=broker_no_trusted_source`；`healthy` 只见于注入合成事实的单测 |
| **71** | ②③ 节点包「安装→预检→首报」端到端 UNRUN（缺 Linux/Windows 真机与 WinSW 二进制，`deploy/winsw/` 无可执行文件）；① 真机「删除→outbox→重放」跨进程时序未演练 |

### §3.8（1 条）

| 条目 | 仍缺 |
| --- | --- |
| **42** | 同上（本表与 §3.7 的 42 为同一编号，仅出现于 §3.8） |

### §3.9（1 条）

| 条目 | 仍缺 |
| --- | --- |
| **83** | 独立 heartbeat wire 的服务端两通道已证（`test_node_heartbeat_wire_83.py` **2 passed**、`test_node_heartbeat_wire.py` **13 passed**），但缺：真 `dfc-report` 采集卡死仍发心跳的故障注入、指标阻塞/PG 重启/告警原子性/租约分离矩阵、双 OS 自愈与服务制品。条目自述 `docs/impl/文档与实现差异.md:260` UNRUN |

### §3.10（7 条，与 §3.10 正文 7 条一一对应）

| 条目 | 仍缺 |
| --- | --- |
| **67** | monitor 的 **OS 全生命周期单实例锁与旧子树隔离**无执行证据：`dfc/cli/monitor.py` 中 `acquire_lock`/`SUPERVISOR_LOCK_NAME`/`role_lease`/`LeaseKeeper` 出现 **0 次**，只有 `:587 _DEPENDENCY_LOCK = threading.Lock()`（线程锁）；全仓 OS 排他仅 `dfc/cli/servicectl.py:532/569/582`，且 Windows `start` 未实现（`:946`）。PG 租约侧已证（3.0s TTL 接管 epoch=2、断连 2.0s `renew_error`），但 monitor 侧非 PG 路径为空 |
| **73** | ① 满 1024 桩实测 **5.757s**、`deadline_exceeded=False` → 8s 预算与 `truncated` 在单轮上限内**不可达**，需设计裁决（收紧 1024 还是改写 8s）；② 非回环私网真实多主机扫描 UNRUN（缺第二台节点 + 书面授权）。单测本轮 **27 passed**（正文写 26 例，偏少 1） |
| **76** | 远端命令参数/安装器/服务工作目录/卸载归属一致性已按集成用例改写，但**两类真实 OS 路径** UNRUN：windows 盘符/空格/非 ASCII/重解析竞态；另缺远端主机安装/卸载、已核实非空目录拒绝、链接/重解析竞态。本地证据 `task-close-76-77.txt` 已证自选目录接受与受保护目录拒绝、真实建目录成功 |
| **77** | 回环只验了 **API 自身命名空间**；「实际执行网络命名空间 ≠ API 命名空间」的节点侧调用未实测，DNS/TLS/SSH host key 与原节点身份复核均 UNRUN |
| **75** | 见 B-1：21 处反向 import 已消除（剩 1 处装配入口）。**保留与否取决于是否把「无防回归断言」视为缺口**：`C-RUNTIME-PORT-BOUNDARY` 仍 UNRUN 且其机读载体 acceptance-map 已删。建议由主 Agent 裁决：若按「已修并实测」口径判 A，需补一条「导入方向断言用例」；否则保留为 C 并改写为「缺导入图断言」 |
| **67/73/76/77** 之外的 **88** | 见 B-1 |
| **78** | 见 B-1（已归并第 61 条） |

> 说明：§3.10 正文 7 条为 67/73/75/76/77/78/88。其中 **75/78/88 已在 B-1 判为可删**，**67/73/76/77 判为 C**。故 §3.10 的 C 类实为 **4 条**。

### §4.1（1 条）

| 条目 | 仍缺 |
| --- | --- |
| **U1** | 同一**已运行**步骤采用新 epoch 无证据。`DFC_NATS_URL` 未配 → `tests/integration/test_u1_update_real_bus.py` **整模块 1 skipped**（本轮复核文件存在）；`tests/unit/test_materialize_consumer.py` → 1 passed, 13 skipped。代码侧只有 ready 态取新资源（`dfc/services/exec/resource_update.py:2754-2756`、`:2785-2795`），`dfc/cli/scheduler.py:403` 只推进到 ready，`dfc/runtime/worker/supervisor.py:699` 与 `dispatch.py:824-830` 明示「下一次派工的事」——即设计中已把热更新排除在首版行为之外，需设计确认是否撤销该条 |

### §4.2（3 条）

| 条目 | 仍缺 |
| --- | --- |
| **R4** | 真机 Linux 离线安装→启动→崩溃重拉→卸载完整退出/隔离边界（D-174 缺口 3）。本地 182 passed/5 skipped；`task-close-R4.txt:7` 自述「部分闭合」、`:86` E2 真安装 exit=5（缺 WinSW） |
| **R9** | Windows 周期备份任务注册与完整恢复：非管理员全部被拒（`Access is denied.` exit 1，`task-r9-windows-scheduled-task.txt:29`），管理员 `/ru SYSTEM` 虽创建成功（`:160-189`）但**「重启 OS 后自动启动」未验证**，且控制日志持续 `log.sequence_conflict`。`dfc/services/system/backup_schedule.py:5-7` 只产 XML、**不调 schtasks**、不写注册表；`:32` 自述 XML 未在真机 `/Create`；全仓无「周期备份」实现 |
| **R10** | 可用 PG + 告警 sink 联调：实测 DSN `127.0.0.1:55433` 无监听 → API `PoolTimeout` 裸抛 exit 1（`dfc/app.py:502` 未捕获）、scheduler exit 3；盲区依据 `dfc/services/monitor/write.py:6-9`（monitor 无 `dfc_alert` 表权限）、`alerts.py:11` 只有 EXECUTE、`dfc/cli/scheduler.py:384-387`，无落盘转存队列。恢复重试行为未验证 |

---

## 总结

§3 现有 21 条（§3.7 九、§3.8 一、§3.9 四、§3.10 七），§4 现有 5 条（U1 加 R4/R8/R9/R10）。

| 类 | 条数 | 明细 |
| --- | --- | --- |
| **A 已解决可删** | **4** | 41（§3.7）、81（§3.9）、82（§3.9）、R8（§4.2） |
| **B 旧问题可删** | **7 条 + 1 节 + 3 处引用** | 条目 84/85/86/87（§3.7）、75/78/88（§3.10）；§3.6 整节（0 条正文 + 悬空「31」）；失效引用：acceptance-map 共 6 行（:191/:312/:313/:422/:452/:484）、73 旧实现索引（:270）、§6.4 括注（:471） |
| **C 真实未闭合保留** | **15** | §3.7：35/36/38/39（4）· §3.8：42（1）· §3.9：71/83（2）· §3.10：67/73/76/77（4）· §4.1：U1（1）· §4.2：R4/R9/R10（3） |
| 校验 | 26 | §3：11(C) + 3(A) + 7(B) = 21 ✅；§4：4(C) + 1(A, R8) = 5 ✅；26 全数归属 ✅ |

**删除后的目标计数**（只算条目，不含节标题与引用）：
- **§3 实施与验证缺口：11 条** —— §3.7 六（35/36/38/39）、§3.8 一（42）、§3.9 二（71/83）、§3.10 四（67/73/76/77）。§3.1 与 §3.6 均为 0 条，可整节删除。
- **§4：4 条** —— §4.1 U1（1）、§4.2 R4/R9/R10（3）。
- **合计 15 条**，与 C 类 15 一致。§1 摘要表须同步改为「实施与验证缺口 11 / 待确认 0 / 未核 1 / UNRUN 3」，并把 :20 的「26 条」改为「15 条」。

**注意**：上表 §3.8 的 42 与 §3.7 的 42 是**同一编号在文档两处交叉引用**，正文条目只在 §3.8 出现一次（§3.7 标题提到「42 缩窄」实为 §3.8；原文 §3.7 标题见 :208）。计数时只计一次，故 §3 条目数为 21 而非 22。

**有争议、需主 Agent 裁决的 3 条**：

1. **75**：反向 import 已消除但无防回归断言。若按用户「已解决的就删」口径 → A（删），代价是失去「导入方向不许回退」的台账位；若不删 → 必须改写为「缺 AST 断言用例」而非「21 条跨层 import」。
2. **88**：合同已定、实现基线已补、82 passed，但 16 项收口有 4 项（7/9/12/13/16）真机或端到端未验。建议删除 §3.10 条目、把 4 项剩余验证并入 §6.2「待完成」，避免同一批待办在两处表述。
3. **78**：九码已定档、8 passed，剩余 4 项真实触发未做。建议删 §3.10 条目、并入第 61 条（正文已自述归并），但第 61 条当前在 §2.1 范围内，需确认合并位置。

**发现「证据实际不成立」的实例（供主 Agent 记录）**：

- **§3.7 第 38 条 :228**：「`tests/unit/test_worker_admission.py` 17 例通过」→ 本轮实跑 **6 failed, 11 passed**，`TypeError: WorkerSupervisor.__init__() missing 1 required keyword-only argument: 'ports'`（`dfc/runtime/worker/supervisor.py:337` 构造函数已新增 `ports`，测试 `:95` 未传）。这是当前工作区即可复现的失效，不是历史问题。
- **§6.4 :471**：「38/84 的探针修正只在未提交工作区（HEAD `331b73b` 的 CRITERIA 仍旧）」→ `deploy/scripts/node_isolation_probe.py:67` 现已是 v2.0 CRITERIA，该括注过期。
- **§4.2 R8 :328**：「旧进程观测证据缺失」→ 8899 上 PID 77148 正在监听、health 200，证据已具备。
- **§6.3 :452 与 §6 回填 :422、§7 :484**：引 `docs/impl/acceptance-map.json`「186 条」「5 passed」→ 该文件已在工作区删除，`tests/integration/test_acceptance_map_integrity.py` 不存在（`ls` 确认），引用全部失效。
- **§3.10 第 73 条 :271**：称 `tests/unit/test_node_discover.py` **26 例** → 本轮实跑 **27 passed**（新增 1 例未回填）。
- **§3.8 第 42 条 :248**：行号为旧值（`write.py:29`、`:182-208`、`alerts.py:284-306`、`delta.sql:632-648`/`:700-712`）→ 现为 `write.py:33`/`:187`/`:194`/`:201`、`alerts.py:289`、`delta.sql:703-707`；`§3.9 第 71 条 :255` 引 `部署与运维.md:112` → 实为 `:118`。

---

**核验方式**：本报告所有结论来自本轮实际执行（`grep`/`ls`/`git status`/`pytest`）与既有 `deploy/evidence/` 原文，未修改任何产品代码、测试或 `docs/impl/文档与实现差异.md`；未 `git commit`；未新增顶层文档（本文件位于既有 `deploy/evidence/` 目录）。