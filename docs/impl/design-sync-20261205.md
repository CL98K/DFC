# 全系统设计与实现审计（2026-12-05）

## 1. 结论与边界

本报告按当前七份设计文档核查业务链与关键实现。最新确认的业务规则是唯一目标；被替代的历史裁决、过渡方案和兼容口径不作为研发依据。实现中的旧分支由研发删除，本轮只编辑文档，不修改产品代码、数据库、节点或运行服务。

**结论：审计及文档整理不能等同于系统功能完成。** 下表仍有源码可定位的实现偏离；实际数据库、节点、broker、浏览器及故障恢复没有端到端验证，不能宣称系统验收通过。

报告区分三种证据：

- **源码确认**：静态读到触发条件及相关调用链，不代表已在现场复现。
- **隔离实测**：实际运行本地纯函数或隔离单测，仅覆盖所列目标。
- **UNRUN**：尚未运行对应验收、跨进程链路或真实外部系统验证。

工作区存在其他执行者的并发源码更新。本轮后续回读已发现节点日志前后端同步变更，因此撤销旧报告中“旧日志路由仍注册、前端仍请求旧接口”的当前缺陷结论。未使用 Git 差异作为修改归属证据：当前目录执行 Git 状态检查返回 `fatal: not a git repository (or any of the parent directories): .git`。

## 2. 覆盖清单

| 设计文档 | 本轮覆盖的业务链 | 实现核查与边界 |
|---|---|---|
| [主架构](../design/数织云DFC架构设计.md) | 分域覆盖架构各章：控制面、数据面、数据源/资源/模型/算子、流程/调度、节点、执行总线、权限空间、持久化恢复及附录 | 三名只读审计成员分别核查对应实现，Lead 回读高风险发现；不表示每一行源码或每个故障窗口都已遍历 |
| [接口契约](../design/接口契约.md) | 数据源、模型、算子、流程、发布、调度、执行、节点、空间、身份、设置、日志、告警相关合同 | 定向核对 handler/service/runtime/UI；不是全部路由逐个 HTTP 调用 |
| [数据源块切分设计](../design/数据源块切分设计.md) | 有界读取、SQL 分页、Kafka 持续读取、写回与字段语义 | SQL/Kafka 与资源发布重点回读；Mongo/Redis/FILE 的全部运行分支未验证 |
| [可观测性](../design/可观测性.md) | 进程与依赖状态、心跳采样、日志源、权限、预算及告警恢复 | 静态核查并复跑监控/组件质量隔离单测；未运行真实日志上报与告警恢复链 |
| [部署与运维](../design/部署与运维.md) | 环境启动门禁、节点登记/安装/维护、固定 OS 执行器、重启及恢复约束 | 未执行安装、停止、卸载、部署、生产写入或跨平台实机演练 |
| [测试与验收](../design/测试与验收.md) | 将业务门禁与对应源码对照，保持未运行项目 UNRUN | 仅 §5 指定的 43 个隔离单测实际运行；没有批量执行全部验收 ID |
| [未决项](../design/未决项.md) | 当前规则、固定枚举、设置及设计引用一致性 | 文档走查，不代表持久化结构或所有权限组合已运行验证 |

## 3. 需研发处理的问题

P1 表示可能影响数据正确性、授权或恢复可信度，应优先处理；P2 表示明确的合同实现缺口。下列严重度用于工程排序，不替代现场影响评估。表中源码位置是本轮读到的位置，后续并发修改后应重新定位。

| 编号/优先级 | 触发与影响 | 源码证据 | 当前结论与处理方向 |
|---|---|---|---|
| A01 / P1 | PostgreSQL/MySQL 的 `update_columns=[]` 被当成未指定，冲突时更新非匹配列，违背“空列表不更新”的合同 | [SQL 写回](../../dfc/runtime/connectors/sql.py#L697)，MySQL 同类分支约 L773 | 源码确认，PostgreSQL SQL 生成已隔离复现。区分显式空列表与缺省，不回退为所有列；真实数据库 UNRUN |
| A02 / P1 | 无排序键 SQL 只读取一个受限批次后结束；query 资源调用该读取链时可能发布截断资源 | [SQL 读取](../../dfc/runtime/connectors/sql.py#L335)、[资源刷新](../../dfc/runtime/resources/refresh.py#L476) | 源码确认。无可靠 keyset 时仍须完整流式遍历，不得以首批充当完整资源；外部 SQL 与大数据量 UNRUN |
| A03 / P1 | Kafka 达到空闲超时即发送 EOF 并关闭消费者，使持续任务把暂时无消息当作数据结束 | [Kafka 读取](../../dfc/runtime/connectors/kafka.py#L466) | 源码确认。区分持续模式与有界截止，不以 idle timeout 结束持续流；真实 broker UNRUN |
| A04 / P1 | 写回映射取 `row.get(field)`，源字段缺失时可能静默写成 NULL | [参数组装](../../dfc/runtime/connectors/sql.py#L545) | 源码确认。字段缺失与显式 NULL 分开校验并定位错误；数据库写回 UNRUN |
| A05 / P1 | transform/load 沿血缘重新构造 extract 的 SourcePlan，并重放上游算子；源变化时各步骤不一定处理同一冻结块 | [计划构造](../../dfc/runtime/worker/placement.py#L426)、[子进程入口](../../dfc/runtime/worker/child.py#L86)、[步骤运行](../../dfc/runtime/step/runner.py#L246) | 源码调用链确认。生产步骤应消费前序总线块及冻结身份，而不是重新读原源；NATS 类存在不能证明该链已接入。跨进程/重试 UNRUN |
| A06 / P1 | execution 查询仍按 `flow_owner` 过滤，而不是冻结空间与当前授权；成员或动作撤销后的可见性/停止权限可能不符合合同 | [执行范围](../../dfc/services/exec/execution.py#L164)、[执行 handler](../../dfc/web/handlers/exec.py#L54) | 源码确认存在旧授权谓词。统一读、停止及钻取的当前空间授权；未做多用户 HTTP 越权复现 |
| A07 / P1 | 调度列表返回数组，流程页却读取 `data.schedule`，无法载入 revision，保存可能缺少 `If-Match`，并把存在 cron 的已禁用任务显示为启用 | [流程页](../../web/src/views/prod/FlowDetail.vue#L751)、[调度列表](../../dfc/web/handlers/ext/schedule_list.py#L37) | 源码确认信封不一致。按实际列表选取目标并载入 revision/enabled；浏览器和 HTTP UNRUN。ETag 正则疑点已实测撤销，不是缺陷 |
| A08 / P1 | 停止路径没有足够证据证明已冻结并排空接受边界；取消可直接映射 STOPPED | [停止服务](../../dfc/services/exec/execution.py#L534)、[worker 监管](../../dfc/runtime/worker/supervisor.py#L1148)、[结束归并](../../dfc/runtime/worker/finalize.py#L59) | 静态缺口。按冻结 offset/在途 drain/回执条件结束，不能以 cancelled 代替完成证明；在途故障注入 UNRUN |
| A09 / P1 | 运行块编码仍包含 pickle 序列化/反序列化和 JSON 回退，不符合当前 MessagePack-only 合同 | [块编解码](../../dfc/runtime/connectors/base.py#L186) | 源码确认。研发删除旧兼容分支并接入严格格式校验；不能通过修改当前合同继续接受旧格式。原 bytes/hash、不可变 pins 与审计保护不删除 |
| A10 / P1 | 改密事务锁定会话时未读取/判定 `revoked_at`，撤销保留行与锁内会话有效性判断不一致 | [改密事务](../../dfc/services/auth/service.py#L198)、[会话撤销](../../dfc/services/auth/session.py#L268) | 源码确认。锁内复核当前撤销状态并拒绝；并发事务复现 UNRUN |
| A11 / P1 | journal append 后记入内存，fetch 可返回缓存；删除确认可能没有独立持久化回读证据 | [journal](../../dfc/services/workspace/journal_service.py#L143)、[删除 outbox](../../dfc/services/workspace/deletion_outbox.py#L249) | 静态发现。区分缓存查询与权威介质回读，按合同完成签名/链/持久化验证；断电、磁盘及篡改注入 UNRUN |
| A12 / P1 | 审计归档只 SELECT 旧十列后删除原行，可能丢弃新增的空间/事件等字段 | [归档删除](../../dfc/services/retention.py#L179)、[审计表](../../dfc/store/schema/base.sql#L196)、[审计写入](../../dfc/services/auth/audit.py#L372) | 源码确认列集合不完整。归档保存完整当前事件，再满足持久化确认才删除；实际归档恢复 UNRUN |
| A13 / P1 | 已建立的跨空间引用使用时再次要求源空间成员及源 read 权限，会拒绝合同允许的共享发布资产与目标空间持久引用 | [引用复验](../../dfc/services/workspace/guard.py#L153)、[模型发布](../../dfc/services/model/publish.py#L324)、[发布服务](../../dfc/services/release/release.py#L206) | 源码确认。按目标空间授权、冻结引用及对象存活等当前合同复验；不能把后续使用退回源空间成员制。多账号场景 UNRUN |
| A14 / P2 | 编译出口选最后拓扑虚拟表，而不是 output 实际连接的虚拟表/已确认字段，可能生成错误 IO 契约 | [编译出口](../../dfc/build/compiler.py#L853) | 源码确认。出口从实际 output 连接与字段合同生成；多分支编译/发布实测 UNRUN |
| A15 / P2 | 保存层 start/input/end 仅检查“至多一个”，未完成保存必须齐备四类节点的门禁 | [模型保存校验](../../dfc/services/model/model.py#L1884) | 源码确认。编辑时可删除；POST、合并后 PUT、restore 保存必须有 start/input/end 各一个及至少一个 output。发布侧校验不能代替保存校验 |
| A16 / P2 | resource 出边仍只允许 vtable，拒绝已确认的 resource→operator 链 | [服务端结构校验](../../dfc/services/model/model.py#L1909)、[画布校验](../../web/src/canvas/canvasKit.js#L180) | 源码确认。前后端按当前允许拓扑统一；资源边仍是表依赖，不新增第二条数据流 |
| A17 / P2 | 资源刷新使用固定 500 万行上限、整批累积及打包副本，未达到有界完整物化目标 | [资源刷新](../../dfc/runtime/resources/refresh.py#L56)、[资源编码](../../dfc/runtime/resources/codec.py#L49) | 已知实现目标缺口，不冒充新增运行回归。按当前完整性与内存预算实现；大资源和 mmap 安装 UNRUN |
| A18 / P2 | 在线资源更新的启动 manifest 身份不足以证明实际输入切换，runner 仅启动时打开输入 | [dispatch](../../dfc/runtime/worker/dispatch.py#L580)、[资源更新](../../dfc/services/exec/resource_update.py#L2138)、[runner](../../dfc/runtime/step/runner.py#L241) | 静态链路缺口；已有准备/就绪状态机，不应误报为全未实现。验证实际边界切换、全候选准备与回退 fencing；运行 UNRUN |

## 4. 节点、日志与自动部署

### 4.1 当前代码事实

- [登记服务](../../dfc/services/node/node.py#L865) 写入 pending 节点和安装归属；[新增表单](../../web/src/views/prod/Nodes.vue#L1438) 调用 create 后提示等待心跳，没有串起自动 install。因此“新增即自动部署”的用户期望仍未由这条调用链满足，不能把 pending 当成已安装。
- [节点执行器配置](../../dfc/cli/node_agent.py#L181) 限定节点身份，[启动循环](../../dfc/cli/node_agent.py#L215) 仅在显式开启 OS 执行开关时执行维护。还需实际核查执行器部署位置、身份绑定和待执行 install 的领取链，不能仅靠页面登记推断远端服务已运行。
- 当前 [节点页](../../web/src/views/prod/Nodes.vue#L1583) 已调用 `getNodeRuntimeLogs`，按 worker/report 及游标加载；[路由表](../../dfc/web/handlers/ext/node_ops.py#L106) 已无整节点文本日志路由。此为并发源码更新后的回读事实，不是本轮产品修改，也不代表真实日志采集已验证。

### 4.2 仍需运行验证

新增节点的信息与日志依赖合法首报、源身份、实例匹配、采集上报和读取权限。没有首报时不能补造 OS/CPU/进程或用本机日志代替目标节点；暂无日志本身也不能证明采集故障。现场空日志的具体根因本轮未确认。

用户要求“自动部署，维护仅按需人工触发”仍须形成可验证的登记→安装→组件启动→首报→日志闭环。当前维护的 drain/resume 是持久状态变更，不是自动限时解除；故障/开机自动恢复与人工安装维护是不同机制。本轮清理不自行新增自动部署 API、放宽远程执行授权或执行实机安装。

## 5. 实际运行的检查

工作目录：项目根目录。

```bash
./.venv/Scripts/python.exe -B -m pytest tests/unit/test_monitor.py tests/unit/test_component_quality.py tests/unit/test_node_agent_executor_binding.py -q -p no:cacheprovider
```

本轮复跑输出 43 个通过项，退出码 0。仅覆盖监控纯逻辑、组件质量和节点执行器身份绑定；没有真实数据库、远端节点、broker 或浏览器。pytest-asyncio 提示 `asyncio_default_fixture_loop_scope` 未配置，为现有弃用警告，本轮未修改测试配置。

另实际调用 `schedule_etag(1)` 与当前 `IF_MATCH_RE.fullmatch`，结果匹配成功，撤回正则误报；实际调用 PostgreSQL `_upsert_sql`，传 `match_keys=["id"]`、`update_columns=[]`、列 `["id","value"]`，仍生成 `DO UPDATE SET "value" = EXCLUDED."value"`，支持 A01。均为隔离调用，不是外部系统测试。

## 6. 文档清理与复查要求

七设计与[实施差异](文档与实现差异.md)按当前唯一合同清理失效裁决、旧 ID 兼容保留、过渡建议及与新规则冲突的摘要；保留有效的不可变历史、真实测试记录及 UNRUN 边界。外部 DCG 2.3.0 的已核事实不改标为 2.4.0 已验证。

两名清理成员完成交接后，Lead 已独立回读关键规则与修改段落，核对旧口径、验收 ID 引用及证据边界，并修正遗漏：DELETE 请求体仅含 expected_control_revision，任何 service_action 请求字段均拒绝；无成功安装事实且无进行中维护操作的 200 直接墓碑分支保留，其余符合准入时登记内部固定 uninstall；同步部署、验收、目标 DDL 和实施差异，未改数据库。模型编辑可删四类必需节点、完整保存必须齐备及资源到算子链规则保持不变。

复查检查结果：docs 下 35 份 Markdown 中八个已废弃验收 ID 及定向旧口径均零命中；九份交付文档共 284 个本地链接目标存在、代码围栏成对，检查退出码 0。本地链接检查不覆盖标题锚点和外部网址；本次复查不是全部源码逐行复审，也不改变第 3 节实现缺口及 UNRUN 结论。

## 7. 差异待裁决项的当前结论（2026-12-05）

本次仅补全文档合同，不重跑第5节产品检查、不执行历史记录中的实机操作。差异文档§9.34.3、§9.36—§9.40已区分当前合同、实施偏离和运行未验证，不再保留互斥方案：

- settings目录permission只取settings.read/settings.write政策标签；在线25键的editable表示产品能力，不能代替主体写权限。
- schema使用完整、版本化结构manifest及同投影JCS SHA-256；仅注释/排版变化不改变结构摘要，生产不增量迁移、不重建、不人工改checksum，无法核验保持不ready。
- 新节点登记事务唯一关联原install，由固定executor按操作目标异步完成可信工具、预检、三组件注册启用/启动及真实首报；不逐节点改控制面身份，不另派recover才首次启动，不伪造预检通过。
- 平台事实固定60s采样、180s新鲜窗口，扫描≤10s不是采样；身份无TTL、满槽不等于故障、broker须独立可信计量、备份须满足完整D-05闭包及恢复目标。缺证unknown，不以dump成功自证链完整。
- 当前可信监测段按monitoring_ended结束并保留人工状态/最后事实；旧结构历史不导入、转换、映射或批量resolve。
- 资源清单按执行/步骤/尝试/epoch及版本集不可变共存，完整成员独立复算；输入身份来自冻结源块而非资源摘要。PG首绑定确认后runner实际按该集调用lookup，一次调用不换集；无消费者不得宣称支持在线更新。
- 模型完整保存必需节点、resource→operator侧表依赖和算子列表分页已是确定合同，遗留不一致属于研发缺口，不再等待产品裁决。

已同步[接口契约](../design/接口契约.md)、[主架构](../design/数织云DFC架构设计.md)、[部署与运维](../design/部署与运维.md)、[可观测性](../design/可观测性.md)及[测试与验收](../design/测试与验收.md)§22的九组新增UNRUN断言。历史兼容、手工改账和临时拉进程记录仅保留为风险证据，不是现行操作指引。编辑后独立回读及跨文档检索完成；九份文档295个本地链接目标存在、代码围栏成对，检查退出码0，不覆盖标题锚点和外部网址。定向检索未发现仍要求互斥选择的待裁决条目；批次ACK的“待确认”、实施缺口及UNRUN不是设计待决。本次没有运行产品测试，不改变18项实现问题及运行未验证边界。

## 8. 未执行项与交付边界

- 数据库事务竞态、真实源完整读取与 SQL 写回、Kafka/NATS、节点安装/停止/卸载、首报及日志上报、浏览器交互、跨用户授权、磁盘/断电/故障恢复、长稳与性能验收：**UNRUN**。本轮约束是不启动或修改这些现场系统。
- 不把健康规则/上传预算/schema 深检等早期抽样结论当作本轮已经重新证实；研发应按当前设计逐项运行相应验收。该列表不是功能已通过清单。
- 未修改产品代码；未删除数据库或历史执行资料；未提交、推送、部署或发布。无需回滚产品代码或数据；文档调整可按本轮直接编辑记录回退，不存在可用 Git 基线供本轮自动回退。
- 无需用户追加授权的文档整理与复查继续执行；系统修复和实际端到端验收仍未完成，交由研发及验收方按当前合同处理。

## 9. 新增运维与总线问题的确定结论（2026-12-05）

本轮处理差异§9.41—§9.45及用户指定的“总线确定、不让实现选择”，仅改文档。已替换当前条目中的互斥方案和“请定”，不以追加结论却保留旧选项的方式交付：

| 主题 | 实施必须遵循的结论 |
|---|---|
| 生产总线 | worker/step真正接入NATS/JetStream，同机也不例外；PG冻结载荷不是PubAck。LocalBus仅隔离测试，无生产本地或只补监控方案；reporter采实际执行两腿。 |
| 运维权限与日志 | 版本化monitor最小权限清单、受限组件函数；缺权不伪健康。256来源满额拒新，不淘汰活源、不阻心跳；历史归档须写者隔离、ACK/gap及清单回读。 |
| 租约与安装 | 计划维护精确绑定目标/代次/动作和有界窗口，不缩90s租约。登记唯一install，首次领取起900s固定总截止；失败/unknown区分，无自动重试/回滚，节点锁及control_revision/owner CAS，换机新身份。 |
| 备份 | Windows唯一Task Scheduler、独立受限身份/环境及完整keyring；固定UTC排程，月度完整演练逐次授权。同盘staging、dump及局部恢复不能抵完整D-05、独立副本、连续WAL/PITR和30d窗口。 |
| manifest与命名 | 完整语义投影/JCS SHA-256，无repair或人工改账；逻辑角色api/sched/resource/node/monitor固定，按role_env_dir加载各自受限环境。 |
| 告警 | 无人工关闭语义，人工仅ACK；可信生产者依据恢复/合法monitoring_ended结束条件。总览active与open未确认积压分开，旧记录不转换/批量结束，历史69非本轮现场事实。 |

七份设计文档已做跨文档定向检索，并回读相关条款；另修正Windows固定启动入口、CSV/TSV与XLSX顺序恢复、gzip原流头恢复、chunk不跨文件、NATS有效限制必核、归档固定UTF-8 JSONL和备份自动清理固定禁用等残留不确定表述。用户可配置的输入取值、已有能力分支和UNRUN不属于交实现的互斥设计选择，未任意删掉。

关联[测试与验收](../design/测试与验收.md)§22现有14组合同断言全部仍为UNRUN。实际总线接线、reporter样本、安装、备份计划任务/完整恢复、最小权限及systemd KillMode实机检查均未运行；历史生产操作/单测报告不算本轮证据。本轮未改产品代码/DB/服务/环境，未提交、推送或部署。文档静态检查只验证本地链接目标存在和围栏配对，不验证标题锚点、HTTP或业务正确性；最终检查实际结果：9份文档、303个本地链接目标存在、围栏成对，退出码0；没有运行产品测试。
