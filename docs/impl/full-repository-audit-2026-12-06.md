# 全仓实现审查（2026-12-06）

> 状态：本轮全仓静态审查、证据归并与离线一致性核验已完成。本文是证据与覆盖清单，不是系统运行验收报告；成员全文阅读、Lead 重点复核、同哈希继承和历史证据的层次见下文，不能等同穷尽输入、实际依赖验证或全部缺陷已修复。

## 1. 结论与边界

本次从真实入口核查实现理解偏差、异常吞没、降级取巧、授权隔离、状态机、事务、租约 fencing、幂等、资源协议、执行恢复、前后端合同及部署。已发现生产调用链缺陷；先前差异台账中的部分“已实现”只由辅助函数或局部测试支撑，需要收窄。

除已获授权的角色环境启动修复外，本轮仅审查与修正文档，不批量修复产品代码。未启动真实服务、数据库或 broker，未读取实际凭据/密钥/环境秘密，未提交、推送、发布或部署。现有并发改动保留。

### 证据等级

- **L**：Lead 阅读当前源码及相关调用链，已独立复核本文所述直接逻辑；不代表真实依赖运行。
- **A**：成员阅读源码并给出准确链路；待 Lead 独立复核。
- **I**：成员执行纯内存 AST/假客户端等隔离复现；不等同生产、真实驱动或真实数据库测试。
- **T**：实际运行限定测试，保留失败，不缩减断言制造通过。
- **U**：尚未验证或因当前范围未运行。候选不计作确认缺陷。

严重性按触发前提和实际影响暂定；没有真实环境实测的安全发现不宣称已实际利用。

## 2. 已复核的主要发现

### R01 P1：总线 DATA 在实际消费入口访问不存在的 schema

**证据 L+I。** 成员从当前源码抽取 `_BusInputs`，隔离调用 DATA 解码实际得到 `AttributeError: '_BusInputs' object has no attribute 'row_schema'`；这是预期缺陷复现，不是测试通过。 `dfc/runtime/step/runner.py:366-383` 的 `_BusInputs.__init__` 不设置 `row_schema`，`:425` 的 `_decode` 却向 `decode_payload` 传入 `self.row_schema`；实际构造入口 `_open_bus_inputs`（`:797-811`）也未赋值。全 runtime 定向检索未找到补赋值。触发第一条 DATA 时会在解码前抛 `AttributeError`，不是只有类型不精确。

**相关缺口 L。** 同文件 `:600-602` 仅 source 路径调用发布，`:633-650` 的 transform 输出只走 `write_sink`、摘要及 effect 记录，没有同等下游 DATA 发布。多段流程不能凭总线后端存在或 source PubAck 单测认定全链完成。待结合最终 worker/bus 复现补齐影响边界。

### R02 P1：实时订阅 delta 重放绕过实体级授权

**证据 L+A。** `dfc/services/realtime/hub.py:381-386` 在 ring 命中且 replay 为 delta 时直接 attach 并返回，跳过 `:388` 的 snapshot。实体级 `get_execution` 校验只在 `dfc/services/realtime/snapshot.py:337-339` 的快照路径；其模块权限检查（`:295-301`）不等同工作空间/实体授权。hub `:485-496` 的周期复核也只检查模块权限与告警范围，没有补实体或成员关系检查。

成员追踪 `dfc/services/realtime/watcher.py:187-213` 为全局 executions 事件，`:406-414` 的 overview 以 `None` 用户生成全局载荷；hub `:671-674` 只对 alerts 过滤。具备模块读权限、但不具备目标工作空间访问权的订阅者，在可重放序列等条件成立时可能收到不应可见的数据；真实 WS 未运行，尚不声称利用成功。

### R03 P1：全局排期列表没有工作空间或实体过滤

**证据 L。** `dfc/web/handlers/ext/schedule_list.py:37-52` 从全部 flow 左连 schedule，仅可选按 id/name 过滤，没有工作空间成员、可见性或 deleted 条件；`:82-84` 的 handler 不传当前用户。`:80` 的 execution_log/read 模块权限不能替代实体授权。返回包含流程 id、名字、release、排期与状态。需沿列表授权集合修复，而不是只隐藏前端菜单。

### R04 P1：安装工具投送发生在物理路径门禁之前

**证据 L+A，未执行实际落盘。** `dfc/services/node/executor.py:1963-2054` 的 `deposit_tool` 先在安装根创建 bin 并写入 dfc-servicectl；本机路径为 `:1997-1998`，SFTP 路径为 `:2041-2042`。成员追踪 `_run_steps:2669-2679` 在 connect_verify 之前调用投送，而 realpath/保护目录门禁直到 `:2233-2240` 与 `preflight_install_dir:2582-2653` 执行。安装根如果通过符号链接指向保护目录，拒绝安装前可能已写入或覆盖工具。

SSH 投送还直接使用 `executor_config.known_hosts`（`:2026-2037`），不经过 `run_ssh:1100-1109` 的存在性门禁。若 direct/API 执行配置路径允许其为 None，可在后续身份检查之前禁用 host key 校验并发送密码。此条件与正常 node CLI preflight 必须区分；Windows bootstrap 当前 supported=false，不把受阻平台分支夸为生产已开放漏洞。

### R05 P1：控制服务组件采集参数数量不匹配

**证据 L+I。** `dfc/services/system/components.py:125-146` 的 `Evidence.as_row` 返回 15 个值；`:790` 的 `_SERVICE_UPSERT` 硬编码 scope/node_id/boot/seq，只保留 11 个占位符；`:830-836` 却原样把 15 值元组传入 `executemany`。成员用纯 AST 计数得到 service=11、as_row=15、node=15。实际控制服务采集写入将参数绑定失败；只 seed 状态行的 HTTP 读取测试覆盖不到此链。未连接真实 PG。

### R06 P2：CPU 非有限样本污染下一轮有效基线

**证据 L+I。** 当前 `dfc/cli/reporter.py:616` 先保存全部样本到 `_last`，`:623` 才检查 finite。下一次正常采样在 `:638` 对先前 NaN 做差，`:639` 只排除负值，`:642-643` 返回 NaN 且 reason=None。成员纯 AST 抽取 `_ProcessCpuSampler`，三次 CPU 累计时间 10.0、NaN、12.0 实得 first_sample、sample_not_finite、`({7: nan}, None)`。

当前实现已经使用 CPU delta/monotonic delta，旧台账中 Windows 生命周期均值的描述已过时。真正剩余缺口是基线有效性、整份 unknown 语义及真实双 OS 采集验证，不是强行封顶或按核数除。

### R07 P1：正式 schema 启动门禁没有完整语义投影

**证据 L+A。** `dfc/store/schema.py:688-690` 在登记 checksum 相同且预期对象名无缺失时直接 ready，不检查完整 catalog 语义；缺表恢复分支 `:719-736` 仍走旧浅层结构。`check_manifest(..., deep=True)` 的完整 helper 只有传入 conn 才在 `:835` 接入 projection；helper 的深检测试不证明 apply_schema/正式启动使用了它。

须将完整 manifest 投影接入真实门禁并保持结构漂移拒启，不能靠人工改账、增量迁移或降低设计合同闭合。实际链为 `dfc/app.py:531` → `dfc/cli/preflight.py:291-297` → `verify_schema` 默认 `deep=False`（`dfc/store/schema.py:1484`），`:1492-1495` 校验 checksum 时不传 conn；`dfc/cli/startup_gates.py:198-205` 同样直接比较。即使 `verify_schema(deep=True)`，`:1511` 仍调用旧列/NOT NULL/约束类型检查，不等于完整 manifest projection。以上新增调用链为成员 A，先前 apply_schema/helper 对比为 L。

### R08 P1：资源生产者未规范化值，历史读取器结论已失效

**证据 L+A。** `dfc/runtime/resources/codec.py:159` 只稳定 key 顺序并转字符串键，`:174` 直接 pickle 原生值；`:193` 的回退同样保留原生值。当前 restricted parser 已改为拒绝 GLOBAL/REDUCE 等执行指令，旧台账“允许 5 构造子/REDUCE”的现状描述必须撤回，但生产者未完成按 schema 的基础值编码。因此 Decimal/时间等合法业务值的真实刷新→持久化→读取链不能凭基础值 roundtrip 单测闭合。

成员另核 `restricted.py:194,345,365,375,394` 的原生 handler 与 `_Unframer` 有先分配后预算计量路径；`materialize.py:89,95,268,347` 的 DFCMATL1/offset-length/pickle/普通 JSON 不等于合同 mmap-v1 的 msgpack、N+1 offset 和 JCS lookup；`execution_inputs.py:1248-1268` 仅验 hash/size 就写 verified=True，没有证明索引格式与语义；第二遍 EIO 经 `restricted.py:478` → `materialize.py:357` 可能转为坏资源/重新发布。此组为 A，未做本轮内存压力或真实磁盘注入。历史大版本与注入结果保留为局部证据，不抹去，也不扩张为全部格式/调用链合规。

## 3. 已收到实证，待 Lead 复核

以下先保存成员证据，尚不并入 Lead 已确认数量。

| 编号 | 模块与风险 | 成员证据与边界 |
| --- | --- | --- |
| A01 | Redis SCAN 分页剩余 key 丢失 | `dfc/runtime/connectors/redis.py:279-313`，单页 3 key、block_rows=1，隔离 fake client 只产 1 行后 EOF。I |
| A02 | Kafka 异步发送失败仍报写入成功 | `dfc/runtime/connectors/kafka.py:559-567` 不读取 send Future 结果；失败 Future+flush 成功仍 rows_written=1。I |
| A03 | 动态 regex 绕过静态约束 | `dfc/runtime/operators/exprfuncs/collections.py:138-167` 与 `dfc/runtime/operators/expr.py:682-710`，隔离表达式实际接受字段提供的 pattern。I；需核现行合同 |
| A04 | filter 的 0 表达式保留行 | `dfc/runtime/operators/builtin.py:308`，隔离复现；须对照 U/F/真值合同。I |
| A05 | monitor 重启退避溢出 | `dfc/cli/monitor.py:341` 先指数再 min；默认等价值 base=1/cap=60，1024→60.0，1025→OverflowError；`:1828` 在 abandon 检查前算退避，默认无限重启时可中断 monitor。I |
| A06 | 安装假成功 | `dfc/cli/servicectl.py:2437-2533` 只写文件，`:2515` 生命周期入口缺失仍警告并 EXIT_OK；executor `:2057-2102` 只检查 program_present，不证明 registered/enabled/running。A |
| A07 | 上传先创建目录后校验且缺整体 deadline | `dfc/services/node/upload.py:1479-1486` 先 ensure_dir 再 containment；超时只包 put_file，realpath/commit/close 可占用并发配额。A |
| A08 | 谱系全局 release 回退跨空间 | `dfc/services/lineage/lineage.py:236-263` 对未入当前流程的可见模型回退全局最热 release，读侧错绑确定；fill_unknown 也复用此上下文，但外层写权限尚未核对，不宣称任意低权用户可跨空间写。详见 B01/B18。A |
| A09 | 发布状态机死路 | `dfc/services/publication/gate.py:2183` building 可灰度；自动模式 ready 在 approve/promote 及 rollback 条件间存在互斥。A；待完整链 |
| A10 | 文件输入完成上传竞争与冻结吞错 | `dfc/services/meta/file_input.py:560-563` 无 state CAS，可把 deleting/deleted/validating 改回 uploaded；`:780-785` 吞 chmod 失败仍 ready。A |
| A11 | Windows 沙箱隔离不足仍声明 available | `dfc/services/operator/sandbox.py:24-27` 已承认不能保证禁网/低权限，但 `:293` 报 isolated=True、`:722-730` 允许 available。A |
| A12 | 交付证据摘要可保存/返回原文 | `dfc/services/delivery/delivery.py:586-601` 原样截断而非脱敏；成员仅合成字符串 AST 测试，不读取秘密。I |
| A13 | SQL 列白名单可绕过 | `dfc/services/resource/sql_guard.py:613` 跳过 cast 列检查，orders={id} 时隔离接受 password::text。多表裸列另有静态候选，但早期 self-join 表达式存在 SQL 歧义，不能当可用绕过实证。详见 Q01。I+A |
| A14 | XLSX 非显式文本与 schema 覆盖 | `dfc/services/resource/tabular.py` 隔离 build_xlsx 捕获内存 Workbook：字段名 =1+1 成公式，#N/A 成 error；两字段时 schema!A3 被说明覆盖，decode_cell(string,None) 得 null。I |
| A15 | 版本导出使用当前 draft 且 name/id 混淆 | `dfc/services/resource/dictionary.py:3440-3457` 把发布显示名当 field_id 查当前 draft，隔离证实退化 string；确定的是字段定义/头名/类型错配与当前 draft 污染历史，不再声称必然错取单元格值。详见 Q05。A+I |
| A16 | 删除资源锁前 CAS，pin 错阻墓碑 | `dfc/services/resource/dictionary.py:1960-1963` 锁后不复核 revision；`:1994` pins 与 `:2015` 草稿阻止墓碑，需对照现行契约。A |
| A17 | 跨空间源被错误限制同空间 | `dfc/services/resource/sources.py:258-265` 与接口跨空间源合同不符。A |
| A18 | 权限多角色保存复用旧 revision | `web/src/views/prod/Permissions.vue:1010-1016` 多次提交固定全局 revision，第二次 409，reload 可丢 pending。A |
| A19 | 工作空间操作错误清另一个 busy 标志 | `web/src/views/prod/Workspaces.vue:952-987` 与 `:1382-1395` saving/catSaving 交叉，可能按钮持续锁定。A |
| A20 | 测试收集阶段污染生产路由表 | `tests/integration/test_alert_dto_node_offline.py:39-53`、`test_alerts_api.py:45-48` 原地补 ROUTES；`tests/unit/test_contract_routes.py:21,77,116` 读同一 list，可能掩盖注册缺失。不是声称当前生产缺路由。A |
| A21 | SUPER 探测断言失败变 skip | `tests/integration/test_backup_retention.py:443-449` 的 except Exception 包住 assert，AssertionError/DB 错误均被 skip。A |
| A22 | 破坏性 DB fixture 缺正向隔离 | `tests/support.py:116-133` 只禁止三个名字；`tests/conftest.py:126,139,183-186,216` 包含 DROP/TRUNCATE/rebuild，任意其它库名/host 可进入。L+A；本轮不运行这些 fixture |
| A23 | 验收绑定可指向零断言 helper | acceptance-map 的 W-RU-COMPAT 指向 codec._rows 数据 helper；integrity 只核符号存在，不核判据。当前 141 全 UNRUN、verified=0，没有伪造 PASS；风险是未来误提升。A |

## 4. 当前覆盖与恢复

截至本次合并，产品 Python 主域 274 个文件加 3 个薄包初始化文件，路径集合闭合为 277，主域无重复；task-29 的 24 个连接器/算子文件包含在 task-24 中，不重复计数。全部产品 Python 分区、前端 82 个 src 与 12 个额外文本，以及 393 个测试 Python 文件，均已收到成员全文阅读矩阵。task-35 曾发现中间 9 文件漏读，已定向补齐并收到最终分批矩阵；不沿用先前未经核对的口头完成数。这表示 A 级静态覆盖，不是 Lead 逐行重审、穷尽输入或系统验收。

| 分区 | 目标与已有进度 | 仍待完成 |
| --- | --- | --- |
| API/安全/空间/实时 | task-22：53 web Python +29 service Python 全文矩阵已收齐；词表 55728 字节/5000 行结构、归一化及生成集一致性隔离验证完成 | 词表无重复/空行/BOM/NUL/CRLF；不等于人工逐词质量、wheel/sdist 交付或 HTTP/PG 并发验证 |
| 业务/构建/发布/调度 | task-23：35 Python 全文矩阵与完整发现已收齐；含 10 init，5 个为空；生成物不作源码语义 | 高风险调用链的独立复核与合同分歧仍逐项标记 |
| 执行/worker/资源 runtime | task-24：58 runtime +7 exec Python 全文；其中 24 connector/operator 由 task-29 分担，合计 65 个不重复 | 生产 PG/NATS、跨进程 fencing、重启与 GC 未运行 |
| 连接器/算子 | task-29：24 Python 全文矩阵、7 组 AST/假驱动复现已收齐；计入上一行，不再重复加总 | 真实驱动/数据源与动态 regex 安全边界未验 |
| 节点/CLI | task-25：15 CLI +21 node + app/config/context 共 39 文件及 pyproject 全文矩阵已收齐 | 无真实进程、SSH/WinRM、服务安装、权限或跨 OS 生命周期证明 |
| 前端 | task-26/33：82 src 均全文（SFC 含 script/template/style）加 12 入口/配置/测试/README/lock 文本，合计 94；全文缺口已补齐 | 方法/路径/字段/权限/分页/实时维度矩阵已收；未做 DOM/浏览器/视觉验证 |
| 系统/备份/设置 | task-27：23 源码全文矩阵、8 项直接缺陷及 9 项条件风险已收齐；setting/参数计数为内存证据 | 未运行 PG、备份/PITR、取消/磁盘与并发故障注入 |
| common/store/monitor | task-30：26 源文件全文；含 13 common、8 store（base.sql 6995 行/delta.sql 2151 行）、5 monitor | catalog 漂移与事务实际行为未连接 PG 验证 |
| 资源管理服务 | task-31：6 Python 共 6091 行全文矩阵及最终 10 组发现已收齐 | XLSX/SQL guard 是隔离证据，真实导入导出/并发发布未运行 |
| 测试 | 393 Python /166902 行基线：task-34 [0,24) 24、task-38 [24,60) 36、task-39 [60,96) 36、task-40 [96,131) 35、task-35 [131,262) 131、task-36 [262,393) 131，全部全文矩阵收齐，切片无缝且不重叠 | 4107 个 test 前缀定义不等于收集测试数；全文审查不是测试执行，不运行有破坏性 fixture 或 collection 探测 |
| deploy/scripts | task-32：89 个允许文本闭合为 72 全文 F +8 同字节继承 H +9 task-25 已审 X；30 个 manifest 非 dist 成员 hash 一致，WinSW LF 归一 hash 一致 | H 不冒充再次全文；真实 env、凭据、dist/二进制与生成 evidence 排除；脚本未运行 |

另：task-37 全文审查 7 个文档工具、共 2113 行：`docs/architecture/gen_architecture_svg.py`、`gen_dag_svg.py`、`gen_deploy_svg.py`、`gen_layout_svg.py`、`gen_model_svg.py`、`gen_schedule_svg.py` 与 `shot.py`。其中 architecture/DAG/model/schedule 生成器和 shot 导入即写盘；它们是生成脚本，没有被业务作为纯模块导入的调用证据，记使用限制，不夸大为已触发业务漏洞。设计图为手工示意，不能充当实际运行拓扑或验收证据。`dfc/__init__.py`、`dfc/domain/__init__.py` 两空文件与 `dfc/services/__init__.py` 的 5 行说明也已补读。

运行时曾中断多名成员，均从既有记录恢复并分批交付；中断本身不算完成。新增成员曾触及 active child limit=10，未终止成员规避配额，后续改由已有成员接续。平台 goal、todo、task-22 至 task-36 与本文共同记录恢复状态；任务完成仅表示相应交付，不代表用户验收。

## 5. 验证记录与明确未验

- 角色环境启动修复：此前限定 unit 为 37 passed；隔离 monitor shim 为 10 passed/1 deselected，排除的是会进入真实 DB rebuild 的用例，不把缩小范围当原集全通过。
- 前端纯画布：canvasKit 94/99（5 failed），layout 21/22（1 failed），edgePath 94/94。canvasKit 的 resource/vtable/operator 允许矩阵与旧自测有差异（`canvasKit.js:144` 对比 selftest `:178,188-203,281`）；layout 失败为“孤立: 按类型分层从左到右”，旧 schema/sink 别名断言需对合同核。保留全部失败，不据此单独判产品错或放宽断言；未启动服务，不能称视觉通过。
- CPU NaN、退避溢出、Redis、Kafka、SQL guard、XLSX、NATS 时间窗口与日志重放差异为成员纯 AST/内存替身实证。CPU 三样本实得 NaN/无原因；退避 1024 为 60.0、1025 抛 OverflowError；NATS 窗口实得 (END,START)；同 raw/sequence 改 fallback_ts 后 payload_equal=False。CPU 常量、backoff 默认参数曾漏绑导致 NameError，窗口曾误用位置参数导致 TypeError，均更正输入后重跑，原失败不冒称通过。
- 未运行全仓 pytest，原因是 fixture 可重建/清空数据库；未运行真实 PG/NATS/Kafka/远程 SSH/WinRM/跨 OS 生命周期、权限 WS、磁盘配额或生产恢复。
- 工具显示双反斜杠造成的 newline/BOM/正则/终端键码疑点已经 AST 或实际 charCode 验证为正常，全部撤回，不计缺陷。幂等过期键重用因现行接口不承诺，也撤回功能缺陷判断。

## 6. 前端补齐发现（成员证据，未冒充浏览器实测）

以下承接 task-33 最终矩阵，A 为全文静态链，I 为离线源函数/内存探针；严重性暂定。A18/A19 与下表 F02/F08 为同一发现，不重复计数。

| 编号 | 暂级 | 证据与触发影响 |
| --- | --- | --- |
| F01 | P1 A+I | `web/src/stores/session.js:126,243-286` 保存 selfModules，却只用 moduleMap 判 canModule；普通用户 `/permissions` 403 清空 map 后，即使 selfModules.model=true 也返回 false。后端 `dfc/web/handlers/auth.py:57-64` 返回当前用户 modules，`ext/admin.py:212` 权限矩阵需 identity.read。可能错误禁用合法写操作；未做真实登录。 |
| F02 | P1 A | `web/src/views/prod/Permissions.vue:1010-1033` 多角色循环复用旧全局 revision；后端 `dfc/services/auth/accounts.py:1043,1072` 每次增加 revision。第一个成功后第二个 409，重新 load 清掉剩余本地修改。 |
| F03 | P1 A | `web/src/views/prod/Resources.vue:1855-1858` 导入只有 file/options，`api/client.js:356,373` 不自动生成 key，而 `dfc/web/handlers/ext/resources.py:499` 强制 extract_key。UI 导入在业务前即会缺幂等键；未实际上传。 |
| F04 | P1 A | `web/src/views/prod/ModelDetail.vue:3622-3630` 使用版本 v.id 并过滤空值；`dfc/services/resource/dictionary.py:3496` 实际返回 resource_version_id，已有版本仍会被前端过滤，资源节点无法选择。 |
| F05 | P1 A | `ModelDetail.vue:649,653,3791-3819` 的可达选择链向 output 写 source/columns（`:3752,3847,3862`），自身 `:2533,2579` 与后端 `dfc/services/model/model.py:191-198` 的闭合 schema 只接受 fields/note，保存被阻断。 |
| F06 | P1 A+I | `ModelDetail.vue:3066,3111` 回读清洗仅看旧 hit.op，不恢复 cleaning.x.steps；`:3405-3426` 从空 cleanSteps 重建并删除 spec.cleaning。离线真实函数确认 steps 丢失；未执行 API 持久化。 |
| F07 | P1 A | `ModelDetail.vue:1177,1582,2597,4294` 与 `FlowDetail.vue:585,624,802` 路由 id 改变不重新加载，保存却使用新 id。VueRouter 复用且两对象 revision 相同可将 A 图写给 B，revision 不同则冲突；`ExecutionDetail.vue:599,886,1081` 亦保留旧详情/订阅。路由实际运行未验证。 |
| F08 | P2 A | `Workspaces.vue:952-987,1382-1395` saving/catSaving 在 finally 交叉复位，按钮持续 loading。 |
| F09 | P2 A | `Executions.vue:245-254,342-347` 分页为单向绑定；load 不采纳 page 事件参数，reload 重置 page=1，翻页/改 size 不更新查询。 |
| F10 | P2 A | `ServiceLogs.vue:688,701,742` 每次重算相对 from/to 却复用旧 cursor；`dfc/web/handlers/ext/service_log.py:201-202,219` 时间窗进入 digest，加载更早会触发游标筛选不匹配。 |
| F11 | P2 A | `ServiceLogs.vue:712-761` 切源/筛选无 viewerSeq，旧 tail 忙时新 refresh 直接返回，旧响应可写入新标题视图。未做延迟 mock。 |
| F12 | P2 A | `Operators.vue:1638-1640` 将 row.name 插入 dangerouslyUseHTMLString；`operator/operator.py:585-591,1547` 名称仅非空/长度校验，创建需 SUPER。是恶意/失陷 SUPER 对其它 SUPER 的存储 HTML 风险，不声称普通用户提权或已执行 DOM。 |
| F13 | P2 A | `ModelDetail.vue:1955-1959` 收到 {items,total} 后用 Array.isArray(data) 判断继续，首次 200 即停止。超过 200 的算子不可选。 |
| F14 | P2 A | `Operators.vue:1285,1319,1360` 编辑先读 params 再无条件置 {} 提交；`:1310` 以 categories 而非模板 :414 的 formCategories 校验。元数据编辑可清参数或错拒合法分类。 |
| F15 | P2 A+I | `CanvasMinimap.vue:2,73,75-99` 模板无 ref，el=null；window pointermove 没有 getBoundingClientRect，首击可跳而拖动无 nav。离线坐标分支已验证，未 DOM。 |
| F16 | P2 A | `components/prod/NodeStarMap.vue:66,330-338,400-456` 渲染 bodies 先滤掉 task，task 仅进入 bodiesAll 供连线；半分 slot 亦可能重叠。静态集合证据，不称视觉复现。 |
| F17 | P2 A | `realtime/client.js:403-407` 收 topic.revoked 只删订阅不通知 consumer/清缓存，`useRealtime.js:25` 不透传 onResync；撤权页面保留旧数据至刷新或导航，未连真实 WS。 |
| F18 | P2 A | `NodeTerminal.vue:387-427,587` 切节点 teardown 后 start 因 creating 返回，旧创建响应仍可打开旧 node socket，或卸载后再打开。未建真实会话。 |
| F19 | P2 A | `ModelDetail.vue:128,827,2654` 发布不检查 dirty，也不先保存，却称冻结当前草稿；`FlowDetail.vue:649` 校验相同。未保存图与发布/校验对象不同。 |
| F20 | P2 A | `ModelDetail.vue:4192-4195` 输出字段来自所有 vtable 按不存在的 position.x 排序，而非图祖先，可能选错分支字段。 |
| F21 | P3 A | `CategoryFilter.vue:67-85` 吞 403/500 为无分类；`Overview.vue:639` 无日期代际保护；`ExecutionDetail.vue:831` 轮询重置日志数组与分页。各为错误展示/竞态候选，未实际延迟复现。 |
| F22 | P3 A | `Nodes.vue:1209-1220` 批删将 202 已受理称已删除；`FlowDetail.vue:42,151` 单改 maxChain 不标 dirty，无法保存；`Settings.vue:55,611` 冲突称保留但 load 重置 values。 |

逐文件矩阵包含 82 src 全文及额外 `web/README.md`、`check-sfc.mjs`、`index.html`、`package-lock.json`（1851 行）、`package.json`、`public/favicon.svg`、`tests/e2e/README.md`、`client-rules.mjs`、`client-rules.test.mjs`、`harness.test.mjs`、`run_node_ws_order.mjs`、`vite.config.js`。未执行 check-sfc（写 TEMP）、build（写 dist）或真实网络 e2e。组合 node --test 共 24 项：23 pass/1 fail；失败是 `utils/operatorControls.test.js:95` 的源码字面形式断言，当前 dcgSpecOf 仍校验 canonical，不把它直接认定业务错；原画布 6 失败均原样保留。nodes.js 语法检查 exit 0。NodeTerminal Enter/CtrlC/ArrowUp/Tab 实际字节正常，相关转义误报撤回。

## 7. 测试语义补齐（已收首批）

本节只证明断言、fixture、skip 与替身的静态审查，不证明测试已执行。task-34 的排序 [0,24) 全文矩阵已收齐；包含 conftest、smoke_l1l3、行 schema helper，以及 acceptance/alerts/asset/auth/backup/body-limit/build/bus 分区。A20/A21/A22/A23 与下列相关内容不重复计缺陷。

| 编号 | 暂级 | 已读证据、盲区与限制 |
| --- | --- | --- |
| T01 | P1 A | `tests/integration/test_backup_retention.py:443-449` try 包住 SUPER 探测断言，except Exception 将 False 的 AssertionError 或实现异常均改为连接失败 skip。未动态执行。 |
| T02 | P2 A | `test_bus_api.py:145-159`、`test_body_limit_graded.py:43-54`、`test_build_operator_io_digest.py:81-88` 等导入时补 ROUTES，可掩盖真实入口漏挂；不等于当前生产确实缺路由。 |
| T03 | P2 A | `test_bus_cursor.py:282-299` 标题声称 running_tasks≤200，却只种两任务并查空尾页，没有 201 任务或实际条数上限断言。 |
| T04 | P2 A | `test_auth_api.py:475-504` 已拿 initial_password，旧密码失效 oracle 却用固定 wrong-after-reset，只证明任意错密码拒绝。新密码正对照仍有效。 |
| T05 | P2 A | `test_asset_transfer_api.py:362-487` 成功复制仅空图，未证明非空图与依赖 ID 重映射；credential_copied 标志不等于未访问的独立 spy。 |
| T06 | P2 A | `test_build_operator_io_digest.py:441-485` 使用源码树固定 .tmp-io-digest-* 输出，非 tmp_path 且无清理，运行可能污染目录/并发冲突；本轮未运行，未创建。 |
| T07 | P3 A | `test_backup_wal_evidence.py:148-181` 最终 pg_database count=0 不能证明从未 CREATE（先建后删也满足）；不等同 PITR。 |
| T08 | P3 A | `test_backup_schedule.py:420-447` dryrun 只验响应/元数据，未验证预置文件仍在；XML/runner 桩不证明 OS 身份/ACL/注册。 |

正向覆盖同样保留：test_audit_transaction 有审计插入故障与回滚后可继续写；test_body_limit 使用真实生产 make_http_server 和边界/chunked 请求；bus/alerts 权限 DTO 矩阵、cursor 不重漏、backup 文件 hash/tamper/HEAD CAS 均有实际针对性断言，但本轮均未运行。`tests/conftest.py:177-188,209-218` 会 schema rebuild/TRUNCATE，collection 也可能触发环境与临时目录变更，故不以收集或全量执行冒充安全验证。

## 8. 身份、幂等与工作空间最终复核

以下等级统一采用本文定义，不沿用部分成员报告中相反的 A/I 缩写。L 仅指独立读到所述分支；并发结果仍须真实事务验证。与 R02/R03 同根的实时授权和全局排期不再重复编号。

| 编号 | 暂级 | 证据、前提与影响 |
| --- | --- | --- |
| S01 | P1 L+A | `dfc/services/auth/service.py:97` 登录先查账号状态，`dfc/services/auth/session.py:167-202` 独立签发不锁账号/重验状态或凭据代次；`dfc/services/auth/accounts.py:940,1001` 禁用/重置后撤销会话，已通过前置检查的在途登录仍可随后签出。`session.py:210-246` 读取用户但不拒 disabled；`dfc/web/handlers/base.py:183-198` 亦无统一 active 检查，GET `/auth/me` 的 `dfc/web/handlers/auth.py:51-64` → `dfc/services/auth/service.py:161-177` → `accounts.py:577-601` 是反例。普通新登录本来会拒 disabled；问题是状态与撤销竞争，不夸大为无条件登录绕过。未跑真实并发。 |
| S02 | P2 A | `dfc/services/auth/session.py:358-368` 只统计近 5 分钟失败、低于账号 5/IP 20 后不再维持 15 分钟锁定，可提前解锁；对照 `docs/design/接口契约.md:1401`。未跑真实时钟/PG。 |
| S03 | P1 L+A | `dfc/services/idempotency.py:277-305` 先独立占位，10 分钟后仅凭 created_at 接管，没有 owner token/fence 证明旧 action 已停止；`:554` 旧操作可仍执行。其失败 `:597` → `_release:641-650` 又仅按键和 in_progress 删除，可能删除新 owner 占位。接管/释放归属作为一个根因，不重复计数；未证明业务唯一约束能全部兜底，未跑 PG 并发。 |
| S04 | P1 L+A | `dfc/services/workspace/transfer.py:1496-1498` 先把 flow owner 转给接收者，`:1513-1517` 再按原 owner 查 flow 暂停 schedule，因此转走的原负责流程可能仍保持计划启用。应在变更归属前冻结命中集合，不能用转后条件补查。仅静态时序，未启真实计划。 |
| S05 | P2 A | `dfc/services/workspace/space.py:1494-1496` 成员修改锁 workspace 时没有排除 deleted；`:1221` 删除仍留活动成员。SUPER 满足成员 revision 前提可在墓碑空间改成员，需核墓碑禁止写合同。 |
| S06 | P2 A | `dfc/services/workspace/transfer.py:1491-1498` 不拒离职者本人为接收者，`:1538` 随后禁用其账号，资产仍可能归属 disabled 账号。仅 SUPER 管理流程，不称低权提权。 |

弱口令文件本轮做了实际结构和算法核对：5000 行/5000 归一化唯一项，无空行、注释、BOM、NUL、CRLF、非 ASCII，AST 抽出的生成集合与文件一致，NFKC 全角 PASSWORD 被拒，缺文件时生成回退同集。`dfc/services/auth/weak.py:25,96-124` 为首读缓存；`dfc/services/auth/password.py:99,109` 使用。三次 stdlib `python -B` 隔离检查 exit 0；没有项目 import、真实密码、HTTP 或 wheel/sdist 构建，不能据此宣称交付打包与逐词质量已通过。

## 9. 业务、构建与发布最终集成

下表保存 task-23 最终去重结论。A08/A09/A10/A11/A12 分别与 B01/B02/B09-B10/B14/B12 重合；它们是索引，不叠加计数。条件风险与未核上游/下游约束明示，不把局部代码事实当完整利用。

| 编号 | 暂级 | 证据、前提与正确边界 |
| --- | --- | --- |
| B01 | P1 A | `dfc/services/lineage/lineage.py:236-266,598-613` 当前 flow_step 找不到可见模型后，`:255-263` 不限 model/space，回退全局血缘最多的 release，返回其它 release 的字段/表/表达式/执行。`:1263-1292` 人工补录复用上下文；外层补录权限未核，不宣称低权任意跨空间写。缺关联应 fail closed。 |
| B02 | P1 A | `dfc/services/publication/gate.py:2084,2145-2193,2255` 自动灰度到 ready，promote 却无条件要求 approval；approve 不接受 ready。`:2380-2394,2445-2458` rollback 同样新建 ready 无 approval，形成状态机死路。`:2183` 还接受 building 推进，`:2285,2292` 改发布指针未补构建完成检查，外层可达性未 E2E。 |
| B03 | P1 A | `dfc/services/publication/gate.py:2445-2458` flow rollback 的 snapshot_id 取目标历史 release，而 content_hash 沿用原 row。两者内容不同会错绑校验证据，独立于 B02。 |
| B04 | P1 条件 A | `dfc/services/publication/gate.py:2478-2568` unknown 恢复的 intent 只核 id+model_id，receipt 只按 build_id LIMIT 1，不绑定目标 version/asset/attempt；历史成功可能用于当前结案，非全成功含 running 又被并作失败。请求层及外键约束未合并验证，不称完整绕过。 |
| B05 | P1 A+有限 I | `dfc/services/publication/gate.py:1241-1275,1574-1588` 恢复/校验只投影 edge id/from/to/label，丢 kind；`dfc/services/model/graph_digest.py:98-112` digest 也无 kind。非默认边语义可变化而 hash 相同。隔离探针只证明白名单丢附加键，真实 kind 丢失依据源码，非真实恢复运行。 |
| B06 | P1 条件 A | `dfc/services/release/release.py:607-676` 已加载当前指针，却要求该 release 的最新 operation completed，而非指针绑定 operation。同 release 较新候选未完成时可能阻断仍有效旧发布；若外层禁止该前提则风险降低，未 E2E。 |
| B07 | P1 A+I | `dfc/services/operator/operator.py:2070-2227,2319-2332,2444-2573` 输入仅跨行找名字，apply 只验返回键，不遍历必需输出；batch/expand 缺结构及逐字段验证。抽取原 `_run_checks`，沙箱返回 `[{}]`、声明非空 int32 必需输出，实际三个 check 均 True。局部报告可错误通过，不等同实际 DB 发布测试。 |
| B08 | P1 条件 A | `dfc/services/operator/operator.py:2308-2334` 仅磁盘文件缺失才从 DB 恢复，存在时不比 hash 即执行，报告却绑定 DB code_sha；模型预览 `dfc/services/model/model.py:3095` 相同。陈旧/损坏磁盘副本可形成测 A 签 B；应执行冻结字节并验 hash。未执行用户代码。 |
| B09 | P1 A | `dfc/services/meta/file_input.py:505-563` 上传 prepare 检查 staging，finish 不按预期 state/revision CAS，先 part.replace 再无条件改 uploaded。并发 complete/delete 或 DB 失败可覆盖冻结字节/倒退状态，文件替换无法随事务回滚。未实际文件/并发复现。 |
| B10 | P1 A+I | `dfc/services/meta/file_input.py:780-785,835-843` chmod OSError 只 warning，仍可提交 ready+manifest。原 `_freeze` 加合成 chmod 失败桩实际正常返回 None；未碰真实文件系统。 |
| B11 | P1 条件 A | `dfc/services/delivery/delivery.py:624-639,855-868,1090-1115` 审批复核只比 execution/step/partition/chunk 键，不比 payload_sha、idempotency、attempt、epoch。若同键内容/尝试可变，可批准旧证据却终结新 effect；DB 不可变约束未验证，不能称实际错批。 |
| B12 | P2 A+I | `dfc/services/delivery/delivery.py:586-601,742-753,916-917,986` 所谓摘要仅 canonical/strip 后截 500 字，保存并返回原文。合成 token 字符串隔离检查仍原样返回；没有读取真实秘密，也不声称现有记录已泄密。 |
| B13 | P2 条件 A | `dfc/services/delivery/delivery.py:1224-1330` compensate 只核可见性，不像 reconcile `:791-795` 核 recovery 权限与 active member；`:1324` 意图只增 revision 不增 state_revision、不拒 pending，且使用存储 plan_hash。handler/执行器未核，不能宣称已越权执行；需合并局部授权与意图 CAS。 |
| B14 | P1 条件 A | `dfc/services/operator/sandbox.py:13-27,290-293,681-744` 明示 Windows 缺禁网/低身份保障仍 isolated=True，探针仅 Job/协议通过便 available；`dfc/services/operator/operator.py:2303-2306` 据此放行试算。资源限额不等于强隔离；未做 OS 利用或网络实测。 |
| B15 | P1 条件 A | `dfc/services/model/model.py:603` 节点 ID 仅非空；`dfc/build/compiler.py:733-787,1012-1014,1075` 将 first_node 拼 schema 路径并直接写，无最终 containment。若上游接受路径分隔符并进入 Compiled.write，可越产物目录；外层 schema/调用约束未核，未写 PoC。 |
| B16 | P2 A | `dfc/build/intent.py:175-253` 文档允许 failed+新 draft 重试，`:241` 却直接返回 failed；`:315-322` finish 只核 attempt、不限 running，同 attempt 可反复改 succeeded/failed。heartbeat `:285` 有 state fence 可对照；未跑真实 worker/DB。 |
| B17 | P2 A | `dfc/services/publication/gate.py:2574-2630` flow 恢复 steps 遗漏 `dfc/services/release/release.py:137-156` 已冻结的 parallelism/shards，及 topic_out/descr，被默认化。cron/retention/max_chain、ensure_datasets 等是否必须恢复未核合同，仅候选，不纳入确定部分。 |
| B18 | P2 A | `dfc/services/lineage/lineage.py:240-243,273-276` 用当前 flow_step 定位历史；`dfc/services/lineage/writer.py:825-854` 虽取 snapshot，仍取当前 datasource columns/全局 alias。草稿/扫描元数据变化可污染重建的历史血缘，与 B01 归属错绑独立。 |
| B19 | P2 A | `dfc/services/meta/file_input.py:1015-1069` JSONL 以压缩 byte_size 而非实际解压累计字节作预算，CSV 循环亦未累计总量；API to_thread 解析且回调只 discard，异常可遗留 validating。默认 CSV field_size_limit 不是总预算；未生成压缩炸弹/压测。 |
| B20 | P2 条件 A | `dfc/services/meta/drivers.py:236-279` 校验 DNS 解析 IP 后，驱动仍用 hostname；若攻击者控 DNS 且驱动无绑定，可能连接未批准地址。文字禁 100.100.100.200 与解析 IP 分类不等价。无 DNS/网络探测，未核驱动末端固定地址约束。 |
| B21 | P2 条件 A | `dfc/services/operator/operator.py:1614` DB 提交前写 code 文件，回滚可能留文件；`:1682,1704,1746,1768` 更新读头不锁、latest+1 插入后无头 CAS，并发可能暴露唯一约束错误而非 409。未跑故障/并发，异常映射仍待实际检查。 |
| B22 | P2 条件 A | `dfc/services/publication/gate.py:2212-2228` 发布后血缘回填 catch-all 仅日志，无本地持久重试意图。外部定时补偿未核，不称永久丢失已证明；应保证可观察、可补偿。 |

业务候选不进入确认计数：跨 flow impact 传播/同名字段混淆（`dfc/services/lineage/lineage.py:649-701`、`dfc/services/lineage/writer.py:592`）；人工 unknown 说明保留（同 writer `:869-871` 与 lineage `:1312`）；凭据解密失败返回空对象后的更新行为（`dfc/services/meta/datasource.py:411-420`）；partial/nullable 唯一索引用作稳定分页及驱动错误脱敏（`dfc/services/meta/probe.py:162-170,809-810,859-890`）；preview 参数绑定/标量语义（`dfc/services/model/model.py:3135-3159`）。未额外读秘密或运行连接器。正则转义和 config.host 覆盖已校验 host 的早期猜测已撤回，不保留为缺陷。

## 10. 资源管理与导入导出最终集成

以下 A13-A17 为索引，分别合并至 Q01/Q03-Q05/Q07/Q08；刷新与 R08、后续 runtime 发现交叉，不重复计数。内存 Workbook 用 save 替身，没有生成或打开恶意文件。

| 编号 | 暂级 | 证据、条件与限制 |
| --- | --- | --- |
| Q01 | P1 A+I | `dfc/services/resource/sources.py:129,295` → `dfc/services/resource/sql_guard.py:575,600-614,624`。列白名单 orders={id} 时，实际隔离接受 `SELECT password::text FROM orders`；cast 前表达式不验，多表裸列也跳过。源账号能读该列且有写资源权限时可生成未授权列快照。自连接裸列示例有 SQL 歧义，只证明 guard skip，不作可执行 PoC；schema 组件丢弃 `:560-572` 为另一个条件候选。 |
| Q02 | P1 A | `dfc/web/handlers/ext/resources.py:486-528` → `dfc/services/resource/dictionary.py:2712,2866,2884-2889` 草稿 XLSX 直接 parse，未走 from-file 路径的 inspect_xlsx_security；`dfc/services/resource/tabular.py:887,891` data_only 且默认 data/首 sheet。公式缓存、宏/外链/对象及其他 sheet 错误未按全簿规则拒绝，对照接口契约 `:1723`。未实际解析恶意 XLSX。 |
| Q03 | P1 A+I | `dfc/services/resource/tabular.py:596-647` build_xlsx 未强制文本：内存 A1 字段名 =1+1 为 type=f，A2 合法字符串 #N/A 为 type=e；`:644` 说明固定写 schema!A3，两个字段时覆盖第二字段 name。违反 `docs/design/接口契约.md:1725`，未真正 save/执行 Excel。 |
| Q04 | P2 A+I | `dfc/services/resource/tabular.py:465-467` decode_cell(string,None) 实得 null；`dfc/services/resource/dictionary.py:1353` 创建补空串，`:2912` 草稿无同规则。同文件空格/空 cell 可变 NULL 或被非空拒绝。tabular `:913-914` 去掉全空白尾行，dictionary `:2907-2910` 长行忽略尾 cell/短行补 MISSING，tabular `:535-537` 跳空 header，违严格宽度/空白合同；仅空 cell 路径隔离运行，其余静态。 |
| Q05 | P2 A+I | `dfc/services/resource/dictionary.py:3283-3297` 发布 columns 用显示名，`:3440-3457,3633-3641` 却当 field_id 查当前 draft。假 draft c1/amount/decimal，columns=[amount] 实得 string fallback；若显示名碰巧等其它 field_id，可错头名/类型。发布 `:3335` 未冻结完整 schema，当前 draft 可污染同 vid 附件；不再声称必然错取单元格值。 |
| Q06 | P1 A | `dfc/services/resource/dictionary.py:3196-3222` receipt 冻结 source_revision/source_view/schedule/schema_digest，却未冻结 DS config revision、credential refs、完整 schema/key/codec；`dfc/services/resource/sources.py:347` view 只有 DS id/SQL/input id。runtime 刷新读当前 draft，IO 前后 fencing 另由 runtime 最终证据合并。配置引用缺失不等于应该暴露明文；无驱动/DB。 |
| Q07 | P1 A | `dfc/services/resource/dictionary.py:1960-1963` 以锁前 found 做 If-Match，锁到新 revision 不重验；并发先更新后旧 ETag 删除可被接受。`:1994,2015` pins 与任何 draft 行又阻墓碑，已发布仍存 draft 也当未发布；接口契约 `:1697` 规定 pins 不阻墓碑。未实际 PG 并发。 |
| Q08 | P2 A | `dfc/services/resource/sources.py:258-265,295` 强制源与资源同 workspace，违接口契约 `:1694,1714` 合法跨空间源。不能简单删条件而不补源空间权限；未 DB。 |
| Q09 | P2 A | `dfc/services/resource/sources.py:151,430,434` 把 refresh_schedule=None 同未提交混同；`dfc/services/resource/dictionary.py:1837,1864,1883-1887` 显式 null 清计划但不增 source_revision。`dfc/store/schema/base.sql:2559,2599` 为 nullable，manual 本来恒 NULL；问题限已有计划的非 manual 资源，违接口契约 `:1696`。静态链闭合，非并发实测。 |
| Q10 | P2 A | `dfc/services/resource/tabular.py:571-583` 先缓存全部 CSV 行后验预算，cells 按 header 宽估算；窄 header+极宽行可在校验前放大内存且漏算。仍有 64 MiB/时间边界，不称无限资源；未压测。 |

资源 receipts 全文未新增独立确定问题；同 source_revision 手动复用属合同。未知 codec int、decimal(p,s) 整数位约束尚缺精确合同，不升级。SQL guard 正则经真实 AST 字符及普通 SQL 验证正常，工具显示双转义不是错误。

## 11. 公共协议、schema 与监控补充

| 编号 | 暂级 | 证据与边界 |
| --- | --- | --- |
| C01 | P1 A+I | `dfc/common/rowschema.py:227-233,287-292` 唯一名只检查顶层，`:1252-1269` nested struct 解码按 name 构 dict。隔离 from_fields/from_document 接受两个不同 id 同名 x，后 slot 覆盖前值，实得 `{'o':{'x':2}}`；真实上游可达性未端到端。 |
| C02 | P2 L+I | `dfc/common/paging.py:44-45` regex 后直接 int，无长度/ValueError 转换；4301 位 9 实际抛 `Exceeds the limit (4300 digits) for integer string conversion: value has 4301 digits`，`dfc/services/workspace/scope.py:425` 使用。仅原函数隔离，不冒称实际 HTTP 500。 |
| C03 | P1 L+A | `dfc/services/monitor/components.py:214-243` liveness=alive 时只排 not_ready，缺省 readiness=unknown 也 healthy；`dfc/cli/monitor.py:1549,1568,1588-1606` → `dfc/services/monitor/write.py:583` → `dfc/store/schema/delta.sql:1325-1348` 可把它作为连续正观测解除 fault。应要求明确 ready，不能将未知当绿；未跑 PG。成员早期探针缺 Any 导致 NameError，未冒充运行证据。 |
| C04 | P1 A | `dfc/services/monitor/components.py:162,195-212` 过期后重用原 revision，`dfc/cli/monitor.py:1598-1606` 带此 revision 写 unknown；`dfc/store/schema/delta.sql:1298-1307` duplicate_evidence 在状态更新前抑制。同一健康证据老化后可能永远无法转 stale。未真实时序/PG。 |
| C05 | P2 A | `dfc/services/monitor/facts.py:36,41-52,73-78,93-94,148-149,162-169` 每轮固定顺序 limit=200，无游标；`dfc/cli/monitor.py:2110-2158,2200` 消费。稳定超过 200 个身份时尾部可长期不观测，不只是单响应分页。未种大规模 DB。 |

附候选不计确定缺陷：proc 来源服务允许而 SQL CHECK/函数不允许（`dfc/services/monitor/write.py:263-265,616`、`dfc/services/monitor/components.py:58` 对 `dfc/store/schema/delta.sql:994-995,1220-1223`），尚未找到实际 proc 生产者；delta.sql 内 BEGIN/COMMIT 与外层事务（`:6,2151`、`dfc/store/schema.py:491-509,772-774`）的真实 PG 回滚行为未验；完整投影对 NULLS NOT DISTINCT、sequence ACL/shared OID 的覆盖也仅候选。R07 已精确限定为 checksum+对象名门禁，不误写成完全不查对象。

## 12. 运行时、总线与恢复最终证据

下表 R09–R22 承接 task-24；R01/R08 及连接器实证不重复计数。I 仅表示原函数隔离结果，A 仍为静态调用链。Lead 已另读 `dfc/runtime/step/runner.py:880-925` 的发布、确认与 checkpoint 分支，以及 `dfc/runtime/worker/stage_policy.py:552-584` 的候选过滤，不能据此替代真实 PG/NATS。

| 编号 | 暂级 | 证据、触发前提与影响 |
| --- | --- | --- |
| R09 | P1 L+A | `dfc/runtime/worker/placement.py:409,493,522-527` 自动 SourcePlan 的 read_spec.row_schema=None；`dfc/runtime/step/plan.py:143-150` 沿用它，正式调用在 `dfc/runtime/step/runner.py:771`。但 `runner.py:772-776` 确有 `_plan_row_schema` 回退，不能说所有步骤必然失败；该 helper `:180-200` 可由 transform 字段构 schema。`placement.py:541-565` 仅非 extract 构 TransformPlan，故自动 extract 缺 transform 的路径仍没有此补救。需验证真实 source→codec 的冻结 schema，不以手填 schema 测试替代；未跑真实源。 |
| R10 | P1 L+A | `dfc/runtime/step/runner.py:912-920` 用 HDR_KIND 发布；成员核常量对应 chunk_kind，而 `dfc/runtime/transport/local_backend.py:409`、`dfc/runtime/transport/nats_backend.py:738` 按 kind=EOF 判断。首 DATA 错误修复后仍须验证 EOF 结束/ACK；未跑 broker。 |
| R11 | P1 L+A | `dfc/runtime/step/runner.py:600,607,633-650` 只有 source 发布 DATA，transform 只写 sink/ledger，EOF 也只记摘要。限下游真正订阅 transform 边的拓扑；部分 plan 折叠 source 血缘会掩盖，不称所有拓扑必失败。与 R01 的缺属性分开。 |
| R12 | P1 A+I | `dfc/runtime/step/store.py:624` 冻结读不限制 DATA 为 PUBLISHED，任意 EOF 即 sealed；`dfc/runtime/step/runner.py:330` 先吐缓冲。实际函数+fake DB 证实 SQL 无 state gate、sealed=True，只证明 SQL 形状和控制流，不冒充 PG 并发结果。 |
| R13 | P1 L+A | `dfc/runtime/step/runner.py:897` 丢弃 source_publish_checkpoint 返回值，`dfc/runtime/worker/placement.py:400` start_after=None。已 PUBLISHED 块重读后 confirm 返回 False 会在 runner.py:889 报 bus_gap。恢复链未消费 checkpoint；撤回“输出 index 完全未持久化”，store.py:805 已有持久分配。 |
| R14 | P1 A | `dfc/runtime/worker/supervisor.py:878,916` 的 store RPC 只核 scope ID，不核当前 owner/epoch/lease；`dfc/runtime/worker/dispatch.py:509` 回收 lost 不增 epoch，supervisor.py:1334 终态只核 epoch。前提是旧 child 仍活到重派前，存在旧写/复活 lost 风险；未做真实竞争。 |
| R15 | P1 A | `dfc/runtime/worker/supervisor.py:992` 每个 IPC frame 后 continue，heartbeat/control 到空 poll 的 :1024 才执行；持续 IPC 时续租/停控可能饥饿。另 :1063 DONE 忽略非零 child_exitcode。均条件性静态发现，非已复现子进程故障。 |
| R16 | P1 L+A | `dfc/runtime/worker/build_consumer.py:228,311-314` 的续租、同步编译与 lost 检查不能代替发表事务 fence。同文件 `publish_package:97`、`:131-174` 的 package UPSERT、version 与 head 更新没有校验 owner/epoch/lease；`_build_and_publish:205-208` 先落包再调用。`:312` 的 lost 检查早于发表，`:342` 的 fail_version 也无同等 fence。Lead 已读此精确入口，撤回先前不存在的 services/build/package.py 引用；旧 owner 在失租窗口继续发表/标失败为静态竞争风险，未跑 PG 并发。 |
| R17 | P1 L+I | `dfc/runtime/worker/stage_policy.py:570` 直接过滤无候选的必需 step；隔离 solver 输入 a 可放、b 无候选，实得 admitted=True 只分配 a。另一个独立 fence 点在 `dfc/runtime/worker/reservation.py:901-909,923-926`：保存 CAS 结果但未据此阻止继续租用，`:934-970` 分节点提交，`:971-975` 失败仅释放 reservation，不撤销已写节点 lease 指针。后者为 Lead 阅读确认的静态风险，不冒充多节点 PG 竞争复现。 |
| R18 | P1 A | `dfc/runtime/step/runner.py:639,1124` effect key 仅写后落账，不传目标；:1045-1085 sink 超时弃线程但线程仍可能完成。不能宣称普遍 exactly-once；SQL UPSERT 按键幂等不能替代外写成功—记账/ACK 崩溃闭环。 |
| R19 | P1 A | `dfc/runtime/step/runner.py:1251` → `dfc/runtime/operators/chain.py:106` 未传 mounted inputs/lookup resolver；`dfc/runtime/operators/builtin.py:535` lookup 因缺 resolver 失败关闭。union branch_schemas 同类未接。应修真实编译接线，不以局部算子可构造代替。 |
| R20 | P1 A | `dfc/runtime/resources/execution_inputs.py:1263` 复制 spec SHA 并设 verified=True，无实际索引语义核验；`dfc/runtime/resources/materialize.py:772` close 算 remaining 却未以 remaining<=0 保护删除，多 handle/POSIX 条件有生命周期风险。未跑真实 GC/并发索引。 |
| R21 | P1 A | `dfc/runtime/resources/refresh.py:624-702` 长 I/O 后不重核 source_revision；`dfc/services/exec/resource_update.py:2760` adoption 覆盖调用者 epoch/attempt 而非拒旧 caller。二者为不同 fence 点；未做并发 PG/源变更实证。 |
| R22 | P2 A | `dfc/services/exec/execution.py:912` rerun closure 读当前而非冻结 DAG；:1002-1056 backfill window 只回响应，placement.py:400 上下界仍 None。`dfc/services/exec/source_alerts.py:508,535` 只处理最新 20 条且缺页 monitor 当结束，老 active 可饥饿。分项均为静态，未跑重放/大规模告警。 |

## 13. 连接器与算子最终去重

以下 O01–O09 与 A01–A04 同根者不重复计数。24 Python 全文包含 connectors 10、operators 主模块 7、exprfuncs 7；伴随 24 个 CPython 3.13 pyc 只读 SHA/marshal CodeType 无解析错，不等于与源码语义新鲜度一致，更不是第二份实现审结。

| 编号 | 暂级 | 证据与边界 |
| --- | --- | --- |
| O01 | P1 I | `dfc/runtime/connectors/redis.py:279-297` SCAN 已推进游标，块达到上限即丢页余 key；假页 [a,b,c]、block_rows=1 只产 a 后 EOF。:253,255 整页装入后才限预算另为 A。真实 Redis 未连接。 |
| O02 | P1 I | `dfc/runtime/connectors/kafka.py:271-273` 每分区 assign([tp]) 覆盖前分配；两分区假消费者后续 seek 未分配分区失败。真实 Kafka 未连接。 |
| O03 | P1 I | `dfc/runtime/connectors/kafka.py:563-567` 不观察 send Future 错误，假异步 ACK_FAILED 而 flush 成功，仍 rows_written=1。不声称真实 broker 丢 ACK 已复现。 |
| O04 | P1 I | `dfc/runtime/operators/builtin.py:627-635,673` Router 接受未知字段/输出错误类型；`dfc/runtime/operators/types.py:288-301,140` 只验证已存在 key，必填缺失与 nullable=False 的 None 仍接受。实际假输入复现；真实 worker 类型闭环未验。 |
| O05 | P2 I+A | `dfc/runtime/operators/builtin.py:308` filter 表达式 0 保留行（真值合同待核）；`dfc/runtime/operators/exprfuncs/collections.py:138-174` 编译期 literal 声明不能约束运行时字段 pattern，实际正常动态 regex 可达。未执行恶意模式，不报 ReDoS/RCE 已利用。 |
| O06 | P2 A | `dfc/runtime/connectors/file.py:326` pq.read_table 全文件读后切块；`dfc/runtime/connectors/mongodb.py:217,221,253-254,271` ObjectId 游标字符串化后恢复比较类型可能改变，:61-90 无查询/socket 超时。真实大文件/驱动未验。 |
| O07 | P1/P2 A | `dfc/runtime/connectors/sql.py:395-421,314-324` keyset 非唯一/复合唯一键只用部分列可能漏数据；:690-695 游标列投影缺失可得 None。:433-452,813-817 原始 SQL 写风险还依赖外层校验及账号可写，不能报无条件任意写；:802,902-914 的探测 timeout 下限与更短预算不一致。 |
| O08 | P2 A | `dfc/runtime/operators/bridge.py:140,171-173,215` fingerprint 仅非空、输出 schema 缺失允许、存在时才比较；`dfc/runtime/operators/capabilities.py:162-175` 深度超过 6 的字段跳过。外层签名/包验证可能改变可利用性，保留条件，不升格完整包绕过。 |
| O09 | P2 A/U | `dfc/runtime/operators/expr.py:459-465` closure 未沿用 clock/rng；`dfc/runtime/operators/exprfuncs/nondeterministic.py:147-148` ctx=None 使用 seed0。须结合执行上下文合同；FuncLit.fields 探针因数组 literal 解析失败，明确不是该分支实证。Mongo upsert mapping、BSON 深层适配仍 U。 |

普通类型/版本比较、脱敏合成字符串、trim、ISO regex 与 escaped quote 负控正常。工具显示双反斜线导致的 TYPE_RE、版本 regex、SQL 脱敏、字符串转义疑点全部撤回。numbers/strings/temporal 全文未新增确认发现，不表示穷尽所有输入。

## 14. 节点、CLI 与备份传输边界

N01–N12 来自 task-25 最终去重表；R04/R06、A05–A07 同根不重复。39 源文件及 pyproject 全文；没有安装包、启动 daemon 或真实远端操作。

| 编号 | 暂级 | 证据、前提与影响 |
| --- | --- | --- |
| N01 | P1 A | `dfc/cli/backup.py:406-417,440-452,908-922,1365` 解析 DSN 后构造 pg_dump/restore 参数丢 sslmode/CA/cert/key。只有原 DSN 配 verify-full 等、又无 PGSSL* 环境且服务端允许回落时才可能丢 TLS/身份校验；未做真实网络降级。 |
| N02 | P1 L+A | 安装先投送后物理门禁，见 R04；direct SSH known_hosts=None 仅条件候选，不称正常 CLI 默认链普遍关闭 host key 校验。 |
| N03 | P1/P2 A | `dfc/cli/reporter.py:2261` read(size-offset) 与 :2216-2226 trim 先整份读 backlog，:2270-2276 才裁 32 MiB。长期离线 GB 日志可能先 OOM 再预算；未大文件压测。 |
| N04 | P2 L+I | CPU 第三样本 NaN 问题见 R06，当前双方 OS 已用 delta；撤回旧生命周期均值说法。 |
| N05 | P2 I | `dfc/cli/bus_samples.py:72-75,325-326` start/end 两次反转，stub 实得 async(window_start,window_end)=('END','START')；本地路径正常，NATS 窗口可能被拒，未连接 broker。 |
| N06 | P2 I+A | `dfc/cli/monitor.py:341,1828` min 前指数，1024→60.0、1025→OverflowError(34,'Result too large')；默认无限失败可让整个 monitor 退出，约连续 17 小时 cap60s。未真实重启千次。 |
| N07 | P2 I+A | `dfc/cli/reporter.py:2324,1709,1751-1765,2585-2591` malformed/missing-ts 每次重算 fallback now，同 raw/seq 实际 payload_equal=False。已接受但 ACK 丢时重试会 sequence_conflict 停止；ACK 网络情形尚未运行。 |
| N08 | P2 A | `dfc/services/node/upload.py:1470-1490,1529,1538-1542` 只有 put 限时，ensure_dir/realpath/commit/close 无整体 deadline；mkdir 在 containment 前，UNKNOWN 后仍删 temp 与保留说明不一致。未真实 SFTP/挂起测试。 |
| N09 | P2 A | `dfc/cli/servicectl.py:2487-2497,2515-2533` installed=True 而 registered/enabled=False，缺生命周期入口仍 EXIT_OK；`dfc/services/node/executor.py:2057-2102` 仅查 program_present。servicectl 明示人工注册，因此是与安装就绪合同不一致，不指控隐瞒或已启动。 |
| N10 | P2 A | `dfc/cli/servicectl.py:2989-2996,2221-2233,3005-3006` ownership 可列 root 内 conf/node.token 或 data，只有 root containment 即可 unlink。前提 ownership 被改/损坏；不称任意外部用户可改，不执行真实卸载。 |
| N11 | P2 A | `dfc/services/node/coordinator.py:266-288` 先 autocommit 标 lost 再告警，`dfc/services/node/offline.py:178-182` 独立事务；中间崩溃后 lost 不再选，可能永久漏告警。未 PG 故障注入。 |
| N12 | P2 A | `dfc/services/node/local_landing.py:71-86` 仅 hardlink 不可用的末级 fallback 对 O_EXCL 目标直接 copy，中断可留半文件；正常 hardlink 原子链不受此结论外推。 |

待跨域候选不算确定缺陷：`dfc/cli/common.py:599-607,287-293` conninfo 日志须结合全局 formatter；upload/terminal 配额 count→insert 需核 DB 约束；identity future epoch、node_agent 随机 id 需结合 handler/worker 绑定。`pyproject.toml:39` 缺 dfc.cli.local_worker、基础依赖缺 psycopg_pool/nats-py 仅静态打包候选，未 pip 安装。旧 app._keyring_gate 是死路径，正式 ordered gates/TLS/listen 另有门禁；readiness 的 bus/backup/lease 本来 observability-only，不报必需门禁缺失。终端 raw_input 已先审计且 frame_lock 已修，reporter ENOSPC 状态停/恢复已修，均撤回旧缺陷。Windows supported=False，不把模板差异外推活动 Linux 平台。

## 15. 部署脚本与证据工具

89 个允许文本的覆盖为 72 全文、8 同字节继承、9 此前已审；不冒称 89 个重新逐行阅读。下列为静态条件发现，无脚本被执行，无真实文件删除、进程终止、注册或 ACL 修改。

| 编号 | 暂级 | 证据与边界 |
| --- | --- | --- |
| D01 | P1 A | `deploy/node-source/windows-amd64/dfc_node.ps1:234-238,342-351` stop 只核 PID，可能误杀复用 PID；supervisor :309-318 实有 starttime 检查，不能笼统说全部路径 PID-only。非活动 Windows 平台，未实机。 |
| D02 | P1 A | 同文件 :413-428 只替换两个连续反斜线，单反斜线 .. 未规范拒绝；须 ownership 被改，且未保护 conf/data。此处已按实际字符核对，不是显示转义误报。未真实卸载。 |
| D03 | P1 A | `deploy/node-source/linux-amd64/uninstall.sh:94-144`（arm64 同字节）未严守父 symlink/保留 conf/data，:54-60 释放互斥早于删除。ownership/并发条件成立才触发。 |
| D04 | P1 A | `deploy/node-source/linux-amd64/dfc_budget.py:225-260,327-335,464-479,829-844` 损坏 state 重置为空，corrupted 被忽略可恢复 allow；recover_gate :707,710 则正确拒绝。不扩大为所有路径都失败开放。 |
| D05 | P1 A | `deploy/servicectl/windows/stop-stack.ps1:19-21`、`deploy/servicectl/windows/restart-stack.ps1:84-90` 按机器全局匹配杀进程，可能影响其它安装。未运行。 |
| D06 | P1 A | `deploy/servicectl/windows/collect-restart-evidence.ps1:2,76-94,114,143,162,171,212-213` 称只读但有杀进程、写盘、删除；FAIL 默认不返回非零。是工具合同/验收可靠性缺口，不把生成 evidence 当已验证。 |
| D07 | P2 A | `deploy/scripts/node_offline_timing.py:255-256,591-609,622` 用 unblock 前旧 snapshot/任意 resolved 充恢复，failed unblock 仍 exit0。需重取同 incident 当前事实。 |
| D08 | P2 A | `deploy/servicectl/windows/healthcheck.ps1:66-80` 空角色集合可 PASS，skip login 也称 PASS；未运行。 |
| D09 | P2 A | `deploy/scripts/legacy_key_scan.py:172-174,200-203,429,512` 坏 JSON 跳过仍 PASS，不能证明相关配置无遗留 key。 |
| D10 | P2 A | `scripts/e2e/wsl-node-setup.sh:24-28,58-65` 修 launcher/log symlink，preflight || true；`scripts/e2e/wsl_node_e2e.py:389` 安装后人工 start，:46,196,309 关闭部分 trust。属于测试补偿/边界，不证明自然安装闭环或默认安全链。 |
| D11 | P2 A | `deploy/scripts/agent68-enospc-e2e.py:70-105,193-198` fake ACK 已明示，但 summary return0 无判据；该脚本存在不等同当前 ENOSPC 实机修复验证。本轮不否认台账另载历史实测。 |
| D12 | P2 A | `deploy/register-node.py:42-51,103-104` argparse 默认在 envfile 之前求值，可忽略 envfile 的 IP/name。未运行注册。 |

附条件候选：`deploy/systemd/dfc-node.service:23,35-37` ProtectSystem 与 staging 写路径；`deploy/pg/dfc_monitor_role.sql:35-38,54-57,73-76` 已有角色继承权限未必收敛；WAL archive/restore fallback 原子性和目录 fsync 未实测，不提前定案。30 个 manifest 非 dist 成员 hash 匹配，WinSW CRLF/LF 原始 hash 怀疑已因 LF 归一匹配撤回。fault_inject 全局假 PASS、acceptance binding regex 均无效猜测已撤回。

## 16. 测试全文矩阵补齐与验收盲区

六个不重叠切片的全文矩阵现已全部收到，393/393 文件完成静态全文审查。task-35 先纠正 122/131 的实际状态，再定向补读 9 文件并交齐最后两批矩阵，不以枚举补数。本轮不执行 pytest/collection；以下是测试设计和验收判据的缺口，不是本轮动态执行失败清单。

| 编号 | 暂级 | 已读测试、缺口与影响 |
| --- | --- | --- |
| T09 | P1 A | `tests/integration/test_connector_type_boundary_live.py:227-263` 任意 MySQL host 上 CREATE DATABASE IF NOT EXISTS dfc_type_boundary 后无条件 DROP 全库，可删除预存其它表；PG 分支也绕 test_dsn DROP 固定表。`tests/integration/test_resource_sql_stage.py:114` 另固定 src_a 数据库。严禁无隔离环境运行。 |
| T10 | P1 A | `tests/integration/test_model_canvas.py:284` 删除真实 DATA_DIR/operator.py，`tests/integration/test_node_api.py:1755-1758,1776` 覆盖再删除固定 LOG_DIR 文件；`tests/unit/test_servicectl_ownership.py:448-451` 宽前缀删节点。若目录/库复用已有数据会破坏，未运行。 |
| T11 | P1 A | `tests/integration/test_platform_health_alert_guard.py:35-56` fixture CREATE ROLE、REVOKE/GRANT 与 TRUNCATE，无还原全局 ACL；测试证明人为配置的 ACL，不是部署脚本实际安装权限。 |
| T12 | P1 A | `tests/integration/test_operator_api.py:714-739` sandbox 不可用直接 return，成功发布/type/timeout 的后续路径可绿色未执行；与显式 skip 不同。`test_model_canvas.py:612,669` 也接受 503。未动态跑。 |
| T13 | P2 A | `tests/integration/test_ops_fix_ops.py:381` 敏感值断言 `in labels OR isinstance(str)` 允许任意秘密字符串；DSN 在 :384 另有更强约束，不能说全文件无测试。`tests/unit/test_node_component_alerts.py:624-630` OR 空 writer.calls、`test_node_discover.py:566,573-575` 直接返回传入 True 也是假通过风险。 |
| T14 | P2 A | `tests/integration/test_monitor_supervise.py:387` 同步 stdout.readline 可阻塞外层 60 秒 deadline；`test_nats_secure_drill.py:163-164` recv EOF 不 break；monitor_supervise_linux.py 的 run_forever 无外部界限。均静态潜在挂死，不是本轮复现。 |
| T15 | P2 A | `tests/integration/test_node_install_policy.py:419-441` 用 name 前缀作 node_id LIKE，实际 id 来自响应，空集断言可漏操作行；:508 同时带禁止 install_dir，不能孤立证明 upgrade 闭集，`test_node_install_dir.py:468` 有正交用例补充。 |
| T16 | P2 A | `tests/integration/test_node_credentials.py:210-217,366-372` 只排原文/base64/hex 不等于证明 AES-GCM、AAD 或 node/field 绑定；`test_node_identity_api.py:912` 的 SHA 断言本来用于 token 哈希，不与加密混淆。 |
| T17 | P2 A | `tests/integration/test_node_delete_requires_real_uninstall.py:246`、`test_node_delete_isolation_block.py:352` 人工台账证据证明数据库门禁，不证明远端卸载/NATS ACL/活连接隔离。terminal/upload 的替身控制面也不等于真 SSH/SFTP；realmachine 套件另有明确环境 gate，本轮未运行。 |
| T18 | P2 A | `tests/unit/test_ws_node_snapshot.py:455-474` 在 1000 创建、2002 访问已超过 60 秒 TTL，不淘汰也会过；`test_process_snapshot_rules.py:624-631` 无第三样本遗漏 R06；`test_monitor.py:89-97` 只 99 次遗漏 1025 溢出。 |
| T19 | P1 A | `tests/integration/test_resource_update_advance.py:820-821` 注释称不是 manifest，却强制 input_sha256==manifest SHA，固化错误身份；prepared_channel/tick_e2e 的索引是手填 verified/hash，不能证明真实索引核验或在跑 worker 活切。 |
| T20 | P2 A | `tests/integration/test_runtime_worker.py:130,162,347`、`test_resource_input_child_e2e.py:297` 手填 schema/operators=[]；`test_runtime_step.py:319` 实际 sameprocess。绕过自动 placement、首 DATA、transform EOF、lookup 接线。旧 epoch 测在 spawn 前，不证明运行中旧 owner RPC fence。 |
| T21 | P2 A | `tests/integration/test_exec_failure_boundary.py:277-282`、`test_idempotency.py:86-96`、`test_idempotency_api.py:426-449` 在真正 commit 前抛错，不证明提交已成功但结果未知的隔离；UPSERT 复写不证明写—ACK 丢失恢复；build 消费未测失租发表。 |
| T22 | P2 A | `tests/integration/test_exec_resource_updates_api.py:859-875` SUPER/同空间/不匹配 id+version/预存 active update 且接受409，可绕所称 DS-R；`test_resource_dictionary_flow.py:648-651` 接受400或409可因坏 ETag 绕 pin 判据，但 version_integrity/update_flow 有更强正反控制。 |
| T23 | P2 A | `tests/integration/test_bus_wiring.py:421,427-428` decorator 触发 socket 探测，可在 collection 访问真实 NATS；配置错误亦可能 skip。`test_jetstream_ack_loss.py:55`、`tests/unit/test_runtime_transport.py:33`、`test_transport_single_inflight.py:43`、`test_wire_budget.py:49` 无平台保护 WindowsSelectorEventLoopPolicy，Linux 可能先 AttributeError。 |
| T24 | P2 A | `tests/integration/test_publication_api.py:1239,1330,1635` rollback 只查 version、手造 build 成功无 artifact、灰度响应未断言且回滚目标同 candidate；不覆盖 B02/B03。`test_ops_api.py:791` 单 setting key 不覆盖不均衡全局 revision；:840 允许200/503不是 readiness 正确性 oracle。 |
| T25 | P2 A | `tests/integration/test_node_operations_api.py:565` created_at 允许仅非空，:899 顺序互斥非并发、:1458 旧 lease 原本为空；`test_role_columns.py:130` assertTrue，`tests/unit/test_fault_inject_scripts.py:291` OK/FAIL 均接受，均需收紧相应判据而非删测试。 |
| T26 | P2 A | `tests/integration/test_ops_archive_status.py:160-164` 两查询空结果亦称 fresh；不能证明 WAL 连续/PITR/RPO/RTO。`tests/unit/test_servicectl_bootstrap.py:364-377,395-403` 固化“不注册、不启动、缺生命周期仍 EXIT_OK”，与 N09 合同冲突须先修合同对应实现，不将测试绿当闭环。 |

正向强断言不被抹去：`tests/integration/test_perm_cache_revocation.py:49-59,372-438` 设计是真 A/B 进程、同 DB 不同端口，API 撤权精确403、WS 最迟20秒 topic.revoked；不是零时延或真实分区证明，本轮未运行。retention 两进程/barrier、签名真实密码学、审计故障回滚、资源 pin 正反控制、上传不覆盖、终端 raw 字节先审计、schema 漂移事务等均有针对性设计；但测试存在不等于本轮执行通过。很多 unit 目录文件实际会访问 DB、本机 HTTPS 或启动进程，不能按目录名当纯单元安全集。

## 17. 系统、日志、设置与备份最终证据

task-27 的系统最终表已收齐；下表与已有同根发现不重复计数。SYS02 对应 R05，SYS12 的全局 overview 对应 R02。Lead 重点复核了 SYS01 的 revision 读写、SYS06 的游标公式及 R16/R17 的事务 fence；其余保持 A 级，不把成员结论升级成全部亲验。

| 编号 | 暂级 | 证据、前提与边界 |
| --- | --- | --- |
| SYS01 | P1 L+A | `dfc/services/setting.py:676-688,798-810,1024-1034` 以 MAX(revision) 作组 CAS，更新却只令目标行 revision+1。A=5/B=1 时修改 B→2，组 revision 仍为5，旧 ETag 可继续通过，watcher 也可能不见新版本。已核直接读写逻辑，未真实 PG 并发。 |
| SYS02 | P1 L+I | 控制服务 Evidence 15 值对 SQL 11 占位符，见 R05，不重复登记为第二个独立缺陷。 |
| SYS03 | P2 A | `dfc/services/system/components.py:239,472` 将 systemd ExecMainStartTimestamp 当 observed_at；健康长跑服务超过180秒且没有更好自报时可变 unknown。未真实 systemd。 |
| SYS04 | P2 A | `dfc/services/system/drill.py:392,416-417` 清理依附循环末步及 except Exception；等待中取消的 CancelledError/BaseException 可绕过 cleanup/result。普通 RuntimeError 有捕获，不扩大为所有异常均不清理；未做真实恢复取消。 |
| SYS05 | P2 A | `dfc/services/system/control_log.py:786,684-685,592-599` 提交过程清 pending 后持久化抛 OSError，后台线程顶层退出且无自动重启。仅指本地进度/采集活性风险，不称服务端已 ACK 日志必丢。 |
| SYS06 | P2 L+A | `dfc/services/system/service_log.py:1465-1468,1485` 以 position-first+1 作物理行下标，而 seq 可有 gap；seq=[1,3,5]、读到3后下标为3，可跳过尚未返回的5。已读实际公式，未运行真实 spool/分页 HTTP。 |
| SYS07 | P2 A | `dfc/services/system/service_log.py:1297,1349,1269` 旧 generation 的心跳仍能更新 last_received_at，而 append 已拒旧代；有合法旧 reporter 并存的条件下可能续活旧 source。不是未认证伪造。 |
| SYS08 | P2 A | `dfc/services/system/service_log.py:1070,1220,1267,1327` 全局预算主要在新 source 注册时裁剪，既有 source 增长可累计超总额；`:997` 只保留8代、`:981-984` rename 失败删除的安全性另属条件候选。未做容量或磁盘注入。 |
| SYS09 | P2 A/U | `dfc/services/system/backup_retention.py:1238` 重开 released HEAD，经 `dfc/services/system/backup_catalog.py:581` 恢复 verified/usable 而无重验。正常 release 禁止 HEAD，限异常或恢复后的 released HEAD 状态，不报日常必现损坏。 |
| SYS10 | P2 A/U | `dfc/services/system/backup_retention.py:151,970,1011,1020` 按原始 kind/ref 加锁而路径后解析；catalog 的 `dfc/services/system/backup_catalog.py:346,542` 创建/提升 HEAD 不共享该锁。别名或并发 HEAD 存在潜在删除竞争，尚无丢备份复现。 |
| SYS11 | P2 A/U | `dfc/services/retention.py:551` 归档失败转0，`:473-481` 可将失败计数复位；`:368,372-376` GC 候选到子表删除间未重锁保护状态，为待 PG 竞争验证候选。 |
| SYS12 | P2 A/U | `dfc/services/system/bus_snapshot.py:360,376,416` rate fallback、blocked 与 stale 的 epoch/未知值合同仍有缺口；`dfc/services/system/overview.py:433-518` 全局视图不按用户生成，与 R02 合并核授权，不另宣称新增已利用泄露。 |

备份能力边界：`dfc/services/system/backup.py:5-22` 与 `dfc/services/system/wal_continuity.py:3-9` 明示逻辑备份/元数据连续性范围；代码和测试存在不能证明持续 WAL、PITR、RPO≤900秒、RTO≤3600秒、30天保留及月演练完整闭环。本轮未进行这些操作，既不伪造通过，也不将未执行写成实测失败。JSONL 转义与 catalog 可编辑权限的早期误报已撤回。

## 18. 完成核对与验收边界

产品源码、前端、部署允许文本、文档工具及全部测试的分区全文矩阵已经收齐，成员审查与 Lead 重点复核的区别保留。R09 的 transform schema 回退、R16 的真实发表入口、R17 的 reservation 路径均已纠正；差异台账已修正旧读取器、词表、冻结源、CPU 及 U1 过度闭合，历史实测和并发改动不删除。

### 本轮收尾核验（2026-12-06）

- 使用已安装 Python 的 `-B` 与标准库执行离线核验，退出码 **0**；没有导入项目、收集或运行 pytest，也没有连接数据库、网络、服务或 broker。
- AST 语法核验：产品 **277 文件 /152915 行**、测试 **393 文件 /166902 行**、文档工具 **7 文件 /2113 行**，语法失败 **0**。这项检查只证明可解析，全文语义覆盖来自前述分区矩阵，不能相互替代。
- 测试目录发现 **4107 个 test 前缀函数定义**，不是 pytest 实际收集数。六切片索引并集 **393**、重叠 **0**、缺口 **0**；成员逐文件矩阵另作阅读证据，不把索引连续性当作阅读证明。
- 报告中匹配到的完整源码路径加起始行引用 **234 个去重项**：文件缺失 **0**、起始行越界 **0**。此核验不校验每条引文语义、简写引用或行号范围末端，关键结论的人工复核等级仍按各条登记。
- 收尾复读了报告首部、SYS 表及差异台账状态摘要；保留历史失败、候选、UNRUN 与并发改动，不以修订文档宣称产品修复。

真实数据库、驱动、broker、跨 OS 安装/权限、浏览器交互及灾备验收均未运行，仍为 U/UNRUN，不因静态审查完成自动闭合。除已获授权的角色启动修复外，产品问题尚未批量修复；下一阶段应按 P1 调用链逐项修复并运行有授权的真实依赖回归。静态审查执行完成，用户保留最终验收权。
