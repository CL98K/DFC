# DFC 部署材料

本目录保存部署模板与运维辅助材料，不代表已经通过生产验收。规范以[部署与运维](../docs/design/部署与运维.md)、[接口契约](../docs/design/接口契约.md)和[测试与验收](../docs/design/测试与验收.md)为准；Linux（systemd）与本机 Windows（ProgramData + servicectl）两套材料并存。2026-12-03 在 Windows 11 开发机（非管理员）实跑了 NATS 认证/TLS、控制面重启、目录 ACL、健康检查与节点登记跳过路径；WinSW 服务注册需管理员，未实跑（见 §6）。

## 1. 进程边界

- PostgreSQL 由 OS 监管；服务主机的 monitor 只监管 api、sched、resource、node 四个控制服务。
- monitor 的组件观测默认覆盖**全平台所有有组件报告的节点**（节点清单取自 `dfc_component_status` 的 node 行，不读 `dfc_node`，无需额外库权限）；`--component-node <节点 id>` 只在排障时收窄到单个节点，默认空即全平台。`--node-id` 仍是本实例身份（事件与自身组件行），不是观测范围。
- 每个 NODE 的 OS 独立监管 NATS、worker、report；worker 只执行任务，不负责 NATS/report 生命周期。report 不依赖另外两者存活。
- 每项服务只能有一个监管归属。停止 NODE 先停 worker，再按安全门禁停止 NATS，report 最后停；unknown、活动租约、恢复及材料保护不能按进程退出猜测解除。
- `dfc-node` 是控制面协调者，显式启用时可运行固定维护 executor；报告查询不触发 SSH。一步业务子进程不是新增常驻服务。

## 2. 数据库初始化与启动准入

每次启动对目标 schema 的权威 manifest 做结构核验。清单须覆盖 DFC 对象身份、列/类型、约束、索引及必要权限，不能以 SQL 文件最大编号、表名前缀或“能 SELECT”代替一致性证明。

1. 目标结构一致时继续角色自检；缺失的 DFC 表仅由受控初始化器依据目标清单补建。
2. 结构不匹配时，只有显式开发/测试环境且经核验为 DFC 专属 schema，才可按目标清单重建。必须同时核验 schema 与 manifest 的归属、无其他应用对象、无外部依赖、无未知对象；证据不完整拒绝重建，不能按 `dfc_` 前缀批量删除。
3. 生产环境及环境未声明时按生产处理：结构不匹配拒绝启动，不删除、不修改历史结构或数据。没有页面清库/重建 API。
4. PG 单初始化锁只允许一个初始化器写结构；其它角色等待后只读复核。初始化中断或部分完成不得 ready，重试须重新核清单与归属。
5. 不迁移、回填或双读旧 schema/历史业务数据。已有 SQL 迁移文件及版本账是当前实现材料，不构成新目标的部署路径或已完成证明。

数据库结构就绪不等于角色 ready、节点 online、任务可执行或备份保护达标。账号、密钥、凭据与设置初始化均受明确权限及审计约束；不得在普通日志输出初始口令。具体门禁见[部署与运维 §5](../docs/design/部署与运维.md#5-初始化启动与停止)。

## 3. 配置与身份

- 配置来源、生效范围、默认值和容量预算以运维 §3.1.2 为准；API 连接池与 CLI 池分别核实，不能用单一 `max=8` 替代实际角色预算。
- EXACT25 在线设置与部署参数分开。DSN、TLS、keyring、NATS、路径和备份参数仅暴露安全状态，页面不能写 PostgreSQL 配置、reload、restart 或执行归档/恢复操作。
- 节点登记的 IP、安装目录、用户名、密码与 SSH 端口按契约受理；安装归属冻结，维护请求不能另传路径。OS 凭据 AES-GCM/keyring 加密持久化、写入/轮换不回显；不是“不存储密码”。节点/角色身份与 NATS 凭据独立撤销、最小授权。
- 角色只配置16模块布尔访问；业务权限是账户、业务空间、业务模块动作集合。SUPER 全局管理，AUDITOR 仅审计，自定义账户需模块、成员及动作；成员无动作无数据。common 内置空间初始不公开，分类共享不绕过模块及目标空间动作。

### 3.1 NATS 客户端五键

分布式部署（`DFC_BUS=nats`）时客户端只读下列五个环境变量，其余 NATS 参数不进环境：

| 键 | 作用与约束 |
|---|---|
| `DFC_NATS_TLS_CA` | CA 文件路径；未配则用系统信任库。secure 模板启用了 TLS，客户端必须配它或显式放宽校验 |
| `DFC_NATS_TLS_VERIFY` | 实现默认 `1`；生产须 `1` 并校验链与服务端名称。`0` 只放宽校验，**不降级**明文，仍走 TLS 握手 |
| `DFC_NATS_USER` / `DFC_NATS_PASSWORD` | 凭据独立配置、**必须成对**；`dfc-api`/`dfc-worker`/`dfc-observer` 各用自己的那一对 |
| `DFC_NATS_TOKEN` | 与账号口令互斥；二者同时出现或只给账号不给口令都在连接阶段抛 `ConfigError` |

五键已登记**不代表 routes、轮换、8222 访问控制已验**：集群路由、凭据轮换、管理端口隔离与 mTLS 双向证书仍须在冻结版本的节点上单独验收。缺键或冲突时服务 fail closed，不会回退到明文或匿名连接。

### 3.2 启动门禁与最小 secret

- `dfc-api` 启动顺序固定为 DB（`ping` + 数据库/本机时钟偏移 ≤ `DFC_CLOCK_SKEW_LIMIT_SECONDS`，默认 5s）→ schema manifest checksum → keyring（缺密钥或密文计数异常直接拒绝）→ NATS 建连 + `flush()` 心跳 → 种子只读校验 → 对外监听。任一步失败不进入下一步，也不监听端口。
- 种子写入必须显式：`dfc-api --migrate-only --bootstrap`。普通启动只读校验，缺账号/角色/空间/设置时拒绝启动并提示该命令；不再静默写入。
- `dfc-node` 必须显式 `DFC_NODE_ID`（或 `--node-id`）；启用 OS 执行器时还必须 `DFC_KNOWN_HOSTS`。上传暂存必须是专用绝对目录 `DFC_NODE_UPLOAD_STAGING_DIR`，并配置 `DFC_NODE_UPLOAD_MAX_STAGING_BYTES`；缺失、不可写或剩余空间不足都拒绝启动，不再回落到系统临时目录。
- 监控只读 `DFC_MONITOR_*`（Linux 模板见 [dfc-monitor.env.example](systemd/dfc-monitor.env.example)，Windows 模板见 [dfc-monitor.env.example](etc/dfc/dfc-monitor.env.example)），发现 `DFC_DB_DSN`/`DFC_SECRET_KEY`/`DFC_NATS_*` 等业务 secret 即拒绝启动，并把清理后的环境交给四个控制。四控制各自的 secret 只放 `/etc/dfc/dfc-<role>.env`；其它角色出现非必需 secret 当前为告警，部署侧仍须收敛。


## 4. 节点终端、上传与固定维护

固定 install/stop/uninstall/drain/resume 保留维护安全门禁，不提供任意 one-shot commands 或 upgrade。远程终端是独立的 dfc-api→登记 Linux 节点 SSH PTY：仅 SUPER 平台管理，验证 host key，不接受任意目标、用户、密码、cwd 或预置命令，不自动 drain。原始 UTF-8 输入帧须完整持久审计并确认后才转发；界面提示秘密也会被记录。输出仅实时转发、不持久化；审计、授权、身份失败立即关闭，无自动重连或输入重放。审计可追责但不隔离 shell 对同机服务的影响。

上传走有界 API staging→SFTP，目标是独立预配置上传根，只有安全相对路径；拒绝绝对路径、穿越、驱动器/UNC/device 和 symlink 逃逸。同目录原子不覆盖提交，先意图/审计后外部写，unknown 保留路径及预算待只读对账，不盲重传。只审计元数据/hash/结果，不存文件内容；不自动执行；卸载保留已提交上传。PTY/上传缺预算配置或平台证据时 fail closed。

## 5. 模板与实际缺口

- [NATS](nats/README.md)：实际 store/routes/ACL/TLS/wire 预算仍需冻结版本部署验证；seed 不等于拓扑。
- [源码节点包](node-source/README.md)与[固定生命周期入口](servicectl/README.md)：目标必须自足，不依赖 checkout 的 PYTHONPATH；现有薄包装、默认路径回退和平台制品覆盖不能当自足验收。Windows 未完成 WinRM HTTPS/WinSW 验证时 `supported=false`。
- [PostgreSQL 归档](pg/README.md)：仅 DBA 受控部署，示例不代表整链恢复或独立故障域达标。

## 6. Windows 单机落地（ProgramData）

运行目录与权限（仓库内 `deploy/etc/dfc/dfc-*.env` 已全部出仓为 `.example`，真实配置只在主机）：

| 路径 | 内容 |
|---|---|
| `C:\ProgramData\dfc\etc\dfc-{api,sched,resource,node,monitor}.env` | 各角色最小 secret；目录 `black:(R)`、`Administrators(F)`、`SYSTEM(F)`，文件仅读，无 `Users` |
| `C:\ProgramData\dfc\nats\nats-server.conf`、`accounts.json` | 认证/TLS 渲染产物（含账号口令，由 `deploy/nats/provision.py` 生成，勿入仓） |
| `C:\ProgramData\dfc\tls` | CA 与 NATS server 证书 |
| `C:\ProgramData\dfc\logs` | 服务日志 |
| `C:\ProgramData\dfc\servicectl\bin` | `install-services.ps1` 生成的 WinSW XML/EXE |
| `C:\ProgramData\dfc\data\node-upload` | 节点上传专用 staging（`DFC_NODE_UPLOAD_STAGING_DIR`） |
| `C:\ProgramData\dfc\journal` | api 角色的独立恢复日志根（`DFC_JOURNAL_DIR`）：`records.log`、`head.json`、`keys\<version>.pub`；目录仅 owner+`Administrators`+`SYSTEM`，与 env 文件同口径 |

**独立恢复日志（空间永久删除）**：api 的 env 必须成对配置 `DFC_JOURNAL_DIR` 与
`DFC_JOURNAL_KEY`（Ed25519 32 字节种子，base64 或十六进制）。只配目录不配私钥会在启动期
抛 `ConfigError`（`dfc/config.py:389`）；两键都不配则删除路径按设计 fail-closed：`DELETE`
返回 503 `common.not_ready`、不删空间、不写审计、不 bump 权限版本。私钥用
`python -c "import secrets,base64;print(base64.b64encode(secrets.token_bytes(32)).decode())"`
生成后只写入主机真实 env 文件，模板里只有占位。轮换时换新私钥并提升
`DFC_JOURNAL_KEY_VERSION`，历史公钥留档在 `<DFC_JOURNAL_DIR>\keys\<version>.pub` 供验签。
目录与 env 文件都要收紧 ACL（`icacls /inheritance:r /grant:r`，见上表），否则签名日志的
完整性与删除记录的可信度不成立。

1. NATS：`python deploy/nats/provision.py --write` 生成配置/账号/五键 env（随机口令、仅属主可读），`python deploy/nats/verify.py` 验证「未认证发布、错误口令、TLS 无 CA、varz 匿名」全部失败。
2. 配置：按 `deploy/etc/dfc/*.example` 填写四个角色与 monitor 的 env；业务 secret 只放各自文件，monitor 只允许 `DFC_DB_DSN`。monitor 另需 `DFC_MONITOR_ENV_DIR` 指向角色 env 目录（`C:\ProgramData\dfc\etc`），四控制由它按 `dfc-<role>.env` 取自己的 secret；可选 `DFC_MONITOR_ROLE_ARGS`（如 `resource=--interval 60`）覆盖每角色附加 argv，非法角色/开关会让 monitor 启动即失败。api 另需 `DFC_JOURNAL_DIR` + `DFC_JOURNAL_KEY`（独立恢复日志，成对，见上表说明）；缺这两键时删除路径按设计 fail-closed，属允许的降级。
3. 启停：`deploy/servicectl/windows/restart-stack.ps1 -LeaseWaitSeconds 95` 只直启 `dfc-monitor --interval 5`，四个控制（api/sched/resource/node）由 monitor 拉起为子进程（resource 固定 `--interval 60`，由 monitor 的 `ROLE_ARGS` 注入；300s 默认间隔会晚于 90s 租约 TTL）；脚本结束会打印 monitor 与四控制的父子关系供核对。`stop-stack.ps1` 先停 monitor 再回收 4222/8899。
4. 服务化（需管理员）：`install-services.ps1` 注册 `dfc-nats` 与 `dfc-monitor` 两个服务；四个控制不再各自注册（同一控制被 WinSW restart 和 monitor 同时托管会把一次崩溃重启两次、退避算两套），`-DryRun` 免管理员只渲染 2 个 XML（`dfc-nats`、`dfc-monitor`）。WinSW 未随仓库分发，需将 `winsw.exe` 放到 `C:\ProgramData\dfc\servicectl\bin\winsw.exe`；未装时保持手工/计划任务拉起，属未验证项。
5. 健康检查：`healthcheck.ps1 -Password <admin>`（或 `DFC_HEALTHCHECK_PASSWORD`）校验 healthz/readyz、NATS auth+TLS、登录+readiness+roles、services 五项，任一失败 exit 1。 未提供口令时只报 `RESULT: SKIP` 并 `exit 3`（未鉴权即 readiness/services 未校验，不得当作通过）；readiness 的 roles 为空、system-status/services 为空同样判 FAIL（审计 D08）。
6. 节点登记：`register-node.py --ip <节点IP>`，读 `C:\ProgramData\dfc\etc\dfc-node.env` 与 `DFC_NODE_OS_USERNAME/PASSWORD`；缺凭据按设计 SKIP、不伪造节点行。

本轮实测：NATS 认证/TLS 5/5 通过（匿名 varz 401、无 CA 客户端被拒、错误口令拒、未认证 publish 拒）；ACL 如上表；`restart-stack` 后 `/api/v1/readiness` 200；healthcheck 旧代码 4 PASS + 1 FAIL（`worker_pool`，task-31 修复后复测 200，证据 `deploy/evidence/task28-readiness-after-task31.txt`）；`tests/unit/test_config_keyring_gate.py + test_monitor.py` 23 passed。独立恢复日志已按上表配置（`C:\ProgramData\dfc\journal`，Ed25519 私钥 `k1`，目录与 env 文件 ACL 收紧为 owner + `Administrators` + `SYSTEM`）；`records.log` 已有首条签名记录（`sequence=1`、`key_version=k1`、`signature` 88 字符 base64），`head.json` 与 `keys\k1.pub` 同步；`DFC_TEST_DB=dfc_test_t33 DFC_PGPW=111111 python -m pytest tests/integration -k "journal or deletion" -o addopts="" -q` **14 passed**（含未配置即 503 的 fail-closed 用例，未放宽断言）。重启后实测端到端：三个临时空间 `DELETE` 均返回 **202**（`operation_id` + `status_url`），`GET /api/v1/workspaces/{id}/deletion` **200 `state=completed phase=completed`**，随后 `GET /workspaces/{id}` **404**；`records.log` 累计 4 条 `workspace.deletion.completed` 记录，`JournalService.verify_chain()` 返回 **4**（逐条验签 + 前链校验通过），`head.json` `sequence=4`。未验证：WinSW/`sc.exe` 真实注册与开机自启、节点真机登记、跨主机 TLS、NATS 集群路由、PG 17 基线。

已有实现报告中的 pg_dump、自建备份台账、retention 记录、局部 PG 恢复和手工补 WAL 均不证明完整 PITR。目标恢复点还需 base+连续 WAL/history、不可变对象、解密 key、catalog、独立签名恢复日志及 writer fence；同机目录不是独立故障域。自动取回、全副本回读、RPO/RTO、删除闭包及 unknown 处理仍须独立验收，不能以 `pg_dump` 成功或旧测试数字替代。当前未完成项保留在[差异文档](../docs/impl/文档与实现差异.md)，当前验收映射全部为待运行证据。
