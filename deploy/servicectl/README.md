# dfc-servicectl 生命周期入口

本目录脚本是现有实现材料，不是所有平台已验收的证明。目标工具随自足source_bundle发布，不依赖控制面checkout、PYTHONPATH或调用者本机安装状态；缺运行代码/入口/依赖即失败，不报supported=true。

## 固定动作与权限

仅接受固定install/status/stop/uninstall及其受控预检/对账，不是任意shell或PTY入口。平台node管理仅SUPER；交互终端与上传由独立dfc-api子系统执行，沿专用审计和预算合同。旧一次性任意commands接口不作为部署入口。

节点登记的install_dir与安装关联冻结维护目标；请求不得重指定路径，工具不得回落默认根或按环境变量猜路径。执行核真实路径、允许根、完整保护清单、身份、凭据修订与host key。缺证明安全失败；未知效果先查询原意图，不重建操作或盲重试。

## 生命周期边界

OS分别监管NATS、worker、report，每个组件一个监管者；worker只管理任务子进程。启动先核NATS与依赖再开放worker；停止先安全停止worker，再停NATS，report最后停止。控制面monitor不监管NODE进程。

普通stop/uninstall先持久drain并核lease/child/unknown/pins及用户数据保护；未核清不能破坏。节点DELETE采用独立两阶段准入，不误加drain前置。卸载不删除已提交上传、共享路径或仍受保护的NATS/执行/恢复材料。

## 受信制品与平台状态

manifest冻结文件、版本和SHA-256，使用登记解释器运行包内预检。Python及依赖由用户维护，DFC不自动安装/升级。薄launcher、逻辑清单或本机可import不证明净机自足。

Linux生命周期、真实传输和故障结果仍须在冻结版本目标机验证。Windows只有WinRM HTTPS、受信固定launcher/WinSW及完整安装→状态→停止→卸载链实测后才能supported=true；未验平台保持false。

## Windows 自举：三个独立 WinSW 服务（install 直接注册，§5.3-21 / §88）

OS 侧只有一条路：**NATS、worker、report 各一个独立 WinSW 服务**，不是「一个计划任务带起整组进程」。整组自举任务已作废：`services/dfc-node-boot.xml` 不再生成，`bootstrap_problems()` 见到 `schtasks` / `BootTrigger` / `dfc-node-boot` 任一字样即报「仍保留计划任务口径（§5.3-21 零兼容）」。

| 组件 | 服务 id | 定义 | 可执行 | 依赖 | 重启策略 |
| --- | --- | --- | --- | --- | --- |
| nats | `dfc-nats` | `<install_dir>\services\dfc-nats.xml` | `<install_dir>\services\dfc-nats.exe` | — | `onfailure restart 10s→30s`，`resetfailure 1h` |
| worker | `dfc-worker` | `<install_dir>\services\dfc-worker.xml` | `<install_dir>\services\dfc-worker.exe` | `<depend>dfc-nats</depend>` | 同上 |
| report | `dfc-report` | `<install_dir>\services\dfc-report.xml` | `<install_dir>\services\dfc-report.exe` | — | 同上 |

- 日志：三份定义都带 `<log mode="roll"/>` 与 `<logpath><install_dir>\logs</logpath>`；stdout/stderr 走 `<install_dir>\logs\<id>.out.log` / `.err.log`。
- 开机自启：定义里 `startmode` 保持 `Manual`（`docs/design/部署与运维.md:55`：不自动拉起），持久启用由注册命令 `sc.exe config <id> start= auto` 写入，卸载时写回 `start= demand`。
- 注册命令序列（`install` 逐条执行、按**退出码**判定成败）：每组件 `<id>.exe install` → `sc.exe config <id> start= auto` → `<id>.exe start` → `<id>.exe status`；任一步非零即按相反顺序回滚已注册项并失败退出，意图 `registered=false, enabled=false`。WinSW 可执行缺失时 fail closed，拒绝注册（只有「三个独立 WinSW 服务」这一条路，不回落到计划任务）。
- 卸载：`uninstall` 在意图记录里有 `registered=true` 的组件时执行 `<id>.exe stop` → `sc.exe config <id> start= demand` → `<id>.exe uninstall`（反向：report → worker → nats）。
- `bootstrap.json`（两平台）仍是人读描述：固定入口、启动顺序、日志目录、逐条注册命令、自愈机制；写盘前自检（平台闭集、定义与入口必须在安装目录内、命令不得含 `&&`/`;`/`|`/`$(`/换行、Windows 必须是 `winsw_services` 且每组件带 install/启用/启动三条命令、Linux 必须有 `systemctl enable` 且三个 unit 各自 `Restart=`），任一项不通过即失败退出，不留半份文件。

干跑：`dfc-servicectl install --print --install-dir <绝对目录>` 打印三份 WinSW 定义全文与入口清单，不校验制品、不建目录、不写文件、不注册、不启动（不含任何 sc / WinSW / systemctl 调用）。

`autostart disable` 只停用、不删注册；`uninstall --keep-data` 删除本工具落位的入口与自举描述，保留 `conf`/`data` 与已提交上传。

> 未验证（UNRUN）：本机只有 Windows 且无管理员权限，`sc.exe config ... start= auto`、`<id>.exe install/start` 与重启后的 `running/ready` 都无法在此环境实跑；自动化只覆盖到命令序列、定义内容与回滚逻辑（`tests/unit/test_servicectl_bootstrap.py`）。WinSW 可执行本身尚未随源包分发，注册前必须先落到 `<install_dir>\services\<id>.exe`。

## 装好判定（§5.3-12：缺一不可）

`install` 的退出码 0 只说明**本工具动作成功**（文件落位 + 归属记录 + 意图落账）；它**不等于装好**，也不代替组件注册/启用/运行/ready 的整体验收。判据七项，逐组件都要成立：

| 判据 | 谁能给证据 | 读法 |
| --- | --- | --- |
| `installed` | 本工具 | `status --json` 的 `installed` + `components.<name>.program_present`（`program_present` 单独不够） |
| `registered` | 逐组件意图（OS 注册后回写） | `status --json` 的 `intents.<name>.registered`；`unmanaged` = unknown |
| `enabled` | 逐组件意图（OS 启用后回写） | `intents.<name>.enabled`；`unmanaged` = unknown |
| `running` | 本机 | `components.<name>.lock_held` / `pid`（运行锁与进程号，不看端口） |
| `preflight` | 控制面 | 节点预检结论 |
| `first_report` | 控制面 | 首个**被接收**的报告或心跳 |
| `ready` | 控制面 | 组件就绪结论 |

`install` / `start` / `status` 都会打出可 grep 的一行：`装好判定：partial missing=registered,enabled,...`（或 `complete missing=-`）。控制面事实本机看不到，一律 `unknown`——`unknown` 不判 PASS。

### 可执行路径（动词闭集内，本版 12 个动词不可扩）

1. `dfc-servicectl install --install-dir <绝对目录>`：落程序/配置/服务定义/固定入口（含 `py/dfc_budget.py`，意图落账靠它）/归属记录，注册并启用三个服务，随后落账逐组件意图 `installed=true, registered=true, enabled=true`。判定仍为 `partial`，缺 `running/first_report/preflight/ready` 里尚未拿到证据的那些；注册失败则 `registered/enabled` 记 false、命令非零退出。
2. OS 侧注册与启用：**由第 1 步的 `install` 自己完成**（Windows 三个 WinSW 服务逐个 install / `sc config start= auto` / start；Linux `install -m 0644` 落 unit + `daemon-reload` + `enable` + `start`），不留给运维手工执行；任一步失败即回滚并整体失败。
3. `dfc-servicectl start <component>`（Linux）或由 OS 监管拉起（Windows `sc start`）：`running` 变真；`start` 会打印该组件的判定行，但**不替另外两个组件背书**。
4. 控制面核验 `preflight` / `first_report` / `ready`：节点首个被接收的报告或心跳、组件就绪结论。
5. 注册与启用成功后回写意图（`registered=true, enabled=true`，必须带意图修订）：写入入口是随包 `py/dfc_budget.py` 的 `set_intent`，示例

   ```bash
   python - <<'PY'
   import importlib.util, pathlib
   root = pathlib.Path("/opt/dfc")
   spec = importlib.util.spec_from_file_location("dfc_budget", root / "py" / "dfc_budget.py")
   module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
   for name in ("nats", "worker", "report"):
       module.set_intent(root, name, installed=True, registered=True, enabled=True,
                         intent_revision="os-register/1")
   PY
   ```

6. 出结论：`dfc-servicectl status --json > /tmp/status.json` 与控制面事实一起交给判定器

   ```bash
   python deploy/scripts/verify_install_acceptance.py \
     --status /tmp/status.json --control-plane /tmp/control-plane.json
   ```

   退出码 0 只在那七项**全部为真**时出现；2 = 还有缺项或 unknown（部分成功），3 = 目标机未安装（无从核）。

### 已验 / 未验

- 已验（单机、假安装根，非目标机）：判定行与 JSON 键集、`unknown` 不 PASS、逐项否定探针、Linux/Windows 两种 `status` 载荷同判 —— `tests/unit/test_b5_svc_acceptance.py`、`tests/unit/test_b5_acceptance_verify.py`。
- **UNRUN**：逐组件真实安装 + 双 OS 重启实证。本机只有 Windows 且无管理员权限：`schtasks /create`、`sc create`、`systemctl enable --now` 与重启后的 `running/ready` 都无法在此环境执行；目标机需按上面第 1–6 步各跑一遍并留存 `status.json` 与 `control-plane.json`。
- **已解除（§5.3-21）**：注册/启用不再靠运维手工，也不需要新增动词——`install` 在同一动作里注册三个 WinSW 服务（Windows）或三个 systemd unit（Linux）并按退出码回写 `registered/enabled` 意图。原「闭集里没有注册/启用动词」的裁决请求作废；`deploy/scripts/verify_install_acceptance.py` 与第 5 步的人工 `set_intent` 仅作为运维核对手段保留。
- 已验（单机）：执行隔离 fail-closed（§5.3-14）——作业树建不起来时 `run_local` 抛 `os.isolation_unproven` 且**命令根本没有启动**；Windows 子进程以 `CREATE_SUSPENDED` 起，先 `AssignProcessToJobObject`、再 `IsProcessInJob` 回读、最后才 `ResumeThread`；作业对象只设 `KILL_ON_JOB_CLOSE`、不设 `BREAKAWAY_OK`；超时回收整棵树而不是单 PID，收不干净报 `reclaim_incomplete`（`tests/unit/test_b5_exec_isolation.py`，15 passed）。
- **UNRUN（§5.3-14）**：本机 python 已被会话放进一个 job，`AssignProcessToJobObject` 一律 `WinError 5`，真实 Job 绑定与整树回收跑不了；WSL 侧 uid=1000 对 `/sys/fs/cgroup` 没有写权限，cgroup v2 绑定同样无法实测。目标机需在服务/独立会话下跑一次维护动作，并留存「不再出现 `os.isolation_unproven`」的证据；主进程崩溃、强杀、重启、子孙逃逸仍 UNRUN。
- **仍缺**：WinSW 可执行（`services/<id>.exe`）尚未纳入源包分发与校验和；补齐前 `install` 在 Windows 上会 fail closed 拒绝注册。这是制品分发的缺口，不是工具开关。

## 安全交付与验收

文档不提供含密码/token的命令示例；凭据经登记只写接口及加密存储，日志/进程参数/回执不回显。制品与配置不得嵌入秘密。

本轮未执行工具、远程动作或测试；当前实现差异见[差异文档](../../docs/impl/文档与实现差异.md)，验收全部按[测试与验收](../../docs/design/测试与验收.md)的UNRUN边界补证。不得把本说明当作完整安装脚本或平台通过记录。
