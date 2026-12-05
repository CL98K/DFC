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

## Windows 单机自举描述（install 生成，不执行注册）

`dfc-servicectl install` 只写文件、不注册、不启动，同时把 OS 侧自举描述写进 `<install_dir>/services/` 并计入归属记录（卸载时一并删除）：`bootstrap.json`（两平台）记录固定入口、启动顺序、日志目录、注册命令与自愈机制；Windows 另有 `dfc-node-boot.xml`——任务计划程序定义，开机触发 + 1 分钟延迟、`IgnoreNew` 禁并行、`RestartOnFailure` 每 1 分钟最多 3 次、`ExecutionTimeLimit=PT0S`（不超时杀）、`LocalSystem` 最高权限，唯一动作是 `<install_dir>\start.cmd --install-dir "<install_dir>"`。描述在写盘前先自检：平台闭集、入口必须在安装目录内、日志目录、命令不得含 `&&`/`;`/`|`/`$(`/换行、Windows 必须有 BootTrigger+IgnoreNew+重启节流、Linux 必须有 `systemctl enable` 且三个 unit 各自 `Restart=`；任一项不通过即失败退出，不留半份文件。

干跑：`dfc-servicectl install --print --install-dir <绝对目录>` 只打印将要生成的注册描述与入口清单，不校验制品、不建目录、不写文件、不注册、不启动（不含任何 sc / schtasks / systemctl 调用）。

注册仍由运维在目标机核验后人工执行：Windows `schtasks /create /tn "DFC Node Boot" /xml "<install_dir>\services\dfc-node-boot.xml" /f`（`schtasks /xml` 按系统代码页读取，落盘前需按目标机代码页转码）；Linux 把三个 unit `cp` 到 `/etc/systemd/system/` 后 `daemon-reload` + `enable --now`。`autostart disable` 只停用、不删注册；`uninstall --keep-data` 删除本工具落位的入口与自举描述，保留 `conf`/`data` 与已提交上传。

## 安全交付与验收

文档不提供含密码/token的命令示例；凭据经登记只写接口及加密存储，日志/进程参数/回执不回显。制品与配置不得嵌入秘密。

本轮未执行工具、远程动作或测试；当前实现差异见[差异文档](../../docs/impl/文档与实现差异.md)，验收全部按[测试与验收](../../docs/design/测试与验收.md)的UNRUN边界补证。不得把本说明当作完整安装脚本或平台通过记录。
