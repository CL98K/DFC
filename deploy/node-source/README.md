# NODE 源码包部署约束

本目录是现有包入口与目标制品的对齐说明，不是净机部署验收记录。完整包构建、制品哈希、平台生命周期及真实目标机验证仍以[差异文档](../../docs/impl/文档与实现差异.md)为准。

## 目标制品

- 发布的source_bundle必须自足包含DFC运行代码、dfc-servicectl/lifecycle入口、worker/report入口及固定预检脚本，不能依赖控制面源码checkout或PYTHONPATH。
- Python≥3.8.10及必需依赖由用户管理；DFC不安装、升级或编译解释器/依赖。用登记解释器运行受信预检，passed才可ready；failed/unknown不得接任务。
- manifest记录实际文件、冻结版本和SHA-256；逻辑清单或薄import包装器不等于完整归档。当前薄入口所需已安装DFC运行时仍是打包缺口，不能据此标记净机可用。
- Windows须完成WinRM HTTPS、固定受信launcher/WinSW及生命周期真机验证；未完整验证的平台保持supported=false，不以脚本存在推断支持。

## 路径与身份

节点登记冻结install_dir、SSH端口及凭据修订。安装关联是权威来源；stop/uninstall使用冻结关联，不接受调用者路径、环境变量或默认目录猜测。缺失/冲突/路径保护无法证明时安全失败；不得清理其他应用、共享目录、用户上传根或NATS历史数据。

凭据AES-GCM/keyring加密持久化，接口只写轮换，不在输出、日志或制品中留明文。操作执行核冻结credentials_revision、受信host key、当前身份及权限；未知结果保留意图先对账，不盲重试。

## 进程与生命周期

NODE上的NATS、worker、report由OS独立监管；worker只管理任务子进程，不能监管NATS/report生命周期。control-plane monitor只监管四个控制服务，不监管NODE进程。每个组件只允许一个监管者。

启动先验证NATS/依赖，再启动worker；停止先安全停止worker任务，再停止NATS，report最后停止以保留观测。普通stop/uninstall保留持久drain、安全门禁及unknown保护；两阶段节点DELETE按独立准入合同，不把drain当其前置。卸载保留已提交上传与保护材料，不凭目录为空或进程不可达认定安全。

## 终端与上传

交互PTY由dfc-api直接连接已登记Linux节点，不经worker或本目录生命周期脚本，不自动drain。完整原始输入须先持久审计确认再转发；输出仅实时、不持久化，无自动重连或重放。审计是追溯不是隔离，shell可影响同机服务。

上传经有界API暂存及SFTP写独立预配置上传根，相对路径、无逃逸/覆盖/自动执行；unknown保留路径、证据和预算，已提交文件不随卸载删除。FILE输入、安装包传输与节点用户上传不是同一对象。

## 验证状态

本轮未运行脚本、安装包、SSH/SFTP或Linux/Windows目标机测试；无产品验收通过声明。目标步骤、预算和故障断言见[部署与运维](../../docs/design/部署与运维.md)及[测试与验收](../../docs/design/测试与验收.md)。
