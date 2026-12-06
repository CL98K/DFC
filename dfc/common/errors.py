"""错误登记表与可安全返回的异常类型。

契约依据 `docs/design/接口契约.md` §3：

- `err` 一次定义、永不改名（改名前必须已无任何代码实现）；
- 失败时响应体 `code` 与 HTTP 状态同值；
- `message` 必须说清当前状态与约束边界，且**不得**把 Python 异常文本、SQL、
  堆栈、绝对路径、异常类名直接当作 message（§3.3）。
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Tuple

from dfc import config

log = logging.getLogger(__name__)

#: `common.bad_param` 的客户文案（`docs/impl/handler-conventions.md` §5）：只说「有一项
#: 不符合要求 + 怎么办」，不点字段名、请求头、协议名。
BAD_PARAM_MESSAGE = "提交的内容有一项不符合要求，请按提示填写"

#: 服务端自身故障的兜底码。`ApiHandler.write_error` 的 5xx 分支实际会发出它，所以按契约
#: §3.2「任何失败响应都带登记过的 `err`」必须登记进 `ERR_SPEC`；文案给客户可读，不含堆栈。
INTERNAL_ERR = "common.internal_error"
INTERNAL_MESSAGE = "服务端处理失败，请稍后重试或联系管理员"

#: 契约 §3.2.1（`docs/design/接口契约.md:264`）点名的内部七条：只能作执行/步骤失败原因
#: 或后台清理闸门，**不得**成为公开 HTTP 顶层 `err`，也不得带出原始异常、驱动详情、
#: 客户值、凭据或宿主路径，只允许安全摘要与 trace_id。`ApiHandler.write_error` 命中本
#: 集合时统一降级为 500 + `common.internal_error`，原码与 detail 只进服务端日志。
#: 注意：这里只登记「对外不可见」这一属性，不改变各码自己的 (状态, 文案) 规格——
#: 服务端内部（步骤失败原因、清理闸门返回值）仍按 `ERR_SPEC` 使用。
INTERNAL_ONLY_CODES: frozenset[str] = frozenset(
    {
        "common.bad_config",
        "resource.materialize_forbidden",
        "resource.materialize_corrupt",
        "resource.offload_unavailable",
        "workspace.purge_backup_generation_missing",
        "workspace.purge_backup_generation_expired",
        "workspace.purge_backup_catalog_unavailable",
    }
)

#: `err` -> (HTTP 状态, 默认 message)。默认 message 仅在调用方没有更贴切说法时使用。
ERR_SPEC: Dict[str, Tuple[int, str]] = {
    # 通用
    "common.bad_json": (400, "请求体不是合法 JSON"),
    "common.bad_param": (400, BAD_PARAM_MESSAGE),
    # 传输/框架层三条（路径不存在、方法不对、请求过大）：契约 §3.2 要求**任何**失败响应
    # 都带登记过的 `err`，否则客户端只能拿 message 猜。以前这三条只有 message。
    # 本轮新增的两条不在契约 §3.2 表内（该表按端点列举），按 §11「加 err 属非破坏性
    # 变更，直接上」登记；`common.request_too_large` 契约 §9.9 通用错误已点名。
    "common.route_not_found": (404, "接口不存在，请核对请求地址"),
    "common.method_not_allowed": (405, "该接口不支持这种请求方式，请核对后重试"),
    "common.unsupported_media_type": (415, "不支持该请求媒体类型"),
    # 默认文案必须中性：该码不只用于调度（`dfc/services/workspace/scope.py` 等处也用），
    # 调度域要专门措辞由调用点覆盖。
    "common.precondition_required": (428, "这个操作需要带上当前版本号，请先刷新页面再试"),
    # 服务端兜底（常量见上方 `INTERNAL_ERR` / `INTERNAL_MESSAGE`）：5xx 分支会真实发出它，
    # 不登记就只能绕过 `ApiError` 直接拼信封，客户端拿不到稳定的 `err`。
    "common.internal_error": (500, INTERNAL_MESSAGE),
    # 服务端配置无效（契约 §3.2 :232，500）：配置缺失/非法时不能安全执行请求。文案按契约
    # 只说明「暂不可用」，不回显配置值、环境变量或宿主路径；具体缺哪一项只进服务端日志。
    "config.invalid": (500, "服务配置不可用，请检查部署配置或联系管理员"),
    # 「这份配置本身危险、拒绝执行该动作」（差异台账 §3.4 第 22 条：备份 catalog/
    # 对象根不得与 PGDATA 同卷）。与 config.invalid 的区别：后者是服务自身配置坏了、
    # 任何请求都不能安全执行；本条只否定某一项具体动作。文案同样不回显宿主路径，
    # 具体是哪个目录只进服务端日志。
    "common.bad_config": (500, "备份目录配置不被接受，请检查部署配置或联系管理员"),
    # 认证与会话
    "auth.required": (401, "未登录或会话已过期，请重新登录"),
    "auth.bad_credentials": (401, "账号或口令错误"),
    "auth.account_disabled": (401, "账号已禁用，请联系管理员"),
    "auth.rate_limited": (401, "登录失败次数过多，请 15 分钟后再试"),
    "auth.forbidden": (403, "当前账号没有执行该操作的权限"),
    "auth.must_change_password": (403, "请先修改初始口令再继续操作"),
    "auth.old_password_mismatch": (400, "原口令不正确"),
    "auth.password_policy": (400, "口令不符合强度要求"),
    "auth.self_delete": (409, "不能删除当前登录的账号"),
    # 角色与权限
    "role.not_found": (404, "角色不存在"),
    "role.exists": (409, "角色 %s 已存在"),
    "role.limit_exceeded": (409, "自定义角色数量已达上限"),
    "role.builtin_locked": (403, "内置角色不可修改或删除"),
    "role.in_use": (409, "角色 %s 还有 %d 个账号在用，请先改角色"),
    "perm.role_builtin_locked": (403, "内置角色 %s 的权限不可修改"),
    # 契约 §3.2 `perm.action_locked` / `perm.reserved_action`：锁定/保留动作既不能由自定义
    # 角色持有，也不能被改写；两者都只由 super 侧的固定矩阵维护。
    "perm.action_locked": (403, "这些动作只由内置角色持有，不能自行授予"),
    "perm.reserved_action": (403, "保留权限动作不可配置：请改为调整账号的内置角色"),
    "perm.reserved_group": (403, "自定义角色不能授予「权限 / 用户与角色管理」"),
    # 用户
    "user.fields_required": (400, "账号和姓名都要填"),
    "user.exists": (409, "账号已存在"),
    "user.not_found": (404, "用户不存在"),
    "user.role_locked": (409, "内置角色账号不可禁用、改角色或删除"),
    "user.role_conflict": (409, "%s 角色已有账号 %s，一个角色只能有一个账号"),
    # 调度
    "schedule.version_conflict": (409, "调度配置已改变（当前 %s）"),
    # 契约 §9.4（`:999`）：到期排程触发前与手工 run 同一门禁，不满足即此码。
    # 内部专用：目前只有 `dfc/cli/scheduler.py` 的排程循环抛出（进程内日志与跳过判定），
    # 不经 HTTP handler，因此不得出现在响应体 `err`；若将来由接口暴露，须先按契约 §3.2 登记。
    "schedule.not_runnable": (409, "调度不可运行：流程尚无已发布的当前版本"),
    # 数据源
    "datasource.name_required": (400, "数据源名称不能为空"),
    "datasource.not_found": (404, "数据源不存在"),
    "datasource.unsupported_type": (400, "当前版本不支持该数据源类型"),
    # 依赖未安装驱动的保存/绑定（差异台账 §3.1 第 7 条）：`installed` 按真实安装态判定，
    # 登记表里有这一行不算已安装，因此绑定来源时是 422 而不是「保存成功、执行时再炸」。
    # 实现细化码（契约 §3.2 总表尚无此码），先登记，等设计方回填。
    "datasource.driver_missing": (422, "该类型数据源的驱动未安装或版本不匹配，请先安装驱动"),
    "datasource.table_not_found": (404, "表不存在"),
    "datasource.in_use": (409, "数据源仍被引用（当前 %s），请先解除引用"),
    "datasource.name_taken": (409, "数据源名字已存在"),
    "datasource.upstream_error": (500, "读取源表失败：%s"),
    # 模型
    "model.not_found": (404, "模型不存在"),
    "model.node_not_found": (404, "模型里没有这个节点"),
    "model.not_publishable": (409, "模型当前状态为%s，不能发布"),
    "model.version_conflict": (409, "模型已被 %s 修改（当前 %s，你基于 %s）"),
    "model.busy": (409, "模型仍有未完成操作，请先核对操作状态"),
    # 算子
    "operator.not_found": (404, "算子不存在：%s"),
    "operator.name_taken": (409, "算子 %s 已存在，换个名字或先删掉旧的"),
    "operator.test_failed": (422, "算子 %s 未通过 %s，请看第 %d 项"),
    "operator.test_stale": (409, "算子试算报告不匹配（当前 %s），请重新试算"),
    "operator.not_publishable": (409, "算子不能发布（当前 %s）"),
    "operator.not_offlineable": (409, "只有已发布的版本可以下线（当前 %s）"),
    "operator.in_use": (409, "算子 %s 已被 %d 个版本引用，只能下线"),
    "operator.forbidden": (403, "当前账号无权维护该算子"),
    "operator.version_conflict": (409, "算子基线版本已改变，请刷新"),
    # 输入解码能力（设计 §4.2 + 差异文档 §9.28.2）：仓库里没有 protobuf / MessagePack /
    # Avro 解码器，只有 JSON「数组 → 行」一条真实路径。算子或输入声明了这些编码时，
    # 按契约「不支持就拒绝」返回 422，**不**按文本 / 二进制猜测解析。能力矩阵在
    # `dfc/runtime/operators/capabilities.py`，抛点在 `dfc/services/operator/operator.py`
    # （算子试算，进试算子进程之前）。契约 §3.2 表尚未回填，先登记、等设计方合并。
    "operator.unsupported_input": (422, "算子输入声明的编码 %s 没有解码路径，本版本只支持 JSON"),
    # 流程
    "flow.not_found": (404, "流程不存在"),
    "flow.already_offline": (409, "流程已经是下线状态"),
    "flow.invalid_release": (409, "release 号 %s 无法解析"),
    "flow.release_not_found": (404, "release %s 不存在"),
    "flow.not_runnable": (409, "流程未发布，不能运行"),
    "flow.version_conflict": (409, "流程已被 %s 修改（当前 %s，你基于 %s）"),
    "flow.invalid_inputs": (400, "流程输入不合法：%s"),
    # 执行
    "execution.not_found": (404, "执行实例不存在"),
    "execution.backfill_unsupported": (409, "当前读取计划不支持所请求补数（当前 %s）"),
    "execution.step_not_found": (404, "该执行下没有这个 step"),
    "execution.not_stoppable": (409, "只有运行中的执行可以停止（当前 %s）"),
    "execution.not_retryable": (409, "当前执行无法安全重试（当前 %s）"),
    "execution.step_not_rerunnable": (409, "step %s 无法安全重算（当前 %s）"),
    "execution.chunk_not_found": (404, "该 step 下没有第 %s 块"),
    "execution.chunk_expired": (404, "第 %s 块已过保留期（%s），内容取不到"),
    "execution.chunk_encoding_unsupported": (409, "块编码版本不支持（%s），原块已保留"),
    # 节点
    "node.not_found": (404, "节点不存在"),
    "node.name_required": (400, "节点名不能为空"),
    # 登记必填项（契约 :1221）：缺什么就报什么，顺序由处理器保证。
    "node.ip_required": (400, "请填写目标机器的 IP 地址再提交"),
    "node.install_dir_required": (400, "请填写目标机器上的安装目录"),
    "node.username_required": (400, "请填写用于远程维护的账号名"),
    "node.password_required": (400, "请填写用于远程维护的口令"),
    "node.ssh_port_invalid": (400, "请填 1 到 65535 之间的端口号"),
    "node.install_dir_invalid": (400, "请填写目标机器上已存在的绝对目录"),
    "node.exists": (409, "该节点地址已登记"),
    # 契约 §3.2 `node.quota_range`：上限是「可信逻辑核心数」，CPU 未知时退到 8。
    "node.quota_range": (400, "配额 1 到逻辑核数，CPU 未知时 1 到 8"),
    "node.quota_conflict": (409, "节点配额已变化，请重新读取后提交"),
    "node.control_conflict": (409, "节点控制状态已变化或尚不能恢复，请读取维护回执"),
    # 契约 §3.2 `node.busy`：不只是在跑的 step——未排空、未释放 reservation、
    # unknown、维护操作、受保护引用都算（§9.13 `:1274`）。文案统一说「受保护活动或恢复材料」。
    "node.busy": (409, "节点仍有受保护活动或恢复材料，不能删除"),
    # 节点维护操作（契约 §9.13.1）
    "node.operation_not_found": (404, "该节点下没有这个维护操作"),
    "node.operation_conflict": (409, "同一操作或事件号的内容与已记录的不一致"),
    "node.operation_invalid": (400, "维护操作或进度事件字段非法"),
    # 节点列表冻结页（契约 §3.2 `:175`、§9.14 `:1279`）：不存在/到期/已淘汰/属于其他会话
    # 一律 404 同一码，不披露别人的快照；参数不符另走 400 `common.bad_param`。
    "node.snapshot_not_found": (404, "节点列表快照已失效，请重新订阅"),
    # 契约 §3.2 `:195`/`:196`：bootstrap 取的是「节点制品」（source_bundle，内含 NATS 与
    # 固定生命周期入口），不再有「节点源码包」这个说法；不受支持的组合按契约举 windows/arm64。
    "node.platform_unset": (409, "节点还没登记平台与架构，请补上再安装"),
    "node.platform_unsupported": (400, "该 os/arch 没有对应的 NATS 制品"),
    # 契约 §3.2 `:202` / §9.13 `:1341`：安装目标缺少或无法验证必需的操作系统/架构/固定入口
    # 能力时，节点保持「不可安装完成、不可就绪且不可调度」。执行器当前以内部错误对象承载该
    # 码（`dfc/services/node/executor.py` 的 `ExecutorError`），登记在这里是为了让它一旦上抛
    # 到 HTTP 层时仍有契约模板，不再出现「契约有、实现未登记」的缺口。
    "os.target_unverified": (409, "安装目标尚未验证，不能执行该操作"),
    # 内部专用（D-251：`/nodes/{id}/commands` 端点族已按设计移除，只剩服务层台账校验）：
    # 这组码只由 `dfc/services/node/command.py` 抛出，没有任何 handler 引用，不得出现在
    # 响应体 `err`。命令族台账表与既有行保留，端点不再挂路由。
    "node.command_conflict": (409, "同一编号已登记过别的内容，请复核后重提"),
    "node.command_not_found": (404, "该节点下没有这个命令"),
    "node.command_invalid": (400, "节点命令内容或影响程度不合法，请检查后重新提交"),
    # 节点文件上传（D-234）：目标机已有同名文件时不覆盖。是 409 而不是 400——请求本身
    # 合法，冲突来自目标机当前状态（原子 no-replace 落位失败），换文件名即可重试。
    "node.upload_exists": (409, "目标机上已有同名文件，本次上传不会覆盖"),
    # 文件输入（§9.2.1）
    "file_input.not_found": (404, "输入不存在或不可见"),
    "file_input.too_large": (413, "文件、请求或展开字节超限"),
    "file_input.unsupported_format": (415, "格式或压缩方式不支持"),
    "file_input.validation_failed": (422, "同步内容校验失败；异步失败为状态字段"),
    "file_input.in_use": (409, "文件输入仍被引用（当前 %s）"),
    "file_input.state_conflict": (409, "文件输入不能执行此操作（当前 %s）"),
    # 设置 / 告警 / 血缘 / 幂等
    "setting.block_too_large": (400, "数据与信封合计超过上限，请调小后再发"),
    # 契约 §9.16：PG 保留键缺失或值非法时**不得**静默回默认值/伪 0，读设置直接 409，
    # 该类别清理同时禁用并告警，等受控迁移或 S 显式修正后恢复。
    "setting.config_not_ready": (409, "保留配置尚未就绪，相关清理已暂停"),
    "setting.retention_below_min": (400, "保留天数不能低于该数据类别允许的最小值"),
    "setting.retention_shorten_confirm": (409, "缩短保留期会删除历史数据，需要二次确认"),
    "alert.not_found": (404, "告警不存在"),
    # 服务日志（契约 §9.17）：来源不存在按 404；游标/去重窗口过期与序列内容冲突都是
    # 当前状态冲突，按 409，调用方可从最新位置重读或按 `accepted_through` 复核。
    "log.source_not_found": (404, "日志来源不存在"),
    "log.cursor_expired": (409, "日志游标或去重窗口已过期"),
    "log.sequence_conflict": (409, "日志序列内容冲突"),
    "lineage.field_required": (400, "请给出要分析的字段或表"),
    "lineage.fields_required": (400, "字段与来源都要填"),
    "lineage.unknown_not_found": (404, "没有这个未知字段"),
    # 默认文案与 `dfc/services/idempotency.py` 的 `CONFLICT_MESSAGE` / `IN_PROGRESS_MESSAGE`
    # 逐字相同（D-148：这两处曾是「三套并存」的另外两套）。依赖方向是
    # idempotency → errors，所以这里只能照着抄一份；`tests/unit/test_errors.py` 有
    # 一致性断言防止再次跑偏。
    "idempotency.conflict": (409, "这次提交与上次内容不同，请核对后重提"),
    "idempotency.in_progress": (409, "上次提交还在处理，请稍后重提一次"),
    # 公共规则（契约 §9.9.1：revision 强 ETag、权限版本 CAS、请求上限、未就绪）
    "common.version_conflict": (409, "数据已被别人改过，请刷新后重试"),
    "common.request_too_large": (413, "请求体超过允许上限"),
    "common.not_ready": (503, "依赖尚未就绪，请稍后重试"),
    # 契约 §9.17.2：日志上报等高频端点限流时返回 429，`data=null`。
    "common.rate_limited": (429, "请求过于频繁，请稍后再试"),
    "permission.version_conflict": (409, "权限矩阵已被别人改过，请刷新后重试"),
    # 项目 / 业务空间（契约 §9.9.2、§9.9.3）
    "workspace.not_found": (404, "业务空间不存在"),
    "workspace.name_taken": (409, "空间名已被占用"),
    "workspace.version_conflict": (409, "空间已被别人改过，请刷新后重试"),
    # 契约 §3.2 `:179`：不只是跨空间转移 intent——受保护活动、恢复材料、pin 等都算。
    "workspace.busy": (409, "空间仍有受保护活动或恢复材料"),
    "workspace.not_active": (409, "空间已归档，不能新建、编辑、发布或触发执行"),
    "workspace.member_in_use": (409, "该成员仍有负责的资产或未完成的恢复动作"),
    # 空间方向与依赖引用（契约 §3.2 `workspace.direction_*` / `reference_in_use`）
    "workspace.direction_invalid": (400, "请选一种具体方向，不能用通用方向"),
    "workspace.direction_incompatible": (409, "空间里还有不兼容的资产或依赖，请先移出"),
    "workspace.direction_immutable": (409, "方向已定，只能改一次且须为具体方向"),
    "workspace.reference_in_use": (409, "引用仍在使用，请等活动构建结束后再撤销"),
    # 永久删除（契约 §9.9.3）：清空前拒绝（409）+ 查进度却没有墓碑（404）
    "workspace.not_empty": (409, "空间里还有成员、业务分类或资产，请先清空"),
    "workspace.deletion_not_found": (404, "该业务空间没有永久删除记录"),
    # 墓碑清理的备份链闸门（部署与运维 §6.1/§6.4：删除不得早于可恢复备份链到期）
    "workspace.purge_backup_generation_missing": (409, "还没有任何可用备份，暂时不能清理删除记录"),
    "workspace.purge_backup_generation_expired": (409, "最新备份已超出保留期，暂时不能清理删除记录"),
    "workspace.purge_backup_catalog_unavailable": (503, "备份目录暂时读不到，请稍后重试"),
    # 空间内单层业务分类：不存在按 404，跨空间按 400 `common.bad_param`
    "category.not_found": (404, "业务分类不存在"),
    "category.name_taken": (409, "该空间里已有同名业务分类"),
    "category.not_empty": (409, "分类里还有资产，请先移走或删除"),
    # 资产（契约 §9.9.2、§9.9.3）
    "asset.in_use": (409, "资产仍被引用或有未完成的恢复动作"),
    "asset.version_conflict": (409, "资产已被别人改过，请刷新后重试"),
    "asset.direction_mismatch": (409, "资产不能跨方向移动，请建立只读引用"),
    "transfer.invalid_mode": (400, "转移方式不合法"),
    "transfer.dependency_conflict": (409, "目标空间缺少依赖资产，无法完成转移"),
    "transfer.owner_ineligible": (409, "接收人不满足移交资格"),
    "transfer.plan_stale": (409, "转移计划已失效，请重新校验"),
    "transfer.name_taken": (409, "目标空间已有同名资产，超出自动改名上限"),
    # 契约 §3.2 `:205`：message 里带「当前 %s」——调用点必须把当前占用/效果填进去
    # （`dfc/services/auth/accounts.py` 的离职闭包判定），不填就会把 %s 原样发给客户。
    "user.offboarding_required": (409, "该用户还有未移交的资产（%s），请先办理移交"),
    "offboarding.plan_stale": (409, "离职计划已失效，请重新读取"),
    "offboarding.incomplete": (409, "离职计划不完整，仍有负责资产未安排接收人"),
    # 契约 §3.2 `:208`（§9.9.3 离职闭包）：只有「恢复责任无法移交」或「未知效果尚未
    # 持久隔离」才是阻断理由——**不因存在普通排队/运行中的执行而单独拒绝**。
    "offboarding.active_effects": (409, "还有未移交的责任或未隔离的效果，不能离职"),
    # 人工字典（契约 §9.10）
    "dictionary.cursor_invalid": (400, "游标不合法或已失效"),
    "dictionary.snapshot_stale": (409, "字典草稿已变化，请重新取快照"),
    "dictionary.version_conflict": (409, "字典草稿已被别人改过，请刷新后重试"),
    "dictionary.validation_failed": (422, "字典内容校验失败"),
    "dictionary.row_not_found": (404, "草稿里没有这一行"),
    "dictionary.row_conflict": (409, "唯一键冲突或行已被别人改过"),
    "dictionary.import_too_large": (413, "导入行数或字节超过上限"),
    "dictionary.export_too_large": (413, "导出内容超过上限，请改用 JSON 分页导出"),
    "dictionary.format_unsupported": (415, "请改选 JSON、CSV 或 XLSX 格式"),
    "dictionary.replace_confirm": (409, "整表替换会清空现有草稿行，需要二次确认"),
    # 资源目录（契约 §9.10）
    "resource.not_found": (404, "资源不存在"),
    "resource.name_taken": (409, "同一空间内资源名已存在"),
    "resource.in_use": (409, "这个资源还被别的版本引用着，请先解除引用再删除"),
    "resource.not_manual": (409, "该资源不是人工发起，不能编辑字典"),
    "resource.version_not_found": (404, "资源版本不存在"),
    "resource.version_conflict": (409, "资源配置已变化，请重新读取"),
    "resource.refresh_conflict": (409, "这个资源还有一次刷新没有结束，请等它完成再操作"),
    "resource.refresh_not_found": (404, "资源刷新不存在"),
    # 只读 SQL 的策略级拒绝也归到这个码（`dfc/services/resource/sql_guard.py`：UNION/
    # 子查询/函数黑名单/表列白名单，契约 §9.10.2 :1686）；形状与语法类仍走 400
    # `common.bad_param`，与既有集成断言（`test_resource_sql_stage.py`）一致。
    "resource.source_invalid": (422, "资源源配置未通过校验"),
    "resource.refresh_failed": (422, "资源刷新失败，请查看安全失败摘要"),
    # 执行期物化失败的三档（D-210，`dfc/runtime/resources/execution_inputs.py`）。
    # 契约 §3.2 表**尚未回填**这三条正式身份码（差异文档 §3.1 第 3/4 条就是这段假物化
    # 通道）；先登记、并在 `tests/unit/test_errors.py::EXTRA_REGISTERED_ERRS` 的表外豁免
    # 里注明「待设计回填」。回填后从两处一起删。「行缺失」复用既有
    # `resource.version_not_found`(404)，不另开码；卸载不可用是 503 而不是 500——服务
    # 重试有救，500 按契约 §3.3 禁止重试。
    "resource.materialize_forbidden": (403, "没有读取该资源版本的权限，无法准备输入"),
    "resource.materialize_corrupt": (500, "资源版本内容已损坏，无法准备输入（请重新发布该资源）"),
    "resource.offload_unavailable": (503, "本地 IO 卸载通道不可用，暂不能准备资源输入"),
    # 执行级资源更新（契约 §9.10.3、§11 :204-208）
    "resource_update.not_found": (404, "资源更新请求不存在"),
    # 契约 §3.2 无 `resource_update.step_not_found`，但请求内的 step 不存在是独立失败面
    # （`dfc/services/exec/resource_update.py` 按 404 返回，语义同 `execution.step_not_found`）。
    "resource_update.step_not_found": (404, "该资源更新请求下没有这个步骤，请刷新后重新选择"),
    # 同一输入身份对应不同内容摘要：这是持久事实冲突，不能静默覆盖已落库的输入清单。
    "transform_input.conflict": (409, "这个输入身份已经对应另一份内容，请刷新后重新提交"),
    "resource_update.state_conflict": (409, "当前不能受理资源更新（当前 %s）"),
    "resource_update.version_conflict": (409, "资源作用域已改变（当前 %s）"),
    # 契约 §3.2 :228：准备收据与冻结 task、目标材料/索引合同或当前候选绑定不匹配。
    # 与 `lease.fenced`（租约/epoch/attempt 已推进）分开：这里是「租约仍有效，但准备结果
    # 和本次冻结的目标对不上」，形状/缺项仍走 400 `common.bad_param`（契约 §9.10.3 :1693）。
    "resource_update.receipt_conflict": (409, "资源准备收据与冻结目标不匹配"),
    # 契约 §9.10.3 :1725-1730 与 §3.2 :239：逐冻结候选的准备授权（generation）是最小授权单位。
    # 授权不存在/已撤销/代次过期/准备者身份与授权绑定不符时，准备与收据都必须拒收——
    # 与 `lease.fenced` 分开：这里租约可能仍有效，被围栏的是「这一代准备授权」。
    "resource_update.preparation_fenced": (409, "资源准备授权已失效，请按原请求查询"),
    "resource_update.unsupported": (422, "所选步骤或变更不支持执行级资源更新"),
    "resource_update.incompatible": (422, "目标资源集不兼容，请按安全检查项修正"),
    # 模型 / 流程（契约 §9.11）
    "model.name_taken": (409, "模型名字已存在"),
    "model.invalid_graph": (400, "模型图结构不完整或不合法"),
    # 模型 I/O（structure/mapping）分层错误码，裁决第 88 条第 4 项：形状/映射错走 400
    # `common.bad_param`；下面三条只用于「声明合法但形态不支持」「值与声明不符」「超预算」。
    "model.io_unsupported": (422, "这一项 I/O 声明合法，但当前版本还不支持该形态"),
    "model.io_value_invalid": (422, "样例值与声明的类型或字段对不上"),
    "model.io_budget_exceeded": (413, "I/O 声明超过预算上限，请拆分嵌套或减少字段"),
    "model.version_not_found": (404, "模型版本不存在"),
    "model.restore_unavailable": (409, "该快照缺少可恢复的依赖，不能恢复"),
    "flow.restore_unavailable": (409, "该快照缺少可恢复的依赖或凭据已失效"),
    # 发布门禁（契约 §9.11）
    "publication.gate_not_ready": (409, "发布门禁尚未就绪"),
    "publication.not_found": (404, "发布操作不存在"),
    "publication.not_reconcilable": (409, "该发布操作当前状态无法对账"),
    # 外部结果交付（契约 §9.12）
    "delivery.not_found": (404, "交付记录不存在"),
    "delivery.preview_unavailable": (404, "该交付没有可用预览"),
    "delivery.reconciliation_required": (409, "unknown 结果需先完成对账"),
    # 节点身份与上报（契约 §9.13）
    # 无调用点：登记保留，全仓除本表外没有任何抛出点（契约正文也未出现该码）。
    "enrollment.role_not_allowed": (400, "申请的角色不在允许范围内"),
    # 内部专用：只有 `dfc/common/tls.py:272/274/278` 在启动期签发/校验节点证书时抛出
    # （节点标识为空、CSR 为空、有效期为空），进程启动即失败，不经 HTTP handler，
    # 因此不得出现在响应体 `err`；契约 §3.2 也未登记该码。
    "enrollment.invalid": (403, "注册凭据无效或已过期"),
    # 无调用点：登记保留，全仓除本表外没有任何抛出点（契约正文也未出现该码）。
    "enrollment.consumed": (409, "注册凭据已被使用"),
    "node.report_conflict": (409, "同一上报序号的内容与已收记录不一致"),
    "node.report_out_of_order": (409, "上报序号不递增"),
    # 任务事件重放（契约 §3.2 :221）：同一 lease 代次只认一份准备证明，
    # 再出现内容不同的证明就是「同一事件被用于不同载荷」，必须报冲突而不是悄悄替换。
    "task.event_conflict": (409, "任务事件已用于不同载荷"),
    "identity.invalid": (403, "节点身份凭据无效、已撤销或不在有效期"),
    "identity.version_conflict": (409, "节点身份状态已变化（当前 %s），请重新读取"),
    # 契约 §3.2 `identity.binding_exists` / `identity.replacement_invalid`（均 409）
    "identity.binding_exists": (409, "节点已绑定身份（%s），请先撤销并确认隔离"),
    "identity.replacement_invalid": (409, "身份替换条件不成立（当前 %s），请重新读取"),
    "lease.fenced": (409, "任务租约已推进到更新的 epoch"),
    # 全局总线（契约 §9.14）
    # 无调用点 + 契约正文未定义（§3.2 表与 §9.14 正文都没有这三个码）：登记保留，
    # 待与设计方确认是补进契约还是从本表删除；在删除前不允许在新代码里使用。
    "bus.invalid_window": (400, "时间窗口不合法"),
    "bus.window_unavailable": (422, "该窗口没有可用样本或超出保留期"),
    "bus.invalid_limit": (400, "分页或点数上限不合法"),
    "bus.query_budget_exceeded": (422, "查询超出预算，请缩小窗口或降低分辨率"),
    "bus.schema_unsupported": (422, "样本版本不受当前服务支持"),
    "bus.snapshot_stale": (409, "游标绑定的授权范围已变化，请重新查询"),
    # 设计 §8.2.6 定稿（61 项）：目录查询语法、注册表条目积压、产物回收未完成三条专用
    # 拒绝。此前只能落到泛化的 `common.internal_error`（500 + 同一句「服务端处理失败」），
    # 运维无法从响应或日志区分「查询语法错」「积压未处理」「回收未完成」。
    # 无调用点：登记保留——本仓库当前没有 `dfc/services/catalog`、`dfc/services/registry`
    # 模块，`dfc/services/resource` 也没有「产物回收」概念，因此除本表外没有任何抛出点；
    # 契约 §3.2 表与正文均未收录这三条（本批不改 docs），待设计方回填后接上真实抛点。
    "catalog.query.invalid": (400, "目录查询条件不合法，请检查筛选与排序表达式"),
    "registry.entry_backlog": (409, "注册表条目积压未处理，请先清理后再继续"),
    "resource.artifact_reclaim_pending": (503, "产物回收尚未完成，请稍后重试"),
    # 告警 / 设置版本冲突（契约 §9.15、§9.16）
    "alert.version_conflict": (409, "告警已被别人改过，请刷新后重试"),
    "setting.version_conflict": (409, "设置已被别人改过，请刷新后重试"),
}

class ApiError(Exception):
    """业务错误：携带已登记的 `err` 与可直接展示的 `message`。

    抛出后由 `ApiHandler.write_error` 渲染成契约 §2.2 的失败信封。
    未登记的 `err` 视为编程错误，立即抛出 `RuntimeError`，避免污染对外错误码集合。
    """

    def __init__(self, err: str, message: str | None = None, *, data: Any = None) -> None:
        spec = ERR_SPEC.get(err)
        if spec is None:
            raise RuntimeError(f"未登记的 err：{err}")
        self.err = err
        self.http_status = spec[0]
        self.message = message or spec[1]
        self.data = data
        super().__init__(f"{err}: {self.message}")


def _is_customer_label(name: str) -> bool:
    """`name` 是给客户看的中文标签，还是机器标识（字段名 / 请求头 / 协议名）。

    调用点有两种传法：`dfc/services/auth/accounts.py::_label()` 这类**给客户看的标签**
    （「工号」「颜色」），和 `If-Match` / `Idempotency-Key` /
    `expected_control_revision` 这类协议名与字段名。前者正是
    `docs/impl/handler-conventions.md` §5 要求的客户说法，可以进 message；后者露给客户既
    不能指导操作、又泄露协议细节，只能进日志。
    """
    return any("\u4e00" <= char <= "\u9fff" for char in name)


def bad_param(name: str, detail: str) -> ApiError:
    """`common.bad_param` 的构造快捷方式（契约 §3.2 的 message 模板）。

    签名保持 `(name, detail)` 不变（全仓 400+ 调用点不用改），但 `name` 不再无条件拼进客户
    message（D-147）：机器标识只进 `log.warning`，开发态另外放 `data.param` 便于定位；
    中文标签保留，因为那正是 §5 要的客户词。`detail` 本身就是面向客户的说明
    （「必须是整数」「最多 20 个字符」），原样接在文案后面。
    """
    log.warning("bad_param name=%r detail=%r", name, detail)
    if _is_customer_label(name):
        message = f"「{name}」{detail}，请按提示填写"
    else:
        message = f"{BAD_PARAM_MESSAGE}：{detail}"
    return ApiError("common.bad_param", message, data={"param": name} if config.DEBUG else None)


def http_status_of(err: str) -> int:
    spec = ERR_SPEC.get(err)
    if spec is None:
        raise RuntimeError(f"未登记的 err：{err}")
    return spec[0]
