"""A1：错误码表必须与契约 §3.2 完全一致（唯一事实来源）。

`ERR_SPEC` 是「对外错误码封闭集合」的登记处：少一条 → 该资源错误无法抛出；
多一条 → 客户端会收到未定义的 `err`。因此这里逐条比对，不做子集断言。
"""

from __future__ import annotations

import json

import pytest

from dfc.common.errors import (
    ERR_SPEC,
    INTERNAL_ERR,
    INTERNAL_MESSAGE,
    ApiError,
    bad_param,
    http_status_of,
)
from dfc.web.handlers.base import ApiHandler, ApiNotFoundHandler

#: 契约 §3.2 完整错误码表（`docs/design/接口契约.md:105-232`）+ 各端点专用错误
CONTRACT_ERRS = {
    # 通用
    "common.bad_json",
    "common.bad_param",
    "common.unsupported_media_type",
    # 框架层三条（契约 §3.2:133-135）：路由级 404/405 与请求体超限也必须带登记过的 `err`。
    "common.route_not_found",
    "common.method_not_allowed",
    "common.request_too_large",
    "common.precondition_required",
    # 服务端配置无效（契约 §3.2:232，500）：配置缺失/非法时不安全执行请求，文案不暴露配置值。
    "config.invalid",
    # 认证
    "auth.required",
    "auth.bad_credentials",
    "auth.account_disabled",
    "auth.rate_limited",
    "auth.forbidden",
    "auth.must_change_password",
    "auth.old_password_mismatch",
    "auth.password_policy",
    "auth.self_delete",
    # 角色 / 权限
    "perm.role_builtin_locked",
    "perm.action_locked",  # 契约 §3.2:113：给自定义角色授予锁定动作
    "perm.reserved_action",  # 契约 §3.2:226：赋予或改写保留/锁定动作
    "perm.reserved_group",
    "role.exists",
    "role.limit_exceeded",
    "role.builtin_locked",
    "role.in_use",
    "role.not_found",
    # 用户
    "user.fields_required",
    "user.exists",
    "user.not_found",
    "user.role_locked",
    "user.role_conflict",
    # 调度
    "schedule.version_conflict",
    "schedule.not_runnable",
    # 数据源
    "datasource.name_required",
    "datasource.not_found",
    "datasource.unsupported_type",
    "datasource.table_not_found",
    "datasource.in_use",
    "datasource.name_taken",
    "datasource.upstream_error",
    # 模型
    "model.not_found",
    "model.node_not_found",
    "model.not_publishable",
    "model.version_conflict",
    # 逻辑删除阻断（契约 §3.2:152，task-41 新增）：有未结束或结果未知的构建/发布操作
    "model.busy",
    # 算子
    "operator.forbidden",
    "operator.in_use",
    "operator.name_taken",
    "operator.not_found",
    "operator.not_offlineable",
    "operator.not_publishable",
    "operator.test_failed",
    "operator.test_stale",
    "operator.version_conflict",
    # 流程
    "flow.not_found",
    "flow.already_offline",
    "flow.invalid_release",
    "flow.release_not_found",
    "flow.not_runnable",
    "flow.version_conflict",
    "flow.invalid_inputs",
    # 执行
    "execution.not_found",
    "execution.backfill_unsupported",
    "execution.step_not_found",
    "execution.not_stoppable",
    "execution.not_retryable",
    "execution.step_not_rerunnable",
    "execution.chunk_not_found",
    "execution.chunk_expired",
    "execution.chunk_encoding_unsupported",
    # 节点
    "node.not_found",
    "node.name_required",
    # 登记必填项（契约 :1221）
    "node.ip_required",
    "node.install_dir_required",
    "node.username_required",
    "node.password_required",
    "node.ssh_port_invalid",
    "node.install_dir_invalid",
    "node.exists",
    "node.quota_range",
    "node.quota_conflict",
    "node.control_conflict",
    "node.busy",
    # 节点维护操作（契约 §9.13.1）
    "node.operation_conflict",
    "node.operation_not_found",
    "node.operation_invalid",
    # 节点平台（按 OS/架构取 NATS 制品，见部署与运维 §1.2）
    "node.platform_unset",
    "node.platform_unsupported",
    # 节点文件上传（D-234）：目标机已有同名文件、本次不覆盖
    "node.upload_exists",
    # 节点列表冻结页快照（契约 §3.2 `:175`、§9.14 `:1279`）：不存在/到期/属于他人会话一律 404
    "node.snapshot_not_found",
    # 安装目标能力不可验证（契约 §3.2 `:202`、§9.13 `:1341`）：D-243 起实现侧也登记该码
    "os.target_unverified",
    # 文件输入（§9.2.1）
    "file_input.not_found",
    "file_input.too_large",
    "file_input.unsupported_format",
    "file_input.validation_failed",
    "file_input.in_use",
    "file_input.state_conflict",
    # 其他
    "setting.block_too_large",
    # 保留期（架构 §10.6：硬下限 400 / 缩短二次确认 409）
    "setting.retention_below_min",
    "setting.retention_shorten_confirm",
    # 契约 §9.16：PG 保留键缺失/非法 → 409，不得静默回默认值
    "setting.config_not_ready",
    "alert.not_found",
    "lineage.field_required",
    "lineage.fields_required",
    "lineage.unknown_not_found",
    "idempotency.conflict",
    "idempotency.in_progress",
    # 公共规则（契约 §9.9.1）
    "common.version_conflict",
    "common.not_ready",
    "permission.version_conflict",
    # 项目 / 业务空间（契约 §9.9.2、§9.9.3）
    "workspace.not_found",
    "workspace.name_taken",
    "workspace.version_conflict",
    "workspace.busy",
    "workspace.not_active",
    "workspace.member_in_use",
    # 空间方向与依赖引用（契约 §3.2:227-230、§9.9.2 分类与撤销引用）
    "workspace.direction_invalid",
    "workspace.direction_incompatible",
    "workspace.direction_immutable",
    "workspace.reference_in_use",
    "workspace.not_empty",
    "workspace.deletion_not_found",
    # 空间内目录（契约 §9.9.2）
    # 资产与转移（契约 §9.9.2、§9.9.3）
    "asset.in_use",
    "asset.version_conflict",
    # 跨方向/跨空间移动资产（契约 §3.2:231、§9.9.2 POST /assets/move）
    "asset.direction_mismatch",
    "transfer.invalid_mode",
    "transfer.dependency_conflict",
    "transfer.owner_ineligible",
    "transfer.plan_stale",
    "transfer.name_taken",
    "user.offboarding_required",
    "offboarding.plan_stale",
    "offboarding.incomplete",
    "offboarding.active_effects",
    # 人工字典（契约 §9.10）
    "dictionary.cursor_invalid",
    "dictionary.snapshot_stale",
    "dictionary.version_conflict",
    "dictionary.validation_failed",
    "dictionary.row_not_found",
    "dictionary.row_conflict",
    "dictionary.import_too_large",
    "dictionary.replace_confirm",
    "dictionary.export_too_large",
    "dictionary.format_unsupported",
    # 资源目录（契约 §9.10）
    "resource.not_found",
    "resource.name_taken",
    "resource.in_use",
    "resource.not_manual",
    "resource.version_not_found",
    "resource.version_conflict",
    "resource.refresh_conflict",
    "resource.refresh_not_found",
    "resource.source_invalid",
    "resource.refresh_failed",
    # 任务事件（契约 §3.2 :221，409：同一 lease 代次只认一份准备证明）
    "task.event_conflict",
    # 执行级资源更新（契约 §9.10.3、§11 :204-208）
    "resource_update.not_found",
    "resource_update.state_conflict",
    "resource_update.version_conflict",
    "resource_update.receipt_conflict",  # 契约 :228
    "resource_update.unsupported",
    "resource_update.incompatible",
    # 模型 / 流程（契约 §9.11）
    "model.name_taken",
    "model.invalid_graph",
    "model.version_not_found",
    "model.restore_unavailable",
    "flow.restore_unavailable",
    # 发布门禁（契约 §9.11）
    "publication.gate_not_ready",
    "publication.not_found",
    "publication.not_reconcilable",
    # 外部结果交付（契约 §9.12）
    "delivery.not_found",
    "delivery.preview_unavailable",
    "delivery.reconciliation_required",
    # 节点身份与上报（契约 §9.13）
    "enrollment.role_not_allowed",
    "enrollment.invalid",
    "enrollment.consumed",
    "node.report_conflict",
    "node.report_out_of_order",
    "identity.invalid",
    "identity.version_conflict",
    # 身份绑定的替换与冲突（契约 §3.2:199-200；§9.13 绑定/轮换端点）
    "identity.binding_exists",
    "identity.replacement_invalid",
    "lease.fenced",
    # 全局总线（契约 §9.14）
    "bus.invalid_window",
    "bus.window_unavailable",
    "bus.invalid_limit",
    "bus.query_budget_exceeded",
    "bus.schema_unsupported",
    "bus.snapshot_stale",
    # 告警 / 设置版本冲突（契约 §9.15、§9.16）
    "alert.version_conflict",
    "setting.version_conflict",
    # 业务分类 CRUD（契约 §3.2:151-152、§9.9.2 分类接口行）
    "category.not_found",
    "category.name_taken",
    "category.not_empty",
    # 自定义角色不能授予「权限 / 用户与角色管理」（契约 §3.2:114）
    "perm.reserved_group",
}

#: 已登记但契约 §3.2 表里还没有单独一行的码。分两类，都要能从契约正文找到依据：
#: - `common.route_not_found`(404)、`common.method_not_allowed`(405)：契约 §3.2 要求
#:   任何失败响应都带登记过的 `err`，而路由级 404/405 原先只回 message。按 §11
#:   「加 `err` 属非破坏性变更，直接上」落地；
#: - `common.internal_error`(500)：`dfc/web/handlers/base.py::write_error` 的 5xx 分支
#:   本来就会发出它（D-150 之前没登记，本文件还把「未登记」写成了断言）。服务端兜底码
#:   同属 §3.2「任何失败响应都带登记过的 `err`」，登记后 5xx 的 `err` 才在封闭集合内；
#: - `resource_update.step_not_found`(404)、`transform_input.conflict`(409)：D-197 落地时
#:   这两码已在用却未登记（`dfc/services/exec/resource_update.py` 抛出即 RuntimeError→500），
#:   先登记并把语义写进 `ERR_SPEC` 注释，等设计方决定是否回填 §3.2 表。
#:
#: `common.route_not_found` / `common.method_not_allowed` / `common.request_too_large` 与
#: `workspace.not_empty` / `workspace.deletion_not_found` 现已在 §3.2 表中（:.133-.135、.179-.180），
#: 因此归 `CONTRACT_ERRS`，不再列为表外码。
EXTRA_REGISTERED_ERRS = {
    "common.internal_error",
    "resource_update.step_not_found",
    "transform_input.conflict",
    # 资源更新两阶段准备（设计 §9.49「资源更新按准备令牌两阶段提交」）：同一身份的
    # 准备令牌被撤销后，旧令牌再推进版本必须 409 而不是静默覆盖，实现细化码已在
    # `dfc/services/exec/resource_update.py` 使用，先登记、等设计方回填 §3.2 表。
    "resource_update.preparation_fenced",
    # 命令 API（契约 :1724 只点名 `node.command_conflict`；`node.command_not_found`
    # / `node.command_invalid` 是实现细化码，已被 dfc/services/node/command.py 与
    # dfc/web/handlers/ext/node_command.py 使用，先登记、等设计方回填 §3.2 表）。
    "node.command_conflict",
    "node.command_not_found",
    "node.command_invalid",
    # 服务日志/组件状态（契约 §9.17.2，:1946-1952）：429 与 log.* 只在 §9.17 行内出现，
    # §3.2 总表尚未回填，先登记并等设计方合并。
    "common.rate_limited",
    "log.cursor_expired",
    "log.source_not_found",
    "log.sequence_conflict",
    # 输入解码（差异文档 §9.28.2）：本版本只有 JSON 解码器，算子/输入声明 protobuf 等
    # 编码一律 422；实现细化码，契约 §3.2 表待回填。
    "operator.unsupported_input",
    # 墓碑清理的备份链闸门（设计 部署与运维 §6.1/§6.4、契约「空间删除终态」）：
    # 「删除不得早于可恢复备份链到期」的拒绝点需要闭集错误码，由
    # `dfc/services/workspace/purge.py::catalog_gate` 返回，契约 §3.2 表待回填。
    "workspace.purge_backup_generation_missing",
    "workspace.purge_backup_generation_expired",
    "workspace.purge_backup_catalog_unavailable",
    # 驱动安装态（差异台账 §3.1 第 7 条）：`installed` 按真实安装态（模块/版本/扩展）判定，
    # 资源来源绑定到「登记表有行但驱动没装」的数据源时 422 且不落库，由
    # `dfc/runtime/connectors/driver_probe.py::require_installed` 抛出；契约 §3.2 表待回填。
    "datasource.driver_missing",
    # 执行期物化失败的三档（D-210，`dfc/runtime/resources/execution_inputs.py`）：
    # 「行缺失」复用既有 `resource.version_not_found`(404)，下面三条是实现细化码
    # （越权 403 / 载荷损坏 500 / 卸载不可用 503），契约 §3.2 表待设计方回填——差异
    # 台账 §3.1 第 3、4 条正是这段假物化通道，回填后从这里与 `ERR_SPEC` 一起删。
    "resource.materialize_forbidden",
    "resource.materialize_corrupt",
    "resource.offload_unavailable",
    # 备份卷隔离（差异台账 §3.4 第 22 条、设计 部署与运维 §6.1）：catalog/对象根与
    # PGDATA 同卷时拒绝执行，由 `dfc/services/system/backup_paths.py` 抛出；契约 §3.2
    # 表只列了端点级错误，这条是实现细化码，待设计方回填。
    "common.bad_config",
    # 模型 I/O（裁决第 88 条第 4 项）：`dfc/runtime/io_adapter.py:57-68` 的对外码矩阵
    # 早已用这三个常量（PUBLIC_UNSUPPORTED/PUBLIC_VALUE_INVALID/PUBLIC_BUDGET），
    # 契约 §4.2.1 的码表尚未回填，按「实现细化码先登记、等设计回填」的既有做法记在这里。
    "model.io_unsupported",
    "model.io_value_invalid",
    "model.io_budget_exceeded",
    # 设计 §8.2.6（61 项定稿）：目录查询语法、注册表条目积压、产物回收未完成三条专用拒绝。
    # 本批已登记进 `ERR_SPEC`，但仓库内暂无抛点（没有 catalog/registry 服务、resource
    # 也无产物回收概念），契约 §3.2 表也还没回填（本批不改 docs），先照既有「实现细化码
    # 先登记、等设计回填」的做法记在这里；设计方回填 §3.2 后从本集合删除。
    "catalog.query.invalid",
    "registry.entry_backlog",
    "resource.artifact_reclaim_pending",
}

#: 契约 §2.2 的 HTTP 状态码封闭集合（429 由 §9.17.2 的 common.rate_limited 引入）
ALLOWED_STATUS = {400, 401, 403, 404, 405, 409, 413, 415, 422, 428, 429, 500, 503}


def test_err_spec_matches_contract_exactly() -> None:
    registered = set(ERR_SPEC)
    assert registered - CONTRACT_ERRS - EXTRA_REGISTERED_ERRS == set(), "登记了契约里不存在的错误码"
    assert CONTRACT_ERRS - registered == set(), "契约里的错误码没有登记"


def test_err_spec_status_and_message_are_sane() -> None:
    for err, (status, message) in ERR_SPEC.items():
        assert status in ALLOWED_STATUS, f"{err} 的状态码 {status} 不在封闭集合内"
        assert isinstance(message, str) and message.strip(), f"{err} 缺少对外 message"
        # 对外 message 不得泄露实现细节
        for leak in ("Traceback", "psycopg", "sqlalchemy", "C:\\", "/home/"):
            assert leak not in message, f"{err} 的 message 泄露实现细节：{message}"


def test_auth_required_is_registered() -> None:
    """契约 :111 规定无 token / 会话过期的错误码是 `auth.required`（不是 401 裸码）。"""
    assert ERR_SPEC["auth.required"][0] == 401
    assert http_status_of("auth.required") == 401


def test_unknown_err_is_rejected_loudly() -> None:
    with pytest.raises(RuntimeError):
        ApiError("auth.does_not_exist")


# ----------------------------------------------------------------------
# D-197：在用却未登记的码（抛出即 RuntimeError → 500）+ 契约 §3.2 漏登记的码
# ----------------------------------------------------------------------

#: 曾经在用、`ERR_SPEC` 里却没有 → `ApiError(...)` 直接 `raise RuntimeError`，对外变成 500。
#: 三处调用点：`dfc/services/exec/resource_update.py`（step 不存在 / 输入摘要冲突）、
#: `dfc/common/tls.py`（启用 TLS 却缺证书材料）。
D197_IN_USE_ERRS = {
    "resource_update.step_not_found": 404,
    "transform_input.conflict": 409,
    "config.invalid": 500,  # 契约 §3.2:232：服务端配置无效且无法安全执行请求
}

#: 契约 §3.2 有、实现曾漏登记的 9 个码（`:113`、`:199-200`、`:226-231`）。
D197_CONTRACT_ERRS = {
    "perm.action_locked": 403,
    "perm.reserved_action": 403,
    "identity.binding_exists": 409,
    "identity.replacement_invalid": 409,
    "workspace.direction_invalid": 400,
    "workspace.direction_incompatible": 409,
    "workspace.direction_immutable": 409,
    "workspace.reference_in_use": 409,
    "asset.direction_mismatch": 409,
}


@pytest.mark.parametrize(("err", "status"), sorted(D197_IN_USE_ERRS.items()))
def test_in_use_errs_are_registered_and_constructible(err: str, status: int) -> None:
    """在用码必须可构造：未登记时 `ApiError(...)` 抛 RuntimeError，线上表现为 500（D-197）。"""
    exc = ApiError(err)  # 未登记会在这里就抛 RuntimeError
    assert exc.http_status == status
    assert http_status_of(err) == status
    assert exc.message.strip()
    assert "Traceback" not in exc.message


@pytest.mark.parametrize(("err", "status"), sorted(D197_CONTRACT_ERRS.items()))
def test_contract_s32_errs_are_registered(err: str, status: int) -> None:
    """契约 §3.2 的 9 个码必须登记，且 HTTP 状态与契约逐条一致（D-197 B 组）。"""
    assert err in ERR_SPEC, f"{err} 未登记"
    assert ERR_SPEC[err][0] == status
    assert http_status_of(err) == status
    ApiError(err)


def test_api_error_exposes_contract_fields() -> None:
    exc = ApiError("auth.bad_credentials", "账号或口令错误")
    assert exc.err == "auth.bad_credentials"
    assert exc.http_status == 401
    assert exc.message == "账号或口令错误"
    assert exc.data is None
    assert tuple(ApiError.__init__.__annotations__)  # 保留注解，避免被优化掉


def test_bad_param_keeps_machine_names_out_of_message() -> None:
    """`bad_param` 的客户 message 不带字段名 / 请求头 / 协议名（D-147，§5）。

    调用点会传 `If-Match`、`Idempotency-Key`、`expected_control_revision` 这类机器标识，
    露给客户既不能指导操作又泄露协议细节；`detail`（「必须是整数」这类客户话术）必须保留。
    中文标签（`工号`）是 §5 要的客户词，可以留。
    """
    exc = bad_param("page", "必须是整数")
    assert exc.err == "common.bad_param"
    assert exc.http_status == 400
    assert "必须是整数" in exc.message
    assert "page" not in exc.message

    for name in ("If-Match", "Idempotency-Key", "expected_control_revision"):
        text = bad_param(name, "这个值不符合要求").message
        assert name not in text, text
        assert "Traceback" not in text
    # 客户文案不许带 HTTP 状态码与错误码标识符
    assert "400" not in exc.message
    assert "common.bad_param" not in exc.message

    # 中文标签是客户词，保留
    label = bad_param("工号", "最多 8 个字符")
    assert "工号" in label.message
    assert "最多 8 个字符" in label.message

    # 机器标识只留在开发态调试字段里（`config.DEBUG` 关闭时不出现在响应 data 中）
    from dfc import config

    if not config.DEBUG:
        assert exc.data is None
    else:  # pragma: no cover - 仅开发态
        assert exc.data == {"param": "page"}


def test_idempotency_messages_single_source_of_truth() -> None:
    """`ERR_SPEC` 的幂等默认文案与 `dfc/services/idempotency.py` 的常量逐字一致（D-148）。

    依赖方向是 idempotency → errors，所以错误表里只能抄一份；这条断言防两处再次跑偏
    （曾经是契约两套 + 实现一套的「三套并存」）。
    """
    from dfc.services import idempotency as idem

    assert ERR_SPEC["idempotency.conflict"][1] == idem.CONFLICT_MESSAGE
    assert ERR_SPEC["idempotency.in_progress"][1] == idem.IN_PROGRESS_MESSAGE
    for text in (idem.CONFLICT_MESSAGE, idem.IN_PROGRESS_MESSAGE):
        for forbidden in ("Idempotency-Key", "idempotency_key", "idempotency.conflict", "409"):
            assert forbidden not in text, text


def test_internal_error_is_registered_and_generic() -> None:
    """服务端兜底码已正式登记（D-150），文案仍必须对客户通用、不含实现细节。"""
    assert ERR_SPEC[INTERNAL_ERR] == (500, INTERNAL_MESSAGE)
    assert http_status_of(INTERNAL_ERR) == 500
    assert INTERNAL_MESSAGE == "服务端处理失败，请稍后重试或联系管理员"
    assert ApiError(INTERNAL_ERR).message == INTERNAL_MESSAGE
    for leak in ("Traceback", "psycopg", "sqlalchemy", "C:\\\\", "/home/"):
        assert leak not in INTERNAL_MESSAGE


# ----------------------------------------------------------------------
# 信封形状：框架层失败（404 / 405 / 413）也要带登记过的 `err`（契约 §2.2、§3.2、§10）
# ----------------------------------------------------------------------


class _FakeRequest:
    """`write_error` / `body_json` 只用到这几个属性，不必启动 HTTP 栈。"""

    def __init__(self, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.method = "POST"
        self.path = "/api/v1/flows/fl_x/release"
        self.body = body
        self.headers = headers if headers is not None else {"Content-Type": "application/json"}


class _RecordingHandler:
    """只实现 `RequestHandler` 里被 `write_error` 用到的写出口。"""

    def __init__(self, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.request = _FakeRequest(body, headers)
        self.trace_id = "trace-unit-1"
        self.status: int | None = None
        self.headers: dict[str, str] = {}
        self.payload: dict | None = None

    def set_status(self, status: int) -> None:
        self.status = status

    def set_header(self, name: str, value: str) -> None:
        self.headers[name] = value

    def finish(self, body: str) -> None:
        self.payload = json.loads(body)


def _write_error(status: int) -> dict:
    handler = _RecordingHandler()
    ApiHandler.write_error(handler, status)  # 未绑定方法：不构造真实 RequestHandler
    assert handler.payload is not None, "write_error 必须回一个 JSON 信封"
    return handler.payload


@pytest.mark.parametrize(
    ("status", "expected_err"),
    [
        (404, "common.route_not_found"),
        (405, "common.method_not_allowed"),
        (413, "common.request_too_large"),
    ],
)
def test_framework_failures_carry_registered_err(status: int, expected_err: str) -> None:
    body = _write_error(status)
    assert body["code"] == status
    assert body["err"] == expected_err
    assert ERR_SPEC[expected_err][0] == status, "err 的登记状态必须与信封 code 一致"
    assert body["message"] == ERR_SPEC[expected_err][1]
    assert body["data"] is None
    assert body["trace_id"]
    # §5：客户文案不出现 HTTP 码/错误码/协议名
    assert str(status) not in body["message"]
    assert expected_err not in body["message"]
    assert "HTTP" not in body["message"]


def test_unknown_api_path_returns_full_envelope_with_err() -> None:
    """`/api/v1/*` 兜底 404 与 `write_error` 同形，不再只回 message。"""
    handler = _RecordingHandler()
    ApiNotFoundHandler._not_found(handler)
    body = handler.payload
    assert handler.status == 404
    assert body is not None
    assert set(body) == {"code", "message", "data", "err", "trace_id"}
    assert body["code"] == 404
    assert body["err"] == "common.route_not_found"
    assert body["message"] == ERR_SPEC["common.route_not_found"][1]
    assert body["data"] is None


def test_precondition_required_default_message_is_neutral() -> None:
    """428 不只用于调度：默认文案不得预设「调度」语境（`scope.py` 等处共用）。"""
    status, message = ERR_SPEC["common.precondition_required"]
    assert status == 428
    assert message == "这个操作需要带上当前版本号，请先刷新页面再试"
    for leak in ("调度", "If-Match", "ETag", "revision", "428"):
        assert leak not in message, f"428 默认文案泄露场景/协议名：{message}"


# ----------------------------------------------------------------------
# 请求体错误：解析器原文只进日志（契约 §3.3、§10）
# ----------------------------------------------------------------------


def _body_error(raw: bytes, headers: dict[str, str] | None = None) -> ApiError:
    handler = _RecordingHandler(raw, headers)
    with pytest.raises(ApiError) as excinfo:
        ApiHandler.body_json(handler)
    return excinfo.value


def test_bad_json_does_not_echo_parser_or_field_names() -> None:
    # 重复键：jsonx 的原文是「JSON 对象出现重复键：idempotency_key」，会漏字段名
    dup = _body_error(b'{"idempotency_key":"a","idempotency_key":"b"}')
    assert dup.err == "common.bad_json" and dup.http_status == 400
    assert dup.message == "提交的内容格式不对，请检查后重新提交"
    for leak in ("JSON", "idempotency_key", "重复键", "line 1 column", "Expecting"):
        assert leak not in dup.message, f"请求体错误回显了内部原文：{dup.message}"

    # 语法错误：不得出现 JSONDecodeError 的原文
    syntax = _body_error(b'{"a":,}')
    assert syntax.err == "common.bad_json"
    assert syntax.message == "提交的内容格式不对，请检查后重新提交"


def test_non_object_body_is_bad_json_with_same_safe_message() -> None:
    exc = _body_error(b'["a","b"]')
    assert exc.err == "common.bad_json" and exc.http_status == 400
    assert exc.message == "提交的内容格式不对，请检查后重新提交"


def test_unsupported_media_type_message_has_no_protocol_name() -> None:
    exc = _body_error(b'{"a":1}', {"Content-Type": "text/plain; charset=UTF-8"})
    assert exc.err == "common.unsupported_media_type" and exc.http_status == 415
    for leak in ("application/json", "Content-Type", "text/plain"):
        assert leak not in exc.message, f"415 文案泄露协议名：{exc.message}"

