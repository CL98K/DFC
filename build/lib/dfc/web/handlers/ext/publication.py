"""契约 §9.11：模型/算子管理、测试、发布与版本恢复的 HTTP 入口。

本模块只做三件事：解析路径/查询参数、开事务、把结果按契约信封写回。全部业务规则
（快照口径、phase 状态机、approval 绑定 state_revision、promote 双指针同事务、reconcile）
都在 `dfc.services.publication.gate` 里。

两个授权层次（契约 §9.9.1）：

* 单一动作端点直接在 `required_perms` 里声明 (组, 动作, intent)，由 `ApiHandler.prepare`
  统一挡；
* 「按资产类型判定」与「双权限」端点（`GET /publication-operations/{id}`、
  `POST /publication-operations/{id}/reconcile`、两个 rollback）在契约 §8 里写的是
  「MP-R 或 FP-R 按资产类型」「MP-W + M-W」，没有单一 (组, 动作)。这类端点用
  `auth_only_methods` 显式声明「只要求登录」，再由服务层按 operation/asset 的实际
  类型调 `perm.assert_can` 逐条判定（见 `gate.assert_publish_intent` / `assert_intent`）。
  同一方法**不得**同时出现在 `required_perms` 与 `auth_only_methods`（有单测守卫）。

所有 POST 都带 `Idempotency-Key`（契约 §5.3）：`POST /models/{id}/validate` 除外，它是
只读校验、无实体/版本/发布/停止/恢复 intent（契约 §8 第 396 行的豁免项）。
"""

from __future__ import annotations

from typing import Any

from dfc.common.errors import bad_param
from dfc.services import idempotency
from dfc.services.publication import gate
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

#: 契约 §9.11 的模型 / 流程动作，用 §9.9.1 的稳定 ID 声明。
MODEL_READ = ("model", "read")
MODEL_WRITE = ("model", "update")
MODEL_PUBLISH_WRITE = ("model", "publish")
FLOW_READ = ("flow", "read")
FLOW_WRITE = ("flow", "update")
FLOW_PUBLISH_WRITE = ("flow", "publish")
__all__ = ["ROUTES"]


def _if_match(handler: ApiHandler) -> str | None:
    raw = handler.request.headers.get("If-Match")
    return raw if isinstance(raw, str) and raw.strip() else None


async def _idempotent(
    handler: ApiHandler, canonical_path: str, action, replay_guard: Any = None
) -> None:
    """通用幂等外壳：提取键 → 剔除 body 键 → 事务内执行 action(conn)。"""
    body = handler.body_json()
    key = idempotency.extract_key(handler, body)
    payload = idempotency.strip_body_key(body)
    result = await idempotency.run(
        handler.db,
        user=handler.current_user,
        method=handler.request.method,
        canonical_path=canonical_path,
        key=key,
        request_body=payload,
        action=action,
        replay_guard=replay_guard,
    )
    handler.write_json(result.data, status=result.status, message=result.message)


def _operation_body(body: dict[str, Any], operation: dict) -> dict[str, Any]:
    """把 operation 身份补进 body：客户端没给 operation_id 时用服务端查到的。"""
    if not body.get("operation_id"):
        merged = dict(body)
        merged["operation_id"] = str(operation["id"])
        return merged
    return body


# --- model: 历史 / 差异 / 恢复 -------------------------------------------


class ModelHistoryHandler(ApiHandler):
    """`GET /models/{id}/history`——已冻结 build/published 快照的分页索引。"""

    required_perms = {"GET": MODEL_READ}

    async def get(self, model_id: str) -> None:
        data = await gate.list_history(
            self.db,
            self.current_user,
            "model",
            model_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(data)


class ModelHistoryDetailHandler(ApiHandler):
    """`GET /models/{id}/history/{snapshot_id}`——该快照的不可变完整内容。"""

    required_perms = {"GET": MODEL_READ}

    async def get(self, model_id: str, snapshot_id: str) -> None:
        self.write_json(
            await gate.get_history_detail(self.db, self.current_user, "model", model_id, snapshot_id)
        )


class ModelHistoryDiffHandler(ApiHandler):
    """`GET /models/{id}/history/{from}/diff/{to}`——两份已存快照的结构化差异。"""

    required_perms = {"GET": MODEL_READ}

    async def get(self, model_id: str, from_id: str, to_id: str) -> None:
        data = await gate.diff_history(
            self.db,
            self.current_user,
            "model",
            model_id,
            from_id,
            to_id,
            cursor=self.get_query_argument("cursor", None),
            limit=self.get_query_argument("limit", None),
        )
        self.write_json(data)


class ModelHistoryRestoreHandler(ApiHandler):
    """`POST /models/{id}/history/{snapshot_id}/restore`——快照复制成新草稿。"""

    required_perms = {"POST": MODEL_WRITE}

    async def post(self, model_id: str, snapshot_id: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            data = await gate.restore_model_snapshot(
                conn, self.current_user, model_id, snapshot_id, payload, ip=self.client_ip
            )
            return 201, data

        await _idempotent(
            self,
            f"/models/{model_id}/history/{snapshot_id}/restore",
            action,
            replay_guard=replay_guards.model_visible(self.db, self.current_user, model_id),
        )


class ModelValidateHandler(ApiHandler):
    """`POST /models/{id}/validate`——只读校验（无副作用、无需幂等键）。"""

    required_perms = {"POST": MODEL_WRITE}

    async def post(self, model_id: str) -> None:
        body = self.body_json()
        idempotency.strip_body_key(body)
        data = await gate.validate_model(self.db, self.current_user, model_id, body)
        self.write_json(data)


class ModelVersionHandler(ApiHandler):
    """`GET /models/{id}/versions/{version}`——版本详情 + 不可变快照。"""

    required_perms = {"GET": MODEL_READ}

    async def get(self, model_id: str, version: str) -> None:
        self.write_json(await gate.get_model_version(self.db, self.current_user, model_id, version))


class ModelVersionRestoreHandler(ApiHandler):
    """`POST /models/{id}/versions/{version}/restore`——版本快照复制成新草稿。"""

    required_perms = {"POST": MODEL_WRITE}

    async def post(self, model_id: str, version: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            data = await gate.restore_model_version(
                conn, self.current_user, model_id, version, payload, ip=self.client_ip
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/versions/{version}/restore",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_version_visible(self.db, self.current_user, model_id, version),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ModelVersionApproveHandler(ApiHandler):
    """`POST /models/{id}/versions/{version}/approve`——人工确认（申请人 ≠ 确认人）。"""

    required_perms = {"POST": MODEL_PUBLISH_WRITE}

    async def post(self, model_id: str, version: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        expected = gate.parse_expected_state_revision(payload, _if_match(self))

        async def action(conn):
            data = await gate.approve(
                conn,
                self.current_user,
                asset_kind="model",
                asset_id=model_id,
                version=version,
                body=payload,
                expected_state_revision=expected,
                ip=self.client_ip,
            )
            return 200, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/versions/{version}/approve",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_version_visible(self.db, self.current_user, model_id, version),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ModelVersionGrayscaleHandler(ApiHandler):
    """`POST /models/{id}/versions/{version}/grayscale`——灰度受理（202）。"""

    required_perms = {"POST": MODEL_PUBLISH_WRITE}

    async def post(self, model_id: str, version: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        expected = gate.parse_expected_state_revision(payload, _if_match(self))

        async def action(conn):
            return await gate.grayscale(
                conn,
                self.current_user,
                asset_kind="model",
                asset_id=model_id,
                version=version,
                body=payload,
                expected_state_revision=expected,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/versions/{version}/grayscale",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_version_visible(self.db, self.current_user, model_id, version),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ModelVersionPromoteHandler(ApiHandler):
    """`POST /models/{id}/versions/{version}/promote`——切线上指针（同事务双写）。"""

    required_perms = {"POST": MODEL_PUBLISH_WRITE}

    async def post(self, model_id: str, version: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        expected = gate.parse_expected_state_revision(payload, _if_match(self))

        async def action(conn):
            data = await gate.promote(
                conn,
                self.current_user,
                asset_kind="model",
                asset_id=model_id,
                version=version,
                body=payload,
                expected_state_revision=expected,
                ip=self.client_ip,
            )
            return 200, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/versions/{version}/promote",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_version_visible(self.db, self.current_user, model_id, version),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ModelVersionRollbackHandler(ApiHandler):
    """`POST /models/{id}/versions/{version}/rollback`：回滚到某个已发布版本。

    权限（§9.9.1）：这里只声明 `model.publish`（回滚等于让另一个版本生效，是发布动作）。
    契约同条要求「`model.publish` **且** `model.draft.write`」，一条三元组表达不了
    两动作的合取，第二半由 `dfc.services.model.publication` 的写入路径复核——
    handler 门只做「这条路由属于哪个动作族」的粗筛。
    """

    required_perms = {"POST": MODEL_PUBLISH_WRITE}

    async def post(self, model_id: str, version: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        if not payload.get("target_version"):
            payload = dict(payload)
            payload["target_version"] = version

        async def action(conn):
            data = await gate.rollback_model(
                conn, self.current_user, model_id, payload, ip=self.client_ip
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/models/{model_id}/versions/{version}/rollback",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.model_version_visible(self.db, self.current_user, model_id, version),
        )
        self.write_json(result.data, status=result.status, message=result.message)


# --- flow: 历史 / 差异 / 恢复 -------------------------------------------


class FlowHistoryHandler(ApiHandler):
    """`GET /flows/{id}/history`——已冻结 release 快照的分页索引。"""

    required_perms = {"GET": FLOW_READ}

    async def get(self, flow_id: str) -> None:
        data = await gate.list_history(
            self.db,
            self.current_user,
            "flow",
            flow_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(data)


class FlowHistoryDetailHandler(ApiHandler):
    """`GET /flows/{id}/history/{snapshot_id}`。"""

    required_perms = {"GET": FLOW_READ}

    async def get(self, flow_id: str, snapshot_id: str) -> None:
        self.write_json(
            await gate.get_history_detail(self.db, self.current_user, "flow", flow_id, snapshot_id)
        )


class FlowHistoryDiffHandler(ApiHandler):
    """`GET /flows/{id}/history/{from}/diff/{to}`。"""

    required_perms = {"GET": FLOW_READ}

    async def get(self, flow_id: str, from_id: str, to_id: str) -> None:
        data = await gate.diff_history(
            self.db,
            self.current_user,
            "flow",
            flow_id,
            from_id,
            to_id,
            cursor=self.get_query_argument("cursor", None),
            limit=self.get_query_argument("limit", None),
        )
        self.write_json(data)


class FlowHistoryRestoreHandler(ApiHandler):
    """`POST /flows/{id}/history/{snapshot_id}/restore`——快照复制成新草稿。"""

    required_perms = {"POST": FLOW_WRITE}

    async def post(self, flow_id: str, snapshot_id: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            data = await gate.restore_flow_snapshot(
                conn, self.current_user, flow_id, snapshot_id, payload, ip=self.client_ip
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/history/{snapshot_id}/restore",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


# --- flow: release 发布门禁 ---------------------------------------------


class _FlowGateHandler(ApiHandler):
    """flow release 门禁的共用外壳：先解析（必要时惰性创建）publication operation。"""

    required_perms = {"POST": FLOW_PUBLISH_WRITE}

    action_name = ""

    async def _operation(self, conn, flow_id: str, release: str, payload: dict) -> dict:
        row = await gate.ensure_flow_operation(conn, self.current_user, flow_id, release, write=True)
        merged = _operation_body(payload, row)
        return merged

    async def post(self, flow_id: str, release: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        expected = gate.parse_expected_state_revision(payload, _if_match(self))

        async def action(conn):
            merged = await self._operation(conn, flow_id, release, payload)
            return await self._dispatch(conn, flow_id, release, merged, expected)

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/releases/{release}/{self.action_name}",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        if self.action_name == "promote":
            # 血缘是发布的副产品：release 一旦生效就把这一版解析出来的字段来源落库，
            # 否则刚发布的版本在血缘页上是空的，要等下一次执行收尾才补得上。
            # 必须放在 idempotency.run 之后——回填要 db.fetch_one / db.transaction，
            # 门禁函数手里只有一个 conn；回填本身按 release 幂等，重放不会写重。
            await gate.backfill_flow_lineage(self.db, flow_id=flow_id, release=release)
        self.write_json(result.data, status=result.status, message=result.message)

    async def _dispatch(self, conn, flow_id: str, release: str, payload: dict, expected):
        raise NotImplementedError


class FlowReleaseApproveHandler(_FlowGateHandler):
    """`POST /flows/{id}/releases/{release}/approve`。"""

    action_name = "approve"

    async def _dispatch(self, conn, flow_id: str, release: str, payload: dict, expected):
        data = await gate.approve(
            conn,
            self.current_user,
            asset_kind="flow",
            asset_id=flow_id,
            version=release,
            body=payload,
            expected_state_revision=expected,
            ip=self.client_ip,
        )
        return 200, data


class FlowReleaseGrayscaleHandler(_FlowGateHandler):
    """`POST /flows/{id}/releases/{release}/grayscale`（202）。"""

    action_name = "grayscale"

    async def _dispatch(self, conn, flow_id: str, release: str, payload: dict, expected):
        return await gate.grayscale(
            conn,
            self.current_user,
            asset_kind="flow",
            asset_id=flow_id,
            version=release,
            body=payload,
            expected_state_revision=expected,
            ip=self.client_ip,
        )


class FlowReleasePromoteHandler(_FlowGateHandler):
    """`POST /flows/{id}/releases/{release}/promote`。"""

    action_name = "promote"

    async def _dispatch(self, conn, flow_id: str, release: str, payload: dict, expected):
        data = await gate.promote(
            conn,
            self.current_user,
            asset_kind="flow",
            asset_id=flow_id,
            version=release,
            body=payload,
            expected_state_revision=expected,
            ip=self.client_ip,
        )
        return 200, data


class FlowReleaseRollbackHandler(ApiHandler):
    """`POST /flows/{id}/releases/{release}/rollback`：回滚到某个已发布版本（201）。

    权限（§9.9.1）：只声明 `flow.publish`；契约要求的 `flow.draft.write` 由
    `dfc.services.flow.publication` 的写入路径复核（同 model rollback 的分层）。
    """

    required_perms = {"POST": FLOW_PUBLISH_WRITE}

    async def post(self, flow_id: str, release: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            row = await gate.ensure_flow_operation(
                conn, self.current_user, flow_id, release, write=True
            )
            merged = _operation_body(payload, row)
            data = await gate.rollback_flow(
                conn, self.current_user, flow_id, release, merged, ip=self.client_ip
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/releases/{release}/rollback",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


# --- publication operation 查询 / 对账 ----------------------------------


class PublicationOperationHandler(ApiHandler):
    """`GET /publication-operations/{operation_id}`——MP-R 或 FP-R 按资产类型。"""

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self, operation_id: str) -> None:
        self.write_json(await gate.get_operation(self.db, self.current_user, operation_id))


class PublicationReconcileHandler(ApiHandler):
    """`POST /publication-operations/{operation_id}/reconcile`（202）。"""

    required_perms = {}
    auth_only_methods = frozenset({"POST"})

    async def post(self, operation_id: str) -> None:
        body = self.body_json()
        payload = idempotency.strip_body_key(body)
        expected = gate.parse_expected_state_revision(payload, _if_match(self))

        async def action(conn):
            return await gate.reconcile(
                conn,
                self.current_user,
                operation_id,
                payload,
                expected_state_revision=expected,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/publication-operations/{operation_id}/reconcile",
            key=idempotency.extract_key(self, body),
            request_body=payload,
            action=action,
            replay_guard=replay_guards.publication_operation_visible(self.db, self.current_user, operation_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    # model 历史 / 差异 / 恢复
    (r"/api/v1/models/([^/]+)/history", ModelHistoryHandler),
    (r"/api/v1/models/([^/]+)/history/([^/]+)/diff/([^/]+)", ModelHistoryDiffHandler),
    (r"/api/v1/models/([^/]+)/history/([^/]+)/restore", ModelHistoryRestoreHandler),
    (r"/api/v1/models/([^/]+)/history/([^/]+)", ModelHistoryDetailHandler),
    # model 校验 / 版本 / 发布门禁
    (r"/api/v1/models/([^/]+)/validate", ModelValidateHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)/restore", ModelVersionRestoreHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)/approve", ModelVersionApproveHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)/grayscale", ModelVersionGrayscaleHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)/promote", ModelVersionPromoteHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)/rollback", ModelVersionRollbackHandler),
    (r"/api/v1/models/([^/]+)/versions/([^/]+)", ModelVersionHandler),
    # flow 历史 / 差异 / 恢复
    (r"/api/v1/flows/([^/]+)/history", FlowHistoryHandler),
    (r"/api/v1/flows/([^/]+)/history/([^/]+)/diff/([^/]+)", FlowHistoryDiffHandler),
    (r"/api/v1/flows/([^/]+)/history/([^/]+)/restore", FlowHistoryRestoreHandler),
    (r"/api/v1/flows/([^/]+)/history/([^/]+)", FlowHistoryDetailHandler),
    # flow release 门禁
    (r"/api/v1/flows/([^/]+)/releases/([^/]+)/approve", FlowReleaseApproveHandler),
    (r"/api/v1/flows/([^/]+)/releases/([^/]+)/grayscale", FlowReleaseGrayscaleHandler),
    (r"/api/v1/flows/([^/]+)/releases/([^/]+)/promote", FlowReleasePromoteHandler),
    (r"/api/v1/flows/([^/]+)/releases/([^/]+)/rollback", FlowReleaseRollbackHandler),
    # publication operation
    (r"/api/v1/publication-operations/([^/]+)/reconcile", PublicationReconcileHandler),
    (r"/api/v1/publication-operations/([^/]+)", PublicationOperationHandler),
]