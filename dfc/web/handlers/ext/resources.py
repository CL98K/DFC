"""独立资源目录 + 人工字典的 HTTP 入口（接口契约 §9.10.2，共 18 个端点）。

分工：本文件只做「参数收集 + 权限声明 + 幂等包装 + 响应写出」，
**类型校验 / 唯一键 / keyset 分页 / 导入导出 / 发布全在**
`dfc.services.resource.dictionary`。

权限口径（契约 §9.9.1）
-----------------------
- 读端点 = `resource.read`（§9.9.1）。
- 写端点 = `resource.draft.write`；`draft/import` 用 `resource.import`、
  `publish` 用 `resource.publish_refresh`。
- 第二层「业务空间成员」与「归档空间拒写」由服务层
  `scope.assert_member_of_asset(db, user, "resource", rid, write=...)` 兜住；
  非成员的读一律 404 而不是 403（避免存在性泄露）。
- 幂等：契约标 `I` 的 POST/PUT/DELETE/PATCH 必须带 `Idempotency-Key`。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.resource import dictionary
from dfc.web.handlers import replay_guards
from dfc.services.auth import perm
from dfc.web.handlers.base import ApiHandler

#: 读端点用 `resource.read`；写端点用 `resource.draft.write`（导入/发布另有 `resource.import` / `resource.publish_refresh`）。
PERM_GROUP = "resource"
PERM_READ = "read"
PERM_WRITE = "update"
PERM_IMPORT = "import"
PERM_PUBLISH = "publish"

READ_PERM = ("resource", "read")
WRITE_PERM = ("resource", "update")


def _query_text(value: object) -> str | None:
    """查询参数归一：缺失/空白/空串 → None，其余原样（`"root"` 不会被吞）。"""
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None

def _multipart_part(handler: Any, field: str) -> bytes | None:
    """取 multipart/form-data 里某个字段的原始字节（文件或普通字段）。

    Tornado 只在 POST + `multipart/form-data` 时解析 `request.files`；普通文本字段
    落在 `request.body_arguments`，文件字段落在 `request.files`。两者都查一遍，
    缺失返回 None（由调用方决定报什么错）。
    """
    files = handler.request.files or {}
    entries = files.get(field) or []
    if entries:
        return entries[0].body
    arguments = handler.request.body_arguments or {}
    values = arguments.get(field) or []
    if values:
        return values[0]
    return None


def _multipart_text(handler: Any, field: str) -> str | None:
    """取 multipart 里的普通文本字段：缺失/空白 → None，非 UTF-8 → 400。

    上传建字典的 `workspace_id/category_id/name/remark` 是表单文本字段，
    Tornado 把它们放进 `body_arguments`（原始字节）；这里统一解码并去首尾空白，
    与 JSON 端点「字符串再校验」的口径一致。
    """
    raw = _multipart_part(handler, field)
    if raw is None:
        return None
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise ApiError(
            "common.bad_param", f"multipart 字段 {field} 必须是 UTF-8 文本"
        ) from None
    return text or None


def _multipart_options(handler: Any) -> dict[str, Any]:
    """解析 multipart 的 `options` 字段（JSON 文本，契约 §9.10.2）。"""
    raw = _multipart_part(handler, "options")
    if raw in (None, b""):
        raise ApiError(
            "common.bad_param",
            "文件导入缺少导入选项，请重新选择文件后再试",
        )
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ApiError("common.bad_param", "multipart 字段 options 必须是 UTF-8 编码的 JSON 对象") from None
    if not isinstance(parsed, dict):
        raise ApiError("common.bad_param", "multipart 字段 options 必须是 JSON 对象")
    return parsed


def _attachment_disposition(filename: str) -> str:
    """同时给 `filename`（ASCII 兜底）与 `filename*`（UTF-8），避免中文名乱码。"""
    from urllib.parse import quote

    ascii_name = filename.encode("ascii", "replace").decode("ascii").replace('"', "_")
    return (
        f'attachment; filename="{ascii_name}"; '
        f"filename*=UTF-8''{quote(filename, safe='')}"
    )


__all__ = [
    "ResourceListHandler",
    "ResourceFromFileHandler",
    "ResourceHandler",
    "ResourceDraftHandler",
    "ResourceDraftRowListHandler",
    "ResourceDraftRowHandler",
    "ResourceDraftValidateHandler",
    "ResourceDraftImportHandler",
    "ResourceDraftExportHandler",
    "ResourcePublishHandler",
    "ResourceVersionListHandler",
    "ResourceVersionHandler",
    "ResourceVersionRowListHandler",
    "ROUTES",
]


class ResourceListHandler(ApiHandler):
    """`GET /resources`（DS-R）+ `POST /resources`（DS-W, I）。"""

    required_perms = {"GET": READ_PERM, "POST": WRITE_PERM}

    async def get(self) -> None:
        payload = await dictionary.list_resources(
            self.db,
            self.current_user,
            workspace_id=_query_text(self.get_query_argument("workspace_id", None)),
            # 业务分类过滤（可选）：空串归一成 None。
            category_id=_query_text(self.get_query_argument("category_id", None)),
            source_kind=self.get_query_argument("source_kind", None),
            q=self.get_query_argument("q", None),
            # 排序（可选）：白名单在服务层，非法值 400 common.bad_param。
            sort=self.get_query_argument("sort", None),
            order=self.get_query_argument("order", None),
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(payload)

    async def post(self) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.create_resource(
                conn, self.current_user, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/resources",
            key=key,
            request_body=payload,
            action=action,
        )
        self.set_header("ETag", (result.data or {}).get("etag", ""))
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceFromFileHandler(ApiHandler):
    """`POST /resources/from-file`（I）：上传 CSV/XLSX 一步建人工字典（契约 §9.10.2）。

    multipart 字段：`workspace_id`、`category_id`、`name`、`remark`（可选）、`file`，
    以及解析选项 `sheet`（仅 XLSX 的多页工作簿需要）、`unique_key`（JSON field_id
    有序数组，省略时由服务层自动选键）、`cell_encoding`（缺省且首版只认
    `dfc-text-v1`）。结构（字段/类型）由服务层从表头推导：**无可信目标 schema 时
    一律按字符串保留原始文本**，不再做类型猜测。

    权限（契约 §9.10.2 from-file 行）要求 `resource.create` **与** `resource.import`
    双动作，而 `required_perms` 一个方法只能声明一个二元组，所以这里走
    `auth_only_methods` 把判权下移到本方法内：
    `dfc.web.handlers.base.ApiHandler._check_permission` 对 auth_only 的方法会跳过
    路由级判权（它已先跑 `perm.gate().ensure_fresh`），由下面两次
    `perm.assert_space` 保证「两个动作都要有」；空间成员身份再由
    `scope.assert_member(..., write=True)`（`dictionary.create_resource` 内）复核。

    文件字节本身不参与幂等 hash，用 `file_sha256` + `file_size` 代表（同
    `/draft/import`）；文件名不参与摘要（契约要求「不依赖 multipart 边界或临时
    文件名」，否则同一个文件改个名就会重建资源）。
    """

    #: 契约 §9.10.2：from-file 需要 `resource.create` ∧ `resource.import` 双动作。
    auth_only_methods = frozenset({"POST"})

    async def post(self) -> None:
        content_type = (self.request.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if content_type != "multipart/form-data":
            raise ApiError(
                "common.bad_param",
                "上传建字典需要 multipart/form-data（字段 file + workspace_id + category_id + name）",
            )
        file_payload = _multipart_part(self, "file")
        if file_payload is None:
            raise ApiError(
                "common.bad_param", "上传建字典需要 multipart 字段 file（CSV 或 XLSX 字节）"
            )
        field_body = {
            "workspace_id": _multipart_text(self, "workspace_id"),
            "category_id": _multipart_text(self, "category_id"),
            "name": _multipart_text(self, "name"),
            "remark": _multipart_text(self, "remark"),
            "sheet": _multipart_text(self, "sheet"),
            "unique_key": _multipart_text(self, "unique_key"),
            "cell_encoding": _multipart_text(self, "cell_encoding"),
        }
        for field in ("workspace_id", "category_id", "name"):
            if not field_body[field]:
                raise ApiError("common.bad_param", f"multipart 字段 {field} 不能为空")
        entries = (self.request.files or {}).get("file") or []
        filename = str(getattr(entries[0], "filename", "") or "") if entries else ""
        if not filename:
            raise ApiError("common.bad_param", "multipart 字段 file 缺少文件名，无法判断是 CSV 还是 XLSX")

        # 先鉴权，再进解析预算（契约：「入口先鉴权再进入解析预算」）。
        perm.assert_space(self.current_user, field_body["workspace_id"], "resource", "create")
        perm.assert_space(self.current_user, field_body["workspace_id"], "resource", "import")

        key = idempotency.extract_key(self, field_body)
        request_body = dict(field_body)
        request_body["file_sha256"] = hashlib.sha256(file_payload).hexdigest()
        request_body["file_size"] = len(file_payload)

        async def action(conn):
            return await dictionary.create_resource_from_file(
                conn,
                self.current_user,
                field_body,
                file_payload=file_payload,
                filename=filename,
                raw_size=len(file_payload),
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/resources/from-file",
            key=key,
            request_body=request_body,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceHandler(ApiHandler):
    """`GET/PUT/DELETE /resources/{rid}`。"""

    required_perms = {"GET": READ_PERM, "PUT": WRITE_PERM, "DELETE": WRITE_PERM}

    async def get(self, resource_id: str) -> None:
        # 契约 §9.10.2：无参数读头；`refresh_id` 查单个回执，或
        # `view=refreshes&page&size` 查历史，二者互斥（服务层判定）。
        payload = await dictionary.get_resource(
            self.db,
            self.current_user,
            resource_id,
            refresh_id=_query_text(self.get_query_argument("refresh_id", None)),
            view=_query_text(self.get_query_argument("view", None)),
            page=_query_text(self.get_query_argument("page", None)),
            size=_query_text(self.get_query_argument("size", None)),
        )
        self.set_header("ETag", payload.get("etag", ""))
        self.write_json(payload)

    async def put(self, resource_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await dictionary.update_resource(
                conn,
                self.current_user,
                resource_id,
                payload,
                if_match=if_match,
                ip=self.client_ip,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/resources/{resource_id}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.resource_visible(self.db, self.current_user, resource_id),
        )
        self.set_header("ETag", (result.data or {}).get("etag", ""))
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, resource_id: str) -> None:
        key = idempotency.extract_key(self, None)
        if_match = self.request.headers.get("If-Match")

        async def action(conn):
            return await dictionary.delete_resource(
                conn, self.current_user, resource_id, if_match=if_match, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/resources/{resource_id}",
            key=key,
            request_body={},
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceDraftHandler(ApiHandler):
    """`GET/PUT /resources/{rid}/draft`。"""

    required_perms = {"GET": READ_PERM, "PUT": WRITE_PERM}

    async def get(self, resource_id: str) -> None:
        self.write_json(
            await dictionary.get_draft(self.db, self.current_user, resource_id)
        )

    async def put(self, resource_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.put_draft(
                conn, self.current_user, resource_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/resources/{resource_id}/draft",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.resource_visible(self.db, self.current_user, resource_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceDraftRowListHandler(ApiHandler):
    """`GET/POST /resources/{rid}/draft/rows`（keyset 分页，不是 offset）。"""

    required_perms = {"GET": READ_PERM, "POST": WRITE_PERM}

    async def get(self, resource_id: str) -> None:
        payload = await dictionary.list_draft_rows(
            self.db,
            self.current_user,
            resource_id,
            cursor=self.get_query_argument("cursor", None),
            limit=self.get_query_argument("limit", None),
            draft_revision=self.get_query_argument("draft_revision", None),
        )
        # 内部辅助键不下发：响应只包含契约列出的字段。
        payload.pop("_schema", None)
        payload.pop("_unique_key", None)
        self.write_json(payload)

    async def post(self, resource_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.add_draft_rows(
                conn, self.current_user, resource_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/resources/{resource_id}/draft/rows",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.resource_visible(self.db, self.current_user, resource_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceDraftRowHandler(ApiHandler):
    """`PATCH/DELETE /resources/{rid}/draft/rows/{row_id}`。

    契约明确要求「PATCH 是 §3.1 状态码闭环内的显式方法增量；PUT 不得用于部分更新」。
    """

    required_perms = {"PATCH": WRITE_PERM, "DELETE": WRITE_PERM}

    async def patch(self, resource_id: str, row_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.patch_draft_row(
                conn, self.current_user, resource_id, row_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PATCH",
            canonical_path=f"/resources/{resource_id}/draft/rows/{row_id}",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.draft_row_visible(self.db, self.current_user, resource_id, row_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, resource_id: str, row_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.delete_draft_row(
                conn, self.current_user, resource_id, row_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/resources/{resource_id}/draft/rows/{row_id}",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceDraftValidateHandler(ApiHandler):
    """`POST /resources/{rid}/draft/validate`：只出报告，不发布、不改内容。"""

    required_perms = {"POST": WRITE_PERM}

    async def post(self, resource_id: str) -> None:
        body = self.body_json()
        async with self.db.transaction() as conn:
            status, data = await dictionary.validate_draft(
                conn, self.current_user, resource_id, body, ip=self.client_ip
            )
        self.write_json(data, status=status)


class ResourceDraftImportHandler(ApiHandler):
    """`POST /resources/{rid}/draft/import`：≤10000 行；JSON ≤8MiB、文件 ≤64MiB，超限 413。

    两种入口（契约 §9.10.2）：
    - `application/json`：`{expected_draft_revision, mode, schema_hash, rows, confirm_replace?}`，
      请求体上限 8 MiB（HTTP 闸门默认值）；
    - `multipart/form-data`：`file`（CSV/XLSX 字节，≤64 MiB）+ `options`（JSON，含 `format` 等），
      完整 multipart 请求体上限 72 MiB（`dfc/web/body_limit.py`）。
      文件入口**不按扩展名猜格式**，缺少或不支持的 `format` 交服务层判 415。
    """

    required_perms = {"POST": ("resource", "import")}

    async def post(self, resource_id: str) -> None:
        content_type = (self.request.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        raw_size = len(self.request.body or b"")
        file_payload: bytes | None = None
        if content_type == "multipart/form-data":
            # 先取文件与 options，再走服务层；两者缺失都是 400。
            file_payload = _multipart_part(self, "file")
            if file_payload is None:
                raise ApiError("common.bad_param", "文件导入需要 multipart 字段 file（CSV 或 XLSX 字节）")
            body = _multipart_options(self)
            raw_size = len(file_payload)
        else:
            body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)
        # 文件字节本身不参与 JSON hash：用 sha256 + 长度代表它。
        request_body = dict(payload)
        if file_payload is not None:
            request_body["file_sha256"] = hashlib.sha256(file_payload).hexdigest()
            request_body["file_size"] = len(file_payload)

        async def action(conn):
            return await dictionary.import_draft(
                conn,
                self.current_user,
                resource_id,
                payload,
                raw_size=raw_size,
                ip=self.client_ip,
                file_payload=file_payload,
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/resources/{resource_id}/draft/import",
            key=key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.resource_visible(self.db, self.current_user, resource_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceDraftExportHandler(ApiHandler):
    """`GET /resources/{rid}/draft/export`：固定 `draft_revision` 的导出。

    `format=json`（默认）走有界分页 JSON；`format=csv|xlsx` 是整份附件
    （不接受 `cursor`/`limit`，超限 413；服务层在生成后再核一次修订）。
    """

    required_perms = {"GET": READ_PERM}

    async def get(self, resource_id: str) -> None:
        payload = await dictionary.export_draft(
            self.db,
            self.current_user,
            resource_id,
            draft_revision=self.get_query_argument("draft_revision", None),
            cursor=self.get_query_argument("cursor", None),
            limit=self.get_query_argument("limit", None),
            export_format=self.get_query_argument("format", None),
            ip=self.client_ip,
        )
        if payload.get("attachment"):
            # 附件路径：不再包 JSON 信封，直接把字节发出去（含 X-Trace-ID）。
            self.set_status(200)
            self.set_header("Content-Type", payload["content_type"])
            self.set_header("Content-Disposition", _attachment_disposition(payload["filename"]))
            self.set_header("X-Trace-ID", self.trace_id)
            self.finish(payload["body"])
            return
        self.write_json({key: value for key, value in payload.items() if key != "attachment"})


class ResourcePublishHandler(ApiHandler):
    """`POST /resources/{rid}/publish`：草稿 → 不可变版本，返回 201。"""

    required_perms = {"POST": ("resource", "publish")}

    async def post(self, resource_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await dictionary.publish_resource(
                conn, self.current_user, resource_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/resources/{resource_id}/publish",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.resource_visible(self.db, self.current_user, resource_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ResourceVersionListHandler(ApiHandler):
    """`GET /resources/{rid}/versions`。"""

    required_perms = {"GET": READ_PERM}

    async def get(self, resource_id: str) -> None:
        payload = await dictionary.list_versions(
            self.db,
            self.current_user,
            resource_id,
            page=self.get_query_argument("page", None),
            size=self.get_query_argument("size", None),
        )
        self.write_json(payload)


class ResourceVersionHandler(ApiHandler):
    """`GET /resources/{rid}/versions/{vid}`。"""

    required_perms = {"GET": READ_PERM}

    async def get(self, resource_id: str, version_id: str) -> None:
        self.write_json(
            await dictionary.get_version(
                self.db, self.current_user, resource_id, version_id
            )
        )


class ResourceVersionRowListHandler(ApiHandler):
    """`GET /resources/{rid}/versions/{vid}/rows`（游标绑定不可变 vid）。

    `format=csv|xlsx` 是整份附件（不接受 `cursor`/`limit`，超限 413），
    与草稿导出的编码与 BOM 规则一致。
    """

    required_perms = {"GET": READ_PERM}

    async def get(self, resource_id: str, version_id: str) -> None:
        payload = await dictionary.list_version_rows(
            self.db,
            self.current_user,
            resource_id,
            version_id,
            cursor=self.get_query_argument("cursor", None),
            limit=self.get_query_argument("limit", None),
            export_format=self.get_query_argument("format", None),
            ip=self.client_ip,
        )
        if payload.get("attachment"):
            self.set_status(200)
            self.set_header("Content-Type", payload["content_type"])
            self.set_header("Content-Disposition", _attachment_disposition(payload["filename"]))
            self.set_header("X-Trace-ID", self.trace_id)
            self.finish(payload["body"])
            return
        self.write_json({key: value for key, value in payload.items() if key != "attachment"})


ROUTES = [
    (r"/api/v1/resources", ResourceListHandler),
    # 必须排在 `([^/]+)` 之前：否则 "from-file" 会被当成资源 ID 走进 ResourceHandler。
    (r"/api/v1/resources/from-file", ResourceFromFileHandler),
    (r"/api/v1/resources/([^/]+)", ResourceHandler),
    (r"/api/v1/resources/([^/]+)/draft", ResourceDraftHandler),
    (r"/api/v1/resources/([^/]+)/draft/rows", ResourceDraftRowListHandler),
    (r"/api/v1/resources/([^/]+)/draft/rows/([^/]+)", ResourceDraftRowHandler),
    (r"/api/v1/resources/([^/]+)/draft/validate", ResourceDraftValidateHandler),
    (r"/api/v1/resources/([^/]+)/draft/import", ResourceDraftImportHandler),
    (r"/api/v1/resources/([^/]+)/draft/export", ResourceDraftExportHandler),
    (r"/api/v1/resources/([^/]+)/publish", ResourcePublishHandler),
    (r"/api/v1/resources/([^/]+)/versions", ResourceVersionListHandler),
    (r"/api/v1/resources/([^/]+)/versions/([^/]+)", ResourceVersionHandler),
    (r"/api/v1/resources/([^/]+)/versions/([^/]+)/rows", ResourceVersionRowListHandler),
]