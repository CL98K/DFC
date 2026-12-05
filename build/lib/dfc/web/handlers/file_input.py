"""FILE 文件输入 HTTP 接口（接口契约 §8.2 / §9.2.1）。

- 创建 / 确认 / 删除需要 `Idempotency-Key`（走 `dfc.services.idempotency`）；
- 内容上传是原始字节流（`PUT`），分块写盘 + 增量 SHA-256，不把整文件读进内存；
- 响应不含物理路径 / `storage_ref`。
"""

from __future__ import annotations

import hashlib
import logging

import tornado.web

from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.meta import file_input as file_input_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

log = logging.getLogger(__name__)

#: §9.9.1 稳定动作 ID：读文件输入是 `datasource.read`，登记/上传/删除走连接配置变更。
PERM_READ = ("datasource", "read")
PERM_MANAGE = ("datasource", "update")
#: 超过单文件上限时的客户文案（handler-conventions §5：容量单位要写明）。
TOO_LARGE_MESSAGE = (
    "上传内容超过上限（最大 "
    f"{file_input_service.MAX_UPLOAD_BYTES // (1024 * 1024)} 兆字节），"
    "请压缩或拆分后再上传"
)
#: 声明长度与登记不符：说清为什么 + 怎么办，不暴露字段名。
LENGTH_MISMATCH_MESSAGE = "这次上传的内容大小和创建时登记的不一致，请重新创建一次上传后再传"


def _raise_for_result(result: idempotency.Result) -> None:
    """幂等 action 里返回的错误状态：事务已提交，这里按原 err 码补发响应。"""
    data = result.data if isinstance(result.data, dict) else {}
    error = data.get("error") if isinstance(data.get("error"), dict) else {}
    code = error.get("code") or "file_input.validation_failed"
    message = error.get("message") or result.message or "请求未能完成"
    raise ApiError(code, message, data=result.data)


def _idempotency_key(handler: ApiHandler, body: dict) -> str:
    return idempotency.extract_key(handler, body)


class InputListHandler(ApiHandler):
    """`POST` 登记上传（201 + state=staging）；`GET` 列出当前账号可见的输入（分页）。"""

    required_perms = {"GET": PERM_READ, "POST": PERM_MANAGE}

    async def get(self, ds_id: str) -> None:
        payload = await file_input_service.list_inputs(
            self.db,
            user=self.current_user,
            ds_id=ds_id,
            limit=self.get_query_argument("limit", None),
            cursor=self.get_query_argument("cursor", None),
        )
        self.write_json(payload)

    async def post(self, ds_id: str) -> None:
        body = self.body_json()
        key = _idempotency_key(self, body)
        payload = idempotency.strip_body_key(body)
        user = self.current_user
        ip = self.client_ip

        async def action(conn):
            return await file_input_service.create(
                self.db, conn=conn, user=user, ds_id=ds_id, body=payload, ip=ip
            )

        result = await idempotency.run(
            self.db,
            user=user,
            method="POST",
            canonical_path=f"/datasources/{ds_id}/file-inputs",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.datasource_visible(self.db, self.current_user, ds_id),
        )
        if result.status >= 400:
            _raise_for_result(result)
        self.write_json(result.data, status=result.status, message=result.message)


@tornado.web.stream_request_body
class ContentHandler(ApiHandler):
    """`PUT /datasources/{id}/file-inputs/{input_id}/content`：原始字节流上传。"""

    required_perms = {"PUT": PERM_MANAGE}

    async def prepare(self) -> None:
        await super().prepare()
        self._sink = None
        self._digest = None
        self._written = 0
        self._failure: ApiError | None = None
        self._input_id = self.path_args[1] if len(self.path_args) > 1 else ""
        ds_id = self.path_args[0] if self.path_args else ""
        if self._finished:
            return
        try:
            declared = self.request.headers.get("Content-Length")
            declared_bytes = int(declared) if declared and declared.isdigit() else None
            if declared_bytes is not None and declared_bytes > file_input_service.MAX_UPLOAD_BYTES:
                raise ApiError("file_input.too_large", TOO_LARGE_MESSAGE)
            row = await file_input_service.prepare_upload(
                self.db, ds_id=ds_id, input_id=self._input_id, user=self.current_user
            )
            if declared_bytes is not None and declared_bytes != int(row["byte_size"] or 0):
                raise ApiError("file_input.state_conflict", LENGTH_MISMATCH_MESSAGE)
            target = file_input_service.upload_path(self._input_id)
            target.parent.mkdir(parents=True, exist_ok=True)
            self._sink = target.open("wb")
            self._digest = hashlib.sha256()
        except ApiError as exc:
            # 不在 prepare 里直接抛：先把请求体读完再答复，避免连接被提前断开。
            self._failure = exc

    async def data_received(self, chunk: bytes) -> None:
        if self._failure is not None or self._sink is None:
            return
        self._written += len(chunk)
        if self._written > file_input_service.MAX_UPLOAD_BYTES:
            self._close_sink()
            self._failure = ApiError("file_input.too_large", TOO_LARGE_MESSAGE)
            return
        self._sink.write(chunk)
        self._digest.update(chunk)

    def _close_sink(self) -> None:
        sink, self._sink = self._sink, None
        if sink is not None:
            try:
                sink.close()
            except OSError:  # pragma: no cover
                log.warning("关闭上传文件失败 input=%s", self._input_id)

    async def put(self, ds_id: str, input_id: str) -> None:
        failure = self._failure
        self._close_sink()
        if failure is not None:
            file_input_service.discard_upload(input_id)
            raise failure
        if self._digest is None:
            raise ApiError("file_input.state_conflict", "内容未上传完整，请重新上传")
        payload = await file_input_service.finish_upload(
            self.db,
            ds_id=ds_id,
            input_id=input_id,
            written=self._written,
            digest=self._digest.hexdigest(),
            user=self.current_user,
        )
        self.write_json(payload)


class CompleteHandler(ApiHandler):
    """`POST /datasources/{id}/file-inputs/{input_id}/complete`：受理确认，后台校验。"""

    required_perms = {"POST": PERM_MANAGE}

    async def post(self, ds_id: str, input_id: str) -> None:
        body = self.body_json()
        key = _idempotency_key(self, body)
        payload = idempotency.strip_body_key(body)
        user = self.current_user
        ip = self.client_ip

        async def action(conn):
            return await file_input_service.complete(
                self.db, conn=conn, user=user, ds_id=ds_id, input_id=input_id, ip=ip
            )

        result = await idempotency.run(
            self.db,
            user=user,
            method="POST",
            canonical_path=f"/datasources/{ds_id}/file-inputs/{input_id}/complete",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.file_input_visible(self.db, ds_id, input_id),
        )
        if result.status >= 400:
            _raise_for_result(result)
        if result.status == 202:
            # 事务已提交：这时后台才能看到 validating（契约 §9.2.1 的 202 + 轮询）。
            file_input_service.schedule_validation(
                self.db, user=user, ds_id=ds_id, input_id=input_id, ip=ip
            )
        self.write_json(result.data, status=result.status, message=result.message)


class InputHandler(ApiHandler):
    """`GET` 查询状态 / `DELETE` 删除（有 pin 引用 → 409）。"""

    required_perms = {"GET": PERM_READ, "DELETE": PERM_MANAGE}

    async def get(self, ds_id: str, input_id: str) -> None:
        payload = await file_input_service.get(
            self.db, ds_id=ds_id, input_id=input_id, user=self.current_user
        )
        self.write_json(payload)

    async def delete(self, ds_id: str, input_id: str) -> None:
        body = self.body_json()
        key = _idempotency_key(self, body)
        payload = idempotency.strip_body_key(body)
        user = self.current_user
        ip = self.client_ip

        async def action(conn):
            return await file_input_service.delete(
                self.db, conn=conn, user=user, ds_id=ds_id, input_id=input_id, ip=ip
            )

        result = await idempotency.run(
            self.db,
            user=user,
            method="DELETE",
            canonical_path=f"/datasources/{ds_id}/file-inputs/{input_id}",
            key=key,
            request_body=payload,
            action=action,
        )
        if result.status >= 400:
            _raise_for_result(result)
        if result.status == 202:
            # 副本核销与 deleted 收尾在后台做：请求内只保证已进入 deleting（契约 §9.2.1）。
            file_input_service.schedule_deletion(
                self.db, user=user, ds_id=ds_id, input_id=input_id, ip=ip
            )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/datasources/([^/]+)/file-inputs", InputListHandler),
    (r"/api/v1/datasources/([^/]+)/file-inputs/([^/]+)/content", ContentHandler),
    (r"/api/v1/datasources/([^/]+)/file-inputs/([^/]+)/complete", CompleteHandler),
    (r"/api/v1/datasources/([^/]+)/file-inputs/([^/]+)", InputHandler),
]