"""测试公共设施：真实 HTTP 服务（Tornado）+ 请求封装。

P1 的验收（A1–A4）刻意走「真实 TCP + 真实 PostgreSQL」，不做 mock：
契约约束的是对外可观察行为（状态码、信封、错误体、鉴权顺序），
只有真跑一遍才能证明。

环境要求（口令只经环境变量传递，不落任何文件）::

    DFC_PGPW      PostgreSQL 口令（必需；缺失则跳过所有集成测试）
    DFC_PGHOST    可选，默认 127.0.0.1
    DFC_PGPORT    可选，默认 5432
    DFC_PGUSER    可选，默认 postgres
    DFC_TEST_DB   可选，测试库名，默认 dfc_test
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import tempfile
import uuid
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from typing import Any

from tornado import netutil
from tornado.httpclient import AsyncHTTPClient
from tornado.httpserver import HTTPServer

from dfc import config
from dfc.app import HTTP_SERVER_KWARGS, make_app
from dfc.context import AppContext
from dfc.services.workspace import journal_service
from dfc.store.pg import Database

#: 测试库是本机（`DFC_PGHOST` 默认 `127.0.0.1`）无 TLS 的本地实例：`Database` 建池
#: 会按 `DFC_PG_REQUIRE_TLS` 强制 `verify-full`（`dfc/store/dsn_policy.py`），本机实例
#: 没有服务端证书，必须显式豁免。用 `setdefault` 是为了让「专门验证 TLS 门禁」的
#: 用例仍能 monkeypatch 覆盖；这是本地开发/测试的唯一豁免路径，生产不设此键。
os.environ.setdefault("DFC_PG_REQUIRE_TLS", "0")

#: 测试默认密钥环：`/readyz` 按设计把「鉴权/密钥」算作 API 的 fail-closed 依赖
#: （`docs/design/可观测性.md:72`「API｜schema 兼容、短超时 PG、鉴权/密钥及自身依赖」），
#: 未配置密钥时 API 本就不该就绪。要测「未配置密钥」的场景请显式传 `keyring=None`。
KEYRING = config.SecretKeyring("k1", bytes(range(32)))

#: `running_api(keyring=...)` 的「未显式指定」哨兵（`None` 表示真的不注入密钥环）
_UNSET: Any = object()

#: 引导超管（由 `bootstrap.ensure_bootstrap_admin` 创建，初始必须改密）
ADMIN_ACCOUNT = "admin"
ADMIN_PASSWORD = "DfcAdmin#2026"
#: 改密后的口令（测试里用它继续操作）
ADMIN_READY_PASSWORD = "DfcAdmin#2026x"

#: 测试统一使用的业务空间（设计不允许 `ws_test` 这种兜底空间，见架构 §A.1.R：
#: 普通空间必须显式 `direction` + `module_type='business'`，且没有「待整理」默认空间）。
#: 夹具在每个用例 `bootstrap` 之后显式建它，资产的 `workspace_id`/`category_id` 都指向这里。
TEST_WORKSPACE_ID = "ws_test"
TEST_WORKSPACE_NAME = "测试业务空间"
TEST_CATEGORY_ID = "cat_test"
TEST_CATEGORY_NAME = "默认分类"


# ----------------------------------------------------------------------
# DSN
# ----------------------------------------------------------------------
def _pg_env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value.strip() if value and value.strip() else default


def pg_password() -> str | None:
    """PostgreSQL 口令（只从环境变量取，绝不写进文件）。"""
    value = os.environ.get("DFC_PGPW")
    return value if value else None


def pg_acceptance_gap(configured_db: str | None = None) -> str | None:
    """数据库验收的缺口（§9.49）。

    返回 `None`：可以跑真实 PostgreSQL 用例。
    返回非空字符串：有缺口；其中仅「本轮没声明做数据库验收」时是空串（可 skip），
    显式配置了测试库却缺口令时返回具体说明（调用方必须**报错**，不能跳过）。
    """
    if pg_password() is not None:
        return None
    database = (
        configured_db if configured_db is not None else os.environ.get("DFC_TEST_DB")
    )
    configured = (database or "").strip()
    if configured:
        return (
            f"已显式配置 DFC_TEST_DB={configured!r} 但没有 DFC_PGPW："
            "配置了数据库验收任务的用例不得静默跳过（设计 §9.49），"
            "请补 DFC_PGPW，或去掉 DFC_TEST_DB 以显式声明「本轮不做数据库验收」"
        )
    return ""


def server_dsn() -> str:
    """连到 `postgres` 维护库的 DSN（建库用）。"""
    password = pg_password()
    if password is None:
        raise RuntimeError("缺少 DFC_PGPW 环境变量")
    return (
        f"postgresql://{_pg_env('DFC_PGUSER', 'postgres')}:{password}"
        f"@{_pg_env('DFC_PGHOST', '127.0.0.1')}:{_pg_env('DFC_PGPORT', '5432')}/postgres"
    )


#: 严禁被测试指向的库：生产库与备份库。测试若误连会把业务数据清成测试残留（12-04 事故）。
_PRODUCTION_DATABASES = {"dfc", "dfc_backup", "postgres"}


def test_dsn() -> str:
    """测试库 DSN。"""
    password = pg_password()
    if password is None:
        raise RuntimeError("缺少 DFC_PGPW 环境变量")
    database = _pg_env("DFC_TEST_DB", "dfc_test")
    if database in _PRODUCTION_DATABASES:
        raise RuntimeError(
            f"拒绝把测试指向生产库 {database!r}：测试必须使用独立库（如 dfc_test/dfc_reg_*），"
            "请在 DFC_TEST_DB 中显式指定"
        )
    return (
        f"postgresql://{_pg_env('DFC_PGUSER', 'postgres')}:{password}"
        f"@{_pg_env('DFC_PGHOST', '127.0.0.1')}:{_pg_env('DFC_PGPORT', '5432')}/{database}"
    )


# ----------------------------------------------------------------------
# HTTP 客户端
# ----------------------------------------------------------------------
@dataclass
class Response:
    """一次 HTTP 响应；`json` 是解析后的信封（非 JSON 时为 None）。"""

    status: int
    json: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    raw: str = ""

    # -- 信封便捷属性 --------------------------------------------------
    @property
    def code(self) -> Any:
        return (self.json or {}).get("code")

    @property
    def message(self) -> Any:
        return (self.json or {}).get("message")

    @property
    def data(self) -> Any:
        return (self.json or {}).get("data")

    @property
    def err(self) -> Any:
        return (self.json or {}).get("err")

    @property
    def trace_id(self) -> Any:
        return (self.json or {}).get("trace_id")

    @property
    def header_trace_id(self) -> Any:
        # tornado 会把响应头名规范成 `X-Trace-Id`，而这里的 headers 是普通 dict（大小写敏感），
        # 因此必须逐项按小写比较，不能直接按 `X-Trace-ID` 取值。
        for name, value in self.headers.items():
            if name.lower() == "x-trace-id":
                return value
        return None


#: 契约 §5.3（`docs/design/接口契约.md:346-356`）要求「产生实体 / 版本 / 发布·停止·
#: 恢复 intent 与 ack 的 POST」必须带 `Idempotency-Key`。正常客户端每次提交都会生成
#: 一个新键，测试夹具照此模拟，免得每条用例手写一遍（既有 `create_user` 已是这个
#: 口径：省略键时自动补一个 UUIDv4）。
#: - 要断言「缺键 400」：传 `idempotency_key=None`（显式不发键）。
#: - 要断言「同键重放 / 同键异体 409」：传同一个字符串键。
_AUTO_KEY = object()

#: 已强制 Idempotency-Key 的 POST（`tests/integration/test_idempotency_api.py` 覆盖）。
#: 注意 `POST /datasources/{id}/test`、`/flows/{id}/validate` 等探测/预览方法不在内。
_KEYED_POST_PATHS = frozenset(
    {"/datasources", "/models", "/flows", "/roles", "/lineage/unknown"}
)


def _post_needs_key(path: str) -> bool:
    plain = path.split("?", 1)[0]
    if plain in _KEYED_POST_PATHS:
        return True
    if plain.startswith("/flows/") and plain.endswith("/offline"):
        return True
    return plain.startswith("/executions/") and plain.endswith("/stop")


class Api:
    """`/api/v1` 的薄封装：自动带 Bearer 与 JSON 请求体，不抛 HTTP 错误。"""

    def __init__(self, base_url: str, client: AsyncHTTPClient) -> None:
        self.base_url = base_url
        self._client = client

    async def request(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
        idempotency_key: Any = _AUTO_KEY,
        path_prefix: str = "/api/v1",
    ) -> Response:
        hdrs = {"Accept": "application/json"}
        hdrs.update(headers or {})
        if (
            idempotency_key is _AUTO_KEY
            and method.upper() == "POST"
            and "Idempotency-Key" not in hdrs
            and _post_needs_key(path)
        ):
            idempotency_key = str(uuid.uuid4())
        if idempotency_key is not _AUTO_KEY and idempotency_key is not None:
            hdrs.setdefault("Idempotency-Key", str(idempotency_key))
        payload: bytes | None = None
        if body is not None:
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif method.upper() in {"POST", "PUT", "PATCH"}:
            # 无请求体的写操作（如 POST /users/{id}/reset）也要给空体，
            # 否则 AsyncHTTPClient 直接抛 ValueError。
            payload = b""
        if token is not None:
            hdrs["Authorization"] = f"Bearer {token}"
        url = self.base_url + path_prefix + path
        # 契约 :1308 的 `DELETE /users/{id}` 要求带 JSON 请求体，而 tornado 客户端默认
        # 拒绝带 body 的 DELETE（`ValueError: Body must be None for method DELETE`）。
        resp = await self._client.fetch(
            url, method=method, body=payload, headers=hdrs, raise_error=False,
            allow_nonstandard_methods=True,
        )
        raw = resp.body.decode("utf-8", "replace") if resp.body else ""
        parsed: Any = None
        if raw:
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = None
        return Response(status=resp.code, json=parsed, headers=dict(resp.headers), raw=raw)

    async def get(self, path: str, **kwargs: Any) -> Response:
        return await self.request("GET", path, **kwargs)

    async def post(self, path: str, **kwargs: Any) -> Response:
        return await self.request("POST", path, **kwargs)

    async def put(self, path: str, **kwargs: Any) -> Response:
        return await self.request("PUT", path, **kwargs)

    async def delete(self, path: str, **kwargs: Any) -> Response:
        return await self.request("DELETE", path, **kwargs)

    # -- 常用动作 ------------------------------------------------------
    async def login(self, account: str = ADMIN_ACCOUNT, password: str = ADMIN_PASSWORD) -> Response:
        return await self.post("/auth/login", body={"account": account, "password": password})

    async def login_token(self, account: str = ADMIN_ACCOUNT, password: str = ADMIN_PASSWORD) -> str:
        resp = await self.login(account, password)
        assert resp.status == 200, f"登录失败：{resp.status} {resp.raw}"
        return resp.data["token"]

    async def ready_token(self) -> str:
        """登录引导超管并完成强制改密，返回可直接用于业务接口的 token。"""
        token = await self.login_token(ADMIN_ACCOUNT, ADMIN_PASSWORD)
        resp = await self.put(
            "/auth/password",
            token=token,
            body={"old_password": ADMIN_PASSWORD, "new_password": ADMIN_READY_PASSWORD},
        )
        assert resp.status == 200, f"改密失败：{resp.status} {resp.raw}"
        return token

    async def permission_revision(self, token: str) -> int:
        """读全局权限版本（契约 §9.9.1：权限/成员变更的 CAS 基线只能从 `GET /permissions` 取）。"""
        resp = await self.get("/permissions", token=token)
        assert resp.status == 200, f"读取权限版本失败：{resp.status} {resp.raw}"
        return int(resp.json["data"]["permission_revision"])

    async def create_user(
        self,
        token: str,
        account: str,
        *,
        role: str = "normal",
        password: str | None = None,
        expected_permission_revision: int | None = None,
        idempotency_key: str | None = None,
    ) -> Response:
        body: dict[str, Any] = {"account": account, "name": account, "role": role}
        if password is not None:
            body["password"] = password
        if expected_permission_revision is None:
            # 省略时按正常客户端行为先读一次当前版本（要测「缺字段 400」请直接 post）。
            expected_permission_revision = await self.permission_revision(token)
        body["expected_permission_revision"] = expected_permission_revision
        # 契约 :1301：`POST /users` 必需 Idempotency-Key（显式给口令也不豁免）。
        headers = {"Idempotency-Key": idempotency_key or str(uuid.uuid4())}
        return await self.post("/users", token=token, body=body, headers=headers)


#: 测试用 Ed25519 种子（32 字节十六进制）。只在这里出现，生产私钥绝不入仓。
JOURNAL_TEST_KEY = "11" * 32


@contextmanager
def journal_settings(dir_value: Any, *, key: Any = _UNSET):
    """临时改 `config.JOURNAL_*` 并丢弃日志服务缓存。

    `dfc/config.py` 是 import 期求值，测试改不了环境变量了，只能改模块属性；
    `journal_service` 按 `(dir, key, version)` 缓存实例，改完必须 `reset()`，
    否则会继续用上一个用例的目录。
    """
    saved = (
        config.JOURNAL_DIR,
        config.JOURNAL_KEY,
        config.JOURNAL_KEY_VERSION,
        getattr(config, "JOURNAL_KEY_FILE", ""),
    )
    config.JOURNAL_DIR = "" if dir_value is None else str(dir_value)
    if key is not _UNSET:
        config.JOURNAL_KEY = "" if key is None else str(key)
    # 用例显式给了内联密钥时清掉凭据文件载体（文件优先，否则内联被静默忽略）。
    config.JOURNAL_KEY_FILE = ""
    journal_service.reset()
    try:
        yield
    finally:
        (
            config.JOURNAL_DIR,
            config.JOURNAL_KEY,
            config.JOURNAL_KEY_VERSION,
            config.JOURNAL_KEY_FILE,
        ) = saved
        journal_service.reset()


@asynccontextmanager
async def running_api(
    dsn: str, *, keyring: Any = _UNSET, journal_dir: Any = _UNSET, journal_key: Any = _UNSET
):
    """起一个真实 HTTP 服务（随机端口），产出 `Api`。

    `keyring` 省略时用 :data:`KEYRING`（等价生产里配了 `DFC_SECRET_KEY`）；
    显式传 `None` 表示不注入密钥环（此时 `/readyz` 按设计 503）。

    `journal_dir` 省略时给每次启动一个独立临时目录并配好签名种子——运维 §6.2
    `:400` 要求 DELETE 在独立日志确认之前不得 202，所以不配日志的实现根本删不掉
    空间。传 `None` 表示「故意不配置」（测 503 fail-closed），传路径则用那个目录
    （测不可写 / 篡改 / 断链）。
    """
    if keyring is _UNSET:
        keyring = KEYRING
    owned_dir: str | None = None
    if journal_dir is _UNSET:
        owned_dir = tempfile.mkdtemp(prefix="dfc-journal-")
        journal_dir = owned_dir
    if journal_key is _UNSET:
        journal_key = JOURNAL_TEST_KEY
    with journal_settings(journal_dir, key=journal_key):
        db = Database(dsn, name="dfc-test", min_size=1, max_size=4)
        await db.open()
        client = AsyncHTTPClient()
        server = HTTPServer(make_app(AppContext(db=db, keyring=keyring)), **HTTP_SERVER_KWARGS)
        # `TCPServer.listen()` 返回 None（tornado>=6.2），要拿随机端口必须自己 bind
        sockets = netutil.bind_sockets(0, address="127.0.0.1")
        server.add_sockets(sockets)
        port = sockets[0].getsockname()[1]
        try:
            yield Api(f"http://127.0.0.1:{port}", client)
        finally:
            client.close()
            server.stop()
            await db.close()
            if owned_dir:
                shutil.rmtree(owned_dir, ignore_errors=True)


# ----------------------------------------------------------------------
# 发布门禁的合法画布（架构 `docs/design/数织云DFC架构设计.md:505-510`）
# ----------------------------------------------------------------------
# 发布门禁（`dfc/services/model/publish.py::_canvas_problem`）要求
# `start` / `input` / `end` 各恰好一个：主干是
# `start → input → vtable → operator… → output → end`（`:498-521`），
# `start` 的出边数 = 1 + 资源节点个数（四条不变量第 1 条，`:510`）。
# 保存草稿只判结构，所以半成品画布照样能存；只有发布/校验才要求齐全。
# 这里给出「最小可发布画布」——start + input + operator + output + end，
# 不接资源节点，故 start 只有一条出边。

#: `input` 节点声明的第一层结构（不配数据源、表名、SQL——架构 `:510`）。
#: 契约 :915 起 `business_name` 必填，保存/恢复都校验（:921 不因夹具放宽）；
#: 这些字段只被模型服务读取，断言比对字段名与类型，不比较本节对象。
PUBLISH_FIELDS = [
    {"name": "order_id", "business_name": "订单号", "type": "string"},
    {"name": "amount", "business_name": "金额", "type": "float"},
    {"name": "qty", "business_name": "数量", "type": "int"},
]

#: 模型 I/O 合同（契约 :955-995）：`input`/`output` 声明 `{structure, mapping}`。
#: table 结构的列名同时是 mapping 的来源列名（`bindings[].column`），必须一一对应；
#: `record_path` 为根 `[]` 表示「一行对应一条记录」。
IO_TREE_VERSION = "dfc-io-tree-v1"


def io_structure(fields) -> dict:
    """把字段声明包成 `structure`（table 分支，标量列）。"""
    return {"version": IO_TREE_VERSION, "kind": "table", "fields": [dict(item) for item in fields]}


def io_mapping(fields) -> dict:
    """与 :func:`io_structure` 配套的 `mapping`：第 i 列取记录的第 i 个位置。"""
    return {
        "cardinality": "many",
        "record_path": [],
        "bindings": [
            {"column": item["name"], "path": [{"index": index}]}
            for index, item in enumerate(fields)
        ],
    }


#: `input` 节点带的一份测试样例。
PUBLISH_SAMPLES = [
    {"order_id": "A-1", "amount": "12.5", "qty": 2},
    {"order_id": "A-2", "amount": "0.9", "qty": 1},
]

_VIEW_X_STEP = 200.0


def _publish_geometry(index: int) -> dict[str, float]:
    return {"x": 40.0 + index * _VIEW_X_STEP, "y": 80.0, "w": 120.0, "h": 60.0}


def publish_nodes(prefix="n", *, operator_id=None, operator_spec=None,
                  operator_title="金额换算", operator_sub="×100"):
    """最小可发布画布的节点：`start` + `input` + `operator` + `output` + `end`。

    `operator_id` 用来钉住算子节点的编号（调用方有硬编码节点 ID 时用），
    `operator_spec` 是塞进该节点 `spec` 的内容（例如 `operator_ref`）。
    """
    mid_id = operator_id or f"{prefix}_mid"
    return [
        {
            "id": f"{prefix}_start",
            "type": "start",
            "title": "输入订单",
            "sub": "kafka: orders",
            "spec": {"fields": [dict(item) for item in PUBLISH_FIELDS]},
            **_publish_geometry(0),
        },
        {
            "id": f"{prefix}_input",
            "type": "input",
            "title": "接入",
            "sub": "订单结构",
            "spec": {
                "structure": io_structure(PUBLISH_FIELDS),
                "mapping": io_mapping(PUBLISH_FIELDS),
                "samples": [dict(item) for item in PUBLISH_SAMPLES],
            },
            **_publish_geometry(1),
        },
        {
            "id": mid_id,
            "type": "operator",
            "title": operator_title,
            "sub": operator_sub,
            "spec": dict(operator_spec or {}),
            **_publish_geometry(2),
        },
        {
            "id": f"{prefix}_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "spec": {
                "structure": io_structure(PUBLISH_FIELDS),
                "mapping": io_mapping(PUBLISH_FIELDS),
            },
            **_publish_geometry(3),
        },
        {
            "id": f"{prefix}_end",
            "type": "end",
            "title": "结束",
            "sub": "流程终点",
            "spec": {},
            **_publish_geometry(4),
        },
    ]


def publish_edges(prefix="n", *, operator_id=None):
    """与 :func:`publish_nodes` 配套的四条边：start→input→operator→output→end。"""
    mid_id = operator_id or f"{prefix}_mid"

    def _edge(index: int, head: str, tail: str) -> dict:
        return {
            "id": f"{prefix}_e{index}",
            "from": head,
            "to": tail,
            "label": "",
            "kind": "stream",
        }

    return [
        _edge(1, f"{prefix}_start", f"{prefix}_input"),
        _edge(2, f"{prefix}_input", mid_id),
        _edge(3, mid_id, f"{prefix}_sink"),
        _edge(4, f"{prefix}_sink", f"{prefix}_end"),
    ]


async def seed_test_workspace(db: Any, *, workspace_id: str = TEST_WORKSPACE_ID,
                             direction: str = "datasource") -> None:
    """建测试用业务空间与它的默认分类（幂等）。

    设计没有「默认空间」兜底（架构 §A.1.R）：资产头 `workspace_id` 无 DEFAULT、
    `category_id` NOT NULL 且外键指向同空间的 `dfc_asset_classification`，
    所以清场后的每个用例都必须显式准备这两个头对象。
    """
    await db.execute(
        "INSERT INTO dfc_workspace"
        " (id, name, status, revision, created_by, created_at, remark, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), %s, %s, 'business')"
        " ON CONFLICT (id) DO NOTHING",
        (workspace_id, TEST_WORKSPACE_NAME, "测试", direction),
    )
    await db.execute(
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES (%s, %s, %s, false, 1, 'system', now())"
        " ON CONFLICT (id) DO NOTHING",
        (TEST_CATEGORY_ID, workspace_id, TEST_CATEGORY_NAME),
    )


def _configure_event_loop() -> None:
    """Windows 上必须用 `SelectorEventLoop`。

    psycopg 3 的异步连接不支持 Windows 默认的 `ProactorEventLoop`
    （「Psycopg cannot use the 'ProactorEventLoop' to run in async mode」），
    连接池会一直初始化失败并最终 `PoolTimeout`。
    """
    if sys.platform != "win32":
        return
    policy = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if policy is not None:
        asyncio.set_event_loop_policy(policy())


def run(coro_factory) -> Any:
    """在同步测试里驱动一整个异步场景。"""
    _configure_event_loop()
    return asyncio.run(coro_factory())
