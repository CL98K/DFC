"""节点登记口径（平台、安装目录、SSH 端口、OS 传输凭据）的服务层单测。

不依赖数据库：用最小的假 `Database` / 连接模拟 `create_node` 的三步
「查重 SELECT → INSERT ... RETURNING * → 登记安装归属」，断言**真实落库参数**与返回对象。
真实落库行为由 `tests/integration/test_node_api.py` 覆盖。

口径来源：`docs/design/接口契约.md`
- :1204 节点 DTO 的键名清单（没有 `quota_cap`，也没有任何凭据/密文/摘要字段）；
- :1230 详情额外追加墓碑三键，活动节点为 null；
- :1217 登记请求 `{name!,ip!,install_dir!,ssh_port?,username!,password!,os?,arch?}`
  「无条件必填」：`name` / `ip` / `install_dir` / `username` / `password` 缺一即 400，
  `ssh_port` 省略默认 22、提供时 1..65535；
- :1221 的 400 错误码（缺失项、非法安装目录、端口越界）与 409 `node.exists`。
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import pytest

from dfc import config
from dfc.common.errors import ApiError, http_status_of
from dfc.services import crypto
from dfc.services.node import credentials as credential_service
from dfc.services.node import node


# --------------------------------------------------------------------------- #
# 契约键名（契约 :1204 / :1230）
# --------------------------------------------------------------------------- #
#: 契约 :1204 逐项列出的节点 DTO 键名（正文称「28 个键」，列出的清单是这 27 个名字；
#: 与 `tests/integration/test_node_api.py` 的 `LIST_KEYS` 完全一致）。
#: 特别地：**没有** `quota_cap`，也没有 `credential_configured` / `credential_revision`
#: 之类凭据事实——架构 §9.5.7 规定任何节点 API 都不返回凭据形态。
LIST_KEYS = {
    "id",
    "name",
    "ip",
    "os",
    "arch",
    "status",
    "cpu_logical_cores",
    "cpu_cores",
    "mem_total_mb",
    "cpu",
    "mem",
    "quota",
    "quota_source",
    "quota_revision",
    "control_revision",
    "scheduling_disabled",
    "active_drain_operation_id",
    "effective_quota",
    "active_reserved_slots",
    "available_slots",
    "running",
    "steps",
    "heartbeat_at",
    "sampled_at",
    "sample_attempt_at",
    "version",
    "last_error",
}

#: 契约 :1230：只有详情追加墓碑三键（活动节点为 null），列表不带。
TOMBSTONE_KEYS = {"deleted_at", "deleted_by", "delete_operation_id"}
DETAIL_KEYS = LIST_KEYS | TOMBSTONE_KEYS

#: 部署配置的允许根（《部署与运维》:102「默认均 []」= 一律拒绝安装）。
LINUX_ROOT = "/opt/dfc"
WINDOWS_ROOT = "C:\\DFC"

#: 登记请求里的 OS 传输凭据：只允许出现在请求参数与密文里，绝不进 DTO。
USERNAME = "dfc-maintainer"
PASSWORD = "Dfc#Maintain-2026"


#: 平台密钥环。加密密钥只经调用链显式下传（`credentials.py` 自己不读环境变量、
#: 也不取全局单例），所以用例必须像 handler 那样把 keyring 传进 `create_node`。
KEYRING = config.SecretKeyring("k1", bytes(range(32)))


@pytest.fixture(autouse=True)
def _deploy_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """只装部署侧的允许根：加密与路径校验都走真实实现，不 mock 它们。

    密钥环不经环境变量（那是已废除的旧口径），见 :data:`KEYRING`。
    """
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps([LINUX_ROOT]))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps([WINDOWS_ROOT]))


# --------------------------------------------------------------------------- #
# 假数据库
# --------------------------------------------------------------------------- #
class _Cursor:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row

    async def fetchone(self) -> dict[str, Any] | None:
        return self._row


class _Conn:
    """只认 `create_node` 用到的三条语句：查重 SELECT、`dfc_node` INSERT、安装归属 INSERT。"""

    def __init__(self, existing: dict[str, Any] | None) -> None:
        self.existing = existing
        self.statements: list[str] = []
        self.node_insert_params: tuple[Any, ...] | None = None
        self.installation_insert_params: tuple[Any, ...] | None = None

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _Cursor:
        self.statements.append(sql)
        head = " ".join(sql.split()).upper()
        if head.startswith("SELECT"):
            return _Cursor(self.existing)
        if head.startswith("INSERT INTO DFC_NODE ("):
            # 落库参数顺序（dfc/services/node/node.py「INSERT INTO dfc_node」）：
            # 0 id, 1 name, 2 ip, 3 os, 4 arch, 5 install_dir, 6 ssh_port,
            # 7 os_username_cipher, 8 os_password_cipher, 9 credentials_updated_at,
            # 10 credentials_revision, 11 registered_at（status/quota/... 是 SQL 常量）
            self.node_insert_params = params
            return _Cursor(
                {
                    "id": params[0],
                    "name": params[1],
                    "ip": params[2],
                    "os": params[3],
                    "arch": params[4],
                    "install_dir": params[5],
                    "ssh_port": params[6],
                    "status": "pending",
                    "quota": 1,
                    "quota_source": "cpu_default",
                    "quota_revision": 0,
                    "control_revision": 1,
                    "running": 0,
                    "credentials_revision": params[10],
                }
            )
        if head.startswith("INSERT INTO DFC_NODE_INSTALLATION ("):
            # 0 node_id, 1 install_dir, 2 instance_id, 3 protected_paths, 4 created_at, 5 updated_at
            self.installation_insert_params = params
            return _Cursor(None)
        raise AssertionError(f"create_node 发了未预期的语句：{sql}")


class _Database:
    def __init__(self, existing: dict[str, Any] | None = None) -> None:
        self.conn = _Conn(existing)

    @asynccontextmanager
    async def transaction(self):
        yield self.conn


def _create(db: _Database, **kwargs: Any) -> dict[str, Any]:
    """按 handler 的真实调用形态登记：keyring 显式下传（不靠环境变量）。"""
    return asyncio.run(node.create_node(db, keyring=KEYRING, **kwargs))


def _payload(name: str = "node-a", ip: str = "10.0.0.1", **overrides: Any) -> dict[str, Any]:
    """一组满足契约 :1217 的登记必填项；用例只覆盖自己关心的字段。"""
    payload: dict[str, Any] = {
        "name": name,
        "ip": ip,
        "install_dir": f"{LINUX_ROOT}/{name}",
        "username": USERNAME,
        "password": PASSWORD,
    }
    payload.update(overrides)
    return payload


def _stored(db: _Database) -> tuple[Any, ...]:
    assert db.conn.node_insert_params is not None, "没有落库参数（INSERT 未执行）"
    return db.conn.node_insert_params


def _assert_credentials_encrypted(db: _Database) -> None:
    """两列凭据是**真实可解**的密文：非空、非明文、互不相同、AAD 绑定节点与字段。"""
    params = _stored(db)
    node_id = params[0]
    username_cipher, password_cipher = params[7], params[8]

    for blob in (username_cipher, password_cipher):
        assert isinstance(blob, str) and blob.strip(), "凭据密文必须非空"
        segments = blob.split(":")
        assert len(segments) == crypto.SEGMENTS, f"密文不是四段格式：{blob!r}"
        assert segments[0] == crypto.PREFIX
        assert segments[1], "密文必须自带 key_id（轮换与审计只认这个非秘密标识）"

    assert crypto.key_id_of(username_cipher) == crypto.key_id_of(password_cipher)
    assert username_cipher != password_cipher, "两列密文必须互不相同（AAD 绑定字段用途）"
    assert username_cipher != USERNAME and password_cipher != PASSWORD, "落库的不能是明文"
    assert USERNAME not in username_cipher and PASSWORD not in password_cipher

    # 真解一遍：证明落库的是可还原密文（密钥环确实参与了写入）
    assert credential_service.decrypt_pair(
        node_id=node_id,
        username_cipher=username_cipher,
        password_cipher=password_cipher,
        keyring=KEYRING,
    ) == (USERNAME, PASSWORD)
    # AAD 绑定：两列互换、或搬到别的节点 id 上都必须解不开
    with pytest.raises(ApiError):
        credential_service.decrypt_pair(
            node_id=node_id,
            username_cipher=password_cipher,
            password_cipher=username_cipher,
            keyring=KEYRING,
        )
    with pytest.raises(ApiError):
        credential_service.decrypt_pair(
            node_id="node_other",
            username_cipher=username_cipher,
            password_cipher=password_cipher,
            keyring=KEYRING,
        )


# --------------------------------------------------------------------------- #
# create_node 成功路径：平台归一化 + 登记必填事实真实落库
# --------------------------------------------------------------------------- #
def test_create_node_without_platform_keeps_null() -> None:
    db = _Database()
    created = _create(db, **_payload())

    params = _stored(db)
    assert (params[1], params[2]) == ("node-a", "10.0.0.1")
    # 不传 os/arch 仍按「未提供」落 NULL，不编造默认值（契约 :1219）
    assert params[3] is None
    assert params[4] is None
    # 安装目录 / 端口 / 凭据都是必填事实，登记即落库（契约 :1217）
    assert params[5] == "/opt/dfc/node-a"
    assert params[6] == 22, "省略 ssh_port 必须落默认 22"
    assert isinstance(params[9], datetime) and params[9].tzinfo is not None
    assert params[10] == 1, "首次登记写入凭据即第 1 版（不是 0；契约 :1218 的 revision 语义）"
    assert isinstance(params[11], datetime) and params[11].tzinfo is not None
    _assert_credentials_encrypted(db)

    # 安装归属在同一事务里登记（登记期唯一归属，后续维护操作不接受改路径）
    installation = db.conn.installation_insert_params
    assert installation is not None, "install_dir 非空时必须同时登记安装归属"
    assert installation[0] == params[0]
    assert installation[1] == "/opt/dfc/node-a"

    assert created["os"] is None
    assert created["arch"] is None
    assert created["status"] == "pending"
    assert (created["quota"], created["quota_source"], created["quota_revision"]) == (
        1,
        "cpu_default",
        0,
    )
    # 契约 :1204 / :1220：回执就是那套 DTO，没有凭据、没有密文、没有摘要
    assert set(created) == LIST_KEYS
    assert not {"username", "password", "quota_cap"} & set(created)
    assert not any("cipher" in key or "credential" in key for key in created)


def test_create_node_normalizes_case_and_spaces() -> None:
    db = _Database()
    created = _create(
        db,
        **_payload(
            name="node-b",
            ip="10.0.0.2",
            os="Windows",
            arch="ARM64",
            install_dir="C:\\DFC\\node-b",
        ),
    )

    params = _stored(db)
    assert params[3] == "windows"
    assert params[4] == "arm64"
    assert params[5] == "C:\\DFC\\node-b", "Windows 安装目录按盘符形式规范化落库"
    assert params[6] == 22
    assert (created["os"], created["arch"]) == ("windows", "arm64")
    _assert_credentials_encrypted(db)

    spaced = _Database()
    again = _create(
        spaced,
        **_payload(
            name="node-c",
            ip="10.0.0.3",
            os="  Linux ",
            arch=" amd64 ",
            install_dir="/opt//dfc/node-c/",
            ssh_port=2222,
        ),
    )
    assert (again["os"], again["arch"]) == ("linux", "amd64")
    spaced_params = _stored(spaced)
    assert spaced_params[5] == "/opt/dfc/node-c", "多余分隔符与结尾分隔符要规范化掉"
    assert spaced_params[6] == 2222
    _assert_credentials_encrypted(spaced)


def test_create_node_blank_platform_is_unknown() -> None:
    db = _Database()
    created = _create(db, **_payload(name="node-d", ip="10.0.0.4", os="", arch="   "))

    params = _stored(db)
    assert params[3] is None
    assert params[4] is None
    assert params[5] == "/opt/dfc/node-d", "os 未知时只做路径语法校验，仍保留登记值"
    assert (created["os"], created["arch"]) == (None, None)
    _assert_credentials_encrypted(db)


@pytest.mark.parametrize(
    ("provided", "stored"),
    [(None, 22), (1, 1), (2222, 2222), (65535, 65535)],
)
def test_create_node_accepts_ssh_port_range(provided: Any, stored: int) -> None:
    """`ssh_port` 省略为 22，1 与 65535 两个边界都必须接受（契约 :1217）。"""
    db = _Database()
    _create(db, **_payload(name="node-port", ip="10.0.0.9", ssh_port=provided))

    assert _stored(db)[6] == stored
    _assert_credentials_encrypted(db)


def test_create_node_requires_fields_absent_from_request() -> None:
    """请求里整个缺席的必填项同样被拒（契约 :1217「无条件必填」，不因省略而降级）。

    `name` 是签名上的必填关键字参数：缺席直接 `TypeError`（调用方契约，不是客户请求）；
    其余四项有形参默认 `None`，服务层必须把省略当缺失报 400。
    """
    db = _Database()
    with pytest.raises(TypeError):
        _create(db)  # type: ignore[call-arg]  # 连 name 都没有：调用方契约错误
    assert db.conn.statements == []

    for missing, err in (
        ("ip", "node.ip_required"),
        ("install_dir", "node.install_dir_required"),
        ("username", "node.username_required"),
        ("password", "node.password_required"),
    ):
        kwargs = _payload()
        del kwargs[missing]
        absent = _Database()
        with pytest.raises(ApiError) as caught:
            _create(absent, **kwargs)
        assert caught.value.err == err, missing
        assert caught.value.http_status == http_status_of(err) == 400
        assert absent.conn.statements == [], f"{missing} 缺失时不得碰库"


# --------------------------------------------------------------------------- #
# create_node：非法平台 → 400 common.bad_param，且不落库
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("field", "value", "hint"),
    [
        ("os", "darwin", "windows 或 linux"),
        ("os", "windows11", "windows 或 linux"),
        ("arch", "x86_64", "amd64 或 arm64"),
        ("arch", "arm", "amd64 或 arm64"),
    ],
)
def test_create_node_rejects_unknown_platform(field: str, value: str, hint: str) -> None:
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload(name="node-e", ip="10.0.0.5", **{field: value}))

    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == http_status_of("common.bad_param") == 400
    # D-147 / handler-conventions §5：字段名不进客户文案，但「为什么」要在
    assert field not in caught.value.message and hint in caught.value.message
    assert db.conn.statements == []  # 校验在开事务/写库之前，脏数据不会落库


def test_create_node_rejects_non_string_platform() -> None:
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload(name="node-f", ip="10.0.0.6", os=["windows"]))
    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == 400
    assert db.conn.statements == []


# --------------------------------------------------------------------------- #
# create_node：登记必填项缺失 / 非法 → 400（契约 :1221），且不落库
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("overrides", "err"),
    [
        ({"name": ""}, "node.name_required"),
        ({"name": "   "}, "node.name_required"),
        ({"name": None}, "node.name_required"),
        ({"ip": ""}, "node.ip_required"),
        ({"ip": "  "}, "node.ip_required"),
        ({"ip": None}, "node.ip_required"),
        ({"install_dir": None}, "node.install_dir_required"),
        ({"install_dir": ""}, "node.install_dir_required"),
        ({"install_dir": "   "}, "node.install_dir_required"),
        ({"install_dir": 12}, "node.install_dir_required"),
        ({"username": None}, "node.username_required"),
        ({"username": " "}, "node.username_required"),
        ({"password": None}, "node.password_required"),
        ({"password": "  "}, "node.password_required"),
    ],
)
def test_create_node_rejects_missing_required_fields(
    overrides: dict[str, Any], err: str
) -> None:
    kwargs = _payload(name="node-g", ip="10.0.0.7")
    kwargs.update(overrides)
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **kwargs)

    assert caught.value.err == err
    assert caught.value.http_status == http_status_of(err) == 400
    assert db.conn.statements == [], "必填校验在开事务之前，脏数据不落库"
    # 错误响应不得回显请求秘密（契约 :1221）
    assert PASSWORD not in caught.value.message
    assert USERNAME not in caught.value.message


@pytest.mark.parametrize(
    "install_dir",
    [
        "opt/dfc/node",  # 相对路径
        "/opt/dfc/../node",  # 穿越
        "/opt/dfc/./node",  # 当前目录段
        "/",  # 根目录
        "~/dfc/node",  # 家目录展开
        "//server/share/node",  # UNC
        "C:\\DFC\\node",  # os 未知按 Linux 口径：不是 Linux 绝对路径
        "/opt/dfc/no\x00de",  # 控制字符
    ],
)
def test_create_node_rejects_invalid_install_dir(install_dir: str) -> None:
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload(name="node-h", ip="10.0.0.8", install_dir=install_dir))

    assert caught.value.err == "node.install_dir_invalid"
    assert caught.value.http_status == http_status_of("node.install_dir_invalid") == 400
    assert db.conn.statements == []


@pytest.mark.parametrize(
    ("os_name", "install_dir"),
    [
        ("linux", "/srv/dfc/node"),  # 不在允许根内
        ("linux", "/opt/dfcx/node"),  # 只是允许根的字符串前缀，按段比较不算在内
        ("windows", "D:\\DFC\\node"),  # 另一个盘符
    ],
)
def test_create_node_rejects_install_dir_outside_allowed_roots(
    os_name: str, install_dir: str
) -> None:
    """os 已知时登记即校验允许根（契约 :1217）；允许根为空则一律拒绝。"""
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload(name="node-i", ip="10.0.0.10", os=os_name, install_dir=install_dir))

    assert caught.value.err == "node.install_dir_invalid"
    assert caught.value.http_status == http_status_of("node.install_dir_invalid") == 400
    assert db.conn.statements == []


@pytest.mark.parametrize("ssh_port", [0, -1, 65536, 70000, "22", 22.0, 22.5, True, False])
def test_create_node_rejects_invalid_ssh_port(ssh_port: Any) -> None:
    """端口必须是 1..65535 的整数：字符串、浮点、布尔与越界一律 400（契约 :1221）。"""
    db = _Database()
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload(name="node-j", ip="10.0.0.11", ssh_port=ssh_port))

    assert caught.value.err == "node.ssh_port_invalid"
    assert caught.value.http_status == http_status_of("node.ssh_port_invalid") == 400
    assert db.conn.statements == []


def test_create_node_rejects_duplicate_name_or_ip() -> None:
    """契约 :1221：同名或同 IP 已登记 → 409 `node.exists`，且不写新行。"""
    db = _Database({"id": "node-x", "name": "node-a", "ip": "10.0.0.1"})
    with pytest.raises(ApiError) as caught:
        _create(db, **_payload())

    assert caught.value.err == "node.exists"
    assert caught.value.http_status == http_status_of("node.exists") == 409
    assert len(db.conn.statements) == 1, "查重命中后不得再 INSERT"
    assert db.conn.node_insert_params is None
    assert db.conn.installation_insert_params is None


# --------------------------------------------------------------------------- #
# node_item：键名集合与墓碑三键（契约 :1204 / :1230）
# --------------------------------------------------------------------------- #
def test_node_item_returns_null_for_legacy_row() -> None:
    item = node.node_item({"id": "node-old", "name": "node-old", "ip": "10.1.0.1", "status": "online"})
    assert item["os"] is None and item["arch"] is None
    assert set(item) == LIST_KEYS


def test_node_item_passes_platform_through() -> None:
    item = node.node_item(
        {
            "id": "node-new",
            "name": "node-new",
            "ip": "10.1.0.2",
            "os": "windows",
            "arch": "amd64",
            "status": "online",
        }
    )
    assert (item["os"], item["arch"]) == ("windows", "amd64")
    assert set(item) == LIST_KEYS


def test_node_item_detail_adds_only_tombstone_keys() -> None:
    """详情 = LIST_KEYS + 墓碑三键；活动节点三者均为 null（契约 :1230）。"""
    row = {
        "id": "node-detail",
        "name": "node-detail",
        "ip": "10.1.0.3",
        "status": "online",
        # 行里即便有凭据列，DTO 也不得投影出去
        "os_username_cipher": "v1:key:nonce:usercipher",
        "os_password_cipher": "v1:key:nonce:passcipher",
        "credentials_revision": 3,
    }
    item = node.node_item(row, include_tombstones=True)

    assert set(item) == DETAIL_KEYS
    assert (item["deleted_at"], item["deleted_by"], item["delete_operation_id"]) == (None, None, None)
    assert not {"username", "password", "os_username_cipher", "os_password_cipher"} & set(item)


# --------------------------------------------------------------------------- #
# D-165：遗留节点逻辑退役的判定（架构 :2554）
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("row", "missing"),
    [
        (
            {"install_dir": None, "os_username_cipher": None, "os_password_cipher": None},
            ["install_dir", "os_username_cipher", "os_password_cipher"],
        ),
        # 0056 之前的存量行典型形态：安装目录缺、两列密文也没有
        ({"install_dir": None, "os_username_cipher": "v1:a:b:c"}, ["install_dir", "os_password_cipher"]),
        # 空串按缺失算（历史导入可能留空串而不是 NULL）
        ({"install_dir": "  ", "os_username_cipher": "v1:a:b:c", "os_password_cipher": "v1:a:b:d"}, ["install_dir"]),
        # 三值齐全：不需要逻辑退役，走正常下线流程
        (
            {"install_dir": "/opt/dfc/nats", "os_username_cipher": "v1:a:b:c", "os_password_cipher": "v1:a:b:d"},
            [],
        ),
    ],
)
def test_missing_legacy_columns(row: dict[str, Any], missing: list[str]) -> None:
    assert node._missing_legacy_columns(row) == missing


def test_legacy_retirement_reason_is_not_part_of_required_set() -> None:
    """退役三键是标记，不是必填列；判定只看 §9.5.7 的安装目录与两列密文。"""
    assert node._LEGACY_REQUIRED_COLUMNS == (
        "install_dir",
        "os_username_cipher",
        "os_password_cipher",
    )
    # 已退役（三键齐全但有值）的行同样被判为缺列——调用方先由 load_alive_node 过滤
    assert node._missing_legacy_columns(
        {
            "install_dir": None,
            "os_username_cipher": None,
            "os_password_cipher": None,
            "legacy_retired_at": "2026-11-28 05:00:00",
        }
    ) == ["install_dir", "os_username_cipher", "os_password_cipher"]

# --------------------------------------------------------------------------- #
# D-165 守卫：0060 之后合法退役对象只剩「已软删/历史不完整行」，完整行必须拒绝
# --------------------------------------------------------------------------- #
class _LegacyNodeHandle:
    """最小句柄：`_transaction` 会原样 yield 它（有 `fetch_one`、无 `transaction`）。

    `fetch_one` 恒返回同一行；任何写语句都会让用例失败——守卫命中时不允许落库。
    """

    def __init__(self, row: dict[str, Any]) -> None:
        self.row = dict(row)
        self.statements: list[str] = []

    async def fetch_one(self, sql: str, params: Any = ()) -> dict[str, Any]:
        return dict(self.row)

    async def execute(self, sql: str, params: Any = ()) -> Any:
        self.statements.append(sql)
        raise AssertionError(f"退役守卫命中时不应发写语句：{sql}")


def test_retire_legacy_node_refuses_complete_active_node() -> None:
    """三值齐全的活跃节点不得被逻辑退役：400 `node.operation_invalid`，且一行未改。"""
    row = {
        "id": "node-healthy",
        "name": "node-healthy",
        "install_dir": "/opt/dfc/nats",
        "os_username_cipher": "v1:k1:nonceA:cipherA",
        "os_password_cipher": "v1:k1:nonceB:cipherB",
        "deleted_at": None,
        "legacy_retired_at": None,
    }
    handle = _LegacyNodeHandle(row)
    with pytest.raises(ApiError) as blocked:
        asyncio.run(
            node.retire_legacy_node(
                handle, "node-healthy", actor={"id": "u-admin", "account": "admin"}
            )
        )
    assert blocked.value.err == "node.operation_invalid"
    assert http_status_of(blocked.value.err) == 400
    assert "下线" in blocked.value.message
    assert handle.statements == []
    assert handle.row == row


def test_retire_legacy_node_treats_retired_row_as_missing() -> None:
    """已退役的行不属于存活集：按 404 `node.not_found` 处理，不重复写审计。"""
    row = {
        "id": "node-retired",
        "name": "node-retired",
        "install_dir": None,
        "os_username_cipher": None,
        "os_password_cipher": None,
        "deleted_at": None,
        "legacy_retired_at": "2026-11-28 05:00:00",
    }
    handle = _LegacyNodeHandle(row)
    with pytest.raises(ApiError) as blocked:
        asyncio.run(node.retire_legacy_node(handle, "node-retired", actor="admin"))
    assert blocked.value.err == "node.not_found"
    assert http_status_of(blocked.value.err) == 404
    assert handle.statements == []


# --------------------------------------------------------------------------- #
# 遗留节点逻辑退役（D-165）：成功路径
#
# 迁移 0060 的约束 B 让「未退役且三值有空」在库里不可表示，而正常 DELETE 造出的墓碑行
# 三值仍然齐全（会被守卫 400 拒绝），所以 `retire_legacy_node` 真正的成功路径只剩
# restore/import 带进来的历史行，且没有 HTTP 端点。这里用假连接把这条路径的真实语句
# 形状钉住：守卫放行 → 校验操作者 → 收窄 UPDATE → 同事务审计 → 回执四键。
# --------------------------------------------------------------------------- #
class _RetireCursor:
    def __init__(self, row: dict[str, Any] | None) -> None:
        self._row = row

    async def fetchone(self) -> dict[str, Any] | None:
        return self._row


class _RetireHandle:
    """最小假句柄：没有 `transaction`，`_transaction` 会原样 yield 它。"""

    def __init__(self, row: dict[str, Any], *, users: tuple[str, ...] = ("u-admin",)) -> None:
        self.row = dict(row)
        self.users = set(users)
        self.statements: list[str] = []
        self.update_params: Any = None

    async def fetch_one(self, sql: str, params: Any = ()) -> dict[str, Any] | None:
        flat = " ".join(sql.split())
        self.statements.append(flat)
        if "FROM DFC_USER" in flat.upper():
            return {"ok": 1} if (params or (None,))[0] in self.users else None
        if "FROM DFC_NODE" in flat.upper():
            return dict(self.row)
        raise AssertionError(f"退役发了未预期的查询：{sql}")

    async def execute(self, sql: str, params: Any = ()) -> _RetireCursor:
        flat = " ".join(sql.split())
        self.statements.append(flat)
        upper = flat.upper()
        if upper.startswith("UPDATE DFC_NODE"):
            self.update_params = params
            return _RetireCursor(
                {
                    "legacy_retired_at": datetime(2026, 11, 28, 6, 0, 0),
                    "legacy_retired_by": params[0],
                    "legacy_retirement_reason": params[1],
                }
            )
        if upper.startswith("INSERT INTO DFC_AUDIT"):
            return _RetireCursor(None)
        raise AssertionError(f"退役发了未预期的写语句：{sql}")


def _legacy_row(**overrides: Any) -> dict[str, Any]:
    row = {
        "id": "node-legacy",
        "name": "node-legacy",
        "status": "lost",
        "install_dir": None,
        "os_username_cipher": None,
        "os_password_cipher": None,
        "deleted_at": None,
        "legacy_retired_at": None,
    }
    row.update(overrides)
    return row


def test_retire_legacy_node_retires_incomplete_row() -> None:
    """三值有空的（restore/import 历史）行可以退役：收窄 UPDATE + 审计 + 回执四键。"""
    handle = _RetireHandle(_legacy_row())
    receipt = asyncio.run(
        node.retire_legacy_node(
            handle,
            "node-legacy",
            actor={"id": "u-admin", "account": "admin", "name": "admin", "role": "super"},
            reason="存量节点缺安装目录与凭据",
        )
    )
    assert set(receipt) == {
        "node_id",
        "legacy_retired_at",
        "legacy_retired_by",
        "legacy_retirement_reason",
    }
    assert receipt["node_id"] == "node-legacy"
    assert receipt["legacy_retired_by"] == "u-admin"
    assert receipt["legacy_retirement_reason"] == "存量节点缺安装目录与凭据"
    assert receipt["legacy_retired_at"]

    updates = [sql for sql in handle.statements if sql.upper().startswith("UPDATE DFC_NODE")]
    assert len(updates) == 1
    update = updates[0]
    assert "legacy_retired_at = now()" in update
    assert "install_dir = NULL" in update
    assert "os_password_cipher = NULL" in update
    assert "scheduling_disabled = TRUE" in update
    # 收窄条件：不按 deleted_at 过滤（墓碑行也要能退役），且不许重复退役
    assert "WHERE id = %s AND legacy_retired_at IS NULL" in update
    assert "deleted_at" not in update
    assert handle.update_params == ("u-admin", "存量节点缺安装目录与凭据", "node-legacy")
    assert any(sql.upper().startswith("INSERT INTO DFC_AUDIT") for sql in handle.statements)
    # 审计只记操作者/节点/结果，不带任何凭据内容
    audit = next(
        sql for sql in handle.statements if sql.upper().startswith("INSERT INTO DFC_AUDIT")
    )
    assert "cipher" not in audit.lower()


def test_retire_legacy_node_rejects_unknown_operator() -> None:
    """`legacy_retired_by` 是 `dfc_user` 外键：操作者不存在就 400，不做假归属。"""
    handle = _RetireHandle(_legacy_row(), users=())
    with pytest.raises(ApiError) as blocked:
        asyncio.run(
            node.retire_legacy_node(handle, "node-legacy", actor={"id": "u-ghost"})
        )
    assert blocked.value.err == "node.operation_invalid"
    assert http_status_of(blocked.value.err) == 400
    assert "不存在" in blocked.value.message
    assert not [
        sql for sql in handle.statements if sql.upper().startswith("UPDATE DFC_NODE")
    ]
