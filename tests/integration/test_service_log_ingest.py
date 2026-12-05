"""契约 §9.17.2 / §9.17.3 运行日志上传侧（report 机器端点）集成测试。

被测路由是 ``POST /api/v1/nodes/{id}/runtime-log-batches``：只认当前有效的 report
节点凭据（``Authorization: Bearer <节点令牌>``），不接受用户会话，并把
``source_id`` 绑定到路径里的 node。断言口径：

* 成功响应精确 ``{accepted_through, source_generation}``，不带其它字段；
* 同序同内容重投幂等（不产生重复行、水位不变），同序异内容 409
  ``log.sequence_conflict``；
* 四键必填、未知键拒绝、entries/gaps 至少一者非空、单条 ≤8KiB（超长只截断
  ``msg`` 并标 ``truncated``）、批 ≤200 条且整个请求 ≤256KiB，超限 413；
* ``generation`` 切换由上报身份核验，迟到旧代际 409 ``log.cursor_expired``；
* 缺口必须显式 ``gaps`` 声明，未声明洞不能跳进度。
"""

from __future__ import annotations

import hashlib
import json
import uuid

import psycopg
import pytest
from psycopg.types.json import Jsonb

import support
from dfc.services.system import service_log

NODE_ID = "nd_rl"
OTHER_NODE = "nd_other"
REPORT = "dfc-report"
SOURCE = f"node:{NODE_ID}:{REPORT}"
TOKEN = "rl-report-token-0123456789abcdef"
OTHER_TOKEN = "rl-other-report-token-0123456789abcdef"
TS = "2026-12-01T10:00:00Z"


# --------------------------------------------------------------------------- #
# 夹具与工具
# --------------------------------------------------------------------------- #
@pytest.fixture(autouse=True)
def _spool(tmp_path, monkeypatch):
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    service_log.reset_cursor_key()
    yield


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _seed_node_identity(api_db: str, *, node_id: str = NODE_ID,
                        roles: list[str] | None = None,
                        token: str | None = None) -> None:
    """登记一台在线节点 + 一条 report 身份（token_hash 只存裸 sha256）。"""
    digest = hashlib.sha256((token or TOKEN).encode("utf-8")).hexdigest()
    # 每台节点一个独立 IP：dfc_node.ip 上有唯一约束 uq_node_ip。
    ip = "10.0.0.21" if node_id == NODE_ID else f"10.0.0.{22 + (hash(node_id) % 100)}"
    _seed(
        api_db,
        [
            (
                "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
                " os_username_cipher, os_password_cipher)"
                " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats',"
                " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
                " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD') ON CONFLICT (id) DO NOTHING",
                (node_id, f"{node_id}-1", ip),
            ),
            (
                "INSERT INTO dfc_node_identity (principal, node_id, token_hash,"
                " allowed_roles_json, state, created_by, created_at, issuance_method,"
                " issuance_path, issuance_idempotency_key, issuance_request_sha256,"
                " issuance_receipt)"
                " VALUES (%s, %s, %s, %s, 'active',"
                " (SELECT id::text FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s)",
                (
                    f"node:{node_id}",
                    node_id,
                    digest,
                    Jsonb(roles or ["report"]),
                    f"/nodes/{node_id}/identities",
                    str(uuid.uuid4()),
                    "a" * 64,
                    Jsonb({"node_id": node_id}),
                ),
            ),
        ],
    )


def _run(api_db: str, scenario) -> None:
    support.run(lambda: _drive(api_db, scenario))


async def _drive(api_db: str, scenario) -> None:
    async with support.running_api(api_db) as api:
        await scenario(api)


def _entry(sequence: int, *, level: str = "INFO", msg: str | None = None,
           ts: str = TS) -> dict:
    return {
        "sequence": sequence,
        "ts": ts,
        "level": level,
        "logger": "dfc.report",
        "msg": msg if msg is not None else f"第 {sequence} 行",
    }


def _batch(*, entries=None, gaps=None, source_id: str = SOURCE,
           generation: int = 1) -> dict:
    return {
        "source_id": source_id,
        "source_generation": generation,
        "entries": entries if entries is not None else [],
        "gaps": gaps if gaps is not None else [],
    }


async def _post(api: support.Api, body, *, token: str | None = TOKEN,
                node_id: str = NODE_ID):
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return await api.post(
        f"/nodes/{node_id}/runtime-log-batches",
        body=body,
        headers=headers,
        idempotency_key=None,
    )


# --------------------------------------------------------------------------- #
# 凭据绑定
# --------------------------------------------------------------------------- #
def test_ingest_requires_report_node_credentials(api_db: str) -> None:
    def seed() -> None:
        _seed_node_identity(api_db)
        _seed_node_identity(api_db, node_id=OTHER_NODE, token=OTHER_TOKEN)

    seed()

    async def scenario(api: support.Api) -> None:
        body = _batch(entries=[_entry(1)])

        anonymous = await _post(api, body, token=None)
        assert anonymous.status == 401, anonymous.raw
        assert anonymous.err == "auth.required"

        unknown = await _post(api, body, token="not-a-node-token")
        assert unknown.status == 401, unknown.raw
        assert unknown.err == "auth.required"

        # 用户会话令牌不是节点身份，同样不能上传。
        admin = await api.ready_token()
        by_user = await _post(api, body, token=admin)
        assert by_user.status == 401, by_user.raw
        assert by_user.err == "auth.required"

        # 身份令牌有效，但上报的 source_id 属于另一台节点 → 403。
        # （令牌本身与路径节点不匹配会先被 authenticate_node 以 401 拒绝。）
        other = await _post(api, body, token=OTHER_TOKEN, node_id=OTHER_NODE)
        assert other.status == 403, other.raw
        assert other.err == "auth.forbidden"

    _run(api_db, scenario)


def test_ingest_role_scope_and_source_shape(api_db: str) -> None:
    def seed() -> None:
        # 只有 worker 角色的身份不能上送运行日志。
        _seed_node_identity(api_db, roles=["worker"])

    seed()

    async def scenario(api: support.Api) -> None:
        denied = await _post(api, _batch(entries=[_entry(1)]))
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden"

        # 控制源、monitor 组件、别的节点命名都不是本端点的合法来源。
        for source_id in ("control:dfc-api:api-1", f"node:{NODE_ID}:dfc-monitor",
                          f"node:{OTHER_NODE}:dfc-report"):
            resp = await _post(api, _batch(source_id=source_id, entries=[_entry(1)]))
            assert resp.status in (400, 403), (source_id, resp.raw)
            assert resp.err in ("common.bad_param", "auth.forbidden"), resp.raw

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 成功路径与幂等
# --------------------------------------------------------------------------- #
def test_ingest_commits_and_is_idempotent(api_db: str) -> None:
    _seed_node_identity(api_db)
    body = _batch(entries=[_entry(1), _entry(2), _entry(3)])

    async def scenario(api: support.Api) -> None:
        first = await _post(api, body)
        assert first.status == 200, first.raw
        assert first.data == {"accepted_through": 3, "source_generation": 1}, first.data

        meta = service_log.load_source(SOURCE)
        assert meta is not None
        assert meta["accepted_through"] == 3
        assert meta["latest_sequence"] == 3

        # 原批重投：200、水位不变、不产生重复行。
        again = await _post(api, body)
        assert again.status == 200, again.raw
        assert again.data == {"accepted_through": 3, "source_generation": 1}
        page = service_log.read_page(SOURCE)
        assert [item["sequence"] for item in page["items"]] == [1, 2, 3]
        assert service_log.load_source(SOURCE)["accepted_through"] == 3

        # 下一批从 4 继续，水位推进。
        second = await _post(api, _batch(entries=[_entry(4)]))
        assert second.status == 200, second.raw
        assert second.data["accepted_through"] == 4

        # 同序异内容：409，且不写入任何内容。
        conflict = await _post(
            api, _batch(entries=[_entry(2, msg="被改过的内容")])
        )
        assert conflict.status == 409, conflict.raw
        assert conflict.err == "log.sequence_conflict"
        page = service_log.read_page(SOURCE)
        assert [item["sequence"] for item in page["items"]] == [1, 2, 3, 4]
        assert page["items"][1]["msg"] == "第 2 行"

    _run(api_db, scenario)


def test_ingest_gap_declaration_and_generation_switch(api_db: str) -> None:
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        ahead = await _post(api, _batch(entries=[_entry(3), _entry(4)]))
        assert ahead.status == 400, ahead.raw
        assert ahead.err == "common.bad_param"
        assert service_log.load_source(SOURCE) is None

        # 显式缺口声明 1-2，然后从 3 继续。
        with_gap = await _post(
            api,
            _batch(entries=[_entry(3)], gaps=[
                {"from_sequence": 1, "to_sequence": 2, "reason": "capacity"},
            ]),
        )
        assert with_gap.status == 200, with_gap.raw
        assert with_gap.data["accepted_through"] == 3
        page = service_log.read_page(SOURCE)
        assert page["gaps"] == [
            {"reason": "capacity", "from_sequence": 1, "to_sequence": 2}
        ]

        # 代际 2：旧代际被原子关闭，新代际从 sequence 1 开始。
        switched = await _post(api, _batch(entries=[_entry(1)], generation=2))
        assert switched.status == 200, switched.raw
        assert switched.data == {"accepted_through": 1, "source_generation": 2}
        page = service_log.read_page(SOURCE)
        assert [item["sequence"] for item in page["items"]] == [1]
        assert page["source"]["source_generation"] == 2

        # 迟到的旧代际批次不再接收。
        late = await _post(api, _batch(entries=[_entry(5)], generation=1))
        assert late.status == 409, late.raw
        assert late.err == "log.cursor_expired"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 校验与预算
# --------------------------------------------------------------------------- #
def test_ingest_validation_rejects_whole_batch(api_db: str) -> None:
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        cases = {
            "缺 source_generation": {
                "source_id": SOURCE, "entries": [_entry(1)], "gaps": [],
            },
            "未知顶层键": {
                "source_id": SOURCE, "source_generation": 1,
                "entries": [_entry(1)], "gaps": [], "extra": 1,
            },
            "未知条目键": _batch(entries=[dict(_entry(1), path="/etc/passwd")]),
            "entries/gaps 全空": _batch(),
            "非法 level": _batch(entries=[_entry(1, level="TRACE")]),
            "重复序列": _batch(entries=[_entry(1), _entry(1)]),
            "缺口与条目重叠": _batch(
                entries=[_entry(1)],
                gaps=[{"from_sequence": 1, "to_sequence": 2, "reason": "expired"}],
            ),
            "缺口互相重叠": _batch(gaps=[
                {"from_sequence": 1, "to_sequence": 2, "reason": "expired"},
                {"from_sequence": 2, "to_sequence": 3, "reason": "capacity"},
            ]),
            "非法时间": _batch(entries=[_entry(1, ts="2026-12-01 10:00:00")]),
        }
        for label, body in cases.items():
            resp = await _post(api, body)
            assert resp.status == 400, (label, resp.raw)
            assert resp.err == "common.bad_param", (label, resp.raw)

        # 非法批整批拒绝：一次坏批之后来源仍然干净。
        assert service_log.load_source(SOURCE) is None

    _run(api_db, scenario)


def test_ingest_budget_limits(api_db: str) -> None:
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        too_many = _batch(
            entries=[_entry(i) for i in range(1, 201)],
            gaps=[{"from_sequence": 201, "to_sequence": 202, "reason": "capacity"}],
        )
        over_count = await _post(api, too_many)
        assert over_count.status == 413, over_count.raw
        assert over_count.err == "common.request_too_large"

        # 条数没超但整体字节超 256KiB：整个请求被拒绝（不能只按条数判断）。
        oversized = _batch(
            entries=[_entry(i, msg="y" * 1500) for i in range(1, 191)]
        )
        oversized_body = json.dumps(oversized, ensure_ascii=False).encode("utf-8")
        assert len(oversized_body) > service_log.MAX_BATCH_BYTES
        over_bytes = await _post(api, oversized)
        assert over_bytes.status == 413, over_bytes.raw
        assert over_bytes.err == "common.request_too_large"

        # 单条超过 8KiB：只截断白名单 msg 并标 truncated，仍然成功。
        long_msg = "z" * 9000
        accepted = await _post(api, _batch(entries=[_entry(1, msg=long_msg)]))
        assert accepted.status == 200, accepted.raw
        page = service_log.read_page(SOURCE)
        (entry,) = page["items"]
        assert entry["truncated"] is True
        assert len(entry["msg"]) < len(long_msg)
        assert entry["msg"].endswith("…")

    _run(api_db, scenario)
