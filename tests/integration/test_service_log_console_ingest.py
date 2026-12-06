"""控制面 logger → 服务日志 console 来源的定点集成测试（契约 §9.17.3）。

背景：控制服务自己的 logger 过去只写 stderr / `logs/<service>.log`，
`/service-logs/sources` 虽然能看到来源，点开组件却没有行。`control_log` 模块把
INFO 及以上记录接入 spool，这里验证真实链路：真实 PG + 真实 HTTP + 真实
后台落盘线程。

覆盖三件事（对应任务验收）：

1. 控制面 logger 打一行 → `GET /service-logs/{source_id}/entries` 能按
   `source_id / component / instance_id` 查到该行，msg 与 level 正确，
   DEBUG 不下发、WARNING 映射正确；
2. 消息里的 password / DSN / token 等秘密字段值被脱敏，不落 spool；
3. 有界队列满时 `emit()` 不阻塞业务线程，丢弃计数且 spool 里留下
   `reason=capacity` 的缺口，而不是静默丢行。
"""

from __future__ import annotations

import asyncio
import logging
import time
from urllib.parse import quote

import pytest

import support
from dfc.services.system import control_log, service_log

COMPONENT = "dfc-api"
INSTANCE = "api@test-host:4242"
# 登记身份由 control_source_id 决定（尾部 pid 被去掉，同一主机重启复用同一槽位），
# 用例必须用同一个函数算来源标识，否则按手写串去查会 404。
SOURCE_ID = service_log.control_source_id(COMPONENT, INSTANCE)


# --------------------------------------------------------------------------- #
# 夹具与工具
# --------------------------------------------------------------------------- #
@pytest.fixture(autouse=True)
def _spool(tmp_path, monkeypatch):
    """每个用例独立 spool 与写者状态目录，避免测试之间串 generation/sequence。"""
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("DFC_SERVICE_LOG_STATE_DIR", str(tmp_path / "control-log-state"))
    service_log.reset_cursor_key()
    yield


def _entries_path(source_id: str) -> str:
    # `@` `:` 都转义：路由按 path segment 解码，不会把实例串拆开。
    return f"/service-logs/sources/{quote(source_id, safe='')}/entries"


async def _wait_entries(api: support.Api, token: str, source_id: str,
                        *, contains: tuple[str, ...] = (),
                        timeout: float = 8.0) -> dict:
    """轮询到至少一行（页面 5s 轮询的真实语义：来源刚建好时可能还是 503）。

    `contains` 里的标记必须都出现：后台线程是分批 flush 的，只等「非空」会
    读到只有接入提示、还没有被测行的中间态。
    """
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        resp = await api.get(_entries_path(source_id), token=token)
        last = resp
        if resp.status == 200 and resp.data.get("items"):
            messages = [item["msg"] for item in resp.data["items"]]
            if all(any(marker in msg for msg in messages) for marker in contains):
                return resp.data
        await asyncio.sleep(0.05)
    raise AssertionError(f"8s 内没有读到控制面日志行：{getattr(last, 'raw', last)}")


def _run(api_db: str, scenario) -> None:
    support.run(lambda: _drive(api_db, scenario))


async def _drive(api_db: str, scenario) -> None:
    async with support.running_api(api_db) as api:
        await scenario(api)


# --------------------------------------------------------------------------- #
# 1) logger → spool → HTTP entries
# --------------------------------------------------------------------------- #
def test_console_logger_line_is_readable_via_entries(api_db: str) -> None:
    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        sink = control_log.start_control_log_sink(component=COMPONENT, instance_id=INSTANCE)
        try:
            logger = logging.getLogger("dfc.test.console")
            logger.setLevel(logging.DEBUG)
            logger.debug("这条 DEBUG 不应出现在 console 来源")
            logger.info("组件控制台冒烟 marker=%s", "CONSOLE-9F3A")
            logger.warning("降级告警 marker=%s", "WARN-7C21")

            data = await _wait_entries(
                api, admin, SOURCE_ID, contains=("CONSOLE-9F3A", "WARN-7C21")
            )
            items = data["items"]
            messages = [item["msg"] for item in items]

            marker = next(item for item in items if "CONSOLE-9F3A" in item["msg"])
            assert marker["level"] == "INFO"
            assert not any("DEBUG 不应出现" in msg for msg in messages), messages
            warn = next(item for item in items if "WARN-7C21" in item["msg"])
            assert warn["level"] == "WARNING"
            # 时间口径：UTC RFC3339（契约要求 utcnow）。
            assert marker["ts"].endswith("Z")

            sources = await api.get("/service-logs/sources", token=admin)
            assert sources.status == 200, sources.raw
            (source,) = [
                item for item in sources.data["items"] if item["source_id"] == SOURCE_ID
            ]
            assert source["scope"] == "control"
            assert source["component"] == COMPONENT
            assert source["instance_id"] == INSTANCE
        finally:
            sink.stop()

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2) 脱敏：秘密字段值不落盘
# --------------------------------------------------------------------------- #
def test_secret_values_are_redacted_before_spool(api_db: str) -> None:
    password = "S3cr3tPW#2026"
    token = "tok-live-7f3a9c"
    bare = "BareSecret#42"

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        sink = control_log.start_control_log_sink(
            component=COMPONENT, instance_id=INSTANCE, secrets=(bare,)
        )
        try:
            logging.getLogger("dfc.test.secret").setLevel(logging.DEBUG)
            logging.getLogger("dfc.test.secret").info(
                "连接串 postgresql://dfc:%s@db:5432/dfc password=%s token=%s credential=%s",
                password,
                password,
                token,
                bare,
            )
            data = await _wait_entries(api, admin, SOURCE_ID, contains=("***",))
            joined = "\n".join(item["msg"] for item in data["items"])
            assert "***" in joined, joined
            for secret in (password, token, bare):
                assert secret not in joined, joined
        finally:
            sink.stop()

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3) 队列满：不阻塞、丢弃计数、留下 capacity 缺口
# --------------------------------------------------------------------------- #
def test_full_queue_drops_without_blocking_and_records_gap() -> None:
    sink = control_log.ControlLogSink(
        component=COMPONENT,
        instance_id="api@test-host:6363",
        capacity=2,
        flush_interval=0.05,
    )
    root = logging.getLogger()
    root.addHandler(sink.handler)
    overflow_logger = logging.getLogger("dfc.test.overflow")
    overflow_logger.setLevel(logging.DEBUG)
    try:
        started = time.monotonic()
        for index in range(50):
            overflow_logger.info("overflow line %d", index)
        elapsed = time.monotonic() - started
        stats = sink.stats
    finally:
        root.removeHandler(sink.handler)

    # 无磁盘 IO、无 sleep：50 次 emit 必须是内存级耗时。
    assert elapsed < 1.0, f"emit 被阻塞了：{elapsed:.3f}s"
    assert stats["queued"] == 2, stats
    assert stats["dropped"] >= 40, stats

    sink.start()
    try:
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            try:
                page = service_log.read_page(sink.source_id, limit=100)
            except Exception:  # noqa: BLE001 - 来源尚未落盘
                page = None
            if page and page["items"]:
                break
            time.sleep(0.05)
        else:  # pragma: no cover - 失败时给出可诊断路径
            raise AssertionError(
                f"8s 内队列未落盘：stats={sink.stats} root={service_log.spool_root()}"
            )
    finally:
        sink.stop()

    page = service_log.read_page(sink.source_id, limit=100)
    assert [item["msg"] for item in page["items"]][0].startswith("overflow line 0")
    assert [gap["reason"] for gap in page["gaps"]] == ["capacity"], page["gaps"]
    assert page["gaps"][0]["from_sequence"] == 3
    assert page["gaps"][0]["to_sequence"] == 50
