"""条目 39 真实证据探针：真实 worker/report 日志文件 → 真 LogUploader → 真 HTTP → spool → 三端点读回。

与 `tests/integration/test_reporter_ingest_roundtrip.py` 的差别：

* **日志内容来自真实进程写出的文件**（本机 `logs/dfc-worker.log`、`logs/dfc-report.log`，
  由正在运行的 `dfc.cli.worker` / `dfc.cli.report` 进程按 `dfc/cli/common.py:85`
  `setup_logging()` 写入），不是测试里现造的 JSONL；
* 三个端点全部走一遍：`POST /api/v1/nodes/{id}/runtime-log-batches`（LogUploader 内部）、
  `GET /api/v1/service-logs/sources`（列来源，真实上传登记出来的 source）、
  `GET /api/v1/service-logs/sources/{id}/entries`（读回条目）。

运行（Windows，Py3.13，全局环境）：

    cd /c/Users/black/Desktop/WorkerSpace/DFC
    PYTHONIOENCODING=utf-8 DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_ops_real \
      python deploy/evidence/task39-runtime-log-chain-probe.py

注意：真实日志目录里有 dev 上报表自身的 `.reporter-state`，本探针改用临时 state_dir，
绝不覆盖那份状态（否则会打乱正在跑的 dfc-report 的序号水位）。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
for extra in (ROOT, ROOT / "tests"):  # `tests/support.py` 直接 import
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

DBNAME = os.environ.get("DFC_TEST_DB", "dfc_ops_real")
PASSWORD = os.environ.get("DFC_PGPW", "111111")
DSN = f"postgresql://postgres:{PASSWORD}@127.0.0.1:5432/{DBNAME}"

os.environ["DFC_SECRET_KEY"] = base64.b64encode(bytes(range(32))).decode("ascii")
os.environ.pop("DFC_SECRET_KEY_OLD", None)
os.environ["DFC_NODE_INSTALL_ROOTS_LINUX"] = json.dumps(["/opt/dfc"])
os.environ.pop("DFC_NODE_INSTALL_ROOTS_WINDOWS", None)

if sys.platform == "win32":  # psycopg 异步连接不支持 ProactorEventLoop
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

SPOOL = Path(tempfile.mkdtemp(prefix="task39-spool-"))
os.environ["DFC_SERVICE_LOG_DIR"] = str(SPOOL)

import psycopg  # noqa: E402
from psycopg.types.json import Jsonb  # noqa: E402

import support  # noqa: E402

import dfc.app as app_module  # noqa: E402
import dfc.config as dfc_config  # noqa: E402
from dfc.cli import reporter  # noqa: E402
from dfc.services.system import service_log  # noqa: E402
from dfc.web.handlers import node as node_handlers  # noqa: E402
from dfc.web.handlers.ext import node_identity as node_identity_handlers  # noqa: E402
from dfc.web.handlers.ext import service_log as service_log_handlers  # noqa: E402

NODE_ID = "nd_rl39"
TOKEN = "task39-real-report-token-0123456789abcd"
SOURCES = ("dfc-worker", "dfc-report")
REAL_LOG_DIR = Path(dfc_config.LOG_DIR)


class _HttpTransport:
    """真 urllib 传输层（与 `tests/integration/test_reporter_ingest_roundtrip.py` 同款）。

    生产路径要求 https（`_prepare_transport()` 对 http 判定 `tls_required` 并拒绝上送），
    本探针的服务是同进程 127.0.0.1 明文端口，所以要显式注入传输层；请求本身仍是真实
    HTTP 往返（Bearer report 凭据 → 真实 handler → 真实 spool）。
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, url: str, token: str, body: bytes, timeout: float) -> tuple[int, Any, dict[str, str]]:
        import urllib.error
        import urllib.request

        request = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json; charset=UTF-8",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw = response.read().decode("utf-8", "replace")
                payload = json.loads(raw) if raw else {}
                headers = dict(response.headers)
                self.calls.append({"url": url, "status": response.status, "bytes": len(body)})
                return response.status, payload, headers
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
            except ValueError:
                payload = {"raw": raw}
            headers = dict(exc.headers or {})
            self.calls.append({"url": url, "status": exc.code, "bytes": len(body)})
            return exc.code, payload, headers


def _mount_routes() -> None:
    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged: list[tuple[str, Any]] = []
    for pattern, handler in (
        list(node_handlers.ROUTES)
        + list(node_identity_handlers.ROUTES)
        + list(service_log_handlers.ROUTES)
    ):
        if pattern not in patterns:
            merged.append((pattern, handler))
    merged.extend(app_module.ROUTES)
    app_module.ROUTES = merged


def _seed_identity() -> None:
    digest = hashlib.sha256(TOKEN.encode("utf-8")).hexdigest()
    with psycopg.connect(DSN) as conn:
        conn.execute(
            "INSERT INTO dfc_node(id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats',"
            " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
            " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            (NODE_ID, f"{NODE_ID}-1", "10.0.0.39"),
        )
        conn.execute(
            "INSERT INTO dfc_node_identity (principal, node_id, token_hash,"
            " allowed_roles_json, state, created_by, created_at, issuance_method,"
            " issuance_path, issuance_idempotency_key, issuance_request_sha256,"
            " issuance_receipt)"
            " VALUES (%s, %s, %s, %s, 'active',"
            " (SELECT id::text FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s)"
            " ON CONFLICT (principal) DO UPDATE SET token_hash = EXCLUDED.token_hash,"
            " allowed_roles_json = EXCLUDED.allowed_roles_json, state = 'active'",
            (
                f"node:{NODE_ID}",
                NODE_ID,
                digest,
                Jsonb(["report"]),
                f"/nodes/{NODE_ID}/identities",
                str(uuid.uuid4()),
                "a" * 64,
                Jsonb({"node_id": NODE_ID}),
            ),
        )
        conn.commit()


async def _admin_token(api: Any) -> str:
    resp = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)
    if resp.status == 200:
        rotated = await api.put(
            "/auth/password",
            token=resp.data["token"],
            body={
                "old_password": support.ADMIN_PASSWORD,
                "new_password": support.ADMIN_READY_PASSWORD,
            },
        )
        if rotated.status != 200:
            raise SystemExit(f"改密失败: {rotated.status} {rotated.raw[:300]}")
        print("[引导] 用初始口令登录并完成强制改密 -> 200")
        return resp.data["token"]
    resp = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)
    if resp.status != 200:
        raise SystemExit(f"引导超管登录失败: {resp.status} {resp.raw[:300]}")
    print("[引导] 库里口令已是 ready 口令，直接登录 -> 200")
    return resp.data["token"]


def _now() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S%z")


async def _entries_page(api: Any, admin: str, source_id: str, cursor: str | None, limit: int) -> Any:
    suffix = f"?limit={limit}"
    if cursor:
        suffix += f"&cursor={cursor}"
    return await api.get(f"/service-logs/sources/{source_id}/entries{suffix}", token=admin)


async def _count_entries(api: Any, admin: str, source_id: str) -> tuple[int, int, int, list[str]]:
    """分页读回全部条目：返回 (条数, 最小序号, 最大序号, 缺口码列表)。"""

    total = 0
    lo: int | None = None
    hi: int | None = None
    gaps: list[str] = []
    cursor: str | None = None
    for _ in range(50):
        resp = await _entries_page(api, admin, source_id, cursor, 200)
        if resp.status != 200:
            raise SystemExit(f"读回失败: {resp.status} {resp.raw[:400]}")
        data = resp.data
        for item in data.get("items") or []:
            total += 1
            seq = int(item["sequence"])
            lo = seq if lo is None else min(lo, seq)
            hi = seq if hi is None else max(hi, seq)
        for gap in data.get("gaps") or []:
            gaps.append(f"{gap.get('from_sequence')}..{gap.get('to_sequence')}:{gap.get('reason')}")
        cursor = data.get("next_cursor")
        if not cursor or not data.get("has_more"):
            break
    return total, lo or 0, hi or 0, gaps


async def _scenario(api: Any) -> None:
    admin = await _admin_token(api)
    _seed_identity()
    print(f"[准备] 节点 {NODE_ID} 与 report 凭据已就绪（allowed_roles=['report']）")

    # ---------------- 1) 真实日志文件的事实 ----------------
    print("\n=== 1) 真实日志文件（由运行中的 worker/report 进程写入）===")
    log_files: dict[str, Path] = {}
    for source in SOURCES:
        path = REAL_LOG_DIR / f"{source}.log"
        if not path.is_file():
            raise SystemExit(f"缺少真实日志文件: {path}")
        lines = sum(1 for _ in path.open("rb"))
        log_files[source] = path
        print(f"  {source}: {path}  {path.stat().st_size} 字节, {lines} 行")

    # ---------------- 2) 真实 LogUploader → 真 HTTP ----------------
    print("\n=== 2) 真实 LogUploader 分批上送（真 urllib → 真 HTTP）===")
    state_dir = SPOOL / ".reporter-state"
    transport = _HttpTransport()
    uploader = reporter.LogUploader(
        api_url=api.base_url,
        node_id=NODE_ID,
        token=TOKEN,
        log_dir=REAL_LOG_DIR,
        state_dir=state_dir,
        sources=SOURCES,
        transport=transport,
        source_budget=8 * 1024 * 1024,
        node_budget=16 * 1024 * 1024,
        max_attempts=2,
    )
    print(f"  transport={uploader.transport_status} reason={uploader.disabled_reason!r}")
    print(f"  state_dir={state_dir}（临时目录，不碰 dev 上报的 .reporter-state）")

    rounds = 0
    codes: list[int] = []
    previous = {source: (0, 0) for source in SOURCES}
    for _ in range(6):
        code = await asyncio.to_thread(uploader.run_once)
        codes.append(code)
        rounds += 1
        state = {source: uploader._load_state(source) for source in SOURCES}
        progress = {
            source: (int(state[source].get("accepted_through") or 0), int(state[source].get("next_sequence") or 1))
            for source in SOURCES
        }
        print(f"  第 {rounds} 轮 run_once -> exit={code} 水位={progress}")
        if code != 0:
            break
        if progress == previous:
            break
        previous = progress

    for source in SOURCES:
        state = uploader._load_state(source)
        print(
            f"  {source} 最终水位: accepted_through={state.get('accepted_through')} "
            f"next_sequence={state.get('next_sequence')} generation={state.get('generation')} "
            f"acked_offset={state.get('acked_offset')} stopped={state.get('stopped')}"
        )

    print(
        f"  真实 HTTP 批次请求 {len(transport.calls)} 次，状态="
        f"{[call['status'] for call in transport.calls]}"
    )

    # ---------------- 3) GET /service-logs/sources（真实登记出来的来源） ----------------    print("\n=== 3) GET /api/v1/service-logs/sources?node_id=... ===")
    listed = await api.get(f"/service-logs/sources?node_id={NODE_ID}&limit=20", token=admin)
    print(f"  HTTP {listed.status}")
    if listed.status != 200:
        raise SystemExit(f"列来源失败: {listed.raw[:400]}")
    items = listed.data.get("items") or []
    for item in items:
        print(
            f"  source_id={item.get('source_id')} scope={item.get('scope')} "
            f"component={item.get('component')} generation={item.get('source_generation')} "
            f"state={item.get('collection_state')} gap={item.get('gap')} "
            f"last_received_at={item.get('last_received_at')}"
        )
    found = {item.get("component"): item.get("source_id") for item in items}
    print(f"  本节点来源数={len(items)}，组件映射={found}")

    # ---------------- 4) GET .../entries 读回 ----------------
    print("\n=== 4) GET /api/v1/service-logs/sources/{id}/entries 读回 ===")
    for source in SOURCES:
        source_id = found.get(source)
        if not source_id:
            print(f"  {source}: 未登记来源（跳过）")
            continue
        total, lo, hi, gaps = await _count_entries(api, admin, source_id)
        contiguous = (hi - lo + 1 == total) if total else True
        print(
            f"  {source_id}: 读回 {total} 条, 序号 {lo}..{hi}, 窗口内连续={contiguous}, gaps={gaps or '[]'}"
        )
        tail = await _entries_page(api, admin, source_id, None, 3)
        for item in (tail.data.get("items") or [])[:2]:
            message = str(item.get("msg") or "")[:90]
            print(
                f"    样例 seq={item.get('sequence')} ts={item.get('ts')} "
                f"level={item.get('level')} logger={item.get('logger')} msg={message!r}"
            )

    # ---------------- 5) 与本地文件行数对账 ----------------
    print("\n=== 5) 对账（本地真实文件行数 / 上报水位 / 服务端条目数）===")
    for source in SOURCES:
        source_id = found.get(source)
        state = uploader._load_state(source)
        server_total = (await _count_entries(api, admin, source_id))[0] if source_id else 0
        local_lines = sum(1 for _ in log_files[source].open("rb"))
        print(
            f"  {source}: 本地 {local_lines} 行, accepted_through={state.get('accepted_through')}, "
            f"服务端读回 {server_total} 条"
        )
    print(f"\n[时间] {_now()}  spool={SPOOL}")


async def _main() -> None:
    _mount_routes()
    service_log.reset_cursor_key()
    async with support.running_api(DSN) as api:
        print(f"[服务] 真实 HTTP 服务已起：{api.base_url}（库 {DBNAME}）")
        await _scenario(api)


if __name__ == "__main__":
    asyncio.run(_main())
