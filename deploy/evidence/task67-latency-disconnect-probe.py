#!/usr/bin/env python3
"""task67 见证脚本：真实 PG 网络延迟 / 真实断连 + Windows OS 排他锁。

不 mock 任何环节：
  * 延迟用本机 TCP 代理（127.0.0.1:随机端口 -> 127.0.0.1:5432，每方向固定延迟）实现，
    续期请求真的在网络上被拖慢；
  * 断连是把代理监听与在途连接一起关掉（真实 Connection refused），再让 keeper 续期；
  * OS 排他用两个真实子进程抢同一把 ``run/node.lock``。

跑法（本机）：
    cd /c/Users/black/Desktop/WorkerSpace/DFC
    PYTHONIOENCODING=utf-8 DFC_ENV=test python deploy/evidence/task67-latency-disconnect-probe.py
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dfc.cli import common  # noqa: E402
from dfc.cli.servicectl import (  # noqa: E402
    SUPERVISOR_LOCK_NAME,
    acquire_lock,
    probe_supervisor,
)
from dfc.store.pg import Database  # noqa: E402

PG_HOST, PG_PORT = "127.0.0.1", 5432
PG_USER, PG_PW = "postgres", "111111"
TEST_DB = os.environ.get("DFC_TEST_DB", "dfc_ops_real")
DEV_DB = "dfc"
DSN_DIRECT = f"postgresql://{PG_USER}:{PG_PW}@{PG_HOST}:{PG_PORT}/{TEST_DB}"


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def dsn_via(port: int, db: str = TEST_DB) -> str:
    return f"postgresql://{PG_USER}:{PG_PW}@127.0.0.1:{port}/{db}"


class DelayingProxy:
    """127.0.0.1:<随机> -> 127.0.0.1:5432，每方向延迟 ``delay`` 秒；``cut()`` 真断连。"""

    def __init__(self, delay: float) -> None:
        self.delay = float(delay)
        self.port = 0
        self.refuse = False
        self._server: asyncio.AbstractServer | None = None
        self._streams: set[asyncio.StreamWriter] = set()
        self.accepted = 0

    async def start(self) -> int:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = int(self._server.sockets[0].getsockname()[1])
        return self.port

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.refuse:
            writer.close()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(PG_HOST, PG_PORT)
        except OSError:
            writer.close()
            return
        self.accepted += 1
        self._streams.update({writer, up_writer})

        async def pump(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while True:
                    chunk = await src.read(65536)
                    if not chunk:
                        break
                    if self.delay:
                        await asyncio.sleep(self.delay)
                    dst.write(chunk)
                    await dst.drain()
            except (ConnectionResetError, BrokenPipeError, OSError):
                pass
            finally:
                dst.close()

        await asyncio.gather(pump(reader, up_writer), pump(up_reader, writer))

    async def cut(self) -> None:
        """关监听 + 断在途连接：之后的新连接就是真实的 Connection refused。

        注意不要 `await server.wait_closed()`：它要等所有 handler 结束，而 handler 正卡在
        `read()` 上——先断流、再关监听，handler 才会因为这些 EOF 自己退出。
        """
        self.refuse = True
        if self._server is not None:
            self._server.close()
            self._server = None
        for stream in list(self._streams):
            try:
                stream.close()
            except Exception:  # noqa: BLE001 - 断连路径上关流失败不影响结论
                pass
        self._streams.clear()
        await asyncio.sleep(0.1)


async def safe_close(db: Database) -> None:
    """断连后的池关闭可能等在对端上；给个上界，别让收尾吃掉结论。"""
    try:
        await asyncio.wait_for(db.close(), 15)
    except Exception as exc:  # noqa: BLE001 - 收尾失败只记录，不改变已验证的事实
        log(f"关闭连接池未在 15s 内完成：{type(exc).__name__}")


async def row(db: Database, role: str, scope: str) -> dict | None:
    return await db.fetch_one(
        "SELECT owner_instance_id, epoch, lease_until, lease_until - now() AS remaining,"
        " now() AS db_now FROM dfc_role_lease WHERE role = %s AND scope = %s",
        (role, scope),
    )


def show(label: str, data: dict | None) -> None:
    if data is None:
        log(f"{label}: <无行>")
        return
    log(
        f"{label}: owner={data['owner_instance_id']} epoch={data['epoch']} "
        f"lease_until={data['lease_until']:%Y-%m-%d %H:%M:%S.%f} "
        f"remaining={data['remaining']} db_now={data['db_now']:%H:%M:%S.%f}"
    )


async def phase_latency() -> None:
    print("\n=== A. 真实 PG 延迟：续期被拖过 TTL → 他人接管 → keeper fail closed ===", flush=True)
    scope = f"task67-lat-{int(time.time())}"
    ttl = 3.0
    proxy = DelayingProxy(delay=3.0)
    port = await proxy.start()
    log(f"代理 127.0.0.1:{port} -> {PG_HOST}:{PG_PORT}，每方向延迟 3.0s（一次续期往返 ≥6s）")

    proxied = Database(
        dsn_via(port), name="task67-lat", wait_timeout=30.0, statement_timeout_ms=60000
    )
    offsetted = Database(DSN_DIRECT, name="task67-lat-observer")
    await proxied.open()
    await offsetted.open()
    try:
        t0 = time.monotonic()
        epoch = await common.acquire_role_lease(
            offsetted, role="scheduler", scope=scope, owner_instance_id="lat:a", ttl_seconds=ttl
        )
        log(f"lat:a 拿到租约 epoch={epoch} ttl={ttl}s，interval={common.lease_renew_interval(ttl)}s"
            f"（LEASE_RENEW_DIVISOR={common.LEASE_RENEW_DIVISOR}）")
        show("初始行", await row(offsetted, "scheduler", scope))

        keeper = common.LeaseKeeper(
            proxied,
            role="scheduler",
            scope=scope,
            owner_instance_id="lat:a",
            epoch=epoch,
            ttl_seconds=ttl,
        )
        await keeper.start()
        log("keeper 已启动（续期走代理，业务库直连用于观察）")

        # 等租约在库里真的过期（续期太慢，来不及续上）
        expired_after = None
        for _ in range(400):
            data = await row(offsetted, "scheduler", scope)
            if data is not None and data["remaining"].total_seconds() <= 0:
                expired_after = time.monotonic() - t0
                break
            await asyncio.sleep(0.2)
        log(f"库里 lease_until 过期耗时={expired_after}s（期间 keeper renewals={keeper.renewals}"
            f" failures={keeper.failures} lost={keeper.lost}）")
        show("过期时行", await row(offsetted, "scheduler", scope))

        epoch_b = await common.acquire_role_lease(
            offsetted,
            role="scheduler",
            scope=scope,
            owner_instance_id="lat:b",
            ttl_seconds=ttl,
        )
        log(f"lat:b 在过期后接管成功 epoch={epoch_b}（epoch 自增证明是真接管）")
        show("接管后行", await row(offsetted, "scheduler", scope))

        took = None
        for _ in range(300):
            if keeper.lost:
                took = time.monotonic() - t0
                break
            await asyncio.sleep(0.2)
        log(f"keeper.lost={keeper.lost} reason={keeper.lost_reason} "
            f"renewals={keeper.renewals} failures={keeper.failures} 感知耗时={took}s")
        try:
            keeper.require_held()
        except common.LeaseLostError as exc:
            log(f"require_held() -> LeaseLostError: {exc.args[0]}")
            log(f"isinstance(LeaseHeldError)={isinstance(exc, common.LeaseHeldError)} "
                f"EXIT_LEASE={common.EXIT_LEASE}")
        await keeper.stop()
        final = await row(offsetted, "scheduler", scope)
        show("keeper 停止后行（归属仍是 lat:b，旧实例不删行）", final)
        await common.release_role_lease(
            offsetted, role="scheduler", scope=scope, owner_instance_id="lat:b", epoch=epoch_b
        )
        log(f"清理：lat:b 释放 scope={scope}")
    finally:
        await safe_close(proxied)
        await safe_close(offsetted)
        await proxy.cut()


async def phase_disconnect() -> None:
    print("\n=== B. 真实断连：代理整个关掉（Connection refused）→ keeper 立即 fail closed ===",
          flush=True)
    scope = f"task67-cut-{int(time.time())}"
    ttl = 6.0
    proxy = DelayingProxy(delay=0.05)
    port = await proxy.start()
    log(f"代理 127.0.0.1:{port} -> {PG_HOST}:{PG_PORT}，每方向延迟 0.05s")

    proxied = Database(dsn_via(port), name="task67-cut", wait_timeout=2.0, statement_timeout_ms=3000)
    observer = Database(DSN_DIRECT, name="task67-cut-observer")
    await proxied.open()
    await observer.open()
    try:
        t0 = time.monotonic()
        epoch = await common.acquire_role_lease(
            proxied, role="worker", scope=scope, owner_instance_id="cut:c", ttl_seconds=ttl
        )
        log(f"cut:c 拿到租约 epoch={epoch} ttl={ttl}s（走代理）")
        keeper = common.LeaseKeeper(
            proxied,
            role="worker",
            scope=scope,
            owner_instance_id="cut:c",
            epoch=epoch,
            ttl_seconds=ttl,
        )
        await keeper.start()
        for _ in range(300):
            if keeper.renewals >= 2:
                break
            await asyncio.sleep(0.1)
        before = await row(observer, "worker", scope)
        log(f"断连前 renewals={keeper.renewals} failures={keeper.failures} "
            f"耗时={time.monotonic() - t0:.1f}s")
        show("断连前行", before)

        await proxy.cut()
        cut_at = time.monotonic()
        log(f"代理已关闭监听并断开在途连接（接受过的连接数={proxy.accepted}）")
        try:
            dead = Database(dsn_via(port), name="task67-cut-refused", wait_timeout=2.0)
            await asyncio.wait_for(dead.open(wait=False), 10)
            await asyncio.wait_for(dead.execute("SELECT 1"), 10)
            log("意外：断连后仍能连上代理端口")
            await dead.close()
        except Exception as exc:  # noqa: BLE001 - 这里就是要看真实异常类型
            log(f"断连后直连同一端口 -> {type(exc).__name__}: {str(exc).strip()[:160]}")

        for _ in range(400):
            if keeper.lost:
                break
            await asyncio.sleep(0.2)
        log(f"keeper.lost={keeper.lost} reason={keeper.lost_reason} "
            f"renewals={keeper.renewals} failures={keeper.failures} "
            f"感知耗时={time.monotonic() - cut_at:.1f}s")
        try:
            keeper.require_held()
        except common.LeaseLostError as exc:
            log(f"require_held() -> LeaseLostError: {exc.args[0]}")
            log(f"isinstance(LeaseHeldError)={isinstance(exc, common.LeaseHeldError)} "
                f"EXIT_LEASE={common.EXIT_LEASE}")
        await keeper.stop()
        after = await row(observer, "worker", scope)
        show("断连后行（未删、未代他人续期、未假装释放）", after)
        same = (
            before is not None
            and after is not None
            and before["epoch"] == after["epoch"]
            and before["owner_instance_id"] == after["owner_instance_id"]
            and before["lease_until"] == after["lease_until"]
        )
        log(f"行未被改动（owner/epoch/lease_until 全同）={same}；行仍存在={after is not None}")
        await common.release_role_lease(
            observer, role="worker", scope=scope, owner_instance_id="cut:c", epoch=epoch
        )
        log(f"清理：cut:c 释放 scope={scope}")
    finally:
        await safe_close(proxied)
        await safe_close(observer)
        await proxy.cut()


HOLDER_SRC = '''\
import os, sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from dfc.cli.servicectl import acquire_lock
path = Path(sys.argv[2]); hold = float(sys.argv[3]); write_pid = sys.argv[4] == "1"
if write_pid:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(f"{os.getpid()}\\n")
lock = acquire_lock(path)
if lock is None:
    print("BUSY", flush=True)
    raise SystemExit(3)
print(f"ACQUIRED pid={os.getpid()}", flush=True)
time.sleep(hold)
lock.release()
print("RELEASED", flush=True)
'''


def phase_os_lock() -> None:
    print("\n=== C. Windows OS 排他：两个真实进程抢同一把 run/node.lock ===", flush=True)
    with tempfile.TemporaryDirectory(prefix="task67-lock-") as tmp:
        root = Path(tmp)
        lock_path = root / "run" / SUPERVISOR_LOCK_NAME
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        holder = Path(tmp) / "holder.py"
        holder.write_text(HOLDER_SRC, encoding="utf-8")
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"

        def spawn(write_pid: bool) -> subprocess.Popen[str]:
            return subprocess.Popen(
                [sys.executable, str(holder), str(ROOT), str(lock_path), "6", "1" if write_pid else "0"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                env=env,
            )

        first = spawn(True)
        line = first.stdout.readline().strip() if first.stdout else ""
        log(f"子进程#1 -> {line}（pid 由子进程自己写进锁文件首行，等价 start.sh 的 echo $$ >&9）")

        mine = acquire_lock(lock_path)
        log(f"父进程 acquire_lock 同一把锁 -> {mine!r}（None=被拒绝，真实 WinError 32 共享冲突）")
        state = probe_supervisor(root)
        log(f"probe_supervisor -> lock={state.lock} held={state.held} pid={state.pid} "
            f"lock_path={state.lock_path}")
        log(f"probe 的 held 来自锁竞争而不是文件存在：文件存在={lock_path.is_file()}")

        second = spawn(False)
        line2 = second.stdout.readline().strip() if second.stdout else ""
        log(f"子进程#2 -> {line2}（exit={second.wait(timeout=30)}）")

        first.wait(timeout=60)
        log("子进程#1 已退出（锁随进程退出释放）")
        after = acquire_lock(lock_path)
        log(f"父进程再次 acquire_lock -> {'拿到' if after is not None else 'None'}")
        if after is not None:
            after.release()
        state2 = probe_supervisor(root)
        log(f"释放后 probe_supervisor -> held={state2.held} pid={state2.pid} "
            f"（锁文件仍在={lock_path.is_file()}、首行仍是旧 pid，但没有持锁者 -> held=False）")


async def phase_static() -> None:
    print("\n=== D. monitor 不持 PG 租约、也不自己拿 OS 锁（静态 + 库内事实）===", flush=True)
    source = (ROOT / "dfc" / "cli" / "monitor.py").read_text(encoding="utf-8")
    for token in ("acquire_lock", "SUPERVISOR_LOCK_NAME", "role_lease", "LeaseKeeper"):
        log(f"dfc/cli/monitor.py 出现 {token!r} 次数 = {source.count(token)}")
    servicectl = (ROOT / "dfc" / "cli" / "servicectl.py").read_text(encoding="utf-8")
    marker = "Windows 上的 start 尚未实现"
    log(f"dfc/cli/servicectl.py 含 {marker!r} = {marker in servicectl}")

    dev = Database(f"postgresql://{PG_USER}:{PG_PW}@{PG_HOST}:{PG_PORT}/{DEV_DB}", name="task67-dev-read")
    await dev.open()
    try:
        rows = await dev.fetch_all(
            "SELECT role, scope, owner_instance_id, epoch FROM dfc_role_lease ORDER BY role, scope"
        )
        log(f"dev 库 dfc_role_lease 共 {len(rows)} 行：")
        for r in rows:
            log(f"  role={r['role']:<10} scope={r['scope']:<26} owner={r['owner_instance_id']} epoch={r['epoch']}")
        log(f"role='monitor' 行数 = {sum(1 for r in rows if r['role'] == 'monitor')}")
    finally:
        await dev.close()


async def main() -> int:
    log(f"TEST_DB={TEST_DB} DSN={DSN_DIRECT.replace(PG_PW, '***')}")
    await phase_latency()
    await phase_disconnect()
    await phase_static()
    phase_os_lock()
    print("\n=== 全部阶段完成 ===", flush=True)
    # 断连阶段留下的 psycopg_pool 重连任务会把事件循环的 shutdown 卡住；结论已全部打印，
    # 这里直接以 0 退出，保证「退出码 = 0」这件事本身也是可核对的。
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(0)


if __name__ == "__main__":
    if os.name == "nt":
        # psycopg 异步连接不支持 Windows 默认的 ProactorEventLoop
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    _code = 1
    try:
        _code = asyncio.run(main())
    finally:
        # 断连后 psycopg_pool 的重连任务会把事件循环挂住；结论已打印，这里直接收尾，
        # 不让「池的重连线程」把脚本的退出码拖成超时。
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(_code)
