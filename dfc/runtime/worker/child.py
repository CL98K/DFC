"""step 子进程入口：自检 → 跑块循环 → 把结果帧交回父进程（§6.2.1、§8.12）。

**子进程不连 PG，持久化经父进程 IPC 代执行（§2.2/§3.6.3）。** 块循环里的每一次落库
（块摘要、日志、告警、副作用收据、块上限）都封成 `store_call` 帧请父进程用自己的事务
执行，子进程收到 `store_result`（§3.6.3 的 `PREPARED_ACK`）之前既不继续也不发布；父进程
拒绝、超时或管道断开都让本 step 失败，**不允许跳过**。

为什么仍然单独一个进程：块循环里有同步 connector IO、可能卡在源库上，放在父进程里会把
租约续期与心跳一起拖死（§6.2.3「失租后父进程关闭发布通路并终止子进程」）。子进程只做
执行，元数据权威留给父进程（§2.2、附录 D.1）。
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import os
import sys
from typing import Any

from dfc.runtime.step import selfcheck as selfcheck_mod
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.step.runner import StepRunner
from dfc.runtime.worker import ipc
from dfc.runtime.worker import lookup as worker_lookup
from dfc.runtime.transport import factory as bus_factory
from dfc.runtime.transport.protocol import TransportError

log = logging.getLogger("dfc.runtime.worker.child")


def _configure_loop() -> None:
    """Windows 下统一用 Selector 事件循环。

    子进程已经不建 PG 连接池（§2.2/§3.6.3），但保持 Selector 策略与父进程一致：Proactor
    上的 duplex `Pipe`/子进程 spawn 组合有已知的关闭竞态，且将来若在子进程里用到 psycopg
    异步对象仍受「必须跑在 Selector 循环上」的限制。
    """
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


class _StopWatcher:
    """把父进程的 `stop` 帧折成 `should_stop()` 的布尔值（非阻塞 poll）。

    读取工作交给 `RemoteStore.poll_stop()`：它和 `store_call` 的等应答循环共用一条管道，
    所以必须由同一个对象读帧，否则会把 `store_result` 吞掉。不用后台线程读管道：读写同
    一条 duplex 管道分两个线程容易在 Windows 上互相踩，而块循环每一轮都会问一次「要不要
    停」，poll(0) 足够及时。
    """

    def __init__(self, remote: RemoteStore) -> None:
        self._remote = remote

    def __call__(self) -> bool:
        return self._remote.poll_stop()


async def _main(conn: Any, plan: StepPlan, dsn: str, *, worker: str, stage_payload: bool) -> None:
    # `dsn` 只为了保持 spawn 调用点的签名兼容而保留：子进程**不使用**它，
    # 子进程不连 PG（§2.2/§3.6.3），持久化全部经 IPC 请父进程代执行。
    del dsn

    seq = itertools.count(1)

    def send(type_: str, data: Any) -> None:
        ipc.send_frame(conn, ipc.make_frame(type_, data, id_=plan.step_id))

    report = selfcheck_mod.selfcheck()
    send(ipc.FRAME_HELLO, {"selfcheck": report, "pid": os.getpid(), "ppid": os.getppid()})
    if not report.get("ok"):
        send(ipc.FRAME_ERROR, {"kind": "selfcheck", "message": f"子进程自检失败：{report.get('error')}"})
        conn.close()
        return

    # 与 store.* 同名同参的远端门面：落库一律走 IPC，父进程确认后才继续（§3.6.3）。
    # 延迟导入是为了断开 `worker 包 → supervisor → child → step.remote_store → worker.ipc`
    # 这个环（`remote_store` 在模块级要拿 `ipc`）。
    from dfc.runtime.step.remote_store import RemoteStore

    store = RemoteStore(conn, step_id=plan.step_id, execution_id=plan.execution_id)

    # D1：块传输经总线。子进程自己 `build_bus()`（`Bus` 不可 spawn 传递），环境变量随 spawn 继承。
    bus: Any = None
    try:
        def on_progress(info: dict[str, Any]) -> None:
            data = dict(info)
            data["event_seq"] = next(seq)
            send(ipc.FRAME_PROGRESS, data)

        if plan.use_bus:
            # 生产角色（`require_bus`）拿不到 Bus 就直接失败，不回退到「落库即已发布」。
            bus = bus_factory.build_bus(require=plan.require_bus)

        runner = StepRunner(
            store,
            plan,
            worker=worker,
            stage_payload=stage_payload,
            should_stop=_StopWatcher(store),
            on_progress=on_progress,
            bus=bus,
            require_bus=plan.require_bus,
            # C.2.4.3 / R19：`lookup` 算子不做 IO，解析器要连 PG 在父进程；
            # 子进程不连库（§3.6.3），所以注入的是「一次 IPC 往返」的惰性桥。
            lookup_resolver=worker_lookup.BlockingLookupBridge(
                conn, step_id=plan.step_id, dispatch=store._dispatch
            ),
        )
        result = await runner.run()
        data = result.to_json()
        data["event_seq"] = next(seq)
        send(ipc.FRAME_DONE, data)
    except TransportError as exc:
        # 总线错误原样回帧：父进程按 `exc.kind` 落 step 失败原因（`nats_unreachable` /
        # `bus_not_configured` 等），不吞成 internal；PubAck 丢失时 `detail.outcome="unknown"`。
        try:
            send(ipc.FRAME_ERROR, {"kind": exc.kind, "message": exc.message})
        except Exception:  # noqa: BLE001 - 管道对端已断，回帧失败不影响退出
            pass
    except BaseException as exc:  # noqa: BLE001 - 子进程必须把死因交回父进程
        log.exception("子进程异常退出")
        try:
            send(ipc.FRAME_ERROR, {"kind": "internal", "message": f"{type(exc).__name__}: {exc}"})
        except Exception:  # noqa: BLE001 - 管道可能已断，交回失败就算了
            pass
    finally:
        if bus is not None:
            try:
                await bus.close()
            except Exception:  # noqa: BLE001 - 关闭失败不影响结果已回帧
                log.warning("关闭数据总线失败", exc_info=True)
        conn.close()


def child_entry(conn: Any, plan: StepPlan, dsn: str, *, worker: str = "", stage_payload: bool = False) -> None:
    """`multiprocessing.Process` 的 target（必须是模块级函数，spawn 才能 pickle）。

    `dsn` 形参保留但不再使用：子进程不连 PG，持久化经父进程 IPC 代执行（§2.2/§3.6.3）。
    """
    _configure_loop()
    asyncio.run(_main(conn, plan, dsn, worker=worker, stage_payload=stage_payload))