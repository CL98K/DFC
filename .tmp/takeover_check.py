"""临时验证：同代次实例接管 / 活实例拒绝 / 旧带 pid 来源隐藏（不碰生产 spool）。"""
import asyncio
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dfc.services.system import service_log as sl  # noqa: E402

SLOT = "control:dfc-api:api@host-test"
A = "api@host-test:99999"
B = "api@host-test:15000"


def entry(seq, msg):
    return {
        "sequence": seq,
        "ts": "2026-12-04T10:00:00.000Z",
        "level": "INFO",
        "logger": "dfc.test",
        "msg": msg,
        "truncated": False,
    }


async def main(tmp: Path) -> None:
    sl.spool_root = lambda: tmp  # type: ignore[assignment]
    r1 = await sl.append_control_batch(
        source_id=SLOT, component="dfc-api", instance_id=A, generation=7,
        entries=[entry(1, "a1"), entry(2, "a2")],
    )
    print("first", r1)
    r2 = await sl.append_control_batch(
        source_id=SLOT, component="dfc-api", instance_id=B, generation=7,
        entries=[entry(1, "b1"), entry(2, "b2")],
    )
    print("takeover", r2)
    meta = sl.load_source(SLOT)
    print("instance", meta["instance_id"], "accepted", meta["accepted_through"],
          "replaced", meta["replaced_instances"], "slot", meta.get("slot"))
    page = sl.read_page(SLOT, after=None, limit=10)
    print("lines", [item["msg"] for item in page["items"]])

    # 活实例：用当前进程 pid 冒充旧实例，必须拒绝
    live = f"api@host-test:{os.getpid()}"
    r3 = await sl.append_control_batch(
        source_id=SLOT, component="dfc-api", instance_id=live, generation=7,
        entries=[entry(1, "live1")],
    )
    print("to-live", r3["accepted_through"])
    try:
        await sl.append_control_batch(
            source_id=SLOT, component="dfc-api", instance_id=B, generation=7,
            entries=[entry(1, "b3")],
        )
    except Exception as exc:  # noqa: BLE001
        print("rejected-live:", getattr(exc, "err", type(exc).__name__),
              getattr(exc, "message", str(exc)))

    # 旧带 pid 目录：应不在 /sources 里；稳定槽位在
    legacy = "control:dfc-api:api@host-test:12345"
    await sl.append_control_batch(
        source_id=legacy, component="dfc-api", instance_id=A, generation=1,
        entries=[entry(1, "legacy")],
    )
    listed = [item["source_id"] for item in sl.list_sources()["items"]]
    print("listed", sorted(listed))
    print("legacy-hidden", legacy not in listed, "slot-shown", SLOT in listed)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        asyncio.run(main(Path(tmp)))
