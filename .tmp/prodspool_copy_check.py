import asyncio, json, shutil, sys
from pathlib import Path
sys.path.insert(0, ".")
from dfc.services.system import service_log as sl

SRC = Path("data/service-logs/f5553afd11a3be8be4e75221")
COPY = Path(".tmp/prodspool-copy/f5553afd11a3be8be4e75221")
if COPY.exists():
    shutil.rmtree(COPY)
COPY.parent.mkdir(parents=True, exist_ok=True)
shutil.copytree(SRC, COPY)

orig = sl.spool_root
sl.spool_root = lambda: Path(".tmp/prodspool-copy")
try:
    before = json.loads((COPY / "meta.json").read_text(encoding="utf-8"))
    sid = before["source_id"]
    gen = int(before["generation"])
    print("BEFORE instance:", before["instance_id"], "gen:", gen, "accepted:", before["accepted_through"])
    res = asyncio.run(sl.append_control_batch(
        source_id=sid, component="dfc-api", instance_id="api@LAPTOP-VRCP42O5:49172",
        generation=gen, entries=[{"sequence": int(before["accepted_through"]) + 1,
                                  "ts": "2026-12-04T10:20:00Z", "level": "INFO",
                                  "logger": "dfc.app", "msg": "自愈探针"}], gaps=[]))
    after = json.loads((COPY / "meta.json").read_text(encoding="utf-8"))
    print("append ->", res)
    print("AFTER instance:", after.get("instance_id"), "slot:", after.get("slot"),
          "replaced:", after.get("replaced_instances"), "gen:", after["generation"],
          "accepted:", after["accepted_through"])
    page = asyncio.run(sl.read_page(sid, after=int(before["accepted_through"]), limit=5))
    print("tail:", [(i["sequence"], i["msg"]) for i in page["items"]])
    metas = sl.list_sources(limit=50, after=None)
    print("listed sources:", [m["source_id"] for m in metas["items"]])
finally:
    sl.spool_root = orig
