import json, os, sys, errno
from pathlib import Path
sys.path.insert(0, "/mnt/c/Users/black/Desktop/WorkerSpace/DFC")
from dfc.cli import reporter
import logging
logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(levelname)s %(name)s: %(message)s")
BASE = Path("/tmp/a68-dirro"); STATE = BASE/"state"; LOGS = BASE/"logs"
STATE.mkdir(parents=True, exist_ok=True); LOGS.mkdir(parents=True, exist_ok=True)
(LOGS/"dfc-worker.log").write_text("".join('{"i":%d}\n' % i for i in range(3)), encoding="utf-8")
def tport(url, token, body, timeout):
    p = json.loads(body.decode()); e = p.get("entries") or []
    return (200, {"code":0,"data":{"accepted_through": max([x["sequence"] for x in e] or [0]), "source_generation": p.get("source_generation")}})
up = reporter.LogUploader(api_url="https://127.0.0.1:8899", node_id="n", token="x"*64, log_dir=LOGS, state_dir=STATE, transport=tport, sources=("dfc-worker",))
print("[1st] run_once=%s" % up.run_once(), flush=True)
os.chmod(STATE, 0o500)
try:
    up2 = reporter.LogUploader(api_url="https://127.0.0.1:8899", node_id="n", token="x"*64, log_dir=LOGS, state_dir=STATE, transport=tport, sources=("dfc-worker",))
    print("[ro] run_once=%s" % up2.run_once(), flush=True)
finally:
    os.chmod(STATE, 0o700)
