import json, os, shutil, subprocess, sys, time
from pathlib import Path
REPO = Path("/mnt/c/Users/black/Desktop/WorkerSpace/DFC"); sys.path.insert(0, str(REPO))
from dfc.cli.reporter import LogUploader, _LOG_THROTTLE
BASE = Path(os.environ.get("A68_RACE_BASE", "/tmp/a68-race"))
if BASE.exists():
    for p in BASE.rglob("*"):
        if p.is_file(): p.unlink()
else:
    BASE.mkdir(parents=True)
STATE, LOGS = BASE/"state", BASE/"logs"
STATE.mkdir(parents=True, exist_ok=True); LOGS.mkdir(parents=True, exist_ok=True)
FILLER = BASE/"filler"
def append(src, n):
    with open(LOGS/(src+".log"), "ab") as f:
        for i in range(n):
            f.write((json.dumps({"ts":"2026-12-06T05:20:00.000Z","level":"info","logger":"dfc.x","msg":"race line"}, ensure_ascii=False)+"\n").encode())
        f.flush(); os.fsync(f.fileno())
import logging
logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
def snap(tag):
    st = STATE/"dfc-worker.state.json"
    d = json.loads(st.read_text()) if st.exists() else None
    info = {k: (d or {}).get(k) for k in ("accepted_through","acked_offset","next_sequence","stopped","gaps")}
    print(f"[SNAP] {tag} {json.dumps(info, ensure_ascii=False)} log_size={ (LOGS/'dfc-worker.log').stat().st_size }", flush=True)
    return info
def make_tp(tag, free_on_call=None):
    calls = {"n": 0}
    def tp(url, token, body, timeout):
        calls["n"] += 1
        p = json.loads(body.decode()); e = p.get("entries") or []
        hi = max([int(x["sequence"]) for x in e] or [0])
        print(f"[SEND] {tag} call#{calls['n']} entries={len(e)} seq={e[0]['sequence'] if e else None}..{hi} bytes={len(body)}", flush=True)
        if free_on_call is not None and calls["n"] == free_on_call and FILLER.exists():
            FILLER.unlink(); print(f"[FREE] call#{calls['n']} 期间删除 filler -> 空间已释放", flush=True)
        return (200, {"code":0, "data":{"accepted_through": hi, "source_generation": p.get("source_generation")}})
    return tp
def uploader(tp, batch_units=None):
    return LogUploader(api_url="https://127.0.0.1:8899", node_id="n", token="x"*64,
                       log_dir=LOGS, state_dir=STATE, transport=tp, batch_units=batch_units, sources=("dfc-worker",))
append("dfc-worker", 3); _LOG_THROTTLE.clear()
print("[R1] run_once=%s" % uploader(make_tp("R1")).run_once(), flush=True); snap("after-R1")
append("dfc-worker", 9); print("[prep] +9 行（3 批）；log_size=", (LOGS/"dfc-worker.log").stat().st_size, flush=True)
subprocess.run(["dd","if=/dev/zero",f"of={FILLER}","bs=1024","count=2000"], capture_output=True)
print("[fill] df:", subprocess.run(["df","-k",str(BASE)],capture_output=True,text=True).stdout.splitlines()[-1], flush=True)
snap("before-race")
_LOG_THROTTLE.clear()
print("[R2-race] run_once=%s" % uploader(make_tp("R2-race", free_on_call=2), batch_units=1).run_once(), flush=True)
snap("after-R2-race")
_LOG_THROTTLE.clear()
print("[R3-next] run_once=%s" % uploader(make_tp("R3-next"), batch_units=1).run_once(), flush=True)
snap("after-R3-next")
print("--- state file ---", flush=True); print((STATE/"dfc-worker.state.json").read_text(), flush=True)
