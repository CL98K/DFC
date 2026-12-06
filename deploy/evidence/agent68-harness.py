#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""task68 修复后复跑：针对夹具覆盖不到的三段（stopped 落盘+自愈 / 别名 / 传输状态 /
state_dir 不可用）做一次真机驱动。只用产品真实代码，不 mock 文件系统错误。

阶段（全部走 LogUploader 的受支持注入口 transport=，其余真实）：
  setup        写 3 行日志并跑 R1（水位 306）
  full         打满 tmpfs 之后跑 R2（期望 ENOSPC 结构化降级、水位不推进）
  persist-stop 释放空间后，用产品 _degrade_state_write + _save_state 把降级 stopped
               落到真实状态文件（模拟旧版本 ④ 竞态留下的现场）
  heal         新起一轮（期望 resumed 自愈、acked 306->645、stopped 归 null）
  alias        只设 DFC_REPORTER_STATE_DIR、不传 state_dir
  transport    http 控制面不注入 transport（期望 transport_disabled / run_once=3）
  dirunusable  state_dir 的父路径是普通文件
"""
import argparse
import errno
import hashlib
import json
import logging
import os
import sys
from pathlib import Path

ROOT = Path("/mnt/c/Users/black/Desktop/WorkerSpace/DFC")
if not ROOT.exists():
    ROOT = Path(r"C:\Users\black\Desktop\WorkerSpace\DFC")
sys.path.insert(0, str(ROOT))

from dfc.cli import reporter  # noqa: E402

BASE = Path(os.environ.get("A68_BASE", "/home/xcl/enospc"))
STATE = Path(os.environ.get("A68_STATE", str(BASE / "state")))
LOGS = Path(os.environ.get("A68_LOGS", str(BASE / "logs")))
APIS = "https://127.0.0.1:8899"
NODE = "node_c40a6b19785f"
TOKEN = "x" * 64
SRC = "dfc-worker"
SENDS = []


def tport(url, token, body, timeout):
    payload = json.loads(body.decode("utf-8"))
    entries = payload.get("entries") or []
    gaps = payload.get("gaps") or []
    seqs = [int(x["sequence"]) for x in entries] + [int(g["to_sequence"]) for g in gaps]
    hi = max(seqs) if seqs else 0
    SENDS.append({"entries": len(entries), "gaps": len(gaps),
                  "first": min(seqs) if seqs else None, "last": hi, "bytes": len(body)})
    return (200, {"code": 0, "data": {"accepted_through": hi,
                                      "source_generation": payload.get("source_generation")}})


def state_path(source=SRC):
    return STATE / (source + ".state.json")


def snap(label):
    p = state_path()
    out = {"label": label, "state_dir": str(STATE), "state_exists": p.exists(),
           "log_size": (LOGS / (SRC + ".log")).stat().st_size if (LOGS / (SRC + ".log")).exists() else None}
    if p.exists():
        raw = p.read_bytes()
        st = json.loads(raw.decode("utf-8"))
        out.update({"sha": hashlib.sha256(raw).hexdigest()[:16], "size": len(raw),
                    "acked": st.get("acked_offset"), "accepted": st.get("accepted_through"),
                    "next_seq": st.get("next_sequence"), "gaps": st.get("gaps"),
                    "stopped": st.get("stopped")})
    print("[SNAP] " + json.dumps(out, ensure_ascii=False, sort_keys=True), flush=True)
    return out


def mk(lines, state_dir=None):
    return reporter.LogUploader(api_url=APIS, node_id=NODE, token=TOKEN, log_dir=LOGS,
                               state_dir=(state_dir if state_dir is not None else STATE),
                               transport=tport, sources=(SRC,))


def lines(n, start):
    return "".join('{"ts":"2026-12-06T04:00:%02dZ","level":"INFO","msg":"%s line %d"}\n'
                   % ((start + i) % 60, SRC, start + i) for i in range(n))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("phase")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG, stream=sys.stdout,
                        format="%(levelname)s %(name)s: %(message)s")
    STATE.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)

    if a.phase == "setup":
        (LOGS / (SRC + ".log")).write_text(lines(3, 1), encoding="utf-8")
        snap("setup-before")
        rc = mk(None).run_once()
        print("[RC] setup=%s sends=%s" % (rc, json.dumps(SENDS)), flush=True)
        snap("setup-after-R1")
        with (LOGS / (SRC + ".log")).open("ab") as h:
            h.write(lines(3, 4).encode("utf-8"))
        print("[INFO] appended 3 lines -> size %s" % (LOGS / (SRC + ".log")).stat().st_size, flush=True)

    elif a.phase == "full":
        reporter._LOG_THROTTLE.clear()
        snap("full-before")
        rc = mk(None).run_once()
        print("[RC] full=%s sends=%s" % (rc, json.dumps(SENDS)), flush=True)
        snap("full-after-R2")

    elif a.phase == "persist-stop":
        reporter._LOG_THROTTLE.clear()
        up = mk(None)
        st = up._load_state(SRC)
        print("[INFO] on-disk before mark: acked=%s accepted=%s"
              % (st.get("acked_offset"), st.get("accepted_through")), flush=True)
        up._degrade_state_write(SRC, st, reporter.STATE_DISK_FULL_CODE,
                                OSError(errno.ENOSPC, "No space left on device"))
        print("[INFO] in-memory stopped=%s" % json.dumps(st.get("stopped"), ensure_ascii=False), flush=True)
        ok = up._save_state(SRC, st)
        print("[INFO] _save_state returned %s" % ok, flush=True)
        snap("persist-stop-after")

    elif a.phase == "heal":
        reporter._LOG_THROTTLE.clear()
        snap("heal-before")
        rc = mk(None).run_once()
        print("[RC] heal=%s sends=%s" % (rc, json.dumps(SENDS)), flush=True)
        snap("heal-after")

    elif a.phase == "alias":
        alias = BASE / "alias-state"
        os.environ.pop("DFC_REPORT_STATE_DIR", None)
        os.environ["DFC_REPORTER_STATE_DIR"] = str(alias)
        LOGS.mkdir(parents=True, exist_ok=True)
        (LOGS / (SRC + ".log")).write_text(lines(3, 1), encoding="utf-8")
        up = reporter.LogUploader(api_url=APIS, node_id=NODE, token=TOKEN, log_dir=LOGS,
                                  transport=tport, sources=(SRC,))  # 注意：不传 state_dir
        print("[ALIAS] env=DFC_REPORTER_STATE_DIR=%s" % alias, flush=True)
        print("[ALIAS] uploader.state_dir=%s" % up.state_dir, flush=True)
        print("[ALIAS] status=%s" % json.dumps(up.status(), ensure_ascii=False), flush=True)
        rc = up.run_once()
        print("[ALIAS] run_once=%s" % rc, flush=True)
        print("[ALIAS] state file exists in alias dir=%s" % (alias / (SRC + ".state.json")).exists(), flush=True)
        print("[ALIAS] alias listing=%s" % sorted(p.name for p in alias.iterdir()), flush=True)
        print("[ALIAS] default dir exists=%s" % (Path(str(alias) + "-no") .exists()), flush=True)

    elif a.phase == "transport":
        up = reporter.LogUploader(api_url="http://127.0.0.1:8899", node_id=NODE, token=TOKEN,
                                  log_dir=LOGS, state_dir=STATE, sources=(SRC,))
        st = up.status()
        print("[TRANS] status=%s" % json.dumps(st, ensure_ascii=False), flush=True)
        rc = up.run_once()
        print("[TRANS] run_once=%s transport=%s reason=%s" % (rc, st["transport"], st["transport_reason"]), flush=True)

    elif a.phase == "dirunusable":
        blocker = BASE / "blocked"
        blocker.write_text("not a directory", encoding="utf-8")
        up = reporter.LogUploader(api_url=APIS, node_id=NODE, token=TOKEN, log_dir=LOGS,
                                  state_dir=blocker / "state", transport=tport, sources=(SRC,))
        (LOGS / (SRC + ".log")).write_text(lines(3, 1), encoding="utf-8")
        rc = up.run_once()
        print("[DIR] run_once=%s sends=%s state_dir_created=%s"
              % (rc, json.dumps(SENDS), (blocker / "state").exists()), flush=True)
        rc2 = up.run_once()
        print("[DIR] second run_once=%s sends=%s" % (rc2, json.dumps(SENDS)), flush=True)
    else:
        raise SystemExit("unknown phase")


if __name__ == "__main__":
    main()
