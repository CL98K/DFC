#!/bin/bash
set -u
BASE=$HOME/enospc
OUT=/tmp/a68-rerun-a
REPO=/mnt/c/Users/black/Desktop/WorkerSpace/DFC
rm -rf "$OUT"; mkdir -p "$OUT"
mount -t tmpfs -o size=1m tmpfs "$BASE" || { echo MOUNT_FAILED; exit 1; }
{
  echo '$ mount -t tmpfs -o size=1m tmpfs ~/enospc'
  mount | grep enospc
  echo '$ df -h ~/enospc'; df -h "$BASE"
  echo '$ df -k ~/enospc'; df -k "$BASE"
} > "$OUT/00-mount.txt" 2>&1
cd "$REPO" || exit 1

A68_STATE=$BASE/state A68_LOGS=$BASE/logs A68_OUT=$OUT A68_PHASE=baseline \
  python3 deploy/scripts/agent68-enospc-e2e.py > "$OUT/10-baseline.log" 2>&1
echo "[exit=$?]" >> "$OUT/10-baseline.log"

{
  echo '$ dd if=/dev/zero of=~/enospc/filler bs=1024 count=2000'
  dd if=/dev/zero of="$BASE/filler" bs=1024 count=2000
  echo "[dd_exit=$?]"
  echo '$ df -h ~/enospc'; df -h "$BASE"
  echo '$ df -k ~/enospc'; df -k "$BASE"
} > "$OUT/20-fill.log" 2>&1

A68_STATE=$BASE/state A68_LOGS=$BASE/logs A68_OUT=$OUT A68_PHASE=full \
  python3 deploy/scripts/agent68-enospc-e2e.py > "$OUT/30-full.log" 2>&1
echo "[exit=$?]" >> "$OUT/30-full.log"

{
  echo '$ rm -f ~/enospc/filler'
  rm -f "$BASE/filler"
  echo '$ df -h ~/enospc'; df -h "$BASE"
} > "$OUT/40-free.log" 2>&1

A68_STATE=$BASE/state A68_LOGS=$BASE/logs A68_OUT=$OUT A68_PHASE=recover \
  python3 deploy/scripts/agent68-enospc-e2e.py > "$OUT/50-recover.log" 2>&1
echo "[exit=$?]" >> "$OUT/50-recover.log"

# ---- 竞态探针：先在空间充足时追加未确认行，再打满，探针轮内 0.05s 后删 filler ----
python3 - "$BASE/logs" <<'PY' > "$OUT/60-probe-append.log" 2>&1
import json, os, sys
log_dir = sys.argv[1]
for source, count in (("dfc-worker", 3), ("dfc-report", 2)):
    path = os.path.join(log_dir, source + ".log")
    with open(path, "ab") as handle:
        for index in range(count):
            line = {"ts": "2026-12-06T05:10:00.000Z", "level": "info",
                    "logger": "dfc." + source.replace("dfc-", "", 1),
                    "msg": f"probe-pending line {index + 1}"}
            handle.write((json.dumps(line, ensure_ascii=False) + "\n").encode("utf-8"))
        handle.flush(); os.fsync(handle.fileno())
    print("[append]", source, "+=", count, "-> size", os.path.getsize(path))
PY
echo "[exit=$?]" >> "$OUT/60-probe-append.log"

{
  echo '$ dd if=/dev/zero of=~/enospc/filler bs=1024 count=2000'
  dd if=/dev/zero of="$BASE/filler" bs=1024 count=2000
  echo "[dd_exit=$?]"
  echo '$ df -k ~/enospc'; df -k "$BASE"
} > "$OUT/61-probe-fill.log" 2>&1

A68_STATE=$BASE/state A68_LOGS=$BASE/logs A68_OUT=$OUT A68_PHASE=probe-sticky \
  A68_FILLER=$BASE/filler A68_DELAY_FREE=0.05 A68_BATCH_UNITS=1 \
  python3 deploy/scripts/agent68-enospc-e2e.py > "$OUT/70-probe.log" 2>&1
echo "[exit=$?]" >> "$OUT/70-probe.log"

{
  echo '$ df -k ~/enospc (probe 结束后)'; df -k "$BASE"
  echo '$ cat ~/enospc/state/dfc-worker.state.json'
  cat "$BASE/state/dfc-worker.state.json" 2>/dev/null || echo "(missing)"
} > "$OUT/71-probe-state.txt" 2>&1

{
  echo '$ umount ~/enospc'
  umount "$BASE"
  echo "[umount_exit=$?]"
  echo '$ mount | grep enospc'
  mount | grep enospc || echo "(no enospc mount)"
  echo '$ ls -A ~/enospc'
  ls -A "$BASE" || echo "(dir missing)"
} > "$OUT/99-cleanup.txt" 2>&1