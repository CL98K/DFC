#!/bin/bash
# task68 修复后复跑 driver：tmpfs(1m) 真实 ENOSPC + stopped 落盘/自愈 + 别名 + 传输 + 目录不可用
set -u
OUT=/tmp/a68-rerun-b
rm -rf "$OUT"; mkdir -p "$OUT"
MNT="$HOME/enospc"
H=/tmp/a68-harness.py
export PYTHONUNBUFFERED=1
export A68_BASE="$MNT"

run() { name=$1; shift; echo "\$ $*" ; "$@" 2>&1; echo "[exit=$?]"; }

{
echo "=== 0. mount tmpfs ==="
mkdir -p "$MNT" 2>/dev/null
mount -t tmpfs -o size=1m tmpfs "$MNT" 2>&1; echo "[mount_exit=$?]"
df -h "$MNT"
mkdir -p "$MNT/state" "$MNT/logs"

echo; echo "=== 1. setup: 3 lines + R1 ==="
python3 "$H" setup

echo; echo "=== 2. fill tmpfs ==="
dd if=/dev/zero of="$MNT/filler" bs=1k count=2000 2>&1 | tail -3
df -h "$MNT"

echo; echo "=== 3. full: R2 under ENOSPC ==="
python3 "$H" full

echo; echo "=== 4. free space ==="
rm -f "$MNT/filler"; df -h "$MNT"

echo; echo "=== 5. persist degraded stopped (product _degrade_state_write + _save_state) ==="
python3 "$H" persist-stop

echo; echo "=== 6. heal: fresh round on writable disk ==="
python3 "$H" heal

echo; echo "=== 7. alias DFC_REPORTER_STATE_DIR ==="
python3 "$H" alias

echo; echo "=== 8. transport status (http, no injection) ==="
python3 "$H" transport

echo; echo "=== 9. state_dir unusable (parent is a regular file) ==="
python3 "$H" dirunusable

echo; echo "=== 10. final files ==="
ls -la "$MNT/state" "$MNT/logs" "$MNT/alias-state" 2>&1
echo '--- worker.state.json ---'
cat "$MNT/state/dfc-worker.state.json" 2>&1

echo; echo "=== 11. cleanup ==="
umount "$MNT"; echo "[umount_exit=$?]"
} > "$OUT/all.log" 2>&1

echo "---- done, head/tail ----"
sed -n '1,20p' "$OUT/all.log"
echo ...
tail -20 "$OUT/all.log"
