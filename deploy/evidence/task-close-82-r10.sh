#!/usr/bin/env bash
# 条目 82 / R10 证据采集（真实进程、真实 PG 状态）
set -u
cd /c/Users/black/Desktop/WorkerSpace/DFC
export DFC_ENV=test DFC_PGPW=111111 PYTHONIOENCODING=utf-8
EV=deploy/evidence

echo "=== 82: two schedulers on dfc_close_r8 ==="
export DFC_DB_DSN="postgresql://postgres:111111@127.0.0.1:5432/dfc_close_r8"
( timeout 45 python -m dfc.cli.scheduler > "$EV/task-close-82-first.log" 2>&1; echo "FIRST_EXIT=$?" >> "$EV/task-close-82-first.log" ) &
sleep 6
timeout 40 python -m dfc.cli.scheduler > "$EV/task-close-82-second.log" 2>&1
echo "SECOND_EXIT=$?"
/d/LenovoSoftstore/pgsql/bin/psql.exe "postgresql://postgres:111111@127.0.0.1:5432/dfc_close_r8" -c \
  "select role,scope,owner_instance_id,epoch,(lease_until>now()) as held from dfc_role_lease order by role,scope" \
  > "$EV/task-close-82-lease.txt" 2>&1
cat "$EV/task-close-82-lease.txt"
echo "--- second tail ---"
tail -4 "$EV/task-close-82-second.log"
wait

echo
echo "=== R10: PG unreachable (port 55433) ==="
unset DFC_DB_DSN
BAD="postgresql://postgres:111111@127.0.0.1:55433/dfc_close_r10"
echo "--- api on :18899"
DFC_DB_DSN="$BAD" timeout 90 python -m dfc.app --port 18899 > "$EV/task-close-R10-api.log" 2>&1
echo "API_EXIT=$?"
curl -s -o /dev/null -w 'API_HEALTH_HTTP=%{http_code}\n' http://127.0.0.1:18899/health
tail -3 "$EV/task-close-R10-api.log"
echo "--- scheduler"
DFC_DB_DSN="$BAD" timeout 90 python -m dfc.cli.scheduler > "$EV/task-close-R10-scheduler.log" 2>&1
echo "SCHED_EXIT=$?"
grep -E "数据库不可达|控制面日志上报失败|重投|告警" "$EV/task-close-R10-scheduler.log" | head -12
