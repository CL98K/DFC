#!/usr/bin/env bash
# DFC 生产 8899：给 WSL 节点补生命周期入口与 conf（install 只铺 bin/py/services，见差异 9.18 A/B）。
# 幂等；root 运行。SRC 为仓库节点源码目录，ROOT 为节点安装目录。
set -euo pipefail

SRC=${SRC:-/mnt/c/Users/black/Desktop/WorkerSpace/DFC/deploy/node-source/linux-amd64}
ROOT=${ROOT:-/home/xcl/dfc-prod/node}
RUNTIME_PY=${RUNTIME_PY:-/home/xcl/dfc-runtime/bin/python}
NODE_ID=${NODE_ID:?NODE_ID required}
REPORT_API=${REPORT_API:-http://127.0.0.1:8899}
DB_DSN=${DB_DSN:-postgresql://postgres:111111@127.0.0.1:5432/dfc}
SECRET_KEY=${SECRET_KEY:?SECRET_KEY required}
TOKEN_FILE=${TOKEN_FILE:-/mnt/c/Users/black/Desktop/WorkerSpace/DFC/tmp-e2e/prod/node.token}

echo "SETUP_ROOT=$ROOT NODE_ID=$NODE_ID REPORT_API=$REPORT_API"

for f in start.sh stop.sh uninstall.sh; do
  install -o xcl -g xcl -m 0755 "$SRC/$f" "$ROOT/$f"
done
install -o xcl -g xcl -m 0755 "$SRC/dfc_preflight.py" "$ROOT/py/dfc_preflight.py"
echo "LIFECYCLE_COPIED=$(ls "$ROOT/start.sh" "$ROOT/stop.sh" "$ROOT/uninstall.sh" "$ROOT/py/dfc_preflight.py" | wc -l)"

mkdir -p "$ROOT/state/report" "$ROOT/logs" "$ROOT/run"
chown -R xcl:xcl "$ROOT/state" "$ROOT/logs" "$ROOT/run" || true

TOKEN=$(cat "$TOKEN_FILE")
[ -n "$TOKEN" ] || { echo "ERROR: $TOKEN_FILE empty"; exit 1; }

cat > "$ROOT/conf/node.env" <<EOF
DFC_ENV=production
DFC_NODE_ID=$NODE_ID
DFC_NODE_ROOT=$ROOT
DFC_BUS=nats
DFC_NATS_URL=nats://127.0.0.1:4222
DFC_DB_DSN=$DB_DSN
DFC_SECRET_KEY=$SECRET_KEY
DFC_REPORT_API_URL=$REPORT_API
DFC_REPORT_LOG_DIR=$ROOT/logs
DFC_REPORT_STATE_DIR=$ROOT/state/report
DFC_LOG_LEVEL=INFO
DFC_LOG_FORMAT=json
EOF
chown xcl:xcl "$ROOT/conf/node.env"
chmod 600 "$ROOT/conf/node.env"

printf '%s' "$TOKEN" > "$ROOT/conf/node.token"
chown xcl:xcl "$ROOT/conf/node.token"
chmod 600 "$ROOT/conf/node.token"

ln -sfn worker.log "$ROOT/logs/dfc-worker.log"
ln -sfn report.log "$ROOT/logs/dfc-report.log"
chown -h xcl:xcl "$ROOT/logs/dfc-worker.log" "$ROOT/logs/dfc-report.log"

set +e
PRE=$(runuser -u xcl -- bash -lc "cd $ROOT && $RUNTIME_PY $ROOT/py/dfc_preflight.py" 2>&1)
set -e
echo "PREFLIGHT=$(echo "$PRE" | tail -5)"
echo SETUP_OK
