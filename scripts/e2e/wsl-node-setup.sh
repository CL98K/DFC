#!/usr/bin/env bash
# DFC WSL 节点 E2E：把源码包里的生命周期入口与预检补到安装目录，写 node.env / node.token。
# 背景（差异文档 9.18 A/B）：servicectl install 只铺 bin/py/conf/services，不落 start.sh/stop.sh/
# uninstall.sh，也不写 node.env；且 start.sh 把日志写到 logs/worker.log|report.log，而 dfc-report
# 只读 logs/dfc-worker.log|dfc-report.log —— 这里补齐并用软链桥接。
# 幂等：重复执行结果一致。必须以 root 在 WSL 内运行（由 wsl -u root 调用）。
# 可配置环境变量（均有默认值，默认即当前 E2E 实测配置）：
#   SRC、ROOT、NODE_ID、REPORT_API、DB_DSN、SECRET_KEY、TOKEN_FILE、LOG_FORMAT
set -euo pipefail

SRC=${SRC:-/mnt/c/Users/black/Desktop/WorkerSpace/DFC/deploy/node-source/linux-amd64}
ROOT=${ROOT:-/home/xcl/dfc/node}
CERT_DIR=${CERT_DIR:-/home/xcl/dfc-certs}
RUNTIME_PY=${RUNTIME_PY:-/home/xcl/dfc-runtime/bin/python}
NODE_ID=${NODE_ID:-node_74c5fb7aa127}
REPORT_API=${REPORT_API:-https://127.0.0.1:17889}
DB_DSN=${DB_DSN:-postgresql://postgres:111111@127.0.0.1:15432/dfc_test_wsl_nodes}
SECRET_KEY=${SECRET_KEY:-vfxgdOHKYxdYaTRfP4U4FKxDjIu9dmBRZcF745ODu1w=}
TOKEN_FILE=${TOKEN_FILE:-/mnt/c/Users/black/Desktop/WorkerSpace/DFC/tmp-e2e/node.token}
LOG_FORMAT=${LOG_FORMAT:-json}

echo "SETUP_ROOT=$ROOT NODE_ID=$NODE_ID REPORT_API=$REPORT_API"

for f in start.sh stop.sh uninstall.sh; do
  install -o xcl -g xcl -m 0755 "$SRC/$f" "$ROOT/$f"
done
install -o xcl -g xcl -m 0755 "$SRC/dfc_preflight.py" "$ROOT/py/dfc_preflight.py"
echo "LIFECYCLE_COPIED=$(ls "$ROOT/start.sh" "$ROOT/stop.sh" "$ROOT/uninstall.sh" "$ROOT/py/dfc_preflight.py" | wc -l)"

mkdir -p "$ROOT/state/report" "$ROOT/logs" "$ROOT/run"
chown -R xcl:xcl "$ROOT/state" "$ROOT/logs" "$ROOT/run" || true

TOKEN=$(cat "$TOKEN_FILE")
[ -n "$TOKEN" ] || { echo "ERROR: $TOKEN_FILE 为空，先由 wsl_node_e2e.py 签发身份"; exit 1; }

cat > "$ROOT/conf/node.env" <<EOF
DFC_ENV=test
DFC_NODE_ID=$NODE_ID
DFC_NODE_ROOT=$ROOT
DFC_BUS=nats
DFC_NATS_URL=nats://127.0.0.1:4222
DFC_DB_DSN=$DB_DSN
DFC_SECRET_KEY=$SECRET_KEY
DFC_REPORT_API_URL=$REPORT_API
DFC_REPORT_CA_FILE=$CERT_DIR/ca.crt
DFC_REPORT_LOG_DIR=$ROOT/logs
DFC_REPORT_STATE_DIR=$ROOT/state/report
DFC_LOG_LEVEL=INFO
DFC_LOG_FORMAT=$LOG_FORMAT
EOF
chown xcl:xcl "$ROOT/conf/node.env"
chmod 600 "$ROOT/conf/node.env"

printf '%s' "$TOKEN" > "$ROOT/conf/node.token"
chown xcl:xcl "$ROOT/conf/node.token"
chmod 600 "$ROOT/conf/node.token"

ln -sfn worker.log "$ROOT/logs/dfc-worker.log"
ln -sfn report.log "$ROOT/logs/dfc-report.log"
chown -h xcl:xcl "$ROOT/logs/dfc-worker.log" "$ROOT/logs/dfc-report.log"

# 预检是安装的最后一道闸：失败必须让本脚本非零退出，不能用 `|| true` 吞掉后照样 SETUP_OK
# （审计 D10：preflight 失败仍报成功，等于把失败安装当已验收）。
set +e
PRE=$(runuser -u xcl -- bash -lc "cd $ROOT && $RUNTIME_PY $ROOT/py/dfc_preflight.py" 2>&1)
PRE_RC=$?
set -e
echo "PREFLIGHT_RC=$PRE_RC"
echo "PREFLIGHT=$PRE"
if [ "$PRE_RC" -ne 0 ]; then
  echo "SETUP_FAILED=preflight_rc=$PRE_RC" >&2
  exit "$PRE_RC"
fi

echo SETUP_OK
