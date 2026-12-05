cd /c/Users/black/Desktop/WorkerSpace/DFC
set -a
. /c/ProgramData/dfc/etc/dfc-api.env 2>/dev/null
set +a
export DFC_ENV=dev
export DFC_DB_DSN="postgresql://postgres:111111@127.0.0.1:5432/dfc_view"
export DFC_PG_REQUIRE_TLS=0
export DFC_BUS=local
export DFC_BUS_DIR="data/bus"
export DFC_HOST=127.0.0.1
export DFC_PORT=8899
export DFC_SERVICE_LOG_STATE_DIR="data/service-log-state-dfcview"
python -m dfc.cli.worker --node-id node01
