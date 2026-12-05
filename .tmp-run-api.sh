#!/bin/bash
export DFC_ENV="production"
export DFC_SECRET_KEY="y+Odl0Q4I/QZ+NB2bw25A5ZiSgMOK/qh7TpoRSNvfnE="
export DFC_DB_DSN="postgresql://postgres:111111@127.0.0.1:5432/dfc"
export DFC_BUS="nats"
export DFC_HOST="127.0.0.1"
export DFC_PORT="8899"
export DFC_RESOURCE_IMPORT_SCRATCH_DIR="C:/tmp/dfc_import"
export DFC_ALLOW_LOOPBACK_TARGETS="127.0.0.1,::1,localhost"
export DFC_NATS_USER="dfc-api"
export DFC_NATS_PASSWORD="MfIwRdcPdpNbUKOiaRfuf7nHVD08VjMA"
export DFC_NATS_TLS_CA="C:\ProgramData\dfc\tls\ca.crt"
export DFC_NATS_TLS_VERIFY="1"
export DFC_JOURNAL_DIR="C:\ProgramData\dfc\journal"
export DFC_JOURNAL_KEY="xgbw+4eX2rvQJPiXD20kVjFz0KJ2ntFBB+UVon9Isvk="
export PYTHONPATH=.
cd /c/Users/black/Desktop/WorkerSpace/DFC
export DFC_PG_REQUIRE_TLS=0
export DFC_NATS_URL="nats://[::1]:4222"
python -m dfc.cli.api
