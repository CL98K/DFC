#!/usr/bin/env bash
# usage: vfy_run.sh <logfile> <pytest args...>
set -u
cd /c/Users/black/Desktop/WorkerSpace/DFC || exit 1
export DFC_PGPW=111111
export DFC_SECRET_KEY="$(sed -n 's/^DFC_SECRET_KEY=//p' /c/tmp/dfc-etc-prod/dfc-api.env | tr -d '\r')"
export DFC_TEST_DB=dfc_test_vfy_n
export PYTHONIOENCODING=utf-8
log="$1"; shift
python -m pytest -o addopts="" -q "$@" >"$log" 2>&1
echo "EXIT=$?" >>"$log"
tail -25 "$log"
