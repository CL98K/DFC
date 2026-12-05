#!/usr/bin/env bash
# DFC 节点源码包固定生命周期入口：start（Linux）。
#
# 职责（docs/design/部署与运维.md §2.2 第 3 条、数织云DFC架构设计.md §7.3.1.1）：
#   1. 对「本机这一份安装」建立**唯一监管**：全寿命排他 flock，拿不到就阻塞退出；
#   2. 依次拉起 nats-server、dfc_worker.py、dfc_report.py，运行期内有界退避重启；
#   3. 收到 TERM/INT 时按「worker → NATS → report」的固定顺序停止并等待退出。
#
# 这里刻意**不用 PID 文件/端口可达/进程名**当唯一性证明：唯一性只由
# `<root>/run/node.lock` 的全寿命 flock 保证。`run/supervisor.json` 只记录监管进程的
# 启动时刻与 boot_id，供 stop.sh 复核「同一个进程、没被复用」。
#
# 用法：
#   ./start.sh [--install-dir DIR] [--foreground]
#
# 退出码：0 正常退出；1 前置条件不满足（未安装、锁被占、Python 版本不足）；2 参数错误。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT=""
FOREGROUND=0
PYTHON="${DFC_PYTHON:-python3}"
PYTHON_MIN="3.8.10"
RESTART_LIMIT=5

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

usage() { sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0; }

while [ "$#" -gt 0 ]; do
  case "$1" in
    -h|--help) usage ;;
    --install-dir|--root)
      [ "$#" -ge 2 ] || { printf 'ERROR: %s 需要一个目录参数\n' "$1" >&2; exit 2; }
      ROOT="$2"; shift 2 ;;
    --foreground) FOREGROUND=1; shift ;;
    *) printf 'ERROR: 不认识的参数：%s（本入口只接受 --install-dir/--root/--foreground）\n' "$1" >&2; exit 2 ;;
  esac
done

ROOT="${ROOT:-${DFC_NODE_ROOT:-/opt/dfc/node}}"
case "$ROOT" in
  /*) ;;
  *) die "安装目录必须是绝对路径：$ROOT" ;;
esac

NATS_BIN="$ROOT/bin/nats-server"
NATS_CONF="$ROOT/conf/nats.conf"
# 启动器位置：`dfc-servicectl install` 把薄启动器落在 `<root>/py/`，而本入口自己通常
# 就在源包里与启动器同级。两种位置都认，优先安装目录（那份是 install 校验过的）。
if [ -f "$ROOT/py/dfc_worker.py" ]; then
  WORKER="$ROOT/py/dfc_worker.py"
else
  WORKER="$SCRIPT_DIR/dfc_worker.py"
fi
if [ -f "$ROOT/py/dfc_report.py" ]; then
  REPORT="$ROOT/py/dfc_report.py"
else
  REPORT="$SCRIPT_DIR/dfc_report.py"
fi
if [ -f "$ROOT/py/dfc_preflight.py" ]; then
  PREFLIGHT="$ROOT/py/dfc_preflight.py"
else
  PREFLIGHT="$SCRIPT_DIR/dfc_preflight.py"
fi
RUN_DIR="$ROOT/run"
LOG_DIR="$ROOT/logs"
LOCK="$RUN_DIR/node.lock"
SUPERVISOR="$RUN_DIR/supervisor.json"
ENV_FILE="$ROOT/conf/node.env"

[ -d "$ROOT/bin" ] || die "安装目录 $ROOT 未安装（缺 bin/）；请先由平台执行 install"
[ -x "$NATS_BIN" ] || die "缺少 $NATS_BIN；源码包内的 NATS 未落位，请重新执行 install"
[ -f "$NATS_CONF" ] || die "缺少 $NATS_CONF；本入口不编造 NATS 配置"
[ -f "$WORKER" ] || die "源码包缺少 dfc_worker.py：$WORKER"
[ -f "$REPORT" ] || die "源码包缺少 dfc_report.py：$REPORT"
[ -f "$PREFLIGHT" ] || die "源码包缺少 dfc_preflight.py：$PREFLIGHT（预检入口由包完整性合同校验，缺失即不启动）"
mkdir -p "$RUN_DIR" "$LOG_DIR" "$ROOT/data"

command -v "$PYTHON" >/dev/null 2>&1 || die "找不到 Python 解释器（$PYTHON）；Python 由用户管理，DFC 不安装或更新"
# 固定只读预检（设计收口表 D-241 / 接口契约.md :1852）：解释器版本与必需依赖
# （dfc / psycopg / psycopg_pool）由包内 dfc_preflight.py 一处判定，本入口只按它输出的
# status/reason_code 分支，不再内联自造版本与导入检查。脚本不接受任何参数，stdout 只给
# 一个 {"status","reason_code"} 对象（退出码 0=passed / 1=failed / 2=unknown）。
PREFLIGHT_STDOUT="$("$PYTHON" "$PREFLIGHT" 2>>"$LOG_DIR/preflight.log" || true)"
_preflight_field() {
  printf '%s' "$PREFLIGHT_STDOUT" \
    | sed -n "s/.*\"$1\"[[:space:]]*:[[:space:]]*\"\([A-Za-z0-9._-]*\)\".*/\1/p" | head -n 1
}
PREFLIGHT_STATUS="$(_preflight_field status)"
PREFLIGHT_REASON="$(_preflight_field reason_code)"
[ -n "$PREFLIGHT_STATUS" ] || { PREFLIGHT_STATUS="unknown"; PREFLIGHT_REASON="invalid_result"; }

HAVE_DFC=1
WORKER_READY=1
case "$PREFLIGHT_STATUS:$PREFLIGHT_REASON" in
  passed:ok) ;;
  failed:python_version)
    die "Python 版本低于 ${PYTHON_MIN}（$("$PYTHON" -V 2>&1)）；Python 与依赖由用户管理"
    ;;
  *)
    # 依赖不齐或预检结果不可信：worker 一定起不来（或行为不可预期），不拉起；report 只依赖
    # 标准库与 dfc.common.timeutil，只要 dfc 能导入就照旧拉起 —— 它会把
    # environment_check={status:"failed",reason_code} 上报，节点因此在控制面保持「未就绪」
    # （identity.py 的 _advance_node_sample 按 passed 才 ready），而不是无声消失。NATS 用包内
    # 自带可执行、与 dfc 无关，照旧拉起（D-174 净机自举缺口 2 的口径）。
    WORKER_READY=0
    log "警告：预检未通过（status=$PREFLIGHT_STATUS reason_code=$PREFLIGHT_REASON）；本次监管不拉起 worker，report 与 NATS 照旧拉起"
    ;;
esac
# 目标机上的 DFC 运行时由用户自管（架构 :1440）。没有它时 worker/report 都起不来，但 NATS
# 用的是包内自带可执行、与 dfc 包无关 —— 这里因此不 die（那会把本来能跑的 NATS 一起拒掉，
# 正是 D-174 的净机自举缺口 2），改成「只跳过 worker 与 report」的闩锁。
if ! "$PYTHON" -c "import dfc" >/dev/null 2>&1; then
  HAVE_DFC=0
  WORKER_READY=0
  log "警告：解释器 $PYTHON 无法 import dfc（目标机未安装 DFC 运行时）；本次监管只拉起 NATS，worker 与 report 不拉起；装好运行时后重启本入口即可"
fi

# 全寿命排他锁：拿不到就说明已有一个监管在跑，绝不双监管/双 store writer。
exec 9>"$LOCK"
flock -n 9 || die "已有监管进程持有 $LOCK；本机的 worker/NATS/report 只允许一个监管，请先 stop 或人工核对"

if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck disable=SC1090
  . "$ENV_FILE"
  set +a
fi

PROC_NATS=""
PROC_WORKER=""
PROC_REPORT=""

_stop_one() {
  local name="$1" pid="$2"
  [ -n "$pid" ] || return 0
  kill -TERM "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
  local waited=0
  while kill -0 "$pid" 2>/dev/null; do
    [ "$waited" -lt 30 ] || { log "警告：$name（pid $pid）在 30 秒内未退出，保持记录、不再强杀"; return 1; }
    sleep 1
    waited=$((waited + 1))
  done
  log "已停止 $name（pid $pid，确认退出）"
  return 0
}

_stop_all() {
  # 固定顺序：先 worker（它自己停 NATS），再 NATS 及子树，report 留到末尾。
  _stop_one worker "$PROC_WORKER" || true
  _stop_one nats "$PROC_NATS" || true
  _stop_one report "$PROC_REPORT" || true
  rm -f "$SUPERVISOR" "$RUN_DIR/components.json"
  log "全部组件已停止；未删除任何程序、配置或数据"
}

_proc_starttime() {
  [ -r "/proc/$1/stat" ] || { printf ''; return 0; }
  awk '{print $22}' "/proc/$1/stat" 2>/dev/null || printf ''
}

_write_components() {
  # stop.sh 用这些记录复核「是不是同一个进程」，pid 复用时不误杀。
  local boot=""
  [ -r /proc/sys/kernel/random/boot_id ] && boot="$(cat /proc/sys/kernel/random/boot_id)"
  local w_pid="${PROC_WORKER:-0}" w_st="" n_pid="${PROC_NATS:-0}" n_st="" r_pid="${PROC_REPORT:-0}" r_st=""
  [ "$w_pid" -gt 0 ] 2>/dev/null && w_st="$(_proc_starttime "$w_pid")"
  [ "$n_pid" -gt 0 ] 2>/dev/null && n_st="$(_proc_starttime "$n_pid")"
  [ "$r_pid" -gt 0 ] 2>/dev/null && r_st="$(_proc_starttime "$r_pid")"
  printf '{"worker_pid": %d, "worker_starttime": "%s", "worker_boot_id": "%s", "nats_pid": %d, "nats_starttime": "%s", "nats_boot_id": "%s", "report_pid": %d, "report_starttime": "%s", "report_boot_id": "%s"}\n' \
    "$w_pid" "$w_st" "$boot" "$n_pid" "$n_st" "$boot" "$r_pid" "$r_st" "$boot" \
    > "$RUN_DIR/components.json.tmp"
  mv -f "$RUN_DIR/components.json.tmp" "$RUN_DIR/components.json"
}

_supervisor_identity() {
  local starttime=""
  if [ -r "/proc/$$/stat" ]; then
    starttime="$(awk '{print $22}' "/proc/$$/stat" 2>/dev/null || true)"
  fi
  local boot_id=""
  [ -r /proc/sys/kernel/random/boot_id ] && boot_id="$(cat /proc/sys/kernel/random/boot_id)"
  printf '{"pid": %d, "starttime": "%s", "boot_id": "%s", "root": "%s", "command": "start.sh"}\n' \
    "$$" "$starttime" "$boot_id" "$ROOT" > "$RUN_DIR/supervisor.json.tmp"
  mv -f "$RUN_DIR/supervisor.json.tmp" "$SUPERVISOR"
}

_start_nats() {
  setsid "$NATS_BIN" -c "$NATS_CONF" >>"$LOG_DIR/nats.log" 2>&1 &
  PROC_NATS=$!
  _write_components
  local waited=0
  while [ "$waited" -lt 20 ]; do
    if grep -q 'Server is ready' "$LOG_DIR/nats.log" 2>/dev/null; then
      log "NATS 已就绪（pid $PROC_NATS）"
      return 0
    fi
    sleep 1
    waited=$((waited + 1))
  done
  log "警告：NATS 20 秒内未打印 ready（pid $PROC_NATS）；继续监管，report 独立运行"
  return 0
}

_start_worker() {
  if [ "$WORKER_READY" -eq 0 ]; then
    log "跳过 worker：预检未通过（status=$PREFLIGHT_STATUS reason_code=$PREFLIGHT_REASON）；依赖不齐时 worker 起不来"
    return 0
  fi
  local node_id="${DFC_NODE_ID:-}"
  setsid "$PYTHON" "$WORKER" ${node_id:+--node-id "$node_id"} >>"$LOG_DIR/worker.log" 2>&1 &
  PROC_WORKER=$!
  _write_components
  log "worker 已拉起（pid $PROC_WORKER）"
}

_start_report() {
  if [ "$HAVE_DFC" -eq 0 ]; then
    log "跳过 report：目标机未安装 DFC 运行时（$PYTHON 无法 import dfc）"
    return 0
  fi
  local args=()
  [ -n "${DFC_REPORT_API_URL:-}" ] && args+=(--api-url "$DFC_REPORT_API_URL")
  [ -n "${DFC_NODE_ID:-}" ] && args+=(--node-id "$DFC_NODE_ID")
  [ -f "$ROOT/conf/node.token" ] && args+=(--token-file "$ROOT/conf/node.token")
  setsid "$PYTHON" "$REPORT" "${args[@]}" >>"$LOG_DIR/report.log" 2>&1 &
  PROC_REPORT=$!
  _write_components
  log "report 已拉起（pid $PROC_REPORT）；它独立运行，worker/NATS 故障不停止它"
}

trap 'log "收到停止信号"; _stop_all; exit 0' TERM INT

_supervisor_identity
log "监管已建立：root=$ROOT pid=$$ lock=$LOCK"

_start_nats
_start_worker
_start_report

if [ "$FOREGROUND" -eq 1 ]; then
  log "前台模式：Ctrl-C 停止；后台服务模式请直接运行本脚本"
fi

restarts_nats=0
restarts_worker=0
restarts_report=0

while :; do
  sleep 5
  if ! kill -0 "$PROC_NATS" 2>/dev/null; then
    restarts_nats=$((restarts_nats + 1))
    if [ "$restarts_nats" -gt "$RESTART_LIMIT" ]; then
      log "NATS 连续异常 $restarts_nats 次，超过上限 $RESTART_LIMIT；停止重启并退出（交给人工核对）"
      _stop_all
      exit 1
    fi
    log "NATS 已退出，第 $restarts_nats 次有界退避重启"
    sleep "$((restarts_nats * 2))"
    _start_nats
  fi
  if [ "$WORKER_READY" -eq 1 ] && ! kill -0 "$PROC_WORKER" 2>/dev/null; then
    restarts_worker=$((restarts_worker + 1))
    if [ "$restarts_worker" -gt "$RESTART_LIMIT" ]; then
      log "worker 连续异常 $restarts_worker 次，超过上限；不再拉起（worker 缺失不停止 report）"
    else
      log "worker 已退出，第 $restarts_worker 次有界退避重启"
      sleep "$((restarts_worker * 2))"
      _start_worker
    fi
  fi
  if [ "$HAVE_DFC" -eq 1 ] && ! kill -0 "$PROC_REPORT" 2>/dev/null; then
    restarts_report=$((restarts_report + 1))
    if [ "$restarts_report" -gt "$RESTART_LIMIT" ]; then
      log "report 连续异常 $restarts_report 次，超过上限 $RESTART_LIMIT；不再拉起（交给人工核对）"
    else
      log "report 已退出，第 $restarts_report 次有界退避重启"
      sleep "$((restarts_report * 2))"
      _start_report
    fi
  fi
  if [ -f "$RUN_DIR/stop.request" ]; then
    log "发现 $RUN_DIR/stop.request，按固定顺序停止"
    rm -f "$RUN_DIR/stop.request"
    _stop_all
    exit 0
  fi
done
