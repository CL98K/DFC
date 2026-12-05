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

# 节点侧日志统一为单行 JSON（契约 §9.17.3：采集侧逐行解析，解析不了的行整段跳过）。
# worker/report 的 stderr 由本脚本重定向进 logs/worker.log、logs/report.log；控制台仍是
# 人类可读文本时，采集器会把本节点日志整段丢弃（现场：report.log 720 行 0 条 JSON）。
# 这里给默认值，调试可用 DFC_LOG_FORMAT=text 覆盖。
export DFC_LOG_FORMAT="${DFC_LOG_FORMAT:-json}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT=""
FOREGROUND=0
PYTHON="${DFC_PYTHON:-python3}"
PYTHON_MIN="3.8.10"
RESTART_LIMIT=5
# 租约被他人持有时 worker 一定起不来（dashboard 上就是「worker 永久停摆」）。这种情况
# 不是崩溃，而是「上一个实例的租约还没过期」：每轮（5 秒）重试、不消耗崩溃预算，用时间窗兜底
# （持续 10 分钟仍拿不到租约就只暂停 worker 重试，绝不无限静默重试，也绝不因此停掉 report）。
# 租约 TTL 由 worker 侧持有（默认 60 秒），时间窗必须显著大于它。
LEASE_RETRY_WINDOW=600

log() {
  # 单行 JSON：监管进程自己的输出也按同一格式，避免往被采集的文件里混入不可解析行。
  local msg="$*"
  msg="${msg//\\/\\\\}"
  msg="${msg//\"/\\\"}"
  printf '{"ts":"%s","level":"INFO","logger":"start.sh","role":"supervisor","message":"%s"}\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$msg"
}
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
# 故障预算与启动归因（部署与运维.md §2.1.1）：随包下发的纯标准库模块，节点侧唯一实现。
if [ -f "$ROOT/py/dfc_budget.py" ]; then
  BUDGET="$ROOT/py/dfc_budget.py"
else
  BUDGET="$SCRIPT_DIR/dfc_budget.py"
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
[ -f "$BUDGET" ] || die "源码包缺少 dfc_budget.py：$BUDGET（故障预算入口缺失即不自动拉起，交人工）"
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
# fd 9 在 bash 里没有 FD_CLOEXEC（`exec 9>` 不会自动设），子进程会继承它、监管被
# kill -9 后仍由 report/worker/nats 持有，导致重新 start 误报「已有监管进程持有」。
# 语义收口：锁只属于监管自己 —— 三个长驻子进程的 spawn 都显式 `9>&-` 关闭继承，
# 短暂子进程（awk/sed 等）随自身退出自然释放，不影响加锁判定。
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

_worker_lease_held() {
  # worker 因租约被他人持有退出时，最后几行 worker.log 必有「不抢租」这一句
  # （dfc/runtime/worker/supervisor.py:312 的错误文案）。只读文件、不猜进程名。
  [ -f "$LOG_DIR/worker.log" ] || return 1
  tail -n 5 "$LOG_DIR/worker.log" 2>/dev/null | grep -q '不抢租'
}

_start_nats() {
  setsid "$NATS_BIN" -c "$NATS_CONF" >>"$LOG_DIR/nats.log" 2>&1 9>&- &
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
  setsid "$PYTHON" "$WORKER" ${node_id:+--node-id "$node_id"} >>"$LOG_DIR/worker.log" 2>&1 9>&- &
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
  setsid "$PYTHON" "$REPORT" "${args[@]}" >>"$LOG_DIR/report.log" 2>&1 9>&- &
  PROC_REPORT=$!
  _write_components
  log "report 已拉起（pid $PROC_REPORT）；它独立运行，worker/NATS 故障不停止它"
}

_existing_daemon_pid() {
  # 监管被 kill -9 后子进程会活着，而锁已是空的（子进程不再继承 fd 9）。此时直接再 spawn
  # 会出现「双 worker / 双 report」两个写者，故先按「cmdline 必须含本安装目录」认领自己的
  # 进程并接管监管，不碰别的节点/别的安装目录。
  local marker="$1" pid
  for pid in $(pgrep -f -- "$marker" 2>/dev/null); do
    [ "$pid" = "$$" ] && continue
    tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -qF -- "$ROOT" && { printf '%s' "$pid"; return 0; }
  done
  return 1
}

trap 'log "收到停止信号"; _stop_all; exit 0' TERM INT

_supervisor_identity
log "监管已建立：root=$ROOT pid=$$ lock=$LOCK"

PROC_NATS="$(_existing_daemon_pid "bin/nats-server")" || PROC_NATS=""
PROC_WORKER="$(_existing_daemon_pid "py/dfc_worker.py")" || PROC_WORKER=""
PROC_REPORT="$(_existing_daemon_pid "py/dfc_report.py")" || PROC_REPORT=""
if [ -n "$PROC_NATS" ] || [ -n "$PROC_WORKER" ] || [ -n "$PROC_REPORT" ]; then
  log "接管上一个监管遗留的进程：nats=${PROC_NATS:-无} worker=${PROC_WORKER:-无} report=${PROC_REPORT:-无}（不再重复拉起）"
fi

# 预算门禁函数必须在「首次拉起」之前定义（bash 按调用时解析函数）。
declare -A EXHAUSTED_LOGGED=([nats]=0 [worker]=0 [report]=0)
#: 停用只提示一次，避免每 5 秒刷屏（理由同 EXHAUSTED_LOGGED）
declare -A INTENT_DISABLED_LOGGED=([nats]=0 [worker]=0 [report]=0)
declare -A COMPONENT_MARKER=([nats]="bin/nats-server" [worker]="py/dfc_worker.py" [report]="py/dfc_report.py")
BUDGET_OK=0

_budget_begin() {
  "$PYTHON" "$BUDGET" --root "$ROOT" --node-id "${DFC_NODE_ID:-}" \
    begin "$1" --source "$2" --reason-code supervisor_restart 2>>"$LOG_DIR/budget.log"
}
_budget_end() {
  "$PYTHON" "$BUDGET" --root "$ROOT" end "$1" --outcome "$2" --reason-code "$3" \
    2>>"$LOG_DIR/budget.log"
}
_budget_alive() {
  "$PYTHON" "$BUDGET" --root "$ROOT" alive "$1" 2>>"$LOG_DIR/budget.log"
}

_component_running() {
  local marker="${COMPONENT_MARKER[$1]:-}" pid
  [ -n "$marker" ] || return 1
  for pid in $(pgrep -f -- "$marker" 2>/dev/null); do
    [ "$pid" = "$$" ] && continue
    tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -qF -- "$ROOT" && return 0
  done
  return 1
}

# 自动拉起门禁：0=可以启动（已记账）；3=退避未到/上轮结果未知；4=预算耗尽（锁存）；
# 5=意图为停用（停用优先，不起、也不清预算）。
# 锁存的语义是「阻断自动启动」——不杀任何仍在运行的实例，report 继续把 exhausted 报上去。
_budget_intent() {
  "$PYTHON" "$BUDGET" --root "$ROOT" intent "$1" 2>>"$LOG_DIR/budget.log"
}

_budget_gate() {
  local component="$1" label="$2" source="${3:-crash_restart}" out code intent_out intent_code
  BUDGET_OK=0
  code=0
  # 停用优先：启用了没有是控制面的持久意图，不是「看起来该在跑」。逐组件判，不共用结论。
  intent_code=0
  intent_out="$(_budget_intent "$component")" || intent_code=$?
  case "$intent_code" in
    0) ;;
    5)
      if [ "${INTENT_DISABLED_LOGGED[$component]:-0}" -eq 0 ]; then
        INTENT_DISABLED_LOGGED[$component]=1
        log "$label 意图为停用（enabled=false）：不自动拉起（停用优先）；需要运行时先 dfc-servicectl start $component 显式启用"
      fi
      return 0
      ;;
    *)
      log "$label 意图判定失败（退出码 $intent_code：$intent_out）；本次不自动拉起，交人工核对"
      return 0
      ;;
  esac
  # 命令替换的退出码就是它的状态：set -e 下必须先接住，否则「预算耗尽」会把监管一起带走
  out="$(_budget_begin "$component" "$source")" || code=$?
  case "$code" in
    0)
      BUDGET_OK=1
      EXHAUSTED_LOGGED[$component]=0
      ;;
    3)
      # 结果未知（监管自己被 kill 时的那次尝试）：进程确实不在才算一次失败，随后按退避重试
      if ! _component_running "$component"; then
        _budget_end "$component" unexpected outcome_unknown >/dev/null 2>&1 || true
      fi
      log "$label 本次不重启：退避窗口未到或上轮结果待对账（$out）"
      ;;
    4)
      if [ "${EXHAUSTED_LOGGED[$component]:-0}" -eq 0 ]; then
        EXHAUSTED_LOGGED[$component]=1
        log "$label 连续 ${RESTART_LIMIT} 次确定失败：预算已耗尽（exhausted），不再自动拉起，等待人工 recover（dfc-servicectl start $component）；不终止任何仍在运行的实例"
      fi
      ;;
    5)
      if [ "${INTENT_DISABLED_LOGGED[$component]:-0}" -eq 0 ]; then
        INTENT_DISABLED_LOGGED[$component]=1
        log "$label 意图为停用（enabled=false）：不自动拉起（停用优先）"
      fi
      ;;
    *)
      log "$label 预算记账失败（退出码 $code：$out）；本次不自动拉起，交人工核对"
      ;;
  esac
}
# 首次拉起同样受预算约束：耗尽后重启本入口不会绕过锁存（开机 / 监管重启用不同来源归因）。
BUDGET_STATE="$ROOT/state/node_budget.json"
_initial_source() {
  local boot_id=""
  [ -r /proc/sys/kernel/random/boot_id ] && boot_id="$(cat /proc/sys/kernel/random/boot_id)"
  if [ -n "$boot_id" ] && [ -f "$BUDGET_STATE" ] \
     && grep -qF "\"boot_id\":\"$boot_id\"" "$BUDGET_STATE" 2>/dev/null; then
    printf 'supervisor_recovery'
  else
    printf 'os_boot'
  fi
}
INITIAL_SOURCE="$(_initial_source)"

# 首次拉起顺序：report 先起（它不等待 worker/NATS/PG，是独立故障域），再 NATS，最后 worker。
# 每个组件单独过门禁、单独归因；任一组件的停用/耗尽只影响它自己。
if [ -z "$PROC_REPORT" ]; then
  if [ "$HAVE_DFC" -eq 1 ]; then
    _budget_gate report "report" "$INITIAL_SOURCE"
    if [ "$BUDGET_OK" -eq 1 ]; then
      _start_report
    else
      log "report 本次未启动：预算耗尽、意图停用或不可用（等待人工 recover）"
    fi
  fi
fi
if [ -z "$PROC_NATS" ]; then
  _budget_gate nats "NATS" "$INITIAL_SOURCE"
  if [ "$BUDGET_OK" -eq 1 ]; then
    _start_nats
  else
    log "NATS 本次未启动：预算耗尽、意图停用或不可用（等待人工 recover）"
  fi
fi
if [ -z "$PROC_WORKER" ]; then
  if [ "$WORKER_READY" -eq 1 ]; then
    _budget_gate worker "worker" "$INITIAL_SOURCE"
    if [ "$BUDGET_OK" -eq 1 ]; then
      _start_worker
    else
      log "worker 本次未启动：预算耗尽、意图停用或不可用（等待人工 recover）"
    fi
  fi
fi

if [ "$FOREGROUND" -eq 1 ]; then
  log "前台模式：Ctrl-C 停止；后台服务模式请直接运行本脚本"
fi

LEASE_WAIT_STARTED=0
#: 租约等待到期后只暂停 worker 重试（局部阻塞），不停止 report/NATS
WORKER_BLOCKED=0
#: 每 12 轮（约 60 秒）核一次「连续存活 600 秒」，重置预算的重置粒度比进程存活判定粗一档，
#: 避免每 5 秒就读写一次受保护状态文件。
TICK=0
ALIVE_EVERY=12

#: 预算耗尽只在日志里说一次（report 仍会把 exhausted 持续上报，不需要刷屏）

while :; do
  sleep 5
  TICK=$((TICK + 1))
  if ! kill -0 "$PROC_NATS" 2>/dev/null; then
    _budget_end nats unexpected unexpected_exit >/dev/null 2>&1 || true
    _budget_gate nats "NATS"
    if [ "$BUDGET_OK" -eq 1 ]; then
      log "NATS 已退出（预算允许），按受保护预算重新拉起"
      _start_nats
    fi
  elif [ $((TICK % ALIVE_EVERY)) -eq 0 ]; then
    _budget_alive nats >/dev/null 2>&1 || true
  fi

  if [ "$WORKER_READY" -eq 1 ] && ! kill -0 "$PROC_WORKER" 2>/dev/null; then
    if _worker_lease_held; then
      # 不是崩溃：上一实例的租约未过期，worker 按设计不抢租。不消耗故障预算，每 5 秒重试。
      # 到期只停「重试 worker」这一件事，不停止 NATS/report：局部阻塞不等于整组停机
      # （部署与运维.md §2.1.1：三个组件各自独立，任一耗尽/阻塞不得 stop_all）。
      _budget_end worker planned planned_exit >/dev/null 2>&1 || true
      [ "$LEASE_WAIT_STARTED" -gt 0 ] || LEASE_WAIT_STARTED="$(date +%s)"
      lease_waited=$(( $(date +%s) - LEASE_WAIT_STARTED ))
      if [ "$lease_waited" -ge "$LEASE_RETRY_WINDOW" ]; then
        if [ "${WORKER_BLOCKED:-0}" -eq 0 ]; then
          WORKER_BLOCKED=1
          log "worker 租约被他人持有已等待 ${lease_waited} 秒（上限 ${LEASE_RETRY_WINDOW} 秒）：暂停重试 worker，监管继续守护 NATS 与 report（worker 缺失不停止 report），交人工核对"
        fi
      else
        log "worker 未启动：租约被他人持有（不抢租）；下一个 5 秒周期重试，已等待 ${lease_waited}/${LEASE_RETRY_WINDOW} 秒，不消耗故障预算"
        _start_worker
      fi
    else
      LEASE_WAIT_STARTED=0
      WORKER_BLOCKED=0
      _budget_end worker unexpected unexpected_exit >/dev/null 2>&1 || true
      _budget_gate worker "worker"
      if [ "$BUDGET_OK" -eq 1 ]; then
        log "worker 已退出（预算允许），按受保护预算重新拉起"
        _start_worker
      fi
    fi
  else
    LEASE_WAIT_STARTED=0
    if [ "$WORKER_READY" -eq 1 ] && [ $((TICK % ALIVE_EVERY)) -eq 0 ]; then
      _budget_alive worker >/dev/null 2>&1 || true
    fi
  fi

  if [ "$HAVE_DFC" -eq 1 ] && ! kill -0 "$PROC_REPORT" 2>/dev/null; then
    _budget_end report unexpected unexpected_exit >/dev/null 2>&1 || true
    _budget_gate report "report"
    if [ "$BUDGET_OK" -eq 1 ]; then
      log "report 已退出（预算允许），按受保护预算重新拉起"
      _start_report
    fi
  elif [ "$HAVE_DFC" -eq 1 ] && [ $((TICK % ALIVE_EVERY)) -eq 0 ]; then
    _budget_alive report >/dev/null 2>&1 || true
  fi

  if [ -f "$RUN_DIR/stop.request" ]; then
    log "发现 $RUN_DIR/stop.request，按固定顺序停止"
    rm -f "$RUN_DIR/stop.request"
    _budget_end worker planned planned_exit >/dev/null 2>&1 || true
    _budget_end nats planned planned_exit >/dev/null 2>&1 || true
    _budget_end report planned planned_exit >/dev/null 2>&1 || true
    _stop_all
    exit 0
  fi
done
