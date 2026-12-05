#!/usr/bin/env bash
# DFC 节点源码包固定生命周期入口：stop（Linux）。
#
# 职责（docs/design/部署与运维.md §2.2 第 3 条）：
#   - 只**停止**，不删除任何程序、配置或数据；
#   - 固定顺序 worker → NATS（及子树）→ report，report 留到末尾；
#   - 每一步都要「确认退出」：监管由全寿命 flock 持有，只有锁被释放且进程消失才算退出；
#   - 无法确认退出时明确报告并返回非 0，绝不冒充已停止。
#
# 唯一性判据仍是 `<root>/run/node.lock` 的全寿命 flock：PID 文件、端口可达、
# 进程名一律不作为「已停止」的证明。`run/supervisor.json` 只用来复核
# 「是不是同一个监管进程（pid + 启动时刻 + boot_id）」，避免误杀被复用的 pid。
#
# 用法：
#   ./stop.sh [--install-dir DIR] [--timeout 秒]
#
# 退出码：0 已确认停止/本来没在跑；1 停止未确认或前置条件不满足；2 参数错误。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT=""
TIMEOUT=60
PYTHON="${DFC_PYTHON:-python3}"

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

while [ "$#" -gt 0 ]; do
  case "$1" in
    -h|--help) sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --install-dir|--root)
      [ "$#" -ge 2 ] || { printf 'ERROR: %s 需要一个目录参数\n' "$1" >&2; exit 2; }
      ROOT="$2"; shift 2 ;;
    --timeout)
      [ "$#" -ge 2 ] || { printf 'ERROR: --timeout 需要一个秒数\n' >&2; exit 2; }
      TIMEOUT="$2"; shift 2 ;;
    *) printf 'ERROR: 不认识的参数：%s（本入口只接受 --install-dir/--root/--timeout）\n' "$1" >&2; exit 2 ;;
  esac
done

ROOT="${ROOT:-${DFC_NODE_ROOT:-/opt/dfc/node}}"
case "$ROOT" in
  /*) ;;
  *) die "安装目录必须是绝对路径：$ROOT" ;;
esac
case "$TIMEOUT" in
  ''|*[!0-9]*) die "--timeout 必须是正整数秒：$TIMEOUT" ;;
esac

RUN_DIR="$ROOT/run"
LOCK="$RUN_DIR/node.lock"
SUPERVISOR="$RUN_DIR/supervisor.json"
COMPONENTS="$RUN_DIR/components.json"

# 进程身份：pid + /proc 启动时刻，boot_id 防止跨重启误认。
_proc_starttime() {
  [ -r "/proc/$1/stat" ] || return 1
  awk '{print $22}' "/proc/$1/stat" 2>/dev/null
}
_boot_id() {
  [ -r /proc/sys/kernel/random/boot_id ] && cat /proc/sys/kernel/random/boot_id || printf ''
}

# 锁可用 = 没有任何监管持有它。
_lock_free() {
  exec 9>>"$LOCK"
  flock -n 9
}

_wait_gone() {
  # $1=pid  $2=starttime  $3=boot_id
  local pid="$1" starttime="$2" boot="$3" waited=0
  while [ "$waited" -lt "$TIMEOUT" ]; do
    local alive=0
    if kill -0 "$pid" 2>/dev/null; then
      local now_start=""
      now_start="$(_proc_starttime "$pid" || true)"
      if [ -n "$now_start" ] && [ -n "$starttime" ] && [ "$now_start" != "$starttime" ]; then
        alive=0   # pid 已被复用，原进程已退出
      else
        alive=1
      fi
    fi
    if [ "$boot" != "$(_boot_id)" ]; then
      alive=0     # 机器已重启，原进程不可能还活着
    fi
    if [ "$alive" -eq 0 ]; then
      return 0
    fi
    sleep 1
    waited=$((waited + 1))
  done
  return 1
}

_read_json_field() {
  # $1=文件 $2=字段（只支持扁平的 pid/starttime/boot_id/root）
  "$PYTHON" - "$1" "$2" <<'PY' 2>/dev/null
import json, sys
try:
    data = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    sys.exit(1)
value = data.get(sys.argv[2])
if value is None:
    sys.exit(1)
print(value)
PY
}

stopped_any=0
failed=0

# 第一段：先停监管进程本身（它会按固定顺序停自己的子树并确认退出）。
if [ -f "$SUPERVISOR" ]; then
  pid="$(_read_json_field "$SUPERVISOR" pid || true)"
  starttime="$(_read_json_field "$SUPERVISOR" starttime || true)"
  boot="$(_read_json_field "$SUPERVISOR" boot_id || true)"
  root_recorded="$(_read_json_field "$SUPERVISOR" root || true)"
  if [ -n "$root_recorded" ] && [ "$root_recorded" != "$ROOT" ]; then
    die "监管记录里的安装目录是 $root_recorded，与本次 $ROOT 不一致；请确认节点实际安装目录后再执行"
  fi
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    now_start="$(_proc_starttime "$pid" || true)"
    if [ -n "$now_start" ] && [ -n "$starttime" ] && [ "$now_start" != "$starttime" ]; then
      log "监管记录里的 pid $pid 已被其它进程复用，原监管已不在；清理陈旧记录后继续"
      rm -f "$SUPERVISOR"
    elif [ "$boot" != "$(_boot_id)" ]; then
      log "监管记录来自上一次开机（boot_id 不同），原监管不可能仍在运行；清理陈旧记录后继续"
      rm -f "$SUPERVISOR"
    else
      log "向监管进程 pid $pid 发送停止信号（固定顺序：worker → NATS → report）"
      kill -TERM "$pid" 2>/dev/null || true
      if _wait_gone "$pid" "$starttime" "$boot"; then
        log "监管进程 pid $pid 已确认退出"
        stopped_any=1
      else
        log "错误：监管进程 pid $pid 在 ${TIMEOUT} 秒内未确认退出；本次停止未完成，请人工核对"
        failed=1
      fi
    fi
  else
    log "监管进程不在（pid ${pid:-未知}），清理陈旧监管记录"
    rm -f "$SUPERVISOR"
  fi
fi

# 第二段：确认全寿命锁已释放；仍被持有说明还有监管（可能刚被别的入口拉起）。
if ! _lock_free; then
  log "错误：$LOCK 仍被持有，说明还有一个监管在运行；本次停止未完成"
  failed=1
fi
exec 9>&- 2>/dev/null || true

# 第三段：按固定顺序确认/清理残留组件（只在能证明「同一进程」时终止）。
if [ -f "$COMPONENTS" ] && [ "$failed" -eq 0 ]; then
  current_boot="$(_boot_id)"
  for component in worker nats report; do
    cpid="$(_read_json_field "$COMPONENTS" "${component}_pid" || true)"
    cstart="$(_read_json_field "$COMPONENTS" "${component}_starttime" || true)"
    cboot="$(_read_json_field "$COMPONENTS" "${component}_boot_id" || true)"
    [ -n "$cpid" ] || continue
    if [ "$cboot" != "$current_boot" ]; then
      log "$component 的进程记录来自上一次开机，已不可能存活；跳过"
      continue
    fi
    if ! kill -0 "$cpid" 2>/dev/null; then
      continue
    fi
    now_start="$(_proc_starttime "$cpid" || true)"
    if [ -n "$now_start" ] && [ -n "$cstart" ] && [ "$now_start" != "$cstart" ]; then
      log "$component 记录的 pid $cpid 已被复用，原进程已退出；跳过"
      continue
    fi
    log "残留 $component（pid $cpid）仍在运行，按固定顺序终止"
    kill -TERM -- "-$cpid" 2>/dev/null || kill -TERM "$cpid" 2>/dev/null || true
    if _wait_gone "$cpid" "$cstart" "$cboot"; then
      log "残留 $component 已确认退出"
      stopped_any=1
    else
      log "错误：残留 $component（pid $cpid）在 ${TIMEOUT} 秒内未确认退出"
      failed=1
    fi
  done
  [ "$failed" -eq 0 ] && rm -f "$COMPONENTS"
fi

if [ "$failed" -ne 0 ]; then
  printf '停止未确认完成；未删除任何程序、配置或数据。请人工核对后重试。\n' >&2
  exit 1
fi

if [ "$stopped_any" -eq 1 ]; then
  printf '已停止：worker、NATS、report（均确认退出）。未删除任何程序、配置或数据。\n'
else
  printf '本来就没有运行：worker、NATS、report。未删除任何程序、配置或数据。\n'
fi
exit 0