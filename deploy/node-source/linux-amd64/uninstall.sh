#!/usr/bin/env bash
# DFC 节点源码包固定生命周期入口：uninstall（Linux）。
#
# 职责（docs/design/部署与运维.md §2.2 第 3 条、数织云DFC架构设计.md §7.3.1）：
#   - **只按首次安装登记的归属清单**删除程序与服务定义；
#   - 不递归删除整个安装目录，不触碰 conf/ 与 data/（含 NATS store），
#     也不碰任何未登记的文件；
#   - 必须先确认组件已停止（stop.sh 的判据），确认不了就不删；
#   - 本入口不接收自定义命令、不接收任意待删路径。
#
# 归属清单来自 install 写入的 `<root>/ownership.json`：
#   removable_programs   例如 ["bin/nats-server", "bin/dfc_worker.py", ...]
#   service_definitions  例如 ["services/dfc-nats.service", ...]
#   protected_contents   预期 ["conf", "data"]，本入口始终保留
#
# 用法：
#   ./uninstall.sh [--install-dir DIR] [--dry-run]
#
# 退出码：0 已清理（或本来就没有安装记录）；1 拒绝执行或清理未完成；2 参数错误。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT=""
DRY_RUN=0
PYTHON="${DFC_PYTHON:-python3}"

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

while [ "$#" -gt 0 ]; do
  case "$1" in
    -h|--help) sed -n '2,24p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --install-dir|--root)
      [ "$#" -ge 2 ] || { printf 'ERROR: %s 需要一个目录参数\n' "$1" >&2; exit 2; }
      ROOT="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) printf 'ERROR: 不认识的参数：%s（本入口只接受 --install-dir/--root/--dry-run）\n' "$1" >&2; exit 2 ;;
  esac
done

ROOT="${ROOT:-${DFC_NODE_ROOT:-/opt/dfc/node}}"
case "$ROOT" in
  /*) ;;
  *) die "安装目录必须是绝对路径：$ROOT" ;;
esac

RUN_DIR="$ROOT/run"
OWNERSHIP="$ROOT/ownership.json"
LOCK="$RUN_DIR/node.lock"

[ -d "$ROOT" ] || { printf '%s 不存在；本机没有可卸载的安装。\n' "$ROOT"; exit 0; }

# 第一步：确认没有任何监管/组件在跑；确认不了就拒绝删除（不猜、不强删）。
# lock_opened 记录互斥是否拿到：拿到就一直持有到所有删除完成之后才释放（审计 D03）。
lock_opened=0
if [ -f "$LOCK" ]; then
  exec 9>>"$LOCK"
  lock_opened=1
  if ! flock -n 9; then
    die "仍有监管进程持有 $LOCK；请先执行 stop.sh 并确认退出后再卸载"
  fi
fi
if [ -f "$RUN_DIR/supervisor.json" ]; then
  sup_pid="$("$PYTHON" - "$RUN_DIR/supervisor.json" <<'PY' 2>/dev/null || true
import json, sys
try:
    print(json.load(open(sys.argv[1], encoding="utf-8")).get("pid", ""))
except Exception:
    pass
PY
)"
  if [ -n "$sup_pid" ] && kill -0 "$sup_pid" 2>/dev/null; then
    die "监管进程 pid $sup_pid 仍在运行；请先执行 stop.sh 并确认退出后再卸载"
  fi
fi

if [ ! -f "$OWNERSHIP" ]; then
  printf '%s 没有安装记录（ownership.json）；本机看起来未按源码包安装，不做任何删除。\n' "$ROOT" >&2
  exit 0
fi

# 第二步：读出归属清单，逐项校验「必须是安装目录内的相对单文件路径」。
manifest="$("$PYTHON" - "$OWNERSHIP" "$ROOT" <<'PY'
import json, os, sys

ownership_path, root = sys.argv[1], sys.argv[2]
try:
    record = json.load(open(ownership_path, encoding="utf-8"))
except Exception as exc:
    print("ERROR: 安装记录 %s 不是有效 JSON（%s）；本入口不做猜测" % (ownership_path, exc), file=sys.stderr)
    sys.exit(3)

recorded_root = record.get("install_dir")
if recorded_root and os.path.normcase(os.path.abspath(recorded_root)) != os.path.normcase(os.path.abspath(root)):
    print("ERROR: 安装记录指向另一个目录（%s），与本次 %s 不一致；请先确认节点实际安装目录" % (recorded_root, root), file=sys.stderr)
    sys.exit(3)

items = []
for key in ("service_definitions", "removable_programs"):
    for rel in record.get(key) or []:
        items.append(rel)

for rel in items:
    if not isinstance(rel, str) or not rel:
        print("ERROR: 安装记录里有非法路径 %r；停止处理以免误删" % (rel,), file=sys.stderr)
        sys.exit(3)
    normalized = rel.replace("\\", "/")
    if normalized.startswith("/") or ".." in normalized.split("/"):
        print("ERROR: 安装记录里的路径 %r 不在安装目录内；停止处理以免误删" % (rel,), file=sys.stderr)
        sys.exit(3)
print("\n".join(items))
PY
)" || die "解析安装记录失败；未删除任何文件"

deleted=0
kept_data=0

if [ -n "$manifest" ]; then
  while IFS= read -r rel; do
    [ -n "$rel" ] || continue
    target="$ROOT/$rel"
    # 父路径里任何一级都不能是符号链接：登记项 `bin -> /usr/local/bin` 这种写法会让
    # rm 顺着链接作用到安装目录之外的文件上（审计 D03）。父目录还不存在时无需校验。
    parent_rel="$(dirname -- "$rel")"
    if [ "$parent_rel" != "." ]; then
      probe="$ROOT"
      IFS='/' read -r -a parent_parts <<< "${parent_rel//\\//}"
      if [ "${#parent_parts[@]}" -gt 0 ]; then
        for part in "${parent_parts[@]}"; do
          [ -n "$part" ] || continue
          probe="$probe/$part"
          if [ -L "$probe" ]; then
            printf 'ERROR: 安装记录里的 %s 有一级父路径是符号链接（%s）；符号链接会把删除作用到安装目录之外，本入口拒绝执行\n' "$rel" "$probe" >&2
            exit 1
          fi
          [ -d "$probe" ] || break
        done
      fi
    fi
    if [ -L "$target" ]; then
      # 符号链接只删链接本身，绝不跟随。
      if [ "$DRY_RUN" -eq 1 ]; then
        log "[dry-run] 将删除符号链接 $rel"
      else
        rm -f -- "$target"
        log "已删除符号链接 $rel"
      fi
      deleted=$((deleted + 1))
      continue
    fi
    if [ -d "$target" ]; then
      printf 'ERROR: 安装记录里的 %s 是一个目录；本入口不做递归删除，请人工确认后处理\n' "$rel" >&2
      exit 1
    fi
    if [ ! -e "$target" ]; then
      log "已不存在，跳过：$rel"
      continue
    fi
    if [ "$DRY_RUN" -eq 1 ]; then
      log "[dry-run] 将删除 $rel"
    else
      rm -f -- "$target"
      log "已删除 $rel"
    fi
    deleted=$((deleted + 1))
  done <<< "$manifest"
fi

# 第三步：删除归属记录本身；conf/ 与 data/ 一律保留。
if [ "$DRY_RUN" -eq 1 ]; then
  log "[dry-run] 将删除 ownership.json（保留 conf、data）"
  printf '预演完成：将删除 %d 个已登记项，保留 conf 与 data。\n' "$deleted"
  exit 0
fi

rm -f -- "$OWNERSHIP"
log "已删除归属记录 ownership.json"

for protected in conf data; do
  if [ -d "$ROOT/$protected" ]; then
    kept_data=1
  fi
done

# 到这里所有登记项都已处理完，才释放互斥：提前释放会让 start.sh 在删除过程中
# 把组件重新拉起来，留下删一半的安装（审计 D03）。
if [ "$lock_opened" -eq 1 ]; then
  exec 9>&-
fi

printf '已卸载 %s（保留数据模式）\n' "$ROOT"
printf '已删除已登记的程序与服务定义：%d 个\n' "$deleted"
if [ "$kept_data" -eq 1 ]; then
  printf '已保留（未删除、未递归清理）：conf、data（含 NATS store 与恢复数据）\n'
else
  printf '未发现 conf/ 或 data/；未做任何递归清理\n'
fi
exit 0