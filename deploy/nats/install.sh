#!/usr/bin/env bash
# DFC NATS Server 安装脚本（Linux amd64 / arm64 离线安装）
#
# 做什么：从本仓库 deploy/nats/dist/ 取对应架构的 tar.gz → sha256 校验 → 装二进制、配置、systemd 单元。
# 不做什么：不联网、不启动服务、不改系统环境变量、不建 dfc 用户（缺用户直接报错退出）。
#           启用服务由你手动 `systemctl enable --now dfc-nats`（见 deploy/nats/README.md）。
#
# 用法：
#   sudo deploy/nats/install.sh                 # 真装
#   sudo deploy/nats/install.sh --dry-run       # 只打印将要做什么（仍会做只读校验：文件存在 + sha256）
#   sudo deploy/nats/install.sh --prefix /opt --no-systemd
#
# 选项：
#   --prefix DIR        二进制安装根，默认 /usr/local（二进制落到 DIR/bin/nats-server）
#   --conf-dir DIR      配置目录，默认 /etc/dfc（配置落到 DIR/nats.conf）
#   --data-dir DIR      JetStream 数据目录，默认 /var/lib/dfc/nats
#   --systemd-dir DIR   systemd 单元目录，默认 /etc/systemd/system
#   --service-user USER 运行 nats-server 的账号，默认 dfc（必须已存在；只用非 root 专用账号）
#   --no-systemd        不装 systemd 单元（容器/无 systemd 环境用）
#   --force             配置或单元已存在时覆盖（默认保留既有文件，只提示）
#   --allow-unprivileged 跳过 root 检查且不改属主。**仅供把 --prefix 指到当前用户可写目录做安装演练**，
#                       默认路径（/usr/local、/etc/dfc、/var/lib/dfc）必须用 root。
#   --dry-run           只打印计划，不做任何写入
#   -h | --help         帮助
#
# 幂等：重复执行安全。二进制每次覆盖（同一版本无副作用）；已存在的 nats.conf / 单元默认保留。
# 注意：nats.conf 里的 server_name 每台必须唯一（集群要求），所以默认不覆盖已有配置。

set -euo pipefail

VERSION="2.12.14"
SVC_USER="dfc"
BIN_NAME="nats-server"

PREFIX="/usr/local"
CONF_DIR="/etc/dfc"
DATA_DIR="/var/lib/dfc/nats"
SYSTEMD_DIR="/etc/systemd/system"
DO_SYSTEMD=1
FORCE=0
DRY_RUN=0
UNPRIV=0

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIST_DIR="$SCRIPT_DIR/dist"
SUMS_FILE="$SCRIPT_DIR/SHA256SUMS"
CONF_SRC="$SCRIPT_DIR/conf/nats-linux.conf"
UNIT_SRC="$SCRIPT_DIR/systemd/dfc-nats.service"

log()  { printf '%s\n' "$*"; }
step() { printf '\n==> %s\n' "$*"; }
die()  { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

usage() { sed -n '2,25p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0; }

while [ $# -gt 0 ]; do
  case "$1" in
    --prefix)       PREFIX="${2:?--prefix 需要目录参数}"; shift 2 ;;
    --conf-dir)     CONF_DIR="${2:?--conf-dir 需要目录参数}"; shift 2 ;;
    --data-dir)     DATA_DIR="${2:?--data-dir 需要目录参数}"; shift 2 ;;
    --systemd-dir)  SYSTEMD_DIR="${2:?--systemd-dir 需要目录参数}"; shift 2 ;;
    --service-user) SVC_USER="${2:?--service-user 需要账号名}"; shift 2 ;;
    --no-systemd)   DO_SYSTEMD=0; shift ;;
    --force)        FORCE=1; shift ;;
    --allow-unprivileged) UNPRIV=1; shift ;;
    --dry-run)      DRY_RUN=1; shift ;;
    -h|--help)      usage ;;
    *)              die "未知参数：$1（用 --help 查看用法）" ;;
  esac
done

BIN_DEST="$PREFIX/bin/$BIN_NAME"
CONF_DEST="$CONF_DIR/nats.conf"
UNIT_DEST="$SYSTEMD_DIR/dfc-nats.service"

# ---------- 1. 架构判定 ----------
step "1/6 架构判定"
[ -n "${UNAME_M:-}" ] || UNAME_M="$(uname -m)"
case "$UNAME_M" in
  x86_64|amd64)   ARCH="amd64" ;;
  aarch64|arm64)  ARCH="arm64" ;;
  *) die "不支持的架构：$UNAME_M（本仓库只提供 linux/amd64 与 linux/arm64 制品）" ;;
esac
log "uname -m = $UNAME_M → 目标架构 linux/$ARCH"

ASSET="nats-server-v${VERSION}-linux-${ARCH}.tar.gz"
ASSET_PATH="$DIST_DIR/$ASSET"

# ---------- 2. 制品与校验和 ----------
step "2/6 制品与 sha256 校验"
[ -f "$ASSET_PATH" ] || die "制品不存在：$ASSET_PATH（本脚本不联网，需先把制品放进 deploy/nats/dist/）"
command -v sha256sum >/dev/null 2>&1 || die "缺少 sha256sum 命令（coreutils），无法校验制品"
log "制品：$ASSET_PATH（$(wc -c <"$ASSET_PATH") 字节）"

EXPECT_SHA="$(awk -v f="$ASSET" '$2 == f { print $1; exit }' "$SUMS_FILE" 2>/dev/null || true)"
if [ -n "$EXPECT_SHA" ]; then
  log "SHA256SUMS 中记录：$EXPECT_SHA"
  ACTUAL_SHA="$(sha256sum "$ASSET_PATH" | awk '{ print $1 }')"
  log "本地实测：        $ACTUAL_SHA"
  [ "$ACTUAL_SHA" = "$EXPECT_SHA" ] || die "sha256 不匹配，制品损坏或被篡改：$ASSET_PATH"
  log "校验结果：OK"
else
  log "警告：$SUMS_FILE 未找到该制品的条目，无法比对校验和（继续安装，但请自行确认来源）"
fi

if [ "$DO_SYSTEMD" -eq 1 ]; then
  [ -f "$UNIT_SRC" ] || die "systemd 单元模板不存在：$UNIT_SRC"
fi
[ -f "$CONF_SRC" ] || die "配置模板不存在：$CONF_SRC"

# ---------- 3. 账号与权限前置 ----------
step "3/6 前置检查（账号 / 权限 / 已有文件）"
if id -u "$SVC_USER" >/dev/null 2>&1; then
  log "服务账号 $SVC_USER 已存在（uid=$(id -u "$SVC_USER")）"
else
  die "系统没有 $SVC_USER 用户。请先建专用非 root 用户，例如：
    sudo useradd --system --no-create-home --shell /usr/sbin/nologin $SVC_USER
  （设计文档 §4 要求 Linux 用专用非 root 用户；本脚本不代建账号）"
fi

if [ "$DRY_RUN" -eq 0 ] && [ "$UNPRIV" -eq 0 ] && [ "$(id -u)" -ne 0 ]; then
  die "需要 root（要写 $BIN_DEST / $CONF_DEST / $DATA_DIR / $UNIT_DEST）。加 sudo，或加 --dry-run 只看计划"
fi

# 只有 root 才能 chown/-o 指定属主；非 root 演练时只改权限不改属主
if [ "$(id -u)" -eq 0 ]; then
  OWN_BIN=(-o root -g root); OWN_DATA=(-o "$SVC_USER" -g "$SVC_USER"); OWN_CONF=(-o "$SVC_USER" -g "$SVC_USER")
  OWN_NOTE="$SVC_USER:$SVC_USER"
else
  OWN_BIN=(); OWN_DATA=(); OWN_CONF=()
  OWN_NOTE="当前用户（非 root 演练，未设属主）"
  log "注意：非 root 运行，跳过属主设置（仅本次演练；正式安装请用 root，否则属主不对）"
fi

CONF_EXISTS=0; [ -f "$CONF_DEST" ] && CONF_EXISTS=1
UNIT_EXISTS=0; [ -f "$UNIT_DEST" ] && UNIT_EXISTS=1
log "已有配置 $CONF_DEST：$([ "$CONF_EXISTS" -eq 1 ] && echo 是 || echo 否)"
[ "$DO_SYSTEMD" -eq 1 ] && log "已有单元 $UNIT_DEST：$([ "$UNIT_EXISTS" -eq 1 ] && echo 是 || echo 否)"

if [ "$DRY_RUN" -eq 1 ]; then
  step "4/6 [dry-run] 将执行的动作（未写入任何文件）"
  log "解压 $ASSET 并安装 $BIN_NAME $VERSION → $BIN_DEST（0755 $OWN_NOTE）"
  log "创建数据目录 $DATA_DIR（0700 $OWN_NOTE）"
  if [ "$CONF_EXISTS" -eq 1 ] && [ "$FORCE" -eq 0 ]; then
    log "配置 $CONF_DEST 已存在 → 保留（加 --force 覆盖）"
  else
    log "安装配置 → $CONF_DEST（0600 $OWN_NOTE）"
  fi
  if [ "$DO_SYSTEMD" -eq 1 ]; then
    if [ "$UNIT_EXISTS" -eq 1 ] && [ "$FORCE" -eq 0 ]; then
      log "单元 $UNIT_DEST 已存在 → 保留（加 --force 覆盖）"
    else
      log "安装 systemd 单元 → $UNIT_DEST（0644 root:root）"
    fi
    log "[人工] systemctl daemon-reload && systemctl enable --now dfc-nats"
  else
    log "跳过 systemd 单元（--no-systemd）"
  fi
  log ""
  log "dry-run 结束：只做了架构判定与 sha256 校验，未写任何文件。"
  exit 0
fi

# ---------- 4. 解压并装二进制 ----------
step "4/6 安装二进制 → $BIN_DEST"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
tar -xzf "$ASSET_PATH" -C "$TMP_DIR"
EXTRACTED="$(find "$TMP_DIR" -type f -name "$BIN_NAME" -print -quit)"
[ -n "$EXTRACTED" ] || die "解压后找不到 $BIN_NAME（$ASSET 结构异常）"
install -d -m 0755 "$PREFIX/bin"
install -m 0755 ${OWN_BIN[@]+"${OWN_BIN[@]}"} "$EXTRACTED" "$BIN_DEST"
log "已安装：$BIN_DEST（$(wc -c <"$BIN_DEST") 字节）"
VER_OUT="$("$BIN_DEST" --version 2>&1)"
log "自检 $BIN_DEST --version → $VER_OUT"
case "$VER_OUT" in
  *"v$VERSION"*) : ;;
  *) die "自检失败：期望 v$VERSION，实际输出「$VER_OUT」" ;;
esac

# ---------- 5. 数据目录 + 配置 ----------
step "5/6 数据目录与配置"
install -d -m 0700 ${OWN_DATA[@]+"${OWN_DATA[@]}"} "$DATA_DIR"
log "数据目录：$DATA_DIR（0700 $OWN_NOTE）"

install -d -m 0755 "$CONF_DIR"
if [ "$CONF_EXISTS" -eq 1 ] && [ "$FORCE" -eq 0 ]; then
  log "保留已有配置：$CONF_DEST（server_name 每台唯一，脚本不覆盖；确需重置加 --force）"
else
  install -m 0600 ${OWN_CONF[@]+"${OWN_CONF[@]}"} "$CONF_SRC" "$CONF_DEST"
  log "已安装配置：$CONF_DEST（0600 $OWN_NOTE）"
  log "请按机器情况改 server_name / store_dir；集群见 deploy/nats/README.md §3"
fi
"$BIN_DEST" -t -c "$CONF_DEST" && log "配置语法自检：通过"

# ---------- 6. systemd 单元 ----------
step "6/6 systemd 单元"
if [ "$DO_SYSTEMD" -eq 0 ]; then
  log "跳过（--no-systemd）。手动前台启动：$BIN_DEST -c $CONF_DEST"
else
  install -d -m 0755 "$SYSTEMD_DIR"
  if [ "$UNIT_EXISTS" -eq 1 ] && [ "$FORCE" -eq 0 ]; then
    log "保留已有单元：$UNIT_DEST（加 --force 用仓库模板覆盖）"
  else
    # 模板里 User=/Group= 固定写 dfc；用了 --service-user 时替换，避免"配置归 A、进程跑 B"
    if [ "$SVC_USER" = "dfc" ]; then
      install -m 0644 ${OWN_BIN[@]+"${OWN_BIN[@]}"} "$UNIT_SRC" "$UNIT_DEST"
    else
      sed -e "s/^User=dfc$/User=$SVC_USER/" -e "s/^Group=dfc$/Group=$SVC_USER/" \
        "$UNIT_SRC" > "$UNIT_DEST.tmp"
      install -m 0644 ${OWN_BIN[@]+"${OWN_BIN[@]}"} "$UNIT_DEST.tmp" "$UNIT_DEST"
      rm -f "$UNIT_DEST.tmp"
    fi
    log "已安装单元：$UNIT_DEST（User=$SVC_USER）"
  fi
  if command -v systemctl >/dev/null 2>&1; then
    log "下一步（本脚本不代做）：
    sudo systemctl daemon-reload
    sudo systemctl enable --now dfc-nats
    systemctl status dfc-nats --no-pager
    curl -s http://127.0.0.1:8222/varz | head"
  else
    log "本机没有 systemctl（容器环境？）：手动前台启动 $BIN_DEST -c $CONF_DEST"
  fi
fi

step "完成"
log "版本：$VERSION  架构：linux/$ARCH"
log "二进制：$BIN_DEST"
log "配置：  $CONF_DEST"
log "数据：  $DATA_DIR"
log "客户端侧还需设置（api/worker 进程环境）：DFC_BUS=nats、DFC_NATS_URL=nats://<主机>:4222"
# 本脚本装的是未启用 authorization/TLS 的开发模板；一旦按 secure 模板开了鉴权或 TLS，
# 客户端还必须给齐凭据，否则连接阶段直接 ConfigError（不会静默退回匿名）。
log "若 broker 启用 authorization 或 TLS，客户端另设五键（见 deploy/.env.example「消息总线」段）："
log "  DFC_NATS_USER + DFC_NATS_PASSWORD（必须成对）或 DFC_NATS_TOKEN（与账号口令互斥）"
log "  DFC_NATS_TLS_CA=服务端 CA 证书文件路径（不设 = 系统信任库）"
log "  DFC_NATS_TLS_VERIFY=1（默认；0 只放宽校验，仍走 TLS 握手，不降级明文）"
# 登记边界：部署侧只登记了「客户端怎么连」，安全侧仍有未验项。
log "边界：五键已由现有配置与 tracker 确认，不代表 routes、轮换、8222 访问控制已验；详见 deploy/nats/README.md"
