#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「数织云 DFC · 总体架构图」SVG（数据驱动，改版只改下面的布局常量与文案）。

用法：
    python gen_architecture_svg.py            # 只生成 SVG
    python gen_architecture_svg.py --png      # 同时用本机 Chrome 截图生成 PNG
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-架构图.svg"
PNG_PATH = ROOT / "DFC-架构图.png"

# ---------------------------------------------------------------- 画布与栅格
W = 1720
H = 1280
BX, BW = 40.0, 1560.0          # 层带：左边界 / 宽度
GUT = 74.0                     # 层带左侧竖排层名区
CX = BX + GUT                  # 110+... = 114
CW = BW - GUT - 16             # 1470 内容宽度
GAP = 48.0                     # 层带间距

FONT = "'Microsoft YaHei','PingFang SC','Noto Sans SC','Segoe UI',sans-serif"

INK = "#0f172a"
INK2 = "#334155"
INK3 = "#64748b"
LINE = "#cbd5e1"
ARROW = "#9aa7b8"

# ---------------------------------------------------------------- 配色
P = {
    "access":  dict(accent="#2f56d9", tint="#eef3ff", border="#c7d6fb"),
    "api":     dict(accent="#0e8a6d", tint="#e9f7f2", border="#bfe3d6"),
    "svc":     dict(accent="#6d3bd1", tint="#f4efff", border="#d9cdf8"),
    "engine":  dict(accent="#b8620a", tint="#fff5e8", border="#f8ddb6"),
    "store":   dict(accent="#0b6f8a", tint="#eaf6fb", border="#bedcea"),
    "source":  dict(accent="#475569", tint="#f1f4f7", border="#d8dee6"),
    "xcut":    dict(accent="#0f766e", tint="#effaf9", border="#c3e6e2"),
}


# ---------------------------------------------------------------- SVG 原语
def esc(s: str) -> str:
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))


def tw(s: str, size: float) -> float:
    """粗略估宽：CJK 记 1em，ASCII 按字宽系数。"""
    w = 0.0
    for ch in s:
        o = ord(ch)
        if o > 0x2E7F:              # 中日韩文字与全角标点
            w += 1.0
        elif ch in " .,:;'!|()[]":
            w += 0.33
        elif ch.isupper() or ch.isdigit():
            w += 0.62
        else:
            w += 0.53
    return w * size


def tokens(s: str) -> list[str]:
    out, buf = [], ""
    for ch in s:
        if ch.isascii() and not ch.isspace():
            buf += ch
        else:
            if buf:
                out.append(buf)
                buf = ""
            out.append(" " if ch.isspace() else ch)
    if buf:
        out.append(buf)
    return out


def wrap(s: str, maxw: float, size: float) -> list[str]:
    """按估算宽度折行；ASCII 词不拆开。"""
    lines, cur = [], ""
    for t in tokens(s):
        cand = cur + t
        if tw(cand.strip(), size) <= maxw or not cur.strip():
            cur = cand
        else:
            lines.append(cur.strip())
            cur = "" if t == " " else t
    if cur.strip():
        lines.append(cur.strip())
    return lines or [""]


class Svg:
    def __init__(self) -> None:
        self.el: list[str] = []

    def add(self, s: str) -> None:
        self.el.append(s)

    def rect(self, x, y, w, h, fill="none", stroke="none", sw=1.0,
             rx=0.0, op=1.0, dash=None) -> None:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" '
                 f'rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}" '
                 f'opacity="{op}"{d}/>')

    def line(self, x1, y1, x2, y2, stroke, sw=1.5, dash=None) -> None:
        d = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" '
                 f'stroke="{stroke}" stroke-width="{sw}"{d}/>')

    def path(self, d, stroke, sw=1.6, fill="none", dash=None) -> None:
        dd = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<path d="{d}" fill="{fill}" stroke="{stroke}" '
                 f'stroke-width="{sw}"{dd}/>')

    def text(self, x, y, s, size=12, weight="400", fill=INK,
             anchor="start", op=1.0, ls=0.0) -> None:
        self.add(f'<text x="{x:.1f}" y="{y:.1f}" font-family="{FONT}" '
                 f'font-size="{size}" font-weight="{weight}" fill="{fill}" '
                 f'text-anchor="{anchor}" opacity="{op}" '
                 f'letter-spacing="{ls}">{esc(s)}</text>')

    def tri(self, x, y, direction, color, size=5.0) -> None:
        s = size
        if direction == "down":
            pts = [(x - 4.6, y - s * 1.7), (x + 4.6, y - s * 1.7), (x, y)]
        elif direction == "up":
            pts = [(x - 4.6, y + s * 1.7), (x + 4.6, y + s * 1.7), (x, y)]
        elif direction == "left":
            pts = [(x + s * 1.7, y - 4.6), (x + s * 1.7, y + 4.6), (x, y)]
        else:
            pts = [(x - s * 1.7, y - 4.6), (x - s * 1.7, y + 4.6), (x, y)]
        p = " ".join(f"{a:.1f},{b:.1f}" for a, b in pts)
        self.add(f'<polygon points="{p}" fill="{color}"/>')

    def render(self, height: float) -> str:
        head = (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{height:.0f}" '
            f'viewBox="0 0 {W} {height:.0f}" font-family="{FONT}">'
            f'<defs><filter id="sh" x="-20%" y="-20%" width="140%" height="140%">'
            f'<feDropShadow dx="0" dy="1.4" stdDeviation="2.2" flood-color="#0f172a" '
            f'flood-opacity="0.10"/></filter></defs>'
            f'<rect width="100%" height="100%" fill="#ffffff"/>'
        )
        return head + "".join(self.el) + "</svg>"


svg = Svg()


# ---------------------------------------------------------------- 组件
def vlabel(x, y, h, label, color) -> None:
    n = len(label)
    lh = 19.0
    y0 = y + h / 2 - (n - 1) * lh / 2 + 5.5
    for i, ch in enumerate(label):
        svg.text(x, y0 + i * lh, ch, 15, "700", color, "middle")


def band(y, h, label, key, fill=None) -> None:
    c = P[key]
    svg.rect(BX, y, BW, h, fill=fill or c["tint"], stroke=c["border"], sw=1.2, rx=16)
    svg.rect(BX + 17, y + 15, 3.6, h - 30, fill=c["accent"], rx=1.8)
    vlabel(BX + 45, y, h, label, c["accent"])


def card(x, y, w, h, title, desc, color, tsize=13.5, dsize=11.2, lh=16.4,
         shadow=True) -> None:
    f = ' filter="url(#sh)"' if shadow else ""
    svg.add(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" '
            f'rx="10" fill="#ffffff" stroke="#dce3ec" stroke-width="1"{f}/>')
    svg.rect(x + 12, y + 9, 3.2, h - 18, fill=color, rx=1.6)
    svg.text(x + 24, y + 24, title, tsize, "700", INK)
    ty = y + 24 + 19
    avail = w - 40
    for ln in desc:
        for seg in wrap(ln, avail, dsize):
            svg.text(x + 24, ty, seg, dsize, "400", INK2)
            ty += lh


def chip(x, y, w, h, text, color, fill="#ffffff", size=11.8) -> None:
    svg.rect(x, y, w, h, fill=fill, stroke=color, sw=1.0, rx=h / 2, op=1.0)
    svg.text(x + w / 2, y + h / 2 + size * 0.36, text, size, "600", color, "middle")


def varrow(x, y1, y2, label, both=True, dashed=False, color=ARROW) -> None:
    dash = "4 4" if dashed else None
    svg.line(x, y1, x, y2, color, 1.6, dash)
    svg.tri(x, y2, "down", color)
    if both:
        svg.tri(x, y1, "up", color)
    svg.text(x + 9, (y1 + y2) / 2 + 3.6, label, 10.5, "400", INK3)


def harrow(x1, x2, y, color=ARROW, both=False) -> None:
    svg.line(x1, y, x2, y, color, 1.8)
    svg.tri(x2, y, "right", color)
    if both:
        svg.tri(x1, y, "left", color)


# ---------------------------------------------------------------- 页头
svg.text(BX, 58, "数织云 DFC · 总体架构", 27, "700", INK)
svg.text(BX, 88, "Data Fabric Cloud — 低代码数据加工融合平台 · 前端 Vue 3 纯 JS / 服务 Python + Tornado / 存储 PostgreSQL + NATS",
         12.5, "400", INK3)

stack = ["Python 3.12", "Tornado 6.6", "PostgreSQL 17", "NATS JetStream", "DCG 2.3.0", "Vue 3（纯 JS）"]
sx = BX + BW
for s in reversed(stack):
    cw_ = tw(s, 11.2) + 26
    chip(sx - cw_, 40, cw_, 26, s, "#475569", "#f8fafc", 11.2)
    sx -= cw_ + 8

# ---------------------------------------------------------------- 接入层
y1 = 112.0
h1 = 104.0
band(y1, h1, "接入层", "access")

c1 = P["access"]["accent"]
card(CX, y1 + 16, 240, h1 - 32, "使用角色", ["业务分析人员", "数据工程师 · 数据管理员"], c1)
harrow(CX + 240 + 6, CX + 240 + 34, y1 + h1 / 2)

x2 = CX + 240 + 40
card(x2, y1 + 16, 520, h1 - 32, "Web 前端（Vue 3 单页应用）",
     ["Vue Router · Pinia · Element Plus · 自绘 SVG 画布",
      "13 个业务页面 · 编排画布（拖拽 DAG）"], c1)
harrow(x2 + 520 + 6, x2 + 520 + 34, y1 + h1 / 2)

x3 = x2 + 520 + 40
card(x3, y1 + 16, CW - (x3 - CX), h1 - 32, "功能模块",
     ["数据源管理 · 流程编排 · 融合建模 · 任务调度",
      "节点管理 · 运行监控 · 结果导出 · 元数据血缘 · 权限管理"], c1)

# ---------------------------------------------------------------- 接口层
y2 = y1 + h1 + GAP
h2 = 104.0
band(y2, h2, "接口层", "api")
c2 = P["api"]["accent"]
card(CX, y2 + 16, 640, h2 - 32, "Tornado HTTP 服务（多进程）",
     ["REST API  /api/v1   ·   WebSocket /api/v1/ws（首帧鉴权）",
      "静态资源托管 · 统一响应与异常处理 · 路由注册"], c2)
card(CX + 664, y2 + 16, 400, h2 - 32, "中间件与安全",
     ["服务端 session 校验 · 权限矩阵判定", "参数校验 · 审计留痕 · 登录尝试限速"], c2)
card(CX + 1088, y2 + 16, CW - 1088, h2 - 32, "服务治理",
     ["版本管理 · 健康检查", "调用指标 · 灰度开关"], c2)

# 层间箭头
varrow(560, y1 + h1 + 8, y2 - 8, "HTTPS / JSON 请求")
varrow(1180, y1 + h1 + 8, y2 - 8, "WebSocket 推送（500ms）")

# ---------------------------------------------------------------- 服务层
y3 = y2 + h2 + GAP
h3 = 210.0
band(y3, h3, "服务层", "svc")
c3 = P["svc"]["accent"]
svc = [
    ("元数据服务", ["数据源 / 表 / 字段登记 · 有界采样", "血缘采集 · 影响分析"]),
    ("流程编排服务", ["DAG 定义与校验 · 版本快照", "参数模板 · 画布草稿"]),
    ("模型与构建服务", ["七类算子 + 清洗链 · 参数校验", "DCG schema 生成 · 三指纹"]),
    ("融合建模服务", ["关联映射 · 清洗转换规则", "融合视图 · 规则版本"]),
    ("数据管道服务", ["Topic / 分区 · 保留期", "位点查询 · 扇出消费组"]),
    ("调度服务", ["Cron / 依赖 / 优先级", "逻辑单主（lease / epoch / fencing）"]),
    ("执行编排服务", ["实例状态机 · 日志采集", "失败重试 · 超时控制"]),
    ("节点管理服务", ["注册 · 心跳探活 · 上下线", "配额原子借出（派发在调度面）"]),
    ("权限与审计服务", ["内置 3 + 自定义角色 · 权限矩阵", "审计留痕 · 登录限速"]),
    ("快照同步服务", ["资源表登记 · refresh_cron 全量同步", "序列化快照入元数据库 · 按版本发布"]),
]
PER = 5
bws = (CW - (PER - 1) * 16) / PER
bw = (CW - 3 * 16) / 4
for i, (t, d) in enumerate(svc):
    r, c = divmod(i, PER)
    n_in_row = PER if r == 0 else len(svc) - PER
    off = (CW - (n_in_row * bws + (n_in_row - 1) * 16)) / 2
    card(CX + off + c * (bws + 16), y3 + 26 + r * 88, bws, 74, t, d, c3)

varrow(560, y2 + h2 + 8, y3 - 8, "业务调用 · 统一鉴权")
varrow(1180, y2 + h2 + 8, y3 - 8, "事件与状态回调")

# ---------------------------------------------------------------- 执行层
y4 = y3 + h3 + GAP
h4 = 190.0
band(y4, h4, "执行层", "engine")
c4 = P["engine"]["accent"]
ex = [
    ("源节点 · Source",
      ["抽取器：SQL / NoSQL / MQ / Object Storage / File",
      "切块行 / 字节 / 时长三条件先到先切 · 灰度换文件注入"]),
    ("变换节点 · Transform",
     ["DCG run(data, tables=prepared_tables) · 块内计算",
      "无 lookup：tables=None · stream 合并 / table 整表"]),
    ("汇节点 · Sink",
     ["SQL 显式 match_keys UPSERT · NoSQL 按主键 upsert",
      "MQ 按分区 key produce · 对象存储 put · 文件只读"]),
]
ex_gap = 52.0
ex_w = (CW - ex_gap * 2) / 3
xx = CX
for i, (t, d) in enumerate(ex):
    card(xx, y4 + 20, ex_w, 78, t, d, c4)
    if i < 2:
        harrow(xx + ex_w + 8, xx + ex_w + ex_gap - 8, y4 + 59)
    xx += ex_w + ex_gap

bus_y = y4 + 110
svg.rect(CX, bus_y, CW, 28, fill="#fdf2e2", stroke="#f0cf9c", sw=1.0, rx=8)
svg.text(CX + 16, bus_y + 18.5,
         "数据管道（NATS JetStream）：独立 broker 集群 · R1 单副本 · 实际位置须核验 · "
         "topic = dfc.<safe_run_id>.<safe_execution_id>.<safe_step_id> · 分派 (execution_id, step_id)",
         11.0, "500", "#8a5a12")

strip_y = y4 + 148
svg.rect(CX, strip_y, CW, 26, fill="#fffaf0", stroke="#f2e3c8", sw=1.0, rx=8)
svg.text(CX + 16, strip_y + 17.5,
         "微批循环：取一块 → DCG 变换 → 按行数 / 实际编码字节重切为 0..N 非空输出 → 全部输出 PubAck 后确认输入 · "
         "空结果不发数据消息、仍确认输入 · EOF 独立",
         11.0, "400", "#8a5a12")

varrow(560, y3 + h3 + 8, y4 - 8, "任务下发 · 调度指令")
varrow(1180, y3 + h3 + 8, y4 - 8, "心跳 · 状态回传")

# ---------------------------------------------------------------- 存储层
y5 = y4 + h4 + GAP
h5 = 104.0
band(y5, h5, "存储层", "store")
c5 = P["store"]["accent"]
st = [
    ("PostgreSQL 元数据库", ["单实例 · 故障时持久推进停止", "恢复后对账 · 不承诺端到端零丢失"]),
    ("模型包与消息存储", ["data/packages · NATS 保留期", "包必须随库一起备份"]),
    ("日志与审计归档", ["任务日志 · 审计日志", "轮转压缩"]),
    ("执行与节点状态", ["租约 · 心跳 · 块位点", "rev 序号供 WS watcher"]),
]
for i, (t, d) in enumerate(st):
    card(CX + i * (bw + 16), y5 + 16, bw, 72, t, d, c5)

varrow(560, y4 + h4 + 8, y5 - 8, "配置读取 · 结果写入")
varrow(1180, y4 + h4 + 8, y5 - 8, "实例状态 · 日志落库")

# ---------------------------------------------------------------- 数据源
y6 = y5 + h5 + GAP
h6 = 104.0
band(y6, h6, "数据源", "source")
c6 = P["source"]["accent"]
src = [
    ("SQL", ["首发 MySQL · PostgreSQL", "其他 SQL 连接器后续扩展"]),
    ("NoSQL", ["MongoDB · Redis", "分片键与游标决定切块"]),
    ("MQ", ["Kafka", "分区位点，无键区间"]),
    ("Object Storage", ["S3 · OSS · MinIO（后续）", "不属于首发连接器范围"]),
    ("File", ["只读 CSV · XLSX · JSONL · Parquet", "按格式冻结身份与恢复位置"]),
]
bw5 = (CW - 4 * 16) / 5
for i, (t, d) in enumerate(src):
    card(CX + i * (bw5 + 16), y6 + 16, bw5, 72, t, d, c6)

varrow(560, y5 + h5 + 8, y6 - 8, "元数据登记 · 样例抽取", dashed=True)
varrow(1180, y5 + h5 + 8, y6 - 8, "连接器读写", dashed=True)

# ---------------------------------------------------------------- 右侧直连通道
ch_x = BX + BW + 42
ym4 = y4 + h4 / 2
ym6 = y6 + h6 / 2
svg.path(f"M {BX + BW:.1f} {ym4:.1f} H {ch_x:.1f} V {ym6:.1f} H {BX + BW:.1f}",
         P["engine"]["accent"], 1.5, dash="5 4")
svg.tri(BX + BW + 8, ym6, "left", P["engine"]["accent"])

# 竖排说明（逐字直立，不做旋转，便于阅读）
ch_label = "连接器直连外部数据源"
lch, lh_ = len(ch_label), 14.0
ly = (ym4 + ym6) / 2 - (lch - 1) * lh_ / 2 + 4
for i, ch in enumerate(ch_label):
    svg.text(ch_x + 15, ly + i * lh_, ch, 11.0, "600", P["engine"]["accent"], "middle")

# ---------------------------------------------------------------- 横切能力
yx = y6 + h6 + 44
hx = 70.0
band(yx, hx, "横切面", "xcut", fill="#ffffff")
cx1 = P["xcut"]["accent"]
xc = [
    ("安全合规", "内置+自定义角色 · 凭据加密"),
    ("可观测", "日志 · 19 项指标 · 告警"),
    ("备份恢复", "独立副本 · 完整恢复链"),
    ("跨机测试", "五类场景 · 尚待实测"),
    ("实时推送", "WS · 500ms watcher"),
    ("部署运维", "应用层 HA · 依赖可用时接管"),
]
cw2 = (CW - 5 * 14) / 6
for i, (t, d) in enumerate(xc):
    x = CX + i * (cw2 + 14)
    svg.rect(x, yx + 12, cw2, 46, fill="#f4fbfa", stroke="#c9e8e4", sw=1.0, rx=8)
    svg.text(x + 12, yx + 31, t, 11.6, "700", "#0f5f5a")
    svg.text(x + 12, yx + 47, d, 10.0, "400", "#4b7f7b")

# ---------------------------------------------------------------- 页脚
fy = yx + hx + 26
notes = [
    "说明：虚线为对外部数据源的访问（由执行层连接器发起，服务层仅做元数据登记与样例抽取）。",
    "冻结 DCG 2.3.0；2.3.1 仅候选。其他版本见部署候选基线（待实测）；API 多活，sched / resource / node 多副本逻辑单主（lease / epoch / fencing）；当前单机 PostgreSQL，无底层数据 HA。", 
    "执行面横向扩展：计算落点与 broker 位置独立；完整驻留 stage · 全节点原子 reservation · placement_revision；分派 (execution_id, step_id)，每 step 独立进程；每入边独立消费与位点。",
    "跨机待测：应用 HA、分布式执行 / 材料分发、NATS 路由故障、独立故障域备份恢复、24h；HA 需共享 PG / NATS / 必要材料可用且容量充足。",
]
for i, t in enumerate(notes):
    svg.text(BX, fy + i * 17.5, t, 10.6, "400", "#7c8798" if i == 0 else "#9aa4b2")

H = fy + len(notes) * 17.5 + 14

SVG_PATH.write_text(svg.render(H), encoding="utf-8")
print(f"SVG  -> {SVG_PATH}  ({W}x{H:.0f})")

if "--png" in sys.argv:
    from playwright.sync_api import sync_playwright

    # 不要用 full_page=True 直接给 SVG 文档截图：SVG 没有普通文档流的滚动高度，
    # Chrome 计算全页尺寸时会卡住，实测必在 30s 超时（TimeoutError: Page.screenshot）。
    # 改为用已知宽高的 clip 定点截图，做法与 shot.py 一致。
    w_, h_ = int(W), int(H)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome")
        page = browser.new_page(viewport={"width": w_, "height": h_},
                                device_scale_factor=2)
        page.goto(SVG_PATH.as_uri())
        page.wait_for_timeout(400)
        page.screenshot(path=str(PNG_PATH),
                        clip={"x": 0, "y": 0, "width": w_, "height": h_},
                        animations="disabled", timeout=60000)
        browser.close()
    print(f"PNG  -> {PNG_PATH}  ({w_}x{h_} @2x)")