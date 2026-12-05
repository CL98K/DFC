#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「数织云 DFC · 融合建模图」SVG（横向流程图，风格与 DFC-架构图 一致）。

七类节点横向排成一条主干，资源节点作为旁路画在主干的上一行，
两种边（stream / table）分开标注，底部给扇出与汇聚两张小图。

用法：
    python gen_model_svg.py            # 只生成 SVG
    python gen_model_svg.py --png      # 同时用本机 Chrome 截图生成 PNG
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-融合建模图.svg"
PNG_PATH = ROOT / "DFC-融合建模图.png"

# ---------------------------------------------------------------- 画布与栅格
W = 1720
BX, BW = 40.0, 1560.0          # 内容带：左边界 / 宽度
GUT = 74.0                     # 左侧竖排标签区
CX = BX + GUT                  # 114
CW = BW - GUT - 16             # 1470

FONT = "'Microsoft YaHei','PingFang SC','Noto Sans SC','Segoe UI',sans-serif"

INK = "#0f172a"
INK2 = "#334155"
INK3 = "#64748b"
LINE = "#cbd5e1"
ARROW = "#9aa7b8"

# ---------------------------------------------------------------- 配色
P = {
    "start":    dict(accent="#6d3bd1", tint="#f4efff", border="#d9cdf8"),
    "input":    dict(accent="#2f56d9", tint="#eef3ff", border="#c7d6fb"),
    "resource": dict(accent="#b8620a", tint="#fff5e8", border="#f8ddb6"),
    "vtable":   dict(accent="#0b6f8a", tint="#eaf6fb", border="#bedcea"),
    "operator": dict(accent="#0e8a6d", tint="#e9f7f2", border="#bfe3d6"),
    "output":   dict(accent="#475569", tint="#f1f4f7", border="#d8dee6"),
    "end":      dict(accent="#0f766e", tint="#effaf9", border="#c3e6e2"),
}


# ---------------------------------------------------------------- SVG 原语
def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def tw(s: str, size: float) -> float:
    """粗略估宽：CJK 记 1em，ASCII 按字宽系数。"""
    w = 0.0
    for ch in s:
        o = ord(ch)
        if o > 0x2E7F:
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


def chip(x, y, w, h, text, color, fill="#ffffff", size=11.0) -> None:
    svg.rect(x, y, w, h, fill=fill, stroke=color, sw=1.0, rx=h / 2, op=1.0)
    svg.text(x + w / 2, y + h / 2 + size * 0.36, text, size, "600", color, "middle")


def arrow_h(x1, x2, y, color=ARROW, sw=1.8) -> None:
    svg.line(x1, y, x2, y, color, sw)
    svg.tri(x2, y, "right", color)


def arrow_v(x, y1, y2, color=ARROW, sw=1.8, dash=None) -> None:
    svg.line(x, y1, x, y2, color, sw, dash)
    svg.tri(x, y2, "down", color)


def node_card(x, y, w, h, type_, cn, key, badge, lines,
              dsize=10.0, lh=14.6, shell=None) -> None:
    """一个节点卡：左上 type、右上中文名、一行数量徽标、若干正文行。"""
    c = P[key]
    stroke = c["border"] if shell is None else shell
    svg.add(f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" '
            f'rx="10" fill="#ffffff" stroke="{stroke}" stroke-width="1.2" '
            f'filter="url(#sh)"/>')
    svg.rect(x + 7, y + 8, 3.2, h - 16, fill=c["accent"], rx=1.6)
    svg.text(x + 17, y + 21, type_, 12.2, "700", INK)
    svg.text(x + w - 11, y + 21, cn, 10.8, "600", c["accent"], "end")
    svg.line(x + 12, y + 29, x + w - 12, y + 29, "#eef2f7", 1.0)

    bwd = tw(badge, 9.6) + 16
    svg.rect(x + 12, y + 37, bwd, 17, fill=c["tint"], stroke=c["border"], sw=0.8, rx=8.5)
    svg.text(x + 20, y + 49, badge, 9.6, "600", c["accent"])

    ty = y + 70
    avail = w - 26
    for ln in lines:
        for seg in wrap(ln, avail, dsize):
            svg.text(x + 14, ty, seg, dsize, "400", INK2)
            ty += lh


# ---------------------------------------------------------------- 页头
svg.text(BX, 56, "数织云 DFC · 融合建模图", 27, "700", INK)
svg.text(BX, 84, "一张融合模型 = 七类节点 + 两种边：stream 块流走主干，table 装载边由资源节点连到虚拟表（画成虚线）；"
                 "扇出与汇聚只落在虚拟表上，回边不允许",
         12.5, "400", INK3)

# 图例
legend = [
    ("stream 边", "逐块流动 · 每个 (execution_id, 上游, 下游) 一个消费组 · 记位点", P["input"]["accent"]),
    ("table 边（虚线）", "自检期整表装载 · 无消费组 · 只连表不连流", P["resource"]["accent"]),
    ("旁路", "资源节点不产块流、不占 chunk_no", P["vtable"]["accent"]),
]
lx = BX
for tag, desc, color in legend:
    label = f"{tag}：{desc}"
    cw_ = tw(label, 10.6) + 26
    chip(lx, 98, cw_, 24, label, color, "#ffffff", 10.6)
    lx += cw_ + 12

# ---------------------------------------------------------------- 主干带
NODE_N = 7
GAPN = 56.0
NW = (CW - GAPN * (NODE_N - 1)) / NODE_N       # 162
H_TOP = 134.0
H_NODE = 140.0
yB = 140.0
y_top = yB + 24
y_node = y_top + H_TOP + 62
H_B = 24 + H_TOP + 62 + H_NODE + 24
band(yB, H_B, "融合建模", "input", fill="#fbfcfe")


def node_x(i: int) -> float:
    return CX + i * (NW + GAPN)


spine = [
    ("start", "开始", "start", "数量 1",
     ["入边 0", "出边 1 + 资源节点个数", "模型参数 · 入边角色声明"]),
    ("input", "输入节点", "input", "数量 1",
     ["入边 1 ｜ 出边 1", "只声明第一层结构", "samples[] 带测试数据", "不配数据源、表、SQL"]),
    ("vtable", "虚拟表 · 第 1 层", "vtable", "数量 ≥ 1",
     ["入边 1..N ｜ 出边 1..N", "fields 七属性 · origin", "本层结构只在这里定义", "改结构即新版本"]),
    ("operator", "算子", "operator", "数量 ≥ 1",
     ["入边 1 ｜ 出边 1", "八种算子（附录 C）", "只往已声明字段填值", "串联也不改结构"]),
    ("vtable", "虚拟表 · 第 N 层", "vtable", "数量 ≥ 1",
     ["入边 1..N ｜ 出边 1..N", "每层定义一次，不复制结构", "层数由业务决定"]),
    ("output", "输出节点", "output", "数量 ≥ 1",
     ["入边 1 ｜ 出边 1", "只声明出口字段结构", "复用末层虚拟表字段", "写回目标在 DAG 汇节点"]),
    ("end", "结束", "end", "数量 1",
     ["入边 1..N ｜ 出边 0", "不参与编译", "不入 schema_sha1"]),
]

for i, (t, cn, key, badge, lines) in enumerate(spine):
    node_card(node_x(i), y_node, NW, H_NODE, t, cn, key, badge, lines)

# 主干箭头与 stream 标签
mid_y = y_node + H_NODE / 2
for i in range(NODE_N - 1):
    x1 = node_x(i) + NW + 7
    x2 = node_x(i + 1) - 7
    arrow_h(x1, x2, mid_y, ARROW)
    svg.text((x1 + x2) / 2, mid_y - 8, "stream", 9.4, "600", P["input"]["accent"], "middle")

# 资源节点（旁路，画在主干上一行，正对第 1 层虚拟表）
r_w = 300.0
r_x = node_x(2) + NW / 2 - r_w / 2
node_card(r_x, y_top, r_w, H_TOP, "resource", "资源节点", "resource", "数量 ≥ 0",
          ["入边 1（来自 start）", "出边 1..N（只能连虚拟表）",
           "整表装载，不产块流、不占 chunk_no", "按 resource_version_id 取定版内容"])

# start → resource：从 start 顶边起，先竖直上行再右行，进资源节点左边
s_cx = node_x(0) + NW / 2
r_ly = y_top + H_TOP / 2
riser_y = r_ly
svg.path(f"M {s_cx:.1f} {y_node:.1f} V {riser_y:.1f} H {r_x - 8:.1f}", ARROW, 1.8, fill="none", dash="5 4")
svg.tri(r_x - 1, riser_y, "right", ARROW)
svg.text(s_cx + 11, riser_y - 7, "table 旁路（虚线，由 start 引出）", 10.0, "500", P["resource"]["accent"])

# resource → 第 1 层虚拟表：竖直进顶边
v1_cx = node_x(2) + NW / 2
arrow_v(v1_cx, y_top + H_TOP + 2, y_node - 2, P["resource"]["accent"], 1.8, "5 4")
svg.text(v1_cx + 9, y_top + H_TOP + 30, "table 边（虚线）", 10.0, "600", P["resource"]["accent"])

# ---------------------------------------------------------------- 扇出 / 汇聚
yP = yB + H_B + 44
H_P = 200.0
band(yP, H_P, "形状", "vtable", fill="#fbfcfe")
p_top = yP + 24
p_h = H_P - 48

svg.rect(CX, p_top, 700, p_h, fill="#ffffff", stroke="#e6ebf2", sw=1.0, rx=12)
svg.rect(CX + 748, p_top, CW - 748, p_h, fill="#ffffff", stroke="#e6ebf2", sw=1.0, rx=12)

# 左：扇出
svg.text(CX + 18, p_top + 28, "扇出：一张虚拟表出边 1..N", 12.4, "700", INK)
svg.text(CX + 18, p_top + 48, "落到执行面是广播，多个消费组各记位点，不复制数据", 10.4, "400", INK3)
fx, fy = CX + 24, p_top + 66
svg.rect(fx, fy + 20, 112, 34, fill=P["vtable"]["tint"], stroke=P["vtable"]["border"],
         sw=1.0, rx=8)
svg.text(fx + 56, fy + 42, "vtable", 11.0, "700", P["vtable"]["accent"], "middle")
bus_x = fx + 190
fan_rows = [fy + 37 - 26 - 13 + k * 26 for k in range(3)]   # 三行上边，中线分别为 fy+11/37/63
fan_cy = [y + 13 for y in fan_rows]
svg.line(fx + 112, fy + 37, bus_x, fy + 37, ARROW, 1.6)
svg.line(bus_x, fan_cy[0], bus_x, fan_cy[-1], ARROW, 1.6)
for k, name in enumerate(["链 A", "链 B", "链 C"]):
    arrow_h(bus_x, bus_x + 40, fan_cy[k], ARROW, 1.6)
    svg.rect(bus_x + 44, fan_rows[k], 96, 26, fill="#f8fafc", stroke="#dce3ec", sw=1.0, rx=7)
    svg.text(bus_x + 92, fan_rows[k] + 18, name, 10.6, "600", INK2, "middle")

# 右：汇聚
rx0 = CX + 748
svg.text(rx0 + 18, p_top + 28, "汇聚：一张虚拟表入边 1..N", 12.4, "700", INK)
svg.text(rx0 + 18, p_top + 48, "在虚拟表上按字段名对齐、顺序无关地拼接；两条 stream 按块 join 不做",
         10.4, "400", INK3)
jx, jy = rx0 + 24, p_top + 66
bus2 = jx + 112
for k, name in enumerate(["链 A", "链 B", "链 C"]):
    by = jy + 4 + k * 26
    svg.rect(jx, by, 96, 26, fill="#f8fafc", stroke="#dce3ec", sw=1.0, rx=7)
    svg.text(jx + 48, by + 18, name, 10.6, "600", INK2, "middle")
    arrow_h(jx + 96, bus2, by + 13, ARROW, 1.6)
svg.line(bus2, jy + 17, bus2, jy + 69, ARROW, 1.6)
svg.rect(bus2 + 6, jy + 26, 128, 34, fill=P["vtable"]["tint"], stroke=P["vtable"]["border"],
         sw=1.0, rx=8)
svg.text(bus2 + 70, jy + 48, "vtable", 11.0, "700", P["vtable"]["accent"], "middle")
arrow_h(bus2 + 134, bus2 + 222, jy + 43, ARROW, 1.6)
svg.text(bus2 + 140, jy + 33, "后续", 10.0, "500", INK3)

# ---------------------------------------------------------------- 页脚
fy2 = yP + H_P + 26
notes = [
    "图注：实线为 stream 块流边（逐块、有消费组位点、可多路 union），橙色虚线为 table 装载边（资源节点连到虚拟表，自检期一次装载、无消费组）。",
    "资源节点是全图唯一不产生块流的路径：它由开始节点引出，读的是元数据库里按 resource_version_id 定版的序列化内容，不读客户源库；把它的出边接到算子链中间会被编译期直接拒绝。",
    "读配置与写配置不在本图：融合模型的输入/输出节点只声明结构，读哪个库、写回哪张表在 DAG 的源节点与汇节点上（第 5 章 §5.3）。",
    "本图只画拓扑，不代表无限容量：虚拟表层数由业务决定；编译期校验拓扑、结构、类型、算子及资源合同，执行期仍受完整驻留预算约束。",
]
for i, t in enumerate(notes):
    svg.text(BX, fy2 + i * 17.5, t, 10.6, "400", "#7c8798" if i == 0 else "#9aa4b2")

H = fy2 + len(notes) * 17.5 + 14

SVG_PATH.write_text(svg.render(H), encoding="utf-8")
print(f"SVG  -> {SVG_PATH}  ({W}x{H:.0f})")

if "--png" in sys.argv:
    from playwright.sync_api import sync_playwright

    # 不要用 full_page=True 直接给 SVG 文档截图：SVG 没有普通文档流的滚动高度，
    # Chrome 计算全页尺寸时会卡住，实测必在 30s 超时（TimeoutError: Page.screenshot）。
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
