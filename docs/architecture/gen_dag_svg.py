#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「数织云 DFC · DAG 编排图」SVG。

讲编排图本身长什么样：一个源节点引出两条 `stream` 分支（任一可用入边的首个 DATA/EOF 就绪提示可启动），在汇合节点按可用输入处理，再进汇节点。
图与图注都不另外定义「并行」。图上四种线各画一种：stream 实线（块流）、union 双线
（同一节点有多条 stream 入边）、trigger 紫色（开始通知）、table 青色虚线（节点上的
一条声明，不产块、不进 edges[]）。第二带用六张小卡说明这四种线在 DAG 上怎么用；
table 画成虚线表示「谁等谁」，主图下方与「整表装载」带各画/讲一处。

用法：python gen_dag_svg.py [--png]
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-DAG编排图.svg"
PNG_PATH = ROOT / "DFC-DAG编排图.png"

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


def chip(x, y, w, h, text, color, fill="#ffffff", size=11.0, dx=0.0) -> None:
    svg.rect(x, y, w, h, fill=fill, stroke=color, sw=1.0, rx=h / 2, op=1.0)
    svg.text(x + w / 2 + dx, y + h / 2 + size * 0.36, text, size, "600", color, "middle")


def arrow_h(x1, x2, y, color=ARROW, sw=1.8) -> None:
    svg.line(x1, y, x2, y, color, sw)
    svg.tri(x2, y, "right", color)


def arrow_v(x, y1, y2, color=ARROW, sw=1.8) -> None:
    svg.line(x, y1, x, y2, color, sw)
    svg.tri(x, y2, "down", color)


def dline(x1, y1, x2, y2, color=ARROW, sw=1.3, gap=3.4) -> None:
    """union 的画法：沿 a→b 画两条平行细线（箭头另外画）。"""
    if abs(y2 - y1) < 1e-6:                     # 水平段
        for k in (-1, 1):
            svg.line(x1, y1 + k * gap / 2, x2, y2 + k * gap / 2, color, sw)
    else:                                       # 竖直段
        for k in (-1, 1):
            svg.line(x1 + k * gap / 2, y1, x2 + k * gap / 2, y2, color, sw)


def node_card(x, y, w, h, type_, cn, key, badge, lines,
              dsize=10.0, lh=14.6, shell=None) -> None:
    """一个节点卡：左上 type、右上中文名、一行徽标、若干正文行。"""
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
svg.text(BX, 54, "数织云 DFC · DAG 编排图", 27, "700", INK)
svg.text(BX, 82, "四种线各管一件事：stream 实线逐块往下走（每条边一个位点），union 双线是多条 stream 收进同一节点，trigger 紫色只发开始通知，table 虚线是节点上的一条声明。",
         12.5, "400", INK3)
svg.text(BX, 102, "本例两条分支任一入边的首个 DATA/EOF 持久就绪提示可启动下游；union 各边独立组与位点，全部输入完成后收尾；table 见「整表装载」带。",
         12.5, "400", INK3)

# 图例
legend = [
    ("stream", "DATA/EOF 提示推进、各边独立组与位点", P["input"]["accent"]),
    ("union", "同一节点多条 stream 入边，画成双线", P["input"]["accent"]),
    ("trigger", "起点连到每个源节点，不传数据", P["start"]["accent"]),
    ("table", "物化就绪后装载并 prepare 索引", P["vtable"]["accent"]),
]
lx = BX
for tag, desc, color in legend:
    label = f"{tag}：{desc}"
    cw_ = tw(label, 10.6) + 40
    chip(lx, 120, cw_, 24, label, color, "#ffffff", 10.6)
    lx += cw_ + 16

# ---------------------------------------------------------------- 主带
NODE_N = 5
GAPN = 60.0
NW = (CW - GAPN * (NODE_N - 1)) / NODE_N       # 246
H_NODE = 150.0
H_TOPK = 128.0
yB = 164.0
y_top = yB + 20                                # 顶部：edge type 与启动时机
y_row1 = y_top + H_TOPK + 40                   # 上排：stream 分支 A
y_row2 = y_row1 + H_NODE + 46                  # 下排：stream 分支 B
y_ctr = y_row1 + 98                            # 居中卡：起点 / 源 / 汇合 / 汇
H_B = (y_row2 + H_NODE + 24) - yB
band(yB, H_B, "编排图", "input", fill="#fbfcfe")


def node_x(i: int) -> float:
    return CX + i * (NW + GAPN)


mid_y = y_ctr + H_NODE / 2                     # 居中卡中线
row1_cy = y_row1 + H_NODE / 2                  # 上排卡中线
row2_cy = y_row2 + H_NODE / 2                  # 下排卡中线

# 居中卡：起点、源、汇合点、汇
node_card(node_x(0), y_ctr, NW, H_NODE, "start", "开始", "start",
          "触发点 · 伪节点",
          ["出边连到每个源节点", "不产生块、不进 step 清单", "一次 run 由它开始"])
node_card(node_x(1), y_ctr, NW, H_NODE, "source", "源节点", "input",
          "角色：源",
          ["挂一个模型包：model_id@version",
           "入边 0 ｜ 出边 2（本例扇出）",
           "抽取模式由数据源配置决定",
           "产块写自己的 topic_out"])
node_card(node_x(3), y_ctr, NW, H_NODE, "transform", "变换 3", "operator",
          "角色：变换 · 汇合点",
          ["2 条 stream 入边：union（双线）",
           "另 1 条 table（虚线）：客户维表",
           "任一入边 DATA/EOF 就绪即可处理",
           "各边独立 EOF；全部完成后收尾"])

# table 声明：客户维表 → 变换 3，画成虚线（不产块、不进 edges[]、不作为数据边计数）
vt_w = NW - 40.0
vt_x = node_x(3) + 20.0
vt_y = y_ctr + H_NODE + 52
svg.rect(vt_x, vt_y, vt_w, 38, fill=P["vtable"]["tint"],
         stroke=P["vtable"]["border"], sw=1.0, rx=8)
svg.text(vt_x + vt_w / 2, vt_y + 17, "维表（table 来源）", 10.2, "700",
         P["vtable"]["accent"], "middle")
svg.text(vt_x + vt_w / 2, vt_y + 31, "客户表 / 资源快照", 9.6, "400", INK3, "middle")
svg.line(vt_x + vt_w / 2, vt_y, vt_x + vt_w / 2, y_ctr + H_NODE + 8,
         P["vtable"]["accent"], 1.4, "5 4")
svg.tri(vt_x + vt_w / 2, y_ctr + H_NODE + 3, "up", P["vtable"]["accent"], 4.0)
svg.text(vt_x - 10, vt_y + 23, "table（虚线）", 9.4, "600",
         P["vtable"]["accent"], "end")
node_card(node_x(4), y_ctr, NW, H_NODE, "sink", "汇节点", "output",
          "角色：汇",
          ["挂一个模型包",
           "入边 1..N ｜ 出边 0",
           "按主键写回，不建表、不改结构",
           "不产块、没有 topic_out"])

# 两条 stream 分支：同一列、上下两排
node_card(node_x(2), y_row1, NW, H_NODE, "transform", "变换 1", "operator",
          "角色：变换 · 分支 A",
          ["首个 DATA/EOF 持久提示即启动",
           "各 execution 入边独立组与位点",
           "另一条分支与本分支无关",
           "输出 0..N 个非空重切块"])
node_card(node_x(2), y_row2, NW, H_NODE, "transform", "变换 2", "operator",
          "角色：变换 · 分支 B",
          ["首个 DATA/EOF 持久提示即启动",
           "按行加工，可过滤或重切块",
           "块内加工，不做跨块状态",
           "输出 0..N 个非空重切块"])

# 两条 stream 分支的框 + 标签
dx, dw = node_x(2) - 9, NW + 18
dy = y_row1 - 16
dh = (y_row2 + H_NODE + 12) - dy
svg.rect(dx, dy, dw, dh, fill="none", stroke=P["operator"]["accent"],
         sw=1.2, rx=12, dash="5 4", op=0.35)
ctxt = "两条 stream 线，各自启动"
cw2 = tw(ctxt, 10.6) + 26
chip(node_x(2) + NW / 2 - cw2 / 2, dy - 26, cw2, 22, ctxt,
     P["operator"]["accent"], "#ffffff", 10.6)

# 触发边：起点 → 源
ax_1 = node_x(0) + NW + 7
ax_2 = node_x(1) - 7
arrow_h(ax_1, ax_2, mid_y, P["start"]["accent"])
svg.text((ax_1 + ax_2) / 2, mid_y - 8, "触发", 9.4, "600",
         P["start"]["accent"], "middle")

# 扇出：源 → 变换 1 / 变换 2
bus1 = node_x(1) + NW + 30
svg.line(node_x(1) + NW + 7, mid_y, bus1, mid_y, ARROW, 1.8)
svg.line(bus1, row1_cy, bus1, row2_cy, ARROW, 1.8)
for cy in (row1_cy, row2_cy):
    arrow_h(bus1, node_x(2) - 7, cy, ARROW)
svg.text(bus1 - 6, mid_y - 8, "stream", 9.4, "600", P["input"]["accent"], "end")

# 汇合：变换 1 / 变换 2 → 变换 3
# 两条入边各自是独立的 stream 边（各记位点），画成单线；收进同一节点这一段画成双线
bus2 = node_x(2) + NW + 30
svg.line(node_x(2) + NW + 7, row1_cy, bus2, row1_cy, ARROW, 1.8)
svg.line(node_x(2) + NW + 7, row2_cy, bus2, row2_cy, ARROW, 1.8)
svg.line(bus2, row1_cy, bus2, row2_cy, ARROW, 1.8)
dline(bus2, mid_y, node_x(3) - 7, mid_y, ARROW)
svg.tri(node_x(3) - 7, mid_y, "right", ARROW)
svg.text(bus2 + 8, row2_cy + 18, "union（双线）", 9.4, "600", P["input"]["accent"])

# 变换 3 → 汇
ax_3 = node_x(3) + NW + 7
ax_4 = node_x(4) - 7
arrow_h(ax_3, ax_4, mid_y, ARROW)
svg.text((ax_3 + ax_4) / 2, mid_y - 8, "stream", 9.4, "600",
         P["input"]["accent"], "middle")

# ---------------------------------------------------------------- 顶部：edge type 与启动时机
svg.text(CX + 8, y_top + 34, "edge type 决定启动时机：本例四种线都用上了——两条 stream 出边、1 处 union 汇合、1 条 trigger、1 条 table 声明", 12.4, "700", INK)
for i, t in enumerate([
    "任一 stream 入边的首个 DATA 或 EOF 发出持久就绪提示；按任一可用入边处理，不要求首块汇齐。",
    "两条分支各是独立 step，一次租约、一个进程；各 execution 入边独立消费组与位点，DATA/EOF 就绪提示可沿链推进。",
    "汇合节点上的两条入边是 union（蓝色双线）：每条入边仍是一条独立的 stream 边、各记位点，发布物里仍记 role: \"stream\"；完整驻留 stage 预算覆盖 source + 3 transforms + sink，本例共 5 个 data steps。",
    "table 是节点上的一条声明，画在画布上是虚线：从来源指向声明它的节点，不产块、不进 edges[]、不作为数据边计数。来源是上游输出时，生产期持续有界物化，全分区 EOF 与 manifest/pin 就绪后下游才装载并 prepare 索引（见下方「整表装载」带）。",
]):
    svg.text(CX + 8, y_top + 58 + i * 20, t, 10.4, "400", INK3)

# ---------------------------------------------------------------- 用法示例：四种线怎么用
yU = yB + H_B + 44
H_U = 340.0
band(yU, H_U, "用法示例", "operator", fill="#fbfcfe")
svg.text(CX + 18, yU + 34,
         "四种线在 DAG 上怎么用：stream（串联 / 扇出）· union（收进同一节点）· trigger（通知）· table（声明）",
         12.4, "700", INK)

UC_GAP = 22.0
UC_W = (CW - UC_GAP * 2) / 3
UC_H = 116.0
uc_y1 = yU + 52
uc_y2 = uc_y1 + UC_H + 18


def use_card(x, y, title, sub):
    svg.rect(x, y, UC_W, UC_H, fill="#ffffff", stroke="#dfe6ee", sw=1.0, rx=10)
    svg.text(x + 14, y + 22, title, 11.6, "700", INK2)
    svg.text(x + 14, y + 40, sub, 9.8, "400", INK3)


def minibox(x, y, label, key="input", w=82.0, h=24.0):
    c = P[key]
    svg.rect(x, y, w, h, fill=c["tint"], stroke=c["border"], sw=1.0, rx=6)
    svg.text(x + w / 2, y + h / 2 + 3.2, label, 9.4, "600", c["accent"], "middle")


def tiny(x, y, s, color=INK3, anchor="start"):
    svg.text(x, y, s, 8.8, "600", color, anchor)


# ① stream 串联
x = CX + 18
use_card(x, uc_y1, "stream 串联：首个 DATA/EOF 持久提示推进",
         "源 → 变换 → 汇；各 stage 独立运行，EOF 独立传递")
by = uc_y1 + 66
for i, (lab, key) in enumerate([("源", "input"), ("变换", "operator"), ("汇", "output")]):
    minibox(x + 46 + i * 128, by, lab, key)
for i in range(2):
    a1 = x + 46 + i * 128 + 88
    a2 = x + 46 + (i + 1) * 128 - 6
    arrow_h(a1, a2, by + 12, ARROW)
    tiny((a1 + a2) / 2, by + 5, "stream", P["input"]["accent"], "middle")

# ② stream 扇出
x = CX + 18 + UC_W + UC_GAP
use_card(x, uc_y1, "stream 扇出：一份块给多条支路",
         "每条出边一个消费组、各自位点；数据只写一次，不复制")
ba = uc_y1 + 68
bb1, bb2 = uc_y1 + 52, uc_y1 + 84
minibox(x + 34, ba, "源", "input")
minibox(x + 210, bb1, "变换 A", "operator")
minibox(x + 210, bb2, "变换 B", "operator")
bus_x = x + 160
svg.line(x + 116, ba + 12, bus_x, ba + 12, ARROW, 1.6)
svg.line(bus_x, bb1 + 12, bus_x, bb2 + 12, ARROW, 1.6)
for cy in (bb1 + 12, bb2 + 12):
    arrow_h(bus_x, x + 204, cy, ARROW, 1.6)
tiny(x + 120, ba + 5, "stream", P["input"]["accent"])

# ③ union 合流
x = CX + 18 + 2 * (UC_W + UC_GAP)
use_card(x, uc_y1, "union：第四种线，多条 stream 收进同一个节点",
         "每条 execution 入边独立消费组与位点；任一可用输入处理")
u1, u2 = uc_y1 + 52, uc_y1 + 84
minibox(x + 30, u1, "变换 A", "operator")
minibox(x + 30, u2, "变换 B", "operator")
minibox(x + 250, uc_y1 + 68, "变换 C", "operator", w=112)
ubus = x + 186
svg.line(x + 112, u1 + 12, ubus, u1 + 12, ARROW, 1.6)
svg.line(x + 112, u2 + 12, ubus, u2 + 12, ARROW, 1.6)
svg.line(ubus, u1 + 12, ubus, u2 + 12, ARROW, 1.6)
dline(ubus, uc_y1 + 68 + 12, x + 244, uc_y1 + 68 + 12, ARROW, 1.3, 3.0)
svg.tri(x + 244, uc_y1 + 68 + 12, "right", ARROW)
ctxt_u = "union"
cw_u = tw(ctxt_u, 8.8) + 18
chip(ubus - cw_u / 2, uc_y1 + 58, cw_u, 18, ctxt_u, P["input"]["accent"], "#ffffff", 8.8)

# ④ trigger 通知
x = CX + 18
use_card(x, uc_y2, "trigger：起点只把开始通知到各源节点",
         "不传数据、不产块、没有位点；一次 run 由它开始")
minibox(x + 30, uc_y2 + 68, "起点", "start", w=76)
minibox(x + 214, uc_y2 + 52, "源 A", "input")
minibox(x + 214, uc_y2 + 84, "源 B", "input")
tbus = x + 168
svg.line(x + 106, uc_y2 + 80, tbus, uc_y2 + 80, P["start"]["accent"], 1.6)
svg.line(tbus, uc_y2 + 64, tbus, uc_y2 + 96, P["start"]["accent"], 1.6)
for cy in (uc_y2 + 64, uc_y2 + 96):
    arrow_h(tbus, x + 208, cy, P["start"]["accent"], 1.6)
tiny(x + 112, uc_y2 + 73, "trigger", P["start"]["accent"])

# ⑤ table 声明
x = CX + 18 + UC_W + UC_GAP
use_card(x, uc_y2, "table：节点上的一条声明，画成虚线",
         "上游输出持续有界物化；全分区 EOF、manifest/pin 就绪后装载")
tb = uc_y2 + 66
minibox(x + 26, tb, "上游 step", "operator", w=94)
minibox(x + 172, tb, "自检装载", "resource", w=94)
minibox(x + 318, tb, "每块查右表", "vtable", w=94)
for i, lab in enumerate(["物化就绪", "索引 prepare"]):
    a1 = x + 26 + i * 146 + 100
    a2 = x + 172 + i * 146 - 6
    arrow_h(a1, a2, tb + 12, ARROW, 1.6)
    tiny((a1 + a2) / 2, tb + 5, lab, INK3, "middle")

# ⑥ 关系说明
x = CX + 18 + 2 * (UC_W + UC_GAP)
svg.rect(x, uc_y2, UC_W, UC_H, fill="#f8fafc", stroke="#e6ecf3", sw=1.0, rx=10)
svg.text(x + 14, uc_y2 + 22, "四种线各自的记法", 11.6, "700", INK2)
for i, t in enumerate(wrap("四种线：stream 实线是块流；union 同色双线，表示同一节点有多条 stream 入边，"
                           "逐块拼接、不做 join；trigger 紫色只把开始通知送到源节点，不传数据；"
                           "table 青色虚线是「谁等谁」的声明，不产块、不进 edges[]、不作为数据边计数。"
                           "发布物里 union 的每条入边仍记 role: \"stream\"、位点各记一个，"
                           "它只是画法，不是新的 edge type。", UC_W - 28, 9.8)):
    svg.text(x + 14, uc_y2 + 42 + i * 16.5, t, 9.8, "400", INK3)

svg.text(CX + 18, yU + 322,
         "四种线不是二选一：同一张图里几种线同时存在——主图就是「stream 扇出 + union 合流」，配合一条 table 声明当右表。",
         10.2, "400", INK3)

# ---------------------------------------------------------------- table：声明带来的依赖
yT = yU + H_U + 44
H_T = 196.0
band(yT, H_T, "整表装载", "vtable", fill="#fbfcfe")
t_top = yT + 24
svg.text(CX + 18, t_top + 18, "整表装载：生产期持续有界物化 → 全分区 EOF / manifest / pin 就绪 → 下游装载及索引 prepare",
         12.4, "700", INK)

bt_y = t_top + 44
bt_h = 54.0
bt_w = 300.0
bt_gap = 96.0
boxes = [
    ("上游生产期", "持续有界物化所有输出分区", P["operator"]),
    ("物化完成屏障", "全分区 EOF、manifest / pin 就绪", P["resource"]),
    ("下游自检与查询", "装载及索引 prepare 后按行 lookup", P["vtable"]),
]
for k, (t1, t2, c) in enumerate(boxes):
    bx_ = CX + 18 + k * (bt_w + bt_gap)
    svg.rect(bx_, bt_y, bt_w, bt_h, fill=c["tint"], stroke=c["border"], sw=1.0, rx=8)
    svg.text(bx_ + 14, bt_y + 22, t1, 11.0, "700", INK2)
    svg.text(bx_ + 14, bt_y + 40, t2, 10.2, "400", INK3)
    if k < 2:
        a1 = bx_ + bt_w + 12
        a2 = bx_ + bt_w + bt_gap - 12
        arrow_h(a1, a2, bt_y + bt_h / 2, ARROW)
        svg.text((a1 + a2) / 2, bt_y + bt_h / 2 - 9,
                 "全分区完成" if k == 0 else "装载 / prepare", 9.4, "600", INK3, "middle")

for i, t in enumerate([
    "来源是客户已有表或资源快照：自检阶段直接装载，与下游什么时候启动无关。",
    "来源是上游输出：生产期持续有界物化；全部分区 EOF、manifest/pin 就绪之后，下游装载并完成索引 prepare，才进入块处理。",
    "装载没有块、没有位点、没有消费组：画布上画成虚线只是为了让人看见「谁等谁」，它不产块、不进 edges[]、不作为数据边计数；发布物里记成 inputs 的一项（role: \"table\"）。",
]):
    svg.text(CX + 18, bt_y + bt_h + 26 + i * 19, t, 10.4, "400", INK3)

# ---------------------------------------------------------------- 时序
yP = yT + H_T + 44
H_P = 214.0
band(yP, H_P, "时序", "vtable", fill="#fbfcfe")
p_top = yP + 24
svg.text(CX + 18, p_top + 18, "时序：任一入边就绪即可推进；各边 EOF 独立，全部完成后收尾",
         12.4, "700", INK)

ax0 = CX + 130
lane_h = 26.0
lane_gap = 16.0
ly0 = p_top + 44
lanes = [
    ("变换 1", ax0, ax0 + 520, P["operator"]),
    ("变换 2", ax0, ax0 + 660, P["operator"]),
    ("变换 3", ax0 + 130, ax0 + 760, P["vtable"]),
]
for k, (name, xa, xb, c) in enumerate(lanes):
    ly = ly0 + k * (lane_h + lane_gap)
    svg.text(CX + 18, ly + 18, name, 10.8, "700", INK2)
    svg.rect(xa, ly, xb - xa, lane_h, fill=c["tint"], stroke=c["border"], sw=1.0, rx=6)
    svg.text(xa + 12, ly + 18, "运行中", 10.4, "600", c["accent"])

lane_bottom = ly0 + 3 * (lane_h + lane_gap) - lane_gap + 4
for mx, lab, anchor in [(ax0, "源首个 DATA/EOF", "end"),
                        (ax0 + 130, "任一分支 DATA/EOF 就绪", "start")]:
    svg.line(mx, ly0 - 8, mx, lane_bottom, "#94a3b8", 1.0, "4 3")
    svg.text(mx + (-5 if anchor == "end" else 5), ly0 - 14, lab, 9.6, "600",
             "#64748b", anchor)

tx = CX + 900
svg.text(tx, p_top + 44, "三条都是独立的 step：", 10.8, "700", INK)
for i, t in enumerate([
    "各自一个进程、一次租约；",
    "各 execution 入边独立消费组与位点。",
    "任一可用输入即可处理，输出 0..N 非空块。",
    "每条入边独立消费 EOF；",
    "有限输入完成后收尾、产出方发 EOF，",
    "持久确认后成功；持续输入空闲不完成。",
]):
    svg.text(tx, p_top + 66 + i * 17.0, t, 10.2, "400", INK3)

# ---------------------------------------------------------------- 页脚
fy2 = yP + H_P + 26
notes = [
    "图注：紫色为 trigger 边（起点连到每个源节点，不是数据边）；蓝色实线为 stream 块流边（逐块、每条边"
    "一个消费组位点）；蓝色双线为 union（同一节点有多条 stream 入边）；青色虚线为 table 声明（从来源指向"
    "声明它的节点，不产块、不进 edges[]、不作为数据边计数，后果见「整表装载」带）。",
    "union 只是画法，不是第四种 role：发布物里它的每条入边仍各记一条 role: \"stream\" 的边、位点各记一个，"
    "预算覆盖完整驻留 stage；table 记成 inputs 的一项（role: \"table\"）。",
    "图上只有三类角色：源没有入边，变换有 1..N 条 stream 入边，汇有 1..N 条入边且没有出边；"
    "不能成环，也不能有断点，这两件事在发布前的自检里拦住。",
    "节点上挂的是第 4 章的模型包，写的是 model_id@version；发布时才解析成 package_id 并锁死"
    "（§5.5、§5.6）。本图不画模型包里有什么。",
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
