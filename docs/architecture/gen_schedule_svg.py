#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「数织云 DFC · 任务调度图」SVG。

讲第 6 章那一层：一次 run 从触发器命中怎么走到 SUCCEEDED、
一个 step 的状态机与三个出口、两类心跳的时效、以及 run 落在哪台机器（整装优先）。

用法：python gen_schedule_svg.py [--png]
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-任务调度图.svg"
PNG_PATH = ROOT / "DFC-任务调度图.png"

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


def arrow_v(x, y1, y2, color=ARROW, sw=1.8) -> None:
    svg.line(x, y1, x, y2, color, sw)
    svg.tri(x, y2, "down", color)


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
svg.text(BX, 54, "数织云 DFC · 任务调度图", 27, "700", INK)
svg.text(BX, 82, "第六章调度总览：触发去重与快照冻结 → 当前租约调度主 → 资源与预算预留 → worker 子进程 → 块流 → 持久确认完成。", 12.5, "400", INK3)
svg.text(BX, 102, "实线推进执行；旁路约束确认、心跳与恢复。调度面负责判断和记账，worker 在有效租约与 epoch 下处理数据。", 12.5, "400", INK3)


def arrow_to(x1, y1, x2, y2, color=ARROW, sw=1.8, dash=None) -> None:
    """任意方向的箭头：线 + 末端三角（按方向归一化）。"""
    svg.line(x1, y1, x2, y2, color, sw, dash)
    dx, dy = x2 - x1, y2 - y1
    d = (dx * dx + dy * dy) ** 0.5 or 1.0
    ux, uy = dx / d, dy / d
    px_, py_ = -uy, ux
    bx, by = x2 - ux * 9.0, y2 - uy * 9.0
    svg.add(f'<polygon points="{x2:.1f},{y2:.1f} '
            f'{bx + px_ * 4.6:.1f},{by + py_ * 4.6:.1f} '
            f'{bx - px_ * 4.6:.1f},{by - py_ * 4.6:.1f}" fill="{color}"/>')


def state_box(x, y, w, h, name, note1, note2, key, filled=False) -> None:
    """状态机里的一格：状态名 + 两行说明。"""
    c = P[key]
    svg.rect(x, y, w, h, fill=c["tint"] if filled else "#ffffff",
             stroke=c["accent"] if filled else c["border"],
             sw=1.6 if filled else 1.2, rx=10)
    svg.rect(x + 7, y + 8, 3.2, h - 16, fill=c["accent"], rx=1.6)
    svg.text(x + 18, y + 27, name, 12.6, "700", c["accent"])
    svg.text(x + 18, y + 49, note1, 9.8, "400", INK2)
    svg.text(x + 18, y + 65, note2, 9.8, "400", INK3)


# ---------------------------------------------------------------- ① 一次运行
y1 = 134.0
C1_TOP = y1 + 46.0
C1_H = 122.0
B1_H = 46.0 + C1_H + 18.0
GAP1 = 26.0
NW1 = (CW - GAP1 * 5) / 6
mid1 = C1_TOP + C1_H / 2

band(y1, B1_H, "一次运行", "input", fill="#fbfcfe")

RUN_STEPS = [
    ("① 触发", "去重与冻结", "配置面 → 调度面",
     ["定时 / 手动 / 上游完成事件", "触发去重，创建 execution", "冻结 release 与资源快照"]),
    ("② 调度主", "租约与 epoch", "调度面",
     ["持有当前 lease / epoch", "按冻结图推进可运行步骤", "旧主由 fencing 拦截"]),
    ("③ 预留", "资源与预算", "调度面 → 候选节点",
     ["候选节点先确认资源就绪", "完整驻留 stage 预算", "原子预留后才能 dispatch"]),
    ("④ 派发", "启动子进程", "worker",
     ["dispatch(execution_id,step_id)", "worker 子进程校验并装载", "租约有效才进入 RUNNING"]),
    ("⑤ 块流", "源 → 变换 → 汇", "DATA / EOF",
     ["首个 DATA/EOF 持久就绪提示", "任一可用输入，0..N 非空重切", "各 execution 入边独立 EOF"]),
    ("⑥ 收尾", "持久确认完成", "→ SUCCEEDED",
     ["有限输入 EOF，产出方发 EOF", "sink 结果已知，flush / 退出确认", "当前 epoch 记终态并释放预算"]),
]

for i, (tp, cn, badge, lines) in enumerate(RUN_STEPS):
    node_card(CX + i * (NW1 + GAP1), C1_TOP, NW1, C1_H,
              tp, cn, "input", badge, lines, dsize=9.8, lh=14.4)
    if i + 1 < len(RUN_STEPS):
        x1 = CX + i * (NW1 + GAP1) + NW1 + 3
        x2 = CX + (i + 1) * (NW1 + GAP1) - 3
        arrow_h(x1, x2, mid1, ARROW, 1.6)

# ---------------------------------------------------------------- ② 一个 step
y2 = y1 + B1_H + 40.0
ST_TOP = y2 + 52.0
ST_H = 84.0
ST_GAP = 58.0
NW2 = (CW - ST_GAP * 3) / 4
EXIT_TOP = ST_TOP + ST_H + 42.0
EXIT_H = 104.0
B2_H = 52.0 + ST_H + 42.0 + EXIT_H + 18.0

band(y2, B2_H, "单个步骤", "operator", fill="#fbfcfe")
svg.text(CX + 18, y2 + 30, "状态机：正常路径四个状态，异常路径三个出口", 12.4, "700", INK)

STATES = [
    ("PENDING", "已生成、还没被认领", "尚未领取 step 租约", "output", False),
    ("LEASED", "租约已发出", "等子进程自检", "vtable", True),
    ("RUNNING", "正在取块、算块、出块", "任务心跳每 30 秒", "operator", True),
    ("SUCCEEDED", "输入 EOF 与输出完成", "持久确认完成后记终态", "end", False),
]
st_cx = []
for i, (nm, n1, n2, key, filled) in enumerate(STATES):
    x = CX + i * (NW2 + ST_GAP)
    state_box(x, ST_TOP, NW2, ST_H, nm, n1, n2, key, filled)
    st_cx.append(x + NW2 / 2)
    if i + 1 < len(STATES):
        arrow_h(x + NW2 + 3, x + NW2 + ST_GAP - 3, ST_TOP + ST_H / 2, ARROW, 1.8)

svg.text((st_cx[0] + st_cx[1]) / 2, ST_TOP + ST_H / 2 - 8, "lease", 9.6, "600", INK3, "middle")
svg.text((st_cx[1] + st_cx[2]) / 2, ST_TOP + ST_H / 2 - 8, "selfcheck", 9.6, "600", INK3, "middle")
svg.text((st_cx[2] + st_cx[3]) / 2, ST_TOP + ST_H / 2 - 8, "确认", 9.6, "600", INK3, "middle")

# 三个出口：一格三条，用同一张卡的三列
svg.rect(CX, EXIT_TOP, CW, EXIT_H, fill="#ffffff", stroke=LINE, sw=1.2, rx=10)
svg.rect(CX + 7, EXIT_TOP + 8, 3.2, EXIT_H - 16, fill=P["output"]["accent"], rx=1.6)
svg.text(CX + 18, EXIT_TOP + 26, "异常出口：校验拒绝、失联恢复或处理失败", 12.4, "700", INK)
EXITS = [
    ("REJECTED", "包校验不过、指纹对不上",
     "重派也没用；先查包，再谈调度"),
    ("LOST", "节点失联 180s / 任务失联 90s",
     "先 fence 与恢复核对；可恢复才重派"),
    ("FAILED", "当前 epoch 下处理失败，重试策略耗尽",
     "终态；旧租约拒领 / 拒记账"),
]
colw = (CW - 24) / 3
for i, (nm, why, what) in enumerate(EXITS):
    x = CX + 12 + i * colw
    svg.text(x, EXIT_TOP + 52, nm, 11.0, "700", P["start"]["accent"])
    svg.text(x, EXIT_TOP + 72, why, 9.8, "400", INK2)
    svg.text(x, EXIT_TOP + 88, what, 9.8, "400", INK3)
    if i:
        svg.line(x - 8, EXIT_TOP + 20, x - 8, EXIT_TOP + EXIT_H - 16, "#eef2f7", 1.0)

# LOST 会重派回 LEASED：用一条回流线说明
arrow_to(st_cx[1] + NW2 / 2 - 30, EXIT_TOP - 2, st_cx[1] - 14, ST_TOP + ST_H + 3,
         P["start"]["accent"], 1.4, dash="4 3")
svg.text(st_cx[1] - 20, EXIT_TOP - 8, "核对可恢复 → LEASED", 9.4, "600",
         P["start"]["accent"], "end")

# ---------------------------------------------------------------- ③ 落在哪台机器
y3 = y2 + B2_H + 40.0
R_TOP = y3 + 48.0
R_H = 144.0
R_GAP = 30.0
NW3 = (CW - R_GAP * 3) / 4
B3_H = 48.0 + R_H + 58.0

band(y3, B3_H, "调度与恢复旁路", "vtable", fill="#fbfcfe")
svg.text(CX + 18, y3 + 28,
         "旁路约束：资源及完整驻留预算、心跳失联、epoch/fencing 恢复与 unknown 人工核对",
         12.4, "700", INK)

RULES = [
    ("① 资源与容量", "完整 stage", "原子预留",
     ["候选节点的资源快照先就绪",
      "预算覆盖全部驻留 data steps",
      "CPU / 内存 / 连接等一起预留",
      "容量不足则等待或按策略拆分"]),
    ("② 心跳与失联", "node / task", "60s / 30s",
     ["node 心跳 60s；task 心跳 30s",
      "失联阈值分别 180s / 90s",
      "再加正常扫描延迟 0–10s",
      "先 fence 与恢复核对，再判断重派"]),
    ("③ 恢复与隔离", "lease / epoch", "fencing",
     ["新持有者取得新的 epoch",
      "produce / 目标写入复核租约",
      "旧租约拒领 / 拒记账；已发 SQL 仍须核对",
      "按持久位点及确认记录恢复"]),
    ("④ 未知结果", "人工核对", "unknown",
     ["外部提交结果不能确定时",
      "记 unknown，保留确认凭据",
      "先核对目标提交与持久记录",
      "再决定续做或补偿，避免盲重放"]),
]
for i, (title, badge, cn, lines) in enumerate(RULES):
    x = CX + i * (NW3 + R_GAP)
    node_card(x, R_TOP, NW3, R_H, title, cn, "vtable", badge, lines,
              dsize=9.8, lh=14.4)

svg.text(CX + 18, R_TOP + R_H + 28,
         "完整 stage 预算按全部驻留 data steps 计算；DAG 示例 source + 3 transforms + sink 共 5。"
         "串链也需覆盖同时驻留的全部步骤。",
         9.8, "400", INK3)
svg.text(CX + 18, R_TOP + R_H + 46,
         "下游由 DATA 或 EOF 持久就绪提示推进；union 每条 execution 入边独立消费组、位点与 EOF。"
         "全部输入完成后收尾，并等待持久确认。",
         9.8, "400", INK3)

# ---------------------------------------------------------------- 页脚
fy = y3 + B3_H + 26.0
notes = [
    "有限输入完成语义：EOF 独立于 DATA；全部输入完成后一次收尾，产出方独立写 EOF，持久写入及消费确认后记 SUCCEEDED。持续输入暂时空闲不完成。",
    "table 旁路：生产期持续有界物化 → 全部分区 EOF、manifest / pin 就绪 → 下游装载及索引 prepare；不能仅凭某分区首块或 EOF 开始装载。",
    "恢复边界：依据当前 lease / epoch、fencing 与持久确认记录续做；重复范围取决于确认边界，外部提交不确定时以 unknown 等待人工核对。",
]
for i, t in enumerate(notes):
    for j, seg in enumerate(wrap(t, CW - 8, 10.6)):
        svg.text(BX, fy + i * 34 + j * 15.5, seg, 10.6, "400",
                 "#7c8798" if i == 0 else "#9aa4b2")

H = fy + (len(notes) - 1) * 34.0 + 15.5 + 18.0
H = round(H)
SVG_PATH.write_text(svg.render(H), encoding="utf-8")
print(f"SVG  -> {SVG_PATH}  ({W}x{H})")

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