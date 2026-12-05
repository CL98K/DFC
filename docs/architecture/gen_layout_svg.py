#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DFC 落点与交互图固定坐标 SVG 源；可选 --png 由 Lead 统一执行。

SVG_DOCUMENT 与签入 SVG 保持逐字一致；不把 same_node 等同 loopback。
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-落点与交互图.svg"
PNG_PATH = ROOT / "DFC-落点与交互图.png"
W, H = 1720, 1280

SVG_DOCUMENT = '''<svg xmlns="http://www.w3.org/2000/svg" width="1720" height="1280" viewBox="0 0 1720 1280">
<defs>
  <marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="5" orient="auto"><path d="M0,0 L9,5 L0,10 Z" fill="#64748b"/></marker>
  <style>text{font-family:'Microsoft YaHei','PingFang SC','Noto Sans SC','Segoe UI',sans-serif;fill:#334155}.title{font-size:28px;font-weight:700;fill:#0f172a}.head{font-size:19px;font-weight:700;fill:#0f172a}.sub{font-size:16px;font-weight:600}.body{font-size:15px}.small{font-size:14px}.muted{fill:#64748b}.panel{fill:#f8fafc;stroke:#cbd5e1;stroke-width:1.4}.card{fill:white;stroke:#cbd5e1;stroke-width:1.3}.flow{fill:none;stroke:#64748b;stroke-width:2;marker-end:url(#arrow)}</style>
</defs>
<rect width="1720" height="1280" fill="white"/>
<text x="40" y="50" class="title">数织云 DFC · 落点与数据交互</text>
<text x="40" y="82" class="body muted">同一 execution 的计算落点与实际 broker 路径分别展示；same_node 只比较计算端点。</text>

<rect x="40" y="112" width="1640" height="268" rx="16" class="panel"/>
<text x="60" y="146" class="head">① 部署视图 · 计算端点与 broker 独立放置</text>
<rect x="60" y="170" width="500" height="184" rx="12" class="card"/>
<text x="80" y="202" class="sub">node-a · 计算节点</text>
<text x="80" y="234" class="body">s1 订单抽取 / s2 客户快照 / s3 宽表拼接</text>
<text x="80" y="264" class="body">s1 与 s3 的 same_node = true</text>
<text x="80" y="294" class="body">仅说明计算共址；仍经过实际 broker</text>
<text x="80" y="326" class="small muted">quota / running / 内存来自节点状态</text>
<rect x="590" y="170" width="500" height="184" rx="12" fill="#fff7ed" stroke="#fed7aa"/>
<text x="610" y="202" class="sub">broker · 独立落点</text>
<text x="610" y="234" class="body">本例 placement = broker-c</text>
<text x="610" y="264" class="body">实际 placement 不可得时显示 unknown</text>
<text x="610" y="294" class="body">不从 worker 落点推断 broker 机器</text>
<text x="610" y="326" class="small muted">broker-c 可与任一计算端点不同机</text>
<rect x="1120" y="170" width="540" height="184" rx="12" class="card"/>
<text x="1140" y="202" class="sub">node-b · 计算节点</text>
<text x="1140" y="234" class="body">s4 后续 OBJECT Parquet 示例</text>
<text x="1140" y="264" class="body">s3 与 s4 的 same_node = false</text>
<text x="1140" y="294" class="body">传输分 producer→broker、broker→consumer</text>
<text x="1140" y="326" class="small muted">每段独立记录落点 / 块率 / 字节量</text>

<rect x="40" y="410" width="1640" height="434" rx="16" class="panel"/>
<text x="60" y="444" class="head">② 数据交互视图 · 箭头经过实际 broker 中转</text>
<text x="60" y="474" class="body muted">示例：s1→s3 两个计算端点同机，但 producer→broker-c 与 broker-c→consumer 仍是两段。</text>
<rect x="60" y="510" width="350" height="144" rx="12" fill="#eef3ff" stroke="#c7d6fb"/>
<text x="80" y="542" class="sub">s1 订单抽取 · node-a</text>
<text x="80" y="574" class="body">MySQL 按 id 区间切块</text>
<text x="80" y="606" class="body">producer · 12 块/秒 · 96 MB/s</text>
<text x="80" y="636" class="small muted">不直接连接下游 s3</text>
<rect x="520" y="510" width="440" height="144" rx="12" fill="#fff7ed" stroke="#fed7aa"/>
<text x="540" y="542" class="sub">实际 broker-c · 入边 s1→s3</text>
<text x="540" y="574" class="body">execution 独立 stream</text>
<text x="540" y="606" class="body">入边独立 durable；持久化 / 拉取 / ACK</text>
<text x="540" y="636" class="small muted">placement = broker-c（未知则 unknown）</text>
<rect x="1070" y="510" width="590" height="144" rx="12" fill="#f5f3ff" stroke="#ddd6fe"/>
<text x="1090" y="542" class="sub">s3 宽表拼接 · node-a</text>
<text x="1090" y="574" class="body">consumer 接收；块内计算，无跨块状态</text>
<text x="1090" y="606" class="body">s2 客户快照：按固定 resource_version 装载</text>
<text x="1090" y="636" class="small muted">快照直读是资源读取，不冒充块流通道边</text>
<path d="M410 580 H512" class="flow"/>
<text x="426" y="552" class="small">producer</text>
<text x="426" y="571" class="small">→ broker</text>
<path d="M960 580 H1062" class="flow"/>
<text x="968" y="552" class="small">broker →</text>
<text x="968" y="571" class="small">consumer</text>

<rect x="60" y="702" width="350" height="112" rx="12" fill="#f5f3ff" stroke="#ddd6fe"/>
<text x="80" y="734" class="sub">s3 · producer · node-a</text>
<text x="80" y="764" class="body">向 s3→s4 入边发布输出块</text>
<text x="80" y="794" class="small muted">same_node(s3, s4) = false</text>
<rect x="520" y="702" width="440" height="112" rx="12" fill="#fff7ed" stroke="#fed7aa"/>
<text x="540" y="734" class="sub">实际 broker-c · 入边 s3→s4</text>
<text x="540" y="764" class="body">同一 execution stream，另一 durable</text>
<text x="540" y="794" class="small muted">两段分别观测，不以 same_node 推断网络</text>
<rect x="1070" y="702" width="590" height="112" rx="12" fill="#f0fdf4" stroke="#bbf7d0"/>
<text x="1090" y="734" class="sub">s4 · consumer · node-b</text>
<text x="1090" y="764" class="body">后续 OBJECT Parquet 契约（S3 / OSS / MinIO）</text>
<text x="1090" y="794" class="small muted">示例输出契约见下方；FILE 首发只读</text>
<path d="M410 760 H512" class="flow"/>
<text x="426" y="732" class="small">producer</text>
<text x="426" y="751" class="small">→ broker</text>
<path d="M960 760 H1062" class="flow"/>
<text x="968" y="732" class="small">broker →</text>
<text x="968" y="751" class="small">consumer</text>

<rect x="40" y="874" width="795" height="292" rx="16" class="panel"/>
<text x="60" y="908" class="head">③ 发布期落点模拟与运行期 reservation</text>
<text x="60" y="944" class="body">按完整驻留 stage 的全部 step 逐项预算，不能用最大反链宽度。</text>
<text x="60" y="978" class="body">累计每个 step 的 CPU / 内存 / 进程与通道资源，再检查节点可用量。</text>
<text x="60" y="1012" class="body">只有完整 stage 资源原子 reservation 成功后才拉起；失败则等待 / 重算。</text>
<text x="60" y="1046" class="body">模拟结果是计划；运行期重查资源，以实际 reservation 与落点为准。</text>
<text x="60" y="1080" class="body">nodes[] 展示计算落点；edges[] 展示端点关系与分段 broker 信息。</text>
<text x="60" y="1114" class="body">broker placement 未知 → unknown；不能补成 loopback 或本机。</text>
<text x="60" y="1144" class="small muted">拆分落点后无须假定 execution 具有单一 home_node。</text>

<rect x="865" y="874" width="815" height="292" rx="16" fill="#f0fdf4" stroke="#bbf7d0"/>
<text x="885" y="908" class="head">④ s4 后续 OBJECT 契约 · 稳定身份与重放</text>
<text x="885" y="944" class="body">对象身份字段（分行展示，不省略任何组成项）：</text>
<text x="905" y="976" class="body">execution / step / partition /</text>
<text x="905" y="1006" class="body">stable_chunk_id + ordinal</text>
<text x="885" y="1042" class="body">首次写入使用条件创建；重复投递检查已存在对象的内容摘要。</text>
<text x="885" y="1076" class="body">摘要一致 → 幂等重放成功；摘要冲突 → 失败并报告，不覆盖。</text>
<text x="885" y="1110" class="body">SQL 汇显式 match_keys UPSERT；对象输出不使用同名覆盖策略。</text>
<text x="885" y="1144" class="small muted">FILE 首发只读；本例 OBJECT Parquet 写入是后续契约，非首发能力。</text>
<text x="40" y="1210" class="body muted">图 6-2　同机仅指计算端点共址；数据流实质经过 producer → actual broker → consumer，两段落点分别展示。</text>
<text x="40" y="1242" class="small muted">节点容量按完整驻留 stage 预算；箭头与对象身份均为设计契约，本图不表示相关性能或故障恢复目标已实测。</text>
</svg>
'''

if __name__ == "__main__":
    SVG_PATH.write_text(SVG_DOCUMENT, encoding="utf-8")
    print("SVG ->", SVG_PATH)
    if "--png" in sys.argv:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="chrome")
            page = browser.new_page(viewport={"width": W, "height": H}, device_scale_factor=2)
            page.goto(SVG_PATH.as_uri(), wait_until="load")
            page.screenshot(path=str(PNG_PATH), clip={"x": 0, "y": 0, "width": W, "height": H}, animations="disabled", timeout=60000)
            browser.close()
        print("PNG ->", PNG_PATH)
