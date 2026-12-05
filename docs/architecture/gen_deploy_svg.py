#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DFC 物理部署图：服务主机与 NODE；--png 输出双倍分辨率图片。"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SVG_PATH = ROOT / "DFC-部署图.svg"
PNG_PATH = ROOT / "DFC-部署图.png"
W, H = 1440, 1040

SVG_DOCUMENT = '''<svg xmlns="http://www.w3.org/2000/svg" width="1440" height="1040" viewBox="0 0 1440 1040">
<defs>
  <marker id="blue-arrow" markerWidth="9" markerHeight="9" refX="8" refY="4.5" orient="auto"><path d="M0,0 L9,4.5 L0,9 Z" fill="#2563eb"/></marker>
  <marker id="gray-arrow" markerWidth="9" markerHeight="9" refX="8" refY="4.5" orient="auto"><path d="M0,0 L9,4.5 L0,9 Z" fill="#64748b"/></marker>
  <marker id="green-arrow" markerWidth="9" markerHeight="9" refX="8" refY="4.5" orient="auto"><path d="M0,0 L9,4.5 L0,9 Z" fill="#16a34a"/></marker>
  <style>
    text{font-family:'Microsoft YaHei','PingFang SC','Noto Sans SC','Segoe UI',sans-serif;fill:#1e293b}
    .title{font-size:30px;font-weight:700}.heading{font-size:23px;font-weight:700}
    .name{font-size:23px;font-weight:600}.body{font-size:18px}.small{font-size:17px;fill:#64748b}
    .center{text-anchor:middle}.monitor-line{fill:none;stroke:#2563eb;stroke-width:2.4}
    .control-line{fill:none;stroke:#64748b;stroke-width:2;stroke-dasharray:7 5}
  </style>
</defs>
<rect width="1440" height="1040" fill="#ffffff"/>
<text x="60" y="60" class="title">DFC · 物理部署图</text>
<text x="60" y="94" class="small">服务主机部署控制服务与元数据库；每个 NODE 部署消息代理与执行进程。</text>

<rect x="60" y="124" width="1320" height="406" rx="18" fill="#eff6ff" stroke="#93c5fd" stroke-width="1.6"/>
<text x="86" y="162" class="heading">服务主机</text>
<rect x="100" y="196" width="280" height="90" rx="12" fill="#ffffff" stroke="#cbd5e1"/>
<text x="240" y="234" class="name center">PostgreSQL</text>
<text x="240" y="264" class="small center">元数据库</text>
<rect x="580" y="196" width="280" height="90" rx="12" fill="#dbeafe" stroke="#2563eb" stroke-width="1.8"/>
<text x="720" y="234" class="name center">dfc-monitor</text>
<text x="720" y="264" class="body center">监控四个控制服务</text>
<path d="M720 286 V340 M240 340 H1200" class="monitor-line"/>
<text x="742" y="320" class="body" style="fill:#2563eb">异常退出 → 自动拉起</text>
<path d="M240 340 V382" class="monitor-line" marker-end="url(#blue-arrow)"/>
<path d="M560 340 V382" class="monitor-line" marker-end="url(#blue-arrow)"/>
<path d="M880 340 V382" class="monitor-line" marker-end="url(#blue-arrow)"/>
<path d="M1200 340 V382" class="monitor-line" marker-end="url(#blue-arrow)"/>
<rect x="110" y="384" width="260" height="96" rx="12" fill="#ffffff" stroke="#93c5fd"/>
<text x="240" y="425" class="name center">dfc-api</text>
<text x="240" y="455" class="small center">接口服务</text>
<rect x="430" y="384" width="260" height="96" rx="12" fill="#ffffff" stroke="#93c5fd"/>
<text x="560" y="425" class="name center">dfc-sched</text>
<text x="560" y="455" class="small center">任务调度</text>
<rect x="750" y="384" width="260" height="96" rx="12" fill="#ffffff" stroke="#93c5fd"/>
<text x="880" y="425" class="name center">dfc-resource</text>
<text x="880" y="455" class="small center">资源管理</text>
<rect x="1070" y="384" width="260" height="96" rx="12" fill="#ffffff" stroke="#93c5fd"/>
<text x="1200" y="425" class="name center">dfc-node</text>
<text x="1200" y="455" class="small center">节点管理</text>

<path d="M720 530 V586 M280 586 H1160" class="control-line"/>
<text x="742" y="569" class="small">调度、管理与状态交互</text>
<path d="M280 586 V646" class="control-line" marker-end="url(#gray-arrow)"/>
<path d="M720 586 V646" class="control-line" marker-end="url(#gray-arrow)"/>
<path d="M1160 586 V646" class="control-line" marker-end="url(#gray-arrow)"/>

<rect x="80" y="648" width="400" height="300" rx="16" fill="#f0fdf4" stroke="#86efac" stroke-width="1.5"/>
<text x="104" y="684" class="heading">NODE 1</text>
<rect x="104" y="706" width="352" height="94" rx="9" fill="#ffffff" stroke="#22c55e"/>
<text x="280" y="738" class="name center">dfc-worker</text>
<text x="280" y="764" class="small center">唯一启动入口 · 常驻管理与通信</text>
<text x="280" y="787" class="small center">资源 / 版本同步 · 执行子进程管理</text>
<path d="M280 800 V867" fill="none" stroke="#16a34a" stroke-width="2.4" marker-end="url(#green-arrow)"/>
<text x="298" y="826" class="small">启动、监控</text>
<text x="298" y="850" class="small">异常退出后拉起</text>
<rect x="104" y="870" width="352" height="54" rx="9" fill="#fff7ed" stroke="#fdba74"/>
<text x="280" y="905" class="name center">nats-server</text>

<rect x="520" y="648" width="400" height="300" rx="16" fill="#f0fdf4" stroke="#86efac" stroke-width="1.5"/>
<text x="544" y="684" class="heading">NODE 2</text>
<rect x="544" y="706" width="352" height="94" rx="9" fill="#ffffff" stroke="#22c55e"/>
<text x="720" y="738" class="name center">dfc-worker</text>
<text x="720" y="764" class="small center">唯一启动入口 · 常驻管理与通信</text>
<text x="720" y="787" class="small center">资源 / 版本同步 · 执行子进程管理</text>
<path d="M720 800 V867" fill="none" stroke="#16a34a" stroke-width="2.4" marker-end="url(#green-arrow)"/>
<text x="738" y="826" class="small">启动、监控</text>
<text x="738" y="850" class="small">异常退出后拉起</text>
<rect x="544" y="870" width="352" height="54" rx="9" fill="#fff7ed" stroke="#fdba74"/>
<text x="720" y="905" class="name center">nats-server</text>

<rect x="960" y="648" width="400" height="300" rx="16" fill="#f0fdf4" stroke="#86efac" stroke-width="1.5"/>
<text x="984" y="684" class="heading">NODE N</text>
<rect x="984" y="706" width="352" height="94" rx="9" fill="#ffffff" stroke="#22c55e"/>
<text x="1160" y="738" class="name center">dfc-worker</text>
<text x="1160" y="764" class="small center">唯一启动入口 · 常驻管理与通信</text>
<text x="1160" y="787" class="small center">资源 / 版本同步 · 执行子进程管理</text>
<path d="M1160 800 V867" fill="none" stroke="#16a34a" stroke-width="2.4" marker-end="url(#green-arrow)"/>
<text x="1178" y="826" class="small">启动、监控</text>
<text x="1178" y="850" class="small">异常退出后拉起</text>
<rect x="984" y="870" width="352" height="54" rx="9" fill="#fff7ed" stroke="#fdba74"/>
<text x="1160" y="905" class="name center">nats-server</text>

<text x="60" y="988" class="small">蓝色：控制服务监管；绿色：worker 监管本机 NATS；灰色虚线：服务主机与各 NODE 的控制交互。</text>
<text x="60" y="1020" class="small">NODE 由操作系统启动并保障 worker 单实例；主动停用 / 卸载须先禁用自动拉起。</text>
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
            page.evaluate("document.fonts.ready")
            page.screenshot(path=str(PNG_PATH), clip={"x": 0, "y": 0, "width": W, "height": H}, animations="disabled", timeout=60000)
            browser.close()
        print("PNG ->", PNG_PATH)
