#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 SVG 包进 HTML 用本机 Chrome 截图成 PNG（避免直接对 svg 文档 full_page 截图卡住）。"""
import re
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent
svg_file = ROOT / "DFC-架构图.svg"
src = svg_file.read_text(encoding="utf-8")

m = re.search(r'width="(\d+)" height="(\d+)"', src)
w, h = int(m.group(1)), int(m.group(2))

html = ROOT / "_preview.html"
html.write_text(
    "<!doctype html><meta charset='utf-8'>"
    "<style>html,body{margin:0;padding:0;background:#fff}"
    f"svg{{display:block}}</style>{src}",
    encoding="utf-8",
)

with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome")
    page = browser.new_page(viewport={"width": w, "height": h}, device_scale_factor=2)
    page.goto(html.as_uri(), wait_until="load")
    page.wait_for_timeout(400)
    page.screenshot(path=str(ROOT / "DFC-架构图.png"),
                    clip={"x": 0, "y": 0, "width": w, "height": h},
                    animations="disabled", timeout=60000)
    browser.close()

print(f"PNG -> {ROOT / 'DFC-架构图.png'} ({w}x{h} @2x)")