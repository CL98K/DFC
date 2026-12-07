# -*- coding: utf-8 -*-
"""真实浏览器取证：输入节点配置面板是否显示「字段清单」（左字段名/右类型/前 5 行 + 还有 N 个）。"""
from __future__ import annotations

import asyncio
import json
import sys
import urllib.request
from pathlib import Path

from playwright.async_api import async_playwright

API = "http://127.0.0.1:8899/api/v1"
UI = "http://localhost:5173"
OUT = Path(r"C:\Users\black\Desktop\WorkerSpace\DFC\deploy\evidence")
CHROME = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
MODEL = sys.argv[1] if len(sys.argv) > 1 else "mdl_7da02d042dc8"


def login() -> str:
    req = urllib.request.Request(
        API + "/auth/login",
        data=json.dumps({"account": "admin", "password": "111111"}).encode(),
        method="POST",
    )
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())["data"]["token"]


async def main() -> None:
    token = login()
    print("login ok", flush=True)
    async with async_playwright() as p:
        browser = await p.chromium.launch(executable_path=CHROME, headless=True)
        page = await browser.new_page(viewport={"width": 1680, "height": 1000})
        await page.add_init_script(
            "window.localStorage.setItem('dfc_token', %s);" % json.dumps(token)
        )
        await page.goto(f"{UI}/models/{MODEL}", wait_until="networkidle")
        await page.wait_for_timeout(1500)
        # 画布上的输入节点
        nodes = page.locator(".node-card, .flow-node, [data-node-type]")
        print("node candidates:", await nodes.count(), flush=True)
        target = page.locator(".dfc-node.t-input").first
        await target.click()
        await page.wait_for_timeout(1200)
        card = page.locator("section.cfg-card", has_text="字段清单").first
        await card.wait_for(timeout=8000)
        text = await card.inner_text()
        print("---- card text ----")
        print(text)
        OUT.mkdir(parents=True, exist_ok=True)
        shot = OUT / "ui-input-field-list.png"
        await card.screenshot(path=str(shot))
        await page.screenshot(path=str(OUT / "ui-input-node-panel.png"), full_page=False)
        print("saved", shot, flush=True)
        await browser.close()


asyncio.run(main())
