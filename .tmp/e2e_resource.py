# -*- coding: utf-8 -*-
"""资源「新建字典」上传全链路实测：真实浏览器点弹窗 -> 选空间/分类 -> 传 CSV -> 创建 -> 列表检索。"""
import json
import time

import requests
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
CSV = r"C:\tmp\tiny_dict.csv"
NAME = "客户档案上传" + str(int(time.time()) % 10000)

tok = requests.post(f"{BASE}/api/v1/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}).json()["data"]["token"]

with sync_playwright() as p:
    br = p.chromium.launch(channel="chrome", headless=True, args=["--no-sandbox"])
    page = br.new_page(viewport={"width": 1500, "height": 950})
    page.goto(f"{BASE}/login")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", tok)
    page.goto(f"{BASE}/resources")
    page.wait_for_load_state("networkidle")

    page.get_by_role("button", name="新建字典").first.click()
    dlg = page.locator(".el-dialog").filter(has_text="新建字典")
    dlg.wait_for()

    # 业务空间
    dlg.locator(".el-form-item", has_text="业务空间").locator(".el-select__wrapper").click()
    page.wait_for_timeout(500)
    page.keyboard.press("ArrowDown")
    page.keyboard.press("Enter")
    page.wait_for_timeout(900)
    page.wait_for_timeout(800)

    # 业务分类
    dlg.locator(".el-form-item", has_text="业务分类").locator(".el-select__wrapper").click()
    page.wait_for_timeout(700)
    print("CAT_ITEMS:", page.locator(".el-select-dropdown__item").count())
    page.keyboard.press("ArrowDown")
    page.keyboard.press("Enter")
    page.wait_for_timeout(300)
    page.wait_for_timeout(200)

    dlg.locator("input[placeholder='例如 客户等级字典']").fill(NAME)
    dlg.locator("input[type=file]").set_input_files(CSV)
    page.wait_for_timeout(300)
    dlg.get_by_role("button", name="创建").click()

    got = None
    for _ in range(30):
        page.wait_for_timeout(300)
        msg = page.locator(".el-message").first
        if msg.count() and msg.is_visible():
            got = msg.inner_text().strip()
            if "失败" in got or "错误" in got:
                break
            if "成功" in got or "创建" in got or "行" in got:
                break
    print("TOAST:", got)
    page.wait_for_timeout(600)
    page.screenshot(path=r"C:\tmp\res_after_create.png", full_page=False)

    # 列表检索刚建的字典
    page.get_by_placeholder("按名称或 ID 搜索").fill(NAME)
    page.keyboard.press("Enter")
    page.wait_for_timeout(1200)
    row = page.locator(".el-table__body tr").filter(has_text=NAME)
    print("ROW_COUNT:", row.count(), "ROW:", row.first.inner_text().replace("\n", " | ") if row.count() else None)
    page.screenshot(path=r"C:\tmp\res_search.png", full_page=False)

    # 打开详情看行数
    if row.count():
        row.first.get_by_role("button", name="详情").click()
        page.wait_for_timeout(1500)
        drawer = page.locator(".el-drawer").first
        txt = drawer.inner_text()
        print("DRAWER_SNIPPET:", txt[:400].replace("\n", " | "))
        page.screenshot(path=r"C:\tmp\res_detail.png", full_page=False)
    br.close()
