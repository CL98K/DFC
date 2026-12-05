# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
tok = requests.post(f"{BASE}/api/v1/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br = p.chromium.launch(channel="chrome", headless=True)
    page = br.new_page(viewport={"width": 1500, "height": 950})
    page.goto(f"{BASE}/login")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", tok)
    page.goto(f"{BASE}/resources")
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(1000)
    page.get_by_role("button", name="新建字典").first.click()
    page.wait_for_timeout(1500)
    cat = page.locator(".el-form-item", has_text="业务分类").locator(".el-select__wrapper")
    box = cat.bounding_box()
    print("CAT:", box, "ENABLED:", cat.get_attribute("class"))
    info = page.evaluate("""([x,y]) => {
      const el = document.elementFromPoint(x,y);
      const chain=[]; let n=el;
      for (let i=0;i<5 && n;i++){ chain.push(n.tagName+'.'+(n.className||'').toString().slice(0,60)+'#'+(n.id||'')); n=n.parentElement; }
      return {tag: el.tagName, cls: (el.className||'').toString(), text: (el.innerText||'').slice(0,30), chain};
    }""", [box["x"]+20, box["y"]+8])
    print("HIT:", info)
    print("CAT_SELECTED:", page.locator(".el-form-item", has_text="业务分类").inner_text()[:60].replace("\n","|"))
    print("WS_SELECTED:", page.locator(".el-form-item", has_text="业务空间").inner_text()[:60].replace("\n","|"))
    page.screenshot(path=r"C:\tmp\dbg2.png")
    br.close()
