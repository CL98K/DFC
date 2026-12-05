# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/models/mdl_d9b246038108"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1500)
    print(pg.evaluate("""() => {
      const out=[]; let el=document.querySelector('.gc-flow');
      while(el && el!==document.body){ const r=el.getBoundingClientRect(); const cs=getComputedStyle(el);
        out.push([el.className.toString().slice(0,40), Math.round(r.width), Math.round(r.height), cs.display, cs.flex, cs.width]); el=el.parentElement; }
      return out;
    }"""))
    br.close()
