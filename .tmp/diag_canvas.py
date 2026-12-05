# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/models/mdl_d9b246038108"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(2000)
    pg.get_by_text("放开始节点", exact=True).click(); pg.wait_for_timeout(1500)
    info = pg.evaluate("""() => {
      const c=document.querySelector('.vue-flow');
      const n=document.querySelector('.vue-flow__node');
      const vp=document.querySelector('.vue-flow__viewport');
      const cs=c?getComputedStyle(c):null;
      const r=c?c.getBoundingClientRect():null;
      const nr=n?n.getBoundingClientRect():null;
      return {canvas: r?{x:r.x,y:r.y,w:r.width,h:r.height}:null, overflow: cs&&cs.overflow,
              node: nr?{x:nr.x,y:nr.y,w:nr.width,h:nr.height, display:getComputedStyle(n).display, opacity:getComputedStyle(n).opacity}:null,
              nodeHtml: n?n.outerHTML.slice(0,300):null,
              vpHtml: vp?vp.outerHTML.slice(0,200):null};
    }""")
    print(info)
    pg.screenshot(path="C:/tmp/canvas_diag.png")
    br.close()
