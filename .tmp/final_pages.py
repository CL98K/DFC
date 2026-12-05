import json, sys, time
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
pages=[("datasources","/datasources"),("system-status","/service-logs"),("workspaces","/workspaces"),("permissions","/permissions")]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    ctx=b.new_context(viewport={"width":1500,"height":950})
    pg=ctx.new_page()
    pg.goto(BASE+"/login"); pg.wait_for_timeout(500)
    tok=pg.evaluate("""async()=>{const r=await fetch('/api/v1/auth/login',{method:'POST',headers:{'Content-Type':'application/json','Idempotency-Key':'00000000-0000-4000-8000-0000000000ee'},body:JSON.stringify({account:'admin',password:'Dfc#Admin2026'})});const j=await r.json();return j.data.token}""")
    pg.evaluate("t=>localStorage.setItem('dfc_token',t)", tok)
    errs=[]
    for name,path in pages:
        msgs=[]
        pg.on("console", lambda m: msgs.append(m.text) if m.type=="error" else None)
        pg.goto(BASE+path); pg.wait_for_timeout(1800)
        pg.screenshot(path=f".tmp/ui_pages/final_{name}.png", full_page=False)
        errs.append((name, [m for m in msgs][:3]))
        print(name, "errors:", len([m for m in msgs]))
    b.close()
print(json.dumps(errs, ensure_ascii=False))
