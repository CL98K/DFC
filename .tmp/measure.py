import json, urllib.request
from playwright.sync_api import sync_playwright
req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json","Idempotency-Key":"00000000-0000-4000-8000-0000000000cc"})
token=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    pg.goto("http://127.0.0.1:18080/workspaces", wait_until="networkidle")
    pg.wait_for_timeout(800)
    pg.get_by_role("button", name="成员").first.click()
    pg.wait_for_timeout(1000)
    box=pg.evaluate("""() => {
      const tag=document.querySelector('.cell-chips .el-tag');
      const txt=[...document.querySelectorAll('.cell-chips span.muted')][0];
      const r1=tag.getBoundingClientRect(), r2=txt.getBoundingClientRect();
      const cs=getComputedStyle(tag), cs2=getComputedStyle(txt);
      return {tag:[r1.top,r1.height], txt:[r2.top,r2.height], tagLH:cs.lineHeight, tagMb:cs.marginBottom, txtLH:cs2.lineHeight};
    }""")
    print(box)
    b.close()
