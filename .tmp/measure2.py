import json, urllib.request
from playwright.sync_api import sync_playwright
req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json","Idempotency-Key":"00000000-0000-4000-8000-0000000000ee"})
token=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    pg.goto("http://127.0.0.1:18080/workspaces", wait_until="networkidle")
    pg.wait_for_timeout(800)
    pg.get_by_role("button", name="成员").first.click()
    pg.wait_for_timeout(1000)
    out=pg.evaluate("""() => {
      const cells=[...document.querySelectorAll('.el-table__row td')];
      const cell=cells.find(c=>c.querySelector('.cell-chips .el-tag'));
      const act=cells.find(c=>c.querySelector('.cell-chips span'));
      const tag=cell.querySelector('.el-tag'); const span=act.querySelector('span');
      const rt=tag.getBoundingClientRect(), rs=span.getBoundingClientRect();
      const td=cell.getBoundingClientRect(), ta=act.getBoundingClientRect();
      return {tagTop:rt.top, tagH:rt.height, spanTop:rs.top, spanH:rs.height, cellTop:td.top, cellH:td.height, actCellTop:ta.top, actCellH:ta.height};
    }""")
    print(out)
    b.close()
