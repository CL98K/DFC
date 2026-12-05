import json,urllib.request,urllib.parse
base="http://127.0.0.1:8899/api/v1"
def call(method,path,body=None,token=None):
    data=json.dumps(body).encode() if body is not None else None
    req=urllib.request.Request(base+path,data=data,method=method); req.add_header("Content-Type","application/json")
    if token: req.add_header("Authorization","Bearer "+token)
    try:
        with urllib.request.urlopen(req,timeout=30) as r: return r.status,r.read()
    except urllib.error.HTTPError as e: return e.code,e.read()
s,raw=call("POST","/auth/login",{"account":"admin","password":"Dfc#Admin2026"})
tok=json.loads(raw)["data"]["token"]
for comp in ("dfc-worker","dfc-report","dfc-nats"):
    s,raw=call("GET",f"/nodes/node_1ce34517f46f/runtime-logs?component={comp}&limit=3",token=tok)
    d=json.loads(raw) if raw[:1] in b"{" else {}
    data=d.get("data") or d
    items=data.get("items") if isinstance(data,dict) else None
    print(comp,s,"items",len(items) if items is not None else raw[:120])
    for it in (items or [])[:2]: print("   ",it.get("ts"),it.get("level"),str(it.get("msg"))[:90])
