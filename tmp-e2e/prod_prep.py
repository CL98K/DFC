import json, ssl, sys, urllib.request, uuid
from pathlib import Path
API = "http://127.0.0.1:8899/api/v1"
ctx = ssl._create_unverified_context()

def req(method, path, body=None, token=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    h = {"Content-Type": "application/json"}
    if token: h["Authorization"] = "Bearer " + token
    if headers: h.update(headers)
    r = urllib.request.Request(API + path, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(r, timeout=30, context=ctx) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")

st, p = req("POST", "/auth/login", {"account": "admin", "password": "Dfc#Admin2026"})
if st != 200: print("[FAIL] login", st, p); sys.exit(1)
tok = p["data"]["token"]; print("[ok] login token len", len(tok))
st, p = req("GET", "/nodes?page_size=50", token=tok)
print("[info] nodes total", p["data"].get("total"))
nodes = p["data"].get("items") or []
target = None
for n in nodes:
    print("   ", n["id"], n.get("name"), n.get("ip"), n.get("os"), n.get("arch"), n.get("status"))
    if n.get("name") == "wsl-prod": target = n
if target is None:
    body = {"name": "wsl-prod", "ip": "127.0.0.1", "os": "linux", "arch": "amd64",
            "install_dir": "/home/xcl/dfc-prod/node", "ssh_port": 22,
            "username": "xcl", "password": "DfcWsl#2026node"}
    st, p = req("POST", "/nodes", body, tok, {"Idempotency-Key": str(uuid.uuid4())})
    print("[reg]", st, json.dumps(p, ensure_ascii=False)[:400])
    if st not in (200, 201): sys.exit(1)
    target = (p["data"].get("item") or p["data"])
print("[ok] node", target["id"])
tokfile = Path(r"C:\tmp\prod-wsl-etc\node.token"); tokfile.parent.mkdir(parents=True, exist_ok=True)
if not (tokfile.exists() and tokfile.stat().st_size > 10):
    st, p = req("GET", f"/nodes/{target['id']}", token=tok)
    node = (p["data"].get("item") or p["data"])
    body = {"allowed_roles": ["worker", "sampler", "report"],
            "expected_identity_set_revision": node.get("identity_set_revision") or 0}
    st, p = req("POST", f"/nodes/{target['id']}/identities", body, tok)
    print("[idn]", st, json.dumps(p, ensure_ascii=False)[:300])
    if st not in (200, 201): sys.exit(1)
    d = p["data"]; tokfile.write_text(d["token_once"], encoding="utf-8")
    print("[ok] identity", d.get("principal_id"), d.get("allowed_roles"))
print("[ok] node_id", target["id"])
