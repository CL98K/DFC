import json, urllib.request

BASE = "http://127.0.0.1:8899/api/v1"


def call(method, path, body=None, token=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}


st, r = call("POST", "/auth/login", {"account": "admin", "password": "Dfc#Admin2026"})
tok = r["data"]["token"]

st, r = call("GET", "/models/mdl_e5932ec48c89", token=tok)
print("model", st)
print(json.dumps(r, ensure_ascii=False, indent=1)[:6000])

st, r = call("GET", "/workspaces/ws_16c02db6ec01", token=tok)
print("ws", st)
print(json.dumps(r, ensure_ascii=False, indent=1)[:4000])
