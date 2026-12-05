"""生产 8899 上 WSL 节点全链路（install→三组件→日志→终端→告警→停止/卸载）。

用法：python tmp-e2e/prod/e2e.py <stage>   stage = install|verify|logs|terminal|alerts|stop|uninstall
每阶段打印原始响应；operation 逐轮贴 step。
"""
import json
import sys
import time
import uuid
import urllib.request
import urllib.error

API = "http://127.0.0.1:8899/api/v1"
NODE = "node_1ce34517f46f"
ADMIN = {"account": "admin", "password": "Dfc#Admin2026"}
TOKEN_FILE = r"tmp-e2e\prod\node.token"


def req(method, path, body=None, tok=None, headers=None, timeout=60):
    data = json.dumps(body).encode() if body is not None else None
    hh = {"Content-Type": "application/json"}
    if tok:
        hh["Authorization"] = "Bearer " + tok
    if headers:
        hh.update(headers)
    r = urllib.request.Request(API + path, data=data, headers=hh, method=method)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as x:
            return x.status, json.loads(x.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def login():
    s, p = req("POST", "/auth/login", ADMIN)
    assert s == 200, (s, p)
    return p["data"]["token"]


def node(tok):
    s, p = req("GET", f"/nodes/{NODE}", tok=tok)
    return s, p


def submit(tok, kind, components, note=""):
    body = {
        "kind": kind,
        "operation_id": str(uuid.uuid4()),
        "components": components,
        "expected_control_revision": node(tok)[1]["data"]["control_revision"],
    }
    if note:
        body["note"] = note
    s, p = req("POST", f"/nodes/{NODE}/operations", body, tok,
               {"Idempotency-Key": str(uuid.uuid4())})
    print(f"submit {kind}: {s} {json.dumps(p, ensure_ascii=False)[:400]}")
    return p


def wait_op(tok, op_id, timeout=180):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        s, p = req("GET", f"/nodes/{NODE}/operations/{op_id}", tok=tok)
        d = p.get("data") or {}
        state = d.get("state")
        steps = d.get("steps") or d.get("operations") or []
        if state != last:
            print(f"op {op_id} state={state}")
            last = state
        if state in ("succeeded", "failed", "cancelled"):
            print(json.dumps(d, ensure_ascii=False)[:1500])
            return d
        time.sleep(2)
    print("TIMEOUT", op_id)
    return {}


def main() -> int:
    stage = sys.argv[1] if len(sys.argv) > 1 else "verify"
    tok = login()
    if stage == "install":
        p = submit(tok, "install", ["worker", "report", "nats"])
        op = (p.get("data") or {}).get("operation_id")
        wait_op(tok, op)
    elif stage == "verify":
        s, p = node(tok)
        print("node", s, json.dumps(p["data"], ensure_ascii=False)[:600])
        s, p = req("GET", f"/nodes/{NODE}/components/status", tok=tok)
        print("components", s, json.dumps(p, ensure_ascii=False)[:1200])
    elif stage == "logs":
        for comp in ("dfc-worker", "dfc-report"):
            s, p = req("GET", f"/nodes/{NODE}/runtime-logs?component={comp}&limit=20", tok=tok)
            print(comp, s, json.dumps(p, ensure_ascii=False)[:800])
    elif stage == "alerts":
        s, p = req("GET", "/alerts?limit=20", tok=tok)
        print("alerts", s, json.dumps(p, ensure_ascii=False)[:1500])
    elif stage in ("stop", "uninstall"):
        comps = ["worker", "report", "nats"]
        p = submit(tok, stage, comps, note="e2e " + stage)
        op = (p.get("data") or {}).get("operation_id")
        wait_op(tok, op)
    elif stage == "terminal":
        s, p = req("POST", f"/nodes/{NODE}/terminal-sessions", {}, tok)
        print("terminal-sessions", s, json.dumps(p, ensure_ascii=False)[:400])
    else:
        print("unknown stage", stage)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
