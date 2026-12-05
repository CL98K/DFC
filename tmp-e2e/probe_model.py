#!/usr/bin/env python3
"""试探模型保存门禁：用不同图变体找出可发布形状。"""
import json
import os
import sys
import urllib.request
import urllib.error

BASE = "http://127.0.0.1:8899/api/v1"
ST = json.load(open(os.path.join(os.path.dirname(__file__), "l4-state.json"), encoding="utf-8"))


def api(method, path, body=None, token=None):
    req = urllib.request.Request(BASE + path, data=None if body is None else json.dumps(body).encode(),
                                 method=method)
    req.add_header("Content-Type", "application/json")
    req.add_header("Idempotency-Key", str(__import__("uuid").uuid4()))
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")


_, lg = api("POST", "/auth/login", {"account": "admin", "password": "Dfc#Admin2026"})
tok = lg["data"]["token"]


BIZ = {"id": "编号", "value": "金额", "out": "绝对值"}


def _bn(name):
    return BIZ.get(name, "业务" + name)


def graph(columns, in_edges_from, op_spec, out_fields, op_title="abs"):
    nodes = [
        {"id": "n_start", "type": "start", "title": "开始", "x": 60, "y": 160, "w": 120, "h": 60,
         "spec": {"fields": [{"name": c["name"], "business_name": _bn(c["name"]), "type": c["type"]}
                             for c in columns]}},
        {"id": "n_in", "type": "input", "title": "输入", "x": 240, "y": 160, "w": 120, "h": 60,
         "spec": {"fields": [{"name": c["name"], "business_name": _bn(c["name"]), "type": c["type"]}
                             for c in columns]}},
        {"id": "n_v", "type": "vtable", "title": "虚拟表", "x": 420, "y": 160, "w": 120, "h": 60,
         "spec": {"columns": [dict(c, business_name=_bn(c["name"])) for c in columns]}},
        {"id": "n_op", "type": "operator", "title": op_title, "x": 600, "y": 160, "w": 120, "h": 60,
         "spec": op_spec},
        {"id": "n_out", "type": "output", "title": "输出", "x": 780, "y": 160, "w": 120, "h": 60,
         "spec": {"fields": [dict(f, business_name=_bn(f["name"])) for f in out_fields]}},
        {"id": "n_end", "type": "end", "title": "结束", "x": 960, "y": 160, "w": 120, "h": 60,
         "spec": {}},
    ]
    edges = [
        {"id": "e1", "from": "n_start", "to": "n_in", "label": "", "kind": "stream"},
        {"id": "e2", "from": "n_in", "to": "n_v", "label": "", "kind": "stream"},
        {"id": "e3", "from": "n_v", "to": "n_op", "label": "", "kind": "stream"},
        {"id": "e4", "from": "n_op", "to": "n_out", "label": "", "kind": "stream"},
        {"id": "e5", "from": "n_out", "to": "n_end", "label": "", "kind": "stream"},
    ]
    return nodes, edges


VARIANTS = {
    "A_id_value_out": lambda: graph(
        [{"name": "id", "type": "string"}, {"name": "value", "type": "float"}], None,
        {"operator_ref": {"op": "$abs", "version": 1}},
        [{"name": "id", "type": "string"}, {"name": "out", "type": "float"}]),
    "B_only_value": lambda: graph(
        [{"name": "value", "type": "float"}], None,
        {"operator_ref": {"op": "$abs", "version": 1}},
        [{"name": "out", "type": "float"}]),
    "C_value_param": lambda: graph(
        [{"name": "value", "type": "float"}], None,
        {"operator_ref": {"op": "$abs", "version": 1}, "param_values": {"value": "$.value"}},
        [{"name": "out", "type": "float"}]),
    "E_num_bind": lambda: graph(
        [{"name": "id", "type": "string"}, {"name": "value", "type": "float"}], None,
        {"operator_ref": {"op": "$abs", "version": 1}, "param_values": {"number": "$.value"}},
        [{"name": "id", "type": "string"}, {"name": "out", "type": "float"}]),
    "F_num_bind_only_value": lambda: graph(
        [{"name": "value", "type": "float"}], None,
        {"operator_ref": {"op": "$abs", "version": 1}, "param_values": {"number": "$.value"}},
        [{"name": "out", "type": "float"}]),
    "D_value_old_flat": lambda: graph(
        [{"name": "value", "type": "float"}], None,
        {"op": "$abs", "params": {"value": "$.value"}},
        [{"name": "out", "type": "float"}]),
}

which = sys.argv[1:] or list(VARIANTS)
for name in which:
    nodes, edges = VARIANTS[name]()
    status, resp = api("POST", "/models", {
        "workspace_id": ST["ws_model"]["id"], "category_id": ST["ws_model"]["category_id"],
        "name": f"probe-{name}-{ST['suffix']}", "desc": "probe", "nodes": nodes, "edges": edges,
    }, tok)
    print(name, status, json.dumps(resp, ensure_ascii=False)[:300])
    if status == 201:
        print("  MODEL_ID", resp["data"]["id"], "draft_revision", resp["data"]["draft_revision"])
