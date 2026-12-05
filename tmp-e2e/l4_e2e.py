#!/usr/bin/env python3
"""L4 端到端驱动（真实栈：API 127.0.0.1:8899 + PG + WSL worker）。

分阶段执行，状态落 tmp-e2e/l4-state.json，证据逐条追加 tmp-e2e/l4-evidence.jsonl。
用法：python tmp-e2e/l4_e2e.py <stage> [<stage> ...]
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("DFC_BASE", "http://127.0.0.1:8899/api/v1")
ADMIN = {"account": "admin", "password": "Dfc#Admin2026"}
APPROVER = {"account": "l4approver", "password": "L4#Approver2026"}
PSQL = r"D:/LenovoSoftstore/pgsql/bin/psql.exe"
PG = {"host": "127.0.0.1", "port": 15432, "db": "dfc", "user": "postgres", "password": "111111"}
STATE_PATH = os.path.join(os.path.dirname(__file__), "l4-state.json")
EVID = os.path.join(os.path.dirname(__file__), "l4-evidence.jsonl")

TOK: dict[str, str] = {}


def state() -> dict:
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH, encoding="utf-8") as fh:
            return json.load(fh)
    return {}


def save_state(data: dict) -> None:
    with open(STATE_PATH, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)


def ev(rec: dict) -> None:
    rec["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    with open(EVID, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def api(method: str, path: str, body=None, *, token=None, label="", idem=False,
        idem_key=None, if_match=None, expect=(200, 201, 202, 204), raise_on_error=True):
    url = BASE + path
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    if idem_key:
        req.add_header("Idempotency-Key", idem_key)
    elif idem:
        req.add_header("Idempotency-Key", str(uuid.uuid4()))
    if if_match:
        req.add_header("If-Match", if_match)
    status, payload = None, None
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            status = resp.status
            raw = resp.read().decode()
    except urllib.error.HTTPError as exc:
        status = exc.code
        raw = exc.read().decode()
    try:
        payload = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        payload = {"_raw": raw[:500]}
    brief = json.dumps(payload, ensure_ascii=False)
    ev({"label": label, "req": {"method": method, "path": path, "body": body},
        "status": status, "resp": json.loads(brief) if len(brief) < 6000 else brief[:6000]})
    print(f"[{status}] {label or method + ' ' + path}")
    if raise_on_error and status not in expect:
        raise SystemExit(f"FAIL {label}: {status} {brief[:800]}")
    return status, payload


def login(account: str, password: str) -> str:
    _, resp = api("POST", "/auth/login", {"account": account, "password": password},
                  label=f"login {account}")
    token = resp["data"]["token"]
    TOK[account] = token
    return token


def admin() -> str:
    return TOK.get("admin") or login(ADMIN["account"], ADMIN["password"])


def psql(sql: str, label: str = "") -> str:
    env = dict(os.environ, PGPASSWORD=PG["password"])
    out = subprocess.run(
        [PSQL, "-h", PG["host"], "-p", str(PG["port"]), "-U", PG["user"], "-d", PG["db"],
         "-v", "ON_ERROR_STOP=1", "-tAc", sql],
        capture_output=True, text=True, env=env, timeout=120,
    )
    ev({"label": "psql " + label, "sql": sql, "rc": out.returncode,
        "out": (out.stdout or "").strip(), "err": (out.stderr or "").strip()[:500]})
    if out.returncode != 0:
        raise SystemExit(f"psql 失败 {label}: {out.stderr[:500]}")
    print(f"  sql[{label}] -> {(out.stdout or '').strip()[:200]}")
    return out.stdout.strip()


def wait_http(path: str, token: str, done, *, label: str, timeout=180, every=3):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, resp = api("GET", path, token=token, label=label)
        last = resp
        if done(resp):
            return resp
        time.sleep(every)
    raise SystemExit(f"超时 {label}: {json.dumps(last, ensure_ascii=False)[:800]}")


# ----------------------------------------------------------------- 阶段 1：空间
def s1_spaces() -> None:
    st, token = state(), admin()
    suffix = st.get("suffix") or time.strftime("%m%d%H%M%S")
    st["suffix"] = suffix
    for key, direction, name in (
        ("ws_model", "model", f"L4 临时-模型-{suffix}"),
        ("ws_flow", "flow", f"L4 临时-流程-{suffix}"),
        ("ws_ds", "datasource", f"L4 临时-数据源-{suffix}"),
    ):
        if st.get(key, {}).get("id"):
            continue
        status, resp = api("POST", "/workspaces", {"name": name, "direction": direction,
                                                   "remark": "L4 E2E 临时空间，用后归档"},
                           token=token, idem=True, label=f"建空间 {direction}")
        st[key] = {"id": resp["data"]["id"], "name": name, "direction": direction,
                   "revision": resp["data"].get("revision")}
        # 分类
        _, cat = api("POST", f"/workspaces/{st[key]['id']}/categories",
                     {"name": f"默认分类-{direction}", "shared": False},
                     token=token, idem=True, label=f"建分类 {direction}")
        st[key]["category_id"] = cat["data"]["id"]
        save_state(st)
    save_state(st)
    print("空间:", {k: v["id"] for k, v in st.items() if isinstance(v, dict) and v.get("id")})


# ------------------------------------------------------- 阶段 2：PG 夹具 + 数据源
def s2_datasource() -> None:
    st, token = state(), admin()
    st["pg_schema"] = st.get("pg_schema") or ("l4_e2e_" + st["suffix"].lower())
    schema = st["pg_schema"]
    psql(f'CREATE SCHEMA IF NOT EXISTS {schema}', "建 schema")
    psql(f"DROP TABLE IF EXISTS {schema}.src_order", "清理源表")
    psql(f"DROP TABLE IF EXISTS {schema}.dst_order", "清理目标表")
    psql(f"CREATE TABLE {schema}.src_order (id text PRIMARY KEY, value numeric(12,2))", "建源表")
    psql(f"CREATE TABLE {schema}.dst_order (id text PRIMARY KEY, out numeric(12,2))", "建目标表")
    psql(f"INSERT INTO {schema}.src_order VALUES ('a1',-3.5),('a2',7.25),('a3',-11.0)", "灌 3 行")
    save_state(st)
    if st.get("ds", {}).get("id"):
        print("数据源已存在:", st["ds"]["id"])
        return
    body = {
        "name": f"L4-PG-{st['suffix']}", "type": "postgresql",
        "workspace_id": st["ws_ds"]["id"], "category_id": st["ws_ds"]["category_id"],
        "config": {"host": PG["host"], "port": PG["port"], "db_name": PG["db"],
                   "user": PG["user"], "schema": schema},
        "credentials": {"password": PG["password"]},
    }
    _, resp = api("POST", "/datasources", body, token=token, idem=True, label="建数据源")
    st["ds"] = {"id": resp["data"]["id"], "name": body["name"]}
    save_state(st)
    _, test = api("POST", f"/datasources/{st['ds']['id']}/test", {}, token=token,
                  idem=True, label="数据源探测")
    print("探测:", json.dumps(test.get("data"), ensure_ascii=False)[:300])


# --------------------------------------------------------------- 阶段 3：模型草稿
def model_payload(st: dict) -> dict:
    """图：start→input→vtable1→operator(expr: out=abs(value))→vtable2→output→end。

    算子节点用契约规范形状 `operator_ref={op,version}` + `param_values`；虚拟表用画布
    形状 `spec.columns`。算子往「本层下一张虚拟表」填值（§4.8.2），所以 vtable2 必须
    声明算子输入 + 输出列（id/value/out）。
    """
    def fld(name, biz, typ):
        return {"name": name, "business_name": biz, "type": typ}

    src_cols = [fld("id", "编号", "string"), fld("value", "金额", "float")]
    wide_cols = src_cols + [fld("out", "绝对值", "float")]
    nodes = [
        {"id": "n_start", "type": "start", "title": "开始", "sub": "订单来源", "x": 80, "y": 200,
         "w": 140, "h": 72, "spec": {"fields": [dict(c) for c in src_cols]}},
        {"id": "n_in", "type": "input", "title": "输入", "sub": "整单输入", "x": 260, "y": 200,
         "w": 140, "h": 72, "spec": {"fields": [dict(c) for c in src_cols]}},
        {"id": "n_v1", "type": "vtable", "title": "源表", "sub": "订单金额", "x": 440, "y": 200,
         "w": 140, "h": 72, "spec": {"columns": [dict(c) for c in src_cols]}},
        {"id": "n_op", "type": "operator", "title": "取绝对值", "sub": "expr: abs(value)",
         "x": 620, "y": 200, "w": 140, "h": 72,
         "spec": {"operator_ref": {"op": "expr", "version": 1},
                  "param_values": {"to": "out", "expr": "abs($.value)", "type": "float"}}},
        {"id": "n_v2", "type": "vtable", "title": "宽表", "sub": "含绝对值", "x": 800, "y": 200,
         "w": 140, "h": 72, "spec": {"columns": [dict(c) for c in wide_cols]}},
        {"id": "n_out", "type": "output", "title": "输出", "sub": "落库字段", "x": 980, "y": 200,
         "w": 140, "h": 72,
         "spec": {"fields": [fld("id", "编号", "string"), fld("out", "绝对值", "float")]}},
        {"id": "n_end", "type": "end", "title": "结束", "sub": "", "x": 1160, "y": 200,
         "w": 140, "h": 72, "spec": {}},
    ]
    chain = ["n_start", "n_in", "n_v1", "n_op", "n_v2", "n_out", "n_end"]
    edges = [{"id": f"e{i}", "from": a, "to": b, "label": "", "kind": "stream"}
             for i, (a, b) in enumerate(zip(chain, chain[1:]), 1)]
    return {"nodes": nodes, "edges": edges}


def s3_model() -> None:
    st, token = state(), admin()
    if st.get("model", {}).get("id"):
        # 已存在：按当前 draft_revision 重新保存图（验证 PUT 合并 + CAS），不再新建
        model = st["model"]
        graph = model_payload(st)
        _, head = api("GET", f"/models/{model['id']}", token=token, label="读模型头")
        model["draft_revision"] = head["data"]["draft_revision"]
        _, put = api("PUT", f"/models/{model['id']}",
                     {"expected_draft_revision": model["draft_revision"],
                      "desc": "L4 E2E：输入→源表→expr(abs)→宽表→输出",
                      "nodes": graph["nodes"], "edges": graph["edges"]},
                     token=token, idem=True, label="保存草稿")
        st["model"]["draft_revision"] = put["data"]["draft_revision"]
        for key in ("version", "operation_id", "build_id", "build_status"):
            st["model"].pop(key, None)
        save_state(st)
        print("模型已存在，已重存草稿:", st["model"])
        return
    graph = model_payload(st)
    body = {"workspace_id": st["ws_model"]["id"], "category_id": st["ws_model"]["category_id"],
            "name": f"L4 订单金额绝对值 {st['suffix']}",
            "desc": "L4 E2E：输入→源表→expr(abs)→宽表→输出", **graph}
    _, resp = api("POST", "/models", body, token=token, idem=True, label="建模型草稿")
    st["model"] = {"id": resp["data"]["id"], "draft_revision": resp["data"]["draft_revision"]}
    save_state(st)
    # 保存草稿（PUT 合并，验证幂等/CAS 语义）
    _, put = api("PUT", f"/models/{st['model']['id']}",
                 {"expected_draft_revision": st["model"]["draft_revision"],
                  "nodes": graph["nodes"], "edges": graph["edges"]},
                 token=token, idem=True, label="保存草稿")
    st["model"]["draft_revision"] = put["data"]["draft_revision"]
    save_state(st)
    print("模型:", st["model"])


# ------------------------------------------------ 阶段 3.5：独立确认人账号
APPROVER_NAME = "L4 独立确认人"
MODEL_ACTIONS = ["category.manage", "create", "delete", "publish", "read", "test", "update", "use"]
FLOW_ACTIONS = ["category.manage", "create", "delete", "publish", "read", "test", "update", "use"]


def _perm_revision(token: str) -> int:
    _, resp = api("GET", "/permissions", token=token, label="读权限版本")
    return int(resp["data"]["permission_revision"])


def ensure_approver() -> str:
    """建/复用第二个账号，并授予它在模型空间、流程空间的成员动作（含 publish）。

    发布门禁「申请人 ≠ 确认人」是服务端强校验（dfc/services/publication/gate.py），
    单账号环境完不成发布闭环，所以 E2E 必须有一个独立确认人。
    """
    st, token = state(), admin()
    perm = _perm_revision(token)
    data = api("GET", "/users?page=1&size=100", token=token, label="列账号")[1]["data"]
    items = data if isinstance(data, list) else (data.get("items") or [])
    row = next((u for u in items if u.get("account") == APPROVER["account"]), None)
    if row is None:
        _, resp = api("POST", "/users",
                      {"account": APPROVER["account"], "name": APPROVER_NAME,
                       "password": APPROVER["password"], "role": "normal",
                       "expected_permission_revision": perm},
                      token=token, idem=True, label="建确认人账号")
        row = resp["data"]
    uid = row["id"]
    st["approver"] = {"id": uid, "account": APPROVER["account"]}
    save_state(st)
    for ws_key, actions in (("ws_model", {"model": MODEL_ACTIONS}),
                            ("ws_flow", {"flow": FLOW_ACTIONS})):
        wid = (st.get(ws_key) or {}).get("id")
        if not wid:
            continue
        head = api("GET", f"/workspaces/{wid}", token=token, label=f"读空间 {ws_key}")[1]["data"]
        rev = int(head.get("member_revision") or 0)
        body = {"status": "active", "module_actions": actions,
                "note": "L4 E2E 独立确认人", "expected_permission_revision": perm}
        status, resp = api("PUT", f"/workspaces/{wid}/members/{uid}", body,
                           token=token, idem=True, if_match=f'"workspace-members-{rev}"',
                           label=f"加成员 {ws_key}", raise_on_error=False)
        if status == 409 and (resp.get("data") or {}).get("current_revision"):
            # permission_revision 是全局 CAS：期间任何权限变更都会让旧值失效，按服务端
            # 返回的 current_revision 重读重试一次。
            perm = _perm_revision(token)
            body["expected_permission_revision"] = perm
            api("PUT", f"/workspaces/{wid}/members/{uid}", body, token=token, idem=True,
                if_match=f'"workspace-members-{rev}"', label=f"加成员 {ws_key}(重试)")
    return TOK.get(APPROVER["account"]) or login(APPROVER["account"], APPROVER["password"])


# ------------------------------------------------------------- 阶段 4：模型发布
def _versions(token: str, model_id: str) -> list:
    _, resp = api("GET", f"/models/{model_id}/versions", token=token, label="列版本")
    data = resp["data"]
    return data if isinstance(data, list) else data.get("items") or []


def _op_state(token: str, op_id: str) -> dict:
    _, resp = api("GET", f"/publication-operations/{op_id}", token=token, label="查发布操作")
    return resp["data"]


def s4_publish_model() -> None:
    st, token = state(), admin()
    model = st["model"]
    if not model.get("version"):
        _, resp = api("POST", f"/models/{model['id']}/publish",
                      {"expected_draft_revision": model["draft_revision"],
                       "note": "L4 E2E 发布"},
                      token=token, idem=True, label="发布受理")
        data = resp["data"]
        model.update({"version": data["version"], "operation_id": data["operation_id"],
                      "build_id": data.get("build_id")})
        save_state(st)
    version = model["version"]
    row = wait_http(f"/models/{model['id']}/versions", token,
                    lambda r: any(i.get("version") == version and (
                        i.get("build_status") or i.get("status")) not in
                                  ("building", "pending", None)
                                  for i in (r["data"] if isinstance(r["data"], list)
                                            else r["data"].get("items") or [])),
                    label="等构建", timeout=240)
    items = row["data"] if isinstance(row["data"], list) else row["data"].get("items") or []
    row = next(i for i in items if i.get("version") == version)
    st["model"]["build_status"] = row.get("build_status")
    st["model"]["status"] = row.get("status")
    save_state(st)
    print("构建结果:", json.dumps({k: row.get(k) for k in
                                   ("version", "status", "build_status", "build_id")},
                                  ensure_ascii=False))
    # 版本行的构建结果看 `status`（building→built|failed|published），没有 build_status 字段
    if (row.get("build_status") or row.get("status")) not in ("succeeded", "built", "published"):
        raise SystemExit("构建未成功，停止：" + json.dumps(row, ensure_ascii=False)[:1200])
    # 灰度 → 人工确认（另一账号）→ promote
    op = _op_state(token, model["operation_id"])
    if op.get("phase") in ("building", "awaiting_grayscale", "grayscale"):
        _, g = api("POST", f"/models/{model['id']}/versions/{version}/grayscale",
                   {"operation_id": model["operation_id"],
                    "expected_state_revision": op["state_revision"], "block_limit": 1},
                   token=token, idem=True, label="模型灰度")
        print("灰度:", json.dumps(g.get("data"), ensure_ascii=False)[:400])
    op = _op_state(token, model["operation_id"])
    if op.get("phase") != "ready":
        approve_token = ensure_approver()
        _, a = api("POST", f"/models/{model['id']}/versions/{version}/approve",
                   {"operation_id": model["operation_id"],
                    "expected_state_revision": op["state_revision"],
                    "decision": "approve", "note": "L4 E2E 独立确认人"},
                   token=approve_token, idem=True, label="模型人工确认")
        print("确认:", json.dumps(a.get("data"), ensure_ascii=False)[:400])
    op = _op_state(token, model["operation_id"])
    if op.get("phase") != "completed":
        _, p = api("POST", f"/models/{model['id']}/versions/{version}/promote",
                   {"operation_id": model["operation_id"],
                    "expected_state_revision": op["state_revision"]},
                   token=token, idem=True, label="模型 promote")
        print("promote:", json.dumps(p.get("data"), ensure_ascii=False)[:400])
    _, head = api("GET", f"/models/{model['id']}", token=token, label="模型头")
    print("模型头:", json.dumps({k: head["data"].get(k) for k in
                                 ("id", "status", "version", "current_version", "draft_revision")},
                                ensure_ascii=False))


# ------------------------------------------------------------- 阶段 5：流程发布
def flow_payload(st: dict) -> tuple[list, list]:
    ds_id = st["ds"]["id"]
    model = st["model"]
    steps = [
        {"id": "s_read", "name": "抽取-源表", "kind": "extract", "x": 40, "y": 160,
         "read": {"ds_id": ds_id, "table": "l4_e2e_1205095217.src_order"}},
        {"id": "s_mdl", "name": "宽表计算", "kind": "transform", "x": 320, "y": 160,
         "model_ref": f"{model['id']}@{model['version']}"},
        {"id": "s_write", "name": "写回-目标表", "kind": "load", "x": 600, "y": 160,
         "write": {"ds_id": ds_id, "table": "l4_e2e_1205095217.dst_order",
                   "mode": "upsert",
                   "mapping": {"id": "id", "out": "out"},
                   "match_keys": ["id"], "update_columns": ["out"]}},
    ]
    edges = [{"from": "s_read", "to": "s_mdl", "role": "stream"},
             {"from": "s_mdl", "to": "s_write", "role": "stream"}]
    return steps, edges


def s5_flow() -> None:
    st, token = state(), admin()
    flow_id = (st.get("flow") or {}).get("id") or ("fl_l4_" + st["suffix"])
    steps, edges = flow_payload(st)
    head_status, head = api("GET", f"/flows/{flow_id}", token=token, label="读流程头",
                            expect=(200, 404), raise_on_error=False)
    if head_status == 200:
        rev = head["data"]["draft_revision"]
        _, put = api("PUT", f"/flows/{flow_id}",
                     {"expected_draft_revision": rev, "name": "L4 E2E 订单绝对值回写",
                      "steps": steps, "edges": edges, "max_chain": 8},
                     token=token, idem=True, label="保存流程草稿")
        draft = put["data"]["draft_revision"]
    else:
        _, created = api("POST", "/flows",
                         {"id": flow_id, "name": "L4 E2E 订单绝对值回写",
                          "workspace_id": st["ws_flow"]["id"],
                          "category_id": st["ws_flow"]["category_id"],
                          "steps": steps, "edges": edges, "max_chain": 8},
                         token=token, idem=True, label="建流程")
        draft = created["data"]["draft_revision"]
    st["flow"] = {"id": flow_id, "draft_revision": draft}
    save_state(st)
    _, check = api("POST", f"/flows/{flow_id}/validate", {}, token=token, label="流程校验")
    print("校验:", json.dumps(check.get("data"), ensure_ascii=False)[:600])
    if not check["data"].get("ok"):
        raise SystemExit("流程校验未通过，停止")
    _, rel = api("POST", f"/flows/{flow_id}/release",
                 {"expected_draft_revision": draft, "note": "L4 E2E 流程发布"},
                 token=token, idem=True, label="流程发布受理")
    release = rel["data"]["release"]
    op_id = rel["data"]["publication_operation_id"]
    st["flow"].update({"release": release, "operation_id": op_id})
    save_state(st)
    print("发布受理:", json.dumps({k: rel["data"].get(k) for k in
                                  ("release", "build_status", "promoted_at",
                                   "publication_operation_id")}, ensure_ascii=False))
    op = _op_state(token, op_id)
    print("op:", json.dumps({k: op.get(k) for k in ("phase", "state_revision")},
                            ensure_ascii=False))
    if op.get("phase") in ("building", "awaiting_grayscale", "grayscale"):
        _, g = api("POST", f"/flows/{flow_id}/releases/{release}/grayscale",
                   {"operation_id": op_id, "expected_state_revision": op["state_revision"],
                    "block_limit": 1}, token=token, idem=True, label="流程灰度")
        print("灰度:", json.dumps(g.get("data"), ensure_ascii=False)[:400])
    op = _op_state(token, op_id)
    if op.get("phase") != "ready":
        approve_token = ensure_approver()
        _, a = api("POST", f"/flows/{flow_id}/releases/{release}/approve",
                   {"operation_id": op_id, "expected_state_revision": op["state_revision"],
                    "decision": "approve", "note": "L4 E2E 独立确认人（流程）"},
                   token=approve_token, idem=True, label="流程人工确认")
        print("确认:", json.dumps(a.get("data"), ensure_ascii=False)[:400])
    op = _op_state(token, op_id)
    if op.get("phase") != "completed":
        _, p = api("POST", f"/flows/{flow_id}/releases/{release}/promote",
                   {"operation_id": op_id, "expected_state_revision": op["state_revision"]},
                   token=token, idem=True, label="流程 promote")
        print("promote:", json.dumps(p.get("data"), ensure_ascii=False)[:400])
    _, fh = api("GET", f"/flows/{flow_id}", token=token, label="流程头")
    print("流程头:", json.dumps({k: fh["data"].get(k) for k in
                                 ("id", "status", "release", "draft_revision",
                                  "promoted_at", "publication_operation_id")},
                                ensure_ascii=False))
    st["flow"]["current_release"] = fh["data"].get("release")
    save_state(st)


# --------------------------------------------------- 阶段 6：调度配置 + 触发执行
def s6_run() -> None:
    st, token = state(), admin()
    flow_id = st["flow"]["id"]
    _, lst = api("GET", f"/schedule?flow={flow_id}", token=token, label="读排期")
    rows = lst["data"] if isinstance(lst["data"], list) else lst["data"].get("items") or []
    rev = (rows[0]["revision"] if rows else 0)
    _, sch = api("PUT", f"/flows/{flow_id}/schedule",
                 {"enabled": True, "cron": "*/3 * * * *"},
                 token=token, if_match=f'"schedule-{rev}"', idem=True, label="配置调度")
    print("调度:", json.dumps(sch["data"], ensure_ascii=False))
    _, lst2 = api("GET", f"/schedule?flow={flow_id}", token=token, label="回读排期")
    print("排期行:", json.dumps((lst2["data"] or [{}])[0], ensure_ascii=False)[:600])
    st["schedule"] = {"revision": sch["data"].get("revision"),
                      "next_run": sch["data"].get("next_run"),
                      "etag": f'"schedule-{sch["data"].get("revision")}"'}
    save_state(st)

    run_body = {"note": "L4 E2E 手动触发"}
    _, run = api("POST", f"/flows/{flow_id}/run", run_body, token=token, idem=True,
                 label="触发执行")
    exec_id = run["data"]["id"]
    print("执行受理:", json.dumps({k: run["data"].get(k) for k in
                                  ("id", "flow_id", "status", "release", "trigger",
                                   "created_at", "started_at")}, ensure_ascii=False))
    st["execution"] = {"id": exec_id, "release": run["data"].get("release")}
    save_state(st)
    # 幂等：同一 Idempotency-Key 重放不应产生第二个执行
    key = str(uuid.uuid4())
    _, r1 = api("POST", f"/flows/{flow_id}/run", run_body, token=token,
                idem_key=key, label="触发执行(幂等键)")
    _, r2 = api("POST", f"/flows/{flow_id}/run", run_body, token=token,
                idem_key=key, label="重放同一幂等键")
    same = r1["data"]["id"] == r2["data"]["id"]
    print("幂等重放:", "同一执行 " + r1["data"]["id"] if same else
          f"不同执行 {r1['data']['id']} vs {r2['data']['id']}")
    st["replay"] = {"same": same, "id1": r1["data"]["id"], "id2": r2["data"]["id"]}
    save_state(st)

    row = wait_http(f"/executions/{exec_id}", token,
                    lambda r: (r or {}).get("data", {}).get("summary", {})
                    .get("status") in ("succeeded", "failed", "stopped"),
                    label="等执行结束", timeout=180, every=2)
    data = row["data"]
    print("执行摘要:", json.dumps(data.get("summary"), ensure_ascii=False))
    for step in data.get("steps") or []:
        print("  step:", json.dumps({k: step.get(k) for k in
                                     ("id", "name", "status", "rows", "blocks_out",
                                      "worker", "cost_ms", "fail_reason")},
                                    ensure_ascii=False))
    st["execution"]["status"] = (data.get("summary") or {}).get("status")
    st["execution"]["steps"] = [{k: step.get(k) for k in
                                  ("id", "name", "status", "rows", "worker", "cost_ms")}
                                 for step in (data.get("steps") or [])]
    save_state(st)
    if st["execution"]["status"] != "succeeded":
        raise SystemExit("执行未成功，停止")


# --------------------------------------- 阶段 6b：等执行结束 + 幂等重放验证
def s6b_wait() -> None:
    st, token = state(), admin()
    exec_id = st["execution"]["id"]
    row = wait_http(f"/executions/{exec_id}", token,
                    lambda r: ((r or {}).get("data", {}).get("summary") or {})
                    .get("status") in ("succeeded", "failed", "stopped"),
                    label="等执行结束", timeout=240, every=2)
    data = row["data"]
    print("执行摘要:", json.dumps(data.get("summary"), ensure_ascii=False))
    for step in data.get("steps") or []:
        print("  step:", json.dumps({k: step.get(k) for k in
                                     ("id", "name", "status", "rows", "blocks_out",
                                      "worker", "cost_ms", "fail_reason")},
                                    ensure_ascii=False))
    st["execution"]["status"] = (data.get("summary") or {}).get("status")
    st["execution"]["steps"] = [{k: step.get(k) for k in
                                 ("id", "name", "status", "rows", "worker", "cost_ms")}
                                for step in (data.get("steps") or [])]
    save_state(st)

    flow_id = st["flow"]["id"]
    key = str(uuid.uuid4())
    _, r1 = api("POST", f"/flows/{flow_id}/run", {"note": "L4 E2E 幂等重放"},
                token=token, idem_key=key, label="触发执行(幂等键)")
    _, r2 = api("POST", f"/flows/{flow_id}/run", {"note": "L4 E2E 幂等重放"},
                token=token, idem_key=key, label="重放同一幂等键")
    same = r1["data"]["id"] == r2["data"]["id"]
    print("幂等重放:", ("同一执行 " + r1["data"]["id"]) if same
          else f"不同执行 {r1['data']['id']} vs {r2['data']['id']}")
    st["replay"] = {"same": same, "id1": r1["data"]["id"], "id2": r2["data"]["id"]}
    save_state(st)
    if not same:
        raise SystemExit("幂等重放未命中同一执行")


STAGES = {"s1": s1_spaces, "s2": s2_datasource, "s3": s3_model, "s35": ensure_approver,
          "s4": s4_publish_model, "s5": s5_flow, "s6": s6_run, "s6b": s6b_wait}

if __name__ == "__main__":
    names = sys.argv[1:] or ["s1"]
    for name in names:
        print(f"==> {name}")
        STAGES[name]()
