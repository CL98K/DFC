"""真实浏览器取证：vtable「结构定义」表头是否含 字段名/类型/含义/默认值/样例/可空。

步骤：API 登录取 token -> 用 add_init_script 预置 localStorage.dfc_token ->
直接打开 /models/{id} -> 点画布上的虚拟表节点 -> 截取「结构定义」卡片。
只读，不写业务数据（建一个临时模型草稿用于演示，结束时保留，不做发布）。
"""
from __future__ import annotations

import asyncio
import json
import sys
import urllib.request
from pathlib import Path

from playwright.async_api import async_playwright

API = "http://127.0.0.1:8899/api/v1"
UI = "http://localhost:5173"
OUT = Path(r"C:\Users\black\Desktop\WorkerSpace\DFC\deploy\evidence\ui-vtable-struct-head")
OUT.mkdir(parents=True, exist_ok=True)
CHROME = r"C:\Program Files\Google\Chrome\Application\chrome.exe"

logs: list[str] = []


def note(msg: str) -> None:
    logs.append(str(msg))
    print(msg, flush=True)


def call(method: str, path: str, body=None, token=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(API + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = json.loads(r.read() or b"{}")
            return r.status, raw.get("data", raw)
    except urllib.error.HTTPError as exc:
        raw = json.loads(exc.read() or b"{}")
        return exc.code, raw.get("data", raw)


def prepare_model() -> tuple[str, str]:
    st, res = call("POST", "/auth/login", {"account": "admin", "password": "111111"})
    note(f"login -> {st}")
    if st != 200:
        raise SystemExit(f"login failed: {st} {res}")
    token = res["token"]

    st, ws = call("GET", "/workspaces", token=token)
    items = ws["items"] if isinstance(ws, dict) else ws
    note(f"workspaces -> {st} n={len(items)}")
    workspace_id = items[0]["id"]

    st, cats = call("GET", f"/workspaces/{workspace_id}/categories", token=token)
    cats_items = cats["items"] if isinstance(cats, dict) else cats
    note(f"categories -> {st} n={len(cats_items)}")
    category_id = cats_items[0]["id"]

    nodes = [
        {
            "id": "n_ds",
            "type": "datasource",
            "name": "数据源",
            "position": {"x": 80, "y": 160},
            "spec": {},
        },
        {
            "id": "n_vt",
            "type": "vtable",
            "name": "客户宽表",
            "position": {"x": 360, "y": 160},
            "spec": {
                "fields": [
                    {
                        "name": "customer_id",
                        "type": "string",
                        "business_name": "客户编号",
                        "default": "",
                        "sample": "C0001",
                        "nullable": False,
                        "key": True,
                    },
                    {
                        "name": "amount",
                        "type": "float64",
                        "business_name": "成交金额",
                        "default": "0",
                        "sample": "1299.50",
                        "nullable": True,
                        "key": False,
                    },
                ],
                "columns": ["customer_id", "amount"],
                "pk_index": {"columns": ["customer_id"], "type": "lookup",
                             "indexes": [{"columns": ["customer_id"]},
                                         {"columns": ["amount"]}]},
                "cleaning": {},
                "source": {},
                "note": "",
            },
        },
    ]
    edges = [{"from": "n_ds", "to": "n_vt"}]
    body = {
        "workspace_id": workspace_id,
        "category_id": category_id,
        "name": f"UI取证-结构定义-{int(asyncio.get_event_loop().time())}",
        "desc": "仅用于核实虚拟表结构定义表头",
        "nodes": nodes,
        "edges": edges,
    }
    st, res = call("POST", "/models", body, token=token, headers={"Idempotency-Key": _uuid4()})
    note(f"create model -> {st}")
    if st not in (200, 201):
        raise SystemExit(f"create model failed: {st} {json.dumps(res, ensure_ascii=False)[:800]}")
    return token, res["id"]


def _uuid4() -> str:
    import uuid

    return str(uuid.uuid4())


async def main() -> int:
    token, model_id = prepare_model()
    note(f"model_id={model_id}")

    async with async_playwright() as p:
        browser = await p.chromium.launch(executable_path=CHROME, headless=True)
        ctx = await browser.new_context(viewport={"width": 1680, "height": 1000})
        await ctx.add_init_script(
            "try{localStorage.setItem('dfc_token', %s)}catch(e){}" % json.dumps(token)
        )
        page = await ctx.new_page()
        page.on("pageerror", lambda e: note(f"[pageerror] {e}"))

        url = f"{UI}/models/{model_id}"
        await page.goto(url, wait_until="networkidle")
        await page.wait_for_timeout(2500)
        note(f"opened {page.url}")
        await page.screenshot(path=str(OUT / "01-model-detail.png"), full_page=True)

        # 点击画布中的虚拟表节点
        clicked = False
        for sel in ("text=客户宽表", ".vue-flow__node", "[data-node-id='n_vt']", "text=客户宽表"):
            try:
                loc = page.locator(sel).first
                if await loc.count():
                    await loc.click(timeout=5000)
                    clicked = True
                    note(f"clicked {sel}")
                    break
            except Exception as exc:  # noqa: BLE001
                note(f"click {sel} failed: {exc}")
        await page.wait_for_timeout(1500)
        await page.screenshot(path=str(OUT / "02-node-selected.png"), full_page=True)

        text = await page.inner_text("body")
        note("---- headers present? ----")
        for w in ("结构定义", "字段名", "类型", "含义", "默认值", "样例", "可空", "主键"):
            note(f"{w}: {'YES' if w in text else 'NO'}")

        # 尝试精确截取结构定义卡片
        try:
            card = page.locator("section.cfg-card", has_text="结构定义").first
            if await card.count():
                await card.screenshot(path=str(OUT / "03-struct-card.png"))
                note("captured 03-struct-card.png")
                thead = await card.locator("thead tr").first.inner_text()
                note(f"thead = {thead!r}")
        except Exception as exc:  # noqa: BLE001
            note(f"card capture failed: {exc}")

        (OUT / "page-text.txt").write_text(text, encoding="utf-8")
        await browser.close()

    (OUT / "log.txt").write_text("\n".join(logs), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
