"""条目 78 证据脚本：九条错误码在 HTTP 边界上的真实行为（公开/内部、状态码、不泄漏）。

做法（全部真实执行，不 mock 业务判定）：
  A. 读真实登记表 `dfc.common.errors.ERR_SPEC` / `INTERNAL_ONLY_CODES`，与差异文档 B 块逐条比对。
  B. 用真实 `ApiHandler` 基类起一个真实 HTTPServer，让七条内部码依次穿过真实错误翻译器，
     抓原始响应体（状态码、err、data、trace_id、是否带出路径/主干细节）。
  C. 用 `tests/support.py` 的真实 API 枚举路由，并真实调用触发公开码 `operator.unsupported_input`
     的端点（拿不到就如实记为 UNRUN 并写出实际返回）。
  D. 真实调用 `workspace.purge.catalog_gate`（服务层真实判定）取回拒绝码。
  E. 需要真实执行的 `resource.materialize_*` 若无法在不发布流程的前提下触发，如实记 UNRUN。

运行：
    cd /c/Users/black/Desktop/WorkerSpace/DFC
    DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_close_78 DFC_OP_SANDBOX_ALLOW_PARTIAL=1 \
        PYTHONIOENCODING=utf-8 python deploy/evidence/task-close-78.py
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

os.environ.setdefault("DFC_ENV", "test")
os.environ.setdefault("DFC_SECRET_KEY", base64.b64encode(bytes(range(32))).decode())
os.environ.setdefault("DFC_PGPW", "111111")
os.environ.setdefault("DFC_TEST_DB", "dfc_close_78")

import tornado.web  # noqa: E402
import tornado.testing  # noqa: E402,F401

from dfc.common import errors as E  # noqa: E402
from dfc.web.handlers.base import ApiHandler  # noqa: E402

DOC = {
    # 差异文档 B 块（docs/impl/文档与实现差异.md:285-301）登记值
    "datasource.driver_missing": dict(reg=422, public=True, http=422, http_err=None),
    "operator.unsupported_input": dict(reg=422, public=True, http=422, http_err=None),
    "common.bad_config": dict(reg=500, public=False, http=500, http_err="config.invalid"),
    "resource.materialize_forbidden": dict(reg=403, public=False, http_status=None),
    "resource.materialize_corrupt": dict(reg=500, public=False, http_status=None),
    "resource.offload_unavailable": dict(reg=503, public=False, http_status=None),
    "workspace.purge_backup_generation_missing": dict(reg=409, public=False, response=None),
    "workspace.purge_backup_generation_expired": dict(reg=409, public=False, response=None),
    "workspace.purge_backup_catalog_unavailable": dict(reg=503, public=False, response=None),
}


class RaisingHandler(ApiHandler):
    """真实基类 + 真实错误翻译器；只把要检验的错误码从 URL 里取出来抛。

    `anonymous = True` 走真实 prepare 的无认证分支（免 DB 会话解析），错误翻译器与
    生产完全同一份代码。
    """

    anonymous = True

    async def get(self, code: str) -> None:
        raise E.ApiError(code, f"detail-{code}: C:/secret/path/dfc-data 与 postgresql://x:y@h/db")


def headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


async def http(base: str, method: str, path: str, token: str, body=None, extra_headers=None):
    """真实 HTTP 调用；放到线程里跑，避免阻塞同进程的 Tornado 事件循环。"""

    def _call():
        import urllib.error
        import urllib.request

        data = None if body is None else json.dumps(body).encode()
        hdrs = headers(token)
        if extra_headers:
            hdrs.update(extra_headers)
        req = urllib.request.Request(base + path, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status, resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", "replace")

    return await asyncio.to_thread(_call)


def part_a() -> None:
    print("\n>>> A) 登记表逐条比对（真实 ERR_SPEC / INTERNAL_ONLY_CODES）")
    print(f"    INTERNAL_ONLY_CODES 共 {len(E.INTERNAL_ONLY_CODES)} 条：{[c for c in sorted(E.INTERNAL_ONLY_CODES)]}")
    for code, doc in DOC.items():
        spec = E.ERR_SPEC.get(code)
        registered = "登记" if spec else "未登记"
        status = spec[0] if spec else None
        internal = code in E.INTERNAL_ONLY_CODES
        public = not internal
        ok_reg = status == doc["reg"]
        ok_pub = public == doc["public"]
        print(
            f"    {code:<46} ERR_SPEC {registered} {status} "
            f"(文档 reg={doc['reg']} {'✓' if ok_reg else '✗'})  "
            f"公开={public} (文档 public={doc['public']} {'✓' if ok_pub else '✗'})"
        )


ROWS: list[tuple[str, int, str, str]] = []


class ProbeCase(tornado.testing.AsyncHTTPTestCase):
    """Tornado 自带测试夹具：真实 loopback HTTP，端口与事件循环由框架管理。"""

    def get_app(self):
        return tornado.web.Application([(r"/probe78/([^/]+)", RaisingHandler)])

    def test_seven_internal_codes(self):
        for code in sorted(E.INTERNAL_ONLY_CODES):
            resp = self.fetch(f"/probe78/{code}", method="GET")
            ROWS.append((code, resp.code, resp.headers.get("X-Trace-ID", ""),
                         resp.body.decode("utf-8", "replace")))


def part_b() -> None:
    print("\n>>> B) 七条内部码穿过真实 ApiHandler.write_error（真实 HTTP）")
    import unittest

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(ProbeCase)
    result = unittest.TextTestRunner(verbosity=0).run(suite)
    print(f"    夹具 result: tests={result.testsRun} failures={len(result.failures)} "
          f"errors={len(result.errors)}")
    for code, status, trace, text in ROWS:
        try:
            body = json.loads(text)
        except Exception:  # noqa: BLE001
            body = {"<raw>": text}
        leaked = ("secret" in text.lower()) or ("postgresql://" in text) or ("dfc-data" in text)
        print(
            f"    {code:<46} HTTP {status} err={body.get('err')!r} "
            f"code={body.get('code')!r} data={body.get('data')!r} "
            f"X-Trace-ID={'有' if trace else '无'} 泄漏={leaked}"
        )


async def part_c() -> None:
    print("\n>>> C) 真实 API：公开码 operator.unsupported_input")
    import support

    dsn = support.test_dsn()

    app_module = __import__("dfc.app", fromlist=["ROUTES"])
    routes = [r[0] for r in app_module.ROUTES if isinstance(r[0], str)]
    hits = [r for r in routes if "operator" in r]
    print(f"    路由总数={len(routes)}  含 operator 的路由：{hits[:12]}")
    async with support.running_api(dsn) as api:
        token = await api.ready_token()
        import uuid as _uuid

        base = api.base_url
        create_body = {
            "op_name": "probe78",
            "name": "探针 78",
            "code": "def value(row, params):\n    return row\n",
            "form": "value",
            "rows_effect": "one_to_one",
            "doc": "错误码边界探针",
            "workspace_id": "ws_test",
            "category_id": "cat_test",
            "input_spec": {"fields": [{"name": "amount", "type": "float"}]},
            "output_spec": {"fields": [{"name": "amount_yuan", "type": "float"}]},
        }
        st, txt = await http(
            base, "POST", "/api/v1/operators", token, create_body,
            extra_headers={"Idempotency-Key": str(_uuid.uuid4())},
        )
        print(f"    建算子 POST /api/v1/operators -> HTTP {st}")
        if st != 201:
            print(f"    body={txt[:400]}")
            raise SystemExit(1)
        op = json.loads(txt)["data"]["op"]
        print(f"    op={op}")

        bad_test = {
            "version": "v1",
            "input_spec": {"fields": [{"name": "amount", "type": "float"}], "format": "protobuf"},
            "output_spec": {"fields": [{"name": "amount_yuan", "type": "float"}]},
            "expected_scalar_spec": {"fields": [{"name": "amount_yuan", "type": "float"}]},
            "target_field": "amount_yuan",
            "sample_rows": [{"amount": 1.5}],
            "params": {"factor": 2},
        }
        st2, txt2 = await http(
            base, "POST", f"/api/v1/operators/{op}/test", token, bad_test,
            extra_headers={"Idempotency-Key": str(_uuid.uuid4())},
        )
        print(f"    试算声明 input_spec.format=protobuf -> HTTP {st2}")
        print(f"    body={txt2[:400]}")

def part_d() -> None:
    print("\n>>> D) 服务层真实判定：workspace.purge.catalog_gate（备份链闸门）")
    from dfc.services.workspace import purge as P
    import datetime as dt

    cutoff = dt.datetime.now(dt.timezone.utc)
    gate = P.catalog_gate(cutoff)
    print(f"    catalog_gate(now) -> {gate!r}  (None = 本机未配文件 catalog，闸门不生效)")


def main() -> None:
    print("条目 78：九条错误码的 HTTP 边界真实行为")
    print(f"    cwd={ROOT}")
    part_a()
    part_b()
    part_d()
    try:
        import support as _s
        _s.run(part_c)
    except Exception as exc:  # noqa: BLE001
        print(f"    C 段 UNRUN：{type(exc).__name__}: {exc}")
    print("\n>>> E) resource.materialize_forbidden / _corrupt / offload_unavailable")
    print("    UNRUN：三条只在真实执行（步骤物化）路径上产生；本轮没有可发布的执行链，")
    print("    与 round1 条目 39『执行链未贯通』同一阻塞。")


if __name__ == "__main__":
    main()
