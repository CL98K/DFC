"""W-SETTINGS-NAV 的浏览器级 e2e：全局在线直接改 / 仅安全状态 / 需重启 / 按权限禁用。

口径来源 `docs/design/测试与验收.md:299`：
    全局在线直接改；TLS/DSN/NATSseed/keyring/host/port/debug/HSTS/路径/PG池/本机监管/
    备份参数仅安全状态/来源/需重启，秘密原值不回显。quota、资源/源/flow/schedule/user/
    workspace导航原模块不复制；8MiB/WS/解析队列/安全边界不变普通开关……

约定（与仓库存量测试一致：本文件**不需要数据库**）：
- 服务 `web/dist`（真构建产物）而不是 vite dev：静态服务 + history 回落（前端是
  `createWebHistory`，`/settings` 不是文件路径，必须回 `index.html`，否则直接 404）。
- `/api/v1/**` 全部在本进程打桩，不连真后端、不碰开发库 `dfc`，因此不请求 `api_db` /
  `migrated_dsn` 夹具。
- chromium 走本机 Chrome 通道（`channel="chrome"`）：沙箱里默认 launcher 的下载不可用。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import http.server
import json
import sys
import threading
import urllib.parse
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DIST = REPO_ROOT / "web" / "dist"
TOKEN = "tk_settings_nav_e2e"

SUPER_USER = {
    "id": "u-super",
    "account": "lead",
    "name": "探针超管",
    "role": "super",
    "role_title": "超级管理员",
    "dept": "平台",
    "must_change_password": False,
}

OPERATOR_USER = {
    "id": "u-ops",
    "account": "ops",
    "name": "只读运维",
    "role": "operator",
    "role_title": "运维",
    "dept": "平台",
    "must_change_password": False,
}

#: 契约 §9.7：权限载荷是 16 个模块布尔；super 角色 `can()` 直接短路为 true，
#: 模块布尔只用于「只读角色」那一例（operator 全关 ⇒ 设置页只读）。
MODULE_IDS = [
    "datasource",
    "model",
    "operator",
    "lineage",
    "resource",
    "flow",
    "execution_log",
    "runtime_monitor",
    "overview",
    "bus",
    "node",
    "alert",
    "workspace",
    "identity",
    "audit",
    "settings",
]


def _modules(*, enabled: bool) -> dict:
    return {module_id: enabled for module_id in MODULE_IDS}


PERMS_SUPER = {
    "permission_revision": 11,
    "module_ids": MODULE_IDS,
    "roles": [
        {"key": "super", "name": "超级管理员", "modules": _modules(enabled=True)},
        {"key": "operator", "name": "运维", "modules": _modules(enabled=True)},
    ],
}

#: operator 全模块关闭 ⇒ `can('identity.manage','maintenance')` 必须为 false，页面只读
PERMS_READONLY = {
    "permission_revision": 11,
    "module_ids": MODULE_IDS,
    "roles": [
        {"key": "super", "name": "超级管理员", "modules": _modules(enabled=True)},
        {"key": "operator", "name": "运维", "modules": _modules(enabled=False)},
    ],
}

CATALOG_KEYS = [
    {
        "key": "block_rows",
        "label": "块行数",
        "category": "数据块",
        "type": "int",
        "unit": "行",
        "default": 100000,
        "min": 1000,
        "max": 500000,
        "editable": True,
        "restart_required": False,
        "sensitive": False,
        "description": "单个分块最多容纳的行数。",
        "effect": "下一个分块生效",
    },
    {
        "key": "gc_interval_sec",
        "label": "清理间隔",
        "category": "清理",
        "type": "int",
        "unit": "秒",
        "default": 3600,
        "min": 60,
        "max": 86400,
        "editable": True,
        "restart_required": True,
        "sensitive": False,
        "description": "后台清理的轮询间隔。",
        "effect": "重启后生效",
    },
    {
        "key": "nats_seed",
        "label": "总线种子",
        "category": "通道密钥",
        "type": "enum",
        "options": ["primary", "secondary"],
        "editable": True,
        "restart_required": False,
        "sensitive": True,
        "description": "消息总线的种子来源。",
        "effect": "重启后生效",
    },
]

CATALOG = {
    "revision": 3,
    "etag": '"setting-3"',
    "effective_at": "2026-11-29 00:00:00",
    "keys": CATALOG_KEYS,
    "items": CATALOG_KEYS,
}

#: 值里故意混入一个**目录里没有**的连接串：页面不得渲染它（秘密原值不回显 + 按目录渲染）
SETTINGS = {
    "block_rows": 100000,
    "gc_interval_sec": 3600,
    "nats_seed": "primary",
    "pg_dsn": "postgres://dfc:s3cr3t@10.0.0.9:5432/dfc",
    "updated_at": "2026-11-28 08:45:50",
    "updated_by": "system",
    "revision": 3,
    "etag": '"setting-3"',
    "effective_at": "2026-11-29 00:00:00",
}


def _envelope(data):
    return {"code": 0, "message": "ok", "data": data}


class _DistHandler(http.server.SimpleHTTPRequestHandler):
    """托管 `web/dist`；非文件路径回落到 `index.html`（`createWebHistory` 需要）。"""

    def log_message(self, fmt, *args):  # noqa: A003 - 静音，避免污染 pytest 输出
        pass

    def do_GET(self):  # noqa: N802 - 覆盖基类
        path = urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
        if path.startswith("/api/"):
            # API 全部由 context.route 打桩；走到这里说明桩没命中，直接失败而不是给 HTML
            self.send_error(502, "api stub missing")
            return
        target = Path(self.directory) / path.lstrip("/")
        if path in ("", "/") or not target.is_file():
            self.path = "/index.html"
        return super().do_GET()


@pytest.fixture(scope="module")
def site():
    index = DIST / "index.html"
    assert index.is_file(), f"缺少构建产物 {index}（先 npm run build）"
    handler = functools.partial(_DistHandler, directory=str(DIST))
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


@pytest.fixture(scope="module")
def browser():
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:  # pragma: no cover - 环境缺依赖时给出可读原因
        pytest.fail("缺少 playwright：pip install playwright")
    # Windows 上 `sync_playwright()` 要用 ProactorEventLoop 起 driver 子进程；
    # 同进程其它用例（tests/support.py:490、test_wire_budget 等）会把全局策略改成
    # SelectorEventLoop，导致整包跑时 `NotImplementedError: _make_subprocess_transport`。
    # 这里临时换成 Proactor，跑完还原，避免影响后续依赖 Selector 的 tornado 用例。
    saved_policy = asyncio.get_event_loop_policy()
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    try:
        pw_ctx = sync_playwright().start()
        try:
            instance = pw_ctx.chromium.launch(channel="chrome", headless=True)
        except Exception as exc:  # pragma: no cover - 环境问题
            pytest.fail(f"缺少 chrome 通道：{exc}")
        try:
            yield instance
        finally:
            instance.close()
            pw_ctx.stop()
    finally:
        asyncio.set_event_loop_policy(saved_policy)


@contextlib.contextmanager
def open_settings(browser, site_url, *, user=None, permissions=None, settings=None, catalog=None):
    """打开 `/settings`，把会话与设置接口全部打桩；产出 (page, pageerrors)。"""
    payloads = {
        "/api/v1/auth/me": _envelope(user or SUPER_USER),
        "/api/v1/permissions": _envelope(permissions or PERMS_SUPER),
        "/api/v1/settings": _envelope(SETTINGS if settings is None else settings),
        "/api/v1/settings/catalog": _envelope(CATALOG if catalog is None else catalog),
    }
    context = browser.new_context(viewport={"width": 1440, "height": 1000})
    context.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(TOKEN)})")

    def route_api(route):
        path = urllib.parse.urlsplit(route.request.url).path
        body = payloads.get(path, _envelope({}))
        route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps(body, ensure_ascii=False),
        )

    context.route("**/api/v1/**", route_api)
    page = context.new_page()
    pageerrors: list[str] = []
    page.on("pageerror", lambda exc: pageerrors.append(str(exc)))
    page.goto(f"{site_url}/settings", wait_until="domcontentloaded")
    page.wait_for_selector(".page-title", timeout=15000)
    try:
        yield page, pageerrors
    finally:
        context.close()


def field(page, key):
    """按目录键定位一个字段（`<el-form-item>` 里 `.field-key` 显示 key）。"""
    return page.locator(".el-form-item").filter(has=page.locator(".field-key", has_text=key))


def wait_fields(page, count):
    page.wait_for_function(
        "n => document.querySelectorAll('.field-key').length === n", arg=count, timeout=15000
    )


def test_catalog_groups_tags_and_secret_not_rendered(browser, site):
    """全局在线直接改 + 需重启/敏感标记跟着目录走 + 秘密原值不回显。"""
    with open_settings(browser, site) as (page, pageerrors):
        wait_fields(page, 3)
        assert page.locator(".page-title").inner_text().strip() == "系统设置"

        # 分组按目录 category 呈现（目录顺序即服务端顺序）
        # 分类属 UI 分组、接口契约未枚举取值：块行数/体积/时延归「数据块」，
        # 链深度归「血缘」，灰度与人工确认归「发布」（见 setting.py::CATALOG_META）。
        # 表单之后跟着一张纯展示的「PostgreSQL 归档（只读）」观测卡
        # （Settings.vue 渲染 pg_archive 观测量，无输入控件、不参与可编辑目录）。
        assert [t.strip() for t in page.locator(".card-title").all_inner_texts()] == [
            "数据块",
            "清理",
            "通道密钥",
            "PostgreSQL 归档（只读）",
        ]

        # 「需重启」「敏感」只出现在对应字段上，普通字段两者都没有
        assert field(page, "gc_interval_sec").locator(".field-tag").inner_text().strip() == "需重启"
        assert "warn" not in (
            field(page, "gc_interval_sec").locator(".field-tag").get_attribute("class") or ""
        )
        assert field(page, "nats_seed").locator(".field-tag").inner_text().strip() == "敏感"
        assert "warn" in (
            field(page, "nats_seed").locator(".field-tag").get_attribute("class") or ""
        )
        assert field(page, "block_rows").locator(".field-tag").count() == 0

        # 全局在线直接改：有写权限即可编辑，保存按钮在
        assert field(page, "block_rows").locator("input").is_enabled()
        assert page.get_by_role("button", name="保存改动").count() == 1

        # 元数据与说明
        meta_text = page.locator(".meta-card").inner_text()
        assert "可以编辑" in meta_text
        assert "业务键 3" in meta_text
        assert "未取到保存令牌" not in meta_text
        assert page.locator(".read-note").inner_text().strip() == "只提交改动过的键；越界由服务端判定。"

        # 秘密原值不回显：目录里没有的 pg_dsn 不渲染，值也不出现在页面文本里
        body_text = page.locator("body").inner_text()
        assert "postgres://dfc:s3cr3t@10.0.0.9:5432/dfc" not in body_text
        assert page.locator(".field-key", has_text="pg_dsn").count() == 0

        assert pageerrors == []


def test_readonly_role_cannot_edit(browser, site):
    """按权限禁用：`identity.manage` 只有 read ⇒ 不渲染保存，控件全禁用。"""
    with open_settings(browser, site, user=OPERATOR_USER, permissions=PERMS_READONLY) as (
        page,
        pageerrors,
    ):
        wait_fields(page, 3)
        assert page.get_by_role("button", name="保存改动").count() == 0
        assert page.get_by_role("button", name="撤销改动").is_disabled()
        assert field(page, "block_rows").locator("input").is_disabled()
        assert field(page, "gc_interval_sec").locator("input").is_disabled()
        # 无写权限时连「待保存」计数都不出现
        assert page.locator(".pill.warn").count() == 0
        assert pageerrors == []


def test_edit_marks_unsaved_count_and_can_undo(browser, site):
    """全局在线直接改：改一项立刻出现待保存计数、保存可用，撤销后归零。"""
    with open_settings(browser, site) as (page, pageerrors):
        wait_fields(page, 3)
        box = field(page, "block_rows").locator("input")
        assert box.input_value().replace(",", "") == "100000"
        box.fill("2000")
        box.press("Enter")

        page.wait_for_function(
            "() => document.body.innerText.includes('待保存 1 项')", timeout=10000
        )
        assert "保存改动（1）" in page.locator(".page-actions").inner_text()
        assert page.get_by_role("button", name="保存改动（1）").is_enabled()

        page.get_by_role("button", name="撤销改动").click()
        page.wait_for_function(
            "() => !document.body.innerText.includes('待保存')", timeout=10000
        )
        assert page.get_by_role("button", name="保存改动").is_disabled()
        assert box.input_value().replace(",", "") == "100000"
        assert pageerrors == []


def test_missing_etag_disables_save_and_shows_placeholder(browser, site):
    """没有保存令牌时禁用保存（不盲写），缺值的键显示 — 而不是目录默认值。"""
    settings = dict(SETTINGS)
    settings.pop("etag", None)
    settings.pop("revision", None)
    settings.pop("block_rows", None)  # 目录里有、值里没有 ⇒ 占位 —
    with open_settings(browser, site, settings=settings) as (page, pageerrors):
        wait_fields(page, 3)
        assert "未取到保存令牌" in page.locator(".meta-card").inner_text()
        assert page.locator(".meta-empty .empty-title").inner_text().strip() == "没有取到当前保存令牌"
        assert (
            page.locator(".meta-empty .empty-desc").inner_text().strip()
            == "服务端未返回保存标识，保存会被拒绝，请重新读取。"
        )
        assert page.get_by_role("button", name="保存改动").is_disabled()
        # 缺值：不拿 catalog.default(100000) 顶替
        assert field(page, "block_rows").locator("input").input_value() == ""
        assert "未设置" in field(page, "block_rows").locator(".field-meta").inner_text()
        assert pageerrors == []


def test_empty_catalog_shows_empty_state(browser, site):
    """目录拿不到时不渲染编造字段，并给出可操作的空态。"""
    catalog = {"revision": 3, "etag": '"setting-3"', "keys": [], "items": []}
    with open_settings(browser, site, catalog=catalog) as (page, pageerrors):
        page.wait_for_selector(".settings-wrap .empty-title", timeout=15000)
        assert page.locator(".settings-wrap .empty-title").inner_text().strip() == "没有取到配置目录"
        assert (
            page.locator(".settings-wrap .empty-desc").inner_text().strip()
            == "暂未取到字段定义，请点「重新读取」。"
        )
        assert page.locator(".field-key").count() == 0
        assert page.get_by_role("button", name="保存改动").is_disabled()
        assert pageerrors == []
