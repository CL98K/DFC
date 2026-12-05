"""安全响应头（部署与运维 §4、可观测性 §3）：CSP / DENY / Referrer / HSTS 条件下发。

为什么单测打处理器的 `set_default_headers` 而不只测纯函数：CSP 挂在 `base.py` 只覆盖
API，页面与 `/assets/*` 走的是 `dfc/app.py` 里的两个 StaticFileHandler，不经 API 基类。
少了这层断言，「API 有头、页面裸奔」这种回退不会有人发现。
"""

from __future__ import annotations

import pytest

from dfc import app as app_module
from dfc import config
from dfc.web.handlers import base, health


class _Probe:
    """只实现 `set_header` 的假处理器，用来观察默认头。"""

    def __init__(self) -> None:
        self.headers: dict[str, str] = {}

    def set_header(self, name: str, value: str) -> None:
        self.headers[name] = value


def test_security_headers_plain_http() -> None:
    headers = base.security_headers(tls_enabled=False)
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert headers["X-Frame-Options"] == "DENY"
    assert headers["Referrer-Policy"] == "no-referrer"
    assert headers["Content-Security-Policy"] == base.CSP_POLICY
    # 明文监听上没有 HTTPS 可强制，下发 HSTS 会把端口锁死
    assert "Strict-Transport-Security" not in headers


def test_security_headers_tls_only() -> None:
    headers = base.security_headers(tls_enabled=True)
    assert headers["Strict-Transport-Security"] == "max-age=31536000"


def test_security_headers_follows_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "TLS_ENABLED", True)
    assert "Strict-Transport-Security" in base.security_headers()
    monkeypatch.setattr(config, "TLS_ENABLED", False)
    assert "Strict-Transport-Security" not in base.security_headers()


@pytest.mark.parametrize(
    "directive",
    [
        "default-src 'self'",
        "script-src 'self'",
        "style-src 'self' 'unsafe-inline'",
        "img-src 'self' data:",
        "font-src 'self' data:",
        "connect-src 'self' ws: wss:",
        "object-src 'none'",
        "base-uri 'self'",
        "frame-ancestors 'none'",
        "form-action 'self'",
    ],
)
def test_csp_directives(directive: str) -> None:
    assert directive in base.CSP_POLICY


def test_csp_has_no_remote_origin_or_eval() -> None:
    policy = base.CSP_POLICY
    # 不引外部 CDN：任何绝对 http(s) 源、通配符、unsafe-eval 都不允许
    assert "http://" not in policy and "https://" not in policy
    assert "*" not in policy
    assert "unsafe-eval" not in policy
    assert "cdn" not in policy.lower()


def test_apply_security_headers_writes_every_header() -> None:
    probe = _Probe()
    base.apply_security_headers(probe, tls_enabled=True)
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY
    assert probe.headers["Strict-Transport-Security"] == "max-age=31536000"
    assert probe.headers["X-Frame-Options"] == "DENY"


def test_api_handler_defaults_include_security_headers() -> None:
    probe = _Probe()
    base.ApiHandler.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["Content-Type"] == base.JSON_CONTENT_TYPE
    assert probe.headers["Cache-Control"] == "no-store"
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY


def test_api_notfound_handler_defaults_include_security_headers() -> None:
    probe = _Probe()
    base.ApiNotFoundHandler.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY
    assert probe.headers["X-Trace-ID"]


def test_spa_page_defaults_include_security_headers() -> None:
    probe = _Probe()
    app_module.FrontendHandler.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["Cache-Control"] == "no-cache"
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY
    assert probe.headers["X-Frame-Options"] == "DENY"


def test_asset_defaults_include_security_headers() -> None:
    probe = _Probe()
    app_module.AssetHandler.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY
    assert probe.headers["X-Content-Type-Options"] == "nosniff"


@pytest.mark.parametrize(
    "handler_cls",
    [health._Base, health.HealthHandler, health.ReadyHandler],
    ids=["_Base", "HealthHandler", "ReadyHandler"],
)
def test_probe_handlers_defaults_include_security_headers(handler_cls, monkeypatch: pytest.MonkeyPatch) -> None:
    """`/healthz` 与 `/readyz` 不许成为「有信封、无安全头」的例外（lead m00471 裁定）。

    只断言头，不碰判据与状态码：`expected_schema_version()` / `check_schema_version()`
    的口径由 `tests/unit/test_health_ready_schema.py` 负责。
    """
    monkeypatch.setattr(config, "TLS_ENABLED", False)
    probe = _Probe()
    handler_cls.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["X-Content-Type-Options"] == "nosniff"
    assert probe.headers["X-Frame-Options"] == "DENY"
    assert probe.headers["Content-Security-Policy"] == base.CSP_POLICY
    assert probe.headers["Referrer-Policy"] == "no-referrer"
    # 明文监听上仍不下发 HSTS
    assert "Strict-Transport-Security" not in probe.headers


@pytest.mark.parametrize("handler_cls", [health.HealthHandler, health.ReadyHandler], ids=["HealthHandler", "ReadyHandler"])
def test_probe_handlers_send_hsts_when_tls_enabled(handler_cls, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "TLS_ENABLED", True)
    probe = _Probe()
    handler_cls.set_default_headers(probe)  # type: ignore[arg-type]
    assert probe.headers["Strict-Transport-Security"] == "max-age=31536000"
