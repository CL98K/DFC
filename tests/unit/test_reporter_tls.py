"""报告通道 TLS（台账第 41 条）：强制校验、CA 可配置、明文仅回环。

设计口径：`docs/design/部署与运维.md` §3.1「report 进程…经 TLS 主动采集/上报」——
上送必须验证服务端信任链与名称，不要求客户端证书；失败不降级明文。
"""

from __future__ import annotations

import datetime as dt
import http.server
import ipaddress
import json
import os
import socket
import ssl
import threading
import urllib.parse

import pytest

from dfc.cli.reporter import LogConfigError, _post, report_tls_context


@pytest.fixture(autouse=True)
def _reset_cache(monkeypatch):
    import dfc.cli.reporter as reporter

    reporter._REPORT_TLS_CONTEXT = None
    yield
    reporter._REPORT_TLS_CONTEXT = None


def test_loopback_plain_http_is_allowed_for_dev():
    assert report_tls_context("http://127.0.0.1:8080/api/v1/nodes/x/report") is None
    assert report_tls_context("http://localhost:8080/report") is None


def test_plain_http_off_loopback_is_refused():
    with pytest.raises(LogConfigError, match="必须使用 https"):
        report_tls_context("http://10.0.0.8:8080/report")


def test_https_requires_server_certificate_verification():
    import dfc.cli.reporter as reporter

    context = report_tls_context("https://10.0.0.8:9443/report")
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    assert reporter._REPORT_TLS_REASON == "system"


def test_missing_ca_file_is_refused(monkeypatch, tmp_path):
    monkeypatch.setenv("DFC_REPORT_CA_FILE", str(tmp_path / "nope.pem"))
    with pytest.raises(LogConfigError, match="CA 文件不存在"):
        report_tls_context("https://10.0.0.8:9443/report")


def test_unloadable_ca_file_is_refused(monkeypatch, tmp_path):
    bad = tmp_path / "bad.pem"
    bad.write_text("not a certificate\n", encoding="utf-8")
    monkeypatch.setenv("DFC_REPORT_CA_FILE", str(bad))
    with pytest.raises(LogConfigError, match="无法加载"):
        report_tls_context("https://10.0.0.8:9443/report")


def test_post_over_verified_tls_reaches_server(monkeypatch, tmp_path):
    """真跑一次 HTTPS 上送：自签 CA 被信任才成功，且名称校验生效。"""
    crypto = pytest.importorskip("cryptography")
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    now = dt.datetime.now(dt.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    ca_path = tmp_path / "ca.pem"
    ca_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path = tmp_path / "key.pem"
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
    )
    monkeypatch.setenv("DFC_REPORT_CA_FILE", str(ca_path))

    seen = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            seen["body"] = json.loads(self.rfile.read(length).decode("utf-8"))
            seen["auth"] = self.headers.get("Authorization")
            payload = b'{"ok": true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):  # 静默
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(certfile=str(ca_path), keyfile=str(key_path))
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        status, body = _post(
            f"https://127.0.0.1:{port}/api/v1/nodes/node_x/report",
            "tk_test",
            {"hello": "世界"},
            timeout=5.0,
        )
    finally:
        server.shutdown()
        server.server_close()

    assert status == 200 and body == {"ok": True}
    assert seen["body"] == {"hello": "世界"}
    assert seen["auth"] == "Bearer tk_test"


def test_post_refuses_plain_http_off_loopback():
    status, body = _post("http://10.0.0.8:8080/report", "tk", {}, timeout=1.0)
    assert status == 0
    assert body["code"] == "tls_unavailable"
