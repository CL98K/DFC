"""B5 审计 D08：`deploy/servicectl/windows/healthcheck.ps1` 不应在空角色集合/空组件表上 PASS，
也不应在跳过鉴权时给出 `RESULT: PASS`。

做法：本机起一个假 DFC 服务（healthz/readyz/varz/login/readiness/services 全本地应答），
再用真 `powershell.exe -NoProfile` 跑脚本，断言真实退出码与判定文字。
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "servicectl" / "windows" / "healthcheck.ps1"

pytestmark = pytest.mark.skipif(os.name != "nt", reason="PowerShell 脚本只在 Windows 验证")

POWERSHELL = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"


def _roundtrip(payloads: dict[str, object]):
    """把 payloads 映射成假服务；返回 (base_url, nats_url, 关闭函数)。"""

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code: int, obj: object) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:  # noqa: N802 - http.server 合同
            length = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(length)
            key = "POST " + self.path.split("?")[0]
            item = payloads.get(key)
            if item is None:
                self._send(404, {"ok": False})
            else:
                self._send(200, item)

        def do_GET(self) -> None:  # noqa: N802 - http.server 合同
            key = "GET " + self.path.split("?")[0]
            item = payloads.get(key)
            if item is None:
                self._send(404, {"ok": False})
            else:
                self._send(200, item)

        def log_message(self, *args: object) -> None:  # 静音
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    return base, base + "/varz", server.shutdown


def _run(base: str, varz: str, password: str | None) -> subprocess.CompletedProcess[str]:
    argv = [
        str(POWERSHELL),
        "-NoProfile",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        str(SCRIPT),
        "-BaseUrl",
        base,
        "-NatsVarz",
        varz,
    ]
    if password is not None:
        argv += ["-Password", password]
    env = {k: v for k, v in os.environ.items() if k != "DFC_HEALTHCHECK_PASSWORD"}
    return subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=120, env=env, cwd=str(ROOT))


def _good_payloads(**overrides: object) -> dict[str, object]:
    payloads: dict[str, object] = {
        "GET /healthz": {"ok": True, "role": "api", "instance": "t33"},
        "GET /readyz": {"ok": True},
        "GET /varz": {"auth_required": True, "tls_required": True, "version": "2.10", "server_name": "n1"},
        "POST /api/v1/auth/login": {"data": {"token": "tok"}},
        "GET /api/v1/readiness": {"data": {"ready": True, "blocked_reasons": [], "roles": [{"role": "api", "state": "active"}]}},
        "GET /api/v1/system-status/services": {
            "data": {"items": [{"component": "api", "liveness": "alive", "readiness": "ready", "stale": False}]}
        },
    }
    payloads.update(overrides)
    return payloads


def test_all_good_passes():
    base, varz, stop = _roundtrip(_good_payloads())
    try:
        proc = _run(base, varz, "pw")
    finally:
        stop()
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0, out
    assert "RESULT: PASS" in out
    assert "roles" in out and "PASS" in out


def test_empty_role_set_cannot_pass():
    """空角色集合=没有可观测的活跃角色，不能 PASS（审计 D08）。"""
    payloads = _good_payloads(**{"GET /api/v1/readiness": {"data": {"ready": True, "blocked_reasons": [], "roles": []}}})
    base, varz, stop = _roundtrip(payloads)
    try:
        proc = _run(base, varz, "pw")
    finally:
        stop()
    out = proc.stdout + proc.stderr
    assert proc.returncode == 1, out
    assert "RESULT: PASS" not in out
    assert "roles" in out, out


def test_empty_services_table_cannot_pass():
    payloads = _good_payloads(**{"GET /api/v1/system-status/services": {"data": {"items": []}}})
    base, varz, stop = _roundtrip(payloads)
    try:
        proc = _run(base, varz, "pw")
    finally:
        stop()
    out = proc.stdout + proc.stderr
    assert proc.returncode == 1, out
    assert "RESULT: PASS" not in out
    assert "services" in out


def test_skipped_login_is_not_a_pass():
    """没给口令=readiness/services 未校验，只能报 SKIP 且非零退出（审计 D08）。"""
    base, varz, stop = _roundtrip(_good_payloads())
    try:
        proc = _run(base, varz, None)
    finally:
        stop()
    out = proc.stdout + proc.stderr
    assert "SKIP" in out
    assert "RESULT: PASS" not in out, "未鉴权也输出 RESULT: PASS"
    assert proc.returncode == 3, out


def test_header_documents_exit_code_3():
    text = SCRIPT.read_text(encoding="utf-8-sig")
    header = "\n".join(text.splitlines()[:12])
    assert "3" in header and "未鉴权" in header
    if shutil.which("powershell.exe") is None and not POWERSHELL.exists():
        pytest.skip("无 powershell.exe")
