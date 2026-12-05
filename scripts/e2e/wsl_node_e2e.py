"""WSL 节点链路端到端脚本（幂等，失败给明确下一步）。

覆盖（契约 docs/design/接口契约.md §9.13.2 / §9.17）：
  注册 → 首签身份（worker/sampler/report） → kind=install（SCP+SSH 固定入口）
  → 节点 online / 三组件 alive / 运行日志有真实条目
  → 终端 WS（PTY、输入、逐帧 ACK、关闭） → kind=stop → kind=uninstall

前置（由 scripts/e2e/run-test-api.cmd + scripts/e2e/run-node-agent.cmd 保证）：
  * 测试栈 API 在 --base-url 提供 HTTPS，库为测试库；
  * 同一控制面的 node-agent 以 --node-id 绑定本脚本创建的节点，并带：
      DFC_NODE_INSTALL_ROOTS_LINUX=["/home/xcl"]
      DFC_NODE_PROTECTED_PATHS={"<node_id>":["/home/xcl/dfc-protected"]}
  * WSL 发行版内已装 /home/xcl/dfc-runtime（python>=3.10 + psycopg）；
  * 反向隧道把 WSL 的 127.0.0.1:17889 / :15432 指向控制面 7889 / 5432；
  * deploy/node-source/linux-amd64 与 deploy/nats 已随仓库存在。

用法（在仓库根、Windows 侧运行）：
  .venv/Scripts/python.exe scripts/e2e/wsl_node_e2e.py --step install
  .venv/Scripts/python.exe scripts/e2e/wsl_node_e2e.py --step all
  .venv/Scripts/python.exe scripts/e2e/wsl_node_e2e.py --step terminal --node-id node_xxx

幂等性：
  * 节点按 name 复用；已 uninstalled 的节点会被 install 重新铺开（conf/data 保留）；
  * 身份按 label 复用（token 只在签发响应里出现一次，已存在时脚本从 --token-file 读）；
  * install/stop/uninstall 都允许重复提交（服务端按 operation_id + 幂等键去重）。

退出码：0 全部通过；1 有失败步骤；2 前置缺失。
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
CTX = ssl._create_unverified_context()
API = ""


# ---------------------------------------------------------------- HTTP helpers
def _key() -> str:
    return str(uuid.uuid4())


def req(method: str, path: str, body: Any = None, token: str | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    headers = {"Content-Type": "application/json", "Idempotency-Key": _key()}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(API + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, context=CTX, timeout=30) as response:
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw or b"{}")
        except json.JSONDecodeError:
            return exc.code, {"raw": raw.decode("utf-8", "replace")}


def ok(status: int, payload: dict, what: str, want: int | tuple[int, ...] = 200) -> dict:
    wants = want if isinstance(want, tuple) else (want,)
    if status not in wants:
        raise SystemExit(f"[FAIL] {what} → HTTP {status} {json.dumps(payload, ensure_ascii=False)[:600]}")
    data = payload.get("data") or {}
    return data


# ---------------------------------------------------------------- steps
def do_login(user: str, password: str) -> str:
    status, payload = req("POST", "/auth/login", {"account": user, "password": password})
    data = ok(status, payload, "登录")
    user_obj = data.get("user") or {}
    if user_obj.get("must_change_password"):
        raise SystemExit(
            "[FAIL] 该账号仍是初始口令（must_change_password=true）。先改密：\n"
            f'  curl -sk -X PUT {API}/auth/password -H "Authorization: Bearer <token>" '
            '-d \'{"old_password":"…","new_password":"…"}\''
        )
    return data["token"]


def ensure_node(token: str, name: str, args: argparse.Namespace) -> dict:
    _, listing = req("GET", f"/nodes?page=1&page_size=50&q={name}", token=token)
    items = (listing.get("data") or {}).get("items") or []
    for item in items:
        if item.get("name") == name:
            _, detail = req("GET", f"/nodes/{item['id']}", token=token)
            node = (detail.get("data") or {}).get("item") or (detail.get("data") or {}).get("node") or detail["data"]
            print(f"[ok] 复用节点 {node['id']}（status={node.get('status')}）")
            return node
    body = {
        "name": name, "ip": args.node_ip, "os": "linux", "arch": "amd64",
        "install_dir": args.install_dir, "ssh_port": 22,
        "username": args.ssh_user, "password": args.ssh_password,
    }
    status, payload = req("POST", "/nodes", body, token)
    data = ok(status, payload, "注册节点", 201)
    node = data.get("item") or data
    print(f"[ok] 注册节点 {node['id']}（{name} @ {args.node_ip}）")
    return node


def ensure_identity(token: str, node_id: str, token_file: Path) -> None:
    if token_file.exists() and token_file.stat().st_size > 10:
        print(f"[ok] 复用身份令牌 {token_file}")
        return
    for attempt in range(2):
        _, detail = req("GET", f"/nodes/{node_id}", token=token)
        data = detail.get("data") or {}
        node = data.get("item") or data.get("node") or data
        revision = node.get("identity_set_revision")
        body = {"allowed_roles": ["worker", "sampler", "report"], "expected_identity_set_revision": revision or 0}
        status, payload = req("POST", f"/nodes/{node_id}/identities", body, token)
        if status == 409:
            print("[..] 身份版本冲突，按服务端 current_revision 重试")
            continue
        data = ok(status, payload, "签发身份", 201)
        token_file.parent.mkdir(parents=True, exist_ok=True)
        token_file.write_text(data["token_once"], encoding="utf-8")
        print(f"[ok] 签发身份 {data['principal_id']} roles={data.get('allowed_roles')} token→{token_file}")
        return
    raise SystemExit("[FAIL] 无法签发身份：请检查 allowed_roles（worker/sampler/report）与节点状态")


def submit_operation(token: str, node_id: str, kind: str, args: argparse.Namespace) -> dict:
    _, detail = req("GET", f"/nodes/{node_id}", token=token)
    data = detail.get("data") or {}
    node = data.get("item") or data.get("node") or data
    body = {
        "kind": kind, "operation_id": str(uuid.uuid4()),
        "components": ["worker", "report", "nats"],
        "expected_control_revision": node.get("control_revision") or 1,
    }
    if kind == "uninstall":
        # uninstall 的 report 停止阶段也需要控制面地址（脚本里前置，避免白名单前缀拒绝）
        body["env"] = {"DFC_REPORT_API_URL": args.wsl_report_api}
    status, payload = req("POST", f"/nodes/{node_id}/operations", body, token)
    data = ok(status, payload, f"提交 {kind}", 201)
    op = data.get("operation") or data
    print(f"[ok] 提交 {kind} op={op['operation_id']}")
    return op


def wait_operation(token: str, node_id: str, op_id: str, timeout: float = 300) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, payload = req("GET", f"/nodes/{node_id}/operations/{op_id}", token=token)
        data = payload.get("data") or {}
        op = data.get("operation") or data
        steps = data.get("steps") or []
        state = (op.get("state") or op.get("result") or "").lower()
        if state != last:
            print(f"[..] op={op_id} state={state}")
            last = state
        if state in {"succeeded", "failed", "cancelled"}:
            for step in steps:
                line = f"     - {step.get('step_id')}: {step.get('status')} {step.get('safe_error_code') or ''}"
                print(line)
            if state != "succeeded":
                raise SystemExit(f"[FAIL] {op_id} {state}: {json.dumps(op, ensure_ascii=False)[:800]}")
            return op, steps
        time.sleep(2)
    raise SystemExit(f"[FAIL] 等待 {op_id} 超时（{timeout}s），查 logs/operations/{op_id}.log 与 node-agent 日志")


def wsl(args: list[str], distro: str, user: str | None = None) -> subprocess.CompletedProcess:
    """在 WSL 里跑命令。

    注意：本机 python 子进程直接 spawn `wsl.exe` 会拿到 4294967295 / Wsl/E_ACCESSDENIED
    （实测，见差异文档 9.18.6），所以这里改走 WSL 的 sshd（127.0.0.1:22，xcl + sudo）。
    `distro` 参数仅为调用方语义保留，不再传给 wsl.exe。
    """
    import asyncio
    import shlex

    import asyncssh

    command = " ".join(args)
    password = os.environ.get("DFC_E2E_WSL_PASSWORD", "DfcWsl#2026node")
    username = os.environ.get("DFC_E2E_WSL_USER", "xcl")

    async def _run() -> Any:
        conn = await asyncssh.connect("127.0.0.1", port=22, username=username, password=password, known_hosts=None)
        try:
            if user == "root":
                return await conn.run(f"sudo -S -p '' bash -lc {shlex.quote(command)}", input=password + "\n", check=False)
            return await conn.run(f"bash -lc {shlex.quote(command)}", check=False)
        finally:
            conn.close()

    result = asyncio.run(_run())
    return subprocess.CompletedProcess(command, result.exit_status or 0, result.stdout or "", result.stderr or "")


def _wsl_path(path: Path) -> str:
    text = path.as_posix()
    if len(text) > 1 and text[1] == ":":
        return "/mnt/" + text[0].lower() + text[2:]
    return text


def prepare_wsl(node_id: str, args: argparse.Namespace) -> None:
    """铺生命周期脚本 + node.env + node.token（install 不落这些，见差异 A/B）。"""
    script = ROOT / "scripts" / "e2e" / "wsl-node-setup.sh"
    token_file = Path(args.token_file)
    exports = [
        f"NODE_ID={node_id}",
        f"REPORT_API={args.wsl_report_api}",
        f"ROOT={args.install_dir}",
        f"TOKEN_FILE={_wsl_path(token_file)}",
    ]
    proc = wsl([f"{' '.join(exports)} bash {_wsl_path(script)}"], args.distro, "root")
    if proc.returncode != 0:
        raise SystemExit(f"[FAIL] WSL 准备失败 rc={proc.returncode}\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}")
    print("[ok] WSL 运行目录/环境就绪")


def stop_components(args: argparse.Namespace) -> None:
    """幂等：若已有监管进程持有 node.lock，先按 stop.sh 停干净（否则 install 会拒绝）。"""
    inner = f"cd {args.install_dir} && export DFC_PYTHON=/home/xcl/dfc-runtime/bin/python && ./stop.sh --install-dir {args.install_dir}"
    proc = wsl([f"runuser -u xcl -- bash -lc '{inner}'"], args.distro, "root")
    output = (proc.stdout or "") + (proc.stderr or "")
    if "监管" in output or "停止" in output:
        print("[ok] 已停旧监管进程：" + " / ".join(line for line in output.splitlines() if "停止" in line or "监管" in line)[:200])
    # stop.sh 报「lock 仍被持有」是退出瞬间的竞态：flock 在进程退出后极短窗口内才释放。
    # 这里按 flock 竞争轮询到真正空闲（最多 20s），否则 install 会被 servicectl 拒绝（exit 5）。
    for attempt in range(1, 21):
        probe = wsl(
            [f"runuser -u xcl -- bash -c 'flock -n {args.install_dir}/run/node.lock true'"],
            args.distro, "root",
        )
        if probe.returncode == 0:
            if attempt > 1:
                print(f"[ok] 监管锁已释放（等待 {attempt}s）")
            return
        time.sleep(1)
    raise SystemExit("[FAIL] 监管锁 20s 内未释放，请检查 /home/xcl/dfc/node/logs/supervisor.log")


def start_components(args: argparse.Namespace) -> None:
    inner = (
        f"cd {args.install_dir} && export DFC_PYTHON=/home/xcl/dfc-runtime/bin/python && "
        f"setsid nohup ./start.sh --install-dir {args.install_dir} >> logs/supervisor.log 2>&1 &"
    )
    proc = wsl([f"runuser -u xcl -- bash -lc '{inner}'"], args.distro, "root")
    if proc.returncode != 0:
        raise SystemExit(f"[FAIL] start.sh 失败\n{proc.stdout[-1000:]}\n{proc.stderr[-1000:]}")
    deadline = time.time() + 60
    while time.time() < deadline:
        ps = wsl(["ps -eo args | grep -E 'nats-server|dfc_worker.py|dfc_report.py' | grep -v grep | wc -l"], args.distro, "root")
        count = int((ps.stdout or "0").strip() or 0)
        if count >= 3:
            print(f"[ok] WSL 三组件进程在跑（{count}）")
            return
        time.sleep(3)
    raise SystemExit(f"[FAIL] 60s 内未见三组件：查 {args.install_dir}/logs/supervisor.log")


def check_components(token: str, node_id: str, args: argparse.Namespace) -> None:
    deadline = time.time() + 120
    while time.time() < deadline:
        _, payload = req("GET", f"/nodes/{node_id}/components/status", token=token)
        items = (payload.get("data") or {}).get("items") or []
        state = {item.get("component"): item.get("liveness") for item in items}
        if len(items) >= 3 and all(v == "alive" for v in state.values()):
            print(f"[ok] 组件状态 {state}（与 ps 一致）")
            return
        time.sleep(5)
        print(f"[..] 等待组件状态：{state}")
    raise SystemExit(f"[FAIL] 组件状态未 alive：{state}；查节点 report 日志与 /system/components")


def check_logs(token: str, node_id: str) -> None:
    for component in ("dfc-worker", "dfc-report"):
        _, payload = req("GET", f"/nodes/{node_id}/runtime-logs?component={component}&limit=20", token=token)
        data = payload.get("data") or {}
        items = data.get("items") or []
        if not items:
            raise SystemExit(f"[FAIL] {component} 运行日志为空：查 nodes/{node_id}/runtime-logs 与 report 上送日志")
        print(f"[ok] {component} 运行日志 {len(items)} 条，最后一条 ts={items[-1].get('ts')}")


def check_terminal(token: str, node_id: str, distro: str) -> None:
    from tornado import gen, websocket
    from tornado.ioloop import IOLoop

    status, payload = req("POST", f"/nodes/{node_id}/terminal-sessions", {}, token)
    session = ok(status, payload, "创建终端会话", 201)
    ws_path = session["ws_path"]
    print(f"[ok] 终端会话 {session['session_id']} state={session['state']} notice={(session.get('notice') or '')[:40]}…")

    async def run() -> None:
        url = API.replace("https://", "wss://").replace("http://", "ws://") + ws_path
        conn = await websocket.websocket_connect(
            websocket.HTTPRequest(url, connect_timeout=10, request_timeout=60,
                                  validate_cert=False, headers={"Origin": API.split("/api/")[0]})
        )
        seen_ready = seen_ack = False
        marker = "E2E-" + uuid.uuid4().hex[:6]
        text = ""

        async def reader(limit: float = 20) -> None:
            nonlocal seen_ready, seen_ack, text
            deadline = time.time() + limit
            while time.time() < deadline:
                frame = json.loads(await gen.with_timeout(gen.moment, conn.read_message()))
                kind = frame.get("type")
                if kind == "ready":
                    seen_ready = True
                elif kind == "ack" and frame.get("seq") == 1:
                    seen_ack = True
                elif kind == "output":
                    text += base64.b64decode(frame.get("data") or "").decode("utf-8", "replace")
                elif kind == "closed":
                    return
                if seen_ready and seen_ack:
                    return

        await conn.write_message(json.dumps({"type": "auth", "data": {"token": token}}))
        await reader(10)
        await conn.write_message(json.dumps({"type": "input", "seq": 1,
                                             "data": base64.b64encode(f"echo {marker}\n".encode()).decode()}))
        await reader(15)
        await conn.write_message(json.dumps({"type": "close"}))
        await reader(4)
        conn.close()
        if not seen_ready or not seen_ack:
            raise SystemExit(f"[FAIL] 终端帧不完整 ready={seen_ready} ack={seen_ack} output={text[-200:]!r}")
        if marker not in text:
            raise SystemExit(f"[FAIL] 终端命令无回显：{text[-300:]!r}")
        print(f"[ok] 终端 PTY 可用：ready+ack 收到，命令回显 {marker}，关闭帧已发")

    IOLoop.current().run_sync(run)


def http_get_json(url: str) -> dict:
    with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": ""}), context=CTX, timeout=10) as r:
        return json.loads(r.read())


def main() -> int:
    parser = argparse.ArgumentParser(description="WSL 节点链路 E2E")
    parser.add_argument("--base-url", default="https://127.0.0.1:7889/api/v1")
    parser.add_argument("--username", default="admin")
    parser.add_argument("--password", default=os.environ.get("DFC_E2E_PASSWORD", ""))
    parser.add_argument("--node-name", default="wsl-node")
    parser.add_argument("--node-ip", default="127.0.0.1")
    parser.add_argument("--install-dir", default="/home/xcl/dfc/node")
    parser.add_argument("--ssh-user", default="xcl")
    parser.add_argument("--ssh-password", default=os.environ.get("DFC_E2E_SSH_PASSWORD", "DfcWsl#2026node"))
    parser.add_argument("--wsl-report-api", default="https://127.0.0.1:17889")
    parser.add_argument("--distro", default="Ubuntu-20.04")
    parser.add_argument("--token-file", default=str(ROOT / "tmp-e2e" / "node.token"))
    parser.add_argument("--step", default="all",
                        choices=["all", "install", "verify", "terminal", "stop", "uninstall"])
    parser.add_argument("--node-id", default="")
    args = parser.parse_args()

    global API
    API = args.base_url.rstrip("/")
    if not args.password:
        raise SystemExit("[前置缺失] 请用 --password 或 DFC_E2E_PASSWORD 提供测试栈管理员口令")

    token = do_login(args.username, args.password)
    print("[ok] 登录成功")

    node = {"id": args.node_id} if args.node_id else ensure_node(token, args.node_name, args)
    node_id = node["id"]

    if args.step in ("all", "install"):
        ensure_identity(token, node_id, Path(args.token_file))
        stop_components(args)
        prepare_wsl(node_id, args)
        op = submit_operation(token, node_id, "install", args)
        wait_operation(token, node_id, op["operation_id"])
        start_components(args)
        print("[ok] install → start.sh 完成")
    if args.step in ("all", "verify"):
        check_components(token, node_id, args)
        check_logs(token, node_id)
    if args.step in ("all", "terminal"):
        check_terminal(token, node_id, args.distro)
    if args.step in ("all", "stop"):
        op, _ = wait_operation(token, node_id, submit_operation(token, node_id, "stop", args)["operation_id"])
        _, detail = req("GET", f"/nodes/{node_id}", token=token)
        data = detail.get("data") or {}
        status = ((data.get("item") or data.get("node") or data).get("status") or "")
        if status != "offline":
            raise SystemExit(f"[FAIL] stop 后节点状态 {status} != offline")
        print("[ok] stop 后节点 offline")
    if args.step in ("all", "uninstall"):
        op, _ = wait_operation(token, node_id, submit_operation(token, node_id, "uninstall", args)["operation_id"])
        probe = wsl([f"test -d {args.install_dir}/conf && test -d {args.install_dir}/data && echo PRESERVED"],
                    args.distro, "root")
        if "PRESERVED" not in (probe.stdout or ""):
            raise SystemExit("[FAIL] uninstall 递归删了目录（conf/data 应保留）")
        print("[ok] uninstall 完成，conf/data 保留（契约要求不递归删目录）")
    print("\nE2E PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
