"""WS 终端冒烟：建会话 → auth → ready → input → output/ack → close（契约 §9.13.2）。"""
import asyncio
import base64
import json
import ssl
import sys

import lib

NODE = "node_74c5fb7aa127"


def ws_url(data: dict) -> str:
    for key in ("ws_url", "terminal_url", "url", "path"):
        if data.get(key):
            url = str(data[key])
            return url if url.startswith("ws") else "wss://127.0.0.1:7889" + url
    return f"wss://127.0.0.1:7889/api/v1/node-terminal/{data['session_id']}"


async def main() -> int:
    tok = lib.login()
    code, body = lib.req("POST", f"/nodes/{NODE}/terminal-sessions", {}, tok)
    print("create:", code, json.dumps(body.get("data"), ensure_ascii=False)[:400])
    if code != 201:
        return 1
    data = body["data"]
    url = ws_url(data)
    print("ws:", url)
    from tornado.httpclient import HTTPRequest
    from tornado.websocket import websocket_connect

    conn = await websocket_connect(
        HTTPRequest(url, connect_timeout=10, request_timeout=60, validate_cert=False, headers={"Origin": "https://127.0.0.1:7889"}),
    )
    await conn.write_message(json.dumps({"type": "auth", "data": {"token": tok}}))
    motd = ""
    ready = None
    for _ in range(200):
        frame = json.loads(await asyncio.wait_for(conn.read_message(), 10))
        if frame.get("type") == "output":
            motd += str(frame.get("data") or "")
            continue
        if frame.get("type") == "ready":
            ready = frame
            break
        print("unexpected:", frame)
        conn.close()
        return 1
    print("ready:", json.dumps(ready, ensure_ascii=False)[:300])
    print("motd_bytes:", len(motd))
    cmd = b"printf 'MARK-%s\\n' 42; uname -m; id -un\n"
    await conn.write_message(
        json.dumps({"type": "input", "seq": 1, "data": base64.b64encode(cmd).decode()})
    )
    out, ack = motd, None
    deadline = asyncio.get_event_loop().time() + 8
    while asyncio.get_event_loop().time() < deadline:
        try:
            raw = await asyncio.wait_for(conn.read_message(), 2)
        except asyncio.TimeoutError:
            continue
        if raw is None:
            break
        frame = json.loads(raw)
        if frame.get("type") == "ack":
            ack = frame.get("seq")
        elif frame.get("type") == "output":
            out += str(frame.get("data") or "")
            if "MARK-42" in out and ack is not None:
                break
        elif frame.get("type") == "closed":
            print("closed-frame:", frame)
            break
    print("ack_seq:", ack)
    print("output:", repr(out[-300:]))
    await conn.write_message(json.dumps({"type": "close"}))
    try:
        last = await asyncio.wait_for(conn.read_message(), 3)
        print("after-close:", last)
    except asyncio.TimeoutError:
        print("after-close: (no frame; socket closed)")
    conn.close()
    ok = "MARK-42" in out and ack == 1
    print("TERMINAL_OK" if ok else "TERMINAL_FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
