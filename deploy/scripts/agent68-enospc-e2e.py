#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""任务 B（台账第 68 条）真机 ENOSPC 验证夹具 —— 一次性证据脚本，不是产品代码。

为什么不直接跑 `python -m dfc.cli.reporter --logs-once`：
`LogUploader._prepare_transport()`（dfc/cli/reporter.py:1814）在 api_url 不是 https 时
直接把 disabled_reason 置为 tls_required，run_once 立刻返回 3、**根本不碰状态文件**，
dev 控制面是 http://127.0.0.1:8899，所以 CLI 路径无法走到 _save_state。本脚本按
LogUploader 的受支持注入口（构造参数 `transport=`，reporter.py:1753/1814）注入一个只做
HTTP 200 ack 的桩传输，其余全部走产品真实代码：真实 log 文件、真实状态文件、真实
原子写（tmpfs 上的真实 ENOSPC），不 mock 任何文件系统错误。

用法（WSL，仓库根目录）：
  A68_STATE=/mnt/enospc/state A68_LOGS=/mnt/enospc/logs \
      python3 deploy/scripts/agent68-enospc-e2e.py
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dfc.cli.reporter import LOG_SOURCES, LogUploader, _LOG_THROTTLE  # noqa: E402

STATE_DIR = Path(os.environ.get("A68_STATE", "/mnt/enospc/state"))
LOG_DIR = Path(os.environ.get("A68_LOGS", "/mnt/enospc/logs"))
API_URL = "https://127.0.0.1:8899"  # 只为绕过 tls_required 前置判定，实际不发网包
NODE_ID = "node_c40a6b19785f"
TOKEN = "x" * 64

SENDS: list[dict] = []
LAST_ACK: dict[str, int] = {}


def _state_file(source: str) -> Path:
    return STATE_DIR / f"{source}.state.json"


def _log_file(source: str) -> Path:
    return LOG_DIR / f"{source}.log"


def snapshot() -> dict:
    out: dict = {"state_dir_listing": sorted(p.name for p in STATE_DIR.iterdir()) if STATE_DIR.is_dir() else None}
    for source in LOG_SOURCES:
        path = _state_file(source)
        entry: dict = {"log_size": _log_file(source).stat().st_size if _log_file(source).exists() else None}
        if path.exists():
            raw = path.read_bytes()
            entry["state_sha256"] = hashlib.sha256(raw).hexdigest()
            entry["state_size"] = len(raw)
            state = json.loads(raw.decode("utf-8"))
            entry["acked_offset"] = state.get("acked_offset")
            entry["accepted_through"] = state.get("accepted_through")
            entry["next_sequence"] = state.get("next_sequence")
            entry["gaps"] = state.get("gaps")
            entry["stopped"] = state.get("stopped")
        else:
            entry["state_missing"] = True
        out[source] = entry
    return out


def make_transport(tag: str, after_first=None):
    def transport(url: str, token: str, body: bytes, timeout: float):
        payload = json.loads(body.decode("utf-8"))
        entries = payload.get("entries") or []
        gaps = payload.get("gaps") or []
        seqs = [int(item["sequence"]) for item in entries] + [int(g["to_sequence"]) for g in gaps]
        source_id = payload.get("source_id")
        highest = max(seqs) if seqs else 0
        # 假 ACK 也必须自洽：空批次不得把 accepted_through 倒退成 0，
        # 否则「没发出任何东西」会被产品代码当成已接受（审计 D11）。
        acked = max(highest, LAST_ACK.get(source_id, 0))
        LAST_ACK[source_id] = acked
        SENDS.append(
            {
                "round": tag,
                "source_id": payload.get("source_id"),
                "generation": payload.get("source_generation"),
                "entries": len(entries),
                "gaps": len(gaps),
                "first_seq": min(seqs) if seqs else None,
                "last_seq": highest,
                "acked_through": acked,
                "bytes": len(body),
            }
        )
        if after_first is not None:
            after_first(len(SENDS))
        return (200, {"code": 0, "data": {"accepted_through": acked, "source_generation": payload.get("source_generation")}})

    return transport


def run_round(tag: str, *, batch_units: int | None = None, after_first=None) -> dict:
    _LOG_THROTTLE.clear()  # 模块级 60s 节流：清掉只为让每一轮自己的日志都落到证据里
    before = snapshot()
    uploader = LogUploader(
        api_url=API_URL,
        node_id=NODE_ID,
        token=TOKEN,
        log_dir=LOG_DIR,
        state_dir=STATE_DIR,
        transport=make_transport(tag, after_first),
        batch_units=batch_units,
        sources=LOG_SOURCES,
    )
    code = uploader.run_once()
    after = snapshot()
    print(f"\n===== ROUND {tag} exit={code} =====", flush=True)
    print("state_before=" + json.dumps(before, ensure_ascii=False, sort_keys=True), flush=True)
    print("state_after =" + json.dumps(after, ensure_ascii=False, sort_keys=True), flush=True)
    return {"tag": tag, "exit": code, "before": before, "after": after}


def append_lines(source: str, count: int, label: str) -> None:
    path = _log_file(source)
    with path.open("ab") as handle:
        for index in range(count):
            line = {
                "ts": "2026-12-06T03:20:00.000Z",
                "level": "info",
                "logger": "dfc." + source.replace("dfc-", "", 1),
                "msg": f"{label} line {index + 1}",
            }
            handle.write((json.dumps(line, ensure_ascii=False) + "\n").encode("utf-8"))
        handle.flush()
        os.fsync(handle.fileno())
    print(f"[append] {source} += {count} lines -> size {path.stat().st_size}", flush=True)


def seed_files() -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    for source in LOG_SOURCES:
        path = _log_file(source)
        if not path.exists():
            path.write_bytes(b"")
    print(f"[seed] logs={sorted(p.name for p in LOG_DIR.iterdir())} state={sorted(p.name for p in STATE_DIR.iterdir())}", flush=True)


CRITERIA_DOC = """每条 phase 的判据（任一不满足 => 退出码 1；不再「跑完就 0」）：

- baseline：R1 至少发出一批且退出码 0；跑完后每个日志源都有状态文件、acked_offset>0（真的落过盘）。
- full：R3、R4 都至少发出一批；整个过程结束时各源 acked_offset 不比本轮开始时更大
  （盘满时不得假装推进序列）。
- recover：R5 至少发出一批且退出码 0；至少一个源的 acked_offset 比开始时大（空间释放后真恢复推进）。
- probe-sticky：R6 至少发出一批且没有推进序列；R7 至少发出一批、退出码 0，且结束时状态里 stopped 为假
  （「磁盘满」置上的停机标记不得被后续成功路径永久落盘）。

脚本存在 != 修复已验证：判据不过就以非零退出，summary 里逐条列出 PASS/FAIL（审计 D11）。
"""


def _entry(snapshot_data: dict, source: str) -> dict:
    entry = snapshot_data.get(source)
    return entry if isinstance(entry, dict) else {}


def _acked(snapshot_data: dict, source: str) -> int:
    entry = _entry(snapshot_data, source)
    if entry.get("state_missing"):
        return 0
    value = entry.get("acked_offset")
    return value if isinstance(value, int) else 0


def _sends_in(sends: list[dict], tag: str) -> int:
    return sum(1 for item in sends if str(item.get("round", "")).startswith(tag))


def _verdict(name: str, ok: bool, detail: str) -> dict:
    return {"name": name, "ok": bool(ok), "detail": detail}


def _round(rounds: list[dict], index: int) -> dict:
    return rounds[index] if len(rounds) > index else {}


def phase_criteria(phase: str, rounds: list[dict], sends: list[dict]) -> list[dict]:
    """把「这次跑出了什么」变成可判定的判据；不满足即视为本次证据不成立。"""
    verdicts: list[dict] = []

    def snapshot_of(round_data: dict, key: str) -> dict:
        value = round_data.get(key)
        return value if isinstance(value, dict) else {}

    if phase == "baseline":
        first = _round(rounds, 0)
        after = snapshot_of(first, "after")
        verdicts.append(_verdict("baseline-r1-exit-0", first.get("exit") == 0,
                                 f"R1 exit={first.get('exit')}"))
        verdicts.append(_verdict("baseline-r1-sent", _sends_in(sends, "R1") >= 1,
                                 f"R1 发送 {_sends_in(sends, 'R1')} 批"))
        present = [s for s in LOG_SOURCES if not _entry(after, s).get("state_missing")]
        verdicts.append(_verdict("baseline-state-written", len(present) == len(LOG_SOURCES),
                                 f"有状态文件的源 {len(present)}/{len(LOG_SOURCES)}"))
        advanced = [s for s in LOG_SOURCES if _acked(after, s) > 0]
        verdicts.append(_verdict("baseline-acked-offset-advanced", len(advanced) == len(LOG_SOURCES),
                                 f"acked_offset>0 的源 {len(advanced)}/{len(LOG_SOURCES)}"))
    elif phase == "full":
        first = _round(rounds, 0)
        second = _round(rounds, 1)
        verdicts.append(_verdict("full-r3-sent", _sends_in(sends, "R3") >= 1,
                                 f"R3 发送 {_sends_in(sends, 'R3')} 批"))
        verdicts.append(_verdict("full-r4-sent", _sends_in(sends, "R4") >= 1,
                                 f"R4 发送 {_sends_in(sends, 'R4')} 批"))
        before = snapshot_of(first, "before")
        after = snapshot_of(second, "after")
        advanced = [s for s in LOG_SOURCES if _acked(after, s) != _acked(before, s)]
        verdicts.append(_verdict("full-no-false-progress", not advanced,
                                 f"盘满期间仍推进的源 {advanced or '无'}"))
    elif phase == "recover":
        first = _round(rounds, 0)
        before = snapshot_of(first, "before")
        after = snapshot_of(first, "after")
        verdicts.append(_verdict("recover-r5-exit-0", first.get("exit") == 0,
                                 f"R5 exit={first.get('exit')}"))
        verdicts.append(_verdict("recover-r5-sent", _sends_in(sends, "R5") >= 1,
                                 f"R5 发送 {_sends_in(sends, 'R5')} 批"))
        advanced = [s for s in LOG_SOURCES if _acked(after, s) > _acked(before, s)]
        verdicts.append(_verdict("recover-progress-resumed", bool(advanced),
                                 f"acked_offset 前进的源 {advanced or '无'}"))
    elif phase == "probe-sticky":
        first = _round(rounds, 0)
        second = _round(rounds, 1)
        before = snapshot_of(first, "before")
        mid = snapshot_of(first, "after")
        after = snapshot_of(second, "after")
        advanced_mid = [s for s in LOG_SOURCES if _acked(mid, s) != _acked(before, s)]
        verdicts.append(_verdict("probe-r6-sent", _sends_in(sends, "R6") >= 1,
                                 f"R6 发送 {_sends_in(sends, 'R6')} 批"))
        verdicts.append(_verdict("probe-r6-no-false-progress", not advanced_mid,
                                 f"盘满期间仍推进的源 {advanced_mid or '无'}"))
        verdicts.append(_verdict("probe-r7-sent", _sends_in(sends, "R7") >= 1,
                                 f"R7 发送 {_sends_in(sends, 'R7')} 批"))
        verdicts.append(_verdict("probe-r7-exit-0", second.get("exit") == 0,
                                 f"R7 exit={second.get('exit')}"))
        stopped = [s for s in LOG_SOURCES if _entry(after, s).get("stopped")]
        verdicts.append(_verdict("probe-r7-not-stopped", not stopped,
                                 f"仍被标记 stopped 的源 {stopped or '无'}"))
    return verdicts


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    phase = (os.environ.get("A68_PHASE") or "baseline").strip()
    rounds: list[dict] = []

    if phase == "baseline":
        seed_files()
        seed_lines = int(os.environ.get("A68_SEED_LINES", "3"))
        for source in LOG_SOURCES:
            if _log_file(source).stat().st_size == 0:
                append_lines(source, seed_lines, "baseline")
        rounds.append(run_round("R1-baseline-space-ok"))
        append_lines("dfc-worker", 3, "pending-during-full")
        append_lines("dfc-report", 2, "pending-during-full")
        print("[prep] new unacked lines appended while space still available", flush=True)
        rounds.append({"tag": "R2-prep-before-fill", "snapshot": snapshot()})
    elif phase == "full":
        rounds.append(run_round("R3-enospc-round-1"))
        SENDS.clear()
        rounds.append(run_round("R4-enospc-round-2"))
    elif phase == "recover":
        rounds.append(run_round("R5-after-space-freed"))
    elif phase == "probe-sticky":
        # 缺陷探针：真实 ENOSPC 命中若干批之后，由旁路线程真实释放空间（删掉填充文件），
        # 观察「磁盘满」路径在内存里置上的 stopped 会不会被后续成功的 _save_state 落盘成
        # 永久停机（需要同轮多批，才能落在两次 _save_state 之间）。
        import threading
        import time

        delay = float(os.environ.get("A68_DELAY_FREE", "0.05"))
        filler = Path(os.environ["A68_FILLER"])

        def free_later() -> None:
            time.sleep(delay)
            if filler.exists():
                filler.unlink()
                print(f"[probe] t+{delay}s 释放空间：删除 {filler}", flush=True)

        threading.Thread(target=free_later, daemon=True).start()
        batches = int(os.environ.get("A68_BATCH_UNITS", "1"))
        rounds.append(run_round("R6-sticky-stop-probe", batch_units=batches))
        rounds.append(run_round("R7-probe-next-round", batch_units=batches))
    else:
        print(f"unknown phase {phase}", flush=True)
        return 2

    verdicts = phase_criteria(phase, rounds, SENDS)
    print("\n[SUMMARY] phase=" + phase + " rounds=" + json.dumps(rounds, ensure_ascii=False), flush=True)
    print("[SUMMARY] sends=" + json.dumps(SENDS, ensure_ascii=False), flush=True)
    for verdict in verdicts:
        print(f"[CRITERION] {'PASS' if verdict['ok'] else 'FAIL'} {verdict['name']}: {verdict['detail']}", flush=True)
    failed = [verdict for verdict in verdicts if not verdict["ok"]]
    out = Path(os.environ.get("A68_OUT", "/tmp")) / f"a68-{phase}.json"
    out.write_text(
        json.dumps(
            {"phase": phase, "rounds": rounds, "sends": SENDS, "criteria": verdicts,
             "result": "PASS" if not failed else "FAIL"},
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"[SUMMARY] dumped {out}", flush=True)
    print(f"[SUMMARY] result={'PASS' if not failed else 'FAIL'} criteria={len(verdicts)} failed={len(failed)}", flush=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
