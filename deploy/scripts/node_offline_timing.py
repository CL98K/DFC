#!/usr/bin/env python3
"""§3.7 第 37 条：真实网络中断窗口与 `node.offline` 时序取证。

脚本做两件事，且严格分开：

1. **注入/取证**（默认 dry-run）：用防火墙规则阻断节点到控制面/DB/NATS 对端的出站
   TCP，等待超过 180s + 扫描窗口，然后拉 `/api/v1/ops/alerts?scope=platform`。
2. **判定**（纯函数 `evaluate_alerts`）：对拿到的告警做可重复断言——
   * 同一持续失联段只有一条 `node.offline`（不按每轮扫描重复落）；
   * `reason` 等于协调器的冻结原因（默认
     `距最后有效节点心跳满 180 秒，超时扫描判失联`）；
   * 发现时刻距最后有效心跳落在 `[timeout, timeout+10s]`；
   * 心跳恢复后该告警按 `heartbeat_recovered` 收口，不是 ACK/维护成功/逻辑删除。

判定也可以用 `--alerts-json FILE` 离线跑（单测走这条路径，不联网）。

防火墙命令：

* Windows：`netsh advfirewall firewall add/delete rule name=... dir=out action=block
  protocol=TCP remoteip=<peer> remoteport=<port>`（需管理员）。
* Linux：`iptables -I/-D OUTPUT -p tcp -d <peer> --dport <port> -j DROP`（需 root，
  规则不持久；用 `-D` 精确删除，不 flush）。

默认只打印命令。执行需要 `--execute --confirm`，并且 `--peer-host` 必须是**远端**
控制面/DB 地址——把本机 API 也一起断掉会让探针自己失联。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

SCRIPT_VERSION = "1.0"
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2
EXIT_REFUSED = 3

#: 协调器 `dfc/services/node/coordinator.py:63` 的冻结原因文本。脚本显式复制一份，
#: 是为了让证据能独立核对；若生产文本改变，本脚本应 FAIL 而不是跟着漂移。
DEFAULT_REASON = "距最后有效节点心跳满 180 秒，超时扫描判失联"
DEFAULT_TIMEOUT_SECONDS = 180.0
#: 契约：满 180s 后 0—10s 内发现。
DETECTION_WINDOW_SECONDS = 10.0
#: 允许 1s 时钟/取整误差，但不放宽扫描窗口本身。
CLOCK_TOLERANCE_SECONDS = 1.0
RECOVERY_REASON = "heartbeat_recovered"
FORBIDDEN_RESOLUTIONS = ("monitoring_ended",)


class UsageError(Exception):
    pass


class Refused(Exception):
    pass


class TransportError(Exception):
    pass


# --------------------------------------------------------------------------- #
# 告警归一化与判定
# --------------------------------------------------------------------------- #
def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _payload(alert: Mapping[str, Any]) -> dict[str, Any]:
    return _as_dict(alert.get("data"))


def alert_type(alert: Mapping[str, Any]) -> str:
    return str(alert.get("type") or alert.get("alert_type") or "").strip()


def alert_node_id(alert: Mapping[str, Any]) -> str:
    data = _payload(alert)
    return str(
        alert.get("node_id") or data.get("node_id") or data.get("node") or ""
    ).strip()


def alert_state(alert: Mapping[str, Any]) -> str:
    data = _payload(alert)
    return str(alert.get("state") or data.get("state") or "").strip().lower()


def alert_reason(alert: Mapping[str, Any]) -> str:
    data = _payload(alert)
    return str(alert.get("reason") or data.get("reason") or "").strip()


def alert_condition(alert: Mapping[str, Any]) -> str:
    return str(alert.get("condition_state") or alert.get("condition") or "").strip().lower()


def alert_resolution(alert: Mapping[str, Any]) -> str:
    data = _payload(alert)
    return str(
        alert.get("resolution_reason") or data.get("resolution_reason") or ""
    ).strip()


def _parse_instant(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    text = str(value).strip().replace("Z", "+00:00")
    # `YYYY-MM-DD HH:MM:SS` 也接受。
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                parsed = datetime.strptime(text[:19], fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _alert_detected_at(alert: Mapping[str, Any]) -> datetime | None:
    for key in ("raised_at", "first_seen_at", "created_at", "ts", "at"):
        parsed = _parse_instant(alert.get(key))
        if parsed is not None:
            return parsed
    return None


def _last_heartbeat_at(alert: Mapping[str, Any]) -> datetime | None:
    data = _payload(alert)
    for key in ("last_heartbeat_at", "last_seen_at", "last_heartbeat"):
        parsed = _parse_instant(data.get(key))
        if parsed is not None:
            return parsed
    return None


def _timeout_seconds(alert: Mapping[str, Any]) -> float | None:
    data = _payload(alert)
    raw = data.get("timeout_seconds", data.get("timeout_s"))
    try:
        return float(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


def has_offline_lost(alerts: Sequence[Mapping[str, Any]], node_id: str) -> bool:
    """窗口内是否已出现该节点的 `node.offline`(lost)。"""
    return any(
        alert_type(alert) == "node.offline"
        and alert_node_id(alert) == node_id
        and alert_state(alert) == "lost"
        for alert in alerts
    )


def has_recovery(alerts: Sequence[Mapping[str, Any]], node_id: str) -> bool:
    """解除阻断后是否已按 `heartbeat_recovered` 收口。"""
    return any(
        alert_type(alert) == "node.offline"
        and alert_node_id(alert) == node_id
        and alert_resolution(alert) == RECOVERY_REASON
        for alert in alerts
    )


def _poll_until(
    fetch: Callable[[], list[dict[str, Any]]],
    predicate: Callable[[Sequence[Mapping[str, Any]]], bool],
    *,
    sleep: Callable[[float], None],
    deadline_seconds: float,
    interval: float = 5.0,
) -> list[dict[str, Any]]:
    """有界轮询：最多 ceil(deadline/interval) 次抓取，命中即止。"""
    polls = max(1, int(deadline_seconds // interval) + 1)
    alerts: list[dict[str, Any]] = []
    for _ in range(polls):
        alerts = fetch()
        if predicate(alerts):
            break
        sleep(interval)
    return alerts


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class Assessment:
    ok: bool
    checks: tuple[Check, ...]
    alerts: int
    message: str


def evaluate_alerts(
    alerts: Sequence[Mapping[str, Any]],
    *,
    node_id: str,
    expected_reason: str = DEFAULT_REASON,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    window_seconds: float = DETECTION_WINDOW_SECONDS,
    require_recovery: bool = True,
    recovery_alerts: Sequence[Mapping[str, Any]] | None = None,
    offset: int = 0,
) -> Assessment:
    """对告警列表做「只一次 / 原因正确 / 时序正确 / 恢复正确」判定。

    `alerts` 是**阻断窗口内**取到的快照，用于失联条数/原因/时序断言；
    `recovery_alerts` 是**解除阻断之后**重新取到的当前事实，只用于恢复断言。
    不传 `recovery_alerts` 时恢复断言退回同一份快照，仅供离线 `--alerts-json` 复核使用。
    """
    offline = [
        alert
        for alert in alerts
        if alert_type(alert) == "node.offline" and alert_node_id(alert) == node_id
    ]
    lost = [alert for alert in offline if alert_state(alert) == "lost"]
    checks: list[Check] = []

    checks.append(
        Check(
            "alert_present",
            bool(lost),
            f"node.offline(lost)={len(lost)} 条（窗口内共 {len(offline)} 条 node.offline）",
        )
    )
    checks.append(
        Check(
            "alert_unique",
            len(lost) == 1,
            f"同一持续失联段应只有 1 条 lost 告警；实际 {len(lost)} 条"
            + ("（重复落告警）" if len(lost) > 1 else ""),
        )
    )

    target = lost[0] if lost else None
    actual_reason = alert_reason(target) if target else ""
    checks.append(
        Check(
            "reason_matches",
            bool(target) and actual_reason == expected_reason,
            f"reason={actual_reason!r} 期望={expected_reason!r}",
        )
    )

    snapshot = _timeout_seconds(target) if target else None
    checks.append(
        Check(
            "timeout_snapshot",
            snapshot is not None and abs(snapshot - timeout_seconds) <= CLOCK_TOLERANCE_SECONDS,
            f"告警快照 timeout_seconds={snapshot!r} 期望={timeout_seconds:g}",
        )
    )

    delay: float | None = None
    detected = _alert_detected_at(target) if target else None
    heartbeat = _last_heartbeat_at(target) if target else None
    if detected is not None and heartbeat is not None:
        delay = (detected - heartbeat).total_seconds()
    lower = timeout_seconds - CLOCK_TOLERANCE_SECONDS
    upper = timeout_seconds + window_seconds + CLOCK_TOLERANCE_SECONDS
    checks.append(
        Check(
            "detection_within_window",
            delay is not None and lower <= delay <= upper,
            (
                f"发现延迟={delay:.1f}s 期望 {timeout_seconds:g}..{timeout_seconds + window_seconds:g}s"
                if delay is not None
                else "缺少 last_heartbeat_at 或告警发现时刻，无法核时序（证据不完整）"
            ),
        )
    )

    if require_recovery:
        # 恢复证据必须来自解除阻断后的当前事实：阻断期间的旧快照里不可能有
        # 「心跳回来后收口」；也不把任意 resolved 状态当作 heartbeat_recovered（审计 D07）。
        source = alerts if recovery_alerts is None else recovery_alerts
        scoped = [
            alert
            for alert in source
            if alert_type(alert) == "node.offline" and alert_node_id(alert) == node_id
        ]
        resolved = [
            alert for alert in scoped if alert_resolution(alert) == RECOVERY_REASON
        ]
        bad = [
            alert
            for alert in scoped
            if alert_resolution(alert) in FORBIDDEN_RESOLUTIONS
        ]
        where = "解除阻断后快照" if recovery_alerts is not None else "同一份告警快照"
        checks.append(
            Check(
                "heartbeat_recovered",
                len(resolved) == 1 and not bad,
                f"{where}：按 {RECOVERY_REASON} 收口={len(resolved)} 条 / 共 {len(scoped)} 条；"
                f"禁止的收口原因={[alert_resolution(a) for a in bad]}",
            )
        )
    else:
        checks.append(Check("heartbeat_recovered", True, "按要求跳过恢复断言"))

    ok = all(check.ok for check in checks)
    failed = [check.name for check in checks if not check.ok]
    message = "PASS：一段失联、原因/阈值/恢复均符合契约" if ok else "FAIL：" + "、".join(failed)
    return Assessment(ok=ok, checks=tuple(checks), alerts=len(offline), message=message)


# --------------------------------------------------------------------------- #
# 读取告警（HTTP）
# --------------------------------------------------------------------------- #
def extract_items(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("items", "alerts", "data"):
            found = extract_items(payload.get(key))
            if found:
                return found
    return []


class AlertsClient:
    def __init__(self, base_url: str, token: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def fetch(self) -> list[dict[str, Any]]:
        request = urllib.request.Request(
            self.base_url + "/api/v1/ops/alerts?scope=platform&size=200",
            headers={"Accept": "application/json", "Authorization": f"Bearer {self.token}"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                payload = json.loads(response.read().decode("utf-8", "replace") or "null")
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as exc:
            raise TransportError(str(exc)) from exc
        return extract_items(payload)


# --------------------------------------------------------------------------- #
# 注入计划与执行
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Params:
    platform: str
    node_id: str
    api_base: str
    peer_host: str
    peer_port: int
    duration: float
    rule_name: str
    token_env: str


def build_plan(p: Params) -> dict[str, Sequence[str]]:
    if p.platform == "windows":
        block = (
            "netsh",
            "advfirewall",
            "firewall",
            "add",
            "rule",
            f"name={p.rule_name}",
            "dir=out",
            "action=block",
            "protocol=TCP",
            f"remoteip={p.peer_host}",
            f"remoteport={p.peer_port}",
        )
        unblock = (
            "netsh",
            "advfirewall",
            "firewall",
            "delete",
            "rule",
            f"name={p.rule_name}",
        )
    else:
        block = (
            "iptables",
            "-I",
            "OUTPUT",
            "1",
            "-p",
            "tcp",
            "-d",
            p.peer_host,
            "--dport",
            str(p.peer_port),
            "-j",
            "DROP",
        )
        unblock = (
            "iptables",
            "-D",
            "OUTPUT",
            "-p",
            "tcp",
            "-d",
            p.peer_host,
            "--dport",
            str(p.peer_port),
            "-j",
            "DROP",
        )
    return {"block": block, "unblock": unblock}


def format_argv(argv: Sequence[str]) -> str:
    rendered = []
    for arg in argv:
        text = str(arg)
        rendered.append('"' + text.replace('"', '\\"') + '"' if any(c in text for c in ' \t"') else text)
    return " ".join(rendered)


class Runner:
    def run(self, argv: Sequence[str], *, timeout: float) -> tuple[int, str, str]:
        raise NotImplementedError


class SubprocessRunner(Runner):
    def run(self, argv, *, timeout):
        try:
            completed = subprocess.run(
                list(argv), capture_output=True, text=True, timeout=timeout, shell=False
            )
            return completed.returncode, completed.stdout, completed.stderr
        except FileNotFoundError as exc:
            return 127, "", str(exc)
        except subprocess.TimeoutExpired:
            return 124, "", f"timeout after {timeout}s"


# --------------------------------------------------------------------------- #
# 证据
# --------------------------------------------------------------------------- #
def write_evidence(path: str, p: Params, assessment: Assessment | None, *, mode: str) -> None:
    stamp = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S%z")
    lines = [
        "# DFC §3.7 37 节点失联时序证据",
        f"# 生成：node_offline_timing v{SCRIPT_VERSION} mode={mode}",
        f"时间: {stamp}",
        f"版本: node_offline_timing={SCRIPT_VERSION} dfc_version={os.environ.get('DFC_VERSION', 'unknown')}",
        f"环境: 平台={p.platform} 节点={p.node_id} 对端={p.peer_host}:{p.peer_port} "
        f"阻断时长={p.duration:g}s",
        "命令:",
        f"  阻断: {format_argv(build_plan(p)['block'])}",
        f"  解除: {format_argv(build_plan(p)['unblock'])}",
        f"  取证: GET {p.api_base}/api/v1/ops/alerts?scope=platform&size=200",
        "观测:",
    ]
    if assessment:
        for check in assessment.checks:
            lines.append(f"  [{'PASS' if check.ok else 'FAIL'}] {check.name}: {check.detail}")
    else:
        lines.append("  （dry-run 未执行；真机执行后粘贴告警 JSON 与时间线）")
    lines.append(f"结论: {'PASS' if assessment and assessment.ok else 'UNRUN（dry-run，未执行）' if mode != 'execute' else 'FAIL'}")
    lines.append("未通过项: " + ("无" if assessment and assessment.ok else "（逐条列出失败检查）"))
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="node_offline_timing.py",
        description="阻断节点到控制面/DB 的网络并核对 node.offline 只一次、原因与时序正确。",
    )
    parser.add_argument("--node-id", required=False, help="目标节点 id")
    parser.add_argument("--api-base", default="http://127.0.0.1:8000")
    parser.add_argument("--token-env", default="DFC_TOKEN")
    parser.add_argument("--platform", choices=("auto", "windows", "linux"), default="auto")
    parser.add_argument("--peer-host", help="被阻断的对端（必须是远端 API/DB/NATS，不能是本机探针）")
    parser.add_argument("--peer-port", type=int, default=5432)
    parser.add_argument("--duration", type=float, default=240.0, help="阻断时长秒（至少 190）")
    parser.add_argument("--rule-name", default="DFC-node-offline-window")
    parser.add_argument("--expected-reason", default=DEFAULT_REASON)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECONDS, help="节点失联阈值秒")
    parser.add_argument("--window", type=float, default=DETECTION_WINDOW_SECONDS)
    parser.add_argument("--alerts-json", help="离线判定：读取已抓取的告警 JSON（不联网）")
    parser.add_argument("--no-recovery-check", action="store_true")
    parser.add_argument(
        "--poll-wait",
        type=float,
        default=60.0,
        help="抓取告警的最长等待秒（失联出现与解除阻断后恢复各一份，默认 60）",
    )
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--env", choices=("dev", "staging", "prod"), default="dev")
    parser.add_argument("--allow-production", action="store_true")
    parser.add_argument("--timeout-seconds", type=float, default=60.0, help="单条命令超时")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--evidence-out")
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    runner: Runner | None = None,
    client: AlertsClient | None = None,
    out: Any = None,
    err: Any = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    out = out or sys.stdout
    err = err or sys.stderr
    args = build_parser().parse_args(argv)

    platform = args.platform if args.platform != "auto" else ("windows" if os.name == "nt" else "linux")
    if not (args.node_id or "").strip():
        print("参数错误：--node-id 是必需参数", file=err)
        return EXIT_USAGE
    if args.duration < args.timeout + args.window + 1:
        print(
            f"参数错误：--duration 至少 {args.timeout + args.window + 1:g}s，"
            "否则观察不到 180s 后的失联判定",
            file=err,
        )
        return EXIT_USAGE
    if not 1 <= args.peer_port <= 65535:
        print("参数错误：--peer-port 必须在 1..65535", file=err)
        return EXIT_USAGE
    if args.confirm and not args.execute:
        print("参数错误：--confirm 只与 --execute 一起使用", file=err)
        return EXIT_USAGE
    if args.execute and not args.confirm:
        print("参数错误：执行注入必须 --execute --confirm", file=err)
        return EXIT_USAGE
    if args.env == "prod" and not args.allow_production:
        print("拒绝执行：--env prod 必须再给 --allow-production", file=err)
        return EXIT_REFUSED

    if args.alerts_json:
        try:
            with open(args.alerts_json, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, json.JSONDecodeError) as exc:
            print(f"读取告警 JSON 失败：{exc}", file=err)
            return EXIT_USAGE
        alerts = extract_items(payload)
        assessment = evaluate_alerts(
            alerts,
            node_id=args.node_id,
            expected_reason=args.expected_reason,
            timeout_seconds=args.timeout,
            window_seconds=args.window,
            require_recovery=not args.no_recovery_check,
        )
        _print_assessment(assessment, out=out, as_json=args.json)
        return EXIT_OK if assessment.ok else EXIT_FAIL

    if not args.peer_host:
        print("参数错误：--peer-host 是必需参数（远端 API/DB/NATS 地址）", file=err)
        return EXIT_USAGE
    params = Params(
        platform=platform,
        node_id=args.node_id,
        api_base=args.api_base.rstrip("/"),
        peer_host=args.peer_host,
        peer_port=args.peer_port,
        duration=args.duration,
        rule_name=args.rule_name,
        token_env=args.token_env,
    )
    plan = build_plan(params)
    mode = "execute" if args.execute else "dry-run"
    if args.json:
        print(
            json.dumps(
                {
                    "version": SCRIPT_VERSION,
                    "mode": mode,
                    "platform": platform,
                    "node_id": params.node_id,
                    "peer": f"{params.peer_host}:{params.peer_port}",
                    "duration": params.duration,
                    "block": list(plan["block"]),
                    "unblock": list(plan["unblock"]),
                    "fetch": f"{params.api_base}/api/v1/ops/alerts?scope=platform&size=200",
                },
                ensure_ascii=False,
                indent=2,
            ),
            file=out,
        )
    else:
        print(f"# node_offline_timing v{SCRIPT_VERSION}  mode={mode}  节点={params.node_id}", file=out)
        print(f"# 对端={params.peer_host}:{params.peer_port}  阻断={params.duration:g}s", file=out)
        if mode == "dry-run":
            print("# 默认 dry-run：不执行命令、不联网、不 sleep。", file=out)
        print(f"[block]   {format_argv(plan['block'])}", file=out)
        print(f"[wait]    sleep {params.duration:g}s", file=out)
        print(f"[fetch]   GET {params.api_base}/api/v1/ops/alerts?scope=platform&size=200", file=out)
        print(f"[unblock] {format_argv(plan['unblock'])}", file=out)
        print("# 然后按 --expected-reason 与 180..190s 窗口判定；恢复需心跳，不由本脚本伪造。", file=out)

    assessment: Assessment | None = None
    unblock_ok = True
    if args.execute:
        token = os.environ.get(params.token_env)
        if not token:
            print(f"拒绝执行：环境变量 {params.token_env} 未设置", file=err)
            return EXIT_REFUSED
        runner = runner or SubprocessRunner()
        code, stdout, stderr = runner.run(plan["block"], timeout=args.timeout_seconds)
        if code != 0:
            print(f"阻断命令失败（exit={code}）：{stderr.strip()[:500]}", file=err)
            return EXIT_FAIL
        client = client or AlertsClient(params.api_base, token)
        alerts: list[dict[str, Any]] = []
        try:
            sleep(params.duration)
            alerts = _poll_until(
                client.fetch,
                lambda found: has_offline_lost(found, params.node_id),
                sleep=sleep,
                deadline_seconds=args.poll_wait,
            )
        finally:
            code, stdout, stderr = runner.run(plan["unblock"], timeout=args.timeout_seconds)
            if code != 0:
                unblock_ok = False
                print(
                    f"严重：解除阻断失败（exit={code}），请立即手工删除规则 {params.rule_name}："
                    f"{stderr.strip()[:300]}",
                    file=err,
                )
        # 恢复必须由「解除阻断之后重取的当前事实」证明；规则还在时不假装观测得到。
        if args.no_recovery_check:
            recovery_alerts: list[dict[str, Any]] | None = None
        elif not unblock_ok:
            recovery_alerts = []
        else:
            recovery_alerts = _poll_until(
                client.fetch,
                lambda found: has_recovery(found, params.node_id),
                sleep=sleep,
                deadline_seconds=args.poll_wait,
            )
        assessment = evaluate_alerts(
            alerts,
            node_id=params.node_id,
            expected_reason=args.expected_reason,
            timeout_seconds=args.timeout,
            window_seconds=args.window,
            require_recovery=not args.no_recovery_check,
            recovery_alerts=recovery_alerts,
        )
        if not unblock_ok:
            checks = assessment.checks + (
                Check(
                    "unblock_succeeded",
                    False,
                    f"解除阻断命令失败（exit={code}）；规则 {params.rule_name} 可能仍在生效，"
                    "本次证据不可作为通过依据",
                ),
            )
            assessment = Assessment(
                ok=False,
                checks=checks,
                alerts=assessment.alerts,
                message="FAIL：" + "、".join(c.name for c in checks if not c.ok),
            )
        _print_assessment(assessment, out=out, as_json=args.json)

    if args.evidence_out:
        write_evidence(args.evidence_out, params, assessment, mode=mode)
        print(f"证据骨架：{args.evidence_out}", file=out)
    return EXIT_OK if (assessment is None or assessment.ok) else EXIT_FAIL


def _print_assessment(assessment: Assessment, *, out: Any, as_json: bool) -> None:
    if as_json:
        print(
            json.dumps(
                {
                    "ok": assessment.ok,
                    "message": assessment.message,
                    "alerts": assessment.alerts,
                    "checks": [
                        {"name": c.name, "ok": c.ok, "detail": c.detail}
                        for c in assessment.checks
                    ],
                },
                ensure_ascii=False,
                indent=2,
            ),
            file=out,
        )
        return
    print(f"结论：{assessment.message}", file=out)
    for check in assessment.checks:
        print(f"[{'PASS' if check.ok else 'FAIL'}] {check.name}: {check.detail}", file=out)


if __name__ == "__main__":
    sys.exit(main())
