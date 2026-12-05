"""节点环境预检结论的闭集收敛（契约 :1669、:1712、:1852-1863；《部署与运维》preflight 节）。

设计把「预检」拆成两段：

1. 节点侧固定入口（随源包交付的 ``dfc_preflight.py``，由固定 OS executor 以登记解释器
   运行）只读检查 Python 版本与必需依赖，stdout 只允许 ``{status, reason_code}``；
2. 平台接收 report 里的 ``environment_check`` 时**再收敛一次**，绝不照抄客户端给的
   ``status`` —— 报文字段可以被节点改写，就绪判定不行。

服务端闭集口径（契约 :1852「部署与验收沿用本闭集，不另设同义码」）：

- ``ok`` → ``passed``（唯一合法的 passed）；
- ``python_version`` / ``dependency_missing`` / ``dependency_version`` → ``failed``
  （必须取得可信检测结论）；
- ``python_missing`` / ``script_missing`` / ``hash_mismatch`` / ``timeout`` /
  ``invalid_result`` / ``not_reported`` → ``unknown``；
- 缺块 → ``unknown`` / ``not_reported``，不能反推 ``python_missing``。

历史偏差：``dfc/cli/reporter.py`` 客户端侧用了一套部署别名（``python_too_old`` /
``dependency_incompatible`` / ``artifact_invalid`` / ``check_failed``，源自
《部署与运维》旧版 :76 的上报闭集）。设计收口要求统一为契约闭集、不另设同义码，
但既有集成测试钉住了别名原样回显（``tests/integration/test_environment_check_report.py``）。
服务端因此采取「**别名兼容 + fail closed**」：别名原样接受并回显（不新增任何通过语义），
闭集外与非法组合一律 ``unknown`` / ``invalid_result``。别名清退（reporter 改发契约闭集）
已在 ``docs/impl/文档与实现差异.md`` 立项，由设计同事裁决后统一。
"""

from __future__ import annotations

import json
import re
from typing import Any, Mapping

#: 契约闭集（`接口契约.md:1852`）：脚本 stdout 与部署验收共用，10 个值。
REASON_CODES = frozenset(
    {
        "ok",
        "python_missing",
        "python_version",
        "dependency_missing",
        "dependency_version",
        "script_missing",
        "hash_mismatch",
        "timeout",
        "invalid_result",
        "not_reported",
    }
)

#: 旧部署闭集（`部署与运维.md:76` 旧口径，reporter 现仍发送）→ 契约闭集同义码。
#: 服务端兼容接受（原样回显），但**不新增任何通过语义**；清退见模块 docstring。
LEGACY_ALIASES = frozenset(
    {"python_too_old", "dependency_incompatible", "artifact_invalid", "check_failed"}
)

#: 接受的 reason_code 全集 = 契约闭集 ∪ 旧别名。
ACCEPTED_REASONS = REASON_CODES | LEGACY_ALIASES

#: reason → status（契约 :1852）：`passed` 仅配 `ok`；`failed` 仅三种可信检测结论
#: （含对应别名）；其余一律 `unknown`。`status` 由 reason **派生**，入参 status 只做一致性校验。
STATUS_BY_REASON: dict[str, str] = {code: "unknown" for code in ACCEPTED_REASONS}
STATUS_BY_REASON.update(
    {
        "ok": "passed",
        "python_version": "failed",
        "python_too_old": "failed",
        "dependency_missing": "failed",
        "dependency_version": "failed",
        "dependency_incompatible": "failed",
        "artifact_invalid": "failed",
    }
)

#: 预检结论的状态闭集（与 identity.ENVIRONMENT_STATUSES 一致，避免循环导入）。
ENVIRONMENT_STATUSES = ("passed", "failed", "unknown")

#: 未上报时的原因码：与「显式 unknown」区分（契约 :1669）。
NOT_REPORTED = "not_reported"

#: 非法结果/非法组合的收敛码：fail closed，绝不猜成 passed（契约 :1861）。
INVALID_RESULT = "invalid_result"

#: reason_code 的形态：长度上限与字符集（契约 :1669；只进回执与日志，不进客户文案）。
REASON_CODE_MAX = 64
REASON_CODE_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")


class PreflightReportError(ValueError):
    """上报块形状非法（不是对象、status 越界、reason_code 形态不符）。

    ``field`` 保留出错的字段路径（``environment_check`` / ``environment_check.status`` /
    ``environment_check.reason_code``），由 ``identity._environment_check`` 包成
    ``common.bad_param`` 的 400 回执。
    """

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


def canonical_reason(raw: Any) -> tuple[str, bool]:
    """把任意 reason_code 收敛到契约闭集：返回 ``(码, 是否原样可识别)``。

    契约闭集与旧别名都原样返回（第二个元素 True）；空值/闭集外/形态非法收敛为
    ``invalid_result``（False），调用方据此可区分「本来就报 invalid_result」与
    「我们收敛出来的」。
    """
    if raw is None:
        return INVALID_RESULT, False
    text = str(raw).strip()
    if not text:
        return INVALID_RESULT, False
    if text in ACCEPTED_REASONS:
        return text, True
    return INVALID_RESULT, False


def normalize_report(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    """把 ``environment_check`` 上报块收敛为 ``{status, reason_code, reported}``。

    - ``raw is None``：旧客户端没带这一块 → ``unknown`` / ``not_reported`` /
      ``reported=False``（不阻断在线，但也不谎称通过）；
    - 形状非法：抛 :class:`PreflightReportError`，由 handler 转 400；
    - ``status`` 与 reason 派生值不一致：不采信入参 status，统一降级为
      ``unknown`` / ``invalid_result``（契约 :1861「错误 status/reason 组合转为
      unknown/invalid_result，不采用不可信的 passed」）；
    - 闭集外的码（形态合法）：fail closed 成 ``invalid_result`` / ``unknown``；
    - ``status``/``reason_code`` 之外的 unknown 键忽略（不报错、不进回执）：旧服务端
      遇到新客户端多报的 ``checked_at`` 之类仍应 202，保证新旧包互操作。必填与类型
      校验不受影响——``status`` 缺失或取值非法、``reason_code`` 形态非法仍 400。
    """
    if raw is None:
        return {"status": "unknown", "reason_code": NOT_REPORTED, "reported": False}
    if not isinstance(raw, Mapping):
        raise PreflightReportError("environment_check", "必须是对象，形如 {status, reason_code}")

    # 未知键（``checked_at``、诊断文本、路径、版本串…）一律忽略：新包可能比服务端
    # 多报几个字段，拒收就会让「客户端升级、服务端没升」的组合整份报告 400。忽略
    # 而非报错保证新旧包互操作；被忽略的键既不进回执也不参与就绪判定。
    status = str(raw.get("status") or "").strip().lower()
    if status not in ENVIRONMENT_STATUSES:
        raise PreflightReportError(
            "environment_check.status", "只能是 passed、failed 或 unknown"
        )

    code_raw = raw.get("reason_code")
    if code_raw is not None:
        text = str(code_raw).strip()
        if not text:
            raise PreflightReportError(
                "environment_check.reason_code", "给了就必须是非空文本"
            )
        if len(text) > REASON_CODE_MAX:
            raise PreflightReportError(
                "environment_check.reason_code", f"原因码最多 {REASON_CODE_MAX} 个字符"
            )
        if not REASON_CODE_PATTERN.match(text):
            raise PreflightReportError(
                "environment_check.reason_code", "原因码只能包含字母、数字、点、下划线和连字符"
            )

    reason, recognized = canonical_reason(code_raw)
    if code_raw is not None and not recognized:
        # 形态合法但闭集外：不是 400，而是 fail closed 成 invalid_result/unknown。
        reason = INVALID_RESULT

    expected = STATUS_BY_REASON[reason]
    if status != expected:
        # status 与 reason 打架（例如 passed + python_version）：两边都不可信，
        # 统一降级 invalid_result/unknown，绝不采用入参 status。
        reason = INVALID_RESULT
        expected = "unknown"

    return {"status": expected, "reason_code": reason, "reported": True}


def preflight_status(reason_code: str | None) -> str:
    """reason → status 的便捷查询（闭集外返回 ``unknown``，不抛错）。"""
    reason, _ = canonical_reason(reason_code)
    return STATUS_BY_REASON[reason]


# -- executor 侧：受信跑固定脚本 → 只信两字段结果 -----------------------------

#: 上报块唯一允许的两个字段（契约 :1669；`dfc/cli/reporter.py:120`）。
REPORT_FIELDS = frozenset({"status", "reason_code"})

#: 脚本 stdout 里的合法组合（与 :data:`STATUS_BY_REASON` 同源，只收契约闭集：
#: 固定脚本是我们自己交付的，没有历史包袱，不接受旧别名）。
SCRIPT_SUMMARY_FIELDS = REPORT_FIELDS

#: 执行侧自己判定的失败（不是脚本说的），按契约都是 ``unknown``。
EXECUTOR_INTERPRETER_MISSING = "python_missing"
EXECUTOR_SCRIPT_MISSING = "script_missing"
EXECUTOR_HASH_MISMATCH = "hash_mismatch"
EXECUTOR_TIMEOUT = "timeout"
EXECUTOR_INVALID = INVALID_RESULT


def parse_script_stdout(text: str | None) -> dict[str, str]:
    """解析固定预检脚本的 stdout，只接受一行 ``{status, reason_code}``。

    脚本由源包交付、哈希受校验（``MANIFEST.json``），所以这里可以严格要求：
    多行、非 JSON、多余字段、闭集外、status 与 reason 不一致，一律
    ``unknown`` / ``invalid_result`` —— 不猜、不兜底成 passed（契约 :1861）。
    """
    raw = (text or "").strip()
    if not raw:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    lines = [line for line in raw.splitlines() if line.strip()]
    if len(lines) != 1:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    try:
        payload = json.loads(lines[0])
    except (TypeError, ValueError):
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    if not isinstance(payload, Mapping) or set(payload.keys()) != SCRIPT_SUMMARY_FIELDS:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    status = payload.get("status")
    reason = payload.get("reason_code")
    if not isinstance(status, str) or not isinstance(reason, str):
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    code, recognized = canonical_reason(reason)
    if not recognized or code in LEGACY_ALIASES:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    derived = STATUS_BY_REASON[code]
    if status.strip().lower() != derived:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    return {"status": derived, "reason_code": code}


def evaluate_probe(
    *,
    interpreter_found: bool,
    script_present: bool,
    hash_matches: bool,
    timed_out: bool = False,
    returncode: int | None = None,
    stdout: str | None = None,
) -> dict[str, str]:
    """把一次受信预检执行收敛成 ``{status, reason_code}``。

    判定顺序 = 先「解释器在不在」，再「脚本在不在/是不是同一份」，最后才是
    「脚本说了什么」。解释器缺失时**不得**外推成依赖缺失或版本过低：那会把
    「没装 Python」谎报成「环境不合格」，也会诱导运维去改依赖。
    """
    if not interpreter_found:
        return {"status": "unknown", "reason_code": EXECUTOR_INTERPRETER_MISSING}
    if not script_present:
        return {"status": "unknown", "reason_code": EXECUTOR_SCRIPT_MISSING}
    if not hash_matches:
        return {"status": "unknown", "reason_code": EXECUTOR_HASH_MISMATCH}
    if timed_out:
        return {"status": "unknown", "reason_code": EXECUTOR_TIMEOUT}
    if returncode != 0:
        return {"status": "unknown", "reason_code": EXECUTOR_INVALID}
    return parse_script_stdout(stdout)
