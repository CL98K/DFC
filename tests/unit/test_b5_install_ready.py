"""安装就绪判据的回归用例（B5 / 审计 N09）。

审计结论：``dfc/services/node/executor.py:2057-2102`` 的 ``assert_installed_programs``
只看 ``status`` 里每个组件的 ``program_present``，于是「只落了程序文件」的机器也会被判
``install`` 成功；而 ``dfc-servicectl install`` 本身明确只写文件、不注册、不启用
（``dfc/cli/servicectl.py:2515-2533`` 自己就打印「只写文件，未注册、未启动」）。

契约口径（docs/design/部署与运维.md:97）：
「只写文件、unit、installed/enabled 或 verify_running 入口返回 0 均不等于安装成功。
仅全部必需组件已注册启用并有真实启动证明、可信预检通过且合法首报/心跳与就绪门禁成立
才可将原 install 标 succeeded」。

所以这里判的是：``install`` 的 ``verify_running`` 在 ``program_present`` 之外，还必须看到
目标机 ``status --json`` 的逐组件意图（``intents``: installed/registered/enabled 全为真）。
``lock_held`` / ``pid`` **不**作为运行证明：``dfc/cli/servicectl.py:2337-2339`` 自己写明
当前部署没有进程去创建 ``run/<component>.lock``，拿它判活会一直报 False。

这些用例只喂 ``CommandOutcome``，不起进程、不连目标机。
"""

from __future__ import annotations

import json

import pytest

from dfc.services.node import executor

ALL_COMPONENTS = ("nats", "report", "worker")


def _components(program_present: bool = True) -> dict:
    return {
        name: {"program_present": program_present, "lock_held": False, "pid": None}
        for name in ALL_COMPONENTS
    }


def _intents(*, installed: bool = True, registered: bool = True, enabled: bool = True) -> dict:
    return {
        name: {
            "installed": installed,
            "registered": registered,
            "enabled": enabled,
            "intent_state": "enabled" if enabled else "unregistered",
            "intent_revision": f"install/{name}",
        }
        for name in ALL_COMPONENTS
    }


def _outcome(payload: dict) -> executor.CommandOutcome:
    return executor.CommandOutcome(returncode=0, stdout=json.dumps(payload, ensure_ascii=False))


def _operation(components: list[str] | None = None) -> dict:
    operation = {"kind": "install"}
    if components is not None:
        operation["components"] = components
    return operation


def test_install_is_not_success_while_components_are_unregistered() -> None:
    payload = {"components": _components(), "intents": _intents(registered=False, enabled=False)}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    error = excinfo.value
    assert error.code == "os.target_unverified"
    assert error.state == "failed"
    assert "只写文件" in str(error)


def test_install_is_not_success_while_components_are_only_registered() -> None:
    payload = {"components": _components(), "intents": _intents(enabled=False)}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    assert excinfo.value.code == "os.target_unverified"


def test_install_fails_closed_when_status_has_no_intent_table() -> None:
    payload = {"components": _components()}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    error = excinfo.value
    assert error.code == "os.target_unverified"
    assert "intents" in str(error)


def test_install_fails_closed_when_one_component_has_no_intent_record() -> None:
    intents = _intents()
    intents.pop("worker")
    payload = {"components": _components(), "intents": intents}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    assert "worker" in str(excinfo.value)


def test_install_passes_only_when_every_component_is_installed_registered_and_enabled() -> None:
    payload = {"components": _components(), "intents": _intents()}

    executor.assert_installed_programs(_operation(), _outcome(payload))


def test_install_without_requested_components_checks_the_fixed_three() -> None:
    """请求没带 components 时不能空集合真空通过：与 ``STEP_COMPONENTS`` 同口径查三组件。"""

    payload = {"components": _components(program_present=False)}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    message = str(excinfo.value)
    for name in ALL_COMPONENTS:
        assert name in message


def test_install_still_reports_missing_program_before_intent_check() -> None:
    payload = {
        "components": {name: {"program_present": False, "lock_held": False, "pid": None} for name in ALL_COMPONENTS},
        "intents": _intents(),
    }

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    assert "可执行入口" in str(excinfo.value)

def test_install_fails_closed_when_one_component_cannot_be_verified() -> None:
    """某组件无法验证（status 里根本没给 ``program_present``）⇒ install 必须失败且不谎报它已就位。

    设计裁决（台账 §8.1-1）：装好 = 真实注册/启用/启动各组件并有首次报告，未证能力一律
    fail-closed；所以「查不到」只能落在失败侧，不能因为「没证据说它坏」就放行。
    """
    components = _components()
    components["worker"] = {"lock_held": False, "pid": None}  # 缺 program_present
    payload = {"components": components, "intents": _intents()}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    error = excinfo.value
    assert error.code == "os.target_unverified"
    assert error.state == "failed"
    message = str(error)
    assert "worker" in message
    assert "nats" not in message and "report" not in message, (
        "只点出无法验证的那个组件，别把已经就位的组件也报成缺失"
    )
    assert "不算成功" in message, "必须明说本次安装不算成功"
    assert "安装成功" not in message.replace("不算成功", ""), "不许留下「安装成功」的口径"


def test_install_rejects_non_boolean_program_present() -> None:
    """``program_present`` 只认 JSON 布尔真值：字符串 ``"true"`` 之类不算已就位。"""
    components = _components()
    components["nats"]["program_present"] = "true"
    payload = {"components": components, "intents": _intents()}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    assert excinfo.value.code == "os.target_unverified"
    assert "nats" in str(excinfo.value)


def test_install_fails_closed_when_a_component_entry_is_not_an_object() -> None:
    """组件条目形状不对（不是对象）同样无法验证：判失败，不去猜它是否就位。"""
    components = _components()
    components["nats"] = True
    payload = {"components": components, "intents": _intents()}

    with pytest.raises(executor.ExecutorError) as excinfo:
        executor.assert_installed_programs(_operation(), _outcome(payload))

    assert excinfo.value.code == "os.target_unverified"
    assert "nats" in str(excinfo.value)
