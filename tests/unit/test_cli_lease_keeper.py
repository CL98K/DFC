"""角色租约的**独立有界续期任务**（台账 67；`docs/design/部署与运维.md:255`）。

台账 67 的判据是三件事，缺一不可：

1. **独立**：续期由角色自己的有界任务按固定周期做，不挂在业务回合尾巴上。
   历史实现把 `renew_role_lease()` 放在 `while` 循环末尾（`dfc/cli/resource.py`
   的 `--interval` 默认 300 秒、`dfc/cli/node_agent.py` 的扫描周期 30 秒、
   `dfc/cli/scheduler.py` 的每小时保留期清理），所以业务一长就漂出 90 秒 TTL——
   这正是「60 秒只是缓解」的原因。
2. **有界周期**：周期不大于当前 TTL 的三分之一（90 秒 → 30 秒）。
3. **失租即止**：续期返回 False（被接管）或抛异常（PG 延迟/断连 = 结果 unknown）
   都必须置 `lost`、停止受理新工作，且不得伪造成功、不得删行、不得代他人续租。

本文件全部用桩替换 `common.renew_role_lease`，不起进程、不连库、不碰文件系统。
"""

from __future__ import annotations

import asyncio
import inspect

import pytest

from dfc.cli import common


class _Db:
    """续期只走一条 `UPDATE ... WHERE role/scope/owner/epoch`，测试里不需要真连接。"""


def _stub_renew(monkeypatch: pytest.MonkeyPatch, results: list[bool | BaseException]):
    """按顺序回放续租结果；用完后重复最后一个。"""
    calls: list[dict[str, object]] = []

    async def _renew(db, **kwargs):
        calls.append(dict(kwargs))
        index = min(len(calls) - 1, len(results) - 1)
        value = results[index]
        if isinstance(value, BaseException):
            raise value
        return value

    monkeypatch.setattr(common, "renew_role_lease", _renew)
    return calls


def _keeper(epoch: int = 3, ttl: float = 0.6) -> common.LeaseKeeper:
    return common.LeaseKeeper(
        _Db(),
        role="scheduler",
        scope="role",
        owner_instance_id="scheduler@Test:1",
        epoch=epoch,
        ttl_seconds=ttl,
    )


def test_renew_interval_never_exceeds_third_of_ttl() -> None:
    # 90 秒 TTL → 30 秒；更长的显式值被截断，更短的值允许（更保守）
    assert common.lease_renew_interval(90.0) == pytest.approx(30.0)
    assert common.lease_renew_interval(90.0, override=60.0) == pytest.approx(30.0)
    assert common.lease_renew_interval(90.0, override=5.0) == pytest.approx(5.0)
    # 退化输入不能算出 0 或负数：0 周期会把续期变成忙等
    assert common.lease_renew_interval(0.0) > 0
    assert common.lease_renew_interval(-1.0) > 0


@pytest.mark.asyncio
async def test_keeper_renews_on_its_own_cadence_while_business_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """业务阻塞 3 个周期，续期仍按自己的节奏发生（解耦的实质）。"""
    calls = _stub_renew(monkeypatch, [True])
    keeper = _keeper(ttl=0.6)  # 周期 0.2
    assert keeper.interval == pytest.approx(0.2)

    await keeper.start()
    try:
        # 模拟「业务一轮比 TTL 还长」：这里阻塞 0.75 秒，远超单个续期周期
        await asyncio.sleep(0.75)
    finally:
        await keeper.stop()

    assert keeper.renewals >= 3, f"续期次数 {keeper.renewals}，业务阻塞期间没有独立续期"
    assert keeper.lost is False
    # 续租必须带原 owner/epoch（不得替未知旧实例续租）
    assert calls
    for kwargs in calls:
        assert kwargs["epoch"] == 3
        assert kwargs["owner_instance_id"] == "scheduler@Test:1"


@pytest.mark.asyncio
async def test_taken_over_marks_lost_and_blocks_new_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_renew(monkeypatch, [True, False])  # 第二次续租发现已被接管
    keeper = _keeper(ttl=0.3)  # 周期 0.1

    await keeper.start()
    try:
        await asyncio.sleep(0.35)
        assert keeper.lost is True
        assert keeper.lost_reason == "taken_over"
        with pytest.raises(common.LeaseLostError) as excinfo:
            keeper.require_held()
        assert excinfo.value.reason == "taken_over"
        assert keeper.renewals == 1, "失租后不得继续续租（不得替旧实例续租）"
    finally:
        await keeper.stop()


@pytest.mark.asyncio
async def test_renew_error_is_treated_as_unknown_and_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PG 延迟/断连 → 结果 unknown：按失租处理，且不把异常抛给业务循环。"""
    _stub_renew(monkeypatch, [RuntimeError("pool timeout")])
    keeper = _keeper(ttl=0.3)

    await keeper.start()
    try:
        await asyncio.sleep(0.25)
        assert keeper.lost is True
        assert (keeper.lost_reason or "").startswith("renew_error:RuntimeError")
        assert keeper.failures == 1
        with pytest.raises(common.LeaseLostError):
            keeper.require_held()
    finally:
        await keeper.stop()


def test_lost_maps_to_existing_exit_code_4() -> None:
    """失租复用 `LeaseHeldError` 的既有退出码 4 映射，不新增处理器。"""
    error = common.LeaseLostError("scheduler", "role", reason="taken_over")
    assert isinstance(error, common.LeaseHeldError)
    assert error.reason == "taken_over"
    assert "停止受理新工作" in str(error)


def test_role_loops_no_longer_renew_inline() -> None:
    """回归守卫：三个角色的业务循环里不能再出现回合尾续租。"""
    from dfc.cli import node_agent, resource, scheduler

    for module in (scheduler, resource, node_agent):
        source = inspect.getsource(module._serve)
        assert "renew_role_lease" not in source, f"{module.__name__} 仍在业务循环里续租"
        assert "LeaseKeeper(" in source, f"{module.__name__} 没有接入独立续期任务"


@pytest.mark.asyncio
async def test_stop_is_idempotent_and_safe_before_start() -> None:
    keeper = _keeper()
    await keeper.stop()  # 未启动就停：不得抛
    await keeper.start()
    await keeper.stop()
    await keeper.stop()
    assert keeper._task is None
