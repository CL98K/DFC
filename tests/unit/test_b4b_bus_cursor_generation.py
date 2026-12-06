"""B4/#25 回归：总线快照 cursor 必须绑定「不可复用的启动代 + 序列」。

设计裁定（`docs/impl/文档与实现差异.md` §5.3 第 25 行）要求：单实例也须用
不可复用的启动 incarnation + 序列，以及 scope/filter/权限修订，让跨启动（或另一
API 实例）的旧 cursor 明确 409，而不是静默命中另一份快照。

旧实现 `bus_snapshot.py` 的 `snapshot_id` 只有 `{bucket}-{scope_fingerprint}`：

* 进程重启后仍在同一个 10 秒桶内、且指纹未变（同一用户、同一过滤）时会构建出
  **同一个** `snapshot_id`，客户端手里的旧 cursor 于是页进了重启后那份新快照
  （`load()` 命中，`scope_fingerprint` 也一致，`bus.py:_load_snapshot` 的校验全部通过）；
* 多 API 实例并行时同理：A 实例下发 cursor，B 实例同桶同指纹构建快照 → 旧 cursor 在
  B 上命中 B 自己的数据。

本文件只测 `bus_snapshot` 的纯函数/内存行为，不碰数据库。
"""

from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timedelta, timezone

import pytest

from dfc.services.system import bus_snapshot


def _at(offset_seconds: int = 0) -> datetime:
    base = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)
    return base + timedelta(seconds=offset_seconds)


@pytest.fixture(autouse=True)
def _clean_cache(monkeypatch):
    """每个用例独占一份快照缓存，避免串用例（真实进程重启即清空）。"""
    monkeypatch.setattr(bus_snapshot, "_snapshots", OrderedDict(), raising=False)
    monkeypatch.setattr(bus_snapshot, "_builds", {}, raising=False)
    yield


def test_snapshot_id_binds_start_incarnation_and_sequence(monkeypatch):
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "inc0001", raising=False)
    snapshot = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at())
    assert "inc0001" in snapshot.snapshot_id, (
        f"snapshot_id 必须携带启动代：{snapshot.snapshot_id}"
    )
    # 只有 `<bucket>-<fp>` 两段是不够的：必须还有代与序列
    assert snapshot.snapshot_id != f"{snapshot.bucket}-fp1"


def test_sequence_grows_within_one_incarnation(monkeypatch):
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "inc0002", raising=False)
    first = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at())
    # 换桶（下一个采样桶）→ 新快照，序列必须严格递增
    second = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at(30))
    assert second.bucket > first.bucket
    assert second.snapshot_id != first.snapshot_id
    assert bus_snapshot.decode_cursor(bus_snapshot.encode_cursor(first.snapshot_id, 0))[0] == (
        first.snapshot_id
    )


def test_same_bucket_same_fingerprint_stays_idempotent(monkeypatch):
    """同桶同指纹仍是一次构建（契约：不为同一请求固化第二份数据）。"""
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "inc0003", raising=False)
    first = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at())
    again = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at(1))
    assert again.snapshot_id == first.snapshot_id
    assert again is first


def test_restart_in_same_bucket_makes_old_cursor_stale(monkeypatch):
    """重启（新启动代）后同桶同指纹 → 旧 cursor 必须取不到快照（上层 409）。"""
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "inc-before", raising=False)
    before = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at())
    old_cursor = bus_snapshot.encode_cursor(before.snapshot_id, 0)

    # 模拟进程重启：内存清空 + 新的启动代
    monkeypatch.setattr(bus_snapshot, "_snapshots", OrderedDict(), raising=False)
    monkeypatch.setattr(bus_snapshot, "_builds", {}, raising=False)
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "inc-after", raising=False)

    rebuilt = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at(2))
    assert rebuilt.bucket == before.bucket
    assert rebuilt.scope_fingerprint == before.scope_fingerprint
    assert rebuilt.snapshot_id != before.snapshot_id

    snapshot_id, offset = bus_snapshot.decode_cursor(old_cursor)
    assert offset == 0
    assert bus_snapshot.load(snapshot_id, at=_at(3)) is None


def test_other_instance_cannot_serve_foreign_cursor(monkeypatch):
    """另一实例同桶同指纹构建自己的快照 → 旧 snapshot_id 不命中（不静默串数据）。"""
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "instance-a", raising=False)
    mine = bus_snapshot.build(["exec-a"], scope_fingerprint="fp1", at=_at())

    monkeypatch.setattr(bus_snapshot, "_snapshots", OrderedDict(), raising=False)
    monkeypatch.setattr(bus_snapshot, "_builds", {}, raising=False)
    monkeypatch.setattr(bus_snapshot, "_INCIDENT", "instance-b", raising=False)
    theirs = bus_snapshot.build(["exec-b"], scope_fingerprint="fp1", at=_at(1))

    assert theirs.snapshot_id != mine.snapshot_id
    assert bus_snapshot.load(mine.snapshot_id, at=_at(2)) is None


def test_incarnation_is_non_empty_and_stable_within_process():
    token = bus_snapshot.start_incarnation()
    assert token and isinstance(token, str)
    assert bus_snapshot.start_incarnation() == token
