"""`dfc.runtime.resources` 的对外表面：只导出真正活着、并且真有人用的东西。

D-135 的处置口径是「不留实现了但没人用的状态」（task-40）：`cache` 整模块、
`store.pin_version` / `unpin_version` 封装、`read_published` 薄壳都删了，`verify_payload`
换成收字节的 `verify_payload_bytes` 并真的接进了版本行读路径。这个文件把那句话变成
可执行的断言——空壳再被顺手加回来时会直接红，而不是等人半年后做一次全仓 grep。
"""

from __future__ import annotations

import importlib

import pytest

from dfc.runtime import resources
from dfc.runtime.resources import store as resource_store

#: 已删除的符号：`__all__` 里不该有，模块上也取不到。
GONE = (
    "cache",
    "Materialized",
    "pin_version",
    "unpin_version",
    "read_published",
    "verify_payload",
)


def test_every_exported_name_resolves() -> None:
    missing = [name for name in resources.__all__ if not hasattr(resources, name)]
    assert missing == [], f"__all__ 里有导不出来的名字：{missing}"


def test_exports_are_unique() -> None:
    assert len(set(resources.__all__)) == len(resources.__all__)


@pytest.mark.parametrize("name", GONE)
def test_dead_surface_is_gone(name: str) -> None:
    assert name not in resources.__all__
    assert not hasattr(resources, name)


def test_cache_module_is_really_deleted() -> None:
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("dfc.runtime.resources.cache")

# --------------------------------------------------------------------------- #
# materialize：D-160（架构 §3.2.1）恢复的对外面，不再是死面
# --------------------------------------------------------------------------- #
def test_materialize_surface_is_back_by_design() -> None:
    """`materialize` 是 D-160（架构 §3.2.1）按设计恢复的只读物化模块，不是死面。

    task-40 把 `materialize` 列进 GONE 的前提是「实现了但没人用」；task-59 按
    §3.2.1「每台 worker 机按版本生成只读 mmap 快照+查找索引，step 子进程只读
    映射」把它重新接进材料化链路，所以这里改成正面断言：模块可导入、包级
    导出的名字都在 `__all__` 里且真的取得到。
    """
    module = importlib.import_module("dfc.runtime.resources.materialize")
    assert module is resources.materialize
    for name in ("materialize", "open_artifact", "MaterializedVersion", "artifact_path"):
        assert name in resources.__all__, f"{name} 应随 materialize 一起对外导出"
        assert hasattr(resources, name), f"__all__ 里的 {name} 取不到"
    assert resources.open_artifact is module.open_artifact


@pytest.mark.parametrize(
    "name",
    ("codec", "refresh", "store", "get_version", "pins_of", "prune_versions",
     "publish", "refresh_due", "verify_payload_bytes"),
)
def test_live_surface_is_exported(name: str) -> None:
    assert name in resources.__all__
    assert hasattr(resources, name)


# --------------------------------------------------------------------------- #
# verify_payload_bytes：收字节、三档失败都要分开报
# --------------------------------------------------------------------------- #
def test_verify_payload_bytes_accepts_matching_bytes() -> None:
    payload = b"PK\x03\x04 fake snapshot"
    resource_store.verify_payload_bytes(
        payload,
        sha256=resources.digest(payload),
        size_bytes=len(payload),
        version_id="ver_ok",
    )


def test_verify_payload_bytes_reports_missing_payload() -> None:
    with pytest.raises(resource_store.ResourceError) as excinfo:
        resource_store.verify_payload_bytes(
            None, sha256="0" * 64, size_bytes=0, version_id="ver_missing"
        )
    assert excinfo.value.kind == "missing_payload"


def test_verify_payload_bytes_reports_checksum_mismatch() -> None:
    with pytest.raises(resource_store.ResourceError) as excinfo:
        resource_store.verify_payload_bytes(
            b"abc", sha256="f" * 64, size_bytes=3, version_id="ver_bad_hash"
        )
    assert excinfo.value.kind == "checksum_mismatch"


def test_verify_payload_bytes_reports_size_mismatch() -> None:
    payload = b"abc"
    with pytest.raises(resource_store.ResourceError) as excinfo:
        resource_store.verify_payload_bytes(
            payload,
            sha256=resources.digest(payload),
            size_bytes=len(payload) + 1,
            version_id="ver_bad_size",
        )
    assert excinfo.value.kind == "size_mismatch"
