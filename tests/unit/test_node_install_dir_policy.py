"""安装目录归属：移除「安装允许根白名单」后仍然守住「用户自选 + 保护目录」两条硬约束。

判据（`docs/design/接口契约.md` :1331/:1336）：安装位置由用户自选，登记期只校验 OS 路径
语法、绝对本地路径与**已知**保护目录冲突，不以未列入安装根白名单为由拒绝；受保护目录清单
缺失仍然 fail closed（《部署与运维》:103/107），因为那份清单保护的是数据本身。

这些用例把旧口径（``DFC_NODE_INSTALL_ROOTS_*`` 空即拒绝、目录必须落在某个根内）钉成
反面样本：留着的旧 env 必须被完全忽略。
"""

from __future__ import annotations

import json

import pytest

from dfc import config
from dfc.services.node import install_policy, node
from dfc.services.node.install_policy import InstallPolicyError

NODE_ID = "node-scan-1"
PROTECTED = "/opt/dfc/nats-data"


@pytest.fixture(autouse=True)
def _deploy(monkeypatch: pytest.MonkeyPatch) -> None:
    """配好受保护目录清单；白名单键**故意**全部缺席（它已不是准入条件）。"""
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_LINUX", raising=False)
    monkeypatch.delenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", raising=False)
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps({NODE_ID: [PROTECTED]}),
    )


# --------------------------------------------------------------------------- #
# 用户自选目录：不再有任何白名单
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("os_name", "install_dir"),
    [
        ("linux", "/srv/dfc/node"),
        ("linux", "/opt/dfcx/node"),  # 旧口径下「只是允许根的字符串前缀」会被拒
        ("windows", "D:/DFC/node"),
        ("windows", "E:\\工具 目录\\dfc node"),  # 空格与非 ASCII 都合法（契约 :1331）
    ],
)
def test_user_chosen_dir_is_accepted(os_name: str, install_dir: str) -> None:
    assert (
        install_policy.check_install_dir(
            install_dir, windows=os_name == "windows", node_id=NODE_ID
        )
        is None
    )


def test_legacy_roots_env_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """旧部署残留的白名单键既不再读，也不能成为拒绝理由。"""
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(["/opt/only-here"]))
    assert (
        install_policy.check_install_dir(
            "/srv/dfc/node", windows=False, node_id=NODE_ID
        )
        is None
    )
    assert not hasattr(config, "NODE_INSTALL_ROOTS_LINUX_ENV")
    assert not hasattr(config, "NODE_INSTALL_ROOTS_WINDOWS_ENV")
    assert not hasattr(config, "node_install_roots")
    assert not hasattr(install_policy, "ROOTS_LINUX_ENV")
    assert not hasattr(install_policy, "ROOTS_WINDOWS_ENV")
    assert not hasattr(install_policy, "allowed_roots")


def test_require_roots_argument_no_longer_changes_the_verdict() -> None:
    """``operations.py`` 仍在传 ``require_roots``；它只能是个兼容参数。"""
    for require_roots in (True, False):
        assert (
            install_policy.check_install_dir(
                "/srv/dfc/node",
                windows=False,
                node_id=NODE_ID,
                require_roots=require_roots,
            )
            is None
        )


# --------------------------------------------------------------------------- #
# 仍然守住的边界：保护目录冲突、清单缺失、路径非法
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "install_dir",
    [
        PROTECTED,  # 就是数据目录本身
        "/opt/dfc",  # 数据目录的上级
        f"{PROTECTED}/sub",  # 数据目录的下级
    ],
)
def test_protected_dir_conflict_is_still_rejected(install_dir: str) -> None:
    with pytest.raises(InstallPolicyError) as exc:
        install_policy.check_install_dir(
            install_dir, windows=False, node_id=NODE_ID
        )
    assert "受保护目录" in str(exc.value)


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "{}",
        json.dumps({"another-node": ["/opt/dfc/nats-data"]}),
        json.dumps({NODE_ID: []}),
        '{"%s": ' % NODE_ID,
    ],
)
def test_missing_or_broken_protected_list_still_fails_closed(
    raw: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """没有可信的保护目录清单就无法证明安装位置安全 → 宁可拒绝（fail closed）。"""
    if raw is None:
        monkeypatch.delenv(install_policy.PROTECTED_PATHS_ENV, raising=False)
    else:
        monkeypatch.setenv(install_policy.PROTECTED_PATHS_ENV, raw)
    with pytest.raises(InstallPolicyError):
        install_policy.check_install_dir(
            "/srv/dfc/node", windows=False, node_id=NODE_ID
        )


@pytest.mark.parametrize(
    ("os_name", "install_dir"),
    [
        ("linux", "/"),  # 根目录
        ("linux", "opt/dfc/node"),  # 相对路径
        ("linux", "//server/share/dfc"),  # UNC
        ("windows", "C:/"),  # 整个盘
        ("windows", "dfc/node"),  # 相对路径
        ("windows", "\\\\server\\share\\dfc"),  # UNC
    ],
)
def test_path_shape_checks_are_still_enforced(os_name: str, install_dir: str) -> None:
    with pytest.raises(InstallPolicyError):
        install_policy.normalize_install_dir(
            install_dir, windows=os_name == "windows", source="安装目录"
        )


# --------------------------------------------------------------------------- #
# 摘要口径
# --------------------------------------------------------------------------- #
def test_policy_version_bumped_and_digest_ignores_removed_roots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """白名单从摘要里去掉后必须换版本，否则新旧摘要会被当成同一份策略。"""
    assert install_policy.POLICY_VERSION == 3
    before = install_policy.policy_digest(False, NODE_ID)
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(["/opt/only-here"]))
    after = install_policy.policy_digest(False, NODE_ID)
    assert before == after


def test_digest_still_changes_with_the_protected_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = install_policy.policy_digest(False, NODE_ID)
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps({NODE_ID: [PROTECTED, "/var/lib/dfc-restore"]}),
    )
    assert install_policy.policy_digest(False, NODE_ID) != before


# --------------------------------------------------------------------------- #
# 登记校验（dfc/services/node/node.py）：位置自选，但已知保护目录不能碰
# --------------------------------------------------------------------------- #
def test_registration_accepts_any_absolute_dir(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """新节点此刻还没有自己的保护清单：这本身不能成为登记拒绝的理由。"""
    monkeypatch.setenv(install_policy.PROTECTED_PATHS_ENV, json.dumps({}))
    assert node._install_dir_value("/srv/dfc/node", os_value="linux") == "/srv/dfc/node"
    assert (
        node._install_dir_value("E:\\tools\\dfc node", os_value="windows")
        == "E:\\tools\\dfc node"
    )


def test_registration_rejects_dir_overlapping_a_declared_protected_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """契约 :1336 的「已知保护目录」= 部署清单里任何节点已登记的保护目录。"""
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps({NODE_ID: [PROTECTED], "other-node": ["/var/lib/dfc-restore"]}),
    )
    for install_dir in (PROTECTED, "/opt/dfc", "/var/lib/dfc-restore/win"):
        with pytest.raises(Exception) as exc:  # ApiError("node.install_dir_invalid")
            node._install_dir_value(install_dir, os_value="linux")
        assert "保护目录" in str(exc.value)


def test_registration_ignores_unknown_os(monkeypatch: pytest.MonkeyPatch) -> None:
    """远端 OS 未知时登记只做原样清洗，不猜路径风格（原行为保留）。"""
    monkeypatch.setenv(install_policy.PROTECTED_PATHS_ENV, json.dumps({}))
    assert node._install_dir_value("/srv/dfc/node", os_value=None) == "/srv/dfc/node"


def test_known_protected_entries_is_the_union_of_all_nodes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps(
            {
                NODE_ID: [PROTECTED],
                "other-node": ["/var/lib/dfc-restore"],
                "broken-node": ["relative/path"],  # 非法项跳过，不毒化整份清单
            }
        ),
    )
    entries = node._known_protected_entries()
    assert PROTECTED in entries
    assert "/var/lib/dfc-restore" in entries
    assert all("/" in entry for entry in entries)


def test_known_protected_entries_is_empty_without_a_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(install_policy.PROTECTED_PATHS_ENV, raising=False)
    assert node._known_protected_entries() == ()
