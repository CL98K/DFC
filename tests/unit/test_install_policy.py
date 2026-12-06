"""安装目录策略（`dfc/services/node/install_policy.py`）的离线单测。

钉住的是《部署与运维》:83/:97/:144/:146/:152 与接口契约 :1331/:1336 的口径，不改实现、
不连库、不起 API：

- 安装位置由用户自选，**不以安装允许根白名单拒绝**（契约 :1331/:1336，
  《部署与运维》:144「白名单…仍拒绝文件系统根和受保护目录重叠」）；
- 与受保护目录**相同或互为祖先**一律拒绝，且祖先判断按路径段，不用字符串前缀
  （《部署与运维》:152、契约 :1681 策略摘要的口径依据）；
- 缺该节点的受保护目录条目 / 空清单 / 格式不对一律 fail-closed（《部署与运维》:146）；
- 相对路径、穿越、UNC/设备命名空间在规范化阶段就拒绝（《部署与运维》:152）。
"""

from __future__ import annotations

import json

import pytest

from dfc.services.node import install_policy
from dfc.services.node.install_policy import InstallPolicyError

NODE_ID = "node-ops2b"
PROTECTED = "/opt/dfc/nats-data"


@pytest.fixture()
def declared(monkeypatch: pytest.MonkeyPatch) -> None:
    """控制面声明该节点的受保护目录（部署键，按节点登记的 JSON 对象）。"""
    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV, json.dumps({NODE_ID: [PROTECTED]}, ensure_ascii=False)
    )


@pytest.fixture()
def legacy_roots(monkeypatch: pytest.MonkeyPatch) -> None:
    """残留的安装允许根配置：装在 /opt/dfc 下本来会被它放行（用于证明白名单已被撤销）。"""
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", "/opt/dfc")
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", "D:\\DFC")


# --------------------------------------------------------------------------- #
# 1. 允许根白名单已撤销，受保护目录仍然判定
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("install_dir", "label"),
    [
        (PROTECTED, "相同路径"),
        ("/opt/dfc", "安装目录是受保护目录的祖先"),
        (f"{PROTECTED}/runtime", "安装目录是受保护目录的子孙"),
    ],
)
def test_protected_conflict_still_rejected_after_allow_roots_revoked(
    declared: None, legacy_roots: None, install_dir: str, label: str
) -> None:
    """《部署与运维》:152 / 契约 :1331/:1336：白名单撤销只放开「装在哪」，不放开数据目录。

    这里同时在环境里留着安装允许根配置（`DFC_NODE_INSTALL_ROOTS_LINUX=/opt/dfc`），
    按旧口径这三个目录都「在允许根白名单内」；受保护目录判定与白名单正交，仍然必须拒绝。
    """

    with pytest.raises(InstallPolicyError) as exc:
        install_policy.check_install_dir(install_dir, windows=False, node_id=NODE_ID)

    assert "受保护目录" in str(exc.value), label
    assert exc.value.__class__ is InstallPolicyError


def test_allow_roots_are_ignored_for_a_clean_directory(
    declared: None, legacy_roots: None
) -> None:
    """《部署与运维》:83/:144 / 契约 :1336：不在任何允许根里的自选目录也要受理。"""

    install_policy.check_install_dir("/srv/dfc-ops2b/node", windows=False, node_id=NODE_ID)
    install_policy.check_install_dir(
        "/opt/dfcx/nats", windows=False, node_id=NODE_ID, require_roots=True
    )
    # require_roots 只是签名兼容参数，取 true/false 都不改变判定（:152「不是安装根」）。
    install_policy.check_install_dir(
        "/opt/dfcx/nats", windows=False, node_id=NODE_ID, require_roots=False
    )


def test_ancestor_check_is_by_segment_not_string_prefix(
    declared: None, legacy_roots: None
) -> None:
    """《部署与运维》:152：`/opt/dfc/nats-data-old` 与受保护目录只是前缀相同，必须放行。"""

    install_policy.check_install_dir(
        "/opt/dfc/nats-data-old", windows=False, node_id=NODE_ID
    )
    install_policy.check_install_dir("/opt/dfc/nats-data.bak", windows=False, node_id=NODE_ID)

    # 而真正的子孙目录仍然拒绝（同一份清单、同一进程内两种结论）。
    with pytest.raises(InstallPolicyError, match="受保护目录"):
        install_policy.check_install_dir(
            "/opt/dfc/nats-data/journal", windows=False, node_id=NODE_ID
        )


def test_windows_protected_conflict_ignores_case_and_separator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """《部署与运维》:152：Windows 按卷与规范化大小写/分隔符比较，大小写变体同样拒绝。"""

    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV, json.dumps({NODE_ID: ["D:\\DFC\\nats-data"]})
    )

    for install_dir in ("d:\\dfc\\NATS-DATA", "D:/DFC/Nats-Data/sub", "D:\\DFC"):
        with pytest.raises(InstallPolicyError, match="受保护目录"):
            install_policy.check_install_dir(install_dir, windows=True, node_id=NODE_ID)

    install_policy.check_install_dir("d:\\dfc\\nats-data-old", windows=True, node_id=NODE_ID)


# --------------------------------------------------------------------------- #
# 2. 受保护目录清单：缺项 / 空清单 / 格式不对一律 fail-closed
# --------------------------------------------------------------------------- #
def test_declared_protected_requires_entry_for_this_node(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """《部署与运维》:146：缺节点条目、空清单、不完整都拒绝安装（不能当成「没问题」）。"""

    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV, json.dumps({"other-node": [PROTECTED]})
    )
    with pytest.raises(InstallPolicyError) as exc:
        install_policy._declared_protected(NODE_ID)
    assert NODE_ID in str(exc.value) and "登记受保护目录清单" in str(exc.value)

    # 即便调用方给了登记归属，缺声明清单也是拒绝（登记项只是补充，见 protected_paths）。
    with pytest.raises(InstallPolicyError):
        install_policy.check_install_dir(
            "/srv/dfc-ops2b/node",
            windows=False,
            node_id=NODE_ID,
            registered={"install_dir": "/srv/dfc-ops2b/node"},
        )


@pytest.mark.parametrize(
    ("env_json", "label"),
    [
        ("[]", "顶层是数组而不是按节点登记的 JSON 对象"),
        (json.dumps({NODE_ID: []}), "该节点的清单为空"),
        (json.dumps({NODE_ID: "not-a-list"}), "清单不是数组"),
        (json.dumps({NODE_ID: [1]}), "清单里有非路径字符串"),
    ],
)
def test_declared_protected_rejects_empty_or_malformed_lists(
    monkeypatch: pytest.MonkeyPatch, env_json: str, label: str
) -> None:
    """《部署与运维》:146：空清单 / 非数组 / 非路径字符串一律拒绝，不做「猜一个默认值」。"""

    monkeypatch.setenv(install_policy.PROTECTED_PATHS_ENV, env_json)
    with pytest.raises(InstallPolicyError):
        install_policy._declared_protected(NODE_ID)
    assert label


def test_declared_protected_returns_normalized_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """《部署与运维》:146：声明清单是绝对路径数组，比较键去分隔符差异、按风格归一。"""

    monkeypatch.setenv(
        install_policy.PROTECTED_PATHS_ENV,
        json.dumps({NODE_ID: [PROTECTED + "/", "D:\\DFC\\nats-data"]}),
    )

    keys = install_policy._declared_protected(NODE_ID)

    # 尾部分隔符被去掉；Windows 条目按小写、`/` 分隔归一（与 _key 的比较口径一致）。
    assert keys == (PROTECTED, "d:/dfc/nats-data")


def test_protected_paths_merges_registered_extras(declared: None) -> None:
    """契约 :1688 / 《部署与运维》:146：登记里额外保留的位置与声明清单合并后再判。"""

    keys = install_policy.protected_paths(
        NODE_ID,
        registered={
            "install_dir": "/srv/x",
            "protected_paths": ["/srv/x/recovery", PROTECTED],
        },
    )

    assert keys == (PROTECTED, "/srv/x/recovery")

    with pytest.raises(InstallPolicyError, match="受保护目录"):
        install_policy.check_install_dir(
            "/srv/x/recovery/data",
            windows=False,
            node_id=NODE_ID,
            registered={"install_dir": "/srv/x", "protected_paths": ["/srv/x/recovery"]},
        )


# --------------------------------------------------------------------------- #
# 3. 规范化：相对路径、穿越、UNC/设备命名空间
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("raw", "windows"),
    [
        ("opt/dfc/nats", False),  # 相对路径
        ("dfc\\nats", True),  # Windows 相对路径
        ("/opt/dfc/../nats-data", False),  # 穿越（. 段被拒）
        ("./opt/dfc", False),
        ("//server/share/dfc", False),  # UNC
        ("\\\\server\\share\\dfc", True),
        ("\\\\?\\C:\\DFC\\nats", True),  # 设备命名空间
        ("/", False),  # 根目录
        ("C:/", True),  # 整个盘
    ],
)
def test_normalize_install_dir_rejects_unsafe_shapes(raw: str, windows: bool) -> None:
    """《部署与运维》:152：拒绝根、相对路径、UNC/设备命名空间及穿越。"""

    with pytest.raises(InstallPolicyError):
        install_policy.normalize_install_dir(raw, windows=windows, source="测试登记")


@pytest.mark.parametrize(
    ("raw", "windows", "expected"),
    [
        ("/srv/dfc-ops2b/node", False, "/srv/dfc-ops2b/node"),
        ("/srv/dfc-ops2b/node/", False, "/srv/dfc-ops2b/node"),
        ("D:/DFC/nats", True, "D:\\DFC\\nats"),
        ("d:\\DFC\\nats", True, "D:\\DFC\\nats"),
    ],
)
def test_normalize_install_dir_keeps_user_chosen_absolute_dir(
    raw: str, windows: bool, expected: str
) -> None:
    """契约 :1331：位置由用户自选，合法的本地绝对路径照原样（归一）接受。"""

    assert install_policy.normalize_install_dir(raw, windows=windows, source="测试登记") == expected
