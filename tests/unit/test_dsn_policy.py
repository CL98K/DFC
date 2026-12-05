"""PG 连接 TLS 策略单测（台账 §3.6 第 28 条；设计 `docs/design/部署与运维.md:193-194`）。

只覆盖纯函数与「建池前拒启」的替身用例：不连真实库、不需要 `DFC_PGPW`。
真实的 `verify-full` 握手、证书轮换与 PG 17.x 行为不在本文件覆盖范围。
"""

from __future__ import annotations

from pathlib import Path

import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from dfc import config
from dfc.store.dsn_policy import enforce_tls
from dfc.store.pg import Database

URL_NO_SSL = "postgresql://dfc:pw@db.internal:5432/dfc"
URL_PREFER = "postgresql://dfc:pw@db.internal:5432/dfc?sslmode=prefer"
URL_DISABLE = "postgresql://dfc:pw@db.internal:5432/dfc?sslmode=disable"


@pytest.fixture()
def ca(tmp_path: Path) -> Path:
    path = tmp_path / "root.crt"
    path.write_text("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n")
    return path


def test_url_missing_sslmode_is_upgraded(ca: Path) -> None:
    out = enforce_tls(URL_NO_SSL, required=True, sslrootcert=str(ca))
    params = conninfo_to_dict(out)

    assert params["sslmode"] == "verify-full"
    assert params["sslrootcert"] == str(ca)
    # 其它连接参数不能被改写/丢失
    assert (params["host"], params["port"], params["dbname"], params["user"]) == (
        "db.internal",
        "5432",
        "dfc",
        "dfc",
    )
    assert params["password"] == "pw"


def test_url_prefer_is_upgraded_from_env(ca: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_PG_SSLROOTCERT", str(ca))

    out = enforce_tls(URL_PREFER, required=True)

    assert conninfo_to_dict(out)["sslmode"] == "verify-full"
    assert conninfo_to_dict(out)["sslrootcert"] == str(ca)


def test_keyword_dsn_missing_sslmode_is_upgraded(ca: Path) -> None:
    dsn = "host=db.internal port=5432 dbname=dfc user=dfc password=pw"

    out = enforce_tls(dsn, required=True, sslrootcert=str(ca))
    params = conninfo_to_dict(out)

    assert params["sslmode"] == "verify-full"
    assert params["sslrootcert"] == str(ca)
    assert params["host"] == "db.internal"


def test_keyword_dsn_weak_mode_is_upgraded_keeping_sslrootcert(ca: Path) -> None:
    dsn = make_conninfo(
        host="db.internal", dbname="dfc", user="dfc", sslmode="allow", sslrootcert=str(ca)
    )

    out = enforce_tls(dsn, required=True)
    params = conninfo_to_dict(out)

    assert params["sslmode"] == "verify-full"
    assert params["sslrootcert"] == str(ca)


def test_existing_verify_full_is_left_untouched(ca: Path) -> None:
    dsn = make_conninfo(
        host="db.internal",
        port="5432",
        dbname="dfc",
        user="dfc",
        sslmode="verify-full",
        sslrootcert=str(ca),
    )

    assert enforce_tls(dsn, required=True) == dsn


def test_verify_full_without_ca_uses_system_trust(ca: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 已显式写 verify-full 且没给 CA：允许依赖系统信任链，不强行注入。
    monkeypatch.delenv("DFC_PG_SSLROOTCERT", raising=False)
    dsn = "postgresql://dfc:pw@db.internal:5432/dfc?sslmode=verify-full"

    assert enforce_tls(dsn, required=True) == dsn


def test_verify_full_injects_env_ca(ca: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_PG_SSLROOTCERT", str(ca))
    dsn = "postgresql://dfc:pw@db.internal:5432/dfc?sslmode=verify-full"

    out = enforce_tls(dsn, required=True)

    assert conninfo_to_dict(out)["sslrootcert"] == str(ca)


def test_disable_is_rejected_when_tls_required() -> None:
    with pytest.raises(config.ConfigError) as excinfo:
        enforce_tls(URL_DISABLE, required=True)

    message = str(excinfo.value)
    assert "common.bad_config" in message
    assert "disable" in message


def test_disable_is_allowed_when_switch_is_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_PG_REQUIRE_TLS", "0")

    assert enforce_tls(URL_DISABLE) == URL_DISABLE


def test_missing_rootcert_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PG_SSLROOTCERT", raising=False)

    with pytest.raises(config.ConfigError) as excinfo:
        enforce_tls(URL_NO_SSL, required=True)

    message = str(excinfo.value)
    assert "common.bad_config" in message
    assert "sslrootcert" in message
    assert "verify-full" in message


def test_nonexistent_rootcert_is_rejected(tmp_path: Path) -> None:
    missing = tmp_path / "not-there.crt"

    with pytest.raises(config.ConfigError) as excinfo:
        enforce_tls(URL_PREFER, required=True, sslrootcert=str(missing))

    message = str(excinfo.value)
    assert "common.bad_config" in message
    assert "sslrootcert" in message


def test_explicit_bad_rootcert_is_rejected_even_when_not_required(tmp_path: Path) -> None:
    missing = tmp_path / "not-there.crt"
    dsn = make_conninfo(
        host="127.0.0.1", dbname="dfc", sslmode="disable", sslrootcert=str(missing)
    )

    with pytest.raises(config.ConfigError) as excinfo:
        enforce_tls(dsn, required=False)

    assert "common.bad_config" in str(excinfo.value)


def test_default_follows_production_env(ca: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PG_REQUIRE_TLS", raising=False)
    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.setenv("DFC_PG_SSLROOTCERT", str(ca))

    out = enforce_tls(URL_NO_SSL)

    assert conninfo_to_dict(out)["sslmode"] == "verify-full"


def test_default_allows_local_instance_in_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PG_REQUIRE_TLS", raising=False)
    monkeypatch.setenv("DFC_ENV", "dev")
    dsn = "postgresql://dfc:pw@127.0.0.1:5432/dfc"

    assert enforce_tls(dsn) == dsn


def test_invalid_switch_value_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_PG_REQUIRE_TLS", "maybe")

    with pytest.raises(config.ConfigError):
        enforce_tls(URL_NO_SSL)


def test_pool_refuses_to_start_with_disable(monkeypatch: pytest.MonkeyPatch) -> None:
    """建池前就拒启：不能等到连接成功/失败才暴露部署不安全。"""

    monkeypatch.setenv("DFC_PG_REQUIRE_TLS", "1")

    with pytest.raises(config.ConfigError) as excinfo:
        Database(URL_DISABLE, name="dfc-tls-test", min_size=1, max_size=1)

    assert "common.bad_config" in str(excinfo.value)


def test_pool_accepts_exempted_local_dsn() -> None:
    """豁免路径仍可建池（不连库）：本机/测试实例靠显式 required=False 放行。"""

    db = Database(
        "postgresql://dfc:pw@127.0.0.1:5432/dfc?sslmode=disable",
        name="dfc-tls-test-exempt",
        min_size=1,
        max_size=1,
        require_tls=False,
    )
    # 池未 open，无需 close；只证明建池前的策略没有误杀本机豁免路径。
    assert "sslmode=disable" in db._conninfo
