"""数据库验收守卫（设计 §9.49「配置 DSN 的验收任务不得静默跳过」）。"""

from __future__ import annotations

import pytest

import support


def test_no_password_and_no_configured_db_is_skippable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PGPW", raising=False)
    monkeypatch.delenv("DFC_TEST_DB", raising=False)
    assert support.pg_acceptance_gap() == ""


def test_configured_db_without_password_is_a_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PGPW", raising=False)
    gap = support.pg_acceptance_gap("dfc_test_guard")
    assert gap and "DFC_TEST_DB" in gap and "§9.49" in gap


def test_configured_db_via_env_without_password_is_a_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_PGPW", raising=False)
    monkeypatch.setenv("DFC_TEST_DB", "dfc_test_guard_env")
    gap = support.pg_acceptance_gap()
    assert gap and "dfc_test_guard_env" in gap


def test_password_present_means_no_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_PGPW", "x")
    monkeypatch.setenv("DFC_TEST_DB", "dfc_test_guard")
    assert support.pg_acceptance_gap() is None
