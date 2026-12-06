"""Role-file startup gates; no database, network or real subprocesses."""
from __future__ import annotations

import json

import pytest

from dfc.cli import monitor, preflight


class Child:
    pid = 12345

    def poll(self):
        return None

    def terminate(self):
        pass


def role_file(tmp_path, role="resource", text=None):
    path = tmp_path / f"dfc-{role}.env"
    path.write_text(text if text is not None else "DFC_ENV=test\nDFC_DB_DSN=postgresql://role:role-password@localhost/role_db\n", encoding="utf-8")
    return path


def test_missing_file_never_inherits_monitor_credentials(tmp_path):
    with pytest.raises(preflight.StartupGateError, match="^role_env_unavailable$"):
        preflight.role_child_environment("resource", env={"DFC_DB_DSN": "monitor-secret"}, directory=str(tmp_path))


@pytest.mark.parametrize("text", [
    "DFC_ENV=test\n",
    "DFC_ENV=test\nDFC_DB_DSN=\n",
    "DFC_ENV=test\nDFC_DB_DSN=not-a-connection-string\n",
    "DFC_ENV=invalid\nDFC_DB_DSN=dbname=test\n",
    "DFC_ENV=production\nDFC_DB_DSN=dbname=test\n",
    "DFC_ENV=test\nDFC_DB_DSN=dbname=test\nDFC_SECRET_KEY=bad-secret\n",
    "DFC_ENV=test\nDFC_DB_DSN=dbname=test\nNOT_AN_ASSIGNMENT\n",
    "DFC_ENV=test\nDFC_DB_DSN='unterminated\n",
    "DFC_ENV=test\nDFC_DB_DSN=dbname=test\nDFC_DB_DSN=dbname=other\n",
])
def test_invalid_role_configuration_is_safe(tmp_path, text):
    role_file(tmp_path, text=text)
    with pytest.raises(preflight.StartupGateError) as error:
        preflight.role_child_environment("resource", env={}, directory=str(tmp_path))
    assert str(error.value) in {"role_env_invalid", "role_env_invalid_config"}
    assert "bad-secret" not in str(error.value)
    assert "connection-string" not in str(error.value)


@pytest.mark.parametrize("role", ["api", "sched", "resource", "node"])
def test_role_files_are_isolated_and_sched_uses_scheduler_policy(tmp_path, role):
    role_file(tmp_path, role)
    result = preflight.role_child_environment(role, env={"PATH": "path", "DFC_DB_DSN": "monitor-secret", "DFC_SECRET_KEY": "monitor-key", "DFC_NATS_TOKEN": "monitor-token"}, directory=str(tmp_path))
    assert result["PATH"] == "path"
    assert result["DFC_DB_DSN"].startswith("postgresql://role:")
    assert "DFC_SECRET_KEY" not in result
    assert "DFC_NATS_TOKEN" not in result


def test_unreadable_and_invalid_encoding_are_configuration_errors(tmp_path, monkeypatch):
    path = role_file(tmp_path)
    path.write_bytes(b"\xff")
    with pytest.raises(preflight.StartupGateError, match="role_env_unavailable"):
        preflight.role_child_environment("resource", env={}, directory=str(tmp_path))
    from pathlib import Path

    def denied(*args, **kwargs):
        raise PermissionError("secret-path")

    monkeypatch.setattr(Path, "read_text", denied)
    with pytest.raises(preflight.StartupGateError, match="^role_env_unavailable$"):
        preflight.role_child_environment("resource", env={}, directory=str(tmp_path))


def test_config_block_is_local_no_budget_and_explicit_retry_revalidates(tmp_path, monkeypatch):
    spawned = []

    def spawn(argv, **kwargs):
        spawned.append(kwargs["env"])
        return Child()

    monkeypatch.setattr(monitor, "SubprocessChild", spawn)
    role_file(tmp_path, "node")
    supervisor = monitor.Supervisor(node_id="test", roles=("resource", "node"), env={"DFC_DB_DSN": "monitor-secret"}, role_env_dir=str(tmp_path))
    supervisor.tick()
    state = supervisor.states["resource"]
    assert state.config_blocked
    assert state.pid is None
    assert state.exits == state.consecutive_failures == 0
    assert state.last_exit_code is None
    assert state.next_start_at == 0
    assert len(spawned) == 1  # Healthy node still starts.
    report = supervisor.report(dry_run=False)
    assert report["controls"][0]["state"] == "config_blocked"
    assert "monitor-secret" not in json.dumps(report)
    role_file(tmp_path, "resource", "DFC_ENV=test\n")
    assert supervisor.start("resource")["event"] == "monitor_config_blocked"
    assert len(spawned) == 1
    role_file(tmp_path, "resource")
    supervisor.tick()  # File changes alone do not trigger unbounded retries.
    assert len(spawned) == 1
    assert supervisor.start("resource")["event"] == "monitor_spawn"
    assert len(spawned) == 2
    assert not state.config_blocked
    assert state.config_reason is None
    assert state.exits == state.consecutive_failures == 0


def test_ordinary_spawn_failure_still_uses_crash_budget(tmp_path, monkeypatch):
    role_file(tmp_path)

    def failed(*args, **kwargs):
        raise OSError("not a configuration failure")

    monkeypatch.setattr(monitor, "SubprocessChild", failed)
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path))
    supervisor.start("resource")
    state = supervisor.states["resource"]
    assert not state.config_blocked
    assert state.exits == state.consecutive_failures == 1


def test_production_keys_and_quoted_values_are_validated(tmp_path):
    import base64

    active = base64.b64encode(b"a" * 32).decode("ascii")
    old = base64.b64encode(b"b" * 32).decode("ascii")
    text = f'# role config\nexport DFC_ENV="production"\nDFC_DB_DSN=\'dbname=role_db\'\nDFC_SECRET_KEY={active}\nDFC_SECRET_KEY_OLD={old}\n'
    role_file(tmp_path, text=text)
    result = preflight.role_child_environment("resource", env={}, directory=str(tmp_path))
    assert result["DFC_DB_DSN"] == "dbname=role_db"
    assert result["DFC_SECRET_KEY"] == active
    role_file(tmp_path, text=text.replace(old, active))
    with pytest.raises(preflight.StartupGateError, match="^role_env_invalid_config$"):
        preflight.role_child_environment("resource", env={}, directory=str(tmp_path))


def test_config_block_preserves_existing_crash_history(tmp_path, monkeypatch):
    path = role_file(tmp_path)
    monkeypatch.setattr(monitor, "SubprocessChild", lambda *a, **kw: Child())
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path))
    state = supervisor.states["resource"]
    state.exits = 2
    state.consecutive_failures = 2
    state.last_exit_code = 7
    state.next_start_at = 45.0
    path.unlink()
    assert supervisor.start("resource")["event"] == "monitor_config_blocked"
    assert (state.exits, state.consecutive_failures, state.last_exit_code, state.next_start_at) == (2, 2, 7, 45.0)
    role_file(tmp_path)
    assert supervisor.start("resource")["event"] == "monitor_spawn"
    assert (state.exits, state.consecutive_failures, state.last_exit_code) == (2, 2, 7)


def test_tick_rechecks_blocked_role_after_bounded_delay(tmp_path, monkeypatch):
    now = [0.0]
    spawned = []
    faults = []
    monkeypatch.setattr(monitor, "SubprocessChild", lambda *a, **kw: spawned.append(kw) or Child())
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path), clock=lambda: now[0])
    monkeypatch.setattr(supervisor, "_control_fault", lambda *args: faults.append(args))
    supervisor.tick()
    assert supervisor.states["resource"].config_retry_at == 60.0
    assert len(faults) == 1
    assert supervisor.report(dry_run=False)["configuration_blocked"]
    now[0] = 59.0
    supervisor.tick()
    assert spawned == []
    now[0] = 60.0
    supervisor.tick()
    assert spawned == []
    assert len(faults) == 1
    assert supervisor.states["resource"].config_retry_at == 120.0
    role_file(tmp_path)
    now[0] = 119.0
    supervisor.tick()
    assert spawned == []
    now[0] = 120.0
    supervisor.tick()
    assert len(spawned) == 1
    assert not supervisor.states["resource"].config_blocked
    assert not supervisor.report(dry_run=False)["configuration_blocked"]
    assert supervisor.states["resource"].exits == 0


def test_start_is_idempotent_for_supervised_child(tmp_path, monkeypatch):
    role_file(tmp_path)
    spawned = []
    monkeypatch.setattr(monitor, "SubprocessChild", lambda *a, **kw: spawned.append(kw) or Child())
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path))
    supervisor.start("resource")
    supervisor.start("resource")
    assert len(spawned) == 1
    assert supervisor.states["resource"].pid == Child.pid


def test_unknown_validation_error_is_not_configuration_block(tmp_path, monkeypatch):
    from psycopg import conninfo

    role_file(tmp_path)
    def broken(*args, **kwargs):
        raise RuntimeError("internal parser failure")
    monkeypatch.setattr(conninfo, "conninfo_to_dict", broken)
    with pytest.raises(RuntimeError):
        preflight.role_child_environment("resource", env={}, directory=str(tmp_path))
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path))
    supervisor.start("resource")
    state = supervisor.states["resource"]
    assert not state.config_blocked
    assert state.exits == state.consecutive_failures == 1


def test_loop_exit_with_blocked_configuration_is_not_success(tmp_path):
    supervisor = monitor.Supervisor(node_id="test", roles=("resource",), env={}, role_env_dir=str(tmp_path))
    supervisor.start("resource")
    assert supervisor.run_forever(should_stop=lambda: True) == monitor.common.EXIT_CONFIG
