"""日志口径与脱敏（可观测性 §3）：JSON 字段、按日轮转 + 容量兜底、口令不外泄。

集中在一个模块里断言，是为了让「日志里不得出现完整 DSN / 口令 / Bearer」这条要求
有可回归的证据：脱敏器在 `dfc/common/logging.py`，API 进程与 CLI 进程共用同一份。
"""

from __future__ import annotations

import io
import json
import logging
import logging.handlers
import os

import pytest

from dfc.common import logging as logconf

ENV_KEYS = (
    logconf.LOG_FORMAT_ENV,
    logconf.ENV_ENV,
    logconf.MAX_BYTES_ENV,
    logconf.NODE_ID_ENV,
    logconf.ROLE_ENV,
    logconf.INSTANCE_ENV,
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


@pytest.fixture()
def restore_root():
    """`configure()` 会重装 root handler，用例后归还，免得污染其他测试。"""
    root = logging.getLogger()
    saved_handlers = list(root.handlers)
    saved_level = root.level
    yield root
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    for handler in saved_handlers:
        root.addHandler(handler)
    root.setLevel(saved_level)


def _record(msg: str = "hello", level: int = logging.INFO, **extra: object) -> logging.LogRecord:
    record = logging.LogRecord("dfc.test", level, __file__, 1, msg, None, None)
    for key, value in extra.items():
        setattr(record, key, value)
    return record


# --- 脱敏 -------------------------------------------------------------------


def test_redact_dsn_password() -> None:
    out = logconf.redact("connect postgresql://dfc:s3cr3t@127.0.0.1:5432/dfc failed")
    assert "s3cr3t" not in out
    assert "postgresql://dfc:***@127.0.0.1:5432/dfc" in out


def test_redact_kv_pairs() -> None:
    out = logconf.redact("password=hunter2 token: abc123 api_key=K-9 pwd=zzz")
    for secret in ("hunter2", "abc123", "K-9", "zzz"):
        assert secret not in out
    assert out.count(logconf.REDACTED) == 4


def test_redact_sql_literal() -> None:
    assert logconf.redact("ALTER ROLE dfc PASSWORD 'p@ss'") == "ALTER ROLE dfc PASSWORD ***"
    assert logconf.redact("IDENTIFIED BY 'shh'") == "IDENTIFIED BY ***"


def test_redact_bearer_token() -> None:
    out = logconf.redact("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig")
    assert "eyJhbGciOiJIUzI1NiJ9" not in out
    assert out.endswith(logconf.REDACTED)


def test_redact_leaves_clean_text() -> None:
    text = "节点 node-7 心跳超时 180s，已转 lost"
    assert logconf.redact(text) == text
    assert logconf.redact(None) == ""
    assert logconf.redact(42) == "42"


def test_redact_exception_keeps_type_and_hides_secret() -> None:
    exc = RuntimeError("could not connect to postgresql://dfc:pw@db:5432/dfc")
    out = logconf.redact_exception(exc)
    assert out.startswith("RuntimeError: ")
    assert "pw@" not in out


# --- 格式 -------------------------------------------------------------------


def test_json_formatter_required_fields() -> None:
    payload = json.loads(logconf.JsonLogFormatter().format(_record("hi %s", )))
    assert payload["level"] == "INFO"
    assert payload["logger"] == "dfc.test"
    assert payload["message"] == "hi %s"
    assert payload["msg"] == payload["message"]
    assert payload["ts"].startswith("20") and "T" in payload["ts"]
    assert "pid" in payload


def test_json_formatter_identity_fields_optional() -> None:
    fields = logconf.identity_fields(role="api", node_id="node-1", instance="i-2")
    payload = json.loads(logconf.JsonLogFormatter(fields).format(_record()))
    assert payload["node_id"] == "node-1"
    assert payload["role"] == "api"
    assert payload["instance"] == "i-2"
    bare = json.loads(logconf.JsonLogFormatter().format(_record()))
    assert "role" not in bare and "node_id" not in bare and "instance" not in bare


def test_json_formatter_single_line_and_utf8() -> None:
    line = logconf.JsonLogFormatter().format(_record("中文消息 \n 带换行"))
    assert "\n" not in line
    assert "中文消息" in line  # ensure_ascii=False：不转成 \uXXXX


def test_json_formatter_redacts_message_and_fields() -> None:
    record = _record("login password=hunter2", fields={"dsn": "postgresql://u:pw@h/db"})
    payload = json.loads(logconf.JsonLogFormatter().format(record))
    assert "hunter2" not in payload["message"]
    assert "pw@" not in payload["dsn"]


def test_json_formatter_fields_cannot_override_reserved() -> None:
    record = _record("msg", fields={"level": "nope", "message": "nope", "extra": "ok"})
    payload = json.loads(logconf.JsonLogFormatter().format(record))
    assert payload["level"] == "INFO"
    assert payload["message"] == "msg"
    assert payload["extra"] == "ok"


def test_json_formatter_redacts_exception() -> None:
    try:
        raise RuntimeError("bad dsn postgresql://u:pw@h/db")
    except RuntimeError:
        import sys

        record = _record("failed", exc_info=sys.exc_info())
    payload = json.loads(logconf.JsonLogFormatter().format(record))
    assert "RuntimeError" in payload["error"]
    assert "pw@" not in payload["error"]


def test_text_formatter_is_human_readable() -> None:
    line = logconf.TextLogFormatter({"role": "worker"}).format(_record("token=abc"))
    assert "INFO" in line and "dfc.test" in line and "role=worker" in line
    assert "abc" not in line
    assert not line.startswith("{")


# --- 格式开关 ---------------------------------------------------------------


def test_log_format_defaults_to_text(monkeypatch: pytest.MonkeyPatch) -> None:
    assert logconf.log_format() == "text"
    monkeypatch.setenv(logconf.ENV_ENV, "production")
    assert logconf.log_format() == "json"
    monkeypatch.setenv(logconf.LOG_FORMAT_ENV, "text")
    assert logconf.log_format() == "text"


def test_log_format_invalid_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(logconf.LOG_FORMAT_ENV, "xml")
    assert logconf.log_format() == "text"


def test_max_bytes_env(monkeypatch: pytest.MonkeyPatch) -> None:
    assert logconf.max_bytes() == 16 * 1024 * 1024  # 设计「4×16MiB=64MiB」的单文件口径
    monkeypatch.setenv(logconf.MAX_BYTES_ENV, "1048576")
    assert logconf.max_bytes() == 1048576
    monkeypatch.setenv(logconf.MAX_BYTES_ENV, "0")
    assert logconf.max_bytes() == logconf.DEFAULT_MAX_BYTES
    monkeypatch.setenv(logconf.MAX_BYTES_ENV, "not-a-number")
    assert logconf.max_bytes() == logconf.DEFAULT_MAX_BYTES


# --- 轮转 -------------------------------------------------------------------


def test_rotation_capacity_matches_design() -> None:
    """《部署与运维》`:221`：「4×16MiB=64MiB，且最多 14 日先到者」。

    旧实现 32MiB×14 ≈ 480MiB，比设计大 7 倍；这里把三条口径钉住，
    免得再被单侧改动（改单文件大小却没改总量、或反之）。
    """
    assert logconf.DEFAULT_MAX_BYTES == 16 * 1024 * 1024
    assert logconf.BACKUP_COUNT == 14
    assert logconf.MAX_TOTAL_BYTES == 64 * 1024 * 1024
    assert logconf.MAX_TOTAL_BYTES == 4 * logconf.DEFAULT_MAX_BYTES


def test_file_handler_is_daily_with_capacity(tmp_path) -> None:
    handler = logconf.make_file_handler(tmp_path / "dfc-api.log")
    try:
        assert isinstance(handler, logging.handlers.TimedRotatingFileHandler)
        assert handler.when == "MIDNIGHT"
        assert handler.backupCount == 14
        assert handler.limit_bytes == logconf.DEFAULT_MAX_BYTES
        assert handler.total_bytes == logconf.MAX_TOTAL_BYTES
    finally:
        handler.close()


def test_total_bytes_cap_prunes_oldest(tmp_path) -> None:
    """容量上限是硬约束：轮转文件总量超限时删最旧的，正在写的文件不动。"""
    path = tmp_path / "dfc-api.log"
    handler = logconf.make_file_handler(path, limit_bytes=4096, total_bytes=600)
    handler.close()

    older = tmp_path / "dfc-api.log.2026-01-01"
    newer = tmp_path / "dfc-api.log.2026-01-02"
    current = tmp_path / "dfc-api.log"
    older.write_bytes(b"a" * 400)
    newer.write_bytes(b"b" * 400)
    current.write_bytes(b"c" * 100)
    os.utime(older, (1_000_000, 1_000_000))
    os.utime(newer, (2_000_000, 2_000_000))

    handler._prune_by_total_bytes()

    assert not older.exists(), "超限时应先删最旧的轮转文件"
    assert newer.exists() and current.exists()


def test_file_handler_writes_one_json_line(tmp_path) -> None:
    path = tmp_path / "dfc-worker.log"
    handler = logconf.make_file_handler(path, logconf.identity_fields(role="worker"))
    try:
        handler.emit(_record("import started"))
    finally:
        handler.close()
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["message"] == "import started"
    assert payload["role"] == "worker"


def test_file_handler_rolls_over_on_size(tmp_path) -> None:
    path = tmp_path / "dfc-sched.log"
    handler = logconf.make_file_handler(path, limit_bytes=64)
    handler.backupCount = 1
    try:
        for _ in range(4):
            handler.emit(_record("x" * 40))
    finally:
        handler.close()
    rotated = list(tmp_path.glob("dfc-sched.log.*"))
    assert rotated, "超过 DFC_LOG_MAX_BYTES 应触发滚动"


# --- 装配 -------------------------------------------------------------------


def test_console_handler_json_switch() -> None:
    stream = io.StringIO()
    handler = logconf.make_console_handler(stream, None, fmt="json")
    handler.emit(_record("hi"))
    assert json.loads(stream.getvalue())["message"] == "hi"


def test_configure_installs_console_and_file(tmp_path, restore_root) -> None:
    logconf.configure("DEBUG", role="api", file_path=tmp_path / "dfc-api.log")
    root = logging.getLogger()
    assert root.level == logging.DEBUG
    kinds = [type(handler).__name__ for handler in root.handlers]
    assert "StreamHandler" in kinds
    assert logconf.DailySizeRotatingFileHandler.__name__ in kinds
    # 幂等：再装配一次不会叠加 handler
    logconf.configure("INFO", role="api", file_path=tmp_path / "dfc-api.log")
    assert len(logging.getLogger().handlers) == 2


def test_configure_rejects_bad_level(tmp_path) -> None:
    from dfc import config

    with pytest.raises(config.ConfigError):
        logconf.configure("LOUD", role="api", file_path=tmp_path / "dfc-api.log")
