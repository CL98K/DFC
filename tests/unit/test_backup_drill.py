"""`dfc-backup` 新增的「密钥自检 + 演练后三项校验 + 报告/估算 + 退出码」单测。

这些函数同样**不碰数据库**：密钥环用 `config.SecretKeyring` 现造，密文用
`dfc.services.node.credentials.encrypt_pair` 现加密，`dfc_node` 样本直接以字典注入。
真库上的演练（`run_drill` 全流程、`pg_restore` 到隔离库）在
`tests/integration/test_backup.py`，这里只覆盖能在没有 PostgreSQL 的机器上判定的部分。

覆盖：
1. `keyring_facts`：未设 `DFC_SECRET_KEY` / 非法密钥 / 正常密钥三种结论，且**只回指纹**；
2. `node_cipher_check`：无样本、能解开、换一把钥解不开（不落明文）；
3. `module_grants_problem`：`dfc_role_module` 行数必须等于角色数 × 16（契约 §9.6.3）；
4. `build_estimates` / `build_report`：RPO/RTO 估算字段与「未达成」措辞、`ok` 判定；
5. `--json` 参数与 `_emit` 静音（`--json` 时逐条事件不再写 stdout）；
6. 两个新异常映射到退出码 5（备份失败）与 6（校验失败）。
"""

from __future__ import annotations

import base64
import hashlib

import pytest

from dfc import config
from dfc.cli import backup as cli
from dfc.services import crypto
from dfc.services.auth import perm
from dfc.services.node import credentials


def _keyring(key_id: str = "k1", seed: bytes = b"a" * 32) -> config.SecretKeyring:
    return config.SecretKeyring(key_id, seed)


def _cipher_sample(*, keyring: config.SecretKeyring, node_id: str = "node-01") -> dict:
    username_cipher, password_cipher = credentials.encrypt_pair(
        node_id=node_id,
        username="dfc",
        password="s3cr3t-plain",
        keyring=keyring,
    )
    return {
        "id": node_id,
        "os_username_cipher": username_cipher,
        "os_password_cipher": password_cipher,
    }


# --- 1. 密钥环自检 -----------------------------------------------------------


def test_keyring_facts_without_secret_key_reports_problem(monkeypatch):
    monkeypatch.delenv(config.SECRET_KEY_ENV, raising=False)
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)

    facts = cli.keyring_facts()

    assert facts.configured is False
    assert facts.fingerprint is None
    assert config.SECRET_KEY_ENV in (facts.problem or "")
    payload = facts.as_dict()
    # 备份报告里只允许出现指纹与「需另行提供密钥」的说明，不含任何密钥材料。
    assert payload["configured"] is False
    assert "备份产物不含密钥环" in payload["note"]


def test_keyring_facts_rejects_broken_key_material(monkeypatch):
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)
    monkeypatch.setenv(config.SECRET_KEY_ENV, "not-base64!!")

    facts = cli.keyring_facts()

    assert facts.configured is False
    assert (facts.problem or "").startswith("密钥环不合法：")


def test_keyring_facts_exposes_only_the_fingerprint(monkeypatch):
    seed = bytes(range(32))
    monkeypatch.delenv(config.SECRET_KEY_OLD_ENV, raising=False)
    monkeypatch.setenv(config.SECRET_KEY_ENV, base64.b64encode(seed).decode())

    facts = cli.keyring_facts()
    payload = facts.as_dict()

    assert facts.configured is True
    assert facts.fingerprint == hashlib.sha256(seed).hexdigest()[:8]
    assert len(facts.fingerprint) == 8
    assert payload["old_present"] is False
    # 明文密钥（原始字节或它的 base64）不得出现在报告里。
    raw = base64.b64encode(seed).decode()
    assert all(raw not in str(value) for value in payload.values())


# --- 2. dfc_node 密文抽查 ----------------------------------------------------


def test_node_cipher_check_without_sample_says_not_checked():
    result = cli.node_cipher_check(None, keyring=None)

    assert result["checked"] is False
    assert result["ok"] is None
    assert "未抽查" in result["reason"]


def test_node_cipher_check_decrypts_with_the_same_keyring():
    keyring = _keyring()
    sample = _cipher_sample(keyring=keyring)

    result = cli.node_cipher_check(sample, keyring=keyring)

    assert result["checked"] is True
    assert result["ok"] is True
    assert result["node_id"] == "node-01"
    # fields 报的是**字段语义**（username/password），不是列名。
    assert sorted(result["fields"]) == ["password", "username"]
    assert result["key_id"] == crypto.key_id_of(sample["os_password_cipher"])
    assert result["reason"] is None
    # 只报结论，不把解密出来的口令带出来。
    assert "s3cr3t-plain" not in str(result)
    assert "dfc" not in str(result["fields"])


def test_node_cipher_check_fails_closed_with_a_rotated_keyring():
    sample = _cipher_sample(keyring=_keyring("old", b"b" * 32))
    rotated = _keyring("new", b"c" * 32)

    result = cli.node_cipher_check(sample, keyring=rotated)

    assert result["checked"] is True
    assert result["ok"] is False
    assert "解不开" in result["reason"]
    assert "s3cr3t-plain" not in str(result)


def test_node_cipher_check_without_keyring_fails_closed():
    result = cli.node_cipher_check(_cipher_sample(keyring=_keyring()), keyring=None)

    assert result["ok"] is False
    assert "DFC_SECRET_KEY" in (result["reason"] or "")


# --- 3. 权限目录完整性 -------------------------------------------------------


def test_module_grants_problem_accepts_roles_times_catalog():
    # 期望行数从 17 模块目录派生，不写死常量（契约 §9.6.3 / §9.17.1）。
    assert cli.MODULES_PER_ROLE == len(perm.MODULE_IDS) == 17
    assert cli.module_grants_problem(cli.MODULES_PER_ROLE * 3, 3) is None


def test_module_grants_problem_explains_the_shortfall():
    message = cli.module_grants_problem(15, 1)

    assert message is not None
    assert "15 行 / 1 个角色" in message
    assert "§9.6.3" in message
    assert f"= {cli.MODULES_PER_ROLE}" in message


# --- 4. 估算与报告 -----------------------------------------------------------


def test_build_estimates_keeps_the_honest_notes():
    keyring = {"configured": True, "fingerprint": "abcdef12"}
    estimates = cli.build_estimates(
        backup_row={"state": "succeeded", "rpo_seconds": 120},
        drill_row={"verified_ok": False},
        keyring=keyring,
        interval=900.0,
    )

    assert estimates["rpo_seconds"] == 120
    assert estimates["rpo_interval_seconds"] == 900.0
    assert estimates["rpo_target_seconds"] > 0
    assert "WAL" in estimates["rpo_note"]
    assert "未达成" in estimates["rpo_note"]
    assert estimates["rto_note"].startswith("rto_seconds 只是")
    assert estimates["drill_verified"] is False
    assert estimates["keyring_fingerprint"] == "abcdef12"


def test_build_report_ok_requires_a_successful_backup_and_drill():
    keyring = {"configured": False}

    failed = cli.build_report(
        owner="backup@host:1",
        backup_row={"state": "failed", "error_code": "pg_dump_failed"},
        drill_row=None,
        keyring=keyring,
        estimates={},
    )
    assert failed["ok"] is False
    assert failed["backup"]["error_code"] == "pg_dump_failed"
    assert failed["protects"].startswith("postgresql-only")

    good_backup = {"state": "succeeded", "run_id": "r1", "size_bytes": 10}
    no_drill = cli.build_report(
        owner="backup@host:1",
        backup_row=good_backup,
        drill_row=None,
        keyring=keyring,
        estimates={},
    )
    assert no_drill["ok"] is True
    assert no_drill["backup"]["tables_source"].startswith("pg_restore --list")

    bad_drill = cli.build_report(
        owner="backup@host:1",
        backup_row=good_backup,
        drill_row={"verified_ok": False, "verification_detail": "行数不一致"},
        keyring=keyring,
        estimates={},
    )
    assert bad_drill["ok"] is False
    assert bad_drill["drill"]["detail"] == "行数不一致"


# --- 5. `--json` 与事件静音 --------------------------------------------------


def test_parser_accepts_json_flag():
    args = cli.build_parser().parse_args(["--json", "--once", "--drill"])

    assert args.json is True
    assert args.once is True
    assert args.drill is True


def test_json_mode_silences_per_event_output(monkeypatch, capsys):
    recorded: list[tuple[str, dict]] = []
    monkeypatch.setattr(cli, "_raw_emit", lambda event, **fields: recorded.append((event, fields)))
    monkeypatch.setattr(cli, "_JSON_MODE", False, raising=True)

    cli._emit("backup_tick", run_id="r1")
    assert [event for event, _ in recorded] == ["backup_tick"]

    monkeypatch.setattr(cli, "_JSON_MODE", True, raising=True)
    cli._emit("backup_tick", run_id="r2")

    assert [event for event, _ in recorded] == ["backup_tick"]
    assert capsys.readouterr().out == ""


# --- 6. 退出码区分 -----------------------------------------------------------


@pytest.mark.parametrize(
    "exc_type, expected",
    [(cli.BackupRunFailed, 5), (cli.BackupVerifyFailed, 6)],
)
def test_exit_codes_distinguish_backup_failure_from_verify_failure(
    monkeypatch, exc_type, expected
):
    assert cli.EXIT_BACKUP_FAILED == 5
    assert cli.EXIT_VERIFY_FAILED == 6

    captured: dict[str, object] = {}

    def fake_launch(**kwargs):
        captured.update(kwargs)
        # 复刻 `common.launch()` 的 extra_handlers 语义：按异常类型查退出码。
        for handler_type, code in kwargs["extra_handlers"]:
            if handler_type is exc_type:
                return code
        return 1

    monkeypatch.setattr(cli.common, "launch", fake_launch)

    assert cli.main([]) == expected
    assert captured["service"] == cli.SERVICE
