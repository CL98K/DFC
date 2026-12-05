"""journal 私钥独立凭据载体的单元测试（部署与运维 §3.1.2 / §4 / §6.2）。

覆盖四件事：
1. §4「配置/密钥 0600（Windows 等价 ACL）」——权限过宽、符号链接、目录、指错文件都拒；
2. §3.1.2「secret 由受限环境文件/凭据文件提供」——拒收消息不得回显密钥内容；
3. §6.2「独立凭据」——`DFC_JOURNAL_KEY_FILE` 优先于内联 `DFC_JOURNAL_KEY`，后者按废弃告警；
4. 启动期门禁——`config.validate_journal_key_file()` 把上述拒收翻成 `ConfigError`（fail closed）。

平台口径与 `tests/unit/test_node_budget.py` 一致：权限位只在 POSIX 断言，Windows 用
`pytest.mark.skipif(os.name != "posix")` 跳过并在报告里注明「ACL 分支只在本机真跑过一次
正向/负向探针，未做 CI 上的 Windows ACL 回归」。
"""

from __future__ import annotations

import base64
import os
import subprocess
from pathlib import Path

import pytest

from dfc import config
from dfc.services.security import credential_files
from dfc.services.workspace import journal_service

import support

#: 测试用 Ed25519 种子（与 `support.JOURNAL_TEST_KEY` 同一份，生产私钥绝不入仓）。
SEED_HEX = support.JOURNAL_TEST_KEY
#: base64 形态的同一份种子（Ed25519 种子 32 字节 → 44 字符 base64）。
SEED_B64 = base64.b64encode(bytes.fromhex(SEED_HEX)).decode()


def _write_key(directory: Path, text: str = SEED_HEX, name: str = "journal.key") -> Path:
    """在 pytest 临时目录里落一份凭据文件（不进仓库目录），POSIX 上置 0600。"""
    path = directory / name
    path.write_text(text, encoding="utf-8")
    if os.name == "posix":
        os.chmod(path, 0o600)
    return path


class TestReadCredentialFile:
    def test_reads_hex_seed_and_strips_whitespace(self, tmp_path):
        path = _write_key(tmp_path, f"  {SEED_HEX}\n")
        assert credential_files.read_credential_file(str(path)) == SEED_HEX

    def test_reads_base64_seed(self, tmp_path):
        path = _write_key(tmp_path, SEED_B64 + "\r\n")
        assert credential_files.read_credential_file(str(path)) == SEED_B64

    def test_rejects_missing_file(self, tmp_path):
        with pytest.raises(credential_files.CredentialFileError, match="缺失"):
            credential_files.read_credential_file(str(tmp_path / "nope.key"))

    def test_rejects_relative_path(self, tmp_path):
        # §3.1.2 要求「指定受限绝对目录」：相对路径会随 cwd 换目标，来源不可审计。
        _write_key(tmp_path)
        with pytest.raises(credential_files.CredentialFileError, match="绝对路径"):
            credential_files.read_credential_file("journal.key")

    def test_rejects_empty_path(self):
        with pytest.raises(credential_files.CredentialFileError, match="为空"):
            credential_files.read_credential_file("")

    def test_rejects_directory(self, tmp_path):
        with pytest.raises(credential_files.CredentialFileError, match="不是普通文件"):
            credential_files.read_credential_file(str(tmp_path))

    def test_rejects_oversized_file(self, tmp_path):
        # 4 KiB 上限用来拦「指到整份 .env / 私钥套件」这类指错文件。
        path = _write_key(tmp_path, "a" * (credential_files.MAX_CREDENTIAL_BYTES + 1))
        with pytest.raises(credential_files.CredentialFileError, match="过大"):
            credential_files.read_credential_file(str(path))

    def test_rejects_empty_content(self, tmp_path):
        path = _write_key(tmp_path, "   \n")
        with pytest.raises(credential_files.CredentialFileError, match="为空"):
            credential_files.read_credential_file(str(path))

    def test_rejects_non_utf8(self, tmp_path):
        path = tmp_path / "binary.key"
        path.write_bytes(b"\xff\xfe\x00\x01")
        with pytest.raises(credential_files.CredentialFileError, match="UTF-8"):
            credential_files.read_credential_file(str(path))

    @pytest.mark.skipif(os.name != "posix", reason="POSIX 权限位在 Windows 上不适用")
    def test_accepts_owner_only_mode(self, tmp_path):
        path = _write_key(tmp_path, name="owner-only.key")
        os.chmod(path, 0o600)
        assert credential_files.read_credential_file(str(path)) == SEED_HEX

    @pytest.mark.skipif(os.name != "posix", reason="POSIX 权限位在 Windows 上不适用")
    @pytest.mark.parametrize("mode", [0o640, 0o604, 0o644, 0o660, 0o700])
    def test_rejects_group_or_other_bits(self, tmp_path, mode):
        # §4「配置/密钥 0600」：组/其他位有任何权限都不算独立凭据，只读也不放行。
        path = _write_key(tmp_path, name=f"wide-{mode:o}.key")
        os.chmod(path, mode)
        with pytest.raises(credential_files.CredentialFileError, match="权限过宽"):
            credential_files.read_credential_file(str(path))

    @pytest.mark.skipif(os.name != "posix", reason="POSIX 符号链接语义在 Windows 上不适用")
    def test_rejects_symlink(self, tmp_path):
        # §3.1.2「无链接逃逸」：链接可以被指向另一份文件，载体就不再是受控对象。
        target = _write_key(tmp_path, name="real.key")
        link = tmp_path / "link.key"
        os.symlink(target, link)
        with pytest.raises(credential_files.CredentialFileError, match="符号链接"):
            credential_files.read_credential_file(str(link))

    def test_error_message_never_contains_secret(self, tmp_path):
        # 拒收文本会进启动日志/工单，因此只能出现路径与原因。
        path = _write_key(tmp_path, SEED_HEX)
        if os.name == "posix":
            os.chmod(path, 0o644)
        else:
            if not _grant_everyone_write(path):
                pytest.skip("本机 icacls 不可用，无法构造 ACL 过宽样本")
        with pytest.raises(credential_files.CredentialFileError) as caught:
            credential_files.read_credential_file(str(path))
        assert SEED_HEX not in str(caught.value)


def _grant_everyone_write(path: Path) -> bool:
    """Windows：给 Everyone 加写权限，构造「ACL 过宽」样本。返回是否成功。"""
    try:
        done = subprocess.run(
            ["icacls", str(path), "/grant", "*S-1-1-0:(W)"],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        return False
    return done.returncode == 0


@pytest.mark.skipif(os.name != "nt", reason="Windows ACL 分支只在 Windows 上可跑")
def test_windows_acl_rejects_everyone_write(tmp_path):
    """§4「Windows 等价 ACL」负向样本：Everyone 可写必须拒。

    本机真跑过正向（默认临时文件放行、不告警）与负向（icacls 授予 Everyone:(W) 后拒收）；
    未在 CI 的 Windows runner 上回归，也未覆盖「继承自父目录的宽 ACE」组合。
    """
    path = _write_key(tmp_path, name="acl-wide.key")
    if not _grant_everyone_write(path):
        pytest.skip("本机 icacls 不可用，无法构造 ACL 过宽样本")
    with pytest.raises(credential_files.CredentialFileError, match="ACL 过宽"):
        credential_files.read_credential_file(str(path))


@pytest.mark.skipif(os.name != "nt", reason="Windows ACL 分支只在 Windows 上可跑")
def test_windows_acl_accepts_owner_controlled_file(tmp_path):
    """正向样本：属主自己创建的临时文件不该被误拒，也不该落到「ACL 未校验」告警。"""
    import warnings

    path = _write_key(tmp_path, name="acl-owner.key")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert credential_files.read_credential_file(str(path)) == SEED_HEX
    assert not [w for w in caught if "ACL" in str(w.message)], (
        "ACL 判定不该退化：否则 Windows 上的权限检查形同虚设"
    )


class TestJournalKeySource:
    def test_missing_carrier_returns_none(self):
        assert credential_files.journal_key_source({}) is None

    def test_file_carrier_wins(self, tmp_path):
        path = _write_key(tmp_path)
        # 只配文件载体（两者同时配置的优先级由下面 test_both_configured_warns 覆盖）。
        source = credential_files.journal_key_source(
            {credential_files.KEY_FILE_ENV: str(path)}
        )
        assert source is not None
        assert source.source == "file"
        assert source.key_text == SEED_HEX
        assert source.path == str(path)
        assert source.label == "凭据文件"

    def test_both_configured_warns_and_prefers_file(self, tmp_path):
        # 两份私钥同时存在时必须有确定答案：文件胜出并显式告警，避免「改了文件不生效」。
        path = _write_key(tmp_path)
        with pytest.warns(DeprecationWarning, match="以凭据文件为准"):
            source = credential_files.journal_key_source(
                {
                    credential_files.KEY_FILE_ENV: str(path),
                    credential_files.INLINE_KEY_ENV: SEED_HEX,
                }
            )
        assert source is not None and source.source == "file"

    def test_inline_only_is_deprecated_but_still_resolves(self):
        with pytest.warns(DeprecationWarning, match="已废弃"):
            source = credential_files.journal_key_source(
                {credential_files.INLINE_KEY_ENV: SEED_B64}
            )
        assert source is not None
        assert source.source == "inline"
        assert source.key_text == SEED_B64

    def test_unusable_file_raises_before_any_fallback(self, tmp_path):
        # 文件配了但不可用 → 必须报错，不能悄悄退回内联私钥（那会让「独立凭据」名存实亡）。
        with pytest.warns(DeprecationWarning):
            with pytest.raises(credential_files.CredentialFileError, match="缺失"):
                credential_files.journal_key_source(
                    {
                        credential_files.KEY_FILE_ENV: str(tmp_path / "gone.key"),
                        credential_files.INLINE_KEY_ENV: SEED_HEX,
                    }
                )


class TestConfigGate:
    def test_unconfigured_is_allowed(self, monkeypatch):
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", "")
        config.validate_journal_key_file()  # 未配置即返回，不抛

    def test_accepts_owner_only_file(self, tmp_path, monkeypatch):
        path = _write_key(tmp_path)
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", str(path))
        config.validate_journal_key_file()

    def test_missing_file_is_config_error(self, tmp_path, monkeypatch):
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", str(tmp_path / "gone.key"))
        with pytest.raises(config.ConfigError, match="DFC_JOURNAL_KEY_FILE 不被接受"):
            config.validate_journal_key_file()

    @pytest.mark.skipif(os.name != "posix", reason="POSIX 权限位在 Windows 上不适用")
    def test_wide_mode_is_config_error(self, tmp_path, monkeypatch):
        path = _write_key(tmp_path)
        os.chmod(path, 0o644)
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", str(path))
        with pytest.raises(config.ConfigError, match="权限过宽"):
            config.validate_journal_key_file()

    def test_config_error_is_bad_config_class(self, tmp_path):
        # 启动期拒收沿用既有范式：`ConfigError`（preflight 的 StartupGateError 继承它，
        # 退出码 2 / 错误码 common.bad_config），不是运行期 503。
        with pytest.raises(config.ConfigError) as caught:
            config.validate_journal_key_file(str(tmp_path / "gone.key"))
        assert isinstance(caught.value, RuntimeError)


class TestJournalServiceKeySource:
    def test_file_source_is_recorded(self, tmp_path, monkeypatch):
        key_file = _write_key(tmp_path, name="journal.key")
        monkeypatch.setattr(config, "JOURNAL_DIR", str(tmp_path / "journal"))
        monkeypatch.setattr(config, "JOURNAL_KEY", "")
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", str(key_file))
        monkeypatch.setattr(config, "JOURNAL_KEY_VERSION", "k2")
        journal_service.reset()
        try:
            service = journal_service.service()
            assert service.key_source == "file"
            assert service.key_version == "k2"
            # 同一份配置复用实例，换载体文本必须重建（否则改文件不生效）。
            assert journal_service.service() is service
        finally:
            journal_service.reset()

    def test_inline_source_is_recorded(self, tmp_path, monkeypatch):
        monkeypatch.setattr(config, "JOURNAL_DIR", str(tmp_path / "journal"))
        monkeypatch.setattr(config, "JOURNAL_KEY", SEED_HEX)
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", "")
        journal_service.reset()
        try:
            with pytest.warns(DeprecationWarning, match="已废弃"):
                service = journal_service.service()
            assert service.key_source == "inline"
        finally:
            journal_service.reset()

    def test_no_carrier_is_unavailable(self, tmp_path, monkeypatch):
        monkeypatch.setattr(config, "JOURNAL_DIR", str(tmp_path / "journal"))
        monkeypatch.setattr(config, "JOURNAL_KEY", "")
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", "")
        journal_service.reset()
        try:
            with pytest.raises(journal_service.JournalUnavailable, match="DFC_JOURNAL_KEY_FILE"):
                journal_service.service()
        finally:
            journal_service.reset()

    def test_unusable_file_is_unavailable_without_secret(self, tmp_path, monkeypatch):
        # 运行期第二道门禁：启动后文件被删/被改宽权限 → 503（common.not_ready），fail closed。
        key_file = _write_key(tmp_path, name="journal.key")
        monkeypatch.setattr(config, "JOURNAL_DIR", str(tmp_path / "journal"))
        monkeypatch.setattr(config, "JOURNAL_KEY", "")
        monkeypatch.setattr(config, "JOURNAL_KEY_FILE", str(key_file))
        journal_service.reset()
        key_file.unlink()
        try:
            with pytest.raises(journal_service.JournalUnavailable) as caught:
                journal_service.service()
            assert "私钥不可用" in str(caught.value)
            assert SEED_HEX not in str(caught.value)
        finally:
            journal_service.reset()

    def test_service_at_marks_explicit_source(self, tmp_path):
        service = journal_service.service_at(tmp_path, SEED_HEX, "k1")
        assert service.key_source == "explicit"
        assert service.key_version == "k1"
