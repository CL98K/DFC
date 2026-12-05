"""NATS 客户端 TLS/凭据五键：配置层读法 + 部署侧登记守卫（B1）。

与 `tests/unit/test_nats_connect_options.py` 的分工：

- 那个文件钉**传输层**「怎么把键拼成 `nats.connect` 实参」，含三条 fail-closed 规则与
  TLS 三态；
- 本文件钉**配置层**读法（`dfc/config.py` 的 getter，含 `DFC_NATS_TLS_VERIFY` 默认 True
  这条 fail-closed 默认值——空键时 `_connect_options()` 返回 `{}`，看不出默认值是多少）、
  **键名逐字一致**（部署文档里拼错一个字母，运维配的 env 就静默失效），以及**部署侧登记**：
  五个键必须同时出现在 `deploy/.env.example`、`deploy/README.md`、`deploy/nats/README.md`、
  `deploy/nats/systemd/dfc-nats.service`，且每处都带上「不代表 routes、轮换、8222 访问控制已验」
  这条边界。少一处，运维照文档配 env 就会漏键；漏键的表现是「匿名连上去被踢」或「连接阶段
  ConfigError」，两种都很难从日志定位到是文档缺了一行。

三条组合规则在本文件里再断言一次（与上一文件重叠，故意保留）：它们是连接阶段唯一的
fail-closed 闸门，而部署文档已经把这行为写成了承诺，值得有第二个守卫。文案按
`dfc/runtime/transport/nats_backend.py::_connect_options` 的实际字符串**逐字**断言——运维
grep 的就是这几句。

不碰真 broker、不落证书、不连数据库：本文件在任何平台都能跑。
"""

from __future__ import annotations

import ssl
from pathlib import Path

import pytest

from dfc import config
from dfc.runtime.transport import nats_backend

REPO_ROOT = Path(__file__).resolve().parents[2]

ENV_KEYS = (
    "DFC_NATS_TLS_CA",
    "DFC_NATS_TLS_VERIFY",
    "DFC_NATS_USER",
    "DFC_NATS_PASSWORD",
    "DFC_NATS_TOKEN",
)

#: 五键必须出现的部署侧文件（相对仓库根）。
DEPLOY_DOCS = (
    "deploy/.env.example",
    "deploy/README.md",
    "deploy/nats/README.md",
    "deploy/nats/systemd/dfc-nats.service",
)

#: 三条 fail-closed 文案（与 `_connect_options` 逐字一致）。
CONFLICT_MESSAGE = "NATS 凭据冲突：token 与账号口令不可同给"
NO_PASSWORD_MESSAGE = "NATS 凭据不完整：缺少口令"
NO_USER_MESSAGE = "NATS 凭据不完整：缺少账号名"

#: 登记边界：五键只证明「客户端怎么连」已登记，不证明安全侧全就绪。
SCOPE_BOUNDARY = "不代表 routes、轮换、8222 访问控制已验"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """每个用例从「一个 NATS 键都没配」开始，避免开发机残留环境变量串味。"""
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_env_constant_names_match_the_documented_keys():
    """`config.py` 的常量值必须与本文件（= 部署文档）里的键名逐字相同。

    拼写漂移是最安静的故障：代码读 `DFC_NATS_TLS_CA`、文档写 `DFC_NATS_TLS_CACERT`，
    两边都不报错，只是永远匿名连接。
    """
    assert config.NATS_TLS_CA_ENV == "DFC_NATS_TLS_CA"
    assert config.NATS_TLS_VERIFY_ENV == "DFC_NATS_TLS_VERIFY"
    assert config.NATS_USER_ENV == "DFC_NATS_USER"
    assert config.NATS_PASSWORD_ENV == "DFC_NATS_PASSWORD"
    assert config.NATS_TOKEN_ENV == "DFC_NATS_TOKEN"
    assert ENV_KEYS == (
        config.NATS_TLS_CA_ENV,
        config.NATS_TLS_VERIFY_ENV,
        config.NATS_USER_ENV,
        config.NATS_PASSWORD_ENV,
        config.NATS_TOKEN_ENV,
    )


def test_unset_keys_are_anonymous_but_verify_defaults_to_on():
    """未配置 ⇒ 凭据全空；但 `DFC_NATS_TLS_VERIFY` 默认 **True**（fail closed）。"""
    assert config.nats_tls_ca() is None
    assert config.nats_user() is None
    assert config.nats_password() is None
    assert config.nats_token() is None
    # 关键：不给开关等于开着校验；`_connect_options() == {}` 只能说明「没要求 TLS」，
    # 不能说明校验开着，所以这里直接断言 getter。
    assert config.nats_tls_verify() is True


def test_verify_switch_accepts_the_documented_words(monkeypatch):
    """`0/false/no/off` 关校验，`1/true/yes/on` 开校验；大小写不敏感。"""
    for raw in ("0", "false", "no", "off", "OFF", "False"):
        monkeypatch.setenv("DFC_NATS_TLS_VERIFY", raw)
        assert config.nats_tls_verify() is False, raw
    for raw in ("1", "true", "yes", "on", "TRUE", "Yes"):
        monkeypatch.setenv("DFC_NATS_TLS_VERIFY", raw)
        assert config.nats_tls_verify() is True, raw


def test_verify_switch_rejects_anything_else(monkeypatch):
    """拼错的值不能被当成 True/False 猜过去（部署文档只说两个取值）。"""
    monkeypatch.setenv("DFC_NATS_TLS_VERIFY", "maybe")
    with pytest.raises(config.ConfigError) as caught:
        config.nats_tls_verify()
    assert str(caught.value) == "环境变量 DFC_NATS_TLS_VERIFY 必须是 0/1，当前为 'maybe'"


def test_verify_off_relaxes_checks_but_keeps_tls(monkeypatch):
    """`DFC_NATS_TLS_VERIFY=0` 只放宽校验：仍给 tls 上下文，绝不退化成明文。

    这是部署文档「`0` 仍走 TLS 握手、不降级明文」那句承诺的守卫：只要有人把
    「关校验」实现成「不传 tls」，明文连接就会悄悄出现。
    """
    monkeypatch.setenv("DFC_NATS_TLS_VERIFY", "0")
    options = nats_backend._connect_options()
    assert "tls" in options, "关校验不等于关 TLS：必须仍给 ssl 上下文"
    context = options["tls"]
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode is ssl.CERT_NONE
    assert context.check_hostname is False
    # 无凭据时也不该凭空塞 user/token。
    assert "user" not in options and "token" not in options


def test_verify_on_keeps_required_mode(monkeypatch):
    """默认（`VERIFY=1` + 配了 CA）⇒ 校验证书链与主机名，且 CA 路径真的被传下去。

    这里替换 `ssl.create_default_context` 只为了不依赖仓库里存在真实证书文件：断言的是
    「后端把 cafile 传下去了、并且把模式设成 REQUIRED/check_hostname」，不是 OpenSSL 行为。
    """
    seen: dict[str, object] = {}
    real_context = ssl.create_default_context

    def fake_context(cafile=None, *args, **kwargs):
        seen["cafile"] = cafile
        return real_context()

    monkeypatch.setattr(nats_backend.ssl, "create_default_context", fake_context)
    monkeypatch.setenv("DFC_NATS_TLS_CA", "/etc/dfc/nats-ca.crt")
    options = nats_backend._connect_options()
    assert seen["cafile"] == "/etc/dfc/nats-ca.crt"
    context = options["tls"]
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname is True


def test_values_are_passed_through_verbatim(monkeypatch):
    """配置层只做「读原文」，不改写：CA 是路径、口令里的符号原样保留。"""
    monkeypatch.setenv("DFC_NATS_TLS_CA", "/etc/dfc/nats-ca.crt")
    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    monkeypatch.setenv("DFC_NATS_PASSWORD", "p@ss w/ord:1")
    monkeypatch.setenv("DFC_NATS_TOKEN", "drill-token")
    assert config.nats_tls_ca() == "/etc/dfc/nats-ca.crt"
    assert config.nats_user() == "dfc-api"
    assert config.nats_password() == "p@ss w/ord:1"
    assert config.nats_token() == "drill-token"

    # 空串在「有没有配」这件事上等价于没配（`or None`），否则会拼出空口令去连。
    monkeypatch.setenv("DFC_NATS_USER", "")
    assert config.nats_user() is None


def test_combination_rules_fail_closed(monkeypatch):
    """只给一半、或 token 与账号口令同给 ⇒ `ConfigError`（逐字文案），一个连接都不建立。"""
    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    with pytest.raises(config.ConfigError) as caught:
        nats_backend._connect_options()
    assert str(caught.value) == NO_PASSWORD_MESSAGE

    monkeypatch.delenv("DFC_NATS_USER")
    monkeypatch.setenv("DFC_NATS_PASSWORD", "Drill-Api-9f2c7b41")
    with pytest.raises(config.ConfigError) as caught:
        nats_backend._connect_options()
    assert str(caught.value) == NO_USER_MESSAGE

    monkeypatch.setenv("DFC_NATS_USER", "dfc-api")
    monkeypatch.setenv("DFC_NATS_TOKEN", "drill-token")
    with pytest.raises(config.ConfigError) as caught:
        nats_backend._connect_options()
    assert str(caught.value) == CONFLICT_MESSAGE


@pytest.mark.parametrize("relative_path", DEPLOY_DOCS)
def test_deploy_docs_register_all_five_keys(relative_path):
    """五个键名 + 三条承诺（成对、不降级明文、范围边界）都要出现在每个部署侧文件里。

    这不是「文档好看」的检查：部署文档是运维唯一的信息源，漏一行就等于让运维配出
    一个连接阶段就抛 `ConfigError` 的环境，而错误信息里不会提到文档；漏掉边界那句
    则会让人把「五键已登记」读成「NATS 安全已全部就绪」。
    """
    path = REPO_ROOT / relative_path
    assert path.is_file(), f"部署侧文件不存在：{relative_path}"
    text = path.read_text(encoding="utf-8")
    for key in ENV_KEYS:
        assert key in text, f"{relative_path} 未登记 {key}"
    assert "成对" in text, f"{relative_path} 未写「账号与口令必须成对」"
    assert "不降级" in text, f"{relative_path} 未写「关校验仍走 TLS、不降级明文」"
    assert SCOPE_BOUNDARY in text, f"{relative_path} 未写范围边界「{SCOPE_BOUNDARY}」"
