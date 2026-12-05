"""`DFC_ENV` 闭集与 monitor 角色 argv 白名单的单元测试（任务 52，部署与运维 §5.1）。

两道门禁的共同要求是 fail closed：拼错的环境不能归一成 production/dev/test，
写错的角色 argv 不能静默退回默认间隔。这里只覆盖纯函数，不连数据库/NATS。
"""

from __future__ import annotations

import argparse

import pytest

from dfc import config
from dfc.cli import common as cli_common
from dfc.cli import monitor as mon
from dfc.cli import preflight
from dfc.store import schema


# --------------------------------------------------------------------------
# DFC_ENV 闭集
# --------------------------------------------------------------------------


class TestEnvironment:
    @pytest.mark.parametrize(
        ("mapping", "expected"),
        [
            ({}, "production"),
            ({"DFC_ENV": "production"}, "production"),
            ({"DFC_ENV": "dev"}, "dev"),
            ({"DFC_ENV": "test"}, "test"),
        ],
    )
    def test_accepts_closed_set(self, mapping, expected):
        assert config.environment(mapping) == expected

    @pytest.mark.parametrize(
        "raw",
        ["", " ", "   ", "prod", "Production", "PRODUCTION", " development ", "dev ",
         "staging", "1", "true"],
    )
    def test_rejects_aliases_case_and_whitespace(self, raw):
        # 不 strip、不小写化：只有精确的 production|dev|test 能过；显式空串/仅空白
        # 不是「未声明」（设计 `部署与运维.md:387`），同样配置校验失败。
        with pytest.raises(config.ConfigError):
            config.environment({"DFC_ENV": raw})

    def test_missing_variable_is_the_only_production_default(self):
        # 只有键不存在才按 production；空串必须抛错，不能静默降级为生产口径。
        assert config.environment({}) == "production"
        with pytest.raises(config.ConfigError):
            config.environment({"DFC_ENV": ""})

    def test_is_dev_or_test_requires_explicit_value(self):
        assert config.is_dev_or_test({"DFC_ENV": "dev"}) is True
        assert config.is_dev_or_test({"DFC_ENV": "test"}) is True
        assert config.is_dev_or_test({"DFC_ENV": "production"}) is False
        assert config.is_dev_or_test({}) is False
        with pytest.raises(config.ConfigError):
            config.is_dev_or_test({"DFC_ENV": "prod"})


class TestSchemaEnv:
    """`schema_env` 必须与 `config.environment` 同口径，否则重建闸门口径漂移。"""

    def test_reads_process_env(self, monkeypatch):
        monkeypatch.setenv("DFC_ENV", "dev")
        assert schema.schema_env() == "dev"

    def test_default_production(self, monkeypatch):
        monkeypatch.delenv("DFC_ENV", raising=False)
        assert schema.schema_env() == "production"

    def test_invalid_fails(self, monkeypatch):
        monkeypatch.setenv("DFC_ENV", "prod")
        with pytest.raises(config.ConfigError):
            schema.schema_env()


class TestPreflightIsProduction:
    def test_default_is_production(self):
        assert preflight.is_production({}) is True

    def test_explicit_non_production(self):
        assert preflight.is_production({"DFC_ENV": "dev"}) is False
        assert preflight.is_production({"DFC_ENV": "test"}) is False

    @pytest.mark.parametrize("raw", ["prod", "Production", "staging"])
    def test_invalid_fails(self, raw):
        with pytest.raises(config.ConfigError):
            preflight.is_production({"DFC_ENV": raw})


class TestLaunchValidatesBeforeAnythingElse:
    def test_invalid_env_exits_config(self, monkeypatch, capsys):
        monkeypatch.setenv("DFC_ENV", "prod")

        async def _never(_args, _dsn, _shutdown):  # pragma: no cover - 不应被调用
            raise AssertionError("非法环境不应进入 service_main")

        code = cli_common.launch(
            service="gate-test",
            build_parser=lambda: argparse.ArgumentParser(prog="gate-test"),
            service_main=_never,
            argv=[],
        )
        assert code == cli_common.EXIT_CONFIG
        assert "DFC_ENV 非法值" in capsys.readouterr().err


# --------------------------------------------------------------------------
# monitor 角色 argv 白名单
# --------------------------------------------------------------------------


class TestParseRoleArgs:
    def test_absent_is_empty(self):
        assert mon.parse_role_args(None) == {}
        assert mon.parse_role_args("") == {}
        assert mon.parse_role_args("   ") == {}

    def test_single_role(self):
        assert mon.parse_role_args("resource=--interval 90") == {
            "resource": ("--interval", "90")
        }

    def test_single_role_and_whitespace(self):
        assert mon.parse_role_args(" resource = --interval 60 ") == {
            "resource": ("--interval", "60")
        }

    @pytest.mark.parametrize(
        ("value", "fragment"),
        [
            ("resource", "语法错误"),                     # 缺 =
            ("=--interval 60", "语法错误"),                # 缺角色
            ("worker=--interval 60", "未知控制角色"),      # 闭集外角色
            ("monitor=--interval 60", "未知控制角色"),
            ("resource=--interval 60;resource=--interval 90", "重复指定角色"),
            ("resource=", "没有给开关"),
            ("resource=60", "位置参数"),                   # 缺开关名
            ("resource=--interval", "缺少"),               # 缺值
            ("resource=--interval=60", "合写"),            # = 合写
            ("resource=--dsn x", "不允许给"),              # 白名单外开关
            ("api=--interval 5", "不允许给"),              # api 无附加开关
            ("node=--interval 5", "不允许给"),             # node 间隔不在白名单
            ("resource=--interval 5 --interval 6", "重复指定开关"),
            ("resource=--interval 0", "正整数"),
            ("resource=--interval -5", "正整数"),
            ("resource=--interval 5.5", "正整数"),
            ("resource=--interval abc", "正整数"),
        ],
    )
    def test_rejections(self, value, fragment):
        with pytest.raises(config.ConfigError) as info:
            mon.parse_role_args(value)
        assert fragment in str(info.value)

    def test_shlex_quotes_around_flag_are_accepted(self):
        # 引号只影响切分，开关本身仍是 `--interval`（结构解析、无 shell 展开）。
        assert mon.parse_role_args("resource='--interval' 60") == {
            "resource": ("--interval", "60")
        }


class TestNodeRoleArgs:
    """task-57：受监管 node 的固定执行器开关（差分文档 task-57）。

    `--execute-os-operations` 是裸布尔，`--known-hosts` 是绝对路径；其余开关
    （尤其 `--dsn`/口令/token）仍然不得进 argv。Windows 反斜杠按字面量保留。
    """

    def test_bare_switch(self):
        assert mon.parse_role_args("node=--execute-os-operations") == {
            "node": ("--execute-os-operations",)
        }

    def test_switch_with_windows_known_hosts(self):
        value = "node=--execute-os-operations --known-hosts C:\\ProgramData\\dfc\\etc\\known_hosts"
        assert mon.parse_role_args(value) == {
            "node": (
                "--execute-os-operations",
                "--known-hosts",
                "C:\\ProgramData\\dfc\\etc\\known_hosts",
            )
        }

    def test_known_hosts_only(self):
        value = "node=--known-hosts C:\\ProgramData\\dfc\\etc\\known_hosts"
        assert mon.parse_role_args(value) == {
            "node": ("--known-hosts", "C:\\ProgramData\\dfc\\etc\\known_hosts")
        }

    def test_known_hosts_with_space_quoted(self):
        value = 'node=--known-hosts "C:\\ProgramData\\dfc\\etc\\known hosts"'
        assert mon.parse_role_args(value)["node"][1] == (
            "C:\\ProgramData\\dfc\\etc\\known hosts"
        )

    def test_node_and_resource_together(self):
        value = "resource=--interval 90;node=--execute-os-operations"
        assert mon.parse_role_args(value) == {
            "resource": ("--interval", "90"),
            "node": ("--execute-os-operations",),
        }

    @pytest.mark.parametrize(
        ("value", "fragment"),
        [
            # bool 不吃值，也不接受 =… 合写
            ("node=--execute-os-operations=true", "裸开关"),
            ("node=--execute-os-operations true", "位置参数"),
            ("node=--execute-os-operations --execute-os-operations", "重复指定开关"),
            # 路径开关：缺值/相对路径/逗号/控制字符/拿别的开关当值
            ("node=--known-hosts", "缺少"),
            ("node=--known-hosts etc\\known_hosts", "绝对路径"),
            ("node=--known-hosts C:\\ProgramData\\dfc,x", "逗号"),
            ("node=--known-hosts C:\\x\\y\x01", "控制字符"),
            ("node=--known-hosts --execute-os-operations", "绝对路径"),
            # 白名单外开关仍拒绝（argv 里不许出现口令/DSN）
            ("node=--dsn postgresql://x", "不允许给"),
            ("node=--execute-os-operations --token abc", "不允许给"),
        ],
    )
    def test_rejections(self, value, fragment):
        with pytest.raises(config.ConfigError) as info:
            mon.parse_role_args(value)
        assert fragment in str(info.value)

    def test_root_default_does_not_enable_node_switch(self):
        # 默认 argv 不启用固定执行器：只有部署显式写 DFC_MONITOR_ROLE_ARGS 才生效。
        merged = mon.resolve_role_args({})
        assert "--execute-os-operations" not in merged.get("node", ())


class TestResolveRoleArgs:
    def test_default_role_args(self):
        merged = mon.resolve_role_args({})
        assert merged == {role: tuple(argv) for role, argv in mon.ROLE_ARGS.items()}

    def test_override(self):
        merged = mon.resolve_role_args(
            {"DFC_MONITOR_ROLE_ARGS": "resource=--interval 90"}
        )
        assert merged["resource"] == ("--interval", "90")

    def test_override_node_switch(self):
        merged = mon.resolve_role_args(
            {
                "DFC_MONITOR_ROLE_ARGS": (
                    "node=--execute-os-operations "
                    "--known-hosts C:\\ProgramData\\dfc\\etc\\known_hosts"
                )
            }
        )
        assert merged["node"] == (
            "--execute-os-operations",
            "--known-hosts",
            "C:\\ProgramData\\dfc\\etc\\known_hosts",
        )
        # 未覆盖的角色仍用自己的默认值
        assert merged["resource"] == mon.ROLE_ARGS["resource"]

    def test_invalid_override_raises(self):
        with pytest.raises(config.ConfigError):
            mon.resolve_role_args({"DFC_MONITOR_ROLE_ARGS": "worker=--interval 90"})
