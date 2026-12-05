# PG 连接强制 TLS `verify-full`（task-135）

对象：客户端到 PostgreSQL 的连接安全基线——把「建池用 DSN 原样交给 libpq」改为「建池前按策略
规范化连接串，不满足即拒启」，让跨主机生产库不能再以明文/不校验主机名的模式静默上线。
本轮不动 `dfc/store/schema/delta.sql`，不引入客户端证书/mTLS（设计明确不新增该目标），
不做证书分发与轮换自动化。

## 1. 设计要什么

设计原文（`docs/design/部署与运维.md`，行号已核对）：

| 设计位置 | 原文要点 |
| --- | --- |
| :194（§3.1.2） | 「跨主机 PG 使用服务端 TLS，客户端 `verify-full` 及受信 CA/名称；证书路径、私钥 ACL、到期和轮换纳入清单；不新增客户端证书/mTLS 目标」 |
| :193（§3.1.2） | 远程连接「采用已核服务端身份的 TLS 与 SCRAM，禁止公网全放行或 trust」 |
| :387（§3.1.2 末） | 未声明 `DFC_ENV` 按 production 处理（与本轮默认口径同源） |
| :141（§3.1.2） | `DFC_DB_DSN` 属受控配置，不得进日志/普通目录响应 |

差距（实现前）：`Database` 把 `dsn` 直接交给 `AsyncConnectionPool(conninfo=dsn)`，`sslmode` 缺省时
libpq 默认 `prefer`（先明文后 TLS），运维写了 `require`/`verify-ca` 也不会校验服务端主机名；
更糟的是「池能连上」会被当成部署达标，跨主机明文连接可以无声存在。

## 2. 本轮交付

| 设计要什么 | 本轮交付 | 差距怎么算 |
| --- | --- | --- |
| `verify-full` + 受信 CA | 新增 `dfc/store/dsn_policy.py::enforce_tls`：`sslmode` 缺失/`allow`/`prefer`/`require`/`verify-ca` 在要求 TLS 时统一升级为 `verify-full`，并要求 `sslrootcert`（显式参数 > DSN > `DFC_PG_SSLROOTCERT`），CA 必须是存在的普通文件 | 就位；证书分发/到期轮换清单不在本轮（见 §5） |
| 不静默降级 | 要求 TLS 时遇到显式 `sslmode=disable` **直接拒启**（`config.ConfigError`，消息含 `common.bad_config`）。`disable` 是运维主动声明，静默改写会把危险配置藏在「启动成功」后面 | 豁免只能显式 `DFC_PG_REQUIRE_TLS=0` |
| 生产默认 | `config.pg_require_tls()`：显式 `DFC_PG_REQUIRE_TLS`（1/true/yes/on 与 0/false/no/off）优先；未设置时 `environment() == "production"`（未声明 `DFC_ENV` 即 production，:387）；非法值抛 `ConfigError`（fail closed，拼错的开关不能降级明文） | 与 :193/:194 一致 |
| 建池前 fail closed | `Database.__init__` 先 `enforce_tls(...)` 再 `AsyncConnectionPool`；失败即抛 `ConfigError`，`dfc/app.py:684-687` 的 `except config.ConfigError` 收口为退出码 2，不进入监听、不留裸 traceback | 与既有启动门禁同一条退出路径 |
| 两种 DSN 形式 | URL（`postgresql://...`）与 libpq keyword（`host=... sslmode=...`）都支持；解析/重建统一走 `psycopg.conninfo`，不手拼字符串，避免口令里的 `@`/`:` 被弄坏 | 就位 |
| 不泄露凭据 | 解析失败/策略拒绝的错误文案只给形状要求与字段名，**不回显原始 DSN 或口令**（psycopg/libpq 部分报错会回显连接串片段） | 与 :141/:213 一致 |
| 测试链不被新门禁打红 | `tests/support.py:43` 对本机无 TLS 测试实例显式 `DFC_PG_REQUIRE_TLS=0`（`setdefault`，便于 TLS 门禁用例 monkeypatch 覆盖） | 唯一豁免路径；生产不设此键 |

改动文件：

| 文件 | 行数 | 性质 |
| --- | --- | --- |
| `dfc/store/dsn_policy.py` | 159 | 新增：DSN 解析、TLS 策略、CA 校验 |
| `dfc/config.py` | 550（+36） | 追加 `PG_REQUIRE_TLS_ENV`/`pg_require_tls()`/`PG_REQUIRE_TLS`/`PG_SSLROOTCERT_ENV`/`PG_SSLROOTCERT`；未重排既有常量，未动 journal 门禁 |
| `dfc/store/pg.py` | 141 | `Database.__init__` 增 `require_tls`/`sslrootcert` 参数，建池前规范化 |
| `tests/unit/test_dsn_policy.py` | 205 | 新增 17 个用例 |
| `tests/support.py` | — | 测试 DSN 显式豁免（+7 行含注释） |
| `docs/impl/subagents/tls-verify.md` | 本文件 | 交付报告 |

## 3. 关键函数与行号

`dfc/store/dsn_policy.py`
- :1-26 模块 docstring（逐条引用 :194/:193/:387 与规则口径）
- :39 `_WEAK_MODES = frozenset({"", "allow", "prefer", "require", "verify-ca"})`
- :42 `def _bad_config(detail: str) -> config.ConfigError`（前缀 `common.bad_config:`）
- :48 `def _parse_conninfo(dsn: str) -> dict[str, str]`（`conninfo_to_dict`，异常不回显原文）
- :63 `def _resolve_required(required: bool | None) -> bool`
- :73 `def _env_rootcert() -> str`（`os.environ[DFC_PG_SSLROOTCERT]` → 启动快照）
- :82 `def _check_rootcert(path: str) -> str`（必须是存在的普通文件）
- :94 `def enforce_tls(dsn: str, *, required: bool | None = None, sslrootcert: str | None = None) -> str`
- :124 已 `verify-full` 分支（只补 CA / 校验，不改模式）；:133 豁免分支（显式 CA 仍校验）；:140 `disable` 拒启；:147 缺 CA 拒启；:154-157 升级与重建

`dfc/config.py`
- :115-120 设计引用与默认口径注释；:121 `PG_REQUIRE_TLS_ENV = "DFC_PG_REQUIRE_TLS"`
- :124 `def pg_require_tls(env: Mapping[str, str] | None = None) -> bool`；:139 非法值 `ConfigError`
- :144 `PG_REQUIRE_TLS = pg_require_tls()`（启动期快照）
- :148 `PG_SSLROOTCERT_ENV = "DFC_PG_SSLROOTCERT"`；:149 `PG_SSLROOTCERT = _env(...)`

`dfc/store/pg.py`
- :17 `from dfc.store.dsn_policy import enforce_tls`
- :32-33 新参数 `require_tls: bool | None = None`、`sslrootcert: str | None = None`
- :39 `self._conninfo = enforce_tls(dsn, required=require_tls, sslrootcert=sslrootcert)`；:41 池用 `conninfo=self._conninfo`

`tests/support.py`
- :37-43 `os.environ.setdefault("DFC_PG_REQUIRE_TLS", "0")` + 注释（本机测试库无服务端证书）

## 4. 取舍说明

**默认值取舍**：`DFC_PG_REQUIRE_TLS` 缺省时跟随 `DFC_ENV`——production（含未声明）要求 TLS，
显式 `dev`/`test` 放行本机无 TLS 实例。没有采用「全局默认 1」是因为本机 PG 是 127.0.0.1 无 TLS
实例，全局 1 会让所有测试 DSN 在建池处集体拒启；也没有采用「全局默认 0」是因为那等于把
生产基线交给运维记得去设。要求 TLS 时对 `disable` 选择拒启而非改写，理由见 §2 第三行。

**测试支撑改动依据**：`tests/conftest.py:25` 已 `setdefault DFC_ENV=test`，理论上默认就放行；
但若开发者 shell 里残留 `DFC_ENV=production`（或 CI 显式设 production 跑单测），`pg_require_tls()`
会翻成要求并让数千条测试在建池处失败。因此在 `tests/support.py`（conftest 在 :34 先 import 它，
早于任何 `Database` 构造）用 `setdefault` 钉住 `DFC_PG_REQUIRE_TLS=0`：只豁免测试进程，且
「验证门禁」的用例仍可用 `monkeypatch.setenv` 覆盖。生产不设此键，不受影响。

## 5. 验证（真实输出，本地 Python 3.13.3 / Windows，`PYTHONIOENCODING=utf-8`）

```
> python -m pytest tests/unit/test_dsn_policy.py -o addopts="" -q
17 passed in 7.09s
> python -m pytest tests/unit/test_config_env.py -o addopts="" -q
67 passed in 0.82s
> python -m pytest tests/unit/test_dsn_policy.py tests/unit/test_config_env.py -o addopts="" -q
84 passed in 1.57s
```

集成链未被新门禁打红（本机 PG 口令按 `tests/unit/test_alert_targets.py` 文档的 `111111` 口径）：

```
> DFC_TEST_DB=dfc_test DFC_PGPW=111111 python -m pytest tests/integration/test_retention_signature.py -o addopts="" -q
18 passed in 18.98s
```

全量单测复核（硬条件「不得集体失败」）：

```
> python -m pytest tests/unit -o addopts="" -q
第 1 次：2 failed, 3674 passed, 41 skipped in 126.05s
        （test_alert_targets.py::test_backup_malformed_never_healthy、
          test_monitor.py::test_zero_exit_is_a_normal_stop_and_is_not_restarted）
第 2 次：3676 passed, 41 skipped in 124.17s
```

那两条首次失败与本改动无关：单跑与「两文件同进程」跑均通过（`2 passed` / `47 passed, 1 skipped`），
第二次全量也全绿，属既有顺序/时序抖动；本轮未改其相关代码路径。

`ast.parse` 自检：`dfc/config.py`、`dfc/store/dsn_policy.py`、`dfc/store/pg.py`、
`tests/unit/test_dsn_policy.py`、`tests/support.py` 全部通过。

## 6. 未做/未验证（不得当作已验收）

- **真 TLS 实例未连**：没有连过任何启用服务端 TLS 的 PG，`verify-full` 握手、CA 信任链、
  主机名校验都只在连接串层面验证，未做真实握手。
- **证书分发未做**：设计 :194 要求「证书路径…到期和轮换纳入清单」，本轮只有读取与校验，
  没有证书分发、到期监控、轮换流程；`DFC_PG_SSLROOTCERT` 指向的文件由部署侧提供。
- **PG 17.x 未验**：本机 PG 版本未针对 17.x 做任何验证；行为依赖 libpq 的 `sslmode` 语义
  （`verify-full` 需要 `sslrootcert` 或系统根证书）。
- 未做 mTLS/客户端证书（设计明确「不新增客户端证书/mTLS 目标」）。
- 未跑全量集成（任务约束）；除 `test_retention_signature` 外的集成套件未验证。
- 未提交 git、未改 `docs/design/**` 与台账。

## 7. 上线注意

- 生产部署必须提供受信 CA：DSN 带 `sslrootcert=...` 或设 `DFC_PG_SSLROOTCERT`；两者都没有
  时 API 在启动阶段以退出码 2 拒绝启动（这是预期行为，不是故障回退）。
- 本机/纯测试实例若必须无 TLS，显式 `DFC_PG_REQUIRE_TLS=0`；不要用它覆盖跨主机生产库。
- 已写 `sslmode=verify-full` 且不给 CA 的连接串保持不变（系统信任链也是合法部署）；
  但显式给的 `sslrootcert` 文件不存在会被拒。
- 回滚：三处代码改动相互独立，回退 `dfc/store/pg.py` 的 `_conninfo` 行与 `dfc/config.py`
  追加块即可恢复「DSN 原样建池」；`tests/support.py` 的豁免与新增单测可一并删除。
