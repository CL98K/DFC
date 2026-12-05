# NATS 生产化：客户端 mTLS 与集群路由配置面报告

> 任务：`task-136`——客户端 mTLS（CA/证书/私钥/校验策略）与集群路由（`DFC_NATS_ROUTES`）配置面，以及 `deploy/nats/` 部署清单的补齐。
> 执行人：子代理 `nats-prod`；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只改 `dfc/runtime/transport/nats_backend.py`、`tests/unit/test_nats_tls_config.py`、`deploy/nats/README.md`，只新增本报告；**未改 `dfc/config.py`（另一子代理在改）、未改 `deploy/nats/SHA256SUMS`、未改 `docs/design/**`、未改差异台账、未跑全量集成、未执行任何 git 命令、未加 skip/xfail**。
> 本卡不连真 broker：真 `nats-server 2.12.14`（客户端口 4237 / 监控 8222）此前跑过，但 **mTLS broker 与 cluster 均未起**，见 §4。

## 0. 一句话结论

客户端侧 mTLS 与集群路由已落地为**可测的配置面**：`NatsTlsConfig`（`nats_backend.py:194`）从 `DFC_NATS_TLS_CA/CERT/KEY/VERIFY` 构造 `ssl.SSLContext`（`:228`），`cluster_routes()`（`:320`，实现在 `_cluster_routes()` `:278`）把 `DFC_NATS_ROUTES` 归一为 `nats://host:port` 并去重，二者都在 `NatsBus._connect`（`:438`）拨号**之前**解析，配置错误抛 `nats_tls_config` / `nats_routes_config` 而非被包成 `nats_unreachable`；`_connect_options()`（`:325`）把 TLS 作为 `tls=` 传给 `nats.connect`（nats-py 收 `ssl.SSLContext`）。
新增 `tests/unit/test_nats_tls_config.py`（371 行，11 个测试函数 / 29 个用例含参数化，**29 passed in 2.86s**），含一份用 `cryptography` 现场签的自签证书做**真 SSLContext 加载**（非 mock）；NATS/transport 相关 6 个单测文件合计 **125 passed in 14.47s**。`deploy/nats/README.md` 从 53 行补到 181 行，新增校验和来源（`:27`）、客户端 mTLS（`:69`）、集群落点（`:106`）、8222 边界（`:145`）、轮换（`:156`）。
**未覆盖**：真 mTLS 握手与真两节点 cluster 都未跑；`SHA256SUMS` 未动（与上游资产逐字节一致，见 §2.3）。

## 1. 环境与复跑方式

```bash
cd /c/Users/black/Desktop/WorkerSpace/DFC
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_nats_tls_config.py      # 29 passed
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_nats_tls_config.py \
  tests/unit/test_nats_connect_options.py tests/unit/test_nats_credentials.py \
  tests/unit/test_runtime_transport.py tests/unit/test_transport_single_inflight.py \
  tests/unit/test_wire_budget.py -q                                             # 125 passed
```

环境：本机 python 3.13.3（不用 venv）、OpenSSL 3.0.16、`nats-py`（已装，`Client.ssl_context` 直接把 `options["tls"]` 当 `ssl.SSLContext` 用）、`cryptography>=42`（`pyproject.toml:8`，已装 50.0.2）。`git status`/`git diff` 均不可用——**工作目录没有 `.git`**（`fatal: not a git repository`），故 §2 的行号以文件当前内容为准。

不连 broker 的自检（README §4 同款，已实跑，未配 TLS 时输出 `None`）：

```bash
PYTHONIOENCODING=utf-8 python -c "from dfc.runtime.transport.nats_backend import _connect_options as o; c=o().get('tls'); print(c and (c.verify_mode, c.check_hostname, len(c.get_ca_certs())))"
```

## 2. 实现

### 2.1 客户端 mTLS（`dfc/runtime/transport/nats_backend.py`）

| 位置 | 内容 |
| --- | --- |
| `:153-158` | env 常量与开关词表：`DFC_NATS_TLS_CA/CERT/KEY/VERIFY`、`DFC_NATS_ROUTES`；`_TRUE_WORDS={"1","true","yes","on"}`、`_FALSE_WORDS={"0","false","no","off"}` |
| `:167 _env_text` | 去空白，空串视为未设置（避免 `export X=` 配出 `cafile=""`） |
| `:176 _env_switch` | `True/False/None`；非法词直接 `TransportError("nats_tls_config", …)`，不猜测 |
| `:194 NatsTlsConfig` | `frozen dataclass`：`ca_file/cert_file/key_file`、`verify_hostname: bool = True` |
| `:213 from_env()` | 四项全缺 → `None`（保持"零配置即明文"的旧行为）；空串归一为 `None` |
| `:228 ssl_context()` | 见下 |

`ssl_context()` 的顺序与理由：

1. `cert_file` / `key_file` **必须成对**，只给一半抛 `nats_tls_config`（"DFC_NATS_TLS_CERT 与 DFC_NATS_TLS_KEY 必须成对配置"）。本机 nats-py 的 `connect(tls=...)` 只接受 `ssl.SSLContext`（`Client.ssl_context` 直接返回 `options["tls"]`，传元组会以 "no ssl context provided" 之类的迟到错误失败），证书必须在这里装进 context；一半凭据属于配置错误，应在建连前就报出来。
2. 只对 `cert_file`/`key_file` 做 `os.path.isfile` 预检（缺文件给具体路径）；**CA 不预检**——`ssl.create_default_context(cafile=...)` 已经会给出清晰报错，而 `tests/unit/test_nats_connect_options.py:138-146` 用 `/etc/dfc/tls/ca.crt` 这种在 Windows 上不存在的路径断言 `calls == [该路径]`，加预检会把既有测试打红。
3. `verify_hostname=True` → `CERT_REQUIRED`；`False` → 先 `check_hostname=False` 再 `verify_mode=CERT_NONE`（顺序反了 Python 会抛 `ValueError`）。
4. 服务端证书加载 `load_cert_chain` 的 `OSError`（私钥有口令、证书与私钥不匹配、PEM 损坏）统一转 `TransportError("nats_tls_config")`，`detail` 带原始异常；`create_default_context` 的 `OSError`（CA 文件不可读/非 PEM）同样处理。

`cryptography` 只在测试里用来签自签证书，不进入运行时代码：客户端私钥必须是**已解密的 PEM 文件**，口令保护由部署方自行解密（README §4 已写明），代码不做口令交互。

### 2.2 集群路由（`_cluster_routes`，`:278`）

- 公开入口 `cluster_routes(raw=None)`（`:320`）只是 `_cluster_routes`（`:278`）的薄封装：task-136 约定的名字与内部实现共用一份逻辑，测试同时断言两者输出一致。
- `DFC_NATS_ROUTES` 逗号分隔 `host:port`；**只作种子补充**，不改 `_url()` 的 `DFC_NATS_URL` 语义（`_url()` 仍是默认 `nats://127.0.0.1:4222`）。
- 用 `rpartition(":")` 取最后一段端口，`[::1]:6222` 这类 IPv6 字面量可用；带 scheme、带 `user@`、端口非数字、端口越界（1..65535）一律抛 `nats_routes_config` 并回显原文（`f"{NATS_ROUTES_ENV} 里的 {entry!r} 不是 host:port"`）。换行、首尾空白、空段跳过，允许尾逗号。
- 归一为 `nats://{host}:{port}` 后按出现顺序去重——同一 route 反复重连时不能出现两条相同条目。
- `NatsBus._seeds()`（`:425`）在 `self.servers`（来自 `_url()`）后追加 routes 中未出现者；`_connect`（`:449/:452`）在 `try` 之前取 `options` 与 `servers`，所以配置错误不会被 `except` 收成 `nats_unreachable`：配置问题必须一眼看出是配置问题。

### 2.3 `deploy/nats/SHA256SUMS`：不动，记录来源

`deploy/nats/SHA256SUMS` 的当前内容与上游 release 资产**逐字节一致**：本地文件 sha256 与 GitHub release `v2.12.14` 的 `SHA256SUMS` 资产 digest 同为 `5c3c3105405b470093a29b8c756e4bb2399ff88467cec7dfc6429cf75baddf25`；三个分发件按条目校验全部 OK。**因此该文件一字未改**——手动"补全/格式化"会破坏它与上游的可比对性，而这正是它唯一的用处。

上游只发布 `SHA256SUMS`，没有独立 GPG 签名；可信链是 HTTPS + release 资产 digest。校验只针对本仓保留的三个制品（上游清单另含 deb/rpm/sbom 等 49 项，直接 `-c` 会因缺文件失败），README §2.1 给了可跑的命令：

```bash
cd deploy/nats/dist && grep -E 'linux-amd64\.tar\.gz|linux-arm64\.tar\.gz|windows-amd64\.zip' \
  ../SHA256SUMS | sha256sum -c -
```

升级版本时按 README §2.1：下载新 `SHA256SUMS` → 核对 API digest → 整文件替换 → 再校验制品，**不手写哈希**。

### 2.4 README 结构（`deploy/nats/README.md`，181 行）

| 节 | 行 | 要点 |
| --- | --- | --- |
| 1 部署规则 | `:5` | 原文保留 |
| 2 制品 / 2.1 校验和来源 | `:15` / `:27` | 2.1 新增：来源、身份哈希、过滤校验命令、升级流程、禁止手改 |
| 3 现有文件与配置 | `:45` | 文件表补齐 `secure.conf` 说明（TLS + authorization 骨架），env 表补 `DFC_NATS_TLS_CERT/KEY` 与 `DFC_NATS_ROUTES` |
| 4 客户端 mTLS | `:69` | env 样例、EKU `clientAuth`、私钥 0600/`icacls`、`provision.py` 不签发客户端证书、自检命令 |
| 5 集群落点 | `:106` | `DFC_NATS_ROUTES` 语法/归一/去重；broker 侧 `cluster{}` 片段（与 `conf/nats-linux.secure.conf:118-139` 一致）；**`nats-route://` 是 broker 语法，客户端仍是 `host:port`** |
| 6 8222 监听边界 | `:145` | 监控口无鉴权时泄露 cluster 名/accounts/连接数 → 绑 127.0.0.1 或管理网；`nats-linux.conf` 现状是全体网卡 |
| 7 口令与证书轮换 | `:156` | 加新用户 → reload（不可用时重启，标注未实测）→ 切客户端 → 撤销旧用户并核 `/connz` → 记录；证书提前 30 天 |
| 8 待实现与验证 | `:174` | 原 3 条 + 新增"mTLS 仅单测、未与真 broker 握手" |

## 3. 测试

新增 `tests/unit/test_nats_tls_config.py`（371 行）：

- 夹具：`pem_files` 用 `cryptography` 现签 RSA-2048 自签证书（CN `dfc-nats-client`、`O=DFC test`、`BasicConstraints(ca=True)`、`KeyUsage(key_cert_sign)`、EKU `CLIENT_AUTH`），写 `ca.pem`/`client.pem`/`client.key`；`autouse clean_env` 清 `DFC_NATS_TLS_*`/`DFC_NATS_URL`/`DFC_NATS_ROUTES`。
- 用例矩阵：无配置 → `None` 且 `_connect_options()=={}`；`VERIFY` 的 on/off 词表（含大小写与空格）；非法 `VERIFY` → `nats_tls_config`；CA/cert/key 文件缺失 → `nats_tls_config`；cert/key 只给一半 → "成对"；非 PEM → `nats_tls_config`；三件套齐全 → `CERT_REQUIRED` + `check_hostname=True` 且 CA 列表里能找到 `O=DFC test`（Windows 根库有 `subject` 为空串的条目，故按 RDN 对遍历而不是查 `subject`）；`nats.connect` 被替换后断言 `tls` 是 `ssl.SSLContext`、`servers` 含归一后的 routes 且重复项被丢弃、`allow_reconnect=False` 之后被 `_enable_auto_reconnect` 置 True；坏 TLS 配置时 `dialed == []`（拨号前就失败）；routes 的空值/空白/去重/IPv6/7 种非法形态；`_seeds()` 与 URL 种子去重；`cluster_routes()` 与 `_cluster_routes()` 输出一致。

真实输出：

```text
$ python -m pytest tests/unit/test_nats_tls_config.py
29 passed in 2.86s

$ python -m pytest tests/unit/test_nats_tls_config.py tests/unit/test_nats_connect_options.py \
    tests/unit/test_nats_credentials.py tests/unit/test_runtime_transport.py \
    tests/unit/test_transport_single_inflight.py tests/unit/test_wire_budget.py
125 passed in 14.47s
```

既有 `test_nats_connect_options.py` 的 5 个用例（含 `VERIFY=0` → `CERT_NONE`、CA-only → `CERT_REQUIRED`、无配置 → `{}`）全部保持通过：`_connect_options()` 仍走 `ssl.create_default_context`，只是 CA/VERIFY 的来源从 `config.nats_tls_*()` 改为本模块 env 解析（那三行 `config.*` 调用已删除，`dfc/config.py:417/422` 的 `nats_tls_ca/nats_tls_verify` 现在**无生产调用方**，仅 `tests`/`build/lib` 旧副本涉及；清理属 config 车道的后续项）。

## 4. 风险与未覆盖

1. **真 mTLS broker 未起**：全部 TLS 证据止于"能构造出正确的 `SSLContext` 并作为 `tls=` 传给 `nats.connect`"。未验证：对端 `tls { verify: true }` 的 NATS 服务端是否接受本客户端证书（双向校验）、SAN/EKU 不匹配时的真实报错形态、私钥错误时的握手失败耗时。测试用的是自签 CA + 自签客户端证书，**没有** CA 签发链、没有 CRL/OCSP。
2. **cluster 未实跑**：`DFC_NATS_ROUTES` 只验证到"解析、归一、去重、进入 `servers`"；未起两节点、未验证 route 认证（`cluster.authorization`）与 `nats-route://` 的 TLS、未验证部分节点不可达时 nats-py 的重连顺序与 `max_reconnect_attempts=3` 的实际行为。`connect_timeout=5s` 是**每个 server** 的超时，routes 越多最坏建连时间越长（N 个 seed 最坏约 `N×5s`），部署时留意。
3. **`reload` 未实测**：README §7 的"加用户 → `nats-server --signal reload`"标注为未实测；NATS 对 `authorization` 的 reload 支持随版本而变，若不可用需重启（重启会断所有连接，客户端 `allow_reconnect=True` 才会自愈）。
4. **8222 无鉴权**：`nats-linux.secure.conf` 只把监控口绑到 `127.0.0.1:8222`，未加 `http` 鉴权；若改绑管理网，需前置反代/ACL，README §6 只给了边界说明，未给反代配置。
5. **凭据来源仍是 `config.py` 的 env**：`_connect_options()` 对 user/password/token 仍读 `config.nats_user/nats_password/nats_token`，读写文件型凭据（`*_FILE`）不在本卡范围。
6. **并发干扰（环境，非本卡缺陷）**：跑全量 `tests/unit` 时 6 条失败集中在 `test_audit_fault_domain.py`（4）与 `test_platform_health_four_targets.py`（2），根因是另一子代理正在改 `dfc/services/system/alerts.py`，`dfc/cli/monitor.py:157` 的 `from dfc.services.system.alerts import clean_exit_code, expected_stop_authorized` 当前 `ImportError: cannot import name 'clean_exit_code'`；单文件复跑该审计测试通过。与本卡改动无交集（本卡只碰 `dfc/runtime/transport/nats_backend.py`）。

## 5. 验证证据清单

| 验收点 | 证据 |
| --- | --- |
| 无 TLS 配置 → 行为不变 | `_connect_options()=={}`（`test_nats_connect_options.py` 既有用例 + 新增 1 条） |
| 三件套 → `ssl.SSLContext` | 新增用例 `test_full_mtls_builds_verifying_context`（真 PEM，断言 `CERT_REQUIRED`/`check_hostname`/CA 含 `O=DFC test`） |
| 缺文件/cert-key 不成对 → `nats_tls_config` | 5 条参数化用例 + 2 条语义用例 |
| `tls=` 真进 `nats.connect` | `test_connect_passes_tls_context_and_routes`（替换 `nats.connect`，断言 `isinstance(kwargs["tls"], ssl.SSLContext)`） |
| routes 去重/拒非法 | `test_routes_normalized_and_deduped`、`test_routes_bad_entry_is_rejected`（7 条参数化）、`test_routes_empty_means_no_extra_seed`、`test_seeds_do_not_duplicate_url_seed` |
| 配置错误早于拨号 | `test_connect_fails_before_dial_when_tls_files_are_broken` 断言 `dialed == []` |
| 校验和不编造 | `deploy/nats/SHA256SUMS` 与上游资产哈希一致；README §2.1 过滤校验命令实跑 3×OK |
| 不回归既有 NATS 行为 | 6 个单测文件 125 passed |
