# NATS 制品与部署

版本为 `nats-server 2.12.14`。部署规则见[架构设计](../../docs/design/数织云DFC架构设计.md)与[部署与运维](../../docs/design/部署与运维.md)。NODE 操作系统独立监管 NATS、worker、report；现有模板不代表该完整启动链已验证。

## 1. 部署规则

- 每个 NODE 部署 NATS、worker、独立 report，由操作系统分别监管；不得再由 worker 启动或监管 NATS/report，也不得出现两个监督者争用同一实例。
- 接管既有实例须确认制品、配置、存储目录和唯一监管关系；不能安全接管时，先确认旧进程退出。健康未知或 PG 不可用不触发活进程重启。
- 节点报告不依赖 worker/NATS。NATS 未就绪不接新任务；固定维护先禁用自动拉起并排空，未解除任务、未知结果、lease/reservation、恢复 pin 及本地或远端消费者阻止停止卸载。按冻结安装归属先停 worker 并确认，再停 NATS；report 保留到末尾，由 OS 最后停止。不清持久化数据，不自动恢复准入。
- worker 只执行任务，不因同机部署获得任意 JetStream 管理权限。执行总线由协调服务创建、恢复和清理。
- 4222 为客户端端口，6222 为受控路由，8222 为受限监控。集群名一致、实例名唯一；客户端必须验证服务端 TLS 证书信任链及名称，每客户端独立凭据与最小 ACL，禁止共用全局 token 或原样传入 HTTP Bearer；routes 使用受控独立 cluster 凭据，不建设客户证书平台。补齐认证、TLS、最小权限及磁盘参数后才能投产，不能直接使用缺少认证的模板。
- 节点身份撤销须撤销对应 NATS 独立主体凭据/ACL 并确认旧连接断开；未确认或主体状态 unknown 时隔离且不接新任务，不以 API 已拒绝代替总线撤销成功。不清旧 boot/lease/unknown/pins。
- 首发 JetStream R1，消息最长驻留 1 小时，容量不足可更早失效；过期不自动删除 stream、consumer 或恢复载荷。计算落点不等于实际 broker 落点，监控覆盖生产者→ broker →消费者两段路径。

## 2. 制品

官方来源：`https://github.com/nats-io/nats-server/releases/download/v2.12.14/<文件名>`。使用前按 `SHA256SUMS` 校验。

| 平台 | `dist/` 文件 | 字节数 | SHA-256 |
|---|---|---:|---|
| windows/amd64 | `nats-server-v2.12.14-windows-amd64.zip` | 6862392 | `e47765d49e4b768de0a583906dbbbd9a8475f21c5ff8ac28d2110f5f2197148c` |
| linux/amd64 | `nats-server-v2.12.14-linux-amd64.tar.gz` | 6675238 | `84e7251f6a745e5950b9adf2159638a29fbfdcec040c13674b2362a3446b4eaa` |
| linux/arm64 | `nats-server-v2.12.14-linux-arm64.tar.gz` | 6070484 | `5c7f50a6c14883a04475c6e6ed54b2091b0fa00c7022c10e21d395fdfc5a211d` |

上游不提供 Windows arm64 制品。Linux 使用 `conf/nats-linux.conf`，Windows 使用 `conf/nats-windows.conf`；安装目录、账号及服务参数按实际节点配置。

### 2.1 校验和的来源

`SHA256SUMS` **不是本仓自填的清单**，而是上游 release 附件本身：本文件的 SHA-256 为
`5c3c3105405b470093a29b8c756e4bb2399ff88467cec7dfc6429cf75baddf25`，与
`https://api.github.com/repos/nats-io/nats-server/releases/tags/v2.12.14` 里
`SHA256SUMS` 资产的 `digest` 一致；`dist/` 下三个文件的实际哈希也与清单逐条相同。
上游只发布 `SHA256SUMS`，没有独立的 GPG 签名，所以**不要**把「清单能验过」当成来源证明：
它只证明「下载到的文件与清单同源」，清单自身仍要靠 GitHub release 页面（HTTPS）获取。

```bash
# 上游清单含 deb/rpm/sbom 等全部资产，本仓只留三个；按名字过滤后校验（已实跑通过）
cd deploy/nats/dist && grep -E 'linux-amd64\.tar\.gz|linux-arm64\.tar\.gz|windows-amd64\.zip' \
  ../SHA256SUMS | sha256sum -c -
# Windows: 用 certutil -hashfile <文件> SHA256 与上表逐条比对
```

升级版本时整份替换 `SHA256SUMS`（保持与上游资产字节一致），不要手改单行哈希。

## 3. 现有文件与配置

| 文件／目录 | 用途与限制 |
|---|---|
| `dist/`、`SHA256SUMS` | 离线制品与上游校验清单（来源见 2.1） |
| `conf/` | 仅开发模板；未配置认证、TLS 及受控监听边界，不可直接用于生产。部署前须落实客户端/routes 身份与最小 ACL、4222/6222 可达范围及 8222 管理网隔离，并补实例名、容量参数；本次未验证实际监听或网络暴露。`nats-linux.secure.conf` 已含 TLS+authorization 骨架，客户端侧 mTLS 见第 4 节，路由见第 5 节 |
| `install.sh`、`install.ps1` | 现有脚本，须验证固定安装归属、低权账号与 OS 独立监管；不是完整投产证明 |
| `systemd/dfc-nats.service`、`winsw/dfc-nats.xml` | OS 独立服务模板，实际启用与唯一监管须按冻结平台验证；未验证平台保持不支持 |

| 环境变量 | 当前读取行为 |
|---|---|
| `DFC_BUS` | 默认 `local`；分布式部署设 `nats`，非法值报 `bad_backend`，连接失败不降级 |
| `DFC_NATS_URL` | 默认 `nats://127.0.0.1:4222`，支持逗号分隔种子列表 |
| `DFC_NATS_TLS_CA` | CA 文件路径；未配使用系统信任库（本机 `conf/nats-linux.secure.conf` 启用了 TLS，客户端必须配它或显式放宽校验） |
| `DFC_NATS_TLS_CERT` / `DFC_NATS_TLS_KEY` | 客户端证书与私钥，**必须成对**；配了才发客户端证书（broker `tls { verify: true }` 要求）。路径不存在或不是 PEM 时在建连前抛 `nats_tls_config`，不会退化成无客户端证书 |
| `DFC_NATS_TLS_VERIFY` | 实现默认 `1`；生产须为 `1` 并验证证书信任链及服务端名称。`0` 只放宽校验（自签/实验），仍走 TLS 握手、不降级明文 |
| `DFC_NATS_ROUTES` | 逗号分隔 `host:port`（通常是 cluster 端口 6222），作为额外 seed 追加在 `DFC_NATS_URL` 之后，归一化为 `nats://` 并去重；漏端口/带 scheme/端口越界抛 `nats_routes_config`。只影响客户端落点，不改变 CONNECT 语义 |
| `DFC_NATS_USER` / `DFC_NATS_PASSWORD` | 凭据由部署独立配置、**必须成对**；secure 模板的三个账号（`dfc-api`/`dfc-worker`/`dfc-observer`）各用自己那一对，不共用全局 token，也不把 HTTP Bearer 原样发给 broker |
| `DFC_NATS_TOKEN` | 与账号/口令**互斥**；同时给是配置错误 |

只给一半凭据、或 token 与账号口令同给，`dfc/runtime/transport/nats_backend.py::_connect_options` 会抛 `ConfigError` 拒绝连接，**不静默退回匿名，也不以鉴权失败降级明文**（匿名连到开了 authorization 的 broker 只得到一条难定位的 Authorization Violation）。TLS 与 routes 的配置错误同类处理：`NatsTlsConfig.ssl_context`（`nats_backend.py:228`）与 `_cluster_routes`（`nats_backend.py:278`）都在 `NatsBus._connect` 拨号**之前**抛 `TransportError("nats_tls_config")` / `TransportError("nats_routes_config")`，避免被包成 `nats_unreachable` 让人误判成网络故障。

以上键已由现有配置与 tracker 确认，**不代表 routes、轮换、8222 访问控制已验**：`conf/nats-linux.conf` 现把 `http_port` 绑全网卡、cluster/routes 段整体注释，`conf/nats-linux.secure.conf` 只是模板且 api 与 worker 账号权限块尚未分离。普通目录/API/审计只返回安全配置状态，不返回口令/token/秘密原值。

## 4. 客户端 mTLS

服务端要客户端证书，必须同时满足：`tls { cert_file, key_file, ca_file, verify: true }` 里
`ca_file` 是**签发客户端证书的那张 CA**（`verify: false` 时 broker 不请求客户端证书，
配了 `DFC_NATS_TLS_CERT` 也只是白白多带一份材料）。客户端侧：

```bash
export DFC_BUS=nats
export DFC_NATS_URL=nats://nats-a.intra:4222,nats://nats-b.intra:4222
export DFC_NATS_TLS_CA=/etc/dfc/tls/ca.pem          # 签发服务端证书的 CA
export DFC_NATS_TLS_CERT=/etc/dfc/tls/client.pem    # 本节点客户端证书
export DFC_NATS_TLS_KEY=/etc/dfc/tls/client.key     # 0600，属主 = 运行 worker 的低权账号
export DFC_NATS_TLS_VERIFY=1
export DFC_NATS_USER=dfc-worker DFC_NATS_PASSWORD='…'
```

- 证书里必须带 `extendedKeyUsage=clientAuth`，并且 `subjectAltName` 覆盖**实际拨号用的主机名**
  （`DFC_NATS_URL` 写 IP 就要有 IP SAN；写了 DNS 名就要有 DNS SAN）。
- `DFC_NATS_TLS_VERIFY=1` 时主机名校验由 `ssl` 模块执行；把名字写错会得到
  `nats_unreachable`（nats-py 把握手错误统一收敛），排查顺序是：先看 broker 的
  `tls: client certificate required` / `bad certificate` 日志，再对证书做
  `openssl x509 -in client.pem -noout -subject -ext subjectAltName,extendedKeyUsage`。
- 私钥权限：Linux `0600`、属主为运行账号；Windows 用 `icacls` 只授给服务账号。
  客户端证书不由 `provision.py` 签发（它只写 broker 配置与口令），落地权限与签发流程
  属于运维 PKI，须人工确认。
- 只写 `DFC_NATS_TLS_VERIFY=0`（不给 CA/证书）仍是 TLS 但**不校验**服务端，仅限本机实验；
  生产用它会同时失去“连的是不是我的 broker”和“证书名对不对”两层保护。
- 客户端证书与 `DFC_NATS_USER` 是**两层**认证：mTLS 只证明“这是某台机器”，账号 ACL 才决定
  “它能发布/订阅什么”；不要把客户端证书当账号用。

自检（不连 broker，只验配置能否构成 SSLContext；没配 TLS 时 `tls` 为 `None`）：

```bash
python -c "from dfc.runtime.transport.nats_backend import _connect_options as o; \
c=o().get('tls'); print(c and (c.verify_mode, c.check_hostname, len(c.get_ca_certs())))"
```

## 5. 集群落点（`DFC_NATS_ROUTES`）

broker 侧开 cluster（`conf/nats-linux.secure.conf` 末段有注释好的块）：

```conf
cluster {
  name: "dfc-nats"
  host: "0.0.0.0"          # 只允许对端节点访问 6222
  port: 6222
  tls {
    cert_file: "/etc/dfc/tls/nats-server.crt"
    key_file:  "/etc/dfc/tls/nats-server.key"
    ca_file:   "/etc/dfc/tls/ca.crt"
    verify: true
    timeout: 5
  }
  routes: [
    nats-route://nats-host-a:6222
    nats-route://nats-host-b:6222
  ]
  authorization {
    timeout: 5
    users: [
      { user: "dfc-route", password: "…" }
    ]
  }
}
```

- 6222 是**受控路由**端口：只允许对端 NATS 节点访问，不要对应用网段放开。
- routes 的凭据是 broker 之间用的（`dfc-route`），与应用账号（`dfc-api`/`dfc-worker`）分开；
  两者混用等于把集群内部权限发给业务进程。
- 客户端侧只需 `DFC_NATS_ROUTES=cnt1:6222,cnt2:6222`：它把 cluster 端口作为**额外 seed**
  追加，主 seed 抖动时还有别的落点；不实现服务端拓扑发现，也不要求客户端能连 cluster 端口——
  应用端口（4222）与路由端口（6222）的防火墙策略通常是不同的，客户端能连 6222 时再配它，
  否则保持只配 `DFC_NATS_URL`。
- broker 的 `routes: [...]` 里写 `nats-route://`（broker 语法），客户端 `DFC_NATS_ROUTES` 只写 `host:port`；
  写成 `nats://…` 会被 `_cluster_routes` 拒绝（fail-closed，不静默丢掉）。

## 6. 8222 监听边界

`http`/`http_port` 是**未鉴权**的监控与管理面（`/varz` 会暴露集群名、连接数、账号名；
`/jsz` 暴露 stream/consumer 配置）：

- 只绑 `127.0.0.1:8222` 或独立管理网卡，**不要** `0.0.0.0`；`conf/nats-linux.conf` 当前是
  全网卡绑定，投产前必须改。
- 需要跨机抓指标时用 SSH 隧道 / 反代 + 认证，不要把 8222 直接放进应用网段。
- `conf/nats-linux.secure.conf` 已是 `http: "127.0.0.1:8222"`，但仍是明文 HTTP；
  `/healthz` 可给探针用，`/varz` 别给非运维角色。

## 7. 口令与证书轮换

顺序固定，先加新、再切换、最后撤销旧，任何一步失败都停在“旧凭据仍可用”的状态：

1. **加新**：broker 配置里给该账号加新口令（或给新客户端证书签一张新证书，新旧证书的
   `subject`/SAN 可不同），`systemctl reload dfc-nats`（SIGHUP）。NATS 2.12 支持配置热加载，
   但**本仓未在本机实测 reload 后口令立即生效**；若 `reload` 后旧口令仍能登录，改用
   `systemctl restart`，并接受一次短暂断连。
2. **切客户端**：改 worker 的 `DFC_NATS_PASSWORD` / `DFC_NATS_TLS_CERT|KEY` 并重启 worker
   （客户端只在建连时读环境变量）；确认 `nats server report connections` 或 `/connz` 里
   该账号已用新凭据建立连接。
3. **撤销旧**：删掉配置里的旧口令/旧证书，再 `reload`；确认旧连接被断开（`/connz` 里不再有
   带旧 `client_id` 的连接），并把旧 `client.key` 从磁盘删除。
4. **记录**：轮换时间、涉及账号、证书序列号写进变更单；证书到期前 30 天重复本流程。

撤销节点身份时先撤销其 NATS 凭据/ACL 并确认旧连接断开，再处理任务状态（见第 1 节）；
`/connz` 看不到的旧连接不能假定已断。

## 8. 待实现与验证

- OS 独立服务的启动、接管、退出确认、重启退避、固定维护禁用与独立 report 链；不再实现 worker 监管 NATS 的旧方案。
- 各平台低权部署、停止行为及配置生效；跨节点 routes 独立 cluster 凭据、服务端 TLS 信任链/名称验证、每客户端独立凭据/最小 ACL，以及撤销确认与旧连接断开。
- 实际负载、磁盘持久性、故障恢复、24 小时长稳及独立备份恢复。制品版本或配置校验不能替代这些验证。
- 客户端 mTLS 只在单测里用自签证书验证了“能构成 SSLContext”，**没有**对真 `tls { verify: true }`
  broker 做过握手；cluster routes 也只验证了解析与下发，**没有**起两节点实跑。这两条是投产前
  必须补的演练（见 `docs/impl/subagents/nats-prod.md`）。
