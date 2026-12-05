# 本地开发启动（Windows）

用 PowerShell 起一整套 DFC dev 拓扑，浏览器打开 **http://127.0.0.1:8899/** 就能看页面。

- 演示账号：**admin / 111111**（`dfc_user.account=admin`，角色 `super`）
- 数据库：`postgresql://postgres:111111@127.0.0.1:5432/dfc`（本机 dev 库，schema 与冻结 manifest 一致的 108 表）
- 日志：`logs/dfc-api.log`、`logs/dfc-scheduler.log`、`logs/dfc-resource.log`、`logs/dfc-worker.log`（每个角色自己写，单行 JSON）；
  `logs/*.console.log`、`logs/*.console.err.log` 是启动脚本收集的**控制台**输出，与角色日志不是同一个文件
- 临时文件：全部落项目 `TEMP/`（见下「临时目录约定」），不写系统临时目录

## 1. 起服务

一条命令起全部（api/scheduler/resource/worker + monitor 自报 + 节点协调）：

```powershell
# 全量：api(8899) + scheduler + resource + worker + dfc-monitor
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-all.ps1 -Monitor

# 再带节点身份，让页面 dfc-node 一行也 alive（node_xxx 由 POST /api/v1/nodes 返回，见 §3）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-all.ps1 -Monitor -NodeId node_152e1c7ed0a5
```

`-Monitor` 起的是 `dfc.cli.monitor --no-supervise --interval 5`：**只探测依赖库并自报
`dfc-monitor` 自身状态，不拉起、不重启任何控制**，所以不会和本脚本形成双监管。
`dfc-worker` **不由 monitor 监管**——monitor 的监管闭集只有 `api/sched/resource/node`
（见 `dfc/cli/monitor.py` 文件头：不监管 PostgreSQL、NATS、worker、reporter），
worker 始终由本脚本直接起（`-NoWorker` 可关）。

只要 api + 前端（最小可用）：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-dev.ps1
```

脚本是幂等的：已经在跑的角色（PID 记在 `TEMP/dfc-pids.json`，api 以端口真实监听者为准）会跳过，不会起第二份。

启动完成脚本会自检并打印：

```
dfc-api        PID 82272   复用已在运行的实例
dfc-scheduler  PID 83940   复用已在运行的实例
dfc-resource   PID 73468   复用已在运行的实例
dfc-worker     PID 16544   复用已在运行的实例
dfc-node       PID 80908   复用已在运行的实例
dfc-monitor    PID 78664   复用已在运行的实例
端口 8899 监听中：PID 82272
GET http://127.0.0.1:8899/ -> HTTP 200
```

## 2. 看状态 / 停

```powershell
# 进程表 + 端口 + HTTP
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-all.ps1 -Status

# 停（先停 worker/scheduler/resource，最后停 api）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-all.ps1 -Stop
```

手工核对（不依赖脚本）：

```bash
netstat -ano | grep ':8899' | grep LISTENING        # 谁是监听者
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8899/    # 200
curl -s http://127.0.0.1:8899/healthz               # {"ok":true,"role":"api",...}
curl -s http://127.0.0.1:8899/readyz                # 依赖逐项 ok（database/schema/keyring/...）
```

登录并查组件状态：

```bash
T=$(curl -s -X POST http://127.0.0.1:8899/api/v1/auth/login \
      -H 'Content-Type: application/json' \
      -d '{"account":"admin","password":"111111"}' | python -c "import sys,json;print(json.load(sys.stdin)['data']['token'])")
curl -s -H "Authorization: Bearer $T" http://127.0.0.1:8899/api/v1/services/status
curl -s -H "Authorization: Bearer $T" http://127.0.0.1:8899/api/v1/readiness
```

正常输出（每个角色自报，`evidence_source=self`、`quality=valid`，
用 `-Monitor -NodeId <id>` 起时的实测值）：

```
dfc-api        liveness=alive  readiness=ready  instance=api@LAPTOP-VRCP42O5:82272
dfc-scheduler  liveness=alive  readiness=ready  instance=scheduler@LAPTOP-VRCP42O5:83940
dfc-resource   liveness=alive  readiness=ready  instance=resource@LAPTOP-VRCP42O5:73468
dfc-node       liveness=alive  readiness=ready  instance=node@LAPTOP-VRCP42O5:80908
dfc-monitor    liveness=alive  readiness=ready  instance=monitor@LAPTOP-VRCP42O5:78664
```

不带 `-NodeId` / `-Monitor` 时后两行是 `liveness=unknown reason=not_collected`——
那是「确实没起」的如实状态，不是页面坏了（见 §3）。

## 3. dfc-node / dfc-monitor 怎么起（默认不起）

| 角色 | 组件名 | 起法 / 为什么默认不起 |
| --- | --- | --- |
| `api` | dfc-api | 起，监听 8899，同时托管 `web/dist` 静态页面 |
| `sched` | dfc-scheduler | 起，主力：调度 tick（每 5s 一拍，`logs/dfc-scheduler.console.log` 有 `tick` 事件） |
| `resource` | dfc-resource | 起，资源刷新（`resource_ready` / `resource_tick`） |
| `worker` | （NODE 侧执行器） | 起，抢 `role='worker'` 租约跑计划；空闲时打 `worker_idle`。**不由 monitor 监管** |
| `node` | dfc-node | 要 `-NodeId <已登记的 id>`（缺身份直接拒启：`dfc-node 缺少节点身份`），且上传暂存必须可用（缺 `DFC_NODE_UPLOAD_STAGING_DIR` 拒启，脚本用 `-NodeId` 时自动设成 `TEMP/node-upload-staging` + 64 MiB 暂存预算） |
| `monitor` | dfc-monitor | 要 `-Monitor`：起 `--no-supervise --interval 5`，只探测依赖库 + 自报 dfc-monitor，不监管控制；真正会监管 `api/sched/resource/node` 的是不带 `--no-supervise` 的 monitor 进程，两套同时开属双监管（`docs/设计/部署与运维.md` §3.1.2 明确禁止），二选一 |

不带 `-NodeId` / `-Monitor` 时，这两个角色显示 `unknown / not_collected` 是**如实状态**，不是页面坏了：它们确实没在跑。

登记一个节点（`-NodeId` 的 id 从这里来）：

```bash
T=$(curl -s -X POST http://127.0.0.1:8899/api/v1/auth/login -H 'Content-Type: application/json' \
      -d '{"account":"admin","password":"111111"}' | python -c "import sys,json;print(json.load(sys.stdin)['data']['token'])")
curl -s -X POST http://127.0.0.1:8899/api/v1/nodes \
  -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(python -c 'import uuid;print(uuid.uuid4())')" \
  -d '{"name":"本机节点","host":"127.0.0.1","ssh_port":22,"os":"windows","arch":"amd64","install_dir":"C:/dfc-node","username":"xcl","password":"111111"}'
```

`install_dir` 必须落在脚本设的允许根内（`DFC_NODE_INSTALL_ROOTS_WINDOWS`，默认 `["C:\dfc-node"]`），
否则接口报 `node.install_dir_invalid`「当前没有配置管理员允许的安装根目录」。

登记成功后 `/api/v1/nodes` 里能看到该节点，但 `status=pending`、`online_count=0`：
`dfc_node.heartbeat_at` 只由目标机上节点侧 `dfc/services/node/identity.py` 的合格报告推进，
控制面 `dfc-node` 进程一个字段都不续活（`dfc/cli/node_agent.py` 文件头 :1428）。

### 组件状态是谁写的

`dfc-component-status` 表的数据来自各角色进程自报（`dfc/services/system/self_status.py`，每 15s 一跳）：
`dfc/app.py` 里 api 一直有这条线，`scripts/dev/start-all.ps1` 起的 `scheduler`/`resource`/`worker` 由
`dfc/cli/common.py:launch(..., self_report=True)` 接线（先停心跳再写 `exited`，避免被下一拍覆盖）。

另一条取证路径是 `HostSource`（systemd / WinSW / `/proc`）：**Windows 本机没有 WinSW 部署时不成立**，
会退回 `unknown`，原因码 `evidence_unavailable`（`dfc/services/system/components.py:284-308`）。
所以在本机不要靠「探测」判断角色死活，看上表的 `liveness` 或直接看进程/日志。

## 4. 环境变量（脚本已经设好）

| 变量 | 值 | 说明 |
| --- | --- | --- |
| `DFC_ENV` | `dev` | 未设置按 production 处理，DSN 会被强制要求 `sslmode=verify-full` |
| `DFC_DB_DSN` | 见上 | 可用 `-Dsn` 覆盖 |
| `DFC_BUS` | `local` | dev 总线的本地实现（`DFC_BUS_DIR` 默认 `data/bus`） |
| `DFC_SECRET_KEY` | `TEMP/dfc-dev.env` | 只给 api（keyring 门禁要求）；缺失时脚本随机生成并写回该文件。**该文件已 gitignore，不要提交** |
| `DFC_SERVICE_LOG_STATE_DIR` | `logs/control-log-state-<角色>` | 控制面日志采集的游标/代际，按角色隔离，避免互相把 generation 顶掉 |
| `DFC_TEMP_DIR` / `TMP` / `TEMP` / `TMPDIR` | `<项目根>\TEMP` | 临时文件统一落项目目录 |
| `DFC_NODE_INSTALL_ROOTS_WINDOWS` / `_LINUX` | `["C:\dfc-node"]` / `["/opt/dfc"]` | 管理员允许的节点安装根（JSON 数组）；`POST /api/v1/nodes` 的 `install_dir` 必须落在其中，用 `-InstallRootsWindows` / `-InstallRootsLinux` 覆盖 |
| `DFC_NODE_UPLOAD_STAGING_DIR` | `TEMP/node-upload-staging` | 只在带 `-NodeId` 时设。dfc-node 的启动门禁要求「已存在的专用绝对目录」，缺失即拒启，且不接受系统临时目录回落位置 |
| `DFC_NODE_UPLOAD_MAX_STAGING_BYTES` / `DFC_NODE_UPLOAD_MAX_BYTES` | `67108864` / `8388608` | 暂存总预算 / 单文件上限（闭区间见 `dfc/services/node/upload.py:72 UPLOAD_BUDGET_RANGES`） |

其它可用参数：`-Port`（默认 8899）、`-LogLevel`（默认 INFO）、`-Python`（默认 `python`）、`-NoWorker`、`-NodeId`、`-Monitor`、`-InstallRootsWindows`、`-InstallRootsLinux`。

## 5. 临时目录约定

- 代码里临时文件一律经 `dfc/common/tempdir.py`：`temp_root()` / `temp_dir(prefix)` / `temp_file(prefix)`。
  默认根是 `<项目根>/TEMP`，可用 `DFC_TEMP_DIR` 覆盖。
- 应用入口 `dfc.app.main()`、`dfc/cli/common.py:launch()`、`tests/conftest.py` 都会调 `tempdir.configure()`，
  把 `TMP`/`TEMP`/`TMPDIR` 与 `tempfile.tempdir` 一起指到 `TEMP/`。
- `TEMP/` 不进 git；测试临时目录在 `TEMP/pytest/`。
- 目录权限用默认 ACL：本机 `tempfile.mkdtemp()` 建的 0700 目录连创建者都删不掉
  （`PermissionError: [WinError 5] 拒绝访问`），所以不要用它建临时目录。
- 同一个原因会让 pytest 的 `tmp_path` / `--basetemp` 建不出目录：`_pytest/pathlib.py`
  的 `make_numbered_dir(..., mode=0o700)` 硬编码 0700，在受限沙箱令牌下 `os.mkdir` 直接
  `WinError 5`（`TEMP/pytest/pytest-of-black` 就是这么坏的）。这是运行环境限制、不是用例
  失败，换普通权限终端跑 `python -m pytest` 即可；`TEMP/pytest/` 里残留的 0700 目录同理
  删不掉，留着当证据，不要反复重试。

## 6. 常见故障

| 现象 | 原因与处理 |
| --- | --- |
| `OSError: [WinError 10048] 通常每个套接字地址...只允许使用一次` | 8899 已有实例。`netstat -ano \| grep :8899` 找 PID；脚本的 api 分支已能识别并跳过，若仍重复出现说明有人手工起了第二份 |
| `PermissionError: [Errno 13] Permission denied: ...\logs\dfc-api.log` + `--- Logging error ---` | 有东西在往**角色自己的日志文件**上做 shell 重定向，和 `DailySizeRotatingFileHandler` 抢同一个文件。脚本只把控制台输出写 `*.console.log`，不要 `>> logs/dfc-api.log` |
| 启动即退：`目标 schema 摘要与已登记 manifest 不一致，拒绝启动` | 库的 schema 比冻结 manifest 旧。**不要**手改 manifest：用与 `--migrate-only` 一致的代码重建该库，或换一个 schema 一致的库（如演示库 `dfc_view`） |
| `ssl=未设置 需要升级到 verify-full` | 忘了 `DFC_ENV=dev` |
| `WARNING ... 非本角色必需的 secret：DFC_SECRET_KEY` | api 需要主密钥、其它角色不需要；脚本只给 api。这只是告警，不拒启 |
| `WARNING ... log.cursor_expired: 同一日志槽位已由其它实例登记` | 同一角色的旧实例还占着代际（重启瞬间常见）。会重投，不阻断 |
| 脚本报 `Unexpected token '}'` / 中文乱码 | `.ps1` 被存成无 BOM 的 UTF-8，PowerShell 5.1 按 GBK 解析。**必须以 UTF-8 with BOM 保存** |
| `Get-NetTCPConnection` / `Get-CimInstance Win32_Process` 报「拒绝访问」 | 本机普通权限下 CIM 不可用。脚本改用 `netstat -ano` 解析，不要依赖 CIM |

## 7. 演示便利：admin 免改密

`--bootstrap` 创建的引导超管带 `must_change_password=1`，首次登录会被要求改密。
为演示顺畅，本次把 `dfc_user.must_change_password` 置 0（只改这一个标志位，口令仍是
`DFC_BOOTSTRAP_PASSWORD` 注入的 6 位演示口令）。

恢复成「强制改密」：

```sql
UPDATE dfc_user SET must_change_password = 1 WHERE account = 'admin';
```

改密接口（旧口令 → 新口令，改完自动清标志）：

```bash
curl -s -X PUT http://127.0.0.1:8899/api/v1/auth/password \
  -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  -d '{"old_password":"111111","new_password":"<新口令 8-128 位>"}'
```

注意：6 位口令过不了服务层口令策略（`PASSWORD_MIN_LENGTH = 8`），`111111` 只由 bootstrap
与 `TEMP` 下的一次性脚本直写 `password_hash` 产生，不要在业务接口上尝试设置它。
