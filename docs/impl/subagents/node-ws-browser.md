# §3.7 第 40 条：两 WS 实例乱序 / 快照过期 / 撤权缓存（task-150）

日期：2026-12-05；范围：`web/tests/e2e/`（新建 5 个文件）。未改：`web/src/**`、`dfc/**`、
`docs/impl/文档与实现差异.md`、`web/package.json`。未执行 `npm install`、未执行任何 git 操作。

## 1. 结论

台账 §3.7 第 40 条的**离线可执行部分**已落地：一个零依赖脚本 + 一套规则单测 + 一份协议桩自测。

- `run_node_ws_order.mjs` 覆盖四个验收点：①两 WS 实例冻结同一快照、乱序/重复投递下 seq 严格
  单调且终态为最新；②60s 快照过期后 HTTP 与 WS 都拒绝旧 `snapshot_id`，UI 侧不得把它当 ready；
  ③撤权 403 后重新请求并清空缓存页；④失败输出带环境变量与 `--scenario` 的可复现命令。
- 离线验证：`node --check` 4 个文件全过；`node --test web/tests/e2e/client-rules.test.mjs web/tests/e2e/harness.test.mjs` **13 passed / 0 failed**
  （9 个规则单测 + 4 个场景桩测试）。
- **没有连接真实 DFC 服务**，因此**没有**真实端到端证据。`127.0.0.1:8899/healthz` 实测
  `ECONNREFUSED`；本机无凭据。未设置 `DFC_E2E_BASE_URL` 与设置后不可达两种情况均实测
  **打印 SKIP 且 exit 0**（§4），不是伪通过。
- **没有跑真实浏览器**：`web/node_modules` 内无 playwright/puppeteer/jsdom，且本卡禁止安装新依赖。
  所以「badge 在 DOM 里真的变灰/消失」仍属**未验证**；脚本验证的是协议 + 前端判定规则。
- 任务文本里的 `11449` 是 DSH Web GUI，不是 DFC 服务；按 lead 指示未连接，脚本对该端口直接
  exit 2 拒绝。DFC 默认端口取自 `dfc/config.py:101` 的 `PORT = _env_int("DFC_PORT", 8899)`。

## 2. 文件与职责

| 文件 | 行数 | 职责 |
| --- | --- | --- |
| `web/tests/e2e/run_node_ws_order.mjs` | 687 | 端到端脚本：登录、HTTP 整页、两路 WS、三场景、SKIP/退出码/复现命令 |
| `web/tests/e2e/client-rules.mjs` | 123 | 规则镜像：`deliverEvent`、`adoptPage`、`resetPage`、`nodePageRevoked`、`nodePageSnapshotStale`、`classifySubscribeFrame`、`applyNodePageResult` |
| `web/tests/e2e/client-rules.test.mjs` | 130 | 9 个单测，锁住上述规则与后端错误口径 |
| `web/tests/e2e/harness.test.mjs` | 234 | 4 个场景桩测试：用内存 HTTP/WS 桩驱动三个 scenario 函数 |
| `web/tests/e2e/README.md` | — | 跑法、退出码、边界（SKIP 语义、11449 拒绝、partial 规则） |

规则镜像不是 `export` 源码：`web/src/realtime/client.js` 依赖 `@/api/client` 别名与浏览器
`location`，`web/src/api/nodes.js` 依赖请求层，Node 无法直接 import。镜像文件头已注明它是
「规则副本，不是 UI 本身」，报告不据此声称浏览器已验证。

## 3. 四个验收点怎么落

### ① 两 WS 实例 / 乱序 seq 不回退

`scenarioOrdering` 的步骤：

1. `GET /api/v1/nodes?page=1&size=200` 取整页，要求非空 `snapshot_id`；
2. 开两条独立 WS，`auth` 后都用该 `snapshot_id` 订阅 `nodes`；
3. 断言两实例都拿到 `replay=snapshot`，且 `payload.snapshot_id` 与 HTTP 整页一致（证明两实例
   冻的是同一页身份，而不是各自取页）；
4. 并行观察 `DFC_E2E_EVENT_WAIT_MS`（默认 4000ms）内的 `event` 帧，合并两实例、按 `seq`
   去重；同一 `seq` 在两实例上的 `payload` 必须 `deepEqual`；
5. 构造乱序投递脚本：`1,2,3 → 1,2,3,2` 再重复一次最新帧，喂给 `deliverEvent`；
6. 断言已应用 `seq` 严格递增、应用条数等于去重后条数、终态 `payload` 等于最新帧，且
   `revision` 不回退。

窗口内真实增量不足 2 条时，用快照行合成 3 条 `node.updated`，并把 `evidence` 标成
`synthetic`、在 checks 里写明「不证明服务端推送顺序」——不拿合成帧冒充实测。

### ② 60s 快照过期不得当 ready

`scenarioExpiry`：取页拿到 `oldId` → 默认等 `DFC_E2E_SNAPSHOT_WAIT_MS=61000`（服务端
`NODES_PAGE_TTL_SECONDS=60`，固定到期不滑动）→ 然后：

- HTTP 带 `oldId` 重取：要求 `nodePageSnapshotStale` 为真（400 或 `node.snapshot_not_found`）；
- WS 带 `oldId` 订阅：要求 `error` 帧且 `code=common.bad_param`，并额外断言**没有任何**
  带该请求 id 的 `subscribed` 帧（否则 UI 会把过期 badge 当 ready）；
- 同一连接去掉 `snapshot_id` 重新订阅：要求拿到 `snapshot` 且新 id ≠ `oldId`；
- 页身份守卫：拿 `oldId` 的整页喂 `adoptPage`，必须因 `foreign_snapshot` 被拒，不覆盖当前行。

等待时间 < 60000ms 时输出 `evidence=partial` 并写明「未真正覆盖 TTL」，不会算成全绿。

### ③ 撤权 403 后不返回缓存页

`scenarioRevoke` 需要 `DFC_E2E_REVOKED_TOKEN`（会话仍有效、已失去 `node.read`）：

- 管理员先取一页非空数据，构造成「本地缓存」state；
- 用撤权 token 重取：要求 **403**（若返回 401 则直接报错，说明 token 只是未登录/过期，不能
  冒充撤权证据）；断言 `nodePageRevoked` 为真、请求确实发生（`fetches=1`）、此后
  `rows=[]` 且 `snapshotId=''`；
- WS：撤权 token 订阅必须得 `error`（`ws.forbidden`/`auth.forbidden`），且无 `subscribed` 帧；
  认证阶段就被拒也算通过，并记录拒绝阶段。

未提供 `DFC_E2E_REVOKED_TOKEN` 时该场景标 `skipped`，汇总里提示 partial，不算全绿。

### ④ 失败可复现

任一场景失败时输出：

```
✘ FAIL [expiry] ...
REPRO: DFC_E2E_BASE_URL=http://127.0.0.1:8899 DFC_E2E_USER=<账号> DFC_E2E_PASSWORD=<密码> DFC_E2E_SNAPSHOT_WAIT_MS=61000 node web/tests/e2e/run_node_ws_order.mjs --scenario=expiry
```

`all` 模式下单场景失败会继续跑其余场景，最后一次看全。

## 4. 实测记录（本机，2026-12-05）

### 4.1 语法与单测

```
$ cd web/tests/e2e && node --check client-rules.mjs && node --check client-rules.test.mjs \
    && node --check run_node_ws_order.mjs && node --check harness.test.mjs
（全部 exit 0）

$ node --test web/tests/e2e/client-rules.test.mjs web/tests/e2e/harness.test.mjs
✔ seq 去重：乱序到达只按最大已处理 seq 前进，不回退
✔ seq 相等（重连重放同一帧）只应用一次
✔ log 事件 seq 为 null：不推进状态、不被当成回退
✔ topic.revoked：清掉该 topic 序号并提示，恢复的旧 seq 不再被信任
✔ applyNodePageResult：撤权→清空页与 snapshot_id，不保留缓存
✔ applyNodePageResult：页身份不一致的整页不接管
✔ adoptPage：首次整页接管并记录身份，resetPage 清空
✔ nodePageRevoked / nodePageSnapshotStale 与后端错误口径一致
✔ classifySubscribeFrame：过期快照只能落到 error，绝不当 ready 快照
✔ ordering：两个实例订阅同一快照，乱序回放 seq 单调且终态为最新
✔ ordering：服务端没有增量时降级为合成帧并明确标注
✔ expiry：HTTP 与 WS 都拒绝旧 snapshot_id，重新订阅拿新快照
✔ revoke：403 后清空页与 snapshot_id，WS 订阅被拒
ℹ tests 13 / pass 13 / fail 0
```

### 4.2 SKIP 与配置校验（真实进程，逐条跑过）

| 命令 | 实际输出 | exit |
| --- | --- | --- |
| `node run_node_ws_order.mjs`（无 env） | `SKIP 未连接真实 DFC 服务：未设置 DFC_E2E_BASE_URL` + 「这是跳过，不是通过」 | 0 |
| `DFC_E2E_BASE_URL=http://127.0.0.1:8899 node ...` | `SKIP ... healthz 不可达（fetch failed（ECONNREFUSED））` | 0 |
| `DFC_E2E_BASE_URL=http://127.0.0.1:11449 node ...` | `拒绝连接 ... 11449 是 DSH Web GUI，不是 DFC 服务` | 2 |
| `node ... --scenario=bogus` | `未知场景：bogus` | 2 |
| `DFC_E2E_BASE_URL=ftp://x node ...` | `DFC_E2E_BASE_URL 必须是 http(s)` | 2 |

8899 无监听是事前用 `curl` 确认的（返回 000），脚本未尝试拉起服务、未扫描其它端口。

### 4.3 协议桩自测（`harness.test.mjs`）能证明什么、不能证明什么

桩在内存里实现了 `auth/ready`、`subscribe/subscribed|error`、`event`、`/api/v1/nodes` 的
200/400/403，用来执行三个 scenario 函数本体。它证明：场景流程能跑通、断言能触发、输出字段
（`evidence`/`checks`）符合预期。它**不**证明真实 DFC 的字段名、错误码、TTL 行为；这些仍按
源码阅读假设，见 §5。

## 5. 未验证与风险

| 项 | 状态 | 说明 |
| --- | --- | --- |
| 真实服务上的三场景 | **未验证** | 8899 无服务、无凭据；脚本只到 SKIP 分支 |
| 60s TTL 真实到期 | **未验证** | 无服务可等；真跑时默认等 61s 覆盖 |
| 浏览器 DOM/视觉（badge 变灰、列表清空） | **未验证** | 无 playwright/puppeteer，禁止装依赖；Node 脚本不渲染 Vue |
| WS 错误码口径 | 读源码假设 | `common.bad_param`（`dfc/services/realtime/snapshot.py:254`）、`ws.forbidden`（`protocol.py`） |
| 事件帧 `revision` 单调 | 读源码（`protocol.node_delta_frame` 顶层字段，payload 内为节点 DTO） | 前端按 seq 去重；revision 断言是附加检查，字段缺失时跳过 |
| 撤权 token 的人工准备 | 未提供 | 需在真实环境造「仍登录但无 node.read」的 token |
| 观察窗口默认 4s | 参数 | 无增量时降级 synthetic 并标注，不算实测 |

## 6. 复现命令

```bash
# 离线
node --test web/tests/e2e/client-rules.test.mjs web/tests/e2e/harness.test.mjs

# 真服务（需要先起 DFC Web，并提供凭据；撤权场景再加 DFC_E2E_REVOKED_TOKEN）
DFC_E2E_BASE_URL=http://127.0.0.1:8899 \
DFC_E2E_USER=<账号> DFC_E2E_PASSWORD=<密码> \
node web/tests/e2e/run_node_ws_order.mjs --scenario=all
```

## 7. 未执行项

- 未连接真实 DFC 服务（无服务、无凭据），未跑真实浏览器 —— 原因见 §1、§5。
- 未 `npm install`、未 git、未改 `web/src/**`、`dfc/**`、差异台账。
- 无回滚需求：只新增 `web/tests/e2e/**` 与本报告。
