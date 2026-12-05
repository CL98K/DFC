# web/tests/e2e — WS 乱序 / 快照过期 / 撤权缓存

对应 `docs/impl/文档与实现差异.md` §3.7 第 40 条。零新依赖：只用 Node 24 内置的
`fetch`、`WebSocket`、`node:test`。

| 文件 | 作用 |
| --- | --- |
| `run_node_ws_order.mjs` | 端到端脚本：连真实 DFC 服务，跑 ①乱序 ②快照过期 ③撤权 三个场景 |
| `client-rules.mjs` | 前端判定规则的 Node 镜像（seq 去重 / 页身份守卫 / 撤权清页 / 过期识别） |
| `client-rules.test.mjs` | 上者的单元测试，9 例 |
| `harness.test.mjs` | 用内存协议桩执行三个场景函数，4 例；**桩不是 DFC 服务** |

## 跑法

```bash
# 1) 纯离线单测（无服务也能跑）
node --test web/tests/e2e/client-rules.test.mjs web/tests/e2e/harness.test.mjs

# 2) 连真实服务（DFC 默认端口 8899，见 dfc/config.py 的 PORT）
DFC_E2E_BASE_URL=http://127.0.0.1:8899 \
DFC_E2E_USER=<账号> DFC_E2E_PASSWORD=<密码> \
node web/tests/e2e/run_node_ws_order.mjs --scenario=all
```

退出码：`0` 通过或 SKIP；`1` 断言失败（会打印可复现命令）；`2` 参数/配置错误。

## 必须知道的边界

- **未设置 `DFC_E2E_BASE_URL` → 打印 SKIP 并 exit 0**，脚本不猜端口、不自行拉起服务。
- 端口 `11449` 是 DSH Web GUI，不是 DFC；脚本直接拒绝（exit 2）。
- 脚本用 Node 直连 API，**不渲染 Vue 页面**。它证明协议与判定规则，不证明浏览器里
  badge 的最终视觉；真浏览器验证未执行（见 `docs/impl/subagents/node-ws-browser.md`）。
- 过期场景默认等 61s（服务端 TTL 固定 60s）。`DFC_E2E_SNAPSHOT_WAIT_MS` 小于 60000
  时，结果会标 `partial`，不会把「没等到过期」算成通过。
- 撤权场景需要 `DFC_E2E_REVOKED_TOKEN`（会话仍有效但已失去 `node.read`）；没给就跳过，
  并在汇总里标 `partial`，不算全绿。
- 乱序场景优先用观察窗口内的真实 `node.updated`；窗口内不足 2 条时降级为合成帧，
  输出会写明 `synthetic`，不冒充服务端推送。
