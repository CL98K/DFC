# 旧地址 404 扫描与 runtime-logs 越权用例（task-139）

日期：2026-12-05；范围：`dfc/web/legacy_addresses.py`（新）、`tests/unit/test_legacy_api_addresses_404.py`（新）、`tests/unit/test_node_ops_runtime_logs_authz.py`（新）。
未改：`docs/design/**`、`docs/impl/文档与实现差异.md`、`dfc/web/routes.py`、`dfc/web/handlers/**`（含 `ext/node_ops.py`）、`web/**`。

## 1. 结论

台账 §3.7 第 39 条「全注册表与实际旧地址 404 未扫、runtime-logs 越权未验」现在有离线可复跑的用例：

- 旧地址清单 6 条，全部带仓库内一行依据（契约行号 / 生产代码注释 / 前端注册表），逐条断言在 `dfc.web.routes.ROUTES`（164 条，其中业务路由 163 条、兜底 `/api/v1/.*` 1 条）里接不住 —— 整条不存在（404）、旧方法未实现（405），或被更宽的不透明 ID 路由吃掉（拿到的是别的资源的 404/400）。
- `runtime-logs` 的拒绝维度补齐 6 档：无会话 401、无 `service_log` 模块 403、`component` 缺失 400、`component` 越出闭集 400、`node_id` 非法 400、正例按 `node:<id>:<component>` 分源读取；每条拒绝都断言**读服务未被调用**，正例钉住分源 id 拼法。
- 节点运维两条端点（`ext/node_ops.py:106-109` 只注册 processes/quota）的越权补齐：`GET processes` 401 / 403（`data.module_id == "node"`）/ 200，`PUT quota` 即使持有 `node` 模块、非 SUPER 仍 403，SUPER 才 200。
- 两文件共 23 个用例，与 `test_contract_routes.py`、`test_handler_implements.py`、`test_routes_perms.py` 一起跑 **55 passed**（见 §7）。

实现侧**没有**为了让用例变绿而改动；发现的 4 处口径偏差记在 §5，其中 1 条建议改的是测试文件本身（不在本卡写范围）。

## 2. 旧地址清单与判旧依据

清单是常量模块 `dfc/web/legacy_addresses.py`（不参与运行时装配），`kind` 区分三种下线形态。

| 方法 | 旧路径（示例） | kind | 判旧依据 | 现在会发生什么 |
| --- | --- | --- | --- | --- |
| GET | `/api/v1/nodes/node-1/logs` | `route_absent` | 契约 :1342 / :2027 整节点文本日志已下线、旧 `/nodes/{id}/logs` 不注册；节点日志只走 `/nodes/{id}/runtime-logs`（`ext/node_ops.py:12-17`、`web/src/api/nodes.js:20` 同口径） | 落到 `ApiNotFoundHandler`，404 `common.route_not_found`（HTTP 层已验，见 §4 末条） |
| POST | `/api/v1/flows/flow-1/publish` | `route_absent` | 契约 :1146 / :2087 发布只接受 `/release`；`:1142` 与 `dfc/web/routes.py:59` 注释同口径：旧 `/publish` 别名不注册 | 404 |
| POST | `/api/v1/flows/flow-1/schedule` | `method_absent` | 契约 :537 计划更新只接受 `PUT`；旧方法不注册也不转发 | 命中 `/flows/([^/]+)/schedule`，`FlowScheduleHandler` 未实现 `POST` → `base.py:207-210` 抛 405 |
| GET | `/api/v1/executions/exe-1/chunks/chunk-1` | `route_absent` | 契约 :555 块内容只由带 `step` 的规范路径按 `chunk_id` 定位；规范形 :550 `/executions/{id}/steps/{step}/chunks/{chunk}`。**旧形状是按 :555 反推的，契约未逐字写出该字符串**（清单 `reason` 已注明） | 404 |
| GET | `/api/v1/search` | `route_absent` | 2026-11-23 用户删除全局搜索，契约 §8 目录已无该行；`tests/unit/test_contract_routes.py` 的 `USER_REMOVED_ROUTES` 记录该删除 | 404 |
| GET | `/api/v1/operators/categories` | `shadowed_by_opaque_route` | 契约 :520「不设全局算子分类接口，列表/维护走 `/workspaces/{wid}/categories`」；2026-12-01 删除后无专用路由 | 撞上 `/api/v1/operators/([^/]+)`，被当成算子 `categories`，拿到算子不存在的 404/400 —— 仍取不到分类列表（细节见 §5.4） |

三种 `kind` 对应的断言：

- `route_absent`：排除兜底后**零匹配**（→ `ApiNotFoundHandler`）；
- `method_absent`：必须命中规范模式，且 `implements(handler, 旧方法)` 为假（→ 405）；
- `shadowed_by_opaque_route`：必须被命中，但命中它的模式里**没有一条含旧地址的字面尾段**（即没有专用路由回来）。

`test_legacy_templates_are_not_registered` 只对非 `method_absent` 条目生效：那条地址的规范路径本来就在路由表里，模板出现是正确状态。

## 3. 两个必须认清的前提

**3.1 只有 `/api/v1` 之内才是 404。** `dfc/app.py:155` 的 `make_app` 把 `ROUTES` + `(r"/assets/(.*)", AssetHandler)` + `(r"/(.*)", FrontendHandler)` 装进同一个 `Application`，`FrontendHandler` 在缺 `web/dist` 时回 200 `text/html` 提示。所以 `/api/node/runtime-logs`、`/nodes/node-x/logs` 这类**前缀外**形状永远不是 404，写 404 断言只会得到假证据（`tests/integration/test_route_catalog.py` 已钉过 SPA 兜底这一条）。清单因此只收 `/api/v1` 之内的地址。

**3.2 「没有专用路由」不等于「路由表里没有东西接它」。** `/api/v1/operators/categories` 在路由表里零专有模式，但 `/api/v1/operators/([^/]+)` 会把 `categories` 当成算子 id 接住。这类地址必须按 `shadowed_by_opaque_route` 断言，否则要么写出「匹配为空」的错断言，要么写出「旧地址仍被接住」的假失败。

## 4. runtime-logs 与节点运维越权覆盖

同一份用例起真实 Tornado 服务（`bind_sockets(0, "127.0.0.1")` + 裸 `asyncio.open_connection`），走真实 `ApiHandler.prepare()` 授权链；DB 交互全部替身：`sessions.resolve` 返回用户字典、`perm.gate()` 返回固定模块集合的假闸门（`revision=7`、`async ensure_fresh` 恒 False）、`service_log.read_page` / `node.list_processes` / `node.set_quota` / `audit.record_for` 返回常量并记录调用。

| 场景 | 期望 | 关键断言 |
| --- | --- | --- |
| `GET /nodes/node-1/runtime-logs` 无 `Authorization` | 401 | `err == "auth.required"`；`read_page` 零调用 |
| 同上，`viewer-token`（角色无 `service_log`） | 403 | `err == "auth.forbidden"`；`data.module_id == "service_log"`；`read_page` 零调用 |
| 同上，`admin-token` + `component=dfc-worker` | 200 | `code == 0`；`data.source.id == "node:node-1:dfc-worker"`；读取的 source 恰好是这个 |
| 同上，`component=dfc-report` | 200 | source 为 `node:node-1:dfc-report`（两个分源是两条独立来源） |
| 缺 `component` | 400 | `err == "common.bad_param"`；`read_page` 零调用 |
| `component=dfc-monitor` | 400 | 同上（闭集只有 `dfc-worker`/`dfc-report`） |
| `node_id = -bad` | 400 | `err == "common.bad_param"`；`read_page` 零调用 |
| `GET /nodes/node-1/processes` 无会话 | 401 | `err == "auth.required"`；`list_processes` 零调用 |
| 同上，无 `node` 模块 | 403 | `data.module_id == "node"`；`list_processes` 零调用 |
| 同上，有 `node` 模块 | 200 | `list_processes` 收到 `node-1` |
| `PUT /nodes/node-1/quota` 持有 `node` 的非 SUPER | 403 | 服务层 `perm.assert_can(..., "node.operate", "maintenance")` 拦下；`set_quota` 零调用 |
| 同上，`super-token` | 200 | `set_quota` 收到 `("node-1", 4, 1)` |
| `GET /api/v1/nodes/node-1/logs`（旧地址 HTTP 层复验） | 404 | `err == "common.route_not_found"`；`read_page` 零调用 |

最后一条是「路由表证据」在 HTTP 层的抽样复验：清单里其余 5 条仍是路由表级证据（§6 已列为未覆盖项）。

## 5. 发现的偏差（未改代码）

**5.1 `USER_REMOVED_ROUTES` 把仍在契约里的路由记成已删除。** `tests/unit/test_contract_routes.py:39-44` 写 `("PUT", "/operators/{op}/category")` 已于 2026-12-01 删除（注释称 PUT 与 `GET /operators/categories` 一并删除），但契约 :518（§8 路由表行）、:711（§9.3.1）、:978（`PUT /api/v1/operators/{op}/category` — 设置资产业务分类）都保留该端点，实现里也有 `OperatorCategoryHandler`（`dfc/web/handlers/operator.py:173`，`ROUTES` 在 `:241`）。契约 :520 只说「不设**全局**算子分类接口」，与保留「按算子设置同空间业务分类」的 PUT 并不冲突。建议：删掉 `USER_REMOVED_ROUTES` 里这一行，让契约测试重新校验它。**该文件不在本卡写范围，我没有改。** 因此清单里也不收这条地址（它不是旧地址）。

**5.2 任务卡里的 `/api/node/...` 形状在仓库里没有出处。** 全仓库检索 `/api/` 后接 `v1` 的形式之外，只有前端 `@/api/...` 模块导入；没有 `/api/node/logs`、`/api/node/runtime-logs` 这样的历史路径（`web/src/api/nodes.js:12-21` 记录的是 `/nodes/{id}/processes`、`/nodes/{id}/quota`，并注明旧 `/nodes/{id}/logs` 已按契约下线）。加上 §3.1 的 SPA 兜底事实，这类形状既不进清单也不写 404 断言。

**5.3 任务卡把分源参数写成 `source`，实现与契约都用 `component`。** `ext/service_log.py` 的 `NodeRuntimeLogsHandler.get` 读的是 `component`，闭集 `service_log.NODE_COMPONENTS = ("dfc-worker", "dfc-report")`（`dfc/services/system/service_log.py:91`），契约 :2037 的行文也是「`component` 必需」。用例按 `component` 写；没有为迁就卡片去造假参数。

**5.4 旧分类列表拿到的是「算子不存在」而不是 `route_not_found`。** `GET /api/v1/operators/categories` 现在被 `/api/v1/operators/([^/]+)` 吃住，`OperatorHandler` 会把 `categories` 当算子 id，最终错误码是算子相关（`operator.*`）的 404/400，而不是 `common.route_not_found`。旧调用确实取不到数据，但对客户端来说「400/404 但 err 不是路由兜底」和「404 路由兜底」的处理分支通常不同。若要求旧地址统一回 `common.route_not_found`，需要把 `/operators/([^/]+)` 改成显式排除 `categories`（或在前面加一条常量 404 路由）—— 这属于路由表变更，不在本卡范围，只记录。

**5.5 `node_ops.py` 仍只注册 processes/quota（现状即正确）。** 该文件 106-109 行只注册两条路径，旧 `/nodes/{id}/logs` 既没有 handler 也没有历史上那条只核 `service_log` 的独立闸门（模块 docstring 已说明）。本卡按约束没有修改该文件；越权行为由 §4 的用例从外部覆盖。

## 6. 未覆盖项

- **真实采集链路**：`runtime-logs` 的分源数据依赖采集器实际在跑（`read_page` 在用例里是替身）。真实采集、代际切换、`collection_state=="unavailable"` 的 503 语义只有集成测试 `tests/integration/test_service_log_api.py` 覆盖，本卡按约束没跑集成。
- **旧地址的 HTTP 层只验了 1 条**（`/nodes/{id}/logs` → 404 `common.route_not_found`）。其余 5 条是路由表级证据（`re.compile(pattern + "$")` 逐条比对），没有为每条都起服务发请求。
- **同模块但不在本卡越权点的端点**：`GET /service-logs/sources`、`GET /service-logs/sources/{id}/entries`、`POST /nodes/{id}/runtime-log-batches`（后者 `perm_free=True`、走节点令牌，认证链完全不同）未写用例。
- **`cursor` 相关分支**（`log.cursor_expired`、游标与来源/筛选不匹配的 400）未覆盖：需要构造带签名的游标载荷，属分页语义而非越权。
- **前端调用方审计**：只按 `web/src/api/*.js` 确认了节点日志已改用 `/nodes/{id}/runtime-logs`，没有全量扫 `web/src` 里是否仍有旧地址字符串（`tests/unit/test_contract_routes.py` 只覆盖契约行与路由表的映射）。
- **多进程/真实 PG**：用例不连 PG、不读 `web/dist`，因此也没有验证权限缓存跨进程刷新（`perm.gate().ensure_fresh`）的真实效果。

## 7. 验证（本地 python，无 venv）

```bash
cd C:/Users/black/Desktop/WorkerSpace/DFC
PYTHONIOENCODING=utf-8 python -c "import ast,pathlib; [ast.parse(pathlib.Path(p).read_text(encoding='utf-8')) for p in ('dfc/web/legacy_addresses.py','tests/unit/test_legacy_api_addresses_404.py','tests/unit/test_node_ops_runtime_logs_authz.py')]; print('ast ok')"
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_legacy_api_addresses_404.py tests/unit/test_node_ops_runtime_logs_authz.py -q
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_legacy_api_addresses_404.py tests/unit/test_node_ops_runtime_logs_authz.py \
  tests/unit/test_contract_routes.py tests/unit/test_handler_implements.py tests/unit/test_routes_perms.py -q
```

实测：`ast ok`；前一条 23 passed；后一条 55 passed。没有跑全量集成、没有执行任何 git 操作。

两条负例对照（证明用例不是空转，均在当时临时进行、未落盘）：

- 把 `/api/v1/nodes/([^/]+)/logs` 塞回业务路由再跑清单用例 → 立即失败并打印「仍被这些模式接住」；
- 用 `perm.can_platform`/`perm.assert_can` 恒放行的插件跑 authz 用例 → `test_runtime_logs_forbidden_without_service_log_module`、`test_processes_forbidden_without_node_module`、`test_quota_put_is_super_locked_even_with_node_module` 三条一起变红（`assert 200 == 403`）。

