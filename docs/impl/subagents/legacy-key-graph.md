# 旧键历史图（legacy-key graph）的拒绝行为核验

代码根：`C:\Users\black\Desktop\WorkerSpace\DFC`（下文路径均相对仓库根）

关联：
- 差异台账 `/docs/impl/文档与实现差异.md:144-146`（§3.6 第 34 条：「生产库旧键历史图是否被拒未核，部署证据未验证」）
- 该条证据来源 `/docs/impl/subagents/triage-nodes.md:42`（「旧键拒绝只有单测覆盖，没有历史库运行证据」）
- 契约口径 `/docs/design/接口契约.md:917`（资源旧键）与 `:915`（算子平铺键）

## 1. 结论（先看这一段）

| 路径 | 旧键资源图（`resource_kind`/`resource_version`/`datasource_id`/`datasource_table`） | 旧键算子图（平铺 `op`/`op_version`） | 依据 |
| --- | --- | --- | --- |
| 保存 / 合并草稿（`save_draft`） | 拒（400 `common.bad_param`） | 拒（400 `common.bad_param`） | `dfc/services/model/model.py:961` → `:1057` → `:2772` |
| 发布预检 `POST /models/{id}/validate` | 拒（200 + `checks[画布结构].ok=false`，`code=model.not_publishable`） | 拒（200 + 同一检查项 false） | `dfc/services/publication/gate.py:1553` → `dfc/services/model/model.py:2764` |
| **发布受理 `POST /models/{id}/publish`** | **放行（200，写 `dfc_build_intent`，版本进入 `building`）** ← **真实缺口** | 拒（400 `common.bad_param`） | `dfc/services/model/publish.py:260`、`:97`、`:174` |

一句话：**旧键图的拒绝只做在「保存」和「预检」上；发布受理本身不跑图语义校验**，所以一条直接落库的旧键资源图能被发布受理并进入构建，违反契约 `:917`「……均在当前图读取、保存、构建、试算及**发布**时按 `400 common.bad_param` 定位 node/field 拒绝」。

实测证据（`--runxfail` 强制把已知缺口跑成失败，看真实响应）：

```
E       AssertionError: {"code": 0, "message": "ok", "data": {"version": "v1",
  "build_status": "building", "build_id": "bld80675803adc3", "message": "已受理构建",
  "operation_id": "pub_6e1f0b2ff67e",
  "operation_url": "/api/v1/publication-operations/pub_6e1f0b2ff67e"}}
E       assert 200 == 400
tests\integration\test_legacy_key_graph.py:334: AssertionError
```

即：旧键资源图发布**受理成功**（HTTP 200、`version=v1`、`build_status=building`、返回 `operation_id`），与契约要求的 400 相反。

## 2. era → key → 消费方 图

`era` 在仓库里**没有**现成定义（见 §6 未发现项），所以下图按「键形状代际」表达：每一代 = 一种曾经合法、现已不再读取的 spec 键形状，和它由哪个版本的客户端/接口产生。图中带 ★ 的消费方是本次核验实际跑到的。

```mermaid
graph LR
  subgraph ERA["代际（键形状域）"]
    E3["E3 算子平铺键<br/>spec.op / spec.op_version"]
    E1["E1 数据源表直读<br/>spec.datasource_id / datasource_table"]
    E2["E2 资源旧版本键<br/>spec.resource_kind / resource_version"]
    E0["E0 当前键域<br/>resource_id/resource_version_id/sha256/alias<br/>+ operator_ref{op,version}"]
  end

  E3 -->|"flat_operator_problem"| C1["★ 保存/合并<br/>model.py:1057 → :2772"]
  E3 -->|"flat_operator_problem"| C2["★ 发布预检<br/>gate.py:1553 → model.py:2764"]
  E3 -->|"flat_operator_problem"| C3["★ 发布受理<br/>publish.py:174（拒 400）"]
  E3 -->|"flat_operator_problem"| C4["单节点试算<br/>model.py:3194"]

  E1 -->|"_resource_spec_problems"| C1
  E1 -->|"_resource_spec_problems"| C2

  E2 -->|"_resource_spec_problems"| C1
  E2 -->|"_resource_spec_problems"| C2

  E1 -.->|"未被读取（缺口）"| C3
  E2 -.->|"未被读取（缺口）"| C3

  E0 --> C5["★ 发布受理对照<br/>publish.py:156 _frozen_candidates（200）"]
  C3 --> D1["dfc_build_intent / dfc_model_version(building)"]
  C3 --> D2["graph_digest<br/>原样带 spec，不校验旧键（graph_digest.py:115）"]
  D2 --> D3["dfc/build/compiler.py<br/>不读 resource_kind/resource_version（grep 零命中）"]
```

消费方逐个落点（行号已核对）：

| 消费方 | 位置 | 读哪些键 | 旧键命中后的行为 |
| --- | --- | --- | --- |
| 保存 / 合并 | `dfc/services/model/model.py:961 save_draft` → `:978 _save_draft_tx` → `:1057` → `:2772 _raise_graph_semantics` → `:2380 _graph_semantics_problems` | 全部 spec 键（`SPEC_KEYS_BY_TYPE` `:191`；`SPEC_KEYS_CHECKED_ELSEWHERE` `:228` 交给专用校验器） | 400 `common.bad_param`，message 为「节点「X」的旧键 … 已不再支持…」 |
| 资源节点专用校验 | `dfc/services/model/model.py:2207 _resource_spec_problems`（`datasource_id/table` → `:2224`；`resource_version` → `:2229`；`resource_kind` → `:2234`） | `RESOURCE_REFERENCE_KEYS`（`model.py:180`） | 逐项给出中文原因，由上层拼进 400 / 检查项 detail |
| 算子平铺键 | `dfc/services/model/model.py:1870 flat_operator_problem` | `spec.op` / `spec.op_version` | 同上；发布路径在 `publish.py:174` 直接 `bad_param("nodes", …)` |
| 发布预检 | `dfc/services/publication/gate.py:1553 validate_model` → `:1588 model_service.graph_semantics_problem`（`model.py:2764`） | 同保存路径（`for_save=False`） | HTTP 200，`checks[0].ok=false`、`code=model.not_publishable`，`detail` 带定位文案 |
| 发布受理 | `dfc/services/model/publish.py:260 request_publish` → `:97 _canvas_problem`（只判形状）+ `:156 _frozen_candidates`（只判算子平铺键 + `operator_ref`） | **资源节点 spec 完全不读** | 资源旧键被放行（缺口）；算子平铺键 400 |
| 构建编译 | `dfc/build/compiler.py` | 不读 `resource_kind`/`resource_version`（`grep -n "resource" dfc/build/compiler.py` 只有类型闭集与注释） | 不会在后继环节兜住放行的旧键图 |
| 前端写入 | `web/src/views/prod/ModelDetail.vue:2541`（`resource: ['resource_id','resource_version_id','sha256','alias']`）、`:577`、`:625` | 只发当前四键 | 旧键只可能来自历史行，不由当前前端产生 |

## 3. 新增测试（真实跑绿）

文件：`tests/integration/test_legacy_key_graph.py`（6 个用例；节点/连边**用 SQL 直接落库**，绕过保存门禁，才模拟得出「生产库历史图」形态）

| 用例 | 断言 |
| --- | --- |
| `test_validate_rejects_legacy_resource_version_key` | 预检 `ok=false`，`画布结构.detail` 含「旧键 resource_version 已不再支持」 |
| `test_validate_rejects_legacy_datasource_key` | 预检 `ok=false`，detail 含「不能直接用数据源表当来源」 |
| `test_validate_rejects_flat_operator_key` | 预检 `ok=false`，detail 含「旧键 op 已不再支持」 |
| `test_publish_rejects_flat_operator_key` | 400 `common.bad_param`，且 `dfc_build_intent` 零行 |
| `test_publish_rejects_legacy_resource_key` | **`xfail(strict=True)`**：契约要求 400，实现给 200（缺口显式化，不伪装成绿） |
| `test_publish_accepts_current_key_graph` | 对照：当前四键资源图 200、`build_status=building`、恰好 1 行 `dfc_build_intent` |

运行（临时库 `dfc_test_t147`，未触碰生产库）：

```
$ PYTHONIOENCODING=utf-8 DFC_PGPW=111111 DFC_TEST_DB=dfc_test_t147 \
    python -m pytest tests/integration/test_legacy_key_graph.py -q -rx
....x.                                                                   [100%]
XFAIL tests/integration/test_legacy_key_graph.py::test_publish_rejects_legacy_resource_key
  - 已知缺口（差异台账 §3.6 第 34 条）：publish.request_publish 只做 _canvas_problem +
    _frozen_candidates，未跑 _resource_spec_problems/graph_semantics_problem，
    旧键资源图会被受理并留下构建意图，违反契约 :917 的「发布时拒绝」
```

（`x` 是严格 xfail：若实现改成按契约拒绝，它会 XPASS 并变红，提示把 `xfail` 标记删掉。）

## 4. 最小修复建议（本卡未改生产代码）

在 `dfc/services/model/publish.py:260 request_publish` 里，`_canvas_problem` 通过后、`_frozen_candidates` 之前补一次图语义校验：

```python
# 现状（publish.py:320-324）
problem = _canvas_problem(nodes, edges)
if problem is not None:
    raise ApiError("model.not_publishable", f"画布校验不通过：{problem}")
frozen = await _frozen_candidates(one, nodes)

# 建议：把 graph_semantics_problem 加进 publish.py:31 的 import 列表（bad_param 已在 :27 导入），
# 受理处复用预检同一份口径；放在 frozen 冻结之前，失败即整体回滚、不写 dfc_build_intent。
problem = problem or await graph_semantics_problem(conn, nodes, edges)
if problem is not None:
    raise bad_param("nodes", problem)   # 契约 :917 要求 400 common.bad_param + 定位 node/field
```

理由：预检 `gate.py:1588` 已经调 `graph_semantics_problem`，受理不调等于「预检说是坏的、受理照样接」，两条路径口径不一致；修复后旧键资源图在受理处即 400，不会写 `dfc_build_intent`。注意 `for_save` 语义差异：受理不应要求「算子已配置」（`_operator_ref_problems(require_configured=False)` 是 `graph_semantics_problem` 的默认），与预检一致。

## 5. 未覆盖项 / 风险

1. **生产库实测未做**：差异台账「最小实现」写的是「对生产库跑一次旧键诊断查询，断言历史图零命中，输出落证据文件」。本卡按任务约束只用临时库 `dfc_test_t147` 造图；生产库需要运维连接串与授权，未执行 → 台条第 34 条的「部署证据」仍未闭合。
2. **构建期是否会暴露旧键**：`dfc/build/compiler.py` 不读旧键（grep 零命中），所以受理放行后不会在编译期被兜住；被受理的旧键图后续在运行期如何解释资源节点，本卡未验（超出写域与任务范围）。
3. **恢复/克隆路径未验**：`/models/{id}/history/{version}/restore`、版本 restore 走 `save_draft` 口径（`model.py:961`），按代码会拒，但本卡没有为它们写用例。
4. **flow 侧同形态风险未验**：本卡只覆盖模型画布（契约 `:915/:917` 讲的是模型节点 spec）；流程画布是否有等价的旧键键域未查。
5. **前端对旧键的容错未验**：`ModelDetail.vue` 只发当前四键，但历史图渲染（只读）是否会把 `resource_version` 当别名显示，未验。

## 6. 未发现项（不编造）

父任务提到的「旧客户端 era 字段」在仓库内**没有依据**，逐项核过：

| 查证 | 命令 / 位置 | 结果 |
| --- | --- | --- |
| era / legacy_key 命名 | `grep -rn "client_era\|era_key\|legacy_key" dfc/ web/src/ docs/design/接口契约.md` | 零命中 |
| 版本域模块 | `ls dfc/versioning` | 不存在该目录 |
| 契约/API 版本头 | `grep -rn "版本域\|契约版本\|contract_version\|api_version\|X-DFC" dfc/ web/src/` | 仅 `dfc/runtime/connectors/kafka.py:137 api_version_auto_timeout_ms`（Kafka 客户端参数，无关） |
| 前端写入的键 | `web/src/views/prod/ModelDetail.vue:2541` | 只有当前四键，没有 era/version 头 |

因此：**「旧客户端 era 字段」这一约定在仓库内不存在**，上图的「代际」是按契约与 `model.py` 常量推得的键形状代际，不是客户端协议里的 era 字段；若线上确有 era 字段，其定义在仓库外（需产品/运维提供），本卡不臆测其名称与取值。
