# task-126 整图恢复校验摘要报告（restore-digest）

收口台账 `docs/impl/文档与实现差异.md:88-90`（§3.1 第 6 条）「restore 路径生成整图校验摘要并与保存时摘要比对，不一致即 409 `model.restore_unavailable`，补原子性用例」。

## 一、验证命令（Windows + MSYS bash、本地 python、真实 PostgreSQL）

全程同一套环境，`DFC_TEST_DB` 为本任务独立库：

```bash
export DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=. DFC_TEST_DB=dfc_test_t126
python -m pytest tests/unit/test_graph_digest.py -o addopts="" -q -p no:cacheprovider
python -m pytest tests/integration/test_model_restore_digest.py -o addopts="" -q -p no:cacheprovider
python -m pytest tests/unit -k "canonical or digest or model" -o addopts="" -q -p no:cacheprovider
python -m pytest tests/integration/test_model_canvas.py tests/integration/test_model_api.py -o addopts="" -q
python -m pytest tests/integration/test_publication_api.py -k "restore or rollback" -o addopts="" -q
```

真实结果（本轮实跑，非预期）：

| 命令 | 结果 |
| --- | --- |
| `tests/unit/test_graph_digest.py` | **28 passed in 0.95s**（19 个用例函数，参数化后 28 例） |
| `tests/integration/test_model_restore_digest.py` | **5 passed in 26.25s** |
| `tests/unit -k "canonical or digest or model"` | **229 passed, 3266 deselected in 13.76s** |
| `tests/integration/test_model_canvas.py + test_model_api.py` | **18 passed in 90.09s** |
| `test_publication_api.py -k "restore or rollback"` | **5 passed, 12 deselected in 20.99s** |

未跑全量集成（按要求）；`tests/integration/test_publication_api.py` 其余 12 例未跑，理由是它们不经过恢复/回滚路径，已在第四节列为残余风险。

## 二、设计原文摘录（实现依据）

`docs/design/接口契约.md:921`（「保存完整性合同」段，恢复相关原句）：

> 历史 snapshot/version restore 产出新草稿，也须同事务校验完整恢复图与当前目标授权，结构非法400 common.bad_param，依赖精确版本不可用409 model.restore_unavailable，失败不改草稿或历史，不放行旧图或自动补字段

`docs/design/接口契约.md:913`（「节点删除、资源连线与保存门禁」段）：

> 服务端 POST、PUT 合并后全图及 restore 必须恰有一个 start、一个 input、一个 end，至少一个 output，并通过其余节点数量、连通和无环校验。

`docs/impl/文档与实现差异.md:88-90`（缺口原文）：

> 6. 【代码缺口】整图恢复校验与当前 IO 规范摘要未实现（旧台账 :12 末项、:359）。
>    - 证据：grep `整图恢复|whole_graph_restore|full_graph` 0 命中（nodes A8）；:359 只留 restore 边界待补（core #32）。
>    - 最小实现：restore 路径生成整图校验摘要并与保存时摘要比对，不一致即 409 `model.restore_unavailable`，补原子性用例。

契约只指定了 `409 model.restore_unavailable` 一个错误码，所以本实现的三种不一致都用它，靠 `data.reason` 区分（`graph_digest_mismatch` / `graph_digest_failed` / `graph_digest_readback_mismatch`），不新增错误码。`model.restore_unavailable` 早已登记在 `dfc/common/errors.py:300`（409，「该快照缺少可恢复的依赖，不能恢复」），因此**未改** ERR_SPEC 与 `tests/unit/test_errors.py`。

## 三、实现

### 1. 摘要算法（新模块 `dfc/services/model/graph_digest.py`）

规范化对象＝整图语义，与快照里的呈现字段解耦：

```text
{"graph_digest_version": 1,
 "nodes": [{"node_id","node_type","title","sub","spec"}...],   # 按 node_id 升序
 "edges": [{"edge_id","from_node","to_node","label"}...]}      # 按 (from_node,to_node,label,edge_id) 升序
```

`graph_digest_from(nodes, edges)` = `dfc/common/jsonx.py:canonical_digest(normalized_graph(...))`，即 **RFC 8785 JCS 规范化 + SHA-256 hex**，与全仓其余冻结摘要（快照 `content_hash`、算子 IO `io_schema_sha256`、contract hash）同一套规范化，不新造序列化。

逐字段取舍（超出契约、需要写清理由的部分）：

| 字段 | 是否入摘要 | 理由 |
| --- | --- | --- |
| `node_id/node_type/title/sub` | 是 | 节点身份与用户可见语义；标题被改也是「不是冻结时那张图」 |
| `spec`（算子声明 `operator_ref{op,version}`、`fields`、`out`、`params/param_bindings/param_values`、`resources`、`file_inputs`） | 是 | 算子声明与 IO 绑定全部在 spec 内，是恢复结果的可执行语义 |
| 快照 `operator`/`params`/`input_schema`/`output_schema`/`resources`/`file_inputs` 冗余副本 | 否 | 它们由 spec + `dfc_operator_version` 派生；`_operator_pins` 只认 `status='published'`，离线算子会被留空，若入摘要会让「同一条冻结快照的摘要」依赖读取时刻的算子发布态，产生假不一致 |
| `edge_id/from_node/to_node/label` | 是 | 拓扑与连线标签 |
| `layout{nodes:[x,y,w,h]}` | 否 | 纯呈现，挪一下节点不该判「图不一致」 |
| `header{name,desc}`、`settings_snapshot`、`package`、`version`、`source_draft_revision`、`schema_version`、`asset_*`、`dependencies`、`fingerprints` | 否 | 由身份/其他合同覆盖或由其派生；`fingerprints` 只覆盖 operator/resource/file_input/package/environment 五组，本就没有结构 |

顺序无关：节点按 `node_id`、边按四元组排序后序列化，所以库返回顺序、请求里节点顺序、spec 内对象键顺序都不影响摘要（单测逐项钉住）。`spec_json` 在库行里可能是 JSON 文本，`_spec_of` 用 `jsonx.loads_strict` 解析后再规范化，所以「发布时的 dict」与「恢复时回读的行」可直接比。

版本语义：`GRAPH_DIGEST_VERSION = 1` 进入规范化载荷；以后若扩字段，改版本号即可让旧摘要自然失效（而不是悄悄得出不同结论）。

模块公开 API（`dfc/services/model/graph_digest.py`）：`GRAPH_DIGEST_KEY="graph_digest"`（:41）、`GRAPH_DIGEST_VERSION`（:44）、`GraphDigestError`（:46）、`node_record`（:82）、`edge_record`（:98）、`normalized_graph`（:115）、`graph_digest_from`（:136）、`graph_digest`（:141）、`frozen_digest`（:148）、`detail_of`（:156）。重复 `node_id`、缺端点、坏 JSON 一律抛 `GraphDigestError`，恢复侧翻译成 409 而不是 500。

### 2. 保存/发布落摘要（`dfc/services/publication/gate.py`）

- `gate.py:459-460`（`_build_model_snapshot`，函数起点 gate.py:398，节点/边/依赖都成型之后、`candidates` 之前）：
  `snapshot[GRAPH_DIGEST_KEY] = graph_digest(snapshot)`。
  发布冻结路径 `request_model_publication` → `_freeze` → `_build_model_snapshot` → `_insert_snapshot`（`content_hash = jsonx.canonical_digest(snapshot)`）因此**摘要随快照一起被字节级摘要覆盖**：谁改快照都得同时改 `content_hash`，而只改 `content_hash` 又会与 `graph_digest` 自相矛盾（本项目测试里正是这么构造「顺手重算 content_hash」的篡改）。
- 引用（gate.py:47-51）：`from dfc.services.model.graph_digest import (GRAPH_DIGEST_KEY, frozen_digest, graph_digest, graph_digest_from)`。

### 3. 恢复侧三层校验（同一事务，`dfc/services/publication/gate.py`）

新增三个函数，恢复三入口共用：

- `_snapshot_graph_digest(snapshot)`（gate.py:1272）：有冻结摘要且 `!= graph_digest(snapshot)` → 409 `model.restore_unavailable`，`data={"reason":"graph_digest_mismatch","expected","actual"}`；快照形状坏到算不出摘要 → 409 `{"reason":"graph_digest_failed"}`；没有冻结摘要（旧快照/夹具）→ 用重算值并 `log.warning`，且**标记不做回读比对**（见第四节边界）。
- `_assert_model_graph_digest(conn, model_id, expected)`（gate.py:1305）：`_model_graph(conn, model_id)` 回读草稿节点/边，`graph_digest_from` 重算，不等 → 409 `{"reason":"graph_digest_readback_mismatch"}`。
- `_restore_model_snapshot_atomic(conn, user, model_id, snapshot, *, expected, ip)`（gate.py:1322）：先 `_snapshot_graph_digest`，再原 `_restore_model_snapshot_tx`（gate.py:1258，未改动逻辑），最后按需回读校验。调用点：`restore_model_snapshot`（gate.py:1365）、`restore_model_version`（gate.py:1513）、`rollback_model`（gate.py:2358）。

原子性：`restore_model_snapshot` 三入口都由 handler 经 `dfc/services/idempotency.py:540` 的 `async with db.transaction() as conn: action(conn)` 进入，而 `dfc/store/pg.py:76-80` 的 `transaction()` 是「异常回滚、正常提交」。因此写入后回读不一致时抛出的 409 会把**同一事务**里的节点/边/草稿 revision 一起回滚，不存在半恢复状态；没有引入临时表或两阶段切换（一条事务已足够，少一次写放大）。`_assert_model_dependencies`（gate.py:1192）保持原职责（缺精确版本算子/文件输入 → 409），与摘要校验互补：它守「依赖在不在」，摘要守「图还是不是那张图」。

## 四、测试

新增 `tests/integration/test_model_restore_digest.py`（真实 TCP + 真实 PostgreSQL，5 个场景）：

| 用例 | 位置 | 钉住什么 |
| --- | --- | --- |
| `test_restore_with_matching_digest_is_allowed` | :332（场景 :300） | 摘要一致 → 201，`new_draft_revision=2`，回读整图 `graph_digest_from(rows,edges) == snapshot[graph_digest]`，算子版本/标题按快照恢复 |
| `test_tampered_snapshot_is_rejected_and_draft_untouched` | :377（场景 :339） | 改节点 `spec.params` 并**同步重算 `content_hash`**（骗过字节摘要）→ 409 `model.restore_unavailable`、`reason=graph_digest_mismatch`；`draft_revision` 仍 1、名称/算子版本仍为当前值、快照 `content_hash` 未被改写 |
| `test_readback_mismatch_rolls_back_whole_restore` | :422（场景 :384） | monkeypatch `_model_payload_from_snapshot` 让重建结果偏离快照 → 409 `reason=graph_digest_readback_mismatch`；`draft_revision` 仍 1，节点/边回读**与恢复前逐行相等**（无半恢复、无脏 title/sub），原版本仍可读 |
| `test_legacy_snapshot_without_digest_still_restores` | :447（场景 :433） | 无 `graph_digest` 的旧快照 → 仍 201、`draft=2`（与 `test_publication_api.py`、`test_model_canvas.py` 的手搓快照行为一致，不因新字段翻旧账） |
| `test_publish_freeze_stores_graph_digest` | :484（场景 :454） | 直接走 `gate._build_model_snapshot`：快照带 `graph_digest` 且等于 `graph_digest_from(nodes,edges)`；同一张图重建两次摘要逐字节相同；改一个节点标题后快照 `content_hash` 与整图摘要**同时变** |

新增 `tests/unit/test_graph_digest.py`（19 函数 / 28 例）：摘要形状是 64 位 hex、等于 `canonical_digest(normalized_graph(...))`、`version=1`；节点顺序/边顺序/记录键序/spec 键序无关；`title/sub/node_type/spec.params/spec.operator_ref.version/spec.fields/空 spec/spec.out` 任一变化即变；边 `label/from/to/edge_id` 任一变化即变；增删节点/边即变；`layout/header/settings_snapshot/version/source_draft_revision` 变而摘要不变；库行 `spec_json` 文本与 payload 形状（`id/type/from/to`）等价同摘要；缺 id、重复 node_id、坏 JSON 报 `GraphDigestError`。

## 五、未覆盖风险与边界

1. **旧快照（无 `graph_digest`）不做回读比对**：这类快照只能重算后校验自身形状；若重建环节悄悄丢字段，本机制发现不了。取舍原因：台账要求「不放行旧图」，但既有 4 例集成用例（`test_publication_api.py` 的 `_scenario_restore_snapshot`、`test_model_canvas.py:790` 的 `_snapshot_json`）用手搓快照且必须继续 201，一律 409 会打破既有合同。缓解：`_build_model_snapshot` 之后所有新快照都带摘要，旧快照随历史版本自然退出；且 `frozen_digest is None` 时打 `log.warning`，可观测。彻底方案（给旧快照补算并回写）涉及改历史数据，未在本任务授权内。
2. **`edge_type` 不在摘要里**：`dfc_model_edge.edge_type`（stream/resource）不进快照，恢复按 `kind` 归一重建；若库里边的 kind 与快照隐含拓扑不一致，摘要看不出来。属既有快照形状缺口，非本任务范围。
3. **摘要不替代依赖校验**：算子版本在不在、文件输入可不可用仍由 `_assert_model_dependencies` 判；两者都过才算「完整恢复图」。
4. **未跑**：`tests/integration/test_publication_api.py` 其余 12 例、全量集成、flow 侧恢复（`flow.restore_unavailable` 同类缺口）。flow 恢复未加整图摘要，台账第 6 条只点名 model。
5. 摘要只覆盖「图」：模型名称/描述/设置字段被篡改仍由快照 `content_hash` 守（它们本就不该影响整图判定）。

## 六、范围与文件

改动文件：新增 `dfc/services/model/graph_digest.py`、`tests/unit/test_graph_digest.py`、`tests/integration/test_model_restore_digest.py`、本报告；修改 `dfc/services/publication/gate.py`（4 处：import、冻结落摘要、三个恢复 helper、三入口改调 atomic）。

声明偏差：task-126 的 `writeScopes` 为 `dfc/services/model`、`dfc/common/jsonx.py`、`tests/...`，**未包含 `dfc/services/publication/gate.py`**；但恢复路径（`restore_model_snapshot`/`restore_model_version`/`rollback_model`）与 `_build_model_snapshot` 只在该文件，摘要必须在那里冻结与比对。改动限定为「加 3 个 helper + 3 个调用点 + 1 行落摘要」，未触碰同文件其他逻辑（`_verify_snapshot`、`_assert_model_dependencies`、发布/回滚编排均原样）。

未触碰：`dfc/runtime/step/`、`dfc/runtime/resources/`、`dfc/runtime/connectors/`、`dfc/services/operator/`、`tests/integration/test_runtime_step.py|test_runtime_worker.py`、`docs/design/`、`docs/impl/文档与实现差异.md`、`dfc/common/errors.py`（错误码已存在）；未执行任何 git 写操作；未加 skip、未放宽既有断言。
