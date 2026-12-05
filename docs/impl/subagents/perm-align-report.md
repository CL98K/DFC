# perm-align 余项关闭报告（统一模块权限、业务分类与共享引用）

> 任务：闭合 `docs/impl/文档与实现差异.md`（:108-119）该段四条余项。
> 执行人：子代理 perm-align；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：未改 `docs/design/**`、`web/**`、`docs/impl/文档与实现差异.md`；未启用 venv、未执行任何 git 命令、未重启生产、未写生产库、未跑全量集成测试。测试库固定 `dfc_test_permalign`。

## 0. 一句话结论

四条余项全部落盘并有可复跑证据：`contract_hash` 成为两张版本表的持久列（发布时按冻结快照写 JCS SHA-256、读侧直取、历史行「同算法首次读取回填一次 + 审计」）；`get_model_version` 对非成员改为返回与共享列表/详情**同一个 10 键投影**（原 403 泄露存在性已消除，未共享/未发布/猜版本号统一 404 `model.not_found`）；列表「先授权过滤、按资产 id 去重、成员优先排序、再计数/分页」在模型与算子两侧一致，并补齐「同时间戳 / 缺时间 / 跨组去重」三组用例；模型封装受控依赖补了独立用例（不逐依赖公开、不泄密、不 SUPER 冒充）。定向回归：新增与共享可见性合计 **10 passed**，模型+权限矩阵 **38 passed**，算子组 **29 passed / 1 failed（非本任务改动，见 §5.1）**。

## 1. 四条余项 → 现状 → 证据（file:line）

### 余项 1：`contract_hash` 未持久化

- 契约要求（`docs/design/接口契约.md:896`、`:930`）：共享投影的 `contract_hash` 是「不可变版本的 JCS SHA-256」，用于跨空间引用比对；可推导不等于可持久化——推理实现每次请求都重算，与「发布时冻结」语义不符，也让审计无法定位「这个值是哪次发布算的」。
- 现实现（本任务后）：
  - 列已存在：`dfc/store/schema/base.sql:1463`（`dfc_model_version.contract_hash text,`）、`dfc/store/schema/base.sql:1464`（`ck_model_version_contract_hash`，只允许 NULL 或 64 位小写 hex）；`dfc/store/schema/base.sql:2341`、`:2343`（`dfc_operator_version.contract_hash` 及其 CHECK）。
  - 存量库迁移：`dfc/store/schema/delta.sql:1915-1934`「17. 共享契约摘要持久化」——两表 `ADD COLUMN IF NOT EXISTS` + `DROP/ADD CONSTRAINT` + `COMMENT ON COLUMN`；照 `SCHEMA_FILES=("base.sql","delta.sql")` 的 manifest 机制（`dfc/store/schema.py` 的 `manifest_checksum`）随新库一次建齐。
  - 模型发布写入：`dfc/services/model/publish.py:395` 用刚由 `snapshot_hook` 落库的**冻结快照**算摘要（`frozen_row` 查 `dfc_asset_snapshot.snapshot_json`，`:380-409` 参与 `INSERT INTO dfc_model_version (..., snapshot_id, contract_hash, created_at)`），保证「发布写下的值 = 读侧投影的值」，与 `shared._payload` 同一算法。
  - 算子发布写入：`dfc/services/operator/operator.py:2484-2494`（`publish_operator` 的 `UPDATE dfc_operator_version SET status='published', published_test_id=%s, contract_hash=%s ...`），摘要在同一事务内由本行已核过的 `input_schema/output_schema` 经 `public_fields` + `public_contract_hash` 算出。
  - 读侧优先读列：`dfc/services/model/shared.py:301`（`stored_contract_hash(row) or public_contract_hash(...)`）、`operator.py:1301`（`_shared_operator_contract` 同口径）；`shared.py:56` 的 `_SNAPSHOT_IO_SQL` 已把 `v.contract_hash` 取回，`operator.py:951`、`:1261` 的共享行/版本查询同样带列。
  - 旧行兼容（唯一策略）：`dfc/services/model/shared.py:172-208` `backfill_contract_hash` —— `UPDATE ... SET contract_hash=%s WHERE {id_col}=%s AND version=%s AND contract_hash IS NULL`，只在 rowcount>0 时写审计（`回填模型版本合同摘要` / `回填算子版本合同摘要`，target 形如 `mdl_h@v3`）；调用点 `shared.py:211-240`（`_retain_model_hashes`）、`:325/363/385/406`、`operator.py:1344-1352`。**算法只有 `public_contract_hash` 一个入口，不存在第二套算法**：回填值与发布写入值都来自它（`shared.py:143`、`:149` 只是把快照/行投影成它的入参）。
- 证据（用例）：`tests/integration/test_shared_asset_visibility.py:1013-1075` `_scenario_contract_hash_persisted` / `test_contract_hash_persisted_and_backfilled_once`：历史行列为 NULL → 首次读响应 `contract_hash` == 独立手算值（`_contract_hash`，`tests/integration/test_shared_asset_visibility.py:131` 一线的手算实现）→ 列已落值 → 审计 `回填模型版本合同摘要`/`mdl_h@v3` 恰好 1 条 → 再读仍 1 条 → 把列改成另一个合法 64 hex 后响应随列（读列优先、不重算覆盖）。算子侧同断言在 `:1122` 起的用例（审计 `回填算子版本合同摘要`/`u.admin.op_enc@2`）。

### 余项 2：模型版本详情/快照接口与非成员共享投影不一致

- 契约要求（`docs/design/接口契约.md:930-938`）：「版本详情/快照读取同样受该投影约束，未公开版本不可凭猜测版本号访问；内部图和冻结依赖不开放下载」，且共享非成员只拿公开合同白名单。
- 改前问题：`dfc/services/publication/gate.py:1318 get_model_version` 第一句就 `_asset_workspace` → `scope.assert_member_of_asset`（`dfc/services/workspace/scope.py:176-199`）→ `assert_member`（`scope.py:164-174`）对非成员抛 **403 `auth.forbidden`**，而「模型不存在」抛 404 `model.not_found`：非成员可以靠 403/404 区分 id 是否存在，属于存在性泄露；同时该接口只会给出成员 16 键 DTO。
- 现实现：`dfc/services/publication/gate.py:1325-1338` 捕获 `ApiError` 且仅当 `exc.err == "auth.forbidden"` 时走共享分支——`SELECT id, name, descr, workspace_id, category_id FROM dfc_model WHERE id=%s AND deleted_at IS NULL`，再由 `shared_model_version(db, head, version, user=user)`（`dfc/services/model/shared.py:385-420`）返回**与共享列表/详情完全相同的 10 键投影**（同一 `_payload`、同一「分类 shared + 该版本 published 且 promoted_at 非空 + 有快照」闸门）；闸门不满足一律 `raise ApiError("model.not_found")`（`gate.py:1338`）。成员路径不变，仍是 16 键 + 快照。
- 证据（用例）：`tests/integration/test_shared_asset_visibility.py:865-1011`（`_scenario_model_version_detail` / `test_model_version_detail_shared_projection`）：
  - 成员 `GET /models/mdl_v/versions/v3` = `MEMBER_VERSION_DETAIL_KEYS`（16 键，`:825-844`）且 `resource_version_refs == [{"kind":"operator","id":"u.admin.op_dep","version":1}]`（`:946` 附近）；
  - 非成员同 URL = `SHARED_MODEL_KEYS`（10 键）且 `contract_hash` 等于手算值，且所有成员字段（`snapshot`/`owner`/`snapshot_id`/`package_ref`/`operation_id`/`checks`/`resource_version_refs`/`fp_*`/`build_id`/`created_at`/`note`）**不存在**；
  - 非成员列表项与版本详情**逐字段相等**（同一投影）；
  - 四组 404：未发布的 `v1`、猜测的 `v9`、私有分类模型、完全不存在 id —— 都是 `404` + `err=="model.not_found"`（不是 403）；
  - 依赖不公开：非成员 `GET /operators/u.admin.op_dep` → 404 `operator.not_found`，`GET /workspaces/ws_v_secret/categories` → 403/404；
  - 关掉分类 shared 后版本详情 404，成员仍 16 键（证明闸门是「分类 shared」而不是「成员与否」）。

### 余项 3：列表排序稳定次序与「先过滤、去重、再计数分页」

- 裁决（差异文档该段「排序设计已裁决（2026-12-03）」）：成员优先（`updated_at` 倒序、同时间 `id` 升序、无时间排组尾）+ 非成员共享仅 `id` 升序；先做授权过滤与资产 id 去重，再计数/分页。
- 现实现：
  - 模型：`dfc/services/model/model.py:391-404` `_member_order_key` = `(0, -updated.timestamp(), id_bytes)` / 无时间 `(1, 0.0, id_bytes)`；`list_models`（`model.py:407`）在 `can_see` 过滤后排序成员组，非成员组经 `shared_model_payloads`（`model.py:475`，本任务补了 `user=user` 以便回填审计）按 `id` 字节序排序，`members + shared_items`。模型列表契约本身是数组（无 `page/size`），因此「先过滤去重再计数」等价于「返回前不截断」，`:475` 之前已完成 `member_ids` 去重。
  - 算子：`dfc/services/operator/operator.py:1059-1180` `_ordered_operator_items` 本任务改为**先各自过滤（status/workspace/category/q）→ 再跨组去重（`operator.py:1170-1171`：`member_ops` 只保留成员行）→ 再各自按 `_asset_key(op)` 排序**；`list_operators`（`:1451` 前的分页切片）与 `count_operators` 共用这一个函数，所以计数与分页口径必然一致（此前去重发生在过滤之前，成员行被 status 过滤时会连带吞掉共享行，count 与 page 会不一致）。共享侧补了 `kind` 过滤（`operator.py:1127`：`if kind in ("builtin","user") and kind != contract["kind"]: continue`），避免 `kind=user` 查询混入 builtin。
- 证据（用例）：
  - 集成：`tests/integration/test_shared_asset_visibility.py:691-813`（`_scenario_model_list_ordering`）与 `:775-813`——同时间戳（`tie_a`/`tie_b`，`_seed_model` 给所有版本同一个 `timeutil.fmt()` 时间戳）、跨组去重（同一 id 既是成员可见又是共享发现 → 只出现一次且是成员行）、成员优先（成员在前、共享仅按 id 升序）；
  - 单测（缺时间）：新增 `tests/unit/test_model_member_order_keys.py:29-60` 三个用例覆盖「缺 `updated_at`/键缺失排组尾且内部按 id 字节序」「同时间戳按 id 字节序且输入顺序无关」「缺时间不会插到有时间行之前」。`dfc_model.updated_at` 是 `NOT NULL`（`base.sql:1361`），缺时间只能出现在键函数层，故放在单测。

### 余项 4：模型封装受控依赖（不逐依赖公开、不泄密、不 SUPER 冒充）

- 契约（`docs/design/接口契约.md:1602`）：「共享模型是封装发布契约，不要求其内部算子/连接逐项共享。执行使用发布时冻结且仍由平台控制的服务绑定，不冒用 SUPER，不向消费者发放依赖浏览权、连接秘密或任意执行凭据」。原差异文档记「无独立用例」。
- 现实现未改语义（本来就按封装做），本任务补**可证伪的用例**：`tests/integration/test_shared_asset_visibility.py:1077-1130`（`_scenario_operator_encapsulation` / `test_operator_encapsulation_and_contract_hash`）——共享算子投影只含 10 类公开键，`code`/`code_sha256`/`test_report`/`owner`/`revision`/`ts`/`created_at` 均不在投影内；响应文本不含 `internal-implementation`（源码标记）；字段项只有 `name/type/nullable`；不含 `token`/`credential`/`secret`/`super`/`permissions`/`package_ref`；草稿版本 `?version=1` 对非成员 404 `operator.not_found`（版本号不可猜）。依赖侧见余项 2 用例里的 `resource_version_refs` 只在成员 16 键里出现、非成员直接 `GET` 依赖算子 404。SUPER 冒充面由执行路径既有守卫覆盖（`dfc/services/workspace/guard.py` 的 `usages_of_operators`/`usages_of_snapshot`/`assert_references_usable`；`dfc/services/workspace/reference.py:46` 的 `ADMISSIONS=("source_member","classification_shared","super")`），本任务的用例证明的是「消费者拿不到任何可冒名的凭据字段」。

## 2. 改动文件与行号

| 文件 | 行号 | 改动 |
| --- | --- | --- |
| `dfc/store/schema/base.sql` | 1463-1464 | `dfc_model_version.contract_hash text` + `ck_model_version_contract_hash` |
| `dfc/store/schema/base.sql` | 2341、2343 | `dfc_operator_version.contract_hash text` + `ck_operator_version_contract_hash` |
| `dfc/store/schema/delta.sql` | 1915-1934 | 新增「17. 共享契约摘要持久化」节：两表 `ADD COLUMN IF NOT EXISTS`、`DROP/ADD CONSTRAINT`、`COMMENT ON COLUMN` |
| `dfc/services/model/shared.py` | 53 | `CONTRACT_HASH_RE = re.compile(r"\A[0-9a-f]{64}\Z")` |
| `dfc/services/model/shared.py` | 56 | `_SNAPSHOT_IO_SQL` 取回 `v.contract_hash` |
| `dfc/services/model/shared.py` | 131、143、149 | `stored_contract_hash` / `contract_hash_from_snapshot` / `contract_hash_from_row` |
| `dfc/services/model/shared.py` | 158-208 | `_BACKFILL_TARGETS`、`_rowcount`、`backfill_contract_hash`（单事务 UPDATE + 审计，`user is None` 不写） |
| `dfc/services/model/shared.py` | 211-240 | `_retain_model_hashes`（批量回填） |
| `dfc/services/model/shared.py` | 301 | `_payload` 的 `contract_hash` 改为「优先列值」 |
| `dfc/services/model/shared.py` | 325、363 | `shared_model_payloads` / `shared_model_versions` 增 `user`/`ip` 并触发回填 |
| `dfc/services/model/shared.py` | 385-420 | 新增 `shared_model_version(db, head, version, *, user, ip)` 单版本投影（闸门：分类 shared + published&promoted_at + 有快照） |
| `dfc/services/model/shared.py` | 文档字符串 | 删除原「设计缺口：没有 contract_hash 列、不允许改 schema」说明，改为「发布落列、读侧直取、历史行首读回填一次并审计」 |
| `dfc/services/model/publish.py` | 380-409 | 读冻结快照算摘要并随版本行写 `contract_hash`；`list_versions` 传 `user=user` |
| `dfc/services/model/model.py` | 475、568 | `list_models` / `get_model` 共享投影传 `user=user`（仅为回填审计，行为不变） |
| `dfc/services/publication/gate.py` | 46 | `from dfc.services.model import shared as shared_contract` |
| `dfc/services/publication/gate.py` | 1325-1338 | `get_model_version` 非成员分支：`auth.forbidden` → 共享 10 键投影，否则 404 `model.not_found` |
| `dfc/services/operator/operator.py` | 36-40 | import `backfill_contract_hash` / `stored_contract_hash` / `public_contract_hash` / `public_fields` |
| `dfc/services/operator/operator.py` | 951、1261 | `_shared_operator_rows` / `_load_versions` 查询带 `v.contract_hash` |
| `dfc/services/operator/operator.py` | 1129 | 共享项补 `kind` 过滤 |
| `dfc/services/operator/operator.py` | 1170-1171 | 过滤之后再去重（`member_ops`），计数/分页同源 |
| `dfc/services/operator/operator.py` | 1301-1302 | `_shared_operator_contract` 优先列值 |
| `dfc/services/operator/operator.py` | 1315-1352 | `_shared_operator_detail` 增 `user`/`ip`，历史行回填；`get_operator` 传 `user=user` |
| `dfc/services/operator/operator.py` | 2484-2494 | `publish_operator` 发布同事务写 `contract_hash` |
| `tests/integration/test_shared_asset_visibility.py` | 30、101 | import 与 `DOMAIN_ROUTES` 加入 `publication_handlers.ROUTES`（版本详情路由在发布域） |
| `tests/integration/test_shared_asset_visibility.py` | 825-863 | `MEMBER_VERSION_DETAIL_KEYS`、`_scalar`、`_audits` 辅助 |
| `tests/integration/test_shared_asset_visibility.py` | 865-1011 | 新增「版本详情与非成员共享投影一致 + 404 不泄露 + 依赖不公开」用例 |
| `tests/integration/test_shared_asset_visibility.py` | 1013-1075 | 新增「contract_hash 落列 / 首读回填一次 / 读列优先」用例 |
| `tests/integration/test_shared_asset_visibility.py` | 1077-1130 | 新增「算子封装不泄密 + 算子摘要落列与回填」用例 |
| `tests/unit/test_model_member_order_keys.py` | 1-60（新文件） | 「缺时间 / 同时间戳 / 输入顺序无关」三组键级用例 |

未改动：`docs/design/**`、`web/**`、`docs/impl/文档与实现差异.md`（由 lead/文档 owner 汇总）。

## 3. 测试命令与数字（真实执行）

环境：Windows + `python`（**实际 3.13.3，非 3.11**，见 §5.2）。

```bash
# 1) 余项 1/2/4 的集成证据（旧 4 例 + 新 3 例）
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_permalign \
  python -m pytest tests/integration/test_shared_asset_visibility.py -q
# → 7 passed

# 2) 余项 3「缺时间」键级用例
python -m pytest tests/unit/test_model_member_order_keys.py -q
# → 3 passed

# 3) 模型 + 权限矩阵定向回归
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_permalign python -m pytest \
  tests/integration/test_model_api.py tests/integration/test_model_canvas.py \
  tests/integration/test_model_canvas_spec_contract.py tests/integration/test_model_delete.py \
  tests/integration/test_permission_matrix.py -q
# → 38 passed

# 4) 算子域定向回归（本任务改了算子列表去重/排序与发布写列）
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_permalign python -m pytest \
  tests/integration/test_operator_api.py tests/integration/test_operator_binding.py \
  tests/integration/test_operator_builtin_idempotent.py tests/integration/test_operator_builtin_seed.py \
  tests/integration/test_operator_controls.py tests/integration/test_operator_version_copy.py -q --tb=no
# → 29 passed, 1 failed（tests/integration/test_operator_controls.py::test_model_param_values）

# 5) 语法/导入自检（每次改完一个文件都跑）
python -m compileall -q dfc/services/model/shared.py dfc/services/model/publish.py \
  dfc/services/model/model.py dfc/services/publication/gate.py dfc/services/operator/operator.py
python -c "import dfc.services.model.shared, dfc.services.model.model, dfc.services.publication.gate, dfc.services.operator.operator"
# → 均无输出（成功）
```

合计：新增/相关用例 **10 passed**（7 + 3），定向回归 **38 passed**、**29 passed / 1 failed**（该 1 failed 的归因见 §5.1，附回退对照实验）。

```bash
# 6) §5.1 归因对照（临时回退 model.py 的两处 user=user 后重跑同一用例，再还原）
DFC_PGPW=111111 DFC_TEST_DB=dfc_test_permalign python -m pytest   tests/integration/test_operator_controls.py::test_model_param_values -q --tb=no
# → FAILED（与我是否改 model.py 无关）；还原后 grep -n "user=user)" model.py 两行在位、compileall 通过
```

## 4. 契约口径与实现选择（供评审）

- 「一个算法」：摘要入参固定为 `{schema_version:1, asset_id, version, input_spec, output_spec}`（`shared.py:143-155` 与既有 `public_contract_hash`），发布写入、历史回填、读侧兜底三处都调它；没有引入第二套序列化。算子对外版本写作 `v2`，因此摘要按字符串 `v2` 算（用例 `test_operator_encapsulation_and_contract_hash` 就是照 `_v()` 的口径断言 —— 我第一版误按整数 `2` 算，实测与被测响应不一致后修正）。
- 回填为什么在「读」而不是「迁移脚本」：存量库的 `delta.sql` 只能加列，历史行的 `input_spec/output_spec` 必须从各自快照/版本行投影才能得到摘要，所以在首次读取时算；`WHERE contract_hash IS NULL` 保证并发下只写一次，`rowcount>0` 才写审计，避免重复审计噪声。
- 非成员 404 而非 403：`assert_member` 的 403 会区分「存在但不属于你」与「不存在」，与契约「不泄露存在性」冲突；因此把非成员分支收敛到与共享投影同一个闸门，闸门不满足统一 404。
- 排序：`_member_order_key` 的分档 `(0|1, -ts, id_bytes)` 本身就是全序（同时间由 id 字节序打破并列），所以分页边界稳定；算子侧的关键修复是「先过滤后去重」，否则 `count` 与 `page` 会在 status/workspace 过滤下出现不一致。

## 5. 未验证项与风险

### 5.1 `tests/integration/test_operator_controls.py::test_model_param_values`（1 failed，非本任务改动）

- 现象：`tests/integration/test_operator_controls.py:593` 断言保存 200，实得 400 `common.bad_param`，message「画布缺少输入节点：开始、输入、结束各要一个、输出至少一个，补齐后再保存；画布缺少结束节点：……」，`data.missing == ["input","end"]`。
- 归因证据：该文案只可能来自 `dfc/services/model/model.py:2062-2114` 的 `_required_node_problems`（`_REQUIRED_SINGLE_NODES` @`:2055`），由 `dfc/services/model/model.py:2116` 的 `_raise_required_nodes`（调用点 @`:2768`）抛出；该用例的种子图只有 `start` / `operator` / `output` 三类节点（`tests/integration/test_operator_controls.py:500-542`），因此必然缺 `input`/`end`。本任务对 `model.py` 的改动只有 `:475`、`:568` 两处读路径传参（`user=user`），不参与保存校验；`_required_node_problems` / `_check_save_graph` 全程未被我修改。
- **对照实验（已做）**：临时把本任务在 `model.py` 的两处改动（`:475`、`:568` 的 `user=user`）回退成原样、重跑同一条用例，结果仍是同一失败（`F ... FAILED tests/integration/test_operator_controls.py::test_model_param_values`）；随后立即还原并确认 `grep -n "user=user)" model.py` 两行在位、`compileall` 通过。⇒ 该失败与本人改动无关。
  复跑命令（脚本内 subprocess，等价于）：
  `DFC_PGPW=111111 DFC_TEST_DB=dfc_test_permalign python -m pytest tests/integration/test_operator_controls.py::test_model_param_values -q --tb=no` → `FAILED`（回退前后一致）。
- 结论与建议：这是「模型保存门禁（契约 :912，start/input/end 各 1）」与旧用例种子图的口径冲突，属保存门禁 owner 的范围（lead 此前记录 `model.py` 在 14:20 由他人改过错误映射）。我未改该用例、未放宽门禁（避免用删测试换绿色）。

### 5.2 环境偏差

- 任务要求 Python 3.11，本机 `python -V` = **3.13.3**，PATH 中无 3.11；所有测试与自检都在 3.13.3 上跑。若验收需 3.11，需在目标解释器上重跑 §3 四条命令。

### 5.3 其它未验证

- 发布写入路径（`publish.request_publish` 的 `contract_hash`、`publish_operator` 的 UPDATE）没有专门的「发布一次 → 列值 == 读侧投影」集成用例（发布链路需要网关/构建桩，超出定向范围）；已用「读侧同算法 + 回填用例」间接保证一致性，**写路径本身未经集成直验**。
- `delta.sql` 第 17 节只在 `dfc_test_permalign` 新建库时被建过（base+delta 一次建齐）；**未在既有存量库上演练 `ALTER TABLE`**（不写生产库、也无第二套存量测试库）。
- 差异文档该段与 `§9.34/§9.5x` 的正文更新不在我的写权限内，需 lead/文档 owner 依本报告汇总。
