# ref-dto 报告（引用响应 DTO 白名单收紧）

> 任务：`task-143`「引用响应 DTO 白名单收紧」——契约 §9.9.2 要求 `GET /workspaces/{wid}/references` 列表项 7 键、`POST` 201 恰好 8 键，实现却把内部记账列 `admission`、`source_contract_hash` 一起返回。
> 执行人：子代理 ref-dto；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`；本地 python（未启用 venv），`PYTHONIOENCODING=utf-8`。
> 边界：只改 `dfc/services/workspace/reference.py`（DTO 投影）、新增 `tests/unit/test_reference_dto_keys.py`、收紧 `tests/integration/test_workspace_reference.py` 的 DTO 断言；未动 `docs/design/**`、未改台账、未执行 git、未跑全量集成、未连测试库跑集成。前端 `web/src` 未改（也不需要改，见 §6）。

## 0. 一句话结论

实现改动只有一处且是「换方向」：`_payload` 从「内部行 `dict` 复制再挑字段」改成按契约**白名单正向构造**（`REFERENCE_PUBLIC_FIELDS` 7 键 / `REFERENCE_CREATED_FIELDS` 8 键），两条响应路径（列表、`POST` 201 与幂等重放 200）都只经过它，因此**库加列也不会漏出**。`admission`、`source_contract_hash` 的写入、`UniqueViolation` 重查、审计文案、`active_reference_of` 复验全部保持原样（仍从库里取、仍在内部用）。定向验证：**新增 6 个单测全绿**，与同模块既有守卫单测合跑 **20 passed**；集成文件只改断言、未实跑（无测试库）。**另有两处非我写范围的集成用例会因此变红**，补丁见 §5。

## 1. 契约要求 vs 原实现

| 位置 | 契约原文 | 原实现 | 现在 |
| --- | --- | --- | --- |
| `docs/design/接口契约.md:1612` | 200 `{items:[{reference_id,source_workspace_id,source_asset_kind,source_asset_id,source_version_id,revision,state}],total,page,size}` | `_payload` 返回 9 键（多 `admission`、`source_contract_hash`，且 `target_workspace_id` 也一并计算） | 每项恰好 7 键，顺序与契约一致 |
| `docs/design/接口契约.md:1613` | 201 `{reference_id,target_workspace_id,source_workspace_id,source_asset_kind,source_asset_id,source_version_id,revision,state:active}` | 上面的 9 键 + `target_workspace_id` = 10 键 | 恰好 8 键 |
| `docs/design/接口契约.md:1589` | §9.9.2「跨空间复用走显式固定版本引用，不复制源归属……不泄露源草稿、源码、凭据或内部依赖」 | 准入来源与源合约摘要随响应出站，等于把「这条引用当初怎么进来的」「源版本指纹」交给消费方 | 两列只落库 |

`admission` 与 `source_contract_hash` 是内部记账：前者事后回答「这条引用当初是合规还是越权」（`dfc/services/workspace/reference.py:26-28`），后者用于撤销/审计时比对源版本有没有变（`:30-31`）。它们对客户判断「能不能用」没有作用，还会把源资产的指纹跨空间带出去，所以**不出站**（`:33-36` 已写进模块头）。

## 2. 实现改动（`dfc/services/workspace/reference.py`，613 行）

### 2.1 新增白名单常量（`:97-117`）

```python
#: 列表项的白名单（契约 `:1612`）：正好 7 个键，顺序即契约书写顺序。
REFERENCE_PUBLIC_FIELDS = (
    "reference_id",
    "source_workspace_id",
    "source_asset_kind",
    "source_asset_id",
    "source_version_id",
    "revision",
    "state",
)
#: `POST` 回执（契约 `:1613`）：多一个目标空间 id，其余与列表项一致。
REFERENCE_CREATED_FIELDS = (
    "reference_id",
    "target_workspace_id",
    "source_workspace_id",
    "source_asset_kind",
    "source_asset_id",
    "source_version_id",
    "revision",
    "state",
)
```

常量是元组而不是集合：顺序即契约书写顺序，序列化后的 JSON 键序与文档逐字一致，读响应的人不用在两处对照。

### 2.2 `_payload` 改为正向投影（`:120-143`）

```python
projected: dict[str, Any] = {
    "reference_id": str(row.get("id") or ""),
    "target_workspace_id": str(row.get("target_workspace_id") or ""),
    ...
    "state": str(row.get("state") or REFERENCE_ACTIVE),
}
fields = REFERENCE_CREATED_FIELDS if with_target else REFERENCE_PUBLIC_FIELDS
return {name: projected[name] for name in fields}
```

关键在方向：旧写法让「库里有什么」决定「响应给什么」，`SELECT` 里带 `admission, source_contract_hash`（`list_references` 的 `scope.rows`、`create_reference` 的 `RETURNING`）就必然随行出站；白名单构造让「契约写了什么」决定「响应给什么」，以后再加记账列也不会漏。`_payload` 的两个调用点（`:392` 幂等重放 200、`create_reference` 末尾 201）与 `list_references`（`:250`）都不用改签名。

`state` 兜底取 `row["state"] or REFERENCE_ACTIVE`：两条 `POST` 路径的既有行查询都带 `state = REFERENCE_ACTIVE`（`:419-430`），所以 201/200 都是 `active`；列表侧的 `revoked`/`invalid` 原样透出，与 `:1612` 的 `state 为 active/revoked/invalid` 一致。

### 2.3 没动的地方（有意保留）

| 位置 | 为什么不动 |
| --- | --- |
| `list_references`（`:250`）、`create_reference` 的 `SELECT`/`INSERT ... RETURNING`（`:396-430`） | `admission`、`source_contract_hash` 仍要落库、仍要参与 `UniqueViolation` 重查 |
| `create_reference` 的审计（`admission` 变量来自 `_resolve_admission`） | 审计要记「当初按哪条规则准入」，这是合规证据，不是响应字段 |
| `revoke_reference`（`:447`）返回 `{reference_id,revision,state:revoked,revoked_at}` | 本来就是白名单 4 键（`接口契约.md:1614`），不经过 `_payload` |
| `active_reference_of`（`:568`） | 返回**内部行**给 `guard.py`/`execution.py` 做执行前复验，需要看 `admission`/摘要 |
| `dfc/web/handlers/ext/workspaces.py` | 原样透传 service 的 `(status, payload)`，无需改 |

## 3. 新增单测：`tests/unit/test_reference_dto_keys.py`（6 用例，不连库）

用替身 service 直接驱动 `create_reference` / `list_references`：`FakeDb.fetch_one` 按 SQL 片段分派（`dfc_workspace` / `dfc_model` / `dfc_model_version` / `dfc_asset_classification` / `count(*)` / `dfc_workspace_reference` / `INSERT ... RETURNING`），`fetch_all` 校验 `ORDER BY created_at DESC` 后给两行；`monkeypatch` 掉 `reference.scope.visible_workspace_row`、`reference.perm.assert_space`、`reference.audit_service.record_for`。行里带真算的 `contract_service.contract_hash("model", …)`，所以「摘要仍落库」比的是真值。

| 用例（`:行号`） | 断言 | 依据 |
| --- | --- | --- |
| `:138` `test_created_body_is_exactly_the_post_whitelist` | 201；`tuple(body) == REFERENCE_CREATED_FIELDS`；`set(body) == {8 键}`；`revision` 是 `int`（且非 `bool`）、六个 id/kind/state 是 `str`；`"admission" not in body`、`"source_contract_hash" not in body` | `接口契约.md:1613` |
| `:186` `test_created_body_leaks_no_internal_column_from_the_row` | 行里多塞 `note`/`created_by`，`_payload` 结果不变 | 白名单是正向构造（§2.2） |
| `:195` `test_admission_and_hash_stay_persisted_and_audited` | `db.inserted["admission"] == "super"`、`db.inserted["source_contract_hash"] == contract_service.contract_hash(...)`、审计 target 含 `准入 super` | `reference.py:26-31`（内部记账仍要写） |
| `:220` `test_replayed_post_returns_the_same_whitelisted_body` | 201 与 200 重放 body 相等，`INSERT` 只发生一次 | `接口契约.md` §5 幂等 |
| `:240` `test_listed_item_is_exactly_the_seven_contract_keys` | 顶层 `("items","total","page","size")`；每项 `tuple(item) == REFERENCE_PUBLIC_FIELDS`，无 `target_workspace_id` | `接口契约.md:1612` |
| `:263` `test_whitelists_are_the_contract_sets_verbatim` | 两个元组逐项钉死 | 防「顺手加字段」回退 |

## 4. 集成断言收紧：`tests/integration/test_workspace_reference.py`

原先这文件是**超集断言 + 直断内部列**（旧注释写「实现另给出 admission/source_contract_hash，按超集断言」），等于把实现的越界当成约定固化下来。改为：

| 位置 | 改前 | 改后 |
| --- | --- | --- |
| `:74-85` 常量 | `REFERENCE_KEYS` 7 键；`REFERENCE_CREATED_KEYS` 少 `state`（8 键但键集不对） | 7 键 + 注释指向 `接口契约.md:1612`；`REFERENCE_CREATED_KEYS = REFERENCE_KEYS \| {"target_workspace_id"}` |
| `:645` | `REFERENCE_CREATED_KEYS <= set(created.data)` | `set(created.data) == REFERENCE_CREATED_KEYS`（精确相等） |
| `:649` | — | `created.data["state"] == "active"` |
| `:650-651` | `created.data["admission"] == "super"`、`created.data["source_contract_hash"]` 为真 | `"admission" not in created.data`、`"source_contract_hash" not in created.data` |
| `:666-674` | 查库只取 `state, revision, created_by` | 加取 `admission, source_contract_hash`，断言 `admission == "super"`、摘要长度 64（`contract.py` 的 `sha256` 小写 hex） |
| `:681` | `REFERENCE_KEYS <= set(item)` | `REFERENCE_KEYS == set(item)` |

「准入来源与摘要」的断言没有删，而是从响应搬到库里——被验证的事实不变（`super` 准入、摘要等于源版本合约摘要），只是换到它真正该待的地方。

## 5. 越界红点（需另行处理，不在本卡写范围）

响应体直断这两个字段的用例，收紧后会 `KeyError`：

| 文件:行 | 现断言 |
| --- | --- |
| `tests/integration/test_controlled_dependency.py:389` | `created.data["admission"] == "classification_shared"` |
| `tests/integration/test_controlled_dependency.py:392` | `created.data["admission"] != "super"` |
| `tests/integration/test_controlled_dependency.py:396` | `created.data["source_contract_hash"] == frozen_hash` |
| `tests/integration/test_resource_xref.py:335` | `created.data["admission"] == "source_member"` |
| `tests/integration/test_resource_xref.py:461` | `created.data["admission"] == "super"` |
| `tests/integration/test_resource_xref.py:475-476` | 断言 201 响应键集**包含** `admission`/`source_contract_hash` |

建议改法（与本报告 §4 同款，事实不缩水）：响应侧只断白名单集合 + `state`，准入来源与摘要改查 `dfc_workspace_reference`。这些文件里已有取行的辅助（`test_resource_xref.py` 的 `_fetch_all`；`test_controlled_dependency.py` 里手算 `frozen_hash` 的地方就在 `:396` 上方），把 `created.data["x"]` 换成 `rows[0]["x"]` 即可，`frozen_hash` 变量可原样复用。

## 6. 前端与其它消费方

- `grep -rn "admission\|source_contract_hash" web/src` → **0 命中**。前端从未读这两个字段，**前端待改：无**。
- 其它读引用服务的模块（`dfc/services/exec/resource_update.py:360`、`dfc/services/model/model.py:34`、`dfc/services/resource/dictionary.py:2036`、`dfc/services/workspace/guard.py`、`dfc/services/workspace/space.py`）走 `active_reference_of` / `invalidate_source_references` 拿内部行，不经 `_payload`，不受影响。

## 7. 验证证据

```
$ PYTHONIOENCODING=utf-8 python -c "import ast,pathlib; ..."   # 三个改动文件
ast OK dfc/services/workspace/reference.py
ast OK tests/unit/test_reference_dto_keys.py
ast OK tests/integration/test_workspace_reference.py

$ PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_reference_dto_keys.py tests/unit/test_workspace_reference_guard_a13.py -q
....................                                                     [100%]
20 passed
```

- 新增 6 个单测、同模块既有守卫单测 14 个，合跑 20 passed（exit 0）。
- **未验证**：`tests/integration/test_workspace_reference.py` 未实跑——本卡约束不连测试库（集成库固定名需 lead 统一分配），只做了 `ast.parse` 与逐条比对契约键集。它属于「改断言」，风险集中在键集写错，已用「常量从契约抄写 + 精确相等」把口径钉死；实跑请在有测试库时执行该文件。
- 未跑全量集成、未跑前端构建（前端零改动）。

## 8. 变更清单

| 文件 | 性质 |
| --- | --- |
| `dfc/services/workspace/reference.py` | 改：新增两个白名单常量、`_payload` 改正向投影、模块头补「这两列不出站」 |
| `tests/unit/test_reference_dto_keys.py` | 新增：6 用例（替身 Db，不连库） |
| `tests/integration/test_workspace_reference.py` | 改：DTO 常量与 4 处断言（`:74-85`、`:645-651`、`:666-674`、`:681`） |
| `docs/impl/subagents/reference-dto.md` | 新增：本报告 |
