# 变换块冻结行 schema 落库（task-121）实施报告

- 任务：`dfc_transform_chunk` 增加 `row_schema`（mpack 冻结行 schema 文档 S），写侧（`runner.py` → `store.py`）与读侧（`dfc/services/exec/chunks.py`）打通，修复块内容端点在变换块上「无法校验，内容取不到」的回归（`tests/integration/test_exec_api.py:838-843` 要求 columns/rows 可取）。
- 结论：已交付。DDL 与读写在本地测试库真实生效（`dfc_test_t121`），`tests/integration/test_exec_api.py` 12 条全绿，5 个相关 unit 文件全绿；**未放宽任何校验** —— 历史 NULL 行仍按「内容取不到」隔离，只是 detail 说清了原因。
- 范围外（未触）：`docs/impl/文档与实现差异.md`、`docs/design/**`、web 端、生产库/服务、任何 git 写。

## 1. 问题 → 交付 → 证据

| 事实 | 要求 | 本轮交付 | 证据（可复现） |
| --- | --- | --- | --- |
| `dfc/runtime/connectors/base.py:193 payload_blob(rows, schema)` 必带 schema，`_require_schema` 只认 `rowschema.RowSchema` | 变换块的字节与其 schema 必须一起可追溯 | `dfc_transform_chunk` 增 `row_schema jsonb` + `COMMENT`；封块写入 `out.schema.document` | `dfc/store/schema/delta.sql` 第 19 段；`delta.sql` 尾部 `COMMIT;` 前 |
| 读侧 `_transform_payload` 原来恒返回 `None` schema（`:296-306` 注释自认没有 schema 列），`_decode` 见 `None` 即 `_DECODE_FAILED` → 404 | 有 schema 的块必须能取内容 | 读 SELECT 带 `row_schema`，`rowschema.RowSchema.from_document(...)` 还原后交 `payload_blob`/`decode_payload` 同一套校验 | `::test_chunk_list_and_content`（ck_1 columns/rows/total/limit/truncated 全对）、`::test_chunk_block_encoding`（含 `None` 值） |
| 历史行没有 schema（本列新增前的所有变换块） | 不许猜列序、不许按样本补 schema | 保持隔离：404 `execution.chunk_expired`，detail 写明「缺冻结行 schema」 | 新增 `::test_chunk_content_missing_row_schema` |
| 约束层 | 落库的只能是 `dfc-row-schema-v1` 的文档对象 | `CHECK (row_schema IS NULL OR (jsonb_typeof = 'object' AND schema_version = 1))` | 实测 INSERT `'"notadoc"'::jsonb` / `'{"schema_version":2}'::jsonb` 均 `CheckViolation: ck_transform_chunk_row_schema` |

## 2. 改动清单（file:line）

源码：

```
dfc/store/schema/delta.sql:1979-2002            第 19 段（COMMIT; 之前）：:1988 ADD COLUMN row_schema jsonb
                                              + :1991/:1993 ck_transform_chunk_row_schema + :2001 COMMENT
dfc/runtime/step/store.py:775                  record_transform_chunk(..., row_schema: Mapping[str, Any] | None = None)
dfc/runtime/step/store.py:803                  schema_value = None if row_schema is None else Jsonb(dict(row_schema))
dfc/runtime/step/store.py:818,839              INSERT 列 + 参数（16 → 17 个 %s）
dfc/runtime/step/remote_store.py:443,465       store_call 远端的同名参数（JSON 帧只收纯文档 dict）
dfc/runtime/step/runner.py:1040                row_schema=out.schema.document if out.schema is not None else None
dfc/services/exec/chunks.py:223,240            两处 SELECT 增加 row_schema 列
dfc/services/exec/chunks.py:254                _transform_row_schema(): JSON 解析失败/非对象/文档非法 → None（log.warning）
dfc/services/exec/chunks.py:334                _payload_for() docstring：源块看 read_spec.row_schema，变换块看本列
dfc/services/exec/chunks.py:501-513            chunk_content(): 隔离 detail 区分「缺冻结行 schema」与「无法解码」
```

测试（`tests/integration/test_exec_api.py`）：

```
:29    from dfc.common.rowschema import RowSchema
:45    CHUNK_SCHEMA = RowSchema.from_fields([code string(max_length=None), amount int64])
:278   _seed_transform_payload(..., row_schema: RowSchema | None = CHUNK_SCHEMA)  ← 修掉 payload_blob() 缺参
:330   _seed_source_plan(..., row_schema: RowSchema | None = CHUNK_SCHEMA)       ← read_spec 带 row_schema
:931   payload_blob([...], CHUNK_SCHEMA)
:1002  _scenario_chunk_missing_row_schema() + :1045 test_chunk_content_missing_row_schema
```

## 3. 读写两侧的行为契约

- 写：`runner.py:1040` 传 `out.schema.document`（`out.schema` 是 `rowschema.RowSchema`，来自 `:1235 _output_row_schema`：链路 `output_schema` 或 `chunk.schema`）。没有 `to_json()`，`document` 就是 §6.3.3 的 S。
- 写（远端门面）：`store.py` 的 `_rpc_args(locals())` 会把新参数带进 IPC 帧，`remote_store.record_transform_chunk` 必须同名接收；帧用 `jsonx.canonical_bytes`，所以只接受纯 JSON 文档（`RowSchema` 对象进不了 JSON）。
- 读：`_transform_payload` 返回 `(payload, encoding_version, schema|None)`；`_payload_for` 把源块（`read_spec.row_schema`）与变换块（本列）统一到同一条解码路径。
- 优先级未变：缺编码版本仍是 409（`::test_chunk_block_encoding` 的 `ck_noversion`），缺 schema 是 404 —— 原因两条独立分支，`_decode` 本体一字未改（`tests/unit/test_chunk_encoding.py:195` 的 `_decode(blob, ENCODING_VERSION, "9", None) is chunks._DECODE_FAILED` 仍成立）。
- 顺带修好的隐患：`chunks.py` 之前用 `rowschema.` 却没有 `from dfc.common import rowschema`（潜在 `NameError`），已补 import。

## 4. 真实运行证据

```
PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t121 DFC_PGPW=111111 python -m pytest tests/integration/test_exec_api.py -q
............                                                             [100%]
12 passed
```

```
... tests/unit/{test_chunk_encoding,test_frozen_upstream,test_materialize_consumer,test_connectors_block_codec,test_schema_manifest}.py -q
........................................................................ [ 76%]
......................                                                   [100%]
```

- 迁移确实执行（不是跳过）：`tests/conftest.py:130 migrated_dsn()` 走 `db_schema.apply_schema(dsn, rebuild=True)`，`delta.sql` 第 19 段随之应用；直接查 `dfc_test_t121` 确认列、约束、注释均在。
- 写侧真跑一次（`tests/integration/test_runtime_worker.py::test_transform_payload_staged_as_bytes`，`stage_payload=True`）后查库：`dfc_transform_chunk` 的 `('exec-ae954bde251d','__single__-000000-o000')` 行 `row_schema IS NOT NULL = True`，文档含 `id int64 / name string / amount decimal(12,2) dfc-decimal-v1`、`row_order=frozen_ordinal`、`schema_version=1`；该用例本身仍因 §6 的既有缺陷失败（失败点在写回，不在本改动）。

## 5. 未覆盖 / 风险

1. **块内容端点未用「真执行」归集的块做端到端**：`test_runtime_worker` 那个用例在写回阶段就失败了，`dfc_exec_chunk` 里该执行 0 行，所以读侧只由集成测试的种子块覆盖（种子与 `runner.py` 写入走 `store.record_transform_chunk` 同一列语义）。
2. **历史 NULL 行永久不可取内容**：这是有意为之（不猜列序）；若运营需要补，必须另起「按源块 schema 回填」任务并单独裁决，不能让读侧静默补。
3. **既有缺陷（不在本任务写域，需另行派工）**：`dfc/runtime/connectors/sql.py:556 size = payload_bytes([row], spec.row_schema)` 用的是 `WriteSpec`，而 `WriteSpec`（`dfc/runtime/connectors/base.py:431`）没有 `row_schema` → 真跑写回必抛 `AttributeError`，表现为 `fail_kind=internal`。这是 mpack 改造给 `ReadSpec` 加 `row_schema` 时漏掉的写回路径（其余 connector 的 `.row_schema` 全在 `read_chunks` 里）。
4. **迁移窗口**：本机只对 `dfc_test_t121` 应用了 delta.sql（`apply_schema(rebuild=True)`）；生产/长期库需要在正式 DDL 窗口跑同一条 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`，本次未执行。

## 6. 复现命令

```bash
cd C:/Users/black/Desktop/WorkerSpace/DFC
export PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t121 DFC_PGPW=111111
python -m pytest tests/integration/test_exec_api.py -q
python -m pytest tests/unit/test_chunk_encoding.py -q
```
