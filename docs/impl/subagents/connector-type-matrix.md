# 逐 Connector 类型映射核对（task-151）

日期：2026-12-05；对应差异台账 §3.3 第 52 条「逐 Connector 类型映射核对（token→PG）、冻结类型/codec 一致性、禁止隐式 decimal→float 与裸 json/any」。

范围（新增/修改）：`dfc/runtime/connectors/type_map.py`（新）、`dfc/runtime/connectors/file.py`、`dfc/runtime/connectors/kafka.py`、`dfc/runtime/connectors/mongodb.py`、`dfc/runtime/connectors/redis.py`、`tests/unit/test_connector_type_matrix.py`（新）。
未改：`dfc/runtime/connectors/sql.py`（同队他人正在改 `chunk.schema` 写回，按约定只读核对）、`dfc/common/rowschema.py`、`dfc/common/fieldtype.py`、`dfc/services/model/model.py`、`dfc/services/meta/probe.py`、`dfc/services/meta/file_input.py`、差异台账、`docs/design`、`delta.sql`。

## 1. 结论

1. **台账要求的三件事都有落点**：声明层闭集（7+2，`dfc/common/fieldtype.py:38-40`）、冻结层 kind（`dfc/common/rowschema.py:106-108`）、连接器适配层（`dfc/runtime/connectors/type_map.py`）现在是三层，各层唯一映射点明确；适配层缺什么都**失败关闭**（`ConnError.kind == "encoding"`），不静默降级。
2. **修复的缺陷**：4 个 Connector 的抽样推断各自产出闭集外 token（`str` / `null` / 裸 `object`），这些文本会直接进 `fieldtype.parse_type`（`dfc/services/model/model.py:1725`、`dfc/services/operator/operator.py:754`、`dfc/build/compiler.py:338`）并在画布字段列表处抛 `TypeSpecError`；现在统一由 `type_map.infer_declaration` 推断，永不产出闭集外 token（`tests/unit/test_connector_type_matrix.py` 的 `test_inference_never_emits_legacy_tokens` 守住）。
3. **读路径此前完全没有「源值→冻结值」适配**：`Chunk(rows=..., schema=...)` 直接把驱动原生值交给 `rowschema` 编码，BSON 的 `ObjectId`/`Decimal128`/naive 时刻、Redis 的 JSON 数字都会在编码层被拒（fail-closed，但读不出来）。现在 FILE/KAFKA/MONGO 走 `row_adaptor`，REDIS 按声明类型取原文。
4. **两处真实存在的「隐式 decimal→float」不在本任务写范围内**，作为移交项记录（§5.1）：`dfc/services/model/model.py:1263` 的 `_TYPE_ALIASES` 把 `decimal/numeric/number` 折成 `float`，配合 `dfc/services/model/model.py:1295` 的 `_types_compatible`，`_types_compatible("decimal(18,2)", "float")` 返回 `True`；`dfc/services/meta/probe.py:510`、`dfc/services/meta/probe.py:980` 自己直查 `information_schema` 并以驱动原文（`varchar(20)`）当类型。
5. **`sql.py` 仍未接线**（他人车道）：`dfc/runtime/connectors/sql.py:388`、`dfc/runtime/connectors/sql.py:475` 的 `fit_block` 不经过适配层。适配层已就绪（`test_sql_shaped_values_adapt_without_implicit_float` 证明 PostgreSQL/MySQL 的典型值形态能被接住），接线本身是一行 `records = adapt_rows(records, spec.row_schema)`。

## 2. 三层与唯一映射点

| 层 | 模块 | 闭集 | 唯一映射点 | 越界行为 |
| --- | --- | --- | --- | --- |
| 声明层 | `dfc/common/fieldtype.py` | 标量 `int/float/decimal/string/bool/date/datetime` + 结构 `list/object`（`:38-40`） | `parse_type` `:164`；`explicit_size_problem` `:80`（写路径拒裸 `decimal`/裸 `string`） | `TypeSpecError`，画布/模型层直接报错 |
| 冻结层 | `dfc/common/rowschema.py` | `int64/float64/decimal/string/bool/binary/date/datetime` + `list/object`（`:106-108`） | `_union_type` `:499`（声明→kind，decimal 缺 p/s、float 无 `allow_nonfinite` 都拒） | `rowschema.schema_invalid` |
| 适配层 | `dfc/runtime/connectors/type_map.py` | 同上（`KIND_BASES` `:49`、`BASE_KINDS` `:62`，按冻结 kind 索引，不含声明层没有的 token） | `infer_declaration` `:240`（值→声明）、`adapt_value` `:404`（值→冻结值）、`row_adaptor` `:476` / `adapt_rows` `:499`（行级）、`field_kinds` `:455`（schema→kind 表） | `ConnError("encoding", …)`；消息里带 `rowschema.<code>` |

**为什么不许合并**：声明层是给人/画布写的（要短、可手改）；冻结层要参与哈希与跨语言编解码（`docs/design` 的 `dfc-msgpack-rows-v1` 信封，键集合精确到 `precision`/`scale`/`value_codec`/`semantics`）；适配层才知道驱动返回什么（`Decimal128`、`ObjectId`、`memoryview`、naive 时间）。合成一张宽表就必然出现 `json`/`any` 这类兜底词，正是台账点名禁止的。

`decimal` 的精确口径在冻结层：`rowschema.decimal_text` `:568` 只接受 `int`/`str`/`Decimal`，**float 一律 `rowschema.decimal_invalid`**；输出按 `scale` 补位（`12.30` 不会变 `12.3`）。`datetime` 口径在 `rowschema.temporal_datetime_text` `:691`：`instant` 必须带偏移并归一到 UTC 的 `…Z` 形态，`wall` 不许带偏移；两者都是固定 6 位微秒。

## 3. 矩阵

### 3.1 元数据：`describe_table` / `sample` 输出的类型文本

| Connector | 声明来源 | 修复前（闭集外 token） | 修复后 |
| --- | --- | --- | --- |
| FILE `dfc/runtime/connectors/file.py:73` | 前 50 行抽样 | `_infer_type` 给 `null`/`bool`/`int`/`float`/`str`；全 NULL 列 → `null`；dict/list 列 → `str` | `infer_declaration`：全 NULL → `string`（带说明）；`int`/`float`/`decimal(p,s)`/`string`/`bool`/`date`/`datetime`；结构 → `object<…>`/`list<…>` |
| KAFKA `dfc/runtime/connectors/kafka.py:52` | 抽样记录 | `_infer` 给 `null`/`object`/`str`，且只看**首个非空值**（混合列误判成 `int`） | 看**全部抽样值**；结构给 `object<a:int,b:string>`；全 NULL → `string` |
| MONGO `dfc/runtime/connectors/mongodb.py:143` | 前 20 文档 | `_infer` 给 `null`/`object`/`str`；`sample` 只看 `documents[0]`（`:185`） | 同上，按全抽样推断；`sample` 与 `describe_table` 同一口径 |
| REDIS `dfc/runtime/connectors/redis.py:184` | 抽样键 | 硬编码 `type="str"`（`:219` 的 `sample` 同样） | 按样本值推断（`list<string>` 等） |
| SQL `dfc/runtime/connectors/sql.py:260` | 驱动原文（PG `format_type` `:761`、MySQL `COLUMN_TYPE` `:854`） | `character varying(20)`/`numeric(18,2)`/`int(11)` 原样返回 | **未改**（他人车道）。归一靠 `dfc/services/model/model.py:1263` 的别名表；`_base_type` 认不出时兜底 `any`（`:1299`） |

### 3.2 读路径：源值 → 冻结值（✓ 适配后可用；✗ 失败关闭；— 场景不存在）

| 冻结 kind | FILE（JSONL/CSV/Parquet） | KAFKA（JSON 载荷） | MONGO（BSON） | REDIS（RESP） | SQL·PG（psycopg2） | SQL·MySQL（pymysql） |
| --- | --- | --- | --- | --- | --- | --- |
| `int64` | JSON int ✓ | JSON int ✓ | int32/int64 ✓ | `_decode` 后 int ✓ | int2/4/8 ✓（推定） | TINYINT…BIGINT ✓ |
| `float64` | JSON float ✓；int ≤2^53 ✓（超出 ✗） | 同左 | double ✓ | float ✓ | float4/8 ✓（推定） | FLOAT/DOUBLE ✓ |
| `decimal(p,s)` | CSV 文本 `12.30` ✓（原样进 `decimal_text`） | `Decimal`/文本 ✓ | `Decimal128` ✓（走 `to_decimal()`，不过 float） | 文本 ✓（`_decode_as` 取原文；修复前 `json.loads` 得 float → ✗） | numeric→`Decimal` ✓（推定） | DECIMAL/NEWDECIMAL→`Decimal` ✓（pymysql `decoders` 即 `decimal.Decimal`） |
| `string(n)` | str ✓ | str ✓ | str ✓；`ObjectId` ✓→24 位十六进制文本 | str ✓ | text/varchar ✓；**uuid→`uuid.UUID` ✗**（无适配） | CHAR/VARCHAR ✓；JSON 列→str ✓ |
| `bool` | JSON bool ✓ | ✓ | bool ✓ | `SET k true` ✓；`SET k 1` ✗（int 不是 bool） | bool ✓（推定） | TINYINT(1)→int ✗（要声明 int） |
| `date` | `"2026-01-02"` ✓ | 同左 | date ✓ | `"2026-01-02"` ✓ | date ✓ | DATE ✓ |
| `datetime`（wall） | ISO 文本 ✓；Parquet naive ✓ | ISO 文本 ✓；**epoch 毫秒整数 ✗**（要声明 int 或显式转换） | naive BSON ✓（`assume_utc=True` 显式附 UTC） | ISO 文本 ✓（修复前 json 解析后仍是 str ✓） | `timestamp`→naive ✓；`timestamptz`→aware ✓（推定） | DATETIME→naive ✓；TIMESTAMP→naive（pymysql 归一到会话时区后丢偏移） |
| `datetime`（instant） | 带偏移 ISO ✓ | 带偏移 ISO ✓ | naive→按 UTC ✓ | 带偏移 ISO ✓ | `timestamptz` ✓（推定）；`timestamp` ✗（无 `assume_utc` 接线） | DATETIME/TIMESTAMP ✗（同上） |
| `list<…>` | JSONL 数组 ✓ | 数组 ✓ | 数组 ✓ | LIST 键：`_scan_rows` ✓ / `read_chunks` 只 `get` ✗ | PG array ✗；jsonb 数组 ✗（未适配） | JSON 数组→str ✗（声明 string） |
| `object<…>` | JSONL 对象 ✓ | 对象 ✓ | 子文档 ✓ | HASH ✗（`read_chunks` 用 `get`，HASH 会 WRONGTYPE） | jsonb→dict ✗（未适配） | JSON→str ✗ |
| `binary`（仅冻结层） | Parquet binary→bytes：**声明层无 binary**，推断成 `string` 后读时 ✗ | — | bson.Binary→bytes ✗ | — | bytea→`memoryview` ✗ | BLOB/BIT→bytes ✗ |
| NULL | ✓ 保留 | ✓ | ✓ | ✓ | ✓ | ✓ |

矩阵的「推定」= 本机未安装驱动（`psycopg2` 缺失，`pymysql`/`pyarrow`/`pandas` 在），按驱动类型契约推定，**未连真库验证**。

### 3.3 失败关闭口径

适配层拒绝时不转换、不落库，一律 `ConnError.kind == "encoding"`（`dfc/runtime/connectors/base.py:193` 把 `RowCodecError` 包成这个 kind，既有 exec 层已按 `encoding` 判 409）：

| 情形 | 错误消息片段 |
| --- | --- |
| `Decimal`/`Decimal128` 进 `float64` | 拒绝把 decimal 隐式转成浮点 |
| `float` 进 `decimal` | 拒绝用浮点中转 decimal |
| 小数位/精度越过声明 | `rowschema.decimal_scale` / `rowschema.decimal_precision` |
| int 列收到文本/浮点/布尔 | 不是整数 / 布尔值不是整数 |
| string 列收到 bytes/数值 | 不是文本 |
| date 列收到 datetime | 带时刻的值不能当日期 |
| instant 列收到 naive / wall 列收到 aware / 非法文本 | `rowschema.temporal_invalid` |
| set 当 list、标量当结构、未声明成员 | 没有确定的顺序 / 不是序列 / 不是映射 / `rowschema.extra_field` |
| 没有冻结 schema 却要适配 | 冻结行 schema 缺失或为空…（`row_adaptor(None)`） |

## 4. 修复清单

1. **新增适配层** `dfc/runtime/connectors/type_map.py`
   - `classify_value` `:106`：`null/bool/int/float/decimal/string/date/datetime/binary/struct/interval/opaque`；`datetime` 先于 `date` 判定；`UUID`/`ObjectId`→string；`Decimal128` 用 duck typing（`to_decimal()`）。
   - `infer_declaration` `:240`：只产闭集文本；`decimal` 给 `decimal(p,s)`（`:149` 的 `_decimal_span`，>38 位退 `decimal`+说明）；结构给 `object<…>`/`list<…>`（`:199`，**只推一层**，成员名含 `,:<>` 或空白就退 string）；`{int,float}` 且 int 均 ≤2^53 才给 `float`。
   - `adapt_value` `:404`：按冻结 kind 改写；`datetime` 支持 `assume_utc`（BSON 的 naive 即 UTC，显式开关，不默认猜）；文本类原样交给 `rowschema` 解析（单一校验点）。
   - `row_adaptor` `:476` / `adapt_rows` `:499` / `field_kinds` `:455`：热路径预建字段表，未声明成员原样保留给编码层判。
2. **FILE** `dfc/runtime/connectors/file.py`：`_infer_type` → `_column_type` `:73`（`describe_table` 注释位带说明）；`read_chunks` 行适配 `:207-212`（**在 `payload_bytes` 估算之前**，避免「估算用原值、封块用适配值」两套口径）；`_seal_pending` 兜底适配 `:254`。
3. **KAFKA** `dfc/runtime/connectors/kafka.py`：`_infer` → `infer_declaration`（`_column_of` `:52`，改看全部抽样值）；`read_chunks` 行适配 `:386`、`:480-482`。
4. **MONGO** `dfc/runtime/connectors/mongodb.py`：`_infer` → `infer_declaration`（`:143`、`:185`）；`read_chunks` `row_adaptor(..., assume_utc=True)` `:212-213`、`:230`；**游标 `last_key` 改用原始文档的 `_id`**（`raw_last`），否则 `str` 与 `ObjectId` 在 BSON 类型序里反向，`$gt` 会把整个集合重读一遍（分页重复）。
5. **REDIS** `dfc/runtime/connectors/redis.py`：`describe_table`/`sample` 按样本推断 `:184`、`:219`；读路径新增 `_TEXTUAL_KINDS` `:38` 与 `_decode_as` `:66`，`read_chunks` 用 `field_kinds` 取声明 kind（`:275`）并按 kind 解码 `:285`——修复 `SET k 12.30` 被 `json.loads` 变成 `12.3` 后 decimal 列整列拒读的问题。
6. **测试** `tests/unit/test_connector_type_matrix.py`（79 例）：矩阵 A 回读 21 例、NULL 9 例、失败关闭 23 例、推断 19 例 + 闭集守护，另有 FILE/KAFKA/MONGO/REDIS/SQL 形态的真实链路各 1 例与 binary/无 schema 两个边界。

## 5. 未覆盖与移交

### 5.1 移交（不在本任务写范围，未改）

1. `dfc/services/model/model.py:1263` `_TYPE_ALIASES`：`decimal/numeric/number → float`、`date → datetime`、`json/object/map/array/list → json`；`_base_type` `:1299` 认不出兜底 `any`；`_types_compatible` `:1295` 因此放行 `decimal(18,2) → float`。**这是台账点名的隐式 decimal→float 在图校验层的实际存在点**，建议改为只认平等（`decimal`↔`decimal` 且 p/s 一致）并把 `json` 换成 `object<…>`。
2. `dfc/services/meta/probe.py:510`、`dfc/services/meta/probe.py:980`：MySQL 元数据自己直查 `information_schema.COLUMN_TYPE` 并以驱动原文当类型，绕过 `SqlConnector`；与 §3.1 的最后一行是同一问题的两条路径，建议统一走适配层。
3. `dfc/services/meta/file_input.py:990` `_infer_type`：导入预览的第二份推断（只吃字符串样本），口径与 `type_map.infer_declaration` 不同。
4. `dfc/runtime/connectors/sql.py`：读路径 `:388`、`:475`（`fit_block`）、`:445`（`payload_bytes`）接一行 `adapt_rows` 即可覆盖 PG `uuid`/`jsonb`/`bytea` 与 MySQL `TIMESTAMP` 的时区口径；**本任务未改**，因为该文件正被他人的写回 schema 变更占用。

### 5.2 已知限制（本任务范围内无法消除）

- **`binary` 没有声明语法**：冻结层有 `binary`（`rowschema.py:106`），声明层闭集没有，`_union_type` 也造不出来。源库的 `bytea`/`BLOB`/Parquet 二进制列目前只能推断成 `string` 并失败关闭。要真正支持得先扩声明层（设计决策，非本任务）。
- **结构只推一层**：`object<a:list<int>>` 这类嵌套不猜，推断退到 `string` + 说明，需人显式声明。
- **MONGO 的 `_id`**：`ObjectId` 只有按 `assume_utc`/文本适配后才可读成 `string`；写回仍是原文（`write_chunks` 未改）。
- **REDIS 读路径只覆盖 string 键**：`read_chunks` 用 `get`，HASH/LIST/SET/ZSET 键会 WRONGTYPE（`_scan_rows` 支持，执行面不支持），与本任务类型映射无关但会影响「redis 结构列」的结论。
- **未连真库**：PG/MySQL 的 interval/array/bytea、MySQL `TIMESTAMP` 偏移丢失都只是按驱动契约推定。

## 6. 验证

本机 `PYTHONIOENCODING=utf-8`、无 venv：

```
python -m pytest tests/unit/test_connector_type_matrix.py -q      # 79 passed
python -m pytest tests/unit/test_connectors_block_codec.py \
  tests/unit/test_sql_connector_p1_contract.py \
  tests/unit/test_chunk_encoding.py tests/unit/test_kafka_read_mode.py \
  tests/unit/test_fieldtype.py tests/unit/test_rowschema.py -q    # 166 passed
python -m pytest tests/unit -q                                    # 全量单测通过（exit 0）
```

矩阵里「✓」都由上述用例真实覆盖（断言解码后的值，不是断言调用没抛异常）；「推定」项与 §5 的移交项未验证，已逐条标注。未跑集成测试、未启动真库、未 git 操作。

驱动程序可用性（本机核对）：`pymysql`、`pyarrow`、`pandas` 在；`psycopg2`、`pymongo`/`bson`、`redis`、`kafka` 缺失——因此 MONGO 用例用替身集合/游标（并且不触发 `_pymongo()` 的 `driver_missing`），REDIS 用替身 client，SQL 只验证适配层。
