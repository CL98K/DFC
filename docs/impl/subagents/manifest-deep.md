# D3 裁决落地：目标 schema 语义投影 + RFC 8785 JCS + SHA-256

> 子代理 `manifest-deep`，任务 `task-131`。范围：D3 裁决（`dfc-schema-manifest-v1` 语义投影、
> JCS 摘要、注释/排版不入摘要、deep 校验默认启用）。本报告只记录实现事实与验证证据。

## 1. 结论

- 新增 `dfc/store/manifest_projection.py`（1317 行）：从 `pg_catalog` 读取当前 schema，生成
  `format="dfc-schema-manifest-v1"` 的 7 根字段投影，排序规范化后经
  `dfc.common.jsonx.canonical_bytes`（RFC 8785 JCS）算 SHA-256 小写十六进制。复用了既有 JCS，
  未新写序列化。注释（`pg_description`）、OID、时间、统计列不进入投影。
- `dfc/store/schema.py` 的 `check_manifest` 增加关键字参数 `conn` / `manifest` / `deep=True` /
  `include_owner=True`，原有位置参数与错误文案保持兼容；deep 且提供连接时，缺少可信 manifest
  即 fail closed，不降级为只比摘要。
- 单测不依赖真库（注入目录行集合），真库用例在 `dfc_test_t131`（session 级 `migrated_dsn`）。
  实际运行：`25 passed in 8.03s`（20 unit + 5 integration）。

## 2. 文件与关键位置

| 文件 | 位置 | 内容 |
| --- | --- | --- |
| `dfc/store/manifest_projection.py` | 51 / 54 / 112 | `FORMAT`、`ROOT_FIELDS`（精确 7 字段）、`ManifestProjectionError` |
| 同上 | 120–384 | 只读目录 SQL：meta/relations/columns/constraints/indexes/functions/ACL/default ACL/view deps |
| 同上 | 406 | `_read_catalog(conn, schema)`：dict_row 游标，`cur.execute(sql, params)`，与原 `schema.py` 查询风格一致 |
| 同上 | 470 / 486 / 530 / 570 / 613 / 679 | ACL 展开、列/约束/索引/函数/序列 definition 构造（未知枚举值 fail closed） |
| 同上 | 696 / 706 | 区段校验、纯函数 `projection_from_rows(rows, *, schema="public", include_owner=True)` |
| 同上 | 1020 / 1041 / 1055 | 依赖去重排序、重复身份拒绝、根形状校验 |
| 同上 | 1083 / 1091 / 1100 / 1107 | `project_manifest`、`digest_of`、`manifest_digest`、`load_manifest` |
| 同上 | 1252 | `manifest_differences(expected, actual)`：确定性顺序、中文、逐字段路径与缺失/多出对象 |
| `dfc/store/schema.py` | 803 | `check_manifest` 新签名：`check_manifest(registered, *, expected=None, conn=None, manifest=None, deep=True, include_owner=True)` |
| 同上 | 840 | `_check_manifest_projection`：字符串摘要比对 / Mapping 逐字段比对 / 无 manifest 拒绝 |
| 同上 | 1464 | `verify_schema` 未改动（见 §6 风险 1） |
| `tests/unit/test_manifest_projection.py` | 1–525 | 20 个注入行集合用例 |
| `tests/integration/test_schema_manifest_deep.py` | 1–87 | 5 个真库用例（事务内变更后 rollback） |

## 3. 投影语义（决定与理由）

- **根对象**：`format`、`pg_major`、`schema`、`owner`、`acl`、`objects`、`dependencies`，无额外字段；
  `digest_of` 拒绝形状漂移（多字段/少区段）。
- **objects**：`kind` ∈ `table / view / materialized_view / sequence / function`；
  `identity` 为无 OID 数组（如 `["function","public","f_health","pg_catalog.text"]`），
  表/视图/序列 `[kind, schema, name]`；集合按身份排序，重复身份直接拒绝。
- **列**：按 `ordinal` 排序，含限定类型身份、`typmod`、数组维数、collation、NOT NULL、
  default、`generated`/`identity` 标记。`attgenerated`/`attidentity` 出现未知字符即 fail closed
  （避免静态列被误标为生成列）。
- **约束**：`contype` 映射 p/u/c/f/x；含 keys、FK 动作/匹配、可延迟/已延迟、已验证、no_inherit、
  is_local、inherit_count 与 `pg_get_constraintdef`（版本受信文本）。`contype='n'`（PG19 NOT NULL
  约束）显式忽略，NOT NULL 由列 `not_null` 承载；`t`（约束触发器）无对应实现，遇未知 contype 报错。
- **索引**：方法、唯一/有效/ready/主键、predicate、含 `include` 列；键位含列名或表达式、
  DESC/NULLS FIRST、opclass 限定名；`indkey`/`indclass`/`indoption` 按 int2vector **0-based**
  下标读取，`pg_get_indexdef(indexrelid, pos, true)` 用 1-based 列号。约束索引通过
  `con.conindid = ix.indexrelid AND con.conrelid = ix.indrelid AND con.contype IN ('p','u','x')`
  关联，避免 FK 的 `conindid` 指向被引用表唯一索引造成重复行。
- **函数**：`pg_get_function_identity_arguments`（identity 用）与 `pg_get_function_arguments`
  （default 用）分开；含语言、返回类型、returns_set、volatility、security definer、strict、
  leakproof、parallel、`proconfig`（search_path 等）、`prosrc`/`prosqlbody`、参数默认值；
  函数 identity 含逐参数限定类型，重载可区分。
- **ACL**：以 `aclexplode(COALESCE(relacl, acldefault(relkind, owner)))` 展开有效权限（含默认权限），
  记录 grantor/grantee/privilege/grantable；schema ACL 放根 `acl`，relation/function ACL 放对象
  definition；`pg_default_acl` 作为独立对象（身份含角色与 objtype）。ACL 引用了未投影对象即 fail
  closed（不生成缺权限的降级投影）。
- **依赖**：外键（`dependent`→`referenced`，external 标记）与视图/物化视图的 `pg_rewrite`
  依赖；按 (dependent, referenced, kind) 排序去重，OID 不出现。
- **owner 开关**：`include_owner=False` 时把根与对象的 `owner` 全部置 null（用于比较跨部署/跨
  DBA 账号的结构），ACL 仍保留——ACL 的 grantor/grantee 是部署身份语义的一部分，去掉会掩盖
  权限漂移，这一点在报告中显式记录。

## 4. deep 校验门禁

`check_manifest` 的执行顺序：

1. 原摘要门禁（`registered` 与 `manifest_checksum()`），文案与行为不变，旧调用方
   （`tests/integration/test_startup_gates.py` 的 `check_manifest(None)` / 位置参数）兼容。
2. `deep and conn is not None` 时进入 `_check_manifest_projection`：
   - `manifest is None` → `SchemaError("目标 schema 深度校验缺少可信 manifest…")`，fail closed；
   - `str` → 与 `manifest_digest(conn, include_owner=…)` 精确比对（小写化、去空白）；
   - `Mapping` → `project_manifest` + `manifest_differences`，非空抛错并列出前 12 条差异；
   - `ManifestProjectionError` 一律转 `SchemaError("目标 schema 无法完整投影，拒绝启动：…")`。
3. `conn is None` 时 deep 惰性（仅摘要），保持 `verify_schema` 现有调用不变。

## 5. 验证证据（实际运行）

环境：Python 3.13.3、PostgreSQL 19.0、`DFC_TEST_DB=dfc_test_t131 DFC_PGPW=111111`，
库由 `apply_schema(..., rebuild=True)` 初始化。

```
$ python -m pytest tests/unit/test_manifest_projection.py \
      tests/integration/test_schema_manifest_deep.py
25 passed in 8.03s
```

真库事实（本轮实测，非估算）：

- 两次 `manifest_digest` 相同：`585850efcb55977ec168b92922880e60bb434177ddf1fa613f0dcc277b0be4c6`
  （`dfc_test_t131` 当前结构；对应代码 checksum
  `dbeb55bf84d533d88c79cdbc3716846ca539c60055e2437471fea8b91f2ee86b`。测试库重建或
  `delta.sql` 变更后数值会变，断言只看稳定性）。
- 投影规模：objects 118（table 108 / sequence 6 / function 4）、dependencies 139、根 ACL 4 项；
  JCS 字节数 869 899。
- `COMMENT ON TABLE` + `COMMENT ON COLUMN` 前后摘要不变（注释不入摘要）。
- `GRANT SELECT, DELETE ON public.dfc_alert TO dfc_monitor` 后摘要改变，差异包含
  `definition.acl`；rollback 后摘要恢复。
- `ALTER TABLE public.dfc_alert ADD COLUMN t131_probe text` 后 `check_manifest(..., conn=conn,
  manifest=trusted)` 抛 `SchemaError`，差异首条
  `对象[table / public / dfc_alert].definition.columns[name=t131_probe] 多出…`；rollback 复原。
- 单测覆盖：根字段/JCS 一致、排序/identity、FK+视图依赖、注释与 OID 不变、列序变化、索引新增、
  ACL 变化、owner 开关、缺失/多出对象、依赖消失、未知 relkind、重复身份、缺区段、未投影 ACL
  目标、`load_manifest` 错误、`check_manifest` 深检四分支（摘要字符串与 Mapping 用 monkeypatch）。

## 6. 未覆盖风险与边界

1. **未接线 `verify_schema`**：启动路径仍只做摘要 + 原有结构深检；本次没有把 `conn`/可信 manifest
   传入，因为仓库目前只持久化 checksum（`dfc_schema_version`），没有可信完整 manifest 的来源
   （文件或发布产物）。若贸然接线会在正常部署上 fail closed。落地下一步需要先确定可信 manifest
   的存放（例如发布包内 `manifest.json` 并随迁移写入/校验）。`check_manifest` 的 deep 默认已开，
   接入点只需传 `conn` 与可信 manifest。
2. **ACL 身份绑定部署账号**：跨环境比较需 `include_owner=False`，但 grantor/grantee 仍在摘要内；
   若改名角色（如 `postgres`→`dba`）结构相同也会判不同，这是有意的 fail closed。
3. **对象类别**：foreign table、分区父表/子表、触发器、策略目前不在投影闭集内，出现即
   `ManifestProjectionError`；`t`（约束触发器）与未知 relkind 同样拒绝，不会静默降级。
4. **视图依赖**只覆盖 `pg_rewrite` 直接引用，不展开嵌套视图传递闭包；函数体内 SQL 对关系的依赖
   不在 `pg_depend` 中，未投影（函数 SQL 体本身已进入 definition）。
5. **无旧摘要兼容**：不提供 repair/回填/旧格式读取；`load_manifest` 只认精确 7 根字段。
6. 真库测试以事务 rollback 复原，但 `COMMENT`/`GRANT` 在同一连接内可见；若测试中断，可能残留
   注释/授权，需重跑 `apply_schema(..., rebuild=True)` 清理。测试只允许
   `dfc_test_t131`（`support._PRODUCTION_DATABASES` 拒绝生产库）。

## 7. 回滚

- 删除 `dfc/store/manifest_projection.py`、两个测试文件；
- 还原 `dfc/store/schema.py` 的 `check_manifest` 与 `_check_manifest_projection`（新增参数都有
  默认值，保留也不会改变旧调用行为，属安全子集）；
- 无数据迁移、无 DDL、无配置变更，回滚不影响既有启动门禁。
