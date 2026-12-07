# 生产 dfc 库 schema 重建证据（2026-12-07）

- 设计依据：`docs/design/部署与运维.md:427` §5.1.2；用户授权：2026-12-07 会话「生产 dfc 库 schema 重建，允许执行」。
- 授权范围：仅 `dfc` 库 `public` schema 的受管对象；不接受旧数据迁移；不扩到其他库/实例。
- 结论：重建已执行并通过启动、登录、重启检查；**未执行旧数据迁移/回填**，`dfc_model` 为空（0 行）。

## 1. 目标核定

| 项 | 实测 |
|---|---|
| 实例/端口 | `127.0.0.1:5432`，PostgreSQL 18.2 |
| 数据库 | `dfc`（开发/受管库，非生产共享实例） |
| schema | `public`，重建后 owner=`postgres` |
| 独占性 | 库内 109 张表全部为 DFC 对象（`dfc_*` 前缀 + 业务表），无其他应用表 |
| 删除范围 | `DROP SCHEMA public CASCADE`（115 个对象，含 29 张旧表与 `dfc_schema_version`） |
| 外部依赖 | 未发现跨库/跨 schema 引用；无 FDW/外部表 |

## 2. 停写与在途对账

- 旧 API `python -m dfc.app --port 8899`（PID 77148）已 `taskkill /PID 77148 /F` 停止；8899 无监听后再执行重建。
- 无 scheduler / worker / resource-refresh 常驻进程；总线路由为 local（单机文件位点），无 broker 在途消息。
- 在途：无 unknown 状态；未通过清库释放 pins；旧库审计/恢复材料保留在备份文件中。

## 3. 重建前备份

| 项 | 值 |
|---|---|
| 文件 | `D:/Worker/bak/dfc_20261207_1840.dump` |
| 格式/大小 | `pg_dump -Fc`，912032 字节 |
| 可读性 | `pg_restore -l` 成功列出 24 项（含 `dfc_schema_version`） |
| 隔离 | 位于目标 schema 之外，删除 schema 不影响备份；保留不删 |

## 4. 重建与初始化

```bash
# 停写后
psql -U postgres -d dfc -c "ALTER SCHEMA public OWNER TO postgres;"
psql -U postgres -d dfc -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public AUTHORIZATION postgres; GRANT ALL ON SCHEMA public TO postgres;"

# 当前制品完整 DDL（exit 0，日志「目标 schema 就绪：ready」）
DFC_ENV=dev DFC_DB_DSN=postgresql://postgres:111111@127.0.0.1:5432/dfc \
  python -m dfc.app --migrate-only

# 显式播种种子（exit 0）
DFC_ENV=dev DFC_DB_DSN=... DFC_SECRET_KEY=<32B base64> DFC_BOOTSTRAP_PASSWORD='DfcAdmin#2026' \
  python -m dfc.app --migrate-only --bootstrap
```

- 首次 `DROP SCHEMA public CASCADE` 报 `must be owner of schema public`（PG15+ public 归 `pg_database_owner`），先 `ALTER SCHEMA ... OWNER TO postgres` 后成功。
- 未执行旧迁移/补缺/转换/回填；未手改 checksum；未跳过 schema/manifest 校验。

## 5. 重建后验证

| 检查 | 结果 |
|---|---|
| 表数量 | 109（`information_schema.tables where table_schema='public'`），owner 均为 `postgres` |
| manifest | `dfc_schema_version.checksum = eded90d0f0a96a64e6b08f261e6fb93029abb55720bca5cdc4d64e1d51ec529c` |
| 种子-设置 | `dfc_setting` 26 行（25 业务键 + 版本键） |
| 种子-角色 | `super, auditor, normal` |
| 种子-权限矩阵 | 3 角色 × 17 模块 |
| 种子-空间 | `ws_operator_builtin` |
| 种子-用户 | `admin`（role=super，`must_change_password=1`） |
| 模型数据 | `dfc_model` 0 行（旧受管数据按授权丢弃） |
| 启动 | preflight「schema/manifest 校验通过」「密钥门禁通过（active=ff1d1fb9）」；`GET /healthz` 200 |
| 登录 | `POST /api/v1/auth/login` 200，token 签发，`must_change_password=true` |
| 重启 | 停止后重新启动，健康检查 200（重复两次） |

## 6. 回退

- 回退材料：`D:/Worker/bak/dfc_20261207_1840.dump`（与重建前库一致）+ 当前制品 `dfc/artifacts/schema-manifest.json`。
- 回退步骤：停 API → `DROP SCHEMA public CASCADE` → `pg_restore -d dfc -c ...dump` → 以匹配旧 checksum 的制品启动；旧制品为重建前 HEAD 工作树。
- 本次未触发回退。

## 7. 遗留与风险

- 运行身份使用 `postgres` 超级用户（实验室单机），生产应按角色拆分（`dfc_api` 等）；`DFC_SECRET_KEY` 存于 `D:/Worker/logs/dfc-secret.key`（仅本机实验），不得入库。
- 引导口令 `DfcAdmin#2026` 为临时值，首次登录必须修改。
- 总线为 local（`DFC_BUS` 未设），仅单机；生产须 NATS。
- 未验证：跨机器/生产防火墙下重建、WinSW 服务形态下的停机窗口（UNRUN）。
