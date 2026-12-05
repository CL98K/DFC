# 月度完整演练证据（模板）

> 用法：复制本文件为 `deploy/evidence/drill-<YYYYMMDD>-<环境>.md`，逐项填写；同名
> JSON 由 `dfc-backup drill --authorized` 自动落盘（`deploy/evidence/drill-<yyyymmdd-HHMMSS>.json`），
> 两边内容必须一致。**没做过的项写「未执行」，不要留空、不要写「应该没问题」。**

## 1. 基本信息

| 字段 | 填写 |
| --- | --- |
| 演练日期（本地时间 / UTC） | |
| 演练类型 | 月度完整演练 / 首次演练 / 复演（上次失败项） |
| DFC 版本（`app_version`） | |
| 源库名（`source_db`） | |
| 隔离库名（`drill_db`） | |
| 隔离实例 endpoint（host:port） | |
| 备份产物（文件名 + 字节数 + sha256） | |
| 备份运行 id（`run_id`）/ 完成时刻 | |
| 操作人（`operator`） | |
| 授权人（`approved_by`）/ 授权方式 | |
| 上次演练日期 / 距今 | |
| 证据文件路径（`evidence_path`） | |

## 2. 步骤输出摘要

状态只能填 `ok` / `failed` / `skipped`；失败必须写 `错误码: 说明` 原文。

| # | 步骤 | 状态 | 耗时(s) | 证据摘要（命令/返回码/关键数字） |
| --- | --- | --- | --- | --- |
| 1 | create_db 建隔离库 | | | 隔离库名、endpoint、源库核心表张数、期望 schema 摘要、WAL 证据结论 |
| 2 | restore 还原 | | | `pg_restore` 返回码、stderr 尾部、产物字节数 |
| 3 | migrate 迁移 | | | `apply_schema` 结论（ready/initialized/repaired）、manifest 摘要 |
| 4 | smoke 冒烟查询 | | | 恢复库核心表张数与源库逐表差异（应为空）、schema 版本/摘要 |
| 5 | metrics 埋点核对 | | | `dfc_role_module` 行数 = 角色数 × 模块数、密钥指纹、密文抽查结论 |
| 6 | cleanup 清理 | | | 隔离库是否已 DROP；失败时写残留库名与人工处置 |

## 3. 指标

| 指标 | 实测 | 目标 | 结论 |
| --- | --- | --- | --- |
| RTO（隔离库恢复这一段，`rto_seconds`） | | ≤3600s | |
| RPO（最近一次成功备份新鲜度，`rpo_seconds`） | | ≤900s | |
| 平均备份间隔 | | 900s | |
| 完整窗口覆盖（≥30 天滚动） | | ≥30d | |

> RTO 只是本地恢复耗时下界，**不含**取回产物、人工决策与业务切换；RPO 只是 PG 逻辑备份
> 的新鲜度，没有连续 WAL 归档，**RPO≤15min 对全部保护对象未达成**。

## 4. 结论

- 总体判定：通过 / 未通过 / 部分通过（写明哪几步不适用）
- 覆盖范围（必须原样保留）：`postgresql-only（不含对象存储/异地副本/连续 WAL/密钥本体）`
- 未覆盖项与影响的恢复目标：
- 失败 / unknown 项与处置（谁、何时、如何闭环）：
- 需要人工决策或升级的事项：
- 结论落款（操作人 / 授权人 / 日期）：

## 5. 复跑方式

```bash
# 1) 只看计划（不连库、不建库、不写证据）
dfc-backup drill --dry-run --source-db <源库> --json

# 2) 月度清单（取回产物 / 人工决策 / 业务切换；不连库）
dfc-backup drill --plan --out deploy/evidence --json

# 3) 真执行（逐次授权；缺少 --authorized 一律拒绝）
dfc-backup drill --authorized \
  --staging-dir data/backup --operator <操作人> --json
```

- 等价环境开关：`DFC_DRILL_AUTHORIZED=1`（服务层读它，CLI 的 `--authorized` 更明确，优先用 CLI）。
- 证据目录默认 `deploy/evidence`，可用 `DFC_DRILL_EVIDENCE_DIR` 覆盖。
- 本机/测试库联调需 `DFC_PG_REQUIRE_TLS=0`，生产必须 `sslmode=verify-full` + `sslrootcert`。
