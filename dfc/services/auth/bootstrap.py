"""启动引导：内置角色与模块矩阵、内置空间、内置算子、设置默认值、引导超管。

`dfc-api` 启动时（`--migrate-only` 之后的普通启动）调用 `bootstrap()`：
1. 补齐 `dfc_setting` 默认值；
2. 补齐内置角色与「角色 × 16 模块」布尔矩阵的默认行（幂等）；
3. 播种唯一内置空间 `ws_operator_builtin` 并登记 SUPER 成员；
4. 补齐内置算子（迁移目录删除后这里成为唯一生产播种路径）；
5. 若没有任何 super 账号，用 `DFC_BOOTSTRAP_*` 创建引导超管（口令只打印一次）；
6. 校验数据源密文与 `DFC_SECRET_KEY` 的一致性；
7. 刷新进程内权限缓存。

schema 校验在 `dfc.store.schema` 启动路径里完成，本模块不再重复。
"""

from __future__ import annotations

from typing import Any

from dfc import config
from dfc.common import ids, timeutil
from dfc.services.auth import password as passwords
from dfc.services.auth import perm

#: `dfc_setting` 的 25 个业务键默认值（附录 A + 设计 §10.6.2 + 契约 §9.16 运维键）
#:
#: 两套保留期口径并存：`retention_age_min` / `retention_bytes_gb` 是附录 A 的
#: 通用「按时间/按空间保留」，`retention_*_days` 是 §10.6.2 按数据类别的保留期
#: （保留期清理任务只读后者）。旧键保留不删，避免破坏既有前端与调用方。
SETTING_DEFAULTS: dict[str, str] = {
    "block_rows": "100000",
    "block_bytes_mb": "8",
    "block_max_latency_ms": "1000",
    "retention_age_min": "60",
    "retention_bytes_gb": "30",
    "heartbeat_node": "60",
    "heartbeat_task": "30",
    "missing_times": "3",
    "max_chain": "50",
    "grayscale_blocks": "3",
    "require_manual_confirm": "true",
    # 设计 §10.6.2 按数据类别的保留期（天）
    "retention_exec_chunk_days": "7",
    "retention_exec_log_days": "7",
    "retention_execution_days": "90",
    "retention_alert_days": "90",
    "retention_audit_days": "180",
    "retention_login_attempt_days": "30",
    # 契约 §9.16 运维键：采样 / GC / 资源版本 / 日志级别。新装库必须与
    # `dfc.services.setting.FULL_DEFAULTS` 逐键同值，否则 GET /settings 在
    # 「已 bootstrap 的库」与「缺行回退默认」两种状态下会给出不同答案。
    "node_sample_interval_sec": "60",
    "node_sample_stale_sec": "180",
    "bus_sample_interval_sec": "10",
    "log_level": "INFO",
    "gc_interval_sec": "3600",
    "gc_batch_rows": "5000",
    "gc_batch_pause_ms": "50",
    "resource_min_versions": "10",
}

#: 保留键（不计入 25 个业务键）
PERMISSION_REVISION_KEY = perm.PERMISSION_REVISION_KEY


async def ensure_settings(db, log) -> None:
    # 迁移 0049 把 dfc_setting.updated_at 换成 TIMESTAMPTZ，连接时区是 UTC（见
    # dfc/store/pg.py 的 options）——这里必须交「瞬时」，不要再格式化成本地墙钟串，
    # 否则 +08 的串会被当 UTC 解释，读回来整体偏早 8 小时。
    stamp = timeutil.utcnow()
    rows = [(key, value) for key, value in SETTING_DEFAULTS.items()]
    for key, value in rows:
        await db.execute(
            "INSERT INTO dfc_setting(key, value, revision, updated_at, updated_by)"
            " VALUES (%s, %s, 0, %s, 'system') ON CONFLICT (key) DO NOTHING",
            (key, value, stamp),
        )
    await db.execute(
        "INSERT INTO dfc_setting(key, value, revision, updated_at, updated_by)"
        " VALUES (%s, '0', 0, %s, 'system') ON CONFLICT (key) DO NOTHING",
        (PERMISSION_REVISION_KEY, stamp),
    )
    log.info("设置项已就绪（%d 个业务键）", len(SETTING_DEFAULTS))


async def ensure_roles(db, log) -> None:
    for key, name, color in perm.BUILTIN_ROLES:
        await db.execute(
            "INSERT INTO dfc_role(key, name, descr, color, builtin, created_at)"
            " VALUES (%s, %s, %s, %s, 1, %s) ON CONFLICT (key) DO NOTHING",
            # 迁移 0037（D-112）后 created_at 是 TIMESTAMPTZ，库内写 datetime。
            (key, name, "", color, timeutil.now()),
        )
    log.info("内置角色已就绪：%s", "、".join(key for key, *_ in perm.BUILTIN_ROLES))


async def ensure_role_modules(db, log) -> None:
    """为每个角色补齐「角色 × 17 模块」布尔矩阵的默认行（缺行即 false）。

    内置角色的默认位：`super` 17 位全开；`normal` 除 `identity` / `service_log` 外全开
    （`identity` 恒为仅 SUPER；`service_log` 展示名「系统状态」，初始化**不自动授权**，
    需要超管显式开启）；`auditor` 只开 `audit`。自定义角色一律 false，由超管显式勾选。
    缺行与 false 语义等价，这里显式化是为了让授权查询不必区分「没配过」与「配了 false」。
    """
    role_keys = await _role_keys(db)
    rows: list[tuple[str, str, bool]] = []
    for role_key in role_keys:
        if role_key == "super":
            allowed = set(perm.MODULE_IDS)
        elif role_key == "auditor":
            allowed = {"audit"}
        elif role_key in perm.BUILTIN_ROLE_KEYS:
            # 契约 §9.17.1：初始化不自动授权 service_log（管理员显式开启）。
            allowed = set(perm.MODULE_IDS) - perm.RESERVED_MODULES - {"service_log"}
        else:
            allowed = set()
        for module_id in perm.MODULE_IDS:
            rows.append((role_key, module_id, module_id in allowed))
    if rows:
        await db.executemany(
            "INSERT INTO dfc_role_module(role_key, module_id, allowed) VALUES (%s, %s, %s)"
            " ON CONFLICT (role_key, module_id) DO NOTHING",
            rows,
        )
    log.info("模块权限矩阵已就绪：%d 个角色 × %d 个模块", len(role_keys), len(perm.MODULE_IDS))


async def _role_keys(db) -> list[str]:
    rows = await db.fetch_all("SELECT key FROM dfc_role ORDER BY key")
    return [row["key"] for row in rows]


async def ensure_bootstrap_admin(db, log) -> None:
    """没有任何 super 账号时创建引导超管。"""
    existing = await db.fetch_value("SELECT account FROM dfc_user WHERE role = 'super' LIMIT 1")
    if existing:
        return
    account = config.BOOTSTRAP_ACCOUNT
    plain = config.BOOTSTRAP_PASSWORD or passwords.random_password(16)
    await db.execute(
        "INSERT INTO dfc_user(id, account, name, role, dept, status, password_hash,"
        " must_change_password, created_at) VALUES (%s, %s, %s, 'super', '', 'active', %s, 1, %s)"
        " ON CONFLICT (account) DO NOTHING",
        # 迁移 0037（D-112）后 created_at 是 TIMESTAMPTZ，库内写 datetime。
        (ids.new_id("u"), account, config.BOOTSTRAP_NAME, passwords.hash_password(plain), timeutil.now()),
    )
    if config.BOOTSTRAP_PASSWORD:
        log.warning("已创建引导超管 %s（口令来自 DFC_BOOTSTRAP_PASSWORD，首次登录必须修改）", account)
    else:
        log.warning("已创建引导超管账号 %s，初始口令（只显示这一次）：%s", account, plain)


async def _seed_operator_members(db) -> None:
    """把可用的 SUPER 账号登记为内置空间的 active 成员。

    授权判定是「角色模块位 ∧ active 成员身份 ∧ 该模块动作」，SUPER 在判定里短路，
    但成员关系是空间成员列表的事实来源（契约 §9.9.1 `GET /workspaces`），缺这行
    会让内置空间在成员视图里没有归属者。这里不授予任何动作权限。
    """
    # 延迟导入：内置空间的 ID/名称/备注以算子服务常量为唯一事实源，避免两处漂移。
    from dfc.services.operator import operator as operator_service

    await db.execute(
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at)"
        " SELECT %s, u.id, 'active', 1, 'system', now() FROM dfc_user u"
        " WHERE u.role = 'super' AND u.status = 'active' ON CONFLICT DO NOTHING",
        (operator_service.BUILTIN_WORKSPACE_ID,),
    )


async def ensure_operator_workspace(db, log) -> None:
    """幂等播种唯一内置空间（`module_type='common'`），再补 SUPER 成员。

    「默认空间」概念随统一模块权限一并取消：数据源、模型、算子、流程等资产一律
    归属用户自建的六方向业务空间。唯一例外是平台内置算子库——它必须存在于所有
    业务方向之外，于是用 `module_type='common'` 的这唯一一行承载
    （`ck_workspace_module_type` 只允许它一个）。

    为什么放在 bootstrap：`dfc_workspace` 是普通业务表，测试夹具每用例 TRUNCATE、
    运维重建空库、误删后修补都会让它消失，而内置算子行（`dfc_operator`）的
    `workspace_id` 外键指向它——先补齐空间，算子播种才不会违约。`direction` 与
    `module_type` 必须显式给值：迁移已去掉两者的 DEFAULT。
    """
    from dfc.services.operator import operator as operator_service

    await db.execute(
        "INSERT INTO dfc_workspace"
        " (id, name, status, revision, created_by, created_at, remark, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), %s, 'operator', 'common')"
        " ON CONFLICT DO NOTHING",
        (
            operator_service.BUILTIN_WORKSPACE_ID,
            operator_service.BUILTIN_WORKSPACE_NAME,
            operator_service.BUILTIN_WORKSPACE_REMARK,
        ),
    )
    await _seed_operator_members(db)
    members = await db.fetch_value(
        "SELECT count(*) FROM dfc_workspace_member WHERE workspace_id = %s AND status = 'active'",
        (operator_service.BUILTIN_WORKSPACE_ID,),
    )
    log.info("内置空间已就绪（%s，active 成员 %s 个）", operator_service.BUILTIN_WORKSPACE_ID, members)


async def check_secret_key(db, keyring, log) -> None:
    """有数据源凭据但未配置密钥时拒绝启动（契约 §9.5）。"""
    row = await db.fetch_one(
        "SELECT count(*) AS c FROM dfc_datasource WHERE cred_cipher IS NOT NULL AND cred_cipher <> ''"
    )
    has_cipher = bool(row and int(row["c"]) > 0)
    if keyring is None:
        if has_cipher:
            raise config.ConfigError(
                "检测到已保存的数据源凭据，但未配置 DFC_SECRET_KEY，无法解密。请设置 "
                + config.SECRET_KEY_ENV
                + "（"
                + config.GENERATE_SECRET_KEY_HINT
                + "）"
            )
        log.warning("未配置 %s：数据源凭据功能不可用（其余功能正常）", config.SECRET_KEY_ENV)
        return
    log.info("凭据加密密钥已加载，指纹 %s", keyring.fingerprint())


async def bootstrap(db, keyring, log) -> None:
    # 延迟导入：避免 auth 的导入链在启动早期拉起算子服务（它依赖空间作用域）。
    from dfc.services.operator import operator as operator_service

    await ensure_settings(db, log)
    await ensure_roles(db, log)
    await ensure_role_modules(db, log)
    await ensure_operator_workspace(db, log)
    # 内置算子：迁移目录删除后这里成为唯一生产播种路径，必须晚于内置空间。
    await operator_service.ensure_builtin_operators(db)
    await ensure_bootstrap_admin(db, log)
    # 引导超管建好后再补一次成员：首启时空间播种阶段还没有 super 账号。
    await _seed_operator_members(db)
    await check_secret_key(db, keyring, log)
    await perm.gate().reload(db)
