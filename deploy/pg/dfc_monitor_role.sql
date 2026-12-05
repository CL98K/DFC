-- DFC 监控专用最小权限数据库身份（可重复执行）。
--
-- 用途：dfc-monitor 需要探测 PostgreSQL 并向 dfc_dependency_status /
--       dfc_component_status 自报，还要把「平台健康」事实（依赖连续失败/恢复、
--       四控制异常退出/启动失败）写成 dfc_alert 的 platform_health 告警
--       （`docs/design/接口契约.md:1944`，monitor 是唯一可信写者）；除此之外它
--       不需要任何业务表的读写权，更不需要超级用户。
--
--       平台健康告警**不直接写表**：monitor 对 dfc_alert 没有任何表权限，只持有
--       `public.dfc_platform_health_alert_write(...)`（SECURITY DEFINER，owner 为
--       不可登录的 dfc_alert_writer，search_path 固定）的 EXECUTE；唯一身份由
--       `uq_alert_platform_health_active` 部分唯一约束兜底（见 delta.sql §12）。
--
-- 安装（在目标库上以管理员身份执行；口令不要出现在命令行，用 PGPASSWORD/.pgpass）：
--   PGPASSWORD=... psql "postgresql://postgres@127.0.0.1:5432/dfc" \
--     -v ON_ERROR_STOP=1 \
--     -v monitor_password="$DFC_MONITOR_DB_PASSWORD" \
--     -f deploy/pg/dfc_monitor_role.sql
--
-- 幂等：角色存在则复用并重设口令；所有授权先 REVOKE 再按最小集合 GRANT，
--       因此重复执行不会累积旧权限。表重建（迁移）后需再跑一次。
--
-- 注意：monitor 的 DSN 必须放在它自己的角色 env 文件（dfc-monitor.env），
--       不得放进 --dsn 进程参数；部署侧见 deploy/etc/dfc/dfc-monitor.env。

\set ON_ERROR_STOP on

-- 口令优先取 psql 变量；未给则从 DFC_MONITOR_DB_PASSWORD 环境变量读，
-- 避免口令出现在 psql 命令行（进程列表）。
\if :{?monitor_password}
\else
  \getenv monitor_password DFC_MONITOR_DB_PASSWORD
\endif

\if :{?monitor_password}
\else
  \echo '缺少 monitor_password：请 -v monitor_password=... 或设置 DFC_MONITOR_DB_PASSWORD'
  \quit
\endif

-- 1. 角色：只登录，不给 SUPERUSER / CREATEDB / CREATEROLE / REPLICATION / BYPASSRLS。
SELECT format('CREATE ROLE %I LOGIN', 'dfc_monitor')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dfc_monitor')
\gexec

SELECT format(
    'ALTER ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
    'dfc_monitor', :'monitor_password'
)
WHERE :'monitor_password' <> ''
\gexec

-- 2. 从零收敛权限：先收回该角色在 public 下可能残留的权限。
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM dfc_monitor;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM dfc_monitor;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM dfc_monitor;
REVOKE ALL ON SCHEMA public FROM dfc_monitor;

-- 3. 只给 monitor 实际用到的对象：
--    - dfc_dependency_status：依赖存活事实（INSERT ... ON CONFLICT DO UPDATE）
--    - dfc_component_status：monitor 自身心跳（INSERT ... ON CONFLICT DO UPDATE）
--    ON CONFLICT DO UPDATE / RETURNING 需要 INSERT + UPDATE + SELECT；
--    仍然只限这两张观测表，不需要 DELETE，也不碰任何业务表。
--    - dfc_alert：**不给任何表权限**；platform_health 告警只经受限函数
--      `dfc_platform_health_alert_write` 开段/续写/收口（函数内部只动
--      platform_health 行，不读业务告警、不改 ACK、不 DELETE）。业务表（dfc_user
--      等）仍不可读写。
GRANT USAGE ON SCHEMA public TO dfc_monitor;

GRANT SELECT, INSERT, UPDATE ON TABLE public.dfc_dependency_status TO dfc_monitor;
GRANT SELECT, INSERT, UPDATE ON TABLE public.dfc_component_status TO dfc_monitor;
-- 平台事实采样（dfc/services/monitor/facts.py §6.3）：身份/备份链/主机预算只读。
GRANT SELECT ON TABLE public.dfc_node_identity TO dfc_monitor;
GRANT SELECT ON TABLE public.dfc_node TO dfc_monitor;
GRANT SELECT ON TABLE public.dfc_backup_run TO dfc_monitor;
GRANT SELECT ON TABLE public.dfc_backup_drill TO dfc_monitor;
-- dfc_alert 无表权限（DELETE 之外连 SELECT/INSERT/UPDATE 也不给）：
REVOKE ALL ON TABLE public.dfc_alert FROM dfc_monitor;
REVOKE ALL ON FUNCTION public.dfc_platform_health_alert_write(text, integer, text, text, text, text, text, integer, bigint, text, text, text, text, timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.dfc_platform_health_alert_write(text, integer, text, text, text, text, text, integer, bigint, text, text, text, text, timestamptz) TO dfc_monitor;
-- 节点组件监测（node_component 规则）：有界遍历 + 单条写入 + 结束监测，
-- 三个 SECURITY DEFINER 函数内部只动平台健康行与监测游标；不给表权限。
REVOKE ALL ON FUNCTION public.dfc_component_monitor_next_page(text, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_next_page(text, integer) TO dfc_monitor;
REVOKE ALL ON FUNCTION public.dfc_component_monitor_write(text, text, text, integer, text, text, text, text, bigint, text, text, text, text, timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_write(text, text, text, integer, text, text, text, text, bigint, text, text, text, text, timestamptz) TO dfc_monitor;
REVOKE ALL ON FUNCTION public.dfc_component_monitor_end(text, text, text, text, timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_end(text, text, text, text, timestamptz) TO dfc_monitor;

-- 两张表的 evidence_revision 由序列生成（nextval 需要 USAGE）。
GRANT USAGE ON SEQUENCE public.dfc_dependency_status_revision_seq TO dfc_monitor;
GRANT USAGE ON SEQUENCE public.dfc_component_status_revision_seq TO dfc_monitor;

-- 4. 只允许连当前这个库。
DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO dfc_monitor', current_database());
END
$$;

-- 5. 自检输出（应为 t/f 组合：业务表全 f，观测表 t，告警表权限全 f、函数 EXECUTE t）。
SELECT
    current_database() AS database,
    has_database_privilege('dfc_monitor', current_database(), 'CONNECT') AS can_connect,
    has_schema_privilege('dfc_monitor', 'public', 'USAGE') AS schema_usage,
    has_table_privilege('dfc_monitor', 'public.dfc_dependency_status', 'INSERT') AS dependency_insert,
    has_table_privilege('dfc_monitor', 'public.dfc_component_status', 'INSERT') AS component_insert,
    has_table_privilege('dfc_monitor', 'public.dfc_alert', 'SELECT') AS alert_select,
    has_table_privilege('dfc_monitor', 'public.dfc_alert', 'INSERT') AS alert_insert,
    has_table_privilege('dfc_monitor', 'public.dfc_alert', 'UPDATE') AS alert_update,
    has_table_privilege('dfc_monitor', 'public.dfc_alert', 'DELETE') AS alert_delete,
    has_function_privilege('dfc_monitor', 'public.dfc_platform_health_alert_write(text, integer, text, text, text, text, text, integer, bigint, text, text, text, text, timestamptz)', 'EXECUTE') AS alert_write_execute,
    has_table_privilege('dfc_monitor', 'public.dfc_user', 'SELECT') AS business_select,
    has_table_privilege('dfc_monitor', 'public.dfc_user', 'INSERT') AS business_insert;
