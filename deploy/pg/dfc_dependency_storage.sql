-- 依赖状态：基本连接探测与库容量（pg_database_size）的独立事实
-- （2026-12-04 设计裁决，接口契约 §9.17.2 第 2019-2023 行）
--
-- 用途：存量生产库的增量迁移。与 `dfc/store/schema/delta.sql` §14（第 1395-1530 行）
-- 同源：列、默认值、6 条 CHECK、列注释一致；本文件自立（自带序列与表存在性守卫），
-- 不依赖 delta.sql 重放，也不要求先重建库。全新库由 base.sql + delta.sql 建好，
-- 同样不需要单独跑本文件（重复执行安全）。
--
-- 幂等：CREATE SEQUENCE IF NOT EXISTS + 全部 ADD COLUMN IF NOT EXISTS + 按 conname
-- 守卫的 ADD CONSTRAINT + 可重放的 COMMENT ON COLUMN；可重复执行，不 DROP 任何对象，
-- 不改历史行数据（存量行拿默认值：storage_quality=unknown、storage_reason=not_reported、
-- 计数 0、时间 NULL、storage_revision 取序列下一个值）。
-- 约束先以 NOT VALID 建立（不对存量行回填校验、新写入立即受约束），随后在
-- $validate_dependency_storage$ 里逐个尝试 VALIDATE CONSTRAINT：存量行干净则当场闭合；
-- 若半部署遗留或修列后被默认值填成 not_reported 的旧行不满足 CHECK，只打 NOTICE
-- 并保持 NOT VALID，脚本不因「存量行不满足」整体回滚（实测踩过
-- ck_dependency_status_storage_valid）。清洗脏行后重跑本文件即可自动闭合。
--
-- 执行（由部署侧显式授权后执行，Agent 不代跑生产库）：
--   psql "$DFC_DSN_SUPERUSER" -v ON_ERROR_STOP=1 -f deploy/pg/dfc_dependency_storage.sql
-- 需要用该表 owner（或超级用户）执行：ALTER TABLE / COMMENT ON 都是 owner 权限；
-- 生产应用建议在维护窗口，且先确认 `\d public.dfc_dependency_status` 存在。
-- 锁与耗时：ADD COLUMN 的常量默认值（'unknown'/'not_reported'/0）是纯元数据操作；
-- `storage_revision DEFAULT nextval(...)` 是易变默认值，PostgreSQL 会因此重写该表一次
-- ——本表每个组件一行（当前个位数），重写代价可忽略。
-- 校验（括号必须显式，否则 OR/AND 优先级会把别表的列也选出来）：
--   SELECT column_name, data_type, is_nullable, column_default
--     FROM information_schema.columns
--    WHERE table_schema = 'public' AND table_name = 'dfc_dependency_status'
--      AND (column_name LIKE 'storage\_%'
--           OR column_name IN ('attempt_id', 'producer', 'producer_generation',
--                              'producer_seq', 'attempt_count', 'success_count'))
--    ORDER BY column_name;
--   预期 14 行；再核对约束（预期 6 条，干净库上 convalidated 全为 true）：
--   SELECT conname, convalidated FROM pg_catalog.pg_constraint
--    WHERE conrelid = 'public.dfc_dependency_status'::regclass
--      AND conname LIKE 'ck\_dependency\_status\_%';
--
-- 权限：`dfc_monitor` 对 `public.dfc_dependency_status` 是表级
-- SELECT/INSERT/UPDATE（见 dfc_monitor_role.sql），加列不需要重新授权；
-- 新列默认值用到 `public.dfc_dependency_status_revision_seq`，该序列的 USAGE 已授予。
--
-- 回滚：本迁移只加列/加约束/加注释，回滚即 `ALTER TABLE ... DROP COLUMN`
-- （会丢容量事实）或 `DROP CONSTRAINT`；不需要恢复数据，但重跑前请评估
-- 生产者 monitor 的写入是否已停（未停时删列会让其 INSERT 报列不存在）。

BEGIN;

-- 表必须已由 base.sql/delta.sql 建好：缺表时给出可读错误，而不是让 ALTER 抛
-- 'relation does not exist' 后由 ON_ERROR_STOP 静默截断后续语句。
DO $guard_dependency_storage$
BEGIN
    IF to_regclass('public.dfc_dependency_status') IS NULL THEN
        RAISE EXCEPTION
            'public.dfc_dependency_status 不存在：先应用 base.sql 与 delta.sql 建表，再跑本增量';
    END IF;
END
$guard_dependency_storage$;

-- storage_revision 的默认值引用该序列；存量库若由旧版 base.sql 建表可能没有它，
-- 这里自立创建（与 delta.sql:214 同口径）。
CREATE SEQUENCE IF NOT EXISTS public.dfc_dependency_status_revision_seq;

ALTER TABLE public.dfc_dependency_status
    ADD COLUMN IF NOT EXISTS attempt_id text,
    ADD COLUMN IF NOT EXISTS producer text,
    ADD COLUMN IF NOT EXISTS producer_generation bigint,
    ADD COLUMN IF NOT EXISTS producer_seq bigint,
    ADD COLUMN IF NOT EXISTS attempt_count bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS success_count bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS storage_bytes bigint,
    ADD COLUMN IF NOT EXISTS storage_checked_at timestamp with time zone,
    ADD COLUMN IF NOT EXISTS storage_received_at timestamp with time zone,
    ADD COLUMN IF NOT EXISTS storage_quality text NOT NULL DEFAULT 'unknown',
    ADD COLUMN IF NOT EXISTS storage_reason text NOT NULL DEFAULT 'not_reported',
    ADD COLUMN IF NOT EXISTS storage_revision bigint
        DEFAULT nextval('public.dfc_dependency_status_revision_seq'),
    ADD COLUMN IF NOT EXISTS storage_attempt_id text,
    ADD COLUMN IF NOT EXISTS storage_seq bigint;

DO $ck_dependency_storage$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_quality'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_quality
            CHECK (storage_quality IN ('valid', 'unknown')) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_reason'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_reason
            CHECK (storage_reason IN ('ok', 'not_reported', 'probe_failed',
                                      'stale', 'invalid_evidence')) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_valid'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_valid
            CHECK (storage_quality <> 'valid'
                   OR (storage_reason = 'ok'
                       AND storage_checked_at IS NOT NULL
                       AND storage_bytes IS NOT NULL
                       AND storage_bytes >= 0)) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_unknown_reason'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_unknown_reason
            CHECK (storage_quality <> 'unknown'
                   OR storage_reason IN ('not_reported', 'probe_failed',
                                         'stale', 'invalid_evidence')) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_revision_positive'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_revision_positive
            CHECK (storage_revision IS NULL OR storage_revision > 0) NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_attempt_counts'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_attempt_counts
            CHECK (attempt_count >= 0 AND success_count >= 0
                   AND success_count <= attempt_count) NOT VALID;
    END IF;
END
$ck_dependency_storage$;

-- 上一步一律以 NOT VALID 建约束：存量库里可能存在半部署遗留、或修列后被 NOT NULL
-- 默认值填成 'not_reported' 的旧行，直接 ADD CONSTRAINT 会因「存量行不满足」整脚本
-- 回滚（本增量出现过：ck_dependency_status_storage_valid）。NOT VALID 对既有行不回填
-- 校验、但新写入与 UPDATE 立刻受约束，所以读侧安全边界不降级。存量行是否可信由这里
-- 逐个尝试校验，失败只报 NOTICE + 指明明细，不让部署整脚本失败。
DO $validate_dependency_storage$
DECLARE
    cname text;
BEGIN
    FOREACH cname IN ARRAY ARRAY[
        'ck_dependency_status_storage_quality',
        'ck_dependency_status_storage_reason',
        'ck_dependency_status_storage_valid',
        'ck_dependency_status_storage_unknown_reason',
        'ck_dependency_status_storage_revision_positive',
        'ck_dependency_status_attempt_counts'
    ] LOOP
        IF EXISTS (
            SELECT 1 FROM pg_catalog.pg_constraint
             WHERE conname = cname
               AND conrelid = 'public.dfc_dependency_status'::regclass
               AND NOT convalidated
        ) THEN
            BEGIN
                EXECUTE format(
                    'ALTER TABLE public.dfc_dependency_status VALIDATE CONSTRAINT %I',
                    cname);
                RAISE NOTICE '约束 % 已校验存量行', cname;
            EXCEPTION WHEN others THEN
                RAISE NOTICE
                    '约束 % 保持 NOT VALID：存量行不满足（%）。新写入已受约束；清洗该行后手工执行 ALTER TABLE public.dfc_dependency_status VALIDATE CONSTRAINT % 即可闭合',
                    cname, SQLERRM, cname;
            END;
        END IF;
    END LOOP;
END
$validate_dependency_storage$;

-- 列注释与 delta.sql:1503-1530 同文（COMMENT 可重放）。
COMMENT ON COLUMN public.dfc_dependency_status.attempt_id IS
    '最近一次被接受的尝试身份（探测前冻结）；同身份同事实重投返回原修订、不改 received_at 与计数，同身份异事实拒绝';
COMMENT ON COLUMN public.dfc_dependency_status.producer IS
    '写入这条事实的受限生产者实例（monitor@host:pid#随机后缀，进程重启即变）';
COMMENT ON COLUMN public.dfc_dependency_status.producer_generation IS
    '生产者代次：实例切换时 +1（旧代次迟到尝试不覆盖当前事实），新实例先读本行再决定代次';
COMMENT ON COLUMN public.dfc_dependency_status.producer_seq IS
    '同代次内单调尝试序号：必须严格大于库中值才接受，重投与迟到序号一律不覆盖';
COMMENT ON COLUMN public.dfc_dependency_status.attempt_count IS
    '被接受的完成尝试累计次数（含失败）；同身份重投不计数';
COMMENT ON COLUMN public.dfc_dependency_status.success_count IS
    '其中成功的次数；与 last_success_at 一起支撑「已证实从未成功」的判定';
COMMENT ON COLUMN public.dfc_dependency_status.storage_bytes IS
    '当前登记控制数据库 pg_database_size(current_database()) 字节数；未采集/失败/过期均为 NULL，不以 0 补值';
COMMENT ON COLUMN public.dfc_dependency_status.storage_checked_at IS
    '最近一次容量采集尝试时刻（失败也推进）；读侧据此判定 >180s 陈旧';
COMMENT ON COLUMN public.dfc_dependency_status.storage_received_at IS
    '容量事实的控制面持久接收时刻（库侧 now()，与本次尝试同一事务）';
COMMENT ON COLUMN public.dfc_dependency_status.storage_quality IS
    '容量证据质量：valid 才允许回传数字，其余一律 unknown 且 storage_bytes 为 NULL';
COMMENT ON COLUMN public.dfc_dependency_status.storage_reason IS
    '容量原因闭集：ok（成功）/not_reported（从未采集）/probe_failed（采集失败）/stale（过期）/invalid_evidence（缺可信时间）';
COMMENT ON COLUMN public.dfc_dependency_status.storage_revision IS
    '容量事实自己的修订：每次被接受的尝试（含失败）推进，与 evidence_revision 共用同一序列以保证聚合 snapshot_revision 单调';
COMMENT ON COLUMN public.dfc_dependency_status.storage_attempt_id IS
    '容量事实的尝试身份（与基本连接探测同一次尝试，但独立记录以避免两者互相冒充）';
COMMENT ON COLUMN public.dfc_dependency_status.storage_seq IS
    '容量事实的单调序号（同代次必须严格递增，迟到者不覆盖）';

COMMIT;
