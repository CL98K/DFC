-- 数织云 DFC 目标结构增量。
-- base.sql 是全新初始化基线（历史迁移最终态快照，仅表结构、无数据）；
-- 本文件把它收敛到设计目标：取消旧授权矩阵与目录树，落 16 模块布尔访问、
-- 单层业务分类、共享引用准入与 DCG 版本目录。只服务全新初始化，不做历史迁移/回填/双写。

BEGIN;

-- base.sql 开头把 search_path 置空（pg_dump 的写法），对象名一律显式限定；
-- 这里先恢复，避免后续未限定名的语句静默落空。
SELECT pg_catalog.set_config('search_path', 'public', false);

-- 1. 取消目标不存在的历史对象：旧动作矩阵、多级目录树。
DROP TABLE IF EXISTS public.dfc_perm;
DROP TABLE IF EXISTS public.dfc_asset_folder CASCADE;

-- 2. 角色只存 17 个模块的布尔访问；未配置即 false，未知模块拒绝。
--    §9.17.1 新增第 17 个平台模块 `service_log`（首版仅 SUPER，见 perm.RESERVED_MODULES）。
CREATE TABLE public.dfc_role_module (
    role_key text NOT NULL REFERENCES public.dfc_role(key) ON DELETE CASCADE,
    module_id text NOT NULL,
    allowed boolean DEFAULT false NOT NULL,
    CONSTRAINT dfc_role_module_pkey PRIMARY KEY (role_key, module_id),
    CONSTRAINT ck_role_module_id CHECK (module_id IN (
        'datasource', 'model', 'operator', 'lineage', 'resource', 'flow',
        'execution_log', 'runtime_monitor',
        'overview', 'bus', 'node', 'alert', 'workspace', 'identity', 'audit', 'settings',
        'service_log'
    ))
);

COMMENT ON TABLE public.dfc_role_module IS '角色 × 17 模块的布尔访问矩阵（契约 §9.9.1 / §9.17.1）；空间内动作另存 dfc_workspace_member.module_actions';

-- 3. 业务分类：目录即标签，单层、无父子、每资产恰一个。
CREATE TABLE public.dfc_asset_classification (
    id text NOT NULL,
    workspace_id text NOT NULL REFERENCES public.dfc_workspace(id),
    name text NOT NULL,
    shared boolean DEFAULT false NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_by text,
    updated_at timestamp with time zone,
    CONSTRAINT dfc_asset_classification_pkey PRIMARY KEY (id),
    CONSTRAINT uq_asset_classification_workspace UNIQUE (workspace_id, id),
    CONSTRAINT uq_asset_classification_name UNIQUE (workspace_id, name),
    CONSTRAINT ck_asset_classification_name CHECK (btrim(name) <> '')
);

COMMENT ON TABLE public.dfc_asset_classification IS '业务空间内单层分类；shared 表示该分类下 published 资产可被跨空间固定引用看到';

-- 4. 资产头：folder_id 改名 category_id，外键改指业务分类，分类必填。
ALTER TABLE public.dfc_datasource RENAME COLUMN folder_id TO category_id;
ALTER TABLE public.dfc_file_input RENAME COLUMN folder_id TO category_id;
ALTER TABLE public.dfc_flow RENAME COLUMN folder_id TO category_id;
ALTER TABLE public.dfc_model RENAME COLUMN folder_id TO category_id;
ALTER TABLE public.dfc_operator RENAME COLUMN folder_id TO category_id;
ALTER TABLE public.dfc_resource RENAME COLUMN folder_id TO category_id;

ALTER TABLE public.dfc_operator DROP COLUMN category;
ALTER TABLE public.dfc_operator ALTER COLUMN workspace_id DROP DEFAULT;

ALTER TABLE public.dfc_datasource ADD CONSTRAINT fk_datasource_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);
ALTER TABLE public.dfc_file_input ADD CONSTRAINT fk_file_input_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);
ALTER TABLE public.dfc_flow ADD CONSTRAINT fk_flow_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);
ALTER TABLE public.dfc_model ADD CONSTRAINT fk_model_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);
ALTER TABLE public.dfc_operator ADD CONSTRAINT fk_operator_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);
ALTER TABLE public.dfc_resource ADD CONSTRAINT fk_resource_classification
    FOREIGN KEY (workspace_id, category_id) REFERENCES public.dfc_asset_classification(workspace_id, id);

ALTER TABLE public.dfc_datasource ALTER COLUMN category_id SET NOT NULL;
ALTER TABLE public.dfc_file_input ALTER COLUMN category_id SET NOT NULL;
ALTER TABLE public.dfc_flow ALTER COLUMN category_id SET NOT NULL;
ALTER TABLE public.dfc_model ALTER COLUMN category_id SET NOT NULL;
ALTER TABLE public.dfc_operator ALTER COLUMN category_id SET NOT NULL;
ALTER TABLE public.dfc_resource ALTER COLUMN category_id SET NOT NULL;

CREATE INDEX idx_datasource_category ON public.dfc_datasource USING btree (workspace_id, category_id);
CREATE INDEX idx_file_input_category ON public.dfc_file_input USING btree (workspace_id, category_id);
CREATE INDEX idx_flow_category ON public.dfc_flow USING btree (workspace_id, category_id);
CREATE INDEX idx_model_category ON public.dfc_model USING btree (workspace_id, category_id);
CREATE INDEX idx_operator_category ON public.dfc_operator USING btree (workspace_id, category_id);
CREATE INDEX idx_resource_category ON public.dfc_resource USING btree (workspace_id, category_id);

-- 5. 业务空间：八方向必选、module_type 区分真实业务空间与内置 common 空间，取消默认空间。
ALTER TABLE public.dfc_workspace DROP CONSTRAINT ck_workspace_direction;
ALTER TABLE public.dfc_workspace ALTER COLUMN direction DROP DEFAULT;
ALTER TABLE public.dfc_workspace ADD CONSTRAINT ck_workspace_direction
    CHECK (direction IN ('datasource', 'model', 'operator', 'lineage', 'resource', 'flow', 'execution_log', 'runtime_monitor'));

ALTER TABLE public.dfc_workspace ADD COLUMN module_type text DEFAULT 'business' NOT NULL;
ALTER TABLE public.dfc_workspace ALTER COLUMN module_type DROP DEFAULT;
ALTER TABLE public.dfc_workspace ADD CONSTRAINT ck_workspace_module_type CHECK (
    (module_type = 'common' AND id = 'ws_operator_builtin' AND direction = 'operator')
    OR (module_type = 'business' AND id <> 'ws_operator_builtin')
);

COMMENT ON COLUMN public.dfc_workspace.direction IS '创建时确定的业务方向，创建后不可改；lineage/execution_log/runtime_monitor 只是视图入口，不持有独立资产';
COMMENT ON COLUMN public.dfc_workspace.module_type IS 'business=用户业务空间；common=唯一真实内置空间 ws_operator_builtin';

-- 6. 空间成员：逐模块动作集合。缺键或空数组即不授权。
ALTER TABLE public.dfc_workspace_member ADD COLUMN module_actions jsonb DEFAULT '{}'::jsonb NOT NULL;
ALTER TABLE public.dfc_workspace_member ADD CONSTRAINT ck_workspace_member_module_actions
    CHECK (jsonb_typeof(module_actions) = 'object');

COMMENT ON COLUMN public.dfc_workspace_member.module_actions IS '键为 8 个业务模块 ID，值为该模块动作短名数组（契约 §9.9.1）；动作互不隐含';

-- 7. 跨空间固定版本引用：准入方式与源契约摘要。
ALTER TABLE public.dfc_workspace_reference ADD COLUMN admission text;
ALTER TABLE public.dfc_workspace_reference ADD COLUMN source_contract_hash text;
ALTER TABLE public.dfc_workspace_reference ALTER COLUMN admission SET NOT NULL;
ALTER TABLE public.dfc_workspace_reference ALTER COLUMN source_contract_hash SET NOT NULL;
ALTER TABLE public.dfc_workspace_reference ADD CONSTRAINT ck_workspace_reference_admission
    CHECK (admission IN ('source_member', 'classification_shared', 'super'));
ALTER TABLE public.dfc_workspace_reference ADD CONSTRAINT ck_workspace_reference_contract_hash
    CHECK (source_contract_hash ~ '^[0-9a-f]{64}$');

-- 引用状态的第三种取值：源资产被逻辑删除后，删除事务把既有 active 引用改成
-- `invalid` 墓碑（契约 :1665「将普通业务引用置 invalid」）。`revoked` 只表示
-- 目标空间主动撤销，两者在解析侧同属「不可再用」，但语义与审计不能混。
ALTER TABLE public.dfc_workspace_reference DROP CONSTRAINT IF EXISTS dfc_workspace_reference_state_check;
ALTER TABLE public.dfc_workspace_reference ADD CONSTRAINT dfc_workspace_reference_state_check
    CHECK (state IN ('active', 'revoked', 'invalid'));

-- 8. DCG 函数版本目录：签名、实现、环境摘要与测试报告同版本冻结。
CREATE TABLE public.dfc_dcg_function_version (
    op text NOT NULL REFERENCES public.dfc_operator(op),
    version integer NOT NULL,
    callable_name text NOT NULL,
    registry_version text NOT NULL,
    registry_sha256 text NOT NULL,
    implementation_qualname text NOT NULL,
    implementation_sha256 text NOT NULL,
    signature_spec jsonb NOT NULL,
    semantic_spec jsonb NOT NULL,
    environment_sha256 text NOT NULL,
    status text DEFAULT 'draft' NOT NULL,
    test_report jsonb DEFAULT '{"reports": {}}'::jsonb NOT NULL,
    published_test_id text,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_dcg_function_version_pkey PRIMARY KEY (op, version),
    CONSTRAINT ck_dcg_version_positive CHECK (version > 0),
    CONSTRAINT ck_dcg_status CHECK (status IN ('draft', 'tested', 'published', 'offline')),
    CONSTRAINT ck_dcg_registry_sha CHECK (registry_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_dcg_impl_sha CHECK (implementation_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_dcg_env_sha CHECK (environment_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE UNIQUE INDEX uq_dcg_registry_binding
    ON public.dfc_dcg_function_version USING btree (registry_version, registry_sha256, callable_name);

COMMENT ON TABLE public.dfc_dcg_function_version IS 'DCG 算子不可变版本；更新实现恒新建版本，已冻结调用不换版本';

-- 9. 组件状态（契约 §9.17.4）：每个组件只存「当前最新安全事实」+ 证据修订，不存时间序列。
--    scope='service' 是本机五个控制服务（node_id 为空）；scope='node' 是 NODE 的
--    worker/report/nats 三项（node_id 必填）。observed_at 是采集/上报声称的观测时刻，
--    received_at 是控制面接收时刻，last_seen_at 只是「最近一次可信观测」的水位——
--    它不冒充当前状态（陈旧时 quality=unknown 并保留它，不续期）。
CREATE SEQUENCE public.dfc_component_status_revision_seq AS bigint START WITH 1 INCREMENT BY 1;

CREATE TABLE public.dfc_component_status (
    scope text NOT NULL,
    component text NOT NULL,
    node_id text,
    instance_id text,
    liveness text NOT NULL,
    readiness text NOT NULL,
    observed_at timestamp with time zone,
    received_at timestamp with time zone NOT NULL,
    last_seen_at timestamp with time zone,
    evidence_source text NOT NULL,
    quality text NOT NULL,
    quality_reason text,
    reason_code text,
    source_boot_id text,
    source_seq bigint,
    evidence_revision bigint DEFAULT nextval('public.dfc_component_status_revision_seq') NOT NULL,
    CONSTRAINT ck_component_status_scope CHECK (scope IN ('service', 'node')),
    CONSTRAINT ck_component_status_node_id CHECK (
        (scope = 'node' AND node_id IS NOT NULL) OR (scope = 'service' AND node_id IS NULL)
    ),
    CONSTRAINT ck_component_status_liveness CHECK (liveness IN ('alive', 'exited', 'unknown')),
    CONSTRAINT ck_component_status_readiness CHECK (readiness IN ('ready', 'not_ready', 'unknown')),
    CONSTRAINT ck_component_status_quality CHECK (quality IN ('valid', 'unknown')),
    -- 没有观测时刻就没有「当前事实」；quality=valid 必须带时间，unknown 必须带原因（§9.17.4）。
    CONSTRAINT ck_component_status_valid_time CHECK (quality <> 'valid' OR observed_at IS NOT NULL),
    CONSTRAINT ck_component_status_unknown_reason CHECK (quality <> 'unknown' OR quality_reason IS NOT NULL),
    CONSTRAINT ck_component_status_revision_positive CHECK (evidence_revision > 0),
    CONSTRAINT ck_component_status_seq_positive CHECK (source_seq IS NULL OR source_seq > 0)
);

CREATE UNIQUE INDEX uq_component_status_service
    ON public.dfc_component_status USING btree (component) WHERE scope = 'service';

CREATE UNIQUE INDEX uq_component_status_node
    ON public.dfc_component_status USING btree (node_id, component) WHERE scope = 'node';

COMMENT ON TABLE public.dfc_component_status IS
    '组件最新安全事实（契约 §9.17.4）：每组件一行，evidence_revision 单调递增；不存时间序列';
COMMENT ON COLUMN public.dfc_component_status.evidence_revision IS
    '证据修订号：任何一行被新证据覆盖时递增，聚合端点用它给出 snapshot_revision';
COMMENT ON COLUMN public.dfc_component_status.last_seen_at IS
    '最近一次可信观测时刻水位；只在 quality=valid 时推进，陈旧时保留但不冒充当前状态';
COMMENT ON COLUMN public.dfc_component_status.source_boot_id IS
    'NODE 上报来源实例（boot_id）；与 source_seq 一起防旧实例迟报覆盖当前实例';
COMMENT ON COLUMN public.dfc_component_status.source_seq IS
    'NODE 上报序列（report_seq）；同 boot 必须递增，换 boot 只接受 seq=1';

--
-- 10. 依赖组件存活状态（设计缺口：契约 §9.17 目前只有五个控制服务 + readiness.dependencies）
--
-- 口径同 dfc_component_status：只保留最近一次安全事实 + 证据版本，不存时间序列；
-- 探测失败只把 liveness/readiness/quality 置 unknown 并写 quality_reason，
-- checked_at 更新为本次尝试时刻、last_success_at 保留上一次成功时刻，不冒充当前。
-- 老库用 IF NOT EXISTS 补建/补列。
CREATE SEQUENCE IF NOT EXISTS public.dfc_dependency_status_revision_seq
    AS bigint
    START WITH 1
    INCREMENT BY 1;

CREATE TABLE IF NOT EXISTS public.dfc_dependency_status (
    component text NOT NULL,
    liveness text NOT NULL,
    readiness text NOT NULL,
    checked_at timestamp with time zone,
    last_success_at timestamp with time zone,
    received_at timestamp with time zone NOT NULL,
    evidence_source text NOT NULL,
    quality text NOT NULL,
    quality_reason text,
    evidence_revision bigint DEFAULT nextval('public.dfc_dependency_status_revision_seq') NOT NULL,
    CONSTRAINT dfc_dependency_status_pkey PRIMARY KEY (component),
    CONSTRAINT ck_dependency_status_liveness CHECK (liveness IN ('alive', 'exited', 'unknown')),
    CONSTRAINT ck_dependency_status_readiness CHECK (readiness IN ('ready', 'not_ready', 'unknown')),
    CONSTRAINT ck_dependency_status_quality CHECK (quality IN ('valid', 'unknown')),
    CONSTRAINT ck_dependency_status_valid_time CHECK (quality <> 'valid' OR checked_at IS NOT NULL),
    CONSTRAINT ck_dependency_status_unknown_reason CHECK (quality <> 'unknown' OR quality_reason IS NOT NULL),
    CONSTRAINT ck_dependency_status_revision_positive CHECK (evidence_revision > 0)
);

COMMENT ON TABLE public.dfc_dependency_status IS
    '依赖组件（如 PostgreSQL）存活状态：只保留最近一次安全事实 + 证据版本，不存时间序列（设计缺口，待并入契约 §9.17）';
COMMENT ON COLUMN public.dfc_dependency_status.checked_at IS
    '最近一次探测成功时刻；探测失败时保留旧值，不冒充当前状态';
COMMENT ON COLUMN public.dfc_dependency_status.quality_reason IS
    'quality=unknown 时说明原因（探测失败/未探测），quality=valid 时为 NULL';

-- 空间列表展示「最近修改时间」：老库补列；新库由 base.sql 直接带上。
ALTER TABLE public.dfc_workspace
    ADD COLUMN IF NOT EXISTS updated_at timestamp with time zone DEFAULT now() NOT NULL;

--
-- 11. 依赖状态区分「最近尝试」与「上次成功」（2026-12-03 设计裁决）
--
-- checked_at 改为「最近一次探测尝试时刻（成功或失败都更新）」；last_success_at 记录
-- 最近一次成功时刻，失败时保留旧值，首次即失败为 NULL。老库由 base.sql 建的新库
-- 已带该列；这里给存量库补列并覆写旧注释（旧注释写的是「失败保留 checked_at」，语义相反）。
ALTER TABLE public.dfc_dependency_status
    ADD COLUMN IF NOT EXISTS last_success_at timestamp with time zone;

COMMENT ON COLUMN public.dfc_dependency_status.checked_at IS
    '最近一次探测尝试时刻（成功或失败都更新）；失败不冒充当前状态';
COMMENT ON COLUMN public.dfc_dependency_status.last_success_at IS
    '最近一次探测成功时刻；失败时保留旧值，首次即失败时为 NULL';

--
-- 12. 平台健康告警（state_domain = platform_health）的数据库强制边界
--     （2026-12-03 裁决：接口契约 §9.15 第 1944 行；可观测性 §6.3 第 106、182 行）
--
-- 契约要求：唯一身份 = (state_domain, scope, target_kind, target_id, rule_id,
-- "condition") 六元组，只对 active 行成立；「应用层声称只写 platform_health，
-- 不代替数据库隔离」。monitor 仍是唯一可信写者，但不再持有 dfc_alert 的表权限：
-- 它只能 EXECUTE 下面的 SECURITY DEFINER 函数，由函数开立/续写/收口平台健康段，
-- 不读业务告警、不改 ACK、不 DELETE。本文件只服务全新初始化与测试库重建；
-- 生产库迁移由部署侧另行执行（本次任务未授权改生产库）。
--
-- 规则登记（与 dfc/cli/monitor.py 的 PLATFORM_RULES、dfc/services/system/alerts.py
-- 的闭集一一对应；改规则集合/语义时三处同时升 version，旧段不被新规则复用）：
--   dependency_unavailable           dependency        fault               {unavailable}
--   dependency_unobserved            dependency        observation_unknown {unknown}
--   control_service_abnormal_exit    control_service   fault               {abnormal_exit}
--   control_service_start_failed     control_service   fault               {start_failed}
--   node_component_unavailable       node_component    fault               {unavailable}
--   node_component_unobserved        node_component    observation_unknown {unknown}
--
-- 2026-12-04 扩展（task-60）：target_kind 闭集新增 node_component，target_id 形如
-- node_component.<node_id>.<component>（component ∈ worker/report/nats），role 恒 NULL。
-- 组件异常退出是节点局部故障，不等于节点离线（节点离线由 node.offline 承载，
-- 可观测性 §6.3 口径）。存量库的约束扩容见 12.2.1；函数分支见 12.5。
--
-- 2026-12-05 扩展（audit S-17）：补齐 §6.3 首版缺省规则的四类目标（target_kind
-- 闭集本已含 identity/backup_chain/broker/host_budget/sampler，缺的是规则登记）：
--   identity_invalid                 identity      fault               {identity_invalid}
--   identity_unobserved              identity      observation_unknown {unknown}
--   backup_chain_invalid             backup_chain  fault               {chain_invalid}
--   backup_chain_unobserved          backup_chain  observation_unknown {unknown}
--   host_budget_exceeded             host_budget   fault               {budget_exceeded}
--   host_budget_hard_exceeded        host_budget   fault               {budget_exceeded}
--   host_budget_unobserved           host_budget   observation_unknown {unknown}
--   sampler_unobserved               sampler       observation_unknown {unknown}
-- target_id 由调用方登记：identity.<node_id> / host_budget.<node_id>.exec_slots /
-- sampler.<node_id>.<channel>（channel ∈ dependency_probe/node_component_scan/
-- platform_facts）/ backup_chain.primary；role 恒 NULL。规则集合变化使
-- PLATFORM_RULE_VERSION / PLATFORM_MONITORING_REVISION 升到 2（旧段按 monitoring_ended
-- 收口，不在新代次里被复用）。
--
-- 2026-12-06 扩展（差异文档第 42 条 / 可观测性 §6.3 第 5 行「broker 预算」）：
-- broker 连接仍然没有可信事实源，但「Python 规则登记 / 库内白名单 / 受限入口核验」
-- 三处必须就位；能力未部署时只暴露监测缺口，不伪造容量。新增三条规则，target 固定
-- 为唯一登记维度 broker.primary（不接受调用方给任意维度/单位）：
--   broker_budget_exceeded           broker        fault               {budget_exceeded}
--   broker_budget_hard_exceeded      broker        fault               {budget_exceeded}
--   broker_unobserved                broker        observation_unknown {unknown}
-- 只把 PLATFORM_RULE_VERSION 升到 3：monitor 侧还没有 broker 评估接线，规则登记之后
-- 也不会有新观测进库，因此不推进 PLATFORM_MONITORING_REVISION（既有 active 段不被
-- 强制收口，符合「代次变更不是恢复」）。§9.34 的「只登记 host_budget」缺口到此关闭。
--

-- 12.1 身份列。历史行与业务告警行为的这些列为 NULL（语义封闭，见 12.2 的 CHECK）。
ALTER TABLE public.dfc_alert
    ADD COLUMN IF NOT EXISTS state_domain text,
    ADD COLUMN IF NOT EXISTS target_kind text,
    ADD COLUMN IF NOT EXISTS target_id text,
    ADD COLUMN IF NOT EXISTS rule_id text,
    ADD COLUMN IF NOT EXISTS rule_version integer,
    ADD COLUMN IF NOT EXISTS "condition" text,
    ADD COLUMN IF NOT EXISTS observed_state text,
    ADD COLUMN IF NOT EXISTS monitoring_revision integer;

COMMENT ON COLUMN public.dfc_alert.state_domain IS
    '告警状态域；platform_health 表示平台健康告警（契约 §9.15）。历史行/业务告警为 NULL';
COMMENT ON COLUMN public.dfc_alert.target_kind IS
    '平台目标类别闭集 dependency/control_service/node_component/identity/backup_chain/broker/host_budget/sampler；非 platform_health 为 NULL';
COMMENT ON COLUMN public.dfc_alert.target_id IS
    '不透明登记 ID（不是 DSN/主机名/端口），platform_health 行必填';
COMMENT ON COLUMN public.dfc_alert.rule_id IS
    '登记的规则 ID（如 dependency_unavailable），platform_health 行必填且 type = platform.<rule_id>';
COMMENT ON COLUMN public.dfc_alert.rule_version IS
    '规则登记版本；进唯一身份，规则语义变更时 +1，旧段不复用';
COMMENT ON COLUMN public.dfc_alert."condition" IS
    '持续段的事实体：fault 或 observation_unknown；一段内固定，观测缺失用独立 rule_id';
COMMENT ON COLUMN public.dfc_alert.observed_state IS
    '最近一次写入的观测状态闭集；恢复时写 healthy，收口另记 resolution_reason';
COMMENT ON COLUMN public.dfc_alert.monitoring_revision IS
    '观测规则代次；代次切换按 monitoring_ended 收口旧段，不算恢复';

-- 12.2 身份与闭集约束（按 conname 守卫，重放幂等）。CHECK 对非 platform_health 行
-- 一律为真或 NULL（历史行不受影响）。
DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_identity'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_identity CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR (scope IS NOT NULL AND target_kind IS NOT NULL AND target_id IS NOT NULL
                AND rule_id IS NOT NULL AND "condition" IS NOT NULL
                AND rule_version IS NOT NULL AND monitoring_revision IS NOT NULL)
        );
    END IF;
END
$ck$;

DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_target_kind'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_target_kind CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR target_kind IN ('dependency', 'control_service', 'node_component',
                               'identity', 'backup_chain', 'broker', 'host_budget',
                               'sampler')
        );
    END IF;
END
$ck$;

-- 12.2.1 存量库迁移：目标类别闭集扩容（2026-12-04，task-60）。
-- 12.2 只补「缺失」的约束，不会改已存在的定义；存量库的 ck_alert_platform_target_kind
-- 不认识 node_component，必须换约束。本段幂等：定义里已有 node_component 时不动。
-- 生产迁移：由部署侧单独摘出本段执行（本轮未授权改生产库），验证 SQL：
--   SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
--    WHERE conname = 'ck_alert_platform_target_kind';
DO $ck_migrate$
DECLARE
    v_def text;
BEGIN
    SELECT pg_get_constraintdef(c.oid) INTO v_def
      FROM pg_catalog.pg_constraint c
     WHERE c.conname = 'ck_alert_platform_target_kind'
       AND c.conrelid = 'public.dfc_alert'::regclass;
    IF v_def IS NOT NULL AND v_def NOT LIKE '%node_component%' THEN
        ALTER TABLE public.dfc_alert DROP CONSTRAINT ck_alert_platform_target_kind;
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_target_kind CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR target_kind IN ('dependency', 'control_service', 'node_component',
                               'identity', 'backup_chain', 'broker', 'host_budget',
                               'sampler')
        );
    END IF;
END
$ck_migrate$;

DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_condition'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_condition CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR "condition" IN ('fault', 'observation_unknown')
        );
    END IF;
END
$ck$;

DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_observed_state'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_observed_state CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR observed_state IN ('unavailable', 'not_ready', 'abnormal_exit',
                                  'start_failed', 'identity_invalid', 'chain_invalid',
                                  'budget_exceeded', 'sampling_failed', 'unknown', 'healthy')
        );
    END IF;
END
$ck$;

-- control_service 的 role 只能是四个控制角色；其他 target_kind 的 role 必须为空。
DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_role'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_role CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR (target_kind = 'control_service'
                AND role IN ('api', 'sched', 'resource', 'node')
                AND epoch IS NULL)
            OR (target_kind <> 'control_service' AND role IS NULL)
        );
    END IF;
END
$ck$;

-- 平台段不归属任何空间/流程/执行/节点（契约：scope=platform，workspace_id/execution_id 恒 null）。
DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_scope'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_scope CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR (scope = 'platform' AND workspace_id IS NULL AND flow_id IS NULL
                AND execution_id IS NULL AND step_id IS NULL AND node_id IS NULL)
        );
    END IF;
END
$ck$;

DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_type'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_type CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR type = 'platform.' || rule_id
        );
    END IF;
END
$ck$;

DO $ck$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_alert_platform_resource'
           AND conrelid = 'public.dfc_alert'::regclass
    ) THEN
        ALTER TABLE public.dfc_alert ADD CONSTRAINT ck_alert_platform_resource CHECK (
            state_domain IS DISTINCT FROM 'platform_health'
            OR (resource_kind = 'platform_health' AND resource_id = target_id)
        );
    END IF;
END
$ck$;

-- 12.3 六元身份的部分唯一约束：同一持续段至多一条 active（契约 §9.15 原话）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_alert_platform_health_active
    ON public.dfc_alert (state_domain, scope, target_kind, target_id, rule_id, "condition")
    WHERE (state_domain = 'platform_health' AND condition_state = 'active');

COMMENT ON INDEX public.uq_alert_platform_health_active IS
    'platform_health 的唯一身份约束：同一 (state_domain,scope,target_kind,target_id,rule_id,"condition") 至多一条 active 段；恢复后释放，可再开新段。见契约 §9.15';

-- 12.4 受限写者角色：不可登录，只拿 dfc_alert 的 SELECT/INSERT/UPDATE，供
-- SECURITY DEFINER 函数以 owner 身份落库。monitor 本身不再有任何表权限。
DO $role$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'dfc_alert_writer') THEN
        EXECUTE 'CREATE ROLE dfc_alert_writer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS';
    END IF;
END
$role$;

GRANT USAGE ON SCHEMA public TO dfc_alert_writer;
GRANT SELECT, INSERT, UPDATE ON public.dfc_alert TO dfc_alert_writer;

-- 12.5 平台健康告警的受限写入口（SECURITY DEFINER，search_path 固定，REVOKE PUBLIC）。
-- 只允许开立/续写/收口 platform_health 段：不读业务告警、不改 ACK、不 DELETE。
CREATE OR REPLACE FUNCTION public.dfc_platform_health_alert_write(
    p_rule_id text,
    p_rule_version integer,
    p_condition text,
    p_target_kind text,
    p_target_id text,
    p_control_role text,
    p_observed_state text,
    p_monitoring_revision integer,
    p_evidence_revision bigint,
    p_level text,
    p_title text,
    p_safe_message text,
    p_alert_id text,
    p_observed_at timestamp with time zone
) RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $fn$
DECLARE
    v_kind text;
    v_condition text;
    v_states text[];
    v_target text;
    v_role text := NULLIF(btrim(COALESCE(p_control_role, '')), '');
    v_healthy boolean := (p_observed_state = 'healthy');
    v_type text;
    v_active_id text;
    v_active_evidence jsonb;
    v_stored bigint := 0;
    v_revision bigint;
    v_occurrence integer := 0;
    v_evidence jsonb;
    v_now timestamp with time zone := COALESCE(p_observed_at, now());
    v_lock text;
BEGIN
    IF p_rule_id = 'dependency_unavailable' THEN
        v_kind := 'dependency';
        v_condition := 'fault';
        v_states := ARRAY['unavailable', 'healthy'];
        v_target := 'postgresql';
    ELSIF p_rule_id = 'dependency_unobserved' THEN
        v_kind := 'dependency';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
        v_target := 'postgresql';
    ELSIF p_rule_id = 'control_service_abnormal_exit' THEN
        v_kind := 'control_service';
        v_condition := 'fault';
        v_states := ARRAY['abnormal_exit', 'healthy'];
    ELSIF p_rule_id = 'control_service_start_failed' THEN
        v_kind := 'control_service';
        v_condition := 'fault';
        v_states := ARRAY['start_failed', 'healthy'];
    ELSIF p_rule_id = 'node_component_unavailable' THEN
        v_kind := 'node_component';
        v_condition := 'fault';
        v_states := ARRAY['unavailable', 'healthy'];
    ELSIF p_rule_id = 'node_component_unobserved' THEN
        v_kind := 'node_component';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'identity_invalid' THEN
        -- §6.3 第 3 行：权威撤销/到期或登记认证明确失败 → 立即 fault/critical。
        v_kind := 'identity';
        v_condition := 'fault';
        v_states := ARRAY['identity_invalid', 'healthy'];
    ELSIF p_rule_id = 'identity_unobserved' THEN
        -- 网络不可达等观测缺失：独立 unknown 规则，不冒充身份失效。
        v_kind := 'identity';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'backup_chain_invalid' THEN
        -- §6.3 第 4 行：RPO/保留目标不满足的可见后果（交给已登记 D05 检查宣布）。
        v_kind := 'backup_chain';
        v_condition := 'fault';
        v_states := ARRAY['chain_invalid', 'healthy'];
    ELSIF p_rule_id = 'backup_chain_unobserved' THEN
        v_kind := 'backup_chain';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'host_budget_exceeded' THEN
        -- §6.3 第 5 行：连续 3 次超限 → warning（计数由生产者冻结规则累计）。
        v_kind := 'host_budget';
        v_condition := 'fault';
        v_states := ARRAY['budget_exceeded', 'healthy'];
    ELSIF p_rule_id = 'host_budget_hard_exceeded' THEN
        -- 硬预算耗尽/明确写入拒绝 → 立即 critical。
        v_kind := 'host_budget';
        v_condition := 'fault';
        v_states := ARRAY['budget_exceeded', 'healthy'];
    ELSIF p_rule_id = 'host_budget_unobserved' THEN
        -- 计量缺失不当 0：独立 unknown 规则。
        v_kind := 'host_budget';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'broker_budget_exceeded' THEN
        -- §6.3 第 5 行：broker 预算同口径连续 3 次超限 → warning（次数由生产者
        -- 按冻结规则累计；跨单位/跨监测版本不拼次数）。
        v_kind := 'broker';
        v_condition := 'fault';
        v_states := ARRAY['budget_exceeded', 'healthy'];
    ELSIF p_rule_id = 'broker_budget_hard_exceeded' THEN
        -- 明确的写入拒绝或硬预算耗尽 → 立即 critical。
        v_kind := 'broker';
        v_condition := 'fault';
        v_states := ARRAY['budget_exceeded', 'healthy'];
    ELSIF p_rule_id = 'broker_unobserved' THEN
        -- 能力未部署或计量缺失不当 0：独立 unknown 规则，不冒充容量故障。
        v_kind := 'broker';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'sampler_unobserved' THEN
        -- §6.3 第 6 行：采样/监管通道无有效观测或连续 3 次已完成采样失败。
        v_kind := 'sampler';
        v_condition := 'observation_unknown';
        v_states := ARRAY['unknown', 'healthy'];
    ELSIF p_rule_id = 'service_log_capacity' THEN
        -- 契约 §21「满额 429 并限速安全告警」：spool 槽位耗尽属预算事实，
        -- 不冒充依赖故障；target 固定为唯一 spool 预算。
        v_kind := 'host_budget';
        v_condition := 'fault';
        v_states := ARRAY['budget_exceeded', 'healthy'];
        v_target := 'service_log.spool';
    ELSE
        RAISE EXCEPTION 'platform_health rule not registered: %', p_rule_id
            USING ERRCODE = '22023';
    END IF;

    IF v_role IS NOT NULL AND v_role NOT IN ('api', 'sched', 'resource', 'node') THEN
        RAISE EXCEPTION 'platform_health control role not registered: %', v_role
            USING ERRCODE = '22023';
    END IF;
    IF v_kind = 'dependency' THEN
        IF v_role IS NOT NULL THEN
            RAISE EXCEPTION 'dependency rule must not carry control role'
                USING ERRCODE = '22023';
        END IF;
        v_target := 'postgresql';
    ELSIF v_kind = 'control_service' THEN
        IF v_role IS NULL THEN
            RAISE EXCEPTION 'control_service rule requires control role'
                USING ERRCODE = '22023';
        END IF;
        v_target := 'control_service.' || v_role;
    ELSIF v_kind = 'node_component' THEN
        -- target 由调用方给出，但只接受登记形状；role 恒 NULL。
        IF v_role IS NOT NULL THEN
            RAISE EXCEPTION 'node_component rule must not carry control role'
                USING ERRCODE = '22023';
        END IF;
        IF p_target_id IS NULL
           OR p_target_id !~ '^node_component\.[a-z0-9][a-z0-9._:-]{0,95}\.(worker|report|nats)$' THEN
            RAISE EXCEPTION 'node_component target_id must match node_component.<node_id>.<component>'
                USING ERRCODE = '22023';
        END IF;
        v_target := p_target_id;
    ELSE
        -- host_budget / identity / backup_chain / sampler / broker：target 由调用方
        -- 给出，形状按「<kind>.<目标>」登记（唯一预算是 spool 容量与 broker 预算，
        -- target 固定），role 恒 NULL；不接受自由文本，避免同一目标被写成多个 id。
        IF v_role IS NOT NULL THEN
            RAISE EXCEPTION 'rule % must not carry control role', p_rule_id
                USING ERRCODE = '22023';
        END IF;
        IF p_rule_id = 'service_log_capacity' THEN
            v_target := 'service_log.spool';
        ELSIF p_rule_id IN ('broker_budget_exceeded', 'broker_budget_hard_exceeded',
                            'broker_unobserved') THEN
            -- 本部署只有一个受信 broker 预算维度；单位/阈值冻结在规则登记里，
            -- 库内不接受调用方自造维度（避免同一预算写成多个 target_id）。
            v_target := 'broker.primary';
        ELSIF p_target_id IS NULL
              OR p_target_id !~ '^(host_budget|identity|backup_chain|sampler|broker)\.[a-z0-9][a-z0-9._:-]{0,199}$' THEN
            RAISE EXCEPTION 'target_id for rule % must match <kind>.<registered target>', p_rule_id
                USING ERRCODE = '22023';
        ELSE
            v_target := p_target_id;
        END IF;
    END IF;

    IF p_target_kind IS DISTINCT FROM v_kind THEN
        RAISE EXCEPTION 'target_kind does not match rule %', p_rule_id
            USING ERRCODE = '22023';
    END IF;
    IF p_condition IS DISTINCT FROM v_condition THEN
        RAISE EXCEPTION 'condition does not match rule %', p_rule_id
            USING ERRCODE = '22023';
    END IF;
    IF p_target_id IS DISTINCT FROM v_target THEN
        RAISE EXCEPTION 'target_id is not the registered id for rule %', p_rule_id
            USING ERRCODE = '22023';
    END IF;
    IF p_target_id !~ '^[a-z0-9][a-z0-9._:-]{0,199}$' THEN
        RAISE EXCEPTION 'target_id must be an opaque registered token'
            USING ERRCODE = '22023';
    END IF;
    IF p_rule_version IS NULL OR p_rule_version < 1 THEN
        RAISE EXCEPTION 'rule_version must be >= 1' USING ERRCODE = '22023';
    END IF;
    IF p_monitoring_revision IS NULL OR p_monitoring_revision < 1 THEN
        RAISE EXCEPTION 'monitoring_revision must be >= 1' USING ERRCODE = '22023';
    END IF;
    IF p_observed_state IS NULL OR NOT (p_observed_state = ANY (v_states)) THEN
        RAISE EXCEPTION 'observed_state not accepted by rule %', p_rule_id
            USING ERRCODE = '22023';
    END IF;
    IF p_level IS NULL OR p_level NOT IN ('critical', 'warning', 'info') THEN
        RAISE EXCEPTION 'level must be critical/warning/info' USING ERRCODE = '22023';
    END IF;
    IF p_alert_id IS NULL OR p_alert_id !~ '^alert[0-9a-f]{12}$' THEN
        RAISE EXCEPTION 'alert id must match alert<12 hex>' USING ERRCODE = '22023';
    END IF;
    IF p_title IS NULL OR btrim(p_title) = '' OR p_safe_message IS NULL
       OR btrim(p_safe_message) = '' THEN
        RAISE EXCEPTION 'title and safe_message are required' USING ERRCODE = '22023';
    END IF;
    IF (COALESCE(p_title, '') || ' ' || COALESCE(p_safe_message, ''))
       ~* '(postgres(ql)?://|password[[:space:]]*=|host[[:space:]]*=)' THEN
        RAISE EXCEPTION 'title/safe_message must not carry DSN-shaped text'
            USING ERRCODE = '22023';
    END IF;
    IF p_evidence_revision IS NOT NULL AND p_evidence_revision < 0 THEN
        RAISE EXCEPTION 'evidence_revision must be >= 0' USING ERRCODE = '22023';
    END IF;

    v_type := 'platform.' || p_rule_id;
    v_lock := 'dfc_alert:platform_health:' || p_target_kind || ':' || p_target_id
              || ':' || p_rule_id || ':' || p_rule_version::text || ':'
              || p_monitoring_revision::text || ':' || COALESCE(v_role, '-');

    -- 事务级 advisory 锁只做协调，不替代唯一约束（契约原话）。
    PERFORM pg_advisory_xact_lock(hashtextextended(v_lock, 0));

    -- 12.5.1 代次切换：旧 monitoring_revision 的 active 段按 monitoring_ended 收口。
    UPDATE public.dfc_alert a
       SET condition_state = 'resolved',
           resolved_at = v_now,
           resolution_reason = 'monitoring_ended',
           revision = a.revision + 1,
           last_seen_at = v_now
     WHERE a.state_domain = 'platform_health'
       AND a.scope = 'platform'
       AND a.target_kind = p_target_kind
       AND a.target_id = p_target_id
       AND a.rule_id = p_rule_id
       -- 2026-12-05：旧段（含 rule_version 升级前的 v1 段）也收口；若只看 rule_version，
       -- 升版前的 active 段永远匹配不上新版本号，会在库里长期残留 active。
       AND a.monitoring_revision IS DISTINCT FROM p_monitoring_revision
       AND a.condition_state = 'active';

    SELECT a.id, a.evidence_json INTO v_active_id, v_active_evidence
      FROM public.dfc_alert a
     WHERE a.state_domain = 'platform_health'
       AND a.scope = 'platform'
       AND a.target_kind = p_target_kind
       AND a.target_id = p_target_id
       AND a.rule_id = p_rule_id
       AND a."condition" = p_condition
       AND a.monitoring_revision = p_monitoring_revision
       AND a.condition_state = 'active'
     ORDER BY a.ts DESC, a.id DESC
     LIMIT 1
       FOR UPDATE;

    IF v_active_id IS NOT NULL THEN
        v_stored := COALESCE((v_active_evidence ->> 'evidence_revision')::bigint, 0);
    END IF;

    IF v_healthy THEN
        IF v_active_id IS NULL THEN
            RETURN jsonb_build_object('action', 'none', 'id', NULL,
                                      'evidence_revision', NULL,
                                      'occurrence_count', 0);
        END IF;
        UPDATE public.dfc_alert a
           SET condition_state = 'resolved',
               resolved_at = v_now,
               resolution_reason = 'condition_recovered',
               revision = a.revision + 1,
               last_seen_at = v_now,
               observed_state = 'healthy',
               evidence_json = jsonb_set(
                   jsonb_set(COALESCE(a.evidence_json, '{}'::jsonb),
                             '{observed_state}', to_jsonb('healthy'::text), true),
                   '{evidence_revision}', to_jsonb(v_stored), true)
         WHERE a.id = v_active_id;
        RETURN jsonb_build_object('action', 'resolved', 'id', v_active_id,
                                  'evidence_revision', v_stored,
                                  'occurrence_count', NULL);
    END IF;

    -- 乱序旧证据 / 同修订重投：只推进 last_seen_at，不覆盖更新的观测，也不涨 occurrence。
    IF v_active_id IS NOT NULL AND p_evidence_revision IS NOT NULL
       AND p_evidence_revision <= v_stored THEN
        UPDATE public.dfc_alert a SET last_seen_at = v_now WHERE a.id = v_active_id;
        RETURN jsonb_build_object(
            'action', 'suppressed',
            'id', v_active_id,
            'evidence_revision', v_stored,
            'occurrence_count',
            COALESCE((v_active_evidence ->> 'occurrence_count')::integer, 0));
    END IF;

    -- 库内单调兜底：重启后本地计数归零、跨段重开也不写出倒退的修订号。
    v_revision := GREATEST(
        COALESCE(p_evidence_revision, 0),
        (SELECT COALESCE(MAX((a.evidence_json ->> 'evidence_revision')::bigint), 0) + 1
           FROM public.dfc_alert a
          WHERE a.resource_kind = 'platform_health'),
        v_stored + 1);
    v_occurrence := COALESCE((v_active_evidence ->> 'occurrence_count')::integer, 0) + 1;
    v_evidence := jsonb_build_object(
        'target_kind', p_target_kind,
        'target_id', p_target_id,
        'rule_id', p_rule_id,
        'rule_version', p_rule_version,
        'condition', p_condition,
        'observed_state', p_observed_state,
        'monitoring_revision', p_monitoring_revision,
        'evidence_revision', v_revision,
        'occurrence_count', v_occurrence);

    IF v_active_id IS NOT NULL THEN
        UPDATE public.dfc_alert a
           SET last_seen_at = v_now,
               revision = a.revision + 1,
               level = p_level,
               title = p_title,
               safe_message = p_safe_message,
               evidence_json = v_evidence,
               observed_state = p_observed_state
         WHERE a.id = v_active_id;
        RETURN jsonb_build_object('action', 'renewed', 'id', v_active_id,
                                  'evidence_revision', v_revision,
                                  'occurrence_count', v_occurrence);
    END IF;

    BEGIN
        INSERT INTO public.dfc_alert (
            id, level, type, title, target, ts, status, scope, component,
            role, epoch, resource_kind, resource_id, safe_message,
            evidence_json, condition_state, last_seen_at, revision,
            state_domain, target_kind, target_id, rule_id, rule_version,
            "condition", observed_state, monitoring_revision
        ) VALUES (
            p_alert_id, p_level, v_type, p_title, p_target_id, v_now, 'open',
            'platform', 'dfc-monitor', v_role, NULL, 'platform_health',
            p_target_id, p_safe_message, v_evidence, 'active', v_now, 1,
            'platform_health', p_target_kind, p_target_id, p_rule_id,
            p_rule_version, p_condition, p_observed_state,
            p_monitoring_revision
        );
        RETURN jsonb_build_object('action', 'created', 'id', p_alert_id,
                                  'evidence_revision', v_revision,
                                  'occurrence_count', v_occurrence);
    EXCEPTION WHEN unique_violation THEN
        -- 并发插入撞上同一身份：按契约「相同身份重读并核证据修订」，不建第二段。
        SELECT a.id, a.evidence_json INTO v_active_id, v_active_evidence
          FROM public.dfc_alert a
         WHERE a.state_domain = 'platform_health'
           AND a.scope = 'platform'
           AND a.target_kind = p_target_kind
           AND a.target_id = p_target_id
           AND a.rule_id = p_rule_id
           AND a."condition" = p_condition
           AND a.monitoring_revision = p_monitoring_revision
           AND a.condition_state = 'active'
         ORDER BY a.ts DESC, a.id DESC
         LIMIT 1
           FOR UPDATE;
        IF v_active_id IS NULL THEN
            RAISE;
        END IF;
        UPDATE public.dfc_alert a
           SET last_seen_at = v_now,
               revision = a.revision + 1,
               level = p_level,
               title = p_title,
               safe_message = p_safe_message,
               evidence_json = v_evidence,
               observed_state = p_observed_state
         WHERE a.id = v_active_id;
        RETURN jsonb_build_object('action', 'renewed', 'id', v_active_id,
                                  'evidence_revision', v_revision,
                                  'occurrence_count', v_occurrence);
    END;
END
$fn$;

COMMENT ON FUNCTION public.dfc_platform_health_alert_write(
    text, integer, text, text, text, text, text, integer, bigint, text, text, text, text,
    timestamp with time zone) IS
    '平台健康告警的唯一落库入口（SECURITY DEFINER）：按规则登记校验身份与闭集，开立/续写/收口 platform_health 段；不读业务告警、不改 ACK、不 DELETE。见契约 §9.15';

ALTER FUNCTION public.dfc_platform_health_alert_write(
    text, integer, text, text, text, text, text, integer, bigint, text, text, text, text,
    timestamp with time zone) OWNER TO dfc_alert_writer;

REVOKE ALL ON FUNCTION public.dfc_platform_health_alert_write(
    text, integer, text, text, text, text, text, integer, bigint, text, text, text, text,
    timestamp with time zone) FROM PUBLIC;

-- 部署侧创建的 dfc_monitor 角色：撤销表权限、只给 EXECUTE（角色不存在时跳过，
-- 由 deploy/pg/dfc_monitor_role.sql 在部署时建立并授权）。
DO $grant$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'dfc_monitor') THEN
        REVOKE ALL ON public.dfc_alert FROM dfc_monitor;
        EXECUTE 'GRANT EXECUTE ON FUNCTION public.dfc_platform_health_alert_write('
                'text, integer, text, text, text, text, text, integer, bigint, text, '
                'text, text, text, timestamp with time zone) TO dfc_monitor';
    END IF;
END
$grant$;

-- 13. 节点组件监测的持久协调面（设计裁决 2026-12-04，契约 §9.15 node_component）。
--
-- 裁决要求逐条对应到本节：
--   ① 每组件独立 monitoring_revision / 实例代次 / 证据游标 —— 13.1 的
--      dfc_component_monitor_state（主键含 target_id 与 rule_id，互不共享代次）；
--   ② report 只提交受限原始证据，预期外退出须 OS 监管证据 —— 判定在
--      dfc/services/monitor/components.py，库侧只接收 evidence_source 并拒绝未登记来源；
--   ③ 只有已持久、匹配组件/实例的维护意图才暂停 —— 13.3 dfc_component_monitor_intent；
--   ④ 连续 2 次新鲜正向就绪证据才解除 fault —— 13.1 positive_streak + 13.4 写入口；
--   ⑤ 单一受限协调写入入口 + 持久游标有界遍历（每轮 ≤200）—— 13.2 游标表、
--      13.4 dfc_component_monitor_next_page、13.5 dfc_component_monitor_write。
-- 时间序列仍不进库：这里只存「每组件当前最新协调事实」。

-- 13.1 每组件独立的监测代次、实例、证据游标与正向证据计数。
CREATE TABLE IF NOT EXISTS public.dfc_component_monitor_state (
    target_kind text NOT NULL,
    target_id text NOT NULL,
    rule_id text NOT NULL,
    monitoring_revision bigint NOT NULL DEFAULT 1,
    instance_id text,
    previous_instance_id text,
    instance_switch_evidence bigint,
    instance_switch_at timestamp with time zone,
    evidence_source text,
    evidence_revision bigint,
    observed_state text,
    positive_streak integer NOT NULL DEFAULT 0,
    last_evidence_at timestamp with time zone,
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT ck_component_monitor_state_kind
        CHECK (target_kind IN ('node_component')),
    CONSTRAINT ck_component_monitor_state_revision
        CHECK (monitoring_revision >= 1),
    CONSTRAINT ck_component_monitor_state_streak
        CHECK (positive_streak >= 0),
    CONSTRAINT ck_component_monitor_state_evidence
        CHECK (evidence_revision IS NULL OR evidence_revision >= 0),
    CONSTRAINT ck_component_monitor_state_observed
        CHECK (observed_state IS NULL
               OR observed_state IN ('unavailable', 'unknown', 'healthy', 'pending')),
    CONSTRAINT ck_component_monitor_state_source
        CHECK (evidence_source IS NULL
               OR evidence_source IN ('node_report', 'systemd', 'winsw',
                                      'servicectl', 'os_supervisor', 'none')),
    CONSTRAINT pk_component_monitor_state
        PRIMARY KEY (target_kind, target_id, rule_id)
);

COMMENT ON TABLE public.dfc_component_monitor_state IS
    '节点组件监测的每组件协调事实（代次/实例/证据游标/正向计数）；不存时间序列，一个组件一项。见契约 §9.15 裁决 ①④⑤';
COMMENT ON COLUMN public.dfc_component_monitor_state.monitoring_revision IS
    '该组件自己的监测代次：实例切换时 +1，旧代次的活动段按 monitoring_ended 收口；不与其它组件共享';
COMMENT ON COLUMN public.dfc_component_monitor_state.instance_id IS
    '当前受信实例身份（组件状态行的 instance_id）；旧实例迟到证据按 previous_instance_id 拒绝';
COMMENT ON COLUMN public.dfc_component_monitor_state.evidence_revision IS
    '已计入判定的最后一个 source 证据修订（dfc_component_status.evidence_revision）；同修订重投不再计数';
COMMENT ON COLUMN public.dfc_component_monitor_state.positive_streak IS
    '连续新鲜正向就绪证据计数：满 2 才允许解除 fault（裁决 ④）';

-- 13.2 协调器的持久游标：重启续扫，不依赖进程内字典。
CREATE TABLE IF NOT EXISTS public.dfc_component_monitor_cursor (
    scanner_id text NOT NULL,
    last_target_key text NOT NULL DEFAULT '',
    round_no bigint NOT NULL DEFAULT 0,
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT ck_component_monitor_cursor_key
        CHECK (length(last_target_key) <= 256),
    CONSTRAINT ck_component_monitor_cursor_round
        CHECK (round_no >= 0),
    CONSTRAINT pk_component_monitor_cursor PRIMARY KEY (scanner_id)
);

COMMENT ON TABLE public.dfc_component_monitor_cursor IS
    '节点组件监测的有界遍历游标（每轮 ≤200 目标，扫完回首）；持久化后重启不清零，见契约 §9.15 裁决 ⑤';

-- 13.3 已持久化的维护/排空意图：只有匹配组件（可再匹配实例）才暂停该组件的监测。
CREATE TABLE IF NOT EXISTS public.dfc_component_monitor_intent (
    target_kind text NOT NULL,
    target_id text NOT NULL,
    instance_id text,
    intent text NOT NULL,
    reason_code text,
    declared_at timestamp with time zone NOT NULL DEFAULT now(),
    expires_at timestamp with time zone,
    CONSTRAINT ck_component_monitor_intent_kind
        CHECK (target_kind IN ('node_component')),
    CONSTRAINT ck_component_monitor_intent_value
        CHECK (intent IN ('maintenance', 'drain')),
    CONSTRAINT ck_component_monitor_intent_target
        CHECK (target_id ~ '^node_component\.node[a-z0-9._:-]{0,96}\.(worker|report|nats)$')
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_component_monitor_intent
    ON public.dfc_component_monitor_intent (target_kind, target_id, COALESCE(instance_id, ''));

COMMENT ON TABLE public.dfc_component_monitor_intent IS
    '节点组件的持久维护/排空意图（按组件，可再按实例）；未持久或实例不匹配的意图不静音任何组件，见契约 §9.15 裁决 ③';
COMMENT ON COLUMN public.dfc_component_monitor_intent.instance_id IS
    'NULL=该组件的任意实例；非 NULL 时必须与组件状态行 instance_id 相等才生效';

-- 13.4 有界遍历：按已登记预期目标（存活节点 × worker/report/nats）一次事务内
--      推进持久游标并返回 ≤200 条目标事实（缺报目标也返回空证据，不得当作健康）。
CREATE OR REPLACE FUNCTION public.dfc_component_monitor_next_page(
    p_scanner_id text,
    p_limit integer DEFAULT 200
) RETURNS TABLE (
    node_id text,
    component text,
    liveness text,
    readiness text,
    quality text,
    quality_reason text,
    reason_code text,
    observed_at timestamp with time zone,
    received_at timestamp with time zone,
    last_seen_at timestamp with time zone,
    evidence_source text,
    evidence_revision bigint,
    instance_id text,
    intent text,
    intent_instance_id text,
    cursor_key text,
    round_no bigint,
    page_rows integer,
    wrapped boolean
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $cmp_page$
DECLARE
    v_limit integer := COALESCE(p_limit, 200);
    v_last text;
    v_round bigint;
BEGIN
    IF p_scanner_id IS NULL OR btrim(p_scanner_id) = '' THEN
        RAISE EXCEPTION 'scanner id is required' USING ERRCODE = '22023';
    END IF;
    IF v_limit < 1 OR v_limit > 200 THEN
        RAISE EXCEPTION 'page limit must be within 1..200' USING ERRCODE = '22023';
    END IF;

    INSERT INTO public.dfc_component_monitor_cursor (scanner_id)
    VALUES (p_scanner_id)
    ON CONFLICT (scanner_id) DO NOTHING;

    SELECT c.last_target_key, c.round_no INTO v_last, v_round
      FROM public.dfc_component_monitor_cursor c
     WHERE c.scanner_id = p_scanner_id
       FOR UPDATE;

    RETURN QUERY
    WITH targets AS (
        SELECT n.id AS node_id,
               comp.component AS component,
               (n.id || '.' || comp.component) AS target_key
          FROM public.dfc_node n
          CROSS JOIN (VALUES ('worker'), ('report'), ('nats')) AS comp(component)
         WHERE n.deleted_at IS NULL
           AND n.legacy_retired_at IS NULL
           AND (n.id || '.' || comp.component) > v_last
         ORDER BY (n.id || '.' || comp.component)
         LIMIT v_limit
    ), agg AS (
        SELECT count(*)::integer AS n, max(t.target_key) AS max_key
          FROM targets t
    ), advanced AS (
        UPDATE public.dfc_component_monitor_cursor c
           SET last_target_key = CASE WHEN agg.n < v_limit THEN ''
                                      ELSE COALESCE(agg.max_key, '') END,
               round_no = CASE WHEN agg.n < v_limit THEN c.round_no + 1
                               ELSE c.round_no END,
               updated_at = now()
          FROM agg
         WHERE c.scanner_id = p_scanner_id
        RETURNING c.last_target_key AS cursor_key, c.round_no AS round_no
    )
    SELECT t.node_id, t.component, s.liveness, s.readiness, s.quality,
           s.quality_reason, s.reason_code, s.observed_at, s.received_at,
           s.last_seen_at, s.evidence_source, s.evidence_revision, s.instance_id,
           i.intent, i.instance_id,
           a.cursor_key, a.round_no, agg.n, (agg.n < v_limit)
      FROM targets t
      CROSS JOIN agg
      CROSS JOIN advanced a
      LEFT JOIN public.dfc_component_status s
             ON s.scope = 'node'
            AND s.node_id = t.node_id
            AND s.component = t.component
      LEFT JOIN LATERAL (
          SELECT ii.intent, ii.instance_id
            FROM public.dfc_component_monitor_intent ii
           WHERE ii.target_kind = 'node_component'
             AND ii.target_id = ('node_component.' || t.node_id || '.' || t.component)
             AND (ii.instance_id IS NULL OR ii.instance_id = s.instance_id)
             AND (ii.expires_at IS NULL OR ii.expires_at > now())
           ORDER BY (ii.instance_id IS NOT NULL) DESC
           LIMIT 1
      ) i ON TRUE
     ORDER BY t.node_id, t.component;
END
$cmp_page$;

COMMENT ON FUNCTION public.dfc_component_monitor_next_page(text, integer) IS
    '节点组件监测的有界遍历（SECURITY DEFINER）：原子续游标、每页 ≤200、扫完回首；只读已登记事实并附带匹配的维护意图。见契约 §9.15 裁决 ⑤';

-- 13.5 单一受限协调写入入口：代次切换、旧实例/旧证据拒绝、两次正向才恢复。
CREATE OR REPLACE FUNCTION public.dfc_component_monitor_write(
    p_target_kind text,
    p_target_id text,
    p_rule_id text,
    p_rule_version integer,
    p_condition text,
    p_observed_state text,
    p_instance_id text,
    p_evidence_source text,
    p_evidence_revision bigint,
    p_level text,
    p_title text,
    p_safe_message text,
    p_alert_id text,
    p_observed_at timestamp with time zone
) RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $cmp_write$
DECLARE
    v_lock text;
    v_state public.dfc_component_monitor_state%ROWTYPE;
    v_revision bigint;
    v_streak integer;
    v_previous text;
    v_switch_evidence bigint;
    v_switch_at timestamp with time zone;
    v_has_active boolean := false;
    v_now timestamp with time zone := COALESCE(p_observed_at, now());
    v_result jsonb;
    v_healthy boolean := (p_observed_state = 'healthy');
BEGIN
    IF p_target_kind IS DISTINCT FROM 'node_component' THEN
        RAISE EXCEPTION 'target_kind must be node_component' USING ERRCODE = '22023';
    END IF;
    IF p_target_id IS NULL
       OR p_target_id !~ '^node_component\.node[a-z0-9._:-]{0,96}\.(worker|report|nats)$' THEN
        RAISE EXCEPTION 'target_id must be node_component.<node>.<component>'
            USING ERRCODE = '22023';
    END IF;
    IF p_rule_id IS NULL
       OR p_rule_id NOT IN ('node_component_unavailable', 'node_component_unobserved') THEN
        RAISE EXCEPTION 'rule_id is not a registered node_component rule'
            USING ERRCODE = '22023';
    END IF;
    IF p_condition IS NULL OR p_condition NOT IN ('fault', 'observation_unknown') THEN
        RAISE EXCEPTION 'condition must be fault/observation_unknown' USING ERRCODE = '22023';
    END IF;
    IF p_observed_state IS NULL
       OR p_observed_state NOT IN ('unavailable', 'unknown', 'healthy') THEN
        RAISE EXCEPTION 'observed_state must be unavailable/unknown/healthy'
            USING ERRCODE = '22023';
    END IF;
    IF p_observed_state = 'unavailable' AND p_condition <> 'fault' THEN
        RAISE EXCEPTION 'unavailable requires condition=fault' USING ERRCODE = '22023';
    END IF;
    IF p_observed_state = 'unknown' AND p_condition <> 'observation_unknown' THEN
        RAISE EXCEPTION 'unknown requires condition=observation_unknown'
            USING ERRCODE = '22023';
    END IF;
    IF p_evidence_source IS NOT NULL
       AND p_evidence_source NOT IN ('node_report', 'systemd', 'winsw',
                                     'servicectl', 'os_supervisor', 'none') THEN
        RAISE EXCEPTION 'evidence_source is not a registered source' USING ERRCODE = '22023';
    END IF;
    IF p_evidence_revision IS NOT NULL AND p_evidence_revision < 0 THEN
        RAISE EXCEPTION 'evidence_revision must be >= 0' USING ERRCODE = '22023';
    END IF;

    v_lock := 'dfc_component_monitor:' || p_target_kind || ':'
              || p_target_id || ':' || p_rule_id;
    PERFORM pg_advisory_xact_lock(hashtextextended(v_lock, 0));

    INSERT INTO public.dfc_component_monitor_state (target_kind, target_id, rule_id)
    VALUES (p_target_kind, p_target_id, p_rule_id)
    ON CONFLICT (target_kind, target_id, rule_id) DO NOTHING;

    SELECT * INTO v_state
      FROM public.dfc_component_monitor_state s
     WHERE s.target_kind = p_target_kind
       AND s.target_id = p_target_id
       AND s.rule_id = p_rule_id
       FOR UPDATE;

    v_revision := v_state.monitoring_revision;
    v_streak := v_state.positive_streak;
    v_previous := v_state.previous_instance_id;
    v_switch_evidence := v_state.instance_switch_evidence;
    v_switch_at := v_state.instance_switch_at;

    -- 13.5.1 旧实例迟到证据：切换后仍报切换前的实例，且事件时间不晚于切换点、
    -- 或证据游标不新于切换点 —— 拒绝（不得让旧代次的事实改写当前代次）。
    IF p_instance_id IS NOT NULL AND v_previous IS NOT NULL
       AND p_instance_id = v_previous
       AND (p_observed_at IS NULL
            OR (v_switch_at IS NOT NULL AND p_observed_at <= v_switch_at)
            OR (p_evidence_revision IS NOT NULL AND v_switch_evidence IS NOT NULL
                AND p_evidence_revision <= v_switch_evidence)) THEN
        RETURN jsonb_build_object(
            'action', 'suppressed', 'reason', 'stale_instance', 'id', NULL,
            'evidence_revision', v_state.evidence_revision,
            'occurrence_count', NULL,
            'monitoring_revision', v_revision, 'positive_streak', v_streak);
    END IF;

    -- 13.5.2 实例核验：当前受信实例存在而入参缺失 → 无法绑定实际实例，拒绝；
    -- 换成新实例 → 该组件自己的代次 +1（旧段按 monitoring_ended 收口，不是恢复）。
    IF v_state.instance_id IS NOT NULL AND p_instance_id IS NULL THEN
        RETURN jsonb_build_object(
            'action', 'suppressed', 'reason', 'instance_unverified', 'id', NULL,
            'evidence_revision', v_state.evidence_revision,
            'occurrence_count', NULL,
            'monitoring_revision', v_revision, 'positive_streak', v_streak);
    END IF;

    IF v_state.instance_id IS NOT NULL
       AND p_instance_id IS DISTINCT FROM v_state.instance_id THEN
        v_previous := v_state.instance_id;
        v_switch_evidence := v_state.evidence_revision;
        v_switch_at := v_now;
        v_revision := v_revision + 1;
        v_streak := 0;
        UPDATE public.dfc_alert a
           SET condition_state = 'resolved',
               resolved_at = v_now,
               resolution_reason = 'monitoring_ended',
               revision = a.revision + 1,
               last_seen_at = v_now
         WHERE a.state_domain = 'platform_health'
           AND a.scope = 'platform'
           AND a.target_kind = p_target_kind
           AND a.target_id = p_target_id
           AND a.rule_id = p_rule_id
           AND a.rule_version = p_rule_version
           AND a.monitoring_revision IS DISTINCT FROM v_revision
           AND a.condition_state = 'active';
    END IF;

    -- 13.5.3 同一实例同一证据修订重投：不计正向、不写段（陈旧事实不得续绿或解除）。
    IF p_instance_id IS NOT DISTINCT FROM v_state.instance_id
       AND p_evidence_revision IS NOT NULL
       AND v_state.evidence_revision IS NOT NULL
       AND p_evidence_revision <= v_state.evidence_revision THEN
        RETURN jsonb_build_object(
            'action', 'suppressed', 'reason', 'duplicate_evidence', 'id', NULL,
            'evidence_revision', v_state.evidence_revision,
            'occurrence_count', NULL,
            'monitoring_revision', v_revision, 'positive_streak', v_streak);
    END IF;

    -- 13.5.4 正向证据门控：只有该代次仍有活动 fault 段时才需要「连续两次新鲜正向」，
    -- 无活动段时 healthy 直接委派（委派结果为 none），不产生 pending 抖动。
    SELECT EXISTS (
        SELECT 1
          FROM public.dfc_alert a
         WHERE a.state_domain = 'platform_health'
           AND a.scope = 'platform'
           AND a.target_kind = p_target_kind
           AND a.target_id = p_target_id
           AND a.rule_id = p_rule_id
           AND a.rule_version = p_rule_version
           AND a.monitoring_revision = v_revision
           AND a.condition_state = 'active'
    ) INTO v_has_active;

    IF v_healthy AND v_has_active THEN
        v_streak := v_streak + 1;
        IF v_streak < 2 THEN
            UPDATE public.dfc_component_monitor_state s
               SET monitoring_revision = v_revision,
                   instance_id = COALESCE(p_instance_id, s.instance_id),
                   previous_instance_id = v_previous,
                   instance_switch_evidence = v_switch_evidence,
                   instance_switch_at = v_switch_at,
                   evidence_source = COALESCE(p_evidence_source, s.evidence_source),
                   evidence_revision = COALESCE(p_evidence_revision, s.evidence_revision),
                   observed_state = 'pending',
                   positive_streak = v_streak,
                   last_evidence_at = v_now,
                   updated_at = now()
             WHERE s.target_kind = p_target_kind
               AND s.target_id = p_target_id
               AND s.rule_id = p_rule_id;
            RETURN jsonb_build_object(
                'action', 'pending', 'reason', 'awaiting_second_positive',
                'id', NULL, 'evidence_revision', p_evidence_revision,
                'occurrence_count', NULL,
                'monitoring_revision', v_revision, 'positive_streak', v_streak);
        END IF;
        v_streak := 0;
    ELSE
        v_streak := 0;
    END IF;

    SELECT public.dfc_platform_health_alert_write(
        p_rule_id, p_rule_version, p_condition, p_target_kind, p_target_id,
        NULL::text, p_observed_state, v_revision::integer,
        NULL::bigint, p_level, p_title, p_safe_message, p_alert_id, v_now
    ) INTO v_result;

    UPDATE public.dfc_component_monitor_state s
       SET monitoring_revision = v_revision,
           instance_id = COALESCE(p_instance_id, s.instance_id),
           previous_instance_id = v_previous,
           instance_switch_evidence = v_switch_evidence,
           instance_switch_at = v_switch_at,
           evidence_source = COALESCE(p_evidence_source, s.evidence_source),
           evidence_revision = COALESCE(p_evidence_revision, s.evidence_revision),
           observed_state = p_observed_state,
           positive_streak = v_streak,
           last_evidence_at = v_now,
           updated_at = now()
     WHERE s.target_kind = p_target_kind
       AND s.target_id = p_target_id
       AND s.rule_id = p_rule_id;

    RETURN COALESCE(v_result, '{}'::jsonb)
           || jsonb_build_object('monitoring_revision', v_revision,
                                 'positive_streak', v_streak);
END
$cmp_write$;

COMMENT ON FUNCTION public.dfc_component_monitor_write(
    text, text, text, integer, text, text, text, text, bigint, text, text, text, text,
    timestamp with time zone) IS
    '节点组件监测的唯一受限协调写入入口（SECURITY DEFINER）：每组件代次/实例/证据游标、旧实例与旧证据拒绝、连续两次正向才解除 fault，再委派 §12.5 落段。见契约 §9.15 裁决 ⑤';

-- 13.6 结束监测：只有「已持久且匹配组件/实例的维护意图」或明确的结束意图才调用；
--     关闭活动段时原因记为 monitoring_ended（不是 condition_recovered），
--     即不得把人工暂停/预期退出伪装成观测恢复。见契约 §9.15 裁决 ③。
CREATE OR REPLACE FUNCTION public.dfc_component_monitor_end(
    p_target_kind text,
    p_target_id text,
    p_rule_id text,
    p_reason_code text,
    p_observed_at timestamp with time zone DEFAULT NULL
) RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $cmp_end$
DECLARE
    v_now timestamp with time zone := COALESCE(p_observed_at, now());
    v_lock text;
    v_closed integer := 0;
    v_last_id text;
    v_revision bigint;
BEGIN
    IF p_target_kind IS DISTINCT FROM 'node_component' THEN
        RAISE EXCEPTION 'unsupported target kind %', p_target_kind USING ERRCODE = '22023';
    END IF;
    IF p_target_id IS NULL
       OR p_target_id !~ '^node_component\.node[a-z0-9._:-]{0,96}\.(worker|report|nats)$' THEN
        RAISE EXCEPTION 'invalid component target %', p_target_id USING ERRCODE = '22023';
    END IF;
    IF p_rule_id IS NULL
       OR p_rule_id NOT IN ('node_component_unavailable', 'node_component_unobserved') THEN
        RAISE EXCEPTION 'unsupported component rule %', p_rule_id USING ERRCODE = '22023';
    END IF;
    IF p_reason_code IS NULL OR btrim(p_reason_code) = '' THEN
        RAISE EXCEPTION 'reason code is required' USING ERRCODE = '22023';
    END IF;

    v_lock := 'dfc_component_monitor:' || p_target_kind || ':' || p_target_id
              || ':' || p_rule_id;
    PERFORM pg_advisory_xact_lock(hashtextextended(v_lock, 0));

    SELECT s.monitoring_revision INTO v_revision
      FROM public.dfc_component_monitor_state s
     WHERE s.target_kind = p_target_kind
       AND s.target_id = p_target_id
       AND s.rule_id = p_rule_id
       FOR UPDATE;

    WITH closed_rows AS (
        UPDATE public.dfc_alert a
           SET condition_state = 'resolved',
               resolved_at = v_now,
               resolution_reason = 'monitoring_ended',
               revision = a.revision + 1,
               last_seen_at = v_now
         WHERE a.state_domain = 'platform_health'
           AND a.scope = 'platform'
           AND a.target_kind = p_target_kind
           AND a.target_id = p_target_id
           AND a.rule_id = p_rule_id
           AND a.condition_state = 'active'
        RETURNING a.id, a.monitoring_revision
    )
    SELECT count(*)::integer, max(cr.id) INTO v_closed, v_last_id
      FROM closed_rows cr;

    IF v_revision IS NOT NULL THEN
        UPDATE public.dfc_component_monitor_state s
           SET observed_state = 'pending',
               positive_streak = 0,
               last_evidence_at = v_now,
               updated_at = now()
         WHERE s.target_kind = p_target_kind
           AND s.target_id = p_target_id
           AND s.rule_id = p_rule_id;
    END IF;

    RETURN jsonb_build_object('action', CASE WHEN v_closed > 0 THEN 'ended' ELSE 'none' END,
                              'id', v_last_id, 'closed', v_closed,
                              'reason', p_reason_code,
                              'monitoring_revision', v_revision);
END
$cmp_end$;

COMMENT ON FUNCTION public.dfc_component_monitor_end(text, text, text, text,
    timestamp with time zone) IS
    '节点组件监测的结束入口（SECURITY DEFINER）：维护/停用意图把活动段按 monitoring_ended 收口，不伪造观测恢复。见契约 §9.15 裁决 ③';

ALTER FUNCTION public.dfc_component_monitor_end(text, text, text, text,
    timestamp with time zone) OWNER TO dfc_alert_writer;
REVOKE ALL ON FUNCTION public.dfc_component_monitor_end(text, text, text, text,
    timestamp with time zone) FROM PUBLIC;

ALTER FUNCTION public.dfc_component_monitor_next_page(text, integer)
    OWNER TO dfc_alert_writer;
ALTER FUNCTION public.dfc_component_monitor_write(
    text, text, text, integer, text, text, text, text, bigint, text, text, text, text,
    timestamp with time zone) OWNER TO dfc_alert_writer;

REVOKE ALL ON FUNCTION public.dfc_component_monitor_next_page(text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.dfc_component_monitor_write(
    text, text, text, integer, text, text, text, text, bigint, text, text, text, text,
    timestamp with time zone) FROM PUBLIC;

-- 定义者角色需要的读写面：读组件事实与意图、推进游标、维护每组件协调事实。
GRANT SELECT ON public.dfc_component_status TO dfc_alert_writer;
GRANT SELECT ON public.dfc_component_monitor_intent TO dfc_alert_writer;
-- 已登记预期目标集（未删除未退役节点）来自节点注册表，只读、只取 id/删除标记。
GRANT SELECT ON public.dfc_node TO dfc_alert_writer;
GRANT SELECT, INSERT, UPDATE ON public.dfc_component_monitor_cursor TO dfc_alert_writer;
GRANT SELECT, INSERT, UPDATE ON public.dfc_component_monitor_state TO dfc_alert_writer;
GRANT UPDATE ON public.dfc_alert TO dfc_alert_writer;

DO $grant_component$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'dfc_monitor') THEN
        EXECUTE 'GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_next_page('
                'text, integer) TO dfc_monitor';
        EXECUTE 'GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_write('
                'text, text, text, integer, text, text, text, text, bigint, text, '
                'text, text, text, timestamp with time zone) TO dfc_monitor';
        EXECUTE 'GRANT EXECUTE ON FUNCTION public.dfc_component_monitor_end('
                'text, text, text, text, timestamp with time zone) TO dfc_monitor';
    END IF;
END
$grant_component$;

--
-- 14. 依赖状态：基本连接探测与库容量（pg_database_size）的独立事实
--     （2026-12-04 设计裁决，接口契约 §9.17.2 第 2019-2023 行）
--
-- 裁决逐条落到本节：
--   ① 容量只由受限后台生产者采集（`dfc/cli/monitor.py::probe_dependency`：60s 一轮、
--      单次语句 ≤1s、single-flight）；GET 与「缓存未命中」都不得采集 —— 读侧只投影
--      本节这些列，不连被监控依赖、不写库；
--   ② 尝试身份与去重：每次尝试在探测**之前**冻结 attempt_id + 生产者实例/代次/单调序号
--      （14.1 的 attempt_id/producer/producer_generation/producer_seq）；容量侧另有自己的
--      storage_attempt_id/storage_seq，即「容量独立身份」；
--   ③ 每个被接受的完成尝试（**含失败**）在同一个事实事务里推进 evidence_revision 与
--      storage_revision；聚合 snapshot_revision 由读侧取两者最大值，不落列；
--   ④ 容量有独立修订/时间/质量，且不与 liveness 绑定（探测失败不影响容量，反之亦然）；
--   ⑤ 缺 last_success_at 时不得投影 valid/ready/alive：attempt_count/success_count 让读侧
--      区分「已证实从未成功」（never_succeeded）与「只是缺成功时刻」（evidence_incomplete），
--      不能仅凭时间缺失就断言从未成功。
-- 时间序列仍不进库：只保留最近一次尝试事实与最近一次容量事实。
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

-- 14.1 闭集约束（按 conname 守卫，重放幂等）。存量行拿默认值
-- （quality=unknown / reason=not_reported / 计数 0 / 时间 NULL），一律满足下面的 CHECK。
DO $ck_dependency_storage$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_quality'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_quality
            CHECK (storage_quality IN ('valid', 'unknown'));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_reason'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_reason
            CHECK (storage_reason IN ('ok', 'not_reported', 'probe_failed',
                                      'stale', 'invalid_evidence'));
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
                       AND storage_bytes >= 0));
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
                                         'stale', 'invalid_evidence'));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_storage_revision_positive'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_storage_revision_positive
            CHECK (storage_revision IS NULL OR storage_revision > 0);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
         WHERE conname = 'ck_dependency_status_attempt_counts'
           AND conrelid = 'public.dfc_dependency_status'::regclass
    ) THEN
        ALTER TABLE public.dfc_dependency_status
            ADD CONSTRAINT ck_dependency_status_attempt_counts
            CHECK (attempt_count >= 0 AND success_count >= 0
                   AND success_count <= attempt_count);
    END IF;
END
$ck_dependency_storage$;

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

-- §9.13.2 固定组件拉起（recover）：kind 闭集扩容（2026-12-04，node-health）
-- 契约 §9.13.1 的 kind 闭集为 install/stop/uninstall/drain/resume/recover，而迁移 0054
-- 之后的 `dfc_node_operation_kind_check` 只到 resume，受理 recover 会撞约束。这里幂等
-- 地把闭集扩到含 recover；已是新口径的库不动（重复执行安全）。
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = 'public'
          AND t.relname = 'dfc_node_operation'
          AND c.conname = 'dfc_node_operation_kind_check'
          AND pg_get_constraintdef(c.oid) LIKE '%recover%'
    ) THEN
        ALTER TABLE public.dfc_node_operation
            DROP CONSTRAINT IF EXISTS dfc_node_operation_kind_check;
        ALTER TABLE public.dfc_node_operation
            ADD CONSTRAINT dfc_node_operation_kind_check CHECK (
                kind = ANY (ARRAY['install'::text, 'stop'::text, 'uninstall'::text,
                                  'drain'::text, 'resume'::text, 'recover'::text])
            ) NOT VALID;
    END IF;
END
$$;

-- 15. 环境预检结论的持久化（《部署与运维》§2.2 :100-102；设计裁决 2026-12-04，m01762）
--
-- 结论只有一个来源：**受信执行器**用登记解释器跑源包里的固定脚本，然后写本表。
-- 节点上报的 `environment_check` 只是转发同一份结构化结论，不参与原因码裁定；
-- 因此这里不存自由文本（诊断、版本串、路径一律不进库），只存两个闭集取值 + 时间。
CREATE TABLE IF NOT EXISTS public.dfc_node_preflight (
    node_id text NOT NULL,
    status text NOT NULL,
    reason_code text NOT NULL,
    checked_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_node_preflight_pkey PRIMARY KEY (node_id),
    CONSTRAINT dfc_node_preflight_node_fk FOREIGN KEY (node_id)
        REFERENCES public.dfc_node(id) ON DELETE CASCADE,
    CONSTRAINT ck_node_preflight_status
        CHECK (status = ANY (ARRAY['passed'::text, 'failed'::text, 'unknown'::text])),
    CONSTRAINT ck_node_preflight_reason
        CHECK (reason_code = ANY (ARRAY[
            'ok'::text, 'python_missing'::text, 'python_version'::text,
            'dependency_missing'::text, 'dependency_version'::text,
            'script_missing'::text, 'hash_mismatch'::text, 'timeout'::text,
            'invalid_result'::text, 'not_reported'::text
        ])),
    -- status 由 reason 派生（契约 :1852）：passed 只配 ok；failed 只配三种可信检测结论。
    CONSTRAINT ck_node_preflight_pairing CHECK (
        (status = 'passed' AND reason_code = 'ok')
        OR (status = 'failed' AND reason_code = ANY (ARRAY[
            'python_version'::text, 'dependency_missing'::text, 'dependency_version'::text
        ]))
        OR (status = 'unknown' AND reason_code = ANY (ARRAY[
            'python_missing'::text, 'script_missing'::text, 'hash_mismatch'::text,
            'timeout'::text, 'invalid_result'::text, 'not_reported'::text
        ]))
    )
);

COMMENT ON TABLE public.dfc_node_preflight IS
    '节点环境预检结论（执行器受信执行固定脚本后写入）：只有 status 与 reason_code 两个闭集取值，不含自由文本';
COMMENT ON COLUMN public.dfc_node_preflight.checked_at IS
    '本次结论的取得时刻（执行器跑完脚本的时间，不是上报时间）';

--
-- 运行调度策略封口 `stage_fifo_fit_v1`（设计 §6.2.5.1，契约 §9.7 scheduling）
--
-- 两张表都只存**策略事实**，不写预留账：保护不是 reservation，不增
-- `dfc_node.active_reserved_slots`、不建 lease、不允许 worker 启动（设计 :1206）。
-- 队列顺序唯一来源是 `admission_seq`，同事务持久 `ready_at` 与策略快照；
-- 重新采样/重启不重排，暂停撤出后恢复由调用方重新入队取新序号（允许空洞）。
--

CREATE TABLE IF NOT EXISTS public.dfc_stage_admission (
    execution_id text NOT NULL,
    stage_id text NOT NULL,
    -- 首次满足外部屏障并入队时分配的唯一递增整数；大小顺序即队列顺序。
    -- 分配在 policy_control 单例行锁内做（max+1），因此不需要额外序列对象。
    admission_seq bigint NOT NULL,
    ready_at timestamp with time zone NOT NULL DEFAULT now(),
    policy_version text NOT NULL DEFAULT 'stage_fifo_fit_v1',
    -- 候选/边权/配额/预留身份的有序摘要：快照失效判定与证明复用都用它，不存自由文本。
    policy_fingerprint text NOT NULL DEFAULT '',
    graph_digest text,
    phase text NOT NULL DEFAULT 'waiting',
    reason text NOT NULL DEFAULT 'dependency_wait',
    decision_revision integer NOT NULL DEFAULT 0,
    decided_at timestamp with time zone,
    -- 首次进入整装等待时固定，之后不因重试/重启/短暂材料缺失后移（设计 :1195）。
    colocate_deadline timestamp with time zone,
    -- 最近一次已提交的完整布局（step_id → node_id）；求解中不得写入部分布局。
    assignment_json jsonb NOT NULL DEFAULT '{}'::jsonb,
    protected boolean NOT NULL DEFAULT false,
    protection_revision integer NOT NULL DEFAULT 0,
    -- 保护 owner 的每节点 target_slots（node_id → 整数槽），只在 protected=true 时有意义。
    protection_target_slots jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT dfc_stage_admission_pkey PRIMARY KEY (execution_id, stage_id),
    CONSTRAINT dfc_stage_admission_seq_key UNIQUE (admission_seq),
    CONSTRAINT dfc_stage_admission_execution_id_fkey FOREIGN KEY (execution_id)
        REFERENCES public.dfc_execution(id) ON DELETE CASCADE,
    CONSTRAINT ck_stage_admission_seq CHECK (admission_seq > 0),
    CONSTRAINT ck_stage_admission_phase CHECK (
        phase = ANY (ARRAY['waiting'::text, 'protected'::text, 'reserved'::text, 'inactive'::text])
    ),
    -- 契约 §9.7 原因闭集：结构无容量/材料未就绪/占槽忙/整装等待/搜索 deferred 各占一码，
    -- 任何实现都不得把它们合并成一个笼统的「排不上」。
    CONSTRAINT ck_stage_admission_reason CHECK (
        reason = ANY (ARRAY[
            'dependency_wait'::text, 'recovery_blocked'::text, 'candidate_not_ready'::text,
            'capacity_infeasible'::text, 'slots_busy'::text, 'colocate_wait'::text,
            'long_lived_occupied'::text, 'search_deferred'::text, 'ready'::text
        ])
    ),
    CONSTRAINT ck_stage_admission_revisions CHECK (
        decision_revision >= 0 AND protection_revision >= 0
    ),
    CONSTRAINT ck_stage_admission_assignment CHECK (jsonb_typeof(assignment_json) = 'object'),
    CONSTRAINT ck_stage_admission_target CHECK (jsonb_typeof(protection_target_slots) = 'object')
);

COMMENT ON TABLE public.dfc_stage_admission IS
    'stage 级 FIFO 准入与调度决策事实（stage_fifo_fit_v1）：seq/ready_at/deadline/原因/revision/完整布局';
COMMENT ON COLUMN public.dfc_stage_admission.admission_seq IS
    '入队序号：同事务在 policy_control 行锁内分配，允许空洞，是队列顺序的唯一来源';
COMMENT ON COLUMN public.dfc_stage_admission.colocate_deadline IS
    '首次进入整装等待时固定的 deadline；之后不因重试/重启/参数刷新后移';

-- 全平台同时最多一个保护 owner（设计 :1204）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_stage_admission_protected_owner
    ON public.dfc_stage_admission (protected) WHERE protected;

-- keyset 扫描用的队列索引：按 (admission_seq, execution_id, stage_id) 升序分批，
-- 不每轮只扫头部 N 个（设计 :1191）。
CREATE INDEX IF NOT EXISTS ix_stage_admission_queue
    ON public.dfc_stage_admission (admission_seq, execution_id, stage_id)
    WHERE phase = ANY (ARRAY['waiting'::text, 'protected'::text]);

CREATE TABLE IF NOT EXISTS public.dfc_policy_control (
    id smallint NOT NULL DEFAULT 1,
    -- 全局调度控制版本：保护建立/切换/撤销与同步撤保护的入口都靠它做 CAS。
    revision bigint NOT NULL DEFAULT 0,
    policy_version text NOT NULL DEFAULT 'stage_fifo_fit_v1',
    protection_owner_execution_id text,
    protection_owner_stage_id text,
    protection_revision bigint NOT NULL DEFAULT 0,
    -- node_id → 目标槽位（整数）；target 只在 owner 尚未取得真实槽位前压制后来者。
    protection_target_slots jsonb NOT NULL DEFAULT '{}'::jsonb,
    protection_input_fingerprint text,
    protection_deadline timestamp with time zone,
    protection_created_at timestamp with time zone,
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT dfc_policy_control_pkey PRIMARY KEY (id),
    -- 单例行：所有需要全局串行的入口都 SELECT ... FOR UPDATE 这一行（锁序第一段）。
    CONSTRAINT ck_policy_control_singleton CHECK (id = 1),
    CONSTRAINT ck_policy_control_revision CHECK (revision >= 0 AND protection_revision >= 0),
    CONSTRAINT ck_policy_control_target CHECK (jsonb_typeof(protection_target_slots) = 'object'),
    CONSTRAINT ck_policy_control_owner_pair CHECK (
        (protection_owner_execution_id IS NULL) = (protection_owner_stage_id IS NULL)
    ),
    CONSTRAINT dfc_policy_control_owner_fkey FOREIGN KEY (
        protection_owner_execution_id, protection_owner_stage_id
    ) REFERENCES public.dfc_stage_admission (execution_id, stage_id) ON DELETE SET NULL
);

COMMENT ON TABLE public.dfc_policy_control IS
    '全局调度控制单例行：唯一老任务保护 owner/修订/目标槽位；也是准入入口的串行点';

-- 16. 运行期资源更新的逐冻结候选独立准备授权（契约 §9.10.3 :1725-1730；设计 :284）
--
-- 缺口：`accepted → preparing` 之后，`resource_update.prepared` 只认「持有该步骤唯一 runtime
-- lease 的那个 attempt/epoch」，于是「A 持 lease、B 仅准备」不可能成立，违背设计
-- :284/:285（每候选独立 preparation_id/generation/principal/worker_boot 授权，不借唯一
-- runtime lease）。
--
-- 本段把「准备授权」做成**独立域**的持久事实：一行 = 一个冻结候选的一个代次。
--   * `(preparation_id, generation)` 是授权身份，`generation` 按候选单调递增；旧代次不删，
--     置 `state='revoked'`，其收据从此不可重新计数（`receipt_index_sha256` 保留证据）。
--   * 部分唯一索引保证「同一候选同时最多一个 active 代次」，重建必须先把旧代次撤销。
--   * 授权与定向投递 outbox **同事务**写入（见 `resource_update._open_preparations`），
--     outbox 存规范指令与其摘要，重发永远是同一份指令。
CREATE TABLE IF NOT EXISTS public.dfc_resource_preparation (
    preparation_id text NOT NULL,
    generation integer NOT NULL,
    execution_id text NOT NULL,
    step_id text NOT NULL,
    update_id text NOT NULL,
    -- 本次授权的目标资源集与冻结清单：与 `dfc_execution_resource_set` 的冻结事实一一对应。
    resource_set_id text NOT NULL,
    manifest_sha256 text NOT NULL,
    -- 全部绑定的索引合同摘要（`binding_id + index_contract_sha256` 的规范摘要）。
    indexes_sha256 text NOT NULL,
    node_id text NOT NULL,
    -- 授权绑定的身份：principal 为空表示「该节点上任一 active 身份」（节点级授权，
    -- 用于受理时尚无身份绑定记载的历史场景）；非空则上报身份必须逐字等于它。
    principal_id text NOT NULL DEFAULT '',
    worker_boot_id text NOT NULL DEFAULT '',
    state text NOT NULL DEFAULT 'active',
    revoke_reason text,
    revoked_at timestamp with time zone,
    -- 该代次被受理的准备收据（持久事实）：一旦写入，本代次级不再接受第二份不同证明，
    -- 撤销后也不会被「同 event_id 重放」重新计数。
    receipt_index_sha256 text,
    receipt_at timestamp with time zone,
    revision bigint NOT NULL DEFAULT 0,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT dfc_resource_preparation_pkey PRIMARY KEY (preparation_id, generation),
    CONSTRAINT uq_resource_preparation_candidate
        UNIQUE (update_id, step_id, node_id, generation),
    CONSTRAINT ck_resource_preparation_generation CHECK (generation > 0),
    CONSTRAINT ck_resource_preparation_state
        CHECK (state = ANY (ARRAY['active'::text, 'revoked'::text])),
    CONSTRAINT ck_resource_preparation_manifest
        CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_resource_preparation_indexes
        CHECK (indexes_sha256 ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_resource_preparation_revoked
        CHECK ((state = 'revoked') = (revoked_at IS NOT NULL)),
    CONSTRAINT ck_resource_preparation_receipt CHECK (
        receipt_index_sha256 IS NULL
        OR receipt_index_sha256 ~ '^[0-9a-f]{64}$'::text
    ),
    CONSTRAINT ck_resource_preparation_receipt_pair CHECK (
        (receipt_index_sha256 IS NULL) = (receipt_at IS NULL)
    ),
    CONSTRAINT ck_resource_preparation_revision CHECK (revision >= 0),
    CONSTRAINT dfc_resource_preparation_execution_fkey FOREIGN KEY (execution_id)
        REFERENCES public.dfc_execution(id) ON DELETE CASCADE
);

COMMENT ON TABLE public.dfc_resource_preparation IS
    '逐冻结候选的准备授权（独立于 runtime lease）：preparation_id+generation 为授权身份，撤销保留历史';
COMMENT ON COLUMN public.dfc_resource_preparation.generation IS
    '该候选的授权代次：同候选单调递增；重建先撤销旧代次，旧代次收据不可重新计数';
COMMENT ON COLUMN public.dfc_resource_preparation.principal_id IS
    '授权绑定的身份：非空要求上报 principal 逐字相等；空表示节点级授权（该节点任一 active 身份）';
COMMENT ON COLUMN public.dfc_resource_preparation.worker_boot_id IS
    '授权绑定的 worker 启动代次：非空要求上报 boot 逐字相等，boot 更换后原代次必须重建';
COMMENT ON COLUMN public.dfc_resource_preparation.receipt_index_sha256 IS
    '本代次已受理的准备收据摘要（持久收据）：写入后同代次不再接受第二份不同证明';

-- 同一候选同时最多一个 active 代次：重建必须先撤销（契约 :1725）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_resource_preparation_active
    ON public.dfc_resource_preparation (update_id, step_id, node_id)
    WHERE state = 'active'::text;

-- 身份撤销时按 (node_id, principal_id) 找出要撤销的授权（契约 :1725）。
CREATE INDEX IF NOT EXISTS ix_resource_preparation_identity
    ON public.dfc_resource_preparation (node_id, principal_id)
    WHERE state = 'active'::text;

-- 推进前按 (execution_id, step_id) 复核当前代次与收据（契约 :1727）。
CREATE INDEX IF NOT EXISTS ix_resource_preparation_step
    ON public.dfc_resource_preparation (execution_id, step_id, node_id, generation);

CREATE TABLE IF NOT EXISTS public.dfc_resource_preparation_outbox (
    preparation_id text NOT NULL,
    generation integer NOT NULL,
    -- 冻结的控制指令（`resource_update.prepare` 规范载荷）：写入后不改，重发同一份。
    payload jsonb NOT NULL,
    payload_sha256 text NOT NULL,
    state text NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    CONSTRAINT dfc_resource_preparation_outbox_pkey
        PRIMARY KEY (preparation_id, generation),
    CONSTRAINT dfc_resource_preparation_outbox_fkey
        FOREIGN KEY (preparation_id, generation)
        REFERENCES public.dfc_resource_preparation (preparation_id, generation)
        ON DELETE CASCADE,
    CONSTRAINT ck_resource_preparation_outbox_state CHECK (
        state = ANY (ARRAY['pending'::text, 'leased'::text, 'delivered'::text, 'failed'::text])
    ),
    CONSTRAINT ck_resource_preparation_outbox_sha
        CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_resource_preparation_outbox_attempts CHECK (attempts >= 0),
    CONSTRAINT ck_resource_preparation_outbox_payload
        CHECK (jsonb_typeof(payload) = 'object'::text)
);

COMMENT ON TABLE public.dfc_resource_preparation_outbox IS
    '准备授权的定向投递 outbox：与授权同事务写入，按 (preparation_id, generation) 重发同一规范指令';
COMMENT ON COLUMN public.dfc_resource_preparation_outbox.payload IS
    '冻结的控制指令载荷（resource_update.prepare v1）：写入后不改，重发即同一份指令';

CREATE INDEX IF NOT EXISTS ix_resource_preparation_outbox_state
    ON public.dfc_resource_preparation_outbox (state, updated_at);

-- 17. 共享契约摘要持久化（契约 §9.3 :896/:930；差异文档「统一模块权限、业务分类与
--     共享引用」余项，2026-12-05）。
--     发布时按 {schema_version:1, asset_id, version, input_spec, output_spec} 的 JCS
--     SHA-256 写入 `contract_hash`，读侧（共享列表/版本历史/版本详情/算子契约）直取
--     该列；历史行由读路径按**同一算法**回填一次并留审计，不存在第二套算法并存。
ALTER TABLE public.dfc_model_version ADD COLUMN IF NOT EXISTS contract_hash text;
ALTER TABLE public.dfc_model_version DROP CONSTRAINT IF EXISTS ck_model_version_contract_hash;
ALTER TABLE public.dfc_model_version
    ADD CONSTRAINT ck_model_version_contract_hash
    CHECK (((contract_hash IS NULL) OR (contract_hash ~ '^[0-9a-f]{64}$'::text)));
COMMENT ON COLUMN public.dfc_model_version.contract_hash IS
    '共享契约摘要：{schema_version:1, asset_id, version, input_spec, output_spec} 的 JCS SHA-256（小写 hex）；发布时写入，NULL 表示历史行待首次读取回填';

ALTER TABLE public.dfc_operator_version ADD COLUMN IF NOT EXISTS contract_hash text;
ALTER TABLE public.dfc_operator_version DROP CONSTRAINT IF EXISTS ck_operator_version_contract_hash;
ALTER TABLE public.dfc_operator_version
    ADD CONSTRAINT ck_operator_version_contract_hash
    CHECK (((contract_hash IS NULL) OR (contract_hash ~ '^[0-9a-f]{64}$'::text)));
COMMENT ON COLUMN public.dfc_operator_version.contract_hash IS
    '共享契约摘要：{schema_version:1, asset_id, version, input_spec, output_spec} 的 JCS SHA-256（小写 hex）；发布时写入，NULL 表示历史行待首次读取回填';

-- 18. retention 审批台账（设计 §6.3 :507-509；差异文档 D-05 的「无 PKI/双人签名」
--     缺口，2026-12-05）。
--     审批文件 `retention/approvals/<approval_id>.json` 仍是权威，本表只是可查询的
--     台账：签发时同一次调用写入，`signer_fingerprint` 记录签发人 Ed25519 公钥的
--     SHA-256（原始 32 字节），执行前与审批文件里的签名一起复核。
--     双人签名是可选加固（设计 §6.3 只要求 SUPER 签发 + 独立执行 + 另一人复核，
--     未要求双人签名），默认关闭；开启（DFC_RETENTION_DUAL_SIGNATURE=1）时审批文件
--     另带 cosigner_fingerprint/cosigner_signature/cosigner_key_version，本表同步三列，
--     三列可空——单签名审批保持 NULL，历史行无需回填。
CREATE TABLE IF NOT EXISTS public.dfc_backup_retention_approval (
    approval_id text NOT NULL,
    plan_id text NOT NULL,
    plan_hash text NOT NULL,
    catalog_fingerprint text NOT NULL,
    approver text NOT NULL,
    superuser boolean NOT NULL DEFAULT true,
    note text NOT NULL DEFAULT '',
    approved_at timestamptz NOT NULL,
    signer_algorithm text NOT NULL DEFAULT 'ed25519',
    signer_key_version text NOT NULL DEFAULT 'approval-1',
    signer_fingerprint text NOT NULL,
    signature text NOT NULL,
    cosigner_fingerprint text,
    cosigner_signature text,
    cosigner_key_version text,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_backup_retention_approval PRIMARY KEY (approval_id),
    CONSTRAINT ck_backup_retention_approval_superuser CHECK (superuser),
    CONSTRAINT ck_backup_retention_approval_plan_hash CHECK (plan_hash ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_backup_retention_approval_catalog_fingerprint CHECK (catalog_fingerprint ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_backup_retention_approval_algorithm CHECK (signer_algorithm = 'ed25519'),
    CONSTRAINT ck_backup_retention_approval_signer_fingerprint CHECK (signer_fingerprint ~ '^[0-9a-f]{64}$'::text),
    CONSTRAINT ck_backup_retention_approval_cosigner_fingerprint CHECK (
        cosigner_fingerprint IS NULL OR cosigner_fingerprint ~ '^[0-9a-f]{64}$'::text
    ),
    CONSTRAINT ck_backup_retention_approval_cosigner_pair CHECK (
        (cosigner_fingerprint IS NULL) = (cosigner_signature IS NULL)
    ),
    CONSTRAINT ck_backup_retention_approval_cosigner_distinct CHECK (
        cosigner_fingerprint IS NULL OR cosigner_fingerprint <> signer_fingerprint
    )
);

-- 已有库（第 18 节早些版本建过表）补列/约束：可空追加，历史行不动。
ALTER TABLE public.dfc_backup_retention_approval
    ADD COLUMN IF NOT EXISTS cosigner_fingerprint text;
ALTER TABLE public.dfc_backup_retention_approval
    ADD COLUMN IF NOT EXISTS cosigner_signature text;
ALTER TABLE public.dfc_backup_retention_approval
    ADD COLUMN IF NOT EXISTS cosigner_key_version text;
ALTER TABLE public.dfc_backup_retention_approval
    DROP CONSTRAINT IF EXISTS ck_backup_retention_approval_cosigner_fingerprint;
ALTER TABLE public.dfc_backup_retention_approval
    ADD CONSTRAINT ck_backup_retention_approval_cosigner_fingerprint CHECK (
        cosigner_fingerprint IS NULL OR cosigner_fingerprint ~ '^[0-9a-f]{64}$'::text
    );
ALTER TABLE public.dfc_backup_retention_approval
    DROP CONSTRAINT IF EXISTS ck_backup_retention_approval_cosigner_pair;
ALTER TABLE public.dfc_backup_retention_approval
    ADD CONSTRAINT ck_backup_retention_approval_cosigner_pair CHECK (
        (cosigner_fingerprint IS NULL) = (cosigner_signature IS NULL)
    );
ALTER TABLE public.dfc_backup_retention_approval
    DROP CONSTRAINT IF EXISTS ck_backup_retention_approval_cosigner_distinct;
ALTER TABLE public.dfc_backup_retention_approval
    ADD CONSTRAINT ck_backup_retention_approval_cosigner_distinct CHECK (
        cosigner_fingerprint IS NULL OR cosigner_fingerprint <> signer_fingerprint
    );

CREATE INDEX IF NOT EXISTS ix_backup_retention_approval_plan
    ON public.dfc_backup_retention_approval (plan_id, approved_at DESC);

COMMENT ON TABLE public.dfc_backup_retention_approval IS
    'retention 删除审批台账（设计 §6.3）：签发即写入；retention/approvals/<approval_id>.json 仍是权威，本表用于查询与审计对齐';
COMMENT ON COLUMN public.dfc_backup_retention_approval.plan_hash IS
    '被批准的 dry-run 计划 hash（plan 文件的 JCS SHA-256）；计划重跑即换 hash，旧审批自动失效';
COMMENT ON COLUMN public.dfc_backup_retention_approval.catalog_fingerprint IS
    '签发时 catalog 的指纹（HEAD + 各代 manifest_hash/state/usable 的 JCS SHA-256）；执行前做 CAS';
COMMENT ON COLUMN public.dfc_backup_retention_approval.signer_fingerprint IS
    '签发人 Ed25519 公钥指纹：公钥原始 32 字节的 SHA-256（小写 hex）；执行前与审批文件签名一起复核';
COMMENT ON COLUMN public.dfc_backup_retention_approval.signer_key_version IS
    '签发密钥版本：catalog keys/<ver>.key|.pub；缺省 approval-1，与 manifest 签名的 catalog-1 分开轮换';
COMMENT ON COLUMN public.dfc_backup_retention_approval.signature IS
    '审批正文（除 signature/cosigner_signature/approval_hash/approval_path）JCS 字节的 Ed25519 签名，base64（RFC 4648 标准字母表）';
COMMENT ON COLUMN public.dfc_backup_retention_approval.cosigner_fingerprint IS
    '双人签名（可选开关 DFC_RETENTION_DUAL_SIGNATURE=1）第二签发人公钥指纹：公钥原始 32 字节 SHA-256；必须与 signer_fingerprint 不同；单签名审批为 NULL';
COMMENT ON COLUMN public.dfc_backup_retention_approval.cosigner_signature IS
    '第二签发人对同一份审批正文的 Ed25519 签名，base64；与 cosigner_fingerprint 同时为空或同时非空';
COMMENT ON COLUMN public.dfc_backup_retention_approval.cosigner_key_version IS
    '第二签发人密钥版本：catalog keys/<ver>.pub；缺省 approval-2，必须与 signer_key_version 不同';

-- 19. 变换产出块的冻结行 schema（架构 §6.3.3；块内容端点回归，设计裁决 2026-12-05）。
--     `dfc-msgpack-rows-v1` 的行必须按**冻结列序**编解码，而 `dfc_transform_chunk` 此前
--     没有存 schema 的位置：字节里有行数组，账本里却没有能校验列序/类型的 S，于是块内容
--     端点对**每个**变换块都按「无法校验，内容取不到」隔离
--     （`tests/integration/test_exec_api.py::test_chunk_list_and_content` 要求可取）。
--     文档形状与 `dfc_source_plan.read_spec.row_schema` 同一口径（`dfc-row-schema-v1` 的 S），
--     封块时冻结写入，读侧 `rowschema.RowSchema.from_document` 还原后才解码。
--     **历史行为 NULL**：这些行当时没有可校验的 schema，读侧必须保持隔离
--     （`execution.chunk_expired`），绝不按样本/列名猜列序补出来。
ALTER TABLE public.dfc_transform_chunk ADD COLUMN IF NOT EXISTS row_schema jsonb;

ALTER TABLE public.dfc_transform_chunk
    DROP CONSTRAINT IF EXISTS ck_transform_chunk_row_schema;
ALTER TABLE public.dfc_transform_chunk
    ADD CONSTRAINT ck_transform_chunk_row_schema CHECK (
        row_schema IS NULL
        OR (
            jsonb_typeof(row_schema) = 'object'
            AND (row_schema -> 'schema_version') = '1'::jsonb
        )
    );

COMMENT ON COLUMN public.dfc_transform_chunk.row_schema IS
    'mpack 冻结行 schema 文档（dfc-row-schema-v1 的 S，与 dfc_source_plan.read_spec.row_schema 同形状）；封块时写入，历史行为 NULL —— 读侧必须隔离而非猜列序';

-- 20. 控制服务的维护意图窗口（可观测性 §6.3「预期停止」；部署与运维 §4.5「停机维护」）。
--     判定口径：控制服务（api/sched/resource/node）的退出只有**与该目标/进程代次匹配、
--     退出前已冻结且仍有效**的维护意图才证明「预期停止」；`exit 0`、收到 SIGTERM、
--     走 shutdown 代码路径本身都不豁免，缺意图的可信退出仍按非预期退出报警
--     （`docs/design/可观测性.md:229`）。窗口不是全局静音：最长 900 秒、不自动延长、
--     到期重新授权；只解释预期内的短暂未就绪/旧 lease 等待，不改写原始观测、
--     不确认或清除真实故障（`docs/design/部署与运维.md:255`）。
--     判定与读取在 `dfc/services/system/maintenance.py`（`active_window`），
--     调用点是 `dfc/cli/monitor.py::Supervisor._record_exit`。
--     `component IS NULL` = 用户级全局窗口（scope 必须是 `user_all`）；
--     具体角色窗口（scope `control_service`）只解释该角色的停止。
--     `owner_instance` 是登记时的进程身份（`role@host:pid`，与
--     `dfc.services.system.self_status.instance_id` 同形），空表示不绑定代次。
CREATE TABLE IF NOT EXISTS public.dfc_maintenance_window (
    id             text        PRIMARY KEY,
    scope          text        NOT NULL,
    component      text,
    owner_instance text,
    owner_epoch    bigint,
    operation_ref  text,
    reason         text        NOT NULL,
    actor_id       text        NOT NULL,
    starts_at      timestamptz NOT NULL,
    ends_at        timestamptz NOT NULL,
    cancelled_at   timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_maintenance_window_scope
        CHECK (scope IN ('control_service', 'user_all')),
    CONSTRAINT ck_maintenance_window_component
        CHECK (
            (scope = 'user_all' AND component IS NULL)
            OR (
                scope = 'control_service'
                AND component IN ('api', 'sched', 'resource', 'node')
            )
        ),
    CONSTRAINT ck_maintenance_window_order CHECK (ends_at > starts_at),
    -- 最长 900 秒，不自动延长：窗口不能变成长期静音开关。
    CONSTRAINT ck_maintenance_window_length
        CHECK (ends_at - starts_at <= interval '900 seconds'),
    CONSTRAINT ck_maintenance_window_reason CHECK (length(reason) > 0),
    CONSTRAINT ck_maintenance_window_actor CHECK (length(actor_id) > 0)
);

COMMENT ON TABLE public.dfc_maintenance_window IS
    '控制服务的维护意图窗口：仅当退出前已冻结且仍有效、并与目标/进程代次匹配时才证明「预期停止」；最长 900 秒不自动延长，不是全局静音';
COMMENT ON COLUMN public.dfc_maintenance_window.scope IS
    'control_service（针对单个逻辑角色）| user_all（用户级全局窗口，component 必须空）';
COMMENT ON COLUMN public.dfc_maintenance_window.component IS
    '逻辑角色闭集 api|sched|resource|node；user_all 为 NULL。命中判定只认 NULL（全局）或等值，不做模式匹配';
COMMENT ON COLUMN public.dfc_maintenance_window.owner_instance IS
    '登记时的进程身份 role@host:pid（与 self_status.instance_id 同形），用于代次匹配；空表示不绑定代次，只适合停机类操作';
COMMENT ON COLUMN public.dfc_maintenance_window.owner_epoch IS
    '登记时该角色原 owner 代次，供变更关联与审计；不影响命中判定（代次匹配用 owner_instance）';
COMMENT ON COLUMN public.dfc_maintenance_window.operation_ref IS
    '关联的变更/工单引用（发布单号等），用于事后把告警和变更对上';
COMMENT ON COLUMN public.dfc_maintenance_window.reason IS
    '登记理由：为什么这次停止是预期内的';
COMMENT ON COLUMN public.dfc_maintenance_window.actor_id IS
    '授权登记人（账号 ID）；审计与「谁批的停机」都靠它';
COMMENT ON COLUMN public.dfc_maintenance_window.cancelled_at IS
    '提前撤销时刻；非空即失效，判定一律不命中';

-- 命中查询走这条部分索引：按组件取未取消窗口，再按时间过滤。
CREATE INDEX IF NOT EXISTS ix_maintenance_window_component
    ON public.dfc_maintenance_window (component, ends_at)
    WHERE cancelled_at IS NULL;

--
-- 独立节点心跳游标（接口 §9.13.0，定稿 83）：每个 (node_id, principal, boot_id) 一条。
-- 存在的理由：普通 reports 不再推进 heartbeat_at，心跳必须有独立、可重放的防重放游标，
-- 否则「同序号重放延命」「旧 boot 复活」都无从判定。
--

CREATE TABLE IF NOT EXISTS public.dfc_node_heartbeat_cursor (
    node_id text NOT NULL,
    principal text NOT NULL,
    boot_id text NOT NULL,
    last_heartbeat_seq bigint NOT NULL,
    last_nonce text NOT NULL,
    payload_sha256 text NOT NULL,
    last_received_at timestamp with time zone NOT NULL,
    last_receipt jsonb NOT NULL,
    closed_at timestamp with time zone,
    CONSTRAINT ck_node_heartbeat_cursor_seq CHECK ((last_heartbeat_seq > 0)),
    CONSTRAINT pk_node_heartbeat_cursor PRIMARY KEY (node_id, principal, boot_id)
);

COMMENT ON TABLE public.dfc_node_heartbeat_cursor IS
    '独立节点心跳的防重放游标：键 (node_id, principal, boot_id)，与 report_seq 通道完全分离；closed_at 非空即 tombstone，旧 boot 不得复活';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.last_heartbeat_seq IS
    '已接受的最大心跳序号（1..2^63-1，严格递增，允许缺号）';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.last_nonce IS
    '最近一次新序号所用的 nonce；相同 nonce 配新序号即 node.report_conflict';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.payload_sha256 IS
    '该序号心跳体的规范摘要：同序号同摘要为重放（回 200 原回执），不同摘要为 node.report_conflict';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.last_received_at IS
    '服务端取锁后的数据库实际时钟；心跳推进与该时间戳取同一个值';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.last_receipt IS
    '首次接受时返回给客户端的回执原文；重放必须逐字回放，不得因时间推移重新计算';
COMMENT ON COLUMN public.dfc_node_heartbeat_cursor.closed_at IS
    'boot 关闭时刻（tombstone）；非空后该 boot 的后续心跳一律 node.report_out_of_order';

-- O09 求值上下文（`docs/design/数织云DFC架构设计.md:712`：dfc-eval-context-v1）。
-- 受理时与执行身份**同事务原子写入**，此后只读：seed_hex 是 CSPRNG 32 字节的小写
-- 十六进制，clock_ms 是受理时刻的毫秒，rng_algorithm 是运行期逐字校验的算法名。
-- 历史执行（本列上线前受理）保持 NULL，派工侧须显式放行才允许以不可重放方式继续。
ALTER TABLE public.dfc_execution ADD COLUMN IF NOT EXISTS eval_context jsonb;

ALTER TABLE public.dfc_execution DROP CONSTRAINT IF EXISTS ck_execution_eval_context;
ALTER TABLE public.dfc_execution ADD CONSTRAINT ck_execution_eval_context CHECK (
    eval_context IS NULL
    OR (
        jsonb_typeof(eval_context) = 'object'
        AND eval_context ? 'version'
        AND eval_context ? 'clock_ms'
        AND eval_context ? 'seed_hex'
        AND eval_context ? 'rng_algorithm'
        AND eval_context ? 'eval_identity'
        AND jsonb_typeof(eval_context -> 'version') = 'number'
        AND jsonb_typeof(eval_context -> 'clock_ms') = 'number'
        AND jsonb_typeof(eval_context -> 'seed_hex') = 'string'
        AND jsonb_typeof(eval_context -> 'rng_algorithm') = 'string'
        AND jsonb_typeof(eval_context -> 'eval_identity') = 'array'
    )
);

COMMENT ON COLUMN public.dfc_execution.eval_context IS
    '受理时原子冻结的求值上下文（dfc-eval-context-v1）：{version,clock_ms,seed_hex,rng_algorithm,eval_identity}；只读，运行期据此派生 $random/$shuffle 与 $now，不得重算';

COMMIT;
