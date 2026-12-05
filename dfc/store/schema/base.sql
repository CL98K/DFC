--
-- PostgreSQL database dump
--


-- Dumped from database version 19.0
-- Dumped by pg_dump version 19.0

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_table_access_method = heap;

--
-- Name: dfc_alert; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_alert (
    id text NOT NULL,
    level text NOT NULL,
    type text NOT NULL,
    title text NOT NULL,
    target text,
    ts timestamp with time zone NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    acked_at timestamp with time zone,
    acked_by text,
    revision bigint DEFAULT 1 NOT NULL,
    workspace_id text,
    flow_id text,
    execution_id text,
    step_id text,
    node_id text,
    resource_kind text,
    resource_id text,
    component text,
    role text,
    epoch bigint,
    last_seen_at timestamp with time zone,
    safe_message text,
    trace_id text,
    evidence_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    scope text NOT NULL,
    condition_state character varying(16) DEFAULT 'active'::character varying NOT NULL,
    resolved_at timestamp with time zone,
    resolution_reason text,
    CONSTRAINT ck_alert_condition_state CHECK (((condition_state)::text = ANY ((ARRAY['active'::character varying, 'resolved'::character varying])::text[]))),
    CONSTRAINT ck_alert_level_code CHECK (((level IS NULL) OR (level = ANY (ARRAY['critical'::text, 'warning'::text, 'info'::text])) OR (level ~ '[^\x00-\x7F]'::text))),
    CONSTRAINT ck_alert_resolved_at CHECK ((((condition_state)::text <> 'resolved'::text) OR (resolved_at IS NOT NULL))),
    CONSTRAINT ck_alert_scope CHECK ((scope = ANY (ARRAY['platform'::text, 'workspace'::text])))
);


--
-- Name: COLUMN dfc_alert.component; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_alert.component IS '告警产生方组件（如 dfc-sched/retention、dfc-worker、dfc-worker/step-runner）。可空仅因历史行不可重建（架构 :4182 设计 DDL 可空）；新写入必须给可定位值，不做伪推导。见 D-237';


--
-- Name: COLUMN dfc_alert.role; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_alert.role IS '告警产生方角色（如 scheduler、worker）。可空仅因历史行不可重建（架构 :4182 设计 DDL 可空）；新写入必须给可定位值，不做伪推导。见 D-237';


--
-- Name: COLUMN dfc_alert.condition_state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_alert.condition_state IS '条件状态 active|resolved，与 status（open|acknowledged）正交；确认告警不推断已恢复。';


--
-- Name: COLUMN dfc_alert.resolved_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_alert.resolved_at IS '条件恢复瞬时；condition_state=resolved 时必填（ck_alert_resolved_at）。';


--
-- Name: COLUMN dfc_alert.resolution_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_alert.resolution_reason IS '恢复原因码：data_resumed（source 有新记录）/ monitoring_ended（正常终止、禁用或停止监测）。';


--
-- Name: dfc_alert_legacy_quarantine; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_alert_legacy_quarantine (
    legacy_id text NOT NULL,
    legacy_payload jsonb NOT NULL,
    quarantine_reason text NOT NULL,
    quarantined_at timestamp with time zone NOT NULL,
    reviewed_by text,
    resolved_alert_id text
);


--
-- Name: dfc_asset_folder; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_asset_folder (
    id text NOT NULL,
    workspace_id text NOT NULL,
    parent_id text,
    name text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_asset_snapshot; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_asset_snapshot (
    snapshot_id text NOT NULL,
    workspace_id text NOT NULL,
    asset_kind text NOT NULL,
    asset_id text NOT NULL,
    kind text NOT NULL,
    source_draft_revision bigint NOT NULL,
    version text,
    build_id text,
    restored_from text,
    snapshot_json jsonb NOT NULL,
    content_hash text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    schema_version integer DEFAULT 1 NOT NULL,
    CONSTRAINT ck_snapshot_asset_kind CHECK ((asset_kind = ANY (ARRAY['model'::text, 'flow'::text]))),
    CONSTRAINT ck_snapshot_kind CHECK ((kind = ANY (ARRAY['build_snapshot'::text, 'published'::text])))
);


--
-- Name: COLUMN dfc_asset_snapshot.schema_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_asset_snapshot.schema_version IS '快照结构版本；默认取 SNAPSHOT_SCHEMA_VERSION，读取时优先读该列，快照 JSON 内的同名字段为兼容保留';


--
-- Name: dfc_asset_transfer; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_asset_transfer (
    id text NOT NULL,
    workspace_id_from text NOT NULL,
    workspace_id_to text NOT NULL,
    mode text NOT NULL,
    plan_hash text NOT NULL,
    plan_json jsonb NOT NULL,
    state text DEFAULT 'planned'::text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    applied_at timestamp with time zone,
    revision bigint DEFAULT 1 NOT NULL,
    CONSTRAINT ck_asset_transfer_distinct CHECK ((workspace_id_from <> workspace_id_to)),
    CONSTRAINT ck_asset_transfer_mode CHECK ((mode = 'copy_new_ids'::text)),
    CONSTRAINT ck_asset_transfer_state CHECK ((state = ANY (ARRAY['planned'::text, 'applied'::text, 'expired'::text])))
);


--
-- Name: dfc_audit; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_audit (
    id bigint NOT NULL,
    ts timestamp with time zone NOT NULL,
    user_id text,
    account text NOT NULL,
    name text NOT NULL,
    role text NOT NULL,
    action text NOT NULL,
    target text,
    result text NOT NULL,
    ip text,
    trace_id text,
    workspace_id text,
    target_kind text,
    target_id text,
    before_revision bigint,
    after_revision bigint,
    masked_summary text,
    change_summary jsonb DEFAULT '{}'::jsonb NOT NULL,
    input_frame bytea,
    CONSTRAINT ck_audit_change_summary_object CHECK ((jsonb_typeof(change_summary) = 'object'::text))
);


--
-- Name: COLUMN dfc_audit.ts; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.ts IS '审计发生时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS。';


--
-- Name: COLUMN dfc_audit.trace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.trace_id IS '产生该审计事件的请求 trace id，便于与日志串联';


--
-- Name: COLUMN dfc_audit.workspace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.workspace_id IS '事件所属工作空间，平台级事件为 NULL';


--
-- Name: COLUMN dfc_audit.target_kind; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.target_kind IS '操作对象种类（user / role / workspace_member 等）';


--
-- Name: COLUMN dfc_audit.target_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.target_id IS '操作对象标识';


--
-- Name: COLUMN dfc_audit.before_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.before_revision IS '变更前资源版本，未知为 NULL';


--
-- Name: COLUMN dfc_audit.after_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.after_revision IS '变更后资源版本，未知为 NULL';


--
-- Name: COLUMN dfc_audit.masked_summary; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.masked_summary IS '给人和列表页看的一行中文摘要（白名单字段，240 字符内）；结构化快照见 change_summary。';


--
-- Name: COLUMN dfc_audit.change_summary; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.change_summary IS '结构化变更摘要（脱敏后的事实快照，JSON 对象）；空对象表示该动作没有结构化摘要。凭据、令牌、密文、连接串原文一律不得写入，由写入层先行脱敏。';


--
-- Name: COLUMN dfc_audit.input_frame; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_audit.input_frame IS '交互终端原始输入帧例外：按 D-15/D-117/D-244 保留完整原帧，不脱敏、不截断、不合并；仅 terminal 会话写入';


--
-- Name: dfc_audit_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.dfc_audit ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.dfc_audit_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: dfc_backup_catalog_generation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_backup_catalog_generation (
    generation_id text NOT NULL,
    manifest_hash text NOT NULL,
    head_sequence bigint,
    usable boolean DEFAULT false NOT NULL,
    state text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    promoted_at timestamp with time zone,
    released_at timestamp with time zone,
    released_by text,
    release_reason text,
    recorded_by text,
    checked_at timestamp with time zone,
    check_reason text,
    CONSTRAINT ck_backup_catalog_generation_head_sequence CHECK (((head_sequence IS NULL) OR (head_sequence > 0))),
    CONSTRAINT ck_backup_catalog_generation_released CHECK (((state <> 'released'::text) OR ((released_at IS NOT NULL) AND (usable = false)))),
    CONSTRAINT ck_backup_catalog_generation_state CHECK ((state = ANY (ARRAY['verified'::text, 'quarantined'::text, 'released'::text]))),
    CONSTRAINT ck_backup_catalog_generation_usable CHECK (((state = 'verified'::text) OR (usable = false)))
);


--
-- Name: TABLE dfc_backup_catalog_generation; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_backup_catalog_generation IS '备份 catalog 镜像台账（真值在文件系统 catalog root，见 backup_catalog.py）；usable=true 等价于「从全部声明副本回读并通过 manifest 验签」；PG 丢失不影响文件 catalog 恢复';


--
-- Name: COLUMN dfc_backup_catalog_generation.head_sequence; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_backup_catalog_generation.head_sequence IS '推进到 HEAD 时的序号（单调递增）；NULL 表示从未成为可用恢复点';


--
-- Name: COLUMN dfc_backup_catalog_generation.check_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_backup_catalog_generation.check_reason IS '最近一次回读校验的失败摘要（非秘密）；空表示全部通过';


--
-- Name: dfc_backup_catalog_ref; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_backup_catalog_ref (
    generation_id text NOT NULL,
    holder_kind text NOT NULL,
    holder_id text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_backup_catalog_ref_holder_kind CHECK ((holder_kind = ANY (ARRAY['drill'::text, 'tombstone'::text, 'audit'::text, 'manual'::text])))
);


--
-- Name: TABLE dfc_backup_catalog_ref; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_backup_catalog_ref IS '备份 catalog 引用镜像（drill/tombstone/audit/manual 持有者）；有引用的代不允许 release，真值在文件 refs/ 下';


--
-- Name: dfc_backup_drill; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_backup_drill (
    id text NOT NULL,
    run_id text NOT NULL,
    planned_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone NOT NULL,
    restored_tables integer,
    verified_ok boolean NOT NULL,
    verification_detail text NOT NULL,
    rpo_seconds bigint,
    rto_seconds bigint,
    approved_by text,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT ck_backup_drill_rpo CHECK (((rpo_seconds IS NULL) OR (rpo_seconds >= 0))),
    CONSTRAINT ck_backup_drill_rto CHECK (((rto_seconds IS NULL) OR (rto_seconds >= 0))),
    CONSTRAINT ck_backup_drill_tables CHECK (((restored_tables IS NULL) OR (restored_tables >= 0))),
    CONSTRAINT ck_backup_drill_verified CHECK (((verified_ok = false) OR ((restored_tables IS NOT NULL) AND (rto_seconds IS NOT NULL)))),
    CONSTRAINT ck_backup_drill_window CHECK ((finished_at >= started_at))
);


--
-- Name: dfc_backup_run; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_backup_run (
    id text NOT NULL,
    run_key text,
    kind text NOT NULL,
    state text NOT NULL,
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone,
    size_bytes bigint,
    checksum_sha256 text,
    artifact_ref text,
    completed_tables integer,
    schema_version integer,
    duration_ms bigint,
    rpo_seconds bigint,
    rpo_target_seconds integer DEFAULT 900 NOT NULL,
    error_code text,
    error_detail text,
    triggered_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT ck_backup_run_duration CHECK (((duration_ms IS NULL) OR (duration_ms >= 0))),
    CONSTRAINT ck_backup_run_failed_error CHECK (((state <> 'failed'::text) OR (error_code IS NOT NULL))),
    CONSTRAINT ck_backup_run_finished CHECK (((state = ANY (ARRAY['succeeded'::text, 'failed'::text])) = (finished_at IS NOT NULL))),
    CONSTRAINT ck_backup_run_kind CHECK ((kind = ANY (ARRAY['full'::text, 'incremental'::text, 'drill'::text]))),
    CONSTRAINT ck_backup_run_rpo CHECK (((rpo_seconds IS NULL) OR (rpo_seconds >= 0))),
    CONSTRAINT ck_backup_run_rpo_target CHECK ((rpo_target_seconds > 0)),
    CONSTRAINT ck_backup_run_size CHECK (((size_bytes IS NULL) OR (size_bytes >= 0))),
    CONSTRAINT ck_backup_run_state CHECK ((state = ANY (ARRAY['running'::text, 'succeeded'::text, 'failed'::text, 'unknown'::text]))),
    CONSTRAINT ck_backup_run_succeeded_artifact CHECK (((state <> 'succeeded'::text) OR ((finished_at IS NOT NULL) AND (size_bytes IS NOT NULL) AND (checksum_sha256 IS NOT NULL) AND (artifact_ref IS NOT NULL)))),
    CONSTRAINT ck_backup_run_tables CHECK (((completed_tables IS NULL) OR (completed_tables >= 0)))
);


--
-- Name: dfc_build_intent; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_build_intent (
    id text NOT NULL,
    model_id text NOT NULL,
    draft_revision bigint NOT NULL,
    target_version text NOT NULL,
    owner_instance_id text,
    frozen_candidates jsonb NOT NULL,
    snapshot_json jsonb NOT NULL,
    state text NOT NULL,
    attempt integer DEFAULT 0 NOT NULL,
    lease_until timestamp with time zone,
    result_json jsonb,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_build_intent_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'running'::text, 'succeeded'::text, 'failed'::text])))
);


--
-- Name: dfc_build_node_receipt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_build_node_receipt (
    build_id text NOT NULL,
    attempt bigint NOT NULL,
    node_id text NOT NULL,
    candidate_id text NOT NULL,
    manifest_hash text NOT NULL,
    report jsonb NOT NULL
);


--
-- Name: dfc_datasource; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_datasource (
    id text NOT NULL,
    name text NOT NULL,
    type text NOT NULL,
    type_label text NOT NULL,
    host text NOT NULL,
    db_name text DEFAULT ''::text NOT NULL,
    db_user text NOT NULL,
    cred_cipher text,
    status text DEFAULT 'unknown'::text NOT NULL,
    table_count integer DEFAULT 0 NOT NULL,
    last_probe timestamp with time zone,
    remark text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    source_class text DEFAULT 'sql'::text NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_by text,
    workspace_id text NOT NULL,
    folder_id text,
    revision bigint DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT ck_datasource_source_class CHECK ((source_class = ANY (ARRAY['sql'::text, 'nosql'::text, 'mq'::text, 'object'::text, 'file'::text]))),
    CONSTRAINT ck_datasource_status CHECK ((status = ANY (ARRAY['unknown'::text, 'connected'::text, 'error'::text])))
);


--
-- Name: COLUMN dfc_datasource.last_probe; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_datasource.last_probe IS '最近一次连通性探测时刻；从未探测为 NULL';


--
-- Name: dfc_delivery_capability; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_delivery_capability (
    capability_id text NOT NULL,
    display_name text NOT NULL,
    parameters_json jsonb NOT NULL,
    max_parameters bigint NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: TABLE dfc_delivery_capability; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_delivery_capability IS '契约 :1786 预注册补偿能力：parameters_json 里每个允许参数声明 type/required/max_items；不在表内的 capability_id 一律拒绝';


--
-- Name: COLUMN dfc_delivery_capability.parameters_json; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_delivery_capability.parameters_json IS '参数规格：{"<name>": {"type": "string|integer|boolean|string_list", "required": bool, "max_items": n}}';


--
-- Name: dfc_delivery_reconciliation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_delivery_reconciliation (
    reconciliation_id text NOT NULL,
    execution_id text NOT NULL,
    delivery_id text NOT NULL,
    workspace_id text NOT NULL,
    decision text NOT NULL,
    state text NOT NULL,
    isolation_evidence_summary text NOT NULL,
    external_receipt_summary text,
    compensation_json jsonb,
    plan_hash text,
    approved_plan_json jsonb,
    approved_plan_id text,
    effects_json jsonb NOT NULL,
    effect_count bigint NOT NULL,
    proposal_hash text NOT NULL,
    proposed_by text NOT NULL,
    proposed_by_id text NOT NULL,
    proposed_at timestamp with time zone NOT NULL,
    reviewed_by text,
    reviewed_by_id text,
    reviewed_at timestamp with time zone,
    review_note text,
    state_revision bigint NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_delivery_reconciliation_decision_check CHECK ((decision = ANY (ARRAY['confirmed_applied'::text, 'confirmed_not_applied'::text, 'manual_compensation'::text]))),
    CONSTRAINT dfc_delivery_reconciliation_state_check CHECK ((state = ANY (ARRAY['proposed'::text, 'approved'::text, 'rejected'::text, 'superseded'::text])))
);


--
-- Name: TABLE dfc_delivery_reconciliation; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_delivery_reconciliation IS '交付人工处置提案（契约 §9.12）：一行一次提案，state=proposed 待复核；approved/rejected 后不可改写';


--
-- Name: COLUMN dfc_delivery_reconciliation.effects_json; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_delivery_reconciliation.effects_json IS '提案时冻结的全部 BLOCKED_UNKNOWN effect 身份（execution/step/partition/chunk + payload_sha256 + 原 attempt/epoch）';


--
-- Name: COLUMN dfc_delivery_reconciliation.proposal_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_delivery_reconciliation.proposal_hash IS '对冻结内容（decision/effects/isolation_evidence/receipt/compensation/note/state_revision）的 JCS sha256';


--
-- Name: COLUMN dfc_delivery_reconciliation.state_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_delivery_reconciliation.state_revision IS '提案提交后的 delivery.state_revision 快照；复核 CAS 以较新者为准';


--
-- Name: dfc_delivery_reconciliation_effect; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_delivery_reconciliation_effect (
    reconciliation_id text NOT NULL,
    execution_id text NOT NULL,
    step_id text NOT NULL,
    partition_id text NOT NULL,
    chunk_id text NOT NULL,
    payload_sha256 text NOT NULL,
    idempotency_key text NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    state_before text NOT NULL,
    state_after text,
    applied_at timestamp with time zone
);


--
-- Name: TABLE dfc_delivery_reconciliation_effect; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_delivery_reconciliation_effect IS '契约 :1787「批准计划及每条 dfc_sink_effect 关联」：复核批准时同事务写入 state_after/applied_at';


--
-- Name: COLUMN dfc_delivery_reconciliation_effect.state_after; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_delivery_reconciliation_effect.state_after IS 'confirmed_applied→SUCCEEDED、confirmed_not_applied→KNOWN_FAILED；未批准为 NULL';


--
-- Name: dfc_dependency_status_revision_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.dfc_dependency_status_revision_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: dfc_dependency_status; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_dependency_status (
    component text NOT NULL,
    liveness text NOT NULL,
    readiness text NOT NULL,
    checked_at timestamp with time zone,
    last_success_at timestamp with time zone,
    received_at timestamp with time zone NOT NULL,
    evidence_source text NOT NULL,
    quality text NOT NULL,
    quality_reason text,
    evidence_revision bigint DEFAULT nextval('public.dfc_dependency_status_revision_seq'::regclass) NOT NULL,
    CONSTRAINT ck_dependency_status_liveness CHECK ((liveness = ANY (ARRAY['alive'::text, 'exited'::text, 'unknown'::text]))),
    CONSTRAINT ck_dependency_status_quality CHECK ((quality = ANY (ARRAY['valid'::text, 'unknown'::text]))),
    CONSTRAINT ck_dependency_status_readiness CHECK ((readiness = ANY (ARRAY['ready'::text, 'not_ready'::text, 'unknown'::text]))),
    CONSTRAINT ck_dependency_status_revision_positive CHECK ((evidence_revision > 0)),
    CONSTRAINT ck_dependency_status_unknown_reason CHECK (((quality <> 'unknown'::text) OR (quality_reason IS NOT NULL))),
    CONSTRAINT ck_dependency_status_valid_time CHECK (((quality <> 'valid'::text) OR (checked_at IS NOT NULL)))
);


--
-- Name: TABLE dfc_dependency_status; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_dependency_status IS '依赖组件（如 PostgreSQL）存活状态：只保留最近一次安全事实 + 证据版本，不存时间序列（设计缺口，待并入契约 §9.17）';


--
-- Name: COLUMN dfc_dependency_status.checked_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_dependency_status.checked_at IS '最近一次探测尝试时刻（成功或失败都更新）；失败不冒充当前状态';

--
-- Name: COLUMN dfc_dependency_status.last_success_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_dependency_status.last_success_at IS '最近一次探测成功时刻；失败时保留旧值，首次即失败时为 NULL';


--
-- Name: COLUMN dfc_dependency_status.quality_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_dependency_status.quality_reason IS 'quality=unknown 时说明原因（探测失败/未探测），quality=valid 时为 NULL';


--
-- Name: dfc_ds_column; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_ds_column (
    ds_id text NOT NULL,
    schema_name text DEFAULT ''::text NOT NULL,
    table_name text NOT NULL,
    ordinal integer NOT NULL,
    col_name text NOT NULL,
    data_type text NOT NULL,
    nullable integer DEFAULT 1 NOT NULL,
    key_kind text DEFAULT ''::text NOT NULL,
    comment text
);


--
-- Name: dfc_ds_table; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_ds_table (
    ds_id text NOT NULL,
    table_name text NOT NULL,
    schema_name text DEFAULT ''::text NOT NULL,
    comment text,
    row_est integer,
    primary_key text,
    probed_at timestamp with time zone NOT NULL
);


--
-- Name: COLUMN dfc_ds_table.probed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_ds_table.probed_at IS '数据源最近一次元数据探测完成时刻（TIMESTAMPTZ）；写入侧必须给 aware 瞬时，不能塞墙钟串。';


--
-- Name: dfc_edge_checkpoint; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_edge_checkpoint (
    execution_id text NOT NULL,
    edge_id text NOT NULL,
    partition_id text NOT NULL,
    committed_ordinal bigint DEFAULT '-1'::integer NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_edge_chunk; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_edge_chunk (
    execution_id text NOT NULL,
    edge_id text NOT NULL,
    partition_id text NOT NULL,
    ordinal bigint NOT NULL,
    chunk_id text NOT NULL,
    producer_step_id text NOT NULL,
    producer_partition_id text NOT NULL,
    output_index bigint NOT NULL,
    kind text NOT NULL,
    payload_sha256 text NOT NULL,
    payload_bytes bigint NOT NULL,
    row_count integer NOT NULL,
    envelope jsonb NOT NULL,
    envelope_sha256 text NOT NULL,
    wire_bytes bigint NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    owner_instance_id text NOT NULL,
    lease_until timestamp with time zone NOT NULL,
    trace_id text NOT NULL,
    publish_state text NOT NULL,
    reserved_messages bigint NOT NULL,
    reserved_bytes bigint NOT NULL,
    consumer_state text NOT NULL,
    broker_sequence bigint,
    prepared_at timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    consumed_at timestamp with time zone,
    encoding_version text,
    CONSTRAINT ck_edge_chunk_encoding_version CHECK (((encoding_version IS NULL) OR (btrim(encoding_version) <> ''::text))),
    CONSTRAINT dfc_edge_chunk_consumer_state_check CHECK ((consumer_state = ANY (ARRAY['PENDING'::text, 'ACKED'::text, 'BLOCKED_UNKNOWN'::text]))),
    CONSTRAINT dfc_edge_chunk_kind_check CHECK ((kind = ANY (ARRAY['DATA'::text, 'ZERO'::text, 'EOF'::text]))),
    CONSTRAINT dfc_edge_chunk_payload_bytes_check CHECK (((payload_bytes >= 0) AND (payload_bytes <= 8388608))),
    CONSTRAINT dfc_edge_chunk_publish_state_check CHECK ((publish_state = ANY (ARRAY['PREPARED'::text, 'PUBLISHED'::text]))),
    CONSTRAINT dfc_edge_chunk_reserved_bytes_check CHECK ((reserved_bytes >= 0)),
    CONSTRAINT dfc_edge_chunk_reserved_messages_check CHECK ((reserved_messages >= 0)),
    CONSTRAINT dfc_edge_chunk_wire_bytes_check CHECK ((wire_bytes >= 0))
);


--
-- Name: COLUMN dfc_edge_chunk.encoding_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_edge_chunk.encoding_version IS '边上块编码版本，写入时必填；历史行可能为 NULL，NULL 视为无法确认编码';


--
-- Name: dfc_exec_chunk; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_exec_chunk (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    partition_id text DEFAULT '__single__'::text NOT NULL,
    chunk_id text NOT NULL,
    edge_id text DEFAULT '__source__'::text NOT NULL,
    output_index bigint,
    parent_chunk_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    payload_sha256 text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    trace_id text NOT NULL,
    chunk_no bigint,
    kind text NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    rows integer NOT NULL,
    bytes integer NOT NULL,
    status text NOT NULL,
    close_reason text NOT NULL,
    cost_ms integer,
    worker text,
    created_at timestamp with time zone NOT NULL,
    encoding_version text,
    CONSTRAINT ck_exec_chunk_encoding_version CHECK (((encoding_version IS NULL) OR (btrim(encoding_version) <> ''::text))),
    CONSTRAINT dfc_exec_chunk_kind_check CHECK ((kind = ANY (ARRAY['DATA'::text, 'ZERO'::text, 'EOF'::text])))
);


--
-- Name: COLUMN dfc_exec_chunk.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_chunk.created_at IS '执行块生成时刻（TIMESTAMPTZ）；实时流的回看窗口按它过滤，写入侧给 aware 瞬时。';


--
-- Name: COLUMN dfc_exec_chunk.encoding_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_chunk.encoding_version IS '执行块编码版本（如 pickle5-v1 / utf8-json-v1）；历史行可能为 NULL（旧实现未记），NULL 视为无法确认编码，读取按隔离处理（execution.chunk_encoding_unsupported）';


--
-- Name: dfc_exec_log; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_exec_log (
    id bigint NOT NULL,
    execution_id text NOT NULL,
    step_id text,
    ts timestamp with time zone NOT NULL,
    level text NOT NULL,
    msg text NOT NULL,
    trace_id text,
    workspace_id text NOT NULL,
    scope text DEFAULT 'workspace'::text NOT NULL,
    flow_id text,
    attempt integer,
    epoch bigint,
    node_id text,
    component text,
    role text,
    event_code text,
    safe_message text,
    CONSTRAINT ck_exec_log_scope CHECK ((scope = 'workspace'::text))
);


--
-- Name: COLUMN dfc_exec_log.ts; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_log.ts IS '执行日志时刻（TIMESTAMPTZ）；保留期按它清理，写入侧给 aware 瞬时。';


--
-- Name: dfc_exec_log_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.dfc_exec_log ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.dfc_exec_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: dfc_exec_step; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_exec_step (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    name text NOT NULL,
    status text NOT NULL,
    epoch bigint DEFAULT 0 NOT NULL,
    attempt bigint DEFAULT 0 NOT NULL,
    lease_id text,
    owner_instance_id text,
    reservation_id text,
    worker text,
    blocks_in integer DEFAULT 0 NOT NULL,
    blocks_out integer DEFAULT 0 NOT NULL,
    rows integer DEFAULT 0 NOT NULL,
    lag integer DEFAULT 0 NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    cost_ms integer,
    lease_expire timestamp with time zone,
    fail_reason text,
    rev integer DEFAULT 0 NOT NULL,
    heartbeat_policy jsonb
);


--
-- Name: COLUMN dfc_exec_step.started_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_step.started_at IS '步骤开跑时刻（TIMESTAMPTZ，可空：尚未开始）；历史空串已在本迁移转成 NULL，判定未开始请用 IS NULL，不要与 '''' 比较。';


--
-- Name: COLUMN dfc_exec_step.finished_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_step.finished_at IS '步骤进入终态的时刻（TIMESTAMPTZ，可空：尚未结束）；与 started_at 一起用于耗时与卡死判定。';


--
-- Name: COLUMN dfc_exec_step.heartbeat_policy; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_exec_step.heartbeat_policy IS '每次授租冻结的心跳配置；无租约时NULL，不随全局配置追溯改变';


--
-- Name: dfc_execution; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_execution (
    id text NOT NULL,
    flow_id text NOT NULL,
    release text NOT NULL,
    run_id text NOT NULL,
    status text NOT NULL,
    trigger_kind text NOT NULL,
    trace_id text NOT NULL,
    parent_trace_id text,
    parent_id text,
    started_at timestamp with time zone NOT NULL,
    stopped_at timestamp with time zone,
    elapsed_ms integer,
    blocks_total integer DEFAULT 0 NOT NULL,
    blocks_done integer DEFAULT 0 NOT NULL,
    rows_total integer DEFAULT 0 NOT NULL,
    steps_done integer DEFAULT 0 NOT NULL,
    steps_total integer DEFAULT 0 NOT NULL,
    created_by text,
    home_node text,
    flow_owner text NOT NULL,
    control_intent text DEFAULT 'run'::text NOT NULL,
    control_revision bigint DEFAULT 0 NOT NULL,
    recovery_state text DEFAULT 'checking'::text NOT NULL,
    recovery_reason text,
    finalized_at timestamp with time zone,
    bus_state text DEFAULT 'planned'::text NOT NULL,
    bus_manifest jsonb DEFAULT '{}'::jsonb NOT NULL,
    bus_placement jsonb,
    bus_placement_revision bigint DEFAULT 0 NOT NULL,
    broker_node_id text,
    rev integer DEFAULT 0 NOT NULL,
    workspace_id text NOT NULL,
    resource_control_revision bigint DEFAULT 1 NOT NULL,
    CONSTRAINT ck_execution_resource_control_revision CHECK ((resource_control_revision > 0)),
    CONSTRAINT dfc_execution_bus_state_check CHECK ((bus_state = ANY (ARRAY['planned'::text, 'provisioning'::text, 'ready'::text, 'cleanup_pending'::text, 'deleting'::text, 'deleted'::text]))),
    CONSTRAINT dfc_execution_recovery_state_check CHECK ((recovery_state = ANY (ARRAY['checking'::text, 'ready'::text, 'blocked_unknown'::text, 'unrecoverable'::text])))
);


--
-- Name: COLUMN dfc_execution.started_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_execution.started_at IS '执行开跑时刻（TIMESTAMPTZ）；日/小时聚合按 Asia/Shanghai 解释，写入侧给 aware 瞬时。';


--
-- Name: COLUMN dfc_execution.stopped_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_execution.stopped_at IS '执行停止时刻（TIMESTAMPTZ，可空）；写入侧给 aware 瞬时。';


--
-- Name: COLUMN dfc_execution.resource_control_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_execution.resource_control_revision IS '执行级资源更新请求的 CAS 基线，初值 1；独立于 control_revision';


--
-- Name: dfc_execution_resource_scope; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_execution_resource_scope (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    initial_resource_set_id text NOT NULL,
    active_resource_set_id text NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT dfc_execution_resource_scope_revision_check CHECK ((revision > 0))
);


--
-- Name: dfc_execution_resource_set; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_execution_resource_set (
    id text NOT NULL,
    execution_id text NOT NULL,
    step_id text NOT NULL,
    members jsonb NOT NULL,
    manifest_sha256 text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_execution_resource_set_members_check CHECK ((jsonb_typeof(members) = 'array'::text))
);


--
-- Name: dfc_file_input; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_file_input (
    id text NOT NULL,
    ds_id text NOT NULL,
    owner text NOT NULL,
    filename text NOT NULL,
    state text NOT NULL,
    byte_size bigint NOT NULL,
    sha256 text NOT NULL,
    format text NOT NULL,
    compression text NOT NULL,
    parse_options jsonb NOT NULL,
    schema_json jsonb,
    parser_version text,
    storage_ref text NOT NULL,
    manifest_hash text,
    generation bigint DEFAULT 0 NOT NULL,
    owner_instance_id text,
    lease_until timestamp with time zone,
    rev bigint DEFAULT 0 NOT NULL,
    last_error jsonb,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    workspace_id text NOT NULL,
    folder_id text,
    revision bigint DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT dfc_file_input_byte_size_check CHECK ((byte_size >= 0)),
    CONSTRAINT dfc_file_input_check CHECK (((compression = 'none'::text) OR (format = ANY (ARRAY['csv'::text, 'jsonl'::text])))),
    CONSTRAINT dfc_file_input_check1 CHECK (((state <> 'ready'::text) OR ((schema_json IS NOT NULL) AND (parser_version IS NOT NULL) AND (manifest_hash IS NOT NULL)))),
    CONSTRAINT dfc_file_input_compression_check CHECK ((compression = ANY (ARRAY['none'::text, 'gzip'::text]))),
    CONSTRAINT dfc_file_input_format_check CHECK ((format = ANY (ARRAY['csv'::text, 'jsonl'::text, 'xlsx'::text, 'parquet'::text]))),
    CONSTRAINT dfc_file_input_sha256_check CHECK ((sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT dfc_file_input_state_check CHECK ((state = ANY (ARRAY['staging'::text, 'uploaded'::text, 'validating'::text, 'ready'::text, 'failed'::text, 'deleting'::text, 'deleted'::text])))
);


--
-- Name: dfc_file_input_distribution; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_file_input_distribution (
    input_id text NOT NULL,
    distribution_id text NOT NULL,
    node_id text NOT NULL,
    generation bigint NOT NULL,
    manifest_hash text NOT NULL,
    owner_instance_id text,
    lease_until timestamp with time zone,
    rev bigint DEFAULT 0 NOT NULL,
    state text NOT NULL,
    receipt_sha256 text,
    receipt_bytes bigint,
    last_error jsonb,
    verified_at timestamp with time zone,
    CONSTRAINT dfc_file_input_distribution_state_check CHECK ((state = ANY (ARRAY['planned'::text, 'copying'::text, 'ready'::text, 'failed'::text, 'deleting'::text, 'deleted'::text])))
);


--
-- Name: dfc_file_input_pin; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_file_input_pin (
    input_id text NOT NULL,
    holder_kind text NOT NULL,
    holder_id text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_file_input_pin_holder_kind_check CHECK ((holder_kind = ANY (ARRAY['draft'::text, 'build'::text, 'release'::text, 'execution'::text, 'distribution'::text, 'backup'::text])))
);


--
-- Name: dfc_flow; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_flow (
    id text NOT NULL,
    name text NOT NULL,
    status text NOT NULL,
    release text,
    draft_revision bigint DEFAULT 1 NOT NULL,
    cron text,
    retention_age_min integer DEFAULT 60 NOT NULL,
    retention_bytes_gb integer DEFAULT 30 NOT NULL,
    max_chain integer DEFAULT 5 NOT NULL,
    owner text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    workspace_id text NOT NULL,
    folder_id text,
    deleted_at timestamp with time zone,
    promoted_at timestamp with time zone,
    publication_operation_id text
);


--
-- Name: COLUMN dfc_flow.retention_age_min; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow.retention_age_min IS '按时间保留的窗口（分钟），默认 60（架构设计 §5 表结构 / 契约 §9.4）。新建流程取 dfc_setting.retention_age_min 填入，列默认只是兜底。';


--
-- Name: COLUMN dfc_flow.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow.created_at IS '流程创建时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS。写入侧必须给 aware 瞬时，不能塞 fmt() 的墙钟串。';


--
-- Name: COLUMN dfc_flow.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow.updated_at IS '最近一次流程头或草稿变更时刻（TIMESTAMPTZ）；GET /flows 的默认排序键（ORDER BY updated_at DESC, id）。调度保存、上下线、发布门禁改写流程头时同样刷这一列，故这些写入点也必须给 aware 瞬时。';


--
-- Name: COLUMN dfc_flow.promoted_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow.promoted_at IS '正式发布的完成时刻（UTC）；NULL 表示从未正式发布，运行/调度据此拒绝未上线版本';


--
-- Name: COLUMN dfc_flow.publication_operation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow.publication_operation_id IS '本次 promote 的发布操作号（对应 dfc_publication_operation.id）；NULL 表示从未正式发布';


--
-- Name: dfc_flow_edge; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_flow_edge (
    flow_id text NOT NULL,
    edge_id text NOT NULL,
    from_step text NOT NULL,
    to_step text NOT NULL,
    role text NOT NULL
);


--
-- Name: dfc_flow_release; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_flow_release (
    flow_id text NOT NULL,
    release text NOT NULL,
    status text NOT NULL,
    owner text NOT NULL,
    snapshot_json text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    note text,
    offline_at timestamp with time zone,
    workspace_id text NOT NULL,
    snapshot_id text,
    promoted_at timestamp with time zone,
    publication_operation_id text
);


--
-- Name: COLUMN dfc_flow_release.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow_release.created_at IS '发布记录创建时刻（TIMESTAMPTZ）；发布列表按它倒序，写入侧给 aware 瞬时。';


--
-- Name: COLUMN dfc_flow_release.offline_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_flow_release.offline_at IS '发布下线时刻（TIMESTAMPTZ，可空）；写入侧给 aware 瞬时。';


--
-- Name: dfc_flow_step; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_flow_step (
    flow_id text NOT NULL,
    step_id text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL,
    model_ref text,
    topic_out text,
    read_json text,
    write_json text,
    descr text,
    x real NOT NULL,
    y real NOT NULL,
    w real NOT NULL,
    h real NOT NULL
);


--
-- Name: dfc_flow_step_input; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_flow_step_input (
    flow_id text NOT NULL,
    step_id text NOT NULL,
    from_step text NOT NULL,
    role text NOT NULL
);


--
-- Name: dfc_idempotency; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_idempotency (
    user_id text NOT NULL,
    method text NOT NULL,
    canonical_path text NOT NULL,
    key text NOT NULL,
    request_hash text NOT NULL,
    state text NOT NULL,
    response_status integer,
    response_json jsonb,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    secret_not_replayable boolean DEFAULT false NOT NULL,
    CONSTRAINT dfc_idempotency_state_check CHECK ((state = ANY (ARRAY['in_progress'::text, 'completed'::text])))
);


--
-- Name: COLUMN dfc_idempotency.secret_not_replayable; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_idempotency.secret_not_replayable IS '这条幂等回执的落库响应剥过一次性秘密（重放只回 secret_available: false），不进任何响应体。';


--
-- Name: dfc_ipc_receipt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_ipc_receipt (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    epoch bigint NOT NULL,
    event_seq bigint NOT NULL,
    payload_hash text NOT NULL,
    result_json jsonb NOT NULL
);


--
-- Name: dfc_lineage_field; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_lineage_field (
    release_id text NOT NULL,
    step_id text NOT NULL,
    out_field text NOT NULL,
    source_kind text NOT NULL,
    source_identity text NOT NULL,
    src_ds_id text,
    src_table text,
    src_field text,
    expr text,
    kind text NOT NULL,
    CONSTRAINT dfc_lineage_field_check CHECK (((source_kind <> 'field'::text) OR ((src_ds_id IS NOT NULL) AND (src_table IS NOT NULL) AND (src_field IS NOT NULL)))),
    CONSTRAINT dfc_lineage_field_source_kind_check CHECK ((source_kind = ANY (ARRAY['field'::text, 'constant'::text, 'unknown'::text])))
);


--
-- Name: dfc_lineage_unknown; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_lineage_unknown (
    release_id text NOT NULL,
    step_id text NOT NULL,
    field_name text NOT NULL,
    reason text NOT NULL,
    note text
);


--
-- Name: dfc_login_attempt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_login_attempt (
    id bigint NOT NULL,
    account text NOT NULL,
    ip text NOT NULL,
    ts timestamp with time zone NOT NULL,
    ok integer NOT NULL,
    reason text
);


--
-- Name: COLUMN dfc_login_attempt.ts; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_login_attempt.ts IS '登录尝试时刻（TIMESTAMPTZ）；限速窗口与保留期按它过滤，写入侧给 aware 瞬时。';


--
-- Name: dfc_login_attempt_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.dfc_login_attempt ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.dfc_login_attempt_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: dfc_model; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_model (
    id text NOT NULL,
    name text NOT NULL,
    version text NOT NULL,
    draft_revision bigint DEFAULT 1 NOT NULL,
    status text NOT NULL,
    owner text NOT NULL,
    descr text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    workspace_id text NOT NULL,
    folder_id text,
    deleted_at timestamp with time zone,
    current_version text,
    promoted_at timestamp with time zone,
    publication_operation_id text
);


--
-- Name: COLUMN dfc_model.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_model.created_at IS '创建时刻（TIMESTAMPTZ；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS）';


--
-- Name: COLUMN dfc_model.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_model.updated_at IS '最后更新时刻（TIMESTAMPTZ；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS）';


--
-- Name: dfc_model_edge; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_model_edge (
    model_id text NOT NULL,
    edge_id text NOT NULL,
    from_node text NOT NULL,
    to_node text NOT NULL,
    label text,
    edge_type text DEFAULT 'stream'::text NOT NULL,
    CONSTRAINT ck_model_edge_type CHECK ((edge_type = ANY (ARRAY['stream'::text, 'union'::text, 'trigger'::text, 'table'::text])))
);


--
-- Name: TABLE dfc_model_edge; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_model_edge IS '模型画布连边。边语义由 0072 起落到 edge_type 列（stream|union|trigger|table，架构 §5.2 :484 / §A.2 :3205），DTO 以 kind 暴露；0069 表注释里「没有独立列」的说法已被 0072 取代。';


--
-- Name: COLUMN dfc_model_edge.edge_type; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_model_edge.edge_type IS '边语义闭集：stream（主链实线）| union（汇聚）| trigger（触发）| table（资源节点→虚拟表，不产块）。架构 数织云DFC架构设计.md:3205。旧实现类型 source|structure|router|schema|transform|sink 不得当作兼容输入。本列暂留 DEFAULT ''stream'' 兼容 dfc/services/workspace/transfer.py:730 的旧写入路径（D-212）。';


--
-- Name: dfc_model_node; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_model_node (
    model_id text NOT NULL,
    node_id text NOT NULL,
    node_type text NOT NULL,
    title text NOT NULL,
    sub text,
    x real NOT NULL,
    y real NOT NULL,
    w real NOT NULL,
    h real NOT NULL,
    spec_json text NOT NULL,
    CONSTRAINT ck_model_node_type CHECK ((node_type = ANY (ARRAY['start'::text, 'input'::text, 'resource'::text, 'vtable'::text, 'operator'::text, 'output'::text, 'end'::text])))
);


--
-- Name: COLUMN dfc_model_node.node_type; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_model_node.node_type IS '画布节点类型闭集：start|input|resource|vtable|operator|output|end（架构 §5.2 :498-506；旧名 source/schema/structure/transform/router/sink 由 0069 定向映射为 input/vtable/vtable/operator/operator/output，end 不回填）。约束 ck_model_node_type 由 0069 建立并 VALIDATE。';


--
-- Name: dfc_model_version; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_model_version (
    model_id text NOT NULL,
    version text NOT NULL,
    status text NOT NULL,
    owner text NOT NULL,
    note text,
    package_ref text,
    created_at timestamp with time zone NOT NULL,
    fp_source text,
    fp_package text,
    fp_env text,
    build_id text,
    fail_reason text,
    workspace_id text NOT NULL,
    snapshot_id text,
    promoted_at timestamp with time zone,
    publication_operation_id text,
    -- 共享契约摘要：发布时按 {schema_version:1, asset_id, version, input_spec,
    -- output_spec} 的 JCS SHA-256 写入，读侧直取；NULL 仅表示历史行尚未回填。
    contract_hash text,
    CONSTRAINT ck_model_version_contract_hash CHECK (((contract_hash IS NULL) OR (contract_hash ~ '^[0-9a-f]{64}$'::text)))
);


--
-- Name: dfc_node; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node (
    id text NOT NULL,
    name text NOT NULL,
    ip text NOT NULL,
    status text NOT NULL,
    cpu_logical_cores integer,
    mem_total_mb integer,
    cpu_pct integer,
    mem_mb integer,
    quota integer DEFAULT 1 NOT NULL,
    running integer DEFAULT 0 NOT NULL,
    nats_url text,
    nats_cluster text,
    disk_free_mb integer,
    version text,
    last_error text,
    heartbeat_at timestamp with time zone,
    sampled_at timestamp with time zone,
    sample_attempt_at timestamp with time zone,
    registered_at timestamp with time zone NOT NULL,
    os text,
    arch text,
    quota_source text DEFAULT 'cpu_default'::text NOT NULL,
    quota_revision bigint DEFAULT 0 NOT NULL,
    heartbeat_policy jsonb,
    control_revision bigint DEFAULT 1 NOT NULL,
    identity_set_revision bigint DEFAULT 1 NOT NULL,
    scheduling_disabled boolean DEFAULT false NOT NULL,
    active_drain_operation_id text,
    deleted_at timestamp with time zone,
    deleted_by text,
    delete_operation_id text,
    process_sampled_at timestamp with time zone,
    process_quality text DEFAULT 'unknown'::text NOT NULL,
    process_quality_reason text DEFAULT 'missing'::text,
    install_dir text,
    ssh_port integer DEFAULT 22 NOT NULL,
    os_username_cipher text,
    os_password_cipher text,
    credentials_updated_at timestamp with time zone,
    credentials_revision bigint DEFAULT 0 NOT NULL,
    legacy_retired_at timestamp with time zone,
    legacy_retired_by text,
    legacy_retirement_reason text,
    CONSTRAINT ck_node_active_row_credentials CHECK (((legacy_retired_at IS NOT NULL) OR ((install_dir IS NOT NULL) AND (os_username_cipher IS NOT NULL) AND (os_password_cipher IS NOT NULL)))),
    CONSTRAINT ck_node_arch CHECK (((arch IS NULL) OR (arch = ANY (ARRAY['amd64'::text, 'arm64'::text])))),
    CONSTRAINT ck_node_control_revision CHECK ((control_revision > 0)),
    CONSTRAINT ck_node_cpu_logical_cores CHECK ((cpu_logical_cores > 0)),
    CONSTRAINT ck_node_credentials_revision CHECK ((credentials_revision >= 0)),
    CONSTRAINT ck_node_identity_set_revision CHECK ((identity_set_revision > 0)),
    CONSTRAINT ck_node_legacy_retirement CHECK ((((legacy_retired_at IS NULL) AND (legacy_retired_by IS NULL) AND (legacy_retirement_reason IS NULL)) OR ((legacy_retired_at IS NOT NULL) AND (legacy_retired_by IS NOT NULL) AND (legacy_retirement_reason IS NOT NULL) AND (install_dir IS NULL) AND (os_username_cipher IS NULL) AND (os_password_cipher IS NULL) AND scheduling_disabled))),
    CONSTRAINT ck_node_os CHECK (((os IS NULL) OR (os = ANY (ARRAY['windows'::text, 'linux'::text])))),
    CONSTRAINT ck_node_process_quality CHECK ((process_quality = ANY (ARRAY['valid'::text, 'unknown'::text]))),
    CONSTRAINT ck_node_process_quality_paired CHECK ((((process_quality = 'valid'::text) AND (process_sampled_at IS NOT NULL) AND (process_quality_reason IS NULL)) OR ((process_quality = 'unknown'::text) AND (process_quality_reason IS NOT NULL)))),
    CONSTRAINT ck_node_quota_positive CHECK ((quota > 0)),
    CONSTRAINT ck_node_quota_revision CHECK ((quota_revision >= 0)),
    CONSTRAINT ck_node_quota_source CHECK ((quota_source = ANY (ARRAY['cpu_default'::text, 'manual'::text]))),
    CONSTRAINT ck_node_ssh_port CHECK (((ssh_port >= 1) AND (ssh_port <= 65535))),
    CONSTRAINT ck_node_status_closed CHECK ((status = ANY (ARRAY['pending'::text, 'online'::text, 'lost'::text, 'draining'::text]))),
    CONSTRAINT ck_node_tombstone_actor CHECK (((deleted_at IS NULL) = (deleted_by IS NULL))),
    CONSTRAINT ck_node_tombstone_not_schedulable CHECK (((deleted_at IS NULL) OR (scheduling_disabled AND (delete_operation_id IS NOT NULL) AND (status <> 'online'::text))))
);


--
-- Name: COLUMN dfc_node.heartbeat_policy; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.heartbeat_policy IS '当前在线周期冻结的配置；尚未建立周期时NULL（架构 A.1.6）';


--
-- Name: COLUMN dfc_node.control_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.control_revision IS 'drain/resume 控制意图的独立单调 CAS 基线，初值 1；重启/注册/报告/配额写入不改变';


--
-- Name: COLUMN dfc_node.identity_set_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.identity_set_revision IS '身份与绑定变更递增，签发 CAS 基线';


--
-- Name: COLUMN dfc_node.scheduling_disabled; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.scheduling_disabled IS '持久调度禁用；仅 drain/resume 显式持久控制意图改变';


--
-- Name: COLUMN dfc_node.deleted_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.deleted_at IS '逻辑删除时间；非空即已删除，不再接受上报、不再派工、不在默认列表出现，历史仍可读';


--
-- Name: COLUMN dfc_node.deleted_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.deleted_by IS '执行删除的账号 id（审计旁证，权威审计在 dfc_audit）';


--
-- Name: COLUMN dfc_node.delete_operation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.delete_operation_id IS '触发删除的维护操作 id（drain/uninstall），无则为 NULL';


--
-- Name: COLUMN dfc_node.process_sampled_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.process_sampled_at IS '最近一次「合格」进程快照的服务端接收时间；快照被拒/省略时保持上一次成功值，不回填';


--
-- Name: COLUMN dfc_node.process_quality; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.process_quality IS '进程快照质量：valid（本份可信）| unknown（缺失、被拒、陈旧或时钟不可信）';


--
-- Name: COLUMN dfc_node.process_quality_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.process_quality_reason IS 'quality=unknown 时的原因（missing/too_many_processes/...）；quality=valid 时必须为 NULL';


--
-- Name: COLUMN dfc_node.install_dir; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.install_dir IS '节点新增时登记的目标安装目录（维护执行前远端复核，仅服务端解析使用；登记后不随 install 请求改变）。设计 DDL 要求 NOT NULL，0056 因存量节点无值暂为可空，服务层 fail closed';


--
-- Name: COLUMN dfc_node.ssh_port; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.ssh_port IS '受控传输（SSH）端口，1..65535，登记时省略为 22';


--
-- Name: COLUMN dfc_node.os_username_cipher; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.os_username_cipher IS 'AES-256-GCM 密文形式的 OS 传输用户名（AAD 绑定 node_id + 字段用途 + 格式版本）；不出 API / 日志 / 审计 / 回执，见 §9.5.7。设计 DDL 要求 NOT NULL，0056 因存量节点无值暂为可空，解密侧 fail closed';


--
-- Name: COLUMN dfc_node.os_password_cipher; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.os_password_cipher IS 'AES-256-GCM 密文形式的 OS 传输口令（AAD 绑定 node_id + 字段用途 + 格式版本）；只在维护执行时于进程内解出，不出 API / 日志 / 审计 / 回执，见 §9.5.7。设计 DDL 要求 NOT NULL，0056 因存量节点无值暂为可空，解密侧 fail closed';


--
-- Name: COLUMN dfc_node.credentials_updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.credentials_updated_at IS 'OS 传输凭据最近一次替换时间（控制面时钟）；仅作非秘密回执，不含凭据内容';


--
-- Name: COLUMN dfc_node.credentials_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.credentials_revision IS 'OS 传输凭据替换的单调修订号（每次成对替换 +1，初始 0）；用于并发替换的 CAS 与审计，不是凭据内容';


--
-- Name: COLUMN dfc_node.legacy_retired_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.legacy_retired_at IS '逻辑退役时间；与 legacy_retired_by、legacy_retirement_reason 同空或同非空。退役行保留操作/身份/审计历史，但不参与调度与远程维护（架构 §9.5.7）';


--
-- Name: COLUMN dfc_node.legacy_retired_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.legacy_retired_by IS '逻辑退役操作者（dfc_user.id）；退役不复用 uninstall 删除墓碑，不级联历史行';


--
-- Name: COLUMN dfc_node.legacy_retirement_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node.legacy_retirement_reason IS '逻辑退役原因（设计真名；非秘密文本，不记录任何凭据内容）';


--
-- Name: CONSTRAINT ck_node_active_row_credentials ON dfc_node; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON CONSTRAINT ck_node_active_row_credentials ON public.dfc_node IS '未逻辑退役的行必须三值齐全（install_dir、os_username_cipher、os_password_cipher）；架构 :3791 约束 B，与 :3788-3790 约束 A 互为补集。';


--
-- Name: dfc_node_capacity_assessment; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_capacity_assessment (
    node_id text NOT NULL,
    assessment_id text NOT NULL,
    revision bigint NOT NULL,
    principal text NOT NULL,
    identity_revision bigint NOT NULL,
    boot_id text NOT NULL,
    report_seq bigint NOT NULL,
    sample_hash text NOT NULL,
    sampled_at timestamp with time zone NOT NULL,
    workload_profile_ref text NOT NULL,
    workload_profile_revision bigint NOT NULL,
    reserve_revision bigint NOT NULL,
    inputs_hash text NOT NULL,
    status text NOT NULL,
    quota_cap integer,
    step_peak_mem_mb integer,
    assessed_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    capacity_reason text,
    safe_error_code text,
    CONSTRAINT ck_capacity_peak CHECK (((step_peak_mem_mb IS NULL) OR (step_peak_mem_mb > 0))),
    CONSTRAINT ck_capacity_quota CHECK (((quota_cap IS NULL) OR (quota_cap > 0))),
    CONSTRAINT ck_capacity_ready CHECK (((status <> 'ready'::text) OR ((quota_cap IS NOT NULL) AND (expires_at > assessed_at) AND (expires_at <= (sampled_at + '00:03:00'::interval))))),
    CONSTRAINT ck_capacity_status CHECK ((status = ANY (ARRAY['pending'::text, 'ready'::text, 'error'::text])))
);


--
-- Name: dfc_node_command; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_command (
    command_id text NOT NULL,
    node_id text NOT NULL,
    state text DEFAULT 'accepted'::text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    impact text NOT NULL,
    command_text text NOT NULL,
    command_sha256 text NOT NULL,
    timeout_ms integer DEFAULT 60000 NOT NULL,
    drain_operation_id text,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    exit_status text,
    safe_error_code text,
    result_preview text,
    idempotency_key text,
    request_sha256 text,
    CONSTRAINT ck_node_command_request_sha256 CHECK (((request_sha256 IS NULL) OR (request_sha256 ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT ck_node_command_terminal_finished CHECK (((state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'unknown'::text])) OR (finished_at IS NULL))),
    CONSTRAINT dfc_node_command_command_text_check CHECK (((octet_length(command_text) >= 1) AND (octet_length(command_text) <= 16384))),
    CONSTRAINT dfc_node_command_impact_check CHECK ((impact = ANY (ARRAY['read_only'::text, 'may_affect_tasks'::text, 'unknown'::text]))),
    CONSTRAINT dfc_node_command_result_preview_check CHECK (((result_preview IS NULL) OR (octet_length(result_preview) <= 4096))),
    CONSTRAINT dfc_node_command_revision_check CHECK ((revision >= 1)),
    CONSTRAINT dfc_node_command_state_check CHECK ((state = ANY (ARRAY['accepted'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'unknown'::text]))),
    CONSTRAINT dfc_node_command_timeout_ms_check CHECK (((timeout_ms >= 1000) AND (timeout_ms <= 60000)))
);


--
-- Name: TABLE dfc_node_command; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_node_command IS '受控异步命令（§9.13.2）。command_text 仅供本机固定执行器执行，任何 GET 都不返回';


--
-- Name: COLUMN dfc_node_command.command_text; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_command.command_text IS '命令正文，受理时冻结；退出后按保留期由既有审计/日志流程处理，不在 API 中出现';


--
-- Name: COLUMN dfc_node_command.safe_error_code; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_command.safe_error_code IS '安全错误码，例如 node.command_timeout / node.command_unknown；不含口令或路径细节';


--
-- Name: COLUMN dfc_node_command.result_preview; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_command.result_preview IS '≤4096 字节脱敏预览；完整输出不落库';


--
-- Name: COLUMN dfc_node_command.idempotency_key; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_command.idempotency_key IS '受理时的 Idempotency-Key（可空）；与 created_by/node_id 一起定位同一次提交';


--
-- Name: COLUMN dfc_node_command.request_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_command.request_sha256 IS '受理请求体（剔除 idempotency_key）的规范 JSON SHA-256，小写 64 位十六进制；可空';


--
-- Name: dfc_node_identity; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_identity (
    principal text NOT NULL,
    node_id text NOT NULL,
    token_hash text NOT NULL,
    allowed_roles_json jsonb NOT NULL,
    state text NOT NULL,
    isolation_state text DEFAULT 'pending'::text NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    issuance_method text NOT NULL,
    issuance_path text NOT NULL,
    issuance_idempotency_key uuid NOT NULL,
    issuance_request_sha256 text NOT NULL,
    issuance_receipt jsonb NOT NULL,
    revoked_at timestamp with time zone,
    replaced_by text,
    revision bigint DEFAULT 1 NOT NULL,
    isolation_evidence jsonb,
    isolation_confirmed_at timestamp with time zone,
    isolation_confirmed_by text,
    CONSTRAINT ck_identity_isolation_receipt CHECK (((isolation_state = 'confirmed'::text) = (isolation_confirmed_at IS NOT NULL))),
    CONSTRAINT dfc_node_identity_allowed_roles_json_check CHECK ((jsonb_typeof(allowed_roles_json) = 'array'::text)),
    CONSTRAINT dfc_node_identity_check CHECK (((state = 'revoked'::text) = (revoked_at IS NOT NULL))),
    CONSTRAINT dfc_node_identity_isolation_state_check CHECK ((isolation_state = ANY (ARRAY['pending'::text, 'confirmed'::text, 'unknown'::text]))),
    CONSTRAINT dfc_node_identity_issuance_method_check CHECK ((issuance_method = 'POST'::text)),
    CONSTRAINT dfc_node_identity_revision_check CHECK ((revision > 0)),
    CONSTRAINT dfc_node_identity_state_check CHECK ((state = ANY (ARRAY['active'::text, 'revoked'::text])))
);


--
-- Name: COLUMN dfc_node_identity.token_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_identity.token_hash IS '至少 256 bit 随机 Bearer 的哈希；只存哈希，不存可恢复令牌';


--
-- Name: COLUMN dfc_node_identity.issuance_receipt; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_identity.issuance_receipt IS '固定非秘密幂等回执；不得含 token 或 token_hash';


--
-- Name: COLUMN dfc_node_identity.isolation_evidence; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_identity.isolation_evidence IS '隔离确认时登记的外部证据（ACL 撤销 / 连接隔离凭据），首次确认后固定不变';


--
-- Name: COLUMN dfc_node_identity.isolation_confirmed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_identity.isolation_confirmed_at IS '隔离确认时刻；与 isolation_state=confirmed 同时成立，重放时原样返回';


--
-- Name: COLUMN dfc_node_identity.isolation_confirmed_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_identity.isolation_confirmed_by IS '执行隔离确认的管理员账号';


--
-- Name: dfc_node_identity_binding; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_identity_binding (
    node_id text NOT NULL,
    role text NOT NULL,
    principal text NOT NULL,
    revision bigint NOT NULL,
    CONSTRAINT dfc_node_identity_binding_revision_check CHECK ((revision > 0))
);


--
-- Name: dfc_node_installation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_installation (
    node_id text NOT NULL,
    install_dir text NOT NULL,
    instance_id text,
    artifact_version text,
    protected_paths jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: TABLE dfc_node_installation; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_node_installation IS '非秘密安装归属记录（架构 §7.3.1）：首次 install 写入，upgrade 必须匹配 install_dir 并保留，stop/uninstall 只使用原记录；不存口令/密文/主机身份秘密';


--
-- Name: COLUMN dfc_node_installation.node_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_installation.node_id IS '安装归属的节点（一台节点至多一条记录；换目录须先按原目录卸载）';


--
-- Name: COLUMN dfc_node_installation.install_dir; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_installation.install_dir IS '规范化后的目标安装目录（服务层写入前已去掉尾部分隔符、拒绝根目录/穿越/允许根外路径）';


--
-- Name: COLUMN dfc_node_installation.instance_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_installation.instance_id IS '首次安装时由控制面生成的实例标识（卸载/重装会换新值）';


--
-- Name: COLUMN dfc_node_installation.artifact_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_installation.artifact_version IS '最近一次成功受理的 install/upgrade 冻结的制品版本';


--
-- Name: COLUMN dfc_node_installation.protected_paths; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_installation.protected_paths IS '卸载时不得删除的路径清单（数据目录 / NATS store / 配置目录等），只含路径不含内容';


--
-- Name: dfc_node_operation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_operation (
    id text NOT NULL,
    node_id text NOT NULL,
    kind text NOT NULL,
    state text NOT NULL,
    created_by text NOT NULL,
    retry_of text,
    revision bigint DEFAULT 1 NOT NULL,
    created_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone,
    last_received_at timestamp with time zone,
    finished_at timestamp with time zone,
    safe_error_code text,
    confirmed_by text,
    confirmed_at timestamp with time zone,
    components jsonb,
    note text,
    expected_control_revision bigint NOT NULL,
    drain_operation_id text,
    control_receipt jsonb,
    safe_to_stop boolean DEFAULT false NOT NULL,
    blocked_reasons jsonb DEFAULT '[]'::jsonb NOT NULL,
    host_identity jsonb,
    service_action text,
    install_dir text,
    artifact_version text,
    artifact_sha256 text,
    install_policy_sha256 text,
    credential_revision bigint,
    CONSTRAINT ck_node_operation_artifact CHECK (((kind <> 'install'::text) OR ((artifact_version IS NOT NULL) AND (artifact_sha256 IS NOT NULL)))),
    CONSTRAINT ck_node_operation_blocked_reasons CHECK ((jsonb_typeof(blocked_reasons) = 'array'::text)),
    CONSTRAINT ck_node_operation_components CHECK (((components IS NULL) OR (jsonb_typeof(components) = 'array'::text))),
    CONSTRAINT ck_node_operation_control_baseline CHECK (((kind <> ALL (ARRAY['drain'::text, 'resume'::text])) OR (expected_control_revision IS NOT NULL))),
    CONSTRAINT ck_node_operation_credential_revision CHECK (((credential_revision IS NULL) OR (credential_revision >= 0))),
    CONSTRAINT ck_node_operation_expected_control_positive CHECK ((expected_control_revision > 0)),
    CONSTRAINT ck_node_operation_install_dir CHECK (((kind <> 'install'::text) OR (install_dir IS NOT NULL))),
    CONSTRAINT ck_node_operation_install_policy CHECK (((kind <> 'install'::text) OR (install_policy_sha256 IS NOT NULL))),
    CONSTRAINT ck_node_operation_os_baseline CHECK (((kind <> ALL (ARRAY['install'::text, 'stop'::text, 'uninstall'::text])) OR (host_identity IS NOT NULL))),
    CONSTRAINT ck_node_operation_resume_drain CHECK (((kind <> 'resume'::text) OR (drain_operation_id IS NOT NULL))),
    CONSTRAINT ck_node_operation_service_action CHECK (((service_action IS NULL) OR ((service_action = ANY (ARRAY['stop'::text, 'uninstall'::text])) AND (kind = 'uninstall'::text)))),
    CONSTRAINT dfc_node_operation_check CHECK (((state = ANY (ARRAY['succeeded'::text, 'failed'::text])) = (finished_at IS NOT NULL))),
    CONSTRAINT dfc_node_operation_revision_check CHECK ((revision > 0)),
    CONSTRAINT dfc_node_operation_state_check CHECK ((state = ANY (ARRAY['awaiting_report'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'unknown'::text])))
);


--
-- Name: COLUMN dfc_node_operation.safe_error_code; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.safe_error_code IS 'A.1.6.1：可展示的安全错误码（不含原始报文、路径细节或凭据）';


--
-- Name: COLUMN dfc_node_operation.confirmed_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.confirmed_by IS 'A.1.6.1：人工确认该操作结果的操作者（dfc_user.id）';


--
-- Name: COLUMN dfc_node_operation.confirmed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.confirmed_at IS 'A.1.6.1：人工确认时间（控制面时钟）';


--
-- Name: COLUMN dfc_node_operation.expected_control_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.expected_control_revision IS 'drain/resume 必填的节点 control_revision 基线；不符返回 409 node.control_conflict';


--
-- Name: COLUMN dfc_node_operation.control_receipt; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.control_receipt IS '创建时固定的非秘密控制回执，不被后续进度事件改写';


--
-- Name: COLUMN dfc_node_operation.host_identity; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.host_identity IS '受理时冻结的目标主机身份（节点/地址/OS/架构/连接方式，非秘密）；执行器连接前复核一致性。不再包含任何凭据或凭据修订';


--
-- Name: COLUMN dfc_node_operation.service_action; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.service_action IS '节点下线（DELETE /nodes/{id}）复用的服务动作：stop=只停受管服务，uninstall=停并卸载；其他 kind 为 NULL';


--
-- Name: COLUMN dfc_node_operation.install_dir; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.install_dir IS 'install/upgrade 受理时规范化并冻结的目标安装目录（目标机器绝对路径、非秘密、参与幂等比较）；stop/uninstall/drain/resume 恒为 NULL';


--
-- Name: COLUMN dfc_node_operation.artifact_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.artifact_version IS 'install/upgrade 受理时冻结的制品版本（取自 deploy/nats 的真实制品，非客户端输入）';


--
-- Name: COLUMN dfc_node_operation.artifact_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.artifact_sha256 IS 'install/upgrade 受理时冻结的官方 SHA-256（小写十六进制 64 位）';


--
-- Name: COLUMN dfc_node_operation.install_policy_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.install_policy_sha256 IS 'D-139：install/upgrade 受理时冻结的部署安装目录策略摘要（允许根 + 受保护路径），目标机传输前复核同一策略';


--
-- Name: COLUMN dfc_node_operation.credential_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation.credential_revision IS '受理该操作时冻结的节点凭据修订；新受理必写冻结基线。NULL 或与节点当前 dfc_node.credentials_revision 不一致时，执行器 fail closed（os.credential_revision_changed），只能取消该操作并重新受理（D-172；0058 原注释「NULL 时跳过比较」已被 0059 重写）';


--
-- Name: dfc_node_operation_event; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_operation_event (
    operation_id text NOT NULL,
    id text NOT NULL,
    step_name text,
    result text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    received_at timestamp with time zone NOT NULL,
    reported_by text,
    recorded_by text,
    component_version text,
    safe_error_code text,
    safe_error text,
    component text,
    action text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    result_summary text,
    event_seq bigint NOT NULL,
    delayed boolean DEFAULT false NOT NULL,
    event_sha256 text,
    CONSTRAINT ck_node_operation_event_sha256 CHECK (((event_sha256 IS NULL) OR (event_sha256 ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT ck_node_operation_event_window CHECK (((started_at IS NULL) OR (finished_at IS NULL) OR (finished_at >= started_at))),
    CONSTRAINT dfc_node_operation_event_check CHECK (((reported_by IS NOT NULL) <> (recorded_by IS NOT NULL))),
    CONSTRAINT dfc_node_operation_event_result_check CHECK ((result = ANY (ARRAY['waiting'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'unknown'::text])))
);


--
-- Name: COLUMN dfc_node_operation_event.step_name; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation_event.step_name IS '步骤名；NULL 表示这条事件描述的是操作整体（不是某个步骤），上报方给的 step_id 为空时落 NULL';


--
-- Name: COLUMN dfc_node_operation_event.event_seq; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation_event.event_seq IS '同一维护操作内严格递增的事件序号（服务器侧分页用，after_seq 即此列）；与 received_at 排序口径一致';


--
-- Name: COLUMN dfc_node_operation_event.delayed; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation_event.delayed IS '这条进度是否为补报（接收远晚于发生）；由服务端按接收-发生时间判定后落库，上报方不能改写';


--
-- Name: COLUMN dfc_node_operation_event.event_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_operation_event.event_sha256 IS '事件正文的 SHA-256（64 位小写十六进制），同一事件异内容时据此拒绝；历史行可为 NULL（未记录、不可补算）';


--
-- Name: dfc_node_process; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_process (
    node_id text NOT NULL,
    pid integer NOT NULL,
    step_id text,
    execution_id text,
    cpu_pct integer,
    mem_mb integer,
    uptime_s integer,
    sampled_at timestamp with time zone NOT NULL,
    component text,
    CONSTRAINT ck_node_process_component CHECK (((component IS NULL) OR (component = ANY (ARRAY['report'::text, 'worker'::text, 'nats'::text, 'step'::text]))))
);


--
-- Name: COLUMN dfc_node_process.component; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_process.component IS '组件归属：report|worker|nats|step；历史行可空（当时没有这个事实）';


--
-- Name: dfc_node_report_cursor; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_report_cursor (
    node_id text NOT NULL,
    principal text NOT NULL,
    boot_id text NOT NULL,
    last_report_seq bigint NOT NULL,
    last_received_at timestamp with time zone NOT NULL,
    payload_sha256 text NOT NULL,
    last_receipt jsonb NOT NULL,
    closed_at timestamp with time zone,
    CONSTRAINT ck_node_report_cursor_seq CHECK ((last_report_seq > 0))
);


--
-- Name: dfc_node_terminal_session; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_terminal_session (
    id text NOT NULL,
    node_id text NOT NULL,
    created_by text NOT NULL,
    state text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    closed_at timestamp with time zone,
    close_reason text,
    CONSTRAINT dfc_node_terminal_session_state_check CHECK ((state = ANY (ARRAY['opening'::text, 'active'::text, 'closed'::text, 'failed'::text, 'unknown'::text])))
);


--
-- Name: TABLE dfc_node_terminal_session; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_node_terminal_session IS '交互终端会话登记（架构 §A.1.6.2 / 契约 §9.13.2）：仅存操作元数据（谁、对哪个节点、何时开/关、关闭原因），用户输入不写本表、终端输出绝不落表；关闭后行保留只供审计追溯';


--
-- Name: COLUMN dfc_node_terminal_session.id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.id IS '会话 id（短时、随机）；WS 路径 /api/v1/node-terminal/{session_id} 用它查会话并绑定创建者';


--
-- Name: COLUMN dfc_node_terminal_session.node_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.node_id IS '会话目标节点（dfc_node.id）；目标地址/端口/凭据一律从节点登记取，请求不接受覆盖';


--
-- Name: COLUMN dfc_node_terminal_session.created_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.created_by IS '创建会话的用户（dfc_user.id），必须是 node.operate 的超级用户；WS 首帧还要复核同一主体';


--
-- Name: COLUMN dfc_node_terminal_session.state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.state IS '会话状态闭集 opening/active/closed/failed/unknown；只有 opening/active 且未过期可继续被 WS 使用';


--
-- Name: COLUMN dfc_node_terminal_session.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.created_at IS '会话登记时刻（服务器时钟）';


--
-- Name: COLUMN dfc_node_terminal_session.expires_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.expires_at IS '会话硬到期时刻，由部署预算给出的有界短时长决定，禁止无界会话；过期即拒绝并关闭';


--
-- Name: COLUMN dfc_node_terminal_session.closed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.closed_at IS '关闭时刻；未关闭为 NULL';


--
-- Name: COLUMN dfc_node_terminal_session.close_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_node_terminal_session.close_reason IS '关闭原因短文案（对外可读、不含输入内容与路径）；未关闭为 NULL';


--
-- Name: dfc_node_upload; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_node_upload (
    id text NOT NULL,
    node_id text NOT NULL,
    created_by text NOT NULL,
    relative_path text NOT NULL,
    size_bytes bigint NOT NULL,
    sha256 text NOT NULL,
    state text NOT NULL,
    idempotency_key text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone,
    result_code text,
    CONSTRAINT dfc_node_upload_size_bytes_check CHECK ((size_bytes >= 0)),
    CONSTRAINT dfc_node_upload_state_check CHECK ((state = ANY (ARRAY['receiving'::text, 'ready'::text, 'committed'::text, 'failed'::text, 'unknown'::text])))
);


--
-- Name: TABLE dfc_node_upload; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_node_upload IS '节点文件上传台账：只存声明与结果元数据（path/size/sha256/state/result_code），文件内容绝不入 PG 或审计';


--
-- Name: dfc_offboarding; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_offboarding (
    id text NOT NULL,
    user_id text NOT NULL,
    state text DEFAULT 'planned'::text NOT NULL,
    plan_json jsonb NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone,
    revision bigint DEFAULT 1 NOT NULL,
    CONSTRAINT ck_offboarding_state CHECK ((state = ANY (ARRAY['planned'::text, 'completed'::text, 'blocked'::text])))
);


--
-- Name: dfc_operator; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_operator (
    op text NOT NULL,
    owner text,
    display_name text NOT NULL,
    latest_version integer DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    workspace_id text NOT NULL,
    folder_id text,
    revision bigint DEFAULT 1 NOT NULL,
    category text,
    CONSTRAINT ck_operator_owner_presence CHECK (((owner IS NOT NULL) OR (workspace_id = 'ws_operator_builtin'::text)))
);


--
-- Name: COLUMN dfc_operator.owner; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator.owner IS '自建算子的所属用户；内置系统空间（ws_operator_builtin）里的平台算子为 NULL。';


--
-- Name: COLUMN dfc_operator.category; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator.category IS '算子库管理分类（NULL = 未分类）；取值受 ck_operator_category 钉住的受控枚举，由服务层 OPERATOR_CATEGORIES 维护；内置算子的分类不落库，由服务层常量映射给出';


--
-- Name: dfc_operator_version; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_operator_version (
    op text NOT NULL,
    version integer NOT NULL,
    form text NOT NULL,
    rows_effect text NOT NULL,
    params_json jsonb NOT NULL,
    doc text NOT NULL,
    code text NOT NULL,
    code_sha256 text NOT NULL,
    status text NOT NULL,
    test_report jsonb DEFAULT '{"reports": {}}'::jsonb NOT NULL,
    published_test_id text,
    created_at timestamp with time zone NOT NULL,
    note text,
    input_schema jsonb NOT NULL,
    output_schema jsonb NOT NULL,
    io_schema_sha256 text,
    -- 共享契约摘要：发布时按 {schema_version:1, asset_id, version, input_spec,
    -- output_spec} 的 JCS SHA-256 写入，读侧直取；NULL 仅表示历史行尚未回填。
    contract_hash text,
    CONSTRAINT ck_operator_version_io_schema_sha256 CHECK (((io_schema_sha256 IS NULL) OR (io_schema_sha256 ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT ck_operator_version_contract_hash CHECK (((contract_hash IS NULL) OR (contract_hash ~ '^[0-9a-f]{64}$'::text)))
);


--
-- Name: COLUMN dfc_operator_version.params_json; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator_version.params_json IS '算子参数（jsonb；空参数存 {}）';


--
-- Name: COLUMN dfc_operator_version.input_schema; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator_version.input_schema IS '规范输入字段声明（API input_spec 映射）。无 DEFAULT：新写必须在同一事务显式提供；显式 {"fields": []} 是合法空声明，不等于「未声明」；历史值不回填、不改写。见架构 :4304-4317 / D-240';


--
-- Name: COLUMN dfc_operator_version.output_schema; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator_version.output_schema IS '规范输出字段声明（API output_spec 映射）。无 DEFAULT：新写必须在同一事务显式提供；显式 {"fields": []} 是合法空声明，不等于「未声明」；历史值不回填、不改写。见架构 :4304-4317 / D-240';


--
-- Name: COLUMN dfc_operator_version.io_schema_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_operator_version.io_schema_sha256 IS 'IO 声明规范摘要（sha256，64 位小写 hex）。NULL 表示历史声明来源/摘要未确认，按设计保留 null，禁止由试算报告或当前模型反推补齐；新版本由服务层强制提供（写入路径见 dfc/services/operator/operator.py）。见架构 :4308 / D-240';


--
-- Name: dfc_ops_event; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_ops_event (
    id bigint NOT NULL,
    scope text NOT NULL,
    workspace_id text,
    flow_id text,
    execution_id text,
    step_id text,
    attempt integer,
    epoch bigint,
    node_id text,
    role text NOT NULL,
    instance_id text NOT NULL,
    component text NOT NULL,
    event_code text NOT NULL,
    level text NOT NULL,
    ts timestamp with time zone NOT NULL,
    trace_id text NOT NULL,
    safe_message text NOT NULL,
    CONSTRAINT ck_ops_event_level CHECK ((level = ANY (ARRAY['DEBUG'::text, 'INFO'::text, 'WARN'::text, 'ERROR'::text]))),
    CONSTRAINT ck_ops_event_scope CHECK ((scope = ANY (ARRAY['platform'::text, 'workspace'::text]))),
    CONSTRAINT ck_ops_event_scope_consistency CHECK ((((scope = 'platform'::text) AND (workspace_id IS NULL) AND (flow_id IS NULL) AND (execution_id IS NULL)) OR ((scope = 'workspace'::text) AND (workspace_id IS NOT NULL))))
);


--
-- Name: dfc_ops_event_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

ALTER TABLE public.dfc_ops_event ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.dfc_ops_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: dfc_package; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_package (
    model_id text NOT NULL,
    version text NOT NULL,
    status text NOT NULL,
    package_ref text NOT NULL,
    manifest_json text NOT NULL,
    fp_source text NOT NULL,
    fp_package text NOT NULL,
    fp_env text NOT NULL,
    built_at timestamp with time zone NOT NULL,
    built_by text,
    fail_reason text
);


--
-- Name: COLUMN dfc_package.built_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_package.built_at IS '包构建完成时刻（TIMESTAMPTZ）；索引 idx_package_model (model_id, built_at DESC) 的排序键，取「某模型最新可用包」直接走列比较，不再走字符串比较。';


--
-- Name: dfc_perm; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_perm (
    group_id text CONSTRAINT dfc_perm_group_name_not_null NOT NULL,
    action_id text CONSTRAINT dfc_perm_action_not_null NOT NULL,
    role_key text NOT NULL,
    level text NOT NULL,
    CONSTRAINT ck_perm_level CHECK ((level = ANY (ARRAY['full'::text, 'read'::text, 'none'::text])))
);


--
-- Name: COLUMN dfc_perm.group_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_perm.group_id IS '权限组稳定 ID（契约 §9.9.1，如 datasource / model / audit）；中文组名只在响应里展示，不入库';


--
-- Name: COLUMN dfc_perm.action_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_perm.action_id IS '权限动作稳定 ID（契约 §9.9.1，如 datasource.read / node.operate）；中文动作名只在响应里展示，不入库';


--
-- Name: COLUMN dfc_perm.role_key; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_perm.role_key IS '角色 key（REFERENCES dfc_role(key)）；矩阵列顺序由角色列表决定';


--
-- Name: COLUMN dfc_perm.level; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_perm.level IS '授权等级：full（读 + 维护）/ read（仅该动作的读取意图）/ none；锁定动作对非 super 恒 none';


--
-- Name: CONSTRAINT ck_perm_level ON dfc_perm; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON CONSTRAINT ck_perm_level ON public.dfc_perm IS '授权等级只能是 full / read / none（契约 §9.9.1 三态封闭集合）';


--
-- Name: dfc_publication_approval; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_publication_approval (
    id text NOT NULL,
    operation_id text NOT NULL,
    decision text NOT NULL,
    reviewed_by text NOT NULL,
    evidence_hash text NOT NULL,
    note text,
    reviewed_state_revision bigint NOT NULL,
    created_at timestamp with time zone NOT NULL,
    CONSTRAINT ck_publication_decision CHECK ((decision = ANY (ARRAY['approve'::text, 'reject'::text])))
);


--
-- Name: dfc_publication_operation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_publication_operation (
    id text NOT NULL,
    workspace_id text NOT NULL,
    asset_kind text NOT NULL,
    asset_id text NOT NULL,
    version text NOT NULL,
    build_id text,
    requested_by text NOT NULL,
    frozen_draft_revision bigint NOT NULL,
    snapshot_id text,
    content_hash text NOT NULL,
    settings_snapshot_json jsonb NOT NULL,
    candidate_nodes_json jsonb NOT NULL,
    phase text NOT NULL,
    state_revision bigint DEFAULT 1 NOT NULL,
    test_execution_id text,
    approval_id text,
    safe_error_code text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT ck_publication_asset_kind CHECK ((asset_kind = ANY (ARRAY['model'::text, 'flow'::text]))),
    CONSTRAINT ck_publication_phase CHECK ((phase = ANY (ARRAY['building'::text, 'awaiting_grayscale'::text, 'grayscale'::text, 'awaiting_confirmation'::text, 'ready'::text, 'completed'::text, 'failed'::text, 'unknown'::text])))
);


--
-- Name: dfc_resource; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource (
    id text NOT NULL,
    name text NOT NULL,
    remark text,
    source_kind text NOT NULL,
    source_ds_id text,
    source_ref text,
    source_sql text,
    refresh_cron text,
    current_version_id text,
    last_checked_at timestamp with time zone,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    workspace_id text NOT NULL,
    folder_id text,
    revision bigint DEFAULT 1 NOT NULL,
    deleted_at timestamp with time zone,
    source_revision bigint,
    refresh_schedule jsonb,
    source_config jsonb DEFAULT '{}'::jsonb NOT NULL,
    refresh_processed_through timestamp with time zone,
    CONSTRAINT ck_resource_source_config_object CHECK ((jsonb_typeof(source_config) = 'object'::text)),
    CONSTRAINT ck_resource_source_revision CHECK (((source_kind = 'manual'::text) = (source_revision IS NULL)))
);


--
-- Name: COLUMN dfc_resource.source_kind; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.source_kind IS '资源来源类型，闭集 manual|upload|query|objects（架构 :4216）；当前实现只产前三值，objects 为设计预留（契约 §9.10.2 留后续）';


--
-- Name: COLUMN dfc_resource.last_checked_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.last_checked_at IS '最近一次比对时刻（TIMESTAMPTZ，可空：从未比对过）；与是否产生新版本无关，§3.2。排序/到期判定直接用列比较。';


--
-- Name: COLUMN dfc_resource.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.created_at IS '资源创建时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS。';


--
-- Name: COLUMN dfc_resource.source_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.source_revision IS '源配置修订：source_kind=manual 时必须为 NULL（走 draft_revision），非人工 kind 必须有值且初始为 1；本列无默认值，写路径必须显式声明（0086 去掉 DEFAULT 1，见 D-239）';


--
-- Name: COLUMN dfc_resource.refresh_schedule; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.refresh_schedule IS '刷新计划冻结对象 {enabled,cron,timezone,misfire_policy,concurrency_policy}；manual 恒为 NULL';


--
-- Name: COLUMN dfc_resource.source_config; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.source_config IS '来源契约的内部留痕（kind + datasource_id + input_id|sql）；人工字典为空对象，不进任何响应体。';


--
-- Name: COLUMN dfc_resource.refresh_processed_through; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource.refresh_processed_through IS '已成功处理到的瞬时（TIMESTAMPTZ，单调不减）；从未成功刷新过为 NULL，失败不推进。';


--
-- Name: dfc_resource_draft; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_draft (
    resource_id text NOT NULL,
    schema_json jsonb,
    unique_key_json jsonb,
    draft_revision bigint DEFAULT 1 NOT NULL,
    updated_by text,
    updated_at timestamp with time zone
);


--
-- Name: dfc_resource_draft_row; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_draft_row (
    resource_id text NOT NULL,
    row_id text NOT NULL,
    cells_json jsonb NOT NULL,
    row_revision bigint DEFAULT 1 NOT NULL,
    unique_key_hash text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_resource_refresh; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_refresh (
    id text NOT NULL,
    resource_id text NOT NULL,
    source_revision bigint NOT NULL,
    trigger text NOT NULL,
    scheduled_at_utc timestamp with time zone,
    source_snapshot jsonb NOT NULL,
    requested_by text NOT NULL,
    request_sha256 text NOT NULL,
    state text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    attempt bigint DEFAULT 0 NOT NULL,
    owner_instance text,
    result_version_id text,
    created_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    safe_error_code text,
    safe_error_message text,
    permission_revision bigint,
    CONSTRAINT dfc_resource_refresh_attempt_check CHECK ((attempt >= 0)),
    CONSTRAINT dfc_resource_refresh_check CHECK (((trigger = 'scheduled'::text) = (scheduled_at_utc IS NOT NULL))),
    CONSTRAINT dfc_resource_refresh_check1 CHECK (((state = ANY (ARRAY['succeeded'::text, 'failed'::text, 'skipped'::text])) = (finished_at IS NOT NULL))),
    CONSTRAINT dfc_resource_refresh_check2 CHECK (((state = 'succeeded'::text) = (result_version_id IS NOT NULL))),
    CONSTRAINT dfc_resource_refresh_check3 CHECK (((state <> 'skipped'::text) OR ((trigger = 'scheduled'::text) AND (attempt = 0) AND (owner_instance IS NULL) AND (started_at IS NULL)))),
    CONSTRAINT dfc_resource_refresh_revision_check CHECK ((revision > 0)),
    CONSTRAINT dfc_resource_refresh_source_revision_check CHECK ((source_revision > 0)),
    CONSTRAINT dfc_resource_refresh_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'running'::text, 'succeeded'::text, 'failed'::text, 'skipped'::text]))),
    CONSTRAINT dfc_resource_refresh_trigger_check CHECK ((trigger = ANY (ARRAY['manual'::text, 'scheduled'::text])))
);


--
-- Name: COLUMN dfc_resource_refresh.permission_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_refresh.permission_revision IS '发起刷新时冻结的权限修订（dfc_setting.permission_revision）；NULL=0048 之前未冻结，执行前必须按当前权限复核';


--
-- Name: dfc_resource_update; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_update (
    id text NOT NULL,
    execution_id text NOT NULL,
    state text NOT NULL,
    request_sha256 text NOT NULL,
    idempotency_key uuid NOT NULL,
    expected_control_revision bigint NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    requested_by text NOT NULL,
    requested_at timestamp with time zone NOT NULL,
    note text,
    ready_at timestamp with time zone,
    finished_at timestamp with time zone,
    error_code text,
    reason text,
    CONSTRAINT dfc_resource_update_expected_control_revision_check CHECK ((expected_control_revision > 0)),
    CONSTRAINT dfc_resource_update_revision_check CHECK ((revision > 0)),
    CONSTRAINT dfc_resource_update_state_check CHECK ((state = ANY (ARRAY['accepted'::text, 'preparing'::text, 'ready'::text, 'applied'::text, 'failed'::text, 'finished'::text])))
);


--
-- Name: dfc_resource_update_step; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_update_step (
    update_id text NOT NULL,
    execution_id text NOT NULL,
    step_id text NOT NULL,
    expected_scope_revision bigint NOT NULL,
    previous_resource_set_id text NOT NULL,
    target_resource_set_id text NOT NULL,
    state text NOT NULL,
    frozen_candidates jsonb NOT NULL,
    preparation_receipts jsonb DEFAULT '[]'::jsonb NOT NULL,
    ready_at timestamp with time zone,
    first_input_identity text,
    first_bound_at timestamp with time zone,
    error_code text,
    reason text,
    CONSTRAINT ck_update_step_first_binding CHECK ((((state = 'applied'::text) AND (first_input_identity IS NOT NULL) AND (first_bound_at IS NOT NULL)) OR ((state <> 'applied'::text) AND (first_input_identity IS NULL) AND (first_bound_at IS NULL)))),
    CONSTRAINT dfc_resource_update_step_expected_scope_revision_check CHECK ((expected_scope_revision > 0)),
    CONSTRAINT dfc_resource_update_step_frozen_candidates_check CHECK (((jsonb_typeof(frozen_candidates) = 'array'::text) AND (jsonb_array_length(frozen_candidates) > 0))),
    CONSTRAINT dfc_resource_update_step_state_check CHECK ((state = ANY (ARRAY['accepted'::text, 'preparing'::text, 'ready'::text, 'applied'::text, 'failed'::text, 'not_applied'::text])))
);


--
-- Name: dfc_resource_version; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_version (
    id text NOT NULL,
    resource_id text NOT NULL,
    version_no integer NOT NULL,
    payload bytea NOT NULL,
    sha256 text NOT NULL,
    size_bytes bigint NOT NULL,
    row_count bigint NOT NULL,
    columns text NOT NULL,
    created_by text,
    created_at timestamp with time zone NOT NULL,
    unique_key jsonb,
    codec_version integer,
    schema_digest text,
    note text,
    schema_contract jsonb,
    schema_sha256 text,
    source_snapshot jsonb,
    CONSTRAINT ck_resource_version_schema_contract_object CHECK (((schema_contract IS NULL) OR (jsonb_typeof(schema_contract) = 'object'::text))),
    CONSTRAINT ck_resource_version_schema_sha256 CHECK (((schema_sha256 IS NULL) OR (schema_sha256 ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT ck_resource_version_source_snapshot_object CHECK (((source_snapshot IS NULL) OR (jsonb_typeof(source_snapshot) = 'object'::text)))
);


--
-- Name: COLUMN dfc_resource_version.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.created_at IS '版本定版时刻（TIMESTAMPTZ，对外字段名 published_at）；手工发布与定时刷新共用。';


--
-- Name: COLUMN dfc_resource_version.unique_key; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.unique_key IS '发布时冻结的有序 field_id 数组；0046 之前的历史版本为 NULL（未冻结，读路径如实标注）';


--
-- Name: COLUMN dfc_resource_version.codec_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.codec_version IS '发布时冻结的 codec 版本；历史版本为 NULL';


--
-- Name: COLUMN dfc_resource_version.schema_digest; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.schema_digest IS '发布时冻结的 schema+唯一键摘要（与 draft/validate 的 schema_hash 同口径）；历史版本为 NULL';


--
-- Name: COLUMN dfc_resource_version.note; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.note IS '发布备注（客户可见，≤500 字符）；历史版本为 NULL';


--
-- Name: COLUMN dfc_resource_version.schema_contract; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.schema_contract IS '本版本冻结的列定义契约（columns + schema_digest + codec_version）；存量 NULL 表示未冻结，不进响应体。';


--
-- Name: COLUMN dfc_resource_version.schema_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.schema_sha256 IS 'schema_contract 规范 JSON 的 SHA-256（64 位小写十六进制）；存量 NULL。';


--
-- Name: COLUMN dfc_resource_version.source_snapshot; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_resource_version.source_snapshot IS '本版本的来源/内容摘要（sha256、行数、字节数一类）；不含连接串、口令与存储引用。';


--
-- Name: dfc_resource_version_pin; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_resource_version_pin (
    resource_id text NOT NULL,
    version_id text NOT NULL,
    pin_kind text NOT NULL,
    holder_id text NOT NULL,
    CONSTRAINT dfc_resource_version_pin_pin_kind_check CHECK ((pin_kind = ANY (ARRAY['build'::text, 'release'::text, 'execution'::text, 'backup'::text])))
);


--
-- Name: dfc_role; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_role (
    key text NOT NULL,
    name text NOT NULL,
    descr text,
    color text,
    builtin integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone NOT NULL,
    remark character varying(1000),
    created_by text,
    updated_at timestamp with time zone,
    updated_by text,
    copy_from text
);


--
-- Name: COLUMN dfc_role.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.created_at IS '角色创建时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS。';


--
-- Name: COLUMN dfc_role.remark; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.remark IS '角色备注，可选，仅用于说明，不参与授权判定';


--
-- Name: COLUMN dfc_role.created_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.created_by IS '创建该角色的账号；内置角色为空，界面显示「内置」。只读，服务端写入。';


--
-- Name: COLUMN dfc_role.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.updated_at IS '最近一次角色修改时刻（TIMESTAMPTZ）；NULL 表示建好后从未修改，不用 created_at 顶替。';


--
-- Name: COLUMN dfc_role.updated_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.updated_by IS '最近一次修改该角色的账号；从未修改时为空。只读，服务端写入。';


--
-- Name: COLUMN dfc_role.copy_from; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_role.copy_from IS '来源角色 key 快照；仅用于展示，不继承、不参与任何授权判定。';


--
-- Name: dfc_role_lease; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_role_lease (
    role text NOT NULL,
    scope text NOT NULL,
    owner_instance_id text NOT NULL,
    epoch bigint NOT NULL,
    lease_until timestamp with time zone NOT NULL
);


--
-- Name: dfc_schedule; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_schedule (
    flow_id text NOT NULL,
    enabled integer DEFAULT 0 NOT NULL,
    cron text NOT NULL,
    timezone text DEFAULT 'Asia/Shanghai'::text NOT NULL,
    timezone_version text NOT NULL,
    misfire_policy text DEFAULT 'coalesce_latest'::text NOT NULL,
    overlap_policy text DEFAULT 'skip'::text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    effective_at timestamp with time zone NOT NULL,
    next_run text,
    last_run text,
    paused_reason text,
    CONSTRAINT dfc_schedule_misfire_policy_check CHECK ((misfire_policy = 'coalesce_latest'::text)),
    CONSTRAINT dfc_schedule_overlap_policy_check CHECK ((overlap_policy = 'skip'::text))
);


--
-- Name: dfc_schema_version; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_schema_version (
    version integer NOT NULL,
    name text NOT NULL,
    checksum text NOT NULL,
    applied_at timestamp with time zone NOT NULL
);


--
-- Name: COLUMN dfc_schema_version.applied_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_schema_version.applied_at IS '迁移应用时刻（TIMESTAMPTZ）；由 dfc/store/migrate.py 按列类型自适应写入 aware 瞬时。';


--
-- Name: dfc_session; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_session (
    token_hash text NOT NULL,
    account text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    last_seen_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    ip text,
    ua text,
    user_id text,
    absolute_expires_at timestamp with time zone,
    idle_expires_at timestamp with time zone,
    revoked_at timestamp with time zone,
    revoke_reason text
);


--
-- Name: COLUMN dfc_session.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.created_at IS '会话签发时刻（TIMESTAMPTZ）；签发时同时写 absolute_expires_at / idle_expires_at。';


--
-- Name: COLUMN dfc_session.last_seen_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.last_seen_at IS '最近一次请求时刻（TIMESTAMPTZ，60 秒写节流）；空闲判定请用 idle_expires_at。';


--
-- Name: COLUMN dfc_session.expires_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.expires_at IS '绝对期限（= 签发时刻 + 12 小时，与 absolute_expires_at 同义）；保留给旧读方，touch 不得改写。';


--
-- Name: COLUMN dfc_session.user_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.user_id IS '所属用户 dfc_user.id；会话按用户撤销/统计用，存量行由 account 回填。';


--
-- Name: COLUMN dfc_session.absolute_expires_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.absolute_expires_at IS '绝对期限（不可延长）：= 创建时间 + 12 小时，touch 不得改写。';


--
-- Name: COLUMN dfc_session.idle_expires_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.idle_expires_at IS '空闲期限：每次 touch 推为「最近活动 + 30 分钟」；超过即失效。';


--
-- Name: COLUMN dfc_session.revoked_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.revoked_at IS '撤销瞬时；非空表示该会话已作废，行保留用于审计与「撤销原因可读」。';


--
-- Name: COLUMN dfc_session.revoke_reason; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_session.revoke_reason IS '撤销原因码：logout / idle_timeout / absolute_timeout / password_changed / admin_revoke / account_disabled。';


--
-- Name: dfc_setting; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_setting (
    key text NOT NULL,
    value text NOT NULL,
    revision bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    updated_by text
);


--
-- Name: COLUMN dfc_setting.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_setting.updated_at IS '最近一次设置写入时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS，即 GET /settings 的 effective_at。权限版本自增（perm._BUMP_SQL）也刷这一列，故必须写瞬时 now() 而不是 to_char 墙钟串。';


--
-- Name: dfc_sink_delivery; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_sink_delivery (
    delivery_id text NOT NULL,
    execution_id text NOT NULL,
    step_id text NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    workspace_id text NOT NULL,
    target_json jsonb NOT NULL,
    external_location_json jsonb NOT NULL,
    input_rows_confirmed bigint,
    driver_affected_rows bigint,
    failed_rows bigint,
    unknown_rows bigint,
    preview_rows bigint,
    preview_kind text,
    sink_state text NOT NULL,
    reconciliation_state text DEFAULT 'none'::text NOT NULL,
    reconciled_by text,
    reconciled_at timestamp with time zone,
    compensation_json jsonb,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    trace_id text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    state_revision bigint DEFAULT 1 NOT NULL,
    current_reconciliation_id text,
    proposal_hash text,
    approved_plan_id text,
    CONSTRAINT ck_delivery_preview_kind CHECK (((preview_kind IS NULL) OR (preview_kind = ANY (ARRAY['sample'::text, 'bounded_prefix'::text])))),
    CONSTRAINT ck_delivery_reconciled_traceable CHECK (((reconciliation_state = ANY (ARRAY['none'::text, 'required'::text])) OR ((reconciled_by IS NOT NULL) AND (reconciled_at IS NOT NULL)))),
    CONSTRAINT ck_delivery_reconciliation_state CHECK ((reconciliation_state = ANY (ARRAY['none'::text, 'required'::text, 'confirmed_applied'::text, 'confirmed_not_applied'::text, 'manual_compensation'::text]))),
    CONSTRAINT ck_delivery_row_counts CHECK ((((input_rows_confirmed IS NULL) OR (input_rows_confirmed >= 0)) AND ((driver_affected_rows IS NULL) OR (driver_affected_rows >= 0)) AND ((failed_rows IS NULL) OR (failed_rows >= 0)) AND ((unknown_rows IS NULL) OR (unknown_rows >= 0)) AND ((preview_rows IS NULL) OR (preview_rows >= 0))))
);


--
-- Name: COLUMN dfc_sink_delivery.state_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_sink_delivery.state_revision IS '人工处置状态修订号（契约 :1782）：提案/拒绝/批准/核验状态每次改变 +1；与 revision 独立';


--
-- Name: COLUMN dfc_sink_delivery.current_reconciliation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_sink_delivery.current_reconciliation_id IS '当前生效的提案 ID；由 dfc_delivery_reconciliation.reconciliation_id 赋值，无提案为 NULL';


--
-- Name: COLUMN dfc_sink_delivery.proposal_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_sink_delivery.proposal_hash IS '当前生效提案的 JCS 摘要（契约 :1782/1785），复核必须回传同一个值';


--
-- Name: COLUMN dfc_sink_delivery.approved_plan_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_sink_delivery.approved_plan_id IS 'manual_compensation 双人批准后签发的计划 ID（契约 :1786）；未批准为 NULL';


--
-- Name: dfc_sink_effect; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_sink_effect (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    partition_id text NOT NULL,
    chunk_id text NOT NULL,
    payload_sha256 text NOT NULL,
    idempotency_key text NOT NULL,
    state text NOT NULL,
    target_receipt jsonb,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_sink_effect_state_check CHECK ((state = ANY (ARRAY['INTENT'::text, 'SUCCEEDED'::text, 'KNOWN_FAILED'::text, 'BLOCKED_UNKNOWN'::text])))
);


--
-- Name: dfc_source_chunk; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_source_chunk (
    plan_id text NOT NULL,
    partition_id text DEFAULT '__single__'::text NOT NULL,
    kind text NOT NULL,
    seq_id bigint NOT NULL,
    ordinal bigint,
    eof_sequence bigint,
    chunk_id text NOT NULL,
    record_range jsonb NOT NULL,
    source_version jsonb NOT NULL,
    encoding_version text NOT NULL,
    payload_sha256 text NOT NULL,
    payload_bytes bigint NOT NULL,
    row_count integer NOT NULL,
    payload bytea,
    rebuild_spec jsonb,
    state text NOT NULL,
    prepared_epoch bigint NOT NULL,
    broker_sequence bigint,
    prepared_at timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    CONSTRAINT dfc_source_chunk_check CHECK ((((kind = 'DATA'::text) AND (ordinal IS NOT NULL) AND (ordinal >= 0) AND (seq_id = ordinal) AND (eof_sequence IS NULL) AND (row_count > 0) AND (payload_bytes > 0) AND ((payload IS NOT NULL) OR (rebuild_spec IS NOT NULL))) OR ((kind = 'EOF'::text) AND (ordinal IS NULL) AND (eof_sequence = 0) AND (seq_id = eof_sequence) AND (row_count = 0) AND (payload_bytes = 0) AND (payload IS NULL) AND (rebuild_spec IS NOT NULL)))),
    CONSTRAINT dfc_source_chunk_kind_check CHECK ((kind = ANY (ARRAY['DATA'::text, 'EOF'::text]))),
    CONSTRAINT dfc_source_chunk_payload_bytes_check CHECK (((payload_bytes >= 0) AND (payload_bytes <= 8388608))),
    CONSTRAINT dfc_source_chunk_row_count_check CHECK (((row_count >= 0) AND (row_count <= 100000))),
    CONSTRAINT dfc_source_chunk_seq_id_check CHECK ((seq_id >= 0)),
    CONSTRAINT dfc_source_chunk_state_check CHECK ((state = ANY (ARRAY['PREPARED'::text, 'PUBLISHED'::text])))
);


--
-- Name: dfc_source_partition; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_source_partition (
    plan_id text NOT NULL,
    partition_id text DEFAULT '__single__'::text NOT NULL,
    anchor_spec jsonb NOT NULL,
    committed_ordinal bigint DEFAULT '-1'::integer NOT NULL,
    committed_position jsonb,
    read_position jsonb,
    owner_instance_id text NOT NULL,
    lease_until timestamp with time zone NOT NULL,
    generation bigint NOT NULL,
    stop_offset jsonb,
    stop_control_revision bigint,
    epoch bigint NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_source_plan; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_source_plan (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    plan_id text NOT NULL,
    source_identity jsonb NOT NULL,
    read_spec jsonb NOT NULL,
    source_version jsonb NOT NULL,
    manifest jsonb,
    format_version text NOT NULL,
    encoding_version text NOT NULL,
    plan_hash text NOT NULL,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_stage_node_reservation; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_stage_node_reservation (
    id text NOT NULL,
    execution_id text NOT NULL,
    stage_id text NOT NULL,
    node_id text NOT NULL,
    placement_revision bigint NOT NULL,
    generation bigint NOT NULL,
    slots integer NOT NULL,
    cpu_units numeric NOT NULL,
    memory_bytes bigint NOT NULL,
    state text NOT NULL,
    CONSTRAINT dfc_stage_node_reservation_cpu_units_check CHECK ((cpu_units >= (0)::numeric)),
    CONSTRAINT dfc_stage_node_reservation_memory_bytes_check CHECK ((memory_bytes >= 0)),
    CONSTRAINT dfc_stage_node_reservation_slots_check CHECK ((slots > 0)),
    CONSTRAINT dfc_stage_node_reservation_state_check CHECK ((state = ANY (ARRAY['active'::text, 'released'::text])))
);


--
-- Name: dfc_task_event; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_task_event (
    node_id text NOT NULL,
    event_id text NOT NULL,
    task_id text NOT NULL,
    execution_id text,
    step_id text,
    event_type text NOT NULL,
    payload_sha256 text NOT NULL,
    response_json jsonb NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_task_event_payload_sha256 CHECK ((payload_sha256 ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_task_event_response_object CHECK ((jsonb_typeof(response_json) = 'object'::text))
);


--
-- Name: TABLE dfc_task_event; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_task_event IS '节点任务事件幂等台账：主键 (node_id, event_id)，只由 record_events 写入；同一 event_id 同载荷重放返回 response_json 原文、异载荷 409 task.event_conflict（契约 §9.13，D-236）';


--
-- Name: COLUMN dfc_task_event.node_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.node_id IS '上报事件的节点 id（dfc_node.id），与 event_id 一起构成幂等键';


--
-- Name: COLUMN dfc_task_event.event_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.event_id IS '节点侧生成的事件 id，同一节点内唯一；重放判定的键';


--
-- Name: COLUMN dfc_task_event.task_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.task_id IS '上报路径里的任务 id（dfc_execution.id），仅用于排查与 (task_id, received_at) 索引，不作幂等键';


--
-- Name: COLUMN dfc_task_event.execution_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.execution_id IS '事件指向的执行 id（dfc_execution.id），心跳类事件可空';


--
-- Name: COLUMN dfc_task_event.step_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.step_id IS '事件指向的步骤 id（dfc_exec_step.step_id），心跳类事件可空';


--
-- Name: COLUMN dfc_task_event.event_type; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.event_type IS '事件类型（EVENT_TYPES 闭集内的取值），落库便于「同 event_id 异 type」核对';


--
-- Name: COLUMN dfc_task_event.payload_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.payload_sha256 IS '客户端 payload 的规范化摘要（sort_keys + 紧凑分隔符 + UTF-8 原文，sha256 小写十六进制）；重放判定的唯一依据';


--
-- Name: COLUMN dfc_task_event.response_json; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.response_json IS '首次受理时返回给节点的完整 202 body：重放时原样回吐，保证回执逐字一致';


--
-- Name: COLUMN dfc_task_event.received_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_task_event.received_at IS '首次受理时刻（重放不刷新）；与 response_json.received_at 是同一瞬时';


--
-- Name: dfc_task_watermark; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_task_watermark (
    workspace_id text NOT NULL,
    flow_id text NOT NULL,
    step_id text NOT NULL,
    scope_hash text NOT NULL,
    cursor jsonb NOT NULL,
    last_execution_id text NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: dfc_transform_chunk; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_transform_chunk (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    partition_id text NOT NULL,
    output_index bigint NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    parent_chunk_ids jsonb NOT NULL,
    output_kind text NOT NULL,
    output_chunk_id text NOT NULL,
    payload_sha256 text NOT NULL,
    payload_bytes bigint NOT NULL,
    row_count integer NOT NULL,
    payload bytea,
    state text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    published_at timestamp with time zone,
    encoding_version text,
    CONSTRAINT ck_transform_chunk_encoding_version CHECK (((encoding_version IS NULL) OR (btrim(encoding_version) <> ''::text))),
    CONSTRAINT dfc_transform_chunk_check CHECK ((((output_kind = 'DATA'::text) AND (row_count > 0) AND (payload_bytes > 0) AND (payload IS NOT NULL)) OR ((output_kind = ANY (ARRAY['ZERO'::text, 'EOF'::text])) AND (row_count = 0) AND (payload_bytes = 0) AND (payload IS NULL)))),
    CONSTRAINT dfc_transform_chunk_output_kind_check CHECK ((output_kind = ANY (ARRAY['DATA'::text, 'ZERO'::text, 'EOF'::text]))),
    CONSTRAINT dfc_transform_chunk_payload_bytes_check CHECK (((payload_bytes >= 0) AND (payload_bytes <= 8388608))),
    CONSTRAINT dfc_transform_chunk_row_count_check CHECK (((row_count >= 0) AND (row_count <= 100000))),
    CONSTRAINT dfc_transform_chunk_state_check CHECK ((state = ANY (ARRAY['PREPARED'::text, 'PUBLISHED'::text])))
);


--
-- Name: COLUMN dfc_transform_chunk.encoding_version; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_transform_chunk.encoding_version IS '产出块编码版本，写入时必填；历史行可能为 NULL（旧实现未记），NULL 视为无法确认编码，读取按隔离处理';


--
-- Name: dfc_transform_input; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_transform_input (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    input_identity text NOT NULL,
    parent_chunk_ids jsonb NOT NULL,
    output_manifest jsonb NOT NULL,
    output_count bigint NOT NULL,
    manifest_sha256 text NOT NULL,
    state text NOT NULL,
    attempt bigint NOT NULL,
    epoch bigint NOT NULL,
    trace_id text NOT NULL,
    resource_set_id text,
    input_sha256 text,
    bound_at timestamp with time zone,
    CONSTRAINT ck_transform_input_input_sha256 CHECK (((input_sha256 IS NULL) OR (input_sha256 ~ '^[0-9a-f]{64}$'::text))),
    CONSTRAINT dfc_transform_input_output_count_check CHECK ((output_count >= 0)),
    CONSTRAINT dfc_transform_input_state_check CHECK ((state = ANY (ARRAY['PREPARING'::text, 'COMPLETE'::text, 'ACKED'::text])))
);


--
-- Name: COLUMN dfc_transform_input.resource_set_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_transform_input.resource_set_id IS '产生该输入时步骤生效的执行级资源集（dfc_execution_resource_set.id）；历史行可为 NULL';


--
-- Name: COLUMN dfc_transform_input.input_sha256; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_transform_input.input_sha256 IS '首次绑定的输入内容摘要（64 位小写十六进制 sha256）；存量行为 NULL，仅作内部账目，不进任何响应体。';


--
-- Name: COLUMN dfc_transform_input.bound_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_transform_input.bound_at IS '首次绑定输入的瞬时（TIMESTAMPTZ）；存量行为 NULL，重试不改写已有值。';


--
-- Name: dfc_trigger_receipt; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_trigger_receipt (
    trigger_key text NOT NULL,
    execution_id text,
    trigger_kind text NOT NULL,
    identity jsonb NOT NULL,
    trace_id text NOT NULL,
    state text NOT NULL,
    reason text,
    schedule_revision bigint,
    scheduled_at timestamp with time zone,
    CONSTRAINT dfc_trigger_receipt_check CHECK ((((state = 'created'::text) AND (execution_id IS NOT NULL)) OR ((state = 'skipped'::text) AND (execution_id IS NULL)))),
    CONSTRAINT dfc_trigger_receipt_state_check CHECK ((state = ANY (ARRAY['created'::text, 'skipped'::text])))
);


--
-- Name: dfc_user; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_user (
    id text NOT NULL,
    account text NOT NULL,
    name text NOT NULL,
    role text NOT NULL,
    dept text,
    status text DEFAULT 'active'::text NOT NULL,
    password_hash text NOT NULL,
    must_change_password integer DEFAULT 0 NOT NULL,
    last_login timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    employee_no character varying(64),
    email character varying(254),
    phone character varying(32),
    title character varying(128),
    remark character varying(1000),
    password_changed_at timestamp with time zone,
    last_login_ip text,
    disabled_at timestamp with time zone,
    disabled_by text,
    updated_by text,
    updated_at timestamp with time zone,
    created_by text
);


--
-- Name: COLUMN dfc_user.last_login; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.last_login IS '最近一次登录成功的时刻（TIMESTAMPTZ，可空＝从未登录）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS（timeutil.fmt）。';


--
-- Name: COLUMN dfc_user.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.created_at IS '账号创建时刻（TIMESTAMPTZ）；对外仍按 Asia/Shanghai 输出 YYYY-MM-DD HH:MM:SS。';


--
-- Name: COLUMN dfc_user.employee_no; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.employee_no IS '工号，可选，不唯一；NULL 表示未填写或已清除';


--
-- Name: COLUMN dfc_user.email; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.email IS '邮箱，可选，不唯一、不做验证；NULL 表示未填写或已清除';


--
-- Name: COLUMN dfc_user.phone; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.phone IS '电话，可选，不唯一、不做验证；NULL 表示未填写或已清除';


--
-- Name: COLUMN dfc_user.title; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.title IS '职务，可选；NULL 表示未填写或已清除';


--
-- Name: COLUMN dfc_user.remark; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.remark IS '账号备注，可选；NULL 表示未填写或已清除';


--
-- Name: COLUMN dfc_user.password_changed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.password_changed_at IS '最近一次设置口令的时刻（TIMESTAMPTZ），由服务端写入；NULL 表示从未改过。';


--
-- Name: COLUMN dfc_user.last_login_ip; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.last_login_ip IS '最近一次登录成功的来源 IP，由服务端写入';


--
-- Name: COLUMN dfc_user.disabled_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.disabled_at IS '最近一次被禁用的时刻（TIMESTAMPTZ），启用时清空；NULL 表示当前未被禁用。';


--
-- Name: COLUMN dfc_user.disabled_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.disabled_by IS '最近一次禁用操作的账号或账号 ID，启用时清空';


--
-- Name: COLUMN dfc_user.updated_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.updated_by IS '最近一次资料或安全属性变更的操作者';


--
-- Name: COLUMN dfc_user.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.updated_at IS '最近一次资料或安全属性变更的时刻（TIMESTAMPTZ）；NULL 表示迁移前无记录。';


--
-- Name: COLUMN dfc_user.created_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_user.created_by IS '创建该账号的账号 id（自引用 dfc_user(id)）；系统初始化与 0080 之前的存量用户为 NULL，界面显示「系统」。只读，管理请求不可伪造。';


--
-- Name: dfc_workspace; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_workspace (
    id text NOT NULL,
    name text NOT NULL,
    status text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    remark text,
    member_revision bigint DEFAULT 1 CONSTRAINT dfc_workspace_member_revision_not_null1 NOT NULL,
    deleted_at timestamp with time zone,
    deletion_operation_id text,
    deletion_phase text,
    deletion_requested_by text,
    deletion_revision bigint DEFAULT 0 NOT NULL,
    direction text DEFAULT 'general'::text NOT NULL,
    CONSTRAINT ck_workspace_direction CHECK ((direction = ANY (ARRAY['datasource'::text, 'model'::text, 'operator'::text, 'lineage'::text, 'resource'::text, 'flow'::text, 'execution_log'::text, 'runtime_monitor'::text, 'general'::text]))),
    CONSTRAINT ck_workspace_status CHECK ((status = ANY (ARRAY['active'::text, 'archived'::text])))
);


--
-- Name: COLUMN dfc_workspace.deleted_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.deleted_at IS '永久删除登记时刻（墓碑）。非空即已退出一切读写与列表可见性；行本身保留以供删除状态查询与审计。';


--
-- Name: COLUMN dfc_workspace.deletion_operation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.deletion_operation_id IS '永久删除操作标识；GET /workspaces/{wid}/deletion 用它回报同一次操作。';


--
-- Name: COLUMN dfc_workspace.deletion_phase; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.deletion_phase IS '删除阶段（已清空即 completed）；与契约的 state 区分：phase 描述本端已完成到哪一步。';


--
-- Name: COLUMN dfc_workspace.deletion_requested_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.deletion_requested_by IS '发起永久删除的用户主键；审计里另有一条不可删除的「永久删除业务空间」留痕。';


--
-- Name: COLUMN dfc_workspace.deletion_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.deletion_revision IS '删除记录自身的版本号，从 1 开始；与空间版本号（revision）分开推进。';


--
-- Name: COLUMN dfc_workspace.direction; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace.direction IS '空间方向（架构 A.1.0）：八个具体方向之一（datasource/model/operator/lineage/resource/flow/execution_log/runtime_monitor），或 general 表示尚未归类。只有 general 空间可以按契约 §9.9.2 一次性归类为具体方向，归类后不可再改；全新初始化由 delta.sql 把口径收敛为八方向、无 general。';


--
-- Name: dfc_workspace_deletion_outbox; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_workspace_deletion_outbox (
    event_id text NOT NULL,
    operation_id text NOT NULL,
    workspace_id text NOT NULL,
    workspace_revision bigint NOT NULL,
    request_hash text NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    state text DEFAULT 'pending'::text NOT NULL,
    lease_owner text,
    lease_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    journal_ref text,
    journal_hash text,
    journal_sequence bigint,
    journaled_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_workspace_deletion_outbox_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'leased'::text, 'appended'::text, 'confirmed'::text, 'quarantine'::text])))
);


--
-- Name: TABLE dfc_workspace_deletion_outbox; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_workspace_deletion_outbox IS '业务空间永久删除的 outbox 工单。一行一次派发意图：在删除事务内与墓碑同时写入（无网络 IO），由 dispatcher 或同步确认路径提交到独立追加日志，回读校验后再以 CAS 置 confirmed（部署与运维 §6.2）。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.event_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.event_id IS '事件 id（主键）。独立日志按它去重：同 id 同内容返回原记录，异内容为 conflict。与 operation_id 不同——同一次删除操作在 blocked → completed 中会产生两条事件。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.operation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.operation_id IS '这次删除操作的编号，与 dfc_workspace_tombstone.deletion_operation_id 同值；它是「同一份删除意图」的身份，跨多次事件保持不变。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.workspace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.workspace_id IS '被删除的业务空间 id。刻意不建外键：业务行会被物理清理，本表必须留到独立日志确认之后。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.workspace_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.workspace_revision IS '这次事件冻结的空间版本号。完成事件用删除后的 revision，blocked 事件用发起时的 revision；回读校验必须与独立日志中的同名字段逐字相同。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.request_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.request_hash IS '冻结的规范请求摘要（小写十六进制 SHA-256）。同 Idempotency-Key 携带不同摘要即不同操作，独立日志据此证明「同 id 同内容」。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.event_type; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.event_type IS '事件类型：workspace.deletion.blocked（被清理门禁挡住）或workspace.deletion.completed（空间已永久删除）。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.payload; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.payload IS '冻结的事件载荷（requested_by、requested_at、audit_snapshot 等）。写入后不再修改：派发时用它重建独立日志记录，回读时逐字段比对。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.state IS '派发状态：pending 待派发、leased 已被 dispatcher 领取、appended 已提交但未确认、confirmed 回读校验与 PG CAS 均完成、quarantine 隔离待人工处理。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.lease_owner; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.lease_owner IS '持有租约的 dispatcher 实例标识；非租约持有者不得派发同一事件。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.lease_until; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.lease_until IS '租约到期时间。到期后其它 dispatcher 可重新领取，避免单点崩溃永久卡住派发。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.attempts; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.attempts IS '已尝试派发次数。只用于观测与退避，不参与正确性判断。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.journal_ref; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.journal_ref IS '独立日志中的记录引用（日志实例 + 事件 id），确认后由回读结果写入。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.journal_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.journal_hash IS '独立日志记录的 record_hash；回读校验通过后才与 journal_ref 一起落库。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.journal_sequence; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.journal_sequence IS '独立日志返回的单调递增游标。小于当前 head 说明链已推进，回退即隔离。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.journaled_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.journaled_at IS '独立日志确认时间；与 journal_ref/journal_hash 同一次 CAS 写入。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.last_error; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.last_error IS '最近一次派发失败的原因摘要（不含密钥与请求体）。成功后清空。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.created_at IS '工单创建时间（UTC），等于冻结事务的提交时间。';


--
-- Name: COLUMN dfc_workspace_deletion_outbox.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_deletion_outbox.updated_at IS '最后一次状态变更时间（UTC）。';


--
-- Name: dfc_workspace_member; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_workspace_member (
    workspace_id text NOT NULL,
    user_id text NOT NULL,
    status text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    added_by text NOT NULL,
    added_at timestamp with time zone NOT NULL,
    removed_at timestamp with time zone,
    removed_by text,
    updated_at timestamp with time zone,
    updated_by text,
    note character varying(1000),
    CONSTRAINT ck_workspace_member_status CHECK ((status = ANY (ARRAY['active'::text, 'removed'::text])))
);


--
-- Name: COLUMN dfc_workspace_member.removed_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_member.removed_by IS '最近一次移除成员的操作者；状态回到 active 时清空';


--
-- Name: COLUMN dfc_workspace_member.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_member.updated_at IS '最近一次成员状态/备注变更的时间';


--
-- Name: COLUMN dfc_workspace_member.updated_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_member.updated_by IS '最近一次成员状态/备注变更的操作者';


--
-- Name: COLUMN dfc_workspace_member.note; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_member.note IS '成员备注，可选；NULL 表示未填写或已清除';


--
-- Name: dfc_workspace_reference; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_workspace_reference (
    id text NOT NULL,
    target_workspace_id text NOT NULL,
    source_workspace_id text NOT NULL,
    source_asset_kind text NOT NULL,
    source_asset_id text NOT NULL,
    source_version_id text NOT NULL,
    state text NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    revoked_by text,
    revoked_at timestamp with time zone,
    CONSTRAINT dfc_workspace_reference_check CHECK ((target_workspace_id <> source_workspace_id)),
    CONSTRAINT dfc_workspace_reference_state_check CHECK ((state = ANY (ARRAY['active'::text, 'revoked'::text])))
);


--
-- Name: TABLE dfc_workspace_reference; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_workspace_reference IS '跨方向只读引用：目标空间按精确版本读源空间的资产（契约 §9.9.2）。撤销写成 state=revoked 的墓碑，重新授权开新行，绝不级联删除历史（架构 :3065）。';


--
-- Name: COLUMN dfc_workspace_reference.id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.id IS '引用 id（ref_ 前缀）。撤销后这一行仍在，只改 state。';


--
-- Name: COLUMN dfc_workspace_reference.target_workspace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.target_workspace_id IS '引用所在空间（读的一方），即路由里的 {wid}。';


--
-- Name: COLUMN dfc_workspace_reference.source_workspace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.source_workspace_id IS '被引用的源空间（提供资产的一方）。必须与目标空间不同。';


--
-- Name: COLUMN dfc_workspace_reference.source_asset_kind; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.source_asset_kind IS '源资产类型：datasource/resource/model/flow/operator/file_input（与 assets/move 同一套口径）。';


--
-- Name: COLUMN dfc_workspace_reference.source_asset_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.source_asset_id IS '源资产 id，按 source_asset_kind 解释。';


--
-- Name: COLUMN dfc_workspace_reference.source_version_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.source_version_id IS '精确版本标识。有版本表的资产（resource/model/flow/operator）必须指向不可变版本；没有版本表的资产（datasource/file_input）为空串。';


--
-- Name: COLUMN dfc_workspace_reference.state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.state IS 'active 生效中、revoked 已撤销（墓碑，重新授权开新行）。';


--
-- Name: COLUMN dfc_workspace_reference.revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.revision IS '引用自身版本号，用于撤销时的 If-Match 与撤销返回。';


--
-- Name: COLUMN dfc_workspace_reference.created_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.created_by IS '建立引用的人（仅 super）。';


--
-- Name: COLUMN dfc_workspace_reference.created_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.created_at IS '建立时间（UTC）。';


--
-- Name: COLUMN dfc_workspace_reference.revoked_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.revoked_by IS '撤销人；未撤销时为空。';


--
-- Name: COLUMN dfc_workspace_reference.revoked_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_reference.revoked_at IS '撤销时间；未撤销时为空。';


--
-- Name: dfc_workspace_tombstone; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.dfc_workspace_tombstone (
    workspace_id text NOT NULL,
    workspace_name text NOT NULL,
    deletion_operation_id text NOT NULL,
    idempotency_key text NOT NULL,
    request_hash text NOT NULL,
    requested_by text NOT NULL,
    requested_at timestamp with time zone NOT NULL,
    workspace_revision bigint NOT NULL,
    completed_at timestamp with time zone,
    audit_event_id text NOT NULL,
    audit_snapshot jsonb NOT NULL,
    recovery_journal_ref text,
    recovery_journal_hash text,
    recovery_journaled_at timestamp with time zone,
    state text NOT NULL,
    phase text NOT NULL,
    blocked_reasons jsonb DEFAULT '[]'::jsonb NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT dfc_workspace_tombstone_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'blocked'::text, 'unknown'::text, 'completed'::text])))
);


--
-- Name: TABLE dfc_workspace_tombstone; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON TABLE public.dfc_workspace_tombstone IS '业务空间永久删除的登记记录。刻意不建到 dfc_workspace 的外键：业务行迟早物理清理，而本记录必须留到所有可恢复备份链过期、恢复保护验证过之后（架构 :3052）。';


--
-- Name: COLUMN dfc_workspace_tombstone.workspace_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.workspace_id IS '被删除空间的 id。一行一个空间：同一空间只登记一次永久删除。';


--
-- Name: COLUMN dfc_workspace_tombstone.workspace_name; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.workspace_name IS '删除时的空间名快照。业务行清理后仍要能按名字回答「这个空间去哪了」。';


--
-- Name: COLUMN dfc_workspace_tombstone.deletion_operation_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.deletion_operation_id IS '这次删除操作的编号，与 0050 的 dfc_workspace.deletion_operation_id 同值。';


--
-- Name: COLUMN dfc_workspace_tombstone.idempotency_key; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.idempotency_key IS '发起删除时客户端带来的 Idempotency-Key。本表用它防「同一次删除被重放出两条不同操作」，响应回放仍归 dfc_idempotency 管（架构 :3053）。';


--
-- Name: COLUMN dfc_workspace_tombstone.request_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.request_hash IS '发起删除的规范请求摘要（小写十六进制 SHA-256）；同键不同摘要 = 不同操作。';


--
-- Name: COLUMN dfc_workspace_tombstone.requested_by; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.requested_by IS '发起人账号 id。删除是仅 super 可做的操作。';


--
-- Name: COLUMN dfc_workspace_tombstone.requested_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.requested_at IS '发起时间（UTC）。';


--
-- Name: COLUMN dfc_workspace_tombstone.workspace_revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.workspace_revision IS '发起删除时所依据的空间版本号，用于事后回答「删的是哪个版本」。';


--
-- Name: COLUMN dfc_workspace_tombstone.completed_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.completed_at IS '登记完成时间；本实现的永久删除是「登即完成」，与 state=completed 同时写入。';


--
-- Name: COLUMN dfc_workspace_tombstone.audit_event_id; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.audit_event_id IS '对应的审计事件 id（dfc_audit.id），供审计侧反查这次删除。';


--
-- Name: COLUMN dfc_workspace_tombstone.audit_snapshot; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.audit_snapshot IS '删除当时的审计快照（动作、目标、前后版本号等），业务行清理后仍可读。';


--
-- Name: COLUMN dfc_workspace_tombstone.recovery_journal_ref; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.recovery_journal_ref IS '独立恢复日志（D-05）中的记录引用；只有回读校验与 PG CAS 均完成才写入，为空表示尚未确认（部署与运维 §6.2）。';


--
-- Name: COLUMN dfc_workspace_tombstone.recovery_journal_hash; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.recovery_journal_hash IS '独立恢复日志记录的 record_hash（SHA-256(JCS 记录去 record_hash 与 signature)）；与 recovery_journal_ref 同一次 CAS 写入，供事后证明该次删除进入了日志链。';


--
-- Name: COLUMN dfc_workspace_tombstone.recovery_journaled_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.recovery_journaled_at IS '独立恢复日志确认时间；未确认时为 NULL。它与 recovery_journal_ref 同源，不能早于 requested_at。';


--
-- Name: COLUMN dfc_workspace_tombstone.state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.state IS '登记状态：pending 待清理、blocked 被挡、unknown 未知、completed 已完成。';


--
-- Name: COLUMN dfc_workspace_tombstone.phase; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.phase IS '清理阶段（与 state 分开，留给后续异步清理扩展），本实现固定为 completed。';


--
-- Name: COLUMN dfc_workspace_tombstone.blocked_reasons; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.blocked_reasons IS '被挡原因的 JSON 数组；没有阻塞时为空数组。';


--
-- Name: COLUMN dfc_workspace_tombstone.revision; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.revision IS '登记记录自身的版本号，从 1 开始，与空间版本号分开推进。';


--
-- Name: COLUMN dfc_workspace_tombstone.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.dfc_workspace_tombstone.updated_at IS '登记记录最后更新时间（UTC）。';


--
-- Name: task_state; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.task_state (
    execution_id text NOT NULL,
    step_id text NOT NULL,
    cursor text,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: COLUMN task_state.updated_at; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON COLUMN public.task_state.updated_at IS '外部工具任务状态最近更新时刻（TIMESTAMPTZ）；应用侧只建表不读写，后果由外部工具使用方承担。';


--
-- Name: dfc_edge_chunk ck_edge_chunk_kind_no_zero; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_edge_chunk
    ADD CONSTRAINT ck_edge_chunk_kind_no_zero CHECK ((kind = ANY (ARRAY['DATA'::text, 'EOF'::text]))) NOT VALID;


--
-- Name: dfc_exec_chunk ck_exec_chunk_kind_no_zero; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_exec_chunk
    ADD CONSTRAINT ck_exec_chunk_kind_no_zero CHECK ((kind = ANY (ARRAY['DATA'::text, 'EOF'::text]))) NOT VALID;


--
-- Name: dfc_operator ck_operator_category; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_operator
    ADD CONSTRAINT ck_operator_category CHECK (((category IS NULL) OR (category = ANY (ARRAY['data_transform'::text, 'clean_validate'::text, 'aggregate_summary'::text, 'join_enrich'::text, 'route_dispatch'::text, 'other'::text])))) NOT VALID;


--
-- Name: dfc_resource ck_resource_source_kind; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_resource
    ADD CONSTRAINT ck_resource_source_kind CHECK ((source_kind = ANY (ARRAY['manual'::text, 'upload'::text, 'query'::text, 'objects'::text]))) NOT VALID;


--
-- Name: CONSTRAINT ck_resource_source_kind ON dfc_resource; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON CONSTRAINT ck_resource_source_kind ON public.dfc_resource IS 'D-195：source_kind 闭集按设计四值落地（含尚未实现的 objects）；NOT VALID 只豁免存量行，新写入照检';


--
-- Name: dfc_transform_chunk ck_transform_chunk_output_kind_no_zero; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_transform_chunk
    ADD CONSTRAINT ck_transform_chunk_output_kind_no_zero CHECK ((output_kind = ANY (ARRAY['DATA'::text, 'EOF'::text]))) NOT VALID;


--
-- Name: dfc_alert_legacy_quarantine dfc_alert_legacy_quarantine_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert_legacy_quarantine
    ADD CONSTRAINT dfc_alert_legacy_quarantine_pkey PRIMARY KEY (legacy_id);


--
-- Name: dfc_alert dfc_alert_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert
    ADD CONSTRAINT dfc_alert_pkey PRIMARY KEY (id);


--
-- Name: dfc_asset_folder dfc_asset_folder_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_folder
    ADD CONSTRAINT dfc_asset_folder_pkey PRIMARY KEY (id);


--
-- Name: dfc_asset_snapshot dfc_asset_snapshot_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_snapshot
    ADD CONSTRAINT dfc_asset_snapshot_pkey PRIMARY KEY (snapshot_id);


--
-- Name: dfc_asset_transfer dfc_asset_transfer_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_transfer
    ADD CONSTRAINT dfc_asset_transfer_pkey PRIMARY KEY (id);


--
-- Name: dfc_audit dfc_audit_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_audit
    ADD CONSTRAINT dfc_audit_pkey PRIMARY KEY (id);


--
-- Name: dfc_backup_catalog_generation dfc_backup_catalog_generation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_backup_catalog_generation
    ADD CONSTRAINT dfc_backup_catalog_generation_pkey PRIMARY KEY (generation_id);


--
-- Name: dfc_backup_catalog_ref dfc_backup_catalog_ref_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_backup_catalog_ref
    ADD CONSTRAINT dfc_backup_catalog_ref_pkey PRIMARY KEY (generation_id, holder_kind, holder_id);


--
-- Name: dfc_backup_drill dfc_backup_drill_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_backup_drill
    ADD CONSTRAINT dfc_backup_drill_pkey PRIMARY KEY (id);


--
-- Name: dfc_backup_run dfc_backup_run_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_backup_run
    ADD CONSTRAINT dfc_backup_run_pkey PRIMARY KEY (id);


--
-- Name: dfc_build_intent dfc_build_intent_model_id_target_version_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_build_intent
    ADD CONSTRAINT dfc_build_intent_model_id_target_version_key UNIQUE (model_id, target_version);


--
-- Name: dfc_build_intent dfc_build_intent_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_build_intent
    ADD CONSTRAINT dfc_build_intent_pkey PRIMARY KEY (id);


--
-- Name: dfc_build_node_receipt dfc_build_node_receipt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_build_node_receipt
    ADD CONSTRAINT dfc_build_node_receipt_pkey PRIMARY KEY (build_id, attempt, node_id, candidate_id);


--
-- Name: dfc_datasource dfc_datasource_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_datasource
    ADD CONSTRAINT dfc_datasource_pkey PRIMARY KEY (id);


--
-- Name: dfc_delivery_capability dfc_delivery_capability_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_capability
    ADD CONSTRAINT dfc_delivery_capability_pkey PRIMARY KEY (capability_id);


--
-- Name: dfc_delivery_reconciliation_effect dfc_delivery_reconciliation_effect_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_reconciliation_effect
    ADD CONSTRAINT dfc_delivery_reconciliation_effect_pkey PRIMARY KEY (reconciliation_id, execution_id, step_id, partition_id, chunk_id);


--
-- Name: dfc_delivery_reconciliation dfc_delivery_reconciliation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_reconciliation
    ADD CONSTRAINT dfc_delivery_reconciliation_pkey PRIMARY KEY (reconciliation_id);


--
-- Name: dfc_dependency_status dfc_dependency_status_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_dependency_status
    ADD CONSTRAINT dfc_dependency_status_pkey PRIMARY KEY (component);


--
-- Name: dfc_ds_column dfc_ds_column_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ds_column
    ADD CONSTRAINT dfc_ds_column_pkey PRIMARY KEY (ds_id, schema_name, table_name, col_name);


--
-- Name: dfc_ds_table dfc_ds_table_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ds_table
    ADD CONSTRAINT dfc_ds_table_pkey PRIMARY KEY (ds_id, schema_name, table_name);


--
-- Name: dfc_edge_checkpoint dfc_edge_checkpoint_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_edge_checkpoint
    ADD CONSTRAINT dfc_edge_checkpoint_pkey PRIMARY KEY (execution_id, edge_id, partition_id);


--
-- Name: dfc_edge_chunk dfc_edge_chunk_execution_id_edge_id_chunk_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_edge_chunk
    ADD CONSTRAINT dfc_edge_chunk_execution_id_edge_id_chunk_id_key UNIQUE (execution_id, edge_id, chunk_id);


--
-- Name: dfc_edge_chunk dfc_edge_chunk_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_edge_chunk
    ADD CONSTRAINT dfc_edge_chunk_pkey PRIMARY KEY (execution_id, edge_id, partition_id, ordinal);


--
-- Name: dfc_exec_chunk dfc_exec_chunk_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_chunk
    ADD CONSTRAINT dfc_exec_chunk_pkey PRIMARY KEY (execution_id, step_id, edge_id, partition_id, chunk_id, attempt, epoch);


--
-- Name: dfc_exec_log dfc_exec_log_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_log
    ADD CONSTRAINT dfc_exec_log_pkey PRIMARY KEY (id);


--
-- Name: dfc_exec_step dfc_exec_step_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_step
    ADD CONSTRAINT dfc_exec_step_pkey PRIMARY KEY (execution_id, step_id);


--
-- Name: dfc_execution dfc_execution_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution
    ADD CONSTRAINT dfc_execution_pkey PRIMARY KEY (id);


--
-- Name: dfc_execution_resource_scope dfc_execution_resource_scope_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_scope
    ADD CONSTRAINT dfc_execution_resource_scope_pkey PRIMARY KEY (execution_id, step_id);


--
-- Name: dfc_execution_resource_set dfc_execution_resource_set_execution_id_step_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_set
    ADD CONSTRAINT dfc_execution_resource_set_execution_id_step_id_id_key UNIQUE (execution_id, step_id, id);


--
-- Name: dfc_execution_resource_set dfc_execution_resource_set_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_set
    ADD CONSTRAINT dfc_execution_resource_set_pkey PRIMARY KEY (id);


--
-- Name: dfc_file_input_distribution dfc_file_input_distribution_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input_distribution
    ADD CONSTRAINT dfc_file_input_distribution_pkey PRIMARY KEY (input_id, distribution_id, node_id, generation);


--
-- Name: dfc_file_input_pin dfc_file_input_pin_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input_pin
    ADD CONSTRAINT dfc_file_input_pin_pkey PRIMARY KEY (input_id, holder_kind, holder_id);


--
-- Name: dfc_file_input dfc_file_input_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input
    ADD CONSTRAINT dfc_file_input_pkey PRIMARY KEY (id);


--
-- Name: dfc_flow_edge dfc_flow_edge_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_edge
    ADD CONSTRAINT dfc_flow_edge_pkey PRIMARY KEY (flow_id, edge_id);


--
-- Name: dfc_flow dfc_flow_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow
    ADD CONSTRAINT dfc_flow_pkey PRIMARY KEY (id);


--
-- Name: dfc_flow_release dfc_flow_release_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_release
    ADD CONSTRAINT dfc_flow_release_pkey PRIMARY KEY (flow_id, release);


--
-- Name: dfc_flow_step_input dfc_flow_step_input_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_step_input
    ADD CONSTRAINT dfc_flow_step_input_pkey PRIMARY KEY (flow_id, step_id, from_step);


--
-- Name: dfc_flow_step dfc_flow_step_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_step
    ADD CONSTRAINT dfc_flow_step_pkey PRIMARY KEY (flow_id, step_id);


--
-- Name: dfc_idempotency dfc_idempotency_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_idempotency
    ADD CONSTRAINT dfc_idempotency_pkey PRIMARY KEY (user_id, method, canonical_path, key);


--
-- Name: dfc_ipc_receipt dfc_ipc_receipt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ipc_receipt
    ADD CONSTRAINT dfc_ipc_receipt_pkey PRIMARY KEY (execution_id, step_id, epoch, event_seq);


--
-- Name: dfc_lineage_field dfc_lineage_field_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_lineage_field
    ADD CONSTRAINT dfc_lineage_field_pkey PRIMARY KEY (release_id, step_id, out_field, source_identity);


--
-- Name: dfc_lineage_unknown dfc_lineage_unknown_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_lineage_unknown
    ADD CONSTRAINT dfc_lineage_unknown_pkey PRIMARY KEY (release_id, step_id, field_name);


--
-- Name: dfc_login_attempt dfc_login_attempt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_login_attempt
    ADD CONSTRAINT dfc_login_attempt_pkey PRIMARY KEY (id);


--
-- Name: dfc_model_edge dfc_model_edge_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_edge
    ADD CONSTRAINT dfc_model_edge_pkey PRIMARY KEY (model_id, edge_id);


--
-- Name: dfc_model_node dfc_model_node_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_node
    ADD CONSTRAINT dfc_model_node_pkey PRIMARY KEY (model_id, node_id);


--
-- Name: dfc_model dfc_model_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model
    ADD CONSTRAINT dfc_model_pkey PRIMARY KEY (id);


--
-- Name: dfc_model_version dfc_model_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_version
    ADD CONSTRAINT dfc_model_version_pkey PRIMARY KEY (model_id, version);


--
-- Name: dfc_node_capacity_assessment dfc_node_capacity_assessment_assessment_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_capacity_assessment
    ADD CONSTRAINT dfc_node_capacity_assessment_assessment_id_key UNIQUE (assessment_id);


--
-- Name: dfc_node_capacity_assessment dfc_node_capacity_assessment_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_capacity_assessment
    ADD CONSTRAINT dfc_node_capacity_assessment_pkey PRIMARY KEY (node_id);


--
-- Name: dfc_node_command dfc_node_command_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_command
    ADD CONSTRAINT dfc_node_command_pkey PRIMARY KEY (command_id);


--
-- Name: dfc_node_identity_binding dfc_node_identity_binding_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity_binding
    ADD CONSTRAINT dfc_node_identity_binding_pkey PRIMARY KEY (node_id, role);


--
-- Name: dfc_node_identity dfc_node_identity_created_by_issuance_method_issuance_path__key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_created_by_issuance_method_issuance_path__key UNIQUE (created_by, issuance_method, issuance_path, issuance_idempotency_key);


--
-- Name: dfc_node_identity dfc_node_identity_node_id_principal_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_node_id_principal_key UNIQUE (node_id, principal);


--
-- Name: dfc_node_identity dfc_node_identity_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_pkey PRIMARY KEY (principal);


--
-- Name: dfc_node_identity dfc_node_identity_token_hash_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_token_hash_key UNIQUE (token_hash);


--
-- Name: dfc_node_installation dfc_node_installation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_installation
    ADD CONSTRAINT dfc_node_installation_pkey PRIMARY KEY (node_id);


--
-- Name: dfc_node_operation_event dfc_node_operation_event_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation_event
    ADD CONSTRAINT dfc_node_operation_event_pkey PRIMARY KEY (operation_id, id);


--
-- Name: dfc_node_operation dfc_node_operation_kind_check; Type: CHECK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_kind_check CHECK ((kind = ANY (ARRAY['install'::text, 'stop'::text, 'uninstall'::text, 'drain'::text, 'resume'::text]))) NOT VALID;


--
-- Name: dfc_node_operation dfc_node_operation_node_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_node_id_id_key UNIQUE (node_id, id);


--
-- Name: dfc_node_operation dfc_node_operation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_pkey PRIMARY KEY (id);


--
-- Name: dfc_node dfc_node_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node
    ADD CONSTRAINT dfc_node_pkey PRIMARY KEY (id);


--
-- Name: dfc_node_process dfc_node_process_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_process
    ADD CONSTRAINT dfc_node_process_pkey PRIMARY KEY (node_id, pid);


--
-- Name: dfc_node_report_cursor dfc_node_report_cursor_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_report_cursor
    ADD CONSTRAINT dfc_node_report_cursor_pkey PRIMARY KEY (node_id, principal, boot_id);


--
-- Name: dfc_node_terminal_session dfc_node_terminal_session_node_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_terminal_session
    ADD CONSTRAINT dfc_node_terminal_session_node_id_id_key UNIQUE (node_id, id);


--
-- Name: dfc_node_terminal_session dfc_node_terminal_session_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_terminal_session
    ADD CONSTRAINT dfc_node_terminal_session_pkey PRIMARY KEY (id);


--
-- Name: dfc_node_upload dfc_node_upload_node_id_created_by_idempotency_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_upload
    ADD CONSTRAINT dfc_node_upload_node_id_created_by_idempotency_key_key UNIQUE (node_id, created_by, idempotency_key);


--
-- Name: dfc_node_upload dfc_node_upload_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_upload
    ADD CONSTRAINT dfc_node_upload_pkey PRIMARY KEY (id);


--
-- Name: dfc_offboarding dfc_offboarding_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_offboarding
    ADD CONSTRAINT dfc_offboarding_pkey PRIMARY KEY (id);


--
-- Name: dfc_operator dfc_operator_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator
    ADD CONSTRAINT dfc_operator_pkey PRIMARY KEY (op);


--
-- Name: dfc_operator_version dfc_operator_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator_version
    ADD CONSTRAINT dfc_operator_version_pkey PRIMARY KEY (op, version);


--
-- Name: dfc_ops_event dfc_ops_event_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ops_event
    ADD CONSTRAINT dfc_ops_event_pkey PRIMARY KEY (id);


--
-- Name: dfc_package dfc_package_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_package
    ADD CONSTRAINT dfc_package_pkey PRIMARY KEY (model_id, version);


--
-- Name: dfc_perm dfc_perm_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_perm
    ADD CONSTRAINT dfc_perm_pkey PRIMARY KEY (group_id, action_id, role_key);


--
-- Name: dfc_publication_approval dfc_publication_approval_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_approval
    ADD CONSTRAINT dfc_publication_approval_pkey PRIMARY KEY (id);


--
-- Name: dfc_publication_operation dfc_publication_operation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT dfc_publication_operation_pkey PRIMARY KEY (id);


--
-- Name: dfc_resource_draft dfc_resource_draft_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_draft
    ADD CONSTRAINT dfc_resource_draft_pkey PRIMARY KEY (resource_id);


--
-- Name: dfc_resource_draft_row dfc_resource_draft_row_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_draft_row
    ADD CONSTRAINT dfc_resource_draft_row_pkey PRIMARY KEY (resource_id, row_id);


--
-- Name: dfc_resource dfc_resource_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT dfc_resource_pkey PRIMARY KEY (id);


--
-- Name: dfc_resource_refresh dfc_resource_refresh_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_refresh
    ADD CONSTRAINT dfc_resource_refresh_pkey PRIMARY KEY (id);


--
-- Name: dfc_resource_update dfc_resource_update_execution_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update
    ADD CONSTRAINT dfc_resource_update_execution_id_id_key UNIQUE (execution_id, id);


--
-- Name: dfc_resource_update dfc_resource_update_execution_id_idempotency_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update
    ADD CONSTRAINT dfc_resource_update_execution_id_idempotency_key_key UNIQUE (execution_id, idempotency_key);


--
-- Name: dfc_resource_update dfc_resource_update_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update
    ADD CONSTRAINT dfc_resource_update_pkey PRIMARY KEY (id);


--
-- Name: dfc_resource_update_step dfc_resource_update_step_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT dfc_resource_update_step_pkey PRIMARY KEY (update_id, step_id);


--
-- Name: dfc_resource_version_pin dfc_resource_version_pin_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version_pin
    ADD CONSTRAINT dfc_resource_version_pin_pkey PRIMARY KEY (resource_id, version_id, pin_kind, holder_id);


--
-- Name: dfc_resource_version dfc_resource_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version
    ADD CONSTRAINT dfc_resource_version_pkey PRIMARY KEY (id);


--
-- Name: dfc_resource_version dfc_resource_version_resource_id_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version
    ADD CONSTRAINT dfc_resource_version_resource_id_id_key UNIQUE (resource_id, id);


--
-- Name: dfc_resource_version dfc_resource_version_resource_id_version_no_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version
    ADD CONSTRAINT dfc_resource_version_resource_id_version_no_key UNIQUE (resource_id, version_no);


--
-- Name: dfc_role_lease dfc_role_lease_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_role_lease
    ADD CONSTRAINT dfc_role_lease_pkey PRIMARY KEY (role, scope);


--
-- Name: dfc_role dfc_role_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_role
    ADD CONSTRAINT dfc_role_pkey PRIMARY KEY (key);


--
-- Name: dfc_schedule dfc_schedule_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_schedule
    ADD CONSTRAINT dfc_schedule_pkey PRIMARY KEY (flow_id);


--
-- Name: dfc_schema_version dfc_schema_version_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_schema_version
    ADD CONSTRAINT dfc_schema_version_pkey PRIMARY KEY (version);


--
-- Name: dfc_session dfc_session_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_session
    ADD CONSTRAINT dfc_session_pkey PRIMARY KEY (token_hash);


--
-- Name: dfc_setting dfc_setting_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_setting
    ADD CONSTRAINT dfc_setting_pkey PRIMARY KEY (key);


--
-- Name: dfc_sink_delivery dfc_sink_delivery_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_sink_delivery
    ADD CONSTRAINT dfc_sink_delivery_pkey PRIMARY KEY (delivery_id);


--
-- Name: dfc_sink_effect dfc_sink_effect_idempotency_key_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_sink_effect
    ADD CONSTRAINT dfc_sink_effect_idempotency_key_key UNIQUE (idempotency_key);


--
-- Name: dfc_sink_effect dfc_sink_effect_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_sink_effect
    ADD CONSTRAINT dfc_sink_effect_pkey PRIMARY KEY (execution_id, step_id, partition_id, chunk_id);


--
-- Name: dfc_source_chunk dfc_source_chunk_chunk_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_chunk
    ADD CONSTRAINT dfc_source_chunk_chunk_id_key UNIQUE (chunk_id);


--
-- Name: dfc_source_chunk dfc_source_chunk_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_chunk
    ADD CONSTRAINT dfc_source_chunk_pkey PRIMARY KEY (plan_id, partition_id, kind, seq_id);


--
-- Name: dfc_source_chunk dfc_source_chunk_plan_id_partition_id_eof_sequence_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_chunk
    ADD CONSTRAINT dfc_source_chunk_plan_id_partition_id_eof_sequence_key UNIQUE (plan_id, partition_id, eof_sequence);


--
-- Name: dfc_source_chunk dfc_source_chunk_plan_id_partition_id_ordinal_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_chunk
    ADD CONSTRAINT dfc_source_chunk_plan_id_partition_id_ordinal_key UNIQUE (plan_id, partition_id, ordinal);


--
-- Name: dfc_source_partition dfc_source_partition_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_partition
    ADD CONSTRAINT dfc_source_partition_pkey PRIMARY KEY (plan_id, partition_id);


--
-- Name: dfc_source_plan dfc_source_plan_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_plan
    ADD CONSTRAINT dfc_source_plan_pkey PRIMARY KEY (execution_id, step_id);


--
-- Name: dfc_source_plan dfc_source_plan_plan_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_plan
    ADD CONSTRAINT dfc_source_plan_plan_id_key UNIQUE (plan_id);


--
-- Name: dfc_stage_node_reservation dfc_stage_node_reservation_execution_id_stage_id_node_id_pl_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_stage_node_reservation
    ADD CONSTRAINT dfc_stage_node_reservation_execution_id_stage_id_node_id_pl_key UNIQUE (execution_id, stage_id, node_id, placement_revision, generation);


--
-- Name: dfc_stage_node_reservation dfc_stage_node_reservation_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_stage_node_reservation
    ADD CONSTRAINT dfc_stage_node_reservation_pkey PRIMARY KEY (id);


--
-- Name: dfc_task_watermark dfc_task_watermark_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_task_watermark
    ADD CONSTRAINT dfc_task_watermark_pkey PRIMARY KEY (workspace_id, flow_id, step_id, scope_hash);


--
-- Name: dfc_transform_chunk dfc_transform_chunk_execution_id_step_id_partition_id_outpu_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_transform_chunk
    ADD CONSTRAINT dfc_transform_chunk_execution_id_step_id_partition_id_outpu_key UNIQUE (execution_id, step_id, partition_id, output_chunk_id);


--
-- Name: dfc_transform_chunk dfc_transform_chunk_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_transform_chunk
    ADD CONSTRAINT dfc_transform_chunk_pkey PRIMARY KEY (execution_id, step_id, partition_id, output_index, attempt, epoch);


--
-- Name: dfc_transform_input dfc_transform_input_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_transform_input
    ADD CONSTRAINT dfc_transform_input_pkey PRIMARY KEY (execution_id, step_id, input_identity);


--
-- Name: dfc_trigger_receipt dfc_trigger_receipt_execution_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_trigger_receipt
    ADD CONSTRAINT dfc_trigger_receipt_execution_id_key UNIQUE (execution_id);


--
-- Name: dfc_trigger_receipt dfc_trigger_receipt_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_trigger_receipt
    ADD CONSTRAINT dfc_trigger_receipt_pkey PRIMARY KEY (trigger_key);


--
-- Name: dfc_user dfc_user_account_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_user
    ADD CONSTRAINT dfc_user_account_key UNIQUE (account);


--
-- Name: dfc_user dfc_user_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_user
    ADD CONSTRAINT dfc_user_pkey PRIMARY KEY (id);


--
-- Name: dfc_workspace_deletion_outbox dfc_workspace_deletion_outbox_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_deletion_outbox
    ADD CONSTRAINT dfc_workspace_deletion_outbox_pkey PRIMARY KEY (event_id);


--
-- Name: dfc_workspace_member dfc_workspace_member_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_member
    ADD CONSTRAINT dfc_workspace_member_pkey PRIMARY KEY (workspace_id, user_id);


--
-- Name: dfc_workspace dfc_workspace_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace
    ADD CONSTRAINT dfc_workspace_pkey PRIMARY KEY (id);


--
-- Name: dfc_workspace_reference dfc_workspace_reference_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_reference
    ADD CONSTRAINT dfc_workspace_reference_pkey PRIMARY KEY (id);


--
-- Name: dfc_workspace_tombstone dfc_workspace_tombstone_deletion_operation_id_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_tombstone
    ADD CONSTRAINT dfc_workspace_tombstone_deletion_operation_id_key UNIQUE (deletion_operation_id);


--
-- Name: dfc_workspace_tombstone dfc_workspace_tombstone_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_tombstone
    ADD CONSTRAINT dfc_workspace_tombstone_pkey PRIMARY KEY (workspace_id);


--
-- Name: dfc_workspace_tombstone dfc_workspace_tombstone_workspace_id_requested_by_idempoten_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_tombstone
    ADD CONSTRAINT dfc_workspace_tombstone_workspace_id_requested_by_idempoten_key UNIQUE (workspace_id, requested_by, idempotency_key);


--
-- Name: dfc_task_event pk_task_event; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_task_event
    ADD CONSTRAINT pk_task_event PRIMARY KEY (node_id, event_id);


--
-- Name: task_state task_state_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.task_state
    ADD CONSTRAINT task_state_pkey PRIMARY KEY (execution_id, step_id);


--
-- Name: dfc_asset_folder uq_asset_folder_sibling_name; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_folder
    ADD CONSTRAINT uq_asset_folder_sibling_name UNIQUE (workspace_id, parent_id, name);


--
-- Name: dfc_asset_folder uq_asset_folder_workspace_id; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_folder
    ADD CONSTRAINT uq_asset_folder_workspace_id UNIQUE (workspace_id, id);


--
-- Name: dfc_publication_approval uq_publication_approval_revision; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_approval
    ADD CONSTRAINT uq_publication_approval_revision UNIQUE (operation_id, reviewed_state_revision);


--
-- Name: dfc_asset_snapshot uq_snapshot_workspace_id; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_snapshot
    ADD CONSTRAINT uq_snapshot_workspace_id UNIQUE (workspace_id, snapshot_id);


--
-- Name: dfc_workspace_reference_target; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX dfc_workspace_reference_target ON public.dfc_workspace_reference USING btree (target_workspace_id, state);


--
-- Name: idx_alert_condition_ts; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_alert_condition_ts ON public.dfc_alert USING btree (condition_state, ts DESC NULLS LAST);


--
-- Name: idx_alert_scope_status; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_alert_scope_status ON public.dfc_alert USING btree (workspace_id, scope, status, ts DESC, id);


--
-- Name: idx_alert_status_ts; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_alert_status_ts ON public.dfc_alert USING btree (status, ts DESC);


--
-- Name: idx_asset_transfer_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_asset_transfer_pending ON public.dfc_asset_transfer USING btree (state, expires_at);


--
-- Name: idx_asset_transfer_workspaces; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_asset_transfer_workspaces ON public.dfc_asset_transfer USING btree (workspace_id_from, workspace_id_to, created_at DESC);


--
-- Name: idx_audit_account; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_account ON public.dfc_audit USING btree (account, ts DESC);


--
-- Name: idx_audit_action; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_action ON public.dfc_audit USING btree (action, ts DESC);


--
-- Name: idx_audit_ts; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_audit_ts ON public.dfc_audit USING btree (ts DESC);


--
-- Name: idx_backup_catalog_generation_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_catalog_generation_state ON public.dfc_backup_catalog_generation USING btree (state, created_at DESC);


--
-- Name: idx_backup_catalog_ref_holder; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_catalog_ref_holder ON public.dfc_backup_catalog_ref USING btree (holder_kind, holder_id);


--
-- Name: idx_backup_drill_planned; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_drill_planned ON public.dfc_backup_drill USING btree (planned_at DESC, id DESC);


--
-- Name: idx_backup_drill_run; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_drill_run ON public.dfc_backup_drill USING btree (run_id, finished_at DESC);


--
-- Name: idx_backup_run_started; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_run_started ON public.dfc_backup_run USING btree (started_at DESC, id DESC);


--
-- Name: idx_backup_run_success; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_backup_run_success ON public.dfc_backup_run USING btree (finished_at DESC) WHERE (state = 'succeeded'::text);


--
-- Name: idx_datasource_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_datasource_name ON public.dfc_datasource USING btree (name);


--
-- Name: idx_delivery_execution; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_delivery_execution ON public.dfc_sink_delivery USING btree (execution_id, step_id, attempt);


--
-- Name: idx_ds_table_name; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ds_table_name ON public.dfc_ds_table USING btree (table_name);


--
-- Name: idx_exec_log_exec; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_exec_log_exec ON public.dfc_exec_log USING btree (execution_id, ts DESC);


--
-- Name: idx_exec_log_scope_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_exec_log_scope_time ON public.dfc_exec_log USING btree (workspace_id, execution_id, ts DESC, id DESC);


--
-- Name: idx_exec_log_step; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_exec_log_step ON public.dfc_exec_log USING btree (execution_id, step_id, level, ts DESC);


--
-- Name: idx_execution_flow; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_execution_flow ON public.dfc_execution USING btree (flow_id, started_at DESC);


--
-- Name: idx_execution_run_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_execution_run_id ON public.dfc_execution USING btree (run_id);


--
-- Name: idx_execution_status_started; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_execution_status_started ON public.dfc_execution USING btree (status, started_at DESC);


--
-- Name: idx_execution_watch; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_execution_watch ON public.dfc_execution USING btree (status, id);


--
-- Name: idx_execution_workspace_started; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_execution_workspace_started ON public.dfc_execution USING btree (workspace_id, started_at DESC);


--
-- Name: idx_file_input_ds_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_file_input_ds_created ON public.dfc_file_input USING btree (ds_id, created_at DESC, id DESC);


--
-- Name: idx_flow_owner; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_flow_owner ON public.dfc_flow USING btree (owner);


--
-- Name: idx_flow_step_read_ds; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_flow_step_read_ds ON public.dfc_flow_step USING btree ((((read_json)::jsonb ->> 'ds_id'::text)));


--
-- Name: idx_flow_step_write_ds; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_flow_step_write_ds ON public.dfc_flow_step USING btree ((((write_json)::jsonb ->> 'ds_id'::text)));


--
-- Name: idx_idempotency_expire; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_idempotency_expire ON public.dfc_idempotency USING btree (expires_at);


--
-- Name: idx_lineage_field; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_lineage_field ON public.dfc_lineage_field USING btree (out_field);


--
-- Name: idx_lineage_release; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_lineage_release ON public.dfc_lineage_field USING btree (release_id, step_id);


--
-- Name: idx_login_attempt_acct; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_login_attempt_acct ON public.dfc_login_attempt USING btree (account, ts);


--
-- Name: idx_login_attempt_ip; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_login_attempt_ip ON public.dfc_login_attempt USING btree (ip, ts);


--
-- Name: idx_model_owner; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_model_owner ON public.dfc_model USING btree (owner);


--
-- Name: idx_node_alive; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_alive ON public.dfc_node USING btree (status, id) WHERE (deleted_at IS NULL);


--
-- Name: idx_node_command_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_command_active ON public.dfc_node_command USING btree (node_id) WHERE (state = ANY (ARRAY['accepted'::text, 'running'::text, 'unknown'::text]));


--
-- Name: idx_node_command_node_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_command_node_created ON public.dfc_node_command USING btree (node_id, created_at DESC, command_id DESC);


--
-- Name: idx_node_heartbeat; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_heartbeat ON public.dfc_node USING btree (heartbeat_at);


--
-- Name: idx_node_operation_event_seq; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_operation_event_seq ON public.dfc_node_operation_event USING btree (operation_id, received_at, id);


--
-- Name: idx_node_operation_node_created; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_node_operation_node_created ON public.dfc_node_operation USING btree (node_id, created_at DESC, id DESC);


--
-- Name: idx_offboarding_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_offboarding_user ON public.dfc_offboarding USING btree (user_id, created_at DESC);


--
-- Name: idx_ops_event_scope_time; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ops_event_scope_time ON public.dfc_ops_event USING btree (scope, workspace_id, ts DESC, id DESC);


--
-- Name: idx_ops_event_trace; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_ops_event_trace ON public.dfc_ops_event USING btree (trace_id, ts, id);


--
-- Name: idx_package_model; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_package_model ON public.dfc_package USING btree (model_id, built_at DESC);


--
-- Name: idx_publication_reconcile; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_publication_reconcile ON public.dfc_publication_operation USING btree (phase, updated_at);


--
-- Name: idx_resource_draft_row_page; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resource_draft_row_page ON public.dfc_resource_draft_row USING btree (resource_id, row_id);


--
-- Name: idx_resource_update_execution; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_resource_update_execution ON public.dfc_resource_update USING btree (execution_id, requested_at DESC, id DESC);


--
-- Name: idx_session_absolute_expire; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_session_absolute_expire ON public.dfc_session USING btree (absolute_expires_at);


--
-- Name: idx_session_expire; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_session_expire ON public.dfc_session USING btree (expires_at);


--
-- Name: idx_session_idle_expire; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_session_idle_expire ON public.dfc_session USING btree (idle_expires_at);


--
-- Name: idx_session_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_session_user ON public.dfc_session USING btree (user_id);


--
-- Name: idx_snapshot_asset; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_snapshot_asset ON public.dfc_asset_snapshot USING btree (workspace_id, asset_kind, asset_id, created_at DESC, snapshot_id);


--
-- Name: idx_step_lease; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_step_lease ON public.dfc_exec_step USING btree (status, lease_expire);


--
-- Name: idx_workspace_member_user; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX idx_workspace_member_user ON public.dfc_workspace_member USING btree (user_id, status);


--
-- Name: ix_delivery_recon_delivery; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_delivery_recon_delivery ON public.dfc_delivery_reconciliation USING btree (delivery_id, created_at DESC, reconciliation_id);


--
-- Name: ix_node_terminal_pending; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_node_terminal_pending ON public.dfc_node_terminal_session USING btree (state, expires_at);


--
-- Name: ix_node_terminal_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_node_terminal_recent ON public.dfc_node_terminal_session USING btree (node_id, created_at DESC, id);


--
-- Name: ix_node_upload_recent; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_node_upload_recent ON public.dfc_node_upload USING btree (node_id, created_at DESC, id);


--
-- Name: ix_task_event_task_received; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_task_event_task_received ON public.dfc_task_event USING btree (task_id, received_at);


--
-- Name: ix_workspace_deletion_outbox_state; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_workspace_deletion_outbox_state ON public.dfc_workspace_deletion_outbox USING btree (state, updated_at);


--
-- Name: INDEX ix_workspace_deletion_outbox_state; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.ix_workspace_deletion_outbox_state IS 'dispatcher 按状态与更新时间取待派发工单。';


--
-- Name: uk_source_one_eof; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uk_source_one_eof ON public.dfc_source_chunk USING btree (plan_id, partition_id) WHERE (kind = 'EOF'::text);


--
-- Name: uk_user_one_auditor; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uk_user_one_auditor ON public.dfc_user USING btree (role) WHERE (role = 'auditor'::text);


--
-- Name: uk_user_one_super; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uk_user_one_super ON public.dfc_user USING btree (role) WHERE (role = 'super'::text);


--
-- Name: uq_alert_source_active; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_alert_source_active ON public.dfc_alert USING btree (execution_id, resource_id, type) WHERE ((resource_kind = 'flow_source'::text) AND (type = 'source.no_data'::text) AND ((condition_state)::text = 'active'::text));


--
-- Name: INDEX uq_alert_source_active; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.uq_alert_source_active IS 'source.no_data 的唯一 active 约束：每 execution + 逻辑 source + type 至多一条未恢复告警。';


--
-- Name: uq_asset_folder_root_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_asset_folder_root_name ON public.dfc_asset_folder USING btree (workspace_id, name) WHERE (parent_id IS NULL);


--
-- Name: uq_backup_run_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_backup_run_key ON public.dfc_backup_run USING btree (run_key) WHERE (run_key IS NOT NULL);


--
-- Name: uq_dictionary_configured_key; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_dictionary_configured_key ON public.dfc_resource_draft_row USING btree (resource_id, unique_key_hash) WHERE (unique_key_hash IS NOT NULL);


--
-- Name: uq_execution_open_resource_update; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_execution_open_resource_update ON public.dfc_resource_update USING btree (execution_id) WHERE (state = ANY (ARRAY['accepted'::text, 'preparing'::text, 'ready'::text]));


--
-- Name: uq_flow_release_snapshot; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_flow_release_snapshot ON public.dfc_flow_release USING btree (snapshot_id) WHERE (snapshot_id IS NOT NULL);


--
-- Name: uq_model_version_snapshot; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_model_version_snapshot ON public.dfc_model_version USING btree (snapshot_id) WHERE (snapshot_id IS NOT NULL);


--
-- Name: uq_node_active_operation; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_active_operation ON public.dfc_node_operation USING btree (node_id) WHERE ((kind = ANY (ARRAY['install'::text, 'stop'::text, 'uninstall'::text])) AND (state = ANY (ARRAY['awaiting_report'::text, 'running'::text, 'unknown'::text])));


--
-- Name: uq_node_command_idempotency; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_command_idempotency ON public.dfc_node_command USING btree (node_id, created_by, idempotency_key) WHERE (idempotency_key IS NOT NULL);


--
-- Name: uq_node_current_boot; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_current_boot ON public.dfc_node_report_cursor USING btree (node_id, principal) WHERE (closed_at IS NULL);


--
-- Name: uq_node_ip; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_ip ON public.dfc_node USING btree (ip) WHERE (deleted_at IS NULL);


--
-- Name: uq_node_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_name ON public.dfc_node USING btree (name) WHERE (deleted_at IS NULL);


--
-- Name: uq_node_operation_event_seq; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_node_operation_event_seq ON public.dfc_node_operation_event USING btree (operation_id, event_seq);


--
-- Name: uq_resource_refresh_active; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_resource_refresh_active ON public.dfc_resource_refresh USING btree (resource_id) WHERE (state = ANY (ARRAY['pending'::text, 'running'::text]));


--
-- Name: uq_resource_refresh_schedule; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_resource_refresh_schedule ON public.dfc_resource_refresh USING btree (resource_id, source_revision, scheduled_at_utc);


--
-- Name: uq_resource_workspace_name; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_resource_workspace_name ON public.dfc_resource USING btree (workspace_id, name) WHERE (deleted_at IS NULL);


--
-- Name: uq_workspace_deletion_outbox_open; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_workspace_deletion_outbox_open ON public.dfc_workspace_deletion_outbox USING btree (workspace_id, operation_id) WHERE (state = ANY (ARRAY['pending'::text, 'leased'::text, 'appended'::text]));


--
-- Name: INDEX uq_workspace_deletion_outbox_open; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.uq_workspace_deletion_outbox_open IS '同一删除操作同时只允许一条未确认事件，防止并发 DELETE 各建一条意图、各自 append 出两条同源链记录。';


--
-- Name: uq_workspace_name_live; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_workspace_name_live ON public.dfc_workspace USING btree (name) WHERE (deleted_at IS NULL);


--
-- Name: uq_workspace_reference_active; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX uq_workspace_reference_active ON public.dfc_workspace_reference USING btree (target_workspace_id, source_workspace_id, source_asset_kind, source_asset_id, source_version_id) WHERE (state = 'active'::text);


--
-- Name: ux_datasource_workspace_name_live; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_datasource_workspace_name_live ON public.dfc_datasource USING btree (workspace_id, name) WHERE (deleted_at IS NULL);


--
-- Name: INDEX ux_datasource_workspace_name_live; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.ux_datasource_workspace_name_live IS '同一工作空间内未删除数据源不得重名；软删除行不参与';


--
-- Name: ux_delivery_recon_open; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_delivery_recon_open ON public.dfc_delivery_reconciliation USING btree (delivery_id) WHERE (state = ANY (ARRAY['proposed'::text, 'approved'::text]));


--
-- Name: ux_model_workspace_name_live; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX ux_model_workspace_name_live ON public.dfc_model USING btree (workspace_id, name) WHERE (deleted_at IS NULL);


--
-- Name: INDEX ux_model_workspace_name_live; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON INDEX public.ux_model_workspace_name_live IS '同一工作空间内未删除模型不得重名（契约 §9.11 model.name_taken）；软删除行不参与';


--
-- Name: dfc_alert dfc_alert_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert
    ADD CONSTRAINT dfc_alert_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_alert dfc_alert_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert
    ADD CONSTRAINT dfc_alert_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id);


--
-- Name: dfc_alert_legacy_quarantine dfc_alert_legacy_quarantine_resolved_alert_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert_legacy_quarantine
    ADD CONSTRAINT dfc_alert_legacy_quarantine_resolved_alert_id_fkey FOREIGN KEY (resolved_alert_id) REFERENCES public.dfc_alert(id);


--
-- Name: dfc_alert dfc_alert_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_alert
    ADD CONSTRAINT dfc_alert_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_asset_folder dfc_asset_folder_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_folder
    ADD CONSTRAINT dfc_asset_folder_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_asset_snapshot dfc_asset_snapshot_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_snapshot
    ADD CONSTRAINT dfc_asset_snapshot_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_asset_snapshot dfc_asset_snapshot_restored_from_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_snapshot
    ADD CONSTRAINT dfc_asset_snapshot_restored_from_fkey FOREIGN KEY (restored_from) REFERENCES public.dfc_asset_snapshot(snapshot_id);


--
-- Name: dfc_asset_snapshot dfc_asset_snapshot_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_snapshot
    ADD CONSTRAINT dfc_asset_snapshot_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_asset_transfer dfc_asset_transfer_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_transfer
    ADD CONSTRAINT dfc_asset_transfer_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_asset_transfer dfc_asset_transfer_workspace_id_from_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_transfer
    ADD CONSTRAINT dfc_asset_transfer_workspace_id_from_fkey FOREIGN KEY (workspace_id_from) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_asset_transfer dfc_asset_transfer_workspace_id_to_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_transfer
    ADD CONSTRAINT dfc_asset_transfer_workspace_id_to_fkey FOREIGN KEY (workspace_id_to) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_backup_drill dfc_backup_drill_run_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_backup_drill
    ADD CONSTRAINT dfc_backup_drill_run_id_fkey FOREIGN KEY (run_id) REFERENCES public.dfc_backup_run(id);


--
-- Name: dfc_build_intent dfc_build_intent_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_build_intent
    ADD CONSTRAINT dfc_build_intent_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.dfc_model(id);


--
-- Name: dfc_build_node_receipt dfc_build_node_receipt_build_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_build_node_receipt
    ADD CONSTRAINT dfc_build_node_receipt_build_id_fkey FOREIGN KEY (build_id) REFERENCES public.dfc_build_intent(id);


--
-- Name: dfc_datasource dfc_datasource_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_datasource
    ADD CONSTRAINT dfc_datasource_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_delivery_reconciliation dfc_delivery_reconciliation_delivery_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_reconciliation
    ADD CONSTRAINT dfc_delivery_reconciliation_delivery_id_fkey FOREIGN KEY (delivery_id) REFERENCES public.dfc_sink_delivery(delivery_id);


--
-- Name: dfc_delivery_reconciliation_effect dfc_delivery_reconciliation_effect_reconciliation_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_reconciliation_effect
    ADD CONSTRAINT dfc_delivery_reconciliation_effect_reconciliation_id_fkey FOREIGN KEY (reconciliation_id) REFERENCES public.dfc_delivery_reconciliation(reconciliation_id) ON DELETE CASCADE;


--
-- Name: dfc_delivery_reconciliation dfc_delivery_reconciliation_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_delivery_reconciliation
    ADD CONSTRAINT dfc_delivery_reconciliation_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_ds_column dfc_ds_column_ds_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ds_column
    ADD CONSTRAINT dfc_ds_column_ds_id_fkey FOREIGN KEY (ds_id) REFERENCES public.dfc_datasource(id) ON DELETE CASCADE;


--
-- Name: dfc_ds_table dfc_ds_table_ds_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ds_table
    ADD CONSTRAINT dfc_ds_table_ds_id_fkey FOREIGN KEY (ds_id) REFERENCES public.dfc_datasource(id) ON DELETE CASCADE;


--
-- Name: dfc_exec_chunk dfc_exec_chunk_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_chunk
    ADD CONSTRAINT dfc_exec_chunk_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_exec_log dfc_exec_log_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_log
    ADD CONSTRAINT dfc_exec_log_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id);


--
-- Name: dfc_exec_log dfc_exec_log_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_log
    ADD CONSTRAINT dfc_exec_log_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_exec_step dfc_exec_step_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_step
    ADD CONSTRAINT dfc_exec_step_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_exec_step dfc_exec_step_reservation_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_exec_step
    ADD CONSTRAINT dfc_exec_step_reservation_id_fkey FOREIGN KEY (reservation_id) REFERENCES public.dfc_stage_node_reservation(id);


--
-- Name: dfc_execution_resource_scope dfc_execution_resource_scope_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_scope
    ADD CONSTRAINT dfc_execution_resource_scope_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_execution_resource_scope dfc_execution_resource_scope_execution_id_step_id_active_r_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_scope
    ADD CONSTRAINT dfc_execution_resource_scope_execution_id_step_id_active_r_fkey FOREIGN KEY (execution_id, step_id, active_resource_set_id) REFERENCES public.dfc_execution_resource_set(execution_id, step_id, id);


--
-- Name: dfc_execution_resource_scope dfc_execution_resource_scope_execution_id_step_id_initial__fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_scope
    ADD CONSTRAINT dfc_execution_resource_scope_execution_id_step_id_initial__fkey FOREIGN KEY (execution_id, step_id, initial_resource_set_id) REFERENCES public.dfc_execution_resource_set(execution_id, step_id, id);


--
-- Name: dfc_execution_resource_set dfc_execution_resource_set_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution_resource_set
    ADD CONSTRAINT dfc_execution_resource_set_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_execution dfc_execution_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_execution
    ADD CONSTRAINT dfc_execution_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_file_input_distribution dfc_file_input_distribution_input_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input_distribution
    ADD CONSTRAINT dfc_file_input_distribution_input_id_fkey FOREIGN KEY (input_id) REFERENCES public.dfc_file_input(id);


--
-- Name: dfc_file_input_distribution dfc_file_input_distribution_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input_distribution
    ADD CONSTRAINT dfc_file_input_distribution_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_file_input dfc_file_input_ds_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input
    ADD CONSTRAINT dfc_file_input_ds_id_fkey FOREIGN KEY (ds_id) REFERENCES public.dfc_datasource(id);


--
-- Name: dfc_file_input_pin dfc_file_input_pin_input_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input_pin
    ADD CONSTRAINT dfc_file_input_pin_input_id_fkey FOREIGN KEY (input_id) REFERENCES public.dfc_file_input(id);


--
-- Name: dfc_file_input dfc_file_input_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input
    ADD CONSTRAINT dfc_file_input_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_flow_edge dfc_flow_edge_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_edge
    ADD CONSTRAINT dfc_flow_edge_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id) ON DELETE CASCADE;


--
-- Name: dfc_flow_release dfc_flow_release_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_release
    ADD CONSTRAINT dfc_flow_release_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id) ON DELETE CASCADE;


--
-- Name: dfc_flow_release dfc_flow_release_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_release
    ADD CONSTRAINT dfc_flow_release_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.dfc_asset_snapshot(snapshot_id);


--
-- Name: dfc_flow_release dfc_flow_release_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_release
    ADD CONSTRAINT dfc_flow_release_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_flow_step dfc_flow_step_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_step
    ADD CONSTRAINT dfc_flow_step_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id) ON DELETE CASCADE;


--
-- Name: dfc_flow_step_input dfc_flow_step_input_flow_id_step_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_step_input
    ADD CONSTRAINT dfc_flow_step_input_flow_id_step_id_fkey FOREIGN KEY (flow_id, step_id) REFERENCES public.dfc_flow_step(flow_id, step_id) ON DELETE CASCADE;


--
-- Name: dfc_flow dfc_flow_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow
    ADD CONSTRAINT dfc_flow_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_idempotency dfc_idempotency_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_idempotency
    ADD CONSTRAINT dfc_idempotency_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.dfc_user(id);


--
-- Name: dfc_model_edge dfc_model_edge_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_edge
    ADD CONSTRAINT dfc_model_edge_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.dfc_model(id) ON DELETE CASCADE;


--
-- Name: dfc_model_node dfc_model_node_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_node
    ADD CONSTRAINT dfc_model_node_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.dfc_model(id) ON DELETE CASCADE;


--
-- Name: dfc_model_version dfc_model_version_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_version
    ADD CONSTRAINT dfc_model_version_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.dfc_model(id) ON DELETE CASCADE;


--
-- Name: dfc_model_version dfc_model_version_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_version
    ADD CONSTRAINT dfc_model_version_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.dfc_asset_snapshot(snapshot_id);


--
-- Name: dfc_model_version dfc_model_version_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model_version
    ADD CONSTRAINT dfc_model_version_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_model dfc_model_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model
    ADD CONSTRAINT dfc_model_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_node_capacity_assessment dfc_node_capacity_assessment_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_capacity_assessment
    ADD CONSTRAINT dfc_node_capacity_assessment_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_command dfc_node_command_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_command
    ADD CONSTRAINT dfc_node_command_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_command dfc_node_command_drain_operation_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_command
    ADD CONSTRAINT dfc_node_command_drain_operation_id_fkey FOREIGN KEY (drain_operation_id) REFERENCES public.dfc_node_operation(id);


--
-- Name: dfc_node_command dfc_node_command_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_command
    ADD CONSTRAINT dfc_node_command_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_identity_binding dfc_node_identity_binding_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity_binding
    ADD CONSTRAINT dfc_node_identity_binding_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_identity_binding dfc_node_identity_binding_node_id_principal_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity_binding
    ADD CONSTRAINT dfc_node_identity_binding_node_id_principal_fkey FOREIGN KEY (node_id, principal) REFERENCES public.dfc_node_identity(node_id, principal);


--
-- Name: dfc_node_identity dfc_node_identity_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_identity dfc_node_identity_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_identity dfc_node_identity_replaced_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_identity
    ADD CONSTRAINT dfc_node_identity_replaced_by_fkey FOREIGN KEY (replaced_by) REFERENCES public.dfc_node_identity(principal);


--
-- Name: dfc_node_installation dfc_node_installation_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_installation
    ADD CONSTRAINT dfc_node_installation_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_operation dfc_node_operation_confirmed_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_confirmed_by_fkey FOREIGN KEY (confirmed_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_operation dfc_node_operation_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_operation_event dfc_node_operation_event_operation_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation_event
    ADD CONSTRAINT dfc_node_operation_event_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES public.dfc_node_operation(id);


--
-- Name: dfc_node_operation_event dfc_node_operation_event_recorded_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation_event
    ADD CONSTRAINT dfc_node_operation_event_recorded_by_fkey FOREIGN KEY (recorded_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_operation_event dfc_node_operation_event_reported_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation_event
    ADD CONSTRAINT dfc_node_operation_event_reported_by_fkey FOREIGN KEY (reported_by) REFERENCES public.dfc_node_identity(principal);


--
-- Name: dfc_node_operation dfc_node_operation_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_operation dfc_node_operation_retry_of_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT dfc_node_operation_retry_of_fkey FOREIGN KEY (retry_of) REFERENCES public.dfc_node_operation(id);


--
-- Name: dfc_node_process dfc_node_process_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_process
    ADD CONSTRAINT dfc_node_process_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id) ON DELETE CASCADE;


--
-- Name: dfc_node_report_cursor dfc_node_report_cursor_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_report_cursor
    ADD CONSTRAINT dfc_node_report_cursor_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_report_cursor dfc_node_report_cursor_principal_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_report_cursor
    ADD CONSTRAINT dfc_node_report_cursor_principal_fkey FOREIGN KEY (principal) REFERENCES public.dfc_node_identity(principal);


--
-- Name: dfc_node_terminal_session dfc_node_terminal_session_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_terminal_session
    ADD CONSTRAINT dfc_node_terminal_session_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_terminal_session dfc_node_terminal_session_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_terminal_session
    ADD CONSTRAINT dfc_node_terminal_session_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_node_upload dfc_node_upload_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_upload
    ADD CONSTRAINT dfc_node_upload_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_upload dfc_node_upload_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_upload
    ADD CONSTRAINT dfc_node_upload_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_offboarding dfc_offboarding_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_offboarding
    ADD CONSTRAINT dfc_offboarding_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_offboarding dfc_offboarding_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_offboarding
    ADD CONSTRAINT dfc_offboarding_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.dfc_user(id);


--
-- Name: dfc_operator dfc_operator_owner_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator
    ADD CONSTRAINT dfc_operator_owner_fkey FOREIGN KEY (owner) REFERENCES public.dfc_user(id);


--
-- Name: dfc_operator_version dfc_operator_version_op_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator_version
    ADD CONSTRAINT dfc_operator_version_op_fkey FOREIGN KEY (op) REFERENCES public.dfc_operator(op) ON DELETE CASCADE;


--
-- Name: dfc_operator dfc_operator_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator
    ADD CONSTRAINT dfc_operator_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_ops_event dfc_ops_event_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ops_event
    ADD CONSTRAINT dfc_ops_event_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_ops_event dfc_ops_event_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ops_event
    ADD CONSTRAINT dfc_ops_event_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id);


--
-- Name: dfc_ops_event dfc_ops_event_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_ops_event
    ADD CONSTRAINT dfc_ops_event_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_package dfc_package_model_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_package
    ADD CONSTRAINT dfc_package_model_id_fkey FOREIGN KEY (model_id) REFERENCES public.dfc_model(id) ON DELETE CASCADE;


--
-- Name: dfc_perm dfc_perm_role_key_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_perm
    ADD CONSTRAINT dfc_perm_role_key_fkey FOREIGN KEY (role_key) REFERENCES public.dfc_role(key) ON DELETE CASCADE;


--
-- Name: dfc_publication_approval dfc_publication_approval_operation_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_approval
    ADD CONSTRAINT dfc_publication_approval_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES public.dfc_publication_operation(id);


--
-- Name: dfc_publication_approval dfc_publication_approval_reviewed_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_approval
    ADD CONSTRAINT dfc_publication_approval_reviewed_by_fkey FOREIGN KEY (reviewed_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_publication_operation dfc_publication_operation_requested_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT dfc_publication_operation_requested_by_fkey FOREIGN KEY (requested_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_publication_operation dfc_publication_operation_snapshot_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT dfc_publication_operation_snapshot_id_fkey FOREIGN KEY (snapshot_id) REFERENCES public.dfc_asset_snapshot(snapshot_id);


--
-- Name: dfc_publication_operation dfc_publication_operation_test_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT dfc_publication_operation_test_execution_id_fkey FOREIGN KEY (test_execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_publication_operation dfc_publication_operation_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT dfc_publication_operation_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_resource dfc_resource_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT dfc_resource_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_resource_draft dfc_resource_draft_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_draft
    ADD CONSTRAINT dfc_resource_draft_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.dfc_resource(id) ON DELETE CASCADE;


--
-- Name: dfc_resource_draft_row dfc_resource_draft_row_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_draft_row
    ADD CONSTRAINT dfc_resource_draft_row_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.dfc_resource_draft(resource_id) ON DELETE CASCADE;


--
-- Name: dfc_resource_draft dfc_resource_draft_updated_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_draft
    ADD CONSTRAINT dfc_resource_draft_updated_by_fkey FOREIGN KEY (updated_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_resource_refresh dfc_resource_refresh_requested_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_refresh
    ADD CONSTRAINT dfc_resource_refresh_requested_by_fkey FOREIGN KEY (requested_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_resource_refresh dfc_resource_refresh_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_refresh
    ADD CONSTRAINT dfc_resource_refresh_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.dfc_resource(id);


--
-- Name: dfc_resource_refresh dfc_resource_refresh_resource_id_result_version_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_refresh
    ADD CONSTRAINT dfc_resource_refresh_resource_id_result_version_id_fkey FOREIGN KEY (resource_id, result_version_id) REFERENCES public.dfc_resource_version(resource_id, id);


--
-- Name: dfc_resource dfc_resource_source_ds_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT dfc_resource_source_ds_id_fkey FOREIGN KEY (source_ds_id) REFERENCES public.dfc_datasource(id);


--
-- Name: dfc_resource_update dfc_resource_update_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update
    ADD CONSTRAINT dfc_resource_update_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_resource_update dfc_resource_update_requested_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update
    ADD CONSTRAINT dfc_resource_update_requested_by_fkey FOREIGN KEY (requested_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_resource_update_step dfc_resource_update_step_execution_id_step_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT dfc_resource_update_step_execution_id_step_id_fkey FOREIGN KEY (execution_id, step_id) REFERENCES public.dfc_execution_resource_scope(execution_id, step_id);


--
-- Name: dfc_resource_update_step dfc_resource_update_step_execution_id_step_id_previous_res_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT dfc_resource_update_step_execution_id_step_id_previous_res_fkey FOREIGN KEY (execution_id, step_id, previous_resource_set_id) REFERENCES public.dfc_execution_resource_set(execution_id, step_id, id);


--
-- Name: dfc_resource_update_step dfc_resource_update_step_execution_id_step_id_target_resou_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT dfc_resource_update_step_execution_id_step_id_target_resou_fkey FOREIGN KEY (execution_id, step_id, target_resource_set_id) REFERENCES public.dfc_execution_resource_set(execution_id, step_id, id);


--
-- Name: dfc_resource_update_step dfc_resource_update_step_execution_id_update_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT dfc_resource_update_step_execution_id_update_id_fkey FOREIGN KEY (execution_id, update_id) REFERENCES public.dfc_resource_update(execution_id, id);


--
-- Name: dfc_resource_version dfc_resource_version_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version
    ADD CONSTRAINT dfc_resource_version_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_resource_version_pin dfc_resource_version_pin_resource_id_version_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version_pin
    ADD CONSTRAINT dfc_resource_version_pin_resource_id_version_id_fkey FOREIGN KEY (resource_id, version_id) REFERENCES public.dfc_resource_version(resource_id, id);


--
-- Name: dfc_resource_version dfc_resource_version_resource_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_version
    ADD CONSTRAINT dfc_resource_version_resource_id_fkey FOREIGN KEY (resource_id) REFERENCES public.dfc_resource(id) ON DELETE CASCADE;


--
-- Name: dfc_resource dfc_resource_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT dfc_resource_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_schedule dfc_schedule_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_schedule
    ADD CONSTRAINT dfc_schedule_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id) ON DELETE CASCADE;


--
-- Name: dfc_session dfc_session_account_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_session
    ADD CONSTRAINT dfc_session_account_fkey FOREIGN KEY (account) REFERENCES public.dfc_user(account) ON DELETE CASCADE;


--
-- Name: dfc_sink_delivery dfc_sink_delivery_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_sink_delivery
    ADD CONSTRAINT dfc_sink_delivery_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_sink_delivery dfc_sink_delivery_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_sink_delivery
    ADD CONSTRAINT dfc_sink_delivery_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_source_chunk dfc_source_chunk_plan_id_partition_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_chunk
    ADD CONSTRAINT dfc_source_chunk_plan_id_partition_id_fkey FOREIGN KEY (plan_id, partition_id) REFERENCES public.dfc_source_partition(plan_id, partition_id);


--
-- Name: dfc_source_partition dfc_source_partition_plan_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_partition
    ADD CONSTRAINT dfc_source_partition_plan_id_fkey FOREIGN KEY (plan_id) REFERENCES public.dfc_source_plan(plan_id);


--
-- Name: dfc_source_plan dfc_source_plan_execution_id_step_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_source_plan
    ADD CONSTRAINT dfc_source_plan_execution_id_step_id_fkey FOREIGN KEY (execution_id, step_id) REFERENCES public.dfc_exec_step(execution_id, step_id);


--
-- Name: dfc_stage_node_reservation dfc_stage_node_reservation_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_stage_node_reservation
    ADD CONSTRAINT dfc_stage_node_reservation_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_stage_node_reservation dfc_stage_node_reservation_node_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_stage_node_reservation
    ADD CONSTRAINT dfc_stage_node_reservation_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.dfc_node(id);


--
-- Name: dfc_task_watermark dfc_task_watermark_flow_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_task_watermark
    ADD CONSTRAINT dfc_task_watermark_flow_id_fkey FOREIGN KEY (flow_id) REFERENCES public.dfc_flow(id);


--
-- Name: dfc_task_watermark dfc_task_watermark_last_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_task_watermark
    ADD CONSTRAINT dfc_task_watermark_last_execution_id_fkey FOREIGN KEY (last_execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_task_watermark dfc_task_watermark_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_task_watermark
    ADD CONSTRAINT dfc_task_watermark_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_trigger_receipt dfc_trigger_receipt_execution_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_trigger_receipt
    ADD CONSTRAINT dfc_trigger_receipt_execution_id_fkey FOREIGN KEY (execution_id) REFERENCES public.dfc_execution(id);


--
-- Name: dfc_user dfc_user_created_by_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_user
    ADD CONSTRAINT dfc_user_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.dfc_user(id) ON DELETE SET NULL;


--
-- Name: dfc_user dfc_user_role_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_user
    ADD CONSTRAINT dfc_user_role_fkey FOREIGN KEY (role) REFERENCES public.dfc_role(key);


--
-- Name: dfc_workspace_member dfc_workspace_member_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_member
    ADD CONSTRAINT dfc_workspace_member_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.dfc_user(id);


--
-- Name: dfc_workspace_member dfc_workspace_member_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_member
    ADD CONSTRAINT dfc_workspace_member_workspace_id_fkey FOREIGN KEY (workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_workspace_reference dfc_workspace_reference_source_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_reference
    ADD CONSTRAINT dfc_workspace_reference_source_workspace_id_fkey FOREIGN KEY (source_workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_workspace_reference dfc_workspace_reference_target_workspace_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_workspace_reference
    ADD CONSTRAINT dfc_workspace_reference_target_workspace_id_fkey FOREIGN KEY (target_workspace_id) REFERENCES public.dfc_workspace(id);


--
-- Name: dfc_asset_folder fk_asset_folder_parent; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_asset_folder
    ADD CONSTRAINT fk_asset_folder_parent FOREIGN KEY (workspace_id, parent_id) REFERENCES public.dfc_asset_folder(workspace_id, id) DEFERRABLE INITIALLY DEFERRED;


--
-- Name: dfc_datasource fk_datasource_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_datasource
    ADD CONSTRAINT fk_datasource_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_file_input fk_file_input_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_file_input
    ADD CONSTRAINT fk_file_input_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_flow_release fk_flow_release_publication; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow_release
    ADD CONSTRAINT fk_flow_release_publication FOREIGN KEY (publication_operation_id) REFERENCES public.dfc_publication_operation(id);


--
-- Name: dfc_flow fk_flow_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_flow
    ADD CONSTRAINT fk_flow_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_model fk_model_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_model
    ADD CONSTRAINT fk_model_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_node fk_node_active_drain; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node
    ADD CONSTRAINT fk_node_active_drain FOREIGN KEY (id, active_drain_operation_id) REFERENCES public.dfc_node_operation(node_id, id);


--
-- Name: dfc_node fk_node_delete_operation; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node
    ADD CONSTRAINT fk_node_delete_operation FOREIGN KEY (id, delete_operation_id) REFERENCES public.dfc_node_operation(node_id, id);


--
-- Name: dfc_node fk_node_legacy_retired_by; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node
    ADD CONSTRAINT fk_node_legacy_retired_by FOREIGN KEY (legacy_retired_by) REFERENCES public.dfc_user(id);


--
-- Name: dfc_node_operation fk_node_operation_drain; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_node_operation
    ADD CONSTRAINT fk_node_operation_drain FOREIGN KEY (node_id, drain_operation_id) REFERENCES public.dfc_node_operation(node_id, id);


--
-- Name: dfc_operator fk_operator_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_operator
    ADD CONSTRAINT fk_operator_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_publication_operation fk_publication_approval; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_publication_operation
    ADD CONSTRAINT fk_publication_approval FOREIGN KEY (approval_id) REFERENCES public.dfc_publication_approval(id);


--
-- Name: dfc_resource fk_resource_current; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT fk_resource_current FOREIGN KEY (id, current_version_id) REFERENCES public.dfc_resource_version(resource_id, id);


--
-- Name: dfc_resource fk_resource_workspace_folder; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource
    ADD CONSTRAINT fk_resource_workspace_folder FOREIGN KEY (workspace_id, folder_id) REFERENCES public.dfc_asset_folder(workspace_id, id);


--
-- Name: dfc_session fk_session_user; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_session
    ADD CONSTRAINT fk_session_user FOREIGN KEY (user_id) REFERENCES public.dfc_user(id) ON DELETE CASCADE;


--
-- Name: dfc_transform_input fk_transform_resource_set; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_transform_input
    ADD CONSTRAINT fk_transform_resource_set FOREIGN KEY (execution_id, step_id, resource_set_id) REFERENCES public.dfc_execution_resource_set(execution_id, step_id, id);


--
-- Name: dfc_resource_update_step fk_update_step_first_input; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.dfc_resource_update_step
    ADD CONSTRAINT fk_update_step_first_input FOREIGN KEY (execution_id, step_id, first_input_identity) REFERENCES public.dfc_transform_input(execution_id, step_id, input_identity);


--
-- Name: CONSTRAINT fk_update_step_first_input ON dfc_resource_update_step; Type: COMMENT; Schema: public; Owner: -
--

COMMENT ON CONSTRAINT fk_update_step_first_input ON public.dfc_resource_update_step IS '首采用：first_input_identity 必须是本步骤真实存在的输入行（设计 :4291）';


--
-- PostgreSQL database dump complete
--


