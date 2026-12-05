BEGIN;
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
    ELSE
        -- node_component：target 由调用方给出，但只接受登记形状；role 恒 NULL。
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
       AND a.rule_version = p_rule_version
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
COMMIT;
