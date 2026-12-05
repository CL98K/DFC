<template>
  <el-drawer
    :model-value="modelValue"
    size="min(660px, 96vw)"
    title="告警详情"
    :with-header="true"
    @update:model-value="emit('update:modelValue', $event)"
  >
    <div v-if="loading && !alert" class="drawer-loading">
      <el-skeleton :rows="6" animated />
    </div>
    <div v-else-if="!alert" class="drawer-empty">
      <el-empty description="没有可展示的告警" :image-size="72" />
    </div>
    <div v-else class="detail">
      <header class="detail-head">
        <div class="detail-title-row">
          <AlertBadge kind="severity" :value="alert.severity" />
          <AlertBadge kind="status" :value="alert.status" />
          <AlertBadge kind="condition" :value="alert.condition_state" />
        </div>
        <h2 class="detail-title">{{ alert.title || '（无标题）' }}</h2>
        <p class="detail-meta">
          <span class="mono">{{ alert.type || '—' }}</span>
          <span v-if="alert.component">· {{ alert.component }}</span>
          <span v-if="alert.role">· {{ alert.role }}</span>
          <span>· {{ scopeText }}</span>
        </p>
        <p v-if="alert.safe_message" class="detail-message">{{ alert.safe_message }}</p>
      </header>

      <section class="block">
        <h3 class="block-title">状态与时间</h3>
        <dl class="kv">
          <div class="kv-row"><dt>status</dt><dd><AlertBadge kind="status" :value="alert.status" /><span class="kv-hint">人的动作</span></dd></div>
          <div class="kv-row"><dt>condition_state</dt><dd><AlertBadge kind="condition" :value="alert.condition_state" /><span class="kv-hint">事实是否持续</span></dd></div>
          <div class="kv-row"><dt>首次发生</dt><dd class="dfc-num">{{ fullTime(alert.occurred_at) }}</dd></div>
          <div class="kv-row"><dt>最后观测</dt><dd class="dfc-num">{{ fullTime(alert.last_seen_at) }}</dd></div>
          <div class="kv-row">
            <dt>恢复</dt>
            <dd v-if="alert.condition_state === 'resolved'">
              <span class="dfc-num">{{ fullTime(alert.resolved_at) }}</span>
              <span class="kv-hint">{{ reasonText }}</span>
            </dd>
            <dd v-else class="kv-hint">条件未恢复，尚无 resolved_at</dd>
          </div>
          <div class="kv-row"><dt>证据版本</dt><dd class="dfc-num">{{ alert.evidence_revision ?? '—' }}</dd></div>
          <div class="kv-row"><dt>revision</dt><dd class="dfc-num">{{ alert.revision ?? '—' }}</dd></div>
          <div class="kv-row">
            <dt>确认</dt>
            <dd v-if="alert.ack?.at">
              <span>{{ alert.ack.by || '—' }}</span>
              <span class="kv-hint dfc-num">{{ fullTime(alert.ack.at) }}</span>
            </dd>
            <dd v-else class="kv-hint">尚未确认</dd>
          </div>
        </dl>
        <p class="block-note">
          关闭由产生方在条件恢复时自动收口（resolved_at + 恢复原因）；页面不提供手工关闭，确认只记录知悉。
        </p>
      </section>

      <section v-if="facts.length" class="block">
        <h3 class="block-title">证据</h3>
        <dl class="kv">
          <div v-for="item in facts" :key="item.key" class="kv-row">
            <dt>{{ item.label }}</dt>
            <dd class="mono">{{ item.value }}</dd>
          </div>
        </dl>
      </section>

      <section v-if="targetFacts.length" class="block">
        <h3 class="block-title">目标</h3>
        <dl class="kv">
          <div v-for="item in targetFacts" :key="item.key" class="kv-row">
            <dt>{{ item.label }}</dt>
            <dd class="mono">{{ item.value }}</dd>
          </div>
        </dl>
      </section>

      <section class="block">
        <h3 class="block-title">关联</h3>
        <ul class="links">
          <li v-for="link in links" :key="link.to">
            <router-link :to="link.to">{{ link.text }}</router-link>
            <span class="mono">{{ link.id }}</span>
          </li>
          <li v-if="!links.length" class="muted">没有可跳转的执行 / 节点 / 工作空间</li>
        </ul>
        <p v-if="alert.trace_id" class="trace">
          排查编号 <span class="mono">{{ alert.trace_id }}</span>
        </p>
      </section>

      <footer class="detail-foot">
        <div class="ack-state">
          <span v-if="!canAck" class="ack-reason">{{ ackReason || '当前账号无确认权限' }}</span>
          <span v-else-if="alert.status !== 'open'" class="ack-reason">
            该告警已确认{{ alert.ack?.by ? `（${alert.ack.by}）` : '' }}，重复确认不会改写首次时间
          </span>
        </div>
        <el-button
          type="primary"
          :loading="busy"
          :disabled="!canAck || alert.status !== 'open'"
          @click="emit('ack', alert)"
        >
          确认告警
        </el-button>
      </footer>
    </div>
  </el-drawer>
</template>

<script setup>
import { computed } from 'vue'
import { fullTime } from '@/utils/format'
import AlertBadge from '@/components/AlertBadge.vue'

const props = defineProps({
  modelValue: { type: Boolean, default: false },
  alert: { type: Object, default: null },
  loading: { type: Boolean, default: false },
  canAck: { type: Boolean, default: false },
  ackReason: { type: String, default: '' },
  busy: { type: Boolean, default: false },
})
const emit = defineEmits(['update:modelValue', 'ack'])

const REASON = {
  data_resumed: '数据恢复',
  monitoring_ended: '监测结束',
  heartbeat_recovered: '心跳恢复',
  condition_recovered: '条件恢复',
}
const OBSERVED = {
  healthy: '正常',
  abnormal_exit: '异常退出',
  unavailable: '不可用',
  not_ready: '未就绪',
  start_failed: '启动失败',
  identity_invalid: '身份失效',
  chain_invalid: '链不一致',
  budget_exceeded: '预算超限',
  sampling_failed: '采样失败',
  unknown: '观测未知',
  lost: '失联',
  online: '在线',
}
const CONDITION = {
  fault: '故障',
  observation_unknown: '观测未知',
}
const EVIDENCE_LABEL = {
  evidence_revision: '证据版本',
  target_kind: '目标类型',
  target_id: '目标 ID',
  rule_id: '规则',
  rule_version: '规则版本',
  condition: '条件',
  observed_state: '观测状态',
  monitoring_revision: '监测版本',
  occurrence_count: '去重次数',
}

const reasonText = computed(() => REASON[props.alert?.resolution_reason] || props.alert?.resolution_reason || '未给出原因')
const scopeText = computed(() => {
  const a = props.alert
  if (!a) return '—'
  if (a.scope === 'platform') return '平台'
  if (a.scope === 'workspace') return a.workspace_id ? `工作空间 ${a.workspace_id}` : '工作空间'
  return a.scope || '—'
})

function translate(key, value) {
  if (value === null || value === undefined || value === '') return '—'
  if (key === 'condition') return CONDITION[value] || value
  if (key === 'observed_state' || key === 'state') return OBSERVED[value] || value
  return String(value)
}

const facts = computed(() => {
  const evidence = props.alert?.evidence || {}
  return Object.entries(evidence).map(([key, value]) => ({
    key,
    label: EVIDENCE_LABEL[key] || key,
    value: translate(key, value),
  }))
})

const targetFacts = computed(() => {
  const a = props.alert
  if (!a) return []
  const rows = []
  if (a.resource_type) rows.push({ key: 'rt', label: '目标类型', value: translate('x', a.resource_type) })
  if (a.resource_id) rows.push({ key: 'rid', label: '目标 ID', value: a.resource_id })
  const p = a.platform_health
  if (p) {
    rows.push({ key: 'phk', label: 'target_kind', value: translate('x', p.target_kind) })
    rows.push({ key: 'ph', label: '条件', value: translate('condition', p.condition) })
    rows.push({ key: 'pho', label: '观测', value: translate('observed_state', p.observed_state) })
  }
  if (a.node_health) rows.push({ key: 'nh', label: '节点状态', value: translate('state', a.node_health.state) })
  if (a.node_operation) rows.push({ key: 'no', label: '操作状态', value: translate('state', a.node_operation.state) })
  if (a.execution?.recovery_state) rows.push({ key: 'ex', label: '执行恢复态', value: translate('x', a.execution.recovery_state) })
  if (a.publication?.phase) rows.push({ key: 'pub', label: '发布阶段', value: translate('x', a.publication.phase) })
  return rows
})

const links = computed(() => {
  const a = props.alert
  if (!a) return []
  const out = []
  if (a.execution_id) out.push({ to: `/executions/${a.execution_id}`, text: '执行', id: a.execution_id })
  if (a.node_id) out.push({ to: `/nodes`, text: '节点', id: a.node_id })
  if (a.flow_id) out.push({ to: `/flows/${a.flow_id}`, text: '流程', id: a.flow_id })
  if (a.workspace_id) out.push({ to: `/workspaces`, text: '工作空间', id: a.workspace_id })
  if (a.operation_id) out.push({ to: `/nodes`, text: '节点操作', id: a.operation_id })
  return out
})
</script>

<style scoped>
.detail {
  display: flex;
  flex-direction: column;
  gap: var(--dfc-gap);
  padding-bottom: 8px;
}
.drawer-loading,
.drawer-empty {
  padding: 24px 0;
}
.detail-head {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.detail-title-row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.detail-title {
  font-size: 16px;
  font-weight: 650;
  line-height: 1.4;
  color: var(--dfc-text);
}
.detail-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  font-size: 12px;
  color: var(--dfc-text-3);
  word-break: break-all;
}
.detail-message {
  padding: 8px 10px;
  border: 1px solid var(--dfc-line);
  border-left: 3px solid var(--dfc-warn);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-2);
  word-break: break-word;
}
.block {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 12px 14px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface);
}
.block-title {
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 0.04em;
  color: var(--dfc-text-3);
}
.block-note {
  font-size: 11px;
  line-height: 16px;
  color: var(--dfc-text-3);
}
.kv {
  display: flex;
  flex-direction: column;
  gap: 0;
}
.kv-row {
  display: grid;
  grid-template-columns: 132px minmax(0, 1fr);
  gap: 10px;
  padding: 6px 0;
  border-bottom: 1px dashed var(--dfc-line);
  font-size: 12px;
}
.kv-row:last-child {
  border-bottom: none;
}
.kv-row dt {
  color: var(--dfc-text-3);
}
.kv-row dd {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  color: var(--dfc-text);
  word-break: break-all;
}
.kv-hint {
  font-size: 11px;
  color: var(--dfc-text-3);
}
.links {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 0;
  margin: 0;
  list-style: none;
  font-size: 12px;
}
.links li {
  display: flex;
  align-items: center;
  gap: 8px;
}
.links a {
  color: var(--dfc-primary);
  text-decoration: none;
}
.links a:hover {
  text-decoration: underline;
}
.links .mono {
  color: var(--dfc-text-3);
  word-break: break-all;
}
.muted {
  color: var(--dfc-text-3);
}
.trace {
  font-size: 11px;
  color: var(--dfc-text-3);
}
.detail-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--dfc-gap);
  padding-top: 10px;
  border-top: 1px solid var(--dfc-line);
}
.ack-reason {
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-3);
}
.mono {
  font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 11.5px;
  font-variant-numeric: tabular-nums;
}
@media (max-width: 640px) {
  .kv-row {
    grid-template-columns: 104px minmax(0, 1fr);
  }
  .detail-foot {
    flex-wrap: wrap;
  }
}
</style>
