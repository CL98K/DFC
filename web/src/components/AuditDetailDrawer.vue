<template>
  <el-drawer
    :model-value="modelValue"
    size="min(660px, 96vw)"
    title="审计记录"
    @update:model-value="emit('update:modelValue', $event)"
  >
    <div v-if="!row" class="drawer-empty">
      <el-empty description="没有可展示的记录" :image-size="72" />
    </div>
    <div v-else class="detail">
      <header class="detail-head">
        <div class="detail-title-row">
          <AuditBadge :value="row.result" :label="row.result_label" />
          <span class="action-tag">{{ row.action || '—' }}</span>
        </div>
        <h2 class="detail-title">{{ row.action || '—' }} · {{ row.target || '（无目标）' }}</h2>
        <p class="detail-meta">
          <span class="dfc-num">{{ row.ts || '—' }}</span>
          <span>· {{ row.user || '—' }}{{ row.account ? `（${row.account}）` : '' }}</span>
          <span v-if="roleText">· {{ roleText }}</span>
        </p>
      </header>

      <section class="block">
        <h3 class="block-title">概要</h3>
        <dl class="kv">
          <div class="kv-row"><dt>时间</dt><dd class="dfc-num">{{ row.ts || '—' }}</dd></div>
          <div class="kv-row"><dt>操作</dt><dd>{{ row.action || '—' }}</dd></div>
          <div class="kv-row"><dt>目标</dt><dd class="mono">{{ row.target || '—' }}</dd></div>
          <div class="kv-row"><dt>操作者</dt><dd>{{ row.user || '—' }}<span class="kv-hint">{{ row.account || '—' }}</span></dd></div>
          <div class="kv-row"><dt>角色</dt><dd>{{ roleText || '—' }}<span class="kv-hint mono">{{ row.role || '—' }}</span></dd></div>
          <div class="kv-row">
            <dt>结果</dt>
            <dd><AuditBadge :value="row.result" :label="row.result_label" /><span class="kv-hint mono">{{ row.result || '—' }}</span></dd>
          </div>
          <div class="kv-row"><dt>来源 IP</dt><dd class="mono">{{ row.ip || '—' }}</dd></div>
          <div class="kv-row">
            <dt>request_id</dt>
            <dd>
              <span class="mono">{{ row.trace_id || '—' }}</span>
              <el-button v-if="row.trace_id" text size="small" @click="copyTrace">复制</el-button>
            </dd>
          </div>
        </dl>
      </section>

      <section class="block">
        <h3 class="block-title">变更摘要</h3>
        <p v-if="row.change_summary" class="summary-text">{{ row.change_summary }}</p>
        <dl v-if="changeRows.length" class="kv">
          <div v-for="item in changeRows" :key="item.key" class="kv-row">
            <dt>{{ item.label }}</dt>
            <dd class="mono">{{ item.value }}</dd>
          </div>
        </dl>
        <p v-if="!row.change_summary && !changeRows.length" class="muted">该操作没有附带变更快照</p>
      </section>

      <section class="block">
        <h3 class="block-title">关联</h3>
        <dl class="kv">
          <div class="kv-row"><dt>对象类型</dt><dd class="mono">{{ row.target_kind || '—' }}</dd></div>
          <div class="kv-row"><dt>对象 ID</dt><dd class="mono">{{ row.target_id || '—' }}</dd></div>
          <div class="kv-row">
            <dt>工作空间</dt>
            <dd v-if="row.workspace_id">
              <router-link to="/workspaces" class="link">{{ row.workspace_id }}</router-link>
            </dd>
            <dd v-else class="muted">不属于某个工作空间</dd>
          </div>
          <div class="kv-row"><dt>修订前后</dt><dd class="dfc-num">{{ revisionText }}</dd></div>
        </dl>
        <p class="block-note">审计日志追加写入，不支持改写或删除；以上字段来自落库时的脱敏快照。</p>
      </section>
    </div>
  </el-drawer>
</template>

<script setup>
import { computed } from 'vue'
import { ElMessage } from 'element-plus'
import AuditBadge from '@/components/AuditBadge.vue'

const props = defineProps({
  modelValue: { type: Boolean, default: false },
  row: { type: Object, default: null },
})
const emit = defineEmits(['update:modelValue'])

const CHANGE_FIELD_TEXT = {
  fields: '受影响字段',
  revision_before: '变更前修订',
  revision_after: '变更后修订',
  keys: '变更键',
  count: '条目数',
}

const roleText = computed(() => props.row?.role_title || props.row?.role || '')
const revisionText = computed(() => {
  const before = props.row?.before_revision
  const after = props.row?.after_revision
  if (before === null && after === null) return '—'
  if (before === undefined && after === undefined) return '—'
  return `${before ?? '—'} → ${after ?? '—'}`
})

const changeRows = computed(() => {
  const detail = props.row?.change_detail
  if (!detail || typeof detail !== 'object') return []
  return Object.entries(detail).map(([key, value]) => ({
    key,
    label: CHANGE_FIELD_TEXT[key] || key,
    value: typeof value === 'object' && value !== null ? JSON.stringify(value) : String(value),
  }))
})

async function copyTrace() {
  try {
    await navigator.clipboard.writeText(props.row.trace_id)
    ElMessage.success('request_id 已复制')
  } catch {
    ElMessage.warning('复制失败，请手动选中复制')
  }
}
</script>

<style scoped>
.detail {
  display: flex;
  flex-direction: column;
  gap: var(--dfc-gap);
  padding-bottom: 8px;
}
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
  align-items: center;
  gap: 6px;
}
.action-tag {
  padding: 1px 8px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-2);
}
.detail-title {
  font-size: 16px;
  font-weight: 650;
  line-height: 1.4;
  color: var(--dfc-text);
  word-break: break-word;
}
.detail-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  font-size: 12px;
  color: var(--dfc-text-3);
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
.summary-text {
  padding: 8px 10px;
  border: 1px solid var(--dfc-line);
  border-left: 3px solid var(--dfc-primary);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-2);
  word-break: break-word;
  white-space: pre-wrap;
}
.kv {
  display: flex;
  flex-direction: column;
}
.kv-row {
  display: grid;
  grid-template-columns: 120px minmax(0, 1fr);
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
.link {
  color: var(--dfc-primary);
  text-decoration: none;
}
.link:hover {
  text-decoration: underline;
}
.muted {
  color: var(--dfc-text-3);
  font-size: 12px;
}
.mono {
  font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 11.5px;
  font-variant-numeric: tabular-nums;
}
@media (max-width: 640px) {
  .kv-row {
    grid-template-columns: 96px minmax(0, 1fr);
  }
}
</style>
