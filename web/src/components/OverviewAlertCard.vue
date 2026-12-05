<template>
  <section class="alert-card">
    <div class="alert-head">
      <div class="alert-title">
        <i class="alert-mark"></i>
        待处理告警
        <span v-if="open !== null" class="alert-count num">{{ open }}</span>
      </div>
      <router-link class="alert-link" to="/alerts">告警中心 →</router-link>
    </div>

    <div class="alert-body">
      <div v-if="loading" class="alert-skel" aria-hidden="true">
        <span class="skel-bar w-40"></span>
        <span class="skel-bar w-full"></span>
        <span class="skel-bar w-70"></span>
        <span class="skel-bar w-full"></span>
      </div>

      <template v-else>
        <div v-if="open === null" class="empty-box compact">
          <div class="empty-title">告警统计不可用</div>
          <div class="empty-desc">总览接口未返回告警计数，不按 0 展示。</div>
        </div>

        <template v-else-if="open === 0">
          <div class="all-clear">
            <span class="clear-dot"></span>
            当前没有待处理告警
          </div>
          <div class="clear-sub">已确认 {{ acked === null ? '未知' : acked }} 条</div>
        </template>

        <template v-else>
          <div class="sev-bar" :title="severitySummary">
            <span
              v-for="s in segments"
              :key="s.key"
              class="sev-seg"
              :class="`sev-${s.key}`"
              :style="{ flexGrow: s.value }"
            ></span>
          </div>

          <div class="sev-legend">
            <span v-for="s in segments" :key="s.key" class="sev-item">
              <i class="sev-dot" :class="`sev-${s.key}`"></i>
              <span class="sev-label">{{ s.label }}</span>
              <b class="num">{{ s.value }}</b>
            </span>
          </div>

          <ul v-if="items.length" class="alert-list">
            <li v-for="a in items.slice(0, 3)" :key="a.id || a.type" class="alert-row">
              <i class="sev-dot" :class="`sev-${severityOf(a)}`"></i>
              <div class="alert-main">
                <div class="alert-name" :title="a.title">{{ a.title || a.type || '未命名告警' }}</div>
                <div class="alert-meta mono">
                  <span class="alert-time">{{ shortTime(a.occurred_at) }}</span>
                  <span class="alert-type" :title="a.type || ''">{{ a.type || '—' }}</span>
                </div>
              </div>
            </li>
          </ul>
          <div v-else-if="itemsError" class="alert-note">明细不可用，仅展示计数</div>
          <div v-else class="alert-note">暂无标题可展示，前往告警中心查看明细</div>
        </template>
      </template>
    </div>
  </section>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  counts: { type: Object, default: null },
  items: { type: Array, default: () => [] },
  itemsError: { type: Boolean, default: false },
  loading: { type: Boolean, default: false },
})

const open = computed(() => numOrNull(props.counts?.open))
const acked = computed(() => numOrNull(props.counts?.acked))

const segments = computed(() => {
  const c = props.counts || {}
  return [
    { key: 'critical', label: '严重', value: numOrNull(c.critical) ?? 0 },
    { key: 'warning', label: '警告', value: numOrNull(c.warning) ?? 0 },
    { key: 'info', label: '提示', value: numOrNull(c.info) ?? 0 },
  ]
})

const severitySummary = computed(() =>
  segments.value.map((s) => `${s.label} ${s.value}`).join(' · '),
)

function numOrNull(v) {
  return v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? null : Number(v)
}

function shortTime(t) {
  if (!t) return '—'
  const s = String(t)
  return s.length >= 16 ? s.slice(5, 16).replace('T', ' ') : s
}

function severityOf(a) {
  const s = String(a?.severity || a?.level || '').toLowerCase()
  if (s.includes('critical') || s.includes('严重')) return 'critical'
  if (s.includes('warn')) return 'warning'
  return 'info'
}
</script>

<style scoped>
.alert-card {
  display: flex;
  flex-direction: column;
  min-width: 0;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
}

.alert-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 13px 16px;
  border-bottom: 1px solid var(--dfc-line);
}

.alert-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13.5px;
  font-weight: 650;
  color: var(--dfc-text);
}

.alert-mark {
  width: 3px;
  height: 13px;
  border-radius: 2px;
  background: var(--dfc-danger);
}

.alert-count {
  padding: 0 7px;
  border-radius: 999px;
  background: var(--dfc-danger-soft);
  color: var(--dfc-danger);
  font-size: 12px;
  font-weight: 650;
  line-height: 20px;
}

.alert-link {
  font-size: 12px;
  color: var(--dfc-text-2);
  white-space: nowrap;
}

.alert-link:hover { color: var(--dfc-primary); }

.alert-body {
  display: flex;
  flex-direction: column;
  gap: 12px;
  padding: 14px 16px 16px;
  flex: 1;
  min-height: 0;
}

.sev-bar {
  display: flex;
  gap: 2px;
  height: 6px;
  border-radius: 3px;
  overflow: hidden;
  background: var(--dfc-surface-2);
}

.sev-seg {
  min-width: 3px;
  border-radius: 2px;
}

.sev-seg.sev-critical { background: var(--dfc-danger); }
.sev-seg.sev-warning { background: var(--dfc-warn); }
.sev-seg.sev-info { background: var(--dfc-primary-line); }

.sev-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 6px 16px;
}

.sev-item {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: var(--dfc-text-2);
}

.sev-item b { font-weight: 650; color: var(--dfc-text); }

.sev-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  flex: none;
  background: var(--dfc-text-3);
}

.sev-dot.sev-critical { background: var(--dfc-danger); }
.sev-dot.sev-warning { background: var(--dfc-warn); }
.sev-dot.sev-info { background: var(--dfc-primary); }

.alert-list {
  display: flex;
  flex-direction: column;
  gap: 9px;
  margin: 2px 0 0;
  padding: 11px 0 0;
  border-top: 1px dashed var(--dfc-line);
  list-style: none;
}

.alert-row {
  display: flex;
  gap: 9px;
  align-items: flex-start;
  min-width: 0;
}

.alert-row .sev-dot { margin-top: 5px; }

.alert-main { min-width: 0; }

.alert-name {
  font-size: 12.5px;
  line-height: 1.4;
  color: var(--dfc-text);
  display: -webkit-box;
  -webkit-line-clamp: 1;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

.alert-meta {
  display: flex;
  gap: 6px;
  min-width: 0;
  margin-top: 1px;
  font-size: 10.5px;
  color: var(--dfc-text-3);
}

.alert-time { flex: none; }

.alert-type {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.alert-note {
  font-size: 12px;
  color: var(--dfc-text-3);
}

.all-clear {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-success);
}

.clear-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: var(--dfc-success);
  box-shadow: 0 0 0 3px var(--dfc-success-soft);
}

.clear-sub { font-size: 12px; color: var(--dfc-text-3); }

.empty-box.compact { padding: 14px 0; }

.alert-skel {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.skel-bar {
  height: 10px;
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
}

.skel-bar.w-40 { width: 40%; }
.skel-bar.w-70 { width: 70%; }
.skel-bar.w-full { width: 100%; }

@media (max-width: 1180px) {
  .alert-body { gap: 10px; }
}
</style>
