<script setup>
/**
 * 画布节点卡片（七类节点统一外观）。
 *
 * 设计依据 docs/design/数织云DFC架构设计.md §4.2 / §4.3.1：
 * - 头部固定「类型.标题」，背景用该节点类型的颜色（颜色来自 canvas/nodeTypes.js）；
 * - 左侧只能入线、右侧只能出线（Handle 由 GraphCanvas 提供，这里只负责正文内容）；
 * - 正文只放「必要摘要」：虚拟表列清单、资源表身份/版本/别名、其余类型一行摘要；
 *   上游/下游有几条线是画布的事，卡片上不再显示 in/out 计数与端口清单；
 * - 七类节点都可删（开始节点删掉就是空画布），右上角小 X 由 canWrite 控制。
 */
import { computed } from 'vue'
import { nodeTypeColor, nodeTypeLabel } from './nodeTypes.js'

const props = defineProps({
  node: { type: Object, required: true },
  canWrite: { type: Boolean, default: false },
  color: { type: String, default: '' },
  label: { type: String, default: '' },
  inputs: { type: Array, default: () => [] },
  outputs: { type: Array, default: () => [] },
  maxFields: { type: Number, default: 5 },
  maxPorts: { type: Number, default: 3 },
})

const emit = defineEmits(['remove'])

const type = computed(() => String(props.node?.type || ''))
const typeName = computed(() => props.label || nodeTypeLabel(type.value))
const headColor = computed(() => props.color || nodeTypeColor(type.value))
const title = computed(() => String(props.node?.title || props.node?.name || props.node?.id || '未命名'))
// 卡片标题统一「类型.标题」；标题缺省或与类型同名时只写类型，避免出现「算子.算子」
const headText = computed(() => (title.value && title.value !== typeName.value ? `${typeName.value}.${title.value}` : typeName.value))

// 字段清单：spec.fields 既可能是数组，也可能是 { fields: [...] }（历史数据两种都存过）
const fields = computed(() => {
  const spec = props.node?.spec || {}
  const raw = Array.isArray(spec.fields) ? spec.fields : Array.isArray(spec.fields?.fields) ? spec.fields.fields : []
  return raw
    .map((f) => ({
      name: String(f?.name ?? f?.physical_name ?? ''),
      type: String(f?.type ?? ''),
      nullable: f?.nullable !== false,
    }))
    .filter((f) => f.name || f.type)
})
const shownFields = computed(() => fields.value.slice(0, props.maxFields))

const resource = computed(() => {
  const spec = props.node?.spec || {}
  return {
    id: String(spec.resource_id || ''),
    version: String(spec.resource_version_id || spec.resource_version || ''),
    alias: String(spec.alias || ''),
    kind: spec.resource_kind === 'datasource' ? 'datasource' : spec.resource_kind === 'dict' ? 'dict' : '',
    datasource: String(spec.datasource_id || ''),
    table: String(spec.datasource_table || ''),
  }
})

// 卡片正文只留必要摘要：不再渲染上游/下游端口清单（几条入线出线归画布表达）
const summary = computed(() => {
  if (type.value === 'start') return '整图入口'
  if (type.value === 'end') return '整图终点'
  if (type.value === 'input') return fields.value.length ? `${fields.value.length} 个字段` : '未声明字段'
  if (type.value === 'operator') {
    const ref = props.node?.spec?.operator_ref || {}
    if (!ref.op) return '未选算子'
    return `${ref.op}${ref.version ? ` · v${ref.version}` : ''}`
  }
  if (type.value === 'output') {
    const source = props.node?.spec?.source || {}
    const table = source.table || source.datasource_table || props.node?.spec?.datasource_table || ''
    return table ? String(table) : '未选表'
  }
  return ''
})
</script>

<template>
  <div
    class="node-card"
    :class="[`t-${type}`, `is-${type}`]"
    :data-type="type"
    data-testid="node-card"
  >
    <div class="node-head" :style="{ background: headColor }" data-testid="node-head">
      <span class="node-head-text" :title="headText" data-testid="node-head-text">{{ headText }}</span>
      <button
        v-if="canWrite"
        type="button"
        class="node-x"
        :title="`删除「${title}」`"
        :aria-label="`删除节点 ${title}`"
        data-testid="node-x"
        @click.stop="emit('remove', node.id)"
        @mousedown.stop
      >
        ×
      </button>
    </div>

    <div class="node-body">
      <!-- 虚拟表：没有入参/出参，正文是列清单（至少可以增加列） -->
      <template v-if="type === 'vtable'">
        <div class="node-sub-head">
          <span>列清单</span>
          <span class="node-dim">{{ fields.length }} 列</span>
        </div>
        <div v-if="shownFields.length" class="node-col-list" data-testid="node-col-list">
          <div v-for="f in shownFields" :key="f.name" class="node-col">
            <span class="node-col-name" :title="f.name">{{ f.name }}</span>
            <span class="node-col-type">{{ f.type || '—' }}</span>
            <span v-if="!f.nullable" class="node-col-badge">非空</span>
          </div>
          <div v-if="fields.length > shownFields.length" class="node-dim">还有 {{ fields.length - shownFields.length }} 列…</div>
        </div>
        <div v-else class="node-dim node-empty">还没有列</div>
      </template>

      <!-- 资源表：单独布局——资源身份 / 不可变版本 / 本层别名 -->
      <template v-else-if="type === 'resource'">
        <div class="node-kv" data-testid="node-resource">
          <span class="node-k">资源身份</span>
          <span class="node-v" :title="resource.id">{{ resource.id || '未选择' }}</span>
        </div>
        <div class="node-kv">
          <span class="node-k">不可变版本</span>
          <span class="node-v">{{ resource.version || '—' }}</span>
        </div>
        <div class="node-kv">
          <span class="node-k">本层别名</span>
          <span class="node-v">{{ resource.alias || '—' }}</span>
        </div>
        <div v-if="resource.datasource" class="node-kv">
          <span class="node-k">数据源表</span>
          <span class="node-v" :title="`${resource.datasource}.${resource.table}`">{{ resource.datasource }}.{{ resource.table || '—' }}</span>
        </div>
      </template>

      <!-- 其余类型：一行摘要（连接信息不在这里显示） -->
      <div v-else class="node-summary" data-testid="node-summary">{{ summary }}</div>
    </div>
  </div>
</template>

<style scoped>
.node-card {
  width: 240px;
  min-height: 56px;
  background: #fff;
  border: 1px solid #dbe3ef;
  border-radius: 9px;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.08);
  overflow: hidden;
  text-align: left;
}
.node-card.is-vtable {
  width: 240px;
}
.node-head {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 5px 8px;
  color: #fff;
  font-size: 12px;
  font-weight: 600;
  line-height: 1.35;
}
.node-head-text {
  flex: 1 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.node-x {
  flex: 0 0 auto;
  width: 16px;
  height: 16px;
  padding: 0;
  border: 0;
  border-radius: 50%;
  background: rgba(255, 255, 255, 0.22);
  color: #fff;
  font-size: 13px;
  line-height: 1;
  cursor: pointer;
}
.node-x:hover {
  background: rgba(255, 255, 255, 0.42);
}
.node-body {
  padding: 6px 8px 7px;
  font-size: 11px;
  color: #334155;
}
.node-summary {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  line-height: 1.6;
  color: #475569;
}
.node-summary:empty {
  display: none;
}
.node-ports {
  display: flex;
  gap: 8px;
}
.node-port-col {
  flex: 1 1 0;
  min-width: 0;
}
.node-port-col.is-out {
  text-align: right;
}
.node-port-title {
  margin-bottom: 2px;
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.04em;
  color: #94a3b8;
}
.node-port-item {
  display: flex;
  align-items: center;
  gap: 4px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  line-height: 1.5;
}
.node-port-col.is-out .node-port-item {
  justify-content: flex-end;
}
.node-port-dot {
  flex: 0 0 auto;
  width: 6px;
  height: 6px;
  border-radius: 50%;
}
.node-port-none {
  line-height: 1.5;
}
.node-sub-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.04em;
  color: #94a3b8;
  margin-bottom: 3px;
}
.node-col-list {
  display: flex;
  flex-direction: column;
  gap: 1px;
}
.node-col {
  display: flex;
  align-items: center;
  gap: 5px;
  line-height: 1.55;
}
.node-col-name {
  flex: 1 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
.node-col-type {
  flex: 0 0 auto;
  color: #64748b;
}
.node-col-badge {
  flex: 0 0 auto;
  padding: 0 4px;
  border-radius: 3px;
  background: #eef2f7;
  color: #64748b;
  font-size: 9px;
  line-height: 14px;
}
.node-kv {
  display: flex;
  align-items: baseline;
  gap: 6px;
  line-height: 1.6;
}
.node-k {
  flex: 0 0 auto;
  width: 60px;
  color: #94a3b8;
  font-size: 10px;
}
.node-v {
  flex: 1 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
.node-dim {
  color: #94a3b8;
  font-size: 10px;
}
.node-empty {
  line-height: 1.6;
}
.node-add {
  margin-top: 4px;
  width: 100%;
  padding: 2px 0;
  border: 1px dashed #cbd5e1;
  border-radius: 5px;
  background: #f8fafc;
  color: #475569;
  font-size: 10px;
  line-height: 1.5;
  cursor: pointer;
}
.node-add:hover {
  border-color: #2563eb;
  color: #2563eb;
  background: #eff6ff;
}
</style>
