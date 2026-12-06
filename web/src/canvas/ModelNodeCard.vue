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

const emit = defineEmits(['remove', 'open-structure'])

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
      biz: String(f?.business_name ?? '').trim(),
      type: String(f?.type ?? ''),
      nullable: f?.nullable !== false,
      children: Array.isArray(f?.children) ? f.children : [],
    }))
    .filter((f) => f.name || f.type)
})
const shownFields = computed(() => fields.value.slice(0, props.maxFields))
// 输入节点卡片只列第一层字段，最多 8 行（用户 23:22）
const INPUT_ROWS = 8
const shownInputFields = computed(() => fields.value.slice(0, INPUT_ROWS))
// 「共 N 个节点」用真实总数，含嵌套子节点（用户 23:21 / 23:22）
const fieldTotal = computed(() => {
  const count = (list) =>
    list.reduce((n, f) => n + 1 + (Array.isArray(f.children) ? count(f.children) : 0), 0)
  return count(fields.value)
})

// 类型列紧凑渲染：list/array 写成 list<元素类型>，其余原样（用户 23:54）
function typeLabel(f) {
  const t = String(f.type || '').trim()
  if (!t) return '—'
  const kids = Array.isArray(f.children) ? f.children : []
  const elem = kids.length && kids[0]?.type ? String(kids[0].type) : ''
  return (t === 'list' || t === 'array') && elem ? `list<${elem}>` : t
}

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

      <!-- 输入节点：正文列第一层字段（最多 8 行）+ 结构树入口（用户 23:22） -->
      <template v-else-if="type === 'input'">
        <div v-if="fields.length" class="node-field-list" data-testid="node-field-list" role="table">
          <div class="node-field node-field-head" role="row">
            <span class="node-field-name" role="columnheader">字段</span>
            <span class="node-field-type" role="columnheader">类型</span>
            <span class="node-field-biz" role="columnheader">含义</span>
          </div>
          <div
            v-for="(f, i) in shownInputFields"
            :key="`${f.name}#${i}`"
            class="node-field"
            role="row"
          >
            <span class="node-field-name" role="cell" :title="f.name">{{ f.name }}</span>
            <span class="node-field-type" role="cell" :title="f.type || '—'">{{ typeLabel(f) }}</span>
            <span
              class="node-field-biz"
              role="cell"
              :class="{ 'is-empty': !f.biz }"
              :title="f.biz || '—'"
            >{{ f.biz || '—' }}</span>
          </div>
          <div v-if="fields.length > shownInputFields.length" class="node-dim node-field-more" data-testid="node-field-more">
            … 还有 {{ fields.length - shownInputFields.length }} 个
          </div>
        </div>
        <div v-else class="node-dim node-empty" data-testid="node-field-empty">
          <span>尚未定义结构</span>
          <span>导入数据后自动生成</span>
        </div>
        <button
          type="button"
          class="node-structure-link"
          data-testid="node-structure-link"
          :title="`打开「${title}」的结构定义`"
          @click.stop="emit('open-structure', node.id)"
          @mousedown.stop
        >
          <span class="node-structure-text">查看完整结构（{{ fieldTotal }} 个节点）</span>
          <span class="node-structure-arrow" aria-hidden="true">›</span>
        </button>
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

/* 输入节点字段表：紧凑三列（字段 34% / 类型 30% / 含义 36%），字号 12px、行高 28px、
   细内边距 6px 8px，无表格边框与大留白；8 行封顶后滚动（用户 00:10 定稿） */
.node-field-list {
  display: flex;
  flex-direction: column;
  max-height: 252px;
  /* 三列定宽 + 文本省略：任何列都不许把卡片撑出横向滚动（用户 00:24） */
  overflow-x: hidden;
  overflow-y: auto;
  min-width: 0;
  overscroll-behavior: contain;
  scrollbar-width: thin;
  scrollbar-color: #cbd5e1 transparent;
}
.node-field-list::-webkit-scrollbar {
  width: 6px;
}
.node-field-list::-webkit-scrollbar-thumb {
  background: #cbd5e1;
  border-radius: 3px;
}
.node-field {
  display: grid;
  /* table-layout: fixed 的等价物：列宽固定比例、不随内容伸缩，超出即省略 */
  /* fr 而不是百分比：百分比 + 12px 列间距会溢出容器 12px，出现横向滚动 */
  grid-template-columns: minmax(0, 34fr) minmax(0, 30fr) minmax(0, 36fr);
  width: 100%;
  min-width: 0;
  column-gap: 6px;
  align-items: center;
  min-height: 28px;
  padding: 6px 8px;
  box-sizing: border-box;
  /* 三列同字体族/同字号/同行高/同字重，只有「字段」列覆盖成等宽（用户 00:17） */
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB",
    "Microsoft YaHei", sans-serif;
  font-size: 12px;
  line-height: 20px;
  font-weight: 400;
}
.node-field > span {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.node-field-head {
  position: sticky;
  top: 0;
  z-index: 1;
  background: #fff;
  color: #94a3b8;
}
.node-field-name {
  /* 唯一等宽列：字段名与抽屉/结构树一致，便于对齐识别 */
  font-family: "JetBrains Mono", "Cascadia Code", Consolas, "Courier New", monospace;
  color: #334155;
}
.node-field-head .node-field-name {
  font-family: inherit;
  color: inherit;
}
.node-field-type {
  color: var(--dfc-text-2, #5a6a82);
}
.node-field-biz {
  color: var(--dfc-text-3, #8b9ab1);
}
.node-field-biz.is-empty {
  color: #cbd5e1;
}
.node-field-more {
  padding: 4px 8px 6px;
}

.node-structure-link {
  display: inline-flex;
  align-items: center;
  align-self: flex-start;
  gap: 4px;
  margin: 2px 0 0;
  /* 与字段名起点对齐：字段行内边距 8px */
  padding: 0 8px;
  border: 0;
  border-radius: 0;
  background: none;
  box-shadow: none;
  color: var(--dfc-text-2, #5a6a82);
  font-family: inherit;
  font-size: 12px;
  font-weight: 400;
  line-height: 1.65;
  text-align: left;
  cursor: pointer;
}
.node-structure-link:hover,
.node-structure-link:focus-visible {
  color: var(--dfc-primary, #2563eb);
  text-decoration: underline;
}
.node-structure-link:focus-visible {
  outline: 1px dashed var(--dfc-primary, #2563eb);
  outline-offset: 2px;
}
.node-structure-text {
  flex: 1 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.node-structure-arrow {
  flex: 0 0 auto;
  color: inherit;
  font-size: 12px;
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
