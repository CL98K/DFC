<!--
  虚拟表「主键与索引」卡 + 编辑弹框（契约 docs/design/接口契约.md「dfc-vtable-index-v1 唯一形状」:1007-1050）。

  三件事只在这里做：
   1. 读：spec.pk_index 按唯一形状展示；旧形状（columns/type/column 或 schema_version 不对）直接报错，
      不迁移、不双读，也不打开弹框；不存在时显示「未配置主键与索引」，可从零配置。
   2. 写：弹框只产出唯一 wire 形状（null = 省略 pk_index），交给父组件落 spec + 派生字段 key/index。
   3. 校验：全部走 vtable/pkIndex.js 的纯函数（id/kind/columns/mode/strategy/order_by/hi、主键有序可空、
      order_by 末尾唯一键组、等价规格去重），弹框里按索引定位报错。
-->
<template>
  <div class="pk-panel">
    <section class="cfg-card">
      <div class="cfg-card-head">
        <span class="cfg-card-title">主键与索引</span>
        <span class="cfg-card-tools">
          <span class="cfg-card-desc">spec.pk_index</span>
          <el-button v-if="canWrite && !shapeError" size="small" @click="openDialog">编辑</el-button>
        </span>
      </div>
      <div class="cfg-card-body">
        <div v-if="shapeError" class="panel-error small">{{ shapeError }}</div>
        <template v-else>
          <div v-if="inspected.status === 'absent'" class="cfg-empty">未配置主键与索引</div>
          <template v-else>
            <div class="pk-line">
              <span class="field-label">主键</span>
              <template v-if="wire && wire.primary_key">
                <span v-for="(c, i) in wire.primary_key.columns" :key="c" class="pk-chip">
                  <span class="dim small pk-seq">{{ i + 1 }}</span>
                  <span class="mono">{{ c }}</span>
                </span>
              </template>
              <span v-else class="dim small">无主键（primary_key: null）</span>
            </div>
            <div class="pk-line pk-line-top">
              <span class="field-label">二级索引</span>
              <div v-if="wire && wire.indexes.length" class="idx-list">
                <div v-for="idx in wire.indexes" :key="idx.id" class="idx-row">
                  <span class="dim small idx-desc" :title="describeIndex(idx)">{{ describeIndex(idx) }}</span>
                </div>
              </div>
              <span v-else class="dim small">无</span>
            </div>
          </template>
          <div v-if="staleFlagHint" class="panel-hint">{{ staleFlagHint }}</div>
          <div class="panel-hint">
            主键是有序、不可空的标量列组（可留空）；hash 索引支持 strict/loose 与 one/first/all，range 索引固定
            strict、下界恰一列且不可空、hi 上界列允许 NULL。字段的「主键/索引」标记保存时由这里单向派生，不手改。
          </div>
        </template>
      </div>
    </section>

    <el-dialog
      v-model="dialogOpen"
      title="编辑主键与索引"
      width="min(920px, 94vw)"
      :close-on-click-modal="false"
      append-to-body
    >
      <div class="panel-hint">
        主键按顺序生效（↑/↓ 调列序）；索引 id 字母开头、1–64 位字母/数字/下划线/连字符，不能是 $primary；无主键时保存为 primary_key: null。
      </div>

      <div class="pk-sec">
        <div class="pk-sec-head">
          <span class="pk-sec-title">主键</span>
          <span class="dim small">候选 {{ pkCandidates.length }} 列（标量且 nullable=false）</span>
        </div>
        <div class="pk-order">
          <div v-for="(name, i) in draft.primary" :key="name" class="pk-chip">
            <span class="dim small pk-seq">{{ i + 1 }}</span>
            <span class="mono">{{ name }}</span>
            <el-button link size="small" :disabled="i === 0" @click="movePrimary(i, -1)">↑</el-button>
            <el-button link size="small" :disabled="i === draft.primary.length - 1" @click="movePrimary(i, 1)">↓</el-button>
            <el-button link size="small" @click="draft.primary.splice(i, 1)">移除</el-button>
          </div>
          <span v-if="!draft.primary.length" class="dim small">无主键</span>
        </div>
        <div class="idx-row">
          <el-select
            v-model="pkPick"
            size="small"
            filterable
            placeholder="添加主键列"
            style="width: 220px"
            @change="addPrimary"
          >
            <el-option
              v-for="c in pkCandidates"
              :key="c.name"
              :label="c.name"
              :value="c.name"
              :disabled="draft.primary.includes(c.name)"
            />
          </el-select>
          <span class="dim small">顺序即主键列序；不选就是无主键。</span>
        </div>
        <div v-if="attempted && errorsFor('pk').length" class="panel-error small">
          <div v-for="e in errorsFor('pk')" :key="e">{{ e }}</div>
        </div>
      </div>

      <div class="pk-sec">
        <div class="pk-sec-head">
          <span class="pk-sec-title">二级索引</span>
          <span class="dim small">{{ draft.indexes.length }} / {{ MAX_INDEXES }}</span>
        </div>
        <div v-for="(idx, i) in draft.indexes" :key="i" class="pk-index-block">
          <div class="idx-row">
            <span class="field-label">id</span>
            <el-input v-model="idx.id" size="small" placeholder="by_name" style="width: 200px" />
            <span class="field-label">kind</span>
            <el-select v-model="idx.kind" size="small" style="width: 180px" @change="onKindChange(idx)">
              <el-option label="hash（等值 / 复合前缀）" value="hash" />
              <el-option label="range（范围）" value="range" />
            </el-select>
            <span class="pk-grow" />
            <el-button link size="small" @click="removeIndex(i)">删除</el-button>
          </div>
          <div class="idx-row">
            <span class="field-label">columns</span>
            <el-select
              v-if="idx.kind === 'hash'"
              v-model="idx.columns"
              multiple
              collapse-tags
              filterable
              size="small"
              placeholder="选索引列，选择顺序即列序"
              style="flex: 1; min-width: 0"
            >
              <el-option v-for="c in scalarColumns" :key="c.name" :label="c.name" :value="c.name" />
            </el-select>
            <el-select
              v-else
              :model-value="idx.columns[0] || ''"
              size="small"
              filterable
              placeholder="选下界列（不可空）"
              style="flex: 1; min-width: 0"
              @change="(v) => (idx.columns = v ? [v] : [])"
            >
              <el-option v-for="c in pkCandidates" :key="c.name" :label="c.name" :value="c.name" />
            </el-select>
          </div>
          <div v-if="idx.kind === 'range'" class="idx-row">
            <span class="field-label">hi</span>
            <el-select
              v-model="idx.hi"
              size="small"
              filterable
              placeholder="选上界列（允许 NULL，且与下界不同）"
              style="flex: 1; min-width: 0"
            >
              <el-option
                v-for="c in rangeHiCandidates"
                :key="c.name"
                :label="c.name"
                :value="c.name"
                :disabled="idx.columns.includes(c.name)"
              />
            </el-select>
          </div>
          <div class="idx-row">
            <span class="field-label">mode</span>
            <el-select v-model="idx.mode" size="small" style="width: 130px" :disabled="idx.kind === 'range'">
              <el-option v-for="m in modeOptions(idx)" :key="m" :label="m" :value="m" />
            </el-select>
            <span class="field-label">strategy</span>
            <el-select v-model="idx.strategy" size="small" style="width: 130px" @change="onStrategyChange(idx)">
              <el-option v-for="s in strategyOptions(idx)" :key="s" :label="s" :value="s" />
            </el-select>
            <span v-if="idx.kind === 'range'" class="dim small">range 固定 strict；strategy 只能 one/all</span>
          </div>
          <template v-if="idx.kind === 'hash' && idx.strategy === 'first'">
            <div class="idx-row">
              <span class="field-label">order_by</span>
              <span class="dim small">末尾必须完整包含同序唯一键组（主键或 strict/one 且列不可空的索引）</span>
            </div>
            <div v-for="(o, oi) in idx.order_by" :key="oi" class="idx-row">
              <span class="field-label">第 {{ oi + 1 }} 列</span>
              <el-select v-model="o.column" size="small" filterable style="width: 200px">
                <el-option v-for="c in scalarColumns" :key="c.name" :label="c.name" :value="c.name" />
              </el-select>
              <el-select v-model="o.direction" size="small" style="width: 100px">
                <el-option label="asc" value="asc" />
                <el-option label="desc" value="desc" />
              </el-select>
              <el-button link size="small" @click="idx.order_by.splice(oi, 1)">移除</el-button>
            </div>
            <div class="cfg-btn-row">
              <el-button size="small" @click="idx.order_by.push({ column: '', direction: 'asc' })">+ 排序列</el-button>
            </div>
          </template>
          <div v-if="attempted && errorsFor('index:' + i).length" class="panel-error small">
            <div v-for="e in errorsFor('index:' + i)" :key="e">{{ e }}</div>
          </div>
        </div>
        <div class="cfg-btn-row">
          <el-button size="small" :disabled="draft.indexes.length >= MAX_INDEXES" @click="addIndex">+ 索引</el-button>
        </div>
      </div>

      <div v-if="attempted && errorsFor('spec').length" class="panel-error small">
        <div v-for="e in errorsFor('spec')" :key="e">{{ e }}</div>
      </div>

      <template #footer>
        <el-button size="small" @click="dialogOpen = false">取消</el-button>
        <el-button size="small" type="primary" @click="submit">保存到草稿</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, reactive, ref } from 'vue'
import { ElMessage } from 'element-plus'
import {
  MAX_INDEXES,
  buildPkIndex,
  describeIndex,
  initialDialogState,
  inspectPkIndex,
  isPrimaryCandidate,
  isRangeHiCandidate,
  isScalarColumn,
  newIndexRow,
  validatePkIndex,
} from './pkIndex.js'

const props = defineProps({
  // 当前节点 spec（只读；写入由父组件按唯一形状完成）
  spec: { type: Object, default: () => ({}) },
  // 当前 vtable 列（fieldRows：{name,type,nullable,kind?}）
  columns: { type: Array, default: () => [] },
  canWrite: { type: Boolean, default: false },
})
const emit = defineEmits(['save'])

const inspected = computed(() => inspectPkIndex(props.spec && props.spec.pk_index))
const wire = computed(() => (inspected.value.status === 'ok' ? inspected.value.pkIndex : null))
const shapeError = computed(() =>
  inspected.value.status === 'legacy' || inspected.value.status === 'invalid' ? inspected.value.message : '',
)
// 旧画布在字段上留过 key/index 但没有 pk_index：不双读，只提示保存时会按 pk_index 重算
const staleFlagHint = computed(() => {
  if (inspected.value.status !== 'absent') return ''
  const stale = (props.columns || []).filter((c) => c && (c.key === true || c.index === true))
  if (!stale.length) return ''
  return `字段 ${stale.map((c) => c.name).join('、')} 上有历史的 key/index 标记；保存时会按主键与索引重新派生，不做双读。`
})

const scalarColumns = computed(() => (props.columns || []).filter(isScalarColumn))
const pkCandidates = computed(() => (props.columns || []).filter(isPrimaryCandidate))
const rangeHiCandidates = computed(() => (props.columns || []).filter(isRangeHiCandidate))

const dialogOpen = ref(false)
const draft = reactive({ primary: [], indexes: [] })
const errors = ref([])
const attempted = ref(false)
const pkPick = ref('')

function openDialog() {
  const state = initialDialogState(props.spec && props.spec.pk_index)
  draft.primary = state.primary.slice()
  draft.indexes = state.indexes.map((it) => ({
    ...it,
    order_by: (it.order_by || []).map((o) => ({ ...o })),
  }))
  errors.value = []
  attempted.value = false
  pkPick.value = ''
  dialogOpen.value = true
}

function errorsFor(scope) {
  return errors.value.filter((e) => e.scope === scope).map((e) => e.message)
}

function addPrimary(name) {
  const value = String(name || '').trim()
  if (value && !draft.primary.includes(value)) draft.primary.push(value)
  pkPick.value = ''
}

function movePrimary(i, delta) {
  const next = i + delta
  if (next < 0 || next >= draft.primary.length) return
  const list = draft.primary
  const [item] = list.splice(i, 1)
  list.splice(next, 0, item)
}

function addIndex() {
  if (draft.indexes.length >= MAX_INDEXES) return
  draft.indexes.push(newIndexRow(draft.indexes))
}

function removeIndex(i) {
  draft.indexes.splice(i, 1)
}

function modeOptions(idx) {
  return idx.kind === 'range' ? ['strict'] : ['strict', 'loose']
}

function strategyOptions(idx) {
  return idx.kind === 'range' ? ['one', 'all'] : ['one', 'first', 'all']
}

function onKindChange(idx) {
  if (idx.kind === 'range') {
    idx.mode = 'strict'
    if (idx.strategy !== 'all') idx.strategy = 'one'
    idx.columns = (idx.columns || []).slice(0, 1)
    idx.order_by = []
    return
  }
  idx.hi = ''
  if (!['strict', 'loose'].includes(idx.mode)) idx.mode = 'strict'
  if (!['one', 'first', 'all'].includes(idx.strategy)) idx.strategy = 'one'
}

function onStrategyChange(idx) {
  if (idx.strategy !== 'first') {
    idx.order_by = []
    return
  }
  if (!idx.order_by || !idx.order_by.length) {
    // 契约：first 的 order_by 末尾必须是唯一键组；有主键就先用主键做默认顺序
    idx.order_by = draft.primary.map((c) => ({ column: c, direction: 'asc' }))
  }
}

function submit() {
  attempted.value = true
  const value = buildPkIndex({ primary: draft.primary, indexes: draft.indexes })
  if (!value) {
    errors.value = []
    emit('save', null)
    dialogOpen.value = false
    return
  }
  const checked = validatePkIndex(value, props.columns)
  errors.value = checked.errors
  if (!checked.ok) {
    ElMessage.warning(`主键与索引有 ${checked.errors.length} 处不合契约，先修再保存`)
    return
  }
  emit('save', value)
  dialogOpen.value = false
}
</script>

<style scoped>
/* 父组件 ModelDetail.vue 的样式是 scoped，够不到本组件内部；这里按同一套值复刻用到的卡片/行样式 */
.cfg-card {
  border: 1px solid var(--dfc-line);
  border-radius: 10px;
  background: var(--dfc-surface);
  overflow: hidden;
}
.cfg-card-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  padding: 9px 12px;
  background: var(--dfc-surface-2);
  border-bottom: 1px solid var(--dfc-line);
}
.cfg-card-title { font-size: 12.5px; font-weight: 600; color: var(--dfc-text); letter-spacing: .01em; }
.cfg-card-desc { font-size: 11px; color: var(--dfc-text-3); text-align: right; line-height: 1.4; }
.cfg-card-tools { display: inline-flex; align-items: center; gap: 8px; margin-left: auto; }
.cfg-card-body { display: flex; flex-direction: column; gap: 10px; padding: 12px; }
.panel-hint { font-size: 12px; color: var(--dfc-text-3); line-height: 1.6; }
.panel-error {
  margin-top: 2px;
  padding: 6px 8px;
  border-radius: 6px;
  font-size: 12px;
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
  line-height: 1.6;
}
.cfg-empty {
  padding: 14px 12px;
  border: 1px dashed var(--dfc-line-strong);
  border-radius: 8px;
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
  font-size: 12px;
  line-height: 1.7;
  text-align: center;
}
.cfg-btn-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.idx-list { margin-top: 8px; display: flex; flex-direction: column; gap: 6px; }
.idx-row { display: flex; align-items: center; gap: 8px; }
.idx-row .field-label { width: 56px; flex: none; }
.field-label { flex: 0 0 76px; font-size: 12px; line-height: 1.4; color: var(--dfc-text-3); text-align: right; }
.idx-desc { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

.pk-line {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 6px;
  min-width: 0;
}
.pk-line-top {
  align-items: flex-start;
}
.pk-line .field-label {
  width: 64px;
  flex: none;
}
.pk-seq {
  color: var(--dfc-text-3);
  font-size: 11px;
  margin-right: 2px;
}
.pk-sec {
  border-top: 1px solid var(--el-border-color-lighter);
  padding-top: 10px;
  margin-top: 10px;
}
.pk-sec-head {
  display: flex;
  align-items: baseline;
  gap: 10px;
  margin-bottom: 8px;
}
.pk-sec-title {
  font-weight: 600;
  font-size: 13px;
}
.pk-order {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  margin-bottom: 8px;
}
.pk-chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  padding: 2px 4px 2px 8px;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  background: var(--el-fill-color-lighter);
}
.pk-index-block {
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 6px;
  padding: 8px 10px;
  margin-bottom: 8px;
}
.pk-index-block .idx-row {
  margin-bottom: 6px;
}
.pk-index-block .idx-row .field-label {
  width: 72px;
}
.pk-grow {
  flex: 1;
}
</style>
