<script setup>
// 结构定义树抽屉：独立画布（全展开/平移缩放）+ 节点增删改。
// 数据是 ModelDetail 里 spec.fields 的编辑树（递归 children）；每次改动先重算 path 再 emit('change')。
import { computed, nextTick, ref, watch } from 'vue'
import { ElMessageBox } from 'element-plus'
import FieldTreeCanvas from './FieldTreeCanvas.vue'
import {
  FIELD_NAME_RE,
  ROOT_KEY,
  ROOT_NAME,
  countNodes,
  displayPath,
  flattenName,
  nameIssues,
  recomputePaths,
  siblingNames,
  uniqueSiblingName,
} from '../views/prod/inputTree.js'

const props = defineProps({
  modelValue: { type: Boolean, default: false },
  nodes: { type: Array, default: () => [] },
  readonly: { type: Boolean, default: false },
})
const emit = defineEmits(['update:modelValue', 'change', 'save'])

// 界面上的虚拟根名（根不可改名/删除，用户 22:45 第 3 点）
const rootName = ROOT_NAME

const TYPE_OPTIONS = [
  { value: 'string', label: 'string' },
  { value: 'int', label: 'int' },
  { value: 'float', label: 'float' },
  { value: 'decimal', label: 'decimal' },
  { value: 'bool', label: 'bool' },
  { value: 'date', label: 'date' },
  { value: 'datetime', label: 'datetime' },
  { value: 'object', label: 'object（对象/组）' },
  { value: 'list', label: 'list（列表/数组）' },
]

const canvasRef = ref(null)
const selKey = ref('')
const notice = ref('')
const nameError = ref('')
// 未保存改动（用户 23:29 第 2 点）：只有为真时「保存」可点，关闭前要确认
const dirty = ref(false)

const open = computed({
  get: () => props.modelValue,
  set: (v) => emit('update:modelValue', v),
})

const total = computed(() => countNodes(props.nodes))

function locate(key, list = props.nodes, parent = null) {
  for (let i = 0; i < (list || []).length; i += 1) {
    const node = list[i]
    if (!node) continue
    if (node.key === key) return { node, list, index: i, parent }
    const hit = locate(key, node.children, node)
    if (hit) return hit
  }
  return null
}

const current = computed(() => (selKey.value ? locate(selKey.value) : null))
// 虚拟根被选中：只读展示，不能改名/删除（用户 22:45 第 3 点）
const rootSelected = computed(() => selKey.value === ROOT_KEY)
const currentPath = computed(() => current.value?.node?.path || '')
// 可读路径按 0 基展示（items[1].sku → $.items.0.sku），落库 path 不变
const currentReadable = computed(() => displayPath(currentPath.value))
const currentFlat = computed(() => (currentPath.value ? flattenName(currentPath.value) : ''))

const draft = ref({ name: '', business_name: '', sample: '', type: 'string', nullable: true })

watch(
  () => current.value?.node?.key,
  () => {
    const node = current.value?.node
    draft.value = {
      name: node?.name || '',
      business_name: node?.business_name || '',
      sample: node?.sample || '',
      type: node?.type || 'string',
      nullable: node?.nullable !== false,
    }
    nameError.value = ''
    notice.value = ''
  }
)

function touched(message = '') {
  recomputePaths(props.nodes)
  const issues = nameIssues(props.nodes)
  notice.value = message || (issues.length ? `${issues.length} 处字段名待修：${issues[0].path || issues[0].reason}` : '')
  dirty.value = true
  emit('change')
}

/** 把某个 path 的节点选中，用于「校验失败定位到具体节点」 */
function focusPath(path) {
  const hit = path ? locateByPath(props.nodes, path) : null
  if (hit) selKey.value = hit.key
  return Boolean(hit)
}

/** 还没有名字的节点（path 为空，按 path 找不到时用它定位） */
function firstUnnamed(list) {
  for (const node of Array.isArray(list) ? list : []) {
    if (!node) continue
    if (node.kind !== 'elem' && !node.name) return node
    const hit = firstUnnamed(node.children)
    if (hit) return hit
  }
  return null
}

function locateByPath(list, path, parentPath = '') {
  if (!path) return firstUnnamed(list)
  for (const node of Array.isArray(list) ? list : []) {
    if (!node) continue
    const here = node.path || (parentPath ? `${parentPath}.${node.name || ''}` : node.name || '')
    if (here === path) return node
    const hit = locateByPath(node.children, path, here)
    if (hit) return hit
  }
  return null
}

/**
 * 底部「保存」（用户 23:29 第 2 点）：校验通过才写回草稿，失败定位到节点/路径且不清空编辑。
 */
function save() {
  if (props.readonly) return
  recomputePaths(props.nodes)
  const issues = nameIssues(props.nodes)
  if (issues.length) {
    const first = issues[0]
    focusPath(first.path)
    nameError.value = `${first.path || '(未命名)'}：${first.reason}`
    notice.value = `有 ${issues.length} 处字段名需要先修：${first.path || '(未命名)'}（${first.reason}）`
    return
  }
  nameError.value = ''
  emit('save')
  dirty.value = false
  notice.value = '结构已保存到草稿'
}

/** 有未保存改动时的统一确认（底部按钮与遮罩/Esc 共用一条文案） */
function confirmDiscard() {
  return ElMessageBox.confirm('有未保存的结构改动，关闭会丢失这些修改。', '关闭结构树？', {
    type: 'warning',
    confirmButtonText: '放弃改动',
    cancelButtonText: '继续编辑',
  })
}

/**
 * 关闭前拦一次：有未保存改动就确认（用户 23:29 第 2 点）。
 * 遮罩、Esc 由 drawer 的 before-close 触发；底部「关闭」是编程式关闭，不经过 before-close，
 * 所以走 requestClose()，两条路径共用 confirmDiscard()，任何入口都不会静默丢改动。
 */
function onBeforeClose(done) {
  if (!dirty.value) {
    done()
    return
  }
  confirmDiscard()
    .then(() => {
      dirty.value = false
      done()
    })
    .catch(() => {})
}

function requestClose() {
  if (!dirty.value) {
    close()
    return
  }
  confirmDiscard()
    .then(() => {
      dirty.value = false
      close()
    })
    .catch(() => {})
}

function selectNode(key) {
  selKey.value = key
}

function close() {
  open.value = false
}

function fit() {
  canvasRef.value?.fit()
}

function ensureRoots() {
  return props.nodes
}

function newFieldNode(name = 'field') {
  const used = siblingNames(props.nodes)
  return {
    key: `ft_local_${Date.now()}_${Math.round(Math.random() * 1000)}`,
    name: uniqueSiblingName(name, used),
    business_name: '',
    sample: '',
    type: 'string',
    nullable: true,
    path: name,
    kind: 'field',
    children: [],
  }
}

function addRoot() {
  if (props.readonly) return
  const node = newFieldNode('field')
  ensureRoots().push(node)
  touched()
  selKey.value = node.key
  nextTick(() => fit())
}

function addSibling() {
  if (props.readonly) return
  const hit = current.value
  if (!hit) return addRoot()
  const used = siblingNames(hit.list)
  const node = newFieldNode(`${hit.node.name || 'field'}`)
  node.name = uniqueSiblingName(`${hit.node.name || 'field'}`, used)
  hit.list.splice(hit.index + 1, 0, node)
  touched(`已添加同级字段 ${node.name}`)
  selKey.value = node.key
}

function addChild() {
  if (props.readonly) return
  const hit = current.value
  if (!hit) return addRoot()
  const node = hit.node
  if (!Array.isArray(node.children)) node.children = []
  if (!node.children.length) {
    // 标量节点加子节点时升级为对象组，否则树结构无法表达
    node.type = 'object'
    node.kind = 'group'
  }
  const used = siblingNames(node.children)
  const child = {
    key: `ft_local_${Date.now()}_${Math.round(Math.random() * 1000)}`,
    name: uniqueSiblingName('field', used),
    business_name: '',
    sample: '',
    type: 'string',
    nullable: true,
    path: '',
    kind: 'field',
    children: [],
  }
  node.children.push(child)
  touched(`已在 ${node.name || '节点'} 下添加子字段`)
  selKey.value = child.key
  nextTick(() => fit())
}

function removeNode() {
  if (props.readonly) return
  const hit = current.value
  if (!hit) return
  hit.list.splice(hit.index, 1)
  selKey.value = ''
  touched(`已删除 ${hit.node.name || '字段'}`)
  nextTick(() => fit())
}

function commitName() {
  if (props.readonly) return
  const hit = current.value
  if (!hit) return
  const raw = String(draft.value.name || '').trim()
  if (!raw) {
    nameError.value = '字段名不能为空'
    return
  }
  if (!FIELD_NAME_RE.test(raw)) {
    nameError.value = '字段名需匹配 ^[A-Za-z_][A-Za-z0-9_]{0,63}$'
    return
  }
  nameError.value = ''
  const used = siblingNames(hit.list, hit.node)
  const finalName = used.has(raw) ? uniqueSiblingName(raw, used) : raw
  hit.node.name = finalName
  draft.value.name = finalName
  touched(used.has(raw) ? `同级已存在 ${raw}，已自动改为 ${finalName}` : '')
}

function commitMeta() {
  if (props.readonly) return
  const hit = current.value
  if (!hit) return
  hit.node.business_name = draft.value.business_name || ''
  hit.node.sample = draft.value.sample || ''
  hit.node.nullable = draft.value.nullable !== false
  const type = draft.value.type || 'string'
  hit.node.type = type
  if (type === 'object') hit.node.kind = 'group'
  else if (type === 'list') hit.node.kind = 'list'
  else if (hit.node.kind !== 'elem') hit.node.kind = Array.isArray(hit.node.children) && hit.node.children.length ? 'group' : 'field'
  touched()
}

// 抽屉动画结束后再量一次尺寸并重排：关闭期间容器宽高为 0，
// 只在打开瞬间 fit 会把整棵树推到视野外，表现为「关掉再开有些线没了」（用户 23:13 第 2 点）。
function onOpened() {
  nextTick(() => {
    fit()
    // 抽屉过渡完成后尺寸才稳定，再补一次，保证边和节点同一套坐标
    requestAnimationFrame(() => fit())
  })
}

watch(open, (v) => {
  if (v) nextTick(() => fit())
})

defineExpose({ fit, selectNode })
</script>

<template>
  <el-drawer
    v-model="open"
    class="ft-drawer"
    size="min(1600px, 96vw)"
    :with-header="false"
    :before-close="onBeforeClose"
    @opened="onOpened"
    :close-on-click-modal="false"
    :close-on-press-escape="!readonly"
  >
    <div class="ft-shell">
      <header class="ft-head">
        <div class="ft-head-title">
          结构定义 · 结构树
          <span class="ft-head-sub">{{ total }} 个字段 · 根 {{ rootName }}</span>
        </div>
        <div class="ft-head-actions">
          <el-button size="small" text data-testid="ft-close" @click="requestClose">关闭</el-button>
        </div>
      </header>
      <p v-if="notice" class="ft-notice">{{ notice }}</p>
      <div class="ft-body">
        <div class="ft-stage">
          <FieldTreeCanvas ref="canvasRef" :nodes="nodes" :selected-key="selKey" with-root @select="selectNode" />
        </div>
        <aside class="ft-side">
          <div class="ft-side-head">
            节点属性
            <span class="ft-side-hint">{{ current ? '已选中' : '点画布上的节点' }}</span>
          </div>
          <template v-if="current">
            <label class="ft-field">
              <span class="ft-label">字段名</span>
              <el-input
                v-model="draft.name"
                size="small"
                :disabled="readonly || current.node.kind === 'elem'"
                maxlength="64"
                @change="commitName"
                @blur="commitName"
              />
            </label>
            <p v-if="nameError" class="ft-error">{{ nameError }}</p>
            <label class="ft-field">
              <span class="ft-label">业务含义</span>
              <el-input v-model="draft.business_name" size="small" :disabled="readonly" @change="commitMeta" />
            </label>
            <label class="ft-field">
              <span class="ft-label">字段样例</span>
              <el-input
                v-model="draft.sample"
                size="small"
                :disabled="readonly"
                maxlength="200"
                placeholder="示例值（仅说明，不参与校验）"
                @change="commitMeta"
              />
            </label>
            <label class="ft-field">
              <span class="ft-label">类型</span>
              <el-select v-model="draft.type" size="small" :disabled="readonly" @change="commitMeta">
                <el-option v-for="opt in TYPE_OPTIONS" :key="opt.value" :label="opt.label" :value="opt.value" />
              </el-select>
            </label>
            <label class="ft-field ft-field-inline">
              <span class="ft-label">可空</span>
              <el-switch v-model="draft.nullable" :disabled="readonly" @change="commitMeta" />
            </label>
            <div class="ft-field">
              <span class="ft-label">可读路径</span>
              <div class="ft-readonly mono">{{ currentReadable }}</div>
            </div>
            <div class="ft-field">
              <span class="ft-label">展平名</span>
              <div class="ft-readonly mono">{{ currentFlat || '—' }}</div>
            </div>
            <div class="ft-side-actions" role="toolbar" aria-label="节点操作">
              <button type="button" class="ft-tool" :disabled="readonly" @click="addChild">
                <span class="ft-tool-icon" aria-hidden="true">+</span>子字段
              </button>
              <button
                type="button"
                class="ft-tool"
                :disabled="readonly || current.node.kind === 'elem'"
                @click="addSibling"
              >
                <span class="ft-tool-icon" aria-hidden="true">+</span>同级
              </button>
              <button type="button" class="ft-tool ft-tool-danger" :disabled="readonly" @click="removeNode">
                <span class="ft-tool-icon" aria-hidden="true">🗑</span>删除
              </button>
            </div>
          </template>
          <template v-else-if="rootSelected">
            <div class="ft-field">
              <span class="ft-label">根节点</span>
              <div class="ft-readonly mono">{{ rootName }}</div>
            </div>
            <p class="ft-side-empty">
              根 {{ rootName }} 固定不可改名、删除或拖动；它只表达层级，不写进 spec.fields。字段与列都挂在根下。
            </p>
            <div class="ft-side-actions" role="toolbar" aria-label="根节点操作">
              <button type="button" class="ft-tool" :disabled="readonly" @click="addRoot">
                <span class="ft-tool-icon" aria-hidden="true">+</span>根字段
              </button>
            </div>
          </template>
          <p v-else class="ft-side-empty">在左侧画布点选一个节点后，可改名、改类型、加子节点或删除。</p>
          <p class="ft-warn">对象、列表（tuple / sequence）与合法嵌套都可以编辑、保存草稿并提交；结构是否可用以保存时的后端校验为准，问题会定位到具体字段与路径。</p>
        </aside>
      </div>
      <footer class="ft-foot">
        <span class="ft-foot-hint">{{ dirty ? '有未保存的改动' : '已保存到草稿' }}</span>
        <div class="ft-foot-actions">
          <el-button size="small" data-testid="ft-fit" @click="fit">适应画布</el-button>
          <el-button size="small" type="primary" :disabled="readonly || !dirty" @click="save">保存</el-button>
        </div>
      </footer>
    </div>
  </el-drawer>
</template>
