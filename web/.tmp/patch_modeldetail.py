# -*- coding: utf-8 -*-
"""一次性补丁：ModelDetail.vue 迁移到七类节点闭集（主干/旁路）+ 连线前置校验。"""
import io, sys

P = r'C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod\ModelDetail.vue'
s = io.open(P, encoding='utf-8').read()
edits = []

def rep(old, new, n=1):
    edits.append((old, new, n))

# ── 1. selType computed ────────────────────────────────────────────────
rep(
"const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)\n",
"const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)\n"
"// 面板分支一律走归一化后的类型：旧模型的 source/schema/transform/... 也落到新面板上\n"
"const selType = computed(() => normalizeNodeType(selected.value?.type) || '')\n"
)

# ── 2. 面板 v-if 按 selType 判断 ───────────────────────────────────────
rep('v-if="selected.type === \'start\'"', 'v-if="selType === \'start\'"')
rep('v-if="selected.type === \'source\'"', 'v-if="selType === \'input\'"')
rep('v-if="selected.type === \'transform\'"', 'v-if="selType === \'operator\'"')
rep('v-if="selected.type === \'schema\'"', 'v-if="selType === \'vtable\'"')

# ── 3. 面板小标题/注释文案 ─────────────────────────────────────────────
rep('<!-- 输入数据节点 -->', '<!-- 输入节点 -->')
rep('<div class="panel-sec-title">输入数据</div>', '<div class="panel-sec-title">输入</div>')
rep('<!-- 转换节点（算子） -->', '<!-- 算子节点 -->')
rep('<!-- 字段 / 虚拟 TABLE 节点 -->', '<!-- 虚拟表节点 -->')

# ── 4. 算子面板末尾追加「分支端口（历史模型）」 ─────────────────────────
rep(
'              <el-button v-if="canWrite" size="small" class="mt8" @click="addBinding">添加参数绑定</el-button>\n'
'            </div>\n',
'              <el-button v-if="canWrite" size="small" class="mt8" @click="addBinding">添加参数绑定</el-button>\n'
'\n'
'              <div class="panel-sec-title mt12">分支端口（历史模型）</div>\n'
'              <div class="panel-hint">\n'
'                七类闭集里没有独立的分支节点，老模型里的分支端口仍然读得到、也还能改；新图直接用一个算子加多条出边表达分派。\n'
'              </div>\n'
'              <div v-for="(p, i) in branchPorts" :key="i" class="field-row">\n'
'                <el-input v-model="p.name" size="small" class="grow" placeholder="端口名" :disabled="!canWrite" @change="applyBranches" />\n'
'                <el-button v-if="canWrite" link size="small" @click="removeBranchPort(i)">移除</el-button>\n'
'              </div>\n'
'              <div v-if="!branchPorts.length" class="panel-hint">还没有分支端口。</div>\n'
'              <el-button v-if="canWrite" size="small" class="mt8" @click="addBranchPort">添加分支端口</el-button>\n'
'            </div>\n'
)

# ── 5. 结构/分支/输出面板 → 输出 / 结束 / 资源（旁路） ────────────────────
old_tail = '''            <!-- 结构 / 分支 / 输出 -->
            <div v-if="selected.type === 'structure' || selected.type === 'router' || selected.type === 'sink'" class="panel-sec">
              <div class="panel-sec-title">{{ nodeTypeLabel(selected.type) }}</div>
              <div class="panel-hint">{{ typeHint(selected.type) }}</div>
              <div v-if="selected.type === 'router'" class="field-line">
                <span class="field-label">分支端口</span>
                <div class="grow">
                  <div v-for="(p, i) in branchPorts" :key="i" class="field-row">
                    <el-input v-model="p.name" size="small" class="grow" placeholder="端口名" :disabled="!canWrite" @change="applyBranches" />
                    <el-button v-if="canWrite" link size="small" @click="removeBranchPort(i)">移除</el-button>
                  </div>
                  <el-button v-if="canWrite" size="small" class="mt8" @click="addBranchPort">添加分支端口</el-button>
                  <div class="panel-hint">连线的端口名要和这里的名字一致，否则保存会被校验拦下。</div>
                </div>
              </div>
              <div v-if="selected.type === 'sink'" class="panel-hint">
                输出节点的结构（<span class="mono">spec.fields</span>）就是最终产出的列；下游没有别的节点时，模型产出的就是这些字段。
              </div>
            </div>
'''
new_tail = '''            <!-- 输出 / 结束 / 资源（旁路） -->
            <div v-if="selType === 'output' || selType === 'end' || selType === 'resource'" class="panel-sec">
              <div class="panel-sec-title">{{ nodeTypeLabel(selected.type) }}</div>
              <div class="panel-hint">{{ typeHint(selected.type) }}</div>

              <template v-if="selType === 'output'">
                <div class="panel-hint">
                  输出节点的结构（<span class="mono">spec.fields</span>）就是最终产出的列；下游接结束节点，模型产出的就是这些字段。
                </div>
              </template>

              <template v-if="selType === 'resource'">
                <div class="field-line">
                  <span class="field-label">资源身份</span>
                  <el-input
                    :model-value="String(selected.spec?.resource_id || '')"
                    size="small"
                    class="grow"
                    placeholder="被引用资源的编号"
                    :disabled="!canWrite"
                    @change="applyResourceIdentity('resource_id', $event)"
                  />
                </div>
                <div class="field-line">
                  <span class="field-label">不可变版本</span>
                  <el-input
                    :model-value="String(selected.spec?.resource_version || '')"
                    size="small"
                    class="grow"
                    placeholder="资源版本号或内容指纹"
                    :disabled="!canWrite"
                    @change="applyResourceIdentity('resource_version', $event)"
                  />
                </div>
                <div class="field-line">
                  <span class="field-label">本层别名</span>
                  <el-input
                    :model-value="String(selected.spec?.alias || '')"
                    size="small"
                    class="grow"
                    placeholder="在这张图里引用它用的名字"
                    :disabled="!canWrite"
                    @change="applyResourceIdentity('alias', $event)"
                  />
                </div>
                <div class="panel-hint">
                  资源节点是旁路：开始节点给每个资源各引一条边，资源再各接一条边到虚拟表；资源只声明身份与不可变版本，图上不改它的内容。
                </div>
                <div class="panel-hint">
                  上面三个键写进 <span class="mono">spec.resource_id</span> / <span class="mono">spec.resource_version</span> /
                  <span class="mono">spec.alias</span>，字段形状待后端最终确认。
                </div>
              </template>
            </div>
'''
rep(old_tail, new_tail)

# ── 6. paletteGroups → 主干 / 算子分类 / 旁路 ───────────────────────────
old_pal = '''// ── 左侧节点选择树的数据：固定入口 / 算子（按后端受控分类）/ 结构 / 输出 ──
// 算子分组来自 GET /operators/categories 的中文分类名；分类接口不可用时退化成一组「全部算子」。
const operatorGroups = ref([])
const paletteGroups = computed(() => [
  {
    group: '入口',
    items: [
      { key: 'entry_start', label: '开始', type: 'start', hint: '整个任务的入口，一个模型放一个' },
      { key: 'entry_source', label: '输入数据', type: 'source', hint: '一张来源表，右侧可上传 .json 测试数据' },
    ],
  },
  ...operatorGroups.value,
  {
    group: '结构',
    items: [
      { key: 'struct_schema', label: '虚拟 TABLE', type: 'schema', hint: '定义逻辑表的字段、类型与清洗方式' },
      {
        key: 'struct_resource',
        label: '资源 / 结构',
        type: 'structure',
        hint: '承载资源类节点；后端类型闭集里暂无资源节点，先按结构节点保存',
      },
    ],
  },
  {
    group: '输出',
    items: [
      { key: 'out_router', label: '分支', type: 'router', hint: '按分支端口把上游数据分派到不同下游' },
      { key: 'out_sink', label: '输出', type: 'sink', hint: '模型的最终产出' },
    ],
  },
])
'''
new_pal = '''// ── 左侧节点选择树：主干（开始 → 输入 → 虚拟表 → 算子 → 输出 → 结束）+ 旁路（资源）──
// 算子分组来自 GET /operators/categories 的中文分类名；分类接口不可用时退化成一组「全部算子」。
// 主干与旁路各自成组，算子按受控分类插在两者之间（算子属于主干）。
const operatorGroups = ref([])
const paletteGroups = computed(() => [
  {
    group: '主干',
    items: [
      { key: 'main_start', label: '开始', type: 'start', hint: '整个模型的入口，一个模型只放一个' },
      { key: 'main_input', label: '输入', type: 'input', hint: '一张来源表，右侧可上传 .json 测试数据；主干上只放一个' },
      { key: 'main_vtable', label: '虚拟表', type: 'vtable', hint: '定义逻辑表的字段、类型与清洗方式；输入与资源都接到它' },
      { key: 'main_output', label: '输出', type: 'output', hint: '模型的最终产出' },
      { key: 'main_end', label: '结束', type: 'end', hint: '整个模型的终点，一个模型只放一个' },
    ],
  },
  ...operatorGroups.value,
  {
    group: '旁路',
    items: [
      {
        key: 'side_resource',
        label: '资源',
        type: 'resource',
        hint: '声明引用的资源身份与不可变版本，各接一条边到虚拟表',
      },
    ],
  },
])
'''
rep(old_pal, new_pal)

# ── 7. NODE_DEFAULT_TITLES + 单点类型表 ────────────────────────────────
old_titles = '''const NODE_DEFAULT_TITLES = {
  start: '开始',
  source: '输入数据',
  structure: '结构',
  router: '分支',
  schema: '虚拟 TABLE',
  transform: '新节点',
  sink: '输出',
}
'''
new_titles = '''const NODE_DEFAULT_TITLES = {
  start: '开始',
  input: '输入',
  resource: '资源',
  vtable: '虚拟 TABLE',
  operator: '算子',
  output: '输出',
  end: '结束',
}

// 单点类型：一个模型只允许一个（对齐后端 _structure_problems 的第一条：start/input/end 各至多 1 个）
const SINGLETON_TYPES = { start: '开始', input: '输入', end: '结束' }
'''
rep(old_titles, new_titles)

# ── 8. addNode：默认算子 + 归一化 + 单点拦截 ───────────────────────────
rep(
"""  let type = 'transform'
  let title = ''""",
"""  let type = 'operator'
  let title = ''"""
)
rep(
"""  if (explicitType && NODE_TYPES.some((t) => t.value === explicitType)) {
    type = explicitType
  } else if (explicitType) {
    // 后端节点类型是固定七类，闭集外的一律不落库：拒绝并提示，别让服务端保存时才报错
    ElMessage.warning(`「${explicitType}」不是可用的节点类型，已经按普通转换节点放置。`)
  }
""",
"""  if (explicitType) {
    const norm = normalizeNodeType(explicitType)
    if (norm) type = norm
    else {
      // 后端节点类型是固定七类，闭集外的一律不落库：提示后按算子放置，别让服务端保存时才报错
      ElMessage.warning(`「${explicitType}」不是可用的节点类型，已经按算子节点放置。`)
    }
  }
  // 开始 / 输入 / 结束是单点类型：已经有了就不再放第二个，省得保存时才被后端拦下
  if (SINGLETON_TYPES[type] && nodes.value.some((n) => normalizeNodeType(n.type) === type)) {
    ElMessage.warning(`「${SINGLETON_TYPES[type]}」节点一个模型只能有一个，用图上已经有的那个就够了`)
    return
  }
"""
)

# ── 9. connectNodes：连线前拦不合规与回边 ─────────────────────────────
rep(
"""  if (edges.value.some((e) => e.from === from && e.to === to)) {
    ElMessage.warning('这两个节点之间已经有一条线了')
    return
  }
  edges.value.push({ id: newId('e'), from, to, label: '' })
  dirty.value = true
}""",
"""  if (edges.value.some((e) => e.from === from && e.to === to)) {
    ElMessage.warning('这两个节点之间已经有一条线了')
    return
  }
  const fromType = nodes.value.find((n) => n.id === from)?.type
  const toType = nodes.value.find((n) => n.id === to)?.type
  const problem = connectProblem(fromType, toType, from, to)
  if (problem) {
    ElMessage.warning(problem)
    return
  }
  if (wouldCreateCycle(edges.value, from, to)) {
    ElMessage.warning('这条线会让流程绕回去（成环）；模型里不允许回边，请连到下游节点')
    return
  }
  edges.value.push({ id: newId('e'), from, to, label: '' })
  dirty.value = true
}"""
)

# ── 10. setNodeType：归一化 + 单点拦截 + 同步默认标题/面板 ─────────────
rep(
"""function setNodeType(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  node.type = value
  dirty.value = true
}""",
"""function setNodeType(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const next = normalizeNodeType(value)
  if (!next) return
  if (SINGLETON_TYPES[next] && nodes.value.some((n) => n.id !== node.id && normalizeNodeType(n.type) === next)) {
    ElMessage.warning(`「${SINGLETON_TYPES[next]}」节点一个模型只能有一个`)
    return
  }
  node.type = next
  // 标题还是默认名（或者还没填）时，跟着类型换一个默认名，免得图上写着旧语义
  if (!node.title || Object.values(NODE_DEFAULT_TITLES).includes(String(node.title))) {
    node.title = NODE_DEFAULT_TITLES[next] || node.title
  }
  syncPanelState()
  dirty.value = true
}"""
)

# ── 11. loadModel：读进来就归一化，保存绝不写回旧名 ─────────────────────
rep(
"    nodes.value = Array.isArray(data?.nodes) ? data.nodes.map((n) => ({ ...n })) : []\n",
"    // 老模型可能还是 source/structure/schema/transform/router/sink：读进来就归一化成七类，\n"
"    // 这样渲染和保存请求（saveDraft 直接透传 nodes）都不会再出现旧类型名\n"
"    nodes.value = Array.isArray(data?.nodes)\n"
"      ? data.nodes.map((n) => ({ ...n, type: normalizeNodeType(n?.type) || 'operator' }))\n"
"      : []\n"
)

# ── 12. 算子节点树条目：transform → operator ───────────────────────────
rep(
"""      label: String(row.name || op),
      type: 'transform',""",
"""      label: String(row.name || op),
      type: 'operator',"""
)

# ── 13. syncPanelState 的 start 判断归一化 ─────────────────────────────
rep("  if (node?.type === 'start') {", "  if (normalizeNodeType(node?.type) === 'start') {")

# ── 14. 资源节点 spec 写入函数（放在 applyBranches 之前） ───────────────
rep(
"""function applyBranches() {""",
"""// 资源节点：spec 里的三个键（形状待后端最终确认；后端 spec 未定时按这三个键实现）
const RESOURCE_KEYS = ['resource_id', 'resource_version', 'alias']
function applyResourceIdentity(key, value) {
  const node = selected.value
  if (!canWrite.value || !node || !RESOURCE_KEYS.includes(key)) return
  const spec = specOf(node)
  const text = String(value ?? '').trim()
  if (text) spec[key] = text
  else delete spec[key]
  dirty.value = true
}

function applyBranches() {"""
)

# ── 15. 画布自查：问题清单 + hasEnd ────────────────────────────────────
rep(
"""const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)
// 面板分支一律走归一化后的类型：旧模型的 source/schema/transform/... 也落到新面板上
const selType = computed(() => normalizeNodeType(selected.value?.type) || '')
""",
"""const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)
// 面板分支一律走归一化后的类型：旧模型的 source/schema/transform/... 也落到新面板上
const selType = computed(() => normalizeNodeType(selected.value?.type) || '')
// 保存前自查：与后端 model.invalid_graph 的几条不变量同源，直接给中文原因
const canvasProblems = computed(() => (canWrite.value ? graphProblems(nodes.value, edges.value) : []))
// 结束节点缺失不自动补，只提示（由人决定终点在哪）
const hasEnd = computed(() => nodes.value.some((n) => normalizeNodeType(n.type) === 'end'))
"""
)

# ── 16. 画布上方渲染自查清单 ───────────────────────────────────────────
rep(
"""      <div class="wb-body">
        <div class="wb-canvas">""",
"""      <div v-if="canvasProblems.length" class="wb-problems">
        <div class="small">保存前先处理这些（后端也按同样规则校验）：</div>
        <ul>
          <li v-for="(p, i) in canvasProblems" :key="i">{{ p }}</li>
        </ul>
      </div>
      <div class="wb-body">
        <div class="wb-canvas">"""
)

bad = []
for old, new, n in edits:
    c = s.count(old)
    if c != n:
        bad.append((c, n, old[:80]))
        continue
    s = s.replace(old, new)

if bad:
    for c, n, head in bad:
        sys.stderr.write('MISMATCH count=%d expect=%d :: %r\n' % (c, n, head))
    sys.exit(1)

io.open(P, 'w', encoding='utf-8', newline='').write(s)
print('patched %d blocks' % len(edits))
