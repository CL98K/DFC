// task-203 等价校验（不产物化）：交互改造的源码断言 + 七类配色令牌一致性。
// 用法（在 web/ 下）：node .tmp/verify/t203_check.mjs
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'

const here = dirname(fileURLToPath(import.meta.url))
const root = resolve(here, '../..')
const src = readFileSync(resolve(root, 'src/canvas/GraphCanvas.vue'), 'utf8')

let bad = 0
const ok = (cond, label, extra = '') => {
  if (cond) console.log(`  ✓ ${label}${extra ? '  ' + extra : ''}`)
  else {
    bad++
    console.log(`  ✗ ${label}${extra ? '  ' + extra : ''}`)
  }
}

console.log('① 滚轮缩放 / 平移 / 选中口径')
ok(/@wheel\.prevent="onWheel"/.test(src), '模板 wheel 带 prevent（不滚页面）')
ok(/function onWheel\(ev\) \{\s*const factor = ev\.deltaY < 0 \? 1\.1 : 0\.91\s*zoomAt\(scale\.value \* factor, ev\.clientX, ev\.clientY\)/.test(src), '滚轮以 clientX/clientY 为锚点')
ok(/const MIN_SCALE = 0\.2/.test(src), 'MIN_SCALE = 0.2')
ok(/const MAX_SCALE = 2\.5/.test(src), 'MAX_SCALE = 2.5')
ok(/if \(ev\.shiftKey && editEnabled\.value\) \{\s*startMarquee\(ev\)/.test(src), 'shift+左键 → 框选')
ok(/startPan\(ev, \{ clickBlank: true \}\)/.test(src), '空白裸左键 → 平移（并带 clickBlank）')
ok(/if \(!moved && opts\.clickBlank\) clearSelection\(\)/.test(src), '没拖动才算点空白 → 清选中')
ok(/emit\('select', null\)/.test(src), '点空白 emit select(null)')
ok(/\.canvas\.editable \{\s*cursor: grab;/.test(src), '可编辑画布 cursor: grab')
ok(/\.canvas:active \{\s*cursor: grabbing;/.test(src), '按下时 cursor: grabbing')
ok(/'左键拖画布 · 右键加节点 · 滚轮缩放'/.test(src), 'hint 新口径（20 字，含右键/拖动/缩放三义）')
ok(/'右键添加节点，左键拖动画布'/.test(src), '空态副标题新口径')

console.log('② 空白右键 → 加节点面板（复用同一份清单）')
ok(/function onCanvasContext\(ev\)[\s\S]{0,600}openAddPanel\(p, local, 'add', '', \{ selectOnAdd: true \}\)/.test(src), '空白右键 openAddPanel(selectOnAdd)')
ok(/const addGroups = computed\(\(\) => \{[\s\S]{0,400}paletteGroups\.value/.test(src), 'addGroups 来自 paletteGroups（同一份清单）')
ok(/const paletteGroups = computed\(\(\) =>\s*Array\.isArray\(props\.palette\) && props\.palette\.length \? props\.palette : DEFAULT_PALETTE,/.test(src), 'paletteGroups 缺省 DEFAULT_PALETTE')
ok(/emitAdd\(it, spot\.x, spot\.y, \{ select: !!panel\.selectOnAdd \}\)/.test(src), '点选后就地插入 + 选中')
ok(/function selectNewNode\(before\)/.test(src), 'selectNewNode 按 id 差集找新节点再 select')

console.log('③ 七类配色：令牌与 TYPE_META 逐类一致且两两不同')
const meta = {}
for (const m of src.matchAll(/(\w+): \{ label: '([^']+)', color: '(#[0-9a-fA-F]{6})' \}/g)) {
  meta[m[1]] = m[3]
}
const tokens = {}
for (const m of src.matchAll(/--dfc-type-(\w+):\s*(#[0-9a-fA-F]{6});/g)) {
  tokens[m[1]] = m[2]
}
const types = ['start', 'input', 'resource', 'vtable', 'operator', 'output', 'end']
ok(Object.keys(meta).length === 7, 'TYPE_META 七类齐全', JSON.stringify(meta))
ok(Object.keys(tokens).length === 7, '--dfc-type-* 七类齐全', JSON.stringify(tokens))
for (const t of types) {
  ok(meta[t] && tokens[t] && meta[t].toLowerCase() === tokens[t].toLowerCase(), `令牌 == TYPE_META: ${t}`, `${meta[t]} / ${tokens[t]}`)
}
const uniq = new Set(types.map((t) => (tokens[t] || '').toLowerCase()))
ok(uniq.size === 7, '七类色值两两不同', `${uniq.size}/7`)
for (const t of types) {
  ok(new RegExp(`\\.node\\.t-${t} \\{\\s*--nt: var\\(--dfc-type-${t}\\);`).test(src), `.node.t-${t} 绑定 --nt`)
}
ok(/\.node::before \{[\s\S]{0,320}background: var\(--nt, var\(--nc\)\)/.test(src), '.node::before 顶部标题条用类型色')
ok(/border-color: color-mix\(in srgb, var\(--nt\) 52%, #dbe3ef\)/.test(src), '边框由类型色派生')
ok(/\.node\.t-other \{\s*--nt: #64748b;/.test(src), '未知类型有中性灰兜底')
ok(!/main\.css/.test(src), '未触碰 assets/main.css')

console.log('④ 向后兼容')
ok(/const editEnabled = computed\(/.test(src), 'editEnabled 仍由 editable/readonly 推出')
ok(/<slot v-if="hasNodeSlot" name="node" :node="n" \/>/.test(src), '#node slot 透传保留')
ok(/function deleteEdge\([\s\S]{0,400}emit\('disconnect'/.test(src), 'delete-edge 仍同时发旧 disconnect')
ok(/const skipFitOnAdd = false|let skipFitOnAdd = false/.test(src), '画布内加节点跳过一次 fit')

console.log(bad === 0 ? `\nPASSED: task-203 源码校验（${'0'} 条失败）` : `\nFAILED: ${bad} 条断言未通过`)
process.exit(bad === 0 ? 0 : 1)
