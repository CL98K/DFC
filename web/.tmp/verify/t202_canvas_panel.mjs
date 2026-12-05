/*
 * task-202 校验：画布标题行收敛 / 左栏默认展开 / 右栏「点谁显示谁」+ 输入信息 / 右栏自带收起
 *
 * 本机没有 playwright（web/package.json devDependencies 只有 @vitejs/plugin-vue + vite），
 * 所以四条断言走「从 .vue 切出真实函数 → 在 Node 里用桩环境执行」这条路，
 * 不是浏览器真机验证。断言的是源码里真正会跑的那段逻辑，不是复刻品。
 */
import fs from 'node:fs'
import path from 'node:path'

const ROOT = path.resolve(import.meta.dirname, '../..')
const VUE = path.join(ROOT, 'src/views/prod/ModelDetail.vue')
const HARNESS = path.join(ROOT, '.tmp/verify/_t202_harness.generated.mjs')

const src = fs.readFileSync(VUE, 'utf8')
const lines = src.split('\n')

let bad = 0
let total = 0
function ok(cond, name, extra) {
  total++
  if (cond) {
    console.log(`  PASS ${name}${extra ? ' → ' + extra : ''}`)
  } else {
    bad++
    console.log(`  FAIL ${name}${extra ? ' → ' + extra : ''}`)
  }
}

/* ---------- 切块工具：只认顶格声明的函数/常量，避免误切 ---------- */
function sliceFn(name) {
  const at = src.indexOf(`function ${name}(`)
  if (at < 0) throw new Error(`找不到函数 ${name}`)
  if (at !== 0 && src[at - 1] !== '\n') throw new Error(`函数 ${name} 不在行首`)
  const rows = src.slice(at).split('\n')
  const out = [rows[0]]
  for (let i = 1; i < rows.length; i++) {
    out.push(rows[i])
    if (rows[i] === '}') break
  }
  if (!out.length || out[out.length - 1] !== '}') throw new Error(`函数 ${name} 没有顶格收尾`)
  return out.join('\n')
}
function sliceConst(head, tail) {
  const at = src.indexOf(head)
  if (at < 0) throw new Error(`找不到常量块 ${head.slice(0, 40)}`)
  if (at !== 0 && src[at - 1] !== '\n') throw new Error(`常量块不在行首：${head.slice(0, 40)}`)
  const rows = src.slice(at).split('\n')
  const out = [rows[0]]
  for (let i = 1; i < rows.length; i++) {
    out.push(rows[i])
    if (rows[i] === tail) break
  }
  if (out[out.length - 1] !== tail) throw new Error(`常量块没有 ${tail} 收尾`)
  return out.join('\n')
}

const harness = `// 由 t202_canvas_panel.mjs 生成，跑完即删
import { computed, nextTick, ref } from 'vue'

const store = new Map()
const writes = []
globalThis.localStorage = {
  getItem: (k) => (store.has(k) ? store.get(k) : null),
  setItem: (k, v) => { writes.push([String(k), String(v)]); store.set(String(k), String(v)) },
}

const CANVAS_LS_LEFT = 'dfc.model.canvas.left'
const CANVAS_LS_RIGHT = 'dfc.model.canvas.right'

const canvas = ref(null)
let refitTimer = 0
${sliceFn('refitCanvas')}

${sliceFn('writeLsFlag')}
${sliceFn('readLsFlag')}

const leftCollapsed = ref(readLsFlag(CANVAS_LS_LEFT, false))
const rightCollapsed = ref(readLsFlag(CANVAS_LS_RIGHT, true))

${sliceFn('collapseRight')}

const selectedId = ref('')
const preview = ref(null)
const previewError = ref(null)
${sliceFn('onSelect')}

${sliceFn('specOf')}
const selected = ref(null)
const selType = ref('')
${sliceFn('declaredInputFields')}
${sliceFn('declaredInputOps')}
${sliceConst('const inputInfo = computed(() => {', '})')}

export {
  store, writes, canvas, refitTimer,
  leftCollapsed, rightCollapsed, selectedId, selected, selType,
  onSelect, collapseRight, refitCanvas, readLsFlag,
  inputInfo, declaredInputFields, declaredInputOps,
  CANVAS_LS_LEFT, CANVAS_LS_RIGHT,
}
`
fs.writeFileSync(HARNESS, harness, 'utf8')

const realSetTimeout = globalThis.setTimeout
const delays = []
globalThis.setTimeout = (fn, delay) => {
  delays.push(delay)
  return realSetTimeout(fn, 0)
}
function flush() {
  return new Promise((r) => realSetTimeout(r, 40))
}

let H
try {
  H = await import(`file://${HARNESS.replace(/\\/g, '/')}?t=${Date.now()}`)

  console.log('【断言 1】初始状态：左栏展开、右栏收起；有记录按记录走')
  ok(H.leftCollapsed.value === false, '无 localStorage 记录时 leftCollapsed = false（左侧节点树展开）')
  ok(H.rightCollapsed.value === true, '无 localStorage 记录时 rightCollapsed = true（右侧配置收起）')
  H.store.set(H.CANVAS_LS_LEFT, '1')
  H.store.set(H.CANVAS_LS_RIGHT, '0')
  ok(H.readLsFlag(H.CANVAS_LS_LEFT, false) === true, '左栏有记录 "1" → 收起（记住用户的折叠）')
  ok(H.readLsFlag(H.CANVAS_LS_RIGHT, true) === false, '右栏有记录 "0" → 展开（记住用户的展开）')
  H.store.delete(H.CANVAS_LS_LEFT)
  H.store.delete(H.CANVAS_LS_RIGHT)
  const lsKeys = (src.match(/'dfc\.model\.canvas\.[a-z]+'/g) || []).slice()
  ok(new Set(lsKeys).size === 2, 'localStorage 只有既有两个键，没有新增第二套', lsKeys.join(','))

  console.log('【断言 2】点节点：右栏出现（340px）且带「输入信息」')
  let fitCalls = 0
  H.canvas.value = { fit: () => { fitCalls++ } }
  const beforeWrites = H.writes.length
  delays.length = 0
  H.onSelect('n_1')
  await flush()
  ok(H.selectedId.value === 'n_1', 'onSelect 记下了选中节点')
  ok(H.rightCollapsed.value === false, '点中节点后 rightCollapsed 变 false（右栏出现）')
  ok(H.writes.length === beforeWrites, 'onSelect 不写 localStorage 偏好（只有点「收起」才是用户表态）')
  ok(fitCalls >= 1, '右栏展开后调用了 fit()', `fit 次数 ${fitCalls}`)
  ok(delays.includes(200), 'refitCanvas 用 200ms 延迟（等 160ms 宽度过渡走完）', `delays=${delays.join(',')}`)
  const wbPanelWidth = /\.wb-panel\s*\{[^}]*width:\s*340px/.test(src)
  const noRightZero = /\.wb-body\.no-right\s+\.wb-panel\s*\{[^}]*width:\s*0/.test(src)
  ok(wbPanelWidth, '样式里右栏展开宽度是 340px')
  ok(noRightZero, '样式里 .no-right 时右栏宽度收成 0')
  const panelTemplate = src.slice(src.indexOf('<aside class="wb-panel">'), src.indexOf('</aside>'))
  ok(panelTemplate.includes('inputInfo.rows'), '右栏模板渲染 inputInfo.rows')
  ok(panelTemplate.includes('该节点无输入声明'), '没有输入声明时如实显示「该节点无输入声明」')

  console.log('【断言 3】点「收起」：右栏消失（并记住偏好）')
  const writesBeforeCollapse = H.writes.length
  const fitBefore = fitCalls
  H.collapseRight()
  await flush()
  ok(H.rightCollapsed.value === true, 'collapseRight 之后 rightCollapsed 变 true（右栏消失）')
  const lastWrite = H.writes[H.writes.length - 1] || []
  ok(H.writes.length === writesBeforeCollapse + 1 && lastWrite[0] === H.CANVAS_LS_RIGHT && lastWrite[1] === '1',
    'collapseRight 写了右栏偏好 "1"', JSON.stringify(lastWrite))
  ok(fitCalls > fitBefore, '收起后也重新 fit 了一次', `${fitBefore} → ${fitCalls}`)

  console.log('【断言 4】再点节点：右栏复现')
  H.onSelect('n_2')
  await flush()
  ok(H.rightCollapsed.value === false, '再次点节点右栏复现')
  ok(H.selectedId.value === 'n_2', '选中切到新节点')

  console.log('【输入信息取数】只读 spec 里已声明的输入，不推断')
  H.selType.value = 'vtable'
  H.selected.value = { id: 't1', type: 'vtable', spec: { fields: [{ name: 'a', type: 'int', expr: '$x' }, { name: 'b' }] } }
  let info = H.inputInfo.value
  ok(info.source === 'spec.fields' && info.rows.length === 2, 'vtable 读 spec.fields', JSON.stringify(info.rows))
  ok(info.rows[0].name === 'a' && info.rows[0].type === 'int' && info.rows[0].note === '$x', 'vtable 字段名/类型/取值表达式逐项对上')
  ok(info.rows[1].type === '' && info.rows[1].note === '', '缺 type/expr 的字段如实留空，不补默认值')

  H.selType.value = 'input'
  H.selected.value = { id: 'i1', type: 'input', spec: { fields: { fields: [{ name: 'c', type: 'string' }] } } }
  info = H.inputInfo.value
  ok(info.rows.length === 1 && info.rows[0].name === 'c', 'input 也认 {fields:[...]} 包裹形状')

  H.selType.value = 'operator'
  H.selected.value = { id: 'o1', type: 'operator', spec: { ops: ['clean', { op: 'expr' }] } }
  info = H.inputInfo.value
  ok(info.source === 'spec.ops / spec.op + spec.params' && info.rows.length === 2, 'operator 读 spec.ops（字符串与对象两种写法）', JSON.stringify(info.rows))

  H.selType.value = 'operator'
  H.selected.value = { id: 'o2', type: 'operator', spec: { op: 'expr', params: ['a', 'b'] } }
  info = H.inputInfo.value
  ok(info.rows.length === 1 && info.rows[0].name === 'expr' && info.rows[0].note === '参数：a、b', 'operator 单个 spec.op + spec.params 参数名带上', JSON.stringify(info.rows))

  H.selType.value = 'resource'
  H.selected.value = { id: 'r1', type: 'resource', spec: { resource_id: 'res_9', resource_version: 'v3' } }
  info = H.inputInfo.value
  ok(info.rows.length === 1 && info.rows[0].name === 'res_9' && info.rows[0].note === 'v3', 'resource 读 spec.resource_id + resource_version')

  H.selType.value = 'start'
  H.selected.value = { id: 's1', type: 'start', spec: {} }
  info = H.inputInfo.value
  ok(info.rows.length === 0 && info.source === '', 'start 无输入声明 → 空列表 + 空来源（模板显示「该节点无输入声明」）')

  console.log('【标题行收敛】只留「无限画布」+ 全屏')
  const headBlock = src.slice(src.indexOf('<div class="wb-head"'), src.indexOf('</div>\n      </div>', src.indexOf('<div class="wb-head"')))
  ok(!headBlock.includes('toggleLeft') && !headBlock.includes('toggleRight') && !headBlock.includes('wb-toggle'),
    '卡头不再有左右栏折叠按钮')
  ok(!headBlock.includes('拖入节点 · 拉线相连'), '卡头提示文案已删')
  ok(headBlock.includes('无限画布'), '标题「无限画布」保留')
  ok(headBlock.includes('toggleCanvasFullscreen'), '「全屏」按钮保留')
  ok(/function readLsFlag\(key, fallback\)/.test(src), 'readLsFlag 收 fallback 形参（不再整体写死收起）')
  ok(!src.includes('function toggleLeft(') && !src.includes('function toggleRight('), 'toggleLeft / toggleRight 已删除，只留 collapseRight')

  console.log('【样式令牌】新类只用 --dfc-* 变量')
  const newClasses = ['.panel-node', '.in-rows', '.in-row', '.in-name', '.in-type', '.in-note', '.in-src']
  for (const cls of newClasses) {
    const at = src.indexOf(cls + ' {')
    ok(at > 0, `样式里有 ${cls}`)
    if (at > 0) {
      const rule = src.slice(at, src.indexOf('}', at))
      ok(!/#[0-9a-fA-F]{3,8}\b/.test(rule) && !/rgba?\(/.test(rule), `${cls} 不含硬编码颜色`, rule.replace(/\s+/g, ' ').slice(0, 80))
    }
  }
} finally {
  fs.rmSync(HARNESS, { force: true })
}

console.log('')
if (bad) {
  console.log(`FAILED: ${bad} / ${total} 条断言未通过`)
  process.exit(1)
}
console.log(`PASSED: task-202 画布标题行 / 左栏默认展开 / 右栏点谁显示谁 + 输入信息 / 右栏收起 —— ${total} 条断言`)
