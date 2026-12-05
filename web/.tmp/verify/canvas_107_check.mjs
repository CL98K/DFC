// task-107 的等价校验（不产物化；脚本不进 src）。
// 用法（在 web/ 下）：node .tmp/verify/canvas_107_check.mjs
//
// 对改动的 3 个 SFC 做 parse + compileScript + compileTemplate + compileStyle，
// 再断言：① 新增标识符确实进了 <script setup> bindings；② 模板里引用的新名字
// 没有掉进 _ctx.xxx（compileTemplate 对未定义标识符只会静默降级，不报错）。
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const here = dirname(fileURLToPath(import.meta.url))
const root = resolve(here, '../..')

const CASES = [
  {
    file: resolve(root, 'src/canvas/GraphCanvas.vue'),
    idents: [
      // task-107 新增/改动的脚本绑定
      'bbox',
      'miniView',
      'worldW',
      'worldH',
      'MIN_SCALE',
      'MAX_SCALE',
      'clampScale',
      // task-114：SNAP_OFFSET 平移技巧已根治删除，改成断言它不存在（见 noAbsent）
      'snapStep',
      'GRID_WORLD_PX',
      'MIN_GRID_PX',
      'canvasStyle',
      'fit',
      'onDragMove',
      // 新增 prop
      'paletteCollapsed',
    ],
    // 模板里引用、且必须解析成 setup 绑定（不能是 _ctx.*）的名字
    noCtx: ['bbox', 'miniView', 'paletteCollapsed', 'worldW', 'worldH', 'canvasStyle'],
    // task-114：根治后这套平移技巧必须彻底不存在
    // task-114：SNAP_OFFSET 平移技巧已根治删除
    // task-122 追加：一键排版（autoLayout）整条能力已下线，脚本里不许再有这个绑定
    absent: ['SNAP_OFFSET', 'autoLayout'],
  },
  {
    file: resolve(root, 'src/canvas/CanvasMinimap.vue'),
    idents: ['originX', 'originY', 'tx', 'ty', 'ox', 'oy', 'sc', 'toWorld'],
    noCtx: ['tx', 'ty', 'sc', 'list', 'view'],
  },
  {
    file: resolve(root, 'src/views/prod/ModelDetail.vue'),
    idents: [
      'canvasFullscreen',
      'leftCollapsed',
      'rightCollapsed',
      'toggleLeft',
      'toggleRight',
      'toggleCanvasFullscreen',
      'onCanvasKeydown',
      'refitCanvas',
      'readLsFlag',
      'writeLsFlag',
      'CANVAS_LS_LEFT',
      'CANVAS_LS_RIGHT',
      'canvasHeight',
    ],
    noCtx: [
      'canvasFullscreen',
      'leftCollapsed',
      'rightCollapsed',
      'toggleLeft',
      'toggleRight',
      'toggleCanvasFullscreen',
    ],
    // task-122：画布卡头的「自动排版」按钮与主干提示下线，只留画布右下角浮层
    absent: ['hasEnd', 'autoLayoutCanvas'],
  },
]

let bad = 0
for (const { file, idents, noCtx, absent: absentNames } of CASES) {
  const short = file.split(/[\\/]/).slice(-3).join('/')
  const src = readFileSync(file, 'utf8')
  const { descriptor, errors } = parse(src, { filename: file })
  if (errors.length) {
    bad++
    console.log(`✗ ${short} parse: ${errors.map((e) => e.message).join('; ')}`)
    continue
  }
  if (!descriptor.template || !descriptor.scriptSetup) {
    bad++
    console.log(`✗ ${short}: 缺少 <template> 或 <script setup>`)
    continue
  }
  const id = 'x' + Math.random().toString(36).slice(2, 8)
  const script = compileScript(descriptor, { id, inlineTemplate: false })
  const tpl = compileTemplate({
    source: descriptor.template.content,
    filename: file,
    id,
    scoped: descriptor.styles.some((s) => s.scoped),
    compilerOptions: { bindingMetadata: script.bindings },
  })
  if (tpl.errors.length) {
    bad++
    console.log(`✗ ${short} template: ${tpl.errors.map((e) => e.message || e).join('; ')}`)
    continue
  }
  let styleErr = ''
  for (const s of descriptor.styles) {
    const r = compileStyle({ source: s.content, filename: file, id, scoped: s.scoped })
    if (r.errors.length) styleErr += r.errors.map((e) => e.message).join('; ')
  }
  if (styleErr) {
    bad++
    console.log(`✗ ${short} style: ${styleErr}`)
    continue
  }

  const bindings = script.bindings || {}
  const absent = idents.filter((name) => !(name in bindings))
  if (absent.length) {
    bad++
    console.log(`✗ ${short}: <script setup> 里没有这些绑定 → ${absent.join(', ')}`)
    continue
  }

  const leaked = (noCtx || []).filter((name) => tpl.code.includes(`_ctx.${name}`))
  if (leaked.length) {
    bad++
    console.log(`✗ ${short}: 模板标识符掉进了 _ctx（未在 setup 中声明）→ ${leaked.join(', ')}`)
    continue
  }

  const stillThere = (absentNames || []).filter((name) => name in bindings)
  if (stillThere.length) {
    bad++
    console.log(`✗ ${short}: 这些绑定本该已删除 → ${stillThere.join(', ')}`)
    continue
  }

  const lines = src.split('\n').length
  console.log(
    `✓ ${short}  lines=${lines} script(${Object.keys(bindings).length} bindings) ` +
      `+ template(${tpl.code.length}B) + style(${descriptor.styles.length} block) ` +
      `+ idents(${idents.length}) + absent(${(absentNames || []).length}) + noCtx(${(noCtx || []).length}) 全部就位`,
  )
}
/* ---------- task-122：源码级标记（模板里删掉的东西用 bindings 断言不出来） ---------- */
const mdSrc = readFileSync(resolve(root, 'src/views/prod/ModelDetail.vue'), 'utf8')
const gcSrc = readFileSync(resolve(root, 'src/canvas/GraphCanvas.vue'), 'utf8')
const npSrc = readFileSync(resolve(root, 'src/canvas/NodePalette.vue'), 'utf8')
const SRC_RULES = [
  { name: 'ModelDetail 标题已改为「无限画布」', ok: mdSrc.includes('无限画布') },
  { name: 'ModelDetail 不再出现「模型画布」', ok: !mdSrc.includes('模型画布') },
  { name: 'ModelDetail 卡头四个按钮已删（无 canvas?.zoomBy / canvas?.fit 调用）', ok: !mdSrc.includes('canvas?.zoomBy(') && !mdSrc.includes('canvas?.fit()') },
  { name: 'ModelDetail 主干提示 + 结构检查面板已删', ok: !mdSrc.includes('主干需') && !mdSrc.includes('wb-problems') },
  { name: 'ModelDetail 不再预选节点（无 nodes.value[0] 兜底）', ok: !mdSrc.includes('nodes.value[0]') },
  { name: 'readLsFlag 无已保存偏好时默认收起', ok: mdSrc.includes('if (saved === null) return true') },
  { name: 'GraphCanvas 空态主干提示已删（无 ge-path / 主干需）', ok: !gcSrc.includes('ge-path') && !gcSrc.includes('主干需') },
  // task-122 追加裁决：一键排版 = autoLayout 能力的三个入口（卡头按钮已删、浮层按钮、节点树 ⌗）全部下线
  { name: 'GraphCanvas 源码不含 autoLayout / auto-layout（浮层按钮 + expose + 监听 + 函数全删）', ok: !gcSrc.includes('autoLayout') && !gcSrc.includes('auto-layout') },
  { name: 'NodePalette 源码不含 auto-layout（⌗ 按钮与 emits 声明已删）', ok: !npSrc.includes('auto-layout') },
  { name: 'GraphCanvas 浮层「＋ 节点」入口保留', ok: gcSrc.includes('＋ 节点') },
]
for (const rule of SRC_RULES) {
  if (rule.ok) console.log(`✓ ${rule.name}`)
  else {
    bad++
    console.log(`✗ ${rule.name}`)
  }
}

process.exitCode = bad ? 1 : 0
if (!bad) {
  console.log('PASSED: GraphCanvas.vue / CanvasMinimap.vue / ModelDetail.vue parse+script+template+style 全部通过')
}
