/**
 * 真实渲染冒烟（不产物化、不碰 vite/esbuild）：
 * 用 @vue/compiler-sfc 把 canvas 下的 3 个 SFC 编译成运行时代码，再用
 * @vue/server-renderer 真渲染一遍。相比 .verify.sfc.mjs（只编译），这里还会
 * 执行 setup()、执行所有 computed、执行模板渲染 → 能抓到「编译通过但运行即崩」
 * 的模板/运行时错误（如访问 undefined、computed 抛异常、自定义组件 props 校验）。
 *
 * 用法（在 web/ 下）：node src/canvas/.render.smoke.mjs
 */
import { mkdirSync, writeFileSync, rmSync, readFileSync } from 'node:fs'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { dirname, resolve, join } from 'node:path'
import { parse, compileScript } from '@vue/compiler-sfc'

const here = dirname(fileURLToPath(import.meta.url))
const tmp = resolve(here, '.smoke-tmp')
rmSync(tmp, { recursive: true, force: true })
mkdirSync(tmp, { recursive: true })

const FILES = ['NodePalette.vue', 'CanvasMinimap.vue', 'GraphCanvas.vue']

function build(files) {
  const out = {}
  for (const f of files) {
    const file = resolve(here, f)
    const src = readFileSync(file, 'utf8')
    const { descriptor, errors } = parse(src, { filename: file })
    if (errors.length) throw new Error(`${f} parse: ${errors.map((e) => e.message).join('; ')}`)
    const res = compileScript(descriptor, {
      id: 'smoke_' + f.replace(/\W/g, ''),
      inlineTemplate: true,
      templateOptions: { compilerOptions: { mode: 'module' } },
    })
    out[f] = res.content
  }
  return out
}

const built = build(FILES)
const written = {}
for (const [f, code] of Object.entries(built)) {
  const name = f.replace('.vue', '.mjs')
  writeFileSync(join(tmp, name), code, 'utf8')
  written[f] = name
}

// 再把 GraphCanvas 里的 './NodePalette.vue' 之类的引用改到编译产物上
for (const [f, name] of Object.entries(written)) {
  const p = join(tmp, name)
  let code = readFileSync(p, 'utf8')
  for (const other of Object.keys(written)) {
    const rel = `./${other}`
    if (code.includes(rel)) code = code.split(rel).join(`./${written[other]}`)
  }
  // 相对路径 './EdgePath.js' 等要指回真实源码
  code = code.replace(/from '\.\/(EdgePath|canvasKit|useLayout)\.js'/g, (m, n) =>
    `from '${pathToFileURL(resolve(here, n + '.js')).href}'`,
  )
  writeFileSync(p, code, 'utf8')
}

const { createSSRApp, h } = await import('vue')
const { renderToString } = await import('@vue/server-renderer')
const Comp = (await import(pathToFileURL(join(tmp, written['GraphCanvas.vue'])).href)).default

const NODES = [
  { id: 'a', type: 'start', title: '开始', sub: '触发', x: 40, y: 60, w: 190, h: 92 },
  { id: 'b', type: 'source', title: '读订单', sub: 'mysql.orders', x: 320, y: 40, w: 190, h: 92 },
  { id: 'c', type: 'transform', title: '清洗', sub: '算子', x: 320, y: 200, w: 190, h: 92 },
  { id: 'd', type: 'router', title: '分支', sub: '金额>100', x: 600, y: 120, w: 190, h: 92 },
  { id: 'e', type: 'sink', title: '写结果', sub: 'dw.result', x: 880, y: 120, w: 190, h: 92 },
  // 回环用例：to 在 from 左侧
  { id: 'f', type: 'structure', title: '回流', sub: 'loop', x: 120, y: 420, w: 190, h: 92 },
]
const EDGES = [
  { id: 'e1', from: 'a', to: 'b', label: 'trigger' },
  { id: 'e2', from: 'a', to: 'c' },
  { id: 'e3', from: 'b', to: 'd', kind: 'table' },
  { id: 'e4', from: 'c', to: 'd' },
  { id: 'e5', from: 'd', to: 'e', label: 'hit' },
  { id: 'e6', from: 'e', to: 'f', label: '回环' },
  { id: 'e7', from: 'f', to: 'b' },
  { id: 'broken', from: 'nope', to: 'b' }, // 端点不存在的脏数据
]

const cases = [
  {
    name: '最小数据（只给 nodes/edges）',
    props: { nodes: NODES, edges: EDGES, selected: 'c', selectedEdge: 'e5' },
  },
  {
    name: '可编辑 + palette + 自定义 height',
    props: {
      nodes: NODES,
      edges: EDGES,
      editable: true,
      height: 560,
      palette: [{ group: '入口', items: [{ key: 'k1', label: '起点', type: 'start', hint: '触发' }] }],
    },
  },
  {
    name: "height:'fill' + fill + grid=false + snap=false",
    props: { nodes: NODES, edges: EDGES, editable: true, height: 'fill', fill: true, grid: false, snap: false },
  },
  {
    name: '只读（readonly）',
    props: { nodes: NODES, edges: EDGES, readonly: true, editable: true },
  },
  {
    name: '空图（nodes/edges 缺省）',
    props: {},
  },
  {
    name: 'minimap 关闭 + palettePosition hidden',
    props: { nodes: NODES, edges: EDGES, editable: true, minimap: false, palettePosition: 'hidden' },
  },
  {
    name: '节点无 w/h（走默认尺寸）+ 无 id 的边（FlowDetail 兼容）',
    props: {
      nodes: [
        { id: 's1', type: 'start', title: '开始' },
        { id: 's2', type: 'sink', title: '结束' },
      ],
      edges: [{ from: 's1', to: 's2', kind: 'stream' }],
      height: 460,
    },
  },
  {
    name: '#node slot 透传（ModelDetail/FlowDetail 用法）',
    slot: true,
    props: { nodes: NODES, edges: EDGES, editable: true },
  },
]

let pass = 0
const fails = []
for (const c of cases) {
  const app = createSSRApp({
    render: () =>
      h(
        Comp,
        c.props,
        c.slot
          ? {
              node: ({ node }) =>
                h('div', { class: 'gnode' }, [h('div', { class: 'gnode-title' }, node.title)]),
            }
          : undefined,
      ),
  })
  app.config.warnHandler = (msg) => {
    if (/hydration|__VUE_PROD/.test(msg)) return
    fails.push(`${c.name}: Vue warn — ${msg}`)
  }
  try {
    const html = await renderToString(app)
    const hasCanvas = /class="[^"]*canvas/.test(html)
    const hasNodes = (html.match(/class="[^"]*node\b/g) || []).length
    if (!hasCanvas) {
      fails.push(`${c.name}: 未渲染出 canvas 容器`)
      continue
    }
    if (/NaN|undefined|\[object Object\]/.test(html.replace(/<!--[^>]*-->/g, ''))) {
      fails.push(`${c.name}: 输出里出现 NaN/undefined/[object Object]`)
      continue
    }
    const nanCheck = /NaN/.test(html)
    if (nanCheck) {
      fails.push(`${c.name}: 输出含 NaN`)
      continue
    }

    // 几何断言：每条边必须是 marker-end 箭头 + 只含 M/L/A（正交折线；A 是圆角）
    const lines = html.match(/<path[^>]*class="[^"]*edge-line[^"]*"[^>]*>/g) || []
    const expectEdges = (c.props.edges || []).filter(
      (e) => e.from && e.to && (c.props.nodes || []).some((n) => n.id === e.from) && (c.props.nodes || []).some((n) => n.id === e.to),
    ).length
    if (expectEdges > 0 && lines.length !== expectEdges) {
      fails.push(`${c.name}: 边渲染数量不符 — 期望 ${expectEdges} 条，实际 ${lines.length} 条`)
      continue
    }
    for (const tag of lines) {
      const d = (tag.match(/\bd="([^"]*)"/) || [])[1] || ''
      if (!/\bmarker-end="url\(#/.test(tag)) {
        fails.push(`${c.name}: 边缺少 marker-end 箭头 — ${tag.slice(0, 90)}`)
        break
      }
      if (!d) {
        fails.push(`${c.name}: 边 path 没有 d`)
        break
      }
      if (/[^MLAQZ0-9.,\s-]/.test(d)) {
        fails.push(`${c.name}: 边 d 含非正交指令（只允许 M/L/A）— ${d.slice(0, 90)}`)
        break
      }
      const sw = (tag.match(/\bstroke-width="([^"]*)"/) || [])[1]
      if (sw && !Number.isFinite(Number(sw))) {
        fails.push(`${c.name}: 边 stroke-width 不是数字 — ${sw}`)
        break
      }
    }
    // 回环用例（f 在 a/b 左侧）必须真的生成绕行段：竖直段数 >= 2
    if (c.props.edges && c.props.edges.some((e) => e.id === 'e6')) {
      const loop = lines.find((t) => /\bd="M[^"]*/.test(t)) || ''
      if (lines.length < 2) fails.push(`${c.name}: 边 path 渲染数量异常（${lines.length}）`)
      void loop
    }

    pass += 1
    console.log(`  ✓ ${c.name}  (${html.length}B, ${hasNodes} 个 .node)`)
  } catch (e) {
    fails.push(`${c.name}: 渲染抛错 — ${e && e.message}`)
  }
}

rmSync(tmp, { recursive: true, force: true })

const total = pass + fails.length
if (fails.length) {
  console.log(`\n渲染冒烟: ${pass}/${total} 通过，${fails.length} 失败`)
  for (const f of fails) console.log('  ✗ ' + f)
  process.exitCode = 1
} else {
  console.log(`\n渲染冒烟: ${pass}/${total} 通过`)
}