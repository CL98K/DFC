// 从 ModelDetail.vue 抽出「发布前本地预检」代码块，生成可独立 import 的模块 + 抽出 script 供 node --check
// 不删除任何临时文件（node --check 需要文件存在，删除要另起一步）
import { readFileSync, writeFileSync } from 'node:fs'
import { parse, compileScript } from '@vue/compiler-sfc'

const FILE = 'src/views/prod/ModelDetail.vue'
const source = readFileSync(FILE, 'utf8')

// 1) 抽 script setup，供 node --check 做纯语法检查
const { descriptor, errors } = parse(source, { filename: FILE })
if (errors.length) throw new Error('parse: ' + errors.map((e) => e.message).join('; '))
const script = compileScript(descriptor, { id: FILE })
writeFileSync('.tmp/md-script-check.mjs', script.content, 'utf8')
console.log(`[OK] .tmp/md-script-check.mjs  ${script.content.length}B`)

// 2) 切出预检代码块（原样，不改一个字符）
const BEGIN = '// ── 发布前本地预检'
const END = '// 结束节点缺失不自动补'
const from = source.indexOf(BEGIN)
const to = source.indexOf(END)
if (from < 0 || to < 0 || to <= from) throw new Error('[FAIL] 预检代码块标记没找到')
const block = source.slice(from, to).trimEnd()
const head = [
  "import { ref, computed } from 'vue'",
  "import { normalizeNodeType, graphProblems } from '../src/canvas/canvasKit.js'",
  '',
  'const nodes = ref([])',
  'const edges = ref([])',
  'function setGraph(nextNodes, nextEdges) {',
  '  nodes.value = nextNodes',
  '  edges.value = nextEdges',
  '}',
  '',
  '// ── 以下为 ModelDetail.vue 原文切片，未改动 ──',
  '',
].join('\n')
const tail = '\nexport { nodes, edges, setGraph, PUBLISH_REQUIRED_KINDS, publishProblems, publishProblemNodeId }\n'
writeFileSync('.tmp/md-precheck-module.mjs', head + block + tail, 'utf8')
console.log(`[OK] .tmp/md-precheck-module.mjs  ${block.split('\n').length} 行原文`)
