// task-217 校验：Nodes.vue 的 SFC 四段编译数字（parseErrors / script / template / style）+ bindings 数
// 用法：cd web && node .tmp/verify/t217_nodes.mjs
import { readFileSync } from 'node:fs'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const f = process.argv[2] || 'src/views/prod/Nodes.vue'
const src = readFileSync(f, 'utf8')
const { descriptor, errors } = parse(src, { filename: f })
if (errors.length) {
  console.log('PARSE_ERROR', f)
  for (const e of errors) console.log('   ', e.message || String(e))
  process.exit(1)
}
let scriptOut, tplOut
try {
  scriptOut = compileScript(descriptor, { id: f })
  tplOut = compileTemplate({
    source: descriptor.template.content,
    filename: f,
    id: f,
    compilerOptions: { bindingMetadata: scriptOut.bindings },
  })
} catch (e) {
  console.log('COMPILE_ERROR', f, e.message)
  process.exit(1)
}
if (tplOut.errors.length) {
  console.log('TEMPLATE_ERROR', f)
  for (const e of tplOut.errors) console.log('   ', e.message || String(e))
  process.exit(1)
}
let styleBytes = 0
for (const block of descriptor.styles || []) {
  const out = compileStyle({ source: block.content, filename: f, id: f, scoped: !!block.scoped })
  if (out.errors.length) {
    console.log('STYLE_ERROR', f)
    for (const e of out.errors) console.log('   ', e.message || String(e))
    process.exit(1)
  }
  // 编译后代码体量只用于报数：原 style 块字节数更稳定
  styleBytes += Buffer.byteLength(block.content, 'utf8')
}
const bindings = Object.keys(scriptOut.bindings || {})
const lines = src.split('\n').length
console.log(
  `parseErrors=${errors.length} script=${Buffer.byteLength(scriptOut.content, 'utf8')}B template=${Buffer.byteLength(tplOut.code, 'utf8')}B style=${styleBytes}B`
)
console.log(`bindings=${bindings.length} lines=${lines} bytes=${Buffer.byteLength(src, 'utf8')} file=${f}`)
console.log('bindings list:', bindings.join(', '))
console.log('SFC CHECK PASSED')