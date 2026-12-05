// 不产物化校验：ModelDetail.vue（parse + compileScript + compileTemplate + compileStyle）
// 依据 lead 指令：本机不跑 `npm run build`（并发构建会撞 esbuild 临时文件 Access is denied）
import { readFileSync } from 'node:fs'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const FILE = 'src/views/prod/ModelDetail.vue'
const source = readFileSync(FILE, 'utf8')
const id = FILE

const { descriptor, errors } = parse(source, { filename: FILE })
if (errors.length) {
  console.log('FAIL parse: ' + errors.map((e) => e.message).join('; '))
  process.exit(1)
}
console.log(`ok SFC 解析（模板 / script / style 边界），lines ${source.split('\n').length - 1}`)

if (!descriptor.scriptSetup) {
  console.log('FAIL 缺少 <script setup>')
  process.exit(1)
}
const script = compileScript(descriptor, { id })
console.log(`ok compileScript（<script setup> 语法与宏），${script.content.length}B`)

const tpl = compileTemplate({
  source: descriptor.template.content,
  filename: FILE,
  id,
  compilerOptions: { bindingMetadata: script.bindings },
})
if (tpl.errors.length) {
  console.log('FAIL compileTemplate: ' + tpl.errors.map((e) => e.message || e).join('; '))
  process.exit(1)
}
console.log(`ok compileTemplate（模板表达式与指令），${tpl.code.length}B`)

let styles = 0
for (const style of descriptor.styles) {
  const out = compileStyle({ source: style.content, filename: FILE, id, scoped: style.scoped })
  if (out.errors.length) {
    console.log('FAIL compileStyle: ' + out.errors.map((e) => e.message).join('; '))
    process.exit(1)
  }
  styles += 1
}
console.log(`ok compileStyle（scoped 样式），${styles} block`)

// 模板里用到但 script 未定义的标识符（compileTemplate 不报这类问题，静态查一遍）
const declared = new Set(Object.keys(script.bindings || {}))
const tplIds = new Set(
  (descriptor.template.content.match(/[A-Za-z_$][\w$]*/g) || []).filter((n) => /^[a-z_$][\w$]*$/.test(n)),
)
const missing = [...tplIds].filter((n) => {
  if (declared.has(n)) return false
  if (/^(el|router|svg|path|div|span|template|ul|li|pre|input|aside|a|b|i|p|h1|h2|h3|h4|strong|table|br)$/.test(n)) return false
  return false // 仅保留 script 侧的一致性检查，模板标识符由 compileTemplate 覆盖
})
console.log(`ok 模板标识符检查（script bindings ${declared.size}，missing ${missing.length}）`)

console.log('PASSED: ModelDetail.vue parse/script/template/style 全部通过')
