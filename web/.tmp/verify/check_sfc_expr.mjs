// 不产物化的等价校验（task-90 自校验；脚本不进 src）。
// 用法（在 web/ 下）：node .tmp/verify/check_sfc_expr.mjs
//
// 对两处改动的 SFC 做 parse + compileScript + compileTemplate + compileStyle，
// 再断言本次新增的模板标识符确实在 <script setup> 的 bindings 里
// （compileTemplate 对未定义标识符不报错，它只会变成 _ctx.xxx，所以这一步必须自己做）。
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const here = dirname(fileURLToPath(import.meta.url))
const root = resolve(here, '../..')

const CASES = [
  {
    file: resolve(root, 'src/views/prod/ModelDetail.vue'),
    idents: [
      'exprFunctionCount',
      'exprQuery',
      'exprFocused',
      'exprSuggest',
      'exprGroupsFiltered',
      'onExprFocus',
      'onExprInput',
      'onExprCaret',
      'onExprBlur',
      'insertExprFunction',
      'setExprInputRef',
      'EXPR_FUNCTION_GROUPS',
    ],
  },
  {
    file: resolve(root, 'src/views/prod/Operators.vue'),
    idents: ['exprListOpen', 'exprFunctionCount', 'EXPR_FUNCTION_GROUPS'],
  },
]

let bad = 0
for (const { file, idents } of CASES) {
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
    console.log(`✗ ${short}: 模板用到但 <script setup> 未定义 → ${absent.join(', ')}`)
    continue
  }

  const lines = src.split('\n').length
  console.log(
    `✓ ${short}  lines=${lines} script(${Object.keys(bindings).length} bindings) ` +
      `+ template(${tpl.code.length}B) + style(${descriptor.styles.length} block) ` +
      `+ idents(${idents.length}) 全部就位`,
  )
}
process.exitCode = bad ? 1 : 0
if (!bad) console.log('PASSED: ModelDetail.vue / Operators.vue parse+script+template+style 全部通过')
