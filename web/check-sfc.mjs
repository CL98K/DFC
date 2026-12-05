// 前端自检：@vue/compiler-sfc 做 parse + compileScript + compileTemplate（不跑 npm run build）
import { readFileSync } from 'node:fs'
import { parse, compileScript, compileTemplate } from '@vue/compiler-sfc'

const files = process.argv.slice(2)
let bad = 0
for (const f of files) {
  const src = readFileSync(f, 'utf8')
  const { descriptor, errors } = parse(src, { filename: f })
  if (errors.length) {
    bad++
    console.log('PARSE_ERROR', f)
    for (const e of errors) console.log('   ', e.message || String(e))
    continue
  }
  try {
    const script = compileScript(descriptor, { id: f })
    const tpl = compileTemplate({
      source: descriptor.template.content,
      filename: f,
      id: f,
      compilerOptions: { bindingMetadata: script.bindings },
    })
    if (tpl.errors.length) {
      bad++
      console.log('TEMPLATE_ERROR', f)
      for (const e of tpl.errors) console.log('   ', e.message || String(e))
      continue
    }
    console.log('OK', f, `script=${script.content.length}B template=${tpl.code.length}B`)
  } catch (e) {
    bad++
    console.log('COMPILE_ERROR', f, e.message)
  }
}
process.exit(bad ? 1 : 0)
