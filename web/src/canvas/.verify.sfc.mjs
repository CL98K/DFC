// 不产物化的等价校验：@vue/compiler-sfc 解析 + 模板编译 + <style scoped> 编译。
// 用法（在 web/ 下）：node src/canvas/.verify.sfc.mjs
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const here = dirname(fileURLToPath(import.meta.url))
const files = ['GraphCanvas.vue', 'NodePalette.vue', 'CanvasMinimap.vue'].map((f) => resolve(here, f))

let bad = 0
for (const file of files) {
  const src = readFileSync(file, 'utf8')
  const { descriptor, errors } = parse(src, { filename: file })
  if (errors.length) {
    bad++
    console.log(`✗ ${file} parse: ${errors.map((e) => e.message).join('; ')}`)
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
    console.log(`✗ ${file} template: ${tpl.errors.map((e) => e.message || e).join('; ')}`)
    continue
  }
  let styleErr = ''
  for (const s of descriptor.styles) {
    const r = compileStyle({ source: s.content, filename: file, id, scoped: s.scoped })
    if (r.errors.length) styleErr += r.errors.map((e) => e.message).join('; ')
  }
  if (styleErr) {
    bad++
    console.log(`✗ ${file} style: ${styleErr}`)
    continue
  }
  const bindings = Object.keys(script.bindings || {}).length
  console.log(
    `✓ ${file}  script(${bindings} bindings) + template(${tpl.code.length}B) + style(${descriptor.styles.length} block) 编译通过`,
  )
  if (/<style/.test(descriptor.template.content)) {
    console.log(`  ! ${file} 模板里出现 <style>，检查是否误贴`)
  }
}
process.exitCode = bad ? 1 : 0