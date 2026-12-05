import fs from 'node:fs'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'
const file = 'src/views/prod/Alerts.vue'
const src = fs.readFileSync(file, 'utf8')
const { descriptor, errors } = parse(src, { filename: file })
let script = 0, template = 0, style = 0
if (descriptor.script || descriptor.scriptSetup) {
  const s = compileScript(descriptor, { id: 'alerts' })
  script = Buffer.byteLength(s.content, 'utf8')
}
if (descriptor.template) {
  const t = compileTemplate({ source: descriptor.template.content, filename: file, id: 'alerts' })
  template = t.code ? Buffer.byteLength(t.code, 'utf8') : 0
  if (t.errors && t.errors.length) console.log('TEMPLATE_ERRORS', t.errors)
}
for (const st of descriptor.styles) {
  const r = compileStyle({ source: st.content, filename: file, id: 'alerts', scoped: st.scoped })
  if (r.errors && r.errors.length) console.log('STYLE_ERRORS', r.errors)
  style += Buffer.byteLength(st.content, 'utf8')
}
console.log(`parseErrors=${errors.length} script=${script}B template=${template}B style=${style}B`)
console.log(errors.length === 0 ? 'SFC CHECK PASSED' : 'SFC CHECK FAILED')
process.exit(errors.length === 0 ? 0 : 1)
