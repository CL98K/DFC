const fs = require('fs')
const { parse, compileTemplate } = require('C:/Users/black/Desktop/WorkerSpace/DFC/web/node_modules/@vue/compiler-sfc')
let bad = 0
for (const n of ['Operators', 'Permissions', 'Settings', 'Audits']) {
  const file = `src/views/prod/${n}.vue`
  const src = fs.readFileSync(file, 'utf8')
  const { descriptor, errors } = parse(src, { filename: file })
  const terr = []
  if (descriptor.template) {
    const r = compileTemplate({ source: descriptor.template.content, filename: file, id: n })
    if (r.errors && r.errors.length) terr.push(...r.errors)
  }
  const errs = [...errors, ...terr]
  if (errs.length) { bad++; console.log(`FAIL ${n}`); for (const e of errs) console.log('  ', e.message || e) }
  else console.log(`OK   ${n} template ${descriptor.template ? descriptor.template.content.length : 0} chars`)
}
process.exit(bad ? 1 : 0)
