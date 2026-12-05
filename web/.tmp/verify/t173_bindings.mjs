import fs from 'node:fs'
import { parse, compileScript } from '@vue/compiler-sfc'

const P = 'src/views/prod/ModelDetail.vue'
const src = fs.readFileSync(P, 'utf8')
const { descriptor } = parse(src, { filename: P })
const out = compileScript(descriptor, { id: 'x', inlineTemplate: false })
const b = out.bindings || {}
const want = ['rightCollapsed', 'leftCollapsed', 'onSelect', 'refitCanvas', 'writeLsFlag', 'toggleRight']
let bad = 0
for (const k of want) {
  const ok = b[k] === 'setup-ref' || b[k] === 'setup-const'
  if (!ok) bad++
  console.log(`  ${ok ? 'PASS' : 'FAIL'} ${k} = ${b[k]}`)
}
// onSelect 内必须有展开逻辑、且不得写偏好
const body = src.slice(src.indexOf('function onSelect('), src.indexOf('function onSelect(') + 700)
const hasOpen = /nid\s*&&\s*rightCollapsed\.value/.test(body) && /rightCollapsed\.value\s*=\s*false/.test(body)
const hasRefit = /refitCanvas\(\)/.test(body)
const writesLs = /writeLsFlag\s*\(/.test(body) || /localStorage\.setItem/.test(body)
console.log(`  ${hasOpen ? 'PASS' : 'FAIL'} onSelect 里选中非空节点时展开 rightCollapsed`)
console.log(`  ${hasRefit ? 'PASS' : 'FAIL'} 展开后调用 refitCanvas()`)
console.log(`  ${writesLs ? 'FAIL' : 'PASS'} onSelect 没有写 localStorage 偏好`)
if (!hasOpen || !hasRefit || writesLs) bad++
console.log(`\nModelDetail.vue ${fs.statSync(P).size}B / ${src.split('\n').length} 行；GraphCanvas.vue ${fs.statSync('src/canvas/GraphCanvas.vue').size}B`)
console.log(bad ? `FAILED ${bad}` : 'PASSED: bindings + onSelect 语义断言')
process.exitCode = bad ? 1 : 0
