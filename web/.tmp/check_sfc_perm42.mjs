// task-42：不产物化校验（parse + compileScript + compileTemplate + compileStyle）
// 依据：lead 指令本机不跑 `npm run build`（并发构建会撞 esbuild 临时文件 Access is denied）
import { readFileSync } from 'node:fs'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const FILES = [
  'src/views/prod/Alerts.vue',
  'src/views/prod/Datasources.vue',
  'src/views/prod/ExecutionDetail.vue',
  'src/views/prod/Executions.vue',
  'src/views/prod/FlowDetail.vue',
  'src/views/prod/Lineage.vue',
  'src/views/prod/ModelDetail.vue',
  'src/views/prod/Models.vue',
  'src/views/prod/Nodes.vue',
  'src/views/prod/Operators.vue',
  'src/views/prod/Permissions.vue',
  'src/views/prod/Resources.vue',
  'src/views/prod/Settings.vue',
  'src/views/prod/Workspaces.vue',
]

let failed = 0
for (const file of FILES) {
  const source = readFileSync(file, 'utf8')
  const id = file
  try {
    const { descriptor, errors } = parse(source, { filename: file })
    if (errors.length) throw new Error('parse: ' + errors.map((e) => e.message).join('; '))
    if (!descriptor.scriptSetup) throw new Error('缺少 <script setup>')
    const script = compileScript(descriptor, { id })
    const tpl = compileTemplate({
      source: descriptor.template.content,
      filename: file,
      id,
      compilerOptions: { bindingMetadata: script.bindings },
    })
    if (tpl.errors.length) throw new Error('template: ' + tpl.errors.map((e) => e.message || e).join('; '))
    let styles = 0
    for (const style of descriptor.styles) {
      const out = compileStyle({ source: style.content, filename: file, id, scoped: style.scoped })
      if (out.errors.length) throw new Error('style: ' + out.errors.map((e) => e.message).join('; '))
      styles += 1
    }
    console.log(
      `ok ${file}  script ${script.content.length}B  render ${tpl.code.length}B  style ${styles} block`,
    )
  } catch (e) {
    failed += 1
    console.log(`FAIL ${file}: ${e.message}`)
  }
}
if (failed) {
  console.log(`FAILED: ${failed} file(s)`)
  process.exit(1)
}
console.log(`PASSED: ${FILES.length} SFC files compiled (parse/script/template/style)`)
