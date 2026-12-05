// task-220 自校验：Settings.vue 的只读「PostgreSQL 归档」区
// 用法（在 web/ 下）：node .tmp/verify/check_s220_archive.mjs
//
// 三件事：
// 1. parse + compileScript + compileTemplate + compileStyle 全过；
// 2. 新增模板标识符确实在 <script setup> 的 bindings 里（compileTemplate 对未定义
//    标识符不报错，只会变成 _ctx.xxx，这一步必须自己做）；
// 3. 归档区里**没有**任何输入/开关/按钮（只读承诺的结构证据）。
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { dirname, resolve } from 'node:path'
import { parse, compileScript, compileTemplate, compileStyle } from '@vue/compiler-sfc'

const here = dirname(fileURLToPath(import.meta.url))
const file = resolve(here, '../../src/views/prod/Settings.vue')
const source = readFileSync(file, 'utf-8')

const { descriptor, errors } = parse(source, { filename: file })
if (errors.length) {
  console.error('parse errors:', errors)
  process.exit(1)
}

const script = compileScript(descriptor, { id: 's220' })
const template = compileTemplate({
  source: descriptor.template.content,
  filename: file,
  id: 's220',
  compilerOptions: { bindingMetadata: script.bindings },
})
if (template.errors.length) {
  console.error('template errors:', template.errors)
  process.exit(1)
}

for (const style of descriptor.styles) {
  const out = compileStyle({ source: style.content, filename: file, id: 's220', scoped: style.scoped })
  if (out.errors.length) {
    console.error('style errors:', out.errors)
    process.exit(1)
  }
}

const idents = [
  'archive',
  'archiveError',
  'archiveArchiver',
  'archivePendingRestart',
  'archiveSetting',
  'pick',
  'loadArchive',
  'groups',
  'canWrite',
]
const missing = idents.filter((name) => !(name in script.bindings) && !(name in (script.bindings ?? {})))
// 顶层 const/function 一定在 bindings 里；漏了就是模板会走 _ctx 的迹象
for (const name of idents) {
  if (!(name in script.bindings)) {
    console.error(`missing binding: ${name}`)
    process.exit(1)
  }
}

// 只读承诺：从 archive-card 起到 </div> 收尾（取到 read-note 之前）不许出现写控件
const start = descriptor.template.content.indexOf('archive-card')
const end = descriptor.template.content.indexOf('read-note')
if (start < 0 || end < 0 || end < start) {
  console.error('cannot locate archive-card block')
  process.exit(1)
}
const block = descriptor.template.content.slice(start, end)
for (const tag of ['<el-input', '<el-switch', '<el-button', '<el-select', '<el-input-number', '<el-form']) {
  if (block.includes(tag)) {
    console.error(`read-only block still contains ${tag}`)
    process.exit(1)
  }
}

console.log(`ok: settings.vue compiles, ${idents.length} bindings, archive block has no write controls`)
console.log(`missing-check: ${missing.length}`)
