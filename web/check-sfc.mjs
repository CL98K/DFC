// 前端自检：@vue/compiler-sfc 做 parse + compileScript + compileTemplate（不跑 npm run build）
//
// 为什么要把源码先复制到 TEMP/ 再编译：@vue/compiler-sfc 在编译期会以「源文件所在目录」
// 为基准落临时目录（`.<name>.<pid>.<uuid>.tmpdir/`）。若源文件在 web/src 下，这个点目录
// 会被 vite 的 chokidar 监听到，Windows 上立刻 EBUSY 并让 `vite dev` 整个进程崩溃。
// 所以统一复制到项目 TEMP/sfc-check/ 下再编译，src 目录保持只读。
import { copyFileSync, mkdirSync } from 'node:fs'
import { basename, join, resolve } from 'node:path'
import { parse, compileScript, compileTemplate } from '@vue/compiler-sfc'

const root = resolve(import.meta.dirname, '..')
const stage = join(root, 'TEMP', 'sfc-check')
mkdirSync(stage, { recursive: true })

const files = process.argv.slice(2)
let bad = 0
let seq = 0
for (const f of files) {
  const copy = join(stage, `${seq++}.${basename(f)}`)
  copyFileSync(f, copy)
  const filename = copy
  const src = await import('node:fs').then(m => m.readFileSync(filename, 'utf8'))
  const { descriptor, errors } = parse(src, { filename })
  if (errors.length) {
    bad++
    console.log('PARSE_ERROR', f)
    for (const e of errors) console.log('   ', e.message || String(e))
    continue
  }
  try {
    const script = compileScript(descriptor, { id: filename })
    const tpl = compileTemplate({
      source: descriptor.template.content,
      filename,
      id: filename,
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
