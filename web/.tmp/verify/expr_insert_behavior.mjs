// 行为夹具：把 ModelDetail.vue 里「表达式函数清单（B5）」那段原样切出来跑一遍，
// 断言 $ 补全的取值逻辑与插入函数的文本改动结果（不依赖浏览器）。
// 用法（在 web/ 下）：node .tmp/verify/expr_insert_behavior.mjs
import { readFileSync, writeFileSync, rmSync } from 'node:fs'
import { join, resolve, dirname } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

import { EXPR_FUNCTION_GROUPS, EXPR_FUNCTION_NAMES } from '../../src/canvas/exprFunctions.js'

const here = dirname(fileURLToPath(import.meta.url))
const web = resolve(here, '../..')
const src = readFileSync(resolve(web, 'src/views/prod/ModelDetail.vue'), 'utf8').split('\n')

const start = src.findIndex((line) => line.includes('// ── 表达式函数清单（B5）'))
if (start < 0) throw new Error('找不到「表达式函数清单（B5）」标记')
const insertAt = src.findIndex((line) => line.startsWith('function insertExprFunction'))
if (insertAt < 0) throw new Error('找不到 insertExprFunction')
// insertExprFunction 的结束行：顶格的那个 `}`（缩进的 `}` 属于函数体内的回调，不能算）
let end = insertAt
while (end < src.length && src[end] !== '}') end++
const block = src.slice(start, end + 1).join('\n')
if (!block.includes('function exprTokenAt')) throw new Error('切出来的代码块不含 exprTokenAt')

// 生成的夹具模块必须放在 web/ 里（否则 node 解析不到 web/node_modules 下的 vue）
const modulePath = resolve(here, '_harness.generated.mjs')
writeFileSync(
  modulePath,
  [
    "import { computed, nextTick, ref } from 'vue'",
    'import { EXPR_FUNCTION_GROUPS, EXPR_FUNCTION_NAMES, findExprFunctions } from ' +
      JSON.stringify(pathToFileURL(resolve(web, 'src/canvas/exprFunctions.js')).href),
    'const canWrite = ref(true)',
    'const fieldRows = ref([])',
    'const applied = []',
    'function applyFields() { applied.push(fieldRows.value.map((f) => ({ ...f }))) }',
    'const window = { setTimeout: (fn) => fn() }',
    block,
    'export { exprTokenAt, exprSuggest, exprGroupsFiltered, insertExprFunction, exprCaret, exprQuery, fieldRows, canWrite, applied, exprFocused }',
    '',
  ].join('\n'),
  'utf8',
)

const mod = await import(pathToFileURL(modulePath).href)
const failures = []
const check = (ok, msg) => { if (!ok) failures.push(msg) }

// 1) exprTokenAt：只认光标前最后一个 $ 词
check(JSON.stringify(mod.exprTokenAt('$up', 3)) === JSON.stringify({ token: '$up', start: 0 }), 'exprTokenAt("$up",3) 不对')
check(JSON.stringify(mod.exprTokenAt('a.b $su', 7)) === JSON.stringify({ token: '$su', start: 4 }), '应取光标前的 $ 词')
check(mod.exprTokenAt('items[0].name', 13) === null, '没有 $ 时不应触发补全')
check(JSON.stringify(mod.exprTokenAt('cost $', 6)) === JSON.stringify({ token: '$', start: 5 }), '单独的 $ 也应触发补全')
check(mod.exprTokenAt('$up ', 4) === null, '$ 词后面有空格时不应继续补全')

// 2) 插入：光标在 $ 词尾部时替换该词并补左括号
const runInsert = (initial, caret, name) => {
  mod.fieldRows.value = [{ name: 'f1', type: 'string', expr: initial, clean: '' }]
  mod.exprCaret.value = { index: 0, start: caret, end: caret }
  mod.insertExprFunction(name, 0)
  return mod.fieldRows.value[0].expr
}
check(runInsert('$up', 3, '$uppercase') === '$uppercase(', '插入应替换光标前的 $ 词并补左括号')
check(runInsert('$up + "x"', 3, '$uppercase') === '$uppercase( + "x"', '只替换 $ 词，后面内容保留')
check(runInsert('', 0, '$now') === '$now(', '空表达式里插入应得到 $now(')
check(runInsert('items[0].name', 13, '$trim') === 'items[0].name$trim(', '无 $ 词时在光标处插入')

// 3) 候选：需要焦点 + 可写 + 索引有效
mod.fieldRows.value = [{ name: 'f1', type: 'string', expr: '$s', clean: '' }]
mod.exprCaret.value = { index: 0, start: 2, end: 2 }
mod.exprFocused.value = false
check(mod.exprSuggest.value.length === 0, '未聚焦时不应给候选')
mod.exprFocused.value = true
const suggested = mod.exprSuggest.value.map((fn) => fn.name)
check(suggested.length > 0 && suggested.length <= 8, `聚焦后应有 1..8 条候选，实际 ${suggested.length}`)
check(suggested.every((name) => name.toLowerCase().startsWith('$s')), `候选应全部匹配 $s：${suggested.join(',')}`)
mod.canWrite.value = false
check(mod.exprSuggest.value.length === 0, '只读时不应给候选')
mod.canWrite.value = true

// 4) 搜索过滤：函数名与中文说明都能命中，空组被丢掉
check(
  mod.exprGroupsFiltered.value.flatMap((g) => g.items).length === EXPR_FUNCTION_NAMES.length,
  '无搜索词时应包含全部函数',
)
mod.exprQuery.value = '正则'
const byDoc = mod.exprGroupsFiltered.value.flatMap((g) => g.items).map((fn) => fn.name)
check(JSON.stringify(byDoc) === JSON.stringify(['$match']), `按说明搜索「正则」应只命中 $match，实际 ${byDoc.join(',')}`)
mod.exprQuery.value = '$now'
const byName = mod.exprGroupsFiltered.value
const nameHits = byName.flatMap((g) => g.items)
check(
  nameHits.some((fn) => fn.name === '$now') &&
    nameHits.every((fn) => fn.name.toLowerCase().includes('$now') || String(fn.doc).toLowerCase().includes('$now')),
  `搜索 $now 应只剩名字或说明含 $now 的条目，实际 ${nameHits.map((fn) => fn.name).join(',')}`,
)
mod.exprQuery.value = 'zzz-not-exist'
check(mod.exprGroupsFiltered.value.length === 0, '无命中时应返回空（界面显示空态）')
mod.exprQuery.value = ''

// 5) 每次插入都落盘（调用 applyFields）
check(mod.applied.length === 4, `insertExprFunction 应每次调用 applyFields，实际 ${mod.applied.length} 次`)
check(mod.applied.every((snapshot) => snapshot[0] && snapshot[0].expr), 'applyFields 拿到的 expr 不应为空')

if (failures.length) {
  console.error('[FAIL] 表达式插入行为断言失败：')
  for (const f of failures) console.error(' - ' + f)
  process.exit(1)
}
console.log('PASSED: 表达式补全/插入行为 18 条断言（token 5、插入文本 4、候选 3、搜索 4、落盘 2）')
