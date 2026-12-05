// 表达式函数清单与后端注册表的一致性校验（task-90 自校验，不留在 src 里）。
//
// 后端名单从 dfc/runtime/operators/exprfuncs/ 的注册表实测得到（68 个），这里**硬编码**成
// 数组：如果后端新增/改名，本脚本会失败，提示同步 src/canvas/exprFunctions.js。
//
// 运行：cd web && node .tmp/verify/exprfuncs_parity.mjs

import {
  EXPR_FUNCTION_GROUPS,
  EXPR_FUNCTION_NAMES,
  findExprFunctions,
} from '../../src/canvas/exprFunctions.js'

// 依据：dfc/runtime/operators/exprfuncs/ 六册注册表实测（legacy/strings/numbers/
// collections/temporal/nondeterministic），按 spec.call.__module__ 归属。
const BACKEND = {
  strings: [
    '$string', '$uppercase', '$lowercase', '$trim', '$pad', '$contains', '$split', '$join',
    '$substring', '$substringBefore', '$substringAfter', '$replace', '$length',
    '$base64encode', '$base64decode', '$encodeUrlComponent', '$decodeUrlComponent',
    '$encodeUrl', '$decodeUrl',
  ],
  numbers: [
    '$formatNumber', '$formatBase', '$formatInteger', '$parseInteger', '$indexOf', '$number',
    '$floor', '$ceil', '$round', '$sqrt', '$power', '$sum', '$average', '$min', '$max',
  ],
  collections: [
    '$match', '$append', '$exists', '$single', '$boolean', '$not', '$type', '$count',
    '$distinct', '$reverse', '$merge', '$keys', '$values', '$spread', '$zip', '$clone',
    // B6（task-144）：B 类高阶函数，注册在 collections.py，见设计表 :4833、:4844-4848。
    '$map', '$filter', '$reduce', '$each', '$sift', '$sort',
  ],
  legacy: ['len', 'abs', 'upper', 'lower', 'trim', '$lookup'],
  temporal: ['$fromMillis', '$toMillis'],
  nondeterministic: ['$now', '$millis', '$random', '$shuffle'],
}

const failures = []

function check(condition, message) {
  if (!condition) failures.push(message)
}

const expectedByName = new Map()
for (const [group, names] of Object.entries(BACKEND)) {
  for (const name of names) expectedByName.set(name, group)
}
const expectedNames = [...expectedByName.keys()]

// 1) 双向零差异
const missing = expectedNames.filter((name) => !EXPR_FUNCTION_NAMES.includes(name))
const extra = EXPR_FUNCTION_NAMES.filter((name) => !expectedByName.has(name))
check(missing.length === 0, `前端缺少后端已注册的函数：${missing.join(', ')}`)
check(extra.length === 0, `前端多出后端没有的函数：${extra.join(', ')}`)
check(
  EXPR_FUNCTION_NAMES.length === expectedNames.length,
  `函数总数不一致：前端 ${EXPR_FUNCTION_NAMES.length}，后端 ${expectedNames.length}`,
)
check(new Set(EXPR_FUNCTION_NAMES).size === EXPR_FUNCTION_NAMES.length, '前端清单里有重名函数')

// 2) 分组与分桶数量
const frontGroups = EXPR_FUNCTION_GROUPS.map((group) => group.key)
const backendGroups = Object.keys(BACKEND)
check(
  JSON.stringify(frontGroups) === JSON.stringify(backendGroups),
  `分组顺序不一致：前端 ${frontGroups.join(',')}，后端 ${backendGroups.join(',')}`,
)
for (const group of EXPR_FUNCTION_GROUPS) {
  const wanted = BACKEND[group.key] || []
  const got = group.items.map((item) => item.name)
  check(
    JSON.stringify(got) === JSON.stringify(wanted),
    `分组 ${group.key} 成员不一致：前端 ${got.join(',')} / 后端 ${wanted.join(',')}`,
  )
  check(!group.pending, `分组 ${group.key} 仍被标成 pending（暂未开放），但后端已注册 ${wanted.length} 个函数`)
}

// 3) 非确定性组必须显式标记（B4 已合并，$now 等会给出不同结果）
const nd = EXPR_FUNCTION_GROUPS.find((group) => group.key === 'nondeterministic')
check(!!nd, '缺少 nondeterministic 分组')
if (nd) {
  check(nd.nondeterministic === true, 'nondeterministic 分组缺少 nondeterministic: true 标记')
  for (const item of nd.items) {
    check(item.deterministic === false, `${item.name} 缺少 deterministic: false`)
  }
}
for (const group of EXPR_FUNCTION_GROUPS) {
  if (group.key === 'nondeterministic') continue
  for (const item of group.items) {
    check(item.deterministic !== false, `${item.name} 不应被标成非确定`)
  }
}

// 4) 每条都有签名与说明（界面直接展示，空字符串会显示成空白行）
for (const item of EXPR_FUNCTION_GROUPS.flatMap((group) => group.items)) {
  check(typeof item.sig === 'string' && item.sig.includes('('), `${item.name} 的签名不合法：${item.sig}`)
  check(typeof item.doc === 'string' && item.doc.trim().length > 0, `${item.name} 缺少说明文字`)
}

// 5) 补全函数
const upper = findExprFunctions('$up').map((item) => item.name)
check(JSON.stringify(upper) === JSON.stringify(['$uppercase']), `findExprFunctions('$up') 结果不对：${upper.join(',')}`)
check(findExprFunctions('').length === expectedNames.length, `findExprFunctions('') 应返回 ${expectedNames.length} 个`)
check(findExprFunctions('$').length === expectedNames.length, "findExprFunctions('$') 应返回全部函数")
const shuffle = findExprFunctions('$SHUFF').map((item) => item.name)
check(JSON.stringify(shuffle) === JSON.stringify(['$shuffle']), 'findExprFunctions 应大小写不敏感')

if (failures.length) {
  console.error('[FAIL] 表达式函数清单与后端注册表不一致：')
  for (const failure of failures) console.error(' - ' + failure)
  process.exit(1)
}

const summary = EXPR_FUNCTION_GROUPS.map((group) => `${group.key}=${group.items.length}`).join(', ')
console.log(`backend ${expectedNames.length} / frontend ${EXPR_FUNCTION_NAMES.length} / dual-diff 0`)
console.log(`groups ${EXPR_FUNCTION_GROUPS.length}: ${summary}`)
console.log('PASSED: exprfuncs parity (0 missing, 0 extra)')
