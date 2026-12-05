/**
 * task-241 夹具：节点列表「>64 KiB / 队列溢出」兜底与撤权清空。
 *
 * 被测代码是真实文件 `web/src/api/nodes.js`：本夹具读源码，只把 `import api from './client'`
 * 换成桩（被测函数全部通过 `fetchPage` 注入，不用真实请求层），写到同目录的
 * `_t241_nodes_under_test.mjs` 再动态 import —— 断言跑在真源码上，不是复制品。
 *
 * 用法：
 *   node .tmp/verify/t241_snapshot_fallback.mjs                  # 正跑，全绿才算 PASSED
 *   T241_MUTATE=norefetch node .tmp/verify/t241_snapshot_fallback.mjs   # 反证一：去掉重取分支必红
 *   T241_MUTATE=bigbudget node .tmp/verify/t241_snapshot_fallback.mjs   # 反证二：阈值放大到 8 MiB 必红
 */
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const WEB = path.resolve(HERE, '..', '..')
const NODES_JS = path.join(WEB, 'src', 'api', 'nodes.js')

const MUTATE = process.env.T241_MUTATE || ''
const STUB = "const api = { get() { throw new Error('api stub: 本夹具只覆盖 loadNodePage') } }"

let source = fs.readFileSync(NODES_JS, 'utf8')
if (!source.includes("import api from './client'")) {
  console.error('FAIL: nodes.js 里找不到 `import api from \'./client\'`')
  process.exit(1)
}
source = source.replace("import api from './client'", STUB)

const USABLE_EXPR = 'if (hasFrame && !frameDropped && !nodePageOverBudget(frame)) {'
if (MUTATE === 'norefetch') {
  if (!source.includes(USABLE_EXPR)) {
    console.error('FAIL: 反证一找不到「帧可用」判定，夹具需同步')
    process.exit(1)
  }
  // 去掉 64 KiB 判定 ⇒ 超预算的整页帧被当成可用，重取分支再也不走。
  source = source.replace(USABLE_EXPR, 'if (hasFrame && !frameDropped) {')
}
if (MUTATE === 'bigbudget') {
  const OLD = 'export const NODES_PAGE_BUDGET_BYTES = NODES_FRAME_BUDGET_BYTES'
  if (!source.includes(OLD)) {
    console.error('FAIL: 反证二找不到预算常量，夹具需同步')
    process.exit(1)
  }
  source = source.replace(OLD, 'export const NODES_PAGE_BUDGET_BYTES = NODES_QUEUE_BUDGET_BYTES')
}

const target = path.join(HERE, '_t241_nodes_under_test.mjs')
fs.writeFileSync(target, source, 'utf8')
const mod = await import(`${pathToFileURL(target).href}?v=${Date.now()}`)

const failures = []
let total = 0
function check(name, ok, detail) {
  total += 1
  if (!ok) failures.push(detail === undefined ? name : `${name}（${detail}）`)
}

const errOf = (status, err) => Object.assign(new Error(err || 'boom'), { status, err })

// ---- 0. 常量与字节口径 -------------------------------------------------------
check('预算常量是 64 KiB', mod.NODES_FRAME_BUDGET_BYTES === 64 * 1024)
check('页预算不大于单帧预算', mod.NODES_PAGE_BUDGET_BYTES <= mod.NODES_FRAME_BUDGET_BYTES)
check('队列预算是 8 MiB', mod.NODES_QUEUE_BUDGET_BYTES === 8 * 1024 * 1024)
check(
  'nodePageBytes 按 UTF-8 字节算（与后端 frame_size 同口径）',
  mod.nodePageBytes({ a: '中' }) === Buffer.byteLength(JSON.stringify({ a: '中' }), 'utf8'),
)
const exactPad = 'x'.repeat(mod.NODES_PAGE_BUDGET_BYTES - Buffer.byteLength('{"p":""}', 'utf8'))
check('正好 64 KiB 不算超预算', mod.nodePageOverBudget({ p: exactPad }) === false)
check('多 1 字节就算超预算', mod.nodePageOverBudget({ p: `${exactPad}x` }) === true)

// ---- 1. 溢出 → 同一个 snapshot_id 重取（不丢页、不换页） ----------------------
const huge = {
  snapshot_id: 'snp_huge',
  items: Array.from({ length: 200 }, (_, i) => ({
    id: `n${i}`, name: `节点${i}`, ip: `10.0.0.${i}`, os: 'linux', arch: 'x86_64',
    status: 'online', note: 'x'.repeat(400),
  })),
}
check('整页帧超 64 KiB', mod.nodePageOverBudget(huge) === true)

const calls1 = []
const frozenPage = { items: [{ id: 'n0' }], total: 1, page: 1, size: 200, snapshot_id: 'snp_huge', revision: 7 }
const r1 = await mod.loadNodePage(
  { page: 1, size: 200, status: '', includeDeleted: false, snapshotId: 'snp_huge' },
  { frame: huge, fetchPage: async (q) => { calls1.push(q); return frozenPage } },
)
check('A1 超预算时只补发一次 HTTP 请求', calls1.length === 1, `实际 ${calls1.length}`)
check('A1 用同一个 snapshot_id 重取', calls1[0]?.snapshotId === 'snp_huge', JSON.stringify(calls1[0]))
check('A1 打上 refetched 标记', r1.refetched === true)
check('A1 拿回的就是那份冻结页', r1.data === frozenPage && r1.snapshotId === 'snp_huge')

// ---- 1b. 帧可用（未超预算）时不再多发请求 ----------------------------------
const smallFrame = { items: [{ id: 'n0' }], total: 1, page: 1, size: 200, snapshot_id: 'snp_small', revision: 3 }
let callsSmall = 0
const r0 = await mod.loadNodePage(
  { page: 1, size: 200, snapshotId: '' },
  { frame: smallFrame, fetchPage: async () => { callsSmall += 1; return { items: [], total: 0 } } },
)
check('A6 帧可用时不发 HTTP 请求', callsSmall === 0, `实际 ${callsSmall}`)
check(
  'A6 直接用帧并取帧里的页身份',
  r0.data === smallFrame && r0.snapshotId === 'snp_small' && r0.refetched === false,
)

// ---- 2. 重取时 page/size/status/include_deleted 逐项不变 --------------------
const calls2 = []
const r2 = await mod.loadNodePage(
  { page: 2, size: 50, status: 'lost', includeDeleted: true, snapshotId: 'snp_b' },
  {
    frameDropped: true,
    fetchPage: async (q) => { calls2.push(q); return { items: [], total: 0, page: 2, size: 50, snapshot_id: 'snp_b' } },
  },
)
check('A2 队列溢出也算 refetched', r2.refetched === true)
check(
  'A2 page/size/status/include_deleted/snapshot_id 逐项不变',
  JSON.stringify(calls2[0]) === JSON.stringify({
    page: 2, size: 50, status: 'lost', includeDeleted: true, snapshotId: 'snp_b',
  }),
  JSON.stringify(calls2[0]),
)

// ---- 3. 400 参数不符 → 清掉 id 重拉同一窗口 ---------------------------------
const calls3 = []
let n3 = 0
const r3 = await mod.loadNodePage(
  { page: 1, size: 200, snapshotId: 'snp_x' },
  {
    fetchPage: async (q) => {
      calls3.push(q)
      n3 += 1
      if (n3 === 1) throw errOf(400, 'common.bad_param')
      return { items: [{ id: 'a' }], total: 1, page: 1, size: 200, snapshot_id: 'snp_new' }
    },
  },
)
check('A3 400 后重发一次', calls3.length === 2, `实际 ${calls3.length}`)
check('A3 首次带旧页身份', calls3[0]?.snapshotId === 'snp_x')
check('A3 重拉时清掉 snapshot_id', calls3[1]?.snapshotId === '')
check('A3 重拉窗口不变', calls3[1]?.page === 1 && calls3[1]?.size === 200)
check('A3 标记 clearedSnapshot 并带回新 id', r3.clearedSnapshot === true && r3.snapshotId === 'snp_new')

// ---- 4. 撤权（403/415）→ 清空本地页，不展示旧行 -----------------------------
const calls4 = []
const r4 = await mod.loadNodePage(
  { page: 1, size: 200, snapshotId: 'snp_y' },
  { fetchPage: async (q) => { calls4.push(q); throw errOf(403, 'auth.forbidden') } },
)
check('A4 撤权不重试', calls4.length === 1, `实际 ${calls4.length}`)
check('A4 标记 revoked', r4.revoked === true)
check('A4 不返回任何行（旧缓存不得展示）', r4.data === null && r4.snapshotId === '')

const r4b = await mod.loadNodePage(
  { page: 1, size: 200, snapshotId: 'snp_y' },
  { fetchPage: async () => { throw errOf(415, '') } },
)
check('A4 415 同样按撤权清空', r4b.revoked === true && r4b.data === null)

// ---- 5. 旁路：404 过期同 400 处理；其它错误照旧抛出 -------------------------
const calls5 = []
const r5 = await mod.loadNodePage(
  { page: 1, size: 200, snapshotId: 'snp_old' },
  {
    fetchPage: async (q) => {
      calls5.push(q)
      if (q.snapshotId) throw errOf(404, 'node.snapshot_not_found')
      return { items: [], total: 0, page: 1, size: 200, snapshot_id: 'snp_fresh' }
    },
  },
)
check('A5 404 过期也清 id 重拉', calls5.length === 2 && calls5[1].snapshotId === '')
check('A5 带回新页身份', r5.snapshotId === 'snp_fresh' && r5.clearedSnapshot === true)

let threw = ''
try {
  await mod.loadNodePage(
    { page: 1, size: 200, snapshotId: 'snp_z' },
    { fetchPage: async () => { throw errOf(500, 'common.internal') } },
  )
} catch (e) {
  threw = e.err || 'threw'
}
check('A5 500 不当作页身份失效，照旧抛给页面', threw === 'common.internal', threw)

let threwNoId = ''
try {
  await mod.loadNodePage(
    { page: 1, size: 200, snapshotId: '' },
    { fetchPage: async () => { throw errOf(400, 'common.bad_param') } },
  )
} catch (e) {
  threwNoId = e.err || 'threw'
}
check('A5 没有页身份时 400 原样抛出（不空转重拉）', threwNoId === 'common.bad_param', threwNoId)

// ---- 结论 ------------------------------------------------------------------
if (MUTATE) {
  if (failures.length > 0) {
    console.log(`MUTATION ${MUTATE}: RED as expected，${failures.length}/${total} 条断言失败`)
    for (const f of failures) console.log(`  · ${f}`)
    process.exit(0)
  }
  console.error(`MUTATION ${MUTATE}: 仍然全绿 —— 反证失败（这条分支没被覆盖）`)
  process.exit(1)
}

if (failures.length > 0) {
  console.error(`FAILED ${failures.length}/${total}`)
  for (const f of failures) console.error(`  · ${f}`)
  process.exit(1)
}
console.log(`PASSED ${total}/${total} — ALL T241 CHECKS OK`)
