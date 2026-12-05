// task-110 夹具：从 Nodes.vue 里抽出新增的展示 helper，用真实 parseTs 跑断言
import fs from 'node:fs'
import { parseTs } from '../src/utils/format.js'

const P = new URL('../src/views/prod/Nodes.vue', import.meta.url)
const src = fs.readFileSync(P, 'utf8')

const start = src.indexOf('const HEARTBEAT_TIMEOUT_MS')
if (start < 0) throw new Error('helper 块起点没找到')
const hbIdx = src.indexOf('function heartbeatStale(row) {')
if (hbIdx < 0) throw new Error('heartbeatStale 没找到')
const end = src.indexOf('\n}\n', hbIdx)
if (end < 0) throw new Error('heartbeatStale 结束没找到')
const block = src.slice(start, end + 3)

// logicalCoresOf 在 helper 块之前定义，测试里注入等价实现（与文件内一致）
const logicalCoresOf = (row) => {
  if (!row) return null
  if (typeof row.cpu_logical_cores === 'number') return row.cpu_logical_cores
  if (typeof row.cpu_cores === 'number') return row.cpu_cores
  return null
}

const factory = new Function(
  'parseTs',
  'logicalCoresOf',
  `${block}\nreturn { HEARTBEAT_TIMEOUT_MS, HEARTBEAT_HINT, isBlank, stampText, pctText, gbText, coresText, heartbeatAgeMs, heartbeatStale }`,
)
const H = factory(parseTs, logicalCoresOf)

let pass = 0
function eq(name, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want)
  if (!ok) {
    console.error(`FAIL ${name}: got ${JSON.stringify(got)} want ${JSON.stringify(want)}`)
    process.exitCode = 1
    return
  }
  pass += 1
}

// 阈值常量与契约 §9.6 一致
eq('HEARTBEAT_TIMEOUT_MS = 180000', H.HEARTBEAT_TIMEOUT_MS, 180000)
eq('isBlank(null)', H.isBlank(null), true)
eq('isBlank(undefined)', H.isBlank(undefined), true)
eq('isBlank(0)', H.isBlank(0), false)
eq('isBlank("")', H.isBlank(''), true)

// 时间戳：缺失 —，后端原样格式保留，ISO 归一化
eq('stampText(null)', H.stampText(null), '—')
eq('stampText(undefined)', H.stampText(undefined), '—')
eq('stampText(后端格式)', H.stampText('2026-11-28 15:39:07'), '2026-11-28 15:39:07')
eq('stampText(ISO)', H.stampText('2026-11-28T15:39:07.123456'), '2026-11-28 15:39:07')

// 百分比：null 绝不渲染成 0
eq('pctText(null)', H.pctText(null), '—')
eq('pctText(0)', H.pctText(0), '0%')
eq('pctText(37.5)', H.pctText(37.5), '37.5%')

// 内存总量 MB→GB 1 位小数
eq('gbText(null)', H.gbText(null), '—')
eq('gbText(2048)', H.gbText(2048), '2.0 GB')
eq('gbText(16384)', H.gbText(16384), '16.0 GB')
eq('gbText(1024)', H.gbText(1024), '1.0 GB')

// 核数
eq('coresText({cpu_logical_cores:8})', H.coresText({ cpu_logical_cores: 8 }), '8 核')
eq('coresText({cpu_cores:4})', H.coresText({ cpu_cores: 4 }), '4 核')
eq('coresText({})', H.coresText({}), '—')
eq('coresText(null)', H.coresText(null), '—')

// 心跳超时：在线 + 超过 180 秒才算
const nowMs = Date.now()
const sh = (ms) => {
  const d = new Date(ms + 8 * 3600 * 1000)
  const p = (x) => String(x).padStart(2, '0')
  return `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`
}
eq('心跳 8 小时前 + 在线 → 超时', H.heartbeatStale({ status: 'online', heartbeat_at: '2026-11-28 15:39:07' }), true)
eq('心跳 30 秒前 + 在线 → 不超时', H.heartbeatStale({ status: 'online', heartbeat_at: sh(nowMs - 30 * 1000) }), false)
eq('心跳 179 秒前 + 在线 → 不超时', H.heartbeatStale({ status: 'online', heartbeat_at: sh(nowMs - 179 * 1000) }), false)
eq('心跳 181 秒前 + 在线 → 超时', H.heartbeatStale({ status: 'online', heartbeat_at: sh(nowMs - 181 * 1000) }), true)
eq('心跳 181 秒前 + 失联 → 不再提示', H.heartbeatStale({ status: 'lost', heartbeat_at: sh(nowMs - 181 * 1000) }), false)
eq('心跳为空 + 在线 → 不提示', H.heartbeatStale({ status: 'online', heartbeat_at: null }), false)
eq('heartbeatAgeMs(坏值)', H.heartbeatAgeMs({ heartbeat_at: 'nonsense' }), null)

// 模板接线（静态断言，保证这些 helper 真的被用上，而不是死代码）
const must = [
  'detailRow.install_dir',
  'dash(detailRow.ssh_port)',
  'detailRow.credentials_updated_at',
  'stampText(detailRow.heartbeat_at)',
  'sinceText(detailRow.heartbeat_at)',
  'pctText(detailRow.cpu)',
  'pctText(detailRow.mem)',
  'gbText(detailRow.mem_total_mb)',
  'coresText(detailRow)',
  'heartbeatStale(row)',
  'heartbeatStale(detailRow)',
  ':content="HEARTBEAT_HINT"',
  '节点尚未上报硬件采样（等待节点心跳上报后自动出现）。',
  '该平台安装链未验收，不受理安装',
  '源码包暂不可取',
  'bundle.contains?.length',
  'platformSupported',
  'canSeeDeleted',
  '仅超级管理员与审计员可查看已删除节点',
  'includeDeleted: canSeeDeleted.value && showDeleted.value',
  'isBlank(row.cpu) && isBlank(row.mem) && isBlank(row.mem_total_mb)',
]
for (const m of must) {
  if (!src.includes(m)) {
    console.error(`FAIL 模板/脚本缺少：${m}`)
    process.exitCode = 1
  } else pass += 1
}

// 反例：这些旧写法不该再出现
const banned = [
  "numOrUnknown(detailRow.cpu, '%')",
  "numOrUnknown(detailRow.mem, '%')",
  "numOrUnknown(detailRow.mem_total_mb, ' MB')",
  "detailRow.heartbeat_at || '未知'",
  'includeDeleted: isSuper.value && showDeleted.value',
  'bundle.contains.length',
]
for (const b of banned) {
  if (src.includes(b)) {
    console.error(`FAIL 旧写法仍存在：${b}`)
    process.exitCode = 1
  } else pass += 1
}

console.log(`assertions passed: ${pass}`)
console.log(process.exitCode ? 'NODES DETAIL CHECKS FAILED' : 'ALL NODES DETAIL CHECKS OK')
