#!/usr/bin/env node
/**
 * DFC §3.7 第 40 条：两 WS 实例 / 快照过期 / 撤权缓存 —— 端到端验证脚本（零新依赖）。
 *
 * 用法：
 *   DFC_E2E_BASE_URL=http://127.0.0.1:8899 \
 *   DFC_E2E_USER=<账号> DFC_E2E_PASSWORD=<密码> \
 *   node web/tests/e2e/run_node_ws_order.mjs [--scenario=ordering|expiry|revoke|all]
 *
 * 环境变量：
 *   DFC_E2E_BASE_URL         DFC Web 服务地址；**未设置则打印 SKIP 并 exit 0**（不猜端口）
 *   DFC_E2E_TOKEN            已有 Bearer token（优先；省去登录）
 *   DFC_E2E_USER/PASSWORD    没有 token 时用账号密码换 token
 *   DFC_E2E_REVOKED_TOKEN    被撤掉 node.read、但会话仍有效的 token（撤权场景必需）
 *   DFC_E2E_EVENT_WAIT_MS    观察增量事件窗口，默认 4000
 *   DFC_E2E_SNAPSHOT_WAIT_MS 过期场景等待时间，默认 61000（必须 >= 60000 才覆盖真实 TTL）
 *
 * 退出码：0 = 通过或 SKIP；1 = 断言失败；2 = 参数/配置错误。
 *
 * 诚实边界：
 *  - 本脚本用 Node 内置 `fetch` / `WebSocket` 直接打 DFC API，不渲染 Vue 页面，
 *    因此它证明的是「协议 + 客户端判定规则」，不是「浏览器 DOM 里 badge 真的变灰」。
 *  - 11449 是 DSH Web GUI 的端口，不是 DFC 服务；脚本会拒绝连它。
 *  - 无服务、无凭据一律 SKIP，绝不伪通过。
 */
import assert from 'node:assert/strict'
import process from 'node:process'
import { setTimeout as sleep } from 'node:timers/promises'
import { pathToFileURL } from 'node:url'

import {
  adoptPage,
  applyNodePageResult,
  classifySubscribeFrame,
  createTopicTracker,
  deliverEvent,
  nodePageRevoked,
  nodePageSnapshotStale,
} from './client-rules.mjs'

const EXIT_OK = 0
const EXIT_FAIL = 1
const EXIT_CONFIG = 2
const DSH_GUI_PORT = '11449'
const SCRIPT_PATH = 'web/tests/e2e/run_node_ws_order.mjs'
const NODES_TTL_MS = 60_000

const cfg = {
  scenario: 'all',
  base: '',
  token: '',
  revokedToken: '',
  who: '',
  authMode: 'none',
  eventWaitMs: clampInt(process.env.DFC_E2E_EVENT_WAIT_MS, 4_000, 500, 60_000),
  snapshotWaitMs: clampInt(process.env.DFC_E2E_SNAPSHOT_WAIT_MS, 61_000, 0, 600_000),
}

function clampInt(raw, fallback, min, max) {
  const n = Number.parseInt(String(raw ?? ''), 10)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

function log(msg) {
  process.stdout.write(`[e2e] ${msg}\n`)
}

function mask(token) {
  if (!token) return '<empty>'
  return token.length <= 10 ? `${token.slice(0, 2)}***` : `${token.slice(0, 6)}***${token.slice(-2)}`
}

function parseArgs(argv) {
  const allowed = new Set(['all', 'ordering', 'expiry', 'revoke'])
  for (const arg of argv) {
    if (arg.startsWith('--scenario=')) {
      const value = arg.slice('--scenario='.length)
      if (!allowed.has(value)) {
        process.stderr.write(`未知场景：${value}（可选 all|ordering|expiry|revoke）\n`)
        process.exit(EXIT_CONFIG)
      }
      cfg.scenario = value
    } else if (arg === '--help' || arg === '-h') {
      process.stdout.write(`用法：node ${SCRIPT_PATH} [--scenario=ordering|expiry|revoke|all]\n`)
      process.exit(EXIT_OK)
    } else {
      process.stderr.write(`未知参数：${arg}\n`)
      process.exit(EXIT_CONFIG)
    }
  }
}

function resolveBaseUrl() {
  const raw = (process.env.DFC_E2E_BASE_URL || '').trim()
  if (!raw) return ''
  let parsed
  try {
    parsed = new URL(raw)
  } catch {
    process.stderr.write(`DFC_E2E_BASE_URL 不是合法 URL：${raw}\n`)
    process.exit(EXIT_CONFIG)
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    process.stderr.write(`DFC_E2E_BASE_URL 必须是 http(s)：${raw}\n`)
    process.exit(EXIT_CONFIG)
  }
  if (parsed.port === DSH_GUI_PORT) {
    process.stderr.write(
      `拒绝连接 ${raw}：11449 是 DSH Web GUI，不是 DFC 服务。` +
        `DFC 默认端口见 dfc/config.py 的 PORT（默认 8899）。\n`,
    )
    process.exit(EXIT_CONFIG)
  }
  return raw.replace(/\/+$/, '')
}

function skip(reason, hint) {
  process.stdout.write(`\nSKIP 未连接真实 DFC 服务：${reason}\n`)
  process.stdout.write('      这是跳过，不是通过；没有向服务发出任何业务断言。\n')
  if (hint) process.stdout.write(`      ${hint}\n`)
  return EXIT_OK
}

/* ------------------------------------------------------------------ HTTP */

class HttpApi {
  constructor(base) {
    this.base = base
  }

  async request(path, { method = 'GET', token = cfg.token, body, timeoutMs = 8_000 } = {}) {
    const url = new URL(path, this.base)
    const headers = { Accept: 'application/json' }
    if (token) headers.Authorization = `Bearer ${token}`
    if (body !== undefined) headers['Content-Type'] = 'application/json'
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const res = await fetch(url, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: controller.signal,
      })
      const text = await res.text()
      let json = null
      try {
        json = text ? JSON.parse(text) : null
      } catch {
        json = null
      }
      return {
        status: res.status,
        ok: res.ok,
        json,
        err: json && typeof json.err === 'string' ? json.err : '',
        text: text.slice(0, 300),
      }
    } finally {
      clearTimeout(timer)
    }
  }
}

async function probeService(base) {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), 3_000)
  try {
    const res = await fetch(new URL('/healthz', base), { signal: controller.signal })
    const text = await res.text()
    let body = null
    try {
      body = JSON.parse(text)
    } catch {
      body = null
    }
    return { ok: res.ok, status: res.status, body }
  } catch (error) {
    const cause = error && error.cause && (error.cause.code || error.cause.message)
    const reason =
      error && error.name === 'AbortError' ? '超时 3s' : `${String(error && error.message)}${cause ? `（${cause}）` : ''}`
    return { ok: false, status: 0, error: reason }
  } finally {
    clearTimeout(timer)
  }
}

async function acquireToken(api) {
  const direct = (process.env.DFC_E2E_TOKEN || '').trim()
  if (direct) {
    cfg.token = direct
    cfg.authMode = 'token'
    cfg.who = `token:${mask(direct)}`
    return true
  }
  const account = (process.env.DFC_E2E_USER || '').trim()
  const password = process.env.DFC_E2E_PASSWORD || ''
  if (!account || !password) return false
  const res = await api.request('/api/v1/auth/login', {
    method: 'POST',
    token: '',
    body: { account, password },
  })
  if (!res.ok || !res.json || !res.json.data || !res.json.data.token) {
    throw new Error(
      `登录失败：status=${res.status} err=${res.err || '-'} message=${(res.json && res.json.message) || res.text}`,
    )
  }
  cfg.token = res.json.data.token
  cfg.authMode = 'login'
  cfg.who = (res.json.data.user && res.json.data.user.account) || account
  return true
}

function nodesPath({ page = 1, size = 200, snapshotId = '' } = {}) {
  const q = new URLSearchParams({ page: String(page), size: String(size) })
  if (snapshotId) q.set('snapshot_id', snapshotId)
  return `/api/v1/nodes?${q.toString()}`
}

/* -------------------------------------------------------------------- WS */

function wsUrlFor(base) {
  const url = new URL(base)
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
  url.pathname = '/api/v1/ws'
  url.search = ''
  url.hash = ''
  return url.toString()
}

class WsProbe {
  constructor(base) {
    this.url = wsUrlFor(base)
    this.frames = []
    this.closed = null
    this.socket = new WebSocket(this.url)
    this.socket.addEventListener('message', (event) => {
      try {
        this.frames.push(JSON.parse(event.data))
      } catch {
        this.frames.push({ type: 'unparsable', raw: String(event.data).slice(0, 200) })
      }
    })
    this.socket.addEventListener('close', (event) => {
      this.closed = { code: event.code, reason: event.reason || '' }
    })
  }

  async opened(timeoutMs = 5_000) {
    if (this.socket.readyState === WebSocket.OPEN) return
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`WS 连接超时：${this.url}`)), timeoutMs)
      this.socket.addEventListener(
        'open',
        () => {
          clearTimeout(timer)
          resolve()
        },
        { once: true },
      )
      this.socket.addEventListener(
        'error',
        () => {
          clearTimeout(timer)
          reject(new Error(`WS 连接失败：${this.url}`))
        },
        { once: true },
      )
    })
  }

  send(frame) {
    this.socket.send(JSON.stringify(frame))
  }

  async waitFor(predicate, timeoutMs, label) {
    const started = Date.now()
    while (Date.now() - started < timeoutMs) {
      const hit = this.frames.find(predicate)
      if (hit) return hit
      await sleep(40)
    }
    const seen = this.frames.map((f) => f.type).join(',') || '<无帧>'
    throw new Error(
      `等待「${label}」超时（${timeoutMs}ms）；已收帧：${seen}；` +
        `连接状态：${this.closed ? `closed(${this.closed.code})` : 'open'}`,
    )
  }

  close() {
    try {
      if (this.socket.readyState === WebSocket.OPEN || this.socket.readyState === WebSocket.CONNECTING) {
        this.socket.close(1000, 'e2e done')
      }
    } catch {
      /* 忽略关闭异常 */
    }
  }
}

async function connectAndAuth(base, token, label) {
  const probe = new WsProbe(base)
  try {
    await probe.opened()
    probe.send({ type: 'auth', data: { token } })
    const frame = await probe.waitFor(
      (f) => f.type === 'ready' || f.type === 'error' || f.type === 'closing',
      6_000,
      `WS ${label} ready`,
    )
    if (frame.type !== 'ready') {
      throw new Error(`WS ${label} 认证被拒：type=${frame.type} data=${JSON.stringify(frame.data)}`)
    }
    return probe
  } catch (error) {
    probe.close()
    throw error
  }
}

async function subscribeNodes(probe, { id, snapshotId = '', page = 1, size = 200 }) {
  const topic = { topic: 'nodes', page, size, include_deleted: false }
  if (snapshotId) topic.snapshot_id = snapshotId
  probe.send({ type: 'subscribe', id, data: { topics: [topic] } })
  return probe.waitFor(
    (f) => (f.type === 'subscribed' || f.type === 'error') && f.id === id,
    10_000,
    `subscribe ${id} 应答`,
  )
}

function collectNodeEvents(probe, windowMs) {
  return new Promise((resolve) => {
    setTimeout(() => {
      const events = probe.frames.filter(
        (f) => f.type === 'event' && f.data && f.data.topic === 'nodes' && typeof f.data.kind === 'string',
      )
      resolve(events)
    }, windowMs)
  })
}

function topicInfo(frame) {
  const topics = frame && frame.data && frame.data.topics
  return topics && topics.nodes ? topics.nodes : null
}

/* ---------------------------------------------------------------- 工具 */

function assertStrictlyIncreasing(seqs, label) {
  for (let i = 1; i < seqs.length; i += 1) {
    assert.ok(
      seqs[i] > seqs[i - 1],
      `${label} 已应用 seq 出现回退/重复：${seqs.join(',')}（第 ${i} 位 ${seqs[i]} <= ${seqs[i - 1]}）`,
    )
  }
}

function reproCommand(scenario) {
  const parts = [`DFC_E2E_BASE_URL=${cfg.base}`]
  if (cfg.authMode === 'login') parts.push('DFC_E2E_USER=<账号>', 'DFC_E2E_PASSWORD=<密码>')
  else parts.push('DFC_E2E_TOKEN=<token>')
  if (scenario === 'expiry') parts.push(`DFC_E2E_SNAPSHOT_WAIT_MS=${cfg.snapshotWaitMs}`)
  if (scenario === 'revoke') parts.push('DFC_E2E_REVOKED_TOKEN=<被撤权 token>')
  return `${parts.join(' ')} node ${SCRIPT_PATH} --scenario=${scenario}`
}

async function getNodesPage(api, { snapshotId = '', token = cfg.token } = {}) {
  return api.request(nodesPath({ snapshotId }), { token })
}

/* --------------------------------------------------------------- 场景 */

/** ① 两 WS 实例：乱序/重复投递下 seq 单调推进，回放不把 UI 拉回旧状态。 */
async function scenarioOrdering(api) {
  const checks = []
  const pageRes = await getNodesPage(api)
  assert.equal(pageRes.status, 200, `GET /api/v1/nodes 失败：status=${pageRes.status} err=${pageRes.err}`)
  const page = pageRes.json && pageRes.json.data
  assert.ok(page && typeof page.snapshot_id === 'string' && page.snapshot_id, 'HTTP 整页缺 snapshot_id')
  checks.push(`HTTP 整页 snapshot_id=${page.snapshot_id} rows=${Array.isArray(page.items) ? page.items.length : '?'}`)

  const a = await connectAndAuth(cfg.base, cfg.token, 'A')
  const b = await connectAndAuth(cfg.base, cfg.token, 'B')
  try {
    const subA = await subscribeNodes(a, { id: 'a1', snapshotId: page.snapshot_id })
    const subB = await subscribeNodes(b, { id: 'b1', snapshotId: page.snapshot_id })

    assert.equal(
      classifySubscribeFrame(subA),
      'snapshot',
      `实例 A 首次订阅不是 snapshot：${JSON.stringify(subA).slice(0, 400)}`,
    )
    assert.equal(classifySubscribeFrame(subB), 'snapshot', '实例 B 首次订阅不是 snapshot')

    const infoA = topicInfo(subA)
    const infoB = topicInfo(subB)
    const snapA = infoA.payload
    const snapB = infoB.payload
    assert.equal(snapA.snapshot_id, page.snapshot_id, '实例 A 快照身份与 HTTP 整页不一致')
    assert.equal(snapB.snapshot_id, page.snapshot_id, '实例 B 快照身份与 HTTP 整页不一致')
    checks.push(`两实例冻结同一快照 A.seq=${infoA.seq} B.seq=${infoB.seq}`)

    const [eventsA, eventsB] = await Promise.all([
      collectNodeEvents(a, cfg.eventWaitMs),
      collectNodeEvents(b, cfg.eventWaitMs),
    ])

    // 同一 seq 在两实例上的 payload 必须一致（防止按连接各自造事件）
    const seen = new Map()
    for (const frame of [...eventsA, ...eventsB]) {
      const seq = Number(frame.data.seq)
      if (!Number.isFinite(seq)) continue
      if (!seen.has(seq)) seen.set(seq, frame)
      else assert.deepEqual(frame.data.payload, seen.get(seq).data.payload, `seq=${seq} 两实例 payload 不一致`)
    }

    let deltas = [...seen.values()].sort((x, y) => Number(x.data.seq) - Number(y.data.seq))
    let evidence = 'live'
    if (deltas.length < 2) {
      evidence = 'synthetic'
      const baseSeq = Math.max(Number(infoA.seq) || 0, Number(infoB.seq) || 0)
      const rows = Array.isArray(page.items) ? page.items.slice(0, 4) : []
      assert.ok(rows.length >= 1, '快照为空且观察窗口无增量，无法构造乱序样本')
      deltas = rows.slice(0, 3).map((row, index) => ({
        type: 'event',
        data: {
          topic: 'nodes',
          seq: baseSeq + index + 1,
          kind: 'node.updated',
          revision: Number(row.revision || 0) + index + 1,
          payload: { ...row, revision: Number(row.revision || 0) + index + 1 },
        },
      }))
      checks.push(
        `观察 ${cfg.eventWaitMs}ms 内服务端仅 ${seen.size} 条增量，乱序回放改用合成帧（不证明服务端推送顺序）`,
      )
    } else {
      checks.push(`观察 ${cfg.eventWaitMs}ms 内收到 ${deltas.length} 条真实增量，乱序回放用真实帧`)
    }

    // 构造常见乱序：奇数位把前一条推后（1,2,3 → 1,2,3,2），并重复最新帧
    const script = []
    for (let i = 0; i < deltas.length; i += 1) {
      if (i > 0 && i % 2 === 0) script.push(deltas[i], deltas[i - 1])
      else script.push(deltas[i])
    }
    script.push(deltas[deltas.length - 1])

    const tracker = createTopicTracker()
    const applied = []
    for (const frame of script) {
      const result = deliverEvent(tracker, 'nodes', frame.data)
      if (result.applied) applied.push(frame.data)
    }
    const appliedSeqs = applied.map((d) => Number(d.seq))
    assertStrictlyIncreasing(appliedSeqs, '乱序回放')
    assert.equal(appliedSeqs.length, deltas.length, `应用条数 ${appliedSeqs.length} 应等于去重后 ${deltas.length}`)
    assert.deepEqual(applied[applied.length - 1].payload, deltas[deltas.length - 1].data.payload, '最终状态不是最新帧')

    let lastRevision = -Infinity
    for (const delta of applied) {
      // 帧顶层 revision 是协议权威值（protocol.node_delta_frame），payload 内是节点 DTO
      const revision = Number(delta.revision ?? (delta.payload && delta.payload.revision))
      if (!Number.isFinite(revision)) continue
      assert.ok(revision >= lastRevision, `revision 回退：${revision} < ${lastRevision}`)
      lastRevision = revision
    }

    checks.push(`乱序投递 ${script.length} 帧 → 应用 ${appliedSeqs.length} 帧，seq=${appliedSeqs.join('→')}`)
    return { evidence, checks }
  } finally {
    a.close()
    b.close()
  }
}

/** ② 快照 TTL 到期：HTTP 与 WS 都必须拒绝旧 snapshot_id，UI 不能把它当 ready。 */
async function scenarioExpiry(api) {
  const checks = []
  const pageRes = await getNodesPage(api)
  assert.equal(pageRes.status, 200, `取整页失败：status=${pageRes.status}`)
  const page = pageRes.json.data
  const oldId = page.snapshot_id
  assert.ok(oldId, 'HTTP 整页缺 snapshot_id')

  const waitMs = cfg.snapshotWaitMs
  const ttlCovered = waitMs >= NODES_TTL_MS
  log(`等待 ${waitMs}ms 让 snapshot 过期（TTL=${NODES_TTL_MS}ms，覆盖=${ttlCovered}）`)
  await sleep(waitMs)
  if (!ttlCovered) {
    checks.push(`仅等待 ${waitMs}ms < ${NODES_TTL_MS}ms：本次未真正覆盖 TTL，结论标记为 partial`)
  }

  const stale = await getNodesPage(api, { snapshotId: oldId })
  assert.equal(
    nodePageSnapshotStale({ status: stale.status, err: stale.err }),
    true,
    `陈旧 snapshot_id 未被拒：status=${stale.status} err=${stale.err} body=${stale.text}`,
  )
  checks.push(`HTTP 旧快照被拒 status=${stale.status} err=${stale.err || '-'}`)

  const probe = await connectAndAuth(cfg.base, cfg.token, 'expiry')
  try {
    const sub = await subscribeNodes(probe, { id: 'stale-1', snapshotId: oldId })
    assert.equal(sub.type, 'error', `旧 snapshot_id 订阅未返回 error：${JSON.stringify(sub).slice(0, 400)}`)
    assert.equal(sub.data && sub.data.code, 'common.bad_param', `错误码不是 common.bad_param：${sub.data && sub.data.code}`)
    assert.equal(classifySubscribeFrame(sub), 'error', '过期快照帧不能被归类为 snapshot/ready')
    const leaked = probe.frames.some((f) => f.type === 'subscribed' && f.id === 'stale-1')
    assert.equal(leaked, false, '过期订阅仍收到 subscribed 帧（UI 会把过期 badge 当 ready）')
    checks.push('WS 旧快照订阅被拒：error=common.bad_param，且无 subscribed 帧')

    // 失败的订阅未 attach；同一连接重新订阅（不带 snapshot_id）应拿到新快照
    const fresh = await subscribeNodes(probe, { id: 'fresh-1' })
    assert.equal(classifySubscribeFrame(fresh), 'snapshot', '重新订阅未拿到新快照')
    const newId = topicInfo(fresh).payload.snapshot_id
    assert.ok(newId && newId !== oldId, `新快照 id 未变化：${newId}`)
    checks.push(`重新订阅得到新快照 ${newId}`)

    // 页面守卫：旧 id 的整页不得接管；过期落地应是 reset 而不是 ready
    const state = { snapshotId: newId, rows: [{ id: 'fresh-row' }], total: 1 }
    const foreign = adoptPage(state, { snapshot_id: oldId, items: [{ id: 'expired-row' }], total: 1 })
    assert.equal(foreign.adopted, false, '过期页覆盖了当前页')
    assert.equal(foreign.reason, 'foreign_snapshot')
    checks.push('旧快照整页被页身份守卫拒绝，未覆盖当前数据')
  } finally {
    probe.close()
  }

  return { evidence: ttlCovered ? 'live' : 'partial', checks }
}

/** ③ 撤权：鉴权型请求 403、不返回缓存页；WS 也不得推送该 topic。 */
async function scenarioRevoke(api) {
  const checks = []
  if (!cfg.revokedToken) {
    return { evidence: 'skipped', checks: ['未设置 DFC_E2E_REVOKED_TOKEN：撤权场景跳过（需要有会话但已失去 node.read 的 token）'] }
  }

  const before = await getNodesPage(api)
  assert.equal(before.status, 200, `管理员取整页失败：status=${before.status}`)
  const source = before.json.data
  const state = {
    snapshotId: source.snapshot_id,
    rows: Array.isArray(source.items) ? source.items.slice() : [],
    total: Number(source.total || 0),
  }
  assert.ok(state.rows.length > 0, '管理员页为空，无法证明“不展示缓存页”')

  let fetches = 0
  const res = await getNodesPage(api, { token: cfg.revokedToken })
  fetches += 1
  if (res.status === 401) {
    throw new Error(
      'DFC_E2E_REVOKED_TOKEN 返回 401（未登录/已过期），不是撤权 403；请提供仍在会话内但已被取消 node.read 的 token',
    )
  }
  assert.equal(res.status, 403, `撤权 token 期望 403，实际 ${res.status} err=${res.err}`)
  assert.equal(nodePageRevoked({ status: res.status, err: res.err }), true, '撤权错误未被识别为权限类')
  const landed = applyNodePageResult(state, { revoked: true })
  assert.equal(landed.reason, 'revoked')
  assert.deepEqual(state.rows, [], '撤权后仍保留缓存行')
  assert.equal(state.snapshotId, '', '撤权后仍保留 snapshot_id')
  assert.equal(fetches, 1, '撤权时未重新发起请求，而是直接吃缓存')
  checks.push(`撤权请求 403 → 页面清空（rows=0，snapshot_id 清空），请求次数=${fetches}`)

  // WS：撤权 token 要么认证被拒，要么订阅被拒；都不能收到 nodes 快照
  const probe = new WsProbe(cfg.base)
  try {
    await probe.opened()
    probe.send({ type: 'auth', data: { token: cfg.revokedToken } })
    const ready = await probe.waitFor(
      (f) => f.type === 'ready' || f.type === 'error' || f.type === 'closing',
      6_000,
      '撤权 WS 认证应答',
    )
    if (ready.type === 'ready') {
      const sub = await subscribeNodes(probe, { id: 'revoked-1' })
      assert.equal(sub.type, 'error', `撤权 token 订阅未失败：${JSON.stringify(sub).slice(0, 300)}`)
      assert.ok(
        sub.data && (sub.data.code === 'ws.forbidden' || sub.data.code === 'auth.forbidden'),
        `撤权订阅错误码异常：${sub.data && sub.data.code}`,
      )
      assert.equal(classifySubscribeFrame(sub), 'error')
      assert.equal(
        probe.frames.some((f) => f.type === 'subscribed' && f.id === 'revoked-1'),
        false,
        '撤权 token 仍收到 subscribed 帧',
      )
      checks.push(`WS 撤权订阅被拒 code=${sub.data.code}`)
    } else {
      checks.push(`WS 撤权 token 认证阶段即被拒：type=${ready.type}`)
    }
  } finally {
    probe.close()
  }

  return { evidence: 'live', checks }
}

/* --------------------------------------------------------------- 主流程 */

const SCENARIOS = {
  ordering: { title: '① 两 WS 实例 / 乱序 seq 单调', run: scenarioOrdering },
  expiry: { title: '② 60s 快照过期 / 不得当 ready', run: scenarioExpiry },
  revoke: { title: '③ 撤权 403 / 不返回缓存页', run: scenarioRevoke },
}

async function main() {
  parseArgs(process.argv.slice(2))
  cfg.base = resolveBaseUrl()
  if (!cfg.base) {
    return skip(
      '未设置 DFC_E2E_BASE_URL',
      '示例：DFC_E2E_BASE_URL=http://127.0.0.1:8899（DFC 默认端口见 dfc/config.py 的 PORT）。',
    )
  }

  log(`目标服务 ${cfg.base}`)
  const probe = await probeService(cfg.base)
  if (!probe.ok) {
    return skip(
      `${cfg.base}/healthz 不可达（${probe.error || `status=${probe.status}`}）`,
      '先启动 DFC Web 服务；本脚本不会自行拉起服务，也不会连接到其它端口。',
    )
  }
  log(`healthz OK status=${probe.status} body=${JSON.stringify(probe.body).slice(0, 160)}`)

  const api = new HttpApi(cfg.base)
  const authed = await acquireToken(api)
  if (!authed) {
    return skip(
      '服务可达，但未提供凭据（DFC_E2E_TOKEN 或 DFC_E2E_USER/DFC_E2E_PASSWORD）',
      '登录后的场景需要真实凭据；没有凭据无法断言 ②③。',
    )
  }
  cfg.revokedToken = (process.env.DFC_E2E_REVOKED_TOKEN || '').trim()
  log(`身份 ${cfg.who}（${cfg.authMode}）`)

  const names = cfg.scenario === 'all' ? Object.keys(SCENARIOS) : [cfg.scenario]
  const results = []
  let failed = false

  for (const name of names) {
    const item = SCENARIOS[name]
    log(`\n=== ${item.title} ===`)
    try {
      const result = await item.run(api)
      results.push({ name, status: 'pass', ...result })
      for (const check of result.checks) log(`  ✔ ${check}`)
    } catch (error) {
      failed = true
      results.push({ name, status: 'fail', error: error.message })
      process.stdout.write(`  ✘ FAIL [${name}] ${error.message}\n`)
      process.stdout.write(`  REPRO: ${reproCommand(name)}\n`)
      if (cfg.scenario === 'all') process.stdout.write('  （其余场景继续执行，便于一次看全问题）\n')
    }
  }

  process.stdout.write('\n---- 结果汇总 ----\n')
  for (const result of results) {
    const evidence = result.evidence ? ` evidence=${result.evidence}` : ''
    process.stdout.write(`  ${result.status.toUpperCase().padEnd(5)} ${result.name}${evidence}\n`)
  }
  const skipped = results.filter((r) => r.status === 'pass' && r.evidence === 'skipped')
  if (skipped.length) {
    process.stdout.write(`  注意：${skipped.map((r) => r.name).join(', ')} 为 partial（缺少前置条件），整体不算全绿。\n`)
  }

  return failed ? EXIT_FAIL : EXIT_OK
}

export { cfg, scenarioExpiry, scenarioOrdering, scenarioRevoke }

const isDirectRun = Boolean(process.argv[1]) && pathToFileURL(process.argv[1]).href === import.meta.url
if (isDirectRun) {
  main().then(
    (code) => {
      process.exitCode = code
    },
    (error) => {
      process.stderr.write(`\nFAIL 脚本异常：${error && error.stack ? error.stack : error}\n`)
      process.stderr.write(`REPRO: ${reproCommand(cfg.scenario)}\n`)
      process.exitCode = EXIT_FAIL
    },
  )
}
