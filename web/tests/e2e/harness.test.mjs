/**
 * 场景函数自测（协议桩，不是 DFC 服务）。
 *
 * 目的：`run_node_ws_order.mjs` 在没有真实服务时只能走 SKIP，其 scenario 代码路径
 * 从未被执行过。这里用一个纯内存的 HTTP/WS 桩喂它协议帧，确认三个场景的流程与断言
 * 本身能跑通、能失败（桩故意不给 200 时）。
 *
 * 重要：桩模拟的是**我以为的**协议；它不能替代真实服务，报告中不得写成「已连真服务」。
 */
import test from 'node:test'
import assert from 'node:assert/strict'

import { cfg, scenarioExpiry, scenarioOrdering, scenarioRevoke } from './run_node_ws_order.mjs'

class FakeServer {
  constructor() {
    this.sockets = new Set()
    this.rows = [
      { id: 'node-1', revision: 1, status: 'online' },
      { id: 'node-2', revision: 2, status: 'offline' },
    ]
    this.snapshotId = 'snp_1'
    this.freshSnapshotId = 'snp_new'
    this.expiredIds = new Set()
    this.seq = 10
    this.pushes = []
  }

  schedulePush(seq, payload, delayMs) {
    setTimeout(() => {
      for (const socket of this.sockets) {
        if (!socket.subscribed) continue
        socket.deliver({
          type: 'event',
          ts: Date.now(),
          data: { topic: 'nodes', seq, kind: 'node.updated', payload },
        })
      }
    }, delayMs)
    this.seq = Math.max(this.seq, seq)
  }

  handle(socket, frame) {
    if (frame.type === 'auth') {
      socket.token = frame.data && frame.data.token
      setTimeout(() => socket.deliver({ type: 'ready', ts: Date.now(), data: {} }), 0)
      return
    }
    if (frame.type !== 'subscribe') {
      socket.deliver({ type: 'error', id: frame.id, ts: Date.now(), data: { code: 'ws.bad_frame' } })
      return
    }
    const id = frame.id
    const spec = frame.data && frame.data.topics && frame.data.topics[0]
    if (!spec) {
      socket.deliver({ type: 'error', id, ts: Date.now(), data: { code: 'common.bad_param' } })
      return
    }
    if (socket.token === 'revoked') {
      socket.deliver({ type: 'error', id, ts: Date.now(), data: { code: 'ws.forbidden', message: 'forbidden' } })
      return
    }
    if (spec.snapshot_id && this.expiredIds.has(spec.snapshot_id)) {
      socket.deliver({
        type: 'error',
        id,
        ts: Date.now(),
        data: { code: 'common.bad_param', message: 'snapshot_id 不存在、已过期或参数不符' },
      })
      return
    }
    socket.subscribed = true
    socket.deliver({
      type: 'subscribed',
      id,
      ts: Date.now(),
      data: {
        topics: {
          nodes: {
            seq: this.seq,
            replay: 'snapshot',
            payload: {
              snapshot_id: spec.snapshot_id || this.freshSnapshotId,
              items: this.rows,
              total: this.rows.length,
            },
          },
        },
      },
    })
    for (const push of this.pushes.splice(0)) {
      this.schedulePush(push.seq, push.payload, push.delayMs)
    }
  }
}

class FakeSocket {
  constructor(server, url) {
    this.server = server
    this.url = url
    this.readyState = 0
    this.listeners = new Map()
    this.subscribed = false
    server.sockets.add(this)
    setTimeout(() => {
      this.readyState = 1
      this.emit('open', {})
    }, 0)
  }

  addEventListener(type, fn) {
    if (!this.listeners.has(type)) this.listeners.set(type, [])
    this.listeners.get(type).push(fn)
  }

  emit(type, event) {
    for (const fn of this.listeners.get(type) || []) fn(event)
  }

  deliver(frame) {
    if (this.readyState === 3) return
    this.emit('message', { data: JSON.stringify(frame) })
  }

  send(raw) {
    this.server.handle(this, JSON.parse(raw))
  }

  close() {
    this.readyState = 3
    this.emit('close', { code: 1000, reason: 'test' })
  }
}

const server = new FakeServer()

function mockApi(srv) {
  return {
    async request(path, { token = cfg.token } = {}) {
      const url = new URL(path, 'http://mock.local')
      if (url.pathname !== '/api/v1/nodes') {
        return { status: 404, ok: false, json: { code: 1, err: 'common.not_found' }, err: 'common.not_found', text: '' }
      }
      if (token === 'revoked') {
        return {
          status: 403,
          ok: false,
          json: { code: 1, err: 'auth.forbidden', message: '没有节点读取权限' },
          err: 'auth.forbidden',
          text: '',
        }
      }
      const snapshotId = url.searchParams.get('snapshot_id') || ''
      if (snapshotId && srv.expiredIds.has(snapshotId)) {
        return {
          status: 400,
          ok: false,
          json: { code: 1, err: 'common.bad_param', message: 'snapshot 已过期' },
          err: 'common.bad_param',
          text: '',
        }
      }
      return {
        status: 200,
        ok: true,
        json: {
          code: 0,
          data: {
            snapshot_id: snapshotId || srv.snapshotId,
            items: srv.rows,
            total: srv.rows.length,
            page: 1,
            size: 200,
          },
        },
        err: '',
        text: '',
      }
    },
  }
}

function reset() {
  cfg.base = 'http://mock.local'
  cfg.token = 'good-token'
  cfg.authMode = 'token'
  cfg.revokedToken = ''
  cfg.eventWaitMs = 300
  cfg.snapshotWaitMs = 0
  globalThis.WebSocket = class extends FakeSocket {
    constructor(url) {
      super(server, url)
    }
  }
}

test('ordering：两个实例订阅同一快照，乱序回放 seq 单调且终态为最新', async () => {
  reset()
  server.expiredIds.clear()
  server.seq = 10
  server.pushes = [
    { seq: 11, delayMs: 30, payload: { id: 'node-1', revision: 2, status: 'offline' } },
    { seq: 12, delayMs: 60, payload: { id: 'node-2', revision: 3, status: 'online' } },
    { seq: 13, delayMs: 90, payload: { id: 'node-1', revision: 4, status: 'online' } },
  ]
  const result = await scenarioOrdering(mockApi(server))
  assert.equal(result.evidence, 'live')
  assert.ok(result.checks.some((c) => c.includes('真实增量')))
})

test('ordering：服务端没有增量时降级为合成帧并明确标注', async () => {
  reset()
  server.pushes = []
  const result = await scenarioOrdering(mockApi(server))
  assert.equal(result.evidence, 'synthetic')
  assert.ok(result.checks.some((c) => c.includes('合成帧')))
})

test('expiry：HTTP 与 WS 都拒绝旧 snapshot_id，重新订阅拿新快照', async () => {
  reset()
  server.expiredIds.add('snp_old')
  server.snapshotId = 'snp_old'
  const result = await scenarioExpiry(mockApi(server))
  assert.ok(result.checks.some((c) => c.includes('common.bad_param')))
  assert.ok(result.checks.some((c) => c.includes('snp_new')))
})

test('revoke：403 后清空页与 snapshot_id，WS 订阅被拒', async () => {
  reset()
  cfg.revokedToken = 'revoked'
  const result = await scenarioRevoke(mockApi(server))
  assert.equal(result.evidence, 'live')
  assert.ok(result.checks.some((c) => c.includes('ws.forbidden')))
})
