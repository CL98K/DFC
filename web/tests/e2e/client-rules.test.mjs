import test from 'node:test'
import assert from 'node:assert/strict'

import {
  applyNodePageResult,
  adoptPage,
  classifySubscribeFrame,
  createTopicTracker,
  deliverEvent,
  nodePageRevoked,
  nodePageSnapshotStale,
  resetPage,
} from './client-rules.mjs'

function ev(kind, seq, payload = {}, topicSeq = seq) {
  return { topic: 'nodes', seq: topicSeq, kind, payload }
}

test('seq 去重：乱序到达只按最大已处理 seq 前进，不回退', () => {
  const t = createTopicTracker()
  const order = [5, 3, 9, 7, 9, 1, 12, 11]
  const applied = []
  for (const seq of order) {
    if (deliverEvent(t, 'nodes', ev('node.updated', seq, { id: 'n' + seq })).applied) {
      applied.push(seq)
    }
  }
  assert.deepEqual(applied, [5, 9, 12], '被打乱的 3/7/1/11 必须全部丢弃')
  assert.equal(t.topics.get('nodes'), 12)
  for (let i = 1; i < applied.length; i += 1) {
    assert.ok(applied[i] > applied[i - 1], '已应用 seq 必须严格单调')
  }
})

test('seq 相等（重连重放同一帧）只应用一次', () => {
  const t = createTopicTracker()
  const first = deliverEvent(t, 'nodes', ev('node.updated', 42, { id: 'a', revision: 3 }))
  const replay = deliverEvent(t, 'nodes', ev('node.updated', 42, { id: 'a', revision: 3 }))
  assert.equal(first.applied, true)
  assert.equal(replay.applied, false)
  assert.equal(replay.reason, 'stale_seq')
  assert.equal(t.applied.length, 1)
})

test('log 事件 seq 为 null：不推进状态、不被当成回退', () => {
  const t = createTopicTracker()
  deliverEvent(t, 'nodes', ev('nodes.snapshot', 10))
  const log = deliverEvent(t, 'nodes', ev('log.appended', null))
  assert.equal(log.applied, false)
  assert.equal(log.reason, 'no_seq')
  assert.equal(t.topics.get('nodes'), 10)
  assert.equal(deliverEvent(t, 'nodes', ev('node.updated', 11)).applied, true)
})

test('topic.revoked：清掉该 topic 序号并提示，恢复的旧 seq 不再被信任', () => {
  const t = createTopicTracker()
  deliverEvent(t, 'nodes', ev('node.updated', 30))
  const r = deliverEvent(t, 'nodes', { topic: 'nodes', seq: null, kind: 'topic.revoked', payload: {} })
  assert.equal(r.reason, 'revoked')
  assert.deepEqual(t.revoked, ['nodes'])
  assert.equal(t.topics.has('nodes'), false)
  assert.ok(t.lastMessage.includes('nodes'))
  // 撤权后即使收到更小 seq 也按新基线接受，避免永久卡死
  assert.equal(deliverEvent(t, 'nodes', ev('node.updated', 1)).applied, true)
})

test('applyNodePageResult：撤权→清空页与 snapshot_id，不保留缓存', () => {
  const state = { snapshotId: 'snp_old', rows: [{ id: 'n1' }, { id: 'n2' }], total: 2 }
  const applied = applyNodePageResult(state, { revoked: true })
  assert.equal(applied.reason, 'revoked')
  assert.deepEqual(state.rows, [])
  assert.equal(state.snapshotId, '')
  assert.equal(state.total, 0)
})

test('applyNodePageResult：页身份不一致的整页不接管', () => {
  const state = { snapshotId: 'snp_A', rows: [{ id: 'mine' }], total: 1 }
  const r = applyNodePageResult(state, {
    data: { snapshot_id: 'snp_B', items: [{ id: 'foreign' }], total: 9 },
  })
  assert.equal(r.applied, false)
  assert.equal(r.reason, 'foreign_snapshot')
  assert.deepEqual(state.rows, [{ id: 'mine' }])
  assert.equal(state.snapshotId, 'snp_A')
})

test('adoptPage：首次整页接管并记录身份，resetPage 清空', () => {
  const state = { snapshotId: '', rows: [], total: 0 }
  assert.equal(adoptPage(state, { snapshot_id: 'snp_1', items: [{ id: 'a' }], total: 1 }).adopted, true)
  assert.equal(state.snapshotId, 'snp_1')
  assert.equal(state.rows.length, 1)
  resetPage(state)
  assert.equal(state.snapshotId, '')
  assert.deepEqual(state.rows, [])
})

test('nodePageRevoked / nodePageSnapshotStale 与后端错误口径一致', () => {
  assert.equal(nodePageRevoked({ status: 403, err: 'auth.forbidden' }), true)
  assert.equal(nodePageRevoked({ status: 415 }), true)
  assert.equal(nodePageRevoked({ status: 401, err: 'auth.unauthorized' }), false, '401 是未登录，不是撤权')
  assert.equal(nodePageRevoked({ status: 500, err: 'node.internal' }), false)

  assert.equal(nodePageSnapshotStale({ status: 400, err: 'common.bad_param' }), true)
  assert.equal(nodePageSnapshotStale({ status: 404, err: 'node.snapshot_not_found' }), true)
  assert.equal(nodePageSnapshotStale({ status: 200 }), false)
})

test('classifySubscribeFrame：过期快照只能落到 error，绝不当 ready 快照', () => {
  const stale = { type: 'error', id: 's1', data: { code: 'common.bad_param' } }
  assert.equal(classifySubscribeFrame(stale), 'error')
  assert.notEqual(classifySubscribeFrame(stale), 'snapshot')

  assert.equal(
    classifySubscribeFrame({
      type: 'subscribed',
      id: 's1',
      data: { topics: { nodes: { seq: 7, replay: 'snapshot', payload: { snapshot_id: 'snp_1' } } } },
    }),
    'snapshot',
  )
  assert.equal(
    classifySubscribeFrame({
      type: 'subscribed',
      id: 's1',
      data: { topics: { nodes: { seq: 7, replay: 'resync', payload: {} } } },
    }),
    'resync',
  )
  assert.equal(classifySubscribeFrame(null), 'none')
})
