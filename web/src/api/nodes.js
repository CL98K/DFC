/**
 * 节点相关接口（薄封装：鉴权、信封与错误语义仍由 client.js 决定，这里不改协议）
 *
 * 契约：docs/design/接口契约.md §9.6（节点）/ §9.6（bootstrap）/ §9.13.1（维护操作）/
 *       §9.13.2（交互终端，700-702 行端点、1864-1882 行帧协议）
 *  · GET    /nodes?include_deleted=true        已删除节点历史（O 权限）
 *  · POST   /nodes                             登记节点
 *           {name!,ip!,install_dir!,ssh_port?,username!,password!,os?,arch?}
 *  · PUT    /nodes/{id}                       编辑基本信息（I；UI 需求，契约待登记）
 *  · PUT    /nodes/{id}/credentials            替换凭据 {username!,password!}（I；只回非秘密回执）
 *  · DELETE /nodes/{id}                        I；{expected_control_revision}（服务端自动分流 200 清理 / 202 卸载）
 *  · GET    /nodes/{id}/bootstrap              按平台给安装元数据（制品与预检要求），只读
 *  · GET    /nodes/{id}/processes              最近一次进程快照 {sampled_at,quality,quality_reason,processes}
 *  · PUT    /nodes/{id}/quota                  {quota,expected_revision}
 *  · GET|POST /nodes/{id}/operations           维护操作登记与进度（另见 §9.13.1）
 *  · POST   /nodes/{id}/terminal-sessions      交互终端建会话（I；只登记会话与配额，不传主机/账号/口令）
 *  · WS     /api/v1/node-terminal/{session_id} 交互终端帧通道（首帧认证；帧协议见 §9.13.2）
 *  · GET    /nodes/{id}/terminal-sessions/{sid} 会话元数据（只读，只回状态与关闭原因）
 *
 * 本层不自动重试：超时/断网的结果未知由页面提示用户先确认状态。
 * 节点运行日志不在这里：旧 `GET /nodes/{id}/logs` 已按契约 :1338 / :2007 下线
 * （整节点文本下载被禁止），读取走 `@/api/serviceLog.js` 的 `/nodes/{id}/runtime-logs`。
 */
import api from './client'

const base = (id) => `/nodes/${encodeURIComponent(id)}`

/**
 * 节点列表（契约 §9.6）：`GET /nodes?page&size&status&include_deleted&snapshot_id`
 * 返回信封 `{items,total,page,size,online_count,snapshot_id,revision}`。
 *
 * 翻页时把上一页拿到的 `snapshotId` 原样带回，服务端就在同一份冻结清单里取下一个
 * 窗口，期间新增/删除节点不会让这一轮翻页重漏。快照 60 秒固定到期、每会话最多两页，
 * 失效后返回 404 `node.snapshot_not_found`：此时去掉 `snapshotId` 重新取第一页。
 * `includeDeleted` 仅在有历史查询权限时由页面传入。
 */
export function listNodes({ includeDeleted = false, page = 1, size = 10, status = '', snapshotId = '' } = {}) {
  const query = { page, size }
  if (status) query.status = status
  if (includeDeleted) query.include_deleted = true
  if (snapshotId) query.snapshot_id = snapshotId
  return api.get('/nodes', { query })
}

/**
 * 登记节点：`{name,ip,install_dir,ssh_port,username,password,os,arch}`。
 * 只登记平台侧记录，不连目标机器；`ssh_port` 省略时由服务端取 22。
 * 账号口令只在这一次请求里出现，响应不带任何凭据形态，页面也不回显。
 */
export function createNode(body, { idempotencyKey } = {}) {
  // 创建是「写意图」：契约 §5.3 要求带 Idempotency-Key，缺键服务端回
  // 400 `common.bad_param`「这次提交缺少重复提交标记」。裸 `api.post` 不带键，
  // 会让「新建节点」在界面上直接失败，故这里必须走 idempotentPost。
  return api.idempotentPost('/nodes', body, { idempotencyKey })
}

/**
 * 替换节点凭据（契约 §9.6）：`{username,password}` 成对写入，必须带 `Idempotency-Key`。
 * 成功只返回非秘密回执 `{node_id,credentials_updated_at,revision}`；
 * 不提供读取/部分更新/清空，页面绝不回显任何凭据。
 */
export function replaceNodeCredentials(nodeId, { username, password }, { idempotencyKey } = {}) {
  return api.idempotentPut(`${base(nodeId)}/credentials`, { username, password }, { idempotencyKey })
}

/**
 * 删除节点：只提交 CAS 修订号，不再由前端选择处理方式——服务端按节点事实自动分流。
 * 200 `{state:"deleted"}` 表示从未安装成功、记录已直接清理；
 * 202 表示已受理卸载意图，真正的删除由固定 OS 执行器完成并回核，进度见维护面板。
 */
export function deleteNode(nodeId, { expectedRevision }, options) {
  return api.idempotentDel(
    base(nodeId),
    { expected_control_revision: expectedRevision },
    options,
  )
}

/**
 * 编辑节点基本信息（名称 / 地址 / 平台 / 架构 / 安装目录 / SSH 端口）。
 * 契约尚未登记该入口（见 docs/impl/文档与实现差异.md）；凭据仍只走
 * `PUT /nodes/{id}/credentials`，这里不接受账号口令。需要幂等键（I）。
 */
export function updateNode(nodeId, body, { idempotencyKey } = {}) {
  return api.idempotentPut(base(nodeId), body, { idempotencyKey })
}

/** 安装元数据：制品清单、摘要、大小与运行时预检要求（只读，不触发任何动作） */
export const getNodeBootstrap = (nodeId) => api.get(`${base(nodeId)}/bootstrap`)

/** 最近一次授权进程快照（GET 不探测目标机） */
export const getNodeProcesses = (nodeId) => api.get(`${base(nodeId)}/processes`)

/** 调整配额（版本号 CAS；相同值也算一次修改） */
export function putNodeQuota(nodeId, { quota, expectedRevision }) {
  return api.put(`${base(nodeId)}/quota`, { quota, expected_revision: expectedRevision })
}

// ---- 节点令牌（§9.7）：接入指引里签发一次性令牌，清单只读 ----

export const listNodeIdentities = (nodeId, query) => api.get(`${base(nodeId)}/identities`, { query })

export function issueNodeToken(nodeId, body, { idempotencyKey } = {}) {
  return api.action(`${base(nodeId)}/identities`, body, { idempotencyKey })
}

// ---- 维护操作（§9.13.1）：kind 闭集 install/stop/uninstall/drain/resume ----

export const listNodeOperations = (nodeId, query) => api.get(`${base(nodeId)}/operations`, { query })

export const getNodeOperation = (nodeId, operationId) =>
  api.get(`${base(nodeId)}/operations/${encodeURIComponent(operationId)}`)

export const getNodeOperationEvents = (nodeId, operationId, query) =>
  api.get(`${base(nodeId)}/operations/${encodeURIComponent(operationId)}/events`, { query })

/** 登记一次维护操作；`idempotencyKey` 由调用方按「同一意图」复用 */
export function registerNodeOperation(nodeId, body, { idempotencyKey } = {}) {
  return api.action(`${base(nodeId)}/operations`, body, { idempotencyKey })
}

// ---- 交互终端（§9.13.2）：一次会话一个 PTY，断线即关闭；不重连、不回放、输出不留存 ----

/**
 * 登记一个交互终端会话（标 `I`）。只登记会话与配额预留，
 * 主机/账号/口令一律不从浏览器传（服务端按节点登记信息自行连接）。
 * 返回 `{session_id,node_id,state,created_at,expires_at,ws_path,transport,audit_is_not_isolation,notice}`。
 */
export function createNodeTerminalSession(nodeId, { expectedControlRevision, idempotencyKey } = {}) {
  const body = {}
  if (expectedControlRevision !== undefined && expectedControlRevision !== null) {
    body.expected_control_revision = expectedControlRevision
  }
  return api.idempotentPost(`${base(nodeId)}/terminal-sessions`, body, { idempotencyKey })
}

/** 会话元数据（只读：状态、关闭码与原因、最后确认序号；不回显任何命令正文） */
export const getNodeTerminalSession = (nodeId, sessionId) =>
  api.get(`${base(nodeId)}/terminal-sessions/${encodeURIComponent(sessionId)}`)

/**
 * 帧通道地址：`wsPath` 由建会话回执给出（已含 `/api/v1` 前缀）。
 * 页面走 https 时用 wss；已经是绝对地址就原样返回；取不到路径返回 ''（调用方按空处理）。
 */
export function nodeTerminalWsUrl(wsPath) {
  const path = String(wsPath || '')
  if (!path) return ''
  if (/^wss?:\/\//i.test(path)) return path
  const proto = typeof location !== 'undefined' ? location.protocol : 'http:'
  const host = typeof location !== 'undefined' ? location.host : ''
  const scheme = proto === 'https:' ? 'wss' : 'ws'
  return `${scheme}://${host}${path.charAt(0) === '/' ? path : `/${path}`}`
}

// ---------------------------------------------------------------- 冻结页兜底
/**
 * 实时通道的预算常量（后端定义；前端只能取更小值，不许放大）：
 * · `dfc/services/realtime/protocol.py:28` `MAX_FRAME_BYTES = 64 * 1024` —— 单帧上限，
 *   超了就整帧丢弃（`web/src/realtime/client.js` 的 MAX_FRAME_BYTES 同值）；
 * · `dfc/services/realtime/protocol.py:36` `QUEUE_MAX_BYTES = 8 * 1024 * 1024` —— 单连接
 *   队列上限，订阅者积压超了只保留最新快照（慢消费者策略，`hub.py`）；
 * · `dfc/services/realtime/protocol.py:116` `NODES_SNAPSHOT_BUDGET_BYTES = MAX_FRAME_BYTES`
 *   —— 节点快照的单帧预算。
 * 一页 200 台节点的 JSON 很容易破 64 KiB，这种页根本进不了帧通道：此时既不能把页丢掉，
 * 也不能换个新页，只能拿同一个 `snapshot_id` 走 HTTP 把这份冻结页取回来。
 */
export const NODES_FRAME_BUDGET_BYTES = 64 * 1024
export const NODES_QUEUE_BUDGET_BYTES = 8 * 1024 * 1024
export const NODES_PAGE_BUDGET_BYTES = NODES_FRAME_BUDGET_BYTES

/** 一页节点 payload 的 UTF-8 字节数（与后端 `frame_size` 同口径：按编码后的字节算） */
export function nodePageBytes(page) {
  if (!page || typeof page !== 'object') return 0
  let text = ''
  try {
    text = JSON.stringify(page) || ''
  } catch (e) {
    return 0
  }
  if (!text) return 0
  if (typeof TextEncoder === 'function') return new TextEncoder().encode(text).length
  return text.length
}

/** 整页是否超单帧预算（超了就别指望帧通道能送出整页） */
export function nodePageOverBudget(page) {
  return nodePageBytes(page) > NODES_PAGE_BUDGET_BYTES
}

/** 撤权（403/415 或权限类错误码）：本地页必须清空，不许继续展示旧缓存 */
export function nodePageRevoked(e) {
  if (!e) return false
  const status = Number(e.status || 0)
  if (status === 403 || status === 415) return true
  const err = String(e.err || '')
  return err === 'auth.forbidden' || err === 'node.forbidden' || err === 'ws.forbidden'
}

/** 冻结页身份失效：400 参数不符（§9.6 :1279）/ 404 `node.snapshot_not_found` */
export function nodePageSnapshotStale(e) {
  if (!e) return false
  const err = String(e.err || '')
  if (err === 'node.snapshot_not_found') return true
  return Number(e.status || 0) === 400
}

/**
 * 取一页节点，带冻结页兜底（§9.6 :1278-1279 与 §7.6 的 WS 兜底是同一条规则）。
 *
 * 返回 `{data, snapshotId, refetched, clearedSnapshot, revoked}`：
 * · `frame` 可用（未溢出、未超预算）：直接用它，不再多发请求，页身份取帧里的
 *   `snapshot_id`；
 * · `frameDropped`（队列把整页挤掉）或 `frame` 整页超单帧预算：整页**没进来**，于是用
 *   同一个 `snapshot_id`、同样的 page/size/status/include_deleted 重发一次 HTTP，把这份
 *   冻结页取回来 —— 不丢页，也不换新页；
 * · 页身份失效（400/404）：那份冻结页已被淘汰，清掉 id 按同样窗口重取新页，置
 *   `clearedSnapshot`；
 * · 撤权（403/415）：不抛错，返回 `revoked` 与空页，由页面清空本地行。
 */
export async function loadNodePage(params = {}, { fetchPage = listNodes, frame = null, frameDropped = false } = {}) {
  const query = {
    page: Math.max(1, Number(params.page) || 1),
    size: Math.max(1, Number(params.size) || 10),
    status: params.status ? String(params.status) : '',
    includeDeleted: params.includeDeleted === true,
  }
  let snapshotId = params.snapshotId ? String(params.snapshotId) : ''
  const hasFrame = !!frame && typeof frame === 'object'
  // 帧能直接用就直接用：它就是这份冻结页，不必再跑一趟 HTTP。
  // 不能用只有三种情况：没来、被队列挤掉（frameDropped）、整页超单帧预算。
  if (hasFrame && !frameDropped && !nodePageOverBudget(frame)) {
    const frameId = typeof frame.snapshot_id === 'string' && frame.snapshot_id ? frame.snapshot_id : snapshotId
    return { data: frame, snapshotId: frameId, refetched: false, clearedSnapshot: false, revoked: false }
  }
  // 兜底：同一个 snapshot_id + 同样的窗口条件走 HTTP 取回同一份冻结页（不丢页、不换页）。
  // `frameDropped` 是「帧被队列挤掉」，此时连帧对象都没有，同样算走了兜底。
  const refetched = hasFrame || frameDropped === true
  try {
    const data = await fetchPage({ ...query, snapshotId })
    const nextId = data && typeof data.snapshot_id === 'string' && data.snapshot_id
      ? data.snapshot_id
      : snapshotId
    return { data, snapshotId: nextId, refetched, clearedSnapshot: false, revoked: false }
  } catch (e) {
    if (nodePageRevoked(e)) {
      return { data: null, snapshotId: '', refetched, clearedSnapshot: true, revoked: true, error: e }
    }
    if (!snapshotId || !nodePageSnapshotStale(e)) throw e
    const data = await fetchPage({ ...query, snapshotId: '' })
    const nextId = data && typeof data.snapshot_id === 'string' ? data.snapshot_id : ''
    return { data, snapshotId: nextId, refetched, clearedSnapshot: true, revoked: false }
  }
}
