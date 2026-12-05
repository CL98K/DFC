/**
 * 系统状态接口（契约 §9.17.2 / §9.17.3，模块 service_log）
 *
 *  · GET /system-status/services          五个控制服务的组件状态
 *  · GET /system-status/nodes/{id}        指定节点上 worker / report / NATS 的组件状态
 *    （节点页的单节点日志走 /nodes/{id}/runtime-logs；本页按节点编号查询三组件状态）
 *
 * 说明：
 * · 两个端点与 /services/status、/nodes/{id}/components/status 返回同一 ComponentStatus 结构；
 *   前端只做展示，不推导状态：缺证据就是 unknown / null，不能补默认值。
 * · 系统状态只核 service_log 模块；节点是否存在仍由服务端判定（404 即不可见）。
 */
import api from './client'

/** 控制服务（平台固定五个） */
export const SERVICE_COMPONENTS = ['dfc-api', 'dfc-scheduler', 'dfc-resource', 'dfc-node', 'dfc-monitor']

/** 节点上的固定三组件（契约 §9.17.2：worker / report / NATS） */
export const NODE_COMPONENTS = ['worker', 'report', 'nats']

export function getSystemStatusServices() {
  return api.get('/system-status/services')
}

export function getSystemStatusNode(nodeId) {
  const id = String(nodeId ?? '').trim()
  return api.get(`/system-status/nodes/${encodeURIComponent(id)}`)
}

/**
 * 依赖服务状态（数据库等由控制面监控上报的依赖）。
 * 端点可能晚于页面上线：调用方必须静默容忍 404 / 失败并隐藏区块。
 */
export function getSystemStatusDependencies() {
  return api.get('/system-status/dependencies')
}
