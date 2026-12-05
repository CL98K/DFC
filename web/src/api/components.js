/**
 * 组件状态接口（契约 §9.17.4）
 *
 *  · GET /services/status                 五个控制服务 + snapshot_revision（总览页卡片）
 *  · GET /nodes/{id}/components/status     节点固定三项 worker / report / nats
 *
 * 两个端点都是只读快照请求，不触发任何探测；缺失字段由页面按「未知」展示。
 */
import api from './client'

/** 五个控制服务的当前实例状态（最多 5 项） */
export function getServicesStatus() {
  return api.get('/services/status')
}

/** 节点固定组件 worker / report / nats 的状态 */
export function getNodeComponentsStatus(nodeId) {
  return api.get(`/nodes/${encodeURIComponent(nodeId)}/components/status`)
}
