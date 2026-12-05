/**
 * 算子库 · 契约封装（薄封装：鉴权、信封与错误语义仍由 client.js 决定，这里不改协议）
 *
 * 契约：docs/design/接口契约.md §9.3.1（算子库）。`input_spec/output_spec` 命名的不自洽
 * 已记在 docs/impl/文档与实现差异.md（D-186）。
 * 文案规范：docs/impl/handler-conventions.md §5（页面只展示服务端 message 与本地
 * 「为什么 + 怎么办」提示，不展示协议细节）。
 *
 *  · GET    /operators?kind=&status=&q=&workspace_id=&category_id=   算子清单
 *          列表项固定 10 键 {op,name,kind,category_id,category_name,status,version,
 *          rows_effect,owner,ts}（契约钉死，别加字段）。`kind` 是内置/自建（builtin/user），
 *          业务分类直接落在列表项上：`category_id` 为 null 表示未分类，`category_name`
 *          是服务端回填的分类名。workspace_id / category_id 只是 query 过滤条件。
 *  · PUT    /operators/{op}/category     {category_id} → 算子头（含 category_id/category_name）
 *          改自建算子的业务分类：只动算子头，不产生新版本，也不动 latest_version。
 *          并发基线是算子头的 `revision`，用 `If-Match: "operator-<revision>"` 传；
 *          基线过期服务端回 409 operator.version_conflict，页面提示刷新后重试。
 *          内置算子的分类随平台发布固定，改不了（服务端回 403 operator.forbidden）。
 *  · GET    /operators/{op}?version=    详情（含 category_id/category_name/revision、版本历史、
 *                                        input_spec/output_spec，源码仅 super）
 *  · POST   /operators                   {workspace_id,op_name,name,code,form,rows_effect,
 *                                        input_spec,output_spec,category_id,params?,doc?}（幂等）
 *                                        历史名 input_schema/output_schema 服务端同样接受
 *  · PUT    /operators/{op}              {base_version!,…}（幂等）→ 每次产生新版本，基线不是最新回 409
 *  · POST   /operators/{op}/test         {version,form,sample,input_schema,output_schema,…}（幂等）
 *                                        试算端点契约写的就是 *_schema，别跟着改名
 *  · POST   /operators/{op}/publish      {version,test_id}（幂等）
 *  · POST   /operators/{op}/offline      {version}（幂等键可选；重复下线同版本幂等返回）
 *  · DELETE /operators/{op}?version=     不带 version 删整个算子，带则删该版本
 *
 * 业务分类是**每个业务空间自己维护**的（`GET /workspaces/{wid}/categories`），
 * 不再是平台固定的一套枚举，所以本层没有「分类清单」端点：清单按空间取、计数按
 * 算子行现算（见 listOperatorCategories）。
 *
 * 幂等写必须带 Idempotency-Key（`api.action` / `api.idempotentPut` 会自动生成）；
 * 本层不重试——重试时机由页面决定（人工点按），避免把一次提交放大成多次写。
 */
import api from './client'
import { listCategories } from './workspaces'

/**
 * 平台内置算子所在系统空间的保留 ID（契约 §9.3.1）。
 *
 * 内置算子不是前端常量，而是这个系统空间里的真实算子行：它方向固定为 `operator`、
 * 不出现在 `/workspaces` 列表里，也不能用普通业务空间接口创建、归档、删除或管理成员。
 * 页面把 `workspace_id` 传成这个 ID 就是在筛选平台内置算子（只读）。
 */
export const BUILTIN_WORKSPACE = 'ws_operator_builtin'

const base = (op) => `/operators/${encodeURIComponent(op)}`

/**
 * 算子清单；`kind` 取 `builtin` / `user`，其余筛选项按需传入（空值不要传）。
 *
 * 契约 §9.3.1 `:973` 起返回 `{items,total,page,size}` 信封；这里解包成同一形状的
 * 普通对象，`total` 是过滤后、分页前的总数（页面显示总数用它，别拿本页长度冒充）。
 * `page`/`size` 原样透传给服务端；页面一次取 `size=200`，不翻页。
 */
export const listOperators = async (query) => {
  const data = await api.get('/operators', { query })
  const items = Array.isArray(data?.items) ? data.items : []
  return {
    items,
    total: Number(data?.total ?? items.length),
    page: Number(data?.page ?? 1),
    size: Number(data?.size ?? items.length),
  }
}

/**
 * 业务分类清单 + 每个分类下的算子（页面分类筛选/分组用）。
 *
 * 分类是每个空间自定义的，所以清单来自 `GET /workspaces/{wid}/categories`：选中空间时
 * 用该空间的全量分类（空分类 count:0 也要能在下拉里看到）；没选空间（跨空间视图）时
 * 分类无所属空间可取，就直接按算子行上的 `category_id`/`category_name` 现拼——此时
 * 只出现「有算子落在里面」的分类，够筛选用。
 *
 * 返回形状保持页面惯用的 `{categories:[{key,label,count}], assignments:[{category,key,count,items}]}`：
 * `key` 是分类 id，`label` 是分类名，`items` 里只有 `{op,kind}`。`category_id` 为空的算子
 * 不进任何分组，页面自己渲染「未分类」。分类名排序用中文排序规则，保证下拉顺序稳定。
 *
 * @param {string} [workspaceId] 业务空间 id；空串/undefined 表示跨空间视图
 * @param {Array} [rows] 已取到的算子行（省一次 GET /operators）
 */
export const listOperatorCategories = async (workspaceId, rows) => {
  const items = Array.isArray(rows)
    ? rows
    : (await listOperators(workspaceId ? { workspace_id: workspaceId, size: 200 } : { size: 200 })).items
  const declared = workspaceId ? (await listCategories(workspaceId)).items : []
  const groups = new Map()
  const ensure = (key, label) => {
    if (!groups.has(key)) groups.set(key, { key, label: label || key, count: 0, items: [] })
    return groups.get(key)
  }
  for (const row of declared) {
    const key = String(row?.id ?? '')
    if (key) ensure(key, String(row?.name ?? '').trim())
  }
  for (const item of Array.isArray(items) ? items : []) {
    const key = String(item?.category_id ?? '')
    if (!key) continue
    const group = ensure(key, String(item?.category_name ?? '').trim())
    group.count += 1
    group.items.push({ op: item.op, kind: item.kind })
  }
  const ordered = [...groups.values()].sort((a, b) => a.label.localeCompare(b.label, 'zh-Hans-CN'))
  return {
    categories: ordered.map((g) => ({ key: g.key, label: g.label, count: g.count })),
    assignments: ordered.map((g) => ({ category: g.label, key: g.key, count: g.count, items: g.items })),
  }
}

/**
 * 改自建算子的业务分类：`categoryId` 传该空间的分类 id。
 *
 * 并发基线用算子头的 `revision`（页面从 `getOperator` 详情里取），以
 * `If-Match: "operator-<revision>"` 传；基线过期服务端回 409 operator.version_conflict。
 * 改分类只动算子头，不产生新版本。
 */
export const setOperatorCategory = (op, categoryId, { revision, idempotencyKey } = {}) => {
  const baseline = Number(revision)
  return api.idempotentPut(
    `${base(op)}/category`,
    { category_id: categoryId },
    {
      idempotencyKey,
      headers: Number.isFinite(baseline) && baseline > 0 ? { 'If-Match': `"operator-${baseline}"` } : undefined,
    },
  )
}

/** 算子详情（`version` 省略时取当前版本） */
export const getOperator = (op, version) =>
  api.get(base(op), { query: version ? { version } : undefined })

/** 新建算子草稿（幂等）：`workspace_id` 决定归属空间，服务端按它归位 */
export const createOperator = (body, { idempotencyKey } = {}) =>
  api.idempotentPost('/operators', body, { idempotencyKey })

/** 另存为新版本：必须带 `base_version`，与最新版本不一致时服务端回 409 */
export const updateOperator = (op, body, { idempotencyKey } = {}) =>
  api.idempotentPut(base(op), body, { idempotencyKey })

/** 试算（幂等）：报告绑定版本代码与参数，通过后才可用于发布 */
export const testOperator = (op, body, { idempotencyKey } = {}) =>
  api.idempotentPost(`${base(op)}/test`, body, { idempotencyKey })

/** 发布（幂等）：必须带同版本且试算通过的报告编号 */
export const publishOperator = (op, body, { idempotencyKey } = {}) =>
  api.idempotentPost(`${base(op)}/publish`, body, { idempotencyKey })

/** 下线已发布的版本（重复调用同版本幂等返回；不需要额外幂等键） */
export const offlineOperator = (op, version) => api.post(`${base(op)}/offline`, { version })

/** 删除算子；带 `version` 时只删该版本，最新版本被删后服务端回填新的最新版本 */
export const deleteOperator = (op, version) =>
  api.del(base(op), { query: version === undefined || version === null ? undefined : { version } })
