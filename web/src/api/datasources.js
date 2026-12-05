/**
 * 数据源 · 对象目录与列清单（薄封装，不做业务判断，不自动重试）
 *
 * 契约依据：docs/design/接口契约.md :788（列表/详情与**已缓存** tables/columns 只读 PG、
 * 不因缓存缺失或过期自动探测）、:747（不支持某类发现时明确 capability，不伪造 SQL 表）、
 * :455（预览端点）；文案规范：docs/impl/handler-conventions.md §5。
 *
 *  · GET /datasources/{id}/tables                    → 对象目录（缓存读，不发起外部连接）
 *  · GET /datasources/{id}/tables/{table}/columns     → 单表列清单（同上）
 *
 * 注意：上面两个端点**契约里还没有**，差异登记在 docs/impl/文档与实现差异.md §1 的 D-170。
 * 页面在裁决落地前也可以先用，但不要把响应字段当成已冻结的对外契约复制到别处。
 *
 * 响应要点（`supported` / `reason` 是画布挑表的关键，不能当成「空目录」处理）：
 *   { datasource_id, type, type_label, source_class,
 *     supported: boolean,        // 该类型能不能列举对象（缺驱动 / 只写不读 → false）
 *     reason: string | null,     // supported=false 时给客户看的中文原因
 *     probed: boolean,           // 是否探测过（false = 还没探测，不是「没有表」）
 *     probed_at: string | null,  // 最后探测时间，原样展示
 *     count: number,
 *     tables: [{ name, comment, row_est, primary_key, column_count }] }
 *   { datasource_id, type, type_label, source_class, probed_at,
 *     table: { name, comment, row_est, primary_key }, count,
 *     columns: [{ name, type, nullable, key, comment }] }
 *
 * 表名用展示名（非 public schema 形如 `schema.table`）；查不到回 404 `datasource.table_not_found`。
 */
import api from './client'

const base = (id) => `/datasources/${encodeURIComponent(id)}`

/** 对象目录：只读缓存。`supported=false` 时附带 `reason`，别渲染成「该数据源没有对象」。 */
export const listDatasourceTables = (id) => api.get(`${base(id)}/tables`)

/** 单表列清单：只读缓存；表不在缓存里回 404（提示用户先探测结构）。 */
export const listDatasourceColumns = (id, table) =>
  api.get(`${base(id)}/tables/${encodeURIComponent(table)}/columns`)

/**
 * 单表行样例预览：`GET /datasources/{id}/tables/{table}/preview?limit=`。
 * 服务端（`dfc/web/handlers/ext/table_preview.py`）只接受 `limit` 与 `order_by`，
 * **不接受 SQL 过滤串**；所以画布上的「预览校验」= 确认表可读 + 取行样例。
 * 响应：`{ datasource_id, table, columns, rows, limit, ... }`。
 */
export const previewDatasourceTable = (id, table, limit = 8) =>
  api.get(`${base(id)}/tables/${encodeURIComponent(table)}/preview`, { query: { limit } })
