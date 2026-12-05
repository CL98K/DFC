<!--
  总线总览（契约 §9.14 / D-071）—— 有界实时快照 + 矢量星图 + 精确明细表

  · 全局：`GET /bus/overview`（query 只允许 workspace_id? / limit? 1..200 / series_limit? / cursor?；
    旧客户端的 `page?` / `size?` 仍被接受，`size` 等同 `limit`）
  · 节点清单（星图的「星球」）：`GET /nodes`（信封 `{items,...}`，节点行在 `items`）
  · 节点钻取：`GET /nodes/{id}/bus`（同一套快照参数口径 + `running_tasks`，与 `items` 沿同一个 cursor）
  · 冻结拓扑（判断「谁连谁」）：`GET /executions/{id}/layout`

  **历史查询参数已移除**：from / to / resolution / window_s / points_limit 提交即 400
  `common.bad_param`（「总线只提供有界实时快照」）。本页因此没有任何时间窗口 / 分辨率控件，
  分页只用 `next_cursor` / `has_more`，不自己算页号（`limit` 即每段条数，默认 50、上限 200，
  超过 200 服务端直接 400 `bus.invalid_limit`，**不夹取**）。

  响应形状（实测 `GET /bus/overview?limit=3`）：
  `{scope, snapshot_id, sampled_at, quality, quality_reason,
    coverage:{expected_legs, observed_legs, stale_legs},
    totals:{logical_blocks, logical_bytes, produce_bytes_per_s, consume_bytes_per_s,
            num_pending, num_ack_pending, oldest_unacked_age_s, blocked_edges},
    items:[{execution_id, workspace_id, bus_placement, quality,
            producer_broker, broker_consumer, blocked_edges}],
    total, limit, next_cursor, has_more}`

  四条口径在服务端被写死，本页**不得**做任何二次加工：
  1. `producer_broker`（计算→冻结 broker）与 `broker_consumer`（broker→消费端）是两段不同路径，不相加；
  2. 累计 payload 与速率不是同一个量，`wire_bytes_total` 缺观测时是 `null` → 显示「无网络观测」；
  3. 积压（num_pending / num_ack_pending）≠ 延迟（oldest_unacked_age_s）；
  4. 未知 ≠ 0：没有样本时 `quality="unknown"` 且计数一律 `null`，页面显示「未知」而不是 0。

  5. 星图映射规则（本页新增，仍然是上面四条的直接推论，不改语义）：
     · 星 = 节点（全局）/ 本机运行任务与总线角色（节点钻取）；线 = 数据总线**腿**，一条腿一根线；
     · 亮度 ∝ `bytes_per_sec`（`payload_bytes_per_sec` 兜底），对数刻度；`null` / 非有限 → 最暗 + 虚线 + 只标「未知」；
     · 颜色 = 阻塞：`blocked_edges > 0` 或 `quality="blocked"` → 红；`num_pending + num_ack_pending > 0` → 橙；否则青蓝。
       无样本（`quality` 为 `unknown` / `stale`）一律暗灰虚线，**不画成亮线**；
     · 线上两个标签分开写：`每秒 X MB/s`（速率）与 `延迟 X`（`oldest_unacked_age_s`）；
       积压（待取 / 待确认）只在 tooltip 里以「积压 ≠ 延迟」单列，绝不合成一个数；
     · 边缘归属需要 `layout.nodes[].steps`（= 有 active reservation）或 `home_node` 才能把 step 映射到节点。
       当前环境这两个都是空，所以不画节点间假航道，只把执行画成「归属未知星座」（暗虚线）；
     · 两条腿用不同线型（实线 = 生产→broker，点划线 = broker→消费），不合并、不相加。
-->
<template>
  <div class="page bus">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">
          总线总览
          <span class="page-badge">{{ view === 'node' ? '节点钻取' : '全局视图' }}</span>
          <span class="page-badge ghost">实时快照</span>
        </div>
        <p class="page-desc">两段总线腿的实时快照：生产 → broker 与 broker → 消费各自观测、不相加。</p>
      </div>
      <div class="page-actions">
        <el-button v-if="view === 'node'" size="small" @click="backToGlobal">← 返回全局</el-button>
        <el-button size="small" :loading="loading" @click="refresh">刷新</el-button>
      </div>
    </div>

    <ErrorAlert
      v-if="error"
      :error="error"
      retryable
      @retry="reload"
    >
      <template #hint>
        <span v-if="error.err === 'bus.snapshot_stale'">
          游标快照已被淘汰或授权变化，已自动从第一段重载；若仍失败请刷新页面。
        </span>
        <span v-else-if="error.err === 'bus.query_budget_exceeded'">
          本次查询超出预算，请减少每段条数后重试。
        </span>
        <span v-else-if="error.err === 'bus.invalid_limit'">
          每段条数超出契约范围（1–200），请调整后重试。
        </span>
      </template>
    </ErrorAlert>

    <BusQualityBanner :snapshot="data" :loading="loading && !data" />

    <section v-if="busNotAttached" class="card bus-gap" role="status">
      <div class="bus-gap-body">
        <div class="bus-gap-title">
          <span class="bus-gap-dot"></span>
          {{ busNotAttachedTitle }}
        </div>
        <p class="bus-gap-desc">
          {{ busNotAttachedReason }}
          当前快照预期 <b class="num">{{ expectedLegsText }}</b> 条总线腿、实际观测
          <b class="num">0</b> 条，所以计数与速率一律显示「未知」，不按 0 计。
          按设计《可观测性》，生产块传输唯一采用 NATS/JetStream 并要求绑定实际执行的冻结
          broker/stream/durable 上报真实样本；接入后这里显示真实读数，而不是补 0。
        </p>
      </div>
      <div class="bus-gap-tag mono">NATS/JetStream · 待接入</div>
    </section>

    <section class="card toolbar">
      <div class="toolbar-row">
        <span class="tb-label">业务空间</span>
        <span class="pill info">按 DAG 冻结空间归组 · 全部空间</span>
        <span class="tb-sep"></span>
        <span class="tb-label">每段条数</span>
        <el-select v-model="filters.limit" size="small" class="tb-limit" @change="resetAndLoad">
          <el-option v-for="s in LIMIT_CHOICES" :key="s" :label="`${s} 条`" :value="s" />
        </el-select>
        <span class="tb-sep"></span>
        <span class="tb-label">节点钻取</span>
        <el-select
          v-model="nodeId"
          placeholder="选择节点"
          clearable
          filterable
          size="small"
          class="tb-node"
          @change="onNodePick"
        >
          <el-option v-for="n in nodes" :key="n.id" :label="`${n.name}（${n.id}）`" :value="n.id" />
        </el-select>
        <span class="tb-spacer"></span>
        <span class="tb-hint">按游标翻页 · 未知不是 0</span>
        <span class="tb-seg mono">第 {{ pageIndex }} 段 · 本段 {{ items.length }} 条</span>
      </div>
    </section>

    <BusKpiGrid :groups="kpiGroups" />

    <div class="bus-main">
      <section class="card map-card">
        <div class="card-head">
          <div class="card-title">
            {{ view === 'node' ? `节点钻取 · ${currentNode?.name || nodeId || '节点'}` : '全局星图' }}
            <span class="card-sub">
              {{ view === 'node' ? '星球 = 本机任务 · 航道 = 消息服务' : '星球 = 节点 · 航道 = 两段腿' }}
            </span>
          </div>
          <div class="map-tools">
            <span class="pill" :class="isPositive(data?.totals?.blocked_edges) ? 'danger' : ''">
              阻塞边 {{ numOrUnknown(data?.totals?.blocked_edges) }}
            </span>
          </div>
        </div>
        <div class="card-body flush">
          <div class="map-stage">
            <BusStarMap
              v-if="view === 'global'"
              :nodes="nodes"
              :items="items"
              :layouts="layouts"
              :quality="data?.quality || ''"
              :quality-reason="data?.quality_reason || ''"
              :totals="data?.totals || null"
              :loading="loading"
              @select-node="drillNode"
            />
            <template v-else>
              <ErrorAlert v-if="nodeError" :error="nodeError" class="map-error" @retry="loadNodeBus()" />
              <div v-else-if="!nodeData" class="empty-box map-empty">
                <div class="empty-title">正在读取节点总线</div>
                <div class="empty-desc mono">{{ nodeId || '—' }}</div>
              </div>
              <NodeStarMap
                v-else
                :node="currentNode"
                :node-bus="nodeData"
                :loading="nodeLoading"
                @select-execution="focusExecution = $event"
              />
            </template>
          </div>
          <div class="map-foot">
            实线 生产→broker，点划线 broker→消费；越亮流量越大，偏红表示拥塞。点击星球钻取节点。
          </div>
        </div>
      </section>

      <aside class="bus-side">
        <section v-if="view === 'global'" class="card side-card">
          <div class="card-head">
            <div class="card-title">站点
              <span class="card-sub">点击钻取该节点的总线视图</span>
            </div>
            <span class="mono small dim">{{ nodes.length }} 个</span>
          </div>
          <div v-if="!nodes.length" class="empty-box compact">
            <div class="empty-title">没有可见节点</div>
            <div class="empty-desc">节点注册后才会出现在这里；也可用上方「节点钻取」直接选节点。</div>
          </div>
          <ul v-else class="site-list">
            <li v-for="n in nodes" :key="n.id" class="site-row" @click="drillNode(n.id)">
              <span class="site-dot" :class="`st-${nodeStatusTone(n.status)}`"></span>
              <span class="site-main">
                <span class="site-name">{{ n.name || n.id }}</span>
                <span class="site-id mono">{{ n.id }}</span>
              </span>
              <span class="site-meta">
                <span class="site-status" :class="`st-${nodeStatusTone(n.status)}`">{{ statusText(n.status) }}</span>
                <span class="site-sub num">运行 {{ numOrUnknown(n.running) }}</span>
              </span>
            </li>
          </ul>
        </section>

        <section v-else class="card side-card">
          <div class="card-head">
            <div class="card-title">当前站点</div>
            <span class="mono small dim">{{ nodeData?.node_id || nodeId || '—' }}</span>
          </div>
          <div v-if="!nodeData" class="empty-box compact">
            <div class="empty-title">正在读取节点总线</div>
            <div class="empty-desc mono">{{ nodeId || '—' }}</div>
          </div>
          <div v-else class="card-body side-body">
            <div class="kv-cells side-kv">
              <div class="kv-cell"><div class="k">节点名称</div><div class="v">{{ currentNode?.name || '未知' }}</div></div>
              <div class="kv-cell"><div class="k">采集质量</div><div class="v">{{ qualityText(nodeData.quality) }}</div></div>
              <div class="kv-cell"><div class="k">执行</div><div class="v num">{{ numOrUnknown(nodeData.total) }} 条</div></div>
              <div class="kv-cell"><div class="k">运行任务</div><div class="v num">{{ numOrUnknown(runningCount) }} 条</div></div>
              <div class="kv-cell"><div class="k">质量原因</div><div class="v mono small">{{ nodeData.quality_reason || '—' }}</div></div>
              <div class="kv-cell"><div class="k">采样快照</div><div class="v mono small" :title="nodeData.snapshot_id || ''">{{ nodeData.snapshot_id || '未知' }}</div></div>
            </div>
            <div class="side-foot mono">
              第 {{ nodePageIndex }} 段 · 本段 {{ (nodeData.items || []).length }} 条
            </div>
          </div>
        </section>

        <section class="card note-card2">
          <div class="card-head">
            <div class="card-title">读法</div>
          </div>
          <ul class="readlist">
            <li><b>未知 ≠ 0</b>：没有样本时速率、积压、延迟一律显示「未知」，不折叠成 0。</li>
            <li><b>两腿不相加</b>：生产速率与消费速率分属不同腿，相加没有意义。</li>
            <li><b>积压 ≠ 延迟</b>：待取/待确认是条数，最久未确认是时间。</li>
            <li><b>覆盖率</b>：只在预期腿数 &gt; 0 且已观测有值时才给百分比，否则「覆盖率不可证」。</li>
          </ul>
          <div class="note-meta mono">
            <div><span class="k">采样时刻</span>{{ data?.sampled_at ? fullTime(data.sampled_at) : '未知' }}</div>
            <div><span class="k">快照</span><span class="ell" :title="data?.snapshot_id || ''">{{ data?.snapshot_id || '未知' }}</span></div>
          </div>
        </section>
      </aside>
    </div>

    <section class="card table-card">
      <div class="card-head">
        <div class="card-title">
          执行总线明细
          <span class="card-sub">按业务空间归组 · 展开查看两腿与冻结拓扑</span>
        </div>
        <span class="mono small dim">共 {{ numOrUnknown(total) }} 条</span>
      </div>
      <div class="card-body flush">
        <el-table
          class="dfc-list-table bus-table"
          :data="groupedItems"
          row-key="execution_id"
          :span-method="workspaceSpan"
          :row-class-name="rowClass"
          size="small"
        >
          <el-table-column type="expand" width="34">
            <template #default="{ row }">
              <div class="expand">
                <div class="leg-grid">
                  <div v-for="leg in LEGS" :key="leg" class="leg-card">
                    <div class="leg-head">
                      <span class="leg-name">{{ legText(leg) }}</span>
                      <span class="qchip" :class="`q-${row.quality || 'unknown'}`">{{ qualityText(row.quality) }}</span>
                    </div>
                    <div class="leg-kv">
                      <div><span class="k">速率</span><b class="num">{{ legRateText(row[leg]) }}</b></div>
                      <div><span class="k">网络字节</span><b class="num">{{ wireText(row[leg]) }}</b></div>
                      <div><span class="k">待取</span><b class="num">{{ numOrUnknown(row[leg]?.num_pending) }}</b></div>
                      <div><span class="k">待确认</span><b class="num">{{ numOrUnknown(row[leg]?.num_ack_pending) }}</b></div>
                      <div><span class="k">最久未确认</span><b class="num">{{ ageOrUnknown(row[leg]?.oldest_unacked_age_s) }}</b></div>
                    </div>
                  </div>
                </div>
                <div class="frozen-line">
                  <span class="k">冻结拓扑</span>
                  <span class="v mono">{{ frozenEdges(row.execution_id) || '未取到（按归属未知处理）' }}</span>
                </div>
                <div class="frozen-line">
                  <span class="k">broker 身份</span>
                  <span class="v mono">{{ brokerOfLayout(layoutOf(row.execution_id)) || '未知' }}</span>
                </div>
              </div>
            </template>
          </el-table-column>
          <el-table-column label="业务空间" width="150">
            <template #default="{ row }">
              <div class="cell-main">{{ workspaceName(row.workspace_id) }}</div>
              <div v-if="workspaceName(row.workspace_id) !== String(row.workspace_id)" class="cell-sub mono">
                {{ row.workspace_id }}
              </div>
            </template>
          </el-table-column>
          <el-table-column label="执行" min-width="200">
            <template #default="{ row }">
              <span class="mono small">{{ row.execution_id }}</span>
            </template>
          </el-table-column>
          <el-table-column label="放置" width="132">
            <template #default="{ row }">
              <span class="mono small dim" :title="placementText(row.bus_placement)">{{ placementText(row.bus_placement) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="质量" width="92">
            <template #default="{ row }">
              <span class="qchip" :class="`q-${row.quality || 'unknown'}`">{{ qualityText(row.quality) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="生产 → broker" width="130">
            <template #default="{ row }">
              <span class="num">{{ legRateText(row.producer_broker) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="broker → 消费" width="130">
            <template #default="{ row }">
              <span class="num">{{ legRateText(row.broker_consumer) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="延迟 · 积压" width="168">
            <template #default="{ row }">
              <div class="cell-main num">{{ ageOrUnknown(row.broker_consumer?.oldest_unacked_age_s) }}</div>
              <div class="cell-sub num">
                待取 {{ numOrUnknown(row.broker_consumer?.num_pending) }} · 待确认
                {{ numOrUnknown(row.broker_consumer?.num_ack_pending) }}
              </div>
            </template>
          </el-table-column>
          <el-table-column label="阻塞边" width="86">
            <template #default="{ row }">
              <span class="num" :class="{ 'warn-text': isPositive(row.blocked_edges) }">
                {{ numOrUnknown(row.blocked_edges) }}
              </span>
            </template>
          </el-table-column>
          <template #empty>
            <div class="empty-box table-empty">
              <div class="empty-title">本次快照没有可观测的执行总线样本</div>
              <div class="empty-desc">没有样本不等于 0 流量；可调整每段条数或稍后刷新。</div>
            </div>
          </template>
        </el-table>
        <div class="table-foot">
          <span class="mono">第 {{ pageIndex }} 段 · 本段 {{ items.length }} 条 · 共 {{ numOrUnknown(total) }} 条</span>
          <span class="tf-actions">
            <el-button size="small" :disabled="pageIndex <= 1 || loading" @click="prevPage">上一段</el-button>
            <el-button size="small" :disabled="!hasMore || loading" @click="nextPage">下一段</el-button>
          </span>
        </div>
      </div>
    </section>

    <template v-if="view === 'node'">
      <section class="card table-card">
        <div class="card-head">
          <div class="card-title">
            节点内执行 · 两腿
            <span class="card-sub">{{ currentNode?.name || nodeId }}</span>
          </div>
          <span class="mono small dim">共 {{ numOrUnknown(nodeData?.total) }} 条</span>
        </div>
        <div class="card-body flush">
          <el-table class="dfc-list-table" :data="nodeData?.items || []" size="small" row-key="execution_id">
            <el-table-column label="执行" min-width="200">
              <template #default="{ row }"><span class="mono small">{{ row.execution_id }}</span></template>
            </el-table-column>
            <el-table-column label="角色" min-width="180">
              <template #default="{ row }">
                <span v-for="r in row.roles || []" :key="r" class="role-chip">{{ roleText(r) }}</span>
                <span v-if="!(row.roles || []).length" class="dim">—</span>
              </template>
            </el-table-column>
            <el-table-column label="质量" width="92">
              <template #default="{ row }">
                <span class="qchip" :class="`q-${row.quality || 'unknown'}`">{{ qualityText(row.quality) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="生产 → broker" width="130">
              <template #default="{ row }"><span class="num">{{ legRateText(row.producer_broker) }}</span></template>
            </el-table-column>
            <el-table-column label="broker → 消费" width="130">
              <template #default="{ row }"><span class="num">{{ legRateText(row.broker_consumer) }}</span></template>
            </el-table-column>
            <el-table-column label="采样时刻" width="164">
              <template #default="{ row }"><span class="mono small">{{ row.sampled_at ? fullTime(row.sampled_at) : '未知' }}</span></template>
            </el-table-column>
            <template #empty>
              <div class="empty-box table-empty">
                <div class="empty-title">该节点没有可观测的执行总线样本</div>
                <div class="empty-desc">没有样本不等于 0 流量。</div>
              </div>
            </template>
          </el-table>
          <div class="table-foot">
            <span class="mono">第 {{ nodePageIndex }} 段 · 本段 {{ (nodeData?.items || []).length }} 条</span>
            <span class="tf-actions">
              <el-button size="small" :disabled="nodePageIndex <= 1 || nodeLoading" @click="nodePrevPage">上一段</el-button>
              <el-button size="small" :disabled="!nodeNextCursor || nodeLoading" @click="nodeNextPage">下一段</el-button>
            </span>
          </div>
        </div>
      </section>

      <section class="card table-card">
        <div class="card-head">
          <div class="card-title">
            节点运行任务
            <span class="card-sub">该节点最近心跳的任务</span>
          </div>
          <span class="mono small dim">{{ numOrUnknown(runningCount) }} 条</span>
        </div>
        <div class="card-body flush">
          <el-table class="dfc-list-table" :data="nodeData?.running_tasks || []" size="small">
            <el-table-column label="执行" min-width="220">
              <template #default="{ row }"><span class="mono small">{{ row.execution_id }}</span></template>
            </el-table-column>
            <el-table-column label="步骤" min-width="180">
              <template #default="{ row }"><span class="mono small">{{ row.step_id }}</span></template>
            </el-table-column>
            <el-table-column label="状态" width="110">
              <template #default="{ row }">{{ statusText(row.state) }}</template>
            </el-table-column>
            <el-table-column label="epoch / attempt" width="140">
              <template #default="{ row }">
                <span class="num">{{ numOrUnknown(row.epoch) }} / {{ numOrUnknown(row.attempt) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="最近心跳" width="164">
              <template #default="{ row }"><span class="mono small">{{ fullTime(row.last_heartbeat_at) }}</span></template>
            </el-table-column>
            <template #empty>
              <div class="empty-box table-empty">
                <div class="empty-title">该节点没有运行中的任务</div>
              </div>
            </template>
          </el-table>
        </div>
      </section>
    </template>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import BusStarMap from '@/components/prod/BusStarMap.vue'
import NodeStarMap from '@/components/prod/NodeStarMap.vue'
import BusQualityBanner from '@/components/BusQualityBanner.vue'
import BusKpiGrid from '@/components/BusKpiGrid.vue'
import { api } from '@/api/client'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import { fmtInt, numOrUnknown, statusText, fullTime } from '@/utils/format'

/** limit 契约 1..200，超 200 服务端拒绝（400 bus.invalid_limit，不夹取）；
    小段数便于在小样本上也会出现「下一段」（cursor 续读） */
const LIMIT_CHOICES = [10, 20, 50, 100, 200]
const LEGS = ['producer_broker', 'broker_consumer']
/** 星图一次最多拉多少个执行的冻结图（12 条量级；避免把执行数放大后打爆接口） */
const LAYOUT_LIMIT = 24

const QUALITY_TEXT = {
  fresh: '实时',
  idle: '空闲',
  unknown: '未知',
  stale: '已陈旧',
  blocked: '阻塞',
}
const QUALITY_TYPE = {
  fresh: 'success',
  idle: 'info',
  unknown: 'info',
  stale: 'warning',
  blocked: 'danger',
}
const ROLE_TEXT = { compute_producer: '计算生产端', broker: 'broker', consumer: '消费端' }
const LEG_TEXT = { producer_broker: '生产 → broker（计算到冻结 broker）', broker_consumer: 'broker → 消费（broker 到消费端）' }

function qualityText(q) {
  return QUALITY_TEXT[q] || (q ? String(q) : '未知')
}
function qualityType(q) {
  return QUALITY_TYPE[q] || 'info'
}
function roleText(r) {
  return ROLE_TEXT[r] || String(r)
}
function legText(leg) {
  return LEG_TEXT[leg] || String(leg)
}

/* ---------------------------------------------------------------- 采集状态文案 */
/** quality_reason → 人话。三态必须区分（可观测性.md:120-121 / :131） */
const REASON_NOTE = {
  no_samples: '快照内没有任何合格采集样本（不是 0）',
  sample_not_updated: '曾有样本，但超过 30 秒没有更新（保留最后一次读数，未按 0 计）',
  metrics_storage_not_ready: '指标持久化未就绪（DFC_BUS_METRIC_MAX_ROWS / MAX_BYTES 未配置），采集未启用',
}

const loading = ref(false)
const error = ref(null)
const data = ref(null)
const items = ref([])
const total = ref(0)
const hasMore = ref(false)
const nextCursor = ref(null)
/** 当前段之前每一段的 cursor；stack 长度 = 已翻过的段数 */
const cursorStack = ref([])
const filters = reactive({ limit: 50 })
const pageIndex = computed(() => cursorStack.value.length + 1)

const reasonNote = computed(() => REASON_NOTE[data.value?.quality_reason] || '')
const observedLegs = computed(() => data.value?.coverage?.observed_legs)
/** 覆盖度只在两端都是数字且预期 > 0 时给百分比；未知不折成 0% */
const coveragePct = computed(() => {
  const expected = Number(data.value?.coverage?.expected_legs)
  const observed = Number(data.value?.coverage?.observed_legs)
  if (!Number.isFinite(expected) || !Number.isFinite(observed) || expected <= 0) return null
  return Math.round((observed / expected) * 100)
})
const bannerClass = computed(() => {
  const q = data.value?.quality
  return { 'is-ok': q === 'fresh', 'is-stale': q === 'stale' || q === 'blocked' }
})

/* ---------------------------------------------------------------- 执行总线是否接入 */
/**
 * 设计口径（可观测性：生产块传输唯一采用 NATS/JetStream；未接执行总线或无合法样本时
 * 页面必须明确显示「执行总线未接入」或「无有效样本」，数值 unknown/null，不标 idle/健康、不补 0）。
 * 只有「预期腿 > 0 且观测腿为 0/未知」才判定为未接入——两者都是数字且预期为 0 时是真没有任务，
 * 不能误报。区分原因只在有可信 reason 时做，否则统一按「未接入」表述。
 */
const expectedLegsText = computed(() => {
  const v = data.value?.coverage?.expected_legs
  return v === null || v === undefined || Number.isNaN(Number(v)) ? '未知' : String(v)
})
const busNotAttached = computed(() => {
  const c = data.value?.coverage
  if (!c) return false
  const expected = Number(c.expected_legs)
  const observed = Number(c.observed_legs)
  if (!Number.isFinite(expected) || expected <= 0) return false
  return !Number.isFinite(observed) || observed === 0
})
const busNotAttachedTitle = computed(() =>
  data.value?.quality_reason === 'sample_not_updated' ? '无有效总线样本' : '执行总线未接入',
)
const busNotAttachedReason = computed(() => {
  const reason = data.value?.quality_reason
  if (reason === 'metrics_storage_not_ready') return '指标持久化未就绪，采集未启用。'
  if (reason === 'sample_not_updated') return '曾有样本，但超过 30 秒没有更新，当前没有可信的新样本。'
  return '执行面还没有接入消息总线，没有采集到任何 broker 样本。'
})

const bannerTitle = computed(() => {
  if (q_isObserved()) return '已采集到总线样本，星图的亮度/颜色来自真实样本'
  const reason = data.value?.quality_reason
  if (reason === 'metrics_storage_not_ready') return '指标持久化未就绪，采集未启用：星图只有结构'
  if (reason === 'sample_not_updated') return '样本已陈旧（超过 30 秒无更新）：保留最后一次读数，不按 0 计'
  if (reason === 'no_samples' || reason == null) return '快照内没有任何采集样本：星图流量 / 延迟一律「未知」'
  return `采集不可用（${reason}）：星图流量 / 延迟一律「未知」`
})
function q_isObserved() {
  const n = Number(observedLegs.value)
  return Number.isFinite(n) && n > 0
}

/* ---------------------------------------------------------------- 数据源 */
/** 业务空间名字典：只用于把 DAG 的冻结 workspace_id 映射成名字，失败时回退显示 id */
const workspaces = ref([])
const nodes = ref([])
const layouts = ref({})

/**
 * 方向中文名。取值与 `web/src/api/workspaces.js` 的 `DIRECTIONS` 同集合；这里不 import
 * 那个模块（页面之间不互相依赖），只保留映射。没有 `general`：契约 §9.9.2 只认这八个，
 * 传其它值一律 400 workspace.direction_invalid。
 */
/** 空间名：优先字典，取不到时显示 id（不显示 —，避免看不出归属） */
/** 下拉 label：名字重复且分属不同方向时附方向中文名（如「零售（融合建模）」），value 仍是 id */
const workspaceMap = computed(() =>
  Object.fromEntries(workspaces.value.map((w) => [w.id, w.name || w.id])),
)

function workspaceName(id) {
  return workspaceMap.value[id] || (id ? String(id) : '—')
}

/** 按 DAG 冻结业务空间归组：组内保持快照原始顺序（不跨页重排时间轴） */
const groupedItems = computed(() => {
  return items.value
    .map((row, i) => ({ row, i }))
    .sort((a, b) => {
      const wa = String(a.row.workspace_id || '')
      const wb = String(b.row.workspace_id || '')
      return wa === wb ? a.i - b.i : wa.localeCompare(wb)
    })
    .map((x) => x.row)
})

/** 合并「业务空间」列，让同一空间的行在视觉上成组（el-table 传入 { row, column, rowIndex, columnIndex }） */
function workspaceSpan({ row, rowIndex, columnIndex }) {
  if (columnIndex !== 1) return undefined
  const rows = groupedItems.value
  if (rowIndex > 0 && rows[rowIndex - 1]?.workspace_id === rows[rowIndex]?.workspace_id) {
    return { rowspan: 0, colspan: 0 }
  }
  let n = 1
  while (rows[rowIndex + n] && rows[rowIndex + n].workspace_id === row.workspace_id) n += 1
  return { rowspan: n, colspan: 1 }
}

async function loadWorkspaces() {
  // 契约 §9.9.2：省略 direction = 不限方向，一次拿全（原先八个方向各拉一次再合并已无必要）。
  try {
    const page = pageOf(
      await api.get('/workspaces', { query: { page: 1, size: 500 } }),
      500,
    )
    workspaces.value = page.items.slice().sort((a, b) =>
      String(a.name || '').localeCompare(String(b.name || ''), 'zh-Hans-CN')
    )
  } catch (e) {
    workspaces.value = []
    console.warn('[Bus] 业务空间名字加载失败，按 id 显示', e)
  }
}

async function loadNodes() {
  try {
    // 契约 §9.6 的 `GET /nodes` 是信封 `{items,...}`，节点行在 `items` 里；
    // 星图要全部节点，所以一次取满一页（size 上限 200）。
    nodes.value = pageOf(await api.get('/nodes', { query: { page: 1, size: 200 } }), 200).items
  } catch {
    nodes.value = []
  }
}

/**
 * 冻结图：星图判断「谁连谁」的唯一合法来源（可观测性.md:93）。
 * 逐条尽力而为：单条失败只让那一条落进「归属未知」，不影响整页。
 */
async function loadLayouts(list) {
  const ids = (list || []).slice(0, LAYOUT_LIMIT).map((x) => x.execution_id).filter(Boolean)
  const next = {}
  await Promise.all(
    ids.map(async (id) => {
      try {
        next[id] = await api.get(`/executions/${encodeURIComponent(id)}/layout`)
      } catch {
        next[id] = null
      }
    }),
  )
  layouts.value = next
}
function layoutOf(id) {
  return layouts.value?.[id] || null
}
function brokerOfLayout(layout) {
  const bp = layout?.bus_placement
  if (!bp || typeof bp !== 'object') return null
  return bp.broker_owner || bp.broker_identity || null
}
function frozenEdges(id) {
  const edges = layoutOf(id)?.edges || []
  if (!edges.length) return null
  // 后端 edges 用 role 标边类型；字段缺失时写「未知」，绝不把 undefined 漏到页面上
  return edges
    .map((e) => {
      const kind = e.role || e.kind || '未知'
      const chunks = e.chunks == null ? '未知' : e.chunks
      const bytes = e.bytes == null ? '未知' : bytesOrUnknown(e.bytes)
      return `${e.from || '?'}→${e.to || '?'}(${kind}, chunks=${chunks}, bytes=${bytes})`
    })
    .join(' · ')
}
/** bus_placement 可能是 null、也可能是空对象 {} —— 两种都要显示「未知」 */
function placementText(bp) {
  if (!bp) return '—'
  if (typeof bp === 'object') {
    const keys = Object.keys(bp)
    if (!keys.length) return '—'
    return bp.broker_identity || bp.broker_owner || keys.join(',')
  }
  return String(bp)
}

/** 当前段的续读游标（第一段为 null，不带 cursor 参数） */
function currentCursor() {
  const stack = cursorStack.value
  return stack.length ? stack[stack.length - 1] : null
}

function applySnapshot(body) {
  data.value = body
  items.value = Array.isArray(body.items) ? body.items : []
  const n = Number(body.total)
  total.value = Number.isFinite(n) ? n : items.value.length
  nextCursor.value = body.next_cursor || null
  hasMore.value = Boolean(body.has_more)
}

/**
 * 拉取全局快照。
 * · 409 `bus.snapshot_stale`（游标快照被淘汰 / 授权变化）→ 丢弃游标，从第一段自动重载一次；
 * · 其它错误照常落到 ErrorAlert。
 */
async function load(opts = {}) {
  const { reset = false, retryOnStale = true } = opts
  if (reset) cursorStack.value = []
  loading.value = true
  error.value = null
  try {
    const body = await api.get('/bus/overview', {
      query: compactQuery({
        limit: filters.limit,
        cursor: currentCursor(),
      }),
    })
    applySnapshot(body)
    await loadLayouts(items.value)
  } catch (e) {
    const info = errInfo(e)
    if (info.err === 'bus.snapshot_stale' && retryOnStale) {
      loading.value = false
      return load({ reset: true, retryOnStale: false })
    }
    error.value = info
    data.value = null
    items.value = []
    total.value = 0
    nextCursor.value = null
    hasMore.value = false
    layouts.value = {}
  } finally {
    loading.value = false
  }
}

function resetAndLoad() {
  cursorStack.value = []
  load()
}
async function nextPage() {
  if (!nextCursor.value) return
  cursorStack.value.push(nextCursor.value)
  await load()
}
async function prevPage() {
  if (!cursorStack.value.length) return
  cursorStack.value.pop()
  await load()
}

function reload() {
  cursorStack.value = []
  if (view.value === 'node' && nodeId.value) {
    load()
    loadNodeBus({ reset: true })
  } else {
    load()
  }
}
function refresh() {
  if (view.value === 'node' && nodeId.value) loadNodeBus({ reset: true })
  reload()
}

/* ---------------------------------------------------------------- 视图切换 */
const view = ref('global')

function focusRow(id) {
  return id === focusExecution.value ? 'row-focus' : ''
}
function rowClass({ row }) {
  return focusRow(row.execution_id)
}

/* ---------------------------------------------------------------- 节点钻取 */
const nodeId = ref('')
const nodeLoading = ref(false)
const nodeError = ref(null)
const nodeData = ref(null)
const nodeCursorStack = ref([])
const nodeNextCursor = ref(null)
const focusExecution = ref('')

const currentNode = computed(() => nodes.value.find((n) => n.id === nodeId.value) || null)
const runningCount = computed(() => {
  const list = nodeData.value?.running_tasks
  return Array.isArray(list) ? list.length : null
})
const nodePageIndex = computed(() => nodeCursorStack.value.length + 1)

function nodeCursor() {
  const stack = nodeCursorStack.value
  return stack.length ? stack[stack.length - 1] : null
}

async function loadNodeBus(opts = {}) {
  const { reset = false, retryOnStale = true } = opts
  if (!nodeId.value) return
  if (reset) nodeCursorStack.value = []
  nodeLoading.value = true
  nodeError.value = null
  try {
    const body = await api.get(`/nodes/${encodeURIComponent(nodeId.value)}/bus`, {
      query: compactQuery({
        limit: filters.limit,
        cursor: nodeCursor(),
      }),
    })
    nodeData.value = body
    nodeNextCursor.value = body.next_cursor || null
  } catch (e) {
    const info = errInfo(e)
    if (info.err === 'bus.snapshot_stale' && retryOnStale) {
      nodeLoading.value = false
      return loadNodeBus({ reset: true, retryOnStale: false })
    }
    nodeError.value = info
    nodeData.value = null
    nodeNextCursor.value = null
  } finally {
    nodeLoading.value = false
  }
}

async function nodeNextPage() {
  if (!nodeNextCursor.value) return
  nodeCursorStack.value.push(nodeNextCursor.value)
  await loadNodeBus()
}
async function nodePrevPage() {
  if (!nodeCursorStack.value.length) return
  nodeCursorStack.value.pop()
  await loadNodeBus()
}

/** 星图点击星球 → 同页切到钻取视图（保留返回全局的入口） */
async function drillNode(id) {
  if (!id) return
  nodeId.value = id
  view.value = 'node'
  focusExecution.value = ''
  nodeData.value = null
  nodeCursorStack.value = []
  await loadNodeBus({ reset: true })
}

function onNodePick(id) {
  if (!id) {
    view.value = 'global'
    nodeData.value = null
    nodeCursorStack.value = []
    return
  }
  drillNode(id)
}

function backToGlobal() {
  view.value = 'global'
  focusExecution.value = ''
}

/* ---------------------------------------------------------------- 展示助手 */
/** 未知 ≠ 0：null / undefined 一律显示「未知」 */
function bytesOrUnknown(v) {
  if (v === null || v === undefined || v === '') return '未知'
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  if (n < 1024) return `${n} B`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MB`
  return `${(n / 1024 / 1024 / 1024).toFixed(2)} GB`
}

function rateOrUnknown(v) {
  if (v === null || v === undefined || v === '') return '未知'
  return `${bytesOrUnknown(v)}/s`
}

/** 一条腿的速率：`bytes_per_sec`（按覆盖时长算的权威速率）优先，`payload_bytes_per_sec` 兜底 */
function legRate(leg) {
  if (!leg) return null
  const v = leg.bytes_per_sec != null ? leg.bytes_per_sec : leg.payload_bytes_per_sec
  return v == null ? null : v
}
function legRateText(leg) {
  if (!leg) return '未知'
  return rateOrUnknown(legRate(leg))
}
/** `wire_bytes_total` 缺失 = 没有网络观测，不是 0 */
function wireText(leg) {
  if (!leg || leg.wire_bytes_total == null) return '无网络观测'
  return bytesOrUnknown(leg.wire_bytes_total)
}

function ageOrUnknown(v) {
  if (v === null || v === undefined || v === '') return '未知'
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  if (n < 60) return `${n.toFixed(1)} s`
  if (n < 3600) return `${(n / 60).toFixed(1)} min`
  return `${(n / 3600).toFixed(1)} h`
}

function isPositive(v) {
  return typeof v === 'number' && Number.isFinite(v) && v > 0
}

/** 节点状态 → 语义色（在线绿 / 失联红 / 排空琥珀 / 停止灰 / 其它中性） */
function nodeStatusTone(s) {
  const v = String(s || '').toLowerCase()
  if (v === 'online' || v === 'ready') return 'ok'
  if (v === 'lost' || v === 'offline' || v === 'failed') return 'danger'
  if (v === 'draining' || v === 'degraded') return 'warn'
  if (v === 'stopped' || v === 'exited') return 'stop'
  return 'unknown'
}

/** 两组指标：流量（两腿各自观测）+ 积压与延迟；数值在页面侧格式化，组件只负责排版 */
const kpiGroups = computed(() => {
  const t = data.value?.totals || {}
  const lag =
    isPositive(t.num_pending) || isPositive(t.num_ack_pending) || isPositive(t.oldest_unacked_age_s)
  const backlogUnknown = t.num_pending == null && t.num_ack_pending == null
  return [
    {
      key: 'flow',
      label: '流量',
      note: '两段腿各自观测，不相加',
      items: [
        { label: '逻辑块', value: numOrUnknown(t.logical_blocks), foot: '已提交数据块' },
        { label: '逻辑数据量', value: bytesOrUnknown(t.logical_bytes), foot: '不是网线字节' },
        { label: '生产速率', value: rateOrUnknown(t.produce_bytes_per_s), foot: '生产 → broker 腿' },
        { label: '消费速率', value: rateOrUnknown(t.consume_bytes_per_s), foot: 'broker → 消费 腿' },
      ],
    },
    {
      key: 'lag',
      label: '积压与延迟',
      note: '条数 ≠ 时长',
      items: [
        {
          label: '积压（待取 / 待确认）',
          value: `${numOrUnknown(t.num_pending)} / ${numOrUnknown(t.num_ack_pending)}`,
          foot: '积压 ≠ 延迟',
          tone: backlogUnknown ? 'default' : lag ? 'warn' : 'default',
        },
        {
          label: '最久未确认',
          value: ageOrUnknown(t.oldest_unacked_age_s),
          foot: '延迟 · 最久未确认时长',
          tone: isPositive(t.oldest_unacked_age_s) ? 'warn' : 'default',
        },
      ],
    },
  ]
})

onMounted(async () => {
  await Promise.all([loadWorkspaces(), loadNodes()])
  await load()
})

</script>

<style scoped>
.bus {
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.bus .page-head {
  margin-bottom: 2px;
}
.page-badge.ghost {
  background: transparent;
  color: var(--dfc-text-3);
  border: 1px solid var(--dfc-line-strong);
  font-weight: 500;
}

/* ------------------------------------------------------------ 筛选条 */
.toolbar {
  padding: 0;
}
.toolbar-row {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  padding: 10px 14px;
}
.tb-label {
  font-size: 12px;
  color: var(--dfc-text-2);
  white-space: nowrap;
}
.tb-sep {
  width: 1px;
  height: 18px;
  background: var(--dfc-line-strong);
  margin: 0 2px;
}
.tb-limit {
  width: 108px;
}
.tb-node {
  width: 208px;
}
.tb-spacer {
  flex: 1;
}
.tb-hint {
  font-size: 11px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}
.tb-seg {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}

/* ------------------------------------------------------------ 星图 + 右栏 */
.bus-main {
  display: grid;
  grid-template-columns: minmax(0, 1.72fr) minmax(0, 1fr);
  gap: 16px;
  align-items: start;
}
.bus-main > * {
  min-width: 0;
}
.map-card {
  overflow: hidden;
}
.map-tools {
  display: flex;
  align-items: center;
  gap: 8px;
}
.map-stage {
  width: 100%;
  height: 452px;
  min-height: 452px;
  padding: 10px;
}
.map-stage :deep(.starmap),
.map-stage :deep(.nodestar) {
  height: 100%;
  min-height: 0;
}
.map-error,
.map-empty {
  height: 100%;
}
.map-foot {
  padding: 8px 14px 10px;
  border-top: 1px solid var(--dfc-line);
  font-size: 11px;
  color: var(--dfc-text-3);
  line-height: 1.6;
}

.bus-side {
  display: flex;
  flex-direction: column;
  gap: 16px;
  min-width: 0;
}
.side-card {
  overflow: hidden;
}
.side-body {
  padding: 14px 16px 12px;
}
.side-kv {
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px 14px;
}
.side-kv .v {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.side-foot {
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px dashed var(--dfc-line);
  font-size: 10.5px;
  color: var(--dfc-text-3);
}

/* 站点列表 */
.site-list {
  list-style: none;
  margin: 0;
  padding: 6px 8px 8px;
}
.site-row {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 9px 10px;
  border-radius: 8px;
  border: 1px solid transparent;
  cursor: pointer;
  transition: background 0.12s ease, border-color 0.12s ease;
}
.site-row:hover {
  background: color-mix(in srgb, var(--dfc-primary) 3%, var(--dfc-surface));
  border-color: var(--dfc-line);
}
.site-dot {
  flex: none;
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: var(--dfc-line-strong);
}
.site-main {
  display: flex;
  flex-direction: column;
  gap: 1px;
  min-width: 0;
  flex: 1;
}
.site-name {
  font-size: 12.5px;
  font-weight: 600;
  color: var(--dfc-text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.site-id {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.site-meta {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 1px;
  flex: none;
}
.site-status {
  font-size: 11px;
  font-weight: 600;
}
.site-sub {
  font-size: 10.5px;
  color: var(--dfc-text-3);
}
.st-ok {
  background: var(--dfc-success);
}
.site-status.st-ok {
  background: transparent;
  color: var(--dfc-success);
}
.st-danger {
  background: var(--dfc-danger);
}
.site-status.st-danger {
  background: transparent;
  color: var(--dfc-danger);
}
.st-stop {
  background: var(--dfc-text-3);
}
.site-status.st-stop {
  background: transparent;
  color: var(--dfc-text-3);
}
.st-warn {
  background: var(--dfc-warn);
}
.site-status.st-warn {
  background: transparent;
  color: var(--dfc-warn);
}
.st-unknown {
  background: var(--dfc-line-strong);
}

/* 读法 */
.readlist {
  list-style: none;
  margin: 0;
  padding: 2px 16px 10px;
}
.readlist li {
  position: relative;
  padding-left: 11px;
  font-size: 11.5px;
  line-height: 1.72;
  color: var(--dfc-text-2);
}
.readlist li::before {
  content: "";
  position: absolute;
  left: 0;
  top: 8px;
  width: 3px;
  height: 3px;
  border-radius: 50%;
  background: var(--dfc-line-strong);
}
.readlist b {
  color: var(--dfc-text);
  font-weight: 600;
}
.note-meta {
  padding: 9px 16px 11px;
  border-top: 1px dashed var(--dfc-line);
  font-size: 10.5px;
  color: var(--dfc-text-3);
  line-height: 1.9;
}
.note-meta .k {
  display: inline-block;
  width: 58px;
  color: var(--dfc-text-3);
}
.note-meta .ell {
  display: inline-block;
  max-width: 190px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  vertical-align: bottom;
}

/* ------------------------------------------------------------ 明细表 */
.table-card {
  overflow: hidden;
}
.card-body.flush .table-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 10px 14px;
  border-top: 1px solid var(--dfc-line);
  font-size: 10.5px;
  color: var(--dfc-text-3);
}
.tf-actions {
  display: flex;
  gap: 8px;
}
.bus-table :deep(.row-focus) td {
  background: color-mix(in srgb, var(--dfc-primary) 5%, var(--dfc-surface));
}
.cell-main {
  font-size: 12px;
  color: var(--dfc-text);
  line-height: 1.5;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.cell-sub {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  line-height: 1.5;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.warn-text {
  color: var(--dfc-warn) !important;
  font-weight: 600;
}

/* 质量 chip：未知一律中性 */
.qchip {
  display: inline-flex;
  align-items: center;
  height: 19px;
  padding: 0 7px;
  border-radius: 999px;
  border: 1px solid var(--dfc-line-strong);
  background: color-mix(in srgb, var(--dfc-text-3) 6%, transparent);
  color: var(--dfc-text-2);
  font-size: 11px;
  font-weight: 600;
  white-space: nowrap;
}
.qchip.q-fresh {
  border-color: color-mix(in srgb, var(--dfc-success) 26%, transparent);
  background: color-mix(in srgb, var(--dfc-success) 10%, transparent);
  color: var(--dfc-success);
}
.qchip.q-idle {
  border-color: color-mix(in srgb, var(--dfc-primary) 26%, transparent);
  background: color-mix(in srgb, var(--dfc-primary) 9%, transparent);
  color: var(--dfc-primary);
}
.qchip.q-stale {
  border-color: color-mix(in srgb, var(--dfc-warn) 28%, transparent);
  background: color-mix(in srgb, var(--dfc-warn) 10%, transparent);
  color: var(--dfc-warn);
}
.qchip.q-blocked {
  border-color: color-mix(in srgb, var(--dfc-danger) 28%, transparent);
  background: color-mix(in srgb, var(--dfc-danger) 10%, transparent);
  color: var(--dfc-danger);
}
.qchip.q-unknown {
  border-color: var(--dfc-line-strong);
  background: color-mix(in srgb, var(--dfc-text-3) 7%, transparent);
  color: var(--dfc-text-3);
}

/* 展开区 */
.expand {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 10px 16px 12px;
  background: color-mix(in srgb, var(--dfc-primary) 1.6%, var(--dfc-surface));
}
.leg-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
}
.leg-card {
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface);
  overflow: hidden;
}
.leg-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 7px 10px;
  border-bottom: 1px solid var(--dfc-line);
}
.leg-name {
  font-size: 11.5px;
  font-weight: 600;
  color: var(--dfc-text);
}
.leg-kv {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 6px 12px;
  padding: 8px 10px;
}
.leg-kv > div {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  font-size: 11px;
  min-width: 0;
}
.leg-kv > div:nth-child(5) {
  grid-column: 1 / -1;
}
.leg-kv .k {
  color: var(--dfc-text-3);
  white-space: nowrap;
}
.leg-kv b {
  font-weight: 550;
  color: var(--dfc-text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.frozen-line {
  display: flex;
  gap: 10px;
  font-size: 11px;
  line-height: 1.6;
  min-width: 0;
}
.frozen-line .k {
  flex: none;
  width: 62px;
  color: var(--dfc-text-3);
}
.frozen-line .v {
  flex: 1;
  min-width: 0;
  color: var(--dfc-text-2);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.role-chip {
  display: inline-block;
  margin-right: 4px;
  padding: 0 6px;
  border-radius: 4px;
  background: color-mix(in srgb, var(--dfc-primary) 8%, transparent);
  color: var(--dfc-primary);
  font-size: 10.5px;
  line-height: 18px;
}
.table-empty {
  padding: 14px 0;
}

/* 合并的业务空间列：rowspan 单元格默认垂直居中，会把名字推到整组中间；改成贴组顶 */
.bus-table :deep(.el-table__body td.el-table__cell:nth-child(2)) {
  vertical-align: top;
}
.bus-table :deep(.el-table__body td.el-table__cell:nth-child(2) .cell) {
  padding-top: 8px;
}

/* 执行总线未接入：设计要求显式区分「未接」与「无有效样本」，且不得显示成 0 / 健康 */
.bus-gap {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  padding: 13px 18px;
  border-color: color-mix(in srgb, var(--dfc-warn) 32%, var(--dfc-line));
  background: var(--dfc-warn-soft);
}
.bus-gap-body {
  min-width: 0;
}
.bus-gap-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
  font-weight: 650;
  color: var(--dfc-warn);
}
.bus-gap-dot {
  width: 8px;
  height: 8px;
  flex: none;
  border-radius: 50%;
  background: var(--dfc-warn);
  box-shadow: 0 0 0 3px color-mix(in srgb, var(--dfc-warn) 18%, transparent);
}
.bus-gap-desc {
  margin: 5px 0 0;
  font-size: 12px;
  line-height: 1.7;
  color: var(--dfc-text-2);
}
.bus-gap-desc .num {
  color: var(--dfc-text);
}
.bus-gap-tag {
  flex: none;
  padding: 2px 8px;
  border: 1px dashed color-mix(in srgb, var(--dfc-warn) 40%, var(--dfc-line));
  border-radius: 999px;
  font-size: 11px;
  color: var(--dfc-warn);
  white-space: nowrap;
}

@media (max-width: 1180px) {
  .bus-main {
    grid-template-columns: minmax(0, 1fr);
  }
  .map-stage {
    height: 388px;
    min-height: 388px;
  }
}
@media (max-width: 900px) {
  .bus-gap {
    flex-direction: column;
    gap: 8px;
  }
  .bus-gap-tag {
    align-self: flex-start;
  }
  .side-kv {
    grid-template-columns: minmax(0, 1fr);
  }
  .leg-grid {
    grid-template-columns: minmax(0, 1fr);
  }
  .tb-spacer {
    display: none;
  }
}
</style>
