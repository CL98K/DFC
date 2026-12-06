<!--
  执行详情（运行监控 · 执行详情页）

  信息层级（对应 docs/design/数织云DFC架构设计.md §8.10 / 可观测性.md）：
    1. 这是什么执行：编号（可复制）+ 状态徽标 + run_id / 触发 / 控制意图 / 实时通道
    2. 现在什么阶段：步骤进度、成功/失败步骤、耗时与行数
    3. 什么时候发生了什么：时间线（只摆接口里真实存在的时间，不推断）
    4. 哪一步卡住/失败：步骤表（失败原因码可复制、重试次数、节点与延迟）
    5. 产出了什么：边账本（chunks/eof/ordinal）+ 数据块清单（状态、行数、字节）
    6. 发生了什么：执行内日志（按步骤/级别精确过滤）
    7. 落在哪：运行环境事实 + 发布快照

  接口以实现为准（dfc/web/handlers/exec.py、dfc/services/exec/execution.py）：
    GET /executions/{id} → execution / summary / steps / chunks / logs / release_json /
    control_intent / control_revision / recovery_state / recovery_reason / finalized_at /
    stage / bus_state / bus_placement / broker_node_id / edges
    GET /executions/{id}/steps/{step}/chunks?page&size&status&partition_id&edge_id&attempt&epoch
    GET /executions/{id}/steps/{step}/chunks/{chunk}?limit&edge_id&partition_id&attempt&epoch
    GET /executions/{id}/logs?page&size&step&level
  状态枚举以 LISTABLE_STATUSES / CHUNK_STATES 为准（queued/running/succeeded/failed/stopped/lost），
  不自己发明中间态；停止按钮只在 running 时出现（409 execution.not_stoppable 的页面侧前置）。
-->
<template>
  <div class="page exec-detail">
    <div class="page-head">
      <div class="page-heading">
        <h1 class="page-title">
          执行详情
          <ExecCopyText class="head-id" :value="id" mono />
        </h1>
        <p class="page-desc">
          一次执行的时间线、步骤、数据块与日志。状态与停止口径来自服务端状态机，页面不自行推断。
        </p>
        <div class="head-meta">
          <ExecStatusBadge :status="currentStatus" />
          <span v-if="statusHint" class="meta-item hint-warn">
            <el-icon><Warning /></el-icon>
            <span>{{ statusHint }}</span>
          </span>
          <span class="meta-item">
            <span class="meta-k">run_id</span>
            <b class="mono">{{ execObj.run_id || '—' }}</b>
          </span>
          <span class="meta-item">
            <span class="meta-k">触发</span>
            <b>{{ execObj.trigger_label || '—' }}</b>
            <span v-if="execObj.trigger_kind" class="dim small">/ {{ execObj.trigger_kind }}</span>
          </span>
          <span v-if="controlIntent && controlIntent !== 'run'" class="meta-item">
            <span class="meta-k">控制意图</span>
            <b class="mono">{{ controlIntent }}<template v-if="controlRevision != null"> · rev {{ controlRevision }}</template></b>
          </span>
          <span class="meta-item">
            <span class="meta-k">实时</span>
            <b :class="degraded ? 'state-warn' : 'state-ok'">{{ degraded ? '降级轮询' : '推送中' }}</b>
          </span>
          <span class="meta-item">
            <span class="meta-k">刷新</span>
            <b class="mono">{{ updatedAt || '—' }}</b>
          </span>
        </div>
      </div>
      <div class="page-actions">
        <el-button @click="goList">返回列表</el-button>
        <el-button :loading="loading" @click="reload">刷新</el-button>
        <el-button
          v-if="currentStatus === 'running'"
          type="danger"
          plain
          :disabled="!canStop || stopping"
          :loading="stopping"
          @click="stop"
        >
          停止执行
        </el-button>
      </div>
    </div>

    <ErrorAlert :error="error" retryable @retry="reload" class="mb12" />

    <el-alert
      v-if="degraded"
      class="mb12"
      type="warning"
      show-icon
      :closable="false"
      :title="hint || '实时推送已断开，正在使用降级刷新'"
    />

    <div class="stat-grid cols-4">
      <div class="stat">
        <div class="stat-icon"><el-icon><List /></el-icon></div>
        <div class="stat-label">步骤进度</div>
        <div class="stat-value mono">
          {{ fmtInt(summary.steps_done) }}<span class="unit">/ {{ fmtInt(summary.steps_total) }}</span>
        </div>
        <div class="stat-foot">块 {{ fmtInt(summary.blocks_done) }} / {{ fmtInt(summary.blocks_total) }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon ok"><el-icon><Select /></el-icon></div>
        <div class="stat-label">成功步骤</div>
        <div class="stat-value mono ok">{{ fmtInt(succeededSteps) }}</div>
        <div class="stat-foot">共 {{ fmtInt(steps.length) }} 个步骤 · 重试 {{ fmtInt(retryCount) }} 次</div>
      </div>
      <div class="stat">
        <div class="stat-icon" :class="failedSteps ? 'danger' : ''"><el-icon><CircleClose /></el-icon></div>
        <div class="stat-label">失败步骤</div>
        <div class="stat-value mono" :class="{ danger: failedSteps > 0 }">{{ fmtInt(failedSteps) }}</div>
        <div class="stat-foot">{{ failedSteps ? '在步骤表复制失败原因码' : lostSteps ? `另有 ${lostSteps} 个步骤失联（lost ≠ failed）` : '没有失败步骤' }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><Timer /></el-icon></div>
        <div class="stat-label">耗时</div>
        <div class="stat-value mono">{{ elapsedDisplay.value }}<span v-if="elapsedDisplay.unit" class="unit">{{ elapsedDisplay.unit }}</span></div>
        <div class="stat-foot">行数 {{ fmtInt(summary.rows_total) }} · 开始 {{ fullTime(summary.started_at) }}</div>
      </div>
    </div>

    <nav class="anchor-nav" aria-label="详情区块">
      <button
        v-for="item in navItems"
        :key="item.id"
        type="button"
        class="anchor-chip"
        :class="{ active: activeAnchor === item.id }"
        @click="scrollTo(item.id)"
      >
        {{ item.label }}
      </button>
    </nav>

    <!-- 1. 时间线 -->
    <section id="sec-timeline" class="card mt16">
      <div class="card-head">
        <div class="card-title">
          时间线
          <span class="dim small">只展示接口中真实存在的时间点</span>
        </div>
        <div class="card-actions">
          <span class="dim small">{{ terminalLabel }}</span>
        </div>
      </div>
      <div class="card-body">
        <ExecTimeline :items="timelineItems" />

        <div class="section-label mt16">关键事实</div>
        <div class="kv-cells">
          <div class="kv-cell">
            <span class="k">流程 / 版本</span>
            <span class="v mono">{{ execObj.flow || '—' }}<template v-if="execObj.release"> · {{ execObj.release }}</template></span>
          </div>
          <div class="kv-cell">
            <span class="k">流所有者</span>
            <span class="v">{{ execObj.flow_owner || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">归属节点</span>
            <span class="v mono">{{ execObj.home_node || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">收敛时间（finalized_at）</span>
            <span class="v mono">{{ finalizedAt ? fullTime(finalizedAt) : '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">阶段 stage</span>
            <span class="v mono">{{ stage || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">trace_id</span>
            <span class="v"><ExecCopyText :value="execObj.trace_id" :label="execObj.trace_id || '—'" mono compact /></span>
          </div>
          <div class="kv-cell">
            <span class="k">父执行 parent_id</span>
            <span class="v"><ExecCopyText :value="execObj.parent_id" :label="execObj.parent_id || '—'" mono compact /></span>
          </div>
          <div class="kv-cell">
            <span class="k">恢复状态</span>
            <span class="v">
              <template v-if="recoveryState">{{ recoveryState }}<span v-if="recoveryReason" class="dim"> · {{ recoveryReason }}</span></template>
              <template v-else>—</template>
            </span>
          </div>
        </div>
      </div>
    </section>

    <!-- 2. 步骤 -->
    <section id="sec-steps" class="card mt16">
      <div class="card-head">
        <div class="card-title">
          步骤
          <span class="dim small">{{ fmtInt(steps.length) }} 个步骤 · blocks {{ fmtInt(summary.blocks_done) }} / {{ fmtInt(summary.blocks_total) }}</span>
        </div>
        <div class="card-actions">
          <el-switch v-model="onlyFailed" size="small" active-text="只看异常" />
          <el-button size="small" text @click="reload">刷新</el-button>
        </div>
      </div>
      <div class="card-body flush">
        <div class="table-scroll">
          <el-table
            :data="stepRows"
            v-loading="loading"
            size="small"
            class="dfc-list-table exec-steps"
            :row-class-name="stepRowClass"
          >
            <el-table-column label="步骤" min-width="190">
              <template #default="{ row }">
                <div class="cell-main mono">{{ row.name || row.id }}</div>
                <div class="cell-sub mono">{{ row.id }}</div>
              </template>
            </el-table-column>
            <el-table-column label="状态" width="88">
              <template #default="{ row }"><ExecStatusBadge :status="row.status" size="sm" /></template>
            </el-table-column>
            <el-table-column label="块 / 行数" width="140">
              <template #default="{ row }">
                <div class="mono">
                  {{ fmtInt(row.blocks_in) }} <span class="dim">→</span> {{ fmtInt(row.blocks_out) }}
                </div>
                <div class="cell-sub mono">{{ fmtInt(row.rows) }} 行</div>
              </template>
            </el-table-column>
            <el-table-column label="尝试 / 纪元" width="104">
              <template #default="{ row }">
                <div class="mono">attempt {{ numOrUnknown(row.attempt) }}</div>
                <div class="cell-sub mono">epoch {{ numOrUnknown(row.epoch) }}</div>
              </template>
            </el-table-column>
            <el-table-column label="节点 / 延迟" width="130">
              <template #default="{ row }">
                <div class="mono ellip" :title="row.worker || ''">{{ row.worker || '—' }}</div>
                <div class="cell-sub mono">lag {{ row.lag == null ? '未知' : fmtInt(row.lag) }}</div>
              </template>
            </el-table-column>
            <el-table-column label="开始时间" width="140">
              <template #default="{ row }">
                <span class="mono small">{{ fullTime(row.started_at) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="耗时" width="80" align="right">
              <template #default="{ row }">
                <span class="mono">{{ row.cost_ms == null ? '—' : fmtMs(row.cost_ms) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="失败原因" min-width="190">
              <template #default="{ row }">
                <ExecCopyText v-if="row.fail_reason" :value="row.fail_reason" :label="row.fail_reason" tone="danger" compact />
                <span v-else class="dim">—</span>
              </template>
            </el-table-column>
            <el-table-column label="操作" align="left" width="76" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <button type="button" class="link-btn" @click="openStepLogs(row)">日志</button>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-icon"><el-icon><Tickets /></el-icon></div>
                <div class="empty-title">暂无步骤</div>
                <div class="empty-desc">该执行尚未产生步骤记录（queued 阶段或调度未展开）。</div>
              </div>
            </template>
          </el-table>
        </div>
      </div>
    </section>

    <!-- 3. 数据块 -->
    <section id="sec-chunks" class="card mt16">
      <div class="card-head">
        <div class="card-title">
          数据块
          <span class="dim small">边账本 + 按步骤分页查询结果块</span>
        </div>
        <div class="card-actions">
          <span class="dim small">共 {{ fmtInt(chunksTotal) }} 块</span>
        </div>
      </div>
      <div class="card-body">
        <div class="section-label">
          边账本
          <span class="dim small">每条边只记录 kind / ordinal，EOF 序号属于 source chunk 账本</span>
        </div>
        <div class="table-scroll">
          <el-table :data="edges" size="small" class="dfc-list-table edge-table" max-height="220">
            <el-table-column label="边" min-width="200">
              <template #default="{ row }"><span class="mono">{{ row.edge_id || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="分区" width="90">
              <template #default="{ row }"><span class="mono">{{ row.partition_id == null ? '—' : row.partition_id }}</span></template>
            </el-table-column>
            <el-table-column label="块数" width="90" align="right">
              <template #default="{ row }"><span class="mono">{{ fmtInt(row.chunks) }}</span></template>
            </el-table-column>
            <el-table-column label="EOF" width="90">
              <template #default="{ row }">
                <span class="mono">{{ row.eof ? '已 EOF' : '未 EOF' }}</span>
                <div v-if="row.eof_chunks" class="cell-sub mono">{{ fmtInt(row.eof_chunks) }} 个</div>
              </template>
            </el-table-column>
            <el-table-column label="最后序号" width="110" align="right">
              <template #default="{ row }"><span class="mono">{{ row.last_ordinal == null ? '—' : fmtInt(row.last_ordinal) }}</span></template>
            </el-table-column>
            <el-table-column label="已提交序号" width="120" align="right">
              <template #default="{ row }"><span class="mono">{{ row.committed_ordinal == null ? '—' : fmtInt(row.committed_ordinal) }}</span></template>
            </el-table-column>
            <template #empty>
              <div class="dim small pad12">该执行没有边账本记录。</div>
            </template>
          </el-table>
        </div>

        <div class="section-label mt16">按步骤查询</div>
        <div class="filters chunk-filters">
          <el-select v-model="chunkStep" placeholder="选择步骤" clearable style="width: 220px" @change="reloadChunks">
            <el-option v-for="s in steps" :key="s.id" :label="s.name || s.id" :value="s.id" />
          </el-select>
          <el-select v-model="chunkStatus" placeholder="全部状态" clearable style="width: 140px" @change="reloadChunks">
            <el-option v-for="s in CHUNK_STATES" :key="s" :label="statusText(s)" :value="s" />
          </el-select>
          <el-button :disabled="!chunkStep" :loading="chunksLoading" @click="reloadChunks">查询</el-button>
          <span v-if="!chunkStep" class="dim small">选择步骤后按页查询块清单</span>
        </div>

        <div class="table-scroll mt12">
          <el-table :data="chunks" v-loading="chunksLoading" size="small" class="dfc-list-table chunk-table">
            <el-table-column label="块" min-width="190">
              <template #default="{ row }">
                <div class="cell-main mono">#{{ row.chunk_no == null ? '—' : row.chunk_no }}</div>
                <div class="cell-sub mono ellip" :title="row.chunk_id">{{ row.chunk_id }}</div>
              </template>
            </el-table-column>
            <el-table-column label="步骤 / 边" min-width="150">
              <template #default="{ row }">
                <div class="mono ellip" :title="row.step_id">{{ row.step_id || '—' }}</div>
                <div class="cell-sub mono ellip" :title="row.edge_id">{{ row.edge_id || '—' }}</div>
              </template>
            </el-table-column>
            <el-table-column label="分区" width="90" align="right">
              <template #default="{ row }"><span class="mono">{{ row.partition_id == null ? '—' : row.partition_id }}</span></template>
            </el-table-column>
            <el-table-column label="尝试" width="90">
              <template #default="{ row }">
                <div class="mono">a{{ numOrUnknown(row.attempt) }}</div>
                <div class="cell-sub mono">e{{ numOrUnknown(row.epoch) }}</div>
              </template>
            </el-table-column>
            <el-table-column label="状态" width="110">
              <template #default="{ row }">
                <ExecStatusBadge :status="row.state || row.status" size="sm" />
                <div v-if="row.state" class="cell-sub mono">{{ row.status }}</div>
              </template>
            </el-table-column>
            <el-table-column label="行数 / 字节" width="120" align="right">
              <template #default="{ row }">
                <div class="mono">{{ fmtInt(row.rows) }}</div>
                <div class="cell-sub mono">{{ fmtBytes(row.bytes) }}</div>
              </template>
            </el-table-column>
            <el-table-column label="提交时间" width="140">
              <template #default="{ row }"><span class="mono small">{{ fullTime(row.created_at) }}</span></template>
            </el-table-column>
            <el-table-column label="操作" align="left" width="76" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <button type="button" class="link-btn" @click="openChunkContent(row)">内容</button>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-icon"><el-icon><Box /></el-icon></div>
                <div class="empty-title">{{ chunkStep ? '该步骤暂无数据块' : '尚未选择步骤' }}</div>
                <div class="empty-desc">
                  {{ chunkStep ? '该步骤在当前状态下没有可查询的数据块。' : '数据块按步骤分页查询；步骤表里点「日志」或在本页选择步骤。' }}
                </div>
              </div>
            </template>
          </el-table>
        </div>

        <div v-if="chunkStep" class="table-foot">
          <span>第 {{ chunkPage }} 页 · 每页 {{ chunkSize }} 条 · 共 {{ fmtInt(chunksTotal) }} 条</span>
          <el-pagination
            v-model:current-page="chunkPage"
            v-model:page-size="chunkSize"
            :page-sizes="[20, 50, 100, 200]"
            :total="chunksTotal"
            layout="sizes, prev, pager, next"
            size="small"
            @current-change="loadChunks"
            @size-change="reloadChunks"
          />
        </div>
      </div>
    </section>

    <!-- 4. 日志 -->
    <section id="sec-logs" class="card mt16">
      <div class="card-head">
        <div class="card-title">
          执行日志
          <span class="dim small">按步骤（组件实例）与级别精确过滤</span>
        </div>
        <div class="card-actions">
          <el-switch v-model="follow" size="small" active-text="自动跟随" />
          <span class="dim small">共 {{ fmtInt(logsTotal) }} 条</span>
        </div>
      </div>
      <div class="card-body">
        <div class="filters log-filters">
          <el-select v-model="logFilter.step" placeholder="全部步骤" clearable style="width: 220px" @change="reloadLogs">
            <el-option v-for="name in logStepOptions" :key="name" :label="name" :value="name" />
          </el-select>
          <el-select v-model="logFilter.level" placeholder="全部级别" clearable style="width: 130px" @change="reloadLogs">
            <el-option v-for="lv in LOG_LEVELS" :key="lv" :label="lv" :value="lv" />
          </el-select>
          <el-button :loading="logsLoading" @click="loadLogs">查询</el-button>
          <el-button text @click="resetLogs">重置</el-button>
          <span class="dim small">
            本页只含执行日志；进程级日志在
            <router-link class="link" to="/service-logs">系统状态页</router-link>
            按 component / instance 查询（该页不接收路由参数，需在页面内选择来源）
          </span>
        </div>

        <div class="table-scroll mt12">
          <el-table :data="logs" v-loading="logsLoading" size="small" class="dfc-list-table log-table">
            <el-table-column label="时间" width="152">
              <template #default="{ row }"><span class="mono small">{{ fullTime(row.ts) }}</span></template>
            </el-table-column>
            <el-table-column label="级别" width="80">
              <template #default="{ row }">
                <el-tag size="small" :type="levelType(row.level)" effect="plain">{{ row.level || '—' }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="步骤" width="150">
              <template #default="{ row }"><span class="mono ellip" :title="row.step">{{ row.step || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="消息" min-width="320" show-overflow-tooltip>
              <template #default="{ row }"><span class="mono">{{ row.msg }}</span></template>
            </el-table-column>
            <el-table-column label="追踪编号" width="150">
              <template #default="{ row }"><span class="mono dim ellip">{{ row.trace_id || '—' }}</span></template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-icon"><el-icon><Document /></el-icon></div>
                <div class="empty-title">暂无日志</div>
                <div class="empty-desc">当前过滤条件下没有执行日志；实时推送开启时新日志会自动追加。</div>
              </div>
            </template>
          </el-table>
        </div>

        <div class="table-foot">
          <span>第 {{ logFilter.page }} 页 · 每页 {{ logFilter.size }} 条 · 共 {{ fmtInt(logsTotal) }} 条（默认每页 20）</span>
          <el-pagination
            v-model:current-page="logFilter.page"
            v-model:page-size="logFilter.size"
            :page-sizes="[20, 50, 100, 200]"
            :total="logsTotal"
            layout="sizes, prev, pager, next"
            size="small"
            @current-change="loadLogs"
            @size-change="reloadLogs"
          />
        </div>
      </div>
    </section>

    <!-- 5. 运行环境 -->
    <section id="sec-env" class="card mt16">
      <div class="card-head">
        <div class="card-title">
          运行环境
          <span class="dim small">调度落点、总线放置与发布快照</span>
        </div>
        <div class="card-actions">
          <el-button size="small" text @click="goBus">总线总览</el-button>
        </div>
      </div>
      <div class="card-body">
        <div class="kv-cells">
          <div class="kv-cell">
            <span class="k">归属节点 home_node</span>
            <span class="v mono">{{ execObj.home_node || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">broker 节点</span>
            <span class="v mono">{{ brokerNodeId || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">总线放置</span>
            <span class="v mono">{{ busPlacementText || '—' }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">总线状态</span>
            <span class="v mono">{{ busStateText }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">放置版本</span>
            <span class="v mono">{{ busPlacementRevision == null ? '—' : busPlacementRevision }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">控制意图 / 版本</span>
            <span class="v mono">{{ controlIntent || '—' }}<template v-if="controlRevision != null"> · rev {{ controlRevision }}</template></span>
          </div>
          <div class="kv-cell">
            <span class="k">开始时间</span>
            <span class="v mono">{{ fullTime(summary.started_at || execObj.started_at) }}</span>
          </div>
          <div class="kv-cell">
            <span class="k">结束时间</span>
            <span class="v mono">{{ fullTime(summary.stopped_at || execObj.stopped_at) }}</span>
          </div>
        </div>

        <div class="section-label mt16">发布快照 release_json</div>
        <pre class="json-box">{{ releaseJsonText }}</pre>
      </div>
    </section>

    <el-dialog v-model="chunkDialog" title="数据块内容" width="80%" top="7vh" destroy-on-close>
      <div class="dialog-bar">
        <span class="dim small">行数上限</span>
        <el-input-number v-model="chunkLimit" :min="1" :max="200" :step="10" size="small" />
        <el-button size="small" :loading="chunkContentLoading" @click="loadChunkContent">取内容</el-button>
        <span v-if="chunkTarget" class="mono small dim">
          {{ chunkTarget.chunk_id }} · a{{ numOrUnknown(chunkTarget.attempt) }} / e{{ numOrUnknown(chunkTarget.epoch) }}
        </span>
      </div>

      <ErrorAlert v-if="chunkContentError" :error="chunkContentError" :retryable="true" @retry="loadChunkContent">
        <template v-if="chunkContentErrorHint" #hint>{{ chunkContentErrorHint }}</template>
      </ErrorAlert>

      <div v-if="chunkContent" class="preview-note">
        返回 {{ fmtInt(chunkContent.rows ? chunkContent.rows.length : 0) }} 行
        <span v-if="chunkContent.total != null">/ 共 {{ fmtInt(chunkContent.total) }} 行</span>
        <el-tag v-if="chunkContent.truncated" size="small" type="warning" effect="plain" class="ml8">已截断</el-tag>
      </div>

      <el-table
        v-if="chunkContent && chunkContent.rows && chunkContent.rows.length"
        :data="chunkRows"
        border
        size="small"
        max-height="440"
        class="mt12"
      >
        <el-table-column v-for="(c, i) in chunkContent.columns || []" :key="i" :min-width="120">
          <template #header>
            <div class="col-head">
              <span>{{ c.name }}</span>
              <span class="col-type">{{ c.type }}</span>
            </div>
          </template>
          <template #default="{ row }">
            <span class="mono" :class="{ dim: row[i] == null }">{{ cellText(row[i]) }}</span>
          </template>
        </el-table-column>
      </el-table>
      <el-empty v-else-if="!chunkContentLoading" :image-size="56" description="没有可展示的内容" />
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'

import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import ExecStatusBadge from '@/components/ExecStatusBadge.vue'
import ExecCopyText from '@/components/ExecCopyText.vue'
import ExecTimeline from '@/components/ExecTimeline.vue'
import { api } from '@/api/client'
import { useRealtime } from '@/realtime/useRealtime'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import { useSession } from '@/stores/session'
import {
  fmtBytes,
  fmtInt,
  fmtMs,
  fullTime,
  numOrUnknown,
  pretty,
  statusText,
} from '@/utils/format'

const route = useRoute()
const router = useRouter()
const session = useSession()

/** 停止执行：写权限 + 维护意图（与后端 execution.control 一致） */
const canStop = computed(() => session.can('execution.control', 'maintenance'))

const id = computed(() => String(route.params.id || ''))
const CHUNK_STATES = ['committed', 'producing', 'discarded']
const LOG_LEVELS = ['INFO', 'WARN', 'ERROR', 'DEBUG']
const TERMINAL = ['succeeded', 'failed', 'stopped', 'lost']

const loading = ref(false)
const error = ref(null)
const stopping = ref(false)
const updatedAt = ref('')

const summary = ref({})
const execObj = ref({})
const steps = ref([])
const edges = ref([])
const releaseJson = ref(null)
const controlIntent = ref('run')
const controlRevision = ref(null)
const recoveryState = ref('')
const recoveryReason = ref('')
const finalizedAt = ref('')
const stage = ref('')
const busState = ref('')
const busPlacement = ref('')
const busPlacementRevision = ref(null)
const brokerNodeId = ref('')

const onlyFailed = ref(false)
const activeAnchor = ref('sec-timeline')

// 锚点导航：只列页面上真实存在的五个区块，顺序即阅读顺序
const navItems = [
  { id: 'sec-timeline', label: '时间线' },
  { id: 'sec-steps', label: '步骤' },
  { id: 'sec-chunks', label: '数据块' },
  { id: 'sec-logs', label: '日志' },
  { id: 'sec-env', label: '运行环境' },
]

// 耗时：数值与单位分开排，单位走 .unit 小字号（数字本身等宽）
const elapsedDisplay = computed(() => {
  const raw = summary.value.elapsed_ms
  const ms = raw == null ? NaN : Number(raw)
  if (!Number.isFinite(ms)) return { value: '—', unit: '' }
  if (ms < 1000) return { value: fmtInt(ms), unit: 'ms' }
  if (ms < 60000) return { value: (ms / 1000).toFixed(1), unit: 's' }
  return { value: (ms / 60000).toFixed(1), unit: 'min' }
})

// 总线放置：服务端可能返回 '{}' 或 '[]' 这类空占位，页面不再把它当成有效落点
const busPlacementText = computed(() => {
  const raw = busPlacement.value
  if (raw == null) return ''
  const text = typeof raw === 'string' ? raw.trim() : JSON.stringify(raw)
  if (!text || text === '{}' || text === '[]' || text === 'null') return ''
  return text
})

// 总线状态：枚举以服务端 schema 为准（base.sql:969），未识别的取值原样展示
const BUS_STATE_LABELS = {
  planned: '已规划',
  provisioning: '准备中',
  ready: '就绪',
  cleanup_pending: '待清理',
  deleting: '删除中',
  deleted: '已删除',
}
const busStateText = computed(() => {
  const raw = busState.value
  if (!raw) return '—'
  return BUS_STATE_LABELS[raw] || raw
})

// 数据块
const chunkStep = ref('')
const chunkStatus = ref('')
const chunkPage = ref(1)
const chunkSize = ref(20)
const chunks = ref([])
const chunksTotal = ref(0)
const chunksLoading = ref(false)

const chunkDialog = ref(false)
const chunkTarget = ref(null)
const chunkLimit = ref(20)
const chunkContent = ref(null)
const chunkContentError = ref(null)
const chunkContentLoading = ref(false)
const chunkRows = computed(() => {
  const rows = (chunkContent.value && chunkContent.value.rows) || []
  return rows.map((row) => {
    const out = {}
    for (let i = 0; i < row.length; i += 1) out[i] = row[i]
    return out
  })
})

// 日志
const logFilter = reactive({ page: 1, size: 20, step: '', level: '' })
const logs = ref([])
const logsTotal = ref(0)
const logsLoading = ref(false)
const logSteps = ref([])
const follow = ref(true)
// 日志只在首次进入某个执行时随详情加载一次；之后轮询不再重载，避免把用户
// 正在看的日志/分页重置（F08）。用户点「刷新」或改过滤条件才重新拉 /logs。
let logsForId = ''

const logStepOptions = computed(() => {
  const names = new Set()
  for (const s of steps.value) if (s.name) names.add(s.name)
  for (const n of logSteps.value) if (n) names.add(n)
  return [...names].sort()
})

const currentStatus = computed(() => summary.value.status || execObj.value.status || '')
const isTerminal = computed(() => TERMINAL.includes(currentStatus.value))
const terminalLabel = computed(() => {
  const s = currentStatus.value
  if (!s) return '状态未知'
  if (s === 'running') return '执行中'
  if (isTerminal.value) return '终态：' + statusText(s)
  if (s === 'queued') return '排队中'
  return statusText(s)
})

// 异常终态的操作提示：只解释服务端口径，不提供页面侧「修复」按钮
const statusHint = computed(() => {
  const s = currentStatus.value
  if (s === 'lost') return '执行器心跳丢失，步骤标记 lost'
  if (s === 'failed') return '失败：在步骤表复制失败原因码，或到日志区按步骤筛选'
  if (s === 'stopped') return '已停止：已提交的数据块不回滚'
  return ''
})

const succeededSteps = computed(() => steps.value.filter((s) => s.status === 'succeeded').length)
const failedSteps = computed(() => steps.value.filter((s) => s.status === 'failed').length)
// lost 是失联终态，不等于 failed；分开计数，避免把「节点失联」误报成「步骤失败」
const lostSteps = computed(() => steps.value.filter((s) => s.status === 'lost').length)
const retryCount = computed(() => {
  let n = 0
  for (const s of steps.value) {
    const a = Number(s.attempt)
    if (Number.isFinite(a) && a > 1) n += a - 1
  }
  return n
})

const stepRows = computed(() => {
  if (!onlyFailed.value) return steps.value
  return steps.value.filter((s) => s.status === 'failed' || s.status === 'lost' || s.status === 'rejected')
})

const releaseJsonText = computed(() => {
  if (releaseJson.value == null) return '（本次执行没有发布快照）'
  return pretty(releaseJson.value)
})

const chunkContentErrorHint = computed(() => {
  const e = chunkContentError.value
  if (!e) return ''
  if (e.err === 'execution.chunk_expired') return '内容已被回收，无法再取；块账本仍保留在数据块清单中。'
  if (e.err === 'execution.chunk_not_found') return '该数据块不存在，可能已被清理。'
  return ''
})

function levelType(level) {
  const lv = String(level || '').toUpperCase()
  if (lv === 'ERROR' || lv === 'FATAL') return 'danger'
  if (lv === 'WARN' || lv === 'WARNING') return 'warning'
  if (lv === 'DEBUG' || lv === 'TRACE') return 'info'
  return 'success'
}

function cellText(v) {
  if (v == null) return 'NULL'
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

function stepRowClass({ row }) {
  if (row.status === 'failed') return 'row-failed'
  if (row.status === 'running' || row.status === 'leased') return 'row-running'
  return ''
}

const timelineItems = computed(() => {
  const s = summary.value || {}
  const ex = execObj.value || {}
  const startTime = s.started_at || ex.started_at
  const items = [
    {
      key: 'start',
      label: '开始执行',
      time: startTime ? fullTime(startTime) : '',
      tone: startTime ? 'done' : s.status === 'queued' ? 'current' : 'pending',
      detail: startTime ? ex.trigger_label || '' : '已提交，等待调度',
    },
  ]

  const lastStep = steps.value.reduce((acc, step) => {
    const t = step.finished_at || step.started_at
    if (!t) return acc
    return !acc || String(t) > String(acc) ? t : acc
  }, '')
  const progressed = (Number(s.steps_done) || 0) > 0 || steps.value.length > 0
  items.push({
    key: 'steps',
    label: '步骤推进',
    time: lastStep ? fullTime(lastStep) : '',
    tone: isTerminal.value ? (succeededSteps.value > 0 ? 'done' : 'pending') : progressed ? 'current' : 'pending',
    detail: `步骤 ${fmtInt(s.steps_done)} / ${fmtInt(s.steps_total)} · 块 ${fmtInt(s.blocks_done)} / ${fmtInt(s.blocks_total)}`,
  })

  if (recoveryState.value) {
    items.push({
      key: 'recovery',
      label: '恢复检查',
      time: '',
      // 只要有 recovery_state，就说明服务端仍在校验/接管，不画成已完成
      tone: 'current',
      detail: [recoveryState.value, recoveryReason.value].filter(Boolean).join(' · '),
    })
  }

  const endTime = s.stopped_at || ex.stopped_at || finalizedAt.value
  items.push({
    key: 'end',
    label: isTerminal.value ? '结束' : '等待结束',
    time: endTime ? fullTime(endTime) : '',
    tone: !isTerminal.value ? 'pending' : failedSteps.value > 0 || ['failed', 'lost'].includes(s.status) ? 'danger' : 'done',
    detail: isTerminal.value ? `终态 ${statusText(s.status)}` : '尚未进入终态',
  })
  return items
})

async function loadAll() {
  loading.value = true
  error.value = null
  try {
    const data = await api.get(`/executions/${encodeURIComponent(id.value)}`)
    execObj.value = data.execution || {}
    summary.value = data.summary || {}
    steps.value = Array.isArray(data.steps) ? data.steps : []
    edges.value = Array.isArray(data.edges) ? data.edges : []
    releaseJson.value = data.release_json == null ? null : data.release_json
    controlIntent.value = data.control_intent || 'run'
    controlRevision.value = data.control_revision ?? null
    recoveryState.value = data.recovery_state || ''
    recoveryReason.value = data.recovery_reason || ''
    finalizedAt.value = data.finalized_at || ''
    stage.value = data.stage || ''
    busState.value = data.bus_state || ''
    busPlacement.value = data.bus_placement || ''
    busPlacementRevision.value = data.bus_placement_revision ?? null
    brokerNodeId.value = data.broker_node_id || ''

    // 日志与详情分开加载：轮询只刷新头部/状态/步骤，不重载日志（否则会重置
    // 用户正在看的日志与分页）。首次进入本次执行时随详情带一页日志。
    if (logsForId !== id.value) {
      logsForId = id.value
      const inlineLogs = Array.isArray(data.logs) ? data.logs : []
      logs.value = inlineLogs
      logsTotal.value = inlineLogs.length
      logSteps.value = [...new Set(inlineLogs.map((l) => l.step).filter(Boolean))]
    }
    updatedAt.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
  } catch (e) {
    error.value = errInfo(e)
    // 轮询失败只报头部/步骤读取失败；日志列表保持原样，不被一次轮询清空
  } finally {
    loading.value = false
  }
}

function reload() {
  loadAll()
  // 用户主动刷新：头部/步骤与当前分页的日志一起刷新（轮询不会走到这里）
  loadLogs()
}

function goList() {
  router.push('/executions')
}

function goBus() {
  router.push('/bus')
}

function scrollTo(sectionId) {
  activeAnchor.value = sectionId
  const el = document.getElementById(sectionId)
  if (el && typeof el.scrollIntoView === 'function') {
    el.scrollIntoView({ behavior: 'smooth', block: 'start' })
  }
}

const { degraded, hint, subscribe, unsubscribe } = useRealtime({
  topics: [`execution:${id.value}`],
  onSnapshot(topic, payload) {
    if (!payload) return
    if (payload.summary) summary.value = payload.summary
    if (payload.execution) execObj.value = payload.execution
    if (Array.isArray(payload.steps)) steps.value = payload.steps
    if (Array.isArray(payload.edges)) edges.value = payload.edges
    if (payload.release_json !== undefined) releaseJson.value = payload.release_json
    const followsLogs =
      follow.value && logFilter.page === 1 && !logFilter.step && !logFilter.level
    if (Array.isArray(payload.logs) && followsLogs) {
      logs.value = payload.logs
      logsTotal.value = payload.logs_total ?? payload.logs.length
    }
    updatedAt.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
  },
  onEvent(topic, kind, payload) {
    if (!payload) return
    if (kind === 'summary.updated') {
      summary.value = payload
    } else if (kind === 'step.updated') {
      applyStep(payload)
    } else if (kind === 'chunk.committed') {
      applyChunk(payload)
    } else if (kind === 'log.appended') {
      if (follow.value && logFilter.page === 1 && !logFilter.step && !logFilter.level) {
        logs.value = [
          {
            ts: payload.ts,
            level: payload.level,
            step: payload.step_id,
            msg: payload.text,
            trace_id: payload.trace_id,
          },
          ...logs.value,
        ].slice(0, logFilter.size)
        logsTotal.value += 1
      }
      const name = payload.step_id
      if (name && !logSteps.value.includes(name)) logSteps.value = [...logSteps.value, name]
    } else if (kind === 'execution.finished') {
      summary.value = { ...summary.value, ...payload }
    }
  },
  onPoll: () => loadAll(),
})

function applyStep(step) {
  if (!step || !step.id) return
  const idx = steps.value.findIndex((s) => s.id === step.id)
  if (idx >= 0) steps.value.splice(idx, 1, { ...steps.value[idx], ...step })
  else steps.value = [...steps.value, step].sort((a, b) => String(a.id).localeCompare(String(b.id)))
}

function applyChunk(chunk) {
  if (!chunk) return
  if (chunkStep.value && chunk.step_id && chunk.step_id !== chunkStep.value) return
  if (chunkStatus.value && (chunk.state || chunk.status) !== chunkStatus.value) return
  if (chunkPage.value !== 1) return
  const key = (c) => `${c.chunk_id}|${c.attempt}`
  const rest = chunks.value.filter((c) => key(c) !== key(chunk))
  chunks.value = [chunk, ...rest].slice(0, chunkSize.value)
  chunksTotal.value += 1
}

function reloadChunks() {
  chunkPage.value = 1
  loadChunks()
}

async function loadChunks() {
  if (!chunkStep.value) {
    chunks.value = []
    chunksTotal.value = 0
    return
  }
  chunksLoading.value = true
  try {
    const data = await api.get(
      `/executions/${encodeURIComponent(id.value)}/steps/${encodeURIComponent(chunkStep.value)}/chunks`,
      {
        query: compactQuery({
          page: chunkPage.value,
          size: chunkSize.value,
          status: chunkStatus.value,
        }),
      },
    )
    const page = pageOf(data, 20)
    chunks.value = page.items
    chunksTotal.value = page.total
  } catch (e) {
    chunks.value = []
    chunksTotal.value = 0
    ElMessage.error(errInfo(e).message)
  } finally {
    chunksLoading.value = false
  }
}

function openChunkContent(row) {
  chunkTarget.value = row
  chunkContent.value = null
  chunkContentError.value = null
  chunkDialog.value = true
  loadChunkContent()
}

async function loadChunkContent() {
  const c = chunkTarget.value
  if (!c) return
  chunkContentLoading.value = true
  chunkContentError.value = null
  try {
    chunkContent.value = await api.get(
      `/executions/${encodeURIComponent(id.value)}/steps/${encodeURIComponent(c.step_id)}/chunks/${encodeURIComponent(c.chunk_id)}`,
      {
        query: compactQuery({
          limit: chunkLimit.value,
          edge_id: c.edge_id,
          partition_id: c.partition_id,
          attempt: c.attempt,
          epoch: c.epoch,
        }),
      },
    )
  } catch (e) {
    chunkContent.value = null
    chunkContentError.value = errInfo(e)
  } finally {
    chunkContentLoading.value = false
  }
}

function openStepLogs(step) {
  logFilter.step = step.name || ''
  logFilter.page = 1
  follow.value = false
  loadLogs()
  scrollTo('sec-logs')
}

function resetLogs() {
  logFilter.step = ''
  logFilter.level = ''
  logFilter.page = 1
  loadLogs()
}

function reloadLogs() {
  logFilter.page = 1
  loadLogs()
}

async function loadLogs() {
  logsLoading.value = true
  try {
    const data = await api.get(`/executions/${encodeURIComponent(id.value)}/logs`, {
      query: compactQuery(logFilter),
    })
    const page = pageOf(data, 20)
    logs.value = page.items
    logsTotal.value = page.total
    if (Array.isArray(data.steps)) logSteps.value = data.steps
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    logsLoading.value = false
  }
}

async function stop() {
  try {
    await ElMessageBox.confirm('确认停止该执行？已提交的数据块不会回滚。', '停止执行', {
      type: 'warning',
      confirmButtonText: '停止',
      cancelButtonText: '取消',
    })
  } catch {
    return
  }
  stopping.value = true
  try {
    const res = await api.action(`/executions/${encodeURIComponent(id.value)}/stop`, {})
    ElMessage.success((res && res.message) || '已请求停止')
    loadAll()
  } catch (e) {
    const info = errInfo(e)
    if (info.err === 'execution.not_stoppable') ElMessage.warning(info.message)
    else error.value = info
  } finally {
    stopping.value = false
  }
}

// /executions/:id 之间跳转复用同一组件：订阅主题是按 setup 时的 id 定的，
// 不重绑就会继续收旧执行的推送、并把旧详情留在页面上（F07）
watch(id, (next, prev) => {
  if (prev && prev !== next) unsubscribe([`execution:${prev}`])
  if (next) subscribe([`execution:${next}`])
  summary.value = {}
  execObj.value = {}
  steps.value = []
  edges.value = []
  releaseJson.value = null
  logs.value = []
  logsTotal.value = 0
  logSteps.value = []
  logFilter.page = 1
  chunkStep.value = ''
  chunkPage.value = 1
  chunks.value = []
  chunksTotal.value = 0
  activeAnchor.value = 'sec-timeline'
  updatedAt.value = ''
  loadAll()
})

onMounted(loadAll)
</script>

<style scoped>
.head-id {
  vertical-align: middle;
  margin-left: 6px;
  max-width: 340px;
  font-size: 13px;
  font-weight: 500;
  color: var(--dfc-text-2);
}

.head-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 16px;
  margin-top: 8px;
  font-size: 12px;
  color: var(--dfc-text-2);
}

.meta-item {
  display: inline-flex;
  align-items: baseline;
  gap: 4px;
  min-width: 0;
}

.meta-k {
  color: var(--dfc-text-3);
}

.meta-item b {
  font-weight: 500;
  color: var(--dfc-text);
}

/* 失联 / 失败 / 停止的终态提示：与状态徽标同色系，但用文字弱提示，不喧宾夺主 */
.hint-warn {
  gap: 5px;
  padding: 1px 8px;
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
  border: 1px solid var(--dfc-warn-soft);
  border-radius: 999px;
}

.hint-warn .el-icon {
  font-size: 12px;
  transform: translateY(1px);
}

.state-ok {
  color: var(--dfc-success);
}

.state-warn {
  color: var(--dfc-warn);
}

.unit {
  margin-left: 2px;
  font-size: 13px;
  font-weight: 500;
  color: var(--dfc-text-3);
}

.anchor-nav {
  position: sticky;
  top: 0;
  z-index: 5;
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 16px;
  padding: 8px 0;
  background: var(--dfc-bg);
}

.anchor-chip {
  border: 1px solid var(--dfc-line);
  border-radius: 999px;
  background: var(--dfc-surface);
  padding: 5px 14px;
  font-size: 12px;
  color: var(--dfc-text-2);
  cursor: pointer;
  transition: color 0.15s, border-color 0.15s, background 0.15s;
}

.anchor-chip:hover {
  color: var(--dfc-primary);
  border-color: var(--dfc-primary-line);
}

.anchor-chip.active {
  color: var(--dfc-primary);
  border-color: var(--dfc-primary-line);
  background: var(--dfc-primary-soft);
}

.card-actions {
  display: flex;
  align-items: center;
  gap: 10px;
}

.small {
  font-size: 12px;
}

.ellip {
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.pad12 {
  padding: 12px;
}

.link-btn {
  border: 0;
  background: none;
  padding: 0;
  color: var(--dfc-primary);
  font-size: 12px;
  cursor: pointer;
}

.link-btn:hover {
  text-decoration: underline;
}

.exec-steps :deep(.cell),
.chunk-table :deep(.cell),
.log-table :deep(.cell),
.edge-table :deep(.cell) {
  line-height: 1.45;
}

.exec-steps :deep(.row-failed) td:first-child {
  box-shadow: inset 2px 0 0 var(--dfc-danger);
}

.exec-steps :deep(.row-running) td:first-child {
  box-shadow: inset 2px 0 0 var(--dfc-primary);
}

.log-table :deep(.cell) {
  white-space: nowrap;
}

.chunk-filters,
.log-filters {
  flex-wrap: wrap;
  row-gap: 8px;
}

.json-box {
  margin: 0;
  padding: 12px 14px;
  max-height: 460px;
  overflow: auto;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  font-family: var(--dfc-font-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  font-size: 11.5px;
  line-height: 1.6;
  color: var(--dfc-text-2);
  white-space: pre-wrap;
  word-break: break-all;
}

.dialog-bar {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 12px;
}

.preview-note {
  margin-top: 8px;
  font-size: 12px;
  color: var(--dfc-text-3);
}

.ml8 {
  margin-left: 8px;
}

.col-head {
  display: flex;
  align-items: baseline;
  gap: 6px;
}

.col-type {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  font-weight: 400;
}
</style>
