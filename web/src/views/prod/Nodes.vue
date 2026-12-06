<!--
  节点（P1 生产页）

  契约：docs/design/接口契约.md §9.6（节点，1202-1267 行）、§9.13.1（维护操作，1686 行起）、
        §9.13.2（交互终端，700-702 行端点、1864-1882 行帧协议）；
        客户文案约束见 docs/impl/handler-conventions.md §5。

  · GET    /nodes?include_deleted=true      已删除节点历史仅超级管理员可看，默认不查
  · POST   /nodes                           登记平台侧记录 + 安装目录与 SSH 账号口令（只写不读，响应不带凭据）
  · PUT    /nodes/{id}/credentials          替换凭据 {username,password}（I；只回非秘密回执）
  · GET    /nodes/{id}/bootstrap            按平台给安装元数据（制品清单、摘要、大小、运行时预检）
  · GET    /nodes/{id}/processes            最近一次授权进程快照 {sampled_at,quality,quality_reason,processes}
  · GET    /nodes/{id}/runtime-logs         运行日志分页 {component!,cursor?,limit?,level?}（service_log 模块；
                                            旧 /nodes/{id}/logs 已按契约 :1338 / :2007 下线，不再提供整节点文本下载）
  · PUT    /nodes/{id}/quota                {quota,expected_revision}；上限 = 逻辑核数，未知时 8
  · GET|POST /nodes/{id}/operations         维护操作闭集 install / stop / uninstall / drain / resume（不含升级）
  · POST   /nodes/{id}/terminal-sessions    交互终端建会话（I；只登记会话与配额，不传主机/账号/口令）
  · WS     /api/v1/node-terminal/{session_id} 交互终端帧通道（首帧认证；断线即关会话，不重连）
  · GET    /nodes/{id}/terminal-sessions/{sid} 会话元数据（只读，只回状态与关闭原因）
  · DELETE /nodes/{id}                      I；{expected_control_revision}（200 直接清理 / 202 卸载意图）
  · GET|POST /nodes/{id}/identities         节点令牌（接入指引里签发一次性令牌）

  设计取舍（按契约 §9.6 / §9.13.1，不在前端「择一」）：
  · 登记时一次性给齐安装目录与 SSH 账号口令，这是 PUT 之前唯一的凭据写入点；
    「先只登记平台记录、凭据之后再单独配置」的旧交互已作废。
  · 口令只出现在当次请求体里：列表、详情、回执都不回显、不缓存、不写本地存储。
  · 凭据只能成对替换：`替换凭据` 走 PUT（带 Idempotency-Key），成功只回
    {node_id,credentials_updated_at,revision}，不提供读取、部分更新或清空入口。
  · 「升级」不在契约的维护操作闭集里，因此不提供独立升级入口（升级 = 先停止再部署）。
  · 修订号在客户文案里一律叫「修订」；并发冲突只说「期间有人改过，请复核后重试」。
  · 机器码只在开发态（import.meta.env.DEV）露出，且只做文本插值，无 v-html。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">节点管理</div>
        <p class="page-desc">
          登记节点、调整配额，发起维护操作。
        </p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
        <el-button size="small" type="primary" :disabled="!canWrite" @click="openCreate">新增节点</el-button>
      </div>
    </div>

    <el-alert
      v-if="!canWrite"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="只看不改：新增、维护、配额和卸载都会被拒绝。"
    />

    <ErrorAlert v-if="error" :error="error" class="mb12" retryable @retry="load">
      <template #hint>
        <span class="hint-warn">
          {{ errorHint }}
        </span>
      </template>
    </ErrorAlert>

    <div class="stat-grid cols-4 mb12">
      <div class="stat">
        <div class="stat-label">在线节点</div>
        <div class="stat-value">
          {{ fmtInt(onlineShown) }}<span class="unit">台</span>
        </div>
        <div class="stat-foot">共 {{ fmtInt(totalShown) }} 台已登记 · 失联 {{ fmtInt(lostCount) }}</div>
      </div>
      <div class="stat">
        <div class="stat-label">排空中</div>
        <div class="stat-value">
          {{ fmtInt(drainingCount) }}<span class="unit">台</span>
        </div>
        <div class="stat-foot">这些节点已停止派工，等任务结束后可停机</div>
      </div>
      <div class="stat">
        <div class="stat-label">已预留槽位</div>
        <div class="stat-value">{{ sumReserved }}</div>
        <div class="stat-foot">正在执行或已分配的并发位置</div>
      </div>
      <div class="stat">
        <div class="stat-label">可用槽位</div>
        <div class="stat-value">{{ sumAvailable }}</div>
        <div class="stat-foot">还能再派工的位置；为 0 表示暂时排不进任务</div>
      </div>
    </div>

    <div class="layout-stack">
      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot" />节点清单</div>
          <span class="dim small">共 {{ fmtInt(totalShown) }} 个 · 点击行查看完整采样</span>
        </div>
        <div class="filters">
          <el-input
            v-model="keyword"
            class="text"
            size="small"
            clearable
            placeholder="按名称、地址或编号搜索"
          />
          <el-select v-model="statusFilter" class="sel" size="small" clearable placeholder="全部状态">
            <el-option v-for="s in STATUS_OPTIONS" :key="s.value" :value="s.value" :label="s.label" />
          </el-select>
          <template v-if="canSeeDeleted">
            <el-switch v-model="showDeleted" size="small" @change="load" />
            <span class="dim small">显示已删除</span>
          </template>
          <span class="grow"></span>
          <el-button v-if="hasFilters" size="small" text @click="clearFilters">清除筛选</el-button>
        </div>
        <div class="card-body flush">
          <div class="table-scroll">
            <el-table class="dfc-list-table"
              v-loading="loading"
              :data="filteredRows"
              size="small"
              row-key="id"
              @row-click="openDetail"
              @selection-change="onSelectionChange"
            >
              <el-table-column type="selection" width="40" :selectable="(row) => !isDeleted(row)" />
              <el-table-column label="节点" width="220">
                <template #default="{ row }">
                  <div class="cell-main">
                    {{ row.name || '—' }}
                    <span v-if="isDeleted(row)" class="pill danger ml8">已删除</span>
                    <span v-if="row.scheduling_disabled && !isDeleted(row)" class="pill warn ml8">已停止派工</span>
                  </div>
                  <div class="cell-sub mono">{{ row.id }}</div>
                </template>
              </el-table-column>
              <el-table-column label="地址" min-width="132" class-name="col-secondary">
                <template #default="{ row }">
                  <span class="mono">{{ row.ip || '—' }}</span>
                </template>
              </el-table-column>
              <el-table-column label="连接状态" min-width="112">
                <template #default="{ row }">
                  <div class="status-stack">
                    <span class="pill" :class="statusPill(row.status)">
                      <i class="dot-sm" />{{ statusText(row.status) }}
                    </span>
                    <el-tooltip v-if="heartbeatStale(row)" :content="HEARTBEAT_HINT" placement="top">
                      <span class="pill warn heartbeat-flag">心跳超时</span>
                    </el-tooltip>
                  </div>
                </template>
              </el-table-column>
              <el-table-column label="组件状态" min-width="108">
                <template #default="{ row }">
                  <span
                    v-if="componentState(row).loading"
                    class="dim small nowrap"
                  >读取中…</span>
                  <span v-else class="pill" :class="componentState(row).pill">{{ componentState(row).text }}</span>
                </template>
              </el-table-column>
              <el-table-column label="预留 / 配额" min-width="140" class-name="col-secondary">
                <template #default="{ row }">
                  <div class="num">{{ dash(row.active_reserved_slots) }} / {{ dash(row.quota) }}</div>
                  <div class="cell-sub" :title="`${quotaSourceText(row.quota_source)} · 配额修订 ${dash(row.quota_revision)}`">修订 {{ dash(row.quota_revision) }}</div>
                </template>
              </el-table-column>
              <el-table-column label="可用槽位" min-width="108" class-name="col-secondary">
                <template #default="{ row }">
                  <div class="num" :class="{ 'warn-text': row.available_slots === 0 }">
                    {{ dash(row.available_slots) }}
                  </div>
                  <div class="cell-sub">{{ row.available_slots === 0 ? '已占满' : '可派工' }}</div>
                </template>
              </el-table-column>
              <el-table-column label="平台" min-width="116" class-name="col-secondary">
                <template #default="{ row }">
                  <div>{{ platformText(row) }}</div>
                  <div class="cell-sub">版本 {{ dash(row.version) }}</div>
                </template>
              </el-table-column>
              <el-table-column label="心跳" min-width="130" class-name="col-secondary">
                <template #default="{ row }">
                  <template v-if="isDeleted(row)">
                    <div class="num">{{ dayText(row.deleted_at) }}</div>
                    <div class="cell-sub">{{ clockText(row.deleted_at) }} · 已删除</div>
                  </template>
                  <template v-else>
                    <div class="num">{{ dayText(row.heartbeat_at) }}</div>
                    <div class="cell-sub">{{ clockText(row.heartbeat_at) }} · {{ sinceText(row.heartbeat_at) }}</div>
                  </template>
                </template>
              </el-table-column>
              <el-table-column label="操作" align="left" width="116" fixed="right" class-name="col-ops">
                <template #default="{ row }">
                  <!-- 行操作只留「编辑 / 删除」：详情靠点行打开；维护操作、进程快照、
                       日志、终端、凭据、派工开关都在详情的「操作」标签页里。 -->
                  <div class="row-actions" @click.stop>
                    <el-button link size="small" type="primary" @click="openEdit(row)">编辑</el-button>
                    <el-button
                      link
                      size="small"
                      type="danger"
                      :disabled="isDeleted(row) || !canWrite"
                      @click="openUninstall(row)"
                    >删除</el-button>
                  </div>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box table-empty">
                  <template v-if="hasFilters">
                    <div class="empty-icon">▦</div>
                    <div class="empty-title">没有符合筛选条件的节点</div>
                    <div class="empty-desc">
                      没有匹配的节点，换个条件试试。
                    </div>
                    <div class="empty-actions">
                      <el-button size="small" @click="clearFilters">清除筛选</el-button>
                    </div>
                  </template>
                  <template v-else>
                    <div class="empty-icon">▦</div>
                    <div class="empty-title">还没有登记节点</div>
                    <div class="empty-desc">
                      先登记节点，再在机器上装执行器并上报心跳。
                    </div>
                    <div v-if="canWrite" class="empty-actions">
                      <el-button size="small" type="primary" @click="openCreate">新增节点</el-button>
                    </div>
                  </template>
                </div>
              </template>
            </el-table>
          </div>
          <div v-if="selectedRows.length" class="batch-bar">
            <span class="dim small">已选 {{ selectedRows.length }} 个节点</span>
            <span class="grow"></span>
            <el-button size="small" text @click="clearBatch">清空选择</el-button>
            <el-button
              size="small"
              type="danger"
              :loading="batchBusy === 'delete'"
              @click="batchDelete"
            >批量删除</el-button>
          </div>
        </div>
        <div class="table-foot">
          <span class="dim small">
            采样过期就显示「未知」，不显示旧值；配额来自平台记录。
          </span>
          <span v-if="snapshotNote" class="dim small">{{ snapshotNote }}</span>
        </div>
      </div>
    </div>

    <!-- 节点详情 -->
    <el-drawer v-model="detailOpen" :title="detailRow?.name || '节点详情'" size="min(1080px, 100vw)" class="node-detail-drawer">
      <div v-if="detailRow" class="drawer-body">
        <el-alert
          v-if="isDeleted(detailRow)"
          class="mb12"
          type="info"
          :closable="false"
          show-icon
          title="节点已删除，只能查看历史记录，不能再操作。"
        />
        <div class="detail-head">
          <div class="detail-badges">
            <span class="pill" :class="statusPill(detailRow.status)">{{ statusText(detailRow.status) }}</span>
            <el-tooltip v-if="heartbeatStale(detailRow)" :content="HEARTBEAT_HINT" placement="top">
              <span class="pill warn heartbeat-flag">心跳超时</span>
            </el-tooltip>
            <span class="pill" :class="detailRow.scheduling_disabled ? 'warn' : 'ok'">
              {{ detailRow.scheduling_disabled ? '已停止派工' : '允许派工' }}
            </span>
            <span class="pill" :class="headerComponent.pill">组件 {{ headerComponent.text }}</span>
            <span class="mono small dim">{{ detailRow.id }}</span>
          </div>
          <div class="detail-head-actions">
            <el-button v-if="!isDeleted(detailRow)" size="small" :disabled="!canWrite" @click="openOps(detailRow)">
              维护操作
            </el-button>
          </div>
        </div>
        <div class="detail-heartbeat">
          <span>最后心跳 {{ stampText(detailRow.heartbeat_at) }}</span>
          <span v-if="detailRow.heartbeat_at" class="dim">· {{ sinceText(detailRow.heartbeat_at) }}</span>
          <span class="dim">· 容量 {{ dash(detailRow.active_reserved_slots) }} / {{ dash(detailRow.effective_quota ?? detailRow.quota) }} 槽</span>
          <span class="dim">· 平台 {{ platformText(detailRow) }}</span>
        </div>

        <el-tabs v-model="detailTab" class="detail-tabs" @tab-change="onDetailTab">
          <el-tab-pane label="概览" name="overview">
            <div class="tab-pane">
              <div class="ov-grid">
                <div class="ov-item">
                  <div class="ov-k">连接状态</div>
                  <div class="ov-v">
                    <span class="pill" :class="statusPill(detailRow.status)">{{ statusText(detailRow.status) }}</span>
                    <el-tooltip v-if="heartbeatStale(detailRow)" :content="HEARTBEAT_HINT" placement="top">
                      <span class="pill warn">心跳超时</span>
                    </el-tooltip>
                  </div>
                  <div class="ov-s">心跳 {{ stampText(detailRow.heartbeat_at) }}</div>
                </div>
                <div class="ov-item">
                  <div class="ov-k">组件</div>
                  <div class="ov-v"><span class="pill" :class="headerComponent.pill">{{ headerComponent.text }}</span></div>
                  <div class="ov-s">alive 不等于 ready</div>
                </div>
                <div class="ov-item">
                  <div class="ov-k">派工</div>
                  <div class="ov-v">
                    <span class="pill" :class="detailRow.scheduling_disabled ? 'warn' : 'ok'">
                      {{ detailRow.scheduling_disabled ? '已停止派工' : '允许派工' }}
                    </span>
                  </div>
                  <div class="ov-s">停止派工只影响新派工，运行中的步骤继续</div>
                </div>
                <div class="ov-item">
                  <div class="ov-k">容量</div>
                  <div class="ov-v num">
                    {{ dash(detailRow.active_reserved_slots) }} / {{ dash(detailRow.effective_quota ?? detailRow.quota) }} 槽
                  </div>
                  <div class="ov-s">可用 {{ dash(detailRow.available_slots) }}</div>
                </div>
              </div>

              <div class="section-label mt16">基本信息</div>
              <dl class="detail-fields">
                <div class="df"><dt>名称</dt><dd>{{ detailRow.name || '—' }}</dd></div>
                <div class="df"><dt>地址</dt><dd class="mono">{{ detailRow.ip || '—' }}</dd></div>
                <div class="df"><dt>SSH 端口</dt><dd class="mono">{{ dash(detailRow.ssh_port) }}</dd></div>
                <div class="df"><dt>平台</dt><dd>{{ detailRow.os || '未上报（节点上线后自动填充）' }}</dd></div>
                <div class="df"><dt>架构</dt><dd>{{ detailRow.arch || '未上报（节点上线后自动填充）' }}</dd></div>
                <div class="df"><dt>逻辑核数</dt><dd>
                  {{ coresText(detailRow) }}
                  <span v-if="hasLegacyCores(detailRow)" class="dim small">（旧口径 {{ detailRow.cpu_cores }} 核）</span>
                </dd></div>
                <div class="df df-full"><dt>安装目录</dt><dd class="mono break-all">{{ detailRow.install_dir || '—' }}</dd></div>
                <div class="df df-row-start"><dt>运行中步骤</dt><dd>{{ runningText(detailRow) }}</dd></div>
                <div class="df"><dt>已排步骤</dt><dd>{{ stepsText(detailRow) }}</dd></div>
                <div class="df df-row-start"><dt>节点版本</dt><dd class="mono">{{ dash(detailRow.version) }}</dd></div>
                <div class="df"><dt>控制修订</dt><dd class="mono">{{ dash(detailRow.control_revision) }}</dd></div>
                <div class="df"><dt>凭据更新时间</dt><dd>
                  {{ stampText(detailRow.credentials_updated_at) }}
                  <span v-if="detailRow.credentials_updated_at" class="dim small">（{{ sinceText(detailRow.credentials_updated_at) }}）</span>
                </dd></div>
              </dl>

              <template v-if="isDeleted(detailRow)">
                <div class="section-label mt16">删除记录</div>
                <div class="kv-cells">
                  <div class="kv-cell">
                    <div class="k">删除时间</div>
                    <div class="v">{{ detailRow.deleted_at || '未知' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">删除人</div>
                    <div class="v mono">{{ detailRow.deleted_by || '未知' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">关联维护操作</div>
                    <div class="v mono-sm break-all">{{ detailRow.delete_operation_id || '无' }}</div>
                  </div>
                </div>
              </template>
            </div>
          </el-tab-pane>

          <el-tab-pane label="容量与配额" name="capacity">
            <div class="tab-pane">
              <div class="quota-head">
                <div class="section-label">配额与槽位</div>
                <el-button
                  v-if="canWrite && !isDeleted(detailRow)"
                  size="small"
                  class="quota-edit-btn"
                  @click="startQuotaEdit"
                >修改配额</el-button>
              </div>
              <ErrorAlert v-if="quotaError" :error="quotaError" class="mt8">
                <template #hint><span class="hint-warn">{{ quotaErrorHint }}</span></template>
              </ErrorAlert>
              <div class="kv-cells">
                <div class="kv-cell">
                  <div class="k">配额</div>
                  <!-- 点「修改配额」后原地把数值换成输入框，不另起一行，避免和下面的
                       「生效配额」等只读值割裂。 -->
                  <div v-if="quotaEditing" class="v quota-cell-edit">
                    <el-input-number
                      ref="quotaInput"
                      v-model="quotaDraft"
                      size="small"
                      :min="1"
                      :max="quotaMax"
                      :step="1"
                      controls-position="right"
                    />
                    <el-button size="small" type="primary" :loading="quotaSaving" @click="saveQuotaInline">保存</el-button>
                    <el-button size="small" @click="quotaEditing = false">取消</el-button>
                  </div>
                  <div v-else class="v">{{ dash(detailRow.quota) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">生效配额</div>
                  <div class="v">{{ dash(detailRow.effective_quota ?? detailRow.quota) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">来源</div>
                  <div class="v">{{ quotaSourceText(detailRow.quota_source) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">配额修订</div>
                  <div class="v mono">{{ dash(detailRow.quota_revision) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">预留槽位</div>
                  <div class="v num">{{ dash(detailRow.active_reserved_slots) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">可用槽位</div>
                  <div class="v num">{{ dash(detailRow.available_slots) }}</div>
                </div>
              </div>
              <p v-if="quotaEditing" class="small dim quota-hint">
                可填 1 到 {{ quotaMax }}（{{ quotaMaxReason }}）。
              </p>
              <p class="tab-note">
                配额 = 该节点同时可运行的步骤上限；未显式设置时按逻辑核数取默认值（未知时按 8）。
                可用槽位 = 生效配额 − 预留槽位。
              </p>

              <div class="section-label mt16">资源采样</div>
              <div class="kv-cells">
                <div class="kv-cell">
                  <div class="k">CPU</div>
                  <div class="v">{{ pctText(detailRow.cpu) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">内存</div>
                  <div class="v">{{ memText(detailRow.mem, detailRow.mem_total_mb) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">内存总量</div>
                  <div class="v">{{ gbText(detailRow.mem_total_mb) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">采样时间</div>
                  <div class="v">{{ stampText(detailRow.sampled_at) }}</div>
                </div>
                <div class="kv-cell">
                  <div class="k">采样尝试</div>
                  <div class="v">{{ stampText(detailRow.sample_attempt_at) }}</div>
                </div>
                <div v-if="detailRow.last_error" class="kv-cell">
                  <div class="k">最近错误</div>
                  <div class="v danger-text">{{ detailRow.last_error }}</div>
                </div>
              </div>
              <div v-if="hardwarePending" class="sample-pending">
                节点尚未上报硬件采样（等待节点心跳上报后自动出现）。
              </div>
              <div v-else-if="heartbeatStale(detailRow)" class="sample-pending">
                心跳已超 180 秒，以下值可能过期。
              </div>
            </div>
          </el-tab-pane>

          <el-tab-pane label="预检" name="preflight" lazy>
            <div class="tab-pane">
              <div class="flex items-center gap8 mb8">
                <span class="dim small">
                  来自 GET /nodes/{{ '{id}' }}/bootstrap：平台是否受支持、安装制品清单、运行时要求。预检只读，不改节点。
                </span>
                <span class="grow"></span>
                <el-button size="small" text :loading="bootstrapLoading" @click="loadBootstrap">刷新</el-button>
              </div>
              <div v-if="bootstrapLoading && !bootstrap" class="dim small">正在读取安装元数据…</div>
              <ErrorAlert v-else-if="bootstrapError" :error="bootstrapError" retryable @retry="loadBootstrap" />
              <template v-else-if="bootstrap">
                <div class="preflight-verdict">
                  <span class="pill" :class="platformSupported ? 'ok' : 'danger'">
                    {{ platformSupported ? '平台受支持' : '平台不受支持' }}
                  </span>
                  <span class="tab-note inline">
                    {{ platformSupported
                      ? '可以按下面的制品与运行时要求安装。'
                      : '该平台当前不受理安装；先在节点侧补齐 os/arch 再重试。' }}
                  </span>
                </div>
                <div class="section-label mt16">平台</div>
                <div class="kv-cells">
                  <div class="kv-cell">
                    <div class="k">操作系统</div>
                    <div class="v mono">{{ bootstrap.platform?.os || bootstrap.node?.os || '未上报' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">架构</div>
                    <div class="v mono">{{ bootstrap.platform?.arch || bootstrap.node?.arch || '未上报' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">支持状态</div>
                    <div class="v">{{ bootstrap.platform?.supported ? '受支持' : '不受支持' }}</div>
                  </div>
                </div>
                <div class="section-label mt16">安装制品</div>
                <div class="kv-cells">
                  <div class="kv-cell">
                    <div class="k">制品</div>
                    <div class="v mono-sm break-all">{{ bootstrap.source_bundle?.artifact || '—' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">可用</div>
                    <div class="v">{{ bootstrap.source_bundle?.available ? '可下载' : '未就绪' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">大小</div>
                    <div class="v num">{{ fmtBytes(bootstrap.source_bundle?.size_bytes) }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">sha256</div>
                    <div class="v mono-sm break-all">{{ bootstrap.source_bundle?.sha256 || '未提供' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">包含</div>
                    <div class="v">{{ (bootstrap.source_bundle?.contains || []).join(' · ') || '—' }}</div>
                  </div>
                </div>
                <div class="section-label mt16">运行时要求</div>
                <div class="kv-cells">
                  <div class="kv-cell">
                    <div class="k">Python 最低版本</div>
                    <div class="v mono">{{ bootstrap.runtime?.python_min_version || '—' }}</div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">依赖</div>
                    <div class="v">
                      {{ bootstrap.runtime?.dependencies === 'user_managed'
                        ? '由用户自行管理'
                        : (bootstrap.runtime?.dependencies || '—') }}
                    </div>
                  </div>
                  <div class="kv-cell">
                    <div class="k">预检方式</div>
                    <div class="v">
                      {{ bootstrap.runtime?.preflight === 'read_only'
                        ? '只读检查'
                        : (bootstrap.runtime?.preflight || '—') }}
                    </div>
                  </div>
                </div>
                <p class="tab-note">
                  这里只回答「能不能装、装什么」；安装、停止、卸载都在「操作」页签发起。
                </p>
              </template>
            </div>
          </el-tab-pane>

          <!-- 组件状态（契约 §9.17.2 GET /nodes/{id}/components/status） -->
          <el-tab-pane label="组件" name="components" lazy>
            <div class="tab-pane">
              <div class="flex items-center gap8 mb8">
                <span class="dim small">
                  固定展示 dfc-worker / dfc-report / NATS；alive 不等于 ready，证据质量单独标注。
                </span>
                <span class="grow"></span>
                <el-button size="small" text :loading="nodeCompLoading" @click="loadNodeComponents">刷新</el-button>
              </div>

              <div v-if="nodeCompLoading && !nodeCompItems.length" class="dim small">正在读取组件状态…</div>
              <ErrorAlert
                v-else-if="nodeCompError"
                :error="nodeCompError"
                retryable
                @retry="loadNodeComponents"
              />
              <div v-else-if="!nodeCompItems.length" class="empty-box">
                <div class="empty-title">暂无组件状态</div>
                <div class="empty-desc">节点组件尚未上报可用的状态采样。</div>
              </div>
              <div v-else class="component-cards">
                <div
                  v-for="item in nodeCompItems"
                  :key="item.component + ':' + (item.instance_id || '')"
                  class="component-card"
                >
                  <div class="flex items-center gap8">
                    <span class="component-title">{{ componentLabel(item.component) }}</span>
                    <span class="mono-sm dim">{{ item.component }}</span>
                    <span class="grow"></span>
                    <el-tag size="small" :type="livenessMeta(item.liveness).type" effect="plain">
                      {{ livenessMeta(item.liveness).text }}
                    </el-tag>
                  </div>
                  <div class="component-line">
                    <span>就绪
                      <span class="pill" :class="pillOf(readinessMeta(item.readiness).type)">{{ readinessMeta(item.readiness).text }}</span>
                    </span>
                    <span>质量
                      <span class="pill" :class="pillOf(qualityMeta(item.quality).type)">{{ qualityMeta(item.quality).text }}</span>
                    </span>
                  </div>
                  <div class="component-line">
                    最近心跳 {{ ageText(item.age_sec) }}
                    <span v-if="item.stale" class="pill warn">陈旧</span>
                  </div>
                  <div v-if="item.quality_reason" class="component-reason">
                    {{ qualityReasonText(item.quality_reason) }}
                  </div>
                  <div class="component-line mono-sm">实例 {{ item.instance_id || '未知' }}</div>
                  <div class="component-line mono-sm">
                    观测 {{ fullTime(item.observed_at) }} · 接收 {{ fullTime(item.received_at) }}
                  </div>
                  <div class="component-line mono-sm">
                    最近证据 {{ fullTime(item.last_seen_at) }} · 来源 {{ item.evidence_source || '—' }}
                  </div>
                </div>
              </div>
              <div class="mt8 dim small">snapshot_revision {{ nodeCompRevision ?? '—' }}</div>
            </div>
          </el-tab-pane>

          <el-tab-pane label="操作" name="ops" lazy>
            <div class="tab-pane">
              <div class="section-label">派工</div>
              <div class="op-grid">
                <div class="op-card">
                  <div class="op-title">停止派工 / 恢复派工</div>
                  <div class="op-desc">
                    停止后不再向该节点派新任务，运行中的步骤继续跑完；恢复后重新纳入候选。
                  </div>
                  <div class="op-actions">
                    <el-button
                      size="small"
                      :disabled="!canWrite || isDeleted(detailRow) || detailRow.scheduling_disabled"
                      @click="quickControl(detailRow, 'drain')"
                    >停止派工</el-button>
                    <el-button
                      size="small"
                      :disabled="!canWrite || isDeleted(detailRow) || !detailRow.scheduling_disabled"
                      @click="quickControl(detailRow, 'resume')"
                    >恢复派工</el-button>
                  </div>
                </div>
                <div class="op-card">
                  <div class="op-title">维护操作</div>
                  <div class="op-desc">安装 / 停止 / 卸载，按操作登记、进度与失败原因跟踪（不含升级）。</div>
                  <div class="op-actions">
                    <el-button size="small" :disabled="!canWrite || isDeleted(detailRow)" @click="openOps(detailRow)">
                      打开维护操作
                    </el-button>
                  </div>
                </div>
                <div class="op-card">
                  <div class="op-title">进程快照</div>
                  <div class="op-desc">最近一次授权采样：pid、组件、步骤、执行、CPU/内存与运行时长。</div>
                  <div class="op-actions">
                    <el-button size="small" :disabled="isDeleted(detailRow)" @click="openProcesses(detailRow)">
                      查看快照
                    </el-button>
                  </div>
                </div>
                <div v-if="canSeeServiceLog" class="op-card">
                  <div class="op-title">运行日志</div>
                  <div class="op-desc">dfc-worker / dfc-report 的运行日志；按尾随方式读取，不做全文检索。</div>
                  <div class="op-actions">
                    <el-button size="small" :disabled="isDeleted(detailRow)" @click="openLogs(detailRow)">
                      打开日志
                    </el-button>
                  </div>
                </div>
                <div v-if="canTerminal" class="op-card">
                  <div class="op-title">交互终端</div>
                  <div class="op-desc">建一次性会话，断线即关闭；只登记会话与配额，不传主机/账号/口令。</div>
                  <div class="op-actions">
                    <el-button size="small" :disabled="!canWrite || isDeleted(detailRow)" @click="openTerminal(detailRow)">
                      打开终端
                    </el-button>
                  </div>
                </div>
                <div v-if="canReplaceCredentials" class="op-card">
                  <div class="op-title">替换凭据</div>
                  <div class="op-desc">SSH 账号口令成对替换；只回 {credentials_updated_at, revision}，不回显口令。</div>
                  <div class="op-actions">
                    <el-button size="small" :disabled="!canWrite || isDeleted(detailRow)" @click="openCredentials(detailRow)">
                      替换凭据
                    </el-button>
                  </div>
                </div>
              </div>

              <div class="section-label mt16 ops-head">
                <span>最近作业</span>
                <el-button size="small" text :loading="opsLoading" @click="loadOps">刷新</el-button>
              </div>
              <ErrorAlert v-if="opsError" :error="opsError" retryable @retry="loadOps" />
              <el-table
                v-else
                class="dfc-list-table"
                :data="opsItems"
                size="small"
                row-key="operation_id"
                max-height="260"
                :empty-text="isDeleted(detailRow) ? '节点已删除，无可用作业记录' : '最近没有登记过维护操作'"
              >
                <el-table-column label="操作" min-width="150">
                  <template #default="{ row }">
                    <div class="cell-main">{{ opKindText(row.kind) }}</div>
                    <div class="cell-sub mono-sm break-all">{{ row.operation_id }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="状态" width="120">
                  <template #default="{ row }">
                    <span class="mono-sm">{{ row.status || row.state || '未上报' }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="登记时间" width="170">
                  <template #default="{ row }">
                    <div>{{ fullTime(row.created_at) }}</div>
                    <div class="cell-sub">{{ sinceText(row.created_at) }}</div>
                  </template>
                </el-table-column>
              </el-table>
            </div>
          </el-tab-pane>


          

        </el-tabs>
      </div>
    </el-drawer>

    <!-- 新增节点 -->
    <el-dialog v-model="createOpen" title="新增节点" width="560px" :close-on-click-modal="false">
      <div class="dialog-body">
        <div class="grid-2">
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">名称</span></div>
            <el-input v-model="createForm.name" size="small" maxlength="64" placeholder="例如：运行机-01" @input="clearFieldError('name')" />
            <div v-if="createFieldErrors.name" class="field-error">{{ createFieldErrors.name }}</div>
          </div>
          <div>
            <div class="label-row">
              <div class="field-label"><span class="req">*</span><span class="label-text">地址</span></div>
              <el-button
                class="scan-btn"
                size="small"
                text
                type="primary"
                :loading="scanning"
                :disabled="creating"
                @click="scanLan"
              >扫描本网段</el-button>
            </div>
            <el-select
              v-model="createForm.ip"
              size="small"
              filterable
              allow-create
              default-first-option
              clearable
              fit-input-width
              placeholder="手输地址，或扫描后从下拉选，例如 192.168.1.21"
              style="width: 100%"
              @input="onIpInput"
              @change="onIpChange"
              @blur="onIpBlur"
              @keydown.esc="onIpCancel"
            >
              <el-option v-for="ip in ipOptions" :key="ip" :label="ip" :value="ip" />
            </el-select>
            <div v-if="createFieldErrors.ip" class="field-error">{{ createFieldErrors.ip }}</div>
          </div>
        </div>
        <div class="grid-3 mt12">
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">操作系统</span></div>
            <el-select
              v-model="createForm.os"
              size="small"
              placeholder="选择目标机系统"
              style="width: 100%"
              @change="clearFieldError('os')"
            >
              <el-option label="Windows" value="windows" />
              <el-option label="Linux" value="linux" />
            </el-select>
            <div v-if="createFieldErrors.os" class="field-error">{{ createFieldErrors.os }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">平台架构</span></div>
            <el-select
              v-model="createForm.arch"
              size="small"
              placeholder="选择 CPU 架构"
              style="width: 100%"
              @change="clearFieldError('arch')"
            >
              <el-option label="x86_64" value="amd64" />
              <el-option label="arm64" value="arm64" />
            </el-select>
            <div v-if="createFieldErrors.arch" class="field-error">{{ createFieldErrors.arch }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">安装目录</span></div>
            <el-input
              v-model="createForm.install_dir"
              size="small"
              :placeholder="installDirPlaceholder"
              @input="clearFieldError('install_dir')"
            />
            <div v-if="createFieldErrors.install_dir" class="field-error">{{ createFieldErrors.install_dir }}</div>
          </div>
        </div>
        <div class="grid-3 mt12">
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">SSH 端口</span></div>
            <el-input v-model="createForm.ssh_port" size="small" placeholder="22" @input="clearFieldError('ssh_port')" />
            <div v-if="createFieldErrors.ssh_port" class="field-error">{{ createFieldErrors.ssh_port }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">SSH 账号</span></div>
            <el-input
              v-model="createForm.username"
              size="small"
              autocomplete="off"
              placeholder="登录目标机的账号"
              @input="clearFieldError('username')"
            />
            <div v-if="createFieldErrors.username" class="field-error">{{ createFieldErrors.username }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">SSH 口令</span></div>
            <el-input
              v-model="createForm.password"
              type="password"
              show-password
              size="small"
              autocomplete="new-password"
              placeholder="登录目标机的口令"
              @input="clearFieldError('password')"
            />
            <div v-if="createFieldErrors.password" class="field-error">{{ createFieldErrors.password }}</div>
          </div>
        </div>
        <div class="small dim mt12">
          口令只写不读，只能成对替换；装好执行器上报心跳后在线。
        </div>
        <ErrorAlert v-if="createError" :error="createError" class="mt12">
          <template #hint>
            <span class="hint-warn">{{ createErrorHint }}</span>
          </template>
        </ErrorAlert>
      </div>
      <template #footer>
        <el-button size="small" @click="createOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="creating" @click="submitCreate">登记节点</el-button>
      </template>
    </el-dialog>

    <!-- 维护操作 -->
    <el-dialog v-model="opsOpen" title="维护操作" width="86%" top="6vh" :close-on-click-modal="false">
      <NodeOperations v-if="opsOpen" :node="opsTarget" :can-write="canWrite" />
    </el-dialog>

    <!-- 进程快照 -->
    <el-dialog v-model="procOpen" title="进程快照" width="760px" :close-on-click-modal="false">
      <div class="dialog-body">
        <ErrorAlert v-if="procError" :error="procError" retryable @retry="loadProcesses">
          <template #hint>
            <span class="hint-warn">先确认节点在线；没有权限请找管理员。</span>
          </template>
        </ErrorAlert>
        <template v-else>
          <div class="small dim">
            采样时间：{{ fullTime(procMeta.sampled_at) }}
            <span class="ml8">· 采集状态：{{ procQualityText }}</span>
          </div>
          <div v-if="procMeta.quality_reason" class="hint-warn">
            {{ procReasonText }}
          </div>
          <div v-if="!procAvailable" class="empty-box table-empty mt12">
            <div class="empty-title">最近一次采集不可用</div>
            <div class="empty-desc">
              这次没有可信的进程列表，不显示旧数据。
            </div>
            <div class="empty-actions">
              <el-button size="small" @click="loadProcesses">重新拉取</el-button>
            </div>
          </div>
          <template v-else>
            <el-table v-if="procRows.length" :data="procRows" size="small" class="mt12 dfc-list-table" max-height="420">
              <el-table-column label="进程号" width="90" prop="pid" />
              <el-table-column label="组件" width="120">
                <template #default="{ row }">{{ componentText(row.component) }}</template>
              </el-table-column>
              <el-table-column label="步骤" min-width="130">
                <template #default="{ row }"><span class="mono-sm break-all">{{ row.step || '—' }}</span></template>
              </el-table-column>
              <el-table-column label="执行" min-width="130">
                <template #default="{ row }"><span class="mono-sm break-all">{{ row.execution || '—' }}</span></template>
              </el-table-column>
              <el-table-column label="CPU" width="90" align="right">
                <template #default="{ row }">{{ numOrUnknown(row.cpu, '%') }}</template>
              </el-table-column>
              <el-table-column label="内存" width="100" align="right">
                <template #default="{ row }">{{ numOrUnknown(row.mem, ' MB') }}</template>
              </el-table-column>
              <el-table-column label="运行时长" width="110" align="right">
                <template #default="{ row }">{{ uptimeText(row.uptime_s) }}</template>
              </el-table-column>
              <template #empty>
                <div class="small dim">采集有效，但节点上没有托管进程。</div>
              </template>
            </el-table>
            <div v-else class="empty-box table-empty mt12">
              <div class="empty-title">节点上没有托管进程</div>
              <div class="empty-desc">等有任务派到这台节点，这里就会出现。</div>
            </div>
          </template>
        </template>
      </div>
      <template #footer>
        <el-button size="small" :loading="procLoading" @click="loadProcesses">重新拉取</el-button>
        <el-button size="small" @click="procOpen = false">关闭</el-button>
      </template>
    </el-dialog>

    <!-- 运行日志（§9.17：GET /nodes/{id}/runtime-logs，只核 service_log 模块） -->
    <el-dialog v-model="logOpen" title="运行日志" width="76%" top="6vh" :close-on-click-modal="false">
      <div class="dialog-body">
        <ErrorAlert v-if="logError" :error="logError" retryable @retry="loadLogs()">
          <template #hint>
            <span class="hint-warn">
              运行日志按「系统状态」模块授权；权限不足时请管理员在「权限管理 → 模块权限」开启 service_log。
            </span>
          </template>
        </ErrorAlert>
        <template v-else>
          <div class="between mb8">
            <el-radio-group v-model="logComponent" size="small" :disabled="logLoading" @change="loadLogs()">
              <el-radio-button value="dfc-worker">执行器 dfc-worker</el-radio-button>
              <el-radio-button value="dfc-report">上报进程 dfc-report</el-radio-button>
            </el-radio-group>
            <span>
              <el-button size="small" :disabled="!logText" @click="copyLogs">复制</el-button>
              <el-button size="small" :disabled="!logText" @click="downloadLogs">导出 .log</el-button>
            </span>
          </div>
          <div v-if="logPartial" class="small dim mb8">本次只读到部分日志（扫描预算用完），可稍后重新拉取。</div>
          <pre v-if="logText" class="log-box">{{ logText }}</pre>
          <div v-else class="empty-box table-empty">
            <div class="empty-title">暂时没有运行日志</div>
            <div class="empty-desc">
              日志来自 {{ logSourceText(logComponent) }} 自己写出的运行日志文件，由平台按分页读取
              （不提供整节点文本下载）。组件从未启动、或上报还没接通时，这里就会是空的。
              可先用「维护操作 → 进程快照」确认执行器是否在运行。
            </div>
          </div>
          <div v-if="logHasMore" class="mt12">
            <el-button size="small" :loading="logMoreLoading" @click="loadMoreLogs">加载更早</el-button>
          </div>
        </template>
      </div>
      <template #footer>
        <el-button size="small" :loading="logLoading" @click="loadLogs()">重新拉取</el-button>
        <el-button size="small" @click="logOpen = false">关闭</el-button>
      </template>
    </el-dialog>


    <!-- 编辑基本信息（只改登记事实，凭据仍走「替换凭据」） -->
    <el-dialog v-model="editOpen" title="编辑节点" width="560px" :close-on-click-modal="false">
      <div class="dialog-body" v-loading="editLoading">
        <div class="grid-2">
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">名称</span></div>
            <el-input v-model="editForm.name" size="small" maxlength="64" placeholder="例如：运行机-01" />
            <div v-if="editFieldErrors.name" class="field-error">{{ editFieldErrors.name }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">地址</span></div>
            <el-input v-model="editForm.ip" size="small" placeholder="IP 或主机名" />
            <div v-if="editFieldErrors.ip" class="field-error">{{ editFieldErrors.ip }}</div>
          </div>
        </div>
        <div class="grid-3 mt12">
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">操作系统</span></div>
            <el-select v-model="editForm.os" size="small" style="width: 100%">
              <el-option label="Windows" value="windows" />
              <el-option label="Linux" value="linux" />
            </el-select>
            <div v-if="editFieldErrors.os" class="field-error">{{ editFieldErrors.os }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">平台架构</span></div>
            <el-select v-model="editForm.arch" size="small" style="width: 100%">
              <el-option label="x86_64" value="amd64" />
              <el-option label="arm64" value="arm64" />
            </el-select>
            <div v-if="editFieldErrors.arch" class="field-error">{{ editFieldErrors.arch }}</div>
          </div>
          <div>
            <div class="field-label"><span class="req">*</span><span class="label-text">安装目录</span></div>
            <el-input v-model="editForm.install_dir" size="small" :placeholder="editInstallPlaceholder" />
            <div v-if="editFieldErrors.install_dir" class="field-error">{{ editFieldErrors.install_dir }}</div>
          </div>
        </div>
        <div class="grid-2 mt12">
          <div>
            <div class="field-label"><span class="label-text">SSH 端口</span></div>
            <el-input v-model="editForm.ssh_port" size="small" placeholder="22" />
            <div v-if="editFieldErrors.ssh_port" class="field-error">{{ editFieldErrors.ssh_port }}</div>
          </div>
        </div>
        <ErrorAlert v-if="editError" :error="editError" class="mt12" />
      </div>
      <template #footer>
        <el-button size="small" @click="editOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="editSaving" @click="submitEdit">保存</el-button>
      </template>
    </el-dialog>

    <!-- 替换凭据 -->
    <el-dialog v-model="credOpen" title="替换凭据" width="480px" :close-on-click-modal="false">
      <div class="dialog-body">
        <div class="small dim">
          口令只写不读，只能成对替换。
        </div>
        <div class="field-label mt12">SSH 账号</div>
        <el-input
          v-model="credForm.username"
          size="small"
          autocomplete="off"
          placeholder="登录目标机的账号"
        />
        <div class="field-label mt12">SSH 口令</div>
        <el-input
          v-model="credForm.password"
          type="password"
          show-password
          size="small"
          autocomplete="new-password"
          placeholder="新的登录口令"
        />
        <ErrorAlert v-if="credError" :error="credError" class="mt12">
          <template #hint>
            <span class="hint-warn">{{ credErrorHint }}</span>
          </template>
        </ErrorAlert>
        <template v-if="credReceipt">
          <div class="section-label mt12">替换回执</div>
          <div class="kv-cells">
            <div class="kv-cell">
              <div class="k">节点编号</div>
              <div class="v mono">{{ credReceipt.node_id || credRow?.id }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">凭据更新时间</div>
              <div class="v">{{ fullTime(credReceipt.credentials_updated_at) }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">记录修订</div>
              <div class="v mono">{{ dash(credReceipt.revision) }}</div>
            </div>
          </div>
          <div class="small dim mt8">回执里没有凭据内容，只有时间和修订。</div>
        </template>
      </div>
      <template #footer>
        <el-button size="small" @click="credOpen = false">{{ credReceipt ? '关闭' : '取消' }}</el-button>
        <el-button size="small" type="primary" :loading="credSaving" @click="submitCredentials">
          保存凭据
        </el-button>
      </template>
    </el-dialog>

    <!-- 卸载节点 -->
    <el-dialog v-model="uninstallOpen" title="删除节点" width="560px" :close-on-click-modal="false">
      <div class="dialog-body">
        <div class="small dim">
          删除后由执行器停止并卸载服务、移除安装文件；平台侧保留这台节点的记录与历史，业务数据与已发布产物不受影响。
        </div>
        <div class="field-label mt12">删除范围</div>
        <div class="small">只处理执行器服务与安装目录，不碰目标机上的其它内容。</div>

        <div v-if="uninstallBlocked.length" class="block-box mt12">
          <div class="block-title">现在不能删除，原因如下</div>
          <ul class="block-list">
            <li v-for="(s, i) in uninstallBlocked" :key="i">{{ s }}</li>
          </ul>
        </div>
        <ErrorAlert v-if="uninstallError" :error="uninstallError" class="mt12">
          <template #hint>
            <span class="hint-warn">{{ uninstallErrorHint }}</span>
          </template>
        </ErrorAlert>
      </div>
      <template #footer>
        <el-button size="small" @click="uninstallOpen = false">取消</el-button>
        <el-button size="small" type="danger" :loading="uninstalling" @click="submitUninstall">
          确认删除
        </el-button>
      </template>
    </el-dialog>

    <!-- 交互终端（§9.13.2）：一次会话一个 PTY，断线即关会话，不重连也不回放 -->
    <el-dialog
      v-model="termOpen"
      :title="termTitle"
      width="min(1120px, 94vw)"
      top="6vh"
      destroy-on-close
      :close-on-click-modal="false"
    >
      <div class="dialog-body">
        <NodeTerminal v-if="termRow" :node="termRow" />
      </div>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useRoute } from 'vue-router'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import NodeOperations from '@/components/prod/NodeOperations.vue'
import NodeTerminal from '@/components/prod/NodeTerminal.vue'
import {
  createNode,
  deleteNode,
  getNodeBootstrap,
  getNodeProcesses,
  listNodeOperations,
  loadNodePage,
  putNodeQuota,
  registerNodeOperation,
  replaceNodeCredentials,
  updateNode,
} from '@/api/nodes'
import api, { newIdempotencyKey } from '@/api/client'
import { getNodeRuntimeLogs } from '@/api/serviceLog'
import { getNodeComponentsStatus } from '@/api/components'
import { arrayOf, copyText, errInfo, pageOf } from '@/utils/prod'
import { useSession } from '@/stores/session'
import { RealtimeClient } from '@/realtime/client'
import {
  ageText,
  componentLabel,
  livenessMeta,
  qualityMeta,
  qualityReasonText,
  readinessMeta,
} from '@/utils/components'
import { dash, fullTime, fmtBytes, fmtInt, numOrUnknown, parseTs, sinceText, statusText } from '@/utils/format'

const route = useRoute()
const session = useSession()

const canWrite = computed(() => session.can('node.operate', 'maintenance'))
const isSuper = computed(() => session.user?.role === 'super')
// 运行日志按 service_log 模块布尔（§9.17），不再走「super / auditor 角色白名单」：
// session.canSeeServiceLog 同时看 me 下发的本人模块位与权限矩阵快照。
// 已删除历史只对超级管理员与审计员开放：服务端对 include_deleted 就是这个口径，
// 列表开关跟着权限走，免得低权限账号点了开关只拿到一个 403。
const canSeeDeleted = computed(() => {
  const role = session.user?.role
  return role === 'super' || role === 'auditor'
})

// ---------------------------------------------------------------- 列表
const loading = ref(false)
const selectedRows = ref([])
const batchBusy = ref('')
function onSelectionChange(list) {
  selectedRows.value = Array.isArray(list) ? list : []
}
function clearBatch() {
  selectedRows.value = []
}

async function batchDelete() {
  const targets = selectedRows.value.filter((row) => !isDeleted(row))
  if (!targets.length) {
    ElMessage.warning('选中行里没有可删除的节点。')
    return
  }
  try {
    await ElMessageBox.confirm(
      `将删除选中的 ${targets.length} 个节点（执行器停止服务并移除安装文件，平台侧保留记录）。删除后不可回滚。`,
      '批量删除节点',
      { type: 'warning', confirmButtonText: '确认删除', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  batchBusy.value = 'delete'
  // DELETE /nodes/{id} 只有「从未装成功」才同步清理回 200 state=deleted；
  // 其余只登记一条 kind=uninstall 的维护记录回 202，真正停服务/卸载由执行器完成（F22）
  let cleaned = 0
  let scheduled = 0
  let failed = 0
  for (const row of targets) {
    try {
      const res = await deleteNode(row.id, { expectedRevision: row.control_revision ?? row.revision })
      if (res?.state === 'deleted') cleaned += 1
      else scheduled += 1
    } catch (e) {
      failed += 1
    }
  }
  batchBusy.value = ''
  clearBatch()
  await reloadFresh()
  const parts = []
  // 202 只代表「已受理」：节点行还在，真正停服务/卸载由执行器在后台做，
  // 文案不能写成「已删除」，否则用户以为节点没了、实际还在派工（F22）
  if (scheduled) parts.push(`已受理下线 ${scheduled} 个（后台处理中）`)
  if (cleaned) parts.push(`已直接清理 ${cleaned} 个（从未安装成功）`)
  if (failed) parts.push(`失败 ${failed} 个（原因见单条删除）`)
  const text = `批量删除：${parts.join('，')}。`
  if (failed) {
    ElMessage.warning(scheduled ? `${text}登记的节点要等执行器完成卸载，进度见「维护操作」。` : text)
  } else if (scheduled) {
    ElMessage.success(`${text}真正停服务与卸载由执行器完成，进度见「维护操作」。`)
  } else {
    ElMessage.success(text)
  }
}

const error = ref(null)
const rows = ref([])
const keyword = ref('')
const statusFilter = ref('')
const showDeleted = ref(false)
// 冻结页身份：重取时原样带回，服务端在同一份冻结清单里返回同一页（§9.6 :1278-1279）。
const snapshotId = ref('')
// 走了兜底（整页超帧预算 / 页身份失效）时给一行说明，正常情况下为空。
const snapshotNote = ref('')
// 服务端 `total` / `online_count` 覆盖**整份过滤后清单**（`dfc/services/node/node.py:598-690`），
// 不是本页：概览卡片用它，`rows.length` 只是本页条数。
const listTotal = ref(null)
const listOnline = ref(null)
// 一页取满（§9.6 size 上限 200）：WS 订阅必须带同样的 page/size，否则推来的是另一页。
const PAGE_SIZE = 200
// resync 兜底的互斥闸：同一时刻只允许一次同参 HTTP 取页。
const refreshing = ref(false)

const STATUS_OPTIONS = [
  { value: 'online', label: '在线' },
  { value: 'lost', label: '失联' },
  { value: 'draining', label: '排空中' },
  { value: 'pending', label: '待上线' },
]

const errorHint = computed(() => {
  const code = error.value?.err
  if (code === 'common.forbidden') {
    if (showDeleted.value) return '仅超级管理员和审计员能查看已删除节点。'
    return '当前账号没有查看节点的权限：请联系管理员开通。'
  }
  if (code === 'node.not_found') return '节点记录已经不存在了：刷新列表看最新状态。'
  return '刷新可重试，仍失败就把追踪编号给管理员。'
})

const isDeleted = (row) => !!(row && (row.deleted_at || row.delete_operation_id))

const filteredRows = computed(() => {
  const kw = keyword.value.trim().toLowerCase()
  return rows.value.filter((row) => {
    if (statusFilter.value && row.status !== statusFilter.value) return false
    if (!kw) return true
    return `${row.name || ''}`.toLowerCase().includes(kw)
      || `${row.ip || ''}`.toLowerCase().includes(kw)
      || `${row.id || ''}`.toLowerCase().includes(kw)
  })
})

const hasFilters = computed(() => !!keyword.value.trim() || !!statusFilter.value || showDeleted.value)

function clearFilters() {
  keyword.value = ''
  statusFilter.value = ''
  if (showDeleted.value) {
    showDeleted.value = false
    load()
  }
}

async function load() {
  loading.value = true
  error.value = null
  try {
    // 只有超级管理员与审计员可以查已删除历史（O 权限）；其余角色一律不带这个参数。
    // 契约 §9.6：响应是信封 `{items,total,page,size,online_count,snapshot_id,revision}`，
    // 节点行在 `items` 里。这一屏仍是本地筛选与本地汇总，所以一次取满一页（size 上限 200，
    // 与 §9.6 的 100 台规模目标同量级），不为它引入后台翻页交互。
    //
    // 冻结页兜底（§9.6 :1278-1279、§7.6）：一页 200 台的 JSON 会超过实时通道的单帧预算
    // （64 KiB，见 nodes.js 的 NODES_PAGE_BUDGET_BYTES），这种页进不了帧通道，只能拿同一个
    // `snapshotId` 走 HTTP 取回同一份冻结页 —— 既不丢页，也不换新页（换页会打乱「每会话
    // 2 页 / 60 秒」的冻结窗口）。页身份被淘汰（400 参数不符 / 404 node.snapshot_not_found）
    // 时清掉 id 重取；撤权（403/415）直接清空本地行，不展示旧缓存。
    const result = await loadNodePage({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: PAGE_SIZE,
      snapshotId: snapshotId.value,
    })
    if (applyResult(result)) syncSubscription()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}

// 写操作（新增/删除/配额/下线）之后必须换一页：冻结页身份会让服务端原样返回旧页，
// 已删除的节点仍留在里面。清掉 `snapshotId` 再取，才是一次真正的新读。
async function reloadFresh() {
  snapshotId.value = ''
  await load()
}

// ---------------------------------------------------------------- 实时通道（§7.6 / §9.6）
// 订阅参数必须与上面 HTTP 完全一致（page/size/include_deleted；status 为空时**省略**——
// 服务端对空串 status 判 `common.bad_param`，见 `dfc/services/realtime/protocol.py:402-436`）。
// 不一致时 WS 推来的是另一页，接管进来列表就会缩水。
const NOTE_BUDGET = '本页整页超过实时帧预算（64 KiB），已按同一快照页走 HTTP 取回。'
const NOTE_STALE = '快照页已失效，已重新取第一页。'
const NOTE_PAGE_CHANGED = '页内成员有变化，已重新取第一页。'

let client = null

function subscribeParams() {
  const params = { topic: 'nodes', page: 1, size: PAGE_SIZE }
  if (canSeeDeleted.value && showDeleted.value) params.include_deleted = true
  if (snapshotId.value) params.snapshot_id = snapshotId.value
  return params
}

// 只更新页身份，不发 subscribe 帧：resync 兜底走 HTTP，不许顺手换订阅页。
// 这里显式把已失效的字段写成空串/空值，让 client 把它们从订阅选项里删掉——
// 少给一个键等于「保持原值」，页面身份作废后残留旧 snapshot_id 会让下一次订阅又绑到死页。
function syncSubscription() {
  if (!client) return
  client.setTopicOptions('nodes', {
    page: 1,
    size: PAGE_SIZE,
    include_deleted: canSeeDeleted.value && showDeleted.value ? true : '',
    snapshot_id: snapshotId.value || '',
    status: '',
  })
}

function rebindDetail() {
  if (!detailRow.value) return
  const fresh = rows.value.find((r) => r.id === detailRow.value.id)
  if (fresh) detailRow.value = fresh
}

// 接管一份整页快照。页身份不一致（不是本地这一页）时**不接管**，避免把另一页的行塞进来。
function adoptPage(page) {
  if (!page || typeof page !== 'object') return false
  const incoming = typeof page.snapshot_id === 'string' ? page.snapshot_id : ''
  if (snapshotId.value && incoming && incoming !== snapshotId.value) return false
  if (incoming) snapshotId.value = incoming
  rows.value = Array.isArray(page.items) ? page.items : []
  const total = Number(page.total)
  listTotal.value = Number.isFinite(total) && total >= 0 ? total : rows.value.length
  const online = Number(page.online_count)
  listOnline.value = Number.isFinite(online) && online >= 0 ? online : null
  rebindDetail()
  return true
}

// 一次取页的结果落到页面状态；返回 false 表示权限已失效、页面已清空。
function applyResult(result, note = '') {
  if (!result) return false
  if (result.revoked) {
    resetPage('节点查看权限已失效，列表已清空。')
    return false
  }
  snapshotId.value = result.snapshotId || ''
  if (!adoptPage(result.data || {})) return false
  snapshotNote.value = note
    || (result.refetched ? NOTE_BUDGET : result.clearedSnapshot ? NOTE_STALE : '')
  return true
}

// 权限丢了：本地页必须清空，不许继续展示旧缓存。
function resetPage(message = '') {
  snapshotId.value = ''
  snapshotNote.value = ''
  rows.value = []
  listTotal.value = 0
  listOnline.value = null
  detailRow.value = null
  if (client) client.unsubscribe(['nodes'])
  if (message) ElMessage.warning(message)
}

// resync 兜底：拿服务端给的冻结页身份走一次**同参** HTTP（不自己拼页、不发新订阅）。
async function refreshPage(targetSnapshotId, note) {
  if (refreshing.value) return
  refreshing.value = true
  loading.value = true
  try {
    const result = await loadNodePage({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: PAGE_SIZE,
      snapshotId: targetSnapshotId || '',
    })
    if (applyResult(result, note)) syncSubscription()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
    refreshing.value = false
  }
}

function onSnapshot(topic, payload) {
  if (topic !== 'nodes' || !payload || typeof payload !== 'object') return
  if (adoptPage(payload)) syncSubscription()
}

function onEvent(topic, kind, payload, seq, ev) {
  if (topic !== 'nodes' || !kind) return
  if (kind === 'nodes.snapshot') {
    // 整页快照也可能以 event 帧下发：data 直接在帧上，没有 payload 键
    const page = payload && typeof payload === 'object' ? payload : ev
    if (page && adoptPage(page)) syncSubscription()
    return
  }
  if (kind !== 'node.updated') return
  const row = payload && typeof payload === 'object' ? payload : null
  if (!row || !row.id) return
  const incoming = ev && typeof ev.snapshot_id === 'string' ? ev.snapshot_id : ''
  if (snapshotId.value && incoming && incoming !== snapshotId.value) return
  const next = rows.value.slice()
  const at = next.findIndex((r) => r.id === row.id)
  if (at < 0) return // 不在本页：等下一次整页快照
  next[at] = { ...next[at], ...row }
  rows.value = next
  rebindDetail()
}

function onResync(topic, info) {
  if (topic !== 'nodes') return
  const data = info || {}
  const frozenId = typeof data.snapshot_id === 'string' ? data.snapshot_id : ''
  const reason = String(data.reason || '')
  if (frozenId) return refreshPage(frozenId, NOTE_BUDGET)
  if (/frame too big/i.test(reason)) return refreshPage(snapshotId.value, NOTE_BUDGET)
  return refreshPage('', NOTE_PAGE_CHANGED)
}

function onClose(code) {
  // 老后端把「整页超帧预算 / 队列溢出」表现成直接关连接：页身份随之作废，重连后重新取第一页。
  if (code !== 1009 && code !== 1013) return
  snapshotId.value = ''
  snapshotNote.value = NOTE_BUDGET
  syncSubscription()
}

function onAuthLost() {
  resetPage('登录状态已失效，列表已清空。')
}

function ensureClient() {
  if (client) return client
  client = new RealtimeClient({
    onSnapshot,
    onEvent,
    onResync,
    onClose,
    onAuthLost,
    onPoll: () => load(),
  })
  client.start()
  return client
}

// ---------------------------------------------------------------- 概览
const countBy = (field, value) => rows.value.filter((r) => r[field] === value).length
const onlineCount = computed(() => countBy('status', 'online'))
const lostCount = computed(() => countBy('status', 'lost'))
const drainingCount = computed(() => countBy('status', 'draining'))

function sumField(field) {
  let total = 0
  for (const row of rows.value) {
    const v = row[field]
    if (typeof v === 'number' && Number.isFinite(v)) total += v
  }
  return fmtInt(total)
}
const sumReserved = computed(() => sumField('active_reserved_slots'))
const sumAvailable = computed(() => sumField('available_slots'))
const onlineShown = computed(() => (typeof listOnline.value === 'number' ? listOnline.value : onlineCount.value))
const totalShown = computed(() => (typeof listTotal.value === 'number' ? listTotal.value : rows.value.length))

// ---------------------------------------------------------------- 展示 helper
const statusPill = (s) => ({ online: 'ok', lost: 'danger', draining: 'warn', pending: 'info' }[s] || 'info')

const platformText = (row) => {
  if (!row) return '—'
  const os = row.os || '未知平台'
  const arch = row.arch ? ` · ${row.arch}` : ''
  return `${os}${arch}`
}

function logicalCoresOf(row) {
  if (!row) return null
  if (typeof row.cpu_logical_cores === 'number') return row.cpu_logical_cores
  if (typeof row.cpu_cores === 'number') return row.cpu_cores
  return null
}
function hasLegacyCores(row) {
  return typeof row?.cpu_logical_cores === 'number'
    && typeof row?.cpu_cores === 'number'
    && row.cpu_logical_cores !== row.cpu_cores
}

// 心跳超时阈值：契约 §9.6 定的是 180 秒（后端超时扫描同样的数）
const HEARTBEAT_TIMEOUT_MS = 180 * 1000
const HEARTBEAT_HINT = '超过 180 秒没有心跳，平台会判失联。'

const isBlank = (v) => v === null || v === undefined || v === ''

/** 采样/心跳时间：后端给的是 `YYYY-MM-DD HH:mm:ss`（Asia/Shanghai），缺失显示 — */
function stampText(v) {
  if (isBlank(v)) return '—'
  const s = String(v).replace('T', ' ')
  return s.length >= 19 ? s.slice(0, 19) : s
}

/** 百分比：缺失显示 —，0 就是 0%（绝不把 null 渲染成 0） */
function pctText(v) {
  if (isBlank(v)) return '—'
  const num = Number(v)
  return Number.isFinite(num) ? `${num}%` : '—'
}

/** 内存：契约 §9.6 明确 mem 是**已用 MB**（不是百分比，示例 "mem": 340）；
 *  有 mem_total_mb 时追加占比（保留 1 位），缺失/非法显示 —，绝不把 null 渲染成 0 */
function memText(usedMb, totalMb) {
  if (isBlank(usedMb)) return '—'
  const used = Number(usedMb)
  if (!Number.isFinite(used)) return '—'
  const base = `${fmtInt(used)} MB`
  const total = Number(totalMb)
  if (isBlank(totalMb) || !Number.isFinite(total) || total <= 0) return base
  return `${base}（${((used / total) * 100).toFixed(1)}%）`
}

/** 内存总量：接口给 MB，界面显示 GB 保留 1 位；缺失显示 — */
function gbText(mb) {
  if (isBlank(mb)) return '—'
  const num = Number(mb)
  return Number.isFinite(num) ? `${(num / 1024).toFixed(1)} GB` : '—'
}

function dayText(s) {
  const t = fullTime(s);
  return t === '—' ? '—' : t.slice(0, 10);
}

function clockText(s) {
  const t = fullTime(s);
  return t === '—' ? '—' : t.slice(11);
}

function runningText(row) {
  const n = row?.running;
  return typeof n === 'number' ? `${n} 步` : '—';
}

function stepsText(row) {
  const list = row?.steps;
  if (!Array.isArray(list)) return '—';
  return `${list.length} 步`;
}

function coresText(row) {
  const num = logicalCoresOf(row)
  if (typeof num !== 'number' || !Number.isFinite(num)) return '—'
  return `${num} 核`
}

function heartbeatAgeMs(row) {
  const ts = parseTs(row?.heartbeat_at)
  if (ts === null || ts === undefined) return null
  const age = Date.now() - ts
  return Number.isFinite(age) ? age : null
}

/** 状态还是「在线」但心跳已经超过 180 秒没更新：状态收敛由后端巡检负责，这里只提示 */
function heartbeatStale(row) {
  if (!row || row.status !== 'online') return false
  const age = heartbeatAgeMs(row)
  return age !== null && age > HEARTBEAT_TIMEOUT_MS
}

const QUOTA_SOURCE_TEXT = {
  cpu_default: '按逻辑核数默认',
  manual: '人工设置',
}
const quotaSourceText = (v) => QUOTA_SOURCE_TEXT[v] || (v ? String(v) : '未知')
// el-tag 的 type → 与列表一致的 pill 语义色（同一 badge 组件/尺寸）
const PILL_OF = { success: 'ok', warning: 'warn', danger: 'danger', info: 'info', primary: 'info' }
const pillOf = (t) => PILL_OF[t] || 'info'

const COMPONENT_LABELS = { report: '上报器', worker: '执行器', nats: '消息总线', step: '步骤进程' }
const componentText = (c) => COMPONENT_LABELS[c] || c || '—'

const PROC_REASON_TEXT = {
  missing: '节点还没上报过进程列表。',
  too_many_processes: '进程数超上限，这次采样已丢弃。',
  processes_not_list: '进程列表格式不对，这次采样已丢弃。',
  process_not_object: '某条进程记录格式不对，已丢弃。',
  process_component_invalid: '组件名不认识，这次采样已丢弃。',
  process_pid_invalid: '进程号不合法，这次采样已丢弃。',
  process_pid_duplicate: '进程号有重复，这次采样已丢弃。',
  process_cpu_pct_invalid: 'CPU 数值不合法，这次采样已丢弃。',
  process_mem_mb_invalid: '内存数值不合法，这次采样已丢弃。',
  process_uptime_invalid: '运行时长不合法，这次采样已丢弃。',
  proc_unavailable: '节点暂时拿不到进程信息。',
  uptime_unreadable: '节点读不到进程的运行时长。',
  stale: '采样已超过 180 秒，不再算有效数据。',
  cpu_first_sample: '本次只建基线，CPU 占比下一轮才有。',
  cpu_identity_changed: '进程身份变化，按新进程重新取样。',
  cpu_interval_invalid: '采样间隔为 0/负/超过 180 秒，本轮无效。',
  cpu_counter_regressed: '进程 CPU 计数回退，本轮结果作废。',
  cpu_sample_not_finite: '采样值不是有限数，本轮无效。',
}
const PROC_QUALITY_TEXT = { valid: '有效', ok: '有效', unknown: '不可用' }

function uptimeText(v) {
  if (typeof v !== 'number' || !Number.isFinite(v)) return '未知'
  if (v < 60) return `${Math.round(v)} 秒`
  if (v < 3600) return `${Math.round(v / 60)} 分钟`
  if (v < 86400) return `${(v / 3600).toFixed(1)} 小时`
  return `${(v / 86400).toFixed(1)} 天`
}

// ---------------------------------------------------------------- 详情
const detailOpen = ref(false)
const detailRow = ref(null)
const detailTab = ref('overview')

// 业务口径（契约 §9.17）：运行日志页签跟随 service_log 模块布尔（管理员可对普通角色开启）。

// 三个硬件采样字段全空 = 节点还没上报过采样
const hardwarePending = computed(() => {
  const row = detailRow.value
  if (!row) return false
  return isBlank(row.cpu) && isBlank(row.mem) && isBlank(row.mem_total_mb)
})

// ---------------------------------------------------------------- 详情页签：组件状态
const nodeCompItems = ref([])
const nodeCompRevision = ref(null)
const nodeCompLoading = ref(false)
const nodeCompError = ref(null)
const nodeCompLoaded = ref(false)
let nodeCompSeq = 0

async function loadNodeComponents() {
  if (!detailRow.value?.id) return
  const seq = ++nodeCompSeq
  nodeCompLoading.value = true
  nodeCompError.value = null
  try {
    const payload = await getNodeComponentsStatus(detailRow.value.id)
    if (seq !== nodeCompSeq) return
    nodeCompItems.value = arrayOf(payload?.items)
    nodeCompRevision.value = payload?.snapshot_revision ?? null
    nodeCompLoaded.value = true
  } catch (e) {
    if (seq !== nodeCompSeq) return
    nodeCompItems.value = []
    nodeCompError.value = errInfo(e)
  } finally {
    if (seq === nodeCompSeq) nodeCompLoading.value = false
  }
}

function onDetailTab(name) {
  if (name === 'components' && !nodeCompLoaded.value) loadNodeComponents()
  if (name === 'preflight' && !bootstrapLoaded.value && !bootstrapLoading.value) loadBootstrap()
  if (name === 'ops' && !opsLoaded.value && !opsLoading.value) loadOps()
}

function openDetail(row) {
  detailRow.value = row
  detailOpen.value = true
  detailTab.value = 'overview'
  nodeCompLoaded.value = false
  nodeCompItems.value = []
  nodeCompError.value = null
  nodeCompRevision.value = null
  bootstrap.value = null
  bootstrapError.value = null
  bootstrapLoaded.value = false
  opsItems.value = []
  opsError.value = null
  opsLoaded.value = false
}

// 深链打开：`?node=<id>[&tab=<name>]` 指定的详情，标签可选（告警目标跳转：组件→components、容量→capacity）
function openDeepDetail(row) {
  openDetail(row)
  const deepTab = String(route.query.tab || '')
  if (['overview', 'capacity', 'preflight', 'components', 'ops'].includes(deepTab)) {
    detailTab.value = deepTab
    onDetailTab(deepTab)
  }
}

// 抽屉头部「组件」徽标：优先用页签里刚拉到的明细，其次用列表懒加载缓存，最后写读取中
const headerComponent = computed(() => {
  if (nodeCompLoaded.value) return componentSummary(nodeCompItems.value)
  const c = detailRow.value?.id ? compStates[detailRow.value.id] : null
  if (c && !c.loading) return { text: c.text, pill: c.pill }
  return { text: '读取中…', pill: 'muted' }
})

// ---------------------------------------------------------------- 详情页签：预检（§9.6 bootstrap）
const bootstrap = ref(null)
const bootstrapLoading = ref(false)
const bootstrapError = ref(null)
const bootstrapLoaded = ref(false)
let bootstrapSeq = 0

const platformSupported = computed(() => bootstrap.value?.platform?.supported === true)

async function loadBootstrap() {
  const nodeId = detailRow.value?.id
  if (!nodeId) return
  const seq = ++bootstrapSeq
  bootstrapLoading.value = true
  bootstrapError.value = null
  try {
    const payload = await getNodeBootstrap(nodeId)
    if (seq !== bootstrapSeq) return
    bootstrap.value = payload || null
    bootstrapLoaded.value = true
  } catch (e) {
    if (seq !== bootstrapSeq) return
    bootstrap.value = null
    bootstrapError.value = errInfo(e)
  } finally {
    if (seq === bootstrapSeq) bootstrapLoading.value = false
  }
}

// ---------------------------------------------------------------- 详情页签：最近作业
const opsItems = ref([])
const opsLoading = ref(false)
const opsError = ref(null)
const opsLoaded = ref(false)
let opsSeq = 0

const OP_KIND_TEXT = {
  install: '安装',
  stop: '停止',
  uninstall: '卸载',
  drain: '停止派工',
  resume: '恢复派工',
}

function opKindText(kind) {
  return OP_KIND_TEXT[kind] || kind || '—'
}

async function loadOps() {
  const nodeId = detailRow.value?.id
  if (!nodeId) return
  const seq = ++opsSeq
  opsLoading.value = true
  opsError.value = null
  try {
    const data = await listNodeOperations(nodeId, { page: 1, size: 20 })
    if (seq !== opsSeq) return
    opsItems.value = arrayOf(pageOf(data, 20).items)
    opsLoaded.value = true
  } catch (e) {
    if (seq !== opsSeq) return
    opsItems.value = []
    opsError.value = errInfo(e)
  } finally {
    if (seq === opsSeq) opsLoading.value = false
  }
}

// ---------------------------------------------------------------- 编辑基本信息
const editOpen = ref(false)
const editLoading = ref(false)
const editSaving = ref(false)
const editError = ref(null)
const editRow = ref(null)
const editForm = reactive({
  name: '',
  ip: '',
  os: '',
  arch: '',
  install_dir: '',
  ssh_port: '22',
})
const editFieldErrors = reactive({})

const editInstallPlaceholder = computed(() =>
  editForm.os === 'windows' ? '例如 D:\\\\DFC\\\\node' : '例如 /opt/dfc/node',
)

async function openEdit(row) {
  editError.value = null
  for (const key of Object.keys(editFieldErrors)) delete editFieldErrors[key]
  editRow.value = row
  editLoading.value = true
  editOpen.value = true
  try {
    // 列表投影不含安装目录，编辑前按 id 取一次详情（详情多出 install_dir 等非秘密事实）
    const detail = await api.get(`/nodes/${encodeURIComponent(row.id)}`)
    editForm.name = detail.name || ''
    editForm.ip = detail.ip || ''
    editForm.os = detail.os || ''
    editForm.arch = detail.arch || ''
    editForm.install_dir = detail.install_dir || ''
    editForm.ssh_port = detail.ssh_port ? String(detail.ssh_port) : '22'
  } catch (e) {
    editError.value = errInfo(e)
  } finally {
    editLoading.value = false
  }
}

function validateEdit() {
  for (const key of Object.keys(editFieldErrors)) delete editFieldErrors[key]
  if (!editForm.name.trim()) editFieldErrors.name = '请填写节点名称'
  if (!editForm.ip.trim()) editFieldErrors.ip = '请填写 IP 或主机名'
  if (!editForm.os) editFieldErrors.os = '请选择操作系统'
  if (!editForm.arch) editFieldErrors.arch = '请选择平台架构'
  if (!editForm.install_dir.trim()) editFieldErrors.install_dir = '请填写安装目录'
  const portText = String(editForm.ssh_port ?? '').trim()
  const port = portText === '' ? 22 : Number(portText)
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    editFieldErrors.ssh_port = '请填写 1–65535 的端口'
  }
  return !Object.keys(editFieldErrors).length
}

async function submitEdit() {
  if (!validateEdit()) return
  const portText = String(editForm.ssh_port ?? '').trim()
  const sshPort = portText === '' ? 22 : Number(portText)
  editSaving.value = true
  editError.value = null
  try {
    await updateNode(editRow.value.id, {
      name: editForm.name.trim(),
      ip: editForm.ip.trim(),
      os: editForm.os,
      arch: editForm.arch,
      install_dir: editForm.install_dir.trim(),
      ssh_port: sshPort,
    })
    ElMessage.success('节点基本信息已更新。')
    editOpen.value = false
    await reloadFresh()
  } catch (e) {
    editError.value = errInfo(e)
  } finally {
    editSaving.value = false
  }
}

// ---------------------------------------------------------------- 新增节点
const createOpen = ref(false)
const creating = ref(false)
const createError = ref(null)
const createForm = reactive({
  name: '',
  ip: '',
  os: '',
  arch: '',
  install_dir: '',
  ssh_port: '22',
  username: '',
  password: '',
})

// 地址是「可输入 + 可下拉选」：候选 = 已登记节点的地址 + 本机记下的最近输入。
// 网段扫描只在用户点「扫描本网段」时手动触发一次（`POST /nodes/discover`，仅私网、
// 仅 TCP 22 建连），不做后台/定时扫描；候选 = 本次命中 + 已登记地址 + 本机输入历史。
const IP_HISTORY_KEY = 'dfc.node.ipHistory'
const IP_HISTORY_MAX = 12

function readStoredIps() {
  try {
    const raw = window.localStorage.getItem(IP_HISTORY_KEY)
    const list = raw ? JSON.parse(raw) : []
    return Array.isArray(list) ? list.filter((s) => typeof s === 'string') : []
  } catch (e) {
    return []
  }
}

const storedIps = ref(readStoredIps())

const ipHistory = computed(() => {
  const seen = new Set()
  for (const row of rows.value) {
    const ip = String(row?.ip || '').trim()
    if (ip) seen.add(ip)
  }
  for (const ip of storedIps.value) {
    const text = String(ip || '').trim()
    if (text) seen.add(text)
  }
  return [...seen]
})

// 下拉候选 = 本次扫描命中（置顶，只存在内存里）∪ 已登记节点地址 ∪ 本机手输历史。
// 扫描结果不写 localStorage：网段会变，缓存下来只会让过期地址一直挂在候选里。
const scanning = ref(false)
const scannedIps = ref([])

const ipOptions = computed(() => {
  const seen = new Set()
  const out = []
  for (const ip of [...scannedIps.value, ...ipHistory.value]) {
    const text = String(ip || '').trim()
    if (text && !seen.has(text)) {
      seen.add(text)
      out.push(text)
    }
  }
  return out
})

/**
 * 扫描本机所在网段：`POST /nodes/discover`，请求体 `{cidr: null}` 让后端自己挑网段。
 * 响应 `{code:0,data:{cidr, items:[{ip,port,reachable,latency_ms}], truncated, generated_at}}`。
 * 只把 `reachable === true` 的地址并入下拉候选（置顶、去重），不改动已填的 createForm.ip；
 * 失败只提示，不重试（client 层也不自动重试）。/24 逐个探测可能要十几秒，超时单独放宽到 30s。
 */
async function scanLan() {
  if (scanning.value) return
  scanning.value = true
  try {
    const data = await api.post('/nodes/discover', { cidr: null }, { timeout: 30000 })
    const items = Array.isArray(data?.items) ? data.items : []
    const hits = []
    for (const item of items) {
      if (!item || item.reachable !== true) continue
      const ip = String(item.ip || '').trim()
      if (ip && !hits.includes(ip)) hits.push(ip)
    }
    scannedIps.value = hits
    if (!hits.length) {
      // 零结果要说清口径：探测只认「22 端口能建 TCP 连接」，Windows 主机、路由器
      // 和没装 sshd 的 Linux 都不会出现——否则用户会以为是扫描坏了。
      ElMessage.warning({
        message: `扫描 ${data?.cidr || '本网段'} 共 ${
          data?.scanned ?? '—'
        } 个地址，没有发现开着 22 端口的主机。只探测 22 端口的 TCP 建连，家用路由器/Windows 主机一般不开；可直接手输 IP 登记。`,
        duration: 8000,
      })
    } else {
      ElMessage.success(
        `扫描 ${data?.cidr || '本网段'}：${hits.length} 个可达地址已置顶到下拉候选${data?.truncated ? '（结果已截断）' : ''}`,
      )
    }
  } catch (e) {
    const info = errInfo(e)
    ElMessage.warning(`扫描失败：${info?.message || '请稍后重试'}`)
  } finally {
    scanning.value = false
  }
}

function rememberIp(ip) {
  const text = String(ip || '').trim()
  if (!text) return
  const next = [text, ...storedIps.value.filter((x) => x !== text)].slice(0, IP_HISTORY_MAX)
  storedIps.value = next
  try {
    window.localStorage.setItem(IP_HISTORY_KEY, JSON.stringify(next))
  } catch (e) {
    // 存不下不影响登记，只是下次没候选
  }
}

// 校验错误贴字段展示：空值不提交，逐项提示
const createFieldErrors = reactive({})

function clearFieldError(key) {
  if (createFieldErrors[key]) delete createFieldErrors[key]
}

// el-select 的 allow-create 只在「回车/点选」时把输入写回 v-model；失焦（点别的字段、直接点「登记节点」）
// 会把已经敲好的地址丢掉。这里用输入事件记下原文，失焦时兜底写回 createForm.ip，保证「输入即生效」。
const ipTyped = ref('')
const ipDirty = ref(false)

function onIpInput(event) {
  if (event?.target?.tagName !== 'INPUT') return
  ipDirty.value = true
  ipTyped.value = String(event.target.value ?? '')
}

function onIpChange(value) {
  createForm.ip = String(value ?? '')
  clearFieldError('ip')
  ipDirty.value = false
  ipTyped.value = ''
}

function onIpBlur() {
  if (ipDirty.value) {
    const typed = ipTyped.value.trim()
    if (typed !== String(createForm.ip || '').trim()) createForm.ip = typed
    clearFieldError('ip')
  }
  ipDirty.value = false
  ipTyped.value = ''
}

// Esc 是「放弃这次输入」：清掉草稿，失焦时就不会把被放弃的文字写回去
function onIpCancel() {
  ipDirty.value = false
  ipTyped.value = ''
}

function validateCreate() {
  for (const key of Object.keys(createFieldErrors)) delete createFieldErrors[key]
  if (!createForm.name.trim()) createFieldErrors.name = '请填写节点名称'
  if (!createForm.ip.trim()) createFieldErrors.ip = '请填写节点地址'
  if (!createForm.os) createFieldErrors.os = '请选择操作系统'
  if (!createForm.arch) createFieldErrors.arch = '请选择平台架构'
  if (!createForm.install_dir.trim()) createFieldErrors.install_dir = '请填写安装目录（绝对路径）'
  const portText = String(createForm.ssh_port ?? '').trim()
  const sshPort = portText === '' ? NaN : Number(portText)
  if (!Number.isInteger(sshPort) || sshPort < 1 || sshPort > 65535) {
    createFieldErrors.ssh_port = '请填写 1–65535 的端口'
  }
  if (!createForm.username.trim()) createFieldErrors.username = '请填写 SSH 账号'
  if (!createForm.password) createFieldErrors.password = '请填写 SSH 口令'
  return !Object.keys(createFieldErrors).length
}

// 目录写法跟着「操作系统」变：Windows 是盘符路径，Linux 是 /opt 下级目录。
const installDirPlaceholder = computed(() =>
  createForm.os === 'windows' ? '例如 D:\\DFC\\node' : '例如 /opt/dfc/node',
)

const createErrorHint = computed(() => {
  const code = createError.value?.err
  if (code === 'node.name_required') return '名称不能为空：填一个好认的名字再提交。'
  if (code === 'node.ip_required') return '地址不能为空：填 IP 或主机名。'
  if (code === 'node.exists') return '这个地址已经被别的节点占用。'
  if (code === 'node.install_dir_required') return '安装目录不能为空，要填绝对路径。'
  if (code === 'node.install_dir_invalid') {
    return '要用绝对路径，不能是系统目录。'
  }
  if (code === 'node.ssh_port_invalid') return '留空按 22，或填 1–65535。'
  if (code === 'node.username_required') return 'SSH 账号不能为空。'
  if (code === 'node.password_required') return 'SSH 口令不能为空。'
  // `common.bad_param` 是通用参数错误码，服务端 message 已说明具体字段，这里不再硬编码字段提示
  return '检查名称、地址和安装信息后重试。'
})

function openCreate() {
  createError.value = null
  for (const key of Object.keys(createFieldErrors)) delete createFieldErrors[key]
  createForm.name = ''
  createForm.ip = ''
  createForm.os = ''
  createForm.arch = ''
  scannedIps.value = []
  ipDirty.value = false
  ipTyped.value = ''
  createForm.install_dir = ''
  createForm.ssh_port = '22'
  createForm.username = ''
  createForm.password = ''
  createOpen.value = true
}

async function submitCreate() {
  if (!validateCreate()) return
  const portText = String(createForm.ssh_port ?? '').trim()
  const sshPort = portText === '' ? 22 : Number(portText)
  creating.value = true
  createError.value = null
  try {
    const body = {
      name: createForm.name.trim(),
      ip: createForm.ip.trim(),
      os: createForm.os,
      arch: createForm.arch,
      install_dir: createForm.install_dir.trim(),
      ssh_port: sshPort,
      username: createForm.username.trim(),
      password: createForm.password,
    }
    await createNode(body)
    // 登记成功后把地址记进本机历史，下次新增时下拉里就有它
    rememberIp(body.ip)
    // 口令只在这一处进入请求体：提交后立刻从表单里抹掉，不留在内存里的响应式对象中太久
    createForm.password = ''
    ElMessage.success('已登记为待上线，等节点上报心跳。')
    createOpen.value = false
    await reloadFresh()
  } catch (e) {
    createError.value = errInfo(e)
  } finally {
    creating.value = false
  }
}

// ---------------------------------------------------------------- 维护操作
const opsOpen = ref(false)
const opsTarget = ref(null)
function openOps(row) {
  opsTarget.value = row
  opsOpen.value = true
}

// 快速下线 / 恢复：直接登记 drain / resume
const controlBusy = ref('')
async function quickControl(row, kind) {
  const rev = row?.control_revision
  if (rev === null || rev === undefined) {
    ElMessage.warning('缺少节点信息，先刷新列表。')
    return
  }
  controlBusy.value = row.id
  try {
    const body = {
      operation_id: newIdempotencyKey(),
      kind,
      components: [],
      expected_control_revision: rev,
    }
    if (kind === 'resume') body.drain_operation_id = row.active_drain_operation_id
    await registerNodeOperation(row.id, body, { idempotencyKey: newIdempotencyKey() })
    ElMessage.success(kind === 'drain' ? '已登记下线，任务结束后停机。' : '已登记恢复派工。')
    await reloadFresh()
  } catch (e) {
    const info = errInfo(e)
    if (e?.err === 'node.control_conflict') {
      ElMessage.warning('有人刚改过，请复核后重试。')
      await load()
    } else if (e?.err === 'node.busy') {
      ElMessage.warning('节点还有未完成的工作，原因见「维护操作」。')
    } else {
      ElMessage.error(info.message)
      if (info.unknown) ElMessage.warning('结果未知，先刷新列表确认。')
    }
  } finally {
    controlBusy.value = ''
  }
}

// ---------------------------------------------------------------- 进程
const procOpen = ref(false)
const procLoading = ref(false)
const procError = ref(null)
const procMeta = reactive({ sampled_at: '', quality: '', quality_reason: '' })
const procRows = ref([])
const procTarget = ref(null)

const procQualityText = computed(() => PROC_QUALITY_TEXT[String(procMeta.quality || '').toLowerCase()] || '未知')
const procAvailable = computed(() => ['valid', 'ok'].includes(String(procMeta.quality || '').toLowerCase()))
const procReasonText = computed(() => {
  const r = procMeta.quality_reason
  if (!r) return ''
  return PROC_REASON_TEXT[r] || '平台没有给出可读的采集原因。'
})

async function loadProcesses() {
  if (!procTarget.value) return
  procLoading.value = true
  procError.value = null
  try {
    const data = await getNodeProcesses(procTarget.value.id)
    procMeta.sampled_at = data?.sampled_at || ''
    procMeta.quality = data?.quality || ''
    procMeta.quality_reason = data?.quality_reason || ''
    procRows.value = arrayOf(data?.processes)
  } catch (e) {
    procError.value = errInfo(e)
    procRows.value = []
    procMeta.sampled_at = ''
    procMeta.quality = ''
    procMeta.quality_reason = ''
  } finally {
    procLoading.value = false
  }
}

function openProcesses(row) {
  procTarget.value = row
  procRows.value = []
  procMeta.sampled_at = ''
  procMeta.quality = ''
  procMeta.quality_reason = ''
  procError.value = null
  procOpen.value = true
  loadProcesses()
}

// ---------------------------------------------------------------- 运行日志（§9.17）
const logOpen = ref(false)
const logLoading = ref(false)
const logMoreLoading = ref(false)
const logError = ref(null)
const logItems = ref([])
const logCursor = ref('')
const logHasMore = ref(false)
const logPartial = ref(false)
const logComponent = ref('dfc-worker')
const logTarget = ref(null)

//: 日志来源 id → 展示名；只有 dfc-worker / dfc-report 两个来源（契约 §9.17）
const LOG_SOURCES = { 'dfc-worker': '执行器 dfc-worker', 'dfc-report': '上报进程 dfc-report' }
const logSourceText = (id) => LOG_SOURCES[id] || id

function logLineOf(entry) {
  if (!entry || typeof entry !== 'object') return String(entry)
  const head = [entry.ts, entry.level, entry.logger].filter(Boolean).join(' ')
  const msg = entry.msg === undefined || entry.msg === null ? '' : String(entry.msg)
  return head ? `${head} ${msg}` : msg
}

const logText = computed(() => logItems.value.map(logLineOf).join('\n'))

/** 更早的一页接在前面；按 sequence 去重，避免分页边界重复行。 */
function mergeLogItems(older, current) {
  const seen = new Set(current.map((entry) => entry && entry.sequence))
  return [...older.filter((entry) => !seen.has(entry && entry.sequence)), ...current]
}

async function loadLogs(reset = true) {
  if (!logTarget.value) return
  if (reset) {
    logLoading.value = true
    logCursor.value = ''
    logItems.value = []
    logHasMore.value = false
    logPartial.value = false
  } else {
    logMoreLoading.value = true
  }
  logError.value = null
  try {
    const page = await getNodeRuntimeLogs(logTarget.value.id, {
      component: logComponent.value,
      cursor: reset ? '' : logCursor.value,
      limit: 200,
    })
    const items = page && Array.isArray(page.items) ? page.items : []
    logItems.value = reset ? items : mergeLogItems(items, logItems.value)
    logCursor.value = (page && page.next_cursor) || ''
    logHasMore.value = Boolean(page && page.has_more && logCursor.value)
    logPartial.value = Boolean(page && page.partial)
  } catch (e) {
    logError.value = errInfo(e)
    if (reset) logItems.value = []
  } finally {
    logLoading.value = false
    logMoreLoading.value = false
  }
}

function loadMoreLogs() {
  return loadLogs(false)
}

function openLogs(row) {
  logTarget.value = row
  logItems.value = []
  logCursor.value = ''
  logHasMore.value = false
  logError.value = null
  logOpen.value = true
  loadLogs()
}

async function copyLogs() {
  if (!logText.value) return
  const ok = await copyText(logText.value)
  ElMessage[ok ? 'success' : 'warning'](ok ? '日志已复制。' : '复制失败，请手动选择后复制。')
}

function downloadLogs() {
  if (!logText.value || !logTarget.value) return
  const safe = String(logTarget.value.name || logTarget.value.id || 'node').replace(/[\\/:*?"<>|]/g, '_')
  const blob = new Blob([logText.value], { type: 'text/plain;charset=utf-8' })
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = `${logTarget.value.id || 'node'}-${logComponent.value}-${safe}.log`
  document.body.appendChild(a)
  a.click()
  document.body.removeChild(a)
  URL.revokeObjectURL(url)
}

// ---------------------------------------------------------------- 配额（详情内联编辑）
const quotaSaving = ref(false)
const quotaError = ref(null)
const quotaEditing = ref(false)
const quotaDraft = ref(1)
const quotaInput = ref(null)

const quotaMax = computed(() => {
  const cores = logicalCoresOf(detailRow.value)
  return typeof cores === 'number' && cores >= 1 ? cores : 8
})
const quotaMaxReason = computed(() => {
  const cores = logicalCoresOf(detailRow.value)
  if (typeof cores === 'number' && cores >= 1) return '上限等于这台节点的逻辑核数。'
  return '还没上报逻辑核数，按上限 8 处理。'
})
const quotaErrorHint = computed(() => {
  const code = quotaError.value?.err
  if (code === 'node.quota_conflict') return '期间有人改过配额：请复核当前值后重试。'
  if (code === 'node.quota_range') return '数值超出范围：改到 1 到上限之间再试。'
  if (code === 'node.not_found') return '节点记录已经不在了：刷新列表后再试。'
  return '核对数值后重试，仍失败就找管理员。'
})

function startQuotaEdit() {
  if (!detailRow.value) return
  quotaDraft.value = typeof detailRow.value.quota === 'number' ? detailRow.value.quota : 1
  quotaError.value = null
  quotaEditing.value = true
  nextTick(() => quotaInput.value?.focus?.())
}

async function saveQuotaInline() {
  if (!detailRow.value) return
  const value = Number(quotaDraft.value)
  if (!Number.isInteger(value) || value < 1) {
    ElMessage.warning('配额必须是大于 0 的整数。')
    return
  }
  if (value > quotaMax.value) { ElMessage.warning(`配额不能超过 ${quotaMax.value}。`); return }
  quotaSaving.value = true
  quotaError.value = null
  try {
    const updated = await putNodeQuota(detailRow.value.id, {
      quota: value,
      expectedRevision: detailRow.value.quota_revision,
    })
    ElMessage.success('配额已更新。')
    quotaEditing.value = false
    await reloadFresh()
    const fresh = rows.value.find((r) => r.id === (updated?.id || detailRow.value.id))
    if (fresh) detailRow.value = fresh
  } catch (e) {
    quotaError.value = errInfo(e)
    if (e?.err === 'node.quota_conflict') await load()
  } finally {
    quotaSaving.value = false
  }
}
// ---------------------------------------------------------------- 交互终端
// §9.13.2：一次会话一个 PTY，断线即关会话（不重连、不回放、输出不落盘）。
// 入口只给「超级管理员 + 节点维护权限」，与建会话接口的权限口径一致；Windows 节点禁用。
const canTerminal = computed(() => isSuper.value && canWrite.value)
const isLinux = (row) => String(row?.os || '').toLowerCase() === 'linux'
const termOpen = ref(false)
const termRow = ref(null)
const termTitle = computed(() => {
  const row = termRow.value
  if (!row) return '交互终端'
  const name = row.name ? `${row.name}（${row.id}）` : String(row.id || '')
  return `交互终端 · ${name}`
})
function openTerminal(row) {
  termRow.value = row
  termOpen.value = true
}

// ---------------------------------------------------------------- 替换凭据
const credOpen = ref(false)
const credSaving = ref(false)
const credError = ref(null)
const credRow = ref(null)
const credForm = reactive({ username: '', password: '' })
const credReceipt = ref(null)

const canReplaceCredentials = computed(() => isSuper.value && canWrite.value)

const credErrorHint = computed(() => {
  const code = credError.value?.err
  if (code === 'node.username_required') return '账号不能为空：账号与口令必须成对提交。'
  if (code === 'node.password_required') return '口令不能为空：账号与口令必须成对提交。'
  if (code === 'node.not_found') return '节点记录已经不在了：刷新列表后再试。'
  if (code === 'common.forbidden') return '替换凭据需要超级管理员且具备节点写权限。'
  return '核对账号口令后重试，凭据不回显。'
})

function openCredentials(row) {
  credRow.value = row
  credForm.username = ''
  credForm.password = ''
  credReceipt.value = null
  credError.value = null
  credOpen.value = true
}

async function submitCredentials() {
  if (!credRow.value) return
  if (!credForm.username.trim()) {
    ElMessage.warning('先填 SSH 账号。')
    return
  }
  if (!credForm.password) {
    ElMessage.warning('先填 SSH 口令。')
    return
  }
  credSaving.value = true
  credError.value = null
  try {
    const receipt = await replaceNodeCredentials(
      credRow.value.id,
      { username: credForm.username.trim(), password: credForm.password },
      { idempotencyKey: newIdempotencyKey() },
    )
    // 提交即抹掉表单里的明文，只留服务端的非秘密回执
    credForm.username = ''
    credForm.password = ''
    credReceipt.value = receipt
    ElMessage.success('凭据已替换。')
  } catch (e) {
    credError.value = errInfo(e)
  } finally {
    credSaving.value = false
  }
}

// ---------------------------------------------------------------- 卸载节点
const uninstallOpen = ref(false)
const uninstalling = ref(false)
const uninstallError = ref(null)
const uninstallRow = ref(null)
const uninstallBlocked = ref([])

const BLOCK_REASON_TEXT = {
  active_reservation: '还有预留槽位没释放，等任务结束。',
  unfinished_step: '节点上还有没结束的步骤：等步骤跑完再试。',
  outstanding_lease: '还有租约没归还，等它到期。',
  unknown_outcome: '上次结果未知，先确认节点状态。',
  material_protection: '还有产物在用机器上的文件，先处理。',
  running_tasks: '还有任务在跑，等结束或先下线。',
  auto_start_not_persisted_disabled: '自启动没持久化，先确认启动方式。',
}

const uninstallErrorHint = computed(() => {
  const code = uninstallError.value?.err
  if (code === 'node.control_conflict') return '有人刚改过这台节点，刷新后再试。'
  if (code === 'node.operation_conflict') return '还有维护操作没结束，等它结束。'
  return '按上面的原因处理后再试。'
})

function blockedReasonsOf(e) {
  const d = e?.data
  if (Array.isArray(d)) return d
  if (Array.isArray(d?.blocked_reasons)) return d.blocked_reasons
  if (Array.isArray(d?.blocked)) return d.blocked
  if (Array.isArray(e?.blocked_reasons)) return e.blocked_reasons
  return []
}

function blockedSentences(list) {
  const seen = new Set()
  const out = []
  for (const raw of list || []) {
    const code = typeof raw === 'string' ? raw : raw?.reason || raw?.code || ''
    if (!code || seen.has(code)) continue
    seen.add(code)
    out.push(BLOCK_REASON_TEXT[code] || '平台没写这条例外的说明，截图给管理员。')
  }
  return out
}

function openUninstall(row) {
  uninstallRow.value = row
  uninstallError.value = null
  uninstallBlocked.value = []
  uninstallOpen.value = true
}

async function submitUninstall() {
  if (!uninstallRow.value) return
  const rev = uninstallRow.value.control_revision
  if (rev === null || rev === undefined) {
    ElMessage.warning('缺少节点信息，先刷新列表再删除。')
    return
  }
  uninstalling.value = true
  uninstallError.value = null
  uninstallBlocked.value = []
  try {
    const res = await deleteNode(
      uninstallRow.value.id,
      { expectedRevision: rev },
      { idempotencyKey: newIdempotencyKey() },
    )
    ElMessage.success(
      res?.state === 'deleted'
        ? '这台节点从没装成功过，登记记录已直接清理。'
        : '卸载已登记，进度见「维护操作」。',
    )
    uninstallOpen.value = false
    detailOpen.value = false
    await reloadFresh()
  } catch (e) {
    uninstallError.value = errInfo(e)
    const blocked = blockedSentences(blockedReasonsOf(e))
    if (blocked.length) uninstallBlocked.value = blocked
    if (e?.err === 'node.busy') {
      ElMessage.warning('节点还有未完成的工作，没登记。')
      await load()
    } else if (e?.err === 'node.control_conflict' || e?.err === 'node.operation_conflict') {
      ElMessage.warning('期间有人改过这台节点，请复核后重试。')
      await load()
    }
  } finally {
    uninstalling.value = false
  }
}

// ---------------------------------------------------------------- 组件状态聚合（§9.17.2）
// 列表只给「正常/异常/未知」一个结论：可见行懒加载、30 秒缓存、失败按未知，
// 绝不阻塞表格渲染；细项仍看详情抽屉的「组件状态」页签。
const compStates = reactive({})

function componentSummary(items) {
  const list = Array.isArray(items) ? items : []
  if (!list.length) return { text: '未知', pill: 'info' }
  let ok = 0
  let bad = 0
  for (const it of list) {
    const live = String(it?.liveness || '').toLowerCase()
    const ready = String(it?.readiness || '').toLowerCase()
    if (live === 'exited' || ready === 'not_ready') bad += 1
    else if (live === 'alive' && ready === 'ready') ok += 1
  }
  if (bad) return { text: '异常', pill: 'danger' }
  if (ok && ok === list.length) return { text: '正常', pill: 'ok' }
  return { text: '未知', pill: 'info' }
}

function componentState(row) {
  const c = row?.id ? compStates[row.id] : null
  if (!c) return { loading: true, text: '', pill: 'info' }
  if (c.loading) return { loading: true, text: '', pill: 'info' }
  return { loading: false, text: c.text, pill: c.pill }
}

function queueComponentStates(list) {
  const now = Date.now()
  for (const row of list || []) {
    if (!row?.id || isDeleted(row)) continue
    const c = compStates[row.id]
    if (c && (c.loading || (c.ts && now - c.ts < 30000))) continue
    compStates[row.id] = { loading: true, ts: now, text: '', pill: 'info' }
    getNodeComponentsStatus(row.id)
      .then((payload) => {
        const summary = componentSummary(payload?.items)
        compStates[row.id] = { loading: false, ts: Date.now(), text: summary.text, pill: summary.pill }
      })
      .catch(() => {
        compStates[row.id] = { loading: false, ts: Date.now(), text: '未知', pill: 'info' }
      })
  }
}

watch(rows, (list) => queueComponentStates(list))

// ---------------------------------------------------------------- 行操作分发

onMounted(async () => {
  await load()
  ensureClient()
  const deepNodeId = String(route.query.node || '')
  if (deepNodeId) {
    const hit = rows.value.find((r) => r.id === deepNodeId)
    if (hit) openDeepDetail(hit)
    else {
      // 节点可能不在当前页/当前筛选里：按 id 直取详情再开抽屉，避免深链在翻页、
      // 筛选、或目标行不在首页时直接落到「未找到」。GET /nodes/{id} 是普通读取，
      // 墓碑详情只对 super / auditor 开放，故这里不带 include_deleted。
      try {
        const node = await api.get(`/nodes/${encodeURIComponent(deepNodeId)}`)
        if (node?.id) openDeepDetail(node)
        else ElMessage.info('未找到该节点，可能已删除。')
      } catch (e) {
        const info = errInfo(e)
        ElMessage.info(info?.message || '未找到该节点，可能已删除。')
      }
    }
  }
  // 订阅与上面那次 HTTP 用同一 page/size/filter，拿到的才是同一页
  client.subscribe([subscribeParams()])
})

onBeforeUnmount(() => {
  if (client) {
    client.stop()
    client = null
  }
})
</script>

<style scoped>
/* 页面留白、卡片标题栏、筛选行与表格容器一律交给 main.css（:105-110 / :183-214 / :350-364），
   本页只补 node 独有的样式，避免与全站版式分叉。 */
.layout-stack {
  display: block;
}
.detail-fields {
  display: grid;
  /* 三列分组：名称/地址/SSH端口 · 平台/架构/逻辑核数 · 安装目录(整行) ·
     运行中/已排 · 节点版本/控制修订/凭据更新时间 */
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 10px 20px;
  margin: 0 0 12px;
  padding: 14px 16px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  background: var(--dfc-surface-2);
}
.detail-fields .df-full {
  grid-column: 1 / -1;
}
/* 指定从第 1 列起：与上一行的整行格配合，强制本组从新行开始 */
.detail-fields .df-row-start {
  grid-column-start: 1;
}
/* 窄屏回退：抽屉在 1080px 以下挤压时降到两列，手机宽度降到单列 */
@media (max-width: 1100px) {
  .detail-fields {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 760px) {
  .detail-fields {
    grid-template-columns: minmax(0, 1fr);
  }
  .detail-fields .df-row-start {
    grid-column-start: auto;
  }
}
.detail-fields dt {
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-3);
}
.detail-fields dd {
  margin: 2px 0 0;
  font-size: 13px;
  line-height: 20px;
  color: var(--dfc-text);
  word-break: break-all;
}
.ml8 {
  margin-left: 8px;
}
.hint-warn {
  display: block;
  margin-top: 6px;
  font-size: 12px;
  color: var(--dfc-warn);
}
.field-label {
  font-size: 12px;
  color: var(--dfc-text-2);
  margin-bottom: 4px;
  /* 星号恒在字段名左侧且紧贴：显式 flex + order，任何写法都不会被推到右侧空白处 */
  display: flex;
  align-items: baseline;
  justify-content: flex-start;
  gap: 0;
  text-align: left;
}
.req {
  order: 0;
  margin-left: 0;
  margin-right: 2px;
  color: var(--dfc-danger, #dc2626);
}
.field-label .label-text {
  order: 1;
}
.label-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 4px;
}
.label-row .field-label {
  margin-bottom: 0;
}
.scan-btn {
  flex: none;
  height: auto;
  padding: 0;
  font-size: 12px;
}
.field-error {
  margin-top: 3px;
  font-size: 11px;
  line-height: 1.4;
  color: var(--dfc-danger, #dc2626);
}
.w-full {
  width: 100%;
}
.drawer-body {
  padding: 0 4px 16px;
}
.batch-bar {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 8px 16px;
  border-top: 1px solid var(--el-border-color-lighter);
  background: var(--el-fill-color-light);
}

.drawer-body .kv-cells {
  grid-template-columns: repeat(2, minmax(0, 1fr));
}
@media (max-width: 899px) {
  .drawer-body .kv-cells {
    grid-template-columns: 1fr;
  }
}
.dialog-body {
  font-size: 13px;
}
.log-box {
  background: #0b1220;
  color: #cbd5e1;
  padding: 12px;
  border-radius: 8px;
  font-size: 12px;
  line-height: 1.6;
  /* 自适应高度：跟随窗口留出上下缘，同时允许用户手动拖拽 */
  height: clamp(320px, 52vh, 620px);
  min-height: 260px;
  max-height: none;
  resize: vertical;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-all;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}
.token-box {
  margin-top: 8px;
  border: 1px dashed var(--dfc-line);
  background: var(--dfc-surface-2);
  border-radius: 8px;
  padding: 10px;
}
.token-text {
  font-size: 12px;
  word-break: break-all;
}
.block-box {
  border: 1px solid var(--dfc-danger);
  background: var(--dfc-danger-soft);
  border-radius: 8px;
  padding: 10px;
}
.block-title {
  font-size: 12px;
  font-weight: 600;
  color: var(--dfc-danger);
}
.block-list {
  margin: 6px 0 0;
  padding-left: 18px;
  font-size: 12px;
  color: var(--dfc-danger);
  line-height: 1.7;
}
.table-empty {
  padding: 22px 16px;
}
.status-stack {
  flex-direction: column;
  align-items: flex-start;
  flex-wrap: nowrap;
  gap: 2px;
}
.heartbeat-flag {
  font-size: 11px;
  line-height: 16px;
  padding: 1px 6px;
}
.sample-pending {
  margin-top: 8px;
  padding: 6px 10px;
  border-radius: 6px;
  background: var(--dfc-warn-soft);
  color: var(--dfc-warn);
  font-size: 12px;
  line-height: 1.6;
}
:deep(.el-table__body tr) {
  cursor: pointer;
}

/* 详情页签：组件状态 / 运行日志（契约 §9.17） */
.detail-tabs {
  margin-top: 4px;
}
.detail-tabs :deep(.el-tabs__header) {
  margin-bottom: 10px;
}
.tab-pane {
  padding-top: 2px;
}
.component-cards {
  display: grid;
  grid-template-columns: 1fr;
  gap: 10px;
}
/* 宽屏（≥1200）三列：详情抽屉 1080 宽时每张卡仍留有约 340px，字段不挤 */
@media (min-width: 1200px) {
  .component-cards {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
}
.component-card {
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
}
.component-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text);
}
.component-line {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-top: 6px;
  font-size: 12px;
  line-height: 1.6;
  color: var(--dfc-text-2);
}
.component-reason {
  margin-top: 6px;
  padding: 4px 8px;
  border-radius: 4px;
  background: var(--dfc-warn-soft);
  color: var(--dfc-warn);
  font-size: 12px;
  line-height: 1.6;
}
.mono-sm {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 11px;
}
.log-filter {
  flex-wrap: wrap;
}
.log-filter .sel {
  width: 118px;
}
.log-filter .text {
  width: 150px;
}
.log-msg {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-all;
}
.mini-warn {
  margin-top: 8px;
  padding: 6px 10px;
  border-radius: 6px;
  background: var(--dfc-warn-soft);
  color: var(--dfc-warn);
  font-size: 12px;
  line-height: 1.6;
}
.table-foot {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
  margin-top: 8px;
}
.inline-edit {
  margin-left: 6px;
  color: var(--el-color-primary);
  cursor: pointer;
  font-weight: 400;
  line-height: 1;
}
.inline-edit:hover { color: var(--el-color-primary-light-3); }
/* 配额原地编辑：数值格里换成 输入框 + 保存/取消，窄屏自动折行 */
.quota-cell-edit {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  font-weight: 400;
}
.quota-cell-edit :deep(.el-input-number) { width: 116px; }
.quota-hint { margin: 8px 0 0; }
/* 配额区标题行：标题在左、修改入口贴右，不再漂在卡片底部 */
.quota-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
.quota-head .quota-edit-btn { flex: 0 0 auto; }

/* ── 抽屉头部：状态徽标层 ─────────────────────────────── */
.detail-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  margin-bottom: 6px;
}
.detail-badges {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  min-width: 0;
}
.detail-head-actions { flex: 0 0 auto; }
.detail-heartbeat {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 10px;
  font-size: 12px;
  color: var(--dfc-text-2);
}

/* ── 概览：四宫格状态 ─────────────────────────────────── */
.ov-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
  gap: 10px;
}
.ov-item {
  min-width: 0;
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
}
.ov-k { font-size: 11.5px; color: var(--dfc-text-3); }
.ov-v {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  margin-top: 6px;
  font-size: 14px;
  font-weight: 600;
  color: var(--dfc-text);
}
.ov-s { margin-top: 6px; font-size: 11.5px; line-height: 1.6; color: var(--dfc-text-3); }

.tab-note {
  margin: 8px 0 0;
  font-size: 12px;
  line-height: 1.7;
  color: var(--dfc-text-3);
}
.tab-note.inline { margin: 0; }

/* ── 预检 ─────────────────────────────────────────────── */
.preflight-verdict {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  padding: 8px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
}

/* ── 操作页签：入口卡片 ───────────────────────────────── */
.op-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
  gap: 10px;
}
.op-card {
  display: flex;
  flex-direction: column;
  gap: 6px;
  min-width: 0;
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface);
}
.op-title { font-size: 13px; font-weight: 600; color: var(--dfc-text); }
.op-desc { font-size: 11.5px; line-height: 1.65; color: var(--dfc-text-3); flex: 1; }
.op-actions { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.ops-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
</style>
