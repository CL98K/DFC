<!--
  数据源管理

  契约：docs/design/接口契约.md §9.2 `GET/POST /datasources`、`GET/PUT/DELETE /datasources/{id}`、
        `POST /datasources/{id}/test`、`GET /datasources/{id}/tables/{table}/preview`

  归属模型（docs/design/接口契约.md §9.9.2）：业务空间 → 业务分类（单层，空间内自建）→ 数据源；没有文件夹树。
        业务分类用 `GET/POST /workspaces/{wid}/categories`、`PUT/DELETE /workspaces/{wid}/categories/{cid}`（If-Match），
        资产归位用 `POST /assets/move`（target_category_id 必填）；列表按 `workspace_id` + `category_id`（缺省 = 全部分类）过滤。

  要点（逐条对应契约）：
  · 列表 `data` 是**数组**，每项 10 键：id/name/type/type_label/host/port/db_name/user/status/table_count/last_probe/remark；
    §9.9.2 起每项新增 workspace_id / category_id / revision（revision 即 move 的 expected_revision）。
  · 任何形态的凭据都不出现在响应里；页面也绝不回填口令。PUT 省略或空串=保留凭据。
  · test 的失败是 HTTP 200 + `ok:false` + `latency_ms:null`，属业务结果，不得当接口错误弹红。
  · preview 的 `rows` 是**二维数组**，列序与 `columns` 严格对应；`row_count` 是本次返回行数，
    表总行数要看 row_est（统计估算）；`truncated` 不可省，必须能分清「只有 200 行」与「本次只回 200 行」。
  · PREVIEW_LIMIT 上限 200（越界服务端夹取不报错），前端也按此提示，不假装能取全量。
  · message 一律文本插值，禁止 v-html。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">数据源管理</div>
        <p class="page-desc">登记数据库、消息队列与文件源连接</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
        <el-button type="primary" size="small" :disabled="!canMaintain" @click="openCreate">新建数据源</el-button>
      </div>
    </div>

    <el-alert
      v-if="!canMaintain"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="当前账号没有「数据源 / 新建·修改连接」权限，只能查看。"
    />

    <!-- 概览：随筛选里的业务空间/业务分类与清单条件联动，先看总量与异常再看明细 -->
    <div class="stat-grid cols-4">
      <div class="stat">
        <div class="stat-icon"><el-icon><Connection /></el-icon></div>
        <div class="stat-label">当前范围连接</div>
        <div class="stat-value">{{ fmtInt(stats.total) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ scopeLabel }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon" :class="{ ok: stats.connected > 0 }"><el-icon><CircleCheck /></el-icon></div>
        <div class="stat-label">可连接</div>
        <div class="stat-value ok">{{ fmtInt(stats.connected) }}<span class="unit">个</span></div>
        <div class="stat-foot">最近一次探测通过</div>
      </div>
      <div class="stat">
        <div class="stat-icon" :class="{ danger: stats.error > 0 }"><el-icon><Warning /></el-icon></div>
        <div class="stat-label">连接异常</div>
        <div class="stat-value" :class="{ danger: stats.error > 0 }">{{ fmtInt(stats.error) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ stats.error > 0 ? '需要检查地址、账号或凭据' : '没有失败的探测' }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon" :class="{ warn: stats.unknown > 0 }"><el-icon><QuestionFilled /></el-icon></div>
        <div class="stat-label">未探测</div>
        <div class="stat-value" :class="{ warn: stats.unknown > 0 }">{{ fmtInt(stats.unknown) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ stats.lastProbe ? `最近探测 ${stats.lastProbe}` : '还没有探测记录' }}</div>
      </div>
    </div>

    <!-- 业务空间与业务分类都放在清单的筛选行里：分类只能在业务空间里创建，本页只用来筛选 -->
    <div class="layout-stack">
      <ErrorAlert v-if="error" :error="error" retryable class="mb12" @retry="load" />
      <ErrorAlert v-if="wsError" :error="wsError" retryable class="mb12" @retry="reloadWorkspaces" />

      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot"></span>连接清单</div>
          <span class="dim small">
            共 {{ fmtInt(filtered.length) }} 个<span v-if="hasFilters">（全部 {{ fmtInt(list.length) }} 个）</span>
          </span>
        </div>

        <div class="filters">
          <el-select
            v-model="workspacePick"
            class="sel ws-sel"
            placeholder="选择业务空间"
            size="small"
            :title="workspace ? `业务空间：${workspace.name}` : '选择业务空间'"
          >
            <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
          </el-select>
          <el-select
            v-model="categoryPick"
            class="sel fol-sel"
            :loading="categoriesLoading"
            filterable
            clearable
            size="small"
            placeholder="全部业务分类"
            title="业务分类在业务空间里创建，这里只用来筛选"
          >
            <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
              <span>{{ c.name }}</span>
              <span v-if="c.shared" class="dim small">（共享）</span>
            </el-option>
          </el-select>
          <el-input
            v-model="filters.q"
            class="text"
            placeholder="按名称、地址或账号搜索"
            clearable
            size="small"
          />
          <el-select v-model="filters.status" class="sel" placeholder="全部状态" clearable size="small">
            <el-option v-for="o in STATUS_OPTIONS" :key="o.value" :label="o.label" :value="o.value" />
          </el-select>
          <el-select v-model="filters.type" class="sel" placeholder="全部类型" clearable size="small">
            <el-option v-for="t in TYPES" :key="t.value" :label="t.label" :value="t.value" />
          </el-select>
          <el-button v-if="hasFilters" size="small" @click="clearFilters">清除筛选</el-button>
          <span class="grow"></span>
          <span class="dim small nowrap">{{ workspace ? workspace.name : '未选择业务空间' }}</span>
          <span v-if="categoriesError" class="small test-msg">业务分类没能加载，可点「刷新」重试</span>
        </div>

        <div class="card-body flush">
          <div class="table-scroll">
            <el-table
              v-loading="loading"
              :data="filtered"
              size="small"
              row-key="id"
              class="dfc-list-table"
              @row-click="rowOpenDetail"
            >
              <el-table-column label="名称" min-width="220">
                <template #default="{ row }">
                  <a
                    class="link cell-main ellipsis"
                    :title="row.name || row.id"
                    @click="openDetail(row)"
                  >{{ row.name || row.id }}</a>
                  <div class="cell-sub ellipsis">
                    {{ row.type_label || row.type || '—' }} · <span class="mono">{{ categoryText(row) }}</span>
                  </div>
                </template>
              </el-table-column>
              <el-table-column label="地址 / 账号" min-width="190" show-overflow-tooltip>
                <template #default="{ row }">
                  <div class="mono small ellipsis">{{ addressOf(row) }}</div>
                  <div class="cell-sub mono ellipsis">{{ row.user || '—' }}</div>
                </template>
              </el-table-column>
              <el-table-column label="状态" width="128">
                <template #default="{ row }">
                  <span class="pill" :class="statusPillClass(row.status)">
                    <i class="dot-sm"></i>{{ statusText(row.status) }}
                  </span>
                  <!-- 测试结果就近显示在这一次的数据行里，不再展开整行；详情收进悬停浮层 -->
                  <el-tooltip
                    v-if="probeOf(row)"
                    placement="top"
                    :show-after="120"
                  >
                    <template #content>
                      <div class="probe-tip">
                        <div class="probe-tip-line">{{ probeOf(row).message || (probeOf(row).ok ? '连接成功' : '连接失败') }}</div>
                        <div class="probe-tip-line dim">
                          延迟 {{ probeOf(row).ok ? fmtMs(probeOf(row).latency_ms) : '没有测出延迟' }}
                        </div>
                        <div class="probe-tip-line dim">服务端版本 {{ probeOf(row).server_version || '—' }}</div>
                        <div class="probe-tip-line dim">探测时间 {{ fullTime(probeOf(row).checked_at) }}</div>
                      </div>
                    </template>
                    <span class="probe-line" :class="probeOf(row).ok ? 'is-ok' : 'is-bad'">
                      <i class="dot-sm"></i>{{ probeLine(row) }}
                    </span>
                  </el-tooltip>
                </template>
              </el-table-column>
              <el-table-column label="表数" width="76" align="right" class-name="col-secondary" header-class-name="col-secondary">
                <template #default="{ row }">
                  <span class="mono">{{ row.table_count == null ? '—' : fmtInt(row.table_count) }}</span>
                </template>
              </el-table-column>
              <el-table-column label="最近探测" width="170" class-name="col-secondary" header-class-name="col-secondary">
                <template #default="{ row }">
                  <span class="mono small nowrap">{{ row.last_probe || '—' }}</span>
                </template>
              </el-table-column>
              <el-table-column v-if="hasRemark" label="备注" min-width="130" show-overflow-tooltip>
                <template #default="{ row }">{{ row.remark || '—' }}</template>
              </el-table-column>
              <el-table-column label="操作" width="166" align="right" fixed="right">
                <template #default="{ row }">
                  <div class="row-actions">
                    <el-button
                      link
                      size="small"
                      type="primary"
                      :loading="testingId === row.id"
                      @click="testConn(row)"
                    >测试</el-button>
                    <el-button link size="small" :disabled="!canMaintain" @click="openEdit(row)">编辑</el-button>
                    <el-button link size="small" @click="openDetail(row)">详情</el-button>
                    <el-dropdown trigger="click" @command="(cmd) => onRowCommand(cmd, row)">
                      <el-button link size="small">更多</el-button>
                      <template #dropdown>
                        <el-dropdown-menu>
                          <el-dropdown-item command="move" :disabled="!workspaceId || !categoryOptions.length">移动</el-dropdown-item>
                          <el-dropdown-item command="delete" :disabled="!canMaintain" divided class="is-danger">删除</el-dropdown-item>
                        </el-dropdown-menu>
                      </template>
                    </el-dropdown>
                  </div>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box table-empty">
                  <div class="empty-icon">▤</div>
                  <div class="empty-title">{{ hasFilters ? '没有符合筛选条件的数据源' : '当前范围还没有数据源' }}</div>
                  <div class="empty-desc">
                    {{ hasFilters
                      ? '换个条件再看，或清除筛选。'
                      : '先选好业务空间与业务分类，再新建数据源；数据源必须落在某个业务分类里。' }}
                  </div>
                  <div class="empty-actions">
                    <el-button v-if="hasFilters" size="small" @click="clearFilters">清除筛选</el-button>
                    <el-button v-else size="small" type="primary" :disabled="!canMaintain" @click="openCreate">新建数据源</el-button>
                  </div>
                </div>
              </template>
            </el-table>
          </div>
        </div>
      </div>
    </div>
    <!-- /layout-stack -->

    <!-- 详情：概览 + 能力 + 表结构与预览 -->
    <el-drawer
      v-model="detailVisible"
      :title="detail?.name || '数据源详情'"
      size="min(1100px, 92vw)"
      @closed="onDetailClosed"
    >
      <div v-loading="detailLoading" class="drawer-body">
        <ErrorAlert v-if="detailError" :error="detailError" retryable @retry="loadDetail" class="mb12" />
        <template v-if="detail">
          <div class="stat-grid cols-4 detail-stats detail-stats-narrow">
            <div class="stat">
              <div class="stat-label">类型</div>
              <div class="stat-value sm">{{ detail.type_label || detail.type || '—' }}</div>
              <div class="stat-foot mono ellipsis">{{ detail.id }}</div>
            </div>
            <div class="stat">
              <div class="stat-label">状态</div>
              <div class="stat-value sm">{{ statusText(detail.status) }}</div>
              <div class="stat-foot">最近探测 {{ detail.last_probe || '—' }}</div>
            </div>
            <div class="stat">
              <div class="stat-label">地址</div>
              <div class="stat-value sm mono ellipsis">{{ addressOf(detail) }}</div>
              <div class="stat-foot mono ellipsis">{{ detail.user || '未登记账号' }}</div>
            </div>
            <div class="stat">
              <div class="stat-label">表数</div>
              <div class="stat-value sm">{{ detail.table_count == null ? '—' : fmtInt(detail.table_count) }}</div>
              <div class="stat-foot">探测得到的统计估算</div>
            </div>
          </div>

          <div v-if="detail.remark" class="detail-remark">
            <span class="dim">备注</span>{{ detail.remark }}
          </div>

          <div v-if="capabilities.length" class="tag-line mb12">
            <span class="dim small">能力</span>
            <el-tag
              v-for="c in capabilities"
              :key="c.label"
              size="small"
              :type="c.ok ? 'success' : 'info'"
              effect="plain"
            >{{ c.label }}</el-tag>
          </div>

          <div class="section-title">
            表结构<span class="card-sub">（{{ tables.length }} 张，展开看列）</span>
          </div>
          <el-table class="dfc-list-table" :data="tables" size="small" row-key="name">
            <el-table-column type="expand">
              <template #default="{ row }">
                <div class="cols-wrap">
                  <el-table class="dfc-list-table" :data="row.columns || []" size="small" border>
                    <el-table-column prop="name" label="列" min-width="140" />
                    <el-table-column prop="type" label="类型" min-width="130" />
                    <el-table-column label="可空" width="70">
                      <template #default="s">{{ s.row.nullable ? '是' : '否' }}</template>
                    </el-table-column>
                    <el-table-column label="键" width="70">
                      <template #default="s">
                        <el-tag v-if="s.row.key" size="small" effect="plain">{{ KEY_TEXT[s.row.key] || s.row.key }}</el-tag>
                        <span v-else class="dim">—</span>
                      </template>
                    </el-table-column>
                    <el-table-column prop="comment" label="注释" min-width="140" show-overflow-tooltip />
                  </el-table>
                </div>
              </template>
            </el-table-column>
            <el-table-column prop="name" label="表名" min-width="150">
              <template #default="{ row }"><span class="mono">{{ row.name }}</span></template>
            </el-table-column>
            <el-table-column prop="comment" label="注释" min-width="120" show-overflow-tooltip>
              <template #default="{ row }">{{ row.comment || '—' }}</template>
            </el-table-column>
            <el-table-column label="行数（统计估算）" width="130" align="right">
              <template #default="{ row }">{{ row.row_est == null ? '未知' : fmtInt(row.row_est) }}</template>
            </el-table-column>
            <el-table-column prop="primary_key" label="主键" width="110">
              <template #default="{ row }"><span class="mono small">{{ row.primary_key || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="操作" width="84">
              <template #default="{ row }">
                <el-button link size="small" type="primary" @click="openPreview(row)">预览</el-button>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-icon">▤</div>
                <div class="empty-title">没有表结构</div>
                <div class="empty-desc">还没返回表结构，或还没探测成功。</div>
              </div>
            </template>
          </el-table>
        </template>
      </div>
    </el-drawer>

    <!-- 预览：一次最多 200 行，,truncated 要能分清「只有 N 行」与「本次只回 N 行」 -->
    <el-dialog v-model="previewVisible" :title="`数据预览 · ${previewTable}`" width="88%" top="5vh">
      <div class="preview-tools preview-toolbar">
        <div class="preview-note inline">
          <span>总行数 <b>{{ previewTotalText }}</b><span v-if="previewTableMeta && previewTableMeta.row_est != null" class="dim">（参考估计）</span></span>
          <span class="dim"> · 本次取前 {{ previewLimit }} 行</span>
          <span v-if="previewLoading" class="dim"> · 正在查询…</span>
          <template v-else-if="preview">
            <span class="dim"> · 返回 {{ fmtInt(preview.row_count) }} 行</span>
            <el-tag v-if="preview.truncated" size="small" type="warning" effect="plain" class="ml8">已截断</el-tag>
            <span class="dim"> · 加载耗时 {{ fmtMs(preview.ms) }}</span>
          </template>
        </div>
        <span class="spacer"></span>
        <el-button size="small" type="primary" :loading="previewLoading" @click="runPreview">重新取数</el-button>
      </div>
      <ErrorAlert v-if="previewError" :error="previewError" retryable @retry="runPreview" />
      <div v-else-if="!preview && !previewLoading" class="empty-box">
        <div class="empty-title">还没有取到数据</div>
        <div class="empty-desc">点「重新取数」再试一次；如果一直失败，请稍后再试或换一张表。</div>
      </div>
      <template v-if="preview">
        <el-table class="dfc-list-table preview-table"
          v-loading="previewLoading"
          :data="previewPagedRows"
          size="small"
          border
          max-height="520"
          @sort-change="onPreviewSort"
        >
          <el-table-column
            v-for="(c, i) in preview.columns || []"
            :key="c.name || i"
            :label="c.name"
            :prop="String(i)"
            sortable="custom"
            min-width="140"
          >
            <template #header>
              <div class="preview-col-head">
                <span class="cell-label">{{ c.name }}</span>
                <span class="dim mono col-type">{{ c.type }}{{ c.nullable ? ' · 可空' : '' }}</span>
              </div>
            </template>
            <template #default="{ row }">
              <span :class="{ dim: row[i] === null }">{{ cellText(row[i]) }}</span>
            </template>
          </el-table-column>
          <template #empty>
            <div class="empty-box">
              <div class="empty-title">本次取数没有返回行</div>
              <div class="empty-desc">没有返回行，换个条件再取。</div>
            </div>
          </template>
        </el-table>
        <div class="preview-pager">
          <span class="dim">每次取</span>
          <el-select
            v-model="previewLimit"
            size="small"
            class="preview-limit"
            @change="onPreviewLimitChange"
          >
            <el-option v-for="n in PREVIEW_LIMITS" :key="n" :label="`${n} 行`" :value="n" />
          </el-select>
          <el-pagination
            v-if="previewSortedRows.length"
            v-model:current-page="previewPage"
            v-model:page-size="previewPageSize"
            :page-sizes="[20, 50, 100]"
            :total="previewSortedRows.length"
            layout="total, sizes, prev, pager, next"
            background
            small
          />
          <span v-else class="dim small">本次没有返回行</span>
        </div>
      </template>
    </el-dialog>

    <!-- §9.9.2 资产归位：POST /assets/move（目标业务分类必填） -->
    <el-dialog v-model="moveVisible" title="移动到业务分类" width="460px">
      <div class="dim small mb12">
        目标空间：{{ workspace?.name || '（未选择）' }} · 资产：{{ movingRow?.name || '—' }}
        <span class="mono">（当前分类 {{ categoryText(movingRow) }}）</span>
      </div>
      <el-select v-model="moveTarget" placeholder="选择目标业务分类" style="width: 100%">
        <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
          <span>{{ c.name }}</span>
          <span v-if="c.shared" class="dim small">（共享）</span>
        </el-option>
      </el-select>
      <template #footer>
        <el-button size="small" @click="moveVisible = false">取消</el-button>
        <el-button size="small" type="primary" :disabled="!moveTarget" :loading="moveSaving" @click="confirmMove">
          确认移动
        </el-button>
      </template>
    </el-dialog>

    <!-- 新建 / 编辑 -->
    <el-dialog
      v-model="formVisible"
      :title="editing ? '编辑数据源' : '新建数据源'"
      width="720px"
      @closed="resetForm"
    >
      <ErrorAlert v-if="formError" :error="formError" class="mb12" />
      <el-form :model="form" label-position="top" size="small">
        <!-- 位置：先定业务空间与业务分类，再填连接信息 -->
        <div v-if="!editing" class="ds-row">
          <el-form-item label="业务空间" required class="ds-col">
            <el-select
              v-model="form.workspaceId"
              style="width: 100%"
              placeholder="选择数据源所属的业务空间"
              @change="onFormWorkspaceChange"
            >
              <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
            </el-select>
          </el-form-item>
          <el-form-item label="业务分类" required class="ds-col">
            <el-select
              v-model="form.categoryId"
              :loading="formCategoryLoading"
              filterable
              style="width: 100%"
              :disabled="!form.workspaceId"
              placeholder="先选业务空间，再选分类"
            >
              <el-option v-for="c in formCategories" :key="c.id" :label="c.name" :value="c.id">
                <span>{{ c.name }}</span>
                <span v-if="c.shared" class="dim small">（共享）</span>
              </el-option>
            </el-select>
            <div v-if="formCategoryError" class="file-error">{{ formCategoryError }}</div>
          </el-form-item>
        </div>

        <div class="ds-row">
          <el-form-item label="名称" required class="ds-col">
            <el-input v-model="form.name" placeholder="例如 ERP 生产库" />
          </el-form-item>
          <el-form-item label="类型" required class="ds-col">
            <el-select v-model="form.type" :disabled="editing" style="width: 100%" @change="onTypeChange">
              <el-option v-for="t in TYPES" :key="t.value" :label="t.label" :value="t.value" />
            </el-select>
          </el-form-item>
        </div>

        <!-- FILE：受控上传（契约 §9.2.1）——选文件 → 登记 → 传内容 → 校验 → 绑定 input_id -->
        <template v-if="isFile">
          <el-form-item label="文件" required>
            <div class="file-pick">
              <el-button size="small" @click="fileInputRef?.click()">{{ pickedFile ? '重新选择' : '选择文件' }}</el-button>
              <span v-if="pickedFile" class="file-name">
                {{ pickedFile.name }}<span class="dim">（{{ fmtBytes(pickedFile.size) }}）</span>
              </span>
              <input ref="fileInputRef" type="file" class="file-native" :accept="FILE_ACCEPT" @change="onFilePick" />
            </div>
            <div v-if="boundFile" class="dim small mt8">
              当前文件：{{ boundFile.name || '（未知）' }} · {{ fileStateText(boundFile.state) }}<span
                v-if="boundFile.message"
              >，{{ boundFile.message }}</span>
            </div>
            <div v-if="fileStage" class="dim small mt8">{{ FILE_STAGE_TEXT[fileStage] || '正在处理…' }}</div>
            <div v-if="fileError" class="file-error">{{ fileError }}</div>
          </el-form-item>
        </template>

        <template v-else>
          <div v-for="(row, ri) in formRows" :key="ri" class="ds-row">
            <template v-for="f in row" :key="f.key">
              <el-form-item v-if="f.key === '__password__'" :label="passwordLabel" class="ds-col">
                <div class="cred-row">
                  <el-input
                    v-if="!hasConfigUser"
                    v-model="form.username"
                    placeholder="用户名（留空=保留）"
                    class="cred-input"
                  />
                  <el-input
                    v-model="form.password"
                    type="password"
                    show-password
                    :placeholder="hasConfigUser ? '填上面账号的口令' : '口令（留空=保留）'"
                    class="cred-input"
                  />
                </div>
              </el-form-item>
              <el-form-item
                v-else
                :label="f.label"
                :required="f.required"
                class="ds-col"
                :style="{ flex: f.flex || 1 }"
              >
                <el-select v-if="f.options" v-model="form.config[f.key]" style="width: 100%">
                  <el-option v-for="o in f.options" :key="o.value" :label="o.label" :value="o.value" />
                </el-select>
                <el-input v-else v-model="form.config[f.key]" :placeholder="f.placeholder || ''" />
              </el-form-item>
            </template>
          </div>
          <div class="dim small ds-hint">
            本机地址（127.0.0.1 / localhost）默认不允许连接，确实要连本机时需管理员在部署配置里显式放行。
          </div>

          <el-form-item label="高级驱动参数">
            <el-input
              v-model="form.configExtra"
              type="textarea"
              :rows="2"
              placeholder='可选，如 {"ssl":true}'
            />
          </el-form-item>
        </template>

        <el-form-item label="备注">
          <el-input v-model="form.remark" type="textarea" :rows="2" placeholder="可选，写给同事看的说明" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="formVisible = false">取消</el-button>
        <el-button
          size="small"
          type="primary"
          :loading="formSaving"
          :disabled="formBlocked"
          @click="save"
        >{{ editing ? '保存' : '创建' }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api, getToken } from '@/api/client'
import { getPermissions } from '@/api/permissions'
import { arrayOf, compactQuery, errInfo, pageOf } from '@/utils/prod'
import { useWorkspaceScope } from '@/composables/useWorkspaceScope'
import { useSession } from '@/stores/session'
import { fmtInt, fmtMs, fullTime, statusText } from '@/utils/format'

const session = useSession()
// §9.7 权限坐标：数据源 / 新建 / 修改连接，maintenance（full）
const canMaintain = computed(() => session.can('datasource.connection.manage', 'maintenance'))

const KEY_TEXT = { pk: '主键', uk: '唯一', idx: '索引' }

/** 首发白名单（契约 §9.2 表）：PostgreSQL / MySQL / Kafka / MongoDB / Redis / FILE(只读) */
const TYPES = [
  { value: 'postgresql', label: 'PostgreSQL', cls: 'SQL', fields: ['host', 'port', 'db_name', 'user'] },
  { value: 'mysql', label: 'MySQL', cls: 'SQL', fields: ['host', 'port', 'db_name', 'user'] },
  { value: 'kafka', label: 'Kafka', cls: 'MQ', fields: ['bootstrap_servers', 'security_protocol', 'sasl_username'] },
  { value: 'mongodb', label: 'MongoDB', cls: 'NoSQL', fields: ['endpoints', 'database', 'auth_mode', 'username'] },
  { value: 'redis', label: 'Redis', cls: 'NoSQL', fields: ['endpoints', 'auth_mode', 'db', 'username'] },
  { value: 'file', label: '文件（受控上传，只读）', cls: 'FILE', fields: [] },
]

/** 契约 :723：NoSQL 必填「认证模式」；取值与 dfc/services/meta/drivers.py 一致 */
const AUTH_MODES = [
  { value: 'none', label: '无认证' },
  { value: 'password', label: '用户名 + 口令' },
  { value: 'uri', label: '连接串内嵌凭据' },
]

/** Kafka 安全协议：与 dfc/services/meta/drivers.py 的取值一致（后端统一转大写） */
const SECURITY_PROTOCOLS = [
  { value: 'PLAINTEXT', label: 'PLAINTEXT（明文）' },
  { value: 'SSL', label: 'SSL（TLS）' },
  { value: 'SASL_PLAINTEXT', label: 'SASL_PLAINTEXT' },
  { value: 'SASL_SSL', label: 'SASL_SSL' },
]

const FIELD_LABEL = {
  host: { label: '地址', required: true, placeholder: '10.0.0.21' },
  port: { label: '端口', required: true, placeholder: '3306' },
  db_name: { label: '库名', required: true, placeholder: 'erp' },
  user: { label: '账号', required: true },
  username: { label: '账号', required: true },
  sasl_username: { label: '账号', required: true },
  bootstrap_servers: { label: '接入点列表', required: true, placeholder: 'broker1:9092,broker2:9092' },
  security_protocol: { label: '安全协议', required: true, options: SECURITY_PROTOCOLS },
  endpoints: { label: '服务地址', required: true, placeholder: 'host:port' },
  database: { label: '库名 / 命名空间', required: true },
  auth_mode: { label: '认证模式', required: true, options: AUTH_MODES },
  db: { label: '库序号（可选）', required: false, placeholder: '0，留空用默认库' },
}

const loading = ref(false)
const error = ref(null)
const list = ref([])

/**
 * 空间作用域：业务空间与业务分类都在清单筛选行里选择（分类只能在业务空间里创建，本页只用来筛选）
 *  · categoryId：'' = 全部分类（不传 category_id）；'<id>' = 指定业务分类。
 *  · categoryOptions 是扁平分类列表（单层，没有父级），同时用来把 category_id 显示成名称。
 */
const { workspaces, workspaceId, workspace, error: wsError, selectWorkspace, reload: reloadWorkspaces } =
  useWorkspaceScope({ direction: 'datasource' })
const categoryId = ref('')

/** 分类清单：一次取回全量（单层），兼作 category_id → 名称的反查表 */
const categoryOptions = ref([])
const categoriesLoading = ref(false)
const categoriesError = ref(null)

const workspacePick = computed({
  get: () => workspaceId.value,
  set: (value) => {
    if (value && value !== workspaceId.value) selectWorkspace(value)
  },
})

const categoryPick = computed({
  get: () => categoryId.value || undefined,
  set: (value) => {
    categoryId.value = value ? String(value) : ''
  },
})

/** 取这个业务空间的业务分类（单层、全量，不分页） */
async function loadCategories() {
  categoryOptions.value = []
  categoriesError.value = null
  if (!workspaceId.value) return
  categoriesLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(workspaceId.value)}/categories`, {
      query: { page: 1, size: 200 },
    })
    categoryOptions.value = pageOf(data, 200).items.filter((it) => it && it.id)
  } catch (e) {
    categoriesError.value = errInfo(e)
  } finally {
    categoriesLoading.value = false
  }
}

/** 版面重构（m05195）新增：清单筛选、概览统计、行内「更多」菜单 */
const filters = reactive({ q: '', status: '', type: '' })
const STATUS_OPTIONS = [
  { value: 'connected', label: '可连接' },
  { value: 'error', label: '连接异常' },
  { value: 'unknown', label: '未探测' },
]

/** 只在前端过滤本页已取回的清单（列表接口不分页，按空间/分类取全量） */
const filtered = computed(() => {
  const q = filters.q.trim().toLowerCase()
  return list.value.filter((row) => {
    const status = row.status || 'unknown'
    if (filters.status && status !== filters.status) return false
    if (filters.type && row.type !== filters.type) return false
    if (!q) return true
    const haystack = [row.name, row.id, row.user, addressOf(row), categoryText(row)]
    return haystack.filter(Boolean).some((v) => String(v).toLowerCase().includes(q))
  })
})
const hasFilters = computed(() => Boolean(filters.q || filters.status || filters.type))
const hasRemark = computed(() => list.value.some((row) => row && row.remark))

function clearFilters() {
  filters.q = ''
  filters.status = ''
  filters.type = ''
}

/** 概览口径：状态只取 connected / error / unknown（契约 §9.2），其余按未探测统计 */
const stats = computed(() => {
  const rows = filtered.value
  const connected = rows.filter((r) => r.status === 'connected').length
  const error = rows.filter((r) => r.status === 'error').length
  const probes = rows.map((r) => r.last_probe).filter(Boolean).sort()
  return {
    total: rows.length,
    connected,
    error,
    unknown: Math.max(0, rows.length - connected - error),
    lastProbe: probes.length ? probes[probes.length - 1] : '',
  }
})

/** 当前定位：业务空间 · 业务分类（'' = 全部分类） */
const scopeLabel = computed(() => {
  const ws = workspace.value?.name || '未选业务空间'
  if (!categoryId.value) return `${ws} · 全部分类`
  const hit = categoryOptions.value.find((c) => c.id === categoryId.value)
  return `${ws} · ${hit ? hit.name : '指定分类'}`
})

function statusPillClass(status) {
  if (status === 'connected') return 'ok'
  if (status === 'error') return 'danger'
  return 'warn'
}

/** 行内「更多」：把低频动作（移动、删除）收进菜单，操作列不再挤 5 个按钮 */
function onRowCommand(command, row) {
  if (command === 'move') openMove(row)
  else if (command === 'delete') remove(row)
}

const moveVisible = ref(false)
const moveSaving = ref(false)
const movingRow = ref(null)
const moveTarget = ref('')

const testingId = ref('')
/** 测试结果按行 id 缓存：只在这一行的状态列显示一行结论，完整信息放悬停浮层 */
const probeResults = reactive({})

function probeOf(row) {
  return probeResults[row?.id] || null
}

/** 状态列那一行文字：成功带延迟，失败只给结论，细节在浮层里看 */
function probeLine(row) {
  const probe = probeOf(row)
  if (!probe) return ''
  return probe.ok ? `连接成功 · ${fmtMs(probe.latency_ms)}` : '连接失败'
}

const detailVisible = ref(false)
const detailLoading = ref(false)
const detailError = ref(null)
const detail = ref(null)
const tables = computed(() => (Array.isArray(detail.value?.tables) ? detail.value.tables : []))

const CAP_TEXT = {
  can_read: '可读',
  can_write: '可写',
  stable_order: '稳定排序',
  checkpoint_kind: '断点类型',
  block_atomic: '块原子',
  driver_installed: '驱动已安装',
}
const capabilities = computed(() => {
  const c = detail.value?.capabilities
  if (!c || typeof c !== 'object') return []
  return Object.keys(CAP_TEXT)
    .filter((k) => k in c)
    .map((k) => {
      const v = c[k]
      const val = typeof v === 'boolean' ? (v ? '是' : '否') : String(v)
      return { label: `${CAP_TEXT[k]}：${val}`, ok: v === true }
    })
})

const previewVisible = ref(false)
const previewLoading = ref(false)
const previewError = ref(null)
const preview = ref(null)
const previewTable = ref('')
const previewLimit = ref(50)
// 预览固定取前 50 行：总行数只做参考估计（对象目录的 row_est），不为了一个数字扫全表
const DEFAULT_PREVIEW_ROWS = 50
const PREVIEW_LIMITS = [50, 100, 200, 500]
const previewTableMeta = ref(null)
const previewTimedOut = ref(false)
const PREVIEW_TIMEOUT_MS = 60000
let previewSeq = 0
const previewTotalText = computed(() => {
  const est = previewTableMeta.value?.row_est
  return est === null || est === undefined || est === '' ? '未知' : fmtInt(est)
})
/** 预览快照分页：分页器放在表格外层（表格只做 max-height 滚动） */
const previewPage = ref(1)
const previewPageSize = ref(50)
/** rows 是二维数组：转成 { 0:…, 1:… } 索引对象只为 el-table 渲染，列序仍由 columns 决定 */
const previewRows = computed(() =>
  (preview.value?.rows || []).map((r) => {
    const o = {}
    ;(r || []).forEach((v, i) => {
      o[i] = v
    })
    return o
  }),
)

/**
 * 表头点击只对本次预览快照做本地排序（最多 200 行），不重新取数、不改后端 order_by；
 * 空值（null / undefined）无论升降序都排在最后，值相等时保持取数回来的源序。
 */
const previewSort = reactive({ index: -1, order: '' })

function previewSortable(v) {
  return v !== null && v !== undefined
}

function comparePreviewValue(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return a - b
  if (typeof a === 'boolean' && typeof b === 'boolean') return a === b ? 0 : a ? 1 : -1
  return String(a).localeCompare(String(b), 'zh-Hans-CN', { numeric: true })
}

const previewSortedRows = computed(() => {
  const rows = previewRows.value
  const { index, order } = previewSort
  if (index < 0 || !order) return rows
  const dir = order === 'ascending' ? 1 : -1
  return rows
    .map((row, at) => ({ row, at }))
    .sort((x, y) => {
      const a = x.row[index]
      const b = y.row[index]
      const aOk = previewSortable(a)
      const bOk = previewSortable(b)
      if (!aOk && !bOk) return x.at - y.at
      if (!aOk) return 1
      if (!bOk) return -1
      const diff = comparePreviewValue(a, b)
      return diff === 0 ? x.at - y.at : diff * dir
    })
    .map((one) => one.row)
})

const previewPagedRows = computed(() => {
  const start = (previewPage.value - 1) * previewPageSize.value
  return previewSortedRows.value.slice(start, start + previewPageSize.value)
})

/** el-table 的 sort-change：点同一列表头在升/降/取消间循环 */
function onPreviewSort({ prop, order }) {
  previewPage.value = 1
  if (!prop || !order) {
    previewSort.index = -1
    previewSort.order = ''
    return
  }
  previewSort.index = Number(prop)
  previewSort.order = order
}

const formVisible = ref(false)
const formSaving = ref(false)
const formError = ref(null)
const editing = ref(null)
const form = reactive({
  name: '',
  type: 'postgresql',
  // 业务空间与业务分类：新建必选；编辑只读回显（后端 PUT 不接受这两个字段）
  workspaceId: '',
  // 业务分类：新建必选（单层，空间内自建），'' = 还没选
  categoryId: '',
  config: {},
  configExtra: '',
  username: '',
  password: '',
  clearCredentials: false,
  remark: '',
})

/** 表单里的分类候选：按 form.workspaceId 单独取一份，与清单筛选互不影响 */
const formCategories = ref([])
const formCategoryLoading = ref(false)
const formCategoryError = ref('')

async function loadFormCategories() {
  formCategories.value = []
  formCategoryError.value = ''
  if (!form.workspaceId) return
  formCategoryLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(form.workspaceId)}/categories`, {
      query: { page: 1, size: 200 },
    })
    formCategories.value = pageOf(data, 200).items.filter((it) => it && it.id)
  } catch (e) {
    formCategoryError.value = errInfo(e)?.message || '业务分类没能加载，可稍后重试'
  } finally {
    formCategoryLoading.value = false
  }
}

/** 换业务空间：清掉旧空间的分类选择，再取新空间的分类 */
function onFormWorkspaceChange() {
  form.categoryId = ''
  loadFormCategories()
}

const formWorkspaceName = computed(
  () => workspaces.value.find((w) => w.id === form.workspaceId)?.name || '—',
)

const formCategoryName = computed(() => {
  if (!form.categoryId) return '未选择'
  const hit = formCategories.value.find((c) => c.id === form.categoryId)
  return hit ? hit.name : String(form.categoryId)
})

/**
 * 新建时取「业务空间 + 业务分类」：要求用户显式选过，不再依赖当前筛选或服务端默认空间。
 * category_id 必填，没有「空间根」兜底。
 */
function requireFormPlace() {
  if (!form.workspaceId) throw new Error('请先选择业务空间')
  if (!form.categoryId) throw new Error('请先选择业务分类；这个空间还没有分类时，先到「工作空间 → 业务分类」建一个')
  return { workspace_id: form.workspaceId, category_id: form.categoryId }
}

/** 契约 §9.2.1：FILE 的输入只由受控上传产生，前端负责 选文件 → 登记 → 传内容 → 等校验 → 绑定 */
const FILE_ACCEPT = '.csv,.jsonl,.xlsx,.parquet'
const FILE_FORMAT_BY_EXT = { csv: 'csv', jsonl: 'jsonl', ndjson: 'jsonl', xlsx: 'xlsx', parquet: 'parquet' }
const FILE_STAGE_TEXT = {
  hashing: '正在计算文件校验值…',
  registering: '正在登记这次上传…',
  uploading: '正在上传文件内容…',
  validating: '文件已上传，正在校验内容，请稍候…',
  binding: '校验通过，正在把文件绑定到这个数据源…',
}
const FILE_STATE_TEXT = {
  staging: '等待上传内容',
  uploaded: '内容已上传，等待校验',
  validating: '正在校验',
  ready: '校验通过，可使用',
  failed: '校验未通过',
}

const fileInputRef = ref(null)
const pickedFile = ref(null)
const boundFile = ref(null)
const fileStage = ref('')
const fileError = ref('')
/** 新建 FILE 源时先建的容器；上传失败重试要复用它，避免重复建同名数据源 */
const fileTargetId = ref('')

const currentType = computed(() => TYPES.find((t) => t.value === form.type) || TYPES[0])
/** 契约 :743：清除凭据要符合认证模式——口令模式下清空会让连接配置失去必需项，因此禁用 */
const clearBlocked = computed(() => currentType.value.cls === 'NoSQL' && (form.config.auth_mode || 'none') === 'password')
const isFile = computed(() => form.type === 'file')
/** FILE 新建必须先选文件：没有文件就没有可校验的输入，建出来的源也不能用 */
const formBlocked = computed(() => isFile.value && !editing.value && !pickedFile.value)
const DEFAULT_PORTS = { postgresql: '5432', mysql: '3306', redis: '6379', mongodb: '27017', kafka: '9092' }
const configFields = computed(() =>
  currentType.value.fields.map((k) => ({
    key: k,
    ...(FIELD_LABEL[k] || { label: k }),
    ...(k === 'port' ? { placeholder: DEFAULT_PORTS[form.type] || '端口' } : {}),
  })),
)
/** 口令框标题：Kafka 用「密码」，其余用「口令」 */
const passwordLabel = computed(() => (currentType.value.cls === 'MQ' ? '密码' : '口令'))
const hasConfigUser = computed(() =>
  configFields.value.some((f) => f.key === 'user' || f.key === 'username' || f.key === 'sasl_username'),
)

/** 表单按「一行放几个字段」分组：连接地址独占一行，其余连接项合并成一行。 */
const formRows = computed(() => {
  const byKey = Object.fromEntries(configFields.value.map((f) => [f.key, f]))
  const cls = currentType.value.cls
  const rows = []
  const pick = (keys) => keys.filter((k) => byKey[k]).map((k) => ({ ...byKey[k], flex: 1 }))
  const sasl = cls === 'MQ' && String(form.config.security_protocol || '').startsWith('SASL')
  const passwordAuth = cls === 'NoSQL' && (form.config.auth_mode || 'none') === 'password'
  if (cls === 'SQL') {
    rows.push([{ ...byKey.host, flex: 2 }, { ...byKey.port, flex: 1 }, { ...byKey.db_name, flex: 2 }])
    rows.push([{ ...byKey.user, flex: 1 }, { key: '__password__' }])
  } else if (cls === 'MQ') {
    rows.push([{ ...byKey.bootstrap_servers, flex: 1 }])
    rows.push([
      { ...byKey.security_protocol, flex: 1 },
      ...(sasl ? [{ ...byKey.sasl_username, flex: 1 }, { key: '__password__' }] : []),
    ])
  } else if (cls === 'NoSQL') {
    rows.push([{ ...byKey.endpoints, flex: 1 }])
    rows.push([
      ...pick(['database', 'db', 'auth_mode']),
      ...(passwordAuth ? [{ ...byKey.username, flex: 1 }, { key: '__password__' }] : []),
    ])
  }
  return rows.filter((r) => r.length)
})

function addressOf(row) {
  if (!row) return '—'
  if (row.host) return `${row.host}${row.port ? ':' + row.port : ''}${row.db_name ? ' / ' + row.db_name : ''}`
  const cfg = row.config && typeof row.config === 'object' ? row.config : {}
  const parts = [cfg.bootstrap_servers, cfg.endpoints, cfg.database].filter(Boolean)
  return parts.length ? parts.join(' · ') : '—'
}

function cellText(v) {
  if (v === null || v === undefined) return 'NULL'
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

/** 请求序号：切空间/分类时并发请求可能乱序返回，只认最后一次 */
let loadSeq = 0

async function load() {
  const seq = ++loadSeq
  loading.value = true
  error.value = null
  const q = compactQuery({
    workspace_id: workspaceId.value || undefined,
    category_id: categoryId.value || undefined,
  })
  try {
    const data = await api.get('/datasources', { query: q })
    if (seq !== loadSeq) return
    list.value = arrayOf(data)
  } catch (e) {
    if (seq !== loadSeq) return
    error.value = errInfo(e)
    list.value = []
  } finally {
    if (seq === loadSeq) loading.value = false
  }
}

/** 分类 id → 显示文案：反查得到名字就用名字，否则用 id 前缀 8 位（不编造） */
function categoryText(row) {
  const cid = row?.category_id
  if (!cid) return '未分类'
  const hit = categoryOptions.value.find((c) => c.id === cid)
  return hit ? hit.name : String(cid).slice(0, 8)
}

// —— 移动到业务分类（POST /assets/move，target_category_id 必填）
function openMove(row) {
  movingRow.value = row
  moveTarget.value = ''
  moveVisible.value = true
}

/** 全局限权版本：/assets/move 属于安全变更，必须带 expected_permission_revision */
async function permRevision() {
  try {
    const data = await getPermissions()
    return typeof data?.revision === 'number' ? data.revision : null
  } catch (e) {
    return null
  }
}

async function confirmMove() {
  const row = movingRow.value
  if (!row || !workspaceId.value || !moveTarget.value) return
  const expected = await permRevision()
  if (expected == null) {
    ElMessage.warning('权限版本未取到，请刷新页面后重试')
    return
  }
  moveSaving.value = true
  try {
    const res = await api.action('/assets/move', {
      workspace_id: workspaceId.value,
      target_category_id: moveTarget.value,
      assets: [{ kind: 'datasource', id: row.id, expected_revision: row.revision }],
      expected_permission_revision: expected,
    })
    const moved = Array.isArray(res?.moved) ? res.moved.length : 1
    ElMessage.success(`已移动 ${moved} 个数据源`)
    moveVisible.value = false
    await load()
    await loadCategories()
  } catch (e) {
    if (e && e.err === 'permission.version_conflict') ElMessage.warning('权限已被他人修改，请刷新')
    else if (e && e.err === 'category.not_found') ElMessage.warning('目标业务分类已不存在，请刷新后重新选择')
    else ElMessage.error(errInfo(e)?.message || '移动数据源失败，请稍后重试')
  } finally {
    moveSaving.value = false
  }
}

async function testConn(row) {
  testingId.value = row.id
  delete probeResults[row.id]
  try {
    const res = await api.post(`/datasources/${encodeURIComponent(row.id)}/test`)
    // 失败仍是 200 + ok:false：按业务结果展示，不抛错
    probeResults[row.id] = res || { ok: false, message: '未返回结果' }
    if (res?.ok) ElMessage.success(res.message || '连接成功')
    else ElMessage.warning(res?.message || '连接失败')
    load()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    testingId.value = ''
  }
}

function rowOpenDetail(row, column) {
  if (column && column.label === '操作') return
  openDetail(row)
}

async function openDetail(row) {
  detailVisible.value = true
  detail.value = null
  detailError.value = null
  await loadDetail(row)
}

async function loadDetail(row) {
  const target = row || detail.value
  if (!target) return
  detailLoading.value = true
  detailError.value = null
  try {
    detail.value = await api.get(`/datasources/${encodeURIComponent(target.id)}`)
  } catch (e) {
    detailError.value = errInfo(e)
  } finally {
    detailLoading.value = false
  }
}

function onDetailClosed() {
  detail.value = null
  detailError.value = null
  preview.value = null
}

function onPreviewLimitChange() {
  previewPage.value = 1
  runPreview()
}

function openPreview(table) {
  previewTable.value = table.name
  previewTableMeta.value = { row_est: table.row_est }
  preview.value = null
  previewError.value = null
  previewTimedOut.value = false
  previewLimit.value = DEFAULT_PREVIEW_ROWS
  previewSort.index = -1
  previewSort.order = ''
  previewPage.value = 1
  previewVisible.value = true
  runPreview()
}

async function runPreview() {
  if (!detail.value) return
  // 重新取数会换一份快照，本地排序的表头状态一并回到源序
  const seq = ++previewSeq
  previewSort.index = -1
  previewSort.order = ''
  previewPage.value = 1
  previewLoading.value = true
  previewError.value = null
  previewTimedOut.value = false
  let timer = null
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      const err = new Error('预览超时')
      err.code = 'PREVIEW_TIMEOUT'
      reject(err)
    }, PREVIEW_TIMEOUT_MS)
  })
  try {
    const payload = await Promise.race([
      api.get(
        `/datasources/${encodeURIComponent(detail.value.id)}/tables/${encodeURIComponent(previewTable.value)}/preview`,
        { query: { limit: previewLimit.value } },
      ),
      timeout,
    ])
    if (seq !== previewSeq) return
    preview.value = payload
  } catch (e) {
    if (seq !== previewSeq) return
    preview.value = null
    if (e && e.code === 'PREVIEW_TIMEOUT') {
      previewTimedOut.value = true
      previewError.value = {
        message: '查询超时，请缩小筛选范围或稍后重试',
        err: 'client.preview_timeout',
      }
    } else {
      previewError.value = errInfo(e)
    }
  } finally {
    if (timer) clearTimeout(timer)
    if (seq === previewSeq) previewLoading.value = false
  }
}

function resetForm() {
  form.name = ''
  form.type = 'postgresql'
  form.workspaceId = ''
  form.categoryId = ''
  formCategories.value = []
  formCategoryError.value = ''
  form.config = {}
  form.configExtra = ''
  form.username = ''
  form.password = ''
  form.clearCredentials = false
  form.remark = ''
  formError.value = null
  editing.value = null
  pickedFile.value = null
  boundFile.value = null
  fileStage.value = ''
  fileError.value = ''
  fileTargetId.value = ''
  if (fileInputRef.value) fileInputRef.value.value = ''
}

function openCreate() {
  resetForm()
  for (const k of currentType.value.fields) form.config[k] = ''
  if (currentType.value.cls === 'NoSQL') form.config.auth_mode = 'none'
  // 默认落在当前筛选的业务空间，业务分类仍需自己选（不猜）
  form.workspaceId = workspaceId.value || ''
  if (form.workspaceId) loadFormCategories()
  formVisible.value = true
}

async function openEdit(row) {
  resetForm()
  editing.value = row.id
  form.name = row.name || ''
  form.type = row.type || 'postgresql'
  form.remark = row.remark || ''
  form.workspaceId = row.workspace_id || ''
  form.categoryId = row.category_id || ''
  for (const k of currentType.value.fields) form.config[k] = ''
  formVisible.value = true
  try {
    const full = await api.get(`/datasources/${encodeURIComponent(row.id)}`)
    const cfg = full?.config && typeof full.config === 'object' ? full.config : {}
    if (full?.workspace_id) form.workspaceId = full.workspace_id
    form.categoryId = full?.category_id || form.categoryId
    if (form.workspaceId) await loadFormCategories()
    for (const k of currentType.value.fields) form.config[k] = cfg[k] == null ? '' : String(cfg[k])
    if (currentType.value.cls === 'NoSQL' && !form.config.auth_mode) form.config.auth_mode = 'none'
    if (currentType.value.cls === 'FILE') await loadBoundFile(row.id, cfg.input_id)
  } catch (e) {
    formError.value = errInfo(e)
  }
}

function onTypeChange() {
  form.config = {}
  for (const k of currentType.value.fields) form.config[k] = ''
  if (currentType.value.cls === 'NoSQL') form.config.auth_mode = 'none'
  form.clearCredentials = false
  pickedFile.value = null
  boundFile.value = null
  fileStage.value = ''
  fileError.value = ''
  if (fileInputRef.value) fileInputRef.value.value = ''
}

function fmtBytes(n) {
  const size = Number(n) || 0
  if (size < 1024) return `${size} 字节`
  if (size < 1024 * 1024) return `${(size / 1024).toFixed(1)} 千字节`
  return `${(size / (1024 * 1024)).toFixed(1)} 兆字节`
}

function fileStateText(state) {
  return FILE_STATE_TEXT[state] || '状态未知'
}

function onFilePick(event) {
  const file = event?.target?.files?.[0] || null
  pickedFile.value = file
  fileError.value = ''
  fileStage.value = ''
}

async function loadBoundFile(dsId, inputId) {
  boundFile.value = null
  if (!inputId) return
  try {
    const info = await api.get(`/datasources/${encodeURIComponent(dsId)}/file-inputs/${encodeURIComponent(inputId)}`)
    boundFile.value = {
      name: info?.filename || '',
      state: info?.state || '',
      message: info?.last_error?.message || '',
    }
  } catch (e) {
    boundFile.value = null
  }
}

async function sha256Hex(file) {
  const digest = await crypto.subtle.digest('SHA-256', await file.arrayBuffer())
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('')
}

/** 原始字节 PUT：client.js 的 request 只发 JSON，上传接口收的是文件本体，这里直接走 fetch 并复用同一套信封解析。 */
async function putFileContent(dsId, inputId, file) {
  const token = getToken()
  const headers = { Accept: 'application/json', 'Content-Type': 'application/octet-stream' }
  if (token) headers.Authorization = `Bearer ${token}`
  let res
  try {
    res = await fetch(
      `/api/v1/datasources/${encodeURIComponent(dsId)}/file-inputs/${encodeURIComponent(inputId)}/content`,
      { method: 'PUT', headers, body: file, credentials: 'omit', cache: 'no-store' },
    )
  } catch (e) {
    throw new Error('上传中断，结果未知；请刷新列表确认。')
  }
  const raw = await res.text()
  let payload = null
  try {
    payload = raw ? JSON.parse(raw) : null
  } catch (e) {
    payload = null
  }
  if (res.ok && payload && payload.code === 0) return payload.data
  const message = payload && typeof payload.message === 'string' && payload.message
    ? payload.message
    : '文件内容上传失败，请重新创建一次上传'
  throw new Error(message)
}

const FILE_POLL_INTERVAL_MS = 1000
const FILE_POLL_TIMEOUT_MS = 120000

async function waitFileReady(dsId, inputId) {
  const started = Date.now()
  const path = `/datasources/${encodeURIComponent(dsId)}/file-inputs/${encodeURIComponent(inputId)}`
  while (Date.now() - started < FILE_POLL_TIMEOUT_MS) {
    const info = await api.get(path)
    const state = info?.state
    if (state === 'ready') return info
    if (state === 'failed') {
      const reason = info?.last_error?.message || '文件内容没有通过校验'
      throw new Error(`${reason}。请换一个文件重新创建。`)
    }
    await new Promise((resolve) => setTimeout(resolve, FILE_POLL_INTERVAL_MS))
  }
  throw new Error('校验还没结束，请稍后查看文件状态。')
}

/**
 * FILE 数据源保存：容器（POST /datasources）→ 登记上传 → 传内容 → 确认校验 → 轮询到 ready → 绑定输入。
 * 容器先建、文件后绑，是因为上传接口要求数据源已存在；失败时容器保留，可重新选文件再试。
 */
async function saveFileDatasource() {
  const file = pickedFile.value
  if (!file) throw new Error('请先选一个文件再保存')
  if (!form.name.trim()) throw new Error('请先填数据源名称')
  const ext = String(file.name || '').toLowerCase().split('.').pop()
  const format = FILE_FORMAT_BY_EXT[ext] || ''
  if (!format) throw new Error('只支持 CSV、JSONL、Excel、Parquet 文件')
  fileError.value = ''
  let dsId = editing.value || fileTargetId.value
  if (!dsId) {
    // 文件和普通数据源一样要显式落在某个业务空间的某个业务分类里
    const place = requireFormPlace()
    // 创建是写意图，必须带 Idempotency-Key（裸 post 会被服务端 400 拒收）
    const created = await api.idempotentPost('/datasources', {
      name: form.name,
      type: 'file',
      config: {},
      remark: form.remark,
      ...place,
    })
    dsId = created?.id
    if (!dsId) throw new Error('已创建，但列表没返回它，请刷新。')
    fileTargetId.value = dsId
  }
  fileStage.value = 'hashing'
  const sha256 = await sha256Hex(file)
  fileStage.value = 'registering'
  const input = await api.action(`/datasources/${encodeURIComponent(dsId)}/file-inputs`, {
    filename: file.name,
    byte_size: file.size,
    sha256,
    format,
    compression: 'none',
  })
  const inputId = input?.input_id
  if (!inputId) throw new Error('这次上传没有登记成功，请重新创建一次上传')
  fileStage.value = 'uploading'
  await putFileContent(dsId, inputId, file)
  fileStage.value = 'validating'
  await api.action(`/datasources/${encodeURIComponent(dsId)}/file-inputs/${encodeURIComponent(inputId)}/complete`, {})
  const ready = await waitFileReady(dsId, inputId)
  fileStage.value = 'binding'
  await api.put(`/datasources/${encodeURIComponent(dsId)}`, {
    name: form.name,
    config: { input_id: inputId },
    remark: form.remark,
  })
  fileStage.value = ''
  const columns = Array.isArray(ready?.schema?.columns) ? ready.schema.columns.length : 0
  ElMessage.success(columns ? `校验通过，识别到 ${columns} 个字段` : '文件校验通过')
}

async function save() {
  formSaving.value = true
  formError.value = null
  try {
    if (isFile.value) {
      await saveFileDatasource()
      formVisible.value = false
      load()
      return
    }
    const config = {}
    for (const [k, v] of Object.entries(form.config)) {
      if (v === '' || v === null || v === undefined) continue
      config[k] = k === 'port' || k === 'db' ? Number(v) : v
    }
    if (currentType.value.cls === 'NoSQL' && !config.auth_mode) config.auth_mode = 'none'
    if (form.configExtra && form.configExtra.trim()) {
      const extra = JSON.parse(form.configExtra)
      if (!extra || typeof extra !== 'object' || Array.isArray(extra)) throw new Error('高级参数需为键值对象')
      Object.assign(config, extra)
    }
    const credentials = {}
    const cls = currentType.value.cls
    if (cls === 'SQL') {
      // SQL 的账号就是 config.user，驱动只认这一个位置
      const account = String(config.user || '').trim()
      if (account) credentials.username = account
      if (form.password) credentials.password = form.password
    } else if (cls === 'MQ') {
      const sasl = String(config.security_protocol || '').startsWith('SASL')
      if (sasl) {
        if (!form.password) throw new Error('SASL 安全协议需要填写密码')
        config.sasl_mechanism = String(config.sasl_mechanism || 'PLAIN').toUpperCase()
        // 驱动的 SASL 校验发生在 config 归一阶段，口令必须随 config 一起提交（后端会抽走并加密）
        config.sasl_password = form.password
      } else {
        delete config.sasl_username
        delete config.sasl_mechanism
      }
    } else {
      // NoSQL：只有 password 认证模式才接受账号与口令，其它模式带上会被驱动判为非法配置
      if ((config.auth_mode || 'none') === 'password') {
        const account = String(config.username || '').trim()
        if (account) config.username = account
        if (form.password) config.password = form.password
      } else {
        delete config.username
        if (form.password) config.password = form.password
      }
    }

    if (editing.value) {
      const body = { name: form.name, config, remark: form.remark }
      if (form.clearCredentials) body.clear = true
      else if (Object.keys(credentials).length) body.credentials = credentials
      await api.put(`/datasources/${encodeURIComponent(editing.value)}`, body)
      ElMessage.success('数据源已更新')
    } else {
      const body = { name: form.name, type: form.type, config, remark: form.remark }
      // 位置以表单里显式选定的业务空间与业务分类为准（不再回落到当前筛选的业务空间）
      Object.assign(body, requireFormPlace())
      if (Object.keys(credentials).length) body.credentials = credentials
      await api.idempotentPost('/datasources', body)
      ElMessage.success('数据源已创建')
    }
    formVisible.value = false
    load()
  } catch (e) {
    if (isFile.value) {
      fileError.value = e?.message || '上传流程没有完成，请重试'
      fileStage.value = ''
      if (editing.value || fileTargetId.value) load()
    } else if (e instanceof SyntaxError) {
      formError.value = { message: '高级参数格式不正确，请检查后重试', traceId: '', err: '', code: null, kind: 'client', unknown: false }
    } else {
      formError.value = errInfo(e)
    }
  } finally {
    formSaving.value = false
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(`确认删除数据源「${row.name}」？删除后无法恢复。仍被引用时会被拒绝。`, '删除数据源', {
      type: 'warning',
      confirmButtonText: '删除',
      cancelButtonText: '取消',
    })
  } catch (e) {
    return
  }
  try {
    await api.del(`/datasources/${encodeURIComponent(row.id)}`)
    ElMessage.success('已删除')
    load()
  } catch (e) {
    error.value = errInfo(e)
  }
}

/** 切空间 / 切分类：先丢弃选中与临时结果，再按新作用域重载 */
function resetScopeState() {
  // 测试结果跟着行 id 存活，换空间/分类后行可能已不存在，一并清掉
  for (const key of Object.keys(probeResults)) delete probeResults[key]
  moveVisible.value = false
  movingRow.value = null
  if (detailVisible.value) detailVisible.value = false
}

watch([workspaceId, categoryId], () => {
  resetScopeState()
  load()
})

/** 换空间就把分类筛选项归零，并重新取这个空间可选的分类 */
watch(
  workspaceId,
  () => {
    categoryId.value = ''
    loadCategories()
  },
  { immediate: true },
)

onMounted(load)
</script>

<style scoped>
.ds-row {
  display: flex;
  gap: 12px;
  align-items: flex-start;
}
.ds-row > .ds-col {
  flex: 1;
  min-width: 0;
}
.ds-row :deep(.el-form-item) {
  margin-bottom: 14px;
}
.ds-hint {
  margin: -4px 0 12px;
  line-height: 18px;
}
/* ---------- 版面 ---------- */
/* 单栏：业务空间与业务分类都收进清单的筛选行，页面不再有左侧栏 */
.layout-stack { display: block; }

/* ---------- 工具行与行内测试结果 ---------- */
/* 一行放不下就换行；空间/分类选择占位更宽，方便看全名字 */
.filters { flex-wrap: wrap; }
.filters .sel { width: 132px; }
.filters .ws-sel { width: 176px; }
.filters .fol-sel { width: 190px; }
/* 测试结论只占状态列下面一行：成功带延迟、失败红字；完整信息在悬停浮层里 */
.probe-line {
  display: flex;
  align-items: center;
  gap: 5px;
  margin-top: 4px;
  font-size: 12px;
  line-height: 16px;
  white-space: nowrap;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  cursor: default;
}
.probe-line .dot-sm { flex: 0 0 auto; }
.probe-line.is-ok { color: var(--dfc-success); }
.probe-line.is-bad { color: var(--dfc-danger); }
/* 浮层被传送到 body，但 data-v 属性随模板走，scoped 仍然生效 */
.probe-tip { display: flex; flex-direction: column; gap: 3px; max-width: 320px; }
.probe-tip-line { font-size: 12px; line-height: 17px; word-break: break-all; }
/* 名称列收窄后长名字要能省略：行内 <a> 需要 block 才有宽度可供 overflow 生效 */
.link.cell-main.ellipsis { display: block; }
.test-msg { color: var(--dfc-text-2); }

/* ---------- 抽屉 ---------- */
.drawer-body { padding: 0 4px 16px; }
.detail-stats { margin-bottom: 14px; }
.detail-stats .stat-value { font-size: 15px; }
.detail-stats .stat-value.mono { font-family: "JetBrains Mono", Consolas, monospace; }
.detail-remark {
  display: flex;
  gap: 8px;
  margin-bottom: 12px;
  font-size: 13px;
  color: var(--dfc-text-2);
}
.section-title {
  display: flex;
  align-items: baseline;
  gap: 6px;
  margin: 4px 0 8px;
  font-size: 13px;
  font-weight: 650;
  color: var(--dfc-text);
}
.cols-wrap { padding: 4px 16px 12px 48px; }

/* ---------- 预览 ---------- */
.preview-tools {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  margin-bottom: 12px;
}
.preview-note { font-size: 12px; color: var(--dfc-text-2); margin-bottom: 8px; }
.preview-note.inline { margin-bottom: 0; display: inline-flex; align-items: center; gap: 2px; }
.col-type { font-size: 11px; font-weight: 400; }

/* ---------- 表单 ---------- */
.cred-row { display: flex; gap: 12px; width: 100%; }
.cred-row .cred-input { flex: 1 1 0; min-width: 0; }
.file-pick { display: flex; align-items: center; gap: 8px; }
.file-native { display: none; }
.file-name { font-size: 12px; }
.file-error { margin-top: 8px; font-size: 12px; color: var(--el-color-danger); }

/* ---------- 通用 ---------- */
.ellipsis { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.link { color: var(--dfc-primary); cursor: pointer; text-decoration: none; }
.link:hover { text-decoration: underline; }
.ml8 { margin-left: 8px; }

/* 详情概览：宽抽屉里四项一排，窄屏退两列——不能堆成四行 */
.detail-stats-narrow {
  grid-template-columns: repeat(4, minmax(0, 1fr));
}
@media (max-width: 900px) {
  .detail-stats-narrow {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

.preview-col-head {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  width: 100%;
  min-width: 0;
}
</style>
