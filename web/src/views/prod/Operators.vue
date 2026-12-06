<!--
  数据资产 · 算子库（P1 生产页，新增）

  契约：docs/design/接口契约.md §9.3.1（836-913 行）、路由表 442-449 行
  · GET  /operators?kind=&status=&q=&workspace_id=&category_id=&page=&size=
                                                → {items:[{op,name,kind,category_id,category_name,status,
                                                   version,rows_effect,owner,ts}],total,page,size}
      `total` 是过滤后、分页前的总数；页面一次取 size 上限 200 条。
      workspace_id / category_id 过滤在实现层已支持（dfc/services/operator/operator.py 的
      list_operators），契约 §9.3.1 尚未登记 —— 差异文档 D-235。业务分类直接落在列表项上：
      category_id 为空即未分类，category_name 由服务端回填，页面不必再取一份「算子→分类」映射。
  · GET  /operators/{op}?version=               → {op,name,kind,owner,category_id,category_name,revision,
                                                   versions[],version,doc,params,input_spec,output_spec,code?}
  · POST /operators                             → 201 {op,version,status,rows_effect}（仅 super，必须带 Idempotency-Key）
  · PUT  /operators/{op}                        → 200 {op,version,status,rows_effect}（仅 super，必须带 Idempotency-Key）
  · DELETE /operators/{op}?version=             → 200 null（version 缺省 = 删全部版本）
  · POST /operators/{op}/test                   → 200 {ok,test_id,checks[],rows_out,ms,…}；被拒 422 operator.test_failed
  · POST /operators/{op}/publish                → 200 {op,version,status:"published",code_sha256}
  · POST /operators/{op}/offline                → 200 {op,version,status:"offline",message}

  两个维度，别混：「归属」（kind=builtin / user，内置随平台发布、自建按草稿→试算→发布流转）与
  「业务分类」（每个业务空间自己维护的分类，名称由空间管理员定，不再是平台固定的一套枚举）。
  分类是管理属性而不是版本内容，改分类不产生新版本，所以它落在算子头上而不是版本行上：

  · GET  /workspaces/{wid}/categories           → {items:[{id,name,…}],total}
      当前选中空间的业务分类清单，撑起本页的分类下拉（空分类 count:0 也要能选）。
      跨空间视图（没选空间）时分类无所属空间可取，只按算子行上的 category_id/category_name 现拼。
  · PUT  /operators/{op}/category  {category_id} → 算子头 {op,name,kind,category_id,category_name,revision}
      改自建算子的业务分类（幂等，必须带 Idempotency-Key）；category_id 必须是该算子所属空间的
      分类（跨空间 400、不存在 404 category.not_found）。内置算子只读（服务端回
      403 operator.forbidden），因为它们的分类随平台发布。改分类不动 latest_version、不产生新版本；
      并发基线是算子头的 revision（If-Match: "operator-<revision>"），基线过期回 409
      operator.version_conflict，页面提示刷新后重试。
  详情只消费 canonical input_spec/output_spec，DCG 调用参数独立消费 call_spec。
  试算端点请求仍使用其契约规定的 *_schema 键。

  状态枚举：draft / tested / published / offline（publish 仅 tested → published）。
  维护动作全部仅 super：`web/src/stores/session.js` 的 `can('model.draft.write')` 对 normal 也是 full，
  不能当 super 判据，故这里直接用 `session.user?.role === 'super'`；非 super 只读（服务端只回 published 版本）。

  无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <h1 class="page-title">算子库</h1>
        <p class="page-desc">管理内置与自建算子，自建按草稿、试算、发布流转。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
        <el-button size="small" type="primary" :disabled="!canMaintain" @click="openCreate">新建算子</el-button>
      </div>
    </div>

    <el-alert
      v-if="!canMaintain"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="只读：维护类操作请找超级管理员。"
    />

    <ErrorAlert v-if="error" :error="error" class="mb12" retryable @retry="load" />
    <!-- 业务空间列表拉取失败（含 400 workspace.direction_invalid）必须看得见，不能当成「没有空间」 -->
    <ErrorAlert v-if="wsError" :error="wsError" class="mb12" retryable @retry="reloadWorkspaces" />

    <div class="stat-grid cols-4 mb12">
      <div class="stat">
        <div class="stat-label">全部算子</div>
        <div class="stat-value">{{ fmtInt(total) }}<span class="unit">个</span></div>
        <div class="stat-foot">内置 {{ fmtInt(builtinCount) }} · 自建 {{ fmtInt(userCount) }}</div>
      </div>
      <div class="stat">
        <div class="stat-label">内置算子</div>
        <div class="stat-value">{{ fmtInt(builtinCount) }}<span class="unit">个</span></div>
        <div class="stat-foot">随平台发布，不能编辑或删除</div>
      </div>
      <div class="stat">
        <div class="stat-label">自建算子</div>
        <div class="stat-value">{{ fmtInt(userCount) }}<span class="unit">个</span></div>
        <div class="stat-foot">草稿 → 试算 → 发布</div>
      </div>
      <div class="stat">
        <div class="stat-label">已发布</div>
        <div class="stat-value ok">{{ fmtInt(publishedCount) }}<span class="unit">个</span></div>
        <div class="stat-foot">线上正在用的版本</div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>算子清单</div>
        <span class="dim small">
          共 {{ fmtInt(rows.length) }} 个
          <span v-if="hasFilters">（筛选自已加载的 {{ fmtInt(items.length) }} 个，共 {{ fmtInt(total) }} 个）</span>
          <span v-else-if="total > items.length">（服务端只加载了前 {{ fmtInt(items.length) }} 个）</span>
        </span>
      </div>
      <div class="kind-tabs">
        <el-radio-group v-model="filters.kind" size="small">
          <el-radio-button value="">
            全部 <span class="tab-count">{{ fmtInt(total) }}</span>
          </el-radio-button>
          <el-radio-button value="builtin">
            内置 <span class="tab-count">{{ fmtInt(builtinCount) }}</span>
          </el-radio-button>
          <el-radio-button value="user">
            自建 <span class="tab-count">{{ fmtInt(userCount) }}</span>
          </el-radio-button>
        </el-radio-group>
        <span class="dim small kind-hint">
          内置只读；自建归你维护。
        </span>
      </div>
      <div class="filters">
        <el-select
          v-model="filters.workspace"
          class="sel sel-wide"
          size="small"
          clearable
          placeholder="全部业务空间"
          @change="onWorkspaceChange"
        >
          <el-option label="全部业务空间" value="" />
          <!-- 平台内置算子所在系统空间：不属于普通业务空间，只读 -->
          <el-option label="内置算子库" :value="BUILTIN_WORKSPACE" />
          <el-option v-for="w in workspaces" :key="w.id" :label="w.name || w.id" :value="w.id" />
        </el-select>
        <el-select v-model="filters.category" class="sel sel-wide" size="small" placeholder="全部业务分类">
          <el-option label="全部业务分类" value="" />
          <el-option
            v-for="c in categoryOptions"
            :key="c.key"
            :label="`${c.label}（${c.count}）`"
            :value="c.key"
          />
        </el-select>
        <el-select v-model="filters.status" class="sel" size="small" placeholder="全部状态">
          <el-option label="全部状态" value="" />
          <el-option v-for="(text, key) in STATUS_TEXT" :key="key" :label="text" :value="key" />
        </el-select>
        <el-input v-model="keyword" class="text" size="small" clearable placeholder="搜索算子显示名或标识" />
        <el-button v-if="hasFilters" size="small" text @click="clearFilters">清除筛选</el-button>
        <span class="grow"></span>
        <span class="dim small nowrap">草稿 → 试算 → 发布</span>
        <span v-if="filters.workspace === BUILTIN_WORKSPACE" class="dim small nowrap">内置算子库（只读）</span>
        <span v-else-if="filters.workspace" class="dim small nowrap">只看该空间的自建算子</span>
      </div>
      <div class="card-body flush">
        <div class="table-scroll">
          <el-table v-loading="loading" :data="rows" size="small" row-key="op" class="dfc-list-table" @row-click="rowOpenDetail">
            <el-table-column label="名称" min-width="220">
              <template #default="{ row }">
                <div class="cell-main ellipsis" :title="row.name || '未命名'">{{ row.name || '未命名' }}</div>
                <div class="cell-sub mono ellipsis" :title="row.op">{{ row.op }}</div>
              </template>
            </el-table-column>
            <el-table-column label="业务分类" width="120">
              <template #default="{ row }">
                <span class="pill" :class="row.kind === 'builtin' ? 'info' : ''">
                  <span class="dot-sm"></span>{{ categoryLabelOf(row) }}
                </span>
              </template>
            </el-table-column>
            <el-table-column label="输入输出类型" width="132">
              <template #default="{ row }">
                <div class="cell-main">{{ ROWS_EFFECT_TEXT[row.rows_effect] || row.rows_effect || '—' }}</div>
                <div class="cell-sub">行数影响</div>
              </template>
            </el-table-column>
            <el-table-column label="版本" width="84">
              <template #default="{ row }"><span class="mono">{{ row.version || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="状态" width="100">
              <template #default="{ row }">
                <span
                  class="pill"
                  :class="row.status === 'published' ? 'ok' : row.status === 'tested' ? 'warn' : row.status === 'draft' ? 'info' : ''"
                >
                  <span class="dot-sm"></span>{{ statusTextOf(row.status) }}
                </span>
              </template>
            </el-table-column>
            <el-table-column label="创建时间" width="170" align="left">
              <template #default="{ row }">
                <span class="mono small nowrap">{{ row.ts ? fullTime(row.ts) : '—' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="操作" align="left" :width="opColWidth" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button type="primary" v-if="canMaintain && row.kind === 'user'" link size="small" :loading="busyOp === row.op" @click="openEdit(row)">编辑</el-button>
                  <el-button type="primary" link size="small" @click="openDetail(row)">详情</el-button>
                  <el-dropdown v-if="hasMoreActions(row)" trigger="click" @command="(command) => onRowCommand(command, row)">
                    <el-button type="primary" link size="small" :loading="busyOp === row.op">更多</el-button>
                    <template #dropdown>
                      <el-dropdown-menu>
                        <el-dropdown-item
                          v-if="canMaintain && row.kind === 'user'"
                          command="test"
                          :disabled="busyOp === row.op"
                        >试算</el-dropdown-item>
                        <el-dropdown-item
                          v-if="canMaintain && row.kind === 'user'"
                          command="edit"
                          :disabled="busyOp === row.op"
                        >编辑</el-dropdown-item>
                        <el-dropdown-item
                          v-if="canMaintain && row.kind === 'user'"
                          command="category"
                          :disabled="busyOp === row.op"
                        >改业务分类</el-dropdown-item>
                        <el-dropdown-item v-if="canPublish(row)" command="publish">发布</el-dropdown-item>
                        <el-dropdown-item v-if="canOffline(row)" command="offline" class="is-danger" :disabled="busyOp === row.op">下线</el-dropdown-item>
                        <el-dropdown-item
                          v-if="canMaintain && row.kind === 'user'"
                          command="delete"
                          class="is-danger"
                          :disabled="busyOp === row.op"
                          divided
                        >删除</el-dropdown-item>
                      </el-dropdown-menu>
                    </template>
                  </el-dropdown>
                </div>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box table-empty">
                <template v-if="hasFilters">
                  <div class="empty-icon">▦</div>
                  <div class="empty-title">没有符合筛选条件的算子</div>
                  <div class="empty-desc">换个条件再试。</div>
                  <div class="empty-actions">
                    <el-button size="small" @click="clearFilters">清除筛选</el-button>
                  </div>
                </template>
                <template v-else>
                  <div class="empty-icon">▦</div>
                  <div class="empty-title">还没有自建算子</div>
                  <div class="empty-desc">还没有自建算子，先新建一个草稿。</div>
                  <div v-if="canMaintain" class="empty-actions">
                    <el-button size="small" type="primary" @click="openCreate">新建算子</el-button>
                  </div>
                </template>
              </div>
            </template>
          </el-table>
        </div>
      </div>
      <div class="table-foot">
        <span class="dim small">已发布的自建算子要改，请另存为新版本。</span>
      </div>
    </div>

    <!-- 详情 / 版本历史 / 参数表 -->
    <el-drawer v-model="detailVisible" :title="detail?.name || '算子详情'" size="62%" @closed="onDetailClosed">
      <div v-loading="detailLoading" class="drawer-body">
        <ErrorAlert v-if="detailError" :error="detailError" class="mb12" retryable @retry="reloadDetail" />
        <template v-if="detail">
          <div class="kv-cells">
            <div class="kv-cell">
              <div class="k">算子标识</div>
              <div class="v mono break-all">{{ detail.op }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">业务分类</div>
              <div class="v">
                <span class="pill">{{ categoryLabelOf(detail) }}</span>
                <el-button
                  v-if="canMaintain && detail.kind === 'user'"
                  class="inline-btn"
                  link
                  size="small"
                  @click="openCategory(detail)"
                >改业务分类</el-button>
                <span v-else-if="detail.kind === 'builtin'" class="dim small">随平台发布</span>
              </div>
            </div>
            <div class="kv-cell">
              <div class="k">当前版本</div>
              <div class="v mono">{{ detail.version || '—' }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">形态</div>
              <div class="v">{{ FORM_TEXT[detail.form] || detail.form || '—' }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">输入输出类型</div>
              <div class="v">{{ ROWS_EFFECT_TEXT[detail.rows_effect] || detail.rows_effect || '—' }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">归属</div>
              <div class="v mono">{{ detail.owner || '内置（无归属）' }}</div>
            </div>
          </div>

          <p v-if="detail.doc && detail.kind !== 'builtin'" class="doc-line">{{ detail.doc }}</p>

          <div class="section-label">版本历史 · {{ detailVersions.length }}</div>
          <div class="table-scroll">
            <el-table class="dfc-list-table" :data="detailVersions" size="small" row-key="version">
              <el-table-column label="版本" width="76">
                <template #default="{ row }"><span class="mono">{{ row.version }}</span></template>
              </el-table-column>
              <el-table-column label="状态" width="92">
                <template #default="{ row }">
                  <el-tag size="small" :type="statusTypeOf(row.status)">{{ statusTextOf(row.status) }}</el-tag>
                </template>
              </el-table-column>
              <el-table-column label="行数影响" width="104">
                <template #default="{ row }">
                  <span class="mono">{{ ROWS_EFFECT_TEXT[row.rows_effect] || row.rows_effect || '—' }}</span>
                </template>
              </el-table-column>
              <el-table-column label="代码摘要" min-width="140">
                <template #default="{ row }"><span class="mono dim">{{ shortHash(row.code_sha256) }}</span></template>
              </el-table-column>
              <el-table-column label="时间" width="152">
                <template #default="{ row }"><span class="mono dim">{{ row.ts || '—' }}</span></template>
              </el-table-column>
              <el-table-column label="备注" min-width="120" show-overflow-tooltip>
                <template #default="{ row }">{{ row.note || '—' }}</template>
              </el-table-column>
              <el-table-column label="操作" align="left" width="132" fixed="right" class-name="col-ops">
                <template #default="{ row }">
                  <div class="row-actions">
                    <el-button type="primary"
                      v-if="canMaintain && detail.kind === 'user'"
                      link
                      size="small"
                      @click="useVersion(row.version)"
                    >试算</el-button>
                    <el-button
                      v-if="canMaintain && detail.kind === 'user'"
                      link
                      size="small"
                      type="danger"
                      :disabled="busyOp === detail.op"
                      @click="doDeleteVersion(row)"
                    >删除</el-button>
                  </div>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box compact">
                  <div class="empty-title">没有历史版本</div>
                  <div class="empty-desc">还没有版本记录。</div>
                </div>
              </template>
            </el-table>
          </div>

          <template v-if="detail.kind === 'builtin'">
            <div class="section-label mt16">{{ detail.call_spec ? 'DCG 表达式调用参数（有序）' : '画布节点配置参数' }}</div>
            <div v-if="detail.call_spec" class="mono small mb8">{{ detail.call_spec.callable }} · {{ detail.call_spec.effective_engine }} · {{ detail.call_spec.min_args }}..{{ detail.call_spec.max_args ?? '*' }} 个参数</div>
            <el-alert v-if="!detail.call_spec && !detail.configuration_spec" title="此冻结版本缺少 canonical 参数声明" type="error" :closable="false" />
            <el-table v-else :data="(detail.call_spec || detail.configuration_spec).parameters" size="small" border>
              <el-table-column type="index" label="#" width="42" />
              <el-table-column prop="name" label="参数 / 配置路径" min-width="135" />
              <el-table-column prop="domain" :label="detail.call_spec ? 'DCG domain（非流字段类型）' : '配置值域'" min-width="120" />
              <el-table-column label="约束" min-width="100"><template #default="{ row }">{{ row.required ? '必填' : '可省略' }}<span v-if="row.variadic"> · 可变参数</span><div class="small">默认：{{ controlDefault(row) }}</div></template></el-table-column>
              <el-table-column prop="source_kind" label="源码类型" min-width="135" />
              <el-table-column label="控件" width="120"><template #default="{ row }"><span>{{ controlLabel(row.control) }}</span></template></el-table-column>
              <el-table-column label="选项 label → typed value / 条件" min-width="190"><template #default="{ row }"><div v-for="(option, i) in row.options || []" :key="i" class="mono small break-all">{{ option.label }} → {{ controlValue(option.value) }}</div><div v-if="row.constraints" class="small">{{ row.constraints }}</div><div v-for="(condition, key) in parameterConditions(row)" :key="key" class="mono small">{{ key }}: {{ pretty(condition) }}</div></template></el-table-column>
            </el-table>
            <details v-if="detail.call_spec?.source" class="mt8"><summary>冻结调用来源</summary><pre class="code-pre">{{ pretty(detail.call_spec.source) }}</pre></details>
          </template>
          <div v-else class="section-label mt16">流字段参数声明</div>
          <div v-if="detail.kind !== 'builtin' && detail.params && Object.keys(detail.params).length" class="param-table">
            <div class="param-row param-head"><span>参数</span><span>示例值</span></div>
            <div v-for="(value, key) in detail.params" :key="key" class="param-row">
              <span class="mono break-all">{{ key }}</span>
              <span class="mono small break-all">{{ pretty(value) }}</span>
            </div>
          </div>
          <div v-else-if="detail.kind !== 'builtin'" class="dim small">无参数声明。</div>

          <template v-if="detail.code">
            <div class="section-label mt16">算子代码</div>
            <pre class="code-pre">{{ detail.code }}</pre>
          </template>
          <div v-else-if="detail.kind === 'builtin'" class="dim small mt8">
            内置算子不提供源码。
          </div>
        </template>
      </div>
    </el-drawer>

    <!-- 新建 / 编辑（编辑 = 以 base_version 为基线另起一个新草稿版本） -->
    <el-dialog
      v-model="formVisible"
      :title="formMode === 'create' ? '新建算子' : '编辑算子（另起新版本）'"
      width="720px"
      top="7vh"
      @closed="resetForm"
    >
      <el-form :model="form" label-width="84px" size="small">
        <!-- 第一行：归属（业务空间 → 业务分类）并排。业务分类按空间维护，跨空间没有公共分类。 -->
        <el-row :gutter="12">
          <el-col v-if="formMode === 'create'" :span="12">
            <el-form-item label="业务空间" required>
              <el-select v-model="workspaceId" style="width: 100%" placeholder="选择业务空间">
                <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
              </el-select>
            </el-form-item>
          </el-col>
          <el-col :span="12">
            <el-form-item label="业务分类" required>
              <el-select v-model="form.category" style="width: 100%" placeholder="请选择业务分类">
                <el-option v-if="!formCategories.length" label="请先在业务空间内创建分类" :value="''" disabled />
                <el-option v-for="c in formCategories" :key="c.key" :label="c.label" :value="c.key" />
              </el-select>
            </el-form-item>
          </el-col>
        </el-row>
        <!-- 第二行：标识 / 显示名 / 形态（形态决定允许的 rows_effect，前端据此推导后随表单提交）。 -->
        <el-row :gutter="12">
          <el-col :span="8">
            <el-form-item label="算子标识" required>
              <el-input
                v-model="form.op_name"
                :disabled="formMode === 'edit'"
                maxlength="32"
                placeholder="小写字母、数字、下划线"
              />
            </el-form-item>
          </el-col>
          <el-col :span="8">
            <el-form-item label="显示名" required>
              <el-input v-model="form.name" maxlength="64" placeholder="流程里下拉展示的名字" />
            </el-form-item>
          </el-col>
          <el-col :span="8">
            <el-form-item label="形态" required>
              <el-select v-model="form.form" style="width: 100%" :disabled="formMode === 'edit'">
                <el-option v-for="(text, key) in FORM_TEXT" :key="key" :label="`${key} · ${text}`" :value="key" />
              </el-select>
            </el-form-item>
          </el-col>
        </el-row>
        <el-form-item v-if="formMode === 'edit'" label="基线版本" required>
          <span class="mono">{{ form.base_version }}</span>
          <span class="dim small" style="margin-left: 10px">最新版本变了，保存会被拒绝</span>
        </el-form-item>
        <el-form-item label="功能说明" required>
          <el-input v-model="form.doc" type="textarea" :rows="2" maxlength="2000" placeholder="这个算子做什么、参数含义" />
        </el-form-item>
        <!-- 入参 / 出参（契约 §9.3.1）：初始零行，空声明也能保存；类型走闭集
             int/float/decimal(p,s)/string(n)/bool/date/datetime 与完整结构的 list/object。
             入参多一列「取值方式」：select/iselect 必须配静态选项；出参不接受控件。 -->
        <el-form-item label="算子入参" required>
          <div class="field-table">
            <el-table class="dfc-list-table" :data="inputFields" size="small" border empty-text="还没有入参（空声明也能保存）">
              <el-table-column label="名称（英文）" min-width="140">
                <template #default="{ row }">
                  <el-input v-model="row.name" size="small" class="mono-input" placeholder="amount" />
                </template>
              </el-table-column>
              <el-table-column label="含义" min-width="150">
                <template #default="{ row }">
                  <el-input v-model="row.desc" size="small" maxlength="200" placeholder="可留空" />
                </template>
              </el-table-column>
              <el-table-column label="类型" width="140">
                <template #default="{ row }">
                  <el-select v-model="row.base" size="small" style="width: 100%" @change="onBaseChange(row)">
                    <el-option v-for="t in FIELD_TYPE_BASES" :key="t" :label="typeLabel(t)" :value="t" />
                  </el-select>
                </template>
              </el-table-column>
              <el-table-column label="精度 / 结构" width="170">
                <template #default="{ row }">
                  <el-input
                    v-model="row.detail"
                    size="small"
                    class="mono-input"
                    :placeholder="detailPlaceholder(row.base)"
                    :disabled="!needsDetail(row.base)"
                  />
                </template>
              </el-table-column>
              <el-table-column label="取值方式" width="150">
                <template #default="{ row }">
                  <el-select v-model="row.control" size="small" style="width: 100%" @change="onControlChange(row)">
                    <el-option v-for="c in CONTROL_OPTIONS" :key="c.value" :label="c.label" :value="c.value" />
                  </el-select>
                </template>
              </el-table-column>
              <el-table-column label="选项" width="96" align="center">
                <template #default="{ row }">
                  <el-popover placement="left" :width="340" trigger="click" :disabled="row.control === 'input'">
                    <template #reference>
                      <el-button link size="small" :disabled="row.control === 'input'">
                        选项（{{ (row.options || []).length }}）
                      </el-button>
                    </template>
                    <div class="dim small">选项随版本冻结，画布下拉只能用这里的值。</div>
                    <div v-for="(opt, oi) in row.options" :key="oi" class="opt-row">
                      <el-input v-model="opt.label" size="small" placeholder="显示名" />
                      <el-input v-model="opt.text" size="small" class="mono-input" :placeholder="valuePlaceholder(row.base)" />
                      <el-button link type="danger" size="small" @click="removeOption(row, oi)">删</el-button>
                    </div>
                    <div v-if="!(row.options || []).length" class="dim small opt-hint">还没有选项。</div>
                    <el-button size="small" class="opt-add" @click="addOption(row)">添加选项</el-button>
                  </el-popover>
                </template>
              </el-table-column>
              <el-table-column label="操作" align="left" width="64" class-name="col-ops">
                <template #default="{ $index }">
                  <el-button link type="danger" size="small" @click="removeField(inputFields, $index)">删除</el-button>
                </template>
              </el-table-column>
            </el-table>
            <el-button link type="primary" size="small" class="add-field" @click="addField(inputFields)">
              + 增加一行
            </el-button>
          </div>
        </el-form-item>
        <el-form-item label="算子出参" required>
          <div class="field-table">
            <el-table class="dfc-list-table" :data="outputFields" size="small" border empty-text="还没有出参（空声明也能保存）">
              <el-table-column label="名称（英文）" min-width="150">
                <template #default="{ row }">
                  <el-input v-model="row.name" size="small" class="mono-input" placeholder="amount_yuan" />
                </template>
              </el-table-column>
              <el-table-column label="含义" min-width="180">
                <template #default="{ row }">
                  <el-input v-model="row.desc" size="small" maxlength="200" placeholder="可留空" />
                </template>
              </el-table-column>
              <el-table-column label="类型" width="140">
                <template #default="{ row }">
                  <el-select v-model="row.base" size="small" style="width: 100%" @change="onBaseChange(row)">
                    <el-option v-for="t in FIELD_TYPE_BASES" :key="t" :label="typeLabel(t)" :value="t" />
                  </el-select>
                </template>
              </el-table-column>
              <el-table-column label="精度 / 结构" width="170">
                <template #default="{ row }">
                  <el-input
                    v-model="row.detail"
                    size="small"
                    class="mono-input"
                    :placeholder="detailPlaceholder(row.base)"
                    :disabled="!needsDetail(row.base)"
                  />
                </template>
              </el-table-column>
              <el-table-column label="操作" align="left" width="64" class-name="col-ops">
                <template #default="{ $index }">
                  <el-button link type="danger" size="small" @click="removeField(outputFields, $index)">删除</el-button>
                </template>
              </el-table-column>
            </el-table>
            <el-button link type="primary" size="small" class="add-field" @click="addField(outputFields)">
              + 增加一行
            </el-button>
          </div>
        </el-form-item>
        <el-form-item label="算子代码" required>
          <el-input v-model="form.code" type="textarea" :rows="10" class="mono-input" placeholder="value/apply: def value(row, params) -> dict | None" />
        </el-form-item>
        <el-form-item v-if="formMode === 'edit'" label="版本备注">
          <el-input v-model="form.note" maxlength="200" placeholder="本次改动的说明" />
        </el-form-item>
        <ErrorAlert v-if="formError" :error="formError" class="mb12" />
      </el-form>
      <template #footer>
        <el-button size="small" @click="formVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="formSaving" @click="submitForm">
          {{ formMode === 'create' ? '创建草稿' : '保存为新版本' }}
        </el-button>
      </template>
    </el-dialog>

    <!-- 试算：三关（schema 自洽 / 样例试算 / 行数契约），通过后给 test_id 供发布使用 -->
    <el-dialog v-model="testVisible" :title="`算子试算 · ${testOp}`" width="820px" top="5vh" @closed="resetTest">
      <div v-loading="testDetailLoading" class="test-body">
        <div class="kv-line mb12">
          <span class="dim">形态</span><span>{{ FORM_TEXT[testForm] || testForm || '—' }}</span>
          <span class="dim">行数影响</span>
          <span class="mono">{{ ROWS_EFFECT_TEXT[testRowsEffect] || testRowsEffect || '—' }}</span>
          <span class="dim">版本</span>
          <el-select v-model="test.version" size="small" style="width: 120px">
            <el-option v-for="v in testVersions" :key="v" :label="v" :value="v" />
          </el-select>
        </div>
        <el-form :model="test" label-width="140px" size="small">
          <el-form-item label="样例行" required>
            <el-input v-model="test.sample_rows" type="textarea" :rows="4" class="mono-input" />
            <div class="dim small mt8">不超过 200 行；每个输入字段都要出现。</div>
          </el-form-item>
          <el-form-item label="输入结构" required>
            <el-input v-model="test.input_spec" type="textarea" :rows="3" class="mono-input" />
          </el-form-item>
          <el-form-item label="输出结构" required>
            <el-input v-model="test.output_spec" type="textarea" :rows="3" class="mono-input" />
          </el-form-item>
          <el-form-item v-if="testForm === 'value'" label="结果类型">
            <el-input v-model="test.expected_scalar_spec" type="textarea" :rows="2" class="mono-input" />
            <div class="dim small mt8">目标字段必须在输出结构里。</div>
          </el-form-item>
          <el-form-item v-if="testForm === 'value'" label="目标字段">
            <el-input v-model="test.target_field" placeholder="写入哪个输出字段" />
          </el-form-item>
          <el-form-item label="运行参数" required>
            <el-input v-model="test.params" type="textarea" :rows="3" class="mono-input" />
            <div class="dim small mt8">可以为空对象 <span class="mono">{}</span>，但不能省略。</div>
          </el-form-item>
          <ErrorAlert v-if="testError" :error="testError" class="mb12" />
        </el-form>

        <div v-if="testResult" class="card mt8">
          <div class="card-head">
            <div class="card-title">
              <span class="dot"></span>试算结果
              <el-tag size="small" :type="testResult.ok ? 'success' : 'danger'">{{ testResult.ok ? '通过' : '未通过' }}</el-tag>
            </div>
            <div class="flex items-center gap8">
              <span class="dim small">行数 {{ fmtInt(testResult.rows_out) }} · 耗时 {{ fmtMs(testResult.ms) }}</span>
            </div>
          </div>
          <div class="card-body">
            <div class="kv-line mb12">
              <span class="dim">报告编号</span><span class="mono">{{ testResult.test_id || '—' }}</span>
              <span class="dim">代码指纹</span><span class="mono">{{ shortHash(testResult.code_sha256) }}</span>
            </div>
            <el-table class="dfc-list-table" :data="testChecks" size="small">
              <el-table-column label="检查项" width="150">
                <template #default="{ row }">{{ row.name }}</template>
              </el-table-column>
              <el-table-column label="结果" width="80">
                <template #default="{ row }">
                  <el-tag size="small" :type="row.ok ? 'success' : 'danger'">{{ row.ok ? '通过' : '失败' }}</el-tag>
                </template>
              </el-table-column>
              <el-table-column label="详情" min-width="280">
                <template #default="{ row }"><span class="small">{{ row.detail || '—' }}</span></template>
              </el-table-column>
            </el-table>
          </div>
        </div>
      </div>
      <template #footer>
        <el-button size="small" @click="testVisible = false">关闭</el-button>
        <el-button size="small" type="primary" :loading="testRunning" :disabled="testDetailLoading" @click="runTest">开始试算</el-button>
        <el-button
          size="small"
          type="success"
          :disabled="!testResult?.ok || publishSaving"
          :loading="publishSaving"
          @click="publishFromTest"
        >用此报告发布</el-button>
      </template>
    </el-dialog>

    <!-- 发布：需要同版本的通过试算报告 test_id -->
    <el-dialog v-model="publishVisible" :title="`发布算子 · ${publishTarget?.op || ''}`" width="520px" @closed="resetPublish">
      <el-form :model="publish" label-width="110px" size="small">
        <el-form-item label="版本" required>
          <el-input v-model="publish.version" class="mono-input" placeholder="v1" />
        </el-form-item>
        <el-form-item label="试算报告" required>
          <el-input v-model="publish.test_id" class="mono-input" placeholder="填写试算报告的编号" />
          <div class="dim small mt8">必须是同版本试算通过的报告。</div>
        </el-form-item>
        <ErrorAlert v-if="publishError" :error="publishError" class="mb12" />
      </el-form>
      <template #footer>
        <el-button size="small" @click="publishVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="publishSaving" @click="submitPublish">发布</el-button>
      </template>
    </el-dialog>

    <!-- 改业务分类：只对自建算子开放（内置算子随平台发布，只读）；只动算子头，不产生新版本 -->
    <el-dialog
      v-model="categoryVisible"
      :title="`改业务分类 · ${categoryTarget?.name || categoryTarget?.op || ''}`"
      width="440px"
      @closed="resetCategory"
    >
      <el-form :model="categoryForm" label-width="90px" size="small">
        <el-form-item label="业务分类">
          <el-select v-model="categoryForm.category" style="width: 100%" clearable placeholder="请选择业务分类">
            <el-option v-for="c in categories" :key="c.key" :label="c.label" :value="c.key" />
          </el-select>
        </el-form-item>
        <ErrorAlert v-if="categoryError" :error="categoryError" class="mb12" />
      </el-form>
      <template #footer>
        <el-button size="small" @click="categoryVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="categorySaving" @click="submitCategory">保存业务分类</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import {
  BUILTIN_WORKSPACE,
  createOperator,
  deleteOperator,
  getOperator,
  listOperatorCategories,
  listOperators,
  offlineOperator,
  publishOperator,
  setOperatorCategory,
  testOperator,
  updateOperator,
} from '@/api/operators'
import { listCategories } from '@/api/workspaces'
import { compactQuery, errInfo } from '@/utils/prod'
import { fmtInt, fmtMs, fullTime } from '@/utils/format'
import { defaultText as controlDefault, typedLiteral } from '@/utils/operatorControls.js'
function controlValue(value) {
  try { return typedLiteral(value) } catch (e) { return `[invalid literal: ${e.message}]` }
}
function parameterConditions(parameter) {
  return Object.fromEntries(Object.entries(parameter).filter(([key]) => !['name', 'domain', 'required', 'variadic', 'source_kind', 'control', 'options', 'default', 'default_kind', 'constraints'].includes(key)))
}
import { useSession } from '@/stores/session'
import { useWorkspaceScope } from '@/composables/useWorkspaceScope'
// B5 表达式函数清单的展开状态与总数（清单一律来自 @/canvas/exprFunctions.js）

const session = useSession()
const {
  workspaces: scopedWorkspaces,
  workspaceId,
  error: wsError,
  reload: reloadWorkspaces,
} = useWorkspaceScope({ direction: 'operator' })
/**
 * 内置算子库由下方硬编码选项提供（`label="内置算子库"`）；接口自 task-141 起会真的返回
 * ws_operator_builtin 这条空间，不过滤就会在下拉里出现两次。
 */
const workspaces = computed(() => scopedWorkspaces.value.filter((w) => w.id !== BUILTIN_WORKSPACE))

/** 算子维护仅 super：草稿编辑动作对 normal 也是 full（服务端矩阵），不能当判据。 */
const canMaintain = computed(() => session.user?.role === 'super')

/** 服务端枚举 draft / tested / published / offline；`utils/format.js` 缺 tested，这里自带一张表 */
const STATUS_TEXT = { draft: '草稿', tested: '已试算', published: '已发布', offline: '已下线' }
const STATUS_TYPE = { draft: 'info', tested: 'warning', published: 'success', offline: 'info' }
const ROWS_EFFECT_TEXT = {
  one_to_one: '一对一',
  may_drop: '可能丢行',
  aggregate: '聚合',
  reshape: '改形',
}
const FORM_TEXT = { value: '逐行写值', apply: '逐行过滤/改写', batch: '整表处理', expand: '一行展开多行' }
/** 与 `dfc/services/operator/operator.py:396-403` FORM_ROWS_EFFECT 同构（形态变了要跟着改两处） */
const FORM_EFFECTS = {
  value: ['one_to_one'],
  apply: ['one_to_one', 'may_drop'],
  batch: ['one_to_one', 'may_drop', 'aggregate'],
  expand: ['reshape'],
}

function statusTextOf(s) {
  return STATUS_TEXT[s] || '—'
}
function statusTypeOf(s) {
  return STATUS_TYPE[s] || 'info'
}
function shortHash(h) {
  if (!h) return '—'
  const text = String(h)
  return text.length > 16 ? `${text.slice(0, 12)}…` : text
}
function pretty(value) {
  if (value === undefined || value === null) return '—'
  try {
    return JSON.stringify(value, null, 2)
  } catch (e) {
    return String(value)
  }
}
function parseJson(text, label) {
  try {
    return JSON.parse(text)
  } catch (e) {
    throw new Error(`${label} 不是合法 JSON`)
  }
}
// ------------------------------------------------------------------ 列表
const loading = ref(false)
const error = ref(null)
const items = ref([])
/**
 * 服务端过滤后、分页前的总数（契约 §9.3.1 信封的 `total`），不是本次取回的行数。
 */
const total = ref(0)
const keyword = ref('')
const filters = reactive({ kind: '', category: '', status: '', workspace: '' })
const busyOp = ref('')

/**
 * 业务分类清单（每个空间自己维护）：key = 分类 id、label = 分类名、count = 该分类下的算子数。
 * 由 listOperatorCategories() 现算：空间分类清单 + 算子行上的 category_id/category_name。
 */
const categories = ref([])
/** 新建/编辑表单的分类下拉：只列「所属空间」的分类，与页面筛选用的 categories 分开取。 */
const formCategories = ref([])
/** 「未分类」不是分类、取不到 id，本页用本地哨兵值来筛选它。 */
const CATEGORY_NONE_KEY = '__none__'
const uncategorizedCount = computed(() => items.value.filter((it) => !it.category_id).length)
const categoryOptions = computed(() => [
  ...categories.value,
  { key: CATEGORY_NONE_KEY, label: '未分类', count: uncategorizedCount.value },
])

const builtinCount = computed(() => items.value.filter((it) => it.kind === 'builtin').length)
const userCount = computed(() => items.value.filter((it) => it.kind !== 'builtin').length)
const publishedCount = computed(() => items.value.filter((it) => it.status === 'published').length)
const hasFilters = computed(
  () =>
    Boolean(keyword.value) ||
    Boolean(filters.kind) ||
    Boolean(filters.workspace) ||
    Boolean(filters.category) ||
    Boolean(filters.status),
)

function clearFilters() {
  // 业务空间是服务端过滤条件（其余筛选都在本地），清它要按全量重拉一次
  const hadWorkspace = Boolean(filters.workspace)
  keyword.value = ''
  filters.kind = ''
  filters.category = ''
  filters.status = ''
  filters.workspace = ''
  if (hadWorkspace) load()
}

/** 行的业务分类 id：列表项/详情直接带 `category_id`（服务端回填），为空即未分类。 */
function categoryKeyOf(row) {
  return row?.category_id ? String(row.category_id) : ''
}
/** 行上已带分类名（`category_name`），拿不到时回退分类清单，再不行才落「未分类」。 */
function categoryLabelOf(row) {
  const name = String(row?.category_name || '').trim()
  if (name) return name
  const key = categoryKeyOf(row)
  if (!key) return '未分类'
  return categories.value.find((c) => c.key === key)?.label || '未分类'
}

function onRowCommand(command, row) {
  if (command === 'test') openTest(row)
  else if (command === 'edit') openEdit(row)
  else if (command === 'category') openCategory(row)
  else if (command === 'publish') openPublish(row)
  else if (command === 'offline') doOffline(row)
  else if (command === 'delete') doDeleteOp(row)
}

const rows = computed(() => {
  const needle = keyword.value.trim().toLowerCase()
  return items.value.filter((it) => {
    if (filters.kind && it.kind !== filters.kind) return false
    if (filters.category) {
      const key = categoryKeyOf(it)
      const hit = filters.category === CATEGORY_NONE_KEY ? !key : key === filters.category
      if (!hit) return false
    }
    if (filters.status && it.status !== filters.status) return false
    if (!needle) return true
    return `${it.op || ''} ${it.name || ''}`.toLowerCase().includes(needle)
  })
})

/**
 * 列表查询参数。未选业务空间时与改动前完全一致（不传任何筛选，交给服务端默认）；
 * 选中空间时按 workspace_id 过滤：内置算子是 `ws_operator_builtin` 系统空间里的真实算子行
 * （契约 §9.3.1），所以选内置库能看到 9 个内置算子，选普通业务空间只看到该空间的自建算子。
 * 归属（kind）由服务端按行派生，这里不再固定 kind——否则选内置库会得到空列表。
 */
function operatorQuery() {
  const chosen = String(filters.workspace || '')
  if (!chosen) return compactQuery({})
  return compactQuery({ workspace_id: chosen })
}

/** 切换/清空空间：归属分栏跟着清空（内置库与业务空间各自只回自己那一类），再重拉列表与分类树。 */
function onWorkspaceChange() {
  filters.kind = ''
  load()
}

async function load() {
  loading.value = true
  error.value = null
  try {
    // 一次取到上限 200 条（大小上限由服务端约束）；超出部分不提供翻页入口。
    const data = await listOperators({ ...operatorQuery(), size: 200 })
    items.value = data.items
    total.value = data.total
    // 分类下拉：选中空间时取该空间的分类清单（含空分类），再按行上的 category_id 数算子；
    // 分类取不到只影响下拉的可选项，列表与「未分类」筛选照常——不拿它当整页失败。
    try {
      const taxonomy = await listOperatorCategories(filters.workspace, items.value)
      categories.value = Array.isArray(taxonomy?.categories) ? taxonomy.categories : []
    } catch (e) {
      categories.value = []
    }
  } catch (e) {
    error.value = errInfo(e)
    items.value = []
    total.value = 0
  } finally {
    loading.value = false
  }
}


/** 表单里的业务分类下拉：跟着「所属空间」走，空间没选就先空着 */
async function loadFormCategories() {
  const wid = String(workspaceId.value || '')
  if (!wid) {
    formCategories.value = []
    return
  }
  try {
    const { items: rows } = await listCategories(wid)
    formCategories.value = (Array.isArray(rows) ? rows : []).map((c) => ({ key: String(c.id), label: c.name }))
  } catch (e) {
    formCategories.value = []
  }
}
watch(workspaceId, () => {
  if (formVisible.value) loadFormCategories()
})

function canPublish(row) {
  return canMaintain.value && row.kind === 'user' && row.status === 'tested'
}
function canOffline(row) {
  // 契约 §9.3.1：只允许已发布版本下线。草稿/已试算版本下线后会既不能选、也不能再发布。
  return canMaintain.value && row.kind === 'user' && row.status === 'published'
}
/**
 * 「更多」里是否至少有一个可用项。
 * 内置算子（kind=builtin）没有任何菜单项，就不渲染下拉——否则点开是一个空菜单。
 * 以后若加了内置算子也能用的项，把它并进这里即可，模板不用改。
 */
/** 只有「详情」时 56 足够；出现「更多」下拉的行才需要 88，避免右侧空白或按钮被裁。 */
const opColWidth = computed(() => (rows.value.some((row) => hasMoreActions(row)) ? 150 : 96))

function hasMoreActions(row) {
  return (canMaintain.value && row.kind === 'user') || canPublish(row) || canOffline(row)
}

// ------------------------------------------------------------------ 详情
const detailVisible = ref(false)
const detailLoading = ref(false)
const detailError = ref(null)
const detail = ref(null)
const detailVersions = computed(() => (Array.isArray(detail.value?.versions) ? detail.value.versions : []))

function rowOpenDetail(row, column) {
  if (column && column.label === '操作') return
  openDetail(row)
}

async function openDetail(row) {
  detail.value = row
  detailError.value = null
  detailVisible.value = true
  await reloadDetail()
}
async function reloadDetail() {
  const op = detail.value?.op
  if (!op) return
  detailLoading.value = true
  detailError.value = null
  try {
    detail.value = await getOperator(op)
    detailVisible.value = true
  } catch (e) {
    detailError.value = errInfo(e)
  } finally {
    detailLoading.value = false
  }
}
function onDetailClosed() {
  detail.value = null
  detailError.value = null
}

// ------------------------------------------------------------------ 新建 / 编辑
const formVisible = ref(false)
const formMode = ref('create')
const formSaving = ref(false)
const formError = ref(null)
const form = reactive({
  op_name: '',
  name: '',
  base_version: '',
  category: '',
  form: 'value',
  rows_effect: 'one_to_one',
  code: '',
  params: '{}',
  doc: '',
  note: '',
})

// 入参/出参在弹窗里按行编辑（本地数组），提交时再转成后端的声明形状
// {fields:[{name,type,nullable,codec,desc,control?,options?}]}（契约 §9.3.1）：
// 类型闭集 = int/float/decimal(p,s)/string(n)/bool/date/datetime + 完整结构的 list/object；
// 入参可带 control=input|select|iselect，select/iselect 必须给静态选项，出参不接受控件。
const FIELD_TYPE_BASES = ['int', 'float', 'decimal', 'string', 'bool', 'date', 'datetime', 'list', 'object']
const TYPE_BASE_LABELS = {
  int: 'int 整数',
  float: 'float 浮点',
  decimal: 'decimal 定精度',
  string: 'string 文本',
  bool: 'bool 布尔',
  date: 'date 日期',
  datetime: 'datetime 日期时间',
  list: 'list 列表',
  object: 'object 对象',
}
const CONTROL_OPTIONS = [
  { value: 'input', label: '输入框' },
  { value: 'select', label: '下拉（限选项）' },
  { value: 'iselect', label: '下拉可输入' },
]
// 控件值 → 人话（详情只读展示用；未声明时按输入框口径）
function controlLabel(value) {
  const found = CONTROL_OPTIONS.find((c) => c.value === value)
  return found ? found.label : '输入框'
}
const inputFields = ref([])
const outputFields = ref([])

function emptyField() {
  return {
    name: '',
    desc: '',
    base: 'string',
    detail: '',
    nullable: false,
    control: 'input',
    options: [],
  }
}
// 新算子从零行开始：空声明是合法声明，不预置示例字段（契约 §9.3.1）
function defaultInputFields() {
  return []
}
function defaultOutputFields() {
  return []
}
function needsDetail(base) {
  return base === 'decimal' || base === 'string' || base === 'list' || base === 'object'
}
function detailPlaceholder(base) {
  if (base === 'decimal') return '如 18,2'
  if (base === 'string') return '长度，如 64'
  if (base === 'list') return '元素类型，如 int'
  if (base === 'object') return '成员，如 a:int,b:string'
  return '—'
}
function valuePlaceholder(base) {
  if (base === 'bool') return 'true / false'
  if (base === 'int' || base === 'float') return '数字'
  if (base === 'list' || base === 'object') return 'JSON'
  if (base === 'date') return '2026-01-31'
  if (base === 'datetime') return '2026-01-31 08:00:00'
  return '文本'
}
// 行 → 声明文本：decimal(18,2) / string(64) / list<int> / object<a:int>，其余就是基名
function composeType(row) {
  const base = String(row.base || '').trim()
  const detail = String(row.detail || '').trim()
  if (base === 'decimal') return detail ? `decimal(${detail})` : 'decimal'
  if (base === 'string') return detail ? `string(${detail})` : 'string'
  if (base === 'list') return `list<${detail || 'int'}>`
  if (base === 'object') return `object<${detail}>`
  return base
}
// 声明文本 → 行（编辑既有版本时回填）
function parseTypeText(text) {
  const raw = String(text || '').trim()
  const hit = /^([a-z]+)\s*(?:[(<]\s*([^>)]*?)\s*[>)]\s*)?$/.exec(raw)
  if (!hit) return { base: raw || 'string', detail: '' }
  return { base: hit[1], detail: hit[2] || '' }
}
function typeLabel(base) {
  return TYPE_BASE_LABELS[base] || base
}
function onBaseChange(row) {
  if (!needsDetail(row.base)) row.detail = ''
  if (row.base === 'list' || row.base === 'object') {
    row.control = 'input'
  }
}
function onControlChange(row) {
  if (row.control === 'input') row.options = []
  else if (!row.options.length) addOption(row)
}
function addOption(row) {
  if (!Array.isArray(row.options)) row.options = []
  row.options.push({ label: '', text: '' })
}
function removeOption(row, index) {
  row.options.splice(index, 1)
}
// 选项取值按字段类型解析：整数不收小数，布尔只认 true/false，结构类型收 JSON 文本
function coerceOptionValue(row, rawText, where) {
  const base = String(row.base || '')
  const raw = String(rawText ?? '').trim()
  if (base === 'int') {
    if (!/^-?\d+$/.test(raw)) throw new Error(`${where} 要是整数`)
    return Number(raw)
  }
  if (base === 'float') {
    const num = Number(raw)
    if (!raw || !Number.isFinite(num)) throw new Error(`${where} 要是数字`)
    return num
  }
  if (base === 'bool') {
    if (raw === 'true') return true
    if (raw === 'false') return false
    throw new Error(`${where} 只能是 true 或 false`)
  }
  if (base === 'list' || base === 'object') {
    try {
      return JSON.parse(raw)
    } catch (e) {
      throw new Error(`${where} 要是合法 JSON`)
    }
  }
  if (!raw) throw new Error(`${where} 不能为空`)
  return raw
}
function schemaToRows(schema) {
  return schemaFields(schema).map((field) => {
    const parsed = parseTypeText(field.type)
    return {
      name: field.name || '',
      desc: typeof field.desc === 'string' ? field.desc : '',
      base: parsed.base,
      detail: parsed.detail,
      nullable: field.nullable === true,
      codec: typeof field.codec === 'string' ? field.codec : '',
      control: CONTROL_OPTIONS.some((c) => c.value === field.control) ? field.control : 'input',
      options: Array.isArray(field.options)
        ? field.options.map((opt) => ({
            label: String(opt?.label ?? ''),
            text: opt && typeof opt.value === 'object' ? JSON.stringify(opt.value) : String(opt?.value ?? ''),
          }))
        : [],
    }
  })
}
function rowsToSchema(rows, input = true) {
  return {
    fields: rows.map((row) => {
      const field = { name: String(row.name || '').trim(), type: composeType(row) }
      const desc = String(row.desc || '').trim()
      if (desc) field.desc = desc.slice(0, 200)
      if (row.nullable === true) field.nullable = true
      if (row.codec) field.codec = row.codec
      // Canonical input declarations always state their control, including input.
      if (input) {
        field.control = row.control || 'input'
        // input 不接受 options：显式回写 input 时只带控件名
        if (row.control !== 'input') {
          field.options = (row.options || []).map((opt, index) => ({
            label: String(opt.label || '').trim(),
            value: coerceOptionValue(row, opt.text, `第 ${index + 1} 个选项`),
          }))
        }
      }
      return field
    }),
  }
}
// 空声明是合法声明（契约 §9.3.1）；这里只拦「填了但不完整」的行
function checkFields(rows, label) {
  const seen = new Set()
  rows.forEach((row, index) => {
    const name = String(row.name || '').trim()
    if (!name) throw new Error(`${label}第 ${index + 1} 行缺少名称`)
    if (seen.has(name)) throw new Error(`${label}里的字段名不能重复：${name}`)
    seen.add(name)
    if (!String(row.base || '').trim()) throw new Error(`${label}第 ${index + 1} 行缺少类型`)
    if (row.base === 'object' && !String(row.detail || '').trim()) {
      throw new Error(`${label}字段 ${name} 是对象类型，要在「精度 / 结构」里声明成员，如 a:int`)
    }
    if (!row.control || row.control === 'input') return
    if (row.base === 'list' || row.base === 'object') {
      throw new Error(`${label}字段 ${name} 是结构类型，只能用输入框，不支持下拉`)
    }
    const options = row.options || []
    if (!options.length) throw new Error(`${label}字段 ${name} 用了下拉，至少要给一个选项`)
    const seenValue = new Set()
    options.forEach((opt, oi) => {
      const shown = String(opt.label || '').trim()
      if (!shown) throw new Error(`${label}字段 ${name} 第 ${oi + 1} 个选项缺少显示名`)
      if (shown.length > 128) throw new Error(`${label}字段 ${name} 的选项显示名最多 128 个字`)
      const value = coerceOptionValue(row, opt.text, `${label}字段 ${name} 第 ${oi + 1} 个选项`)
      const key = JSON.stringify(value)
      if (seenValue.has(key)) throw new Error(`${label}字段 ${name} 的选项取值重复`)
      seenValue.add(key)
    })
  })
}
function addField(rows) {
  rows.push(emptyField())
}
function removeField(rows, index) {
  rows.splice(index, 1)
}

watch(
  () => form.form,
  (value) => {
    const allowed = FORM_EFFECTS[value] || []
    if (!allowed.includes(form.rows_effect)) form.rows_effect = allowed[0] || 'one_to_one'
  },
)

function resetForm() {
  form.op_name = ''
  form.name = ''
  form.base_version = ''
  form.category = ''
  form.form = 'value'
  form.rows_effect = 'one_to_one'
  form.code = ''
  inputFields.value = defaultInputFields()
  outputFields.value = defaultOutputFields()
  form.params = '{}'
  form.doc = ''
  form.note = ''
  formError.value = null
  formSaving.value = false
}

const CODE_TEMPLATE = 'def value(row, params):\n    # 返回要写入目标字段的标量/字典；apply 可返回 None 表示丢行\n    return row.get("name")\n'

function openCreate() {
  resetForm()
  formMode.value = 'create'
  form.code = CODE_TEMPLATE
  // 所属空间必须是普通业务空间：内置算子库是系统空间，不能往里建自建算子；
  // 页面筛选停在内置库或空值时，默认落到第一个业务空间，避免下拉显示裸 id。
  if (workspaceId.value === BUILTIN_WORKSPACE || !workspaces.value.some((w) => w.id === workspaceId.value)) {
    workspaceId.value = workspaces.value[0]?.id || ''
  }
  formVisible.value = true
  // 业务分类按空间维护：先把当前所属空间的分类拉出来，用户换空间时 watch 会再拉
  loadFormCategories()
}

const editDetail = ref(null)
async function openEdit(row) {
  busyOp.value = row.op
  try {
    const data = await getOperator(row.op)
    editDetail.value = data
    resetForm()
    formMode.value = 'edit'
    form.op_name = String(data.op || row.op).split('.').pop()
    form.name = data.name || ''
    form.base_version = data.version || ''
    form.category = categoryKeyOf(data)
    loadFormCategories()
    form.form = data.form || 'value'
    form.rows_effect = data.rows_effect || 'one_to_one'
    form.code = data.code || ''
    inputFields.value = schemaToRows(data.input_spec)
    outputFields.value = schemaToRows(data.output_spec)
    form.params = pretty(data.params || {})
    form.doc = data.doc || ''
    formVisible.value = true
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    busyOp.value = ''
  }
}

async function submitForm() {
  formError.value = null
  if (!form.op_name.trim() || !form.name.trim() || !form.code.trim()) {
    formError.value = { message: '标识、显示名、代码都必须填写', kind: 'local' }
    return
  }
  if (!String(form.doc || '').trim()) {
    formError.value = { message: '功能说明必须填写', kind: 'local' }
    return
  }
  if (formMode.value === 'create' && !String(workspaceId.value || '')) {
    formError.value = { message: '请先选择所属空间', kind: 'local' }
    return
  }
  // 分类是必填项：服务端允许空值（落 NULL），拦在界面这层，避免建出没法归组的算子。
  // 这里必须看表单自己的下拉数据源 formCategories（跟着「所属空间」加载），
  // categories 是列表页的分类计数用清单：空间未选/尚未加载时不代表没有分类（F14）
  if (!formCategories.value.length) {
    formError.value = { message: '请先在业务空间内创建分类', kind: 'local' }
    return
  }
  if (!String(form.category || '').trim()) {
    formError.value = { message: '请选择分类', kind: 'local' }
    return
  }
  // 参数声明已从表单移除：新建没有参数可带（空对象）；编辑必须原样带回后端已有的
  // params —— 否则保存一次草稿就把算子声明的参数全部清空（F14）
  const params =
    formMode.value === 'edit' && editDetail.value && editDetail.value.params
      ? editDetail.value.params
      : {}
  let inputSchema
  let outputSchema
  try {
    if (!inputFields.value.length) throw new Error('算子入参至少要有一行')
    if (!outputFields.value.length) throw new Error('算子出参至少要有一行')
    checkFields(inputFields.value, '算子入参')
    checkFields(outputFields.value, '算子出参')
    inputSchema = rowsToSchema(inputFields.value)
    outputSchema = rowsToSchema(outputFields.value, false)
  } catch (e) {
    formError.value = { message: e.message, kind: 'local' }
    return
  }
  formSaving.value = true
  try {
    if (formMode.value === 'create') {
      await createOperator({
        workspace_id: workspaceId.value || undefined,
        op_name: form.op_name.trim(),
        name: form.name.trim(),
        category_id: form.category || '',
        code: form.code,
        form: form.form,
        rows_effect: form.rows_effect,
        input_spec: inputSchema,
        output_spec: outputSchema,
        params,
        doc: form.doc || undefined,
      })
      ElMessage.success('已创建草稿，需试算后再发布')
    } else {
      await updateOperator(editDetail.value?.op || '', {
        base_version: form.base_version,
        name: form.name.trim(),
        category_id: form.category || undefined,
        code: form.code,
        form: form.form,
        rows_effect: form.rows_effect,
        input_spec: inputSchema,
        output_spec: outputSchema,
        params,
        doc: form.doc,
        note: form.note || undefined,
      })
      ElMessage.success('已保存为草稿，需重新试算')
    }
    formVisible.value = false
    await load()
    if (detailVisible.value) await reloadDetail()
  } catch (e) {
    formError.value = errInfo(e)
  } finally {
    formSaving.value = false
  }
}

// ------------------------------------------------------------------ 试算
const testVisible = ref(false)
const testDetailLoading = ref(false)
const testRunning = ref(false)
const testError = ref(null)
const testResult = ref(null)
const testOp = ref('')
const testForm = ref('value')
const testRowsEffect = ref('one_to_one')
const testVersions = ref([])
const test = reactive({
  version: '',
  sample_rows: '',
  input_spec: '',
  output_spec: '',
  expected_scalar_spec: '',
  target_field: '',
  params: '{}',
})
const testChecks = computed(() => (Array.isArray(testResult.value?.checks) ? testResult.value.checks : []))

// 试算样例按声明推一份：服务端要求声明的输入字段至少出现在一行样例里
const SAMPLE_BY_TYPE = {
  int: 1,
  integer: 1,
  float: 2.5,
  number: 2.5,
  decimal: 2.5,
  bool: true,
  boolean: true,
  string: 'a',
  date: '2026-01-01',
  datetime: '2026-01-01T00:00:00',
}

function schemaFields(schema) {
  return (Array.isArray(schema?.fields) ? schema.fields : []).filter(
    (f) => f && typeof f === 'object' && f.name,
  )
}
function prettySchema(schema) {
  return JSON.stringify(schema && typeof schema === 'object' ? schema : { fields: [] }, null, 2)
}
function sampleRows(fields) {
  if (!fields.length) return JSON.stringify([{}], null, 2)
  const row = {}
  for (const field of fields) {
    row[field.name] = SAMPLE_BY_TYPE[String(field.type || '').toLowerCase()] ?? 'a'
  }
  return JSON.stringify([row, { ...row }], null, 2)
}

function resetTest() {
  testError.value = null
  testResult.value = null
  testRunning.value = false
  testOp.value = ''
  testVersions.value = []
  loadedTestVersion.value = ''
}

/** 声明是版本内容（契约 §9.3.1），所以按版本号现取一次详情，不能沿用默认/上一个版本的声明。 */
async function loadTestVersion() {
  const data = await getOperator(testOp.value, test.version || undefined)
  testForm.value = data?.form || 'value'
  testRowsEffect.value = data?.rows_effect || 'one_to_one'
  // Detail reads and test requests use the same canonical spec keys.
  test.input_spec = prettySchema(data?.input_spec)
  test.output_spec = prettySchema(data?.output_spec)
  const outputs = schemaFields(data?.output_spec)
  test.target_field = outputs.length ? outputs[0].name : ''
  test.expected_scalar_spec = outputs.length ? JSON.stringify({ fields: [outputs[0]] }, null, 2) : ''
  test.sample_rows = sampleRows(schemaFields(data?.input_spec))
  test.params = pretty(data?.params && Object.keys(data.params).length ? data.params : {})
  loadedTestVersion.value = test.version
}

watch(
  () => test.version,
  async (value, previous) => {
    // 换版本就是换了一份声明：旧的试算结果不再适用，声明要跟着重取
    if (!testVisible.value || !value || value === previous || value === loadedTestVersion.value) return
    testError.value = null
    testResult.value = null
    testDetailLoading.value = true
    try {
      await loadTestVersion()
    } catch (e) {
      testError.value = errInfo(e)
    } finally {
      testDetailLoading.value = false
    }
  },
)

async function openTest(row, version) {
  busyOp.value = row.op
  testOp.value = row.op
  testError.value = null
  testResult.value = null
  loadedTestVersion.value = ''
  testVisible.value = true
  testDetailLoading.value = true
  try {
    const data = await getOperator(row.op)
    const versions = (Array.isArray(data?.versions) ? data.versions : []).map((v) => v.version)
    testVersions.value = versions.length ? versions : [data?.version || 'v1']
    test.version = version || data?.version || testVersions.value[0]
    loadedTestVersion.value = test.version
    await loadTestVersion()
  } catch (e) {
    testError.value = errInfo(e)
  } finally {
    testDetailLoading.value = false
    busyOp.value = ''
  }
}

/** 详情抽屉里对某个历史版本发起试算 */
function useVersion(version) {
  if (!detail.value) return
  detailVisible.value = false
  openTest({ op: detail.value.op, kind: detail.value.kind }, version)
}

async function runTest() {
  testError.value = null
  testResult.value = null
  let body
  try {
    body = {
      version: test.version,
      sample_rows: parseJson(test.sample_rows, '样例行'),
      input_spec: parseJson(test.input_spec, '输入结构'),
      output_spec: parseJson(test.output_spec, '输出结构'),
      params: parseJson(test.params || '{}', '运行参数'),
    }
    if (testForm.value === 'value') {
      body.expected_scalar_spec = parseJson(test.expected_scalar_spec, '结果类型')
      body.target_field = test.target_field || undefined
    }
  } catch (e) {
    testError.value = { message: e.message, kind: 'local' }
    return
  }
  testRunning.value = true
  try {
    const res = await testOperator(testOp.value, body)
    testResult.value = res
    ElMessage.success('试算通过，已登记报告')
    await load()
  } catch (e) {
    const info = errInfo(e)
    // 422 operator.test_failed：信封 data 里仍带 checks / test_id，照实展示
    if (info.code === 422 || e?.status === 422) {
      const data = e?.data || {}
      testResult.value = {
        ok: false,
        test_id: data.test_id || '',
        code_sha256: '',
        checks: Array.isArray(data.checks) ? data.checks : [],
        rows_out: null,
        ms: null,
      }
      testError.value = {
        message: info.message || '试算未通过，看下面的检查项',
        err: info.err,
        traceId: info.traceId,
        kind: 'http',
      }
    } else {
      testError.value = info
    }
  } finally {
    testRunning.value = false
  }
}

// ------------------------------------------------------------------ 发布
const publishVisible = ref(false)
const publishSaving = ref(false)
const publishError = ref(null)
const publishTarget = ref(null)
const publish = reactive({ version: '', test_id: '' })
const lastTest = reactive({})

function resetPublish() {
  publish.version = ''
  publish.test_id = ''
  publishError.value = null
  publishSaving.value = false
  publishTarget.value = null
}

function openPublish(row) {
  resetPublish()
  publishTarget.value = row
  publish.version = row.version || 'v1'
  publish.test_id = lastTest[`${row.op}@${row.version}`] || ''
  publishVisible.value = true
}

async function submitPublish() {
  if (!publish.version.trim() || !publish.test_id.trim()) {
    publishError.value = { message: '版本与报告编号都必须填写', kind: 'local' }
    return
  }
  publishSaving.value = true
  publishError.value = null
  try {
    const res = await publishOperator(publishTarget.value?.op || '', {
      version: publish.version.trim(),
      test_id: publish.test_id.trim(),
    })
    ElMessage.success(`已发布 ${res?.op || ''}@${res?.version || publish.version}`)
    publishVisible.value = false
    await load()
    if (detailVisible.value) await reloadDetail()
  } catch (e) {
    publishError.value = errInfo(e)
  } finally {
    publishSaving.value = false
  }
}

function publishFromTest() {
  const row = items.value.find((it) => it.op === testOp.value)
  lastTest[`${testOp.value}@${test.version}`] = testResult.value?.test_id || ''
  if (!row) return
  testVisible.value = false
  openPublish({ ...row, version: test.version })
  publish.test_id = testResult.value?.test_id || ''
}

// ------------------------------------------------------------------ 下线 / 删除
async function doOffline(row) {
  const version = row.version || 'v1'
  try {
    await ElMessageBox.confirm(
      `确认下线「${row.name || row.op}」${version}？下线后新建流程选不到它，已发布的流程照常运行。`,
      '下线算子',
      { type: 'warning', confirmButtonText: '下线', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  busyOp.value = row.op
  try {
    const res = await offlineOperator(row.op, version)
    ElMessage.success(res?.message || '已下线')
    await load()
    if (detailVisible.value) await reloadDetail()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    busyOp.value = ''
  }
}

async function doDeleteOp(row) {
  try {
    await ElMessageBox.confirm(
      // 算子名来自用户输入：不能当 HTML 渲染，否则名字里的标签/脚本会注入确认框（F12）
      `确认删除「${row.name || row.op}」的全部版本？无法恢复；被流程引用时会拒绝，请改用下线。`,
      '删除算子',
      { type: 'warning', confirmButtonText: '删除', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  busyOp.value = row.op
  try {
    await deleteOperator(row.op)
    ElMessage.success('已删除')
    if (detail.value?.op === row.op) detailVisible.value = false
    await load()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    busyOp.value = ''
  }
}

async function doDeleteVersion(version) {
  const op = detail.value?.op
  if (!op) return
  try {
    await ElMessageBox.confirm(`确认删除 ${op}@${version}？只删该版本，其它版本保留。`, '删除版本', {
      type: 'warning',
      confirmButtonText: '删除',
      cancelButtonText: '取消',
    })
  } catch (e) {
    return
  }
  busyOp.value = op
  try {
    await deleteOperator(op, version)
    ElMessage.success(`已删除 ${version}`)
    await load()
    await reloadDetail()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    busyOp.value = ''
  }
}

// ------------------------------------------------------------------ 改分类
const categoryVisible = ref(false)
const categorySaving = ref(false)
const categoryError = ref(null)
const categoryTarget = ref(null)
/** 改分类的并发基线：算子头的 revision（列表项不带它，打开对话框时现取）。 */
const categoryBaseline = ref(0)
const categoryForm = reactive({ category: '' })

function resetCategory() {
  categoryForm.category = ''
  categoryError.value = null
  categorySaving.value = false
  categoryTarget.value = null
  categoryBaseline.value = 0
}

async function openCategory(row) {
  // 内置算子的业务分类随平台发布固定（服务端回 403 operator.forbidden），页面不给入口
  if (!canMaintain.value || row?.kind !== 'user') return
  resetCategory()
  categoryTarget.value = row
  categoryForm.category = categoryKeyOf(row)
  categoryVisible.value = true
  // 基线取不到就留 0：提交时提示刷新，不拿「没有基线」的写去覆盖别人的改动
  try {
    const data = await getOperator(row.op)
    categoryBaseline.value = Number(data?.revision) || 0
    categoryForm.category = categoryKeyOf(data) || categoryForm.category
  } catch (e) {
    categoryBaseline.value = 0
  }
}

async function submitCategory() {
  const op = categoryTarget.value?.op
  if (!op) return
  if (!categoryBaseline.value) {
    categoryError.value = { message: '读不到这个算子的当前记录版本，请刷新页面后重新打开再改。' }
    return
  }
  categorySaving.value = true
  categoryError.value = null
  try {
    // 空字符串 = 未分类，不是「不改」；要改分类就必须显式提交。
    await setOperatorCategory(op, categoryForm.category || '', { revision: categoryBaseline.value })
    ElMessage.success('业务分类已更新')
    categoryVisible.value = false
    await load()
  } catch (e) {
    categoryError.value = errInfo(e)
  } finally {
    categorySaving.value = false
  }
}

onMounted(load)
</script>

<style scoped>
.kind-tabs {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  padding: 10px 14px 0;
}
.kind-tabs .tab-count {
  margin-left: 2px;
  font-variant-numeric: tabular-nums;
  opacity: 0.75;
}
.kind-tabs .kind-hint { line-height: 1.5; }
/* 新建/编辑弹窗里的入参/出参表：表格占满整行，下面接「增加一行」 */
.field-table { width: 100%; }
.field-table .add-field { margin-top: 6px; }
/* 下拉控件的静态选项编辑器（表格单元里的 popover） */
.opt-row { display: flex; align-items: center; gap: 6px; margin-top: 6px; }
.opt-hint { margin-bottom: 6px; }
.opt-add { margin-top: 8px; }
.filters { flex-wrap: wrap; }
.filters .sel { width: 132px; }
.filters .sel.sel-wide { width: 172px; }
.inline-btn { margin-left: 8px; padding: 0; }
.row-actions :deep(.el-button + .el-button) { margin-left: 0; }
.doc-line {
  margin: 14px 0 4px;
  font-size: 13px;
  color: var(--dfc-text-2);
  line-height: 1.6;
  white-space: pre-wrap;
}
.drawer-body { padding: 0 4px 16px; }
.test-body { padding: 0 2px 4px; }
.section-label.mt16 { margin-top: 20px; }
.param-table {
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  overflow: hidden;
}
.param-row {
  display: grid;
  grid-template-columns: 200px minmax(0, 1fr);
  gap: 12px;
  padding: 8px 12px;
  border-top: 1px solid var(--dfc-line);
  font-size: 12.5px;
}
.param-row:first-child { border-top: 0; }
.param-head {
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
  font-size: 11.5px;
}
.code-pre {
  margin: 8px 0 0;
  padding: 12px 14px;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-xs);
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
  line-height: 1.6;
  white-space: pre-wrap;
  word-break: break-all;
  max-height: 320px;
  overflow: auto;
}
.mono-input :deep(textarea) {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
}
.empty-box.compact { padding: 24px 12px; }
.small { font-size: 12px; }
.mb12 { margin-bottom: 12px; }
</style>
