<!--
  数据字典（人工数据字典）——契约 §9.10

  · 列表 `GET /resources`（query: workspace_id / category_id / source_kind / q / page / size）
  · 详情 `GET /resources/{rid}`（头部 + draft_revision + row_count + schema + unique_key）
    · 刷新回执：单条 `GET /resources/{rid}?refresh_id=`；分页 `GET /resources/{rid}?view=refreshes&page&size`（二者互斥）
  · 改来源与刷新计划 `PUT /resources/{rid}` + `If-Match` 当前 etag，body 带 `expected_source_revision`（详情里的来源版本号）；
    来源/结构/计划任一改动都要带它，有刷新未结束或有别人先改过时服务端拒绝
  · 删除 `DELETE /resources/{rid}` + `If-Match`：已启用定时刷新 / 有刷新未结束 / 仍被别的版本引用 / 草稿还有未发布行时 409，
    拒绝文案由服务端给中文，页面原样展示
  · 草稿 `GET|PUT /resources/{rid}/draft`、行 `GET|POST /draft/rows`、`PATCH|DELETE /draft/rows/{row_id}`
  · `POST /draft/validate`（只出报告不发布）、`POST /publish`（需 expected_draft_revision）
  · 版本 `GET /versions`、内容 `GET /versions/{vid}/rows`
  · 文件导入 `POST /draft/import`（multipart: file + options{format csv|xlsx, sheet?, expected_draft_revision, mode,
    confirm_replace, column_mapping{文件列名→字段标识}}）
  · 文件导出 `GET /draft/export?format=csv|xlsx`（附件下载，整份导出，**不接受 cursor/limit**）；
    `format=json` 走信封 JSON，可带 `cursor`/`limit` 翻页 —— 整份导出超出上限时改用它

  三条硬约束（来自服务层，不在页面里绕开）：
  1. 一切内容编辑走**草稿**，发布才产生不可变版本；详情页的 `schema`/`unique_key` 是草稿口径。
  2. `schema`/`unique_key`/`cells` 的类型与键只能由服务端 `normalize_*` 判定，页面只做 JSON 收集，
     校验错误一律按 `dictionary.validation_failed` 的 `data.errors` 原样展示（不回显客户值以外的东西）。
  3. 幂等：产生实体的 POST（建字典 / 加行 / 发布）走 `api.action`，自动带 `Idempotency-Key`。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">数据字典</div>
        <p class="page-desc">维护数据字典，发布后生成不可变版本。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" @click="load">刷新</el-button>
        <el-button v-if="canWrite" size="small" type="primary" @click="openCreate">新建字典</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" retryable @retry="load" />

    <el-alert
      v-if="!canWrite"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="当前账号没有「数据源 / 新建·修改连接」权限，只能查看。"
    />

    <!-- 单栏：业务空间与业务分类都在清单的筛选行里选，本页不提供建分类入口 -->
    <div class="layout-stack">
      <ErrorAlert v-if="wsError" :error="wsError" retryable class="mt8" @retry="reloadWorkspaces" />
      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot"></span>字典列表</div>
          <span class="dim small">共 {{ fmtInt(total) }} 个</span>
        </div>

        <div class="filters">
          <el-select
            v-model="workspacePick"
            class="sel ws-sel"
            size="small"
            :title="workspace ? workspace.name : '选择业务空间'"
          >
            <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
          </el-select>
          <el-select
            v-model="categoryPick"
            class="sel fol-sel"
            size="small"
            :loading="categoriesLoading"
            filterable
            clearable
            placeholder="全部业务分类"
            title="业务分类在业务空间里创建；这里只用来筛选这一页的字典"
          >
            <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
              <span>{{ c.name }}</span>
              <span v-if="c.shared" class="dim small">（共享）</span>
            </el-option>
          </el-select>
          <el-input
            v-model="filters.q"
            class="text"
            placeholder="按名称或 ID 搜索"
            clearable
            size="small"
            @keyup.enter="reloadFromFirstPage"
            @clear="reloadFromFirstPage"
          />
          <el-select v-model="filters.sort" class="sel sort-sel" size="small" @change="reloadFromFirstPage">
            <el-option label="按创建时间" value="created_at" />
            <el-option label="按名称" value="name" />
          </el-select>
          <el-select v-model="filters.order" class="sel order-sel" size="small" @change="reloadFromFirstPage">
            <el-option label="降序" value="desc" />
            <el-option label="升序" value="asc" />
          </el-select>
          <el-button size="small" type="primary" :loading="loading" @click="reloadFromFirstPage">查询</el-button>
          <el-button v-if="hasFilters" size="small" text @click="clearFilters">清除筛选</el-button>
          <span class="grow"></span>
          <span v-if="categoriesError" class="warn-text small">业务分类没能加载，可点「刷新」重试</span>
          <span class="dim small nowrap">
            {{ workspace ? workspace.name : '未选择业务空间' }} · 第 {{ page }} / {{ pageCount }} 页
          </span>
        </div>

        <div class="card-body flush">
          <div class="table-scroll">
            <el-table class="dfc-list-table" v-loading="loading" :data="rows" size="small">
              <el-table-column label="名称" min-width="200">
                <template #default="{ row }">
                  <a class="link cell-main ellipsis" @click="openDetail(row)">{{ row.name || '—' }}</a>
                  <div class="cell-sub mono ellipsis">{{ row.id || '—' }}</div>
                </template>
              </el-table-column>
              <el-table-column label="归属" width="150">
                <template #default="{ row }">
                  <div class="cell-main ellipsis">{{ workspaceName(row.workspace_id) }}</div>
                  <div class="cell-sub ellipsis">{{ categoryText(row) }}</div>
                </template>
              </el-table-column>
              <el-table-column label="来源" width="104" class-name="col-secondary" header-class-name="col-secondary">
                <template #default="{ row }">
                  <span class="small">{{ kindText(row.source_kind) }}</span>
                </template>
              </el-table-column>
              <el-table-column label="草稿修订" width="104" align="right" class-name="col-secondary" header-class-name="col-secondary">
                <template #default="{ row }">
                  <span class="mono">{{ row.draft_revision == null ? '—' : fmtInt(row.draft_revision) }}</span>
                </template>
              </el-table-column>
              <el-table-column label="发布状态" width="176">
                <template #default="{ row }">
                  <div class="flex items-center gap8">
                    <span v-if="row.current_version_id" class="pill ok"><i class="dot-sm"></i>已发布</span>
                    <span v-else class="pill"><i class="dot-sm"></i>未发布</span>
                  </div>
                  <div class="cell-sub mono ellipsis">{{ row.current_version_id || '—' }}</div>
                </template>
              </el-table-column>
              <el-table-column label="操作" width="128" align="right" fixed="right">
                <template #default="{ row }">
                  <div class="row-actions">
                    <el-button link size="small" type="primary" @click="openDetail(row)">查看</el-button>
                    <el-button
                      link
                      size="small"
                      :disabled="!workspaceId || !categoryOptions.length"
                      title="移动到业务分类"
                      @click="openMove(row)"
                    >移动</el-button>
                    <el-button
                      link
                      size="small"
                      type="danger"
                      :disabled="!canWrite"
                      :loading="deletingId === row.id"
                      title="删除这个资源"
                      @click="removeResource(row)"
                    >删除</el-button>
                  </div>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box table-empty">
                  <div class="empty-icon"><el-icon><Document /></el-icon></div>
                  <template v-if="hasFilters">
                    <div class="empty-title">没有符合筛选条件的字典</div>
                    <div class="empty-desc">当前业务空间与业务分类下没有匹配的字典，换个分类或关键字再试。</div>
                    <div class="empty-actions">
                      <el-button size="small" @click="clearFilters">清除筛选</el-button>
                    </div>
                  </template>
                  <template v-else>
                    <div class="empty-title">还没有字典</div>
                    <div class="empty-desc">先在筛选行里选好业务空间与业务分类，再点「新建字典」；人工字典的内容在草稿里填，受控文件与只读查询类资源的内容来自数据源。</div>
                    <div v-if="canWrite" class="empty-actions">
                      <el-button size="small" type="primary" @click="openCreate">新建字典</el-button>
                    </div>
                  </template>
                </div>
              </template>
            </el-table>
          </div>
          <div class="table-foot">
            <span class="dim small">业务分类只在空间内分组，不产生权限；同一空间内移动不改变字典内容与已发布版本。</span>
            <el-pagination
              v-model:current-page="page"
              :page-size="filters.size"
              :total="total"
              layout="prev, pager, next"
              background
              size="small"
              @current-change="load"
            />
          </div>
        </div>
      </div>
    </div>
    <!-- /layout-stack -->

    <!-- §9.9.2 资产归位：POST /assets/move（目标业务分类必填） -->
    <el-dialog v-model="moveVisible" title="移动到业务分类" width="460px">
      <div class="dim small mb12">
        目标空间：{{ workspace?.name || '（未选择）' }} · 资产：{{ movingRow?.name || movingRow?.id || '—' }}
        <span class="mono">（当前分类 {{ categoryText(movingRow) }}）</span>
      </div>
      <el-select v-model="moveTarget" placeholder="选择目标业务分类" style="width: 100%">
        <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
          <span>{{ c.name }}</span>
          <span v-if="c.shared" class="dim small">（共享）</span>
        </el-option>
      </el-select>
      <div class="dim small mt8">
        只能移到同一空间下的其他业务分类；提交时会核对资产的修订号，字典仍被引用时会拒绝。
      </div>
      <template #footer>
        <el-button size="small" @click="moveVisible = false">取消</el-button>
        <el-button size="small" type="primary" :disabled="!moveTarget" :loading="moveSaving" @click="confirmMove">
          确认移动
        </el-button>
      </template>
    </el-dialog>

    <!-- 新建字典：上传 CSV/XLSX，服务端解析列与类型后直接生成字段与唯一键 -->
    <el-dialog v-model="formVisible" title="新建字典" width="720px" @closed="resetForm">
      <ErrorAlert v-if="formError" :error="formError" class="mb12" />
      <el-form :model="form" label-width="96px" size="small">
        <div class="form-grid-2">
          <el-form-item label="业务空间" required label-position="top">
            <el-select
              v-model="form.workspace_id"
              placeholder="选择业务空间"
              style="width: 100%"
              @change="onFormWorkspaceChange"
            >
              <el-option v-for="w in workspaces" :key="w.id" :label="`${w.name}（${w.id}）`" :value="w.id" />
            </el-select>
          </el-form-item>
          <el-form-item label="业务分类" required label-position="top">
            <el-select
              v-model="form.category_id"
              placeholder="选择业务分类"
              style="width: 100%"
              filterable
              :loading="formCategoriesLoading"
              :disabled="!form.workspace_id"
            >
              <el-option v-for="c in formCategoryOptions" :key="c.id" :label="c.name" :value="c.id">
                <span>{{ c.name }}</span>
                <span v-if="c.shared" class="dim small">（共享）</span>
              </el-option>
            </el-select>
            <div v-if="form.workspace_id && !formCategoriesLoading && !formCategoryOptions.length" class="dim small mt8">
              这个业务空间还没有业务分类，请先在「业务空间」里建一个。
            </div>
          </el-form-item>
        </div>
        <el-form-item label="名称" required>
          <el-input v-model="form.name" maxlength="128" show-word-limit placeholder="例如 客户等级字典" />
        </el-form-item>
        <el-form-item label="备注">
          <el-input v-model="form.remark" type="textarea" :rows="2" maxlength="500" show-word-limit />
        </el-form-item>
        <el-form-item label="上传文件" required>
          <el-upload
            v-model:file-list="formFileList"
            drag
            :auto-upload="false"
            :limit="1"
            accept=".csv,.xlsx"
            :on-change="onFormFile"
            :on-remove="onFormFileRemove"
            style="width: 100%"
          >
            <div class="upload-inner">
              <div class="upload-title">把 CSV / XLSX 文件拖到这里，或点此选择</div>
              <div class="dim small">第一行是表头；不超过 8MB / 1 万行 / 200 列，支持 UTF-8 与带 BOM 的中文表头。</div>
            </div>
          </el-upload>
          <div class="dim small mt8">
            服务端按文件内容推导字段类型（整数 / 小数 / 布尔 / 日期 / 时间 / 文本）和唯一键；创建后可在详情里继续补行、发布。
          </div>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="formVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="formSaving" @click="save">创建</el-button>
      </template>
    </el-dialog>

    <!-- 详情 / 草稿 -->
    <el-drawer v-model="detailVisible" size="70%" :title="detail ? `字典：${detail.name}` : '字典'" @closed="resetDetail">
      <div v-loading="detailLoading">
        <ErrorAlert v-if="detailError" :error="detailError" retryable @retry="loadDetail" />

        <template v-if="detail">
          <div class="stat-grid cols-4 detail-stats">
            <div class="stat">
              <div class="stat-label">业务空间</div>
              <div class="stat-value">{{ workspaceName(detail.workspace_id) }}</div>
              <div class="stat-foot mono ellipsis">{{ detail.workspace_id }}</div>
            </div>
            <div class="stat">
              <div class="stat-label">草稿修订</div>
              <div class="stat-value">{{ fmtInt(detail.draft_revision) }}</div>
              <div class="stat-foot">共 {{ fmtInt(detail.row_count) }} 行</div>
            </div>
            <div class="stat">
              <div class="stat-label">发布状态</div>
              <div class="stat-value" :class="{ warn: !detail.current_version_id }">
                {{ detail.current_version_id ? '已发布' : '未发布' }}
              </div>
              <div class="stat-foot mono ellipsis">{{ detail.current_version_id || '—' }}</div>
            </div>
            <div class="stat">
              <div class="stat-label">资源版本</div>
              <div class="stat-value">{{ fmtInt(detail.revision) }}</div>
              <div class="stat-foot mono ellipsis">内容指纹 {{ detail.etag || '—' }}</div>
            </div>
          </div>

          <div class="card mt16">
            <div class="card-head">
              <div class="card-title"><span class="dot"></span>字段结构</div>
              <span class="dim small">
                codec_version {{ dash(detail.codec_version) }} · 唯一键 <span class="mono">{{ uniqueKeyText }}</span>
              </span>
            </div>
            <div class="card-body flush">
              <div class="table-scroll">
                <el-table class="dfc-list-table" :data="schemaFields" size="small">
                  <el-table-column prop="field_id" label="字段 ID" width="130">
                    <template #default="{ row }"><span class="mono">{{ row.field_id }}</span></template>
                  </el-table-column>
                  <el-table-column prop="name" label="名称" min-width="140" />
                  <el-table-column prop="type" label="类型" width="112" />
                  <el-table-column label="可空" width="76">
                    <template #default="{ row }">{{ row.nullable ? '是' : '否' }}</template>
                  </el-table-column>
                  <el-table-column label="默认值" min-width="140">
                    <template #default="{ row }">
                      <span v-if="row.default && row.default.present" class="mono">{{ cellText(row.default.value) }}</span>
                      <span v-else class="dim">无</span>
                    </template>
                  </el-table-column>
                  <el-table-column label="说明" min-width="150">
                    <template #default="{ row }"><span class="dim">{{ row.desc || '—' }}</span></template>
                  </el-table-column>
                  <template #empty>
                    <div class="empty-box table-empty">
                      <div class="empty-title">草稿还没有字段结构</div>
                      <div class="empty-desc">还没有结构定义：先补上字段与唯一键，保存后会校验，通过即可发布。</div>
                    </div>
                  </template>
                </el-table>
              </div>
            </div>
          </div>

          <div class="card mt16">
            <div class="card-head">
              <div class="card-title"><span class="dot"></span>来源与刷新计划</div>
              <div class="flex gap8 items-center">
                <span class="dim small">
                  来源版本
                  <span class="mono">{{ detail.source_revision == null ? '—' : fmtInt(detail.source_revision) }}</span>
                </span>
                <el-button v-if="canWrite && !isManualDetail" size="small" @click="openSource">改来源与刷新计划</el-button>
              </div>
            </div>
            <div class="card-body">
              <div v-if="isManualDetail" class="dim small">
                这是人工字典：数据由人在草稿里维护，没有数据源来源，也没有定时刷新。
                类型在创建时确定，之后不能改；要按计划从文件或查询结果取数，请另建一个对应类型的资源。
              </div>
              <template v-else>
                <div class="source-grid">
                  <div>
                    <div class="dim small">资源类型</div>
                    <div>{{ kindText(detail.source_kind) }}</div>
                  </div>
                  <div>
                    <div class="dim small">数据源</div>
                    <div class="mono ellipsis">{{ detail.source?.datasource_id || '—' }}</div>
                  </div>
                  <div v-if="detail.source_kind === 'upload'">
                    <div class="dim small">文件输入</div>
                    <div class="mono ellipsis">{{ detail.source?.input_id || '—' }}</div>
                  </div>
                  <div>
                    <div class="dim small">定时刷新</div>
                    <div class="small">{{ scheduleText(detail.refresh_schedule) }}</div>
                  </div>
                  <div v-if="detail.source_kind === 'query'" class="span2">
                    <div class="dim small">取数语句</div>
                    <div class="mono sql-text">{{ detail.source?.sql || '—' }}</div>
                  </div>
                </div>
                <div class="dim small mt8">
                  资源类型创建后不能改：它决定这份资源怎么取数，换类型等于换一份资源。
                </div>
              </template>
            </div>
          </div>

          <div class="card mt16">
            <div class="card-head">
              <div class="card-title">
                <span class="dot"></span>草稿行
                <span v-if="schemaFields.length > 5" class="card-sub">表格只显示前 5 个字段</span>
              </div>
              <div class="flex gap8 items-center">
                <el-button v-if="canWrite" size="small" @click="validateDraft" :loading="validating">校验</el-button>
                <el-button v-if="canWrite" size="small" @click="openAddRows">加行</el-button>
                <el-button v-if="canWrite" size="small" @click="openImport">导入文件</el-button>
                <el-dropdown v-if="canWrite" trigger="click" @command="exportDraft">
                  <el-button size="small" :loading="exporting">
                    导出文件
                  </el-button>
                  <template #dropdown>
                    <el-dropdown-menu>
                      <el-dropdown-item command="csv">导出 CSV（整份）</el-dropdown-item>
                      <el-dropdown-item command="xlsx">导出 XLSX（整份）</el-dropdown-item>
                      <el-dropdown-item command="json" divided>导出 JSON（可翻页）</el-dropdown-item>
                    </el-dropdown-menu>
                  </template>
                </el-dropdown>
                <el-button v-if="canWrite" size="small" type="primary" @click="publish" :loading="publishing">
                  发布
                </el-button>
              </div>
            </div>

            <div v-if="rowsError || validateReport" class="card-body tight">
              <ErrorAlert v-if="rowsError" :error="rowsError" retryable @retry="loadRows" class="mb12" />
              <el-alert
                v-if="validateReport"
                class="mb12"
                :type="validateReport.ok ? 'success' : 'warning'"
                :closable="true"
                show-icon
                :title="validateReport.ok ? '校验通过（尚未发布）' : '校验未通过'"
              >
                <div v-for="(e, i) in validateErrors" :key="i" class="small">
                  {{ validateErrorText(e) }}
                </div>
                <div v-if="validateMore" class="small dim">
                  报告只列出前 200 条，请先修正这些再重新校验。
                </div>
                <div v-if="!validateErrors.length" class="small">
                  草稿修订 {{ fmtInt(validateReport.draft_revision) }} · 内容指纹
                  <span class="mono">{{ validateReport.content_hash || '—' }}</span>
                </div>
              </el-alert>
            </div>

            <div class="card-body flush">
              <div class="table-scroll">
                <el-table class="dfc-list-table" v-loading="rowsLoading" :data="draftRows" size="small">
                  <el-table-column label="行 ID" width="140">
                    <template #default="{ row }"><span class="mono ellipsis">{{ row.row_id }}</span></template>
                  </el-table-column>
                  <el-table-column
                    v-for="f in schemaFields.slice(0, 5)"
                    :key="f.field_id"
                    :label="f.name || f.field_id"
                    min-width="130"
                  >
                    <template #default="{ row }">
                      <span :class="{ dim: row.cells?.[f.field_id] === null }">
                        {{ cellText(row.cells?.[f.field_id]) }}
                      </span>
                    </template>
                  </el-table-column>
                  <el-table-column label="版本" width="76" align="right">
                    <template #default="{ row }"><span class="mono">{{ fmtInt(row.row_revision) }}</span></template>
                  </el-table-column>
                  <el-table-column v-if="canWrite" label="操作" width="76" align="right">
                    <template #default="{ row }">
                      <el-button size="small" link type="danger" @click="removeRow(row)">删除</el-button>
                    </template>
                  </el-table-column>
                  <template #empty>
                    <div class="empty-box table-empty">
                      <div class="empty-title">草稿还没有数据行</div>
                      <div class="empty-desc">用「加行」提交 1..200 行 JSON；字段校验在服务端完成。</div>
                      <div v-if="canWrite" class="empty-actions">
                        <el-button size="small" @click="openAddRows">加行</el-button>
                      </div>
                    </div>
                  </template>
                </el-table>
              </div>
              <div class="table-foot">
                <span class="dim small">
                  本页 {{ draftRows.length }} 行 · 草稿共 {{ fmtInt(draftRowTotal) }} 行
                </span>
                <el-button size="small" :disabled="!hasMore" @click="loadMoreRows">加载更多</el-button>
              </div>
            </div>
          </div>

          <div class="card mt16">
            <div class="card-head">
              <div class="card-title"><span class="dot"></span>已发布版本</div>
              <span class="dim small">共 {{ fmtInt(versionTotal) }} 个 · 内容不可变</span>
            </div>
            <div class="card-body flush">
              <div class="table-scroll">
                <el-table class="dfc-list-table" v-loading="versionsLoading" :data="versions" size="small">
                  <el-table-column label="版本" width="104">
                    <template #default="{ row }">
                      <a class="link mono" @click="openVersion(row)">v{{ row.version_no }}</a>
                    </template>
                  </el-table-column>
                  <el-table-column label="行数" width="96" align="right">
                    <template #default="{ row }"><span class="mono">{{ fmtInt(row.row_count) }}</span></template>
                  </el-table-column>
                  <el-table-column label="大小" width="110" align="right">
                    <template #default="{ row }"><span class="mono">{{ fmtBytes(row.size) }}</span></template>
                  </el-table-column>
                  <el-table-column label="发布时间" min-width="170">
                    <template #default="{ row }"><span class="mono small">{{ dash(row.published_at) }}</span></template>
                  </el-table-column>
                  <el-table-column label="内容摘要" min-width="200">
                    <template #default="{ row }"><span class="mono small dim ellipsis">{{ row.sha256 || '—' }}</span></template>
                  </el-table-column>
                  <template #empty>
                    <div class="empty-box table-empty">
                      <div class="empty-title">还没有发布版本</div>
                      <div class="empty-desc">草稿校验通过后点「发布」，才会生成不可变版本。</div>
                    </div>
                  </template>
                </el-table>
              </div>
            </div>
          </div>

          <div class="card mt16">
            <div class="card-head">
              <div class="card-title"><span class="dot"></span>刷新记录</div>
              <span class="dim small">共 {{ fmtInt(refreshTotal) }} 次 · 最近的在前</span>
            </div>
            <div v-if="isManualDetail" class="card-body tight">
              <div class="dim small">
                人工字典不会自动刷新，所以没有刷新记录。需要按计划从数据源取数，请另建「受控文件」或「只读查询」类型的资源。
              </div>
            </div>
            <template v-else>
              <div v-if="detail.active_refresh_id" class="card-body tight">
                <el-alert
                  type="warning"
                  :closable="false"
                  show-icon
                  title="有一轮刷新还没结束"
                  description="这一轮结束前不能改来源或删除资源。"
                />
              </div>
              <div v-if="refreshError" class="card-body tight">
                <ErrorAlert :error="refreshError" retryable @retry="loadRefreshes(refreshPage)" />
              </div>
              <div class="card-body flush">
                <div class="table-scroll">
                  <el-table class="dfc-list-table" v-loading="refreshLoading" :data="refreshRows" size="small">
                    <el-table-column label="触发方式" width="96">
                      <template #default="{ row }">{{ triggerText(row.trigger) }}</template>
                    </el-table-column>
                    <el-table-column label="状态" width="96">
                      <template #default="{ row }">
                        <span class="pill" :class="stateTone(row.state)"><i class="dot-sm"></i>{{ stateText(row.state) }}</span>
                      </template>
                    </el-table-column>
                    <el-table-column label="结果与原因" min-width="220">
                      <template #default="{ row }"><span class="small">{{ receiptNote(row) }}</span></template>
                    </el-table-column>
                    <el-table-column label="受理时间" width="168">
                      <template #default="{ row }"><span class="mono small">{{ dash(row.created_at) }}</span></template>
                    </el-table-column>
                    <el-table-column label="结束时间" width="168">
                      <template #default="{ row }"><span class="mono small">{{ dash(row.finished_at) }}</span></template>
                    </el-table-column>
                    <el-table-column label="操作" width="72" align="right">
                      <template #default="{ row }">
                        <el-button link size="small" type="primary" @click="openReceipt(row)">明细</el-button>
                      </template>
                    </el-table-column>
                    <template #empty>
                      <div class="empty-box table-empty">
                        <div class="empty-title">还没有刷新记录</div>
                        <div class="empty-desc">
                          这个资源还没有刷新过。手工刷新或到点自动刷新之后，这里会出现一条记录，写明触发方式、状态和结果。
                        </div>
                      </div>
                    </template>
                  </el-table>
                </div>
                <div class="table-foot">
                  <span class="dim small">
                    第 {{ refreshPage }} / {{ refreshPageCount }} 页 · 共 {{ fmtInt(refreshTotal) }} 次
                  </span>
                  <el-pagination
                    v-model:current-page="refreshPage"
                    :page-size="refreshSize"
                    :total="refreshTotal"
                    layout="prev, pager, next"
                    background
                    size="small"
                    @current-change="loadRefreshes"
                  />
                </div>
              </div>
            </template>
          </div>
        </template>
      </div>
    </el-drawer>

    <!-- 加行 -->
    <el-dialog v-model="addVisible" title="新增草稿行" width="720px" @closed="addError = null">
      <ErrorAlert v-if="addError" :error="addError" class="mb12" />
      <div class="dim small mb12">
        提交形状 <span class="mono">{ "rows": [ { "cells": { "&lt;列 ID&gt;": 值 } } ] }</span>，
        单批 1..200 行；字段校验与类型转换全部在服务端完成。
      </div>
      <el-input v-model="addText" type="textarea" :rows="10" class="mono-input" />
      <template #footer>
        <el-button size="small" @click="addVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="addSaving" @click="submitRows">提交</el-button>
      </template>
    </el-dialog>

    <!-- 文件导入（CSV / XLSX）：契约 §9.10.2 multipart，file + options -->
    <el-dialog v-model="importVisible" title="从文件导入草稿" width="640px" @closed="resetImport">
      <ErrorAlert v-if="importError" :error="importError" class="mb12" />
      <div class="dim small mb12">
        选择 CSV 或 XLSX 文件，导入后整批写入草稿；字段校验全部在服务端完成，失败整批不写入。
        单次最多 10000 行、文件不超过 8 兆字节。表头写成字段名称或字段标识时，页面会按本资源的字段自动给出下面的列对应关系。
      </div>
      <el-form label-width="120px" label-position="left">
        <el-form-item label="文件">
          <input ref="importFileRef" type="file" accept=".csv,.xlsx" @change="onImportFileChange" />
        </el-form-item>
        <el-form-item v-if="importFormat === 'xlsx'" label="工作表">
          <el-input v-model="importSheet" placeholder="留空表示读第一张工作表" clearable />
          <div class="dim small mt8">工作簿里有多张工作表时，写下要读的那张的标签名；写错会导入失败并提示找不到。</div>
        </el-form-item>
        <el-form-item label="写入方式">
          <el-radio-group v-model="importMode" size="small">
            <el-radio-button value="append">追加到现有草稿</el-radio-button>
            <el-radio-button value="replace">整表替换</el-radio-button>
          </el-radio-group>
        </el-form-item>
        <el-form-item v-if="importMode === 'replace'" label="确认替换">
          <el-checkbox v-model="importConfirmReplace">我确认清空现有草稿行（已发布版本不受影响）</el-checkbox>
        </el-form-item>
      </el-form>
      <div class="map-head">
        <div>
          <div class="map-title">列对应关系</div>
          <div class="dim small">
            左边写文件里的列名（表头文字），右边选本资源的字段。默认已按字段名称和字段标识填好，可以逐条改。
          </div>
        </div>
        <div class="flex gap8">
          <el-button size="small" @click="resetImportMapping">恢复自动对应</el-button>
          <el-button size="small" @click="addImportMapping">加一行</el-button>
        </div>
      </div>
      <div class="map-list">
        <div v-for="(m, i) in importMapping" :key="i" class="map-row">
          <el-input v-model="m.from" size="small" class="map-from" placeholder="文件里的列名" />
          <span class="dim">→</span>
          <el-select v-model="m.to" size="small" filterable class="map-to" placeholder="本资源的字段">
            <el-option
              v-for="f in schemaFields"
              :key="f.field_id"
              :label="`${f.name || f.field_id}（${f.field_id}）`"
              :value="f.field_id"
            />
          </el-select>
          <el-button link size="small" type="danger" @click="removeImportMapping(i)">删除</el-button>
        </div>
        <div v-if="!importMapping.length" class="dim small">
          还没有列对应关系：本资源还没有字段结构，或你把它清空了。先补上字段结构，或点「加一行」手工写。
        </div>
      </div>
      <template #footer>
        <el-button size="small" @click="importVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="importing" @click="submitImport">开始导入</el-button>
      </template>
    </el-dialog>

    <!-- 版本内容 -->
    <el-dialog v-model="versionVisible" :title="versionTitle" width="820px" @closed="versionError = null">
      <ErrorAlert v-if="versionError" :error="versionError" retryable @retry="loadVersionRows" />
      <div v-loading="versionLoading">
        <div class="dim small mb12">
          该版本内容不可变；共 {{ fmtInt(versionRowTotal) }} 行，本页 {{ versionRows.length }} 行<span
            v-if="versionColumns.length > 6"
          > · 仅显示前 6 列</span>。
        </div>
        <div class="table-scroll">
          <el-table class="dfc-list-table" :data="versionRows" size="small" max-height="440">
            <el-table-column
              v-for="(c, i) in versionColumns.slice(0, 6)"
              :key="c.field_id || i"
              :label="c.name || c.field_id || `列${i + 1}`"
              min-width="120"
            >
              <template #default="{ row }">
                <span :class="{ dim: cellOf(row, i) === null }">{{ cellText(cellOf(row, i)) }}</span>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box table-empty">
                <div class="empty-title">该版本没有数据行</div>
                <div class="empty-desc">发布时草稿为空，或服务端未返回行数据。</div>
              </div>
            </template>
          </el-table>
        </div>
        <div class="flex between items-center mt16">
          <span class="dim small">已加载 {{ versionRows.length }} 行</span>
          <el-button size="small" :disabled="!versionHasMore" @click="loadMoreVersionRows">加载更多</el-button>
        </div>
      </div>
    </el-dialog>

    <!-- 改来源与刷新计划（契约 §9.10：PUT /resources/{rid} + If-Match 当前版本 + expected_source_revision） -->
    <el-dialog v-model="sourceVisible" title="改来源与刷新计划" width="720px" @closed="resetSource">
      <ErrorAlert v-if="sourceError" :error="sourceError" class="mb12" />
      <el-divider content-position="left">
        <span class="small">这份资源</span>
      </el-divider>
      <el-form label-width="120px" size="small">
        <el-form-item label="资源类型">
          <el-input :model-value="kindText(sourceKind)" disabled />
          <div class="dim small mt8">
            类型创建后不能改：它决定这份资源怎么取数（人工填写 / 读某次上传的文件 / 执行只读查询），
            换类型等于换一份资源。需要另一种取数方式，请另建一个对应类型的资源。
          </div>
        </el-form-item>
        <el-form-item label="数据源" required>
          <el-select
            v-model="sourceForm.datasource_id"
            filterable
            placeholder="选择这个业务空间下的数据源"
            style="width: 100%"
          >
            <el-option
              v-for="ds in sourceDsOptions"
              :key="ds.id"
              :label="`${ds.name || ds.id}（${ds.id}）`"
              :value="ds.id"
            />
          </el-select>
          <div v-if="!sourceDsOptions.length" class="dim small mt8">
            这个业务空间下还没有可选的数据源。
          </div>
        </el-form-item>
        <el-form-item v-if="sourceKind === 'upload'" label="文件输入 ID" required>
          <el-input v-model="sourceForm.input_id" placeholder="在数据源页复制文件输入 ID" />
          <div class="dim small mt8">
            受控文件按「数据源里的某一次文件输入」取数；那次文件必须已经校验通过，否则刷新会失败。
          </div>
        </el-form-item>
        <el-form-item v-else label="取数语句" required>
          <el-input
            v-model="sourceForm.sql"
            type="textarea"
            :rows="6"
            class="mono-input"
            placeholder="SELECT ... FROM ..."
          />
          <div class="dim small mt8">只接受单条只读查询；写入类语句会被拒绝。</div>
        </el-form-item>
        <el-form-item label="结构定义" required>
          <el-input v-model="sourceForm.schema_text" type="textarea" :rows="8" class="mono-input" />
          <div class="dim small mt8">字段结构变了要一起改；发布过并且被引用时，改结构要先解除引用。</div>
        </el-form-item>
        <el-form-item label="唯一键" required>
          <el-input v-model="sourceForm.unique_key_text" class="mono-input" placeholder='例如 ["c1"]' />
          <div class="dim small mt8">唯一键决定一行怎么算唯一，顺序有意义；不确定就沿用原来的值。</div>
        </el-form-item>
      </el-form>
      <el-divider content-position="left">
        <span class="small">定时刷新</span>
      </el-divider>
      <el-form label-width="120px" size="small">
        <el-form-item label="按计划刷新">
          <el-switch v-model="sourceForm.schedule_enabled" active-text="启用" inactive-text="关闭" />
          <div class="dim small mt8">关掉定时刷新后，只能在页面里手工触发；关掉也才能删除这个资源。</div>
        </el-form-item>
        <template v-if="sourceForm.schedule_enabled">
          <el-form-item label="刷新时间" required>
            <el-input v-model="sourceForm.cron" class="mono-input" placeholder="0 3 * * *" />
            <div class="dim small mt8">五段式时间：分 时 日 月 周，例如 0 3 * * * 表示每天凌晨 3 点。</div>
          </el-form-item>
          <el-form-item label="时区">
            <el-input v-model="sourceForm.timezone" placeholder="Asia/Shanghai" />
            <div class="dim small mt8">按这个时区解释上面的刷新时间，默认北京时间。</div>
          </el-form-item>
          <el-form-item label="错过时点">
            <el-radio-group v-model="sourceForm.misfire_policy">
              <el-radio-button value="coalesce_latest">只补最近一次</el-radio-button>
              <el-radio-button value="run_all">每次补跑</el-radio-button>
            </el-radio-group>
            <div class="dim small mt8">服务停机错过多个时点时，是只补最近一次，还是每一次都补跑。</div>
          </el-form-item>
          <el-form-item label="上一轮未结束">
            <el-radio-group v-model="sourceForm.concurrency_policy">
              <el-radio-button value="skip">跳过这一次</el-radio-button>
              <el-radio-button value="queue">排队等它结束</el-radio-button>
            </el-radio-group>
            <div class="dim small mt8">上一次刷新还没跑完又到点时：跳过这一次（会记一条跳过记录），或排队等它结束。</div>
          </el-form-item>
        </template>
      </el-form>
      <div class="dim small">
        保存时会核对来源版本：别人改过来源时会拒绝，请复核后重试。
      </div>
      <template #footer>
        <el-button size="small" @click="sourceVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="sourceSaving" @click="submitSource">保存</el-button>
      </template>
    </el-dialog>

    <!-- 刷新明细（单条回执）：GET /resources/{rid}?refresh_id= -->
    <el-dialog v-model="receiptVisible" title="刷新明细" width="640px" @closed="receipt = null">
      <ErrorAlert v-if="receiptError" :error="receiptError" class="mb12" />
      <div v-loading="receiptLoading">
        <el-descriptions v-if="receipt" :column="2" size="small" border>
          <el-descriptions-item label="触发方式">{{ triggerText(receipt.trigger) }}</el-descriptions-item>
          <el-descriptions-item label="状态">{{ stateText(receipt.state) }}</el-descriptions-item>
          <el-descriptions-item label="受理时间">{{ dash(receipt.created_at) }}</el-descriptions-item>
          <el-descriptions-item label="计划时点">{{ receipt.scheduled_at ? dash(receipt.scheduled_at) : '—' }}</el-descriptions-item>
          <el-descriptions-item label="开始时间">{{ receipt.started_at ? dash(receipt.started_at) : '—' }}</el-descriptions-item>
          <el-descriptions-item label="结束时间">{{ receipt.finished_at ? dash(receipt.finished_at) : '—' }}</el-descriptions-item>
          <el-descriptions-item label="来源版本">
            {{ receipt.source_revision == null ? '—' : fmtInt(receipt.source_revision) }}
          </el-descriptions-item>
          <el-descriptions-item label="结果">{{ receiptNote(receipt) }}</el-descriptions-item>
        </el-descriptions>
        <div v-if="receipt && receipt.resource_version_id" class="dim small mt8">
          这一轮生成的结果版本：<span class="mono">{{ receipt.resource_version_id }}</span>
        </div>
        <div v-if="receipt && !receipt.finished_at" class="dim small mt8">
          这一轮还没结束。结束后状态会变成成功、跳过或失败，原因也会写在这里。
        </div>
        <div v-if="receipt && receipt.safe_error_code && isDev" class="dim small mono mt8">
          诊断分类 {{ receipt.safe_error_code }}
        </div>
      </div>
      <template #footer>
        <el-button size="small" @click="receiptVisible = false">关闭</el-button>
      </template>
    </el-dialog>

    <!-- 导出 JSON（可翻页）：文件格式不接受翻页参数，整份导出超限时改用它 -->
    <el-dialog v-model="jsonVisible" title="导出 JSON（可翻页）" width="880px">
      <ErrorAlert v-if="jsonError" :error="jsonError" retryable @retry="loadExportJson(false)" class="mb12" />
      <div class="dim small mb12">
        草稿共 {{ fmtInt(jsonTotal) }} 行，已取回 {{ jsonRows.length }} 行；每次最多 200 行，点「继续取下一页」接着取。
      </div>
      <el-table class="dfc-list-table" v-loading="jsonLoading" :data="jsonRows" size="small" max-height="420">
        <el-table-column label="行标识" width="160">
          <template #default="{ row }"><span class="mono ellipsis">{{ row.row_id }}</span></template>
        </el-table-column>
        <el-table-column
          v-for="(c, i) in jsonColumns.slice(0, 6)"
          :key="c.field_id || i"
          :label="c.name || c.field_id || `列${i + 1}`"
          min-width="130"
        >
          <template #default="{ row }">
            <span :class="{ dim: row.cells?.[c.field_id] === null }">{{ cellText(row.cells?.[c.field_id]) }}</span>
          </template>
        </el-table-column>
        <template #empty>
          <div class="empty-box table-empty">
            <div class="empty-title">草稿里还没有数据行</div>
            <div class="empty-desc">先加行或导入文件，草稿有内容之后才导得出行。</div>
          </div>
        </template>
      </el-table>
      <div class="flex between items-center mt16">
        <span class="dim small">
          已取回 {{ jsonRows.length }} 行{{ jsonHasMore ? '（还有更多）' : '（已取完）' }}
        </span>
        <el-button size="small" :disabled="!jsonHasMore" :loading="jsonLoading" @click="loadExportJson(false)">
          继续取下一页
        </el-button>
      </div>
      <template #footer>
        <el-button size="small" @click="jsonVisible = false">关闭</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api, newIdempotencyKey } from '@/api/client'
import { getPermissions } from '@/api/permissions'
import { arrayOf, compactQuery, errInfo, pageOf } from '@/utils/prod'
import { useWorkspaceScope } from '@/composables/useWorkspaceScope'
import { useSession } from '@/stores/session'
import { dash, fmtBytes, fmtInt } from '@/utils/format'

const session = useSession()
// §9.10 权限坐标与资源服务层一致：数据源 / 新建·修改连接（maintenance）
const canWrite = computed(() => session.can('datasource.connection.manage', 'maintenance'))

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const total = ref(0)
const page = ref(1)
const filters = reactive({ q: '', sort: 'created_at', order: 'desc', size: 20 })
const pageCount = computed(() => Math.max(1, Math.ceil(total.value / filters.size)))

/**
 * 空间作用域：业务空间与业务分类都在清单筛选行里选
 *  · 空间列表统一由 useWorkspaceScope 持有。
 *  · categoryId：'' = 全部分类（不传 category_id）；'<id>' = 指定业务分类（单层，没有父级）。
 *  · categoryOptions 是扁平分类列表，同时用来把 category_id 显示成名称。
 */
const { workspaces, workspaceId, workspace, error: wsError, selectWorkspace, reload: reloadWorkspaces } =
  useWorkspaceScope({ direction: 'resource' })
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

const hasFilters = computed(() => Boolean(filters.q) || categoryId.value !== '')

function clearFilters() {
  filters.q = ''
  if (categoryId.value !== '') categoryId.value = ''
  else reloadFromFirstPage()
}

/** 换业务空间：分类筛选归零并重取分类（归零会触发下面的 watch 重载列表） */
watch(
  workspaceId,
  () => {
    categoryId.value = ''
    loadCategories()
  },
  { immediate: true },
)

/** POST /assets/move 的 kind：资源（人工字典） */
const MOVE_KIND = 'resource'

const moveVisible = ref(false)
const moveSaving = ref(false)
const movingRow = ref(null)
const moveTarget = ref('')

const workspaceMap = computed(() => {
  const map = {}
  for (const w of workspaces.value) map[w.id] = w.name
  return map
})
function workspaceName(id) {
  return workspaceMap.value[id] || (id ? String(id) : '—')
}

/** 列表查询：空间 / 分类过滤交给服务端（先授权再分页），前端只带过滤参数 */
function queryOf() {
  return compactQuery({
    workspace_id: workspaceId.value || undefined,
    category_id: categoryId.value || undefined,
    q: filters.q,
    sort: filters.sort,
    order: filters.order,
    page: page.value,
    size: filters.size,
  })
}

/** 请求序号：切空间/分类时并发请求可能乱序返回，只认最后一次 */
let loadSeq = 0

async function load() {
  const seq = ++loadSeq
  loading.value = true
  error.value = null
  try {
    const p = pageOf(await api.get('/resources', { query: queryOf() }), filters.size)
    if (seq !== loadSeq) return
    rows.value = p.items
    total.value = p.total
    // 数据变少时页码可能越界（例如删掉最后一页的最后一条）：回到最后一页，避免空页闪烁
    const last = Math.max(1, Math.ceil(p.total / filters.size))
    if (page.value > last) {
      page.value = last
      return load()
    }
    page.value = p.page || page.value
  } catch (e) {
    if (seq !== loadSeq) return
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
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
      assets: [{ kind: MOVE_KIND, id: row.id, expected_revision: row.revision }],
      expected_permission_revision: expected,
    })
    const moved = Array.isArray(res?.moved) ? res.moved.length : 1
    ElMessage.success(`已移动 ${moved} 个字典`)
    moveVisible.value = false
    await load()
    await loadCategories()
  } catch (e) {
    if (e && e.err === 'permission.version_conflict') ElMessage.warning('权限已被他人修改，请刷新')
    else if (e && e.err === 'category.not_found') ElMessage.warning('目标业务分类已不存在，请刷新后重新选择')
    else ElMessage.error(errInfo(e)?.message || '移动字典失败，请稍后重试')
  } finally {
    moveSaving.value = false
  }
}

function reloadFromFirstPage() {
  page.value = 1
  load()
}

// --------------------------------------------------------------------- 新建
const formVisible = ref(false)
const formSaving = ref(false)
const formError = ref(null)
const formFileList = ref([])
const formCategoryOptions = ref([])
const formCategoriesLoading = ref(false)
const form = reactive({ workspace_id: '', category_id: '', name: '', remark: '', file: null })

/** 弹窗里选的空间与列表筛选空间分开：新建时用弹窗自己那份业务分类 */
async function loadFormCategories() {
  formCategoryOptions.value = []
  form.category_id = ''
  if (!form.workspace_id) return
  formCategoriesLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(form.workspace_id)}/categories`, {
      query: { page: 1, size: 200 },
    })
    formCategoryOptions.value = pageOf(data, 200).items.filter((it) => it && it.id)
    if (formCategoryOptions.value.length === 1) form.category_id = formCategoryOptions.value[0].id
  } catch (e) {
    formError.value = errInfo(e)
  } finally {
    formCategoriesLoading.value = false
  }
}

function onFormWorkspaceChange() {
  loadFormCategories()
}

function onFormFile(uploadFile) {
  form.file = uploadFile && uploadFile.raw ? uploadFile.raw : null
  // limit=1：后选的文件顶掉先选的，避免页面上看着一个、提交另一个
  if (uploadFile && uploadFile.raw) formFileList.value = [uploadFile]
}

function onFormFileRemove() {
  form.file = null
  formFileList.value = []
}

function openCreate() {
  form.workspace_id = workspaceId.value || (workspaces.value[0] && workspaces.value[0].id) || ''
  form.category_id = ''
  form.name = ''
  form.remark = ''
  form.file = null
  formFileList.value = []
  formCategoryOptions.value = []
  formError.value = null
  formVisible.value = true
  if (form.workspace_id) loadFormCategories()
}

// 打开弹窗时业务空间列表可能还没回来：晚到后自动补选第一个可用空间，避免「请选择业务空间」空转
watch(workspaces, (list) => {
  if (!formVisible.value || form.workspace_id || !list || !list.length) return
  form.workspace_id = workspaceId.value || list[0].id
  loadFormCategories()
})

function resetForm() {
  formSaving.value = false
  formError.value = null
  form.file = null
  formFileList.value = []
}

async function save() {
  formError.value = null
  const name = (form.name || '').trim()
  if (!form.workspace_id) return (formError.value = errInfo({ message: '请选择业务空间' }))
  if (!form.category_id) return (formError.value = errInfo({ message: '请选择业务分类' }))
  if (!name) return (formError.value = errInfo({ message: '名称不能为空' }))
  if (!form.file) return (formError.value = errInfo({ message: '请选择要上传的 CSV 或 XLSX 文件' }))
  formSaving.value = true
  try {
    const created = await api.upload('/resources/from-file', {
      file: form.file,
      fields: {
        workspace_id: form.workspace_id,
        category_id: form.category_id,
        name,
        remark: form.remark || undefined,
      },
      idempotencyKey: newIdempotencyKey(),
    })
    const rows = created && created.row_count != null ? fmtInt(created.row_count) : '—'
    ElMessage.success(`字典「${name}」已创建，共 ${rows} 行`)
    formVisible.value = false
    // 跳到刚建的那条所在的筛选位置，省得用户再找
    if (workspacePick.value !== form.workspace_id) workspacePick.value = form.workspace_id
    categoryPick.value = form.category_id
    reloadFromFirstPage()
  } catch (e) {
    formError.value = errInfo(e)
  } finally {
    formSaving.value = false
  }
}

// --------------------------------------------------------------------- 详情
const detailVisible = ref(false)
const detailLoading = ref(false)
const detailError = ref(null)
const detail = ref(null)
const currentId = ref('')

const schemaFields = computed(() => {
  const fields = detail.value?.schema?.fields
  return Array.isArray(fields) ? fields : []
})
const uniqueKeyText = computed(() => {
  const key = detail.value?.unique_key
  return Array.isArray(key) && key.length ? key.join(' / ') : '未声明'
})

function openDetail(row) {
  currentId.value = row.id
  detailVisible.value = true
  loadDetail()
}

function resetDetail() {
  detail.value = null
  draftRows.value = []
  draftRowTotal.value = 0
  draftCursor.value = ''
  hasMore.value = false
  versions.value = []
  versionTotal.value = 0
  validateReport.value = null
  rowsError.value = null
  detailError.value = null
  refreshRows.value = []
  refreshTotal.value = 0
  refreshPage.value = 1
  refreshError.value = null
  receipt.value = null
  receiptError.value = null
  sourceError.value = null
  sourceDsOptions.value = []
  jsonRows.value = []
  jsonTotal.value = 0
  jsonError.value = null
  jsonHasMore.value = false
  jsonCursor.value = ''
  jsonVisible.value = false
}

async function loadDetail() {
  if (!currentId.value) return
  detailLoading.value = true
  detailError.value = null
  try {
    detail.value = await api.get(`/resources/${encodeURIComponent(currentId.value)}`)
    await Promise.all([loadRows(), loadVersions(), loadRefreshes(1)])
    if (isManualDetail.value) sourceDsOptions.value = []
    else loadSourceOptions()
  } catch (e) {
    detailError.value = errInfo(e)
  } finally {
    detailLoading.value = false
  }
}

// --------------------------------------------------------------------- 来源与刷新计划
const isDev = import.meta.env.DEV
const KIND_TEXT = { manual: '人工维护', upload: '受控文件', query: '只读查询' }

function kindText(kind) {
  if (KIND_TEXT[kind]) return KIND_TEXT[kind]
  return isDev ? dash(kind) : '未知类型'
}

const isManualDetail = computed(() => (detail.value?.source_kind || 'manual') === 'manual')

const sourceVisible = ref(false)
const sourceSaving = ref(false)
const sourceError = ref(null)
const sourceKind = ref('upload')
const sourceDsOptions = ref([])
const sourceForm = reactive({
  datasource_id: '',
  input_id: '',
  sql: '',
  schema_text: '',
  unique_key_text: '',
  schedule_enabled: false,
  cron: '',
  timezone: 'Asia/Shanghai',
  misfire_policy: 'coalesce_latest',
  concurrency_policy: 'skip',
})

function scheduleText(schedule) {
  if (!schedule || !schedule.enabled) return '未启用（只能手工触发）'
  const parts = [`时间表达式 ${schedule.cron || '—'}`]
  if (schedule.timezone) parts.push(`时区 ${schedule.timezone}`)
  return `已启用 · ${parts.join(' · ')}`
}

async function loadSourceOptions() {
  if (!workspaceId.value) {
    sourceDsOptions.value = []
    return
  }
  try {
    const data = await api.get('/datasources', {
      query: compactQuery({ workspace_id: workspaceId.value }),
    })
    sourceDsOptions.value = arrayOf(data)
  } catch (e) {
    sourceDsOptions.value = []
  }
}

function resetSource() {
  sourceError.value = null
  sourceSaving.value = false
}

async function openSource() {
  const d = detail.value
  if (!d) return
  sourceError.value = null
  sourceKind.value = d.source_kind || 'upload'
  sourceForm.datasource_id = d.source?.datasource_id || ''
  sourceForm.input_id = d.source?.input_id || ''
  sourceForm.sql = d.source?.sql || ''
  sourceForm.schema_text = d.schema ? JSON.stringify(d.schema, null, 2) : ''
  sourceForm.unique_key_text = Array.isArray(d.unique_key)
    ? JSON.stringify(d.unique_key)
    : d.unique_key
      ? JSON.stringify(d.unique_key)
      : ''
  const s = d.refresh_schedule
  sourceForm.schedule_enabled = !!(s && s.enabled)
  sourceForm.cron = s?.cron || ''
  sourceForm.timezone = s?.timezone || 'Asia/Shanghai'
  sourceForm.misfire_policy = s?.misfire_policy || 'coalesce_latest'
  sourceForm.concurrency_policy = s?.concurrency_policy || 'skip'
  sourceVisible.value = true
  loadSourceOptions()
}

async function submitSource() {
  const d = detail.value
  if (!d) return
  sourceError.value = null
  if (!sourceForm.datasource_id) {
    sourceError.value = errInfo({ message: '请先选择数据源' })
    return
  }
  if (sourceKind.value === 'upload' && !String(sourceForm.input_id || '').trim()) {
    sourceError.value = errInfo({
      message: '请填写文件输入 ID',
    })
    return
  }
  if (sourceKind.value === 'query' && !String(sourceForm.sql || '').trim()) {
    sourceError.value = errInfo({
      message: '请填写取数语句',
    })
    return
  }
  if (sourceForm.schedule_enabled && !String(sourceForm.cron || '').trim()) {
    sourceError.value = errInfo({
      message: '启用定时刷新要填刷新时间表达式',
    })
    return
  }
  if (d.source_revision == null) {
    sourceError.value = errInfo({
      message: '没读到来源版本，请关掉详情后重开再试。',
    })
    return
  }
  let schema
  let uniqueKey
  try {
    schema = parseJsonOrFail(sourceForm.schema_text, '结构定义')
    uniqueKey = parseJsonOrFail(sourceForm.unique_key_text, '唯一键')
  } catch (e) {
    sourceError.value = errInfo({ message: e.message })
    return
  }
  const source =
    sourceKind.value === 'upload'
      ? { datasource_id: sourceForm.datasource_id, input_id: String(sourceForm.input_id).trim() }
      : { datasource_id: sourceForm.datasource_id, sql: String(sourceForm.sql) }
  const refreshSchedule = sourceForm.schedule_enabled
    ? {
        enabled: true,
        cron: String(sourceForm.cron).trim(),
        timezone: String(sourceForm.timezone || 'Asia/Shanghai').trim(),
        misfire_policy: sourceForm.misfire_policy,
        concurrency_policy: sourceForm.concurrency_policy,
      }
    : null
  sourceSaving.value = true
  try {
    const updated = await api.idempotentPut(
      `/resources/${encodeURIComponent(d.id)}`,
      {
        source,
        schema,
        unique_key: uniqueKey,
        refresh_schedule: refreshSchedule,
        expected_source_revision: d.source_revision,
      },
      { headers: d.etag ? { 'If-Match': d.etag } : {} },
    )
    detail.value = updated || d
    ElMessage.success('来源与刷新计划已保存')
    sourceVisible.value = false
    await Promise.all([loadRows(), loadVersions(), loadRefreshes(1)])
  } catch (e) {
    sourceError.value = errInfo(e)
  } finally {
    sourceSaving.value = false
  }
}

// --------------------------------------------------------------------- 刷新记录
const REFRESH_TRIGGER_TEXT = { manual: '人工触发', scheduled: '计划触发' }
const REFRESH_STATE_TEXT = {
  pending: '进行中',
  running: '进行中',
  succeeded: '成功',
  skipped: '跳过',
  failed: '失败',
}
const REFRESH_STATE_TONE = { succeeded: 'ok', skipped: 'warn', failed: 'danger', pending: 'info', running: 'info' }

function triggerText(value) {
  return REFRESH_TRIGGER_TEXT[value] || (isDev ? dash(value) : '未知方式')
}

function stateText(value) {
  return REFRESH_STATE_TEXT[value] || (isDev ? dash(value) : '未知状态')
}

function stateTone(value) {
  return REFRESH_STATE_TONE[value] || 'info'
}

function receiptNote(row) {
  if (!row) return '—'
  if (row.state === 'failed') {
    return row.safe_error_message || '这一轮没完成，可以再触发一次。'
  }
  if (row.state === 'skipped') {
    return row.safe_error_message || '这一轮没有取数，被跳过了。'
  }
  if (row.state === 'succeeded') return '已按这一轮的来源内容取数，并生成了新版本'
  return '还在进行中'
}

const refreshRows = ref([])
const refreshTotal = ref(0)
const refreshPage = ref(1)
const refreshSize = 20
const refreshLoading = ref(false)
const refreshError = ref(null)
const refreshPageCount = computed(() => Math.max(1, Math.ceil(refreshTotal.value / refreshSize)))

async function loadRefreshes(pageNo = 1) {
  if (!currentId.value) return
  refreshLoading.value = true
  refreshError.value = null
  try {
    const data = await api.get(`/resources/${encodeURIComponent(currentId.value)}`, {
      query: compactQuery({ view: 'refreshes', page: pageNo, size: refreshSize }),
    })
    const paged = pageOf(data?.refreshes, refreshSize)
    refreshRows.value = paged.items
    refreshTotal.value = paged.total
    refreshPage.value = paged.page
  } catch (e) {
    refreshRows.value = []
    refreshTotal.value = 0
    refreshError.value = errInfo(e)
  } finally {
    refreshLoading.value = false
  }
}

const receiptVisible = ref(false)
const receiptLoading = ref(false)
const receiptError = ref(null)
const receipt = ref(null)

async function openReceipt(row) {
  if (!row || !row.refresh_id) return
  receipt.value = null
  receiptError.value = null
  receiptVisible.value = true
  receiptLoading.value = true
  try {
    const data = await api.get(`/resources/${encodeURIComponent(currentId.value)}`, {
      query: { refresh_id: row.refresh_id },
    })
    receipt.value = data?.refresh || null
  } catch (e) {
    receiptError.value = errInfo(e)
  } finally {
    receiptLoading.value = false
  }
}

// --------------------------------------------------------------------- 删除资源
const deletingId = ref('')

async function removeResource(row) {
  if (!row || !row.id) return
  const name = row.name || row.id
  try {
    await ElMessageBox.confirm(
      `删除资源「${name}」？删除后无法查看也无法恢复。` +
        '有定时刷新或草稿未发布时会被拒绝。',
      '删除资源',
      { confirmButtonText: '删除', cancelButtonText: '取消', type: 'warning' },
    )
  } catch (e) {
    return
  }
  deletingId.value = row.id
  try {
    let etag = row.etag
    if (!etag) {
      const data = await api.get(`/resources/${encodeURIComponent(row.id)}`)
      etag = data?.etag
    }
    await api.idempotentDel(`/resources/${encodeURIComponent(row.id)}`, undefined, {
      headers: etag ? { 'If-Match': etag } : {},
    })
    ElMessage.success(`资源已删除`)
    if (currentId.value === row.id) detailVisible.value = false
    reloadFromFirstPage()
  } catch (e) {
    ElMessage.error(errInfo(e)?.message || '删除失败，请稍后重试')
  } finally {
    deletingId.value = ''
  }
}

// --------------------------------------------------------------------- 草稿行
const rowsLoading = ref(false)
const rowsError = ref(null)
const draftRows = ref([])
const draftRowTotal = ref(0)
const draftCursor = ref('')
const hasMore = ref(false)

async function loadRows(reset = true) {
  if (!currentId.value || !detail.value) return
  rowsLoading.value = true
  rowsError.value = null
  try {
    const data = await api.get(`/resources/${encodeURIComponent(currentId.value)}/draft/rows`, {
      query: compactQuery({
        cursor: reset ? '' : draftCursor.value,
        limit: 50,
        draft_revision: detail.value.draft_revision,
      }),
    })
    const items = Array.isArray(data.items) ? data.items : []
    draftRows.value = reset ? items : [...draftRows.value, ...items]
    draftCursor.value = data.next_cursor || ''
    hasMore.value = !!data.has_more
    draftRowTotal.value = data.row_count ?? draftRowTotal.value
  } catch (e) {
    rowsError.value = errInfo(e)
  } finally {
    rowsLoading.value = false
  }
}

function loadMoreRows() {
  return loadRows(false)
}

// --------------------------------------------------------------------- 校验
const validating = ref(false)
const validateReport = ref(null)
const validateErrors = computed(() => {
  const errors = validateReport.value?.errors
  return Array.isArray(errors) ? errors.slice(0, 200) : []
})
const validateMore = computed(() => {
  const errors = validateReport.value?.errors
  return Array.isArray(errors) && errors.length > 200
})
// 失败信封里的条目用 field_id（机器标识），页面只显示字段的展示名；拿不到名字就不显示字段段。
function fieldLabelOf(fieldId) {
  if (!fieldId || typeof fieldId !== 'string') return ''
  const hit = schemaFields.value.find((f) => f.field_id === fieldId)
  return hit ? hit.name || hit.field_id : ''
}
function validateErrorText(item) {
  const parts = []
  const rowIndex = item?.row_index
  if (typeof rowIndex === 'number' && rowIndex >= 0) parts.push(`第 ${rowIndex + 1} 行`)
  const label = fieldLabelOf(item?.field_id) || (typeof item?.field === 'string' ? item.field : '')
  if (label) parts.push(`字段「${label}」`)
  return parts.length ? `${parts.join(' · ')}：内容不符合要求` : '整份数据不符合要求'
}

async function validateDraft() {
  if (!currentId.value) return
  validating.value = true
  validateReport.value = null
  try {
    const body = detail.value ? { expected_draft_revision: detail.value.draft_revision } : {}
    validateReport.value = await api.post(`/resources/${encodeURIComponent(currentId.value)}/draft/validate`, body)
    if (validateReport.value.ok) ElMessage.success('校验通过，发布后才生成版本')
    else ElMessage.warning('校验未通过，请看报告')
  } catch (e) {
    const detailList = e?.data?.errors
    validateReport.value = Array.isArray(detailList)
      ? { ok: false, errors: detailList, truncated: !!e.data.truncated }
      : { ok: false, errors: [] }
    rowsError.value = errInfo(e)
  } finally {
    validating.value = false
  }
}

// --------------------------------------------------------------------- 加行
const addVisible = ref(false)
const addSaving = ref(false)
const addError = ref(null)
const addText = ref('{"rows": []}')

function openAddRows() {
  addText.value = JSON.stringify({ rows: [] }, null, 2)
  addError.value = null
  addVisible.value = true
}

async function submitRows() {
  addError.value = null
  let body
  try {
    body = parseJsonOrFail(addText.value, '提交内容')
  } catch (e) {
    addError.value = errInfo({ message: e.message })
    return
  }
  addSaving.value = true
  try {
    const data = await api.action(`/resources/${encodeURIComponent(currentId.value)}/draft/rows`, body)
    ElMessage.success(`已加入 ${Array.isArray(data.items) ? data.items.length : 0} 行`)
    addVisible.value = false
    validateReport.value = null
    await loadDetail()
  } catch (e) {
    addError.value = errInfo(e)
  } finally {
    addSaving.value = false
  }
}

async function removeRow(row) {
  try {
    await ElMessageBox.confirm(
      `删除第 ${row.row_id} 行草稿？已发布版本不受影响。`,
      '删除草稿行',
      { type: 'warning', confirmButtonText: '删除', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  try {
    await api.request(`/resources/${encodeURIComponent(currentId.value)}/draft/rows/${encodeURIComponent(row.row_id)}`, {
      method: 'DELETE',
      body: { expected_row_revision: row.row_revision },
    })
    ElMessage.success('已删除草稿行')
    validateReport.value = null
    await loadDetail()
  } catch (e) {
    rowsError.value = errInfo(e)
  }
}

// --------------------------------------------------------------------- 发布
const publishing = ref(false)

async function publish() {
  if (!detail.value) return
  try {
    await ElMessageBox.confirm(
      `发布当前草稿（${fmtInt(detail.value.row_count)} 行）？发布后内容固定，草稿仍可编辑。`,
      '发布字典',
      { type: 'warning', confirmButtonText: '发布', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  publishing.value = true
  try {
    const data = await api.action(`/resources/${encodeURIComponent(currentId.value)}/publish`, {
      expected_draft_revision: detail.value.draft_revision,
    })
    ElMessage.success(`已发布 ${data.version_no ?? ''}`)
    validateReport.value = null
    await loadDetail()
  } catch (e) {
    rowsError.value = errInfo(e)
  } finally {
    publishing.value = false
  }
}

// --------------------------------------------------------------------- 文件导入导出（契约 §9.10.2）
const importing = ref(false)
const importVisible = ref(false)
const importError = ref(null)
const importFileRef = ref(null)
const importFile = ref(null)
const importMode = ref('append')
const importConfirmReplace = ref(false)
const importSheet = ref('')
const importMapping = ref([])
const exporting = ref(false)

/** 当前选中文件的格式（后端不猜格式，界面按扩展名显式给出） */
const importFormat = computed(() => formatOfFile(importFile.value))

/** 按本资源的字段生成默认列对应关系：字段标识与字段名称两种表头都能直接往返 */
function autoMappingRows() {
  const rows = []
  for (const item of schemaFields.value) {
    const fieldId = String(item?.field_id ?? '').trim()
    if (!fieldId) continue
    rows.push({ from: fieldId, to: fieldId })
    const fieldName = String(item?.name ?? '').trim()
    if (fieldName) rows.push({ from: fieldName, to: fieldId })
  }
  return rows
}

function resetImportMapping() {
  importMapping.value = autoMappingRows()
}

function addImportMapping() {
  importMapping.value = [...importMapping.value, { from: '', to: '' }]
}

function removeImportMapping(index) {
  importMapping.value = importMapping.value.filter((_, i) => i !== index)
}

function openImport() {
  resetImport()
  resetImportMapping()
  importVisible.value = true
}

function resetImport() {
  importing.value = false
  importError.value = null
  importFile.value = null
  importMode.value = 'append'
  importConfirmReplace.value = false
  importSheet.value = ''
  importMapping.value = []
  if (importFileRef.value) importFileRef.value.value = ''
}

function onImportFileChange(event) {
  const picked = event?.target?.files?.[0] || null
  importFile.value = picked
  // 换了文件就回到默认对应关系，避免上一份文件的表头留在界面上
  if (picked) resetImportMapping()
}

/** 文件格式按扩展名声明（后端不猜格式，契约要求显式 format） */
function formatOfFile(file) {
  const name = String(file?.name || '').toLowerCase()
  if (name.endsWith('.csv')) return 'csv'
  if (name.endsWith('.xlsx')) return 'xlsx'
  return ''
}

async function submitImport() {
  importError.value = null
  const file = importFile.value
  if (!file) {
    importError.value = errInfo({ message: '请选择一个 CSV 或 XLSX 文件' })
    return
  }
  const format = formatOfFile(file)
  if (!format) {
    importError.value = errInfo({ message: '只支持 .csv 或 .xlsx 文件' })
    return
  }
  if (importMode.value === 'replace' && !importConfirmReplace.value) {
    importError.value = errInfo({ message: '整表替换会清空现有草稿行，请先勾选确认' })
    return
  }
  if (!detail.value) return
  // 契约 §9.10.2：column_mapping 必须显式给出「文件列名 → 字段标识」，服务端不再按名称
  // 猜列（猜错会把数据静默写进别的字段）。默认按字段名称与字段标识两种表头写好，
  // 用户可以在界面上逐条改；这里只认界面上那一份，保证「看到的」就是「提交的」。
  const columnMapping = {}
  for (const m of importMapping.value) {
    const from = String(m?.from ?? '').trim()
    const to = String(m?.to ?? '').trim()
    if (!from && !to) continue
    if (!from || !to) {
      importError.value = errInfo({
        message: '列对应关系只写了一半，两边都要填。',
      })
      return
    }
    columnMapping[from] = to
  }
  if (!Object.keys(columnMapping).length) {
    importError.value = errInfo({
      message: '列对应关系还是空的，请至少填一条。',
    })
    return
  }
  const options = {
    format,
    cell_encoding: 'dfc-text-v1',
    expected_draft_revision: detail.value.draft_revision,
    mode: importMode.value,
    column_mapping: columnMapping,
  }
  const sheetName = String(importSheet.value || '').trim()
  if (format === 'xlsx' && sheetName) options.sheet = sheetName
  if (importMode.value === 'replace') options.confirm_replace = true
  importing.value = true
  try {
    const data = await api.upload(`/resources/${encodeURIComponent(currentId.value)}/draft/import`, {
      file,
      fields: { options: JSON.stringify(options) },
    })
    ElMessage.success(`已导入 ${fmtInt(data?.imported_rows)} 行`)
    importVisible.value = false
    validateReport.value = null
    await loadDetail()
  } catch (e) {
    importError.value = errInfo(e)
  } finally {
    importing.value = false
  }
}

async function exportDraft(format) {
  if (!detail.value) return
  // JSON 走信封分页（见导出对话框）：它接受 cursor/limit，整份超限也能取全
  if (format === 'json') {
    openExportJson()
    return
  }
  exporting.value = true
  rowsError.value = null
  try {
    const { blob, filename } = await api.download(
      `/resources/${encodeURIComponent(currentId.value)}/draft/export`,
      { query: { draft_revision: detail.value.draft_revision, format } },
    )
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = filename || `resource-${currentId.value}.${format}`
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
    ElMessage.success('导出已开始下载')
  } catch (e) {
    if (e && e.status === 413) {
      rowsError.value = errInfo({
        message: '整份草稿太大，请改用「导出 JSON（可翻页）」。',
      })
    } else {
      rowsError.value = errInfo(e)
    }
  } finally {
    exporting.value = false
  }
}

// --------------------------------------------------------------------- 导出 JSON（可翻页）
const jsonVisible = ref(false)
const jsonLoading = ref(false)
const jsonError = ref(null)
const jsonRows = ref([])
const jsonTotal = ref(0)
const jsonCursor = ref('')
const jsonHasMore = ref(false)
const jsonColumns = computed(() => schemaFields.value)

function openExportJson() {
  if (!detail.value) return
  jsonRows.value = []
  jsonTotal.value = 0
  jsonCursor.value = ''
  jsonHasMore.value = false
  jsonError.value = null
  jsonVisible.value = true
  loadExportJson(false)
}

async function loadExportJson(more = false) {
  if (!detail.value) return
  jsonLoading.value = true
  jsonError.value = null
  try {
    const data = await api.get(`/resources/${encodeURIComponent(currentId.value)}/draft/export`, {
      query: compactQuery({
        draft_revision: detail.value.draft_revision,
        format: 'json',
        cursor: more ? jsonCursor.value : '',
        limit: 200,
      }),
    })
    const items = Array.isArray(data?.items) ? data.items : []
    jsonRows.value = more ? [...jsonRows.value, ...items] : items
    jsonCursor.value = data?.next_cursor || ''
    jsonHasMore.value = !!data?.has_more
    jsonTotal.value = typeof data?.row_count === 'number' ? data.row_count : jsonRows.value.length
  } catch (e) {
    jsonError.value = errInfo(e)
  } finally {
    jsonLoading.value = false
  }
}

// --------------------------------------------------------------------- 版本
const versionsLoading = ref(false)
const versions = ref([])
const versionTotal = ref(0)

async function loadVersions() {
  if (!currentId.value) return
  versionsLoading.value = true
  try {
    const p = pageOf(
      await api.get(`/resources/${encodeURIComponent(currentId.value)}/versions`, {
        query: { page: 1, size: 50 },
      }),
      50,
    )
    versions.value = p.items
    versionTotal.value = p.total
  } catch (e) {
    versions.value = []
    versionTotal.value = 0
  } finally {
    versionsLoading.value = false
  }
}

const versionVisible = ref(false)
const versionLoading = ref(false)
const versionError = ref(null)
const versionTitle = ref('版本内容')
const versionColumns = ref([])
const versionRows = ref([])
const versionRowTotal = ref(0)
const versionCursor = ref('')
const versionHasMore = ref(false)
const versionRef = ref('')

function openVersion(row) {
  versionRef.value = row.resource_version_id
  versionTitle.value = `版本 ${row.version_no} 的内容`
  versionColumns.value = []
  versionRows.value = []
  versionRowTotal.value = row.row_count ?? 0
  versionCursor.value = ''
  versionHasMore.value = false
  versionError.value = null
  versionVisible.value = true
  loadVersionRows()
}

async function loadVersionRows(reset = true) {
  if (!versionRef.value || !currentId.value) return
  versionLoading.value = true
  versionError.value = null
  try {
    const data = await api.get(
      `/resources/${encodeURIComponent(currentId.value)}/versions/${encodeURIComponent(versionRef.value)}/rows`,
      { query: compactQuery({ cursor: reset ? '' : versionCursor.value, limit: 50 }) },
    )
    const items = Array.isArray(data.items) ? data.items : []
    versionColumns.value = Array.isArray(data.columns) ? data.columns : versionColumns.value
    versionRows.value = reset ? items : [...versionRows.value, ...items]
    versionCursor.value = data.next_cursor || ''
    versionHasMore.value = !!data.has_more
    versionRowTotal.value = data.row_count ?? versionRowTotal.value
  } catch (e) {
    versionError.value = errInfo(e)
  } finally {
    versionLoading.value = false
  }
}

function loadMoreVersionRows() {
  return loadVersionRows(false)
}

/** 版本行可能是数组（按 columns 顺序）或对象（按 field_id 映射），两种都渲染 */
function cellOf(row, index) {
  if (Array.isArray(row)) return row[index] ?? null
  if (row && typeof row === 'object') {
    const col = versionColumns.value[index]
    const key = col?.field_id ?? col?.name
    return key ? row[key] ?? null : null
  }
  return row ?? null
}

// --------------------------------------------------------------------- 公共
function cellText(value) {
  if (value === null || value === undefined) return 'NULL'
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}

/** 切空间 / 切分类：丢弃弹出的移动对话框、页码回到第 1 页，再按新作用域重载 */
function resetScopeState() {
  moveVisible.value = false
  movingRow.value = null
}

watch([workspaceId, categoryId], () => {
  resetScopeState()
  page.value = 1
  load()
})

onMounted(async () => {
  // 先拿到业务空间（并落第一个可写空间），否则筛选/新建弹窗全是空的
  await reloadWorkspaces()
  load()
})
</script>

<style scoped>
/* 单栏：业务空间与业务分类在清单筛选行里选，本页没有侧栏 */
.layout-stack { display: block; }
.layout-stack > .card { margin-top: 16px; }
.filters { flex-wrap: wrap; }
.filters .sel { width: 132px; }
.filters .ws-sel { width: 176px; }
.filters .fol-sel { width: 190px; }
.filters .sort-sel { width: 132px; }
.filters .order-sel { width: 96px; }
.upload-inner { padding: 6px 0; text-align: center; }
.upload-inner .upload-title { font-size: 13px; color: var(--text, #1f2329); margin-bottom: 4px; }
.warn-text { color: #b45309; }
.link {
  color: var(--dfc-primary);
  cursor: pointer;
  text-decoration: none;
}
.link:hover { text-decoration: underline; }
.mb12 { margin-bottom: 12px; }
.mono-input :deep(textarea) {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 12px;
}

/* 单行截断：列表里的长 ID / 分类名不换行，完整值留在抽屉里 */
.ellipsis { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

/* 表格内空态：收紧内边距，避免把卡片撑成插画墙 */
.table-empty { padding: 22px 16px; gap: 4px; }

/* 抽屉里的统计块：空间名与版本 ID 变长，收小字号避免撑破四列 */
.detail-stats .stat-value { font-size: 17px; line-height: 1.4; }
.detail-stats .stat-foot { margin-top: 4px; }

/* 来源卡：四格信息，取数语句整行铺开——语句可能很长，给它自己的滚动区 */
.source-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px 16px;
}
.source-grid > div { min-width: 0; }
.source-grid .span2 { grid-column: 1 / -1; }
@media (max-width: 1180px) {
  .source-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
.sql-text {
  margin-top: 4px;
  max-height: 160px;
  overflow: auto;
  padding: 8px 10px;
  border-radius: 6px;
  background: #f6f8fb;
  font-size: 12px;
  line-height: 1.6;
  white-space: pre-wrap;
  word-break: break-word;
}

/* 导入对话框：列对应关系一行一条，窄屏自动换行 */
.map-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 8px;
}
.map-title { font-size: 13px; font-weight: 600; color: #223049; }
.map-list { display: flex; flex-direction: column; gap: 8px; }
.map-row { display: flex; align-items: center; gap: 8px; }
.map-from { width: 220px; flex: 0 0 220px; }
.map-to { flex: 1 1 auto; min-width: 0; }
@media (max-width: 720px) {
  .map-row { flex-wrap: wrap; }
  .map-from { flex: 1 1 100%; width: auto; }
}

.form-grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0 12px;
}
</style>
