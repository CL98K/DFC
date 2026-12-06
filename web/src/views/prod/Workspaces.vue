<!--
  业务空间管理 —— 契约 §9.9.2（空间 / 成员 / 业务分类 / 引用）

  结构口径（与后端一致，页面不自己发明层级）：
  · 业务空间 → 业务分类（单层扁平，无 parent_id、无 root/null 回退）→ 资产，一资产恰好一个 category_id。
  · 空间 direction 八选一，创建后不可改；module_type 由服务端给（business / common），这里只读展示。
  · 没有默认空间，也没有「通用空间」：只有初始化内置的算子空间 `ws_operator_builtin` 是 common。
  · 引用（reference）是跨空间复用已发布资产的固定版本绑定，不是复制归属，也不是目录。

  接口：
  · GET    /workspaces?direction=                        方向可选，省略即「全部方向」（按本人 active 成员过滤）
  · POST   /workspaces                                   {name,direction,remark?}，仅 super，I
  · PUT    /workspaces/{wid}                             {name?,remark?,status?,expected_permission_revision} + If-Match
  · DELETE /workspaces/{wid}                             202 {operation_id,state,status_url}，异步墓碑
  · GET/POST /workspaces/{wid}/members、PUT …/members/{uid}        module_actions 完整替换
  · GET/POST /workspaces/{wid}/categories、PUT/DELETE …/{cid}
  · GET/POST /workspaces/{wid}/references、DELETE …/{reference_id}
  · POST   /assets/move                                  分类之间移动资产

  前端只做入口收敛与文案，权限判定永远以服务端 403 为准。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">业务空间</div>
        <p class="page-desc">
          资产归属与授权边界：先建业务分类，资产再落到分类，成员在空间内按模块授权。
        </p>
      </div>
      <div class="page-actions">
        <el-button v-if="canManage" size="small" type="primary" @click="openCreate">新建空间</el-button>
      </div>
    </div>

    <ErrorAlert v-if="listError" :error="listError" retryable @retry="reloadAll" />

    <el-alert
      v-if="!canManage"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="只读视图：创建、归档、删除空间与配置成员仅超级管理员可执行。"
    />

    <!-- ① 统计：四项口径都取服务端；统计失败只让对应卡片显示「—」，不拖垮清单 -->
    <div v-loading="loading" class="stat-grid cols-4 stat-card">
      <div class="stat">
        <div class="stat-icon"><el-icon><OfficeBuilding /></el-icon></div>
        <div class="stat-label">空间总数</div>
        <span class="stat-value num">{{ statText(listError ? null : total) }}</span>
        <div class="stat-foot">当前筛选范围内的空间数</div>
      </div>
      <div class="stat">
        <div class="stat-icon ok"><el-icon><CircleCheck /></el-icon></div>
        <div class="stat-label">启用中</div>
        <span class="stat-value num ok">{{ statText(stats.active) }}</span>
        <div class="stat-foot">status=active 的空间数</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><Clock /></el-icon></div>
        <div class="stat-label">已归档</div>
        <span class="stat-value num">{{ statText(stats.archived) }}</span>
        <div class="stat-foot">status=archived 的空间数</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><User /></el-icon></div>
        <div class="stat-label">成员合计</div>
        <span class="stat-value num" :title="stats.membersTitle">{{ statText(stats.members) }}</span>
        <div class="stat-foot">全部空间成员数累加</div>
      </div>
    </div>

    <!-- ② 空间清单：整行点开右侧详情；统计与清单共用同一个 loading，统一由 load() 刷新 -->
    <section class="table-card">
      <header class="table-head">
        <div class="table-title">
          <h2 class="section-title">空间清单</h2>
          <span class="muted">点任意一行，在右侧展开成员、业务分类、引用与归档</span>
        </div>
        <div class="table-counts">
          <strong class="num">{{ fmtInt(total) }}</strong>
          <span class="muted">个空间</span>
          <el-button size="small" :loading="loading" @click="reloadAll">刷新</el-button>
        </div>
      </header>

      <!-- 筛选条：方向（= 空间的资产类型）与名称搜索同属一层筛选，切换即查。
           八个方向是「业务模块」的闭集（§9.9.2），默认「全部方向」= 不传 direction，
           列表把这个账号可见的所有业务空间都列出来，方向只是可选的收窄条件。 -->
      <div class="toolbar">
        <el-select v-model="direction" size="small" placeholder="全部方向" style="width: 148px" @change="onDirectionChange">
          <el-option value="" label="全部方向" />
          <el-option v-for="one in DIRECTIONS" :key="one.value" :value="one.value" :label="one.label" />
        </el-select>
        <el-input
          v-model="keyword"
          size="small"
          style="width: 200px"
          placeholder="按空间名称搜索"
          clearable
          @keyup.enter="onDirectionChange"
          @clear="onDirectionChange"
        />
        <el-button size="small" type="primary" :loading="loading" @click="onDirectionChange">查询</el-button>
        <el-button size="small" link @click="clearFilters">清除筛选</el-button>
      </div>

      <div v-if="isNarrow" v-loading="loading" class="dfc-card-list">
        <div v-for="row in rows" :key="row.id" class="dfc-card is-clickable" @click="openDetail(row)">
          <div class="dfc-card-head">
            <span class="dfc-card-title link">{{ row.name || '—' }}</span>
            <span class="pill" :class="row.status === 'active' ? 'ok' : ''">
              <span class="dot-sm"></span>{{ row.status === 'active' ? '启用中' : '已归档' }}
            </span>
          </div>
          <dl class="dfc-card-fields">
            <div class="dfc-card-full"><dt>空间 ID</dt><dd class="mono">{{ row.id }}</dd></div>
            <div><dt>方向</dt><dd>{{ directionLabel(row.direction) }}</dd></div>
            <div><dt>类型</dt><dd>{{ moduleTypeLabel(row.module_type) }}</dd></div>
            <div><dt>成员</dt><dd class="mono">{{ row.member_count == null ? '—' : fmtInt(row.member_count) }}</dd></div>
            <div><dt>分类</dt><dd class="mono">{{ row.category_count == null ? '—' : fmtInt(row.category_count) }}</dd></div>
            <div><dt>版本</dt><dd class="mono">{{ dash(row.revision) }}</dd></div>
            <div><dt>创建时间</dt><dd class="mono">{{ fullTime(row.created_at) }}</dd></div>
            <div class="dfc-card-full"><dt>最近修改时间</dt><dd class="mono">{{ fullTime(row.updated_at) }}</dd></div>
          </dl>
          <div v-if="canManage" class="dfc-card-actions" @click.stop>
            <el-button link type="primary" size="small" @click.stop="openEdit(row)">编辑</el-button>
            <el-button link type="danger" size="small" @click.stop="purge(row)">删除</el-button>
            <el-button link type="primary" size="small" @click.stop="toggleArchive(row)">
              {{ row.status === 'active' ? '归档' : '解除归档' }}
            </el-button>
          </div>
        </div>
        <div v-if="!rows.length" class="dfc-card-empty">还没有可见的业务空间</div>
      </div>
      <el-table v-else class="dfc-list-table"
        v-loading="loading"
        :data="rows"
        row-key="id"
        size="small"
        @row-click="openDetail"
      >
        <!-- 名称与方向同组；空间列固定宽度，剩余宽度交给「最近修改」一列吸收（创建时间另设定宽列），
             这样名称后面不会拉开一大段空白，类型也紧跟着空间 -->
        <el-table-column label="空间" width="210" class-name="ws-name-col">
          <template #default="{ row }">
            <div class="ws-name link" :title="row.name || ''">{{ row.name || '—' }}</div>
            <div class="ws-meta">
              <span class="ws-dir" :title="row.direction || ''">{{ directionLabel(row.direction) }}</span>
              <span class="mono muted tiny ws-id" :title="row.id">{{ row.id }}</span>
            </div>
          </template>
        </el-table-column>
        <!-- pill 实测宽 75px（含边框），列宽减 24px 单元格内边距后必须留出余量，
             否则 EP 默认 .el-table .cell 的 ellipsis 会补「…」（用户 21:13 报的缺陷） -->
        <el-table-column label="类型" width="108">
          <template #default="{ row }">
            <span class="pill info"><span class="dot-sm"></span>{{ moduleTypeLabel(row.module_type) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="状态" width="112">
          <template #default="{ row }">
            <span class="pill" :class="row.status === 'active' ? 'ok' : ''">
              <span class="dot-sm"></span>{{ row.status === 'active' ? '启用中' : '已归档' }}
            </span>
          </template>
        </el-table-column>
        <!-- 成员/分类/版本同一套数值口径：tabular-nums、统一右间距、不换行；
             宽度按「4 位数字 + 千分位」给足，避免被名称列挤到换行。
             对齐沿用全局口径（.dfc-list-table 单元格一律左对齐），不再单独写 align。 -->
        <el-table-column label="成员" width="92" class-name="num-col">
          <template #default="{ row }">
            <span class="mono nowrap" :title="`${row.member_count == null ? '—' : fmtInt(row.member_count)} 个成员`">
              {{ row.member_count == null ? '—' : fmtInt(row.member_count) }}
            </span>
          </template>
        </el-table-column>
        <el-table-column label="分类" width="92" class-name="num-col">
          <template #default="{ row }">
            <span class="mono nowrap" :title="`${row.category_count == null ? '—' : fmtInt(row.category_count)} 个业务分类`">
              {{ row.category_count == null ? '—' : fmtInt(row.category_count) }}
            </span>
          </template>
        </el-table-column>
        <el-table-column label="版本" width="84" class-name="num-col col-secondary" header-class-name="col-secondary">
          <template #default="{ row }">
            <span class="mono nowrap" title="记录修订号，每次可写操作 +1">r{{ dash(row.revision) }}</span>
          </template>
        </el-table-column>
        <!-- 创建时间独立成列，与连接清单/模型清单同序：创建时间 → 最近修改。
             口径与「最近修改」一致：tabular-nums、次要灰度、缺值显示「—」；
             窄屏随其余次要列（.col-secondary）一起横向滚动查看，不挤压空间列。 -->
        <el-table-column label="创建时间" width="170" class-name="ws-time-col col-secondary" header-class-name="col-secondary">
          <template #default="{ row }">
            <div class="ws-time" :title="fullTime(row.created_at)">{{ row.created_at || '—' }}</div>
          </template>
        </el-table-column>
        <el-table-column label="最近修改" min-width="200" class-name="ws-time-col col-secondary" header-class-name="col-secondary">
          <template #default="{ row }">
            <div class="ws-time" :title="`最近修改 ${fullTime(row.updated_at)}`">
              {{ fullTime(row.updated_at) }}
            </div>
          </template>
        </el-table-column>
        <!-- 操作列固定右侧，只留三个入口，全部 @click.stop，不打断整行点击展开：
             编辑 / 删除（删墓碑，不可撤销）/ 归档或解除归档（状态变更，可再启用） -->
        <el-table-column label="操作" align="left" width="160" fixed="right" class-name="op-col col-ops">
          <template #default="{ row }">
            <div v-if="canManage" class="row-actions">
              <el-button link type="primary" size="small" @click.stop="openEdit(row)">编辑</el-button>
              <el-button link type="danger" size="small" @click.stop="purge(row)">删除</el-button>
              <el-button link type="primary" size="small" @click.stop="toggleArchive(row)">
                {{ row.status === 'active' ? '归档' : '解除归档' }}
              </el-button>
            </div>
            <span v-else class="dim tiny">—</span>
          </template>
        </el-table-column>
        <template #empty>
          <div class="empty-box table-empty">
            <div class="empty-icon">▦</div>
            <div class="empty-title">
              {{ direction ? `「${directionLabel(direction)}」方向下还没有你可见的业务空间` : '还没有你可见的业务空间' }}
            </div>
            <div class="empty-desc">
              {{ direction
                ? '切换方向或选「全部方向」，也可以让超级管理员创建。'
                : '让超级管理员先创建一个，再回来管理分类与成员。' }}
            </div>
            <div v-if="canManage" class="empty-actions">
              <el-button size="small" type="primary" @click="openCreate">新建空间</el-button>
            </div>
          </div>
        </template>
      </el-table>

      <footer class="table-foot">
        <span class="muted">点任意一行展开右侧详情；操作列只保留编辑、删除与归档。</span>
        <div class="pager">
          <el-pagination
            v-model:current-page="page"
            :page-size="size"
            :total="total"
            layout="total, prev, pager, next"
            background
            size="small"
            @current-change="load"
          />
        </div>
      </footer>
    </section>

    <!-- ── 新建 / 编辑空间 ─────────────────────────────── -->
    <el-dialog v-model="formOpen" :title="editing ? '编辑空间' : '新建空间'" width="520px" destroy-on-close>
      <el-form label-width="92px" size="small">
        <el-form-item label="空间名称" required>
          <el-input v-model="form.name" maxlength="64" show-word-limit placeholder="例如：电商数据源生产空间" />
        </el-form-item>
        <el-form-item label="空间方向" required>
          <el-select
            v-model="form.direction"
            :disabled="editing"
            style="width: 100%"
            placeholder="按用途选择（存哪类资产，创建后不可改）"
          >
            <el-option v-for="one in DIRECTIONS" :key="one.value" :label="one.label" :value="one.value">
              <span>{{ one.label }}</span>
              <span class="muted small" style="float: right">{{ one.hint }}</span>
            </el-option>
          </el-select>
        </el-form-item>
        <el-form-item v-if="editing" label="状态">
          <el-radio-group v-model="form.status">
            <el-radio value="active">启用中</el-radio>
            <el-radio value="archived">归档</el-radio>
          </el-radio-group>
          <div class="muted small form-hint">
            归档会同时暂停该空间的全部调度计划；归档后不能新建、编辑、发布或触发，历史数据仍可读。
          </div>
        </el-form-item>
        <el-form-item label="备注">
          <el-input v-model="form.remark" type="textarea" :rows="3" maxlength="500" show-word-limit placeholder="用途、责任人、注意事项（可留空）" />
        </el-form-item>
      </el-form>
      <template #footer>
        <div class="edit-footer">
          <el-button v-if="editing" type="danger" plain size="small" @click="purge(editRow)">删除空间</el-button>
          <div class="grow" />
          <el-button size="small" @click="formOpen = false">取消</el-button>
          <el-button size="small" type="primary" :loading="saving" @click="submitForm">
            {{ editing ? '保存修改' : '创建空间' }}
          </el-button>
        </div>
      </template>
    </el-dialog>

    <!-- ── 右侧空间详情：成员 / 业务分类 / 跨空间引用 / 归档 ────────────── -->
    <!-- 一个抽屉四个标签：整行点击即开，切标签按需请求，不再叠三个抽屉 -->
    <el-drawer
      v-model="detailOpen"
      direction="rtl"
      size="72%"
      destroy-on-close
      :lock-scroll="false"
      :title="active?.name || ''"
    >
      <!-- 抽屉头：状态在左、归档/解除归档贴右，和节点详情一致；归档不再是独立标签页 -->
      <div v-if="active" class="ws-head">
        <div class="ws-head-main">
          <span class="pill" :class="active.status === 'active' ? 'ok' : ''">
            <span class="dot-sm"></span>{{ active.status === 'active' ? '启用中' : '已归档' }}
          </span>
          <span class="mono small muted">{{ active.id }}</span>
          <span v-if="active.status === 'archived'" class="muted small">归档会暂停该空间的全部调度计划</span>
        </div>
        <div class="ws-head-actions">
          <template v-if="canManage">
            <el-button
              v-if="active.status === 'active'"
              type="danger"
              plain
              size="small"
              @click="toggleArchive(active)"
            >归档空间</el-button>
            <el-button v-else type="primary" size="small" @click="toggleArchive(active)">解除归档</el-button>
          </template>
          <span v-else class="muted small">归档与解除归档仅超级管理员可执行</span>
        </div>
      </div>
      <div v-else class="muted">空间不在当前列表里了，请关闭后刷新。</div>

      <el-tabs v-model="detailTab" @tab-change="onDetailTab">
        <!-- 概览：先给关键统计，再列身份与基本字段；成员/分类/引用仍在各自标签页维护。 -->
        <el-tab-pane label="概览" name="overview">
          <template v-if="active">
            <div class="stat-grid cols-4 stat-card ov-stats">
              <div class="stat">
                <div class="stat-icon"><el-icon><User /></el-icon></div>
                <div class="stat-label">成员</div>
                <span class="stat-value num">{{ active.member_count == null ? '—' : fmtInt(active.member_count) }}</span>
                <div class="stat-foot">已加入该空间的账号数</div>
              </div>
              <div class="stat">
                <div class="stat-icon"><el-icon><CollectionTag /></el-icon></div>
                <div class="stat-label">业务分类</div>
                <span class="stat-value num">{{ active.category_count == null ? '—' : fmtInt(active.category_count) }}</span>
                <div class="stat-foot">算子/模型分类数</div>
              </div>
              <div class="stat">
                <div class="stat-icon"><el-icon><Connection /></el-icon></div>
                <div class="stat-label">跨空间引用</div>
                <span class="stat-value num" :title="refStatTitle">{{ refStatText }}</span>
                <div class="stat-foot">本空间引用外部已发布资产</div>
              </div>
              <div class="stat">
                <div class="stat-icon"><el-icon><Clock /></el-icon></div>
                <div class="stat-label">版本</div>
                <span class="stat-value num mono">r{{ dash(active.revision) }}</span>
                <div class="stat-foot">配置修订号</div>
              </div>
            </div>

            <div class="section-label mt16">基本信息</div>
            <dl class="detail-fields">
              <div class="df"><dt>类型</dt><dd>{{ moduleTypeLabel(active.module_type) }}</dd></div>
              <div class="df"><dt>方向</dt><dd>{{ directionLabel(active.direction) }}</dd></div>
              <div class="df"><dt>创建时间</dt><dd class="mono">{{ fullTime(active.created_at) }}</dd></div>
              <div class="df"><dt>最近修改</dt><dd class="mono">{{ fullTime(active.updated_at) }}</dd></div>
              <div class="df df-full"><dt>备注</dt><dd>{{ active.remark || '—' }}</dd></div>
            </dl>
            <div class="muted small">
              成员、业务分类、跨空间引用在上方标签页里维护；归档与解除归档在页头右侧。
            </div>
          </template>
        </el-tab-pane>

        <el-tab-pane label="成员" name="members">
          <ErrorAlert v-if="membersError" :error="membersError" retryable @retry="loadMembers" />
          <div class="drawer-toolbar">
            <div class="grow" />
            <el-button size="small" :loading="membersLoading" @click="loadMembers">刷新</el-button>
            <el-button v-if="canManage" size="small" type="primary" @click="openAddMember">添加成员</el-button>
          </div>
          <el-table class="dfc-list-table"
            v-loading="membersLoading"
            :data="members"
            row-key="user_id"
            size="small"
            empty-text="这个空间还没有成员。超级管理员添加账户后，成员才能在空间内获得动作。"
          >
            <el-table-column label="账号" min-width="150" show-overflow-tooltip>
              <template #default="{ row }">
                <div class="cell-name">{{ row.account || row.user_id }}</div>
                <div class="muted small cell-sub">{{ row.name || '—' }}</div>
              </template>
            </el-table-column>
            <el-table-column label="成员状态" width="104" align="center">
              <template #default="{ row }">
                <div class="cell-chips">
                  <span class="pill" :class="row.status === 'active' ? 'ok' : ''">
                    <span class="dot-sm"></span>{{ row.status === 'active' ? '在空间内' : '已移除' }}
                  </span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="空间动作" min-width="160">
              <template #default="{ row }">
                <div class="cell-chips">
                  <template v-if="actionEntries(row).length">
                    <span v-for="item in actionEntries(row).slice(0, 2)" :key="item.id" class="pill plain">
                      <span class="dot-sm"></span>{{ item.label }} · {{ item.actions.length }} 项
                    </span>
                    <el-tooltip
                      v-if="actionEntries(row).length > 2"
                      :content="actionEntries(row).slice(2).map((one) => `${one.label} · ${one.actions.length} 项`).join('、')"
                      placement="top"
                    >
                      <span class="pill plain">+{{ actionEntries(row).length - 2 }}</span>
                    </el-tooltip>
                  </template>
                  <span v-else class="muted small">未配置动作</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="备注" min-width="110" show-overflow-tooltip>
              <template #default="{ row }">
                <span class="small">{{ row.note || '—' }}</span>
              </template>
            </el-table-column>
            <!-- 创建时间：后端 list_members 已投影 created_at（缺值空串），口径与清单页一致 -->
            <el-table-column label="创建时间" width="170" class-name="ws-time-col col-secondary">
              <template #default="{ row }">
                <div class="ws-time" :title="fullTime(row.created_at)">{{ row.created_at || '—' }}</div>
              </template>
            </el-table-column>
            <el-table-column label="最近变更" width="168">
              <template #default="{ row }">
                <el-tooltip :content="`最近修改 ${fullTime(row.updated_at)}`" placement="top">
                  <span class="mono small">{{ fullTime(row.updated_at) }}</span>
                </el-tooltip>
              </template>
            </el-table-column>
            <el-table-column v-if="canManage" label="操作" align="left" width="124" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button link type="primary" size="small" @click="openMemberActions(row)">配置动作</el-button>
                  <el-button
                    link
                    :type="row.status === 'active' ? 'danger' : 'primary'"
                    size="small"
                    @click="toggleMember(row)"
                  >
                    {{ row.status === 'active' ? '移除' : '恢复' }}
                  </el-button>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </el-tab-pane>

        <el-tab-pane label="业务分类" name="categories">
          <el-alert
            v-if="catUnavailable"
            class="mb12"
            type="warning"
            :closable="false"
            show-icon
            title="分类接口暂不可用"
            description="分类接口暂时不可用，请稍后点「刷新」重试。"
          />
          <ErrorAlert v-else-if="catError" :error="catError" retryable @retry="loadCategories" />
          <div class="drawer-toolbar">
            <div class="grow" />
            <el-button size="small" :loading="catLoading" @click="loadCategories">刷新</el-button>
            <el-button size="small" type="primary" @click="openCatDialog">新建分类</el-button>
          </div>
          <el-table class="dfc-list-table"
            v-loading="catLoading"
            :data="categories"
            row-key="id"
            size="small"
            empty-text="暂无业务分类"
          >
            <el-table-column label="分类名称" min-width="240">
              <template #default="{ row }"><span class="cell-name">{{ row.name }}</span></template>
            </el-table-column>
            <el-table-column label="共享" width="90" align="center">
              <template #default="{ row }">
                <span class="pill" :class="row.shared ? 'info' : ''">
                  <span class="dot-sm"></span>{{ row.shared ? '共享' : '不共享' }}
                </span>
              </template>
            </el-table-column>
            <el-table-column label="可见资产" width="100" align="center">
              <template #default="{ row }">
                <span class="mono">{{ row.visible_asset_count == null ? '—' : row.visible_asset_count }}</span>
              </template>
            </el-table-column>
            <el-table-column label="版本" width="70" align="center">
              <template #default="{ row }"><span class="mono">{{ dash(row.revision) }}</span></template>
            </el-table-column>
            <el-table-column label="创建时间" width="168" align="center">
              <template #default="{ row }">
                <span class="mono small">{{ fullTime(row.created_at) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="最近修改时间" width="168" align="center">
              <template #default="{ row }">
                <span class="mono small">{{ fullTime(row.updated_at) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="操作" align="left" width="160" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button link type="primary" size="small" @click="renameCat(row)">改名</el-button>
                  <el-button link type="primary" size="small" @click="toggleShare(row)">
                    {{ row.shared ? '取消共享' : '设为共享' }}
                  </el-button>
                  <el-button link type="danger" size="small" @click="removeCat(row)">删除</el-button>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </el-tab-pane>

        <el-tab-pane label="跨空间引用" name="references">
          <el-alert
            v-if="refUnavailable"
            class="mb12"
            type="warning"
            :closable="false"
            show-icon
            title="引用接口暂不可用"
            description="后端尚未提供 /workspaces/{wid}/references，本面板现在只能查看空状态。"
          />
          <ErrorAlert v-else-if="refError" :error="refError" retryable @retry="loadReferences" />
          <el-alert
            v-if="!refUnavailable && !refError"
            class="mb12"
            type="info"
            :closable="false"
            show-icon
            title="这个面板管的是「本空间引用别人的已发布版本」"
            description="引用会锁定来源资产的一个版本，来源后续改动不影响已建立的引用。要把本空间的算子/模型共享给别人，请到「业务分类」里把对应分类设为共享——共享只放开可见与引用，不授予编辑权。"
          />
          <div class="drawer-toolbar ref-form">
            <el-select v-model="refForm.source_workspace_id" size="small" filterable style="width: 220px" placeholder="来源空间">
              <el-option v-for="one in sourceSpaces" :key="one.id" :label="`${one.name}（${directionLabel(one.direction)}）`" :value="one.id" />
            </el-select>
            <el-select v-model="refForm.source_asset_kind" size="small" style="width: 120px">
              <el-option label="算子" value="operator" />
              <el-option label="模型" value="model" />
            </el-select>
            <el-input v-model="refForm.source_asset_id" size="small" style="width: 160px" placeholder="源资产 ID" />
            <el-input v-model="refForm.source_version_id" size="small" style="width: 160px" placeholder="源版本 ID" />
            <el-select v-model="refForm.target_module" size="small" style="width: 120px">
              <el-option v-for="one in targetModules" :key="one.value" :label="one.label" :value="one.value" />
            </el-select>
            <el-button size="small" type="primary" :disabled="!refFormReady" :loading="saving" @click="createRef">建立引用</el-button>
            <div class="grow" />
            <el-button size="small" :loading="refLoading" @click="loadReferences">刷新</el-button>
          </div>
          <div class="muted small mb12">
            引用绑定来源资产的固定版本，不复制归属：来源改动或关闭共享都不会改动已建立的引用；来源被删除时引用会标记为失效，需要重新选择版本。
          </div>
          <el-table class="dfc-list-table"
            v-loading="refLoading"
            :data="references"
            row-key="reference_id"
            size="small"
            empty-text="这个空间还没有引用其他空间的已发布资产。"
          >
            <el-table-column label="引用 ID" width="150">
              <template #default="{ row }"><span class="mono small">{{ row.reference_id }}</span></template>
            </el-table-column>
            <el-table-column label="来源空间" width="150">
              <template #default="{ row }">
                <span class="mono small">{{ row.source_workspace_id }}</span>
              </template>
            </el-table-column>
            <el-table-column label="资产" min-width="220">
              <template #default="{ row }">
                <span>{{ row.source_asset_kind === 'operator' ? '算子' : '模型' }}</span>
                <span class="mono small muted"> / {{ row.source_asset_id }}</span>
              </template>
            </el-table-column>
            <el-table-column label="版本" width="130">
              <template #default="{ row }"><span class="mono small">{{ row.source_version_id }}</span></template>
            </el-table-column>
            <el-table-column label="状态" width="100">
              <template #default="{ row }">
                <el-tag size="small" :type="refTagType(row.state)" effect="plain">{{ refStateText(row.state) }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="操作" align="left" width="100" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button v-if="row.state === 'active'" link type="danger" size="small" @click="revokeRef(row)">撤销</el-button>
                  <span v-else class="muted small">不可撤销</span>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </el-tab-pane>

      </el-tabs>
    </el-drawer>

    <!-- ── 成员动作 / 新增成员 ─────────────────────────── -->
    <el-dialog v-model="memberFormOpen" :title="memberEditing ? `配置空间动作 · ${memberForm.account || memberForm.user_id}` : '添加成员'" width="640px" destroy-on-close>
      <el-form label-width="86px" size="small">
        <el-form-item v-if="!memberEditing" label="账户" required>
          <el-select
            v-model="memberForm.user_id"
            filterable
            allow-create
            default-first-option
            style="width: 100%"
            placeholder="选择账户；列表取不到时直接输入账户 ID"
            @change="onPickUser"
          >
            <el-option v-for="one in candidates" :key="one.id" :label="`${one.account}（${one.name || '未填姓名'}）`" :value="one.id" />
          </el-select>
        </el-form-item>
        <el-form-item label="空间动作">
          <div class="muted small form-hint mb8">{{ memberScopeHint }}</div>
          <div class="action-groups">
            <div v-for="mod in actionModules" :key="mod.id" class="action-group">
              <div class="action-head">
                <span class="action-title">{{ mod.label }}</span>
                <el-checkbox
                  :model-value="allChecked(mod.id)"
                  :indeterminate="someChecked(mod.id)"
                  size="small"
                  @change="(v) => checkAll(mod.id, v)"
                >
                  全选
                </el-checkbox>
              </div>
              <el-checkbox-group v-model="memberForm.actions[mod.id]" size="small">
                <el-checkbox v-for="act in mod.actions" :key="act.id" :value="act.id">{{ act.label }}</el-checkbox>
              </el-checkbox-group>
            </div>
          </div>
          <div class="muted small form-hint">
            动作互不继承：只有「查看」不会带来「修改」，只有「修改」也不会带来「查看」。未勾选的模块不会写入。
          </div>
        </el-form-item>
        <el-form-item label="备注">
          <el-input v-model="memberForm.note" maxlength="200" show-word-limit placeholder="例如：负责数据源接入（可留空）" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="memberFormOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="saving" @click="submitMember">保存</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="catDialogOpen" title="新建业务分类" width="440px" destroy-on-close>
      <el-form label-position="top" @submit.prevent="createCat">
        <el-form-item label="分类名称">
          <el-input
            v-model="catDraft"
            maxlength="128"
            show-word-limit
            placeholder="例如：订单域"
            @keyup.enter="createCat"
          />
        </el-form-item>
        <div class="muted small">分类建好后，再在这个分类下建资产；需要让其他空间看到，可在列表里点「设为共享」。</div>
      </el-form>
      <template #footer>
        <el-button size="small" @click="catDialogOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="catSaving" @click="createCat">确定</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
/**
 * 业务空间管理页（契约 §9.9.2）。
 *
 * 三条硬约束（服务端为准，页面不绕开）：
 *  1. 空间/成员的写操作只有超级管理员；分类与引用按空间动作收敛入口，最终 403 原样提示。
 *  2. 改名/归档/删除/成员/分类变更都要 If-Match "<entity>-<revision>"，并在 body 里带
 *     expected_permission_revision（PG 全局权限版本）。取不到版本就先刷新，不盲试。
 *  3. 幂等：写请求全走 api.idempotent*，一次意图一个新 key；删除空间返回 202 受理态。
 */
import { computed, onMounted, reactive, ref } from 'vue'
import { useNarrow } from '../../composables/useNarrow'
import { ElMessage, ElMessageBox } from 'element-plus'
import { CircleCheck, Clock, CollectionTag, Connection, OfficeBuilding, User } from '@element-plus/icons-vue'
import { api } from '@/api/client'
import { BUSINESS_ACTIONS, MODULE_META, getPermissions } from '@/api/permissions'
import {
  actionModulesOf,
  DIRECTIONS,
  canShare,
  createCategory,
  createReference,
  createWorkspace,
  deleteCategory,
  deleteWorkspace,
  directionLabel,
  listCategories,
  listMembers,
  listReferences,
  listWorkspaces,
  moduleTypeLabel,
  putMember,
  revokeReference,
  updateCategory,
  updateWorkspace,
} from '@/api/workspaces'
import { useSession } from '@/stores/session'
import { errInfo } from '@/utils/prod'
import { dash, fmtInt, fullTime } from '@/utils/format'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'

defineOptions({ name: 'Workspaces' })

const session = useSession()

/** 平台固定政策：空间创建/归档/删除/成员配置仅超级管理员（§9.9.1 平台操作策略） */
const canManage = computed(() => session.user?.role === 'super')
const { isNarrow } = useNarrow()

/* ---------------- 列表 ---------------- */
const direction = ref('')
const keyword = ref('')
const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = ref(20)
const loading = ref(false)
const listError = ref(null)

/** 一次清掉方向与关键字，回到「全部方向」的默认视图。 */
function clearFilters() {
  direction.value = ''
  keyword.value = ''
  onDirectionChange()
}

const active = computed(() => rows.value.find((one) => one.id === activeId.value) || null)
const activeId = ref('')

/* 右侧详情抽屉：一个抽屉四个标签，切标签按需请求 */
const detailOpen = ref(false)
const detailTab = ref('overview')

/** 全局权限版本：所有安全写请求都要带它（§9.9.1） */
const permRevision = ref(null)

async function loadPermRevision() {
  try {
    const data = await getPermissions()
    permRevision.value = typeof data?.revision === 'number' ? data.revision : null
  } catch (e) {
    permRevision.value = null
  }
}

function permRevOrWarn() {
  if (typeof permRevision.value !== 'number') {
    ElMessage.warning('权限版本未取到，请点右上角「刷新」后重试')
    return null
  }
  return permRevision.value
}

function conflictText(e, what = '数据') {
  const err = (e && e.err) || ''
  if (err === 'permission.version_conflict') return '权限已被他人修改，请刷新'
  if (e && e.status === 428) return `页面缺少${what}的最新版本号，已为你刷新，请重试`
  if (err === 'common.version_conflict' || err === 'workspace.version_conflict') return `${what}已被他人修改，请刷新后重试`
  return ''
}

function isVersionIssue(e) {
  const err = (e && e.err) || ''
  return (
    (e && e.status === 428) ||
    err === 'permission.version_conflict' ||
    err === 'common.version_conflict' ||
    err === 'workspace.version_conflict'
  )
}

/* 顶部统计：三项是独立请求的 total，成员合计需要翻页累加 */
const MEMBER_STAT_PAGES = 8
const stats = reactive({ active: null, archived: null, members: null, membersTitle: '' })

/** 拿不到的数字统一显示 —，不打断整页。 */
function statText(value) {
  return typeof value === 'number' ? fmtInt(value) : '—'
}

async function loadStatusStat(key) {
  try {
    const data = await listWorkspaces({ status: key, page: 1, size: 1 })
    stats[key] = typeof data.total === 'number' ? data.total : 0
  } catch (e) {
    stats[key] = null
  }
}

async function loadMemberStat() {
  stats.membersTitle = ''
  try {
    const first = await listWorkspaces({ page: 1, size: 100 })
    const pages = Math.max(1, Math.ceil((first.total || 0) / 100))
    if (pages > MEMBER_STAT_PAGES) {
      stats.members = null
      stats.membersTitle = '空间太多，未统计'
      return
    }
    const rest = []
    for (let i = 2; i <= pages; i += 1) rest.push(listWorkspaces({ page: i, size: 100 }))
    const tail = rest.length ? await Promise.all(rest) : []
    let sum = 0
    ;[first, ...tail].forEach((data) => {
      (data.items || []).forEach((one) => {
        sum += Number(one.member_count) || 0
      })
    })
    stats.members = sum
  } catch (e) {
    stats.members = null
  }
}

async function loadStats() {
  await Promise.all([loadStatusStat('active'), loadStatusStat('archived'), loadMemberStat()])
}

async function loadList() {
  listError.value = null
  try {
    const data = await listWorkspaces({
      direction: direction.value || undefined,
      page: page.value,
      size: size.value,
      q: keyword.value.trim() || undefined,
    })
    rows.value = data.items
    total.value = data.total
    // 页码越界夹回最后一页再取一次（例如刚删掉最后一页的唯一一条空间）
    const last = Math.max(1, Math.ceil(data.total / size.value))
    if (page.value > last) {
      page.value = last
      return loadList()
    }
  } catch (e) {
    listError.value = errInfo(e)
    rows.value = []
    total.value = 0
  }
}

async function load() {
  loading.value = true
  try {
    await Promise.all([loadList(), loadStats()])
  } finally {
    loading.value = false
  }
}

function onDirectionChange() {
  page.value = 1
  load()
}

async function reloadAll() {
  await Promise.all([loadPermRevision(), load()])
}

/* ---------------- 右侧详情（一个抽屉，四个标签） ---------------- */
function resetRefForm() {
  Object.assign(refForm, {
    source_workspace_id: '',
    source_asset_kind: 'operator',
    source_asset_id: '',
    source_version_id: '',
    target_module: targetModules.value[0]?.value || 'model',
  })
}

/** 点行 / 点名称都走这里：先落到概览页，成员等数据切到对应标签再拉。 */
function openDetail(row) {
  if (!row) return
  activeId.value = row.id
  detailTab.value = 'overview'
  detailOpen.value = true
  resetRefForm()
  loadCandidates()
  // 概览的「跨空间引用」计数来自引用列表；失败只让该卡显示「—」。
  loadReferences()
}

/** 切标签时才请求对应数据；归档页只用列表行里的字段，不发请求。 */
function onDetailTab(name) {
  if (name === 'members') loadMembers()
  else if (name === 'categories') loadCategories()
  else if (name === 'references') {
    loadReferences()
    loadSourceSpaces()
  }
}

function toggleArchive(row) {
  if (!row) return
  if (row.status === 'active') return archive(row)
  return unarchive(row)
}

/* ---------------- 新建 / 编辑 / 删除 ---------------- */
const formOpen = ref(false)
const editing = ref(false)
/** 编辑弹窗当前行：成员/分类/引用抽屉与 footer 删除都基于它 */
const editRow = ref(null)
const saving = ref(false)
const form = reactive({ id: '', name: '', direction: '', status: 'active', remark: '', etag: '', revision: 0 })

function openCreate() {
  editing.value = false
  Object.assign(form, { id: '', name: '', direction: direction.value, status: 'active', remark: '', etag: '', revision: 0 })
  formOpen.value = true
}

function openEdit(row) {
  editRow.value = row
  editing.value = true
  Object.assign(form, {
    id: row.id,
    name: row.name || '',
    direction: row.direction || direction.value,
    status: row.status || 'active',
    remark: row.remark || '',
    etag: row.etag || '',
    revision: row.revision || 0,
  })
  formOpen.value = true
}

function etagOf(row, entity) {
  if (row && typeof row.etag === 'string' && row.etag) return row.etag
  const rev = row && typeof row.revision === 'number' ? row.revision : null
  return rev == null ? '' : `${entity}-${rev}`
}

async function submitForm() {
  if (!form.name.trim()) {
    ElMessage.warning('请填写空间名称')
    return
  }
  if (!editing.value && !form.direction) {
    ElMessage.warning('请选择空间方向：创建后不可修改')
    return
  }
  const expected = permRevOrWarn()
  if (expected == null) return
  saving.value = true
  try {
    if (editing.value) {
      const etag = etagOf(form, 'workspace')
      if (!etag) {
        ElMessage.warning('缺少空间版本号，请刷新列表后重试')
        return
      }
      await updateWorkspace(
        form.id,
        { name: form.name.trim(), remark: form.remark || null, status: form.status, expected_permission_revision: expected },
        etag,
      )
      ElMessage.success('空间已更新')
    } else {
      await createWorkspace({ name: form.name.trim(), direction: form.direction, remark: form.remark || undefined })
      ElMessage.success('空间已创建；接下来请在「业务分类」里建分类，再建资产')
      direction.value = form.direction
    }
    formOpen.value = false
    await reloadAll()
  } catch (e) {
    const hint = conflictText(e, '空间')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await reloadAll()
    } else if (e && e.err === 'workspace.name_taken') {
      ElMessage.warning('这个方向下已有同名空间，请换一个名称')
    } else if (e && e.err === 'workspace.direction_invalid') {
      ElMessage.warning('方向不合法，请从八个方向里重新选择')
    } else {
      ElMessage.error((e && e.message) || '保存空间失败，请稍后重试')
    }
  } finally {
    // 复位自己这一路的忙碌标志：复位成 catSaving 会让「保存空间」按钮永远转圈、
    // 同时误放新建分类的按钮（F08）
    saving.value = false
  }
}

async function archive(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = etagOf(row, 'workspace')
  if (!etag) {
    ElMessage.warning('缺少空间版本号，请刷新列表后重试')
    return
  }
  try {
    await ElMessageBox.confirm(
      `归档「${row.name}」会同时暂停这个空间的全部调度计划：归档后不能新建、编辑、发布或触发，` +
        '历史数据与审计记录仍可读。需要时可以在编辑弹窗里把状态改回「启用中」。',
      '归档业务空间',
      { confirmButtonText: '确认归档', cancelButtonText: '取消', type: 'warning' },
    )
  } catch (e) {
    return
  }
  try {
    await updateWorkspace(
      row.id,
      { status: 'archived', expected_permission_revision: expected },
      etag,
    )
    ElMessage.success('空间已归档，相关调度计划已暂停')
    await reloadAll()
  } catch (e) {
    const hint = conflictText(e, '空间')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await reloadAll()
    } else if (e && e.err === 'workspace.busy') {
      ElMessage.warning('这个空间还有未完成的跨空间转移，先完成或撤销后再归档')
    } else {
      ElMessage.error((e && e.message) || '归档空间失败，请稍后重试')
    }
  }
}

async function purge(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = etagOf(row, 'workspace')
  if (!etag) {
    ElMessage.warning('缺少空间版本号，请刷新列表后重试')
    return
  }
  try {
    await ElMessageBox.confirm(
      `删除「${row.name}」会先登记删除墓碑并冻结这个空间：新写入、发布与调度立即停止，之后按依赖顺序清理在线数据与产物。` +
        '已经受理的执行仍会用冻结的配置跑完，审计记录保留。这一步不可撤销。',
      '删除业务空间',
      { confirmButtonText: '确认删除', cancelButtonText: '取消', type: 'warning' },
    )
  } catch (e) {
    return
  }
  try {
    const data = await deleteWorkspace(row.id, etag)
    const state = data && data.state ? stateText(data.state) : '已受理'
    ElMessage.success(`删除已受理（${state}），空间随即进入冻结状态`)
    formOpen.value = false
    await reloadAll()
  } catch (e) {
    const hint = conflictText(e, '空间')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await reloadAll()
    } else if (e && e.err === 'workspace.busy') {
      ElMessage.warning('这个空间还有未完成的转移或构建任务，等它们结束后再删除')
    } else if (e && e.err === 'workspace.not_empty') {
      ElMessage.warning('空间里还有未处置的资产或成员责任，先移走或交接后再删除')
    } else {
      ElMessage.error((e && e.message) || '删除空间失败，请稍后重试')
    }
  }
}

function stateText(state) {
  if (state === 'pending') return '等待执行'
  if (state === 'blocked') return '被依赖阻塞'
  if (state === 'unknown') return '结果待对账'
  return state || '已受理'
}

/* ---------------- 成员 ---------------- */
const members = ref([])
/** `GET /workspaces/{wid}/members` 只在响应顶层给 etag，成员行里没有；写回时必须带它。 */
const membersEtag = ref('')
const membersLoading = ref(false)
const membersError = ref(null)
const memberFormOpen = ref(false)
const memberEditing = ref(false)
const memberForm = reactive({ user_id: '', account: '', note: '', actions: {}, etag: '' })
const candidates = ref([])

/** 当前空间能配动作的模块：由空间 direction 决定，而不是把 8 个业务模块全列出来。 */
const actionModuleIds = computed(() => actionModulesOf(active.value?.direction))

const actionModules = computed(() =>
  actionModuleIds.value
    .filter((id) => BUSINESS_ACTIONS[id])
    .map((id) => ({
      id,
      label: MODULE_META[id]?.label || id,
      hint: MODULE_META[id]?.hint || '',
      actions: BUSINESS_ACTIONS[id],
    })),
)

/** 弹窗顶部的一句口径说明：为什么只有这几个模块。 */
const memberScopeHint = computed(() => {
  const direction = active.value?.direction
  if (!direction) return '请先选择业务空间。'
  if (direction === 'flow') {
    return '当前空间是「流程编排」：可配置流程编排、执行日志、运行监控三个模块的动作——执行时冻结的就是本空间，日志与监控按本空间授权。'
  }
  const label = directionLabel(direction)
  return `当前空间是「${label}」：成员动作只能配 ${label} 模块，其它模块的动作请到对应方向的空间里配置。`
})

async function unarchive(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = etagOf(row, 'workspace')
  if (!etag) {
    ElMessage.warning('这个空间的版本号还没取到，先刷新列表再试')
    return
  }
  try {
    await ElMessageBox.confirm(
      `解除归档「${row.name}」会让这个空间重新可新建、编辑、发布与触发。` +
        '按设计 §9.9.2，重新启用不会自动打开原来被暂停的调度计划，需要的话请到调度页逐个恢复。',
      '解除归档',
      { confirmButtonText: '确认解除', cancelButtonText: '取消', type: 'info' },
    )
  } catch (e) {
    return
  }
  try {
    await updateWorkspace(
      row.id,
      { status: 'active', expected_permission_revision: expected },
      etag,
    )
    ElMessage.success('空间已重新启用（旧调度计划不会自动恢复）')
    await reloadAll()
  } catch (e) {
    const hint = conflictText(e, '空间')
    if (hint) {
      ElMessage.error(hint)
      if (isVersionIssue(e)) await reloadAll()
    } else {
      ElMessage.error((e && e.message) || '解除归档失败，请稍后重试')
    }
  }
}

async function loadCandidates() {
  try {
    const data = await api.get('/users', { query: { page: 1, size: 200 } })
    candidates.value = Array.isArray(data?.items) ? data.items : Array.isArray(data) ? data : []
  } catch (e) {
    candidates.value = []
  }
}

async function loadMembers() {
  if (!activeId.value) return
  membersLoading.value = true
  membersError.value = null
  try {
    const data = await listMembers(activeId.value)
    members.value = data.items
    membersEtag.value = data.etag || ''
  } catch (e) {
    membersError.value = errInfo(e)
    members.value = []
    membersEtag.value = ''
  } finally {
    membersLoading.value = false
  }
}

function actionEntries(row) {
  const map = row && row.module_actions && typeof row.module_actions === 'object' ? row.module_actions : {}
  return Object.keys(map)
    .filter((key) => Array.isArray(map[key]) && map[key].length)
    .map((key) => ({ id: key, label: MODULE_META[key]?.label || key, actions: map[key] }))
}

function memberEtag(row) {
  if (row && typeof row.etag === 'string' && row.etag) return row.etag
  // 契约 §9.9.2 的成员列表 etag 形如 "workspace-members-N"；成员行本身不带 etag，
  // 一律用列表顶层那一个，不要自己拼 "member-N"（服务端 parse_if_match 只认前者）。
  return membersEtag.value || ''
}

function actionsOf(row) {
  const map = {}
  // 只初始化本空间方向允许的模块；历史数据里若带了别的模块，保留但不再提供勾选入口
  actionModuleIds.value.forEach((id) => {
    map[id] = []
  })
  const src = (row && row.module_actions) || {}
  Object.keys(src).forEach((id) => {
    if (Array.isArray(src[id])) map[id] = [...src[id]]
  })
  return map
}

function openAddMember() {
  memberEditing.value = false
  Object.assign(memberForm, { user_id: '', account: '', note: '', actions: actionsOf(null), etag: '' })
  memberFormOpen.value = true
}

function openMemberActions(row) {
  memberEditing.value = true
  Object.assign(memberForm, {
    user_id: row.user_id,
    account: row.account || row.name || row.user_id,
    note: row.note || '',
    actions: actionsOf(row),
    etag: memberEtag(row),
  })
  memberFormOpen.value = true
}

function onPickUser(id) {
  const hit = candidates.value.find((one) => one.id === id)
  memberForm.account = hit ? hit.account : ''
}

function allChecked(moduleId) {
  const list = BUSINESS_ACTIONS[moduleId] || []
  const picked = memberForm.actions[moduleId] || []
  return list.length > 0 && picked.length === list.length
}

function someChecked(moduleId) {
  const picked = memberForm.actions[moduleId] || []
  return picked.length > 0 && !allChecked(moduleId)
}

function checkAll(moduleId, on) {
  memberForm.actions[moduleId] = on ? (BUSINESS_ACTIONS[moduleId] || []).map((one) => one.id) : []
}

/** 空数组不写入：缺键即不授权，避免把「全空」写成显式授权 */
function compactActions() {
  const out = {}
  Object.keys(memberForm.actions).forEach((id) => {
    const list = memberForm.actions[id] || []
    if (list.length) out[id] = list
  })
  return out
}

async function submitMember() {
  if (!memberEditing.value && !memberForm.user_id) {
    ElMessage.warning('请选择要加入空间的管理账户')
    return
  }
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = memberEditing.value ? memberForm.etag : ''
  if (memberEditing.value && !etag) {
    ElMessage.warning('缺少成员版本号，请刷新成员列表后重试')
    return
  }
  saving.value = true
  try {
    await putMember(
      activeId.value,
      memberForm.user_id,
      {
        status: 'active',
        module_actions: compactActions(),
        note: memberForm.note || undefined,
        expected_permission_revision: expected,
      },
      etag,
    )
    ElMessage.success('空间动作已保存')
    memberFormOpen.value = false
    await Promise.all([loadMembers(), loadPermRevision()])
  } catch (e) {
    const hint = conflictText(e, '成员')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await Promise.all([loadMembers(), loadPermRevision()])
    } else if (e && e.err === 'workspace.member_in_use') {
      ElMessage.warning('该成员仍是资产责任人，先把责任移交出去再移除')
    } else if (e && (e.err === 'common.bad_param' || e.status === 400)) {
      ElMessage.warning('动作配置不合法：未知模块或动作会被拒绝，请重新勾选')
    } else {
      ElMessage.error((e && e.message) || '保存成员失败，请稍后重试')
    }
  } finally {
    saving.value = false
  }
}

async function toggleMember(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = memberEtag(row)
  if (!etag) {
    ElMessage.warning('缺少成员版本号，请刷新成员列表后重试')
    return
  }
  const next = row.status === 'active' ? 'removed' : 'active'
  if (next === 'removed') {
    try {
      await ElMessageBox.confirm(
        `把「${row.account}」移出这个空间后，他会立即失去该空间全部动作；已受理的执行仍用冻结配置跑完。重新加回不会自动恢复原来的动作。`,
        '移除成员',
        { confirmButtonText: '确认移除', cancelButtonText: '取消', type: 'warning' },
      )
    } catch (e) {
      return
    }
  }
  try {
    await putMember(
      activeId.value,
      row.user_id,
      { status: next, module_actions: next === 'removed' ? {} : actionsOf(row), expected_permission_revision: expected },
      etag,
    )
    ElMessage.success(next === 'removed' ? '已移出空间' : '已恢复到空间')
    await Promise.all([loadMembers(), loadPermRevision()])
  } catch (e) {
    const hint = conflictText(e, '成员')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await loadMembers()
    } else if (e && e.err === 'workspace.member_in_use') {
      ElMessage.warning('该成员仍是资产责任人，先移交责任再移除')
    } else {
      ElMessage.error((e && e.message) || '成员状态变更失败，请稍后重试')
    }
  }
}

/* ---------------- 业务分类 ---------------- */
const categories = ref([])
const catLoading = ref(false)
const catError = ref(null)
const catUnavailable = ref(false)
const catDraft = ref('')
const catDialogOpen = ref(false)
const catSaving = ref(false)

function openCatDialog() {
  catDraft.value = ''
  catDialogOpen.value = true
}


function unavailable(e) {
  return e && (e.status === 404 || e.status === 501 || e.err === 'common.not_implemented')
}

async function loadCategories() {
  if (!activeId.value) return
  catLoading.value = true
  catError.value = null
  catUnavailable.value = false
  try {
    const data = await listCategories(activeId.value)
    categories.value = data.items
  } catch (e) {
    categories.value = []
    if (unavailable(e)) catUnavailable.value = true
    else catError.value = errInfo(e)
  } finally {
    catLoading.value = false
  }
}

async function createCat() {
  const name = catDraft.value.trim()
  if (!name) {
    ElMessage.warning('请先输入分类名称')
    return
  }
  if (name.length > 128) {
    ElMessage.warning('分类名称不能超过 128 个字符')
    return
  }
  catSaving.value = true
  try {
    await createCategory(activeId.value, { name })
    ElMessage.success(`分类「${name}」已创建`)
    catDraft.value = ''
    catDialogOpen.value = false
    await loadCategories()
  } catch (e) {
    if (e && e.err === 'category.name_taken') ElMessage.warning('这个空间里已有同名分类，请换个名称')
    else if (e && e.err === 'common.bad_param') ElMessage.warning('分类名称不合法：不能为空，也不超过 128 个字符')
    else ElMessage.error((e && e.message) || '新建分类失败，请稍后重试')
  } finally {
    // 同理：新建分类复位 catSaving（F08）
    catSaving.value = false
  }
}

async function renameCat(row) {
  let name = ''
  try {
    const ret = await ElMessageBox.prompt('分类改名只影响显示名称，资产归属不变。', '分类改名', {
      confirmButtonText: '保存',
      cancelButtonText: '取消',
      inputValue: row.name,
      inputValidator: (v) => (v && v.trim() ? true : '名称不能为空'),
    })
    name = ret.value.trim()
  } catch (e) {
    return
  }
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = row.etag || (typeof row.revision === 'number' ? `category-${row.revision}` : '')
  if (!etag) {
    ElMessage.warning('缺少分类版本号，请刷新后重试')
    return
  }
  try {
    await updateCategory(activeId.value, row.id, { name, expected_permission_revision: expected }, etag)
    ElMessage.success('分类已改名')
    await loadCategories()
  } catch (e) {
    const hint = conflictText(e, '分类')
    if (hint) {
      ElMessage.warning(hint)
      if (isVersionIssue(e)) await loadCategories()
    } else if (e && e.err === 'category.name_taken') ElMessage.warning('这个空间里已有同名分类')
    else ElMessage.error((e && e.message) || '分类改名失败，请稍后重试')
  }
}

async function toggleShare(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  const etag = row.etag || (typeof row.revision === 'number' ? `category-${row.revision}` : '')
  if (!etag) {
    ElMessage.warning('缺少分类版本号，请刷新后重试')
    return
  }
  try {
    await updateCategory(activeId.value, row.id, { shared: !row.shared, expected_permission_revision: expected }, etag)
    ElMessage.success(row.shared ? '已取消共享：新引用不再建立，已有引用不受影响' : '已设为共享：非成员可发现并引用该分类下已发布版本')
    await loadCategories()
  } catch (e) {
    const hint = conflictText(e, '分类')
    if (hint) ElMessage.warning(hint)
    else ElMessage.error((e && e.message) || '共享开关保存失败，请稍后重试')
    if (isVersionIssue(e)) await loadCategories()
  }
}

async function removeCat(row) {
  const expected = permRevOrWarn()
  if (expected == null) return
  try {
    await ElMessageBox.confirm(
      `删除分类「${row.name}」前，这个空间里不能还有资产留在它下面。删除后不可恢复。`,
      '删除业务分类',
      { confirmButtonText: '确认删除', cancelButtonText: '取消', type: 'warning' },
    )
  } catch (e) {
    return
  }
  const etag = row.etag || (typeof row.revision === 'number' ? `category-${row.revision}` : '')
  if (!etag) {
    ElMessage.warning('缺少分类版本号，请刷新后重试')
    return
  }
  try {
    await deleteCategory(activeId.value, row.id, etag)
    ElMessage.success('分类已删除')
    await loadCategories()
  } catch (e) {
    const hint = conflictText(e, '分类')
    if (hint) ElMessage.warning(hint)
    else if (e && e.err === 'category.not_empty') ElMessage.warning('这个分类下还有资产，先把资产移到别的分类再删除')
    else ElMessage.error((e && e.message) || '删除分类失败，请稍后重试')
    if (isVersionIssue(e)) await loadCategories()
  }
}

/* ---------------- 跨空间引用 ---------------- */
const references = ref([])
const refLoading = ref(false)
const refError = ref(null)
const refUnavailable = ref(false)
const sourceSpaces = ref([])
const refForm = reactive({
  source_workspace_id: '',
  source_asset_kind: 'operator',
  source_asset_id: '',
  source_version_id: '',
  target_module: 'model',
})

const refFormReady = computed(
  () =>
    !!refForm.source_workspace_id &&
    !!refForm.source_asset_id.trim() &&
    !!refForm.source_version_id.trim() &&
    !!refForm.target_module,
)

const targetModules = computed(() => {
  const dir = active.value?.direction
  if (dir === 'flow') return [{ value: 'flow', label: '流程' }]
  if (dir === 'model') return [{ value: 'model', label: '模型' }]
  return [
    { value: 'model', label: '模型' },
    { value: 'flow', label: '流程' },
  ]
})

async function loadSourceSpaces() {
  try {
    const [ops, models] = await Promise.all([
      listWorkspaces({ direction: 'operator', page: 1, size: 200 }),
      listWorkspaces({ direction: 'model', page: 1, size: 200 }),
    ])
    sourceSpaces.value = [...ops.items, ...models.items].filter((one) => one.status === 'active')
  } catch (e) {
    sourceSpaces.value = []
  }
}

async function loadReferences() {
  if (!activeId.value) return
  refLoading.value = true
  refError.value = null
  refUnavailable.value = false
  try {
    const data = await listReferences(activeId.value)
    references.value = data.items
  } catch (e) {
    references.value = []
    if (unavailable(e)) refUnavailable.value = true
    else refError.value = errInfo(e)
  } finally {
    refLoading.value = false
  }
}

/** 概览统计里的引用数：接口不可用/加载失败时显示「—」，不把未知当 0。 */
const refStatText = computed(() => {
  if (refLoading.value) return '…'
  if (refUnavailable.value || refError.value) return '—'
  return fmtInt(references.value.length)
})
const refStatTitle = computed(() => {
  if (refUnavailable.value) return '后端未提供引用接口'
  if (refError.value) return '引用列表加载失败'
  return `已建立 ${references.value.length} 条跨空间引用`
})

function refStateText(state) {
  if (state === 'active') return '生效中'
  if (state === 'revoked') return '已撤销'
  if (state === 'invalid') return '已失效'
  return state || '—'
}

function refTagType(state) {
  if (state === 'active') return 'success'
  if (state === 'invalid') return 'danger'
  return 'info'
}

async function createRef() {
  if (!refFormReady.value) return
  saving.value = true
  try {
    await createReference(activeId.value, {
      source_workspace_id: refForm.source_workspace_id,
      source_asset_kind: refForm.source_asset_kind,
      source_asset_id: refForm.source_asset_id.trim(),
      source_version_id: refForm.source_version_id.trim(),
      target_module: refForm.target_module,
    })
    ElMessage.success('引用已建立：后续按这个固定版本解析')
    refForm.source_asset_id = ''
    refForm.source_version_id = ''
    await loadReferences()
  } catch (e) {
    if (e && e.status === 404) ElMessage.warning('来源资产或版本不存在，或者你看不到它；请确认空间与版本 ID')
    else if (e && e.status === 403) ElMessage.warning('缺少权限：来源需要算子/模型的「使用」与「查看」，目标需要模型/流程的「修改」')
    else ElMessage.error((e && e.message) || '建立引用失败，请稍后重试')
  } finally {
    saving.value = false
  }
}

async function revokeRef(row) {
  try {
    await ElMessageBox.confirm(
      '撤销后，这个空间的新构建/发布不能再使用该引用；已经受理的执行仍按冻结版本跑完。',
      '撤销引用',
      { confirmButtonText: '确认撤销', cancelButtonText: '取消', type: 'warning' },
    )
  } catch (e) {
    return
  }
  const etag = row.etag || (typeof row.revision === 'number' ? `reference-${row.revision}` : '')
  if (!etag) {
    ElMessage.warning('缺少引用版本号，请刷新后重试')
    return
  }
  try {
    await revokeReference(activeId.value, row.reference_id, etag)
    ElMessage.success('引用已撤销')
    await loadReferences()
  } catch (e) {
    const hint = conflictText(e, '引用')
    if (hint) ElMessage.warning(hint)
    else ElMessage.error((e && e.message) || '撤销引用失败，请稍后重试')
    if (isVersionIssue(e)) await loadReferences()
  }
}

onMounted(reloadAll)
</script>

<style scoped>
/* ── 页结构：统计 → 清单卡 → 页脚（同 Audits.vue） ─────────────────── */
/* 抽屉头：状态徽标 + 空间 ID 在左，归档入口贴右（与节点详情同一排布） */
.ws-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  margin: -4px 0 12px;
}
.ws-head-main {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  min-width: 0;
}
.ws-head-actions { flex: 0 0 auto; }
.ov-stats { margin-bottom: 4px; }

.stat-card {
  margin-bottom: var(--dfc-gap);
}

.table-card {
  display: flex;
  flex-direction: column;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
  overflow: hidden;
}

.table-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--dfc-gap-sm);
  padding: 12px 16px;
  border-bottom: 1px solid var(--dfc-line);
  flex-wrap: wrap;
}

.table-title {
  display: flex;
  align-items: baseline;
  gap: 8px;
  flex-wrap: wrap;
  min-width: 0;
}

.section-title {
  margin: 0;
  font-size: 13.5px;
  font-weight: 600;
  line-height: 20px;
  color: var(--dfc-text);
}

.table-counts {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  color: var(--dfc-text-2);
}

.table-counts strong {
  font-size: 16px;
  color: var(--dfc-text);
}

/* 清单整行可点：行指针 + 名称用链接色，暗示点开右侧详情 */
.dfc-list-table :deep(.el-table__row) {
  cursor: pointer;
}

.ws-name.link {
  color: var(--el-color-primary);
}

.is-clickable {
  cursor: pointer;
}

/* 可点开的名称统一用链接色；.ws-name 在下方还会覆盖一次正文色，这里用两段选择器压住 */
.link {
  color: var(--el-color-primary);
}
.toolbar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  padding: 14px 16px 16px;
  margin-bottom: 2px;
}

.dfc-list-table .op-col .cell,
.op-col .cell {
  /* 与其它页面一致：保留 Element 默认右内边距 12px，不贴边 */
  /* 操作列是按钮组，不能按文本省略：会截成「…」 */
  overflow: visible;
  text-overflow: clip;
}

.edit-footer {
  display: flex;
  align-items: center;
  gap: 8px;
}

.grow {
  flex: 1 1 auto;
}

.hint {
  font-size: 12px;
}

/* 页脚：左侧一句灰字 + 右侧分页，均不撑破窄屏 */
.table-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--dfc-gap-sm);
  padding: 12px 16px;
  border-top: 1px solid var(--dfc-line);
  flex-wrap: wrap;
}

.pager {
  display: flex;
  flex: 0 1 auto;
  min-width: 0;
  max-width: 100%;
  overflow-x: auto;
}

/* 归档页：字段面板 + 底部按钮 */
.detail-fields {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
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

.detail-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.cell-name {
  max-width: 100%;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
  font-weight: 600;
  color: var(--dfc-text);
}

/* ── 名称 + 方向同组单元格 ─────────────────────────────── */
.ws-name-col .cell {
  padding-right: 16px;
}

.ws-name {
  font-weight: 600;
  color: var(--dfc-text);
  line-height: 20px;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.ws-meta {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-top: 2px;
  min-width: 0;
  line-height: 18px;
}

.ws-dir {
  flex: 0 0 auto;
  display: inline-flex;
  align-items: center;
  height: 18px;
  padding: 0 6px;
  border-radius: var(--dfc-radius-xs);
  border: 1px solid var(--dfc-line-strong);
  background: var(--dfc-surface-2);
  color: var(--dfc-text-2);
  font-size: 11.5px;
  white-space: nowrap;
}

.ws-id {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--dfc-text-3);
}

.ws-time {
  line-height: 18px;
  white-space: nowrap;
  color: var(--dfc-text-2);
  font-variant-numeric: tabular-nums;
}

.ws-time-sub {
  line-height: 16px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
  white-space: nowrap;
  font-variant-numeric: tabular-nums;
}

/* 操作列：三个中文文字按钮（编辑 / 删除 / 归档），靠右对齐、不换行 */
/* 布局与配色统一由全局 .row-actions 提供（list-table.css），此处不再另写一套 */

/* 成员/分类/版本三列成组：统一右间距，避免数字贴在一起 */
:deep(.num-col) .cell {
  padding-right: 12px;
}

:deep(.num-col) .el-table__cell {
  padding-right: 12px;
}

.small {
  font-size: 12px;
}

.form-hint {
  margin-top: 4px;
  font-size: 12px;
  line-height: 1.6;
}

.drawer-toolbar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 10px;
}

.cell-chips {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
  min-height: 22px;
  line-height: 22px;
}
.cell-chips .pill { height: 22px; line-height: 22px; box-sizing: border-box; }
/* pill 不参与收缩：列宽已按实测宽留足，这里再加一道「不压扁、不换行」，
   防止窄屏/字号放大后又被 .cell 的 ellipsis 补「…」。时间列同样强制单行。 */
:deep(.el-table .cell > .pill),
:deep(.cell-chips .pill) {
  flex: 0 0 auto;
  white-space: nowrap;
}

:deep(.ws-time) {
  white-space: nowrap;
}

/* 账号单元格第二行（姓名）：单行省略，不再把行高顶起来 */
.cell-sub {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.status-text { font-size: 13px; font-weight: 600; white-space: nowrap; }
.status-text.is-ok { color: var(--dfc-primary); }
.status-text.is-bad { color: var(--dfc-danger); }
.status-text.is-idle { color: var(--dfc-text-2); font-weight: 400; }

.action-groups {
  width: 100%;
  max-height: 320px;
  overflow: auto;
  padding-right: 6px;
}

.action-group {
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  padding: 8px 10px;
  margin-bottom: 8px;
}

.action-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 4px;
}

.action-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text-2);
}

.ref-form :deep(.el-input) {
  flex: 0 0 auto;
}

@media (max-width: 640px) {
  .toolbar {
    align-items: stretch;
  }
  .toolbar :deep(.el-select),
  .toolbar :deep(.el-input) {
    width: 100% !important;
  }
  .toolbar .grow {
    display: none;
  }
  .toolbar > .dim {
    width: 100%;
    white-space: normal;
  }
}
</style>
