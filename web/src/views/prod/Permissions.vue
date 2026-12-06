<!--
  系统 · 权限管理
  契约：docs/design/接口契约.md §9.7（账户 / 角色）、§9.9.1（17 模块开关 + 空间动作）

  · GET /permissions → {permission_revision, module_ids:[17], roles:[{key,name,modules:{<module>:bool}}]}
      · 角色只授「17 个模块能不能进」：业务 8（数据源/模型/算子/血缘/资源/流程/执行日志/运行监控）
        + 平台 9（总览/总线/节点/告警/系统状态/工作空间/身份/审计/设置），每个开关只有开/关
      · 后端不再提供旧三态矩阵，读不到模块布尔按无权限处理
  · PUT /permissions/{role} {modules: 恰 17 项 boolean, expected_permission_revision}
      → {role, modules, permission_revision}
      · 409 permission.version_conflict → 提示「权限已被他人修改，请刷新」
      · 内置角色（超级管理员 / 审计员）由平台固定，开关不可动
  · 模块只决定「能不能进功能」；能不能改某个对象看空间动作（成员页维护 module_actions）。
  · 无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <h1 class="page-title">权限管理</h1>
        <p class="page-desc">管理账号、角色，以及每个角色能进入哪些模块。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loadingUsers" @click="loadUsers">刷新</el-button>
      </div>
    </div>

    <el-tabs v-model="tab" class="perm-tabs">
      <!-- ============ 用户 ============ -->
      <el-tab-pane label="用户" name="users">
        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot"></span>账号列表</div>
            <div class="flex gap8">
              <el-input v-model="userKeyword" size="small" clearable placeholder="账号 / 姓名" style="width: 180px" />
              <el-button v-if="canWrite" size="small" type="primary" @click="openUser()">新增用户</el-button>
            </div>
          </div>
          <div v-if="userError" class="card-body tight error-pad">
            <ErrorAlert :error="userError" @retry="loadUsers">
              <template #hint>
                <span v-if="userError.err === 'user.exists'" class="hint-warn">账号已存在，换一个账号名。</span>
                <span v-else-if="userError.err === 'user.role_locked'" class="hint-warn">
                  最后一个超级管理员不能降级
                </span>
                <span v-else-if="userError.err === 'user.role_conflict'" class="hint-warn">
                  该用户正被其它操作改动，刷新后按最新状态重试。
                </span>
              </template>
            </ErrorAlert>
          </div>
          <div class="card-body flush">
            <div class="table-scroll">
              <el-table v-loading="loadingUsers" :data="shownUsers" size="small" row-key="id" class="users-table dfc-list-table">
                <el-table-column type="expand" width="44">
                  <template #default="{ row }">
                    <div class="user-more">
                      <div class="um-item"><span class="um-k">工号</span><span class="um-v mono">{{ row.employee_no || '—' }}</span></div>
                      <div class="um-item"><span class="um-k">部门</span><span class="um-v">{{ row.dept || '—' }}</span></div>
                      <div class="um-item"><span class="um-k">职务</span><span class="um-v">{{ row.title || '—' }}</span></div>
                      <div class="um-item"><span class="um-k">邮箱</span><span class="um-v mono">{{ row.email || '—' }}</span></div>
                      <div class="um-item"><span class="um-k">电话</span><span class="um-v mono">{{ row.phone || '—' }}</span></div>
                      <div class="um-item wide"><span class="um-k">备注</span><span class="um-v">{{ row.remark || '—' }}</span></div>
                      <div class="um-item"><span class="um-k">创建</span><span class="um-v">{{ fullTime(row.created_at) }}</span></div>
                      <div class="um-item"><span class="um-k">最近修改</span><span class="um-v">{{ row.updated_by || '—' }} · {{ fullTime(row.updated_at) }}</span></div>
                      <div class="um-item"><span class="um-k">口令变更</span><span class="um-v">{{ row.password_changed_at ? fullTime(row.password_changed_at) : '未变更' }}</span></div>
                      <div class="um-item"><span class="um-k">强制改密</span><span class="um-v">{{ row.must_change_password ? '是' : '否' }}</span></div>
                      <div class="um-item"><span class="um-k">停用</span><span class="um-v">{{ row.disabled_at ? `${row.disabled_by || '—'} · ${fullTime(row.disabled_at)}` : '未停用' }}</span></div>
                    </div>
                  </template>
                </el-table-column>
                <el-table-column label="账号" min-width="190">
                  <template #default="{ row }">
                    <div class="cell-main mono">{{ row.account }}</div>
                    <div class="cell-sub mono break-all">{{ row.id }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="姓名 / 工号" min-width="150">
                  <template #default="{ row }">
                    <div class="cell-main">{{ row.name || '—' }}</div>
                    <div class="cell-sub mono">{{ row.employee_no || '—' }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="角色" min-width="200">
                  <template #default="{ row }">
                    <span class="pill">
                      <span class="dot-sm" :style="{ background: roleColor(row.role) || 'currentColor' }"></span>
                      {{ row.role_title || row.role || '—' }}
                    </span>
                    <div class="cell-sub mono">{{ row.role || '—' }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="状态" min-width="135">
                  <template #default="{ row }">
                    <span class="pill" :class="row.status === '启用' ? 'ok' : ''">
                      <span class="dot-sm"></span>{{ row.status || '未知' }}
                    </span>
                    <div v-if="row.disabled_at" class="cell-sub">{{ row.disabled_by || '—' }} 停用 · {{ fullTime(row.disabled_at) }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="最近登录" min-width="180">
                  <template #default="{ row }">
                    <div class="cell-main mono small">{{ row.last_login || '—' }}</div>
                    <div class="cell-sub mono">来源 {{ row.last_login_ip || '—' }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="操作" align="left" width="150" fixed="right" class-name="col-ops">
                  <template #default="{ row }">
                    <div class="row-actions">
                      <el-button v-if="canWrite" link size="small" type="primary" @click="openUser(row)">编辑</el-button>
                      <el-button v-if="canWrite" link size="small" type="danger" @click="doReset(row)">重置口令</el-button>
                      <el-button v-if="canWrite" link size="small" type="danger" @click="doDeleteUser(row)">删除</el-button>
                    </div>
                  </template>
                </el-table-column>
                <template #empty>
                  <div class="empty-box table-empty">
                    <div class="empty-icon">☰</div>
                    <div class="empty-title">没有用户</div>
                    <div class="empty-desc">调整搜索关键字；或新增一个账号并分配角色。</div>
                  </div>
                </template>
              </el-table>
            </div>
          </div>
        </div>
      </el-tab-pane>

      <!-- ============ 角色 ============ -->
      <el-tab-pane label="角色" name="roles">
        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot"></span>角色列表</div>
            <div class="flex gap8 items-center">
              <span class="dim small num">自定义角色 {{ customRoleCount }} / 20</span>
              <el-button v-if="canWrite" size="small" type="primary" @click="openRole()">新增角色</el-button>
            </div>
          </div>
          <div v-if="roleError" class="card-body tight error-pad">
            <ErrorAlert :error="roleError" @retry="loadRoles">
              <template #hint>
                <span v-if="roleError.err === 'role.exists'" class="hint-warn">角色 key 已存在。</span>
                <span v-else-if="roleError.err === 'role.limit_exceeded'" class="hint-warn">自定义角色已达 20 个上限。</span>
                <span v-else-if="roleError.err === 'role.builtin_locked'" class="hint-warn">内置角色的名称不能改，描述、备注和颜色可以改。</span>
                <span v-else-if="roleError.err === 'role.in_use'" class="hint-warn">还有用户属于该角色，先把这些用户改到别的角色。</span>
                <span v-else-if="roleError.err === 'perm.reserved_group'" class="hint-warn">该角色 key 属于保留名，不能自定义占用。</span>
              </template>
            </ErrorAlert>
          </div>
          <div class="card-body flush">
            <div class="table-scroll">
              <el-table class="dfc-list-table" v-loading="loadingRoles" :data="displayRolesList" size="small" row-key="key">
                <el-table-column type="expand" width="44">
                  <template #default="{ row }">
                    <div class="user-more">
                      <div class="um-item"><span class="um-k">创建人</span><span class="um-v">{{ row.created_by || (row.builtin ? '内置' : '—') }}</span></div>
                      <div class="um-item"><span class="um-k">创建时间</span><span class="um-v">{{ fullTime(row.created_at) }}</span></div>
                      <div class="um-item"><span class="um-k">最近修改</span><span class="um-v">{{ row.updated_by || '—' }} · {{ row.updated_at ? fullTime(row.updated_at) : '未修改' }}</span></div>
                      <div class="um-item"><span class="um-k">复制自</span><span class="um-v mono">{{ row.copy_from || '—' }}</span></div>
                      <div class="um-item wide"><span class="um-k">备注</span><span class="um-v">{{ row.remark || '—' }}</span></div>
                    </div>
                  </template>
                </el-table-column>
                <el-table-column label="标识" min-width="170">
                  <template #default="{ row }"><span class="mono small">{{ row.key }}</span></template>
                </el-table-column>
                <el-table-column label="名称" min-width="160">
                  <template #default="{ row }">{{ row.name || '—' }}</template>
                </el-table-column>
                <el-table-column prop="desc" label="说明" min-width="200">
                  <template #default="{ row }">{{ row.desc || '—' }}</template>
                </el-table-column>
                <el-table-column label="备注" min-width="180">
                  <template #default="{ row }">
                    <span class="ellip" :title="row.remark || ''">{{ row.remark || '—' }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="类型" min-width="120">
                  <template #default="{ row }">
                    <span class="pill" :class="row.builtin ? 'info' : 'ok'">
                      <span class="dot-sm"></span>{{ row.builtin ? '内置' : '自定义' }}
                    </span>
                  </template>
                </el-table-column>
                <el-table-column label="用户数" min-width="110" align="right">
                  <template #default="{ row }"><span class="num">{{ fmtInt(row.user_count) }}</span></template>
                </el-table-column>
                <el-table-column label="操作" width="150" fixed="right" align="left" class-name="col-ops">
                  <template #default="{ row }">
                    <div class="row-actions">
                      <!-- 内置角色只锁名称（标识与名称是契约里的稳定引用），说明/备注/颜色可改：
                           所以「编辑」对内置角色保持可用，只有「删除」禁用。 -->
                      <el-button v-if="canWrite" link size="small" type="primary" @click="openRole(row)">编辑</el-button>
                      <el-button v-if="canWrite" link size="small" type="danger" :disabled="row.builtin" @click="doDeleteRole(row)">
                        删除
                      </el-button>
                    </div>
                  </template>
                </el-table-column>
                <template #empty>
                  <div class="empty-box table-empty">
                    <div class="empty-icon">☰</div>
                    <div class="empty-title">没有角色</div>
                    <div class="empty-desc">内置角色由服务端初始化；也可以新增一个自定义角色。</div>
                  </div>
                </template>
              </el-table>
            </div>
          </div>
        </div>
      </el-tab-pane>

      <!-- ============ 模块权限（契约 §9.9.1：17 个模块 × 开/关） ============ -->
      <el-tab-pane label="模块权限" name="matrix">
        <section class="card perm-card">
          <div class="card-head">
            <div class="card-title">
              <span class="dot"></span>模块权限
              <span class="card-sub">17 个模块 · 业务 8 + 平台 9 · 首列与角色表头冻结，行列可分别滚动</span>
            </div>
            <div class="toolbar">
              <el-input
                v-model="moduleSearch"
                class="matrix-search"
                size="small"
                clearable
                placeholder="搜索模块名称或标识"
              />
              <el-button v-if="moduleSearch" size="small" text @click="moduleSearch = ''">清除</el-button>
              <el-button
                v-if="canWrite"
                size="small"
                type="primary"
                :disabled="!dirtyCount"
                :loading="permSaving"
                :title="dirtyCount ? `共 ${dirtyCount} 个开关，涉及 ${dirtyRoles.length} 个角色` : '还没有改动'"
                @click="savePerm"
              >保存（{{ dirtyCount }}）</el-button>
              <span v-else class="tag-mini lock">只读</span>
            </div>
          </div>

          <div class="matrix-legend">
            <span class="lg-item">
              <span class="lg-dot business"></span>
              业务模块：本开关之外，还需要对应空间的成员资格与空间动作
            </span>
            <span class="lg-item">
              <span class="lg-dot platform"></span>
              平台模块：不按空间授权，操作策略由平台固定
            </span>
            <span class="lg-spacer"></span>
            <span class="dim small nowrap">
              {{ permRoles.length }} 个角色 · 可编辑 {{ editableRoleCount }} 个
            </span>
          </div>

          <el-alert
            v-if="!canWrite"
            class="mb12"
            type="info"
            :closable="false"
            show-icon
            title="只读视图：模块权限只能由超级管理员修改。"
          />

          <ErrorAlert v-if="permError" :error="permError" class="matrix-alert" @retry="loadPerm">
            <template #hint>
              <span v-if="permError.err === 'perm.role_builtin_locked'" class="hint-warn">
                内置角色的权限由平台固定，不能修改。
              </span>
              <span v-else-if="permError.err === 'permission.version_conflict'" class="hint-warn">
                权限已被他人修改，请刷新后重新提交。
              </span>
            </template>
          </ErrorAlert>

          <div class="matrix-scroll">
            <el-table
              :data="searchableModules"
              size="small"
              border
              class="matrix-table dfc-list-table"
              :max-height="matrixMaxHeight"
              :row-class-name="moduleRowClass"
              :empty-text="matrixEmptyText"
            >
              <el-table-column label="模块" width="264" fixed="left" class-name="module-col">
                <template #header>
                  <span class="col-head">模块</span>
                  <span class="col-head-sub">{{ searchableModules.length }} / {{ MODULE_IDS.length }}</span>
                </template>
                <template #default="{ row }">
                  <div class="module-cell">
                    <span class="scope-chip" :class="moduleScope(row)">{{ scopeLabel(row) }}</span>
                    <span class="cell-main">{{ moduleLabel(row) }}</span>
                  </div>
                  <div class="cell-sub mono">{{ row }}</div>
                </template>
              </el-table-column>
              <el-table-column
                v-for="role in permRoles"
                :key="role.key"
                :min-width="128"
                align="center"
              >
                <template #header>
                  <div class="role-head-wrap">
                    <span class="role-head" :title="roleHeadTitle(role)">{{ role.name || role.key }}</span>
                    <span class="tag-mini" :class="roleLocked(role) ? 'lock' : 'editable'">
                      {{ roleLocked(role) ? '固定' : '可编辑' }}
                    </span>
                  </div>
                </template>
                <template #default="{ row }">
                  <el-switch
                    :model-value="moduleOn(role.key, row)"
                    size="small"
                    :disabled="!canWrite || roleLocked(role)"
                    :title="switchTitle(role, row)"
                    @update:model-value="(v) => setModule(role.key, row, v)"
                  />
                </template>
              </el-table-column>
            </el-table>
          </div>

          <div class="matrix-foot">
            <span>开关打开 = 该角色可访问该模块；业务模块的实际读写另受空间成员资格与空间动作限制。</span>
            <span class="dim">改动按角色成批提交，一次保存只用一个权限修订号。</span>
          </div>
        </section>
      </el-tab-pane>
    </el-tabs>

    <!-- 用户新增 / 编辑 -->
    <el-dialog v-model="userOpen" :title="userForm.id ? '编辑用户' : '新增用户'" width="560px">
      <ErrorAlert v-if="userFormError" :error="userFormError" class="mb12" />
      <el-form label-width="82px" size="small">
        <el-form-item label="账号" required>
          <el-input v-model="userForm.account" :disabled="!!userForm.id" placeholder="登录账号" />
        </el-form-item>
        <el-form-item label="姓名" required>
          <el-input v-model="userForm.name" maxlength="128" placeholder="真实姓名" />
        </el-form-item>
        <el-form-item label="角色">
          <el-select v-model="userForm.role" style="width: 100%" placeholder="默认：普通用户">
            <el-option v-for="r in displayRolesList" :key="r.key" :value="r.key" :label="`${r.name || r.key}（${r.key}）`" />
          </el-select>
        </el-form-item>
        <el-form-item v-if="!userForm.id" label="初始口令">
          <el-input v-model="userForm.password" placeholder="留空则由服务端生成一次性口令" />
        </el-form-item>
        <el-form-item v-if="userForm.id" label="状态">
          <el-select v-model="userForm.status" style="width: 100%">
            <el-option value="启用" label="启用" />
            <el-option value="禁用" label="禁用" />
          </el-select>
        </el-form-item>
        <el-collapse class="user-more">
          <el-collapse-item name="more">
            <template #title>
              <span class="user-more-title">更多信息 {{ filledExtra }}</span>
            </template>
            <el-form-item label="部门">
              <el-input v-model="userForm.dept" maxlength="128" placeholder="可选，≤128" />
            </el-form-item>
            <el-form-item label="工号">
              <el-input v-model="userForm.employee_no" maxlength="64" placeholder="可选，≤64" />
            </el-form-item>
            <el-form-item label="职务">
              <el-input v-model="userForm.title" maxlength="128" placeholder="可选，≤128" />
            </el-form-item>
            <el-form-item label="邮箱">
              <el-input v-model="userForm.email" maxlength="254" placeholder="可选，≤254" />
            </el-form-item>
            <el-form-item label="电话">
              <el-input v-model="userForm.phone" maxlength="32" placeholder="可选，≤32" />
            </el-form-item>
            <el-form-item label="备注">
              <el-input
                v-model="userForm.remark"
                type="textarea"
                :rows="2"
                maxlength="1000"
                show-word-limit
                placeholder="可选，≤1000"
              />
            </el-form-item>
          </el-collapse-item>
        </el-collapse>
      </el-form>
      <template #footer>
        <el-button size="small" @click="userOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="userSaving" @click="saveUser">保存</el-button>
      </template>
    </el-dialog>

    <!-- 一次性口令展示 -->
    <el-dialog v-model="secretOpen" title="一次性口令" width="440px">
      <div class="dim small mb12">口令只显示一次，请尽快转交</div>
      <div class="secret-box mono">{{ secretText }}</div>
      <template #footer>
        <el-button size="small" @click="copyText(secretText)">复制</el-button>
        <el-button size="small" type="primary" @click="secretOpen = false">我已记下</el-button>
      </template>
    </el-dialog>

    <!-- 角色新增 / 编辑 -->
    <el-dialog v-model="roleOpen" :title="roleForm.editing ? '编辑角色' : '新增角色'" width="480px">
      <ErrorAlert v-if="roleFormError" :error="roleFormError" class="mb12" />
      <div v-if="roleForm.editing && roleOrigin" class="role-origin">
        <span>创建 {{ roleOrigin.created_by || (roleOrigin.builtin ? '内置' : '—') }}<template v-if="roleOrigin.created_at"> · {{ fullTime(roleOrigin.created_at) }}</template></span>
        <span>最近修改 {{ roleOrigin.updated_by || '—' }} · {{ roleOrigin.updated_at ? fullTime(roleOrigin.updated_at) : '未修改' }}</span>
        <span v-if="roleOrigin.copy_from">复制自 <code>{{ roleOrigin.copy_from }}</code></span>
      </div>
      <el-form label-width="82px" size="small">
        <el-form-item label="角色标识" :required="!roleForm.editing">
          <el-input v-model="roleForm.key" :disabled="roleForm.editing" placeholder="小写字母开头，如 data_steward" />
        </el-form-item>
        <el-form-item label="名称" :required="!roleForm.builtin">
          <el-input v-model="roleForm.name" :disabled="roleForm.builtin" placeholder="中文角色名" />
          <div v-if="roleForm.builtin" class="dim small">
            内置角色的名称不能改，描述、备注和颜色可以改。
          </div>
        </el-form-item>
        <el-form-item label="说明">
          <el-input v-model="roleForm.desc" type="textarea" :rows="2" maxlength="1000" placeholder="可选" />
        </el-form-item>
        <el-form-item label="备注">
          <el-input
            v-model="roleForm.remark"
            type="textarea"
            :rows="2"
            maxlength="1000"
            show-word-limit
            placeholder="可选"
          />
        </el-form-item>
        <el-form-item label="标识色">
          <el-select v-model="roleForm.color" clearable style="width: 100%" placeholder="用于用户列表里角色标签的小圆点">
            <el-option v-for="c in ROLE_COLORS" :key="c.value" :value="c.value" :label="c.label">
              <span class="color-opt"><span class="dot-sm" :style="{ background: c.hex }"></span>{{ c.label }}</span>
            </el-option>
          </el-select>
        </el-form-item>
        <el-form-item v-if="!roleForm.editing" label="复制自">
          <el-select v-model="roleForm.copy_from" clearable style="width: 100%" placeholder="可选：从现有角色复制矩阵">
            <el-option v-for="r in displayRolesList" :key="r.key" :value="r.key" :label="`${r.name || r.key}（${r.key}）`" />
          </el-select>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="roleOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="roleSaving" @click="saveRole">保存</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { arrayOf, copyText, errInfo } from '@/utils/prod'
import { fmtInt, fullTime } from '@/utils/format'
import { useSession } from '@/stores/session'
import {
  MODULE_GROUPS,
  MODULE_IDS,
  MODULE_META,
  emptyModules,
  getPermissions,
  normalizeModules,
  putRolePermissions,
} from '@/api/permissions'

const session = useSession()
// 权限矩阵只由超级用户维护（契约 §9.9.1 的 identity.manage 是服务端锁定动作）。
// 保留旧的 session.can 判断做兼容：旧会话里没有稳定 ID 时它仍能给出结论。
const canWrite = computed(
  () => session.user?.role === 'super' || session.can('identity.manage', 'maintenance'),
)

const tab = ref('users')

/* ---------------- 用户 ---------------- */
const users = ref([])
const loadingUsers = ref(false)
const userError = ref(null)
const userKeyword = ref('')
const userOpen = ref(false)
const userSaving = ref(false)
const userFormError = ref(null)
const userForm = reactive({
  id: '',
  account: '',
  name: '',
  dept: '',
  role: '',
  password: '',
  status: '启用',
  // 契约 §9.6.7 的资料列：省略=保持原值，显式空串=清除（服务端 _optional_text 归一）
  employee_no: '',
  title: '',
  email: '',
  phone: '',
  remark: '',
})

const secretOpen = ref(false)
const secretText = ref('')

const filledExtra = computed(() => {
  const n = [userForm.dept, userForm.employee_no, userForm.title, userForm.email, userForm.phone, userForm.remark].filter(
    (v) => String(v || '').trim().length > 0,
  ).length
  return n > 0 ? `，已填 ${n} 项` : ''
})

const shownUsers = computed(() => {
  const kw = userKeyword.value.trim().toLowerCase()
  if (!kw) return users.value
  return users.value.filter(
    (u) => String(u.account || '').toLowerCase().includes(kw) || String(u.name || '').toLowerCase().includes(kw),
  )
})

async function loadUsers() {
  loadingUsers.value = true
  userError.value = null
  try {
    users.value = arrayOf(await api.get('/users'))
  } catch (e) {
    userError.value = errInfo(e)
    users.value = []
  } finally {
    loadingUsers.value = false
  }
}

function openUser(row) {
  userFormError.value = null
  if (row) {
    userForm.id = row.id
    userForm.account = row.account || ''
    userForm.name = row.name || ''
    userForm.dept = row.dept || ''
    userForm.role = row.role || ''
    userForm.password = ''
    userForm.status = row.status || '启用'
    userForm.employee_no = row.employee_no || ''
    userForm.title = row.title || ''
    userForm.email = row.email || ''
    userForm.phone = row.phone || ''
    userForm.remark = row.remark || ''
  } else {
    userForm.id = ''
    userForm.account = ''
    userForm.name = ''
    userForm.dept = ''
    userForm.role = ''
    userForm.password = ''
    userForm.status = '启用'
    userForm.employee_no = ''
    userForm.title = ''
    userForm.email = ''
    userForm.phone = ''
    userForm.remark = ''
  }
  userOpen.value = true
}

async function saveUser() {
  userSaving.value = true
  userFormError.value = null
  try {
    const expected = await permRevisionForWrite()
    if (userForm.id) {
      const body = {
        name: userForm.name,
        dept: userForm.dept,
        status: userForm.status,
        employee_no: userForm.employee_no,
        title: userForm.title,
        email: userForm.email,
        phone: userForm.phone,
        remark: userForm.remark,
        expected_permission_revision: expected,
      }
      if (userForm.role) body.role = userForm.role
      await api.put(`/users/${encodeURIComponent(userForm.id)}`, body)
      ElMessage.success('用户已更新')
    } else {
      const body = {
        account: userForm.account.trim(),
        name: userForm.name.trim(),
        dept: userForm.dept.trim(),
        employee_no: userForm.employee_no,
        title: userForm.title,
        email: userForm.email,
        phone: userForm.phone,
        remark: userForm.remark,
        expected_permission_revision: expected,
      }
      if (userForm.role) body.role = userForm.role
      if (userForm.password.trim()) body.password = userForm.password.trim()
      // 契约 §9.9.1：POST /users 必须带 Idempotency-Key（显式给口令也不豁免）
      const res = await api.idempotentPost('/users', body)
      ElMessage.success('用户已创建')
      // 契约：未传 password 时返回 {user, initial_password}，必须展示给人
      if (res && res.initial_password) {
        secretText.value = res.initial_password
        secretOpen.value = true
      }
    }
    userOpen.value = false
    loadUsers()
    // 用户写入会推进全局 permission_revision，这里同步取回新版本，
    // 免得下一次写入拿旧基线被 409 挡回来。
    loadPerm()
  } catch (e) {
    userFormError.value = isPermConflict(e) ? await explainPermConflict(e, '保存用户') : errInfo(e)
  } finally {
    userSaving.value = false
  }
}

async function doReset(row) {
  try {
    await ElMessageBox.confirm(`重置 ${row.account} 的口令？旧口令立即失效。`, '重置口令', {
      type: 'warning',
      confirmButtonText: '重置',
      cancelButtonText: '取消',
    })
  } catch (e) {
    return
  }
  try {
    const res = await api.action(`/users/${encodeURIComponent(row.id)}/reset`, {})
    secretText.value = res?.password || ''
    secretOpen.value = true
    if (res?.note) ElMessage.info(res.note)
  } catch (e) {
    userError.value = errInfo(e)
  }
}

async function doDeleteUser(row) {
  // 删自己会让当前会话立刻失效，先说清楚再拦下；换一个管理员来删。
  if (row.account && row.account === session.user?.account) {
    ElMessage.warning('不能删除当前登录账号')
    return
  }
  try {
    await ElMessageBox.confirm(
      `删除账号 ${row.account}？删除后不能登录，且无法恢复。`,
      '删除用户',
      { type: 'warning', confirmButtonText: '删除', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  try {
    await api.request(`/users/${encodeURIComponent(row.id)}`, {
      method: 'DELETE',
      body: { expected_permission_revision: await permRevisionForWrite() },
    })
    ElMessage.success('用户已删除')
    loadUsers()
    loadPerm()
  } catch (e) {
    if (isPermConflict(e)) userError.value = await explainPermConflict(e, '删除用户')
    // 内置角色、还有未了结的交接事项：后端给出的原因原样展示给用户
    else if (['user.role_locked', 'user.offboarding_required', 'auth.self_delete', 'user.not_found'].includes(e?.err)) {
      ElMessage.warning(e.message || '这个账号现在不能删除')
      loadUsers()
    } else userError.value = errInfo(e)
  }
}

/* ---------------- 角色 ---------------- */
const roles = ref([])
const loadingRoles = ref(false)
const roleError = ref(null)
const roleOpen = ref(false)
const roleSaving = ref(false)
const roleFormError = ref(null)
const roleForm = reactive({
  editing: false,
  builtin: false,
  key: '',
  name: '',
  desc: '',
  remark: '',
  color: '',
  copy_from: '',
})

const customRoleCount = computed(() => roles.value.filter((r) => !r.builtin).length)

/** 角色标识色：服务端存语义名（primary/info/warning/danger），这里翻成实际颜色。 */
const ROLE_COLORS = [
  { value: 'primary', hex: '#2563eb', label: '蓝（默认）' },
  { value: 'info', hex: '#64748b', label: '灰' },
  { value: 'success', hex: '#16a34a', label: '绿' },
  { value: 'warning', hex: '#d97706', label: '橙' },
  { value: 'danger', hex: '#dc2626', label: '红' },
]
const ROLE_COLOR_HEX = Object.fromEntries(ROLE_COLORS.map((c) => [c.value, c.hex]))

function roleColor(key) {
  const r = roles.value.find((x) => x.key === key)
  const raw = r?.color
  if (!raw) return undefined
  // 兼容历史数据里可能写入的十六进制值
  return ROLE_COLOR_HEX[raw] || (/^#[0-9a-fA-F]{3,8}$/.test(raw) ? raw : undefined)
}

const roleOrigin = computed(() => (roles.value || []).find((r) => r.key === roleForm.key) || null)

// 内置角色的固定展示序：超级用户 → 审计用户 → 普通用户。
// 后端 `/permissions`（契约 §9.7，`docs/design/接口契约.md:1405`）要求 `roles` 按 key
// 字典升序（auditor → normal → super），那是机器序；人看的是这里的展示序。
// 角色表、下拉与权限矩阵（permRoles）都走同一个 displayRoles，避免三处顺序各不相同。
const BUILTIN_ROLE_ORDER = ['super', 'auditor', 'normal']

function roleRank(role) {
  const i = BUILTIN_ROLE_ORDER.indexOf(String(role?.key || ''))
  return i < 0 ? BUILTIN_ROLE_ORDER.length : i
}

function displayRoles(list) {
  return [...list].sort((a, b) => {
    const ra = roleRank(a)
    const rb = roleRank(b)
    if (ra !== rb) return ra - rb
    if (!!a.builtin !== !!b.builtin) return a.builtin ? -1 : 1
    const ca = String(a.created_at || '')
    const cb = String(b.created_at || '')
    if (ca !== cb) return ca < cb ? -1 : 1
    return String(a.key).localeCompare(String(b.key))
  })
}

/** 角色下拉/列表统一走 displayRoles，避免各处顺序不一致。 */
const displayRolesList = computed(() => displayRoles(roles.value || []))

async function loadRoles() {
  loadingRoles.value = true
  roleError.value = null
  try {
    roles.value = arrayOf(await api.get('/roles'))
  } catch (e) {
    roleError.value = errInfo(e)
    roles.value = []
  } finally {
    loadingRoles.value = false
  }
}

function openRole(row) {
  roleFormError.value = null
  if (row) {
    roleForm.editing = true
    roleForm.builtin = !!row.builtin
    roleForm.key = row.key
    roleForm.name = row.name || ''
    roleForm.desc = row.desc || ''
    roleForm.remark = row.remark || ''
    roleForm.color = row.color || ''
    roleForm.copy_from = ''
  } else {
    roleForm.editing = false
    roleForm.builtin = false
    roleForm.key = ''
    roleForm.name = ''
    roleForm.desc = ''
    roleForm.remark = ''
    roleForm.color = ''
    roleForm.copy_from = ''
  }
  roleOpen.value = true
}

/** 受控色值：下拉里的语义名，或历史数据里已经存在的十六进制值；其余一律不接受。 */
const HEX_COLOR_RE = /^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})$/
function colorAllowed(raw) {
  return ROLE_COLORS.some((c) => c.value === raw) || HEX_COLOR_RE.test(raw)
}

async function saveRole() {
  roleFormError.value = null
  // 颜色是受控枚举，先本地拦一次：非法值（CSS/HTML/任意字符串）不跑服务端往返。
  const color = String(roleForm.color || '').trim()
  if (color && !colorAllowed(color)) {
    ElMessage.warning('颜色只能用预设的几种，请从列表里选一个')
    return
  }
  roleSaving.value = true
  try {
    const expected = await permRevisionForWrite()
    if (roleForm.editing) {
      const body = { expected_permission_revision: expected }
      // 内置角色的名称不可改（契约 §9.7）：不发 name，否则服务端按「改名称」拒绝。
      if (!roleForm.builtin) body.name = roleForm.name
      // 说明 / 备注：显式空串 = 清空（后端用 None=省略、""=清空区分），所以这里恒发，
      // 否则内置角色或自定义角色的说明一旦填过就再也清不掉。
      body.desc = roleForm.desc || ''
      // 备注：显式空串 = 清空（契约 §9.7 用 OMIT 哨兵区分「省略」与「清空」）
      body.remark = roleForm.remark || ''
      if (color) body.color = color
      await api.put(`/roles/${encodeURIComponent(roleForm.key)}`, body)
      ElMessage.success('角色已更新')
    } else {
      const body = {
        key: roleForm.key.trim(),
        name: roleForm.name.trim(),
        expected_permission_revision: expected,
      }
      if (roleForm.desc) body.desc = roleForm.desc
      if (roleForm.remark) body.remark = roleForm.remark
      if (color) body.color = color
      if (roleForm.copy_from) body.copy_from = roleForm.copy_from
      await api.action('/roles', body)
      ElMessage.success('角色已创建')
    }
    roleOpen.value = false
    loadRoles()
    loadPerm()
  } catch (e) {
    roleFormError.value = isPermConflict(e) ? await explainPermConflict(e, '保存角色') : errInfo(e)
  } finally {
    roleSaving.value = false
  }
}

async function doDeleteRole(row) {
  try {
    await ElMessageBox.confirm(`删除角色 ${row.name || row.key}？若还有用户属于它会失败。`, '删除角色', {
      type: 'warning',
      confirmButtonText: '删除',
      cancelButtonText: '取消',
    })
  } catch (e) {
    return
  }
  try {
    await api.request(`/roles/${encodeURIComponent(row.key)}`, {
      method: 'DELETE',
      body: { expected_permission_revision: await permRevisionForWrite() },
    })
    ElMessage.success('角色已删除')
    loadRoles()
    loadPerm()
  } catch (e) {
    if (e?.err === 'role.in_use') ElMessage.warning(e.message || '该角色仍有用户')
    else if (isPermConflict(e)) roleError.value = await explainPermConflict(e, '删除角色')
    else roleError.value = errInfo(e)
  }
}

/* ---------------- 模块权限（契约 §9.9.1：17 个模块 × 开/关） ---------------- */
const permRoles = ref([])
const permRevision = ref(null)
const loadingPerm = ref(false)
const permError = ref(null)
const permSaving = ref(false)
const moduleSearch = ref('')
// 矩阵内部滚动：让表头与首列同时冻结，而不是让整页跟着滚
const matrixMaxHeight = 520

/** 基线：roleKey → 17 项布尔（服务端当前值） */
const permBaseline = reactive({})
/** 待保存：roleKey → 17 项布尔（只放有改动的角色） */
const pending = reactive({})

function moduleLabel(id) {
  return MODULE_META[id]?.label || id
}

/** 内置角色（超级管理员 / 审计员）由平台固定，开关不可动 */
function roleLocked(role) {
  return role?.locked_permissions === true || role?.key === 'super'
}

function modulesOf(roleKey) {
  return pending[roleKey] || permBaseline[roleKey] || emptyModules()
}

function moduleOn(roleKey, moduleId) {
  return modulesOf(roleKey)[moduleId] === true
}

function changedIds(roleKey) {
  const base = permBaseline[roleKey] || emptyModules()
  const next = pending[roleKey] || base
  return MODULE_IDS.filter((id) => Boolean(next[id]) !== Boolean(base[id]))
}

/** 点开关：与基线相同就撤掉待保存，避免「点两次等于没改」却仍显示有改动 */
function setModule(roleKey, moduleId, value) {
  const base = permBaseline[roleKey] || emptyModules()
  const next = { ...(pending[roleKey] || base) }
  next[moduleId] = value === true
  if (MODULE_IDS.some((id) => Boolean(next[id]) !== Boolean(base[id]))) pending[roleKey] = next
  else delete pending[roleKey]
}

const dirtyRoles = computed(() => Object.keys(pending).filter((key) => changedIds(key).length))
const dirtyCount = computed(() => dirtyRoles.value.reduce((n, key) => n + changedIds(key).length, 0))

function switchTitle(role, moduleId) {
  if (!canWrite.value) return '只有超级管理员可以改模块权限'
  if (roleLocked(role)) return '内置角色由平台固定，不能修改'
  return `${role.name || role.key} · ${moduleLabel(moduleId)}：点击切换`
}

/* 模块分组 / 搜索：矩阵用一张表渲染 17 行，分组靠首行分隔线与作用域标签表达，
   这样首列（模块）与表头（角色）可以同时冻结。 */
const MODULE_SCOPE_LABEL = { business: '业务', platform: '平台' }

function groupOfModule(moduleId) {
  return MODULE_GROUPS.find((g) => g.ids.includes(moduleId)) || null
}

function moduleScope(moduleId) {
  return groupOfModule(moduleId)?.id || 'platform'
}

function scopeLabel(moduleId) {
  return MODULE_SCOPE_LABEL[moduleScope(moduleId)] || '平台'
}

const searchableModules = computed(() => {
  const kw = String(moduleSearch.value || '').trim().toLowerCase()
  if (!kw) return MODULE_IDS.slice()
  return MODULE_IDS.filter((id) => {
    const meta = MODULE_META[id] || {}
    const group = groupOfModule(id)
    return [id, meta.label, meta.hint, group?.label, group?.hint]
      .some((text) => String(text || '').toLowerCase().includes(kw))
  })
})

const editableRoleCount = computed(() => permRoles.value.filter((r) => !roleLocked(r)).length)

const matrixEmptyText = computed(() =>
  moduleSearch.value ? `没有匹配「${moduleSearch.value.trim()}」的模块` : '没有可显示的模块',
)

/** 分组切换行加一条上边框，替代原先把每组拆成独立表格的做法 */
function moduleRowClass({ row, rowIndex }) {
  const prev = rowIndex > 0 ? searchableModules.value[rowIndex - 1] : ''
  return !prev || moduleScope(prev) !== moduleScope(row) ? 'mg-first' : ''
}

function roleHeadTitle(role) {
  const parts = [`${role.name || role.key}（${role.key}）`]
  parts.push(roleLocked(role) ? '内置角色：模块权限由平台固定' : '自定义角色：可编辑')
  if (role.desc) parts.push(role.desc)
  return parts.join(' · ')
}

function fillPerm(snapshot) {
  permRoles.value = displayRoles(Array.isArray(snapshot?.roles) ? snapshot.roles : [])
  permRevision.value = typeof snapshot?.revision === 'number' ? snapshot.revision : null
  for (const key of Object.keys(permBaseline)) delete permBaseline[key]
  for (const key of Object.keys(pending)) delete pending[key]
  for (const role of permRoles.value) permBaseline[role.key] = normalizeModules(role.modules)
}

async function loadPerm() {
  loadingPerm.value = true
  permError.value = null
  try {
    fillPerm(await getPermissions())
  } catch (e) {
    permRoles.value = []
    permError.value = errInfo(e)
  } finally {
    loadingPerm.value = false
  }
}

/** 写权限时要带的版本号：本地没有就再读一次；仍没有就交给服务端判 400，不猜一个 */
async function permRevisionForWrite() {
  if (permRevision.value == null) await loadPerm()
  return permRevision.value
}

function isPermConflict(e) {
  return e?.err === 'permission.version_conflict'
}

async function explainPermConflict(e, where) {
  ElMessage.warning(`${where}没有生效：权限已被他人修改，请刷新后重新提交`)
  await loadPerm()
  await loadRoles()
  return errInfo(e)
}

async function savePerm() {
  if (permSaving.value || !canWrite.value) return
  const targets = dirtyRoles.value.slice()
  if (!targets.length) return
  permSaving.value = true
  permError.value = null
  const saved = []
  let failure = null
  for (const roleKey of targets) {
    const modules = normalizeModules(pending[roleKey])
    try {
      // 每次写角色都要取「当前」revision：后端每成功写一个角色就 +1，
      // 复用循环外那一份会让第二个角色必然 409，随后 loadPerm 又把剩余本地改动全清掉（F02）
      const revision = await permRevisionForWrite()
      const res = await putRolePermissions(roleKey, { modules, expectedRevision: revision })
      if (res.revision != null) permRevision.value = res.revision
      else if (typeof revision === 'number') permRevision.value = revision + 1
      permBaseline[roleKey] = modules
      delete pending[roleKey]
      saved.push(roleKey)
    } catch (e) {
      failure = e
      break
    }
  }
  permSaving.value = false
  if (saved.length) ElMessage.success(`已保存 ${saved.length} 个角色的模块权限`)
  if (failure) {
    permError.value = isPermConflict(failure)
      ? await explainPermConflict(failure, '保存模块权限')
      : errInfo(failure)
    await loadPerm()
    return
  }
  // 当前账号自己的权限可能刚被改过，刷新一次会话里的权限表
  try {
    const reload = session.loadPermissions?.(true)
    if (reload && typeof reload.catch === 'function') reload.catch(() => {})
  } catch (e) {
    // 会话刷新失败不影响已保存结果，下次进入页面会重新读
  }
  await loadPerm()
}

onMounted(async () => {
  await Promise.all([loadUsers(), loadRoles()])
  loadPerm()
})
</script>

<style scoped>
/* 用户表展开行：把工号/职务/邮箱/电话/备注与档案字段平铺成两列网格 */
.user-more {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(240px, 100%), 1fr));
  gap: 6px 24px;
  padding: 4px 12px 8px 48px;
  background: var(--dfc-surface-2);
}
.um-item {
  display: flex;
  gap: 10px;
  font-size: 12px;
  line-height: 20px;
  min-width: 0;
}
.um-item.wide {
  grid-column: 1 / -1;
}
.um-k {
  flex: 0 0 64px;
  color: var(--dfc-text-2);
}
.um-v {
  color: var(--dfc-text);
  min-width: 0;
  overflow-wrap: anywhere;
}
.user-more {
  margin-top: 4px;
  border-top: 1px dashed var(--dfc-line);
  border-bottom: none;
}
.user-more :deep(.el-collapse-item__header) {
  font-size: 12px;
  height: 34px;
  line-height: 34px;
  border-bottom: none;
}
.user-more :deep(.el-collapse-item__wrap) {
  border-bottom: none;
}
.user-more-title {
  color: var(--dfc-text-2);
}
.role-origin {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 16px;
  margin: 0 0 12px;
  padding: 8px 12px;
  border-radius: 6px;
  background: var(--dfc-surface-2);
  color: var(--dfc-text-2);
  font-size: 12px;
  line-height: 18px;
}
.role-origin code {
  font-family: var(--dfc-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  color: var(--dfc-text);
}
.ellip {
  display: inline-block;
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  vertical-align: bottom;
}
.tag-mini {
  display: inline-block;
  margin-left: 6px;
  padding: 0 5px;
  border-radius: 4px;
  font-size: 11px;
  line-height: 16px;
  vertical-align: 1px;
}
.tag-mini.warn {
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
}
.tag-mini.danger {
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
}
.scope-tag {
  margin-left: 6px;
  padding: 0 4px;
  border-radius: 3px;
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  font-size: 11px;
}
.perm-desc {
  margin-top: 2px;
  color: var(--dfc-text-2);
  font-size: 11px;
  line-height: 1.35;
  white-space: normal;
}
.perm-hint {
  color: var(--dfc-warn);
}
.perm-tabs :deep(.el-tabs__header) {
  margin: 0 0 16px;
}
.perm-tabs :deep(.el-tabs__nav-wrap::after) {
  height: 1px;
  background: var(--dfc-line);
}
.perm-tabs :deep(.el-tabs__item) {
  font-size: 13px;
}

.error-pad {
  padding-bottom: 4px;
}
.color-opt {
  display: inline-flex;
  align-items: center;
  gap: 8px;
}
.hint-warn {
  display: block;
  margin-top: 4px;
  color: var(--dfc-warn);
}

/* 角色列表 + 模块权限表 */
.matrix-layout {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.matrix-layout > .card + .card {
  margin-top: 0;
}
.role-list {
  display: flex;
  flex-direction: column;
  gap: 2px;
  max-height: 520px;
  padding: 6px;
  overflow-y: auto;
}
.role-item {
  padding: 7px 9px;
  border: 1px solid transparent;
  border-radius: 8px;
  transition: background 0.15s ease, border-color 0.15s ease;
}
.role-item:hover {
  background: var(--dfc-surface-2);
}
.role-item.locked {
  background: var(--dfc-surface-2);
}
.role-item.dirty {
  border-color: color-mix(in srgb, var(--dfc-warn) 32%, var(--dfc-surface));
  background: var(--dfc-warn-soft);
}
.role-main {
  display: flex;
  flex-direction: column;
  min-width: 0;
}
.role-name {
  overflow: hidden;
  color: var(--dfc-text);
  font-size: 12.5px;
  font-weight: 600;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.role-main .mono {
  overflow: hidden;
  font-size: 10.5px;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.role-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  margin-top: 3px;
}
/* 账号列表：角色列与状态列都按顶部对齐，避免两行/一行混排时上下错位 */
.users-table :deep(td.el-table__cell) {
  vertical-align: top;
}
.users-table :deep(td.el-table__cell > .cell) {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  justify-content: flex-start;
  gap: 2px;
}
.role-meta .pill {
  height: 20px;
  font-size: 11px;
}
/* 账号列表里角色胶囊与状态胶囊保持同高同字号，文字才在同一条水平线上 */
.users-table .role-meta {
  margin-top: 0;
}
.users-table .role-meta .pill {
  height: 22px;
  padding: 0 8px;
  font-size: 11.5px;
}
.role-foot {
  padding: 10px 12px 12px;
  border-top: 1px solid var(--dfc-line);
  line-height: 1.5;
}
.small-empty {
  padding: 22px 10px;
}

/* 矩阵卡片 */
.matrix-card {
  min-width: 0;
}
.matrix-card .card-head {
  gap: 12px;
}
.matrix-card .toolbar {
  flex-wrap: wrap;
  justify-content: flex-end;
}
.matrix-alert {
  margin: 12px 18px 0;
}
.lv-glyph {
  font-size: 14px;
  font-weight: 700;
  line-height: 1;
}
.lv-full {
  color: var(--dfc-success);
}
.lv-read {
  color: var(--dfc-warn);
}
.lv-none {
  color: var(--dfc-text-3);
}
/* 横向滚动必须交给 el-table 自己（.el-table__body-wrapper），外层再套一个 overflow:auto
   会让外层先滚，el-table 感知不到溢出 → 首列 fixed 失效，功能组/动作跟着一起滚走 */
.matrix-scroll {
  overflow-x: visible;
  overflow-y: visible;
}
.matrix-table :deep(.el-table__cell) {
  padding: 5px 0;
}

/* 表头角色 */
.th-role {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 1px;
  padding: 4px 0;
  line-height: 1.25;
  white-space: normal;
}
.th-name {
  color: var(--dfc-text);
  font-size: 12px;
  font-weight: 600;
}
.th-key {
  color: var(--dfc-text-3);
  font-size: 10.5px;
}
.th-lock {
  margin-top: 2px;
  padding: 0 5px;
  border: 1px solid var(--dfc-line);
  border-radius: 999px;
  color: var(--dfc-text-3);
  font-size: 10px;
}

/* 三态单元格 */
.level-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 30px;
  height: 30px;
  padding: 0;
  border: 1px solid var(--dfc-line);
  border-radius: 999px;
  background: #fff;
  cursor: pointer;
  transition: background 0.15s ease, border-color 0.15s ease;
}
.level-btn:hover:not(.is-locked) {
  border-color: var(--dfc-primary);
  background: var(--dfc-primary-soft);
}
.level-btn.is-locked {
  cursor: default;
  opacity: 0.85;
}
.level-btn.lv-full {
  border-color: color-mix(in srgb, var(--dfc-success) 30%, var(--dfc-surface));
  background: var(--dfc-success-soft);
}
.level-btn.lv-read {
  border-color: color-mix(in srgb, var(--dfc-warn) 32%, var(--dfc-surface));
  background: var(--dfc-warn-soft);
}
.level-btn.lv-none {
  background: var(--dfc-surface-2);
}

/* 分组卡片：一组一个折叠卡，行 = 动作，列 = 角色 */
.tag-mini.lock {
  color: var(--dfc-text-3);
  border: 1px solid var(--dfc-line);
  background: transparent;
}
.th-dirty {
  margin-top: 2px;
  padding: 0 5px;
  border-radius: 999px;
  background: var(--dfc-warn-soft);
  color: var(--dfc-warn);
  font-size: 10px;
}
/* 服务端锁定给超级用户的行：整行灰化，明确「只能看」 */
.matrix-table :deep(tr.is-locked-row) td {
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
}
.matrix-table :deep(tr.is-locked-row) .cell-main,
.matrix-table :deep(tr.is-locked-row) .perm-desc {
  color: var(--dfc-text-3);
}

/* 一次性口令 */
.secret-box {
  padding: 12px 14px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
  font-size: 13px;
  letter-spacing: 0.3px;
  word-break: break-all;
}

.small {
  font-size: 11.5px;
}
.mb12 {
  margin-bottom: 12px;
}
.mt8 {
  margin-top: 8px;
}

@media (max-width: 1180px) {
}

/* 模块权限矩阵：单表渲染 17 行，首列 fixed=left，表头由 max-height 产生的内部滚动吸附 */
.perm-card :deep(.el-table__body-wrapper) {
  overflow-x: auto;
}
.matrix-search {
  width: 210px;
}
.matrix-legend {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 18px;
  padding: 8px 16px;
  border-bottom: 1px solid var(--dfc-line);
  background: var(--dfc-surface-2);
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
.lg-item {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.lg-dot {
  width: 7px;
  height: 7px;
  border-radius: 2px;
}
.lg-dot.business {
  background: var(--dfc-primary);
}
.lg-dot.platform {
  background: var(--dfc-text-3);
}
.lg-spacer {
  flex: 1 1 auto;
}
.matrix-table :deep(.module-col) {
  background: var(--dfc-surface);
}
.matrix-table :deep(th.module-col) {
  background: var(--dfc-surface-2);
}
.col-head {
  font-weight: 600;
  color: var(--dfc-text);
}
.col-head-sub {
  margin-left: 6px;
  font-weight: 400;
  font-size: 11px;
  color: var(--dfc-text-3);
}
.module-cell {
  display: flex;
  align-items: center;
  gap: 6px;
}
.scope-chip {
  flex: 0 0 auto;
  padding: 0 5px;
  border: 1px solid var(--dfc-line);
  border-radius: 4px;
  background: var(--dfc-surface);
  color: var(--dfc-text-3);
  font-size: 10.5px;
  line-height: 16px;
}
.scope-chip.business {
  border-color: var(--dfc-primary-line);
  background: var(--dfc-primary-soft);
  color: var(--dfc-primary);
}
.role-head-wrap {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 2px;
  line-height: 1.3;
}
.role-head {
  font-weight: 500;
  color: var(--dfc-text);
}
.tag-mini.editable {
  border: 1px solid var(--dfc-primary-line);
  background: var(--dfc-primary-soft);
  color: var(--dfc-primary);
}
.matrix-table :deep(tr.mg-first td) {
  border-top: 2px solid var(--dfc-line-strong);
}
.matrix-foot {
  display: flex;
  flex-wrap: wrap;
  gap: 6px 18px;
  padding: 10px 16px;
  border-top: 1px solid var(--dfc-line);
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
</style>
