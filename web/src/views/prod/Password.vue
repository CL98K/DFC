<!--
  强制/主动改密页

  契约：docs/design/接口契约.md §9.7 PUT /auth/password
  - 请求：{old_password, new_password}；只取会话用户，不接受目标 user_id。
  - 成功 200 → {must_change_password:false, other_sessions_revoked:true}：
      * 提示「其它会话已退出」，**当前 token 仍有效**，留在当前页，不跳登录、不清 token。
  - 错误：400 auth.old_password_mismatch（原口令不正确）/ 400 auth.password_policy（新口令不符合安全要求），
      两者都在表单内就地展示，绝不能当成 401 清 token。
  - 提交超时/网络未知：**禁止自动重试**，提示用户先确认当前状态（此处需用户手动确认后才允许再提交）。
  - must_change_password 为真时服务端只放行 GET /auth/me、POST /auth/logout、PUT /auth/password，其余 403。
-->
<template>
  <div class="pw-page">
    <div class="pw-card card">
      <div class="pw-head">
        <div class="mark">织</div>
        <div class="pw-heading">
          <h1 class="pw-title">{{ forced ? '请先修改初始口令' : '修改登录口令' }}</h1>
          <p class="dim pw-desc">
            {{ forced ? '当前口令为初始或重置口令，改密后才能进入平台。' : '修改后其它会话将全部退出，当前会话保持有效。' }}
          </p>
        </div>
      </div>

      <div v-if="done" class="ok-block">
        <div class="ok-msg">口令已修改。</div>
        <div class="ok-sub">{{ revoked ? '其它会话已退出。' : '其它会话可能仍在线，建议重新登录确认。' }}</div>
        <el-button type="primary" @click="leave">进入工作台</el-button>
      </div>

      <el-form v-else :model="form" label-position="top" @submit.prevent="submit">
        <el-form-item label="当前口令" :error="fieldErrors.old_password">
          <el-input v-model="form.old_password" type="password" size="large" show-password autocomplete="current-password" />
        </el-form-item>
        <el-form-item label="新口令" :error="fieldErrors.new_password">
          <el-input v-model="form.new_password" type="password" size="large" show-password autocomplete="new-password" />
        </el-form-item>
        <el-form-item label="确认新口令" :error="fieldErrors.confirm">
          <el-input
            v-model="form.confirm"
            type="password"
            size="large"
            show-password
            autocomplete="new-password"
            @keyup.enter="submit"
          />
        </el-form-item>

        <div class="policy">8—128 个字符，不能与旧口令相同。</div>

        <div v-if="errorMessage" class="err-block" role="alert">
          <div class="err-msg">{{ errorMessage }}</div>
          <div v-if="errorTraceId" class="err-trace mono">排查编号：{{ errorTraceId }}</div>
        </div>

        <div v-if="uncertain" class="warn-block" role="alert">
          <div class="warn-msg">
            上次提交结果未知（{{ uncertain === 'timeout' ? '请求超时' : '网络中断' }}），请先用当前口令登录核对，确认后再提交。
          </div>
          <el-button size="small" @click="uncertain = ''">我已核对，允许再次提交</el-button>
        </div>

        <div class="actions">
          <el-button type="primary" size="large" :loading="submitting" :disabled="!!uncertain" @click="submit">
            确认修改
          </el-button>
          <el-button v-if="!forced" size="large" :disabled="submitting" @click="leave">取消</el-button>
          <el-button v-else size="large" :disabled="submitting" @click="logout">退出登录</el-button>
        </div>
      </el-form>
    </div>
  </div>
</template>

<script setup>
import { computed, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { ApiError } from '@/api/client'
import { useSession } from '@/stores/session'

const route = useRoute()
const router = useRouter()
const session = useSession()

const forced = computed(() => session.mustChangePassword === true)
const submitting = ref(false)
const done = ref(false)
const revoked = ref(false)
/** '' | 'timeout' | 'network'：结果未知状态，非空时禁止再次提交，直到用户手动确认 */
const uncertain = ref('')
const errorMessage = ref('')
const errorTraceId = ref('')
const fieldErrors = reactive({ old_password: '', new_password: '', confirm: '' })

const form = reactive({ old_password: '', new_password: '', confirm: '' })

function safeRedirect() {
  const fallback = '/overview'
  const raw = route.query.redirect
  const value = Array.isArray(raw) ? raw[0] : raw
  return typeof value === 'string' && value.startsWith('/') && !value.startsWith('//') ? value : fallback
}

function clearErrors() {
  errorMessage.value = ''
  errorTraceId.value = ''
  fieldErrors.old_password = ''
  fieldErrors.new_password = ''
  fieldErrors.confirm = ''
}

function validate() {
  let ok = true
  if (!form.old_password) {
    fieldErrors.old_password = '请填写当前口令'
    ok = false
  }
  if (!form.new_password) {
    fieldErrors.new_password = '请填写新口令'
    ok = false
  } else if (form.new_password.length < 8 || form.new_password.length > 128) {
    fieldErrors.new_password = '口令长度需在 8—128 个字符之间'
    ok = false
  } else if (form.new_password === form.old_password) {
    fieldErrors.new_password = '新口令不能与当前口令相同'
    ok = false
  }
  if (form.confirm !== form.new_password) {
    fieldErrors.confirm = '两次输入的新口令不一致'
    ok = false
  }
  return ok
}

async function submit() {
  if (submitting.value || uncertain.value) return
  clearErrors()
  if (!validate()) return

  submitting.value = true
  try {
    const result = await session.changePassword(form.old_password, form.new_password)
    done.value = true
    revoked.value = result.other_sessions_revoked
    form.old_password = ''
    form.new_password = ''
    form.confirm = ''
    ElMessage.success(result.other_sessions_revoked ? '口令已修改，其它会话已退出' : '口令已修改')
    // 主动改密完成即回工作台；强制改密保留成功页，由用户点「进入工作台」再走 redirect
    if (!forced.value) router.replace('/overview')
  } catch (e) {
    const error = e instanceof ApiError ? e : new ApiError({ message: e?.message || '改密失败' })
    if (error.kind === 'timeout' || error.kind === 'network') {
      // 契约：事务提交未知时先核对状态，禁止盲重试
      uncertain.value = error.kind
      errorMessage.value = error.message
      return
    }
    if (error.status === 400 && error.err === 'auth.old_password_mismatch') {
      fieldErrors.old_password = error.message || '原口令不正确'
    } else if (error.status === 400 && error.err === 'auth.password_policy') {
      fieldErrors.new_password = error.message || '新口令不符合安全要求'
    } else {
      errorMessage.value = error.message
      errorTraceId.value = error.traceId || ''
    }
  } finally {
    submitting.value = false
  }
}

function leave() {
  router.replace(safeRedirect())
}

async function logout() {
  await session.logout()
  router.replace('/login')
}
</script>

<style scoped>
.pw-page {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 24px;
  background: var(--dfc-bg);
}

/* 与登录页同款卡片：宽 404px，输入框与按钮统一 360px，一屏不滚动 */
.pw-card {
  width: 404px;
  max-width: 100%;
  padding: 26px 22px 20px;
}

.pw-head {
  display: flex;
  gap: 12px;
  align-items: flex-start;
  margin-bottom: 18px;
}

.mark {
  width: 40px;
  height: 40px;
  flex-shrink: 0;
  border-radius: 10px;
  background: linear-gradient(135deg, var(--dfc-cyan) 0%, var(--dfc-primary) 100%);
  color: #fff;
  font-weight: 700;
  font-size: 20px;
  display: flex;
  align-items: center;
  justify-content: center;
}

.pw-title {
  margin: 0 0 6px;
  font-size: 20px;
  font-weight: 700;
  line-height: 1.4;
  color: var(--dfc-text);
}

.pw-desc {
  margin: 0;
  font-size: 12.5px;
  line-height: 1.65;
}

.dim {
  color: var(--dfc-text-3);
}

.pw-card :deep(.el-form-item) { margin-bottom: 14px; }
.pw-card :deep(.el-form-item__label) {
  padding-bottom: 4px;
  line-height: 1.4;
  font-size: 12.5px;
}

.policy {
  margin: -2px 0 14px;
  font-size: 12px;
  color: var(--dfc-text-3);
  line-height: 1.6;
}

/* 按钮与字段同宽：两个按钮等分整行 */
.actions {
  display: flex;
  gap: 10px;
  margin-top: 4px;
}

.actions :deep(.el-button) {
  flex: 1;
  margin-left: 0;
}

.err-block,
.warn-block,
.ok-block {
  border-radius: var(--dfc-radius-xs);
  padding: 10px 12px;
  margin-bottom: 14px;
}

.err-block {
  border: 1px solid #fbd5d5;
  background: var(--dfc-danger-soft);
}

.warn-block {
  border: 1px solid #fadf9b;
  background: #fffbeb;
  display: flex;
  flex-direction: column;
  gap: 8px;
  align-items: flex-start;
}

.warn-block :deep(.el-button) { margin-left: 0; }

.ok-block {
  border: 1px solid #b6ecd4;
  background: #ecfdf5;
}

.ok-block :deep(.el-button) {
  width: 100%;
  margin-left: 0;
}

.err-msg {
  color: var(--dfc-danger);
  font-size: 12.5px;
  font-weight: 500;
  line-height: 1.55;
}

.warn-msg {
  color: #92400e;
  font-size: 12.5px;
  line-height: 1.7;
}

.err-trace {
  margin-top: 3px;
  color: #b07a7a;
  font-size: 11px;
  word-break: break-all;
}

.ok-msg {
  color: #047857;
  font-size: 13.5px;
  font-weight: 600;
}

.ok-sub {
  color: #047857;
  font-size: 12.5px;
  margin: 4px 0 12px;
  line-height: 1.65;
}
</style>