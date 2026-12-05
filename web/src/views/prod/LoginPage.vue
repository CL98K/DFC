<!--
  登录页

  新增文件，用于替代 DEMO 阶段的 web/src/views/Login.vue：
  既有 13 个视图按纪律只读、不删不改，故这里另建生产版登录页并让 /login 指向它。
  契约：docs/design/接口契约.md §9.7 POST /auth/login（200 → {token, expires_at, user}）。

  硬约束：
  - 服务端 message 只当文本插值渲染，禁止 v-html（XSS）。
  - 401 是口令错/账号禁用的唯一合法业务语义（auth.bad_credentials / auth.account_disabled），留在本页展示。
  - 不自动重试、不猜原因：err 只用于区分提示文案，不解析 message。
  - 版式：左品牌、右表单的整屏双栏。左侧深色底用纯 CSS/SVG 绘制，不引图片、不新增依赖。
-->
<template>
  <div class="auth-page">
    <!-- 品牌区：整屏深色底板，只讲清平台做什么，不放与登录无关的入口 -->
    <aside class="stage">
      <svg class="mesh" viewBox="0 0 640 760" preserveAspectRatio="xMidYMid slice" aria-hidden="true">
        <defs>
          <linearGradient id="meshLine" x1="0" y1="0" x2="1" y2="1">
            <stop offset="0%" stop-color="#38bdf8" stop-opacity="0.5" />
            <stop offset="100%" stop-color="#38bdf8" stop-opacity="0.04" />
          </linearGradient>
        </defs>
        <g class="mesh-drift">
          <g class="mesh-lines" stroke="url(#meshLine)" stroke-width="1" fill="none">
            <path d="M60 120 L240 220 L420 140 L580 250" />
            <path d="M60 300 L200 380 L360 300 L540 400" />
            <path d="M80 520 L260 470 L430 560 L600 500" />
            <path d="M240 220 L200 380 M420 140 L360 300 M200 380 L260 470 M360 300 L430 560" />
          </g>
          <g class="mesh-stars" fill="#7dd3fc">
            <circle cx="60" cy="120" r="4" opacity="0.9" />
            <circle cx="240" cy="220" r="3" opacity="0.75" />
            <circle cx="420" cy="140" r="4" opacity="0.8" />
            <circle cx="580" cy="250" r="3" opacity="0.6" />
            <circle cx="200" cy="380" r="4" opacity="0.85" />
            <circle cx="360" cy="300" r="3" opacity="0.7" />
            <circle cx="540" cy="400" r="3" opacity="0.55" />
            <circle cx="260" cy="470" r="3" opacity="0.6" />
            <circle cx="430" cy="560" r="4" opacity="0.7" />
            <circle cx="600" cy="500" r="3" opacity="0.5" />
          </g>
        </g>
      </svg>
      <div class="glow glow-a" aria-hidden="true" />
      <div class="glow glow-b" aria-hidden="true" />

      <header class="brand">
        <div class="mark">织</div>
        <div>
          <div class="brand-name">数织云 DFC</div>
          <div class="brand-sub">Data Fabric Cloud</div>
        </div>
      </header>

      <div class="stage-body">
        <p class="eyebrow">政企数据加工融合平台</p>
        <h1 class="slogan">低代码织就<br /><span class="accent">数据融合</span></h1>
        <p class="lead">
          从数据接入到任务运行，一套平台走完。
        </p>
        <ul class="points">
          <li>
            <span class="pt">接入</span>
            <span class="pt-txt">数据源与数据字典统一登记</span>
          </li>
          <li>
            <span class="pt">融合</span>
            <span class="pt-txt">融合模型把多张表织成宽表</span>
          </li>
          <li>
            <span class="pt">运行</span>
            <span class="pt-txt">流程按 DAG 在多节点并行执行</span>
          </li>
        </ul>
      </div>

      <footer class="stage-foot">
        <span>内网部署</span>
        <span class="sep" aria-hidden="true">·</span>
        <span>v0.1.0</span>
      </footer>
    </aside>

    <!-- 表单区：白底、单列居中，视线只落在账号与口令上 -->
    <main class="auth-main">
      <div class="auth-box">
        <div class="auth-head">
          <p class="eyebrow light">账号登录</p>
          <h2 class="auth-title">登录</h2>
          <p class="auth-desc">用平台账号登录，初始口令需先修改。</p>
        </div>

        <el-form :model="form" label-position="top" @submit.prevent="submit">
          <el-form-item label="账号">
            <el-input
              v-model="form.account"
              placeholder="账号"
              size="large"
              autocomplete="username"
              :prefix-icon="UserIcon"
              @keyup.enter="submit"
            />
          </el-form-item>
          <el-form-item label="口令">
            <el-input
              v-model="form.password"
              type="password"
              placeholder="口令"
              size="large"
              autocomplete="current-password"
              show-password
              :prefix-icon="LockIcon"
              @keyup.enter="submit"
            />
          </el-form-item>

          <!-- 错误提示：第一层是结论，第二层是 trace_id（便于报障，弱化呈现） -->
          <div v-if="errorMessage" class="err-block" role="alert">
            <div class="err-msg">{{ errorMessage }}</div>
            <div v-if="errorTraceId" class="err-trace mono">排查编号：{{ errorTraceId }}</div>
          </div>

          <el-button type="primary" size="large" class="submit" :loading="submitting" @click="submit">
            登录
          </el-button>
        </el-form>

        <p class="auth-foot">忘记口令或账号被禁用，请联系管理员。</p>
      </div>
    </main>
  </div>
</template>

<script setup>
import { h, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElIcon } from 'element-plus'
import { Lock, User } from '@element-plus/icons-vue'
import { ApiError } from '@/api/client'
import { useSession } from '@/stores/session'

const UserIcon = h(ElIcon, null, { default: () => h(User) })
const LockIcon = h(ElIcon, null, { default: () => h(Lock) })

const route = useRoute()
const router = useRouter()
const session = useSession()

const submitting = ref(false)
const errorMessage = ref('')
const errorTraceId = ref('')
const form = reactive({ account: '', password: '' })

/** 只接受站内路径，防止 open redirect */
function safeRedirect() {
  const raw = route.query.redirect
  const value = Array.isArray(raw) ? raw[0] : raw
  if (typeof value === 'string' && value.startsWith('/') && !value.startsWith('//')) return value
  return '/overview'
}

async function submit() {
  if (submitting.value) return
  errorMessage.value = ''
  errorTraceId.value = ''
  if (!form.account.trim() || !form.password) {
    errorMessage.value = '请填写账号与口令'
    return
  }

  submitting.value = true
  try {
    const user = await session.login(form.account, form.password)
    // 强制改密优先于回跳（契约 §9.7：登录与 me 都返回 must_change_password）
    if (user?.must_change_password) {
      router.replace({ path: '/password', query: { redirect: safeRedirect() } })
    } else {
      router.replace(safeRedirect())
    }
  } catch (e) {
    const error = e instanceof ApiError ? e : new ApiError({ message: e?.message || '登录失败' })
    switch (error.err) {
      case 'auth.bad_credentials':
        errorMessage.value = '账号或口令错误'
        break
      case 'auth.account_disabled':
        errorMessage.value = '账号已禁用，请联系管理员'
        break
      default:
        // 超时/网络/未知错误：message 已含「结果未知，请先确认」的提示，不做重试
        errorMessage.value = error.message
    }
    errorTraceId.value = error.traceId || ''
  } finally {
    submitting.value = false
  }
}
</script>

<style scoped>
/* 左右 50/50 分屏：左栏深色星图品牌板，右栏纯白表单区 */
.auth-page {
  position: relative;
  isolation: isolate;
  min-height: 100vh;
  display: grid;
  grid-template-columns: 1fr 1fr;
  overflow: hidden;
  background:
    radial-gradient(130% 100% at 4% 0%, #123a6b 0%, rgba(18, 58, 107, 0) 54%),
    #0a1b32;
}

/* ---------------------------------------------------------------- 品牌板 */
.stage {
  position: relative;
  z-index: 1;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 32px;
  padding: 44px 56px 34px;
  color: #fff;
  /* 深色底板由 .auth-page 统一绘制，两栏共用一块背景，这里只负责内容层 */
  background: transparent;
}

.mesh {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  opacity: 0.42;
  pointer-events: none;
}

/* 星星用 >=9s 的慢呼吸，不做闪烁 */
.mesh-stars circle {
  animation: mesh-twinkle 9.6s ease-in-out infinite;
}

/* 错峰 0–4s（负延迟让首帧就处在各自相位，避免整片同频） */
.mesh-stars circle:nth-child(1) { animation-delay: -0.2s; }
.mesh-stars circle:nth-child(2) { animation-delay: -1.6s; }
.mesh-stars circle:nth-child(3) { animation-delay: -3.1s; }
.mesh-stars circle:nth-child(4) { animation-delay: -4.2s; }
.mesh-stars circle:nth-child(5) { animation-delay: -0.9s; }
.mesh-stars circle:nth-child(6) { animation-delay: -2.4s; }
.mesh-stars circle:nth-child(7) { animation-delay: -3.8s; }
.mesh-stars circle:nth-child(8) { animation-delay: -1.1s; }
.mesh-stars circle:nth-child(9) { animation-delay: -2.9s; }
.mesh-stars circle:nth-child(10) { animation-delay: -4.6s; }

@keyframes mesh-twinkle {
  0%, 100% { opacity: 0.3; }
  50% { opacity: 0.78; }
}

@keyframes glow-float-a {
  from { transform: translate3d(0, 0, 0); opacity: 0.85; }
  to { transform: translate3d(-24px, 20px, 0); opacity: 1; }
}

@keyframes glow-float-b {
  from { transform: translate3d(0, 0, 0); opacity: 0.8; }
  to { transform: translate3d(28px, -16px, 0); opacity: 1; }
}

@keyframes glow-halo {
  from { transform: translate3d(0, 0, 0) scale(1); opacity: 0.55; }
  to { transform: translate3d(18px, 14px, 0) scale(1.08); opacity: 0.95; }
}

.glow {
  position: absolute;
  border-radius: 50%;
  filter: blur(60px);
  pointer-events: none;
  will-change: transform, opacity;
}

.glow-a {
  width: 420px;
  height: 420px;
  right: -140px;
  top: -120px;
  background: rgba(56, 189, 248, 0.22);
  animation: glow-float-a 30s ease-in-out infinite alternate;
}

.glow-b {
  width: 360px;
  height: 360px;
  left: -160px;
  bottom: -160px;
  background: rgba(37, 99, 235, 0.28);
  animation: glow-float-b 38s ease-in-out infinite alternate;
}

.brand {
  position: relative;
  display: flex;
  align-items: center;
  gap: 13px;
}

.mark {
  width: 44px;
  height: 44px;
  flex-shrink: 0;
  border-radius: 12px;
  background: linear-gradient(135deg, #38bdf8 0%, #2563eb 100%);
  box-shadow: 0 6px 18px rgba(37, 99, 235, 0.35);
  color: #fff;
  font-weight: 700;
  font-size: 21px;
  display: flex;
  align-items: center;
  justify-content: center;
}

.brand-name {
  font-size: 19px;
  font-weight: 600;
  line-height: 1.35;
  letter-spacing: 0.01em;
}

.brand-sub {
  margin-top: 1px;
  font-size: 10.5px;
  letter-spacing: 0.2em;
  text-transform: uppercase;
  color: rgba(255, 255, 255, 0.55);
}

.stage-body {
  position: relative;
  max-width: 560px;
}

.eyebrow {
  margin: 0 0 14px;
  font-size: 11.5px;
  letter-spacing: 0.24em;
  text-transform: uppercase;
  color: rgba(255, 255, 255, 0.5);
}

.eyebrow.light {
  margin-bottom: 6px;
  color: var(--dfc-primary);
  letter-spacing: 0.2em;
}

.slogan {
  margin: 0;
  font-size: 46px;
  font-weight: 700;
  line-height: 1.22;
  letter-spacing: 0.01em;
}

.slogan .accent {
  background: linear-gradient(96deg, #7dd3fc 0%, #38bdf8 46%, #93c5fd 100%);
  -webkit-background-clip: text;
  background-clip: text;
  color: transparent;
}

.lead {
  margin: 18px 0 0;
  font-size: 14px;
  line-height: 1.95;
  color: rgba(255, 255, 255, 0.72);
  max-width: 470px;
}

.points {
  margin: 30px 0 0;
  padding: 0;
  list-style: none;
  display: grid;
  gap: 0;
  max-width: 440px;
}

.points li {
  display: flex;
  align-items: center;
  gap: 14px;
  padding: 13px 0;
  border-top: 1px solid rgba(255, 255, 255, 0.1);
}

.points li:last-child {
  border-bottom: 1px solid rgba(255, 255, 255, 0.1);
}

.pt {
  flex-shrink: 0;
  width: 46px;
  height: 24px;
  border-radius: 999px;
  border: 1px solid rgba(125, 211, 252, 0.4);
  background: rgba(56, 189, 248, 0.12);
  color: #bae6fd;
  font-size: 11.5px;
  font-weight: 600;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.pt-txt {
  font-size: 13px;
  color: rgba(255, 255, 255, 0.82);
}

.stage-foot {
  position: relative;
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 11.5px;
  color: rgba(255, 255, 255, 0.42);
}

.stage-foot .sep {
  opacity: 0.6;
}

/* ---------------------------------------------------------------- 表单区 */
.auth-main {
  position: relative;
  z-index: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 48px 40px;
  background: #fff;
}

.auth-box {
  width: 100%;
  max-width: 424px;
}

.auth-title {
  margin: 0 0 8px;
  font-size: 30px;
  font-weight: 700;
  line-height: 1.28;
  letter-spacing: 0.02em;
  color: var(--dfc-text);
}

.auth-desc {
  margin: 0 0 26px;
  font-size: 12.5px;
  line-height: 1.75;
  text-wrap: pretty;
  color: var(--dfc-text-2);
}

.auth-main :deep(.el-form-item) {
  margin-bottom: 16px;
}

.auth-main :deep(.el-form-item__label) {
  padding-bottom: 5px;
  line-height: 1.4;
  font-size: 12.5px;
  color: var(--dfc-text-2);
}

.auth-main :deep(.el-input__wrapper) {
  padding: 2px 12px;
}

/* 光标与输入文字在**任何**状态下都必须是深色：输入框底色恒为白，若 caret/文字
 * 继承了浅色（深色板上的白色文本、或浏览器 UA 主题），悬停/聚焦时会看不见
 * 闪烁光标与已输入内容。占位提示同理，统一压到次级文本色，保证可读。 */
.auth-main :deep(.el-input__inner),
.auth-main :deep(.el-input__inner:hover),
.auth-main :deep(.el-input__inner:focus) {
  color: var(--dfc-text);
  caret-color: var(--dfc-text);
}

.auth-main :deep(.el-input__inner::placeholder) {
  color: var(--dfc-text-3);
}

/* ---------------------------------------------------- 输入区底色恒为纯白
 * 账号 / 口令输入框在**任何**状态下底色都必须是 #fff：常态、hover、focus
 * （含 .is-focus / :focus-within）、disabled（改密后回跳等场景）、表单错误态，
 * 以及浏览器自动填充（Chrome 会给 autofill 的 input 刷淡黄/淡蓝底）。
 * 只覆盖背景色，不碰 box-shadow —— 聚焦蓝环与错误红环仍由 Element Plus 提供。
 * 作用域限定在 .auth-main 内，不动 assets/main.css 的全局令牌（避免波及其它视图）。 */
.auth-main :deep(.el-input__wrapper),
.auth-main :deep(.el-input__wrapper:hover),
.auth-main :deep(.el-input__wrapper.is-focus),
.auth-main :deep(.el-input__wrapper:focus-within),
.auth-main :deep(.el-input.is-disabled .el-input__wrapper),
.auth-main :deep(.el-form-item.is-error .el-input__wrapper) {
  background-color: #fff;
}

/* 自动填充：用 1000px 内阴影盖住 UA 的 autofill 底色，文字色仍走 dfc 文本色；
 * transition 9999s 是兜底，防止个别内核在动画结束态回刷背景。 */
.auth-main :deep(.el-input__inner:-webkit-autofill),
.auth-main :deep(.el-input__inner:-webkit-autofill:hover),
.auth-main :deep(.el-input__inner:-webkit-autofill:focus),
.auth-main :deep(.el-input__inner:-webkit-autofill:active) {
  -webkit-box-shadow: 0 0 0 1000px #fff inset;
  box-shadow: 0 0 0 1000px #fff inset;
  -webkit-text-fill-color: var(--dfc-text);
  caret-color: var(--dfc-text);
  transition: background-color 9999s ease-in-out 0s;
}

.submit {
  width: 100%;
  margin-top: 6px;
  height: 44px;
  font-size: 14.5px;
  letter-spacing: 0.06em;
  border: none;
  background: linear-gradient(96deg, #2563eb 0%, #1d4ed8 100%);
  box-shadow: 0 8px 20px rgba(37, 99, 235, 0.24);
}

.submit:hover {
  background: linear-gradient(96deg, #1d4ed8 0%, #1e40af 100%);
}

.auth-foot {
  margin: 18px 0 0;
  font-size: 11.5px;
  line-height: 1.7;
  color: var(--dfc-text-3);
}

/* 错误提示两级：结论醒目，trace_id 弱化 */
.err-block {
  margin: 0 0 16px;
  padding: 9px 12px;
  border: 1px solid #fbd5d5;
  background: var(--dfc-danger-soft);
  border-radius: var(--dfc-radius-xs);
}

.err-msg {
  color: var(--dfc-danger);
  font-size: 12.5px;
  font-weight: 500;
  line-height: 1.55;
}

.err-trace {
  margin-top: 3px;
  color: #b07a7a;
  font-size: 11px;
  word-break: break-all;
}

/* 窄屏：收起深色板的多余装饰，压成顶部品牌条；整屏渐变改为上下两段实底 */
@media (max-width: 1024px) {
  .auth-page {
    grid-template-columns: minmax(0, 1fr);
    grid-template-rows: auto 1fr;
    background: #fff;
  }

  .stage {
    padding: 26px 28px;
    gap: 18px;
    background: linear-gradient(158deg, #0a1b32 0%, #0c2342 46%, #081627 100%);
  }

  .mesh,
  .glow,
  .points,
  .lead,
  .stage-foot {
    display: none;
  }

  .slogan {
    font-size: 24px;
    line-height: 1.35;
  }

  .stage-body {
    margin-top: 4px;
  }

  .eyebrow {
    margin-bottom: 8px;
  }

  .auth-main {
    padding: 30px 24px 44px;
    align-items: flex-start;
  }
}

/* 无障碍：系统要求减少动态时全部静止（保留原静态外观） */
@media (prefers-reduced-motion: reduce) {
  .mesh-stars circle,
  .glow {
    animation: none !important;
  }
}
</style>
