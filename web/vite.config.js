import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import { fileURLToPath, URL } from 'node:url'
import { createRequire } from 'node:module'
import path from 'node:path'

// ---------------------------------------------------------------------------
// element-plus 细粒度分包
//
// 宿主环境缺陷：Windows 下 esbuild 的 transform 仅在输入 > 1MB 时落临时文件，删除该
// 临时文件时报 `remove ...: Access is denied`（由 esbuild Go 二进制自身抛出），导致
// `vite:esbuild-transpile` 失败。整包 element-plus 转译后约 1.7MB，是本仓库唯一超过
// 1MB 的 chunk。
//
// 解法：把 element-plus 按组件目录拆成多个 vendor chunk，全部 < 1MB，从根本上不进入
// 临时文件分支——不需要任何 node_modules 补丁或额外的包装脚本。
// ---------------------------------------------------------------------------
const require = createRequire(import.meta.url)
const elementPlusRoot = path
  .dirname(require.resolve('element-plus/package.json'))
  .replace(/\\/g, '/')

/** 由 element-plus 包内相对路径得出稳定的 chunk 名，例如 es/components/table → vendor-ep-table */
function elementPlusChunk(id) {
  const normalized = id.replace(/\\/g, '/')
  const rel = normalized.slice(elementPlusRoot.length + 1)
  if (/^es\/components\/([^/]+)/.test(rel)) {
    const name = rel.match(/^es\/components\/([^/]+)/)[1].replace(/[^a-z0-9]+/gi, '-').toLowerCase()
    return `vendor-ep-${name}`
  }
  if (/^es\/components$/.test(rel) || /^es\/components\/index/.test(rel)) return 'vendor-ep-root'
  // Vue SFC 编译产物辅助模块（`__vccOpts` 合并）本身不依赖任何东西，但几乎每个
  // 组件 chunk 都 import 它。若把它并进 vendor-ep-misc，就会出现
  // focus-trap → misc → form → … → focus-trap 的跨 chunk 环，实例化期命名导出
  // 仍是 undefined（浏览器报 `re is not a function`）。单独成 chunk 即打断环。
  if (/^es\/_virtual\//.test(rel)) return 'vendor-ep-helper'
  if (/^es\/locale/.test(rel)) return 'vendor-ep-locale'
  if (/^es\/directives/.test(rel)) return 'vendor-ep-directives'
  if (/^es\/hooks/.test(rel)) return 'vendor-ep-hooks'
  if (/^es\/utils/.test(rel)) return 'vendor-ep-utils'
  if (/^es\/constants/.test(rel)) return 'vendor-ep-constants'
  if (/^es\/(index|make-installer|defaults|config-provider|version)/.test(rel)) return 'vendor-ep-root'
  if (/^dist\//.test(rel)) return 'vendor-ep-styles'
  return 'vendor-ep-misc'
}

const vendorChunks = (id) => {
  if (!id.includes('node_modules')) return undefined
  const normalized = id.replace(/\\/g, '/')
  if (normalized.startsWith(elementPlusRoot + '/')) return elementPlusChunk(normalized)
  if (normalized.includes('@element-plus/icons-vue')) return 'vendor-icons'
  if (normalized.includes('/lodash-es/') || normalized.includes('/@vueuse/')) return 'vendor-ep-utils'
  if (normalized.includes('/@vue/') || normalized.includes('/vue/') || normalized.includes('pinia') || normalized.includes('vue-router')) {
    return 'vendor-vue'
  }
  return 'vendor-misc'
}

export default defineConfig({
  plugins: [vue()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
  },
  server: {
    port: 5173,
    proxy: {
      '/api': { target: 'http://127.0.0.1:8899', changeOrigin: true },
    },
    // 不监听 SFC 编译期的临时落盘目录：@vue/compiler-sfc 会在源文件旁建
    // `.<name>.<pid>.<uuid>.tmpdir/`，Windows 上 chokidar 对它 EBUSY 会把整个
    // dev server 打挂（曾是 LoginPage/ServiceLogs 直接崩掉的原因）。项目 TEMP 同理。
    watch: {
      ignored: ['**/.*.tmpdir/**', '**/.*.tmp', '**/TEMP/**', '**/web/dist/**'],
    },
  },
  build: {
    outDir: 'dist',
    // 保留旧哈希产物：正在打开的页面仍引用上一次构建的 JS/CSS，直接清空 dist 会让
    // 它们的懒加载 chunk 与样式表 404，整页退化成没有样式的裸文本（看起来像“页面畸形”）。
    emptyOutDir: false,
    chunkSizeWarningLimit: 900,
    rollupOptions: {
      onwarn(warning, warn) {
        // element-plus 内部模块图本身是跨目录环状的（es/index 再导出 popper/dialog/select 等，
        // 而这些组件又引用 focus-trap 等共享模块），按目录分包必然产生 cyclic vendor chunk。
        // ESM chunk 之间的循环引用是安全的（无 CJS 的 undefined 执行序问题），此处只做降噪，
        // 不隐藏其它任何构建告警。
        if (warning.code === 'CIRCULAR_CHUNK_DEPENDENCY' || /Circular chunk/.test(warning.message || '')) return
        warn(warning)
      },
      output: {
        manualChunks: vendorChunks,
      },
    },
  },
})
