# DFC Web 客户端

数织云 DFC（Data Fusion Cloud）前端，使用 Vue 3、Vite、Element Plus、Pinia 和 Vue Router。功能与权限以[架构设计](../docs/design/数织云DFC架构设计.md)及[接口契约](../docs/design/接口契约.md)为准。

## 目录与约定

| 路径 | 职责 |
|---|---|
| `src/api/client.js` | 统一 HTTP 请求、响应信封与错误处理；401 清会话，强制改密转改密页，普通 403 不登出 |
| `src/stores/session.js` | 会话与权限缓存；服务端逐请求鉴权 |
| `src/router/index.js` | 登录、强制改密及页面访问守卫 |
| `src/views/prod/` | 业务页面 |
| `src/utils/format.js` | 展示格式化；缺失值显示“未知”，不替换为 0 |
| `src/components/prod/ErrorAlert.vue` | 错误文本、错误码与追踪标识；禁止用 `v-html` 渲染外部内容 |

部署关系见架构 §2.2。前端不得把进程启动或请求成功显示为节点就绪、维护完成或任务成功。

## 授权与业务分类

角色仅16模块布尔访问；8业务datasource/model/operator/lineage/resource/flow/execution_log/runtime_monitor，8平台overview/bus/node/alert/workspace/identity/audit/settings。模块false隐藏菜单/页面且URL/API/WS拒绝。SUPER全局管理、AUDITOR仅audit；自定义账户须模块、active空间成员及每账户/空间/模块动作，成员无动作无数据。前端显示不代替服务端授权，平台摘要钻取业务重新鉴权。

业务分类统一category_id/categories，每空间自定义单层、每资产恰一类，无folder双模型/固定全球六类/general回退。common真实builtin空间初始仅SUPER成员，后续成员按空间动作管理，无永久builtin锁/默认公开。成员可改分类共享，无额外批准或动作；仅published算子/模型可向有模块权限非成员共享读用，目标动作仍须校验。共享模型封装内部依赖不泄秘密；既有引用绑定源ID/精确版本/目标空间，关共享不撤销，源删除后新解析明确失效，已受理执行材料pins保留。

## 开发与构建

前提：已安装项目依赖，后端地址与 Vite 代理一致。以下命令本次未执行。

```bash
cd web
npm run dev       # 开发服务；/api 代理到 127.0.0.1:8899
npm run build     # 标准构建，产物位于 dist/
```

## 验证要求

交付前执行标准构建、单元测试及真实后端联调，检查浏览器兼容性和关键页面流程。本次仅调整文档，未运行这些验证；临时改变压缩方式或目标语法不能替代标准发布构建。

## 构建说明（2026-12-02 实测）

宿主 Windows 下 `npm run build` 曾在 `✓ 1707 modules transformed` 之后失败，错误原文：

    [vite:esbuild-transpile] remove C:\Users\black\AppData\Local\Temp\esbuild-<hash>: Access is denied.
    at node_modules/esbuild/lib/main.js:718:38

原因：`vite:esbuild-transpile` 会把渲染后的 chunk 整体交给 esbuild transform，而 esbuild 仅在输入超过 1MB 时才写临时文件，删除该临时文件时被宿主拒绝（该报错由 esbuild 的 Go 二进制自身抛出，所以把 TMPDIR/TMP/TEMP 指到项目内目录无效）。本仓库唯一超过 1MB 的输入是整包 element-plus（约 1.74MB）。

处理：`vite.config.js` 用 `manualChunks` 把 element-plus 按包内目录拆成多个远小于 1MB 的 vendor chunk（`vendor-ep-*` / `vendor-icons` / `vendor-vue`），从根本上不进入临时文件分支；不修改 `node_modules`，不改压缩方式或目标语法。element-plus 内部模块图本身跨目录环状（`es/index` 再导出各组件，组件又引用 focus-trap 等共享模块），按目录分包会产生 cyclic chunk 提示，ESM 下安全，`onwarn` 仅对该条提示降噪，其它告警照常输出。

实测命令与结果：

```bash
cd web
rm -rf dist && npm run build          # EXIT=0，✓ built in 15.53s，1707 modules transformed
node check-sfc.mjs $(find src -name '*.vue')   # 33 个文件全部 OK，EXIT=0
```
