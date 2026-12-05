# operators-paging 报告（算子列表截断 → 分页可达）

> 任务：闭合 `docs/impl/文档与实现差异.md` §3.3 第 16 条——前端算子列表一次只取 200 条再本地过滤，超出部分只给一句截断提示，后续条目不可达。
> 执行人：子代理 operators-paging；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只改 `web/src` 与配套测试（新增 2 个文件、改 1 个视图、改 1 个 api 注释）；未碰 `dfc/**`、`docs/design/**`、差异台账；未 `npm install`（无新依赖）；未执行任何 git 命令。附带影响：`npm run build` 重写了 `web/dist`（构建产物，可随时重建）。

## 0. 一句话结论

算子列表从「一次取 200 条 + 截断提示」改成「按契约信封 `{items,total,page,size}` 首屏取第 1 页（`size=200`）+『加载后续 200 个』逐页取到 `total`」，合并按 `op` 去重保序；总数据来服务端 `total` 而不是本页长度，换页失败只落底部错误条不清空已加载行。纯函数 7 例 + SFC 编译用例全部真实跑绿（`pass 7 / fail 0`），全量 SFC 编译与 `vite build` 均通过。

## 1. 先确认后端字段，没有猜

- 后端列表处理：`dfc/web/handlers/operator.py:50-67` —— `GET /operators` 返回 `{items, total, page, size}`，`page` 从 1 起，`size` **缺省 20、上限 200**（`MAX_PAGE_SIZE`），`total` 是过滤后、分页前的总数。**没有 `cursor`/`truncated` 这类字段**，分页就是 `page`/`size`。
- 服务端过滤：`dfc/services/operator/operator.py:1150-1211` 支持 `kind/status/q/workspace_id/category_id`，`q` 只匹配 `op`/`name` 的小写子串（与前端本地过滤语义一致），切片前有稳定排序。
- 前端已有解包：`web/src/api/operators.js:61`（`listOperators`）把 query 原样透传，返回的就是同一形状信封。

结论：不需要新契约，也不需要服务端改动；缺的只是前端「逐页取 + 合并 + 入口」这一层。

## 2. 改动清单（file:line）

### 2.1 新增 `web/src/utils/operatorPaging.js`（纯函数，可单测）

- `web/src/utils/operatorPaging.js:13` `export const OPERATOR_PAGE_SIZE = 200` —— 与契约上限一致，避免各处散落魔数。
- `web/src/utils/operatorPaging.js:19` `operatorPageQuery(query, page = 1, size = OPERATOR_PAGE_SIZE)` —— 分页参数放最后，`size` 夹到 200（>200 按 200，非法/缺失按 200），`page` 非法回落 1，其余筛选原样带过去。
- `web/src/utils/operatorPaging.js:30` `mergeOperatorRows(loaded, incoming)` —— 按 `op` 去重，后到覆盖先到（同一算子状态变了以新页为准），`Map` 保序保证首屏顺序不被翻页打乱。
- `web/src/utils/operatorPaging.js:47` `operatorPageState(data, loaded = [])` —— 返回 `{items,total,page,size,hasMore}`；`total` 缺失/非法回落到合并后行数；`hasMore` 要求**本页非空**且 `items.length < total`，空页即收手。

### 2.2 新增 `web/src/utils/operatorPaging.test.js`（`node --test`，7 例）

| 用例（行号） | 守的是什么 |
| --- | --- |
| `:33` envelope page 1 of 250 rows stops at 200 and reports the remaining ones | 首屏只渲染 200、`total=250`、`hasMore=true` |
| `:47` truncated entries are reachable: the 201st row lands in the merged list | 第 201 条 `op-0201`/`op-0225`/`op-0250` 合并后可达；250 条无重复；首条仍是 `op-0001`（保序） |
| `:60` overlapping page boundaries dedupe by op and keep the fresher row | 页边界错位重复时按 `op` 去重，且取后到那份状态 |
| `:71` an empty page ends paging even when total still looks larger | 服务端回空页就停，不让入口变成无效点击 |
| `:77` query builder keeps filters, clamps size to the contract cap and forces the page | `size=500` 被夹到 200、`page` 被强制、筛选不丢 |
| `:91` missing or stringly envelope fields degrade without inventing rows | 缺字段/字符串数字不编造行、不产生 `hasMore` |
| `:104` Operators.vue wires the paging helpers and renders a load-more control | 用 `@vue/compiler-sfc` 真实编译视图，断言接线与模板里确有 `loadMore`/`hasMore` |

第 7 例是必需的：本仓库**没有 vitest / jsdom / @vue/test-utils**（`web/package.json` 只有 vite，`node_modules` 里也没有 vitest），所以按仓库既有做法（`web/check-sfc.mjs` + `node --test`，参见 `web/src/utils/operatorControls.test.js`）用真编译器把 `.vue` 编一遍，防止「工具改好了但视图没接上」。

### 2.3 `web/src/views/prod/Operators.vue`

- 脚本接线：`web/src/views/prod/Operators.vue:738` 从 `@/utils/operatorPaging.js` 引入三个符号；`:818-826` 新增 `total`/`loadedPage`/`pageSize`/`hasMore`/`loadingMore`/`moreError` 与 `remaining`（`total - items.length`）。
- 首屏：`web/src/views/prod/Operators.vue:924` `load()` 改为 `listOperators(operatorPageQuery(operatorQuery(), 1, OPERATOR_PAGE_SIZE))`，再用 `operatorPageState(data)` 写入 `items/total/loadedPage/pageSize/hasMore`；失败分支同时复位 `loadedPage/hasMore`，避免用旧页号去翻。
- 逐页：`web/src/views/prod/Operators.vue:963` `loadMore()` —— 取 `loadedPage + 1`（`:970`），`operatorPageState(data, items.value)` 合并（`:971`）；服务端没回 `page` 时按本次请求页号记账（否则会反复重取同一页）；**本页没带来新行就 `hasMore = false`**（`:978`）防死循环；异常只写 `moreError`，已加载行保留。
- 提示与入口：`web/src/views/prod/Operators.vue:100` 头部「已加载 X / 共 Y 个」（有筛选时显示「筛选自已加载的 X 个，共 Y 个」，不把已加载行数冒充总数）；`:262-270` 表格底部「加载后续 N 个」按钮（`hasMore` 才出现，`N = min(pageSize, remaining)`）；`:271` 失败时的 `ErrorAlert` 贴在表尾；`:232-250` 本地筛选无命中的空态补「已加载 X / Y，后续页可能还有」+ 加载按钮——这条最要紧：筛选是本地做的，已加载行里没有命中不代表后面没有。
- 样式：`web/src/views/prod/Operators.vue:1887` `.table-foot-error { margin: 0 12px 12px; }`。
- 文件头契约注释同步（`:9` 起）。

### 2.4 `web/src/api/operators.js`

只改注释：`web/src/api/operators.js:57-60` 说明 `page`/`size` 原样透传、本层不缓存也不自动翻页，逐页取与合并顺序由 `@/utils/operatorPaging.js` 决定。**逻辑未改**——`listOperators` 本来就透传 query，加一层包装只会多一处要同步的地方。

## 3. 验证证据（真实命令与输出）

```
$ cd web && node check-sfc.mjs src/views/prod/Operators.vue
OK src/views/prod/Operators.vue script=38159B template=104300B
```

```
$ cd web && node --test src/utils/operatorPaging.test.js
ℹ tests 7
ℹ suites 0
ℹ pass 7
ℹ fail 0
ℹ cancelled 0
ℹ skipped 0
ℹ todo 0
ℹ duration_ms 843.7576
```

```
$ cd web && node check-sfc.mjs $(find src -name '*.vue')   # 全部视图
...（逐行 OK，最后一行）
OK src/views/prod/Workspaces.vue script=26143B template=69474B
SFC_ALL_EXIT=0
```

```
$ cd web && npm run build
...
dist/assets/ModelDetail-1wACtHXS.js   135.37 kB │ gzip:  41.51 kB
dist/assets/vendor-misc-CsoItPoS.js   311.43 kB │ gzip: 105.23 kB
✓ built in 25.00s
BUILD_EXIT=0
```

（`vite build` 不清 `dist`，目录里会同时留着几代旧 hash 的 `Operators-*.js`；产物可随时重建，未清理。）

## 4. 未覆盖 / 风险（照实写）

1. **没有组件级渲染测试**：仓库无 jsdom，交互（点按钮 → 发第二页请求 → 追加行）靠纯函数用例 + 编译断言覆盖，没有真 DOM 行为覆盖。要补得先引入 vitest/jsdom，超出「不加依赖」的边界。
2. **筛选仍在本地做**：`rows`（`web/src/views/prod/Operators.vue:891`）仍按 kind/分类/状态/关键词过滤已加载行。所以「筛到的是已加载的那部分」，头部与空态都已写明范围（不再说成全部）。服务端 `q/kind/status` 参数存在但本轮没切到服务端过滤——那会改变搜索交互（每次输入打服务端），不在本条余项范围内。
3. **分栏计数基于已加载行**：`内置/自建/已发布` 三个统计仍数 `items`，不是服务端总数；条数超过 200 时这三格是「已加载部分的计数」。要精确得让服务端出 aggregate，属新接口。
4. **分类下拉的兜底仍取 200 行**：`web/src/api/operators.js:90` 在没传 rows 时用 `size: 200` 取一页来推分类；Operators.vue 已改为传 `items`（`web/src/views/prod/Operators.vue:941`、`:980`），但该兜底路径在有 200+ 算子时仍可能漏分类。
5. **`page`/`size` 之外的稳定性依赖服务端排序**：翻页正确性假设服务端排序稳定（`dfc/services/operator/operator.py:1150-1211` 有序切片）。若列表在翻页期间有增删，可能出现边界重复/漏行——前端按 `op` 去重只能消除重复，消不了漏行。
6. **已知的既有失败（非本任务）**：`node --test src/utils/operatorControls.test.js` 为 `tests 11 / pass 10 / fail 1`，失败断言是 ModelDetail 里的 `/operatorCallSpec\.value = validateCallSpec\(detail\?\.call_spec\)/`，现文件 `web/src/views/prod/ModelDetail.vue:3314` 是 `const spec = validateCallSpec(detail?.call_spec)`——他人改动留下的陈旧断言，与算子列表无关，未触碰。

## 5. 复跑方式

```
cd web
node check-sfc.mjs src/views/prod/Operators.vue
node --test src/utils/operatorPaging.test.js
```
