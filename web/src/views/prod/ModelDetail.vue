<!--
  数据资产 · 融合模型详情（画布）

  契约：docs/design/接口契约.md §9.3 与 §6.1
  · GET /models/{id} → 模型头（含整数 draft_revision）+ nodes:[{id,type,title,sub,x,y,w,h,spec{}}] + edges:[]
    · input/output 节点的 spec 只有 fields/samples，不含库表名与 sql（库表在流程的 extract/load）
  · PUT /models/{id} {expected_draft_revision!, name?, desc?, nodes?, edges?}
    → 模型对象（含新 draft_revision）；404 model.not_found、409 model.version_conflict、400 common.bad_param
    副作用：status 置 draft；已发布版本不受影响
  · POST /models/{id}/publish {expected_draft_revision!, note?} + Idempotency-Key
    → {version,status:"building",build_id,message}；409 model.not_publishable
    异步：立即返回「已受理」，构建结果靠 GET /models/{id}/versions 轮询
  · GET /models/{id}/versions
    → [{version,status,owner,created_at,promoted_at,note,fp_source,fp_package,fp_env,snapshot_id,operation_id}]
    status=built 只表示构建完成；published 只由上线（promote）与 promoted_at 一起写
  · POST /models/{id}/preview {node_id!, limit?}(默认8/上限200) → {node_id,node_title,columns,rows:[[…]],total,ms}
    纯计算，不落库不产生包
  · 拖拽坐标只改本地，点「保存草稿」才回写（必须带 expected_draft_revision）
  · 无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div>
        <div class="page-title">
          {{ model.name || id }}
          <span v-if="model.status" class="pill ml8" :class="pillTone(model.status)">{{ statusText(model.status) }}</span>
          <!-- 契约 §8.3：model.version 只是最近一次构建的版本号，线上指针只有 current_version 一个 -->
          <span v-if="model.current_version" class="pill ok ml8 mono">线上 {{ model.current_version }}</span>
          <span v-else class="pill ml8">未上线</span>
          <span v-if="model.version" class="pill info ml8 mono">最近构建 {{ model.version }}</span>
          <span class="pill info ml8" title="画布编辑与保存都只作用于草稿；线上版本只读，草稿改动不会影响线上">正在编辑：草稿</span>
          <span v-if="dirty" class="pill warn ml8">未保存</span>
        </div>
        <p class="page-desc">查看模型结构、版本与发布状态。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="reload">刷新</el-button>
        <el-button size="small" type="primary" @click="$router.push('/models')">返回列表</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" class="mb12">
      <template #hint>
        <span v-if="error.err === 'model.version_conflict'" class="hint-warn">
          草稿已被他人更新，请刷新后再保存。
        </span>
      </template>
    </ErrorAlert>
    <ErrorAlert v-if="notice" :error="notice" soft title="提示" class="mb12" />

    <div class="grid-2-1 mb16">
      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot" />模型信息</div>
          <span class="dim small">模型信息由服务端实时读取</span>
        </div>
        <div class="card-body">
          <div class="kv-cells">
            <div class="kv-cell">
              <span class="k">模型 ID</span>
              <span class="v mono break-all">{{ id }}</span>
            </div>
            <div class="kv-cell">
              <span class="k">状态</span>
              <span class="v">
                <span class="pill" :class="pillTone(model.status)">{{ statusText(model.status) || '未知' }}</span>
              </span>
            </div>
            <div class="kv-cell">
              <span class="k">线上版本</span>
              <span class="v">
                <span v-if="model.current_version" class="pill ok mono">{{ model.current_version }}</span>
                <span v-else class="pill">未上线</span>
              </span>
            </div>
            <div class="kv-cell">
              <span class="k">上线时间</span>
              <span class="v mono small">{{ model.promoted_at || '—' }}</span>
            </div>
            <div class="kv-cell">
              <span class="k">最近构建</span>
              <span class="v">
                <span v-if="model.version" class="pill info mono">{{ model.version }}</span>
                <span v-else class="pill">—</span>
              </span>
            </div>
            <div class="kv-cell">
              <span class="k">负责人</span>
              <span class="v">{{ model.owner || '—' }}</span>
            </div>
            <div class="kv-cell">
              <span class="k">更新时间</span>
              <span class="v mono small">{{ model.updated_at || '—' }}</span>
            </div>
            <div class="kv-cell">
              <span class="k">草稿版本</span>
              <span class="v">
                <span class="pill mono">{{ draftRevision == null ? '—' : `第 ${draftRevision} 版` }}</span>
              </span>
            </div>
            <div class="kv-cell">
              <span class="k">节点 / 连线</span>
              <span class="v num">{{ nodes.length }} / {{ edges.length }}</span>
            </div>
            <div class="kv-cell">
              <span class="k">画布状态</span>
              <span class="v">
                <span class="pill" :class="dirty ? 'warn' : 'ok'">{{ dirty ? '有未保存修改' : '与草稿一致' }}</span>
              </span>
            </div>
          </div>
          <div class="model-desc">
            <span class="k">说明</span>
            <span class="v">{{ model.desc || '—' }}</span>
          </div>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot" />版本与操作</div>
          <span class="dim small">共 {{ versions.length }} 个版本</span>
        </div>
        <div class="card-body">
          <div class="flex wrap gap8">
            <el-button size="small" :disabled="!canWrite || !dirty" :loading="saving" @click="saveDraft">保存草稿</el-button>
            <el-button size="small" type="primary" :disabled="!canPublish" :loading="publishing" @click="openPublish">
              发布新版本
            </el-button>
            <el-button size="small" :loading="versionsLoading" @click="loadVersions">刷新版本</el-button>
            <el-button size="small" @click="versionsDrawerOpen = true">版本历史</el-button>
          </div>
          <div v-if="!versions.length" class="empty-versions mt12">
            还没有发布版本。当前编辑的是<b>草稿</b>；点「发布新版本」把草稿冻结成第
            <b class="mono">{{ draftRevision ?? 1 }}</b> 版，线上版本只读，草稿继续演进不影响线上。
          </div>
          <div v-else class="dim small mt12">
            发布会冻结当前草稿（第 <b class="mono">{{ draftRevision ?? '—' }}</b> 版）；线上版本只读，草稿改动不会影响线上。
            <span class="dim">构建异步进行，进度到「版本历史」看。</span>
          </div>
        </div>
      </div>
    </div>

    <div class="workbench mb16" :class="{ 'is-canvas-fullscreen': canvasFullscreen }">
      <div class="wb-head">
        <div class="card-title"><span class="dot" />无限画布</div>
        <div class="flex items-center gap8">
          <el-tooltip :content="canvasFullscreen ? '退出全屏（Esc）' : '全屏查看画布'" placement="bottom" :show-after="300">
            <el-button size="small" text @click="toggleCanvasFullscreen">{{ canvasFullscreen ? '退出全屏' : '全屏' }}</el-button>
          </el-tooltip>
        </div>
      </div>
      <div class="wb-body" :class="{ 'no-right': rightCollapsed }">
        <div class="wb-canvas">
          <GraphCanvas
            ref="canvas"
            :nodes="nodes"
            :edges="edges"
            :selected="selectedId"
            :selected-edge="selectedEdgeId"
            :editable="canWrite"
            :readonly="!canWrite"
            :palette="paletteGroups"
            :palette-collapsed="leftCollapsed"
            :height="canvasHeight"
            :fill="true"
            @select="onSelect"
            @move="onMove"
            @add-node="addNode"
            @remove-node="removeNode"
            @connect="connectNodes"
            @disconnect="disconnectEdge"
            @select-edge="onSelectEdge"
            @toggle-palette="toggleLeft"
          >
            <template #node="{ node }">
              <ModelNodeCard
                :node="node"
                :can-write="canWrite"
                :label="canvasNodeTypeLabel(node.type)"
                :color="nodeTypeColor(node.type)"
                :inputs="canvasPorts[node.id] ? canvasPorts[node.id].ins : []"
                :outputs="canvasPorts[node.id] ? canvasPorts[node.id].outs : []"
                @remove="removeNode"
                @open-structure="openStructure"
              />
            </template>
          </GraphCanvas>
        </div>

        <aside class="wb-panel">
          <div class="panel-head">
            <div class="panel-head-main">
              <span class="panel-title">节点配置</span>
              <span v-if="selected" class="panel-sub">
                <span class="panel-dot" :class="`panel-dot-${selType}`" />
                {{ nodeTypeLabel(selected.type) }}
              </span>
            </div>
            <div class="panel-head-actions">
              <el-button v-if="selected" link size="small" @click="collapseRight">收起</el-button>
            </div>
          </div>

          <div v-if="selected" ref="panelBodyRef" class="panel-body">
            <!-- 概览：只读的节点定位（文案随类型切换）；可改的信息在下面的基本信息卡片 -->
            <section class="cfg-card cfg-overview">
              <div class="cfg-card-head">
                <span class="cfg-card-title">概览</span>
              </div>
              <div class="cfg-card-body">
                <div class="node-intro">
                  <p v-for="(line, i) in nodeIntroLines" :key="i" class="node-intro-line">{{ line }}</p>
                </div>
              </div>
            </section>

            <!-- 基本信息：ID 只读、放在最上面，标题（可改）在它下面，说明在后（用户 18:16 指定顺序；标签只显示「ID」，18:18）；
                 各类型专属配置在下面按卡片分组（类型只在标题栏用图标/标签表达） -->
            <section class="cfg-card cfg-basic">
              <div class="cfg-card-head">
                <span class="cfg-card-title">基本信息</span>
              </div>
              <div class="cfg-card-body">
                <div class="form-grid">
                  <span class="field-label">ID</span>
                  <span class="basic-value mono">{{ selected.id }}</span>
                  <span class="field-label">标题</span>
                  <el-input v-if="canWrite" :model-value="selected.title" size="small" class="grow" placeholder="给节点起个名字" @input="setNodeTitle" />
                  <b v-else class="grow">{{ selected.title || '—' }}</b>
                  <!-- 算子节点的版本选择上移到基本信息（用户 13:49 指定：算子配置不另出卡） -->
                  <template v-if="selType === 'operator'">
                    <span class="field-label">版本</span>
                    <el-select v-if="canWrite && currentOp(selected)" :model-value="currentOpVersion(selected)" size="small" class="ver-select grow" placeholder="版本" @change="setNodeOperatorVersion">
                      <el-option v-for="v in operatorVersions" :key="v.value" :label="v.label" :value="v.value" />
                    </el-select>
                    <b v-else-if="currentOp(selected)" class="grow">v{{ currentOpVersion(selected) }}</b>
                    <span v-else class="dim small">未绑定算子</span>
                  </template>
                  <template v-if="canEditNote">
                    <span class="field-label">说明</span>
                    <el-input v-if="canWrite" :model-value="selected.spec?.note" size="small" class="grow" placeholder="可选：这个节点负责什么" @input="setNodeNote" />
                    <b v-else class="grow">{{ selected.spec?.note || '—' }}</b>
                  </template>
                </div>
                <el-alert v-if="operatorSpecError" :title="operatorSpecError" type="error" :closable="false" class="mt8" />
              </div>
            </section>

            <!-- 输入节点：只声明入口结构 + 测试样例，不配数据源/表名/SQL（设计 §4.2） -->
            <template v-if="selType === 'input'">
              <section class="cfg-card cfg-params">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">参数配置</span>
                  <span class="cfg-card-desc">本节点的协议/格式参数，随草稿保存</span>
                </div>
                <div class="cfg-card-body">
                  <div class="form-grid">
                    <span class="field-label">解析协议</span>
                    <el-select v-model="protocolDraft" size="small" :disabled="!canWrite" @change="onProtocolChange">
                      <el-option v-for="p in PROTOCOL_OPTIONS" :key="p.value" :label="p.label" :value="p.value" :disabled="!!p.disabled" />
                    </el-select>
                  </div>
                </div>
              </section>

              <section class="cfg-card cfg-test-data">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">测试数据</span>
                  <span class="cfg-card-desc">随草稿保存，不随发布进入运行</span>
                </div>
                <div class="cfg-card-body">
                  <!-- 已保存行数/字节在左、来源切换在右（用户 18:02 第 2 点）；样例来源二选一，另一种直接隐藏（用户 18:08） -->
                  <div class="cfg-file-row">
                    <span class="dim small nowrap cfg-file-status">已保存 <b class="mono">{{ sampleRows.length }}</b> 行 · <span class="mono">{{ sampleBytes }}</span> 字节</span>
                    <span class="spacer" />
                    <!-- 切到「上传文件」要当场弹系统文件框（用户 18:33）：change 与 click 都在同一个用户手势里，
                         交给 requestFilePicker 去重后调隐藏 input 的 click() -->
                    <el-radio-group v-model="sampleMode" size="small" :disabled="!canWrite" @change="onSampleModeChange">
                      <el-radio-button value="paste">直接粘贴</el-radio-button>
                      <el-radio-button value="file" @click="requestFilePicker">上传文件</el-radio-button>
                    </el-radio-group>
                    <!-- 多文件读取期间给一行轻量进度，同时禁用导入区（用户 22:45 第 1、2 点） -->
                    <span v-if="sampleImporting" class="cfg-inline-result is-muted">正在读取文件…</span>
                  </div>
                  <!-- 上传文件：整块区域就是放置区，点击或拖拽即可打开系统文件框并解析（用户 18:25）；
                       空闲时不显示任何文字，仅用 aria-label 标记可点区域；已选文件时只留下方回显行（用户 18:43） -->
                  <template v-if="sampleMode === 'file'">
                    <div
                      v-if="!uploadedFile"
                      class="cfg-dropzone"
                      aria-label="上传文件"
                      :class="{ 'is-disabled': !canWrite || !protocolReady || sampleImporting }"
                      role="button"
                      tabindex="0"
                      @click="onDropzoneClick"
                      @keydown.enter.prevent="onDropzoneClick"
                      @dragover.prevent
                      @drop.prevent="onSampleDrop"
                    >
                      <!-- @click.stop：程序化 el.click() 的事件会冒回放置区，不拦会自己触发自己 -->
                      <input ref="sampleFileInput" class="file-input" type="file" multiple :disabled="!canWrite || sampleImporting" @click.stop @change="onSampleFile" />
                      <span v-if="!canWrite" class="cfg-dropzone-text">当前角色不能改这张草稿。</span>
                      <span v-else-if="!protocolReady" class="cfg-dropzone-text is-error">{{ parseBlockedReason }}</span>
                    </div>
                    <!-- 上传回显：文件名 + 解析结果同一行，文件名后的 × 删掉这个文件（用户 18:25） -->
                    <div v-if="uploadedFile" class="cfg-file-chip-row">
                      <span class="dim small mono cfg-file-name" :title="uploadedFile.name">{{ uploadedFile.name }}</span>
                      <el-button link class="cfg-file-x" :disabled="!canWrite" title="删除该文件" @click.stop="dropUploadedFile">×</el-button>
                      <span class="cfg-inline-result" :class="uploadedFile.ok ? 'is-ok' : 'is-error'">{{ uploadedFile.message }}</span>
                    </div>
                  </template>
                  <el-input
                    v-else
                    v-model="sampleDraft"
                    type="textarea"
                    :rows="5"
                    class="mono"
                    :disabled="!canWrite"
                    placeholder='粘贴 JSON 样例，例如 [{"id": 1, "name": "wang"}]；上限 200 行、256 KB。'
                  />
                  <!-- 「解析并保存」只给粘贴模式：上传模式选中文件就已解析存库，不再出按钮与提示（用户 18:45） -->
                  <div v-if="sampleMode !== 'file'" class="cfg-btn-row">
                    <el-button size="small" :loading="sampleSaving" :disabled="!sampleDraft.trim() || !protocolReady || sampleImporting" @click="applySampleDraft">解析并保存</el-button>
                    <!-- 解析结果紧跟按钮右侧同一行：失败 error 色、成功 success 色（用户 18:02 第 4 点）；禁用原因次要色（用户 18:08） -->
                    <span v-if="sampleError" class="cfg-inline-result is-error">{{ sampleError }}</span>
                    <span v-else-if="sampleNotice" class="cfg-inline-result is-ok">{{ sampleNotice }}</span>
                    <span v-else-if="parseBlockedReason" class="cfg-inline-result is-muted">{{ parseBlockedReason }}</span>
                    <span class="spacer" />
                    <!-- 清除样例与上行同为粘贴模式专属：上传模式用文件名后的 × 删文件（用户 18:25） -->
                    <el-button size="small" link class="cfg-danger-link" :disabled="!sampleRows.length" @click="clearSamples">清除样例</el-button>
                  </div>
                </div>
              </section>

              
              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">结构定义</span>
                  <span class="cfg-card-desc">{{ fieldCount }} 个节点</span>
                </div>
                <div class="cfg-card-body">
                  <!-- 配置面板只放只读缩略图；结构树在抽屉里的独立画布上编辑（用户 21:33：平铺列表升级为结构树） -->
                  <!-- 缩略图统一带根 $：没字段时也显示根，空态不再提示「生成」（用户 22:45 第 1、3 点） -->
                  <div class="ft-thumb" @click="openTree">
                    <FieldTreeCanvas :nodes="fieldRows" with-root class="ft-thumb-tree" />
                    <span v-if="canWrite" class="ft-thumb-tip">编辑结构</span>
                  </div>
                  <!-- 说明文字移到缩略图下方（用户 23:00）；列标题与取样来源不再展示（22:56 第 2、3 点） -->
                  <div class="panel-hint">入口字段声明；下游按此取数。点缩略图打开结构树，可增删改节点。</div>
                </div>
              </section>
            </template>

            <!-- 算子节点：入参/出参带含义（设计 §4.2：算子只回填七属性结构 + 参数取值） -->
            <template v-if="selType === 'operator'">
              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">入参</span>
                  <span class="cfg-card-desc">{{ bindingRows.length }} 项</span>
                </div>
                <div class="cfg-card-body">
                  <div class="panel-hint">
                    <template v-if="operatorCallSpec">按所选版本 call_spec.parameters 动态生成；含义取算子声明，空串与未填不互相代替。</template>
                    <template v-else>每个入参只能选一种：绑上游字段或填固定值。</template>
                  </div>
                  <el-alert v-if="paramProblemText" :title="paramProblemText" type="warning" :closable="false" class="mt8" />
                  <div v-if="!bindingRows.length" class="cfg-empty">这个版本没有声明入参；选一个算子或换版本后再看。</div>
                  <div v-for="(b, i) in bindingRows" :key="i" class="param-card">
                    <div class="param-head">
                      <span class="mono param-name">{{ b.name }}</span>
                      <span class="dim small">{{ b.type || '未声明' }}<template v-if="b.required"> · 必填</template><template v-if="b.variadic"> · 可变参</template></span>
                      <span class="param-doc">{{ b.meaning || '—' }}</span>
                    </div>
                    <div class="param-body">
                      <template v-if="b.dcg">
                        <el-select
                          v-if="b.control === 'select' || b.control === 'iselect'"
                          v-model="b.valueText"
                          size="small"
                          class="bind-value grow"
                          :filterable="b.control === 'iselect'"
                          :allow-create="b.control === 'iselect'"
                          :default-first-option="false"
                          :placeholder="b.control === 'select' ? '只能选声明里的选项' : '选一项建议值或自己填'"
                          :disabled="!canWrite"
                          @change="onDcgRowChange(b)"
                        >
                          <el-option v-for="o in b.options" :key="o.label" :label="o.label" :value="optionText(o.value)" />
                        </el-select>
                        <el-switch v-else-if="b.control === 'switch'" v-model="b.boolValue" size="small" class="bind-value" :disabled="!canWrite" @change="onDcgRowChange(b)" />
                        <el-input-number v-else-if="b.control === 'number'" v-model="b.numValue" size="small" class="bind-value" :controls="false" :disabled="!canWrite" @change="onDcgRowChange(b)" />
                        <el-input
                          v-else
                          v-model="b.valueText"
                          size="small"
                          class="bind-value grow"
                          :type="b.control === 'textarea' || b.variadic || b.source_kind === 'function_literal' || b.source_kind === 'regex_literal' ? 'textarea' : 'text'"
                          :rows="b.control === 'textarea' ? 3 : b.variadic ? 2 : 1"
                          :placeholder="dcgRowHint(b)"
                          :disabled="!canWrite"
                          @input="onDcgRowChange(b)"
                        />
                      </template>
                      <template v-else>
                        <el-select v-model="b.source" size="small" class="bind-source" :disabled="!canWrite" @change="applyBindings">
                          <el-option label="绑上游" value="binding" />
                          <el-option label="固定值" value="value" />
                        </el-select>
                        <template v-if="b.source === 'binding'">
                          <el-select v-model="b.from_node" size="small" class="bind-node" placeholder="来源节点" :disabled="!canWrite" @change="applyBindings">
                            <el-option v-for="u in upstreamNodes" :key="u.id" :label="u.title || u.id" :value="u.id" />
                          </el-select>
                          <el-input v-model="b.output_field" size="small" class="bind-field" placeholder="来源字段" :disabled="!canWrite" @change="applyBindings" />
                        </template>
                        <el-select
                          v-else-if="b.control !== 'input'"
                          v-model="b.valueText"
                          size="small"
                          class="bind-value grow"
                          :filterable="b.control === 'iselect'"
                          :allow-create="b.control === 'iselect'"
                          :default-first-option="false"
                          :placeholder="b.control === 'select' ? '只能选声明里的选项' : '选一项或自己填'"
                          :disabled="!canWrite"
                          @change="applyBindings"
                        >
                          <el-option v-for="o in b.options" :key="o.label" :label="o.label" :value="optionText(o.value)" />
                        </el-select>
                        <el-input v-else v-model="b.valueText" size="small" class="bind-value grow" :placeholder="valueHint(b.type)" :disabled="!canWrite" @change="applyBindings" />
                      </template>
                      <el-button link size="small" :disabled="!canWrite" @click="removeBinding(i)">清除</el-button>
                    </div>
                    <div v-if="b.valueError" class="hint-warn small">{{ b.valueError }}</div>
                  </div>
                </div>
              </section>

              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">出参</span>
                  <span class="cfg-card-desc">{{ operatorOutputRows.length }} 项</span>
                </div>
                <div class="cfg-card-body">
                  <div class="panel-hint">按算子声明的 output_spec 只读展示；含义取 contract.returns。</div>
                  <div v-if="!operatorOutputRows.length" class="cfg-empty">这个版本没有声明出参。</div>
                  <div v-for="o in operatorOutputRows" :key="o.name" class="struct-row readonly">
                    <span class="mono grow">{{ o.name }}</span>
                    <span class="dim small">{{ o.type || 'any' }}</span>
                    <span class="dim small grow">{{ o.meaning || '—' }}</span>
                  </div>
                </div>
              </section>

            </template>

            <!-- 虚拟表：唯一字段定义点；列表只显 标识/类型/含义，细节进弹窗 -->
            <template v-if="selType === 'vtable'">
              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">结构定义</span>
                  <span class="cfg-card-tools">
                    <span class="cfg-card-desc">{{ fieldRows.length }} 列</span>
                    <el-button v-if="canWrite" size="small" @click="structDialogOpen = true">编辑结构</el-button>
                  </span>
                </div>
                <div class="cfg-card-body">
                  <div class="cols-wrap">
                    <table class="cols-table struct-table">
                      <thead>
                        <tr>
                          <th class="c-name">字段名</th>
                          <th class="c-type">类型</th>
                          <th class="c-biz">含义</th>
                          <th class="c-default">默认值</th>
                          <th class="c-sample">样例</th>
                          <th class="c-null">可空</th>
                          <th class="c-pk">主键</th>
                        </tr>
                      </thead>
                      <tbody>
                        <tr v-for="(f, i) in fieldRows" :key="i" class="cols-main">
                          <td><span class="mono ell" :title="f.name">{{ f.name || '未命名' }}</span></td>
                          <td><span class="dim small ell">{{ fieldTypeLabel(f.type) }}</span></td>
                          <td><span class="col-meaning" :title="f.business_name">{{ f.business_name || '—' }}</span></td>
                          <td><span class="dim small mono ell" :title="f.default">{{ f.default === '' ? '—' : f.default }}</span></td>
                          <td><span class="dim small ell" :title="f.sample">{{ f.sample || '—' }}</span></td>
                          <td><span class="dim small">{{ f.nullable ? '可空' : '必填' }}</span></td>
                          <td class="ctr"><span class="dim small">{{ f.key ? '是' : '—' }}</span></td>
                        </tr>
                      </tbody>
                    </table>
                    <div v-if="!fieldRows.length" class="cfg-empty">还没有列；点右上「编辑结构」加列或引用数据源。</div>
                  </div>
                </div>
              </section>

              <!-- 主键与索引：唯一形状 dfc-vtable-index-v1；卡片/弹框/校验都在 PkIndexPanel 内，
                   保存时由 applyPkIndexEdit 派生字段 key/index 并落 spec.pk_index -->
              <PkIndexPanel
                :spec="currentSpec"
                :columns="fieldRows"
                :can-write="canWrite"
                @save="applyPkIndexEdit"
              />
            </template>

            <!-- 资源表：只引用资源版本（四键闭集）；数据源只作引导 -->
            <template v-if="selType === 'resource'">
              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">资源引用</span>
                  <span class="cfg-card-desc">四键闭集 · 不可变版本</span>
                </div>
                <div class="cfg-card-body">
                  <div class="panel-hint">资源节点只引用不可变资源版本；出边各接一条到虚拟表或算子，索引在虚拟表上定义。</div>
                  <div class="form-grid">
                    <span class="field-label">来源</span>
                    <el-radio-group v-model="resourceSourceKind" size="small" :disabled="!canWrite" @change="applyResourceSourceKind">
                      <el-radio-button label="dict">数据字典</el-radio-button>
                      <el-radio-button label="datasource">数据源</el-radio-button>
                    </el-radio-group>
                  </div>

                  <template v-if="resourceSourceKind === 'dict'">
                    <div class="form-grid">
                      <span class="field-label">资源表</span>
                      <el-select
                        :model-value="String(selected.spec?.resource_id || '')"
                        size="small"
                        filterable
                        :loading="resourceLoading"
                        placeholder="从数据字典里选一张资源表"
                        clearable
                        :disabled="!canWrite"
                        @change="applyResourcePick"
                      >
                        <el-option v-for="r in resourceOptions" :key="r.id" :label="r.label" :value="r.id" />
                      </el-select>
                      <span class="field-label">版本</span>
                      <el-select
                        :model-value="String(selected.spec?.resource_version_id || '')"
                        size="small"
                        :loading="resourceVersionsLoading"
                        :disabled="!canWrite || !selected.spec?.resource_id"
                        placeholder="选一个不可变版本"
                        clearable
                        @change="applyResourceVersion"
                      >
                        <el-option v-for="v in resourceVersions" :key="v.id" :label="v.label" :value="v.id" />
                      </el-select>
                      <span class="field-label">本层别名</span>
                      <el-input
                        :model-value="String(selected.spec?.alias || '')"
                        size="small"
                        placeholder="同层唯一的别名"
                        :disabled="!canWrite"
                        @change="applyResourceIdentity('alias', $event)"
                      />
                    </div>
                    <div v-if="resourceError" class="panel-error">{{ resourceError }}</div>
                    <div v-else-if="resourceNotice" class="panel-hint">{{ resourceNotice }}</div>
                    <div v-if="resourceVersionsError" class="panel-error">{{ resourceVersionsError }}</div>
                    <div v-else-if="!selected.spec?.resource_version_id" class="panel-hint">必须选定一个具体版本，服务端不接受用最新版本代替。</div>
                    <div class="cfg-btn-row">
                      <el-button size="small" :disabled="!selected.spec?.resource_version_id" @click="openResourcePreview">查看数据</el-button>
                      <span class="dim small">只读预览该版本前 8 行。</span>
                    </div>
                  </template>

                  <template v-else>
                    <div class="form-grid">
                      <span class="field-label">数据源</span>
                      <el-select :model-value="dsId" size="small" :loading="dsLoading" placeholder="选择数据源" clearable :disabled="!canWrite" @change="pickDatasource">
                        <el-option v-for="d in dsOptions" :key="d.id" :label="d.label" :value="d.id" />
                      </el-select>
                      <span class="field-label">表</span>
                      <el-select :model-value="dsTable" size="small" :loading="dsTablesLoading" placeholder="选择表" clearable :disabled="!canWrite || !dsId" @change="pickResourceTable">
                        <el-option v-for="t in dsTables" :key="t.name" :label="t.label" :value="t.name" />
                      </el-select>
                    </div>
                    <div v-if="dsError" class="panel-error">{{ dsError }}</div>
                    <div v-if="dsTablesError" class="panel-error">{{ dsTablesError }}</div>
                    <div v-else-if="dsTablesNotice" class="panel-hint">{{ dsTablesNotice }}</div>
                    <div class="cfg-btn-row">
                      <el-button size="small" :disabled="!dsId || !dsTable" @click="openResourcePreview">查看数据</el-button>
                      <span class="dim small">取该表前 8 行，仅校验可读。</span>
                    </div>
                    <div class="panel-hint note-warn">
                      数据源只作引导，不写入 spec：资源节点必须是数据字典里已物化的资源版本（resource_id / resource_version_id / sha256 / alias 四键）。要引用请先在「资源表」页把这张表物化为资源。
                    </div>
                  </template>
                </div>
              </section>
            </template>

            <!-- 输出：只引用数据源；字段是末端虚拟表结构的可选子集，不能新增 -->
            <template v-if="selType === 'output'">
              <section class="cfg-card">
                <div class="cfg-card-head">
                  <span class="cfg-card-title">结构定义</span>
                  <span class="cfg-card-desc">{{ outputPool.length }} 个候选字段</span>
                </div>
                <div class="cfg-card-body">
                  <div class="panel-hint">字段只能是既有结构的子集，不能新增字段：可引用数据源表结构做快照，也可直接输出相连的末端虚拟表结构。</div>
                  <div class="field-line">
                    <span class="field-label">结构来源</span>
                    <el-radio-group :model-value="outputMode" size="small" :disabled="!canWrite" @change="applyOutputMode">
                      <el-radio-button label="datasource">数据源表</el-radio-button>
                      <el-radio-button label="upstream">末端虚拟表</el-radio-button>
                    </el-radio-group>
                  </div>
                  <div class="panel-hint">
                    {{ outputMode === 'upstream' ? `取与输出节点相连的末端虚拟表字段，可勾选子集（当前 ${outputPool.length} 个字段）` : '读数据源表结构做字段快照；勾选子集后保存进 output.spec.fields' }}
                  </div>
                  <div v-if="outputMode === 'datasource'" class="form-grid">
                    <span class="field-label">数据源</span>
                    <el-select :model-value="dsId" size="small" :loading="dsLoading" placeholder="选择数据源" clearable :disabled="!canWrite" @change="pickOutputDatasource">
                      <el-option v-for="d in dsOptions" :key="d.id" :label="d.label" :value="d.id" />
                    </el-select>
                    <span class="field-label">表</span>
                    <el-select :model-value="dsTable" size="small" :loading="dsTablesLoading" placeholder="选择表" clearable :disabled="!canWrite || !dsId" @change="pickOutputTable">
                      <el-option v-for="t in dsTables" :key="t.name" :label="t.label" :value="t.name" />
                    </el-select>
                  </div>
                  <div v-if="dsError" class="panel-error">{{ dsError }}</div>
                  <div v-if="dsTablesError" class="panel-error">{{ dsTablesError }}</div>
                  <div v-else-if="dsTablesNotice" class="panel-hint">{{ dsTablesNotice }}</div>
                  <div v-if="outputMode === 'upstream' && !outputPool.length" class="cfg-empty">图上还没有定义字段的虚拟表；也可以切到「数据源表」引用表结构。</div>
                  <div v-if="dsColumnsError" class="panel-error">{{ dsColumnsError }}</div>
                  <div v-if="dsColumnsLoading" class="panel-hint">正在读取表结构…</div>
                  <div v-else-if="outputPool.length" class="ds-cols">
                    <div class="small mb8">可选字段 · 共 <b class="mono">{{ outputPool.length }}</b> 列；勾选要输出的字段（<b class="mono">{{ outputPickedCount }}</b> 个已选）。</div>
                    <div v-for="c in outputPool" :key="c.name" class="ds-col">
                      <el-checkbox :model-value="outputPicked[c.name] !== false" size="small" :disabled="!canWrite" @change="toggleOutputField(c.name, $event)">
                        <span class="mono">{{ c.name }}</span>
                      </el-checkbox>
                      <span class="dim small">{{ c.type }}</span>
                      <el-tag v-if="c.key === 'pk'" size="small" effect="plain">主键</el-tag>
                      <span v-if="!c.nullable" class="dim small">非空</span>
                    </div>
                  </div>
                  <div v-else class="cfg-empty">选数据源与表后自动读取字段列表。</div>
                  <div v-if="outputMode === 'datasource' && !dsTable" class="panel-hint">还没有选表；保存前要选一张。</div>
                </div>
              </section>
            </template>

            <section v-if="selType === 'start' || selType === 'end'" class="cfg-card">
              <div class="cfg-card-head">
                <!-- 卡片标题与输入/算子节点统一叫「参数配置」（用户 18:10）；画布节点名/类型名不动 -->
                <span class="cfg-card-title">{{ selType === 'start' ? '参数配置' : '结束节点' }}</span>
                <span class="cfg-card-desc">无额外配置</span>
              </div>
              <div class="cfg-card-body">
                <div class="cfg-empty">
                  {{ selType === 'start' ? '整图入口，只有输出端口；可删除，但发布前必须存在一个开始节点。' : '整图终点，只有输入端口；可删除，但发布前必须存在一个结束节点。' }}
                </div>
              </div>
            </section>

          </div>

          <div v-else class="panel-body panel-empty">
            <div class="empty-box">
              <div class="empty-icon">◌</div>
              <div class="empty-title">尚未选中节点</div>
              <div class="empty-desc">点画布上的节点查看配置；按住空白可平移画布。</div>
            </div>
            <div class="cfg-empty-tips">
              <div class="cfg-empty-tip"><b class="mono">input</b><span>声明入口结构与测试样例</span></div>
              <div class="cfg-empty-tip"><b class="mono">operator</b><span>选算子、绑入参、看出参</span></div>
              <div class="cfg-empty-tip"><b class="mono">vtable</b><span>定义字段、主键与索引</span></div>
              <div class="cfg-empty-tip"><b class="mono">resource</b><span>引用不可变资源版本</span></div>
            </div>
          </div>

        </aside>
      </div>

      <div class="wb-foot">
        <span :class="{ 'text-warn': dirty }">{{ dirty ? '有未保存修改' : '与草稿一致' }}</span>
        <span class="sep dim">节点 <b class="mono">{{ nodes.length }}</b></span>
        <span class="sep dim">连线 <b class="mono">{{ edges.length }}</b></span>
        <span class="sep dim">草稿版本 <b class="mono">{{ draftRevision ?? '—' }}</b></span>
        <span class="spacer" />
        <span v-if="selected" class="dim small">已选中：{{ selected.title || selected.id }}（{{ nodeTypeLabel(selected.type) }}）</span>
      </div>
    </div>


    <!-- 虚拟表字段详情：七属性 + 清洗规则链 + 表达式 -->
    <el-dialog v-model="fieldDetail.visible" :title="`字段详细 · ${fieldDetail.draft.name || '新字段'}`" width="520px" :close-on-click-modal="false">
      <div class="dlg-grid">
        <span class="field-label">标识</span>
        <el-input v-model="fieldDetail.draft.name" size="small" class="mono" placeholder="物理标识" />
        <span class="field-label">类型</span>
        <el-select v-model="fieldDetail.draft.type" size="small">
          <el-option v-for="t in fieldTypeOptions(fieldDetail.draft.type)" :key="t.value" :label="t.label" :value="t.value" />
        </el-select>
        <span class="field-label">含义</span>
        <el-input v-model="fieldDetail.draft.business_name" size="small" placeholder="业务含义" />
        <span class="field-label">样例</span>
        <el-input v-model="fieldDetail.draft.sample" size="small" maxlength="200" placeholder="示例值（仅说明，不参与校验）" />
        <span class="field-label">可空</span>
        <el-checkbox v-model="fieldDetail.draft.nullable" size="small">允许为空</el-checkbox>
        <span class="field-label">默认值</span>
        <div class="flex items-center gap8">
          <el-checkbox v-model="fieldDetail.hasDefault" size="small">设默认值</el-checkbox>
          <el-input v-if="fieldDetail.hasDefault" v-model="fieldDetail.defaultText" size="small" class="mono" placeholder="默认值" />
        </div>
        <span class="field-label">表达式</span>
        <el-input v-model="fieldDetail.draft.expr" size="small" class="mono" placeholder="如 items[0].name，留空取同名字段" />
      </div>

      <div class="panel-sec-title mt12">清洗规则链</div>
      <div class="panel-hint">按顺序执行；每步只配一种规则。trim / 去空 / 正则替换 / 类型转换。</div>
      <div v-for="(st, i) in fieldDetail.steps" :key="i" class="clean-row">
        <span class="dim small mono">{{ i + 1 }}</span>
        <el-select v-model="st.kind" size="small" class="clean-kind" @change="onCleanKind(st)">
          <el-option v-for="c in CLEAN_STEPS" :key="c.value" :label="c.label" :value="c.value" />
        </el-select>
        <template v-if="st.kind === 'regex_replace'">
          <el-input v-model="st.pattern" size="small" class="mono grow" placeholder="/\s+/g" />
          <el-input v-model="st.replacement" size="small" class="mono grow" placeholder="替换为，留空即删除" />
        </template>
        <el-select v-else-if="st.kind === 'cast'" v-model="st.to" size="small" class="grow">
          <el-option v-for="t in fieldTypeOptions(st.to)" :key="t.value" :label="t.label" :value="t.value" />
        </el-select>
        <span v-else class="dim small grow">无需参数</span>
        <el-button link size="small" @click="fieldDetail.steps.splice(i, 1)">移除</el-button>
      </div>
      <div v-if="!fieldDetail.steps.length" class="panel-hint">没有清洗步骤。</div>
      <el-button size="small" class="mt8" @click="fieldDetail.steps.push({ kind: 'trim' })">+ 一步</el-button>

      <template #footer>
        <el-button size="small" @click="fieldDetail.visible = false">取消</el-button>
        <el-button size="small" type="primary" @click="saveFieldDetail">完成</el-button>
      </template>
    </el-dialog>

    <!-- 虚拟表：引用数据源表结构 -->
    <el-dialog v-model="structDialogOpen" title="编辑结构" width="min(1000px, 94vw)" :close-on-click-modal="false" append-to-body>
      <div class="panel-hint">字段名/类型/含义/默认值/样例都在这里改；改完点「完成」，面板回到查看态。</div>
      <div class="cols-wrap">
        <table class="cols-table struct-table">
          <thead>
            <tr>
              <th class="c-name">字段名</th>
              <th class="c-type">类型</th>
              <th class="c-biz">含义</th>
              <th class="c-default">默认值</th>
              <th class="c-sample">样例</th>
              <th class="c-null">可空</th>
              <th class="c-pk">主键</th>
              <th class="c-del" />
            </tr>
          </thead>
          <tbody>
            <tr v-for="(f, i) in fieldRows" :key="i" class="cols-main">
              <td><span class="mono ell" :title="f.name">{{ f.name || '未命名' }}</span></td>
              <td><span class="dim small ell">{{ fieldTypeLabel(f.type) }}</span></td>
              <td><span class="col-meaning" :title="f.business_name">{{ f.business_name || '—' }}</span></td>
              <td><span class="dim small mono ell" :title="f.default">{{ f.default === '' ? '—' : f.default }}</span></td>
              <td><span class="dim small ell" :title="f.sample">{{ f.sample || '—' }}</span></td>
              <td><span class="dim small">{{ f.nullable ? '可空' : '必填' }}</span></td>
              <td class="ctr"><span class="dim small">{{ f.key ? '是' : '—' }}</span></td>
              <td class="ctr nowrap">
                <el-button link size="small" @click="openFieldDetail(i)">详细</el-button>
                <el-button link size="small" @click="removeField(i)">移除</el-button>
              </td>
            </tr>
          </tbody>
        </table>
        <div v-if="!fieldRows.length" class="cfg-empty">还没有列；可以引用数据源或直接加一列。</div>
      </div>
      <div class="cfg-btn-row">
        <el-button size="small" :loading="dsColumnsLoading" @click="openVtableRef">引用数据源</el-button>
        <el-button size="small" @click="addField">+ 列</el-button>
      </div>
      <template #footer>
        <el-button size="small" type="primary" @click="structDialogOpen = false">完成</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="vtableRef.visible" title="引用数据源表结构" width="560px" :close-on-click-modal="false">
      <div class="panel-hint">选表后把列与类型写进虚拟表；已存在同名字段会跳过，引用后仍可在「详细」里自定义。</div>
      <div class="form-grid">
        <span class="field-label">数据源</span>
        <el-select :model-value="dsId" size="small" :loading="dsLoading" placeholder="选择数据源" filterable @change="pickDatasource">
          <el-option v-for="d in dsOptions" :key="d.id" :label="d.label" :value="d.id" />
        </el-select>
        <span class="field-label">表</span>
        <el-select :model-value="dsTable" size="small" :loading="dsTablesLoading" placeholder="选择表" filterable :disabled="!dsId" @change="pickDatasourceTable">
          <el-option v-for="t in dsTables" :key="t.name" :label="t.label" :value="t.name" />
        </el-select>
      </div>
      <div v-if="dsTablesError" class="panel-error">{{ dsTablesError }}</div>
      <div v-else-if="dsTablesNotice" class="panel-hint">{{ dsTablesNotice }}</div>
      <div v-if="dsColumnsError" class="panel-error">{{ dsColumnsError }}</div>
      <div v-if="dsColumns.length" class="ds-cols mt8">
        <div class="small mb8">共 <b class="mono">{{ dsColumns.length }}</b> 列</div>
        <div v-for="c in dsColumns" :key="c.name" class="ds-col">
          <span class="mono">{{ c.name }}</span>
          <span class="dim small">{{ c.type }}</span>
          <el-tag v-if="c.key === 'pk'" size="small" effect="plain">主键</el-tag>
        </div>
      </div>
      <template #footer>
        <el-button size="small" @click="vtableRef.visible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="dsColumnsLoading" :disabled="!dsColumns.length" @click="applyDsColumnsAndClose">引用这些列</el-button>
      </template>
    </el-dialog>

    <!-- 资源表：查看数据（只读前 8 行） -->
    <el-dialog v-model="resourcePreview.visible" :title="`查看数据 · ${resourcePreview.title || '资源版本'}`" width="640px">
      <div v-if="resourcePreview.error" class="panel-error">{{ resourcePreview.error }}</div>
      <div v-else-if="resourcePreview.loading" class="panel-hint">正在读取…</div>
      <el-table v-else-if="resourcePreview.rows.length" class="dfc-list-table" :data="resourcePreview.rows" size="small" border max-height="320">
        <el-table-column v-for="c in resourcePreview.columns" :key="c" :label="c" min-width="90">
          <template #default="{ row }">{{ cellText(row[c]) }}</template>
        </el-table-column>
      </el-table>
      <div v-else class="panel-hint">没有可展示的数据；确认数据源与表已选、资源版本可读。</div>
      <template #footer>
        <el-button size="small" @click="resourcePreview.visible = false">关闭</el-button>
      </template>
    </el-dialog>

    <!-- 发布 -->
    <el-dialog v-model="publishOpen" title="发布新版本" width="440px">
      <div class="dim small mb12">
        冻结当前草稿发布，构建进度到版本历史看。
      </div>
      <el-input v-model="publishNote" size="small" placeholder="发布备注（可选）" />
      <ErrorAlert v-if="publishError" :error="publishError" class="mt12">
        <template #hint>
          <span v-if="publishError.err === 'model.not_publishable'" class="hint-warn">
            画布校验未过，或上一版还在灰度。
          </span>
        </template>
      </ErrorAlert>
      <template #footer>
        <el-button size="small" @click="publishOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="publishing" @click="doPublish">发布</el-button>
      </template>
    </el-dialog>

    <!-- 上线：发布门禁三步（受理灰度 → 另一人确认 → 切线上指针）。构建完成 ≠ 上线 -->
    <el-dialog v-model="releaseOpen" title="上线：走发布门禁" width="520px">
      <div class="dim small mb12">
        版本 <b class="mono">{{ releaseRow?.version || '—' }}</b>
        <span class="sep">·</span> 当前阶段 <b>{{ releaseOp ? phaseText(releaseOp.phase) : '—' }}</b>
      </div>

      <div v-if="releaseLoading" class="dim small">正在读取这次发布的进度…</div>
      <ErrorAlert v-else-if="releaseError && !releaseOp" :error="releaseError" class="mb12">
        <template #hint>
          <span class="hint-warn">{{ releaseErrorHint }}</span>
        </template>
      </ErrorAlert>

      <template v-if="releaseOp">
        <div class="gate-list">
          <div v-for="c in releaseOp.checks || []" :key="c.name" class="gate-item">
            <span class="small">{{ c.name }}</span>
            <el-tag size="small" effect="plain" :type="c.ok ? 'success' : 'info'">
              {{ c.ok ? '已通过' : '未通过' }}
            </el-tag>
          </div>
        </div>

        <div v-if="needGrayscale" class="gate-step">
          <div class="dim small mb8">
            按区块逐步放量，填本次区块数。
          </div>
          <div class="flex items-center gap8">
            <span class="small">放量区块数</span>
            <el-input-number v-model="grayscaleLimit" size="small" :min="1" :max="16" controls-position="right" />
            <el-button size="small" type="primary" :loading="releaseBusy" @click="doGrayscale">受理灰度</el-button>
          </div>
        </div>

        <div v-else-if="needApprove" class="gate-step">
          <div class="dim small mb8">
            需另一个有发布权限的账号确认。
          </div>
          <el-input v-model="approveNote" size="small" placeholder="确认说明（可选）" />
          <div class="mt8">
            <el-button size="small" type="primary" :loading="releaseBusy" @click="doApprove('approve')">同意上线</el-button>
            <el-button size="small" :loading="releaseBusy" @click="doApprove('reject')">驳回本次发布</el-button>
          </div>
        </div>

        <div v-else-if="needPromote" class="gate-step">
          <div class="dim small mb8">
            确认后切线上到该版本（当前：{{ model.current_version || '还没有上线版本' }}）。
          </div>
          <el-button size="small" type="primary" :loading="releaseBusy" @click="doPromote">确认上线</el-button>
        </div>

        <div v-else class="gate-step dim small">{{ phaseHint }}</div>
      </template>

      <ErrorAlert v-if="releaseError && releaseOp" :error="releaseError" class="mt12">
        <template #hint>
          <span class="hint-warn">{{ releaseErrorHint }}</span>
        </template>
      </ErrorAlert>

      <template #footer>
        <el-button size="small" :loading="releaseLoading" @click="loadRelease">重新读取进度</el-button>
        <el-button size="small" @click="releaseOpen = false">关闭</el-button>
      </template>
    </el-dialog>

    <!-- 回滚：把历史版本的冻结快照恢复成一份新草稿，不动线上指针 -->
    <el-dialog v-model="rollbackOpen" title="回滚到该版本" width="480px">
      <div class="dim small mb12">
        目标版本 <b class="mono">{{ rollbackRow?.version || '—' }}</b>
        <span v-if="rollbackRow?.snapshot_id" class="sep">·</span>
        <span v-if="rollbackRow?.snapshot_id" class="mono small">快照 {{ shortId(rollbackRow.snapshot_id) }}</span>
      </div>
      <div class="dim small mb12">
        恢复成新草稿，线上不受影响；生效需重新发布上线。
      </div>
      <el-input
        v-model="rollbackReason"
        size="small"
        type="textarea"
        :rows="2"
        maxlength="200"
        show-word-limit
        placeholder="回滚原因（必填）"
      />
      <ErrorAlert v-if="rollbackError" :error="rollbackError" class="mt12">
        <template #hint>
          <span class="hint-warn">{{ rollbackErrorHint }}</span>
        </template>
      </ErrorAlert>
      <template #footer>
        <el-button size="small" @click="rollbackOpen = false">取消</el-button>
        <el-button size="small" type="primary" :loading="rollbackBusy" @click="doRollback">确认回滚</el-button>
      </template>
    </el-dialog>

    <!-- 快照历史：构建成功冻结的构建快照 + 真正上线过的发布快照 -->
    <el-drawer v-model="historyOpen" title="快照历史" size="680px">
      <div class="flex items-center gap8 mb12">
        <span class="dim small">共 {{ historyTotal }} 份快照</span>
        <span class="spacer" />
        <el-button size="small" :disabled="historyPage <= 1 || historyLoading" @click="loadHistory(historyPage - 1)">上一页</el-button>
        <span class="small">第 {{ historyPage }} / {{ historyPages }} 页</span>
        <el-button
          size="small"
          :disabled="historyPage >= historyPages || historyLoading"
          @click="loadHistory(historyPage + 1)"
        >下一页</el-button>
      </div>

      <ErrorAlert v-if="historyError" :error="historyError" class="mb12">
        <template #hint>
          <span class="hint-warn">没读到快照历史，请重试。</span>
        </template>
      </ErrorAlert>

      <el-table class="dfc-list-table"
        ref="historyTable"
        v-loading="historyLoading"
        :data="historyRows"
        size="small"
        @selection-change="onHistorySelect"
      >
        <el-table-column type="selection" width="40" />
        <el-table-column label="版本" width="80">
          <template #default="{ row }"><span class="mono small">{{ row.version || '—' }}</span></template>
        </el-table-column>
        <el-table-column label="类型" width="96">
          <template #default="{ row }">
            <el-tag size="small" effect="plain">{{ snapshotKindText(row.kind) }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="草稿版本" width="104">
          <template #default="{ row }">
            <span class="mono small">{{ row.revision === null || row.revision === undefined ? '—' : `第 ${row.revision} 版` }}</span>
          </template>
        </el-table-column>
        <el-table-column label="冻结时间" min-width="150">
          <template #default="{ row }"><span class="mono small">{{ fullTime(row.created_at) }}</span></template>
        </el-table-column>
        <el-table-column label="操作人" width="96">
          <template #default="{ row }">{{ row.actor || '—' }}</template>
        </el-table-column>
        <el-table-column label="操作" align="left" width="126" fixed="right" class-name="col-ops">
          <template #default="{ row }">
            <div class="row-actions">
              <el-button type="primary" link size="small" @click="showSnapshot(row)">详情</el-button>
              <el-button type="primary" link size="small" @click="openDiff(row)">设为对比</el-button>
            </div>
          </template>
        </el-table-column>
        <template #empty>
          <div class="empty-box">
            <div class="empty-icon">▦</div>
            <div class="empty-title">还没有快照</div>
            <div class="empty-desc">
              发布并构建成功后会有第一份。
            </div>
          </div>
        </template>
      </el-table>

      <div class="hist-tools">
        <span class="dim small">勾选两份快照可以比较结构差异</span>
        <span class="spacer" />
        <el-button size="small" :disabled="historyPicked.length !== 2" @click="comparePicked">
          比较选中的两份（{{ historyPicked.length }}/2）
        </el-button>
      </div>

      <div v-if="diffResult" class="mt16">
        <div class="card-sub">
          结构差异
          <span class="mono small">{{ shortId(diffResult.from) }}</span>
          <span class="sep">→</span>
          <span class="mono small">{{ shortId(diffResult.to) }}</span>
          <span v-if="diffResult.truncated" class="hint-warn">
            差异较多，只显示前 {{ (diffResult.changes || []).length }} 条。
          </span>
        </div>
        <el-table class="dfc-list-table" :data="diffResult.changes || []" size="small" max-height="280">
          <el-table-column label="变化" width="82">
            <template #default="{ row }"><span class="small">{{ changeText(row.change) }}</span></template>
          </el-table-column>
          <el-table-column label="位置" min-width="150">
            <template #default="{ row }"><span class="mono small">{{ row.path }}</span></template>
          </el-table-column>
          <el-table-column label="之前" min-width="130">
            <template #default="{ row }"><span class="mono small">{{ cellText(row.before) }}</span></template>
          </el-table-column>
          <el-table-column label="之后" min-width="130">
            <template #default="{ row }"><span class="mono small">{{ cellText(row.after) }}</span></template>
          </el-table-column>
          <template #empty>
            <div class="empty-box empty-mini">
              <div class="empty-title">这两份快照的结构一样</div>
              <div class="empty-desc">结构没变，可能只是备注或时间不同。</div>
            </div>
          </template>
        </el-table>
      </div>

      <div v-if="snapshotDetail" class="mt16">
        <div class="card-sub">
          快照内容
          <span class="mono small">{{ shortId(snapshotDetail.snapshot_id) }}</span>
          <el-button link size="small" @click="snapshotDetail = null">收起</el-button>
        </div>
        <pre class="json-box">{{ pretty(snapshotDetail.snapshot) }}</pre>
      </div>
    </el-drawer>

<!-- 版本历史：从页面上搬进抽屉，版本多了也能翻 -->
    <el-drawer v-model="versionsDrawerOpen" title="版本历史" size="680px">
      <div class="flex items-center gap8 mb12">
        <span class="dim small">共 {{ versions.length }} 个版本</span>
        <span class="dim small">构建完成不等于上线，点「上线」走门禁。</span>
        <span class="spacer" />
        <el-button size="small" :loading="versionsLoading" @click="loadVersions">刷新</el-button>
        <el-button size="small" @click="openHistory()">快照历史</el-button>
      </div>
      <ErrorAlert v-if="versionsError" :error="versionsError" class="mb12" />
      <div class="table-scroll">
        <el-table class="dfc-list-table" v-loading="versionsLoading" :data="pagedVersions" size="small">
          <el-table-column label="版本" width="78">
            <template #default="{ row }"><span class="mono">{{ row.version }}</span></template>
          </el-table-column>
          <el-table-column label="状态" width="96">
            <template #default="{ row }">
              <span class="pill" :class="pillTone(row.status)">{{ statusText(row.status) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="说明" min-width="130" show-overflow-tooltip>
            <template #default="{ row }">{{ row.note || '—' }}</template>
          </el-table-column>
          <el-table-column label="创建人" width="90">
            <template #default="{ row }">{{ row.owner || '—' }}</template>
          </el-table-column>
          <el-table-column label="创建时间" width="150">
            <template #default="{ row }"><span class="mono small">{{ row.ts || '—' }}</span></template>
          </el-table-column>
          <el-table-column label="操作" align="left" width="128" class-name="col-ops">
            <template #default="{ row }">
              <div class="row-actions">
                <el-button type="primary" link size="small" :disabled="!canPublish" @click="openRelease(row)">上线</el-button>
                <el-button type="primary" link size="small" :disabled="!row.snapshot_id" :title="row.snapshot_id ? '' : '该版本没有冻结快照'" @click="openHistory(row)">查看快照</el-button>
              </div>
            </template>
          </el-table-column>
          <template #empty>
            <div class="empty-box empty-mini">
              <div class="empty-title">暂无版本记录</div>
              <div class="empty-desc">发布后出现在这里，可点「刷新」。</div>
            </div>
          </template>
        </el-table>
      </div>
      <div class="flex items-center gap8 mt12">
        <span class="dim small">构建成功后才可上线。</span>
        <span class="spacer" />
        <el-button size="small" :disabled="versionsPage <= 1" @click="versionsPage -= 1">上一页</el-button>
        <span class="small">第 {{ versionsPage }} / {{ versionsPages }} 页</span>
        <el-button size="small" :disabled="versionsPage >= versionsPages" @click="versionsPage += 1">下一页</el-button>
      </div>
    </el-drawer>
    <el-dialog v-model="callEditor.visible" :title="`${callEditor.name} · DCG 表达式参数`" width="min(840px, 94vw)" :close-on-click-modal="false">
      <el-alert v-if="callEditor.error" :title="callEditor.error" type="error" :closable="false" />
      <div v-if="callEditor.loading" class="panel-hint">读取冻结参数声明…</div>
      <template v-if="callEditor.spec">
        <div class="small mb8">{{ callEditor.spec.effective_engine }} · {{ callEditor.version }} · {{ callEditor.spec.min_args }}..{{ callEditor.spec.max_args ?? '*' }} 个参数 · 目标字段：{{ callEditor.targetName }}</div>
        <div v-for="(p, index) in callEditor.spec.parameters" :key="p.name" class="call-parameter">
          <div class="call-parameter-head"><strong>{{ index + 1 }}. {{ p.name }}</strong><code>{{ p.domain }}</code><span>{{ p.required ? '必填' : '可省略' }}{{ p.variadic ? ' · 可变参数' : '' }}</span><span>{{ p.control }} · {{ p.source_kind }}</span></div>
          <div class="dim small">默认：{{ controlDefault(p) }}<span v-if="p.constraints"> · {{ p.constraints }}</span></div>
          <div v-for="(arg, occurrence) in (p.variadic ? callEditor.values[index] : [callEditor.values[index]])" :key="occurrence" class="call-argument">
            <el-checkbox v-model="arg.provided">传入</el-checkbox>
            <el-select v-model="arg.mode" class="call-mode" :disabled="!arg.provided"><el-option v-for="mode in argumentModes(p)" :key="mode" :value="mode" :label="callModeLabel(mode)" /></el-select>
            <el-select v-if="arg.mode === 'option'" v-model="arg.optionIndex" class="call-value" :disabled="!arg.provided" placeholder="显式选择一个 typed value" :default-first-option="false"><el-option v-for="(option, optionIndex) in p.options || []" :key="optionIndex" :value="optionIndex" :label="`${option.label} → ${callOptionText(option.value)}`" /></el-select>
            <el-input v-else v-model="arg.text" class="call-value" :disabled="!arg.provided" :type="arg.mode === 'source' ? 'textarea' : 'text'" :rows="2" :placeholder="callArgumentHint(p, arg.mode)" />
            <el-button v-if="p.variadic" link type="danger" @click="callEditor.values[index].splice(occurrence, 1)">移除</el-button>
          </div>
          <el-button v-if="p.variadic" size="small" @click="callEditor.values[index].push(initialArgument(p))">添加参数</el-button>
        </div>
        <pre v-if="callPreview.source" class="call-preview">{{ callPreview.source }}</pre>
        <el-alert v-else :title="callPreview.error" type="warning" :closable="false" class="mt12" />
      </template>
      <template #footer><el-button @click="callEditor.visible = false">取消</el-button><el-button type="primary" :disabled="!canWrite || !callPreview.source" @click="insertBuiltCall">插入表达式</el-button></template>
    </el-dialog>
    <!-- 输入结构树：抽屉里的独立画布（90% 宽 / 70vh），子节点全展开、可平移缩放 -->
    <FieldTreeEditor
      v-model="treeOpen"
      :nodes="fieldRows"
      :readonly="!canWrite"
      @change="onTreeChange"
      @save="onTreeSave"
    />
  </div>
</template>

<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import GraphCanvas from '@/canvas/GraphCanvas.vue'
import FieldTreeCanvas from '@/components/FieldTreeCanvas.vue'
import ModelNodeCard from '@/canvas/ModelNodeCard.vue'
import FieldTreeEditor from '@/components/FieldTreeEditor.vue'
import { buildFromSample, countNodes, fromSpecNodes, nextNodeKey, recomputePaths, serializeTree } from './inputTree.js'
import { nodeTypeColor, nodeTypeLabel as canvasNodeTypeLabel } from '@/canvas/nodeTypes.js'
// 七类节点闭集与连线规则（与后端 dfc/services/model/model.py 的 NODE_TYPES / _structure_problems 对齐）
import { connectProblem, graphProblems, normalizeNodeType, wouldCreateCycle } from '@/canvas/canvasKit.js'
// 表达式函数清单（B5）：唯一来源是后端 dfc/runtime/operators/exprfuncs/ 的注册表
import { EXPR_FUNCTION_GROUPS, EXPR_FUNCTION_NAMES, findExprFunctions } from '@/canvas/exprFunctions.js'
import { api } from '@/api/client'
import {
  approveModelVersion,
  diffModelHistory,
  getModelHistorySnapshot,
  getPublicationOperation,
  grayscaleModelVersion,
  listModelHistory,
  promoteModelVersion,
  rollbackModelVersion,
} from '@/api/models'
import { arrayOf, errInfo } from '@/utils/prod'
import { argumentModes, buildDcgCall, defaultText as controlDefault, initialArgument, typedLiteral, validateCallSpec } from '@/utils/operatorControls.js'
import { useSession } from '@/stores/session'
import { fmtInt, fmtMs, pretty, statusText, statusType, fullTime } from '@/utils/format'

/* 状态胶囊与权限页同一套：element 的 tag 类型 → 全局 .pill 的语气 */
const PILL_BY_TAG = { success: 'ok', warning: 'warn', danger: 'danger', info: 'info', primary: 'info' }
function pillTone(status) {
  return PILL_BY_TAG[statusType(status)] || ''
}
import {
  listDatasourceColumns,
  listDatasourceTables,
  previewDatasourceTable,
} from '@/api/datasources'
// 虚拟表主键与索引：唯一形状 dfc-vtable-index-v1（契约 :1007-1050），纯函数另测
import PkIndexPanel from './vtable/PkIndexPanel.vue'
import { pkIndexSaveProblems, projectSpecFields, projectionSets } from './vtable/pkIndex.js'

const route = useRoute()
const session = useSession()
const id = computed(() => String(route.params.id || ''))
// §9.7 权限坐标：融合模型 / 新建 / 编辑草稿；发布新版本另属独立坐标
const canWrite = computed(() => session.can('model.draft.write', 'maintenance'))
const canPublish = computed(() => session.can('model.publish', 'maintenance'))

const loading = ref(false)
const error = ref(null)
const notice = ref(null)

const model = ref({})
const draftRevision = ref(null)
const nodes = ref([])
const edges = ref([])
const dirty = ref(false)
const selectedId = ref('')
const selectedEdgeId = ref('')
const canvas = ref(null)
const canvasHeight = ref(620)

/* 画布三态：全屏 / 左侧节点树收起 / 右侧配置收起。左右两栏的选择记住在 localStorage 里 */
const CANVAS_LS_LEFT = 'dfc.model.canvas.left'
const CANVAS_LS_RIGHT = 'dfc.model.canvas.right'
const canvasFullscreen = ref(false)

// 没有已保存偏好时用 fallback：左侧节点树默认展开（它是低代码画布的入口），右侧配置默认收起。
// 有记录就按用户的记录走；键沿用原来那两个，不另起一套。
function readLsFlag(key, fallback) {
  const miss = fallback === true
  try {
    const saved = localStorage.getItem(key)
    if (saved === null) return miss
    return saved === '1'
  } catch (e) {
    return miss // 隐私模式 / 禁用存储时按 fallback 处理
  }
}
function writeLsFlag(key, on) {
  try {
    localStorage.setItem(key, on ? '1' : '0')
  } catch (e) {
    /* 存不了就算了，不影响本次交互 */
  }
}

/* 左侧节点树默认展开：历史版本把折叠偏好存成 '1' 却没有展开入口，
   曾导致画布打开后既看不到节点/算子两段树、也找不到恢复按钮。 */
const leftCollapsed = ref(false)
const rightCollapsed = ref(readLsFlag(CANVAS_LS_RIGHT, true))

// 画布尺寸变了（进出全屏 / 折叠栏）之后重新适配一次，避免内容跑出视口。
// 折叠栏的宽度有 160ms 过渡，立刻 fit 读到的还是旧视口宽度，节点会偏出中心；等过渡走完再 fit。
let refitTimer = 0
function refitCanvas() {
  if (refitTimer) clearTimeout(refitTimer)
  refitTimer = setTimeout(() => {
    refitTimer = 0
    nextTick(() => {
      const inst = canvas.value
      if (inst && typeof inst.fit === 'function') inst.fit()
    })
  }, 200)
}

// 左栏节点/算子树的开关：顶部按钮与树自己的收起按钮共用一个状态
function toggleLeft() {
  leftCollapsed.value = !leftCollapsed.value
  writeLsFlag(CANVAS_LS_LEFT, leftCollapsed.value)
  refitCanvas()
}

// 右栏「收起」：只收面板，不清空选中——再点任意节点，onSelect 会把面板放回来。
function collapseRight() {  if (rightCollapsed.value) return
  rightCollapsed.value = true
  writeLsFlag(CANVAS_LS_RIGHT, true)
  refitCanvas()
}

// 全屏用 CSS 铺满视口（position: fixed），不用浏览器 Fullscreen API：不受 iframe/权限限制，Esc 自己处理
function toggleCanvasFullscreen() {
  canvasFullscreen.value = !canvasFullscreen.value
  canvasHeight.value = canvasFullscreen.value
    ? Math.max(240, (window.innerHeight || 800) - 120)
    : 620
  refitCanvas()
}

function onCanvasKeydown(ev) {
  if (ev.key === 'Escape' && canvasFullscreen.value) {
    ev.stopPropagation()
    toggleCanvasFullscreen()
    return
  }
  // 画布移动（含一键美化的整批 move）支持单步 Ctrl+Z；输入框内交给浏览器原生撤销
  if (!canWrite.value || !(ev.ctrlKey || ev.metaKey) || ev.shiftKey) return
  if (String(ev.key).toLowerCase() !== 'z') return
  const el = ev.target
  if (el && (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA' || el.isContentEditable)) return
  if (undoMove()) {
    ev.preventDefault()
    ev.stopPropagation()
  }
}

// 画布上的节点类型：七类闭集，与后端 dfc_model_node.node_type 的 CHECK 一一对应
const NODE_TYPES = [
  { value: 'start', label: '开始' },
  { value: 'input', label: '输入' },
  { value: 'resource', label: '资源' },
  { value: 'vtable', label: '虚拟表' },
  { value: 'operator', label: '算子' },
  { value: 'output', label: '输出' },
  { value: 'end', label: '结束' },
]
function nodeTypeLabel(type) {
  const t = normalizeNodeType(type)
  const hit = NODE_TYPES.find((x) => x.value === t)
  return hit ? hit.label : type || '—'
}

// 参数绑定编辑器的一份可编辑副本：{ name, from_node, output_field }
const bindingRows = ref([])

const saving = ref(false)
const publishing = ref(false)
const publishOpen = ref(false)
const publishNote = ref('')
const publishError = ref(null)

const versions = ref([])
const versionsLoading = ref(false)
const versionsError = ref(null)

// ── 版本历史：抽屉 + 分页（主页面不再把每个版本平铺出来）──────────────────
const versionsDrawerOpen = ref(false)
const versionsPage = ref(1)
const VERSIONS_PAGE_SIZE = 20
const versionsPages = computed(() => Math.max(1, Math.ceil(versions.value.length / VERSIONS_PAGE_SIZE)))
const pagedVersions = computed(() => {
  const start = (versionsPage.value - 1) * VERSIONS_PAGE_SIZE
  return versions.value.slice(start, start + VERSIONS_PAGE_SIZE)
})
watch(versionsPages, (total) => {
  if (versionsPage.value > total) versionsPage.value = total
})

// ── 节点配置面板：几份可编辑副本，真正写回的是节点自己的 spec ──────────────
// 面板只配置节点本身；所有字段都落在节点 spec 的前端可用键上：
// v3（设计 §4.2/契约 :913）：fields / samples / note；vtable 另有 columns/pk_index/cleaning/source，
// 主键写成字段的 key 标记，lookup 索引写 spec.pk_index
const fieldRows = ref([])
// 输入结构树：fieldRows 就是树的根节点列表（children 递归），缩略图与抽屉共用这一个数组
const treeOpen = ref(false)
const fieldCount = computed(() => countNodes(fieldRows.value))

const branchPorts = ref([])

// 输入节点的测试样例：spec.samples = [{ 字段: 值 }]（契约 :913，行数/体积上限见 SAMPLE_MAX_*）
const testDataDraft = ref('')
const firstSample = computed(() => (Array.isArray(testDataRows.value) ? testDataRows.value[0] : null))
const testDataRows = ref([])
const testDataColumns = ref([])
const testDataError = ref('')
// 成功文案单独存：解析结果与错误并排显示在「解析并保存」右侧（用户 18:02 第 4 点）
const testDataNotice = ref('')
const testDataSaving = ref(false)

// 资源表节点的来源：数据字典（dict）/ 数据源（datasource）
const resourceSourceKind = ref('dict')

// 画布节点卡片上的标题就是类型名；面板标题用「类型 · 节点 id」（用户要求）。
const panelTitle = computed(() => {
  const sel = selected.value
  if (!sel) return ''
  return `${nodeTypeLabel(sel.type)} · ${sel.id}`
})

// 资源表节点的索引字段候选：数据字典来源用版本列名，数据源来源用表结构列名
const resourceFieldNames = computed(() => {
  const fromSpec = resourceColumns.value.map((c) => String(c.name || '')).filter(Boolean)
  if (fromSpec.length) return fromSpec
  return dsColumns.value.map((c) => String(c.name || '')).filter(Boolean)
})

// 平台七类标量（与后端 dfc/runtime/operators/types.py 的 PLATFORM_TYPES 一致）。
// 后端只认这七类（外加 decimal(p,s) / string(n) 这类带精度的写法），
// 所以下拉里不再给 json / any；读到别的类型值就原样保留，不擅自改写成某一类。
const FIELD_TYPES = [
  { value: 'int', label: '整数' },
  { value: 'float', label: '浮点' },
  { value: 'decimal', label: '定精度十进制' },
  { value: 'string', label: '文本' },
  { value: 'bool', label: '布尔' },
  { value: 'date', label: '日期' },
  { value: 'datetime', label: '日期时间' },
]

// 字段类型下拉的选项：标准七类；本行的类型值不在七类里时，额外挂一条原值选项，
// 让它能被看见、能保留，也还能改成一个标准类型。
function fieldTypeOptions(type) {
  const current = String(type == null ? '' : type)
  if (!current || FIELD_TYPES.some((t) => t.value === current)) return FIELD_TYPES
  return FIELD_TYPES.concat([{ value: current, label: `${current}（原样保留）`, raw: true }])
}
// 字段级清洗规则：trim/去空/正则替换/类型转换（旧的 upper/lower/to_number/to_date 保留兼容）
const CLEAN_MODES = [
  { value: '', label: '不处理' },
  { value: 'trim', label: '去首尾空格' },
  { value: 'drop_empty', label: '去空（空值置空）' },
  { value: 'regex_replace', label: '正则替换' },
  { value: 'cast', label: '类型转换' },
  { value: 'upper', label: '转大写' },
  { value: 'lower', label: '转小写' },
  { value: 'to_number', label: '转数字' },
  { value: 'to_date', label: '转日期' },
]
const TYPE_HINTS = {
  start: '整图唯一入口。',
  input: '管道入口，声明字段与样例。',
  resource: '旁路：不可变数据版本。',
  vtable: '逻辑表：字段与清洗。',
  operator: '挂一个算子并绑定参数。',
  output: '产出列，接结束节点。',
  end: '整图终点，不能再连。',
}
function typeHint(type) {
  return TYPE_HINTS[normalizeNodeType(type)] || '这个节点没有额外的配置项。'
}

// ── 输入数据节点的测试样本：只留在浏览器内存里，不写草稿、不进日志 ────────
const SAMPLE_MAX_ROWS = 200
const SAMPLE_MAX_BYTES = 256 * 1024

// ── 虚拟 TABLE 引用数据源表结构（可选能力：接口不可用时给可读降级）───────
const dsId = ref('')
const dsOptions = ref([])
const dsLoading = ref(false)
const dsError = ref('')
const dsTable = ref('')
const dsTables = ref([])
const dsTablesLoading = ref(false)
const dsTablesError = ref('')
const dsTablesNotice = ref('')
const dsColumns = ref([])
const dsColumnsLoading = ref(false)
const dsColumnsError = ref('')

// ── 左侧节点选择树（两段式）──────────────────────────────────────────────
// 第一段「节点类型」：七类闭集全列，按设计顺序 开始 → 输入 → 虚拟表 → 算子 → 资源表 → 输出 → 结束。
// 开始/输入/结束是单点节点（SINGLETON_TYPES），重复放置时会被拦下。
// 第二段「算子」：内置算子 → 业务分类 → 具体算子；自建算子 → 业务分类 → 具体算子。
// 内置/自建的区分用算子行上的 `kind`，业务分类名用服务端回填的 `category_name`
// （缺失落「未分类」），分类内的算子按显示名排序，不存在则整组隐藏。
const NODE_TYPE_ITEMS = [
  { key: 'main_start', label: '开始', type: 'start', hint: '整图唯一入口，只有输出端口' },
  { key: 'main_input', label: '输入', type: 'input', hint: '管道入口，声明字段与测试数据' },
  { key: 'main_vtable', label: '虚拟表', type: 'vtable', hint: '定义列、类型、清洗与索引' },
  { key: 'main_operator', label: '算子', type: 'operator', hint: '一步计算，参数按算子声明' },
  { key: 'side_resource', label: '资源表', type: 'resource', hint: '不可变数据版本，旁路接入' },
  { key: 'main_output', label: '输出', type: 'output', hint: '直接落一个数据源表' },
  { key: 'main_end', label: '结束', type: 'end', hint: '整图终点，只有输入端口' },
]

const operatorTree = ref([])
// 左栏算子树是三级：业务空间 → 业务分类 → 算子。operatorTree 保留给右栏算子下拉的分组口径，
// 左栏单独用 operatorSpaceTree（业务空间这一层只有它需要）。
const operatorSpaceTree = ref([])
const paletteGroups = computed(() => [
  { group: '节点类型', items: NODE_TYPE_ITEMS },
  { group: '算子', children: operatorSpaceTree.value },
])

// 画布卡片正文的左右端口提示：左列只列入边来源、右列只列出边去向（与 Handle 的 Left/Right 一致）。
// 颜色取对端节点的类型色，和卡片头部、左侧树、图例共用一套色板。
const canvasPorts = computed(() => {
  const byId = {}
  const findNode = (nid) => nodes.value.find((n) => n.id === nid) || null
  const nameOf = (nid) => {
    const node = findNode(nid)
    return node ? String(node.title || node.id) : String(nid || '')
  }
  const colorOf = (nid) => nodeTypeColor(normalizeNodeType(findNode(nid)?.type) || '')
  const push = (nid, key, item) => {
    if (!nid) return
    if (!byId[nid]) byId[nid] = { ins: [], outs: [] }
    byId[nid][key].push(item)
  }
  for (const edge of edges.value) {
    if (!edge || !edge.from || !edge.to) continue
    push(edge.to, 'ins', { label: nameOf(edge.from), color: colorOf(edge.from) })
    push(edge.from, 'outs', { label: nameOf(edge.to), color: colorOf(edge.to) })
  }
  return byId
})

const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)
// 切换节点时正文回到顶部，避免沿用上一个节点滚到的位置（不然一选中就落在面板中段）
const panelBodyRef = ref(null)
watch(() => selectedId.value, () => nextTick(() => { if (panelBodyRef.value) panelBodyRef.value.scrollTop = 0 }))
// 面板分支一律走归一化后的类型：旧模型的 source/schema/transform/... 也落到新面板上
const selType = computed(() => normalizeNodeType(selected.value?.type) || '')
// 虚拟表「主键与索引」卡直接读当前节点 spec（只读；写入统一走 applyPkIndexEdit）
const currentSpec = computed(() =>
  selected.value && selected.value.spec && typeof selected.value.spec === 'object' ? selected.value.spec : {},
)
// ── 发布前本地预检 ────────────────────────────────────────────────────────
// 形状判据只有一套：直接复用 canvasKit.graphProblems（与后端 model._structure_problems 同源，
// 文案也一致）。这里只补它不报的三条「缺节点」完整性判定——后端在 publish._canvas_problem 里报，
// 用来提前拦掉「空草稿搭 开始 + 算子 + 输出 → 409 model.not_publishable」。
// 前端既不新增更严的规则，也不放宽：服务端的 model.not_publishable 仍是最终权威。
const PUBLISH_REQUIRED_KINDS = [
  ['start', '开始'],
  ['input', '输入'],
  ['end', '结束'],
]
const publishProblems = computed(() => {
  const list = Array.isArray(nodes.value) ? nodes.value : []
  if (!list.length) return ['画布为空，至少要有开始、输入、结束']
  const missing = []
  for (const [kind, label] of PUBLISH_REQUIRED_KINDS) {
    const count = list.filter((n) => normalizeNodeType(n?.type) === kind).length
    // 「多于 1 个」由 graphProblems 报（文案与后端一致），这里只报「一个都没有」
    if (count === 0) missing.push(`缺少${label}节点`)
  }
  // 嵌套结构（对象/列表/元素）运行期还解不了码：发布前拦下，别静默丢字段
  return missing.concat(graphProblems(nodes.value, edges.value))
})
// 只用来「把第一个出问题的节点选中」（画布已有的 selected 机制），判据仍在 publishProblems 里
const publishProblemNodeId = computed(() => {
  const list = Array.isArray(nodes.value) ? nodes.value : []
  const kindOf = (n) => normalizeNodeType(n?.type) || 'other'
  // 嵌套结构优先选中那个输入节点，用户一眼能看到问题出在哪
  const firstOf = new Map()
  for (const n of list) {
    const kind = kindOf(n)
    if (!['start', 'input', 'end'].includes(kind)) continue
    if (firstOf.has(kind)) return String(n?.id ?? '')
    firstOf.set(kind, String(n?.id ?? ''))
  }
  const starts = list.filter((n) => kindOf(n) === 'start')
  const resources = list.filter((n) => kindOf(n) === 'resource')
  if (starts.length === 1 && resources.length) {
    const startId = String(starts[0].id)
    const outCount = edges.value.filter((e) => String(e?.from ?? '') === startId).length
    if (outCount !== 1 + resources.length) return startId
  }
  const vtables = new Set(list.filter((n) => kindOf(n) === 'vtable').map((n) => String(n?.id ?? '')))
  for (const r of resources) {
    const id = String(r?.id ?? '')
    if (edges.value.some((e) => String(e?.from ?? '') === id && !vtables.has(String(e?.to ?? '')))) return id
  }
  return ''
})

// 上游节点：沿连线反向找，供参数绑定的「来源节点」下拉使用
const upstreamNodes = computed(() => {
  const node = selected.value
  if (!node) return []
  const incoming = {}
  for (const e of edges.value) {
    if (!e || !e.to || !e.from) continue
    if (!incoming[e.to]) incoming[e.to] = []
    incoming[e.to].push(e.from)
  }
  const seen = new Set([node.id])
  const queue = [...(incoming[node.id] || [])]
  const out = []
  while (queue.length) {
    const current = queue.shift()
    if (seen.has(current)) continue
    seen.add(current)
    const hit = nodes.value.find((n) => n.id === current)
    if (hit) out.push(hit)
    queue.push(...(incoming[current] || []))
  }
  return out
})


// 下游节点：沿连线正向找，面板里可直接点选跳过去
const downstreamNodes = computed(() => {
  const node = selected.value
  if (!node) return []
  const outgoing = {}
  for (const e of edges.value) {
    if (!e || !e.to || !e.from) continue
    if (!outgoing[e.from]) outgoing[e.from] = []
    outgoing[e.from].push(e.to)
  }
  const seen = new Set([node.id])
  const queue = [...(outgoing[node.id] || [])]
  const out = []
  while (queue.length) {
    const current = queue.shift()
    if (seen.has(current)) continue
    seen.add(current)
    const hit = nodes.value.find((n) => n.id === current)
    if (hit) out.push(hit)
    queue.push(...(outgoing[current] || []))
  }
  return out
})

function fpText(v) {
  if (!v) return '—'
  return String(v)
}
function cellText(v) {
  if (v === null || v === undefined) return 'NULL'
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

// 路由 id 变化会让同一组件换模型：用代际号丢弃上一个 id 的迟到响应，免得串写（F07）
let loadGen = 0

async function loadAll() {
  const gen = ++loadGen
  loading.value = true
  error.value = null
  notice.value = null
  try {
    const data = await api.get(`/models/${encodeURIComponent(id.value)}`)
    if (gen !== loadGen) return
    model.value = data && typeof data === 'object' ? data : {}
    draftRevision.value = typeof data?.draft_revision === 'number' ? data.draft_revision : null
    // 老模型可能还是 source/structure/schema/transform/router/sink：读进来就归一化成七类，
    // 这样渲染和保存请求（saveDraft 直接透传 nodes）都不会再出现旧类型名
    nodes.value = Array.isArray(data?.nodes)
      ? data.nodes.map((n) => {
          const type = normalizeNodeType(n?.type)
          if (!type) {
            throw new Error(
              `节点 ${n?.id || '?'} 的类型「${n?.type ?? ''}」不在七类里（设计 §4.2）。旧类型名已不再兼容，请先在画布上删除或改类型。`,
            )
          }
          return { ...n, type }
        })
      : []
    edges.value = Array.isArray(data?.edges) ? data.edges.map((e) => ({ ...e })) : []
    dirty.value = false
    resetMoveHistory()
    // 不预选任何节点：右侧配置面板只在人主动点节点之后才出现
    if (!nodes.value.some((n) => n.id === selectedId.value)) selectedId.value = ''
    syncBindings()
    syncPanelState()
    const op = currentOp(selected.value)
    if (op) loadOperatorVersions(op)
    else operatorVersions.value = []
  } catch (e) {
    if (gen === loadGen) error.value = errInfo(e)
  } finally {
    if (gen === loadGen) loading.value = false
  }
}

function reload() {
  loadAll()
  loadVersions()
}

function onSelect(nid) {
  selectedId.value = nid || ''
  // 选中/取消选中都跟着配置栏走：点节点展开，点画布空白收起。
  // 只改当前状态、不写偏好——下次进页面仍从收起开始（用户没点「收起」按钮表达偏好）。
  if (nid && rightCollapsed.value) {
    rightCollapsed.value = false
    refitCanvas()
    return
  }
  if (!nid && !rightCollapsed.value) {
    rightCollapsed.value = true
    refitCanvas()
  }
}

// 画布移动的轻量撤销栈：一次拖拽/一次一键美化（同步连发多个 move）合并成一步
const moveUndoStack = ref([])
let movePending = null
let moveFlushTimer = 0

function flushMoveHistory() {
  if (moveFlushTimer) {
    clearTimeout(moveFlushTimer)
    moveFlushTimer = 0
  }
  const before = movePending
  movePending = null
  if (!before) return
  const changed = before.some((b) => {
    const n = nodes.value.find((item) => item.id === b.id)
    return n && (Number(n.x) !== b.x || Number(n.y) !== b.y)
  })
  if (!changed) return
  moveUndoStack.value.push(before)
  if (moveUndoStack.value.length > 50) moveUndoStack.value.shift()
}

function resetMoveHistory() {
  if (moveFlushTimer) {
    clearTimeout(moveFlushTimer)
    moveFlushTimer = 0
  }
  movePending = null
  moveUndoStack.value = []
}

function undoMove() {
  if (movePending) flushMoveHistory()
  const before = moveUndoStack.value.pop()
  if (!before) return false
  for (const b of before) {
    const n = nodes.value.find((item) => item.id === b.id)
    if (!n) continue
    n.x = b.x
    n.y = b.y
  }
  dirty.value = true
  ElMessage.info('已撤销画布整理')
  return true
}

function onMove({ id: nid, x, y }) {
  const n = nodes.value.find((item) => item.id === nid)
  if (!n) return
  // 第一次 move 到达时先记下整张画布的旧坐标，同批 move 结束后压入撤销栈
  if (!movePending) {
    movePending = nodes.value.map((item) => ({ id: item.id, x: Number(item.x) || 0, y: Number(item.y) || 0 }))
    moveFlushTimer = setTimeout(flushMoveHistory, 0)
  }
  n.x = x
  n.y = y
  dirty.value = true
}

function newId(prefix) {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`
}

const NODE_DEFAULT_TITLES = {
  start: '开始',
  input: '输入',
  resource: '资源',
  vtable: '虚拟 TABLE',
  operator: '算子',
  output: '输出',
  end: '结束',
}

// 单点类型：一个模型只允许一个（对齐后端 _structure_problems 的第一条：start/input/end 各至多 1 个）
const SINGLETON_TYPES = { start: '开始', input: '输入', end: '结束' }

// payload 有三种来源：画布自带的「新增节点」（无参数）、空态按钮（传类型字符串）、
// 左侧节点树拖入（传 { type, title, x, y, spec }）。没给坐标就排在现有节点右侧。
function addNode(payload) {
  if (!canWrite.value) return
  let type = 'operator'
  let title = ''
  let spec = {}
  let x = null
  let y = null
  let explicitType = ''
  if (typeof payload === 'string') {
    explicitType = payload
  } else if (payload && typeof payload === 'object') {
    if (typeof payload.type === 'string' && payload.type) explicitType = payload.type
    if (typeof payload.title === 'string' && payload.title) title = payload.title
    if (payload.spec && typeof payload.spec === 'object' && !Array.isArray(payload.spec)) spec = payload.spec
    if (Number.isFinite(payload.x)) x = payload.x
    if (Number.isFinite(payload.y)) y = payload.y
  }
  if (explicitType) {
    const norm = normalizeNodeType(explicitType)
    if (norm) type = norm
    else {
      // 后端节点类型是固定七类，闭集外的一律不落库：提示后按算子放置，别让服务端保存时才报错
      ElMessage.warning(`不支持该类型，已按算子放置。`)
    }
  }
  // 开始 / 输入 / 结束是单点类型：已经有了就不再放第二个，省得保存时才被后端拦下
  if (SINGLETON_TYPES[type] && nodes.value.some((n) => normalizeNodeType(n.type) === type)) {
    ElMessage.warning(`「${SINGLETON_TYPES[type]}」只能有一个`)
    return
  }
  const maxX = nodes.value.reduce((acc, n) => Math.max(acc, (n.x || 0) + (n.w || 190)), 0)
  const nid = newId('n')
  nodes.value.push({
    id: nid,
    type,
    title: title || NODE_DEFAULT_TITLES[type] || '新节点',
    sub: '',
    x: x === null ? (maxX ? maxX + 60 : 40) : x,
    y: y === null ? 80 : y,
    w: 190,
    h: 92,
    spec: { ...spec },
  })
  // 新加的节点不自动选中：等人点它才在右侧出配置，避免画布上莫名多出一块面板
  selectedEdgeId.value = ''
  dirty.value = true
}

function removeNode(nid) {
  if (!canWrite.value || !nid) return
  const index = nodes.value.findIndex((n) => n.id === nid)
  if (index < 0) return
  nodes.value.splice(index, 1)
  // 节点没了，挂在它身上的线也一起删，免得留下悬空的连边
  edges.value = edges.value.filter((e) => e.from !== nid && e.to !== nid)
  // 删掉的正是当前选中的节点：清空选中并把右侧配置面板收起来，
  // 否则会留一块「尚未选中节点」的空面板，看起来像没删干净。
  if (selectedId.value === nid) {
    selectedId.value = ''
    collapseRight()
  }
  if (selectedEdgeId.value && !edges.value.some((e) => e.id === selectedEdgeId.value)) selectedEdgeId.value = ''
  dirty.value = true
}

function connectNodes(payload) {
  if (!canWrite.value) return
  const from = payload?.from || ''
  const to = payload?.to || ''
  if (!from || !to || from === to) return
  if (edges.value.some((e) => e.from === from && e.to === to)) {
    ElMessage.warning('这两个节点已有连线')
    return
  }
  const fromType = nodes.value.find((n) => n.id === from)?.type
  const toType = nodes.value.find((n) => n.id === to)?.type
  const problem = connectProblem(fromType, toType, from, to)
  if (problem) {
    ElMessage.warning(problem)
    return
  }
  if (wouldCreateCycle(edges.value, from, to)) {
    ElMessage.warning('不能往回连，会成环')
    return
  }
  // 边 kind 显式落库：resource 出边是整表只读依赖（table），其余是行级流（stream）。
  // 后端 DEFAULT_EDGE_TYPE 是 stream，这里不依赖默认值，避免保存/回读两侧口径漂移。
  edges.value.push({
    id: newId('e'),
    from,
    to,
    label: '',
    kind: fromType === 'resource' ? 'table' : 'stream',
  })
  dirty.value = true
}

function disconnectEdge(edgeId) {
  if (!canWrite.value || !edgeId) return
  edges.value = edges.value.filter((e) => e.id !== edgeId)
  if (selectedEdgeId.value === edgeId) selectedEdgeId.value = ''
  dirty.value = true
}

function onSelectEdge(edgeId) {
  selectedEdgeId.value = edgeId || ''
}

function setNodeType(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const next = normalizeNodeType(value)
  if (!next) return
  if (SINGLETON_TYPES[next] && nodes.value.some((n) => n.id !== node.id && normalizeNodeType(n.type) === next)) {
    ElMessage.warning(`「${SINGLETON_TYPES[next]}」只能有一个`)
    return
  }
  node.type = next
  // 标题还是默认名（或者还没填）时，跟着类型换一个默认名，免得图上写着旧语义
  if (!node.title || Object.values(NODE_DEFAULT_TITLES).includes(String(node.title))) {
    node.title = NODE_DEFAULT_TITLES[next] || node.title
  }
  syncPanelState()
  dirty.value = true
}

function setNodeTitle(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  node.title = String(value ?? '')
  dirty.value = true
}

function specOf(node) {
  if (!node) return {}
  if (!node.spec || typeof node.spec !== 'object') node.spec = {}
  return node.spec
}

// 右栏「输入信息」：只读节点 spec 里已经声明的输入，没有就如实说没有，不推断、不补默认值。
// 取数口径与 dfc/build/compiler.py 一致：vtable / input / output 读 spec.fields；
// operator 读 spec.ops（或 spec.operators），缺省时读 spec.op + spec.params 的参数名。
function declaredInputFields(spec) {
  const ioRows = ioStructureToRows(spec && spec.structure)
  if (ioRows) {
    const out = []
    const walk = (rows) => {
      for (const r of rows || []) {
        if (!r) continue
        if (isIoComplex(r)) walk(r.children)
        else if (String(r.name || '').trim()) out.push({ name: String(r.name).trim(), type: String(r.type || ''), note: '' })
      }
    }
    walk(ioRows)
    return out
  }
  const raw = Array.isArray(spec.fields)
    ? spec.fields
    : (spec.fields && Array.isArray(spec.fields.fields) ? spec.fields.fields : [])
  return raw
    .filter((f) => f && typeof f === 'object')
    .map((f) => ({
      name: String(f.name || '').trim() || '（未命名字段）',
      type: f.type == null ? '' : String(f.type),
      note: String(f.expr || '').trim(),
    }))
}
// 算子选择：从算子库挑一个已发布的算子挂到节点上（D-126）。
// 只列已发布版本——保存草稿与试算都只认已发布的算子版本。
const operatorOptions = ref([])
const operatorVersions = ref([])

function currentOp(node) {
  const spec = node && node.spec ? node.spec : {}
  const ref = spec.operator_ref
  if (ref && typeof ref === 'object' && typeof ref.op === 'string') return ref.op
  return typeof spec.op === 'string' ? spec.op : ''
}

function currentOpVersion(node) {
  const spec = node && node.spec ? node.spec : {}
  const ref = spec.operator_ref
  const raw = ref && typeof ref === 'object' ? ref.version : spec.op_version
  const num = Number(String(raw ?? '').replace(/^v/, ''))
  return Number.isFinite(num) && num > 0 ? num : 0
}

// ── 算子分类 → 画布左侧树的分组（纯函数，便于单独验算）──────────────────────
// #region operator-palette
const OPERATOR_NONE_LABEL = '未分类'

/**
 * 算子列表 → 画布左侧树的分组 [{group, items:[{key,label,type,hint,spec}]}]。
 *
 * 业务分类是每个业务空间自己维护的，服务端已把 `category_id` / `category_name` 回填在算子行上，
 * 所以这里不再单独请求分类清单：分组名直接取行上的 `category_name`，同一个分类只出一个组。
 * 组顺序按分类名排序（中文排序规则），`category_id` 为空的算子落「未分类」并恒排最后。
 * 分类信息缺失（有 id 但没名字）不影响入树：算子照样进「未分类」组，拖拽不受影响。
 */
function groupOperatorsByCategory(rows) {
  const buckets = new Map()
  for (const row of Array.isArray(rows) ? rows : []) {
    const op = String(row?.op || '')
    if (!op) continue
    const categoryId = row?.category_id ? String(row.category_id) : ''
    const label = (categoryId && String(row?.category_name ?? '').trim()) || OPERATOR_NONE_LABEL
    if (!buckets.has(categoryId)) buckets.set(categoryId, { group: label, items: [] })
    const version = Number(String(row.version ?? '').replace(/^v/, ''))
    buckets.get(categoryId).items.push({
      key: `op_${op}`,
      label: String(row.name || op),
      type: 'operator',
      hint: `${String(row.rows_effect || 'value')} · ${op}`,
      spec: { operator_ref: { op, version: Number.isFinite(version) && version > 0 ? version : 1 } },
    })
  }
  const groups = [...buckets.values()].filter((bucket) => bucket.items.length)
  for (const g of groups) g.items.sort((a, b) => a.label.localeCompare(b.label, 'zh-Hans-CN'))
  const named = groups.filter((g) => g.group !== OPERATOR_NONE_LABEL)
  const rest = groups.filter((g) => g.group === OPERATOR_NONE_LABEL)
  named.sort((a, b) => a.group.localeCompare(b.group, 'zh-Hans-CN'))
  return [...named, ...rest]
}

/**
 * 算子列表 → 「内置算子 / 自建算子」两棵分类树。
 *
 * 内置与自建用行上的 `kind` 区分（builtin / user）；业务分类直接取服务端回填的
 * `category_id` / `category_name`，不再单独请求分类清单，缺失落「未分类」。
 * 空桶不下发（画布左侧不留空组）。
 */
function groupOperatorPalette(rows) {
  const list = Array.isArray(rows) ? rows : []
  const builtin = groupOperatorsByCategory(list.filter((r) => String(r?.kind || '') === 'builtin'))
  const user = groupOperatorsByCategory(list.filter((r) => String(r?.kind || '') !== 'builtin'))
  const tree = []
  if (builtin.length) tree.push({ group: '内置算子', children: builtin })
  if (user.length) tree.push({ group: '自建算子', children: user })
  return tree
}
// #endregion

/**
 * 算子列表是契约 §9.3.1 的 `{items,total,page,size}` 信封，不是裸数组。
 * 左树要的是整表，逐页取到 `total` 为止（服务端上限单页 200），避免被静默截断。
 */
async function operatorRows(query = {}) {
  const out = []
  let page = 1
  for (;;) {
    const data = await api.get('/operators', { query: { ...query, page, size: 200 } })
    // 清单是信封 {items,total,page,size}；用「不是裸数组」当停止条件会让首轮 200 条后就停，
    // 超过 200 个算子永远进不了选择器（F13）
    const bare = Array.isArray(data)
    const items = bare ? data : arrayOf(data?.items)
    out.push(...items)
    const total = Number(data?.total ?? out.length)
    if (items.length === 0 || items.length < 200 || out.length >= total) break
    // 服务端忽略 page/size 时仍然会返回整页：加页数上限，宁可少列也不死循环
    if (page >= 50) break
    page += 1
  }
  return out
}

async function loadOperators() {
  if (!canWrite.value) return
  try {
    const rows = (await operatorRows()).filter((row) => String(row?.op || '').startsWith('$'))
    operatorOptions.value = rows.map((row) => ({
      value: String(row.op),
      label: String(row.name || row.op),
    }))
    // 业务分类直接取列表项上的 category_id / category_name（服务端回填），不再单独请求分类
    // 清单；分类信息缺失时算子落「未分类」组，拖拽不受影响（回退规则收在 groupOperatorPalette 里）。
    operatorTree.value = groupOperatorPalette(rows)
  } catch (e) {
    operatorOptions.value = []
    operatorTree.value = []
  }
}

async function loadOperatorVersions(op) {
  operatorVersions.value = []
  if (!op) return []
  try {
    const detail = await api.get(`/operators/${encodeURIComponent(op)}`)
    const rows = Array.isArray(detail?.versions) ? detail.versions : []
    operatorVersions.value = rows
      .filter((row) => row?.status === 'published')
      .map((row) => {
        const num = Number(String(row.version ?? '').replace(/^v/, ''))
        return { value: Number.isFinite(num) ? num : 0, label: String(row.version ?? '') }
      })
      .filter((row) => row.value > 0)
  } catch (e) {
    operatorVersions.value = []
  }
  return operatorVersions.value
}

// ── 左栏算子三级树：业务空间 → 业务分类 → 算子 ────────────────────────────
// 内置算子库（ws_operator_builtin）不出现在 /workspaces 列表里，单独并进第一层；
// 共享算子不归属任何业务空间（只对成员可见），单列「共享算子」一段，避免被静默吞掉。
// 空业务空间保留但置灰、排最后（用户裁决）：置灰只改视觉，不隐藏，避免「我的空间去哪了」。
const BUILTIN_WORKSPACE_ID = 'ws_operator_builtin'
const BUILTIN_WORKSPACE_NAME = '内置算子库'
const SHARED_SPACE_NAME = '共享算子'

async function loadOperatorSpaces() {
  if (!canWrite.value) return
  try {
    // /workspaces 是分页对象（{items,total}），不是裸数组；arrayOf 只认数组，这里取 items。
    const wsData = await api.get('/workspaces', { query: { direction: 'operator', size: 200 } })
    const spaces = arrayOf(wsData?.items ?? wsData)
      .map((w) => ({ id: String(w?.id || ''), name: String(w?.name || w?.id || '') }))
      .filter((w) => w.id && w.id !== BUILTIN_WORKSPACE_ID)
    const dcgOnly = (rows) => rows.filter((row) => String(row?.op || '').startsWith('$'))
    const listed = await Promise.all(
      spaces.map(async (space) => {
        const rows = dcgOnly(await operatorRows({ workspace_id: space.id }))
        return { space, rows }
      }),
    )
    const builtinRows = dcgOnly(await operatorRows({ workspace_id: BUILTIN_WORKSPACE_ID }))
    const buckets = [{ space: { id: BUILTIN_WORKSPACE_ID, name: BUILTIN_WORKSPACE_NAME }, rows: builtinRows }, ...listed]
    // 共享算子：不属于任何成员空间的 published 行
    const owned = new Set()
    for (const b of buckets) for (const row of b.rows) owned.add(String(row.op))
    const allRows = dcgOnly(await operatorRows())
    const sharedRows = allRows.filter((row) => !owned.has(String(row.op)))

    const nodes = buckets.map(({ space, rows }) => {
      const children = groupOperatorsByCategory(rows)
      const base = { group: space.name, key: `space_${space.id}` }
      if (children.length) return { ...base, children }
      return { ...base, muted: true, emptyText: '该空间暂无算子' }
    })
    if (sharedRows.length) {
      nodes.push({
        group: SHARED_SPACE_NAME,
        key: 'space_shared',
        children: groupOperatorsByCategory(sharedRows),
      })
    }
    // 有算子的在前（按名称），空空间一律排最后（组内同序，稳定不抖动）
    const byName = (a, b) => a.group.localeCompare(b.group, 'zh-Hans-CN')
    const filled = nodes.filter((n) => !n.muted).sort(byName)
    const empty = nodes.filter((n) => n.muted).sort(byName)
    operatorSpaceTree.value = [...filled, ...empty]
  } catch (e) {
    operatorSpaceTree.value = []
  }
}

async function setNodeOperator(op) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const value = String(op || '')
  if (!value) {
    delete spec.operator_ref
    delete spec.op
    delete spec.op_version
    operatorVersions.value = []
    dirty.value = true
    return
  }
  const list = await loadOperatorVersions(value)
  const latest = list.reduce((acc, row) => Math.max(acc, row.value), 0)
  spec.operator_ref = { op: value, version: latest || 1 }
  delete spec.op
  delete spec.op_version
  dirty.value = true
  await loadOperatorInputSpec(value, spec.operator_ref.version)
  syncBindings()
}

function setNodeOperatorVersion(version) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const num = Number(version)
  if (!Number.isFinite(num) || num <= 0) return
  const op = currentOp(node)
  if (!op) return
  const spec = specOf(node)
  spec.operator_ref = { op, version: num }
  delete spec.op
  delete spec.op_version
  dirty.value = true
  reloadOperatorInputSpec()
}

// Stream fields and DCG call arguments are separate contracts; never bind V/F via param_bindings.
const operatorInputSpecs = ref([])
const operatorCallSpec = ref(null)
const operatorSpecError = ref('')
let operatorSpecRequest = 0

// DCG 参数只认冻结 call_spec（契约 §9.3.1 :995）；详情缺 call_spec 时按 contract.parameters 组装，
// 但不再把 DCG 参数伪装成 input_spec.fields 的 any/value 槽位。
// 控件类型闭集：来自 call_spec.parameters[].control，前端按它决定渲染什么控件
const CONTROL_KINDS = ['input', 'select', 'iselect', 'switch', 'number', 'textarea']

function dcgSpecOf(detail, op) {
  if (detail?.call_spec) {
    const spec = validateCallSpec(detail.call_spec)
    if (spec.callable !== op) throw new Error('call_spec callable 与所选算子不一致')
    return spec
  }
  const contract = detail?.contract
  const parameters = Array.isArray(contract?.parameters) ? contract.parameters : null
  if (!parameters || !parameters.length) throw new Error('缺少 canonical call_spec')
  const names = new Set()
  for (const p of parameters) {
    if (!p || typeof p.name !== 'string' || !p.name.trim() || names.has(p.name)) throw new Error('call_spec 参数名缺失或重复')
    if (typeof p.domain !== 'string' || !p.domain.trim()) throw new Error(`参数 ${p.name} 缺少值域声明`)
    if (!CONTROL_KINDS.includes(p.control)) throw new Error(`参数 ${p.name} 的控件类型不合法`)
    if (p.control !== 'input' && (!Array.isArray(p.options) || !p.options.length)) throw new Error(`参数 ${p.name} 缺少静态选项`)
    if (typeof p.required !== 'boolean' || typeof p.variadic !== 'boolean') throw new Error(`参数 ${p.name} 缺少必填/可变参数声明`)
    names.add(p.name)
  }
  return {
    callable: String(contract.callable || op),
    effective_engine: 'dcg',
    source: contract.source || null,
    min_args: Number.isInteger(contract.min_args) ? contract.min_args : 0,
    max_args: contract.max_args === null ? null : (Number.isInteger(contract.max_args) ? contract.max_args : null),
    parameters,
  }
}

async function loadOperatorInputSpec(op, version) {
  const request = ++operatorSpecRequest
  operatorInputSpecs.value = []
  operatorCallSpec.value = null
  operatorSpecError.value = ''
  if (!op) return []
  try {
    const detail = await api.get(`/operators/${encodeURIComponent(op)}?version=v${Number(version) || 1}`)
    if (request !== operatorSpecRequest) return []
    operatorDetail.value = detail
    if (op.startsWith('$')) {
      const spec = dcgSpecOf(detail, op)
      operatorCallSpec.value = spec
      operatorInputSpecs.value = spec.parameters
        .map((p) => ({
          name: String(p.name || ''),
          type: String(p.domain || ''),
          control: CONTROL_KINDS.includes(p.control) ? p.control : 'input',
          options: Array.isArray(p.options) ? p.options : [],
          required: p.required === true,
          variadic: p.variadic === true,
          source_kind: typeof p.source_kind === 'string' ? p.source_kind : 'expression',
          dcg: true,
          nullable: p.required !== true,
          // 含义：算子声明里没有逐参数中文描述字段，按 doc / domain 兜底，绝不编造
          meaning: String(p.description || p.doc || p.domain || '').trim(),
        }))
        .filter((f) => f.name)
      return operatorInputSpecs.value
    }
    const fields = detail?.input_spec?.fields
    if (!Array.isArray(fields)) throw new Error('缺少 canonical input_spec.fields')
    operatorInputSpecs.value = fields.map((f) => ({
      name: String(f?.name || ''),
      type: typeof f?.type === 'string' ? f.type : '',
      control: CONTROL_KINDS.includes(f?.control) ? f.control : 'input',
      options: Array.isArray(f?.options) ? f.options : [],
      nullable: f?.nullable === true,
      meaning: String(f?.description || f?.doc || '').trim(),
    }))
  } catch (e) {
    if (request === operatorSpecRequest) {
      operatorInputSpecs.value = []
      operatorCallSpec.value = null
      operatorSpecError.value = String(e?.message || e)
    }
  }
  return operatorInputSpecs.value
}

function reloadOperatorInputSpec() {
  const node = selected.value
  const ref = node?.spec?.operator_ref
  if (!ref || !ref.op) {
    operatorSpecRequest += 1
    operatorInputSpecs.value = []
    operatorCallSpec.value = null
    operatorDetail.value = null
    operatorSpecError.value = ''
    syncBindings()
    return Promise.resolve([])
  }
  return loadOperatorInputSpec(ref.op, Number(ref.version) || 1).then(() => syncBindings())
}

// 选项取值在 select 里是文本；统一按声明类型转成文本比较/写回
function optionText(value) {
  if (value && typeof value === 'object') return JSON.stringify(value)
  if (value === null || value === undefined) return ''
  return String(value)
}

// 固定值按声明类型解析：整数/浮点收数字，布尔只认 true/false，结构收 JSON
function coerceRowValue(row) {
  const type = String(row.type || '').trim().toLowerCase()
  const base = (type.match(/^[a-z]+/) || [type])[0]
  const raw = String(row.valueText ?? '').trim()
  if (!raw) return { ok: false, error: '固定值不能为空' }
  if (base === 'int') {
    if (!/^-?\d+$/.test(raw)) return { ok: false, error: '要填整数' }
    return { ok: true, value: Number(raw) }
  }
  if (base === 'float') {
    const num = Number(raw)
    if (!Number.isFinite(num)) return { ok: false, error: '要填数字' }
    return { ok: true, value: num }
  }
  if (base === 'bool') {
    if (raw === 'true') return { ok: true, value: true }
    if (raw === 'false') return { ok: true, value: false }
    return { ok: false, error: '只能是 true 或 false' }
  }
  if (base === 'list' || base === 'object') {
    try {
      return { ok: true, value: JSON.parse(raw) }
    } catch (e) {
      return { ok: false, error: '要填合法 JSON' }
    }
  }
  return { ok: true, value: raw }
}

function valueHint(type) {
  const base = String(type || '').trim().toLowerCase().replace(/[(<].*$/, '')
  if (base === 'bool') return 'true / false'
  if (base === 'int' || base === 'float') return '数字'
  if (base === 'list' || base === 'object') return 'JSON'
  if (base === 'date') return '2026-01-31'
  if (base === 'datetime') return '2026-01-31 08:00:00'
  return '固定值'
}

// 把当前节点的取值展开成可编辑的行：声明里有的入参都出现，历史绑定/固定值也不丢
function syncBindings() {
  const node = selected.value
  const spec = node && node.spec ? node.spec : {}
  const bindings = spec.param_bindings && typeof spec.param_bindings === 'object' ? spec.param_bindings : {}
  const values = spec.param_values && typeof spec.param_values === 'object' ? spec.param_values : {}
  const declared = new Map(operatorInputSpecs.value.map((f) => [f.name, f]))
  const names = [...declared.keys()]
  for (const name of Object.keys(bindings)) if (!names.includes(name)) names.push(name)
  for (const name of Object.keys(values)) if (!names.includes(name)) names.push(name)
  if (!names.length) {
    bindingRows.value = []
    return
  }
  const dcgMode = !!operatorCallSpec.value
  bindingRows.value = names.map((name) => {
    const decl = declared.get(name) || {}
    const isDeclared = declared.has(name)
    const bound = bindings[name] && typeof bindings[name] === 'object' ? bindings[name] : null
    const hasValue = Object.prototype.hasOwnProperty.call(values, name)
    const control = CONTROL_KINDS.includes(decl.control) ? decl.control : 'input'
    return {
      name,
      type: String(decl.type || ''),
      control,
      options: Array.isArray(decl.options) ? decl.options : [],
      required: dcgMode ? decl.required === true : decl.nullable === false,
      variadic: decl.variadic === true,
      source_kind: decl.source_kind || 'expression',
      dcg: dcgMode,
      declared: isDeclared,
      provided: hasValue,
      source: dcgMode ? 'value' : bound ? 'binding' : hasValue ? 'value' : control === 'input' ? 'binding' : 'value',
      from_node: String(bound && bound.from_node ? bound.from_node : ''),
      output_field: String(bound && bound.output_field ? bound.output_field : ''),
      valueText: hasValue ? (decl.variadic && Array.isArray(values[name]) ? values[name].map((v) => optionText(v)).join('\n') : optionText(values[name])) : '',
      // switch / number 用原生控件，取值走布尔/数字，不经过文本解析
      boolValue: values[name] === true,
      numValue: typeof values[name] === 'number' ? values[name] : undefined,
      valueError: isDeclared ? '' : '参数不在声明里，不会被提交',
    }
  })
}

// 行回写成 param_bindings / param_values：同一入参只能留一处，只提交声明里的参数
function applyBindings() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const declared = new Map(operatorInputSpecs.value.map((f) => [f.name, f]))
  const nextBindings = {}
  const nextValues = {}
  for (const row of bindingRows.value) {
    const name = String(row.name || '').trim()
    if (!name) { row.valueError = '参数名不能为空'; continue }
    if (!declared.has(name)) { row.valueError = '参数不在声明里，不会被提交'; continue }
    if (row.dcg) {
      const parsed = dcgRowValue(row)
      if (parsed.skip) { row.valueError = row.required ? '必填参数还没有填' : ''; continue }
      row.valueError = parsed.ok ? '' : parsed.error
      if (parsed.ok) nextValues[name] = parsed.value
      continue
    }
    if (row.control !== 'input') {
      const parsed = coerceRowValue(row)
      row.valueError = parsed.ok ? '' : parsed.error
      if (parsed.ok) nextValues[name] = parsed.value
      continue
    }
    if (row.source === 'value') {
      const parsed = coerceRowValue(row)
      row.valueError = parsed.ok ? '' : parsed.error
      if (parsed.ok) nextValues[name] = parsed.value
      continue
    }
    const fromNode = String(row.from_node || '').trim()
    const field = String(row.output_field || '').trim()
    if (!fromNode || !field) { row.valueError = '还没有选择来源节点或字段'; continue }
    row.valueError = ''
    nextBindings[name] = { from_node: fromNode, output_field: field }
  }
  // 声明为必填的参数必须真的产出值，否则在这里就说清楚（构建/发布会再校验一次）
  for (const [name, decl] of declared) {
    if (decl.required !== true && decl.nullable !== false) continue
    if (Object.prototype.hasOwnProperty.call(nextBindings, name) || Object.prototype.hasOwnProperty.call(nextValues, name)) continue
    const row = bindingRows.value.find((item) => String(item.name || '').trim() === name)
    if (row && !row.valueError) row.valueError = '必填参数还没有填'
  }
  if (Object.keys(nextBindings).length) spec.param_bindings = nextBindings
  else delete spec.param_bindings
  if (Object.keys(nextValues).length) spec.param_values = nextValues
  else delete spec.param_values
  dirty.value = true
}

// DCG 参数取值：select 只能选声明闭集，iselect 是建议值（可自填），其余按 source_kind 校验
function dcgRowHint(row) {
  if (row.control === 'select') return '从声明选项里选'
  if (row.control === 'iselect') return '选一项建议值或自己填，不会自动选首项'
  if (row.source_kind === 'literal') return 'JSON 字面量，例如 123 / "x" / true / null'
  if (row.source_kind === 'string_literal') return '字符串原文，允许空串'
  if (row.source_kind === 'function_literal') return 'function($value) { ... }'
  if (row.source_kind === 'regex_literal') return '/pattern/imsx'
  return 'DCG 表达式，例如 $.amount + 1'
}
function dcgScalarText(row) {
  const raw = String(row.valueText ?? '')
  const text = raw.trim()
  if (row.control === 'switch') return { ok: true, value: !!row.boolValue }
  if (row.control === 'number') {
    const n = Number(row.numValue)
    if (!Number.isFinite(n)) return { ok: false, error: '要填数字' }
    return { ok: true, value: n }
  }
  if (row.control === 'select') {
    const hit = (row.options || []).find((o) => optionText(o.value) === raw || String(o.label) === raw)
    if (!hit) return { ok: false, error: '请从声明选项里显式选择' }
    return { ok: true, value: hit.value }
  }
  if (row.control === 'iselect') {
    const hit = (row.options || []).find((o) => optionText(o.value) === text || String(o.label) === text)
    if (hit) return { ok: true, value: hit.value }
    return text ? { ok: true, value: raw } : { ok: false, error: '请选择建议值或自己填' }
  }
  if (row.source_kind === 'string_literal' || row.source_kind === 'expression_string_literal') return { ok: true, value: raw }
  if (!text) return { ok: false, error: '必填参数不能为空' }
  if (row.source_kind === 'literal') {
    try { return { ok: true, value: JSON.parse(text) } } catch (e) { return { ok: false, error: '要填 JSON 字面量' } }
  }
  if (row.source_kind === 'function_literal') {
    return /^function\s*\(/.test(text) ? { ok: true, value: text } : { ok: false, error: '要写 function(...) {...}' }
  }
  if (row.source_kind === 'regex_literal') {
    const match = /^\/(?:\\.|[^\n])+\/([a-z]*)$/.exec(text)
    const flags = match ? match[1] : ''
    return match && !/[^imsx]/.test(flags) && new Set(flags).size === flags.length
      ? { ok: true, value: text }
      : { ok: false, error: '要写 /pattern/imsx' }
  }
  return { ok: true, value: text }
}
function dcgRowValue(row) {
  // switch / number：值在 boolValue / numValue 上，不看文本
  if (row.control === 'switch' || row.control === 'number') {
    if (!row.provided) return row.required ? { ok: false, error: '必填参数还没有填' } : { skip: true }
    return dcgScalarText(row)
  }
  if (row.variadic) {
    const lines = String(row.valueText ?? '').split(/\r?\n/).map((s) => s.trim()).filter(Boolean)
    if (!lines.length) return row.provided || row.required ? { ok: false, error: '可变参数至少填一个值' } : { skip: true }
    const out = []
    for (const line of lines) {
      const one = dcgScalarText({ ...row, variadic: false, valueText: line })
      if (!one.ok) return one
      out.push(one.value)
    }
    return { ok: true, value: out }
  }
  if (!row.provided && String(row.valueText ?? '') === '') {
    return row.required ? { ok: false, error: '必填参数还没有填' } : { skip: true }
  }
  return dcgScalarText(row)
}
function onDcgRowChange(row) {
  if (row.control === 'switch' || row.control === 'number') {
    // 打开开关、填数字都算「给了值」（false 也是显式取值）
    row.provided = true
    applyBindings()
    return
  }
  row.provided = row.control === 'input' ? String(row.valueText ?? '') !== '' : String(row.valueText ?? '').trim() !== ''
  applyBindings()
}

// 参数区问题清单：多余参数、必填缺失、参数个数与 min/max 不一致都要在面板上说清楚
const paramProblems = computed(() => {
  const out = []
  const dcg = operatorCallSpec.value
  if (!dcg) {
    for (const row of bindingRows.value) {
      if (row.declared === false) { out.push(`参数 ${row.name || '(空)'} 不在声明里`); continue }
      if (!row.required) continue
      const ready = row.control === 'switch' || row.control === 'number'
        ? true
        : row.control !== 'input'
        ? Boolean(String(row.valueText ?? '').trim())
        : row.source === 'value'
          ? Boolean(String(row.valueText ?? '').trim())
          : Boolean(String(row.from_node || '').trim() && String(row.output_field || '').trim())
      if (!ready) out.push(`必填参数 ${row.name} 还没有取值`)
    }
    return out
  }
  const declared = new Map((dcg.parameters || []).map((p) => [p.name, p]))
  for (const row of bindingRows.value) if (!declared.has(row.name)) out.push(`参数 ${row.name || '(空)'} 不在 call_spec 里`)
  let args = 0
  for (const row of bindingRows.value) {
    const p = declared.get(row.name)
    if (!p || !row.provided) continue
    args += p.variadic ? Math.max(1, String(row.valueText ?? '').split(/\r?\n/).filter((s) => s.trim()).length) : 1
  }
  const min = Number.isInteger(dcg.min_args) ? dcg.min_args : 0
  if (args < min) out.push(`至少要填 ${min} 个参数，现在只有 ${args} 个`)
  if (Number.isInteger(dcg.max_args) && args > dcg.max_args) out.push(`最多只能填 ${dcg.max_args} 个参数`)
  for (const p of dcg.parameters || []) {
    if (p.required !== true) continue
    const row = bindingRows.value.find((item) => item.name === p.name)
    if (!row || !row.provided) out.push(`必填参数 ${p.name} 还没有填`)
  }
  return out
})
const paramProblemText = computed(() => [...new Set(paramProblems.value)].join('；'))

function addBinding() {
  if (!canWrite.value || operatorCallSpec.value) return
  bindingRows.value.push({
    name: '',
    type: '',
    control: 'input',
    options: [],
    dcg: false,
    declared: false,
    provided: false,
    source: 'binding',
    from_node: '',
    output_field: '',
    valueText: '',
    valueError: '',
  })
}

// 声明里有的入参清空取值后保留（否则下次同步又会冒出来），历史多出来的行才真的删掉
function removeBinding(index) {
  if (!canWrite.value) return
  const row = bindingRows.value[index]
  if (!row) return
  const declared = operatorInputSpecs.value.some((f) => f.name === row.name)
  if (declared) {
    row.source = row.control === 'input' ? 'binding' : 'value'
    row.from_node = ''
    row.output_field = ''
    row.valueText = ''
    row.boolValue = false
    row.numValue = undefined
    row.provided = false
    row.valueError = ''
  } else {
    bindingRows.value.splice(index, 1)
  }
  applyBindings()
}

watch(selectedId, () => {
  reloadOperatorInputSpec()

  syncPanelState()
  const op = currentOp(selected.value)
  if (op) loadOperatorVersions(op)
  else operatorVersions.value = []
})

// 保存只提交当前合同字段：旧平铺键与空参数对象不再回传（契约 :915/:919）
function draftNodesPayload() {
  return nodes.value.map((node) => {
    const spec = node.spec && typeof node.spec === 'object' ? { ...node.spec } : {}
    if (String(node.type) === 'operator') {
      delete spec.op
      delete spec.op_version
    }
    if (String(node.type) === 'resource') {
      delete spec.resource_version
      delete spec.resource_kind
    }
    for (const key of ['param_bindings', 'param_values']) {
      const value = spec[key]
      if (value && typeof value === 'object' && !Object.keys(value).length) delete spec[key]
    }
    // 虚拟表：pk_index 是字段 key/index 的唯一来源，提交前按组单向投影（旧形状由保存门禁拦下）
    if (String(node.type) === 'vtable') projectSpecFields(spec)
    return { ...node, spec }
  })
}

// ── 保存前同源校验（设计 §4.2 闭集）：宁可挡住并指名键，也不静默改用户数据 ─────
const SPEC_ALLOWED = {
  // 与后端 dfc/services/model/model.py:184 SPEC_KEYS_BY_TYPE 逐字一致
  start: ['fields', 'samples', 'params', 'note'],
  input: ['structure', 'mapping', 'samples', 'note'],
  vtable: ['fields', 'columns', 'pk_index', 'cleaning', 'source', 'note'],
  resource: ['resource_id', 'resource_version_id', 'sha256', 'alias'],
  operator: ['operator_ref', 'param_bindings', 'param_values', 'branches', 'note'],
  output: ['structure', 'mapping', 'note'],
  end: ['note'],
}

// 基本信息卡里的「说明」落在 spec.note。只有 SPEC_ALLOWED 允许 note 的类型（resource 不允许）
// 才给编辑入口，免得用户写出 specShapeProblems 会挡下的非法键。
const canEditNote = computed(() => (SPEC_ALLOWED[selType.value] || []).includes('note'))

// 与 setNodeTitle 同一条链路：写节点副本 + 置 dirty，保存时由 draftNodesPayload 带进 spec
function setNodeNote(value) {
  const node = selected.value
  if (!canWrite.value || !node || !canEditNote.value) return
  const spec = specOf(node)
  const text = String(value ?? '')
  if (text.trim()) spec.note = text
  else delete spec.note
  dirty.value = true
}
const SPEC_FORBIDDEN = {
  input: ['datasource', 'data_source', 'source', 'table', 'table_name', 'sql', 'sql_filter', 'transforms', 'query', 'dsn', 'connector'],
  resource: ['datasource_id', 'datasource_table', 'resource_kind', 'resource_version', 'sql_filter', 'dsn', 'connector', 'source'],
}
function specValuePresent(value) {
  if (value === undefined || value === null) return false
  if (typeof value === 'string') return value.trim() !== ''
  if (Array.isArray(value)) return value.length > 0
  if (typeof value === 'object') return Object.keys(value).length > 0
  return true
}
function specShapeProblems(list) {
  const out = []
  for (const n of list) {
    const type = String(n?.type || '')
    const spec = n?.spec && typeof n.spec === 'object' ? n.spec : {}
    const name = n?.title || n?.id || '(未命名节点)'
    for (const key of SPEC_FORBIDDEN[type] || []) {
      if (specValuePresent(spec[key])) {
        out.push(`节点「${name}」：设计里 ${type}.spec 不接受 ${key}，请删掉或改选资源版本/数据源引用`)
      }
    }
    const allowed = SPEC_ALLOWED[type]
    const forbidden = SPEC_FORBIDDEN[type] || []
    if (allowed) {
      for (const key of Object.keys(spec)) {
        if (allowed.includes(key)) continue
        // 已被「禁键」规则点过的，不再重复报一次「未知键」
        if (forbidden.includes(key) && specValuePresent(spec[key])) continue
        if (!specValuePresent(spec[key])) continue
        out.push(`节点「${name}」：未知配置键 ${key}（${type}.spec 只接受 ${allowed.join(' / ')}）`)
      }
    }
  }
  return out
}

async function saveDraft() {
  saving.value = true
  error.value = null
  notice.value = null
  try {
    const payloadNodes = draftNodesPayload()
    const shapeProblems = specShapeProblems(payloadNodes)
    if (shapeProblems.length) {
      error.value = {
        code: 'web.spec_shape',
        // 问题清单必须让对方看到具体节点和键，否则只报数量等于没说；超过 6 条只列前 6 条
        message: `节点配置有 ${shapeProblems.length} 处与设计 §4.2 不一致，已阻止保存：${shapeProblems
          .slice(0, 6)
          .join('；')}${shapeProblems.length > 6 ? `；…还有 ${shapeProblems.length - 6} 处` : ''}`,
        hint: shapeProblems.join('；'),
      }
      ElMessage.warning(`先修 ${shapeProblems.length} 处配置再保存`)
      return
    }
    // 主键与索引：旧形状 / 不合契约的 pk_index 直接拦住（不迁移，也不把非法形状发给后端）
    const pkProblems = pkIndexSaveProblems(payloadNodes)
    if (pkProblems.length) {
      error.value = {
        code: 'web.pk_index_shape',
        message: `虚拟表主键与索引有 ${pkProblems.length} 处不合 dfc-vtable-index-v1，已阻止保存：${pkProblems
          .slice(0, 3)
          .join('；')}${pkProblems.length > 3 ? `；…还有 ${pkProblems.length - 3} 处` : ''}`,
        hint: pkProblems.join('；'),
      }
      ElMessage.warning('先把虚拟表的主键与索引改成 dfc-vtable-index-v1 唯一形状')
      return
    }
    const payload = {
      expected_draft_revision: draftRevision.value,
      nodes: payloadNodes,
      edges: edges.value,
    }
    const data = await api.put(`/models/${encodeURIComponent(id.value)}`, payload)
    if (typeof data?.draft_revision === 'number') draftRevision.value = data.draft_revision
    if (data && typeof data === 'object') model.value = { ...model.value, ...data, nodes: undefined, edges: undefined }
    dirty.value = false
    resetMoveHistory()
    ElMessage.success(`草稿已保存`)
  } catch (e) {
    // 保存门禁（契约 §9.31）：后端把缺/重的节点放在 data 里点名，页面必须让人看到
    // 具体缺哪类、哪个节点，而不是只说“参数错误”；内部结构（data.nodes）不回显。
    const d = e && e.data
    const bits = []
    if (d && Array.isArray(d.missing) && d.missing.length) bits.push(`缺少：${d.missing.join('、')}`)
    if (d && d.duplicate && typeof d.duplicate === 'object') {
      for (const [kind, ids] of Object.entries(d.duplicate)) {
        if (Array.isArray(ids) && ids.length) bits.push(`重复${kind}：${ids.join('、')}`)
      }
    }
    if (d && Array.isArray(d.nodes) && d.nodes.length) {
      bits.push(`问题节点：${d.nodes.slice(0, 6).map((x) => `${x.id}(${x.type}:${x.problem})`).join('；')}`)
    }
    const base = errInfo(e)
    error.value = bits.length
      ? { ...base, message: `${base.message}（${bits.join('；')}）` }
      : base
    // 400（common.bad_param 等）必须把后端 message 直接 toast：否则用户只看到红条，不知哪条不合契约
    if (e && e.status === 400) ElMessage.error(base.message || '保存被拒绝（400）')
  } finally {
    saving.value = false
  }
}

// 发布入口：先在本地预检；不过就把第一个问题节点选中、让画布上方的清单说话，
// 不打开对话框、不发请求（服务端仍会再校验一次）。
async function openPublish() {
  const problems = publishProblems.value
  if (problems.length) {
    const bad = publishProblemNodeId.value
    if (bad) selectedId.value = bad
    publishError.value = null
    ElMessage.warning(`画布还有 ${problems.length} 处问题，先改再发布`)
    return
  }
  // 发布冻结的是服务端已保存的草稿：本地还有未保存修改就必须先存，
  // 否则发布出来的不是屏幕上这份（F19）。存不成（形状问题/409）就停在原地并显示错误。
  if (dirty.value) {
    await saveDraft()
    if (dirty.value) return
  }
  publishError.value = null
  publishOpen.value = true
}

async function doPublish() {
  // 二次预检：对话框打开期间画布可能被改过
  const problems = publishProblems.value
  if (problems.length) {
    const bad = publishProblemNodeId.value
    if (bad) selectedId.value = bad
    publishOpen.value = false
    ElMessage.warning(`画布还有 ${problems.length} 处问题，先改再发布`)
    return
  }
  // 对话框打开期间又改过画布：同样先存再发，否则发布的仍是旧草稿（F19）
  if (dirty.value) {
    await saveDraft()
    if (dirty.value) {
      publishOpen.value = false
      return
    }
  }
  publishing.value = true
  publishError.value = null
  try {
    const res = await api.action(`/models/${encodeURIComponent(id.value)}/publish`, {
      expected_draft_revision: draftRevision.value,
      note: publishNote.value.trim() || undefined,
    })
    publishOpen.value = false
    publishNote.value = ''
    ElMessage.success(res?.message || `已受理构建 ${res?.version || ''}`)
    notice.value = {
      message: `已受理，构建结果见版本历史。`,
    }
    loadVersions()
  } catch (e) {
    publishError.value = errInfo(e)
  } finally {
    publishing.value = false
  }
}

async function loadVersions() {
  versionsLoading.value = true
  versionsError.value = null
  try {
    versions.value = arrayOf(await api.get(`/models/${encodeURIComponent(id.value)}/versions`))
  } catch (e) {
    versionsError.value = errInfo(e)
    versions.value = []
  } finally {
    versionsLoading.value = false
  }
}

// ── 发布门禁：构建完成只是「构建完成」，真正上线要依次过 灰度受理 → 人工确认 → 切线上指针 ──
const PHASE_TEXT = {
  building: '构建中',
  awaiting_grayscale: '待受理灰度',
  grayscale: '灰度中',
  awaiting_confirmation: '待人工确认',
  ready: '待上线',
  completed: '已上线',
  failed: '未通过',
  unknown: '待对账',
}

function phaseText(p) {
  if (!p) return '—'
  return PHASE_TEXT[p] || '状态待确认'
}

function snapshotKindText(kind) {
  if (kind === 'build_snapshot') return '构建快照'
  if (kind === 'published') return '发布快照'
  return '—'
}

function changeText(c) {
  if (c === 'added') return '新增'
  if (c === 'removed') return '删除'
  if (c === 'changed') return '变更'
  return '—'
}

function shortId(v) {
  if (!v) return '—'
  if (typeof v === 'object') return shortId(v.snapshot_id || v.id || v.version || '')
  const s = String(v)
  return s.length > 12 ? `${s.slice(0, 12)}…` : s
}

// 客户可见文案：只说「为什么 + 怎么办」，不出现错误码、字段名与状态机英文值
function gateErrorHint(err, fallback) {
  const code = err?.err || ''
  if (code === 'model.version_conflict') return '期间有人改过，请复核后重试。'
  if (code === 'publication.gate_not_ready') {
    return '前置项未满足，按清单补齐后重试。'
  }
  if (code === 'publication.not_reconcilable') {
    return '正在对账，请联系发布管理员。'
  }
  if (code === 'model.restore_unavailable') {
    return '该版本无快照，换一个再试。'
  }
  return fallback
}

const releaseOpen = ref(false)
const releaseRow = ref(null)
const releaseOp = ref(null)
const releaseLoading = ref(false)
const releaseBusy = ref(false)
const releaseError = ref(null)
const grayscaleLimit = ref(1)
const approveNote = ref('')

const releasePhase = computed(() => String(releaseOp.value?.phase || ''))
const needGrayscale = computed(
  () => releasePhase.value === 'building' || releasePhase.value === 'awaiting_grayscale',
)
const needApprove = computed(
  () => releasePhase.value === 'grayscale' || releasePhase.value === 'awaiting_confirmation',
)
const needPromote = computed(() => releasePhase.value === 'ready')
const phaseHint = computed(() => {
  const p = releasePhase.value
  if (p === 'completed') return '已上线。'
  if (p === 'failed') return '发布失败，请重新发布。'
  if (p === 'unknown') return '进度异常，请联系管理员。'
  if (p === 'building') return '构建中，稍后再受理灰度。'
  return '暂无下一步，点「重新读取进度」。'
})
const releaseErrorHint = computed(() => {
  if (releaseError.value?.err === 'local.no_operation') {
    return '这个版本没有发布记录，换一个再试。'
  }
  return gateErrorHint(
    releaseError.value,
    '没生效，点「重新读取进度」重试。',
  )
})

async function loadRelease() {
  const row = releaseRow.value
  releaseError.value = null
  releaseOp.value = null
  if (!row) return
  if (!row.operation_id) {
    releaseError.value = { err: 'local.no_operation', message: '这个版本没有可跟进的发布记录。' }
    return
  }
  releaseLoading.value = true
  try {
    releaseOp.value = await getPublicationOperation(row.operation_id)
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseLoading.value = false
  }
}

async function openRelease(row) {
  releaseRow.value = row || null
  grayscaleLimit.value = 1
  approveNote.value = ''
  releaseOpen.value = true
  await loadRelease()
}

async function doGrayscale() {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    await grayscaleModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
      block_limit: grayscaleLimit.value,
    })
    ElMessage.success('已受理灰度，发布进入灰度阶段')
    await loadRelease()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

async function doApprove(decision) {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    await approveModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
      decision,
      note: approveNote.value.trim() || undefined,
    })
    approveNote.value = ''
    ElMessage.success(decision === 'approve' ? '已确认，可以上线' : '已驳回')
    await loadRelease()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

async function doPromote() {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    const res = await promoteModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
    })
    releaseOpen.value = false
    ElMessage.success(`已上线，线上为 ${res?.current_version || row.version}`)
    await loadAll()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

// ── 回滚：把历史版本的冻结快照恢复成一份新草稿，不动线上指针 ──
const rollbackOpen = ref(false)
const rollbackRow = ref(null)
const rollbackReason = ref('')
const rollbackBusy = ref(false)
const rollbackError = ref(null)
const rollbackErrorHint = computed(() =>
  gateErrorHint(
    rollbackError.value,
    '回滚没生效，请稍后重试。',
  ),
)

function openRollback(row) {
  rollbackRow.value = row || null
  rollbackReason.value = ''
  rollbackError.value = null
  rollbackOpen.value = true
}

async function doRollback() {
  const row = rollbackRow.value
  if (!row) return
  rollbackError.value = null
  if (!rollbackReason.value.trim()) {
    rollbackError.value = { message: '请写回滚原因。' }
    return
  }
  if (!row.operation_id) {
    rollbackError.value = { message: '该版本没有发布记录，不能回滚。' }
    return
  }
  rollbackBusy.value = true
  try {
    const op = await getPublicationOperation(row.operation_id)
    const res = await rollbackModelVersion(id.value, row.version, {
      operation_id: row.operation_id,
      expected_state_revision: op?.state_revision,
      expected_draft_revision: draftRevision.value,
      target_version: row.version,
      reason: rollbackReason.value.trim(),
    })
    rollbackOpen.value = false
    ElMessage.success(`已回滚，草稿为第 ${res?.new_draft_revision ?? '—'} 版`)
    await loadAll()
    loadVersions()
  } catch (e) {
    rollbackError.value = errInfo(e)
  } finally {
    rollbackBusy.value = false
  }
}

// ── 快照历史：构建成功冻结的构建快照 + 真正上线过的发布快照，可看详情、可两份对比 ──
const historyOpen = ref(false)
const historyRows = ref([])
const historyTotal = ref(0)
const historyPage = ref(1)
const historySize = 20
const historyLoading = ref(false)
const historyError = ref(null)
const historyPicked = ref([])
const historyTable = ref(null)
const diffResult = ref(null)
const snapshotDetail = ref(null)

const historyPages = computed(() => Math.max(1, Math.ceil((historyTotal.value || 0) / historySize)))

async function loadHistory(page = 1) {
  historyLoading.value = true
  historyError.value = null
  try {
    const data = await listModelHistory(id.value, { page, size: historySize })
    const items = Array.isArray(data?.items) ? data.items : []
    historyRows.value = items
    historyTotal.value = typeof data?.total === 'number' ? data.total : items.length
    historyPage.value = page
    historyPicked.value = []
    diffResult.value = null
  } catch (e) {
    historyError.value = errInfo(e)
    historyRows.value = []
    historyTotal.value = 0
  } finally {
    historyLoading.value = false
  }
}

function openHistory() {
  historyOpen.value = true
  historyPicked.value = []
  diffResult.value = null
  snapshotDetail.value = null
  loadHistory(1)
}

function onHistorySelect(rows) {
  historyPicked.value = Array.isArray(rows) ? rows : []
}

function openDiff(row) {
  if (!row) return
  const table = historyTable.value
  const picked = historyPicked.value
  const already = picked.some((r) => r.snapshot_id === row.snapshot_id)
  if (already) {
    table?.toggleRowSelection(row, false)
    return
  }
  if (picked.length >= 2) {
    picked.forEach((r) => table?.toggleRowSelection(r, false))
    historyPicked.value = []
  }
  table?.toggleRowSelection(row, true)
  if (!historyPicked.value.some((r) => r.snapshot_id === row.snapshot_id)) {
    historyPicked.value = [...historyPicked.value, row]
  }
}

async function comparePicked() {
  if (historyPicked.value.length !== 2) return
  const ordered = [...historyPicked.value].sort((a, b) =>
    String(a.created_at || '').localeCompare(String(b.created_at || '')),
  )
  const [from, to] = ordered
  historyLoading.value = true
  historyError.value = null
  try {
    diffResult.value = await diffModelHistory(id.value, from.snapshot_id, to.snapshot_id)
  } catch (e) {
    historyError.value = errInfo(e)
    diffResult.value = null
  } finally {
    historyLoading.value = false
  }
}

async function showSnapshot(row) {
  if (!row) return
  historyLoading.value = true
  historyError.value = null
  try {
    snapshotDetail.value = await getModelHistorySnapshot(id.value, row.snapshot_id)
  } catch (e) {
    historyError.value = errInfo(e)
    snapshotDetail.value = null
  } finally {
    historyLoading.value = false
  }
}


// 默认值在面板里是文本，落盘必须按契约 :914 的显式形状：
//   {present:false} 或 {present:true,value:<符合声明类型的 JSON 值>}。
// 读回时把 value 摊平成可编辑文本；{present:false} 与缺省都显示为空。
function defaultToText(def) {
  if (def == null) return ''
  if (typeof def === 'object' && !Array.isArray(def)) {
    if (def.present !== true) return ''
    const value = def.value
    if (value == null) return 'null'
    return typeof value === 'object' ? JSON.stringify(value) : String(value)
  }
  // 历史写法（裸值）：原样显示，保存时按声明类型转成 {present:true,value}。
  return String(def)
}

// 整数/布尔/列表/对象在面板里也要按类型还原，不能把文本原样塞进 value。
function parseDefaultValue(text, type) {
  const raw = String(text ?? '').trim()
  if (!raw) return { present: false }
  const kind = String(type || '').trim().toLowerCase()
  if (raw === 'null') return { present: true, value: null }
  if (kind === 'int' || kind === 'integer' || kind === 'bigint' || kind === 'smallint') {
    if (!/^-?\d+$/.test(raw)) return { present: true, problem: '整数默认值只能写整数（例如 5），不能带小数点或引号。' }
    return { present: true, value: Number(raw) }
  }
  if (kind === 'float' || kind === 'double' || kind === 'number' || kind === 'numeric') {
    const num = Number(raw)
    if (!Number.isFinite(num)) return { present: true, problem: '浮点默认值必须是数字（例如 1.5）。' }
    return { present: true, value: num }
  }
  if (kind === 'bool' || kind === 'boolean') {
    if (raw !== 'true' && raw !== 'false') return { present: true, problem: '布尔默认值只能写 true 或 false。' }
    return { present: true, value: raw === 'true' }
  }
  if (kind === 'list' || kind === 'array' || kind === 'object' || kind === 'json' || kind === 'map') {
    try {
      return { present: true, value: JSON.parse(raw) }
    } catch (e) {
      return { present: true, problem: '列表/对象默认值必须是合法 JSON。' }
    }
  }
  // 文本 / 定精度十进制 / 日期 / 日期时间按文本原样提交，服务端沿 C.4 codec 校验规范形式。
  return { present: true, value: raw }
}

// ── 右侧面板：按节点类型把 spec 读进可编辑副本 ────────────────────────────
// ── I/O 开放合同（架构 §4.2.1 / dfc/services/model/io_tree.py）────────────
// 输入/输出节点的 spec 只认 structure + mapping；旧的 spec.fields 服务端一律 400
// （「节点的『fields』已不支持，请按 structure/mapping 开放合同重建」）。
const IO_TREE_VERSION = 'dfc-io-tree-v1'
const IO_SCALAR_KINDS = ['string', 'int', 'float', 'decimal', 'bool', 'date', 'datetime']

function ioTypeOf(value) {
  const t = String(value || '').trim()
  return IO_SCALAR_KINDS.includes(t) ? t : 'string'
}

// 行是不是容器：对象组 / 列表（结构树里只有标量才是「字段」）
function isIoComplex(row) {
  if (!row) return false
  if (row.kind === 'group' || row.kind === 'list') return true
  return Array.isArray(row.children) && row.children.length > 0
}

// 面板行 → 合同类型节点（object 的 children / list 的 element）
function rowToIoNode(row) {
  if (isIoComplex(row)) {
    const kids = (Array.isArray(row.children) ? row.children : [])
      .filter((c) => c && String(c.name || '').trim())
      .map((c) => ({ key: String(c.name).trim(), node: rowToIoNode(c) }))
    if (row.kind === 'list') {
      return {
        type: 'list',
        mode: 'sequence',
        element: kids.length ? { type: 'object', children: kids } : { type: 'string' },
      }
    }
    return { type: 'object', children: kids }
  }
  return { type: ioTypeOf(row.type), nullable: row.nullable !== false }
}

// 面板行 → { structure, mapping }。全标量走 table 分支（mapping 固定 many + 下标路径）；
// 有嵌套走 json 分支（object 根，按 key 路径绑定；list 元素不按下标绑定）。
// 返回 null 表示没有可写的字段：调用方整体不写，保持草稿口径。
function rowsToIo(rows) {
  const named = (rows || []).filter((r) => r && String(r.name || '').trim())
  if (!named.length) return null
  if (named.every((r) => !isIoComplex(r))) {
    return {
      structure: {
        version: IO_TREE_VERSION,
        kind: 'table',
        fields: named.map((r) => {
          const f = { name: String(r.name).trim(), type: ioTypeOf(r.type), nullable: r.nullable !== false }
          const biz = String(r.business_name || '').trim()
          if (biz) f.business_name = biz
          return f
        }),
      },
      mapping: {
        cardinality: 'many',
        record_path: [],
        bindings: named.map((r, i) => ({ column: String(r.name).trim(), path: [{ index: i }] })),
      },
    }
  }
  const bindings = []
  const collect = (row, path) => {
    if (isIoComplex(row)) {
      if (row.kind === 'list') return
      for (const c of Array.isArray(row.children) ? row.children : []) {
        const name = String((c && c.name) || '').trim()
        if (name) collect(c, path.concat([{ key: name }]))
      }
      return
    }
    // 列名必须全局唯一：不同分支下的同名字段（如 user.contact.email 与
    // addr.contact.email）若都用叶子名，后端会判「同列两条来源」整次保存 400。
    // 用点分路径做内部列名，既唯一又能看出结构位置。
    const column = path.map((p) => String(p.key || '')).filter(Boolean).join('.')
    bindings.push({ column: column || String(row.name).trim(), path })
  }
  for (const r of named) collect(r, [{ key: String(r.name).trim() }])
  if (!bindings.length) return null
  return {
    structure: {
      version: IO_TREE_VERSION,
      kind: 'json',
      root: {
        type: 'object',
        children: named.map((r) => ({ key: String(r.name).trim(), node: rowToIoNode(r) })),
      },
    },
    mapping: { cardinality: 'one', record_path: [], bindings },
  }
}

// 面板行的统一形状：读 structure 与读 spec.fields 共用，模板只认这一份键集
function panelRow(extra) {
  const e = extra || {}
  return {
    key: nextNodeKey(),
    name: String(e.name || ''),
    type: e.type == null ? '' : String(e.type),
    expr: '', clean: '', cleanPattern: '', cleanReplacement: '', cleanTo: '', note: '',
    business_name: String(e.business_name || ''),
    sample: '', nullable: e.nullable !== false,
    key: false, index: false, default: '',
    kind: String(e.kind || 'field'),
    children: Array.isArray(e.children) ? e.children : [],
    raw: {},
  }
}

function ioNodeToRow(node, name) {
  const base = panelRow({ name })
  if (!node || typeof node !== 'object') return base
  if (node.type === 'object') {
    base.kind = 'group'
    base.children = (Array.isArray(node.children) ? node.children : [])
      .map((c) => ioNodeToRow(c && c.node, String((c && c.key) || '')))
    return base
  }
  if (node.type === 'list') {
    base.kind = 'list'
    base.type = 'list'
    const el = node.mode === 'sequence' ? node.element : null
    base.children = (el && el.type === 'object' && Array.isArray(el.children) ? el.children : [])
      .map((c) => ioNodeToRow(c && c.node, String((c && c.key) || '')))
    return base
  }
  base.type = String(node.type || '')
  base.nullable = node.nullable !== false
  return base
}

// structure → 面板行；不是 table/json 两种已知形状时返回 null（走旧 spec.fields 读法）
function ioStructureToRows(structure) {
  if (!structure || typeof structure !== 'object') return null
  const kind = String(structure.kind || '')
  if (kind === 'table' && Array.isArray(structure.fields)) {
    return structure.fields
      .filter((f) => f && typeof f === 'object')
      .map((f) => panelRow({ name: f.name, type: f.type, nullable: f.nullable, business_name: f.business_name }))
  }
  if (kind === 'json' && structure.root && structure.root.type === 'object') {
    return (Array.isArray(structure.root.children) ? structure.root.children : [])
      .map((c) => ioNodeToRow(c && c.node, String((c && c.key) || '')))
  }
  return null
}

// 输出节点勾选子集：写 table 分支（列顺序就是候选池顺序，下标即来源位置）
function writeIoColumns(spec, cols) {
  const named = (cols || []).filter((c) => c && String(c.name || '').trim())
  if (!named.length) {
    delete spec.structure
    delete spec.mapping
  } else {
    spec.structure = {
      version: IO_TREE_VERSION,
      kind: 'table',
      fields: named.map((c) => ({
        name: String(c.name).trim(),
        type: ioTypeOf(c.type),
        nullable: c.nullable !== false,
      })),
    }
    spec.mapping = {
      cardinality: 'many',
      record_path: [],
      bindings: named.map((c, i) => ({ column: String(c.name).trim(), path: [{ index: i }] })),
    }
  }
  delete spec.fields
}

function readSpecFields(spec) {
  // 新合同优先：structure 是权威结构，spec.fields 只在旧模型里兜底
  const ioRows = ioStructureToRows(spec && spec.structure)
  if (ioRows) return ioRows
  const raw = Array.isArray(spec?.fields)
    ? spec.fields
    : Array.isArray(spec?.fields?.fields)
      ? spec.fields.fields
      // 虚拟表的历史/现行载体重在 spec.columns（后端 vtable 闭集只认 columns）
      : Array.isArray(spec?.columns)
        ? spec.columns
        : []
  return raw
    .filter((f) => f && typeof f === 'object' && !Array.isArray(f))
    .map((f) => ({
      // 顶层字段也要有稳定 key：结构树画布用它建父子边、模板用它作 v-for key。
      // 缺 key 时边会被归到同一个节点、节点层还会出现重复 key 重影（用户 00:19 截图）。
      key: nextNodeKey(),
      name: String(f.name || ''),
      // 类型原样读回：不是七类标量的值也不改写成某一类，保存时照原值带回去。
      type: f.type == null ? '' : String(f.type),
      expr: f.expr == null ? '' : String(f.expr),
      clean: f.clean == null ? '' : String(f.clean),
      // 字段级清洗参数：正则替换的 pattern/replacement、类型转换的目标类型（spec.cleaning 为权威来源）
      cleanPattern: f.clean_arg && f.clean_arg.pattern != null ? String(f.clean_arg.pattern) : '',
      cleanReplacement: f.clean_arg && f.clean_arg.replacement != null ? String(f.clean_arg.replacement) : '',
      cleanTo: f.clean_arg && f.clean_arg.to != null ? String(f.clean_arg.to) : '',
      // 说明：纯前端可读文案，落在 spec.fields[].note
      note: f.note == null ? '' : String(f.note),
      // §4.3.1 的字段属性：业务名称/可空性/业务主键/关联索引/默认值。
      // 业务主键、关联索引本期保留不消费，但面板要能写；默认值同理。
      business_name: f.business_name == null ? '' : String(f.business_name),
      // 字段样例：纯说明属性（spec.fields[].sample），空值不落键
      sample: f.sample == null ? '' : String(f.sample),
      nullable: f.nullable !== false,
      key: f.key === true,
      index: f.index === true,
      default: defaultToText(f.default),
      // 输入结构树：递归子结构（对象=组、列表=按序元素、标量=字段）。没有 children 的仍是标量字段。
      kind: String(f.kind || (Array.isArray(f.children) && f.children.length ? (String(f.type || '').toLowerCase() === 'list' ? 'list' : 'group') : 'field')),
      children: fromSpecNodes(f.children),
      // 原始字段的浅拷贝：面板没暴露的属性（nullable / optional / default / source /
      // key / index / 业务名称……）全靠它原样带回，否则保存一次就被抹掉。
      raw: { ...f },
    }))
}

function readSpecBranches(spec) {
  const raw = Array.isArray(spec?.branches) ? spec.branches : []
  return raw
    .map((b) => {
      if (typeof b === 'string') return { name: b }
      if (b && typeof b === 'object') return { name: String(b.name || b.label || b.port || b.to || '') }
      return { name: '' }
    })
    .filter((b) => b.name)
}

// 字段级清洗规则（spec.cleaning）是权威存储：按列标识把清洗链读回面板。
// 服务端的权威形状是 { steps: [{ kind, pattern?, replacement?, to? }] }；面板用 cleanSteps 保存整条链，
// 只读旧的单步 { op, pattern, replacement, to } 会让 cleanSteps 恒为空，
// 于是 applyFields 认为「这列没配清洗」而 delete spec.cleaning，一次保存就抹掉已存链（F06）。
function applyCleaningFromSpec(spec) {
  const map = spec && spec.cleaning && typeof spec.cleaning === 'object' ? spec.cleaning : {}
  fieldRows.value = fieldRows.value.map((row) => {
    const hit = Object.prototype.hasOwnProperty.call(map, row.name) ? map[row.name] : null
    if (!hit || typeof hit !== 'object') return row
    const steps = Array.isArray(hit.steps)
      ? hit.steps
          .filter((st) => st && typeof st === 'object')
          .map((st) => ({
            kind: String(st.kind || st.op || ''),
            pattern: String(st.pattern || ''),
            replacement: String(st.replacement ?? ''),
            to: String(st.to || ''),
          }))
          .filter((st) => st.kind)
      : []
    // 旧单步形状（只有 op/pattern/replacement/to）也要还原成一条链，免得保存时被当成「没配」
    const legacy =
      steps.length || (hit.op == null && hit.pattern == null && hit.replacement == null && hit.to == null)
        ? steps
        : [
            {
              kind: String(hit.op || row.clean || ''),
              pattern: String(hit.pattern || ''),
              replacement: String(hit.replacement ?? ''),
              to: String(hit.to || ''),
            },
          ].filter((st) => st.kind)
    if (!legacy.length) return row
    const first = legacy[0]
    return {
      ...row,
      cleanSteps: legacy,
      clean: first.kind,
      cleanPattern: first.pattern,
      cleanReplacement: first.replacement,
      cleanTo: first.to,
    }
  })
}

// 虚拟表主键与索引：弹框交回唯一形状 wire（null = 省略 pk_index）。字段 key/index 只由组推导：
// 先按 projections 改 fieldRows，再让 applyFields 落 spec.columns，最后写 spec.pk_index
// （契约「组与字段投影」：布尔标记不表达组界，组与顺序才是权威）。
function applyPkIndexEdit(wire) {
  const node = selected.value
  if (!canWrite.value || !node || selType.value !== 'vtable') return
  const spec = specOf(node)
  const { key, index } = projectionSets(wire)
  for (const f of fieldRows.value) {
    const name = String(f.name || '')
    f.key = key.has(name)
    f.index = index.has(name)
  }
  applyFields()
  if (wire) spec.pk_index = wire
  else delete spec.pk_index
  dirty.value = true
  ElMessage.success(wire ? '主键与索引已写入草稿，点「保存草稿」落库' : '已清空主键与索引，点「保存草稿」落库')
}

// 测试样例（契约 :913：输入节点 spec 只存 fields / samples，样例行是「字段名→值」的对象）
// 只读 spec.samples；旧 test_data / transforms 一律不读（用户 2026-12-05：删全部旧兼容）
function syncTestData(spec) {
  const rows = (Array.isArray(spec?.samples) ? spec.samples : []).filter(
    (r) => r && typeof r === 'object' && !Array.isArray(r),
  )
  testDataRows.value = rows.slice(0, SAMPLE_MAX_ROWS)
  const cols = []
  for (const row of rows) {
    for (const key of Object.keys(row)) if (!cols.includes(key)) cols.push(key)
  }
  testDataColumns.value = cols
  testDataDraft.value = rows.length ? JSON.stringify(rows.slice(0, 20), null, 2) : ''
  testDataError.value = ''
}

// 节点来源：数据源/表的选择是面板状态（dsId/dsTable），不进 spec（输出节点的 spec 只有 fields/note）。
// 资源节点同样只认资源版本四键；虚拟表引用数据源走 vtableRef 弹窗。
function syncSource(spec, nodeType) {
  if (nodeType === 'resource') {
    // 数据源下拉只是本次面板的临时引导，不写进 spec
    resourceSourceKind.value = 'dict'
    dsId.value = ''
    dsTable.value = ''
  }
}

function syncPanelState() {
  const node = selected.value
  const spec = node && node.spec && typeof node.spec === 'object' ? node.spec : {}
  fieldRows.value = readSpecFields(spec)
  applyCleaningFromSpec(spec)
  branchPorts.value = readSpecBranches(spec)
  syncTestData(spec)
  // 输出节点的结构来源只是面板视图（spec 里不存来源）：spec.fields 是对候选结构的子集，
  // 下次打开时按当前候选池反推勾选状态，见 syncOutputPicked
  syncOutputPicked(spec)
  // 引用表结构是一次性挑选：换节点就重置，免得把上一张表的列带错节点
  dsId.value = ''
  dsOptions.value = []
  dsTable.value = ''
  dsTables.value = []
  dsColumns.value = []
  dsError.value = ''
  dsTablesError.value = ''
  dsTablesNotice.value = ''
  dsColumnsError.value = ''
  // 数据源来源的节点：把 spec.source 读回下拉，并补上表结构与列
  syncSource(spec, selType.value)
  // 用到数据源下拉的节点（输出 / 资源表 / 虚拟表引列）选中即拉清单，免得先点「刷新」才有选项
  if (!dsOptions.value.length && ['output', 'resource', 'vtable'].includes(selType.value)) {
    loadDatasourceOptions().then(() => {
      if (dsId.value) pickDatasource(dsId.value, dsTable.value)
    })
  } else if (dsId.value) {
    pickDatasource(dsId.value, dsTable.value)
  }
  // 资源节点只认资源表的不可变版本（契约 :916）：选中节点时把资源清单与已选版本的版本清单读回。
  loadResourceOptions()
  if (spec.resource_id) loadResourceVersions(spec.resource_id)
}

// ── 表达式函数清单（B5）──────────────────────────────────────────────
// 清单唯一来源是 web/src/canvas/exprFunctions.js（由后端 dfc/runtime/operators/exprfuncs/
// 注册表生成，零差异由 .tmp/verify/exprfuncs_parity.mjs 守护）。前端只展示与插入，不求值。
const exprFunctionCount = EXPR_FUNCTION_NAMES.length
const exprQuery = ref('')
const exprFocused = ref(false)
const exprCaret = ref({ index: -1, start: 0, end: 0 })
const exprInputRefs = new Map()

function setExprInputRef(index, el) {
  if (el) exprInputRefs.set(index, el)
  else exprInputRefs.delete(index)
}

// 光标前那个 $ 开头的词（含单独的 "$"），用于触发补全
function exprTokenAt(text, caret) {
  const before = String(text || '').slice(0, Math.max(0, caret))
  const hit = /\$[A-Za-z0-9_]*$/.exec(before)
  if (!hit) return null
  return { token: hit[0], start: before.length - hit[0].length }
}

const exprSuggest = computed(() => {
  if (!canWrite.value || !exprFocused.value) return []
  const index = exprCaret.value.index
  if (index < 0 || index >= fieldRows.value.length) return []
  const token = exprTokenAt(fieldRows.value[index].expr, exprCaret.value.start)
  if (!token) return []
  return findExprFunctions(token.token).slice(0, 8)
})

const exprGroupsFiltered = computed(() => {
  const query = String(exprQuery.value || '').trim().toLowerCase()
  if (!query) return EXPR_FUNCTION_GROUPS
  return EXPR_FUNCTION_GROUPS.map((group) => ({
    ...group,
    items: group.items.filter(
      (fn) => fn.name.toLowerCase().includes(query) || String(fn.doc || '').toLowerCase().includes(query),
    ),
  })).filter((group) => group.items.length > 0)
})

function onExprFocus(index, event) {
  exprFocused.value = true
  onExprCaret(index, event)
}

function onExprInput(index, value) {
  const caret = String(value || '').length
  exprCaret.value = { index, start: caret, end: caret }
  exprFocused.value = true
}

function onExprCaret(index, event) {
  const el = event?.target
  if (!el || typeof el.selectionStart !== 'number') return
  exprCaret.value = { index, start: el.selectionStart, end: el.selectionEnd }
}

function onExprBlur() {
  // 候选项是按钮，mousedown 先于 blur；延后收起，避免点不中
  window.setTimeout(() => {
    exprFocused.value = false
  }, 150)
}

const callEditor = ref({ visible: false, loading: false, error: '', name: '', spec: null, values: [], target: -1, targetName: '', nodeId: '', version: '' })
const callPreview = computed(() => {
  if (!callEditor.value.spec) return { source: '', error: '' }
  try { return { source: buildDcgCall(callEditor.value.name, callEditor.value.spec, callEditor.value.values), error: '' } }
  catch (e) { return { source: '', error: String(e?.message || e) } }
})
function callModeLabel(mode) {
  return { option: '声明选项', expression: 'DCG 表达式', text: '字符串字面量', json: 'JSON 字面量', source: '函数 / regex 源码' }[mode] || mode
}
function callOptionText(value) {
  try { return typedLiteral(value) } catch (e) { return String(e.message) }
}
function callArgumentHint(parameter, mode) {
  if (parameter.source_kind === 'function_literal') return 'function($value, $index) { $value }'
  if (parameter.source_kind === 'regex_literal') return '/pattern/imsx'
  return { expression: '$.field / 123 / null', text: '原样保留空格；允许空字符串', json: '"text" / 123 / true / null / [] / {}' }[mode] || ''
}
async function insertExprFunction(name, index) {
  if (!canWrite.value) return
  const target = Number.isInteger(index) && index >= 0 ? index : exprCaret.value.index
  if (target < 0 || target >= fieldRows.value.length) return
  const editor = { visible: true, loading: true, error: '', name: String(name || ''), spec: null, values: [], target, targetName: fieldRows.value[target].name, nodeId: selected.value?.id, version: '' }
  callEditor.value = editor
  exprFocused.value = false
  try {
    const detail = await api.get(`/operators/${encodeURIComponent(editor.name)}`)
    const spec = validateCallSpec(detail?.call_spec)
    if (spec.callable !== editor.name) throw new Error('call_spec callable mismatch')
    if (callEditor.value.name !== editor.name || callEditor.value.nodeId !== editor.nodeId) return
    callEditor.value.spec = spec
    callEditor.value.version = detail.version
    callEditor.value.values = spec.parameters.map((p) => p.variadic ? [] : initialArgument(p))
  } catch (e) { callEditor.value.error = String(e?.message || e) }
  finally { callEditor.value.loading = false }
}
function insertBuiltCall() {
  const editor = callEditor.value
  if (!callPreview.value.source || selected.value?.id !== editor.nodeId || fieldRows.value[editor.target]?.name !== editor.targetName) {
    editor.error = '目标字段已变化，请重新打开参数编辑器'
    return
  }
  insertExprSource(callPreview.value.source, editor.target)
  editor.visible = false
}
function insertExprSource(inserted, target) {
  if (!canWrite.value) return
  const row = fieldRows.value[target]
  const text = String(row.expr || '')
  const same = exprCaret.value.index === target
  const start = same ? Math.min(exprCaret.value.start, text.length) : text.length
  const end = same ? Math.min(Math.max(exprCaret.value.end, start), text.length) : text.length
  const token = exprTokenAt(text, start)
  const from = token ? token.start : start
  row.expr = `${text.slice(0, from)}${inserted}${text.slice(end)}`
  exprFocused.value = false
  applyFields()
  const caret = from + inserted.length
  nextTick(() => {
    const comp = exprInputRefs.get(target)
    if (comp) {
      if (typeof comp.focus === 'function') comp.focus()
      const native = comp.input
      if (native && typeof native.setSelectionRange === 'function') native.setSelectionRange(caret, caret)
    }
    exprCaret.value = { index: target, start: caret, end: caret }
  })
}

function applyFields() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  // 结构树的 path 是派生量（父.名 / 父[i]），写库前统一重算一遍
  recomputePaths(fieldRows.value)
  // 输入/输出节点只写开放合同（§4.2.1）：structure + mapping；旧 spec.fields 服务端拒收
  if (selType.value === 'input' || selType.value === 'output') {
    const io = rowsToIo(fieldRows.value)
    if (io) {
      spec.structure = io.structure
      spec.mapping = io.mapping
    } else {
      delete spec.structure
      delete spec.mapping
    }
    delete spec.fields
    delete spec.cleaning
    dirty.value = true
    return
  }
  const fields = fieldRows.value
    .map((f) => {
      const name = String(f.name || '').trim()
      if (!name) return null
      // 以读进来的原始字段为底，只覆盖面板上真正能被改的那几个键；
      // 其余键（nullable / optional / default / source / key / index / 业务名称……）原样带回。
      const base = f.raw && typeof f.raw === 'object' && !Array.isArray(f.raw) ? f.raw : {}
      const row = { ...base }
      row.name = name
      const type = String(f.type || '').trim()
      if (type) row.type = type
      const expr = String(f.expr || '').trim()
      const clean = String(f.clean || '').trim()
      // 表达式与清洗方式是面板自己的键：用户清空就删掉，不留空串。
      if (expr) row.expr = expr
      else delete row.expr
      if (clean) row.clean = clean
      else delete row.clean
      const businessName = String(f.business_name || '').trim()
      if (businessName) row.business_name = businessName
      else delete row.business_name
      // 字段样例：只作说明，清空即删键
      const sample = String(f.sample || '').trim()
      if (sample) row.sample = sample
      else delete row.sample
      // 可空性恒写：默认允许为空，这一条是执行期的兜底依据，不能靠「键缺失」表达
      row.nullable = f.nullable !== false
      // 业务主键 / 关联索引只在为真时落键（§4.3.1：本期保留、不消费）
      if (f.key === true) row.key = true
      else delete row.key
      if (f.index === true) row.index = true
      else delete row.index
      // 契约 :914：默认值只有 {present:false} 或 {present:true,value:<按声明类型的值>}，
      // 空输入表示「不设默认值」（省略该键），不能用空字符串表示未填写。
      const parsed = parseDefaultValue(f.default, type)
      if (!parsed.present) delete row.default
      else if (parsed.problem) {
        ElMessage.warning(parsed.problem)
        delete row.default
      } else row.default = { present: true, value: parsed.value }
      // 说明与清洗参数：清空即删键，不留空串
      const note = String(f.note || '').trim()
      if (note) row.note = note
      else delete row.note
      const cleanPattern = String(f.cleanPattern || '')
      const cleanReplacement = String(f.cleanReplacement ?? '')
      const cleanTo = String(f.cleanTo || '')
      if (clean === 'regex_replace' && cleanPattern) {
        row.clean_arg = { pattern: cleanPattern, replacement: cleanReplacement }
      } else if (clean === 'cast' && cleanTo) {
        row.clean_arg = { to: cleanTo }
      } else delete row.clean_arg
      // 输入结构树：子结构递归写回 children（空则删键，不留空数组）
      const kids = serializeTree(f.children)
      if (kids.length) row.children = kids
      else delete row.children
      if (f.kind === 'group' || f.kind === 'list') row.kind = f.kind
      else delete row.kind
      return row
    })
    .filter(Boolean)
  // 虚拟表的结构落 spec.columns（设计 §4.2 vtable 闭集），其它节点落 spec.fields
  if (selType.value === 'vtable') {
    if (fields.length) spec.columns = fields
    else delete spec.columns
    delete spec.fields
  } else if (fields.length) spec.fields = fields
  else delete spec.fields
  // spec.cleaning：字段级清洗规则的独立映射（列标识 → { op, pattern, replacement, to }），
  // 面板与 spec.fields[].clean 同步写；只留真正配了规则的列。
  const cleaning = {}
  for (const f of fieldRows.value) {
    const name = String(f.name || '').trim()
    const op = String(f.clean || '').trim()
    if (!name) continue
    const chain = Array.isArray(f.cleanSteps) ? f.cleanSteps.filter((st) => st && st.kind) : []
    if (!chain.length) continue
    cleaning[name] = {
      steps: chain.map((st) => {
        const step = { kind: st.kind }
        if (st.kind === 'regex_replace') {
          step.pattern = String(st.pattern || '')
          step.replacement = String(st.replacement ?? '')
        } else if (st.kind === 'cast') {
          step.to = String(st.to || '')
        }
        return step
      }),
    }
  }
  if (Object.keys(cleaning).length) spec.cleaning = cleaning
  else delete spec.cleaning
  dirty.value = true
}

// ── 输入节点：测试样例（spec.samples）──────────────────────────────────
// 解析粘贴/上传进来的 JSON：只收「对象数组」，行数上限 SAMPLE_MAX_ROWS
function parseSampleData(text) {
  const raw = String(text || '').trim()
  if (!raw) return { error: '还没有内容。' }
  if (raw.length > SAMPLE_MAX_BYTES) {
    return { error: `内容超过 ${Math.round(SAMPLE_MAX_BYTES / 1024)} KB，请先裁掉一部分。` }
  }
  let parsed
  try {
    parsed = JSON.parse(raw)
  } catch (e) {
    return { error: `不是合法 JSON：${e && e.message ? e.message : '解析失败'}` }
  }
  const rows = Array.isArray(parsed) ? parsed : parsed && typeof parsed === 'object' ? [parsed] : []
  const objects = rows.filter((r) => r && typeof r === 'object' && !Array.isArray(r))
  if (!objects.length) return { error: '需要对象数组，形如 [{"a":1},{"a":2}]。' }
  if (objects.length > SAMPLE_MAX_ROWS) {
    return { error: `最多 ${SAMPLE_MAX_ROWS} 行，现在有 ${objects.length} 行。` }
  }
  const cols = []
  for (const row of objects) {
    for (const key of Object.keys(row)) if (!cols.includes(key)) cols.push(key)
  }
  return { rows: objects, columns: cols }
}

function setTestDataRows(rows, columns) {
  testDataRows.value = rows
  testDataColumns.value = columns
  testDataDraft.value = rows.length ? JSON.stringify(rows.slice(0, 20), null, 2) : ''
}

// 粘贴 JSON → 校验后写进节点 spec.samples，并按第一条记录自动生成结构（用户 22:45 第 1 点）
async function applyTestDataDraft() {
  const node = selected.value
  if (!canWrite.value || !node) return
  if (!protocolReady.value) {
    testDataError.value = parseBlockedReason.value || '先在「参数配置」里选择解析协议。'
    testDataNotice.value = ''
    return
  }
  const parsed = parseSampleData(testDataDraft.value)
  if (parsed.error) {
    testDataError.value = parsed.error
    testDataNotice.value = ''
    return
  }
  testDataError.value = ''
  // 提示只报结果；行/列细节不在卡片上展示（用户 22:56 第 3 点删掉了「测试数据列」一行）
  testDataNotice.value = '已解析并保存'
  uploadedFile.value = null
  const spec = specOf(node)
  spec.samples = parsed.rows
  setTestDataRows(parsed.rows, parsed.columns)
  dirty.value = true
  ElMessage.success(`测试样例已保存到节点（${parsed.rows.length} 行）`)
  await autoBuildStructure('粘贴的样例')
}

async function clearTestData() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  delete spec.samples
  dirty.value = true
  setTestDataRows([], [])
  testDataError.value = ''
  testDataNotice.value = ''
  // 样例没了，上传回显的文件名也该消失（用户 18:25）
  uploadedFile.value = null
  resetSampleInput()
  // 样例没了，按样例推断出来的结构也不该留着：回到空根 $（用户 23:19）
  await resetStructureForClearedSample()
}

// 重置原生 file input：同一个文件连续选两次也能触发 change
function resetSampleInput() {
  const el = sampleFileInput.value
  if (el) el.value = ''
}

/** 切到「上传文件」时的解析门禁与打开文件框的条件（同一份判断，上传区提示也用它）。 */
function canOpenFilePicker() {
  return canWrite.value && protocolReady.value && sampleMode.value === 'file'
}

/**
 * 在「切到上传文件」这一次用户手势里立刻弹出系统文件框（用户 18:33）。
 * radio 的 @click 与分组 @change 会先后进来，用时间戳去重，保证一个手势只弹一次；
 * 只在用户点击时调用——页面初始化、路由切换都不会走到这里，所以不会自己弹。
 */
let pickerOpenedAt = 0
function requestFilePicker() {
  if (!canOpenFilePicker()) return
  const now = Date.now()
  if (now - pickerOpenedAt < 300) return
  pickerOpenedAt = now
  // nextTick 之后 v-if 里的 input 才存在；这次 click 仍落在用户激活窗口内，浏览器才允许弹框
  nextTick(() => {
    if (!canOpenFilePicker()) return
    const el = sampleFileInput.value
    if (el) el.click()
  })
}

/** 切换来源：切到上传文件就当场弹框，切回粘贴不弹。 */
function onSampleModeChange(value) {
  if (value !== 'file') return
  requestFilePicker()
}

// 放置区点击：能写才开文件框；协议没选/不支持时把原因直接写在上传区，不开框（用户 18:25）
function onDropzoneClick() {
  if (!canWrite.value) return
  if (!protocolReady.value) {
    testDataError.value = parseBlockedReason.value || '先在「参数配置」里选择解析协议。'
    testDataNotice.value = ''
    return
  }
  const el = sampleFileInput.value
  if (el) el.click()
}

// 拖进来的文件与 file input 走同一条路径（多文件按列表顺序体检，用户 22:45 第 2 点）
async function onSampleDrop(event) {
  if (!canWrite.value || !protocolReady.value) {
    onDropzoneClick()
    return
  }
  const files = event && event.dataTransfer ? event.dataTransfer.files : null
  if (files && files.length) await importSampleFiles(files)
}

// 文件名后的 ×：删掉刚上传的这个文件，样例一起清（它们就是这个文件解析出来的）
function dropUploadedFile() {
  if (!canWrite.value) return
  const hadSaved = testDataRows.value.length > 0
  uploadedFile.value = null
  resetSampleInput()
  if (hadSaved) clearTestData()
}

async function onSampleFile(event) {
  const input = event && event.target ? event.target : null
  const files = input && input.files ? Array.from(input.files) : []
  resetSampleInput()
  if (!files.length) return
  await importSampleFiles(files)
}

// 不限扩展名、也不在前端按大小拦截（用户 18:25）：行数/字节上限由 parseSampleData 判，
// 格式错误由同一个解析器报原因，不回显文件内容片段。
//
// 多文件（用户 22:45 第 1、2 点）：按列表顺序跳过 0 字节 / 读不到 / 解析失败 / 0 条的文件，
// 取第一个「解析成功且有数据」的文件，只用它的第一条记录生成结构；其余忽略并在卡片上注明取样来源。
// 全部不可用时给出具体原因，且不动已有结构。
async function importSampleFiles(fileList) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const files = Array.from(fileList || []).filter(Boolean)
  if (!files.length) return
  if (!protocolReady.value) {
    uploadedFile.value = { name: files[0].name, ok: false, message: parseBlockedReason.value || '先在「参数配置」里选择解析协议。' }
    return
  }
  sampleImporting.value = true
  try {
    const picked = await firstUsableSample(files)
    if (!picked.file) {
      uploadedFile.value = { name: files.map((f) => f.name).join('、'), ok: false, message: picked.reason }
      testDataError.value = ''
      testDataNotice.value = ''
      return
    }
    await applySingleSample(picked.file, picked.parsed, picked.skipped, files.length)
  } finally {
    sampleImporting.value = false
  }
}

/** 逐个体检，返回第一个可用文件；跳过的原因留到「全都不可用」时一句话说明。 */
async function firstUsableSample(files) {
  const skipped = []
  for (const file of files) {
    if (!Number(file.size)) {
      skipped.push(`${file.name}（空文件）`)
      continue
    }
    let text = ''
    try {
      text = await file.text()
    } catch (e) {
      skipped.push(`${file.name}（读不到内容）`)
      continue
    }
    const parsed = parseSampleData(text)
    if (parsed.error) {
      skipped.push(`${file.name}（${parsed.error}）`)
      continue
    }
    if (!parsed.rows.length) {
      skipped.push(`${file.name}（0 条记录）`)
      continue
    }
    return { file, parsed, skipped }
  }
  const head = files.length === 1 ? '这个文件不能用来生成结构' : `${files.length} 个文件都不能用来生成结构`
  return { file: null, skipped, reason: `${head}：${skipped.join('；')}` }
}

/** 取样文件落地：样例入库 + 自动生成结构（不再需要手动点按钮）。 */
async function applySingleSample(file, parsed, skipped, total) {
  const node = selected.value
  if (!node) return
  const sample = parsed.rows[0]
  if (!sample || typeof sample !== 'object' || Array.isArray(sample)) {
    // 结构不支持：第一条记录不是对象，保留原结构（用户 22:45 第 1 点）
    uploadedFile.value = { name: file.name, ok: false, message: '结构不支持：第一条记录不是对象，无法推断字段。' }
    return
  }
  uploadedFile.value = { name: file.name, ok: true, message: '已解析并保存' }
  const spec = specOf(node)
  spec.samples = parsed.rows
  setTestDataRows(parsed.rows, parsed.columns)
  dirty.value = true
  testDataError.value = ''
  testDataNotice.value = ''
  const ignored = total > 1 ? `（另有 ${total - 1} 个文件已忽略）` : ''
  const skipNote = skipped && skipped.length ? `；跳过 ${skipped.join('；')}` : ''
  await autoBuildStructure(file.name, ignored + skipNote)
}

/**
 * 样例被清空/删除后，结构回到空根 $（用户 23:19）。
 * 手动改过树时先确认，沿用「重新导入=重建」的确认语义；取消则保留现有结构。
 */
async function resetStructureForClearedSample() {
  if (!canWrite.value || !selected.value) return
  if (!fieldRows.value.length) {
    applyFields()
    return
  }
  if (treeDirty.value) {
    try {
      await ElMessageBox.confirm(
        '样例已删除，按样例生成的结构也会一起清空。这张结构你可能手动改过。',
        '清空输入结构？',
        { type: 'warning', confirmButtonText: '清空结构', cancelButtonText: '保留现在的结构' }
      )
    } catch (e) {
      return
    }
  }
  fieldRows.value.splice(0, fieldRows.value.length)
  recomputePaths(fieldRows.value)
  // 结构与样例同源：立刻写回 spec.fields，画布卡片/面板/抽屉三处同时失效重算
  applyFields()
  treeDirty.value = false
}

/**
 * 导入成功后自动推断结构（用户 22:45 第 1 点：去掉「按第一条样例推断」按钮）。
 * 用户手动改过树后再次导入要先确认重建；取消则保留现有结构（第 4 点）。仅切换预览不会走到这里。
 */
async function autoBuildStructure(source, note = '') {
  if (!canWrite.value || !selected.value) return
  const sample = firstSample.value
  if (!sample || typeof sample !== 'object' || Array.isArray(sample)) return
  if (treeDirty.value && fieldRows.value.length) {
    try {
      await ElMessageBox.confirm(
        '这张结构按上一条样例生成后你可能手动改过。重新导入会按新样例重建结构，覆盖这些改动。',
        '重建输入结构？',
        { type: 'warning', confirmButtonText: '重建结构', cancelButtonText: '保留现在的结构' }
      )
    } catch (e) {
      return
    }
  }
  const fresh = buildFromSample(sample)
  fieldRows.value.splice(0, fieldRows.value.length, ...fresh)
  recomputePaths(fieldRows.value)
  applyFields()
  treeDirty.value = false
  ElMessage.success(`已按第一条样例生成 ${countNodes(fresh)} 个节点${note}`)
}

// 用测试数据的列当输入结构（字段清单）
function fieldsFromTestData() {
  if (!canWrite.value || !testDataColumns.value.length) return
  const existing = new Set(fieldRows.value.map((f) => String(f.name || '').trim()).filter(Boolean))
  for (const name of testDataColumns.value) {
    if (existing.has(name)) continue
    fieldRows.value.push({
      name,
      type: 'string',
      expr: '',
      clean: '',
      cleanPattern: '',
      cleanReplacement: '',
      cleanTo: '',
      note: '',
      business_name: '',
      nullable: true,
      key: false,
      index: false,
      default: '',
      raw: null,
    })
  }
  applyFields()
}


// ── 资源节点的来源选择（只认资源表的不可变版本）────────────────────────
// 契约 :916：spec 只保存 {resource_id, resource_version_id, sha256, alias}；
// 数据源表必须先物化成资源，前端不再写 datasource_id / datasource_table / resource_kind。
const resourceOptions = ref([])
const resourceLoading = ref(false)
const resourceError = ref('')
// 「清单是空的」不是错误，用中性提示；加载失败才走 resourceError。
const resourceNotice = ref('')
const resourceVersions = ref([])
const resourceVersionsLoading = ref(false)
const resourceVersionsError = ref('')
// 选中资源版本后能读到的列名（版本行若没带列，就退回数据源列/手填）
const resourceColumns = ref([])

async function loadResourceOptions() {
  if (!canWrite.value || resourceOptions.value.length) return
  resourceLoading.value = true
  resourceError.value = ''
  try {
    // /resources 是分页对象（{items,total}），不是裸数组。
    const data = await api.get('/resources', { query: { size: 200 } })
    const rows = arrayOf(data?.items ?? data)
    resourceOptions.value = rows
      .map((r) => ({
        id: String(r?.id || ''),
        label: String(r?.name || r?.id || ''),
        version_id: String(r?.current_version_id || ''),
      }))
      .filter((r) => r.id)
    resourceNotice.value = resourceOptions.value.length ? '' : '数据字典里还没有可引用的资源表。'
  } catch (e) {
    resourceOptions.value = []
    resourceError.value = `没能读到资源表清单：${errInfo(e).message}`
  } finally {
    resourceLoading.value = false
  }
}

async function loadResourceVersions(resourceId) {
  const rid = String(resourceId || '').trim()
  resourceVersions.value = []
  resourceVersionsError.value = ''
  if (!rid) return
  resourceVersionsLoading.value = true
  try {
    // 版本清单是分页对象（{items,total}），不是裸数组。
    const data = await api.get(`/resources/${encodeURIComponent(rid)}/versions`, { query: { size: 200 } })
    const rows = arrayOf(data?.items ?? data)
    resourceVersions.value = rows
      .map((v) => {
        // 后端 GET /resources/{rid}/versions 的每项键是 resource_version_id（没有 id）：
        // 读 v.id 会让每行都被下面的 .filter 丢掉，页面永远显示“还没有可引用的版本”（F04）
        const id = String(v?.resource_version_id || '')
        const no = v?.version_no ?? ''
        const sha256 = String(v?.sha256 || '')
        // 列表上只露前 8 位便于辨认，spec 里要落整段摘要（契约 :919）
        const sha = sha256.slice(0, 8)
        const label = [no ? `第 ${no} 版` : id, sha ? `· ${sha}` : ''].filter(Boolean).join(' ')
        return { id, label: label || id, sha256 }
      })
      .filter((v) => v.id)
    if (!resourceVersions.value.length) resourceVersionsError.value = '这张资源表还没有可引用的版本。'
  } catch (e) {
    resourceVersionsError.value = `没能读到资源版本：${errInfo(e).message}`
  } finally {
    resourceVersionsLoading.value = false
  }
}

function applyResourcePick(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const rid = String(value || '').trim()
  delete spec.resource_kind
  delete spec.datasource_id
  delete spec.datasource_table
  delete spec.resource_version
  delete spec.sha256
  if (rid) {
    spec.resource_id = rid
    // 换了资源就必须重选版本：上一个版本属于别的资源，不能沿用。
    delete spec.resource_version_id
    loadResourceVersions(rid)
  } else {
    delete spec.resource_id
    delete spec.resource_version_id
    resourceVersions.value = []
    resourceVersionsError.value = ''
  }
  dirty.value = true
}

function applyResourceVersion(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const vid = String(value || '').trim()
  if (vid) spec.resource_version_id = vid
  else delete spec.resource_version_id
  // 契约 :919：摘要随版本一起带（服务端比对后落权威值）；没带摘要保存会被拒，
  // 所以这里不能「删掉等后端补」。
  const picked = resourceVersions.value.find((v) => v.id === vid)
  if (vid && picked && picked.sha256) spec.sha256 = picked.sha256
  else delete spec.sha256
  dirty.value = true
}

function applyBranches() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const ports = branchPorts.value.map((p) => String(p.name || '').trim()).filter(Boolean)
  if (ports.length) spec.branches = ports.map((name) => ({ name }))
  else delete spec.branches
  dirty.value = true
}

function addBranchPort() {
  if (!canWrite.value || !selected.value) return
  branchPorts.value.push({ name: '' })
}

function removeBranchPort(index) {
  if (!canWrite.value || !selected.value) return
  branchPorts.value.splice(index, 1)
  applyBranches()
}

// ── 虚拟 TABLE：引用数据源某张表的表结构 ──────────────────────────────────
// 数据库原生类型 → 平台七类标量（后端 dfc/runtime/operators/types.py 的 PLATFORM_TYPES）。
// 折算不出来的按文本处理：七类里没有「结构化数据」这一档，json/jsonb 列也只能先当文本。
function nativeFieldType(raw) {
  const t = String(raw || '')
    .trim()
    .toLowerCase()
    .replace(/\s*\([^)]*\)\s*$/, '')
  if (!t) return 'string'
  if (/^(bool|boolean|bit)$/.test(t)) return 'bool'
  if (/^(timestamp|timestamptz|datetime|smalldatetime)$/.test(t)) return 'datetime'
  if (t === 'date') return 'date'
  if (/^(tinyint|smallint|mediumint|int|integer|bigint|int2|int4|int8|serial|bigserial)$/.test(t)) return 'int'
  if (/^(decimal|numeric|number|money|smallmoney)$/.test(t)) return 'decimal'
  if (/^(float|float4|float8|real|double|double precision)$/.test(t)) return 'float'
  return 'string'
}

async function loadDatasourceOptions() {
  dsLoading.value = true
  dsError.value = ''
  try {
    const rows = arrayOf(await api.get('/datasources'))
    dsOptions.value = rows
      .map((d) => ({
        id: String(d?.id || ''),
        label: String(d?.name || d?.id || ''),
        // type 决定「是不是 SQL 类数据源」：只有 SQL 类才给 SQL 过滤框
        type: String(d?.type || ''),
        type_label: String(d?.type_label || d?.type || ''),
      }))
      .filter((d) => d.id)
    if (!dsOptions.value.length) dsError.value = '没有可引用的数据源，可手填字段。'
  } catch (e) {
    dsOptions.value = []
    dsError.value = `没能读到数据源：${errInfo(e).message}`
  } finally {
    dsLoading.value = false
  }
}

// SQL 类数据源判定：后端 drivers 里只有 postgresql / mysql 是 SQL（其余 kafka/mongodb/redis/file 都不是）
const SQL_DATASOURCE_TYPES = ['postgresql', 'postgres', 'mysql', 'mariadb', 'sqlite', 'sqlserver', 'oracle']
const dsSqlClass = computed(() => {
  const hit = dsOptions.value.find((d) => d.id === dsId.value)
  if (!hit || !hit.type) return false
  return SQL_DATASOURCE_TYPES.includes(String(hit.type).toLowerCase())
})

async function pickDatasource(value, presetTable) {
  dsId.value = String(value || '')
  dsTable.value = ''
  // 输出/资源表节点：换了数据源就把来源写进 spec.source（其它节点这里是空操作）
  persistSource({ datasource_id: dsId.value, table: '' })
  dsTables.value = []
  dsColumns.value = []
  dsTablesError.value = ''
  dsTablesNotice.value = ''
  dsColumnsError.value = ''
  if (!dsId.value) return
  dsTablesLoading.value = true
  try {
    const data = await listDatasourceTables(dsId.value)
    // 三种情况要分开说：不支持列举 ≠ 还没探测过 ≠ 探测过确实没有表
    if (data && data.supported === false) {
      dsTablesError.value = `不支持列举表结构${data.reason ? `（${data.reason}）` : ''}`
      return
    }
    if (data && data.probed === false) {
      dsTablesNotice.value = '先在数据源页探测结构。'
      return
    }
    dsTables.value = arrayOf(data?.tables)
      .map((t) => {
        const name = String(t?.name || '')
        const comment = String(t?.comment || '')
        return { name, label: comment ? `${name} · ${comment}` : name }
      })
      .filter((t) => t.name)
    if (!dsTables.value.length) dsTablesNotice.value = '这个数据源探测过，确实没有可引用的表。'
    // 从 spec.source 读回节点时，顺着表名把列也读回来
    if (presetTable && dsTables.value.some((t) => t.name === presetTable)) {
      await pickDatasourceTable(presetTable)
    }
  } catch (e) {
    dsTablesError.value = `没能读到表清单：${errInfo(e).message}`
  } finally {
    dsTablesLoading.value = false
  }
}

// 输出节点：直接选数据源（表清单走同一条链）
function pickOutputDatasource(value) {
  pickDatasource(value)
}

// 输出节点：选表后自动读取结构并写进 spec.columns（只读展示）
async function pickOutputTable(name) {
  await pickDatasourceTable(name)
}

async function pickDatasourceTable(name) {
  dsTable.value = String(name || '')
  persistSource({ datasource_id: dsId.value, table: dsTable.value })
  dsColumns.value = []
  dsColumnsError.value = ''
  if (!dsTable.value || !dsId.value) return
  dsColumnsLoading.value = true
  try {
    const data = await listDatasourceColumns(dsId.value, dsTable.value)
    dsColumns.value = arrayOf(data?.columns)
      .map((c) => ({
        name: String(c?.name || ''),
        type: String(c?.type || ''),
        nullable: c?.nullable !== false,
        key: String(c?.key || ''),
      }))
      .filter((c) => c.name)
    if (!dsColumns.value.length) dsColumnsError.value = '没读到字段，请重新探测。'
    // 输出节点：结构直接取这张表的字段
    if (selType.value === 'output') persistOutputColumns()
  } catch (e) {
    const info = errInfo(e)
    dsColumnsError.value =
      info.err === 'datasource.table_not_found'
        ? '表结构已变，请重新探测。'
        : `没能读到字段：${info.message}`
  } finally {
    dsColumnsLoading.value = false
  }
}

// ── 输出 / 资源表节点的「数据源」入口 ────────────────────────────────────
// 后端 model.py 的 SPEC_KEYS_BY_TYPE 是闭集（output 只收 fields / note，resource 只收四键），
// 未知键直接拒绝。数据源与表只是面板上“去哪儿取结构”的入口：选完把结构快照写进
// spec.fields（output），不落 spec.source / spec.columns（F05）。资源节点必须引用不可变资源版本。
function persistSource() {
  // 兼容旧调用点：数据源选择不再持久化进 spec（结构由 persistOutputColumns → spec.fields 承担）
}

// 输出节点的结构 = 所选数据源表的字段快照（写进 spec.fields，符合后端闭集）
function persistOutputColumns() {
  if (!canWrite.value || !selected.value) return
  if (selType.value !== 'output') return
  const spec = specOf(selected.value)
  const cols = dsColumns.value.map((c) => ({
    name: c.name,
    type: c.type,
    nullable: c.nullable !== false,
    key: c.key || '',
  }))
  if (cols.length) spec.fields = cols
  else delete spec.fields
  // 新读到表结构时先全选；已有声明则按声明勾选
  syncOutputPicked(spec)
  dirty.value = true
}

function applyResourceSourceKind(kind) {
  // 来源切换只改面板视图：数据源是「去哪物化」的引导，不写进 resource.spec（设计 §4.2 四键闭集）
  resourceSourceKind.value = kind === 'datasource' ? 'datasource' : 'dict'
  if (resourceSourceKind.value === 'dict') {
    dsTables.value = []
    dsColumns.value = []
  }
}

// 资源表节点选数据源表：复用输出节点那条读取链（表清单 + 列）
async function pickResourceTable(name) {
  await pickDatasourceTable(name)
  if (dsColumns.value.length) resourceColumns.value = dsColumns.value.map((c) => c.name)
}

function applyDsColumns() {
  if (!canWrite.value || !selected.value) return
  if (!dsColumns.value.length) {
    ElMessage.warning('先选一张表并读到它的字段，再引用。')
    return
  }
  const incoming = dsColumns.value
    // 从表结构引来的字段是新字段：没有原始属性可继承，raw 留空
    .map((c) => ({
      name: c.name,
      type: nativeFieldType(c.type),
      expr: '',
      clean: '',
      cleanPattern: '',
      cleanReplacement: '',
      cleanTo: '',
      note: '',
      business_name: '',
      nullable: c.nullable !== false,
      key: String(c.key || '') === 'pk',
      index: false,
      default: '',
      raw: null,
    }))
    .filter((c) => c.name)
  const merged = []
  const seen = new Set()
  fieldRows.value.forEach((f) => {
    const name = String(f.name || '').trim()
    if (!name || seen.has(name)) return
    merged.push(f)
    seen.add(name)
  })
  incoming.forEach((c) => {
    if (seen.has(c.name)) return
    merged.push(c)
    seen.add(c.name)
  })
  fieldRows.value = merged
  applyFields()
  ElMessage.success(`已引用 ${incoming.length} 个字段`)
}

// ── v3 节点配置面板（设计 §4.2 优先 + 用户 2026-12-05 排版）────────────────
// 面板只配置节点自身；落库键集中在节点 spec：fields（含 key/cleaning/expr）/ samples / pk_index /
// operator_ref / param_* / columns / source；契约外的键一律不写。

const NODE_INTROS = {
  start: '整图入口，只有输出端口；下游从这里的字段取数。用户裁决可以删除，发布时由后端校验缺开始节点。',
  input: '只声明入口结构与一份测试样例，不在这里配数据源、表名或 SQL；运行期由调用方喂数据。',
  vtable: '唯一字段定义点：上游资源表与算子结果在这里合成结构、清洗规则、表达式、主键与索引。',
  operator: '按算子库声明绑定入参、查看出参；算子只回填结构，不做隐式类型猜测。',
  resource: '引用数据字典里已物化的资源版本（四键闭集），出边只能连虚拟表或算子（整表只读依赖）。',
  output: '只引用数据源表；输出字段取末端虚拟表结构的可选子集，不能新增字段。',
  end: '整图终点，只有输入端口，可删除；不参与编译。',
}
// 概览文案按行渲染：算子节点在绑定算子后要显示该算子的真实描述与入/出参摘要（用户 00:04）
const nodeIntroLines = computed(() => {
  if (selType.value === 'operator') return operatorIntroLines.value
  const text = NODE_INTROS[selType.value] || ''
  return text ? [text] : []
})
const nodeIntro = computed(() => nodeIntroLines.value.join('\n'))

// 已绑定算子时的概览：算子名/分类/版本 + 文档 + 入参、出参个数与类型摘要。
// 描述一律取后端详情（doc/description），没有就退回名称+元信息，绝不编造业务含义。
const operatorIntroLines = computed(() => {
  if (selType.value !== 'operator') return []
  const op = currentOp(selected.value)
  if (!op) return [NODE_INTROS.operator]
  const detail = operatorDetail.value
  const version = currentOpVersion(selected.value) || 1
  const name = String(detail?.name || op)
  const doc = String(detail?.doc || detail?.description || '').trim()
  const category = String(detail?.category_name || '').trim()
  const kind = String(detail?.kind || '').trim()
  const meta = [category, kind].filter(Boolean).join(' · ')
  const head = doc
    ? `${name}${meta ? `（${meta}）` : ''}：${doc}`
    : [name, meta, `v${version}`].filter(Boolean).join(' · ')
  const fmt = (rows) => {
    if (!rows.length) return '无'
    const shown = rows.slice(0, 4).map((r) => (r.type ? `${r.name}:${r.type}` : String(r.name || '')))
    return `${shown.join('、')}${rows.length > 4 ? '…' : ''}`
  }
  const inputs = operatorInputSpecs.value
  const outputs = operatorOutputRows.value
  const io = `入参 ${inputs.length ? `${inputs.length} 个（${fmt(inputs)}）` : '无'} · 出参 ${
    outputs.length ? `${outputs.length} 个（${fmt(outputs)}）` : '无'
  }`
  return [head, io]
})

// 解析协议下拉：只有 JSON 有真实解析；其余按设计 §4.2 属未支持能力，仅做明确提示，不写 spec。
// 能力矩阵在 dfc/runtime/operators/capabilities.py（input.protobuf=false 等）：这些
// 编码没有解码器，运行期声明就是 422 operator.unsupported_input，所以这里直接标灰。
const PROTOCOL_OPTIONS = [
  { value: 'none', label: '无（JSON 数组）' },
  { value: 'json', label: 'JSON' },
  { value: 'protobuf', label: 'gRPC（Protobuf）· 本版本不支持', disabled: true },
  { value: 'messagepack', label: 'MessagePack · 本版本不支持', disabled: true },
  { value: 'avro', label: 'Apache Avro · 本版本不支持', disabled: true },
]
const protocolDraft = ref('none')

function onProtocolChange(value) {
  protocolDraft.value = PROTOCOL_OPTIONS.some((p) => p.value === value) ? value : 'none'
  // 协议变了，之前那次解析的结论不再可信：清掉结果文案（已保存的样例保留在 spec.samples 里）
  testDataError.value = ''
  testDataNotice.value = ''
}
// 「解析测试」按钮与 runParseTest 已删除（用户 18:21「都删了」）：解析入口只剩「测试数据」卡的「解析并保存」。

// 模板用 sample* 命名，内部复用测试样例状态，避免两套 ref
const sampleDraft = testDataDraft
const sampleRows = testDataRows
const sampleError = testDataError
const sampleNotice = testDataNotice
const sampleFileInput = ref(null)
// 上传回显：{ name, ok, message }，文件名 + 解析结果同一行展示（用户 18:25）
const uploadedFile = ref(null)
// 多文件导入进行中：禁用导入区并显示一行进度（用户 22:45 第 1、2 点）
const sampleImporting = ref(false)
// 结构是否被用户手动改过：再次导入要先确认再重建（用户 22:45 第 4 点）
const treeDirty = ref(false)
// 样例来源二选一（用户 18:08）：直接粘贴 / 上传文件，互斥；默认粘贴
const sampleMode = ref('paste')
// 解析协议取自「参数配置」卡：「无（JSON 数组）」按默认有效处理（lead 18:15）——它本身就承诺 JSON 数组解码，
// 后端解析器同样接受 none/json；只有未知/空值或已标灰协议才禁用解析动作并给原因
const protocolReady = computed(() => protocolDraft.value === 'none' || protocolDraft.value === 'json')
const parseBlockedReason = computed(() => {
  // 未选协议（空值或将来新增的未知值）才提示先选；「协议不支持」另起一支
  if (!protocolDraft.value) return '先在「参数配置」里选择解析协议，再解析样例。'
  if (!protocolReady.value) return '该协议本版本不支持解析，请改选 JSON。'
  if (sampleMode.value === 'file') return '上传模式：选中文件时已解析并保存，无需再点。'
  return ''
})
const sampleSaving = testDataSaving
const applySampleDraft = applyTestDataDraft
const clearSamples = clearTestData
const sampleBytes = computed(() => {
  if (!testDataRows.value.length) return 0
  try {
    return new Blob([JSON.stringify(testDataRows.value)]).size
  } catch (e) {
    return JSON.stringify(testDataRows.value).length
  }
})

// 按测试数据的列生成入口结构：只补不存在的字段，类型默认文本（无法从样例可靠推断）
// 缩略图/按钮 → 打开结构树抽屉
function openTree() {
  if (!selected.value) return
  treeOpen.value = true
}

// 画布输入节点卡片里的「查看字段结构」入口：先选中该节点，再打开它的结构树抽屉（用户 23:22）
function openStructure(id) {
  const nid = String(id || '')
  if (!nid) return
  if (selectedId.value !== nid) onSelect(nid)
  // 虚拟表没有 io 结构树，列定义在「结构定义」弹框里编辑（用户 17:56）
  if (String(selected.value?.type || '') === 'vtable') {
    structDialogOpen.value = true
    return
  }
  treeOpen.value = true
}

// 抽屉里改完结构：重算 path 再写回 spec.fields（applyFields 里已含 dirty 标记）
function onTreeChange() {
  recomputePaths(fieldRows.value)
  applyFields()
  // 手动改过树：再次导入要先确认再重建（用户 22:45 第 4 点）
  treeDirty.value = true
}

/**
 * 抽屉底部「保存」（用户 23:29 第 2 点）：编辑器已校验过字段名，这里只负责写回草稿，
 * 抽屉不关、可继续编辑；真正提交后端仍走整张草稿的保存/发布。
 */
function onTreeSave() {
  if (!canWrite.value) return
  recomputePaths(fieldRows.value)
  applyFields()
  treeDirty.value = false
  ElMessage.success('结构已保存到草稿，记得保存整张草稿')
}

// 旧的「按测试数据生成」：只补缺失的顶层字段（保留给脚本级断言与兼容调用）
function fieldsFromSamples() {
  if (!canWrite.value || !selected.value) return
  const seen = new Set(fieldRows.value.map((f) => String(f.name || '').trim()).filter(Boolean))
  let added = 0
  for (const name of testDataColumns.value) {
    if (seen.has(name)) continue
    fieldRows.value.push({
      name,
      type: 'string',
      expr: '',
      clean: '',
      cleanPattern: '',
      cleanReplacement: '',
      cleanTo: '',
      note: '',
      business_name: '',
      nullable: true,
      key: false,
      index: false,
      default: '',
      raw: null,
    })
    seen.add(name)
    added += 1
  }
  applyFields()
  ElMessage.success(added ? `按测试数据补了 ${added} 个字段` : '字段已经齐了')
}

function fieldTypeLabel(type) {
  const t = String(type || '').trim()
  const hit = FIELD_TYPES.find((x) => x.value === t)
  return hit ? hit.label : t || '—'
}

// 清洗规则链：数组顺序即执行顺序；每步只带自己需要的参数
const CLEAN_STEPS = [
  { value: 'trim', label: 'trim 去首尾空白' },
  { value: 'drop_empty', label: '去空（空值丢弃）' },
  { value: 'regex_replace', label: '正则替换' },
  { value: 'cast', label: '类型转换' },
]

const structDialogOpen = ref(false)

const fieldDetail = reactive({
  visible: false,
  index: -1,
  hasDefault: false,
  defaultText: '',
  draft: { name: '', type: 'string', business_name: '', sample: '', nullable: true, expr: '' },
  steps: [],
})

function openFieldDetail(index) {
  const f = fieldRows.value[index]
  if (!f) return
  fieldDetail.index = index
  fieldDetail.draft = {
    name: String(f.name || ''),
    type: String(f.type || 'string'),
    business_name: String(f.business_name || ''),
    sample: String(f.sample || ''),
    nullable: f.nullable !== false,
    expr: String(f.expr || ''),
  }
  const chain = []
  if (Array.isArray(f.cleanSteps)) {
    for (const st of f.cleanSteps) {
      if (!st || typeof st !== 'object') continue
      chain.push({
        kind: String(st.kind || st.op || 'trim'),
        pattern: String(st.pattern || ''),
        replacement: String(st.replacement ?? ''),
        to: String(st.to || ''),
      })
    }
  }
  fieldDetail.steps = chain
  const hasDefault = f.raw && f.raw.default && typeof f.raw.default === 'object' && f.raw.default.present === true
  fieldDetail.hasDefault = hasDefault === true
  fieldDetail.defaultText = hasDefault ? String(f.raw.default.value ?? '') : ''
  fieldDetail.visible = true
}

function onCleanKind(step) {
  if (!step) return
  if (step.kind !== 'regex_replace') {
    step.pattern = ''
    step.replacement = ''
  }
  if (step.kind !== 'cast') step.to = ''
}

function saveFieldDetail() {
  const i = fieldDetail.index
  const f = fieldRows.value[i]
  if (!f) {
    fieldDetail.visible = false
    return
  }
  const name = String(fieldDetail.draft.name || '').trim()
  if (!name) {
    ElMessage.warning('标识不能为空。')
    return
  }
  f.name = name
  f.type = String(fieldDetail.draft.type || 'string')
  f.business_name = String(fieldDetail.draft.business_name || '').trim()
  f.sample = String(fieldDetail.draft.sample || '').trim()
  f.nullable = fieldDetail.draft.nullable !== false
  f.expr = String(fieldDetail.draft.expr || '').trim()
  // 规则链写进面板自己的键，applyFields 再落到 spec.cleaning[name].steps
  f.cleanSteps = fieldDetail.steps
    .map((st) => ({
      kind: String(st.kind || '').trim(),
      pattern: String(st.pattern || ''),
      replacement: String(st.replacement ?? ''),
      to: String(st.to || ''),
    }))
    .filter((st) => st.kind)
  f.clean = f.cleanSteps.length ? f.cleanSteps[0].kind : ''
  f.default = fieldDetail.hasDefault ? String(fieldDetail.defaultText ?? '') : ''
  if (fieldDetail.hasDefault) {
    const parsed = parseDefaultValue(f.default, f.type)
    if (parsed.problem) {
      ElMessage.warning(parsed.problem)
      return
    }
    f.default = parsed.present ? String(parsed.value ?? '') : ''
  }
  fieldDetail.visible = false
  applyFields()
}

// 虚拟表引用数据源：弹窗里选数据源/表，读列后一次性合并
const vtableRef = reactive({ visible: false })
async function openVtableRef() {
  vtableRef.visible = true
  if (!dsOptions.value.length) await loadDatasourceOptions()
  const src = selected.value?.spec?.source
  if (src && src.datasource_id && !dsId.value) {
    dsId.value = String(src.datasource_id)
    if (src.table) dsTable.value = String(src.table)
  }
  if (dsId.value && dsTable.value) await pickDatasourceTable(dsTable.value)
}
function applyDsColumnsAndClose() {
  applyDsColumns()
  vtableRef.visible = false
}

// 输出：字段只能是既有结构的子集；来源可选数据源表（结构快照）或图上末端虚拟表，勾选后重写 spec.fields
const outputPicked = ref({})
const outputMode = ref('datasource')
function applyOutputMode(mode) {
  outputMode.value = mode === 'upstream' ? 'upstream' : 'datasource'
  syncOutputPicked(selected.value ? specOf(selected.value) : {})
}
// 末端虚拟表 = 沿 from→to 反向（to→from）从输出节点向上游找到的最近一张已定义字段的虚拟表。
// 早先按不存在的 position.x 排序取数组末位，既不是图祖先也不稳定，输出字段会指向另一条支路（F20）。
const outputUpstreamFields = computed(() => {
  const start = selected.value && selected.value.type === 'output' ? selected.value.id : ''
  const byId = new Map(nodes.value.map((n) => [String(n?.id || ''), n]))
  const incoming = new Map()
  for (const e of edges.value) {
    const to = String(e?.to || '')
    const from = String(e?.from || '')
    if (!to || !from) continue
    if (!incoming.has(to)) incoming.set(to, [])
    incoming.get(to).push(from)
  }
  const seen = new Set()
  const queue = start ? [start] : []
  while (queue.length) {
    const current = String(queue.shift() || '')
    if (!current || seen.has(current)) continue
    seen.add(current)
    for (const from of incoming.get(current) || []) {
      const node = byId.get(from)
      if (!node) continue
      if (node.type === 'vtable' && Array.isArray(node?.spec?.fields) && node.spec.fields.length) {
        return node.spec.fields
      }
      queue.push(from)
    }
  }
  return []
})
const outputPool = computed(() => {
  if (outputMode.value !== 'upstream') return dsColumns.value
  return outputUpstreamFields.value
    .map((f) => ({
      name: String(f?.name || ''),
      type: String(typeof f?.type === 'string' ? f.type : ''),
      nullable: f?.nullable !== false,
      key: String(f?.key || ''),
    }))
    .filter((c) => c.name)
})
function syncOutputPicked(spec) {
  const picked = {}
  for (const c of outputPool.value) picked[c.name] = true
  const declared = Array.isArray(spec?.fields) ? spec.fields : []
  if (declared.length) {
    for (const c of outputPool.value) picked[c.name] = declared.some((f) => String(f?.name || '') === c.name)
  }
  outputPicked.value = picked
}
const outputPickedCount = computed(() => outputPool.value.filter((c) => outputPicked.value[c.name] !== false).length)
function toggleOutputField(name, checked) {
  const node = selected.value
  if (!canWrite.value || !node) return
  outputPicked.value = { ...outputPicked.value, [name]: checked !== false }
  const spec = specOf(node)
  const kept = outputPool.value
    .filter((c) => outputPicked.value[c.name] !== false)
    .map((c) => ({ name: c.name, type: c.type, nullable: c.nullable !== false, key: c.key || '' }))
  writeIoColumns(spec, kept)
  dirty.value = true
}

// 算子出参：canonical output_spec.fields + contract.returns 作为含义
const operatorDetail = ref(null)
const operatorOutputRows = computed(() => {
  const detail = operatorDetail.value
  if (!detail) return []
  const fields = Array.isArray(detail?.output_spec?.fields) ? detail.output_spec.fields : []
  const returns = String(detail?.contract?.returns || '').trim()
  return fields.map((f, i) => ({
    name: String(f?.name || ''),
    type: typeof f?.type === 'string' ? f.type : '',
    meaning: i === 0 ? returns : '',
  }))
})

// 资源表「查看」：数据源模式取真实行；数据字典模式展示版本结构（无行数据端点）
const resourcePreview = reactive({ visible: false, title: '', loading: false, error: '', rows: [], columns: [] })
async function openResourcePreview() {
  resourcePreview.visible = true
  resourcePreview.error = ''
  resourcePreview.rows = []
  resourcePreview.columns = []
  resourcePreview.loading = true
  const node = selected.value
  const spec = node?.spec || {}
  try {
    if (dsId.value && dsTable.value) {
      resourcePreview.title = dsTable.value
      const data = await previewDatasourceTable(dsId.value, dsTable.value, SQL_PREVIEW_LIMIT)
      const cols = arrayOf(data?.columns)
        .map((c) => (typeof c === 'string' ? c : String(c?.name || '')))
        .filter(Boolean)
      const raw = arrayOf(data?.rows)
      resourcePreview.columns = cols.length ? cols : raw.length ? Object.keys(raw[0] || {}) : []
      resourcePreview.rows = raw.map((r) => {
        if (!Array.isArray(r)) return r && typeof r === 'object' ? r : {}
        const o = {}
        resourcePreview.columns.forEach((c, i) => {
          o[c] = r[i]
        })
        return o
      })
      return
    }
    if (spec.resource_id && spec.resource_version_id) {
      resourcePreview.title = String(spec.alias || spec.resource_id)
      const detail = await api.get(
        `/resources/${encodeURIComponent(spec.resource_id)}/versions/${encodeURIComponent(spec.resource_version_id)}`,
      )
      resourcePreview.columns = arrayOf(detail?.columns).map(String)
      resourcePreview.error =
        '资源版本只提供结构，没有行数据预览端点（设计 §9.28 未新增 query-preview 路由）；要看行请切到「数据源」选同一张表。'
      return
    }
    resourcePreview.error = '先选资源版本或数据源表，再查看。'
  } catch (e) {
    resourcePreview.error = `读取失败：${errInfo(e).message}`
  } finally {
    resourcePreview.loading = false
  }
}

// /models/:id 之间跳转复用同一组件（不重新挂载）：不重载就会把 A 模型的画布留在屏幕上，
// 而保存/发布用的是 B 的 id 与 A 的 draft_revision，等于把 A 的节点写进 B（F07）
watch(id, () => {
  selectedId.value = ''
  selectedEdgeId.value = ''
  dirty.value = false
  model.value = {}
  draftRevision.value = null
  nodes.value = []
  edges.value = []
  versions.value = []
  reload()
})

onMounted(() => {
  reload()
  loadOperators()
  loadOperatorSpaces()
  window.addEventListener('keydown', onCanvasKeydown)
})

onBeforeUnmount(() => {
  window.removeEventListener('keydown', onCanvasKeydown)
  if (refitTimer) clearTimeout(refitTimer)
  refitTimer = 0
})
</script>

<style scoped>
.small { font-size: 12px; }
.ml8 { margin-left: 8px; }
.sep { margin-left: 8px; }
.empty-mini { padding: 22px 12px; }
.model-desc {
  display: flex;
  gap: 10px;
  margin-top: 12px;
  padding-top: 12px;
  border-top: 1px dashed var(--dfc-line);
  font-size: 13px;
  line-height: 1.6;
}
.model-desc .k { flex: 0 0 52px; color: var(--dfc-text-3); font-size: 12px; }
.model-desc .v { min-width: 0; color: var(--dfc-text-2); word-break: break-word; }
.gnode { padding: 8px 10px; }
.gnode-type {
  font-size: 10px;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--dfc-text-3);
  margin-bottom: 2px;
}
.gnode-title { font-size: 13px; font-weight: 600; color: var(--dfc-text); }
.gnode-sub { font-size: 11px; color: var(--dfc-text-3); margin-top: 2px; }
.preview-note { font-size: 12px; color: var(--dfc-text-2); margin-bottom: 8px; }
.col-type { font-size: 11px; font-weight: 400; }
.fp { font-size: 11px; color: var(--dfc-text-3); word-break: break-all; }
.json-box {
  background: #0b1220;
  color: #cbd5e1;
  padding: 10px 12px;
  border-radius: 8px;
  font-size: 12px;
  line-height: 1.5;
  max-height: 240px;
  overflow: auto;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
}
/* 入参取值行：名称 / 类型 / 取值方式与取值（弹性换行，窄屏也不挤成一列） */
.bind-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 8px;
  margin-bottom: 10px;
  padding-bottom: 8px;
  border-bottom: 1px dashed var(--dfc-line);
}
.bind-row .bind-name-static {
  display: inline-flex;
  align-items: center;
  min-width: 84px;
  padding: 0 4px;
  color: #475569;
  font-size: 12px;
}

.bind-name { flex: 1 1 110px; min-width: 0; }
.bind-row .bind-type { flex: 0 0 auto; }
.bind-row .bind-source { flex: 0 0 92px; }
.bind-row .bind-node { flex: 1 1 130px; min-width: 0; }
.bind-row .bind-field { flex: 1 1 110px; min-width: 0; }
.bind-row .bind-value { flex: 1 1 150px; min-width: 0; }
.bind-row .bind-err { flex: 1 0 100%; }
.op-select { flex: 1 1 auto; min-width: 0; }
.ver-select { width: 92px; flex: 0 0 92px; }
.hint-warn { display: block; margin-top: 6px; font-size: 12px; color: #b45309; }
.row-actions { display: flex; align-items: center; gap: 4px; }
.row-actions :deep(.el-button + .el-button) { margin-left: 0; }
.gate-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 8px 10px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
}
.gate-item { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
.gate-step { margin-top: 12px; padding-top: 12px; border-top: 1px dashed var(--dfc-line); }
.card-sub {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 8px;
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text-2);
}
.hist-tools { display: flex; align-items: center; gap: 8px; margin-top: 10px; }
.empty-versions {
  display: block;
  padding: 10px 12px;
  border: 1px dashed var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-bg);
  color: var(--dfc-text-2);
  font-size: 12px;
  line-height: 1.7;
}

/* A：栅格里的两张卡要在同一水平线上（全局 .card + .card 会给后一张卡加 16px 上边距） */
.grid-2-1 { align-items: start; }
.grid-2-1 > .card + .card { margin-top: 0; }

/* 工作台：左侧节点树（画布自带）+ 中间画布 + 右侧节点配置 */
.workbench {
  display: flex;
  flex-direction: column;
  height: calc(100vh - 180px);
  min-height: 620px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  background: var(--dfc-surface);
  overflow: hidden;
}
.wb-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 8px 12px;
  border-bottom: 1px solid var(--dfc-line);
}
.wb-body { flex: 1 1 auto; display: flex; min-height: 0; }

/* 窄屏：节点配置始终在栅格里，不浮到画布上（浮层会挡住画布右半边，看起来像被截断） */
.wb-body { position: relative; }
@media (max-width: 1360px) {
  .page-title { flex-wrap: wrap; row-gap: 6px; }
  .wb-body .wb-panel { width: clamp(340px, 30vw, 380px); flex-basis: clamp(340px, 30vw, 380px); max-width: 380px; }
}
@media (max-width: 1200px) {
  .wb-body .wb-panel { width: 340px; flex-basis: 340px; max-width: 340px; }
  .wb-canvas { min-width: 420px; }
  .wb-body :deep(.palette-wrap) { width: 210px !important; flex-basis: 210px !important; }
}
@media (max-height: 820px) {
  .workbench { height: calc(100vh - 150px); min-height: 520px; }
}
.wb-canvas { flex: 1 1 auto; min-width: 0; position: relative; display: flex; min-height: 0; }
.wb-panel {
  /* 360–420px 自适应：列定义和参数卡片都要在这一栏里不被挤压 */
  width: clamp(360px, 28vw, 420px);
  flex: 0 0 clamp(360px, 28vw, 420px);
  max-width: 420px;
  border-left: 1px solid var(--dfc-line);
  display: flex;
  flex-direction: column;
  min-height: 0;
  background: var(--dfc-surface);
  transition: width 160ms ease, flex-basis 160ms ease, opacity 120ms linear;
}
/* 右栏收起：宽度收到 0，画布自然占满，不留空槽 */
.wb-body.no-right .wb-panel {
  width: 0;
  flex-basis: 0;
  opacity: 0;
  overflow: hidden;
  border-left-color: transparent;
  pointer-events: none;
}
/* 卡头的左右栏开关 */
/*
 * 画布全屏：CSS 铺满视口（不用浏览器 Fullscreen API，不受权限/iframe 限制）。
 * inset:0 已经盖住整页；box-shadow 是兜底——若被带 transform 的祖先困住，
 * 剩下的空白也会被这层深色遮罩压暗。
 */
.workbench.is-canvas-fullscreen {
  position: fixed;
  inset: 0;
  z-index: 2000;
  height: 100vh !important;
  min-height: 0;
  border-radius: 0;
  border-color: transparent;
  box-shadow: 0 0 0 100vmax rgba(15, 23, 42, 0.55);
}
.panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 10px 14px;
  border-bottom: 1px solid var(--dfc-line);
  background: var(--dfc-surface);
  flex: 0 0 auto;
}
.panel-head-main { display: flex; align-items: center; gap: 8px; min-width: 0; }
.panel-head-actions { display: flex; align-items: center; gap: 8px; flex: 0 0 auto; }
.panel-title { font-size: 13px; font-weight: 600; color: var(--dfc-text); white-space: nowrap; }
.panel-sub { display: flex; align-items: center; gap: 6px; min-width: 0; font-size: 12px; color: var(--dfc-text-2); }
.panel-dot { flex: 0 0 auto; width: 7px; height: 7px; border-radius: 50%; background: var(--dfc-text-3); }
.panel-dot-start { background: #64748b; }
.panel-dot-input { background: #0ea5e9; }
.panel-dot-resource { background: #db2777; }
.panel-dot-vtable { background: #0891b2; }
.panel-dot-operator { background: #7c3aed; }
.panel-dot-output { background: #16a34a; }
.panel-dot-end { background: #f59e0b; }
.panel-node { flex: 1 1 auto; min-width: 0; margin-left: 8px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.in-rows { display: flex; flex-direction: column; gap: 4px; }
.in-row { display: flex; align-items: baseline; gap: 8px; font-size: 12px; line-height: 1.6; }
.in-name { color: var(--dfc-text); word-break: break-all; }
.in-type { flex: 0 0 auto; font-size: 11px; color: var(--dfc-text-3); }
.in-note { min-width: 0; word-break: break-all; }
.in-src { margin-top: 6px; }
.panel-body {
  flex: 1 1 auto;
  min-height: 0;
  overflow-y: auto;
  overflow-x: hidden;
  padding: 12px 14px 14px;
  display: flex;
  flex-direction: column;
  gap: 12px;
  scrollbar-gutter: stable;
}
/* 面板正文是纵向滚动容器：卡片保持自身高度，不能被 flex 压扁（否则卡片内表单被裁掉） */
.panel-body > * { flex: 0 0 auto; }
.panel-tags { display: flex; align-items: center; gap: 8px; margin-bottom: 0; }
.panel-sec { margin-top: 0; padding-top: 0; border-top: 0; }
.panel-sec-title { font-size: 12px; font-weight: 600; color: var(--dfc-text); margin-bottom: 8px; }
.panel-hint { font-size: 12px; color: var(--dfc-text-3); line-height: 1.6; }
.panel-error { margin-top: 2px; padding: 6px 8px; border-radius: 6px; font-size: 12px; color: var(--dfc-danger); background: var(--dfc-danger-soft); line-height: 1.6; }
.field-line { display: flex; align-items: center; gap: 8px; margin-bottom: 8px; }
.field-label { flex: 0 0 76px; font-size: 12px; line-height: 1.4; color: var(--dfc-text-3); text-align: right; }
.field-row { display: flex; align-items: center; gap: 6px; margin-bottom: 6px; }
.schema-row {
  margin-bottom: 10px;
  padding-bottom: 8px;
  border-bottom: 1px dashed var(--dfc-line);
}
.schema-row .field-row { margin-bottom: 6px; }
.schema-row .field-row:last-child { margin-bottom: 0; }
.type-select { width: 92px; }
.clean-select { width: 92px; }
.grow { flex: 1 1 auto; min-width: 0; }
.link-line { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; margin-bottom: 6px; }
.sample-cols-line { margin: -2px 0 8px; }
.file-input { font-size: 12px; max-width: 100%; }
.file-hint { margin-top: 4px; }
.ds-cols {
  margin-top: 8px;
  padding: 8px 10px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
}
.ds-col { display: flex; align-items: center; gap: 8px; font-size: 12px; line-height: 1.9; }
.wb-foot {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 12px;
  border-top: 1px solid var(--dfc-line);
  font-size: 12px;
  color: var(--dfc-text-2);
}
.text-warn { color: var(--dfc-warn); }
.spacer { flex: 1 1 auto; }
/* ── B5 表达式函数清单（虚拟 TABLE 字段的取值表达式） ───────────────── */
.expr-wrap { position: relative; min-width: 0; }
.expr-suggest {
  position: absolute;
  left: 0;
  right: 0;
  top: calc(100% + 4px);
  z-index: 30;
  max-height: 220px;
  overflow: auto;
  padding: 4px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface);
  box-shadow: 0 8px 20px rgb(15 23 42 / 12%);
}
.expr-suggest-item {
  display: flex;
  flex-direction: column;
  gap: 2px;
  width: 100%;
  padding: 4px 6px;
  border: 0;
  border-radius: 6px;
  background: transparent;
  color: var(--dfc-text);
  font-size: 12px;
  text-align: left;
  cursor: pointer;
}
.expr-suggest-item:hover { background: var(--dfc-surface-2); }
.expr-pop { display: flex; flex-direction: column; gap: 8px; }
.expr-pop-head { display: flex; align-items: center; gap: 8px; }
.expr-pop-title { font-size: 13px; font-weight: 600; color: var(--dfc-text-2); white-space: nowrap; }
.expr-pop-search { flex: 1 1 auto; min-width: 0; }
.expr-pop-body { max-height: 320px; overflow: auto; padding-right: 4px; }
.expr-group { margin-bottom: 10px; }
.expr-group-title {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  font-weight: 600;
  color: var(--dfc-text-2);
}
.expr-group-hint { margin: 2px 0 4px; font-size: 11px; line-height: 1.5; color: var(--dfc-text-3); }
.expr-flag {
  padding: 0 4px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-xs);
  font-size: 10px;
  font-weight: 400;
  color: var(--dfc-text-3);
}
.expr-fn {
  display: flex;
  flex-direction: column;
  gap: 1px;
  width: 100%;
  padding: 3px 6px;
  border: 0;
  border-radius: 6px;
  background: transparent;
  color: var(--dfc-text-2);
  font-size: 12px;
  text-align: left;
  cursor: pointer;
}
.expr-fn:hover { background: var(--dfc-surface-2); }
.expr-fn-static, .expr-fn-static:hover { background: transparent; cursor: default; }
.expr-fn-doc { font-size: 11px; line-height: 1.45; color: var(--dfc-text-3); }
.fp-attrs { gap: 8px; flex-wrap: wrap; align-items: center; }
.fp-attrs .el-checkbox { margin-right: 0; }
.field-row .field-label { flex: 0 0 auto; font-size: 12px; color: var(--dfc-text-3); }
.call-parameter { padding: 12px 0; border-bottom: 1px solid var(--dfc-border); }
.call-parameter-head { display: flex; flex-wrap: wrap; gap: 8px; align-items: baseline; font-size: 12px; }
.call-argument { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-top: 8px; }
.call-argument .el-checkbox { margin-right: 0; }
.call-mode { flex: 0 0 150px; }
.call-value { flex: 1 1 240px; min-width: 0; }
.call-preview { white-space: pre-wrap; overflow-wrap: anywhere; padding: 12px; background: var(--dfc-surface-2); max-height: 180px; overflow: auto; }
@media (max-width: 600px) { .call-value { flex-basis: 100%; } }
/* ── 节点配置面板：列定义表格 / 主键索引 / 测试数据 / SQL 过滤 ───────── */
.mt4 { margin-top: 4px; }
.mini { width: 100%; min-width: 0; }
.grow2 { flex: 2 1 0; min-width: 0; }
.chk-line {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  color: var(--dfc-text-2);
  line-height: 1.8;
}
.note-warn {
  margin-top: 6px;
  padding: 6px 8px;
  border-radius: 6px;
  background: color-mix(in srgb, var(--dfc-warn) 12%, transparent);
  border: 1px solid color-mix(in srgb, var(--dfc-warn) 40%, transparent);
  font-size: 12px;
  line-height: 1.6;
  color: var(--dfc-text-1);
}
.cols-wrap {
  margin-top: 6px;
  overflow-x: auto;
}
.cols-table {
  width: 100%;
  border-collapse: collapse;
  table-layout: fixed;
  font-size: 12px;
}
.cols-table th {
  padding: 2px 4px;
  text-align: left;
  font-weight: 600;
  font-size: 11px;
  color: var(--dfc-text-3);
  border-bottom: 1px solid var(--dfc-line);
  white-space: nowrap;
}
.cols-table td {
  padding: 2px 4px;
  vertical-align: middle;
}
.cols-table .c-name { width: auto; }
.cols-table .c-type { width: 84px; }
.cols-table .c-null { width: 44px; }
.cols-table .c-del { width: 88px; }
.cols-table .c-biz { width: 104px; }
.cols-table .c-default { width: 96px; }
.cols-table .c-sample { width: 96px; }
.cols-table .c-pk { width: 38px; }
.cols-table .ell { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.cols-table td .el-checkbox { margin-right: 0; height: 18px; }
.idx-list { margin-top: 8px; display: flex; flex-direction: column; gap: 6px; }
.idx-row { display: flex; align-items: center; gap: 8px; }
.idx-row .field-label { width: 56px; flex: none; }
.idx-row .el-select { flex: 1; min-width: 0; }
.cols-table .col-name { display: flex; flex-direction: column; gap: 1px; min-width: 0; }
.cols-table .col-meaning { font-size: 11px; color: var(--dfc-text-3); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.cols-table .c-del .el-button + .el-button { margin-left: 6px; }
.cols-table .ctr { text-align: center; }
.cols-main td { padding-top: 6px; }
.cols-main + .cols-sub td { padding-top: 0; border-bottom: 1px dashed var(--dfc-line); }
.cols-sub td { padding-bottom: 6px; }
.cols-table .sub-grid {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 6px;
  margin-top: 4px;
}
.cols-table .sub-cell {
  display: flex;
  align-items: center;
  gap: 4px;
  flex: 1 1 45%;
  min-width: 0;
}
.cols-table .sub-cell > span {
  flex: 0 0 auto;
  font-size: 11px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}
.sub-box {
  margin-top: 6px;
  padding: 6px 8px;
  border: 1px dashed var(--dfc-line);
  border-radius: 6px;
}
/* ── v3 节点配置：紧凑表单（用户 1.1：标签—输入框不留大空白） ───────── */
.form-grid {
  display: grid;
  grid-template-columns: 76px minmax(0, 1fr);
  align-items: center;
  gap: 8px 10px;
  margin-bottom: 8px;
}
.form-grid > .field-label { font-size: 12px; color: var(--dfc-text-3); line-height: 1.4; text-align: right; padding-right: 2px; }
.form-grid > .span2 { grid-column: 1 / -1; }
.node-intro {
  margin: 2px 0 10px;
  padding: 8px 10px;
  border-left: 3px solid var(--dfc-primary);
  border-radius: 0 6px 6px 0;
  background: var(--dfc-surface-2);
  font-size: 12px;
  color: var(--dfc-text-2);
  line-height: 1.65;
}
.struct-row {
  display: grid;
  grid-template-columns: minmax(0, 1.1fr) 84px minmax(0, 1.4fr) auto auto;
  align-items: center;
  gap: 6px;
  padding: 5px 0;
  border-bottom: 1px dashed var(--dfc-line);
  font-size: 12px;
}
.struct-row.readonly { grid-template-columns: minmax(0, 1fr) 72px minmax(0, 1.3fr) auto; }
.struct-row .mono { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.struct-head { color: var(--dfc-text-3); font-size: 11px; border-bottom: 1px solid var(--dfc-line); padding-bottom: 3px; }
.param-card {
  margin-bottom: 0;
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
}
.param-head { display: flex; align-items: baseline; flex-wrap: wrap; gap: 2px 8px; margin-bottom: 4px; }
.param-name { font-size: 12px; font-weight: 600; color: var(--dfc-text); }
.param-doc { flex: 1 1 100%; font-size: 11px; color: var(--dfc-text-3); margin: 0 0 6px; line-height: 1.5; }
.param-body { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 8px; }
.param-body .bind-source { flex: 0 0 86px; width: 86px; }
.param-body .bind-node { flex: 1 1 120px; min-width: 0; }
.param-body .bind-field { flex: 1 1 110px; min-width: 0; }
.param-body .bind-value { flex: 1 1 140px; min-width: 0; }
.param-body .el-button { margin-left: auto; }
.index-row {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.6fr) 92px auto;
  align-items: center;
  gap: 6px;
  margin-bottom: 6px;
}
.index-name { width: 100%; }
.index-type { width: 92px; }
.clean-row { display: grid; grid-template-columns: 150px minmax(0, 1fr) minmax(0, 1fr) auto; gap: 6px; margin-bottom: 6px; align-items: center; }
.clean-kind { width: 100%; }
.dlg-grid { display: grid; grid-template-columns: 72px minmax(0, 1fr); gap: 8px 10px; align-items: center; }
.dlg-grid > .span2 { grid-column: 1 / -1; }
.hint-warn { font-size: 12px; color: var(--dfc-warn); line-height: 1.6; }
.nowrap { white-space: nowrap; }
.sep { color: var(--dfc-text-3); }
.gate-list { margin: 6px 0 0; padding-left: 0; list-style: none; }
.gate-item { font-size: 12px; line-height: 1.8; color: var(--dfc-text-2); }
.gate-step { font-size: 11px; color: var(--dfc-text-3); }
.cols-wrap { min-width: 0; }

/* ── 节点配置面板：卡片分组（2026-12 重做） ─────────────────────────── */
.cfg-card {
  border: 1px solid var(--dfc-line);
  border-radius: 10px;
  background: var(--dfc-surface);
  overflow: hidden;
}
.cfg-card-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  padding: 9px 12px;
  background: var(--dfc-surface-2);
  border-bottom: 1px solid var(--dfc-line);
}
.cfg-card-title { font-size: 12.5px; font-weight: 600; color: var(--dfc-text); letter-spacing: .01em; }
.cfg-card-desc { font-size: 11px; color: var(--dfc-text-3); text-align: right; line-height: 1.4; }
.cfg-card-tools { display: inline-flex; align-items: center; gap: 8px; margin-left: auto; }
.cfg-card-body { display: flex; flex-direction: column; gap: 10px; padding: 12px; }
.cfg-card-body > .form-grid { margin-bottom: 0; }
.cfg-card-body > .struct-row:last-child { border-bottom: 0; padding-bottom: 0; }
.cfg-card-body .el-alert { margin-top: 0; }
.cfg-card-body .el-alert { padding: 8px 10px; border-radius: var(--dfc-radius-sm); }
.cfg-card-body .el-alert__title { font-size: 12px; line-height: 1.55; }
.cfg-basic .cfg-card-head { background: var(--dfc-primary-soft); border-bottom-color: var(--dfc-primary-line); }
.cfg-basic .cfg-card-title { color: var(--dfc-primary); }
/* 窄标签栅格：基本信息卡与输入节点的「参数配置」卡共用（用户 18:21：两卡对齐一致）。
   标签与取值统一贴左（用户 2026-12-06：都靠左，不要居中）；标签列 76px→48px、列间距 10px→4px（用户 17:53：再靠左一点） */
.cfg-basic .form-grid > .field-label,
.cfg-params .form-grid > .field-label { text-align: left; padding-right: 0; }
.cfg-basic .form-grid,
.cfg-params .form-grid { grid-template-columns: 48px minmax(0, 1fr); column-gap: 4px; }
.cfg-overview .node-intro { margin: 0; background: var(--dfc-surface-2); }
.cfg-overview .node-intro-line { margin: 0; }
.cfg-overview .node-intro-line + .node-intro-line { margin-top: 4px; color: var(--dfc-text-3); font-size: 11px; }
/* 基本信息里的只读值（ID，标签只显示「ID」，48px 够用即不必缩写）：单行省略，长 ID 不撑破 48px 标签栅格 */
.basic-value { min-width: 0; font-size: 12px; color: var(--dfc-text-2); line-height: 1.5; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.cfg-file-row { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
/* 原生 file input 只作触发器（外观交给面板同款 el-button size="small"，用户 18:02 第 1 点） */
.cfg-file-row .file-input { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0 0 0 0); border: 0; opacity: 0; pointer-events: none; }
/* 已保存行数/字节在左、来源切换在右（用户 18:02 第 2 点） */
.cfg-file-status { min-width: 0; }
/* 上传文件：整块区域可点可拖，不再单独给按钮（用户 18:25） */
.cfg-dropzone { display: flex; align-items: center; justify-content: center; width: 100%; min-height: 84px; padding: 10px 12px; border: 1px dashed var(--dfc-line-strong); border-radius: var(--dfc-radius-xs); background: var(--dfc-surface-2); cursor: pointer; transition: border-color .15s, background .15s; }
.cfg-dropzone:hover { border-color: var(--dfc-primary); background: var(--dfc-primary-soft); }
.cfg-dropzone.is-disabled { cursor: not-allowed; opacity: .6; }
.cfg-dropzone-text { font-size: 12px; line-height: 1.6; color: var(--dfc-text-2); text-align: center; }
.cfg-dropzone-text.is-error { color: var(--dfc-danger); }
.cfg-file-chip-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin-top: 8px; }
.cfg-file-name { min-width: 0; max-width: 240px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.cfg-file-x { min-height: 0; padding: 0 2px; font-size: 14px; line-height: 1; }
/* 解析结果与「解析并保存」同行：失败 error 色、成功 success 色（用户 18:02 第 4 点） */
.cfg-inline-result { font-size: 12px; line-height: 1.5; min-width: 0; }
.cfg-inline-result.is-error { color: var(--dfc-danger); }
.cfg-inline-result.is-ok { color: var(--dfc-success); }
.cfg-inline-result.is-muted { color: var(--dfc-text-2); }
.cfg-btn-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.cfg-danger-link { color: var(--dfc-danger); }
.cfg-empty {
  padding: 14px 12px;
  border: 1px dashed var(--dfc-line-strong);
  border-radius: 8px;
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
  font-size: 12px;
  line-height: 1.7;
  text-align: center;
}
.cfg-empty-tips { display: flex; flex-direction: column; gap: 6px; width: 100%; margin-top: 4px; text-align: left; }
.cfg-empty-tip { display: flex; gap: 8px; font-size: 12px; line-height: 1.6; color: var(--dfc-text-2); }
.cfg-empty-tip b { flex: 0 0 60px; color: var(--dfc-text); font-weight: 600; }
.cfg-advanced-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.panel-empty { gap: 10px; }
.panel-empty .empty-box { width: 100%; padding: 26px 16px; gap: 6px; }
.panel-empty .empty-box .empty-icon { width: 40px; height: 40px; border-radius: 12px; font-size: 18px; }
.cfg-danger {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 10px 12px;
  border: 1px solid color-mix(in srgb, var(--dfc-danger) 32%, var(--dfc-line));
  border-radius: 10px;
  background: var(--dfc-danger-soft);
}
.cfg-danger-title { display: flex; align-items: center; justify-content: space-between; gap: 8px; font-size: 12px; font-weight: 600; color: var(--dfc-danger); }
.cfg-danger-row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.cfg-danger-copy { display: flex; flex-direction: column; gap: 2px; min-width: 0; }
.cfg-danger-label { font-size: 12px; font-weight: 600; color: var(--dfc-text); }
.cfg-danger .panel-hint { color: var(--dfc-text-3); }
</style>