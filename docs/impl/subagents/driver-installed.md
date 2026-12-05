# driver-installed 报告（驱动 `installed` 语义按真实安装态判定）

> 任务：`task-127` —— 差异台账 `docs/impl/文档与实现差异.md:91-93`「§3.1 第 7 条：驱动 installed 语义只到『表里可发现』，未按真实安装态判定（旧台账 :114）」。
> 执行人：子代理 driver-installed；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`；测试库固定 `dfc_test_t127`。
> 边界：只动 `dfc/runtime/connectors/driver_probe.py`（新增）、`dfc/services/meta/drivers.py`、`dfc/services/resource/sources.py`、`dfc/common/errors.py`、`tests/unit/test_errors.py`、`tests/unit/test_driver_installed.py`（新增）、`tests/integration/test_driver_missing_source.py`（新增）；未动 `dfc/runtime/step/`、`execution_inputs.py`、`dfc/services/model/`、`dfc/services/operator/`、`operators/builtin.py`、`test_runtime_step.py`、`test_runtime_worker.py`；未改 `docs/design/**` 与差异台账；未放宽/删除断言、未加 skip；未跑全量集成；未执行任何 git 命令。

## 0. 一句话结论

`installed` 原来只是 `importlib.util.find_spec(spec.driver_module)`（外加 `driver_module is None → True`），跑过一遍就知道它有三个洞：**不查版本**（`pymysql 0.9` 也算装了，可 `pyproject.toml` 要求 `>=1.1`）、**不查该驱动声明需要的扩展模块**、**资源绑定路径根本不探测**（`load_datasource` 只查 `dfc_datasource` 有没有这一行）。现在新增 `dfc/runtime/connectors/driver_probe.py` 做单一探测接缝（模块可导入 + 版本下限 + 扩展存在，可选 DSN 可达由调用方显式注入），`drivers.driver_installed` 委托它，资源来源规范化 `load_datasource` 在授权后、返回前调 `require_installed`：未安装即 `422 datasource.driver_missing`，**SELECT 之后没有任何写语句**。定向验证 45 passed（新 17 + errors 28）+ 集成 2 passed（新文件），相关回归 `test_datasource_catalog.py` 14 passed、`test_meta_api.py` 11 passed。

## 1. 定位结论（现有 `installed` 来自哪里、缺哪种探测）

| 问题 | 现状（改动前） | 位置 |
| --- | --- | --- |
| `installed` 的唯一来源 | `spec.driver_module is None → True`；否则 `importlib.util.find_spec(...) is not None`，仅捕 `ImportError/ValueError` | `dfc/services/meta/drivers.py:211-217`（改前） |
| 「登记表里有行」算什么 | `REGISTRY` 六项（postgresql/mysql/kafka/mongodb/redis/file）只声明模块名，**不参与安装判定**；能力对象 `capabilities()` 的 `driver_installed` 就是上面的布尔 | `dfc/services/meta/drivers.py:75-168`、`:218` 起 |
| 谁在消费它 | 数据源目录列举按 `caps["driver_installed"]` 拒绝（`dfc/services/meta/datasource.py:296`）；探测报告未装驱动（`dfc/services/meta/probe.py:145`）；契约成功对象里回 `capabilities.driver_installed`（`docs/design/接口契约.md:776`） | — |
| 缺的探测 | ① **版本**：`pyproject.toml` 声明 `pymysql>=1.1`、`psycopg[binary]>=3.1`，代码从不比较；② **扩展存在**：架构 `docs/design/数织云DFC架构设计.md:4867` 要求启动时核「可导入性与所需能力」，`DriverSpec` 没有扩展字段；③ **DSN 可达**：只在探测接口里由 `probe.py` 真连，`installed` 本身不判（这也是对的，见风险 5.3）；④ **资源绑定完全不探测**：`dfc/services/resource/sources.py:238` 的 `load_datasource` 只 `SELECT id,name,type ... FROM dfc_datasource` + `perm.assert_can`，于是「库里有 mongodb 行、机器没装 pymongo」能一路建出资源，直到刷新期才 `ConnError("driver_missing")` | 见左 |
| 契约口径 | `docs/design/接口契约.md:774`「配置保存不安装驱动、不自动访问客户系统」；`:146` `datasource.unsupported_type` 400；`:787` 首发白名单 | — |

定位时还核过：`tests/integration/test_meta_api.py:154-181` 的 `_pin_driver_installed`/`_pin_driver_missing` 是 **monkeypatch `drivers.driver_installed` 函数本身**，不 patch `find_spec`，所以把 `driver_installed` 改成委托探测不会破坏它们；`test_datasource_catalog.py:174` 也是 patch `capabilities`。这两条决定了改法可以落在 `drivers.driver_installed` 上而不必改测试。

## 2. 改法

1. **新增单一探测接缝** `dfc/runtime/connectors/driver_probe.py`（226 行）
   - `DriverRequirement(module, min_version=None, native=None, distribution=None)`：模块名、版本下限、声明需要的扩展模块、发行版名（`kafka` 模块来自 `kafka-python` 发行版）。
   - `REQUIREMENTS` 按 `drivers.REGISTRY` 的六个 key 各一条（`:75`）：postgresql `psycopg>=3.1`、mysql `pymysql>=1.1`（发行版 `PyMySQL`）、kafka `kafka`、mongodb `pymongo`、redis `redis`、file `None`。版本下限只写 `pyproject.toml` 真声明过的两条；kafka/mongodb/redis 在 `pyproject.toml` 没有可选依赖组，不臆造下限。
   - `probe(ds_type, *, requirement=None, reachable=None)`（`:142`）：模块 `find_spec` 不到 → `module_missing`；版本元数据缺失或低于下限 → `version_mismatch`（`_version_at_least` 用 `re.compile(r"\d+")` 取数字前缀补零比较，`>=` 含等）；`native` 声明了却找不到 → `native_missing`；只有前三关都过且调用方显式给了 `reachable` 才判 `unreachable`；`file` → `no_driver_required`。**从不导入驱动模块**（保留旧 docstring 的意图），也不连任何客源。
   - 两个模块级接缝 `_FIND_SPEC` / `_VERSION_OF`（`:93-95`）供单测换替身，三态可复现且不随本机装没装驱动漂移。
   - `installed(ds_type, module=None) -> bool`（`:192`）；`require_installed(ds_type, *, label="该类型", requirement=None)`（`:197`）未装时抛 `ApiError("datasource.driver_missing", f"{label}数据源的驱动{result.message}，…请先安装驱动后重试")`，文案只含原因（未安装/版本不匹配/缺少扩展/不可达），不含包名与堆栈。
2. **错误码登记（闭集，只追加）** `dfc/common/errors.py:91`：`"datasource.driver_missing": (422, "该类型数据源的驱动未安装或版本不匹配，请先安装驱动")`；`tests/unit/test_errors.py:310` 的 `EXTRA_REGISTERED_ERRS` 追加同名码。契约 §3.2 表未回填（按任务边界不改 `docs/design/**`），闭集一致性由 `test_errors.py` 的 `registered - CONTRACT_ERRS - EXTRA_REGISTERED_ERRS == set()` 兜住。
3. **语义收口** `dfc/services/meta/drivers.py:213-221`：`driver_installed(spec)` 保留 `driver_module is None → True`，其余委托 `driver_probe.installed(spec.key, spec.driver_module)`；删除不再使用的 `import importlib.util`，模块 docstring 同步改成「真实安装态（模块可导入 + 版本 + 扩展），不导入驱动模块」。
4. **资源绑定拦截** `dfc/services/resource/sources.py:34`（import）、`:268`（`load_datasource` 末尾、`perm.assert_can` 之后、`return found` 之前）：`driver_probe.require_installed(str(found.get("type") or ""))`。选在 `load_datasource` 而不是三个调用点（`sources.py:300`、`refresh.py:684`、`placement.py:278`）里各写一遍：它就是「被引用来源可用」的唯一闸口，upload/query 的创建、改源、手动刷新、计划启用都从这里过，且拒绝发生在任何 INSERT/UPDATE 之前（单测断言 `writes == []`、集成断言 `dfc_resource` 0 行）。

## 3. 文件与行号（改动落点）

| 文件 | 行 | 内容 |
| --- | --- | --- |
| `dfc/runtime/connectors/driver_probe.py` | `:40-45` | 原因闭集 `OK/NO_DRIVER_REQUIRED/MODULE_MISSING/VERSION_MISMATCH/NATIVE_MISSING/UNREACHABLE` |
| 同上 | `:57`、`:75` | `DriverRequirement`；`REQUIREMENTS` 六项 |
| 同上 | `:93-95` | 接缝 `_FIND_SPEC` / `_VERSION_OF` |
| 同上 | `:142`、`:192`、`:197` | `probe()` / `installed()` / `require_installed()` |
| `dfc/services/meta/drivers.py` | `:213-221` | `driver_installed` 委托探测；`:33` import；`:13-18` docstring 口径 |
| `dfc/services/meta/datasource.py` | `:296` | 既有消费点（未改）：目录列举读 `caps["driver_installed"]`，现在自动变成真实安装态 |
| `dfc/services/meta/probe.py` | `:145` | 既有消费点（未改）：探测报未安装驱动 |
| `dfc/services/resource/sources.py` | `:34`、`:254`、`:268` | import、docstring 增补「库里有行 ≠ 驱动已装」、`require_installed` 拦截 |
| `dfc/common/errors.py` | `:91` | `datasource.driver_missing` 422 |
| `tests/unit/test_errors.py` | `:310` | `EXTRA_REGISTERED_ERRS` 追加（闭集） |
| `tests/unit/test_driver_installed.py` | 全文 227 行、17 用例 | 三态 + 422 + 不落库 |
| `tests/integration/test_driver_missing_source.py` | 全文 132 行、2 用例 | 真实 PG 行 + 替身探测 |

## 4. 验证（真实命令与数字）

环境：`export DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=. DFC_TEST_DB=dfc_test_t127`，本地 python（未用 venv），`-o addopts="" -q -p no:cacheprovider`。

```
$ python -m pytest tests/unit/test_driver_installed.py tests/unit/test_errors.py -o addopts="" -q -p no:cacheprovider
45 passed in 1.35s
```

- 新文件 `tests/unit/test_driver_installed.py`：17 用例全绿。三态用替身钉死：装（`psycopg 3.3.9`）、没装（`find_spec → None` → `module_missing`）、版本不匹配（`3.0.9 < 3.1` → `version_mismatch`）、边界含等（`PyMySQL 1.1` 恰好等于下限）、发行版名与模块名不同（`kafka` 模块 + `kafka-python 2.0.2` 版本）、扩展缺失/存在、`file` 无需驱动、保存路径不做可达探测、`reachable=lambda: False` 才否决、`capabilities()['driver_installed']` 跟随真实态、`require_installed` 是 `datasource.driver_missing` 422 且文案不泄包名、`load_datasource` 三例（mongodb 未装 422 且 `writes == []` 且只有一次 `fetch_one`；postgresql 装了通过；file 通过）、`normalize_source` 未装 422 不写行、行不存在仍是 `common.bad_param`。
- `tests/unit/test_errors.py` 28 用例全绿：新码同时满足「已登记」「状态码 422 在 `ALLOWED_STATUS`」「message 不含 Traceback/psycopg/sqlalchemy/路径」三条闭集与泄露检查。

```
$ python -m pytest tests/integration/test_driver_missing_source.py -o addopts="" -q -p no:cacheprovider
2 passed in 8.75s
```

- `test_uninstalled_driver_is_rejected_and_nothing_is_persisted`：真实 PG 里插一条白名单内的 `mongodb` 数据源（凭据留空，根本走不到连接），把 `pymongo` 探测钉成「没装」→ `normalize_source` 抛 `datasource.driver_missing` 422；随后查 `dfc_resource WHERE source_ds_id = 'ds_drv_absent'` 为 **0 行**。直接证伪「先存配置、刷新才报 `ModuleNotFoundError`」的旧形态。
- `test_installed_driver_lets_the_same_source_through`：同一条数据源、同一段 SQL，只把探测翻成「装了 `pymongo 4.9.0`」→ 规范化通过并回 `{datasource_id, sql}`。证明 422 来自安装态而不是行内容或 SQL 守卫。

相关回归（顺带跑，确认委托探测没有打翻既有夹具）：

```
$ python -m pytest tests/integration/test_datasource_catalog.py -o addopts="" -q -p no:cacheprovider
14 passed in 50.63s
$ python -m pytest tests/integration/test_meta_api.py -o addopts="" -q -p no:cacheprovider
11 passed in 59.14s
$ python -m pytest tests/unit/test_loopback_allowlist.py -o addopts="" -q -p no:cacheprovider
4 passed in 1.51s
```

**一条已存在的红（与本次改动无关，已用「把探测整体短路」复现）**：`tests/integration/test_resource_sql_stage.py` 3 failed / 1 passed，失败信息是 `dfc.runtime.connectors.base.ConnError: encoding: 封块缺少冻结行 schema（§6.3.3 …）`，来自刷新期 `codec.pack` 的冻结 schema 前置条件。把 `driver_probe.installed` 与 `require_installed` 都替换成恒真/空操作后，同一文件仍是 **3 failed / 1 passed**，说明失败与本任务无关（另行归属任务处理）。本次未把它改绿，也未因它调整断言。

## 5. 未覆盖风险

1. **可达性（DSN）只做可选注入，未接任何调用点**：`probe(..., reachable=...)` 形态在单测里验证过，但生产路径没有传。这是刻意的——契约 `docs/design/接口契约.md:774` 明确「保存不安装驱动、不自动访问客户系统」，保存/绑定阶段不该连客户库；真正的连通性由 `dfc/services/meta/probe.py` 的显式探测承担。若后续要把「可达」纳入 `installed` 的默认口径，需要在契约层先裁决（保存时连不连），不在本任务内擅自改。
2. **版本下限只覆盖 pyproject 声明的两条**：kafka/mongodb/redis 在 `pyproject.toml` 没有可选依赖组，没有权威下限可抄，故 `min_version=None`（只判模块存在 + 扩展）。等依赖组补齐后应同步 `REQUIREMENTS`，否则「版本不匹配」对这三类仍不生效。
3. **扩展探测目前没有真实数据**：`native` 字段已实现并被单测覆盖（`fakedrv_ext`），但六类驱动都没声明扩展模块，等价于「扩展探测通路就绪、尚无声明」。真正的 native 扩展（如某些驱动的 C 加速器）要等驱动升级带进来才需要填。
4. **Python/OS/架构兼容未探测**：架构 `docs/design/数织云DFC架构设计.md:4866-4867` 还要求核 Python/OS/架构兼容性与「所需能力」；当前只做到「模块可导入 + 发行版版本 + 扩展存在」。`requires-python >=3.11` 这类约束依赖安装器，本模块不重复解释 `Requires-Python` 元数据。
5. **保存数据源本身仍允许**（只拦「把来源绑到它上面」）：契约 `:774` 说不安装驱动，所以 `POST/PUT /datasources` 不因未装驱动而拒；这与「不得把表里有行当已安装」并不矛盾——目录列举（`datasource.py:296`）与探测（`probe.py:145`）会把状态如实显示为不可用。若产品要求「保存时就 422」，属于契约变更，需另行裁决。
6. **错误码未回填契约 §3.2 表**：`docs/design/接口契约.md` 的错误码表里还没有 `datasource.driver_missing` 行（任务禁止改 `docs/design/**`）。闭集测试用 `EXTRA_REGISTERED_ERRS` 放行，属于「实现细化码」；文档任务应补该行，否则下一位读者会以为它是未登记码。
7. **runtime 侧 `ConnError("driver_missing")` 未与 422 对齐**：刷新/执行路径的缺驱动仍是连接器内部错误（`dfc/runtime/connectors/base.py:13` 等），没改成 `datasource.driver_missing`。本任务只拦「绑定入口」，执行期错误映射归执行面任务。
8. **未跑全量**：按要求只跑了上述定向文件与三条相关回归；其他用到 `drivers.capabilities()` 的集成文件（如系统状态、告警契约）未逐一跑。它们若不 patch `capabilities`，在本机会看到 kafka/mongodb/redis 从「装了」变「没装」——这是语义修正的预期结果，但值得在合入前用 CI 全量确认一次。

## 6. 复跑命令

```bash
cd /c/Users/black/Desktop/WorkerSpace/DFC
export DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=. DFC_TEST_DB=dfc_test_t127
python -m pytest tests/unit/test_driver_installed.py tests/unit/test_errors.py -o addopts="" -q -p no:cacheprovider
python -m pytest tests/integration/test_driver_missing_source.py -o addopts="" -q -p no:cacheprovider
python -m pytest tests/integration/test_datasource_catalog.py tests/integration/test_meta_api.py -o addopts="" -q -p no:cacheprovider
```
