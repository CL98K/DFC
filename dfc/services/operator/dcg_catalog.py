# -*- coding: utf-8 -*-
"""DCG 表达式函数的**冻结目录**：65 个唯一 canonical callable（架构设计 :5169 的 2026-12-07 裁决）。

为什么要有这份常量表：

- 设计要求 `dcg_dcg_function_version`/算子资产头覆盖源码白名单里的 **65 个唯一函数身份**
  （55 项 A 类行内、7 项 B 类高阶、4 项 C 类非确定，`$sort` 在 A/B 重叠一次；2.5.0 相对
  2.4.0 只新增 B 类高阶 `$groupby`），并且每个身份都要有 workspace/业务分类归属与一份
  不可变版本；
- 播种发生在服务启动路径（`ensure_builtin_operators`），**不能**在那个时刻 import 隔壁
  `DCG` 源码树：DCG 是独立工程、部署时不一定在本机，也不是本仓可 import 的依赖。所以
  这里把「机械导出」的**结果**固化成常量表，模块导入不依赖 DCG；
- 表格内容来自三处，逐项对得上：
  1. 白名单与别名 —— `DCG/dcg/jx/policy.py` 的 `ROW_FUNCS`/`HIGHER_ORDER`/
     `NONDETERMINISTIC`/`BARE_CALL_ALIASES`（身份与 A/B/C 归属）；
  2. 签名/出参/约束 —— 设计文档附录 C.1.2 的 65 行表（公开签名语义）；`$groupby` 的签名与
     语义取自 2.5.0 制品本身（`DCG/dcg/runtime.py` 的 `_gb`、`DCG/dcg/codegen.py` 的
     `"$groupby": ("_gb", 2)`），因为设计 :5169 明确「本文不猜测其签名」；
  3. 实现函数 —— `DCG/dcg/codegen.py` 的 `_FN`/`_HIGHER` 表指向的
     `DCG/dcg/runtime.py` 顶层 helper；`$lookup` 则冻结生成器 `_Gen.lookup_plan`（qualname 与实现摘要）。

重新生成：`DCG` 白名单变动时按同样三处重跑导出（`REEXPORT_STEPS` 记录了步骤），
不要手改单个条目——手改最容易漏项，而漏项正是这份表要防的事。

自检：`self_check()` 断言「65 个唯一身份 / A 55 / B 7 / C 4 / `$sort` 只算一次 /
分类合计 65 / 无裸名别名身份」，返回可断言的计数字典。

## 摘要口径（2.4.0 → 2.5.0 重导的实测记录）

- `POLICY_SHA256` / `RUNTIME_SHA256`：整文件 SHA256（`dcg/jx/policy.py`、`dcg/runtime.py`
  的原始字节），由已安装的 2.5.0 制品重算，可随时复核：

      python -c "import hashlib,dcg.jx.policy as p;print(hashlib.sha256(open(p.__file__,'rb').read()).hexdigest())"

- `REGISTRY_SHA256`：按 `dfc/common/dcg_manifest.py` 的键闭集
  （`schema_version/dcg_version/policy_sha256/runtime_sha256/functions/aliases`）复算，
  `functions` 由本模块的 `manifest_functions()` 生成（逐键口径见该函数 docstring），
  aliases 取 `POLICY_BARE_CALL_ALIASES` 的 `[别名, canonical]` 升序对，规范序列化用
  `dfc.common.dcg_manifest.hash_json`（RFC 8785 风格：键按 UTF-16 码元序、无空白）。
  复算入口 `recompute_registry_sha256()`，与常量一致由
  `tests/unit/test_dcg_catalog.py::test_registry_digest_matches_recorded_caliber` 断言。
- **2.4.0 的历史摘要 `f57a1b5a…97ad` 无法用现有数据复现，属「历史导出器产物、形状不可留档」**：
  仓库内没有导出器与归档清单（`git grep` 该摘要只命中本文件本身），DCG 侧也没有清单导出
  脚本；`signature`/`return_contract`/`semantics` 在清单里是**规范声明文本**，历史取值没有
  留下。已穷举上万种组合（callable_name 4 种 × classification_id 3 × signature 4 ×
  return_contract 3 × semantics 4 × implementation_files 5 × aliases 2 × dcg_version 2）
  仍不命中（文本变体笛卡尔积 11,520 组，另加数百组结构化 JSON 变体），
  因此不伪造、不硬凑：2.4.0 摘要只作为该目录版本的历史身份字面量存在，
  2.5.0 起按上面这套**已记录、可复算**的口径产生新值。
- **`ENVIRONMENT_SHA256` 本次未重算，保留 2.4.0 历史值**：它覆盖的 `environment`/`compiler`
  是**实际构建环境**的事实，设计 :5174 要求直接用冻结清单、「不得把未观测环境填成
  unknown」，:5171 禁止「以当前宿主环境替代实际构建环境」。本机既不是 2.5.0 制品的构建
  环境，也没有归档清单可查，重算任何值都只能是编造，故保持常量原值并在证据文件里记为
  未完成项，待真实构建产出清单后由版本流程替换。由此该常量（及其内嵌的 2.4.0
  `registry_sha256`）**不能**当作 2.5.0 实际执行环境的证明（设计 :5175 同旨）。

## 2.5.0 → 2.6.1 重导（2026-12-07，用户裁决「DCG 有高版本用高版本」）

- 制品：`C:/Users/black/Desktop/WorkerSpace/DCG/dist/dcg-2.6.1-py3-none-any.whl`（内置安装后
  `dcg.__version__ == "2.6.1"`）；按模块「摘要口径」重算：
  - `policy.py` / `runtime.py` 原始字节摘要与 2.5.0 **完全相同**
    （97820066…6819 / da6dc720…6e23）→ 55/7/4 白名单、`BARE_CALL_ALIASES`、99 个
    `runtime.SOURCE` helper 实现、`_FN`/`_HIGHER` 映射三处身份集合均未变；
  - `codegen.py` 变了：49a95f2d…7e5f → 86237894…f91a5，但 `_Gen.lookup_plan` 的
    `inspect.getsource` 字节未变，故 **65 个实现摘要逐一比对 0 差异**；
  - `$groupby` 签名仍为 `$groupby(array: A, function: F(value,index))`（`_HIGHER` 映射
    `('_gb', 2)`），`$sort` 仍指向 `_so`。
- 跟踪文件 `DCG/dcg/{codegen,runtime}.py` 有**未提交**的性能实验改动（`_so` 快路径、
  `_SO_FAST_N`），不在 2.6.1 制品里；本目录按「精确制品」口径只认 wheel，不认工作区源码。
  与制品比对时须 `DCG_SRC=<site-packages 目录>`（或解包 wheel），不要指向该工作区源码树，
  否则 `$sort` 摘要会误报不一致。
- `REGISTRY_SHA256` 因 `dcg_version` 键变化而重算为下方常量；`ENVIRONMENT_SHA256` 仍不可
  重算（本机不是 2.6.1 构建环境），保持历史值并继续标注不可作执行环境证明。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

__all__ = [
    "A_CLASS",
    "B_CLASS",
    "C_CLASS",
    "DcgCategory",
    "DcgFunction",
    "CATALOG",
    "CATEGORIES",
    "CATALOG_BY_OP",
    "IDENTITIES",
    "POLICY_ROW_FUNCS",
    "POLICY_HIGHER_ORDER",
    "POLICY_NONDETERMINISTIC",
    "POLICY_BARE_CALL_ALIASES",
    "REGISTRY_VERSION",
    "DCG_VERSION",
    "REGISTRY_SHA256",
    "ENVIRONMENT_SHA256",
    "POLICY_SHA256",
    "RUNTIME_SHA256",
    "CODEGEN_SHA256",
    "DFC_EXPRFUNCS_MISSING",
    "REEXPORT_STEPS",
    "identities",
    "by_op",
    "class_members",
    "categories",
    "catalog_digest",
    "manifest_functions",
    "manifest_registry_payload",
    "recompute_registry_sha256",
    "self_check",
]

A_CLASS = "A"
B_CLASS = "B"
C_CLASS = "C"


@dataclass(frozen=True)
class DcgCategory:
    """`ws_operator_builtin` 里的一条初始业务分类（设计 :5519 起的 8 行表）。"""

    id: str
    name: str
    description: str


@dataclass(frozen=True)
class DcgFunction:
    """一个 DCG 函数身份的冻结描述。

    - `op`：canonical `$name`，同时也是 `dfc_operator.op` 与
      `dfc_dcg_function_version.callable_name`（裸名别名不另建身份）；
    - `classes`：A/B/C 归属；`$sort` 同时属于 A 与 B（源码白名单如此，只在计数上去重）；
    - `signature`/`returns`/`constraints`：设计 C.1.2 的公开签名、出参与空值/错误边界；
    - `category_id`：初始业务分类（同一空间内真实存在的 `dfc_asset_classification` 行）；
    - `min_args`/`max_args`/`undefined_policy`/`deterministic`：冻结的 DCG 引擎合同，
      不与 DFC 注册表合并；例如 `$replace` 至少 3 参；`$lookup` 在 DFC 侧按接口契约
      `:999` 收紧为**恰 3 参**（上游 DCG 注册表允许 3..7 参，第 4—6 参的整行/策略扩展
      由画布 lookup 的 configuration_spec 表达，不是 DFC 表达式合同）；
    - `implementation_qualname`/`implementation_sha256`：DCG helper 或编译器方法的 qualname
      与其源码摘要，`dfc_dcg_function_version` 用它固定「这一版映射到哪份实现」。
    """

    op: str
    classes: tuple[str, ...]
    display_name: str
    signature: str
    returns: str
    constraints: str
    category_id: str
    min_args: int
    max_args: int | None
    undefined_policy: str
    deterministic: bool
    implementation_qualname: str
    implementation_sha256: str

    @property
    def is_higher_order(self) -> bool:
        """是否 B 类（以函数字面量为回调）。"""
        return B_CLASS in self.classes

    @property
    def is_nondeterministic(self) -> bool:
        """是否 C 类（不可常量折叠 / 不可公共子表达式共享）。"""
        return not self.deterministic


#: 源码白名单冻结副本（`DCG/dcg/jx/policy.py`）。顺序为 sorted，便于逐字比对。
POLICY_ROW_FUNCS: tuple[str, ...] = (
    "$abs",
    "$append",
    "$average",
    "$base64decode",
    "$base64encode",
    "$boolean",
    "$ceil",
    "$clone",
    "$contains",
    "$count",
    "$decodeUrl",
    "$decodeUrlComponent",
    "$distinct",
    "$encodeUrl",
    "$encodeUrlComponent",
    "$exists",
    "$floor",
    "$formatBase",
    "$formatInteger",
    "$formatNumber",
    "$fromMillis",
    "$indexOf",
    "$join",
    "$keys",
    "$length",
    "$lookup",
    "$lowercase",
    "$match",
    "$max",
    "$merge",
    "$min",
    "$not",
    "$number",
    "$pad",
    "$parseInteger",
    "$power",
    "$replace",
    "$reverse",
    "$round",
    "$single",
    "$sort",
    "$split",
    "$spread",
    "$sqrt",
    "$string",
    "$substring",
    "$substringAfter",
    "$substringBefore",
    "$sum",
    "$toMillis",
    "$trim",
    "$type",
    "$uppercase",
    "$values",
    "$zip",
)
POLICY_HIGHER_ORDER: tuple[str, ...] = (
    "$each",
    "$filter",
    # 2.5.0 新增：policy.HIGHER_ORDER 与 _HIGHER_ORDER_BASE 各加一项（源码顺序落在 $filter 之后）。
    "$groupby",
    "$map",
    "$reduce",
    "$sift",
    "$sort",
)
POLICY_NONDETERMINISTIC: tuple[str, ...] = (
    "$millis",
    "$now",
    "$random",
    "$shuffle",
)
#: 裸名别名 → canonical `$name`。别名**不是**新身份，不建资产头（设计 :5015）。
POLICY_BARE_CALL_ALIASES: dict[str, str] = {"abs": "$abs", "bool": "$boolean", "float": "$number", "int": "$number", "len": "$length", "str": "$string"}

#: DCG 注册表版本与摘要：源码白名单的规范摘要 + registry/环境摘要。
#: `dfc_dcg_function_version.registry_*` 用它固定「这一版目录来自哪份白名单」。
#: 摘要口径与历史差异见模块 docstring 的「摘要口径」一节。
DCG_VERSION = "2.6.1"
REGISTRY_VERSION = "dcg-2.6.1"
POLICY_SHA256 = "9782006663915ab02fc9f77700d57ae20b4cc91a6775713908e01ef2a9436819"
RUNTIME_SHA256 = "da6dc72099793e54f85394fdaf5eb7681ec8820a506cf58a8bc09c6bac706e23"
#: `dcg/codegen.py` 整文件摘要：清单里 `$lookup` 的实现文件在 codegen（`_Gen.lookup_plan`），
#: 其余 64 项都在 runtime，故两者都要留摘要。
CODEGEN_SHA256 = "86237894eb80e6fcbaf2ca8db05d3fc5e7c204b0cc453ee1b3d61faeda7f91a5"
REGISTRY_SHA256 = "d493238159c01298cf813afbc5371beab62e7ab65c40b3a84c13fc7f171064ac"
#: 2.4.0 的历史环境摘要，**本次未重算**（理由见模块 docstring 与证据文件「未完成项」）。
ENVIRONMENT_SHA256 = "59545b70e1e6c1d2ce5f752eedf336bfdcdc6d7cb9a6a0ac28a21cf284cb9465"

#: DFC 运行时注册表 `dfc.runtime.operators.exprfuncs` 里**缺**的 canonical 身份。
#: `$abs` 只有历史裸名 helper（`abs`，参数区间 0..N），不是 canonical 合同；本目录
#: 仍按设计 :5015 以 `$abs` 独立身份登记，实现指向 DCG 侧 `dcg.runtime._ab`。
DFC_EXPRFUNCS_MISSING: tuple[str, ...] = ("$abs")

#: 重新导出的步骤（人可复核；导出脚本本身不入库）。
REEXPORT_STEPS: tuple[str, ...] = (
    "1) 读 DCG/dcg/jx/policy.py 的 ROW_FUNCS/HIGHER_ORDER/NONDETERMINISTIC/BARE_CALL_ALIASES",
    "2) 读设计文档附录 C.1.2 的 65 行签名/出参/约束表；该表未给签名的新算子（$groupby）按 :5169 从制品导出",
    "3) 读 _FN/_HIGHER 映射 runtime helper；$lookup 单独定位 dcg.codegen._Gen.lookup_plan",
    "4) helper 用 runtime.SOURCE[helper]；lookup 用 inspect.getsource(_Gen.lookup_plan)，按 UTF-8 字节计算 SHA256",
    "5) 读设计文档附录 E.1.1 的 8 条初始分类，填 category_id",
    "6) POLICY_SHA256/RUNTIME_SHA256 用已装制品的 policy.__file__/runtime.__file__ 原始字节重算",
    "7) REGISTRY_SHA256 用 manifest_functions()+POLICY_BARE_CALL_ALIASES 组成 registry 负载后 make hash_json（recompute_registry_sha256()）",
    "8) ENVIRONMENT_SHA256 只能由持有实际构建环境清单（environment/compiler）的构建流程重算；本机不得替代",
)

CATEGORIES: tuple[DcgCategory, ...] = (
    DcgCategory(
        id="cls_dcg_string",
        name="字符串与编码",
        description="字符串处理、编码解码与文本检索类 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_number",
        name="数值与格式",
        description="数值解析、取整与格式图类 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_collection",
        name="集合与对象",
        description="数组/对象形态的读写、去重与查找类 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_logic",
        name="逻辑与类型",
        description="真值、存在性与类型判定类 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_aggregate",
        name="聚合",
        description="把一组数值归并成单值的 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_datetime",
        name="时间解析与格式",
        description="毫秒与 ISO 时间串互转的 DCG 函数",
    ),
    DcgCategory(
        id="cls_dcg_higher_order",
        name="高阶函数",
        description="以函数字面量为回调的 DCG 高阶函数",
    ),
    DcgCategory(
        id="cls_dcg_nondeterministic",
        name="非确定函数",
        description="同样入参不保证同样结果的 DCG 函数（不可常量折叠）",
    ),
)

CATALOG: tuple[DcgFunction, ...] = (
    DcgFunction(
        op="$abs",
        classes=('A',),
        display_name="绝对值",
        signature="$abs(number: N)",
        returns="N 或 U；单值",
        constraints="绝对值；`TypeError` → `U`，不额外拒绝布尔。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ab",
        implementation_sha256="cd79f43b5c4f8cfb853b0706dfa859c8a6f6f9fb12e5015c87801191f99ea5bd",
    ),
    DcgFunction(
        op="$append",
        classes=('A',),
        display_name="追加",
        signature="$append(left: A/V, right: A/V)",
        returns="A<V>，0..N 项",
        constraints="两侧按序列提升后拼接；`U` 当空序列，字符串/对象等可迭代值按其迭代项提升。",
        category_id="cls_dcg_collection",
        min_args=2,
        max_args=2,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._ap",
        implementation_sha256="bb43e5f6ecff7c7086a0829119510723cab03abf44b56bc50eab2790d0099d2d",
    ),
    DcgFunction(
        op="$average",
        classes=('A',),
        display_name="平均值",
        signature="$average(array: A<N>/N)",
        returns="N 或 U；单值",
        constraints="标量提升；跳过 `U`；仅整数/浮点元素，空集/其他类型（含布尔/`None`）→ `U`。",
        category_id="cls_dcg_aggregate",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._av",
        implementation_sha256="19c4a51d6b40b78fb3cde3fd04130d36950035e56a0437061226fc6a54015577",
    ),
    DcgFunction(
        op="$base64decode",
        classes=('A',),
        display_name="Base64 解码",
        signature="$base64decode(string: S)",
        returns="S 或 U；单值",
        constraints="宽松 Base64 解码；UTF-8 坏字节用替换字符；解码异常 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._b64d",
        implementation_sha256="172f47326b2bcc37582a9651615bbcf63e7777823f7e55c059ed124a696e914d",
    ),
    DcgFunction(
        op="$base64encode",
        classes=('A',),
        display_name="Base64 编码",
        signature="$base64encode(string: S)",
        returns="S 或 U；单值",
        constraints="UTF-8 编码为 Base64；类型/编码失败 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._b64e",
        implementation_sha256="57b0d8da0c7299af3a7a699e5d883bf92e9412ba6050cce692170224f04196b0",
    ),
    DcgFunction(
        op="$boolean",
        classes=('A',),
        display_name="转布尔",
        signature="$boolean(value: V)",
        returns="B 或 U；单值",
        constraints="使用 DCG 真值规则；`U` → `U`，`None` 为假。",
        category_id="cls_dcg_logic",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._B",
        implementation_sha256="2989f74e4f78caaa11e9ef5567e6e85c1808b188cea4f5b5048b7e3a284173f9",
    ),
    DcgFunction(
        op="$ceil",
        classes=('A',),
        display_name="向上取整",
        signature="$ceil(number: N)",
        returns="I 或 U；单值",
        constraints="向上取整；类型错误 → `U`，非有限数异常可传播。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ce",
        implementation_sha256="1ff3ca55f9c7b1dd907cef79a0a8b29da6c7ef1a40e193399886401532f63c71",
    ),
    DcgFunction(
        op="$clone",
        classes=('A',),
        display_name="深拷贝",
        signature="$clone(value: O/A)",
        returns="O/A，保持容器基数；或 U",
        constraints="深拷贝，元组转列表；顶层标量（含 `None`/`U`）→ `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._cl",
        implementation_sha256="27d84d337e089833388f763f93c850d10fe01801d4493615fe771b9486ca5441",
    ),
    DcgFunction(
        op="$contains",
        classes=('A',),
        display_name="包含判断",
        signature="$contains(container: S/A/O, value: V)",
        returns="B 或 U；单值",
        constraints="含 `U` → `U`；成员判断，数组可回退相等比较；不可容纳值时为假。",
        category_id="cls_dcg_collection",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._cn",
        implementation_sha256="c51a02ff96d9e33374b452484704b334418d09aafc453e25529c415a2a4a8812",
    ),
    DcgFunction(
        op="$count",
        classes=('A',),
        display_name="取项数",
        signature="$count(value: A/V)",
        returns="I 或 U；单值",
        constraints="数组计长度，其他已定义值计 1（含 `None`）；`U` → `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ct",
        implementation_sha256="0aa901ab9f91cd0a9df6d63973eeada95b29cc8d8b5d6f52f5ed557ca7f8db99",
    ),
    DcgFunction(
        op="$decodeUrl",
        classes=('A',),
        display_name="URL 解码",
        signature="$decodeUrl(string: S)",
        returns="S 或 U；单值",
        constraints="保留保留字符的转义；非字符串、坏百分号或 UTF-8 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._du",
        implementation_sha256="b0bdda0238b612fb97de7f613a7f6733860cd36a9ba177e8b3b2443dade17e01",
    ),
    DcgFunction(
        op="$decodeUrlComponent",
        classes=('A',),
        display_name="URL 组件解码",
        signature="$decodeUrlComponent(string: S)",
        returns="S 或 U；单值",
        constraints="URI 组件解码；类型/严格 UTF-8 解码失败 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ud",
        implementation_sha256="8a095c0e380e632951d942dd7caa917e6141ad7a5d1edc33cfb728caf0331373",
    ),
    DcgFunction(
        op="$distinct",
        classes=('A',),
        display_name="去重",
        signature="$distinct(value: A/V)",
        returns="A<V>，0..N 项；或原标量（含 None）/U",
        constraints="数组按 DCG 相等规则保序去重，布尔与数值区分；非数组原样返回。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ds",
        implementation_sha256="8676088b2b512909efed4b6a10ae4d5c7d1b2d65d09616ff89954a49f1596aaf",
    ),
    DcgFunction(
        op="$each",
        classes=('B',),
        display_name="逐项映射",
        signature="$each(value: O/A, function: F(value,key))",
        returns="A<V>，0..N 项；或 U",
        constraints="数组键为下标；跳过回调 `U`；非对象/数组 → `U`，回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ea",
        implementation_sha256="2c13d700a9086f45f79d6d700bd91f98bd545038bf675f7690b24f187fdc6850",
    ),
    DcgFunction(
        op="$encodeUrl",
        classes=('A',),
        display_name="URL 编码",
        signature="$encodeUrl(string: S)",
        returns="S 或 U；单值",
        constraints="保留 URI 保留字符；类型错误 → `U`，字符编码异常可传播。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._eu",
        implementation_sha256="d114a7737151a48b316d726816227f108633f096d22ee2e321b62761c50aa834",
    ),
    DcgFunction(
        op="$encodeUrlComponent",
        classes=('A',),
        display_name="URL 组件编码",
        signature="$encodeUrlComponent(string: S)",
        returns="S 或 U；单值",
        constraints="URI 组件百分号编码；类型错误 → `U`，字符编码异常可传播。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ue",
        implementation_sha256="513cffde732f0f99b1048f128cd2b958259e94e582057d45c7a2acf5c0681725",
    ),
    DcgFunction(
        op="$exists",
        classes=('A',),
        display_name="是否存在",
        signature="$exists(value: V)",
        returns="B；单值，不返回 U/None",
        constraints="仅 `U` 为假；`None`、空数组均为真。",
        category_id="cls_dcg_logic",
        min_args=1,
        max_args=1,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._ex",
        implementation_sha256="08789f19e4185411d575a9674577e65687e2a9889131f1fa91a5a783ed02ae1a",
    ),
    DcgFunction(
        op="$filter",
        classes=('B',),
        display_name="过滤",
        signature="$filter(value: A/V, function: F(value,index))",
        returns="A<V>，0..N 项；或 U",
        constraints="按 DCG 真值筛选；helper 输入 `U` 为 `U`，内联可为空数组；helper 捕获 `TypeError` 为 `U`，其他回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._fi",
        implementation_sha256="1739f63f46d9539f12665dc9b4f8fb006c56631bffe72051fc02ff7007fe4c35",
    ),
    DcgFunction(
        op="$floor",
        classes=('A',),
        display_name="向下取整",
        signature="$floor(number: N)",
        returns="I 或 U；单值",
        constraints="向下取整；类型错误 → `U`，非有限数异常可传播。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._fl",
        implementation_sha256="bd5d58dd22b55023706ead9bd77006cc2339b98888d92d2a112f5216d739ab28",
    ),
    DcgFunction(
        op="$formatBase",
        classes=('A',),
        display_name="进制转换",
        signature="$formatBase(number: N, radix: N=10)",
        returns="S 或 U；单值",
        constraints="仅 1—2 参，无第三个格式参数；数值截整数，进制 2..36；无效值 → `U`，非有限进制转换异常可传播。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._fb",
        implementation_sha256="a52d24a0d9b892398aa81e1926be3484625d24721e71551a9967b0e6c1cc1d75",
    ),
    DcgFunction(
        op="$formatInteger",
        classes=('A',),
        display_name="整数格式化",
        signature="$formatInteger(number: N, picture: S)",
        returns="S 或 U；单值",
        constraints="截整数；十进制掩码及 A/a/I/i/w/W/Ww 子集；非法格式/布尔/罗马输出超预算 → `U`。",
        category_id="cls_dcg_number",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._fgi",
        implementation_sha256="4a4b8cc33213d785b961c0c17a46a1c2c2fb23dabb246e381eb5314d499f3f94",
    ),
    DcgFunction(
        op="$formatNumber",
        classes=('A',),
        display_name="数字格式化",
        signature="$formatNumber(number: N, picture: S, options: O=U)",
        returns="S 或 U；单值",
        constraints="仅实现支持的格式图；缺省选项使用内置规则，对象中有效字符串选项覆盖；无效类型/格式 → `U`。",
        category_id="cls_dcg_number",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._fnm",
        implementation_sha256="6108f9c251c998a3f7858ddb237b17e7c3dc562e25b162772c4427ada4c8faf2",
    ),
    DcgFunction(
        op="$fromMillis",
        classes=('A',),
        display_name="毫秒转时间串",
        signature="$fromMillis(milliseconds: N, picture: S=U)",
        returns="S 或 U；单值",
        constraints="仅 1—2 参，无时区参数；省略/`None` 格式为 UTC 毫秒 ISO 串；无效日期/格式/布尔 → `U`。",
        category_id="cls_dcg_datetime",
        min_args=1,
        max_args=2,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._fms",
        implementation_sha256="3417f02af2b85636e37dea428a358d46035e8cb2c0233cea08126827e6680c2d",
    ),
    DcgFunction(
        op="$groupby",
        classes=('B',),
        display_name="分组",
        signature="$groupby(array: A, function: F(value,index))",
        returns="O<A<V>>，值为同组元素数组（键按首次出现顺序）；或 U",
        constraints="输入 `U` 返回 `U`；标量按单元素数组处理（`len()` 抛 `TypeError` 时提升为 `(value,)`）；回调键为 `U` 的元素跳过；键归一为字符串（`1` 与 `'1'` 同组），组内保持原序；回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._gb",
        implementation_sha256="d91706f3f1f4aad9687d90c601bd216fceb9c6ab0b5c678b84ed655fea31a20c",
    ),
    DcgFunction(
        op="$indexOf",
        classes=('A',),
        display_name="取位置",
        signature="$indexOf(string: S, substring: V)",
        returns="I 或 U；单值",
        constraints="仅两参，子串转字符串；未找到为 -1；子串 `None`/`U` 或输入无查找方法 → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ix",
        implementation_sha256="f8b72572d11b435763380dd260d4c8e690456ea5ddffb4a2f30469bfa9745361",
    ),
    DcgFunction(
        op="$join",
        classes=('A',),
        display_name="拼接",
        signature="$join(array: A/V, separator: S)",
        returns="S 或 U；单值",
        constraints="分隔符必选，`U`/`None` 当空串；标量提升，一层展开并跳过 `U`/`None`；输入为空值 → `U`；非法分隔符可能抛 `TypeError`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=2,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._jn",
        implementation_sha256="960dce969c2aed22edb0d5e7550738884a2655c08e30d142fffac4c5d5fe01b2",
    ),
    DcgFunction(
        op="$keys",
        classes=('A',),
        display_name="取键",
        signature="$keys(value: O/A)",
        returns="A<S>，1..N 项；或 U",
        constraints="对象键；数组递归收集并保序去重；空结果/其他输入 → `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ky",
        implementation_sha256="7040ede3005e5ac7156b5043bf8a7ce4f821f648bfac059328a823708009ea72",
    ),
    DcgFunction(
        op="$length",
        classes=('A',),
        display_name="取长度",
        signature="$length(value: S/A/O)",
        returns="I 或 U；单值",
        constraints="使用长度；无长度（含 `None`/`U`）→ `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ln",
        implementation_sha256="1dff8216a0a87481f7d4fd6e2b4950feaa074f455a93815728b1cbcd709b66fa",
    ),
    DcgFunction(
        op="$lookup",
        classes=('A',),
        display_name="关联查找",
        signature="$lookup(left_key: V, right_table: S, right_key: S/A<S>/null)",
        returns="列值 V（未中为 None）；整行与 one/first/all 由画布 lookup 配置表达（C.2.4），不是第 4—6 参",
        constraints="恰为 3 参（接口契约 :999）；第 4 及后续参数（column/mode/strategy/predicate）一律拒绝，画布策略/整行/命中标志另按 configuration_spec 与冻结执行器能力矩阵校验（C.2.4.3）；右表名与右键须满足固定 schema/已建索引约束。",
        category_id="cls_dcg_collection",
        min_args=3,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.codegen._Gen.lookup_plan",
        implementation_sha256="9ea5539d4f30cc6b11b565d46c855b21f7b9f1ead1cc899c31a236adf2a09190",
    ),
    DcgFunction(
        op="$lowercase",
        classes=('A',),
        display_name="转小写",
        signature="$lowercase(string: S)",
        returns="S 或 U；单值",
        constraints="Unicode 小写；无对应方法 → `U`（含 `None`）。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._lo",
        implementation_sha256="187111f71b39bf5df0aa655f8223fa59b0161f3d0b5f6a297c86e7a0856170e1",
    ),
    DcgFunction(
        op="$map",
        classes=('B',),
        display_name="映射",
        signature="$map(value: A/V, function: F(value,index))",
        returns="A<V>，0..N 项；或 U",
        constraints="helper 跳过回调 `U`，输入 `U` 返回 `U`；内联路径可保留回调 `U`，输入 `U` 可变空数组。两路径不承诺等价；回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._mp",
        implementation_sha256="aa06bb794611904ed700d7940df8a04570db5f2b2c165b1bb6d0ae15f0160c6a",
    ),
    DcgFunction(
        op="$match",
        classes=('A',),
        display_name="正则匹配",
        signature="$match(string: S, pattern: regex-literal, limit: N=U)",
        returns="A<O>，1..N 项；无匹配为 U",
        constraints="仅正则字面量，标志 i/m/s/x；缺省不限，限制截整数且须>0；非法模式/类型/限制 → `U`；每项含匹配文本、起点、捕获组。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._mt",
        implementation_sha256="208c03c4f65f44c701a22fe2fd07099cb3907b9cd6cc491071569bbb12125379",
    ),
    DcgFunction(
        op="$max",
        classes=('A',),
        display_name="最大值",
        signature="$max(array: A/V)",
        returns="V 或 U；单值，可为 None",
        constraints="与最小值同一候选规则，取最大；无候选 → `U`。",
        category_id="cls_dcg_aggregate",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._mx",
        implementation_sha256="b4df8730d94f7a7026575eb8d0901e7739ddc60a143fbac5c57a4e8e685043f7",
    ),
    DcgFunction(
        op="$merge",
        classes=('A',),
        display_name="合并对象",
        signature="$merge(value: A<O>/O)",
        returns="O（可空）或 U；单值",
        constraints="标量提升，跳过 `U`；后键覆盖前键；非对象元素 → `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._mg",
        implementation_sha256="5ae4a17bed7491d6b426e47bfd88b6383ce5ccf69a22bdf1d4ad32c9dd4b2510",
    ),
    DcgFunction(
        op="$millis",
        classes=('C',),
        display_name="当前毫秒",
        signature="$millis()",
        returns="I；单值，无 U/None 正常分支",
        constraints="无参；当前 epoch 毫秒；时钟异常不封装。",
        category_id="cls_dcg_nondeterministic",
        min_args=0,
        max_args=0,
        undefined_policy="propagate",
        deterministic=False,
        implementation_qualname="dcg.runtime._ms",
        implementation_sha256="fa9224427b5fa889d102166f470f56297e4b4e7b4b453d28ecfe9e60def439af",
    ),
    DcgFunction(
        op="$min",
        classes=('A',),
        display_name="最小值",
        signature="$min(array: A/V)",
        returns="V 或 U；单值，可为 None",
        constraints="标量提升；跳过布尔/`U` 及不可比较候选；无候选 → `U`；首候选为 `None` 时可返回 `None`。",
        category_id="cls_dcg_aggregate",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._mn",
        implementation_sha256="73f0f6ef6b4ad67a39c5747847710ed1370b5cc9b1775ecb4d8b964c0606625c",
    ),
    DcgFunction(
        op="$not",
        classes=('A',),
        display_name="逻辑取反",
        signature="$not(value: V)",
        returns="B 或 U；单值",
        constraints="对 DCG 真值取反；`U` → `U`，`None` 得真。",
        category_id="cls_dcg_logic",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._nt",
        implementation_sha256="602912f341e5ffec98075b2841eb7e32aeffda3526b1894d6c9738bb1f6c40e7",
    ),
    DcgFunction(
        op="$now",
        classes=('C',),
        display_name="当前时间",
        signature="$now()",
        returns="S；单值，无 U/None 正常分支",
        constraints="无参；UTC ISO 8601 毫秒时间串；时钟异常不封装。",
        category_id="cls_dcg_nondeterministic",
        min_args=0,
        max_args=0,
        undefined_policy="propagate",
        deterministic=False,
        implementation_qualname="dcg.runtime._nw",
        implementation_sha256="6b3e3b3483083f4a138e83e5db8937952ced303b12cefd9acc17d145682972ed",
    ),
    DcgFunction(
        op="$number",
        classes=('A',),
        display_name="转数值",
        signature="$number(value: V)",
        returns="N 或 U；单值",
        constraints="接受有限数、布尔及可解析数字串（含进制前缀）；`None`/`U`/无效串 → `U`。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._N",
        implementation_sha256="4f37fd76c7c888cbf75795adc1cc911a08eb16c93db6b6e60cecc7a5f43f34c1",
    ),
    DcgFunction(
        op="$pad",
        classes=('A',),
        display_name="补位",
        signature="$pad(value: V, width: N, char: S=\" \")",
        returns="S 或 U；单值",
        constraints="值转字符串；宽度截整数，正数右补、负数左补；无效/空填充串用空格；无效宽度或值为 `U` → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._pd",
        implementation_sha256="43fef566a285ca3a08aa4fc5b24130ac4acabf9608ebe5c930875e126735cf13",
    ),
    DcgFunction(
        op="$parseInteger",
        classes=('A',),
        display_name="整数解析",
        signature="$parseInteger(string: S, picture: S)",
        returns="I 或 U；单值",
        constraints="对应整数格式子集；类型/格式/解析失败 → `U`；不是通用数字解析器。",
        category_id="cls_dcg_number",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._pgi",
        implementation_sha256="ff31aeaf52f5a410f204b0ebbbb2416faf69cf82267c2ab3f561b32ec37b6fc1",
    ),
    DcgFunction(
        op="$power",
        classes=('A',),
        display_name="幂运算",
        signature="$power(base: N, exponent: N)",
        returns="N 或 U；单值",
        constraints="幂运算；类型、溢出、定义域错误 → `U`。",
        category_id="cls_dcg_number",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._pw",
        implementation_sha256="2df34e875166e1b0e343baf0d71dbc5a8f818fa149320384657f4c04fc1b41a8",
    ),
    DcgFunction(
        op="$random",
        classes=('C',),
        display_name="随机数",
        signature="$random()",
        returns="N；单值，无 U/None 正常分支",
        constraints="无参；随机值 [0,1)，不可复现。",
        category_id="cls_dcg_nondeterministic",
        min_args=0,
        max_args=0,
        undefined_policy="propagate",
        deterministic=False,
        implementation_qualname="dcg.runtime._rn",
        implementation_sha256="97cd58ad69e018e28b7d6b63e58375de1322f12b1912fe816da06abb5fb4df0a",
    ),
    DcgFunction(
        op="$reduce",
        classes=('B',),
        display_name="归约",
        signature="$reduce(array: A, function: F(acc,value), initial: V=U)",
        returns="V（可为 None）或 U；单值",
        constraints="无初值取首项；空数组返回初值或 `U`；helper 非数组 → `U`；回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._rd",
        implementation_sha256="a8565ba9ee762c493e7f076693d010e66d7a878fef37cc53c4b14eef9597df5a",
    ),
    DcgFunction(
        op="$replace",
        classes=('A',),
        display_name="文本替换",
        signature="$replace(string: S, pattern: S, replacement: V, limit: N=U)",
        returns="S 或 U；单值",
        constraints="普通文本替换；空模式返回原值；替换值 `U`/`None` 当空串；数值限制截整数，其他不限；类型错误 → `U`。",
        category_id="cls_dcg_string",
        min_args=3,
        max_args=4,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._rp",
        implementation_sha256="83fb44548073561025813504c26e38e228ff1255be6d315275695d307ae5a80e",
    ),
    DcgFunction(
        op="$reverse",
        classes=('A',),
        display_name="反转",
        signature="$reverse(value: A/V)",
        returns="A<V>，0..N 项；或 U",
        constraints="数组逆序；已定义标量包装为单元素数组（含 `None`）；`U` → `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._rv",
        implementation_sha256="48ded5828355af8bf0a141bec96461742972bc9f984c8ab43d351fedec8a4753",
    ),
    DcgFunction(
        op="$round",
        classes=('A',),
        display_name="四舍五入",
        signature="$round(number: N, precision: I=0)",
        returns="N 或 U；单值",
        constraints="银行家舍入，精度转整数；转换/算术错误 → `U`。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ro",
        implementation_sha256="0f01e870dce6ab21bc520f1cf81a30b87aab193a3972a74c4f6ecb909b86f90d",
    ),
    DcgFunction(
        op="$shuffle",
        classes=('C',),
        display_name="随机重排",
        signature="$shuffle(value: A/iterable)",
        returns="A<V>，保持输入长度；或 U",
        constraints="复制后随机重排；不可迭代输入（含 `None`/`U`）→ `U`。",
        category_id="cls_dcg_nondeterministic",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=False,
        implementation_qualname="dcg.runtime._sh",
        implementation_sha256="a98cb67350548b71a850229be5867c610387e70c8c21c23fb2a310ff566efedb",
    ),
    DcgFunction(
        op="$sift",
        classes=('B',),
        display_name="筛选对象",
        signature="$sift(object: O, function: F(value,key))",
        returns="O（可空）或 U；单值",
        constraints="按谓词真值保留键值；无对象方法 → `U`，其他回调错误传播。",
        category_id="cls_dcg_higher_order",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sf",
        implementation_sha256="e1b1b1842c709ff06333a6503035f559d167dfc047693b2f7bfcab096c0d513b",
    ),
    DcgFunction(
        op="$single",
        classes=('A',),
        display_name="取唯一项",
        signature="$single(value: A/V, predicate: F(value,index)=U)",
        returns="唯一项 V（可为 None）或 U；单值",
        constraints="标量提升，删除 `U`，可用谓词筛选；零项/多项 → `U`；回调错误传播。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=2,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._sg",
        implementation_sha256="b37ec81bb094932f5c5e55fec692c0103c274146d03c707c06491a3b3ad8ba0b",
    ),
    DcgFunction(
        op="$sort",
        classes=('A', 'B'),
        display_name="排序",
        signature="$sort(value: A/V, comparator: F(left,right)=U)",
        returns="A<V>，0..N 项；或 U",
        constraints="无比较器用默认排序；比较器真值表示右项应在前，并非数值比较器合同；`TypeError` → `U`，其他回调异常传播。",
        category_id="cls_dcg_higher_order",
        min_args=1,
        max_args=2,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._so",
        implementation_sha256="f366e385bf23e2081a1862741931ddb731edd0ab62108a0cd3231ab9c6c77142",
    ),
    DcgFunction(
        op="$split",
        classes=('A',),
        display_name="拆分",
        signature="$split(string: S, separator: S, limit: N=U)",
        returns="A<S>，0..N 项；或 U",
        constraints="缺省不限；限制截整数，负数/布尔/非数 → `U`；分隔符 `U`/`None` 当空串（按字符拆）；非字符串输入 → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._sp",
        implementation_sha256="4b2db2578727ae8e2b10bdfd2808c430c5cfa925cffbbd4abc999bd2a3375527",
    ),
    DcgFunction(
        op="$spread",
        classes=('A',),
        display_name="展开对象",
        signature="$spread(value: O/A/V)",
        returns="单键 O、A<V>（1..N 项）、原标量（含 None）或 U",
        constraints="对象拆单键对象，数组递归展开；单项可折叠，空结果为 `U`；非容器原样返回。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sr",
        implementation_sha256="1daad19e54586c331c3344a01e5d51a2dac593869fd16c2720c855e301cbdf7b",
    ),
    DcgFunction(
        op="$sqrt",
        classes=('A',),
        display_name="平方根",
        signature="$sqrt(number: N)",
        returns="N 或 U；单值",
        constraints="非负数平方根；负数、布尔及无效类型 → `U`。",
        category_id="cls_dcg_number",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sq",
        implementation_sha256="d4979820cb1317585662377b373474f49288b10ebe08f30e56d1527c39aed35d",
    ),
    DcgFunction(
        op="$string",
        classes=('A',),
        display_name="转字符串",
        signature="$string(value: V)",
        returns="S 或 U；单值",
        constraints="`U` → 空串，`None` → `\"null\"`；容器序列化；非有限数/序列化失败 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._S",
        implementation_sha256="8dbfdf846853c37c0fb210993bfef10d78c4fc426f384482a379470b03c49c89",
    ),
    DcgFunction(
        op="$substring",
        classes=('A',),
        display_name="截取子串",
        signature="$substring(string: S, start: N, length: N=U)",
        returns="S 或 U；单值",
        constraints="起点/长度转整数；负起点从尾部且裁边；省略取余串，长度≤0 为空串；转换/类型失败 → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=3,
        undefined_policy="receive",
        deterministic=True,
        implementation_qualname="dcg.runtime._ss",
        implementation_sha256="5dfa4f3870e50d4b5b7066c1508d2f08106f5a78b7ba8eb86470fd0c59715932",
    ),
    DcgFunction(
        op="$substringAfter",
        classes=('A',),
        display_name="取后缀",
        signature="$substringAfter(string: S, search: S)",
        returns="S 或 U；单值",
        constraints="首次匹配后缀；未找到返回原串；类型错误 → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sba",
        implementation_sha256="d2cdcc2bb112a1126ca2e0dd178619ed660d81a4bbf8d20a97a4cbc0270f0366",
    ),
    DcgFunction(
        op="$substringBefore",
        classes=('A',),
        display_name="取前缀",
        signature="$substringBefore(string: S, search: S)",
        returns="S 或 U；单值",
        constraints="首次匹配前缀；未找到返回原串；类型错误 → `U`。",
        category_id="cls_dcg_string",
        min_args=2,
        max_args=2,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sbb",
        implementation_sha256="08ab0af30e384917ce58f187b449abac42cb06fe55367aca67059737b5168d89",
    ),
    DcgFunction(
        op="$sum",
        classes=('A',),
        display_name="求和",
        signature="$sum(array: A<N>/N)",
        returns="N 或 U；单值",
        constraints="空数组为 0，`U` 输入为 `U`，数组内 `U` 跳过；对象及不可加元素抛 `TypeError`。",
        category_id="cls_dcg_aggregate",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._sm",
        implementation_sha256="a2ca297de033d8c0bd80cae9a75b72e2d93c80bb4c35e7bf00b370902edd929b",
    ),
    DcgFunction(
        op="$toMillis",
        classes=('A',),
        display_name="时间串转毫秒",
        signature="$toMillis(timestamp: S)",
        returns="I 或 U；单值",
        constraints="仅一参 ISO 8601；无时区按 UTC，秒小数截为毫秒；类型/解析失败 → `U`。",
        category_id="cls_dcg_datetime",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._tms",
        implementation_sha256="497406b70da8f48670e06ea13ea2d0167f6f135a6a17fd8fa1fb11ec024eb6b8",
    ),
    DcgFunction(
        op="$trim",
        classes=('A',),
        display_name="去空白",
        signature="$trim(string: S)",
        returns="S 或 U；单值",
        constraints="折叠连续空格、制表、换行、回车为一个空格，再去首尾空格；类型错误 → `U`。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._tm",
        implementation_sha256="95c21bd09e06d8d1d192fbe36811d617216792de741d79ead75b9c6449891368",
    ),
    DcgFunction(
        op="$type",
        classes=('A',),
        display_name="取类型",
        signature="$type(value: V)",
        returns="S 或 U；单值",
        constraints="返回 string/number/boolean/null/array/object；`U` → `U`。",
        category_id="cls_dcg_logic",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._ty",
        implementation_sha256="151df50857fc95661b511a3193ef380b336819ac859b38a5caf57a3dbc289a38",
    ),
    DcgFunction(
        op="$uppercase",
        classes=('A',),
        display_name="转大写",
        signature="$uppercase(string: S)",
        returns="S 或 U；单值",
        constraints="Unicode 大写；无对应方法 → `U`（含 `None`）。",
        category_id="cls_dcg_string",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._up",
        implementation_sha256="4265443b1e3372f75ab57848ca2b9a3c4d5c79ac00e24bf94bb3766b566ed123",
    ),
    DcgFunction(
        op="$values",
        classes=('A',),
        display_name="取值",
        signature="$values(object: O)",
        returns="A<V>，0..N 项；或 U",
        constraints="返回对象值（可含 `None`）；无对象取值方法 → `U`。",
        category_id="cls_dcg_collection",
        min_args=1,
        max_args=1,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._vl",
        implementation_sha256="2c1754064b0b214e0a4e6de23e8d29385f8748ed655cd0be937908b05d30a46e",
    ),
    DcgFunction(
        op="$zip",
        classes=('A',),
        display_name="拉链组合",
        signature="$zip(arrays: A...)",
        returns="A<A<V>>，0..最短输入长度项；或 U",
        constraints="接受0..N个数组或元组实参；无参或任一非数组/元组返回U；非空调用按最短输入组合。",
        category_id="cls_dcg_collection",
        min_args=0,
        max_args=None,
        undefined_policy="propagate",
        deterministic=True,
        implementation_qualname="dcg.runtime._zp",
        implementation_sha256="2536d8454092296ed1a452f9360c3059c5d14ef7c4b8dadb5f91e581acbc84aa",
    ),
)

CATALOG_BY_OP: dict[str, DcgFunction] = {item.op: item for item in CATALOG}
IDENTITIES: tuple[str, ...] = tuple(item.op for item in CATALOG)


def identities() -> tuple[str, ...]:
    """65 个 canonical 身份（注册顺序，去重后的源码白名单）。"""
    return IDENTITIES


def by_op(op: str) -> DcgFunction:
    """按 canonical `$name` 取目录项；未登记直接 `KeyError`（不做别名兜底）。"""
    return CATALOG_BY_OP[op]


def class_members(cls: str) -> tuple[DcgFunction, ...]:
    """某一类（A/B/C）的成员；`$sort` 会同时出现在 A 与 B 里。"""
    return tuple(item for item in CATALOG if cls in item.classes)


def categories() -> tuple[DcgCategory, ...]:
    """8 条初始业务分类（设计 E.1.1 顺序）。"""
    return CATEGORIES


def catalog_digest() -> str:
    """目录整体摘要：用于证明「库里那 65 行 = 这份冻结表」。"""
    payload = json.dumps(
        [
            {
                "op": item.op,
                "classes": list(item.classes),
                "category_id": item.category_id,
                "min_args": item.min_args,
                "max_args": item.max_args,
                "undefined_policy": item.undefined_policy,
                "deterministic": item.deterministic,
                "implementation_qualname": item.implementation_qualname,
                "implementation_sha256": item.implementation_sha256,
            }
            for item in CATALOG
        ],
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def manifest_functions() -> list[dict[str, Any]]:
    """registry 负载里的 `functions`：把目录机械投影成清单要求的 6 键条目。

    逐键口径（2.5.0 重导采用，模块 docstring「摘要口径」有出处）：

    - `callable_name` = `op`（canonical `$name`；裸名别名不建身份，只进 `aliases`）；
    - `classification_id` = `category_id`（业务分类归属）；
    - `signature` / `return_contract` / `semantics` = 目录里的签名、出参、语义约束文本；
    - `implementation_files` = 实现文件的原字节摘要：`[["dcg/runtime.py", RUNTIME_SHA256]]`，
      `$lookup` 例外（实现冻结在 `dcg/codegen.py` 的 `_Gen.lookup_plan`），取
      `[["dcg/codegen.py", CODEGEN_SHA256], ["dcg/runtime.py", RUNTIME_SHA256]]`（按路径
      UTF-8 字节升序）；两项都列，因为 codegen 是 runtime 的传递辅助代码（设计 :5173）。

    返回按 `callable_name` 的 UTF-8 字节序排好序的新列表，满足 `validate_manifest` 的序
    约束；元素是新 dict，改它不影响 `CATALOG`。
    """
    functions: list[dict[str, Any]] = []
    for item in CATALOG:
        if item.implementation_qualname.startswith("dcg.codegen."):
            implementation_files = [
                ["dcg/codegen.py", CODEGEN_SHA256],
                ["dcg/runtime.py", RUNTIME_SHA256],
            ]
        else:
            implementation_files = [["dcg/runtime.py", RUNTIME_SHA256]]
        functions.append(
            {
                "callable_name": item.op,
                "classification_id": item.category_id,
                "signature": item.signature,
                "return_contract": item.returns,
                "semantics": item.constraints,
                "implementation_files": implementation_files,
            }
        )
    functions.sort(key=lambda entry: entry["callable_name"].encode("utf-8"))
    return functions


def manifest_registry_payload() -> dict[str, Any]:
    """registry 摘要的载荷：键闭集与 `dfc.common.dcg_manifest.REGISTRY_PAYLOAD_KEYS` 一致。

    `dcg_version` 取制品包版本 `DCG_VERSION`（`dcg.__version__`），不复用 DFC 侧的
    `REGISTRY_VERSION` 前缀形式；`aliases` 取 `POLICY_BARE_CALL_ALIASES` 的
    `[别名, canonical]` 对并按别名升序。
    """
    from dfc.common.dcg_manifest import SCHEMA_VERSION

    return {
        "schema_version": SCHEMA_VERSION,
        "dcg_version": DCG_VERSION,
        "policy_sha256": POLICY_SHA256,
        "runtime_sha256": RUNTIME_SHA256,
        "functions": manifest_functions(),
        "aliases": [[alias, callable_name] for alias, callable_name in sorted(POLICY_BARE_CALL_ALIASES.items())],
    }


def recompute_registry_sha256() -> str:
    """用当前常量表复算 `REGISTRY_SHA256`（`dcg_manifest.hash_json` 的规范序列化）。

    2.4.0 的历史值由历史导出器产生、形状不可复现（见模块 docstring），从 2.5.0 起重导
    一律以本函数的结果为准；`tests/unit/test_dcg_catalog.py` 断言它与常量一致。
    """
    from dfc.common.dcg_manifest import hash_json

    return hash_json(manifest_registry_payload())


def self_check() -> dict[str, Any]:
    """自检：65 个唯一身份、A/B/C 数量正确、`$sort` 只算一次。

    返回可直接断言的计数字典；不一致抛 `AssertionError`（消息写清哪一处对不上）。
    这里只校验**表内部**的自洽，与 DCG 源码树逐字一致由
    `tests/unit/test_dcg_catalog.py` 在 DCG 存在时对源码复核。
    """
    ops = [item.op for item in CATALOG]
    assert len(ops) == len(set(ops)) == 65, f"身份数必须是 65 个唯一值：{len(ops)}/{len(set(ops))}"
    assert set(ops) == set(POLICY_ROW_FUNCS) | set(POLICY_HIGHER_ORDER) | set(POLICY_NONDETERMINISTIC), (
        "目录与冻结白名单不一致："
        f"多 {sorted(set(ops) - (set(POLICY_ROW_FUNCS) | set(POLICY_HIGHER_ORDER) | set(POLICY_NONDETERMINISTIC)))}，"
        f"少 {sorted((set(POLICY_ROW_FUNCS) | set(POLICY_HIGHER_ORDER) | set(POLICY_NONDETERMINISTIC)) - set(ops))}"
    )
    for op in ops:
        assert op.startswith("$"), f"身份必须是 canonical $name：{op!r}"
        assert op not in POLICY_BARE_CALL_ALIASES, f"裸名别名不建身份：{op!r}"
    a = {item.op for item in class_members(A_CLASS)}
    b = {item.op for item in class_members(B_CLASS)}
    c = {item.op for item in class_members(C_CLASS)}
    assert a == set(POLICY_ROW_FUNCS), f"A 类必须是 ROW_FUNCS：{sorted(a ^ set(POLICY_ROW_FUNCS))}"
    assert b == set(POLICY_HIGHER_ORDER), f"B 类必须是 HIGHER_ORDER：{sorted(b ^ set(POLICY_HIGHER_ORDER))}"
    assert c == set(POLICY_NONDETERMINISTIC), f"C 类必须是 NONDETERMINISTIC：{sorted(c ^ set(POLICY_NONDETERMINISTIC))}"
    assert len(a) == 55 and len(b) == 7 and len(c) == 4, (len(a), len(b), len(c))
    # `$sort` 在 A/B 重叠一次：并集只加一次，逐项计数才重复。
    assert a & b == {"$sort"}, sorted(a & b)
    assert len(a | b | c) == 65, len(a | b | c)
    assert len(a) + len(b) + len(c) - 1 == 65, "A+B+C 减去 $sort 的那一次重叠必须等于 65"
    cat_ids = {item.category_id for item in CATALOG}
    assert cat_ids == {item.id for item in CATEGORIES}, sorted(cat_ids ^ {item.id for item in CATEGORIES})
    per_cat = {cid: 0 for cid in cat_ids}
    for item in CATALOG:
        per_cat[item.category_id] += 1
    assert sum(per_cat.values()) == 65, per_cat
    for item in CATALOG:
        assert item.display_name and item.signature and item.returns and item.constraints, item.op
        assert item.implementation_qualname.startswith("dcg."), item.op
        assert len(item.implementation_sha256) == 64, item.op
        assert item.undefined_policy in ("propagate", "receive"), item.op
        assert item.deterministic is (C_CLASS not in item.classes), item.op
    return {
        "identities": len(ops),
        "class_a": len(a),
        "class_b": len(b),
        "class_c": len(c),
        "sort_overlap": len(a & b),
        "categories": len(CATEGORIES),
        "per_category": dict(sorted(per_cat.items())),
        "catalog_digest": catalog_digest(),
        "registry_version": REGISTRY_VERSION,
        "registry_sha256": REGISTRY_SHA256,
    }
