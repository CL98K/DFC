"""节点维护操作与进度事件（契约 §9.13.1、架构设计 §7.3.1 / 附录 A.1.6.1）。

**两个面：登记面在本模块，执行面在 `dfc/services/node/executor.py`。** 维护收敛为
「受控远程执行器 + 普通操作进度记录」：

- `POST /nodes/{id}/operations` 只在**短事务**内锁节点、校验权限 / CAS / 互斥 / 保护条件、
  保存操作与非秘密回执，**不在 API 事务或任何 GET 内连接目标或执行 OS 动作**
  （架构 :1460）；
- 三类 OS 动作由控制面固定执行器串行取出（行锁 + `FOR UPDATE SKIP LOCKED`）后异步
  执行（`dfc/cli/node_agent.py --execute-os-operations`，默认关闭）；**没有 worker 领取 /
  claim / ACK 协议**（契约 :1700）。控制面与目标之间只有 SSH / WinRM 两条固定通道。
- 本模块自身全程只写 `dfc_node_operation` / `dfc_node_operation_event` / `dfc_audit`
  三张表，**绝不**触碰 `dfc_node.heartbeat_at`、`dfc_node.sampled_at`、
  `dfc_node_report_cursor` 或任何 task lease —— 契约明确「received_at 只表示接收事实，
  不推进节点心跳、采样或任务 lease」。

**kind 是闭集（架构 :1459-1463、契约 §9.13.1）。** `install` / `stop` / `uninstall` 是
三类需远程执行的固定 OS 动作；`drain` / `resume` 只改平台侧调度状态，**不连目标**。
`deploy` 已由 `install` 取代，`upgrade` 已从闭集删除（迁移 0054 的
`dfc_node_operation_kind_check` 只保留 install/stop/uninstall/drain/resume）：升级不再
是一条独立操作，传 `upgrade` 视为未知 kind → 400 `node.operation_invalid`。产品只允许
这几个固定动作，不接受 shell、脚本或任意命令参数（执行器侧的固定步骤表见
`executor.STEP_ORDER`）。

**受理状态码按 kind 分档，`CREATED_STATUS` 是唯一出处（契约 §9.13.1 成功列）：`install`
201（原进度记录 `awaiting_report`）、`stop` / `uninstall` / `drain` 202、`resume` 200。**
同一 `operation_id` 同内容重放返回原记录与同一状态码。

**受理即冻结，执行前重核（架构 :1462）。** OS 动作创建时把两个值写进操作行：

- `credential_revision`：取自 `dfc_node.credentials_revision`（该列尚不存在时按 0
  冻结，见 `node_credential_revision`）；
- `host_identity`：JSONB，**不含任何凭据**，只含 ip / os / arch 与连接方式
  （见 `build_host_identity`）。

执行器在节点锁下用同一对函数重算并与冻结值比较，不一致就阻塞、不连接目标。
OS 用户名 / 口令**不进操作行、不进回执、不进审计、不进日志**：它们只在节点登记 /
改密时按 §9.5.7 加密落到 `dfc_node.os_username_cipher` / `os_password_cipher`，执行时
由 `credentials.decrypt_pair` 解到内存直接交给适配器（见 `executor.load_credentials`）。

**所有 kind 都要 `expected_control_revision`（架构 :1460）**：缺项 / 非正整数 → 400
`node.operation_invalid`；与当前 `control_revision` 不符 → 409 `node.control_conflict`
（控制类由 `_commit_control` 做 CAS，OS 类在创建时校验）。

**列存在性回退（迁移前后都能跑）。** `credential_revision`、`host_identity` 由 0038 补，
`service_action` 由 0039 补；本模块先探测 `information_schema`（`_has_column`，
只缓存「存在」这一结果），缺列时 INSERT 只写老列，迁移到位后同一段代码自动带上这些列，
因此本分支与迁移分支的落地顺序无关。

**安装目录与制品在受理时冻结（架构 :1459-1463、契约 :1688 / :1704）。** 安装归属
（装在哪、算谁的实例）**在节点登记时固定**，写进 `dfc_node.install_dir`（迁移 0056）。
受理请求**不接受** `install_dir` / `username` / `password` 或任何连接覆盖字段 —— 出现即
400 `node.operation_invalid`（`handler-conventions.md` §5），`stop` / `uninstall` /
`drain` / `resume` 同样不接受路径。`install` 一律取 `dfc_node.install_dir`：规范化
（去分隔符、Windows 盘符大写）后必须是目标机器的绝对路径、落在管理员允许的根内，且
不得是根目录 / 数据目录 / NATS store / 恢复目录，也不接受 `.` / `..` 穿越、UNC 共享与
符号链接逃逸。允许根与受保护目录**不是代码常量**：由部署配置
`DFC_NODE_INSTALL_ROOTS_LINUX` / `DFC_NODE_INSTALL_ROOTS_WINDOWS` /
`DFC_NODE_PROTECTED_PATHS` 给出（《部署与运维》:102-107，判定见 `install_policy` 模块），
**默认空清单 = 拒绝 `install`**（fail-closed），且只影响 `install` —— `stop` / `uninstall`
只沿用归属记录，不看允许根。规范化结果与本次要装的**制品版本 / 官方摘要**
（取自 `bootstrap.PLATFORM_ARTIFACTS` + `deploy/nats/SHA256SUMS` 的真实制品，不编造）
在同一事务里冻结进操作行，并参与「同号同内容」比较；`install` 受理成功时同事务写
`dfc_node_installation`（首次建行，之后只刷新制品版本），已登记且目录/实例不一致时 409
（不覆盖来路不明的既有实例）。

`install_dir` / `artifact_version` / `artifact_sha256` 由迁移 `0043_node_install_dir.sql`
补列，`install_policy_sha256`（本次受理所用策略的摘要）由迁移
`0044_node_local_claim.sql` 补列 —— 该迁移的 `ck_node_operation_install_policy` 要求
`install` 行非空（`NOT VALID`：历史行不校验，新行必须写），所以受理时真的写值，
策略一变同号重复提交就不再是同一个请求（契约 :1664、:1681）。
与 0038/0039 的差别是：这三列**读侧**也要用（同号同内容比较），所以要进
`_OP_COLUMNS`，不能只在 INSERT 时按列存在性临时带；服务启动先跑迁移，与 0026/0028
的列同口径。

**超时 / 副作用不明记 `unknown`，不盲重试（架构 :1466）。** `unknown` 既不是终态也不是
成功：它继续占单节点互斥（`ACTIVE_STATES`），按 `operation_id` 对账后由后续进度事件或
人工结清（见 `executor.mark_unknown`）。

**权限口径。** 写入 N-W+S（§9.13.1：「写入沿用普通用户运维鉴权 N-W + 且为 super」），
声明的矩阵行是 `("节点","上下线 / 调配额","maintenance")`，服务层再叠 `scope.assert_super`
才能表达前半句与后半句的联合断言（同 `identity.create_enrollment` 的做法）。查询 O
（只 super / auditor，§9.13.1 表格「O」）：矩阵行里 normal=none / auditor=read 已能挡住
普通用户，这里再判一次角色，与 `system/ops.py::assert_ops_read` 一致。

**落库映射（A.1.6.1 DDL 与 §9.13.1 请求字段不是一一对应，逐条说明）：**

1. `operation_id` 就是 `dfc_node_operation.id` 主键（契约「operation_id 为本机生成的 UUID」）。
2. 请求里的 `components` / `note`：A.1.6.1 的操作表原本**没有这两列**（0025 只落骨架），
   迁移 `0026_node_operation_payload.sql` 已按契约补上 `components JSONB` / `note TEXT`，
   所以现在能原样落库，`components` 也就成为「同号同内容」判定的组成部分
   （从 worker 改成 nats 这种真实差异必须 409，不能当重放返回旧记录）。
3. 事件请求的 `step_id` → `dfc_node_operation_event.step_name`。0074 已按架构
   A.1.6.1 把该列放开为可空：`step_id` 为空（「操作整体状态」）时落 **NULL**，非空时
   落 step_id 原文。这也是 `steps[]` 的分组键 —— 读侧一律用 `_text()` 归一，NULL 与
   空串都按「操作整体」处理，历史行（改造前落的是空串）无需回填。
4. 事件请求的 `status` → 该表的 `result` 列（列上 CHECK 是
   `waiting|running|succeeded|failed|unknown`，请求枚举是
   `running|succeeded|failed|unknown`，是前者的子集）。`waiting` 只能由本模块内部
   （初始步骤状态）使用，客户端不能提交。
5. 事件请求的 `safe_error_message` → `safe_error` 列；`safe_error_code` → 同名列。
6. 事件请求的字段落库（0026 已补列）：
   - `component` → `component`，`action` → `action`（上报原文）；
   - `started_at` / `finished_at` → 同名列，都是**节点本地**发生时间，绝不用
     `received_at`（服务器时钟）顶替；
   - `result`（成果摘要）→ `result_summary`。注意 0025 的 `result` 列已被状态枚举占用
     （见第 4 条），同名不同义，故摘要另立 `result_summary`，不改已有列名。
   未给值的字段一律落 NULL 并在响应里回 `null`（契约只对「时间未知为 null」给了口径，
   其余字段缺值同样不编造）。`delayed` **不是**上报方的自由度：它由
   `received_at - occurred_at > DELAYED_SECONDS` 派生（补报口径，依据契约「补报保留本地
   发生时间，received_at 只表示接收事实」），0074 之后**落库保存**（改造前是读时现算），
   所以读侧不必也不许再自己算一遍。请求里若显式带了 `delayed`，它与派生值必须一致，
   否则 400 —— 派生量不接受由上报方改写。
7. `event_seq`：契约返回它（GET events 按服务器 event_seq 分页）。0074 之后它**落库**：
   同一 `operation_id` 内严格递增，插入时在**同一条 INSERT 里**取
   `COALESCE(MAX(event_seq), 0) + 1`（三个写入面都持操作行锁 / 同一事务，因此不会撞号；
   唯一键 `uq_node_operation_event_seq(operation_id, event_seq)` 兜底）。与架构
   A.1.6.1 的 `GENERATED ALWAYS AS IDENTITY UNIQUE` 差异在于作用域：这里是「每个操作
   内递增」而不是全表自增，因为读法恒带 `operation_id` 过滤、接口只承诺展示排序
   （契约「event_seq 仅展示排序，不要求本机跨 boot 连续序列」），差异登记在 D-214。
   存量行由 0074 按改造前的 `(received_at, id)` 口径回填，游标语义与改造前一致。
   另：`dfc_node_operation_event.event_sha256` 记事件正文摘要（同事件异内容拒绝），
   历史行留 NULL 表示不可补算。

**单节点互斥（POST 撞上未结操作怎么办）——契约未明确，取最保守行为。**
`uq_node_active_operation` 是 partial 唯一索引：`node_id` 上 `state IN
('awaiting_report','running','unknown')` 只能有一行。架构 A.1.6.1 原文：
「未结或未知操作继续占单节点互斥，不按到期自动清理」；迁移 0025 同款注释
「单节点互斥：未结/未知操作只能有一个（设计：不按到期自动清理）」。契约 §9.13.1
的 POST 失败列只列了「同号同内容返回原记录 / 异内容 409 / 未知节点 404」，
**没有**写「同节点已有另一个未结操作」该如何响应。为了不破坏上面这条互斥语义
（否则 TWO 个未结操作会同时被接受，索引本身也会报错），本实现在
「同节点已有未结操作且 operation_id 不同」时返回 **409 `node.operation_conflict`**，
message 说清当前占用的 operation_id 与它的 state，让调用方先处置（补报 / 等终态 /
人工确认）。这是**实现取舍**，已在交付报告里列为「契约未明确」一项。
即便并发下绕过上面的预检，插入也会撞唯一索引，同样翻译成 409 而不是 500。

**状态机（不推断失败/成功）。** `dfc_node_operation` 的 CHECK 是
`(state IN ('succeeded','failed')) = (finished_at IS NOT NULL)`，所以终态必须带
finished_at，非终态必须为 NULL。没有报告时 state 恒为 `awaiting_report`、
`started_at` / `last_received_at` / `finished_at` 全为 NULL —— 离线或沉默**不推断**
失败/成功（契约「无报告或离线不推断失败/成功」）。`started_at` 只在收到第一条事件时
按该事件的本机 `occurred_at` 补写（这是「操作已开始」的事实，不是结论）。
终态之后到来的**新**事件一律 409（拒绝改写已结结果；契约未明确，同样列为取舍），
同 event_id 同内容的重送仍走幂等返回。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged, parse_paging
from dfc.services.auth import audit as audit_service
from dfc.services.node import bootstrap
from dfc.services.node import heartbeat
from dfc.services.node import install_policy
from dfc.services.node import node as node_service
from dfc.services.workspace import scope

#: 架构 :1460 / 契约 §9.13.1：三类**固定 OS 动作**（需远程执行；不接受 shell/脚本/任意参数）。
#: 迁移 0054 已把 `upgrade` 从 kind 的 CHECK 闭集里删掉：升级不是独立操作（对已登记
#: 安装目录重新 `install` 即覆盖安装），`upgrade` 按未知 kind 处理 → 400 `node.operation_invalid`。
OS_KINDS = ("install", "stop", "uninstall")
#: 控制类：只改平台侧调度状态，CAS `control_revision`，同事务改节点控制列，**不连目标**
CONTROL_KINDS = ("drain", "resume")
#: 固定组件拉起（契约 §9.13.1 / §9.13.2 `recover`）：只跑**已登记安装**包内的固定拉起
#: 入口，不安装、不同步、不升级、不覆盖配置、不重置 NATS store / 日志水位 / 任务材料；
#: 属进度类（远程执行、离线可补报、占单节点互斥、状态由进度事件推进）。
RECOVER_KINDS = ("recover",)
#: kind 闭集（`deploy` 已由 `install` 取代，架构 :1460）
KINDS = OS_KINDS + CONTROL_KINDS + RECOVER_KINDS
#: 进度类：离线可补报、占单节点互斥、状态由进度事件 / 执行器推进
#: （三类 OS 动作 + 固定组件拉起）
PROGRESS_KINDS = OS_KINDS + RECOVER_KINDS
#: 节点删除（下线）落库的服务动作：DELETE 只登记 `uninstall` 意图（契约 §9.13.1）。
#: 前端**不再**传 `service_action`：删除请求按节点事实自动分流 —— 从未安装成功、
#: 从未上报且没有进行中操作时直接清理记录（`state="deleted"`），否则登记卸载意图
#: （202）。分流与清理见 `dfc.services.node.abandon`。
SERVICE_ACTIONS = ("stop", "uninstall")
#: 控制操作回执里的控制字段（契约 §9.13.1「控制项另含」）
CONTROL_FIELDS = (
    "control_revision",
    "scheduling_disabled",
    "drain_operation_id",
    "safe_to_stop",
    "blocked_reasons",
)
#: 创建成功的 HTTP 状态（契约 §9.13.1 成功列）：install 201（原进度记录），
#: stop/uninstall/recover 202（受理后复用持久 drain 再执行；recover 只是「已持久受理
#: 的固定组件拉起操作，不表示组件就绪」），drain 202，resume 200。
CREATED_STATUS = {
    "install": 201,
    "stop": 202,
    "uninstall": 202,
    "recover": 202,
    "drain": 202,
    "resume": 200,
}
#: 契约 §9.13.1：components 为本次 report/worker/nats 组件列表（只这三个，不是任意组件名）
COMPONENT_VALUES = ("report", "worker", "nats")
#: 契约 §9.13.1：事件 status 封闭枚举（表里 result 还多一个内部值 waiting）
EVENT_STATUSES = ("running", "succeeded", "failed", "unknown")
#: 已结状态（与 `ck_node_operation_finished` 的终态集合一致）
TERMINAL_STATES = ("succeeded", "failed")
#: 占用单节点互斥的状态（与 `uq_node_active_operation` 的谓词一致）
ACTIVE_STATES = ("awaiting_report", "running", "unknown")
#: 契约 §9.13.1：操作列表 size ≤ 100（比 §4 通用上限 200 更紧）
MAX_LIST_SIZE = 100
#: 契约 §9.13.1：事件单请求 ≤ 16KiB
MAX_EVENT_BYTES = 16 * 1024
#: 事件列表 limit 上限
MAX_EVENT_LIMIT = 100
DEFAULT_EVENT_LIMIT = 50
#: 单字段文本上限（防把任意命令输出灌进来）
MAX_TEXT = 500
MAX_NOTE = 200
MAX_COMPONENTS = 16
#: 补报判定阈值：本机发生时间早于服务器接收时间超过该秒数即视为补报（见模块 docstring 第 6 条）
DELAYED_SECONDS = 60

# --------------------------------------------------------------------------- #
# install 的安装目录口径（架构 §7.3.1 第 1~3 条、契约 §9.13.1）
# --------------------------------------------------------------------------- #
#: 允许根与受保护目录清单**由部署配置给出**，不再是代码常量（D-139 的落地口径）：
#: `DFC_NODE_INSTALL_ROOTS_LINUX` / `DFC_NODE_INSTALL_ROOTS_WINDOWS`（JSON 绝对路径数组，
#: 默认 `[]` = 不允许 install）与 `DFC_NODE_PROTECTED_PATHS`（JSON 对象，键为已登记
#: 的 node_id，值为该节点的数据 / NATS store / 配置 / 恢复目录）。依据《部署与运维》:102-107、
#: 契约 :1664/:1681；判定与摘要见 `dfc.services.node.install_policy`。

#: 安装目录长度上限（Windows MAX_PATH 留出余量；只挡明显异常的长串）
MAX_INSTALL_DIR = 200
#: Windows 盘符绝对路径（`C:\...` / `C:/...`）
_WINDOWS_ABS_RE = re.compile(r"^[A-Za-z]:[\\/]")
#: Windows 路径非法字符（目录名里出现即拒，不交给 OS 去猜）
_WINDOWS_BAD_CHARS_RE = re.compile(r'[<>"|?*]')


#: 事件请求里**没有落库列**的字段（只进审计与响应派生，见模块 docstring）：
EVENT_DERIVED_FIELDS = ("component", "action", "result", "started_at", "finished_at", "delayed")

#: 契约 §9.13.1：「不收凭据、任意命令输出或客户数据」——按字段名拒绝
FORBIDDEN_KEYS = (
    "token",
    "password",
    "passwd",
    "secret",
    "credential",
    "credentials",
    "private_key",
    "privatekey",
    "authorization",
    "cookie",
    "command",
    "cmd",
    "stdout",
    "stderr",
    "output",
    "log",
    "logs",
    "env",
    "environment",
    "dsn",
    "connection_string",
    "customer_data",
    "rows",
    "data",
)

#: 本机生成的操作/事件号：8-4-4-4-12 十六进制 UUID（不限定版本，安装器自己生成）
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

_OP_COLUMNS = (
    "id, node_id, kind, state, created_by, retry_of, revision, created_at,"
    " started_at, last_received_at, finished_at, safe_error_code, confirmed_by, confirmed_at,"
    # 0026：契约 §9.13.1 请求里的 components/note（0025 无列，见模块 docstring 第 2 条）
    " components, note,"
    # 0028：控制面（drain/resume）列 —— 控制基线、被引用的排空操作、创建时固定的回执、
    # 以及停机安全性与其真实堵塞原因（见模块 docstring 第 8 条）
    " expected_control_revision, drain_operation_id, control_receipt,"
    " safe_to_stop, blocked_reasons,"
    # 0043：install 受理时冻结的非秘密安装参数（读侧参与「同号同内容」比较，
    # 所以必须是 _OP_COLUMNS 的一部分；见模块 docstring「安装目录与制品在受理时冻结」）
    " install_dir, artifact_version, artifact_sha256,"
    # 0044：受理时使用的安装目录策略摘要（允许根 + 该节点受保护目录的规范化 sha256）；
    # 读侧同样要它参与「同号同内容」比较，所以也在这里，理由同 0043
    " install_policy_sha256"
    # 0053 已删 `claimed_by` / `claimed_instance_id` / `claimed_boot_id` / `claimed_at` /
    # `claim_receipt`：契约 :1700 明写固定执行器执行已提交操作，**没有** worker 领取 /
    # claim / ACK 协议，本机面不再有「谁领取了这条操作」这回事，故这几列不再读写。
)
_EVENT_COLUMNS = (
    "operation_id, id, step_name, result, occurred_at, received_at,"
    " reported_by, recorded_by, component_version, safe_error_code, safe_error,"
    # 0026：契约 §9.13.1 事件里的 component/action/started_at/finished_at/result 摘要
    " component, action, started_at, finished_at, result_summary,"
    # 0074：架构 A.1.6.1 的 event_seq / delayed / event_sha256（落库口径见 docstring 第 7 条）
    " event_seq, delayed, event_sha256"
)


# --------------------------------------------------------------------------- #
# 连接适配（Database 与 `idempotency.run` 给的事务连接都可用）
# --------------------------------------------------------------------------- #
async def _fetch_one(handle: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(handle, "fetch_one"):
        return await handle.fetch_one(sql, params)
    cursor = await handle.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all(handle: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(handle, "fetch_all"):
        return list(await handle.fetch_all(sql, params))
    cursor = await handle.execute(sql, params)
    return list(await cursor.fetchall())


async def _execute(handle: Any, sql: str, params: Sequence[Any] = ()) -> int:
    if hasattr(handle, "fetch_one"):
        return int(await handle.execute(sql, params) or 0)
    cursor = await handle.execute(sql, params)
    return int(cursor.rowcount or 0)


# --------------------------------------------------------------------------- #
# 取值清洗
# --------------------------------------------------------------------------- #
def _text(value: Any) -> str:
    return "" if value is None else str(value)


def _ts(value: Any) -> str | None:
    """TIMESTAMPTZ 列 → 控制面时间文本；未知（NULL）如实回 null。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    text = str(value).strip()
    return text or None


def _invalid(message: str) -> ApiError:
    """契约 §9.13.1 的字段非法码（400 `node.operation_invalid`）。"""
    return ApiError("node.operation_invalid", message)


def _require_object(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise _invalid("请求体必须是 JSON 对象")
    return payload


def _reject_forbidden(value: Any, *, depth: int = 0) -> None:
    """拒绝凭据 / 命令输出类字段（§9.13.1「不收凭据、任意命令输出或客户数据」）。"""
    if depth > 3:
        raise _invalid("请求内容嵌套过深")
    if isinstance(value, dict):
        for key, child in value.items():
            if _text(key).strip().lower() in FORBIDDEN_KEYS:
                raise _invalid(
                    f"事件不接受字段 {key}（维护进度只收状态与脱敏原因，不收凭据/命令输出/客户数据）"
                )
            _reject_forbidden(child, depth=depth + 1)
    elif isinstance(value, list):
        for child in value:
            _reject_forbidden(child, depth=depth + 1)


def _uuid_field(payload: dict[str, Any], field: str) -> str:
    raw = payload.get(field)
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        raise _invalid(f"{field} 必填（本机生成的 UUID）")
    if not isinstance(raw, str) or not UUID_RE.match(raw.strip()):
        raise _invalid(f"{field} 必须是 UUID（8-4-4-4-12 十六进制）")
    return raw.strip().lower()


def _enum_field(payload: dict[str, Any], field: str, allowed: Sequence[str]) -> str:
    raw = payload.get(field)
    text = "" if raw is None else str(raw).strip()
    if not text:
        raise _invalid(f"{field} 必填，只能是 {'/'.join(allowed)}")
    if text not in allowed:
        raise _invalid(f"{field} 只能是 {'/'.join(allowed)}（收到 {text}）")
    return text


def _opt_text(payload: dict[str, Any], field: str, *, limit: int = MAX_TEXT) -> str | None:
    raw = payload.get(field)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise _invalid(f"{field} 必须是字符串")
    text = raw.strip()
    if not text:
        return None
    if len(text) > limit:
        raise _invalid(f"{field} 不能超过 {limit} 个字符")
    if any(ord(ch) < 0x20 and ch not in "\t\n" for ch in text):
        raise _invalid(f"{field} 不能包含控制字符")
    return text


def _components(value: Any) -> list[str]:
    """清洗 `components`：允许集内的去重小写列表，**按字典序排序**后返回。

    排序是判等需要：`components` 表达「本次要处理哪几个组件」，是无序集合，
    `["worker","nats"]` 与 `["nats","worker"]` 必须是同一份登记内容（否则同号
    重发会被误判成异内容而 409）。落库前也排序，保证库内表示唯一、比对稳定。
    """
    if not isinstance(value, list) or not value:
        raise _invalid("要处理的组件必填且不能为空（本次要处理的 report/worker/nats 组件列表）")
    if len(value) > MAX_COMPONENTS:
        raise _invalid(f"components 最多 {MAX_COMPONENTS} 项")
    collected: set[str] = set()
    for item in value:
        if not isinstance(item, str):
            raise _invalid("组件的每一项都必须是字符串")
        name = item.strip().lower()
        if name not in COMPONENT_VALUES:
            raise _invalid(f"组件 {item} 不在允许集 {'/'.join(COMPONENT_VALUES)} 内")
        collected.add(name)
    return sorted(collected)


def _components_of_row(row: dict[str, Any]) -> list[str]:
    """把已落库的 `components`（JSONB 数组 / NULL）还原成规范化列表，用于同内容比对。

    0026 之前的旧行是 NULL，视为空列表；库里若被写入脏形状（非数组）也让比对失败，
    不做任何猜测性修补。与 `_components` 一样去重、小写、**排序**后再比，避免仅
    顺序不同的同一集合被判成异内容。
    """
    raw = row.get("components")
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return [raw]
    if not isinstance(raw, list):
        return [str(raw)]
    return sorted({_text(item).strip().lower() for item in raw if _text(item).strip()})


def _time_field(payload: dict[str, Any], field: str, *, required: bool = False) -> datetime | None:
    """解析本机上报的时间（控制面 `%Y-%m-%d %H:%M:%S` 或 ISO-8601，含 `Z`）。"""
    raw = payload.get(field)
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        if required:
            raise _invalid(f"{field} 必填（本机发生时间）")
        return None
    if not isinstance(raw, str):
        raise _invalid(f"{field} 必须是时间字符串")
    text = raw.strip()
    try:
        return timeutil.parse(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise _invalid(f"{field} 不是合法时间（用 %Y-%m-%d %H:%M:%S 或 ISO-8601）") from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timeutil.TZ)
    return parsed


def _bool_field(payload: dict[str, Any], field: str) -> bool | None:
    raw = payload.get(field)
    if raw is None:
        return None
    if not isinstance(raw, bool):
        raise _invalid(f"{field} 必须是布尔值")
    return raw


# --------------------------------------------------------------------------- #
# 权限
# --------------------------------------------------------------------------- #
def assert_ops_read(user: dict[str, Any] | None) -> None:
    """O：整节点运维读只对内置 super / auditor 开放（§9.13.1「查询仅 O」）。"""
    role = (user or {}).get("role")
    if role not in ("super", "auditor"):
        raise ApiError(
            "auth.forbidden", "节点维护操作与进度查询只对超级管理员与审计员开放"
        )


# --------------------------------------------------------------------------- #
# DTO
# --------------------------------------------------------------------------- #
def _operation_summary(row: dict[str, Any]) -> dict[str, Any]:
    """POST 受理成功的响应体（契约 §9.13.1 第 1 行，字段逐字对齐）。

    状态码不在这里决定：调用方取 `CREATED_STATUS[kind]` —— `install` 201、
    `stop` / `uninstall` / `drain` 202、`resume` 200。
    """
    node_id = _text(row.get("node_id"))
    operation_id = _text(row.get("id"))
    return {
        "operation_id": operation_id,
        "node_id": node_id,
        "kind": _text(row.get("kind")),
        "state": _text(row.get("state")),
        "revision": int(row.get("revision") or 0),
        "created_at": _ts(row.get("created_at")),
        "events_url": f"/api/v1/nodes/{node_id}/operations/{operation_id}/events",
    }


def _int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _control_conflict(
    message: str, *, blocked_reasons: Sequence[dict[str, str]] | None = None
) -> ApiError:
    """控制基线 / 恢复前置不符（契约 §9.13.1 失败列）：409 `node.control_conflict`。

    `blocked_reasons` 是可选的**脱敏**阻塞项（每项只有 `code` 与人读原因，
    不含任何凭据、路径或内部栈），随 409 一并返回，调用方据此知道
    “还差什么”（契约 :1787）。注意：resume 的身份/心跳门禁不满**不在此列**——
    那条路径是受理后退回 `pending`，原因码放在 200 回执的 `blocked_reasons` 里
    （D-177 定稿）。
    """
    data = None
    if blocked_reasons is not None:
        data = {"blocked_reasons": list(blocked_reasons)}
    return ApiError("node.control_conflict", message, data=data)


def _control_baseline(body: dict[str, Any]) -> int:
    """所有 kind 必填的 `expected_control_revision`：正整数 CAS 基线（架构 :1460）。

    原来只有 drain/resume 要它；架构 :1460 明确「所有 kind 都须携带非空
    expected_control_revision」，三类 OS 动作也用它挡住执行期间的并发控制变更。
    """
    raw = body.get("expected_control_revision")
    if raw is None:
        raise _invalid(
            "必填节点控制版本号（提交前读到的节点控制版本号；"
            "每种节点操作都需要）"
        )
    if isinstance(raw, bool) or not isinstance(raw, (int, str)):
        raise _invalid("节点控制版本号必须是正整数")
    text = str(raw).strip()
    if not text.isdigit() or int(text) < 1:
        raise _invalid("节点控制版本号必须是正整数")
    return int(text)


def _drain_reference(body: dict[str, Any]) -> str:
    """resume 必填的 `drain_operation_id`：要恢复的那次排空操作号。"""
    raw = body.get("drain_operation_id")
    if not isinstance(raw, str) or not raw.strip():
        raise _invalid("恢复操作必填排空操作号（要恢复的那个排空操作）")
    text = raw.strip().lower()
    if not UUID_RE.match(text):
        raise _invalid("排空操作号格式不对（8-4-4-4-12 位十六进制）")
    return text


def _receipt_of(row: dict[str, Any]) -> dict[str, Any] | None:
    """控制回执：创建时固定，后续进度事件不改写（见模块 docstring 第 8 条）。"""
    raw = row.get("control_receipt")
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return None
    return raw if isinstance(raw, dict) else None


def _blocked_of_row(row: dict[str, Any]) -> list[Any]:
    """`blocked_reasons` 是 JSON 数组列；这里是「活列」读法（可被后台事实核对推进）。"""
    raw = row.get("blocked_reasons")
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    if not isinstance(raw, list):
        return []
    return list(raw)


def _replay(row: dict[str, Any]) -> dict[str, Any]:
    """控制操作「同号同内容」重放：原样返回创建时固定的回执，不再改任何控制列。"""
    receipt = _receipt_of(row)
    if receipt is None:
        # 理论上不会发生（控制操作创建即写回执）；真没有时退回当前行，不编造控制字段。
        return _operation_summary(row)
    return dict(receipt)


#: 迁移 0038 才补的操作列。缺列时下面这些函数整段回退（见模块 docstring「列存在性回退」）
OS_OPERATION_COLUMNS = ("credential_revision", "host_identity", "service_action")

#: 三类 OS 动作的固定连接方式（架构 :1464）：Linux 走 ssh，Windows 走 WinRM over HTTPS。
#: **只有这两条通道**，没有第三选项；`port` 是固定端口，不接受请求指定。
TRANSPORTS = {"linux": ("ssh", 22), "windows": ("winrm", 5986)}

#: `_has_column` 的进程内缓存：**只缓存「存在」**。缺列要每次重查，否则 0038 应用后
#: 同一进程仍会一直走回退分支（长跑的控制面进程不能撞这个坑）。
_PRESENT_COLUMNS: dict[tuple[str, str], bool] = {}


async def _has_column(handle: Any, table: str, column: str) -> bool:
    """`table.column` 是否存在（`information_schema`，限定当前 schema）。"""
    key = (table, column)
    if _PRESENT_COLUMNS.get(key):
        return True
    row = await _fetch_one(
        handle,
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = current_schema() AND table_name = %s AND column_name = %s",
        (table, column),
    )
    if row is None:
        return False
    _PRESENT_COLUMNS[key] = True
    return True


def node_credential_revision(node_row: dict[str, Any]) -> int:
    """`dfc_node.credentials_revision` 当前值；列缺失（0056 之前）按 0。

    冻结与重核都走这一个函数，保证「创建时冻结」与「执行前重核」用同一口径；
    列缺失时两边都读到 0，等于「没有凭据修订可核」，真正的连接门槛交给执行器
    的凭据可用性检查（`executor`：拿不到凭据就 fail-closed）。
    """
    value = node_row.get("credentials_revision")
    if value is None:
        return 0
    try:
        revision = int(value)
    except (TypeError, ValueError):
        return 0
    return revision if revision >= 0 else 0


def build_host_identity(node_row: dict[str, Any]) -> dict[str, Any]:
    """冻结用的 host identity（架构 :1462「创建操作固定…目标 host identity」）。

    **不含任何凭据**：只有节点标识、ip / os / arch 与固定连接方式。凭据本体由
    `dfc/services/node/credentials.py`（迁移 0038）单独保管，执行器按 revision 取用，
    这张 JSONB 里连用户名都不放。

    `os` 未登记时不猜：`connection.transport` 为 None、`verified` 为 False，执行器
    据此 fail-closed（架构 :1476「目标身份未验证…暂停破坏性动作」）。
    """
    os_name = (node_row.get("os") or "").strip().lower() or None
    transport, port = TRANSPORTS.get(os_name or "", (None, None))
    address = (node_row.get("ip") or "").strip() or None
    return {
        "node_id": _text(node_row.get("id")),
        "name": _text(node_row.get("name")) or None,
        "ip": address,
        "os": os_name,
        "arch": (node_row.get("arch") or "").strip().lower() or None,
        "connection": {"transport": transport, "port": port, "address": address},
        "verified": transport is not None and address is not None,
    }


def host_identity_core(identity: dict[str, Any] | None) -> tuple[Any, ...]:
    """比较用的身份核心：ip / os / arch 与连接方式。

    节点改名不算身份变化（改名不影响连到哪台机器、怎么连），所以 `name` 不参与比较。
    """
    if not isinstance(identity, dict):
        return ()
    conn = identity.get("connection")
    if not isinstance(conn, dict):
        conn = {}
    port = conn.get("port")
    try:
        port = int(port) if port is not None else None
    except (TypeError, ValueError):
        port = None
    return (
        (identity.get("ip") or "").strip().lower(),
        (identity.get("os") or "").strip().lower(),
        (identity.get("arch") or "").strip().lower(),
        (conn.get("transport") or "").strip().lower(),
        port,
    )


def frozen_host_identity(operation: dict[str, Any]) -> dict[str, Any] | None:
    """操作行里冻结的 host identity；没有（0038 之前创建 / 未冻结）返回 None。"""
    raw = operation.get("host_identity")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except ValueError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def has_credential_baseline(operation: dict[str, Any]) -> bool:
    """操作行是否**冻结**了凭据修订基线（`dfc_node_operation.credential_revision` 非空）。

    0058 恢复该列（可空），0058 之前受理的历史行没有基线。D-172 的裁定是服务层
    fail closed（`docs/impl/文档与实现差异.md:21`、`:103-108`）：**没有基线不等于基线是 0**，
    这类操作不允许执行，只能取消后重新受理。

    这是「有没有基线」的**唯一**判定：读值用 `operation_credential_revision`，是否可比
    一律先问这里，避免出现「读成 0 却又跳过比较」的双口径。
    """
    return operation.get("credential_revision") is not None


def operation_credential_revision(operation: dict[str, Any]) -> int:
    """操作行上**冻结**的凭据修订（0038 的 `credential_revision` 列）；没有该列/该值返回 0。

    ⚠️ 不能用 `node_credential_revision` 代读：那个读的是 `dfc_node.credentials_revision`
    （节点当前值，迁移 0056 加列），而操作行上的冻结列名是 `credential_revision`。混用会让
    冻结值永远读成 0，`executor.recheck_credential_revision` 于是把任何非 0 的当前值都判成「变了」。

    ⚠️ 这里对空值返回 0 只是「读值兜底」，**不代表可比**：空基线必须由
    `has_credential_baseline()` 拦下（D-172 服务层 fail closed），不要用 `== 0` 代替判定。
    """
    value = operation.get("credential_revision")
    if value is None:
        return 0
    try:
        revision = int(value)
    except (TypeError, ValueError):
        return 0
    return revision if revision >= 0 else 0


async def _read_optional_columns(handle: Any, operation_id: str) -> dict[str, Any]:
    """读 0038 才有的三列；都缺时返回空 dict（响应形状回到 0038 之前）。"""
    present = []
    for name in OS_OPERATION_COLUMNS:
        if await _has_column(handle, "dfc_node_operation", name):
            present.append(name)
    if not present:
        return {}
    row = await _fetch_one(
        handle,
        f"SELECT {', '.join(present)} FROM dfc_node_operation WHERE id = %s",
        (operation_id,),
    )
    return dict(row or {})


def _baseline_value(raw: Any) -> int | None:
    """把外部传入的 `expected_control_revision` 归一成正整数；不合法返回 None。"""
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw if raw >= 1 else None
    if isinstance(raw, str):
        text = raw.strip()
        if text.isdigit() and int(text) >= 1:
            return int(text)
    return None


def assert_control_baseline(node_row: dict[str, Any], expected: int) -> None:
    """OS 动作受理时的控制修订核对（架构 :1462「受理…重核节点/控制修订」）。

    不符合 → 409 `node.control_conflict`，绝不带着过期基线去连目标。
    """
    current = int(node_row.get("control_revision") or 0)
    if expected != current:
        raise _control_conflict(
            f"节点控制版本号已变为 {current}（提交时的版本号 {expected}）；"
            "请重新读取节点状态后再受理维护操作"
        )


def _dir_key(path: str, *, windows: bool) -> str:
    """路径比较键：统一分隔符、去尾部分隔符；Windows 风格路径不区分大小写。"""
    key = path.replace("\\", "/")
    while len(key) > 1 and key.endswith("/"):
        key = key[:-1]
    return key.lower() if windows else key


def _assert_install_dir_allowed(
    normalized: str,
    *,
    windows: bool,
    node_id: str,
    registered: dict[str, Any] | None = None,
    require_roots: bool = True,
) -> None:
    """允许根 / 受保护目录判定（架构 :1459、契约 :1664/:1681、《部署与运维》:102-107）。

    真正的口径在 `install_policy.check_install_dir`：默认空允许根即拒绝、受保护目录按
    `node_id` 取（缺清单即拒绝）、与受保护目录相同或互为祖先都拒绝（按路径段比较）。
    这里只把策略错误翻译成本模块的统一 400。

    `require_roots=False` 用在**维护期**（契约 :1694 / :1697）：允许根只在登记期与执行前
    重核判（契约 :1217），受理维护操作时不因为管理员事后撤掉允许根而拒绝；受保护目录仍然
    判，它保护的是数据本身。
    """
    try:
        install_policy.check_install_dir(
            normalized,
            windows=windows,
            node_id=node_id,
            registered=registered,
            require_roots=require_roots,
        )
    except install_policy.InstallPolicyError as exc:
        raise _invalid(str(exc)) from exc


def _reject_symlink_escape(
    normalized: str,
    *,
    node_id: str,
    registered: dict[str, Any] | None = None,
    require_roots: bool = True,
) -> None:
    """本机能解析时再挡一层符号链接 / 重解析点逃逸（架构 :1459）。

    控制面与目标常常不是同一台机器，**最终判定在执行器**：它在节点锁下用目标机上的真实
    路径重核，不一致就阻塞（架构 :1462）。这里只处理「控制面本机恰好能解析该路径」
    的情形（单机部署 / 同机安装），避免用符号链接把允许根指到别处。
    """
    windows = bool(_WINDOWS_ABS_RE.match(normalized))
    # 目标路径风格与本机不一致时无法解析，交给执行器在目标机上判定。
    if windows != (os.name == "nt"):
        return
    try:
        path = Path(normalized)
        if not path.exists():
            return
        real = str(path.resolve(strict=False))
    except (OSError, RuntimeError, ValueError):
        return
    real_normalized = real.rstrip("\\/") or real
    if _dir_key(real_normalized, windows=windows) == _dir_key(normalized, windows=windows):
        return
    # 解析结果变了：重新核一遍策略（允许根 / 受保护目录，按该节点口径）。
    _assert_install_dir_allowed(
        real_normalized,
        windows=windows,
        node_id=node_id,
        registered=registered,
        require_roots=require_roots,
    )


def normalize_install_dir(
    raw: Any,
    *,
    node_id: str,
    registered: dict[str, Any] | None = None,
    maintenance: bool = False,
) -> str:
    """校验并规范化**节点登记**的安装目录（契约 §9.13.1：install 沿用登记归属）。

    规范化口径（落库与幂等比较都用这个结果）：

    - 去首尾空白；必须是目标机器的**绝对**路径（Linux `/...`、Windows `C:\\...`）；
    - 拒绝根目录（`/`、`C:\\`）、空路径、`.` / `..` 穿越、UNC 共享、控制字符；
    - 去掉重复与尾部分隔符；Windows 盘符统一大写、统一用 `\\` 分隔。

    允许根与受保护目录这条口径**分两个时点**（契约 :1217、《部署与运维》:61
    「install 只用登记归属」）：

    - 登记期（`maintenance=False`，`create_node` 走 `install_policy`）：必须落在管理员
      允许的根目录内（部署键，默认空 = 拒绝），与该节点的受保护目录既不相同也不互为
      祖先，本机能解析时也不得经符号链接 / 重解析点逃逸；
    - 维护期（`maintenance=True`，本模块受理 install / stop / uninstall）：只看上面那些
      **与策略无关**的路径形态问题，**不按当前允许根重判** —— 管理员事后收紧或撤销允许
      根，不能让已经登记过的节点连停都停不了、卸载都卸载不了。归属是否被偷换由
      `_assert_install_dir_registrable` 比对安装登记表，最终由执行器在目标机上按真实路径
      重核（架构 :1462）。

    不合法一律 400 `node.operation_invalid`（请求字段问题，不是并发冲突）。
    """
    if not isinstance(raw, str):
        raise _invalid("节点登记的安装目录必须是目标机器上的绝对目录（字符串）")
    text = raw.strip()
    if not text:
        raise _invalid(
            "节点还没有登记安装目录：安装归属在节点登记时固定，install 只沿用登记"
            "的绝对安装目录（例如 /opt/dfc/nats）；请先登记节点的安装目录"
        )
    if len(text) > MAX_INSTALL_DIR:
        raise _invalid(f"安装目录过长（上限 {MAX_INSTALL_DIR} 个字符）")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        raise _invalid("安装目录不能包含控制字符")
    if text.startswith("\\\\") or text.startswith("//"):
        raise _invalid("安装目录不接受网络共享路径；请用目标机器的本地绝对路径")
    windows = bool(_WINDOWS_ABS_RE.match(text))
    if not windows and not text.startswith("/"):
        raise _invalid(
            "安装目录必须是目标机器上的绝对路径：Linux 以 / 开头，Windows 以盘符开头"
            "（如 C:\\DFC\\nats）"
        )
    parts = re.split(r"[\\/]", text[2:] if windows else text)
    if any(part in (".", "..") for part in parts):
        raise _invalid("安装目录不能包含 . 或 .. 路径段（不接受目录穿越）")
    segments = [part for part in parts if part]
    if not segments:
        raise _invalid(
            "安装目录不能是根目录：必须给出安装目录本身，例如 /opt/dfc/nats 或 C:\\DFC\\nats"
        )
    if windows:
        if _WINDOWS_BAD_CHARS_RE.search("".join(segments)):
            raise _invalid('安装目录不能包含 Windows 路径非法字符（< > " | ? *）')
        if any(part.endswith((" ", ".")) for part in segments):
            raise _invalid("安装目录的路径段不能以空格或点结尾（Windows 会静默去掉，容易被绕过）")
        normalized = text[:2].upper() + "\\" + "\\".join(segments)
    else:
        normalized = "/" + "/".join(segments)
    # 受保护目录任何阶段都判（压住数据/恢复目录就要拦住，与「允许装在哪」无关）。
    # 允许根只在登记期与执行前重核判（契约 :1217）；维护期受理时不再按当前允许根重判
    # （契约 :1694 / :1697），管理员事后收紧或撤销允许根不该让已登记节点无法维护。
    require_roots = not maintenance
    _assert_install_dir_allowed(
        normalized,
        windows=windows,
        node_id=node_id,
        registered=registered,
        require_roots=require_roots,
    )
    _reject_symlink_escape(
        normalized,
        node_id=node_id,
        registered=registered,
        require_roots=require_roots,
    )
    return normalized


#: 受理维护操作时**不接受**的归属 / 连接字段（契约 :1688「不接受 `install_dir`、
#: `username`、`password` 或其他连接覆盖字段，固定 OS executor 只使用节点登记的安装
#: 归属、SSH 端口和加密凭据」）。出现即 400，不静默忽略 —— 静默忽略会让调用方以为
#: 自己改到了。清单是契约 :1688「其他连接覆盖字段」的展开 —— 新增合法的连接字段
#: 必须同步这里，否则会被当成覆盖字段拒掉。
CONNECTION_OVERRIDE_FIELDS = (
    "install_dir",
    "install_path",
    "username",
    "user",
    "password",
    "passwd",
    "ssh_port",
    "winrm_port",
    "ip",
    "host",
    "address",
    "known_hosts",
    "host_key",
)


def _reject_connection_overrides(body: dict[str, Any]) -> None:
    """拒绝请求体里的安装目录 / 连接凭据覆盖字段（契约 :1688）。

    安装归属（装在哪、算谁的实例）在**节点登记**时固定，SSH / WinRM 凭据在登记或
    改密时固定；受理与执行都不接受覆盖。放在 `_reject_forbidden` 之前调用：
    `password` 也在通用禁收字段里，先给这条更具体的说明，才知道该去哪里改。
    """
    for field in CONNECTION_OVERRIDE_FIELDS:
        if field not in body:
            continue
        raw = body.get(field)
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            continue
        if field in ("install_dir", "install_path"):
            raise _invalid(
                "受理维护操作时不接受安装目录：安装归属在节点登记时固定，install 一律沿用"
                "节点登记的安装目录；要换目录请先按原目录卸载，再登记节点的新安装目录后"
                "重新安装"
            )
        if field in ("username", "user", "password", "passwd"):
            raise _invalid(
                f"受理维护操作时不接受连接用户名或口令（{field}）：SSH / WinRM 凭据在节点"
                "登记或改密时固定，受理与执行都不接受覆盖；请改用节点登记 / 改密接口更新凭据"
            )
        raise _invalid(
            f"受理维护操作时不接受连接覆盖字段（{field}）：目标地址、SSH / WinRM 端口、"
            "主机密钥与证书都在节点登记时固定，受理与执行都不接受覆盖；要改连接请走节点"
            "登记 / 改密接口"
        )


#: 受理请求的字段闭集（契约 :1688 的请求列）：`{operation_id,kind,components,note?,
#: expected_control_revision!,drain_operation_id?}`。多出来的字段一律 400 —— 通用命令、
#: 脚本、任意路径参数都在这里被挡掉，不静默忽略。闭集是契约 :1688 请求列的落地 ——
#: 设计新增合法请求字段时必须同步这里，否则会被判成未知字段。
REQUEST_FIELDS = (
    "operation_id",
    "kind",
    "components",
    "note",
    "expected_control_revision",
    "drain_operation_id",
)


def _reject_unknown_fields(body: dict[str, Any]) -> None:
    """拒绝请求字段闭集之外的键（契约 :1688「不接收通用命令、脚本或任意路径参数」）。"""
    unknown = sorted(str(key) for key in body if key not in REQUEST_FIELDS)
    if not unknown:
        return
    raise _invalid(
        f"受理维护操作时不接受字段 {'、'.join(unknown)}：一次受理只带操作号、类型、组件、"
        "备注、控制基线与排空操作号，不接受通用命令、脚本或任意路径参数"
    )


async def _assert_recoverable(conn: Any, node_id: str) -> None:
    """recover 的受理前提：该节点有**可核实的当前安装归属**（契约 §9.13.2）。

    「无安装不得以 recover 代替 install」：`dfc_node_installation` 里没有行、或行里
    没有安装目录，就不能受理 —— 找不到「包内固定拉起入口」可跑，也不能顺手装一次。
    归属是否被换成别人的目录由既有 `_assert_install_dir_registrable` 负责（install 时
    已比对过）；这里只核「有归可查」，不重新判允许根（维护期口径，见 `_install_dir_of`）。
    节点被删除/修改意图占用、控制修订不符等冲突仍由既有互斥与 `assert_control_baseline`
    负责，本函数不重复判定。
    """
    row = await _fetch_one(
        conn,
        "SELECT install_dir, artifact_version FROM dfc_node_installation WHERE node_id = %s",
        (node_id,),
    )
    # 只认**安装登记表**：`dfc_node.install_dir` 是登记期归属，安装动作真正落过盘才算
    # 「有归可查」——只在节点行上填了目录、没有安装记录的节点不能靠 recover 补装。
    install_dir = _text((row or {}).get("install_dir"))
    if not install_dir:
        raise ApiError(
            "node.control_conflict",
            f"节点 {node_id} 没有可核实的当前安装，recover 不会代替 install：请先完成安装",
        )


def _install_dir_of(node_row: dict[str, Any], kind: str, *, node_id: str) -> str | None:
    """本次操作要用的安装目录：`install` 取**节点登记**的归属，其它 kind 没有目录。

    来自 `dfc_node.install_dir`（迁移 0056，节点登记时固定；契约 :1688），请求体
    既不能给也不能改。规范化用**维护期**口径（`maintenance=True`）：只核路径形态，
    不拿当前允许根重判 —— 允许根在登记期（`install_policy`）已经判过，事后被收紧或
    撤销不该让已登记的节点无法维护（契约 :1694 / :1697、《部署与运维》:61）。归属
    有没有被换掉由 `_assert_install_dir_registrable` 比对安装登记表，落库与冻结的都是
    规范化后的形式（幂等比较、执行前重核都用同一份口径）。
    """
    if kind != "install":
        return None
    return normalize_install_dir(
        node_row.get("install_dir"),
        node_id=node_id,
        registered=install_policy.registered_paths_from_node(node_row),
        maintenance=True,
    )


#: 各平台安装时**落在安装目录之外**的受保护配置：Linux 的 nats.conf 在 /etc/dfc
#: （deploy/nats/install.sh:36-38）；Windows 的 nats.conf 由 install.ps1:101 写进安装
#: 目录本身，所以没有额外的静态路径 —— 安装目录已经在受保护集合里。
_NATS_CONF_PATHS: dict[str, tuple[str, ...]] = {
    "linux": ("/etc/dfc/nats.conf",),
    "windows": (),
}

#: `deploy/nats/SHA256SUMS` 的解析缓存（部署期制品，进程生命周期内只读一次）
_SHA256SUMS_CACHE: dict[str, str] | None = None


def _nats_sha256sums() -> dict[str, str]:
    """读 `deploy/nats/SHA256SUMS`（`<sha>  <文件名>`，容忍 `*` 前缀与坏行）。

    复用 `bootstrap._sums` 的解析口径，保证同一份清单只有一种读法。读不到就是空表，
    于是 `_frozen_artifact` 按「制品 / 校验和缺失」fail-closed —— 绝不猜一个摘要落库。
    """
    global _SHA256SUMS_CACHE
    if _SHA256SUMS_CACHE is None:
        _SHA256SUMS_CACHE = bootstrap._sums(
            Path(str(config.BASE_DIR)) / "deploy" / "nats"
        )
    return _SHA256SUMS_CACHE


def _frozen_artifact(node_row: dict[str, Any]) -> tuple[str, str, tuple[str, ...]]:
    """install 受理时冻结的制品版本、官方摘要与受保护路径（架构 :1458）。

    来源是 `bootstrap.plan`（`deploy/nats/` 的真实文件 + 官方 `SHA256SUMS`），不编造：

    - 节点未登记 os/arch → 直接抛 `bootstrap.plan` 的 409 `node.platform_unset`
      （节点不满足安装前置，不是请求字段非法）；
    - 平台在矩阵里但安装链没闭合（`supported=false`，当前是 Windows amd64）→ 400
      `node.platform_unsupported`，文案带 `platform.reason`（契约 `:1316`
      「`supported=false` 表示登记平台尚无完整受支持制品或运行前置条件；此时不得受理
      安装」，且「Windows 在 WinRM HTTPS 与包内 WinSW 生命周期入口完成实现和验收前必须
      为 `supported=false`」）；
    - 自举源码包当前不可取（`source_bundle.available=false`）→ 400，同样不受理
      （契约 `:1318`「安装仅在 `available=true` 且 `supported=true` 时受理」）；
    - 制品缺失或校验和为空 → 400，让调用方先把制品放好再受理，绝不用猜的摘要落库
      （0043 的 CHECK 也不允许空制品）。
    """
    # 平台口径只有一个来源：`bootstrap.plan` 负责「未登记平台 / 矩阵外平台」这两个节点
    # 前置错误（分别是 409 / 400）；制品事实再按平台从 `PLATFORM_ARTIFACTS` 取，摘要取
    # 官方清单。它没有覆盖的是「矩阵内但安装链未闭合」的那一类 —— 那里 `plan` 只回
    # `supported=false`，不抛错，所以安装受理必须自己判，否则会受理一个按 §9.5.7 根本无法
    # 执行完的平台（`connect_verify` 才撞 `os.transport_unavailable`，操作卡在未结态）。
    plan = bootstrap.plan(node_row)
    platform = plan.get("platform") or {}
    os_name = _text(platform.get("os")).strip().lower()
    arch = _text(platform.get("arch")).strip().lower()
    if platform.get("supported") is False:
        reason = _text(platform.get("reason")).strip() or bootstrap.PLATFORM_UNSUPPORTED_MESSAGE
        raise ApiError(
            "node.platform_unsupported",
            f"{reason}（{os_name or '未登记'} / {arch or '未登记'}）；"
            "该平台的安装链验收通过之前不受理安装",
            data={
                "platform": {"os": os_name or None, "arch": arch or None, "supported": False},
                "reason": reason,
            },
        )
    source_bundle = plan.get("source_bundle") or {}
    if source_bundle.get("available") is False:
        # 安装要把节点自举起来，源码包取不到就没有可信的落点：同样在受理前 fail closed，
        # 而不是先落一条未结操作再让执行器去撞。码沿用既有的字段非法码（不新造错误码）。
        note = _text(source_bundle.get("message")).strip() or bootstrap.SYSTEM_BUNDLE_MISSING_NOTE
        raise _invalid(
            f"节点自举源码包当前不可取（{_text(source_bundle.get('artifact')) or '未登记文件名'}）："
            f"{note}；请先补齐源码包再登记 install"
        )
    spec = bootstrap.PLATFORM_ARTIFACTS.get((os_name, arch))
    if not spec:
        raise _invalid(
            f"这组操作系统与架构（{os_name or '未登记'} / {arch or '未登记'}）没有可用的"
            "安装制品；请换受支持的平台，或让管理员补齐该平台的制品与校验和"
        )
    artifact_name = Path(str(spec.get("artifact") or "")).name
    digest = _text(_nats_sha256sums().get(artifact_name)).strip().lower()
    version = _text(bootstrap.NATS_VERSION).strip()
    if not artifact_name or not version or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise _invalid(
            "无法确定本次安装的制品版本与官方 SHA-256（该平台制品缺失，或 deploy/nats/SHA256SUMS "
            "里没有对应条目）；请先放好制品与校验和，再登记 install"
        )
    protected = tuple(
        dict.fromkeys(
            path
            for path in (
                _text(spec.get("store_dir")).strip(),
                *_NATS_CONF_PATHS.get(os_name, ()),
            )
            if path
        )
    )
    return version, digest, protected


async def _load_installation(conn: Any, node_id: str) -> dict[str, Any] | None:
    """读节点的安装归属记录（没有则 None）。"""
    return await _fetch_one(
        conn,
        "SELECT node_id, install_dir, instance_id, artifact_version, protected_paths,"
        " created_at, updated_at FROM dfc_node_installation WHERE node_id = %s",
        (node_id,),
    )


async def _assert_install_dir_registrable(conn: Any, node_id: str, install_dir: str) -> None:
    """首次 install 的目录若已有记录，必须一致（换目录须先卸载，架构 :1458）。"""
    record = await _load_installation(conn, node_id)
    if record is None:
        return
    registered = _text(record.get("install_dir"))
    windows = bool(_WINDOWS_ABS_RE.match(install_dir))
    if _dir_key(registered, windows=windows) != _dir_key(install_dir, windows=windows):
        raise ApiError(
            "node.operation_conflict",
            f"节点 {node_id} 已经登记过安装目录 {registered}，本次提交的是 {install_dir}；"
            "同一条记录不能直接换目录，请先按原目录卸载，再重新安装",
        )


async def record_installation(
    conn: Any,
    node_id: str,
    *,
    install_dir: str,
    artifact_version: str | None,
    protected_paths: Sequence[str] = (),
    created_at: datetime | None = None,
) -> dict[str, Any]:
    """写/更新**非秘密**安装归属记录（架构 :1458，契约 §9.13.1）。

    - 首次 install：建行，生成 `instance_id`，`protected_paths` = 安装目录 + 制品给的
      store / 配置目录（卸载时**不得删除**的路径）；
- 之后（同一 install 的重放）：只刷新 `artifact_version` 与
      `updated_at`，`install_dir` / `instance_id` / `protected_paths` 保留原值 ——
已登记的原记录保留原目录与 instance（架构 :1458），目录不在这里改。
    """
    now = created_at or timeutil.utcnow()
    paths = [
        path
        for path in dict.fromkeys([install_dir, *protected_paths])
        if isinstance(path, str) and path.strip()
    ]
    row = await _fetch_one(
        conn,
        "INSERT INTO dfc_node_installation"
        " (node_id, install_dir, instance_id, artifact_version, protected_paths, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s)"
        " ON CONFLICT (node_id) DO UPDATE"
        " SET artifact_version = EXCLUDED.artifact_version, updated_at = EXCLUDED.updated_at"
        " RETURNING node_id, install_dir, instance_id, artifact_version, protected_paths,"
        " created_at, updated_at",
        (node_id, install_dir, str(uuid.uuid4()), artifact_version, Jsonb(paths), now, now),
    )
    return dict(row or {})


async def _insert_operation_row(
    conn: Any,
    *,
    operation_id: str,
    node_id: str,
    kind: str,
    created_by: str | None,
    created_at: datetime,
    components: Sequence[str],
    note: str | None,
    expected_control_revision: int,
    node_row: dict[str, Any],
    service_action: str | None = None,
    install_dir: str | None = None,
    artifact_version: str | None = None,
    artifact_sha256: str | None = None,
    install_policy_sha256: str | None = None,
) -> dict[str, Any]:
    """插入一条未结操作行（`state='awaiting_report'`）。

    0038 之前只有老列；`credential_revision` / `host_identity` / `service_action`
    三列存在时才带 —— 这就是「列存在性回退」唯一的落点。0043 的
    `install_dir` / `artifact_version` / `artifact_sha256` 直接写（这三列也在
    `_OP_COLUMNS` 里，读侧本来就要用，见模块 docstring）。
    0044 的 `install_policy_sha256` 按列存在性带：该迁移的
    `ck_node_operation_install_policy` 要求 install 行非空，列不存在时
    约束也不存在，因此两种落地顺序都能跑（同 0038/0039 的回退口径）。
    """
    columns = [
        "id",
        "node_id",
        "kind",
        "state",
        "created_by",
        "revision",
        "created_at",
        "components",
        "note",
        "expected_control_revision",
        "install_dir",
        "artifact_version",
        "artifact_sha256",
    ]
    values: list[Any] = [
        operation_id,
        node_id,
        kind,
        "awaiting_report",
        created_by,
        1,
        created_at,
        Jsonb(list(components)),
        note,
        expected_control_revision,
        install_dir,
        artifact_version,
        artifact_sha256,
    ]
    # D-172：新操作**必须**冻结凭据修订基线。列不存在说明库结构与代码不匹配，此时
    # fail closed —— 否则只能产出「没有基线」的新行，而执行器对这类行只能拒绝执行。
    if not await _has_column(conn, "dfc_node_operation", "credential_revision"):
        raise ApiError(
            "setting.config_not_ready",
            "数据库结构与当前版本不匹配：维护操作缺少凭据修订基线，现在还不能受理维护操作，"
            "请联系维护人员",
        )
    columns.append("credential_revision")
    values.append(node_credential_revision(node_row))
    if await _has_column(conn, "dfc_node_operation", "host_identity"):
        columns.append("host_identity")
        values.append(Jsonb(build_host_identity(node_row)))
    if service_action and await _has_column(conn, "dfc_node_operation", "service_action"):
        columns.append("service_action")
        values.append(service_action)
    if install_policy_sha256 and await _has_column(
        conn, "dfc_node_operation", "install_policy_sha256"
    ):
        columns.append("install_policy_sha256")
        values.append(install_policy_sha256)
    placeholders = ", ".join(["%s"] * len(columns))
    row = await _fetch_one(
        conn,
        f"INSERT INTO dfc_node_operation ({', '.join(columns)})"
        f" VALUES ({placeholders}) RETURNING {_OP_COLUMNS}",
        tuple(values),
    )
    return dict(row or {})


async def _active_operation_of(conn: Any, node_id: str) -> dict[str, Any] | None:
    """同节点未结/unknown 的三类 OS 操作（契约 §9.13.1 单节点互斥）。"""
    return await _fetch_one(
        conn,
        "SELECT id, kind, state FROM dfc_node_operation"
        " WHERE node_id = %s AND kind = ANY(%s) AND state = ANY(%s)"
        " LIMIT 1",
        (node_id, list(PROGRESS_KINDS), list(ACTIVE_STATES)),
    )


def _conflict_message(node_id: str, row: dict[str, Any]) -> str:
    return (
        f"节点 {node_id} 已有未结维护操作 {_text(row.get('id'))}"
        f"（kind={_text(row.get('kind'))} state={_text(row.get('state'))}）；"
        "同一节点同时只能有一个未结/未知的三类 OS 维护操作，请先补报或结清该操作"
    )


#: 允许「重新派发」的两态：`failed` 是执行器明确失败，`unknown` 是执行结果未知。两者都
#: 意味着节点没删成（`deleted_at` 仍为空），运维必须能再执行一次卸载。
REARMABLE_INTENT_STATES = ("failed", "unknown")


async def _rearm_delete_intent(
    conn: Any, node_id: str, operation_id: str, *, expected_control_revision: int
) -> dict[str, Any] | None:
    """把已失败的删除意图复位成 `awaiting_report`，让固定执行器能重新领取。

    只有 `failed` / `unknown` 复位，其它状态（未结或已成功）返回 None，由调用方回 409。

    为什么复用同一条操作行、而不是新插一条：
      * `uq_node_active_operation` 是 `(node_id) WHERE kind IN (...) AND state IN
        ('awaiting_report','running','unknown')` 的唯一索引 —— `unknown` 仍占位，新插会撞；
      * 墓碑的 `fk_node_delete_operation` 必须指向「同一节点的那条下线操作」，新插一条会
        让节点行上的 `delete_operation_id` 与历史墓碑的指向分叉。

    复位要清 `finished_at`（`dfc_node_operation_check`：(succeeded|failed) = finished_at
    非空），把 `blocked_reasons` 重置成空数组（该项 NOT NULL，置 NULL 会直接违约），
    并再把 `expected_control_revision` 对齐到本次提交的控制基线。
    """
    row = await _fetch_one(
        conn,
        "SELECT id, state FROM dfc_node_operation"
        " WHERE node_id = %s AND id = %s FOR UPDATE",
        (node_id, operation_id),
    )
    if row is None or _text(row.get("state")) not in REARMABLE_INTENT_STATES:
        return None
    rearmed = await _fetch_one(
        conn,
        "UPDATE dfc_node_operation SET state = 'awaiting_report', finished_at = NULL,"
        " started_at = NULL, last_received_at = NULL, blocked_reasons = %s,"
        " expected_control_revision = %s, revision = revision + 1"
        " WHERE node_id = %s AND id = %s AND state = ANY(%s)"
        " RETURNING id, state, revision",
        (
            Jsonb([]),
            int(expected_control_revision),
            node_id,
            operation_id,
            list(REARMABLE_INTENT_STATES),
        ),
    )
    return dict(rearmed or {})


async def _create_delete_intent_in(
    conn: Any,
    node_id: str,
    *,
    expected_control_revision: Any,
    actor: Any,
) -> dict[str, Any]:
    """DELETE 的请求阶段：按节点事实自动分流「直接清理」与「卸载意图」。

    产品裁决（2026-12-04）：前端不再选择处理方式 —— 从未安装成功、从未上报、且没有
    进行中操作的节点直接清理记录（`state="deleted"`，对应 200）；其余节点登记
    `uninstall` 意图由控制面执行（202）。判定与清理见 `dfc.services.node.abandon`。
    """
    from dfc.services.node import abandon as abandon_service

    expected = _baseline_value(expected_control_revision)
    if expected is None:
        raise _invalid("节点控制版本号必须是正整数（节点下线前读到的控制版本号）")
    node_row = await node_service.load_alive_node(conn, node_id, for_update=True)
    assert_control_baseline(node_row, expected)
    if (
        not await abandon_service.has_installation_facts(conn, node_id, node_row)
        and not await abandon_service.has_in_progress_operation(conn, node_id)
    ):
        return await abandon_service.cleanup_unusable_node(
            conn,
            node_id,
            expected_control_revision=expected,
            actor=actor,
        )
    # 契约 :1291 与部署运维 :68：核完控制修订后先确认「无运行 STEP / 无活动预留 / 无 FILE
    # 物料归属」。任一存在就 409 `node.busy` + 脱敏阻塞项，**不建删除意图、不改控制状态**，
    # 也不强杀。身份仍是 active 不算占用：撤销身份由后台收尾（`node.delete_node`）做。
    blockers = await node_service.delete_request_blockers(conn, node_row, node_id)
    if blockers:
        raise ApiError(
            "node.busy",
            f"节点 {node_id} 上还有 {len(blockers)} 项占用未结清，现在不能下线；"
            "先停执行并清理物料再试",
            data={"blocked_reasons": blockers},
        )
    # 已有下线意图：节点行上记过 delete_operation_id，或已有一条未结的卸载操作。
    # 换幂等键再发一次时不能凭空再登记一条（否则同一次删除会有两条操作），
    # 按「同一节点只能有一个下线意图」回 409，让调用方按原操作看进度（契约 §9.13.1）。
    registered_delete = _text(node_row.get("delete_operation_id")).strip()
    if registered_delete:
        # 例外：意图已经 `failed` / `unknown` 时节点没删成，运维必须能重新派发卸载 ——
        # 否则节点永远停在「已停调度但没删」，只能改库。复位同一条操作行（原因见
        # `_rearm_delete_intent`），复位后 `dfc-node` 的 `CLAIM_SQL` 就能重新领到它。
        rearmed = await _rearm_delete_intent(
            conn, node_id, registered_delete, expected_control_revision=expected
        )
        if rearmed:
            await audit_service.record_for(
                db=None,
                user=actor if isinstance(actor, dict) else {"id": None},
                action="重新派发节点下线操作",
                target=f"{node_id} operation={registered_delete}",
                ip="",
                conn=conn,
            )
            return {
                "operation_id": registered_delete,
                "control_revision": int(node_row.get("control_revision") or expected),
            }
        raise ApiError(
            "node.operation_conflict",
            f"节点 {node_id} 已经登记过下线操作（{registered_delete}）；"
            "请按该操作查看进度，结清后再试",
        )
    pending_uninstall = await _fetch_one(
        conn,
        "SELECT id FROM dfc_node_operation"
        " WHERE node_id = %s AND kind = 'uninstall' AND state = ANY(%s)"
        " LIMIT 1",
        (node_id, list(ACTIVE_STATES)),
    )
    if pending_uninstall is not None:
        raise ApiError(
            "node.operation_conflict",
            f"节点 {node_id} 已有一条尚未结清的下线操作（{_text(pending_uninstall.get('id'))}）；"
            "请按该操作查看进度，结清后再试",
        )
    existing = await _active_operation_of(conn, node_id)
    if existing is not None:
        raise ApiError("node.operation_conflict", _conflict_message(node_id, existing))
    operation_id = str(uuid.uuid4())
    note = "节点删除复用 uninstall 记录（service_action=uninstall）"
    row = await _insert_operation_row(
        conn,
        operation_id=operation_id,
        node_id=node_id,
        kind="uninstall",
        created_by=_text(actor.get("id")) if isinstance(actor, dict) else None,
        created_at=timeutil.utcnow(),
        components=sorted(COMPONENT_VALUES),
        note=note,
        expected_control_revision=expected,
        node_row=node_row,
        service_action="uninstall",
    )
    # 请求阶段只「建意图」：把删除意图固定到节点行上（`delete_operation_id`）并持久禁用
    # 新增调度/新代理使用，**不写 `deleted_at`/`deleted_by`** —— 设计 :1540 要求「再原子
    # 撤销节点身份、写删除标记」，那一步在后台收尾（`node.sweep_delete_intents`）里做。
    # 顺序不能颠倒：`fk_node_delete_operation` 是非延迟外键，操作行必须先存在。
    # CAS 用提交时读到的 `control_revision`（与 `_commit_control` 同口径）。
    updated = await _fetch_one(
        conn,
        "UPDATE dfc_node SET scheduling_disabled = TRUE,"
        " delete_operation_id = %s, control_revision = control_revision + 1"
        " WHERE id = %s AND control_revision = %s"
        " RETURNING control_revision",
        (operation_id, node_id, expected),
    )
    if updated is None:
        raise _control_conflict("控制版本号在提交过程中变化，本次控制未生效")
    detail = (
        f"{node_id} operation={operation_id} kind=uninstall"
        " service_action=uninstall"
        f" components={','.join(sorted(COMPONENT_VALUES))}"
    )
    await audit_service.record_for(
        db=None,
        user=actor if isinstance(actor, dict) else {"id": None},
        action="登记节点下线操作",
        target=detail,
        ip="",
        conn=conn,
    )
    return {
        "operation_id": _text(row.get("id")) or operation_id,
        "control_revision": int(updated.get("control_revision") or 0),
    }


async def create_delete_intent(
    handle: Any, node_id: str, *, expected_control_revision: Any, actor: Any
) -> dict[str, Any]:
    """节点删除流程：按节点事实自动分流（契约 §9.13.1，产品裁决 2026-12-04）。

    请求体只带 `expected_control_revision`，处理方式由服务端决定：

    * 从未安装成功、从未上报、且没有进行中操作 → 直接清理记录（不连目标），返回
      `{"node_id", "state": "deleted", "cancelled_operations", "deleted_at",
      "control_revision"}`，对应 `200`；
    * 其余 → 落一条 `kind='uninstall'` 的持久意图，由控制面 `dfc-node` 串行领取执行，
      返回 `{"operation_id", "control_revision"}`，对应 `202`。

    `handle` 可以是事务连接，也可以是 `Database`（自带事务）。
    """
    # `handle` 已有事务连接时直接用（`idempotency.run` 的 `action(conn)` 就是这种），
    # 否则在新事务里做。判据与模块里其它 `_fetch_*` 一致：只有 `Database` 有
    # `fetch_one`；psycopg 的连接再开 `transaction()` 会拿到没有 `execute` 的
    # `AsyncTransaction`，等于把简单的事做坏一次。
    if hasattr(handle, "fetch_one"):
        async with handle.transaction() as conn:
            return await _create_delete_intent_in(
                conn,
                node_id,
                expected_control_revision=expected_control_revision,
                actor=actor,
            )
    return await _create_delete_intent_in(
        handle,
        node_id,
        expected_control_revision=expected_control_revision,
        actor=actor,
    )


#: 未排空的 step 状态 → (`blocked_reasons.code`, 说明)
_STEP_REASON = {
    "pending": ("unfinished_step", "尚未领取的步骤仍挂在活动预留上"),
    "leased": ("outstanding_lease", "仍有已授予但未释放的租约"),
    "running": ("outstanding_lease", "仍有正在执行的步骤"),
    "lost": ("unknown_outcome", "执行结果未知（lost）的步骤尚未对账"),
}


def _resume_blocked_reasons(node_row: dict[str, Any]) -> list[dict[str, str]]:
    """resume 的**前置门禁**：空列表才允许把节点置回 online，否则只退到 pending。

    返回的每一项都是 `{"code", "detail"}` 的脱敏说明 —— 它们进回执的
    `blocked_reasons`（契约 :1790 的控制回执没有 status 键，故复用该键表达
    「为什么没上线」），并在同一次调用里把节点置成 `pending`（D-177 定稿：
    门禁不满不报错、不部分清门禁）。

    契约要求恢复前「身份/独立心跳、物料及本机维护状态均已确认有效」。这里只判
    「能不能证明它还活着」，物料与本机维护状态由调用点已有的校验（排空操作、
    未结维护操作）负责：

    判据只有「有没有合法心跳」，不另看 `status`：排空（drain）已经把节点置成
    `draining`，所以「仍是 pending」在恢复这一刻等价于「从来没有上报过合法心跳」。

    - `heartbeat_missing`：`heartbeat_at` 为空 —— 从没有任何合法心跳，不能当可用节点；
    - `heartbeat_expired`：最后一次心跳已超过**冻结配置**的失联判定周期
      （`heartbeat.is_expired` 读 `heartbeat_policy->node_timeout_seconds`，与
      `coordinator.sweep` 同口径；契约 :1761 的「周期 × 缺失倍数」，不按巡检次数计时）；
    - `heartbeat_policy_invalid`：冻结的快照结构坏了 —— 判不出是否失联，同样不放行
      （坏快照不能猜成合法值，见 `heartbeat.validate_policy` 的说明）。

    不满足时**不是拒绝恢复**：调用点照常清 `scheduling_disabled` /
    `active_drain_operation_id`、照常增 `control_revision`，只是把目标状态从 `online`
    改成 `pending`（不接任务、不会被派活），并把这里的项写进回执。
    """
    reasons: list[dict[str, str]] = []
    heartbeat_at = node_row.get("heartbeat_at")
    if heartbeat_at is None:
        reasons.append(
            {
                "code": "heartbeat_missing",
                "detail": "节点从未上报过心跳，无法确认它现在在线且身份未变",
            }
        )
        return reasons
    try:
        expired = heartbeat.is_expired(node_row.get("heartbeat_policy"), heartbeat_at)
    except heartbeat.HeartbeatPolicyError:
        reasons.append(
            {
                "code": "heartbeat_policy_invalid",
                "detail": "节点冻结的心跳策略快照不完整，无法判断它是否仍然在线",
            }
        )
        return reasons
    if expired:
        reasons.append(
            {
                "code": "heartbeat_expired",
                "detail": "节点最后一次心跳已超过冻结配置的失联判定周期",
            }
        )
    return reasons


#: 生命周期操作：这三类的终态记录决定本机「受管自动拉起」的持久状态。
_LIFECYCLE_KINDS = ("install", "stop", "uninstall")

#: 执行器停机/卸载计划里的第一步（`dfc/services/node/executor.py:102`、`:110`）。
_AUTO_START_STEP = "disable_auto_start"


#: 事实源与边界（改判据前必读）：唯一可查的「自动拉起已持久停用」证据，是把
#: `dfc_node_operation_event` 按 `step_name` 投影成步骤后、`disable_auto_start`
#: 那一组末条事件的 `result`；平台没有别的地方记这个状态（`dfc_node` 无该列、
#: `dfc_setting` 无该键）。三处 CLI 事实必须一起看：
#:   * `dfc/cli/servicectl.py:1558-1597` `cmd_install` 只 `write_service_definitions`，
#:     并打印「服务定义：N 个 → …（只写文件，未注册、未启动）」，enable/start 是
#:     `:1594-1595` 明示的人工下一步 ⇒ **install 不 enable**；
#:   * `:1600-1618` `cmd_stop` 只停进程、**不 disable**；
#:   * 真正 disable 在 `:1642` 起的 `autostart_disable`（入口 `cmd_autostart_disable`
#:     `:1710`）：Linux `systemctl is-enabled` 已启用才 `systemctl disable`，
#:     Windows `sc stop` + `sc config <name> start= disabled`。
#: 因此「install 之后自动拉起是什么状态」平台不可证（unit 文件被重写 + 人工
#: `systemctl enable --now` 都发生在平台之外），只能对「最近一次终态是 install」
#: fail closed。设计只要求「计划停止前已持久停用自动拉起，且重启不自动解除」
#: （`docs/design/部署与运维.md:49`、`:62`、`:63`、`:71`；`接口契约.md:1303`），
#: 并未规定 install 会重新启用，故本判据与设计不冲突。
async def _auto_start_disabled(conn: Any, node_id: str) -> tuple[bool, str]:
    """本机「受管自动拉起已持久停用」是否有持久事实（契约 §9.13.1）。

    判据只有一条：**最近一次**终态为 `succeeded` 的生命周期操作
    （`install`/`stop`/`uninstall`）是 `stop`/`uninstall`，且它的
    `disable_auto_start` 步骤末条事件结果是 `succeeded`。取「最近一条」同时覆盖了
    「其后没有成功的 install」：stop 之后再 install，最近一条就变成 install，判据即失效。

    为什么不认「历史上任何一次成功的 disable_auto_start」：`systemctl enable --now`
    与 WinSW 的 `install`/`start` 都是平台外的人工动作（`dfc/cli/servicectl.py:1595`
    明写「下一步需人工确认后执行：注册并启动服务」），人工把自动拉起重新打开不会经过
    平台；只认最后一次终态动作，之后人工又打开时宁可 fail closed。

    返回 `(是否可证已停用, 不可证时的实话说明)`；可证时说明为空串。
    """
    latest = await _fetch_one(
        conn,
        "SELECT id, kind FROM dfc_node_operation"
        " WHERE node_id = %s AND state = 'succeeded' AND kind = ANY(%s)"
        " ORDER BY finished_at DESC NULLS LAST, id DESC LIMIT 1",
        (node_id, list(_LIFECYCLE_KINDS)),
    )
    if latest is None:
        return False, (
            "本节点还没有成功的安装/停机/卸载操作，"
            "「受管自动拉起已持久停用」无持久事实可查，不能证明可安全停机"
        )
    kind = _text(latest.get("kind"))
    operation_id = _text(latest.get("id"))
    if kind == "install":
        return False, (
            f"最近一次成功的生命周期操作是安装（{operation_id}：只写服务定义、"
            "不注册也不启动；之后可能已被人工启用），平台无法证明受管自动拉起"
            "已被持久停用，因此不能判定可安全停机"
        )
    events = await _fetch_all(
        conn,
        f"SELECT {_EVENT_COLUMNS} FROM dfc_node_operation_event"
        " WHERE operation_id = %s ORDER BY received_at, id",
        (operation_id,),
    )
    status = ""
    for step in _steps_from_events(events):
        if _text(step.get("step_id")) == _AUTO_START_STEP:
            status = _text(step.get("status"))
    label = "停机" if kind == "stop" else "卸载"
    if not status:
        return False, (
            f"最近一次成功的{label}（{operation_id}）没有留下"
            "「停用受管自动拉起」步骤的事件，不能证明本机已持久停用"
        )
    if status != "succeeded":
        return False, (
            f"最近一次成功的{label}（{operation_id}）里「停用受管自动拉起」步骤结果是"
            f"{status}，不是 succeeded，不能证明本机已持久停用"
        )
    return True, ""


async def _collect_blocked_reasons(
    conn: Any, node_row: dict[str, Any], node_id: str
) -> list[dict[str, str]]:
    """排水期「为什么还不能停」的真实事实（契约 §9.13.1：「否则列 blocked_reasons」）。

    只写查得到的事实，非空即代表仍有未排空项：

    - `active_reservation`：`dfc_stage_node_reservation` 里该节点 `state='active'` 的预留；
    - `unfinished_step` / `outstanding_lease` / `unknown_outcome`：这些预留下的
      `dfc_exec_step` 仍处于 `pending|leased|running|lost`（`lost` 就是「结果未知」）；
    - `material_protection`：`dfc_file_input_distribution` 里本机分发还没收尾
      （`planned|copying|ready`）；
    - `running_tasks`：节点自报的 `dfc_node.running` 仍大于 0；
    - `auto_start_not_persisted_disabled`：本机「受管自动拉起已持久停用」查不到
      可证的持久事实时列出（`_auto_start_disabled`）。证据是**最近一次**成功的
      生命周期操作：只有它是 `stop`/`uninstall` 且 `disable_auto_start` 步骤成功，
      才算已停用；没有终态操作、最近是 `install`、步骤缺失或步骤失败都照列，并写清是
      哪一种 —— 不猜、不编造。

    `dfc_file_input_pin` / `dfc_resource_version_pin` 没有 node 列，无法归因到单节点，
    故不在本函数里凭空造 pin 项（归因留给管这条引用链的后台核对）。
    """
    reasons: list[dict[str, str]] = []

    reservations = await _fetch_one(
        conn,
        "SELECT count(*) AS total, min(id) AS sample FROM dfc_stage_node_reservation"
        " WHERE node_id = %s AND state = 'active'",
        (node_id,),
    )
    reserved = _int_or_none((reservations or {}).get("total")) or 0
    if reserved:
        sample = _text((reservations or {}).get("sample"))
        reasons.append(
            {
                "code": "active_reservation",
                "detail": f"{reserved} 个活动预留仍占着槽位（如 {sample}）",
            }
        )

    steps = await _fetch_all(
        conn,
        "SELECT s.status AS status, count(*) AS total, min(s.step_id) AS sample"
        " FROM dfc_exec_step s"
        " JOIN dfc_stage_node_reservation r ON r.id = s.reservation_id"
        " WHERE r.node_id = %s AND s.status = ANY(%s)"
        " GROUP BY s.status",
        (node_id, list(_STEP_REASON)),
    )
    grouped: dict[str, dict[str, Any]] = {}
    for row in steps:
        status = _text(row.get("status"))
        code, label = _STEP_REASON.get(status, ("unfinished_step", "未完成的步骤"))
        entry = grouped.setdefault(code, {"label": label, "parts": []})
        entry["parts"].append(f"{status} {int(row.get('total') or 0)} 个（如 {_text(row.get('sample'))}）")
    for code in sorted(grouped):
        entry = grouped[code]
        reasons.append({"code": code, "detail": f"{entry['label']}：" + "、".join(entry["parts"])})

    material = await _fetch_one(
        conn,
        "SELECT count(*) AS total FROM dfc_file_input_distribution"
        " WHERE node_id = %s AND state = ANY(%s)",
        (node_id, ["planned", "copying", "ready"]),
    )
    material_total = _int_or_none((material or {}).get("total")) or 0
    if material_total:
        reasons.append(
            {
                "code": "material_protection",
                "detail": f"{material_total} 份输入物料在本机的分发尚未收尾（planned/copying/ready）",
            }
        )

    running = _int_or_none(node_row.get("running")) or 0
    if running:
        reasons.append(
            {"code": "running_tasks", "detail": f"节点自报仍有 {running} 个运行中任务"}
        )

    auto_start_disabled, auto_start_detail = await _auto_start_disabled(conn, node_id)
    if not auto_start_disabled:
        reasons.append(
            {"code": "auto_start_not_persisted_disabled", "detail": auto_start_detail}
        )
    return reasons


FROZEN_FIELDS = ("credential_revision", "host_identity", "service_action")


def _frozen_fields(row: dict[str, Any]) -> dict[str, Any]:
    """受理时冻结的三列，**行里存在才带**（0038 之前不存在，响应形状保持不变）。"""
    extra: dict[str, Any] = {}
    if "credential_revision" in row:
        extra["credential_revision"] = operation_credential_revision(row)
    if "host_identity" in row:
        extra["host_identity"] = frozen_host_identity(row)
    if "service_action" in row:
        extra["service_action"] = _text(row.get("service_action")) or None
    return extra


def _operation_item(row: dict[str, Any]) -> dict[str, Any]:
    """列表摘要项：契约 §9.13.1 第 2 行的「操作摘要」字段集。

    契约里列表摘要不含 components/note（它们是登记请求的内容，不是摘要字段），
    故这里返回同一组列；详情/列表都不拿它们冒充进度事实。
    """
    item = {
        "operation_id": _text(row.get("id")),
        "node_id": _text(row.get("node_id")),
        "kind": _text(row.get("kind")),
        "state": _text(row.get("state")),
        "revision": int(row.get("revision") or 0),
        "created_at": _ts(row.get("created_at")),
        "started_at": _ts(row.get("started_at")),
        "last_received_at": _ts(row.get("last_received_at")),
        "finished_at": _ts(row.get("finished_at")),
        "safe_error_code": row.get("safe_error_code"),
    }
    item.update(_frozen_fields(row))
    return item


def _event_digest(
    *,
    operation_id: str,
    event_id: str,
    step_name: str,
    status: str,
    occurred_at: datetime,
    component: str | None,
    action: str | None,
    started_at: datetime | None,
    finished_at: datetime | None,
    result_summary: str | None,
    safe_error_code: str | None,
    safe_error_message: str | None,
) -> str:
    """事件正文的规范化摘要（架构 A.1.6.1：`event_sha256` 用于「同事件异内容拒绝」）。

    只覆盖**上报正文**，不含 `received_at` / `reported_by` / `recorded_by` 这类「谁在
    什么时候收下它」的服务器事实：同一事件由本机上报与人工补录进来时，正文相同就该是
    同一个摘要。时间统一走 `timeutil.fmt`，空值一律 `None`，键序固定 —— 摘要必须可复算。
    """
    payload = {
        "operation_id": operation_id,
        "event_id": event_id,
        "step_id": step_name or None,
        "status": status,
        "occurred_at": _ts(occurred_at),
        "component": component or None,
        "action": action or None,
        "started_at": _ts(started_at),
        "finished_at": _ts(finished_at),
        "result": result_summary or None,
        "safe_error_code": safe_error_code or None,
        "safe_error_message": safe_error_message or None,
    }
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _event_item(row: dict[str, Any], *, seq: int | None = None) -> dict[str, Any]:
    """事件项（契约 §9.13.1 第 4 行：event_id / 步骤记录 / occurred_at / received_at / delayed）。

    `delayed` 与 `event_seq` 自 0074 起读**落库值**（写侧保证已填）；只有历史行缺列时
    才退回改造前的派生/现算口径，因此响应的键与语义一个都没变。
    """
    step_name = _text(row.get("step_name"))
    received = row.get("received_at")
    occurred = row.get("occurred_at")
    stored_delayed = row.get("delayed")
    if stored_delayed is None:
        delayed = None
        if isinstance(received, datetime) and isinstance(occurred, datetime):
            delayed = (received - occurred).total_seconds() > DELAYED_SECONDS
    else:
        delayed = bool(stored_delayed)
    stored_seq = row.get("event_seq")
    if seq is None and stored_seq is not None:
        seq = int(stored_seq)
    status = _text(row.get("result"))
    return {
        "event_seq": seq,
        "event_id": _text(row.get("id")),
        "step_id": step_name or None,
        "component": row.get("component"),
        "action": row.get("action"),
        "status": status,
        "occurred_at": _ts(occurred),
        "received_at": _ts(received),
        "delayed": delayed,
        "result": row.get("result_summary"),
        "started_at": _ts(row.get("started_at")),
        "finished_at": _ts(row.get("finished_at")),
        "safe_error_code": row.get("safe_error_code"),
        "safe_error_message": row.get("safe_error"),
    }


def _steps_from_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把事件流投影成 `steps[]`（step_name = step_id；空串是「操作整体」，不进 steps）。

    步骤的字段全部由事件事实派生（0026 之后事件表已能落 component/action/本地时间）：
    - `status` = 该步骤**最后一条**事件（按 `received_at, id` 稳定序）的 result；
    - `component` / `action` = 该步骤最后一条事件里**非空**的那个值（同一 step_id 的后续
      事件可以不带 component，不能因此把先前已知的组件名清成 null）；
    - `started_at` = 最早一条事件自带的本机 `started_at`，缺失才回落该事件的 `occurred_at`；
    - `finished_at` = 末条事件自带的本机 `finished_at`，缺失才回落 `occurred_at`，
      且仅当末条已是 succeeded/failed；否则为 null（不推断已结束）；
    - `result` = 该步骤最后一条**带**成果摘要的事件（后续只报状态、不带摘要的事件不算
      撤销先前摘要）；`safe_error_*` 同理取末条非空值 —— 都是已上报的事实，不做推断。
    """
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in events:
        step = _text(row.get("step_name"))
        if not step:
            continue
        grouped.setdefault(step, []).append(row)
    steps: list[dict[str, Any]] = []
    for step_id, rows in grouped.items():
        rows.sort(key=lambda item: (item.get("received_at"), _text(item.get("id"))))
        first = rows[0]
        last = rows[-1]
        status = _text(last.get("result"))
        component = None
        action = None
        result = None
        for row in reversed(rows):
            if component is None:
                component = row.get("component")
            if action is None:
                action = row.get("action")
            if result is None:
                result = row.get("result_summary")
            if component is not None and action is not None and result is not None:
                break
        steps.append(
            {
                "step_id": step_id,
                "component": component,
                "action": action,
                "status": status,
                "started_at": _ts(first.get("started_at") or first.get("occurred_at")),
                "finished_at": _ts(last.get("finished_at") or last.get("occurred_at"))
                if status in TERMINAL_STATES
                else None,
                "result": result,
                "safe_error_code": last.get("safe_error_code"),
                "safe_error_message": last.get("safe_error"),
            }
        )
    steps.sort(key=lambda item: (item["started_at"] or "", item["step_id"]))
    return steps


# --------------------------------------------------------------------------- #
# POST /nodes/{id}/operations —— 仅登记与审计，不派发命令
# --------------------------------------------------------------------------- #
async def _commit_control(
    conn: Any,
    *,
    user: dict[str, Any],
    node_id: str,
    node_row: dict[str, Any],
    operation_id: str,
    kind: str,
    components: list[str],
    note: str | None,
    expected: int,
    drain_ref: str | None,
    created_at: datetime,
    ip: str | None,
) -> tuple[int, dict[str, Any]]:
    """drain/resume 的控制提交（契约 §9.13.1：CAS 基线 + 同事务改节点控制列）。

    一切校验都在写之前完成：基线不符、重复排空、恢复引用错排空操作、仍有未结维护操作
    → 409 `node.control_conflict`，**不带任何部分写入**（同一事务里先抛，什么都没写）。

    **resume 的门禁不满不是冲突**（D-177 设计侧定稿，`docs/impl/文档与实现差异.md:24`）：
    身份/独立心跳/健康门禁没满足时，这里照常受理并同事务把节点退回 `pending`
    （清调度禁用与排空指向、`control_revision+1`、照常写回执与审计），原因码放进回执的
    `blocked_reasons`——不报错，也不「部分清门禁」。`pending → online` 由
    `dfc/services/node/identity.py::_advance_node_sample` 在身份、独立心跳与环境预检都
    齐备的合法上报里完成，判定口径不在这里放宽。

    顺序是「先插操作行、再改节点行」：`fk_node_active_drain` 是普通（非延迟）外键，
    节点行的 `active_drain_operation_id` 必须在对应操作行存在之后才写得进去。
    两行同属 `idempotency.run` 的一个事务，对外仍是原子的。

    **不派发 OS 命令**：这里只落「禁用 intent」，`safe_to_stop` 与 `blocked_reasons`
    只描述查得到的真实未排空项（见 `_collect_blocked_reasons`）。
    """
    current = _int_or_none(node_row.get("control_revision")) or 0
    if current != expected:
        raise _control_conflict(
            f"节点 {node_id} 的控制版本号已是 {current}，与提交时的版本号 {expected} 不符；"
            "请重新读取节点后按新的版本号重试"
        )

    if kind == "drain":
        already = _text(node_row.get("active_drain_operation_id"))
        if bool(node_row.get("scheduling_disabled")) or already:
            raise _control_conflict(
                f"节点 {node_id} 已处于排空态（active_drain_operation_id={already or '(空)'}）；"
                "重复排空不生效，请读取该排空操作的控制回执"
            )
        blockers = await _collect_blocked_reasons(conn, node_row, node_id)
        # 契约：只有「全部排空 **且** 本机已持久停用受管自动拉起」才 safe_to_stop=true。
        # 后者由 `_auto_start_disabled` 按最近一次成功的 stop/uninstall 判；查不到就列
        # auto_start_not_persisted_disabled —— 不猜、不编造。
        safe_to_stop = not blockers
        state = "running"
        finished_at: datetime | None = None
        target_drain: str | None = None
        new_status = "draining"
    else:
        active_drain = _text(node_row.get("active_drain_operation_id"))
        if not active_drain:
            raise _control_conflict(
                f"节点 {node_id} 当前没有进行中的排空操作，没有可恢复的调度禁用"
            )
        if drain_ref != active_drain:
            raise _control_conflict(
                f"节点 {node_id} 当前的排空操作是 {active_drain}，与提交的 drain_operation_id "
                f"{drain_ref} 不符；恢复必须引用当前排空操作"
            )
        if not bool(node_row.get("scheduling_disabled")):
            raise _control_conflict(
                f"节点 {node_id} 的调度禁用已不成立（scheduling_disabled=false），无需恢复"
            )
        drain_row = await _fetch_one(
            conn,
            f"SELECT {_OP_COLUMNS} FROM dfc_node_operation WHERE id = %s AND node_id = %s",
            (drain_ref, node_id),
        )
        if drain_row is None or _text(drain_row.get("kind")) != "drain":
            raise _control_conflict(
                f"drain_operation_id {drain_ref} 不是节点 {node_id} 的排空操作，不能作为恢复依据"
            )
        # 设计 A.1.6.1：「无未结束冲突维护」才可恢复 —— 未结的 OS 动作（install/stop/uninstall）仍挡住恢复。
        pending = await _fetch_one(
            conn,
            "SELECT id, state FROM dfc_node_operation"
            " WHERE node_id = %s AND kind = ANY(%s) AND state = ANY(%s) LIMIT 1",
            (node_id, list(PROGRESS_KINDS), list(ACTIVE_STATES)),
        )
        if pending is not None:
            raise _control_conflict(
                f"节点 {node_id} 仍有未结维护操作 {_text(pending.get('id'))}"
                f"（state={_text(pending.get('state'))}），不能恢复调度"
            )
        # D-177 设计侧定稿（`docs/impl/文档与实现差异.md:24`）：resume **不直接把节点设为
        # online**。身份/独立心跳/健康门禁只要有一条没满足，就同事务退回 `pending`（不接任务），
        # 原因码进回执 `blocked_reasons`；`pending → online` 只由
        # `identity._advance_node_sample` 在齐备的合法上报里完成。契约 :1808 的原口径是
        # 「全满足才 online」，与定稿的差异记在差异文档 D-177 段。
        not_ready = _resume_blocked_reasons(node_row)
        blockers = list(not_ready)
        safe_to_stop = False
        state = "succeeded"
        finished_at = created_at
        target_drain = drain_ref
        new_status = "pending" if not_ready else "online"

    # CAS +1 在节点行锁下是确定的（进函数时已核过 current == expected），
    # 先算出回执里的新修订，才能让 `control_receipt` 在创建时一次写定、后续不被改写。
    new_revision = current + 1
    receipt: dict[str, Any] = {
        "operation_id": operation_id,
        "node_id": node_id,
        "kind": kind,
        "state": state,
        "revision": 1,
        "created_at": _ts(created_at),
        "events_url": f"/api/v1/nodes/{node_id}/operations/{operation_id}/events",
        "control_revision": new_revision,
        "scheduling_disabled": kind == "drain",
        "drain_operation_id": operation_id if kind == "drain" else None,
        "safe_to_stop": safe_to_stop,
        "blocked_reasons": blockers,
    }

    try:
        await _fetch_one(
            conn,
            "INSERT INTO dfc_node_operation"
            " (id, node_id, kind, state, created_by, revision, created_at, started_at,"
            "  finished_at, components, note, expected_control_revision, drain_operation_id,"
            "  control_receipt, safe_to_stop, blocked_reasons)"
            " VALUES (%s, %s, %s, %s, %s, 1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
            f" RETURNING {_OP_COLUMNS}",
            (
                operation_id,
                node_id,
                kind,
                state,
                _text(user.get("id")),
                created_at,
                created_at,
                finished_at,
                Jsonb(components),
                note,
                expected,
                target_drain,
                Jsonb(receipt),
                safe_to_stop,
                Jsonb(blockers),
            ),
        )
    except pg_errors.UniqueViolation:
        raise ApiError(
            "node.operation_conflict",
            f"操作号 {operation_id} 刚被另一请求登记；请用同一 Idempotency-Key 重放或换新操作号",
        ) from None

    updated = await _fetch_one(
        conn,
        "UPDATE dfc_node SET scheduling_disabled = %s, active_drain_operation_id = %s,"
        " status = %s, control_revision = control_revision + 1"
        " WHERE id = %s AND control_revision = %s"
        " RETURNING control_revision, scheduling_disabled,"
        " active_drain_operation_id, status",
        (
            kind == "drain",
            operation_id if kind == "drain" else None,
            new_status,
            node_id,
            expected,
        ),
    )
    if updated is None:
        # 理论上不可能（节点行已 FOR UPDATE 且在锁内核过基线）；真发生就整体回滚，不留半套。
        raise _control_conflict(
            f"节点 {node_id} 的控制版本号在提交过程中变化，本次控制未生效；请重新读取后重试"
        )

    detail = (
        f"{node_id} operation={operation_id} kind={kind}"
        f" control_revision={new_revision} scheduling_disabled={kind == 'drain'}"
        f" components={','.join(components)}"
    )
    if note:
        detail += f" note={note}"
    await audit_service.record_for(
        db=None,
        user=user,
        action="提交节点排空操作" if kind == "drain" else "提交节点恢复操作",
        target=detail,
        ip=ip or "",
        conn=conn,
    )
    return CREATED_STATUS[kind], receipt


async def create_operation(
    conn: Any,
    user: dict[str, Any],
    node_id: str,
    payload: Any,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """登记一条维护操作（契约 §9.13.1 第 1 行）。

    同 operation_id 同内容 → 返回原记录（状态码同 `CREATED_STATUS[kind]`：`install` 201、
    `stop` / `uninstall` 202）；异内容 → 409 `node.operation_conflict`；
    未知节点 → 404 `node.not_found`；同节点已有别的未结操作 → 409（取舍，见模块 docstring）。

    `conn` 是 `idempotency.run` 给的事务连接：操作行 + 审计同事务提交，全提交或全回滚。
    """
    scope.assert_super(user)
    body = _require_object(payload)
    # 未知节点必须先报 404（契约 §9.13.1 失败列）：先认节点，再看请求体字段 —— 对不存在
    # 的节点不必做字段级诊断。FOR UPDATE 顺便固定该节点行，让「节点存在性」「互斥预检」
    # 「控制基线判定」落在同一事务快照里；锁序固定为 节点行 → 操作行（与 reservation 准入
    # 串行，见模块 docstring 第 7 条）。
    node_row = await node_service.load_alive_node(conn, node_id, for_update=True)
    _reject_connection_overrides(body)
    _reject_unknown_fields(body)
    _reject_forbidden(body)
    operation_id = _uuid_field(body, "operation_id")
    kind = _enum_field(body, "kind", KINDS)
    components = _components(body.get("components"))
    note = _opt_text(body, "note", limit=MAX_NOTE)
    # 控制基线（架构 :1460「所有 kind 都须携带非空 expected_control_revision」）：
    # drain/resume/install/stop/uninstall 全部必填。缺项/格式错是请求本身
    # 不合法 → 400，不是 409。
    expected = _control_baseline(body)
    drain_ref = _drain_reference(body) if kind == "resume" else None

    if kind == "recover":
        # recover 只作用于**已登记、归属可核实的当前安装**（契约 §9.13.2）：没有安装
        # 登记行就拒绝 —— 不能用 recover 代替 install。调度状态（drain / safe_to_stop /
        # scheduling_disabled）一律不动：recover 不走 `_commit_control`，也不改控制列。
        await _assert_recoverable(conn, node_id)

    # 安装目录**不从请求取**：install 一律沿用节点登记的归属（契约 :1688；迁移 0056 的
    # `dfc_node.install_dir`）。请求体带 install_dir / username / password 已在前面 400
    # 拒掉。判定放在节点存在性之后：受保护清单是按 node_id 取的，未知节点先报 404。
    install_dir = _install_dir_of(node_row, kind, node_id=node_id)

    # 本次受理所用安装目录策略的摘要（契约 :1681「受理冻结 install_policy_sha256」）：
    # 允许根 + 该节点受保护目录的规范化 sha256。`normalize_install_dir` 刚刚证明这份策略
    # 可用，这里把同一份口径摘成稳定摘要，好在「同号同内容」比较里看见策略变化。
    policy_sha256: str | None = None
    if kind == "install" and install_dir:
        try:
            policy_sha256 = install_policy.policy_digest(
                bool(_WINDOWS_ABS_RE.match(install_dir)),
                node_id,
                registered=install_policy.registered_paths_from_node(node_row),
            )
        except install_policy.InstallPolicyError as exc:
            raise _invalid(str(exc)) from exc

    existing = await _fetch_one(
        conn, f"SELECT {_OP_COLUMNS} FROM dfc_node_operation WHERE id = %s", (operation_id,)
    )
    if existing is not None:
        # 契约「同操作号同内容返回原记录」。内容 = 节点 + kind + components + note
        # （components/note 已由 0026 落库，见模块 docstring 第 2 条）：
        # worker 改成 nats 是真实差异，必须 409，不能被当成重放返回旧记录。
        same = (
            _text(existing.get("node_id")) == _text(node_id)
            and _text(existing.get("kind")) == kind
            and _components_of_row(existing) == components
            and (existing.get("note") or None) == (note or None)
        )
        # 控制基线也是「内容」的一部分：基线不同就是另一次意图，不能当重放。
        if same:
            same = _int_or_none(existing.get("expected_control_revision")) == expected
        if same and kind == "install":
            # 安装目录同样是「内容」：同一操作号换目录是另一次意图，不能当重放返回旧记录。
            same = _text(existing.get("install_dir")) == _text(install_dir)
            # 安装目录策略也是「内容」（契约 :1664 / :1681）：允许根或该节点的受保护
            # 清单变了，同一个操作号重复提交就不再是同一个请求。行上没有摘要
            # （0044 之前的历史行）无法证明相同，同样按「另一次意图」处理。
            same = same and _text(existing.get("install_policy_sha256")) == (policy_sha256 or "")
        if same and kind in CONTROL_KINDS:
            # 控制类：被引用的那次排空同样是内容的一部分。
            same = (_text(existing.get("drain_operation_id")) or None) == (drain_ref or None)
        if same:
            if kind in CONTROL_KINDS:
                # 控制操作重放固定回执、**不再改任何控制列**（契约 §9.13.1）。
                return CREATED_STATUS[kind], _replay(existing)
            return CREATED_STATUS[kind], _operation_summary(existing)
        raise ApiError(
            "node.operation_conflict",
            f"操作号 {operation_id} 已登记为节点 {_text(existing.get('node_id'))} 的"
            f" {_text(existing.get('kind'))} 操作（components="
            f"{'/'.join(_components_of_row(existing)) or '(空)'}"
            f"{'，带 note' if existing.get('note') else ''}），"
            f"与本次请求（节点 {node_id} / {kind} / components={'/'.join(components) or '(空)'}"
            f"{'，带 note' if note else ''}）不一致",
        )

    if kind == "uninstall":
        # 重新派发（运维在 `failed` / `unknown` 之后再来一次）：节点上那条删除意图是
        # 「唯一的那一条」—— 墓碑的 `fk_node_delete_operation` 要求它指向同一节点的这条
        # 操作，`uq_node_active_operation` 又让 `unknown` 继续占位（新插会撞唯一索引）。
        # 所以这里不新插行，而是把那条意图复位成 `awaiting_report`（等价于「再派一次」），
        # 回执里给的是它自己的 `operation_id`；固定执行器的 `CLAIM_SQL` 只认
        # `state='awaiting_report'`，复位后就能重新领到（`dfc/services/node/executor.py`）。
        stale_intent = _text(node_row.get("delete_operation_id")).strip()
        if stale_intent:
            rearmed = await _rearm_delete_intent(
                conn, node_id, stale_intent, expected_control_revision=expected or 0
            )
            if rearmed:
                row = await _fetch_one(
                    conn,
                    "SELECT * FROM dfc_node_operation WHERE node_id = %s AND id = %s",
                    (node_id, stale_intent),
                )
                await audit_service.record_for(
                    db=None,
                    user=user,
                    action="重新派发节点下线操作",
                    target=f"{node_id} operation={stale_intent}",
                    ip=ip or "",
                    conn=conn,
                )
                return CREATED_STATUS[kind], _operation_summary(row or {})

    if kind in PROGRESS_KINDS:
        # OS 动作受理时核对控制修订（架构 :1462「固定 OS 操作在受理及实际执行前重核
        # 节点/控制修订」）：基线过期就不受理，别等到执行器才发现。
        assert_control_baseline(node_row, expected)
        # 单节点互斥只针对三类 OS 动作（契约 §9.13.1「每节点同一时刻最多一个未结或
        # unknown 的三类 OS 维护操作」；0038 之后 `uq_node_active_operation` 的谓词就是
        # kind IN (install/stop/uninstall) AND state IN (...)）。
        active = await _active_operation_of(conn, node_id)
        if active is not None:
            # 取舍（契约未明确）：A.1.6.1「未结或未知操作继续占单节点互斥，不按到期自动
            # 清理」+ 唯一索引。保留互斥语义，让调用方先处置占用的那条。
            raise ApiError("node.operation_conflict", _conflict_message(node_id, active))

    # install：先核安装归属记录（同一条记录不能直接换目录），再冻结本次要装的真制品。
    # 制品与摘要来自仓库里的制品与校验和，不是客户端输入 —— 客户端不能指定制品或摘要。
    artifact_version: str | None = None
    artifact_sha256: str | None = None
    protected_paths: tuple[str, ...] = ()
    if kind == "install":
        await _assert_install_dir_registrable(conn, node_id, install_dir or "")
        try:
            artifact_version, artifact_sha256, protected_paths = _frozen_artifact(node_row)
        except ApiError as exc:
            if exc.err not in ("node.platform_unset", "node.platform_unsupported"):
                raise
            # 真实故障（task-47）：注册时平台/架构可以留空（页面写「不确定可留空，节点
            # 自报后补上」），而受理 install 必须按平台挑制品，于是这里 409（缺平台）
            # 或 400（平台不受理）。原先的文案只说「节点还没登记平台与架构」/「该
            # os/arch 没有对应的 NATS 制品」，用户看不出「这次部署根本没登记、也没派发」，
            # 也不知道该怎么解开 —— 节点要上线才会自报平台，而上线又要求先装执行器。
            # 所以补上可执行的下一步，并把事实写进 `data`（handler 还会把它落进节点
            # `last_error` 与审计，避免只闪一次 toast）。
            note = (
                f"{exc.message}。这次部署没有登记，也没有向目标机派发任何东西。"
                "安装只能由目标机上的执行器来领：请先在目标机按「接入指引」安装并启动"
                "执行器（或到节点详情补齐平台与架构），节点上报后平台会自动补齐，再来部署"
            )
            data = dict(exc.data) if isinstance(exc.data, dict) else {}
            data.update({"next_step": "install_executor_on_target", "install_registered": False})
            raise ApiError(exc.err, note, data=data) from exc

    created_at = timeutil.utcnow()
    if kind in CONTROL_KINDS:
        # 控制类：CAS 基线 + 同事务改节点控制列 + 固定回执，**不派发 OS 命令**。
        return await _commit_control(
            conn,
            user=user,
            node_id=node_id,
            node_row=node_row,
            operation_id=operation_id,
            kind=kind,
            components=components,
            note=note,
            expected=expected or 0,
            drain_ref=drain_ref,
            created_at=created_at,
            ip=ip,
        )

    try:
        # 受理即落库：行里固定本次要用的 credential_revision 与 host identity
        # （架构 :1462）。0038 之前这三列不存在，_insert_operation_row 会跳过它们；
        # 0038 之后自动带上，不需要改这里。
        row = await _insert_operation_row(
            conn,
            operation_id=operation_id,
            node_id=node_id,
            kind=kind,
            created_by=_text(user.get("id")),
            created_at=created_at,
            components=components,
            note=note,
            expected_control_revision=expected,
            node_row=node_row,
            install_dir=install_dir,
            artifact_version=artifact_version,
            artifact_sha256=artifact_sha256,
            install_policy_sha256=policy_sha256,
        )
    except pg_errors.UniqueViolation:
        # 并发下另一请求刚占用了本节点的未结槽位：同样按互斥 409，不把 500 抛给客户端。
        raise ApiError(
            "node.operation_conflict",
            f"节点 {node_id} 刚被另一个未结维护操作占用；同一节点同时只能有一个未结/未知操作",
        ) from None

    if kind == "install":
        # 首次安装保存非秘密安装归属记录（架构 :1458）：
        # 与操作行同事务，受理就落库，执行器据此知道该动哪个目录、哪些路径不能删。
        await record_installation(
            conn,
            node_id,
            install_dir=install_dir or "",
            artifact_version=artifact_version,
            protected_paths=protected_paths,
            created_at=created_at,
        )

    # 审计与业务同事务（handler-conventions §3）。components / note 只能记在这里。
    detail = f"{node_id} operation={operation_id} kind={kind} components={','.join(components)}"
    if note:
        detail += f" note={note}"
    await audit_service.record_for(
        db=None, user=user, action="登记节点维护操作", target=detail, ip=ip or "", conn=conn
    )
    # 201 install（原进度记录）、202 stop/uninstall
    return CREATED_STATUS[kind], _operation_summary(row or {})


# --------------------------------------------------------------------------- #
# GET /nodes/{id}/operations —— 列表
# --------------------------------------------------------------------------- #
def _query_text(handler: Any, name: str) -> str | None:
    raw = handler.get_query_argument(name, None)
    if raw is None:
        return None
    text = raw.strip()
    return text or None


def _query_int(handler: Any, name: str, default: int) -> int:
    raw = handler.get_query_argument(name, None)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip(), 10)
    except ValueError:
        raise bad_param(name, "必须是整数") from None


def _query_time(handler: Any, name: str) -> datetime | None:
    text = _query_text(handler, name)
    if text is None:
        return None
    try:
        return timeutil.parse(text)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise bad_param(name, "必须是 %Y-%m-%d %H:%M:%S 或 ISO-8601 时间") from None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timeutil.TZ)


async def list_operations(
    db: Any, user: dict[str, Any] | None, node_id: str, handler: Any
) -> dict[str, Any]:
    """授权节点操作摘要列表（契约 §9.13.1 第 2 行）。

    排序固定 `created_at DESC, id DESC`（与索引 `idx_node_operation_node_created` 同向），
    同秒/同微秒多条也不会因翻页乱序。`size ≤ 100`，超出按通用分页口径夹取到 100
    （契约 §4「size 必须夹取上限」，不因超大 size 报 400）。不可见/未知节点 404。
    """
    assert_ops_read(user)
    await node_service.load_node(db, node_id)

    state = _query_text(handler, "state")
    if state is not None and state not in (
        "awaiting_report",
        "running",
        "succeeded",
        "failed",
        "unknown",
    ):
        raise bad_param("状态", "只能是 awaiting_report/running/succeeded/failed/unknown")
    kind = _query_text(handler, "kind")
    if kind is not None and kind not in KINDS:
        raise bad_param("操作类型", f"只能是 {'/'.join(KINDS)}")
    from_at = _query_time(handler, "from")
    to_at = _query_time(handler, "to")

    where = ["node_id = %s"]
    params: list[Any] = [node_id]
    if state is not None:
        where.append("state = %s")
        params.append(state)
    if kind is not None:
        where.append("kind = %s")
        params.append(kind)
    if from_at is not None:
        where.append("created_at >= %s")
        params.append(from_at)
    if to_at is not None:
        where.append("created_at <= %s")
        params.append(to_at)
    clause = " WHERE " + " AND ".join(where)

    page, size = parse_paging(handler)
    size = min(size, MAX_LIST_SIZE)

    total = int(
        await db.fetch_value(f"SELECT count(*) AS c FROM dfc_node_operation{clause}", tuple(params))
        or 0
    )
    rows = await db.fetch_all(
        f"SELECT {_OP_COLUMNS} FROM dfc_node_operation{clause}"
        " ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
        tuple(params) + (size, (page - 1) * size),
    )
    return paged([_operation_item(row) for row in rows], total, page, size)


# --------------------------------------------------------------------------- #
# GET /nodes/{id}/operations/{operation_id} —— 详情
# --------------------------------------------------------------------------- #
async def _load_operation(db: Any, node_id: str, operation_id: str) -> dict[str, Any]:
    """按「路径 + 节点归属」取操作行；不属于该节点与不存在都回 404 `node.operation_not_found`。

    契约 §9.13.1 第 3 行「路径与操作不匹配 404 node.operation_not_found」。
    """
    row = await _fetch_one(
        db,
        f"SELECT {_OP_COLUMNS} FROM dfc_node_operation WHERE id = %s AND node_id = %s",
        (operation_id, node_id),
    )
    if row is None:
        raise ApiError(
            "node.operation_not_found", f"节点 {node_id} 下没有维护操作 {operation_id}"
        )
    return row


async def get_operation(
    db: Any, user: dict[str, Any] | None, node_id: str, operation_id: str
) -> dict[str, Any]:
    """单条维护操作 + `steps[]`（契约 §9.13.1 第 3 行）。

    `updated_at` 在 DDL 里没有列，按可派生口径取
    `COALESCE(last_received_at, finished_at, started_at, created_at)`：它是「本条记录
    最后一次被事件推进的时间」；从未收到报告时等于 created_at（状态仍是 awaiting_report）。
    时间未知一律 null；离线/无报告不推断失败/成功。
    """
    assert_ops_read(user)
    await node_service.load_node(db, node_id)
    row = await _load_operation(db, node_id, operation_id)
    events = await _fetch_all(
        db,
        f"SELECT {_EVENT_COLUMNS} FROM dfc_node_operation_event"
        " WHERE operation_id = %s ORDER BY received_at, id",
        (operation_id,),
    )
    updated = (
        row.get("last_received_at")
        or row.get("finished_at")
        or row.get("started_at")
        or row.get("created_at")
    )
    item: dict[str, Any] = {
        "operation_id": _text(row.get("id")),
        "node_id": _text(row.get("node_id")),
        "kind": _text(row.get("kind")),
        "state": _text(row.get("state")),
        "revision": int(row.get("revision") or 0),
        "created_at": _ts(row.get("created_at")),
        "updated_at": _ts(updated),
        "steps": _steps_from_events(events),
        "last_received_at": _ts(row.get("last_received_at")),
        "safe_error_code": row.get("safe_error_code"),
    }
    if _text(row.get("kind")) in CONTROL_KINDS:
        # 控制项另含五个控制字段（契约 §9.13.1 成功列）。口径：
        # `control_revision` / `scheduling_disabled` / `drain_operation_id` 是提交回执里
        # **创建时固定**的事实（回执不被后续进度改写）；`safe_to_stop` / `blocked_reasons`
        # 读活列 —— 它们由后台事实核对推进，这里只读不推（GET 本身不推进任何控制状态）。
        receipt = _receipt_of(row) or {}
        item["control_revision"] = _int_or_none(receipt.get("control_revision"))
        item["scheduling_disabled"] = bool(receipt.get("scheduling_disabled"))
        item["drain_operation_id"] = receipt.get("drain_operation_id")
        item["safe_to_stop"] = bool(row.get("safe_to_stop"))
        item["blocked_reasons"] = _blocked_of_row(row)
    elif _text(row.get("kind")) in OS_KINDS:
        # 三类 OS 动作另含受理时冻结的 `credential_revision` / `host_identity`
        # （架构 :1462「创建操作固定所用 credential revision、目标 host identity」），
        # 删除流程复用 uninstall 记录时还有 `service_action`（契约 §9.13.1 末段）。
        # 这三列由 0038 补；未应用时 _read_optional_columns 返回空 dict，形状不变。
        item.update(_frozen_fields(await _read_optional_columns(db, operation_id)))
    return item


# --------------------------------------------------------------------------- #
# GET .../events —— 事件分页（按 event_seq）
# --------------------------------------------------------------------------- #
async def list_events(
    db: Any,
    user: dict[str, Any] | None,
    node_id: str,
    operation_id: str,
    handler: Any,
) -> dict[str, Any]:
    """事件列表（契约 §9.13.1 第 4 行）：`after_seq?`、`limit≤100`，200 `{items,next_after_seq}`。

    event_seq 口径见模块 docstring 第 7 条：自 0074 起是**落库列**（同一 operation_id
    内严格递增，写入时由 INSERT 算出），分页直接用 `event_seq > after_seq` 走
    `uq_node_operation_event_seq`。`next_after_seq` = 本页最后一项的 seq（空页则原样回传
    after_seq），客户端据此续取；到末页时下一页为空，不伪造 `has_more`。
    """
    assert_ops_read(user)
    await node_service.load_node(db, node_id)
    await _load_operation(db, node_id, operation_id)

    after_seq = _query_int(handler, "after_seq", 0)
    if after_seq < 0:
        raise bad_param("事件序号", "必须大于等于 0")
    limit = _query_int(handler, "limit", DEFAULT_EVENT_LIMIT)
    if limit < 1:
        raise bad_param("每页数量", "必须在 1 到 100 之间")
    limit = min(limit, MAX_EVENT_LIMIT)

    rows = await db.fetch_all(
        f"SELECT {_EVENT_COLUMNS} FROM dfc_node_operation_event"
        " WHERE operation_id = %s AND event_seq > %s ORDER BY event_seq LIMIT %s",
        (operation_id, after_seq, limit),
    )
    items = [_event_item(row) for row in rows]
    next_after_seq = int(rows[-1].get("event_seq") or 0) if rows else after_seq
    return {"items": items, "next_after_seq": next_after_seq}


# --------------------------------------------------------------------------- #
# POST .../events —— 单条进度事件（与操作状态同事务）
# --------------------------------------------------------------------------- #
async def _event_seq_of(conn: Any, operation_id: str, received_at: Any, event_id: str) -> int:
    """读出这条事件落库后的 `event_seq`（口径同模块 docstring 第 7 条）。

    `received_at` 形参只为兼容既有调用方而保留（0074 之前用它现算序号）：序号现在是写入
    时算好并落库的列，读它才与 `list_events` 的分页口径一致。
    """
    del received_at  # 兼容形参，不参与计算
    value = await _fetch_one(
        conn,
        "SELECT event_seq AS c FROM dfc_node_operation_event"
        " WHERE operation_id = %s AND id = %s",
        (operation_id, event_id),
    )
    return int((value or {}).get("c") or 0)


def _same_content(existing: dict[str, Any], *, step_name: str, status: str,
                  occurred_at: datetime, component: str | None, action: str | None,
                  started_at: datetime | None, finished_at: datetime | None,
                  result_summary: str | None,
                  safe_error_code: str | None,
                  safe_error_message: str | None) -> bool:
    """同 event_id 的「同内容」判定：比对**全部已落库**的上报字段（0026 之后含组件/动作/本地时间/成果摘要）。"""
    if _text(existing.get("step_name")) != step_name:
        return False
    if _text(existing.get("result")) != status:
        return False
    if (existing.get("occurred_at") or None) != occurred_at:
        return False
    if (existing.get("component") or None) != (component or None):
        return False
    if (existing.get("action") or None) != (action or None):
        return False
    if (existing.get("started_at") or None) != (started_at or None):
        return False
    if (existing.get("finished_at") or None) != (finished_at or None):
        return False
    if (existing.get("result_summary") or None) != (result_summary or None):
        return False
    if (existing.get("safe_error_code") or None) != (safe_error_code or None):
        return False
    return (existing.get("safe_error") or None) == (safe_error_message or None)


async def record_event(
    conn: Any,
    user: dict[str, Any],
    node_id: str,
    operation_id: str,
    payload: Any,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """登记一条进度事件（契约 §9.13.1 第 5 行）。

    - 同 event_id 同内容 → 幂等返回原结果（202，原 event_seq/received_at）；
    - 同 event_id 异内容 → 409 `node.operation_conflict`；
    - 字段非法 / 超 16KiB → 400 `node.operation_invalid`；
    - step_id 为空 → 更新操作整体状态；非空 → 只更新该步骤；
    - 事件与操作状态**同事务**保存（`conn` 来自 `idempotency.run`），
      **不推进**节点心跳/采样/任务 lease（本函数根本不碰 `dfc_node`）。
    """
    scope.assert_super(user)
    body = _require_object(payload)
    _reject_forbidden(body)

    event_id = _uuid_field(body, "event_id")
    status = _enum_field(body, "status", EVENT_STATUSES)
    step_id = _opt_text(body, "step_id")
    component = _opt_text(body, "component")
    action = _opt_text(body, "action")
    occurred_at = _time_field(body, "occurred_at", required=True)
    started_at = _time_field(body, "started_at")
    finished_at = _time_field(body, "finished_at")
    result_text = _opt_text(body, "result")
    safe_error_code = _opt_text(body, "safe_error_code", limit=120)
    safe_error_message = _opt_text(body, "safe_error_message")
    delayed_flag = _bool_field(body, "delayed")
    if started_at is not None and finished_at is not None and finished_at < started_at:
        raise _invalid("结束时间不能早于开始时间")

    await node_service.load_node(conn, node_id)
    operation = await _fetch_one(
        conn,
        f"SELECT {_OP_COLUMNS} FROM dfc_node_operation WHERE id = %s AND node_id = %s FOR UPDATE",
        (operation_id, node_id),
    )
    if operation is None:
        raise ApiError(
            "node.operation_not_found", f"节点 {node_id} 下没有维护操作 {operation_id}"
        )

    step_name = step_id or ""
    existing = await _fetch_one(
        conn,
        f"SELECT {_EVENT_COLUMNS} FROM dfc_node_operation_event"
        " WHERE operation_id = %s AND id = %s",
        (operation_id, event_id),
    )
    if existing is not None:
        if _same_content(
            existing,
            step_name=step_name,
            status=status,
            occurred_at=occurred_at,
            component=component,
            action=action,
            started_at=started_at,
            finished_at=finished_at,
            result_summary=result_text,
            safe_error_code=safe_error_code,
            safe_error_message=safe_error_message,
        ):
            seq = await _event_seq_of(
                conn, operation_id, existing.get("received_at"), event_id
            )
            return 202, {
                "operation_id": operation_id,
                "event_id": event_id,
                "event_seq": seq,
                "received_at": _ts(existing.get("received_at")),
                "state": _text(operation.get("state")),
                "revision": int(operation.get("revision") or 0),
            }
        raise ApiError(
            "node.operation_conflict",
            f"事件号 {event_id} 已记录，但本次内容与已记录的不一致（步骤/状态/发生时间/失败原因不同）",
        )

    current_state = _text(operation.get("state"))
    if current_state in TERMINAL_STATES:
        # 取舍（契约未明确）：终态已结（finished_at 非空）后不再改写，避免把已结结果
        # 悄悄回退成 running/unknown；同 event_id 的重送已在上面幂等返回。
        raise ApiError(
            "node.operation_conflict",
            f"维护操作 {operation_id} 已结为 {current_state}，新的进度事件不再改写已结结果"
            "（若结果实际不明，请登记一条新的维护操作并说明原因）",
        )

    received_at = timeutil.utcnow()
    # `delayed` 是派生量（见模块 docstring 第 6 条）：上报方若显式给了，必须与
    # 「received_at - occurred_at > DELAYED_SECONDS」一致，否则 400 ——
    # 派生量不接受由上报方改写，否则等于让客户端自证补报口径。
    derived_delayed = (received_at - occurred_at).total_seconds() > DELAYED_SECONDS
    if delayed_flag is not None and delayed_flag != derived_delayed:
        raise _invalid(
            "delayed 是派生量，不能由上报方改写（与实际接收延迟不一致）"
        )
    try:
        await _execute(
            conn,
            "INSERT INTO dfc_node_operation_event"
            " (operation_id, id, step_name, result, occurred_at, received_at,"
            "  reported_by, recorded_by, component_version, safe_error_code, safe_error,"
            "  component, action, started_at, finished_at, result_summary,"
            "  event_seq, delayed, event_sha256)"
            " VALUES (%s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
            "  COALESCE((SELECT MAX(event_seq) FROM dfc_node_operation_event"
            "    WHERE operation_id = %s), 0) + 1, %s, %s)",
            (
                operation_id,
                event_id,
                # 0074：空 step_id = 操作整体事件，落 NULL（读侧 _text() 归一，语义不变）。
                step_name or None,
                status,
                occurred_at,
                received_at,
                _text(user.get("id")),
                # 没有 component_version 列语义的上报值：留空，不拿 component 冒充版本。
                None,
                safe_error_code,
                safe_error_message,
                component,
                action,
                started_at,
                finished_at,
                result_text,
                # event_seq 的同语句派生（持操作行锁，见 docstring 第 7 条）。
                operation_id,
                derived_delayed,
                _event_digest(
                    operation_id=operation_id,
                    event_id=event_id,
                    step_name=step_name,
                    status=status,
                    occurred_at=occurred_at,
                    component=component,
                    action=action,
                    started_at=started_at,
                    finished_at=finished_at,
                    result_summary=result_text,
                    safe_error_code=safe_error_code,
                    safe_error_message=safe_error_message,
                ),
            ),
        )
    except pg_errors.UniqueViolation:
        raise ApiError(
            "node.operation_conflict",
            f"事件号 {event_id} 刚被另一请求登记，内容与本次不同，请重新读取后补报",
        ) from None

    # ---- 操作状态推进（与事件插入同一事务）--------------------------------
    # 控制类（drain/resume）的 state 由控制回执与后台事实核对决定：进度事件在这里只许
    # 「记录本机实际发生了什么」（revision+1、last_received_at），不许覆盖控制 state、
    # 清调度禁用、推进心跳，也不许用 succeeded 解除任何保护（契约 §9.13.1 正文）。
    if not step_name and _text(operation.get("kind")) in CONTROL_KINDS:
        await _execute(
            conn,
            "UPDATE dfc_node_operation SET revision = revision + 1, last_received_at = %s"
            " WHERE id = %s",
            (received_at, operation_id),
        )
    elif not step_name:
        # step_id 为空 = 操作整体状态：直接按事件枚举推进（unknown 明确不等于成功/失败）。
        new_state = status
        new_finished = None
        if status in TERMINAL_STATES:
            # 终态必须有 finished_at（ck_node_operation_finished）；优先用本机报告的
            # finished_at，没给则用本机发生时间 occurred_at —— 都是本机事实，不用服务器时间。
            new_finished = finished_at or occurred_at
        await _execute(
            conn,
            "UPDATE dfc_node_operation SET revision = revision + 1,"
            " state = %s, started_at = COALESCE(started_at, %s), last_received_at = %s,"
            " finished_at = %s, safe_error_code = COALESCE(%s, safe_error_code)"
            " WHERE id = %s",
            (
                new_state,
                occurred_at,
                received_at,
                new_finished,
                safe_error_code,
                operation_id,
            ),
        )
    else:
        # 步骤级事件只更新该步骤，不替整条操作下结论；唯一例外是「操作已开始」这一事实
        # （awaiting_report → running），它由第一条事件证明，不是推断成功/失败。
        await _execute(
            conn,
            "UPDATE dfc_node_operation SET revision = revision + 1,"
            " state = CASE WHEN state = 'awaiting_report' THEN 'running' ELSE state END,"
            " started_at = COALESCE(started_at, %s), last_received_at = %s"
            " WHERE id = %s",
            (occurred_at, received_at, operation_id),
        )

    updated = await _fetch_one(
        conn,
        f"SELECT {_OP_COLUMNS} FROM dfc_node_operation WHERE id = %s",
        (operation_id,),
    )
    seq = await _event_seq_of(conn, operation_id, received_at, event_id)

    detail = (
        f"{node_id} operation={operation_id} event={event_id}"
        f" step={step_name or '(操作整体)'} status={status}"
    )
    if component:
        detail += f" component={component}"
    if action:
        detail += f" action={action}"
    if result_text:
        detail += f" result={result_text}"
    if safe_error_code:
        detail += f" error={safe_error_code}"
    await audit_service.record_for(
        db=None, user=user, action="登记节点维护进度", target=detail, ip=ip or "", conn=conn
    )
    return 202, {
        "operation_id": operation_id,
        "event_id": event_id,
        "event_seq": seq,
        "received_at": _ts(received_at),
        "state": _text((updated or {}).get("state")),
        "revision": int((updated or {}).get("revision") or 0),
    }