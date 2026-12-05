"""step 子进程侧：把「冻结资源输入的清单」映射成只读 mmap（§3.2.4、D-160）。

父进程（`dfc.runtime.resources.execution_inputs.ensure_lease_inputs`）按
execution+step+attempt+epoch 物化产物并落清单；子进程这里只做三件事：

1. 按同一条命名规则找清单（目录来自 `DFC_RESOURCE_MMAP_DIR`，未配置即系统临时目录）；
2. 逐条 `open_artifact(..., verify=True)`：`mmap.ACCESS_READ` 只读映射 + 复核索引摘要与
   行区摘要（文件被改一字节就失败）；
3. 再复核清单里声明的 `sha256`/`version_id`/`resource_id`/`row_count`/`columns`/
   `size_bytes`/`artifact_bytes` 与产物头一致——清单与产物必须指向同一份冻结版本；
4. **证据 fencing**（A18）：清单的 execution/step/attempt/epoch、`resource_set_id`、
   `manifest_sha256` 与计划里盖章的三个绑定令牌逐项比对（`_check_evidence`），任何不符
   都失败封闭。这一层解决的是「清单属于旧集/旧尝试」——光看文件名判不出来。

**已知洞口**（D-160 残留，见差异文档）：清单不存在时按「本步骤没有冻结资源输入」处理，
因为子进程无法区分「没有资源集」和「父进程没来得及写清单」。父进程失败时会尽力先写一份
`ok: false` 的毒清单，这条路径一定是**失败**而不是静默通过。

清单只按 `attempt/epoch` 定名、不含绑定身份，所以「同一次尝试内的块间切换」不能靠新清单
文件表达：父进程在派发前比对绑定集与已物化集，必要时按绑定集重新物化
（`resource_update._rebind_stale_inputs`）。见 `docs/impl/文档与实现差异.md` §9.39。
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Any, Iterator

from dfc.common.errors import ApiError
from dfc.runtime.resources import materialize as materialize_module
from dfc.runtime.resources.execution_inputs import (
    StepInputEntry,
    StepInputManifest,
    manifest_path,
)
from dfc.runtime.step.plan import TRANSFORM_INPUT_IDENTITY

#: Windows 盘符绝对路径：`C:\dir\file` / `C:/dir/file`。
_DRIVE_PATH = re.compile(r"^([A-Za-z]):[\\/](.*)$")


def _drive_to_wsl(path: str) -> str:
    """Windows 盘符路径 → WSL 挂载路径（`C:\a\b` → `/mnt/c/a/b`）。

    纯字符串变换，不判断存在性；非盘符路径原样返回。只用于**跨主机**场景：父进程在
    Windows 侧算路径、子进程在 WSL 里打开同一份共享磁盘。
    """
    match = _DRIVE_PATH.match(str(path or ""))
    if match is None:
        return str(path or "")
    return f"/mnt/{match.group(1).lower()}/" + match.group(2).replace("\\", "/")


def _host_path(path: str) -> str:
    """把父进程视角的绝对路径还原成本进程能打开的路径。

    - 同机（两侧都是 POSIX，或路径本来就是本机的）：原样返回；
    - Windows 父进程 + WSL 子进程：盘符路径换成 `/mnt/<盘符>`，**只有换出来的路径确实
      存在才采用**，否则保留原值让 `open_artifact` 报错——不猜、不静默降级。
    """
    text = str(path or "")
    if not text or os.name != "posix":
        return text
    mapped = _drive_to_wsl(text)
    if mapped != text and os.path.exists(mapped):
        return mapped
    return text


#: 清单与产物对不上时的统一文案（不泄露任何行内容）。
_MISMATCH = "资源版本只读物化文件与执行期冻结元数据不一致（请重新发布该资源）"
#: 清单自证不过 / 与计划里的绑定令牌不符时的统一文案（A18 fencing，fail closed）。
_EVIDENCE = "执行期资源输入清单与本步骤的绑定证据不一致（请重新开始这次执行）"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def _evidence_error(detail: str) -> ApiError:
    return ApiError("common.internal_error", f"{_EVIDENCE}：{detail}")


def _text(value: Any, default: str = "") -> str:
    if value is None:
        return default
    text = str(value).strip()
    return text or default


def _close_quiet(handle: Any) -> None:
    try:
        handle.close()
    except Exception:  # noqa: BLE001 - 关闭失败不影响已经确定的失败结论
        pass


def _verify(entry: StepInputEntry, handle: Any) -> None:
    """清单声明与产物头逐项比对；任何不一致都失败（不降级为「尽力读」）。"""
    text_checks = (
        (_text(getattr(handle, "resource_id", "")), entry.resource_id),
        (_text(getattr(handle, "version_id", "")), entry.version_id),
        (_text(getattr(handle, "digest", "")), entry.sha256),
    )
    for actual, declared in text_checks:
        if declared and actual != declared:
            raise ApiError("common.internal_error", _MISMATCH)
    int_checks = (
        (int(getattr(handle, "row_count", 0) or 0), int(entry.row_count)),
        (int(getattr(handle, "size_bytes", 0) or 0), int(entry.size_bytes)),
        (int(getattr(handle, "artifact_bytes", 0) or 0), int(entry.artifact_bytes)),
    )
    for actual, declared in int_checks:
        if actual != declared:
            raise ApiError("common.internal_error", _MISMATCH)
    columns = tuple(str(item) for item in (getattr(handle, "columns", ()) or ()))
    if entry.columns and columns != tuple(entry.columns):
        raise ApiError("common.internal_error", _MISMATCH)


def _check_evidence(manifest: StepInputManifest, plan: Any) -> None:
    """清单自证 + 与计划里的绑定令牌比对（A18 fencing，设计 §3.2.5 第 5/6 步）。

    为什么子进程要自己再查一遍：`dispatch.write_plan` 盖章的三项令牌是**父进程派发时
    实际看到的绑定**（目标 `resource_set_id`、冻结集 `manifest_sha256` 及由它派生的输入
    身份）。子进程的清单是按 `execution+step+attempt+epoch` 定名的普通文件，可能属于
    另一次尝试、也可能是切换前的旧集；只靠「文件名对得上」就开 mmap，正是「runner 读到
    旧版本」的来路。所以这里逐项比对，任何一处不符都 fail closed——宁可本步失败并让
    派工重来，也不许拿一份与账上证据不符的输入去算。

    三层检查（都由清单自己或计划令牌给出，不需要连库）：

    1. **归属**：清单的 execution/step/attempt/epoch 必须就是本计划的这一次尝试；
    2. **自证**：条目字段良构（binding_id 唯一非空、`sha256` 是 64 位小写十六进制、
       计数非负），清单声明了绑定集时 `manifest_sha256` 也必须是摘要——半写/手改的
       清单在这里被挡住；
    3. **令牌**：计划里非空的三项必须与清单一致（老计划三者皆空 → 只做前两层，
       保持向后兼容）。
    """
    if (
        _text(getattr(manifest, "execution_id", "")) != _text(getattr(plan, "execution_id", ""))
        or _text(getattr(manifest, "step_id", "")) != _text(getattr(plan, "step_id", ""))
        or int(getattr(manifest, "attempt", 0) or 0) != int(getattr(plan, "attempt", 1) or 1)
        or int(getattr(manifest, "epoch", 0) or 0) != int(getattr(plan, "epoch", 0) or 0)
    ):
        raise _evidence_error(
            "清单归属 {}/{}/a{}/e{} 与本计划 {}/{}/a{}/e{} 不同".format(
                _text(getattr(manifest, "execution_id", "")),
                _text(getattr(manifest, "step_id", "")),
                int(getattr(manifest, "attempt", 0) or 0),
                int(getattr(manifest, "epoch", 0) or 0),
                _text(getattr(plan, "execution_id", "")),
                _text(getattr(plan, "step_id", "")),
                int(getattr(plan, "attempt", 1) or 1),
                int(getattr(plan, "epoch", 0) or 0),
            )
        )
    bindings: set[str] = set()
    for entry in manifest.entries:
        binding_id = _text(entry.binding_id)
        if not binding_id:
            raise _evidence_error("清单里存在没有绑定位置的条目")
        if binding_id in bindings:
            raise _evidence_error(f"清单里绑定位置 {binding_id} 重复")
        bindings.add(binding_id)
        if not _SHA256.match(_text(entry.sha256)):
            raise _evidence_error(f"绑定位置 {binding_id} 的内容摘要不是 64 位小写十六进制")
        if int(entry.row_count) < 0 or int(entry.size_bytes) < 0 or int(entry.artifact_bytes) < 0:
            raise _evidence_error(f"绑定位置 {binding_id} 的行数/字节数出现负值")
    set_id = _text(getattr(manifest, "resource_set_id", ""))
    manifest_sha256 = _text(getattr(manifest, "manifest_sha256", ""))
    if (set_id or manifest_sha256) and not _SHA256.match(manifest_sha256):
        raise _evidence_error("清单缺少冻结集的清单摘要")
    expected_set_id = _text(getattr(plan, "input_resource_set_id", ""))
    if expected_set_id and expected_set_id != set_id:
        raise _evidence_error(
            f"计划绑定资源集 {expected_set_id}，清单指向 {set_id or '空集'}"
        )
    expected_manifest = _text(getattr(plan, "input_manifest_sha256", ""))
    if expected_manifest and expected_manifest != manifest_sha256:
        raise _evidence_error(
            f"计划绑定清单摘要 {expected_manifest}，清单声明 {manifest_sha256 or '空'}"
        )
    expected_identity = _text(getattr(plan, "input_identity", ""))
    if expected_identity and manifest_sha256:
        derived = f"{TRANSFORM_INPUT_IDENTITY}:{manifest_sha256}"
        if expected_identity != derived:
            raise _evidence_error(
                f"计划绑定输入身份 {expected_identity}，由清单摘要应为 {derived}"
            )


@dataclass
class StepInputs:
    """一次 step 尝试打开的只读输入集合（按绑定 id 索引）。"""

    manifest: StepInputManifest | None = None
    handles: dict[str, Any] = field(default_factory=dict)
    found: bool = False
    path: str = ""

    @property
    def resource_set_id(self) -> str:
        return self.manifest.resource_set_id if self.manifest is not None else ""

    @property
    def manifest_sha256(self) -> str:
        return self.manifest.manifest_sha256 if self.manifest is not None else ""

    @property
    def entries(self) -> tuple[StepInputEntry, ...]:
        return self.manifest.entries if self.manifest is not None else ()

    @property
    def binding_ids(self) -> tuple[str, ...]:
        return tuple(self.handles)

    @property
    def row_count(self) -> int:
        """所有输入的行数之和（只用于日志/自检，不代表过滤后的规模）。"""
        return sum(int(getattr(handle, "row_count", 0) or 0) for handle in self.handles.values())

    def handle_for(self, binding_id: str) -> Any:
        return self.handles.get(_text(binding_id))

    def iter_rows(self, binding_id: str) -> Iterator[dict[str, Any]]:
        handle = self.handle_for(binding_id)
        if handle is None:
            raise ApiError("common.internal_error", "执行期资源输入缺少绑定的只读产物（请重新开始这次执行）")
        return handle.iter_rows()

    def close(self) -> None:
        for handle in list(self.handles.values()):
            _close_quiet(handle)
        self.handles.clear()

    def __len__(self) -> int:
        return len(self.handles)

    def __bool__(self) -> bool:
        return bool(self.handles)

    def __enter__(self) -> "StepInputs":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


def open_step_inputs(
    plan: Any,
    *,
    directory: str | None = None,
    keep: bool = False,
) -> StepInputs:
    """按计划里的 execution/step/attempt/epoch 打开本步骤的冻结资源输入。

    清单缺失时的判据是计划里的**显式字段** `expect_inputs`（父进程在
    `dispatch.write_plan` 落计划时按「清单已写好」盖章），不是文件名或目录猜测：

    - `expect_inputs` 为真 ⇒ 父进程声明过本步骤要读资源输入，清单却读不到 —— 直接失败，
      绝不静默降级成「无输入」（D-160 残留洞 2，task-85）；
    - 为假 ⇒ 计划不是经由 `dispatch.write_plan` 落盘的（直接构造的 `StepPlan`、手写的旧
      计划 JSON），维持空输入，保证旧调用方式仍能跑。
    """
    execution_id = _text(getattr(plan, "execution_id", ""))
    step_id = _text(getattr(plan, "step_id", ""))
    if not execution_id or not step_id:
        return StepInputs()
    # 目录优先级：调用方显式给 > 计划里父进程实际用过的目录 > 本机默认目录。
    # 计划里的目录是跨主机部署时唯一可靠的线索（见 `StepPlan.input_manifest_dir`）。
    base = directory or str(getattr(plan, "input_manifest_dir", "") or "") or None
    path = manifest_path(
        execution_id=execution_id,
        step_id=step_id,
        attempt=getattr(plan, "attempt", 1),
        epoch=getattr(plan, "epoch", 0),
        directory=(_host_path(base) if base else None),
    )
    if not os.path.exists(path):
        if bool(getattr(plan, "expect_inputs", False)):
            raise ApiError(
                "common.internal_error",
                "执行期资源输入清单缺失：父进程已声明本步骤需要资源输入，"
                "计划里却找不到对应的清单（请重新开始这次执行）",
            )
        return StepInputs(found=False, path=path)

    manifest = StepInputManifest.load(path)
    if not manifest.ok:
        reason = manifest.reason or "父进程没有给出原因"
        raise ApiError("common.internal_error", f"执行期资源输入没有准备好：{reason}")
    # 证据先于产物：归属/令牌不符时连 mmap 都不开（A18 fencing）
    _check_evidence(manifest, plan)

    handles: dict[str, Any] = {}
    try:
        for index, entry in enumerate(manifest.entries):
            handle = materialize_module.open_artifact(
                _host_path(entry.path), keep=keep, verify=True
            )
            try:
                _verify(entry, handle)
            except BaseException:
                _close_quiet(handle)
                raise
            handles[entry.binding_id or f"#{index}"] = handle
    except BaseException:
        for handle in handles.values():
            _close_quiet(handle)
        raise
    return StepInputs(manifest=manifest, handles=handles, found=True, path=path)
