"""step 子进程侧：把「冻结资源输入的清单」映射成只读 mmap（§3.2.4、D-160）。

父进程（`dfc.runtime.resources.execution_inputs.ensure_lease_inputs`）按
execution+step+attempt+epoch 物化产物并落清单；子进程这里只做三件事：

1. 按同一条命名规则找清单（目录来自 `DFC_RESOURCE_MMAP_DIR`，未配置即系统临时目录）；
2. 逐条 `open_artifact(..., verify=True)`：`mmap.ACCESS_READ` 只读映射 + 复核索引摘要与
   行区摘要（文件被改一字节就失败）；
3. 再复核清单里声明的 `sha256`/`version_id`/`resource_id`/`row_count`/`columns`/
   `size_bytes`/`artifact_bytes` 与产物头一致——清单与产物必须指向同一份冻结版本。

**已知洞口**（D-160 残留，见差异文档）：清单不存在时按「本步骤没有冻结资源输入」处理，
因为子进程无法区分「没有资源集」和「父进程没来得及写清单」。父进程失败时会尽力先写一份
`ok: false` 的毒清单，这条路径一定是**失败**而不是静默通过。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Iterator

from dfc.common.errors import ApiError
from dfc.runtime.resources import materialize as materialize_module
from dfc.runtime.resources.execution_inputs import (
    StepInputEntry,
    StepInputManifest,
    manifest_path,
)

#: 清单与产物对不上时的统一文案（不泄露任何行内容）。
_MISMATCH = "资源版本只读物化文件与执行期冻结元数据不一致（请重新发布该资源）"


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
    path = manifest_path(
        execution_id=execution_id,
        step_id=step_id,
        attempt=getattr(plan, "attempt", 1),
        epoch=getattr(plan, "epoch", 0),
        directory=directory,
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

    handles: dict[str, Any] = {}
    try:
        for index, entry in enumerate(manifest.entries):
            handle = materialize_module.open_artifact(entry.path, keep=keep, verify=True)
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
