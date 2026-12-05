"""资源版本的本机只读访问（§3.2、`docs/design/数织云DFC架构设计.md:174`）。

四个子模块各管一件事，谁也不替谁兜底：

- `codec`：快照的字节格式（`pickle` protocol 5 的 `list[dict]`，§240）。格式是契约，
  所以键序在编码时定死，换编码器就等于换版本。
- `store`：`dfc_resource_version` 的读写（定版、取版、裁剪保留最近 10 版，§3431），
  以及 `materialize_version`——「取精确版本 → 校验指纹 → 落只读产物」的唯一入口。
- `refresh`：同步面，按 `refresh_cron` 连客户源库整表拉快照（§289/§500）。
- `materialize`：把某版本的字节落成本机**只读 mmap 文件 + 完整行索引**，供 step 子进程
  只读映射（§3.2.1 `:226-231`、§3.2.4 `:270`）。父进程负责校验与生命周期，子进程只映射。
  **不设任何缓存容量门禁**（§3.2.2 `:232`）：只在真正分配或落盘失败时硬失败。
"""

from dfc.runtime.resources import codec, execution_inputs, materialize, refresh, store
from dfc.runtime.resources.codec import (
    FORMAT_VERSION,
    PICKLE_PROTOCOL,
    CodecError,
    Snapshot,
    SnapshotBuilder,
    decode,
    digest,
    encode,
    pack,
)
from dfc.runtime.resources.execution_inputs import (
    MANIFEST_FORMAT,
    StepInputEntry,
    StepInputManifest,
    ensure_lease_inputs,
    frozen_members,
    manifest_directory,
    manifest_path,
    maybe_sweep,
    sweep_inputs,
)
from dfc.runtime.resources.materialize import (
    ARTIFACT_FORMAT,
    MaterializedVersion,
    artifact_path,
    cleanup_unpinned,
    default_directory,
    materialize as materialize_payload,
    open_artifact,
    release_artifact,
    retain_artifact,
)
from dfc.runtime.resources.refresh import (
    CATCHUP_TRUNCATED_EVENT,
    LOOKBACK_CLAMPED_EVENT,
    MAX_CATCHUP,
    MAX_LOOKBACK_HOURS,
    RefreshOutcome,
    due_resources,
    due_slots,
    next_due,
    read_all,
    read_snapshot,
    refresh_due,
    refresh_resource,
)
from dfc.runtime.resources.store import (
    KEEP_VERSIONS,
    PIN_KINDS,
    PublishResult,
    ResourceError,
    ResourceVersion,
    get_version,
    list_versions,
    materialize_version,
    pins_of,
    prune_versions,
    publish,
    verify_payload_bytes,
)

__all__ = [
    "ARTIFACT_FORMAT",
    "CATCHUP_TRUNCATED_EVENT",
    "FORMAT_VERSION",
    "KEEP_VERSIONS",
    "LOOKBACK_CLAMPED_EVENT",
    "MANIFEST_FORMAT",
    "MAX_CATCHUP",
    "MAX_LOOKBACK_HOURS",
    "PIN_KINDS",
    "PICKLE_PROTOCOL",
    "CodecError",
    "MaterializedVersion",
    "PublishResult",
    "RefreshOutcome",
    "ResourceError",
    "ResourceVersion",
    "Snapshot",
    "SnapshotBuilder",
    "StepInputEntry",
    "StepInputManifest",
    "artifact_path",
    "cleanup_unpinned",
    "codec",
    "decode",
    "default_directory",
    "digest",
    "due_resources",
    "due_slots",
    "encode",
    "ensure_lease_inputs",
    "execution_inputs",
    "frozen_members",
    "get_version",
    "list_versions",
    "manifest_directory",
    "manifest_path",
    "materialize",
    "materialize_payload",
    "materialize_version",
    "maybe_sweep",
    "next_due",
    "open_artifact",
    "pack",
    "pins_of",
    "prune_versions",
    "publish",
    "read_all",
    "read_snapshot",
    "refresh",
    "refresh_due",
    "refresh_resource",
    "release_artifact",
    "retain_artifact",
    "store",
    "sweep_inputs",
    "verify_payload_bytes",
]
