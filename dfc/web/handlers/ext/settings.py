"""系统设置：`GET /settings`、`PUT /settings`（契约 §8.8 / §9.8）、
`GET /settings/catalog`、`POST /settings/retention-preview`（契约 §9.16）。

**这里只有转发，没有第二条校验线。** 25 个业务键的类型、区间、交叉校验
（`heartbeat_task < heartbeat_node`、`node_sample_stale_sec >= 3 * node_sample_interval_sec`）、
保留期硬下限（`setting.retention_below_min`）、缩短保留期的二次确认
（`setting.retention_shorten_confirm`）、`setting.block_too_large`、
写库 UPSERT 与「修改设置」审计，全部由 `dfc/services/setting.py` 承担。在 handler 里
再抄一份校验，只会让两份规则慢慢漂移——页面上校验过了、落库被另一套规则拒掉，
是最难查的那类问题。

权限用 §9.9.1 的 `settings.read` / `settings.write`：契约 §8.8 明确 PUT /settings 只有
超管能改，而 `settings.write` 是平台安全动作（服务端锁定仅 super）；GET 走
`settings.read`，审计员可读。写用 `maintenance` 意图，只有 read 的账号会被挡下。
"""

from __future__ import annotations

from dfc.services import setting as setting_service
from dfc.services.workspace import scope

from ..base import ApiHandler

#: 契约 §9.16：读走 `settings.read`，改设置与保留期预演走锁定的 `settings.write`。
SETTING_READ = ("settings", "")
SETTING_WRITE = ("settings", "write")
class SettingsHandler(ApiHandler):
    """读全量设置 / 提交可写子集。

    GET 返回扁平对象：25 个业务键 + `updated_at` / `updated_by` + 并发控制元数据
    `revision` / `etag` / `effective_at`（契约 §9.16），`require_manual_confirm` 是布尔、
    `log_level` 是枚举文本、其余是整数；PUT 只接受 25 个业务键的子集，必须带 `If-Match`，
    成功后返回同一份全量对象（含新 revision/etag），页面不用再拉一次。

    缩短保留期的二次确认不占独立接口：PUT 若缩短了某个保留期而请求体没带
    `confirm_retention_shorten=true`，服务层抛 409（`data` 里是影响面：
    `table` / `from` / `to` / `will_delete_rows` / `oldest_kept`），由 `write_error`
    原样透出；确认标记是请求级参数，不落 `dfc_setting`。
    """

    required_perms = {
        "GET": SETTING_READ,
        "PUT": SETTING_WRITE,
    }

    async def get(self) -> None:
        # 契约 §9.16（:1639）要求响应体带 revision/etag/effective_at：前端拿不到
        # 版本号就带不出 If-Match，只能把设置页做成只读。ETag 响应头与 body
        # 里的 etag 同源（`"setting-<revision>"`），两者都给是为了让缓存/代理
        # 与页面取到同一个值。
        data = await setting_service.snapshot(self.db)
        self.set_header("ETag", data["etag"])
        self.write_json(data)

    async def put(self) -> None:
        # 契约 §9.16（:1641）：必须带 If-Match；缺失 428、格式错 400、库内已变 409
        expected = scope.parse_if_match(
            self.request.headers.get("If-Match"), setting_service.ETAG_ENTITY
        )
        # `body_json()` 已处理空体/非 JSON/非对象三种情况，这里不再重复判断
        payload = self.body_json()
        data = await setting_service.update(
            self.db,
            user=self.current_user,
            values=payload,
            ip=self.client_ip,
            expected_revision=expected,
        )
        self.set_header("ETag", data["etag"])
        self.write_json(data)


class RetentionPreviewHandler(ApiHandler):
    """`POST /settings/retention-preview`（契约 §9.16）：六项保留期的影响面预览。

    请求体两种写法都收（服务层 `_preview_input` 统一拆分）：

    * `{"changes": {"retention_alert_days": 30}, "expected_revision": 7}`
    * 或直接把六个 `retention_*_days` 摊在顶层（与 `PUT /settings` 同形）

    响应：`{current_revision, changes, impact:[{key,table,from,to,
    will_delete_rows,oldest_kept,min_days}], requires_confirm}`。`impact` 每项严格
    是契约 §9.16（`接口契约.md:1690`）的 7 键闭集，不多不少。**只估算不删行**：
    `impact` 的行数来自当前表快照的计数估算（封顶 10 万，超过写 `>=100000`），
    不是精确值，也不是「已删除」的证据。

    权限用 `("settings","settings.write","maintenance")`：预览虽然只读，但它暴露
    全平台各表的历史行量与最早保留点，与「能改保留期」是同一档敏感度，所以跟着写
    动作走、不单独降级成 read。

    `expected_revision` 与库内不一致 → 409 `setting.version_conflict`：预览算的是
    「基于当前配置改到新值」，前提是当前配置还没被别人改掉。缩短期不回 409、
    只把 `requires_confirm` 置 true，真正的拦阻发生在 `PUT /settings`
    （409 `setting.retention_shorten_confirm`）。
    """

    required_perms = {"POST": SETTING_WRITE}

    async def post(self) -> None:
        payload = self.body_json()
        data = await setting_service.retention_preview(
            self.db,
            user=self.current_user,
            values=payload,
        )
        self.write_json(data)


class SettingsCatalogHandler(ApiHandler):
    """`GET /settings/catalog`（契约 §9.16）：25 个在线键的只读目录。

    **权限 O**：与 `GET /settings` 同一个动作 `settings.read`，超管与审计能读、
    普通用户自动 403
    （`ApiHandler.prepare` 没有任何方法级豁免，缺声明一律拒绝）。目录只描述
    「可以怎么配」，不暴露当前值之外的东西，也没有写入口——`PUT /settings` 才是
    唯一的写入路径。

    **不做就绪推断**：目录回答的是「键长什么样」，与库里的保留期配置是否合规无关；
    配置坏了也不该让前端连字段说明都拿不到，所以服务层不走 `get_all(strict_retention=True)`。
    目录元数据（`updated_at`/`revision`/`etag`/`effective_at`）不是在线键。

    顶层 `keys` 与 `items` 是同一个数组：任务口径用 `keys`、契约 §9.16 用 `items`，
    两个都给，前端不必为了字段名做一次映射。每项同时给 `label`（中文名）与
    `name`、`options`（枚举可选值）与 `enum`。
    """

    required_perms = {"GET": SETTING_READ}

    async def get(self) -> None:
        # 带上当前账号：目录每项的 `permission` 由真实权限推导（SUPER 才看到写权限），
        # 前端据此决定表格是否可编辑，不再吃一个恒定的占位值。
        data = await setting_service.catalog(self.db, user=self.current_user)
        # 目录随配置修订变化（`effective_at`/`revision`），ETag 与 `GET /settings`
        # 同源（`"setting-<revision>"`），方便前端把两次读到的版本对齐。
        self.set_header("ETag", data["etag"])
        self.write_json(data)


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/settings", SettingsHandler),
    (r"/api/v1/settings/catalog", SettingsCatalogHandler),
    (r"/api/v1/settings/retention-preview", RetentionPreviewHandler),
]
