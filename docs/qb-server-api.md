# 青书 P1 / P2 服务端联调手册

本轮为 [v1 网关](gateway-api.md)新增 71 个登录态命令，扩展部分已有请求、时间线消息和通知。本文记录代码已实现的服务端行为。产品场景、候选方案和 85 条跨端验收见[设计入口](business-p1-p2.md)。自动化接口测试只覆盖其中的服务端行为。

## 按功能联调

| 编号 | 首个操作或入口 | 参数、权限与状态 | 网关回归 |
| --- | --- | --- | --- |
| QB04 | `CreateActivity` 指定容量和截止 | [候补及邀请](qb-calendar-api.md#qb04-名额与候补) | [日历](../tests/qb_calendar_test.go) |
| QB05 | `ListGroupActivities` 或 `ListManagedHistory` | [复制已结束活动](qb-calendar-api.md#qb05-群活动与复制) | [日历](../tests/qb_calendar_test.go) |
| QB06 | 建活动时开启 `enable_feedback` | [自愿签到、反馈及汇总](qb-calendar-api.md#qb06-自愿签到与反馈) | [日历](../tests/qb_calendar_test.go) |
| QB07 | `UploadChatImage` 预上传 | [发图和取图](qb-media-api.md#qb07-聊天图片) | [消息](../tests/qb_media_test.go) |
| QB08 | `SaveForLater` | [稍后处理](#qb08-稍后处理) | [个人协作](../tests/qb_personal_test.go) |
| QB09 | `ChangeMember` 发布需确认公告 | [确认与催办](qb-group-api.md#qb09-重要公告) | [群管理](../tests/qb_group_test.go) |
| QB10 | `CreateMeetup` | [双人约见](#qb10-双人约见) | [个人协作](../tests/qb_personal_test.go) |
| QB11 | `ManageContactGroup` 或 `SetContactLabel` | [私有备注和分组](#qb11-联系人备注与分组) | [个人协作](../tests/qb_personal_test.go) |
| QB12 | `SetAuthorFollow` | [关注作者](#qb12-关注作者与关注流) | [个人协作](../tests/qb_personal_test.go) |
| QB13 | `BeginChatFile` | [分片、检测、资料列表](qb-media-api.md#qb13-群聊-pdf) | [消息](../tests/qb_media_test.go) |
| QB14 | `SendMessage` 附讨论根和父消息 | [讨论和订阅](qb-media-api.md#qb14-群消息讨论串) | [消息](../tests/qb_media_test.go) |
| QB15 | `PublishActivityTasks` 手写或选用 `PreviewActivityTasks` | [筹备与认领](qb-calendar-api.md#qb15-活动筹备和可选-ai-草案) | [手动](../tests/qb_calendar_test.go) · [AI](../tests/qb_calendar_ai_test.go) |
| QB16 | `PrepareRecruitment` | [招募及申请](qb-group-api.md#qb16-公开招募) | [招募](../tests/qb_group_recruit_test.go) |
| QB17 | `AddAlbumPhoto` | [活动相册和导出](#qb17-活动相册和导出) | [相册与推荐](../tests/qb_album_ranking_test.go) |
| QB18 | `ListPosts(feed=recommended)` | [推荐偏好](#qb18-推荐偏好) | [相册与推荐](../tests/qb_album_ranking_test.go) |
| QB19 | `CreateJoinLink` | [受控链接](qb-group-api.md#qb19-入群链接) · [两种来源共用申请](qb-group-api.md#qb16-与-qb19-共用申请) | [群管理](../tests/qb_group_test.go) |
| QB20 | `PreviewWeeklySeries` | [每周安排及例外](qb-calendar-api.md#qb20-每周个人安排) | [日历](../tests/qb_calendar_test.go) |

## 接入、开关与重试

- 首次登录和切换环境后调用 `GetBusinessCapabilities({})`，`revision=1`，`supported` 为 `QB04` 到 `QB20` 的字符串列表，`paused` 表示暂停的分享写入。可用入口取两者差集。老网关不识别时只使用基础功能。能力查询不承诺外部扫描器或模型健康，也不授予用户业务权限。
- 网关或本地合并进程设置 `QS_PAUSE_SHARING=true` 后重启，所有实例保持一致。默认 `false`。开启后暂停 QB07、QB13、QB16、QB17、QB19 的新增分享，包括上传、提交媒体消息、相册加图与导出、招募草稿及发布、签发链接、来源申请及批准。HTTP 与 WebSocket 均返回 `FORBIDDEN`。状态查询、既有内容的授权读取、移除、关闭、撤销、撤回、拒绝与普通聊天保留。开关不能替代内容治理。见[网关实现](../internal/gateway/sharing.go)和[用例](../tests/qb_capabilities_test.go)。
- 各分册中的群身份均为目标 `conversation_id` 与自己的有效 `membership_epoch`。QB13 每步都要带，QB19 管理端的建链、列表、撤销同理。公开页只消费 `GetRecruitment` 或 `ResolveJoinLink` 的短期 `entry_ref, source_version`，交给 `ApplyFromEntry`，无需群号。
- 下文写操作带 `operation_id`，同一意图超时后原样重试。改动内容或刷新版本后重新提交用新编号。`VERSION_CONFLICT` 先重读，`IDEMPOTENCY_CONFLICT` 检查编号是否已用于不同内容。重放仍须通过当前授权，部分方法返回对象的最新版本。聊天发送沿用 `client_msg_id`，分片按上传协议重试。所有绝对时间为 Unix 毫秒，`int64` 响应为十进制字符串。
- 下列列表除特别说明外默认 50 条、最多 100 条。使用服务端 `next` 继续，空页也要判断 `next`。变更提示可合并、可丢失，重连后刷新当前视图。未读通知与已读回执独立。`ListNotifications` 出现 `unavailable=true` 时只显示占位并清掉旧引用。

## QB08 稍后处理

[Conversation 协议](../internal/services/conversation/proto/collaboration.proto) · [来源检查和定时器](../internal/services/conversation/later.go)

| 命令 | 传入字段 | 结果和限制 |
| --- | --- | --- |
| `SaveForLater` | 会话、`message_id, remind_at?` | 私聊不传代次，群聊带代次。接受已提交的 `text, emoji, image, pdf`。同账号、会话、代次和消息只有一项，重复保存不会修改提醒 |
| `SetLaterItem` | `item_id, expected_version, action, remind_at?` | `complete` 标为 `done`，`reopen` 回到 `pending`，二者清空提醒。`remind` 限待办，传未来时间或 0 清除。`remove` 产生删除标记。失效项只可移除 |
| `ListLaterItems` | `state?, cursor?, limit?` | 可选 `pending` 或 `done`，不传返回未移除项。已经触发站内提醒的优先，组内按保存时间及条目编号倒序。游标绑定本人及筛选 |
| `LocateLaterItem` | `item_id` | 可用时返回 `conversation_id, membership_epoch, message_id, seq`，据此回到时间线。清单与定位不报告已读 |

返回项含 `item_id, version, state, saved_at, remind_at`，不复制正文。按会话和身份批量复核原消息。原文撤回、本人删除、退群、解散等只返回失效项编号、状态及版本。退群事件按结束代次处理，重入后新保存的条目独立。读取元数据无需取冷归档正文，打开原文时遇到归档故障可重试。

Conversation 定时扫描，到期按版本、状态和时间条件更新并写站内通知，同一版本最多一条。`PullChanges` 收到 `later.changed` 刷新清单，`ListNotifications` 的 `later_reminder` 用 `later_item_id` 重新定位。完成、移除、改提醒或失权使旧通知失效。

## QB10 双人约见

[Calendar 协议](../internal/services/calendar/proto/meetup.proto) · [创建与保存](../internal/services/calendar/meetup.go)

1. 已获单聊发送权的一方调用 `CreateMeetup(conversation_id, title, slots, deadline)`。标题 1～120 字，2～5 个 `{start_time,end_time,time_zone}` 时段，起点不同，截止时间须在当前时间与最早起点之间。双方都不能通过 `SendMessage` 伪造 `meetup_id`。
2. 先落库 `publishing`，重试用固定卡片发送编号。发卡成功转 `open`，不可恢复的失败转 `failed`。用 `GetMeetup(meetup_id)` 获取 `slots, version, status, initiator_id, card_message_id, selected_slot, my_schedule_id`。收件人仅能读取已发出的卡片。
3. 仅接收方可 `ChooseMeetup(meetup_id, expected_version, slot_id)`。`slot_id` 为从 1 开始的时段位置。拒绝则传 `decline=true` 并省略时段。发起方可 `CancelMeetup(meetup_id, expected_version)`。只有开放状态能选择、拒绝或取消，分别进入 `selected, declined, cancelled`。超出选择截止或所选开始时间后展示 `expired`。`meetup.changed` 提醒双方刷新。
4. 选中后双方各自调用 `SaveMeetup(meetup_id, slot_id, expected_version, preferences?, allow_conflicts?)`。冲突预览 `needs_confirmation=true` 不占回执，用户确认后再放行。每人最多一份个人安排，删除后重放返回 `status=deleted`。另一人看不到个人冲突、偏好、是否保存或后续修改。
5. 读取及写入均核对私聊授权代次和消息可见性。关闭后再开不恢复旧卡，撤回或本人隐藏后不能从该卡新建日程。已保存副本继续按个人日程管理。

## QB11 联系人备注与分组

[Friend 协议](../internal/services/friend/proto/collaboration.proto) · [私有标签](../internal/services/friend/labels.go)

| 命令 | 传入字段 | 行为 |
| --- | --- | --- |
| `ManageContactGroup` | `action=create, name` | 名称去首尾空白，1～32 字，按小写检查本人范围内重名。返回 `group_id, name, version` |
| 同上 | `action=rename/delete, group_id, expected_version` | 改名带 `name`，删除不传。删除仅解除归类，联系人和备注仍在。不会改变私聊或好友关系版本 |
| `SetContactLabel` | `peer_id, alias, group_ids[], label_version, relation_version` | 先用 `GetContact` 获取关系版本。本人标签首次版本为 0，后续传最新值。全量替换，空串清除备注，空列表移出分组。备注最多 64 字，最多 32 个不重复的本人分组 |
| `ListContactLabels` | `group_id?, cursor?, limit?` | 每页返回本人 `groups` 和匹配的 `labels`，按联系人编号续页。标签含 `peer_id, alias, group_ids, version` |

限当前可发起私聊的关系。待处理招呼不满足条件。最后一个发送授权结束时清除双方对应数据。`contact_label.changed` 仅通知操作账号，关系变化另按联系人变更刷新。备注搜索在客户端本机完成，不写入共享资料、提及和转发。

## QB12 关注作者与关注流

[Space 协议](../internal/services/space/proto/collaboration.proto) · [关系和列表](../internal/services/space/follow.go)

- `GetAuthorFollow(user_id)` 读取本人对该作者的 `state, version`。`SetAuthorFollow(author_id, enabled, expected_version)` 创建或取消，初始版本 0。不可关注自己，最多 1000 条处于关注状态的记录。关注不附带好友、私聊和好友内容权限。
- `ListFollows(direction, cursor?, limit?)` 支持 `following`（默认）、`followers` 和 `removed`，按对方账号续页。作者用 `ManageFollower(follower_id, action, expected_version)` 移除（`remove`）或解除限制（`allow`）。移除后作者侧为 `removed`，读者侧为 `unavailable`。解除限制后是 `unfollowed`，需读者主动关注。
- `ListPosts(feed=following, cursor?, limit?)` 不传 `author_id`，只列当前可见的公开原创，按发布时间与帖子编号倒序。换账号、关注集合变化或拉黑导致原集合失效，旧游标可能返回 `INVALID_ARGUMENT`，刷新首屏。解除拉黑不恢复旧关系。`follow.changed` 提示双方刷新，屏蔽变化另按联系人事件刷新。

## QB17 活动相册和导出

[Calendar 协议](../internal/services/calendar/proto/meetup.proto) · [群内读写](../internal/services/calendar/album.go) · [空间副本](../internal/services/space/album.go)

1. 群内以下四个命令都传群身份和 `activity_id`。活动须已发布且仍为 `active`，正常结束后可回看，取消后停止访问。当前可发言成员调用 `AddAlbumPhoto(message_id)`，限本人已发到同群且当前可见的图片。返回 `photo_id, message_id, author_id, added_at, version`，同一活动与来源消息去重。客户端加图前应提示本群后加入成员亦可查看。
2. `ListAlbumPhotos(cursor?, limit?)` 按添加时间和照片编号倒序。`GetAlbumImage(photo_id, variant)` 支持 `thumb`、`full`，返回处理后的 JPEG。列表批量检查来源是否可见，取图前后复核授权。本人删除聊天消息只影响本人，相册中仍可凭不可用占位移除自己的照片。贡献者退群再加入不恢复旧贡献。
3. 原贡献者或仍在任的活动组织者可 `RemoveAlbumPhoto(photo_id, expected_version)`。移除不撤回聊天消息，本版本同一活动内不能再次添加该条来源。`album.changed` 提示群内刷新。
4. 原发送者另行确认发布权，调用 `PrepareAlbumPost(conversation_id, membership_epoch, activity_id, photo_id, rights_confirmed=true)`。返回 `draft_id, version, expires_at`，15 分钟内有效。此时只存本人引用，无空间帖子。
5. `PublishAlbumPost(draft_id, expected_version, visibility, text?)` 必须显式指定 `private, friends, public` 之一。校验来源、代次及作者后写入独立空间图片引用和帖子。每个草稿最多一帖。原文撤回后未发布草稿失效，已发布副本沿用空间权限。对外帖子不含群号、成员、活动和来源消息编号。

相册与空间之间保留内部来源关联。聊天治理、关联违规副本联动下架、未引用对象的统一回收仍待补齐。相同内容可能共用存储键，发布失败时不可直接删除该键。

## QB18 推荐偏好

[设置](../internal/services/space/preferences.go) · [推荐快照](../internal/services/recommendation/candidates.go) · [互动投影](../internal/services/space/projection.go)

| 命令 | 字段和结果 |
| --- | --- |
| `ListPosts(feed=recommended)` | 顶层 `policy_version`，每帖 `reason_code` 可为 `recent`、`popular`、`author_interaction`、`explore`。降级单页返回 `mode=latest` 和 `reason_code=latest`。空原因显示通用说明 |
| `ListRecommendationPreferences` | 传 `cursor?, limit?`，返回 `version, reduced_authors[], next`，只读本人的降频列表 |
| `SetAuthorReduction` | `author_id, enabled, expected_version`，首次版本 0。最多 1000 名。取消不影响原有关注和单帖反馈 |
| `ResetRankingPreferences` | 仅传 `expected_version` 和写入编号。清空作者降频，切换个人排序信号代次，返回新设置。保留真实点赞、收藏、关注、屏蔽和单帖不感兴趣 |

每个降频作者只保留一条候选并移到后部，推荐快照和降级页均适用。设置变动触发本人 `ranking.policy_changed`，旧快照拒绝续页。客户端丢弃在途的旧设置版本响应。作者页、关注流及搜索保持原规则。

`RecordRecommendationFeedback` 仍可上报曝光、打开、单帖不感兴趣和撤销。正向行为使用首次受理时的代次，延迟事件、同编号重试及重建不把旧信号写入当前代次。重置改变取数范围，不物理删除历史记录，也不保证重置后没有重复内容。

## 部署与核验

1. 先备份，按[现有数据库迁移流程](operations.md)升级 Friend、Group、MessageStore 全部分片、Conversation、Space、Calendar 等所属库，保留旧字段。更新[网格方法权限](../deploy/chart/values.yaml)，确认所有副本使用匹配的协议。先部署存储、读取端、投影与后台任务，再部署入口。旧客户端须能忽略新增响应字段并安全显示未知消息类型。
2. Conversation 运行本人到期提醒与讨论通知，Calendar 恢复发卡，Reminder Worker 回收过期候补邀请，MessageStore 清理过期上传。跨服务部署须运行相应 outbox、投影和站内通知链路。站内提醒不承诺系统推送。
3. 启用 PDF 前给每个 MessageStore 挂载受限的 clamd Unix 套接字并配置 `QS_CLAMD_SOCKET`。本地合并进程配置同一变量。缺少干净判定时不能发送。模型可选，关闭模型不影响手动筹备。
4. 先在受控环境验证多设备、真实扫描器、生产等价的并发与回放。面向公众开放前还需 QB22 举报、复核与申诉等配套能力。暂停分享时保留新版读取与撤销路径，避免带新数据直接回退不认识新字段的写入程序。跨服务授权复核和本地事务之间仍存在并发窗口，已发到外部的副本无法收回。

在仓库根目录可运行以下检查。Helm 在 PATH 中时才执行渲染相关用例。外部依赖测试的启用方式见仓库运维说明。

```sh
make proto-check
go vet -tags='drill load observe' ./...
go test -count=1 ./tests -run '^TestQB|^TestCalendarAcceptance|^TestChart'
go test -race ./...
```

### 2026-12-20 本地验收

见[验收报告与复验命令](qb-local-acceptance.md)和[可筛选结果表](qb-local-acceptance.xlsx)。85 条场景中 63 条通过，22 条部分验证。公告投递问题已修复。下方开发自测时缺少的三个环境已在本地补验，真实 Ingress 与独立网关进程仍需联调。

### 2026-12-20 开发自测记录（验收前）

| 范围 | 当时结果 |
| --- | --- |
| 公开接口 | 从服务描述核对 189 个公开命令。新增 71 个均为登录态，网关访问表、网格路径和助手权限测试通过 |
| 本地全量 | 常规与竞态检测各通过 327 个顶层测试，各跳过 10 个环境相关测试。包含 36 个按 QB 编号组织的用例和 1 个分享开关用例 |
| 隔离存储 | 临时测试配置仅替换数据库连接，每个用例独立建库。MySQL 8.0.44 上 37 个新增用例，以及批量摘要、并发初次写入和四分片迁移均通过 |
| 外部依赖 | 单独启动隔离环境后，NATS 重连和 3 个 Elasticsearch 用例通过。含上述 3 个 MySQL 用例，共补测 7 个跳过项 |
| 当时待补测 | 主从复制监控、双网关异步写入、TLS 入口 3 项当时未执行。PDF 检测协议和 AI 草稿使用本地模拟服务。生产扫描、真实模型、客户端交互及公开运营治理另行验收 |
