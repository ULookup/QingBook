# QB09、QB16、QB19 服务端接口

本文记录当前工作区实现，供客户端联调与验收。产品场景见 [P1](business-p1.md#qb09) 和 [P2](business-p2.md#qb16)。字段定义见 [Group 公告与入口](../internal/services/group/proto/community.proto)、[成员变更](../internal/services/group/proto/group.proto) 和 [Space 招募](../internal/services/space/proto/recruit.proto)。

## 调用约定

- 均走已登录的网关命令。本文用「群身份」表示同时传入目标 `conversation_id` 及本人当前 `membership_epoch`。退出再加入必须重新读取，使用旧代次会收到 `EPOCH_STALE`。所有时间为 Unix 毫秒，达到截止时间即失效。
- 写操作另传 `operation_id`。网络重试原样重发，成功过的请求不会重复创建或计数。同一账号、同一命令复用操作编号但改变内容会收到 `IDEMPOTENCY_CONFLICT`。回读按当前权限返回最新状态。
- `ChangeMember` 还需传最新 `expected_version`，来自 `GetGroup.member_version` 或管理页 `ListEntryRequests.member_version`。群内管理变化、建撤链接、收撤申请、实际发起催办均可能推进此版本。`VERSION_CONFLICT` 时刷新再决策。
- 列表可传 `cursor, limit`，默认 50 条，最多 100 条。下一页原样带回 `next`，为空才结束。游标绑定账号、查询类型及适用的群身份。因失效过滤，空页也可能有续页。
- `GetRecruitmentAuthority`、`PreviewRecruitment`、`CheckRecruitment`、`CheckAnnouncementNotices`、`FilterAnnouncementNudges` 仅供内部服务调用。

## QB09 重要公告

| 命令 | 传参 | 响应与约束 |
| --- | --- | --- |
| `ChangeMember` | 群身份、`action=announce`、`announcement`、`require_ack=true`、未来的 `ack_deadline` | 群主或管理员发布，正文 1 至 2000 字。改回普通版或清空须显式传 `replace_ack=true`，同时取消确认要求并清除截止时间 |
| `GetAnnouncementAck` | 群身份 | 返回 `announcement, version, deadline, status, my_state`。`status` 为 `none / open / closed`，本人状态为 `not_required / pending / acknowledged / expired` |
| `AcknowledgeAnnouncement` | 群身份、公告 `version` | 仅当前轮目标本人可确认，禁言不影响。双端确认只计一次，通知标已读不计确认 |
| `NudgeAnnouncement` | 群身份、公告 `version` | 仅当前管理者可催。每版全群最多两次，间隔至少 24 小时。空集合不扣额度，超额返回 `RATE_LIMITED` |

重要公告的 `version` 取发布时群版本，之后独立于群变更。管理者可见 `progress` 下的 `target_count, acknowledged_count, pending_count, nudge_count, next_nudge_at`，没有可催时间时为零。不返回名单。每次新发布替换上一轮，只有发布时在群且不含发布者的身份计入。截止前离群同步扣除目标和回执，截止后冻结统计，重入无旧任务。仅保留当前轮统计，无历次统计报表。

发布和催办通过事务发出 `notification.requested`，通知类型为 `announcement_ack`。新催办事件另带 `change=announcement_nudge`。Space 投影在收件箱事务前用 `Group.FilterAnnouncementNudges(conversation_id, version, user_ids)` 批量复核本批目标，仅投递给当前轮未截止、群仍有效、入群代次一致且尚未确认的对象。校验失败时不落库，交由消费者重试。内部请求不带公告正文，重复投递按事件与收件人去重。

首次发布通知及上线前没有催办标记的旧事件沿用原投递流程。投递校验与落库之间仍可能发生确认，因此 Space 查询通知时也会复核身份、版本、截止和回执。失效的旧通知保留收件箱记录并返回 `unavailable=true`，客户端应隐藏操作并重新查询公告。通知不承担确认状态同步。

## QB19 入群链接

| 命令 | 传参 | 响应与约束 |
| --- | --- | --- |
| `CreateJoinLink` | 群身份、`public_intro, expires_at, acknowledge_history=true` | 群主或管理员填写 1 至 160 字公开简介，不能包含本群编号，有效期最长 7 天。返回 `link_id, version, secret, expires_at` 等。每群最多 20 条有效链接，每人每小时最多签发 30 次 |
| `ListJoinLinks` | 群身份、分页参数 | 群主或管理员可见状态 `active / expired / revoked / disabled`、创建者、简介、截止及累计新申请数，不回传密值 |
| `RevokeJoinLink` | 群身份、`link_id, version` | 群主或管理员可撤销本群有效链接，关联未决申请同时失效，已入群者保留 |
| `ResolveJoinLink` | `secret` | 仅登录后调用。可用时返回 `allowed_intro, expires_at, my_state, history_notice`，符合申请资格时另给短期引用。密值错误、过期、撤销及联系限制统一按 `NOT_FOUND` 处理 |

签发使用 32 字节随机密值，数据库只存摘要。首次成功回包才提供原件，丢包后重试取管理编号，先撤销再重发。二维码和应用链接由客户端使用同一密值生成，建议放在应用链接片段中。登录后仅通过命令体提交，不把密值写进日志、跳转参数、统计及来源头。管理员降级、离群或群主转让会停用该签发人的旧链接，恢复原角色也不会恢复链接。群解散后所有入口不可用。

## QB16 公开招募

| 命令 | 传参 | 响应与约束 |
| --- | --- | --- |
| `PrepareRecruitment` | 群身份、`activity_id, public_fields, deadline` | 仅群主。活动须有效且未开始，截止时间不得晚于开始或报名截止。每人每分钟最多准备 20 次。返回草稿编号、版本、公开文案及历史提示 |
| `PublishRecruitment` | 群身份、`draft_id, version, acknowledge_history=true` | 仅群主。复核活动轮次，在同一事务创建公开原创帖、关联和投影事件，返回 `post_id, recruitment_id, version`，共用发帖频控 |
| `GetRecruitment` | `post_id` | 读者从带 `Post.recruitment=true` 的帖子进入，服务端重新验证。有效时返回 `public_fields, deadline, my_state, history_notice`，符合资格才附短期引用。结束返回 `closed`，原帖不可见则不可读取 |
| `CloseRecruitment` | 群身份、`recruitment_id, version` | 仅群主。关闭申请入口，保留原帖。管理状态为 `draft / open / closed / expired` |

公开字段由群主独立选择，不从群或活动复制内容。帖子仍按普通公开帖显示作者。人数是招募意向，不占用名额。

| `public_fields` 字段 | 可选值 |
| --- | --- |
| `topic` | `sport, reading, study, volunteer, hiking, music, other` |
| `area` | `north, south, east, west, center, online, city` |
| `time_period` | `morning, afternoon, evening, weekend, weekday` |
| `openings` | 1 至 2000 的整数 |

公开响应不携带群号、群身份、活动编号、精准地点和名单。`Post.recruitment` 只用于识别招募帖，实际可申请性由 `GetRecruitment` 决定。原帖编辑或改变公开性、撤帖、转让群主、活动取消或开始、活动改期或改地点导致轮次变化，原入口无法继续使用。单改活动描述不影响入口。

## QB16 与 QB19 共用申请

1. 登录后调用 `GetRecruitment` 或 `ResolveJoinLink`。本人状态 `eligible` 才会同时收到 `entry_ref, source_version, ref_expires_at`。引用绑定账号和来源，最多有效 10 分钟且不超过来源期限。`invited / pending / member / full` 分别提示处理邀请、查看申请、查看已有群或群已满。预览不返回群号。
2. 展示需审批、入群后可查看保留的全部群历史、参加活动须自行报名。用户主动同意后调用 `ApplyFromEntry(entry_ref, source_version, acknowledge_history=true, operation_id)`。不得拼接群号、替换来源版本。提交返回 `join_request_id, my_state, source_type, created_at, expires_at`。同群同人在链接、二维码及招募帖间最多一份未决申请，最先成功的来源决定期限。再次使用同一已消费引用不会恢复已撤回申请。
3. 本人用 `GetEntryRequest(join_request_id)` 查询、`ListMyEntryRequests(cursor, limit)` 跨端恢复、`WithdrawEntryRequest(join_request_id, operation_id)` 撤回。状态有 `pending / approved / rejected / withdrawn / invalid / expired`。审批前不会通过 `ListGroups` 暴露来源群，`entry.changed` 不携带群号。
4. 群主或管理员调用 `ListEntryRequests`，带群身份和分页参数，获取未决申请、`applicant_id, source_id, join_request_id, expires_at` 和群版本。调用 `ChangeMember` 时附群身份、`action=approve` 或 `reject`、`user_id=applicant_id`、`join_request_id`、`expected_version`、`operation_id`。缺少申请编号的旧审批不能处理来源申请。审批与撤回竞争只能成功一方。群满返回 `GROUP_FULL`。
5. 只有获批且批准生成的入群身份仍有效，本人查询才得到 `conversation_id` 和适用的 `activity_id`。旧史可查，历史消息不自动计未读。活动须按最新群身份和活动版本主动报名，满员遵循 QB04 候补，不自动报名或建立私聊。

### 权限、频控与上线边界

- 网关配置 `QS_PAUSE_SHARING=true` 时，`GetBusinessCapabilities.paused` 含 QB16 和 QB19。创建招募草稿、发布招募、签发链接、提交来源申请及批准来源申请均返回 `FORBIDDEN`。查询、撤回、拒绝、撤销链接及关闭招募仍可用。
- **仅来源申请由群主启用。** 新建群传 `CreateGroup(entry_only=true)`，已有群由群主用 `ChangeMember(action=entry_only, entry_only=true)` 开启。开启后拒绝普通 `apply` 及旧普通申请的批准，保留定向邀请。默认关闭以兼容已有群。开启前已有的普通申请仍需拒绝或撤回，避免阻挡同账号的新申请。已知群号时 `GetGroup` 仍按原规则提供非成员基础信息。
- 预览、提交和批准分别核验账号有效性及申请人与群主、入口发布者的双向联系限制，批准时另核审批人。预览每分钟每人最多 60 次，有来源地址时每来源地址最多 600 次，单入口每分钟最多签发 600 个引用。新申请每分钟限每人 15 次、每群 300 次、每入口 180 次。
- Group 本地变更按群加锁。跨服务校验在写事务前执行，依赖不可用时不批准。远端变更与本地提交之间仍有并发窗口，无法提供跨库原子撤销。招募关闭后先拒绝新申请与批准，在查询及重新申请时校正旧申请，无后台逐条清理或即时失效推送。已经批准入群的争议按群审计处理。
- 当前没有二维码图片服务、招募人工审核队列、私域入口的独立举报处置流程或转化率报表。招募仅支持选项，链接简介仍由管理员手填。正式推广前应确定 QB22 治理配套、敏感群历史披露及风控阈值。

## 验证

网关联调用例见 [公告及链接](../tests/qb_group_test.go)、[招募](../tests/qb_group_recruit_test.go) 和 [投影延迟及跨端验收](../tests/qb_group_acceptance_test.go)。运行以下命令验证协议和主流程。

```sh
SERVICE=group make proto-check
SERVICE=space make proto-check
go test -p 2 -count=1 ./internal/services/group ./tests -run '^Test(QB09|QB16|QB19|Group)'
```
