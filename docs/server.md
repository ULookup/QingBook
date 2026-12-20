# 青书服务端接口

[客户端网关接口参考](gateway-api.md) · [按服务查看 Protobuf](protobuf.md) · [空间、日程与 AI](modules.md) · [部署](operations.md)

## 连接与命令

业务入口为 `POST /api/command` 和 `GET /ws`。公网使用 HTTPS 和 WSS。HTTP 请求用 `Content-Type: application/json`，登录后携带 `Authorization: Bearer <access_token>`。注册、登录和刷新会话通过 HTTP 调用。

```json
{
  "protocol_version": 1,
  "request_id": "r-12",
  "operation": "SendMessage",
  "payload": {
    "conversation_id": "g-123",
    "membership_epoch": "4",
    "client_msg_id": "phone-a-92",
    "type": "text",
    "text": "小周，周六见 👋",
    "reply_to": "m-83",
    "mention_ids": ["u-21"]
  }
}
```

```json
{
  "protocol_version": 1,
  "request_id": "r-12",
  "trace_id": "a66c6397fa2a31c9397d48fa32039b50",
  "operation": "SendMessage",
  "code": "OK",
  "payload": {
    "status": "COMMITTED",
    "message_id": "m-84",
    "seq": "572",
    "server_time": "1797659400000",
    "client_msg_id": "phone-a-92",
    "receipt_token": "",
    "failure_code": "",
    "accepted_at": "0"
  }
}
```

以上 ID 为示例，实际值取自注册、查群、入群和消息返回值。完整请求示例见[发送第一条消息](../README.md#发送第一条消息)。只允许调用协议中标有 `ANONYMOUS` 或 `SESSION` 的公开方法。内部服务地址和用户身份由网关确定。

- 每次调用使用新的 `request_id`，服务端产生 `trace_id`。客户端提供的编号由 1～80 个 ASCII 字母、数字或 `_.:-` 组成。发送去重使用 `client_msg_id`，其他带 `operation_id` 的写操作建议使用账号内唯一的编号。撤回和表情回应共享去重范围。重试时保留完整业务参数，同一编号改内容会冲突。
- `payload` 使用 Protobuf JSON。以下表格以 `snake_case` 列字段。64 位数的响应为十进制字符串，时间为 Unix 毫秒。省略空请求的 `payload` 等同于 `{}`。请求中未知的方法、字段或不支持的协议版本会被拒绝。
- HTTP 请求体最多 1536 KiB。WebSocket 升级时可带同一授权头，否则在 5 秒内以首条文本消息发送 `{"access_token":"…"}`。不要在 URL 放令牌。后续每条文本消息承载一个需登录的命令，单条上行消息最多 64 KiB。上传头像和带图帖子请走 HTTP。
- WebSocket 建立后先收到 `{"kind":"sync.required"}`。响应按 `request_id` 关联，通知用 `kind` 区分。连接每 25 秒接收 Ping，需响应 Pong。刷新令牌后用新令牌重连。服务排空会先发 `{"kind":"reconnect"}` 再以 1012 关闭，客户端应分散重连并补拉。
- 访问令牌和刷新令牌是服务端生成的不透明字符串，客户端应完整保存，禁止解析或记录到日志。认证 Redis 暂时不可用时返回 `UNAVAILABLE`，客户端退避重试并保留当前凭据。刷新请求超时后可能已经完成轮换，原刷新令牌无法再次使用时需重新登录。
- `conversation.changed` 含 `conversation_id` 和最新 `seq`。`user.changed` 含个人 `revision`。`member.changed`、`contact.changed`、`receipt.changed`、`profile.changed` 提醒刷新相应视图。提示可能重复、合并、延迟或丢失，只应作为重新查询的信号。收到提示不代表已下载或已读。对同一会话最多保持一个在途补拉，记录最大的目标序号，直到扫描至该序号。多条实际看过的消息可在一次 `ReportViewed` 中上报，最多 100 条，保留中间未读的空隙。

普通命令默认超时 5 秒。`CompleteGroup` 的网关预算至少 12 秒，其他[推理命令](gateway-api.md#群聊分析与历史)至少 45 秒，模型自身的超时更短。WebSocket 允许同一连接的推理和普通消息并行，每条连接最多 3 个并发推理请求，响应可能乱序。`space.changed`、`notification.changed`、`activity.changed`、`calendar.changed`、`group_ai.changed`、`assistant.authorization` 和 `assistant.changed` 也只表示需要刷新。

[空间、日程与助手接口](modules.md)列出空间、通知、举报处理、个人日程、群活动、群 AI授权、助手会话、工具确认和个人 AI 授权。

[流式问答与停止](gateway-api.md#流式问答与停止)使用已登录的 WebSocket。`AskAssistantStream` 按 `request_id` 和 `seq` 追加正文，`AskGroupStream` 只提前发送查证进度。中间事件有 `event` 字段。收到 `code=OK` 后用完整结果替换预览，失败时清空预览。`CancelAIStream` 仅停止本连接的目标请求。重连后可凭原 `operation_id` 在对应历史中查找已完成结果。

## 账号、设备与资料

| operation | payload 与返回约定 |
| --- | --- |
| `Register`、`Login` | `account, password, device_id, device_name`。账号去首尾空白、转小写，匹配 `^[a-z0-9_][a-z0-9_.-]{2,63}$`，密码 8～72 字节。设备名可省略。返回 `user_id, session_id, access_token, refresh_token, expires_at, refresh_until`。同设备再次登录替换旧会话。 |
| `RefreshSession` | `refresh_token`。轮换两种令牌，原会话最终过期时间不延长。并发刷新仅一份成功，应串行调用。 |
| `ListSessions`、`Logout` | 空请求。列出可续期设备及 `current` 标记，或注销当前会话。 |
| `RevokeSession` | `session_id`。撤销自己的指定会话。网关在命令、WebSocket 成功响应出队、发送提示和心跳时重新校验。通过 WebSocket 注销或撤销本连接时，先返回空成功应答再以 1000 正常关链。另一设备撤销本连接时以 1008 关链。 |
| `GetProfile` | 按 `user_id` 精确查青书号，省略时查自己。本人可加 `preview_as`，取 `public` 或 `friends`。 |
| `BatchProfiles` | `user_ids` 最多 200 个，结果按请求顺序去重，跳过不存在或不可用账号。访问者只能取得允许查看的字段。 |
| `UpdateProfile` | `nickname, avatar_id, fields, visibility, version`。完整替换本人资料，首次 `version="0"`。昵称 1～40 个字符。缺省可见范围为私密。 |
| `UploadAvatar` | `data` 为 Base64，`content_type` 取 `image/jpeg` 或 `image/png`。原图及重编码结果均不超过 1 MiB，宽高各不超过 2048。获得 `avatar_id` 后通过 `UpdateProfile` 采用。 |
| `GetAvatar` | `user_id`。读取该账号当前选用的 JPEG，返回 `content_type, data`，对象地址不外发。 |

资料可选字段为 `gender`、`birthday`、`zodiac`、`location`、`school`、`company`。生日格式 `YYYY-MM-DD`，星座单独填写。`visibility` 按相同键设为 `public`、`friends` 或 `private`。访客视图不会返回隐私设置本身。

```json
{
  "nickname": "小叶",
  "fields": {"school": "青书学校", "zodiac": "天秤座", "birthday": "2000-09-27"},
  "visibility": {"school": "friends", "zodiac": "public"},
  "version": "0"
}
```

## 从陌生人到单聊

| operation | payload 与返回约定 |
| --- | --- |
| `GetContact`、`ListContacts` | 前者传对方 `user_id`，后者传空请求。返回关系版本、`friends`、`direct_allowed`、本人黑名单状态、招呼及申请信息。成功保存招呼或成为好友后会取得同一个双人 `conversation_id`。 |
| `SendGreeting`、`ApplyFriend` | `user_id, operation_id, text, source`。招呼必须有文字，好友验证文字可省略，最多 300 个字符。招呼来源可填 `profile`、`group` 或 `space`，仅用于展示。 |
| `DecideGreeting`、`DecideFriend` | `user_id, id, decision, operation_id`。`id` 分别取 `greeting_id` 和 `application_id`。接收方可 `accept` 或 `reject`，招呼被拒后接收方可 `restore`，申请发起方可 `cancel` 待处理好友申请。 |
| `ChangeContact` | `user_id, expected_version, operation_id, action`。操作为 `block`、`unblock`、`delete_friend` 或 `close`。以最近一次关系 `version` 为准。 |
| `GetGreetingPolicy`、`SetGreetingPolicy` | 空请求查询，传 `enabled` 修改本人是否接收招呼。 |
| `ReportGreeting` | `user_id, greeting_id, reason`。接收方提交，理由最多 500 个字符，每条招呼保留一份举报。异步进入审核队列，通过 `ListMyReports` 查看处理状态。 |

1. 甲在手机和电脑同时向乙打招呼。服务端按同一对用户串行处理，重复操作返回已有请求。若 `greeting_status=saving`，后台会用同一个招呼编号重试存储，暂时不能处理。
2. 乙通过 `ListContacts` 取得 `pending` 招呼，按对方青书号调用 `GetProfile`。用 `GetHistory` 读取 `greeting_message_id` 所指正文，遵守当前可见性。
3. 乙接受招呼，双方可以 `SendMessage`，`friends` 仍为 `false`。另行申请成为好友，拒绝好友申请不会关闭已获准的私聊。
4. 陌生人申请与招呼共用首段验证文字。不能用撤销重建、切换设备、反向招呼、贴表情等手段追加内容。双方同时申请需要一方明确同意。
5. 删除好友或关闭陌生人私聊会收回发送权限，既有记录可查。拉黑使待处理请求失效，也限制定向群邀请。解除拉黑不自动恢复授权。共同群保留普通发言，受限方发来的 @ 不产生 `mentioned_me`。
6. 对方账号停用后，已有联系人和会话仍可查，`direct_allowed` 与单聊 `can_send` 均为假。可以解除已有关系。新的招呼、申请、单聊发送、单聊表情回应和定向邀请统一返回 `CONTACT_RESTRICTED`。原发送编号仍可核对提交结果。

## 群组

| operation | payload 与返回约定 |
| --- | --- |
| `CreateGroup` | `name, operation_id`，群名 1～60 个字符。群与会话使用同一 `conversation_id`。创建人角色为 `owner`。 |
| `ListGroups` | 空请求，返回本人已加入、申请中或收到邀请的群。已入群条目只附本人身份。 |
| `GetGroup` | `conversation_id`。成员取得名单和公告，管理员与群主另获申请人和受邀人。非成员只取得基础群信息和本人申请、受邀状态。 |
| `ChangeMember` | `conversation_id, expected_version, membership_epoch, action, operation_id`，按动作附加 `user_id` 或 `announcement`。`expected_version` 使用群的 `member_version`。 |
| `GroupAudit` | `conversation_id, membership_epoch`。管理员或群主查询最近 100 条操作记录，含操作者、目标、动作、时间、版本与 `result`。成功为 `OK`，当前成员的管理操作被明确拒绝时记录业务码。拒绝不推进版本，同一操作者在同一群重试相同操作编号只记录一次拒绝。 |

**身份与版本分别传递。** `membership_epoch` 从本人这次入群的 `Member` 或会话 `grant` 中取得，同一次入群内保持不变。`member_version` 随群操作递增。离群后即使持有旧请求也无法重新查历史。重入获得新身份，保留个人删除，阅读记录从新身份开始计算。

| 操作者 | action | 附加字段 |
| --- | --- | --- |
| 未入群用户 | `apply`、`withdraw`、`accept`、`decline` | 申请、撤销申请、接受或拒绝邀请，身份为 `"0"` |
| 非群主成员 | `leave` | 群主须先转让或解散 |
| 管理员、群主 | `invite`、`cancel_invite`、`approve`、`reject` | 目标 `user_id`，分别对应邀请、取消邀请、批准和拒绝申请 |
| 管理员、群主 | `mute`、`unmute`、`remove` | 目标 `user_id`。管理员只管理普通成员，群主可移除管理员 |
| 管理员、群主 | `announce` | `announcement` 最多 2000 个字符，空字符串清除 |
| 群主 | `promote`、`demote`、`transfer`、`dissolve` | 前三种附目标 `user_id`。解散使所有成员失去访问权 |

例如乙在 `GetGroup` 获得 `member_version="1"` 后，携带 `expected_version="1", action="apply"` 申请入群。甲重新查群，携带最新 `expected_version`、自己的 `membership_epoch`、乙的 `user_id` 和 `action="approve"` 审批。发生 `VERSION_CONFLICT` 时重新查看状态并确认操作仍然有效。动作均需单独的 `operation_id`。

## 消息、个人设置与回执

下表中的「会话」表示 `conversation_id` 和调用者的 `membership_epoch`。单聊身份为 `"0"`，可以省略。除了 `GetSendResult` 只按本人原发送编号核对提交结果，群消息相关请求都使用本次入群的身份。

| operation | payload 与返回约定 |
| --- | --- |
| `SendMessage` | 会话、`client_msg_id, type, text`，可选 `reply_to, mention_ids`。`text` 类型支持混排，最多 4096 个字符。`emoji` 类型接收单个表情。`hello-`、`card-` 前缀分别保留给招呼、群活动卡。活动卡由 `CreateActivity` 发布。引用必须在同一会话且对本人可见。群内最多提及 100 个不同的当前成员。 |
| `EnqueueMessage` | 与 `SendMessage` 相同的输入。启用异步写入时，Kafka 确认后返回 `ACCEPTED`、`receipt_token`、`accepted_at` 和原编号。默认关闭。 |
| `GetSendResult` | `conversation_id, client_msg_id` 和可选 `receipt_token`。按登录账号查本人发送结果，返回 `COMMITTED`、`FAILED` 或带有效凭证的 `ACCEPTED`。不返回正文。 |
| `PullTimeline` | 会话、`after_seq, through_seq, limit`。按会话事件序号向前追赶，区间为 `(after_seq, through_seq]`。见下文。 |
| `GetHistory`、`SearchHistory` | 会话、`before_seq, through_seq, limit`，可选 `from_time, to_time`，两端均包含。搜索另传 `query`，最多 128 个字符，按正文区分大小写进行子串匹配。[索引检索与故障回退](operations.md#推荐与搜索)共用续页字段。 |
| `Recall` | 会话、`message_id, operation_id`。默认仅发送者可在 2 分钟内撤回，原位置保留占位，同时移除正文预览和回应。 |
| `SetReaction` | 会话、`message_id, emoji, expected_version, operation_id`。`expected_version` 取该消息的 `reaction_version`，初次为 `"0"`。新值替换旧值，显式传 `""` 取消。返回本次操作的 `version`、`seq` 和汇总，迟到的重试回执不能覆盖新状态。 |
| `DeleteForMe` | 会话、`message_id, operation_id`。本人全设备隐藏，跨退群重入继续生效。其他用户的记录和已有阅读事实不变。 |
| `SetConversation` | 会话、`operation_id, pinned, muted, hidden`。三项设置一起写入，省略的布尔值为假。隐藏会话保留历史。免打扰保留同步提示和未读计数。 |
| `ClearBadge` | 会话、`operation_id, through_seq`。清角标截止位置单调递增，不能超过已提交会话头。不会产生阅读事实。 |
| `SyncOverview` | `cursor, limit`。取得个人 `revision` 和会话页，含 `grant, head, unread, last` 及设置。用返回的 `next` 继续遍历。 |
| `PullChanges` | `after_revision, limit`。按序读取本人删除、设置、角标、阅读及关系、成员、资料变化。`revision` 是服务端上界。持久化本页后，使用最后一条 `changes[].revision` 继续。 |
| `ReportViewed` | 会话、`message_ids`，一次 1～100 个实际展示的可见消息 ID。去重并合并相邻区间，返回本次上报区间和阅读版本。 |
| `GetReadState` | 会话。按起始序号递增返回本人当前成员代次的实际已读区间，每页最多 32,768 段。`next_start_seq` 为 0 表示结束。续页带上上页的 `version`，并将 `next_start_seq` 作为 `after_start_seq`，遇到 `VERSION_CONFLICT` 从第一页重读。 |
| `GetReaders` | 会话、`message_id, cursor, limit`，可选 `include_profiles`。返回 `seq, member_version, count, readers, next`，以 `next` 作为下一页 `cursor`。首次不传游标。 |

`GetReaders` 的名单不含作者。发送者在单聊中看 `count` 是否为 1。群聊按当前成员及各自入群身份求交集，加入时间之前的消息也能因真实查看而计入。每次翻页校验目标可见性和成员版本。多人分页快照自生成起默认保留 2 分钟。同一访问者在短时间内打开未变化的名单可以复用快照，遇到 `READERS_CHANGED` 时将旧人数和名单一起作废。群内个人阅读变化不会逐条广播给全群，活跃页面应主动刷新。

展开名单时可传 `include_profiles=true`。网关按当前访问者权限批量查询本页的 `profiles`，使用 `user_id` 匹配 `readers`。资料不写入读者快照，停用的账号会跳过资料展示，临时查询故障返回 `profiles_retryable=true`。两种情况均保留已确认的阅读事实。只查询人数或已有资料时可省略此参数。

当消息 `type=activity` 时，使用 `activity.activity_id` 和当前会话身份调用 `GetActivity` 读取最新标题、时间和状态。消息只带发布时版本与通用提示。撤回卡片会清除消息引用，已加入的日程继续有效，取消活动需另调 `CancelActivity`。

### 异步发送与查证

沿用前文的 HTTP 或 WebSocket 命令封装，以下仅列出 `operation` 和 `payload`。请求成功后仍需读取 `payload.status`。同一次发送跨重试使用相同的 `client_msg_id`、正文、成员身份和其他参数，每次调用更换 `request_id`。

```json
{
  "operation": "EnqueueMessage",
  "payload": {
    "conversation_id": "g-example",
    "membership_epoch": "1",
    "client_msg_id": "phone-93",
    "type": "text",
    "text": "周五见"
  }
}
```

`ACCEPTED` 表示 Kafka 已确认，`seq="0"`、`message_id=""`。`accepted_at` 为写入命令生成时的毫秒时间，早于 broker 应答。将收到的凭证与待发项一起保存。`conversation.changed` 到达后可补拉，`send.failed` 只提示本人检查待发项。提示可能丢失，重连或超时也要查证。

```json
{
  "operation": "GetSendResult",
  "payload": {
    "conversation_id": "g-example",
    "client_msg_id": "phone-93",
    "receipt_token": "<原样填入受理时取得的凭证>"
  }
}
```

- `COMMITTED` 返回正式的 `message_id`、`seq`、`server_time`。`FAILED` 返回 `failure_code`，例如 `EPOCH_STALE`。此时原编号已有终态，新的发送意图需用新编号。
- 带有效凭证、仍未落库时返回 `ACCEPTED`。不带凭证时只能查到终态，暂未查到返回 `NOT_FOUND`。访问主库失败会返回错误，不会伪造待处理状态。
- 凭证与账号、会话或编号不匹配时返回 `INVALID_ARGUMENT`。同一发送编号下若已有不同内容的终态，携带冲突凭证查证返回 `IDEMPOTENCY_CONFLICT`。权限改变后重试可能直接得到先前终态。
- 受理超时可能已写入队列。先查证，再按原编号和参数重试。退避和回退策略见[异步写入](async-writes.md)。

## 同步与故障处理

1. 建立连接后先缓冲提示，读取 `SyncOverview`。分页默认 50，最多 100。通过会话 ID 稳定扫描，同页按置顶和最后可见消息时间倒序排列，合并各页后按相同规则排序。以第一页的 `revision` 为新设备基准，旧设备仍从自己保存的个人版本补 `PullChanges`。整轮扫描完成后清理失权会话。
2. 设备下载进度按账号、设备、会话和本次成员身份隔离。设本机已到 40，收到上界 43，则调用 `PullTimeline` 并传 `after_seq="40", through_seq="43"`。如果 42 已被本人删除，仍可返回 41、43 并扫描至 43。只有在本地持久化成功后才推进到 `scanned_through`。若 `has_more` 为真则保持上界继续拉取。
3. `events` 包含 `message`、`reaction` 和 `recall`，`messages` 按原消息序号提供相应目标的当前状态。多条变更可能只对应一个目标，撤回和回应可指向很久以前的消息。按 `message_id` 合并，旧的 `state_seq` 不得覆盖新状态。个人隐藏标记优先于后到的页面，隐藏或撤回原文后需同步清理本地引用预览。
4. `GetHistory` 与 `SearchHistory` 默认从最新一页开始。下一页将 `next_before` 传回 `before_seq`，保持同一 `through_seq`。结果按原始序号升序展示。搜索和个人隐藏按扫描页过滤，即使结果为空也要检查 `has_more`。首次省略 `through_seq` 时取服务端会话头。
5. 核对会话头和个人版本，合并缓冲提示。重连、回前台或周期核对时重复此过程，漏掉末条提示也能修复。手机已读不推进电脑下载进度。未读仅统计超过入群和清角标边界、由他人发送、当前可见且未实际读过的有效消息。
6. 本人消息按 `client_msg_id` 对齐待发列表。提交超时或断线后用 `GetSendResult` 查证，若结果暂不可见，再用原参数和原编号重试。`COMMITTED` 表示数据库提交成功。推送和阅读独立发生。

## 返回码与下一步

正常命令返回 JSON，成功时 `code=OK`。HTTP 拒绝过大的请求、拒绝来源或网关已排空时，可能只有 HTTP 状态码和简短文本。WebSocket 命令使用同样的业务码。

| HTTP | 业务码 | 处理 |
| --- | --- | --- |
| 400 / 413 | `INVALID_ARGUMENT` | 检查编号、字段、类型、范围及请求体大小 |
| 401 | `INVALID_CREDENTIALS`、`UNAUTHENTICATED` | 检查凭据，按会话状态续期或重新登录 |
| 403 | `CONTACT_RESTRICTED`、`NOT_MEMBER`、`MUTED`、`FORBIDDEN` | 停止重试。失权时清理对应内容，对联系限制统一提示“当前无法联系” |
| 404 | `NOT_FOUND` | 目标不存在或不可用。发送结果查询需考虑原请求可能仍在途 |
| 409 | `ACCOUNT_UNAVAILABLE`、`GROUP_FULL`、`MENTION_INVALID`、`RECALL_EXPIRED` | 调整账号、群容量、提及对象或撤回操作 |
| 409 | `GREETING_PENDING`、`VERSION_CONFLICT`、`IDEMPOTENCY_CONFLICT` | 等待对方处理或刷新版本。发现幂等冲突时核对原请求，禁止盲目换号重发 |
| 409 | `ASYNC_DISABLED` | 服务未启用异步受理。新发送可走 `SendMessage`，历史终态可不带凭证查证 |
| 409 | `EPOCH_STALE`、`READERS_CHANGED` | 丢弃旧身份的请求或旧读者快照，按当前身份重新读取 |
| 409 | `SNAPSHOT_REQUIRED` | 本机进度早于保留的事件边界。废弃旧页面，按当前可见历史重建，以快照上界为新起点继续追赶 |
| 400 | `CONTEXT_TOO_LARGE` | 精简本轮输入或检查模型上下文预算 |
| 409 | `ACTIVITY_CLOSED`、`ACTION_EXPIRED` | 重新查询活动或申请新的操作预览 |
| 409 | `AI_DISABLED`、`AI_CONTEXT_STALE`、`TOOL_REJECTED` | 停止生成，丢弃过期建议或越权的工具请求 |
| 409 | `AI_TEXT_CHANGED`、`TRANSLATION_UNSUPPORTED` | 保留原文，可手动编辑或选择支持的语种 |
| 409 | `PLAN_INCOMPLETE`、`PLAN_EXPIRED`、`POLL_CLOSED` | 补充字段、重新预览或查看已结束的投票 |
| 409 | `AI_BUSY` | 同线程有操作在途或已达并发上限，退避后再试 |
| 503 | `MODEL_UNAVAILABLE` | 检查配置、网络、供应商限流及响应结构。保留手工操作 |
| 429 | `RATE_LIMITED` | 遵守 `retry_after_seconds` 和 HTTP `Retry-After` |
| 503 / 504 | `UNAVAILABLE`、`CANCELED`、`DEADLINE_EXCEEDED` | 保留请求标识，退避后查证或重试。不要将提交结果未知标为确定失败 |
| 503 | `ARCHIVE_UNAVAILABLE` | 保存原分页参数并重试，不推进设备游标 |

单条旧引用暂时无法读取时 `reply_retryable=true`，摘要暂时无法读取时 `preview_retryable=true`，近期可见内容仍可用。`reply_unavailable=true` 表示该引用没有可展示的原文。权限变化前已完成鉴权的在途请求仍可能提交，后续新请求必须通过当前权限检查。
