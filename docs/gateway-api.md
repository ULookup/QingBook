# 青书客户端网关接口参考

适用协议 **v1**。网关提供 **2 个接入点、190 个公开命令**。客户端通过 `operation` 指定命令，业务字段放在 `payload` 中。

| 接入点 | 本地默认地址 | 可调用范围 |
| --- | --- | --- |
| HTTP POST | `http://127.0.0.1:8080/api/command` | 187 个命令。`Register`、`Login`、`RefreshSession` 仅走 HTTP，其余 184 个需要访问令牌 |
| WebSocket GET 升级 | `ws://127.0.0.1:8080/ws` | 认证后的 187 个命令，包括 3 个[流式问答与停止](#流式问答与停止)命令。另有变更提示 |

`make run` 使用上表地址，Compose 默认双网关端口为 `18080` 和 `18081`。部署时替换主机和端口，公网使用 HTTPS / WSS。管理端口上的探针、指标、审核和模型配置，以及内部 gRPC 方法均不属于客户端接口。

**P1 / P2 联调**　[新增 71 个命令及已有接口扩展](qb-server-api.md)覆盖 QB04～QB20。本页按服务列出全部公开命令的请求、成功响应类型和调用条件。登录后先查[业务能力](#业务能力)，再按场景接入。跨服务流程见[群管理](qb-group-api.md)、[聊天媒体](qb-media-api.md)、[活动协作](qb-calendar-api.md)与[本地验收](qb-local-acceptance.md)。

**接入指南**　[HTTP 报文](#http-报文) · [WebSocket 与推送](#websocket-与推送) · [字段约定](#字段约定) · [分页速查](#分页速查) · [多端同步](#多端同步流程) · [错误处理](#错误处理) · [可运行示例](#本地联调示例)

| 命令索引 | 本节命令数 | 常用场景 |
| --- | ---: | --- |
| [账号与设备](#账号与设备) | 6 | 注册、登录、令牌轮换、管理设备会话 |
| [资料与头像](#资料与头像) | 6 | 本人资料、访客视图、批量查人、图片上传、[能力查询](#业务能力) |
| [联系人与单聊](#联系人与单聊) | 13 | 招呼、申请好友、建立私聊、拉黑、举报、[私有备注与分组](#联系人备注与分组) |
| [群组与授权](#群组与授权) | 20 | 建群、[入群与成员管理](#changemember-动作)、审计、群 AI授权、[重要公告](#重要公告与确认)、[来源入群](#入群链接与来源申请) |
| [消息与时间线](#消息与时间线) | 18 | [发送与查证](#发送与查证)、[补拉、历史与搜索](#补拉与历史)、[撤回与回应](#撤回与回应)、[图片与 PDF](#聊天图片与群文件)、[讨论串](#群消息讨论串) |
| [会话与个人变更](#会话与个人变更) | 11 | 会话列表、跨端增量、置顶、清角标、个人删除、[稍后处理](#稍后处理)、[讨论订阅](#讨论订阅) |
| [阅读回执](#阅读回执) | 3 | 上报实际查看、读取已读区间、读者名单 |
| [生活空间与通知](#生活空间与通知) | 34 | [动态、推荐与搜索](#动态与互动)、[评论与回复](#评论与回复)、[站内通知与举报](#站内通知与举报)、[关注与偏好](#关注与推荐偏好)、[相册导出](#相册导出到空间)、[招募](#公开招募) |
| [日程与群活动](#日程与群活动) | 50 | [个人安排与冲突检查](#个人安排)、[发布活动与报名](#群活动)、[活动草稿与约时间](#活动草稿与约时间)、站内提醒、[约见](#双人约见卡)、[周计划](#每周重复安排)、[复制](#群活动列表与复制)、[候补](#名额与候补)、[反馈](#自愿签到与反馈)、[分工](#筹备任务)、[相册](#活动相册) |
| [助手与群补全](#助手与群补全) | 29 | [对话与记忆](#对话与记忆)、[查找助手历史](#查找助手历史)、[流式问答与停止](#流式问答与停止)、[操作确认](#操作预览与确认)、[群输入补全](#群输入补全)、[群聊分析与历史](#群聊分析与历史)、[表达与生活空间](#表达与生活空间)、[活动选段](#活动选段与时间解析)、[任务草案](#筹备任务草案) |

## HTTP 报文

每次 POST 发送一个 UTF-8 JSON 对象，使用 `Content-Type: application/json`。所有需登录的命令都要带 `Authorization: Bearer <access_token>`。`Bearer` 区分大小写，后接一个空格和访问令牌。网关根据令牌确定用户、设备和会话。请勿把令牌放在 URL、普通业务参数或日志中。

下面展示向已加入的群发送文字时的关键请求头和完整请求体。联调时请替换示例中的令牌、会话编号和成员身份，并为新消息生成自己的编号。

```http
POST /api/command HTTP/1.1
Host: 127.0.0.1:8080
Content-Type: application/json
Authorization: Bearer <access_token>

{
  "protocol_version": 1,
  "request_id": "r-101",
  "operation": "SendMessage",
  "payload": {
    "conversation_id": "g-demo",
    "membership_epoch": "4",
    "client_msg_id": "phone-92",
    "text": "周六见"
  }
}
```

HTTP 200 成功响应中，`code` 表示命令执行结果，`payload.status` 表示该消息的发送状态。

```json
{
  "protocol_version": 1,
  "request_id": "r-101",
  "trace_id": "a66c6397fa2a31c9397d48fa32039b50",
  "operation": "SendMessage",
  "code": "OK",
  "payload": {
    "status": "COMMITTED",
    "message_id": "m-demo",
    "seq": "572",
    "client_msg_id": "phone-92",
    "server_time": "1797659400000",
    "receipt_token": "",
    "failure_code": "",
    "accepted_at": "0"
  }
}
```

| 外层字段 | 方向及 JSON 类型 | 规则 |
| --- | --- | --- |
| `protocol_version` | 请求、响应，数字 | 客户端发送整数 `1`。当前兼容省略或 `0`，响应均为 `1` |
| `request_id` | 请求、响应，字符串 | 必填。每次传输生成一个，尤其要区分同一连接上的并发请求。网关只回显合法编号，错误响应可能缺失 |
| `operation` | 请求、响应，字符串 | 必填。按下表命令名原样传入，区分大小写。未知或内部方法返回 `operation="unknown"` 和 `INVALID_ARGUMENT` |
| `payload` | 请求、成功响应，对象 | 请求省略时按 `{}` 处理。空成功结果也为 `{}`。错误通常不含此字段 |
| `trace_id` | 响应，字符串 | 每次命令由服务端生成，传入同名字段也不会沿用。排查问题时保留它和 `request_id` |
| `code` | 响应，字符串 | `OK` 或[错误码](#错误处理)。HTTP 非 2xx 也要尝试读取 JSON 错误 |
| `retry_after_seconds` | 响应，数字 | 仅限流时提供，单位秒。HTTP 同时返回 `Retry-After` |

- 网关拒绝未知外层字段、未知业务字段、多个连续 JSON 值和不支持的协议版本。受保护命令先验令牌再解析业务参数。请勿在外层加 `user_id` 或自定义身份字段。
- HTTP **整个请求体**上限为 1536 KiB（1,572,864 字节），包括 JSON 和 Base64 的开销。正常响应使用 `application/json`，网关设置 `Cache-Control: no-store`。部分入口拒绝直接返回文本，见[错误处理](#错误处理)。
- 普通命令网关超时默认 5 秒，`CompleteGroup` 至少 12 秒，其余可能调用模型的命令（含 `PreviewActivityTasks`）至少 45 秒。客户端应给网络传输留余量。超时或断网时写入结果可能未知。
- HTTP 和 WS 共用来源校验。无 `Origin` 时放行。有值时，配置了 `QS_ALLOWED_ORIGIN` 就要求完整匹配，否则要求 HTTP(S) 来源的主机和端口与请求 `Host` 一致。网关未提供跨域预检及 CORS 响应头，浏览器可用同源反向代理，跨域 HTTP 需由部署层另行支持。

## WebSocket 与推送

1. 连接 `/ws`。原生客户端可在升级请求中带相同的 Bearer 头。没有通过请求头提供令牌时，升级后 **5 秒内**发送首条文本消息 `{"access_token":"<access_token>"}`，不加命令外层。已用请求头传令牌时跳过此步。
2. 等待首条服务端消息 `{"kind":"sync.required"}`。HTTP 101 仅表示升级成功。收到该提示后开始同步，后续再次收到也要重新核对进度。
3. 每条上行文本消息只发一个与 HTTP 相同的命令对象。单条上行消息最多 **64 KiB**，认证消息也受限。图片上传建议走 HTTP。连接绑定登录会话，在 WS 内调用三个匿名命令会得到 `FORBIDDEN`。
4. 顶层的 `kind`、`event` 和 `code` 互斥。`kind` 是变更提示，`event` 是[流式问答](#流式问答与停止)的中间事件，`code` 是成功或失败的最终响应。按 `request_id` 匹配事件和最终响应，`trace_id` 仅用于排查问题。推送和不同请求的响应可以交错到达。
5. 同一连接上的在途 `request_id` 必须唯一。重复编号的请求返回不带编号的 `INVALID_ARGUMENT`，原请求继续。每条连接合计最多 3 个可能调用模型的在途请求，超限返回 `AI_BUSY`。停止命令不占此额度。
6. 服务端每 25 秒发一次协议 Ping，收到 Pong 后读期限延长至 75 秒。使用库的自动 Pong 或自行响应控制帧。客户端要持续读取，消费过慢可能断开。服务端在命令、成功响应、提示和心跳等环节复核会话，令牌刷新后用新令牌重连。

**三条独立的 WS 文本消息示例**，依次为客户端发命令、服务端提示和命令响应。示例假设刚建好的群尚无消息，发送成功后会话序号为 1。实际到达次序可能不同。

```jsonl
{"protocol_version":1,"request_id":"ws-1","operation":"SendMessage","payload":{"conversation_id":"g-demo","membership_epoch":"1","client_msg_id":"desktop-1","text":"你好"}}
{"kind":"conversation.changed","conversation_id":"g-demo","seq":"1","occurred_at":1797659400000,"trace_id":"6f54c9725b8b4a9092cb7eb015118faa"}
{"protocol_version":1,"request_id":"ws-1","trace_id":"6f54c9725b8b4a9092cb7eb015118faa","operation":"SendMessage","code":"OK","payload":{"status":"COMMITTED","message_id":"m-first","seq":"1","client_msg_id":"desktop-1","server_time":"1797659400000","receipt_token":"","failure_code":"","accepted_at":"0"}}
```

### 提示类型

提示中只有 `kind` 必填，其余可能出现的字段为 `conversation_id`、`seq`、`revision`、`occurred_at`、`trace_id`。其中 `seq` 和 `revision` 是十进制字符串，`occurred_at` 是 **JSON 数字**形式的 Unix 毫秒。零值字段会省略。提示不携带消息正文、读者名单或完整业务对象。

| kind | 关键字段或范围 | 客户端动作 |
| --- | --- | --- |
| `sync.required` | 初次就绪、重新同步 | 执行[多端同步流程](#多端同步流程)，并刷新正在展示的业务列表 |
| `reconnect` | 网关排空 | 分散重连，恢复后补拉 |
| `conversation.changed` | `conversation_id, seq` | 合并同会话的目标序号，调用 `PullTimeline` |
| `send.failed` | `conversation_id` | 遍历该会话待发项，用 `GetSendResult` 查证，提示中没有发送编号 |
| `user.changed` | `revision` | 从本机已持久化的个人版本调用 `PullChanges` |
| `member.changed` | `conversation_id` | 刷新 `ListGroups`、`GetGroup` 与会话权限，失权时清理本地群内容 |
| `contact.changed` | 关系或接收策略，可能无会话 ID | 刷新 `ListContacts`、`GetGreetingPolicy` 及会话 |
| `profile.changed` | 本人资料 | 重新调用 `GetProfile` |
| `receipt.changed` | `conversation_id` | 刷新阅读状态、未读数或可见消息的读者。单聊可通知对方，群聊不会逐人广播给全群 |
| `space.changed` | 空间内容 | 刷新相关信息流、详情、收藏或空间 AI授权 |
| `notification.changed` | 站内通知 | 重新拉取 `ListNotifications` |
| `activity.changed` | `conversation_id` | 复查该群正在展示的活动和日程，提示不含活动 ID |
| `calendar.changed` | 本人日历 | 按当前页面刷新 `ListSchedules` 或约时间投票 |
| `group_ai.changed` | `conversation_id` | 重新读取 `GetGroupAI`，丢弃旧授权下的建议 |
| `assistant.changed` | 本人助手 | 按页面刷新线程、AI 历史、待回应或操作状态 |
| `assistant.authorization` | `revision` | 本人个人 AI 授权或接受的用途说明有变化。调用 `GetPersonalAI` 读取当前设置，授权版本升高时丢弃旧版本的临时预览。只更新说明时 `revision` 可不变，此版本独立于 `PullChanges` 的个人版本 |
| `contact_label.changed` | 本人私有标签 | 刷新 `ListContactLabels`，重建本人搜索索引 |
| `announcement.changed` | `conversation_id` | 重查公告、本人回执和管理进度 |
| `join_link.changed` | `conversation_id` | 管理端刷新 `ListJoinLinks` |
| `entry.changed` | 本人来源申请，无群号 | 刷新 `ListMyEntryRequests`，获批后再读群详情 |
| `file.scan_completed` | 上传人，无文件编号 | 按本地保存的上传编号调用 `GetChatFileStatus` |
| `meetup.changed` | 单聊 `conversation_id` | 由当前卡片的 `meetup_id` 重读 `GetMeetup` |
| `album.changed` | 群 `conversation_id` | 刷新正在展示的活动相册，删除失效缓存 |
| `follow.changed` | 关注双方 | 刷新关注关系与关注流首屏 |
| `ranking.policy_changed` | 本人推荐偏好 | 丢弃旧游标，重读设置和推荐首屏 |

提示可能合并、重复、延迟或丢失。不要依赖收到推送来确认一次写入、已下载或已读。`session.changed` 由网关内部处理，客户端需要处理令牌失效和连接关闭。

### 连接关闭

| 关闭码或现象 | 含义及应对 |
| --- | --- |
| `1000`，`logout` | 当前连接主动注销或撤销自身会话成功，先收到 `OK` 空应答。停止用该令牌重连 |
| `1008` 或命令返回 `UNAUTHENTICATED` 后断开 | 首次鉴权失败、令牌到期、轮换或被撤销。检查是否已有更新的令牌，必要时刷新或重新登录 |
| `1009` | 上行消息超过读取上限，缩小请求或改用 HTTP |
| `1012`，`reconnect` | 网关排空，通常先收到 `reconnect`，稍后重连 |
| `1013` | 认证服务暂不可用或订阅失败。保留凭据并退避重连 |
| 未收到完整关闭帧 | 可能是首帧格式或时限错误、二进制消息、读写超时、消费过慢或网络中断。核对在途写入，重连后补拉 |

## 字段约定

- 表中列出直接放入 `payload` 的字段，未标类型的字段均为 **字符串**。例如 `limit?:int32` 表示可选的整数字段，实际发送 `{"limit":20}`。`?` 表示可省略或仅在说明中的条件成立时需要。无 `?` 的字段请显式传入，包括 `false`、`""` 和 `"0"` 等有业务含义的值。服务端按 Proto3 零值处理部分缺省参数。
- `int64` 在响应中为十进制字符串，请求也建议使用字符串。解析器也接受范围内的整数。JavaScript 比较序号应使用 `BigInt`，序列化时转回字符串。`int32` 为 JSON 整数，`bool` 为布尔值，`bytes` 为 Base64 字符串。业务时间戳均为 Unix 毫秒，时长另标单位。
- `T[]` 为数组，`map<string,T>` 为 JSON 对象。返回类型名只用于查表，例如 `Tokens` 表示直接访问 `payload.access_token`。`Empty` 表示 `{}`。文中结构清单列出字段及类型，不含额外包裹层。基于 Protobuf 的命令在请求 `payload` 中接受字段名和对应的 JSON 名，如 `device_id` 与 `deviceId`，同一字段只传一次。建议统一用 `snake_case`。业务响应使用 `snake_case`，输出默认值，包括 `""`、`"0"`、`0`、`false`、`[]` 和 `{}`，未设置的单个嵌套对象可为 `null`。请求按表中字段拼装，避免直接回传响应对象。
- `request_id`、`device_id`、`operation_id`、`client_msg_id`、`thread_id` 等由客户端生成的普通编号匹配 `^[A-Za-z0-9_.:-]{1,80}$`。服务端 ID 原样使用。令牌和分页游标另有格式，均按不透明字符串保存。文中按“字符”限制的正文按 Unicode 码点计数，必填正文不能全为空白或含 NUL，字节限制按 UTF-8 计。
- **重试同一次业务操作**时换 `request_id`，保留所有业务字段。带 `operation_id` 的写入建议为每次独立意图生成账号内唯一编号，跨设备、跨会话均避免复用。部分命令共享去重范围，如 `Recall` 和 `SetReaction`。重放可能返回当前视图。消息以发送者、会话及 `client_msg_id` 去重。`request_id` 只做请求关联。
- **版本写入**使用最近读取的对应版本。遇 `VERSION_CONFLICT` 先重读，由用户决定是否基于新状态提交新操作。群成员代次、群版本、个人版本和会话消息序号分别维护。

### 分页速查

支持 `limit` 的命令中，省略或填 `0` 默认取 50 条，超过 100 按 100 处理。`ListAIHistory` 例外，默认和上限均为 20 条。请使用非负值。续页保留原来的会话身份和筛选条件。权限或搜索过滤后可能出现空页，应按以下字段判断是否结束。

| 命令 | 首次请求 | 续页取值 | 本轮结束条件 |
| --- | --- | --- | --- |
| `SyncOverview`、`GetReaders` 和返回 `next` 的列表 | 省略 `cursor` | `cursor ← next`，原样传回 | `next=""` |
| `PullChanges` | `after_revision` 取已同步个人版本，从头拉用 `"0"` | 取 `changes` 最后一项的 `revision` 填入 `after_revision` | `has_more=false` |
| `PullTimeline` | `after_seq` 取已下载事件位置，从头拉用 `"0"` | `after_seq ← scanned_through`，保持 `through_seq` | `has_more=false` |
| `GetHistory`、`SearchHistory` | 省略 `before_seq` | `before_seq ← next_before`，保持 `through_seq` | `has_more=false` |
| `GetReadState` | 省略 `after_start_seq` 和 `version` | `after_start_seq ← next_start_seq`，带上同页 `version` | `next_start_seq="0"` |

例如，服务端返回 `"next":"abc"` 时，下一页传 `"cursor":"abc"`。`next` 只用于一个列表的本轮扫描，不能代替个人版本或设备已下载的事件位置。

## 账号与设备

本表前三个命令为 **匿名 HTTP**。从 `ListSessions` 开始，所有命令都需要登录。[流式问答与停止](#流式问答与停止)仅支持 WebSocket，其余命令可通过 HTTP 或 WebSocket 调用。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `Register` | `account, password, device_id, device_name?` | `Tokens` | 注册并建立会话。账号不可用时返回 `ACCOUNT_UNAVAILABLE` |
| `Login` | `account, password, device_id, device_name?` | `Tokens` | 同账号同 `device_id` 再次登录会替换旧会话。凭据错误返回 `INVALID_CREDENTIALS` |
| `RefreshSession` | `refresh_token` | `Tokens` | 只传刷新令牌。同时轮换两种令牌，保持 `session_id` 与 `refresh_until` 不变 |
| `ListSessions` | `{}` | `Sessions` | 按创建时间倒序列出本人可续期会话，`current` 标出当前设备，会话列表不返回令牌 |
| `RevokeSession` | `session_id` | `Empty` | 撤销本人指定会话。合法编号不存在或不属于本人时也可返回空成功，不会影响他人 |
| `Logout` | `{}` | `Empty` | 注销当前会话，两种令牌均失效 |

```text
Tokens {
  user_id, session_id, access_token, refresh_token, expires_at:int64, refresh_until:int64
}
Sessions { sessions:Session[] }
Session {
  user_id, session_id, device_id, device_name, created_at:int64, refresh_until:int64,
  current:bool
}
```

`account` 去首尾空白并转小写后须符合 `^[a-z0-9_][a-z0-9_.-]{2,63}$`。`password` 为 8～72 **字节**，`device_name` 最多 200 字节。每个安装实例使用稳定的 `device_id`。默认每分钟注册上限为每个来源 20 次，登录上限为每账号 20 次、每来源 200 次，部署可调整。

**会话续期**　以 `expires_at` 和 `refresh_until` 为准。访问令牌默认有效 2 小时，刷新期限默认从建立会话起 30 天。一次只发一个刷新请求，成功后一起替换两种令牌，再重连 WS。并发请求共享刷新结果，避免多个刷新争用一次性凭据。刷新超时可能已在服务端完成轮换，旧令牌失效且本机没有新凭据时需重新登录。遇 `UNAVAILABLE` 先保留凭据。

```json
{
  "protocol_version": 1,
  "request_id": "login-1",
  "operation": "Login",
  "payload": {
    "account": "qing_demo",
    "password": "<替换为密码>",
    "device_id": "desktop-01",
    "device_name": "我的电脑"
  }
}
```

## 资料与头像

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetProfile` | `user_id?, preview_as?` | `Profile` | 省略 `user_id` 查本人，指定时按返回的用户 ID 精确查询。只有本人可用 `public` 或 `friends` 预览访客视图 |
| `BatchProfiles` | `user_ids:string[]` | `Profiles` | 1～200 个编号。按请求顺序去重，跳过不存在或不可用账号，按 `user_id` 匹配结果 |
| `UpdateProfile` | `nickname, version:int64, avatar_id?, fields?:map<string,string>, visibility?:map<string,string>, user_id?` | `Profile` | 整体替换本人资料。`user_id` 建议省略，指定时只能是本人。昵称 1～40 字符，首次版本 `"0"`，成功后版本递增 |
| `UploadAvatar` | `data:bytes, content_type` | `AvatarID` | 上传成功后把 `avatar_id` 写入 `UpdateProfile` 才会显示 |
| `GetAvatar` | `user_id?` | `Avatar` | 省略查本人。按用户 ID 读取当前选用的头像，无头像返回 `NOT_FOUND` |

```text
Profile {
  user_id, nickname, avatar_id, fields:map<string,string>, visibility:map<string,string>,
  version:int64
}
Profiles { profiles:Profile[] }
AvatarID { avatar_id }
Avatar { data:bytes, content_type }
```

- `fields` 和 `visibility` 的键只允许 `gender`、`birthday`、`zodiac`、`location`、`school`、`company`。每个资料值最多 400 字节，非空生日使用 `YYYY-MM-DD`。可见范围为 `public`、`friends`、`private`，缺省按私密处理。访客和预览视图过滤 `fields` 并返回空的 `visibility`。省略旧头像或字段会将其清空。
- **图片规则**适用于头像和帖子。传原始图片的 Base64，`content_type` 必须与实际 JPEG 或 PNG 对应，分别用 `image/jpeg`、`image/png`。宽高各 1～2048 像素，原文件和重编码结果均不超过 1 MiB。读取返回 `image/jpeg` 及 `data`，不返回对象存储地址。

下面是首次 `UpdateProfile` 的 `payload`，生日缺省仅本人可见。

```json
{
  "nickname": "小叶",
  "version": "0",
  "fields": {"school": "青书学校", "birthday": "2000-09-27"},
  "visibility": {"school": "friends"}
}
```

### 业务能力

登录、切换账号或遇到分享操作被拒时查询。版本号只说明业务能力清单的修订，外层 `protocol_version` 仍传 `1`。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetBusinessCapabilities` | `{}` | `BusinessCapabilities` | 返回 `revision:int32`（当前 1）、`supported:string[]` 和 `paused:string[]`。支持列表为 QB04 至 QB20，暂停列表优先 |

当网关暂停分享时，`paused` 含 `QB07, QB13, QB16, QB17, QB19`。停用上传、媒体发送、相册新增与导出、招募创建与发布、入群链接签发、来源申请和批准。保留已授权的读取、状态查询、取消、移除、撤销、关闭、拒绝及普通聊天。HTTP 和 WS 均可能返回 `FORBIDDEN`。清单不授予成员权限，也不保证扫描器或模型在线。

## 联系人与单聊

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetContact` | `user_id` | `Contact` | 查询与对方的关系，不能查自己。已知用户还没有关系时版本为 `"0"` |
| `ListContacts` | `{}` | `Contacts` | 返回好友、已有私聊权限、本人拉黑及有申请或招呼记录的联系人，无分页 |
| `SendGreeting` | `user_id, operation_id, text, source?` | `Contact` | 招呼 1～300 字符。`source` 可为 `profile`（默认）、`group`、`space`，只作展示 |
| `DecideGreeting` | `user_id, id, decision, operation_id` | `Contact` | 接收方传 `id=greeting_id`，`accept` 接受、`reject` 拒绝、`restore` 恢复已拒绝的招呼 |
| `ApplyFriend` | `user_id, operation_id, text?, source?` | `Contact` | 申请好友。可附最多 300 字符验证文字。`source` 允许与招呼相同的值，申请不设置招呼来源 |
| `DecideFriend` | `user_id, id, decision, operation_id` | `Contact` | 传 `id=application_id`。接收方 `accept` 或 `reject`，发起方 `cancel` 待处理申请 |
| `ChangeContact` | `user_id, action, expected_version:int64, operation_id` | `Contact` | 传 `Contact.version`。`block` 拉黑、`unblock` 解除、`delete_friend` 删除好友、`close` 关闭非好友私聊 |
| `GetGreetingPolicy` | `{}` | `GreetingPolicy` | 查询本人是否接收招呼，初始开启 |
| `SetGreetingPolicy` | `enabled:bool` | `GreetingPolicy` | 显式传入目标开关，省略 `enabled` 会按 `false` 写入 |
| `ReportGreeting` | `user_id, greeting_id, reason` | `Empty` | 招呼接收方传发送者 ID 和 1～500 字符理由。每条招呼只保留一份举报，异步进入 `ListMyReports` |

```text
Contact {
  user_id, conversation_id, friends:bool, direct_allowed:bool, blocked_by_me:bool,
  version:int64, greeting_id, greeting_from, greeting_status, greeting_message_id,
  application_id, application_from, application_status, verification, source
}
Contacts { contacts:Contact[] }
GreetingPolicy { enabled:bool }
```

**建立单聊的两条路径**

1. 甲调用 `SendGreeting`。若 `greeting_status="saving"`，等待服务端继续保存，稍后重查。乙在 `ListContacts` 里拿到 `pending` 招呼，按 `conversation_id` 调用 `GetHistory`，用 `greeting_message_id` 定位正文。乙调用 `DecideGreeting` 接受后，双方的 `direct_allowed=true`，仍可单独申请好友。
2. 甲调用 `ApplyFriend`，乙用甲的 `user_id` 和对应 `application_id` 调用 `DecideFriend`。接受后获得或复用同一对用户的 `conversation_id`。双方并发申请仍需明确接受。拒绝申请会保留此前独立授予的私聊权限。

`greeting_status` 可能为空、`saving`、`pending`、`accepted`、`rejected`、`expired`。`application_status` 可能为空、`pending`、`accepted`、`rejected`、`cancelled`、`expired`。`greeting_from` 和 `application_from` 标明发起人。`verification` 只在待处理申请且允许展示时有值。未获私聊授权时招呼和申请共享首次验证文字限制，不能借重复申请追加文字。

发送前检查 `direct_allowed` 或会话 `grant.can_send`。删除好友、关闭或拉黑会撤销发送权限，保留可读历史。解除拉黑不会恢复原授权。对方账号停用时已有联系人仍可能返回，发送权限会关闭。联系受限时统一提示“当前无法联系”。

### 联系人备注与分组

仅本人可见。须已获直接聊天授权，待处理招呼不满足条件。用 `GetContact.version` 作为 `relation_version`，标签和分组各自维护版本。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ManageContactGroup` | `operation_id, action, group_id?, name?, expected_version?:int64` | `ContactGroup` | `create` 传名称，`rename` 传组号、当前版本和新名称，`delete` 传组号和版本。删组保留备注 |
| `SetContactLabel` | `operation_id, peer_id, relation_version:int64, label_version:int64, alias, group_ids:string[]` | `ContactLabel` | 全量替换，首次标签版本 0。空串清备注，空数组清分组。最多 64 字、32 个不同的本人分组 |
| `ListContactLabels` | `group_id?, cursor?, limit?:int32` | `Labels` | 返回 `groups, labels, next`。按 `group_id` 筛选标签，按联系人编号续页 |

分组返回 `group_id, name, version`，标签返回 `peer_id, alias, group_ids, version`。最后一项私聊授权失效后清除相关标签。备注不得进入共享资料、群提及、转发或其他账号的本地索引。

## 群组与授权

**先找到本人在群内的身份。** 群 ID 就是 `conversation_id`。在 `GetGroup` 返回的 `members` 中按当前 `user_id` 找到自己的 `membership_epoch`，或从 `SyncOverview` 的 `grant` 取得。`member_version` 是全群操作版本，每次成功变更都会推进。`membership_epoch` 只标识本次入群，离群再加入会更换。请勿用群版本、别人的身份或数组首项代替。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateGroup` | `name, operation_id, entry_only?:bool` | `GroupInfo` | 群名 1～60 字符。创建者为 `owner`，初始群版本和创建者身份均为 `"1"` |
| `ListGroups` | `{}` | `Groups` | 本人已加入、普通申请中或受邀的群。来源申请在批准前单独查 `ListMyEntryRequests`。列表中已加入的群只带本人 `Member`，无完整名单、公告或授权详情 |
| `GetGroup` | `conversation_id` | `GroupInfo` | 非成员可读基础信息和本人 `invited/applied`。成员另有公告、名单、本人 AI 视图。群主及管理员另有申请和邀请名单 |
| `ChangeMember` | `conversation_id, membership_epoch?:int64, action, expected_version:int64, operation_id, user_id?, announcement?, require_ack?:bool, ack_deadline?:int64, replace_ack?:bool, join_request_id?, entry_only?:bool` | `GroupInfo` | `expected_version` 取最新 `member_version`，至少 1。成员须传本人 `membership_epoch`，其他要求见[动作表](#changemember-动作)。退群、解散成功仅返回会话编号、新版本和人数等摘要 |
| `GroupAudit` | `conversation_id, membership_epoch:int64` | `Audit` | 仅群主、管理员。最近 100 条，时间和版本倒序。`result` 为 `OK` 或已记录的拒绝码，拒绝不推进群版本 |
| `GetGroupAI` | `conversation_id, membership_epoch:int64` | `GroupAI` | 读取统一的 AI授权，默认关闭。`can_manage` 表示本人能否修改 |
| `SetGroupAI` | `conversation_id, membership_epoch:int64, operation_id, enabled:bool, expected_version:int64` | `GroupAI` | 群主或管理员，`expected_version` 取 `group_version`，首次为 `"0"` |
| `SetMyGroupAI` | `conversation_id, membership_epoch:int64, operation_id, enabled:bool, expected_version:int64, group_version?:int64` | `GroupAI` | 仅兼容旧客户端。同值返回当前状态，开启时还需匹配 `group_version`。异值返回 `FORBIDDEN`。新客户端无需调用 |

```text
GroupInfo {
  conversation_id, name, announcement, member_version:int64, members:Member[],
  applicants:string[], invitees:string[], member_count:int32, invited:bool, applied:bool,
  ai:GroupAI, entry_only:bool
}
Member { user_id, membership_epoch:int64, joined_at_seq:int64, role, muted:bool }
Groups { groups:GroupInfo[] }
Audit { items:AuditItem[] }
AuditItem { action, operator_id, target_id, occurred_at:int64, version:int64, result }
GroupAI {
  group_enabled:bool, group_version:int64, membership_epoch:int64, can_manage:bool,
  usage_notice, personal_enabled:bool, personal_version:int64
}
```

`Member.role` 取 `owner`（群主）、`admin`（管理员）或 `member`（普通成员）。`Member.muted` 表示群禁言，`OverviewItem.muted` 表示本人设置的免打扰。`member_count` 表示群内总人数，取列表页时不要用 `members.length` 代替。

### ChangeMember 动作

每次操作提供单独的 `operation_id`。对自己或群执行的动作省略 `user_id`，对他人执行的动作必须传其他用户 ID。默认最多 2000 名成员。

| action | 操作者 | 目标与效果 |
| --- | --- | --- |
| `apply`、`withdraw` | 非成员 | 申请加入、撤销已有申请。`membership_epoch` 为 `"0"` 或省略 |
| `accept`、`decline` | 受邀非成员 | 接受、拒绝本人的邀请。身份传 `"0"` 或省略 |
| `invite`、`cancel_invite` | 群主、管理员 | 传目标 `user_id`。邀请会检查账号状态及双方联系限制 |
| `approve`、`reject` | 群主、管理员 | 普通申请传申请人 `user_id`。来源申请还须传 `join_request_id`，取自 `ListEntryRequests` |
| `mute`、`unmute` | 群主、管理员 | 目标只能是普通成员。禁言限制发言和回应，仍可读取 |
| `remove` | 群主、管理员 | 群主可移除管理员或普通成员，管理员只能移除普通成员 |
| `leave` | 非群主成员 | 主动退群。群主须先转让或解散 |
| `announce` | 群主、管理员 | 传 `announcement`，最多 2000 字。重要公告另传 `require_ack=true` 和未来的 `ack_deadline`。改回普通公告或清空重要公告须传 `replace_ack=true`，同时关闭确认并清空期限 |
| `entry_only` | 群主 | 传同名布尔字段切换仅来源申请。开启后禁止普通 `apply` 及旧普通申请获批，保留定向邀请 |
| `promote`、`demote`、`transfer` | 群主 | 指定在群的其他成员，分别设为管理员、普通成员或新群主。转让后原群主为普通成员 |
| `dissolve` | 群主 | 解散群，所有成员失去访问权限 |

例如申请人刚刚提交 `apply` 后，管理员要先重查最新群版本。假设群版本为 12，管理员本次入群身份为 4，则批准请求的 `payload` 如下。

```json
{
  "conversation_id": "g-demo",
  "membership_epoch": "4",
  "expected_version": "12",
  "operation_id": "approve-01",
  "action": "approve",
  "user_id": "u-applicant"
}
```

群设置只展示一个“AI授权”开关。群主或管理员开启后，全体成员和之后入群的成员都可直接使用。`usage_notice` 用于说明取数范围。旧字段 `personal_enabled`、`personal_version` 只镜像群开关和版本。关闭后停止新的群内推理，丢弃在途生成。历史仍按本人当前可见范围读取，退群重入后旧身份的记录不可见。

### 重要公告与确认

发布通过 `ChangeMember(action=announce)`。`version` 取当前公告版本，和后续 `member_version` 分开维护。公告已读、通知已读、本人确认分别记录。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetAnnouncementAck` | `conversation_id, membership_epoch:int64` | `AnnouncementAck` | 返回 `announcement, version, deadline, status, my_state`。`status` 为 `none / open / closed`，`my_state` 为 `not_required / pending / acknowledged / expired` |
| `AcknowledgeAnnouncement` | `conversation_id, membership_epoch:int64, version:int64, operation_id` | `AnnouncementAck` | 仅本轮目标本人提交，双端重试仅计一次。重入不继承原任务 |
| `NudgeAnnouncement` | `conversation_id, membership_epoch:int64, version:int64, operation_id` | `AnnouncementAck` | 仅管理者。每版最多两次，间隔至少 24 小时，空集合不耗额度。重新读取 `progress.next_nudge_at` 决定可催时间 |

管理者能看 `progress` 中的 `target_count, acknowledged_count, pending_count, nudge_count, next_nudge_at`，无成员明细。已确认、离群或截止的目标在新催办投递前被过滤。打开旧通知仍须以当前回执为准。

### 入群链接与来源申请

管理操作始终使用目标群的 `conversation_id` 和操作者本人的有效 `membership_epoch`。申请人登录后从链接或[公开招募](#公开招募)进入，无需知道群号。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateJoinLink` | `conversation_id, membership_epoch:int64, operation_id, public_intro, expires_at:int64, acknowledge_history:bool` | `Link` | 群主或管理员。简介 1～160 字，有效期最多 7 天，须确认历史披露。首次成功响应含 `secret` |
| `ListJoinLinks` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `Links` | 管理者读取 `items, next`，含链接编号、版本、状态、到期时间和申请数，不回传密值 |
| `RevokeJoinLink` | `conversation_id, membership_epoch:int64, link_id, version:int64, operation_id` | `Link` | 使用链接版本。撤销使未决来源申请失效，已批准成员保留 |
| `ResolveJoinLink` | `secret` | `EntryPreview` | 预览返回 `allowed_intro, expires_at, history_notice, my_state` 和符合资格时的短期引用。无效、过期、受限统一返回 `NOT_FOUND` |
| `ApplyFromEntry` | `entry_ref, source_version:int64, acknowledge_history:bool, operation_id` | `EntryRequest` | 用户确认历史披露后传 `acknowledge_history=true`。同人同群跨入口仅一份未决申请 |
| `GetEntryRequest` | `join_request_id` | `EntryRequest` | 本人查 `my_state`。待批、通过、拒绝、撤回、失效、到期依次为 `pending / approved / rejected / withdrawn / invalid / expired` |
| `ListMyEntryRequests` | `cursor?, limit?:int32` | `EntryRequests` | 本人跨端恢复申请列表，读 `items, next`。批准前不返回目标群号 |
| `WithdrawEntryRequest` | `join_request_id, operation_id` | `EntryRequest` | 本人撤回待批申请。与批准竞争时重新读取结果 |
| `ListEntryRequests` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `EntryRequests` | 管理者查 `items, next, member_version`。审批用 `applicant_id` 作为 `ChangeMember.user_id`，同时传 `join_request_id` |

**签发与恢复**　二维码和应用链接由客户端生成。密值只在首次签发时返回。丢失回包时，原样重试取 `link_id`，撤销后再签发。不要将 `secret` 或 `entry_ref` 写入请求路径、来源头、埋点或日志。

**申请顺序**　`ResolveJoinLink` 和 `GetRecruitment` 都只在 `my_state=eligible` 时返回 `entry_ref, source_version, ref_expires_at`。引用绑定账号及来源，最长有效 10 分钟，且不超过来源期限。展示审批要求和入群后可读保留历史的提示，经用户同意再提交。以下为示例，引用和版本须来自同一次预览。

```json
{
  "operation": "ApplyFromEntry",
  "request_id": "apply-1",
  "protocol_version": 1,
  "payload": {
    "entry_ref": "example-only",
    "source_version": "2",
    "acknowledge_history": true,
    "operation_id": "join-20261220-1"
  }
}
```

申请人保留 `join_request_id`。获批后从结果读取 `conversation_id`，重新获取当前群身份。招募关联活动仍需主动报名，审批不会分配活动名额。见[共用申请规则](qb-group-api.md#qb16-与-qb19-共用申请)。

## 消息与时间线

单聊使用 `Contact.conversation_id`，`membership_epoch` 省略或填 `"0"`。群聊使用群 ID。除 `GetSendResult` 外，本节每个群聊请求都必须带本人本次入群的 `membership_epoch`。下文会话设置和回执沿用此规则。

### 发送与查证

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `SendMessage` | `conversation_id, membership_epoch?:int64, client_msg_id, text?, type?, reply_to?, mention_ids?:string[], thread_root_id?, upload_id?` | `Commit` | 同步提交。`COMMITTED` 时取正式消息编号、序号和服务端时间 |
| `EnqueueMessage` | `conversation_id, membership_epoch?:int64, client_msg_id, text, type?, reply_to?, mention_ids?:string[]` | `Commit` | 需部署开启异步写入。队列确认后通常返回 `ACCEPTED`，保存凭证继续查证 |
| `GetSendResult` | `conversation_id, client_msg_id, receipt_token?` | `Commit` | 仅查本人发送结果，无需当前群身份，不返回正文。可用于同步和异步发送 |

```text
Commit {
  status, message_id, seq:int64, client_msg_id, server_time:int64, receipt_token,
  failure_code, accepted_at:int64
}
```

- `type` 缺省为 `text`，`text` 为 1～4096 字符，可混排表情。`type="emoji"` 时 `text` 必须是服务端支持的单个表情字素簇，最多 128 字节。`SendMessage` 还支持绑定上传的 `image` 和群聊 `pdf`，以及附 `reply_to` 和 `thread_root_id` 的群文本回复，见[媒体与讨论串](qb-media-api.md)。客户端禁止填 `activity`、`meetup_id` 或使用 `hello-`、`card-` 开头的 `client_msg_id`。
- 单个表情按 Unicode 字素簇计数。当前[表情校验](../internal/services/message/message.go)允许首码点在 `U+1F000…U+1FAFF`、`U+2600…U+27BF` 内，或为 `©®™‼⁉↔↕↖↗↘↙↩↪⌚⌛⌨⏰⭐⭕〰㊗㊙` 之一，也接受以 `U+20E3` 结尾的单个字素簇。`SetReaction` 沿用同一校验。
- `reply_to` 取同会话当前可见、未撤回消息的 `message_id`。`mention_ids` 仅用于群聊，最多 100 个不重复的当前成员 ID。单聊省略或传空数组。提及是结构化字段。
- 先把发送编号、目标身份及完整参数持久化到本地待发记录。多设备可用 UUID 避免编号碰撞。`code="OK"` 后还要检查 `payload.status`。

| status | 关键返回值 | 下一步 |
| --- | --- | --- |
| `ACCEPTED` | `receipt_token`、`accepted_at`、`client_msg_id`，此时 `seq="0"`、`message_id=""` | 保存凭证，显示待确认。`accepted_at` 为队列命令生成时间。退避查证，不能推进下载游标 |
| `COMMITTED` | `message_id`、`seq`、`server_time`、`client_msg_id` | 已提交，用发送编号合并本地记录，按时间线补齐可能遗漏的前序事件 |
| `FAILED` | `client_msg_id`、`failure_code`，如 `NOT_MEMBER`、`EPOCH_STALE`、`MUTED` | 已确定失败，旧编号有终态。处理原因后，新的发送意图才用新编号 |

**查证规则**　带有效 `receipt_token` 时，尚无终态会返回 `ACCEPTED`。无凭证时只能查终态，`NOT_FOUND` 可能表示原请求仍在途。凭证与账号、会话或编号不符返回 `INVALID_ARGUMENT`，同一编号已存在不同内容的终态可能返回 `IDEMPOTENCY_CONFLICT`。异步关闭时 `EnqueueMessage` 和带凭证的查证返回 `ASYNC_DISABLED`，仍可不带凭证核对终态。超时后先查证，再按原编号及原参数重试。不要用新编号并行补发。

```json
{
  "protocol_version": 1,
  "request_id": "r-102",
  "operation": "GetSendResult",
  "payload": {
    "conversation_id": "g-demo",
    "client_msg_id": "phone-92"
  }
}
```

### 聊天图片与群文件

媒体先上传，状态为 `ready` 后再以同一会话、同一 `client_msg_id` 和 `upload_id` 调用 `SendMessage`。图片传 `type=image`，群文件传 `type=pdf`。不要再传 `text`、引用、讨论根或提及。`EnqueueMessage` 不支持媒体和讨论串。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `UploadChatImage` | `conversation_id, membership_epoch?:int64, client_msg_id, image:Avatar` | `UploadStatus` | 私聊或群聊。`image` 为 `{content_type, data}`，JPEG 或 PNG，输入至多 1 MiB，宽高各至多 2048 |
| `GetChatImage` | `conversation_id, membership_epoch?:int64, message_id, variant` | `Avatar` | `thumb` 取缩略图，`full` 取全尺寸。返回去元数据、转正后的 JPEG |
| `BeginChatFile` | `conversation_id, membership_epoch:int64, client_msg_id, name, size:int64, digest` | `UploadStatus` | 群聊 PDF，文件名以 `.pdf` 结尾，1 字节至 8 MiB。传整文件摘要，保存 `upload_id, chunk_size, missing_parts` |
| `PutChatFilePart` | `conversation_id, membership_epoch:int64, upload_id, index:int32, data:bytes, digest` | `UploadStatus` | 从第 0 片开始，传原始分片的摘要。同片重传可复用，不同内容冲突 |
| `GetChatFileStatus` | `conversation_id, membership_epoch:int64, upload_id` | `UploadStatus` | 仅上传者查询。按 `missing_parts` 续传。查询不会重新启动检测 |
| `FinishChatFile` | `conversation_id, membership_epoch:int64, upload_id` | `UploadStatus` | 完整后校验并检测。缺片为 `VERSION_CONFLICT`。`scanning` 时退避后重试本命令 |
| `CancelChatFile` | `conversation_id, membership_epoch:int64, upload_id` | `UploadStatus` | 未绑定时取消。已发送的文件使用 `Recall` |
| `ListGroupFiles` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `GroupFiles` | 当前群按序号倒序返回 `files, next`。用 `message_id, seq` 定位原消息 |
| `ReadChatFilePart` | `conversation_id, membership_epoch:int64, message_id, index:int32` | `FilePart` | 每片复核来源权限。校验 `data, digest`，按 `has_more` 决定是否递增序号 |

`UploadStatus` 包含 `upload_id, state, expires_at`，图片另有 `width, height`，文件另有 `chunk_size, missing_parts`。上传后 1 小时内绑定，重试不续期。超时先查 `GetSendResult`，同一意图保留原编号。只有确认未提交且上传已失效时才换编号重传。

**文件状态**　`uploading → scanning → ready → bound`。检测不可用或超时保持隔离。`cancelled / rejected / expired / revoked` 时停止发送。每片 512 KiB，末片按剩余长度。`digest` 为原始字节的 SHA-256 小写十六进制，`data` 为 Base64。下载后复核整文件大小和摘要。上传、续传、列表、翻页及下载都要传目标群和自己的当前代次，失权即停止。见[文件兼容范围与恢复](qb-media-api.md#qb13-群聊-pdf)。

### 群消息讨论串

首条讨论用同步 `SendMessage`，令 `thread_root_id` 和 `reply_to` 都等于根消息编号。后续保留根编号，`reply_to` 改为直接父消息。省略根编号只产生普通引用。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ListThread` | `conversation_id, membership_epoch:int64, anchor_message_id, cursor?, limit?:int32` | `ThreadPage` | 从根或可见答复进入。返回 `root, replies, next, can_reply`，答复按主线序号升序。根失效后从答复进入可见空根且不能追加 |

主线与讨论页按同一个 `message_id` 合并。仅对实际展示的序号调用 `ReportViewed`，不要把讨论的最大序号当作已下载或已读上界。[讨论订阅](#讨论订阅)使用根编号。

### 补拉与历史

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PullTimeline` | `conversation_id, membership_epoch?:int64, after_seq?:int64, through_seq?:int64, limit?:int32` | `Timeline` | 按事件序号升序扫描 `(after_seq, through_seq]`。起点默认 `"0"`，不支持 `before_seq`、搜索或时间过滤 |
| `GetHistory` | `conversation_id, membership_epoch?:int64, before_seq?:int64, through_seq?:int64, limit?:int32, from_time?:int64, to_time?:int64` | `Timeline` | 按原消息序号向前翻历史，每页按序号升序展示。`before_seq` 为不包含的上界。不传 `after_seq` 或 `query` |
| `SearchHistory` | `conversation_id, membership_epoch?:int64, query, before_seq?:int64, through_seq?:int64, limit?:int32, from_time?:int64, to_time?:int64` | `Timeline` | 在会话范围内按正文区分大小写匹配子串，空页仍需检查 `has_more`，`query` 为 1～128 字符，不返回已撤回内容 |

```text
Timeline {
  messages:Item[], events:EventRef[], through_seq:int64, scanned_through:int64,
  next_before:int64, has_more:bool, membership_epoch:int64
}
EventRef { seq:int64, kind, message_id }
Item {
  message_id, seq:int64, sender_id, server_time:int64, type, text, reply_to,
  mention_ids:string[], recalled:bool, reactions:map<string,int32>, my_reaction,
  reaction_version:int64, state_seq:int64, reply_preview, reply_unavailable:bool,
  client_msg_id, mentioned_me:bool, reply_retryable:bool, activity:ActivityCard,
  thread_root_id, width:int32, height:int32, file_name, file_size:int64, meetup_id
}
ActivityCard { activity_id, version:int64 }
```

- `through_seq` 省略或为 `"0"` 时取当前会话头。必须满足 `0 ≤ after_seq ≤ through_seq ≤ head.seq`。固定本轮响应的 `through_seq` 直到翻完。这个边界限定扫描范围。返回的是消息当前状态，`state_seq` 可能大于本轮上界。
- **正向补拉**以 `scanned_through` 为下一次 `after_seq`。`events[].kind` 为 `message`、`reaction` 或 `recall`。多个事件可能指向同一个 `message_id`，`messages` 按原消息序号返回目标当前的状态，不要按两个数组的下标配对。
- **历史和搜索**初次省略 `before_seq`。序号和时间都要非负，超过 `through_seq + 1` 的 `before_seq` 按 `through_seq + 1` 处理。当 `has_more=true` 时，取 `next_before` 作为新 `before_seq`，保留上界、时间和关键字。`from_time`、`to_time` 对原发送时间做闭区间筛选，单端省略或 `"0"` 表示该端不限制。过滤后可出现空页，仍看 `has_more`。历史页的 `events` 为空，不能用它推进增量进度。
- `Item.seq` 为消息原序号，`state_seq` 为最近一次状态变化的序号。按 `message_id` 合并并拒绝较旧状态。只有本人发出的消息才带非空 `client_msg_id`。`mentioned_me` 还考虑入群边界、发送者和联系限制，直接使用服务端计算结果。
- `reply_preview` 最多 120 字符。`reply_retryable=true` 表示引用暂时无法加载，`reply_unavailable=true` 表示原文不可展示。撤回或个人删除后同步清理本地引用预览。`recalled=true` 时仅显示撤回占位。
- `type` 还可能为 `greeting`、`activity` 或 `meetup`。约见卡用 `meetup_id` 调用 `GetMeetup`，当前私聊授权和卡片可见性均须有效。活动卡只含发布时的引用和版本，按 `activity.activity_id` 加当前群身份调用 `GetActivity` 读取最新详情。撤回卡片不会取消活动。

### 撤回与回应

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `Recall` | `conversation_id, membership_epoch?:int64, message_id, operation_id` | `MutationResult` | 仅发送者，默认 2 分钟内。保留占位，移除正文及回应。无需版本，不传 `emoji` |
| `SetReaction` | `conversation_id, membership_epoch?:int64, message_id, operation_id, emoji, expected_version:int64` | `MutationResult` | 每人每条消息一个回应。传支持的单个表情替换，显式传 `""` 取消。版本取本人的 `Item.reaction_version`，首次为 `"0"` |

```text
MutationResult { seq:int64, emoji, version:int64, reactions:map<string,int32> }
```

`seq` 为本次撤回或回应产生的事件序号。回应结果中的 `emoji`、`version` 属于当前用户，`reactions` 按表情统计总人数。取消后仍保留递增的个人版本。迟到的旧应答不得覆盖更新的状态。招呼待处理时不能通过撤回或回应改变内容。

## 会话与个人变更

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `SyncOverview` | `cursor?, limit?:int32` | `Overview` | 返回本页会话及读取前的个人 `revision`。按会话 ID 扫描，回传服务端 `next` 续页 |
| `PullChanges` | `after_revision?:int64, limit?:int32` | `Changes` | 默认从 `"0"` 开始，按个人版本递增读取。`after_revision` 不能为负数或超过服务端版本 |
| `DeleteForMe` | `conversation_id, membership_epoch?:int64, message_id, operation_id` | `Change` | 本人全设备隐藏，也可隐藏已撤回占位。退群重入仍生效，保留他人的消息和已有阅读事实 |
| `SetConversation` | `conversation_id, membership_epoch?:int64, operation_id, pinned:bool, muted:bool, hidden:bool` | `Change` | 同时覆盖置顶、免打扰和隐藏。省略布尔值会写为 `false`。隐藏会话保留历史，免打扰保留提示及未读数 |
| `ClearBadge` | `conversation_id, membership_epoch?:int64, operation_id, through_seq:int64` | `Change` | 清角标到指定事件序号，范围 `0…head.seq`。服务端取新旧较大值，不产生阅读记录 |

```text
Overview { revision:int64, conversations:OverviewItem[], next }
OverviewItem {
  grant:Grant, head:Head, unread:int64, pinned:bool, muted:bool, hidden:bool,
  cleared_through:int64, last:Item, preview_retryable:bool
}
Grant {
  conversation_id, membership_epoch:int64, joined_at_seq:int64, peer_id, name,
  can_send:bool, member_version:int64, pending:bool, role, direct_generation:int64
}
Head { conversation_id, seq:int64, updated_at:int64, min_after_seq:int64 }
Changes { revision:int64, changes:Change[], has_more:bool }
Change {
  revision:int64, kind, conversation_id, message_id, through_seq:int64,
  membership_epoch:int64, pinned:bool, muted:bool, hidden:bool, viewed:Span[]
}
Span { start:int64, end:int64 }
```

- `grant` 表示当前访问权，`can_send` 指示能否发言。单聊的 `peer_id` 是对方 ID，`pending` 表示招呼待处理，`member_version` 取关系版本，`direct_generation` 标识私聊授权代次。重新授权后不要沿用旧约见卡。群聊使用 `name`、`role`、`membership_epoch`、`joined_at_seq` 和群版本 `member_version`。`joined_at_seq` 是入群时的未读与提及边界，当前成员可以查阅入群前的可见历史。
- `head.seq` 是会话事件上界，`head.min_after_seq` 是可增量补拉的最小起点。`last` 为摘要，可能为 `null`，文字最多 100 字符，不含完整回应或提及信息。`preview_retryable=true` 时稍后重读。会话按 ID 选页，页内置顶优先、再按 `last.server_time` 倒序。合并多页后重新排序。
- `unread` 统计在 `max(joined_at_seq, cleared_through)` 之后、由他人发送、当前可见且未撤回和未实际读过的消息。清角标、真实已读、设备下载进度分别维护。
- `Change.kind` 为 `delete`、`settings`、`clear` 时分别应用个人隐藏、会话设置、角标进度。`receipt.changed` 携带 `viewed` 阅读区间，按身份合并。`contact.changed`、`member.changed`、`profile.changed` 用于触发重查。`later.changed` 刷新本人清单，`thread.preference_changed` 刷新该群当前讨论的订阅。关系和阅读投影可延迟，`conversation_id` 也可能为空。其他业务模块独立查询。
- `Changes.revision` 为本次服务端上界。先应用并保存 `changes`，再以**最后一条** `changes[].revision` 为新的 `after_revision` 续拉，直到 `has_more=false`。空页保留已有进度。某次写入响应中的 `Change.revision` 也不能跳过未拉到的个人变更。

### 稍后处理

仅本人可查。支持已提交的文字、表情、图片和 PDF。清单不存正文，查看和定位不会补记已读，也不会新增助手待回应。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `SaveForLater` | `operation_id, conversation_id, membership_epoch?:int64, message_id, remind_at?:int64` | `LaterItem` | 相同账号、会话、身份、消息只保留一项。重复保存不改提醒，返回 `item_id, state, version` 等 |
| `ListLaterItems` | `state?, cursor?, limit?:int32` | `LaterItems` | `pending` 或 `done`，省略时查全部未移除项。返回 `items, next`，已触发提醒的待办优先 |
| `LocateLaterItem` | `item_id` | `LaterItem` | 重新复核来源，按返回的 `conversation_id, membership_epoch, message_id, seq` 定位。失效项清除旧跳转信息 |
| `SetLaterItem` | `item_id, action, expected_version:int64, operation_id, remind_at?:int64` | `LaterItem` | `complete / reopen` 均清空提醒。待办用 `remind` 传未来时间或 0 清除。`remove` 移除，失效项仅能移除 |

`LaterItem` 另有 `saved_at, remind_at`。到期通知为 `later_reminder`，按 `later_item_id` 重新定位，遇到 `unavailable` 时不回显旧内容。

### 讨论订阅

`root_mid` 使用同群根消息编号，不能传子回复的编号。订阅仅在当前入群代次内有效。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetThreadPreference` | `conversation_id, membership_epoch:int64, root_mid` | `ThreadPreference` | 返回 `mode, version`。重入后重新查默认设置 |
| `SetThreadPreference` | `conversation_id, membership_epoch:int64, root_mid, operation_id, expected_version:int64, mode` | `ThreadPreference` | 首次版本为 0，模式为 `default / subscribed / muted`。静音只关闭讨论订阅提醒，不清主线未读，也不关闭普通提及 |

## 阅读回执

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ReportViewed` | `conversation_id, membership_epoch?:int64, message_ids:string[]` | `Viewed` | 一次上报 1～100 个实际展示过的消息编号，先检查数量再去重。必须都可见且未撤回，返回本次上报的区间及阅读版本 |
| `GetReadState` | `conversation_id, membership_epoch?:int64, after_start_seq?:int64, version?:int64` | `Viewed` | 读取本人当前身份的已读区间。首屏省略两个续页参数，后续须成对传入 |
| `GetReaders` | `conversation_id, membership_epoch?:int64, message_id, cursor?, limit?:int32, include_profiles?:bool` | `Readers` | 查询可见消息的读者，排除作者。`include_profiles=true` 时按当前访问权补本页资料 |

```text
Viewed { version:int64, ranges:Span[], next_start_seq:int64 }
Readers {
  seq:int64, member_version:int64, count:int32, readers:string[], next,
  profiles:Profile[], profiles_retryable:bool
}
```

- `Span` 是闭区间 `[start, end]`。连续的已读消息会合并，未看的中间消息保留空隙。`ReportViewed` 重复上报安全。`GetReadState` 按起点升序，每页最多 32,768 段。`next_start_seq="0"` 表示结束，否则原样回传 `version`，并用 `next_start_seq` 填 `after_start_seq`。版本冲突时重新从首页读取。
- `GetReaders.count` 是快照总人数，`readers` 只有本页用户 ID。群聊只计入仍在群中且当前身份已读的用户。发起读取时可以查入群前的可见消息。翻页校验可见性和成员版本，跨页快照默认保留 2 分钟。`READERS_CHANGED` 时连同旧人数一起丢弃并从首页重读。群聊读者页面需主动刷新。
- `profiles` 按 `user_id` 关联读者，可能缺少不可用账号。网关只查询本页，额外等待最多 1 秒。`profiles_retryable=true` 表示本页资料查询临时失败，人数与名单仍有效。资料结构见[资料与头像](#资料与头像)。

## 多端同步流程

1. **连接并缓冲提示。** 登录后打开 WS，收到 `sync.required` 开始同步。没有 WS 时可用 HTTP 定期核对，回前台或重连也要补拉。
2. **取全量会话。** 分页读取 `SyncOverview`，新设备保存第一页的 `revision` 作为个人增量起点，已有设备沿用本机之前的进度。整轮读取完成才据此清理失权会话。有新身份时隔离旧请求、旧阅读记录与旧会话设置。
3. **追赶个人和会话两条进度。** 按 `PullChanges` 回放个人变更。每个会话按账号、设备、会话、成员代次独立保存下载位置。以 `head.seq` 或缓冲提示中的更大序号为目标，每个会话同时只做一次补拉。把可见内容与 `scanned_through` 一起落盘，成功后才推进。个人删除优先于迟到的旧页面。
4. **遇到事件缺口。** 若本地位置小于 `min_after_seq` 或收到 `SNAPSHOT_REQUIRED`，废弃该会话不完整的本地快照。用 `GetHistory` 首页确定 `through_seq`，固定上界翻完可见历史，成功重建后从该上界继续增量拉取。读取失败时保留原进度。
5. **合并缓冲提示并复核。** 若期间上界提高则开始下一轮。真实展示后再调用 `ReportViewed`。其他设备已读只更新阅读状态，不推进本机下载位置。定期重查会话头及个人版本可修复漏掉的最后一条提示。

举例，本机已经持久化到 40，目标为 43，消息 42 此前已被本人隐藏。第一条请求最多扫描两个事件。

```json
{
  "protocol_version": 1,
  "request_id": "sync-01",
  "operation": "PullTimeline",
  "payload": {
    "conversation_id": "g-demo",
    "membership_epoch": "4",
    "after_seq": "40",
    "through_seq": "43",
    "limit": 2
  }
}
```

下面是该页的完整响应。服务端扫描了 41 和 42，过滤掉本人隐藏的 42，因此只返回一条消息和一条事件。

```json
{
  "protocol_version": 1,
  "request_id": "sync-01",
  "trace_id": "324609ccdec5432a8c0021d9ed27611a",
  "operation": "PullTimeline",
  "code": "OK",
  "payload": {
    "messages": [
      {
        "message_id": "m-41",
        "seq": "41",
        "sender_id": "u-friend",
        "server_time": "1797659400000",
        "type": "text",
        "text": "南门见",
        "reply_to": "",
        "mention_ids": [],
        "recalled": false,
        "reactions": {},
        "my_reaction": "",
        "reaction_version": "0",
        "state_seq": "41",
        "reply_preview": "",
        "reply_unavailable": false,
        "client_msg_id": "",
        "mentioned_me": false,
        "reply_retryable": false,
        "activity": null
      }
    ],
    "events": [{"seq": "41", "kind": "message", "message_id": "m-41"}],
    "through_seq": "43",
    "scanned_through": "42",
    "next_before": "0",
    "has_more": true,
    "membership_epoch": "4"
  }
}
```

第一页落盘后，第二页传 `after_seq="42", through_seq="43"`。实际看到 41 和 43 时，仅上报这两条的 `message_id`。

## 生活空间与通知

### 空间 AI授权

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetSpaceAI` | `{}` | `SpaceAI` | 读取本人公开帖子和评论共用的 `enabled, version, notice`，默认关闭 |
| `SetSpaceAI` | `operation_id, enabled:bool, expected_version:int64` | `SpaceAI` | 作者本人修改。首次版本为 `"0"`。仅适用于[评论摘要与招呼](#表达与生活空间)，与群设置独立 |

### 动态与互动

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreatePost` | `operation_id, visibility, text?, image?:Avatar, repost_id?, mention_ids?:string[]` | `Post` | 文字、图片和转发目标至少有一项。创建不传 `post_id`、`expected_version`、`remove_image` |
| `UpdatePost` | `post_id, expected_version:int64, operation_id, visibility, text?, mention_ids?:string[], image?:Avatar, remove_image?:bool` | `Post` | 仅作者。整体替换文字、范围与提及。省略图片保留旧图，传新图覆盖，`remove_image=true` 删除，与新图互斥。禁止传转发目标 |
| `DeletePost` | `post_id, expected_version:int64, operation_id` | `Empty` | 仅作者可删除，`expected_version` 取 `Post.version` |
| `GetPost` | `post_id` | `Post` | 获取当前可见详情及本人点赞、收藏状态，不可见或已删除通常返回 `NOT_FOUND` |
| `GetPostImage` | `post_id` | `Avatar` | 按帖子 ID 读取当前图片，返回 [Avatar](#资料与头像)。取原帖图片用 `original.post_id` |
| `ListPosts` | `feed?, author_id?, cursor?, limit?:int32` | `Posts` | `public` 公开广场（默认）、`friends` 好友和本人、`author` 指定作者、`favorites` 本人收藏、`following` 关注作者的公开原创、`recommended` 推荐。仅 `author` 模式须传 `author_id`，其他模式省略 |
| `SearchPosts` | `query, cursor?, limit?:int32, from_time?:int64, to_time?:int64` | `Posts` | 公开原创帖的当前正文，按发布时间和 ID 倒序。1～128 字符，区分大小写。起止毫秒均包含 |
| `RecordRecommendationFeedback` | `post_id, action, operation_id` | `Empty` | `impression` 实际曝光、`open` 打开、`not_interested` 不感兴趣、`undo_not_interested` 撤销。仅可对其他人的可见公开原创帖提交 |
| `SetPostLike` | `post_id, enabled:bool, operation_id` | `Post` | `true` 点赞，`false` 取消，返回更新后的视图 |
| `SetFavorite` | `post_id, enabled:bool, operation_id` | `Post` | `true` 收藏，`false` 取消。失去可见性后仍可取消 |

```text
Post {
  post_id, author_id, text, visibility, created_at:int64, updated_at:int64, version:int64,
  repost_id, original:Post, liked:bool, favorited:bool, like_count:int64,
  comment_count:int64, unavailable:bool, mention_ids:string[], has_image:bool,
  reason_code, recruitment:bool
}
Posts { posts:Post[], next, mode, policy_version:int64 }
```

- `visibility` 必填，取 `public`（公开）、`friends`（好友和本人）或 `private`（仅本人）。仅获单聊授权的用户无法查看好友限定的动态。正文最多 4096 字符，`image` 依照[图片规则](#资料与头像)传 `{data, content_type}`。编辑后仍需保留文字、图片或已有转发目标之一。
- `repost_id` 指向直接转发目标，`original` 指向最初原帖。最多转发 8 层，每次读取都要满足沿途所有帖子的可见性。不可见收藏只显示 `post_id` 和 `favorited=true, unavailable=true` 等占位信息。
- 推荐流从其他人的公开原创帖中选取。`mode="recommended"` 的游标与账号、推荐设置版本绑定，15 分钟后失效，收到 `INVALID_ARGUMENT` 时刷新首屏。`mode="latest"` 为单页时间流，首次加载降级时显示。其他列表的 `mode` 为空。详情见[生活空间接口](modules.md#生活空间)。
- 普通动态按发布时间、ID 倒序，收藏按收藏时间、ID 倒序。权限过滤可能产生空页。帖子及评论的 `mention_ids` 最多 20 个，账号须可用且联系未受限。提及本身不会授予阅读权限。

### 关注与推荐偏好

`ListPosts(feed=following)` 只取关注作者当前可见的公开原创，不传 `author_id`。关注不会增加私聊、好友资料或好友帖权限。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetAuthorFollow` | `user_id` | `Follow` | 查询本人对指定作者的 `state, version`。注意读取用 `user_id`，写入用 `author_id` |
| `SetAuthorFollow` | `author_id, enabled:bool, expected_version:int64, operation_id` | `Follow` | 关注或取消，首次版本 0。拉黑解除后不恢复原关注 |
| `ListFollows` | `direction?, cursor?, limit?:int32` | `Follows` | `following`（默认）、`followers` 或 `removed`，返回 `items, next`。每项含 `user_id, state, version` |
| `ManageFollower` | `follower_id, action, expected_version:int64, operation_id` | `Follow` | 作者用 `remove` 移除读者，用 `allow` 解除限制。解除后由读者重新关注 |
| `ListRecommendationPreferences` | `cursor?, limit?:int32` | `RankingPolicy` | 本人读取 `reduced_authors, version, next`。写操作使用偏好版本 |
| `SetAuthorReduction` | `author_id, enabled:bool, operation_id, expected_version:int64` | `RankingPolicy` | 首次版本 0。开启时该作者在单个推荐快照或降级页最多保留一帖。不改变关注状态 |
| `ResetRankingPreferences` | `operation_id, expected_version:int64` | `RankingPolicy` | 清除作者降频并重置个性化信号。原有赞、收藏、关注、屏蔽及单帖不感兴趣保持 |

推荐页按 `policy_version` 丢弃迟到的旧响应。`reason_code` 可能为 `recent / popular / author_interaction / explore`，降级时为 `latest`。关注集合或偏好变化后分别从对应首屏重取，不能把旧游标接到新结果后。

### 公开招募

仅群主能创建、发布、关闭招募。`public_fields` 传 `topic, area, time_period, openings:int32`，取值见[公开字段清单](qb-group-api.md#qb16-公开招募)。不能复制群号、精确地址或名单。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PrepareRecruitment` | `conversation_id, membership_epoch:int64, activity_id, public_fields:RecruitmentFields, deadline:int64, operation_id` | `RecruitmentManagement` | 活动未开始且有效，截止不晚于开始和报名截止。返回 `draft_id, version, public_text, history_notice` |
| `PublishRecruitment` | `conversation_id, membership_epoch:int64, draft_id, version:int64, acknowledge_history:bool, operation_id` | `RecruitmentManagement` | 阅读历史披露后传 `acknowledge_history=true`。正式发布返回 `post_id, recruitment_id, version` |
| `GetRecruitment` | `post_id` | `Recruitment` | `Post.recruitment=true` 时按帖子取 `public_fields, deadline, history_notice, my_state`。符合资格才附 `entry_ref, source_version, ref_expires_at` |
| `CloseRecruitment` | `conversation_id, membership_epoch:int64, recruitment_id, version:int64, operation_id` | `RecruitmentManagement` | 用招募版本关闭申请入口，保留原帖 |

浏览和申请使用[来源申请流程](#入群链接与来源申请)。公开预览不返回群号和活动编号，帖子标记也不能证明申请入口仍生效。

### 相册导出到空间

只有原发送者能导出自己的[活动相册](#活动相册)照片。导出须重新确认权利和可见范围。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PrepareAlbumPost` | `conversation_id, membership_epoch:int64, activity_id, photo_id, rights_confirmed:bool, operation_id` | `AlbumDraft` | 传 `rights_confirmed=true`。仅生成本人草稿 `draft_id, version, expires_at`，15 分钟内有效 |
| `PublishAlbumPost` | `draft_id, expected_version:int64, visibility, text?, operation_id` | `Post` | 显式选择 `private / friends / public`。发布前重新验证来源及成员代次，同一草稿最多生成一帖 |

未发布草稿随来源失效。发布后按独立空间帖管理，普通撤回聊天原图不会自动删除已发布副本。

### 评论与回复

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateComment` | `post_id, operation_id, text, parent_comment_id?, mention_ids?:string[]` | `Comment` | 正文 1～2000 字符。省略父评论为顶层，回复时传同一帖子下的父评论 ID |
| `ListComments` | `post_id, root_comment_id?, cursor?, limit?:int32` | `Comments` | 省略根评论 ID 查询顶层。传顶层 ID 查询该讨论串下所有层级回复，按时间、ID 正序 |
| `DeleteComment` | `post_id, comment_id, operation_id` | `Empty` | 评论作者或帖主可删除，保留讨论串占位 |

```text
Comment {
  comment_id, post_id, author_id, text, created_at:int64, root_comment_id,
  parent_comment_id, reply_to_user_id, deleted:bool, mention_ids:string[]
}
Comments { comments:Comment[], next }
```

顶层评论的 `root_comment_id` 等于自身 ID。回复的 `parent_comment_id` 指向直接父评论，`reply_to_user_id` 指向回复对象。遇 `deleted=true` 按不可展示的占位处理，清除已缓存的正文、作者和提及。

### 站内通知与举报

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ListNotifications` | `cursor?, limit?:int32, unread_only?:bool` | `Notifications` | 按时间、编号倒序列出本人的站内通知。`unread_only=true` 只查未读 |
| `MarkNotificationsRead` | `notification_ids:string[]` | `Empty` | 1～100 个通知 ID，重复标记安全，仅影响本人的通知 |
| `SetNotificationMute` | `user_id, muted:bool, operation_id` | `Empty` | 按互动发起人静音或解除，不能指定本人。静音期间已有相关通知隐藏 |
| `ListNotificationMutes` | `{}` | `IDs` | 返回本人静音的用户 ID 列表 |
| `ReportContent` | `post_id, operation_id, reason, comment_id?` | `ReportStatus` | 举报可见的他人帖子或评论。理由 1～500 字符，举报评论时另传其 ID。同一人对同一版本的目标只建一单 |
| `ListMyReports` | `cursor?, limit?:int32` | `ReportList` | 按举报时间、编号倒序，含[招呼举报](#联系人与单聊)。只传分页字段 |

```text
Notification {
  notification_id, kind, actor_id, post_id, comment_id, schedule_id, report_id,
  created_at:int64, read:bool, unavailable:bool, version:int64, application_id,
  conversation_id, message_id, membership_epoch:int64, later_item_id, offer_id, expires_at:int64
}
Notifications { notifications:Notification[], next }
IDs { user_ids:string[] }
ReportStatus {
  report_id, target_type, target_id, reported_at:int64, status, result_reason,
  resolved_at:int64
}
ReportList { reports:ReportStatus[], next }
```

`Notification.kind` 决定打开方式。若 `unavailable=true`，只展示占位，不再使用旧引用。部分跨模块通知异步到达，打开后按当前权限重新查详情。

| kind | 引用与处理 |
| --- | --- |
| `like`、`comment`、`reply`、`mention`、`repost` | `post_id`，可能含 `comment_id`。从 `GetPost` 和 `ListComments` 读取 |
| `friend_request` | `actor_id` 和 `application_id`。用 `GetContact` 核对当前申请 |
| `activity_updated`、`activity_rescheduled`、`activity_cancelled`、`reminder` | `schedule_id`。用 `GetSchedule` 读取本人安排，按最新状态展示 |
| `seat_offer` | `conversation_id, membership_epoch:int64, schedule_id`（活动编号）、`offer_id`、`expires_at`。用 `GetActivity` 复查轮次、截止和邀请 |
| `announcement_ack` | 用 `conversation_id` 和本机当前群身份读取 `GetAnnouncementAck`。标为已读不会代为确认 |
| `later_reminder` | 使用 `later_item_id` 重新 `LocateLaterItem` |
| `thread_reply` | 用群身份和 `message_id` 作为 `anchor_message_id` 打开 `ListThread` |
| `report_resolved` | `report_id`。用 `ListMyReports` 对照处理结果 |

举报目标 `target_type` 为 `post`、`comment` 或 `greeting`。`status` 为 `pending`（待处理）、`upheld`（成立）或 `dismissed`（未成立）。处理后读取 `result_reason` 和 `resolved_at`。审核操作不走客户端网关。

## 日程与群活动

### 日历对象

```text
Appointment { title, start_time:int64, end_time:int64, time_zone, location, description }
Preferences { remind:bool, minutes_before:int32, note }
Schedule {
  schedule_id, appointment:Appointment, preferences:Preferences, organizer_id,
  conversation_id, version:int64, status, joined:bool, participation_version:int64,
  reminder_time:int64, previous_start:int64, previous_end:int64, card_message_id,
  membership_epoch:int64, conflict_ids:string[], publish_error,
  capacity:int32, signup_deadline:int64, round:int64, joined_count:int32,
  reserved_count:int32, waiting_count:int32, my_queue, queue_version:int64,
  ahead:int32, offer_id, expires_at:int64, enable_feedback:bool,
  series_id, ordinal:int32, single_override:bool
}
ScheduleResult { schedule:Schedule, conflicts:Schedule[], needs_confirmation:bool }
Schedules { schedules:Schedule[], next }
```

| 对象或字段 | 规则 |
| --- | --- |
| `appointment` | 必填 `title`、`start_time`、`end_time`、`time_zone`。标题 1～120 字符，`location` 最多 300、`description` 最多 2000，后两项可省略 |
| 时间与时区 | `0 < start_time < end_time ≤ 253402300799999`。时间传绝对毫秒值，时区使用可识别的 IANA 名称，如 `Asia/Shanghai`，最长 128 字节，不能用 `Local` |
| `preferences` | 本人的私有偏好。字段均可省略，`note` 最多 2000 字符，`remind` 默认 `false`，`minutes_before` 为 0～43200 的整数。关闭提醒时提前量必须为 0 |
| `Schedule.version` | 日程或活动版本，用于 `expected_version`。`participation_version` 是本人的参与版本，修改活动偏好或退出时另传 |
| `Schedule.reminder_time` | 下一次站内提醒的毫秒时间，`"0"` 表示没有待发提醒。实际通知从 `ListNotifications` 读取 |
| `ScheduleResult` | `needs_confirmation=true` 时未写入，`schedule` 可为 `null`。`conflicts` 最多 100 项。成功保留冲突后仍可能有 `conflicts`，以确认标记和实际日程为准 |

### 个人安排

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateSchedule` | `operation_id, appointment:Appointment, preferences?:Preferences, allow_conflicts?:bool` | `ScheduleResult` | 新建个人日程，不传 `schedule_id` 或版本 |
| `UpdateSchedule` | `schedule_id, expected_version:int64, operation_id, appointment:Appointment, preferences?:Preferences, allow_conflicts?:bool` | `ScheduleResult` | 修改本人有效的个人日程，完整替换安排和偏好，省略偏好会清空旧设置 |
| `DeleteSchedule` | `schedule_id, expected_version:int64, operation_id` | `Empty` | 删除本人个人日程及提醒。群活动用退出或取消 |
| `GetSchedule` | `schedule_id` | `Schedule` | 读取本人日程或本人已加入且仍有权限的活动 |
| `ListSchedules` | `from_time:int64, to_time:int64, exclude_id?, cursor?, limit?:int32` | `Schedules` | 返回与窗口重叠的本人有效安排，按开始时间和 ID 正序。每条 `conflict_ids` 最多列出 100 个重叠安排，可跨页 |
| `CheckScheduleConflicts` | `from_time:int64, to_time:int64, exclude_id?, cursor?, limit?:int32` | `Schedules` | 返回与拟安排区间冲突的日程列表，不额外计算各项之间的 `conflict_ids` |

查询窗口为 `[from_time, to_time)`，满足 `0 ≤ from_time < to_time`。仅起止相接不算冲突。编辑时 `exclude_id` 可排除原安排。`CreateSchedule`、`UpdateSchedule`、`JoinActivity` 默认检查冲突。收到 `needs_confirmation=true` 先展示冲突，用户同意后可复用该预览的 `operation_id`，保留其他参数，改为 `allow_conflicts=true` 再提交。冲突预览不占用该编号。

```json
{
  "protocol_version": 1,
  "request_id": "schedule-01",
  "operation": "CreateSchedule",
  "payload": {
    "operation_id": "park-01",
    "appointment": {
      "title": "公园散步",
      "start_time": "1893459600000",
      "end_time": "1893463200000",
      "time_zone": "Asia/Shanghai",
      "location": "南门"
    },
    "preferences": {"remind": true, "minutes_before": 30},
    "allow_conflicts": false
  }
}
```

### 双人约见卡

仅已有发送权的单聊双方可用。服务端发送卡片，客户端从 `Item.meetup_id` 获取详情。关闭再重开私聊、撤回或本人隐藏后不能用旧卡新增日程，已保存的个人副本独立保留。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateMeetup` | `operation_id, conversation_id, title, deadline:int64, slots:MeetupSlot[]` | `Meetup` | 标题 1～120 字。2～5 个 `{start_time,end_time,time_zone}`，起点各异，选择截止在现在与最早起点之间 |
| `GetMeetup` | `meetup_id` | `Meetup` | 返回 `status, version, slots, initiator_id, card_message_id, selected_slot, my_schedule_id` 等。仅本人能看到自己的保存结果 |
| `ChooseMeetup` | `meetup_id, expected_version:int64, operation_id, slot_id?:int32, decline?:bool` | `Meetup` | 仅接收方。选择传从 1 开始的 `slot_id`，拒绝传 `decline=true` 并省略时段 |
| `CancelMeetup` | `meetup_id, expected_version:int64, operation_id` | `Meetup` | 仅发起方可取消尚在 `open` 的约见 |
| `SaveMeetup` | `meetup_id, slot_id:int32, expected_version:int64, operation_id, preferences?:Preferences, allow_conflicts?:bool` | `ScheduleResult` | 选定后双方各自保存。只向本人展示冲突，确认后允许冲突再提交。同一人最多一份安排 |

`publishing` 时重新查卡片，`failed` 表示发布失败。只有 `open` 可选时段、拒绝或取消，对应 `selected / declined / cancelled`。超过选择截止或已选时段开始后显示 `expired`。

### 每周重复安排

仅本人可见。先预览，再以独立操作编号提交。单次与后续变更都必须明确范围，不能用无范围的单条日程写入来修改系列。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PreviewWeeklySeries` | `operation_id, appointment?:Appointment, preferences?:Preferences, count?:int32, until?, series_id?, occurrence_id?, expected_version?:int64, scope?, action?` | `WeeklySeries` | 新建传未来安排和 `count` 或 `until`。编辑、取消须指定系列、实例、系列版本、范围和动作 |
| `CommitWeeklySeries` | `operation_id, preview_id, expected_version:int64, allow_conflicts?:bool` | `WeeklySeries` | 新建版本 0，变更取系列版本。先核对冲突再传 `allow_conflicts=true`。过期或版本冲突重新预览 |
| `GetWeeklySeries` | `series_id` | `WeeklySeries` | 重读本人完整系列，`occurrences` 与 `local_times` 同序。`ordinal` 为原序号，`single_override` 标识单次例外 |

- 新建按原时区每周重复，`count` 为 1～52，`until` 为含当天的 `YYYY-MM-DD`，最多 52 场。展示当地时间时保留 UTC 偏移。
- 变更用所选 `schedule_id` 作为 `occurrence_id`，`scope=single / future`，`action=edit / cancel`。编辑传完整安排，取消不传安排或偏好。请审阅 `changed_ids` 和原有例外。
- `WeeklySeries` 含 `series_id, version, occurrences, local_times`。预览另看 `preview_id, expires_at, changed_ids, needs_confirmation`。预览不会写正式日历。

### 群活动

`activity_id` 取创建响应的 `schedule_id` 或消息中的 `activity.activity_id`。所有操作都带本次入群身份。`CreateActivity` 和 `UpdateActivity` 还要求有发言权。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CreateActivity` | `conversation_id, membership_epoch:int64, operation_id, appointment:Appointment, capacity?:int32, signup_deadline?:int64, enable_feedback?:bool` | `Schedule` | 创建并尝试在群中发布卡片，结束时间必须晚于当前时间。发起人也要主动加入才进入个人日历 |
| `GetActivity` | `conversation_id, membership_epoch:int64, activity_id` | `Schedule` | 读取当前版本、组织者、本人加入状态和偏好。未加入时 `preferences` 可为 `null` |
| `UpdateActivity` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, appointment:Appointment, signup_deadline?:int64` | `Schedule` | 传完整新安排。改期保留参与者偏好，返回 `previous_start` 和 `previous_end`，新冲突通过日历复查 |
| `CancelActivity` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id` | `Schedule` | 取消活动及提醒，不传 `appointment`。已撤回群卡片仍需独立取消活动 |
| `JoinActivity` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, preferences?:Preferences, allow_conflicts?:bool` | `ScheduleResult` | 仅可加入已发布且未结束的活动。重复加入保留原偏好 |
| `SetActivityPreferences` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, participation_version:int64, operation_id, preferences:Preferences` | `Schedule` | 已加入者替换个人备注、提醒，同时校验活动和参与版本 |
| `LeaveActivity` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, participation_version:int64, operation_id` | `Schedule` | 仅移除本人的参与和提醒，不传 `preferences` |

- `publishing` 表示卡片仍在发布，稍后查 `GetActivity`，不要另建一条。`failed` 时查看 `publish_error`。这两种状态只允许原组织者以原成员身份查询。`active` 表示已发布，`card_message_id` 指向卡片。`cancelled` 表示已取消。个人日程写入重放时还可能收到状态为 `deleted` 的占位。
- 活动更新或取消由原组织者以原成员身份执行。该身份已离群时，现群主可以接管。更新、取消、加入及修改偏好要求活动仍有效且未结束。退群重入后须以新身份重新加入。群解散时未结束的活动会取消。

### 群活动列表与复制

活动列表用于发现，展示席位和本人状态前用 `GetActivity` 重读。群号和成员代次始终取目标群与本人本次入群身份。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ListGroupActivities` | `conversation_id, membership_epoch:int64, filter?, cursor?, limit?:int32` | `Schedules` | 按开始时间正序查未结束活动。`all / organized / joined / available` 分别为全部、本人组织、已加入、未加入。未加入不保证有空位 |
| `ListManagedHistory` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `Schedules` | 按结束时间倒序查本人当前仍可管理且已成功发布的同群历史活动 |
| `GetActivityTemplate` | `conversation_id, membership_epoch:int64, activity_id` | `ActivityTemplate` | 原组织者读取 `source_id, source_version, title, location, description, duration_ms`，不复制参与关系 |
| `CopyActivity` | `conversation_id, membership_epoch:int64, operation_id, source_id, source_version:int64, appointment:Appointment, capacity?:int32, signup_deadline?:int64, enable_feedback?:bool` | `Schedule` | 另选未来时间并传完整安排。新场独立发布，报名、投票、提醒和队列不继承，发起人也须另行报名 |

### 名额与候补

创建活动或复制时，默认不限额。限额时同时传 `capacity`（1～2000）和 `signup_deadline`（晚于现在且不晚于开始）。截止前可修改期限，容量和 `enable_feedback` 创建后固定。`JoinActivity` 与草稿报名共用席位检查，`CAPACITY_FULL` 后由用户决定是否排队。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `SetWaitlist` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, enabled:bool, queue_version:int64` | `Schedule` | 入队传 `true` 和版本 0，退出或放弃预留传 `false` 和当前排队版本。返回最新活动详情 |
| `DecideSeatOffer` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, offer_id, round:int64, accept:bool, preferences?:Preferences, allow_conflicts?:bool` | `ScheduleResult` | 用当前邀请和轮次接受或拒绝。拒绝时不带偏好和冲突许可。接受遇冲突先展示，再显式确认 |

`GetActivity` 返回 `joined_count, reserved_count`，`waiting_count` 仅组织者可见。`my_queue` 为空、`waiting` 或 `offered`。在队时查 `queue_version, ahead`。出现 `offer_id, expires_at` 时先复核 `round` 再应答。预留最长 30 分钟且不超过报名截止，冲突确认期间仍计时。

### 自愿签到与反馈

限创建时已启用反馈的活动。`expected_version` 取活动版本，`round` 取当前轮次，`report_version` 取本人报告版本，首次为 0。改期后重新查询。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetActivityParticipationSummary` | `conversation_id, membership_epoch:int64, activity_id` | `ParticipationSummary` | 查 `version, round, phase, eligible, checked, answer, report_version`。阶段为 `upcoming / checkin / feedback / closed` |
| `SetActivityCheckin` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, round:int64, report_version:int64, operation_id, enabled:bool` | `ParticipationSummary` | 已报名者在开始时刻起至结束前自愿签到或撤销，无需定位 |
| `SetActivityFeedback` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, round:int64, report_version:int64, operation_id, answer` | `ParticipationSummary` | 结束后 48 小时内可改选 `yes / unsure / no`，传 `clear` 撤回，不要求此前已签到 |

组织者查看 `self_checkins` 和汇总。`suppressed=true` 时不要展示反馈人数或分布。窗口关闭后达到 5 份有效反馈才展示固定分布，不能据此列出个人答案。

### 筹备任务

活动 `expected_version` 与单项 `task_version` 分开。`ActivityTasks` 返回 `items, version, frozen, organizer`。每项含 `task_id, version, fields, state, claimant_id`，`fields` 为 `{title, description}`。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ListActivityTasks` | `conversation_id, membership_epoch:int64, activity_id` | `ActivityTasks` | 按清单顺序一次返回。并发认领冲突后重读本表 |
| `PublishActivityTasks` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, items:TaskDraft[], preview_id?` | `ActivityTasks` | 组织者发布 1～50 项，每场含撤项累计至多 100 项。使用 AI 候选时另传草稿编号 |
| `EditActivityTask` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, task_id, task_version:int64, fields:TaskDraft` | `ActivityTasks` | 组织者只能编辑空缺项。标题 1～120 字，可选说明最多 500 字 |
| `ChangeTaskState` | `conversation_id, membership_epoch:int64, activity_id, expected_version:int64, operation_id, task_id, task_version:int64, action` | `ActivityTasks` | `claim` 自愿认领，`release` 本人或组织者释放，`complete` 仅认领者完成，`remove` 仅组织者撤项 |

认领不会自动报名或写日历。关闭模型时仍可手工发布。[筹备任务草案](#筹备任务草案)需要用户明确选择内容后再发布。

### 活动相册

限同群已发布且未取消的活动，正常结束后仍可回看。加图前提示用户后来入群的成员也能按当前权限查看。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `AddAlbumPhoto` | `conversation_id, membership_epoch:int64, activity_id, message_id, operation_id` | `AlbumPhoto` | 仅本人发到同群的可见图片。按活动与消息去重，返回 `photo_id, author_id, message_id, added_at, version` |
| `ListAlbumPhotos` | `conversation_id, membership_epoch:int64, activity_id, cursor?, limit?:int32` | `AlbumPhotos` | 返回 `photos, next`，`unavailable=true` 时只显示占位并清除旧缩略图 |
| `GetAlbumImage` | `conversation_id, membership_epoch:int64, activity_id, photo_id, variant` | `Avatar` | `thumb / full`，按来源权限返回 JPEG。退群或撤回后停止使用旧缓存 |
| `RemoveAlbumPhoto` | `conversation_id, membership_epoch:int64, activity_id, photo_id, expected_version:int64, operation_id` | `Empty` | 贡献者或当前组织者按照片版本移除。保留聊天消息，同一活动不可重加该来源 |

相册只关联来源消息。另行发帖须走[相册导出到空间](#相册导出到空间)，不能由组织者代替其他作者发布。

### 活动草稿与约时间

用助手的[活动选段与时间解析](#活动选段与时间解析)生成草稿或候选约束，再调用下表命令核对、确认或投票。`PollQuery` 包含 `conversation_id, membership_epoch, poll_id`。所有时刻使用 Unix 毫秒，`time_zone` 使用 IANA 时区名。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetPlan` | `operation_id` | `PlanPreview` | 用创建草稿时的操作编号核对本人草稿、过期状态或确认结果 |
| `EditPlan` | `operation_id, expected_version:int64, appointment?:Appointment, preferences?:Preferences, changed_fields?:string[], activity_id?, object_version?:int64, slot_number?:int32, poll?:PollDraft, local_time?:TimeSlot` | `PlanPreview` | 交回当前草稿版本。变更活动时只应用明确勾选的字段，`object_version` 对应目标最新版本。编辑后重新展示预览 |
| `ConfirmPlan` | `operation_id, expected_version:int64, allow_conflicts?:bool, confirm_offset?:bool` | `PlanPreview` | 本人核对后提交。以 `status=confirmed` 为准。冲突、目标已变化或缺少字段时先处理再确认 |
| `CancelPlan` | `operation_id, expected_version:int64` | `Empty` | 放弃未确认草稿，已发布活动的取消使用 `CancelActivity` |
| `RecommendSchedule` | `operation_id, constraints:TimeConstraints, allow_calendar_read:bool, schedule_id?, expected_version?:int64, appointment?:Appointment, preferences?:Preferences` | `PlanPreview` | 已有安排传编号和版本，新安排传内容和偏好。本次明确授权后查询本人忙闲，最多给出 3 个空闲时段。仅限本人可编辑的个人安排。用 `EditPlan` 选择序号后确认 |
| `PreviewTimePoll` | `PollDraft` | `PlanPreview` | 可手填候选或按约束生成。手填时段无需模型。`ConfirmPlan` 返回 `poll_id` 后才发起征集 |
| `ListTimePolls` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `TimePolls` | 返回本人可见的 `polls, next` |
| `GetTimePoll` | `conversation_id, membership_epoch:int64, poll_id, time_zone?, check_my_availability?:bool` | `TimePoll` | 受邀者主动传 `true` 才查询本人忙闲。发起人可见汇总，无法查询他人日历 |
| `VoteTimePoll` | `poll:PollQuery, operation_id, expected_version:int64, slot_numbers?:int32[], none_available?:bool` | `TimePoll` | 版本取 `my_version`。多选覆盖旧票。空数组撤票，空数组加 `none_available=true` 表示都不行 |
| `ReinvitePollMember` | `poll:PollQuery, operation_id, invitee:PollInvite` | `TimePoll` | 发起人可在投票结束前按新入群身份重邀原受邀者，旧票不继承 |
| `CloseTimePoll` | `conversation_id, membership_epoch:int64, poll_id` | `TimePoll` | 发起人提前截止。到达截止时间后也停止收票 |
| `PlanPollActivity` | `poll:PollQuery, operation_id, slot_number:int32` | `PlanPreview` | 截止后由仍在群内的原发起人选定时段，再确认正式活动。投票不产生报名 |

`TimeConstraints` 包含 `time_zone, from_time, to_time, duration_minutes`。查询区间最多 14 天。可传 `weekdays`（周日为 0）、`earliest_start, latest_end, preferred_start`（本地午夜后的分钟数）。群内解析结果保留 `group_version`。

`PollDraft` 包含群身份、`operation_id, title, deadline, invitees, time_zone`。每个 `PollInvite` 带 `user_id, membership_epoch`。手填 `slots` 时提交 2～6 个不同的 `{start_time,end_time}`，或传 `constraints` 和可选的 `slot_count`。截止时间早于所有候选，时段在未来 14 天内。候选序号从 1 开始，`TimeSlot.local_start, local_end` 提供带实际偏移的展示时间。`TimePoll` 按顺序返回 `slots`、本人的 `my_slots, none_available, my_version` 和可选的 `my_busy`。仅发起人有 `summary`，其中 `counts` 对应每个候选，另有 `invited, responded, unanswered, none_available` 四项人数。

**核对草稿**

1. 未确认草稿有效期 10 分钟。本人可跨设备确认，创建草稿的登录退出或被撤销后草稿失效。按 `kind` 展示 `appointment`、`preferences`、`poll` 或 `slots`。`candidates` 带字段、原话和 `message_id`。`tentative` 表示提议。`inspect` 只展示已有活动，`join` 加入正式活动并跟随改期。
2. 检查 `missing`、`changed_fields`、`affected_participants`。目标已变化时 `status=stale`，对照 `original` 与 `latest` 后重新选择。遇夏令时重复时刻需展示 UTC 偏移，核对后传 `confirm_offset=true`。
3. 保存或加入遇冲突时，先向本人展示 `conflicts`。只有本人接受当前冲突后，才可带新版本和 `allow_conflicts=true` 再次确认。结果未知时用 `GetPlan` 核对或原样重试。`result_id` 指向唯一的业务结果。

字段全集见[日历草稿和投票协议](../internal/services/calendar/proto/planning.proto)与[助手选取协议](../internal/services/assistant/proto/planning.proto)。

## 助手与群补全

外部模型默认关闭，由服务端在[配置中心](modules.md#启用外部模型)启用并保管凭据。启用后，服务端默认提供只读工具并发、滚动摘要、历史查找、跨会话检索和行程重排，沿用个人与群各自的授权。普通命令一次返回完整结果。已登录的 WebSocket 连接调用流式命令时默认收到进度，无需额外请求字段。

- 个人问答与群聊中可能调用模型的命令包括 `AskAssistant`、`AskAssistantStream`、`CompleteGroup`、`SummarizeGroup`、`AskGroup`、`AskGroupStream`、`TranslateMessage`、`ListGroupRequests`。
- 日程与表达中可能调用模型的命令包括 `PreviewEvent`、`ParseTimeConstraints`、`PreviewActivityTasks`、`RewriteDraft`、`CheckPostPrivacy`、`SummarizeComments`、`DraftSpaceGreeting`。
- 查看历史、设置个人授权、明确要求遗忘、核对已有操作和手动约时间均可在模型关闭时使用。

### 活动选段与时间解析

个人时间偏好可以直接解析，引用群内容需复核当前群 AI 授权。选段返回的草稿在[活动草稿与约时间](#活动草稿与约时间)中继续处理。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PreviewEvent` | `conversation_id, membership_epoch:int64, operation_id, kind, message_ids:string[], time_zone?, activity_id?, preferences?:Preferences` | `PlanPreview` | `save` 选 1～5 条，`publish` 和 `change` 选 1～20 条。仅 `save` 可带个人提醒。仅 `change` 必传目标 `activity_id`。关联正式卡时可返回 `join` 或 `inspect` |
| `ParseTimeConstraints` | `text, time_zone, conversation_id?, membership_epoch?:int64` | `TimeConstraints` | 解析群投票须传群号和成员代次。最多 1000 字符。只解析偏好，`missing` 由本人补齐。群内解析要求 AI授权 |

### 筹备任务草案

仅活动组织者可选取同群 1～20 条当前可见的文字消息。需要有效群 AI 授权，模型调用可能超过普通命令超时。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `PreviewActivityTasks` | `operation_id, conversation_id, membership_epoch:int64, activity_id, expected_version:int64, message_ids:string[]` | `PlanPreview` | 返回私人草案 `kind=tasks`，`task_candidates` 至多 20 项。按预览 `operation_id` 用 `GetPlan` 重读或 `CancelPlan` 取消 |

用户选取并编辑条目后调用 `PublishActivityTasks`，用预览的 `operation_id` 填 `preview_id`，另生成发布用的 `operation_id`。`ConfirmPlan` 不发布筹备任务。群 AI 被关闭或来源已撤回时丢弃候选。

### 对话与记忆

**继续对话**　追问时沿用原 `thread_id`，为新问题生成新的 `operation_id`，`text` 只写本次问题。客户端无需先拉取历史，也不要在请求里附加 `messages` 或把旧问答拼进 `text`。调用 `GetAssistantHistory` 翻页只影响界面展示，不会改变模型本轮能看到的内容。

普通问答默认从本人同一线程最近 24 小时内选取最多 12 轮已完成问答，一问一答算一轮。通过授权检查的问答按时间从早到晚提供给模型。个人授权适用第 2 版用途说明时，服务端还可从同一时间范围内更早的 32 轮中选取最多 6 条合格的用户原话作为滚动摘要。每次模型请求默认上限 24 KiB，包含工具定义和结果。空间不足时按完整条目裁剪。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `GetPersonalAI` | `{}` | `PersonalAI` | 读取本人账号的个人 AI 授权。默认关闭，首次版本为 `"0"` |
| `SetPersonalAI` | `operation_id, enabled:bool, expected_version:int64, notice_version?:int32` | `PersonalAI` | `expected_version` 传最近读取的 `version`。从关闭切换到开启时，省略 `notice_version` 使用当前说明版本。原样重试返回当前设置，版本冲突时重新读取 |
| `StartAssistantThread` | `{}` | `AssistantThread` | 返回新 `thread_id`。首问成功后才出现在列表。切换时按线程归属处理迟到的旧回答 |
| `AskAssistant` | `thread_id, operation_id, text?, time_zone?, allow_calendar_read?:bool, reanswer_of?` | `AssistantTurn` | 新问题必填 1～4096 字符。时区默认 `Asia/Shanghai`，本轮日历忙闲授权默认 `false` |
| `ListAssistantThreads` | `cursor?, limit?:int32` | `AssistantThreads` | 按最近可见轮次时间倒序列出本人的线程，不传 `after_revision` |
| `GetAssistantHistory` | `thread_id`，加 `cursor?, limit?:int32` 或 `operation_id` | `AssistantHistory` | 本人已完成轮次，按创建时间倒序。按操作号查询时只返回原线程中对应的一轮，不带分页字段 |
| `ClearAssistantHistory` | `thread_id, operation_id` | `Empty` | 清空线程历史和未完成草稿，使在途生成失效，移除本线程贡献的偏好来源。确认提交中可返回 `AI_BUSY`。已创建日程和已确认结果编号保留 |

```text
PersonalAI { enabled:bool, version:int64, usage_notice, notice_version:int32, accepted_notice_version:int32 }
AssistantTurn {
  thread_id, operation_id, question, answer, created_at:int64, expires_at:int64,
  action:AssistantAction, tools:string[]
}
AssistantHistory { turns:AssistantTurn[], next }
AssistantThreads { threads:AssistantThread[], next }
AssistantThread { thread_id, updated_at:int64 }
```

**个人授权**　本人阅读 `usage_notice` 后决定是否开启。设置跨设备、跨线程生效，独立于群和生活空间的 AI 授权。关闭时仍可提问。开启后，助手可从此后的个人对话中记住本人表达的稳定偏好，在新线程按相关性使用。问题、相关偏好及必要原文可能交给模型服务商。群聊、评论、私聊和草稿不作为个人偏好来源。

| 字段 | 含义 |
| --- | --- |
| `version` | 授权开关版本，JSON 十进制字符串。仅在开启与关闭之间切换时递增 |
| `notice_version` | 当前 `usage_notice` 的版本，JSON 整数，当前为 `2`。设置时省略或传 `0` 表示未指定。负数或超过当前版本返回 `INVALID_ARGUMENT` |
| `accepted_notice_version` | 本人已接受的版本，JSON 整数。关闭时为 `0`，`1` 允许既有偏好用途，`2` 还允许滚动摘要和按明确请求查找助手历史 |

已开启的第 1 版授权不会因服务升级或重复提交 `enabled=true` 自动扩大。本人接受新说明后，可用新操作号调用同一个 `SetPersonalAI`，传 `enabled=true`、原 `expected_version` 和 `notice_version=2`。此时 `version` 保持不变，有效偏好保留。提交较低的说明版本不会降低已有授权。

- 例如，在一个线程说“我平时不吃辣”后，换到新线程问“今晚吃什么？”时可使用这条偏好。可在对话中更正偏好，或明确提出“忘掉我的口味”“忘掉所有记忆”。指代不清时，助手可能先要求说明具体偏好。
- 识别到“这次别参考我的偏好”等本轮拒用要求时，服务端跳过偏好检索和学习，不携带近期问答或摘要，也不查找助手历史。此操作只影响本轮，账号授权和已保存的偏好保持原状。要持续停用并清除偏好，请关闭个人 AI 授权。
- 每账号最多保留 200 条自动记忆，最近一次有效来源满 180 天后失效。清空线程时，只有在其他线程还有独立有效来源的偏好才会保留。关闭授权会清除自动记忆，重新开启不会恢复旧偏好。授权发生变化、明确遗忘或更正后，旧问答保留在历史中，不再自动带入后续对话。仍有独立有效来源的其他偏好继续按需使用。需删除问答时另调 `ClearAssistantHistory`。
- 旧客户端的 `use_memory` 不再控制授权。非空 `excluded_memories` 返回 `INVALID_ARGUMENT`。旧手动记忆不导入新库。`SaveMemory`、`ListMemories`、`DeleteMemory`、`GetTurnMemories` 已下线，网关返回 `INVALID_ARGUMENT`。历史、操作回执和重放都隐藏旧记忆卡片、相关工具名及记忆字段。

**线程与重答**　`AskAssistant` 与 `AskAssistantStream` 使用相同的上下文规则。可使用 `StartAssistantThread` 返回的编号，也可指定新 `thread_id`。新线程不会自动带入其他线程的原问答、摘要或操作，已授权的长期偏好仍可按需使用。历史长期保存，可跨设备读取，`expires_at="0"`。

- 关闭个人 AI 授权后，仍可在同一线程接着讨论关闭后产生的普通问答。涉及日历忙闲的轮次需要本轮也允许读取日历。重答只选取原问题之前的历史，排除原回答和后续追问。
- 同一线程同一时刻只允许一个新问题。`operation_id` 在本人不同线程间也要唯一。切换线程时，迟到的回答和确认卡仍归属原线程。清空后提新问题要换操作号。清空前已完成或当时在途的操作不会因重试重新创建。
- 重答使用新 `operation_id`，`reanswer_of` 填同线程的原操作编号。可编辑 `text`，省略则复用原问题。原问题依赖的偏好已失效，或原问题早于最近一次授权变更、遗忘或更正时，复用可能返回 `AI_CONTEXT_STALE`。重答保留原问答，不增加独立的偏好来源。
- `allow_calendar_read=true` 仅授权本轮查询本人日历，每个时段最长 14 天。独立时段可并行查询，同一批重复时段合并读取。`tools` 按调用顺序列出 `current_time`、`check_availability`、`prepare_schedule`，名称可重复，不能据此推算实际读取次数。日程草案单独生成，写入需[单独确认](#操作预览与确认)。

### 查找助手历史

回看已有问答用 `GetAssistantHistory`，无需开启个人 AI 授权。需要助手查找原话或依据历史重排行程时，用 `AskAssistant` 或 `AskAssistantStream`，在 `text` 中明确写出范围和主题。`thread_id` 始终是接收回答的线程。`search_history` 是内部工具，网关不接受工具参数或指定来源账号的字段。

| 本次 `text` | 查找范围 |
| --- | --- |
| “第二天去哪？” | 普通追问。新会话不会自动查其他线程 |
| “查本次会话前面说的杭州行程” | 仅查当前线程 |
| “请查其他助手会话里的杭州行程” | 仅查本人的其他助手线程，排除当前线程 |
| “帮我找回上次杭州计划” | 范围不明确，先询问要查哪个范围 |

- 查找要求个人授权已开启且 `accepted_notice_version=2`。只查用途生效后符合条件的问答，升级前的历史可回看，不回填。个人助手无法检索私聊、群消息或其他账号。查询群消息用[群聊分析与历史](#群聊分析与历史)中的 `AskGroup` 或 `AskGroupStream`。
- 以请求时区计算最近 30 个自然日，含当天，可在问题中用“昨天”“上周”等缩小范围。服务端按关键词在有限候选中查找，不保证穷尽全部记录。每账号每分钟额外限制 6 次查找请求，超限返回 `RATE_LIMITED`。取数或筛选超时返回 `DEADLINE_EXCEEDED`，此时无法判断是否有匹配记录。
- 查找时不附带普通问答的近期上下文、摘要或长期偏好，也不调用日历。结果沿用 `AssistantTurn`，`answer` 以文字标明日期、本人原话或助手当时的回复，至多引用 3 条。`tools=[]`、`action=null`。缺少授权、范围不明、没有足够依据或只检查了部分记录时，`OK` 也可能只返回说明或澄清问题。
- 明确要求重排时，建议中的地点必须有原文依据，助手旧建议只作备选。重排不会查询天气、核实开放时间或创建日程。下方[流式示例](#流式问答与停止)展示完整报文。
- 查找结果可跨设备回看和按原操作号重放。关闭授权后，已完成的记录仍可读。查找结果不会自动进入下轮上下文，复用原查找问题重答会返回 `AI_CONTEXT_STALE`。要重新查找，请用新操作号明确提出问题。
- 清空来源线程会使依赖它的整条查找结果失效，包括曾交给模型但未在答案中引用的来源。进行中的查找可能返回 `AI_CONTEXT_STALE`。在其他线程回看或重放已完成的结果时，`answer` 改为“相关历史已不可用。”，请以最新响应为准。

### 流式问答与停止

下列三个命令仅限已登录的 WebSocket 连接。未登录时返回 `UNAUTHENTICATED`，已登录的 HTTP 调用返回 `INVALID_ARGUMENT`。`AskAssistant` 和 `AskGroup` 仍可用同样的业务参数一次获取完整结果。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `AskAssistantStream` | 同 `AskAssistant` | `AssistantTurn` | 默认发送执行进度。普通回答可预览正文，工具调用可能清除本轮预览。历史查找只发进度和终帧 |
| `AskGroupStream` | 同 `AskGroup` | `AIRecord` | 只显示查找和核验进度。服务端核对群身份、授权和可见来源后一次返回带出处的结果 |
| `CancelAIStream` | `target_request_id, operation_id` | `{accepted:bool}` | 按表中字段名传入原请求编号和操作编号。仅原连接可以停止。停止命令使用自己的 `request_id` |

**中间事件**　仅发给提问的连接。按 `request_id` 分别处理 `seq`，它是从 1 递增的 JSON 整数。重复序号忽略，跳号后停止拼接，等待最终响应。中间事件没有 `code`。重放、明确的遗忘请求或无须预览的结果可能直接返回终帧。

| event | payload | 客户端动作 |
| --- | --- | --- |
| `delta` | `{"text":"片段"}` | 在原线程的同一条回复中追加纯文本，保留换行和空格。首段通过检查后即发送，其余片段可能以约 50 毫秒的间隔合并 |
| `reset` | `{}` | 清除本轮已显示的正文，保留用户问题。后续 `delta` 从空文本重新追加，序号继续递增 |
| `progress` | `{"stage":"thinking"}` 等 | 表示当前阶段，不追加到回复正文。与 `delta`、`reset` 共用同一请求的序号 |

**进度阶段**　`payload.stage` 取下表中的字符串。阶段可以跳过或重复，不能据此判断最终是否成功。群问答只使用 `searching` 和 `verifying`。事件不包含模型推理内容、工具参数或检索原文，也不写入问答历史。

| `stage` | 含义 | 发送时机 |
| --- | --- | --- |
| `thinking` | 正在思考 | 个人问答开始准备上下文，或工具返回后进入下一轮推理 |
| `searching` | 正在查找资料 | 开始一次助手历史查找，或检索当前群内可见消息 |
| `verifying` | 正在核对依据 | 根据查到的助手历史片段或群消息核验回答 |
| `checking_calendar` | 正在查询日历 | 本批日历查询通过校验，并行查询多个时段也只发一次 |
| `preparing_schedule` | 正在准备日程草案 | 开始准备待确认内容，尚未写入日历 |
| `tool` | 正在使用工具 | 处理当前时间等其他只读工具 |
| `writing` | 正在撰写回复 | 每轮首段非空白正文之前。`reset` 后新一轮可再次发送 |

例如，查询两个时段的忙闲时可依次收到 `thinking → checking_calendar → thinking → writing → delta → OK`。工具参数未通过整批校验时，该批次不会发送执行进度，终帧可返回 `TOOL_REJECTED`。

**最终响应**　带 `code`，不带 `event`。仅在 `OK` 时用完整 `payload` 替换预览，启用引用、链接和日程确认操作。错误、授权失效、清空线程或断线时丢弃临时预览。预览不进入历史，其他设备只能查询完成后的结果。通知和复核有传播时间，已发送的片段无法撤回。

**普通问答**　以下每行是一条独立的 WS 文本消息。第一行为请求，随后是两条进度、两段正文和一个成功终帧。

```jsonl
{"protocol_version":1,"request_id":"ask-1","operation":"AskAssistantStream","payload":{"thread_id":"t1","operation_id":"op1","text":"今晚吃什么？"}}
{"protocol_version":1,"request_id":"ask-1","trace_id":"a66c6397fa2a31c9397d48fa32039b50","operation":"AskAssistantStream","event":"progress","seq":1,"payload":{"stage":"thinking"}}
{"protocol_version":1,"request_id":"ask-1","trace_id":"a66c6397fa2a31c9397d48fa32039b50","operation":"AskAssistantStream","event":"progress","seq":2,"payload":{"stage":"writing"}}
{"protocol_version":1,"request_id":"ask-1","trace_id":"a66c6397fa2a31c9397d48fa32039b50","operation":"AskAssistantStream","event":"delta","seq":3,"payload":{"text":"试试番茄鸡蛋面，"}}
{"protocol_version":1,"request_id":"ask-1","trace_id":"a66c6397fa2a31c9397d48fa32039b50","operation":"AskAssistantStream","event":"delta","seq":4,"payload":{"text":"加一把青菜。"}}
{"protocol_version":1,"request_id":"ask-1","trace_id":"a66c6397fa2a31c9397d48fa32039b50","operation":"AskAssistantStream","code":"OK","payload":{"thread_id":"t1","operation_id":"op1","question":"今晚吃什么？","answer":"试试番茄鸡蛋面，加一把青菜。","created_at":"1797724800000","expires_at":"0","tools":[],"action":null}}
```

**查找后重排行程**　假设本人两天前在另一助手线程说过“杭州第二天定在植物园，雨天改去博物馆”。以下请求明确指定跨会话查找并提供雨天条件。服务端核验依据后一次返回建议和原话，中间没有 `delta`。

```jsonl
{"protocol_version":1,"request_id":"ask-3","operation":"AskAssistantStream","payload":{"thread_id":"t3","operation_id":"op3","text":"帮我找回其他助手会话里的杭州行程。第二天会下雨，按雨天重排一下，下午别排太满。"}}
{"protocol_version":1,"request_id":"ask-3","trace_id":"624bf453b0ea4c19a16486cb759d79fc","operation":"AskAssistantStream","event":"progress","seq":1,"payload":{"stage":"thinking"}}
{"protocol_version":1,"request_id":"ask-3","trace_id":"624bf453b0ea4c19a16486cb759d79fc","operation":"AskAssistantStream","event":"progress","seq":2,"payload":{"stage":"searching"}}
{"protocol_version":1,"request_id":"ask-3","trace_id":"624bf453b0ea4c19a16486cb759d79fc","operation":"AskAssistantStream","event":"progress","seq":3,"payload":{"stage":"verifying"}}
{"protocol_version":1,"request_id":"ask-3","trace_id":"624bf453b0ea4c19a16486cb759d79fc","operation":"AskAssistantStream","code":"OK","payload":{"thread_id":"t3","operation_id":"op3","question":"帮我找回其他助手会话里的杭州行程。第二天会下雨，按雨天重排一下，下午别排太满。","answer":"重排建议\n上午可以去博物馆。\n下午留空休息。\n出发前请核对开放时间和预约要求。\n\n历史依据\n2026-12-18 你说过『杭州第二天定在植物园，雨天改去博物馆。』","created_at":"1797724800000","expires_at":"0","tools":[],"action":null}}
```

**停止与恢复**　两条命令分别按自己的 `request_id` 收尾。停止被接受时，网关先发送 `accepted=true` 的回执，再发送原请求的终帧。若原请求已结束，停止命令会返回 `accepted=false`。下例演示成功停止一条在途请求。

```jsonl
{"protocol_version":1,"request_id":"stop-2","operation":"CancelAIStream","payload":{"target_request_id":"ask-2","operation_id":"op2"}}
{"protocol_version":1,"request_id":"stop-2","trace_id":"933776c4b437468da62e3620283efcd8","operation":"CancelAIStream","code":"OK","payload":{"accepted":true}}
{"protocol_version":1,"request_id":"ask-2","trace_id":"733776c4b437468da62e3620283efcd8","operation":"AskAssistantStream","code":"CANCELED"}
```

- `accepted=true` 表示已发出停止信号。重复停止、请求已结束或编号不匹配时返回 `false`。原请求可能已提交，仍以完成的记录为准。停止不会撤销已经执行的遗忘操作。
- 断线后不续传片段。先按原操作号查询历史，必要时在 1 秒和 3 秒后再查。个人问答用 `GetAssistantHistory` 传 `thread_id, operation_id`，群问答用 `ListAIHistory` 传 `conversation_id, membership_epoch, operation_id`。均不能搭配 `cursor`、`limit` 或消息筛选。空列表只表示目前没有可读记录。
- 相同操作号和参数已完成时可回放，在途重试可能返回 `AI_BUSY`，换参数返回 `IDEMPOTENCY_CONFLICT`。未提交的请求重试可能再次消耗额度。不要自动重新提问。用户主动重新生成时换新操作号。

字段见[对话协议](../internal/services/assistant/proto/chat.proto)和[流式协议](../internal/services/assistant/proto/stream.proto)。

### 操作预览与确认

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `ConfirmAssistantAction` | `action_id, expected_version:int64, allow_conflicts?:bool` | `ActionResult` | 用 `AssistantAction.version` 确认已展示给用户的草案。首次禁止传 `allow_conflicts=true` |
| `RejectAssistantAction` | `action_id, expected_version:int64` | `Empty` | 拒绝待确认草案，不传 `allow_conflicts`，同一拒绝可重复提交 |

```text
AssistantAction {
  action_id, kind, version:int64, expires_at:int64, appointment:Appointment,
  preferences:Preferences, status, result_id
}
ActionResult { action:AssistantAction, calendar:ScheduleResult }
```

1. `AskAssistant` 和 `AskAssistantStream` 的最终结果中，`action` 可为 `null`。有操作时，先展示 `kind=create_schedule` 的安排和偏好。`pending` 初始版本为 `"1"`，有效期 10 分钟。只依据用户明确选择确认或拒绝，不根据回复文字自动执行。
2. 首次确认只传 `action_id` 和 `expected_version`。若 `calendar.needs_confirmation=true`，尚未创建日程。展示 `calendar.conflicts`，经再次同意后传**返回的新** `action.version` 和 `allow_conflicts=true`。
3. `confirmed` 后，用 `action.result_id` 调 `GetSchedule` 查日程。`calendar` 可能为 `null`，已完成的操作不再携带草稿内容。若为 `confirming` 或结果未知，在有效期内以同一组确认参数核对。`rejected`、`expired` 的草案不能继续执行，过期且结果不明时先核对日历。

下面两条独立请求演示用户先确认草稿，收到冲突预览和版本 `"2"` 后又同意保留冲突的情况。实际使用服务端返回的编号与版本。

```jsonl
{"protocol_version":1,"request_id":"decision-1","operation":"ConfirmAssistantAction","payload":{"action_id":"action-demo","expected_version":"1"}}
{"protocol_version":1,"request_id":"decision-2","operation":"ConfirmAssistantAction","payload":{"action_id":"action-demo","expected_version":"2","allow_conflicts":true}}
```

### 群输入补全

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `CompleteGroup` | `conversation_id, membership_epoch:int64, draft_version:int64, text` | `Suggestion` | 当前群开启 AI授权后，提交 1～1024 字符的草稿。返回最多 512 字符的续写建议 |
| `CancelCompletion` | `draft_version:int64` | `Empty` | 传当前或更高版本，取消本登录会话中对应或更早的生成，无需群 ID |

```text
Suggestion {
  conversation_id, membership_epoch:int64, draft_version:int64, text, group_version:int64,
  personal_version:int64
}
```

- 同一登录会话的 `draft_version` 从正数开始，**跨群和编辑器严格递增**。`CompleteGroup`、`RewriteDraft`、`CheckPostPrivacy` 和 `DraftSpaceGreeting` 共用该序号，确认同一份预览时沿用原版本。切换群、继续输入或放弃草稿时更新版本或主动取消。相同版本不能再次生成，取消或限流后继续输入也要递增。
- 发送给模型的是草稿和当时允许读取的近期本群文本，排除撤回、本人删除、活动卡及其他会话内容。群补全不调用个人工具或记忆。显示建议前再次核对群 ID、成员身份、草稿及 `group_version`，过期即丢弃。建议不会自动发布，用户确认发送时另调 `SendMessage`。

### 群聊分析与历史

下表的“群身份”指当前群的 `conversation_id, membership_epoch`。开启群 AI授权后可生成。生成结果只对发起人可见，查看摘要和历史不改变群未读、已读名单或回执。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `SummarizeGroup` | `conversation_id, membership_epoch:int64, operation_id` | `AIRecord` | 最近 24 小时最多 100 条可见未读文字和活动卡，按已确定、有变更、待讨论分组 |
| `AskGroup` | `conversation_id, membership_epoch:int64, operation_id, question` | `AIRecord` | 问题 1～500 字符。只查本群最近 7 天，最多选择 20 条相关证据。每次独立提问 |
| `TranslateMessage` | `conversation_id, membership_epoch:int64, operation_id, message_id, target_language?` | `AIRecord` | 仅单条可见文字，`zh` 或 `en`。省略时中英互译，原文保持不变 |
| `ListAIHistory` | `conversation_id?, membership_epoch?:int64, message_id?, post_id?, root_comment_id?, cursor?, limit?:int32, operation_id?` | `AIHistory` | 二选一，群内传群号和本人代次，评论传帖子和根评论编号。本人历史按生成时间倒序。指定群消息时仅查该条译文。评论摘要按原评论串查询。按操作号查询仅支持群问答，须传群号和本人代次，不能与分页或消息筛选混用 |
| `DeleteAIRecord` | `record_id` | `Empty` | 删除本人的一项结果，可重复提交。原消息、活动和其他人的记录不变 |
| `ListGroupRequests` | `conversation_id, membership_epoch:int64, cursor?, limit?:int32` | `GroupRequests` | 首页从 24 小时内最新 100 条真实提及或直接回复中发现新请求。已有判断可复用。按来源时间保留 7 天 |
| `SetGroupRequestState` | `conversation_id, membership_epoch:int64, operation_id, message_id, expected_version:int64, state` | `Empty` | 版本取对应项的 `version`。`pending` 待回应、`later` 稍后、`done` 已处理。`replied` 表示已直接回复，服务端不会自动代答或标记完成 |

`AIHistory` 返回 `records, next`。每页最多 20 条，按已存结果大小限制约 1 MiB。原消息被撤回、本人删除、授权来源失效或当前无权查看时跳过相关记录，空页仍可能有 `next`。`GroupRequests` 返回 `items, next, partial, from_time, to_time`，每项带 `message_id, server_time, text, deadline, state, replied, version`。

- `AIRecord.kind` 取 `summary, question, translation, comments`。用 `created_at, question, answer` 展示结果。`record_id` 为空表示未保存，展示 `notice`。翻译另带 `source_language, target_language`。
- `window_start, window_end` 是取数范围，`from_time, to_time, source_count` 是实际覆盖情况。`partial=true` 时标明只覆盖部分内容。`points[]` 含 `category, text, source_ids`。群聊的 `sources[]` 提供消息编号、时间、序号和可选的活动编号及版本。`changed=true` 时提示用户查看最新活动。
- 已保存结果长期可查。回看不调用模型。刷新生成时换新 `operation_id`，原样重试可读取原结果。在途重试可能返回 `AI_BUSY`，同一编号换参数返回 `IDEMPOTENCY_CONFLICT`。点击引用时仍通过原业务接口查证。

完整字段见[群聊与历史协议](../internal/services/assistant/proto/insights.proto)。

### 表达与生活空间

所有选区使用从 0 开始的 Unicode 码点，含起点、排除终点。草稿版本规则见[群输入补全](#群输入补全)。采纳改写或隐私建议只更新本地草稿，仍由用户决定是否发送或发布。

| operation | 请求 payload | 成功 payload | 使用说明 |
| --- | --- | --- | --- |
| `RewriteDraft` | `conversation_id, membership_epoch?:int64, draft_version:int64, selection_start:int32, text, style` | `RewritePreview` | 仅传本人选中文字。单聊省略成员代次，群聊须带当前代次。风格为 `concise, polite, direct`。核对选区、版本和 `original` 后用 `text` 替换，可撤销 |
| `CheckPostPrivacy` | `draft_version:int64, text, visibility, post_id?, expected_version?:int64, consent?:bool, preview_id?, redacted_text?` | `PrivacyReview` | 仅本人拟公开的文字，`visibility=public`。编辑已有帖子须带编号和版本。首轮本地检查，另行同意后才外发脱敏预览 |
| `SummarizeComments` | `operation_id, post_id, root_comment_id` | `AIRecord` | 单个公开评论串中最新的至多 100 条获作者授权且可见的评论。观点与问题可跳回来源，结果保存在本人 AI 历史 |
| `DraftSpaceGreeting` | `post_id, expected_version:int64, selection_start:int32, selection_end:int32, intent, draft_version:int64, edited_text?` | `SpaceGreetingPreview` | 仅用已授权的公开原创帖选段和本人意图。已有联系时返回 `existing`。手动改稿后递增版本，传 `edited_text` 重新预览，无需再调用模型 |
| `SendSpaceGreeting` | `operation_id, draft_version:int64, preview_id, post_id, user_id, text` | `SpaceGreetingStatus` | 本人确认后原样提交最新预览。10 分钟内可跨设备确认，复查原登录、帖子和联系资格，沿用招呼和好友申请的限制。已有状态优先展示，避免重复发送 |

**隐私检查**先展示 `findings[]` 的 `start, end, category, risk, replacement`。仅在拿到 `preview_id` 后向本人展示实际要发送的 `redacted_text`。同意后沿用原请求、原版本，并加上这两个原值和 `consent=true`。一次同意只对同一登录会话的这份预览有效。`basic_only=true` 时只展示基础检查结果及 `reason, notice`，保留手工编辑入口。拒绝或修改后不复用本次授权。

评论摘要和招呼共用[空间 AI授权](#空间-ai授权)。招呼状态含目标用户、已有招呼或申请的编号和状态，以及可用的单聊编号。字段见[表达协议](../internal/services/assistant/proto/expression.proto)与[空间授权协议](../internal/services/space/proto/ai.proto)。

## 错误处理

先区分入口错误与命令响应。HTTP 在命令分发前可能返回 **纯文本**，包括来源被拒的 `403 FORBIDDEN`、请求体过大或读取失败的 `413 INVALID_ARGUMENT`、排空时的 `503 UNAVAILABLE`。错误路径或方法还可能得到 `404`、`405`。WS 在升级和认证阶段也可能直接断开连接。客户端应检查状态和内容类型，不能假定总有 JSON。

已分发的命令按外层 `code` 处理。WS 与 HTTP 的命令响应共用下表业务码，WS 没有逐命令 HTTP 状态。下例为 HTTP 429 对应的响应体，HTTP 头还有 `Retry-After: 1`。

```json
{
  "protocol_version": 1,
  "request_id": "r-103",
  "trace_id": "633776c4b437468da62e3620283efcd8",
  "operation": "EnqueueMessage",
  "code": "RATE_LIMITED",
  "retry_after_seconds": 1
}
```

| HTTP | code | 客户端处理 |
| --- | --- | --- |
| 200 | `OK` | 解析成功结果。尤其检查消息 `status`、日程 `needs_confirmation`、活动发布及助手操作状态 |
| 400 | `INVALID_ARGUMENT` | 检查命令名、协议版本、编号、字段类型、取值范围及字段组合，例如是否向发送请求传了活动卡 |
| 400 | `CONTEXT_TOO_LARGE` | 精简助手问题或草稿 |
| 401 | `INVALID_CREDENTIALS` | 检查登录凭据，请用户重新输入 |
| 401 | `UNAUTHENTICATED` | 访问令牌失效时串行续期，刷新令牌也失效时重新登录 |
| 403 | `FORBIDDEN` | 检查调用者权限和传输方式，匿名命令需改走 HTTP。分享写入被拒时重查 `GetBusinessCapabilities.paused` |
| 403 | `CONTACT_RESTRICTED` | 停止本次联系操作，统一提示当前无法联系 |
| 403 | `NOT_MEMBER`、`MUTED` | 前者重新检查群身份并移除失权内容，后者停用发言和回应 |
| 404 | `NOT_FOUND` | 目标不存在或不可见。查发送结果时还要考虑原请求仍在途 |
| 409 | `ACCOUNT_UNAVAILABLE`、`GROUP_FULL` | 更换注册账号或等待群容量可用 |
| 409 | `GREETING_PENDING`、`MENTION_INVALID`、`RECALL_EXPIRED` | 分别等待处理招呼、刷新并修正提及名单、结束撤回尝试 |
| 409 | `VERSION_CONFLICT` | 刷新对象和版本。阅读区间续页冲突时从第一页重读 |
| 409 | `IDEMPOTENCY_CONFLICT` | 核对原编号、参数和终态。确认是新业务意图后才生成新编号 |
| 409 | `EPOCH_STALE` | 旧入群身份失效。重查本人身份，取消旧请求，避免自动套用新身份重发 |
| 409 | `READERS_CHANGED`、`SNAPSHOT_REQUIRED` | 分别重读读者快照、[重建会话历史](#多端同步流程) |
| 409 | `ASYNC_DISABLED` | 新发送可用 `SendMessage`，已有编号可不带凭证查询终态 |
| 409 | `CAPACITY_FULL` | 重读 `GetActivity`，提示用户主动候补，不能把该响应当作报名成功 |
| 409 | `ACTIVITY_CLOSED`、`ACTION_EXPIRED` | 复核活动、签到窗口或约见状态，或重新获取助手操作预览 |
| 409 | `AI_DISABLED`、`AI_CONTEXT_STALE`、`TOOL_REJECTED` | 分别停止推理、丢弃过期结果、停止执行被拒绝的工具请求 |
| 409 | `AI_TEXT_CHANGED`、`TRANSLATION_UNSUPPORTED` | 保留原文，可手动修改，翻译仅支持单条中英互译 |
| 409 | `PLAN_EXPIRED`、`PLAN_INCOMPLETE`、`POLL_CLOSED` | 重新预览、补齐草稿或重新查看已截止的投票 |
| 409 | `AI_BUSY` | 同线程或提交操作在途、推理并发已满。稍后重试，补全需注意草稿版本 |
| 429 | `RATE_LIMITED` | 按 `retry_after_seconds` 等待。当前 `EnqueueMessage` 为 1 秒，其他命令为 60 秒。催办还应遵守 `next_nudge_at` 和轮次额度 |
| 503 | `ARCHIVE_UNAVAILABLE` | 归档暂不可读，保留原分页参数，稍后重试，不推进游标 |
| 503 | `MODEL_UNAVAILABLE` | 模型服务不可用或响应异常，保留手动操作入口 |
| 503 | `UNAVAILABLE`、`CANCELED` | 服务不可用或请求被取消。保留业务编号，退避并核对写入结果 |
| 504 | `DEADLINE_EXCEEDED` | 命令或模型超时。写入可能已生效，按原参数查证 |

限流还可能来自业务配额。默认每分钟招呼和好友申请合计按发送方 30、接收方 60 计。每账号每分钟发帖与编辑合计 60、发表评论 120、内容举报 20。个人问答和新增推理合计每账号每分钟默认 30 次，群补全单独计 30 次。具体部署可能调整，客户端以返回的等待时间为准。

## 本地联调示例

先按 [README](../README.md#快速开始) 启动本地服务。下面的 Bash 示例需要 Node.js 20 或更新版本，无需第三方包。它会在本地**新建一个随机测试账号和一个群**，发消息、核对提交结果、补拉并注销本次会话。测试账号、群和消息会留在本地。仅在开发环境运行。

```bash
node --input-type=module <<'JS'
import { randomUUID } from 'node:crypto'
const endpoint = 'http://127.0.0.1:8080/api/command'
let accessToken
async function command(operation, payload = {}) {
  const request_id = randomUUID()
  const headers = { 'Content-Type': 'application/json' }
  if (accessToken) headers.Authorization = 'Bearer ' + accessToken
  const res = await fetch(endpoint, {
    method: 'POST', headers,
    body: JSON.stringify({ protocol_version: 1, request_id, operation, payload }),
    signal: AbortSignal.timeout(15000)
  })
  if (!res.headers.get('content-type')?.includes('application/json')) {
    throw new Error(operation + ' HTTP ' + res.status)
  }
  const reply = await res.json()
  if (!res.ok || reply.code !== 'OK' || reply.request_id !== request_id) {
    throw new Error([operation, res.status, reply.code, reply.trace_id].join(' '))
  }
  return reply.payload
}

const auth = await command('Register', {
  account: 'demo_' + randomUUID(), password: randomUUID(), device_id: 'desktop'
})
accessToken = auth.access_token
try {
  const group = await command('CreateGroup', { name: '客户端联调', operation_id: randomUUID() })
  const me = group.members.find(m => m.user_id === auth.user_id)
  const scope = { conversation_id: group.conversation_id, membership_epoch: me.membership_epoch }
  const client_msg_id = randomUUID()
  const sent = await command('SendMessage', { ...scope, client_msg_id, text: '你好，青书' })
  const result = await command('GetSendResult', { conversation_id: scope.conversation_id, client_msg_id })
  const page = await command('PullTimeline', { ...scope, after_seq: '0', through_seq: sent.seq })
  const item = page.messages.find(m => m.message_id === sent.message_id)
  if (result.status !== 'COMMITTED' || result.message_id !== sent.message_id ||
      page.scanned_through !== sent.seq || item?.text !== '你好，青书') {
    throw new Error('提交结果或时间线与发送记录不一致')
  }
  console.log(result.status, page.scanned_through, item.text)
} finally {
  await command('Logout')
}
JS
```

预期输出为 `COMMITTED 1 你好，青书`。该示例使用新建群的单页时间线。实际客户端需持久化待发项，处理重试、分页、续期和断线恢复。

## 契约依据

除网关在原连接处理的 `CancelAIStream` 外，公开命令来自[服务清单](../internal/rpc/catalog.go)中明确标为 [ANONYMOUS 或 SESSION](../internal/rpc/proto/access.proto) 的方法。未标注的方法默认仅内部使用。网关直接调用的会话验证方法也不对客户端开放。各表按业务列出可用请求字段，共享请求类型中专供其他动作或内部调用的字段应省略。

- [HTTP、路由、鉴权与错误映射](../internal/gateway/dispatch.go) · [WS 生命周期](../internal/gateway/websocket.go) · [流式事件与停止](../internal/gateway/stream.go) · [提示格式](../internal/events/notify.go) · [提示分发](../internal/events/push.go) · [公共校验与错误码](../internal/platform/core.go)
- [各服务请求与响应的 Protobuf 定义](protobuf.md) · [网关绑定测试](../internal/gateway/dispatch_test.go) · [传输层测试](../tests/transport_test.go) · [业务联调测试](../tests)
- 延伸阅读见[消息同步场景](server.md)、[空间、日程和助手使用示例](modules.md)及[异步写入与故障处理](async-writes.md)。
