# 生活空间、活动日程和 AI 服务端接口

[客户端网关接口参考](gateway-api.md) · [账号、消息与同步](server.md) · [按服务查看 Protobuf](protobuf.md) · [部署和旧库升级](operations.md)

业务命令都需要登录，普通命令可走 `POST /api/command` 和 `GET /ws`，流式问答和停止仅走已登录的 WebSocket。示例中的 `command_api`、`token`、`scope` 来自 [README 的 Bash 示例](../README.md#发送第一条消息)。管理操作走独立端口。生活空间、日程、个人 AI 授权设置和查看历史都可在模型关闭时使用。

## 通用约定

- 业务参数放在 `payload`。`operation_id` 由调用方生成，重试复用原编号和完整参数，新的业务意图换新编号。每次传输用新的 `request_id`。编辑和删除以最近读取的版本为准，`VERSION_CONFLICT` 时重新读取后再决定操作。
- 时间为 Unix 毫秒，时区使用 IANA 名称，示例选用 `Asia/Shanghai`。网关按 Protobuf JSON 输出 64 位整数的十进制字符串，管理接口使用普通 JSON 数值。
- 分页第一次省略 `cursor`，后续原样回传 `next` 并保留过滤条件。`limit` 默认 50，最多 100。`ListAIHistory` 默认和上限均为 20 条。因权限过滤返回空页时，仍以 `next` 为空作为结束条件。在线提示仅用于触发刷新，离线时可从各自的查询接口恢复。
- 日程、评论、帖子、长期记忆和工具预览都由服务端决定访问范围。禁止从客户端指定调用者、模型密钥、推理地址、工具结果或内部 RPC。

## 生活空间

| 操作 | 参数和行为 |
| --- | --- |
| `CreatePost` | `operation_id, visibility`，可带 `text, image, repost_id, mention_ids`。文字、图片和转发目标至少有一项。公开、好友和仅本人分别为 `public`、`friends`、`private`。正文最长 4096 字符，最多提及 20 人。 |
| `UpdatePost` | `post_id, expected_version, operation_id, text, visibility, mention_ids`。完整替换正文、范围和提及。图片省略则保留，传新图覆盖，`remove_image=true` 删除。转发的目标不可修改。 |
| `DeletePost` | `post_id, expected_version, operation_id`。作者删除，后续读取整条转发链重新判权。 |
| `GetPost`、`GetPostImage` | `post_id`。详情包含版本、互动状态和计数。图片通过单独的授权读取取得。原帖图片使用 `original.post_id`。 |
| `ListPosts` | `feed, cursor, limit`。`public` 是公开广场，`friends` 含当前好友和本人，`author` 需同时传 `author_id`，`favorites` 只列本人收藏。普通流按发布时间和 ID 倒序，收藏按收藏时间和 ID 倒序。传 `recommended` 进入推荐流，只返回他人公开原创帖。 |
| `SearchPosts` | `query, cursor, limit`，可选 `from_time, to_time`。按时间倒序查找公开原创帖的当前正文。查询为 1～128 字符的区分大小写子串。 |
| `RecordRecommendationFeedback` | `post_id, action, operation_id`。曝光、打开、不感兴趣和撤销分别为 `impression`、`open`、`not_interested`、`undo_not_interested`。 |
| `SetPostLike`、`SetFavorite` | `post_id, enabled, operation_id`。显式指定目标状态。不可读的收藏只保留 `post_id` 和失效状态，仍可取消。 |
| `CreateComment` | `post_id, operation_id, text`，可带 `parent_comment_id, mention_ids`。正文最长 2000 字符，可直接回复任意层。 |
| `ListComments` | `post_id, cursor, limit`。省略 `root_comment_id` 读取顶层，填入顶层 ID 读取该讨论串的全部回复，按时间正序。回复带父评论和回复对象。 |
| `DeleteComment` | `post_id, comment_id, operation_id`。评论作者或帖主可删除，讨论串保留去除正文和作者的占位。 |

推荐页的 `mode="recommended"` 表示按当前账号的排序快照翻页，15 分钟内把 `next` 原样传给 `cursor`。快照过期后刷新首页。冷启动或服务超时时，首页可能返回 `mode="latest"` 的单页最新流。只在帖子实际进入视口后上报曝光，重试同一次反馈应复用 `operation_id`。点选不感兴趣后立即从推荐流排除该帖。

帖子搜索的时间范围使用 Unix 毫秒，包含两端。授权过滤或数据库扫描可能返回空页，只有 `next` 为空才表示结束。

图片通过 HTTP 提交，`image` 内含 `content_type` 和 Base64 字段 `data`。支持 JPEG 和 PNG，每边不超过 2048 像素，上传与重新编码后的文件均不超过 1 MiB。对象保存在私有存储，返回 JPEG。转发最多 8 层，`repost_id` 是直接目标，`original` 为最初原文。每次读取逐层检查可见性、好友关系、拉黑和账号状态。开放陌生人单聊不会授予好友动态权限。要向公开帖作者打招呼，可在 `SendGreeting` 使用 `source="space"`。

```bash
post=$(command_api CreatePost '{"operation_id":"post-1","visibility":"public","text":"周末去公园走走"}')
post_id=$(jq -er .payload.post_id <<<"$post")
ref=$(jq -nc --arg id "$post_id" '{post_id:$id}')
command_api SetFavorite "$(jq -c '. + {operation_id:"save-1",enabled:true}' <<<"$ref")" | jq .payload
command_api CreateComment "$(jq -c '. + {operation_id:"comment-1",text:"上午十点集合"}' <<<"$ref")" | jq .payload
command_api ListComments "$ref" | jq .payload
command_api SearchPosts '{"query":"公园","limit":10}' | jq .payload
command_api ListPosts '{"feed":"recommended","limit":10}' | jq .payload
```

### 通知和举报

| 操作 | 参数和行为 |
| --- | --- |
| `ListNotifications` | `cursor, limit, unread_only`。按时间倒序。可收到点赞、评论、回复、提及、转发、好友申请、活动变化、提醒及举报反馈。失去权限后返回 `unavailable=true` 占位。 |
| `MarkNotificationsRead` | `notification_ids` 数组，一次 1～100 个，重复标记安全，只影响本人。 |
| `SetNotificationMute`、`ListNotificationMutes` | 写入使用 `user_id, muted, operation_id`，查询传空对象。按互动发起人静音，已有通知在静音时隐藏。 |
| `ReportContent` | `post_id, operation_id, reason`，举报评论时增加 `comment_id`。只能举报本人可见的他人内容。同一举报人对同一版内容只建一单。 |
| `ReportGreeting`、`ListMyReports` | 招呼接收方提交 `user_id, greeting_id, reason`。查询传 `cursor, limit`，返回本人举报的状态、处理理由和时间。举报及处理理由均限 500 字符。 |

空间内互动与通知同时提交。好友申请、招呼举报、日程变更及提醒异步进入通知或审核队列，源事件重放不会重复投递。通知只提供引用，打开时查询最新内容。

配置独立的 `QS_MODERATION_TOKEN` 后，审核员可通过管理端口携带对应 Bearer 令牌操作。`make run` 使用 `127.0.0.1:9090`，Compose 使用 `127.0.0.1:19092`。

1. `GET /admin/v1/reports?cursor=...` 取得待处理列表，首屏不传游标。
2. `GET /admin/v1/reports/{report_id}` 仅查看该待处理举报的证据，可能包含图片。招呼凭已有报告按原消息编号取证。
3. `PUT /admin/v1/reports/{report_id}` 提交 `{"status":"upheld","reason":"经核实违反社区规则"}` 或 `dismissed`。处理后保留理由、时间和审核凭据指纹，清除审核表中的正文及图片引用，通知举报人。成立的帖子举报只移除被审核版本，评论保留删除占位。招呼举报留下处理反馈，不自动封禁账号。已结案不能改判。

## 个人日程与群活动

`appointment` 必填 `title, start_time, end_time, time_zone`，可带 `location, description`。标题最长 120 字符，地点 300，描述 2000。开始时间须为正数，结束晚于开始。`preferences` 是本人的 `note, remind, minutes_before`，备注最长 2000 字符，站内提醒提前 0～43200 分钟。关闭提醒时提前量为 0。

| 操作 | 参数和行为 |
| --- | --- |
| `CreateSchedule`、`UpdateSchedule` | `operation_id, appointment, preferences, allow_conflicts`。编辑再带 `schedule_id, expected_version`，完整替换个人安排与偏好。 |
| `DeleteSchedule`、`GetSchedule` | 都传 `schedule_id`，删除另带 `operation_id, expected_version`。只能读取本人日程或本人已加入并仍有权访问的群活动。 |
| `ListSchedules`、`CheckScheduleConflicts` | `from_time, to_time, cursor, limit`，可传 `exclude_id` 排除编辑目标。查询与左闭右开区间重叠的有效安排。列表按开始时间与 ID 正序，`conflict_ids` 含与本项冲突的其他安排，包括其他页。 |
| `CreateActivity` | 当前群的 `conversation_id, membership_epoch` 加 `operation_id, appointment`。需要发言权。发起人和其他成员均须主动加入才会出现在个人日历。 |
| `GetActivity` | 当前群身份加 `activity_id`，填创建结果的 `schedule_id` 或消息的 `activity.activity_id`。返回当前版本、组织者、是否已加入及本人的偏好。 |
| `UpdateActivity`、`CancelActivity` | 当前群身份加 `activity_id, operation_id, expected_version`。更新另传完整 `appointment`。原组织者退出后群主可接管。改期返回 `previous_start, previous_end`，保留参与者的个人偏好。 |
| `JoinActivity` | 当前群身份加 `activity_id, operation_id, expected_version`，可带 `preferences, allow_conflicts`。重复加入保留原偏好。旧版请求需重新查阅时间。 |
| `SetActivityPreferences`、`LeaveActivity` | 当前群身份加 `activity_id, operation_id, expected_version, participation_version`。修改偏好时再传 `preferences`。退出只移除本人安排及提醒。 |

创建、编辑个人日程或加入活动返回 `ScheduleResult`。当 `needs_confirmation=true` 时，`conflicts` 列出冲突，尚未写入。用户同意同时保留时再传 `allow_conflicts=true`。预览不消耗操作编号。群活动改期导致的新冲突可通过 `ListSchedules` 核对。活动的 `version` 和本人的 `participation_version` 独立递增。

```bash
start_ms=$(( ($(date +%s) + 86400) * 1000 ))
appointment=$(jq -nc --argjson start "$start_ms" \
  '{title:"公园散步",start_time:$start,end_time:($start+3600000),time_zone:"Asia/Shanghai",location:"南门"}')
activity=$(command_api CreateActivity "$(jq -c --argjson appt "$appointment" \
  '. + {operation_id:"activity-1",appointment:$appt}' <<<"$scope")")
activity_id=$(jq -er .payload.schedule_id <<<"$activity")
activity_ref=$(jq -c --arg id "$activity_id" '. + {activity_id:$id}' <<<"$scope")
current=$(command_api GetActivity "$activity_ref")
if jq -e '.payload.status == "active"' <<<"$current" >/dev/null; then
  version=$(jq -er .payload.version <<<"$current")
  command_api JoinActivity "$(jq -c --arg v "$version" \
    '. + {expected_version:$v,operation_id:"join-1",preferences:{remind:true,minutes_before:30}}' <<<"$activity_ref")" | jq .payload
fi
```

- `publishing` 表示卡片发布仍在重试，稍后按原编号查询。`failed` 表示明确被拒绝，查看 `publish_error`。`active` 表示已发布。`cancelled` 是终态。失去发布权限后不能补发新卡片。
- 撤回消息仅撤回卡片，取消活动须显式操作。已结束或取消的活动无法加入。退群或被移除后，读取与提醒立即按新身份过滤，投影任务清理旧身份的未来参与。重新入群须再次加入。群解散会取消未结束活动。
- 提醒只进入站内通知中心，离线后仍可查。已发出的旧通知保留，打开时查询最新状态。提醒时间已过而日程尚未结束时会在下次轮询处理。权限服务异常时延后处理，过期安排跳过。

## 启用外部模型

使用 DeepSeek Flash 时，在配置中心填写 `model=deepseek-flash` 和 `endpoint=https://api.deepseek.com/chat/completions`。助手为该模型关闭深度思考，避免多轮工具调用依赖推理过程。密钥仅从管理端提交。

助手使用 `openai-compatible` 适配器，向**完整 HTTPS 地址**发送 Chat Completions 请求。个人流式问答使用 `stream=true`，要求 `text/event-stream`、单个候选、完整结束原因和 `[DONE]`。普通问答、群问答的证据核验及后台提取仍读取完整 JSON。供应商需接受 Bearer 密钥、`model`、`messages`、`max_tokens`，返回单个 `choices[].message`。使用工具时还需兼容 `tools`、`tool_calls` 和 `role=tool`。不支持工具的模型可设 `tool_rounds=0`。不会自动改用其他供应商。

配置中心负责模型名、API 地址、供应商凭据和上下文参数。管理接口只在提供完整的启动凭据后注册。Assistant 每次请求读一个配置版本，不把供应商凭据下发到网关。模型默认关闭，配置变更无需重启。单次配置读取最多等待 1.5 秒，失败时不复用过期配置。发布只校验配置和版本，连通性需用合成问题验证。

### 本地初始化

以下使用 Bash、OpenSSL、curl 和 jq。在新的本地测试环境执行一次，保存好主密钥和凭据。已有数据库要沿用原主密钥。生产环境按[独立 Secret 配置](operations.md#kubernetes-与-istio)注入，避免在仓库、命令参数、构建日志和 shell 历史中保存密钥。

```bash
export QS_CONFIG_MASTER_KEY="$(openssl rand -base64 32)"
export QS_CONFIG_ADMIN_TOKEN="$(openssl rand -hex 32)"
export QS_CONFIG_READ_TOKEN="$(openssl rand -hex 32)"
export QS_MODERATION_TOKEN="$(openssl rand -hex 32)"   # 仅启用审核时需要
make run
```

在持有同一 `QS_CONFIG_ADMIN_TOKEN` 的管理终端执行后续命令。模型配置管理地址在本地为 `http://127.0.0.1:9090/admin/v1/ai`，Compose 使用端口 `19091`。不要打开 shell 命令跟踪。下面以交互方式输入供应商信息，避免将密钥放到进程参数。

```bash
ai_url=http://127.0.0.1:9090/admin/v1/ai
ai_admin() {
  curl -fsS -H @<(printf 'Authorization: Bearer %s\n' "$QS_CONFIG_ADMIN_TOKEN") \
    -H 'Content-Type: application/json' "$@" "$ai_url"
}
snapshot=$(ai_admin)
jq . <<<"$snapshot"
endpoint=https://api.deepseek.com/chat/completions
model=deepseek-flash
read -rsp '供应商 API 密钥 ' model_key
printf '\n'
printf '%s\n' "$model_key" |
  jq -Rnc --argjson prior "$snapshot" --arg uri "$endpoint" --arg name "$model" \
    '{expected_version:$prior.version,settings:($prior.settings + {enabled:true,endpoint:$uri,model:$name}),api_key:input}' |
  ai_admin -X PUT --data-binary @- | jq .
unset model_key
```

- `GET` 只返回 `version, enabled, settings, has_api_key`。`PUT` 必须包含当前数值 `expected_version` 和 `settings.enabled`。第一个版本从 0 开始，写入后增加 1，旧版本返回 HTTP 409。
- 每次发布完整替换 `settings`，省略参数会采用默认值。可基于 GET 结果修改。保留相同地址可省略 `api_key` 复用原密钥，改变地址时必须显式提供密钥。禁止 URL 用户名、密码、查询串、重定向和内网目标。连接时复核 DNS 解析后的地址，校验证书。
- 配置快照使用 AES-256-GCM 加密并绑定版本号。`config_audit` 保留版本、操作凭据指纹、时间、启停和是否更新密钥。主密钥只交给 ConfigCenter，供应商 API 密钥通过管理接口发布。所有副本要使用一致的启动凭据。
- 停用后清除生效快照及其中的 API 密钥，已发出的内容无法撤回。重新启用需要重新提交地址、模型和密钥。令牌为空时管理路由不存在，令牌不正确返回 HTTP 401。

调整推理参数或关闭推理均使用当前版本。以下两个例子分别执行，第二个会停用模型。

```bash
ai_admin | jq -c '{expected_version:.version,settings:(.settings + {recent_turns:8,memory_limit:4})}' |
  ai_admin -X PUT --data-binary @- | jq .
```

```bash
ai_admin | jq -c '{expected_version:.version,settings:{enabled:false}}' |
  ai_admin -X PUT --data-binary @- | jq .
```

| 配置参数 | 默认 | 范围与含义 |
| --- | --- | --- |
| `timeout_ms` | 25000 | 100～40000，整次个人助手推理和工具循环共享 |
| `completion_timeout_ms` | 3500 | 100～10000，群补全独立超时 |
| `max_output_tokens` | 1024 | 16～8192，群补全还会限制在 128 以内 |
| `context_bytes` | 24576 | 4096～131072，每轮模型请求 JSON 实际字节上限，包含转义、工具定义和工具结果 |
| `recent_turns` | 12 | 0～50，最近完整问答轮数，0 关闭历史拼接 |
| `history_hours` | 24 | 1～720，仅限制个人助手拼接最近问答的时间窗。历史长期保存，可由本人清空 |
| `memory_limit` | 12 | 接受 0～20，实际每次最多 12 条，受上下文预算限制。0 停止自动学习和召回，仍可遗忘和清理 |
| `group_minutes`、`group_messages` | 30、20 | 1～1440 分钟、1～100 条。仅在两者和字节预算允许的范围内选取 |
| `tool_rounds` | 3 | 0～5，工具调用轮数，另有每轮 4 次、合计 8 次的上限 |
| `requests_per_minute` | 30 | 1～600，每账号、每分钟，个人助手与新增推理共用，群补全单独计数，副本共享 |

启用前确认供应商对数据处理和留存的约定，并向用户说明哪些内容会外发。青书只向指定地址发送所选上下文。关闭推理、删除记忆或撤回消息会限制后续使用和在途结果，不能删除供应商已经接收的副本。

## 助手上下文和记忆

[群聊分析与历史](gateway-api.md#群聊分析与历史) · [活动草稿与约时间](gateway-api.md#活动草稿与约时间) · [表达与生活空间](gateway-api.md#表达与生活空间)

| 操作 | 参数和行为 |
| --- | --- |
| `GetPersonalAI` | 传 `{}`，返回 `enabled, version, usage_notice`。个人 AI 授权默认关闭，设置页展示用途说明和一个开关。 |
| `SetPersonalAI` | `enabled, expected_version, operation_id`。版本冲突时重读。关闭后仍可普通对话，自动记忆失效，原问答保留。 |
| `StartAssistantThread` | 传 `{}`，返回新 `thread_id`。首问成功才出现在历史中。新会话从空白对话开始，仍可使用已授权的相关偏好。 |
| `AskAssistant` | `thread_id, operation_id, text`，可加 `time_zone, allow_calendar_read`。重答传 `reanswer_of`，省略 `text` 复用原问题。问题最长 4096 字符，默认时区 `Asia/Shanghai`。日历忙闲查询需逐次授权。 |
| `AskAssistantStream`、`AskGroupStream`、`CancelAIStream` | 个人回答逐段显示。群问答先提供查证进度，完成后一次返回结论和出处。停止仅对原连接生效。详见[流式问答与停止](gateway-api.md#流式问答与停止)。 |
| `ListAssistantThreads`、`GetAssistantHistory` | 使用 `cursor, limit`，后者还需 `thread_id`。按时间倒序返回本人已完成的长期历史。后者也可传 `thread_id, operation_id` 精确查询，不混用分页参数。 |
| `ClearAssistantHistory` | `thread_id, operation_id`。清除本线程的问答、偏好来源和未完成草稿，使在途生成失效。确认提交中可返回 `AI_BUSY`。已创建日程和其他线程的独立来源保留。 |

以下示例在本人同意后开启个人 AI 授权，用新会话检验口味是否可用。先展示第一条命令返回的说明。

```bash
state=$(command_api GetPersonalAI '{}' | jq -e .payload)
jq -r .usage_notice <<<"$state"
# 本人确认开启后再执行下列命令
command_api SetPersonalAI "$(jq -c --arg op "$(openssl rand -hex 16)" \
  '{operation_id:$op,enabled:true,expected_version:.version}' <<<"$state")" | jq .payload
thread=$(command_api StartAssistantThread '{}' | jq -er .payload.thread_id)
command_api AskAssistant "$(jq -nc --arg id "$thread" --arg op "$(openssl rand -hex 16)" \
  '{thread_id:$id,operation_id:$op,text:"我平时不吃辣"}')" | jq .payload
thread=$(command_api StartAssistantThread '{}' | jq -er .payload.thread_id)
question=$(jq -nc --arg id "$thread" --arg op "$(openssl rand -hex 16)" \
  '{thread_id:$id,operation_id:$op,text:"今晚吃什么？"}')
command_api AskAssistant "$question" | jq .payload
command_api GetAssistantHistory "$(jq -c '{thread_id,operation_id}' <<<"$question")" | jq .payload
```

**短期上下文**按用户和 `thread_id` 绑定，跨设备可延续。默认取 24 小时内最近 12 轮完整问答。同一线程同一时刻只处理一个新问题，操作号在账号内唯一。清空后再次提问请换操作号。重答从原问题之前恢复，不继承旧回答、工具调用或日历授权。已失效的偏好及依赖它的旧回答不得作为后续背景。

**自动记忆**只从开启后的个人助手对话中提取本人表达的稳定偏好。每轮最多 3 条，每账号最多 200 条，最后一次有效来源满 180 天后失效。简单偏好随完整回答提交，复杂候选后台提取并核对原话。重答、重放、失败和取消不增加来源。群聊、私聊、帖子、草稿、工具结果和模型回答均不作为来源。个人授权与群、空间的授权各自独立。

可直接说“这次别参考我的偏好”“我以后美式改加半糖”“忘掉我的口味”或“忘掉所有记忆”。明确遗忘不依赖模型。纠正先停用旧值，成功提交后才写新值。外部模型可能收到筛选后的原话和相关偏好。记忆额外预算为 4096 字节，整次请求还受 `context_bytes` 限制。详见[个人授权与兼容处理](gateway-api.md#对话与记忆)和[向量服务部署](operations.md#个人记忆与向量服务)。

### 工具和确认

| 工具 | 可执行范围 |
| --- | --- |
| `current_time` | 返回当前会话时区的日期与时间。 |
| `check_availability` | 仅本次 `allow_calendar_read=true` 时开放。查询本人最长 14 天区间，模型只收到忙或闲。 |
| `prepare_schedule` | 仅生成个人日程预览。要求带偏移的 RFC3339 起止时间、匹配的时区、标题和提醒方式。缺失信息或“八点”等时间歧义应先澄清。 |

模型不能指定账号、直接写日历或记忆、确认操作、发送消息、浏览任意群聊或执行任意服务调用。未知工具、额外参数和超出循环上限的工具调用会被拒绝。个人日历的冲突详情只返回给正在确认的本人。

1. 从问答的 `action` 核对类型、内容、时区和提醒。`pending` 草稿有效期为 10 分钟，绑定本人和不可变的预览内容。需修改时重新申请预览。
2. 本人决定后调用 `ConfirmAssistantAction` 或 `RejectAssistantAction`，传 `{"action_id":"action-…","expected_version":"1"}`。首次确认只传编号和版本，不能预先跳过冲突检查。不要根据模型返回的自然语言自动确认。
3. `calendar.needs_confirmation=true` 表示尚未创建日程。展示冲突并使用响应内新的 `action.version`，本人再次同意后以 `allow_conflicts=true` 确认。
4. 成功时 `action.status=confirmed`，`action.result_id` 为日程编号。并发确认共享同一项结果。超时或出现 `confirming` 时，在有效期内用完全相同的确认参数重试。过期时先查询个人日历，核对是否已有记录。

## 群输入补全

群设置只有“AI授权”一个开关，默认关闭。群主或管理员开启后，全体成员和之后入群的成员都可直接使用群内 AI 功能。关闭后丢弃在途建议，原消息、已提交的业务结果和本人仍有权查看的历史保留。

| 操作 | 参数和行为 |
| --- | --- |
| `GetGroupAI` | `conversation_id, membership_epoch`。返回 `group_enabled, group_version, can_manage, usage_notice`。`GetGroup` 的 `ai` 也包含本人视图。 |
| `SetGroupAI` | 群主或管理员提交群身份和 `operation_id, enabled, expected_version`，版本填 `group_version`。 |
| `SetMyGroupAI` | 仅兼容旧客户端。个人字段镜像群开关和版本，接口不能改变授权，新客户端无需调用。 |
| `CompleteGroup` | 当前群身份加 `text, draft_version`。草稿最长 1024 字符。响应为建议文字及原群、成员、草稿和群授权版本。 |
| `CancelCompletion` | `draft_version`。传当前版本或更高版本，继续输入、切换会话、放弃草稿时可主动取消。 |

`draft_version` 从正数开始，在同一登录会话内跨群、补全、改写、发帖隐私检查和招呼草稿严格递增。服务端只存版本、取消标识、账号会话及时间，不存草稿或候选文字。外发输入包括当前草稿和当前群允许读取的近期文本。过滤已撤回、本人已删除、附件和活动卡片，不带发送者字段、引用预览、其他会话、任何工具或私人记忆。文字自身可能含用户主动输入的姓名等信息。

补全草稿版本和取消状态按登录范围的摘要隔离，业务表不保存原始会话编号。发送给模型前、等待期间和返回前均会复查会话、配置、草稿版本、授权及引用消息可见性，失效时取消并丢弃。候选文字不会写入群消息。采纳前仍应比对当前会话及草稿版本，只有本人决定发送后才调用 `SendMessage`。

### 在体验群里验证授权和回看

用 [README](../README.md#发送第一条消息) 创建的体验群和测试账号执行。开启前先阅读 `usage_notice`。以下操作由群主或管理员执行一次，后续问答可换用其他成员自己的登录凭据和入群身份。仅在已启用模型的测试环境提交合成文字。

```bash
policy=$(command_api GetGroupAI "$scope" | jq -ec .payload)
jq '{can_manage, group_enabled, usage_notice}' <<<"$policy"
```

确认开启后，沿用刚才读取的版本。问答请求重试复用 `ask_group`，只回看时直接调用 `ListAIHistory`。

```bash
enable=$(jq -c --argjson ai "$policy" --arg op "$(openssl rand -hex 16)" \
  '. + {enabled:true,expected_version:$ai.group_version,operation_id:$op}' <<<"$scope")
command_api SetGroupAI "$enable" | jq .payload
info=$(jq -c --arg cid "$(openssl rand -hex 16)" \
  '. + {client_msg_id:$cid,text:"本周球赛报名周五 18:00 截止。"}' <<<"$scope")
command_api SendMessage "$info" | jq .payload
ask_group=$(jq -c --arg op "$(openssl rand -hex 16)" \
  '. + {operation_id:$op,question:"球赛报名什么时候截止？"}' <<<"$scope")
command_api AskGroup "$ask_group" | jq '.payload | {record_id,answer,points,sources}'
command_api ListAIHistory "$scope" | jq .payload
```
