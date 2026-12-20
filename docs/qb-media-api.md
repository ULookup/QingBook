# 聊天图片、群资料与讨论串服务端接口

本页对应 QB07、QB13、QB14。命令使用[网关 v1 信封](gateway-api.md)，登录后调用 `POST /api/command`。图片和分片用 HTTP 传输，JSON 里的字节为标准 Base64。完整类型见 [media.proto](../internal/services/message/proto/media.proto)、[Send](../internal/services/message/proto/message.proto) 和 [Item](../internal/services/message/proto/timeline.proto)。

## 身份、提交与恢复

- 下文用「会话」表示请求字段 `conversation_id` 和 `membership_epoch`。群聊必须传当前入群代次，私聊使用 0。上传人和读取人由登录会话确定。上传、资料列表、每次分片操作和翻页都要传同一目标群的有效身份。
- 上传和发送共用同一个 `client_msg_id`。客户端先保存该编号，换端、网络超时或确认结果前保持不变。未绑定的上传在一小时后过期，重传不会续期。用同一账号、会话和编号换内容或代次会返回 `IDEMPOTENCY_CONFLICT`。超时先用 `GetSendResult(conversation_id, client_msg_id)` 查回执，这个查询不带代次。未提交且引用已失效时，用新编号重新上传。
- 图片和文件发送只传会话、`type`、`client_msg_id`、`upload_id`。服务端复核发言权、上传人、会话、代次、类型、编号、状态和期限。绑定、消息、资料索引和 `conversation.changed` 在同一事务写入。引用或状态错误不会产生序号、未读或推送。三类新消息都走同步 `SendMessage`，暂不支持 `EnqueueMessage`。
- 读取原件前后按来源消息复核权限。本人删除影响本人各端，撤回使全员失去读取权限。退群停止读取，重入后用新代次按普通历史可见性读取。离线副本无法远程收回。消息、提示和列表均不返回对象键或公开地址。

## QB07 聊天图片

| 命令 | 会话以外的请求字段 | 结果 |
| --- | --- | --- |
| `UploadChatImage` | `client_msg_id`、`image: {content_type, data}` | `upload_id, state, width, height, expires_at` |
| `SendMessage` | `type=image`、相同编号和上传引用 | 统一发送回执，消息带 `width, height` 和 `[图片]` |
| `GetChatImage` | `message_id, variant`，后者为 `thumb` 或 `full` | `content_type=image/jpeg` 和 `data` |

只接受 JPEG 和 PNG，声明的 MIME 需与实际内容一致。输入及全尺寸重编码结果各不超过 1 MiB，宽高各不超过 2048 像素。按 JPEG EXIF 方向转正，透明像素合成到白底，去元数据后只保存全尺寸 JPEG 和长边至多 256 像素的缩略图。取消待发图片只需停止提交，临时对象到期清理。上传未完成时用原参数重试，只有 `ready` 能发。上传成功后若禁言或离群，发送将重新拒绝。

## QB13 群聊 PDF

| 命令 | 会话以外的请求字段 | 结果和约束 |
| --- | --- | --- |
| `BeginChatFile` | `client_msg_id, name, size, digest` | 上传状态，含 `upload_id, chunk_size, missing_parts, expires_at` |
| `PutChatFilePart` | `upload_id, index, data, digest` | 分片序号从 0 开始，同片可重试，冲突拒绝 |
| `FinishChatFile` | `upload_id` | 缺片时返回 `VERSION_CONFLICT`，完整时校验、扫描并返回状态 |
| `GetChatFileStatus` | `upload_id` | 仅上传人可查，`uploading` 时返回仍缺少的序号 |
| `CancelChatFile` | `upload_id` | 未绑定时可取消，已绑定的消息使用 `Recall` |
| `SendMessage` | `type=pdf`、相同编号和上传引用 | 消息带 `[PDF]`、`file_name` 和 `file_size` |
| `ListGroupFiles` | 可选 `cursor, limit` | 按序号倒序返回 `files, next`，每项含 `message_id, seq, sender_id, server_time, name, size, digest` |
| `ReadChatFilePart` | `message_id, index` | `index, data, digest, has_more`，每片独立验权 |

单文件 1 字节至 8 MiB，每片 512 KiB，末片按剩余长度。文件名须以 `.pdf` 结尾，最多 120 个 Unicode 字符，拒绝路径分隔符、冒号、首尾空白、控制和格式字符。摘要为原始字节的 SHA-256 小写十六进制，申请和列表用整文件摘要，上传与读取分片用该片摘要。上传只在同群、同一上传人及同一代次内续传。下载完成后应再次核对总长度和整文件摘要。

`uploading → scanning → ready → bound` 是正常流程。取消、拒绝、过期、撤回分别为 `cancelled, rejected, expired, revoked`。只接受具备单段传统交叉引用表的单版本 PDF 1.0 至 1.7，表项上限 65536，校验对象偏移和编号。格式预检保守拒绝加密、脚本、嵌入、对象流、转义名称等内容，部分正常文档也可能被拒绝。此预检只负责缩小支持范围，必须另有扫描器明确放行。

在每个 MessageStore 实例或本地服务上配置 `QS_CLAMD_SOCKET` 为可访问的 clamd Unix 套接字路径，使用 INSTREAM，超时 4 秒。未配置、服务不可达、超时或未知结果均保持 `scanning`，无法发送、列出或下载。客户端退避后再次调用 `FinishChatFile` 发起检测，状态查询不会代为重试。扫描租约最长 30 秒，取消、过期或更新的租约都会阻止迟到结果生效。检测结束仅上传人收到 `file.scan_completed` 提示，需重新查询状态。

## QB14 群消息讨论串

1. 在可见群消息下调用 `SendMessage`，传会话、`client_msg_id, text, thread_root_id, reply_to`，可带 `mention_ids`。首条回复两个目标均为根消息，再回复时 `reply_to` 为直接父消息。根及父消息必须同群、可见且属于同一讨论。省略 `thread_root_id` 仍是普通引用。
2. 调用 `ListThread`，传会话和 `anchor_message_id`，可加 `cursor, limit`，返回 `root, replies, next, can_reply`。可从任一可见答复进入，回复按主线序号升序排列。根撤回或本人删除后无法用该根进入，从仍可见的回复进入时根为空且禁止追加。父回复失效时引用预览不可用，存留的子回复保留。
3. 讨论和主线共用同一消息、序号与未读。只对实际展示的消息调用 `ReportViewed`。资料页和讨论页每页默认 50 条，最多 100 条。个人隐藏可能使页内条目减少，即使本页为空也应按 `next` 继续。游标绑定账号、群、代次和列表或讨论根，不跨范围复用。
4. `GetThreadPreference` 传会话和 `root_mid`。请使用根消息编号，传子回复编号返回 `INVALID_ARGUMENT`。`SetThreadPreference` 另传 `mode, operation_id, expected_version`，首次版本为 0，后续沿用返回的 `version`。选项为 `default, subscribed, muted`。回复提交后，Conversation 消费 `thread.replied`，按订阅版本、身份、会话免打扰、关系及来源可见性复核，产生站内 `thread_reply`。换代默认不继承订阅。静音不影响主线未读和普通提及。

## 部署与边界

Message 服务的 10 个新网关命令调用 [MessageStore 内部 RPC](../internal/services/message-store/proto/service.proto) 时使用 `Store` 前缀，例如 `Message/UploadChatImage` 调用 `MessageStore/StoreUploadChatImage`。这 10 个内部方法只向 Message 放行。Conversation 单独调用 `MessageStore/CheckThreadRoot` 核对订阅目标。

- 网关设置 `QS_PAUSE_SHARING=true` 时，`GetBusinessCapabilities.paused` 包含 QB07 和 QB13。上传、续传、触发检测和发图发文件返回 `FORBIDDEN`。状态查询、读取、取消、撤回、普通消息和讨论串仍可用。
- 每个会话限制 512 MiB、4096 次有效上传，每个账号在该会话限制 64 MiB。计入图片两个版本、PDF 原始大小、已绑定及尚未清理的预留。每个 MessageStore 实例最多并行 1 次图片解码、2 次文件扫描和 8 次客户端分片读写。繁忙或配额不足返回 `RATE_LIMITED`。连接或对象存储短暂故障可重试，未完成检测不能绕过。
- 使用现有 MessageStore 迁移流程，在原分片增加 `chat_uploads, chat_parts, thread_replies`，沿用原会话路由。迁移前先停旧版写入，扩表后布局标识更新为 `fnv1a32-4096-v1-media1`，旧版服务无法识别。分片迁移包含附件和讨论索引，仍需接入相同的私有对象存储。冷热归档保留消息元数据，读取权限仍依据在线消息状态。
- 每分钟清理到期、取消或拒绝的暂存对象，每分片每轮最多 64 次上传，预留至少 30 秒供在途写入结束。保留重试识别记录。已撤回的绑定对象不再允许访问，物理清理和证据保留期限仍待 QB22 治理流程接入。当前未提供人工下架、申诉、扫描规则重检、剩余配额查询或讨论回复总数接口。对外开放前需落实这些治理条件和扫描器运维。
- [接口集成测试](../tests/qb_media_test.go) 经过真实网关、消息存储和后台订阅消费者。PDF 使用本地模拟 clamd 验证协议及失败处理，未验证生产病毒库。[存储测试](../internal/services/message-store/extension_test.go) 覆盖布局升级、分片迁移、旧引用回放和对象回收。
