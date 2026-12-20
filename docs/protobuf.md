# 服务端 Protobuf 协议

各服务的 `proto/` 和实现文件在同一目录。先打开 `service.proto` 查看 RPC，再按 `import` 找到请求、响应和嵌套消息。以[生活空间](../internal/services/space)为例，帖子、评论、通知和举报的消息各有一份源文件。

```text
internal/services/space/
├── proto/
│   ├── service.proto
│   ├── post.proto
│   ├── comment.proto
│   ├── notification.proto
│   ├── report.proto
│   └── *.pb.go
├── posts.go
├── comments.go
├── …
└── models.go
```

## 协议索引

| RPC 定义 | 消息文件 | 职责 |
| --- | --- | --- |
| [Auth](../internal/services/auth/proto/service.proto) | [session](../internal/services/auth/proto/session.proto) | 注册、登录、会话和令牌 |
| [User](../internal/services/user/proto/service.proto) | [profile](../internal/services/user/proto/profile.proto) | 资料、可见性和头像 |
| [Friend](../internal/services/friend/proto/service.proto) | [contact](../internal/services/friend/proto/contact.proto) | 好友、招呼、举报和私聊权限 |
| [Group](../internal/services/group/proto/service.proto) | [group](../internal/services/group/proto/group.proto)、[ai](../internal/services/group/proto/ai.proto) | 群组、成员、审计和 AI 授权 |
| [Message](../internal/services/message/proto/service.proto) | [message](../internal/services/message/proto/message.proto)、[timeline](../internal/services/message/proto/timeline.proto)、[context](../internal/services/message/proto/context.proto) | 同步发送、异步受理及查证、时间线和受限群上下文 |
| [MessageStore](../internal/services/message-store/proto/service.proto) | [store](../internal/services/message-store/proto/store.proto) | 内部读写、受理摘要校验、会话水位和摘要 |
| [Conversation](../internal/services/conversation/proto/service.proto) | [changes](../internal/services/conversation/proto/changes.proto)、[overview](../internal/services/conversation/proto/overview.proto) | 个人设置、增量同步和会话概览 |
| [Receipt](../internal/services/receipt/proto/service.proto) | [receipt](../internal/services/receipt/proto/receipt.proto) | 阅读区间和已读名单 |
| [Space](../internal/services/space/proto/service.proto) | [post](../internal/services/space/proto/post.proto)、[comment](../internal/services/space/proto/comment.proto)、[notification](../internal/services/space/proto/notification.proto)、[report](../internal/services/space/proto/report.proto)、[ai](../internal/services/space/proto/ai.proto) | 帖子、评论、站内通知、举报与空间 AI授权 |
| [Calendar](../internal/services/calendar/proto/service.proto) | [schedule](../internal/services/calendar/proto/schedule.proto)、[activity](../internal/services/calendar/proto/activity.proto)、[notice](../internal/services/calendar/proto/notice.proto)、[planning](../internal/services/calendar/proto/planning.proto) | 个人日程、群活动、候选确认、投票和通知可见性 |
| [Assistant](../internal/services/assistant/proto/service.proto) | [chat](../internal/services/assistant/proto/chat.proto)、[stream](../internal/services/assistant/proto/stream.proto)、[memory](../internal/services/assistant/proto/memory.proto)、[completion](../internal/services/assistant/proto/completion.proto)、[insights](../internal/services/assistant/proto/insights.proto)、[planning](../internal/services/assistant/proto/planning.proto)、[expression](../internal/services/assistant/proto/expression.proto) | 个人授权、会话与流式回答、群聊分析、活动提取、改写与空间辅助 |
| [ConfigCenter](../internal/services/config-center/proto/service.proto) | [model](../internal/services/config-center/proto/model.proto) | 内部模型配置快照 |
| [Recommendation](../internal/services/recommendation/proto/service.proto) | 同文件的 `CandidateQuery`、`Candidates`、`Feedback` | Space 内部获取有序候选和记录曝光、打开 |
| [Search](../internal/services/search/proto/service.proto) | [index](../internal/services/search/proto/index.proto) | 内部候选 ID、版本、会话覆盖进度及限权批量索引源 |

[共享协议](../internal/rpc/proto)只包含[网关权限](../internal/rpc/proto/access.proto)、[基础类型](../internal/rpc/proto/types.proto)和[会话类型](../internal/rpc/proto/conversation.proto)。网关、推送、投影及提醒等进程使用现有服务的协议。

## 生成和验证

在仓库根目录执行。只修改日程服务时可单独生成和检查。

```bash
make proto SERVICE=calendar
make proto-check SERVICE=calendar
go test ./internal/services/calendar/...
```

`SERVICE` 使用[服务目录](../internal/services)的名称，如 `message-store` 和 `config-center`。`SERVICE=common` 只生成共享协议。单服务生成会读取依赖，只写入所选服务的 `proto/`。修改公共消息或跨服务依赖后，运行全量检查。

```bash
make proto
make proto-check
make check
make chart
```

[生成脚本](../scripts/proto.sh)在临时目录编译，检查输出位置，再更新源文件旁的 `*.pb.go` 和 `*_grpc.pb.go`。请把生成文件和源协议一起提交。`make proto-check` 只比较文件，发现遗漏、残留或内容变化时返回失败。仓库中的代码使用 `protoc 3.12.4`、`protoc-gen-go v1.36.11` 和 `protoc-gen-go-grpc v1.5.1` 生成。

## 新增或修改协议

1. 每个服务使用独立的 `qingshu.<服务名>` 包。Protobuf 包名将连字符替换为下划线，Go 包名去掉连字符并加 `pb`。例如[消息存储](../internal/services/message-store/proto/service.proto)声明 `package qingshu.message_store;` 和 `option go_package = "qingbook/internal/services/message-store/proto;messagestorepb";`。
2. 导入路径从 `internal/` 算起。业务类型由所属服务定义，调用方按需导入消息文件。例如[助手](../internal/services/assistant/proto/chat.proto)使用 `import "services/calendar/proto/schedule.proto";`，通过 `qingshu.calendar.Appointment` 引用日程。修改已有消息时保留字段编号，删除字段后可用 `reserved` 防止编号误用。
3. RPC 统一放在各自的 `service.proto`。默认仅内部可见。公开方法需设置 `option (qingshu.common.access) = SESSION;` 或 `ANONYMOUS`。公开操作名须在网关内唯一。同步核对[网格授权](../deploy/chart/values.yaml)、[客户端网关接口参考](gateway-api.md)和调用方测试。
4. 新增服务时，在[服务清单](../internal/rpc/catalog.go)绑定协议和部署名，按需接入[客户端装配](../internal/rpc/clients.go)和[处理器注册](../internal/app/services.go)。已有服务添加方法后，网关会读取协议中的访问选项。
