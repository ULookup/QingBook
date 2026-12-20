# QingBook · 青书

青书是一套用 Go 编写的即时通讯服务端，支持单聊、群聊和多设备消息同步。客户端通过 HTTP 和 WebSocket 接入，还可以使用同一账号发布动态、管理日程、参加群活动或与 AI 助手对话。

[快速开始](#快速开始) · [接口文档](docs/gateway-api.md) · [部署与运维](docs/operations.md) · [Helm Chart](deploy/chart)

## 核心功能

| 功能 | 说明 |
| --- | --- |
| [即时通讯](docs/server.md#消息个人设置与回执) | 单聊与群聊、引用回复、提及、表情回应、撤回、已读回执和历史搜索 |
| [多端同步](docs/server.md#同步与故障处理) | 多设备登录、会话列表、离线消息补拉、未读计数和跨设备阅读进度同步 |
| [生活空间](docs/modules.md#生活空间) | 图文动态、评论、转发、收藏、发帖隐私提醒、评论摘要和招呼草稿 |
| [日程与活动](docs/modules.md#个人日程与群活动) | 圈选消息转日程、群活动报名、多人约时间、冲突改期和站内提醒 |
| [AI 助手](docs/modules.md#助手上下文和记忆) | 新会话、流式问答、自动记忆、草稿改写和输入补全 |

外部模型默认关闭。用户开启个人 AI 授权后，助手可以跨会话使用本人表达的稳定偏好。关闭会清除自动记忆，保留问答历史。助手提议的日程仍需本人确认。群主或管理员开启群设置里的“AI授权”后，全体成员可直接使用[群摘要、问答和翻译](docs/gateway-api.md#群聊分析与历史)。生成的历史仅本人可见。模型配置见[启用外部模型](docs/modules.md#启用外部模型)。

## 快速开始

本地运行需要 Go 1.25.6、C 编译器、GNU Make、Bash、OpenSSL 和带 Compose 插件的 Docker。

```bash
git clone https://github.com/ULookup/QingBook.git
cd QingBook
make run
```

`make run` 启动两个 Redis 实例，分别用于账号认证和读缓存。其余服务在一个 Go 进程中运行。默认仅监听本机，SQLite 数据库和媒体文件保存在 `.data/`，账号和会话保存在独立的 Redis 数据卷中。

在另一个终端检查服务状态。返回 `200` 即可接入。

```bash
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9090/readyz
```

### 发送第一条消息

下面的示例会注册一个本地账号、创建群聊、发送「你好，青书」并读取会话时间线。发送结果中的 `COMMITTED` 表示消息已保存。

<details>
<summary>查看可直接运行的 Bash 示例（需要 curl 和 jq）</summary>

```bash
base=http://127.0.0.1:8080
token=
command_api() {
  local op=$1 body=$2
  local headers=(-H 'Content-Type: application/json')
  if [[ -n "$token" ]]; then
    headers+=(-H "Authorization: Bearer $token")
  fi
  jq -nc --arg op "$op" --arg id "demo-$RANDOM" --argjson body "$body" \
    '{protocol_version:1, request_id:$id, operation:$op, payload:$body}' |
    curl -fsS "$base/api/command" "${headers[@]}" --data-binary @- |
    jq -ec 'if .code == "OK" then . else error(.code) end'
}

credentials=$(jq -nc --arg account "demo_$(openssl rand -hex 6)" \
  --arg password "$(openssl rand -hex 16)" \
  '{account:$account, password:$password, device_id:"desktop"}')
token=$(command_api Register "$credentials" | jq -er .payload.access_token)
group=$(command_api CreateGroup '{"operation_id":"create-1","name":"青书体验群"}')
scope=$(jq -c '.payload | {conversation_id, membership_epoch:.members[0].membership_epoch}' <<<"$group")
message=$(jq -c '. + {client_msg_id:"desktop-1", text:"你好，青书"}' <<<"$scope")

command_api SendMessage "$message" | jq .payload
command_api PullTimeline "$scope" | jq .payload
```

</details>

按 `Ctrl+C` 停止服务端，再运行 `docker compose -f compose.local.yaml down` 停止本地 Redis。再次执行 `make run` 可继续使用已有数据。

## 客户端接入

| 本地地址 | 用途 |
| --- | --- |
| `POST http://127.0.0.1:8080/api/command` | 注册、登录、刷新令牌和调用业务接口 |
| `ws://127.0.0.1:8080/ws` | 在长连接上调用已登录的业务接口，接收会话和个人数据变更通知 |

HTTP 和 WebSocket 使用相同的 JSON 命令格式。客户端收到会话变化通知后，使用 `PullTimeline` 从本地保存的序号继续拉取消息。断线重连也可沿用这一流程。

- [客户端网关接口参考](docs/gateway-api.md)列出全部公开命令、请求与返回字段、WebSocket 提示、错误处理和可运行示例。
- [账号、消息与同步](docs/server.md)说明联系人、群管理、消息收发和多端同步流程。
- [空间、日程与助手](docs/modules.md)提供各模块的接口参数和调用示例。
- [Protobuf 协议索引](docs/protobuf.md)列出各服务的 RPC 定义和消息类型。

## 部署方式

| 场景 | 运行方式 |
| --- | --- |
| 本地体验 | `make run` 使用 SQLite 和 Redis，适合单机运行和客户端接入。 |
| 多服务部署 | 在 Linux 上执行 `make stack`，通过 Docker Compose 启动双网关、独立服务、MySQL、Elasticsearch、Redis、Kafka、NATS 和 MinIO。网关端口为 `18080` 和 `18081`，使用 `make down` 停止服务并保留数据卷。 |
| [推荐与搜索](docs/operations.md#推荐与搜索) | 多服务部署默认启用独立帖子推荐服务。公开帖和会话历史优先通过 Elasticsearch 检索，索引不可用时自动回退到 MySQL，恢复后自动切回。 |
| Kubernetes | 使用 [Helm Chart](deploy/chart) 分别部署和扩缩容各服务，参阅 [Kubernetes 与 Istio 配置](docs/operations.md#kubernetes-与-istio)。 |

Compose 随附的凭据仅供本地使用。对外部署前请配置独立凭据、HTTPS 和 WSS，并将管理端口限制在内网。环境变量、数据库初始化、监控与备份要求见[部署与运维指南](docs/operations.md)。

需要异步受理消息或扩展存储容量时，请参阅 [Kafka 异步写入](docs/async-writes.md)、[消息分片迁移](docs/reshard.md)和 [MySQL 主从复制与恢复](docs/replication.md)。
