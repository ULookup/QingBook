# 服务端部署与运维

[本地启动](../README.md#快速开始) · [独立虚拟机部署](standalone-vm.md) · [接口契约](server.md) · [主从恢复](replication.md)

## 服务与数据边界

各服务由各自的 `cmd/<name>` 启动。Gateway 对外提供 HTTP 和 WebSocket，域服务之间走 gRPC。浏览器或设备不能直接访问域服务、数据库、对象、事件总线和管理端口。

| 角色 | 数据归属与依赖 |
| --- | --- |
| `gateway` | 管理本机连接，按本机在线用户普通订阅 `notify.u.<user_id>` 与所属 `notify.batch.<bucket>`，同用户多连接复用订阅。依赖 Auth 和 Core NATS |
| `auth` | 账号、密码摘要、设备会话、令牌校验值和登录限额。依赖专用持久化 Redis，直接向 NATS 发布会话变化 |
| `user` | 资料及字段可见性、头像元数据。使用私有对象存储，Redis 可选 |
| `friend` | 单聊会话 ID、好友与私聊授权、申请、招呼、黑名单、限额和举报。后台重试未完成的招呼 |
| `group` | 群、申请和邀请、当前身份、角色、入群基线与操作审计 |
| `message` | 校验操作、调用权限服务、叠加个人隐藏与引用可见性。没有独立业务库 |
| `message-store` | 会话头、消息、事件、撤回、回应、幂等结果和归档索引。依赖私有对象存储 |
| `conversation` | 个人变更、设置、隐藏和会话投影，概览读取所属域最新状态 |
| `receipt` | 账号在每次成员身份下的实际阅读区间、阅读版本和名单快照 |
| `space` | 帖子与私有图片、互动、通知、举报和审核。依赖 Auth、Friend、Calendar 及私有对象存储 |
| `calendar` | 个人日程、活动、预览、征集与投票。依赖 Auth、Group 和 Message，进程内重试待发布卡片 |
| `assistant` | 助手会话、记忆来源、个人 AI 历史、待回应和草稿版本。通过 ConfigCenter 读取外部模型配置，依赖 Auth、Group、Message、Calendar、Space、Friend 的受限 RPC |
| `config-center` | 模型配置加密快照和变更审计。私有管理接口发布，只有 Assistant 有内部读取权限 |
| `push` | 消费 `qs-push`，按当前成员展开候选人，合并会话上界后只发布在线提示 |
| `recommendation` | 独立推荐库、排序、偏好和分页快照。仅 Space 调用，消费空间推荐主题 |
| `search` | 默认启用。通过只读账号访问 Elasticsearch，只向 Space 和 Message 返回候选及覆盖范围 |

另有九个可独立构建的后台入口，其中异步写入按需部署，检索索引随 Search 部署。

- `message-writer` 消费 `qs-message-writer`，按会话分批写入消息分片与 Outbox。只需要消息主库、Kafka、命令密钥和鉴权所需的服务访问权。详见[异步写入](async-writes.md)。
- `outbox-relay` 按 `QS_DOMAIN` 启动九份，分别使用所属域的数据库。ConfigCenter 和 Recommendation 不发布事件。Chart 给发布任务注入本域数据库凭据。消息分库时使用主库数组。领取已提交事件的短租约，发到 Kafka，确认后更新状态。每批最多 256 条，租约 30 秒。已确认记录保留约 24 小时，未确认记录不按时长删除。
- `search-indexer` 消费 `qs.events.v1`，通过 Space 和 MessageStore 的受限接口回源，按版本写入 ES。见[配置和故障恢复](#推荐与搜索)。
- `conversation-projector` 使用 Conversation 库和 `qs-conversation-projector` 消费组，按事件 ID 与用户去重。会话头取最大值。关系和成员事件用于通知刷新，当前访问权由所属域判定。
- `space-projector` 消费 `qs-space-projector`，投影好友申请、招呼举报和日程通知。`calendar-projector` 消费 `qs-calendar-projector`，处理退群、移除和解散。它们各自只需本域数据库与 Kafka。
- `memory-worker` 独立清理过期偏好，并向内网向量库同步和核对索引。只连接助手库和配置的内网向量服务。没有业务 RPC 入口、模型配置读取令牌或聊天模型凭据。
- `reminder-worker` 领取 Calendar 库中到期的参与记录，通过 Auth 和 Group 复查权限，将提醒和任务完成状态在同一事务中提交。任务租约为 30 秒。
- `archive-worker` 只使用 MessageStore 的库和私有桶，分段复制可归档的连续前缀。先回读并验证对象，再在事务里切换索引和清除热正文。并发归档在会话水位上校验竞争结果。撤回覆盖、个人隐藏及权限在读取时生效，私有历史对象本身可能仍含旧内容。

## 升级已有服务

升级生活空间前，请先按[推荐与搜索](#推荐与搜索)配置推荐库、专属主题和 Space Relay。

从使用 SQL 认证的版本升级时，需同步更新网关、业务服务、后台进程、NATS 权限和网格授权。建议使用新的 Compose 项目、新数据卷和独立子网，组合进程也使用新的数据目录与认证实例。旧版的账号、令牌和会话没有自动导入，旧认证库不会参与新请求。个人隐藏记录新增 `hidden_messages.seq`、版本索引与 `(uid, cid, seq, revision)` 覆盖索引。各消息分片的 `timeline_heads` 表新增 `last_mutation_seq`，表示最后一次改变已有消息的事件序号。若保留原数据，可在停写时以现有 `seq` 作为保守初值。`hidden_messages.seq` 需要按消息 ID 到所属分片核验并回填，不能用零值代替。助手补全水位表 `completion_heads` 改为以 `draft_scope` 标识草稿作用域。旧设备令牌失效后，无需保留旧草稿水位。程序不执行 `DROP DATABASE`，已有开发数据不会被启动脚本主动删除。需要保留数据的环境应先备份并处理原始用户 ID 与新身份库的映射，避免用空身份库接入已有业务库。

### 推荐与搜索

1. 为 Recommendation 建独立的逻辑库和账号，预建 `qs.recommendation.v1`。已有 Compose 开发卷可用 `docker compose exec -T mysql sh /docker-entrypoint-initdb.d/init.sh` 补建本地库和授权。为各进程配置本域的 `QS_MYSQL_DSN`，分别执行 `go run ./cmd/space migrate` 和 `go run ./cmd/recommendation migrate`。
2. 先更新全部 Space Relay，再启用新版本的 Space 写入，避免推荐信号发往通用主题。回滚时保留新版 Relay 直到这些待发事件全部确认。部署 Recommendation、Space 和 Gateway 后，用新版 Space 执行一次 `rebuild-recommendations` 回填历史数据。Compose 可运行 `docker compose exec -T space /service rebuild-recommendations`，单进程使用 `go run ./cmd/local rebuild-recommendations`。
3. 多服务部署默认使用 Elasticsearch 检索公开帖和会话历史。Space、MessageStore 和索引器需要相同的 `QS_INDEX_TOKEN`，使用至少 32 字节的独立随机可打印 ASCII 令牌，不含空格。仅为 Search 和索引器配置 `QS_ES_URL`、`QS_ES_USERNAME`、`QS_ES_PASSWORD`。生产环境使用 HTTPS，读写账号分离，`QS_ES_PREFIX` 保持一致。索引器启动时回填帖子和保留的历史消息，包括归档。全量核对间隔 `QS_SEARCH_RECONCILE_INTERVAL` 默认 24 小时，最短 1 分钟。
4. Helm 默认 `search.enabled=true,search.reads=true`。升级前先准备下表中的三个检索 Secret。已有集群可先设 `search.reads=false`，待回填完成、消费积压回落后开启读取。若暂不部署 ES，显式设置 `search.enabled=false` 可关闭两个检索服务并移除检索凭据依赖。独立进程在 Space 和 Message 设置 `QS_SEARCH_ENABLED=false` 可暂停读取并保留索引同步。
5. `make stack` 自动启动 ES、Search 和索引器。开发栈的 ES 仅连接私有网络，不向宿主机发布端口，关闭了身份验证，仅供隔离环境和合成数据使用。网段冲突时设置 `QS_ES_SUBNET`。单进程 `make run` 使用 SQLite，提供 `QS_ES_URL` 和 `QS_INDEX_TOKEN` 后自动启用 ES。

搜索服务只提供候选。业务服务仍从源库复核正文、版本和权限，并合并待同步的帖子和消息。零命中不会触发整页回退。连接失败、超时、索引未就绪或响应不完整时，当前查询用 MySQL 按原游标分页，下一次查询重新尝试 ES。权限、参数和限流错误直接返回。可通过 `qs_events_total` 的 `search_posts_indexed`、`search_history_indexed`、`search_posts_fallback`、`search_history_fallback` 和 `recommendation_fallback` 区分检索与推荐的运行情况。

## 认证与读缓存

**认证数据只能从专用 Redis 恢复。** 开发环境的 `auth-redis` 配置 `appendonly yes`、`appendfsync always`、`noeviction`，持久化在 `qs-auth` 卷。`make run` 使用 `compose.local.yaml` 的 `qs-local-auth` 独立卷，默认网段为 `10.204.178.0/28`，可通过 `QS_LOCAL_SUBNET` 调整。它保存永久账号、bcrypt 摘要与用户状态，以及带到期时间的设备、令牌校验值和配额。到达内存上限可能拒绝写入。认证失败、超时和数据缺失均不能用读缓存或 SQL 放行。默认开发库为单实例。

生产环境使用独立、受访问控制的可写主节点端点，应用支持 `rediss://`。当前多键脚本要求所有认证键位于同一主节点，不能直接连接分片 Redis Cluster，也不能从只读副本验会话。用独立凭据隔离 Auth 与其他应用，禁用外网访问，保护 AOF、备份及传输。检查主从状态、磁盘、AOF 写入和重写、内存余量及故障切换后的撤销一致性。Redis 的[持久化](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)、[淘汰策略](https://redis.io/docs/latest/develop/reference/eviction/)和[脚本语义](https://redis.io/docs/latest/develop/programmability/eval-intro/)分别影响耐久性、容量和并发控制。会话管理参见 [OWASP 指南](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html)。

- `/readyz` 对认证主节点执行有界探测。检查 `auth_redis_ready`、`auth_redis_failure` 和 `QingbookAuthRedisUnavailable`。`PING` 可用仍可能遇到拒写或连到空库，需同时核查认证错误。`auth_index_incomplete` 表示已知账号索引缺失或状态损坏。此时 writer 保留位点等待恢复，先核对连接的主节点与备份。
- Auth 容器内可由受信任管理员执行 `/service disable USER_ID` 或 `/service enable USER_ID`。禁用使原代次失效，再启用须重新登录。命令不通过网关公开。会话变化通知传输失败时，网关后续命令、推送与心跳仍校验当前凭据。
- 备份完整认证数据，并在隔离实例验证恢复。若恢复点早于最后一次已确认写入，先隔离流量并对账账号、禁用与撤销记录。无法证明历史会话状态时，作废受影响会话，再开放登录。禁止把旧快照直接提升为在线认证源。
- `redis` 是独立可淘汰的读缓存。`QS_READ_CACHE_URL=''` 可在 Compose 中关闭 Group、Conversation、MessageStore 和 Receipt 的缓存，用户头像仍可单独回源。发生故障约 1 秒内跳过缓存，再自动尝试。`QingbookReadCacheDegraded` 提示检查密钥、缓存可用性和回源压力。
- 每个服务独立使用 32 字节随机密钥的 64 位十六进制表示，可用 `openssl rand -hex 32` 生成。该服务各副本共用同一密钥。Compose 内的固定样例仅供本机开发。读缓存按当前版本选键，若 SQL 恢复、回滚或丢失提交的主从切换可能导致版本重用，需要先停旧进程，轮换相应 `QS_CACHE_KEY` 或切到干净的读缓存实例，再开放流量。禁止清理认证库来处理读缓存问题。

## 本地与配置

`make run` 使用专用认证 Redis、SQLite WAL 和私有目录，默认由 Compose 维护 `qingbook-local` 的回环 Redis 实例。设置 `QS_AUTH_REDIS_URL` 可使用现有的专用认证 Redis，并跳过 Compose 启动步骤。服务端默认监听 `127.0.0.1:8080` 与 `127.0.0.1:9090`。`make stack` 启动两个网关及全套依赖。Compose 使用项目名 `qingbook` 和本地开发密码，默认网段 `10.204.41.0/24`，冲突时在首次启动前设置 `QS_SUBNET`。各独立应用镜像基于 scratch，运行用户为 65532。`make build` 同时构建本地入口，`make linux` 生成无 CGO 的独立 Linux 服务，`make image SERVICE=friend` 仅构建一个镜像。

环境变量以 [config.go](../internal/app/config.go) 为准。时长使用 Go 格式，例如 `30s` 或 `720h`。以下为可调默认值。

| 环境变量 | 默认值与说明 |
| --- | --- |
| `QS_HTTP_ADDR`、`QS_ADMIN_ADDR`、`QS_GRPC_ADDR` | 独立进程分别使用 `:8080`、`:9090`、`:9000`。按角色开放相应端口。上游地址可用 `QS_AUTH_ADDR`、`QS_MESSAGE_STORE_ADDR` 等覆盖，默认 `<服务名>:9000`。短服务名建立新 TCP 连接时重新解析。显式 `dns:///`、完整域名和 IP 地址沿用指定目标 |
| `QS_TIMEOUT`、`QS_ALLOWED_ORIGIN`、`QS_TRUSTED_PROXY_HOPS` | 命令默认 5 秒。有 Origin 时默认校验同主机，可指定唯一来源。默认信任 0 跳，只有全部流量经可信代理且确认其 X-Forwarded-For 追加方式后，才设置从右数的可信跳数 |
| `QS_MYSQL_DSN`、`QS_DB_MAX_OPEN`、`QS_AUTO_MIGRATE` | 持有关系数据的独立角色必须配置本域 DSN。每进程每库默认最多 20 个连接，Chart 默认 16。默认启动时由 GORM 补建缺失的表。预建表后可设 `QS_AUTO_MIGRATE=false` |
| `QS_BCRYPT_COST`、`QS_ACCESS_TTL`、`QS_REFRESH_TTL` | 默认 11、2 小时、720 小时。刷新令牌受会话最晚到期时间限制 |
| `QS_LOGIN_LIMIT`、`QS_REGISTER_LIMIT` | 默认每分钟每账号登录 20 次、每来源注册 20 次。登录另有来源限额，为账号限额的 10 倍。Compose 每来源默认 200 次，可用同名变量调整 |
| `QS_CONTACT_SENDER_LIMIT`、`QS_CONTACT_RECIPIENT_LIMIT` | 新招呼与申请合计每分钟每发送方 30 次、每接收方 60 次 |
| `QS_MAX_MEMBERS`、`QS_RECALL_TTL`、`QS_SNAPSHOT_TTL` | 群上限 2000，可下调。撤回默认 2 分钟，`0s` 表示不设时限。读者快照默认 2 分钟 |
| `QS_HOT_TTL`、`QS_ARCHIVE_INTERVAL`、`QS_PRUNE_EVENTS` | 720 小时、空闲轮询 1 分钟、默认关闭旧事件裁剪。开启裁剪前，终端必须支持 `SNAPSHOT_REQUIRED` |
| `QS_OUTBOX_MAX_PENDING` | MessageStore 每 5 秒采样，达到默认 100 万条未发布事件时限制新的发送和回应。核对已提交结果、幂等重放、撤回和查询仍可用。按实际磁盘预算下调并预留在途空间 |
| `QS_KAFKA_BROKERS`、`QS_KAFKA_TOPIC` | 发布和消费进程传入以逗号分隔的 broker 地址。默认主题 `qs.events.v1`，必须事先创建。Compose 使用 8 分区、单副本 |
| `QS_RECOMMENDATION_TOPIC` | 默认 `qs.recommendation.v1`，单独预建，Space Relay 发布、推荐服务消费 |
| `QS_SEARCH_ENABLED`、`QS_INDEX_TOKEN`、`QS_ES_*` | Space 和 Message 默认启用 ES 读取。检索凭据按[角色分开注入](#推荐与搜索) |
| `QS_ASYNC_WRITES`、`QS_WRITE_KEYS` | Message 和组合入口默认关闭异步受理。writer 必须启用。密钥串仅在相关角色注入，首个密钥用于生产 |
| `QS_WRITE_TOPIC`、`QS_WRITE_PARTITIONS`、`QS_WRITE_MAX_LAG` | 独立命令主题 `qs.message-writes.v1`，默认 8 分区、积压软上限 100000。组名 `qs-message-writer`。分区数须与预建主题一致 |
| `QS_MESSAGE_PRIMARY_DSNS`、`QS_MESSAGE_TABLES` | 有序主库 DSN JSON 数组，优先于 `QS_MYSQL_DSN`。表数默认 1，库数与表数各为 1～64 的 2 的幂 |
| `QS_MESSAGE_REPLICA_DSNS` | 可选、与主库下标配对的监控 DSN 数组。仅 MessageStore 或组合进程读取，不参与业务路由 |
| `QS_NATS_URL`、`QS_AUTH_REDIS_URL` | Gateway、Push、Auth 分用最小权限的 NATS 凭据。Auth 必须连接专用持久化 Redis，组合进程也需要认证 Redis |
| `QS_REDIS_URL`、`QS_CACHE_KEY` | 前者是可选的读缓存地址。Group、Conversation、MessageStore、Receipt 开启缓存时需配密钥。User 的头像对象键缓存单独按内容校验，TTL 10 分钟 |
| `QS_WRITE_MAX_PARTITION_LAG`、`QS_WRITE_MAX_CONVERSATION_LAG`、`QS_WRITE_MAX_PENDING_AGE` | 默认单分区 4096 条、单会话每生产者 1024 条、分区最老未决 4 秒。观察值达到上限即拒绝继续受理该范围的命令 |
| `QS_RECEIPT_BATCH`、`QS_RECEIPT_WINDOW` | 同一群已读默认在 1 毫秒内合并至多 32 个请求，最高 128 个、50 毫秒。`0s` 或单条可关闭等待。单个请求最多 100 个消息 ID |
| `QS_S3_ENDPOINT`、`QS_S3_BUCKET`、`QS_S3_TLS`、`QS_S3_ACCESS_KEY`、`QS_S3_SECRET_KEY` | Endpoint 只填主机及端口，默认 TLS 开启，桶默认 `qingbook`。预建私有桶。User、Space 与 MessageStore 可用各自桶和独立凭据，归档任务与 MessageStore 必须使用同一桶 |
| `QS_CONFIG_MASTER_KEY`、`QS_CONFIG_ADMIN_TOKEN`、`QS_CONFIG_READ_TOKEN` | 默认均空。启用时配置中心持有三项，Assistant 仅持有读取凭据。前者是 32 字节随机密钥的标准 Base64，后两项是互异的至少 32 字符随机令牌 |
| `QS_MEMORY_QDRANT_URL`、`QS_MEMORY_ENCODER_URL` | 可选，配套设置两项服务的地址及各自的访问凭据。详见[个人记忆与向量服务](#个人记忆与向量服务) |
| `QS_MODERATION_TOKEN` | 默认空，关闭审核管理路由。启用时仅注入 Space，使用另一枚至少 32 字符的令牌 |
| `QS_AI_CONCURRENCY`、`QS_REMINDER_INTERVAL` | 每个 Assistant 实例默认允许 16 条在途推理，范围 1～512。提醒任务默认每秒轮询，最短 100 毫秒 |
| `QS_OTLP_ENDPOINT`、`QS_TRACE_SAMPLE` | 默认不外发追踪，采样比 0.05。启用时填写含 `/v1/traces` 的 OTLP HTTP 地址 |

## 个人记忆与向量服务

个人 AI 授权默认关闭。普通对话和群 AI 授权各自独立。用户开启个人授权后，Assistant 用助手库保存有效偏好及其来源。模型配置中的 `memory_limit` 新默认值为 12，已发布配置保留原值。设为 0 可暂停召回和自动学习，保留设置、遗忘、历史及后台清理。要回退流式显示，客户端可对新问题使用原整包命令。

**升级顺序**

1. 由 `assistant migrate` 或服务自动建表创建 `assistant_personal_ai`、`assistant_memory_facts`、`assistant_memory_sources`、`assistant_memory_jobs` 和 `assistant_turn_receipts`。启动迁移只创建缺失表。旧手动记忆不迁入新表，也不据此推断用户已同意。旧数据按既定告知与保留政策另行处理。
2. 更新服务网格方法白名单、Auth 和 Group，再排空旧版 Assistant 与 Gateway。更新 Assistant、`memory-worker` 和 Gateway 后才启用客户端入口，避免在新旧协议间混用授权。后台提取只保存来源标识和登录摘要，由 Auth 的内部 `CheckLearningOrigin` 校验原登录。日程操作仍由用户确认。
3. **未启用向量服务时也运行 worker。** 关键词和明确的偏好即可工作。每个 Assistant 副本串行处理后台提取，单次最多 12 秒，每账号每 24 小时最多 20 次额外请求。失败最多尝试 5 次。过期校验在读取时立刻生效，后台每分钟清理一批。关闭个人授权后自动记忆在助手库立即失效，向量删除持续重试。

**后台数据库账号**　`memory-worker` 不执行自动迁移。建表完成后为它配置独立的数据库账号，启动时会核对下列五张表是否可访问。Helm 通过 `qingbook-memory-worker` 注入连接串。本地 Compose 默认复用开发库账号，设置 `QS_MEMORY_MYSQL_DSN` 可切换到受限账号。

| 助手库表 | 后台账号所需权限 |
| --- | --- |
| `assistant_personal_ai` | `SELECT`、`INSERT`、`UPDATE` |
| `assistant_memory_facts` | `SELECT`、`DELETE` |
| `assistant_memory_sources` | `SELECT`、`DELETE` |
| `assistant_memory_jobs` | `SELECT`、`INSERT`、`UPDATE`、`DELETE` |
| `assistant_turns` | 仅对 `uid`、`operation_id`、`thread_id`、`created_at` 四列授权 `SELECT`，用于核对来源。无需读取问题、回答或操作详情 |

**可选的向量检索**

- 内网部署独立 Qdrant 和 Text Embeddings Inference。准备 [BGE small 中文 v1.5](https://huggingface.co/BAAI/bge-small-zh-v1.5) 的本地模型目录，包含权重、配置、分词器和池化配置。编码器使用 CLS 池化和 512 维向量。Assistant 与 worker 均读取 `QS_MEMORY_ENCODER_URL` 和 `QS_MEMORY_ENCODER_KEY`，编码服务不持有外部聊天模型密钥。
- `QS_MEMORY_QDRANT_URL` 和编码器地址只填内网源地址，推荐使用 TLS。连接仅允许私网或回环地址，不跟随重定向，不走代理。`QS_MEMORY_QDRANT_KEY` 在 Assistant 容器挂载只读凭据，在 worker 容器挂载写入和管理该集合的凭据。三枚服务密钥各自独立，使用至少 16 字节可打印 ASCII 随机值。不要把这些服务、管理端口或快照暴露在公网。
- 每个环境使用自己的专属集合，默认 `qingbook_bge_zh_v15`。可通过 `QS_MEMORY_COLLECTION` 指定同一编码版本的集合名。worker 会建集合和账号、授权版本索引，按天补查缺失向量并分批扫描无对应事实的旧点。**禁止与其他数据共用集合**，扫描到的孤立点会被清理。切换集合前，先确认旧集合的删除任务已完成，并处理残留快照。
- 在线查询限时 250 毫秒，向量候选最多 32 条。故障时按账号内的有效事实和关键词降级，无权或缺失来源的内容不能进入模型。向量库只存随机编号、向量、不透明账号标识和授权代次。恢复备份时先隔离读写、恢复助手库并核对删除状态，再由 worker 重建向量。
- Compose 使用 [compose.memory.yaml](../compose.memory.yaml)。预先设置 `QS_MEMORY_ENCODER_MODEL_DIR` 为本地模型绝对目录，并通过私有环境注入 `QS_MEMORY_ENCODER_KEY`、`QS_MEMORY_QDRANT_READ_KEY`、`QS_MEMORY_QDRANT_WRITE_KEY`。单入口在基础文件后叠加该文件。双入口还需[第二副本覆盖文件](../compose.memory-replicas.yaml)，顺序如下。

```bash
docker compose -f compose.yaml -f compose.replicas.yaml \
  -f compose.memory.yaml -f compose.memory-replicas.yaml config -q
```

Helm 默认 `memory.enabled=false`。启用时在 [values](../deploy/chart/values.yaml) 设置 `memory.qdrantURL` 和 `memory.encoderURL`，包含协议、主机名及端口。`memory.readerSecret` 和 `memory.writerSecret` 分别提供 `QS_MEMORY_QDRANT_KEY`，`memory.encoderSecret` 提供 `QS_MEMORY_ENCODER_KEY`。Chart 不代建独立向量库和编码器。组合进程 `local` 同时扮演两种角色，若启用向量服务，需使用测试集合及其可写凭据。

**向量服务联调**　使用专用临时空库和内网测试实例。将临时库连接串放进 `QS_TEST_MEMORY_MYSQL_DSN`，分别用 `QS_TEST_MEMORY_QDRANT_URL`、`QS_TEST_MEMORY_WRITE_KEY`、`QS_TEST_MEMORY_READ_KEY` 和 `QS_TEST_MEMORY_ENCODER_URL`、`QS_TEST_MEMORY_ENCODER_KEY` 提供测试地址与密钥。在项目根目录运行以下命令。测试在空库创建表，使用随机集合验证跨账号隔离、撤权、删除和索引修复，结束时删除测试集合。不要指向业务库。

```bash
QS_TEST_MEMORY_LIVE=1 go test -race -tags=memorylive -run '^TestMemoryLive$' -count=1 ./internal/services/assistant/vector
```

## 数据库初始化

11 个 SQL 域分别持有独立的 MySQL 8 逻辑库，消息域可使用多个主库。先准备库和本域账号，本地 Compose 由 [init.sh](../deploy/mysql/init.sh) 创建开发库、用户并授权。GORM 按[各服务登记的模型](../internal/app/services.go)和[共享模型](../internal/platform/models.go)建表。MySQL 使用 InnoDB 和 `utf8mb4_bin`。例如 MessageStore 的字段和索引在[消息存储模型](../internal/services/message-store/models.go)中定义。

`migrate` 只连接数据库，完成后退出，无需对象存储、消息队列或其他服务。按运行环境选用相应命令。

| 运行环境 | 命令与范围 |
| --- | --- |
| 本地开发 | `go run ./cmd/local migrate` 为全部 SQL 域建表。默认使用 `QS_DATA_DIR` 下的 SQLite。若设置 `QS_MYSQL_DSN`，必须包含 `{domain}`，服务名中的连字符会转为下划线 |
| 独立服务 | 注入本域的 `QS_MYSQL_DSN` 后执行 `go run ./cmd/space migrate`，只初始化生活空间。其他 SQL 服务替换命令中的 `space` |
| Compose | 启动 MySQL 并构建服务镜像后，运行 `docker compose run --rm --no-deps space migrate` |
| 已部署的镜像 | 用对应服务的镜像和迁移账号一次性运行 `/service migrate` |

生产环境建议由本域迁移账号预建表，需要该库的 `CREATE` 权限。随后将服务与后台任务设为 `QS_AUTO_MIGRATE=false`，运行账号只需本域的 `SELECT`、`INSERT`、`UPDATE`、`DELETE`。Helm 部署可传入 `--set-string env.QS_AUTO_MIGRATE=false`。显式执行 `migrate` 时会忽略这个开关。

启动和一次性命令都使用 GORM Migrator，只创建缺失的表及其索引。重复执行保留已有数据，也不会为已有表自动增删字段或调整索引。修改现有表时，需先备份数据，再单独安排兼容的结构迁移。

已初始化的消息布局缺表或代次不一致时拒绝启动。首次升级原 1×1 库须先备份并执行 `message-store migrate`。换库数、表数或主库顺序须执行[停写迁移](reshard.md)。总连接预算包括滚动升级额外实例、九组发布任务、三组投影、提醒、归档和 writer。每个消息主库都要计入各 MessageStore、writer、归档和消息 Relay 实例的连接池上限，另留迁移和探测余量。

### 隔离的异步开发栈

`make async-stack` 使用 `qingbook-async` 项目和 `10.204.52.0/24` 网段，默认全采样。启动前可设置 `QS_ASYNC_PROJECT`、`QS_SUBNET`、`QS_TRACE_SAMPLE`。端口与默认栈相同。初次启动生成 `.data/<项目名>.keys`，已有卷而无密钥时拒绝自动生成。重启前恢复原密钥或显式导出 `QS_WRITE_KEYS`，不要使用 `docker compose config` 将密钥输出到共享日志。

`make async-overview`、`make async-rate`、`make async-burst` 分别验证列表、持续写入和群推送。`make async-test` 验证双网关，`make async-trace` 验证追踪与实际查询，`make async-load` 执行受理、查证和补拉压测，`make async-drill` 会短时中断 writer、认证 Redis、MessageStore RPC、Kafka、一个消息主库和一台从库的 SQL 线程。`make async-down` 保留卷。`make test-replication` 另起四个临时 MySQL，包含中断接收线程、强制终止从库、同卷恢复和分表迁移。`make test-write-queue` 另起临时 Kafka 验证消费组和保留位点。仅在可直连 Docker 网桥的专用 Linux 主机运行。

启动时可设 `QS_ASYNC_WRITERS=2` 指定 writer 数量，允许 1 至 8 个，默认 1。需要两个固定 RPC 路径时，全程设置 `QS_ASYNC_REPLICAS=1`。手工组合时以 `compose.yaml`、`compose.replicas.yaml`、`compose.async.yaml`、`compose.storage.yaml`、`compose.storage-async.yaml` 为序，并打开 `--profile replicas`，确保第二组 Message 和 MessageStore 使用同一主题、密钥和分片布局。监控依次叠加 `compose.observe.yaml`、`compose.async-observe.yaml` 和双入口专用的 `compose.replicas-observe.yaml`。

首次使用空项目时可全程设置 `QS_ASYNC_ISOLATED=1`，最后叠加 [独立域库](../compose.isolated.yaml)，需要支持 `!override` 的 Docker Compose。群与已读的服务和 Relay 各自连接对应主库。消息主库缓冲池默认 256 MiB，从库 64 MiB，新域库各 128 MiB。可配置 `QS_PRIMARY_BUFFER_POOL`、`QS_DOMAIN_BUFFER_POOL`、`QS_GROUP_MAX_OPEN`、`QS_RECEIPT_MAX_OPEN`。数据库布局与卷绑定，已有卷不能直接切换该开关。`make async-stack` 通过 Compose 卷标签检查已有项目的布局。隔离面向资源竞争，单机上仍共享 CPU、内存和磁盘。

### 本地双节点验收

`make test-cluster` 调用[隔离集群脚本](../scripts/test-cluster.py)，需要 Linux、Go、Docker Compose、Python 3、kind、kubectl 和 Helm 3。测试使用临时 kubeconfig 和 `kindest/node:v1.32.5` 节点镜像创建 Kubernetes 集群，使用一个控制节点和两个工作节点。保留足够的可用内存和镜像导入空间。默认网桥 `10.204.180.0/24`，冲突时可用 `QS_CLUSTER_PREFIX=10.204.214 make test-cluster`，另需预留 Pod 网段 `10.225.0.0/16` 和 Service 网段 `10.226.0.0/16`。

脚本构建独立标签的镜像，启动临时中间件，用最小范围的 Secret 为各角色提供本地连接。安装时开启读缓存、异步写入、分表和严格的跨节点副本分布，使用固定副本数并关闭网格。检查就绪与部署位置后，只转发两个网关到动态分配的回环端口，执行 HTTP 集成和 128 设备在线验收。正常退出或捕获错误后清理本轮集群、测试项目、数据卷、网络和独立标签。测试不需要现有集群，不能用它验证跨机带宽或生产环境中的伸缩控制器。

## Kubernetes 与 Istio

[Chart](../deploy/chart) 管理应用、服务账号、路由和伸缩资源。为每个环境准备专用命名空间。安装前先准备 Istio 控制面与入口、Metrics Server、KEDA、MySQL 8、Kafka、Core NATS、专用认证 Redis 及私有 S3 兼容存储。读缓存可选。Chart 不会创建数据库、凭据、证书、Kafka 主题或集群级控制器。

1. 在镜像构建机执行 `make images REGISTRY=registry.example.invalid/qingbook TAG=<不可变版本>`，再通过发布流水线把各镜像上传至实际私有仓库。替换占位仓库、域名和证书名。更新单个角色可用 `workloads.<角色>.tag`。
2. 创建 `qingshu` 命名空间并在安装应用前启用 sidecar 注入。已有按修订版本注入的集群使用对应标签。检查 `mesh.ingressSelector`、`mesh.ingressIdentity`、`mesh.monitorIdentity`、`mesh.trustDomain`、`mesh.clusterDomain` 与集群一致。TLS Secret 在入口网关所在命名空间提供。
3. 由密钥管理系统创建下表中的 Secret，键名使用上文的环境变量全名。不要把明文写入 Git。Chart 的 `env` 会覆盖同名 Secret 键。密钥更换后滚动重启对应角色与任务。
4. 在私有 values 文件设置 `registry`、`tag`、`mesh.host`、`mesh.credentialName`、`kafka.brokers` 和 `kafka.topic`。Kafka 目前用无 SASL 的客户端连接，Compose 仅适用于隔离网络。生产应先提供受保护的 broker 接入层，按环境落实传输加密和访问控制。Gateway 和 Push 使用不同 NATS 账号，授权范围见 [server.conf](../deploy/nats/server.conf)。
5. 参考下面的命令先渲染校验，再安装。先确认 `kubectl` 指向预期集群。示例假定已有 `qingshu` 命名空间和 `environment.yaml`。

| Secret | 应包含的键 |
| --- | --- |
| `qingbook-auth` | `QS_AUTH_REDIS_URL` 和 `QS_NATS_URL`，只发布 `notify.u.*`。没有 SQL 迁移和 Auth Relay |
| `qingbook-cache-<role>` | `readCache.enabled=true` 时，分别为 `group`、`conversation`、`message-store`、`receipt` 配置 `QS_REDIS_URL` 和 `QS_CACHE_KEY`。后台任务不接收这些密钥 |
| `qingbook-friend`、`qingbook-group`、`qingbook-conversation`、`qingbook-receipt` | 各自的 `QS_MYSQL_DSN`，例如 `账号:口令@tcp(mysql.internal:3306)/qs_friend?tls=true` |
| `qingbook-user` | `QS_MYSQL_DSN`、`QS_S3_ENDPOINT`、`QS_S3_BUCKET`、`QS_S3_ACCESS_KEY`、`QS_S3_SECRET_KEY`，可选 `QS_REDIS_URL` |
| `qingbook-message-store` | 与 User 同名的四个 S3 键，使用归档桶凭据。单库再配置 `QS_MYSQL_DSN` |
| `qingbook-message-primaries` | 启用 `messageStorage.sharded` 时提供 `QS_MESSAGE_PRIMARY_DSNS`，仅注入存储、writer、归档和消息 Relay |
| `qingbook-message-replicas` | 启用 `messageStorage.monitorReplicas` 时提供 `QS_MESSAGE_REPLICA_DSNS`，只注入存储服务 |
| `qingbook-write-queue` | 启用 `asyncWrites.enabled` 时提供 `QS_WRITE_KEYS`，只注入 Message 和 writer |
| `qingbook-space` | `QS_MYSQL_DSN`、与 User 同名的四项 S3 配置及可选 `QS_MODERATION_TOKEN` |
| `qingbook-recommendation` | `QS_MYSQL_DSN`，仅指向推荐库 |
| `qingbook-index-reader`、`qingbook-search`、`qingbook-search-indexer` | 默认需要，分别保存专用源接口令牌和独立 ES 读、写账号，详见[检索部署](#推荐与搜索) |
| `qingbook-calendar` | `QS_MYSQL_DSN` |
| `qingbook-assistant` | `QS_MYSQL_DSN` 和启用推理所需的 `QS_CONFIG_READ_TOKEN` |
| `qingbook-memory-worker` | `QS_MYSQL_DSN`，指向助手库的[受限后台账号](#个人记忆与向量服务) |
| `qingbook-config-center` | `QS_MYSQL_DSN`，启用时再提供 `QS_CONFIG_MASTER_KEY`、`QS_CONFIG_ADMIN_TOKEN` 和 `QS_CONFIG_READ_TOKEN` |
| `qingbook-gateway` | `QS_NATS_URL`，只订阅 `notify.u.*` 和 `notify.batch.*`。可设置 `QS_ALLOWED_ORIGIN` 和 `QS_TRUSTED_PROXY_HOPS` |
| `qingbook-push` | `QS_NATS_URL`，只发布 `notify.u.*` 和 `notify.batch.*` |

```bash
make chart
helm template qingbook deploy/chart -n qingshu -f environment.yaml |
  kubectl apply -n qingshu --dry-run=server -f -
helm upgrade --install qingbook deploy/chart -n qingshu -f environment.yaml --wait --timeout 5m
kubectl -n qingshu get deployment,pod,service,hpa,scaledobject
kubectl -n qingshu get endpointslice -l kubernetes.io/service-name=gateway
```

默认按主机名为同一角色的副本设置软分布约束。多节点环境可选 `placement.required=true`，按[节点拓扑约束](https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/)设置 `minDomains: 2` 和 `nodeTaintsPolicy: Honor`，最大倾斜为 1。严格模式建议使用 Kubernetes 1.30 或更新版本并启用节点纳入策略。只剩一台符合条件的节点时，同一角色的第二个副本将等待可用节点。使用 `kubectl get pods -o wide` 核对实际分布。将 Group 与 Receipt 的 DSN 分配到独立 MySQL，消息主库和副本分别规划独立故障域。writer 数量同时受 Kafka 分区数、业务热点及可用数据库容量限制。

Istio 只将 `POST /api/command` 与 `GET /ws` 引至 Gateway。应用采用严格 mTLS，内部 RPC 由调用方服务账号和方法白名单约束。每个 gRPC 域使用 Kubernetes 服务名，服务网格按请求负载分配，不自动重试写命令。`mesh.enabled=false` 会取消这些网格资源，不能把明文内部 gRPC 暴露给非受信方。

**AI 功能升级。** 服务启动按各域的 `Models` 创建缺失表。关闭 `QS_AUTO_MIGRATE` 的环境应先按[助手](../internal/services/assistant/models.go)、[日历](../internal/services/calendar/models.go)、[空间](../internal/services/space/models.go)的定义完成建表。新增 `assistant_turn_memories`、`assistant_ai_results`、`assistant_requests`、`expression_drafts`、`calendar_plans`、`calendar_polls`、`calendar_poll_voters`、`space_ai_policies`。同步部署 [RPC 白名单](../deploy/chart/values.yaml)。先更新认证、存储、会话、群、好友、空间、消息和日历服务，再更新助手及网关。滚动升级时，先排空旧版助手，防止旧清理任务删除过期问答。

群授权沿用群级策略，旧个人记录不再参与判权。升级后原本已开启群开关的群向全员生效，发布前应向群成员说明变化。原库中仍存在的已完成问答继续保留，升级前已清理的问答无法恢复。历史正文和个人数据需要纳入相应域的访问控制和备份范围。关闭外部推理不会清空历史。

**模型与审核的管理通道。** 开发模式使用回环地址，`make run` 两项共用 `9090`，Compose 分别为 `19091` 和 `19092`。集群中保持管理端口私有，具备相应操作权限的管理员可临时使用 `kubectl -n qingshu port-forward deployment/config-center 19091:9090` 或 `kubectl -n qingshu port-forward deployment/space 19092:9090`。接口另验相应令牌。禁止将管理路径加入公网路由。需要限制外连时，只给 Assistant 放行经审批的供应商 HTTPS 出口及必要的 DNS，按集群出口策略配置。详见[配置与审核示例](modules.md)。

**灰度与回退。** 在 `mesh.enabled=true` 时配置 `canary.enabled=true`、`canary.tag` 和 `canary.weight`（0～100）后，第 2 版 Friend 独立部署并复用兼容的数据格式。先低权重比较 v1、v2 的错误比率、在途请求与时延。异常时先将权重调回 0，再停用灰度。其他角色可分别滚动升级。缩容或重启 Gateway 时，进程先撤销就绪状态，再分批请求终端重连。排查时核对已提交编号与补拉游标，旧 WebSocket 不会自动迁移到新 Pod。

启用异步和 2×4 布局的渲染检查如下。两个主库及对应副本地址由 Secret 提供。Chart 不代建数据库或 Kafka 主题。按[上线顺序](async-writes.md#部署和回退)迁移并验证后再开放客户端入口。

```bash
helm template qingbook deploy/chart -n qingshu \
  --set asyncWrites.enabled=true,messageStorage.sharded=true,messageStorage.tables=4,messageStorage.monitorReplicas=true
```

## 指标、追踪与伸缩

`make observe-check` 使用与 Compose 相同的 Prometheus 镜像检查配置和[告警样例](../deploy/observe/alerts.test.yml)。开发栈按 DNS 的各个 A 记录独立抓取 writer。Kubernetes 仍按 Pod 抓取。排查异步问题时先区分受理耗时、排队、权限检查、主库写事务、消费位点提交与事件投影。`qs_kafka_committed_lag` 每 10 秒按业务事件消费组采样，仅在 `qs_kafka_committed_lag_valid=1` 时使用。写入主题的积压与停滞另见[异步监控](async-writes.md#负载与告警)，主从指标参见[复制探针](replication.md)。

`qs_rpc_client_requests_total` 按调用方抓取标签 `service`、逻辑目的服务 `destination`、协议方法 `operation` 和 gRPC 状态 `code` 区分调用结果。连接中断或拨号失败时，下游可能没有请求记录。先从错误面板定位调用方向，再看对应服务的请求量、就绪状态和跟踪。`QingbookMessageRPCFailures` 对调用 Message、MessageStore 及 writer 外呼时重复出现的不可用、超时、协议和内部错误告警。业务拒绝另看发送终态指标。

所有应用的管理端口提供 `GET /livez`、`GET /readyz` 和 `GET /metrics`。ConfigCenter 和 Space 仅在配置独立凭据后额外注册各自的管理接口。独立消息存储、写入、归档及消息 Relay 启动时要求全部主库就绪。运行时至少一个主库可达就会保留入口，涉及故障分片的请求仍会失败。组合进程和其他有状态角色要求全部本域库可达。Kafka、NATS、对象存储的局部中断另看业务指标。在 Compose 中可这样验证整条采样链。

```bash
make images
QS_TRACE_SAMPLE=1 make observe
make integration
make trace
```

`make trace` 通过两台网关发送单聊，在 Grafana 的 Tempo 数据源中按响应 `trace_id` 查找写入、发布、四组消费、投影和提示。还会用合成数据创建私人帖子、日程和记忆，检查正文、私人备注、令牌与用户 ID 都没有出现在追踪结果里，同时从 Grafana 加载已部署面板，执行各面板的 PromQL，核对抓取目标和告警计算状态。完成验证后可用 `make observe` 恢复默认采样。Compose 的追踪与指标为短期开发数据。

在 Kubernetes 接入 Prometheus 时，使用注入 sidecar 的监控服务账号，默认 `monitoring/sa/prometheus`。授予该账号在应用命名空间内对 pods 的 get、list、watch。将 [抓取片段](../deploy/observe/kubernetes-scrape.yml) 追加至 `scrape_configs` 并按部署调整命名空间。Chart 禁用 Istio 代理合并业务指标，通过无头服务 `qingbook-admin` 的 TCP 端口直接采集各 Pod，保留 `namespace,pod,service,version` 标签。管理端口只允许指定监控身份。抓取时排除其他自动发现规则中的重复目标。

将 [告警规则](../deploy/observe/alerts.yml) 加入 Prometheus 规则列表，导入 [仪表盘](../deploy/observe/dashboard.json) 并将 Prometheus 数据源 UID 配置为 `qingbook-prom`。副本面板另需 kube-state-metrics，使用不同命名空间时一并调整查询。告警阈值仅作开发起点，需按约定的时延目标、复制策略、队列与磁盘预算调整，通知渠道由部署环境配置。

| 症状 | 对照检查 |
| --- | --- |
| 推荐或检索异常 | 查看 `qs-recommendation`、`qs-search-indexer` 消费组，核对 `search_reconcile_ok` 和[降级计数](#推荐与搜索) |
| 群授权排队 | 比较 `group_writer_authorize_wait` 与 `group_front_authorize_wait`，按 `*_authorize_inflight` 和 `*_authorize_limit` 对照授权并发预算。其他事务共用底层连接池 |
| 登录失败或频繁断开 | `qs_requests_total` 的 `Login`、`ValidateSession`、`BatchValidateSessions` 结果，`qs_events_total` 的 `ws_*`，`qs_current` 的 `connections` 与 `queued_hints` |
| 发送变慢 | `qs_duration_seconds` 中的 `gateway_SendMessage`、`rpc_Append`、`append_queue`、`head_lock` 分位数，以及 `db_in_use_*`、`db_wait_seconds_*` 和 `queued_appends` |
| 异步受理慢或被限流 | 看 `write_queue_publish`、`write_queue_inflight`、`write_queue_lag_valid` 与 `write_queue_lag_limit`。先确认 Kafka 可用及消费位点可读，积压采样无效时不能把曲线空白解读为零 |
| 受理快、终态慢 | 查看 `QingbookWriteQueueSlow`、`write_queue_final` 和 `write_queue_wait`。比较各分区积压与各 writer 的提交速率。单会话过热时优先限流，多分区均有积压且主库有余量时可扩 writer |
| 已受理但一直没有终态 | 按分区查 `qs_write_partition_lag` 和 `qs_write_partition_stalled_seconds`，再看 `write_queue_decode_failure`、`write_queue_offset_failure`、`write_queue_authorize`、`write_queue_transaction` 与 `write_queue_commit`。保留原编号及未决命令，禁止直接跳过失败位点 |
| 仅部分会话受影响 | 对比分片的 `qs_store_shard_operations_total`、`qs_store_shard_pending` 和 `qs_mysql_primary_writable`。区分热点会话、单个主库故障与同一 Kafka 分区阻塞，探针健康不能排除部分分片异常 |
| 复制落后 | 核对 `qs_mysql_replica_source_match` 和只读保护，再查 `qs_mysql_replica_gtid_pending` 与 `qs_mysql_replica_gtid_unreceived`。两者都高先看接收线程和源端连接，未接收接近零时先看应用线程和磁盘。`-1` 代表测量无效 |
| 回执正常但推送慢 | `outbox_age_seconds_*`、`outbox_pending_*`、`qs_kafka_fetch_lag`、`qs-push_queue`、`nats_publish`、`gateway_receive`、`device_hint` 和 `commit_to_hint` |
| 重连、阅读或旧记录异常 | 对比 `gateway_PullTimeline`、`gateway_GetHistory`、`gateway_GetReaders`、`view_rejected`、`readers_changed`、`archive_read_failure`、`cache_origin` 和 `cache_failure` |
| 群操作审计缺失 | 检查 `qs_events_total` 中的 `group_audit_failure`、群库表结构和写权限。拒绝记录独立写入，数据库故障或超时等结果未明的命令需按原编号核对 |
| 通知或提醒延迟 | 检查 `reminders_due`、`reminder_age_seconds`、`reminder_deferred`、`card_retry_pending`，以及 Calendar 发布积压和 Space 投影消费组进度 |
| 流式回答变慢或中止 | 查看 `gateway_AskAssistantStream_first_delta` 首段耗时、`ws_stream_slow`、客户端断线和 `AI_CONTEXT_STALE`。中间片段不持久化，断线后按原操作号查历史 |
| 记忆未更新或降级 | 检查个人授权、`memory_limit`、`ai_memory_extraction_exhausted`、`ai_memory_expiry_failure`、`ai_vector_sync_failure`、`ai_vector_reconcile_failure`、`ai_vector_fallback`。核对集合权限、编码器和待删除任务，不记录偏好、向量或模型请求正文 |
| 助手超时或无补全 | 按具体命令检查返回码，`ai_inflight`、`model_api` 时延、`model_config_read_failure`、`model_throttled`、`ai_discarded` 和 `ai_context_trimmed`。区分用户撤权、配置版本变化、供应商异常和本地并发上限 |
| 控制器未调整副本 | 检查 Metrics Server、HPA conditions、Pod 就绪、KEDA ScaledObject、分区数、消费组已提交位置和自定义指标的采集时间 |

`qs_kafka_fetch_lag` 反映最近一批拉取末尾和分区上界的间距。要判断停滞消费者，另查 broker 的已提交消费组积压。`commit_to_hint` 从业务事件时间戳计至网关发出提示，包含提交尾段和机器时钟误差。服务端无法独立判定用户看到正文的时间或设备本地落盘时间。日志、指标标签与追踪不得包含草稿、消息正文、令牌或用户标识，单次排查使用 `trace_id`。

**伸缩与写入控制**

- 默认 HPA 使用 CPU 目标，Gateway 最少两个副本。启用 `scaling.customMetrics=true` 前，先把 [适配器规则](../deploy/observe/adapter-values.yaml) 合入 prometheus-adapter 的 Helm values，配置 Prometheus URL。使用下方命令确认名称和每 Pod 数值已生成。额外指标包括网关连接与待发提示、RPC 在途数、发布积压、待归档会话数、`qs_ai_inflight` 和 `qs_reminders`。助手在途数目标默认每 Pod 10，调整并发上限时同步校准 `scaling.aiInflight`。HPA 按多个指标的较大需求调节。
- 启用异步写入后，writer 使用独立 KEDA ScaledObject，消费组 `qs-message-writer`，默认积压目标每实例 1000 条，最小 1、最大 8 个副本。最大副本数不得超过实际分区数。RPC 存储服务仍使用 HPA。
- Push 以及 Conversation、Space、Calendar 的投影进程分别交给各自的 KEDA ScaledObject，按 Kafka 消费组积压伸缩。调整 `kafka.lagThreshold` 并保证有效并发与主题分区数匹配。关闭 `scaling.enabled` 时使用各工作负载的 `min` 作为固定副本数。
- 同会话首条请求立即开始，后续写入按已排队顺序小批提交，`QS_APPEND_BATCH` 默认为 64，范围 1～64，设为 1 可关闭合批。单实例同会话最多排队 256 个请求，过载返回可重试错误。跨实例仍锁定 MySQL 会话头，批内按发送者和客户端编号查重。不同命令各自保留事件与追踪。数据库写入失败时整批回滚，提交结果不明时按原编号查证。

```bash
kubectl get --raw /apis/custom.metrics.k8s.io/v1beta1
kubectl get --raw '/apis/custom.metrics.k8s.io/v1beta1/namespaces/qingshu/pods/*/qs_connections?labelSelector=app%3Dgateway'
kubectl -n qingshu describe hpa gateway
kubectl -n qingshu describe scaledobject push
```

## 故障恢复顺序

1. 权限服务或个人隐藏状态查询不可用时，保持受影响请求失败，先恢复权威数据。MySQL 切主时先隔离旧写入者，确认新主具备所需的提交记录。请求超时后使用原发送编号和 `GetSendResult` 核对。
2. Kafka 异常时检查可用空间、最老未发布事件与租约。恢复 broker 后验证发布积压和四组消费延迟能下降。不要在状态未知时手动清空 Outbox、重置进度或跳过格式异常的事件。
3. NATS 恢复后网关重新订阅并发送 `sync.required`，从账号变化和会话头补缺。Push 与网关分别重连，发布连接断开时对本批合并提示限时重试，截止到最新事件发生后约 2 秒。过期批次不继续等待，降级量见 `hint_degraded`。读缓存不参与服务寻址。认证 Redis 故障依照[认证恢复规则](#认证与读缓存)处理。归档不可用时先保留旧游标，单独核实桶权限、对象校验值和分段索引。
4. 定期备份各域数据库并保护二进制日志，给对象存储配置版本保护。异地恢复时在隔离环境校验会话头、幂等键、时间线、归档段、撤回标记、本人删除、账号与成员权限。对齐恢复点后再开放读写，随后恢复发布、消费、投影和在线提示。
5. 数据库、归档对象、事件保留与个人变更流须统一制定保留和清理策略。IM 服务保留历史与命令去重记录。助手问答、群摘要、群问答、译文和评论摘要长期保留，支持本人清空线程或删除单项记录。过期草稿按有效期清理，已确认操作保留结果索引等去重信息，个人长期偏好支持在对话中要求遗忘，也可通过关闭授权全部清除。上线前必须演练恢复，另行确定备份周期、跨节点复制级别、可接受数据损失和恢复耗时。
6. 模型配置库与主密钥分开备份，恢复旧快照时先隔离模型出口，核对启用状态、供应商和密钥版本。更换数据加密主密钥前先停用推理并清除当前配置，统一更新全部配置中心副本后重新发布 API 密钥。普通供应商密钥轮换只需管理接口发布新版本。
