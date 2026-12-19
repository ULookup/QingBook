# Kafka 异步写入与消息分片

`SendMessage` 保留同步契约。需要尽快释放上游请求的调用方可改用 `EnqueueMessage`。**收到 `ACCEPTED` 后可以结束本次请求。** 发送方保留原请求、发送编号和受理凭证，等到 `COMMITTED` 再显示发送成功。服务端负责从 Kafka 消费、校验、落库、重试和转发变化提示。

## 一条异步消息

```mermaid
sequenceDiagram
    participant C as 发送端
    participant M as Gateway / Message
    participant K as Kafka 写入主题
    participant W as message-writer
    participant P as 会话所在主库
    participant R as 只读从库
    participant E as Outbox Relay / 事件主题
    C->>M: EnqueueMessage，稳定的 client_msg_id
    M->>M: 校验会话、权限、内容、引用和提及
    M->>K: 按会话分区，发送加密命令
    K-->>M: acks=all
    M-->>C: ACCEPTED，receipt_token
    K->>W: 按组读取，按会话保序
    W->>W: 复核账号与当前权限
    W->>P: 锁会话头，检查幂等，提交消息或拒绝结果及 Outbox
    P-->>W: 事务提交
    W->>K: 只确认分区中连续完成的位点
    par 复制
        P-->>R: GTID 异步复制
    and 变化通知
        P-->>E: Relay 领取已提交事件
        E-->>C: 经 Push、NATS 和网关提示设备查证或补拉
    end
    C->>M: GetSendResult，原编号及凭证
    M->>P: 经 MessageStore 查主库并核对摘要
    M-->>C: COMMITTED 或 FAILED
```

复制、Relay 和位点提交均以数据库已提交为前提，三者可以并行。查询可早于提示。在线提示可能合并或丢失，设备重连后用相同编号查证，或按 `seq` 补拉。

| 操作 | 可依赖的结果 | 建议处理 |
| --- | --- | --- |
| `SendMessage` 成功 | `COMMITTED`，含正式消息编号、序号和数据库记录时间 | 无需等待 Kafka |
| `EnqueueMessage` 首次受理 | `ACCEPTED`，`message_id` 为空，`seq=0`。`accepted_at` 为生成命令时的毫秒时间 | 保留 `receipt_token`，不要用受理时间或 Kafka offset 排列聊天记录 |
| `GetSendResult` 查到消息 | `COMMITTED`，本人可取得原始提交结果 | 按 `client_msg_id` 合并本地待发项 |
| 权限在排队期间失效或引用已失效 | `FAILED`，含 `failure_code`，不分配消息序号 | 提示用户，检查身份。新的发送意图用新编号 |
| 带有效凭证查询，主库还没有结果 | `ACCEPTED` | 退避查询，长时间未决时检查队列、密钥、位点和主库 |
| 不带凭证查询，主库还没有结果 | `NOT_FOUND` | 原请求可能仍在途，重试沿用同一编号与参数 |
| 已有结果与凭证摘要不同 | `IDEMPOTENCY_CONFLICT` | 核对本地发送记录，避免用新编号盲目补发 |
| 请求超时、断线或返回 `UNAVAILABLE` | 受理或提交可能已发生 | 先查证，必要时用原编号和原参数重试。系统不会自动切换成同步发送 |

发送资格变更后重投，若已存在匹配的持久结果，接口可以直接返回该结果。携带凭证查证时仍须登录。凭证绑定主题、发送人、会话、客户端编号和请求摘要，其他账号不能代查。凭证证明消息曾被受理，无法证明 Kafka 日志仍可读或消息已经提交。

## 业务边界与顺序

- [Message](../internal/services/message/message.go) 对普通异步发送不调用 `MessageStore.Append`。带引用的发送仍需读取目标元数据和本人可见性，失权重试可能走 `InspectSend`。招呼、活动卡、撤回、回应和旧版客户端继续原同步路径。
- [生产者](../internal/writequeue/producer.go) 使用独立主题 `qs.message-writes.v1`、幂等生产与全 ISR 确认。会话 ID 的 SHA-256 决定 key 和分区。命令携带正文与身份，使用带随机 nonce 的 AES-GCM 保护。凭证和命令使用独立的用途标识。会话令牌、设备号和原始 RPC 元数据不入队。`qs.events.v1` 只承载已提交变化的标识与必要元数据。
- [消费者](../internal/writequeue/consumer.go) 使用 `qs-message-writer`，每次最多拉取 256 条。各分区只解码到第一个无法认证的记录之前。先调度记录较多的会话，最多并发处理 8 个不同会话，同一会话按 Kafka 顺序消费当前可用的最大前缀，每组最多 64 条且请求体累计约 256 KiB，单条到达时无需等待凑批。锁内无外部 RPC。单个热点会话仍然串行。
- [授权复核](../internal/services/message/queued.go) 每个数据库批次并行检查账号与会话权限。Auth 对已受理的发送者要求存在有效索引，显式停用返回业务拒绝，账号索引缺失或损坏则保留位点并报告 `auth_index_incomplete`。同群的多名发送者按用户与成员代次去重，使用 `BatchCheckGroupAccess` 一次查询主库的成员代次、禁言与群存续状态，返回逐人权限。禁言、退出、重入均单独判定，依赖异常保留位点重试。入口与 writer 复核使用分开的群授权并发预算。引用和提及逐条验证。授权读与消息写跨服务进行，权限核对后立即发生的并发变更仍有时间窗口。
- [写入事务](../internal/services/message-store/append.go) 由 MessageStore RPC 和 writer 共享。按 `(cid, sender, client_id)` 查消息或 `send_failures`，首次结果固定。数据库行锁分配正式序号，和其他同步操作混用时以主库提交的序号为准。发送失败只存摘要、编号、原因和时间，Outbox 的 `send.failed` 仅发给本人。正文不会发往 NATS 或监控。
- **至少一次消费。** 数据库提交和 Kafka 位点提交之间可能宕机。分区中若一个会话失败，已完成的其他会话也可能重放。重复发送查到原结果，不重复分配序号或通知。持久业务拒绝可推进位点。依赖不可用、事务失败、处理超时等保留失败位点。解码失败暂停受影响的分区并从原位重试。发现保留区间断层或路由不符时停止推进，保护日志并人工核查。
- `QS_APPEND_BATCH` 可把一个消费批次继续拆成更小的事务，默认 64。每轮处理预算 12 秒，另留 3 秒提交位点。消费者会话超时 20 秒，心跳 3 秒，再均衡预算 60 秒。单条耗时过长会阻塞所在分区。观察 `write_queue_stalled_seconds`，不要依靠自动跳位或删除异常记录恢复。

## 部署和回退

1. 先按[分库分表手册](reshard.md)准备目标。默认 1×1 保留旧表名，先执行 `message-store migrate` 创建布局与失败回执表。上线新代码后才开放异步入口。所有访问消息库的进程必须指向同代布局。多库切换需停写、排空、离线搬迁和核验，不能用改 DSN 代替迁移。
2. 预建专用 Kafka 主题。生产建议至少 3 个 broker，副本因子 3，`min.insync.replicas=2`，关闭不干净的 leader 选举，使用 `cleanup.policy=delete`。禁止事务性生产者、压缩清理及无关写入。保留期和磁盘容量覆盖最长中断、积压追赶与恢复窗口。保证消费组位点保留期足够长。开发栈只有 1 个 broker、8 分区、7 天保留，无法承受整机或单卷丢失。
3. 将 Kafka 放在受控的私有网络。当前应用使用无 SASL 的 Kafka 客户端，生产须提供匹配的网络隔离、传输保护及访问控制。生产者需要写入、元数据和消费组位点查询权限，writer 需要读取和消费组权限。KEDA 与监控读取相关消费组和主题的位点。命令加密不替代访问控制。不要在原主题在线增加分区。扩分区先停止受理并排空旧主题，确认旧请求都已有终态，再切换新版本主题并开放流量。新主题不接受旧主题的凭证，切换后可用本人登录态、会话和原编号查证已落库结果，省略旧凭证。
4. 配置 `QS_WRITE_KEYS`，格式为逗号分隔的 `keyID:64位十六进制密钥`，首个密钥用于签发，其他用于解密和验凭。通过密钥管理系统注入。所有实例先装载新旧密钥，再将新密钥移到首位。每个密钥应在累计加密次数达到 2³² 前轮换，统计所有实例的命令和凭证。保留旧密钥覆盖 Kafka 日志、恢复和查证窗口，禁止复用同名密钥。客户端不应记录明文凭证到日志。
5. 先部署数据库、复制监控和 writer，确认主题、位点和凭据健康，再开放 `EnqueueMessage`。原客户端仍走 `SendMessage`。灰度可按客户端配置选择接口。先停止引入新异步请求即可回退流量，保持查证与同组 worker 运行至积压、在途调用和待确认发送全部处理完。关闭开关后带凭证的查询会返回 `ASYNC_DISABLED`，已落库的本人结果可不带凭证查询。
6. 每片配对一个只读 GTID 副本。**异步复制有丢失窗口。** 故障切换前隔离旧主、停止写入与消费、验证已确认事务和位点，再恢复业务。详见[复制与恢复](replication.md)。

## 负载与告警

[受理控制](../internal/writequeue/admission.go)在向 Kafka 发送前检查总量、分区、会话与年龄。每个生产者保留在途请求和还未被位点探针覆盖的确认。会话预算是单实例软上限，分区与全局积压由各入口按 Kafka 观测值校正。默认全局 100000、每分区 4096、每会话每实例 1024，分区最老未决年龄 4 秒。位点在推进也可能超过年龄上限。该值来自本机受理与采样看到的未决记录，属于观测值，重启、采样间隔和多实例会影响精度。

- `RATE_LIMITED` 表示本次被明确拒绝。客户端按会话暂停，带随机抖动地指数退避，重试保持原编号与内容。若先前同编号受理结果不明，仍按原凭证查证，不能直接推断从未落库。
- 观察 `qs_write_partition_oldest_seconds`、`qs_write_batch_messages` 和 `write_queue_conversation_backpressure`、`write_queue_partition_backpressure`、`write_queue_age_backpressure`。`QingbookWritePartitionPressure` 对分区年龄或积压持续超过上限 80% 发出预警。按计划发送总数另算一份时效占比，避免因拒绝请求而高估吞吐。


普通 `make async-stack` 默认启用全采样，便于 `make async-trace` 验证跨 Kafka 追踪。做压测时可在启动前设 `QS_TRACE_SAMPLE=0.05`。`make async-load` 分别记录 ACK 耗时、所有消息对第二账号可读的总耗时和全量补拉用时，并验证会话路由、正文、重复和序号。可用 `QS_LOAD_WORKERS`、`QS_LOAD_CONVERSATIONS`、`QS_LOAD_MESSAGES` 控制规模。`QS_LOAD_SENDERS` 默认为 1，设置多个发送账号会让所有账号加入每个群并轮流写入。另有一个只读账号负责补拉。

[监控面板](../deploy/observe/dashboard.json)把命令积压与业务事件积压分开。`write_queue_lag` 按 Kafka 已提交位点每秒采样。`write_queue_lag_valid=0` 表示不可用，暂停新受理。超过 `QS_WRITE_MAX_LAG` 触发背压，每个生产者按最近采样加本机预留计算，多实例可能短时超限。停滞秒数是各分区未推进位点的最长连续观测时长，进程重启后重新计算。按 `partition` 查看 `qs_write_partition_lag` 和 `qs_write_partition_stalled_seconds`，能定位其他分区仍在前进时单独停滞的分区。`write_queue_final` 从生成命令到首次提交终态计时，包含 Kafka 发布、排队和重试，不含客户端轮询。

[终态耗时告警](../deploy/observe/alerts.yml) `QingbookWriteQueueSlow` 汇总同一命名空间所有 writer 的 `write_queue_final`。近 2 分钟估算至少 100 条终态、耗时超过 4.096 秒的比例大于 5%，且持续 30 秒时触发。4.096 秒取自已有直方图的桶边界，生产环境应按交付目标选择合适的桶。未决消息不会计入终态耗时，仍需同时看分区积压、位点停滞和 writer 存活告警。

在能直连 Docker 网桥的 Linux 主机上，`make test-write-queue` 会创建独立的临时 Kafka，验证密钥轮换、分区阻塞、再均衡、背压和日志缺口并自动清理。它默认使用 `10.204.179.0/24`，可通过 `QS_WRITE_TEST_PREFIX` 改用空闲网段的前三段。请勿将底层[故障测试](../internal/writequeue/kafka_test.go)指向业务集群。

当积压增加时，先检查 writer 是否存活、消费组是否有分配、解密与位点告警，再比较各实例的授权、事务、会话头锁、单次消费处理（`write_queue_dispatch`）和位点提交耗时。单轮内各会话完成后才提交连续位点。用 `write_queue_poll_conversations` 增量除以处理轮数，可观察每轮的会话数。扩 writer 受分区数、主库连接与磁盘预算限制。监控和灰度参数见[部署与运维](operations.md)。
