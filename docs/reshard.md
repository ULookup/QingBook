# MessageStore 离线分库分表

[分片路由](../internal/services/message-store/shards.go)决定每个会话存在哪个主库、哪组表中。增加应用副本无需改变路由。调整主库数量、顺序或每库分表数量时，先安排停写窗口，执行[离线复制与验证](../internal/services/message-store/reshard.go)，再统一切换。工具只操作消息域，不调整其他业务域、Kafka 分区、对象存储或线上流量。

## 布局约定

| 配置 | 含义 |
| --- | --- |
| `QS_MESSAGE_PRIMARY_DSNS` | 按固定顺序排列的 MySQL 主库 DSN 字符串 JSON 数组。下标从 0 开始。单库环境也可以沿用原来的 `QS_MYSQL_DSN` |
| `QS_MESSAGE_TABLES` | 每库每类业务表的数量，默认 1 |
| `QS_MESSAGE_REPLICA_DSNS` | 可选的复制监控连接，顺序与主库一一对应，见[复制与恢复](replication.md) |
| `QS_TARGET_PRIMARY_DSNS` | 仅供 `reshard` 使用的目标主库 DSN 字符串 JSON 数组。每个目标必须是已创建、独立且没有任何表的空库 |
| `QS_TARGET_TABLES` | 仅供 `reshard` 使用，显式指定每个目标主库的分表数量 |

主库数量和每库分表数量分别允许 1、2、4、8、16、32、64。所有读写、发送结果查证和归档都访问会话所在的主库。批量查询会话头时按物理表分组，最多并发 8 个查询，保留输入顺序和重复项。某个主库查询失败会使这次批量查询失败。

路由版本 `fnv1a32-4096-v1` 使用会话编号原始字节计算 FNV-1a，固定 4,096 个逻辑槽。以下除法为整数除法。

```text
slot     = FNV1a32(conversation_id) % 4096
database = slot % database_count
table    = (slot / database_count) % tables_per_database
```

例如 `g-example` 对应槽 1061，采用 2 库 × 4 表时写入第 1 号主库的 `messages_02`。每库只有一张同类表时沿用原表名。多表布局给 `timeline_heads`、`messages`、`conversation_events`、`send_failures`、`reactions`、`archive_segments` 添加 `_00`、`_01` 等后缀，表名只取决于配置和模型。

每个库单独维护 `outbox`、`command_results` 和 `quotas`。发送幂等按会话、发送者和客户端编号查证。撤回和表情沿用账号、命令类型和 `operation_id` 的幂等键。若该键与会话位于不同主库，先在键所属库持久化请求摘要，随后在会话库内把业务效果、正式回执和 Outbox 一次提交。预占后发生中断会留下无结果的摘要，相同参数和编号可以重试，改参数会冲突。跨库期间没有跨库事务或同时持有两边的行锁。

[布局记录](../internal/services/message-store/layout.go)保存在每个库的 `message_store_layout` 中。进程会检查同一代标识、路由版本、主库下标、主库数量、分表数量和就绪状态。旧版单库单表可原位执行一次 `migrate`。已有布局配置不匹配、主库错序、已就绪的库缺表、目标复制未完成都会阻止启动。全新空库仍可被初始化，部署时需独立确认连接指向了预期的数据集。

## 切换步骤

1. 备份源库和归档对象，记录主从 GTID、恢复点、部署版本、原有路由和当前 Kafka 消费位点。先在隔离副本演练，估算停机窗口、目标磁盘、binlog 和复制压力。工具没有在线双写或增量追平能力。
2. 停止新发送、撤回、表情及内部消息写入，包括招呼、活动卡片和相关恢复任务。关闭异步命令的生产入口，等 `qs-message-writer` 在全部分区的已提交消费积压归零，再停止 Message Writer。确认在途事务结束，停止归档和 MessageStore 写入进程。若直接替换 RPC 实例地址，排空 writer 后还要暂停调用 MessageStore 的 Group、Conversation 等服务，或准备在切换后更新服务发现、重建连接。
3. 保持消息域 Relay 运行，等各库待发布事件和租约归零，再停止 Relay。检查事件消费组进度、目标主从复制状态和源库是否确实隔离写入。复制程序不连接 Kafka，也不能代为阻止其他进程写入。
4. 旧版本先按[升级说明](operations.md#升级已有服务)检查每张会话头表中的 `last_mutation_seq`。保留数据时需新增并回填该列，`migrate` 只创建缺失表。随后用本版 MessageStore 的迁移账号按原有布局执行 `migrate`。已投产的分片库沿用实际布局，禁止把目标布局配置写到源库。目标端只创建数据库和相关账号，不要提前运行目标端的 `migrate` 或启动应用。
5. 用只读源账号和具有建表、读写权限的目标账号执行下列命令。示例将一个源库迁移到两个目标主库，每个目标库 4 张同类表。先把两个 DSN 数组分别挂载为只读 Secret，避免在命令行、日志和版本库中暴露连接串。

```bash
set -eu
go build -o bin/message-store ./cmd/message-store
(
  QS_MESSAGE_PRIMARY_DSNS=$(cat /run/secrets/source-primaries.json)
  QS_TARGET_PRIMARY_DSNS=$(cat /run/secrets/target-primaries.json)
  export QS_MESSAGE_PRIMARY_DSNS QS_TARGET_PRIMARY_DSNS
  export QS_MESSAGE_TABLES=1 QS_TARGET_TABLES=4
  ./bin/message-store reshard
)
```

使用已构建的镜像时，向一次性作业注入同名变量，执行 `/service reshard`。源和目标库数量由各自的 DSN 数组长度决定。

6. 仅在退出码为 0 且收到验证成功日志后继续。核对表格中的行数，确认目标主库的 `message_store_layout` 均为同代、`ready=1` 且 `route=fnv1a32-4096-v1`。等待每个从库追平目标主库 GTID。在开放写入前，用只读查询抽查多个会话的最新序号、历史、被撤回的内容、失败回执和归档正文。
7. 将 MessageStore、Message Writer、消息域 Relay、Archive Worker 及后续迁移任务统一切到目标主库顺序和分表数。更新对应的复制监控连接，保留同一归档存储桶。先恢复读取和事件发布，再启动异步消费者。在受控测试流量下检查两组网关的入群审批、会话概览、旧凭证查证、原编号重试、新消息与引用补拉。`/readyz` 只检查本进程及数据库，无法保证其他服务已连上新实例。确认跨服务调用正常后再开放用户流量。检查 `qs_store_shard_operations_total`、`qs_store_shard_pending`、Kafka 消费积压和[主从监控](replication.md)，复核各分片上的发送、重试与补拉。

## 数据校验与回退

| 核验对象 | 处理方式 |
| --- | --- |
| 会话头、消息、事件、失败、反应和归档段 | 按复合主键每页最多 64 行复制，再重读源和目标，按主键逐字段比对并核验目标总数。确认每个会话的保留事件序号从 `min_after + 1` 到 `seq` 连续无缺口。反应在源物理表中按消息 ID 反查会话，关联失败会中止迁移 |
| `Commands` | 在建目标表之前按幂等键预检并合并多库中的摘要预占和已提交回执。键和摘要均为 64 位小写十六进制。`result IS NULL` 表示预占，非空值须能解析为带正序号的变更回执。空字节串、摘要冲突或成功结果不一致都会中止复制。日志统计不同的键，包含仍需重试的预占记录 |
| 已发布 Outbox | 历史发布记录保留在源库，目标队列为空，避免重复发布。迁移前后检查源端无待发布记录、无租约且记录总数一致。消息域存在意外的配额记录时拒绝复制 |
| 归档对象 | 保留原有对象键。工具复制索引，未下载、搬迁或校验桶内对象。切换前需确认目标进程可读取旧对象 |
| 流量与位点 | 进程直接通过数据库读写，不启动 RPC、Kafka、Relay 或对象存储客户端。消费位点保持不变 |

目标库先写入 `route=copying`、`ready=0` 的标记，全量核验通过后才按主库下标从大到小开放，最后完成第 0 号库。若迁移中断或校验失败，保持源库权威，隔离所有部分完成的目标库，不要手工修改就绪标志。保留诊断信息并准备新的空目标库重试。工具不覆盖现有目标，也不自动清除故障现场。

失败日志的 `stage` 字段只含固定阶段名。工具不会把原始数据库错误写入日志，避免泄露连接串、主键值或正文。

| `stage` | 优先排查 |
| --- | --- |
| `configuration_or_connection` | 两组 DSN、账号、表数和连接可达性 |
| `source_layout`、`target_preflight` | 源库布局和顺序、目标库是否为空、是否和源库重叠 |
| `source_drain`、`source_recheck` | 源端写入进程、待发布事件、租约、意外的配额记录 |
| `source_commands` | 源库的命令键、摘要、变更回执和跨库冲突。此时目标库仍为空。先查明异常来源，保留原始记录，不能把损坏的结果直接改成预占 |
| `target_prepare`、`target_activate` | 目标建表和写权限、各目标库布局记录与就绪状态 |
| `copy`、`verify` | 以只读方式检查数据归属、事件序号、回执冲突、目标行数和数据库可用性 |

目标尚未接受新写入时，可在停止目标服务后统一切回原配置。目标已写入新数据时，应先再次停写、排空和备份，再从当前权威库反向复制到新的空库，或按已验证的恢复方案补齐差异。直接切回旧快照会丢失切换后的提交。

## 本地验证

```bash
go test -race -count=1 ./internal/services/message-store ./internal/platform
```

[分片测试](../internal/services/message-store/shards_test.go)与[离线迁移测试](../internal/services/message-store/reshard_test.go)默认使用独立临时 SQLite 数据库。执行 `make test-replication` 可在临时四节点环境中运行 MySQL 迁移并核对目标从库。可选的 `TestMySQLReshard` 需要专用测试数据库。将四个空 MySQL 库的 DSN 按每行一个写入受限文件，前两个为源，后两个为目标，把文件路径赋给 `QS_TEST_RESHARD_DSN_FILE` 后单独执行该测试。它会创建并保留业务测试数据，便于确认迁移结果。
