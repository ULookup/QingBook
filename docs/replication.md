# 消息分片的 MySQL 主从复制与恢复

[消息存储配置](../internal/app/storage.go)按数组下标将每个主库和一个容灾副本配对。每个分片只有一个可写主库。MessageStore、异步写入进程、归档进程和 Outbox Relay 都访问主库。查证发送结果、补拉、撤回、成员权限涉及的会话头查询也走主库。从库只参与复制、监控、备份和恢复演练。副本不可用会告警，应用不会自动切换、双写或改读旧数据。

## 本地拓扑

[独立存储栈](../compose.storage.yaml)在基础 Compose 之外增加四个 MySQL 8.0.44 实例，每个实例使用独立数据卷，不向主机暴露端口。其他业务域沿用原有 MySQL。容器都在同一台主机上，只能验证复制协议和故障处理逻辑。

| 分片 | 主库 | 从库 | 数据库 | 每类业务表后缀 |
| --- | --- | --- | --- | --- |
| 0 | `mysql-ms0` | `mysql-ms0-replica` | `qs_message_store_0` | `_00`～`_03` |
| 1 | `mysql-ms1` | `mysql-ms1-replica` | `qs_message_store_1` | `_00`～`_03` |

[主库列表和表数](../deploy/mysql/storage.env)由各消息库角色共用。只有 MessageStore 进程配置 `QS_MESSAGE_REPLICA_DSNS`。主从列表均为 JSON 字符串数组，顺序必须一致。分片顺序、库数和表数属于持久化布局。启用新栈需使用空卷或完成迁移的库。在已有业务项目上直接指向一组新空库会丢失对原数据的访问。

### 快速验证

在可直连 Docker 网桥的 Linux 主机执行[独立复制测试](../deploy/mysql/test-replication.sh)。脚本生成随机项目名，仅启动四个 MySQL，测试结束清理它创建的容器、网络和卷。若 `10.204.177.0/24` 已占用，改用空闲的 `QS_REPLICATION_TEST_SUBNET`。

```bash
bash deploy/mysql/test-replication.sh
```

测试通过应用账号在两库分别建表写入，等待对应的 GTID 集合并核对行数。它还检查从库拒绝管理员直接写入、监控发现主从错配、分别暂停接收线程和 SQL 线程，并确认另一个分片保持正常。从库离线及有未执行事务时强制终止从库，主库继续写入。同卷恢复后检查 UUID、事务进度与行数。随后另建四个空逻辑库，把 2 库 × 2 组表迁移至 2 库 × 4 组表，并核对两台从库上的就绪标记及六类分表的行数。

### 与应用联调

使用已构建的应用镜像、单独的项目名和空闲网段。首次启用异步写入时，可用 `export QS_WRITE_KEYS="local:$(openssl rand -hex 32)"` 生成本地密钥，保存在项目外的密钥管理工具中。重启前恢复同一密钥以便读取队列中已受理的请求。下列命令在当前终端使用同一套配置。

```bash
export QS_SUBNET=10.204.178.0/24
export COMPOSE_PROJECT_NAME=qb-storage-lab
export COMPOSE_FILE=compose.yaml:compose.async.yaml:compose.storage.yaml:compose.storage-async.yaml
docker compose up -d --wait --wait-timeout 240
docker compose exec -T mysql-ms0-replica sh -ec \
  'MYSQL_PWD="local-monitor0-only" mysql -h127.0.0.1 -uqs_monitor -e "SHOW REPLICA STATUS\G"'
docker compose down
unset COMPOSE_FILE COMPOSE_PROJECT_NAME QS_SUBNET
```

仅测试同步存储时使用 `COMPOSE_FILE=compose.yaml:compose.storage.yaml`。同时启用分片和异步写入时必须包含 [compose.storage-async.yaml](../compose.storage-async.yaml)，让 Message Writer 连接正确的分片。所有实例、迁移作业和离线任务必须使用同一代布局。叠加其他 Compose 配置前，用 `docker compose config` 在受限终端核对所有入口的异步开关、主库列表和表数。特别注意从基础文件单独继承的第二组服务不会自动继承这些覆盖项。

## 复制和权限

- [MySQL 设置](../deploy/mysql/storage.cnf)使用 GTID、ROW 格式 binlog、`sync_binlog=1` 和 `innodb_flush_log_at_trx_commit=1`。从库启用 relay log 恢复并记录复制事务。各实例有不同的 `server_id` 与 `server_uuid`。复制采用[按 GTID 自动定位](https://dev.mysql.com/doc/refman/8.0/en/replication-gtids-auto-positioning.html)。
- 本地 `sync_relay_log=64` 将中继日志刷盘合批。两端的 InnoDB redo 与 binlog 仍按每次提交刷盘。进程或主机异常终止时，接收但未执行的尾部日志可能需要通过 GTID 从主库重新获取。恢复依赖源 binlog 仍在，不能把“已接收”当成容灾提交点。生产按恢复点和磁盘预算独立配置，不能直接沿用开发值。
- [初始化脚本](../deploy/mysql/storage-init.sh)只在 MySQL 首次初始化空数据卷时执行。主库生成独立随机复制口令，在对应的引导卷中保存口令、主库 UUID 和 CA 公钥证书。从库将引导卷只读挂载，启用 `SOURCE_SSL=1` 及 `SOURCE_SSL_CA`。若新主库遇到已有引导凭据，脚本停止，避免覆盖旧配对。[健康检查](../deploy/mysql/storage-check.sh)只核对状态，重启和探测都不会重置复制位点或重新指定源。
- 本地管理员只通过容器内的 Unix socket 访问。复制账号仅获 `REPLICATION SLAVE` 并要求 SSL，副本监控账号仅获 `REPLICATION CLIENT`。从库启用 `read_only` 与 `super_read_only`。本地示例口令和引导卷仅供隔离实验使用。
- 生产环境应把主从放在不同故障域，使用专用 Secret 和网络访问控制，限制账号来源。为复制与应用连接部署受信任证书，校验主机名。Compose 的复制通道只校验分片 CA，[MySQL 的复制 TLS 配置](https://dev.mysql.com/doc/refman/8.0/en/replication-encrypted-connections.html)说明了如何启用主机名校验。运行账号和迁移账号应分离，预建表后关闭运行时自动建表。主从数据卷、复制元数据和备份都需要限制访问。

## 监控与告警

[探针](../internal/replication/monitor.go)按分片独立运行，每 5 秒采样一次，主库查询预算 1 秒，从库查询预算 2 秒。每个 MessageStore 进程每个从库最多使用一个探测连接。使用单个 `shard` 标签，取值为十进制分片序号，不导出地址、UUID、GTID 集合或错误文本。故障样本会覆盖旧的正常值。

| 指标 | 含义和处理 |
| --- | --- |
| `qs_mysql_primary_writable` | 主库可达且两个只读标志均关闭。为 0 时排查连接、权限和主库角色 |
| `qs_mysql_replica_up` | 从库状态可读。为 0 时排查网络、TLS 及凭据 |
| `qs_mysql_replica_io_running`、`qs_mysql_replica_sql_running` | 接收器连接及应用线程状态。为 0 时在受限终端检查对应线程错误 |
| `qs_mysql_replica_read_only`、`qs_mysql_replica_source_match` | 从库只读保护和实际源 UUID 匹配。意外为 0 时优先排查错误配对或双写风险 |
| `qs_mysql_replica_lag_seconds` | `Seconds_Behind_Source`。未知或线程停止时为 -1。网络慢时该值可能为 0，仍有事务尚未传到从库 |
| `qs_mysql_replica_gtid_caught_up` | 未过滤的 GTID 通道上，从库是否已经执行先前采样的主库 GTID 集合。持续写入时可短暂为 0 |
| `qs_mysql_replica_gtid_pending` | 采样时主库已执行、从库尚未执行的 GTID 事务数。未知或配对错误为 -1 |
| `qs_mysql_replica_gtid_unreceived` | 上述差集中未出现在接收集合的事务数。未知为 -1。该项高时先看网络、接收线程与中继日志磁盘。若接收已追平却有大量未执行事务，检查 SQL 线程、锁等待和写盘 |
| `qs_mysql_replica_healthy` | 主库可写、副本受保护、单条默认 GTID 通道未过滤、匹配源、线程运行且延迟可测。独立判断延迟是否超标 |
| `qs_duration_seconds{stage="replication_probe"}` | 每次探测耗时，结合上面的状态区分查询超时与复制落后 |

当多台 MessageStore 同时采样时，按分片取健康指标的最小值，并对比各实例的结果。留意应用抓取失败和整个分片指标缺失。检查[复制状态字段](https://dev.mysql.com/doc/refman/8.0/en/show-replica-status.html)及完整错误前先确认终端具有权限，避免将原始状态、业务 SQL 和连接参数写到日志。

GTID 计数取自 `GTID_SUBTRACT` 的区间总长度。单位是事务，包含 Outbox 等非消息事务。各连接采样有时间差，持续写入时数值近似，切换时要在隔离写入后重新核对。持续 2 分钟超过 1000 笔未执行事务会触发 `QingbookMessageReplicaTransactionGap`。其他阈值见[告警规则](../deploy/observe/alerts.yml)。

## 切换、备份和扩容

**提交边界**　Kafka 受理后还要等待消息入库。主库提交成功后即可返回或查到 `COMMITTED`，本地异步复制不会等待从库确认。主库永久损坏时，从库可能缺少已确认的事务。验证恢复点目标（RPO）时，用从库、备份和已归档日志能恢复的最近一致时间点计算数据丢失窗口。验证恢复时间目标（RTO）时，计入隔离旧主、追平、校验、切换和恢复服务的时间。未做跨故障域验收，不能承诺具体数值。若生产需要更低的丢失风险，可评估 MySQL [半同步复制](https://dev.mysql.com/doc/refman/8.0/en/replication-semisync.html)，同时监测超时退回异步的情况。严格零丢失需求需另行设计有仲裁的提交和拒写策略。

**计划切换**

1. 停止接收新写入，等在途调用完成、消息命令消费追平，确认各库 Outbox 无待发布记录。暂停消息写入、撤回、归档、Relay 及其他可能写该库的进程，记录各分区消费位点。关闭旧主写权限、隔离旧连接，确认没有活动写事务。
2. 记录旧主最终 `@@global.gtid_executed`，在候选从库执行参数化的 `WAIT_FOR_EXECUTED_GTID_SET(?, 30)`。只有返回 0 才继续。再用 [GTID 集合函数](https://dev.mysql.com/doc/refman/8.0/en/gtid-functions.html)双向核对差集，排除副本本地分叉。检查源 UUID、复制过滤、布局代次、会话头、消息和事件对应关系、正式回执与 Outbox。
3. 确认旧主不能接受任何写入后，由数据库管理系统停止候选从库的旧复制通道，调整重启后的持久角色配置，提升为唯一可写主库。同步更新消息库所有角色的同一分片地址和监控配对，重建连接池。用专用测试会话检查发送、按原编号重试、补拉和事件消费，再恢复入口。
4. 旧主在隔离状态下从新主的一致备份重新建立副本。验证 GTID 与业务数据后才能接入监控。新主产生新事务以后，回切同样需要停写、隔离和核对。

**非计划故障**　首先隔离旧主并暂停受影响的写入和消费。核对候选库已接收、已执行的 GTID 与可恢复的主库 binlog，确认中继日志已应用。若无法证明候选库包含已对外确认的事务，保持停写并进入恢复流程。Kafka 消费位点可能已经越过从库缺失的事务。队列重放无法无条件恢复原消息 ID、顺序、撤回和已发布事件，避免直接回拨全组位点。恢复后核对幂等键和各分区检查点，再决定需要补偿的范围。

**备份与扩容**　每个分片保留可恢复的一致全量备份、GTID 清单和独立归档的 binlog，配合归档对象版本、队列密钥、消费位点及其他域的一致恢复点定期做[时间点恢复演练](https://dev.mysql.com/doc/refman/8.0/en/point-in-time-recovery.html)。本地 binlog 保留七天。生产保留周期需覆盖备份间隔、最长离线期、恢复耗时和安全余量。缺失所需 GTID 且日志已清理时，用新备份重建副本。调整分片或表数需要先离线迁移和逐片校验，再切换所有角色。增加 MessageStore 进程副本无需改动数据布局。
