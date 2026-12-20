# 在独立虚拟机上启动青书全套服务

适用于空白 Linux 虚拟机和隔离的单机联调环境。沿用仓库的 Compose 服务，启用双网关、异步写入、全文搜索、记忆向量服务及监控。Elasticsearch 和 Kafka 使用开发栈的内部网络配置，未启用生产级认证或多机容灾。只允许可信用户访问宿主机和 Docker。

## 首次部署

准备 Go、GNU Make、Python 3.10 及以上版本、Docker Engine 和 Compose v2 插件。宿主机需要能访问本机 Docker bridge。将 BAAI/bge-small-zh-v1.5 的完整模型目录放在持久路径下，包括 `model.safetensors`、`config.json`、`tokenizer.json`、`1_Pooling/config.json`。容器只读挂载该目录，离线加载模型。参见[向量服务准备](operations.md#个人记忆与向量服务)。

在干净的发布提交上执行以下命令，将 `model` 改为实际路径。

```bash
tag=$(git rev-parse --short=12 HEAD)
model="$HOME/models/bge-small-zh-v1.5"
root="$HOME/.local/share/QingBook/vm"
make images TAG="$tag"
python3 -B deploy/vm/prepare.py "$root" --tag "$tag" --model-dir "$model"
cd "$root"
./qb up
./qb ps
./qb check
```

- [准备脚本](../deploy/vm/prepare.py)只接受仓库外的新目录。它复制 Compose 和挂载配置，生成独立凭据、覆盖文件和管理命令。应用镜像须已在本机，首次启动可拉取仓库指定的基础组件。相同项目已存在容器、网络或卷时，脚本拒绝初始化。已有部署请直接回到原目录执行 `./qb up`。
- 项目名默认是 `qingbook-vm`，可以在准备时传入 `--project`。项目名仅隔离 Docker 资源，端口和子网也要避免冲突。首次启动前可在部署目录的 `private/runtime.env` 中增加 `QS_SUBNET`、`QS_ES_SUBNET`、`QS_MEMORY_SUBNET`。命令忽略终端导出的 `QS_*`、`VM_*` 和 `COMPOSE_*`，避免开发配置覆盖实例设置。
- `./qb up` 记录应用镜像 ID，先启动 MySQL 并执行助手迁移，再按[记忆后台账号权限](operations.md#个人记忆与向量服务)授权和启动其他服务。镜像标签指向其他内容时将停止操作。首次部署工具不负责存量数据迁移，升级前请查看[升级已有服务](operations.md#升级已有服务)。

## 接入与验收

| 入口 | 虚拟机本机端口 | 路径 |
| --- | --- | --- |
| 两个网关 | 18080、18081 | `POST /api/command`、`/ws` |
| 配置中心、空间管理 | 19091、19092 | `/readyz` |
| Prometheus | 19090 | `/targets` |
| Grafana | 13000 | `/d/qingbook-im` |

主机端口只绑定 `127.0.0.1`。数据库、消息总线、全文索引、向量索引和编码服务均无主机端口。远程联调可使用 SSH 本地转发。

当前清单有 47 个常驻容器，另有 `minio-init`、`kafka-init` 和 `kafka-write-init` 三个任务应以退出码 0 结束。`./qb check` 核对运行镜像、容器状态、端口、双网关和 NATS 鉴权、助手配置、512 维本地编码、限定向量查询、搜索索引和监控采集。刚启动时，向量服务、索引和监控可能仍在初始化，等就绪后再检查。

外部聊天模型默认关闭。若要接入 `deepseek-flash`，在虚拟机交互式终端执行以下命令，按提示输入密钥。更换同一模型的密钥用 `./qb connect-deepseek --rotate`。命令按配置版本写入，保留已设置的开关，密钥由配置中心加密保存。个人和群聊仍须分别授权。

```bash
./qb connect-deepseek
./qb check --require-ai
```

`--require-ai` 要求模型已启用、已保存密钥，且滚动摘要、历史检索、跨会话检索和规划均开启。检查不会向模型供应商发送请求。验证供应商连通性和额度需另做一次授权问答。

## 停启与恢复

在部署目录运行 `./qb stop` 停止本项目，`./qb up` 复用原凭据和数据卷启动。常驻服务采用 `unless-stopped`，不会自动操作其他 Compose 项目。

保护好权限为 600 的 `private/runtime.env`。其中包含配置中心主密钥、异步写入密钥、内部账号和 Grafana 管理员密码。请将凭据与数据库备份分开加密保管。恢复时保留原部署目录、应用镜像、模型文件和一致的数据卷快照。不要在旧卷上重新生成凭据，也不要将展开的 Compose 配置、容器环境或凭据提交到仓库。
