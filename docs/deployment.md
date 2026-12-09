# OrbiGate 单节点部署

双节点部署和 SSE 切换演练见[双节点运维指南](high-availability.md)。

## 启动与检查

在仓库根目录运行。需要 Docker 和 Docker Compose v2 或更新版本。以下变量用于当前 shell，DeepSeek 密钥由部署环境注入。

```bash
export ORBIGATE_POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export ORBIGATE_GATEWAY_API_KEY="$(openssl rand -hex 32)"
export ORBIGATE_ADMIN_API_KEY="$(openssl rand -hex 32)"
export ORBIGATE_DATABASE_URL="postgresql://orbigate:${ORBIGATE_POSTGRES_PASSWORD}@postgres:5432/orbigate?sslmode=disable"
export ORBIGATE_UPSTREAM_API_KEY  # 先在部署环境中设置实际值
docker compose up --build --wait
curl --fail http://127.0.0.1:8080/healthz
curl --fail http://127.0.0.1:8080/v1/models -H "Authorization: Bearer ${ORBIGATE_GATEWAY_API_KEY}"
curl --fail http://127.0.0.1:9091/v1/admin/config -H "Authorization: Bearer ${ORBIGATE_ADMIN_API_KEY}"
curl --fail http://127.0.0.1:9090/metrics
```

网关、管理 API 和指标的宿主机端口仅监听回环地址。PostgreSQL 通过 Compose 内网访问。默认配置连接 DeepSeek 的 Chat Completions、Responses 和 Anthropic Messages 接口。自定义配置可通过 `ORBIGATE_CONFIG_FILE` 挂载。

在宿主机打开 [运维台](http://127.0.0.1:9091/admin/)，用管理密钥连接，可操作配置版本、查询请求和用量费用。

PostgreSQL 数据保存在 `database` 卷。在管理台「系统与节点」中将报文归档目录设为 `/var/lib/orbigate`，受控重启后网关会把四段报文暂存在 `archive` 卷，并将完成的归档写入数据库。在节点设置中保存的覆盖值位于 `ORBIGATE_NODE_STATE_DIR`，Compose 默认为 `/var/lib/orbigate/settings`。启动时如果待生效设置无法绑定监听地址或初始化归档，网关会尝试用上次生效的设置启动。

### 日志和归档补写

每个节点在状态目录下的 `orbigate-pending` 保存待补写记录。未配置状态目录时，使用报文归档目录。自定义部署应为每个节点挂载独立的可写持久化目录，并在重启和替换容器时保留目录及原归档路径。已暂存的记录会在 PostgreSQL 恢复后自动补写。费用和分类 Token 按请求开始时的 UTC 日期记账，请求 ID 去重凭据随用量账目保留，独立于请求日志的保留周期。

待补写目录上限为每节点 128 MiB，归档正文仍受归档容量限制。通过 `orbigate_persistence_recovery_bytes` 查看暂存目录占用，通过 `orbigate_persistence_records_total` 跟踪 `deferred`、`replayed` 和 `recovery_failed`。发生恢复错误时检查磁盘容量及网关日志，保留 `.corrupt` 文件供排查。网关被强制终止前仍在内存排队的请求日志可能丢失。

### 管理权限与审计

使用环境变量中的管理密钥登录「系统与节点」创建具名账号，创建后保存一次性显示的密钥。密钥撤销后，两台节点都会拒绝该密钥的新请求。

| 角色 | 额外权限 |
| --- | --- |
| 只读 | 查看请求、用量、配置和节点状态 |
| 配置编辑员 | 编辑和发布客户端、租户、配额、价格及路由策略 |
| 归档审阅员 | 查看完整 HTTP 归档、预览和下载正文 |
| 凭据管理员 | 新建和撤销客户端或上游凭据 |
| 初始管理员 | 上游连接与凭据绑定、节点设置、账号管理和操作审计 |

「近期管理操作」显示最近 100 条记录，包含配置发布、凭据与账号变更和 HTTP 归档读取。原始密钥和报文正文不会写入审计。审计记录的 HTTP 状态表示网关处理结果，归档下载的状态表示服务端开始返回响应。

管理密钥、数据库连接串和凭据加密主密钥由部署环境提供。启用页面凭据管理时，请用 `openssl rand -hex 32` 生成 `ORBIGATE_CREDENTIAL_KEY`，与数据库备份分开保存。双节点共用同一加密主密钥，并分别保留节点状态卷。修改数据库日志或正文保留期会影响两台节点共用的数据，双节点应使用相同的保留策略。修改容器内监听端口时也需要同步调整宿主机端口映射、健康探测及 HAProxy 后端。

## 版本迁移与升级

启用管理 API 时，网关会在开放监听前执行 `migrations/` 下的迁移。SQLx 在 `_sqlx_migrations` 记录应用版本和校验和。第一个迁移可接管已有的第 8 步数据库，保留原有配置、日志和归档。后续表结构变更应通过新增迁移实现。

升级前先停止流量并等待日志和报文归档写入，备份数据库并保留当前镜像标签及运行配置。使用独立镜像标签构建新版本。

```bash
docker compose stop gateway
export ORBIGATE_IMAGE=orbigate:trial-v2
docker compose up --build --wait
```

确认健康检查、当前配置版本、历史日志和至少一次模型请求。配置修改可以通过管理 API 重新应用旧版本内容并生成新版本。若要回退不兼容的数据库迁移，将升级前备份恢复到新数据库。把 `ORBIGATE_IMAGE` 和 `ORBIGATE_DATABASE_URL` 指向旧镜像和恢复库，再执行 `docker compose up --no-build --wait`。

管理台重构应用迁移 4。日志补写和管理权限应用迁移 5。集群共享限流应用迁移 6。周期配额预占应用迁移 7。回切到缺少相应迁移的旧镜像时，使用升级前备份恢复的数据库。启用「全节点共享」或「预占后拦截」前，先完成所有节点的升级并排空受影响的在途请求，待各节点同步配置后恢复流量。

## 备份与恢复演练

在运行该 Compose 项目的同一目录和环境中执行。以下命令使用默认的 `orbigate` 数据库。备份包含已经提交的配置、请求日志、token 用量和数据库归档，按敏感数据保管。仍在本地卷中的报文需要单独保存。

```bash
umask 077
backup_file="$HOME/orbigate-$(date +%Y%m%d-%H%M%S).dump"
docker compose exec -T postgres sh -ec \
  'exec pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > "$backup_file"

docker compose exec -T postgres createdb -U orbigate orbigate_restore
docker compose exec -T postgres pg_restore -U orbigate -d orbigate_restore \
  --exit-on-error --single-transaction --no-owner --no-privileges < "$backup_file"

docker compose exec -T postgres psql -U orbigate -d orbigate_restore -v ON_ERROR_STOP=1 -c \
  'SELECT max(revision) FROM orbigate_config_revisions; SELECT count(*) FROM orbigate_request_logs; SELECT count(*) FROM orbigate_http_exchanges;'
```

用恢复库验证网关前，保存原连接串，然后将 `ORBIGATE_DATABASE_URL` 的库名改为 `orbigate_restore` 并执行 `docker compose up -d --no-deps --wait gateway`。检查管理 API 返回的配置版本、指定请求的日志和分类 token 用量。已开启归档时，按请求 ID 读回归档清单和四段报文。验证后用原连接串再次启动网关即可回到原库。

2026-12-09 在本地 Docker Compose 和 PostgreSQL 16 完成演练。三种协议各发送一次 JSON 和 SSE 请求，随后在重启后及恢复库上分别比对配置版本 2、六条请求日志、六份归档清单和 24 段报文。

## 性能基线

使用 Python 3.8 或更新版本，在仓库根目录运行。

```bash
cargo build --locked --release
python3 scripts/benchmark_gateway.py --requests 120 --concurrency 8
```

脚本在本地启动 Release 网关和固定响应的上游，逐项验证三种协议的 JSON 响应和 SSE 完整结束事件。每种模式先预热，再发送 120 个请求，并发为 8，每次请求建立新连接。SSE 上游在首个事件与结束事件之间固定等待 15 ms。报告包括成功吞吐、完整响应 P95、首个 SSE 事件 P95 和失败率。测试使用回环网络并关闭 PostgreSQL 和报文归档，用于对比网关转发回归。

2026-12-09 单次测量，Apple M2、macOS 27.2.1、Rust 1.100.0、Python 3.9.6。每种模式失败率均为 0%，共完成 720 个计时请求。

| 协议 | 模式 | 成功请求/秒 | 完整响应 P95（ms） | 首事件 P95（ms） |
| --- | --- | ---: | ---: | ---: |
| Chat Completions | JSON | 2485.13 | 4.36 | — |
| Chat Completions | SSE | 394.80 | 21.89 | 2.85 |
| Responses | JSON | 1530.54 | 8.35 | — |
| Responses | SSE | 404.89 | 21.52 | 2.79 |
| Anthropic Messages | JSON | 2528.57 | 4.55 | — |
| Anthropic Messages | SSE | 387.88 | 23.10 | 3.62 |
