# OrbiGate 双节点运维

## 启动

两台网关共用一个 PostgreSQL 数据库，由 HAProxy 接收推理请求。沿用[部署指南](deployment.md)中的数据库和密钥环境变量，并使用独立 Compose 项目名。两个节点必须能解析同一套路由配置引用的密钥。不同节点的本地报文归档使用独立卷。

```bash
docker build --tag orbigate:ha-v2 .
export ORBIGATE_IMAGE_A=orbigate:ha-v2
export ORBIGATE_IMAGE_B=orbigate:ha-v2
cluster=(docker compose -f compose.ha.yaml -p orbigate-ha)
"${cluster[@]}" up -d --no-build --wait
```

默认推理地址为 `127.0.0.1:8080`，A、B 的管理端口分别为 9091、9092，指标端口分别为 9090、9093。可在启动前用 `ORBIGATE_HTTP_PORT`、`ORBIGATE_ADMIN_PORT_A/B` 和 `ORBIGATE_METRICS_PORT_A/B` 避开端口冲突。

## 配置同步与就绪

在任一节点的管理端提交配置。数据库使用 `expected_revision` 防止并发覆盖。成功提交立即切换发布节点的新请求，另一节点按 `management.config_sync_interval_secs` 检查更新，默认间隔 2 秒。进入网关处理时已取得的路由快照会保留到请求结束。

`GET /readyz` 返回本机配置版本。节点发现新版本但无法应用时返回 503，并暂停接收新推理请求，直到应用后续有效版本。数据库短时不可达时保留本机的就绪状态和已加载配置。客户端限速、并发上限及上游健康计数按节点生效，租户用量使用共用数据库。

## 滚动升级

兼容第 12 步镜像的窗口内，HAProxy 接受旧节点对 `/readyz` 返回的 404。混合运行期间暂停管理端配置发布，完成两台升级后恢复。以下示例先升级 A。

```bash
lb() { printf '%s\n' "$1" quit | "${cluster[@]}" exec -T proxy nc -w 2 127.0.0.1 9999; }
lb 'show stat' | awk -F, '$1 == "gateway" && $2 == "b" {print "status=" $18}'
lb 'set server gateway/a state drain'
lb 'show stat' | awk -F, '$1 == "gateway" && $2 == "a" {print "scur=" $5 ", status=" $18}'
```

确认 B 为 `UP` 后排空 A，等 A 的 `scur=0` 再替换镜像。需要保存验收证据时，先按请求 ID 确认已完成请求的日志和归档已入库。

```bash
export ORBIGATE_IMAGE_A=orbigate:ha-v2
"${cluster[@]}" up -d --no-build --no-deps --wait gateway-a
lb 'set server gateway/a state ready'
lb 'show stat' | awk -F, '$1 == "gateway" && $2 == "a" {print "status=" $18}'
```

确认 A 为 `UP`、管理端版本正确，并发送探测请求，再用同样顺序升级 B。网关收到 SIGTERM 时停止接受新连接，给现存 HTTP 请求预留 `server.shutdown_timeout_secs`，默认 30 秒。Compose 的 `stop_grace_period` 默认 40 秒，应大于网关自己的停机期限。

## 突发故障与 SSE

HAProxy 通过周期探测摘除失效节点。新请求随后进入存活节点。已从故障节点收到首帧的 SSE 会中断，响应中缺少协议结束事件。HAProxy 禁用了自动重试，因此这些流不会被发送给另一个节点重新执行。故障探测窗口内的新请求仍可能失败。

PostgreSQL 暂停时，已开始的 SSE 可以继续，匹配强制配额的新请求返回 503。已写入节点持久化卷的待补写记录会在数据库恢复后自动入库。单实例 HAProxy 停止时，两个网关仍可保持就绪，入口在 HAProxy 恢复后重新接收请求。

## 复现验收

使用 Python 3.9 或更新版本及 Docker Compose。用第 13 步提交构建应用迁移 4 前的基线镜像，再从当前工作区构建候选镜像。脚本使用独立项目和固定响应上游，结束时只清理演练项目的容器和数据卷。

```bash
baseline_dir="$(mktemp -d)"
git archive 70e184b | tar -x -C "$baseline_dir"
docker build -t orbigate:pre-console-ha "$baseline_dir"
rm -r -- "$baseline_dir"
docker build -t orbigate:console-ha-candidate .

python3 scripts/verify_ha.py \
  --baseline orbigate:pre-console-ha \
  --candidate orbigate:console-ha-candidate \
  --restore-database-on-rollback
```

脚本在升级前保存一条含分类 Token 和费用的真实网关请求。逐个替换节点后，验证其日志及四段归档仍可读取，再测试配置同步、SIGTERM 和 SIGKILL 下三种协议的在途 SSE。

启用 `--restore-database-on-rollback` 时，脚本先备份旧库，回切时恢复到独立数据库，排空并停止两台候选网关后再用旧镜像启动。`r1` 的配置、Token 用量、费用和四段报文应与备份一致。数据库兼容时可以省略该参数，让脚本按节点滚动回切并继续使用原库。

第 12 步到第 13 步的本地验收使用 Docker Desktop arm64、PostgreSQL 16 和 HAProxy 3.2。固定上游在首帧之后约 7 秒发送结束事件。

| 场景 | 实测结果 |
| --- | --- |
| 配置同步 | A 发布 r2，B 在约 0.27 秒后应用。两台节点都向新请求公布新模型，B 上 3 条旧模型 SSE 完整结束并归档。 |
| 滚动替换两个旧节点 | 排空后替换，每台 3 条已开始 SSE 均完整结束并归档。替换期间对存活节点的探测共 51 次，全部成功。 |
| SIGTERM | 发送信号前已收到首帧的 3 条 SSE 均收到结束事件，节点正常退出。 |
| SIGKILL | 故障节点上的 3 条 SSE 均缺少结束事件，测试客户端报告 `IncompleteRead`。上游计数逐条确认为 1 次。B 上的已有流完整结束，3 种新 SSE 在故障后约 4.29 秒内均收到首帧，随后全部完整结束。 |

## 管理台版本回切验收

候选镜像为包含管理台多语言的 `a32e44a`。两次演练均验证了配置同步、三种协议的在途 SSE、请求日志、四段报文的 SHA-256 摘要及分类 Token 和费用。

| 路径 | 本地验收结果 |
| --- | --- |
| 从 `70e184b` 升级，恢复旧库后回切 | 升级期间存活节点的 31 次探测均成功。回切前 3 条在途 SSE 完整结束，两台旧镜像在恢复库上加载 r1，原候选库仍保留 r2。 |
| 从 `bc4ea15` 升级并使用原库回切 | 逐节点升级和回切期间共 58 次探测均成功。每次镜像替换前，3 条在途 SSE 均完整结束并归档。回切后两台节点继续使用 r2。 |

两次演练都确认 SIGTERM 后在途 SSE 正常完成，SIGKILL 中断故障节点的在途流，存活节点承接新流，每个请求只向固定上游发出一次调用。

### 迁移 5 升级与回切

以 `a32e44a` 为基线，将包含迁移 5 的候选镜像逐节点升级，并使用 `--restore-database-on-rollback` 回切。每台节点排空时，3 条在途 SSE 正常结束并入库。升级期间存活节点的 30 次探测全部成功。B 在 1.78 秒后应用 r2。

SIGTERM 演练中的 3 条流全部完成。SIGKILL 中断故障节点的 3 条在途流，存活节点的已有 SSE 继续完成，三种协议的新流均在 4.06 秒内收到首帧。固定上游确认每个请求只收到一次。两台节点最终在独立恢复库上启动旧镜像，验证升级前的请求日志、四段正文摘要、分类 Token 和费用。

### 迁移 6 升级与回切

从 `orbigate:live-limits` 基线逐节点升级到迁移 6。两台节点各有 3 条在途 SSE 正常结束并归档，替换期间存活节点的 25 次探测全部成功。SIGTERM 下 3 条 SSE 正常结束。SIGKILL 中断故障节点上的 3 条 SSE，存活节点继续完成已有流，三种协议的新流均在 4.21 秒内收到首帧。恢复备份并回切前，3 条在途 SSE 正常结束。两版均能读取升级前的请求日志、四段正文、分类 Token 和费用。此演练沿用默认的按节点限流配置。

### 迁移 7 升级与回切

从迁移 6 逐节点升级到迁移 7，两台节点各有 3 条在途 SSE 完成并归档，升级期间存活节点的 30 次探测全部成功。回切前排空中的 3 条 SSE 正常结束。两台旧镜像在恢复库上成功读取升级前的请求日志、四段正文、分类 Token 和费用。

## 配额和依赖故障演练

```bash
docker build -t orbigate:operations .
python3 -B scripts/verify_operations.py --image orbigate:operations --requests 7200 --concurrency 32
```

脚本启动独立 Compose 项目，用固定上游混跑三种协议的 JSON 和 SSE，同时启用 PostgreSQL、四段 HTTP 归档、模型计价和强制配额。检查每条请求的输入、缓存命中、输出和四段归档，报告吞吐量、完整响应 P95 和首个 SSE 事件 P95。故障段会停止 PostgreSQL，验证仍在进行的 SSE、强制配额请求和落盘，再强制重启两台网关验证补写。最后停止并重启 HAProxy，分别检查网关就绪和入口恢复。

脚本还会发布客户端请求体上限、客户端通用输出上限和指定模型的输出上限。分别向两个节点发送 JSON 和 SSE，请求达到上限时正常转发，超过请求体上限返回 413，超过输出上限返回 400。

针对单次请求限制的复验使用 24 并发混跑 360 条请求，并再次执行 PostgreSQL 和 HAProxy 中断演练。发布 1,024 字节请求体上限、96 Token 客户端上限和 64 Token 指定模型上限后，两台节点分别通过 7 项准入检查。

模型流量策略复验在相同混跑规模下发布仅允许 Chat Completions 和 Responses 的模型配置。两台节点均以 403 拒绝该模型的 Messages 请求，并以 429 拒绝超过模型速率的突发请求。其他模型仍可按各自的授权和客户端限制调用。

热更新复验在两台节点各保留一条并发不限时建立的 SSE。预校验并发限制后，原策略仍可接收新请求。发布新版本将模型并发限制为 1 后，两台节点均对该模型的新请求返回 429。在途 SSE 正常结束，随后新请求重新获准进入。360 条 JSON／SSE 混跑和依赖故障演练同期通过。

集群限流演练使用迁移 6，在客户端页将「流量限制范围」设为「全节点共享」。两台节点共用客户端总并发和模型并发上限，35 秒 SSE 持续占用并发名额。短时 PostgreSQL 中断期间，新请求收到 503，在途流正常结束。移除租约后，在途流关闭并记录 `traffic_state_unavailable`。节点被 SIGKILL 后，存活节点在旧租约到期后恢复接流。向两台节点发送突发请求时，同一模型共用每秒总额度，超限响应带有 `Retry-After: 1`。

在 11 Token 的阈值下，两个节点曾同时放行 4 条各消耗 11 Token 的请求。44 Token 入账后，两台节点均对后续请求返回 429。按模型单独生效的规则允许其他模型继续。两模型累计花费达到 65 µCNY 时，共享费用规则同时拦截两个模型。规则依据已入账用量判断是否拦截。

预占模式演练中，A 上的 SSE 占用 16 Token 和 24 µCNY。B 在余额不足时返回 429，随后在该 SSE 按 11 Token 和 13 µCNY 结算后接收了预算较小的请求。上游提前结束 SSE 以及网关节点被 SIGKILL 后，未核实用量继续计入预占，存活节点仍执行共享额度。

原生 Token 计数演练在两台节点分别调用 Responses 和 Messages 计数接口，核对请求日志、HTTP 归档和生成账目。两台节点均记录上游返回的 19 个输入 Token，生成用量仍为空。随后让固定上游仅在收到 `stream_options.include_usage` 时接受 Chat Completions 流，成功返回并结算 11 Token，预占余额归零。

加权路由演练中，两台节点对同优先级的两个上游分别按 3∶1 和指定模型的 1∶3 分流。热更新后，两台节点按新权重接收请求，发布前建立的 SSE 收到结束事件，固定上游只收到一次调用。随后加入高权重的不可达上游，两台节点在首次连接失败后转发至同组实例，后续请求继续按两台健康上游的相对权重分配。备用组在健康同组实例可用时保持待命。

上游策略演练中，两台节点分别验证了租户继承和客户端收窄。策略更新后，新请求进入指定上游，更新前的 SSE 正常结束且上游只收到一次调用。生成和 Token 计数端点在范围外时返回 403。发布越出租户范围的客户端配置返回 400，当前配置版本保持不变。指定上游不可达时，两台节点只尝试名单内的实例，熔断后返回 503。

本地 Docker Desktop arm64 使用 PostgreSQL 16 和 HAProxy 3.2。32 并发下发送 7,200 条请求，两台节点各处理 3,600 条。14.95 秒完成，吞吐量为 481.45 请求/秒。全部请求成功并核对入库，最后一批归档和账目在流量结束约 1 秒后查验通过。以下结果包含本地上游的固定延迟。

| 协议 | JSON 完整响应 P95 | SSE 完整响应 P95 | SSE 首事件 P95 |
| --- | ---: | ---: | ---: |
| Chat Completions | 72.12 ms | 71.79 ms | 71.76 ms |
| Responses | 72.03 ms | 72.03 ms | 71.99 ms |
| Messages | 71.94 ms | 72.86 ms | 72.83 ms |
