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

HAProxy 通过周期探测摘除失效节点。新请求随后进入存活节点。已从故障节点收到首帧的 SSE 会中断，响应中缺少协议结束事件。HAProxy 禁用了自动重试，因此这些流不会被发送给另一个节点重新执行。故障探测窗口内的新请求仍可能失败。共用的 PostgreSQL 与 HAProxy 是本部署的独立组件，以下演练覆盖网关节点故障。

## 复现验收

使用 Python 3.9 或更新版本及 Docker Compose。用第 12 步提交构建基线镜像，再从当前工作区构建候选镜像。脚本创建独立项目和固定响应上游，结束时清理该项目的容器和数据卷。

```bash
baseline_dir="$(mktemp -d)"
git archive 939a98b | tar -x -C "$baseline_dir"
docker build -t orbigate:stage12-ha-baseline "$baseline_dir"
rm -r -- "$baseline_dir"
docker build -t orbigate:stage13-ha-candidate .

python3 scripts/verify_ha.py \
  --baseline orbigate:stage12-ha-baseline \
  --candidate orbigate:stage13-ha-candidate
```

脚本依次替换两个旧节点、更新共用配置、向在途请求所在的网关发送 SIGTERM 和 SIGKILL，并检查 Chat Completions、Responses 与 Anthropic Messages 各自的 SSE 结束事件。

2026-12-09 本地验收使用 Docker Desktop arm64、PostgreSQL 16 和 HAProxy 3.2。固定上游在首帧之后约 7 秒发送结束事件。

| 场景 | 实测结果 |
| --- | --- |
| 配置同步 | A 发布 r2，B 在约 0.27 秒后应用。两台节点都向新请求公布新模型，B 上 3 条旧模型 SSE 完整结束并归档。 |
| 滚动替换两个旧节点 | 排空后替换，每台 3 条已开始 SSE 均完整结束并归档。替换期间对存活节点的探测共 51 次，全部成功。 |
| SIGTERM | 发送信号前已收到首帧的 3 条 SSE 均收到结束事件，节点正常退出。 |
| SIGKILL | 故障节点上的 3 条 SSE 均缺少结束事件，测试客户端报告 `IncompleteRead`。上游计数逐条确认为 1 次。B 上的已有流完整结束，3 种新 SSE 在故障后约 4.29 秒内均收到首帧，随后全部完整结束。 |
