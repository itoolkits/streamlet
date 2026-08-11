# Streamlet Web

`cmd/streamlet-web` 是一个基于 Streamlet 库实现的指标处理可视化管理台。它把规则管理、集群配置、运行控制和 Web 页面放在 `cmd` 应用内，根包 `github.com/itoolkits/streamlet` 仍然保持通用流处理库定位。

## 启动方式

开发模式默认使用内存元数据仓库，不需要 MySQL，且默认只监听回环地址：

```bash
go run ./cmd/streamlet-web -http 127.0.0.1:8080
```

生产元数据可以使用 MySQL：

```bash
go run ./cmd/streamlet-web \
  -http 0.0.0.0:8080 \
  -auth-token "$(openssl rand -hex 32)" \
  -mysql-dsn 'user:pass@tcp(127.0.0.1:3306)/streamlet?parseTime=true' \
  -table-prefix streamlet_web
```

设置 `-mysql-dsn` 后，程序启动时会自动创建缺失的元数据表。设置 `-worker-id` 后，程序还会通过已有的 MySQL coordinator 表注册当前 worker。

## 访问控制

每个写接口都会直接操作真实的 Kafka consumer 和 Doris 写入，所以：

- 默认监听 `127.0.0.1:8080`。绑定到非回环地址时**必须**提供 `-auth-token`，否则启动即拒绝。
- 带 token 时，除页面本身（`GET /`）和运维探针（`GET /healthz`、`GET /readyz`、`GET /metrics`）外的所有请求都需要 `Authorization: Bearer <token>`。页面会在收到 401 后提示输入，token 只存在 `sessionStorage` 里。
- 非 GET 请求会校验 `Sec-Fetch-Site` / `Origin`：跨站请求返回 403。可用 `-trusted-origins` 放行反向代理域名。
- `POST`/`PUT`/`PATCH` 必须是 `application/json`（HTML 表单发不出这个类型），请求体上限 256 KiB。
- Doris 密码只写不读：接口永不返回密码，只返回 `dorisPasswordSet`；提交时留空表示保持原值。

## 错误语义

- `400`：请求本身的问题（校验失败、集群未启用、没有启用的规则），响应里带具体原因。
- `404`：资源不存在，或 ID 不符合 `[A-Za-z0-9_-]{1,128}`。
- `409`：集群还在停止中（`DELETE` 时停不下来就不会删配置），或进程正在退出。
- `500`：服务端故障（如 MySQL 不可用），响应固定为 `internal error`，真实原因只写日志，避免把 DSN、主机名泄露给调用方。

保存集群或规则时，如果配置已落库但运行中的集群重启失败，接口仍返回 `200`/`201`，并在响应里附带 `restartError`，页面会提示“运行中的集群未重启”。这样配置状态和运行状态不会被静默地混为一谈。

## 运维接口

- `GET /healthz`：只表示 HTTP 进程存活，正常返回 `200 ok`。
- `GET /readyz`：表示服务可以接流量。MySQL 模式下会执行 `PingContext`，内存模式下会检查引擎未关闭；失败时返回 `503`。
- `GET /metrics`：以 Prometheus 文本格式导出当前进程内所有运行中 runtime snapshot 的指标。

这些接口在配置 bearer token 时仍然公开，便于 Kubernetes、负载均衡和 Prometheus 直接探测。业务 API 仍然受 token 和 origin 检查保护。

## 配置项

所有 flag 都可以通过环境变量传入：

- `STREAMLET_WEB_HTTP`：HTTP 监听地址，默认 `127.0.0.1:8080`。
- `STREAMLET_WEB_AUTH_TOKEN`：bearer token；监听非回环地址时必填。
- `STREAMLET_WEB_TRUSTED_ORIGINS`：允许发起写请求的额外 Origin，逗号分隔。
- `STREAMLET_WEB_MYSQL_DSN`：可选 MySQL DSN，用于规则、集群等元数据存储。
- `STREAMLET_WEB_TABLE_PREFIX`：元数据表前缀，默认 `streamlet_web`。
- `STREAMLET_WEB_COORDINATOR_TABLE`：MySQL coordinator 表名，默认 `streamlet_instances`。
- `STREAMLET_WEB_WORKER_ID`：可选 worker ID，配置后会注册到 coordinator。
- `STREAMLET_WEB_WORKER_SERVICE`：worker 服务名，默认 `metrics`。
- `STREAMLET_WEB_WORKER_ADDR`：worker HTTP 地址。
- `STREAMLET_WEB_WORKER_RPC_ADDR`：worker RPC 地址。

## 容器部署

根目录提供了多阶段 `Dockerfile`，只构建 `cmd/streamlet-web`，运行阶段使用非 root 用户：

```bash
docker build -t streamlet-web:local .
docker run --rm -p 8080:8080 \
  -e STREAMLET_WEB_HTTP=0.0.0.0:8080 \
  -e STREAMLET_WEB_AUTH_TOKEN="$STREAMLET_WEB_AUTH_TOKEN" \
  -e STREAMLET_WEB_MYSQL_DSN='user:pass@tcp(mysql:3306)/streamlet?parseTime=true' \
  streamlet-web:local
```

本地联调可以直接使用根目录的 `docker-compose.yml` 启动 `streamlet-web + MySQL`：

```bash
STREAMLET_WEB_AUTH_TOKEN="$(openssl rand -hex 32)" docker compose up --build
```

compose 示例里的默认 token 和 MySQL 密码只用于本地联调，生产环境必须替换为外部注入的密钥，并把 MySQL 数据目录挂到受管存储。

## 页面交互

页面采用运维控制台布局：左侧菜单负责切换功能，顶部展示刷新、token 和新增入口，主体区域以表格列表为主。

- `总览`：展示集群总数、启用规则、运行集群、节点错误和运行摘要。
- `集群管理`：管理当前数据处理服务的进程集群。多个进程组成一个集群，协同消费 topic 中的 service 数据，并按 key 分组和聚合；页面支持按名称、ID、topic、Doris 目标查询，支持新增、编辑、删除、启动、停止、重启和查看运行详情。
- `规则管理`：规则依托在集群上，用于处理 topic 中的 service 指标数据；页面支持按名称、ID、service、metric 查询，支持按集群和启用状态筛选，并支持新增、编辑、删除。
- `运行态`：支持查询、刷新、按状态筛选、按错误/名称/流量排序，并支持“详情”和“快照”两个入口。

“详情”会拉取 `/api/clusters/{id}/runtime/detail`，展示节点状态、队列深度、错误计数和连线信息；“快照”会展示原始 Runtime Snapshot JSON，便于排查底层结构。

## 数据流

一个集群配置描述当前数据处理服务的一组进程实例、协同消费范围和结果写入参数。该集群下启用的规则会被编译成 Streamlet Job，用于处理 topic 中匹配的 service 数据。

规则支持两种写入模式：

- `aggregate`：Kafka -> 规则匹配 -> 窗口聚合 -> Doris
- `direct`：Kafka -> 规则匹配 -> 直接映射宽表 -> Doris

其中，`direct` 模式适合 Doris 表结构已经固定为 `tag1/tag2/.../time/metric1/metric2/...` 的场景。一个 `MetricPoint` 会展开成一行，`tag` 字段写入同名标签列，`time` 写入时间列，`metric` map 中的多个指标写入对应的 metric 列。

统一处理链路如下：

1. 使用 `connectors/kafka.NewSource` 消费 Kafka 消息。2. 使用应用内 decoder 解析统一指标 envelope。
3. 将 `data[]` 展开为单条指标记录。
4. 每条启用规则生成一条 Streamlet 分支；`aggregate` 模式会继续挂窗口节点，`direct` 模式会跳过窗口节点。
5. 使用 `connectors/doris.NewSink` 将结果攒批写入 Doris Stream Load。
6. 通过 `/api/runtime` 查看集群级总览，通过 `/api/clusters/{id}/runtime` 查看原始 Runtime 快照，通过 `/api/clusters/{id}/runtime/detail` 查看节点级运行详情。

Kafka 数据格式示例：

```json
{
  "topic": "metric-test-1",
  "svc": "ip-metric",
  "data": [
    {
      "time": "2023-01-01 12:00:00",
      "tag": {"tag1": "ip", "tag2": "cluster"},
      "metric": {"inbps": 1666.12, "outbps": 23435.11}
    }
  ]
}
```

## Doris 批量写入

集群配置里的三个字段直接透传给 Doris sink，留空即使用连接器默认值：

- `dorisBatchSize`：攒够多少行发一次 Stream Load，默认 500。
- `dorisFlushInterval`：Go duration 字符串，数据流静默这么久就把缓存写出去，默认 `1s`。每来一条记录都会重置这个计时器，所以持续有数据时会一直攒批。
- `dorisMaxRetries`：批次写入失败的额外重试次数，默认 0。重试沿用同一个 label，Doris 按 label 去重。

除此之外，缓存字节数超过 8 MiB、最早那行等待超过 5s，以及集群停止（runtime 调用 `Flush`）时也会触发写入，所以不会出现“最后一个不满的批次丢了”的情况。

## 规则配置

规则支持以下能力：

- 按 `topic` 和 `svc` 匹配输入记录。
- 使用 `metrics` 配置多个指标名，例如 `inbps`、`outbps`。
- 使用 `tagKeys` 配置分组维度。
- 支持 `sum`、`count`、`avg`、`min`、`max` 聚合。
- 支持 `tumbling` 和 `sliding` 窗口。
- 窗口大小、滑动间隔、延迟使用 Go duration 字符串，例如 `1m`、`30s`、`5s`。

多指标规则示例：

```json
{
  "clusterID": "cluster-1",
  "name": "带宽聚合",
  "topic": "metric-test-1",
  "service": "ip-metric",
  "metrics": ["inbps", "outbps"],
  "tagKeys": ["tag1", "tag2"],
  "aggregation": "sum",
  "windowType": "tumbling",
  "windowSize": "1m",
  "enabled": true
}
```

为了兼容旧配置，API 仍然接受单个 `metric` 字段。新规则建议使用 `metrics`。

## HTTP API

- `GET /api/clusters`
- `POST /api/clusters`
- `GET /api/clusters/{id}`
- `PUT /api/clusters/{id}`
- `DELETE /api/clusters/{id}`
- `POST /api/clusters/{id}/start`
- `POST /api/clusters/{id}/stop`
- `POST /api/clusters/{id}/restart`
- `GET /api/clusters/{id}/runtime`
- `GET /api/rules`
- `POST /api/rules`
- `GET /api/rules/{id}`
- `PUT /api/rules/{id}`
- `DELETE /api/rules/{id}`
- `GET /api/runtime`

只有启动真实集群 Runtime 时才需要 Kafka 和 Doris。规则、集群管理页面以及自动化测试不依赖外部服务。
