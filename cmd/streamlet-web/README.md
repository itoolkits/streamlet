# Streamlet Web

`cmd/streamlet-web` 是一个基于 Streamlet 库实现的指标处理可视化管理台。它把规则管理、集群配置、运行控制和 Web 页面放在 `cmd` 应用内，根包 `github.com/itoolkits/streamlet` 仍然保持通用流处理库定位。

## 启动方式

开发模式默认使用内存元数据仓库，不需要 MySQL：

```bash
go run ./cmd/streamlet-web -http :8080
```

生产元数据可以使用 MySQL：

```bash
go run ./cmd/streamlet-web \
  -http :8080 \
  -mysql-dsn 'user:pass@tcp(127.0.0.1:3306)/streamlet?parseTime=true' \
  -table-prefix streamlet_web
```

设置 `-mysql-dsn` 后，程序启动时会自动创建缺失的元数据表。设置 `-worker-id` 后，程序还会通过已有的 MySQL coordinator 表注册当前 worker。

## 配置项

所有 flag 都可以通过环境变量传入：

- `STREAMLET_WEB_HTTP`：HTTP 监听地址，默认 `:8080`。
- `STREAMLET_WEB_MYSQL_DSN`：可选 MySQL DSN，用于规则、集群等元数据存储。
- `STREAMLET_WEB_TABLE_PREFIX`：元数据表前缀，默认 `streamlet_web`。
- `STREAMLET_WEB_COORDINATOR_TABLE`：MySQL coordinator 表名，默认 `streamlet_instances`。
- `STREAMLET_WEB_WORKER_ID`：可选 worker ID，配置后会注册到 coordinator。
- `STREAMLET_WEB_WORKER_SERVICE`：worker 服务名，默认 `metrics`。
- `STREAMLET_WEB_WORKER_ADDR`：worker HTTP 地址。
- `STREAMLET_WEB_WORKER_RPC_ADDR`：worker RPC 地址。

## 页面交互

运行态区域每一行都支持“详情”和“快照”两个入口：

- “详情”会拉取 `/api/clusters/{id}/runtime/detail`，展示节点状态、队列深度、错误计数和连线信息。
- “快照”会展示原始 Runtime Snapshot JSON，便于排查底层结构。

## 数据流

一个集群配置定义 Kafka 输入和 Doris 输出目标。该集群下启用的规则会被编译成 Streamlet Job。

规则支持两种写入模式：

- `aggregate`：Kafka -> 规则匹配 -> 窗口聚合 -> Doris
- `direct`：Kafka -> 规则匹配 -> 直接映射宽表 -> Doris

其中，`direct` 模式适合 Doris 表结构已经固定为 `tag1/tag2/.../time/metric1/metric2/...` 的场景。一个 `MetricPoint` 会展开成一行，`tag` 字段写入同名标签列，`time` 写入时间列，`metric` map 中的多个指标写入对应的 metric 列。

统一处理链路如下：

1. 使用 `connectors/kafka.NewSource` 消费 Kafka 消息。
2. 使用应用内 decoder 解析统一指标 envelope。
3. 将 `data[]` 展开为单条指标记录。
4. 每条启用规则生成一条 Streamlet 分支；`aggregate` 模式会继续挂窗口节点，`direct` 模式会跳过窗口节点。
5. 使用 `connectors/doris.NewSink` 将结果写入 Doris Stream Load。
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
