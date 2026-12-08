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
- 带 token 时，除页面本身（`GET /`）和两个探针（`GET /healthz`、`GET /readyz`）外的所有请求都需要 `Authorization: Bearer <token>`，包括 `GET /metrics`。页面会在收到 401 后提示输入，token 只存在 `sessionStorage` 里。
- 非 GET 请求会校验 `Sec-Fetch-Site` / `Origin`：跨站请求返回 403。可用 `-trusted-origins` 放行反向代理域名。
- `POST`/`PUT`/`PATCH` 必须是 `application/json`（HTML 表单发不出这个类型），请求体上限 256 KiB，超限返回 `413`。每个请求体只能包含一个 JSON 对象。
- 请求体里的 `id` / `clusterID` 与 URL 里的 ID 规则相同：`[A-Za-z0-9_-]{1,128}`。
- 集群的 `dorisFEURL` 只能是 `http`/`https`，且默认拒绝回环、链路本地（含 `169.254.169.254`）、未指定与多播地址；私网地址默认允许（Doris FE 通常在私网），可用 `-doris-deny-private` 收紧，用 `-doris-allowed-hosts` 放行回环等地址。
- Doris 密码只写不读：接口永不返回密码，只返回 `dorisPasswordSet`；提交时留空表示保持原值。

## 错误语义

- `400`：请求本身的问题（校验失败、集群未启用、没有启用的规则），响应里带具体原因。
- `404`：资源不存在，或 ID 不符合 `[A-Za-z0-9_-]{1,128}`。对没有在运行的集群调用 `stop` 也返回 `404`，以便和“确实停掉了”区分。
- `409`：集群还在停止中（`DELETE` 时停不下来就不会删配置），或进程正在退出。
- `502`：请求依赖的外部服务连不上（Kafka、Doris）。响应只给出简短原因（如 `connection refused`、`timed out`），不带地址、DSN 等内部信息，完整错误只写日志。
- `500`：服务端故障（如 MySQL 不可用），响应固定为 `internal error`，真实原因只写日志，避免把 DSN、主机名泄露给调用方。

保存集群或规则时，如果配置已落库但运行中的集群重启失败，接口仍返回 `200`/`201`，并在响应里附带 `restartError`，页面会提示“运行中的集群未重启”。这样配置状态和运行状态不会被静默地混为一谈。

## 运维接口

- `GET /healthz`：只表示 HTTP 进程存活，正常返回 `200 ok`。
- `GET /readyz`：表示服务可以接流量。MySQL 模式下会执行 `PingContext`，内存模式下会检查引擎未关闭；失败时返回 `503`，响应体固定为 `not ready`，具体原因只写日志。
- `GET /metrics`：以 Prometheus 文本格式导出当前进程内所有运行中 runtime snapshot 的指标。指标里带集群与规则标签，所以它**需要 bearer token**，Prometheus 抓取时要在 `authorization` 里配置。

`/healthz`、`/readyz` 和页面本身在配置 bearer token 时仍然公开，便于 Kubernetes、负载均衡直接探测。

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
- `STREAMLET_WEB_DORIS_ALLOWED_HOSTS`：允许作为 Doris FE 的主机或 CIDR，逗号分隔；用于放行默认拒绝的回环 / 链路本地地址。
- `STREAMLET_WEB_DORIS_DENY_PRIVATE`：设为 `true` 时同时拒绝私网 Doris FE 地址（默认允许）。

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

页面是一个零依赖的单页控制台，由 `ui/index.html`、`ui/app.css`、`ui/app.js` 三个文件在启动时拼成一个文档返回（`GET /`），不额外暴露静态资源路由。页面内置的 `<script>` / `<style>` 由 `Content-Security-Policy` 的 `sha256-…` 哈希锁定，不使用 `unsafe-inline`。

顶部只有两个视图：**集群** 和 **规则**。右上角是刷新、自动刷新开关（每 5 秒）、操作记录和令牌入口。

- **集群**：左侧是集群列表，可按名称、topic、库表搜索，按状态筛选；右侧是选中集群的详情。
  - 详情顶部是数据流向条：Kafka 消费 → 规则处理 → Doris 写入，三段各自显示速率，下方是最近 10 分钟的入站/出站折线（可切换成数据表）。
  - 三个分区：**运行态**（拓扑图、节点表、连线表、原始快照）、**规则**（该集群的规则，可直接启停、编辑、新建）、**配置**（只读的集群配置，含启用开关）。
  - 拓扑图按数据流向分层；面板够宽时从左到右绘制，窄时改为自上而下。节点可聚焦，聚焦或悬停显示计数与队列详情。
  - 操作按钮随状态变化：运行中只有“停止 / 重启”，未运行时只有“启动”；不可启动的原因会显示在标题下方。
- **规则**：按集群分组列出全部规则，可按名称、指标、service、topic 搜索，按集群、写入方式、状态筛选。

连接状态是单独探测的：“进程在运行”只说明 pipeline 活着，并不说明它连得上 Kafka 或 Doris。运行中的集群每 10 秒探测一次，页面在流向条的两端显示结果；连不上时集群状态显示为“异常”，并在详情顶部给出原因和上次成功时间。未运行的集群可以在详情顶部点“测试连接”，新建或编辑集群时也可以在弹窗里先测再保存。

其他交互：

- **批量操作**：集群列表和规则表都支持勾选（表头可全选当前列表）。规则可以批量启用、停用、删除，每个受影响的运行中集群只重启一次；集群可以批量启动、停止。成功的对象会从勾选中移除，失败的保持勾选并说明原因。
- **操作记录**：弹窗上半部分是服务端记录（最近 500 次变更请求，刷新页面后仍在，含来源地址），下半部分是本次打开页面后的操作结果。
- **新建集群**可以从已有集群复制配置，Doris 的批量参数等低频字段折叠在“高级选项”里。
- **删除集群**需要输入集群名确认。
- 服务端返回的错误在页面上会翻译成中文并去掉内部前缀（如 `kafka:` / `doris:`）。
- 窄屏（宽度不超过 640px）下表格改成卡片，每行字段带标签。

集群和规则的新建、编辑都在弹窗里完成，字段校验与后端一致，错误显示在对应字段下方，修改该字段后错误即消失。停止、重启、删除需要二次确认。操作结果以 toast 提示；错误会同时留在“操作记录”里，不会自动消失。

地址栏使用 hash 路由（`#/clusters/<id>/<tab>`、`#/rules`），刷新页面后停留在同一处。窄屏下列表和详情分开显示，选中集群后通过“集群列表”返回。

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
6. 通过 `/api/runtime` 查看集群级总览，通过 `/api/clusters/{id}/runtime` 查看原始 Runtime 快照，通过 `/api/clusters/{id}/runtime/detail` 查看节点级运行详情和连接健康，通过 `/api/clusters/{id}/runtime/history` 取最近 10 分钟的流量采样（页面折线图的数据来源，所以刷新页面或换浏览器后曲线不会清空）。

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
- 使用 `writeMode` 选择写入方式：`aggregate`（默认）或 `direct`。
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
  "writeMode": "aggregate",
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
- `GET /api/clusters/{id}/runtime/detail`
- `GET /api/clusters/{id}/runtime/history`
- `POST /api/clusters/{id}/test`
- `POST /api/clusters/test`
- `POST /api/clusters/bulk`
- `GET /api/rules`
- `POST /api/rules`
- `GET /api/rules/{id}`
- `PUT /api/rules/{id}`
- `DELETE /api/rules/{id}`
- `POST /api/rules/bulk`
- `GET /api/runtime`
- `GET /api/audit?limit=`

补充说明：

- `GET /api/clusters/{id}/runtime/detail` 的 `traffic` 是入站、指标点、出站、错误四项累计计数，`health.kafka` / `health.doris` 是两个端点的连通性（只在集群运行时出现）。`/api/runtime` 的每个集群带同样的 `health`。
- `POST /api/clusters/{id}/test` 用已保存的配置探测 Kafka 和 Doris；`POST /api/clusters/test` 用请求体里未保存的配置探测，密码留空时取该 `id` 已保存的密码。探测走与写入相同的地址策略，所以回环的 Doris FE 会被拒绝。
- `POST /api/clusters/bulk` 的 `action` 是 `start` 或 `stop`，每个集群单独返回结果，停止一个本来就没在运行的集群算成功（`status` 为 `not running`）。
- `POST /api/rules/bulk` 的 `action` 是 `enable`、`disable` 或 `delete`，返回 `changed`、`failed`、`restarted` 和 `restartErrors`。单次请求最多 200 个 ID。
- `GET /api/audit` 返回最近的变更请求（新的在前），`limit` 默认为 500，即全部。

只有启动真实集群 Runtime 时才需要 Kafka 和 Doris。规则、集群管理页面以及自动化测试不依赖外部服务。
