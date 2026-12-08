# streamlet

`streamlet` 是一个 Go 实现的轻量级流计算库，提供显式 Job Graph、本地 DAG 运行时、bounded channel 回压、watermark、checkpoint barrier、状态快照、窗口聚合、分布式 key 路由和运行时可视化能力。

当前库的设计目标是：本地开发足够简单，分布式部署可以逐步打开；核心包保持清晰，MySQL、Redis、etcd、ZooKeeper 等协调后端作为独立子包接入。

## 安装

```bash
go get github.com/itoolkits/streamlet
```

当前模块声明 Go 版本为 `1.24`。

## Streamlet Web

仓库包含一个可运行的管理台服务 `cmd/streamlet-web`，提供规则管理、运行控制、健康检查、就绪检查和 Prometheus 指标。生产运行、容器镜像和 docker compose 示例见 [cmd/streamlet-web/README.md](cmd/streamlet-web/README.md)。

## 核心概念

### Record

所有数据和控制事件都通过 `Record` 流动：

```go
record := streamlet.Data("user-1", 100)
watermark := streamlet.Watermark(time.Now())
barrier := streamlet.Barrier("checkpoint-1")
```

`Record.Key` 用于 keyBy、hash routing、分布式聚合等场景。`Record.Meta` 可携带自定义元信息。`Watermark` 用于触发窗口计算，`Barrier` 用于 checkpoint。

### Job Graph

一个任务由 Source、Processor、Sink 和 Edge 组成：

```go
job := streamlet.NewJob("orders").
    AddSource("source", source).
    AddProcessor("double", streamlet.MapValues("double", func(ctx context.Context, value int) (int, error) {
        return value * 2, nil
    })).
    AddSink("sink", sink).
    Connect("source", "double").
    Connect("double", "sink")
```

运行任务：

```go
runtime := streamlet.NewRuntime(job)
if err := runtime.Run(context.Background()); err != nil {
    log.Fatal(err)
}
```

也可以异步启动：

```go
handle, err := runtime.Start(context.Background())
if err != nil {
    log.Fatal(err)
}

snapshot := handle.Snapshot()
err = handle.Wait()
```

### Fluent Builder

如果你想用更接近 Flink 的链式写法，可以用 `Builder` + `Stream`：

```go
builder := streamlet.NewBuilder("orders")
stream := streamlet.FromSource[int](builder, "source", source)
stream = streamlet.Map(stream, "double", func(ctx context.Context, value int) (int, error) {
    return value * 2, nil
})
stream.Sink("sink", sink)

job, err := builder.Build()
if err != nil {
    log.Fatal(err)
}

runtime := streamlet.NewRuntime(job)
```

链式 API 只是更顺手的构图方式，底层仍然会生成同一套 Job Graph，所以现有的验证、分布式路由、快照和 dashboard 都可以直接复用。

## 快速示例

下面是一个最小的本地流处理任务：

```go
package main

import (
    "context"
    "fmt"
    "log"

    streamlet "github.com/itoolkits/streamlet"
)

func main() {
    source := streamlet.SliceSource("numbers", []int{1, 2, 3}, func(value int) string {
        if value%2 == 0 {
            return "even"
        }
        return "odd"
    })

    mapper := streamlet.MapValues("double", func(ctx context.Context, value int) (int, error) {
        return value * 2, nil
    })

    sink := streamlet.NewSink("print", func(ctx context.Context, record streamlet.Record) error {
        fmt.Printf("key=%s value=%v\n", record.Key, record.Value)
        return nil
    })

    job := streamlet.NewJob("demo").
        AddSource("source", source).
        AddProcessor("double", mapper).
        AddSink("sink", sink).
        Connect("source", "double").
        Connect("double", "sink")

    if err := streamlet.NewRuntime(job).Run(context.Background()); err != nil {
        log.Fatal(err)
    }
}
```

## 常用算子

### Map

```go
processor := streamlet.MapValues("to-upper", func(ctx context.Context, value string) (string, error) {
    return strings.ToUpper(value), nil
})
```

### Filter

```go
processor := streamlet.FilterValues("only-positive", func(ctx context.Context, value int) (bool, error) {
    return value > 0, nil
})
```

### FlatMap

```go
processor := streamlet.FlatMapValues("split", func(ctx context.Context, value string) ([]string, error) {
    return strings.Fields(value), nil
})
```

### KeyBy / GroupBy

`KeyBy` 根据 typed value 生成 key：

```go
keyBy := streamlet.KeyBy("key-by-user", func(order Order) string {
    return order.UserID
})
```

`GroupBy` 适合直接处理 `any`：

```go
groupBy := streamlet.GroupBy("group", func(value any) string {
    return fmt.Sprint(value)
})
```

### Reduce

`ReduceValues` 会按 `Record.Key` 保存聚合状态：

```go
sum := streamlet.ReduceValues("sum", 0, func(current, next int) int {
    return current + next
})
```

### Union

`Union` 用于多路流合并：

```go
job.Connect("left-source", "union")
job.Connect("right-source", "union")
job.Connect("union", "sink")
```

### JoinLatest

`JoinLatest` 根据 key 做左右流 latest inner join。输入侧通过 `WithJoinSide` 标记：

```go
join := streamlet.JoinLatest("join", func(ctx context.Context, key string, left User, right Order) (Joined, error) {
    return Joined{User: left, Order: right}, nil
})

leftRecord := streamlet.WithJoinSide(streamlet.Data("user-1", user), streamlet.JoinLeftSide)
rightRecord := streamlet.WithJoinSide(streamlet.Data("user-1", order), streamlet.JoinRightSide)
```

## 窗口聚合

窗口算子依赖 watermark 触发。

### 滚动窗口

```go
window := streamlet.NewTumblingWindow(
    "count-10s",
    10*time.Second,
    0,
    func(ctx context.Context, state streamlet.WindowState) (streamlet.Record, error) {
        return streamlet.DataAt(state.Key, len(state.Records), state.End), nil
    },
)
```

### 滑动窗口

```go
window := streamlet.NewSlidingWindow(
    "sum-60s-every-10s",
    60*time.Second,
    10*time.Second,
    0,
    func(ctx context.Context, state streamlet.WindowState) (streamlet.Record, error) {
        sum := 0
        for _, record := range state.Records {
            sum += record.Value.(int)
        }
        return streamlet.DataAt(state.Key, sum, state.End), nil
    },
)
```

内置快捷窗口：

```go
count := streamlet.CountWindow("count", time.Minute, time.Minute, 0)
sum := streamlet.SumIntWindow("sum", time.Minute, time.Minute, 0)
```

### 窗口数量上限

窗口只有 watermark 才会关闭。如果上游从来不发 watermark（比如没有配置 event-time
提取的 Kafka source，或者中途静默的 socket），打开的窗口就会一直堆积到进程被 OOM。所有窗口
算子默认最多保留 `streamlet.DefaultWindowMaxBuckets`（100000）个窗口，超过之后会提前触发最老
的一批，宁可丢完整性也不丢进程：

```go
window := streamlet.NewTumblingWindow("count-10s", 10*time.Second, 0, agg,
    streamlet.WithMaxWindowBuckets(10000))
```

传 0 或负数表示不限制，只有在确定 watermark 一定会到的场景下才应该这么配。
`processor.(*streamlet.WindowProcessor).EvictedWindows()` 返回被提前触发的窗口数，不为 0 说明
输入缺少 watermark，或者上限相对 key 基数太低了。

另外，同一条记录落进多个滑动窗口时只会 clone 一次，各个窗口共享这份记录。聚合函数应该只读
`state.Records`，不要原地改写里面的内容。

## Edge 路由模式

连接节点时可以指定 EdgeMode：

```go
job.Connect("from", "to", streamlet.WithEdgeMode(streamlet.EdgeHash), streamlet.WithHashKey("key"))
```

支持的路由模式：

- `EdgeForward`：默认单目标转发。
- `EdgeBroadcast`：广播到所有下游。
- `EdgeRoundRobin`：轮询分发。
- `EdgeHash`：按 key hash 到某个本地下游。
- `EdgeDirect`：由 `Record.RouteTo` 指定目标。
- `EdgeDistributedHash`：按 key 路由到集群中负责该 key 的服务实例。

## 分布式 key 路由

分布式聚合的基本思路是：

1. 每个 worker 向 coordinator 注册自己。
2. 上游通过 `KeyBy` 或 `GroupBy` 给记录设置 key。
3. `EdgeDistributedHash` 根据 key 查找负责的服务实例。
4. 如果目标是本机，记录进入本地 bounded channel。
5. 如果目标是远端，记录封装成 `RecordEnvelope`，通过 RPC transport 发给远端 runtime。
6. 远端 runtime 调用 `Accept`，把记录投递到目标节点继续聚合。

### Job 配置

```go
job := streamlet.NewJob("distributed-orders").
    AddSource("source", source).
    AddProcessor("key-by-user", streamlet.KeyBy("key-by-user", func(order Order) string {
        return order.UserID
    })).
    AddProcessor("sum", streamlet.ReduceValues("sum", 0, func(current, next int) int {
        return current + next
    })).
    AddSink("sink", sink).
    Connect("source", "key-by-user").
    Connect(
        "key-by-user",
        "sum",
        streamlet.WithEdgeMode(streamlet.EdgeDistributedHash),
        streamlet.WithHashKey("key"),
        streamlet.WithService("agg-workers"),
    ).
    Connect("sum", "sink")
```

### Runtime 配置

```go
partitioner := cluster.NewConsistentHashPartitioner(64)
router := rpc.NewRouter(coordinator, partitioner, "worker-a")
runtime := streamlet.NewRuntime(job, streamlet.WithDistributedRouter(router))
```

`localID` 必须和当前实例注册到 coordinator 的 `ServiceInstance.ID` 一致。这样 router 才能判断某个 key 应该本地处理还是远程发送。

路由能力拆成两个接口，避免"配了分布式路由但发不出去"这种只能在运行时发现的问题：

```go
type Locator interface { // 谁负责这个 key、是不是本机
    Route(ctx context.Context, req DistributedRouteRequest) (cluster.ServiceInstance, bool, error)
    IsLocal(instance cluster.ServiceInstance) bool
}

type Transport interface { // 怎么把记录送过去
    Send(ctx context.Context, instance cluster.ServiceInstance, envelope RecordEnvelope) error
}
```

`*cluster.ClusterRouter`（即 `streamlet.NewClusterRouter` 的返回值）只是 `Locator`，单独传给
`WithDistributedRouter` 是编译错误。自定义 transport 用
`streamlet.NewDistributedRouter(locator, transport)` 组合；`rpc.NewRouter` 已经把两者装在一起了。

### 实例列表缓存

`Route` 是每条记录调用一次的，直连后端意味着每条记录一次 etcd quorum Range / MySQL SELECT /
1+N 次 redis 往返。`NewClusterRouter` 会自动把 coordinator 包一层 250ms 的读缓存
（`Register`/`Unregister` 会立刻失效缓存，所以自己的注册不会等一个 TTL 才可见；后端临时故障时
继续用上一次的结果，避免一次抖动打断整个集群的路由）。想自己定 TTL 就先包好再传进去：

```go
cached := cluster.NewCachingCoordinator(coordinator, 500*time.Millisecond)
router := rpc.NewRouter(cached, partitioner, "worker-a")
```

## Coordinator 后端

所有协调后端都实现同一个接口：

```go
type Coordinator interface {
    Register(ctx context.Context, instance cluster.ServiceInstance) error
    Heartbeat(ctx context.Context, id string) error
    Unregister(ctx context.Context, id string) error
    Instances(ctx context.Context, service string) ([]cluster.ServiceInstance, error)
}
```

### 注册与心跳

所有后端的注册都有生命周期：lease、TTL、session 到期后条目会被回收。只调用一次
`coordinator.Register` 的实例大约一个 TTL 之后就会从注册表里消失，而进程还在正常运行 ——
此时 `EdgeDistributedHash` 会静默退化成只投本地。用 `cluster.Register` 拿到一个会自动续约的
`*cluster.Registration`：

```go
registration, err := cluster.Register(ctx, coordinator, cluster.ServiceInstance{
    ID:      "worker-a",
    Service: "agg-workers",
    RPCAddr: "127.0.0.1:9001",
}, cluster.WithHeartbeatErrorHandler(func(err error) {
    log.Printf("heartbeat: %v", err)
}))
if err != nil {
    log.Fatal(err)
}
defer registration.Close() // 停止续约并从注册表摘除
```

- 首次写入是同步的：后端配置错会直接返回给调用方，而不是在 goroutine 里静默失败。
- 默认续约周期是后端 TTL 的 1/3（最低 100ms），可以用 `cluster.WithHeartbeatInterval` 覆盖。
- 心跳返回 `cluster.ErrNotRegistered`（条目已被回收）时会自动重新 `Register`。
- 续约循环不受创建它的请求 context 影响，`Close` 用独立 context 执行 `Unregister`。
- 最近一次续约失败可以用 `registration.Err()` 读取。

### Memory

适合本地测试和 demo：

```go
coordinator := cluster.NewMemoryCoordinator(30 * time.Second)

registration, _ := cluster.Register(ctx, coordinator, cluster.ServiceInstance{
    ID:      "worker-a",
    Service: "agg-workers",
    RPCAddr: "127.0.0.1:9001",
})
defer registration.Close()
```

### MySQL

先创建表：

```bash
mysql < cluster/mysql/schema.sql
```

使用方式：

```go
import mysqlcoord "github.com/itoolkits/streamlet/cluster/mysql"

coordinator, err := mysqlcoord.Open(dsn, "instances", 30*time.Second)
if err != nil {
    log.Fatal(err)
}
```

也可以自己创建 `*sql.DB`：

```go
coordinator := mysqlcoord.NewCoordinator(db, "instances", 30*time.Second)
```

MySQL coordinator 参考 bstream 的实现方式：通过 `instances` 表保存实例信息，worker 周期性 heartbeat，发现时按 service、status 和更新时间过滤在线实例。

### Redis

使用 go-redis：

```go
import (
    goredis "github.com/redis/go-redis/v9"
    rediscoord "github.com/itoolkits/streamlet/cluster/redis"
)

client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:6379"})
coordinator := rediscoord.NewCoordinator(
    rediscoord.NewGoRedisClient(client),
    "streamlet",
    30*time.Second,
)
```

Redis coordinator 的存储模型：

- `streamlet:instance:{id}`：实例 JSON，带 TTL。
- `streamlet:service:{service}`：服务下的实例 ID 集合。

### etcd

使用 etcd clientv3：

```go
import (
    clientv3 "go.etcd.io/etcd/client/v3"
    etcdcoord "github.com/itoolkits/streamlet/cluster/etcd"
)

client, err := clientv3.New(clientv3.Config{
    Endpoints: []string{"127.0.0.1:2379"},
})
if err != nil {
    log.Fatal(err)
}

coordinator := etcdcoord.NewCoordinator(
    etcdcoord.NewClientV3(client),
    "/streamlet",
    30*time.Second,
)
```

etcd coordinator 的路径模型：

```text
/streamlet/services/{service}/{instance-id}
```

`ClientV3` 按 TTL 缓存 lease：同一个 TTL 只 grant 一次，后台跑 `KeepAlive` 续约，写入复用这个
lease。所以心跳不会每次都产生一个新 lease。用完记得 `Close`，它会 revoke 持有的 lease，让 key
立刻消失而不是等一个 TTL：

```go
etcdClient := etcdcoord.NewClientV3(client)
defer etcdClient.Close()
```

### ZooKeeper

使用 go-zookeeper：

```go
import (
    gozk "github.com/go-zookeeper/zk"
    zkcoord "github.com/itoolkits/streamlet/cluster/zookeeper"
)

conn, _, err := gozk.Connect([]string{"127.0.0.1:2181"}, 5*time.Second)
if err != nil {
    log.Fatal(err)
}

coordinator := zkcoord.NewCoordinator(zkcoord.NewGoZKClient(conn), "/streamlet")
```

ZooKeeper coordinator 的路径模型：

```text
/streamlet/services/{service}/{instance-id}
```

每个实例使用 ephemeral node 表示在线状态。

## 注册和心跳

实际部署时，每个 worker 启动后应注册自己并定期 heartbeat：

```go
instance := cluster.ServiceInstance{
    ID:      "worker-a",
    Service: "agg-workers",
    Address: "127.0.0.1:9001",
    RPCAddr: "127.0.0.1:9001",
    Labels: map[string]string{"zone": "local"},
}

if err := coordinator.Register(ctx, instance); err != nil {
    log.Fatal(err)
}

go func() {
    ticker := time.NewTicker(5 * time.Second)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            _ = coordinator.Unregister(context.Background(), instance.ID)
            return
        case <-ticker.C:
            _ = coordinator.Heartbeat(ctx, instance.ID)
        }
    }
}()
```

## RPC Transport

RPC transport 基于 Go 标准库 `net/rpc`。

### 启动接收端

每个 worker 应围绕自己的 runtime 启动 RPC server：

```go
listener, err := net.Listen("tcp", "127.0.0.1:9001")
if err != nil {
    log.Fatal(err)
}

go func() {
    if err := rpc.NewServer(runtime).Serve(listener); err != nil {
        log.Println(err)
    }
}()
```

远端 worker 收到 `RecordEnvelope` 后，会调用：

```go
runtime.Accept(ctx, envelope)
```

然后记录会进入目标节点的 bounded inbox，继续执行本地 processor/sink。

### 创建 RPC Router

```go
router := rpc.NewRouter(coordinator, cluster.NewConsistentHashPartitioner(64), instance.ID)
runtime := streamlet.NewRuntime(job, streamlet.WithDistributedRouter(router))
```

如果 key 被分配到本机实例，runtime 直接本地投递；如果分配到远端实例，router 会通过 RPC 发送。

### 超时与连接

`ClientPool` 有两个可调超时（都在首次使用前设置，零值取默认）：

```go
pool := rpc.NewClientPool()
pool.DialTimeout = 3 * time.Second  // 默认 rpc.DefaultDialTimeout
pool.CallTimeout = 10 * time.Second // 默认 rpc.DefaultCallTimeout，ctx 无 deadline 时生效
```

拨号在锁外进行，同一地址的并发发送共享一次拨号，所以一个不可达的 peer 不会拖住发往其他 peer 的
流量。超时以剩余时长（而非绝对时间戳）传给服务端，避免跨机时钟偏移影响 deadline。

### 自定义 Value 类型

线格式是 gob，而 `Record.Value` 是 `any`。gob 不会编码未注册的具体类型，所以自定义 struct
需要收发两端都注册一次：

```go
type Order struct {
    ID     string
    Amount int
}

func init() {
    rpc.RegisterValueType(Order{})
}
```

基础类型（`int`/`string`/`float64`/`bool`/`[]byte`/`time.Time`）开箱可用。

## Dashboard

可以使用内置 dashboard 查看运行状态和拓扑：

```go
handler := dashboard.New(runtime)
log.Fatal(http.ListenAndServe("127.0.0.1:8080", handler))
```

访问：

```text
http://127.0.0.1:8080/
http://127.0.0.1:8080/api/runtime
```

## Prometheus Metrics

`metrics/prometheus` 是可选包，可以把 runtime snapshot 导出为 Prometheus 文本格式：

```go
import metricsprom "github.com/itoolkits/streamlet/metrics/prometheus"

mux := http.NewServeMux()
mux.Handle("/", dashboard.New(runtime))
mux.Handle("/metrics", metricsprom.NewHandler(
    runtime,
    metricsprom.WithConstLabels(map[string]string{"instance": "worker-a"}),
    metricsprom.WithNodeLabelKeys("zone"),
))

log.Fatal(http.ListenAndServe("127.0.0.1:8080", mux))
```

常见指标包括：

- `streamlet_runtime_running`
- `streamlet_runtime_node_count`
- `streamlet_runtime_edge_count`
- `streamlet_node_in_total`
- `streamlet_node_out_total`
- `streamlet_node_errors_total`
- `streamlet_node_queue_depth`
- `streamlet_node_state`
- `streamlet_distributed_records_total`

节点上的自定义 label 默认不会全部导出，避免 Prometheus 高基数问题。需要导出的 label 要通过 `WithNodeLabelKeys` 显式允许。

### 分布式 Metrics 聚合

小规模部署或 demo 场景下，可以通过 coordinator 发现同一 service 下的实例，并把各实例 `/metrics` 聚合成一个 endpoint：

```go
agg := metricsprom.NewAggregator(metricsprom.AggregatorConfig{
    Coordinator: coordinator,
    Service:     "agg-workers",
    MetricsPath: "/metrics",
})

mux.Handle("/metrics/cluster", agg)
```

实例注册时可以在 `ServiceInstance.Meta` 中声明 metrics 地址：

```go
instance := cluster.ServiceInstance{
    ID:      "worker-a",
    Service: "agg-workers",
    Address: "127.0.0.1:9001",
    Meta: map[string]string{
        "metrics_url": "http://127.0.0.1:8080/metrics",
    },
}
```

聚合器会优先使用 `Meta["metrics_url"]`，其次使用 `Meta["metrics_addr"]` + `MetricsPath`，最后使用 `Address` + `MetricsPath`。实例注册信息属于不可信输入，所以目标地址必须是 `http`/`https`，且默认拒绝回环、链路本地、未指定与多播地址（上面的 `127.0.0.1` 示例需要 `AllowedHosts: []string{"127.0.0.1"}`）；私网地址默认允许，可用 `DenyPrivate` 关闭。单实例响应体上限 `MaxBodyBytes`（默认 8 MiB），并发抓取上限 `MaxConcurrency`（默认 8），每个实例受 `Timeout` 约束。它适合开发、演示和小集群；生产大规模部署仍建议使用 Prometheus 原生服务发现或 federation。

## 测试

运行完整测试：

```bash
go test ./...
go test -race ./...
```

如果本地 Go 环境提示 `GOPATH` 和 `GOROOT` 相同，需要修正 Go 安装配置；这个警告不属于 streamlet 代码逻辑。

## 连接器适配

当前仓库已经内置了一些通用 helper，不需要再额外引入适配包：

- `ChannelSource`：chan -> Source
- `SliceSource`：slice -> Source
- `WriterSink` / `FileSink`：写入器类 Sink
- `TCPSource`：TCP 读取 Source
- `TickerSource`：定时触发 Source

额外的 connector 适配包放在 `connectors/` 下：

- `connectors/udp`：UDP source / sink（sink 复用一条 socket，实现 `Closer`，管线停止时由 runtime 关闭）
- `connectors/cron`：cron 触发 source
- `connectors/tail`：文件 tail / 目录 tail
- `connectors/syslog`：轻量 syslog source
- `connectors/kafka`：Kafka source / sink，基于 pure-Go `franz-go`
- `connectors/doris`：Doris Stream Load sink，基于标准库 HTTP

这些适配包都返回标准 `streamlet` 的 `Source` / `Sink`，可以直接接入现有 Job Graph 或 Fluent Builder。Kafka 和 Doris 还提供 connector 包内的链式算子 helper；核心包不会反向依赖这些可选 connector。

Kafka source 算子示例：

```go
stream := kafka.FromKafka(builder, "orders-in", &kafka.SourceConfig{
    Brokers:       []string{"127.0.0.1:9092"},
    Topics:        []string{"orders"},
    ConsumerGroup: "streamlet-orders",
})
```

Kafka typed source 算子示例：

```go
type Order struct {
    ID     string `json:"id"`
    UserID string `json:"user_id"`
}

orders := kafka.FromKafkaValue(builder, "orders-in", &kafka.SourceConfig{
    Brokers:       []string{"127.0.0.1:9092"},
    Topics:        []string{"orders"},
    ConsumerGroup: "streamlet-orders",
}, func(message kafka.Message) (Order, string, error) {
    var order Order
    if err := json.Unmarshal(message.Value, &order); err != nil {
        return Order{}, "", err
    }
    return order, order.UserID, nil
})
```

Kafka sink 算子示例：

```go
kafka.ToKafka(stream, "events-out", &kafka.SinkConfig{
    Brokers: []string{"127.0.0.1:9092"},
    Topic:   "events",
})
```

如果当前流已经是 `Stream[streamlet.Record]`，也可以使用 `kafka.ToKafkaRecords` 避免额外转换。

Kafka sink 是异步投递：`Consume` 只把记录交给 franz-go 的发送缓冲，不等 broker 应答，所以吞吐不
再被单条记录的一次往返卡住，同一批记录也能真正合并成一个 produce 请求。代价是错误来得晚一
点：发送失败由 promise 回调记录下来，在之后的 `Consume` / `Flush` / `Close` 中返回，同一个错误
只报一次。管线停止时 runtime 会调用 `Flush`；`Close` 自己也会先 `Flush` 再关闭连接，所以即使
调用方跳过 `Flush` 也不会丢掉缓冲里的记录。需要"每条都确认写入"的语义就把 `BatchSize` 之类的
`kgo.Opt` 调紧，或者在下游自己做去重。

Kafka source 的 offset 是"先投递、再标记、后台按 `CommitInterval`（默认 5s）提交"，属于
at-least-once：进程崩溃会重放最后一批，不会丢。优雅停止时会把最后一批标记同步提交出去。

Doris sink 算子示例：

```go
doris.ToDoris(stream, "doris-out", &doris.SinkConfig{
    FEURL:    "http://127.0.0.1:8030",
    Database: "demo",
    Table:    "events",
    User:     "root",
    Columns:  "id,user_id,amount",
})
```

如果当前流已经是 `Stream[streamlet.Record]`，也可以使用 `doris.ToDorisRecords`。

Doris sink 默认攒批写入：每条记录一次 Stream Load 会让 Doris 为每行生成一个 tablet
version，很快就会撞上 `-235 too many versions`，所以 sink 把编码后的行缓存起来，满足下面
任一条件才发一次请求：

- 行数达到 `BatchSize`（默认 500）；
- 缓存字节数达到 `BatchBytes`（默认 8 MiB）；
- 数据流静默超过 `FlushInterval`（默认 1s，每来一条记录就重置）；
- 最早那行等待超过 `MaxBatchDelay`（默认 5s，用于持续小流量的场景）；
- 管线停止时 runtime 调用 `Flush`，把最后一个不满的批次写出去。

`MaxRetries` / `RetryBackoff` 控制批次级重试。重试沿用同一个 label，Doris 按 label 去重，
所以“上一次其实写成功了但响应丢了”不会变成重复写入；返回 `label already exists` 时按成功处理。

## 当前边界

当前版本已经具备分布式 key routing 和 RPC 投递骨架，但仍有几个可继续增强的方向：

- 分布式 watermark/barrier 的跨实例广播策略。
- 远端发送失败后的重试、熔断和重新分配。
- dashboard 展示 worker 列表、key 分区和远端发送统计。
- MySQL binlog、Pulsar、对象存储等更多 connector。
- 多进程 demo 和部署脚本。
