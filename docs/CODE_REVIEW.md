# Streamlet 代码评审：编码 / 架构 / 性能 / 简洁性

- 评审日期：2026-07-28
- 评审范围：仓库全部 Go 代码（75 个文件，约 10.8k 行），含 `cmd/streamlet-web`
- 分支：`streamlet-web-direct-doris`（`0dfdd2b`）
- 验证手段：通读源码 + `go vet ./...`（干净）+ `go test -race -count=1 ./...`

## 结论摘要

骨架设计是好的：DAG + 拓扑排序 + channel inbox 带来天然背压，`Source/Processor/Sink`
三接口极简，`Repository` 接口让 web 层可脱库测试，`cluster.Coordinator` 抽象方向正确。

问题集中在三块：

1. **运行时热路径性能** —— 每条记录一次全局互斥锁、一次一致性哈希环重建、一次协调中心往返。
2. **分布式协调层没闭环** —— 心跳从未被调用、etcd lease 从不续约、`Send` 恒定失败，三者叠加使
   `EdgeDistributedHash` 在真实部署中退化为本地投递。
3. **连接器缺批处理与生命周期** —— Doris 每条记录一次 Stream Load，Sink 永远不会被关闭。

`cmd/streamlet-web` 另有独立的安全问题（存储型 XSS、明文密码外泄、零认证）。

## 两个先决事实

### 测试当前是红的

```
--- FAIL: TestSourceReadsDatagram (0.02s)
    udp_test.go:68: write udp: ... connection refused
```

`connectors/udp/udp_test.go:57` 在 source goroutine 绑定端口之前就 `net.Dial`，而
`freeUDPAddr` 取到端口后已关闭 socket，存在竞态。连续跑 3 次必挂。

### 没有统一的构建校验入口

无 `Makefile`、无 golangci-lint 配置、无 LICENSE。所以上面的红测试没人发现。
`state/`、`cluster/zookeeper/`、`cmd/streamlet-web/repository.go` 零测试覆盖。

---

## 一、架构层面

### P0 分布式能力实际上是断的（三处联合失效）

最严重的问题。三个独立缺陷叠加，导致 `EdgeDistributedHash` 在真实部署里退化成本地投递。

1. **没有任何地方调用 `Heartbeat`**。`cluster/types.go:20` 定义了它，全仓库搜不到非测试调用方。
   etcd 30s lease、redis 30s TTL、mysql `updated_at >= now-TTL` 过滤 —— 注册后约 30 秒，
   每个实例从注册中心消失，`ClusterRouter.Route` 之后永远走 fallback local。
2. **etcd 每次写都新 Grant 一个 lease 且从不 KeepAlive**（`cluster/etcd/clientv3.go:19`）。
   旧 lease 全成孤儿，堆积量与 `ttl/interval` 成正比；`int64(ttl.Seconds())` 还会把亚秒 TTL
   截断成 0，etcd 会拒绝或视为无 TTL。
3. **`ClusterRouter.Send` 恒定返回 `ErrNoDistributedTransport`**（`distributed.go:67`）。
   裸 `*ClusterRouter` 传给 `WithDistributedRouter` 编译通过，运行时每条跨节点记录都失败 ——
   用类型系统掩盖了缺失的依赖。

修法：

- 库内提供 `cluster.Registration` 生命周期对象：`Register` → `ttl/3` ticker 心跳 →
  `Unregister`，返回 `io.Closer`。etcd 侧持有单个 lease 并用 goroutine 消费 `KeepAlive`
  返回的 channel（不消费会卡住续约）。
- 拆接口消除运行时惊喜：`Locator{Route, IsLocal}` + `Transport{Send}`，`Router` 显式持有两者，
  缺 transport 变成编译错误。
- 四个后端的 `Heartbeat` 在实例不存在时都返回 `nil`（`cluster/redis/redis.go:55`、
  `cluster/etcd/etcd.go:65`、`cluster/zookeeper/zookeeper.go:72`），监管者永远学不到
  "我的注册被回收了" —— 而这正是网络分区后需要重新注册的信号。定义 `cluster.ErrNotRegistered`，
  心跳循环遇到就重新 `Register`。

### P1 四个协调后端重复约 90 行，且语义悄悄分叉

`cluster/etcd/etcd.go:28-36`、`cluster/redis/redis.go:25-33`、`cluster/mysql/mysql.go:19-27`、
`cluster/zookeeper/zookeeper.go:25-30` 各自重实现：默认 TTL 30s、默认 prefix、
`instance.UpdatedAt.IsZero()` 填充、marshal、"心跳 = 重注册"。

更糟的是行为不一致：`MemoryCoordinator` 和 mysql 按 `now-UpdatedAt > ttl` 过滤，
etcd/redis/zk 信任后端过期完全不过滤 —— 同一份"过期但还在"的数据在三个后端可见、在两个后端隐藏。

抽 `cluster.kvCoordinator`，跑在最小 `KV{Put(ctx,key,val,ttl); Delete; List(prefix)}` 之上，
把默认值、key 布局、`filterExpired(instances, ttl, now)` 收进去，etcd/redis 降级为 KV adapter，
zk 只保留 ephemeral 覆写。顺带删掉两份一样的 `hashString`
（`cluster/partitioner.go:67` vs `runtime.go:820`）。

### P1 接口设计缺陷：`Heartbeat(ctx, id)` 丢掉了 service 名

因为签名只有 id，etcd（`cluster/etcd/etcd.go:50` `GetPrefix`）和 zk
（`cluster/zookeeper/zookeeper.go:48` 遍历所有 service 再逐个 Get）为了给**一个**实例续约，
要读取并 JSON 解码**整个集群**的注册信息。心跳成本 O(集群规模)/节点/周期，全局二次。

改成 `Heartbeat(ctx, ServiceInstance)`，或在 coordinator 结构里缓存上次注册的实例。

### P1 缺少组件生命周期：Sink 永远不会被关闭

`grep -n "Close" runtime.go` 零命中。`connectors/kafka/kafka.go:181` 的 `Sink.Close` 是死代码，
除非用户手动调 —— 于是每次跑 job 都泄漏 `kgo.Client` 的 broker goroutine 和 socket。
等加上批处理后，这直接变成关机丢数据。

在 `job.go` 定义 `Closer`/`Flusher` 接口，`Runtime` 在每个 consumer 循环退出后调用。
同时 `kafka.Sink.Close` 绕过 `s.once` 直接读 `s.client`，与并发首次 `Consume` 构成数据竞争。

### P2 泛型 `Stream[T]` 是假的类型安全

`builder.go` 的 `Stream[T]` / `addStreamProcessor[I,O]` 看起来是静态类型管道，但运行时载荷是
`Record.Value any`，算子靠 `record.Value.(T)` 断言，**失败就 `return nil` 静默丢弃**
（`operators.go:52,57,76,96`，`join.go:65,69`）。类型拼错的代价从编译错误变成了线上静默数据丢失，
没有 metric、没有日志、没有 error。

至少让丢弃可观测：给 `nodeRuntime` 加 `dropped atomic.Uint64` 并暴露到 snapshot，
或提供 `OnTypeMismatch` 策略（drop / fail / 转 DLQ）。

---

## 二、性能：热路径

收益最大的一块。当前每条记录的固定开销非常重。

### P0 每条记录一次全局互斥锁 + map 写入

`runtime.go:194-199`：

```go
r.distMu.Lock()
defer r.distMu.Unlock()
r.distMetrics[distributedMetricKey{job: ..., from: ..., ...}]++
```

`recordDistributedMetric` 在 `routeDistributedTarget`（每条分布式边的记录）和 `Accept`
（每条入站 RPC）上都调用。一把进程级锁 + 6 字段 struct 做 map key 的哈希 —— 多核下这是纯串行点。

key 集合在 build 期就完全确定（job × from × to × service × action × result），
预先解析成 `*atomic.Uint64` 挂在 `dispatcher` 上，热路径变成一次 `counter.Add(1)`，零锁零哈希。

### P0 每条记录重建整个一致性哈希环

`cluster/partitioner.go:36-43`：

```go
ring := make([]ringPoint, 0, len(ordered)*replicas)
... fmt.Sprintf("%s#%d", identity, i)
```

默认 64 replicas × 10 实例 = **每条记录** 640 次 `Sprintf` 分配、640 个 `ringPoint` 拷贝
（每个内嵌带 map 的完整 `ServiceInstance`）、一次 O(n log n) 排序。round-robin 路径在
`:26-27` 也白拷贝 + 排序一遍。

用 `atomic.Pointer` 缓存构建好的环，key 是实例 ID 列表的指纹；`ringPoint` 只存 identity + index；
`identity + "#" + strconv.Itoa(i)` 替掉 `Sprintf`。

### P0 每条记录一次协调中心往返

`distributed.go:54` `instances, err := r.Coordinator.Instances(ctx, req.Service)` 被
`runtime.go:635` 每条记录调用一次 —— 每条记录一次 etcd quorum Range、或一次 MySQL SELECT、
或 1+N 次 redis 往返。吞吐上限大概几千条/秒，同时把注册中心打死。

前面加短 TTL 缓存（几百毫秒），或给支持的后端加
`Watch(ctx, service) (<-chan []ServiceInstance, error)`，其余轮询。

### P1 `hashString` 每条记录 2 次分配

`runtime.go:820`：

```go
h := fnv.New64a()               // 返回 interface，逃逸到堆
_, _ = h.Write([]byte(value))   // string→[]byte 拷贝
```

接口方法调用吃不到编译器的 `[]byte(s)` 免拷贝优化。手写内联 FNV-1a 循环即零分配。
同一路径上 `runtime.go:582` 的 `fmt.Sprintf("%v", record.Value)` fallback 更贵 ——
走反射，每条记录一次。

### P1 窗口算子：每条记录 Sprintf + 每窗口一次深拷贝，且 bucket 无界

- `window.go:210` `fmt.Sprintf("%s/%d", key, start.UnixNano())` 作为 bucket key，
  每条记录每个窗口一次。改用 struct key `struct{ key string; start int64 }`，map 直接支持，零分配。
- `window.go:135` `bucket.records = append(bucket.records, record.Clone())` ——
  滑动窗口下每条记录被克隆 `size/slide` 次（含 Meta map 重建）。
- `window.go:177` `windowStarts` 每条记录分配 slice 并排序。
- `window.go:85` 每条记录都调 `w.Validate()`，而它已经在 `job.Validate()` 里通过 `Validator`
  接口跑过了。删掉。
- **更要紧的**：`w.buckets` 无界。如果上游从不发 watermark（很多 source 都不发），
  内存无限增长直到 OOM。加最大 bucket 数 / 最大保留时长的兜底驱逐，
  或在没有 watermark 时基于处理时间触发。

### P1 Doris sink：每条记录一次 Stream Load（已修复）

`connectors/doris/doris.go:62-71`。`BatchSize`、`MaxRetries`、`RetryBackoff` 在
`doris.go:32-34` 声明，全仓库无人读取。每条记录一次完整 PUT + label + 事务 ——
这正是 Doris 明确警告的用法，每次 Stream Load 产生一个 tablet version，稳定触发
`-235 too many versions`，吞吐卡在几百条/秒。

按 `BatchSize` / 字节阈值 / `FlushInterval` ticker 攒批（换行分隔，正好匹配已硬编码的
`read_json_by_line`），flush 外面套上尊重 `MaxRetries`/`RetryBackoff` 的重试。

修复：`doris.Sink` 改成有状态结构体，缓存编码后的行，命中 `BatchSize`（默认 500）、
`BatchBytes`（默认 8 MiB）、空闲 `FlushInterval`（默认 1s，每条记录重置）或
`MaxBatchDelay`（默认 5s，覆盖持续小流量）时发一次请求；实现 `Flusher`/`Closer`，
停机时写出最后一个不满的批次。批次级重试沿用同一 label 并把 `label already exists`
视为成功，避免重复写入。定时器路径上的失败暂存到 `pending`，在下一条记录上报出去。
集群配置新增 `dorisBatchSize`/`dorisFlushInterval`/`dorisMaxRetries` 透传。

### P1 Kafka：source 每条记录同步提交，sink 每条记录 ProduceSync

`connectors/kafka/kafka.go:103-110` 每条记录一次 `CommitRecords` —— 一次阻塞的 OffsetCommit RPC。
而且**提交时机是错的**：`emit` 只是把记录塞进下游 inbox channel（`runtime.go:449`），
此时提交意味着崩溃会丢掉所有还在下游流转的记录，宣称的 at-least-once 实际是 at-most-once。
改成每个 `PollFetches` 批次入队后 `MarkCommitRecords` + 周期性 `CommitUncommittedOffsets`。

`connectors/kafka/kafka.go:176` `ProduceSync` 逐条阻塞等 broker ack，franz-go 的攒批/linger
机制被完全绕开，吞吐 = 单 goroutine 每条一个 RTT。改异步 `Produce` + callback 记录错误、
下次 `Consume` 快速失败，`Close` 里 `Flush`。

### P1 UDP sink：每条记录 resolve + socket + connect + write + close

`connectors/udp/udp.go:111-121`。一个以速度为唯一存在理由的连接器，为一次 write 付了 5 个系统调用
（还可能一次 DNS 查询）。`sync.Once` 里 resolve + dial 一次，复用 `*net.UDPConn`。

### P2 其他热路径小账

| 位置 | 问题 |
|---|---|
| `connectors/kafka/kafka.go:93-102` | `fmt.Sprint(int32)` 走反射，比 `strconv.AppendInt` 慢约 10x；value 被拷贝两次（`:222` 和 `defaultDecode` `:235`）；`defaultDecode` 分配一个立刻被覆盖的 Meta map |
| `metrics/prometheus/collector.go:82` | 每次 scrape 重建 11 个 `prom.Desc`（各自构建 label slice + fnv 哈希）；`:105` 每 node 每 state 分配 2 个 slice |
| `runtime.go:690` | `nr.depth` 是冗余计数器，`len(nr.inbox)` 免费给出同样的值，白付 2 次原子操作/记录 |
| `job.go:381` | `topologicalOrderLocked` 在循环内 `sort.Strings(queue)` → O(V² log V)。用堆，或队列末尾一次排序 |
| `cmd/streamlet-web/model.go:277` | `MetricNames()` 每条记录每规则分配 map + slice 并排序，重算的是 save 期就固定的值 |
| `cmd/streamlet-web/repository.go:465` | 手写 O(n²) 插入排序，同包 `engine.go:224` 却用 `sort.Slice`。Go 1.24 直接 `slices.SortFunc` |

---

## 三、编码质量

### P0 `Job.Validate` 在读锁下写共享状态

`job.go:213` 持 `j.mu.RLock()`，`job.go:273-275`：

```go
if edge.Mode == "" {
    edge.Mode = EdgeForward   // 读锁下的写
}
```

两个 goroutine 并发 `Validate()`，或 `Validate()` 与 `Edges()`/`Snapshot()` 并发，
就是真实数据竞争。把默认值归一化移到 `Connect()`（那里已持写锁），`Validate` 保持纯只读。

### P0 优雅取消被报告成 job 失败

`runtime.go:391`：

```go
if err := context.Cause(ctx); err != nil && r.Err() == nil {
    r.fail(err)
}
```

父 ctx 正常取消（Ctrl-C、优雅停机）时 `context.Cause` 返回 `context.Canceled`，
于是 `Handle.Wait()` 返回错误。证据是调用方被迫到处写 `errors.Is(err, context.Canceled)` 兜
（`cmd/streamlet-web/engine.go:120`）—— 说明 API 语义反了。
过滤掉 `context.Canceled`/`DeadlineExceeded`，只在有真实 cause 时 fail。

### P1 库 API 用 panic 代替 error，且与 Builder 的错误收集机制冲突

`job.go:449` `panic("streamlet: node name is required")`、
`job.go:454` `panic(fmt.Sprintf("node %q already exists"))`。

`Builder` 专门有个 `err` 字段做延迟错误收集（`builder.go:50` `fail()`），底层 `Job` 却直接 panic ——
用户从 HTTP handler 里动态建图（`cmd/streamlet-web/engine.go` 正是这么做的）就会被一个重复节点名
打挂整个进程。`addNode` 改为返回 error，`Builder` 收集，panic 版本只保留给 `Must*` 语义。

### P1 全库零日志、零 error wrapping

- 库代码里 `log`/`slog` 命中数：**0**（只有 examples 和 cmd 用）。
  `runtime.go:395` `_ = r.Checkpoint(context.Background(), "final")` —— 最终 checkpoint
  失败无声无息。
- 四个后端每条错误路径都是裸 `return err`（`cluster/etcd/etcd.go:44`、
  `cluster/redis/redis.go:41`、`cluster/mysql/mysql.go:42`），失败暴露成
  `json: cannot unmarshal ...`，不知道是哪个后端、哪个 key、哪个实例。
- `cluster/mysql/mysql.go:31` 用 `sql.ErrConnDone` 表示"你传了 nil DB"，
  拿驱动 sentinel 表达编程错误。

加一个可注入的 `Logger` 接口（默认 no-op，`slog.Handler` 兼容），所有错误
`fmt.Errorf("cluster/redis: register %s: %w", id, err)`。

### P1 一条坏数据能让整个注册表读取失败

`cluster/etcd/etcd.go:92-95`（`cluster/zookeeper/zookeeper.go:110`、`cluster/redis/redis.go:98`、
`cluster/mysql/mysql.go:89` 同形）：单个 schema 过期或手工 `etcdctl put` 的 value 解不开，
`Instances` 就对所有调用方失败，级联成每条记录路由失败。跳过坏条目并旁路上报
（计数器或 `errors.Join`）。

### P1 RPC 层：拨号持全局锁 + 无超时 + drop 会误杀健康连接

- `transport/rpc/rpc.go:129` `DialContext` 在 `p.mu` 里执行。一个不可达 peer 会阻塞**所有**到
  **所有**其他 peer 的发送，长达 OS connect 超时（约 75s）。`net.Dialer` 加显式 `Timeout`，
  拨号移出锁外（per-address `sync.Once` / singleflight）。
- `client.Call` 在 ctx 无 deadline 时可无限阻塞。
- `transport/rpc/rpc.go:138-145` `drop(addr)` 按地址重查而不是比对失败的那个 client。
  A 的调用失败时 B 可能已经 drop 并重连，A 就把 B 的新连接拆了 —— `net/rpc` 是多路复用的，
  B 的所有并发调用一起 `ErrShutdown`。改成 compare-and-delete。
- `transport/rpc/rpc.go:26` `_ = server.RegisterName(...)` 丢弃错误：方法签名一旦不符合
  `net/rpc` 规则，服务器静默暴露零方法，客户端运行时才报 "can't find service"。
- `transport/rpc/rpc.go:91` 传 `deadline.UnixNano()` 绝对时间戳，跨机时钟偏移让服务端 deadline
  任意提前或推后。传剩余时长 `time.Until(deadline)`。
- gob + `Record.Value any`：gob 只预注册基础类型，测试里的 `int` 能过，任何用户 struct 都会
  `gob: type not registered for interface`。暴露 `RegisterValueType(any)`，
  并在 `RecordEnvelope` 上写明约束。

### P1 无认证的网络端点（三处）

1. `transport/rpc/rpc.go:30-38`：任何能连到端口的主机都能把任意 `RecordEnvelope` 推进
   `Runtime.Accept`（`runtime.go:230` 只校验 job 名和 target）。无 mTLS、无共享密钥、无 peer 白名单。
2. `dashboard/dashboard.go`：无认证暴露 job 拓扑、node label、`LastError` 字符串。
3. `cmd/streamlet-web/handlers.go:23-32`：详见第四节。

### P2 `send` 在阻塞 channel 发送期间持有 RWMutex

`runtime.go:681-692`：

```go
target.inboxMu.RLock()
defer target.inboxMu.RUnlock()
select {
case target.inbox <- record:   // 可能阻塞
```

每条记录一次 RWMutex RLock（多核缓存行争用），且锁跨越阻塞操作。`closeSingleOutput` 的
`Lock()` 一旦挂起，Go 的 RWMutex 会阻塞新读者，所有发往该节点的 sender 一起停。
用 `atomic.Bool` + 关闭时的 `select` 兜底替代读写锁。

### P2 tail 连接器有两个正确性 bug

1. **发出写了一半的行**（`connectors/tail/tail.go:150-160`）：`ReadString` 连同 `io.EOF`
   返回已读部分，写入方还没 flush 完的行会被立刻当完整记录发出，剩余部分稍后作为第二条记录到达 ——
   每条跨写边界的日志都被撕成两半。只在 `err == nil`（真找到 `'\n'`）时 emit，
   否则暂存到 carry-over buffer。
2. **检测不到原地截断**（`connectors/tail/tail.go:213-226`）：只靠 inode 变化判断轮转，
   `logrotate copytruncate`（inode 不变、size 归零）这个最常见场景看起来像"没变化"，
   读偏移永久停在新 EOF 之后，文件再也不产出记录。同时比较 `current.Size()` 与当前读偏移。

### P2 控制记录（watermark/barrier）被当业务数据发出去

`runtime.go:495-501` 把 `KindWatermark` 直接送进 `Sink.Consume`。两个 sink 的 `defaultEncode`
对 nil Value 返回 `nil, nil` 但都没检查：Doris 发一个空 body 的 Stream Load（一次报错 +
一个白费的 tablet version/watermark），**Kafka 产出 null value 记录 —— 在 compacted topic 上
这是删除该 key 的 tombstone**。`cmd/streamlet-web/engine.go:337` 的应用层编码器已经有
`record.Kind != streamlet.KindData` 守卫，正是连接器缺的那一行。

### P2 syslog / cron / udp 的资源与语义问题

- `connectors/syslog/syslog.go:114-130`：TCP 连接 goroutine 无 read deadline、不 select ctx，
  job 停止后每个空闲连接的 goroutine 永久阻塞在 read。`scanner.Err()` 从不检查，
  超过 64KiB 默认上限的行静默杀掉该连接的整条流。
- `connectors/syslog/syslog.go:39-45`：用 `net.ListenPacket` 的**错误**来判断"这应该是 TCP"，
  于是真正的 tcp bind 失败（端口占用、权限不足）被丢弃并走上必然再失败的路径。
  应该先看 `strings.HasPrefix(network, "tcp")`。
- `connectors/cron/cron.go:49-76`：对调用方注入的共享 scheduler 调 `Start`/`Stop` ——
  停一个 source 会静默停掉该 cron 上所有其他 job；`AddFunc` 返回的 `EntryID` 从不 `Remove`。
- `connectors/udp/udp.go:53-73` 与 `connectors/syslog/syslog.go:52-72`：把复用的 buffer
  直接交给用户 decoder，没有任何文档说明；最自然的用户实现 `Record{Value: data}` 会在下一个包
  到达时静默损坏数据。每包一次 `SetReadDeadline` 是纯粹为了轮询取消而多付的系统调用 ——
  用 `context.AfterFunc(ctx, conn.Close)` 替代。单个畸形包会杀掉整个 source
  （`connectors/udp/udp.go:74-76`），应改为计数并跳过。

### P2 `state.MemoryStore` 共享可变状态

`state/state.go:43,53` 按引用存取 `Snapshot.Data []byte` 和 `Meta` map。两个 operator 共享 store，
或一个复用序列化 buffer 的 operator，就会在无锁情况下互相改写 checkpoint。
`cluster/memory.go:89` 的 `cloneInstance` 做对了 —— 同样的 clone 纪律要用在这里。

### P2 Prometheus aggregator 产出无法解析的 /metrics

`metrics/prometheus/aggregator.go:58-64` 直接拼接各实例的原始 exposition body。每个实例都带自己的
`# HELP`/`# TYPE`，Prometheus text parser 拒绝同名 metric 的第二个 HELP 行 ——
**两个以上实例时聚合端点整体抓取失败**。用 `expfmt.TextParser` 按 metric family 合并
（加 `instance` label）后 `expfmt.NewEncoder` 重新编码。同时 `:118` 的读取要 `io.LimitReader`，
`:85` 的 fan-out 要加信号量。

### P2 dashboard 路由用绝对路径

`dashboard/dashboard.go:91-104` 在 `r.URL.Path` 上 switch。用
`http.Handle("/dashboard/", h)` 挂载（唯一合理的暴露方式）时 `r.URL.Path` 是
`/dashboard/api/runtime`，JSON 端点静默变成 HTML 页面；任何未知路径也返回 200 HTML 而不是 404。
在 `New` 里建内部 `http.ServeMux`，或配合 `http.StripPrefix`。

---

## 四、cmd/streamlet-web

### P0 存储型 XSS

`cmd/streamlet-web/templates.go:232`（`:238`、`:243` 同）：

```js
'<button class="compact" onclick="editCluster(\''+esc(c.id)+'\')">编辑</button>'
```

`esc()`（`templates.go:276`）把 `'` 映射成 `&#39;`，但在 HTML 属性内部，浏览器**先 HTML 解码
再编译 JS**，`&#39;` 又变回真引号。ID 完全可控 —— `POST /api/clusters` 接受
`{"id":"');alert(1)//"}`，`Normalize`（`model.go:152`）只 trim 空白，`Validate`（`model.go:177`）
根本不校验 ID。同样的向量存在于 `clusterAction`、`deleteCluster`、`editRule`、`deleteRule`、
`runtimeDetail`、`snapshot`。

改法：停止生成 inline handler，用 `createElement` + `textContent` + `dataset.id` +
每表一个委托监听器；`Validate` 加 ID 字符集白名单 `^[A-Za-z0-9_-]{1,128}$`；加 CSP 头。

### P0 Doris 密码明文返回给任意未认证客户端

`cmd/streamlet-web/model.go:25` `DorisPassword string \`json:"dorisPassword,omitempty"\`` ——
同一个 struct 既是存储记录又是 API 响应体，`GET /api/clusters`（`handlers.go:50`）把明文密码
返回给所有人，`templates.go:260` 证实前端就是这么用的。

拆分 wire type 与 storage type，返回 `clusterView` 省略密码；`PUT` 时空密码视为"保持原值"
（`SaveCluster` 对 `CreatedAt` 已有这个模式）。更进一步，密码该从环境变量/密钥服务读，
而不是持久化在 config JSON blob 里。

### P0 全部端点零认证、零 CSRF、零访问日志

`cmd/streamlet-web/handlers.go:23-32` `Routes()` 不包任何中间件。
`DELETE /api/clusters/{id}`、`POST /api/clusters/{id}/start` 直接操控真实 Kafka consumer 和
Doris 写入，完全开放。没有 `Content-Type` 检查，跨域 `enctype="text/plain"` 表单可伪造 POST；
没有请求日志，被利用了也查不到。

加中间件链：凭证（bearer / mTLS / 反代 header）+ 非 GET 的 `Origin`/`Sec-Fetch-Site` 校验 +
强制 `Content-Type: application/json` + 访问日志。若本意是仅本机，默认绑 `127.0.0.1:8080`
而非 `:8080`（`main.go:71`）并写进文档。

### P0 并发 StartCluster 泄漏 runtime

`cmd/streamlet-web/engine.go:74-87` 的 stop-then-start 不是原子的。两个并发 `POST /start`
都看到"未运行"，都调 `runtime.Start`，第二次 map 写入静默丢弃第一个 entry —— 它的 `cancel`
再也拿不到，Kafka consumer group 成员和所有 node goroutine 永久运行、双写 Doris。
`RestartCluster`（`engine.go:124`）同一个窗口。

用 per-cluster 互斥锁覆盖整个 start/stop 临界区（`map[string]*sync.Mutex` 由 `e.mu` 保护）。

### P0 关机不停 runtime

`cmd/streamlet-web/main.go:57-62` 只 drain HTTP server。`Engine` 没有 `Shutdown`，
每个 runtime ctx 都 root 在 `context.Background()`（`engine.go:77`），进程退出时所有
Kafka consumer 和 in-flight Doris stream load 被硬杀，不提交 offset、不 flush ——
**每次发版都丢数据**。

加 `Engine.Shutdown(ctx)`：快照 map、逐个 cancel、带 deadline 等 handle；在 `main` 里
`server.Shutdown` 之后调用。

### P1 其余要点

| 位置 | 问题 |
|---|---|
| `handlers.go:113` | `_ = a.engine.StopCluster(...)` 丢弃错误后就删配置；孤儿 runtime 从此不出现在 `Summaries` 里（`engine.go:149` 遍历 repo），不可见不可停 |
| `handlers.go:110,261-268` | `restartIfRunning` 吞错误 + 用请求 ctx；浏览器一跳走，集群保存成功但静默停机，接口仍返回 `200 {"status":"ok"}`。改用 `context.WithoutCancel` 并把结果写进响应 |
| `engine.go:193` | `entry.err` 在 `RLock` 释放后读取，watcher goroutine 在写锁下写它（`:93-97`）—— 数据竞争。同文件 `:155` 的 `Summaries` 读法是对的，不一致本身就是线索 |
| `engine.go:116-120` | `handle.Wait()` 是裸 `<-h.done`（`runtime.go:181`）不感知 ctx；一个卡在 Doris 重试里的 sink 会无限期钉住 HTTP 请求 goroutine，而 server 又没有 `WriteTimeout` |
| `handlers.go:63,107,180,213` | 仓库/DB 错误当 400 返回，且把 `dial tcp 10.0.0.5:3306: connection refused` 这类内部错误原文吐给客户端。引入 `ErrInvalid` sentinel 做状态码映射，500 只回通用文案 |
| `handlers.go:270` | 无 `http.MaxBytesReader`，未认证 POST 一个几 GB 的 `kafkaTopics` 数组直接 OOM |
| `main.go:100-109` | worker 注册写一次、TTL 30s、无心跳 —— `-worker-id` 整个特性是死的（同第一节 P0-1） |
| `main.go:55` | `ReadTimeout`/`WriteTimeout`/`IdleTimeout` 全为 0（无限）；慢 body 客户端可永久占住连接和 goroutine |
| `engine.go:146-166` | `Summaries` 持 engine 锁跨越每个 `runtime.Snapshot()`（各自再取锁、深拷图、遍历所有 node）。每个浏览器 tab 5 秒轮询一次，固定节奏阻塞 `StartCluster`/`StopCluster` 需要的写锁 |
| `templates.go:3-282` | 25KB HTML/CSS/JS 塞在 Go raw string 里：无高亮、无 lint、无格式化、资产不可缓存、加个反引号就编译失败 —— 这也正是上面那个 XSS 能溜过 review 的原因。改 `//go:embed assets` |
| `handlers.go:23-32,72-90` | 约 60 行手写路径切分 + 每 handler 一个 `switch r.Method` + 5 份 "method not allowed"。`go.mod` 已声明 go 1.24，直接 `mux.HandleFunc("GET /api/clusters/{id}", ...)` + `r.PathValue("id")` |
| `repository.go:365-390` | `SaveRule` 3 次往返且不在事务里，cluster 检查与插入之间被删就留下孤儿 rule；schema 只有索引没外键（`:215-224`）。加 `ON DELETE CASCADE` 交给 DB |
| `repository.go` | 零测试。`DeleteCluster` 的事务回滚（`:296-319`，另有死代码 `_ = res` 在 `:306`）、`created_at` 保留逻辑、`ErrNotFound` 映射全无覆盖 |
| `templates.go:246,262,263,272,279` | 7 个变更调用里 4 个无错误处理，失败只在 console 里留个未处理 promise rejection；`setInterval` 无 `clearInterval`、无退避、不看 `document.hidden`；删除前无 `confirm()` |
| `repository.go:179`, `handlers.go:301` | `out := rules[:0]` 原地过滤覆写调用方的底层数组，只因 `ListRules` 恰好每次新分配才安全 —— 这个不变量没有任何声明或测试 |

### 值得肯定的地方

- **没有 SQL 注入**：所有标识符走 `quoteIdent`（`repository.go:439`，正确地双写反引号），
  前缀来自 CLI flag 而非 HTTP，所有值用 `?` 占位符。
- **没有包级可变状态**：只有 `indexHTML` 常量和 `ErrNotFound` sentinel。
- **runtime ctx 与请求 ctx 解耦**（`engine.go:77`）方向正确且容易做错，
  bug 在于生命周期其余部分没跟上。
- **`Repository` 接口边界干净**，`MemoryRepository` 让整个 app 可脱 MySQL 测试。
  真正的分层弱点更窄：`restartIfRunning`（`handlers.go:261`）把编排策略放进了 HTTP 层，
  抽一个薄 service 类型掌管"保存后调谐运行态"可同时修掉两个问题。

---

## 五、简洁性 / 冗余

### 可以直接删的死代码

| 位置 | 说明 |
|---|---|
| `runtime.go:547` | `forwardControl` —— 零调用方 |
| `runtime.go:696,699` | `closeSingleOutput` 返回的 error 永远是 nil，唯一调用方 `_ =` 掉；两个函数合成一个 |
| `runtime.go:826` | 文件末尾孤零零一个 `const stateFailed = 3` |
| `connector.go:82-88` | `PeriodicSource` —— 完全没用 |
| `cmd/streamlet-web/model.go:243-245` | 值接收者上的赋值，写入被丢弃，且 `Normalize` 已设过默认值；同处 4 个 `strings.ToLower(r.Aggregation)` 因为 `Normalize` 已小写化而全是 no-op |
| `dashboard/dashboard.go:200-209` | 计算 `width`/`height` 然后 `_ =` 掉 |
| `dashboard/dashboard.go:137-147` | `pageData.Summaries` 跑 8 个 `Sprintf` 生成模板里根本不引用的字段 |
| `dashboard/dashboard.go:289-293` | `jsonNewEncoder` 无理由返回匿名 `interface{ Encode(any) error }`，直接返回 `*json.Encoder` |
| `connectors/udp/udp.go:16` | `SourceConfig.BufferSize` 从不被读（实际用的是 `PacketSize`） |
| `connectors/syslog/syslog.go:158` | `ExampleParse` 是 `go test` 惯用法（`// Output:` 只在 `_test.go` 生效），放在生产代码里就是个污染 API 的空函数 |
| `cmd/streamlet-web/model.go:139-149` | `RuntimeDetail.Snapshot` 与 `Nodes`/`Edges` 是同一份数据的两种表示，响应体大一倍，前端从不读它 |
| `cmd/streamlet-web/model.go:315` | `Rule.Matches` 只被 `model_test.go:28` 引用 —— 测试专用的生产代码 |

### 三份逐字重复的 defaultEncode

`connectors/kafka/kafka.go:243-254`、`connectors/doris/doris.go:128-139`、
`connectors/udp/udp.go:98-101` 的内联变体。提一份到根包 `connector.go` 的 `RecordEncoder` 旁边。

### 双份魔数映射

`runtime.go:758-790` 的 `setState`/`stateString` 手工维护同一套 string ↔ int32 映射，
外加文件末尾一个游离常量。定义 `type nodeState int32` 带常量和 `String()`，两个函数都消失。

### Record 的 clone 语义分散在五处

`record.go:66` `Clone()`、`record.go:51` `WithMeta`、`record.go:60` `RouteTo`、
`window.go:192` 的 bucket snapshot，以及 `job.go:175,190,348,425` 四处一模一样的 Labels map
拷贝循环。抽一个 `cloneStringMap`。

### 其他重复

- `cluster/partitioner.go:67` 与 `runtime.go:820` 两份一样的 `hashString`。
- `connectors/kafka/kafka.go:256-273` `headersFromRecord` 每条记录分配一个 map 全量 copy
  再丢掉，只为合并两个来源；而且把 `record.Meta` 整体复制导致上游集群的
  `connector`/`topic`/`partition`/`offset` 被重新发布到下游 header。
  直接 append 进一个预分配的 `[]kgo.RecordHeader`（Kafka header 允许重复），
  meta 透传改成显式开关。
- `cluster` 四后端约 90 行重复（见第一节 P1）。

---

## 六、工程化缺口

- 无 `Makefile`、无 golangci-lint 配置、无 LICENSE。
- `go test -race ./...` 当前失败（`connectors/udp`）。
- `state/`、`cluster/zookeeper/` 零测试文件；`cmd/streamlet-web/repository.go` 零测试。
- `README.md` 17KB，但没写清 delivery 语义 —— at-least-once 到底保证到哪一步
  （第二节 P1 表明实际是入队即提交）。

---

## 七、建议的修复顺序

### 第一组：安全 + 数据正确性（小改动、低风险、立刻见效）

1. web 的 XSS（`templates.go:232`）+ 密码泄露（`model.go:25`）+ 加认证中间件
2. Kafka offset 提交时机（`kafka.go:103`）—— 这是"宣称 at-least-once 实际 at-most-once"
3. `Engine.Shutdown` + Sink 生命周期钩子 —— 每次发版丢数据
4. `Job.Validate` 读锁下写（`job.go:273`）+ `engine.go:193` 数据竞争 +
   并发 start 泄漏（`engine.go:74`）
5. 修 `udp_test.go` 的竞态，把测试跑绿，用 `Makefile` 固化 `go vet` + `go test -race` + golangci-lint

### 第二组：分布式能力闭环

6. `cluster.Registration` 心跳生命周期 + etcd 单 lease KeepAlive
7. 拆 `Locator`/`Transport`，让缺 transport 变编译错误
8. `Instances` 加缓存 / Watch
9. RPC 加超时、锁外拨号、compare-and-delete drop

### 第三组：性能（按收益排序）

10. Doris 批处理（吞吐几百 → 几万）
11. `distMetrics` 全局锁换预解析原子计数器
12. 一致性哈希环缓存
13. Kafka 异步 produce、`hashString` 零分配、window struct key、UDP 连接复用
14. window bucket 无界增长的兜底驱逐

### 第四组：简洁性

15. `templates.go` → `//go:embed assets`；路由换 Go 1.22+ ServeMux
16. 抽 `cluster.kvCoordinator` 消除四后端重复
17. 清死代码，统一 `nodeState` 枚举，全库加 `%w` + 可注入 Logger





