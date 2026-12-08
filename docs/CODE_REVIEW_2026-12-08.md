# Streamlet 代码评审：Bug / 性能 / 功能优化

- 评审日期：2026-12-08
- 评审范围：仓库全部 Go 代码（96 个文件，非测试约 11.6k 行，测试约 6.5k 行）
- 分支：`main`（`c033090` "opt something"）
- 验证手段：
  - 通读源码（根包、全部 connector、`cluster`、`transport/rpc`、`state`、`cmd/streamlet-web`、`metrics/prometheus`、`dashboard`）
  - `go vet ./...`、`go build ./...`、`go test ./...`、`go test -race ./...` 在未改动的代码树上全部通过
  - 根包的问题用一次性探针测试（`zz_probe_test.go`，验证后已删除）复现，下文标注「已复现」的都实际跑出过失败
  - 性能数字来自端到端基准（`NewRuntime(job).Run`）与 `testing.AllocsPerRun`
  - 其余模块的结论来自读码，标注为「读码判断」；没有跑过真实 Kafka / Doris / etcd / ZooKeeper / Redis / MySQL
- 与上一次评审的关系：`docs/CODE_REVIEW.md`（2026-07-28，针对 `streamlet-web-direct-doris` @ `0dfdd2b`）中的条目绝大多数已修复（热路径全局锁、哈希环重建、协调中心往返、心跳、Doris 批处理、Sink 关闭、XSS、密码外泄、零认证）。本文档只列**仍然存在**的问题，其中两条在旧评审里已提出但至今未处理：算子类型不匹配静默丢弃、checkpoint 只存指标不存状态。

---

## 结论摘要

| 优先级 | 数量 | 说明 |
| --- | --- | --- |
| P0（数据丢失 / 挂起 / 崩溃 / 越权） | 7 | 根包 5 条、streamlet-web 2 条 |
| P1（明确错误行为） | 7 | 根包 5 条、streamlet-web 2 条 |
| 性能 | 若干 | 有实测数据的 5 条，其余为读码判断 |
| 功能缺口 | 若干 | 迟到数据、operator state、watermark 源等 |

骨架设计没有问题：DAG + 拓扑排序 + 有界 channel inbox 带来天然背压；`Source/Processor/Sink` 三接口极简；
算子、窗口、连接器的分片锁和对象复用（`windowBucketKey`、`hashString`、`valueKey`）也看得出做过一轮优化。
问题集中在**生命周期与控制流的边界条件**：取消路径、关闭路径、异常路径三条线上各有几处会把「正常停止」变成
「静默丢数据」或「永久挂起」。

---

## 一、根包（`streamlet`）

### P0-1 取消被包装后，流水线静默退出且丢掉已接收的数据

- 位置：`runtime.go:527`（`isCancellation`）、`runtime.go:621-631`（`handle`）、`runtime.go:596-600`（`runSource`）、`runtime.go:634-637`（`runConsumer` 的 `case <-ctx.Done(): return`）
- 状态：**已复现**

`isCancellation` 用 `errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)` 判断。
任何把 ctx 错误包装过的组件（`fmt.Errorf("poll: %w", ctx.Err())`、`net/http`、`franz-go`、gRPC 都是这种风格）
都会命中这个判断，于是：

1. Source 返回包装后的取消错误 → `runSource` 走 `if err != nil && !isCancellation(err)` 的 else 分支，
   不 `fail`、不记错，节点直接置为 `StateStopped`，**整个 Job 以 `nil` 结束**。
2. Processor / Sink 返回包装后的取消错误 → `handle` 返回 false 并直接 return，不 `fail`。
3. 与此同时 `runConsumer` 的 `case <-ctx.Done(): return` 会立即退出，inbox 里已接收的记录全部丢弃。

复现结果：40 条已 `emit` 成功的记录，取消后只有 12 条到达 sink；`Run` 返回 `nil`。

修复方向：
- 取消判断改为只认 `r.ctx` 自身被取消：比较 `context.Cause(ctx)` 与本次运行传入的 ctx，而不是对任意 error 做 `errors.Is`。
  组件返回的错误只有在「运行时 ctx 确实已取消」时才按取消处理。
- 优雅停止必须先排空 inbox 再退出消费者；只有硬超时（`shutdownTimeout`）才允许丢。

### P0-2 Source 忘记生成 watermark，窗口永不触发（streamlet-web 实际命中）

- 位置：`cmd/streamlet-web/engine.go:397-447`（`BuildJob`）
- 状态：**已复现**

`BuildJob` 组装的是 `kafka → expand-envelope → match → window → doris`，全图没有任何节点产生
`KindWatermark`。窗口只由 watermark 触发（`window.go:186-190`），所以：

- 所有窗口记录只会堆积，直到触碰 `DefaultWindowMaxBuckets`（`window.go:29`，默认 100000）被**提前驱逐**，
  此时 `EvictedWindows()` 增长，聚合结果不完整；
- `flushComponent` 在关闭时也不会补发 watermark，所以优雅停止同样拿不到聚合结果。

复现结果：聚合规则写入 36000 个点后，窗口输出 0 行。

修复方向：在 `expand-envelope` 之后加一个 watermark 生成器（周期性按最大事件时间或处理时间发
`Watermark(t)`），或让窗口在 `Flush` 时把剩余桶全部触发。

### P0-3 Barrier 不会向下游传递，checkpoint 语义不成立

- 位置：`runtime.go:650-658`
- 状态：**已复现**

```go
if control.Kind == KindBarrier {
    if !handle(r.handleBarrier(ctx, name, control)) {
        return
    }
    continue        // ← 没有 emit(control)
}
```

`handleBarrier` 只记录屏障到达并生成快照，屏障本身不转发。Processor 之后的所有节点永远看不到屏障，
sink 侧的 `checkpoint` meta 也永远不会被触发（`runtime.go:735-737`）。`controlReady` 的多输入对齐逻辑
（`runtime.go:991+`）因此只对「第一个节点」有效。

复现结果：processor 和 sink 看到的 barrier 次数都是 0。

修复方向：屏障对齐后向所有下游 `emit(control)`（`EdgeDirect` 已在 `runtime.go:778-786` 预留了控制记录广播）。
如果本意就是「只在入口对齐」，请删掉 `controlReady` 的下游部分并更新文档。

### P0-4 没有入边的节点永远不会被关闭，Job 挂起

- 位置：`runtime.go:904-920`（`closeSingleOutput`）、`job.go:209-307`（`Validate` 不检查入边为 0）
- 状态：**已复现**

inbox 的关闭条件是 `pendingInputs` 减到 0，而 `pendingInputs` 初值等于入边数（`runtime.go:561`）。
一个没有任何入边的 processor / sink（例如只有 `Connect("a","b")`，另加一个孤立 sink）永远等不到关闭，
`runConsumer` 一直阻塞在 select 上，`Run` 永不返回。

复现结果：带一个孤立 sink 的 Job，`Run` 超时未返回。

修复方向：`Validate` 增加「非 source 节点必须有入边」的检查；`build` 里对入边为 0 的节点直接关闭 inbox。

### P0-5 节点名为 nil 时 panic

- 位置：`runtime.go:589`（`source.Run`）
- 状态：**已复现**

`AddSource("s", nil)` 写入 `j.sources["s"] = nil`，`Validate` 里 `j.sources[name]` 的 `ok` 为 true，
`validateComponent(nil)` 对 nil 接口做类型断言得到 `ok == false`，直接返回 nil（`job.go:318-324`），
于是校验通过。运行时 `source.Run(...)` 在 nil 接口上调用方法 → panic，而不是在构建期报错。

修复方向：`Validate` 对三种节点都显式判 `impl == nil` 并返回错误。

### P0-6 streamlet-web：规则 ID 经 `nodeName` 归一化后可能撞名，`AddProcessor` panic

- 位置：`cmd/streamlet-web/engine.go:693`（`nodeName`）
- 状态：**已复现**

`nodeName` 把所有非 `[A-Za-z0-9_-]` 的字符映射成 `-`。规则 ID `a.b` 和 `a-b` 归一化后都是 `match-a-b`，
`Job.AddProcessor` 检测到重名直接 panic（`job.go:451-457`），而 `startLocked` 没有 recover，
HTTP handler goroutine 因此崩溃。

修复方向：改用不会撞名的编码（如十六进制或 `url.PathEscape` + 分隔符），或保留原字符集并在冲突时追加序号。

### P0-7 streamlet-web：`DorisFEURL` 未做协议与目标校验（SSRF）

- 位置：`cmd/streamlet-web/model.go:212`（`ClusterConfig.Validate`）
- 状态：读码判断

`Validate` 只检查 `DorisFEURL` 非空。带 token 的调用方可以让服务向任意地址发 PUT（`http://169.254.169.254/...`、
内网服务），且 Basic Auth 头会随请求发出。`/metrics` 又是免认证端点（`ops.go:29`），指标里包含集群与规则标签，
等于给了未认证读者一份内网拓扑。

修复方向：限制 scheme 为 `http/https`、解析后拒绝 loopback / link-local / 私网地址（或提供显式白名单），
并把 `/metrics` 移出免认证列表或加独立 token。

### P1-1 `Accept` 与 `Start` 存在数据竞争

- 位置：`runtime.go:345-367`（`Accept` 只读 `r.started`）、`runtime.go:575`（`build` 写 `r.nodes` / `r.dispatchers`）、`runtime.go:876`（`send` 无锁读 `r.nodes`）
- 状态：**已复现**（race detector 报告）

`build()` 在 `r.mu` 下写 `r.nodes` / `r.dispatchers`，`send()` / `emit()` / `closeSingleOutput()` 无锁读这三个 map。
`Accept` 在 `Start` 之前或期间被调用会触发竞争。

修复方向：把 `nodes` / `dispatchers` / `sources` / `processors` / `sinks` 在 `build()` 之后视为不可变，
`Accept` 只在 `started` 之后放行；或者统一走 `atomic.Pointer` 快照。

### P1-2 分布式路由在接收端丢失 `HashKey`，同键记录落到不同分片

- 位置：`runtime.go:896`（`send` 用 `r.shardHashKey(from)`）、`runtime.go:345-367`（`Accept` 只带 `envelope.From`）
- 状态：**已复现**

`send` 计算目标分片时用的 hash key 来自「发送方节点的边配置」。远端 `Accept` 收到的 `envelope.From` 是
发送方的节点名，接收端没有对应的 dispatcher，`shardHashKey` 返回空串，退化成 `record.Key` / `valueKey`。
当边配了 `WithHashKey("user_id")` 而 `record.Key` 不同时，本地发送走 `user_id`，远端发送走 `record.Key`，
同一个逻辑键被分到两个分片。

复现结果：同一个键本地选中 shard 7，远端 `Accept` 选中 shard 4。

修复方向：`RecordEnvelope` 增加 `HashKey` 字段，`Accept` 透传给 `send`；或接收端用 `envelope.To` 查自己的入边配置。

### P1-3 `EdgeHash` / `EdgeDistributedHash` 的分片与目标选择完全相关，并行度形同虚设

- 位置：`runtime.go:774`（目标选择）、`runtime.go:970-982`（`pickShard`）
- 状态：**已复现**

两处都是 `hashString(key) % n`。当 `len(targets) == parallelism` 时，`hashString(key) % len(targets)` 与
`hashString(key) % len(shards)` 用同一个哈希值取模，结果是**同余**的：目标 3 永远只用分片 3 的消费者，
16 种（目标, 分片）组合只用到 4 种。每一路只有一个 goroutine 在干活，其余空转。

复现结果：4 目标 × 4 分片，16 种组合只用 4 种。

修复方向：目标选择与分片选择用不同盐（例如 `hashString(key + "\x00shard")`），或先选目标再在目标内部轮转分片。

### P1-4 多 Source 的 watermark 互相干扰

- 位置：`runtime.go:887-894`（控制记录广播到所有分片）、`window.go:291-310`
- 状态：**已复现**

每个 source 的 watermark 都会广播到下游所有分片，窗口对每个 watermark 都做一次全量 flush。两个 source
交替推进时，一个 source 的时间会把另一个 source 尚未到齐的窗口提前触发。

复现结果：两个 source 各发 1 条记录，窗口输出了两次 `count=1` 而不是一次 `count=2`。

修复方向：运行时维护 per-source watermark，取最小值再向下游广播（与 `controlReady` 的屏障对齐同一套机制）。

### P1-5 迟到数据与 `slide > size` 的处理

- 位置：`window.go:244`（`add` 的窗口遍历）、`window.go:163-174`（`validate`）
- 状态：**已复现**

1. `validate` 不拒绝 `slide > size`，此时 `for start := ts.Truncate(w.slide); start.Add(w.size).After(ts); ...`
   的循环体一次都不执行，记录被静默丢弃。
2. 没有迟到数据策略：`delay` 只推迟触发时间，迟到记录仍会进入已触发的窗口并再次触发聚合，同一个窗口可能被输出两次。

复现结果：`slide=2s, size=1s` 时输入 1 条记录，输出 0 条；迟到记录使同一窗口触发两次。

修复方向：`validate` 拒绝 `slide > size`；增加 `WithAllowedLateness` / 侧输出（`Meta["late"]`），
已触发窗口的迟到记录进侧输出而不是重新聚合。

### P1-6 算子类型不匹配静默丢弃（旧评审遗留）

- 位置：`operators.go:50`（`KeyBy`）、`operators.go:100`（`ReduceValues`）、`helpers.go:55`（`MapValues`）、`helpers.go:74`（`FilterValues`）、`helpers.go:94`（`FlatMapValues`）、`join.go:65-72`
- 状态：**已复现**

`record.Value.(T)` 失败时返回 `nil`（不 emit、不报错、不计数），记录无声消失。

复现结果：向 `MapValues[int, int]` 喂一条 string，输出 0 条。

修复方向：类型不匹配时返回错误（由 `handle` 记为节点错误并 fail），或提供 `WithOnTypeMismatch` 回调 / 侧输出，
至少要有一个计数器暴露在指标里。

### P1-7 节点名首尾空格导致实现丢失

- 位置：`job.go:134-156`（`AddSource` 等用未 trim 的名字存实现）、`job.go:451`（`addNode` 用 trim 后的名字存节点）
- 状态：**已复现**

`AddSource(" s ", src)`：`j.nodes["s"]` 存在，`j.sources[" s "]` 存在，校验时按 `j.nodes` 的键 `"s"`
查 `j.sources` 得到 `missing implementation`。

修复方向：`AddSource` / `AddProcessor` / `AddSink` 先 trim 再存实现（与 `addNode` 一致）。

### 性能（实测）

测试方式：端到端跑 N 条记录（`NewRuntime(job).Run`），Go 1.27.0 darwin/arm64。

| 场景 | 每条记录耗时 |
| --- | --- |
| 1 条边 | 324 ns |
| 2 条边 | 624 ns |
| 3 条边 | 732 ns |
| 5 条边 | 1224 ns |
| 无 Meta | 671 ns |
| 带 4 项 Meta | 825 ns |

- **每条边约 +150~200 ns**：主要来自 `Record.Clone()`（`emit` 在 broadcast / RouteTo / 控制记录路径上都会 clone，
  `window.add` 又 clone 一次）。Meta map 的深拷贝是主要成本，4 项 Meta 就多 154 ns/条。
  建议：`Record` 的 Meta 改为不可变（`WithMeta` 返回新 map，发送路径只共享引用），或者提供
  `WithShallowClone` 让不需要改 Meta 的下游跳过拷贝。
- **空 watermark 也要全量扫描**：`window.flush`（`window.go:291-310`）对 64 个分片的每一个 bucket 都算一次
  `bucket.end.Add(w.delay).After(watermark)`。20000 个打开的 bucket 时，一次什么都关不掉的 watermark
  耗时 **244.79 µs**。建议每个分片维护按 `end` 有序的最小堆 / 跳表，watermark 到来时只弹出到期的桶；
  或者用「最小 end」缓存，watermark 小于它时直接返回。
- **`waitSendsDrained` 自旋**（`runtime.go:951-955`）：`time.Sleep(time.Microsecond)` 实际至少睡一个调度时间片。
  改成 `sync.Cond` 或带 `runtime.Gosched()` 的短自旋后转阻塞。
- **`Checkpoint` 用 `json.MarshalIndent`**（`runtime.go:424`）：缩进对持久化数据没有价值，
  而且 `Snapshot()` 会遍历所有节点。`run` 结束时无条件写一次 `"final"` checkpoint（`runtime.go:520-522`），
  大图上是不必要的开销。改用 `json.Marshal`，并让最终 checkpoint 可配置。
- **`Checkpoint` 只存指标，不存算子状态**（旧评审遗留）：`ReduceValues` / `JoinLatest` / 窗口的内存状态
  都没有进入快照，恢复后聚合结果从头开始。这是功能缺口而不是性能问题，见第三节。

---

## 二、连接器（`connectors/*`）

### Bug

| # | 位置 | 问题 | 状态 |
| --- | --- | --- | --- |
| C-1 | `connectors/doris/doris.go:290-336` | `Status == "success"` 时直接 `return nil`，不检查 `NumberFiltered`。Doris 对格式错误的行会返回 `success` + `NumberFiltered > 0`，这些行被静默丢弃。2xx 且响应体非 JSON / 为空时也 `return nil`。 | 读码 |
| C-2 | `connectors/doris/doris.go:182-192` | `Close` = `Flush` + 停定时器，但不等待 `flushIdle`（`:216-232`）里正在进行的 `send`。定时器刚触发就 Close，最后一批可能在 `Close` 返回后才落到 Doris，错误也无处可报。 | 读码 |
| C-3 | `connectors/doris/doris.go:131` | `Consume` 不检查 `s.closed`，关闭后仍可写入并 `armLocked`（`armLocked` 内部才判 `closed`，只是不再装定时器）。 | 读码 |
| C-4 | `connectors/doris/doris.go:227` | `flushIdle` 用 `context.Background()`，没有超时上界；`send` 的重试循环（`:262-288`）因此可以无限重试到 `MaxRetries` 全部耗尽而不受调用方控制。建议改用带 `Client.Timeout` 的 ctx。 | 读码 |
| C-5 | `connectors/kafka/kafka.go:101-106` | source 遇到 `partition.Err`（可恢复的 leader 切换等）或单条消息 decode 失败时直接 `return`，整个 source 退出、Job 失败。decode 失败应当跳过该条并计数（或进死信），分区错误应当重试。 | 读码 |
| C-6 | `connectors/kafka/kafka.go:87-91` | 关闭时 `CommitUncommittedOffsets`。在 `AutoCommitMarks` 模式下，源码里推进的是 mark（`MarkCommitRecords`，`:130`），`CommitUncommittedOffsets` 提交的是 `UncommittedOffsets()`，两者不是同一份数据，优雅停止的最后一批很可能没有提交，下次重启会重复消费。**建议改为 `client.CommitMarkedOffsets(commitCtx)`**（已读 franz-go v1.20.7 源码确认两者的差异，但未做端到端验证）。 | 读码（高置信） |
| C-7 | `connectors/tail/tail.go:150-160` | `reader.ReadString('\n')` 在读到半行（写入方还没写完）时就把这一半当成完整行 emit，随后新内容又被当成下一行。应当在 EOF 且无换行时把残余留在 buffer，等下次轮询补齐。 | 读码 |
| C-8 | `connectors/tail/tail.go:213-226` | `reopenIfReplaced` 只用 `os.SameFile` 判断是否被替换，不检测 `copytruncate`（inode 不变但长度变短）。截断后 reader 会一直读到旧偏移，报 `EOF` 后空转或读错。 | 读码 |
| C-9 | `connectors/tail/tail.go:175-190` | rename 型轮转时，旧文件在 rename 之前写入、但当前轮询周期还没读到的行会丢失。应当在 reopen 之前把旧 fd 读到 EOF。 | 读码 |
| C-10 | `connectors/tail/tail.go:228-247` | `discover` 在 `Glob` 与 `Stat` 之间文件消失（正常轮转）时直接返回错误，整个 DirSource 退出。应当跳过 `os.ErrNotExist`。 | 读码 |
| C-11 | `connectors/tail/tail.go:57-106` | `NewDirSource` 每发现一个新文件就起一个 goroutine 并持有 fd，`seen` 集合只增不减，也没有并发上限；目录下文件很多时会耗尽 fd / goroutine。 | 读码 |
| C-12 | `connectors/syslog/syslog.go:73-75` | UDP source 遇到 decode 错误直接 `return`，一个畸形数据报会让整个 source 退出。应当计数并丢弃。 | 读码 |
| C-13 | `connectors/syslog/syslog.go:116-132` | TCP source 每个连接一个 goroutine，从不等待（`Serve` 返回后 goroutine 仍在跑），`emit` 的错误被 `_ =` 丢弃，连接数没有上限。 | 读码 |
| C-14 | `connectors/syslog/syslog.go:136-152` | `Parse` 不解析 RFC3164 / RFC5424 时间戳（`record.Timestamp` 总是落到 `time.Now()`），也不校验 PRI 范围，`<999>` 这类非法值会被当成合法。 | 读码 |
| C-15 | `connectors/udp/udp.go:154-175` | `dial` 把 `dialErr` 永久缓存：一次 DNS 抖动或临时不可达之后，这个 sink 之后每条记录都失败，且不再重试。 | 读码 |
| C-16 | `connectors/udp/udp.go:113-115` | 默认 encoder 是 `fmt.Append(nil, record.Value)`。`Value` 是 `[]byte` 时输出的是 `[1 2 3]` 这种 Go 字面量而不是原始字节。 | 读码 |
| C-17 | `connectors/cron/cron.go:54` | `_, err = c.AddFunc(...)` 丢弃 entry ID，运行期无法移除该任务；也没有 `robfig.Recover`，任务 panic 会杀掉整个 cron goroutine。 | 读码 |
| C-18 | `connector.go:64-79` | `TCPSource` 从不检查 ctx，`scanner.Scan()` 阻塞在读上时取消无效，只能等对端关闭或 `defer conn.Close()` 被别的路径触发。 | **已复现** |

### 性能

- **`connectors/kafka/kafka.go:364-381`**：`headersFromRecord` 每条记录都新建一个 map 并 `maps.Copy` 整个 Meta
  （source 侧每条记录往 Meta 里塞了 connector / topic / partition / offset + 全部 header）。
  直接遍历 `record.Meta` 生成 `[]kgo.RecordHeader` 即可，省掉一次 map 分配与拷贝。
- **`connectors/tail/tail.go:102, 173`**：轮询用 `time.After(poll)`，每次迭代新建一个 Timer。用可复用的
  `time.Timer` + `Reset`，或改用 fsnotify 事件驱动 + 定时兜底。
- **`connectors/doris/doris.go:131-157`**：`Consume` 每条记录都 `s.encode` 一次并 append 到 `s.rows`，
  flush 时 `bytes.Join` 又复制一遍。可以在 encode 时直接写入一个预分配的 `bytes.Buffer`，省掉 Join 的整块拷贝。
- **`connectors/kafka/kafka.go:257-268`**：runtime 先调 `Flush` 再调 `Close`（`lifecycle.go:30-62`），
  而 `Sink.Close` 内部又 `client.Flush` 一次才 `client.Close()`，等于排空两遍。`Close` 里可以只做 `client.Close()`。

### 功能建议

- **Kafka source 死信与跳过策略**：`WithOnDecodeError(skip|deadletter|fail)`，跳过时把原始字节和 offset 写进
  Meta 或侧输出。
- **tail 的 `copytruncate` 模式开关**与「从末尾 / 从头」之外的「从某个时间戳开始」。
- **syslog 支持 RFC5424**（结构化数据、时区），以及 UDP 侧的单条错误计数指标。
- **Doris `NumberFiltered` 侧输出**：把被过滤的行以 `Meta["doris.filtered"]` 上报或单独写一张错误表。
- **统一的 connector 指标**：每个 connector 暴露 `records_in / records_dropped / last_error`，
  现在只有 runtime 层的 in/out/errors。

---

## 三、集群协调 / 传输 / 状态（`cluster`、`transport/rpc`、`state`）

### 正确性

| # | 位置 | 问题 |
| --- | --- | --- |
| K-1 | `cluster/cache.go:93-107` | `Instances` 直接返回缓存的 slice（`entry.instances`）。调用方修改返回的元素会污染缓存，下一个调用方拿到被改过的数据。`MemoryCoordinator` 做了 `cloneInstance`（`cluster/memory.go:93-108`，Labels/Meta 都是深拷贝），缓存层反而没有。 |
| K-2 | `cluster/cache.go:138-162` | `refresh` 把调用方 ctx 的错误（`context.Canceled` / `DeadlineExceeded`）也当成「注册中心故障」缓存一个 TTL。结果是某个调用方被取消后，全集群在这一个 TTL 内拿到的是这个取消错误（或 stale 列表），与它无关的调用方被连带影响。 |
| K-3 | `cluster/cache.go:115-136` | `claim` 每次调用都抢一把普通 mutex。`Route` 每条记录调用一次 `Instances`，这就是热路径上的全局锁。改成 `sync.Map` 或按 service 分片的锁。 |
| K-4 | `cluster/cache.go:164-182` | `invalidate` 在刷新进行中只把 `fetchedAt` 置零，刷新完成后 `refresh` 又把 `fetchedAt` 覆盖回 `now`，这次失效等于丢了（注册事件正好落在刷新窗口内）。给 entry 加一个 generation / `invalidated` 标记，刷新完成时保留失效状态。 |
| K-5 | `cluster/registration.go:160-175` | `beat` 在 `ErrNotRegistered` 时用 `r.instance` 重新注册，而 `r.instance.UpdatedAt` 是构造时的值。五个后端的 `Register` 都只在 `UpdatedAt` 为零时才补时间戳（`memory.go:30`、`redis.go:36`、`etcd.go:39`、`zookeeper.go:33`、`mysql.go:33`），所以重新注册写进去的是注册那一刻的时间。`Instances` 按 `updated_at >= now - TTL` 过滤（`mysql.go:78`）或按 `FilterExpired` 过滤（`codec.go:31`），实例一上线就可能被判过期并从路由里消失，直到下一次心跳把它刷新。重新注册前应当 `r.instance.UpdatedAt = time.Now()`。 |
| K-6 | `cluster/memory.go:66-85` | `Instances` 过滤掉过期实例但从不删除，map 无限增长（长期运行的内存协调器会泄漏）。 |
| K-7 | `cluster/redis/redis.go:97-122` | `Instances(ctx, "")` 用 `serviceKey("")` 去 `SMembers`，空 service（查全部）返回空集而不是全部实例，与其它后端（`memory.go:66`、`etcd.go:98`、`mysql.go:78`、`zookeeper.go:116` 都把空 service 当「不过滤」）的语义不一致。 |
| K-8 | `cluster/mysql/mysql.go:45-62` | `Heartbeat` 依赖 `RowsAffected == 0` 判断「行已被删」。DSN 带 `clientFoundRows=true`（go-sql-driver 的默认 DSN 不带，但运维常加）时，「行存在且值未变」的 UPDATE 也会返回 1，这不影响判断；真正的风险是反方向：MySQL 对「值未变」的 UPDATE 在**不带**该参数时返回 0，而这里的 UPDATE 每次都会改 `updated_at`，所以正常情况不会为 0。结论是当前写法在实践中成立，但语义脆弱 —— 一旦有人把 `updated_at` 从语句里去掉（或改成按秒粒度、同一秒内连续心跳），`RowsAffected == 0` 就会把健康实例误报成 `ErrNotRegistered`。更稳妥的做法是 `SELECT` 存在性，或 `INSERT ... ON DUPLICATE KEY UPDATE` 配合时间戳。 |
| K-9 | `cluster/mysql/mysql.go:67-74` | `Unregister` 只把 `status` 改成 `offline`，行还在。随后一次 `Heartbeat`（`:45-62`）又把它置回 `online`，已下线实例被复活。`Unregister` 应当 `DELETE`，或 `Heartbeat` 应当 `WHERE status = 'online'`。 |
| K-10 | `transport/rpc/rpc.go:135-177` | `Send` 对**任何**错误都 `p.drop(addr, entry)`，包括应用层错误（`ServerError`，即对端 runtime 明确拒绝这条记录）和 `ctx.Done()` 超时。前者不该拆连接（拆了会让同连接上其它并发调用全部 `ErrShutdown`），后者拆掉的是可能健康的连接。`IsConnectionError`（`:296`）已经写好但只在测试里被调用。改为：`if err != nil && IsConnectionError(err) { p.drop(...) }`。 |
| K-11 | `transport/rpc/rpc.go:58-66` | `Serve` 没有关闭路径，也不跟踪连接，`listener.Close()` 之后已建立的连接仍然存活；没有连接数上限。 |
| K-12 | `state/state.go:32-57` | `MemoryStore.Save` 直接保存调用方传入的 `Snapshot.Data`（`[]byte`）和 `Meta`（map）引用，`Load` 直接返回存储内部的同一个 slice。调用方之后修改这两个值会静默改写「已保存」的状态。`Save` / `Load` 都应当拷贝。 |
| K-13 | `state/state.go:68-76` | `Keys` 返回 map 的迭代顺序，不确定。应当排序，或在文档里明确。 |

### 性能

- **`cluster/etcd/etcd.go:49-66, 80-96` / `cluster/zookeeper/zookeeper.go:47-77, 94-113`**：
  `Heartbeat` 和 `Unregister` 都对整个服务前缀做 `GetPrefix` / `Children`，是 O(集群规模) 的扫描。
  但 `Registration.heartbeat`（`cluster/registration.go:177-182`）优先走 `InstanceHeartbeater`，
  而 etcd / zk / redis 都实现了 `HeartbeatInstance`，所以**默认路径下一次心跳只是一次 `Put` / `Set`**，
  扫描只在直接调用 `Coordinator.Heartbeat(ctx, id)`（只有 ID 可用）时才会发生。
  `Unregister` 没有快路径，每次 `Registration.Close()` 仍然是一次全量扫描 —— 应当在 `Unregister` 里
  也接受 instance，或在 `Registration` 里缓存 service。
- **`cluster/redis/redis.go:53-69`**：`Heartbeat` 先 `Get` 再 `Register`（两次往返）。同样因为
  `HeartbeatInstance`（`:73-77`）的存在，这条慢路径只在直接调用时才会走到。
- **`cluster/partitioner.go:53-62`**：只有一个 `atomic.Pointer[hashRing]` 缓存，多个 service 交替 `Pick` 时
  每次都重建哈希环（`buildRing` 是 64 × 实例数 次哈希 + 排序）。改成 `map[service]` 或按 fingerprint 建 LRU。
- **`cluster/partitioner.go:103-139`**：虚拟节点用 FNV-1a 对 `"id#N"` 哈希，分布不够均匀。
  换成 murmur3 / xxhash 之类的雪崩更好的哈希可以让 64 个副本的分布更平。
- **`transport/rpc/rpc.go:163-167`**：每条记录一个 goroutine + 一个 channel。批量发送（`SendBatch`）
  可以把开销摊薄一个数量级；`net/rpc` 的 gob 编码也是每条记录一次往返的主要成本。
- **`distributed.go:106-117`**：`ClusterRouter.Route` 每条记录调一次 `Coordinator.Instances`。
  即使有 250 ms 的 `CachingCoordinator`，`claim` 的互斥锁仍在热路径上（见 K-3）。

### 功能建议

- **一致性哈希的 rebalance 通知**：实例集变化时给一个回调 / channel，方便上层做状态迁移。
- **协调后端的健康检查与指标**：每个后端暴露 `heartbeat_failures_total`、`instances` gauge。
- **`state` 的持久化实现**：现在只有 `MemoryStore`。checkpoint 既然叫 checkpoint，
  就需要一个能跨进程重启恢复的 store（文件 / Redis / MySQL），并带版本号与 schema 校验。
- **算子状态快照接口**：给 `Processor` 增加可选的 `Snapshot() / Restore()`（类似 `Validator` / `Flusher` 的可选接口模式），
  `Runtime.Checkpoint` 收集所有实现并一起存下来；否则 `Checkpoint` 存的只是指标。

---

## 四、streamlet-web / metrics / dashboard

### 安全

| # | 位置 | 问题 |
| --- | --- | --- |
| W-1 | `cmd/streamlet-web/model.go:212` | 见 P0-7：`DorisFEURL` 无 scheme / 目标地址校验（SSRF）。 |
| W-2 | `cmd/streamlet-web/ops.go:29` | `/metrics` 免认证，暴露集群 / 规则标签与内部地址。 |
| W-3 | `cmd/streamlet-web/ops.go:60-66` | `handleReady` 把 `err.Error()` 原样返回给客户端，可能包含 DSN、地址等内部信息。 |
| W-4 | `cmd/streamlet-web/middleware.go:55` | `strings.TrimPrefix(h, "Bearer ")` 大小写敏感。RFC 7235 的 auth scheme 大小写不敏感，`bearer xxx` 会被判 401，容易让人误以为是 token 错误。建议用 `strings.EqualFold` 比较前缀。 |
| W-5 | `cmd/streamlet-web/middleware.go:112-119` | `http.MaxBytesReader` 超限时返回 400 而不是 413，客户端无法区分「请求体太大」和「JSON 格式错误」。 |

### 其它 Bug

| # | 位置 | 问题 |
| --- | --- | --- |
| W-6 | `cmd/streamlet-web/handlers.go:332-341` | `decodeJSON` 只 `Decode` 一次，没有检查尾部是否还有内容。`{...}{"extra":1}` 或 `{...} garbage` 会被接受。应当再 `Decode` 一次并要求 `io.EOF`。 |
| W-7 | `cmd/streamlet-web/handlers.go:78, 209` | `validID`（`:417`）只用于 URL 路径里的 ID（`:99`、`:234`），POST body 里的 `cluster.ID` / `rule.ID` 没有校验。带空格 / 斜杠 / 超长的 ID 会写进数据库并出现在后续的 URL 里。 |
| W-8 | `cmd/streamlet-web/handlers.go:144` | stop action 把 `ErrNotFound` 当成功返回。客户端无法区分「本来就没在跑」和「停掉了」，重试逻辑会误判。 |
| W-9 | `cmd/streamlet-web/engine.go:178-204` | `stopLocked` 先从 `e.runtimes` 删除（`:182`）再等 `handle.Done()`（`:196`），等待期间又可能因 ctx 超时返回（`:201`）。此时 entry 已删、runtime 还在排空，这个 runtime 既不在 `Summaries` 里也停不掉。应当保留 entry 直到真正结束（或标记为 `stopping`）。 |
| W-10 | `cmd/streamlet-web/engine.go:295-322` | `Summaries` 持有 `e.mu.RLock` 的同时调用 `runtime.Snapshot()`（会遍历所有节点并取每个节点的分片锁）。任何一次慢快照都会阻塞 `startLocked` / `stopLocked` 拿写锁。应当先在锁内拷贝 entry 指针，锁外再取快照。 |
| W-11 | `metrics/prometheus/multi_handler.go:23` | `promhttp.HandlerOpts{}` 没有设 `ErrorHandling: ContinueOnError`。收集器出错时整个 `/metrics` 返回 500，一个坏节点会让全部指标消失。 |
| W-12 | `metrics/prometheus/aggregator.go:131` | `instanceURL` 直接信任 `instance.Meta["metrics_url"]`。任何能注册实例的一方都能让 aggregator 去抓任意 URL（SSRF），并把响应体原样写进 `/metrics`。 |
| W-13 | `metrics/prometheus/collector.go:62-66, 82, 145-160` | `descs()` 在每次 `Describe` / `Collect` 里重建全部 `prom.Desc` 和 label 切片，`nodeLabelValues` 每个节点再分配一次。描述符是构造期常量，应当缓存。高基数标签是更严重的问题：节点标签来自用户可配置的 `WithLabel`，web 侧把全部指标名 join 进一个 `metrics` 标签（`engine.go:416`），规则一多 series 数就爆炸。 |

### 性能

- **`cmd/streamlet-web/repository.go:248-267`**：`ListClusters` 全表扫描 + 每行 JSON 反序列化。`Summaries`（`engine.go:295`）
  每次列表请求都会走一遍。集群数量不多时无所谓，但 `ListEnabledRules` 同理；建议加 `WHERE enabled = 1` 的索引，
  或者给列表接口加缓存。
- **`cmd/streamlet-web/repository.go:492-498`**：`sortFunc` 是插入排序。数据量上来后换成 `slices.SortFunc`。
- **`cmd/streamlet-web/main.go:145` / `cluster/mysql/driver.go:11`**：`sql.Open` 之后没有设置
  `SetMaxOpenConns` / `SetMaxIdleConns` / `SetConnMaxLifetime`，连接池用 Go 默认值（最大空闲 2，无上限）。
  高并发或长时间运行会出现连接堆积或被 MySQL 侧断开后的重连风暴。
- **`metrics/prometheus/aggregator.go:50`**：每次 `/metrics` 抓取都同步调用 `Coordinator.Instances` 再逐个实例
  抓取，没有超时预算和并发上限。一个慢实例会拖住整个抓取。

### 功能建议

- **规则 / 集群变更的审计日志**：谁在什么时候改了哪条规则。
- **优雅停止的进度反馈**：`stopLocked` 现在是同步阻塞直到 `handle.Done()`，前端只能等。改成异步 + 状态查询。
- **规则的 dry-run / 预览**：把一条样本消息喂进 `matchRuleProcessor`，看是否命中、聚合出什么。
- **Dashboard 直接读 `/metrics` 之外的快照接口**：现在 dashboard 与 Prometheus 抓取走同一套快照，
  可以加一个带时间范围的 `/api/clusters/{id}/runtime/history`。

---

## 五、建议的修复顺序

1. **先修会丢数据 / 挂起的 P0**：P0-1（取消路径）、P0-3（barrier 传递）、P0-4（孤立节点关闭）、
   P0-5（nil 组件 panic）、P0-2（web 缺 watermark）。这五条都在生命周期路径上，改动集中、互相独立，
   每条都能用探针测试复现，修完立刻能验证。
2. **再修 web 的安全项**：P0-7 / W-1（SSRF）、W-2（`/metrics` 认证）、W-12（aggregator SSRF）、W-3（错误信息泄漏）。
3. **然后是 P1**：P1-1（数据竞争）、P1-2（远端 HashKey）、P1-3（分片相关性）、P1-6（类型不匹配）、
   P1-4（多 source watermark）、P1-5（迟到数据 / slide>size）、P1-7（节点名 trim）。
4. **连接器的数据正确性**：C-1（Doris `NumberFiltered`）、C-6（Kafka 关闭提交）、C-7/C-8/C-9（tail 半行 / 截断 / 轮转丢行）。
5. **集群与传输**：K-10（rpc 误拆连接）、K-5（重新注册时间戳）、K-9（MySQL 复活）、K-2（缓存取消错误）、
   K-4（invalidate 丢失）、K-12（state 引用）。
6. **性能**：window 的 watermark 最小堆、Meta 共享 / 浅拷贝、`waitSendsDrained`、缓存 `claim` 的锁、
   rpc 批量发送、MySQL 连接池上限。
7. **功能**：算子状态快照接口 + 持久化 store、迟到数据侧输出、connector 统一指标。

---

## 附：本文档中「已复现」项的复现方式

根包的复现都用了临时测试文件（验证后已删除，仓库当前无残留）：

- 取消丢数据：source `emit` 40 条后返回 `fmt.Errorf("poll: %w", ctx.Err())`，sink 计数。
- barrier 不传递：source 发一条 `Barrier` 记录，processor / sink 各自计数 barrier。
- 孤立节点：`AddSink("orphan", ...)` 不加任何 `Connect`，`Run` 在 2 秒内应返回。
- nil 组件：`AddSource("s", nil)`，`Run` 应 panic 而非返回错误。
- 多 source watermark：两个 source 各发 1 条数据 + 各自的 watermark，窗口输出应为 1 条 `count=2`。
- 迟到数据：发一条数据 → watermark 触发 → 再发一条落在同一窗口的迟到数据。
- `slide > size`：`NewSlidingWindow("w", time.Second, 2*time.Second, 0, agg)` 喂一条数据。
- 类型不匹配：`MapValues[int, int]` 喂 `Data("k", "str")`。
- `RouteTo` 在 forward 边上：divider 给出 `RouteTo: ["left"]`，但边只连了 `right`。
- 分片相关性：4 目标 × 4 分片，统计实际出现的（目标, 分片）组合。
- 远端 HashKey：边配 `WithHashKey("user_id")`，本地 `send` 与 `Accept` 各自记录选中的分片。
- web 缺 watermark：`BuildJob` 跑 36000 个点，统计窗口输出行数。
- web `nodeName` 撞名：两条规则 ID 分别为 `a.b` 与 `a-b`。
