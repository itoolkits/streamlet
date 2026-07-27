# Streamlet examples

These examples are small runnable programs that demonstrate the main Streamlet APIs.

Run any example from the repository root:

```bash
go run ./examples/basic
go run ./examples/routing
go run ./examples/join
go run ./examples/windows
go run ./examples/checkpoint
go run ./examples/cluster
go run ./examples/connectors
go run ./examples/tail
```

## Coverage

- `basic`: builder API, `FromSlice`, `Map`, `Filter`, keyed reduce, and sinks.
- `routing`: `Divider`, direct routing with `RouteTo`, broadcast fan-out, and `Union`.
- `join`: latest-record joins and grouped joins using side metadata.
- `windows`: tumbling windows, sliding windows, count windows, sum windows, and watermarks.
- `checkpoint`: checkpoint barriers, `WithStateStore`, `Checkpoint`, and `LoadCheckpoint`.
- `cluster`: memory coordinator, consistent hash partitioning, cluster router, and `EdgeDistributedHash`.
- `connectors`: in-memory channels, slices, readers, writers, and connector metadata.
- `tail`: follow mode across delete/recreate and rename/recreate log rotation.

External services are intentionally not required by default. For production cluster backends, use the constructors in `cluster/redis`, `cluster/etcd`, `cluster/mysql`, and `cluster/zookeeper`; for transport between workers, combine `transport/rpc.NewServer` with `transport/rpc.NewRouter`.
