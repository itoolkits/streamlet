package streamlet

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
	"github.com/itoolkits/streamlet/state"
)

func TestRuntimeMovesRecordsAndWatermarks(t *testing.T) {
	watermark := Watermark(time.Unix(100, 0))
	input := []Record{
		DataAt("a", 1, time.Unix(1, 0)),
		DataAt("b", 2, time.Unix(2, 0)),
		watermark,
	}

	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		for _, record := range input {
			if err := emit(record); err != nil {
				return err
			}
		}
		return nil
	})
	mapper := MapValues("double", func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	})

	var mu sync.Mutex
	var output []Record
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		output = append(output, record.Clone())
		return nil
	})

	job := NewJob("runtime-flow").
		AddSource("input", source, WithQueueSize(4)).
		AddProcessor("double", mapper, WithQueueSize(4)).
		AddSink("collect", sink, WithQueueSize(4)).
		Connect("input", "double").
		Connect("double", "collect")

	runtime := NewRuntime(job)
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run pipeline: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(output) != 3 {
		t.Fatalf("output length = %d, want 3", len(output))
	}
	values := []int{output[0].Value.(int), output[1].Value.(int)}
	if !reflect.DeepEqual(values, []int{2, 4}) {
		t.Fatalf("mapped values = %v, want [2 4]", values)
	}
	if output[2].Kind != KindWatermark || !output[2].Timestamp.Equal(watermark.Timestamp) {
		t.Fatalf("last record = %#v, want watermark %#v", output[2], watermark)
	}

	snapshot := runtime.Snapshot()
	if snapshot.Running {
		t.Fatal("runtime still marked running after Run returned")
	}
	if len(snapshot.Job.Nodes) != 3 || len(snapshot.Job.Edges) != 2 {
		t.Fatalf("snapshot topology = %d nodes/%d edges", len(snapshot.Job.Nodes), len(snapshot.Job.Edges))
	}
}

func TestRuntimeWatermarkFlushesWindowProcessors(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("a", 1, time.Unix(1, 0))); err != nil {
			return err
		}
		return emit(Watermark(time.Unix(61, 0)))
	})
	window := NewTumblingWindow("sum", time.Minute, 0, func(ctx context.Context, state WindowState) (Record, error) {
		sum := 0
		for _, record := range state.Records {
			sum += record.Value.(int)
		}
		return DataAt(state.Key, sum, state.End), nil
	})
	var mu sync.Mutex
	var output []Record
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		output = append(output, record.Clone())
		return nil
	})
	job := NewJob("window-watermark").
		AddSource("input", source).
		AddProcessor("sum", window).
		AddSink("collect", sink).
		Connect("input", "sum").
		Connect("sum", "collect")
	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run window pipeline: %v", err)
	}
	found := false
	for _, record := range output {
		if value, ok := record.Value.(int); ok && value == 1 {
			found = true
		}
	}
	if !found {
		t.Fatalf("window aggregate not emitted: %+v", output)
	}
}

func TestRuntimeCheckpointOnBarrier(t *testing.T) {
	store := state.NewMemoryStore()
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(Data("a", 1)); err != nil {
			return err
		}
		return emit(Barrier("cp-1"))
	})
	sink := NewDiscardSink("discard")
	job := NewJob("checkpoint-flow").
		AddSource("input", source).
		AddSink("discard", sink).
		Connect("input", "discard")

	runtime := NewRuntime(job, WithStateStore(store))
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run pipeline: %v", err)
	}

	checkpoint, err := runtime.LoadCheckpoint(context.Background(), "cp-1")
	if err != nil {
		t.Fatalf("load checkpoint: %v", err)
	}
	if checkpoint.Job.Name != "checkpoint-flow" {
		t.Fatalf("checkpoint job name = %q", checkpoint.Job.Name)
	}
	keys, err := store.Keys(context.Background())
	if err != nil {
		t.Fatalf("list state keys: %v", err)
	}
	if len(keys) == 0 {
		t.Fatal("expected at least one saved checkpoint")
	}
}

func TestRuntimeCheckpointWithoutJobReturnsError(t *testing.T) {
	runtime := NewRuntime(nil, WithStateStore(state.NewMemoryStore()))
	if err := runtime.Checkpoint(context.Background(), "cp"); err == nil || !strings.Contains(err.Error(), "job is required") {
		t.Fatalf("checkpoint error = %v, want job required", err)
	}
	if _, err := runtime.LoadCheckpoint(context.Background(), "cp"); err == nil || !strings.Contains(err.Error(), "job is required") {
		t.Fatalf("load checkpoint error = %v, want job required", err)
	}
}

func TestRuntimeMergesMultipleInputs(t *testing.T) {
	left := NewSource("left", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("left", 1))
	})
	right := NewSource("right", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("right", 2))
	})

	var mu sync.Mutex
	var output []Record
	sink := NewSink("collector", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		output = append(output, record.Clone())
		return nil
	})

	job := NewJob("merge-inputs").
		AddSource("left", left).
		AddSource("right", right).
		AddSink("sink", sink).
		Connect("left", "sink").
		Connect("right", "sink")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run merge pipeline: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(output) != 2 {
		t.Fatalf("output length = %d, want 2", len(output))
	}
	values := map[string]int{}
	for _, record := range output {
		values[record.Key] = record.Value.(int)
	}
	if !reflect.DeepEqual(values, map[string]int{"left": 1, "right": 2}) {
		t.Fatalf("merged values = %v", values)
	}
}

func TestRuntimeDistributedHashRoutesLocalInstance(t *testing.T) {
	router := &fakeDistributedRouter{instance: cluster.ServiceInstance{ID: "local"}, localID: "local"}
	source := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("user-1", 7))
	})
	var out []Record
	sink := NewSink("collector", func(ctx context.Context, record Record) error {
		out = append(out, record.Clone())
		return nil
	})
	job := NewJob("distributed-local").
		AddSource("source", source).
		AddSink("sink", sink).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg"))

	runtime := NewRuntime(job, WithDistributedRouter(router))
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run distributed local: %v", err)
	}
	if len(out) != 1 || out[0].Value.(int) != 7 {
		t.Fatalf("output = %#v, want local record", out)
	}
	if router.last.Service != "agg" || router.last.HashKey != "key" {
		t.Fatalf("route request = %#v", router.last)
	}
	assertDistributedMetric(t, runtime.Snapshot(), "route", "local_owner", 1)
}

func TestRuntimeDistributedHashSendsRemoteInstance(t *testing.T) {
	router := &fakeDistributedRouter{instance: cluster.ServiceInstance{ID: "remote", RPCAddr: "127.0.0.1:9000"}, localID: "local"}
	source := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("user-1", 9))
	})
	job := NewJob("distributed-remote").
		AddSource("source", source).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg"))

	runtime := NewRuntime(job, WithDistributedRouter(router))
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run distributed remote: %v", err)
	}
	if len(router.sent) != 1 {
		t.Fatalf("remote sends = %d, want 1", len(router.sent))
	}
	envelope := router.sent[0]
	if envelope.Job != "distributed-remote" || envelope.To != "sink" || envelope.Record.Value.(int) != 9 {
		t.Fatalf("envelope = %#v", envelope)
	}
	assertDistributedMetric(t, runtime.Snapshot(), "route", "remote", 1)
}

func TestRuntimeDistributedHashSendsRemoteControlRecord(t *testing.T) {
	watermark := Watermark(time.Unix(100, 0))
	router := &fakeDistributedRouter{instance: cluster.ServiceInstance{ID: "remote", RPCAddr: "127.0.0.1:9000"}, localID: "local"}
	source := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(watermark)
	})
	job := NewJob("distributed-control").
		AddSource("source", source).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg"))

	runtime := NewRuntime(job, WithDistributedRouter(router))
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run distributed control: %v", err)
	}
	if len(router.sent) != 1 {
		t.Fatalf("remote sends = %d, want 1", len(router.sent))
	}
	envelope := router.sent[0]
	if envelope.Job != "distributed-control" || envelope.To != "sink" || envelope.Record.Kind != KindWatermark {
		t.Fatalf("envelope = %#v", envelope)
	}
	assertDistributedMetric(t, runtime.Snapshot(), "route", "control_remote", 1)
}

func TestJobValidationRejectsDistributedHashWithoutService(t *testing.T) {
	job := NewJob("missing-service").
		AddSource("source", NewChannelSource("source", nil)).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"))

	if err := job.Validate(); err == nil {
		t.Fatal("expected distributed hash without service to fail")
	}
}

func TestJobValidationRejectsDistributedHashWithoutHashKey(t *testing.T) {
	job := NewJob("missing-hash-key").
		AddSource("source", NewChannelSource("source", nil)).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithService("agg"))

	if err := job.Validate(); err == nil {
		t.Fatal("expected distributed hash without hash key to fail")
	}
}

type fakeDistributedRouter struct {
	instance cluster.ServiceInstance
	localID  string
	last     DistributedRouteRequest
	sent     []RecordEnvelope
}

func (r *fakeDistributedRouter) Route(ctx context.Context, req DistributedRouteRequest) (cluster.ServiceInstance, bool, error) {
	r.last = req
	return r.instance, true, nil
}

func (r *fakeDistributedRouter) IsLocal(instance cluster.ServiceInstance) bool {
	return instance.ID == r.localID
}

func (r *fakeDistributedRouter) Send(ctx context.Context, instance cluster.ServiceInstance, envelope RecordEnvelope) error {
	r.sent = append(r.sent, envelope)
	return nil
}

func assertDistributedMetric(t *testing.T, snapshot RuntimeSnapshot, action, result string, count uint64) {
	t.Helper()
	for _, metric := range snapshot.Distributed {
		if metric.Action == action && metric.Result == result && metric.Count == count {
			return
		}
	}
	t.Fatalf("distributed metric action=%q result=%q count=%d not found in %#v", action, result, count, snapshot.Distributed)
}

// TestRuntimeGracefulCancellationIsNotAFailure covers the case where the caller
// cancels the parent context: Wait must return nil and no node may be marked
// failed.
func TestRuntimeGracefulCancellationIsNotAFailure(t *testing.T) {
	started := make(chan struct{})
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	blocking := NewSink("blocked", func(ctx context.Context, record Record) error {
		<-ctx.Done()
		return ctx.Err()
	})

	job := NewJob("graceful").
		AddSource("input", source, WithQueueSize(1)).
		AddSink("blocked", blocking, WithQueueSize(1)).
		Connect("input", "blocked")

	ctx, cancel := context.WithCancel(context.Background())
	runtime := NewRuntime(job)
	handle, err := runtime.Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-started
	cancel()

	if err := handle.Wait(); err != nil {
		t.Fatalf("wait after graceful cancel = %v, want nil", err)
	}
	snapshot := runtime.Snapshot()
	if snapshot.Error != "" {
		t.Fatalf("snapshot error = %q, want empty", snapshot.Error)
	}
	for _, node := range snapshot.Job.Nodes {
		if node.State == StateFailed {
			t.Fatalf("node %q state = %q after graceful cancel", node.Name, node.State)
		}
	}
}

// TestRuntimeRealFailureStillSurfaces is the counterpart guard: filtering
// cancellation must not swallow genuine pipeline errors.
func TestRuntimeRealFailureStillSurfaces(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("a", 1))
	})
	boom := errors.New("sink exploded")
	sink := NewSink("boom", func(ctx context.Context, record Record) error {
		return boom
	})

	job := NewJob("failing").
		AddSource("input", source, WithQueueSize(1)).
		AddSink("boom", sink, WithQueueSize(1)).
		Connect("input", "boom")

	runtime := NewRuntime(job)
	err := runtime.Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("run = %v, want %v", err, boom)
	}
	snapshot := runtime.Snapshot()
	var failed bool
	for _, node := range snapshot.Job.Nodes {
		if node.Name == "boom" && node.State == StateFailed {
			failed = true
		}
	}
	if !failed {
		t.Fatalf("sink node not marked failed: %#v", snapshot.Job.Nodes)
	}
}
