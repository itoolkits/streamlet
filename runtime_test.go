package streamlet

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"reflect"
	"sort"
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

// TestDistributedSnapshotMergesRouteAndAcceptCounters pins the split introduced
// when the route counters moved onto the dispatcher: routing is counted by
// pre-resolved atomics, Accept still by the map, and one snapshot must report
// both, labelled and sorted the same way as before.
func TestDistributedSnapshotMergesRouteAndAcceptCounters(t *testing.T) {
	router := &fakeDistributedRouter{instance: cluster.ServiceInstance{ID: "remote", RPCAddr: "127.0.0.1:9000"}, localID: "local"}
	// The source stays alive until the Accept calls are done, otherwise teardown
	// could close the sink's inbox first and turn the accepted record into an error.
	release := make(chan struct{})
	source := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		for range 3 {
			if err := emit(Data("user-1", 1)); err != nil {
				return err
			}
		}
		<-release
		return nil
	})
	job := NewJob("merged").
		AddSource("source", source).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "sink", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg"))

	runtime := NewRuntime(job, WithDistributedRouter(router))
	handle, err := runtime.Start(context.Background())
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := runtime.Accept(context.Background(), RecordEnvelope{Job: "merged", From: "peer", To: "sink", Service: "agg", Record: Data("user-2", 2)}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if err := runtime.Accept(context.Background(), RecordEnvelope{Job: "merged", From: "peer", To: "missing", Service: "agg", Record: Data("user-2", 2)}); err == nil {
		t.Fatal("accept to an unknown node = nil error, want a rejection")
	}
	close(release)
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}

	snapshot := runtime.Snapshot()
	assertDistributedMetric(t, snapshot, "route", "remote", 3)
	assertDistributedMetric(t, snapshot, "accept", "success", 1)
	assertDistributedMetric(t, snapshot, "accept", "error", 1)
	for _, metric := range snapshot.Distributed {
		if metric.Job != "merged" {
			t.Fatalf("metric %#v carries the wrong job name", metric)
		}
		if metric.Action == "route" && (metric.From != "source" || metric.To != "sink" || metric.Service != "agg") {
			t.Fatalf("route metric %#v lost its edge labels", metric)
		}
	}
	if !sort.SliceIsSorted(snapshot.Distributed, func(i, j int) bool {
		a, b := snapshot.Distributed[i], snapshot.Distributed[j]
		if a.Action != b.Action {
			return a.Action < b.Action
		}
		if a.From != b.From {
			return a.From < b.From
		}
		if a.To != b.To {
			return a.To < b.To
		}
		if a.Service != b.Service {
			return a.Service < b.Service
		}
		return a.Result < b.Result
	}) {
		t.Fatalf("snapshot is not sorted: %#v", snapshot.Distributed)
	}
}

// TestRouteCountersAreLockFreeAndPerTarget checks that concurrent routing over a
// broadcast-shaped distributed edge lands on the right per-target counter. Under
// -race this also covers the counters being written without the old mutex.
func TestRouteCountersAreLockFreeAndPerTarget(t *testing.T) {
	source := NewSource("source", func(ctx context.Context, emit func(Record) error) error { return nil })
	job := NewJob("counters").
		AddSource("source", source).
		AddSink("left", NewDiscardSink("left")).
		AddSink("right", NewDiscardSink("right")).
		Connect("source", "left", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg")).
		Connect("source", "right", WithEdgeMode(EdgeDistributedHash), WithHashKey("key"), WithService("agg"))

	runtime := NewRuntime(job)
	handle, err := runtime.Start(context.Background())
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	d := runtime.dispatchers["source"]
	if len(d.routes) != len(d.targets) {
		t.Fatalf("dispatcher holds %d counter sets for %d targets", len(d.routes), len(d.targets))
	}
	var wg sync.WaitGroup
	for i := range d.targets {
		for range 50 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d.count(i, false)(routeRemote)
			}()
		}
	}
	wg.Wait()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}
	for i, target := range d.targets {
		if got := d.routes[i][0][routeRemote].Load(); got != 50 {
			t.Fatalf("target %q counted %d records, want 50", target, got)
		}
	}
	// An index outside the table must be a no-op, not a panic: a dispatcher built
	// by hand in a test has no counters at all.
	(&dispatcher{}).count(0, true)(routeRemote)
}

// TestRouteResultLabelsCoverEveryOutcome guards the label table against a new
// routeResult constant being added without a name, which would report an empty
// Result string in the snapshot.
func TestRouteResultLabelsCoverEveryOutcome(t *testing.T) {
	for result := routeResult(0); result < routeResultCount; result++ {
		plain := routeResultLabels[0][result]
		if plain == "" {
			t.Fatalf("route result %d has no label", result)
		}
		if want := "control_" + plain; routeResultLabels[1][result] != want {
			t.Fatalf("control label for %d = %q, want %q", result, routeResultLabels[1][result], want)
		}
	}
	if controlIndex(true) != 1 || controlIndex(false) != 0 {
		t.Fatal("controlIndex must map false to row 0 and true to row 1")
	}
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

// TestHashStringMatchesFNV1a keeps the hand-rolled hash byte-compatible with
// hash/fnv: it decides which local target a hash edge picks, so drifting from the
// old value would silently repartition a running job on upgrade.
func TestHashStringMatchesFNV1a(t *testing.T) {
	for _, value := range []string{"", "a", "user-1", "a much longer key with spaces", "中文 key"} {
		h := fnv.New64a()
		_, _ = h.Write([]byte(value))
		if got := hashString(value); got != h.Sum64() {
			t.Fatalf("hashString(%q) = %d, want %d", value, got, h.Sum64())
		}
	}
}

func TestValueKeyFormatsScalarsWithoutReflection(t *testing.T) {
	for _, tc := range []struct {
		value any
		want  string
	}{
		{nil, "<nil>"},
		{"raw", "raw"},
		{[]byte("bytes"), "bytes"},
		{7, "7"},
		{int64(-9), "-9"},
		{int32(3), "3"},
		{uint64(18446744073709551615), "18446744073709551615"},
		{true, "true"},
		{2.5, "2.5"},
		{struct{ A int }{1}, "{1}"},
	} {
		if got := valueKey(tc.value); got != tc.want {
			t.Fatalf("valueKey(%#v) = %q, want %q", tc.value, got, tc.want)
		}
	}
	// The scalar cases must agree with what fmt used to produce, or a keyless
	// record changes target across an upgrade.
	for _, value := range []any{7, int64(-9), int32(3), true, 2.5, "raw"} {
		if got, want := valueKey(value), fmt.Sprintf("%v", value); got != want {
			t.Fatalf("valueKey(%#v) = %q, want fmt's %q", value, got, want)
		}
	}
}

func BenchmarkValueKeyInt(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = hashString(valueKey(1234567))
	}
}

func TestRuntimeSerializesSameKeyWithinParallelNode(t *testing.T) {
	const keys = 16
	const perKey = 8
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		for round := range perKey {
			for key := range keys {
				if err := emit(Data(fmt.Sprintf("key-%02d", key), round)); err != nil {
					return err
				}
			}
		}
		return nil
	})

	var mu sync.Mutex
	active := make(map[string]bool)
	owners := make(map[string]uint64)
	seenConcurrent := false
	processor := NewProcessor("keyed", func(ctx context.Context, record Record, emit func(Record) error) error {
		mu.Lock()
		if active[record.Key] {
			seenConcurrent = true
		}
		active[record.Key] = true
		owner := shardHash(record.Key) % 8
		if prev, ok := owners[record.Key]; ok && prev != owner {
			t.Fatalf("key %q changed owner from %d to %d", record.Key, prev, owner)
		}
		owners[record.Key] = owner
		mu.Unlock()

		time.Sleep(time.Millisecond)

		mu.Lock()
		active[record.Key] = false
		mu.Unlock()
		return emit(record)
	})
	job := NewJob("keyed-local-shards").
		AddSource("input", source).
		AddProcessor("keyed", processor, WithParallelism(8)).
		AddSink("discard", NewDiscardSink("discard"))
	job.Connect("input", "keyed", WithEdgeMode(EdgeHash), WithHashKey("key"))
	job.Connect("keyed", "discard")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if seenConcurrent {
		t.Fatal("same key was processed concurrently inside one parallel node")
	}
	if len(owners) != keys {
		t.Fatalf("owners = %d, want %d", len(owners), keys)
	}
}

func TestRuntimeProcessesBroadcastWatermarkOncePerParallelNode(t *testing.T) {
	watermark := Watermark(time.Unix(100, 0))
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		for key := range 16 {
			if err := emit(DataAt(fmt.Sprintf("key-%02d", key), key, time.Unix(int64(key), 0))); err != nil {
				return err
			}
		}
		return emit(watermark)
	})

	var mu sync.Mutex
	watermarks := 0
	processor := NewProcessor("processor", func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind == KindWatermark {
			mu.Lock()
			watermarks++
			mu.Unlock()
		}
		return emit(record)
	})
	var output []Record
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		output = append(output, record.Clone())
		mu.Unlock()
		return nil
	})
	job := NewJob("parallel-watermark-once").
		AddSource("input", source).
		AddProcessor("processor", processor, WithParallelism(8)).
		AddSink("collect", sink)
	job.Connect("input", "processor", WithEdgeMode(EdgeHash), WithHashKey("key"))
	job.Connect("processor", "collect")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if watermarks != 1 {
		t.Fatalf("processor saw %d watermarks, want 1", watermarks)
	}
	if len(output) != 17 {
		t.Fatalf("output records = %d, want 17", len(output))
	}
	if got := output[len(output)-1]; got.Kind != KindWatermark || !got.Timestamp.Equal(watermark.Timestamp) {
		t.Fatalf("last output = %#v, want watermark %#v", got, watermark)
	}
}

// TestRuntimeGracefulCancelDrainsAcceptedRecords covers the cancellation path:
// a cancelled run used to exit with whatever happened to be in flight, so most
// of what the source had already emitted never reached the sink.
func TestRuntimeGracefulCancelDrainsAcceptedRecords(t *testing.T) {
	const records = 40
	emitted := make(chan struct{})
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		for i := range records {
			if err := emit(Data("k", i)); err != nil {
				return err
			}
		}
		close(emitted)
		<-ctx.Done()
		return ctx.Err()
	})
	var mu sync.Mutex
	var got []int
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, record.Value.(int))
		return nil
	})
	job := NewJob("drain-on-cancel").
		AddSource("input", source).
		AddSink("collect", sink, WithQueueSize(records)).
		Connect("input", "collect")

	ctx, cancel := context.WithCancel(context.Background())
	handle, err := NewRuntime(job).Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-emitted
	cancel()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait after cancel = %v, want nil", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != records {
		t.Fatalf("sink got %d records, want %d (%v)", len(got), records, got)
	}
}

// TestRuntimeWrappedCancellationFromComponentIsAFailure is the other half of the
// cancellation fix: a connector whose own context expired reports a wrapped
// context error while the pipeline is healthy. That is a real failure, and the
// runtime used to end the whole job with nil.
func TestRuntimeWrappedCancellationFromComponentIsAFailure(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		return fmt.Errorf("fetch: %w", context.DeadlineExceeded)
	})
	job := NewJob("wrapped-cancel").
		AddSource("input", source).
		AddSink("discard", NewDiscardSink("discard")).
		Connect("input", "discard")

	err := NewRuntime(job).Run(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run = %v, want the wrapped deadline error", err)
	}
}

// TestRuntimeForwardsBarrierDownstream: a barrier is what tells a node to
// snapshot. Swallowing it left every node but the first one blind to
// checkpoints.
func TestRuntimeForwardsBarrierDownstream(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(Data("a", 1)); err != nil {
			return err
		}
		return emit(Barrier("cp-1"))
	})
	var mu sync.Mutex
	var barriers []string
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		if record.Kind == KindBarrier {
			mu.Lock()
			barriers = append(barriers, record.Meta["checkpoint"])
			mu.Unlock()
		}
		return nil
	})
	job := NewJob("barrier-forward").
		AddSource("input", source).
		AddProcessor("pass", Passthrough("pass")).
		AddSink("collect", sink).
		Connect("input", "pass").
		Connect("pass", "collect")

	runtime := NewRuntime(job, WithStateStore(state.NewMemoryStore()))
	if err := runtime.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(barriers, []string{"cp-1"}) {
		t.Fatalf("sink saw barriers %v, want [cp-1]", barriers)
	}
	if _, err := runtime.LoadCheckpoint(context.Background(), "cp-1"); err != nil {
		t.Fatalf("load checkpoint: %v", err)
	}
}

// TestRuntimeHashEdgeSpreadsKeysOverTargetShardPairs pins the decorrelation of
// target and shard selection: both used to reduce the same hash, so with one
// shard per target a key could only ever land on the shard whose index matched
// its target and the other shards sat idle.
func TestRuntimeHashEdgeSpreadsKeysOverTargetShardPairs(t *testing.T) {
	const targets = 4
	const shards = 4
	const keys = 1000
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		for i := range keys {
			if err := emit(Data(fmt.Sprintf("key-%04d", i), i)); err != nil {
				return err
			}
		}
		return nil
	})

	var mu sync.Mutex
	owners := make(map[string]string, keys)
	pairs := make(map[[2]int]int)
	job := NewJob("decorrelate").
		AddSource("input", source).
		AddSink("discard", NewDiscardSink("discard"))
	for target := range targets {
		name := fmt.Sprintf("p%d", target)
		job.AddProcessor(name, NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
			mu.Lock()
			owners[record.Key] = name
			pairs[[2]int{target, int(shardHash(record.Key) % shards)}]++
			mu.Unlock()
			return emit(record)
		}), WithParallelism(shards))
		job.Connect("input", name, WithEdgeMode(EdgeHash), WithHashKey("key"))
		job.Connect(name, "discard")
	}

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(owners) != keys {
		t.Fatalf("keys delivered = %d, want %d", len(owners), keys)
	}
	for key, name := range owners {
		if want := fmt.Sprintf("p%d", hashString(key)%targets); name != want {
			t.Fatalf("key %q went to %s, want %s: target selection changed", key, name, want)
		}
	}
	if len(pairs) != targets*shards {
		t.Fatalf("target/shard pairs used = %d, want %d (%v)", len(pairs), targets*shards, pairs)
	}
}

// TestRuntimeAlignsWatermarksAcrossSources: with two sources feeding one node,
// the node's watermark is the minimum of the two, not whichever arrived last.
func TestRuntimeAlignsWatermarksAcrossSources(t *testing.T) {
	left := NewSource("left", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("l", 1, time.Unix(1, 0))); err != nil {
			return err
		}
		return emit(Watermark(time.Unix(10, 0)))
	})
	right := NewSource("right", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("r", 2, time.Unix(1, 0))); err != nil {
			return err
		}
		return emit(Watermark(time.Unix(50, 0)))
	})
	var mu sync.Mutex
	var keys []string
	var watermarks []time.Time
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		if record.Kind == KindWatermark {
			watermarks = append(watermarks, record.Timestamp)
			return nil
		}
		keys = append(keys, record.Key)
		return nil
	})
	job := NewJob("align-sources").
		AddSource("left", left).
		AddSource("right", right).
		AddSink("collect", sink).
		Connect("left", "collect").
		Connect("right", "collect")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 2 {
		t.Fatalf("data records = %v, want one per source", keys)
	}
	if len(watermarks) != 1 || !watermarks[0].Equal(time.Unix(10, 0)) {
		t.Fatalf("watermarks = %v, want only the minimum (10)", watermarks)
	}
}

// TestRuntimeHoldsWatermarkUntilEverySourceReports: a source that has not
// reported a watermark holds the other's back — forwarding it would close
// windows the silent source has not finished filling — and the held watermark
// is released once it does.
func TestRuntimeHoldsWatermarkUntilEverySourceReports(t *testing.T) {
	rightDone := make(chan struct{})
	left := NewSource("left", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("l", 1, time.Unix(1, 0))); err != nil {
			return err
		}
		<-rightDone
		return emit(Watermark(time.Unix(20, 0)))
	})
	right := NewSource("right", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("r", 2, time.Unix(1, 0))); err != nil {
			return err
		}
		if err := emit(Watermark(time.Unix(50, 0))); err != nil {
			return err
		}
		close(rightDone)
		return nil
	})
	var mu sync.Mutex
	var watermarks []time.Time
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		if record.Kind == KindWatermark {
			mu.Lock()
			watermarks = append(watermarks, record.Timestamp)
			mu.Unlock()
		}
		return nil
	})
	job := NewJob("hold-watermark").
		AddSource("left", left).
		AddSource("right", right).
		AddSink("collect", sink).
		Connect("left", "collect").
		Connect("right", "collect")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(watermarks) != 1 || !watermarks[0].Equal(time.Unix(20, 0)) {
		t.Fatalf("watermarks = %v, want only 20 (the 50 was held until left reported)", watermarks)
	}
}

// TestRuntimeWindowEmitsOpenWindowsWhenInputEnds: a source that never emits a
// watermark left every window untriggered, so its aggregates were lost.
func TestRuntimeWindowEmitsOpenWindowsWhenInputEnds(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("a", 1, time.Unix(1, 0))); err != nil {
			return err
		}
		return emit(DataAt("a", 2, time.Unix(2, 0)))
	})
	var mu sync.Mutex
	var sums []int
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		if value, ok := record.Value.(int); ok {
			sums = append(sums, value)
		}
		return nil
	})
	job := NewJob("window-end-of-input").
		AddSource("input", source).
		AddProcessor("sum", NewTumblingWindow("sum", time.Minute, 0, sumWindow)).
		AddSink("collect", sink).
		Connect("input", "sum").
		Connect("sum", "collect")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(sums, []int{3}) {
		t.Fatalf("window aggregates = %v, want [3]", sums)
	}
}

// TestRuntimeWindowEmitsOpenWindowsAfterGracefulCancel is the same guarantee on
// the cancellation path, where the source is stopped rather than finished.
func TestRuntimeWindowEmitsOpenWindowsAfterGracefulCancel(t *testing.T) {
	emitted := make(chan struct{})
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(DataAt("a", 1, time.Unix(1, 0))); err != nil {
			return err
		}
		if err := emit(DataAt("a", 2, time.Unix(2, 0))); err != nil {
			return err
		}
		close(emitted)
		<-ctx.Done()
		return ctx.Err()
	})
	var mu sync.Mutex
	var sums []int
	sink := NewSink("collect", func(ctx context.Context, record Record) error {
		mu.Lock()
		defer mu.Unlock()
		if value, ok := record.Value.(int); ok {
			sums = append(sums, value)
		}
		return nil
	})
	job := NewJob("window-cancel").
		AddSource("input", source).
		AddProcessor("sum", NewTumblingWindow("sum", time.Minute, 0, sumWindow)).
		AddSink("collect", sink).
		Connect("input", "sum").
		Connect("sum", "collect")

	ctx, cancel := context.WithCancel(context.Background())
	handle, err := NewRuntime(job).Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-emitted
	cancel()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait after cancel = %v, want nil", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(sums, []int{3}) {
		t.Fatalf("window aggregates = %v, want [3]", sums)
	}
}

func sumWindow(_ context.Context, state WindowState) (Record, error) {
	sum := 0
	for _, record := range state.Records {
		sum += record.Value.(int)
	}
	return DataAt(state.Key, sum, state.End), nil
}

// TestRuntimeTypeMismatchFailsJob: a record of the wrong type used to vanish
// inside the operator while the job kept reporting healthy.
func TestRuntimeTypeMismatchFailsJob(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("a", "text"))
	})
	mapper := MapValues("to-int", func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	})
	job := NewJob("type-mismatch").
		AddSource("input", source).
		AddProcessor("to-int", mapper).
		AddSink("discard", NewDiscardSink("discard")).
		Connect("input", "to-int").
		Connect("to-int", "discard")

	err := NewRuntime(job).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "to-int") || !strings.Contains(err.Error(), "want int") {
		t.Fatalf("run = %v, want a type mismatch error naming the operator", err)
	}
}

func TestRuntimeFinalCheckpointIsOptional(t *testing.T) {
	job := NewJob("final-checkpoint").
		AddSource("input", NewSource("input", func(context.Context, func(Record) error) error { return nil })).
		AddSink("discard", NewDiscardSink("discard")).
		Connect("input", "discard")

	for _, tc := range []struct {
		name     string
		opts     []RuntimeOption
		wantKeys int
	}{
		{"default", nil, 1},
		{"disabled", []RuntimeOption{WithFinalCheckpoint(false)}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewMemoryStore()
			opts := append([]RuntimeOption{WithStateStore(store)}, tc.opts...)
			if err := NewRuntime(job, opts...).Run(context.Background()); err != nil {
				t.Fatalf("run: %v", err)
			}
			keys, err := store.Keys(context.Background())
			if err != nil {
				t.Fatalf("list state keys: %v", err)
			}
			if len(keys) != tc.wantKeys {
				t.Fatalf("state keys = %v, want %d", keys, tc.wantKeys)
			}
		})
	}
}

// TestRuntimeAcceptDuringStartIsSafe exercises Accept racing Start: Start
// rebuilds the node maps Accept reads, and the race detector used to catch them
// doing it at the same time.
func TestRuntimeAcceptDuringStartIsSafe(t *testing.T) {
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		<-ctx.Done()
		return ctx.Err()
	})
	job := NewJob("accept-start").
		AddSource("input", source).
		AddSink("target", NewDiscardSink("target"), WithQueueSize(256)).
		Connect("input", "target")

	ctx, cancel := context.WithCancel(context.Background())
	runtime := NewRuntime(job)
	accepted := make(chan struct{})
	go func() {
		defer close(accepted)
		for i := range 100 {
			err := runtime.Accept(ctx, RecordEnvelope{Job: "accept-start", From: "peer", To: "target", Record: Data("k", i)})
			if err != nil && !strings.Contains(err.Error(), "not running") {
				t.Errorf("accept: %v", err)
			}
		}
	}()
	handle, err := runtime.Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-accepted
	cancel()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}
}

// TestRuntimeAcceptShardsOnEnvelopeHashKey: a record routed here by a peer must
// land on the shard this runtime would have picked for it, or the same key
// ends up on different shards depending on who sent it. The envelope carries
// the hash key of the edge it travelled on.
func TestRuntimeAcceptShardsOnEnvelopeHashKey(t *testing.T) {
	const shards = 4
	blocked := make(chan struct{})
	probeStarted := make(chan struct{})
	seen := make(chan string, 4)
	processor := NewProcessor("target", func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Key == "probe" {
			close(probeStarted)
			<-blocked
			return nil
		}
		seen <- record.Key
		return nil
	})
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		<-ctx.Done()
		return ctx.Err()
	})
	job := NewJob("accept-hash-key").
		AddSource("input", source).
		AddProcessor("target", processor, WithParallelism(shards)).
		Connect("input", "target", WithEdgeMode(EdgeHash), WithHashKey("tenant"))

	// A probe pins its shard: nothing else on that shard can be processed until
	// it is released. "elsewhere" is a tenant whose shard differs from the
	// probe's; "same" is one whose shard matches.
	probeShard := shardHash("probe") % shards
	elsewhere, same := "", ""
	for i := range 100 {
		tenant := fmt.Sprintf("tenant-%d", i)
		switch shardHash(tenant) % shards {
		case probeShard:
			if same == "" {
				same = tenant
			}
		default:
			if elsewhere == "" {
				elsewhere = tenant
			}
		}
	}
	if elsewhere == "" || same == "" {
		t.Fatalf("could not find tenants on other/same shard as the probe (%q, %q)", elsewhere, same)
	}
	runtime := NewRuntime(job)
	accept := func(key, tenant string) {
		record := Data(key, 1)
		record.Meta = map[string]string{"tenant": tenant}
		if err := runtime.Accept(context.Background(), RecordEnvelope{Job: "accept-hash-key", From: "peer", To: "target", HashKey: "tenant", Record: record}); err != nil {
			t.Fatalf("accept %s: %v", key, err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	handle, err := runtime.Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	accept("probe", "")
	<-probeStarted

	accept("other", elsewhere)
	select {
	case key := <-seen:
		if key != "other" {
			t.Fatalf("saw %q, want other", key)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a record for another tenant was held behind the probe: the envelope hash key was ignored")
	}

	accept("held", same)
	select {
	case key := <-seen:
		t.Fatalf("%q was processed while the probe still blocked its shard", key)
	case <-time.After(100 * time.Millisecond):
	}

	close(blocked)
	cancel()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}
}
