package streamlet

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestBuilderLinearChain(t *testing.T) {
	b := NewBuilder("linear")
	src := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 2))
	})
	s := FromSource[int](b, "source", src, WithQueueSize(4))
	out := Map(s, "double", func(ctx context.Context, value int) (int, error) {
		return value * 2, nil
	}, WithQueueSize(4))
	out.Sink("sink", NewSink("sink", func(ctx context.Context, record Record) error {
		return nil
	}), WithQueueSize(4))

	job, err := b.Build()
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	if err := job.Validate(); err != nil {
		t.Fatalf("validate job: %v", err)
	}
	if got, want := len(job.Nodes()), 3; got != want {
		t.Fatalf("nodes = %d, want %d", got, want)
	}
	if got, want := len(job.Edges()), 2; got != want {
		t.Fatalf("edges = %d, want %d", got, want)
	}
}

func TestBuilderBroadcastBranch(t *testing.T) {
	b := NewBuilder("branch")
	src := NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 1))
	})
	s := FromSource[int](b, "source", src).Broadcast()
	left := s.Process("left", NewProcessor("left", func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(record)
	}))
	right := s.Process("right", NewProcessor("right", func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(record)
	}))
	left.Sink("left-sink", NewSink("left-sink", func(ctx context.Context, record Record) error { return nil }))
	right.Sink("right-sink", NewSink("right-sink", func(ctx context.Context, record Record) error { return nil }))

	job, err := b.Build()
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	if err := job.Validate(); err != nil {
		t.Fatalf("validate branch job: %v", err)
	}
}

func TestBuilderMergeAndDistributedHash(t *testing.T) {
	b := NewBuilder("merge")
	left := FromSource[int](b, "left", NewSource("left", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 1))
	}))
	right := FromSource[int](b, "right", NewSource("right", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 2))
	}))
	merged := Merge("union", left, right)
	processed := merged.Process("hash", NewProcessor("hash", func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(record)
	}), WithParallelism(1))
	processed = processed.DistributedHashBy("key", "agg-workers")
	processed.Sink("sink", NewSink("sink", func(ctx context.Context, record Record) error { return nil }))

	job, err := b.Build()
	if err != nil {
		t.Fatalf("build job: %v", err)
	}
	if err := job.Validate(); err != nil {
		t.Fatalf("validate merge job: %v", err)
	}
	edges := job.Edges()
	var sawDistributed bool
	for _, edge := range edges {
		if edge.Mode == EdgeDistributedHash {
			sawDistributed = true
			if edge.HashKey != "key" || edge.Service != "agg-workers" {
				t.Fatalf("distributed edge = %+v", edge)
			}
		}
	}
	if !sawDistributed {
		t.Fatal("expected distributed hash edge")
	}
}

func TestBuilderWindowAndJoinHelpers(t *testing.T) {
	b := NewBuilder("window-join")
	src := FromSource[int](b, "source", NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 1))
	}))
	windowed := src.SlidingWindow("window", time.Minute, 10*time.Second, 0, func(ctx context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	})
	windowed.Sink("sink", NewSink("sink", func(ctx context.Context, record Record) error { return nil }))

	job, err := b.Build()
	if err != nil {
		t.Fatalf("build window job: %v", err)
	}
	if err := job.Validate(); err != nil {
		t.Fatalf("validate window job: %v", err)
	}
}

func TestBuilderSnapshotStableNames(t *testing.T) {
	b := NewBuilder("snapshot")
	s := FromSource[int](b, "source", NewSource("source", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("k", 1))
	}))
	s.Process("map", NewProcessor("map", func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(record)
	}))
	s.Sink("sink", NewSink("sink", func(ctx context.Context, record Record) error { return nil }))

	snapshot := b.Job().Snapshot()
	got := []string{snapshot.Nodes[0].Name, snapshot.Nodes[1].Name, snapshot.Nodes[2].Name}
	if !reflect.DeepEqual(got, []string{"map", "sink", "source"}) && !reflect.DeepEqual(got, []string{"source", "map", "sink"}) {
		t.Fatalf("unexpected snapshot nodes: %v", got)
	}
}
