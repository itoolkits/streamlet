package streamlet

import (
	"context"
	"sync"
	"testing"
)

// TestJobValidateIsConcurrencySafe guards against Validate mutating shared edge
// state under the read lock, which used to race with any concurrent reader.
func TestJobValidateIsConcurrencySafe(t *testing.T) {
	job := NewJob("concurrent")
	job.AddSource("src", NewSource("src", func(context.Context, func(Record) error) error { return nil }))
	job.AddSink("sink", NewDiscardSink("sink"))
	// A hand-built edge with the zero mode is the case Validate used to normalize
	// in place.
	job.mu.Lock()
	job.edges = append(job.edges, &Edge{From: "src", To: "sink"})
	job.mu.Unlock()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := job.Validate(); err != nil {
				t.Errorf("validate: %v", err)
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = job.Edges()
			_ = job.Nodes()
			_ = job.Snapshot()
		}()
	}
	wg.Wait()

	edges := job.Edges()
	if len(edges) != 1 {
		t.Fatalf("edges = %d, want 1", len(edges))
	}
	if edges[0].Mode != EdgeForward {
		t.Fatalf("mode = %q, want %q", edges[0].Mode, EdgeForward)
	}
}

func TestJobConnectNormalizesEmptyMode(t *testing.T) {
	job := NewJob("normalize")
	job.AddSource("src", NewSource("src", func(context.Context, func(Record) error) error { return nil }))
	job.AddSink("sink", NewDiscardSink("sink"))
	job.Connect("src", "sink", WithEdgeMode(""))

	edges := job.Edges()
	if len(edges) != 1 {
		t.Fatalf("edges = %d, want 1", len(edges))
	}
	if edges[0].Mode != EdgeForward {
		t.Fatalf("mode = %q, want %q", edges[0].Mode, EdgeForward)
	}
}
