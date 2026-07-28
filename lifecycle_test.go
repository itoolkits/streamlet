package streamlet

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

// lifecycleSink records the order of Consume/Flush/Close so the runtime contract
// (no more records -> Flush -> Close) can be asserted.
type lifecycleSink struct {
	name     string
	mu       sync.Mutex
	events   []string
	flushErr error
	closeErr error
}

func (s *lifecycleSink) Name() string { return s.name }

func (s *lifecycleSink) Consume(context.Context, Record) error {
	s.record("consume")
	return nil
}

func (s *lifecycleSink) Flush(context.Context) error {
	s.record("flush")
	return s.flushErr
}

func (s *lifecycleSink) Close(context.Context) error {
	s.record("close")
	return s.closeErr
}

func (s *lifecycleSink) record(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *lifecycleSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

// ioCloserSink covers the plain io.Closer convention.
type ioCloserSink struct {
	name   string
	closed bool
}

func (s *ioCloserSink) Name() string                          { return s.name }
func (s *ioCloserSink) Consume(context.Context, Record) error { return nil }
func (s *ioCloserSink) Close() error                          { s.closed = true; return nil }

func TestRuntimeRunsSinkLifecycleHooks(t *testing.T) {
	sink := &lifecycleSink{name: "sink"}
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("a", 1))
	})
	job := NewJob("lifecycle").
		AddSource("input", source).
		AddSink("sink", sink).
		Connect("input", "sink")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := sink.snapshot(); len(got) != 3 || got[0] != "consume" || got[1] != "flush" || got[2] != "close" {
		t.Fatalf("lifecycle events = %v, want [consume flush close]", got)
	}
}

func TestRuntimeHonoursIOCloser(t *testing.T) {
	sink := &ioCloserSink{name: "sink"}
	job := NewJob("io-closer").
		AddSource("input", NewSource("input", func(context.Context, func(Record) error) error { return nil })).
		AddSink("sink", sink).
		Connect("input", "sink")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if !sink.closed {
		t.Fatal("io.Closer sink was not closed")
	}
}

func TestRuntimeFlushErrorFailsJob(t *testing.T) {
	boom := errors.New("flush failed")
	sink := &lifecycleSink{name: "sink", flushErr: boom}
	job := NewJob("flush-error").
		AddSource("input", NewSource("input", func(ctx context.Context, emit func(Record) error) error {
			return emit(Data("a", 1))
		})).
		AddSink("sink", sink).
		Connect("input", "sink")

	err := NewRuntime(job).Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("run = %v, want %v", err, boom)
	}
	// Close still has to run: a failed flush must not leak the resource.
	if got := sink.snapshot(); got[len(got)-1] != "close" {
		t.Fatalf("events = %v, want close last", got)
	}
}

// TestRuntimeFlushesSinkAfterGracefulCancel is the reason the hooks exist:
// buffered records must land even when the caller cancels.
func TestRuntimeFlushesSinkAfterGracefulCancel(t *testing.T) {
	sink := &lifecycleSink{name: "sink"}
	consumed := make(chan struct{})
	source := NewSource("input", func(ctx context.Context, emit func(Record) error) error {
		if err := emit(Data("a", 1)); err != nil {
			return err
		}
		close(consumed)
		<-ctx.Done()
		return ctx.Err()
	})
	job := NewJob("cancel-flush").
		AddSource("input", source).
		AddSink("sink", sink).
		Connect("input", "sink")

	ctx, cancel := context.WithCancel(context.Background())
	runtime := NewRuntime(job)
	handle, err := runtime.Start(ctx)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-consumed
	cancel()
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}
	events := strings.Join(sink.snapshot(), ",")
	if !strings.Contains(events, "flush") || !strings.Contains(events, "close") {
		t.Fatalf("events = %q, want flush and close after cancel", events)
	}
}
