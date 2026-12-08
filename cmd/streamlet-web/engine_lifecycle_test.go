package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

// testEngine wires an engine whose source blocks until its context is cancelled,
// so a runtime that nobody cancels stays observably alive.
func testEngine(t *testing.T) (*Engine, *sourceTracker) {
	t.Helper()
	repo := NewMemoryRepository()
	cluster := testCluster()
	rule := testRule("rule-1", cluster.ID)
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), rule); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	tracker := &sourceTracker{}
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source {
		return streamlet.NewSource("blocking", func(ctx context.Context, emit func(streamlet.Record) error) error {
			tracker.started.Add(1)
			defer tracker.stopped.Add(1)
			<-ctx.Done()
			return ctx.Err()
		})
	}, func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
	})
	return engine, tracker
}

type sourceTracker struct {
	started atomic.Int32
	stopped atomic.Int32
}

func (s *sourceTracker) awaitStarted(t *testing.T, want int32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for s.started.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("started = %d, want %d", s.started.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestConcurrentStartLeavesOneRuntime is the leak guard: StartCluster used to
// stop-then-start without holding a per-cluster lock, so two racing starts both
// found nothing to stop and both registered — one runtime was then unreachable
// and could never be cancelled.
func TestConcurrentStartLeavesOneRuntime(t *testing.T) {
	engine, tracker := testEngine(t)
	const starts = 8
	var wg sync.WaitGroup
	for range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := engine.StartCluster(t.Context(), "cluster-1"); err != nil {
				t.Errorf("start cluster: %v", err)
			}
		}()
	}
	wg.Wait()
	tracker.awaitStarted(t, 1)

	engine.mu.RLock()
	live := len(engine.runtimes)
	engine.mu.RUnlock()
	if live != 1 {
		t.Fatalf("live runtimes = %d, want 1", live)
	}

	if err := engine.StopCluster(t.Context(), "cluster-1"); err != nil {
		t.Fatalf("stop cluster: %v", err)
	}
	// Every source that ever ran must have been cancelled; a leaked runtime would
	// leave started > stopped forever.
	if started, stopped := tracker.started.Load(), tracker.stopped.Load(); started != stopped {
		t.Fatalf("started = %d, stopped = %d: a runtime leaked", started, stopped)
	}
}

// TestConcurrentRestartKeepsSingleRuntime covers the same window through the
// restart path, which handlers hit on every rule or cluster edit.
func TestConcurrentRestartKeepsSingleRuntime(t *testing.T) {
	engine, tracker := testEngine(t)
	if err := engine.StartCluster(t.Context(), "cluster-1"); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := engine.RestartCluster(t.Context(), "cluster-1"); err != nil {
				t.Errorf("restart cluster: %v", err)
			}
		}()
	}
	wg.Wait()
	engine.mu.RLock()
	live := len(engine.runtimes)
	engine.mu.RUnlock()
	if live != 1 {
		t.Fatalf("live runtimes = %d, want 1", live)
	}
	if err := engine.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if started, stopped := tracker.started.Load(), tracker.stopped.Load(); started != stopped {
		t.Fatalf("started = %d, stopped = %d: a runtime leaked", started, stopped)
	}
}

// TestShutdownStopsRuntimesAndRefusesStarts pins the second half of the fix:
// process exit used to leave pipelines running, so sinks never reached Flush.
func TestShutdownStopsRuntimesAndRefusesStarts(t *testing.T) {
	engine, tracker := testEngine(t)
	if err := engine.StartCluster(t.Context(), "cluster-1"); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	tracker.awaitStarted(t, 1)
	if err := engine.Shutdown(t.Context()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if stopped := tracker.stopped.Load(); stopped != 1 {
		t.Fatalf("stopped = %d, want 1 after shutdown", stopped)
	}
	engine.mu.RLock()
	live := len(engine.runtimes)
	engine.mu.RUnlock()
	if live != 0 {
		t.Fatalf("live runtimes = %d, want 0 after shutdown", live)
	}
	if err := engine.StartCluster(t.Context(), "cluster-1"); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("start after shutdown = %v, want ErrEngineClosed", err)
	}
	if err := engine.RestartCluster(t.Context(), "cluster-1"); !errors.Is(err, ErrEngineClosed) {
		t.Fatalf("restart after shutdown = %v, want ErrEngineClosed", err)
	}
	// Shutdown is idempotent so both the signal path and a later handler can call it.
	if err := engine.Shutdown(t.Context()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
}

// TestStopClusterIsBoundedByContext pins that a node dawdling on the way out
// cannot pin the caller: the stop reports the deadline instead of blocking on
// Wait forever. The runtime stays registered, because it is still draining and
// still needs to be visible and stoppable.
func TestStopClusterIsBoundedByContext(t *testing.T) {
	repo := NewMemoryRepository()
	cluster := testCluster()
	rule := testRule("rule-1", cluster.ID)
	if _, err := repo.SaveCluster(t.Context(), cluster); err != nil {
		t.Fatalf("save cluster: %v", err)
	}
	if _, err := repo.SaveRule(t.Context(), rule); err != nil {
		t.Fatalf("save rule: %v", err)
	}
	released := make(chan struct{})
	engine := NewEngine(repo, func(ClusterConfig) streamlet.Source {
		return streamlet.NewSource("slow-stop", func(ctx context.Context, emit func(streamlet.Record) error) error {
			<-ctx.Done()
			// Simulate a connector that takes its time draining after cancellation.
			<-released
			return ctx.Err()
		})
	}, func(ClusterConfig, Rule) streamlet.Sink {
		return streamlet.NewSink("capture", func(context.Context, streamlet.Record) error { return nil })
	})
	if err := engine.StartCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	stopCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := engine.StopCluster(stopCtx, cluster.ID)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop = %v, want a deadline error", err)
	}
	// On the timeout path the runtime is still draining, so it must stay listed
	// rather than become an orphan no request can reach.
	if _, ok := engine.Snapshot(cluster.ID); !ok {
		t.Fatal("snapshot lost the runtime that is still draining after a timed-out stop")
	}
	// Once it ends, a second stop succeeds and removes it.
	close(released)
	if err := engine.StopCluster(t.Context(), cluster.ID); err != nil {
		t.Fatalf("second stop: %v", err)
	}
	if _, ok := engine.Snapshot(cluster.ID); ok {
		t.Fatal("snapshot still reports a runtime after it stopped")
	}
	if err := engine.StopCluster(t.Context(), cluster.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("third stop = %v, want ErrNotFound", err)
	}
}

// TestSnapshotRaceWithStartStop exercises the readers against the writers: the
// last-error field is written by the Wait goroutine, so reading it outside the
// lock was a race the detector flags.
func TestSnapshotRaceWithStartStop(t *testing.T) {
	engine, _ := testEngine(t)
	defer func() { _ = engine.Shutdown(context.Background()) }()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if err := engine.RestartCluster(t.Context(), "cluster-1"); err != nil && !errors.Is(err, ErrEngineClosed) {
				t.Errorf("restart: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			engine.Snapshot("cluster-1")
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if _, err := engine.RuntimeDetail(t.Context(), "cluster-1"); err != nil {
				t.Errorf("runtime detail: %v", err)
				return
			}
			if _, err := engine.Summaries(t.Context()); err != nil {
				t.Errorf("summaries: %v", err)
				return
			}
		}
	}()
	time.Sleep(150 * time.Millisecond)
	close(done)
	wg.Wait()
}
