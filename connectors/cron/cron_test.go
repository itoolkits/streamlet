package cron

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	robfig "github.com/robfig/cron/v3"

	streamlet "github.com/itoolkits/streamlet"
)

func TestSourceEmitsWorkerRecords(t *testing.T) {
	source := NewSource("cron-source", &SourceConfig[int]{
		Spec: "@every 100ms",
		WorkerBuilder: func() []Worker[int] {
			return []Worker[int]{WorkerFunc[int](func() int { return 42 })}
		},
		Key: func(value int) string { return "answer" },
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	select {
	case record := <-records:
		if got, want := record.Key, "answer"; got != want {
			t.Fatalf("key = %q, want %q", got, want)
		}
		if got, want := record.Value, 42; got != want {
			t.Fatalf("value = %v, want %v", got, want)
		}
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for cron record")
	}

	cancel()
	select {
	case err := <-errs:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("source returned: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("source did not stop")
	}
}

func TestSourceRequiresWorkers(t *testing.T) {
	source := NewSource("cron-source", &SourceConfig[int]{Spec: "@every 100ms"})
	err := source.Run(context.Background(), func(record streamlet.Record) error { return nil })
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestSourceRemovesEntryOnStop pins C-17: the entry the source registered must
// not outlive it, or a shared Cron keeps firing a job whose pipeline is gone.
func TestSourceRemovesEntryOnStop(t *testing.T) {
	shared := robfig.New(robfig.WithSeconds())
	var scheduled robfig.EntryID
	source := NewSource("cron-source", &SourceConfig[int]{
		Spec: "@every 100ms",
		Cron: shared,
		WorkerBuilder: func() []Worker[int] {
			return []Worker[int]{WorkerFunc[int](func() int { return 42 })}
		},
		OnScheduled: func(entryID robfig.EntryID) { scheduled = entryID },
	})

	ctx, cancel := context.WithCancel(context.Background())
	records := make(chan streamlet.Record, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	select {
	case <-records:
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cron record")
	}
	if scheduled == 0 {
		t.Fatal("OnScheduled never received an entry ID")
	}
	if len(shared.Entries()) != 1 {
		t.Fatalf("entries while running = %d, want 1", len(shared.Entries()))
	}

	cancel()
	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("source returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("source did not stop")
	}
	if entries := shared.Entries(); len(entries) != 0 {
		t.Fatalf("entries after stop = %+v, want none", entries)
	}
}

// TestSourceSurvivesWorkerPanic pins the other half of C-17: a panicking worker
// runs on a cron goroutine, so without Recover it would take the process down.
func TestSourceSurvivesWorkerPanic(t *testing.T) {
	var calls atomic.Int64
	// robfig floors "@every" at one second, so the second tick — the one that has
	// to survive the first call's panic — is about a second away.
	source := NewSource("cron-source", &SourceConfig[int]{
		Spec: "@every 50ms",
		WorkerBuilder: func() []Worker[int] {
			return []Worker[int]{WorkerFunc[int](func() int {
				if calls.Add(1) == 1 {
					panic("worker exploded")
				}
				return 42
			})}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	select {
	case record := <-records:
		if got, want := record.Value, 42; got != want {
			t.Fatalf("value = %v, want %v", got, want)
		}
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the schedule stopped after the panic")
	}
}
