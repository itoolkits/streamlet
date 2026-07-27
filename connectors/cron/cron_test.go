package cron

import (
	"context"
	"errors"
	"testing"
	"time"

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
