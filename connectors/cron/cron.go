package cron

import (
	"context"
	"errors"
	"fmt"

	robfig "github.com/robfig/cron/v3"

	streamlet "github.com/itoolkits/streamlet"
)

type Worker[T any] interface {
	Job() T
}

type WorkerFunc[T any] func() T

func (fn WorkerFunc[T]) Job() T {
	return fn()
}

type SourceConfig[T any] struct {
	Spec          string
	Interval      string
	Cron          *robfig.Cron
	WorkerBuilder func() []Worker[T]
	Key           func(T) string
	Record        func(T) (streamlet.Record, error)
	// OnScheduled, when set, receives the entry ID the schedule was registered
	// under. The source removes the entry itself when it stops; this is for a
	// caller that shares Cron and wants to know which entry is the source's.
	OnScheduled func(entryID robfig.EntryID)
}

func NewSource[T any](name string, cfg *SourceConfig[T]) streamlet.Source {
	if cfg == nil {
		cfg = &SourceConfig[T]{}
	}
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		workers, err := buildWorkers(cfg.WorkerBuilder)
		if err != nil {
			return err
		}
		spec := cfg.Spec
		if spec == "" {
			spec = cfg.Interval
		}
		if spec == "" {
			spec = "@every 1s"
		}

		c := cfg.Cron
		if c == nil {
			c = robfig.New(robfig.WithSeconds(), robfig.WithChain(robfig.SkipIfStillRunning(robfig.DefaultLogger)))
		}
		errCh := make(chan error, 1)
		job := robfig.FuncJob(func() {
			for _, worker := range workers {
				value := worker.Job()
				record, err := toRecord(value, cfg.Key, cfg.Record)
				if err != nil {
					trySendError(errCh, err)
					return
				}
				if err := emit(record); err != nil {
					trySendError(errCh, err)
					return
				}
			}
		})
		// A worker that panics runs on a cron goroutine, where an unrecovered
		// panic takes the whole process down. Recover is applied here rather than
		// in the Cron's chain so it also covers a caller-supplied Cron.
		entryID, err := c.AddJob(spec, robfig.NewChain(robfig.Recover(robfig.DefaultLogger)).Then(job))
		if err != nil {
			return err
		}
		if cfg.OnScheduled != nil {
			cfg.OnScheduled(entryID)
		}

		c.Start()
		defer func() {
			stopCtx := c.Stop()
			<-stopCtx.Done()
			// The entry has to go: a caller-supplied Cron outlives this source, and
			// an entry left behind would keep calling emit on a pipeline that is
			// already gone.
			c.Remove(entryID)
		}()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errCh:
			return err
		}
	})
}

func buildWorkers[T any](builder func() []Worker[T]) ([]Worker[T], error) {
	if builder == nil {
		return nil, errors.New("streamlet cron: WorkerBuilder is required")
	}
	workers := builder()
	if len(workers) == 0 {
		return nil, errors.New("streamlet cron: WorkerBuilder returned no workers")
	}
	for i, worker := range workers {
		if worker == nil {
			return nil, fmt.Errorf("streamlet cron: worker %d is nil", i)
		}
	}
	return workers, nil
}

func toRecord[T any](value T, key func(T) string, convert func(T) (streamlet.Record, error)) (streamlet.Record, error) {
	if convert != nil {
		return convert(value)
	}
	recordKey := ""
	if key != nil {
		recordKey = key(value)
	}
	return streamlet.Data(recordKey, value), nil
}

func trySendError(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}
