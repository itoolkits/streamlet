package streamlet

import (
	"context"
	"sync"
	"time"
)

const (
	JoinSideMetaKey = "join.side"
	JoinLeftSide    = "left"
	JoinRightSide   = "right"
)

func WithJoinSide(record Record, side string) Record {
	return WithMeta(record, JoinSideMetaKey, side)
}

type JoinFunc[L, R, O any] func(ctx context.Context, key string, left L, right R) (O, error)

func JoinLatest[L, R, O any](name string, fn JoinFunc[L, R, O]) Processor {
	return JoinLatestSides(name, JoinLeftSide, JoinRightSide, fn)
}

func JoinLatestSides[L, R, O any](name, leftSide, rightSide string, fn JoinFunc[L, R, O]) Processor {
	state := &latestJoinState[L, R]{left: make(map[string]Record), right: make(map[string]Record)}
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		if record.Meta == nil {
			return nil
		}
		side := record.Meta[JoinSideMetaKey]
		if side == "" {
			return nil
		}
		if record.Key == "" {
			return nil
		}

		var left Record
		var right Record
		var ready bool
		state.mu.Lock()
		switch side {
		case leftSide:
			state.left[record.Key] = record.Clone()
			left = state.left[record.Key]
			right, ready = state.right[record.Key]
		case rightSide:
			state.right[record.Key] = record.Clone()
			right = state.right[record.Key]
			left, ready = state.left[record.Key]
		default:
			state.mu.Unlock()
			return nil
		}
		state.mu.Unlock()
		if !ready {
			return nil
		}

		leftValue, ok := left.Value.(L)
		if !ok {
			return nil
		}
		rightValue, ok := right.Value.(R)
		if !ok {
			return nil
		}
		value, err := fn(ctx, record.Key, leftValue, rightValue)
		if err != nil {
			return err
		}
		return emit(DataAt(record.Key, value, maxTimestamp(left.Timestamp, right.Timestamp)))
	})
}

type latestJoinState[L, R any] struct {
	mu    sync.Mutex
	left  map[string]Record
	right map[string]Record
}

func maxTimestamp(left, right time.Time) time.Time {
	if left.IsZero() {
		return right
	}
	if right.IsZero() {
		return left
	}
	if right.After(left) {
		return right
	}
	return left
}
