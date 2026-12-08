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
	state := newLatestJoinState[L, R](defaultLatestJoinStateShards)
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
		shard := state.shard(record.Key)
		shard.mu.Lock()
		switch side {
		case leftSide:
			left = record.Clone()
			shard.left[record.Key] = left
			right, ready = shard.right[record.Key]
		case rightSide:
			right = record.Clone()
			shard.right[record.Key] = right
			left, ready = shard.left[record.Key]
		default:
			shard.mu.Unlock()
			return nil
		}
		shard.mu.Unlock()
		if !ready {
			return nil
		}

		leftValue, err := typedValue[L](name, left)
		if err != nil {
			return err
		}
		rightValue, err := typedValue[R](name, right)
		if err != nil {
			return err
		}
		value, err := fn(ctx, record.Key, leftValue, rightValue)
		if err != nil {
			return err
		}
		return emit(DataAt(record.Key, value, maxTimestamp(left.Timestamp, right.Timestamp)))
	})
}

type latestJoinShard struct {
	mu    sync.Mutex
	left  map[string]Record
	right map[string]Record
}

type latestJoinState[L, R any] struct {
	shards []latestJoinShard
}

const defaultLatestJoinStateShards = 64

func newLatestJoinState[L, R any](count int) *latestJoinState[L, R] {
	if count <= 0 {
		count = 1
	}
	state := &latestJoinState[L, R]{shards: make([]latestJoinShard, count)}
	for i := range state.shards {
		state.shards[i].left = make(map[string]Record)
		state.shards[i].right = make(map[string]Record)
	}
	return state
}

func (s *latestJoinState[L, R]) shard(key string) *latestJoinShard {
	if len(s.shards) == 0 {
		s.shards = newLatestJoinState[L, R](1).shards
	}
	idx := int(hashString(key) % uint64(len(s.shards)))
	return &s.shards[idx]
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
