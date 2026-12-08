package streamlet

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync"
)

// typedValue asserts a record's value to the type a generic operator was built
// for. A mismatch is an error, not a silent drop: a schema change upstream used
// to make records vanish without a trace while the pipeline kept reporting
// healthy.
func typedValue[T any](name string, record Record) (T, error) {
	value, ok := record.Value.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("streamlet: processor %q got %T for key %q, want %s",
			name, record.Value, record.Key, reflect.TypeOf((*T)(nil)).Elem())
	}
	return value, nil
}

type KV[K, V any] struct {
	K K `json:"key"`
	V V `json:"value"`
}

type DividerFunc func(Record) []string

func Divider(name string, fn DividerFunc) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		targets := fn(record)
		if len(targets) == 0 {
			return nil
		}
		return emit(RouteTo(record, targets...))
	})
}

type GroupFunc func(any) string

func GroupBy(name string, fn GroupFunc) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		group := fn(record.Value)
		clone := record.Clone()
		clone.Key = group
		return emit(clone)
	})
}

type KeySelector[T any] func(T) string

func KeyBy[T any](name string, fn KeySelector[T]) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, err := typedValue[T](name, record)
		if err != nil {
			return err
		}
		clone := record.Clone()
		clone.Key = fn(value)
		return emit(clone)
	})
}

func Union(name string) Processor {
	return Passthrough(name)
}

type ReduceFunc[T any] func(current, next T) T

type reduceShard[T any] struct {
	mu     sync.Mutex
	values map[string]T
}

type reduceState[T any] struct {
	shards []reduceShard[T]
}

func newReduceState[T any](count int) *reduceState[T] {
	if count <= 0 {
		count = 1
	}
	state := &reduceState[T]{shards: make([]reduceShard[T], count)}
	for i := range state.shards {
		state.shards[i].values = make(map[string]T)
	}
	return state
}

func (s *reduceState[T]) shard(key string) *reduceShard[T] {
	if len(s.shards) == 0 {
		s.shards = newReduceState[T](1).shards
	}
	idx := int(hashString(key) % uint64(len(s.shards)))
	return &s.shards[idx]
}

func ReduceValues[T any](name string, zero T, fn ReduceFunc[T]) Processor {
	state := newReduceState[T](64)
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, err := typedValue[T](name, record)
		if err != nil {
			return err
		}
		key := record.Key
		shard := state.shard(key)
		shard.mu.Lock()
		current, ok := shard.values[key]
		if !ok {
			current = zero
		}
		next := fn(current, value)
		shard.values[key] = next
		shard.mu.Unlock()

		out := record.Clone()
		out.Value = next
		return emit(out)
	})
}

func SortGroupKeys(records []Record) []string {
	keys := make([]string, 0, len(records))
	for _, record := range records {
		if record.Key != "" {
			keys = append(keys, record.Key)
		}
	}
	sort.Strings(keys)
	return keys
}
