package streamlet

import (
	"context"
	"sort"
	"sync"
)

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
		value, ok := record.Value.(T)
		if !ok {
			return nil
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

func ReduceValues[T any](name string, zero T, fn ReduceFunc[T]) Processor {
	var mu sync.Mutex
	state := make(map[string]T)
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, ok := record.Value.(T)
		if !ok {
			return nil
		}
		key := record.Key
		mu.Lock()
		current, ok := state[key]
		if !ok {
			current = zero
		}
		next := fn(current, value)
		state[key] = next
		mu.Unlock()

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
