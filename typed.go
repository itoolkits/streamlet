package streamlet

import "context"

type TypedCollector[T any] struct {
	emit func(Record) error
}

func NewTypedCollector[T any](emit func(Record) error) TypedCollector[T] {
	return TypedCollector[T]{emit: emit}
}

func (c TypedCollector[T]) Emit(value T) error {
	return c.emit(Data("", value))
}

func (c TypedCollector[T]) EmitKeyed(key string, value T) error {
	return c.emit(Data(key, value))
}

func TypedMap[I, O any](name string, fn func(context.Context, I) (O, error)) Processor {
	return MapValues(name, fn)
}

func TypedFilter[T any](name string, fn func(context.Context, T) (bool, error)) Processor {
	return FilterValues(name, fn)
}

func TypedFlatMap[T any](name string, fn func(context.Context, T) ([]T, error)) Processor {
	return FlatMapValues(name, fn)
}
