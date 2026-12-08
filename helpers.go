package streamlet

import "context"

type sourceFunc struct {
	name string
	fn   func(context.Context, func(Record) error) error
}

func (s sourceFunc) Name() string { return s.name }

func (s sourceFunc) Run(ctx context.Context, emit func(Record) error) error {
	return s.fn(ctx, emit)
}

func NewSource(name string, fn func(context.Context, func(Record) error) error) Source {
	return sourceFunc{name: name, fn: fn}
}

type processorFunc struct {
	name string
	fn   func(context.Context, Record, func(Record) error) error
}

func (p processorFunc) Name() string { return p.name }

func (p processorFunc) Process(ctx context.Context, record Record, emit func(Record) error) error {
	return p.fn(ctx, record, emit)
}

func NewProcessor(name string, fn func(context.Context, Record, func(Record) error) error) Processor {
	return processorFunc{name: name, fn: fn}
}

type sinkFunc struct {
	name string
	fn   func(context.Context, Record) error
}

func (s sinkFunc) Name() string { return s.name }

func (s sinkFunc) Consume(ctx context.Context, record Record) error {
	return s.fn(ctx, record)
}

func NewSink(name string, fn func(context.Context, Record) error) Sink {
	return sinkFunc{name: name, fn: fn}
}

func MapValues[I, O any](name string, fn func(context.Context, I) (O, error)) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, err := typedValue[I](name, record)
		if err != nil {
			return err
		}
		mapped, err := fn(ctx, value)
		if err != nil {
			return err
		}
		out := record.Clone()
		out.Value = mapped
		return emit(out)
	})
}

func FilterValues[T any](name string, fn func(context.Context, T) (bool, error)) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, err := typedValue[T](name, record)
		if err != nil {
			return err
		}
		keep, err := fn(ctx, value)
		if err != nil {
			return err
		}
		if !keep {
			return nil
		}
		return emit(record)
	})
}

func FlatMapValues[T any](name string, fn func(context.Context, T) ([]T, error)) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		if record.Kind != KindData {
			return emit(record)
		}
		value, err := typedValue[T](name, record)
		if err != nil {
			return err
		}
		values, err := fn(ctx, value)
		if err != nil {
			return err
		}
		for _, item := range values {
			out := record.Clone()
			out.Value = item
			if err := emit(out); err != nil {
				return err
			}
		}
		return nil
	})
}

func Passthrough(name string) Processor {
	return NewProcessor(name, func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(record)
	})
}

func NewChannelSource(name string, ch <-chan Record) Source {
	return NewSource(name, func(ctx context.Context, emit func(Record) error) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case record, ok := <-ch:
				if !ok {
					return nil
				}
				if err := emit(record); err != nil {
					return err
				}
			}
		}
	})
}

func NewDiscardSink(name string) Sink {
	return NewSink(name, func(context.Context, Record) error { return nil })
}
