package streamlet

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Builder struct {
	job *Job
	err error
}

func NewBuilder(name string) *Builder {
	return &Builder{job: NewJob(name)}
}

func (b *Builder) Job() *Job {
	if b == nil {
		return nil
	}
	return b.job
}

func (b *Builder) Validate() error {
	if b == nil {
		return errors.New("streamlet: builder is nil")
	}
	if b.err != nil {
		return b.err
	}
	return b.job.Validate()
}

func (b *Builder) Build() (*Job, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	return b.job, nil
}

func (b *Builder) Runtime(opts ...RuntimeOption) *Runtime {
	if b == nil {
		return NewRuntime(nil, opts...)
	}
	return NewRuntime(b.job, opts...)
}

func (b *Builder) fail(err error) {
	if b == nil || err == nil || b.err != nil {
		return
	}
	b.err = err
}

type Stream[T any] struct {
	b        *Builder
	tails    []string
	edgeOpts []EdgeOption
}

type KeyedStream[T any] struct {
	stream Stream[T]
}

func (ks KeyedStream[T]) Stream() Stream[T] {
	return ks.stream
}

func cloneStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	return append([]string(nil), values...)
}

func cloneEdgeOptions(values []EdgeOption) []EdgeOption {
	if len(values) == 0 {
		return nil
	}
	return append([]EdgeOption(nil), values...)
}

func newStream[T any](b *Builder, tails []string) Stream[T] {
	if b == nil {
		return Stream[T]{}
	}
	return Stream[T]{b: b, tails: cloneStrings(tails)}
}

func (s Stream[T]) clone() Stream[T] {
	return Stream[T]{
		b:        s.b,
		tails:    cloneStrings(s.tails),
		edgeOpts: cloneEdgeOptions(s.edgeOpts),
	}
}

func (s Stream[T]) withEdgeOptions(opts ...EdgeOption) Stream[T] {
	out := s.clone()
	out.edgeOpts = cloneEdgeOptions(opts)
	return out
}

func (s Stream[T]) Via(opts ...EdgeOption) Stream[T] {
	return s.withEdgeOptions(opts...)
}

func (s Stream[T]) Broadcast() Stream[T] {
	return s.Via(WithEdgeMode(EdgeBroadcast))
}

func (s Stream[T]) RoundRobin() Stream[T] {
	return s.Via(WithEdgeMode(EdgeRoundRobin))
}

func (s Stream[T]) HashBy(field string) Stream[T] {
	return s.Via(WithEdgeMode(EdgeHash), WithHashKey(field))
}

func (s Stream[T]) DistributedHashBy(field, service string) Stream[T] {
	return s.Via(WithEdgeMode(EdgeDistributedHash), WithHashKey(field), WithService(service))
}

func (s Stream[T]) Direct() Stream[T] {
	return s.Via(WithEdgeMode(EdgeDirect))
}

func (s Stream[T]) Process(name string, processor Processor, opts ...NodeOption) Stream[T] {
	return addStreamProcessor[T, T](s, name, processor, opts...)
}

func (s Stream[T]) Sink(name string, sink Sink, opts ...NodeOption) *Builder {
	b := s.b
	if b == nil {
		return nil
	}
	if b.err != nil {
		return b
	}
	if len(s.tails) == 0 {
		b.fail(fmt.Errorf("streamlet: stream %q has no upstream tails", name))
		return b
	}
	b.job.AddSink(name, sink, opts...)
	for _, from := range s.tails {
		b.job.Connect(from, name, s.edgeOpts...)
	}
	return b
}

func (s Stream[T]) KeyBy(name string, fn KeySelector[T], opts ...NodeOption) KeyedStream[T] {
	return KeyedStream[T]{stream: addStreamProcessor[T, T](s, name, KeyBy(name, fn), opts...)}
}

func (s Stream[T]) GroupBy(name string, fn GroupFunc, opts ...NodeOption) Stream[T] {
	return s.Process(name, GroupBy(name, fn), opts...)
}

func (s Stream[T]) Divider(name string, fn DividerFunc, opts ...NodeOption) Stream[T] {
	return s.Process(name, Divider(name, fn), opts...)
}

func (s Stream[T]) Reduce(name string, zero T, fn ReduceFunc[T], opts ...NodeOption) Stream[T] {
	return s.Process(name, ReduceValues(name, zero, fn), opts...)
}

func (s Stream[T]) Filter(name string, fn func(context.Context, T) (bool, error), opts ...NodeOption) Stream[T] {
	return Filter(s, name, fn, opts...)
}

func (s Stream[T]) FlatMap(name string, fn func(context.Context, T) ([]T, error), opts ...NodeOption) Stream[T] {
	return FlatMap(s, name, fn, opts...)
}

func (s Stream[T]) Union(name string, opts ...NodeOption) Stream[T] {
	return s.Process(name, Union(name), opts...)
}

func (s Stream[T]) TumblingWindow(name string, size, delay time.Duration, agg WindowAggregator, opts ...NodeOption) Stream[Record] {
	return addStreamProcessor[T, Record](s, name, NewTumblingWindow(name, size, delay, agg), opts...)
}

func (s Stream[T]) SlidingWindow(name string, size, slide, delay time.Duration, agg WindowAggregator, opts ...NodeOption) Stream[Record] {
	return addStreamProcessor[T, Record](s, name, NewSlidingWindow(name, size, slide, delay, agg), opts...)
}

func (s Stream[T]) CountWindow(name string, size, slide, delay time.Duration, opts ...NodeOption) Stream[Record] {
	return addStreamProcessor[T, Record](s, name, CountWindow(name, size, slide, delay), opts...)
}

func (s Stream[T]) SumIntWindow(name string, size, slide, delay time.Duration, opts ...NodeOption) Stream[Record] {
	return addStreamProcessor[T, Record](s, name, SumIntWindow(name, size, slide, delay), opts...)
}

func (s Stream[T]) ToRecord(name string, processor Processor, opts ...NodeOption) Stream[Record] {
	return addStreamProcessor[T, Record](s, name, processor, opts...)
}

func FromSource[T any](b *Builder, name string, source Source, opts ...NodeOption) Stream[T] {
	if b == nil {
		return Stream[T]{}
	}
	if b.err != nil {
		return Stream[T]{b: b}
	}
	b.job.AddSource(name, source, opts...)
	return newStream[T](b, []string{name})
}

func FromSlice[T any](b *Builder, name string, values []T, key func(T) string, opts ...NodeOption) Stream[T] {
	return FromSource[T](b, name, SliceSource(name, values, key), opts...)
}

func Map[I, O any](s Stream[I], name string, fn func(context.Context, I) (O, error), opts ...NodeOption) Stream[O] {
	return addStreamProcessor[I, O](s, name, MapValues(name, fn), opts...)
}

func Filter[T any](s Stream[T], name string, fn func(context.Context, T) (bool, error), opts ...NodeOption) Stream[T] {
	return addStreamProcessor[T, T](s, name, FilterValues(name, fn), opts...)
}

func FlatMap[T any](s Stream[T], name string, fn func(context.Context, T) ([]T, error), opts ...NodeOption) Stream[T] {
	return addStreamProcessor[T, T](s, name, FlatMapValues(name, fn), opts...)
}

func Merge[T any](name string, streams ...Stream[T]) Stream[T] {
	b := firstStreamBuilder(streams...)
	if b == nil {
		return Stream[T]{}
	}
	if b.err != nil {
		return Stream[T]{b: b}
	}
	if len(streams) == 0 {
		b.fail(errors.New("streamlet: merge requires at least one stream"))
		return Stream[T]{b: b}
	}
	for _, stream := range streams {
		if stream.b != b {
			b.fail(errors.New("streamlet: merge requires streams from the same builder"))
			return Stream[T]{b: b}
		}
	}
	b.job.AddProcessor(name, Union(name))
	for _, stream := range streams {
		for _, from := range stream.tails {
			b.job.Connect(from, name, stream.edgeOpts...)
		}
	}
	return newStream[T](b, []string{name})
}

func JoinLatestStream[L, R, O any](name string, left Stream[L], right Stream[R], fn JoinFunc[L, R, O], opts ...NodeOption) Stream[O] {
	b := left.b
	if b == nil {
		b = right.b
	}
	if b == nil {
		return Stream[O]{}
	}
	if b.err != nil {
		return Stream[O]{b: b}
	}
	if left.b != b || right.b != b {
		b.fail(errors.New("streamlet: join requires streams from the same builder"))
		return Stream[O]{b: b}
	}
	leftName := name + ".left"
	rightName := name + ".right"
	b.job.AddProcessor(leftName, NewProcessor(leftName, func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(WithJoinSide(record, JoinLeftSide))
	}), opts...)
	b.job.AddProcessor(rightName, NewProcessor(rightName, func(ctx context.Context, record Record, emit func(Record) error) error {
		return emit(WithJoinSide(record, JoinRightSide))
	}), opts...)
	b.job.AddProcessor(name, JoinLatest(name, fn))
	for _, from := range left.tails {
		b.job.Connect(from, leftName, left.edgeOpts...)
	}
	for _, from := range right.tails {
		b.job.Connect(from, rightName, right.edgeOpts...)
	}
	b.job.Connect(leftName, name)
	b.job.Connect(rightName, name)
	return newStream[O](b, []string{name})
}

func firstStreamBuilder[T any](streams ...Stream[T]) *Builder {
	for _, stream := range streams {
		if stream.b != nil {
			return stream.b
		}
	}
	return nil
}

func addStreamProcessor[I, O any](s Stream[I], name string, processor Processor, opts ...NodeOption) Stream[O] {
	b := s.b
	if b == nil {
		return Stream[O]{}
	}
	if b.err != nil {
		return Stream[O]{b: b}
	}
	if len(s.tails) == 0 {
		b.fail(fmt.Errorf("streamlet: stream %q has no upstream tails", name))
		return Stream[O]{b: b}
	}
	b.job.AddProcessor(name, processor, opts...)
	for _, from := range s.tails {
		b.job.Connect(from, name, s.edgeOpts...)
	}
	return newStream[O](b, []string{name})
}
