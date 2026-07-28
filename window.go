package streamlet

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

type WindowState struct {
	Key     string    `json:"key"`
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`
	Records []Record  `json:"records"`
}

// WindowAggregator turns one closed window into one output record. The records in
// state are shared with the other windows the same input landed in, so an
// aggregator must read them rather than mutate them in place.
type WindowAggregator func(ctx context.Context, state WindowState) (Record, error)

// DefaultWindowMaxBuckets bounds how many open windows one processor keeps. A
// window is only released by a watermark, so a source that emits none — a Kafka
// topic with no event-time extractor, a socket that just stops — used to grow
// w.buckets without limit until the process died. Reaching the cap triggers the
// oldest windows early instead, which loses completeness rather than the process.
const DefaultWindowMaxBuckets = 100_000

type WindowOption func(*WindowProcessor)

// WithMaxWindowBuckets overrides DefaultWindowMaxBuckets. Zero or negative means
// no limit, which is only safe when watermarks are guaranteed to arrive.
func WithMaxWindowBuckets(max int) WindowOption {
	return func(w *WindowProcessor) { w.maxBuckets = max }
}

type WindowProcessor struct {
	name  string
	size  time.Duration
	slide time.Duration
	delay time.Duration
	agg   WindowAggregator
	// maxBuckets caps how many open windows are kept; see DefaultWindowMaxBuckets.
	maxBuckets int
	// invalid is the configuration error, resolved once at construction: every
	// field it checks is immutable afterwards, so re-validating per record was
	// pure overhead on the hot path.
	invalid error

	mu      sync.Mutex
	buckets map[windowBucketKey]*windowStateBucket
	evicted uint64
}

// windowBucketKey identifies one open window. It used to be a fmt.Sprintf of the
// key and the start, which allocated a string per record per window the record
// belongs to; a comparable struct hashes the same fields without the formatting.
type windowBucketKey struct {
	key   string
	start int64
}

type windowStateBucket struct {
	key     string
	start   time.Time
	end     time.Time
	records []Record
}

func NewSlidingWindow(name string, size, slide, delay time.Duration, agg WindowAggregator, opts ...WindowOption) Processor {
	if slide <= 0 {
		slide = size
	}
	w := &WindowProcessor{
		name:       name,
		size:       size,
		slide:      slide,
		delay:      delay,
		agg:        agg,
		maxBuckets: DefaultWindowMaxBuckets,
		buckets:    make(map[windowBucketKey]*windowStateBucket),
	}
	for _, opt := range opts {
		opt(w)
	}
	w.invalid = w.validate()
	return w
}

func NewTumblingWindow(name string, size, delay time.Duration, agg WindowAggregator, opts ...WindowOption) Processor {
	return NewSlidingWindow(name, size, size, delay, agg, opts...)
}

func CountWindow(name string, size, slide, delay time.Duration, opts ...WindowOption) Processor {
	return NewSlidingWindow(name, size, slide, delay, func(ctx context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, opts...)
}

func SumIntWindow(name string, size, slide, delay time.Duration, opts ...WindowOption) Processor {
	return NewSlidingWindow(name, size, slide, delay, func(ctx context.Context, state WindowState) (Record, error) {
		sum := 0
		for _, record := range state.Records {
			value, ok := record.Value.(int)
			if !ok {
				continue
			}
			sum += value
		}
		return DataAt(state.Key, sum, state.End), nil
	}, opts...)
}

func (w *WindowProcessor) Name() string { return w.name }

func (w *WindowProcessor) Validate() error { return w.invalid }

func (w *WindowProcessor) validate() error {
	if w.agg == nil {
		return fmt.Errorf("window %q missing aggregator", w.name)
	}
	if w.size <= 0 {
		return fmt.Errorf("window %q invalid size", w.name)
	}
	if w.slide <= 0 {
		return fmt.Errorf("window %q invalid slide", w.name)
	}
	return nil
}

func (w *WindowProcessor) Process(ctx context.Context, record Record, emit func(Record) error) error {
	if w.invalid != nil {
		return w.invalid
	}

	switch record.Kind {
	case KindData:
		// Trigger early only when the bucket cap is reached, so a pipeline with
		// healthy watermarks behaves exactly as before.
		return w.emitStates(ctx, w.add(record), emit)
	case KindWatermark:
		if err := w.flush(ctx, record.Timestamp, emit); err != nil {
			return err
		}
		return emit(record)
	default:
		return emit(record)
	}
}

func (w *WindowProcessor) Snapshot() []WindowState {
	w.mu.Lock()
	defer w.mu.Unlock()
	states := make([]WindowState, 0, len(w.buckets))
	for _, bucket := range w.buckets {
		states = append(states, bucket.snapshot())
	}
	sortWindowStates(states)
	return states
}

// EvictedWindows reports how many windows were triggered early because the bucket
// cap was reached. A non-zero count means the input is missing watermarks or the
// cap is too low for its key cardinality.
func (w *WindowProcessor) EvictedWindows() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.evicted
}

func (w *WindowProcessor) add(record Record) []WindowState {
	ts := record.Timestamp
	if ts.IsZero() {
		ts = time.Now()
		record.Timestamp = ts
	}
	key := record.Key
	if key == "" {
		key = "__default__"
	}

	// One clone for the whole record, shared by every window it lands in. Cloning
	// per bucket copied the Meta map size/slide times for the same record; the
	// buckets only ever read it.
	stored := record.Clone()
	w.mu.Lock()
	defer w.mu.Unlock()
	// Walk the window starts directly instead of building and sorting a slice per
	// record: they come out in descending order and the bucket map does not care.
	for start := ts.Truncate(w.slide); start.Add(w.size).After(ts); start = start.Add(-w.slide) {
		id := windowBucketKey{key: key, start: start.UnixNano()}
		bucket := w.buckets[id]
		if bucket == nil {
			bucket = &windowStateBucket{key: key, start: start, end: start.Add(w.size)}
			w.buckets[id] = bucket
		}
		bucket.records = append(bucket.records, stored)
	}
	return w.evictOverflowLocked()
}

// evictOverflowLocked releases the oldest windows once the cap is exceeded. It
// trims to a slack below the cap rather than exactly to it, so the O(n log n)
// selection is amortised over many records instead of running on every one past
// the limit.
func (w *WindowProcessor) evictOverflowLocked() []WindowState {
	if w.maxBuckets <= 0 || len(w.buckets) <= w.maxBuckets {
		return nil
	}
	target := w.maxBuckets - w.maxBuckets/16
	if target < 1 {
		target = 1
	}
	ordered := make([]windowBucketKey, 0, len(w.buckets))
	for id := range w.buckets {
		ordered = append(ordered, id)
	}
	slices.SortFunc(ordered, func(a, b windowBucketKey) int {
		if a.start != b.start {
			if a.start < b.start {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.key, b.key)
	})
	ready := make([]WindowState, 0, len(ordered)-target)
	for _, id := range ordered[:len(ordered)-target] {
		ready = append(ready, w.buckets[id].take())
		delete(w.buckets, id)
		w.evicted++
	}
	return ready
}

func (w *WindowProcessor) flush(ctx context.Context, watermark time.Time, emit func(Record) error) error {
	if watermark.IsZero() {
		watermark = time.Now()
	}

	ready := make([]WindowState, 0)
	w.mu.Lock()
	for key, bucket := range w.buckets {
		triggerAt := bucket.end.Add(w.delay)
		if !triggerAt.After(watermark) {
			ready = append(ready, bucket.take())
			delete(w.buckets, key)
		}
	}
	w.mu.Unlock()
	return w.emitStates(ctx, ready, emit)
}

func (w *WindowProcessor) emitStates(ctx context.Context, ready []WindowState, emit func(Record) error) error {
	if len(ready) == 0 {
		return nil
	}
	sortWindowStates(ready)
	for _, state := range ready {
		out, err := w.agg(ctx, state)
		if err != nil {
			return err
		}
		if out.Kind == 0 {
			out.Kind = KindData
		}
		if out.Key == "" {
			out.Key = state.Key
		}
		if out.Timestamp.IsZero() {
			out.Timestamp = state.End
		}
		if err := emit(out); err != nil {
			return err
		}
	}
	return nil
}

// take hands the bucket's records to the caller. Only safe when the bucket is
// being removed, which is the case for both trigger paths.
func (b *windowStateBucket) take() WindowState {
	return WindowState{Key: b.key, Start: b.start, End: b.end, Records: b.records}
}

// snapshot copies the record slice so a reader cannot append into the live
// bucket. The records themselves are shared: add() already cloned them and
// nothing mutates them afterwards.
func (b *windowStateBucket) snapshot() WindowState {
	records := make([]Record, len(b.records))
	copy(records, b.records)
	return WindowState{Key: b.key, Start: b.start, End: b.end, Records: records}
}

func sortWindowStates(states []WindowState) {
	slices.SortFunc(states, func(a, b WindowState) int {
		if a.End.Equal(b.End) {
			return cmp.Compare(a.Key, b.Key)
		}
		if a.End.Before(b.End) {
			return -1
		}
		return 1
	})
}
