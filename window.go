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

// LateMetaKey marks a record the window passed on as late: it arrived after every
// window it belongs to had been triggered.
const LateMetaKey = "late"

// WithLateRecordsSideOutput makes the window emit late records instead of
// dropping them. Each one goes downstream unchanged except for
// Meta[LateMetaKey] = "true", so a later node can route or count it. Without
// this option a late record is dropped and only counted by LateRecords.
func WithLateRecordsSideOutput() WindowOption {
	return func(w *WindowProcessor) { w.sideOutputLate = true }
}

type WindowProcessor struct {
	name  string
	size  time.Duration
	slide time.Duration
	delay time.Duration
	agg   WindowAggregator
	// maxBuckets caps how many open windows are kept; see DefaultWindowMaxBuckets.
	maxBuckets int
	// sideOutputLate passes late records downstream, tagged, instead of dropping
	// them; see WithLateRecordsSideOutput.
	sideOutputLate bool
	// invalid is the configuration error, resolved once at construction: every
	// field it checks is immutable afterwards, so re-validating per record was
	// pure overhead on the hot path.
	invalid error

	shards []windowShard
}

type windowShard struct {
	mu      sync.Mutex
	buckets map[windowBucketKey]*windowStateBucket
	evicted uint64
	late    uint64
	// watermark is the highest watermark flush() has seen. A window whose trigger
	// time is not after it has been triggered and must not take further records.
	watermark time.Time
	// evictedThrough is the start of the newest window the bucket cap evicted.
	// Everything at or before it is gone, whatever the watermark says.
	evictedThrough time.Time
	// nextTrigger is the earliest trigger time among the open windows. It is a
	// lower bound — a bucket can leave without it being raised — so flush() may
	// scan a shard it could have skipped, never skip one it should have scanned.
	nextTrigger time.Time
}

// isClosed reports whether the window starting at start can no longer take
// records: a watermark has passed its trigger time, or the bucket cap already
// evicted it. Both conditions only move forward with start, so the closed
// windows are always the older ones.
func (s *windowShard) isClosed(w *WindowProcessor, start time.Time) bool {
	if !s.evictedThrough.IsZero() && !start.After(s.evictedThrough) {
		return true
	}
	return !s.watermark.IsZero() && !start.Add(w.size).Add(w.delay).After(s.watermark)
}

const defaultWindowStateShards = 64

func newWindowShards(count int) []windowShard {
	if count <= 0 {
		count = 1
	}
	shards := make([]windowShard, count)
	for i := range shards {
		shards[i].buckets = make(map[windowBucketKey]*windowStateBucket)
	}
	return shards
}

func (w *WindowProcessor) shardForKey(key string) *windowShard {
	if len(w.shards) == 0 {
		w.shards = newWindowShards(1)
	}
	idx := int(hashString(key) % uint64(len(w.shards)))
	return &w.shards[idx]
}

func (w *WindowProcessor) maxBucketsPerShard() int {
	if w.maxBuckets <= 0 {
		return 0
	}
	shards := len(w.shards)
	if shards <= 1 {
		return w.maxBuckets
	}
	cap := w.maxBuckets / shards
	if w.maxBuckets%shards != 0 {
		cap++
	}
	if cap < 1 {
		return 1
	}
	return cap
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
		shards:     newWindowShards(defaultWindowStateShards),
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
	// A slide larger than the size leaves gaps no record falls into, so every
	// record would be dropped without ever reaching a bucket.
	if w.slide > w.size {
		return fmt.Errorf("window %q has slide %s larger than size %s", w.name, w.slide, w.size)
	}
	return nil
}

func (w *WindowProcessor) Process(ctx context.Context, record Record, emit func(Record) error) error {
	if w.invalid != nil {
		return w.invalid
	}

	switch record.Kind {
	case KindData:
		ready, late := w.add(record)
		if late {
			if w.sideOutputLate {
				return emit(WithMeta(record, LateMetaKey, "true"))
			}
			return nil
		}
		// Trigger early only when the bucket cap is reached, so a pipeline with
		// healthy watermarks behaves exactly as before.
		return w.emitStates(ctx, ready, emit)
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
	states := make([]WindowState, 0)
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		for _, bucket := range shard.buckets {
			states = append(states, bucket.snapshot())
		}
		shard.mu.Unlock()
	}
	sortWindowStates(states)
	return states
}

// EvictedWindows reports how many windows were triggered early because the bucket
// cap was reached. A non-zero count means the input is missing watermarks or the
// cap is too low for its key cardinality.
func (w *WindowProcessor) EvictedWindows() uint64 {
	var total uint64
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		total += shard.evicted
		shard.mu.Unlock()
	}
	return total
}

// LateRecords reports how many records arrived after every window they belong to
// had been triggered, by a watermark or by the bucket cap. They are dropped
// unless WithLateRecordsSideOutput is set. A non-zero count means the source is
// behind the watermark it reports, or the allowed delay is too small for it.
func (w *WindowProcessor) LateRecords() uint64 {
	var total uint64
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		total += shard.late
		shard.mu.Unlock()
	}
	return total
}

// FlushTo implements EndOfInputFlusher. When the input ends without a watermark
// that covers them — a source that never emits one, or a graceful stop — the
// windows still open are triggered here, so their aggregates reach the sink
// instead of dying in memory.
func (w *WindowProcessor) FlushTo(ctx context.Context, emit func(Record) error) error {
	if w.invalid != nil {
		return w.invalid
	}
	ready := make([]WindowState, 0)
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		for id, bucket := range shard.buckets {
			ready = append(ready, bucket.take())
			delete(shard.buckets, id)
		}
		shard.nextTrigger = time.Time{}
		shard.mu.Unlock()
	}
	return w.emitStates(ctx, ready, emit)
}

// add files the record into every window that is still open and reports whether
// it was late, meaning none of them was. A late record must not recreate a
// window that was already triggered: the same window would then be aggregated a
// second time, this time holding only the late record.
func (w *WindowProcessor) add(record Record) ([]WindowState, bool) {
	ts := record.Timestamp
	if ts.IsZero() {
		ts = time.Now()
		record.Timestamp = ts
	}
	key := record.Key
	if key == "" {
		key = "__default__"
	}

	shard := w.shardForKey(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.isClosed(w, ts.Truncate(w.slide)) {
		shard.late++
		return nil, true
	}

	// One clone for the whole record, shared by every window it lands in. Cloning
	// per bucket copied the Meta map size/slide times for the same record; the
	// buckets only ever read it.
	stored := record.Clone()
	// Walk the window starts directly instead of building and sorting a slice per
	// record: they come out in descending order and the bucket map does not care.
	for start := ts.Truncate(w.slide); start.Add(w.size).After(ts); start = start.Add(-w.slide) {
		if shard.isClosed(w, start) {
			continue
		}
		id := windowBucketKey{key: key, start: start.UnixNano()}
		bucket := shard.buckets[id]
		if bucket == nil {
			bucket = &windowStateBucket{key: key, start: start, end: start.Add(w.size)}
			shard.buckets[id] = bucket
			if trigger := bucket.end.Add(w.delay); shard.nextTrigger.IsZero() || trigger.Before(shard.nextTrigger) {
				shard.nextTrigger = trigger
			}
		}
		bucket.records = append(bucket.records, stored)
	}
	return w.evictOverflowLocked(shard), false
}

// evictOverflowLocked releases the oldest windows once the cap is exceeded. It
// trims to a slack below the cap rather than exactly to it, so the O(n log n)
// selection is amortised over many records instead of running on every one past
// the limit.
func (w *WindowProcessor) evictOverflowLocked(shard *windowShard) []WindowState {
	cap := w.maxBucketsPerShard()
	if cap <= 0 || len(shard.buckets) <= cap {
		return nil
	}
	target := cap - cap/16
	if target < 1 {
		target = 1
	}
	ordered := make([]windowBucketKey, 0, len(shard.buckets))
	for id := range shard.buckets {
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
	evicted := ordered[:len(ordered)-target]
	if newest := time.Unix(0, evicted[len(evicted)-1].start); newest.After(shard.evictedThrough) {
		shard.evictedThrough = newest
	}
	ready := make([]WindowState, 0, len(evicted))
	for _, id := range evicted {
		ready = append(ready, shard.buckets[id].take())
		delete(shard.buckets, id)
		shard.evicted++
	}
	return ready
}

func (w *WindowProcessor) flush(ctx context.Context, watermark time.Time, emit func(Record) error) error {
	if watermark.IsZero() {
		watermark = time.Now()
	}

	ready := make([]WindowState, 0)
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		if watermark.After(shard.watermark) {
			shard.watermark = watermark
		}
		// No window in this shard triggers before nextTrigger, so a watermark
		// below it closes nothing and the scan can be skipped. This is what makes
		// a watermark cheap when thousands of windows are open.
		if !shard.nextTrigger.IsZero() && shard.nextTrigger.After(watermark) {
			shard.mu.Unlock()
			continue
		}
		next := time.Time{}
		for key, bucket := range shard.buckets {
			triggerAt := bucket.end.Add(w.delay)
			if !triggerAt.After(watermark) {
				ready = append(ready, bucket.take())
				delete(shard.buckets, key)
				continue
			}
			if next.IsZero() || triggerAt.Before(next) {
				next = triggerAt
			}
		}
		shard.nextTrigger = next
		shard.mu.Unlock()
	}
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
