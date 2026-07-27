package streamlet

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

type WindowState struct {
	Key     string    `json:"key"`
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`
	Records []Record  `json:"records"`
}

type WindowAggregator func(ctx context.Context, state WindowState) (Record, error)

type WindowProcessor struct {
	name  string
	size  time.Duration
	slide time.Duration
	delay time.Duration
	agg   WindowAggregator

	mu      sync.Mutex
	buckets map[string]*windowStateBucket
}

type windowStateBucket struct {
	key     string
	start   time.Time
	end     time.Time
	records []Record
}

func NewSlidingWindow(name string, size, slide, delay time.Duration, agg WindowAggregator) Processor {
	if slide <= 0 {
		slide = size
	}
	return &WindowProcessor{name: name, size: size, slide: slide, delay: delay, agg: agg, buckets: make(map[string]*windowStateBucket)}
}

func NewTumblingWindow(name string, size, delay time.Duration, agg WindowAggregator) Processor {
	return NewSlidingWindow(name, size, size, delay, agg)
}

func CountWindow(name string, size, slide, delay time.Duration) Processor {
	return NewSlidingWindow(name, size, slide, delay, func(ctx context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	})
}

func SumIntWindow(name string, size, slide, delay time.Duration) Processor {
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
	})
}

func (w *WindowProcessor) Name() string { return w.name }

func (w *WindowProcessor) Validate() error {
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
	if err := w.Validate(); err != nil {
		return err
	}

	switch record.Kind {
	case KindData:
		w.add(record)
		return nil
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

func (w *WindowProcessor) add(record Record) {
	ts := record.Timestamp
	if ts.IsZero() {
		ts = time.Now()
		record.Timestamp = ts
	}
	key := record.Key
	if key == "" {
		key = "__default__"
	}

	starts := w.windowStarts(ts)
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, start := range starts {
		bucketKey := windowBucketKey(key, start)
		bucket := w.buckets[bucketKey]
		if bucket == nil {
			bucket = &windowStateBucket{key: key, start: start, end: start.Add(w.size)}
			w.buckets[bucketKey] = bucket
		}
		bucket.records = append(bucket.records, record.Clone())
	}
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
			ready = append(ready, bucket.snapshot())
			delete(w.buckets, key)
		}
	}
	w.mu.Unlock()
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

func (w *WindowProcessor) windowStarts(ts time.Time) []time.Time {
	latest := ts.Truncate(w.slide)
	starts := make([]time.Time, 0, int(w.size/w.slide)+1)
	for start := latest; !start.Add(w.size).Before(ts) && !start.After(ts); start = start.Add(-w.slide) {
		if !ts.Before(start) && ts.Before(start.Add(w.size)) {
			starts = append(starts, start)
		}
		if latest.Sub(start) > w.size+w.slide {
			break
		}
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i].Before(starts[j]) })
	return starts
}

func (b *windowStateBucket) snapshot() WindowState {
	records := make([]Record, len(b.records))
	for i, record := range b.records {
		records[i] = record.Clone()
	}
	return WindowState{Key: b.key, Start: b.start, End: b.end, Records: records}
}

func sortWindowStates(states []WindowState) {
	sort.Slice(states, func(i, j int) bool {
		if states[i].End.Equal(states[j].End) {
			return states[i].Key < states[j].Key
		}
		return states[i].End.Before(states[j].End)
	})
}

func windowBucketKey(key string, start time.Time) string {
	return fmt.Sprintf("%s/%d", key, start.UnixNano())
}
