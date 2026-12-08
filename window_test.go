package streamlet

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func collectRecords(out *[]Record) func(Record) error {
	return func(record Record) error {
		*out = append(*out, record.Clone())
		return nil
	}
}

func windowBuckets(w *WindowProcessor) []*windowStateBucket {
	buckets := make([]*windowStateBucket, 0)
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		for _, bucket := range shard.buckets {
			buckets = append(buckets, bucket)
		}
		shard.mu.Unlock()
	}
	return buckets
}

// TestWindowStartsMatchTheSortedSliceVersion pins the walk that replaced the
// per-record windowStarts slice: for every offset inside a slide, a record must
// land in exactly the same set of windows as before.
func TestWindowStartsMatchTheSortedSliceVersion(t *testing.T) {
	for _, geometry := range []struct{ size, slide time.Duration }{
		{10 * time.Second, 10 * time.Second},
		{10 * time.Second, 5 * time.Second},
		{9 * time.Second, 2 * time.Second},
		{time.Minute, time.Second},
	} {
		name := fmt.Sprintf("size=%s/slide=%s", geometry.size, geometry.slide)
		t.Run(name, func(t *testing.T) {
			w := NewSlidingWindow("w", geometry.size, geometry.slide, 0, func(context.Context, WindowState) (Record, error) {
				return Record{}, nil
			}).(*WindowProcessor)
			for offset := range 40 {
				ts := time.Unix(0, 0).Add(time.Duration(offset) * 500 * time.Millisecond)
				w.shards = newWindowShards(defaultWindowStateShards)
				w.add(DataAt("k", 1, ts))
				buckets := windowBuckets(w)
				got := make([]time.Time, 0, len(buckets))
				for _, bucket := range buckets {
					got = append(got, bucket.start)
				}
				want := legacyWindowStarts(geometry.size, geometry.slide, ts)
				if len(got) != len(want) {
					t.Fatalf("ts=%s landed in %d windows, want %d", ts.UTC(), len(got), len(want))
				}
				for _, start := range want {
					found := false
					for _, have := range got {
						if have.Equal(start) {
							found = true
						}
					}
					if !found {
						t.Fatalf("ts=%s missed window starting %s", ts.UTC(), start.UTC())
					}
				}
			}
		})
	}
}

// legacyWindowStarts is the slice-building version the processor used to run per
// record, kept as the oracle for the walk that replaced it.
func legacyWindowStarts(size, slide time.Duration, ts time.Time) []time.Time {
	latest := ts.Truncate(slide)
	starts := make([]time.Time, 0, int(size/slide)+1)
	for start := latest; !start.Add(size).Before(ts) && !start.After(ts); start = start.Add(-slide) {
		if !ts.Before(start) && ts.Before(start.Add(size)) {
			starts = append(starts, start)
		}
		if latest.Sub(start) > size+slide {
			break
		}
	}
	return starts
}

func TestWindowValidationIsResolvedOnce(t *testing.T) {
	bad := NewSlidingWindow("bad", 0, time.Second, 0, func(context.Context, WindowState) (Record, error) {
		return Record{}, nil
	})
	if err := bad.(Validator).Validate(); err == nil || !strings.Contains(err.Error(), "invalid size") {
		t.Fatalf("Validate() = %v, want an invalid size complaint", err)
	}
	// A processor that failed validation must refuse to run rather than silently
	// bucketing into a zero-size window.
	if err := bad.Process(context.Background(), Data("k", 1), func(Record) error { return nil }); err == nil {
		t.Fatal("Process() on an invalid window = nil error")
	}

	missingAgg := NewSlidingWindow("no-agg", time.Second, time.Second, 0, nil)
	if err := missingAgg.(Validator).Validate(); err == nil || !strings.Contains(err.Error(), "missing aggregator") {
		t.Fatalf("Validate() = %v, want a missing aggregator complaint", err)
	}
}

// TestWindowSharesOneCloneAcrossOverlappingBuckets covers the allocation fix: a
// sliding record used to be cloned once per window it belongs to. Sharing the
// clone is only safe because nothing mutates a stored record, so this also checks
// the input's own Meta map is not the one the buckets hold.
func TestWindowSharesOneCloneAcrossOverlappingBuckets(t *testing.T) {
	w := NewSlidingWindow("w", 10*time.Second, 5*time.Second, 0, func(context.Context, WindowState) (Record, error) {
		return Record{}, nil
	}).(*WindowProcessor)
	input := DataAt("k", 1, time.Unix(7, 0))
	input.Meta = map[string]string{"source": "test"}
	w.add(input)
	buckets := windowBuckets(w)
	if len(buckets) != 2 {
		t.Fatalf("record landed in %d windows, want 2", len(buckets))
	}
	var metas []map[string]string
	for _, bucket := range buckets {
		if len(bucket.records) != 1 {
			t.Fatalf("bucket holds %d records, want 1", len(bucket.records))
		}
		metas = append(metas, bucket.records[0].Meta)
	}
	if len(metas) == 2 && fmt.Sprintf("%p", metas[0]) != fmt.Sprintf("%p", metas[1]) {
		t.Fatal("overlapping buckets hold separate clones of the same record")
	}
	input.Meta["source"] = "mutated"
	for _, meta := range metas {
		if meta["source"] != "test" {
			t.Fatal("mutating the caller's record changed a stored one")
		}
	}
}

func TestWindowEvictsOldestBucketsWhenNoWatermarkArrives(t *testing.T) {
	var out []Record
	w := NewSlidingWindow("w", time.Second, time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, WithMaxWindowBuckets(32)).(*WindowProcessor)

	// 200 distinct keys, no watermark ever: without a cap this grows forever.
	for i := range 200 {
		record := DataAt(fmt.Sprintf("key-%03d", i), 1, time.Unix(int64(i), 0))
		if err := w.Process(context.Background(), record, collectRecords(&out)); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
	capPerShard := w.maxBucketsPerShard()
	for i := range w.shards {
		shard := &w.shards[i]
		shard.mu.Lock()
		count := len(shard.buckets)
		shard.mu.Unlock()
		if count > capPerShard {
			t.Fatalf("shard %d buckets = %d, want cap %d to hold", i, count, capPerShard)
		}
	}
	if w.EvictedWindows() == 0 {
		t.Fatal("nothing was reported as evicted")
	}
	if len(out) == 0 {
		t.Fatal("evicted windows produced no output; the records were dropped instead of triggered")
	}
	// Every record must come out exactly once, either evicted or on the final flush.
	if err := w.flush(context.Background(), time.Unix(1000, 0), collectRecords(&out)); err != nil {
		t.Fatalf("flush: %v", err)
	}
	total := 0
	for _, record := range out {
		total += record.Value.(int)
	}
	if total != 200 {
		t.Fatalf("windows accounted for %d records, want 200", total)
	}
}

func TestWindowWithoutCapKeepsEveryBucket(t *testing.T) {
	w := NewSlidingWindow("w", time.Second, time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, WithMaxWindowBuckets(0)).(*WindowProcessor)
	for i := range 100 {
		if err := w.Process(context.Background(), DataAt(fmt.Sprintf("k-%d", i), 1, time.Unix(int64(i), 0)), func(Record) error { return nil }); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
	buckets := windowBuckets(w)
	if len(buckets) != 100 {
		t.Fatalf("buckets = %d, want all 100 kept when the cap is disabled", len(buckets))
	}
	if w.EvictedWindows() != 0 {
		t.Fatalf("evicted = %d, want 0 with the cap disabled", w.EvictedWindows())
	}
}

func TestWindowSnapshotDoesNotAliasLiveBuckets(t *testing.T) {
	w := NewTumblingWindow("w", 10*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}).(*WindowProcessor)
	w.add(DataAt("k", 1, time.Unix(1, 0)))
	states := w.Snapshot()
	if len(states) != 1 || len(states[0].Records) != 1 {
		t.Fatalf("snapshot = %#v", states)
	}
	states[0].Records = append(states[0].Records, Data("k", 2))
	w.add(DataAt("k", 3, time.Unix(2, 0)))
	again := w.Snapshot()
	if len(again[0].Records) != 2 {
		t.Fatalf("snapshot after a second record holds %d records, want 2", len(again[0].Records))
	}
}

func TestWindowIsSafeUnderConcurrentProcessAndSnapshot(t *testing.T) {
	w := NewSlidingWindow("w", 4*time.Second, 2*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, WithMaxWindowBuckets(64)).(*WindowProcessor)
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				record := DataAt(fmt.Sprintf("k-%d", worker), 1, time.Unix(int64(i), 0))
				if err := w.Process(context.Background(), record, func(Record) error { return nil }); err != nil {
					t.Errorf("process: %v", err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 100 {
			_ = w.Snapshot()
			_ = w.EvictedWindows()
		}
	}()
	wg.Wait()
}

func BenchmarkSlidingWindowAdd(b *testing.B) {
	w := NewSlidingWindow("w", time.Minute, 10*time.Second, 0, func(context.Context, WindowState) (Record, error) {
		return Record{}, nil
	}).(*WindowProcessor)
	record := DataAt("user-1", 1, time.Unix(1, 0))
	b.ReportAllocs()
	for b.Loop() {
		w.add(record)
	}
}

func TestWindowRejectsSlideLargerThanSize(t *testing.T) {
	w := NewSlidingWindow("gappy", time.Second, 2*time.Second, 0, func(context.Context, WindowState) (Record, error) {
		return Record{}, nil
	}).(*WindowProcessor)
	if err := w.Validate(); err == nil || !strings.Contains(err.Error(), "larger than size") {
		t.Fatalf("Validate() = %v, want slide larger than size", err)
	}
	if err := w.Process(context.Background(), Data("k", 1), func(Record) error { return nil }); err == nil {
		t.Fatal("Process() on a window with gaps = nil error")
	}
}

// TestWindowLateRecordDoesNotRetriggerAClosedWindow: a record that arrives
// after its window was triggered used to recreate the window, so the same window
// was aggregated a second time — this time holding only the late record.
func TestWindowLateRecordDoesNotRetriggerAClosedWindow(t *testing.T) {
	var out []Record
	w := NewTumblingWindow("w", 10*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}).(*WindowProcessor)
	collector := collectRecords(&out)

	if err := w.Process(context.Background(), DataAt("k", 1, time.Unix(1, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(20, 0)), collector); err != nil {
		t.Fatalf("process watermark: %v", err)
	}
	if err := w.Process(context.Background(), DataAt("k", 2, time.Unix(2, 0)), collector); err != nil {
		t.Fatalf("process late data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(30, 0)), collector); err != nil {
		t.Fatalf("process second watermark: %v", err)
	}

	if len(out) != 3 {
		t.Fatalf("output = %#v, want one aggregate and two watermarks", out)
	}
	if out[0].Value.(int) != 1 || !out[0].Timestamp.Equal(time.Unix(10, 0)) {
		t.Fatalf("aggregate = %#v, want the window [0,10) with 1 record", out[0])
	}
	if out[1].Kind != KindWatermark || out[2].Kind != KindWatermark {
		t.Fatalf("output kinds = %v, %v, want watermarks", out[1].Kind, out[2].Kind)
	}
	if w.LateRecords() != 1 {
		t.Fatalf("LateRecords() = %d, want 1", w.LateRecords())
	}
	if buckets := windowBuckets(w); len(buckets) != 0 {
		t.Fatalf("open buckets = %d, want none", len(buckets))
	}
}

// TestWindowLateRecordJoinsOnlyOpenWindows: a record can be late for the older
// windows it belongs to and still on time for the newest one.
func TestWindowLateRecordJoinsOnlyOpenWindows(t *testing.T) {
	var out []Record
	w := NewSlidingWindow("w", 10*time.Second, 5*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}).(*WindowProcessor)
	collector := collectRecords(&out)

	// t=7 lands in [0,10) and [5,15). The first watermark closes [0,10) only.
	if err := w.Process(context.Background(), DataAt("k", 1, time.Unix(7, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(12, 0)), collector); err != nil {
		t.Fatalf("process watermark: %v", err)
	}
	if err := w.Process(context.Background(), DataAt("k", 2, time.Unix(7, 0)), collector); err != nil {
		t.Fatalf("process second data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(20, 0)), collector); err != nil {
		t.Fatalf("process second watermark: %v", err)
	}

	if len(out) != 4 {
		t.Fatalf("output = %#v, want two aggregates and two watermarks", out)
	}
	if out[0].Value.(int) != 1 || !out[0].Timestamp.Equal(time.Unix(10, 0)) {
		t.Fatalf("first aggregate = %#v, want [0,10) with 1 record", out[0])
	}
	if out[2].Value.(int) != 2 || !out[2].Timestamp.Equal(time.Unix(15, 0)) {
		t.Fatalf("second aggregate = %#v, want [5,15) with both records", out[2])
	}
	if w.LateRecords() != 0 {
		t.Fatalf("LateRecords() = %d, want 0", w.LateRecords())
	}
}

func TestWindowLateRecordSideOutput(t *testing.T) {
	var out []Record
	w := NewTumblingWindow("w", 10*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, WithLateRecordsSideOutput()).(*WindowProcessor)
	collector := collectRecords(&out)

	if err := w.Process(context.Background(), DataAt("k", 1, time.Unix(1, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(20, 0)), collector); err != nil {
		t.Fatalf("process watermark: %v", err)
	}
	late := DataAt("k", 2, time.Unix(2, 0))
	if err := w.Process(context.Background(), late, collector); err != nil {
		t.Fatalf("process late data: %v", err)
	}
	if err := w.Process(context.Background(), Watermark(time.Unix(30, 0)), collector); err != nil {
		t.Fatalf("process second watermark: %v", err)
	}

	if len(out) != 4 {
		t.Fatalf("output = %#v, want aggregate, watermark, late record, watermark", out)
	}
	if got := out[2]; got.Kind != KindData || got.Value.(int) != 2 || got.Meta[LateMetaKey] != "true" {
		t.Fatalf("late record = %#v, want the original record tagged %s", got, LateMetaKey)
	}
	if late.Meta != nil {
		t.Fatalf("the caller's record was tagged: %#v", late)
	}
	if w.LateRecords() != 1 {
		t.Fatalf("LateRecords() = %d, want 1", w.LateRecords())
	}
}

// TestWindowRecordForEvictedWindowIsLate: a window the bucket cap triggered
// early is closed. Reopening it would only produce a second, partial aggregate.
func TestWindowRecordForEvictedWindowIsLate(t *testing.T) {
	var out []Record
	w := NewTumblingWindow("w", time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}, WithMaxWindowBuckets(32)).(*WindowProcessor)
	for i := range 200 {
		if err := w.Process(context.Background(), DataAt(fmt.Sprintf("key-%03d", i), 1, time.Unix(int64(i), 0)), collectRecords(&out)); err != nil {
			t.Fatalf("process: %v", err)
		}
	}
	if w.EvictedWindows() == 0 {
		t.Fatal("nothing was reported as evicted")
	}
	emitted := len(out)
	// key-000's window [0,1) was evicted long ago.
	if err := w.Process(context.Background(), DataAt("key-000", 1, time.Unix(0, 0)), collectRecords(&out)); err != nil {
		t.Fatalf("process late data: %v", err)
	}
	if len(out) != emitted {
		t.Fatalf("a record for an evicted window produced %d outputs, want none", len(out)-emitted)
	}
	if w.LateRecords() != 1 {
		t.Fatalf("LateRecords() = %d, want 1", w.LateRecords())
	}
}

func TestWindowFlushToEmitsOpenWindows(t *testing.T) {
	w := NewSlidingWindow("w", 10*time.Second, 5*time.Second, 0, func(_ context.Context, state WindowState) (Record, error) {
		return DataAt(state.Key, len(state.Records), state.End), nil
	}).(*WindowProcessor)
	w.add(DataAt("k", 1, time.Unix(7, 0))) // [0,10) and [5,15)
	w.add(DataAt("j", 1, time.Unix(1, 0))) // [-5,5) and [0,10)

	var out []Record
	if err := w.FlushTo(context.Background(), collectRecords(&out)); err != nil {
		t.Fatalf("flush to: %v", err)
	}
	// Sorted by window end, then key.
	want := [][2]any{{"j", 5}, {"j", 10}, {"k", 10}, {"k", 15}}
	if len(out) != len(want) {
		t.Fatalf("output = %#v, want %d aggregates", out, len(want))
	}
	for i, w := range want {
		if out[i].Key != w[0] || !out[i].Timestamp.Equal(time.Unix(int64(w[1].(int)), 0)) {
			t.Fatalf("output[%d] = %#v, want key %v end %v", i, out[i], w[0], w[1])
		}
	}
	if buckets := windowBuckets(w); len(buckets) != 0 {
		t.Fatalf("open buckets after FlushTo = %d, want none", len(buckets))
	}
	out = nil
	if err := w.FlushTo(context.Background(), collectRecords(&out)); err != nil {
		t.Fatalf("second flush to: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("second FlushTo emitted %#v, want nothing", out)
	}
}

// TestWindowFlushMatchesReferenceModel runs a deterministic mix of records and
// watermarks through the processor and through a plain map with the same
// semantics, to pin the per-shard shortcut that skips the scan of a shard whose
// windows cannot be due yet: skipping must never skip a window that is due.
func TestWindowFlushMatchesReferenceModel(t *testing.T) {
	const size = 10 * time.Second
	const delay = 3 * time.Second
	type bucket struct {
		sum   int
		start int64
	}
	w := NewTumblingWindow("w", size, delay, func(_ context.Context, state WindowState) (Record, error) {
		sum := 0
		for _, record := range state.Records {
			sum += record.Value.(int)
		}
		return DataAt(state.Key, sum, state.End), nil
	}, WithMaxWindowBuckets(0)).(*WindowProcessor)

	model := make(map[string]*bucket)
	var watermark int64
	describe := func(record Record) string {
		if record.Kind == KindWatermark {
			return fmt.Sprintf("watermark %d", record.Timestamp.Unix())
		}
		return fmt.Sprintf("aggregate %s sum=%d end=%d", record.Key, record.Value.(int), record.Timestamp.Unix())
	}
	// trigger takes the model buckets a watermark closes, in emission order.
	trigger := func() []string {
		type due struct {
			key   string
			sum   int
			start int64
		}
		var closed []due
		for key, b := range model {
			if b.start+int64(size)+int64(delay) <= watermark {
				closed = append(closed, due{key: key, sum: b.sum, start: b.start})
				delete(model, key)
			}
		}
		sort.Slice(closed, func(i, j int) bool {
			if closed[i].start != closed[j].start {
				return closed[i].start < closed[j].start
			}
			return closed[i].key < closed[j].key
		})
		out := make([]string, 0, len(closed))
		for _, d := range closed {
			out = append(out, fmt.Sprintf("aggregate %s sum=%d end=%d", d.key, d.sum, (d.start+int64(size))/int64(time.Second)))
		}
		return out
	}

	rng := rand.New(rand.NewSource(7))
	late := uint64(0)
	for step := range 3000 {
		var got []string
		collector := func(record Record) error {
			got = append(got, describe(record))
			return nil
		}
		var want []string
		expectLate := false
		if rng.Intn(3) == 0 {
			ts := int64(rng.Intn(320)) * int64(time.Second)
			if ts > watermark {
				watermark = ts
			}
			want = trigger()
			// The window forwards the watermark it received; which windows it
			// closes is decided by the highest one seen so far.
			want = append(want, fmt.Sprintf("watermark %d", ts/int64(time.Second)))
			if err := w.Process(context.Background(), Watermark(time.Unix(0, ts)), collector); err != nil {
				t.Fatalf("step %d process watermark: %v", step, err)
			}
		} else {
			key := fmt.Sprintf("k%d", rng.Intn(200))
			ts := int64(rng.Intn(300)) * int64(time.Second)
			start := ts - ts%int64(size)
			if watermark != 0 && start+int64(size)+int64(delay) <= watermark {
				expectLate = true
				late++
			} else {
				b := model[key]
				if b == nil {
					b = &bucket{start: start}
					model[key] = b
				}
				b.sum += step
			}
			if err := w.Process(context.Background(), DataAt(key, step, time.Unix(0, ts)), collector); err != nil {
				t.Fatalf("step %d process data: %v", step, err)
			}
		}
		if expectLate {
			if len(got) != 0 {
				t.Fatalf("step %d: a late record produced %v", step, got)
			}
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("step %d: emitted %v, want %v", step, got, want)
		}
	}
	if w.LateRecords() != late {
		t.Fatalf("LateRecords() = %d, want %d", w.LateRecords(), late)
	}

	// Whatever is still open must come out of FlushTo, in the same order.
	var got []string
	if err := w.FlushTo(context.Background(), func(record Record) error {
		got = append(got, describe(record))
		return nil
	}); err != nil {
		t.Fatalf("flush to: %v", err)
	}
	want := trigger()
	if strings.Join(got, ";") != strings.Join(want, ";") {
		t.Fatalf("FlushTo emitted %d records, want %d", len(got), len(want))
	}
}

// BenchmarkWindowFlushNothingDue is the case the per-shard shortcut exists for:
// thousands of open windows and a watermark that closes none of them.
func BenchmarkWindowFlushNothingDue(b *testing.B) {
	w := NewTumblingWindow("w", time.Hour, 0, func(context.Context, WindowState) (Record, error) {
		return Record{}, nil
	}, WithMaxWindowBuckets(0)).(*WindowProcessor)
	for i := range 20000 {
		w.add(DataAt(fmt.Sprintf("key-%05d", i), 1, time.Unix(int64(i), 0)))
	}
	watermark := time.Unix(0, 0)
	collector := func(Record) error { return nil }
	b.ReportAllocs()
	for b.Loop() {
		_ = w.flush(context.Background(), watermark, collector)
	}
}
