package streamlet

import (
	"context"
	"fmt"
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
