package streamlet

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestDividerRoutesToMultipleTargets(t *testing.T) {
	record := Data("x", 10)
	divider := Divider("divide", func(record Record) []string {
		return []string{"left", "right"}
	})

	var seen []string
	err := divider.Process(context.Background(), record, func(out Record) error {
		seen = append(seen, out.RouteTo...)
		return nil
	})
	if err != nil {
		t.Fatalf("process divider: %v", err)
	}
	if !reflect.DeepEqual(seen, []string{"left", "right"}) {
		t.Fatalf("divider routes = %v, want [left right]", seen)
	}
}

func TestUnionMergesMultipleSources(t *testing.T) {
	left := NewSource("left", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("left", 1))
	})
	right := NewSource("right", func(ctx context.Context, emit func(Record) error) error {
		return emit(Data("right", 2))
	})

	var out []Record
	sink := NewSink("collector", func(ctx context.Context, record Record) error {
		out = append(out, record.Clone())
		return nil
	})

	job := NewJob("union").
		AddSource("left", left).
		AddSource("right", right).
		AddProcessor("union", Union("union")).
		AddSink("sink", sink).
		Connect("left", "union").
		Connect("right", "union").
		Connect("union", "sink")

	if err := NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run union pipeline: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("output length = %d, want 2", len(out))
	}
	values := map[string]int{}
	for _, record := range out {
		values[record.Key] = record.Value.(int)
	}
	if !reflect.DeepEqual(values, map[string]int{"left": 1, "right": 2}) {
		t.Fatalf("union values = %v", values)
	}
}

func TestJoinLatestJoinsByKey(t *testing.T) {
	join := JoinLatest("join", func(ctx context.Context, key string, left int, right string) (KV[int, string], error) {
		return KV[int, string]{K: left, V: right}, nil
	})

	var out []Record
	collector := func(record Record) error {
		out = append(out, record.Clone())
		return nil
	}

	if err := join.Process(context.Background(), WithJoinSide(Data("a", 10), JoinLeftSide), collector); err != nil {
		t.Fatalf("process left: %v", err)
	}
	if err := join.Process(context.Background(), WithJoinSide(Data("b", "skip"), JoinRightSide), collector); err != nil {
		t.Fatalf("process unmatched right: %v", err)
	}
	if err := join.Process(context.Background(), WithJoinSide(Data("a", "right"), JoinRightSide), collector); err != nil {
		t.Fatalf("process right: %v", err)
	}

	if len(out) != 1 {
		t.Fatalf("output length = %d, want 1", len(out))
	}
	if out[0].Key != "a" {
		t.Fatalf("output key = %q, want a", out[0].Key)
	}
	got := out[0].Value.(KV[int, string])
	if got.K != 10 || got.V != "right" {
		t.Fatalf("join value = %#v, want 10/right", got)
	}
}

func TestJoinLatestShardedStateHandlesConcurrentKeys(t *testing.T) {
	join := JoinLatest("join", func(ctx context.Context, key string, left int, right int) (int, error) {
		return left + right, nil
	})

	var mu sync.Mutex
	out := make(map[string]int)
	collector := func(record Record) error {
		mu.Lock()
		defer mu.Unlock()
		out[record.Key] = record.Value.(int)
		return nil
	}

	var wg sync.WaitGroup
	for i := range 128 {
		key := fmt.Sprintf("key-%03d", i)
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := join.Process(context.Background(), WithJoinSide(Data(key, i), JoinLeftSide), collector); err != nil {
				t.Errorf("left process: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := join.Process(context.Background(), WithJoinSide(Data(key, i*10), JoinRightSide), collector); err != nil {
				t.Errorf("right process: %v", err)
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(out) != 128 {
		t.Fatalf("joined keys = %d, want 128", len(out))
	}
	for i := range 128 {
		key := fmt.Sprintf("key-%03d", i)
		if got, want := out[key], i+i*10; got != want {
			t.Fatalf("joined %s = %d, want %d", key, got, want)
		}
	}
}

func TestJoinLatestPassesControlRecords(t *testing.T) {
	join := JoinLatest("join", func(ctx context.Context, key string, left int, right int) (int, error) {
		return left + right, nil
	})
	var out []Record
	watermark := Watermark(time.Unix(10, 0))
	if err := join.Process(context.Background(), watermark, func(record Record) error {
		out = append(out, record.Clone())
		return nil
	}); err != nil {
		t.Fatalf("process watermark: %v", err)
	}
	if len(out) != 1 || out[0].Kind != KindWatermark {
		t.Fatalf("control output = %#v, want watermark", out)
	}
}

func TestKeyByAndReduceValues(t *testing.T) {
	keyBy := KeyBy("keyby", func(value int) string {
		if value%2 == 0 {
			return "even"
		}
		return "odd"
	})
	reduce := ReduceValues("sum", 0, func(current, next int) int {
		return current + next
	})

	var out []Record
	collector := func(record Record) error {
		out = append(out, record.Clone())
		return nil
	}

	if err := keyBy.Process(context.Background(), Data("", 1), func(record Record) error {
		return reduce.Process(context.Background(), record, collector)
	}); err != nil {
		t.Fatalf("keyBy odd: %v", err)
	}
	if err := keyBy.Process(context.Background(), Data("", 2), func(record Record) error {
		return reduce.Process(context.Background(), record, collector)
	}); err != nil {
		t.Fatalf("keyBy even: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("output length = %d, want 2", len(out))
	}
	if out[0].Key != "odd" || out[0].Value.(int) != 1 {
		t.Fatalf("first record = %#v", out[0])
	}
	if out[1].Key != "even" || out[1].Value.(int) != 2 {
		t.Fatalf("second record = %#v", out[1])
	}
}

func TestJobValidationRejectsInvalidWindow(t *testing.T) {
	job := NewJob("invalid-window").
		AddSource("source", NewChannelSource("source", nil)).
		AddProcessor("window", NewSlidingWindow("window", 0, time.Second, 0, func(ctx context.Context, state WindowState) (Record, error) {
			return Data(state.Key, len(state.Records)), nil
		})).
		AddSink("sink", NewDiscardSink("sink")).
		Connect("source", "window").
		Connect("window", "sink")

	if err := job.Validate(); err == nil {
		t.Fatal("expected invalid window to fail validation")
	}
}

func TestTumblingWindowFlushesOnWatermark(t *testing.T) {
	window := NewTumblingWindow("win", 10*time.Second, 0, func(ctx context.Context, state WindowState) (Record, error) {
		sum := 0
		for _, record := range state.Records {
			sum += record.Value.(int)
		}
		return DataAt(state.Key, sum, state.End), nil
	})

	var out []Record
	collector := func(record Record) error {
		out = append(out, record.Clone())
		return nil
	}

	if err := window.Process(context.Background(), DataAt("k", 3, time.Unix(1, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := window.Process(context.Background(), DataAt("k", 7, time.Unix(2, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := window.Process(context.Background(), Watermark(time.Unix(20, 0)), collector); err != nil {
		t.Fatalf("process watermark: %v", err)
	}

	if len(out) != 2 {
		t.Fatalf("output length = %d, want 2", len(out))
	}
	if out[0].Value.(int) != 10 {
		t.Fatalf("window aggregate = %v, want 10", out[0].Value)
	}
	if out[1].Kind != KindWatermark {
		t.Fatalf("last output kind = %v, want watermark", out[1].Kind)
	}
}

func TestSlidingWindowProducesOverlappingBuckets(t *testing.T) {
	window := NewSlidingWindow("slide", 10*time.Second, 5*time.Second, 0, func(ctx context.Context, state WindowState) (Record, error) {
		sum := 0
		for _, record := range state.Records {
			sum += record.Value.(int)
		}
		return DataAt(state.Key, sum, state.End), nil
	})

	var out []Record
	collector := func(record Record) error {
		out = append(out, record.Clone())
		return nil
	}

	if err := window.Process(context.Background(), DataAt("k", 3, time.Unix(1, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := window.Process(context.Background(), DataAt("k", 7, time.Unix(2, 0)), collector); err != nil {
		t.Fatalf("process data: %v", err)
	}
	if err := window.Process(context.Background(), Watermark(time.Unix(20, 0)), collector); err != nil {
		t.Fatalf("process watermark: %v", err)
	}

	if len(out) != 3 {
		t.Fatalf("output length = %d, want 3", len(out))
	}
	if out[0].Value.(int) != 10 || out[1].Value.(int) != 10 {
		t.Fatalf("window aggregates = %v, want overlapping sums of 10", []any{out[0].Value, out[1].Value})
	}
	if out[2].Kind != KindWatermark {
		t.Fatalf("last output kind = %v, want watermark", out[2].Kind)
	}
}

// TestTypedOperatorsRejectMismatchedValues: a record whose value is not the type
// the operator was built for used to be dropped without a trace, so a schema
// change upstream made records vanish while the job kept reporting healthy.
func TestTypedOperatorsRejectMismatchedValues(t *testing.T) {
	cases := []struct {
		name      string
		processor Processor
	}{
		{"keyby", KeyBy("keyby", func(value int) string { return "" })},
		{"reduce", ReduceValues("reduce", 0, func(current, next int) int { return current + next })},
		{"map", MapValues("map", func(ctx context.Context, value int) (int, error) { return value, nil })},
		{"filter", FilterValues("filter", func(ctx context.Context, value int) (bool, error) { return true, nil })},
		{"flatmap", FlatMapValues("flatmap", func(ctx context.Context, value int) ([]int, error) { return []int{value}, nil })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.processor.Process(context.Background(), Data("k", "text"), func(Record) error {
				t.Error("a mismatched record was emitted")
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.name) || !strings.Contains(err.Error(), "want int") {
				t.Fatalf("Process(string) = %v, want a type mismatch error naming the operator", err)
			}
			// Control records still pass through untouched.
			var out []Record
			if err := tc.processor.Process(context.Background(), Watermark(time.Unix(1, 0)), collectRecords(&out)); err != nil {
				t.Fatalf("Process(watermark): %v", err)
			}
			if len(out) != 1 || out[0].Kind != KindWatermark {
				t.Fatalf("control output = %#v, want the watermark", out)
			}
		})
	}
}

func TestJoinLatestRejectsMismatchedValues(t *testing.T) {
	join := JoinLatest("join", func(ctx context.Context, key string, left int, right int) (int, error) {
		return left + right, nil
	})
	collector := func(Record) error {
		t.Error("a mismatched record was emitted")
		return nil
	}
	if err := join.Process(context.Background(), WithJoinSide(Data("a", 10), JoinLeftSide), collector); err != nil {
		t.Fatalf("process left: %v", err)
	}
	err := join.Process(context.Background(), WithJoinSide(Data("a", "text"), JoinRightSide), collector)
	if err == nil || !strings.Contains(err.Error(), "want int") {
		t.Fatalf("process mismatched right = %v, want a type mismatch error", err)
	}
}
