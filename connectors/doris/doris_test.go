package doris

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

// loadRecorder captures every Stream Load a test triggers, so assertions can talk
// about batches instead of individual requests.
type loadRecorder struct {
	mu       sync.Mutex
	bodies   []string
	labels   []string
	headers  []http.Header
	requests atomic.Int32
	respond  func(w http.ResponseWriter, r *http.Request, attempt int32)
}

func newRecorderServer(t *testing.T, rec *loadRecorder) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			return
		}
		attempt := rec.requests.Add(1)
		rec.mu.Lock()
		rec.bodies = append(rec.bodies, string(body))
		rec.labels = append(rec.labels, r.Header.Get("label"))
		rec.headers = append(rec.headers, r.Header.Clone())
		rec.mu.Unlock()
		if rec.respond != nil {
			rec.respond(w, r, attempt)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}))
	t.Cleanup(server.Close)
	return server
}

func (r *loadRecorder) snapshot() ([]string, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.bodies...), append([]string(nil), r.labels...)
}

func (r *loadRecorder) awaitRequests(t *testing.T, want int32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for r.requests.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("requests = %d, want %d", r.requests.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func rowEncoder() func(streamlet.Record) ([]byte, error) {
	return func(record streamlet.Record) ([]byte, error) {
		return json.Marshal(map[string]string{"id": record.Key})
	}
}

// TestSinkBatchesUntilBatchSize is the core of the change: N records below the
// threshold produce no request at all, and reaching the threshold produces exactly
// one newline-delimited load instead of N.
func TestSinkBatchesUntilBatchSize(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     3,
		FlushInterval: time.Hour,
		MaxBatchDelay: time.Hour,
		Encode:        rowEncoder(),
	})
	for _, key := range []string{"a", "b"} {
		if err := sink.Consume(context.Background(), streamlet.Data(key, key)); err != nil {
			t.Fatalf("consume %s: %v", key, err)
		}
	}
	if got := rec.requests.Load(); got != 0 {
		t.Fatalf("requests before the batch is full = %d, want 0", got)
	}
	if err := sink.Consume(context.Background(), streamlet.Data("c", "c")); err != nil {
		t.Fatalf("consume c: %v", err)
	}
	bodies, labels := rec.snapshot()
	if len(bodies) != 1 {
		t.Fatalf("requests = %d, want 1: %v", len(bodies), bodies)
	}
	if bodies[0] != `{"id":"a"}`+"\n"+`{"id":"b"}`+"\n"+`{"id":"c"}` {
		t.Fatalf("batch body = %q", bodies[0])
	}
	if labels[0] == "" {
		t.Fatal("batch carries no label")
	}
}

// TestSinkFlushesWhenIdle covers the second trigger: a stream that stops short of
// a full batch must still land, without waiting for the pipeline to shut down.
func TestSinkFlushesWhenIdle(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: 30 * time.Millisecond,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	rec.awaitRequests(t, 1)
	bodies, _ := rec.snapshot()
	if bodies[0] != `{"id":"a"}` {
		t.Fatalf("idle flush body = %q", bodies[0])
	}
	// The buffer is now empty, so nothing else may be written on its own.
	time.Sleep(80 * time.Millisecond)
	if got := rec.requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1 after the buffer drained", got)
	}
}

// TestSinkIdleTimerResetsOnEachRecord pins that the idle window means "quiet for
// this long", not "flush every interval": a steady stream keeps filling the batch.
func TestSinkIdleTimerResetsOnEachRecord(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: 60 * time.Millisecond,
		MaxBatchDelay: time.Hour,
		Encode:        rowEncoder(),
	})
	for range 5 {
		if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
			t.Fatalf("consume: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := rec.requests.Load(); got != 0 {
		t.Fatalf("requests = %d, want 0 while records keep arriving", got)
	}
	rec.awaitRequests(t, 1)
	bodies, _ := rec.snapshot()
	if lines := strings.Count(bodies[0], "\n") + 1; lines != 5 {
		t.Fatalf("batch rows = %d, want 5: %q", lines, bodies[0])
	}
}

// TestSinkMaxBatchDelayBoundsLatency covers the trickle case the idle timer cannot
// catch: records keep arriving, so the buffer is never idle, but the oldest row
// still has to land.
func TestSinkMaxBatchDelayBoundsLatency(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: time.Hour,
		MaxBatchDelay: 40 * time.Millisecond,
		Encode:        rowEncoder(),
	})
	deadline := time.Now().Add(2 * time.Second)
	for rec.requests.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("max batch delay never triggered a flush")
		}
		if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
			t.Fatalf("consume: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSinkBatchBytesTriggersFlush guards the memory bound: a few huge rows must not
// wait for BatchSize.
func TestSinkBatchBytesTriggersFlush(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		BatchBytes:    64,
		FlushInterval: time.Hour,
		MaxBatchDelay: time.Hour,
		Encode: func(streamlet.Record) ([]byte, error) {
			return []byte(strings.Repeat("x", 40)), nil
		},
	})
	for range 2 {
		if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
			t.Fatalf("consume: %v", err)
		}
	}
	if got := rec.requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1 once the byte budget is exceeded", got)
	}
}

// TestSinkFlushWritesPartialBatch pins the shutdown path: the runtime's Flush hook
// is what keeps the last, incomplete batch from being dropped on exit.
func TestSinkFlushWritesPartialBatch(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: time.Hour,
		MaxBatchDelay: time.Hour,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	bodies, _ := rec.snapshot()
	if len(bodies) != 1 || bodies[0] != `{"id":"a"}` {
		t.Fatalf("flush wrote %v", bodies)
	}
	// Flush is idempotent: a second call has nothing left to send.
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("second flush: %v", err)
	}
	if got := rec.requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1", got)
	}
}

// TestSinkRetriesWithSameLabel pins the retry contract: a transient failure is
// retried, and the retry reuses the label so Doris can dedup instead of
// double-inserting the batch.
func TestSinkRetriesWithSameLabel(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, attempt int32) {
		if attempt == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("backend down"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1,
		MaxRetries:    2,
		RetryBackoff:  time.Millisecond,
		FlushInterval: time.Hour,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	_, labels := rec.snapshot()
	if len(labels) != 2 {
		t.Fatalf("requests = %d, want 2 (one retry)", len(labels))
	}
	if labels[0] != labels[1] {
		t.Fatalf("retry used a new label: %q then %q", labels[0], labels[1])
	}
}

// TestSinkTreatsDuplicateLabelAsSuccess covers the case where the first attempt
// actually landed but its response was lost: retrying then reports "label already
// exists", which is a success, not a failure to escalate.
func TestSinkTreatsDuplicateLabelAsSuccess(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, attempt int32) {
		w.WriteHeader(http.StatusOK)
		if attempt == 1 {
			_, _ = w.Write([]byte(`{"Status":"Fail","Message":"transient"}`))
			return
		}
		_, _ = w.Write([]byte(`{"Status":"Label Already Exists","Message":"label already exists"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1,
		MaxRetries:    1,
		RetryBackoff:  time.Millisecond,
		FlushInterval: time.Hour,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
}

// TestSinkReportsIdleFlushFailure pins that a failure on the timer path is not
// swallowed: no caller is waiting on it, so it surfaces on the next record.
func TestSinkReportsIdleFlushFailure(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Fail","Message":"bad row"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: 20 * time.Millisecond,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("first consume: %v", err)
	}
	rec.awaitRequests(t, 1)
	deadline := time.Now().Add(time.Second)
	var err error
	for {
		err = sink.Consume(context.Background(), streamlet.Data("b", "b"))
		if err != nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err == nil {
		t.Fatal("idle flush failure was swallowed")
	}
	if !strings.Contains(err.Error(), "bad row") {
		t.Fatalf("error = %v, want the rejected load", err)
	}
}

func TestSinkSendsStreamLoadRequest(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:     server.URL,
		Database:  "demo",
		Table:     "events",
		User:      "root",
		Password:  "secret",
		Columns:   "id,payload",
		BatchSize: 1,
		Encode: func(streamlet.Record) ([]byte, error) {
			return []byte(`{"id":1}`), nil
		},
	})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	bodies, _ := rec.snapshot()
	if len(bodies) != 1 || bodies[0] != `{"id":1}` {
		t.Fatalf("bodies = %v", bodies)
	}
	rec.mu.Lock()
	headers := rec.headers[0]
	rec.mu.Unlock()
	if headers.Get("format") != "json" || headers.Get("columns") != "id,payload" || headers.Get("read_json_by_line") != "true" {
		t.Fatalf("headers = %v", headers)
	}
}

func TestSinkReturnsStreamLoadError(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Fail","Message":"bad row","ErrorURL":"http://example.invalid"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events", BatchSize: 1})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err == nil {
		t.Fatal("expected error")
	}
}

func TestSinkRequiresTarget(t *testing.T) {
	sink := NewSink("doris", &SinkConfig{Database: "demo", Table: "events"})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err == nil {
		t.Fatal("expected a configuration error")
	}
}

// TestSinkReportsFilteredRows pins C-1: Doris answers Success even when it dropped
// rows for data quality (that is what max_filter_ratio buys), so the counters have
// to be read before the status. The batch is committed minus those rows and
// ErrorURL is the only handle on them, so this must be an error the caller sees.
func TestSinkReportsFilteredRows(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success","Message":"OK","NumberTotalRows":10,` +
			`"NumberLoadedRows":9,"NumberFilteredRows":1,"ErrorURL":"http://fe/api/_load_error_log?file=x"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:      server.URL,
		Database:   "demo",
		Table:      "events",
		BatchSize:  1,
		MaxRetries: 3,
		Encode:     rowEncoder(),
	})
	err := sink.Consume(context.Background(), streamlet.Data("k", "v"))
	if err == nil {
		t.Fatal("a filtered batch was reported as a clean success")
	}
	if !errors.Is(err, ErrRowsFiltered) {
		t.Fatalf("error = %v, want ErrRowsFiltered", err)
	}
	for _, want := range []string{"filtered=1", "loaded=9", "total=10", "http://fe/api/_load_error_log?file=x"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not mention %q", err, want)
		}
	}
	// Retrying a filtered batch under the same label would only earn "label already
	// exists", so one attempt is all it gets.
	if got := rec.requests.Load(); got != 1 {
		t.Fatalf("requests = %d, want 1 (no retry for a filtered batch)", got)
	}
}

// TestSinkAcceptsSuccessWithoutFilteredRows is the other half of C-1: the Doris
// field names carry a "Rows" suffix, and a plain success must still be a success.
func TestSinkAcceptsSuccessWithoutFilteredRows(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events", BatchSize: 1, Encode: rowEncoder()})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
}

// TestSinkAcceptsPublishTimeout covers the other non-failure status Doris
// documents: the rows are committed, only visibility may lag, and Doris says no
// retry is needed.
func TestSinkAcceptsPublishTimeout(t *testing.T) {
	rec := &loadRecorder{}
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Publish Timeout","Message":"visible with delay","NumberTotalRows":1,"NumberLoadedRows":1}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events", BatchSize: 1, Encode: rowEncoder()})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("publish timeout was escalated to an error: %v", err)
	}
}

// TestSinkRejectsUnusableSuccessBody pins the second half of C-1: a 2xx is not
// proof the rows landed when the body says nothing useful.
func TestSinkRejectsUnusableSuccessBody(t *testing.T) {
	cases := map[string]string{
		"empty":    "",
		"html":     "<html>302 Found</html>",
		"not-json": `{"Status":`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			rec := &loadRecorder{}
			rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(body))
			}
			server := newRecorderServer(t, rec)
			sink := NewSink("doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events", BatchSize: 1, Encode: rowEncoder()})
			if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err == nil {
				t.Fatalf("a 2xx with a %s body was accepted", name)
			}
		})
	}
}

// TestSinkCloseWaitsForIdleSend pins C-2: Close must not return while the idle
// timer's send is still in flight, and it has to report that send's error.
func TestSinkCloseWaitsForIdleSend(t *testing.T) {
	rec := &loadRecorder{}
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	rec.respond = func(w http.ResponseWriter, _ *http.Request, _ int32) {
		once.Do(func() { close(started) })
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Fail","Message":"idle batch rejected"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: 10 * time.Millisecond,
		MaxRetries:    0,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("idle flush never reached the server")
	}

	closed := make(chan error, 1)
	go func() { closed <- sink.Close(context.Background()) }()
	// Close has to be parked on the in-flight send, not returning early.
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while an idle send was still in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)

	select {
	case err := <-closed:
		if err == nil || !strings.Contains(err.Error(), "idle batch rejected") {
			t.Fatalf("Close = %v, want the idle send's error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the idle send finished")
	}
}

// TestSinkConsumeAfterClose pins C-3: a late record must be reported, not parked
// in a buffer whose timer no longer exists.
func TestSinkConsumeAfterClose(t *testing.T) {
	rec := &loadRecorder{}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:         server.URL,
		Database:      "demo",
		Table:         "events",
		BatchSize:     1000,
		FlushInterval: time.Hour,
		MaxBatchDelay: time.Hour,
		Encode:        rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := sink.Consume(context.Background(), streamlet.Data("b", "b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("consume after close = %v, want %v", err, ErrClosed)
	}
	bodies, _ := rec.snapshot()
	if len(bodies) != 1 {
		t.Fatalf("requests = %d, want only the Close flush: %v", len(bodies), bodies)
	}
}

// TestSinkIdleFlushUsesBoundedContext pins C-4: the detached idle send must carry
// a deadline of its own instead of running on context.Background().
func TestSinkIdleFlushUsesBoundedContext(t *testing.T) {
	rec := &loadRecorder{}
	release := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	rec.respond = func(w http.ResponseWriter, r *http.Request, _ int32) {
		once.Do(func() { close(started) })
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}
	server := newRecorderServer(t, rec)
	sink := NewSink("doris", &SinkConfig{
		FEURL:          server.URL,
		Database:       "demo",
		Table:          "events",
		BatchSize:      1000,
		FlushInterval:  10 * time.Millisecond,
		RequestTimeout: 100 * time.Millisecond,
		MaxRetries:     5,
		RetryBackoff:   time.Millisecond,
		Encode:         rowEncoder(),
	})
	if err := sink.Consume(context.Background(), streamlet.Data("a", "a")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("idle flush never reached the server")
	}
	t.Cleanup(func() { close(release) })

	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := sink.Consume(context.Background(), streamlet.Data("b", "b")); err != nil {
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("idle flush error = %v, want a deadline", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the idle flush never gave up; its context has no bound")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
