package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeKafkaClient struct {
	fetches    []kgo.Fetches
	commitErr  error
	produceErr error
	flushErr   error
	polls      int
	marked     int
	commits    int
	flushes    int
	mu         sync.Mutex
	produced   []*kgo.Record
	closed     bool
}

func (f *fakeKafkaClient) PollFetches(ctx context.Context) kgo.Fetches {
	if f.polls >= len(f.fetches) {
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{{Err: context.Canceled}}}}}}
	}
	fetches := f.fetches[f.polls]
	f.polls++
	return fetches
}

func (f *fakeKafkaClient) MarkCommitRecords(rs ...*kgo.Record) {
	f.marked += len(rs)
}

func (f *fakeKafkaClient) CommitUncommittedOffsets(ctx context.Context) error {
	f.commits++
	return f.commitErr
}

func (f *fakeKafkaClient) Flush(ctx context.Context) error {
	f.flushes++
	return f.flushErr
}

// Produce mirrors franz-go: the record is buffered and the promise is what
// reports the outcome, so the fake calls it inline with the scripted error.
func (f *fakeKafkaClient) Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	f.mu.Lock()
	f.produced = append(f.produced, r)
	f.mu.Unlock()
	if promise != nil {
		promise(r, f.produceErr)
	}
}

func (f *fakeKafkaClient) producedRecords() []*kgo.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*kgo.Record(nil), f.produced...)
}

func (f *fakeKafkaClient) Close() {
	f.closed = true
}

func TestDefaultEncode(t *testing.T) {
	got, err := defaultEncode(streamlet.Data("k", map[string]any{"n": 1}))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if string(got) != "{\"n\":1}" {
		t.Fatalf("encoded = %s", got)
	}
}

func TestMessageFromKafkaRecord(t *testing.T) {
	record := &kgo.Record{
		Key:       []byte("key"),
		Value:     []byte("value"),
		Offset:    12,
		Timestamp: time.Unix(10, 0),
		Headers:   []kgo.RecordHeader{{Key: "x-id", Value: []byte("123")}},
	}
	msg := messageFromKafkaRecord(record, "topic", 3)
	if msg.Topic != "topic" || msg.Partition != 3 || msg.Offset != 12 {
		t.Fatalf("message = %+v", msg)
	}
	if msg.Headers["x-id"] != "123" {
		t.Fatalf("headers = %+v", msg.Headers)
	}
}

func TestSourceEmitsRecordsAndMarksOffsets(t *testing.T) {
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{
									Partition: 1,
									Records: []*kgo.Record{
										{Key: []byte("k"), Value: []byte("v"), Offset: 7, Timestamp: time.Unix(5, 0)},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	source := NewSource("kafka", &SourceConfig{Brokers: []string{"127.0.0.1:9092"}, Topics: []string{"orders"}, ConsumerGroup: "group"})
	var records []streamlet.Record
	err := source.Run(context.Background(), func(record streamlet.Record) error {
		records = append(records, record)
		return nil
	})
	if !errors.Is(err, context.Canceled) && err == nil {
		t.Fatalf("expected stop error, got %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d", len(records))
	}
	if records[0].Meta["topic"] != "orders" || records[0].Meta["partition"] != "1" {
		t.Fatalf("record meta = %+v", records[0].Meta)
	}
	// Offsets are marked, not committed per record; the final commit happens once
	// on the way out so a graceful stop does not replay the batch.
	if client.marked != 1 {
		t.Fatalf("marked = %d, want 1", client.marked)
	}
	if client.commits != 1 {
		t.Fatalf("commits = %d, want 1 (shutdown flush only)", client.commits)
	}
}

func TestSourceWithoutGroupDoesNotCommit(t *testing.T) {
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{Records: []*kgo.Record{{Key: []byte("k"), Value: []byte("v")}}},
							},
						},
					},
				},
			},
		},
	}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	source := NewSource("kafka", &SourceConfig{Brokers: []string{"127.0.0.1:9092"}, Topics: []string{"orders"}})
	_ = source.Run(context.Background(), func(streamlet.Record) error { return nil })
	if client.marked != 0 || client.commits != 0 {
		t.Fatalf("marked = %d, commits = %d, want 0/0 without a consumer group", client.marked, client.commits)
	}
}

func TestSinkFlushAndCloseAreLifecycleHooks(t *testing.T) {
	client := &fakeKafkaClient{}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	// An untouched sink never dialed, so the hooks must be no-ops.
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush before consume: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close before consume: %v", err)
	}
	if client.flushes != 0 || client.closed {
		t.Fatalf("hooks touched an unused client: flushes=%d closed=%v", client.flushes, client.closed)
	}

	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if client.flushes != 2 {
		t.Fatalf("flushes = %d, want 2 (Flush plus Close's own drain)", client.flushes)
	}
	if !client.closed {
		t.Fatal("client not closed")
	}
}

// TestSinkCloseFlushesBufferedProduces covers the async path's failure mode: a
// caller that skips Flush must not lose the records still sitting in franz-go's
// buffers, so Close drains before it closes.
func TestSinkCloseFlushesBufferedProduces(t *testing.T) {
	client := &fakeKafkaClient{}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if client.flushes != 1 {
		t.Fatalf("flushes = %d, want Close to drain once", client.flushes)
	}
}

// TestSinkSurfacesAsyncProduceError pins the contract that replaced ProduceSync:
// Consume returns before the broker answers, so the promise's error has to come
// out of a later call rather than being swallowed.
func TestSinkSurfacesAsyncProduceError(t *testing.T) {
	boom := errors.New("broker rejected the batch")
	client := &fakeKafkaClient{produceErr: boom}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	// The record that fails is already gone by the time the promise fires, so this
	// call itself succeeds.
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("first consume: %v", err)
	}
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); !errors.Is(err, boom) {
		t.Fatalf("second consume = %v, want %v", err, boom)
	}
	// Taking the error clears it, so the next call starts clean and the failure is
	// reported once rather than pinning the sink forever.
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("third consume = %v, want the error to have been consumed once", err)
	}

	client.produceErr = nil
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err == nil {
		t.Fatal("consume swallowed the error queued by the previous produce")
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush after a healthy produce: %v", err)
	}
}

// TestSinkFlushReportsProduceError checks the other exit: a pipeline that only
// ever calls Flush at shutdown still learns the produce failed.
func TestSinkFlushReportsProduceError(t *testing.T) {
	boom := errors.New("broker gone")
	client := &fakeKafkaClient{produceErr: boom}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Flush(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("flush = %v, want %v", err, boom)
	}
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume after Flush reported the error: %v", err)
	}
	if err := sink.Close(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("close = %v, want %v", err, boom)
	}
}

func TestSinkSatisfiesLifecycleInterfaces(t *testing.T) {
	var sink any = NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	if _, ok := sink.(streamlet.Flusher); !ok {
		t.Fatal("Sink does not implement streamlet.Flusher")
	}
	if _, ok := sink.(streamlet.Closer); !ok {
		t.Fatal("Sink does not implement streamlet.Closer")
	}
}

func TestSinkProducesRecord(t *testing.T) {
	client := &fakeKafkaClient{}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	if err := sink.Consume(context.Background(), streamlet.Data("k", map[string]any{"n": 1})); err != nil {
		t.Fatalf("consume: %v", err)
	}
	produced := client.producedRecords()
	if len(produced) != 1 {
		t.Fatalf("produced = %d", len(produced))
	}
	if got := produced[0].Topic; got != "events" {
		t.Fatalf("topic = %q", got)
	}
}
