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
	// uncommittedCommits counts CommitUncommittedOffsets, which the source must
	// never call: under AutoCommitMarks it would commit past records that were
	// never emitted.
	uncommittedCommits int
	flushes            int
	mu                 sync.Mutex
	produced           []*kgo.Record
	closed             bool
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

func (f *fakeKafkaClient) CommitMarkedOffsets(ctx context.Context) error {
	f.commits++
	return f.commitErr
}

// CommitUncommittedOffsets exists only so a test can prove the source does not
// reach for it.
func (f *fakeKafkaClient) CommitUncommittedOffsets(ctx context.Context) error {
	f.uncommittedCommits++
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
	// on the way out so a graceful stop does not replay the batch. It has to ask
	// for the marks: CommitUncommittedOffsets would commit offsets past records
	// the source never emitted.
	if client.marked != 1 {
		t.Fatalf("marked = %d, want 1", client.marked)
	}
	if client.commits != 1 {
		t.Fatalf("commits = %d, want 1 (shutdown flush only)", client.commits)
	}
	if client.uncommittedCommits != 0 {
		t.Fatalf("CommitUncommittedOffsets called %d times, want 0", client.uncommittedCommits)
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
	// Flush already drained, so Close must not drain a second time.
	if client.flushes != 1 {
		t.Fatalf("flushes = %d, want 1 (Flush only, Close must not re-drain)", client.flushes)
	}
	if !client.closed {
		t.Fatal("client not closed")
	}
}

// TestSinkCloseDrainsAfterLateProduce covers the case that made Close drain at
// all: a record produced after the last Flush re-opens the producer's buffers,
// and only Close can deliver it.
func TestSinkCloseDrainsAfterLateProduce(t *testing.T) {
	client := &fakeKafkaClient{}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	sink := NewSink("kafka", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := sink.Consume(context.Background(), streamlet.Data("k", "late")); err != nil {
		t.Fatalf("late consume: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if client.flushes != 2 {
		t.Fatalf("flushes = %d, want 2 (Flush plus Close draining the late record)", client.flushes)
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

// TestSourceSkipsUndecodableRecord pins C-5: one record the decoder rejects must
// not take the job down. It is skipped, reported, counted, and marked so the
// partition does not replay the same poison record forever.
func TestSourceSkipsUndecodableRecord(t *testing.T) {
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{
									Partition: 0,
									Records: []*kgo.Record{
										{Key: []byte("k1"), Value: []byte("bad"), Offset: 1},
										{Key: []byte("k2"), Value: []byte("good"), Offset: 2},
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

	boom := errors.New("not a valid order")
	stats := &SourceStats{}
	var decodeErrs []Message
	source := NewSource("kafka", &SourceConfig{
		Brokers:       []string{"127.0.0.1:9092"},
		Topics:        []string{"orders"},
		ConsumerGroup: "group",
		Decode: func(message Message) (streamlet.Record, error) {
			if string(message.Value) == "bad" {
				return streamlet.Record{}, boom
			}
			return streamlet.Data(string(message.Key), string(message.Value)), nil
		},
		OnDecodeError: func(message Message, err error) { decodeErrs = append(decodeErrs, message) },
		Stats:         stats,
	})
	var records []streamlet.Record
	if err := source.Run(context.Background(), func(record streamlet.Record) error {
		records = append(records, record)
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled from the exhausted fake", err)
	}
	if len(records) != 1 || records[0].Key != "k2" {
		t.Fatalf("records = %+v, want only the decodable one", records)
	}
	if len(decodeErrs) != 1 || decodeErrs[0].Offset != 1 {
		t.Fatalf("decode error callbacks = %+v, want one for offset 1", decodeErrs)
	}
	if got := stats.DecodeErrors.Load(); got != 1 {
		t.Fatalf("DecodeErrors = %d, want 1", got)
	}
	// Both records are marked: the poison one too, otherwise the group would
	// replay it on every restart.
	if client.marked != 2 {
		t.Fatalf("marked = %d, want 2", client.marked)
	}
}

// TestSourceKeepsPollingAfterPartitionError pins the other half of C-5: a
// per-partition fetch error is transient and franz-go retries it on the next
// poll, so the source has to stay alive and keep emitting.
func TestSourceKeepsPollingAfterPartitionError(t *testing.T) {
	fetchErr := errors.New("NOT_LEADER_OR_FOLLOWER")
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{Partition: 3, Err: fetchErr},
							},
						},
					},
				},
			},
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{
									Partition: 3,
									Records:   []*kgo.Record{{Key: []byte("k"), Value: []byte("v"), Offset: 9}},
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

	stats := &SourceStats{}
	var seen []string
	source := NewSource("kafka", &SourceConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topics:  []string{"orders"},
		Stats:   stats,
		OnFetchError: func(topic string, partition int32, err error) {
			seen = append(seen, topic)
			if partition != 3 || !errors.Is(err, fetchErr) {
				t.Errorf("fetch error callback got %s/%d %v", topic, partition, err)
			}
		},
	})
	var records []streamlet.Record
	if err := source.Run(context.Background(), func(record streamlet.Record) error {
		records = append(records, record)
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled from the exhausted fake", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want the record fetched after the error", len(records))
	}
	if len(seen) != 1 {
		t.Fatalf("fetch error callbacks = %d, want 1", len(seen))
	}
	if got := stats.FetchErrors.Load(); got != 1 {
		t.Fatalf("FetchErrors = %d, want 1", got)
	}
}

// TestSourceStopsOnCanceledPartitionError keeps the tolerance from swallowing a
// real shutdown: a partition error that is a context cancellation still ends the
// source.
func TestSourceStopsOnCanceledPartitionError(t *testing.T) {
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{Topic: "orders", Partitions: []kgo.FetchPartition{{Err: context.Canceled}}},
					},
				},
			},
		},
	}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	stats := &SourceStats{}
	source := NewSource("kafka", &SourceConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topics:  []string{"orders"},
		Stats:   stats,
	})
	err := source.Run(context.Background(), func(streamlet.Record) error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled", err)
	}
	if got := stats.FetchErrors.Load(); got != 0 {
		t.Fatalf("FetchErrors = %d, want a cancellation not to be counted as transient", got)
	}
}

func TestHeadersFromRecord(t *testing.T) {
	if got := headersFromRecord(streamlet.Record{}, nil); got != nil {
		t.Fatalf("headers = %+v, want nil for a record with no metadata", got)
	}
	record := streamlet.Data("k", "v")
	record.Meta = map[string]string{"a": "1", "b": "2", " ": "blank"}
	got := headersFromRecord(record, func(streamlet.Record) map[string]string {
		return map[string]string{"b": "3", "c": "4", "": "blank"}
	})
	byKey := map[string]string{}
	for _, header := range got {
		if _, dup := byKey[header.Key]; dup {
			t.Fatalf("duplicate header %q in %+v", header.Key, got)
		}
		byKey[header.Key] = string(header.Value)
	}
	want := map[string]string{"a": "1", "b": "3", "c": "4"}
	if len(byKey) != len(want) {
		t.Fatalf("headers = %+v, want %+v (blank keys dropped)", byKey, want)
	}
	for k, v := range want {
		if byKey[k] != v {
			t.Fatalf("header %q = %q, want %q (the Headers hook wins over meta)", k, byKey[k], v)
		}
	}
}
