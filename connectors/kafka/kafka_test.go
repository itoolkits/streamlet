package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeKafkaClient struct {
	fetches    []kgo.Fetches
	commitErr  error
	produceErr error
	polls      int
	commits    int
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

func (f *fakeKafkaClient) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	f.commits += len(rs)
	return f.commitErr
}

func (f *fakeKafkaClient) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.produced = append(f.produced, rs...)
	results := make(kgo.ProduceResults, len(rs))
	for i, record := range rs {
		results[i] = kgo.ProduceResult{Record: record, Err: f.produceErr}
	}
	return results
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

func TestSourceEmitsRecordsAndCommits(t *testing.T) {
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
	if client.commits != 1 {
		t.Fatalf("commits = %d", client.commits)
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
	if len(client.produced) != 1 {
		t.Fatalf("produced = %d", len(client.produced))
	}
	if got := client.produced[0].Topic; got != "events" {
		t.Fatalf("topic = %q", got)
	}
}
