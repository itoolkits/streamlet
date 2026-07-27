package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestFromKafkaValueBuildsTypedSource(t *testing.T) {
	client := &fakeKafkaClient{
		fetches: []kgo.Fetches{
			{
				{
					Topics: []kgo.FetchTopic{
						{
							Topic: "orders",
							Partitions: []kgo.FetchPartition{
								{
									Partition: 2,
									Records: []*kgo.Record{
										{Key: []byte("order-1"), Value: []byte("paid"), Offset: 11, Timestamp: time.Unix(9, 0)},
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

	builder := streamlet.NewBuilder("kafka-typed")
	stream := FromKafkaValue(builder, "orders-in", &SourceConfig{
		Brokers:       []string{"127.0.0.1:9092"},
		Topics:        []string{"orders"},
		ConsumerGroup: "group",
	}, func(message Message) (string, string, error) {
		return string(message.Value), string(message.Key), nil
	})
	var got []streamlet.Record
	stream.Sink("collect", streamlet.NewSink("collect", func(ctx context.Context, record streamlet.Record) error {
		got = append(got, record.Clone())
		return nil
	}))

	job, err := builder.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(job.Nodes()) != 2 || len(job.Edges()) != 1 {
		t.Fatalf("unexpected graph: nodes=%d edges=%d", len(job.Nodes()), len(job.Edges()))
	}
	err = streamlet.NewRuntime(job).Run(context.Background())
	if !errors.Is(err, context.Canceled) && err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("records = %d", len(got))
	}
	if got[0].Key != "order-1" || got[0].Value != "paid" {
		t.Fatalf("record = %+v", got[0])
	}
	if got[0].Meta["connector"] != "kafka" || got[0].Meta["topic"] != "orders" || got[0].Meta["offset"] != "11" {
		t.Fatalf("meta = %+v", got[0].Meta)
	}
	if client.commits != 1 {
		t.Fatalf("commits = %d", client.commits)
	}
}

func TestToKafkaBuildsTypedSink(t *testing.T) {
	client := &fakeKafkaClient{}
	old := newClient
	newClient = func(opts ...kgo.Opt) (kafkaClient, error) { return client, nil }
	defer func() { newClient = old }()

	builder := streamlet.NewBuilder("kafka-out")
	stream := streamlet.FromSlice(builder, "input", []string{"hello"}, func(value string) string { return "k" })
	ToKafka(stream, "events-out", &SinkConfig{Brokers: []string{"127.0.0.1:9092"}, Topic: "events"})
	job, err := builder.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(job.Nodes()) != 2 || len(job.Edges()) != 1 {
		t.Fatalf("unexpected graph: nodes=%d edges=%d", len(job.Nodes()), len(job.Edges()))
	}
	if err := streamlet.NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.produced) != 1 {
		t.Fatalf("produced = %d", len(client.produced))
	}
	if got := client.produced[0].Topic; got != "events" {
		t.Fatalf("topic = %q", got)
	}
	if string(client.produced[0].Key) != "k" || string(client.produced[0].Value) != "hello" {
		t.Fatalf("record = key:%q value:%q", client.produced[0].Key, client.produced[0].Value)
	}
}
