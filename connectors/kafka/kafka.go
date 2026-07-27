package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Message struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       []byte            `json:"key,omitempty"`
	Value     []byte            `json:"value,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

type SourceConfig struct {
	Brokers       []string
	Topics        []string
	ConsumerGroup string
	ClientID      string
	Decode        func(Message) (streamlet.Record, error)
	Options       []kgo.Opt
}

type SinkConfig struct {
	Brokers   []string
	Topic     string
	TopicFunc func(streamlet.Record) string
	ClientID  string
	Key       func(streamlet.Record) []byte
	Encode    func(streamlet.Record) ([]byte, error)
	Headers   func(streamlet.Record) map[string]string
	Options   []kgo.Opt
}

type kafkaClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

var newClient = func(opts ...kgo.Opt) (kafkaClient, error) {
	return kgo.NewClient(opts...)
}

func NewSource(name string, cfg *SourceConfig) streamlet.Source {
	if cfg == nil {
		cfg = &SourceConfig{}
	}
	decode := cfg.Decode
	if decode == nil {
		decode = defaultDecode
	}
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		client, err := newKafkaSourceClient(cfg)
		if err != nil {
			return err
		}
		defer client.Close()

		for {
			fetches := client.PollFetches(ctx)
			if err := ctx.Err(); err != nil {
				return err
			}
			for _, fetch := range fetches {
				for _, topic := range fetch.Topics {
					for _, partition := range topic.Partitions {
						if partition.Err != nil {
							return partition.Err
						}
						for _, record := range partition.Records {
							message := messageFromKafkaRecord(record, topic.Topic, partition.Partition)
							emitted, err := decode(message)
							if err != nil {
								return err
							}
							if emitted.Timestamp.IsZero() {
								emitted.Timestamp = message.Timestamp
							}
							if emitted.Meta == nil {
								emitted.Meta = make(map[string]string)
							}
							emitted.Meta["connector"] = "kafka"
							emitted.Meta["topic"] = message.Topic
							emitted.Meta["partition"] = fmt.Sprint(message.Partition)
							emitted.Meta["offset"] = fmt.Sprint(message.Offset)
							for k, v := range message.Headers {
								emitted.Meta["header."+k] = v
							}
							if err := emit(emitted); err != nil {
								return err
							}
							if cfg.ConsumerGroup != "" {
								if err := client.CommitRecords(ctx, record); err != nil {
									return err
								}
							}
						}
					}
				}
			}
		}
	})
}

type Sink struct {
	name      string
	cfg       *SinkConfig
	encode    func(streamlet.Record) ([]byte, error)
	key       func(streamlet.Record) []byte
	headers   func(streamlet.Record) map[string]string
	once      sync.Once
	client    kafkaClient
	clientErr error
}

func NewSink(name string, cfg *SinkConfig) *Sink {
	if cfg == nil {
		cfg = &SinkConfig{}
	}
	encode := cfg.Encode
	if encode == nil {
		encode = defaultEncode
	}
	keyFn := cfg.Key
	if keyFn == nil {
		keyFn = func(record streamlet.Record) []byte {
			return []byte(record.Key)
		}
	}
	return &Sink{name: name, cfg: cfg, encode: encode, key: keyFn, headers: cfg.Headers}
}

func (s *Sink) Name() string {
	return s.name
}

func (s *Sink) Consume(ctx context.Context, record streamlet.Record) error {
	client, err := s.kafkaClient()
	if err != nil {
		return err
	}
	topic := s.cfg.Topic
	if s.cfg.TopicFunc != nil {
		topic = s.cfg.TopicFunc(record)
	}
	if topic == "" {
		return errors.New("streamlet kafka: topic is required")
	}
	value, err := s.encode(record)
	if err != nil {
		return err
	}
	msg := &kgo.Record{
		Topic:   topic,
		Key:     s.key(record),
		Value:   value,
		Headers: headersFromRecord(record, s.headers),
	}
	if !record.Timestamp.IsZero() {
		msg.Timestamp = record.Timestamp
	}
	results := client.ProduceSync(ctx, msg)
	_, err = results.First()
	return err
}

func (s *Sink) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

func (s *Sink) kafkaClient() (kafkaClient, error) {
	s.once.Do(func() {
		s.client, s.clientErr = newKafkaSinkClient(s.cfg)
	})
	return s.client, s.clientErr
}

func newKafkaSourceClient(cfg *SourceConfig) (kafkaClient, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("streamlet kafka: brokers are required")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("streamlet kafka: topics are required")
	}
	opts := append([]kgo.Opt{kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(cfg.Topics...), kgo.ClientID(defaultClientID(cfg.ClientID))}, cfg.Options...)
	if cfg.ConsumerGroup != "" {
		opts = append(opts, kgo.ConsumerGroup(cfg.ConsumerGroup), kgo.DisableAutoCommit())
	}
	return newClient(opts...)
}

func newKafkaSinkClient(cfg *SinkConfig) (kafkaClient, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("streamlet kafka: brokers are required")
	}
	opts := append([]kgo.Opt{kgo.SeedBrokers(cfg.Brokers...), kgo.ClientID(defaultClientID(cfg.ClientID))}, cfg.Options...)
	return newClient(opts...)
}

func messageFromKafkaRecord(record *kgo.Record, topic string, partition int32) Message {
	msg := Message{
		Topic:     topic,
		Partition: partition,
		Offset:    record.Offset,
		Key:       append([]byte(nil), record.Key...),
		Value:     append([]byte(nil), record.Value...),
		Timestamp: time.Time(record.Timestamp),
	}
	if len(record.Headers) > 0 {
		msg.Headers = make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			msg.Headers[header.Key] = string(header.Value)
		}
	}
	return msg
}

func defaultDecode(message Message) (streamlet.Record, error) {
	record := streamlet.Data(string(message.Key), append([]byte(nil), message.Value...))
	record.Timestamp = message.Timestamp
	if record.Meta == nil {
		record.Meta = make(map[string]string)
	}
	return record, nil
}

func defaultEncode(record streamlet.Record) ([]byte, error) {
	switch value := record.Value.(type) {
	case nil:
		return nil, nil
	case []byte:
		return append([]byte(nil), value...), nil
	case string:
		return []byte(value), nil
	default:
		return json.Marshal(value)
	}
}

func headersFromRecord(record streamlet.Record, headersFn func(streamlet.Record) map[string]string) []kgo.RecordHeader {
	headers := map[string]string{}
	maps.Copy(headers, record.Meta)
	if headersFn != nil {
		maps.Copy(headers, headersFn(record))
	}
	if len(headers) == 0 {
		return nil
	}
	out := make([]kgo.RecordHeader, 0, len(headers))
	for k, v := range headers {
		if strings.TrimSpace(k) == "" {
			continue
		}
		out = append(out, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return out
}

func defaultClientID(id string) string {
	if id != "" {
		return id
	}
	return "streamlet"
}
