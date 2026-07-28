package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strconv"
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
	// CommitInterval controls how often marked offsets are committed in the
	// background. Defaults to DefaultCommitInterval.
	CommitInterval time.Duration
	Options        []kgo.Opt
}

// DefaultCommitInterval matches franz-go's own default and keeps the source off
// the per-record commit path.
const DefaultCommitInterval = 5 * time.Second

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
	MarkCommitRecords(rs ...*kgo.Record)
	CommitUncommittedOffsets(ctx context.Context) error
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	Flush(ctx context.Context) error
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

		grouped := cfg.ConsumerGroup != ""
		if grouped {
			// Marks are autocommitted in the background; flush the last ones on the
			// way out so a graceful stop does not replay the final batch.
			defer func() {
				commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitInterval(cfg))
				defer cancel()
				_ = client.CommitUncommittedOffsets(commitCtx)
			}()
		}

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
							emitted.Meta["partition"] = strconv.FormatInt(int64(message.Partition), 10)
							emitted.Meta["offset"] = strconv.FormatInt(message.Offset, 10)
							for k, v := range message.Headers {
								emitted.Meta["header."+k] = v
							}
							if err := emit(emitted); err != nil {
								return err
							}
							if grouped {
								// Mark only: franz-go's autocommit picks marks up on its
								// own interval, so a crash replays the batch instead of
								// dropping it (at-least-once).
								client.MarkCommitRecords(record)
							}
						}
					}
				}
			}
		}
	})
}

type Sink struct {
	name    string
	cfg     *SinkConfig
	encode  func(streamlet.Record) ([]byte, error)
	key     func(streamlet.Record) []byte
	headers func(streamlet.Record) map[string]string

	mu        sync.Mutex
	client    kafkaClient
	clientErr error

	// produceErr holds the first error a produce promise reported. Produces are
	// enqueued asynchronously, so a broker failure cannot be returned by the
	// record that caused it; it surfaces on the next Consume, Flush or Close
	// instead of being dropped.
	produceMu  sync.Mutex
	produceErr error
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
	// A produce that already failed means the sink is broken; report it before
	// enqueueing more work so the pipeline stops instead of buffering into a
	// broker it cannot reach.
	if err := s.takeProduceErr(); err != nil {
		return err
	}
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
	// Async produce: ProduceSync blocked every record on a broker round trip,
	// which caps the sink at one record per RTT and defeats franz-go's batching.
	client.Produce(ctx, msg, s.recordProduceResult)
	return nil
}

// recordProduceResult keeps the first produce failure. Later ones are dropped:
// once one batch failed the pipeline is already going down, and the first error
// is the one that explains why.
func (s *Sink) recordProduceResult(_ *kgo.Record, err error) {
	if err == nil {
		return
	}
	s.produceMu.Lock()
	defer s.produceMu.Unlock()
	if s.produceErr == nil {
		s.produceErr = err
	}
}

// takeProduceErr returns the pending produce error and clears it, so a single
// failure is reported exactly once rather than pinning the sink forever.
func (s *Sink) takeProduceErr() error {
	s.produceMu.Lock()
	defer s.produceMu.Unlock()
	err := s.produceErr
	s.produceErr = nil
	return err
}

// Flush implements streamlet.Flusher: the runtime calls it once no further
// record can reach the sink, so buffered produces land before Close.
func (s *Sink) Flush(ctx context.Context) error {
	client, err := s.currentClient()
	if err != nil || client == nil {
		return err
	}
	if err := client.Flush(ctx); err != nil {
		return err
	}
	return s.takeProduceErr()
}

// Close implements streamlet.Closer. It flushes first so a caller that skips
// Flush does not silently discard the records still sitting in the producer's
// buffers.
func (s *Sink) Close(ctx context.Context) error {
	client, err := s.currentClient()
	if err != nil || client == nil {
		return err
	}
	flushErr := client.Flush(ctx)
	client.Close()
	if flushErr != nil {
		return flushErr
	}
	return s.takeProduceErr()
}

// currentClient returns the client only if Consume already built one, so Close
// on an unused sink is a no-op rather than a dial.
func (s *Sink) currentClient() (kafkaClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.client, s.clientErr
}

func (s *Sink) kafkaClient() (kafkaClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != nil || s.clientErr != nil {
		return s.client, s.clientErr
	}
	s.client, s.clientErr = newKafkaSinkClient(s.cfg)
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
		// AutoCommitMarks is the at-least-once shape: only records the source has
		// already handed downstream get marked, and autocommit ships the marks in
		// the background instead of blocking every record on a broker round-trip.
		opts = append(opts,
			kgo.ConsumerGroup(cfg.ConsumerGroup),
			kgo.AutoCommitMarks(),
			kgo.AutoCommitInterval(commitInterval(cfg)),
		)
	}
	return newClient(opts...)
}

// commitInterval resolves the effective autocommit interval for cfg.
func commitInterval(cfg *SourceConfig) time.Duration {
	if cfg.CommitInterval > 0 {
		return cfg.CommitInterval
	}
	return DefaultCommitInterval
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
		Timestamp: record.Timestamp,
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
	// No Meta map here: NewSource fills one in with the connector/topic/offset
	// entries right after, so allocating an empty one per record was pure garbage.
	record := streamlet.Data(string(message.Key), append([]byte(nil), message.Value...))
	record.Timestamp = message.Timestamp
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
