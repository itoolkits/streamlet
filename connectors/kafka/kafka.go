package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	// OnDecodeError, when set, is called for every record whose Decode failed.
	// The source skips that record either way; the callback only decides who
	// learns about it. It must not block for long: it runs on the poll goroutine.
	OnDecodeError func(Message, error)
	// OnFetchError, when set, is called for every per-partition fetch error.
	// Those errors are transient (leader elections and the like), so the source
	// keeps polling; the callback is how they become visible. It must not block.
	OnFetchError func(topic string, partition int32, err error)
	// Stats, when set, receives the counters for the records and partitions the
	// source had to skip. NewSource still returns a plain streamlet.Source, so a
	// caller that wants the numbers passes its own counter block in here.
	Stats   *SourceStats
	Options []kgo.Opt
}

// SourceStats counts what a source had to drop to stay alive. The counters are
// cumulative for the lifetime of the process and safe for concurrent use.
type SourceStats struct {
	// DecodeErrors counts records whose Decode returned an error. They are
	// skipped (and, with a consumer group, marked) rather than stopping the job.
	DecodeErrors atomic.Int64
	// FetchErrors counts per-partition fetch errors franz-go reported. The next
	// poll retries the partition, so the same partition can be counted repeatedly.
	FetchErrors atomic.Int64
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
	CommitMarkedOffsets(ctx context.Context) error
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
			// The loop advances marks, not uncommitted offsets, so the shutdown
			// commit has to ask for the marks: CommitUncommittedOffsets would
			// commit offsets past records that were never emitted. Marks are
			// autocommitted in the background; this flushes the last ones on the
			// way out so a graceful stop does not replay the final batch.
			defer func() {
				commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitInterval(cfg))
				defer cancel()
				_ = client.CommitMarkedOffsets(commitCtx)
			}()
		}

		stats := cfg.Stats
		if stats == nil {
			stats = &SourceStats{}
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
							// A per-partition fetch error is usually transient (leader
							// election, coordinator change) and franz-go keeps retrying
							// on the next poll, so the source must not die on it. A
							// client that is gone or a cancelled context is a different
							// story and still stops the source.
							if errors.Is(partition.Err, context.Canceled) || errors.Is(partition.Err, context.DeadlineExceeded) {
								return partition.Err
							}
							if errors.Is(partition.Err, kgo.ErrClientClosed) {
								return partition.Err
							}
							stats.FetchErrors.Add(1)
							if cfg.OnFetchError != nil {
								cfg.OnFetchError(topic.Topic, partition.Partition, partition.Err)
							}
							continue
						}
						for _, record := range partition.Records {
							message := messageFromKafkaRecord(record, topic.Topic, partition.Partition)
							emitted, err := decode(message)
							if err != nil {
								// One malformed record must not take the job down: skip
								// it, report it, and keep the offsets moving so the
								// partition does not replay the same poison record
								// forever.
								stats.DecodeErrors.Add(1)
								if cfg.OnDecodeError != nil {
									cfg.OnDecodeError(message, err)
								}
								if grouped {
									client.MarkCommitRecords(record)
								}
								continue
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
	// drained records that Flush already drained the producer's buffers, so Close
	// does not pay for a second full drain on the normal shutdown path (the
	// runtime calls Flush and then Close). Consume clears it again: a record
	// produced after a Flush puts new work in the buffer that only Close can
	// deliver.
	drained bool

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
	// Whatever a previous Flush drained, this record re-opens the buffer.
	s.mu.Lock()
	s.drained = false
	s.mu.Unlock()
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
	s.mu.Lock()
	s.drained = true
	s.mu.Unlock()
	return s.takeProduceErr()
}

// Close implements streamlet.Closer. It closes the producer, draining first only
// when Flush has not already done so: a caller that skips Flush must not lose the
// records still sitting in franz-go's buffers, but the runtime's Flush-then-Close
// shutdown must not pay for two full drains.
func (s *Sink) Close(ctx context.Context) error {
	client, err := s.currentClient()
	if err != nil || client == nil {
		return err
	}
	s.mu.Lock()
	drained := s.drained
	s.mu.Unlock()
	var flushErr error
	if !drained {
		flushErr = client.Flush(ctx)
	}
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

// headersFromRecord turns a record's metadata (plus the optional Headers hook)
// into Kafka record headers. It writes straight into the slice instead of
// merging into an intermediate map: that map was allocated, filled and thrown
// away for every single record the sink produced. A key present in both still
// resolves to the Headers hook's value, as it did when maps.Copy ran second.
func headersFromRecord(record streamlet.Record, headersFn func(streamlet.Record) map[string]string) []kgo.RecordHeader {
	var extra map[string]string
	if headersFn != nil {
		extra = headersFn(record)
	}
	if len(record.Meta) == 0 && len(extra) == 0 {
		return nil
	}
	out := make([]kgo.RecordHeader, 0, len(record.Meta)+len(extra))
	for k, v := range record.Meta {
		if strings.TrimSpace(k) == "" {
			continue
		}
		if _, overridden := extra[k]; overridden {
			continue
		}
		out = append(out, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	for k, v := range extra {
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
