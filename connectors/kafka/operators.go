package kafka

import (
	"errors"

	streamlet "github.com/itoolkits/streamlet"
)

// FromKafka adds a Kafka source to the builder and returns a record stream.
func FromKafka(builder *streamlet.Builder, name string, cfg *SourceConfig, opts ...streamlet.NodeOption) streamlet.Stream[streamlet.Record] {
	return streamlet.FromSource[streamlet.Record](builder, name, NewSource(name, cfg), opts...)
}

// FromKafkaValue adds a Kafka source that decodes Kafka messages into typed stream values.
func FromKafkaValue[T any](builder *streamlet.Builder, name string, cfg *SourceConfig, decode func(Message) (T, string, error), opts ...streamlet.NodeOption) streamlet.Stream[T] {
	if cfg == nil {
		cfg = &SourceConfig{}
	} else {
		clone := *cfg
		cfg = &clone
	}
	cfg.Decode = func(message Message) (streamlet.Record, error) {
		if decode == nil {
			return streamlet.Record{}, errors.New("streamlet kafka: typed decode is required")
		}
		value, key, err := decode(message)
		if err != nil {
			return streamlet.Record{}, err
		}
		return streamlet.DataAt(key, value, message.Timestamp), nil
	}
	return streamlet.FromSource[T](builder, name, NewSource(name, cfg), opts...)
}

// ToKafka attaches a Kafka sink to a typed stream.
func ToKafka[T any](stream streamlet.Stream[T], name string, cfg *SinkConfig, opts ...streamlet.NodeOption) *streamlet.Builder {
	return stream.Sink(name, NewSink(name, cfg), opts...)
}

// ToKafkaRecords attaches a Kafka sink to a record stream.
func ToKafkaRecords(stream streamlet.Stream[streamlet.Record], name string, cfg *SinkConfig, opts ...streamlet.NodeOption) *streamlet.Builder {
	return stream.Sink(name, NewSink(name, cfg), opts...)
}
