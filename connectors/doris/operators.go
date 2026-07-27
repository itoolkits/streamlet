package doris

import streamlet "github.com/itoolkits/streamlet"

// ToDoris attaches a Doris Stream Load sink to a typed stream.
func ToDoris[T any](stream streamlet.Stream[T], name string, cfg *SinkConfig, opts ...streamlet.NodeOption) *streamlet.Builder {
	return stream.Sink(name, NewSink(name, cfg), opts...)
}

// ToDorisRecords attaches a Doris Stream Load sink to a record stream.
func ToDorisRecords(stream streamlet.Stream[streamlet.Record], name string, cfg *SinkConfig, opts ...streamlet.NodeOption) *streamlet.Builder {
	return stream.Sink(name, NewSink(name, cfg), opts...)
}
