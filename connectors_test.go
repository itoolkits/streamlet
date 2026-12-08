package streamlet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestWriterSinkEncodesRecord(t *testing.T) {
	var buf bytes.Buffer
	sink := WriterSink("writer", &buf, func(record Record) ([]byte, error) {
		return json.Marshal(record)
	})
	if err := sink.Consume(context.Background(), Data("k", 42)); err != nil {
		t.Fatalf("consume record: %v", err)
	}
	if !strings.Contains(buf.String(), "42") {
		t.Fatalf("buffer = %q", buf.String())
	}
}

func TestSliceSourceEmitsAllValues(t *testing.T) {
	values := []int{1, 2, 3}
	source := SliceSource("slice", values, func(value int) string {
		return "k"
	})
	var out []int
	if err := source.Run(context.Background(), func(record Record) error {
		out = append(out, record.Value.(int))
		return nil
	}); err != nil {
		t.Fatalf("run slice source: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("output length = %d, want 3", len(out))
	}
}

func TestRouteToClonesTargets(t *testing.T) {
	record := RouteTo(Data("k", 1), "a", "b")
	if len(record.RouteTo) != 2 {
		t.Fatalf("route targets = %v", record.RouteTo)
	}
	copyRecord := record.Clone()
	copyRecord.RouteTo[0] = "c"
	if record.RouteTo[0] != "a" {
		t.Fatal("clone should not share route slice")
	}
}

func TestTickerSourceStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := TickerSource("tick", 5*time.Millisecond, func(ts time.Time) Record {
		return Data("tick", ts.UnixNano())
	})
	count := 0
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_ = source.Run(ctx, func(record Record) error {
		count++
		return nil
	})
	if count == 0 {
		t.Fatal("ticker source did not emit any records")
	}
}

func TestTCPSourceCanDecode(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	source := TCPSource("tcp", server, func(data []byte) (Record, error) {
		return Data("tcp", string(data)), nil
	})
	go func() {
		_, _ = client.Write([]byte("hello\n"))
		client.Close()
	}()
	var got string
	if err := source.Run(context.Background(), func(record Record) error {
		got = record.Value.(string)
		return nil
	}); err != nil {
		t.Fatalf("tcp source: %v", err)
	}
	if got != "hello" {
		t.Fatalf("decoded value = %q", got)
	}
}

// TestTCPSourceStopsOnCancel: Scan blocks inside Read, which nothing but
// closing the connection interrupts, so a cancelled pipeline used to wait for
// the peer to hang up.
func TestTCPSourceStopsOnCancel(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	source := TCPSource("tcp", server, func(data []byte) (Record, error) {
		return Data("tcp", string(data)), nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- source.Run(ctx, func(Record) error { return nil })
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("tcp source = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tcp source did not stop after cancel")
	}
}
