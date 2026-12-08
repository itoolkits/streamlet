package syslog

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

func TestParse(t *testing.T) {
	record, err := Parse([]byte("<34>Oct 11 22:14:15 host app: hello"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got, want := record.Meta["pri"], "34"; got != want {
		t.Fatalf("pri = %q, want %q", got, want)
	}
	if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
		t.Fatalf("value = %v, want %v", got, want)
	}
	if got, want := record.Meta["connector"], "syslog"; got != want {
		t.Fatalf("connector = %q, want %q", got, want)
	}
}

func TestParseTimestamps(t *testing.T) {
	t.Run("rfc3164", func(t *testing.T) {
		record, err := Parse([]byte("<34>Oct 11 22:14:15 host app: hello"))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		want := time.Date(time.Now().Year(), time.October, 11, 22, 14, 15, 0, time.Local)
		if !record.Timestamp.Equal(want) {
			t.Fatalf("timestamp = %v, want %v", record.Timestamp, want)
		}
		// The value stays the message with the PRI stripped.
		if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
			t.Fatalf("value = %v, want %v", got, want)
		}
	})
	t.Run("rfc3164 space padded day", func(t *testing.T) {
		record, err := Parse([]byte("<13>Jan  2 03:04:05 host app: hello"))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		want := time.Date(time.Now().Year(), time.January, 2, 3, 4, 5, 0, time.Local)
		if !record.Timestamp.Equal(want) {
			t.Fatalf("timestamp = %v, want %v", record.Timestamp, want)
		}
	})
	t.Run("rfc5424", func(t *testing.T) {
		record, err := Parse([]byte("<165>1 2003-10-11T22:14:15.003Z mymachine.example.com su - ID47 - msg"))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		want := time.Date(2003, time.October, 11, 22, 14, 15, 3_000_000, time.UTC)
		if !record.Timestamp.Equal(want) {
			t.Fatalf("timestamp = %v, want %v", record.Timestamp, want)
		}
	})
	t.Run("rfc5424 nil timestamp", func(t *testing.T) {
		record, err := Parse([]byte("<165>1 - mymachine.example.com su - ID47 - msg"))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if !record.Timestamp.IsZero() {
			t.Fatalf("timestamp = %v, want zero", record.Timestamp)
		}
	})
	t.Run("no timestamp", func(t *testing.T) {
		record, err := Parse([]byte("just a line"))
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if !record.Timestamp.IsZero() {
			t.Fatalf("timestamp = %v, want zero", record.Timestamp)
		}
	})
}

func TestParseRejectsInvalidPRI(t *testing.T) {
	for _, message := range []string{"<192>too big", "<999>way too big", "<abc>not a number", "<-1>negative"} {
		if _, err := Parse([]byte(message)); err == nil {
			t.Fatalf("Parse(%q) = nil error, want a PRI range error", message)
		}
	}
	for _, message := range []string{"<0>lowest", "<191>highest"} {
		if _, err := Parse([]byte(message)); err != nil {
			t.Fatalf("Parse(%q) = %v, want it accepted", message, err)
		}
	}
}

func TestUDPSourceSkipsUndecodableDatagram(t *testing.T) {
	addr := freeAddr(t, "udp")
	stats := &SourceStats{}
	var rejected [][]byte
	source := NewSource("syslog", &SourceConfig{
		Network:       "udp",
		Addr:          addr,
		Stats:         stats,
		OnDecodeError: func(data []byte, err error) { rejected = append(rejected, data) },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	// An unconnected socket on purpose: a connected one surfaces the ICMP
	// port-unreachable from the first datagram as an error on the next write,
	// while the source goroutine may still be binding.
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen packet: %v", err)
	}
	defer conn.Close()
	target, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve target: %v", err)
	}

	// The source may not be listening yet, so keep sending until it answers.
	deadline := time.Now().Add(2 * time.Second)
	for stats.DecodeErrors.Load() == 0 && time.Now().Before(deadline) {
		if _, err := conn.WriteTo([]byte("<999>bad"), target); err != nil {
			t.Fatalf("write: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if stats.DecodeErrors.Load() == 0 {
		t.Fatal("decode error was never counted")
	}

	for {
		if _, err := conn.WriteTo([]byte("<34>Oct 11 22:14:15 host app: hello"), target); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case record := <-records:
			if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
				t.Fatalf("value = %v, want %v", got, want)
			}
			if record.Meta["transport"] != "udp" {
				t.Fatalf("transport meta = %q", record.Meta["transport"])
			}
			if record.Timestamp.IsZero() {
				t.Fatal("timestamp was not filled in")
			}
			if len(rejected) == 0 || string(rejected[0]) != "<999>bad" {
				t.Fatalf("decode error callback saw %q", rejected)
			}
			cancel()
			select {
			case err := <-errs:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatalf("source returned: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("source did not stop")
			}
			return
		case err := <-errs:
			t.Fatalf("source returned early: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestTCPSourceSkipsUndecodableLineAndKeepsConnection(t *testing.T) {
	addr := freeAddr(t, "tcp")
	stats := &SourceStats{}
	source := NewSource("syslog", &SourceConfig{Network: "tcp", Addr: addr, Stats: stats})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	conn := dialTCP(t, addr)
	defer conn.Close()
	if _, err := conn.Write([]byte("<999>bad\n<34>Oct 11 22:14:15 host app: hello\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case record := <-records:
		if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
			t.Fatalf("value = %v, want %v", got, want)
		}
		if record.Meta["transport"] != "tcp" {
			t.Fatalf("transport meta = %q", record.Meta["transport"])
		}
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the decodable line")
	}
	if got := stats.DecodeErrors.Load(); got != 1 {
		t.Fatalf("DecodeErrors = %d, want 1", got)
	}
}

func TestTCPSourcePropagatesEmitError(t *testing.T) {
	addr := freeAddr(t, "tcp")
	source := NewSource("syslog", &SourceConfig{Network: "tcp", Addr: addr})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boom := errors.New("downstream is gone")
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(streamlet.Record) error { return boom })
	}()

	conn := dialTCP(t, addr)
	defer conn.Close()
	if _, err := conn.Write([]byte("<34>Oct 11 22:14:15 host app: hello\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case err := <-errs:
		if !errors.Is(err, boom) {
			t.Fatalf("source returned %v, want %v", err, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("emit error did not reach the source")
	}
}

func TestTCPSourceClosesConnectionsOnCancel(t *testing.T) {
	addr := freeAddr(t, "tcp")
	source := NewSource("syslog", &SourceConfig{Network: "tcp", Addr: addr})
	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(streamlet.Record) error { return nil })
	}()

	// An idle connection is blocked in a read; the source has to close it, or it
	// would wait for the peer forever.
	conn := dialTCP(t, addr)
	defer conn.Close()
	cancel()
	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("source returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("source did not stop with an idle connection open")
	}
}

func TestTCPSourceBoundsConnections(t *testing.T) {
	addr := freeAddr(t, "tcp")
	source := NewSource("syslog", &SourceConfig{Network: "tcp", Addr: addr, MaxConnections: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	first := dialTCP(t, addr)
	defer first.Close()
	second := dialTCP(t, addr)
	defer second.Close()
	if _, err := second.Write([]byte("<34>Oct 11 22:14:15 host app: hello\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case record := <-records:
		t.Fatalf("second connection served while the only slot was taken: %+v", record)
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	// Freeing the slot lets the queued connection through.
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}
	select {
	case record := <-records:
		if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
			t.Fatalf("value = %v, want %v", got, want)
		}
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("queued connection was never served")
	}
}

func freeAddr(t *testing.T, network string) string {
	t.Helper()
	if strings.HasPrefix(network, "udp") {
		conn, err := net.ListenPacket(network, "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen packet: %v", err)
		}
		addr := conn.LocalAddr().String()
		if err := conn.Close(); err != nil {
			t.Fatalf("close probe socket: %v", err)
		}
		return addr
	}
	listener, err := net.Listen(network, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close probe listener: %v", err)
	}
	return addr
}

func dialTCP(t *testing.T, addr string) net.Conn {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			return conn
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
