package udp

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

func TestSinkWritesDatagram(t *testing.T) {
	addr := freeUDPAddr(t)
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve addr: %v", err)
	}
	listener, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer listener.Close()

	sink := NewSink("udp-sink", &SinkConfig{Addr: listener.LocalAddr().String()})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "hello")); err != nil {
		t.Fatalf("consume: %v", err)
	}

	buf := make([]byte, 32)
	if err := listener.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	n, _, err := listener.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read udp: %v", err)
	}
	if got, want := string(buf[:n]), "hello"; got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
}

// TestSinkReusesOneSocket pins the connection reuse: the sink used to resolve,
// dial and close per record, so every datagram left from a different local port.
// Sharing one socket means the receiver sees a single source address, and Close
// is what releases it.
func TestSinkReusesOneSocket(t *testing.T) {
	listener, err := net.ListenUDP("udp", mustResolveUDP(t, "127.0.0.1:0"))
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer listener.Close()

	sink := NewSink("udp-sink", &SinkConfig{Addr: listener.LocalAddr().String()})
	for range 3 {
		if err := sink.Consume(context.Background(), streamlet.Data("k", "hello")); err != nil {
			t.Fatalf("consume: %v", err)
		}
	}

	buf := make([]byte, 32)
	var first string
	for i := range 3 {
		if err := listener.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("set deadline: %v", err)
		}
		_, remote, err := listener.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if i == 0 {
			first = remote.String()
			continue
		}
		if remote.String() != first {
			t.Fatalf("datagram %d came from %s, want the same socket as %s", i, remote, first)
		}
	}

	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Consuming after Close must fail rather than silently dialing a new socket
	// that nothing will ever release.
	if err := sink.Consume(context.Background(), streamlet.Data("k", "hello")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("consume after close = %v, want %v", err, net.ErrClosed)
	}
	// Close is idempotent: the runtime may call it after a failed Flush.
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestSinkCloseWithoutConsumeIsANoOp(t *testing.T) {
	sink := NewSink("udp-sink", &SinkConfig{Addr: "127.0.0.1:1"})
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("close before consume: %v", err)
	}
}

func TestSinkSatisfiesLifecycleInterfaces(t *testing.T) {
	var sink any = NewSink("udp-sink", &SinkConfig{Addr: "127.0.0.1:1"})
	if _, ok := sink.(streamlet.Sink); !ok {
		t.Fatal("Sink does not implement streamlet.Sink")
	}
	if _, ok := sink.(streamlet.Closer); !ok {
		t.Fatal("Sink does not implement streamlet.Closer")
	}
}

func mustResolveUDP(t *testing.T, addr string) *net.UDPAddr {
	t.Helper()
	resolved, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve %q: %v", addr, err)
	}
	return resolved
}

func TestSourceReadsDatagram(t *testing.T) {
	addr := freeUDPAddr(t)
	source := NewSource("udp-source", &SourceConfig{Addr: addr})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	target, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve target: %v", err)
	}
	// An unconnected socket is used on purpose: a connected one surfaces the ICMP
	// port-unreachable as a write error while the source goroutine is still binding.
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer conn.Close()

	deadline := time.After(5 * time.Second)
	for {
		if _, err := conn.WriteTo([]byte("message"), target); err != nil {
			t.Fatalf("write udp: %v", err)
		}
		select {
		case record := <-records:
			if got, want := record.Value, "message"; got != want {
				t.Fatalf("value = %v, want %v", got, want)
			}
			if record.Meta["transport"] != "udp" {
				t.Fatalf("transport meta = %q", record.Meta["transport"])
			}
			if record.Meta["remote_addr"] == "" {
				t.Fatal("missing remote_addr meta")
			}
			cancel()
			select {
			case err := <-errs:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatalf("source returned: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("source did not stop")
			}
			return
		case <-deadline:
			t.Fatal("timed out waiting for udp record")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func freeUDPAddr(t *testing.T) string {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("resolve free addr: %v", err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		t.Fatalf("listen free addr: %v", err)
	}
	defer conn.Close()
	return conn.LocalAddr().String()
}
