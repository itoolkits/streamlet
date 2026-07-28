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
