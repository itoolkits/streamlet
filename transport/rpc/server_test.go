package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

// TestServerShutdownClosesTheListenerAndTheConnections pins K-11: Serve used to
// return on the first Accept error and leave every accepted connection running
// with nobody tracking them.
func TestServerShutdownClosesTheListenerAndTheConnections(t *testing.T) {
	accepter := &countingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(accepter)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	if err := pool.Send(context.Background(), instance, envelope("sink")); err != nil {
		t.Fatalf("send before shutdown: %v", err)
	}
	if got := server.tracked(); got != 1 {
		t.Fatalf("server tracks %d connections, want the accepted one", got)
	}

	done := make(chan struct{})
	go func() {
		server.Shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return")
	}

	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Serve() = %v, want nil after Shutdown", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after Shutdown")
	}
	if got := server.tracked(); got != 0 {
		t.Fatalf("server still tracks %d connections after Shutdown", got)
	}
	// The listener is closed, so the address no longer accepts.
	if conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second); err == nil {
		_ = conn.Close()
		t.Fatal("the listener still accepts after Shutdown")
	}
	// Shutdown is idempotent.
	server.Shutdown()
}

// TestServerShutdownWaitsForAnInFlightCall documents the drain: net/rpc's
// ServeConn only returns once the calls it already accepted have answered, so
// Shutdown closing a connection is not enough on its own — it has to wait for the
// handler too, and it does.
func TestServerShutdownWaitsForAnInFlightCall(t *testing.T) {
	release := make(chan struct{})
	accepter := &blockingAccepter{release: release}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(accepter)
	go func() { _ = server.Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	// The first call parks inside Accept, so the connection is definitely live.
	first := make(chan error, 1)
	go func() { first <- pool.Send(context.Background(), instance, envelope("sink")) }()
	deadline := time.After(2 * time.Second)
	for accepter.count() == 0 {
		select {
		case <-deadline:
			t.Fatal("the server never reached Accept")
		case <-time.After(time.Millisecond):
		}
	}

	shutdown := make(chan struct{})
	go func() {
		server.Shutdown()
		close(shutdown)
	}()
	// The connection is closed, but the handler is still running, so Shutdown
	// waits rather than leaking the goroutine.
	select {
	case <-shutdown:
		t.Fatal("Shutdown returned while a call was still in flight")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case <-shutdown:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return after the in-flight call finished")
	}
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("the in-flight call did not return after Shutdown")
	}
	if got := server.tracked(); got != 0 {
		t.Fatalf("server still tracks %d connections after Shutdown", got)
	}
}

// TestServerMaxConnsRefusesBeyondTheLimit pins the connection cap: a connection
// accepted past the limit is closed immediately instead of piling up.
func TestServerMaxConnsRefusesBeyondTheLimit(t *testing.T) {
	accepter := &countingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(accepter)
	server.MaxConns = 1
	go func() { _ = server.Serve(listener) }()
	defer server.Shutdown()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	if err := pool.Send(context.Background(), instance, envelope("sink")); err != nil {
		t.Fatalf("send within the limit: %v", err)
	}
	if got := server.tracked(); got != 1 {
		t.Fatalf("server tracks %d connections, want 1", got)
	}

	// A second connection is over the limit, so it is closed without being served.
	second, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer second.Close()
	if err := second.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("read deadline: %v", err)
	}
	buf := make([]byte, 1)
	if _, err := second.Read(buf); err == nil {
		t.Fatal("the connection past MaxConns stayed open")
	}
	if got := server.tracked(); got != 1 {
		t.Fatalf("server tracks %d connections, want the refused one not tracked", got)
	}
	if got := accepter.count(); got != 1 {
		t.Fatalf("accepted %d records, want only the one inside the limit", got)
	}
}

// TestServerServeReturnsTheListenerError keeps the pre-shutdown behaviour: a
// listener that fails on its own is still an error, not a clean stop.
func TestServerServeReturnsTheListenerError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(&countingAccepter{})
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	// Give Serve a moment to reach Accept before the listener is closed under it.
	time.Sleep(20 * time.Millisecond)
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	select {
	case err := <-served:
		if err == nil {
			t.Fatal("Serve() = nil after the listener failed, want the listener error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after the listener closed")
	}
}

// TestServerServeOnAStoppedServerReturnsImmediately covers a Shutdown that lands
// before Serve starts.
func TestServerServeOnAStoppedServerReturnsImmediately(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(&countingAccepter{})
	server.Shutdown()
	if err := server.Serve(listener); err != nil {
		t.Fatalf("Serve() = %v, want nil on a server that already shut down", err)
	}
}

func envelope(to string) streamlet.RecordEnvelope {
	return streamlet.RecordEnvelope{Job: "j", From: "source", To: to, Record: streamlet.Data("k", 1)}
}

func (s *Server) tracked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}
