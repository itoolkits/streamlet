package rpc

import (
	"context"
	"errors"
	"io"
	"net"
	stdrpc "net/rpc"
	"sync"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

// blackholeAddr is an address that accepts no connection and, being in the
// documentation-only range, does not resolve to anything on the network either, so
// a dial there hangs until it is timed out.
const blackholeAddr = "192.0.2.1:9"

func TestClientPoolDialTimeoutDoesNotBlockOtherPeers(t *testing.T) {
	accepter := &countingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	pool.DialTimeout = time.Second
	defer pool.Close()

	// A peer that never answers used to hold the pool mutex for the OS connect
	// timeout, stalling every send to every other peer.
	stuck := make(chan error, 1)
	go func() {
		stuck <- pool.Send(context.Background(), cluster.ServiceInstance{ID: "dead", RPCAddr: blackholeAddr},
			streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", 1)})
	}()
	time.Sleep(50 * time.Millisecond)

	healthy := cluster.ServiceInstance{ID: "live", RPCAddr: listener.Addr().String()}
	done := make(chan error, 1)
	go func() {
		done <- pool.Send(context.Background(), healthy, streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", 2)})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("send to the healthy peer: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send to a healthy peer blocked behind an unreachable one")
	}

	select {
	case err := <-stuck:
		if err == nil {
			t.Fatal("send to an unreachable peer = nil error, want the dial timeout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("dial to an unreachable peer never timed out")
	}
}

func TestClientPoolAppliesDefaultCallTimeout(t *testing.T) {
	// A peer that accepts the connection and then never replies: without a default
	// timeout the send parks forever.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
	}()

	pool := NewClientPool()
	pool.CallTimeout = 200 * time.Millisecond
	defer pool.Close()

	start := time.Now()
	err = pool.Send(context.Background(), cluster.ServiceInstance{ID: "mute", RPCAddr: listener.Addr().String()},
		streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", 1)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send() = %v, want context.DeadlineExceeded from the default call timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("send took %v, want it bounded by the call timeout", elapsed)
	}
	select {
	case conn := <-accepted:
		conn.Close()
	default:
	}
}

func TestClientPoolReusesOneConnectionPerAddress(t *testing.T) {
	accepter := &countingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pool.Send(context.Background(), instance, streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", 1)}); err != nil {
				t.Errorf("send: %v", err)
			}
		}()
	}
	wg.Wait()
	if got := accepter.count(); got != 20 {
		t.Fatalf("accepted %d records, want 20", got)
	}
	pool.mu.Lock()
	entries := len(pool.clients)
	pool.mu.Unlock()
	if entries != 1 {
		t.Fatalf("pool holds %d entries for one address, want 1", entries)
	}
}

// TestClientPoolDropLeavesReplacedConnectionAlone is the compare-and-delete fix:
// dropping by address alone let a caller whose call failed close a connection some
// other caller had already replaced, and net/rpc multiplexes, so every concurrent
// call on the healthy connection failed with ErrShutdown.
func TestClientPoolDropLeavesReplacedConnectionAlone(t *testing.T) {
	pool := NewClientPool()
	stale := &clientEntry{ready: closedChan()}
	fresh := &clientEntry{ready: closedChan(), client: stdrpc.NewClient(newNopConn())}
	pool.clients["addr"] = fresh

	pool.drop("addr", stale)

	pool.mu.Lock()
	current := pool.clients["addr"]
	pool.mu.Unlock()
	if current != fresh {
		t.Fatal("drop() removed a connection it did not own")
	}

	pool.drop("addr", fresh)
	pool.mu.Lock()
	_, ok := pool.clients["addr"]
	pool.mu.Unlock()
	if ok {
		t.Fatal("drop() left the failed connection in the pool")
	}
}

func TestClientPoolRejectsInstanceWithoutAddress(t *testing.T) {
	pool := NewClientPool()
	defer pool.Close()
	if err := pool.Send(context.Background(), cluster.ServiceInstance{ID: "nowhere"}, streamlet.RecordEnvelope{}); err == nil {
		t.Fatal("Send() = nil error, want a complaint about the missing address")
	}
}

func TestSendRequestTimeoutPrefersRelativeDuration(t *testing.T) {
	// The absolute deadline is what clock skew corrupts; a remaining duration is
	// skew-free. Both are understood so an old client still works.
	if got := (SendRequest{TimeoutNanos: int64(5 * time.Second)}).timeout(); got != 5*time.Second {
		t.Fatalf("timeout = %v, want 5s", got)
	}
	req := SendRequest{TimeoutNanos: int64(5 * time.Second), DeadlineUnix: time.Now().Add(time.Hour).UnixNano()}
	if got := req.timeout(); got != 5*time.Second {
		t.Fatalf("timeout = %v, want the relative value to win", got)
	}
	legacy := SendRequest{DeadlineUnix: time.Now().Add(time.Minute).UnixNano()}
	if got := legacy.timeout(); got <= 0 || got > time.Minute {
		t.Fatalf("timeout = %v, want a positive duration under a minute", got)
	}
	if got := (SendRequest{}).timeout(); got != 0 {
		t.Fatalf("timeout = %v, want 0 when the caller sent none", got)
	}
}

func TestServerPropagatesRelativeTimeout(t *testing.T) {
	accepter := &capturingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_ = pool.Send(ctx, cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()},
		streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", 1)})
	if !accepter.sawDeadline {
		t.Fatal("the server did not derive a deadline from the relative timeout")
	}
}

func TestRegisterValueTypeAllowsCustomStructs(t *testing.T) {
	type payload struct {
		Name  string
		Count int
	}
	RegisterValueType(payload{})

	accepter := &capturingValueAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	want := payload{Name: "alice", Count: 3}
	if err := pool.Send(context.Background(), cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()},
		streamlet.RecordEnvelope{Job: "j", To: "sink", Record: streamlet.Data("k", want)}); err != nil {
		t.Fatalf("send a registered struct: %v", err)
	}
	if got, ok := accepter.value().(payload); !ok || got != want {
		t.Fatalf("remote value = %#v, want %#v", accepter.value(), want)
	}
}

// TestClientPoolKeepsTheConnectionWhenTheRuntimeRejectsARecord pins K-10: the
// remote runtime refusing a record is the connection working as intended, and
// dropping it there failed every concurrent call on the same multiplexed
// connection with ErrShutdown.
func TestClientPoolKeepsTheConnectionWhenTheRuntimeRejectsARecord(t *testing.T) {
	accepter := &rejectingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	envelope := streamlet.RecordEnvelope{Job: "j", From: "source", To: "missing", Record: streamlet.Data("k", 1)}

	err = pool.Send(context.Background(), instance, envelope)
	if err == nil {
		t.Fatal("Send() = nil, want the rejection from the remote runtime")
	}
	if IsConnectionError(err) {
		t.Fatalf("Send() = %v, want an application-level rejection", err)
	}
	if got := pool.entries(); got != 1 {
		t.Fatalf("pool holds %d entries after a rejected record, want the connection kept", got)
	}

	// The connection must still be usable, without a redial.
	if err := pool.Send(context.Background(), instance, envelope); err == nil {
		t.Fatal("second Send() = nil, want the rejection")
	}
	if got := pool.entries(); got != 1 {
		t.Fatalf("pool holds %d entries, want the connection reused", got)
	}
	if got := accepter.count(); got != 2 {
		t.Fatalf("the remote accepted %d records, want 2 on one connection", got)
	}
}

// TestClientPoolKeepsTheConnectionWhenTheCallerGivesUp is the other half of K-10:
// a caller whose own context expires must not tear down a connection that is
// still healthy for everybody else on it.
func TestClientPoolKeepsTheConnectionWhenTheCallerGivesUp(t *testing.T) {
	release := make(chan struct{})
	accepter := &blockingAccepter{release: release}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	envelope := streamlet.RecordEnvelope{Job: "j", From: "source", To: "sink", Record: streamlet.Data("k", 1)}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := pool.Send(ctx, instance, envelope); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send() = %v, want context.DeadlineExceeded", err)
	}
	if got := pool.entries(); got != 1 {
		t.Fatalf("pool holds %d entries after the caller gave up, want the connection kept", got)
	}

	// The same connection still serves a caller that is willing to wait.
	close(release)
	if err := pool.Send(context.Background(), instance, envelope); err != nil {
		t.Fatalf("send on the kept connection: %v", err)
	}
	if got := pool.entries(); got != 1 {
		t.Fatalf("pool holds %d entries, want the connection reused", got)
	}
}

// TestClientPoolDropsAConnectionThatDied pins the other direction: a transport
// failure has to take the connection out of the pool, otherwise every later send
// keeps failing on it.
func TestClientPoolDropsAConnectionThatDied(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer(&countingAccepter{})
	go func() { _ = server.Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	envelope := streamlet.RecordEnvelope{Job: "j", From: "source", To: "sink", Record: streamlet.Data("k", 1)}
	if err := pool.Send(context.Background(), instance, envelope); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if got := pool.entries(); got != 1 {
		t.Fatalf("pool holds %d entries, want the connection pooled", got)
	}

	// The peer goes away mid-call, so the read loop sees the connection die.
	server.Shutdown()
	deadline := time.After(2 * time.Second)
	for {
		err = pool.Send(context.Background(), instance, envelope)
		if err == nil {
			t.Fatal("Send() = nil after the server went away")
		}
		if pool.entries() == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("Send() = %v and the pool still holds the dead connection", err)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestIsConnectionErrorSeparatesTransportFromRejection(t *testing.T) {
	if !IsConnectionError(ErrShutdown) {
		t.Fatal("ErrShutdown must count as a connection error")
	}
	if !IsConnectionError(io.EOF) {
		t.Fatal("a closed stream must count as a connection error")
	}
	if !IsConnectionError(io.ErrUnexpectedEOF) {
		t.Fatal("a half-closed stream must count as a connection error")
	}
	if !IsConnectionError(&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}) {
		t.Fatal("a net.Error must count as a connection error")
	}
	if IsConnectionError(errors.New("unknown target node")) {
		t.Fatal("a rejection from the remote runtime is not a connection error")
	}
	if IsConnectionError(context.DeadlineExceeded) {
		t.Fatal("a caller's deadline is not a connection error")
	}
	if IsConnectionError(nil) {
		t.Fatal("no error is not a connection error")
	}
}

func (p *ClientPool) entries() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.clients)
}

type rejectingAccepter struct {
	mu sync.Mutex
	n  int
}

func (a *rejectingAccepter) Accept(context.Context, streamlet.RecordEnvelope) error {
	a.mu.Lock()
	a.n++
	a.mu.Unlock()
	return errors.New("unknown target node")
}

func (a *rejectingAccepter) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.n
}

type blockingAccepter struct {
	release chan struct{}
	mu      sync.Mutex
	n       int
}

func (a *blockingAccepter) Accept(ctx context.Context, _ streamlet.RecordEnvelope) error {
	a.mu.Lock()
	a.n++
	a.mu.Unlock()
	select {
	case <-a.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *blockingAccepter) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.n
}

type countingAccepter struct {
	mu sync.Mutex
	n  int64
}

func (a *countingAccepter) Accept(context.Context, streamlet.RecordEnvelope) error {
	a.mu.Lock()
	a.n++
	a.mu.Unlock()
	return nil
}

func (a *countingAccepter) count() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.n
}

type capturingValueAccepter struct {
	mu  sync.Mutex
	got any
}

func (a *capturingValueAccepter) Accept(_ context.Context, envelope streamlet.RecordEnvelope) error {
	a.mu.Lock()
	a.got = envelope.Record.Value
	a.mu.Unlock()
	return nil
}

func (a *capturingValueAccepter) value() any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.got
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// nopConn is a connection that never reads or writes anything, enough to build a
// net/rpc client for the drop bookkeeping tests.
type nopConn struct{ closed chan struct{} }

func newNopConn() *nopConn { return &nopConn{closed: make(chan struct{})} }

func (c *nopConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, net.ErrClosed
}

func (c *nopConn) Write(p []byte) (int, error) { return len(p), nil }

func (c *nopConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}

func (c *nopConn) LocalAddr() net.Addr                { return dummyAddr{} }
func (c *nopConn) RemoteAddr() net.Addr               { return dummyAddr{} }
func (c *nopConn) SetDeadline(time.Time) error        { return nil }
func (c *nopConn) SetReadDeadline(time.Time) error    { return nil }
func (c *nopConn) SetWriteDeadline(t time.Time) error { return nil }

type dummyAddr struct{}

func (dummyAddr) Network() string { return "tcp" }
func (dummyAddr) String() string  { return "127.0.0.1:0" }
