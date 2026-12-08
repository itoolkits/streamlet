package rpc

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	stdrpc "net/rpc"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

// DefaultDialTimeout bounds how long a single connection attempt may take. The OS
// connect timeout is around 75 seconds, which is far longer than any streaming
// pipeline can wait on one unreachable peer.
const DefaultDialTimeout = 3 * time.Second

// DefaultCallTimeout bounds a call whose context carries no deadline. net/rpc has
// no timeout of its own, so without this a single wedged peer parks the sending
// goroutine forever.
const DefaultCallTimeout = 10 * time.Second

// RegisterValueType makes a user type transmissible in Record.Value. The wire
// format is gob, and Record.Value is an any: gob refuses to encode a concrete type
// behind an interface unless that type was registered, so sending a custom struct
// fails with "gob: type not registered for interface" until both sides call this.
// Basic types (int, string, float64, bool, []byte, time.Time) work out of the box.
func RegisterValueType(value any) {
	gob.Register(value)
}

type RuntimeAccepter interface {
	Accept(ctx context.Context, envelope streamlet.RecordEnvelope) error
}

type Server struct {
	Runtime RuntimeAccepter
	server  *stdrpc.Server
	// MaxConns bounds how many connections Serve keeps open at once. A connection
	// accepted while the server is at the limit is closed immediately; zero means
	// unlimited.
	MaxConns int

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	closing  bool
	// served counts the connection goroutines, so Shutdown can wait for them. It is
	// incremented under mu, before closing can be set, so Wait cannot race it.
	served       sync.WaitGroup
	shutdownOnce sync.Once
}

// NewServer registers the accept service. A registration failure means net/rpc
// found no usable methods, which used to be discarded: the server then served zero
// methods and every client failed at runtime with "can't find service". Panicking
// here is a programming error surfaced at construction, not a runtime surprise on
// the data path.
func NewServer(runtime RuntimeAccepter) *Server {
	server := stdrpc.NewServer()
	if err := server.RegisterName("GoStream", &service{runtime: runtime}); err != nil {
		panic(fmt.Sprintf("streamlet rpc: registering the accept service: %v", err))
	}
	return &Server{Runtime: runtime, server: server, conns: make(map[net.Conn]struct{})}
}

// Serve accepts connections until Shutdown is called or the listener fails. It
// returns nil after Shutdown, and the listener's own error otherwise — closing
// the listener is not a shutdown, and the connections already accepted keep
// serving until Shutdown closes them too.
func (s *Server) Serve(listener net.Listener) error {
	if !s.start(listener) {
		_ = listener.Close()
		return nil
	}
	for {
		conn, err := listener.Accept()
		if err != nil {
			if s.shuttingDown() {
				return nil
			}
			return err
		}
		if !s.track(conn) {
			_ = conn.Close()
			continue
		}
		go func() {
			defer s.untrack(conn)
			s.server.ServeConn(conn)
		}()
	}
}

// Shutdown stops accepting, closes the listener and every connection this server
// is serving, and waits for their goroutines to finish. A call in flight on a
// closed connection returns an error rather than hanging. It is safe to call more
// than once and from several goroutines: every caller waits for the same drain.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		listener := s.listener
		conns := make([]net.Conn, 0, len(s.conns))
		for conn := range s.conns {
			conns = append(conns, conn)
		}
		s.mu.Unlock()

		if listener != nil {
			_ = listener.Close()
		}
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	// track refuses new connections once closing is set, so the counter only goes
	// down from here.
	s.served.Wait()
}

// start records the listener Serve is running on, or reports false when the
// server is already shutting down.
func (s *Server) start(listener net.Listener) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.listener = listener
	return true
}

// track claims a connection, or reports false when the server is shutting down or
// already at MaxConns.
func (s *Server) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	if s.MaxConns > 0 && len(s.conns) >= s.MaxConns {
		return false
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]struct{})
	}
	s.conns[conn] = struct{}{}
	s.served.Add(1)
	return true
}

func (s *Server) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	s.served.Done()
}

func (s *Server) shuttingDown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

type service struct {
	runtime RuntimeAccepter
}

type SendRequest struct {
	Envelope streamlet.RecordEnvelope
	// TimeoutNanos is what the caller has left to spend, not when it expires.
	// DeadlineUnix carried an absolute timestamp, so any clock skew between the two
	// machines moved the server's deadline arbitrarily earlier or later — a peer a
	// minute behind expired every request on arrival.
	TimeoutNanos int64
	// DeadlineUnix is kept so a new server still understands an old client. Ignored
	// when TimeoutNanos is set.
	DeadlineUnix int64
}

func (s *service) Send(envelope streamlet.RecordEnvelope, ack *bool) error {
	return s.SendRequest(SendRequest{Envelope: envelope}, ack)
}

func (s *service) SendRequest(req SendRequest, ack *bool) error {
	ctx := context.Background()
	if timeout := req.timeout(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	if err := s.runtime.Accept(ctx, req.Envelope); err != nil {
		return err
	}
	*ack = true
	return nil
}

func (r SendRequest) timeout() time.Duration {
	if r.TimeoutNanos > 0 {
		return time.Duration(r.TimeoutNanos)
	}
	if r.DeadlineUnix > 0 {
		return time.Until(time.Unix(0, r.DeadlineUnix))
	}
	return 0
}

type ClientPool struct {
	// DialTimeout and CallTimeout may be set before first use; zero means the
	// package default.
	DialTimeout time.Duration
	CallTimeout time.Duration

	mu      sync.Mutex
	clients map[string]*clientEntry
}

// clientEntry is one connection plus the state of the attempt that created it.
// Dialing happens with the pool unlocked but the entry claimed, so concurrent
// senders to the same address share one dial while senders to other addresses are
// not blocked behind it.
type clientEntry struct {
	ready  chan struct{}
	client *stdrpc.Client
	err    error
}

func NewClientPool() *ClientPool {
	return &ClientPool{clients: make(map[string]*clientEntry)}
}

func (p *ClientPool) Send(ctx context.Context, instance cluster.ServiceInstance, envelope streamlet.RecordEnvelope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	addr := instance.RPCAddr
	if addr == "" {
		addr = instance.Address
	}
	if addr == "" {
		return fmt.Errorf("streamlet rpc: instance %q has no address", instance.ID)
	}
	// A call with no deadline of its own gets one, otherwise a wedged peer parks
	// this goroutine for the life of the process.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.callTimeout())
		defer cancel()
	}
	entry, err := p.client(ctx, addr)
	if err != nil {
		return err
	}
	req := SendRequest{Envelope: envelope}
	if deadline, ok := ctx.Deadline(); ok {
		// Send what is left rather than when it ends: the two clocks do not agree.
		req.TimeoutNanos = int64(time.Until(deadline))
	}
	done := make(chan error, 1)
	go func() {
		var ack bool
		done <- entry.client.Call("GoStream.SendRequest", req, &ack)
	}()
	select {
	case <-ctx.Done():
		// The caller gave up, which says nothing about the connection: net/rpc keeps
		// the call alive on its own goroutine and the multiplexed connection is
		// still serving every other sender on it. Tearing it down here failed all of
		// them with ErrShutdown, so only a connection that is already broken is
		// dropped.
		if err := peek(done); IsConnectionError(err) {
			p.drop(addr, entry)
		}
		return ctx.Err()
	case err := <-done:
		// An application-level error — the remote runtime refusing this record — is
		// the connection working as intended, and so is a timeout on the caller's
		// side. Only a transport failure means the pooled connection is no longer
		// usable.
		if IsConnectionError(err) {
			p.drop(addr, entry)
		}
		return err
	}
}

// peek reports what a call that has not returned yet already knows. net/rpc keeps
// the call running after the caller gives up, so a connection that died while the
// caller was waiting is still recognisable here — and only that, since a call that
// simply has not answered yet leaves the channel empty.
func peek(done <-chan error) error {
	select {
	case err := <-done:
		return err
	default:
		return nil
	}
}

func (p *ClientPool) Close() error {
	p.mu.Lock()
	entries := make([]*clientEntry, 0, len(p.clients))
	for addr, entry := range p.clients {
		entries = append(entries, entry)
		delete(p.clients, addr)
	}
	p.mu.Unlock()

	var first error
	for _, entry := range entries {
		// An entry may still be dialing; waiting keeps Close from leaking the
		// connection that attempt is about to produce.
		<-entry.ready
		if entry.client == nil {
			continue
		}
		if err := entry.client.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (p *ClientPool) client(ctx context.Context, addr string) (*clientEntry, error) {
	p.mu.Lock()
	entry, ok := p.clients[addr]
	if !ok {
		entry = &clientEntry{ready: make(chan struct{})}
		p.clients[addr] = entry
		p.mu.Unlock()
		p.dial(ctx, addr, entry)
		if entry.err != nil {
			return nil, entry.err
		}
		return entry, nil
	}
	p.mu.Unlock()

	select {
	case <-entry.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if entry.client == nil {
		// Share the failure of the dial we waited behind instead of starting another
		// one: a dead peer would otherwise get a fresh connect attempt from every
		// blocked sender. The entry is already removed, so the next send retries.
		return nil, entry.err
	}
	return entry, nil
}

// dial connects with the pool unlocked. Holding p.mu across DialContext meant one
// unreachable peer blocked every send to every other peer for the whole connect
// timeout. The attempt gets its own context rather than the first caller's: other
// senders are waiting on this dial, and their connection should not disappear
// because whoever happened to trigger it gave up.
func (p *ClientPool) dial(ctx context.Context, addr string, entry *clientEntry) {
	dialCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.dialTimeout())
	defer cancel()
	conn, err := (&net.Dialer{Timeout: p.dialTimeout()}).DialContext(dialCtx, "tcp", addr)
	if err != nil {
		entry.err = err
		p.mu.Lock()
		// Only remove our own entry: a later attempt may already have replaced it.
		if p.clients[addr] == entry {
			delete(p.clients, addr)
		}
		p.mu.Unlock()
		close(entry.ready)
		return
	}
	entry.client = stdrpc.NewClient(conn)
	close(entry.ready)
}

// drop closes the failed connection only if it is still the one the pool is
// handing out. Deleting by address alone let a caller whose call failed tear down a
// connection another caller had already replaced — and net/rpc multiplexes, so that
// failed every concurrent call on the healthy connection with ErrShutdown.
func (p *ClientPool) drop(addr string, entry *clientEntry) {
	p.mu.Lock()
	current, ok := p.clients[addr]
	if !ok || current != entry {
		p.mu.Unlock()
		return
	}
	delete(p.clients, addr)
	p.mu.Unlock()
	if entry.client != nil {
		_ = entry.client.Close()
	}
}

func (p *ClientPool) dialTimeout() time.Duration {
	if p.DialTimeout > 0 {
		return p.DialTimeout
	}
	return DefaultDialTimeout
}

func (p *ClientPool) callTimeout() time.Duration {
	if p.CallTimeout > 0 {
		return p.CallTimeout
	}
	return DefaultCallTimeout
}

// ErrShutdown is returned by net/rpc for calls on a connection that has been
// closed. It is exported here so callers can tell a peer that went away from a
// record the peer rejected.
var ErrShutdown = stdrpc.ErrShutdown

// IsConnectionError reports whether err means the connection failed rather than the
// remote runtime refusing the record.
func IsConnectionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrShutdown) || errors.Is(err, net.ErrClosed) {
		return true
	}
	// A peer that went away mid-call surfaces as the read loop hitting EOF on the
	// connection, and a half-closed socket as an unexpected EOF. Neither is
	// wrapped in anything of net/rpc's own, so they have to be named here.
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// A net.Error that is not a timeout is the transport failing (connection reset,
	// broken pipe, ...). A timeout one is a slow or wedged peer: the connection is
	// still open and other senders may still be getting answers on it.
	var netErr net.Error
	if errors.As(err, &netErr) && !netErr.Timeout() {
		return true
	}
	return false
}
