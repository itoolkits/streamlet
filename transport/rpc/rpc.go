package rpc

import (
	"context"
	"net"
	stdrpc "net/rpc"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

type RuntimeAccepter interface {
	Accept(ctx context.Context, envelope streamlet.RecordEnvelope) error
}

type Server struct {
	Runtime RuntimeAccepter
	server  *stdrpc.Server
}

func NewServer(runtime RuntimeAccepter) *Server {
	server := stdrpc.NewServer()
	s := &Server{Runtime: runtime, server: server}
	_ = server.RegisterName("GoStream", &service{runtime: runtime})
	return s
}

func (s *Server) Serve(listener net.Listener) error {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go s.server.ServeConn(conn)
	}
}

type service struct {
	runtime RuntimeAccepter
}

type SendRequest struct {
	Envelope     streamlet.RecordEnvelope
	DeadlineUnix int64
}

func (s *service) Send(envelope streamlet.RecordEnvelope, ack *bool) error {
	return s.SendRequest(SendRequest{Envelope: envelope}, ack)
}

func (s *service) SendRequest(req SendRequest, ack *bool) error {
	ctx := context.Background()
	if req.DeadlineUnix > 0 {
		deadline := time.Unix(0, req.DeadlineUnix)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	if err := s.runtime.Accept(ctx, req.Envelope); err != nil {
		return err
	}
	*ack = true
	return nil
}

type ClientPool struct {
	mu      sync.Mutex
	clients map[string]*stdrpc.Client
}

func NewClientPool() *ClientPool {
	return &ClientPool{clients: make(map[string]*stdrpc.Client)}
}

func (p *ClientPool) Send(ctx context.Context, instance cluster.ServiceInstance, envelope streamlet.RecordEnvelope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	addr := instance.RPCAddr
	if addr == "" {
		addr = instance.Address
	}
	client, err := p.client(ctx, addr)
	if err != nil {
		return err
	}
	req := SendRequest{Envelope: envelope}
	if deadline, ok := ctx.Deadline(); ok {
		req.DeadlineUnix = deadline.UnixNano()
	}
	done := make(chan error, 1)
	go func() {
		var ack bool
		done <- client.Call("GoStream.SendRequest", req, &ack)
	}()
	select {
	case <-ctx.Done():
		p.drop(addr)
		return ctx.Err()
	case err := <-done:
		if err != nil {
			p.drop(addr)
		}
		return err
	}
}

func (p *ClientPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var first error
	for addr, client := range p.clients {
		if err := client.Close(); err != nil && first == nil {
			first = err
		}
		delete(p.clients, addr)
	}
	return first
}

func (p *ClientPool) client(ctx context.Context, addr string) (*stdrpc.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if client := p.clients[addr]; client != nil {
		return client, nil
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	client := stdrpc.NewClient(conn)
	p.clients[addr] = client
	return client, nil
}

func (p *ClientPool) drop(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if client := p.clients[addr]; client != nil {
		_ = client.Close()
		delete(p.clients, addr)
	}
}
