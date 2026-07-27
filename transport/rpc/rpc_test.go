package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
	"github.com/itoolkits/streamlet/cluster"
)

func TestClientPoolSendsEnvelopeToRuntime(t *testing.T) {
	in := make(chan streamlet.Record, 1)
	var out []streamlet.Record
	job := streamlet.NewJob("remote-job").
		AddSource("source", streamlet.ChannelSource("source", in)).
		AddSink("sink", streamlet.NewSink("collector", func(ctx context.Context, record streamlet.Record) error {
			out = append(out, record.Clone())
			return nil
		})).
		Connect("source", "sink")
	runtime := streamlet.NewRuntime(job)
	handle, err := runtime.Start(context.Background())
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- NewServer(runtime).Serve(listener)
	}()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	if err := pool.Send(context.Background(), instance, streamlet.RecordEnvelope{Job: "remote-job", From: "remote-source", To: "sink", Record: streamlet.Data("k", 42)}); err != nil {
		t.Fatalf("send envelope: %v", err)
	}
	close(in)
	if err := handle.Wait(); err != nil {
		t.Fatalf("wait runtime: %v", err)
	}
	_ = listener.Close()
	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("rpc server did not stop after listener close")
	}
	if len(out) != 1 || out[0].Value.(int) != 42 {
		t.Fatalf("output = %#v, want remote record", out)
	}
}

func TestClientPoolReturnsRuntimeAcceptError(t *testing.T) {
	job := streamlet.NewJob("remote-job").
		AddSource("source", streamlet.ChannelSource("source", nil)).
		AddSink("sink", streamlet.NewDiscardSink("sink")).
		Connect("source", "sink")
	runtime := streamlet.NewRuntime(job)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := runtime.Start(ctx); err != nil {
		t.Fatalf("start runtime: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(runtime).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	if err := pool.Send(context.Background(), instance, streamlet.RecordEnvelope{Job: "remote-job", From: "remote-source", To: "missing", Record: streamlet.Data("k", 42)}); err == nil {
		t.Fatal("expected missing target error")
	}
}

func TestClientPoolPropagatesDeadlineToRuntime(t *testing.T) {
	accepter := &capturingAccepter{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	go func() { _ = NewServer(accepter).Serve(listener) }()

	pool := NewClientPool()
	defer pool.Close()
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Minute))
	defer cancel()
	instance := cluster.ServiceInstance{ID: "remote", RPCAddr: listener.Addr().String()}
	if err := pool.Send(ctx, instance, streamlet.RecordEnvelope{Job: "remote-job", From: "source", To: "sink", Record: streamlet.Data("k", 1)}); err != nil {
		t.Fatalf("send envelope: %v", err)
	}
	if !accepter.sawDeadline {
		t.Fatal("expected runtime accepter to observe deadline")
	}
}

type capturingAccepter struct {
	sawDeadline bool
}

func (a *capturingAccepter) Accept(ctx context.Context, envelope streamlet.RecordEnvelope) error {
	_, a.sawDeadline = ctx.Deadline()
	return ctx.Err()
}
