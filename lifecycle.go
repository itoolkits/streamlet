package streamlet

import (
	"context"
	"io"
	"time"
)

// DefaultShutdownTimeout bounds the Flush/Close hooks of a single node so a
// misbehaving connector cannot hang the whole pipeline teardown.
const DefaultShutdownTimeout = 30 * time.Second

// Flusher is implemented by sources, processors and sinks that buffer work and
// need a final chance to push it out. The runtime calls Flush once no further
// record can reach the node, before Close.
type Flusher interface {
	Flush(ctx context.Context) error
}

// EndOfInputFlusher is implemented by processors that hold records until a
// watermark releases them and therefore still owe output when their input ends
// without a final watermark: a source that emits none, or a graceful stop. The
// runtime calls FlushTo once, after the node's last record and before its
// outputs are closed, so what it emits still reaches the nodes downstream. It is
// not called when the pipeline failed: those aggregates are partial, and a sink
// may already have written them.
type EndOfInputFlusher interface {
	FlushTo(ctx context.Context, emit func(Record) error) error
}

// Closer is implemented by components owning resources (connections, files,
// clients) that must be released when the pipeline stops. The runtime also
// honours io.Closer for components that already follow that convention.
type Closer interface {
	Close(ctx context.Context) error
}

// flushComponent runs the optional Flusher hook. The context is detached from
// the pipeline context on purpose: a graceful cancellation must still get
// buffered records out.
func flushComponent(ctx context.Context, impl any, timeout time.Duration) error {
	flusher, ok := impl.(Flusher)
	if !ok {
		return nil
	}
	hookCtx, cancel := shutdownContext(ctx, timeout)
	defer cancel()
	return flusher.Flush(hookCtx)
}

// closeComponent releases impl, accepting either the ctx-aware Closer or the
// plain io.Closer convention.
func closeComponent(ctx context.Context, impl any, timeout time.Duration) error {
	switch component := impl.(type) {
	case Closer:
		hookCtx, cancel := shutdownContext(ctx, timeout)
		defer cancel()
		return component.Close(hookCtx)
	case io.Closer:
		return component.Close()
	default:
		return nil
	}
}

func shutdownContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = DefaultShutdownTimeout
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}
