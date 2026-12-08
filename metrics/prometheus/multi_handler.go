package prometheus

import (
	"net/http"

	streamlet "github.com/itoolkits/streamlet"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MultiSnapshotter returns the live runtime snapshots for a process.
type MultiSnapshotter interface {
	Snapshots() []streamlet.RuntimeSnapshot
}

// NewMultiHandler exposes the current process' live runtime snapshots as Prometheus metrics.
func NewMultiHandler(snapshotter MultiSnapshotter, opts ...Option) http.Handler {
	if snapshotter == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "metrics not configured", http.StatusServiceUnavailable)
		})
	}
	// ContinueOnError: one runtime that fails to report must not blank the whole
	// scrape, which is what the default (HTTPErrorOnError) does.
	return promhttp.HandlerFor(newMultiRegistry(snapshotter, opts...), promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

type multiCollector struct {
	snapshotter MultiSnapshotter
	opts        options
	descs       collectorDescs
}

func newMultiRegistry(snapshotter MultiSnapshotter, opts ...Option) *prom.Registry {
	cfg := resolveOptions(opts)
	registry := prom.NewRegistry()
	registry.MustRegister(&multiCollector{snapshotter: snapshotter, opts: cfg, descs: newCollectorDescs(cfg)})
	return registry
}

func (c *multiCollector) Describe(ch chan<- *prom.Desc) {
	if c == nil {
		return
	}
	// The descriptors are identical for every runtime, so they are sent once
	// rather than per snapshot.
	(&collector{descs: c.descs}).Describe(ch)
}

func (c *multiCollector) Collect(ch chan<- prom.Metric) {
	if c == nil || c.snapshotter == nil {
		return
	}
	for _, snapshot := range c.snapshotter.Snapshots() {
		collector := &collector{snapshotter: snapshotAdapter{snapshot: snapshot}, opts: c.opts, descs: c.descs}
		collector.Collect(ch)
	}
}

type snapshotAdapter struct {
	snapshot streamlet.RuntimeSnapshot
}

func (s snapshotAdapter) Snapshot() streamlet.RuntimeSnapshot {
	return s.snapshot
}
