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
	return promhttp.HandlerFor(newMultiRegistry(snapshotter, opts...), promhttp.HandlerOpts{})
}

type multiCollector struct {
	snapshotter MultiSnapshotter
	opts        options
}

func newMultiRegistry(snapshotter MultiSnapshotter, opts ...Option) *prom.Registry {
	cfg := options{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	registry := prom.NewRegistry()
	registry.MustRegister(&multiCollector{snapshotter: snapshotter, opts: cfg})
	return registry
}

func (c *multiCollector) Describe(ch chan<- *prom.Desc) {
	if c == nil {
		return
	}
	for _, snapshot := range c.snapshotter.Snapshots() {
		collector := &collector{snapshotter: snapshotAdapter{snapshot: snapshot}, opts: c.opts}
		collector.Describe(ch)
	}
}

func (c *multiCollector) Collect(ch chan<- prom.Metric) {
	if c == nil || c.snapshotter == nil {
		return
	}
	for _, snapshot := range c.snapshotter.Snapshots() {
		collector := &collector{snapshotter: snapshotAdapter{snapshot: snapshot}, opts: c.opts}
		collector.Collect(ch)
	}
}

type snapshotAdapter struct {
	snapshot streamlet.RuntimeSnapshot
}

func (s snapshotAdapter) Snapshot() streamlet.RuntimeSnapshot {
	return s.snapshot
}
