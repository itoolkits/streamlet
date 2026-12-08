package prometheus

import (
	"maps"
	"net/http"
	"sort"

	streamlet "github.com/itoolkits/streamlet"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Snapshotter interface {
	Snapshot() streamlet.RuntimeSnapshot
}

type Option func(*options)

type options struct {
	constLabels   prom.Labels
	nodeLabelKeys []string
}

func WithConstLabels(labels map[string]string) Option {
	return func(opts *options) {
		opts.constLabels = cloneLabels(labels)
	}
}

func WithNodeLabelKeys(keys ...string) Option {
	return func(opts *options) {
		opts.nodeLabelKeys = append([]string(nil), keys...)
		sort.Strings(opts.nodeLabelKeys)
	}
}

func NewRegistry(snapshotter Snapshotter, opts ...Option) *prom.Registry {
	registry := prom.NewRegistry()
	registry.MustRegister(NewCollector(snapshotter, opts...))
	return registry
}

func NewHandler(snapshotter Snapshotter, opts ...Option) http.Handler {
	return promhttp.HandlerFor(NewRegistry(snapshotter, opts...), promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

func NewCollector(snapshotter Snapshotter, opts ...Option) prom.Collector {
	return newCollector(snapshotter, resolveOptions(opts))
}

func resolveOptions(opts []Option) options {
	cfg := options{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

func newCollector(snapshotter Snapshotter, cfg options) *collector {
	// The descriptors depend only on the options, so they are built once here
	// instead of on every Describe and Collect.
	return &collector{snapshotter: snapshotter, opts: cfg, descs: newCollectorDescs(cfg)}
}

type collector struct {
	snapshotter Snapshotter
	opts        options
	descs       collectorDescs
}

func (c *collector) Describe(ch chan<- *prom.Desc) {
	ch <- c.descs.runtimeRunning
	ch <- c.descs.runtimeNodeCount
	ch <- c.descs.runtimeEdgeCount
	ch <- c.descs.nodeIn
	ch <- c.descs.nodeOut
	ch <- c.descs.nodeErrors
	ch <- c.descs.nodeQueueDepth
	ch <- c.descs.nodeQueueSize
	ch <- c.descs.nodeParallelism
	ch <- c.descs.nodeState
	ch <- c.descs.distributed
}

func (c *collector) Collect(ch chan<- prom.Metric) {
	if c == nil || c.snapshotter == nil {
		return
	}
	snapshot := c.snapshotter.Snapshot()
	descs := c.descs
	job := snapshot.Job.Name
	running := 0.0
	if snapshot.Running {
		running = 1
	}
	ch <- prom.MustNewConstMetric(descs.runtimeRunning, prom.GaugeValue, running, job)
	ch <- prom.MustNewConstMetric(descs.runtimeNodeCount, prom.GaugeValue, float64(len(snapshot.Job.Nodes)), job)
	ch <- prom.MustNewConstMetric(descs.runtimeEdgeCount, prom.GaugeValue, float64(len(snapshot.Job.Edges)), job)

	// One label buffer for the whole scrape. MustNewConstMetric copies the values
	// into label pairs, so nothing downstream keeps the slice.
	labels := make([]string, 0, 4+len(c.opts.nodeLabelKeys))
	for _, node := range snapshot.Job.Nodes {
		labels = c.appendNodeLabels(labels[:0], snapshot, node)
		ch <- prom.MustNewConstMetric(descs.nodeIn, prom.CounterValue, float64(node.In), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeOut, prom.CounterValue, float64(node.Out), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeErrors, prom.CounterValue, float64(node.Errors), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeQueueDepth, prom.GaugeValue, float64(node.QueueDepth), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeQueueSize, prom.GaugeValue, float64(node.QueueSize), labels...)
		ch <- prom.MustNewConstMetric(descs.nodeParallelism, prom.GaugeValue, float64(node.Parallelism), labels...)
		base := len(labels)
		for _, state := range nodeStates {
			value := 0.0
			if node.State == state {
				value = 1
			}
			labels = append(labels[:base], state)
			ch <- prom.MustNewConstMetric(descs.nodeState, prom.GaugeValue, value, labels...)
		}
	}
	for _, item := range snapshot.Distributed {
		ch <- prom.MustNewConstMetric(descs.distributed, prom.CounterValue, float64(item.Count), item.Job, item.From, item.To, item.Service, item.Action, item.Result)
	}
}

var nodeStates = []string{streamlet.StatePending, streamlet.StateRunning, streamlet.StateStopped, streamlet.StateFailed}

type collectorDescs struct {
	runtimeRunning   *prom.Desc
	runtimeNodeCount *prom.Desc
	runtimeEdgeCount *prom.Desc
	nodeIn           *prom.Desc
	nodeOut          *prom.Desc
	nodeErrors       *prom.Desc
	nodeQueueDepth   *prom.Desc
	nodeQueueSize    *prom.Desc
	nodeParallelism  *prom.Desc
	nodeState        *prom.Desc
	distributed      *prom.Desc
}

func newCollectorDescs(cfg options) collectorDescs {
	nodeLabels := nodeVariableLabels(cfg)
	return collectorDescs{
		runtimeRunning:   prom.NewDesc("streamlet_runtime_running", "Whether the streamlet runtime is running.", []string{"job"}, cfg.constLabels),
		runtimeNodeCount: prom.NewDesc("streamlet_runtime_node_count", "Number of nodes in the streamlet job graph.", []string{"job"}, cfg.constLabels),
		runtimeEdgeCount: prom.NewDesc("streamlet_runtime_edge_count", "Number of edges in the streamlet job graph.", []string{"job"}, cfg.constLabels),
		nodeIn:           prom.NewDesc("streamlet_node_in_total", "Total records received by a node.", nodeLabels, cfg.constLabels),
		nodeOut:          prom.NewDesc("streamlet_node_out_total", "Total records emitted by a node.", nodeLabels, cfg.constLabels),
		nodeErrors:       prom.NewDesc("streamlet_node_errors_total", "Total processing errors observed by a node.", nodeLabels, cfg.constLabels),
		nodeQueueDepth:   prom.NewDesc("streamlet_node_queue_depth", "Current node queue depth.", nodeLabels, cfg.constLabels),
		nodeQueueSize:    prom.NewDesc("streamlet_node_queue_size", "Configured node queue size.", nodeLabels, cfg.constLabels),
		nodeParallelism:  prom.NewDesc("streamlet_node_parallelism", "Configured node parallelism.", nodeLabels, cfg.constLabels),
		nodeState:        prom.NewDesc("streamlet_node_state", "Node state as a one-hot gauge.", append(nodeLabels, "state"), cfg.constLabels),
		distributed:      prom.NewDesc("streamlet_distributed_records_total", "Distributed routing and remote accept outcomes.", []string{"job", "from", "to", "service", "action", "result"}, cfg.constLabels),
	}
}

func nodeVariableLabels(cfg options) []string {
	labels := []string{"job", "node", "kind"}
	for _, key := range cfg.nodeLabelKeys {
		labels = append(labels, "label_"+sanitizeLabelName(key))
	}
	return labels
}

func (c *collector) appendNodeLabels(values []string, snapshot streamlet.RuntimeSnapshot, node streamlet.NodeSnapshot) []string {
	values = append(values, snapshot.Job.Name, node.Name, string(node.Kind))
	for _, key := range c.opts.nodeLabelKeys {
		values = append(values, node.Labels[key])
	}
	return values
}

func cloneLabels(labels map[string]string) prom.Labels {
	if len(labels) == 0 {
		return nil
	}
	out := make(prom.Labels, len(labels))
	maps.Copy(out, labels)
	return out
}

func sanitizeLabelName(value string) string {
	if value == "" {
		return "empty"
	}
	out := make([]byte, 0, len(value))
	for i := 0; i < len(value); i++ {
		ch := value[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' {
			out = append(out, ch)
		} else {
			out = append(out, '_')
		}
	}
	if out[0] >= '0' && out[0] <= '9' {
		return "_" + string(out)
	}
	return string(out)
}
